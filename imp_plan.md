# StateFS: Implementation Plan

**Goal:** when part of an LLM agent's state is lost, corrupted or declared bad, work out exactly what else is affected, undo only that, and carry on.

**Primary objective:** dependency-aware selective rollback across several nodes.
**Second result:** measured evidence on when to checkpoint the KV cache and when to recompute it.
**Duration:** 12 weeks. **Language:** Python.

Labels used below:

- **[Tested]**: run in a small experiment while preparing this plan. This proves the mechanism, not performance on real workloads.
- **[Computed]**: arithmetic from published model dimensions.

---

## 1. Changes to the proposal

Agree on these with your team and guide before writing code.

| # | Proposal says | Problem | This plan does |
|---|---|---|---|
| 1 | The KV cache is 1–2 GB for an 8B model at 4k context | For Llama-3.1-8B it is **512 MiB** in fp16 and 1 GiB in fp32. 2 GiB fits only older models such as Llama-2-7B **[Computed]** | Measure the real cache size, not a fixed 2 GB write. This changes where the crossover falls |
| 2 | Selective rollback preserves independent progress | In a plain linear chat, **every later turn depends on every earlier one**, so nothing is independent. Selective rollback kept 49% of work, the same as simply cutting at the fault **[Tested]** | Use branching agent workloads, and report the benefit against branching factor |
| 3 | If an object is tampered with, everything downstream is invalid | Only steps that read it **after** the tampering, and their descendants, are affected. Earlier readers saw good bytes | Record the hash each reader actually observed (section 4) |
| 4 | Restore from the newest trusted checkpoint | A checkpoint taken after silent corruption would save the bad state | Verify every object before a checkpoint can commit |
| 5 | SHA-256 detects tampering | It does not if the attacker can rewrite the stored hash as well | State the threat model (section 3); keep each manifest's hash on the coordinator, outside the attacker's reach |
| 6 | "KV tensor equality" proves correctness | A rebuilt cache can differ in low-order bits if computed with different batch shapes, threads or hardware | Use equality when the setup is identical, otherwise a numeric tolerance. KV repair changes the batch shape, so it always needs the tolerance (section 6) |

### How StateFS differs from existing work

This area moved quickly in 2026, and **dependency-guided rollback for agents is no longer new by itself**. Read these before finalising your claims.

| Work | What it does | What it leaves open |
|---|---|---|
| [Lancet](https://arxiv.org/abs/2612.19986) (Dec 2026) | Dependency-guided rollback over filesystem state and agent context | **Closest match. Read it in full first.** Only short excerpts were available for this plan |
| [Dependency-Guided Rollback Repair](https://arxiv.org/abs/2608.10502) (Aug 2026) | Dependency graph over agent memory, then selective replay | Assumes the fault is already diagnosed; single runtime; no node crashes or KV cache |
| [DART](https://arxiv.org/abs/2605.23311) (2026) | Picks restore points that respect committed downstream work | Needs explicit control flow and recovery boundaries |
| [Session State Recovery](https://arxiv.org/abs/2612.00477) (Dec 2026) | Measures what a crashed agent must restore | No selective rollback; no multiple nodes; KV restore not evaluated separately |
| [AgentRewind](https://arxiv.org/abs/2608.14380), [Planarian](https://arxiv.org/abs/2609.35366) | Restore agent and environment to an earlier point | Rolls back to a point in time rather than by dependency |

**Update, 31 December 2026:** Lancet has now been compared in [docs/lancet.md](docs/lancet.md). After a crash, StateFS kept no more work than log replay in any workload measured ([RESULTS.md](RESULTS.md)), so item 1 is a capability, not a saving. Reconsider this order with your guide.

**Defensible contribution, in order of strength:**

1. **Lost-state recovery across nodes:** a crash on one node leaves *orphans* on others. Find and undo exactly those.
2. **Observed-hash tainting:** separate the readers who saw bad data from those who did not, and measure how much work that saves.
3. **KV cache as derived state:** roll it back to the last good token rather than discarding it, with a measured checkpoint-vs-recompute crossover.
4. **When selective rollback is worth it:** measured benefit as a function of workload shape, including where it gives nothing.

---

## 2. Architecture

```
            Agent application (scripted workloads)
                 |  put / get / step
   +-------------+--------------+----------------+
   v                            v                v
 Node 1: inference          Node 2: retrieval   Node 3: tools
 conversation, KV cache     documents           tool results
   |        ^                   |     ^            |    ^
   | heartbeat                  |     | restore    |    |
   v        |                   v     |            v    |
 COORDINATOR: metadata + dependency graph, membership, checkpoint
              protocol, monitor, recovery manager
                 |
                 v
          Checkpoint store (separate disk/process)
```

The application runs step functions in the client; nodes only hold objects. One client drives an application, one step at a time.

Start with a coordinator and three node processes on one machine (`statefs/cluster.py`, then Docker Compose). Move to three laptops in week 9 without changing code.

| Component | Responsibility |
|---|---|
| Client library | `put`, `get`, `step`, `ingest`; records dependencies automatically; re-runs steps when recovery asks |
| Node | Holds objects in memory; hashes on read; answers checkpoint and restore commands |
| Coordinator | Single source of truth for versions and dependencies (SQLite) |
| Monitor | Heartbeats plus background integrity scans |
| Recovery manager | Computes the affected set, restores bytes, tells the client which steps to re-run, verifies the result |
| Checkpoint store | Content-addressed files plus committed manifests. The coordinator's database holds each manifest's hash |

The coordinator is a single point of failure. Say so in the report. Its database can be restarted from disk.

---

## 3. Fault model

| ID | Fault | How it is detected | What must be undone |
|---|---|---|---|
| **F1** | Stored bytes change (tampering, bit flip) | Hash mismatch on read or scan | Restore the object; undo only readers that observed the wrong hash, and their descendants. If no good copy was ever stored, treat the object as lost (F2) |
| **F2** | Node crash or freeze | Missed heartbeats, or a failed ping | Versions whose bytes are not in the checkpoint store are lost; undo them and their dependents on **all** nodes. Exception: `recompute` objects (section 4) |
| **F3** | Content was valid but is declared bad (poisoned document, wrong tool result) | External call: `revoke(version)` | The version and all its descendants |
| **F4** | KV cache corrupted | Hash mismatch on a segment | Trim to the start of the first bad segment and recompute; undo output generated from the bad cache |
| **F5** | Several of the above | Combination | Union of the affected sets |

**Threat model:** the fault injector can change a node's memory or files directly, bypassing the API. It cannot change the coordinator or checkpoint store. Malicious nodes and network attackers are out of scope.

**Slow is treated as dead.** A node that is silent for longer than the timeout is replaced, and is fenced if it comes back. A false alarm is safe but wastes work, so choose the timeout deliberately and report it.

**Not promised:** StateFS cannot decide that content is semantically wrong (F3 needs an outside signal), and it cannot undo real-world actions such as a sent email.

---

## 4. Data model

Versions are **immutable**. An object is a name that points at its current version. "Changing" an object creates a new version.

```sql
CREATE TABLE step (
  id      INTEGER PRIMARY KEY,       -- order of execution; kept on a re-run
  name    TEXT NOT NULL,             -- registered function to call again
  args    BLOB NOT NULL,
  effect  TEXT NOT NULL,             -- input | pure | idempotent | external
  attempt INTEGER NOT NULL,
  status  TEXT NOT NULL              -- running | done | aborted | replay | blocked | needs_review
);
CREATE TABLE version (
  id          TEXT PRIMARY KEY,      -- "conv/7@3"; "conv/7@3.2" for attempt 2 of step 3
  object      TEXT NOT NULL,
  kind        TEXT NOT NULL,         -- turn | doc | tool | answer | kv
  node        TEXT NOT NULL,
  hash        TEXT NOT NULL,         -- SHA-256 of the bytes
  size        INTEGER NOT NULL,
  step        INTEGER NOT NULL,      -- step that created it
  attempt     INTEGER NOT NULL,
  policy      TEXT NOT NULL,         -- checkpoint | recompute
  status      TEXT NOT NULL          -- live | missing | dead | needs_review
);
CREATE TABLE dep (
  child         TEXT NOT NULL,
  parent        TEXT NOT NULL,
  dep_type      TEXT NOT NULL,       -- data | context | derived
  observed_hash TEXT NOT NULL,       -- what the child really read
  span_start    INTEGER,             -- token range, for kv and context
  span_end      INTEGER,
  PRIMARY KEY (child, parent, observed_hash)  -- one step can read before and after tampering
);
CREATE TABLE checkpoint (
  id INTEGER PRIMARY KEY, manifest_hash TEXT NOT NULL, committed_at REAL NOT NULL
);
```

The coordinator also stores nodes, the epoch and one report per recovery; `statefs/model.py` has the full schema.

- **Epoch and checkpoint id are different numbers.** The epoch goes up on every recovery and every node registration, and fences old processes. Checkpoints have their own ids.
- **Which version is current?** A step reads the version from the newest *earlier* step. Because a re-run keeps its step id, it sees the same inputs as the first time. If that newest version was undone, the read waits or fails; it never falls back to an older one.
- **`missing`** means the bytes of a `recompute` object are gone but it can be rebuilt. If the rebuilt hash matches, its readers stay valid. If not, it counts as lost.
- **External inputs** (`ingest`) are written to the checkpoint store at once, because nothing could recompute them.

### Why `observed_hash` matters

A document is written with hash `H1`. Step 5 reads it. It is then tampered with, and step 9 reads it.

| Reader | Observed hash | Recorded hash | Result |
|---|---|---|---|
| Step 5 | `H1` | `H1` | Valid. Keep |
| Step 9 | `H2` | `H1` | Tainted. Undo, along with everything built on it |

Without this column, step 5 and all its descendants would be thrown away for nothing.

This creates a real trade-off to measure:

| Mode | Behaviour | Cost |
|---|---|---|
| **Verify on read** | A mismatch blocks the read, so bad bytes never spread | A hash on every read |
| **Audit** | The read continues; the observed hash is recorded and compared at the next scan or checkpoint | Lower delay, but damage can spread before detection |

Use verify-on-read for text objects in normal use. Use audit mode for the KV cache, and for every experiment on spreading faults, including B5 and the demo: with verify-on-read, no reader ever sees bad bytes, so observed hashes make no difference. In audit mode the client hashes the bytes it received, in the background, and the step waits for that hash only when it commits.

### Capturing dependencies

Every agent action runs inside a step. Whatever it reads becomes a parent of whatever it writes. A step is a **registered function**, not a `with` block, because recovery has to be able to call it again:

```python
@fs.step(effect="pure")
def summarise(s, doc_name, out):
    doc = s.get(doc_name)                 # dependency recorded, with its hash
    prev = s.get("tools/search_2")
    s.put(out, run_llm(doc, prev), kind="answer")

fs.ingest("docs/policy", data)            # external input
summarise("docs/policy", "answers/summary")
```

A step's arguments must be plain data, since they are stored. Its outputs become visible together when it commits.

This may record a dependency the model ignored, but never misses one that went through the API. A missed dependency would break correctness; an extra one only costs efficiency. **Block any path that reads state without the API.**

---

## 5. Rollback algorithm

### Rules that must always hold

| # | Invariant |
|---|---|
| I1 | **Closed:** no live version depends on a dead one |
| I2 | **Minimal:** every version undone is a root (bad reader, lost or revoked) or depends on one |
| I3 | **Consistent:** if a checkpoint contains a version, it also contains that version's parents |
| I4 | **Verified:** nothing resumes until every live object's hash matches. A repaired KV cache is checked against a numeric tolerance instead |

For I1, `missing` counts as live, and `needs_review` counts as dead.

### Finding the affected set **[Tested]**

I1 and I2 held on 3,000 random dependency graphs with this code:

```python
from collections import deque

def tainted(edges, bad_reads=(), lost=(), revoked=()):
    """edges: (child, parent) pairs.
    bad_reads: children that read bytes whose hash != the parent's recorded hash.
    lost: versions destroyed by a crash. revoked: versions declared bad."""
    children = {}
    for child, parent in edges:
        children.setdefault(parent, []).append(child)
    dead = set(bad_reads) | set(lost) | set(revoked)
    queue = deque(dead)
    while queue:
        for c in children.get(queue.popleft(), ()):
            if c not in dead:
                dead.add(c)
                queue.append(c)
    return dead
```

Notice that a tampered object (F1) is **not** itself a root. Its recorded version was fine; only its bytes changed. Restore those bytes, and treat the readers with a mismatched hash as the roots.

### Recovery steps

```
1. FREEZE    admit no new steps; bump the epoch
2. SCOPE     compute the affected set; record it for the report
3. MARK      set those versions to dead in one database transaction
4. RESTORE   F1: copy good bytes back from the checkpoint store
             F2: wait for a replacement node; load its surviving live versions
5. RECOMPUTE the client re-runs dead steps in step order (see the table below)
6. KV        trim to the last valid token and recompute the rest
7. VERIFY    check hashes and invariants; if anything is wrong, go back to 2
8. RESUME    admit new steps
```

The freeze is global because the affected set is not known until step 2. Healthy versions are untouched. A step already running may commit only if everything it read is still live.

If only some of a step's outputs are dead, the whole step re-runs but only the dead outputs are replaced.

| Dead step's effect | Action |
|---|---|
| `pure` (LLM call, calculation) | Re-run |
| `idempotent` (safe to repeat with the same key) | Re-run with the same idempotency key |
| `external` (email, payment) | **Never re-run automatically.** Mark `needs_review` |
| Any effect, but the output was revoked | Do not re-run: it would produce the same bad value. Mark `needs_review` until a replacement is supplied |

Steps that depend on something in `needs_review` are `blocked`. `supply(version, data)` fills the gap and re-runs them.

A lost result from an `external` step is a special case: the action may have happened even though its record is gone. Write an "about to run" record to the coordinator before running any external step.

---

## 6. KV cache handling

The KV cache is **derived state**: it can always be rebuilt from text. It also has a useful property: entries for token *n* depend only on tokens up to *n*. So a change at token 400 leaves tokens 0–399 valid.

**[Tested]** on a tiny random Llama-architecture model with Transformers 5.27.1: a cache built from a 600-token input tampered at token 400 was trimmed to 400 tokens and the last 200 recomputed. The result matched a full recompute to within 1e-5. A repeat run differed by up to 9e-8 in one layer, so do not rely on byte equality.

```python
def repair(model, cache, good_ids, valid_len):
    """Keep the first valid_len tokens and recompute the rest."""
    valid_len = min(valid_len, good_ids.shape[1], cache.get_seq_length())
    drop = cache.get_seq_length() - valid_len
    if drop:
        cache.crop(-drop)              # negative = remove this many tokens
    if valid_len == good_ids.shape[1]:
        return None                    # nothing to recompute
    return model(good_ids[:, valid_len:], cache=cache, use_cache=True)
```

**In the running system** (`apps/w1_kv.py`) the cache is stored as one immutable object per turn, so recovery needs no trimming. A bad segment is rebuilt from the segments before it. If it comes back byte-identical, later segments stay valid; if not, everything computed from it is undone. Checkpoints are incremental for the same reason: only new segments are written.

There are two ways to find `valid_len` when repairing a cache in memory. If the **text** changed, it is the position of the first different token. If the **cache** was corrupted, a hash only identifies a whole segment, so it is the start of the first bad segment (128 tokens in `kv.py`).

Transformers 5.27.1 rejects a positive `crop()` value, although older tutorials use one. **Pin your version:** 5.27.1 already accepts `cache=` and deprecates `past_key_values`. This trick also works only for normal full-attention models, not for sliding-window or recurrent ones.

### Real cache sizes at 4,096 tokens, fp16 **[Computed]**

| Model | Size | Use it for |
|---|---|---|
| Qwen2.5-1.5B | 112 MiB | Daily development on a laptop |
| Qwen2.5-7B | 224 MiB | Crossover study |
| Llama-3.1-8B | 512 MiB | Crossover study (needs access approval) |
| Llama-2-7B | 2,048 MiB | Shows why older estimates were larger |

### Checkpoint or recompute?

Let `W` = time to write a checkpoint, `R` = time to restore it, `P` = time to recompute, and `f` = expected failures per checkpoint interval.

> **Checkpointing is worth it only when `f × (P − R) > W`.**

Example with invented numbers: `W` = 0.5 s, `R` = 0.4 s, `P` = 5.4 s gives `f > 0.1`, so checkpoint only if you expect more than one failure per ten intervals. The guess was that failures are far rarer than that, so recomputing would win. **Measured on Qwen2.5-1.5B, the break-even is much lower** (2.1% at 4,096 tokens, and 0.5% for incremental checkpoints), so the guess does not hold in general: see [RESULTS.md](RESULTS.md).

Two things to include so the comparison is fair:

- **Incremental checkpoints.** The cache only grows, so save just the new tokens. This makes `W` much smaller and may reverse the answer.
- **Real disk writes.** Call `fsync` (`F_FULLFSYNC` on macOS), and keep the file out of the page cache before timing a restore. Otherwise you are measuring RAM.

---

## 7. Distributed checkpoints

Use a simple stop-and-save protocol. Agent steps take seconds, so a short pause is acceptable.

```
Coordinator                         Each node
  admit no new steps; wait for running ones
  any bad read recorded? -> abort and recover
  PREPARE(versions + hashes) ---->  verify hashes; write new objects to the store
             <--------------------  READY, or the list of bad objects
  all READY?
    yes: write manifest, fsync, atomic rename = COMMITTED
         record its id and hash in the database
    no or timeout:
         ABORT; the previous checkpoint stays valid
  admit steps again
```

Nodes need no COMMIT or ABORT message, because the coordinator controls which steps run.

- Objects are stored by hash, so unchanged ones cost nothing.
- A checkpoint exists only once its manifest is renamed into place. A crash before that leaves the old one intact. A crash just after it is repaired at restart, when the coordinator records any manifest it finds in the store.
- A hash mismatch during `PREPARE` aborts the checkpoint and starts recovery.
- Checking hashes is not enough: in audit mode an object can have good bytes that were computed from bad ones. So the coordinator also checks every `observed_hash` first.
- `policy = recompute` objects are listed in the manifest without their bytes.

**Without the pause:** `snapshot()` holds new steps back only while the coordinator lists the live versions, then saves them in the background. Chandy–Lamport markers are not needed: versions never change, and each step's reads and outputs are recorded in one transaction, so the database at any instant is a consistent cut. The epoch is checked again before the commit, and a recovery in between cancels the snapshot. Pause times are in [RESULTS.md](RESULTS.md).

### Orphans, worked through

1. Checkpoint 4 commits.
2. The tool node creates `tools/7`. The inference node reads it and writes `answers/9`.
3. The tool node crashes. `tools/7` was never checkpointed, so it is lost.
4. `answers/9` is intact on a healthy node, but it is based on something that no longer exists. Re-running the tool might give a different result.
5. StateFS marks `tools/7` lost, finds `answers/9`, and re-runs both. Unrelated branches are untouched.

This is the best single example for your presentation.

---

## 8. Workloads and baselines

**Selective rollback only helps if some work is independent.** Simulated share of work kept after one random fault in a 40-step run, where parallel branches end in one merge step **[Tested]**:

| Workload shape | Selective rollback | Keep only steps before the fault |
|---|---|---|
| Linear chat | 49% | 49% |
| 2 parallel branches | 73% | 49% |
| 4 parallel branches | 84% | 49% |
| 8 parallel branches | 90% | 49% |

| Workload | Shape | Purpose |
|---|---|---|
| W1 Linear chat | Every turn depends on all earlier ones | Honest control: expect no gain |
| W2 Research agent | Several documents summarised in parallel, then merged | Main workload; vary the number of branches |
| W3 Tool chain | Call 3 uses call 2, plus unrelated calls | The proposal's own example |
| W4 Shared document | Many sessions read one document | Poisoned-document scenario |

Use **scripted agents**: the sequence of steps is fixed, the LLM fills in text, and decoding is greedy. A free-roaming agent takes a different path each run and makes comparisons meaningless.

| Baseline | Behaviour |
|---|---|
| B1 Full restart | Start from the beginning |
| B2 Recompute from text | Keep the conversation text, rebuild everything else |
| B3 Log replay | Cut at the fault, reuse saved outputs before it, re-run everything after |
| B4 Full checkpoint rollback | Return every node to the last checkpoint |
| B5 StateFS without observed hashes | Shows what that feature contributes. A coordinator flag (`--no-observed-hash`), run in audit mode |

B1–B4 are coordinator modes (`--rollback`, see `widen()` in `recovery.py`). They get StateFS's own diagnosis of the fault, which favours them. Outside a chat there are no turns to keep, so B2 equals B1.

The LLM in the tests is a deterministic stand-in (`apps/llm.py`), so final answers can be compared exactly. With a real LLM, compare invariants instead (section 12).

**Give B3 saved outputs.** A log replay that re-runs successful LLM calls is a weak opponent, and reviewers will say so.

---

## 9. Repository layout

```
StateFS/
  statefs/
    model.py         # schema, hashing, placement, errors
    client.py        # step / get / put / ingest, re-runs
    coordinator.py   # RPC handlers + SQLite
    node.py          # object storage, hashing
    graph.py         # tainted(), I1 and I2 checks
    recovery.py      # mark, plan, baselines B1-B4
    checkpoint.py    # blob store (local or over the network), manifests
    monitor.py       # heartbeats, integrity scans
    kv.py            # KV segments, repair, save/load
    rpc.py           # asyncio streams + msgpack, length-prefixed
    cluster.py       # local processes, restarts
  apps/        llm.py  w1_chat.py  w1_kv.py  w2_research.py  w3_tools.py  w4_shared.py  __main__.py
  faults/      injector.py  scenarios.yaml
  bench/       kv_crossover.py  recovery.py  overhead.py  pauses.py  real_llm.py  plots.py
  demo/        serve.py  index.html
  docs/        lancet.md  report.md
  tests/       test_graph.py  test_checkpoint.py  test_recovery.py  test_kv.py  test_random_faults.py
               test_workloads.py  test_deploy.py  containers.sh
  run_tests.sh       # the whole suite, in parallel
  RESULTS.md         # measurements
  Dockerfile  docker-compose.yml
```

| Need | Choice |
|---|---|
| Models | PyTorch, Transformers (pinned) |
| Metadata | SQLite in WAL mode |
| RPC | `asyncio` streams + `msgpack` |
| Tensors | `safetensors` (never `pickle` for restored data) |
| Property tests | `pytest`, `hypothesis` |
| GPU, for the 7–8B runs | Kaggle or Colab; benchmark the KV study there, on one node |

---

## 10. Week-by-week plan

**Status (31 December 2026):** everything in this table is built and passes its gate, except where a person or other hardware is needed:

- **Real laptops (week 9):** not tried. Nothing in the code should stand in the way: nodes need only the coordinator's address, and StateFS recovers from a killed node in Docker containers that share no storage (`tests/containers.sh`).
- **7–8B models (week 1):** they do not fit on the development laptop. The KV study covers Qwen2.5-0.5B and 1.5B. On a GPU machine, run `bench/kv_crossover.py --device cuda --model Qwen/Qwen2.5-7B`.
- **Lancet (week 1):** [docs/lancet.md](docs/lancet.md) compares the two from an AI's reading of the full paper. The team still has to read it.
- **Report (week 12):** [docs/report.md](docs/report.md) is a full draft for the team to check and rewrite in its own words.

| Week | Build | Gate |
|---|---|---|
| **1** | KV study: prefill vs save vs load, at 512–4,096 tokens. Read Lancet | First crossover table; written list of differences from Lancet |
| **2** | Data model, `step/get/put`, hashing, deterministic LLM stand-in, W3 on one node | Dependency graph of a run matches a hand-drawn one |
| **3** | RPC, three node processes, Docker Compose | W3 runs across nodes with the same result |
| **4** | Heartbeats, membership, epochs, integrity scan | Kill, freeze and tamper are all detected; delay recorded |
| **5** | Blob store and checkpoint protocol | Crash at **every** protocol step leaves a valid checkpoint |
| **6** | Restore a node from a checkpoint; incremental KV checkpoint | Replacement node matches by hash |
| **7** | `tainted()`, replay order, F1 and F3 recovery | I1 and I2 pass under `hypothesis`; no path reads state without the API |
| **8** | F2 orphans, F4 KV repair, external effects | The orphan example in section 7 works end to end |
| **9** | W1, W2, W4; move to real laptops; F5 | 100 random faults, zero invariant violations |
| **10** | Baselines B1–B5 | All produce the fault-free answer with the deterministic LLM stand-in |
| **11** | Full benchmark runs | Every table in section 11 filled |
| **12** | Plots, demo page, report, buffer | Demo succeeds 5 times in a row |

**If you fall behind,** cut in this order: Chandy–Lamport, W4, real laptops (keep containers), B2. Never cut F2, B3, B5 or the invariant tests. B5 is only a flag, and it is the sole evidence for contribution 2.

### Splitting the work (4 people)

| Role | Owns |
|---|---|
| Graph and recovery | Data model, `tainted()`, recovery manager, invariants |
| Distributed | RPC, membership, checkpoint protocol |
| LLM and KV | Workloads, KV repair, crossover study |
| Evaluation | Fault injector, baselines, plots |

For your resume, aim for **Graph and recovery** or **Distributed**.

---

## 11. Evaluation

Run each condition at least 20 times with fixed seeds. Report the median and p95.

| Question | Measure | Vary |
|---|---|---|
| How much work is saved? | Share of steps kept; LLM calls and tokens re-run | Branching factor, fault position |
| How fast is recovery? | Fault → alert → recovered, separately | Fault type, state size |
| What does it cost when nothing fails? | Slowdown vs no StateFS; checkpoint time and storage | Checkpoint interval, verify mode |
| Is it correct? | Invariant violations; hash matches; final answer vs fault-free run (deterministic stand-in only) | All faults |
| Checkpoint or recompute? | `W`, `R`, `P`, and the crossover `f` | Context length, full vs incremental |
| Does the observed hash matter? | Work kept: StateFS vs B5 | Delay between tampering and detection |

**Correctness check:** the script knows which objects it corrupted, so it can compute the expected affected set on its own. Compare that with what StateFS rolled back. Report both missed objects (must be zero) and unnecessary ones.

**Key figure:** work retained (y) against branching factor (x), one line per system. The lines should meet at 1 and separate as branching grows. Showing where your system does **not** help makes the rest more believable.

---

## 12. Risks

| Risk | Likelihood | Response |
|---|---|---|
| Lancet or a newer paper covers your main claim | **High** | Read it in week 1; lead with multi-node orphans, then whichever of observed hashes and the KV study it does not cover |
| Re-run LLM steps give different text | High | Greedy decoding and pinned versions; judge by invariants, not identical text |
| A hidden read bypasses the API | Medium | The client refuses direct calls inside a step, and a test checks what every workload step can reach. A step that reads a file or global itself is still not caught at run time |
| No strong GPU | Medium | Develop on 1.5B; use Kaggle or Colab only for the KV study |
| Checkpoint pause too long | Medium | Incremental KV; background writes after hashing |
| Demo looks abstract | High | Build the graph view in section 13 |

---

## 13. Demo script

1. Run the research agent with 4 branches, in **audit mode**, showing its dependency graph live.
2. Tamper with one document before its branch reads it. The document turns red in the graph; at the next scan, only that branch and the final merge turn orange.
3. StateFS repairs that branch and the merge while the other three branches stay green.
4. **Kill the tool node** after it has produced results that are not checkpointed yet. Show the orphan on another machine being found and re-run.
5. Run the same fault under log replay, and compare LLM calls re-run.
6. Finish with the crossover chart.

A simple HTML page (`demo/index.html`) that polls the coordinator and colours the graph is enough, and it is what people will remember.

---

## 14. Resume line

Fill in only with measured numbers:

> Built a distributed state layer for LLM agents with dependency-aware rollback and coordinated checkpoints; retained **X%** of completed work after node crashes and data tampering, versus **Y%** for log replay, with zero consistency violations across **N** injected faults.

**Be ready to explain:** what an orphan is; why linear chats gain nothing; why a tampered object's early readers are still valid; when recomputing a KV cache beats saving it.

---

## 15. First five days

| Day | Do this |
|---|---|
| 1 | Agree on the section 1 changes. Read Lancet and list the differences |
| 2 | Pin Python, PyTorch and Transformers; run Qwen2.5-1.5B locally |
| 3 | Time prefill at 512, 1,024, 2,048 and 4,096 tokens |
| 4 | Time saving and loading the same caches, with `fsync` and a cleared page cache |
| 5 | Draw the dependency graph for W3 on paper and agree on the schema |
