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
| 3 | If an object is tampered with, everything downstream is invalid | Only steps that read it **after** the tampering are affected. Earlier readers saw good bytes | Record the hash each reader actually observed (section 4) |
| 4 | Restore from the newest trusted checkpoint | A checkpoint taken after silent corruption would save the bad state | Verify every object before a checkpoint can commit |
| 5 | SHA-256 detects tampering | It does not if the attacker can rewrite the stored hash as well | State the threat model (section 3); keep manifests on the coordinator |
| 6 | "KV tensor equality" proves correctness | A rebuilt cache can differ in low-order bits if computed with different batch shapes, threads or hardware | Use equality when the setup is identical, otherwise a numeric tolerance |

### How StateFS differs from existing work

This area moved quickly in 2026, and **dependency-guided rollback for agents is no longer new by itself**. Read these before finalising your claims.

| Work | What it does | What it leaves open |
|---|---|---|
| [Lancet](https://arxiv.org/abs/2612.19986) (Dec 2026) | Dependency-guided rollback over filesystem state and agent context | **Closest match. Read it in full first.** Only short excerpts were available for this plan |
| [Dependency-Guided Rollback Repair](https://arxiv.org/abs/2608.10502) (Aug 2026) | Dependency graph over agent memory, then selective replay | Assumes the fault is already diagnosed; single runtime; no node crashes or KV cache |
| [DART](https://arxiv.org/abs/2605.23311) (2026) | Picks restore points that respect committed downstream work | Needs explicit control flow and recovery boundaries |
| [Session State Recovery](https://arxiv.org/abs/2612.00477) (Dec 2026) | Measures what a crashed agent must restore | No selective rollback; no multiple nodes; KV restore not evaluated separately |
| [AgentRewind](https://arxiv.org/abs/2608.14380), [Planarian](https://arxiv.org/abs/2609.35366) | Restore agent and environment to an earlier point | Rolls back to a point in time rather than by dependency |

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
   | heartbeat + version records|     | restore    |    |
   v        |                   v     |            v    |
 COORDINATOR: metadata + dependency graph, membership, checkpoint
              protocol, monitor, recovery manager
                 |
                 v
          Checkpoint store (separate disk/process)
```

Start with three processes on one machine using Docker Compose. Move to three laptops in week 9 without changing code.

| Component | Responsibility |
|---|---|
| Client library | `put`, `get`, `step`; records dependencies automatically |
| Node | Holds objects in memory; hashes on read; answers checkpoint and restore commands |
| Coordinator | Single source of truth for versions and dependencies (SQLite) |
| Monitor | Heartbeats plus background integrity scans |
| Recovery manager | Computes the affected set, builds a plan, runs it, verifies it |
| Checkpoint store | Content-addressed files plus committed manifests |

The coordinator is a single point of failure. Say so in the report. Its database can be restarted from disk.

---

## 3. Fault model

| ID | Fault | How it is detected | What must be undone |
|---|---|---|---|
| **F1** | Stored bytes change (tampering, bit flip) | Hash mismatch on read or scan | Restore the object; undo only readers that observed the wrong hash |
| **F2** | Node crash | Missed heartbeats | Versions newer than the last checkpoint are lost; undo their dependents on **all** nodes |
| **F3** | Content was valid but is declared bad (poisoned document, wrong tool result) | External call: `revoke(version)` | The version and all its descendants |
| **F4** | KV cache corrupted | Hash mismatch on a segment | Trim to the last good token and recompute; undo output generated from the bad cache |
| **F5** | Several of the above | Combination | Union of the affected sets |

**Threat model:** the fault injector can change a node's memory or files directly, bypassing the API. It cannot change the coordinator or checkpoint store. Malicious nodes and network attackers are out of scope.

**Not promised:** StateFS cannot decide that content is semantically wrong (F3 needs an outside signal), and it cannot undo real-world actions such as a sent email.

---

## 4. Data model

Versions are **immutable**. An object is a name that points at its current version. "Changing" an object creates a new version.

```sql
CREATE TABLE version (
  id          TEXT PRIMARY KEY,      -- "conv/7@3"
  object      TEXT NOT NULL,
  kind        TEXT NOT NULL,         -- turn | doc | tool | answer | kv
  node        TEXT NOT NULL,
  hash        TEXT NOT NULL,         -- SHA-256 of the bytes
  size        INTEGER NOT NULL,
  step        INTEGER NOT NULL,      -- step that created it
  policy      TEXT NOT NULL,         -- checkpoint | recompute
  effect      TEXT NOT NULL,         -- pure | idempotent | external
  status      TEXT NOT NULL          -- live | dead | needs_review
);
CREATE TABLE dep (
  child         TEXT NOT NULL,
  parent        TEXT NOT NULL,
  dep_type      TEXT NOT NULL,       -- data | context | derived
  observed_hash TEXT NOT NULL,       -- what the child really read
  span_start    INTEGER,             -- token range, for kv and context
  span_end      INTEGER,
  PRIMARY KEY (child, parent)
);
CREATE TABLE checkpoint (
  epoch INTEGER PRIMARY KEY, manifest_hash TEXT NOT NULL, committed_at REAL
);
```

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
| **Audit** | The read continues; the hash is compared in the background | Lower delay, but damage can spread before detection |

Use verify-on-read for text objects. Use audit mode for the KV cache, and to create the spreading faults your evaluation needs.

### Capturing dependencies

Every agent action runs inside a step. Whatever it reads becomes a parent of whatever it writes:

```python
with fs.step("summarise", effect="pure") as s:
    doc = s.get("docs/policy")            # dependency recorded, with its hash
    prev = s.get("tools/search_2")
    s.put("answers/summary", run_llm(doc, prev), kind="answer")
```

This may record a dependency the model ignored, but never misses one that went through the API. A missed dependency would break correctness; an extra one only costs efficiency. **Block any path that reads state without the API.**

---

## 5. Rollback algorithm

### Rules that must always hold

| # | Invariant |
|---|---|
| I1 | **Closed:** no live version depends on a dead one |
| I2 | **Minimal:** every dead version is a faulty root or depends on one |
| I3 | **Consistent:** if a checkpoint contains a version, it also contains that version's parents |
| I4 | **Verified:** nothing resumes until every restored object's hash matches |

### Finding the affected set **[Tested]**

I1 and I2 held on 3,000 random dependency graphs with this code:

```python
from collections import deque

def tainted(versions, edges, bad_reads, lost, revoked):
    """versions: set of ids. edges: (child, parent) pairs.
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
1. FREEZE    pause steps that touch affected objects; bump the epoch
2. SCOPE     compute the affected set; record it for the report
3. MARK      set those versions to dead in one database transaction
4. RESTORE   F1: copy good bytes back from the checkpoint store
             F2: start a replacement node; load its checkpointed live versions
5. RECOMPUTE re-run dead steps in dependency order (see the table below)
6. KV        trim to the last valid token and recompute the rest
7. VERIFY    check hashes and invariants I1–I4
8. RESUME    unfreeze
```

| Dead step's effect | Action |
|---|---|
| `pure` (LLM call, calculation) | Re-run |
| `idempotent` (safe to repeat with the same key) | Re-run with the same idempotency key |
| `external` (email, payment) | **Never re-run automatically.** Mark `needs_review` |

A lost result from an `external` step is a special case: the action may have happened even though its record is gone. Write an "about to run" record to the coordinator before running any external step.

---

## 6. KV cache handling

The KV cache is **derived state**: it can always be rebuilt from text. It also has a useful property: entries for token *n* depend only on tokens up to *n*. So a change at token 400 leaves tokens 0–399 valid.

**[Tested]** on a tiny random Llama-architecture model with Transformers 5.27.1: a cache built from a 600-token input tampered at token 400 was trimmed to 400 tokens and the last 200 recomputed. The result was **byte-identical** to a full recompute.

```python
def repair_kv(model, cache, good_ids, valid_len):
    """Keep the first valid_len tokens and recompute the rest."""
    if valid_len >= good_ids.shape[1]:
        return None                    # nothing to recompute
    drop = cache.get_seq_length() - valid_len
    if drop > 0:
        cache.crop(-drop)              # negative = remove this many tokens
    return model(good_ids[:, valid_len:], past_key_values=cache, use_cache=True)
```

Current Transformers rejects a positive `crop()` value, although older tutorials use one. **Pin your version:** 5.27.1 also warns that `past_key_values` will be renamed to `cache`. This trick also works only for normal full-attention models, not for sliding-window or recurrent ones.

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

Example with invented numbers: `W` = 0.5 s, `R` = 0.4 s, `P` = 5.4 s gives `f > 0.1`, so checkpoint only if you expect more than one failure per ten intervals. Failures are normally far rarer, so recomputing will probably win. **That is a hypothesis to test, not a result.**

Two things to include so the comparison is fair:

- **Incremental checkpoints.** The cache only grows, so save just the new tokens. This makes `W` much smaller and may reverse the answer.
- **Real disk writes.** Call `fsync`, and clear the page cache before timing a restore. Otherwise you are measuring RAM.

---

## 7. Distributed checkpoints

Use a simple stop-and-save protocol. Agent steps take seconds, so a short pause is acceptable.

```
Coordinator                         Each node
  PREPARE(epoch) ---------------->  finish the current step, hold new writes
                                    verify hashes; write new objects to the store
             <--------------------  READY(epoch, list of versions + hashes)
  all READY?
    yes: write manifest, fsync, atomic rename = COMMITTED
         COMMIT(epoch) ---------->  resume
    no or timeout:
         ABORT(epoch) ----------->  resume; the previous checkpoint stays valid
```

- Objects are stored by hash, so unchanged ones cost nothing.
- A checkpoint exists only once its manifest is renamed into place. A crash before that leaves the old one intact.
- A hash mismatch during `PREPARE` aborts the checkpoint and starts recovery.
- `policy = recompute` objects are listed in the manifest without their bytes.

**Stretch:** replace the pause with Chandy–Lamport snapshots and compare the pause times.

### Orphans, worked through

1. Checkpoint 4 commits.
2. The tool node creates `tools/7`. The inference node reads it and writes `answers/9`.
3. The tool node crashes. `tools/7` was never checkpointed, so it is lost.
4. `answers/9` is intact on a healthy node, but it is based on something that no longer exists. Re-running the tool might give a different result.
5. StateFS marks `tools/7` lost, finds `answers/9`, and re-runs both. Unrelated branches are untouched.

This is the best single example for your presentation.

---

## 8. Workloads and baselines

**Selective rollback only helps if some work is independent.** Simulated share of work kept after one random fault in a 40-step run **[Tested]**:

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
| B5 StateFS without observed hashes | Shows what that feature contributes |

**Give B3 saved outputs.** A log replay that re-runs successful LLM calls is a weak opponent, and reviewers will say so.

---

## 9. Repository layout

```
statefs/
  statefs/
    client.py        # step / get / put
    model.py         # Version, Dep, policies
    coordinator.py   # RPC handlers + SQLite
    node.py          # object storage, hashing
    graph.py         # tainted(), replay order
    checkpoint.py    # prepare / commit, blob store
    monitor.py       # heartbeats, integrity scans
    recovery.py      # plan and execute
    kv.py            # KV segments, repair, save/load
    rpc.py           # asyncio streams + msgpack, length-prefixed
  apps/        w1_chat.py  w2_research.py  w3_tools.py  w4_shared.py
  baselines/   restart.py  recompute.py  log_replay.py  full_rollback.py
  faults/      injector.py  scenarios.yaml
  bench/       kv_crossover.py  recovery.py  plots.py
  tests/       test_graph.py  test_checkpoint.py  test_recovery.py
  docker-compose.yml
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

| Week | Build | Gate |
|---|---|---|
| **1** | KV study: prefill vs save vs load, at 512–4,096 tokens. Read Lancet | First crossover table; written list of differences from Lancet |
| **2** | Data model, `step/get/put`, hashing, W3 on one node | Dependency graph of a run matches a hand-drawn one |
| **3** | RPC, three node processes, Docker Compose | W3 runs across nodes with the same result |
| **4** | Heartbeats, membership, epochs, integrity scan | Kill, freeze and tamper are all detected; delay recorded |
| **5** | Blob store and checkpoint protocol | Crash at **every** protocol step leaves a valid checkpoint |
| **6** | Restore a node from a checkpoint; incremental KV checkpoint | Replacement node matches by hash |
| **7** | `tainted()`, replay order, F1 and F3 recovery | I1 and I2 pass under `hypothesis` |
| **8** | F2 orphans, F4 KV repair, external effects | The orphan example in section 7 works end to end |
| **9** | W1, W2, W4; move to real laptops; F5 | 100 random faults, zero invariant violations |
| **10** | Baselines B1–B5 | All produce correct final results |
| **11** | Full benchmark runs | Every table in section 11 filled |
| **12** | Plots, report, demo, buffer | Demo succeeds 5 times in a row |

**If you fall behind,** cut in this order: Chandy–Lamport, W4, B5, real laptops (keep containers). Never cut F2, B3 or the invariant tests.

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
| Is it correct? | Invariant violations; hash matches; final answer vs fault-free run | All faults |
| Checkpoint or recompute? | `W`, `R`, `P`, and the crossover `f` | Context length, full vs incremental |
| Does the observed hash matter? | Work kept: StateFS vs B5 | Delay between tampering and detection |

**Correctness check:** the script knows which objects it corrupted, so it can compute the expected affected set on its own. Compare that with what StateFS rolled back. Report both missed objects (must be zero) and unnecessary ones.

**Key figure:** work retained (y) against branching factor (x), one line per system. The lines should meet at 1 and separate as branching grows. Showing where your system does **not** help makes the rest more believable.

---

## 12. Risks

| Risk | Likelihood | Response |
|---|---|---|
| Lancet or a newer paper covers your main claim | **High** | Read it in week 1; lead with multi-node orphans and the KV study |
| Re-run LLM steps give different text | High | Greedy decoding and pinned versions; judge by invariants, not identical text |
| A hidden read bypasses the API | Medium | Workloads get state only through `step`; add a test that fails otherwise |
| No strong GPU | Medium | Develop on 1.5B; use Kaggle or Colab only for the KV study |
| Checkpoint pause too long | Medium | Incremental KV; background writes after hashing |
| Demo looks abstract | High | Build the graph view in section 13 |

---

## 13. Demo script

1. Run the research agent with 4 branches, showing its dependency graph live.
2. Tamper with one document. Its node turns red, then only the affected branch turns orange.
3. StateFS repairs that branch while the other three stay green.
4. **Kill the tool node.** Show the orphan on another machine being found and re-run.
5. Run the same fault under log replay, and compare LLM calls re-run.
6. Finish with the crossover chart.

A simple HTML page that polls the coordinator and colours the graph is enough, and it is what people will remember.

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
