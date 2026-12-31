# Results

Measured on 30–31 December 2026 on one Apple M4 laptop (16 GB, macOS), with the coordinator and all three nodes as local processes. The agents are scripted, and except in the KV study and the real-model run the LLM is an instant, deterministic stand-in.

## Main findings

1. **StateFS keeps more work than log replay when the work branches and the fault is tampering or a bad result.** With 8 branches it keeps 91% against 53% after tampering, and 86% against 39% after a result is declared bad.
2. **After a node crash it keeps exactly as much as log replay**, in every workload. A crash loses whatever the node made since the last checkpoint, which here is a run of recent steps, and log replay cuts at the same place.
3. **In a linear chat it gains nothing**, as expected.
4. **For Qwen2.5-1.5B, saving the KV cache pays off at quite low failure rates:** above about 1 failure in 48 checkpoint intervals at 4,096 tokens, or 1 in 200 if only new tokens are saved.
5. **On a real model, StateFS repeated 4 LLM calls after tampering, against 10–13 for log replay**, and every repaired answer matched the fault-free one.
6. **A snapshot stops the application for about 0.3 ms** whatever the state size, against 123 ms for a stop-and-save checkpoint of 128 MiB.
7. **StateFS undid exactly the right objects** in all 420 of its benchmark runs: none missed, none undone needlessly, judged by the fault injector's own prediction.

## Work kept after one fault

Mean share of finished results that survive, over 20 seeds, with a checkpoint every 8 steps. W2 always has 25 steps, so only its shape changes. Tampering is found 4 steps later.

| Fault | Branches | StateFS | Log replay (B3) | Checkpoint rollback (B4) | No observed hashes (B5) |
|---|---|---|---|---|---|
| Tampering | 1 | 64% | 64% | 39% | 32% |
| | 2 | 85% | 73% | 41% | 67% |
| | 4 | 89% | 65% | 39% | 81% |
| | 8 | 91% | 53% | 31% | 90% |
| Node crash | 1 | 57% | 57% | 55% | – |
| | 2 | 64% | 64% | 58% | – |
| | 4 | 71% | 71% | 57% | – |
| | 8 | 50% | 50% | 43% | – |
| Result declared bad | 1 | 39% | 39% | 16% | – |
| | 2 | 67% | 39% | 14% | – |
| | 4 | 79% | 39% | 29% | – |
| | 8 | 86% | 39% | 15% | – |

Full restart (B1) keeps 0% by definition. B5 differs only for tampering. Medians and the worst 5% are in the benchmark's output.

| Other workloads | Fault | StateFS | Log replay (B3) | Checkpoint rollback (B4) |
|---|---|---|---|---|
| Linear chat (W1) | Tampering | 74% | 74% | 64% |
| | Node crash | 75% | 75% | 75% |
| | Result declared bad | 39% | 39% | 32% |
| Shared document (W4) | Tampering | 92% | 62% | 39% |
| | Node crash | 55% | 55% | 55% |
| | Result declared bad | 86% | 39% | 16% |

**The means hide a wide spread.** After a crash, the worst runs kept nothing in every workload, because the fault came before any result had been checkpointed.

### What observed hashes add

They help only when a good copy of the tampered object is stored. Otherwise the object is lost, and all its readers go anyway. The clearest case is a document that every session reads, tampered with at a random time:

| Steps until detection | StateFS | Without observed hashes (B5) |
|---|---|---|
| 0 | 100% | 0% |
| 4 | 88% | 0% |
| 8 | 85% | 0% |

This scenario was chosen to show the feature at its best. In the general W2 runs above, the gain shrinks from 32 points with one branch to 1 point with eight.

## On a real model

W2 with 4 branches on Qwen2.5-1.5B, greedy decoding, up to 40 new tokens per call. One of the four documents is changed before its branch reads it, and a scan after the last step finds it. One run per document and system.

| System | LLM calls repeated | Tokens repeated (read + written) | Recovery |
|---|---|---|---|
| StateFS | 4, 4, 4, 4 | 334, 282, 349, 369 | 2.9–4.5 s |
| Log replay (B3) | 13, 12, 11, 10 | 896, 832, 778, 710 | 9.3–11.3 s |
| Full restart (B1) | 13 each | 896 each | 11.3–11.8 s |

All 12 repaired answers matched the fault-free run, with no violations. For the fourth document the tampering had not changed the final answer; it was repaired anyway.

## Detection and recovery time

20 runs each, W2 with 4 branches, heartbeat timeout 1 s, a scan every 0.25 s, small objects.

| Fault | Detected, median (p95) | Recovered after that, median (p95) |
|---|---|---|
| Tampering | 0.09 s (0.21 s) | 0.01 s (0.01 s) |
| Node killed | 0.08 s (0.13 s) | 0.01 s (0.11 s) |
| Node frozen | 0.94 s (1.03 s) | 0.14 s (0.16 s) |
| Result declared bad | reported by the caller | 0.01 s (0.02 s) |

- A killed node is noticed when its replacement registers, and the local supervisor restarts it at once. On separate machines, expect the heartbeat timeout instead, as for a frozen node.
- A checkpoint was taken just before each fault, and re-run steps are instant. With a real LLM, re-running them would dominate.

Recovery time grows with the state a crashed node must load again. Here everything was checkpointed, so nothing is re-run (median of 5):

| State on the node | 1 MiB | 16 MiB | 128 MiB | 512 MiB |
|---|---|---|---|---|
| Recovery | 10 ms | 21 ms | 107 ms | 402 ms |

## Cost when nothing fails

Each step reads one object and writes one. 60 steps, with a checkpoint every 10.

| Object size | Plain Python | Verify on read | Audit | Checkpoint |
|---|---|---|---|---|
| 1 KiB | under 0.01 ms | 0.75 ms | 0.75 ms | 2.5 ms |
| 1 MiB | 0.08 ms | 2.3 ms | 2.0 ms | 28–31 ms |
| 16 MiB | 1.5 ms | 31 ms | 19 ms | 440–486 ms |

Every version is kept in the store and nothing is ever deleted, so 61 versions of 16 MiB take 976 MiB.

### Stop-and-save checkpoint or snapshot

Medians of 5 runs, with the new state in 8 objects.

| New state | Stop-and-save: application stopped | Snapshot: application stopped | Snapshot: until committed |
|---|---|---|---|
| 1 MiB | 5.1 ms | 0.24 ms | 5.4 ms |
| 16 MiB | 20 ms | 0.27 ms | 31 ms |
| 128 MiB | 123 ms | 0.29 ms | 212 ms |

Steps that ran during a snapshot were no slower than steps on an idle system. The price is that the snapshot takes longer to commit, and a fault in that time cancels it.

Mean time per step when each step writes 1 MiB, checkpoints included (4.6 ms without any):

| Checkpoint every | 1 step | 4 steps | 16 steps |
|---|---|---|---|
| Stop-and-save | 23 ms | 9.9 ms | 6.5 ms |
| Snapshot | 19 ms | 6.5 ms | 5.5 ms |

## KV cache: checkpoint or recompute?

Qwen2.5-1.5B, fp16, on the M4's GPU. Medians of 5 runs. "Incremental" saves the newest 256 tokens. Checkpointing pays off above the break-even number of failures per checkpoint interval.

| Tokens | Cache | Recompute `P` | Restore `R` | Write, full | Write, incremental | Break-even, full | Break-even, incremental |
|---|---|---|---|---|---|---|---|
| 512 | 14 MiB | 0.46 s | 0.022 s | 0.026 s | 0.023 s | 0.060 | 0.052 |
| 1,024 | 28 MiB | 0.94 s | 0.027 s | 0.035 s | 0.020 s | 0.039 | 0.022 |
| 2,048 | 56 MiB | 1.94 s | 0.040 s | 0.047 s | 0.020 s | 0.025 | 0.011 |
| 4,096 | 112 MiB | 4.20 s | 0.070 s | 0.089 s | 0.021 s | 0.021 | 0.005 |

Qwen2.5-0.5B, measured the same way:

| Tokens | Cache | Recompute `P` | Restore `R` | Write, full | Write, incremental | Break-even, full | Break-even, incremental |
|---|---|---|---|---|---|---|---|
| 512 | 6 MiB | 0.14 s | 0.016 s | 0.018 s | 0.016 s | 0.145 | 0.130 |
| 1,024 | 12 MiB | 0.28 s | 0.018 s | 0.021 s | 0.016 s | 0.081 | 0.061 |
| 2,048 | 24 MiB | 0.58 s | 0.024 s | 0.027 s | 0.017 s | 0.048 | 0.030 |
| 4,096 | 48 MiB | 1.28 s | 0.036 s | 0.047 s | 0.017 s | 0.038 | 0.014 |

The larger model and the longer context both favour saving, because recomputing slows down faster than writing does. 7–8B models do not fit in this laptop's memory at fp16.

The plan guessed that recomputing would usually win. Whether it does depends on the real failure rate, but the bar is far lower than the plan's example of 0.1. A faster GPU cuts `P` and raises the break-even, so these numbers do not carry over to a server.

## Limits

- One machine, one client and scripted agents. Only the real-model and KV sections use a real LLM. Nothing here shows how free-running agents behave.
- The baselines are modes of StateFS, not separate systems, and they are given StateFS's diagnosis of the fault.
- **Log replay is not modelled with a durable log.** One that saved every output to disk at once would lose nothing in a crash and would beat StateFS there, at the cost of a disk write per step.
- Separate physical machines have not been tested, so network delay is missing from every number. Containers that share no storage have: `tests/containers.sh` kills a node in the middle of a run, and the run ended with the right answer after 10 steps were re-run.

## Reproduce

```sh
.venv/bin/python bench/recovery.py             # about 2 minutes
.venv/bin/python bench/recovery.py --timing    # about 1 minute; keep the machine awake and idle
.venv/bin/python bench/overhead.py
.venv/bin/python bench/pauses.py
.venv/bin/python bench/real_llm.py --device mps
.venv/bin/python bench/kv_crossover.py --model Qwen/Qwen2.5-1.5B --device mps --out bench/out/kv_crossover_qwen1.5b_mps.csv
.venv/bin/python bench/kv_crossover.py --model Qwen/Qwen2.5-0.5B --device mps --out bench/out/kv_crossover_qwen0.5b_mps.csv
.venv/bin/python bench/plots.py                # draws bench/out/*.png
.venv/bin/python demo/serve.py --check 5
sh tests/containers.sh                         # needs Docker on Linux and sudo
```
