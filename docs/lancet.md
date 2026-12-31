# StateFS and Lancet

[Lancet](https://arxiv.org/abs/2612.19986) (Bi et al., "Fast Agent-native Filesystem Recovery via Dependency-Guided Rollback with Lancet", v1, 12 December 2026) is the closest published work.

These notes were made by an AI assistant from the HTML version. Its figures were not readable, and Appendices A and B were read only in summary. **Someone on the team still has to read the paper before the claims below go in the report.**

## What Lancet already does

- Builds a dependency graph over tool calls: file reads and writes from `strace` and layer diffs, and agent-context links where one call's result is an argument of another (§4.2).
- Rolls back only the affected calls and keeps unrelated work: 100% of it in its microbenchmark, against 45.98% for Crab and 43.02% for DeltaBox (§5.2).
- Is evaluated with real agents on SWE-Bench Lite and Terminal-Bench (§5.3). StateFS has only scripted workloads and a stand-in LLM, so this is Lancet's clear advantage.

**So do not claim selective, dependency-guided rollback for agents as new.**

## Differences

| Topic | Lancet | StateFS |
|---|---|---|
| State | Files and agent context on one server | Named objects on several nodes, including KV cache segments |
| Finding the fault | The user names the bad file or directory (§6) | Hash scans, verified reads and heartbeats; `revoke` covers content that is valid but wrong |
| Node crash, lost state, orphans | Not discussed | Handled (F2) |
| Silent corruption | Not discussed | Handled (F1) |
| Which bytes a reader saw | Tracks file versions; no content hashes mentioned | Records the hash each reader observed |
| KV cache | Not mentioned | Segments rebuilt or checkpointed, with a measured break-even point |
| External effects | Not mentioned | Never re-run automatically |
| Capturing dependencies | Automatic, for unmodified tools | Only through the StateFS API |

## What this leaves us to claim

1. Recovery of state lost in a node crash, including orphans on healthy nodes. This is a *capability* Lancet does not discuss. It is not a saving over log replay: see [RESULTS.md](../RESULTS.md).
2. Observed hashes, which spare readers that ran before the tampering.
3. The KV cache study.
