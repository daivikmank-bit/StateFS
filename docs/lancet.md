# StateFS and Lancet

[Lancet](https://arxiv.org/abs/2612.19986) (Bi et al., "Fast Agent-native Filesystem Recovery via Dependency-Guided Rollback with Lancet", v1, 12 December 2026) is the closest published work.

These notes were made by an AI assistant from the full text of the PDF, including both appendices. **Read the paper yourself before you defend these claims**: an examiner will ask about it.

## What Lancet already does

- Builds a dependency graph over tool calls: file reads and writes from `strace` and layer diffs, and agent-context links where one call's result is an argument of another (§4.2).
- Rolls back only the affected calls and keeps unrelated work: 100% of it in its microbenchmark, against 45.98% for Crab and 43.02% for DeltaBox (§5.2).
- Proves that its rollback set is the smallest one closed under the recorded dependencies (§4.5, Appendix B). This is the same property as StateFS's I1 and I2, which are only tested.
- Shows the problem is real: 821 of 946 agent traces (86.8%) had unrelated work between dependent calls (§3.1). **Cite this as the motivation for branching workloads.**
- Is evaluated with real agents on SWE-Bench Lite and Terminal-Bench (§5.3). StateFS has only scripted workloads and a stand-in LLM, so this is Lancet's clear advantage.

**So do not claim selective, dependency-guided rollback for agents as new.**

## Differences

Like StateFS's baselines, Lancet's are policies re-implemented on its own runtime and given the exact fault (§3.2), so this is accepted practice.

| Topic | Lancet | StateFS |
|---|---|---|
| State | Files and agent context on one server | Named objects on several nodes, including KV cache segments |
| Finding the fault | The user names the bad file or directory (§6) | Hash scans, verified reads and heartbeats; `revoke` covers content that is valid but wrong |
| Node crash, lost state, orphans | Not discussed | Handled (F2) |
| Silent corruption | Not discussed | Handled (F1) |
| Which bytes a reader saw | Every call that changed the file since the checkpoint is a root (§4.3); no content hashes | Only readers whose observed hash was wrong are roots |
| KV cache | Not mentioned | Segments rebuilt or checkpointed, with a measured break-even point |
| After the rollback | The agent carries on from the cleaned context | The affected steps are re-run in order |
| Saved versions | A checkpoint before every tool call (§5.1) | Periodic checkpoints; results made since the last one can be lost |
| External effects | Not mentioned | Never re-run automatically |
| Capturing dependencies | Automatic, for unmodified tools | Only through the StateFS API |

## What this leaves us to claim

1. Recovery of state lost in a node crash, including orphans on healthy nodes. This is a *capability* Lancet does not discuss. It is not a saving over log replay: see [RESULTS.md](../RESULTS.md).
2. Observed hashes, which spare readers that ran before the tampering.
3. The KV cache study.
