# StateFS: Dependency-Aware Selective Rollback for LLM Agent State

*Draft report, 31 December 2026*

## Abstract

A long-running LLM agent builds each result on earlier ones, so one lost, corrupted or wrong value can spoil much of what follows. Restarting or returning to a checkpoint repairs the damage but also discards work that was never affected. StateFS stores an agent's state on several nodes, records which version and which bytes every step read, and after a fault undoes and re-runs only the steps that depend on it. In 420 benchmark runs with injected faults it undid exactly the affected results. In workflows with eight parallel branches it kept 91% of finished work after tampering, against 53% for log replay. It gained nothing in linear chats, and nothing over log replay after a node crash. We also measure when saving a model's KV cache is worth more than recomputing it: for Qwen2.5-1.5B with 4,096 tokens, above about one failure in 48 checkpoint intervals.

## 1. Problem

An agent run is a chain of steps: read a document, call a tool, ask the model, write an answer. Three kinds of fault break it:

- **Lost state.** A node crashes, and results that were never saved disappear. Results on other nodes that were built from them survive, but rest on something that no longer exists. We call these *orphans*.
- **Corrupted state.** Stored bytes change without anyone noticing, and later steps read them.
- **Bad content.** A value was stored correctly but turns out to be wrong, such as a poisoned document.

The usual responses are to restart, return to a checkpoint, or replay a log from the point of the fault. All three select work to discard by *time*. Work is really affected through *dependency*, and in agent runs the two differ: in a study of 946 traces from real coding agents, 86.8% had unrelated work between a step and a later step that depended on it [1].

This report asks how much work dependency tracking saves, for which faults and workload shapes, and at what cost.

## 2. Related work

**Lancet** [1] is the closest system. It builds a dependency graph over an agent's tool calls, and rolls back files and agent context together. It is evaluated with real agents on SWE-Bench Lite and Terminal-Bench, which StateFS is not. We therefore do not claim dependency-guided rollback for agents as new. Lancet works on one server, asks the user which file is bad, and does not discuss node crashes, silent corruption or the KV cache.

**Selective re-execution** is older than agents: Lancet's authors cite RETRO, which re-runs the actions whose inputs change when an intrusion is repaired.

**Dependency-Guided Rollback Repair** [2] applies the same idea to an agent's persistent memory: it follows a graph from faulty memories to actions, and replays only the affected part. **DART** [3] picks a restore point that respects work already committed downstream.

**Restoring to a point in time** is the approach of AgentRewind [4], which checkpoints context and environment together, and Planarian [5], which also runs compensating actions for remote changes. Suneja et al. [6] measure what a crashed agent must restore, and find that resuming without saved tool results costs 22–25% more tokens when it succeeds.

Judging by their abstracts, none of [2]–[6] covers state spread over several nodes, or the KV cache. [docs/lancet.md](lancet.md) compares StateFS with Lancet in detail.

What StateFS adds is recovery of state lost on one of several nodes, the recording of the *bytes* each reader observed, and treatment of the KV cache as state that can be rebuilt.

## 3. Design

### 3.1 Architecture

A coordinator keeps all metadata in SQLite: versions, dependencies, node membership and checkpoints. Three nodes (inference, retrieval, tools) hold object bytes in memory. A content-addressed checkpoint store holds saved bytes. The application runs its steps in a client library. The coordinator is a single point of failure, but its database survives a restart.

### 3.2 Data model

Versions never change; writing an object creates a new version. All access goes through a step's own handle, so every version a step read becomes a parent of every version it wrote. The client refuses any attempt by a step to reach state another way.

For each read we store the **observed hash**, the SHA-256 of the bytes the step received. If a document is changed after step 5 read it and before step 9 did, the hashes show that step 9 is affected and step 5 is not.

### 3.3 Fault model

| Fault | Detected by | What is undone |
|---|---|---|
| Stored bytes change | Hash check on read, or a scan | Steps that observed the wrong bytes, and their descendants |
| Node crash or freeze | Missed heartbeats, or re-registration | Unsaved versions on that node, and their descendants on all nodes |
| Content declared bad | An outside call | That version and its descendants |
| KV cache corrupted | Hash mismatch on a segment | The segment is rebuilt; steps that read the bad bytes are undone |

An attacker may change a node's memory, but not the coordinator or the checkpoint store. StateFS cannot judge meaning: someone else has to say that content is wrong.

### 3.4 Recovery

The coordinator stops new steps, finds the roots of the damage, and follows dependencies forward to every descendant. It marks these versions dead in one transaction, and restores good bytes from the checkpoint store. The client then re-runs the dead steps in their original order. The system resumes only after every live object's hash has been checked.

Steps with outside effects, such as sending an email, are never re-run automatically. They wait for a person.

Four invariants hold afterwards: no live version depends on a dead one; everything undone is a root or depends on one; a checkpoint that contains a version contains its parents; and all live bytes match their hashes.

### 3.5 Checkpoints

A checkpoint checks every object's hash, saves the new ones, and commits by renaming a manifest into place. A crash at any step leaves the last checkpoint valid. A checkpoint also checks all observed hashes, because a result can have good bytes and still have been computed from bad ones.

There are two forms. *Stop-and-save* holds back new steps until the checkpoint commits. A *snapshot* holds them back only while the coordinator lists the live versions, and saves them while the application continues. The original plan was to use Chandy–Lamport markers for this. They proved unnecessary: versions never change, and every read and write is recorded by the coordinator in one transaction, so its database at any instant is already a consistent cut. If a fault is found or a recovery happens before the snapshot commits, it is abandoned.

### 3.6 KV cache

A transformer's cache entry for token *n* depends only on tokens up to *n*. StateFS stores the cache as one object per turn. Checkpoints therefore save only new segments, and a bad segment can be rebuilt from the ones before it. If the rebuilt bytes are identical, later segments are kept. If they are not, everything computed from them is undone.

## 4. Evaluation

### 4.1 Method

All measurements were made on one Apple M4 laptop with 16 GB of memory, with nodes as separate processes. The agents are scripted, so every system runs the same steps. Except in sections 4.4 and 4.6, the model is a deterministic stand-in.

The baselines are a full restart, a return to the last good checkpoint, log replay from the first affected step, and StateFS without observed hashes. They run inside StateFS and are given its diagnosis of the fault, which favours them. For the work-kept results, each condition was repeated with the same 20 random seeds.

### 4.2 Work kept

![Mean work kept against the number of parallel branches, for three faults](figures/work_kept.png)

*Figure 1. Mean share of finished results that survive one fault. Every run has 25 steps; only the shape changes.*

With one branch, StateFS and log replay are equal, because everything after the fault depends on it. For tampering and bad results, they separate as branches are added. With eight branches, StateFS keeps 91% against 53% after tampering, and 86% against 39% after a bad result.

**After a node crash the two are identical in all 120 comparisons.** A crash loses what the node produced since the last checkpoint. In these workloads that is a run of consecutive recent steps, and cutting the log at the first of them discards the same work. The value of StateFS here is that it finds and repairs orphans on other nodes correctly, not that it saves work.

### 4.3 Observed hashes

![Work kept with and without observed hashes, against detection delay](figures/observed_hash.png)

*Figure 2. A document read by every session is tampered with at a random time.*

Without observed hashes, every reader of the document must be undone, and nothing survives. With them, StateFS keeps 85% even when detection takes eight steps. This case was chosen to show the feature at its best. Across the general workloads of Figure 1, the gain falls from 32 percentage points with one branch to 1 point with eight. It is also zero whenever no good copy of the object was saved.

### 4.4 A real model

We ran the four-branch workload on Qwen2.5-1.5B with greedy decoding, and tampered with each of the four documents in turn.

| System | LLM calls repeated | Tokens repeated (read + written) | Recovery time |
|---|---|---|---|
| StateFS | 4 | 282–369 | 2.9–4.5 s |
| Log replay | 10–13 | 710–896 | 9.3–11.3 s |
| Full restart | 13 | 896 | 11.3–11.8 s |

All 12 repaired runs gave the fault-free answer with no invariant violations. In one of the four cases the tampering had not changed the final answer; StateFS repaired it all the same, since it judges by dependency and not by outcome.

### 4.5 Cost

| | Result |
|---|---|
| Overhead per step | 0.75 ms with 1 KiB objects, 2.3 ms with 1 MiB, 31 ms with 16 MiB |
| Detecting a frozen node | 0.94 s median, with a 1 s timeout |
| Detecting tampering | 0.09 s median, scanning every 0.25 s |
| Pause for 128 MiB of new state | 123 ms stop-and-save, 0.3 ms snapshot |
| Restoring a crashed node | 10 ms with 1 MiB, 402 ms with 512 MiB |

Model calls take seconds, so the overhead per step is small beside them.

### 4.6 KV cache: checkpoint or recompute?

Let *P* be the time to recompute the cache, *R* the time to restore it, *W* the time to save it, and *f* the expected number of failures per checkpoint interval. Saving is worthwhile when *f* (*P* − *R*) > *W*.

![Break-even failure rate against cache length](figures/kv_crossover.png)

*Figure 3. Two sizes of Qwen2.5 on the laptop's GPU. Saving pays off above the line.*

For the 1.5B model at 4,096 tokens, the cache takes 112 MiB and 4.2 s to recompute, but only 0.09 s to save and 0.07 s to restore. Saving it pays off above 0.021 failures per interval, or 0.005 if only the newest 256 tokens are saved. For the 0.5B model the figures are 0.038 and 0.014. The longer the context and the larger the model, the stronger the case for saving. A faster GPU would shorten *P* and weaken it.

## 5. Limitations

- The agents are scripted, and the real-model test covers four runs per system of one small workload.
- The baselines are modes of StateFS, not independent systems.
- A log that saved every output to disk at once would lose nothing in a crash and would beat StateFS there, at the cost of a disk write per step.
- All measurements come from one machine, so network delay is not included. Recovery was also tested in Docker containers that share no storage, but not on separate machines.
- Dependencies are only as complete as the use of the API. A step that reads a file directly is not caught.
- Old versions are never deleted, so storage grows without limit.
- KV results cover two small models on one laptop GPU. Models of 7–8B did not fit in its memory.

## 6. Conclusion

Dependency tracking pays off when an agent's work branches and the fault is corrupted or wrong content: StateFS then kept up to 46 percentage points more work than log replay. It gains nothing when each step depends on the last. After a crash it repairs state correctly across nodes, but saves no more work than a well-equipped log. The clearest next step is to test it with unscripted agents.

## References

1. F. Bi, Y. Pan, H. Huang, N. Zhang, P. Zeng, H. Tian, W. Xia. *Fast Agent-native Filesystem Recovery via Dependency-Guided Rollback with Lancet.* arXiv:2612.19986, December 2026.
2. Y. Wang, C. Yu, J. Zhang, Y. Duan, M. Zheng, Z. Wu, K. Shi, T. Cai. *From Faulty Memories to Corrected Actions: Dependency-Guided Rollback Repair for Memory-Augmented Agents.* arXiv:2608.10502, August 2026.
3. K. Yang, P. Li, Z. Wu, K. Xu, H. Huang, X. Huang. *DART: Semantic Recoverability for Structured Tool Agents.* arXiv:2605.23311, May 2026.
4. Y. Zhuang, K. Chen, Y. Duan, S. Zheng, J. Li, X.-Y. Zhang. *AgentRewind: Recoverable Execution for Long-Horizon LLM Agents.* arXiv:2608.14380, August 2026.
5. J. Guo, H. M. Chen, K. Vaswani, A. Paverd, P. Pietzuch. *Planarian: Managing Agent State with Statepoints.* arXiv:2609.35366, September 2026.
6. S. Suneja, E. Ju, M. Iyer, M. Steinder, F. Oliveira. *Measuring Session State Recovery for Crashed LLM Agents.* arXiv:2612.00477, November 2026.
