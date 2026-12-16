---
type: "Backlog"
id: "C-OPT"
title: "Consensus & Storage Write Optimization Backlog"
status: "DEFERRED"
priority: "Post-M-B/M-D / Profiling-Driven (non-blocking for M-B, M-C, and M-D)"
target_modules: ["consensus/core", "consensus"]
prerequisites: ["M-B"]
timestamp: "2026-12-16T23:08:00Z"
---

# Consensus & Storage Write Optimization Backlog (`consensus/core`, `consensus`)

**Status**: `[DEFERRED]` | **Scope**: Non-blocking post-M-B/M-D single-shard write throughput and latency optimizations | **Parent Roadmap**: [Matrix System Architecture Roadmap](index.md)

This track consolidates optional consensus and persistence-pipelining optimizations deferred from [Milestone B: Durable Co-located Storage Engine](milestones/milestone-b-durable-storage-engine.md) and [Milestone D: Multi-Raft Sharding & Control Plane Coordinator](milestones/milestone-d-multi-raft-sharding.md). Through Milestones M-B and M-D, `consensus/core` intentionally retains its single-watermark `Storage.save` durability contract (`firstEmptyRecordIndex - 1 == persistedIndex`), relying on Milestone M-B's shard-multiplexed WAL group commit for aggregate cross-shard `fsync` amortization without complicating `Workspace` exclusivity or consensus invariants. None of these items block Milestones M-B, M-C, or M-D, and neither requires altering Milestone M-B's on-disk WAL format or breaking existing `Storage` implementations.

---

## 1. Single-Shard Write Throughput & Latency Optimizations

- [ ] `[Efficiency / Throughput]` **Intra-Shard Leader Command Batching**: Drain multiple client commands queued for a hot shard behind an in-flight `primaryStateFence` persistence step into a single `CausalFence.advance` / `Workspace` append batch and a single `Storage.save` call. Preserves `firstEmptyRecordIndex - 1 == persistedIndex` and single-writer `Workspace` exclusivity, addressing skewed single-shard burst workloads (flash crowds) without changing Raft quorum calculation, `StateInfo`, or `DecoupledApplierRun` invariants.
- [ ] `[Efficiency / Latency & Disk-Stall Isolation]` **Opt-In `persistedIndex` Persistence Pipelining (`PipelinedStorage <: Storage`)**: Introduce an opt-in subtrait `PipelinedStorage <: Storage` detected once at participant initialization (incurring effectively zero runtime overhead when disabled and leaving standard `Storage` / `Workspace` implementations strictly single-writer) that decouples in-memory `firstEmptyRecordIndex` from a monotonic durable watermark `persistedIndex`. Targets workloads with strict single-write latency budgets where overlapping leader local `fsync` with follower network RTT (`max(local_fsync, follower_RTT)` instead of `local_fsync + follower_RTT`) or isolating follower replication from transient leader disk stalls in 3+ node clusters justifies the additional protocol and testing surface. Implementing this optimization must preserve all Lazy Raft invariants:
  - Restrict pipelining strictly to leader `CommandRecord` appends; enforce full persistence flush barriers on `ElectorateChange`, `LeaderTransition`, `withTermUpdated`, `withTermAndVoteUpdated`, `tryFusingRecords`, `withLogTruncated`, `withLogReplaced`, and `withWorkspaceReleased`.
  - Count the leader in `Electorate.hasMajorityAppended` only for indices `<= persistedIndex`, and deliver `(persistedIndex, persistedTerm)` completion updates on `sequencer` via `primaryStateFence.causalAnchor()` before calling `updateCommitIndex` (preserving the Decoupled Mutation Contract).
  - Cap `DecoupledApplierRun` (local `StateMachine` command application, `Processed` client responses, and `startLogCompaction`) at `min(commitIndex, persistedIndex)` to uphold the Recovered Commit Floor Invariant and watermark-based read consistency.
  - Prevent `StateInfo` from advertising unpersisted records or unpersisted commit indices during `HowAreYou` discovery and `RequestBallot` elections (either via flush barriers before replying/campaigning or by clamping `StateInfo` to `persistedIndex`).
  - Enforce explicit admission backpressure on the unpersisted window (`firstEmptyRecordIndex - 1 - persistedIndex`), route deferred flush failures through the fatal `onSaveFailure` fence-trapping path, defer `Workspace.release()` behind both `decoupledCommandsApplierCompletion` and any in-flight storage flush, and keep opportunistic flushing strictly event-driven (zero idle timers) to preserve Lazy Raft quiescence.
  - Extend the discrete-event simulation harness and invariant oracle to inject leader crashes in the `persistedIndex < firstEmptyRecordIndex - 1` window after follower replication.
