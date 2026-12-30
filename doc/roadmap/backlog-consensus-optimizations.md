---
type: "Backlog"
id: "C-OPT"
title: "Consensus, Storage Write & Leader Distribution Optimization Backlog"
status: "DEFERRED"
priority: "Post-M-B/M-D / Profiling-Driven (non-blocking for M-B, M-C, and M-D)"
target_modules: ["consensus/core", "consensus"]
prerequisites: ["M-B"]
timestamp: "2026-12-21T20:12:00Z"
---

# Consensus, Storage Write & Leader Distribution Optimization Backlog (`consensus/core`, `consensus`)

**Status**: `[DEFERRED]` | **Scope**: Non-blocking post-M-B/M-D single-council write throughput/latency and multi-council leader load-distribution optimizations | **Parent Roadmap**: [Matrix System Architecture Roadmap](index.md)

This track consolidates optional consensus, persistence-pipelining, and multi-council leader-balancing optimizations deferred from [Milestone B: Durable Co-located Storage Engine](milestones/milestone-b-durable-storage-engine.md) and [Milestone D: Multi-Raft Councils & Senate Governance](milestones/milestone-d-multi-raft-sharding.md). Through Milestones M-B and M-D, `consensus/core` intentionally retains its single-watermark `Storage.save` durability contract (`firstEmptyRecordIndex - 1 == persistedIndex`), relying on Milestone M-B's council-multiplexed WAL group commit for aggregate cross-council `fsync` amortization without complicating `Workspace` exclusivity or consensus invariants. None of these items block Milestones M-B, M-C, or M-D, and none require altering Milestone M-B's on-disk WAL format or breaking existing `Storage` implementations.

---

## 1. Single-Council Write Throughput & Latency Optimizations

- [ ] `[Efficiency / Throughput]` **Intra-Council Leader Command Batching**: Drain multiple client commands queued for a hot council behind an in-flight `primaryStateFence` persistence step into a single `CausalFence.advance` / `Workspace` append batch and a single `Storage.save` call. Preserves `firstEmptyRecordIndex - 1 == persistedIndex` and single-writer `Workspace` exclusivity, addressing skewed single-council burst workloads (flash crowds) without changing Raft quorum calculation, `StateInfo`, or `DecoupledApplierRun` invariants.
- [ ] `[Efficiency / Latency & Disk-Stall Isolation]` **Opt-In `persistedIndex` Persistence Pipelining (`PipelinedStorage <: Storage`)**: Introduce an opt-in subtrait `PipelinedStorage <: Storage` detected once at participant initialization (incurring effectively zero runtime overhead when disabled and leaving standard `Storage` / `Workspace` implementations strictly single-writer) that decouples in-memory `firstEmptyRecordIndex` from a monotonic durable watermark `persistedIndex`. Targets workloads with strict single-write latency budgets where overlapping leader local `fsync` with follower network RTT (`max(local_fsync, follower_RTT)` instead of `local_fsync + follower_RTT`) or isolating follower replication from transient leader disk stalls in 3+ node clusters justifies the additional protocol and testing surface. Implementing this optimization must preserve all Lazy Raft invariants:
  - Restrict pipelining strictly to leader `CommandRecord` appends; enforce full persistence flush barriers on `ElectorateChange`, `LeaderTransition`, `withTermUpdated`, `withTermAndVoteUpdated`, `tryFusingRecords`, `withLogTruncated`, `withLogReplaced`, and `withWorkspaceReleased`.
  - Count the leader in `Electorate.hasMajorityAppended` only for indices `<= persistedIndex`, and deliver `(persistedIndex, persistedTerm)` completion updates on `sequencer` via `primaryStateFence.causalAnchor()` before calling `updateCommitIndex` (preserving the Decoupled Mutation Contract).
  - Cap `DecoupledApplierRun` (local `StateMachine` command application, `Processed` client responses, and `startLogCompaction`) at `min(commitIndex, persistedIndex)` to uphold the Recovered Commit Floor Invariant and watermark-based read consistency.
  - Prevent `StateInfo` from advertising unpersisted records or unpersisted commit indices during `HowAreYou` discovery and `RequestBallot` elections (either via flush barriers before replying/campaigning or by clamping `StateInfo` to `persistedIndex`).
  - Enforce explicit admission backpressure on the unpersisted window (`firstEmptyRecordIndex - 1 - persistedIndex`), route deferred flush failures through the fatal `onSaveFailure` fence-trapping path, defer `Workspace.release()` behind both `decoupledCommandsApplierCompletion` and any in-flight storage flush, and keep opportunistic flushing strictly event-driven (zero idle timers) to preserve Lazy Raft quiescence.
  - Extend the discrete-event simulation harness and invariant oracle to inject leader crashes in the `persistedIndex < firstEmptyRecordIndex - 1` window after follower replication.

---

## 2. Multi-Council Leader Load Distribution Optimizations

- [ ] `[Load Balance / Cold-Start & Failover Distribution]` **Immutable Per-Council Election Tie-Breaking (`candidateTieBreakComparator` via Rendezvous Hashing)**: Decouple `CandidateDecider`'s final tie-breaker in `ConsensusElectorateCdm` from the global `participantIdComparator` (which remains the canonical total order for `members`/`peers` sorting and `peerIndexOf` binary search) by adding an optional `candidateTieBreakComparator: Comparator[ParticipantId] = participantIdComparator` parameter on `ConsensusParticipant` (preserving full backward compatibility). In Multi-Raft deployments (Milestone D), derive each Council's `candidateTieBreakComparator` deterministically via immutable **Rendezvous Hashing (Highest Random Weight)** over `(councilId, participantId)` (comparing `mix64(councilId, hash64(participantId))` with `participantIdComparator` as collision fallback). Eliminates the systematic cold-start and tied-failover leadership hotspot caused by global `ParticipantId` ordering (where the lowest-ordered nodes win 100% of tied elections across every Council they belong to while the highest-ordered nodes win 0%), while keeping `ParticipantId` as the plain cluster `NodeId` with zero wire/WAL bloat, zero wrapper churn, zero `ElectorateChange` identity mutation, and zero split-vote disagreement across membership transitions.
- [ ] `[Load Balance / Steady-State & Post-Restart Rebalancing]` **Event-Driven Voluntary Leadership Transfer (Graceful `StepDown` & Targeted Handoff)**: Complement static Rendezvous Hashing with an on-demand graceful leadership transfer mechanism across `consensus/core` and Milestone D's `NodeParticipantHost` so leadership can be rebalanced after rolling restarts or transient node failures (where `ER_LEADING` incumbents otherwise retain leadership indefinitely and leave a restarted node leading 0 Councils). Triggered strictly on demand when post-restart or topology-change imbalance exceeds a configured skew threshold (preserving Lazy Raft zero idle background traffic): an overloaded Council `Leader` ensures the target under-loaded follower is caught up to `firstEmptyRecordIndex`, steps down / initiates a targeted election on that follower, and lets clients absorb the new leader via existing `RedirectTo` sticky-hint updates.
