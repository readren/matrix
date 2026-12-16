---
type: "Milestone"
id: "M-B"
title: "Durable Co-located Storage Engine"
status: "TODO"
progress_percentage: 0
target_modules: ["consensus", "common"]
prerequisites: ["single-group-consensus-engine"]
timestamp: "2026-12-16T23:08:00Z"
---

# Milestone B: Durable Co-located Storage Engine (`Workspace` Implementation)

**Status**: `[TODO]` | **Progress**: 0% | **Target Modules**: `consensus`, `common` | **Parent Roadmap**: [Matrix System Architecture Roadmap](../index.md)

---

## 1. Objective & Architectural Value

- **Objective**: Implement a high-performance, durable `ConsensusPrimaryStateCdm.Workspace` and `Storage` engine adhering strictly to Section 4 of the [Multi-Raft System Architecture](../../architecture/system-architecture.md), built from day one on a shard-tagged (`shardId`), multiplexed append-only WAL with cross-shard `fsync` group-commit amortization while preserving `consensus/core`'s single-watermark `Storage.save` contract (settling `Capture[Unit]` only after durable persistence).
- **Architectural Value**: Guarantees true physical durability by anchoring term/vote metadata, log buffer append/truncation, and snapshot images to persistent disk storage while enabling [Milestone D](milestone-d-multi-raft-sharding.md) to host thousands or millions of shards directly on the same WAL format and group-commit writer without rewriting storage or modifying `consensus/core`. Validates crash-recovery, log suffix truncation, and snapshot installation against real non-volatile media.

---

## 2. Scope & Deliverables

### In-Scope

- **Shard-Tagged Metadata Storage**: Atomic persistence of per-shard (`shardId`) `currentTerm` and `votedFor` metadata records.
- **Shard-Multiplexed Append-Only WAL & Cross-Shard Group Commit**: Sequential log segment writer tagging all records by `shardId` and amortizing concurrent `Storage.save` calls across shards into shared `fsync` barriers on dedicated blocking-I/O threads (never blocking `sequencer`). Single-group M-B executes as the single-shard case; idle shards produce zero background disk I/O, preserving Lazy Raft quiescence. WAL storage paths remain configurable independently from co-located `StateMachine` storage so WAL writes can be isolated on a dedicated physical disk.
- **Suffix Truncation Engine**: Fast per-shard log suffix truncation on conflicting leader terms without copying or rewriting intact log prefixes.
- **Prefix Compaction & Snapshots**: Per-shard log prefix truncation past snapshot boundaries (`truncatePrefix`), snapshot persistence/streaming, and safe reclamation of fully compacted WAL segments.
- **Crash Recovery Initializer**: Demultiplexing on-disk WAL records by `shardId` to reconstruct the volatile and persistent `PrimaryState` components from WAL segments and snapshot images upon process restart.
- **Durability Verification Suite**: Adversarial process-kill and crash-injection test suite verifying no data loss, no cross-shard contamination, and no linearizability violation across restarts for both single-shard and multi-shard multiplexed workloads.

### Out-of-Scope

- Network transport (handled in Milestone M-A).
- Multi-raft shard lifecycle orchestration, Global Control Raft, and Zero-RTT routing (handled in Milestone M-D; the underlying WAL disk format and cross-shard group-commit writer are built in M-B so M-D integrates directly without storage rewrites).
- Consensus-level persistence pipelining (`persistedIndex` watermark separation via an opt-in `PipelinedStorage <: Storage` subtrait) and intra-shard leader command batching (tracked as profiling-driven post-M-B/M-D optimizations in [Consensus & Storage Write Optimization Backlog](../backlog-consensus-optimizations.md), `C-OPT`).

---

## 3. Dependencies & Prerequisites

- **Upstream Prerequisite**: Complete and verified single-group consensus state machine (`ConsensusParticipantSdm`).
- **Downstream Dependents**: Milestone M-D (Multi-Raft Sharding & Control Plane Coordinator).

---

## 4. Detailed Work Breakdown

- [ ] Design `shardId`-tagged binary disk format for term/vote metadata, append-only WAL log record segments, and truncation/compaction markers.
- [ ] Implement the node-level shared group-commit WAL writer batching concurrent `Storage.save` deltas across shards into single `fsync` barriers on dedicated blocking-I/O executors with zero idle background activity.
- [ ] Implement `DurableWorkspace` fulfilling the `ConsensusPrimaryStateCdm.Workspace` interface (including adopted `CommandRecord` / `ByteSource` ownership and borrow-safe staging cleanup upon durability).
- [ ] Implement `DurableStorage` fulfilling the `Storage` service interface, settling each shard's `Capture[Unit]` on its `sequencer` strictly after durable persistence completes.
- [ ] Implement atomic per-shard suffix truncation (`truncateSuffix`) preserving prior valid record indices.
- [ ] Implement snapshot serialization, storage, per-shard log prefix compaction (`truncatePrefix`), and WAL segment garbage collection once all shards' active offsets advance past a segment.
- [ ] Implement crash-recovery initializer demultiplexing WAL segments by `shardId` and reconstructing state machine and consensus state from disk.
- [ ] Build crash-injection test suite verifying persistence invariants, cross-shard WAL group commit, and independent per-shard recovery across process kill/restart cycles.

---

## 5. Acceptance Criteria & Verification

1. All term updates, vote grants, and appended records are durably persisted to non-volatile disk storage before `Storage.save` settles and before any dependent RPC response is emitted.
2. Suffix truncation correctly discards conflicting uncommitted entries without corrupting valid prefix entries, other shards' entries, or snapshots.
3. Process crashes and subsequent restarts successfully recover each shard's `PrimaryState` to the exact pre-crash committed watermark.
4. Snapshot installation completely cleans compacted log segments (once no shard references them) and restores state machine state without memory or staging-file leaks.
5. Concurrent `Storage.save` calls across distinct shards coalesce into shared `fsync` barriers with zero changes to `consensus/core`, and idle shards trigger zero background disk I/O.

---

## 6. References

- [Multi-Raft System Architecture: Agnostic Persistence via IoC](../../architecture/system-architecture.md#4-agnostic-persistence-via-inversion-of-control-ioc)
- [Lazy Raft Consensus Protocol Specification: Storage SPI Contract](../../architecture/lazy-multi-raft-consensus.md#ii-storage-spi-contract-workspace--storage--persistence-boundary)
- [ConsensusPrimaryStateCdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ConsensusPrimaryStateCdm.scala)
