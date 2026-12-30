---
type: "Milestone"
id: "M-B"
title: "Durable Co-located Storage Engine"
status: "COMPLETED"
progress_percentage: 100
target_modules: ["consensus/nio2-persistence", "serialization", "common"]
prerequisites: ["single-council-consensus-engine"]
timestamp: "2026-12-29T23:45:00Z"
---

# Milestone B: Durable Co-located Storage Engine (`Workspace` Implementation)

**Status**: `[COMPLETED]` | **Progress**: 100% | **Target Modules**: `consensus/nio2-persistence`, `serialization`, `common` | **Parent Roadmap**: [Matrix System Architecture Roadmap](../index.md)

---

## 1. Objective & Architectural Value

- **Objective**: Implement a high-performance, durable `ConsensusStorageCdm.Workspace` and `Storage` engine adhering strictly to Section 4 of the [Multi-Raft System Architecture](../../architecture/system-architecture.md), built from day one on a stream-tagged (`WalStreamId`), multiplexed append-only WAL with cross-stream `fsync` group-commit amortization while preserving `consensus/core`'s single-watermark `Storage.save` contract (settling `Capture[Unit]` only after durable persistence).
- **Architectural Value**: Guarantees true physical durability by anchoring term/vote metadata, log buffer append/truncation, and snapshot images to persistent disk storage while keeping the persistence layer strictly decoupled from `Senate` vs. `Council` concepts—enabling [Milestone D](milestone-d-multi-raft-sharding.md) to map the `Senate`'s consensus group and each `CouncilId` (spanning fixed-size per-entity-type hash-sharded council pools and statically addressed size-`1` dedicated subsystem councils) onto disjoint `WalStreamId` streams directly on the same WAL format and group-commit writer without rewriting storage or modifying `consensus/core`. Validates crash-recovery, log suffix truncation, and snapshot installation against real non-volatile media.

---

## 2. Scope & Deliverables

### In-Scope

- **Stream-Tagged Metadata Storage**: Atomic persistence of per-stream (`WalStreamId`) `currentTerm` and `votedFor` metadata records.
- **Stream-Multiplexed Append-Only WAL & Cross-Stream Group Commit**: Sequential log segment writer (`WalEngine`) instantiated per dedicated physical WAL device (or independent storage volume—one per node on single-drive hosts, or $K$ independent instances on multi-drive hosts), tagging all records by `WalStreamId` and amortizing concurrent `Storage.save` calls across hosted `ConsensusParticipant` streams sharing that drive into unified `fsync` barriers on dedicated blocking-I/O threads (never blocking `sequencer`). Single-group M-B executes as the single-stream case (`WalStreamId.Default`); idle streams produce zero background disk I/O, preserving Lazy Raft quiescence. WAL storage paths remain configurable independently from co-located `StateMachine` storage so WAL writes can be isolated on dedicated physical disks.
- **Suffix Truncation Engine**: Fast per-stream log suffix truncation on conflicting leader terms without copying or rewriting intact log prefixes.
- **Prefix Compaction & Snapshots**: Per-stream log prefix truncation past snapshot boundaries (`truncatePrefix`), snapshot persistence/streaming, and safe reclamation of fully compacted WAL segments.
- **Crash Recovery Initializer**: Demultiplexing on-disk WAL records by `WalStreamId` to reconstruct the volatile and persistent `PrimaryState` components from WAL segments and snapshot images upon process restart.
- **Durability Verification Suite**: Adversarial process-kill and crash-injection test suite verifying no data loss, no cross-stream contamination, and no linearizability violation across restarts for both single-stream and multi-stream multiplexed workloads.

### Out-of-Scope

- Network transport (handled in Milestone M-A).
- Multi-Raft council lifecycle orchestration, `Senate` governance, and Zero-RTT routing (handled in Milestone M-D; the underlying WAL disk format and cross-council group-commit writer are built in M-B so M-D integrates directly without storage rewrites).
- Consensus-level persistence pipelining (`persistedIndex` watermark separation via an opt-in `PipelinedStorage <: Storage` subtrait) and intra-council leader command batching (tracked as profiling-driven post-M-B/M-D optimizations in [Consensus & Storage Write Optimization Backlog](../backlog-consensus-optimizations.md), `C-OPT`).

---

## 3. Dependencies & Prerequisites

- **Upstream Prerequisite**: Complete and verified single-council consensus state machine (`ConsensusParticipantSdm`).
- **Downstream Dependents**: Milestone M-D (Multi-Raft Councils & Senate Governance).

---

## 4. Detailed Work Breakdown

- [x] Design `WalStreamId`-tagged binary disk format for term/vote metadata, append-only WAL log record segments, and truncation/compaction/purge markers (`WalBinaryFormat.scala`, `WalStreamId.scala`).
- [x] Implement the per-WAL-device shared group-commit WAL writer (`engine/WalEngine.scala` and its `private[engine]` collaborators `WalRequestQueue.scala`, `WalIndexCatalog.scala`, `GroupCommitStaging.scala`, `ActiveSegmentAppender.scala`, `RolloverRelocator.scala`, and `WalEngineMetrics.scala`, exposing `recoveredStreamIds` for multi-drive host discovery) batching concurrent `Storage.save` deltas across `ConsensusParticipant` streams assigned to that device into single `fsync` barriers on dedicated blocking-I/O executors with zero idle background activity.
- [x] Implement `DurableWorkspace` fulfilling the `ConsensusStorageCdm.Workspace` interface (including adopted `CommandRecord` / `ByteSource` ownership, borrow-safe `resetLog` retirement, and post-`fsync` `WalSliceByteSource` re-anchoring with immediate ephemeral staging cleanup in `Nio2PersistenceCdm.scala`).
- [x] Implement `DurableStorage` fulfilling the `Storage` service interface, settling each participant's `Capture[Unit]` on its `sequencer` strictly after durable persistence completes (`Nio2PersistenceCdm.scala`).
- [x] Implement atomic per-stream suffix truncation (`truncateSuffix`) preserving prior valid record indices.
- [x] Implement snapshot serialization, atomic `.snap` staging (`SnapshotStore.scala`, `ManagedSnapshotByteSource.scala`), per-stream log prefix compaction (`truncatePrefix`), WAL segment reclamation once all streams' active offsets advance past a segment (plus write-driven dormant/sparse-segment raw-frame relocation and explicit `purgeStream` tombstoning in `engine/WalStreamIndex.scala`, `engine/WalIndexCatalog.scala`, `engine/RolloverRelocator.scala`, and `engine/WalEngine.scala`).
- [x] Implement codec-agnostic crash-recovery initializer (`engine/WalRecoveryScanner.scala`) demultiplexing WAL segments by `WalStreamId`, failing fast on sealed-segment corruption, repairing active torn crash tails, validating snapshot integrity, and reconstructing state machine and consensus state from disk.
- [x] Build comprehensive unit, property, crash-injection, 3-node `ConsensusParticipantSdm` integration, and real OS `Process.destroyForcibly()` test suites (`WalBinaryFormatSuite`, `SnapshotStoreSuite`, `WalEngineAndRecoverySuite`, `WalEngineBlockingBugsSuite`, `DurableWorkspaceAndStorageSuite`, `WalRelocationSuite`, `ConsensusPersistenceIntegrationSuite`, and `ProcessKillCrashSuite`).

---

## 5. Acceptance Criteria & Verification

1. All term updates, vote grants, and appended records are durably persisted to non-volatile disk storage before `Storage.save` settles and before any dependent RPC response is emitted.
2. Suffix truncation correctly discards conflicting uncommitted entries without corrupting valid prefix entries, other streams' entries, or snapshots.
3. Process crashes and subsequent restarts successfully recover each stream's `PrimaryState` to the exact pre-crash committed watermark.
4. Snapshot installation completely cleans compacted log segments (once no stream references them) and restores state machine state without memory or staging-file leaks.
5. Concurrent `Storage.save` calls across distinct streams coalesce into shared `fsync` barriers with zero changes to `consensus/core`, and idle streams trigger zero background disk I/O.

---

## 6. Post-Merge Follow-Up Improvement Plans

### 6.1 Storage-Aware Log Compaction Policy

**Status**: `[PLANNED — POST-MERGE FOLLOW-UP]` | **Target Branch**: Fresh branch off `main` after merging Milestone M-B into `main` | **Target Modules**: `consensus/core`, `consensus/nio2-persistence`, and downstream consensus test harnesses

#### Motivation: Preventing Quadratic WAL Relocation Snow-Plowing

In a multiplexed `WalEngine` shared by heterogeneous streams, a slow-paced stream $S$ with a high count-based `logCompactionThreshold` ($T$) can append $r$ records per WAL segment rollover while high-throughput sibling streams roll segments every $K$ (`maxRetainedSealedSegments`) sealed segments. Because `WalEngine` must relocate all live frames out of the oldest sealed segment before unlinking it, $S$'s oldest uncompacted records are repeatedly copied forward across segments before $S$ ever accumulates $T$ records, incurring roughly $\frac{T^2}{2 \cdot r \cdot K}$ relocated record copies per compaction cycle.

Making log compaction decisions storage-aware allows `DurableWorkspace` to trigger early snapshot compaction when a stream's live WAL footprint grows large or pins an aging sealed segment—avoiding repeated relocation copies without exposing WAL segment abstractions in `consensus/core`. Background raw-frame relocation (`RELOCATED_ANCHOR` and `RELOCATED_RECORD`) remains mandatory as the universal fallback for truly dormant or passivated Lazy Raft streams (which apply no commands), metadata-only pins, and uncommitted records that cannot legally be snapshotted.

#### Agreed Architecture (`Workspace` as Single Source of Truth)

##### 1. `consensus/core` Contract Changes (`ConsensusStorageCdm`, `ConsensusPrimaryStateCdm`, `ConsensusParticipantSdm`)

- **Unchanged `Storage.save` Signature**: `Storage.save(workspace: WS): sequencer.Capture[Unit]` stays unchanged; no `SaveWitness` return type or WAL segment concept leaks into `consensus/core`.
- **Compaction Decision Method on `Workspace`**: Add `def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int` to `ConsensusStorageCdm.Workspace` alongside `inline val NoCompaction: Int = -1` (and a reusable count-based default helper for in-memory and test workspaces):
  - Returning a negative value (`NoCompaction`) signals that no compaction should run.
  - Returning a non-negative `retain` count signals that the participant should compact up to `lastIncludedIndex = highestAppliedCommandIndex - retain` (for example, `0` compacts all applied records; `10` retains the last 10 applied records for fast follower catch-up).
  - Implementations evaluate compaction strictly against `compactableRecordCount = (highestAppliedCommandIndex - logBufferOffset + 1L).max(0L)`—the count of applied records a snapshot can legally truncate—and never against `bufferedRecordCount = firstEmptyRecordIndex - logBufferOffset` (which includes unapplied or uncommitted records and would cause snapshot thrashing when `StateMachine` application lags behind log appends).
- **`PrimaryState` Delegation**: Expose `inline def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = workspace.determineCompactionRetention(highestAppliedCommandIndex)` on `ConsensusPrimaryStateCdm.PrimaryState`.
- **Single Source of Truth in `ConsensusParticipantSdm`**: Remove `val logCompactionThreshold: Int` and `def logRetentionAfterSnapshot: Int` from `ConsensusParticipantSdm` so compaction thresholds and retention counts are owned solely by `Workspace` / `Storage` without competing configuration knobs.
- **Trigger Sites & `CausalFence` Re-Evaluation**:
  - At the post-apply compaction check sites in `ConsensusParticipantSdm`, compute `val retain = state.determineCompactionRetention(highestAppliedCommandIndex)` and invoke `startLogCompaction()` strictly when `retain >= 0 && highestAppliedCommandIndex - retain >= state.logBufferOffset && highestAppliedCommandIndex - retain > state.latestSnapshotLastIncludedRecordIndex`.
  - Inside `LogCompactionRun.apply(primaryState0)` (after `primaryStateFence` anchors the latest committed state), re-evaluate `val retain = primaryState0.determineCompactionRetention(highestAppliedCommandIndex)`, compute `val lastIncludedIndex = highestAppliedCommandIndex - retain`, and proceed strictly when `retain >= 0 && lastIncludedIndex >= primaryState0.logBufferOffset && lastIncludedIndex > primaryState0.latestSnapshotLastIncludedRecordIndex`. Re-evaluation prevents stale retention values captured before the asynchronous `CausalFence` handoff from causing redundant or invalid compactions.

##### 2. `consensus/nio2-persistence` Live Metrics & Policy (`engine.WalEngine`, `engine.ActiveSegmentAppender`, `engine.WalStreamIndex`, `Nio2PersistenceCdm`)

- **Lock-Free Live WAL Metrics**:
  - Publish a `@volatile` read-only `currentActiveSegmentId: Long` on `engine.WalEngine` (backed by `ActiveSegmentAppender`, written exclusively by `writerThread` on segment rollover).
  - Publish `@volatile` read-only `oldestRecordSegmentId: Long` and `liveRecordBytes: Long` on `WalStreamEntry` (written exclusively by `writerThread` across commits, truncations, resets, purges, and background relocations). Maintaining `oldestRecordSegmentId` as the true minimum segment ID across all currently live records (recomputing when relocation or truncation removes the oldest segment) guarantees that a background relocation immediately refreshes the metric and prevents stale aging-segment compactions.
  - Expose a narrow read-only `StreamCompactionMetrics` view of `WalStreamEntry` through `StreamLoadSnapshot` during `Storage.load` into `DurableWorkspace`, giving `sequencer` lock-free, zero-allocation, zero-lookup reads of live WAL state.
- **Per-Stream `WalCompactionPolicy` on `DurableStorage`**:
  - Parameterize `DurableStorage(walEngine, streamId, compactionPolicy)` with a per-stream `WalCompactionPolicy` function receiving `(compactableRecordCount: Long, liveRecordBytes: Long, pinnedSegmentAge: Long) => Int`, where `pinnedSegmentAge = if oldestRecordSegmentId > 0L then (walEngine.currentActiveSegmentId - oldestRecordSegmentId).max(0L) else 0L`.
  - Per-stream policy placement lets each council or stream tune compaction aggressiveness to its own `StateMachine.takeSnapshot()` cost while sharing a single `WalEngine`.
- **Agreed Three-Rule Default `WalCompactionPolicy`**:
  1. **Count Rule**: If `compactableRecordCount > maxCompactableRecords` (default `1000`), return `defaultRetention` (default `10`).
  2. **Byte-Footprint Rule**: If `liveRecordBytes >= maxLiveRecordBytes` (default `32 MiB`), return `defaultRetention` (or `0` when `compactableRecordCount <= defaultRetention` so large-payload records are actually evicted).
  3. **Aging-Segment Snow-Plow Rule**: If `pinnedSegmentAge >= earlyCompactionSegmentAge` (default `(maxRetainedSealedSegments - 1).max(1)`) and `liveRecordBytes >= earlyCompactionMinBytes` (default `1 MiB`), return `earlyRetention` (default `0` to guarantee unpinning the aging segment immediately, or configurable small retention when follower catch-up tail preservation is preferred over immediate segment release).
  4. **Default**: Otherwise return `Workspace.NoCompaction` (`-1`).

#### Implementation & Verification Checklist (Post-Merge Branch)

- [ ] Add `Workspace.NoCompaction`, `Workspace.determineCompactionRetention`, and a reusable count-based default helper to `ConsensusStorageCdm.scala`, and delegate through `ConsensusPrimaryStateCdm.scala`.
- [ ] Remove `logCompactionThreshold` and `logRetentionAfterSnapshot` from `ConsensusParticipantSdm.scala`, update all three post-apply compaction trigger sites, and add `CausalFence` re-evaluation inside `LogCompactionRun.apply`.
- [ ] Publish lock-free `@volatile` `currentActiveSegmentId` (`WalEngine`), `oldestRecordSegmentId` (exact minimum across live records), and `liveRecordBytes` (`WalStreamEntry`), wired via `StreamCompactionMetrics` / `StreamLoadSnapshot` into `DurableWorkspace` and `DurableStorage`.
- [ ] Implement `WalCompactionPolicy` and its three-rule default factory in `consensus/nio2-persistence`.
- [ ] Migrate downstream test harnesses and suites overriding `logCompactionThreshold` / `logRetentionAfterSnapshot` (`ConsensusEnvironment` / `TestWorkspace`, `ConsensusParticipantSdmTest`, `ConsensusPersistenceIntegrationSuite`, and any affected `consensus/nio2-cluster-bridge` tests).
- [ ] Add unit and integration tests verifying: count-rule compaction, byte-rule compaction with large payloads, aging-segment early compaction of a slow stream co-located with a hot stream (confirming relocation avoidance), non-thrashing when `StateMachine` lags behind `firstEmptyRecordIndex`, stale-retention guard under `CausalFence` re-evaluation, and fallback relocation for genuinely dormant streams.
- [ ] Synchronize `doc/architecture/lazy-multi-raft-consensus.md`, `doc/architecture/durable-storage-engine.md`, and `doc/architecture/log.md` once implemented.

---

### 6.2 Bounded-Memory Streaming WAL Relocation for Large Records

**Status**: `[PLANNED — POST-MERGE FOLLOW-UP]` | **Target Branch**: Fresh branch off `main` (independent of or following Section 6.1) | **Target Modules**: `consensus/nio2-persistence`

#### Motivation: Eliminating Full-Record Heap Copies During Relocation

In `RolloverRelocator.runRelocationReadTask`, each live uncompacted record selected from a sealed segment is currently materialized on the JVM heap via `new Array[Byte](loc.byteLength)` before enqueueing `WalRelocationSubmission`. For small command payloads this is negligible and bounded by `WalConfig.maxRelocationBytesPerRollover`, but if a dormant or passivated Lazy Raft stream retains a single large embedded `ByteSource` record (up to `WalConfig.maxFrameBodyBytes`, default `256 MiB`) on an old sealed segment, relocating that record allocates a multi-megabyte heap array in one shot, risking GC pressure or `OutOfMemoryError`—and if `loc.byteLength` exceeds `maxRelocationBytesPerRollover`, relocation still has to handle the oversized single record safely without pinning the segment forever.

#### Proposed Architecture (Zero On-Disk Format Change)

- **Size-Tiered Relocation Path**: Keep the existing off-thread heap-byte read path for small records (`loc.byteLength <= inlineRelocationMaxBytes`, defaulting to `streamTransferBufferCapacity` / `64 KiB`), avoiding extra channel management on common commands.
- **Leased-Slice Streaming Descriptor for Oversized Records**: For records exceeding `inlineRelocationMaxBytes`, represent the candidate in `WalRelocationSubmission` as a leased source-segment slice (`segHandle: WalSegmentHandle`, `sourceFileOffset: Long`, `byteLength: Int`, `originWalSequence: Long`, `codecVersion: ProtocolVersion`) rather than an eager `Array[Byte]`. Transfer ownership of the `segHandle` reader lease from `RolloverRelocator.runRelocationReadTask` into `WalRelocationSubmission` so the source segment cannot be unlinked before streaming finishes.
- **Constant-Memory Copy + Masked CRC32C**: When `writerThread` processes an oversized candidate inside its isolated relocation batch (strictly after confirming `entry.matchesLiveRecordLocation(...)`), stream `[sourceFileOffset, sourceFileOffset + byteLength)` in bounded chunks through `ActiveSegmentAppender`'s existing reusable direct `streamTransferBuffer` (`64 KiB`) while incrementally updating `bodyCrc32c` and writing to `activeChannel`—mirroring the exact constant-memory loop already used when streaming embedded `ByteSource` payloads in `STREAM_DELTA`. On-disk `RELOCATED_RECORD` (`frameType = 3`) framing remains 100% unchanged.
- **Stall-Mitigation Option (Profile-Driven)**: If profiling under multi-hundred-MiB dormant payloads shows that reading the source segment on `writerThread` stalls sibling streams' `Storage.save` latency on a shared drive, upgrade the producer-consumer boundary to a bounded fixed-size ring of reusable direct `ByteBuffer` chunks filled by `BlockingIoExecutor` and drained by `writerThread`.
- **Lease-Release & Failure Safety**: Guarantee `segHandle.releaseLease(...)` executes in a single-release path across all terminal outcomes—successful commit, stale-candidate skip, rollover `IOException` / `poisonEngine`, and `WalEngine.close()` shutdown drains—so failed or canceled relocations never leak a segment lease or strand a sealed segment file.

#### Implementation & Verification Checklist (Post-Merge Branch)

- [ ] Add `inlineRelocationMaxBytes` to `WalConfig` (defaulting to `64 KiB` / `streamTransferBufferCapacity`) and verify single-oversized-record admission when `loc.byteLength > maxRelocationBytesPerRollover` so an oversized live record cannot pin a sealed segment indefinitely.
- [ ] Extend `WalRelocationSubmission` / `RelocatedRecordPayload` in `engine/WalRequestQueue.scala` to support both inline `Array[Byte]` payloads and leased source-segment streaming slices with single-shot lease ownership cleanup.
- [ ] Implement bounded-buffer streaming `RELOCATED_RECORD` emission via `streamTransferBuffer` in `ActiveSegmentAppender.appendRelocation` with exact `matchesLiveRecordLocation` gating in `WalIndexCatalog.applyRelocatedRecord` and guaranteed lease release across `GroupCommitStaging.commitStaged`, `WalEngine.poisonEngine`, and `WalEngine.runWriterLoop` shutdown drains.
- [ ] Add regression tests in `WalRelocationSuite` covering: constant-memory relocation and recovery of a multi-megabyte embedded `ByteSource` record, concurrent truncation making an oversized streaming candidate stale before commit (verifying lease release and segment deletion), and `WalEngine` fault/close mid-queue releasing all carried segment leases cleanly.
- [ ] Synchronize `doc/architecture/durable-storage-engine.md` and `doc/architecture/log.md` once implemented.

---

## 7. References

- [Durable Co-located Storage Engine Specification](../../architecture/durable-storage-engine.md)
- [Multi-Raft System Architecture: Agnostic Persistence via IoC](../../architecture/system-architecture.md#4-agnostic-persistence-via-inversion-of-control-ioc)
- [Lazy Raft Consensus Protocol Specification: Storage SPI Contract](../../architecture/lazy-multi-raft-consensus.md#ii-storage-spi-contract-workspace--storage--persistence-boundary)
- [ConsensusStorageCdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ConsensusStorageCdm.scala)
- [ConsensusPrimaryStateCdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ConsensusPrimaryStateCdm.scala)
