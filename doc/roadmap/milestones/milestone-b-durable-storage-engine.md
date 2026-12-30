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

**Status**: `[COMPLETED]` | **Target Modules**: `consensus/core`, `consensus/nio2-persistence`, and downstream consensus test harnesses

#### Motivation: Preventing Quadratic WAL Relocation Snow-Plowing

In a multiplexed `WalEngine` shared by heterogeneous streams, a slow-paced stream $S$ with a high count-based compaction threshold ($T$) can append $r$ records per WAL segment rollover while high-throughput sibling streams roll segments every $K$ (`maxRetainedSealedSegments`) sealed segments. Because `WalEngine` must relocate all live frames out of the oldest sealed segment before unlinking it, $S$'s oldest uncompacted records are repeatedly copied forward across segments before $S$ ever accumulates $T$ records, incurring roughly $\frac{T^2}{2 \cdot r \cdot K}$ relocated record copies per compaction cycle.

Making log compaction decisions storage-aware allows `DurableWorkspace` to trigger early snapshot compaction when a stream's compactable applied WAL footprint grows large or pins an aging sealed segment—avoiding repeated relocation copies without exposing WAL segment abstractions in `consensus/core`. Background raw-frame relocation (`RELOCATED_ANCHOR` and `RELOCATED_RECORD`) remains mandatory as the universal fallback for truly dormant or passivated Lazy Raft streams (which apply no commands), metadata-only pins, and uncommitted records that cannot legally be snapshotted.

#### Implemented Architecture (`Workspace` as Single Source of Truth)

##### 1. `consensus/core` Contract Changes (`ConsensusStorageCdm`, `ConsensusPrimaryStateCdm`, `ConsensusParticipantSdm`)

- **Unchanged `Storage.save` Signature**: `Storage.save(workspace: WS): sequencer.Capture[Unit]` stays unchanged; no `SaveWitness` return type or WAL segment concept leaks into `consensus/core`.
- **Compaction Decision Method on `Workspace` & Companion Helpers**: Added `object ConsensusStorageCdm` (`NoCompaction = -1`, `DefaultMaxCompactableRecords = 1000`, `DefaultRetentionCount = 10`, and `countBasedCompactionRetention(...)`) and `def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int` on `ConsensusStorageCdm.Workspace`:
  - Returning a negative value (`NoCompaction`) signals that no compaction should run.
  - Returning a non-negative `retain` count signals that the participant should compact up to `lastIncludedIndex = highestAppliedCommandIndex - retain`.
  - Evaluations count strictly the inclusive applied range `[logBufferOffset, highestAppliedCommandIndex]` (`highestAppliedCommandIndex - logBufferOffset + 1L`), fixing the historical off-by-one where `highestAppliedCommandIndex - logBufferOffset > threshold` allowed `threshold + 1` records.
- **`PrimaryState` Delegation**: Exposed non-inline `def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = workspace.determineCompactionRetention(highestAppliedCommandIndex)` on `ConsensusPrimaryStateCdm.PrimaryState` (non-inline because `workspace: WS` is a private constructor parameter).
- **Single Source of Truth in `ConsensusParticipantSdm`**: Removed `val logCompactionThreshold: Int` and `def logRetentionAfterSnapshot: Int` from `ConsensusParticipantSdm` so compaction thresholds and retention counts are owned solely by `Workspace` / `Storage`.
- **Trigger Sites & `CausalFence` Re-Evaluation**:
  - Replaced all three post-apply compaction check sites in `DecoupledApplierRun` with `maybeStartLogCompaction(state)`.
  - Inside `LogCompactionRun.start()` (after `primaryStateFence.causalAnchor()` resolves), re-evaluate `primaryState0.determineCompactionRetention(highestAppliedCommandIndex)`, compute `lastIncludedIndex = highestAppliedCommandIndex - retain`, and invoke `StateMachine.takeSnapshot()` strictly when `retain >= 0 && lastIncludedIndex >= primaryState0.logBufferOffset && lastIncludedIndex > primaryState0.latestSnapshotLastIncludedRecordIndex`.

##### 2. `consensus/nio2-persistence` Live Metrics, `WalCompactionContext` & `WalCompactionPolicy`

- **Lock-Free Segment Age Metrics & `sequencer`-Confined Compactable Byte Tracking**:
  - Published `@volatile` `currentActiveSegmentId: Long` on `ActiveSegmentAppender` / `WalEngine` (updated once per rollover).
  - Published narrow `StreamCompactionMetrics` implemented directly by `WalStreamEntry` with `@volatile` `oldestRecordSegmentId: Long` maintained as the exact minimum segment ID across all live uncompacted records (refreshed across appends, truncations, resets, purges, recovery, and relocations without per-append volatile stores in steady state).
  - Tracked exact persisted `recordByteLengths: Array[Int]` and incremental `compactableRecordBytes: Long` strictly on `sequencer` inside `DurableWorkspace` over `[logBufferOffset, highestAppliedCommandIndex]`—avoiding `@volatile liveRecordBytes` on `WalStreamEntry` and preventing snapshot thrashing from large unapplied or uncommitted tail records.
- **Zero-Allocation `WalCompactionPolicy` (`@FunctionalInterface` SAM)**:
  - Defined `WalCompactionPolicy.determineRetention(context: WalCompactionContext): Int` (implemented directly by `DurableWorkspace`) to eliminate `Function3` primitive boxing and evaluate `pinnedSegmentAge` lazily so steady-state streams below `earlyCompactionMinBytes` execute zero `@volatile` reads.
  - Parameterized `DurableStorage(walEngine, streamId, compactionPolicy = Maybe.empty)` defaulting to `WalCompactionPolicy.defaultFor(walEngine.config)`, deriving `earlyCompactionSegmentAge = math.max(1L, math.min(maxRetainedSealedSegments, math.max(1L, walReclamationThresholdBytes / targetSegmentSize)) - 1L)`.
- **Three-Rule `WalCompactionPolicy.storageAware` (Descending Eviction Aggressiveness)**:
  1. **Aging-Segment Snow-Plow Rule**: If `compactableRecordBytes >= earlyCompactionMinBytes` (default `1 MiB`) and `context.pinnedSegmentAge >= earlyCompactionSegmentAge`, return fixed `0` retention to unpin the aging segment in one snapshot.
  2. **Byte-Footprint Rule with 50% Hysteresis**: If `compactableRecordBytes >= maxCompactableBytes` (default `32 MiB`), shrink retention backward from the newest compactable applied record until retained tail bytes fit within `maxCompactableBytes >>> 1` (`16 MiB`), evicting large payloads in one snapshot without thrashing.
  3. **Count Rule**: If `compactableRecordCount > maxCompactableRecords` (default `1000`), return `defaultRetention.min(maxCompactableRecords)` (default `10`).
  4. **Default**: Otherwise return `ConsensusStorageCdm.NoCompaction` (`-1`).

#### Implementation & Verification Checklist

- [x] Add `object ConsensusStorageCdm` (`NoCompaction`, `DefaultMaxCompactableRecords`, `DefaultRetentionCount`, `countBasedCompactionRetention`), `Workspace.determineCompactionRetention`, and non-inline `PrimaryState.determineCompactionRetention`.
- [x] Remove `logCompactionThreshold` and `logRetentionAfterSnapshot` from `ConsensusParticipantSdm.scala`, update all three post-apply compaction trigger sites via `maybeStartLogCompaction`, and add `CausalFence` re-evaluation inside `LogCompactionRun.start()`.
- [x] Publish lock-free `@volatile` `currentActiveSegmentId` (`ActiveSegmentAppender` / `WalEngine`) and `oldestRecordSegmentId` (`WalStreamEntry` implementing `StreamCompactionMetrics`), and track `sequencer`-confined `recordByteLengths` and incremental `compactableRecordBytes` inside `DurableWorkspace`.
- [x] Implement zero-allocation `WalCompactionPolicy` (`defaultFor`, `storageAware`, `countBased`) and `WalCompactionContext` in `WalCompactionPolicy.scala`.
- [x] Migrate downstream test harnesses overriding `logCompactionThreshold` / `logRetentionAfterSnapshot` (`EnvironmentNode`, `ClientCommandDiscardTest`, `ConsensusParticipantSdmTest`, `ClusterBridgeIntegrationTest`, and `ConsensusPersistenceIntegrationSuite`).
- [x] Add unit and integration tests (`WalCompactionPolicySuite`, `ClientCommandDiscardTest` `CausalFence` re-evaluation test, anti-snow-plowing + dormant fallback integration test, and byte-triggered `StagedBlobCommand` compaction test) and verify zero regressions.
- [x] Synchronize `doc/architecture/lazy-multi-raft-consensus.md`, `doc/architecture/durable-storage-engine.md`, and `doc/architecture/log.md`.

---

### 6.2 Bounded-Memory Streaming WAL Relocation for Large Records

**Status**: `[PLANNED — POST-MERGE FOLLOW-UP]` | **Target Branch**: Fresh branch off `main` following Section 6.1 (co-located with Section 6.3) | **Target Modules**: `consensus/nio2-persistence`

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

### 6.3 In-Place `WalSliceByteSource` Target Retargeting & Hot-Mount Lease Safety

**Status**: `[PLANNED — POST-MERGE FOLLOW-UP]` | **Target Branch**: Fresh branch off `main` following Section 6.1 (co-located with Section 6.2) | **Target Modules**: `consensus/nio2-persistence`

#### Motivation: Eliminating Sealed WAL Segment Stranding by Live `ByteSource` Leases

Physical deletion of a sealed `wal-*.log` file is gated by two independent conditions: (1) zero WAL index pins in `SegmentPinTracker`, which invokes `WalSegmentHandle.requestDeleteWhenUnleased()`, and (2) zero active reader/slice leases (`WalSegmentHandle.activeLeaseCount == 0`). When `RolloverRelocator` relocates a live uncompacted `CommandRecord` carrying an embedded `ByteSource` from an aging sealed segment (`oldSegment`) into a newer active segment (`newSegment`), it updates `WalStreamEntry`'s disk pointer and unpins `oldSegment`, but does not notify any live `DurableWorkspace`. Consequently, the in-memory `WalSliceByteSource` retained inside `DurableWorkspace.ring` continues pointing to `(oldSegment, oldSliceOffset)` and holding a lease on `WalSegmentHandle(oldSegment)`, stranding the entire sealed segment file (for example, `64 MiB`) on disk until that record is evicted via compaction, truncation, reset, or `Workspace.release()`.

In a Milestone D multi-tenant deployment where `ByteSource`-backed commands occur frequently even on slow-paced, non-passivated councils whose compactable footprints stay below `earlyCompactionMinBytes` (`1 MiB`) and `maxCompactableRecords` (`1000`), a single small or medium `ByteSource` command written during each sibling rollover cycle can strand one full `64 MiB` sealed segment per rollover—violating bounded disk retention. Worse, because background relocation refreshes `WalStreamEntry.oldestRecordSegmentId` to `newSegment`, Section 6.1's Aging-Segment compaction rule cannot detect that `DurableWorkspace` still holds an in-memory lease on already-unpinned `oldSegment`.

#### Evaluated Alternatives & Rationale

- **Rejected — Relocation-Triggered `swapReanchoredCommand` in `DurableWorkspace`**: Swapping the live `CommandRecord` in `DurableWorkspace.ring` and invoking `discardClientCommand(orig.command)` asynchronously on `sequencer` introduces three severe hazards: (1) use-after-free against active borrowers (`StateMachine.applyClientCommand` or queued outbound `ClusterBridge.appendRecords` before its reader opens), causing `ClosedChannelException` and fatal participant quiescence; (2) ABA log-corruption risk if concurrent `truncateSuffix` + `appendRecord` reuses `recordIndex` without `(originWalSequence, term)` fencing; and (3) architectural regression breaking `WalEngine`'s codec-agnostic boundary and Lazy Raft `sequencer` quiescence.
- **Rejected as Sole Fix — Lease-Aware Compaction (`WalSegmentHandle.isDeleteRequested`)**: Triggering compaction whenever a workspace holds a lease on a delete-requested segment forces full `StateMachine.takeSnapshot()` write amplification on slow councils with large state machines just to release a small `ByteSource` command, and still cannot release leases held by uncommitted or unapplied tail commands.
- **Optional Complementary Optimization — Inline Small `ByteSource` Payloads**: Materializing tiny embedded `ByteSource` payloads (for example, `<= 4–16 KiB`) into heap `BufferByteSource`s during `Storage.save` and `Storage.load` eliminates segment leases and `FileChannel.open` syscalls for tiny blobs, but cannot cover medium payloads (`64–500 KiB`) without inflating JVM heap retention.

#### Proposed Architecture (Zero On-Disk Format Change, Zero Codec Coupling, Zero `sequencer` Wakeups)

- **Scalar Offset Invariance**: Because `RELOCATED_RECORD` (`frameType = 3`) copies the raw `CommandRecord` bytes verbatim from `(oldSegment, oldRecordFileOffset)` to `(newSegment, newRecordFileOffset)` (including under Section 6.2's bounded-memory streaming relocation), every embedded `ByteSource` payload inside that record shifts by the exact scalar `delta = newRecordFileOffset - oldRecordFileOffset`, giving `newSliceOffset = oldSliceOffset + delta` with zero `CommandRecord` parsing or domain deserialization.
- **Logical Handle vs. Physical `SliceTarget` Split**: Refactor `WalSliceByteSource` so the logical handle retained by `ClientCommand` holds an `AtomicReference[SliceTarget | Null]` (`currentTargetRef`, where `null` indicates permanent logical closure via `close()` or `Cleaner`), while each immutable `SliceTarget(segmentHandle, sliceOffset, recordFileOffset)` owns one pinned lease on `segmentHandle` and packs `(TargetRetiredBit | openReaderCount)` in an `AtomicLong`.
  - **Reader Open Loop (`openChannel`, `openAsyncReader`, `transferTo`)**: Read `target = currentTargetRef.get()`; throw `ClosedChannelException` if `null`; otherwise call `target.tryAcquireReader()`. If `tryAcquireReader()` returns `false` (concurrent retirement), loop and re-read `currentTargetRef.get()` to pick up the newly retargeted `SliceTarget` seamlessly or observe logical closure.
  - **Logical Close (`close()` / `Cleaner`)**: Atomically swap `prev = currentTargetRef.getAndSet(null)`; if non-null, deregister from `prev.segmentHandle` and call `prev.retire()`, which releases the segment lease immediately once `openReaderCount == 0`.
- **Lazy Per-Segment Slice Registry & Race-Free Retargeting**: Add a lazily allocated `ConcurrentHashMap[java.lang.Long, SliceBucket]` (keyed by `recordFileOffset`) on `WalSegmentHandle` so heap-only segments incur zero allocations. When `WalIndexCatalog.applyRelocatedRecord` commits `(oldSeg, oldRecOffset) -> (newSeg, newRecOffset)` on `writerThread`, look up `oldRecOffset` in `oldSegmentHandle`'s registry and for each live slice in the bucket: (1) verify `cur = currentTargetRef.get()` still targets `oldSegmentHandle`, (2) acquire a pinned lease on active `newSegmentHandle` and construct `next = SliceTarget(newSegmentHandle, cur.sliceOffset + delta, newRecOffset)`, (3) register the slice under `newRecOffset` on `newSegmentHandle`, and (4) `CAS(cur, next)`. On CAS success, deregister from `oldSegmentHandle` and call `cur.retire()` (letting in-flight readers finish while unlinking `oldSegment` once drained); on CAS failure (`close()` won the race), roll back by deregistering from `newSegmentHandle` and calling `next.retire()`. Supports multi-slice commands (`MultiBlobCommand`) and repeated multi-hop relocations (`seg 1 -> seg 4 -> seg 7`) uniformly.
- **Hot-Mount `Storage.load` Lease & Relocation Race Safety**: Address the concurrent hot-mount race on an active multi-tenant `WalEngine` where `RolloverRelocator` relocates a stream's record off `oldSegment` and sets `DeleteRequestedBit` on `oldSegmentHandle` while `DurableStorage.load` (`hydrateWorkspaceOnBlockingIo` on `BlockingIoExecutor`) is hydrating that stream under a temporary segment lease. Ensure `Storage.load` neither fails `WalSegmentHandle.acquirePinnedLease()` nor registers a newly hydrated `WalSliceByteSource` on an already-relocated segment without forwarding to the current destination (for example, by tracking active load leases / forwarding relocated targets or deferring `DeleteRequestedBit` / relocation of load-leased segments until hydration hands off).

#### Implementation & Verification Checklist (Post-Merge Branch)

- [ ] Refactor `WalSliceByteSource` into logical `AtomicReference[SliceTarget | Null]` + per-target `SliceTarget` refcounting, and add lazy `recordFileOffset`-keyed live slice registration on `WalSegmentHandle`.
- [ ] Wire `WalIndexCatalog.applyRelocatedRecord` (and `applyCommittedSave` / `DurableStorage.load` registration) to retarget all live slices for `(oldSegmentId, oldRecordFileOffset)` onto `(newSegmentHandle, newRecordFileOffset)` on `writerThread` with exact CAS rollback on concurrent `close()`.
- [ ] Resolve the concurrent hot-mount `Storage.load` vs. `RolloverRelocator` lease/deletion race so hydrating a stream on an active multi-tenant `WalEngine` never fails `acquirePinnedLease()` or strands slices on an already-relocated segment.
- [ ] Optionally evaluate a configurable small-payload heap-inline threshold (`BufferByteSource`) as a complementary optimization for tiny `ByteSource` commands.
- [ ] Add unit, concurrency stress, and integration tests covering: concurrent `openChannel`/`openAsyncReader`/`close`/`retarget` interleavings with zero leaked leases or spurious `ClosedChannelException`, multi-slice `MultiBlobCommand` retargeting, multi-hop relocations, concurrent hot-mount `Storage.load` during relocation, and live `ConsensusPersistenceIntegrationSuite` verification that tiny uncompacted `StagedBlobCommand` records on segment 1 no longer prevent segment 1 deletion after sibling rollovers.
- [ ] Synchronize `doc/architecture/durable-storage-engine.md` and `doc/architecture/log.md` once implemented.

---

## 7. References

- [Durable Co-located Storage Engine Specification](../../architecture/durable-storage-engine.md)
- [Multi-Raft System Architecture: Agnostic Persistence via IoC](../../architecture/system-architecture.md#4-agnostic-persistence-via-inversion-of-control-ioc)
- [Lazy Raft Consensus Protocol Specification: Storage SPI Contract](../../architecture/lazy-multi-raft-consensus.md#ii-storage-spi-contract-workspace--storage--persistence-boundary)
- [ConsensusStorageCdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ConsensusStorageCdm.scala)
- [ConsensusPrimaryStateCdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ConsensusPrimaryStateCdm.scala)
