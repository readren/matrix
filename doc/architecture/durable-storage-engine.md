---
type: "Component"
title: "Durable Co-located Storage Engine (consensus/nio2-persistence)"
description: "Architectural specification and invariants of the stream-multiplexed group-commit WAL engine, durable snapshot store, and Workspace/Storage SPI implementation."
tags: ["architecture", "persistence", "wal", "snapshots", "consensus", "multi-raft"]
timestamp: "2026-12-29T23:45:00Z"
---

# Durable Co-located Storage Engine (`consensus/nio2-persistence`)

This document specifies the architectural contracts, on-disk integrity invariants, resource-ownership boundaries, and fault-isolation model of `consensus/nio2-persistence` (public SPI and configuration under `package readren.consensus.persistence.nio2`, with `WalEngine` and its `private[engine]` internal collaborators encapsulated under `package readren.consensus.persistence.nio2.engine`), implementing `ConsensusStorageCdm.Workspace` and `ConsensusStorageCdm.Storage` over Java NIO.2 `FileChannel` I/O.

---

## 1. Module & Codec Boundary

- **Module & Subpackage Encapsulation**: `consensus/nio2-persistence` depends solely on `common`, `serialization`, `sequencer/core`, and `consensus/core` (zero dependency on `nexus/*`, `channel/nio2`, or `consensus/nio2-cluster-bridge`). Public host integration types (`Nio2PersistenceCdm`, `WalConfig`, `WalStreamId`, `WalIoHooks`, and typed WAL exceptions) reside in `readren.consensus.persistence.nio2`, while `WalEngine` resides in `readren.consensus.persistence.nio2.engine` alongside its `private[engine]` single-responsibility collaborators (`WalRequestQueue`, `WalIndexCatalog`, `GroupCommitStaging`, `ActiveSegmentAppender`, `RolloverRelocator`, `WalEngineMetrics`, `WalRecoveryScanner`, and `WalStreamIndex`).
- **Persistence Stream Identity (`WalStreamId`)**: The persistence engine is strictly agnostic to higher-level `Senate` vs. `Council` semantics. Every hosted `ConsensusParticipant`'s logical WAL stream and snapshot namespace is identified by `opaque final type WalStreamId = Long` (`WalStreamId.Default = 0L` for single-stream deployments), onto which multi-group hosts map the `Senate` and each `CouncilId`.
- **Shared Directional Codec Alignment**: `Nio2PersistenceCdm` declares the same four deferred directional codecs as `BridgeWireProtocolCdm` (`participantIdSerializer`, `participantIdDeserializer`, `clientCommandSerializer`, `clientCommandDeserializer`) so a consensus host mixing `ConsensusParticipantSdm with Nio2ClusterBridgeCdm with Nio2PersistenceCdm` provides its codecs once.
- **Codec-Agnostic Multiplexing**: `WalEngine` and `WalRecoveryScanner` are unparameterized by `ParticipantId` or `ClientCommand`. They frame `votedFor`, `latestElectorateChange`, and `Record` payloads as length-prefixed opaque byte slices tagged with their governing `ProtocolVersion`, allowing heterogeneous consensus groups with distinct `ClientCommand` types to share one physical WAL device and coalesce onto one group-commit `fsync` barrier without domain deserialization during startup recovery or WAL relocation.

---

## 2. Per-WAL-Device Group-Commit Engine (`WalEngine`)

- **Operational Cardinality**: Operators instantiate one `WalEngine` per dedicated physical WAL drive (or independent storage volume)—one per node on single-drive hosts, and $K$ independent instances on $K$-drive hosts for linear WAL throughput scaling and drive-level fault isolation. `WalConfig` allows independent `walDirectory` and `snapshotDirectory` paths so sequential WAL writes can be isolated on dedicated media away from bulk snapshots and co-located `StateMachine` storage.
- **Adaptive Self-Clocking Group Commit**: Callers submit persistence requests onto an intrusive lock-free MPSC queue without blocking `sequencer` or NIO.2 socket threads. A single dedicated WAL writer thread drains all queued submissions in strict FIFO order, writes all frames in the batch to the active segment through reusable direct buffers, and executes a single `FileChannel.force` barrier before updating in-memory segment indexes and dispatching completion back to each owning `sequencer`.
- **Lazy Raft Quiescence (Zero Idle Disk I/O)**: When the MPSC queue is empty after committing a batch, the WAL writer thread parks via `LockSupport.park()` and unparks strictly on the empty-to-non-empty queue transition. Idle streams produce strictly zero background writes, `fsync` calls, or timer wake-ups.
- **Pre-Allocation & `fdatasync`**: When segment pre-allocation is enabled (`preallocateSegments = true`, `targetSegmentSize = 64 MiB` by default), new segments are extended and zero-initialized upfront with `force(true)` plus POSIX directory `fsync`, enabling steady-state commits that stay within the active segment's durable physical file size to use `FileChannel.force(false)` (`fdatasync`). Any write that extends past the active segment's durable physical file size (whether from an oversized frame, a post-oversized `SEGMENT_SEALED` sentinel, or an upward `targetSegmentSize` configuration change across restarts) or any commit in non-preallocated mode uses `FileChannel.force(true)`.
- **Two-Stage Offloaded Snapshot Persistence**: Multi-megabyte snapshot serialization and `.snap` file staging execute strictly on `BlockingIoExecutor` prior to enqueueing the small WAL metadata/compaction frame, ensuring large snapshot writes never stall sibling streams' WAL writes or group-commit `fsync` batches.
- **Fault Isolation, Exact-Once Settlement & Fail-Stop Poisoning**:
  - Pre-WAL per-stream failures (domain serialization errors, `BlockingIoExecutor` snapshot staging failures, or frames exceeding `maxFrameBodyBytes`) fail strictly the offending stream's `Storage.save` `Capture` without poisoning `WalEngine`.
  - Any `IOException` during `FileChannel.write`, `FileChannel.force`, or mid-batch segment rollover transitions that `WalEngine` instance into a permanent fail-stop poisoned state (`WalEngineFaultedException`), trapping strictly uncommitted staged submissions, unstarted batch nodes, queued nodes, and subsequent requests on that device—never re-failing earlier submissions in the same batch that already committed before a mid-batch rollover or already failed pre-WAL validation—while leaving independent `WalEngine` instances on healthy drives unaffected. Unexpected exceptions thrown by submission callbacks are logged and isolated so sibling submissions continue to settle cleanly.
- **Race-Free Shutdown Sealing (`WalEngine.close`)**: Calling `close()` sets the closed flag, enqueues a shutdown marker, and joins the WAL writer thread directly (returning immediately without deadlock if the writer thread has already terminated). Upon exiting, the WAL writer thread atomically seals the MPSC queue with a terminal closed sentinel and drains and fails every residual submission; any concurrent producer racing past the closed check onto the sealed queue fails its submission immediately rather than stranding it.

---

## 3. On-Disk Format, Integrity & Crash Recovery

- **Segment Framing**: Segments are named `wal-0000000000000001.log` in strictly ascending order and begin with a 32-byte header (`MXWL` magic, format version, pre-allocation flags, `segmentId`, `walInstanceId`, masked `CRC32C`).
- **Frame Integrity**: Every WAL frame carries a 28-byte header (`0xA5` magic, `frameType` `1..5`, `codecVersion`, `bodyLength`, 8-byte `streamId`, 8-byte `walSequence`, masked `headerCrc32c` over bytes `[0, 24)`), a `bodyLength`-byte body, and a 4-byte masked `bodyCrc32c` trailer covering header bytes `[0, 24)` concatenated with the body. Masked `CRC32C` guarantees all-zero regions never pass verification.
- **Five Frame Types**:
  1. `STREAM_DELTA` (`1`): Atomic per-stream delta combining optional `MaskTermAndVote`, `MaskLogReset`, `MaskTruncatePrefix`, `MaskTruncateSuffix`, and `MaskAppendRecords` mutations produced by a single `Storage.save`.
  2. `RELOCATED_ANCHOR` (`2`): Relocated durable metadata anchor (`currentTerm`, `votedFor`, optional `SnapshotDescriptor`) fenced by its watermark `walSequence`.
  3. `RELOCATED_RECORD` (`3`): Relocated raw uncompacted record bytes fenced by its `originWalSequence`.
  4. `SEGMENT_SEALED` (`4`): Rollover sentinel marking the clean end of a sealed segment and naming `nextSegmentId`.
  5. `STREAM_PURGED` (`5`): Permanent stream decommissioning tombstone committed by `WalEngine.purgeStream(streamId)`.
- **Recovery & Torn-Tail Policy (`WalRecoveryScanner`)**:
  - Acquires an exclusive OS file lock on `wal.lock` (`WalLockedException` if already held).
  - Unlinks uninitialized orphan rollover tail segments (`< 32` bytes or all-zero header).
  - Scans segments in ascending `segmentId` order, validating `walInstanceId` consistency across every segment.
  - **Fail-Fast on Sealed Segments**: Any header/body CRC mismatch, unexpected EOF, or missing `SEGMENT_SEALED` marker on a non-tail segment throws `WalCorruptionException`; durable history is never silently truncated.
  - **Torn-Tail Repair on Active Tail**: Incomplete frames or CRC mismatches on the active tail segment are truncated (or zero-filled when preserving pre-allocation) back to the last valid frame boundary and durably flushed via `force(true)`.
  - **End-of-Scan Invariants**: Verifies strict `[logBufferOffset, firstEmptyRecordIndex)` record contiguity and `currentTerm >= term` monotonicity for every active stream, verifies every referenced `.snap` file (header + optional full `CRC32C` controlled by `verifySnapshotChecksumOnRecovery`, default `true`), cleans up all orphan `.snap.tmp` and unreferenced `.snap` files, and exposes `WalEngine.recoveredStreamIds: Set[WalStreamId]` for multi-drive host discovery without static modulo hashing.

---

## 4. Synchronous Read Invariant, Memory Ownership & `ByteSource` Re-Anchoring

- **Non-Blocking `sequencer` Reads**: `DurableWorkspace` retains the uncompacted log suffix `[logBufferOffset, firstEmptyRecordIndex)` in a power-of-2 circular `Array[Record]` ring buffer confined to `sequencer`, guaranteeing $O(1)$ `getRecordAt` and zero-I/O `getRecordsBetween` without ever blocking `sequencer`.
- **Automatic `ByteSource`-Backed `ClientCommand` Re-Anchoring**:
  - Commands whose `Serializer[ClientCommand]` emits zero `ByteSource` calls remain untouched in the in-memory ring (heap-only fast path).
  - Commands carrying embedded `ByteSource`s (such as ephemeral `/tmp` `FileByteSink` staging files) have their raw bytes streamed directly into the WAL segment during `Storage.save`. Once `fsync` settles, each slice is wrapped in a repeatable, non-blocking `WalSliceByteSource` holding an atomic lease on `WalSegmentHandle`, the command is re-hydrated off the WAL writer thread from its already-captured in-memory skeleton bytes (zero disk reads, zero payload copies), the ring slot is swapped on `sequencer` strictly before `Storage.save` settles, and `discardClientCommand` immediately unlinks the ephemeral staging file on `BlockingIoExecutor`.
  - On `Storage.load`, `CommandRecord` hydration on `BlockingIoExecutor` reads only the command skeleton and embedded slice offsets directly from `FileChannel`, constructing `WalSliceByteSource` handles with zero payload heap copies while protected by temporary segment leases acquired on the WAL writer thread.
- **Borrow-Safe Resource Retirement & Windows-Safe Deletion**:
  - `DurableWorkspace` discards evicted commands on `truncateSuffix`, `truncatePrefix`, and `release()`, routes non-aliased evicted commands on `resetLog` through `retireEvictedCommand`, and never closes displaced snapshots in `truncatePrefix` / `resetLog` (leaving borrow-aware retirement to `PrimaryState`).
  - `WalSegmentHandle` coordinates deletion via a packed `AtomicLong` (`DeleteRequestedBit | activeLeaseCount`), deferring `Files.deleteIfExists` onto `BlockingIoExecutor` until every `WalSliceByteSource` and reader channel has closed.
  - `SnapshotFileLifecycle` coordinates durable `.snap` files via a packed `AtomicLong` (`SupersededBit | activeHandleCount`), guaranteeing that `Workspace.release()` or post-submit `Storage.save` failures never delete durable `.snap` files while `isSuperseded == false`, supporting safe in-process restarts against the same live `WalEngine`, and deleting superseded `.snap` files asynchronously only after the replacement WAL frame (or `STREAM_PURGED` tombstone) is `fsync`ed and all open handles and readers close.
  - Post-submit WAL `write`/`force` failures never delete a newly staged `.snap` file eagerly, because an un-fsynced WAL frame may still reside in the OS page cache and survive same-OS restart; if the WAL frame did not survive, `WalRecoveryScanner` deletes the unreferenced `.snap` file as an orphan on recovery.

---

## 5. Dormant-Stream WAL Reclamation & Stream Decommissioning

- **Split Metadata & Record Pin Accounting**: Each stream tracks separate segment pins for its latest `(currentTerm, votedFor)` frame, its latest `SnapshotDescriptor` frame, and every live uncompacted record location, ensuring that updating only one metadata component (for example, `truncatePrefix` without mutating `term`/`votedFor`) never unpins the segment still holding the other component.
- **Write-Driven Rollover Relocation**: Whenever a segment rolls over and either retained sealed segments exceed configured count/byte thresholds (`maxRetainedSealedSegments`, `walReclamationThresholdBytes`) or the oldest sealed segment has aged past `maxRetainedSealedSegments` rollovers while sparse (`liveBytes / totalWrittenBytes <= relocationLiveByteRatioThreshold`), a single-flight background task on `BlockingIoExecutor` copies raw live slices from the oldest sealed segment without waking dormant `ConsensusParticipant`s or invoking domain codecs. The WAL writer thread flushes any preceding save/purge batch first and executes each relocation submission in its own isolated durability batch so liveness re-verification always inspects committed index state, `RELOCATED_*` frames never appear on disk behind a same-batch truncation, reset, or purge, and post-commit record relocation re-verifies exact `(segmentId, fileOffset, originWalSequence)` identity before migrating pointers and reclaiming the old segment once all pins and active reader leases drain.
- **Permanent Decommissioning (`WalEngine.purgeStream`)**: Distinct from crash-safe `Workspace.release()`, `purgeStream(streamId)` is invoked strictly after a removed `ConsensusParticipant` reaches terminal `Quiesced` and releases its workspace. Committing `STREAM_PURGED` immediately clears all segment pins held by `streamId`, marks its durable `.snap` file superseded for asynchronous deletion, excludes `streamId` from `recoveredStreamIds` on restart, and permits safe future reuse of the same `WalStreamId`.
