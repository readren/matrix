package readren.consensus.persistence.nio2

import readren.common.{BlockingIoExecutor, Maybe}
import readren.serialization.{AllocationLimits, ProtocolVersion}

import java.nio.file.Path
import java.util.concurrent.Executor

/** Configuration governing a single [[engine.WalEngine]] instance (one per dedicated physical WAL drive or independent storage volume) and its companion [[SnapshotStore]].\
 * All size, pre-allocation, relocation, and verification parameters carry production defaults that callers may override for workload tuning or testing.
 * @param walDirectory directory storing `wal.lock` and `wal-*.log` segment files.
 * @param snapshotDirectory optional directory storing atomic `.snap` files (defaults to [[Maybe.empty]], resolving to `walDirectory.resolve("snapshots")`; mount on an independent drive for maximum WAL `fsync` isolation).
 * @param targetSegmentSize target byte size of each WAL segment before rolling over (default 64 MiB).
 * @param preallocateSegments whether newly created segments are zero-filled to [[targetSegmentSize]] upfront so steady-state commits can use `FileChannel.force(false)` (`fdatasync`) (default `true`).
 * @param writeBufferCapacity capacity in bytes of the WAL writer thread's reusable direct write buffer (default 512 KiB).
 * @param streamTransferBufferCapacity capacity in bytes of the reusable direct buffer used when streaming large embedded `ByteSource` payloads or snapshots (default 64 KiB).
 * @param maxFrameBodyBytes defensive upper bound in bytes for a single WAL frame body (default 256 MiB; must not exceed 1 GiB).
 * @param maxGroupCommitRequests maximum number of queued save requests coalesced into a single group-commit `fsync` batch (default 256).
 * @param maxGroupCommitBytes soft byte ceiling per group-commit batch before issuing `force` (default 4 MiB).
 * @param maxRetainedSealedSegments number of sealed WAL segments retained before rollover evaluates dormant-stream relocation on the oldest sealed segment (default 4).
 * @param walReclamationThresholdBytes aggregate sealed WAL byte threshold above which rollover evaluates dormant-stream relocation (default 256 MiB).
 * @param relocationLiveByteRatioThreshold fraction of live bytes below which an eligible oldest sealed segment triggers write-driven raw-frame relocation (default `0.25`).
 * @param maxRelocationBytesPerRollover upper bound on raw bytes relocated per segment rollover to cap write amplification (default 16 MiB).
 * @param verifySnapshotChecksumOnRecovery whether [[engine.WalEngine.open]] stream-verifies every active `.snap` file's full `CRC32C` trailer on startup (default `true`).
 * @param allocationLimits defensive deserialization allocation bounds enforced when decoding WAL frames and domain payloads.
 * @param codecVersion [[ProtocolVersion]] written into WAL frame headers and supplied to [[readren.serialization.Serializer]] during persistence.
 * @param blockingIoExecutor [[Executor]] used for snapshot staging, WAL hydration reads, raw-frame relocation reads, and asynchronous file deletion (defaults to [[BlockingIoExecutor.Default]]).
 * @param ioHooks optional instrumentation hooks for deterministic fault/crash injection tests (defaults to [[WalIoHooks.NoOp]]). */
final case class WalConfig(
	walDirectory: Path,
	snapshotDirectory: Maybe[Path] = Maybe.empty,
	targetSegmentSize: Long = 64L * 1024L * 1024L,
	preallocateSegments: Boolean = true,
	writeBufferCapacity: Int = 512 * 1024,
	streamTransferBufferCapacity: Int = 64 * 1024,
	maxFrameBodyBytes: Int = 256 * 1024 * 1024,
	maxGroupCommitRequests: Int = 256,
	maxGroupCommitBytes: Int = 4 * 1024 * 1024,
	maxRetainedSealedSegments: Int = 4,
	walReclamationThresholdBytes: Long = 256L * 1024L * 1024L,
	relocationLiveByteRatioThreshold: Double = 0.25,
	maxRelocationBytesPerRollover: Long = 16L * 1024L * 1024L,
	verifySnapshotChecksumOnRecovery: Boolean = true,
	allocationLimits: AllocationLimits = AllocationLimits.Default,
	codecVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT,
	blockingIoExecutor: Executor = BlockingIoExecutor.Default,
	ioHooks: WalIoHooks = WalIoHooks.NoOp
) {
	require(walDirectory ne null, "walDirectory must not be null")
	require(targetSegmentSize >= 4096L, s"targetSegmentSize must be >= 4096, got $targetSegmentSize")
	require(writeBufferCapacity >= 4096, s"writeBufferCapacity must be >= 4096, got $writeBufferCapacity")
	require(streamTransferBufferCapacity >= 1024, s"streamTransferBufferCapacity must be >= 1024, got $streamTransferBufferCapacity")
	require(maxFrameBodyBytes >= 1024 && maxFrameBodyBytes <= 1024 * 1024 * 1024, s"maxFrameBodyBytes must be in [1024, 1 GiB], got $maxFrameBodyBytes")
	require(maxGroupCommitRequests >= 1, s"maxGroupCommitRequests must be >= 1, got $maxGroupCommitRequests")
	require(maxGroupCommitBytes >= 1024, s"maxGroupCommitBytes must be >= 1024, got $maxGroupCommitBytes")
	require(maxRetainedSealedSegments >= 1, s"maxRetainedSealedSegments must be >= 1, got $maxRetainedSealedSegments")
	require(walReclamationThresholdBytes >= 4096L, s"walReclamationThresholdBytes must be >= 4096, got $walReclamationThresholdBytes")
	require(relocationLiveByteRatioThreshold > 0.0 && relocationLiveByteRatioThreshold <= 1.0, s"relocationLiveByteRatioThreshold must be in (0.0, 1.0], got $relocationLiveByteRatioThreshold")
	require(maxRelocationBytesPerRollover >= 1024L, s"maxRelocationBytesPerRollover must be >= 1024, got $maxRelocationBytesPerRollover")
	require(blockingIoExecutor ne null, "blockingIoExecutor must not be null")
	require(ioHooks ne null, "ioHooks must not be null")

	/** Effective directory where `.snap` and `.snap.tmp` files are stored, defaulting to `walDirectory.resolve("snapshots")`. */
	val resolvedSnapshotDirectory: Path =
		if snapshotDirectory.isDefined then snapshotDirectory.get else walDirectory.resolve("snapshots")
}
