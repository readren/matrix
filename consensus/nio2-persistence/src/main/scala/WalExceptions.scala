package readren.consensus.persistence.nio2

import java.io.IOException
import java.nio.file.Path

/** Thrown when on-disk WAL or snapshot verification detects structural corruption, checksum mismatch on a sealed segment, non-contiguous recovered records, or mismatched snapshot metadata.
 * @param message diagnostic description of the detected corruption.
 * @param cause optional underlying exception. */
final class WalCorruptionException(message: String, cause: Throwable = null) extends IOException(message, cause)

/** Thrown when a [[engine.WalEngine]] has transitioned to its fail-stop poisoned state after an unrecoverable WAL write or `fsync` I/O failure.
 * @param message diagnostic description of the engine failure state.
 * @param cause the original [[Throwable]] that poisoned the engine. */
final class WalEngineFaultedException(message: String, cause: Throwable) extends IOException(message, cause)

/** Thrown by [[engine.WalEngine.open]] when another live process already holds the exclusive `wal.lock` file in the target WAL directory.
 * @param lockFile the locked `wal.lock` path. */
final class WalLockedException(val lockFile: Path) extends IOException(s"WAL directory is already locked by another process: $lockFile")

/** Optional instrumentation seam invoked at critical WAL and snapshot persistence boundaries for deterministic crash-injection and fault-injection testing.\
 * Production deployments use [[WalIoHooks.NoOp]], which performs no work and incurs zero allocations. */
trait WalIoHooks {
	/** Invoked on the WAL writer thread immediately before calling `FileChannel.write` for a frame batch.
	 * @param segmentId the active WAL segment identifier.
	 * @param fileOffset the byte offset in the segment where the write begins.
	 * @param byteCount the total number of bytes in the batch. */
	def beforeWalWrite(segmentId: Long, fileOffset: Long, byteCount: Int): Unit = ()

	/** Invoked on the WAL writer thread after `FileChannel.write` completes and immediately before calling `FileChannel.force`.
	 * @param segmentId the active WAL segment identifier.
	 * @param endOffset the byte offset immediately after the written batch. */
	def beforeWalForce(segmentId: Long, endOffset: Long): Unit = ()

	/** Invoked on the WAL writer thread immediately after `FileChannel.force` succeeds.
	 * @param segmentId the active WAL segment identifier.
	 * @param endOffset the durable byte offset in the segment. */
	def afterWalForce(segmentId: Long, endOffset: Long): Unit = ()

	/** Invoked on the WAL writer thread immediately before creating and initializing a rolled-over segment file.
	 * @param nextSegmentId the new WAL segment identifier being created. */
	def beforeSegmentRollover(nextSegmentId: Long): Unit = ()

	/** Invoked on `BlockingIoExecutor` after `.snap.tmp` is `fsync`ed and immediately before atomic `Files.move` to `.snap`.
	 * @param tmpPath the staged temporary snapshot file path.
	 * @param finalPath the target durable snapshot file path. */
	def beforeSnapshotRename(tmpPath: Path, finalPath: Path): Unit = ()

	/** Invoked on `BlockingIoExecutor` immediately after atomic `Files.move` succeeds and before the WAL compaction/reset frame is enqueued.
	 * @param finalPath the materialized durable snapshot file path. */
	def afterSnapshotRename(finalPath: Path): Unit = ()
}

object WalIoHooks {
	/** Zero-overhead production default implementing all hooks as no-ops. */
	object NoOp extends WalIoHooks
}
