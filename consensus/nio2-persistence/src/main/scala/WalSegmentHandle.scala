package readren.consensus.persistence.nio2

import readren.common.BlockingIoExecutor

import java.nio.file.{Files, Path}
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong
import scala.util.control.NonFatal

/** Thread-safe handle representing one physical `wal-*.log` segment file, coordinating safe asynchronous deletion with active [[WalSliceByteSource]] leases, open reader channels, and relocation reads.\
 * Packs `DeleteRequestedBit` and a 60-bit `activeLeaseCount` into a single `AtomicLong` so `Files.deleteIfExists(path)` never runs while any OS file descriptor or slice lease remains open (eliminating Windows `AccessDeniedException` races).
 * @param segmentId monotonic positive WAL segment identifier matching the filename.
 * @param path physical filesystem path of this segment file.
 * @param blockingIoExecutor executor onto which asynchronous file unlinking is dispatched once unpinned and all leases close. */
private[nio2] final class WalSegmentHandle(
	val segmentId: Long,
	val path: Path,
	val blockingIoExecutor: Executor
) {
	import WalSegmentHandle.*

	/** Packed 64-bit state word: bits `0..59` store `activeLeaseCount`, and bit `62` stores `DeleteRequestedBit`. */
	private val state: AtomicLong = new AtomicLong(0L)

	/** Acquires a reader/slice lease on this segment, returning `false` if deletion has already been requested. */
	def tryAcquireLease(): Boolean = {
		var acquired = false
		var done = false
		while !done do {
			val cur = state.get()
			if (cur & DeleteRequestedBit) != 0L then {
				done = true
			} else {
				val count = cur & LeaseCountMask
				val next = (cur & ~LeaseCountMask) | (count + 1L)
				if state.compareAndSet(cur, next) then {
					acquired = true
					done = true
				}
			}
		}
		acquired
	}

	/** Acquires a lease unconditionally while the WAL writer thread guarantees the segment is pinned and not yet eligible for deletion. */
	def acquirePinnedLease(): Unit = {
		val ok = tryAcquireLease()
		assert(ok, s"Attempted to acquire pinned lease on already-deleting WAL segment $segmentId ($path)")
	}

	/** Releases a previously acquired lease, unlinking [[path]] once `DeleteRequestedBit` is set and the final lease is released.
	 * @param runDeletionInline when `true`, the caller is already on [[blockingIoExecutor]] and executes `Files.deleteIfExists` directly. */
	def releaseLease(runDeletionInline: Boolean = false): Unit = {
		var shouldDelete = false
		var done = false
		while !done do {
			val cur = state.get()
			val count = cur & LeaseCountMask
			assert(count > 0L, s"WalSegmentHandle lease underflow for segment $segmentId ($path)")
			val nextCount = count - 1L
			val next = (cur & ~LeaseCountMask) | nextCount
			if state.compareAndSet(cur, next) then {
				shouldDelete = nextCount == 0L && (next & DeleteRequestedBit) != 0L
				done = true
			}
		}
		if shouldDelete then {
			if runDeletionInline then deleteQuietly(path)
			else BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deleteQuietly(path))
		}
	}

	/** Marks this sealed segment eligible for physical deletion once all active leases drain; immediately dispatches asynchronous deletion onto [[blockingIoExecutor]] if `activeLeaseCount == 0`. */
	def requestDeleteWhenUnleased(): Unit = {
		var shouldDelete = false
		var done = false
		while !done do {
			val cur = state.get()
			if (cur & DeleteRequestedBit) != 0L then {
				done = true
			} else {
				val next = cur | DeleteRequestedBit
				if state.compareAndSet(cur, next) then {
					shouldDelete = (next & LeaseCountMask) == 0L
					done = true
				}
			}
		}
		if shouldDelete then {
			BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deleteQuietly(path))
		}
	}

	/** Returns the current count of active reader/slice leases (for diagnostics and testing). */
	def activeLeaseCount: Long = state.get() & LeaseCountMask

	/** Returns `true` if [[requestDeleteWhenUnleased]] has been invoked on this segment. */
	def isDeleteRequested: Boolean = (state.get() & DeleteRequestedBit) != 0L
}

private[nio2] object WalSegmentHandle {
	private val LeaseCountMask: Long = (1L << 60) - 1L
	private val DeleteRequestedBit: Long = 1L << 62

	/** Best-effort file deletion helper suppressing non-fatal errors so async teardown never crashes worker threads. */
	private def deleteQuietly(path: Path): Unit = {
		try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
	}
}
