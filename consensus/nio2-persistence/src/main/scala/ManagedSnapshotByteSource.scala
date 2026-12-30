package readren.consensus.persistence.nio2

import readren.common.{BlockingIoExecutor, ByteSource, Maybe}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler, FileChannel, ReadableByteChannel, WritableByteChannel}
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.Executor
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.util.control.NonFatal

/** Shared durable file-lifecycle coordinator for a single immutable `.snap` file on disk.\
 * Tracks `SupersededBit | activeHandleCount` inside one packed `AtomicLong` so that:
 *  - Closing a [[ManagedSnapshotByteSource]] (for example via `Workspace.release()` or save-failure retirement) while `SupersededBit == 0` NEVER deletes the durable `.snap` file, allowing an in-process participant restart against the same live [[engine.WalEngine]] to acquire a fresh open [[ManagedSnapshotByteSource]] handle via [[tryAcquireSourceHandle]].
 *  - Only after [[markSuperseded]] has been called (strictly after a replacement snapshot WAL frame or `STREAM_PURGED` tombstone is `fsync`ed, or when discarding an uncommitted orphan `.snap`) AND every [[ManagedSnapshotByteSource]] handle and opened reader/channel has closed (`activeHandleCount == 0`) is `Files.deleteIfExists(path)` dispatched asynchronously via [[BlockingIoExecutor.executeAlways]]. */
private[nio2] final class SnapshotFileLifecycle(
	val path: Path,
	val payloadLength: Long,
	val snapshotSequence: Long,
	val blockingIoExecutor: Executor
) {
	import SnapshotFileLifecycle.*

	/** Packed `SupersededBit | activeHandleCount` (`activeHandleCount` counts both live [[ManagedSnapshotByteSource]] instances and open reader/channel handles). */
	private val state: AtomicLong = new AtomicLong(0L)

	/** Returns `true` if [[markSuperseded]] has been called on this durable `.snap` file. */
	def isSuperseded: Boolean = (state.get() & SupersededBit) != 0L

	/** Acquires a new open [[ManagedSnapshotByteSource]] handle backed by this `.snap` file if it has not yet been marked superseded. */
	def tryAcquireSourceHandle(): Maybe[ManagedSnapshotByteSource] = {
		if tryIncrementHandle(allowIfSuperseded = false) then {
			Maybe(new ManagedSnapshotByteSource(this))
		} else {
			Maybe.empty
		}
	}

	/** Acquires an initial open [[ManagedSnapshotByteSource]] handle right after creating or recovering this `.snap` file (guaranteed non-superseded). */
	def acquireInitialSourceHandle(): ManagedSnapshotByteSource = {
		val ok = tryIncrementHandle(allowIfSuperseded = false)
		assert(ok, s"SnapshotFileLifecycle already superseded on initial acquire for $path")
		new ManagedSnapshotByteSource(this)
	}

	/** Increments `activeHandleCount` for an opened reader/channel belonging to an already-open [[ManagedSnapshotByteSource]] (permitted even after [[markSuperseded]] while the parent handle itself remains open and pinned). */
	private[nio2] def acquireReaderHandle(): Unit = {
		val ok = tryIncrementHandle(allowIfSuperseded = true)
		assert(ok, s"Failed to increment reader handle count for $path")
	}

	/** Decrements `activeHandleCount`, deleting [[path]] when `SupersededBit` is set and `activeHandleCount` reaches zero. */
	private[nio2] def releaseHandle(runDeletionInline: Boolean): Unit = {
		var shouldDelete = false
		var done = false
		while !done do {
			val cur = state.get()
			val count = cur & ActiveHandleMask
			assert(count > 0L, s"SnapshotFileLifecycle activeHandleCount underflow for $path")
			val nextCount = count - 1L
			val next = (cur & ~ActiveHandleMask) | nextCount
			if state.compareAndSet(cur, next) then {
				shouldDelete = nextCount == 0L && (next & SupersededBit) != 0L
				done = true
			}
		}
		if shouldDelete then {
			if runDeletionInline then deleteQuietly(path)
			else BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deleteQuietly(path))
		}
	}

	/** Marks this `.snap` file permanently superseded, deleting [[path]] asynchronously immediately if zero handles remain open. */
	def markSuperseded(): Unit = {
		var shouldDelete = false
		var done = false
		while !done do {
			val cur = state.get()
			if (cur & SupersededBit) != 0L then {
				done = true
			} else {
				val next = cur | SupersededBit
				if state.compareAndSet(cur, next) then {
					shouldDelete = (next & ActiveHandleMask) == 0L
					done = true
				}
			}
		}
		if shouldDelete then {
			BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deleteQuietly(path))
		}
	}

	private def tryIncrementHandle(allowIfSuperseded: Boolean): Boolean = {
		var acquired = false
		var done = false
		while !done do {
			val cur = state.get()
			if !allowIfSuperseded && (cur & SupersededBit) != 0L then {
				done = true
			} else {
				val count = cur & ActiveHandleMask
				val next = (cur & ~ActiveHandleMask) | (count + 1L)
				if state.compareAndSet(cur, next) then {
					acquired = true
					done = true
				}
			}
		}
		acquired
	}
}

private[nio2] object SnapshotFileLifecycle {
	private val ActiveHandleMask: Long = (1L << 61) - 1L
	private val SupersededBit: Long = 1L << 62

	private def deleteQuietly(path: Path): Unit = {
		try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
	}
}

/** Durable, borrow-safe [[ByteSource]] handle backed by a `.snap` file whose raw state machine snapshot bytes reside at `[WalBinaryFormat.SnapshotHeaderSize, WalBinaryFormat.SnapshotHeaderSize + size)`.\
 * Multiple independent handles may be acquired over the same [[SnapshotFileLifecycle]] across in-process restarts, and closing a handle is strictly non-blocking and idempotent. */
private[nio2] final class ManagedSnapshotByteSource private[nio2] (
	val lifecycle: SnapshotFileLifecycle
) extends ByteSource {
	val path: Path = lifecycle.path
	override val size: Long = lifecycle.payloadLength
	val snapshotSequence: Long = lifecycle.snapshotSequence
	val blockingIoExecutor: Executor = lifecycle.blockingIoExecutor

	private val closed: AtomicBoolean = new AtomicBoolean(false)
	private val releaseAction: ManagedSnapshotByteSource.HandleReleaser = new ManagedSnapshotByteSource.HandleReleaser(lifecycle, closed)
	private val cleanable: java.lang.ref.Cleaner.Cleanable = ManagedSnapshotByteSource.cleaner.register(this, releaseAction)

	/** Marks the underlying `.snap` file superseded (delegating to [[lifecycle.markSuperseded]]). */
	def markSuperseded(): Unit = lifecycle.markSuperseded()

	/** Returns `true` if the underlying `.snap` file has been marked superseded. */
	def isSuperseded: Boolean = lifecycle.isSuperseded

	override def openAsyncReader(): ByteSource.AsyncReader = {
		if closed.get() then throw new ClosedChannelException()
		lifecycle.acquireReaderHandle()
		if closed.get() then {
			lifecycle.releaseHandle(runDeletionInline = false)
			throw new ClosedChannelException()
		}
		val state = new ManagedSnapshotByteSource.AsyncReaderState(path, WalBinaryFormat.SnapshotHeaderSize.toLong, size, blockingIoExecutor, lifecycle)
		val reader = new ManagedSnapshotByteSource.LazySnapshotAsyncReader(state)
		state.cleanable = Maybe(ManagedSnapshotByteSource.cleaner.register(reader, state))
		reader
	}

	override def openChannel(): ReadableByteChannel = {
		if closed.get() then throw new ClosedChannelException()
		lifecycle.acquireReaderHandle()
		if closed.get() then {
			lifecycle.releaseHandle(runDeletionInline = false)
			throw new ClosedChannelException()
		}
		val raw = try FileChannel.open(path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				lifecycle.releaseHandle(runDeletionInline = false)
				throw e
		}
		new ManagedSnapshotByteSource.SlicedReadableChannel(raw, WalBinaryFormat.SnapshotHeaderSize.toLong, size, lifecycle)
	}

	override def transferTo(target: WritableByteChannel): Long = {
		if closed.get() then throw new ClosedChannelException()
		lifecycle.acquireReaderHandle()
		if closed.get() then {
			lifecycle.releaseHandle(runDeletionInline = false)
			throw new ClosedChannelException()
		}
		val ch = try FileChannel.open(path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				lifecycle.releaseHandle(runDeletionInline = false)
				throw e
		}
		try {
			val baseOffset = WalBinaryFormat.SnapshotHeaderSize.toLong
			var copied = 0L
			while copied < size do {
				val transferred = ch.transferTo(baseOffset + copied, size - copied, target)
				if transferred <= 0L then {
					throw new IOException(s"Zero-copy transfer stalled on snapshot ($path @ $copied/$size)")
				}
				copied += transferred
			}
			copied
		} finally {
			try ch.close() finally lifecycle.releaseHandle(runDeletionInline = false)
		}
	}

	/** Closes this handle without blocking the caller; deletes [[path]] asynchronously iff [[lifecycle.isSuperseded]] is `true` and zero handles/readers remain. */
	override def close(): Unit = {
		cleanable.clean()
	}
}

private[nio2] object ManagedSnapshotByteSource {
	private val cleaner: java.lang.ref.Cleaner = java.lang.ref.Cleaner.create()

	private final class HandleReleaser(lifecycle: SnapshotFileLifecycle, closed: AtomicBoolean) extends Runnable {
		override def run(): Unit = {
			if closed.compareAndSet(false, true) then {
				lifecycle.releaseHandle(runDeletionInline = false)
			}
		}
	}

	private final class SlicedReadableChannel(
		channel: FileChannel,
		payloadOffset: Long,
		payloadLength: Long,
		lifecycle: SnapshotFileLifecycle
	) extends ReadableByteChannel {
		private val closed: AtomicBoolean = new AtomicBoolean(false)
		private var relPosition: Long = 0L

		override def isOpen: Boolean = !closed.get() && channel.isOpen

		override def read(dst: ByteBuffer): Int = {
			if closed.get() then throw new ClosedChannelException()
			val rem = payloadLength - relPosition
			if rem <= 0L then -1
			else if !dst.hasRemaining then 0
			else {
				val origLimit = dst.limit()
				val toRead = math.min(dst.remaining().toLong, rem).toInt
				dst.limit(dst.position() + toRead)
				val n = try channel.read(dst, payloadOffset + relPosition) finally dst.limit(origLimit)
				if n > 0 then relPosition += n
				n
			}
		}

		override def close(): Unit = {
			if closed.compareAndSet(false, true) then {
				try channel.close() finally lifecycle.releaseHandle(runDeletionInline = false)
			}
		}
	}

	private final class AsyncReaderState(
		val path: Path,
		val payloadOffset: Long,
		val payloadLength: Long,
		val blockingIoExecutor: Executor,
		val lifecycle: SnapshotFileLifecycle
	) extends Runnable {
		@volatile var cleanable: Maybe[java.lang.ref.Cleaner.Cleanable] = Maybe.empty
		@volatile var channel: FileChannel | Null = null
		@volatile var relPosition: Long = 0L
		val closed: AtomicBoolean = new AtomicBoolean(false)

		override def run(): Unit = {
			if closed.compareAndSet(false, true) then {
				val ch = channel
				channel = null
				if ch ne null then {
					BlockingIoExecutor.executeAlways(blockingIoExecutor, () => {
						try ch.close() catch { case NonFatal(_) => () } finally lifecycle.releaseHandle(runDeletionInline = true)
					})
				} else {
					lifecycle.releaseHandle(runDeletionInline = false)
				}
			}
		}
	}

	private final class LazySnapshotAsyncReader(state: AsyncReaderState) extends ByteSource.AsyncReader {
		override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
			if state.closed.get() then throw new ClosedChannelException()
			val rem = state.payloadLength - state.relPosition
			if rem <= 0L then -1
			else if !dst.hasRemaining then 0
			else {
				BlockingIoExecutor.executeStrictly(state.blockingIoExecutor, () => {
					if state.closed.get() then {
						handler.failed(new ClosedChannelException(), attachment)
					} else {
						try {
							var ch = state.channel
							if ch eq null then {
								ch = FileChannel.open(state.path, StandardOpenOption.READ)
								state.channel = ch
								if state.closed.get() then {
									state.channel = null
									try ch.close() catch { case NonFatal(_) => () }
									throw new ClosedChannelException()
								}
							}
							val remaining = state.payloadLength - state.relPosition
							if remaining <= 0L then {
								handler.completed(-1, attachment)
							} else {
								val origLimit = dst.limit()
								val toRead = math.min(dst.remaining().toLong, remaining).toInt
								dst.limit(dst.position() + toRead)
								val n = try ch.nn.read(dst, state.payloadOffset + state.relPosition) finally dst.limit(origLimit)
								if n > 0 then state.relPosition += n
								handler.completed(n, attachment)
							}
						} catch {
							case NonFatal(e) =>
								handler.failed(e, attachment)
						}
					}
				}) { rejection =>
					throw rejection
				}
				ByteSource.AsyncReader.PENDING
			}
		}

		override def close(): Unit = {
			state.cleanable.foreach(_.clean())
		}
	}
}
