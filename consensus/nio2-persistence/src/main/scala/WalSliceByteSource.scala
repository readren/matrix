package readren.consensus.persistence.nio2

import readren.common.{BlockingIoExecutor, ByteSource, Maybe}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler, FileChannel, ReadableByteChannel, WritableByteChannel}
import java.nio.file.StandardOpenOption
import java.util.concurrent.Executor
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.util.control.NonFatal

/** Repeatable, non-blocking [[ByteSource]] backed by an immutable byte slice `[sliceOffset, sliceOffset + size)` inside a durable WAL segment file.\
 * Holds one [[WalSegmentHandle]] lease for its own lifetime (released idempotently on [[close]] or GC fallback) and coordinates per-reader OS handle refcounts so the backing WAL segment cannot be unlinked while any `AsyncReader`, `ReadableByteChannel`, or `transferTo` call holds an open file descriptor.\
 * Upholds both "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads": [[openAsyncReader]] performs zero syscalls, opening the `FileChannel` lazily on [[WalSegmentHandle.blockingIoExecutor]] during the first `read`, and [[close]] is strictly non-blocking.
 * @param segmentHandle the leased WAL segment handle containing the immutable slice.
 * @param sliceOffset exact non-negative starting byte offset of the payload inside the WAL segment file.
 * @param size exact byte length of the payload slice. */
private[nio2] final class WalSliceByteSource private (
	val segmentHandle: WalSegmentHandle,
	val sliceOffset: Long,
	override val size: Long
) extends ByteSource {
	require(sliceOffset >= 0L, s"WalSliceByteSource sliceOffset must be non-negative, got $sliceOffset")
	require(size >= 0L, s"WalSliceByteSource size must be non-negative, got $size")

	private val blockingIoExecutor: Executor = segmentHandle.blockingIoExecutor
	private val leaseHolder: WalSliceByteSource.LeaseHolder = new WalSliceByteSource.LeaseHolder(segmentHandle)
	private val cleanable: java.lang.ref.Cleaner.Cleanable = WalSliceByteSource.cleaner.register(this, leaseHolder)

	override def openAsyncReader(): ByteSource.AsyncReader = {
		if !leaseHolder.tryAcquireReaderHandle() then throw new ClosedChannelException()
		val state = new WalSliceByteSource.AsyncReaderState(segmentHandle.path, sliceOffset, size, blockingIoExecutor, leaseHolder)
		val reader = new WalSliceByteSource.LazySliceAsyncReader(state)
		state.cleanable = Maybe(WalSliceByteSource.cleaner.register(reader, state))
		reader
	}

	override def openChannel(): ReadableByteChannel = {
		if !leaseHolder.tryAcquireReaderHandle() then throw new ClosedChannelException()
		val raw = try FileChannel.open(segmentHandle.path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				leaseHolder.releaseReaderHandle(runDeletionInline = false)
				throw e
		}
		new WalSliceByteSource.SlicedReadableChannel(raw, sliceOffset, size, leaseHolder)
	}

	override def transferTo(target: WritableByteChannel): Long = {
		if !leaseHolder.tryAcquireReaderHandle() then throw new ClosedChannelException()
		val ch = try FileChannel.open(segmentHandle.path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				leaseHolder.releaseReaderHandle(runDeletionInline = false)
				throw e
		}
		try {
			var copied = 0L
			while copied < size do {
				val transferred = ch.transferTo(sliceOffset + copied, size - copied, target)
				if transferred <= 0L then {
					throw new IOException(s"Zero-copy transfer stalled on WAL slice (${segmentHandle.path} @ $sliceOffset+$copied/$size)")
				}
				copied += transferred
			}
			copied
		} finally {
			try ch.close() finally leaseHolder.releaseReaderHandle(runDeletionInline = false)
		}
	}

	override def close(): Unit = {
		leaseHolder.closeParentLease(cleanable)
	}
}

private[nio2] object WalSliceByteSource {
	private val cleaner: java.lang.ref.Cleaner = java.lang.ref.Cleaner.create()
	private val OpenHandleMask: Long = (1L << 60) - 1L
	private val ParentClosedBit: Long = 1L << 62

	/** Creates a [[WalSliceByteSource]] by acquiring a pinned lease on `segmentHandle` upfront. */
	def acquirePinned(segmentHandle: WalSegmentHandle, sliceOffset: Long, size: Long): WalSliceByteSource = {
		segmentHandle.acquirePinnedLease()
		new WalSliceByteSource(segmentHandle, sliceOffset, size)
	}

	/** Attempts to create a [[WalSliceByteSource]] by acquiring a lease on `segmentHandle`; returns [[Maybe.empty]] if the segment is already deleting. */
	def tryAcquire(segmentHandle: WalSegmentHandle, sliceOffset: Long, size: Long): Maybe[WalSliceByteSource] = {
		if segmentHandle.tryAcquireLease() then Maybe(new WalSliceByteSource(segmentHandle, sliceOffset, size))
		else Maybe.empty
	}

	/** Releases the single [[WalSegmentHandle]] lease held by a [[WalSliceByteSource]] strictly after both the parent source is closed AND all opened reader handles have closed their OS descriptors. */
	private final class LeaseHolder(segmentHandle: WalSegmentHandle) extends Runnable {
		private val state: AtomicLong = new AtomicLong(0L)

		def tryAcquireReaderHandle(): Boolean = {
			var acquired = false
			var done = false
			while !done do {
				val cur = state.get()
				if (cur & ParentClosedBit) != 0L then {
					done = true
				} else {
					val count = cur & OpenHandleMask
					val next = (cur & ~OpenHandleMask) | (count + 1L)
					if state.compareAndSet(cur, next) then {
						acquired = true
						done = true
					}
				}
			}
			acquired
		}

		def releaseReaderHandle(runDeletionInline: Boolean): Unit = {
			var shouldReleaseSegmentLease = false
			var done = false
			while !done do {
				val cur = state.get()
				val count = cur & OpenHandleMask
				assert(count > 0L, s"WalSliceByteSource openHandleCount underflow for ${segmentHandle.path}")
				val nextCount = count - 1L
				val next = (cur & ~OpenHandleMask) | nextCount
				if state.compareAndSet(cur, next) then {
					shouldReleaseSegmentLease = nextCount == 0L && (next & ParentClosedBit) != 0L
					done = true
				}
			}
			if shouldReleaseSegmentLease then segmentHandle.releaseLease(runDeletionInline)
		}

		def closeParentLease(cleanable: java.lang.ref.Cleaner.Cleanable): Unit = {
			cleanable.clean()
		}

		override def run(): Unit = {
			var shouldReleaseSegmentLease = false
			var done = false
			while !done do {
				val cur = state.get()
				if (cur & ParentClosedBit) != 0L then {
					done = true
				} else {
					val next = cur | ParentClosedBit
					if state.compareAndSet(cur, next) then {
						shouldReleaseSegmentLease = (next & OpenHandleMask) == 0L
						done = true
					}
				}
			}
			if shouldReleaseSegmentLease then segmentHandle.releaseLease(runDeletionInline = false)
		}
	}

	/** Synchronous bounded [[ReadableByteChannel]] reading strictly from `[sliceOffset, sliceOffset + sliceLength)`. */
	private final class SlicedReadableChannel(
		channel: FileChannel,
		sliceOffset: Long,
		sliceLength: Long,
		leaseHolder: LeaseHolder
	) extends ReadableByteChannel {
		private val closed: AtomicBoolean = new AtomicBoolean(false)
		private var relPosition: Long = 0L

		override def isOpen: Boolean = !closed.get() && channel.isOpen

		override def read(dst: ByteBuffer): Int = {
			if closed.get() then throw new ClosedChannelException()
			val remainingInSlice = sliceLength - relPosition
			if remainingInSlice <= 0L then -1
			else if !dst.hasRemaining then 0
			else {
				val originalLimit = dst.limit()
				val toRead = math.min(dst.remaining().toLong, remainingInSlice).toInt
				dst.limit(dst.position() + toRead)
				val n = try channel.read(dst, sliceOffset + relPosition) finally dst.limit(originalLimit)
				if n > 0 then relPosition += n
				n
			}
		}

		override def close(): Unit = {
			if closed.compareAndSet(false, true) then {
				try channel.close() finally leaseHolder.releaseReaderHandle(runDeletionInline = false)
			}
		}
	}

	/** Shared mutable state for [[LazySliceAsyncReader]], decoupled from the reader wrapper so `Cleaner` can close forgotten descriptors. */
	private final class AsyncReaderState(
		val path: java.nio.file.Path,
		val sliceOffset: Long,
		val sliceLength: Long,
		val blockingIoExecutor: Executor,
		val leaseHolder: LeaseHolder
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
						try ch.close() catch { case NonFatal(_) => () } finally leaseHolder.releaseReaderHandle(runDeletionInline = true)
					})
				} else {
					leaseHolder.releaseReaderHandle(runDeletionInline = false)
				}
			}
		}
	}

	/** Single-flight lazy [[ByteSource.AsyncReader]] performing positional reads on `blockingIoExecutor` clamped to `[sliceOffset, sliceOffset + sliceLength)`. */
	private final class LazySliceAsyncReader(state: AsyncReaderState) extends ByteSource.AsyncReader {
		override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
			if state.closed.get() then throw new ClosedChannelException()
			val remainingInSlice = state.sliceLength - state.relPosition
			if remainingInSlice <= 0L then -1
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
							val rem = state.sliceLength - state.relPosition
							if rem <= 0L then {
								handler.completed(-1, attachment)
							} else {
								val originalLimit = dst.limit()
								val toRead = math.min(dst.remaining().toLong, rem).toInt
								dst.limit(dst.position() + toRead)
								val n = try ch.nn.read(dst, state.sliceOffset + state.relPosition) finally dst.limit(originalLimit)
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
