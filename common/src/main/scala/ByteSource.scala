package readren.common

import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler, FileChannel, ReadableByteChannel, WritableByteChannel}
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.Executor
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.annotation.targetName
import scala.util.control.NonFatal

/** An immutable, repeatable supplier of sequential byte streams with a known bounded extent.\
 * Encapsulates a finite sequence of bytes and provides multi-session extraction independence: each call to [[openAsyncReader]] or [[openChannel]] produces a fresh, isolated reading session starting at offset 0 without shared cursor mutations.
 *
 * ==Capabilities==
 *  - '''Exact Size Certainty:''' Exposes an exact byte count via [[size]].
 *  - '''Multi-Session Repeatability:''' Reading does not consume or mutate the source; multiple reader sessions can proceed concurrently or sequentially.
 *  - '''Dual Read Modalities:''' Supports asynchronous non-blocking push reads via [[openAsyncReader]] and synchronous pull reads via [[openChannel]].
 *  - '''Bulk Channel Transfer:''' Supports kernel-level zero-copy bulk transfer to target writable channels via [[transferTo]].
 *  - '''Deterministic Lifecycle:''' Implements [[AutoCloseable]] to release underlying persistent resources (e.g., deleting temporary staging files when configured).
 *
 * @note Common use cases include streaming large network message payloads, persisting consensus state snapshots, and re-reading staged direct memory buffers. */
trait ByteSource extends AutoCloseable {

	/** The total number of bytes contained in this byte source. */
	val size: Long

	/** Opens a fresh sequential asynchronous reader positioned at the beginning of this byte source.\
	 * Each call instantiates an independent session that reads from offset 0 without affecting other active readers.
	 * @return a new [[ByteSource.AsyncReader]] instance positioned at offset 0. */
	def openAsyncReader(): ByteSource.AsyncReader

	/** Opens a fresh synchronous [[ReadableByteChannel]] positioned at the beginning of this byte source.\
	 * Each call instantiates an independent channel that reads from offset 0 without affecting other active readers.
	 * @return a new [[ReadableByteChannel]] instance positioned at offset 0.
	 * @throws java.io.IOException if an I/O error occurs opening the channel. */
	def openChannel(): ReadableByteChannel

	/** Transfers the entire content of this byte source directly to the specified target [[WritableByteChannel]].\
	 * Implementations backed by physical files should leverage OS-level zero-copy channel transfer mechanisms where supported.
	 * @param target the writable channel into which bytes are transferred.
	 * @return the total number of bytes transferred.
	 * @throws java.io.IOException if an I/O error occurs during channel transfer. */
	def transferTo(target: WritableByteChannel): Long

	/** Releases any underlying system resources associated with this byte source.\
	 * Implementations MUST be strictly idempotent (repeated invocations are safe no-ops), thread-safe (safe to invoke concurrently or from arbitrary threads), and non-blocking (offloading filesystem unlinks or blocking teardown onto an off-sequencer executor so callers such as a consensus sequencer or NIO.2 socket threads never block).\
	 * The default implementation is a no-op; implementations managing temporary files or native allocations override this accordingly. */
	override def close(): Unit = ()
}

object ByteSource {

	/** A single-flight sequential asynchronous reading session over a [[ByteSource]].\
	 * Encapsulates the current read cursor position across successive chunk read operations.
	 *
	 * ==Concurrency Contract (Single-Flight Invariant)==
	 * At most one asynchronous [[read]] operation may be in flight per [[AsyncReader]] instance at any given time.
	 * Initiating a new read before the previous completion callback has executed is strictly prohibited. Successive non-overlapping calls do not require single-thread affinity: because completion dispatch establishes a happens-before relationship, successive reads may safely be triggered from arbitrary worker threads (such as from within completion handler callbacks).\
	 * Implementations must not invoke [[java.nio.channels.CompletionHandler]] inline before returning [[ByteSource.AsyncReader.PENDING]]: synchronous completions are reported via the returned `Int`, synchronous entry-time failures (such as reading a closed reader) throw directly without invoking [[java.nio.channels.CompletionHandler]], and only post-[[ByteSource.AsyncReader.PENDING]] continuations notify [[java.nio.channels.CompletionHandler]]. Callers without an iterative trampoline rely on this separation to prevent unbounded stack recursion and inverted callback ordering. */
	trait AsyncReader extends AutoCloseable {

		/** Reads a sequence of bytes from this reader session into the destination buffer.\
		 * Consumes bytes up to `dst.remaining()`, advancing the reader's internal position by the number of bytes read.
		 * @param dst the buffer into which bytes are transferred.
		 * @param attachment an arbitrary user attachment passed through to the completion handler; may be `null`.
		 * @param handler the callback invoked upon asynchronous read completion (`> 0` bytes read, `0` if destination was empty, or `-1` on EOF) or failure.
		 * @return the number of bytes read synchronously (`>= 0`), `-1` on immediate EOF, or [[ByteSource.AsyncReader.PENDING]] if completing asynchronously via [[handler]].
		 * @throws java.nio.channels.ClosedChannelException if this reader session has been closed. */
		def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int

		/** Releases any file descriptors or channel resources allocated exclusively to this reader session.\
		 * Closing an individual reader session does not close or invalidate the parent [[ByteSource]] or other concurrent reader sessions. */
		override def close(): Unit = ()
	}

	object AsyncReader {
		/** Sentinel returned by [[AsyncReader.read]] indicating that read completion will be signaled asynchronously via the handler callback. */
		inline val PENDING: -2 = -2
	}
}

/** A [[ByteSource]] implementation backed by an on-disk file, supporting lazy non-blocking [[ByteSource.AsyncReader]] reads strictly on [[blockingIoExecutor]], refcounted [[ReadableByteChannel]] access, and zero-copy [[FileChannel.transferTo]].\
 * Upholds both the "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads" invariants:
 *  - [[openAsyncReader]] is pure and performs zero filesystem syscalls, opening the underlying [[FileChannel]] lazily via [[BlockingIoExecutor.executeStrictly]] on [[blockingIoExecutor]] during the first [[ByteSource.AsyncReader.read]] (propagating submission rejection synchronously without invoking `CompletionHandler`).
 *  - [[ByteSource.AsyncReader.close]] never blocks the caller (closing any open [[FileChannel]] via [[BlockingIoExecutor.executeAlways]] on [[blockingIoExecutor]]).
 *  - An atomic refcount coordinating [[close]] with all open [[openAsyncReader]], [[openChannel]], and [[transferTo]] handles ensures `Files.deleteIfExists(path)` never runs while an OS handle is still open or closing asynchronously—preventing Windows `AccessDeniedException` temporary-file leaks.
 * @param path the file system path of the backing file.
 * @param size the exact byte length of the file.
 * @param deleteOnClose whether the backing file should be deleted once [[close]] has been requested and all open OS handles have closed.
 * @param blockingIoExecutor the [[Executor]] onto which [[ByteSource.AsyncReader]] I/O runs strictly, and which is preferred for handle closure, [[close]], and GC fallback cleanup before falling back to [[BlockingIoExecutor.Default]]. */
final class FileByteSource(
	val path: Path,
	override val size: Long,
	val deleteOnClose: Boolean = false,
	val blockingIoExecutor: Executor = BlockingIoExecutor.Default
) extends ByteSource {
	require(size >= 0L, s"FileByteSource size must be non-negative, got $size")

	/** Shared coordinator tracking close/disarm flags and open reader/channel handle counts without capturing this [[FileByteSource]] instance. */
	private val coordinator: FileByteSource.LifecycleCoordinator =
		new FileByteSource.LifecycleCoordinator(path, deleteOnClose, blockingIoExecutor)

	/** [[java.lang.ref.Cleaner]] registration created only when [[deleteOnClose]] is `true`. */
	private val cleanable: Maybe[java.lang.ref.Cleaner.Cleanable] =
		if deleteOnClose then Maybe(FileByteSource.cleaner.register(this, coordinator)) else Maybe.empty

	/** Opens a lazy, non-blocking [[ByteSource.AsyncReader]] that opens [[path]] on [[blockingIoExecutor]] during its first [[ByteSource.AsyncReader.read]].\
	 * Registers an active handle refcount immediately so concurrent [[close]] defers file deletion until this reader closes.
	 * @throws java.nio.channels.ClosedChannelException if this [[FileByteSource]] is already closing or disarmed. */
	override def openAsyncReader(): ByteSource.AsyncReader = {
		if !coordinator.tryAcquireHandle() then throw new ClosedChannelException()
		val state = new FileByteSource.AsyncReaderState(path, blockingIoExecutor, coordinator)
		val reader = new FileByteSource.LazyFileAsyncReader(state)
		state.cleanable = Maybe(FileByteSource.cleaner.register(reader, state))
		reader
	}

	/** Opens a synchronous, refcounted [[ReadableByteChannel]] positioned at offset 0 of [[path]].\
	 * Closing the returned channel decrements the handle refcount so deferred deletion on Windows runs only after the OS descriptor closes.
	 * @throws java.nio.channels.ClosedChannelException if this [[FileByteSource]] is already closing or disarmed.
	 * @throws java.io.IOException if an I/O error occurs opening the file for reading. */
	override def openChannel(): ReadableByteChannel = {
		if !coordinator.tryAcquireHandle() then throw new ClosedChannelException()
		val rawChannel = try FileChannel.open(path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				coordinator.releaseHandle(runDeletionInline = false)
				throw e
		}
		new FileByteSource.RefCountedReadableChannel(rawChannel, coordinator)
	}

	/** @inheritdoc
	 * @throws java.nio.channels.ClosedChannelException if this [[FileByteSource]] is already closing or disarmed.
	 * @throws java.io.IOException if an I/O error occurs during channel transfer or if zero-copy transfer stalls. */
	override def transferTo(target: WritableByteChannel): Long = {
		if !coordinator.tryAcquireHandle() then throw new ClosedChannelException()
		val ch = try FileChannel.open(path, StandardOpenOption.READ) catch {
			case NonFatal(e) =>
				coordinator.releaseHandle(runDeletionInline = false)
				throw e
		}
		try {
			val total = ch.size()
			var pos = 0L
			while pos < total do {
				val transferred = ch.transferTo(pos, total - pos, target)
				if transferred <= 0 then throw new java.io.IOException(s"Zero-copy transfer stalled at position $pos of $total")
				pos += transferred
			}
			pos
		} finally {
			// Suppress secondary close failure if the transfer loop failed, while always releasing the refcount after channel closure.
			try ch.close() finally coordinator.releaseHandle(runDeletionInline = false)
		}
	}

	/** Disarms the fallback [[java.lang.ref.Cleaner]] without running deletion or scheduling a [[blockingIoExecutor]] task (used when [[FileByteSink.discard]] aborts before creating a backing file on disk). */
	private[common] def disarmCleanerWithoutDeleting(): Unit = {
		coordinator.disarmWithoutDeleting(cleanable)
	}

	/** @inheritdoc\
	 * When [[deleteOnClose]] is `true`, disarms the fallback [[java.lang.ref.Cleaner]] without running filesystem I/O inline and dispatches `Files.deleteIfExists(path)` asynchronously onto [[blockingIoExecutor]] once no open reader or channel handles remain (never blocking callers such as a consensus sequencer). */
	override def close(): Unit = {
		if deleteOnClose then coordinator.triggerAsyncClose(cleanable)
	}
}

object FileByteSource {
	/** Shared [[java.lang.ref.Cleaner]] reaping unclosed [[FileByteSource]] and [[LazyFileAsyncReader]] instances. */
	private val cleaner: java.lang.ref.Cleaner = java.lang.ref.Cleaner.create()

	/** Bitmask isolating the 60-bit open-handle refcount stored in [[LifecycleCoordinator.state]]. */
	private val OpenHandleCountMask: Long = (1L << 60) - 1L

	/** Flag bit indicating that [[LifecycleCoordinator]] was disarmed without deleting (file never created on disk). */
	private val DisarmedBit: Long = 1L << 61

	/** Flag bit indicating that [[FileByteSource.close]] (or GC cleanup) requested deletion of the backing file. */
	private val CloseRequestedBit: Long = 1L << 62

	/** Creates a [[FileByteSource]] from an existing file path, querying [[Files.size]] upfront.
	 * @param path the file system path of the backing file.
	 * @param deleteOnClose whether the backing file should be deleted upon calling [[close]].
	 * @param blockingIoExecutor the [[Executor]] onto which [[FileByteSource.close]], async reader I/O, and GC fallback cleanup offload filesystem work.
	 * @return a new [[FileByteSource]] instance with exact [[FileByteSource.size]]. */
	def fromPath(
		path: Path,
		deleteOnClose: Boolean = false,
		blockingIoExecutor: Executor = BlockingIoExecutor.Default
	): FileByteSource =
		new FileByteSource(path, Files.size(path), deleteOnClose, blockingIoExecutor)

	/** Best-effort file unlink helper suppressing non-fatal errors so async teardown never crashes daemon threads or masks primary caller exceptions. */
	private def deletePathQuietly(path: Path): Unit = {
		try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
	}

	/** Thread-safe coordinator packing `CloseRequestedBit`, `DisarmedBit`, and `openHandleCount` into a single `AtomicLong` word.\
	 * Guarantees that on Windows `Files.deleteIfExists(path)` executes strictly after the final active [[openAsyncReader]], [[openChannel]], or [[transferTo]] handle closes its OS file descriptor. */
	private final class LifecycleCoordinator(
		path: Path,
		deleteOnClose: Boolean,
		blockingIoExecutor: Executor
	) extends Runnable {
		/** Packed 64-bit state word: bits `0..59` store `openHandleCount`, bit `61` is `DisarmedBit`, and bit `62` is `CloseRequestedBit`. */
		private val state: AtomicLong = new AtomicLong(0L)

		/** Attempts to increment `openHandleCount`; returns `false` if [[deleteOnClose]] is active and close or disarm has already occurred. */
		def tryAcquireHandle(): Boolean = {
			var acquired = false
			var done = false
			while !done do {
				val cur = state.get()
				if deleteOnClose && (cur & (CloseRequestedBit | DisarmedBit)) != 0L then {
					done = true
				} else {
					val count = cur & OpenHandleCountMask
					val next = (cur & ~OpenHandleCountMask) | (count + 1L)
					if state.compareAndSet(cur, next) then {
						acquired = true
						done = true
					}
				}
			}
			acquired
		}

		/** Decrements `openHandleCount` after an OS handle closes, scheduling or running `Files.deleteIfExists(path)` when the count reaches zero under `CloseRequestedBit`.\
		 * @param runDeletionInline when `true`, the caller is already on [[blockingIoExecutor]] and executes deletion directly without an extra hop. */
		def releaseHandle(runDeletionInline: Boolean): Unit = {
			var shouldDelete = false
			var done = false
			while !done do {
				val cur = state.get()
				val count = cur & OpenHandleCountMask
				assert(count > 0L, s"FileByteSource openHandleCount underflow for $path")
				val nextCount = count - 1L
				val next = (cur & ~OpenHandleCountMask) | nextCount
				if state.compareAndSet(cur, next) then {
					shouldDelete = deleteOnClose && nextCount == 0L && (next & CloseRequestedBit) != 0L && (next & DisarmedBit) == 0L
					done = true
				}
			}
			if shouldDelete then {
				if runDeletionInline then deletePathQuietly(path)
				else BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deletePathQuietly(path))
			}
		}

		/** Marks `CloseRequestedBit`, disarms the [[java.lang.ref.Cleaner]], and schedules deletion via [[BlockingIoExecutor.executeAlways]] only when no active handles remain. */
		def triggerAsyncClose(cleanable: Maybe[java.lang.ref.Cleaner.Cleanable]): Unit = {
			var becameCloseRequested = false
			var shouldScheduleDelete = false
			var done = false
			while !done do {
				val cur = state.get()
				if (cur & (CloseRequestedBit | DisarmedBit)) != 0L then {
					done = true
				} else {
					val next = cur | CloseRequestedBit
					if state.compareAndSet(cur, next) then {
						becameCloseRequested = true
						shouldScheduleDelete = (next & OpenHandleCountMask) == 0L
						done = true
					}
				}
			}
			if becameCloseRequested then {
				// Disarm Cleaner registration first; run() observes CloseRequestedBit != 0 and returns in O(1) without I/O.
				cleanable.foreach(_.clean())
				if shouldScheduleDelete then {
					BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deletePathQuietly(path))
				}
			}
		}

		/** Marks `DisarmedBit` and disarms the [[java.lang.ref.Cleaner]] without scheduling any deletion task on [[blockingIoExecutor]]. */
		def disarmWithoutDeleting(cleanable: Maybe[java.lang.ref.Cleaner.Cleanable]): Unit = {
			var becameDisarmed = false
			var done = false
			while !done do {
				val cur = state.get()
				if (cur & DisarmedBit) != 0L then {
					done = true
				} else {
					val next = cur | DisarmedBit
					if state.compareAndSet(cur, next) then {
						becameDisarmed = true
						done = true
					}
				}
			}
			if becameDisarmed then cleanable.foreach(_.clean())
		}

		/** [[java.lang.ref.Cleaner]] fallback invoked if [[FileByteSource]] becomes phantom-reachable before explicit [[FileByteSource.close]]. */
		override def run(): Unit = {
			var shouldScheduleDelete = false
			var done = false
			while !done do {
				val cur = state.get()
				if (cur & (CloseRequestedBit | DisarmedBit)) != 0L then {
					done = true
				} else {
					val next = cur | CloseRequestedBit
					if state.compareAndSet(cur, next) then {
						shouldScheduleDelete = (next & OpenHandleCountMask) == 0L
						done = true
					}
				}
			}
			if shouldScheduleDelete then {
				BlockingIoExecutor.executeAlways(blockingIoExecutor, () => deletePathQuietly(path))
			}
		}
	}

	/** [[ReadableByteChannel]] wrapper ensuring [[LifecycleCoordinator.releaseHandle]] runs strictly after the underlying [[FileChannel.close]] completes. */
	private final class RefCountedReadableChannel(
		delegate: FileChannel,
		coordinator: LifecycleCoordinator
	) extends ReadableByteChannel {
		/** Ensures idempotent refcount release even if [[close]] is invoked more than once. */
		private val closedOnce: AtomicBoolean = new AtomicBoolean(false)

		override def read(dst: ByteBuffer): Int = delegate.read(dst)
		override def isOpen: Boolean = delegate.isOpen

		override def close(): Unit = {
			if closedOnce.compareAndSet(false, true) then {
				try delegate.close() finally coordinator.releaseHandle(runDeletionInline = false)
			}
		}
	}

	/** Mutable session state and fallback [[java.lang.ref.Cleaner]] action shared by [[LazyFileAsyncReader]] without retaining a strong reference to it. */
	private final class AsyncReaderState(
		val path: Path,
		val blockingIoExecutor: Executor,
		val coordinator: LifecycleCoordinator
	) extends Runnable {
		/** Short lock guarding in-memory reader flags only; never held across filesystem I/O or handler callbacks. */
		private val stateLock: AnyRef = new AnyRef

		/** `true` once [[requestClose]] has been invoked (either explicitly or via GC cleaner). */
		private var closeRequested: Boolean = false

		/** `true` while an asynchronous chunk read task is running on [[blockingIoExecutor]]. */
		private var readInFlight: Boolean = false

		/** `true` once [[coordinator.releaseHandle]] has been called for this reader session. */
		private var handleReleased: Boolean = false

		/** Underlying read-only [[FileChannel]], opened lazily during the first non-empty read on [[blockingIoExecutor]]. */
		private var channel: FileChannel | Null = null

		/** Sequential file byte cursor advanced by the single-flight [[blockingIoExecutor]] read task. */
		private var position: Long = 0L

		/** Fallback [[java.lang.ref.Cleaner.Cleanable]] closing an abandoned reader's OS handle if the caller omits [[ByteSource.AsyncReader.close]]. */
		var cleanable: Maybe[java.lang.ref.Cleaner.Cleanable] = Maybe.empty

		/** Initiates an asynchronous read strictly on [[blockingIoExecutor]], returning `0` synchronously for empty destinations, [[ByteSource.AsyncReader.PENDING]] for asynchronous completion, or throwing submission failures synchronously after rolling back `readInFlight` without invoking [[handler]]. */
		def startRead[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
			val needsAsyncRead: Boolean = stateLock.synchronized {
				if closeRequested then throw new ClosedChannelException()
				if readInFlight then throw new IllegalStateException("Concurrent AsyncReader.read violates the single-flight contract")
				if !dst.hasRemaining then false
				else {
					readInFlight = true
					true
				}
			}

			if !needsAsyncRead then 0
			else {
				// Dispatch strictly on blockingIoExecutor after setting readInFlight so handler is never invoked inline before returning PENDING and rejection propagates without silent fallback.
				val rawHandler = handler.asInstanceOf[CompletionHandler[Integer, Any]]
				BlockingIoExecutor.executeStrictly(
					blockingIoExecutor,
					() => executeReadOnBlockingIo(dst, attachment, rawHandler)
				) { cause =>
					abortFailedReadSubmission()
					throw cause
				}
				ByteSource.AsyncReader.PENDING
			}
		}

		/** Rolls back `readInFlight` when submitting an async read task to [[blockingIoExecutor]] fails, completing any concurrent [[requestClose]] cleanup off the calling thread. */
		private def abortFailedReadSubmission(): Unit = {
			var chToClose: FileChannel | Null = null
			var shouldReleaseHandle = false
			var wasClosedDuringSubmission = false
			stateLock.synchronized {
				readInFlight = false
				if closeRequested then {
					wasClosedDuringSubmission = true
					chToClose = channel
					channel = null
					if !handleReleased then {
						handleReleased = true
						shouldReleaseHandle = true
					}
				}
			}
			if wasClosedDuringSubmission then {
				cleanable.foreach(_.clean())
				if chToClose ne null then {
					val ch = chToClose.nn
					BlockingIoExecutor.executeAlways(
						blockingIoExecutor,
						() => {
							try ch.close() catch { case NonFatal(_) => () }
							if shouldReleaseHandle then coordinator.releaseHandle(runDeletionInline = true)
						}
					)
				} else if shouldReleaseHandle then {
					coordinator.releaseHandle(runDeletionInline = false)
				}
			}
		}

		/** Opens [[channel]] lazily if needed, executes positional [[FileChannel.read]], and coordinates any concurrent [[requestClose]] on [[blockingIoExecutor]]. */
		private def executeReadOnBlockingIo(dst: ByteBuffer, attachment: Any, handler: CompletionHandler[Integer, Any]): Unit = {
			var readCount: Int = 0
			var failure: Throwable | Null = null
			try {
				val closingBeforeOpen = stateLock.synchronized(closeRequested)
				if closingBeforeOpen then {
					failure = new ClosedChannelException()
				} else {
					var ch = channel
					if ch eq null then {
						ch = FileChannel.open(path, StandardOpenOption.READ)
						channel = ch
					}
					readCount = ch.nn.read(dst, position)
					if readCount > 0 then position += readCount.toLong
				}
			} catch {
				case NonFatal(e) =>
					failure = e
			}

			var chToClose: FileChannel | Null = null
			var shouldReleaseHandle = false
			var wasClosedDuringRead = false
			stateLock.synchronized {
				readInFlight = false
				if closeRequested then {
					wasClosedDuringRead = true
					chToClose = channel
					channel = null
					if !handleReleased then {
						handleReleased = true
						shouldReleaseHandle = true
					}
					if failure eq null then failure = new ClosedChannelException()
				}
			}

			if wasClosedDuringRead then {
				cleanable.foreach(_.clean())
				if chToClose ne null then {
					try chToClose.nn.close() catch { case NonFatal(_) => () }
				}
				if shouldReleaseHandle then coordinator.releaseHandle(runDeletionInline = true)
			}

			val err = failure
			if err ne null then handler.failed(err, attachment)
			else handler.completed(Integer.valueOf(readCount), attachment)
		}

		/** Requests non-blocking reader closure; delegates closing and refcount release to [[blockingIoExecutor]] or an in-flight read task. */
		def requestClose(): Unit = {
			var chToClose: FileChannel | Null = null
			var shouldReleaseNow = false
			var becameCloseRequested = false
			stateLock.synchronized {
				if !closeRequested then {
					closeRequested = true
					becameCloseRequested = true
					if !readInFlight then {
						chToClose = channel
						channel = null
						if !handleReleased then {
							handleReleased = true
							shouldReleaseNow = true
						}
					}
				}
			}
			if becameCloseRequested then {
				cleanable.foreach(_.clean())
				if chToClose ne null then {
					val ch = chToClose.nn
					BlockingIoExecutor.executeAlways(
						blockingIoExecutor,
						() => {
							try ch.close() catch { case NonFatal(_) => () }
							if shouldReleaseNow then coordinator.releaseHandle(runDeletionInline = true)
						}
					)
				} else if shouldReleaseNow then {
					// No FileChannel was ever opened; release refcount off caller without unnecessary executor dispatch when close() was not requested.
					coordinator.releaseHandle(runDeletionInline = false)
				}
			}
		}

		/** Invoked by [[FileByteSource.cleaner]] if the owning [[LazyFileAsyncReader]] is garbage collected without calling [[ByteSource.AsyncReader.close]]. */
		override def run(): Unit = requestClose()
	}

	/** Lazy, single-flight [[ByteSource.AsyncReader]] delegating all file I/O and descriptor closure off caller and NIO.2 threads via [[AsyncReaderState]]. */
	private final class LazyFileAsyncReader(state: AsyncReaderState) extends ByteSource.AsyncReader {
		override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int =
			state.startRead(dst, attachment, handler)

		/** @inheritdoc
		 * Initiates non-blocking closure of any open underlying [[FileChannel]] on [[blockingIoExecutor]] and releases the parent handle refcount once closed. */
		override def close(): Unit = state.requestClose()
	}
}

/** An in-memory [[ByteSource]] implementation backed by a [[ByteBuffer]].\
 * Multi-session extraction independence is achieved by duplicating the underlying buffer on each call, preserving independent buffer cursors.
 * @param buffer the backing buffer containing the source bytes between its current position and limit. */
final class BufferByteSource(val buffer: ByteBuffer) extends ByteSource {

	override val size: Long = buffer.remaining().toLong

	override def openAsyncReader(): ByteSource.AsyncReader = new ByteSource.AsyncReader {
		private val duplicate = buffer.duplicate()
		private var open = true

		override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
			if !open then throw new ClosedChannelException()
			else if !duplicate.hasRemaining then -1
			else {
				val toTransfer = math.min(dst.remaining(), duplicate.remaining())
				val savedLimit = duplicate.limit()
				duplicate.limit(duplicate.position() + toTransfer)
				dst.put(duplicate)
				duplicate.limit(savedLimit)
				toTransfer
			}
		}

		override def close(): Unit = {
			open = false
		}
	}

	override def openChannel(): ReadableByteChannel = new ReadableByteChannel {
		private val duplicate = buffer.duplicate()
		private var open = true

		override def read(dst: ByteBuffer): Int = {
			if !open then throw new ClosedChannelException()
			if !duplicate.hasRemaining then -1
			else {
				val toTransfer = math.min(dst.remaining(), duplicate.remaining())
				val savedLimit = duplicate.limit()
				duplicate.limit(duplicate.position() + toTransfer)
				dst.put(duplicate)
				duplicate.limit(savedLimit)
				toTransfer
			}
		}

		override def isOpen: Boolean = open
		override def close(): Unit = { open = false }
	}

	override def transferTo(target: WritableByteChannel): Long = {
		val duplicate = buffer.duplicate()
		val total = duplicate.remaining().toLong
		while duplicate.hasRemaining do {
			target.write(duplicate)
		}
		total
	}
}

object BufferByteSource {

	/** Creates a [[BufferByteSource]] wrapping the supplied byte array.
	 * @param bytes the byte array to wrap.
	 * @return a new [[BufferByteSource]] backed by a heap buffer. */
	def apply(bytes: Array[Byte]): BufferByteSource = new BufferByteSource(ByteBuffer.wrap(bytes))

	/** Creates a [[BufferByteSource]] wrapping the supplied immutable byte array.
	 * @param bytes the immutable byte array to wrap.
	 * @return a new [[BufferByteSource]] backed by a heap buffer. */
	@targetName("applyIArray")
	def apply(bytes: IArray[Byte]): BufferByteSource = new BufferByteSource(ByteBuffer.wrap(bytes.unsafeArray))
}
