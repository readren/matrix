package readren.common

import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler, FileChannel}
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.Executor
import scala.util.control.NonFatal

/** A [[ByteSink]] implementation backed by a lazily created temporary file via blocking [[FileChannel]] I/O executed strictly on [[blockingIoExecutor]].\
 * Small fragments below [[blockBufferCapacity]] are coalesced synchronously in a lazily allocated heap staging buffer until a full block is accumulated, [[expectedSize]] is reached, or [[seal]] is called; full-block and stream-completing writes bypass staging without extra copies.\
 * Neither [[write]], [[seal]], nor [[discard]] performs filesystem metadata or data syscalls on the calling thread (such as a `sequencer` or shared NIO.2 socket completion thread): when [[createNewFile]] is `true`, no file exists on disk until the first flush executes on [[blockingIoExecutor]].\
 * Forward-progress writes and seals dispatch strictly via [[BlockingIoExecutor.executeStrictly]] so executor rejections roll back state, schedule off-caller cleanup of any already created file or channel, and throw synchronously without invoking `CompletionHandler`.\
 * Upon [[seal]], any remaining staged tail is flushed and the write channel is closed asynchronously on [[blockingIoExecutor]] so the projected [[FileByteSource]] (configured with `deleteOnClose = true`) becomes readable.\
 * Upon [[discard]], teardown is strictly non-blocking: if discarded prior to the first flush on a lazy file, zero syscalls run and the projected [[FileByteSource]]'s [[java.lang.ref.Cleaner]] is disarmed without scheduling deletion; otherwise channel closure and unlinking execute off the caller thread via [[BlockingIoExecutor.executeAlways]] (coordinating cleanly if an open, write, or seal is in flight).
 * @param path the file system path of the staging file.
 * @param expectedSize the total number of bytes expected to be written.
 * @param blockBufferCapacity the staging block size in bytes used to coalesce small writes before flushing to disk (default 64 KiB; `0` disables buffering).
 * @param blockingIoExecutor the [[Executor]] onto which file creation, chunk writes, and sealing run strictly, and which is preferred for channel closure and file deletion during [[discard]].
 * @param createNewFile if `true`, the file is assumed not to exist yet and is created lazily on first flush using `CREATE_NEW` with restrictive POSIX `0600` permissions when supported; if `false`, `CREATE` is used so pre-created test paths work seamlessly. */
final class FileByteSink(
	val path: Path,
	override val expectedSize: Long,
	val blockBufferCapacity: Int = FileByteSink.DefaultBlockBufferCapacity,
	val blockingIoExecutor: Executor = BlockingIoExecutor.Default,
	val createNewFile: Boolean = false
) extends ByteSink {
	require(blockBufferCapacity >= 0, s"blockBufferCapacity must be non-negative, got $blockBufferCapacity")

	/** Lock protecting short in-memory state transitions only; never held across filesystem I/O or [[CompletionHandler]] invocations. */
	private val stateLock: AnyRef = new AnyRef

	/** Current lifecycle state (`StateOpen`, `StateSealing`, `StateSealed`, `StateDiscardPending`, `StateDiscarded`). */
	private var lifecycleState: Int = FileByteSink.StateOpen

	/** `true` while an offloaded write or seal task owns channel/buffer I/O on [[blockingIoExecutor]]. */
	private var opInFlight: Boolean = false

	/** `true` once [[FileChannel.open]] has created or opened [[path]] on disk. */
	private var fileCreated: Boolean = false

	/** Underlying writable [[FileChannel]], opened lazily on [[blockingIoExecutor]] during the first flush or zero-byte seal. */
	private var channel: FileChannel | Null = null

	/** File byte offset of the next write to [[channel]], mutated solely by the active single-flight I/O task. */
	private var position: Long = 0L

	/** Effective staging block capacity capped to [[expectedSize]] when positive so small-file test configurations avoid over-allocating. */
	private val effectiveBlockCapacity: Int =
		if blockBufferCapacity == 0 then 0
		else if expectedSize > 0L then math.min(blockBufferCapacity.toLong, expectedSize).toInt
		else blockBufferCapacity

	/** Lazily allocated heap buffer used to coalesce sub-block writes before dispatching to [[blockingIoExecutor]]. */
	private var stagingBuffer: ByteBuffer | Null = null

	override val byteSource: FileByteSource = new FileByteSource(path, size = expectedSize, deleteOnClose = true, blockingIoExecutor = blockingIoExecutor)

	/** Ensures [[stagingBuffer]] is allocated when coalescing sub-block fragments. */
	private def ensureStagingBuffer(): ByteBuffer = {
		val existing = stagingBuffer
		if existing ne null then existing
		else {
			val allocated = ByteBuffer.allocate(effectiveBlockCapacity)
			stagingBuffer = allocated
			allocated
		}
	}

	/** Lazily opens [[channel]] on a [[blockingIoExecutor]] thread, applying POSIX `0600` attributes only when the target filesystem supports the `"posix"` view (so Windows filesystems never throw [[UnsupportedOperationException]]). */
	private def openWriteChannelOnBlockingIo(): FileChannel = {
		val existing = channel
		if existing ne null then existing
		else {
			val openOptions =
				if createNewFile then FileByteSink.CreateNewWriteOptions
				else FileByteSink.CreateWriteOptions
			val supportsPosix = path.getFileSystem.supportedFileAttributeViews().contains("posix")
			val opened =
				if supportsPosix && createNewFile then FileChannel.open(path, openOptions, FileByteSink.OwnerOnlyFileAttribute)
				else FileChannel.open(path, openOptions)
			channel = opened
			fileCreated = true
			opened
		}
	}

	/** Writes the entire remaining slice of `buf` into `ch` at positional offset [[position]], advancing [[position]] and checking for concurrent [[StateDiscardPending]] between loop iterations. */
	private def writeFullyPositional(ch: FileChannel, buf: ByteBuffer): Unit = {
		while buf.hasRemaining do {
			if isDiscardPendingOrDiscarded() then throw new ClosedChannelException()
			val written = ch.write(buf, position)
			if written <= 0 then throw new java.io.IOException(s"FileByteSink wrote $written bytes to $path at position $position")
			position += written.toLong
		}
	}

	/** Reads whether [[discard]] has transitioned this sink out of active ingestion. */
	private def isDiscardPendingOrDiscarded(): Boolean =
		stateLock.synchronized {
			lifecycleState == FileByteSink.StateDiscardPending || lifecycleState == FileByteSink.StateDiscarded
		}

	/** Rolls back an in-flight write or seal whose dispatch to [[blockingIoExecutor]] failed, transitioning to [[FileByteSink.StateDiscarded]] and ensuring any opened channel or staging file is cleaned up off the calling thread via [[BlockingIoExecutor.executeAlways]]. */
	private def abortFailedIoSubmission(): Unit = {
		var chToCleanup: FileChannel | Null = null
		var mustUnlink = false
		stateLock.synchronized {
			opInFlight = false
			lifecycleState = FileByteSink.StateDiscarded
			stagingBuffer = null
			chToCleanup = channel
			channel = null
			mustUnlink = fileCreated || !createNewFile
		}
		byteSource.disarmCleanerWithoutDeleting()
		if (chToCleanup ne null) || mustUnlink then {
			val ch = chToCleanup
			val unlink = mustUnlink
			BlockingIoExecutor.executeAlways(
				blockingIoExecutor,
				() => {
					if ch ne null then {
						try ch.close() catch { case NonFatal(_) => () }
					}
					if unlink then {
						try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
					}
				}
			)
		}
	}

	/** Ingests bytes from `src`, coalescing small sub-block chunks synchronously or dispatching full-block writes strictly onto [[blockingIoExecutor]] (propagating submission failures synchronously without invoking `handler`). */
	override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
		val bytesToWrite = src.remaining()
		// State transition check under short lock: entry-time errors throw synchronously without invoking handler.
		val modeOrSyncWritten: Int = stateLock.synchronized {
			if lifecycleState != FileByteSink.StateOpen then throw new ClosedChannelException()
			if opInFlight then throw new IllegalStateException("Concurrent FileByteSink.write violates the single-flight contract")
			if bytesToWrite == 0 then 0
			else {
				val currentBuf = stagingBuffer
				val bufferedBytes = if currentBuf ne null then currentBuf.position() else 0
				if bufferedBytes == 0 && (effectiveBlockCapacity == 0 || bytesToWrite >= effectiveBlockCapacity || position + bytesToWrite.toLong >= expectedSize) then {
					// Zero-copy direct flush: bypass staging buffer.
					opInFlight = true
					FileByteSink.ModeDirectWrite
				} else {
					val buf = ensureStagingBuffer()
					val stagingRemaining = buf.remaining()
					if bytesToWrite < stagingRemaining && (position + bufferedBytes.toLong + bytesToWrite.toLong) < expectedSize then {
						// Pure in-memory coalescing: no disk I/O and no handler callback.
						buf.put(src)
						bytesToWrite
					} else if bytesToWrite <= stagingRemaining then {
						buf.put(src)
						buf.flip()
						opInFlight = true
						FileByteSink.ModeFlushStagingOnly
					} else {
						val savedLimit = src.limit()
						src.limit(src.position() + stagingRemaining)
						buf.put(src)
						src.limit(savedLimit)
						buf.flip()
						opInFlight = true
						FileByteSink.ModeFlushStagingThenSrc
					}
				}
			}
		}

		if modeOrSyncWritten >= 0 then modeOrSyncWritten
		else {
			// Dispatch strictly onto blockingIoExecutor AFTER acquiring opInFlight so handler is never invoked inline before returning PENDING and rejection propagates without fallback.
			val rawHandler = handler.asInstanceOf[CompletionHandler[Integer, Any]]
			BlockingIoExecutor.executeStrictly(
				blockingIoExecutor,
				() => runAsyncWriteOnBlockingIo(modeOrSyncWritten, src, bytesToWrite, attachment, rawHandler)
			) { cause =>
				abortFailedIoSubmission()
				throw cause
			}
			ByteSink.PENDING
		}
	}

	/** Executes an offloaded write cycle (`ModeDirectWrite`, `ModeFlushStagingOnly`, or `ModeFlushStagingThenSrc`) on [[blockingIoExecutor]] and coordinates completion with concurrent [[discard]]. */
	private def runAsyncWriteOnBlockingIo(
		mode: Int,
		src: ByteBuffer,
		consumedBytes: Int,
		attachment: Any,
		handler: CompletionHandler[Integer, Any]
	): Unit = {
		var failure: Throwable | Null = null
		try {
			if isDiscardPendingOrDiscarded() then {
				failure = new ClosedChannelException()
			} else {
				val ch = openWriteChannelOnBlockingIo()
				(mode: @scala.annotation.switch) match {
					case FileByteSink.ModeDirectWrite =>
						writeFullyPositional(ch, src)
						if position >= expectedSize then stagingBuffer = null

					case FileByteSink.ModeFlushStagingOnly =>
						val buf = stagingBuffer.nn
						writeFullyPositional(ch, buf)
						buf.clear()
						if position >= expectedSize then stagingBuffer = null

					case FileByteSink.ModeFlushStagingThenSrc =>
						val buf = stagingBuffer.nn
						writeFullyPositional(ch, buf)
						buf.clear()
						val remaining = src.remaining()
						if remaining == 0 then {
							if position >= expectedSize then stagingBuffer = null
						} else if effectiveBlockCapacity == 0 || remaining >= effectiveBlockCapacity || position + remaining.toLong >= expectedSize then {
							writeFullyPositional(ch, src)
							if position >= expectedSize then stagingBuffer = null
						} else {
							buf.put(src)
						}

					case _ => ()
				}
			}
		} catch {
			case NonFatal(e) =>
				failure = e
		}

		// Finalize opInFlight and handle any discard() that raced while I/O was active before notifying handler.
		var chToCleanup: FileChannel | Null = null
		var mustUnlinkOnDiscard = false
		var closedDueToDiscard = false
		stateLock.synchronized {
			opInFlight = false
			if lifecycleState == FileByteSink.StateDiscardPending then {
				lifecycleState = FileByteSink.StateDiscarded
				stagingBuffer = null
				chToCleanup = channel
				channel = null
				mustUnlinkOnDiscard = fileCreated || !createNewFile
				closedDueToDiscard = true
				if failure eq null then failure = new ClosedChannelException()
			}
		}

		if chToCleanup ne null then {
			try chToCleanup.nn.close() catch { case NonFatal(_) => () }
		}
		if mustUnlinkOnDiscard then {
			byteSource.disarmCleanerWithoutDeleting()
			try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
		} else if closedDueToDiscard then {
			byteSource.disarmCleanerWithoutDeleting()
		}

		val err = failure
		if err ne null then handler.failed(err, attachment)
		else handler.completed(Integer.valueOf(consumedBytes), attachment)
	}

	/** Finalizes this file-backed sink asynchronously strictly on [[blockingIoExecutor]], flushing any buffered tail and closing the write [[FileChannel]] before notifying [[handler]].\
	 * Never blocks the calling thread and never invokes [[handler]] inline before returning `false`; submission rejection rolls back and cleans up any staged resources before throwing synchronously.
	 * @param attachment an arbitrary user attachment passed through to [[handler]]; may be `null`.
	 * @param handler the callback invoked once tail flushing and channel closing finish or fail.
	 * @return `true` if this sink was already sealed, or `false` when sealing proceeds asynchronously via [[handler]].
	 * @throws java.nio.channels.ClosedChannelException if this sink has been [[discard]]ed. */
	override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
		val alreadySealed: Boolean = stateLock.synchronized {
			if lifecycleState == FileByteSink.StateDiscardPending || lifecycleState == FileByteSink.StateDiscarded then {
				throw new ClosedChannelException()
			}
			if lifecycleState == FileByteSink.StateSealed then {
				true
			} else if opInFlight || lifecycleState == FileByteSink.StateSealing then {
				throw new IllegalStateException("Cannot seal FileByteSink while another write or seal operation is in flight")
			} else {
				lifecycleState = FileByteSink.StateSealing
				opInFlight = true
				false
			}
		}

		if alreadySealed then true
		else {
			val rawHandler = handler.asInstanceOf[CompletionHandler[Void, Any]]
			BlockingIoExecutor.executeStrictly(
				blockingIoExecutor,
				() => runAsyncSealOnBlockingIo(attachment, rawHandler)
			) { cause =>
				abortFailedIoSubmission()
				throw cause
			}
			false
		}
	}

	/** Flushes any staged tail bytes, ensures the staging file exists on disk (even for 0-byte streams), and closes [[channel]] on [[blockingIoExecutor]]. */
	private def runAsyncSealOnBlockingIo(attachment: Any, handler: CompletionHandler[Void, Any]): Unit = {
		var failure: Throwable | Null = null
		try {
			if isDiscardPendingOrDiscarded() then {
				failure = new ClosedChannelException()
			} else {
				val tailBuf = stagingBuffer
				stagingBuffer = null
				if (tailBuf ne null) && tailBuf.position() > 0 then {
					val ch = openWriteChannelOnBlockingIo()
					tailBuf.flip()
					writeFullyPositional(ch, tailBuf)
				} else if !fileCreated then {
					// Ensure even a 0-byte FileByteSink materializes its file on disk before seal completes so FileByteSource readers succeed consistently.
					openWriteChannelOnBlockingIo()
				}
				val chToClose = channel
				channel = null
				if chToClose ne null then chToClose.close()
			}
		} catch {
			case NonFatal(e) =>
				failure = e
				val chToClose = channel
				channel = null
				if chToClose ne null then {
					// Best-effort close on seal failure so OS file descriptors do not leak.
					try chToClose.close() catch { case NonFatal(_) => () }
				}
		}

		var mustUnlinkOnDiscard = false
		var closedDueToDiscard = false
		stateLock.synchronized {
			opInFlight = false
			if lifecycleState == FileByteSink.StateDiscardPending then {
				lifecycleState = FileByteSink.StateDiscarded
				mustUnlinkOnDiscard = fileCreated || !createNewFile
				closedDueToDiscard = true
				if failure eq null then failure = new ClosedChannelException()
			} else if failure eq null then {
				lifecycleState = FileByteSink.StateSealed
			} else {
				lifecycleState = FileByteSink.StateDiscarded
				mustUnlinkOnDiscard = fileCreated || !createNewFile
			}
		}

		if mustUnlinkOnDiscard then {
			byteSource.disarmCleanerWithoutDeleting()
			try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
		} else if closedDueToDiscard then {
			byteSource.disarmCleanerWithoutDeleting()
		}

		val err = failure
		if err ne null then handler.failed(err, attachment)
		else handler.completed(null, attachment)
	}

	/** Aborts ingestion non-blockingly without running filesystem syscalls on the caller thread.\
	 * If discarded prior to the first flush on a lazily created sink (`!fileCreated && createNewFile`), transitions directly to [[FileByteSink.StateDiscarded]] and disarms the projected [[FileByteSource]]'s cleaner with zero syscalls and zero [[blockingIoExecutor]] dispatches; if an I/O operation is currently in flight, delegates cleanup to the completing task; otherwise guarantees channel closure and file unlinking execute off the caller thread via [[BlockingIoExecutor.executeAlways]]. */
	override def discard(): Unit = {
		var action = FileByteSink.DiscardNoOp
		var channelToClose: FileChannel | Null = null
		stateLock.synchronized {
			lifecycleState match {
				case FileByteSink.StateDiscarded | FileByteSink.StateDiscardPending =>
					action = FileByteSink.DiscardNoOp
				case FileByteSink.StateSealed =>
					lifecycleState = FileByteSink.StateDiscarded
					stagingBuffer = null
					action = FileByteSink.DiscardCloseByteSource
				case _ if opInFlight =>
					// Defer close/delete to the active blockingIoExecutor task so it never races with in-flight FileChannel.open/write.
					lifecycleState = FileByteSink.StateDiscardPending
					stagingBuffer = null
					action = FileByteSink.DiscardNoOp
				case _ =>
					lifecycleState = FileByteSink.StateDiscarded
					stagingBuffer = null
					channelToClose = channel
					channel = null
					if fileCreated || !createNewFile then action = FileByteSink.DiscardAsyncUnlink
					else action = FileByteSink.DiscardDisarmOnly
			}
		}

		(action: @scala.annotation.switch) match {
			case FileByteSink.DiscardNoOp => ()
			case FileByteSink.DiscardDisarmOnly =>
				// No file was ever created on disk; disarm GC Cleaner without scheduling Files.deleteIfExists.
				byteSource.disarmCleanerWithoutDeleting()
			case FileByteSink.DiscardCloseByteSource =>
				byteSource.close()
			case FileByteSink.DiscardAsyncUnlink =>
				byteSource.disarmCleanerWithoutDeleting()
				val ch = channelToClose
				BlockingIoExecutor.executeAlways(
					blockingIoExecutor,
					() => {
						if ch ne null then {
							// Suppress secondary close errors so unlinking can still proceed.
							try ch.close() catch { case NonFatal(_) => () }
						}
						try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
					}
				)
		}
	}
}

object FileByteSink {
	/** Default staging block capacity (64 KiB) used to coalesce small writes before flushing to [[FileChannel]]. */
	inline val DefaultBlockBufferCapacity = 65536

	/** Open options used when [[FileByteSink.createNewFile]] is `true` so lazy creation never overwrites an existing file. */
	private val CreateNewWriteOptions: java.util.Set[StandardOpenOption] =
		java.util.EnumSet.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)

	/** Open options used when [[FileByteSink.createNewFile]] is `false`. */
	private val CreateWriteOptions: java.util.Set[StandardOpenOption] =
		java.util.EnumSet.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE)

	/** Owner-only POSIX file permissions (`rw-------`) applied lazily on POSIX filesystems so Windows never constructs POSIX permission sets. */
	private lazy val OwnerOnlyFileAttribute =
		PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))

	private inline val StateOpen = 0
	private inline val StateSealing = 1
	private inline val StateSealed = 2
	private inline val StateDiscardPending = 3
	private inline val StateDiscarded = 4

	private inline val ModeDirectWrite = -1
	private inline val ModeFlushStagingOnly = -2
	private inline val ModeFlushStagingThenSrc = -3

	private inline val DiscardNoOp = 0
	private inline val DiscardDisarmOnly = 1
	private inline val DiscardCloseByteSource = 2
	private inline val DiscardAsyncUnlink = 3
}
