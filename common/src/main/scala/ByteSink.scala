package readren.common

import java.nio.ByteBuffer
import java.nio.channels.CompletionHandler
import java.nio.file.Path
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong

/** A single-use, write-only staged accumulator that ingests bytes asynchronously and transitions into an immutable [[ByteSource]].
 *
 * ==Capabilities & Operational Guarantees==
 *  - '''Declared Capacity:''' Declares an [[expectedSize]] upfront, enabling implementations to pre-allocate memory buffers or defer lazy file creation.
 *  - '''Early Handle Projection:''' Exposes the resulting [[byteSource]] handle immediately upon sink construction, allowing callers to bind references and assemble composite domain structures before byte transfer completes.
 *  - '''Asynchronous Ingestion:''' Ingests byte chunks non-blocking via [[write]] using standard NIO.2 completion callbacks.
 *  - '''Strict Terminal Lifecycle:''' An active sink begins in the ingesting state and must transition into exactly one of two mutually exclusive terminal states:
 *    - [[seal]]: Flushes all written data to storage, closes write handles off the caller thread when file-backed, and finalizes the projected [[ByteSource]] for reading.
 *    - [[discard]]: Aborts ingestion non-blockingly, coordinates channel closure, and unlinks/deletes any ephemeral physical storage (creating no file if discarded prior to first flush).
 *
 * ==Concurrency Contract (Single-Flight Invariant)==
 * At most one [[write]] or [[seal]] operation may be pending per [[ByteSink]] instance at any given time.
 * Initiating a new write before the previous completion callback has executed is strictly prohibited.\
 * Implementations must not invoke [[java.nio.channels.CompletionHandler]] inline before returning [[ByteSink.PENDING]] from [[write]] or `false` from [[seal]]: synchronous completions are reported via the returned `Int` or `Boolean` (`true`), synchronous entry-time failures (such as writing or sealing after [[seal]] or [[discard]]) throw directly without invoking [[java.nio.channels.CompletionHandler]], and only post-return asynchronous continuations notify [[java.nio.channels.CompletionHandler]]. Callers without an iterative trampoline rely on this separation to prevent unbounded stack recursion and inverted callback ordering.
 *
 * @note Common use cases include staging incoming out-of-line network message streams and spooling uploaded files to temporary storage. */
trait ByteSink {

	/** The [[ByteSource]] handle that will be populated by this sink.\
	 * This handle is available immediately upon sink creation so that enclosing messages or domain objects can be constructed synchronously before byte ingestion completes.
	 * @return the projected [[ByteSource]] instance. */
	def byteSource: ByteSource

	/** The total number of bytes expected to be written to this sink. */
	def expectedSize: Long

	/** Writes bytes from the source buffer into this sink.\
	 * Consumes all bytes between `src.position()` and `src.limit()`.
	 * @param src the buffer containing the bytes to write.
	 * @param attachment an arbitrary user attachment passed through to [[handler]]; may be `null`.
	 * @param handler the callback invoked upon asynchronous write completion (reporting the total bytes written) or failure.
	 * @return the number of bytes written synchronously (`>= 0`), or [[ByteSink.PENDING]] if completing asynchronously via [[handler]].
	 * @throws java.nio.channels.ClosedChannelException if this sink has already been sealed or discarded. */
	def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int

	/** Finalizes this sink upon successful ingestion of all [[expectedSize]] bytes, flushing any pending buffers and closing write channel handles so the projected [[byteSource]] becomes readable.\
	 * Dual-mode completion mirrors [[write]]: returns `true` if sealing completed synchronously without invoking [[handler]], or `false` if sealing is executing asynchronously and will notify [[handler]] upon completion or failure. Implementations must never invoke [[handler]] inline before returning `false`.
	 * @param attachment an arbitrary user attachment passed through to [[handler]]; may be `null`.
	 * @param handler the callback notified when asynchronous sealing completes or fails (never invoked when this method returns `true` or throws).
	 * @return `true` if sealed synchronously without invoking [[handler]]; `false` if completing asynchronously via [[handler]].
	 * @throws java.nio.channels.ClosedChannelException if this sink has already been discarded. */
	def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean

	/** Aborts ingestion non-blockingly and ensures all allocated physical storage is cleaned up.\
	 * Coordinates closure of any open or in-flight channel handles and unlinks any created temporary files off the caller thread; creates no file on disk when invoked prior to first flush. */
	def discard(): Unit
}

object ByteSink {

	/** Sentinel returned by [[ByteSink.write]] indicating that write completion will be signaled asynchronously via the handler callback. */
	inline val PENDING: -1 = -1

	/** Factory strategy for provisioning a [[ByteSink]] based on the expected byte length of an incoming stream. */
	trait Allocator {

		/** Allocates and configures a [[ByteSink]] suitable for staging a stream of the specified size.\
		 * The [[ByteSink.byteSource]] projected by every allocated sink MUST uphold [[ByteSource.close]]'s non-blocking, idempotent, and thread-safe contract.
		 * @param expectedSize the expected total length of the byte stream.
		 * @return a fresh [[ByteSink]] instance. */
		def allocate(expectedSize: Long): ByteSink
	}

	/** A size-tiered allocator that routes small streams into heap memory buffers and larger streams into lazily created temporary disk files.\
	 * Computes unique collision-resistant file paths purely in memory during [[allocate]] so neither `sequencer` nor NIO.2 socket threads perform synchronous filesystem metadata syscalls (`Files.createTempFile`).
	 * @param inMemoryThreshold the maximum byte length eligible for in-memory buffer staging (default 64 KiB).
	 * @param tempFilePrefix the filename prefix used when generating temporary staging file paths.
	 * @param tempFileSuffix the filename suffix used when generating temporary staging file paths.
	 * @param blockingIoExecutor the [[Executor]] used by allocated [[FileByteSink]] / [[FileByteSource]] instances for lazy file creation, chunk I/O, sealing, and temporary file deletion. */
	class DefaultAllocator(
		val inMemoryThreshold: Int = 64 * 1024,
		val tempFilePrefix: String = "matrix-bytesource-",
		val tempFileSuffix: String = ".bin",
		val blockingIoExecutor: Executor = BlockingIoExecutor.Default
	) extends Allocator {

		/** System temporary directory resolved once to avoid per-allocation system property lookups. */
		private val tempDir: Path = Path.of(System.getProperty("java.io.tmpdir"))

		/** Per-allocator random UUID prefix preventing collisions across JVMs or multiple allocator instances without lock contention on `SecureRandom` per file. */
		private val allocatorNonce: String = java.util.UUID.randomUUID().toString

		/** Monotonic per-allocator sequence number guaranteeing unique path generation purely in memory. */
		private val fileSequence: AtomicLong = new AtomicLong(0L)

		/** Allocates a [[BufferByteSink]] for payloads up to [[inMemoryThreshold]] or a lazy [[FileByteSink]] whose temporary path is computed purely in memory without filesystem syscalls.
		 * @param expectedSize the expected total byte length of the incoming stream.
		 * @return a newly constructed [[BufferByteSink]] or lazy [[FileByteSink]]. */
		override def allocate(expectedSize: Long): ByteSink = {
			if expectedSize <= inMemoryThreshold then new BufferByteSink(expectedSize.toInt)
			else {
				// Purely in-memory path generation upholds the Early Handle Projection invariant without calling Files.createTempFile on NIO.2 threads.
				val stagedPath = tempDir.resolve(s"$tempFilePrefix$allocatorNonce-${fileSequence.incrementAndGet()}$tempFileSuffix")
				new FileByteSink(stagedPath, expectedSize, blockingIoExecutor = blockingIoExecutor, createNewFile = true)
			}
		}
	}

	/** The default singleton allocator instance with a 64 KiB in-memory threshold. */
	object DefaultAllocator extends DefaultAllocator(64 * 1024, "matrix-bytesource-", ".bin", BlockingIoExecutor.Default)
}
