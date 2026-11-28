package readren.common

import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler}

/** An in-memory [[ByteSink]] implementation backed by a writable [[ByteBuffer]].\
 * Wraps a caller-supplied buffer across its initial `[position, limit)` range, or allocates a heap [[ByteBuffer]] via the secondary `Int` constructor to avoid direct-memory zeroing and GC cleaner overhead for small streams.
 * @param backing the writable [[ByteBuffer]] whose initial remaining range (`[position, limit)`) will be populated. */
final class BufferByteSink(backing: ByteBuffer) extends ByteSink {
	require(!backing.isReadOnly, "BufferByteSink requires a writable ByteBuffer")

	/** Lifecycle state: `0` = active/ingesting, `1` = sealed, `2` = discarded. */
	private var lifecycleState: Int = BufferByteSink.StateActive

	/** Allocates a heap-backed [[BufferByteSink]] of the specified byte length.
	 * @param byteLength the exact capacity of the heap [[ByteBuffer]] to allocate. */
	def this(byteLength: Int) = this(ByteBuffer.allocate(byteLength))

	override val expectedSize: Long = backing.remaining().toLong

	override val byteSource: BufferByteSource = new BufferByteSource(backing.asReadOnlyBuffer())

	override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
		if lifecycleState != BufferByteSink.StateActive then throw new ClosedChannelException()
		val bytesToWrite = src.remaining()
		backing.put(src)
		bytesToWrite
	}

	/** Finalizes this in-memory sink synchronously without invoking [[handler]] or allocating asynchronous state.
	 * @param attachment unused attachment parameter ignored for synchronous completion.
	 * @param handler unused completion handler (never invoked because this method always returns `true`).
	 * @return always `true`, indicating synchronous completion.
	 * @throws java.nio.channels.ClosedChannelException if this sink was already [[discard]]ed. */
	override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
		if lifecycleState == BufferByteSink.StateDiscarded then throw new ClosedChannelException()
		lifecycleState = BufferByteSink.StateSealed
		true
	}

	override def discard(): Unit = {
		lifecycleState = BufferByteSink.StateDiscarded
	}
}

object BufferByteSink {
	/** Lifecycle constant indicating an active ingesting [[BufferByteSink]]. */
	private inline val StateActive = 0

	/** Lifecycle constant indicating a sealed [[BufferByteSink]]. */
	private inline val StateSealed = 1

	/** Lifecycle constant indicating a discarded [[BufferByteSink]]. */
	private inline val StateDiscarded = 2
}
