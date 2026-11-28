package readren.nexus
package cluster.serialization

import readren.common.ByteSource

import java.nio.ByteBuffer
import scala.collection.mutable.ArrayBuffer

/** A standalone [[Serializer.Writer]] that encodes values into a growable sequence of heap [[ByteBuffer]] chunks with an isolated [[RecyclableIdentityIntMap]] reference-deduplication table and strict out-of-line [[ByteSource]] capture.
 * Enforces an upper bound (`maxEncodedBytes`) on the total number of skeleton bytes produced so oversized payloads fail fast before exhausting heap memory.
 * @param governingVersion the [[ProtocolVersion]] governing serialization of the encoded payload.
 * @param chunkCapacity the maximum byte capacity allocated for each heap [[ByteBuffer]] chunk (default 64 KiB).
 * @param maxEncodedBytes the maximum total number of skeleton bytes allowed to be written into this writer before throwing [[Serializer.SerializationException]].
 * @param initialChunkCapacity the starting chunk capacity (capped to `chunkCapacity`), growing geometrically up to `chunkCapacity` as additional chunks are allocated.*/
final class ChunkedHeapWriter(
	override val governingVersion: ProtocolVersion,
	val chunkCapacity: Int = ChunkedHeapWriter.DefaultChunkCapacity,
	val maxEncodedBytes: Long = Long.MaxValue,
	val initialChunkCapacity: Int = ChunkedHeapWriter.DefaultChunkCapacity
) extends Serializer.Writer(new RecyclableIdentityIntMap()), ByteSourceWriter {
	require(chunkCapacity >= Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION, s"chunkCapacity must be at least ${Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION}, got $chunkCapacity")
	require(initialChunkCapacity >= Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION, s"initialChunkCapacity must be at least ${Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION}, got $initialChunkCapacity")
	require(maxEncodedBytes >= 0L, s"maxEncodedBytes must be non-negative, got $maxEncodedBytes")

	private val completedChunks: ArrayBuffer[ByteBuffer] = new ArrayBuffer[ByteBuffer](4)
	private val capturedByteSources: ArrayBuffer[ByteSource] = new ArrayBuffer[ByteSource](0)
	private var currentChunkCapacity: Int = math.min(initialChunkCapacity, chunkCapacity)
	// Cap initial buffer to maxEncodedBytes so activeBuffer.remaining() never exceeds the total byte budget.
	private var activeBuffer: ByteBuffer = ByteBuffer.allocate(math.min(currentChunkCapacity.toLong, maxEncodedBytes).toInt)
	private var completedBytesCount: Long = 0L

	/** Total number of bytes written to this writer so far across completed chunks and the active buffer. */
	def totalBytesWritten: Long = completedBytesCount + activeBuffer.position().toLong

	override def position: Int = math.min(totalBytesWritten, Int.MaxValue.toLong).toInt

	/** Returns the active heap [[ByteBuffer]] with at least `minimumRemaining` bytes available, sealing the current chunk and allocating a new one if needed.
	 * Enforces [[maxEncodedBytes]] before returning the buffer and caps each chunk's capacity to the remaining byte budget.
	 * @param minimumRemaining the minimum number of contiguous bytes required by the caller.
	 * @return a heap [[ByteBuffer]] positioned for writing with at least `minimumRemaining` bytes remaining (never exceeding the remaining [[maxEncodedBytes]] budget).
	 * @throws Serializer.SerializationException if writing `minimumRemaining` bytes would exceed [[maxEncodedBytes]].*/
	protected override def getBuffer(minimumRemaining: Int): ByteBuffer = {
		val currentTotal = totalBytesWritten
		if currentTotal + minimumRemaining.toLong > maxEncodedBytes then {
			throw new Serializer.SerializationException(position, s"Encoded payload size (${currentTotal + minimumRemaining.toLong} bytes) exceeds maximum allowed limit ($maxEncodedBytes bytes)")
		}
		if activeBuffer.remaining() < minimumRemaining then {
			if activeBuffer.position() > 0 then {
				completedBytesCount += activeBuffer.position().toLong
				activeBuffer.flip()
				completedChunks.addOne(activeBuffer)
			}
			currentChunkCapacity = math.min(chunkCapacity.toLong, currentChunkCapacity.toLong * 2L).toInt
			val remainingBudget = maxEncodedBytes - completedBytesCount
			val nextCapacity = math.max(minimumRemaining.toLong, math.min(currentChunkCapacity.toLong, remainingBudget)).toInt
			activeBuffer = ByteBuffer.allocate(nextCapacity)
		}
		activeBuffer
	}

	override def putBytes(bytes: Array[Byte], offset: Int, length: Int): Unit = {
		if totalBytesWritten + length.toLong > maxEncodedBytes then {
			throw new Serializer.SerializationException(position, s"Encoded payload size (${totalBytesWritten + length.toLong} bytes) exceeds maximum allowed limit ($maxEncodedBytes bytes)")
		}
		super.putBytes(bytes, offset, length)
	}

	override def putBuffer(source: ByteBuffer): Unit = {
		if totalBytesWritten + source.remaining().toLong > maxEncodedBytes then {
			throw new Serializer.SerializationException(position, s"Encoded payload size (${totalBytesWritten + source.remaining().toLong} bytes) exceeds maximum allowed limit ($maxEncodedBytes bytes)")
		}
		super.putBuffer(source)
	}

	/** @inheritdoc */
	override def putByteSource(source: ByteSource): Unit = {
		val size = source.size
		if size < 0L then throw new Serializer.SerializationException(position, s"ByteSource size cannot be negative ($size)")
		putUnsignedLongVlq(size)
		if size > 0L then capturedByteSources.addOne(source)
	}

	/** @inheritdoc */
	override def putDeferredByteSources(sources: IArray[ByteSource]): Unit = {
		var index = 0
		while index < sources.length do {
			val source = sources(index)
			if source.size <= 0L then {
				throw new Serializer.SerializationException(position, s"Deferred ByteSource at index $index must have positive size, got ${source.size}")
			}
			index += 1
		}
		putUnsignedIntVlq(sources.length)
		index = 0
		while index < sources.length do {
			capturedByteSources.addOne(sources(index))
			index += 1
		}
	}

	/** Finalizes the active buffer and returns an immutable [[ChunkedHeapWriter.EncodedPayload]] containing the flipped [[ByteBuffer]] chunks, exact skeleton byte count, and captured non-empty [[ByteSource]] references.
	 * @param trimFinalChunk if `true` and the active buffer is under-filled, copies its written bytes into an exact-sized [[ByteBuffer]] to avoid retaining slack capacity.
	 * @return the resulting [[ChunkedHeapWriter.EncodedPayload]]. */
	def finish(trimFinalChunk: Boolean = false): ChunkedHeapWriter.EncodedPayload = {
		if activeBuffer.position() > 0 then {
			completedBytesCount += activeBuffer.position().toLong
			activeBuffer.flip()
			val finalChunk = if trimFinalChunk && activeBuffer.remaining() < activeBuffer.capacity() then {
				val trimmed = ByteBuffer.allocate(activeBuffer.remaining())
				trimmed.put(activeBuffer)
				trimmed.flip()
				trimmed
			} else activeBuffer
			completedChunks.addOne(finalChunk)
			activeBuffer = ByteBuffer.allocate(0)
		}
		val nestedSources = if capturedByteSources.isEmpty then IArray.empty[ByteSource] else IArray.unsafeFromArray(capturedByteSources.toArray)
		ChunkedHeapWriter.EncodedPayload(IArray.unsafeFromArray(completedChunks.toArray), completedBytesCount, nestedSources)
	}
}

object ChunkedHeapWriter {
	inline val DefaultChunkCapacity = 64 * 1024

	/** Immutable result produced by [[ChunkedHeapWriter.finish]].
	 * @param chunks the immutable sequence of flipped skeleton [[ByteBuffer]] chunks.
	 * @param byteLength the exact total number of skeleton bytes across all [[chunks]].
	 * @param nestedByteSources the non-empty [[ByteSource]] instances captured out-of-line during serialization. */
	final case class EncodedPayload(
		chunks: IArray[ByteBuffer],
		byteLength: Long,
		nestedByteSources: IArray[ByteSource] = IArray.empty
	) {
		require(byteLength >= 0L, s"EncodedPayload byteLength must be non-negative, got $byteLength")

		/** Copies all skeleton [[chunks]] inline into `writer` and, when [[nestedByteSources]] is non-empty, enqueues them onto `writer` via [[InlineStagedByteSourceWriter]].
		 * @param writer the target [[Serializer.Writer]] receiving the inline payload.
		 * @throws UnsupportedOperationException if [[nestedByteSources]] is non-empty and `writer` does not implement [[InlineStagedByteSourceWriter]]. */
		def writeInlineTo(writer: Serializer.Writer): Unit = {
			var index = 0
			while index < chunks.length do {
				writer.putBuffer(chunks(index).duplicate())
				index += 1
			}
			if nestedByteSources.nonEmpty then {
				writer match {
					case inlineWriter: InlineStagedByteSourceWriter =>
						inlineWriter.enqueueOutOfLineByteSources(nestedByteSources)
					case _ =>
						throw new UnsupportedOperationException(s"${writer.getClass.getName} does not implement InlineStagedByteSourceWriter")
				}
			}
		}
	}
}
