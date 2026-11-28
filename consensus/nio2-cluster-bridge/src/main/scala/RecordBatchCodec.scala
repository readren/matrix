package readren.consensus
package nio2

import protocol.*
import readren.common.{ByteSource, ChunkedBufferByteSource}
import readren.nexus.cluster.misc.VLQ
import readren.nexus.cluster.serialization.*

import java.nio.ByteBuffer
import scala.util.control.NonFatal

/** Immutable pre-encoded binary representation of a single [[Record]] produced in its own isolated reference-deduplication scope.
 * @param payload the pre-encoded [[ChunkedHeapWriter.EncodedPayload]] containing skeleton chunks, exact skeleton byte count, and captured out-of-line nested [[ByteSource]] handles.
 * @param governingVersion the [[ProtocolVersion]] used to encode this record. */
final class EncodedRecord(
	val payload: ChunkedHeapWriter.EncodedPayload,
	val governingVersion: ProtocolVersion
) {
	/** Exact total number of serialized skeleton bytes across [[payload.chunks]]. */
	val byteLength: Long = payload.byteLength

	/** Non-empty nested [[ByteSource]] instances captured out-of-line while encoding this record. */
	val nestedByteSources: IArray[ByteSource] = payload.nestedByteSources
}

/** Immutable pre-encoded binary representation of an `IArray[Record]` produced with per-record isolated reference-deduplication scopes.
 * @param payload the pre-encoded [[ChunkedHeapWriter.EncodedPayload]] containing skeleton chunks, exact skeleton byte count, and captured out-of-line nested [[ByteSource]] handles.
 * @param governingVersion the [[ProtocolVersion]] used to encode this batch. */
final class EncodedRecordBatch(
	val payload: ChunkedHeapWriter.EncodedPayload,
	val governingVersion: ProtocolVersion
) {
	/** Exact total number of serialized skeleton bytes across [[payload.chunks]]. */
	val byteLength: Long = payload.byteLength

	/** Non-empty nested [[ByteSource]] instances captured out-of-line during batch encoding. */
	val nestedByteSources: IArray[ByteSource] = payload.nestedByteSources

	/** Projects this pre-encoded batch's skeleton bytes as a repeatable, multi-session [[ByteSource]] for out-of-line trailing stream transmission. */
	def toByteSource: ByteSource = new ChunkedBufferByteSource(payload.chunks, payload.byteLength)

	/** Copies the pre-encoded skeleton bytes of this batch inline into `writer` and enqueues any nested [[ByteSource]]s onto `writer`'s trailing stream.
	 * @param writer the target [[Serializer.Writer]] receiving the inline batch bytes. */
	def writeInlineTo(writer: Serializer.Writer): Unit = payload.writeInlineTo(writer)
}

/** Wire-level representation of the record batch carried by [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]]. \
 * Separates the resulting wire placement and reference-deduplication scope ([[RecordBatch.Records]], [[RecordBatch.EncodedInline]], and [[RecordBatch.EncodedOutOfLine]]) from the unstaged-vs-staged encoding and execution-context strategy ([[RecordBatchEncodingStrategy]]).*/
sealed trait RecordBatch

object RecordBatch {
	/** Wire discriminator (`0`) for an unstaged inline record array serialized inside the enclosing message's reference-deduplication scope.
	 * Named `<DeduplicationScope><Placement><Container>`: `ENCLOSING` indicates that references share the enclosing message's deduplication table rather than resetting per record, and `ARRAY` indicates an unframed element-count-prefixed `IArray[Record]` written directly into the enclosing control-package stream (as opposed to a byte-length-delimited `SLICE` read through [[NestedScopeReader]]).*/
	inline val ENCLOSING_INLINE_ARRAY_DISCRIMINATOR = 0

	/** Wire discriminator (`1`) for a pre-encoded inline byte slice with isolated per-record reference-deduplication scopes.
	 * Named `<DeduplicationScope><Placement><Container>`: `ISOLATED` indicates that reference deduplication is isolated from the enclosing message and reset at every record boundary, and `SLICE` indicates a `VLQ32(byteLength)`-delimited inline byte slice within the control package decoded through [[NestedScopeReader]] (with nested [[ByteSource]] payloads enqueued out-of-line), in contrast to the unframed `ARRAY` format of [[ENCLOSING_INLINE_ARRAY_DISCRIMINATOR]].*/
	inline val ISOLATED_INLINE_SLICE_DISCRIMINATOR = 1

	/** Wire discriminator (`2`) for a pre-encoded out-of-line trailing stream with isolated per-record reference-deduplication scopes.
	 * Named `<DeduplicationScope><Placement><Container>`: `ISOLATED` indicates per-record reference deduplication isolated from the enclosing message and adjacent records, and `STREAM` indicates that the pre-encoded skeleton travels as an out-of-line trailing [[ByteSource]] followed by a deferred nested [[ByteSource]] bundle decoded off-sequencer through [[ReadableChannelReader]].*/
	inline val ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR = 2

	/** Decoded [[IArray]] of [[Record]] representation ([[ENCLOSING_INLINE_ARRAY_DISCRIMINATOR]] on outbound, and the decoded result of both [[ENCLOSING_INLINE_ARRAY_DISCRIMINATOR]] and [[ISOLATED_INLINE_SLICE_DISCRIMINATOR]] on inbound).
	 * On outbound serialization, records are written directly into the enclosing control package within the enclosing message's deduplication scope (used by [[RecordBatchEncodingStrategy.Unstaged]] and all empty batches).
	 * On inbound deserialization, both [[ENCLOSING_INLINE_ARRAY_DISCRIMINATOR]] and [[ISOLATED_INLINE_SLICE_DISCRIMINATOR]] ([[EncodedInline]], decoded eagerly on the NIO reception thread via [[NestedScopeReader]]) materialize as [[Records]].*/
	final case class Records(records: IArray[Record]) extends RecordBatch

	/** Outbound-only pre-encoded batch placed inline inside the enclosing control package with an isolated per-record deduplication scope ([[ISOLATED_INLINE_SLICE_DISCRIMINATOR]]).
	 * Produced by [[RecordBatchCodec.place]] when a batch pre-encoded under [[RecordBatchEncodingStrategy.StagedOnSequencer]] or [[RecordBatchEncodingStrategy.StagedOnCodecExecutor]] fits within the connection's negotiated inline control-package ceiling.
	 * On inbound deserialization, [[ISOLATED_INLINE_SLICE_DISCRIMINATOR]] is decoded eagerly via [[NestedScopeReader]] into [[Records]] rather than instantiating this case.*/
	final case class EncodedInline(encoded: EncodedRecordBatch) extends RecordBatch {
		// ISOLATED_INLINE_SLICE_DISCRIMINATOR prefixes the slice length so NestedScopeReader can isolate the batch from subsequent message fields.
		// A 32-bit unsigned VLQ is used for small-batch compactness and because inline control packages cannot exceed Int.MaxValue
		// (control-package rings, remainingContentBytes, NestedScopeReader.byteLength, and positive VLQ.decodeUnsignedInt results are all 32-bit Int).
		require(encoded.byteLength <= Int.MaxValue.toLong, s"EncodedInline RecordBatch length (${encoded.byteLength}) exceeds Int.MaxValue wire-length/control-ring limit")
	}

	/** Pre-encoded batch transmitted out-of-line as a trailing [[ByteSource]] skeleton stream plus deferred nested [[ByteSource]] handles with an isolated per-record deduplication scope ([[ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR]]).
	 * On outbound, produced by [[RecordBatchCodec.place]] when the pre-encoded skeleton byte length exceeds the negotiated inline threshold, and serialized as a declared byte length plus `O(1)` deferred bundle header via [[ByteSourceWriter]].
	 * On inbound, instantiated by [[ClusterWireProtocol.recordBatchDeserializer]] from [[ByteSourceReader]] so [[Nio2ClusterBridgeCdm.Nio2ClusterBridge]] can decode the sealed skeleton stream off the sequencer thread via [[RecordBatchCodec.decodeOutOfLine]]. */
	final case class EncodedOutOfLine(source: ByteSource, nestedByteSources: IArray[ByteSource] = IArray.empty) extends RecordBatch {
		// Trailing-stream framing skips 0-byte sources without emitting stream chunks, and even an empty IArray[Record] encodes to at least 1 byte;
		// thus a non-positive ByteSource size cannot represent a valid serialized batch.
		// Elements of nestedByteSources may still be unpopulated (null) during deserialization because Receiver populates DynamicBundle slots during trailing-stream reception before message delivery; element sizes are validated in decodeOutOfLine instead.
		require(source.size > 0L, s"EncodedOutOfLine RecordBatch source must be non-empty, got size=${source.size}")
	}
}

/** Helper methods for per-record pre-encoding, zero-copy batch assembly, placement, and per-record scoped decoding of [[RecordBatch]] instances. */
object RecordBatchCodec {
	/** Small initial chunk capacity for per-record [[ChunkedHeapWriter]] instances so cached records retain minimal heap overhead. */
	inline val DefaultRecordChunkInitialCapacity = 512

	/** Encodes a single `record` into an [[EncodedRecord]] using a fresh [[ChunkedHeapWriter]] with isolated deduplication and final-chunk tail trimming.
	 * @param record the consensus record to serialize.
	 * @param governingVersion the [[ProtocolVersion]] governing serialization.
	 * @param allocationLimits the allocation bounds enforced on encoded byte size.
	 * @param recordSerializer the serializer for a single [[Record]].
	 * @return the resulting immutable [[EncodedRecord]].
	 * @throws Serializer.SerializationException if the encoded byte count exceeds `allocationLimits.maxByteSourceBytes`. */
	def encodeRecord(
		record: Record,
		governingVersion: ProtocolVersion,
		allocationLimits: AllocationLimits
	)(using recordSerializer: Serializer[Record]): EncodedRecord = {
		val writer = new ChunkedHeapWriter(
			governingVersion = governingVersion,
			maxEncodedBytes = allocationLimits.maxByteSourceBytes,
			initialChunkCapacity = DefaultRecordChunkInitialCapacity
		)
		recordSerializer.serialize(record, writer)
		val payload = writer.finish(trimFinalChunk = true)
		new EncodedRecord(payload, governingVersion)
	}

	/** Zero-copy assembles an ordered sequence of per-record [[EncodedRecord]]s into an [[EncodedRecordBatch]] prefixed by `VLQ32(records.length)`.
	 * Concatenates underlying [[ByteBuffer]] chunks and nested [[ByteSource]] references without copying payload bytes.
	 * @param records the pre-encoded records in log index order.
	 * @param governingVersion the [[ProtocolVersion]] matching every element of `records`.
	 * @param allocationLimits the allocation bounds enforced on record count and aggregate skeleton bytes.
	 * @return the assembled immutable [[EncodedRecordBatch]].
	 * @throws Serializer.SerializationException if `records.length` exceeds `allocationLimits.maxCollectionElements`, a record has a mismatched version, or total skeleton bytes exceed `allocationLimits.maxByteSourceBytes`. */
	def assemble(
		records: IArray[EncodedRecord],
		governingVersion: ProtocolVersion,
		allocationLimits: AllocationLimits
	): EncodedRecordBatch = {
		if records.length > allocationLimits.maxCollectionElements then {
			throw new Serializer.SerializationException(0, s"Record batch length (${records.length}) exceeds maximum collection elements limit (${allocationLimits.maxCollectionElements})")
		}
		val prefixArray = new Array[Byte](VLQ.INT_MAX_LENGTH)
		var prefixLen = 0
		val vlqWriter: VLQ.ByteWriter = (b: Byte) => {
			prefixArray(prefixLen) = b
			prefixLen += 1
		}
		VLQ.encodeUnsignedInt(records.length, vlqWriter)
		if prefixLen.toLong > allocationLimits.maxByteSourceBytes then {
			throw new Serializer.SerializationException(0, s"Assembled record batch prefix ($prefixLen bytes) exceeds maximum allowed limit (${allocationLimits.maxByteSourceBytes} bytes)")
		}
		val prefixBuffer = ByteBuffer.wrap(prefixArray, 0, prefixLen).slice()

		var totalSkeletonBytes = prefixLen.toLong
		var totalChunks = 1
		var totalNested = 0
		var idx = 0
		while idx < records.length do {
			val rec = records(idx)
			if rec.governingVersion != governingVersion then {
				throw new Serializer.SerializationException(0, s"EncodedRecord version ${rec.governingVersion} does not match target version $governingVersion")
			}
			val recBytes = rec.byteLength
			if recBytes > allocationLimits.maxByteSourceBytes - totalSkeletonBytes then {
				throw new Serializer.SerializationException(0, s"Assembled record batch skeleton size ($totalSkeletonBytes + $recBytes bytes) exceeds maximum allowed limit (${allocationLimits.maxByteSourceBytes} bytes)")
			}
			totalSkeletonBytes += recBytes
			totalChunks += rec.payload.chunks.length
			totalNested += rec.nestedByteSources.length
			idx += 1
		}

		val allChunks = new Array[ByteBuffer](totalChunks)
		allChunks(0) = prefixBuffer
		var chunkCursor = 1
		val nestedArr = if totalNested == 0 then null else new Array[ByteSource](totalNested)
		var nestedCursor = 0

		idx = 0
		while idx < records.length do {
			val rec = records(idx)
			val recChunks = rec.payload.chunks
			var ci = 0
			while ci < recChunks.length do {
				allChunks(chunkCursor) = recChunks(ci)
				chunkCursor += 1
				ci += 1
			}
			if nestedArr ne null then {
				val recNested = rec.nestedByteSources
				var ni = 0
				while ni < recNested.length do {
					nestedArr(nestedCursor) = recNested(ni)
					nestedCursor += 1
					ni += 1
				}
			}
			idx += 1
		}

		val assembledNested = if nestedArr eq null then IArray.empty[ByteSource] else IArray.unsafeFromArray(nestedArr)
		val payload = ChunkedHeapWriter.EncodedPayload(IArray.unsafeFromArray(allChunks), totalSkeletonBytes, assembledNested)
		new EncodedRecordBatch(payload, governingVersion)
	}

	/** Encodes `records` into an [[EncodedRecordBatch]] by encoding each record in an isolated deduplication scope and assembling them zero-copy.
	 * @param records the record array to serialize.
	 * @param governingVersion the [[ProtocolVersion]] governing serialization.
	 * @param allocationLimits the allocation bounds enforced on collection length and maximum encoded byte size.
	 * @param recordSerializer the serializer for a single [[Record]].
	 * @return the resulting immutable [[EncodedRecordBatch]].
	 * @throws Serializer.SerializationException if `records.length` exceeds `allocationLimits.maxCollectionElements` or the encoded byte count exceeds `allocationLimits.maxByteSourceBytes`. */
	def encode(
		records: IArray[Record],
		governingVersion: ProtocolVersion,
		allocationLimits: AllocationLimits
	)(using recordSerializer: Serializer[Record]): EncodedRecordBatch = {
		if records.length > allocationLimits.maxCollectionElements then {
			throw new Serializer.SerializationException(0, s"Record batch length (${records.length}) exceeds maximum collection elements limit (${allocationLimits.maxCollectionElements})")
		}
		val encodedRecords = new Array[EncodedRecord](records.length)
		var index = 0
		while index < records.length do {
			encodedRecords(index) = encodeRecord(records(index), governingVersion, allocationLimits)
			index += 1
		}
		assemble(IArray.unsafeFromArray(encodedRecords), governingVersion, allocationLimits)
	}

	/** Selects inline ([[RecordBatch.EncodedInline]], [[RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR]]) or out-of-line ([[RecordBatch.EncodedOutOfLine]], [[RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR]]) placement for `encoded` based on `maxInlineBytes`.
	 * @param encoded the pre-encoded batch to place.
	 * @param maxInlineBytes the maximum byte size permitted for inline placement on the target connection.
	 * @return [[RecordBatch.EncodedInline]] if `encoded.byteLength <= maxInlineBytes`, or [[RecordBatch.EncodedOutOfLine]] otherwise.*/
	def place(encoded: EncodedRecordBatch, maxInlineBytes: Int): RecordBatch = {
		if encoded.byteLength <= maxInlineBytes.toLong then RecordBatch.EncodedInline(encoded)
		else RecordBatch.EncodedOutOfLine(encoded.toByteSource, encoded.nestedByteSources)
	}

	/** Deserializes a `VLQ32`-length-prefixed sequence of [[Record]] instances where each record starts a fresh reference-deduplication scope on `reader`.
	 * @param reader the source [[Deserializer.Reader]] supplying staged skeleton bytes.
	 * @param recordDeserializer the deserializer for a single [[Record]].
	 * @return the decoded `IArray[Record]`. */
	def decodePerRecordScoped(reader: Deserializer.Reader)(using recordDeserializer: Deserializer[Record]): IArray[Record] = {
		val length = reader.validateArrayLength(reader.readUnsignedIntVlq(), 1, "RecordBatch")
		val array = new Array[Record](length)
		var index = 0
		while index < length do {
			reader.resetDeduplication()
			array(index) = recordDeserializer.deserialize(reader)
			index += 1
		}
		IArray.unsafeFromArray(array)
	}

	/** Decodes an out-of-line batch [[ByteSource]] skeleton into an `IArray[Record]` using a [[ReadableChannelReader]] with per-record deduplication resets, pre-staged `nestedByteSources`, and `allocationLimits`.
	 * Does not close `source` or elements of `nestedByteSources`; the caller is responsible for closing `source` in a `finally` block.
	 * @param source the sealed [[ByteSource]] containing the serialized `IArray[Record]` skeleton bytes.
	 * @param nestedByteSources the pre-staged non-empty nested [[ByteSource]] handles captured during trailing-stream reception.
	 * @param governingVersion the [[ProtocolVersion]] governing deserialization.
	 * @param allocationLimits the security bounds enforced during deserialization.
	 * @param recordDeserializer the deserializer for a single [[Record]].
	 * @return the decoded `IArray[Record]`. */
	def decodeOutOfLine(
		source: ByteSource,
		nestedByteSources: IArray[ByteSource],
		governingVersion: ProtocolVersion,
		allocationLimits: AllocationLimits
	)(using recordDeserializer: Deserializer[Record]): IArray[Record] = {
		val declaredSize = source.size
		if declaredSize <= 0L then {
			throw new Deserializer.NegativeLengthException(0, declaredSize, "RecordBatch.EncodedOutOfLine")
		}
		if declaredSize > allocationLimits.maxByteSourceBytes then {
			throw new Deserializer.AllocationThresholdExceededException(0, declaredSize, allocationLimits.maxByteSourceBytes, "RecordBatch.EncodedOutOfLine")
		}
		for i <- 0 until nestedByteSources.length do {
			val nested = nestedByteSources(i)
			if nested == null || nested.size <= 0L then {
				val nestedSize = if nested == null then -1L else nested.size
				throw new Deserializer.NegativeLengthException(0, nestedSize, s"RecordBatch.EncodedOutOfLine.nestedByteSources($i)")
			}
		}
		val channel = source.openChannel()
		try {
			val reader = new ReadableChannelReader(
				channel = channel,
				byteLength = declaredSize,
				governingVersion = governingVersion,
				allocationLimits = allocationLimits,
				nestedByteSources = nestedByteSources
			)
			val records = decodePerRecordScoped(reader)
			reader.requireFullyConsumed()
			records
		} finally {
			try channel.close() catch { case NonFatal(_) => () }
		}
	}
}
