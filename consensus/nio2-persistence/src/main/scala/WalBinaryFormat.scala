package readren.consensus.persistence.nio2

import readren.common.{BufferByteSource, ByteSource, Maybe}
import readren.consensus.protocol.*
import readren.serialization.*

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.zip.CRC32C
import scala.collection.mutable.ArrayBuffer

/** Codec-agnostic metadata descriptor for a durable snapshot file referenced by WAL frames (`STREAM_DELTA` and `RELOCATED_ANCHOR`).\
 * Stores `encodedElectorateChange` as raw bytes so [[engine.WalRecoveryScanner]] and [[engine.WalEngine]] operate without domain codec dependencies.
 * @param lastIncludedRecordIndex highest log index absorbed by the snapshot.
 * @param lastIncludedRecordTerm [[Term]] of the record at [[lastIncludedRecordIndex]].
 * @param latestElectorateChangeIndex log index of the electorate change active at [[lastIncludedRecordIndex]].
 * @param encodedElectorateChange raw length-prefixed binary encoding of `latestElectorateChange` (encoded under [[codecVersion]]).
 * @param codecVersion [[ProtocolVersion]] governing [[encodedElectorateChange]].
 * @param snapshotSequence unique monotonic generation identifying the `.snap` filename for this stream.
 * @param snapshotPayloadLength exact byte length of the state machine snapshot payload inside the `.snap` file.
 * @param snapshotPayloadCrc32c masked `CRC32C` over the `.snap` header concatenated with its raw payload bytes. */
private[nio2] final case class RawSnapshotDescriptor(
	lastIncludedRecordIndex: RecordIndex,
	lastIncludedRecordTerm: Term,
	latestElectorateChangeIndex: RecordIndex,
	encodedElectorateChange: Array[Byte],
	codecVersion: ProtocolVersion,
	snapshotSequence: Long,
	snapshotPayloadLength: Long,
	snapshotPayloadCrc32c: Int
)

/** Constants, masked `CRC32C` utilities, `readren.serialization` WAL writer/reader adapters, and structural record/snapshot codecs for the Milestone B WAL and snapshot binary formats. */
private[nio2] object WalBinaryFormat {

	//// Segment & Frame Constants ////

	/** 4-byte ASCII magic (`"MXWL"`) starting every WAL segment header. */
	inline val SegmentMagic = 0x4D58574C

	/** Current WAL segment format version (`1`). */
	final val SegmentFormatVersion: Short = 1

	/** Segment header flag bit `0` indicating the segment was pre-allocated to `targetSegmentSize`. */
	final val SegmentFlagPreallocated: Short = 1

	/** Fixed byte size of every WAL segment header at file offset `0`. */
	inline val SegmentHeaderSize = 32

	/** Non-zero 1-byte magic (`0xA5`) introducing every valid WAL frame (`0x00` identifies unwritten pre-allocated tail space). */
	final val FrameMagic: Byte = 0xA5.toByte

	/** Fixed byte size of every WAL frame header (`1B magic + 1B type + 2B codecVersion + 4B bodyLength + 8B streamId + 8B walSeq + 4B headerCrc`). */
	inline val FrameHeaderSize = 28

	/** Byte length of the WAL frame header prefix covered by `headerCrc32c` (`[0, 24)`). */
	inline val FrameHeaderCrcPrefixSize = 24

	/** Fixed byte size of the trailing `bodyCrc32c` checksum at the end of every WAL frame. */
	inline val FrameTrailerSize = 4

	/** Frame type `1`: atomic per-stream mutation delta produced by a single `Storage.save(workspace)`. */
	final val FrameTypeStreamDelta: Byte = 1

	/** Frame type `2`: relocated per-stream durable metadata anchor (`currentTerm`, `votedFor`, `snapshotDescriptor`) fenced by `originWalSequence`. */
	final val FrameTypeRelocatedAnchor: Byte = 2

	/** Frame type `3`: relocated single uncompacted raw record fenced by `originWalSequence`. */
	final val FrameTypeRelocatedRecord: Byte = 3

	/** Frame type `4`: explicit segment rollover marker pointing to `nextSegmentId`. */
	final val FrameTypeSegmentSealed: Byte = 4

	/** Frame type `5`: permanent stream decommissioning tombstone emitted by [[engine.WalEngine.purgeStream]]. */
	final val FrameTypeStreamPurged: Byte = 5

	//// STREAM_DELTA Mutation Mask Bits ////

	final val MaskTermAndVote: Byte = 1
	final val MaskLogReset: Byte = 2
	final val MaskTruncatePrefix: Byte = 4
	final val MaskTruncateSuffix: Byte = 8
	final val MaskAppendRecords: Byte = 16

	//// Structural Record Kind Tags ////

	final val RecordKindCommand: Byte = 1
	final val RecordKindLeaderTransition: Byte = 2
	final val RecordKindJointElectorateChange: Byte = 3
	final val RecordKindSoleElectorateChange: Byte = 4

	//// Snapshot File Constants ////

	/** 4-byte ASCII magic (`"MXSN"`) starting every `.snap` file header. */
	inline val SnapshotMagic = 0x4D58534E

	/** Current `.snap` file format version (`1`). */
	final val SnapshotFormatVersion: Short = 1

	/** Fixed byte size of every `.snap` file header (`4B magic + 2B ver + 2B flags + 8B streamId + 8B lastIdx + 4B lastTerm + 8B snapSeq + 8B payloadLen + 4B headerCrc`). */
	inline val SnapshotHeaderSize = 48

	/** Byte length of the `.snap` header prefix covered by `headerCrc32c` (`[0, 44)`). */
	inline val SnapshotHeaderCrcPrefixSize = 44

	/** Fixed byte size of the trailing `payloadCrc32c` checksum at the end of every `.snap` file. */
	inline val SnapshotTrailerSize = 4

	//// Masked CRC32C (LevelDB / RocksDB Convention) ////

	/** Masks a raw 32-bit `CRC32C` digest so all-zero regions never pass verification (`maskCrc32c(0) != 0`). */
	inline def maskCrc32c(crc: Int): Int = ((crc >>> 15) | (crc << 17)) + 0xa282ead8

	/** Computes a masked `CRC32C` over `bytes[offset, offset + length)` using `crc32c` (resetting it first). */
	def computeMaskedCrc32c(crc32c: CRC32C, bytes: Array[Byte], offset: Int, length: Int): Int = {
		crc32c.reset()
		crc32c.update(bytes, offset, length)
		maskCrc32c(crc32c.getValue.toInt)
	}

	/** Computes a masked `CRC32C` over the remaining bytes of `buf` without mutating `buf`'s position or limit. */
	def computeMaskedCrc32c(crc32c: CRC32C, buf: ByteBuffer, offset: Int, length: Int): Int = {
		val dup = buf.duplicate()
		dup.limit(offset + length).position(offset)
		crc32c.reset()
		crc32c.update(dup)
		maskCrc32c(crc32c.getValue.toInt)
	}

	//// Segment Header Encoding / Decoding ////

	/** Writes the 32-byte WAL segment header into `dst` (positioned at offset 0 of `dst`) and flips `dst` for writing. */
	def encodeSegmentHeader(dst: ByteBuffer, segmentId: Long, walInstanceId: Long, preallocated: Boolean, crc32c: CRC32C): Unit = {
		dst.clear()
		dst.putInt(SegmentMagic)
		dst.putShort(SegmentFormatVersion)
		dst.putShort(if preallocated then SegmentFlagPreallocated else 0.toShort)
		dst.putLong(segmentId)
		dst.putLong(walInstanceId)
		dst.putInt(0)
		val crc = computeMaskedCrc32c(crc32c, dst, 0, SegmentHeaderSize - 4)
		dst.putInt(crc)
		dst.flip()
	}

	/** Decoded representation of a validated 32-byte WAL segment header. */
	final case class SegmentHeader(
		formatVersion: Short,
		flags: Short,
		segmentId: Long,
		walInstanceId: Long
	) {
		inline def isPreallocated: Boolean = (flags & SegmentFlagPreallocated) != 0
	}

	/** Validates and decodes a 32-byte WAL segment header from `src[0..32)`.
	 * @throws WalCorruptionException if magic, format version, or `headerCrc32c` is invalid. */
	def decodeSegmentHeader(src: ByteBuffer, crc32c: CRC32C): SegmentHeader = {
		if src.remaining() < SegmentHeaderSize then {
			throw new WalCorruptionException(s"Truncated WAL segment header: expected $SegmentHeaderSize bytes, got ${src.remaining()}")
		}
		val startPos = src.position()
		val magic = src.getInt(startPos)
		if magic != SegmentMagic then {
			throw new WalCorruptionException(f"Invalid WAL segment magic: 0x$magic%08x (expected 0x$SegmentMagic%08x)")
		}
		val formatVersion = src.getShort(startPos + 4)
		if formatVersion != SegmentFormatVersion then {
			throw new WalCorruptionException(s"Unsupported WAL segment format version: $formatVersion (expected $SegmentFormatVersion)")
		}
		val flags = src.getShort(startPos + 6)
		val segmentId = src.getLong(startPos + 8)
		val walInstanceId = src.getLong(startPos + 16)
		val storedCrc = src.getInt(startPos + 28)
		val expectedCrc = computeMaskedCrc32c(crc32c, src, startPos, SegmentHeaderSize - 4)
		if storedCrc != expectedCrc then {
			throw new WalCorruptionException(f"WAL segment header CRC mismatch for segment $segmentId: stored 0x$storedCrc%08x != computed 0x$expectedCrc%08x")
		}
		SegmentHeader(formatVersion, flags, segmentId, walInstanceId)
	}

	/** Returns `true` iff every byte in `buf[offset, offset + length)` equals `0`. */
	def isAllZeros(buf: ByteBuffer, offset: Int, length: Int): Boolean = {
		var i = 0
		var allZero = true
		while i < length && allZero do {
			if buf.get(offset + i) != 0 then allZero = false
			i += 1
		}
		allZero
	}

	//// Frame Header Helpers ////

	/** Encodes the 28-byte WAL frame header at `dst[offset, offset + 28)` and returns the header CRC over `[offset, offset + 24)`. */
	def putFrameHeader(
		dst: ByteBuffer,
		offset: Int,
		frameType: Byte,
		codecVersion: ProtocolVersion,
		bodyLength: Int,
		streamId: WalStreamId,
		walSequence: Long,
		crc32c: CRC32C
	): Int = {
		dst.put(offset, FrameMagic)
		dst.put(offset + 1, frameType)
		dst.putShort(offset + 2, codecVersion.identifier.toShort)
		dst.putInt(offset + 4, bodyLength)
		dst.putLong(offset + 8, streamId.toLong)
		dst.putLong(offset + 16, walSequence)
		val headerCrc = computeMaskedCrc32c(crc32c, dst, offset, FrameHeaderCrcPrefixSize)
		dst.putInt(offset + 24, headerCrc)
		headerCrc
	}

	/** Decoded 28-byte WAL frame header. */
	final case class FrameHeader(
		frameType: Byte,
		codecVersion: ProtocolVersion,
		bodyLength: Int,
		streamId: WalStreamId,
		walSequence: Long
	)

	/** Outcome of attempting to decode a 28-byte WAL frame header from a buffer. */
	enum FrameHeaderDecodeResult {
		/** Reached clean unwritten pre-allocated zero region (`frameMagic == 0x00` and all 28 header bytes are zero). */
		case CleanZeroTail
		/** Validated frame header whose `headerCrc32c` matched and whose `bodyLength` lies within `maxFrameBodyBytes`. */
		case Valid(header: FrameHeader)
		/** Corrupt or torn header (bad magic, CRC mismatch, negative/excessive `bodyLength`, or unknown `frameType`). */
		case Invalid(reason: String)
	}

	/** Decodes and validates a 28-byte WAL frame header at `src[offset, offset + 28)`. */
	def decodeFrameHeader(src: ByteBuffer, offset: Int, maxFrameBodyBytes: Int, crc32c: CRC32C): FrameHeaderDecodeResult = {
		val magic = src.get(offset)
		if magic == 0 then {
			if isAllZeros(src, offset, FrameHeaderSize) then FrameHeaderDecodeResult.CleanZeroTail
			else FrameHeaderDecodeResult.Invalid("Non-zero bytes found after 0x00 frame magic in header")
		} else if magic != FrameMagic then {
			FrameHeaderDecodeResult.Invalid(f"Invalid WAL frame magic: 0x${magic & 0xff}%02x (expected 0x${FrameMagic & 0xff}%02x)")
		} else {
			val storedCrc = src.getInt(offset + 24)
			val computedCrc = computeMaskedCrc32c(crc32c, src, offset, FrameHeaderCrcPrefixSize)
			if storedCrc != computedCrc then {
				FrameHeaderDecodeResult.Invalid(f"WAL frame header CRC mismatch: stored 0x$storedCrc%08x != computed 0x$computedCrc%08x")
			} else {
				val frameType = src.get(offset + 1)
				val codecVersion = ProtocolVersion(src.getShort(offset + 2).toInt & 0xffff)
				val bodyLength = src.getInt(offset + 4)
				val streamId = WalStreamId(src.getLong(offset + 8))
				val walSeq = src.getLong(offset + 16)
				if bodyLength < 0 || bodyLength > maxFrameBodyBytes then {
					FrameHeaderDecodeResult.Invalid(s"WAL frame bodyLength $bodyLength out of bounds [0, $maxFrameBodyBytes]")
				} else if frameType < FrameTypeStreamDelta || frameType > FrameTypeStreamPurged then {
					FrameHeaderDecodeResult.Invalid(s"Unknown WAL frame type: $frameType")
				} else {
					FrameHeaderDecodeResult.Valid(FrameHeader(frameType, codecVersion, bodyLength, streamId, walSeq))
				}
			}
		}
	}

	//// Reusable Growable WAL Binary Writer & Reader (readren.serialization Integration) ////

	/** Reusable growable heap [[Serializer.Writer]] implementing [[ByteSourceWriter]] for encoding domain values (`ParticipantId`, `ClientCommand`) into WAL skeletons while capturing out-of-line [[ByteSource]] handles in FIFO order.\
	 * Confined to a single thread (either a WAL writer thread or a single serialization call). */
	final class WalBinaryWriter(
		private var _governingVersion: ProtocolVersion,
		initialCapacity: Int = 4096
	) extends Serializer.Writer with ByteSourceWriter {
		private var backing: Array[Byte] = new Array[Byte](math.max(64, initialCapacity))
		private var buffer: ByteBuffer = ByteBuffer.wrap(backing)
		private val capturedSources: ArrayBuffer[ByteSource] = new ArrayBuffer[ByteSource](4)

		override def governingVersion: ProtocolVersion = _governingVersion

		/** Resets buffer position, captured [[ByteSource]] list, reference deduplication table, and governing version for reuse. */
		def reset(version: ProtocolVersion): Unit = {
			_governingVersion = version
			buffer.clear()
			capturedSources.clear()
			resetDeduplication()
		}

		/** Current byte count written into the backing buffer. */
		override def position: Int = buffer.position()

		/** Underlying byte array containing valid written bytes in `[0, position)`. */
		def rawArray: Array[Byte] = backing

		/** Allocates an exact-sized copy of the written bytes `[0, position)`. */
		def toByteArrayCopy: Array[Byte] = {
			val len = buffer.position()
			if len == 0 then Array.emptyByteArray
			else java.util.Arrays.copyOf(backing, len)
		}

		/** Number of non-empty out-of-line [[ByteSource]] instances captured since the last [[reset]]. */
		def capturedByteSourceCount: Int = capturedSources.length

		/** Returns the `index`-th captured non-empty [[ByteSource]]. */
		def capturedByteSourceAt(index: Int): ByteSource = capturedSources(index)

		/** Snapshots all captured non-empty [[ByteSource]] instances into an immutable array. */
		def snapshotCapturedByteSources: IArray[ByteSource] =
			if capturedSources.isEmpty then IArray.empty[ByteSource]
			else IArray.from(capturedSources)

		/** Ensures at least `minimumRemaining` writable bytes remain in [[buffer]], growing [[backing]] geometrically when needed. */
		override protected def getBuffer(minimumRemaining: Int): ByteBuffer = {
			if buffer.remaining() < minimumRemaining then {
				val pos = buffer.position()
				val required = pos.toLong + minimumRemaining.toLong
				if required > Int.MaxValue then {
					throw new Serializer.SerializationException(pos, s"WAL serialized payload exceeded Int.MaxValue ($required bytes)")
				}
				var newCap = backing.length.toLong
				while newCap < required do {
					newCap = math.min(Int.MaxValue.toLong, newCap << 1)
				}
				val next = java.util.Arrays.copyOf(backing, newCap.toInt)
				backing = next
				buffer = ByteBuffer.wrap(next)
				buffer.position(pos)
			}
			buffer
		}

		/** Appends a raw length-unprefixed byte slice directly (for structural fields outside `Serializer.Writer.write` escaping). */
		def putRawBytes(src: Array[Byte], offset: Int, length: Int): Unit = {
			if length > 0 then {
				getBuffer(length).put(src, offset, length)
			}
		}

		/** Appends a big-endian 32-bit integer directly without back-reference escaping (for structural WAL fields). */
		def putRawInt(value: Int): Unit = getBuffer(4).putInt(value)

		/** Appends a big-endian 64-bit integer directly without back-reference escaping (for structural WAL fields). */
		def putRawLong(value: Long): Unit = getBuffer(8).putLong(value)

		/** Appends a single raw byte directly without back-reference escaping (for structural WAL fields). */
		def putRawByte(value: Byte): Unit = getBuffer(1).put(value)

		/** Patches a big-endian 32-bit integer previously reserved at `byteOffset`. */
		def patchRawInt(byteOffset: Int, value: Int): Unit = buffer.putInt(byteOffset, value)

		override def putByteSource(source: ByteSource): Unit = {
			val sz = source.size
			if sz < 0L then {
				throw new Serializer.SerializationException(position, s"ByteSource reported negative size: $sz")
			}
			// Route through Writer.putUnsignedLongVlq so leading 0x40 back-reference escaping is preserved.
			putUnsignedLongVlq(sz)
			if sz > 0L then capturedSources.addOne(source)
		}

		override def putDeferredByteSources(sources: IArray[ByteSource]): Unit = {
			var i = 0
			while i < sources.length do {
				val sz = sources(i).size
				if sz <= 0L then {
					throw new Serializer.SerializationException(position, s"Deferred ByteSource at index $i has non-positive size: $sz")
				}
				i += 1
			}
			putUnsignedIntVlq(sources.length)
			i = 0
			while i < sources.length do {
				capturedSources.addOne(sources(i))
				i += 1
			}
		}
	}

	/** Bounded [[Deserializer.Reader]] implementing [[ByteSourceReader]] over an in-memory byte slice paired with pre-materialized [[ByteSource]] handles (e.g., [[WalSliceByteSource]]s). */
	final class WalBinaryReader(
		bytes: Array[Byte],
		startOffset: Int,
		length: Int,
		override val governingVersion: ProtocolVersion,
		embeddedByteSources: IArray[ByteSource] = IArray.empty[ByteSource],
		allocationLimits: AllocationLimits = AllocationLimits.Default
	) extends Deserializer.Reader(allocationLimits = allocationLimits) with ByteSourceReader {
		private val endOffset: Int = startOffset + length
		private var cursor: Int = startOffset
		private var nextByteSourceIndex: Int = 0

		override def position: Int = cursor - startOffset

		override def remainingContentBytes: Int = endOffset - cursor

		override def peekByte: Byte = {
			if cursor >= endOffset then throw new Deserializer.DeserializationException(position, "Unexpected end of WAL binary slice")
			bytes(cursor)
		}

		override def readByte(): Byte = {
			if cursor >= endOffset then throw new Deserializer.DeserializationException(position, "Unexpected end of WAL binary slice")
			val b = bytes(cursor)
			cursor += 1
			b
		}

		override def readShort(): Short = {
			if endOffset - cursor < 2 then throw new Deserializer.DeserializationException(position, "Unexpected end of WAL binary slice reading Short")
			val v = ((bytes(cursor) & 0xff) << 8) | (bytes(cursor + 1) & 0xff)
			cursor += 2
			v.toShort
		}

		override def readInt(): Int = {
			if endOffset - cursor < 4 then throw new Deserializer.DeserializationException(position, "Unexpected end of WAL binary slice reading Int")
			val v = ((bytes(cursor) & 0xff) << 24) |
				((bytes(cursor + 1) & 0xff) << 16) |
				((bytes(cursor + 2) & 0xff) << 8) |
				(bytes(cursor + 3) & 0xff)
			cursor += 4
			v
		}

		override def readLong(): Long = {
			if endOffset - cursor < 8 then throw new Deserializer.DeserializationException(position, "Unexpected end of WAL binary slice reading Long")
			val hi = ((bytes(cursor).toLong & 0xffL) << 56) |
				((bytes(cursor + 1).toLong & 0xffL) << 48) |
				((bytes(cursor + 2).toLong & 0xffL) << 40) |
				((bytes(cursor + 3).toLong & 0xffL) << 32)
			val lo = ((bytes(cursor + 4).toLong & 0xffL) << 24) |
				((bytes(cursor + 5).toLong & 0xffL) << 16) |
				((bytes(cursor + 6).toLong & 0xffL) << 8) |
				(bytes(cursor + 7).toLong & 0xffL)
			cursor += 8
			hi | lo
		}

		override def readBytes(length: Int): Array[Byte] = {
			val validLen = validateArrayLength(length, 1, "Array[Byte]")
			val out = new Array[Byte](validLen)
			if validLen > 0 then {
				System.arraycopy(bytes, cursor, out, 0, validLen)
				cursor += validLen
			}
			out
		}

		override def readByteSource(): ByteSource = {
			val declaredSize = readUnsignedLongVlq()
			if declaredSize < 0L then {
				throw new Deserializer.NegativeLengthException(position, declaredSize, "ByteSource")
			}
			if declaredSize > allocationLimits.maxByteSourceBytes then {
				throw new Deserializer.AllocationThresholdExceededException(position, declaredSize, allocationLimits.maxByteSourceBytes, "ByteSource")
			}
			if declaredSize == 0L then BufferByteSource(Array.emptyByteArray)
			else {
				if nextByteSourceIndex >= embeddedByteSources.length then {
					throw new Deserializer.DeserializationException(position, s"WAL CommandRecord missing embedded ByteSource at index $nextByteSourceIndex")
				}
				val source = embeddedByteSources(nextByteSourceIndex)
				nextByteSourceIndex += 1
				if source.size != declaredSize then {
					throw new Deserializer.DeserializationException(position, s"WAL embedded ByteSource size mismatch: skeleton declared $declaredSize bytes, WAL stored ${source.size} bytes")
				}
				source
			}
		}

		override def readDeferredByteSources(): IArray[ByteSource] = {
			val count = validateCollectionLength(readUnsignedIntVlq(), 0, "DeferredByteSources")
			if count == 0 then IArray.empty[ByteSource]
			else {
				if nextByteSourceIndex + count > embeddedByteSources.length then {
					throw new Deserializer.DeserializationException(position, s"WAL CommandRecord missing deferred ByteSources: needed $count at index $nextByteSourceIndex, available ${embeddedByteSources.length}")
				}
				val arr = new Array[ByteSource](count)
				var i = 0
				while i < count do {
					arr(i) = embeddedByteSources(nextByteSourceIndex + i)
					i += 1
				}
				nextByteSourceIndex += count
				IArray.unsafeFromArray(arr)
			}
		}

		/** Advances the read cursor by `count` bytes in `O(1)` time without copying. */
		def skipBytes(count: Int): Unit = {
			if count < 0 || count > remainingContentBytes then {
				throw new Deserializer.LengthExceedsRemainingBytesException(position, count, remainingContentBytes, "skipBytes")
			}
			cursor += count
		}

		/** Verifies that both the skeleton byte slice and all embedded [[ByteSource]] handles were fully consumed. */
		def requireFullyConsumed(): Unit = {
			if cursor != endOffset then {
				throw new Deserializer.DeserializationException(position, s"WAL slice not fully consumed: ${endOffset - cursor} trailing bytes remaining")
			}
			if nextByteSourceIndex != embeddedByteSources.length then {
				throw new Deserializer.DeserializationException(position, s"WAL embedded ByteSources not fully consumed: used $nextByteSourceIndex of ${embeddedByteSources.length}")
			}
		}
	}

	//// Structural Encoders & Decoders (ParticipantId, ElectorateChange, Record, SnapshotDescriptor) ////

	/** Encodes a single `ParticipantId` using `serializer` in an isolated deduplication scope and returns its exact byte array. */
	def encodeParticipantId[P](participantId: P, version: ProtocolVersion, scratchWriter: WalBinaryWriter)(using serializer: Serializer[P]): Array[Byte] = {
		scratchWriter.reset(version)
		serializer.serialize(participantId, scratchWriter)
		if scratchWriter.capturedByteSourceCount != 0 then {
			throw new Serializer.SerializationException(scratchWriter.position, "ParticipantId serializer must not emit out-of-line ByteSources")
		}
		scratchWriter.toByteArrayCopy
	}

	/** Decodes a single `ParticipantId` from `bytes` using `deserializer` under `version` and `allocationLimits`. */
	def decodeParticipantId[P](bytes: Array[Byte], offset: Int, length: Int, version: ProtocolVersion, allocationLimits: AllocationLimits)(using deserializer: Deserializer[P]): P = {
		val reader = new WalBinaryReader(bytes, offset, length, version, IArray.empty[ByteSource], allocationLimits)
		val value = deserializer.deserialize(reader)
		reader.requireFullyConsumed()
		value
	}

	/** Appends a length-prefixed UTF-8 string into `out`. */
	private def writeUtf8(out: WalBinaryWriter, str: String): Unit = {
		val utf8 = str.getBytes(StandardCharsets.UTF_8)
		out.putRawInt(utf8.length)
		out.putRawBytes(utf8, 0, utf8.length)
	}

	/** Reads a length-prefixed UTF-8 string from `in` enforcing `allocationLimits`. */
	private def readUtf8(in: WalBinaryReader): String = {
		val len = in.readInt()
		val bytes = in.readBytes(len)
		new String(bytes, StandardCharsets.UTF_8)
	}

	/** Appends a set of `ParticipantId`s as `(count: Int, (len: Int, bytes)*)` into `out`. */
	private def writeParticipantSet[P](out: WalBinaryWriter, participants: Set[P], version: ProtocolVersion, elemWriter: WalBinaryWriter)(using serializer: Serializer[P]): Unit = {
		out.putRawInt(participants.size)
		val it = participants.iterator
		while it.hasNext do {
			val p = it.next()
			elemWriter.reset(version)
			serializer.serialize(p, elemWriter)
			if elemWriter.capturedByteSourceCount != 0 then {
				throw new Serializer.SerializationException(elemWriter.position, "ParticipantId serializer must not emit out-of-line ByteSources")
			}
			val len = elemWriter.position
			out.putRawInt(len)
			out.putRawBytes(elemWriter.rawArray, 0, len)
		}
	}

	/** Reads a set of `ParticipantId`s encoded by [[writeParticipantSet]]. */
	private def readParticipantSet[P](in: WalBinaryReader, version: ProtocolVersion, allocationLimits: AllocationLimits)(using deserializer: Deserializer[P]): Set[P] = {
		val count = in.validateCollectionLength(in.readInt(), 4, "ParticipantSet")
		val builder = Set.newBuilder[P]
		var i = 0
		while i < count do {
			val len = in.readInt()
			val pBytes = in.readBytes(len)
			builder += decodeParticipantId[P](pBytes, 0, pBytes.length, version, allocationLimits)
			i += 1
		}
		builder.result()
	}

	/** Encodes an [[ElectorateChange]] (`JointElectorateChange` or `SoleElectorateChange`) into a standalone byte array. */
	def encodeElectorateChange[P <: AnyRef](
		ec: ElectorateChange[P],
		version: ProtocolVersion,
		outWriter: WalBinaryWriter,
		elemWriter: WalBinaryWriter
	)(using participantSerializer: Serializer[P]): Array[Byte] = {
		outWriter.reset(version)
		ec match {
			case jec: JointElectorateChange[P] =>
				outWriter.putRawByte(RecordKindJointElectorateChange)
				outWriter.putRawInt(jec.term)
				writeUtf8(outWriter, jec.requestId)
				writeParticipantSet(outWriter, jec.oldParticipants, version, elemWriter)
				writeParticipantSet(outWriter, jec.newParticipants, version, elemWriter)
			case sec: SoleElectorateChange[P] =>
				outWriter.putRawByte(RecordKindSoleElectorateChange)
				outWriter.putRawInt(sec.term)
				writeUtf8(outWriter, sec.requestId)
				outWriter.putRawInt(sec.coupleTerm)
				writeParticipantSet(outWriter, sec.oldParticipants, version, elemWriter)
				writeParticipantSet(outWriter, sec.newParticipants, version, elemWriter)
		}
		outWriter.toByteArrayCopy
	}

	/** Decodes an [[ElectorateChange]] encoded by [[encodeElectorateChange]]. */
	def decodeElectorateChange[P <: AnyRef](
		bytes: Array[Byte],
		offset: Int,
		length: Int,
		version: ProtocolVersion,
		allocationLimits: AllocationLimits
	)(using participantDeserializer: Deserializer[P]): ElectorateChange[P] = {
		val reader = new WalBinaryReader(bytes, offset, length, version, IArray.empty[ByteSource], allocationLimits)
		val kind = reader.readByte()
		val term = reader.readInt().asInstanceOf[Term]
		val result: ElectorateChange[P] = kind match {
			case RecordKindJointElectorateChange =>
				val reqId = readUtf8(reader)
				val oldP = readParticipantSet[P](reader, version, allocationLimits)
				val newP = readParticipantSet[P](reader, version, allocationLimits)
				JointElectorateChange(term, reqId, oldP, newP)
			case RecordKindSoleElectorateChange =>
				val reqId = readUtf8(reader)
				val coupleTerm = reader.readInt().asInstanceOf[Term]
				val oldP = readParticipantSet[P](reader, version, allocationLimits)
				val newP = readParticipantSet[P](reader, version, allocationLimits)
				SoleElectorateChange(term, reqId, coupleTerm, oldP, newP)
			case other =>
				throw new WalCorruptionException(s"Invalid ElectorateChange kind tag: $other")
		}
		reader.requireFullyConsumed()
		result
	}

	/** Pre-encoded representation of a single WAL [[Record]], separating the in-memory header/skeleton prefix from any embedded out-of-line [[ByteSource]] payloads that will be streamed directly to disk without intermediate heap copies.
	 * @param prefixBytes record prefix bytes (`recordKind + term + ...`; for `CommandRecord`, includes `skeletonByteLength + skeletonBytes + embeddedByteSourceCount`).
	 * @param prefixLength number of valid bytes in [[prefixBytes]].
	 * @param embeddedByteSources non-empty out-of-line [[ByteSource]] payloads captured during `CommandRecord` serialization (empty for heap-only commands and non-command records).
	 * @param commandSkeletonBytes for `CommandRecord`s with `embeddedByteSources.nonEmpty`, an exact copy of the command skeleton bytes retained so post-`fsync` re-anchoring reconstructs `ClientCommand` with zero disk reads; `null` otherwise. */
	final class EncodedWalRecord(
		val prefixBytes: Array[Byte],
		val prefixLength: Int,
		val embeddedByteSources: IArray[ByteSource],
		val commandSkeletonBytes: Array[Byte] | Null
	) {
		/** Exact total byte length of this record on disk inside `STREAM_DELTA` or `RELOCATED_RECORD`. */
		val totalByteLength: Long = {
			var total = prefixLength.toLong
			var i = 0
			while i < embeddedByteSources.length do {
				total += 8L + embeddedByteSources(i).size
				i += 1
			}
			total
		}
	}

	/** Encodes a single consensus [[Record]] into an [[EncodedWalRecord]] without reading or copying embedded [[ByteSource]] payload bytes. */
	def encodeRecord[C <: AnyRef, P <: AnyRef](
		record: Record,
		version: ProtocolVersion,
		outWriter: WalBinaryWriter,
		nestedWriter: WalBinaryWriter
	)(using commandSerializer: Serializer[C], participantSerializer: Serializer[P]): EncodedWalRecord = {
		outWriter.reset(version)
		record match {
			case cr: CommandRecord[C] @unchecked =>
				nestedWriter.reset(version)
				commandSerializer.serialize(cr.command, nestedWriter)
				val skelLen = nestedWriter.position
				val sources = nestedWriter.snapshotCapturedByteSources
				outWriter.putRawByte(RecordKindCommand)
				outWriter.putRawInt(cr.term)
				outWriter.putRawInt(skelLen)
				outWriter.putRawBytes(nestedWriter.rawArray, 0, skelLen)
				outWriter.putRawInt(sources.length)
				val skelCopy = if sources.nonEmpty then nestedWriter.toByteArrayCopy else null
				val prefixCopy = outWriter.toByteArrayCopy
				new EncodedWalRecord(prefixCopy, prefixCopy.length, sources, skelCopy)

			case lt: LeaderTransition =>
				outWriter.putRawByte(RecordKindLeaderTransition)
				outWriter.putRawInt(lt.term)
				val prefixCopy = outWriter.toByteArrayCopy
				new EncodedWalRecord(prefixCopy, prefixCopy.length, IArray.empty[ByteSource], null)

			case jec: JointElectorateChange[P] @unchecked =>
				outWriter.putRawByte(RecordKindJointElectorateChange)
				outWriter.putRawInt(jec.term)
				writeUtf8(outWriter, jec.requestId)
				writeParticipantSet(outWriter, jec.oldParticipants, version, nestedWriter)
				writeParticipantSet(outWriter, jec.newParticipants, version, nestedWriter)
				val prefixCopy = outWriter.toByteArrayCopy
				new EncodedWalRecord(prefixCopy, prefixCopy.length, IArray.empty[ByteSource], null)

			case sec: SoleElectorateChange[P] @unchecked =>
				outWriter.putRawByte(RecordKindSoleElectorateChange)
				outWriter.putRawInt(sec.term)
				writeUtf8(outWriter, sec.requestId)
				outWriter.putRawInt(sec.coupleTerm)
				writeParticipantSet(outWriter, sec.oldParticipants, version, nestedWriter)
				writeParticipantSet(outWriter, sec.newParticipants, version, nestedWriter)
				val prefixCopy = outWriter.toByteArrayCopy
				new EncodedWalRecord(prefixCopy, prefixCopy.length, IArray.empty[ByteSource], null)
		}
	}

	/** Decodes a single WAL record from `recordBytes[offset, offset + length)` when no disk-slice factory is needed (materializing embedded `ByteSource` payloads as in-memory [[BufferByteSource]]s) or using `sliceFactory(payloadOffsetWithinRecord, payloadLength)` to construct [[WalSliceByteSource]]s without copying payload bytes. */
	def decodeRecord[C <: AnyRef, P <: AnyRef](
		recordBytes: Array[Byte],
		offset: Int,
		length: Int,
		version: ProtocolVersion,
		allocationLimits: AllocationLimits,
		sliceFactory: (Int, Long) => ByteSource
	)(using commandDeserializer: Deserializer[C], participantDeserializer: Deserializer[P]): Record = {
		val reader = new WalBinaryReader(recordBytes, offset, length, version, IArray.empty[ByteSource], allocationLimits)
		val kind = reader.readByte()
		val term = reader.readInt().asInstanceOf[Term]
		kind match {
			case RecordKindCommand =>
				val skelLen = reader.readInt()
				if skelLen < 0 || skelLen > reader.remainingContentBytes then {
					throw new WalCorruptionException(s"Invalid CommandRecord skeleton length $skelLen (remaining ${reader.remainingContentBytes})")
				}
				val skelStartOffset = offset + reader.position
				// Advance past skeleton bytes without copying them.
				val skelEndRel = reader.position + skelLen
				// Read embeddedByteSourceCount right after skeleton.
				val tailReader = new WalBinaryReader(recordBytes, offset + skelEndRel, length - skelEndRel, version, IArray.empty[ByteSource], allocationLimits)
				val embeddedCount = tailReader.validateCollectionLength(tailReader.readInt(), 8, "EmbeddedByteSources")
				val embeddedSources: IArray[ByteSource] = if embeddedCount == 0 then {
					IArray.empty[ByteSource]
				} else {
					val arr = new Array[ByteSource](embeddedCount)
					var i = 0
					while i < embeddedCount do {
						val payloadLen = tailReader.readLong()
						if payloadLen <= 0L || payloadLen > tailReader.remainingContentBytes.toLong then {
							throw new WalCorruptionException(s"Invalid embedded ByteSource payload length $payloadLen (remaining ${tailReader.remainingContentBytes})")
						}
						val payloadRelOffset = skelEndRel + tailReader.position
						arr(i) = sliceFactory(payloadRelOffset, payloadLen)
						tailReader.skipBytes(payloadLen.toInt)
						i += 1
					}
					IArray.unsafeFromArray(arr)
				}
				tailReader.requireFullyConsumed()
				val cmdReader = new WalBinaryReader(recordBytes, skelStartOffset, skelLen, version, embeddedSources, allocationLimits)
				val command = commandDeserializer.deserialize(cmdReader)
				cmdReader.requireFullyConsumed()
				CommandRecord(term, command)

			case RecordKindLeaderTransition =>
				reader.requireFullyConsumed()
				LeaderTransition(term)

			case RecordKindJointElectorateChange =>
				val reqId = readUtf8(reader)
				val oldP = readParticipantSet[P](reader, version, allocationLimits)
				val newP = readParticipantSet[P](reader, version, allocationLimits)
				reader.requireFullyConsumed()
				JointElectorateChange(term, reqId, oldP, newP)

			case RecordKindSoleElectorateChange =>
				val reqId = readUtf8(reader)
				val coupleTerm = reader.readInt().asInstanceOf[Term]
				val oldP = readParticipantSet[P](reader, version, allocationLimits)
				val newP = readParticipantSet[P](reader, version, allocationLimits)
				reader.requireFullyConsumed()
				SoleElectorateChange(term, reqId, coupleTerm, oldP, newP)

			case other =>
				throw new WalCorruptionException(s"Unknown WAL record kind tag: $other")
		}
	}

	/** Decodes a `CommandRecord`'s command strictly from its already-captured in-memory skeleton bytes paired with `embeddedSlices` (zero disk reads, zero payload copies). */
	def rehydrateCommand[C <: AnyRef](
		skeletonBytes: Array[Byte],
		version: ProtocolVersion,
		embeddedSlices: IArray[ByteSource],
		allocationLimits: AllocationLimits
	)(using commandDeserializer: Deserializer[C]): C = {
		val reader = new WalBinaryReader(skeletonBytes, 0, skeletonBytes.length, version, embeddedSlices, allocationLimits)
		val command = commandDeserializer.deserialize(reader)
		reader.requireFullyConsumed()
		command
	}

	/** Extracts the [[Term]] from the first 5 bytes of any raw encoded WAL record without domain deserialization. */
	def peekRecordTerm(recordBytes: Array[Byte], offset: Int, length: Int): Term = {
		if length < 5 then throw new WalCorruptionException(s"WAL record shorter than 5 bytes: $length")
		val b1 = recordBytes(offset + 1) & 0xff
		val b2 = recordBytes(offset + 2) & 0xff
		val b3 = recordBytes(offset + 3) & 0xff
		val b4 = recordBytes(offset + 4) & 0xff
		((b1 << 24) | (b2 << 16) | (b3 << 8) | b4).asInstanceOf[Term]
	}

	/** Encodes a [[RawSnapshotDescriptor]] into `out`. */
	def writeSnapshotDescriptor(out: WalBinaryWriter, desc: RawSnapshotDescriptor): Unit = {
		out.putRawLong(desc.lastIncludedRecordIndex)
		out.putRawInt(desc.lastIncludedRecordTerm)
		out.putRawLong(desc.latestElectorateChangeIndex)
		out.putRawInt(desc.encodedElectorateChange.length)
		out.putRawBytes(desc.encodedElectorateChange, 0, desc.encodedElectorateChange.length)
		out.putRawLong(desc.snapshotSequence)
		out.putRawLong(desc.snapshotPayloadLength)
		out.putRawInt(desc.snapshotPayloadCrc32c)
	}

	/** Reads a [[RawSnapshotDescriptor]] from `in` tagged with the enclosing frame's `codecVersion`. */
	def readSnapshotDescriptor(in: WalBinaryReader, codecVersion: ProtocolVersion): RawSnapshotDescriptor = {
		val lastIdx = in.readLong()
		val lastTerm = in.readInt().asInstanceOf[Term]
		val ecIdx = in.readLong()
		val ecLen = in.readInt()
		val ecBytes = in.readBytes(ecLen)
		val snapSeq = in.readLong()
		val payloadLen = in.readLong()
		if payloadLen < 0L then throw new WalCorruptionException(s"Negative snapshotPayloadLength in WAL: $payloadLen")
		val payloadCrc = in.readInt()
		RawSnapshotDescriptor(lastIdx, lastTerm, ecIdx, ecBytes, codecVersion, snapSeq, payloadLen, payloadCrc)
	}

	/** Byte size of a [[RawSnapshotDescriptor]] encoded by [[writeSnapshotDescriptor]]. */
	inline def encodedSnapshotDescriptorSize(desc: RawSnapshotDescriptor): Int =
		8 + 4 + 8 + 4 + desc.encodedElectorateChange.length + 8 + 8 + 4
}
