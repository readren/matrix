package readren.consensus.persistence.nio2

import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen, Prop}
import readren.common.{BufferByteSource, ByteSource}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.WalBinaryFormat.*
import readren.consensus.protocol.*
import readren.serialization.*
import readren.serialization.CommonSerializers.given

import java.nio.ByteBuffer
import java.util.zip.CRC32C

/** Property-based and adversarial unit tests for [[WalBinaryFormat]]: round-trip encoding, embedded `ByteSource` framing, bit-flip corruption detection, and [[AllocationLimits]] enforcement. */
class WalBinaryFormatSuite extends ScalaCheckSuite {

	private val genParticipantId: Gen[String] = Gen.nonEmptyListOf(Gen.alphaNumChar).map(cs => s"node-${cs.take(12).mkString}")
	private val genParticipantSet: Gen[Set[String]] = Gen.choose(1, 5).flatMap(n => Gen.containerOfN[Set, String](n, genParticipantId))
	private val genTerm: Gen[Term] = Gen.choose(0, 10000).map(_.asInstanceOf[Term])

	private val genSimpleCommand: Gen[SimpleCommand] = for {
		cid <- Gen.alphaNumStr.map(s => s"c-${s.take(10)}")
		seq <- Gen.choose(0L, 1_000_000L)
		payload <- Gen.asciiPrintableStr.map(_.take(256))
	} yield SimpleCommand(cid, seq, payload)

	private val genRecord: Gen[Record] = Gen.oneOf(
		for {
			t <- genTerm
			cmd <- genSimpleCommand
		} yield CommandRecord(t, cmd),
		genTerm.map(LeaderTransition.apply),
		for {
			t <- genTerm
			reqId <- Gen.alphaNumStr.map(s => s"req-${s.take(12)}")
			oldP <- genParticipantSet
			newP <- genParticipantSet
		} yield JointElectorateChange(t, reqId, oldP, newP),
		for {
			t <- genTerm
			reqId <- Gen.alphaNumStr.map(s => s"req-${s.take(12)}")
			ct <- genTerm
			oldP <- genParticipantSet
			newP <- genParticipantSet
		} yield SoleElectorateChange(t, reqId, ct, oldP, newP)
	)

	test("masked CRC32C never produces zero on all-zero buffers") {
		val crc = new CRC32C()
		assertNotEquals(maskCrc32c(0), 0)
		val zeros = new Array[Byte](64)
		val digest = computeMaskedCrc32c(crc, zeros, 0, zeros.length)
		assertNotEquals(digest, 0)
	}

	property("segment header round-trips and rejects single-bit flips at every offset") {
		Prop.forAll(Gen.posNum[Long], Gen.choose(Long.MinValue, Long.MaxValue), Arbitrary.arbitrary[Boolean]) { (segId, instanceId, prealloc) =>
			val crc = new CRC32C()
			val buf = ByteBuffer.allocate(SegmentHeaderSize)
			encodeSegmentHeader(buf, segId, instanceId, prealloc, crc)

			val decoded = decodeSegmentHeader(buf, crc)
			assertEquals(decoded.segmentId, segId)
			assertEquals(decoded.walInstanceId, instanceId)
			assertEquals(decoded.isPreallocated, prealloc)

			// Flip one bit at every single byte offset [0, 32) and verify decodeSegmentHeader fails with WalCorruptionException.
			val raw = buf.array()
			var offset = 0
			while offset < SegmentHeaderSize do {
				val corrupted = raw.clone()
				corrupted(offset) = (corrupted(offset) ^ 0x01).toByte
				intercept[WalCorruptionException] {
					decodeSegmentHeader(ByteBuffer.wrap(corrupted), crc)
				}
				offset += 1
			}
			true
		}
	}

	property("frame header round-trips and rejects single-bit flips at every offset") {
		val genFrameType = Gen.oneOf(
			FrameTypeStreamDelta,
			FrameTypeRelocatedAnchor,
			FrameTypeRelocatedRecord,
			FrameTypeSegmentSealed,
			FrameTypeStreamPurged
		)
		Prop.forAll(genFrameType, Gen.choose(0, 65535), Gen.choose(0, 1024 * 1024), Gen.choose(Long.MinValue, Long.MaxValue), Gen.posNum[Long]) {
			(frameType, codecVerInt, bodyLen, streamLong, walSeq) =>
				val crc = new CRC32C()
				val buf = ByteBuffer.allocate(FrameHeaderSize)
				val streamId = WalStreamId(streamLong)
				val version = ProtocolVersion(codecVerInt)
				putFrameHeader(buf, 0, frameType, version, bodyLen, streamId, walSeq, crc)

				decodeFrameHeader(buf, 0, 2 * 1024 * 1024, crc) match {
					case FrameHeaderDecodeResult.Valid(h) =>
						assertEquals(h.frameType, frameType)
						assertEquals(h.codecVersion, version)
						assertEquals(h.bodyLength, bodyLen)
						assertEquals(h.streamId, streamId)
						assertEquals(h.walSequence, walSeq)
					case other =>
						fail(s"Expected Valid frame header, got $other")
				}

				val raw = buf.array()
				var offset = 0
				while offset < FrameHeaderSize do {
					val corrupted = raw.clone()
					corrupted(offset) = (corrupted(offset) ^ 0x04).toByte
					decodeFrameHeader(ByteBuffer.wrap(corrupted), 0, 2 * 1024 * 1024, crc) match {
						case FrameHeaderDecodeResult.Invalid(_) => ()
						case other => fail(s"Bit flip at frame header offset $offset was not rejected: got $other")
					}
					offset += 1
				}
				true
		}
	}

	test("frame header recognizes clean zero tail and rejects partial non-zero magic") {
		val crc = new CRC32C()
		val zeros = ByteBuffer.allocate(FrameHeaderSize)
		assertEquals(decodeFrameHeader(zeros, 0, 1024, crc), FrameHeaderDecodeResult.CleanZeroTail)

		val dirtyZero = ByteBuffer.allocate(FrameHeaderSize)
		dirtyZero.put(15, 0x7f.toByte)
		decodeFrameHeader(dirtyZero, 0, 1024, crc) match {
			case FrameHeaderDecodeResult.Invalid(_) => ()
			case other => fail(s"Expected Invalid for non-zero bytes after 0x00 magic, got $other")
		}
	}

	property("all consensus Record variants round-trip identically and peekRecordTerm matches") {
		Prop.forAll(genRecord) { record =>
			val version = ProtocolVersion.OF_THIS_PROJECT
			val outWriter = new WalBinaryWriter(version, 256)
			val nestedWriter = new WalBinaryWriter(version, 256)
			val encoded = encodeRecord[SimpleCommand, String](record, version, outWriter, nestedWriter)

			assertEquals(encoded.embeddedByteSources.length, 0)
			assertEquals(peekRecordTerm(encoded.prefixBytes, 0, encoded.prefixLength), record.term)

			val decoded = decodeRecord[SimpleCommand, String](
				recordBytes = encoded.prefixBytes,
				offset = 0,
				length = encoded.prefixLength,
				version = version,
				allocationLimits = AllocationLimits.Default,
				sliceFactory = (_, _) => fail("Heap-only record should not invoke sliceFactory")
			)
			assertEquals(decoded, record)
			true
		}
	}

	property("CommandRecord with embedded ByteSources round-trips via skeleton rehydration and full decodeRecord") {
		val genPayload = Gen.choose(1, 2048).flatMap(n => Gen.containerOfN[Array, Byte](n, Arbitrary.arbitrary[Byte]))
		Prop.forAll(genTerm, Gen.posNum[Long], genPayload, genPayload) { (term, id, bytes1, bytes2) =>
			val version = ProtocolVersion.OF_THIS_PROJECT
			val outWriter = new WalBinaryWriter(version, 128)
			val nestedWriter = new WalBinaryWriter(version, 128)
			val cmd = new MultiBlobCommand(id, BufferByteSource(bytes1), BufferByteSource(bytes2))
			val record = CommandRecord(term, cmd)

			val encoded = encodeRecord[MultiBlobCommand, String](record, version, outWriter, nestedWriter)
			assertEquals(encoded.embeddedByteSources.length, 2)
			assert(encoded.commandSkeletonBytes ne null)

			// Re-hydrate directly from in-memory skeleton + two independent ByteSources (zero disk reads).
			val rehydrated = rehydrateCommand[MultiBlobCommand](
				skeletonBytes = encoded.commandSkeletonBytes.nn,
				version = version,
				embeddedSlices = IArray(BufferByteSource(bytes1), BufferByteSource(bytes2)),
				allocationLimits = AllocationLimits.Default
			)
			assertEquals(rehydrated.id, id)
			assertEquals(readAllBytesSync(rehydrated.first).toSeq, bytes1.toSeq)
			assertEquals(readAllBytesSync(rehydrated.second).toSeq, bytes2.toSeq)

			// Assemble full flat on-disk record bytes (prefix + (8B len + payload)*) and decode via decodeRecord + sliceFactory.
			val totalLen = encoded.totalByteLength.toInt
			val full = ByteBuffer.allocate(totalLen)
			full.put(encoded.prefixBytes, 0, encoded.prefixLength)
			full.putLong(bytes1.length.toLong)
			full.put(bytes1)
			full.putLong(bytes2.length.toLong)
			full.put(bytes2)
			val fullArr = full.array()

			val decoded = decodeRecord[MultiBlobCommand, String](
				recordBytes = fullArr,
				offset = 0,
				length = fullArr.length,
				version = version,
				allocationLimits = AllocationLimits.Default,
				sliceFactory = (relOff, len) => BufferByteSource(java.util.Arrays.copyOfRange(fullArr, relOff, relOff + len.toInt))
			)
			val decodedCmd = decoded.asInstanceOf[CommandRecord[MultiBlobCommand]].command
			assertEquals(decoded.term, term)
			assertEquals(decodedCmd.id, id)
			assertEquals(readAllBytesSync(decodedCmd.first).toSeq, bytes1.toSeq)
			assertEquals(readAllBytesSync(decodedCmd.second).toSeq, bytes2.toSeq)
			true
		}
	}

	test("empty ByteSource in CommandRecord emits zero out-of-line payloads and round-trips cleanly") {
		val version = ProtocolVersion.OF_THIS_PROJECT
		val outWriter = new WalBinaryWriter(version, 128)
		val nestedWriter = new WalBinaryWriter(version, 128)
		val cmd = new StagedBlobCommand(42L, "empty", BufferByteSource(Array.emptyByteArray))
		val encoded = encodeRecord[StagedBlobCommand, String](CommandRecord(3.asInstanceOf[Term], cmd), version, outWriter, nestedWriter)

		assertEquals(encoded.embeddedByteSources.length, 0)
		assert(encoded.commandSkeletonBytes eq null)

		val decoded = decodeRecord[StagedBlobCommand, String](
			recordBytes = encoded.prefixBytes,
			offset = 0,
			length = encoded.prefixLength,
			version = version,
			allocationLimits = AllocationLimits.Default,
			sliceFactory = (_, _) => fail("Empty ByteSource must not trigger sliceFactory")
		).asInstanceOf[CommandRecord[StagedBlobCommand]]
		assertEquals(decoded.command.id, 42L)
		assertEquals(decoded.command.label, "empty")
		assertEquals(decoded.command.blob.size, 0L)
	}

	property("RawSnapshotDescriptor round-trips identically with exact encodedSnapshotDescriptorSize") {
		val genEc = for {
			t <- genTerm
			req <- Gen.alphaNumStr.map(_.take(10))
			oldP <- genParticipantSet
			newP <- genParticipantSet
		} yield SoleElectorateChange(t, req, t, oldP, newP)

		Prop.forAll(genEc, Gen.posNum[Long], Gen.posNum[Long], Gen.posNum[Long], Arbitrary.arbitrary[Int]) { (ec, lastIdx, snapSeq, payloadLen, crc) =>
			val version = ProtocolVersion.OF_THIS_PROJECT
			val w1 = new WalBinaryWriter(version, 128)
			val w2 = new WalBinaryWriter(version, 128)
			val ecBytes = encodeElectorateChange[String](ec, version, w1, w2)
			val desc = RawSnapshotDescriptor(
				lastIncludedRecordIndex = lastIdx,
				lastIncludedRecordTerm = ec.term,
				latestElectorateChangeIndex = lastIdx,
				encodedElectorateChange = ecBytes,
				codecVersion = version,
				snapshotSequence = snapSeq,
				snapshotPayloadLength = payloadLen,
				snapshotPayloadCrc32c = crc
			)
			w1.reset(version)
			writeSnapshotDescriptor(w1, desc)
			assertEquals(w1.position, encodedSnapshotDescriptorSize(desc))

			val reader = new WalBinaryReader(w1.rawArray, 0, w1.position, version)
			val decoded = readSnapshotDescriptor(reader, version)
			reader.requireFullyConsumed()
			assertEquals(decoded.lastIncludedRecordIndex, desc.lastIncludedRecordIndex)
			assertEquals(decoded.lastIncludedRecordTerm, desc.lastIncludedRecordTerm)
			assertEquals(decoded.latestElectorateChangeIndex, desc.latestElectorateChangeIndex)
			assertEquals(decoded.encodedElectorateChange.toSeq, desc.encodedElectorateChange.toSeq)
			assertEquals(decoded.snapshotSequence, desc.snapshotSequence)
			assertEquals(decoded.snapshotPayloadLength, desc.snapshotPayloadLength)
			assertEquals(decoded.snapshotPayloadCrc32c, desc.snapshotPayloadCrc32c)

			val decodedEc = decodeElectorateChange[String](decoded.encodedElectorateChange, 0, decoded.encodedElectorateChange.length, version, AllocationLimits.Default)
			assertEquals(decodedEc, ec)
			true
		}
	}

	test("WalBinaryReader enforces AllocationLimits against adversarial length prefixes") {
		val strictLimits = new AllocationLimits(maxAllocationBytes = 32, maxCollectionElements = 2, maxStringCharacters = 16, maxByteSourceBytes = 64L)
		val version = ProtocolVersion.OF_THIS_PROJECT
		val w = new WalBinaryWriter(version, 64)

		// Oversized raw byte array.
		w.putRawInt(1024)
		val r1 = new WalBinaryReader(w.rawArray, 0, w.position, version, IArray.empty, strictLimits)
		val declaredLen = r1.readInt()
		intercept[Deserializer.DeserializationException] {
			r1.readBytes(declaredLen)
		}

		// Oversized embedded ByteSource declared size.
		w.reset(version)
		w.putUnsignedLongVlq(128L)
		val r2 = new WalBinaryReader(w.rawArray, 0, w.position, version, IArray.empty, strictLimits)
		intercept[Deserializer.AllocationThresholdExceededException] {
			r2.readByteSource()
		}
	}
}
