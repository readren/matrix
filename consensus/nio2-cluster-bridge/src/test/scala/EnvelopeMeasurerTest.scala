package readren.consensus
package nio2

import munit.FunSuite
import readren.common.{ByteSource, ChunkedBufferByteSource}
import readren.consensus.ConsensusWireTypesCdm
import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.serialization.CommonSerializers.given

import java.nio.channels.{ReadableByteChannel, WritableByteChannel}

class EnvelopeMeasurerTest extends FunSuite {

	private object WireTypesFixture extends ConsensusWireTypesCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String
	}

	private val stringSerializer: Serializer[String] = summon
	private val stringDeserializer: Deserializer[String] = summon
	private val wireProtocol = new ClusterWireProtocol(WireTypesFixture)
	private inline def term(i: Int): Term = i.asInstanceOf[Term]

	/** [[ByteSource]] stub whose payload channels fail immediately if opened during envelope sizing. */
	private final class NonOpeningByteSource(override val size: Long) extends ByteSource {
		override def openChannel(): ReadableByteChannel =
			throw new AssertionError("EnvelopeMeasurer must not open payload channel during sizing")
		override def openAsyncReader(): ByteSource.AsyncReader =
			throw new AssertionError("EnvelopeMeasurer must not open async reader during sizing")
		override def transferTo(target: WritableByteChannel): Long =
			throw new AssertionError("EnvelopeMeasurer must not transfer payload during sizing")
		override def close(): Unit = ()
	}

	test("AppendRecords envelope sizing scales conservatively with ring buffer size") {
		val largeRingMeasurer = new EnvelopeMeasurer(wireProtocol, sizeOfBuffersInRing = 8192)
		val smallRingMeasurer = new EnvelopeMeasurer(wireProtocol, sizeOfBuffersInRing = 32)

		val largeRingBytes = largeRingMeasurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT)
		val smallRingBytes = smallRingMeasurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT)

		assert(largeRingBytes > 0, s"Expected positive AppendRecords envelope size, got $largeRingBytes")
		assert(smallRingBytes > largeRingBytes, s"Smaller ring buffer should incur larger alignment slack: small=$smallRingBytes, large=$largeRingBytes")
		// Repeated calls remain deterministic across buffer scratch resets.
		assertEquals(largeRingMeasurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT), largeRingBytes)
	}

	test("InstallSnapshot envelope sizing accounts for SnapshotData metadata without opening snapshot payload") {
		val measurer = new EnvelopeMeasurer(wireProtocol, sizeOfBuffersInRing = 8192)
		val smallSnapshot = SnapshotData[String](
			lastIncludedRecordIndex = 10L,
			lastIncludedRecordTerm = term(2),
			latestElectorateChange = SoleElectorateChange[String](term(1), "req-1", term(1), Set("n1"), Set("n1")),
			latestElectorateChangeIndex = 1L,
			stateMachineSnapshot = new NonOpeningByteSource(1024L * 1024L)
		)
		val largeMetaSnapshot = SnapshotData[String](
			lastIncludedRecordIndex = 1000L,
			lastIncludedRecordTerm = term(20),
			latestElectorateChange = SoleElectorateChange[String](
				term(15),
				"req-with-longer-identifier-and-large-electorate",
				term(14),
				Set("node-alpha-01", "node-beta-02", "node-gamma-03"),
				Set("node-alpha-01", "node-beta-02", "node-gamma-03", "node-delta-04", "node-epsilon-05")
			),
			latestElectorateChangeIndex = 500L,
			stateMachineSnapshot = new NonOpeningByteSource(10L * 1024L * 1024L)
		)

		val appendBytes = measurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT)
		val smallSnapshotBytes = measurer.measureEnvelopeBytes(smallSnapshot, ProtocolVersion.OF_THIS_PROJECT)
		val largeSnapshotBytes = measurer.measureEnvelopeBytes(largeMetaSnapshot, ProtocolVersion.OF_THIS_PROJECT)

		assert(smallSnapshotBytes > appendBytes, s"InstallSnapshot envelope ($smallSnapshotBytes) must exceed AppendRecords ($appendBytes)")
		assert(largeSnapshotBytes > smallSnapshotBytes, s"Larger SnapshotData metadata ($largeSnapshotBytes) must exceed smaller ($smallSnapshotBytes)")
	}

	test("measureEnvelopeBytes invalidates and restores cached constants across protocol versions") {
		val measurer = new EnvelopeMeasurer(wireProtocol, sizeOfBuffersInRing = 8192)
		val currentVersionBytes = measurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT)
		val nextVersion = ProtocolVersion(ProtocolVersion.OF_THIS_PROJECT.identifier + 1)
		val nextVersionBytes = measurer.measureEnvelopeBytes(null, nextVersion)
		assertEquals(measurer.measureEnvelopeBytes(null, ProtocolVersion.OF_THIS_PROJECT), currentVersionBytes)
		assertEquals(measurer.measureEnvelopeBytes(null, nextVersion), nextVersionBytes)
	}

	test("putByteSource and putDeferredByteSources reject invalid ByteSource sizes") {
		val measurer = new EnvelopeMeasurer(wireProtocol, sizeOfBuffersInRing = 8192)
		intercept[Serializer.SerializationException] {
			measurer.putByteSource(new NonOpeningByteSource(-1L))
		}
		intercept[Serializer.SerializationException] {
			measurer.putDeferredByteSources(IArray(new ChunkedBufferByteSource(IArray.empty, 0L)))
		}
	}
}
