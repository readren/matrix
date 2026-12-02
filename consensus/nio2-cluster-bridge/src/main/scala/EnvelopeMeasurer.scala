package readren.consensus
package nio2

import readren.common.{ByteSource, ChunkedBufferByteSource}
import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.*

import java.nio.ByteBuffer

/** Sequencer-confined measurement-only envelope byte-length measurer for [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]], replacing static headroom heuristics.\
 * Derives fixed non-batch envelope sizes by serializing dummy [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]] instances, and implements [[ByteSourceWriter]] to encode only length/count headers without opening or streaming payload channels (producing non-round-trippable byte counts solely for headroom sizing).
 * @param wireProtocol the wire protocol instance supplying serializers bound to `S`.
 * @param sizeOfBuffersInRing configured ring-buffer capacity in bytes used to compute worst-case primitive alignment slack across ring buffer boundaries. */
private[nio2] final class EnvelopeMeasurer[S <: ConsensusWireTypesCdm](
	val wireProtocol: ClusterWireProtocol[S],
	sizeOfBuffersInRing: Int
) extends Serializer.Writer(new RecyclableIdentityIntMap()), ByteSourceWriter {
	import wireProtocol.{*, given}

	// Worst-case unused tail bytes per circular ring buffer when Serializer.Writer wraps to the next buffer for a contiguous primitive write.
	/** Maximum alignment slack bytes potentially left unused at a circular ring buffer boundary before a multi-byte primitive write. */
	private inline val MaxPrimitiveAlignmentLoss = Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION - 1
	// ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR writes discriminator(1) + VLQ64(10 max) + VLQ32(5 max) = 16 bytes, whereas dummyMaxLengthInlineBatch writes discriminator(1) + VLQ32(5) = 6 bytes.
	/** Additional header byte margin between an out-of-line stream batch descriptor and the dummy inline batch descriptor used during envelope sizing. */
	private inline val IsolatedOutOfLineStreamHeaderMarginBytes = 10L

	/** Reusable single-buffer scratch window recycled across measurement passes. */
	private val scratchBuffer = ByteBuffer.allocate(64)
	/** Reference-deduplication policy matching [[SnapshotData]] wire serialization during envelope measurement. */
	private val snapshotValueOrReference: ValueOrReferenceTest[SnapshotData[wireProtocol.cwt.ParticipantId]] =
		ValueOrReferenceTest.whenReference[SnapshotData[wireProtocol.cwt.ParticipantId]]
	/** Cumulative serialized byte count across prior [[scratchBuffer]] flushes within the current measurement pass. */
	private var countedBytes: Long = 0L
	/** [[ProtocolVersion]] governing the active measurement pass. */
	private var currentVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT

	// Empty-chunk EncodedRecordBatch whose declared byteLength is Int.MaxValue so serialization writes the worst-case batch-length VLQ with zero payload bytes.
	/** Synthetic empty-payload inline [[RecordBatch]] carrying `Int.MaxValue` length to measure worst-case VLQ header overhead. */
	private val dummyMaxLengthInlineBatch: RecordBatch =
		RecordBatch.EncodedInline(new EncodedRecordBatch(ChunkedHeapWriter.EncodedPayload(IArray.empty, Int.MaxValue.toLong, IArray.empty), ProtocolVersion.OF_THIS_PROJECT))
	/** Synthetic [[SnapshotData]] instance used to subtract variable snapshot metadata size from fixed [[ClusterWireProtocol.InstallSnapshot]] envelope overhead. */
	private val dummySnapshot: SnapshotData[wireProtocol.cwt.ParticipantId] = SnapshotData[wireProtocol.cwt.ParticipantId](
		lastIncludedRecordIndex = 0L,
		lastIncludedRecordTerm = PRE_INIT,
		latestElectorateChange = SoleElectorateChange[wireProtocol.cwt.ParticipantId](PRE_INIT, "", PRE_INIT, Set.empty, Set.empty),
		latestElectorateChangeIndex = 0L,
		stateMachineSnapshot = new ChunkedBufferByteSource(IArray.empty, 0L)
	)
	/** Synthetic [[ClusterWireProtocol.AppendRecords]] envelope template measured per protocol version. */
	private val dummyAppendRecords: ClusterWireMessage =
		new AppendRecords(CorrelationId.Initial, PRE_INIT, 0L, PRE_INIT, dummyMaxLengthInlineBatch, 0L, PRE_INIT)
	/** Synthetic [[ClusterWireProtocol.InstallSnapshot]] envelope template measured per protocol version. */
	private val dummyInstallSnapshot: ClusterWireMessage =
		new InstallSnapshot(CorrelationId.Initial, PRE_INIT, dummySnapshot, dummyMaxLengthInlineBatch, 0L, PRE_INIT)

	/** [[ProtocolVersion]] for which [[appendRecordsNonBatchBytes]] and [[installSnapshotFixedNonBatchBytes]] are currently cached. */
	private var measuredVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
	/** `true` once [[measureAndCacheEnvelopeConstants]] has populated the cached constants for [[measuredVersion]]. */
	private var constantsInitialized: Boolean = false
	/** Cached non-batch serialized byte count for [[ClusterWireProtocol.AppendRecords]] under [[measuredVersion]]. */
	private var appendRecordsNonBatchBytes: Long = 0L
	/** Cached fixed non-batch serialized byte count for [[ClusterWireProtocol.InstallSnapshot]] excluding snapshot metadata under [[measuredVersion]]. */
	private var installSnapshotFixedNonBatchBytes: Long = 0L

	/** Returns the [[ProtocolVersion]] governing the active measurement pass. */
	override def governingVersion: ProtocolVersion = currentVersion

	/** Returns the current total measured byte position clamped to `Int.MaxValue`. */
	override def position: Int = math.min(Int.MaxValue.toLong, countedBytes + scratchBuffer.position().toLong).toInt

	/** Recycles [[scratchBuffer]] whenever fewer than `minimumRemaining` bytes remain, accumulating flushed bytes into [[countedBytes]]. */
	override protected def getBuffer(minimumRemaining: Int): ByteBuffer = {
		if scratchBuffer.remaining() < minimumRemaining then {
			countedBytes += scratchBuffer.position().toLong
			scratchBuffer.clear()
		}
		scratchBuffer
	}

	/** Measurement-only [[ByteSourceWriter.putByteSource]] encoding only `VLQ64(source.size)` without payload streaming. */
	override def putByteSource(source: ByteSource): Unit = {
		val size = source.size
		if size < 0 then throw new Serializer.SerializationException(position, s"ByteSource size cannot be negative ($size)")
		putUnsignedLongVlq(size)
	}

	/** Measurement-only [[ByteSourceWriter.putDeferredByteSources]] encoding only `VLQ32(sources.length)` without payload streaming. */
	override def putDeferredByteSources(sources: IArray[ByteSource]): Unit = {
		var index = 0
		while index < sources.length do {
			if sources(index).size <= 0L then {
				throw new Serializer.SerializationException(position, s"Deferred ByteSource at index $index must have positive size, got ${sources(index).size}")
			}
			index += 1
		}
		putUnsignedIntVlq(sources.length)
	}

	/** Resets writer state and returns the total serialized byte length produced by `encode` under `version`. */
	private def countSerializedBytes(version: ProtocolVersion)(encode: => Unit): Long = {
		resetDeduplication()
		scratchBuffer.clear()
		countedBytes = 0L
		currentVersion = version
		encode
		countedBytes + scratchBuffer.position().toLong
	}

	/** Pre-computes and caches the non-batch envelope byte constants for `version`. */
	private def measureAndCacheEnvelopeConstants(version: ProtocolVersion): Unit = {
		appendRecordsNonBatchBytes = countSerializedBytes(version) {
			clusterWireMessageSerializer.serialize(dummyAppendRecords, this)
		} + IsolatedOutOfLineStreamHeaderMarginBytes
		val dummySnapshotBytes = countSerializedBytes(version) {
			this.write(dummySnapshot)(using snapshotDataSerializer[wireProtocol.cwt.ParticipantId], snapshotValueOrReference)
		}
		val dummyInstallSnapshotBytes = countSerializedBytes(version) {
			clusterWireMessageSerializer.serialize(dummyInstallSnapshot, this)
		}
		installSnapshotFixedNonBatchBytes = (dummyInstallSnapshotBytes - dummySnapshotBytes) + IsolatedOutOfLineStreamHeaderMarginBytes
		measuredVersion = version
	}

	/** Adds conservative ring-buffer boundary alignment slack to a raw `nonBatchBytes` envelope size. */
	private def withAlignmentSlack(nonBatchBytes: Long): Int = {
		val usablePerBuffer = math.max(1, sizeOfBuffersInRing - MaxPrimitiveAlignmentLoss).toLong
		// Add 2 extra boundary margins: one for initial unaligned ring offset and one for the final batch/sentinel boundary.
		val crossedBoundaries = nonBatchBytes / usablePerBuffer + 2L
		val total = nonBatchBytes + crossedBoundaries * MaxPrimitiveAlignmentLoss.toLong
		math.min(Int.MaxValue.toLong, total).toInt
	}

	/** Measures the worst-case control-package byte footprint of all non-batch fields (plus ring-buffer alignment slack) for an [[ClusterWireProtocol.AppendRecords]] or [[ClusterWireProtocol.InstallSnapshot]] message.
	 * @param snapshotOrNull the [[SnapshotData]] for [[ClusterWireProtocol.InstallSnapshot]], or `null` for [[ClusterWireProtocol.AppendRecords]].
	 * @param version the negotiated [[ProtocolVersion]] governing serialization on the target connection.
	 * @return the conservative envelope byte count subtracted from the peer's inline control-package capacity.*/
	def measureEnvelopeBytes(snapshotOrNull: SnapshotData[wireProtocol.cwt.ParticipantId] | Null, version: ProtocolVersion): Int = {
		if !constantsInitialized || version != measuredVersion then {
			measureAndCacheEnvelopeConstants(version)
			constantsInitialized = true
		}
		if snapshotOrNull eq null then withAlignmentSlack(appendRecordsNonBatchBytes)
		else {
			val snapshotMetaBytes = countSerializedBytes(version) {
				this.write(snapshotOrNull)(using snapshotDataSerializer[wireProtocol.cwt.ParticipantId], snapshotValueOrReference)
			}
			withAlignmentSlack(installSnapshotFixedNonBatchBytes + snapshotMetaBytes)
		}
	}
}
