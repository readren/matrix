package readren.consensus
package nio2

import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.serialization.CommonSerializers.given
import readren.nexus.cluster.serialization.InvariantIterableFactory.given
import readren.nexus.cluster.serialization.NestedSumMatchMode.FLAT
import readren.nexus.cluster.serialization.ValueOrReferenceTest.given

opaque type CorrelationId = Short

object CorrelationId {
	val Initial: CorrelationId = 0.toShort

	inline def apply(value: Short): CorrelationId = value

	extension (self: CorrelationId) {
		inline def next: CorrelationId = (self + 1).toShort
		inline def toShort: Short = self

		/** Evaluates whether this correlation identifier has lapsed relative to the latest issued identifier, requiring its awaiter to be forcibly failed.
		 *
		 * In the multiplexed RPC transport, each in-flight request registers an awaiter tagged with this [[CorrelationId]] to match asynchronous replies over a shared channel.
		 * Because correlation identifiers are allocated from a finite 16-bit circular sequence space, at most 32,767 concurrent in-flight awaiters can be disambiguated without collision.
		 * When `x.isLapsedRelativeTo(lastIssued)` evaluates to `true`, more than 32,767 subsequent requests have been issued since `x`, exhausting the safe capacity window.
		 * The awaiter associated with `x` must be evicted and forced to fail immediately to prevent ambiguous response pairing when `lastIssued` wraps around to `x`.
		 *
		 * Implementation detail note: Evaluated via signed 16-bit modular difference `(self - lastIssued).toShort > 0`. When `lastIssued` is within 1 to 32,767 steps ahead of `self`,
		 * `(self - lastIssued).toShort` is negative. Once `lastIssued` advances beyond 32,767 steps, two's complement wrap-around causes the difference to become positive, detecting
		 * capacity overflow across the [[Short.MaxValue]] to [[Short.MinValue]] boundary without JVM 32-bit integer widening hazards.
		 *
		 * @param lastIssued the most recently issued [[CorrelationId]] allocated by the local transmitter.
		 * @return `true` if more than 32,767 identifiers have been issued since this identifier, requiring its awaiter to be evicted and failed; `false` otherwise.*/
		inline def isLapsedRelativeTo(lastIssued: CorrelationId): Boolean = (self - lastIssued).toShort > 0

		/** @see [[isLapsedRelativeTo]] */
		inline def isStaleRelativeTo(lastIssued: CorrelationId): Boolean = isLapsedRelativeTo(lastIssued)
	}

	given correlationIdSerializer: Serializer[CorrelationId] =
		(id: CorrelationId, writer: Serializer.Writer) => writer.putShort(id)

	given correlationIdDeserializer: Deserializer[CorrelationId] =
		(reader: Deserializer.Reader) => reader.readShort().asInstanceOf[CorrelationId]
}

class ClusterWireProtocol[S <: ConsensusWireTypesCdm](val cwt: S)(using
	val participantIdSerializer: Serializer[cwt.ParticipantId],
	val participantIdDeserializer: Deserializer[cwt.ParticipantId],
	val clientCommandSerializer: Serializer[cwt.ClientCommand],
	val clientCommandDeserializer: Deserializer[cwt.ClientCommand],
	val stateMachineResponseSerializer: Serializer[cwt.StateMachineResponse],
	val stateMachineResponseDeserializer: Deserializer[cwt.StateMachineResponse]
) extends ConsensusProtocolSerializers {

	type P = cwt.ParticipantId
	type Cmd = cwt.ClientCommand

	given cwt.type = cwt

	given wireRecordSerializer: Serializer[Record] =
		ConsensusProtocolSerializers.recordSerializer[Cmd, P](using clientCommandSerializer, participantIdSerializer, participantIdDeserializer)

	given wireRecordDeserializer: Deserializer[Record] =
		ConsensusProtocolSerializers.recordDeserializer[Cmd, P](using clientCommandDeserializer, participantIdDeserializer, ValueOrReferenceTest.whenReference[P])

	val wireRecordBatchArraySerializer: Serializer[IArray[Record]] = summon[Serializer[IArray[Record]]]

	val wireRecordBatchArrayDeserializer: Deserializer[IArray[Record]] = summon[Deserializer[IArray[Record]]]

	/** Treats [[RecordBatch]] as a value container so the batch wrapper itself is never inserted into the enclosing reference-deduplication table. */
	given recordBatchValueOrReference: ValueOrReferenceTest[RecordBatch] = ValueOrReferenceTest.whenValue[Int].asInstanceOf[ValueOrReferenceTest[RecordBatch]]

	given recordBatchSerializer: Serializer[RecordBatch] = (batch: RecordBatch, writer: Serializer.Writer) => {
		batch match {
			case RecordBatch.Records(records) =>
				writer.putUnsignedIntVlq(RecordBatch.ENCLOSING_INLINE_ARRAY_DISCRIMINATOR)
				wireRecordBatchArraySerializer.serialize(records, writer)
			case RecordBatch.EncodedInline(encoded) =>
				writer.putUnsignedIntVlq(RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR)
				writer.putUnsignedIntVlq(encoded.byteLength.toInt)
				encoded.writeInlineTo(writer)
			case RecordBatch.EncodedOutOfLine(source, nestedByteSources) =>
				writer.putUnsignedIntVlq(RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR)
				ByteSourceWriter.putByteSource(writer, source)
				ByteSourceWriter.putDeferredByteSources(writer, nestedByteSources)
		}
	}

	given recordBatchDeserializer: Deserializer[RecordBatch] = (reader: Deserializer.Reader) => {
		reader.readUnsignedIntVlq() match {
			case RecordBatch.ENCLOSING_INLINE_ARRAY_DISCRIMINATOR =>
				RecordBatch.Records(wireRecordBatchArrayDeserializer.deserialize(reader))
			case RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR =>
				val byteLength = reader.readUnsignedIntVlq()
				// Validate only sign and remaining control-package bounds: NestedScopeReader streams from reader without allocating a byteLength-sized array.
				if byteLength < 0 then throw new Deserializer.NegativeLengthException(reader.position, byteLength, "RecordBatch.EncodedInline")
				if byteLength > reader.remainingContentBytes then throw new Deserializer.LengthExceedsRemainingBytesException(reader.position, byteLength, reader.remainingContentBytes, "RecordBatch.EncodedInline")
				val nestedReader = new NestedScopeReader(reader, byteLength)
				val records = RecordBatchCodec.decodePerRecordScoped(nestedReader)(using wireRecordDeserializer)
				nestedReader.requireFullyConsumed()
				RecordBatch.Records(records)
			case RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR =>
				val source = ByteSourceReader.readByteSource(reader)
				if source.size <= 0L then {
					throw new Deserializer.NegativeLengthException(reader.position, source.size, "RecordBatch.EncodedOutOfLine")
				}
				val nestedSources = ByteSourceReader.readDeferredByteSources(reader)
				RecordBatch.EncodedOutOfLine(source, nestedSources)
			case other =>
				throw new Deserializer.InvalidDiscriminatorException(reader.position, other, "RecordBatch")
		}
	}

	//// Message Hierarchy ////

	sealed trait ClusterWireMessage

	sealed trait HandshakeMessage extends ClusterWireMessage
	/** Inbound handshake request frames accepted during initial connection establishment ([[PeerHandshake]] and [[ClientHandshake]]). */
	sealed trait HandshakeRequest extends HandshakeMessage
	/** Handshake response frames returned by the accepting participant ([[HandshakeAck]] and [[HandshakeReject]]). */
	sealed trait HandshakeResponse extends HandshakeMessage
	final case class PeerHandshake(
		senderId: P,
		supportedVersions: Set[ProtocolVersion],
		maxInboundControlPackageBytes: Int
	) extends HandshakeRequest
	final case class ClientHandshake(supportedVersions: Set[ProtocolVersion]) extends HandshakeRequest
	final case class HandshakeAck(
		responderId: P,
		agreedVersion: ProtocolVersion,
		maxInboundControlPackageBytes: Int
	) extends HandshakeResponse
	final case class HandshakeReject(reason: String) extends HandshakeResponse

	/** Steady-state frames exchanged over an established peer session ([[ConsensusRpcRequest]] and [[ConsensusRpcResponse]]). */
	sealed trait PeerSessionMessage extends ClusterWireMessage

	sealed trait ConsensusRpcRequest extends PeerSessionMessage {
		val correlationId: CorrelationId
	}
	final case class HowAreYou(correlationId: CorrelationId, inquirerInfo: StateInfo) extends ConsensusRpcRequest
	final case class RequestBallot(correlationId: CorrelationId, inquirerInfo: StateInfo) extends ConsensusRpcRequest

	// TODO: Future optimization: Implement Anchor + Relative VLQ Delta wire format for AppendRecords.
	// In that optimized format:
	// - inquirerTerm is serialized once using writer.putInt and prevLogIndex once using writer.putLong as anchors.
	// - The remaining terms (prevLogTerm, termAtLeaderCommit, and embedded record terms) are encoded as relative VLQ deltas (writer.putIntVlq) from inquirerTerm.
	// - The remaining record indices (leaderCommit and embedded record indices) are encoded as relative VLQ deltas (writer.putLongVlq) from prevLogIndex.
	final case class AppendRecords(
		correlationId: CorrelationId,
		inquirerTerm: Term,
		prevLogIndex: RecordIndex,
		prevLogTerm: Term,
		batch: RecordBatch,
		leaderCommit: RecordIndex,
		termAtLeaderCommit: Term
	) extends ConsensusRpcRequest

	object AppendRecords {
		def apply(
			correlationId: CorrelationId,
			inquirerTerm: Term,
			prevLogIndex: RecordIndex,
			prevLogTerm: Term,
			batch: IArray[Record],
			leaderCommit: RecordIndex,
			termAtLeaderCommit: Term
		): AppendRecords = new AppendRecords(correlationId, inquirerTerm, prevLogIndex, prevLogTerm, RecordBatch.Records(batch), leaderCommit, termAtLeaderCommit)
	}

	final case class InstallSnapshot(
		correlationId: CorrelationId,
		inquirerTerm: Term,
		snapshot: SnapshotData[P],
		batch: RecordBatch,
		leaderCommit: RecordIndex,
		termAtLeaderCommit: Term
	) extends ConsensusRpcRequest

	object InstallSnapshot {
		def apply(
			correlationId: CorrelationId,
			inquirerTerm: Term,
			snapshot: SnapshotData[P],
			batch: IArray[Record],
			leaderCommit: RecordIndex,
			termAtLeaderCommit: Term
		): InstallSnapshot = new InstallSnapshot(correlationId, inquirerTerm, snapshot, RecordBatch.Records(batch), leaderCommit, termAtLeaderCommit)
	}

	final case class PermitQuiescence(correlationId: CorrelationId, indexOfGrantedSec: RecordIndex) extends ConsensusRpcRequest

	sealed trait ConsensusRpcResponse extends PeerSessionMessage {
		val correlationId: CorrelationId
	}
	final case class HowAreYouReply(correlationId: CorrelationId, stateInfo: StateInfo) extends ConsensusRpcResponse
	final case class RequestBallotReply(correlationId: CorrelationId, ballot: Ballot) extends ConsensusRpcResponse
	final case class AppendRecordsReply(correlationId: CorrelationId, appendResult: AppendResult) extends ConsensusRpcResponse
	final case class InstallSnapshotReply(correlationId: CorrelationId, appendResult: AppendResult) extends ConsensusRpcResponse
	final case class PermitQuiescenceReply(correlationId: CorrelationId) extends ConsensusRpcResponse

	sealed trait ClientRpcRequest extends ClusterWireMessage {
		val correlationId: CorrelationId
	}
	final case class SubmitClientCommand(correlationId: CorrelationId, command: Cmd, attemptFlag: CommandAttemptFlag) extends ClientRpcRequest
	final case class SubmitElectorateChange(correlationId: CorrelationId, requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[P]) extends ClientRpcRequest

	sealed trait ClientRpcResponse extends ClusterWireMessage {
		val correlationId: CorrelationId
	}
	final case class SubmitClientCommandReply(correlationId: CorrelationId, response: cwt.ResponseToClient) extends ClientRpcResponse
	final case class SubmitElectorateChangeReply(correlationId: CorrelationId, response: ElectorateChangeResponse[P]) extends ClientRpcResponse

	//// Discrimination Criteria & Codecs ////

	object wireMessageDc extends DiscriminationCriteria[ClusterWireMessage] {
		override type Discriminator[F <: ClusterWireMessage] = F match {
			case PeerHandshake => 1
			case ClientHandshake => 2
			case HandshakeAck => 3
			case HandshakeReject => 4
			case HowAreYou => 10
			case RequestBallot => 11
			case AppendRecords => 12
			case InstallSnapshot => 13
			case PermitQuiescence => 14
			case HowAreYouReply => 30
			case RequestBallotReply => 31
			case AppendRecordsReply => 32
			case InstallSnapshotReply => 33
			case PermitQuiescenceReply => 34
			case SubmitClientCommand => 50
			case SubmitElectorateChange => 51
			case SubmitClientCommandReply => 70
			case SubmitElectorateChangeReply => 71
		}
	}

	transparent inline given wireMessageDiscriminationCriteria: DiscriminationCriteria[ClusterWireMessage] = wireMessageDc

	given clusterWireMessageSerializer: Serializer[ClusterWireMessage] = Serializer.derive[ClusterWireMessage](FLAT)

	given clusterWireMessageDeserializer: Deserializer[ClusterWireMessage] = Deserializer.derive[ClusterWireMessage](FLAT)

	// Declared as plain `val`s (not `given`s) so `Deserializer.derive[ClusterWireMessage]` flattens their variants instead of treating sub-traits as leaf codecs.
	/** Phase-specific deserializer accepting only inbound handshake request frames ([[PeerHandshake]] and [[ClientHandshake]]). */
	val handshakeRequestDeserializer: Deserializer[HandshakeRequest] = Deserializer.derive[HandshakeRequest](FLAT)

	/** Phase-specific deserializer accepting only handshake response frames ([[HandshakeAck]] and [[HandshakeReject]]). */
	val handshakeResponseDeserializer: Deserializer[HandshakeResponse] = Deserializer.derive[HandshakeResponse](FLAT)

	/** Phase-specific deserializer accepting only established peer-session frames ([[ConsensusRpcRequest]] and [[ConsensusRpcResponse]]). */
	val peerSessionMessageDeserializer: Deserializer[PeerSessionMessage] = Deserializer.derive[PeerSessionMessage](FLAT)

	/** Phase-specific deserializer accepting only inbound client RPC request frames ([[SubmitClientCommand]] and [[SubmitElectorateChange]]). */
	val clientRpcRequestDeserializer: Deserializer[ClientRpcRequest] = Deserializer.derive[ClientRpcRequest](FLAT)

	/** Phase-specific deserializer accepting only client RPC response frames ([[SubmitClientCommandReply]] and [[SubmitElectorateChangeReply]]). */
	val clientRpcResponseDeserializer: Deserializer[ClientRpcResponse] = Deserializer.derive[ClientRpcResponse](FLAT)
}
