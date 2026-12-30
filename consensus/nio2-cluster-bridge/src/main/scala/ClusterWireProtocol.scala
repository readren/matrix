package readren.consensus
package bridge.nio2

import readren.consensus.protocol.*
import readren.serialization.*
import readren.serialization.CommonSerializers.given
import readren.serialization.InvariantIterableFactory.given
import readren.serialization.NestedSumMatchMode.FLAT
import readren.serialization.ValueOrReferenceTest.given

import scala.compiletime.deferred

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
		 * @return `true` if more than 32,767 identifiers have been issued since this identifier, requiring its awaiter to be evicted and failed; `false` otherwise. */
		inline def isLapsedRelativeTo(lastIssued: CorrelationId): Boolean = (self - lastIssued).toShort > 0

		/** @see [[isLapsedRelativeTo]] */
		inline def isStaleRelativeTo(lastIssued: CorrelationId): Boolean = isLapsedRelativeTo(lastIssued)
	}

	/** Wire serializer encoding a [[CorrelationId]] as a raw 16-bit big-endian integer. */
	given correlationIdSerializer: Serializer[CorrelationId] =
		(id: CorrelationId, writer: Serializer.Writer) => writer.putShort(id)

	/** Wire deserializer decoding a [[CorrelationId]] from a raw 16-bit big-endian integer. */
	given correlationIdDeserializer: Deserializer[CorrelationId] =
		(reader: Deserializer.Reader) => reader.readShort().asInstanceOf[CorrelationId]
}

/** Component definition module declaring only the 2 directional codecs required by an administrative electorate-change client ([[participantIdSerializer]], [[participantIdDeserializer]]) alongside its derived [[AdminClientWireProtocol]]. */
trait AdminClientWireProtocolCdm extends ParticipantIdentityCdm { thisAdminProtocolCdm =>

	/** Wire serializer for outbound [[ParticipantId]] values carried in [[AdminClientWireProtocol.SubmitElectorateChange]] target electorate sets. */
	given participantIdSerializer: Serializer[ParticipantId] = deferred
	/** Wire deserializer for inbound [[ParticipantId]] values carried in [[AdminClientWireProtocol.HandshakeAck]] and [[ElectorateChangeResponse]] hints. */
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred

	/** Minimal administrative-client wire protocol definitions and codecs bound to this component definition module's participant identity type. */
	final lazy val wireProtocol: AdminClientWireProtocol[thisAdminProtocolCdm.type] =
		new AdminClientWireProtocol[thisAdminProtocolCdm.type](thisAdminProtocolCdm)
}

/** 2-codec directional wire protocol for cluster-aware administrative clients dedicated to electorate reconfiguration.\
 * Requires only [[Serializer]] and [[Deserializer]] of [[ParticipantIdentityCdm.ParticipantId]] (omitting application command, state-machine response, record-batch, and snapshot types), shares identical wire discriminator numbers with [[ClusterWireSchema]], and rejects [[ClusterWireSchema.SubmitClientCommandReply]] frames at discriminator byte 0. */
class AdminClientWireProtocol[S <: ParticipantIdentityCdm](val participantIdentity: S)(using
	val participantIdSerializer: Serializer[participantIdentity.ParticipantId],
	val participantIdDeserializer: Deserializer[participantIdentity.ParticipantId]
) extends ConsensusProtocolSerializers {

	/** Participant identifier type bound to [[participantIdentity]]. */
	type P = participantIdentity.ParticipantId

	/** Root sealed hierarchy of wire frames exchanged over administrative electorate-change TCP sessions. */
	sealed trait AdminWireMessage

	/** Handshake response frames returned by the accepting participant ([[HandshakeAck]] and [[HandshakeReject]]). */
	sealed trait HandshakeResponse extends AdminWireMessage

	/** Outbound frame subset serializable by an administrative client ([[ClientHandshake]] and [[SubmitElectorateChange]]). */
	sealed trait AdminClientRequest extends AdminWireMessage

	/** Narrowed response frame accepted by an administrative client ([[SubmitElectorateChangeReply]]), rejecting [[ClusterWireSchema.SubmitClientCommandReply]] at discriminator byte 0. */
	sealed trait AdminClientResponse extends AdminWireMessage

	/** Client-to-participant connection handshake announcing supported wire versions. */
	final case class ClientHandshake(supportedVersions: Set[ProtocolVersion]) extends AdminClientRequest

	/** Positive handshake response confirming the accepting participant's identity, negotiated protocol version, and inbound capacity. */
	final case class HandshakeAck(
		responderId: P,
		agreedVersion: ProtocolVersion,
		maxInboundControlPackageBytes: Int
	) extends HandshakeResponse

	/** Negative handshake response terminating connection establishment with a diagnostic reason. */
	final case class HandshakeReject(reason: String) extends HandshakeResponse

	/** Client administrative electorate change request RPC. */
	final case class SubmitElectorateChange(
		correlationId: CorrelationId,
		requestId: ElectorateChangeRequestId,
		desiredParticipantsSet: Set[P]
	) extends AdminClientRequest

	/** Reply to [[SubmitElectorateChange]] carrying an [[ElectorateChangeResponse]]. */
	final case class SubmitElectorateChangeReply(
		correlationId: CorrelationId,
		response: ElectorateChangeResponse[P]
	) extends AdminClientResponse

	/** Authoritative administrative-protocol discriminator table aligned identically with [[ClusterWireSchema.wireMessageDc]]. */
	object adminWireMessageDc extends DiscriminationCriteria[AdminWireMessage] {
		override type Discriminator[F <: AdminWireMessage] = F match {
			case ClientHandshake => 2
			case HandshakeAck => 3
			case HandshakeReject => 4
			case SubmitElectorateChange => 51
			case SubmitElectorateChangeReply => 71
		}
	}

	transparent inline given adminWireMessageDiscriminationCriteria: DiscriminationCriteria[AdminWireMessage] = adminWireMessageDc

	/** Serializer for outbound administrative client frames ([[ClientHandshake]] and [[SubmitElectorateChange]]). */
	val adminClientRequestSerializer: Serializer[AdminClientRequest] = Serializer.derive[AdminClientRequest](FLAT)

	/** Phase-specific deserializer accepting only client handshake response frames ([[HandshakeAck]] and [[HandshakeReject]]). */
	val handshakeResponseDeserializer: Deserializer[HandshakeResponse] = Deserializer.derive[HandshakeResponse](FLAT)

	/** Phase-specific deserializer accepting only electorate-change response frames ([[SubmitElectorateChangeReply]]). */
	val adminClientResponseDeserializer: Deserializer[AdminClientResponse] = Deserializer.derive[AdminClientResponse](FLAT)
}

/** Component definition module declaring only the 3 directional codecs required by a command-only client ([[clientCommandSerializer]], [[participantIdDeserializer]], [[stateMachineResponseDeserializer]]) alongside its derived [[CommandClientWireProtocol]]. */
trait CommandClientWireProtocolCdm extends ConsensusWireTypesCdm { thisClientProtocolCdm =>

	/** Wire serializer for outbound [[ClientCommand]] payloads carried in [[ClusterWireSchema.SubmitClientCommand]] frames. */
	given clientCommandSerializer: Serializer[ClientCommand] = deferred
	/** Wire deserializer for inbound [[ParticipantId]] values carried in [[ClusterWireSchema.HandshakeAck]], [[RedirectTo]], and [[Unable]] frames. */
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred
	/** Wire deserializer for inbound [[StateMachineResponse]] values carried in committed [[ClusterWireSchema.SubmitClientCommandReply]] frames. */
	given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = deferred

	/** Minimal command-client wire protocol definitions and directional codecs bound to this component definition module's domain types. */
	final lazy val wireProtocol: CommandClientWireProtocol[thisClientProtocolCdm.type] =
		new CommandClientWireProtocol[thisClientProtocolCdm.type](thisClientProtocolCdm)
}

/** Component definition module declaring only the 5 directional codecs required by a consensus participant bridge (omitting [[Deserializer]] of [[StateMachineResponse]]) alongside its derived [[BridgeWireProtocol]]. */
trait BridgeWireProtocolCdm extends ConsensusWireTypesCdm { thisBridgeProtocolCdm =>

	/** Wire serializer for [[ParticipantId]] values exchanged in handshakes, snapshots, and client redirects. */
	given participantIdSerializer: Serializer[ParticipantId] = deferred
	/** Wire deserializer for [[ParticipantId]] values exchanged in handshakes, replication, snapshots, and client requests. */
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred
	/** Wire serializer for outbound [[ClientCommand]] entries replicated in log records and snapshots. */
	given clientCommandSerializer: Serializer[ClientCommand] = deferred
	/** Wire deserializer for inbound [[ClientCommand]] payloads received from clients or replicated peers. */
	given clientCommandDeserializer: Deserializer[ClientCommand] = deferred
	/** Wire serializer for outbound [[StateMachineResponse]] values returned in [[ClusterWireSchema.SubmitClientCommandReply]] frames. */
	given stateMachineResponseSerializer: Serializer[StateMachineResponse] = deferred

	/** Server-bridge wire protocol definitions, discriminators, and directional codecs bound to this component definition module's domain types. */
	final lazy val wireProtocol: BridgeWireProtocol[thisBridgeProtocolCdm.type] =
		new BridgeWireProtocol[thisBridgeProtocolCdm.type](thisBridgeProtocolCdm)
}

/** Shared zero-codec wire message hierarchy and single-source [[DiscriminationCriteria]] schema parameterized by a [[ConsensusWireTypesCdm]].\
 * Defines all 19 protocol frames and phase-specific sub-traits so client and bridge protocols share identical discriminator bytes without sharing directional domain codecs. */
trait ClusterWireSchema[S <: ConsensusWireTypesCdm] extends ConsensusProtocolSerializers {

	/** Consensus wire-types module supplying domain type aliases and [[ConsensusWireTypesCdm.ResponseToClient]] case classes. */
	val cwt: S

	/** Participant identifier type bound to [[cwt]]. */
	type P = cwt.ParticipantId
	/** Client command type bound to [[cwt]]. */
	type Cmd = cwt.ClientCommand

	/** Treats [[RecordBatch]] as a value container so the batch wrapper itself is never inserted into the enclosing reference-deduplication table. */
	given recordBatchValueOrReference: ValueOrReferenceTest[RecordBatch] = ValueOrReferenceTest.whenValue[Int].asInstanceOf[ValueOrReferenceTest[RecordBatch]]

	/** Builds the serializer encoding unencoded, pre-encoded inline, and out-of-line-streamed [[RecordBatch]] variants.
	 * @param arraySerializer serializer for raw inline record arrays.
	 * @return serializer handling all three [[RecordBatch]] encodings. */
	protected def createRecordBatchSerializer(using arraySerializer: Serializer[IArray[Record]]): Serializer[RecordBatch] =
		(batch: RecordBatch, writer: Serializer.Writer) => {
			batch match {
				case RecordBatch.Records(records) =>
					writer.putUnsignedIntVlq(RecordBatch.ENCLOSING_INLINE_ARRAY_DISCRIMINATOR)
					arraySerializer.serialize(records, writer)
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

	/** Builds the deserializer decoding unencoded, pre-encoded inline, and out-of-line-streamed [[RecordBatch]] variants.
	 * @param wireRecDeser record deserializer applied within per-record isolated scopes for inline slices.
	 * @param arrayDeserializer deserializer for raw inline record arrays.
	 * @return deserializer handling all three [[RecordBatch]] encodings. */
	protected def createRecordBatchDeserializer(wireRecDeser: Deserializer[Record])(using arrayDeserializer: Deserializer[IArray[Record]]): Deserializer[RecordBatch] =
		(reader: Deserializer.Reader) => {
			reader.readUnsignedIntVlq() match {
				case RecordBatch.ENCLOSING_INLINE_ARRAY_DISCRIMINATOR =>
					RecordBatch.Records(arrayDeserializer.deserialize(reader))
				case RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR =>
					val byteLength = reader.readUnsignedIntVlq()
					// Validate only sign and remaining control-package bounds: NestedScopeReader streams from reader without allocating a byteLength-sized array.
					if byteLength < 0 then throw new Deserializer.NegativeLengthException(reader.position, byteLength, "RecordBatch.EncodedInline")
					if byteLength > reader.remainingContentBytes then throw new Deserializer.LengthExceedsRemainingBytesException(reader.position, byteLength, reader.remainingContentBytes, "RecordBatch.EncodedInline")
					val nestedReader = new NestedScopeReader(reader, byteLength)
					val records = RecordBatchCodec.decodePerRecordScoped(nestedReader)(using wireRecDeser)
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

	/** Root sealed hierarchy of all wire frames exchanged across peer, handshake, and client TCP channels. */
	sealed trait ClusterWireMessage

	/** Marker trait for initial connection negotiation frames. */
	sealed trait HandshakeMessage extends ClusterWireMessage
	/** Inbound handshake request frames accepted during initial connection establishment ([[PeerHandshake]] and [[ClientHandshake]]). */
	sealed trait HandshakeRequest extends HandshakeMessage
	/** Peer-to-peer handshake response frames returned by the accepting participant ([[HandshakeAck]], [[HandshakeReject]], and [[HandshakeSuperseded]]). */
	sealed trait PeerHandshakeResponse extends HandshakeMessage
	/** Client-facing handshake response frames returned by the accepting participant ([[HandshakeAck]] and [[HandshakeReject]]). */
	sealed trait HandshakeResponse extends PeerHandshakeResponse
	/** Outbound frame subset serializable by a command-only client ([[ClientHandshake]] and [[SubmitClientCommand]]). */
	sealed trait CommandClientRequest extends ClusterWireMessage

	/** Peer-to-peer connection handshake announcing identity, supported wire versions, and inbound control-package buffer capacity. */
	final case class PeerHandshake(
		senderId: P,
		supportedVersions: Set[ProtocolVersion],
		maxInboundControlPackageBytes: Int
	) extends HandshakeRequest
	/** Client-to-participant connection handshake announcing supported wire versions. */
	final case class ClientHandshake(supportedVersions: Set[ProtocolVersion]) extends HandshakeRequest, CommandClientRequest
	/** Positive handshake response confirming the accepting participant's identity, negotiated protocol version, and inbound capacity. */
	final case class HandshakeAck(
		responderId: P,
		agreedVersion: ProtocolVersion,
		maxInboundControlPackageBytes: Int
	) extends HandshakeResponse
	/** Negative handshake response terminating connection establishment with a diagnostic reason. */
	final case class HandshakeReject(reason: String) extends HandshakeResponse
	/** Peer-only handshake response informing a simultaneously dialing peer that this accepted socket lost the deterministic tie-breaker prior to acknowledgment, so the initiator awaits the winning inbound connection without failing queued RPCs. */
	final case class HandshakeSuperseded() extends PeerHandshakeResponse

	object HandshakeSuperseded {
		/** Shared zero-allocation singleton instance transmitted on superseded accepted peer handshakes. */
		val Instance: HandshakeSuperseded = new HandshakeSuperseded()
	}

	/** Steady-state frames exchanged over an established peer session ([[ConsensusRpcRequest]] and [[ConsensusRpcResponse]]). */
	sealed trait PeerSessionMessage extends ClusterWireMessage

	/** Outbound peer-to-peer consensus RPC request frames. */
	sealed trait ConsensusRpcRequest extends PeerSessionMessage {
		val correlationId: CorrelationId
	}
	/** Lazy Raft discovery state inquiry RPC. */
	final case class HowAreYou(correlationId: CorrelationId, inquirerInfo: StateInfo) extends ConsensusRpcRequest
	/** Candidate election ballot solicitation RPC. */
	final case class RequestBallot(correlationId: CorrelationId, inquirerInfo: StateInfo) extends ConsensusRpcRequest

	// TODO: Future optimization: Implement Anchor + Relative VLQ Delta wire format for AppendRecords.
	// In that optimized format:
	// - inquirerTerm is serialized once using writer.putInt and prevLogIndex once using writer.putLong as anchors.
	// - The remaining terms (prevLogTerm, termAtLeaderCommit, and embedded record terms) are encoded as relative VLQ deltas (writer.putIntVlq) from inquirerTerm.
	// - The remaining record indices (leaderCommit and embedded record indices) are encoded as relative VLQ deltas (writer.putLongVlq) from prevLogIndex.
	/** Leader-to-follower log replication RPC carrying either inline or out-of-line-streamed record batches. */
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
		/** Convenience factory wrapping a raw record array in [[RecordBatch.Records]]. */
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

	/** Leader-to-follower state transfer RPC streaming a snapshot alongside catch-up records. */
	final case class InstallSnapshot(
		correlationId: CorrelationId,
		inquirerTerm: Term,
		snapshot: SnapshotData[P],
		batch: RecordBatch,
		leaderCommit: RecordIndex,
		termAtLeaderCommit: Term
	) extends ConsensusRpcRequest

	object InstallSnapshot {
		/** Convenience factory wrapping a raw trailing record array in [[RecordBatch.Records]]. */
		def apply(
			correlationId: CorrelationId,
			inquirerTerm: Term,
			snapshot: SnapshotData[P],
			batch: IArray[Record],
			leaderCommit: RecordIndex,
			termAtLeaderCommit: Term
		): InstallSnapshot = new InstallSnapshot(correlationId, inquirerTerm, snapshot, RecordBatch.Records(batch), leaderCommit, termAtLeaderCommit)
	}

	/** Leader-to-retiring-follower authorization granting terminal transition to quiescence. */
	final case class PermitQuiescence(correlationId: CorrelationId, indexOfGrantedSec: RecordIndex) extends ConsensusRpcRequest

	/** Inbound peer-to-peer consensus RPC response frames. */
	sealed trait ConsensusRpcResponse extends PeerSessionMessage {
		val correlationId: CorrelationId
	}
	/** Reply to [[HowAreYou]] reporting the responder's latest [[StateInfo]]. */
	final case class HowAreYouReply(correlationId: CorrelationId, stateInfo: StateInfo) extends ConsensusRpcResponse
	/** Reply to [[RequestBallot]] reporting the responder's vote decision. */
	final case class RequestBallotReply(correlationId: CorrelationId, ballot: Ballot) extends ConsensusRpcResponse
	/** Reply to [[AppendRecords]] reporting log append acceptance or conflict details. */
	final case class AppendRecordsReply(correlationId: CorrelationId, appendResult: AppendResult) extends ConsensusRpcResponse
	/** Reply to [[InstallSnapshot]] reporting snapshot installation outcome. */
	final case class InstallSnapshotReply(correlationId: CorrelationId, appendResult: AppendResult) extends ConsensusRpcResponse
	/** Acknowledgment of [[PermitQuiescence]]. */
	final case class PermitQuiescenceReply(correlationId: CorrelationId) extends ConsensusRpcResponse

	/** Inbound RPC request frames accepted from connected clients. */
	sealed trait ClientRpcRequest extends ClusterWireMessage {
		val correlationId: CorrelationId
	}
	/** Client state-machine command submission RPC. */
	final case class SubmitClientCommand(correlationId: CorrelationId, command: Cmd, attemptFlag: CommandAttemptFlag) extends ClientRpcRequest, CommandClientRequest
	/** Client administrative electorate change request RPC. */
	final case class SubmitElectorateChange(correlationId: CorrelationId, requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[P]) extends ClientRpcRequest

	/** Response frames returned to connected clients. */
	sealed trait ClientRpcResponse extends ClusterWireMessage {
		val correlationId: CorrelationId
	}
	/** Narrowed response frame accepted by a command-only client ([[SubmitClientCommandReply]]), rejecting [[SubmitElectorateChangeReply]] at discriminator byte 0. */
	sealed trait CommandClientResponse extends ClientRpcResponse
	/** Reply to [[SubmitClientCommand]] carrying a [[ConsensusWireTypesCdm.ResponseToClient]]. */
	final case class SubmitClientCommandReply(correlationId: CorrelationId, response: cwt.ResponseToClient) extends CommandClientResponse
	/** Reply to [[SubmitElectorateChange]] carrying an [[ElectorateChangeResponse]]. */
	final case class SubmitElectorateChangeReply(correlationId: CorrelationId, response: ElectorateChangeResponse[P]) extends ClientRpcResponse

	//// Single-Source Discrimination Criteria ////

	/** Authoritative wire discriminator table shared across client, bridge, and full-protocol codec derivations. */
	object wireMessageDc extends DiscriminationCriteria[ClusterWireMessage] {
		override type Discriminator[F <: ClusterWireMessage] = F match {
			case PeerHandshake => 1
			case ClientHandshake => 2
			case HandshakeAck => 3
			case HandshakeReject => 4
			case HandshakeSuperseded => 5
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
}

/** 3-codec directional wire protocol for command-only clients, requiring only outbound [[ConsensusWireTypesCdm.ClientCommand]] serialization and inbound [[ParticipantIdentityCdm.ParticipantId]] and [[ConsensusWireTypesCdm.StateMachineResponse]] deserialization.\
 * Omits peer replication, record-batch, snapshot, and electorate-change codecs, and rejects [[ClusterWireSchema.SubmitElectorateChangeReply]] frames at discriminator byte 0. */
class CommandClientWireProtocol[S <: ConsensusWireTypesCdm](override val cwt: S)(using
	val clientCommandSerializer: Serializer[cwt.ClientCommand],
	val participantIdDeserializer: Deserializer[cwt.ParticipantId],
	val stateMachineResponseDeserializer: Deserializer[cwt.StateMachineResponse]
) extends ClusterWireSchema[S] {

	given cwt.type = cwt

	/** Serializer for outbound command-client frames ([[ClientHandshake]] and [[SubmitClientCommand]]). */
	val commandClientRequestSerializer: Serializer[CommandClientRequest] = Serializer.derive[CommandClientRequest](FLAT)

	/** Phase-specific deserializer accepting only client handshake response frames ([[HandshakeAck]] and [[HandshakeReject]]). */
	val handshakeResponseDeserializer: Deserializer[HandshakeResponse] = Deserializer.derive[HandshakeResponse](FLAT)

	/** Phase-specific deserializer accepting only command-client RPC response frames ([[SubmitClientCommandReply]]). */
	val commandClientResponseDeserializer: Deserializer[CommandClientResponse] = Deserializer.derive[CommandClientResponse](FLAT)
}

/** 5-codec directional wire protocol for consensus participant bridges, requiring [[ParticipantIdentityCdm.ParticipantId]] and [[ConsensusWireTypesCdm.ClientCommand]] codecs in both directions and outbound [[ConsensusWireTypesCdm.StateMachineResponse]] serialization while omitting [[Deserializer]] of [[ConsensusWireTypesCdm.StateMachineResponse]]. */
class BridgeWireProtocol[S <: ConsensusWireTypesCdm](override val cwt: S)(using
	val participantIdSerializer: Serializer[cwt.ParticipantId],
	val participantIdDeserializer: Deserializer[cwt.ParticipantId],
	val clientCommandSerializer: Serializer[cwt.ClientCommand],
	val clientCommandDeserializer: Deserializer[cwt.ClientCommand],
	val stateMachineResponseSerializer: Serializer[cwt.StateMachineResponse]
) extends ClusterWireSchema[S] {

	given cwt.type = cwt

	/** Serializer for individual consensus log [[Record]] values. */
	given wireRecordSerializer: Serializer[Record] =
		ConsensusProtocolSerializers.recordSerializer[Cmd, P](using clientCommandSerializer, participantIdSerializer, participantIdDeserializer)

	/** Deserializer for individual consensus log [[Record]] values with peer-reference deduplication enabled. */
	given wireRecordDeserializer: Deserializer[Record] =
		ConsensusProtocolSerializers.recordDeserializer[Cmd, P](using clientCommandDeserializer, participantIdDeserializer, ValueOrReferenceTest.whenReference[P])

	/** Internal serializer for inline arrays of replicated log records. */
	private val wireRecordBatchArraySerializer: Serializer[IArray[Record]] = summon[Serializer[IArray[Record]]]

	/** Internal deserializer for inline arrays of replicated log records. */
	private val wireRecordBatchArrayDeserializer: Deserializer[IArray[Record]] = summon[Deserializer[IArray[Record]]]

	/** Serializer encoding unencoded, pre-encoded inline, and out-of-line-streamed [[RecordBatch]] variants. */
	given recordBatchSerializer: Serializer[RecordBatch] =
		createRecordBatchSerializer(using wireRecordBatchArraySerializer)

	/** Deserializer decoding unencoded, pre-encoded inline, and out-of-line-streamed [[RecordBatch]] variants. */
	given recordBatchDeserializer: Deserializer[RecordBatch] =
		createRecordBatchDeserializer(wireRecordDeserializer)(using wireRecordBatchArrayDeserializer)

	/** Serializer for all outbound frames emitted by a participant bridge across handshake, peer session, and client channels. */
	given clusterWireMessageSerializer: Serializer[ClusterWireMessage] = Serializer.derive[ClusterWireMessage](FLAT)

	/** Phase-specific deserializer accepting only inbound handshake request frames ([[PeerHandshake]] and [[ClientHandshake]]). */
	val handshakeRequestDeserializer: Deserializer[HandshakeRequest] = Deserializer.derive[HandshakeRequest](FLAT)

	/** Phase-specific deserializer accepting only client handshake response frames ([[HandshakeAck]] and [[HandshakeReject]]). */
	val handshakeResponseDeserializer: Deserializer[HandshakeResponse] = Deserializer.derive[HandshakeResponse](FLAT)

	/** Phase-specific deserializer accepting peer handshake response frames ([[HandshakeAck]], [[HandshakeReject]], and [[HandshakeSuperseded]]). */
	val peerHandshakeResponseDeserializer: Deserializer[PeerHandshakeResponse] = Deserializer.derive[PeerHandshakeResponse](FLAT)

	/** Phase-specific deserializer accepting only established peer-session frames ([[ConsensusRpcRequest]] and [[ConsensusRpcResponse]]). */
	val peerSessionMessageDeserializer: Deserializer[PeerSessionMessage] = Deserializer.derive[PeerSessionMessage](FLAT)

	/** Phase-specific deserializer accepting only inbound client RPC request frames ([[SubmitClientCommand]] and [[SubmitElectorateChange]]). */
	val clientRpcRequestDeserializer: Deserializer[ClientRpcRequest] = Deserializer.derive[ClientRpcRequest](FLAT)
}
