package readren.consensus
package bridge.nio2

import readren.consensus.protocol.*
import readren.serialization.*
import readren.serialization.CommonSerializers.given
import readren.serialization.InvariantIterableFactory.given
import readren.serialization.NestedSumMatchMode.FLAT
import readren.serialization.ValueOrReferenceTest.given

/** Test-only full bidirectional 6-codec wire protocol providing all bridge and client codecs for [[SingleNodeClientProbe]] and round-trip serialization test suites. */
class TestClusterWireProtocol[S <: ConsensusWireTypesCdm](override val cwt: S)(using
	val participantIdSerializer: Serializer[cwt.ParticipantId],
	val participantIdDeserializer: Deserializer[cwt.ParticipantId],
	val clientCommandSerializer: Serializer[cwt.ClientCommand],
	val clientCommandDeserializer: Deserializer[cwt.ClientCommand],
	val stateMachineResponseSerializer: Serializer[cwt.StateMachineResponse],
	val stateMachineResponseDeserializer: Deserializer[cwt.StateMachineResponse]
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

	/** Serializer for all outbound frames across handshake, peer session, and client channels. */
	given clusterWireMessageSerializer: Serializer[ClusterWireMessage] = Serializer.derive[ClusterWireMessage](FLAT)

	/** Serializer for outbound command-client frames ([[ClientHandshake]] and [[SubmitClientCommand]]). */
	val commandClientRequestSerializer: Serializer[CommandClientRequest] = Serializer.derive[CommandClientRequest](FLAT)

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

	/** Phase-specific deserializer accepting only command-client RPC response frames ([[SubmitClientCommandReply]]). */
	val commandClientResponseDeserializer: Deserializer[CommandClientResponse] = Deserializer.derive[CommandClientResponse](FLAT)

	/** Phase-specific deserializer accepting all client RPC response frames ([[SubmitClientCommandReply]] and [[SubmitElectorateChangeReply]]). */
	val clientRpcResponseDeserializer: Deserializer[ClientRpcResponse] = Deserializer.derive[ClientRpcResponse](FLAT)

	/** Full bidirectional deserializer over all 19 [[ClusterWireMessage]] variants. */
	given clusterWireMessageDeserializer: Deserializer[ClusterWireMessage] = Deserializer.derive[ClusterWireMessage](FLAT)
}
