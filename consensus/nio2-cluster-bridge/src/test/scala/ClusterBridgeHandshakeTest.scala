package readren.consensus
package nio2

import munit.FunSuite
import readren.common.Maybe
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.misc.RingLength
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.serialization.CommonSerializers.given
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.SchedulingDoer

import java.net.{InetSocketAddress, SocketAddress}
import java.nio.channels.AsynchronousSocketChannel
import java.util.Comparator
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}
import scala.reflect.ClassTag

class ClusterBridgeHandshakeTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	private val strSer: Serializer[String] = summon
	private val strDeser: Deserializer[String] = summon

	class TestSdm(val nodeId: String, val bindAddress: SocketAddress, schedulingDoerProvider: SchedulingDoerProvider, val peerAddressMap: Map[String, SocketAddress] = Map.empty) extends Nio2ClusterBridgeCdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String

		override val sequencer: SchedulingDoer = schedulingDoerProvider.provide(s"sequencer-$nodeId")

		override given participantIdSerializer: Serializer[ParticipantId] = strSer
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeser
		override given clientCommandSerializer: Serializer[ClientCommand] = strSer
		override given clientCommandDeserializer: Deserializer[ClientCommand] = strDeser
		override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = strSer
		override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = strDeser

		override def contactAddressOf(id: ParticipantId): SocketAddress = peerAddressMap.getOrElse(id, new InetSocketAddress("127.0.0.1", 0))
		override def localBindAddress: SocketAddress = bindAddress
	}

	testWithSchedulingProvider("Server returns HandshakeAck upon valid PeerHandshake") { schedulingDoerProvider =>
		val sdm = new TestSdm("server-node", new InetSocketAddress("127.0.0.1", 0), schedulingDoerProvider)
		val bridge = new sdm.Nio2ClusterBridge("server-node")
		bridge.start()

		val serverAddress = bridge.localAddress
		val clientChannel = AsynchronousSocketChannel.open()
		try {
			clientChannel.connect(serverAddress).get(5, TimeUnit.SECONDS)

			val transmitterContext = new PipelinedTransmitter.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}
			val receiverContext = new Receiver.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}

			val transmitter = new PipelinedTransmitter[sdm.wireProtocol.ClusterWireMessage](clientChannel, transmitterContext)
			val receiver = new Receiver(clientChannel, receiverContext)

			val promise = Promise[sdm.wireProtocol.ClusterWireMessage]()
			receiver.receive[sdm.wireProtocol.ClusterWireMessage](ProtocolVersion(1), 5, TimeUnit.SECONDS) {
				case msg: sdm.wireProtocol.ClusterWireMessage => promise.success(msg)
				case fault: Receiver.Fault => promise.failure(new RuntimeException(s"Fault: $fault"))
			}(using sdm.wireProtocol.clusterWireMessageDeserializer)

			val handshake = sdm.wireProtocol.PeerHandshake("client-peer", Set(ProtocolVersion(1)), Receiver.DEFAULT_MAX_SINGLE_FRAME_PACKAGE_PAYLOAD_BYTES)
			transmitter.transmit(handshake, ProtocolVersion(1)) { _ => () }(using sdm.wireProtocol.clusterWireMessageSerializer)

			val response = Await.result(promise.future, 5.seconds)
			response match {
				case ack: sdm.wireProtocol.HandshakeAck =>
					assertEquals(ack.responderId, "server-node")
					assertEquals(ack.agreedVersion, ProtocolVersion(1))
				case other =>
					fail(s"Expected HandshakeAck, got $other")
			}
		} finally {
			clientChannel.close()
			bridge.close()
		}
	}

	testWithSchedulingProvider("Server returns HandshakeReject upon incompatible protocol version") { schedulingDoerProvider =>
		val sdm = new TestSdm("server-node", new InetSocketAddress("127.0.0.1", 0), schedulingDoerProvider)
		val bridge = new sdm.Nio2ClusterBridge("server-node")
		bridge.start()

		val serverAddress = bridge.localAddress
		val clientChannel = AsynchronousSocketChannel.open()
		try {
			clientChannel.connect(serverAddress).get(5, TimeUnit.SECONDS)

			val transmitterContext = new PipelinedTransmitter.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}
			val receiverContext = new Receiver.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}

			val transmitter = new PipelinedTransmitter[sdm.wireProtocol.ClusterWireMessage](clientChannel, transmitterContext)
			val receiver = new Receiver(clientChannel, receiverContext)

			val promise = Promise[sdm.wireProtocol.ClusterWireMessage]()
			receiver.receive[sdm.wireProtocol.ClusterWireMessage](ProtocolVersion(1), 5, TimeUnit.SECONDS) {
				case msg: sdm.wireProtocol.ClusterWireMessage => promise.success(msg)
				case fault: Receiver.Fault => promise.failure(new RuntimeException(s"Fault: $fault"))
			}(using sdm.wireProtocol.clusterWireMessageDeserializer)

			val handshake = sdm.wireProtocol.PeerHandshake("client-peer", Set(ProtocolVersion(999)), Receiver.DEFAULT_MAX_SINGLE_FRAME_PACKAGE_PAYLOAD_BYTES)
			transmitter.transmit(handshake, ProtocolVersion(1)) { _ => () }(using sdm.wireProtocol.clusterWireMessageSerializer)

			val response = Await.result(promise.future, 5.seconds)
			response match {
				case reject: sdm.wireProtocol.HandshakeReject =>
					assert(reject.reason.contains("Incompatible protocol version"))
				case other =>
					fail(s"Expected HandshakeReject, got $other")
			}
		} finally {
			clientChannel.close()
			bridge.close()
		}
	}

	testWithSchedulingProvider("ClusterClient establishes connection via ClientHandshake") { schedulingDoerProvider =>
		val sdm = new TestSdm("server-node", new InetSocketAddress("127.0.0.1", 0), schedulingDoerProvider)
		val bridge = new sdm.Nio2ClusterBridge("server-node")
		bridge.start()

		val client = new ClusterClient(sdm)(bridge.localAddress)
		try {
			val connectFuture = client.connect(5000L)
			Await.result(connectFuture, 5.seconds)
		} finally {
			client.close()
			bridge.close()
		}
	}

	testWithSchedulingProvider("Server selects highest common protocol version") { schedulingDoerProvider =>
		val sdm = new TestSdm("server-node", new InetSocketAddress("127.0.0.1", 0), schedulingDoerProvider) {
			override val bridgeConfig: ClusterBridgeConfig = ClusterBridgeConfig(
				supportedVersions = Set(ProtocolVersion(1), ProtocolVersion(2))
			)
		}
		val bridge = new sdm.Nio2ClusterBridge("server-node")
		bridge.start()

		val serverAddress = bridge.localAddress
		val clientChannel = AsynchronousSocketChannel.open()
		try {
			clientChannel.connect(serverAddress).get(5, TimeUnit.SECONDS)

			val transmitterContext = new PipelinedTransmitter.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}
			val receiverContext = new Receiver.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}

			val transmitter = new PipelinedTransmitter[sdm.wireProtocol.ClusterWireMessage](clientChannel, transmitterContext)
			val receiver = new Receiver(clientChannel, receiverContext)

			val promise = Promise[sdm.wireProtocol.ClusterWireMessage]()
			receiver.receive[sdm.wireProtocol.ClusterWireMessage](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
				case msg: sdm.wireProtocol.ClusterWireMessage => promise.success(msg)
				case fault: Receiver.Fault => promise.failure(new RuntimeException(s"Fault: $fault"))
			}(using sdm.wireProtocol.clusterWireMessageDeserializer)

			val handshake = sdm.wireProtocol.PeerHandshake("client-peer", Set(ProtocolVersion(1), ProtocolVersion(2)), Receiver.DEFAULT_MAX_SINGLE_FRAME_PACKAGE_PAYLOAD_BYTES)
			transmitter.transmit(handshake, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using sdm.wireProtocol.clusterWireMessageSerializer)

			val response = Await.result(promise.future, 5.seconds)
			response match {
				case ack: sdm.wireProtocol.HandshakeAck =>
					assertEquals(ack.responderId, "server-node")
					assertEquals(ack.agreedVersion, ProtocolVersion(2))
				case other =>
					fail(s"Expected HandshakeAck with version 2, got $other")
			}
		} finally {
			clientChannel.close()
			bridge.close()
		}
	}

	testWithSchedulingProvider("Server rejects client when no common protocol version exists") { schedulingDoerProvider =>
		val sdm = new TestSdm("server-node", new InetSocketAddress("127.0.0.1", 0), schedulingDoerProvider) {
			override val bridgeConfig: ClusterBridgeConfig = ClusterBridgeConfig(
				supportedVersions = Set(ProtocolVersion(2))
			)
		}
		val bridge = new sdm.Nio2ClusterBridge("server-node")
		bridge.start()

		val serverAddress = bridge.localAddress
		val clientChannel = AsynchronousSocketChannel.open()
		try {
			clientChannel.connect(serverAddress).get(5, TimeUnit.SECONDS)

			val transmitterContext = new PipelinedTransmitter.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}
			val receiverContext = new Receiver.Context {
				override def myAddress: SocketAddress = clientChannel.getLocalAddress
				override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(serverAddress)
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(serverAddress))
			}

			val transmitter = new PipelinedTransmitter[sdm.wireProtocol.ClusterWireMessage](clientChannel, transmitterContext)
			val receiver = new Receiver(clientChannel, receiverContext)

			val promise = Promise[sdm.wireProtocol.ClusterWireMessage]()
			receiver.receive[sdm.wireProtocol.ClusterWireMessage](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
				case msg: sdm.wireProtocol.ClusterWireMessage => promise.success(msg)
				case fault: Receiver.Fault => promise.failure(new RuntimeException(s"Fault: $fault"))
			}(using sdm.wireProtocol.clusterWireMessageDeserializer)

			val handshake = sdm.wireProtocol.PeerHandshake("client-peer", Set(ProtocolVersion(1)), Receiver.DEFAULT_MAX_SINGLE_FRAME_PACKAGE_PAYLOAD_BYTES)
			transmitter.transmit(handshake, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using sdm.wireProtocol.clusterWireMessageSerializer)

			val response = Await.result(promise.future, 5.seconds)
			response match {
				case reject: sdm.wireProtocol.HandshakeReject =>
					assert(reject.reason.contains("Incompatible protocol version"))
				case other =>
					fail(s"Expected HandshakeReject, got $other")
			}
		} finally {
			clientChannel.close()
			bridge.close()
		}
	}

	test("ClusterBridgeConfig validates asymmetric transmitter/receiver maxRingLength and maxGatheringBuffers") {
		val valid = ClusterBridgeConfig(maxRingLengthForTransmission = RingLength(16), maxRingLengthForReception = RingLength(64), maxGatheringBuffers = 4)
		assertEquals(valid.maxRingLengthForTransmission, 16)
		assertEquals(valid.maxRingLengthForReception, 64)
		assertEquals(valid.maxGatheringBuffers, 4)

		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(sizeOfBuffersInRing = 1024 * 1024, maxRingLengthForTransmission = RingLength(3000))
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(sizeOfBuffersInRing = 1024 * 1024, maxRingLengthForReception = RingLength(3000))
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(maxGatheringBuffers = 1)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(fastRpcTimeout = 0L)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(fastRpcTimeout = -1L)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(snapshotRpcTimeout = 0L)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(snapshotRpcTimeout = -1L)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(maxInFlightClientRequestsPerConnection = 0)
		}
		intercept[IllegalArgumentException] {
			ClusterBridgeConfig(maxInFlightClientRequestsPerConnection = -1)
		}
		intercept[IllegalArgumentException] {
			RingLength(0)
		}
		intercept[IllegalArgumentException] {
			RingLength(-1)
		}
	}
}
