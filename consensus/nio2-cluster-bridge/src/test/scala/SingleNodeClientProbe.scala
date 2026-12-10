package readren.consensus
package nio2

import readren.common.{BlockingIoExecutor, Maybe}
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.MilliDuration

import java.io.IOException
import java.net.{InetSocketAddress, SocketAddress}
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ThreadFactory, TimeUnit, TimeoutException}
import scala.concurrent.{Future, Promise}
import scala.util.control.NonFatal

object SingleNodeClientProbe {
	/** Monotonic counter distinguishing self-owned NIO.2 test-probe thread pools across [[SingleNodeClientProbe]] instances. */
	private val nextProbeGroupId: AtomicInteger = new AtomicInteger(0)
}

/** Test-only raw single-node NIO.2 client probe connecting directly to one participant [[SocketAddress]] using the test-only 6-codec [[TestClusterWireProtocol]].\
 * Used strictly by low-level framing, handshake, out-of-phase rejection, and staged-resource tests that require direct wire-frame control rather than cluster-aware failover.
 * @param sdm the bridge wire-protocol component definition module supplying participant, command, and response serializers.
 * @param targetAddress the target participant socket address to connect to.
 * @param config transport and timeout configuration governing this client connection.
 * @param stateMachineResponseDeserializer deserializer for inbound [[ConsensusWireTypesCdm.StateMachineResponse]] payloads received in committed command replies. */
class SingleNodeClientProbe[S <: BridgeWireProtocolCdm](val sdm: S)(
	val targetAddress: SocketAddress,
	val config: ClusterBridgeConfig = ClusterBridgeConfig.Default
)(using stateMachineResponseDeserializer: Deserializer[sdm.StateMachineResponse]) {
	private val wireProtocol: TestClusterWireProtocol[sdm.type] = new TestClusterWireProtocol[sdm.type](sdm)(using
		sdm.participantIdSerializer,
		sdm.participantIdDeserializer,
		sdm.clientCommandSerializer,
		sdm.clientCommandDeserializer,
		sdm.stateMachineResponseSerializer,
		stateMachineResponseDeserializer
	)
	import wireProtocol.*
	import wireProtocol.given

	/** `true` if this probe allocated its own single-thread [[AsynchronousChannelGroup]] and must shut it down on [[close]]. */
	private val ownsChannelGroup: Boolean = config.channelGroup.isEmpty

	/** Single-shot guard ensuring a self-owned [[channelGroup]] is shut down at most once. */
	private val channelGroupClosed: AtomicBoolean = new AtomicBoolean(false)

	/** [[AsynchronousChannelGroup]] backing this probe's TCP socket, honoring [[ClusterBridgeConfig.channelGroup]] when defined or creating a 1-thread fixed daemon pool otherwise. */
	private val channelGroup: AsynchronousChannelGroup = config.channelGroup.getOrElse {
		val groupId = SingleNodeClientProbe.nextProbeGroupId.incrementAndGet()
		val threadFactory: ThreadFactory = (runnable: Runnable) => {
			val t = new Thread(runnable, s"nio2-probe-client-io-$groupId")
			t.setDaemon(true)
			t
		}
		AsynchronousChannelGroup.withFixedThreadPool(1, threadFactory)
	}

	/** Active NIO.2 socket channel for this probe, or `null` when disconnected/closed. */
	@volatile private var channel: AsynchronousSocketChannel | Null = null

	/** Active single-flight [[Receiver]] bound to [[channel]], or `null` when disconnected/closed. */
	@volatile private var receiver: Receiver | Null = null

	/** Active [[PipelinedTransmitter]] bound to [[channel]], or `null` when disconnected/closed. */
	@volatile private var transmitter: PipelinedTransmitter[ClusterWireMessage] | Null = null

	/** Whether [[close]] has been called on this probe instance. */
	@volatile private var isClosed: Boolean = false

	/** Last 16-bit request correlation identifier issued by [[nextCorrelationId]]. */
	private var lastCorrelationId: CorrelationId = CorrelationId.Initial

	/** In-flight RPC response promises keyed by correlation ID short value. */
	private val pendingResponses: ConcurrentHashMap[Short, Promise[ClusterWireMessage]] = new ConcurrentHashMap()

	/** Negotiated [[ProtocolVersion]] once the handshake completes, or [[ProtocolVersion.NOT_SPECIFIED]] before/after connection. */
	@volatile private var agreedVersion: ProtocolVersion = ProtocolVersion.NOT_SPECIFIED

	/** Single-flight trampoline counter keeping pipelined [[startReceiving]] restarts iterative in O(1) stack depth. */
	private val receiveLoopPermits: AtomicInteger = new AtomicInteger(0)

	def isConnected: Boolean = (agreedVersion != ProtocolVersion.NOT_SPECIFIED) && !isClosed

	/** Offloads socket closure and (when [[ownsChannelGroup]]) channel-group shutdown onto [[BlockingIoExecutor.Default]] so NIO.2 completion callbacks never execute blocking teardown inline. */
	private def closeChannelAndOwnedGroupAsync(ch: AsynchronousSocketChannel | Null): Unit = {
		val shouldShutdownGroup = ownsChannelGroup && channelGroupClosed.compareAndSet(false, true)
		if (ch ne null) || shouldShutdownGroup then {
			BlockingIoExecutor.Default.execute(() => {
				if ch ne null then {
					try ch.close() catch { case NonFatal(_) => () }
				}
				if shouldShutdownGroup then {
					try {
						channelGroup.shutdown()
						if !channelGroup.awaitTermination(500L, TimeUnit.MILLISECONDS) then {
							channelGroup.shutdownNow()
						}
					} catch {
						case NonFatal(_) => ()
					}
				}
			})
		}
	}

	/** Initiates TCP connection and version handshake with [[targetAddress]], enforcing `timeout` across both socket connect and handshake reception.
	 * @param timeout maximum duration in milliseconds to wait for TCP connect and handshake completion.
	 * @return a [[Future]] completed when the client handshake succeeds or failed on error/timeout. */
	def connect(timeout: MilliDuration = 5000L): Future[Unit] = {
		val promise = Promise[Unit]()
		val asc = AsynchronousSocketChannel.open(channelGroup)
		channel = asc
		val connectAttemptTimedOut = new AtomicBoolean(false)
		val connectCompleted = new AtomicBoolean(false)

		if timeout > 0L then {
			CompletableFuture.delayedExecutor(timeout, TimeUnit.MILLISECONDS).execute(() => {
				if !connectCompleted.get() && !promise.isCompleted then {
					connectAttemptTimedOut.set(true)
					promise.tryFailure(new TimeoutException(s"SingleNodeClientProbe connect to $targetAddress timed out after ${timeout}ms"))
					close()
				}
			})
		}

		asc.connect(targetAddress, null, new CompletionHandler[Void, Null] {
			override def completed(result: Void, attachment: Null): Unit = {
				connectCompleted.set(true)
				if connectAttemptTimedOut.get() || isClosed then {
					close()
					promise.tryFailure(new TimeoutException(s"SingleNodeClientProbe connect to $targetAddress aborted or timed out"))
				} else {
					val localAddr = try asc.getLocalAddress catch { case _: Throwable => new InetSocketAddress("127.0.0.1", 0) }
					val remoteAddr = try Maybe(asc.getRemoteAddress) catch { case _: Throwable => Maybe.empty }
					val transportContext = new ChannelTransportContext(localAddr, remoteAddr, new ChannelId(ChannelOrigin.INITIATED, remoteAddr))

					val trans = new PipelinedTransmitter[ClusterWireMessage](
						asc,
						transportContext,
						capacityOfBufferInRing = config.sizeOfBuffersInRing,
						ringMaxLength = config.maxRingLengthForTransmission,
						ringMinLengthOnIdle = config.minRingLengthOnIdle,
						streamTransferBufferCapacity = config.streamTransferBufferCapacity,
						maxGatheringBuffers = config.maxGatheringBuffers
					)
					val recv = new Receiver(
						asc,
						transportContext,
						capacityOfBufferInRing = config.sizeOfBuffersInRing,
						ringMaxLength = config.maxRingLengthForReception,
						ringMinLengthOnIdle = config.minRingLengthOnIdle,
						allocationLimits = config.allocationLimits,
						byteSinkAllocator = config.inboundStagingAllocator,
						streamTransferBufferCapacity = config.streamTransferBufferCapacity,
						blockingIoExecutor = BlockingIoExecutor.Default
					)

					transmitter = trans
					receiver = recv

					val handshake = ClientHandshake(config.supportedVersions)
					trans.transmit(handshake, ProtocolVersion.OF_THIS_PROJECT, timeout, TimeUnit.MILLISECONDS) {
						case PipelinedTransmitter.Delivered => ()
						case notDelivered: PipelinedTransmitter.NotDelivered =>
							if promise.tryFailure(toTransmitFailure(s"Client handshake transmit to $targetAddress", notDelivered)) then {
								close()
							}
					}(using clusterWireMessageSerializer)

					recv.receive[HandshakeResponse](ProtocolVersion.OF_THIS_PROJECT, timeout, TimeUnit.MILLISECONDS) {
						case HandshakeAck(_, remoteAgreedVersion, _) =>
							if !config.supportedVersions.contains(remoteAgreedVersion) then {
								close()
								promise.tryFailure(new IOException(s"Server agreed on unsupported protocol version: $remoteAgreedVersion"))
							} else if isClosed || connectAttemptTimedOut.get() then {
								close()
								promise.tryFailure(new ClosedChannelException())
							} else {
								agreedVersion = remoteAgreedVersion
								receiveLoopPermits.set(0)
								startReceiving()
								promise.trySuccess(())
							}

						case HandshakeReject(reason) =>
							close()
							promise.tryFailure(new IOException(s"Client handshake rejected: $reason"))

						case fault: Receiver.Fault =>
							close()
							fault match {
								case Receiver.ReceptionFailure(_, _, _, exc: TimeoutException) =>
									promise.tryFailure(exc)
								case other =>
									promise.tryFailure(new IOException(s"Client handshake fault: $other"))
							}
					}(using handshakeResponseDeserializer)
				}
			}

			override def failed(exc: Throwable, attachment: Null): Unit = {
				connectCompleted.set(true)
				close()
				promise.tryFailure(exc)
			}
		})

		promise.future
	}

	/** Drives iterative single-flight reception of inbound [[ClusterWireSchema.ClientRpcResponse]] frames in O(1) stack depth. */
	private def startReceiving(): Unit = {
		if receiveLoopPermits.getAndIncrement() == 0 then {
			var keepLooping = true
			while keepLooping do {
				keepLooping = false
				val r = receiver
				if r != null && isConnected then {
					try {
						r.receiveWithResources[ClientRpcResponse](agreedVersion, config.receiverTimeout, TimeUnit.MILLISECONDS) { (outcome, stagedResources) =>
							outcome match {
								case resp: ClientRpcResponse =>
									val p = pendingResponses.remove(resp.correlationId.toShort)
									if (p eq null) || !p.trySuccess(resp) then stagedResources.closeQuietly()
									startReceiving()

								case fault: Receiver.Fault =>
									stagedResources.closeQuietly()
									failAllPending(new IOException(s"Client connection fault: $fault"))
									close()
							}
						}(using clientRpcResponseDeserializer)
					} catch {
						case NonFatal(e) =>
							receiveLoopPermits.set(0)
							failAllPending(e)
							close()
							return
					}
				}
				if receiveLoopPermits.decrementAndGet() > 0 then keepLooping = true
			}
		}
	}

	/** Allocates the next monotonically wrapped 16-bit request correlation identifier. */
	private def nextCorrelationId(): CorrelationId = synchronized {
		val next = lastCorrelationId.next
		lastCorrelationId = next
		next
	}

	/** Converts a [[PipelinedTransmitter.NotDelivered]] failure report into a thrown exception preserving timeouts. */
	private def toTransmitFailure(operation: String, report: PipelinedTransmitter.NotDelivered): Throwable = {
		Nio2ClusterBridgeCdm.extractNotDeliveredCause(report) match {
			case te: TimeoutException => te
			case cause => new IOException(s"$operation failed: $report", cause)
		}
	}

	/** Submits a raw client RPC message over the active transmitter, failing the returned [[Future]] promptly if closed concurrently or if delivery fails. */
	private def submitRpc(buildMessage: CorrelationId => ClientRpcRequest): Future[ClusterWireMessage] = {
		val activeTransmitter = transmitter
		val version = agreedVersion
		if isClosed || (activeTransmitter eq null) || (version == ProtocolVersion.NOT_SPECIFIED) then {
			Future.failed(new ClosedChannelException())
		} else {
			val corrId = nextCorrelationId()
			val promise = Promise[ClusterWireMessage]()
			pendingResponses.put(corrId.toShort, promise)
			if isClosed then {
				pendingResponses.remove(corrId.toShort, promise)
				Future.failed(new ClosedChannelException())
			} else {
				val msg = buildMessage(corrId)
				try {
					activeTransmitter.nn.transmit(msg, version, config.writeTimeout, TimeUnit.MILLISECONDS) {
						case PipelinedTransmitter.Delivered => ()
						case notDelivered: PipelinedTransmitter.NotDelivered =>
							pendingResponses.remove(corrId.toShort, promise)
							promise.tryFailure(toTransmitFailure(s"Client RPC ${msg.getClass.getSimpleName} transmit", notDelivered))
					}(using clusterWireMessageSerializer)
				} catch {
					case NonFatal(exc) =>
						pendingResponses.remove(corrId.toShort, promise)
						promise.tryFailure(exc)
				}
				promise.future
			}
		}
	}

	/** Sends a single [[ClusterWireSchema.SubmitClientCommand]] frame directly to [[targetAddress]] without routing or retry. */
	def sendCommand(command: sdm.ClientCommand, attemptFlag: CommandAttemptFlag = FIRST_ATTEMPT): Future[sdm.ResponseToClient] = {
		submitRpc(corrId => SubmitClientCommand(corrId, command, attemptFlag)).map {
			case SubmitClientCommandReply(_, response) => response
			case other => throw new IllegalStateException(s"Unexpected response message: $other")
		}(using scala.concurrent.ExecutionContext.parasitic)
	}

	/** Sends a single [[ClusterWireSchema.SubmitElectorateChange]] frame directly to [[targetAddress]] without routing or retry. */
	def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[sdm.ParticipantId]): Future[ElectorateChangeResponse[sdm.ParticipantId]] = {
		submitRpc(corrId => SubmitElectorateChange(corrId, requestId, desiredParticipants)).map {
			case SubmitElectorateChangeReply(_, response) => response
			case other => throw new IllegalStateException(s"Unexpected response message: $other")
		}(using scala.concurrent.ExecutionContext.parasitic)
	}

	/** Fails all currently registered in-flight RPC promises with `exc` and clears [[pendingResponses]]. */
	private def failAllPending(exc: Throwable): Unit = {
		val iterator = pendingResponses.values().iterator()
		while iterator.hasNext do {
			iterator.next().tryFailure(exc)
		}
		pendingResponses.clear()
	}

	/** Closes this probe connection non-blockingly, failing all pending RPCs and offloading socket closure and self-owned [[AsynchronousChannelGroup]] shutdown onto [[BlockingIoExecutor.Default]]. */
	def close(): Unit = {
		isClosed = true
		val ch = channel
		channel = null
		receiver = null
		transmitter = null
		failAllPending(new ClosedChannelException())
		closeChannelAndOwnedGroupAsync(ch)
	}
}
