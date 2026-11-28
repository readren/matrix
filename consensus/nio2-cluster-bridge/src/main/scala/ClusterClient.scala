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

object ClusterClient {
	/** Monotonic counter distinguishing self-owned NIO.2 client thread pools across [[ClusterClient]] instances. */
	private val nextClientGroupId: AtomicInteger = new AtomicInteger(0)
}

/** Standalone NIO.2 client connecting to a cluster participant for submitting client commands and electorate changes.\
 * Uses either an externally provided `AsynchronousChannelGroup` from [[config]] or a client-owned 1-thread fixed daemon group, offloads socket/group teardown onto [[BlockingIoExecutor.Default]] so NIO.2 callbacks never block, and enforces `timeout` across TCP connect and handshake completion.
 * @param sdm the cluster bridge component definition module supplying protocol codecs and types.
 * @param targetAddress the target participant socket address to connect to.
 * @param config transport and timeout configuration governing this client connection. */
class ClusterClient[S <: Nio2ClusterBridgeCdm](val sdm: S)(
	val targetAddress: SocketAddress,
	val config: ClusterBridgeConfig = ClusterBridgeConfig.Default
) {
	import sdm.wireProtocol.*
	import sdm.wireProtocol.given

	/** `true` if this client allocated its own single-thread [[AsynchronousChannelGroup]] and must shut it down on [[close]]. */
	private val ownsChannelGroup: Boolean = config.channelGroup.isEmpty

	/** Single-shot guard ensuring a self-owned [[channelGroup]] is shut down at most once. */
	private val channelGroupClosed: AtomicBoolean = new AtomicBoolean(false)

	/** [[AsynchronousChannelGroup]] backing this client's TCP socket, honoring [[ClusterBridgeConfig.channelGroup]] when defined or creating a 1-thread fixed daemon pool otherwise. */
	private val channelGroup: AsynchronousChannelGroup = config.channelGroup.getOrElse {
		val groupId = ClusterClient.nextClientGroupId.incrementAndGet()
		val threadFactory: ThreadFactory = (runnable: Runnable) => {
			val t = new Thread(runnable, s"nio2-client-io-$groupId")
			t.setDaemon(true)
			t
		}
		AsynchronousChannelGroup.withFixedThreadPool(1, threadFactory)
	}

	/** Active NIO.2 socket channel for this client, or `null` when disconnected/closed. */
	@volatile private var channel: AsynchronousSocketChannel | Null = null

	/** Active single-flight [[Receiver]] bound to [[channel]], or `null` when disconnected/closed. */
	private var receiver: Receiver | Null = null

	/** Active [[PipelinedTransmitter]] bound to [[channel]], or `null` when disconnected/closed. */
	private var transmitter: PipelinedTransmitter[ClusterWireMessage] | Null = null

	/** Whether [[close]] has been called on this client instance. */
	@volatile private var isClosed: Boolean = false

	/** Last 16-bit request correlation identifier issued by [[nextCorrelationId]]. */
	private var lastCorrelationId: CorrelationId = CorrelationId.Initial

	/** In-flight RPC response promises keyed by correlation ID short value. */
	private val pendingResponses: ConcurrentHashMap[Short, Promise[ClusterWireMessage]] = new ConcurrentHashMap()

	/** Negotiated [[ProtocolVersion]] once the handshake completes, or [[ProtocolVersion.NOT_SPECIFIED]] before/after connection. */
	@volatile private var agreedVersion: ProtocolVersion = ProtocolVersion.NOT_SPECIFIED

	/** Single-flight trampoline counter keeping pipelined [[startReceiving]] restarts iterative in $O(1)$ stack depth. */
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
			// Enforce connect timeout across stalled TCP SYN handshakes where NIO.2 AsynchronousSocketChannel.connect lacks a built-in timeout parameter.
			CompletableFuture.delayedExecutor(timeout, TimeUnit.MILLISECONDS).execute(() => {
				if !connectCompleted.get() && !promise.isCompleted then {
					connectAttemptTimedOut.set(true)
					promise.tryFailure(new TimeoutException(s"ClusterClient connect to $targetAddress timed out after ${timeout}ms"))
					close()
				}
			})
		}

		asc.connect(targetAddress, null, new CompletionHandler[Void, Null] {
			override def completed(result: Void, attachment: Null): Unit = {
				connectCompleted.set(true)
				if connectAttemptTimedOut.get() || isClosed then {
					close()
					promise.tryFailure(new TimeoutException(s"ClusterClient connect to $targetAddress aborted or timed out"))
				} else {
					val localAddr = try asc.getLocalAddress catch { case _: Throwable => new InetSocketAddress("127.0.0.1", 0) }
					val remoteAddr = try Maybe(asc.getRemoteAddress) catch { case _: Throwable => Maybe.empty }

					val transmitterContext = new PipelinedTransmitter.Context {
						override def myAddress: SocketAddress = localAddr
						override def oPeerAddress: Maybe[SocketAddress] = remoteAddr
						override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, remoteAddr)
					}
					val receiverContext = new Receiver.Context {
						override def myAddress: SocketAddress = localAddr
						override def oPeerAddress: Maybe[SocketAddress] = remoteAddr
						override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, remoteAddr)
					}

					val trans = new PipelinedTransmitter[ClusterWireMessage](
						asc,
						transmitterContext,
						capacityOfBufferInRing = config.sizeOfBuffersInRing,
						ringMaxLength = config.maxRingLengthForTransmission,
						ringMinLengthOnIdle = config.minRingLengthOnIdle,
						streamTransferBufferCapacity = config.streamTransferBufferCapacity,
						maxGatheringBuffers = config.maxGatheringBuffers
					)
					val recv = new Receiver(
						asc,
						receiverContext,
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
					trans.transmit(handshake, ProtocolVersion.OF_THIS_PROJECT, timeout, TimeUnit.MILLISECONDS) { _ => () }(using clusterWireMessageSerializer)

					recv.receive[ClusterWireMessage](ProtocolVersion.OF_THIS_PROJECT, timeout, TimeUnit.MILLISECONDS) {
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

						case other =>
							close()
							promise.tryFailure(new IOException(s"Unexpected initial message from server: $other"))
					}(using clusterWireMessageDeserializer)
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

	private def startReceiving(): Unit = {
		if receiveLoopPermits.getAndIncrement() == 0 then {
			var keepLooping = true
			while keepLooping do {
				keepLooping = false
				val r = receiver
				if r != null && isConnected then {
					try {
						r.receive[ClusterWireMessage](agreedVersion, config.receiverTimeout, TimeUnit.MILLISECONDS) {
							case resp: ClientRpcResponse =>
								val p = pendingResponses.remove(resp.correlationId.toShort)
								if p != null then p.success(resp)
								startReceiving()

							case fault: Receiver.Fault =>
								failAllPending(new IOException(s"Client connection fault: $fault"))
								close()

							case other =>
								startReceiving()
						}(using clusterWireMessageDeserializer)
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

	private def nextCorrelationId(): CorrelationId = synchronized {
		val next = lastCorrelationId.next
		lastCorrelationId = next
		next
	}

	def sendCommand(command: sdm.ClientCommand, attemptFlag: CommandAttemptFlag = FIRST_ATTEMPT): Future[sdm.ResponseToClient] = {
		if !isConnected then Future.failed(new ClosedChannelException())
		else {
			val corrId = nextCorrelationId()
			val promise = Promise[ClusterWireMessage]()
			pendingResponses.put(corrId.toShort, promise)

			val msg = SubmitClientCommand(corrId, command, attemptFlag)
			transmitter.nn.transmit(msg, agreedVersion, config.writeTimeout, TimeUnit.MILLISECONDS) { _ => () }(using clusterWireMessageSerializer)

			promise.future.map {
				case SubmitClientCommandReply(_, response) => response
				case other => throw new IllegalStateException(s"Unexpected response message: $other")
			}(using scala.concurrent.ExecutionContext.parasitic)
		}
	}

	def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[sdm.ParticipantId]): Future[ElectorateChangeResponse[sdm.ParticipantId]] = {
		if !isConnected then Future.failed(new ClosedChannelException())
		else {
			val corrId = nextCorrelationId()
			val promise = Promise[ClusterWireMessage]()
			pendingResponses.put(corrId.toShort, promise)

			val msg = SubmitElectorateChange(corrId, requestId, desiredParticipants)
			transmitter.nn.transmit(msg, agreedVersion, config.writeTimeout, TimeUnit.MILLISECONDS) { _ => () }(using clusterWireMessageSerializer)

			promise.future.map {
				case SubmitElectorateChangeReply(_, response) => response
				case other => throw new IllegalStateException(s"Unexpected response message: $other")
			}(using scala.concurrent.ExecutionContext.parasitic)
		}
	}

	private def failAllPending(exc: Throwable): Unit = {
		val iterator = pendingResponses.values().iterator()
		while iterator.hasNext do {
			iterator.next().tryFailure(exc)
		}
		pendingResponses.clear()
	}

	/** Closes this client connection non-blockingly, failing all pending RPCs and offloading socket closure and self-owned [[AsynchronousChannelGroup]] shutdown onto [[BlockingIoExecutor.Default]]. */
	def close(): Unit = {
		isClosed = true
		failAllPending(new ClosedChannelException())
		val ch = channel
		channel = null
		receiver = null
		transmitter = null
		closeChannelAndOwnedGroupAsync(ch)
	}
}
