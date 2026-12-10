package readren.consensus
package nio2

import readren.common.collections.ShortSequenceRingMap
import readren.common.{BlockingIoExecutor, Maybe}
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.{Deserializer, ProtocolVersion, Serializer}
import readren.nexus.cluster.service.ChannelOrigin
import readren.sequencer.*

import java.io.{Closeable, IOException}
import java.net.SocketAddress
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.HashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Executor, ExecutorService, Executors, RejectedExecutionException, ThreadFactory, TimeUnit, TimeoutException}
import scala.collection.mutable
import scala.util.control.NonFatal

/** Companion housing the configuration contract required by [[Nio2PooledClientTransportCdm]]. */
private[nio2] object Nio2PooledClientTransportCdm {

	/** Minimal configuration surface required by [[Nio2PooledClientTransportCdm]] from an enclosing client SDM's configuration object. */
	trait Config {
		/** Underlying NIO.2 transport, buffer-ring, protocol-version, and watchdog configuration. */
		private[nio2] def transportConfig: ClusterBridgeConfig
		/** End-to-end millisecond deadline applied to each client submission's request budget. */
		private[nio2] def requestTimeout: MilliDuration
		/** Optional per-attempt millisecond timeout capping how long an individual dispatched RPC waits before failing over. */
		private[nio2] def attemptTimeout: Maybe[MilliDuration]
		/** Initial millisecond backoff delay before the first retry round. */
		private[nio2] def initialRetryDelay: MilliDuration
		/** Maximum millisecond backoff cap between retry rounds. */
		private[nio2] def maxRetryDelay: MilliDuration
	}
}

/** Package-private mixin component definition module supplying a pooled per-participant NIO.2 TCP client transport, coarse watchdog deadline tracking, and exponential retry scheduling.\
 * Shared by [[Nio2ClusterCommandClientSdm]] and [[Nio2ClusterAdminClientSdm]], unifying [[ParticipantId]] and path-dependent [[sequencer.Capture]] types while keeping all mutable or lifecycle-scoped runtime state isolated inside the instance-scoped [[PooledClientTransport]] class (no eager trait initialization reading subclass members).\
 * Upholds both "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads": address resolution (`contactAddressOf`), socket open/connect/close, channel-group shutdown, and serialization/reception continuations all execute off `sequencer` and off NIO.2 socket threads. */
private[nio2] trait Nio2PooledClientTransportCdm extends ParticipantIdentityCdm { thisTransportCdm =>

	import Nio2ClusterBridgeCdm.extractNotDeliveredCause

	/** Scheduling sequencer confining all session state transitions, correlation tracking, coarse watchdog sweeps, retry scheduling, and [[sequencer.Capture]] completions. */
	val sequencer: SchedulingDoer

	/** Resolves the remote TCP socket address for a cluster participant.\
	 * Always invoked off [[sequencer]] on [[blockingIoExecutor]], so implementations may perform DNS or directory lookups safely.
	 * @param id the target participant's [[ParticipantId]].
	 * @return the [[SocketAddress]] used when initiating an outbound connection to `id`. */
	def contactAddressOf(id: ParticipantId): SocketAddress

	/** Executor used to offload blocking [[contactAddressOf]] lookups, socket lifecycle syscalls, and watchdog sweeps. */
	protected def blockingIoExecutor: Executor = BlockingIoExecutor.Default

	/** Transport, timeout, and retry-backoff configuration supplied by the host client SDM. */
	private[nio2] val clientConfig: Nio2PooledClientTransportCdm.Config

	/** Outbound wire request union sent over TCP sessions. */
	private[nio2] type WireRequest

	/** Domain response payload yielded by [[PooledClientTransport.dispatchAttempt]]. */
	private[nio2] type ClientAppResponse

	/** Directional wire-protocol contract for client handshakes, response decoding, and serialization/deserialization over [[WireRequest]] and [[ClientAppResponse]]. */
	private[nio2] trait TransportWireProtocol {
		/** Inbound handshake response union decoded during session establishment. */
		type WireHandshakeResponse <: Matchable
		/** Inbound steady-state wire response union decoded from established sessions. */
		type WireResponse <: Matchable

		/** Serializer encoding outbound [[WireRequest]] frames. */
		def wireRequestSerializer: Serializer[WireRequest]
		/** Deserializer decoding inbound [[WireHandshakeResponse]] frames. */
		def handshakeResponseDeserializer: Deserializer[WireHandshakeResponse]
		/** Deserializer decoding inbound steady-state [[WireResponse]] frames. */
		def wireResponseDeserializer: Deserializer[WireResponse]
		/** Constructs the wire handshake frame from supported [[ProtocolVersion]]s. */
		def buildClientHandshake(versions: Set[ProtocolVersion]): WireRequest
		/** Validates a decoded handshake frame into either a diagnostic rejection message (`Left`) or negotiated [[ProtocolVersion]] (`Right`). */
		def interpretHandshakeResponse(response: WireHandshakeResponse): Either[String, ProtocolVersion]
		/** Extracts the wire [[CorrelationId]] from a decoded steady-state [[WireResponse]] without allocating a tuple. */
		def wireResponseCorrelationId(response: WireResponse): CorrelationId
		/** Extracts the [[ClientAppResponse]] payload from a decoded steady-state [[WireResponse]] without allocating a tuple. */
		def wireResponsePayload(response: WireResponse): ClientAppResponse
	}

	/** Directional wire-protocol codecs and handshake/response adapters supplied by the host client SDM. */
	private[nio2] def transportWireProtocol: TransportWireProtocol

	/** Sequencer-confined transport tracking record and promise for a single dispatched attempt to one participant.\
	 * Host client SDMs subclass this directly to hold typed request fields (including unboxed opaque primitives) and construct outbound [[WireRequest]] frames on demand.
	 * @param deadlineTick coarse watchdog tick at or after which this attempt expires with [[TimeoutException]]. */
	private[nio2] abstract class PendingAttempt(val deadlineTick: Long) extends sequencer.Captor[ClientAppResponse] {
		/** Wire [[CorrelationId]] assigned when transmitted over an active session. */
		private[nio2] var activeCorrelationId: CorrelationId = CorrelationId.Initial
		/** Whether this attempt has already resolved, failed, or expired. */
		private[nio2] var isSettled: Boolean = false

		/** Constructs the outbound [[WireRequest]] carrying `correlationId` and this attempt's request payload. */
		private[nio2] def buildWireRequest(correlationId: CorrelationId): WireRequest
	}

	/** Short prefix used when naming self-owned client I/O and codec threads. */
	private[nio2] def clientThreadNamePrefix: String

	/** Human-readable operation prefix included in delivery failure diagnostics. */
	private[nio2] def clientOperationLabel: String

	/** Allocates the next monotonic client transport instance identifier for self-owned worker pools. */
	private[nio2] def nextClientInstanceId(): Int

	/** Returns `true` when `response` transfers ownership of out-of-line staged resources to the caller instead of closing them immediately. */
	private[nio2] def shouldRetainStagedResources(response: ClientAppResponse): Boolean = false

	/** Instantiates the background [[ExecutorService]] used by [[TransportRuntime]] for off-sequencer serialization and reception continuation offload.
	 * @param instanceId monotonic client transport identifier used for naming worker threads.
	 * @return a newly created [[ExecutorService]] dedicated to wire serialization/deserialization offload. */
	protected def newBatchCodecExecutor(instanceId: Int): ExecutorService = {
		val threadCounter = new AtomicInteger(0)
		val factory: ThreadFactory = (runnable: Runnable) => {
			val thread = new Thread(runnable, s"$clientThreadNamePrefix-codec-$instanceId-${threadCounter.incrementAndGet()}")
			thread.setDaemon(true)
			thread
		}
		Executors.newFixedThreadPool(clientConfig.transportConfig.batchCodecParallelism, factory)
	}

	/** Instantiates a client-owned fixed-pool [[AsynchronousChannelGroup]] used when `clientConfig.transportConfig.channelGroup` is [[Maybe.empty]].
	 * @param instanceId monotonic client transport identifier used for naming I/O threads.
	 * @return a newly created fixed-pool [[AsynchronousChannelGroup]]. */
	protected def newChannelGroup(instanceId: Int): AsynchronousChannelGroup = {
		val threadCounter = new AtomicInteger(0)
		val factory: ThreadFactory = (runnable: Runnable) => {
			val thread = new Thread(runnable, s"$clientThreadNamePrefix-io-$instanceId-${threadCounter.incrementAndGet()}")
			thread.setDaemon(true)
			thread
		}
		AsynchronousChannelGroup.withFixedThreadPool(clientConfig.transportConfig.channelGroupThreadCount, factory)
	}

	/** Instance-scoped NIO.2 pooled per-participant TCP transport, coarse-tick deadline tracker, and exponential retry scheduler.\
	 * Confines all mutable session maps, queues, and ring maps to a single client instance while keeping the enclosing CDM trait free of per-instance runtime state.
	 * @param isClosed thread-safe predicate returning `true` once shutdown has started on the owning client. */
	private[nio2] final class PooledClientTransport(isClosed: () => Boolean) {
		private val config: Nio2PooledClientTransportCdm.Config = thisTransportCdm.clientConfig
		private val bridgeConfig: ClusterBridgeConfig = config.transportConfig
		private val instanceId: Int = nextClientInstanceId()
		private val protocol: TransportWireProtocol = thisTransportCdm.transportWireProtocol
		private val wireRequestSerializer: Serializer[WireRequest] = protocol.wireRequestSerializer
		private val handshakeResponseDeserializer: Deserializer[protocol.WireHandshakeResponse] = protocol.handshakeResponseDeserializer
		private val wireResponseDeserializer: Deserializer[protocol.WireResponse] = protocol.wireResponseDeserializer

		/** Off-sequencer executor runtime and shared [[AsynchronousChannelGroup]] owned by this client transport instance. */
		private val transportRuntime: TransportRuntime[WireRequest] = {
			val codecExecutor = thisTransportCdm.newBatchCodecExecutor(instanceId)
			val effectiveChannelGroup =
				try bridgeConfig.channelGroup.getOrElse(thisTransportCdm.newChannelGroup(instanceId))
				catch {
					case NonFatal(exc) =>
						// Shut down the freshly created codec pool if channel-group acquisition fails so its threads are not leaked.
						codecExecutor.shutdownNow()
						throw exc
				}
			new TransportRuntime[WireRequest](
				blockingIoExecutor = thisTransportCdm.blockingIoExecutor,
				batchCodecExecutorService = codecExecutor,
				channelGroup = effectiveChannelGroup,
				ownsChannelGroup = bridgeConfig.channelGroup.isEmpty,
				bridgeConfig = bridgeConfig
			)
		}

		/** Coarse tick threshold derived from `config.requestTimeout` and [[ClusterBridgeConfig.watchdogTickInterval]]. */
		private val requestTimeoutTicks: Long =
			ConnectionWatchdog.timeoutToTicks(config.requestTimeout, bridgeConfig.watchdogTickInterval)

		// Store 0L when attemptTimeout is absent to avoid boxing Long in Maybe on every dispatch.
		/** Optional per-attempt coarse tick cap derived from `config.attemptTimeout`, or `0L` when disabled. */
		private val attemptTimeoutTicks: Long =
			config.attemptTimeout.fold(0L)(timeout => ConnectionWatchdog.timeoutToTicks(timeout, bridgeConfig.watchdogTickInterval))

		/** Coarse periodic watchdog governing handshake timeouts, steady-state socket stall sweeps, and queued/in-flight attempt expiration. */
		private val watchdog: ConnectionWatchdog = new ConnectionWatchdog(
			sequencer,
			bridgeConfig,
			transportRuntime.blockingIoExecutor,
			isClosed,
			now => expireTimedOutAttempts(now)
		)

		/** Sequencer-confined per-participant NIO.2 TCP sessions keyed by [[ParticipantId]]. */
		private val sessions: HashMap[ParticipantId, ParticipantSession] = new HashMap()

		/** Single-entry pointer-identity cache avoiding [[sessions]] hash lookups on consecutive requests to the same sticky leader. */
		private var lastSessionPeer: ParticipantId | Null = null
		private var lastSession: ParticipantSession | Null = null

		/** Schedules `action` onto [[sequencer]] unless shutdown has started, swallowing expected [[RejectedExecutionException]] races when closing concurrently.
		 * @param action thunk executed on [[sequencer]].
		 * @return `true` if `action` was accepted by [[sequencer]]; `false` if already closed or rejected during concurrent shutdown. */
		private def runOnSequencerIfOpen(action: => Unit): Boolean = {
			if isClosed() then false
			else {
				try {
					sequencer.run(action)
					true
				} catch {
					case _: RejectedExecutionException if isClosed() => false
				}
			}
		}

		/** Starts [[watchdog]] if idle and determines an end-to-end [[RequestDeadline]] encoding the expiration coarse tick for one client submission under [[Nio2PooledClientTransportCdm.Config.requestTimeout]]. */
		def determineRequestDeadline(): RequestDeadline = {
			assert(sequencer.isInSequence)
			watchdog.ensureStarted()
			RequestDeadline.fromRaw(watchdog.currentTick + requestTimeoutTicks)
		}

		/** Returns `true` once the coarse watchdog tick clock reaches or passes `deadline`.
		 * @param deadline submission deadline determined by [[determineRequestDeadline]]. */
		def isDeadlineReached(deadline: RequestDeadline): Boolean = {
			assert(sequencer.isInSequence)
			// Use signed modular difference so tick comparisons remain correct across Long wrap-around.
			(watchdog.currentTick - deadline.toRaw) >= 0L
		}

		/** Schedules an exponential [[SchedulingExtension.schedule]] delay capped by the remaining ticks in `deadline`.
		 * @param wakeUpsDone completed backoff round count used to compute exponential delay shifts.
		 * @param deadline submission deadline determined by [[determineRequestDeadline]].
		 * @param callback function executed on [[sequencer]] once the backoff delay matures.
		 * @return a [[WakeUpToken]] cancelling the scheduled delay if settled or closed beforehand. */
		def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken = {
			assert(sequencer.isInSequence)
			val remainingTicks = deadline.toRaw - watchdog.currentTick
			// Cap the shift exponent to prevent 64-bit left-shift overflow when wakeUpsDone grows large.
			val shift = math.min(wakeUpsDone, 10)
			val desiredDelay = math.min(config.maxRetryDelay, config.initialRetryDelay * (1L << shift))
			val delay =
				if remainingTicks <= 0L then 0L
				else math.min(desiredDelay, remainingTicks * bridgeConfig.watchdogTickInterval)
			var cancelled = false
			// Defer zero-delay wake-ups via sequencer.run rather than invoking callback inline so callers receive the WakeUpToken before retry dispatch.
			if delay <= 0L then {
				sequencer.run {
					if !cancelled && !isClosed() then callback()
				}
				new WakeUpToken {
					override def cancel(): Unit = cancelled = true
				}
			} else {
				val schedule = sequencer.newDelaySchedule(delay)
				sequencer.schedule(schedule) { _ =>
					if !cancelled && !isClosed() then callback()
				}
				new WakeUpToken {
					override def cancel(): Unit = {
						if !cancelled then {
							cancelled = true
							sequencer.cancel(schedule)
						}
					}
				}
			}
		}

		/** Validates shutdown state and `deadline` before allocating a [[PendingAttempt]], returning a failed [[sequencer.Capture]] if closed or expired, or [[Maybe.empty]] if dispatch may proceed.
		 * @param deadline end-to-end submission deadline determined by [[determineRequestDeadline]]. */
		def preflightFailure(deadline: RequestDeadline): Maybe[sequencer.Capture[ClientAppResponse]] = {
			assert(sequencer.isInSequence)
			if isClosed() then Maybe.some(sequencer.Failed(new ClosedChannelException()))
			else if (watchdog.currentTick - deadline.toRaw) >= 0L then {
				Maybe.some(sequencer.Failed(new TimeoutException(s"$clientOperationLabel timed out prior to dispatch")))
			} else Maybe.empty
		}

		/** Computes the effective per-attempt coarse deadline tick by clamping `attemptTimeoutTicks` against `deadline`.
		 * @param deadline end-to-end submission deadline determined by [[determineRequestDeadline]]. */
		def computeAttemptDeadline(deadline: RequestDeadline): Long = {
			val overallDeadlineTick = deadline.toRaw
			if attemptTimeoutTicks <= 0L then overallDeadlineTick
			else {
				// Clamp the per-attempt deadline against the overall request deadline using signed modular subtraction so comparisons stay valid across Long wrap-around.
				val attemptDeadline = watchdog.currentTick + attemptTimeoutTicks
				if (attemptDeadline - overallDeadlineTick) < 0L then attemptDeadline else overallDeadlineTick
			}
		}

		/** Dispatches a pre-allocated [[PendingAttempt]] over `participantId`'s [[ParticipantSession]], opening or reusing an NIO.2 TCP connection as needed.
		 * @param participantId target participant identifier.
		 * @param attempt pre-allocated attempt carrying request fields and its clamped deadline tick.
		 * @return `attempt` as a [[sequencer.Capture]] completing with [[ClientAppResponse]] or failing on transport error or timeout. */
		def dispatchAttempt(participantId: ParticipantId, attempt: PendingAttempt): sequencer.Capture[ClientAppResponse] = {
			assert(sequencer.isInSequence)
			getOrCreateSession(participantId).enqueueOrSend(attempt)
			attempt
		}

		/** Stops [[watchdog]], detaches active [[sessions]] while failing queued and in-flight captures with [[ClosedChannelException]], and delegates off-sequencer socket and executor teardown to [[TransportRuntime.shutdown]]. */
		def close(): Unit = {
			assert(sequencer.isInSequence)
			val socketsToClose = mutable.ArrayBuffer[Closeable]()
			watchdog.stopAndCollectHandshakeChannels(socketsToClose)

			val orphaned = mutable.ArrayBuffer[PendingAttempt]()
			val sessionIterator = sessions.values().iterator()
			while sessionIterator.hasNext do {
				sessionIterator.next().detachForShutdown(orphaned, socketsToClose)
			}
			sessions.clear()
			lastSessionPeer = null
			lastSession = null
			var i = 0
			while i < orphaned.length do {
				val attempt = orphaned(i)
				if !attempt.isSettled then {
					attempt.isSettled = true
					attempt.trapSync(new ClosedChannelException())
				}
				i += 1
			}
			transportRuntime.shutdown(socketsToClose)
		}

		/** Sweeps every session's [[ParticipantSession.queuedAttempts]] and [[ParticipantSession.pendingRequests]] on each [[ConnectionWatchdog]] tick, evicting expired attempts synchronously before trapping their captors on separate [[sequencer.run]] turns.
		 * @param now current coarse tick supplied by [[ConnectionWatchdog]]. */
		private def expireTimedOutAttempts(now: Long): Unit = {
			assert(sequencer.isInSequence)
			val sessionIterator = sessions.values().iterator()
			while sessionIterator.hasNext do {
				sessionIterator.next().expireTimedOut(now)
			}
		}

		private final class ActiveSessionTransport(
			override val channel: AsynchronousSocketChannel,
			val receiver: Receiver,
			val transmitter: PipelinedTransmitter[WireRequest],
			override val watchdogMonitor: ChannelIoWatchdogMonitor,
			val agreedVersion: ProtocolVersion
		) extends WatchedSocketChannel

		/** Sequencer-confined TCP connection session targeting a single cluster participant.
		 * @param peerId identifier of the remote consensus participant served by this session. */
		private final class ParticipantSession(val peerId: ParticipantId) {
			/** Established transport generation currently carrying requests for [[peerId]], or `null` when disconnected. */
			private var activeTransport: ActiveSessionTransport | Null = null
			/** Whether an outbound connect/handshake attempt is currently in progress for this session. */
			private var isConnecting: Boolean = false
			/** Active [[ConnectionWatchdog.PendingHandshake]] guard for the in-flight connect attempt, or `null` when idle or connected. */
			private var activeHandshake: watchdog.PendingHandshake | Null = null
			/** Monotonic generation counter invalidating stale callbacks from superseded connect attempts. */
			private var connectAttemptId: Int = 0
			/** FIFO queue of attempts waiting for handshake completion or queue draining to clear before transmission. */
			private val queuedAttempts: mutable.ArrayDeque[PendingAttempt] = mutable.ArrayDeque.empty
			/** Circular correlation map of in-flight transmitted attempts awaiting replies over [[activeTransport]]. */
			private val pendingRequests: ShortSequenceRingMap[PendingAttempt] =
				new ShortSequenceRingMap[PendingAttempt](initialNextKey = CorrelationId.Initial.next.toShort)

			/** Transmits `attempt` immediately if [[activeTransport]] is ready and [[queuedAttempts]] is empty; otherwise queues it and starts a connection if idle.
			 * @param attempt dispatched attempt state to send over this session. */
			def enqueueOrSend(attempt: PendingAttempt): Unit = {
				if !attempt.isSettled && !isClosed() then {
					val transport = activeTransport
					if (transport ne null) && queuedAttempts.isEmpty then {
						transmitAttemptNow(attempt, transport)
					} else {
						queuedAttempts.append(attempt)
						if transport ne null then drainQueuedAttempts()
						else if !isConnecting then startConnect()
					}
				}
			}

			/** Evicts and fails any queued or in-flight attempts whose [[PendingAttempt.deadlineTick]] has arrived at `now`.
			 * @param now current coarse tick from [[ConnectionWatchdog]]. */
			def expireTimedOut(now: Long): Unit = {
				if queuedAttempts.nonEmpty then {
					// Fast-path scan avoids allocating temporary buffers on ticks when no queued attempt has expired.
					var anyQueuedExpired = false
					var idx = 0
					while idx < queuedAttempts.length && !anyQueuedExpired do {
						if (now - queuedAttempts(idx).deadlineTick) >= 0L then anyQueuedExpired = true
						idx += 1
					}
					if anyQueuedExpired then {
						val retained = mutable.ArrayBuffer[PendingAttempt]()
						val expiredQueued = mutable.ArrayBuffer[PendingAttempt]()
						while queuedAttempts.nonEmpty do {
							val attempt = queuedAttempts.removeHead()
							if (now - attempt.deadlineTick) >= 0L then expiredQueued.addOne(attempt)
							else retained.addOne(attempt)
						}
						var rIdx = 0
						while rIdx < retained.length do {
							queuedAttempts.append(retained(rIdx))
							rIdx += 1
						}
						var eIdx = 0
						while eIdx < expiredQueued.length do {
							val attempt = expiredQueued(eIdx)
							if !attempt.isSettled then {
								attempt.isSettled = true
								// Fail expired captors on separate sequencer turns so subscriber errors cannot abort expiration of remaining attempts.
								sequencer.run {
									attempt.trapSync(new TimeoutException(s"$clientOperationLabel to $peerId timed out prior to transmission"))
								}
							}
							eIdx += 1
						}
					}
				}

				if pendingRequests.nonEmpty then {
					var expiredInFlight: mutable.ArrayBuffer[PendingAttempt] | Null = null
					pendingRequests.foreachValue { attempt =>
						if (now - attempt.deadlineTick) >= 0L then {
							if expiredInFlight eq null then expiredInFlight = new mutable.ArrayBuffer[PendingAttempt]()
							expiredInFlight.nn.addOne(attempt)
						}
					}
					if expiredInFlight ne null then {
						val toExpire = expiredInFlight.nn
						var index = 0
						while index < toExpire.length do {
							val attempt = toExpire(index)
							val corrId = attempt.activeCorrelationId
							pendingRequests.remove(corrId.toShort)
							if !attempt.isSettled then {
								attempt.isSettled = true
								sequencer.run {
									attempt.trapSync(new TimeoutException(s"$clientOperationLabel to $peerId (CorrelationId $corrId) timed out"))
								}
							}
							index += 1
						}
					}
				}
			}

			/** Cancels any active handshake, drains pending and queued attempts into `orphaned`, untracks the transport from [[watchdog]], and appends open handshake or active socket channels into `socketsToClose` for off-sequencer closure during shutdown.
			 * @param orphaned buffer collecting unreleased attempts whose captors must fail with [[ClosedChannelException]].
			 * @param socketsToClose buffer collecting socket channels to close off [[sequencer]]. */
			def detachForShutdown(
				orphaned: mutable.ArrayBuffer[PendingAttempt],
				socketsToClose: mutable.ArrayBuffer[Closeable]
			): Unit = {
				val handshake = activeHandshake
				activeHandshake = null
				if handshake ne null then {
					handshake.tryComplete()
					// Drain any channel attached concurrently on blockingIoExecutor after watchdog.stopAndCollectHandshakeChannels ran.
					val handshakeChannel = handshake.takeChannel()
					if handshakeChannel ne null then socketsToClose.addOne(handshakeChannel)
				}
				isConnecting = false
				connectAttemptId += 1
				while queuedAttempts.nonEmpty do {
					val attempt = queuedAttempts.removeHead()
					if !attempt.isSettled then orphaned.addOne(attempt)
				}
				if pendingRequests.nonEmpty then {
					val inFlight = pendingRequests.valuesToArray
					pendingRequests.clear()
					var index = 0
					while index < inFlight.length do {
						val attempt = inFlight(index)
						if !attempt.isSettled then orphaned.addOne(attempt)
						index += 1
					}
				}
				val transport = activeTransport
				activeTransport = null
				if transport ne null then {
					watchdog.untrackClientChannel(transport)
					socketsToClose.addOne(transport.channel)
				}
			}

			/** Initiates an asynchronous outbound connect and client handshake attempt guarded by [[ConnectionWatchdog.registerHandshake]] and offloaded onto [[blockingIoExecutor]]. */
			private def startConnect(): Unit = {
				isConnecting = true
				connectAttemptId += 1
				val attemptId = connectAttemptId
				val handshake = watchdog.registerHandshake(
					null,
					timeoutException => {
						runOnSequencerIfOpen {
							onConnectAttemptFailed(attemptId, timeoutException)
						}
					}
				)
				activeHandshake = handshake
				BlockingIoExecutor.executeStrictly(
					transportRuntime.blockingIoExecutor,
					() => initiateConnectAsync(attemptId, handshake)
				) { cause =>
					if handshake.tryComplete() then {
						runOnSequencerIfOpen {
							onConnectAttemptFailed(attemptId, cause)
						}
					}
				}
			}

			/** Resolves [[contactAddressOf]], opens the NIO.2 socket, initiates the TCP connect, and exchanges client handshake frames off [[sequencer]] and NIO.2 socket threads.
			 * @param attemptId connect generation identifier used to discard stale callbacks on [[sequencer]].
			 * @param handshake watchdog registration bounding total resolve, connect, and handshake duration. */
			private def initiateConnectAsync(attemptId: Int, handshake: watchdog.PendingHandshake): Unit = {
				if !isClosed() && handshake.isActive then {
					try {
						val targetAddress = contactAddressOf(peerId)
						if isClosed() then {
							handshake.tryComplete()
						} else if handshake.isActive then {
							val socketChannel = transportRuntime.openSocketChannel()
							handshake.attachChannel(socketChannel)
							// Re-check after attaching the channel to close sockets opened concurrently with shutdown or a watchdog timeout.
							if isClosed() || !handshake.isActive then {
								if isClosed() then handshake.tryComplete()
								handshake.detachChannelIfMatches(socketChannel)
								try socketChannel.close() catch { case NonFatal(_) => () }
							} else {
								socketChannel.connect(targetAddress, null, new CompletionHandler[Void, Null] {
									override def completed(result: Void, attachment: Null): Unit = {
										if isClosed() || !handshake.isActive then {
											handshake.tryComplete()
											handshake.detachChannelIfMatches(socketChannel)
											transportRuntime.closeChannelAsync(socketChannel)
										} else {
											val monitor = handshake.watchdogMonitor
											val endpoints = transportRuntime.createTransportEndpoints(socketChannel, ChannelOrigin.INITIATED, monitor)
											if !handshake.isActive then {
												transportRuntime.closeChannelAsync(socketChannel)
											} else {
												try {
													val handshakeMessage = protocol.buildClientHandshake(bridgeConfig.supportedVersions)
													endpoints.transmitter.transmit(handshakeMessage, ProtocolVersion.OF_THIS_PROJECT) {
														case PipelinedTransmitter.Delivered => ()
														case notDelivered: PipelinedTransmitter.NotDelivered =>
															val wonCompletion = handshake.tryComplete()
															handshake.detachChannelIfMatches(socketChannel)
															transportRuntime.closeChannelAsync(socketChannel)
															if wonCompletion then {
																val failureException = toFailureException(s"Handshake transmit to $peerId", notDelivered)
																runOnSequencerIfOpen(onConnectAttemptFailed(attemptId, failureException))
															}
													}(using wireRequestSerializer)

													// Reuse the handshake receiver with timeout = 0 under the coarse watchdog so any post-handshake bytes already buffered are preserved.
													endpoints.receiver.receive[protocol.WireHandshakeResponse](
														ProtocolVersion.OF_THIS_PROJECT,
														0L,
														TimeUnit.MILLISECONDS
													) { outcome =>
														outcome match {
															case fault: Receiver.Fault =>
																val wonCompletion = handshake.tryComplete()
																transportRuntime.closeChannelAsync(socketChannel)
																if wonCompletion then {
																	val faultException: Throwable = fault match {
																		case Receiver.ReceptionFailure(_, _, _, te: TimeoutException) => te
																		case other => new IOException(s"Participant $peerId handshake fault: $other")
																	}
																	runOnSequencerIfOpen {
																		onConnectAttemptFailed(attemptId, faultException)
																	}
																}

															case rawHandshake =>
																val wonCompletion = handshake.tryComplete()
																if !wonCompletion then {
																	transportRuntime.closeChannelAsync(socketChannel)
																} else {
																	protocol.interpretHandshakeResponse(rawHandshake.asInstanceOf[protocol.WireHandshakeResponse]) match {
																		case Left(rejectionMessage) =>
																			transportRuntime.closeChannelAsync(socketChannel)
																			runOnSequencerIfOpen {
																				onConnectAttemptFailed(attemptId, new IOException(s"Participant $peerId $rejectionMessage"))
																			}

																		case Right(agreedVersion) =>
																			if !bridgeConfig.supportedVersions.contains(agreedVersion) then {
																				transportRuntime.closeChannelAsync(socketChannel)
																				runOnSequencerIfOpen {
																					onConnectAttemptFailed(attemptId, new IOException(s"Participant $peerId agreed on unsupported protocol version: $agreedVersion"))
																				}
																			} else {
																				val handedOff = runOnSequencerIfOpen {
																					onHandshakeSucceeded(attemptId, socketChannel, endpoints, monitor, agreedVersion)
																				}
																				// Close the channel explicitly if sequencer handoff is rejected; handshake.tryComplete() already removed it from watchdog tracking.
																				if !handedOff then transportRuntime.closeChannelAsync(socketChannel)
																			}
																	}
																}
														}
													}(using handshakeResponseDeserializer)
												} catch {
													case NonFatal(exc) =>
														val wonCompletion = handshake.tryComplete()
														handshake.detachChannelIfMatches(socketChannel)
														transportRuntime.closeChannelAsync(socketChannel)
														if wonCompletion then runOnSequencerIfOpen(onConnectAttemptFailed(attemptId, exc))
												}
											}
										}
									}

									override def failed(exc: Throwable, attachment: Null): Unit = {
										val wonCompletion = handshake.tryComplete()
										handshake.detachChannelIfMatches(socketChannel)
										transportRuntime.closeChannelAsync(socketChannel)
										if wonCompletion then runOnSequencerIfOpen(onConnectAttemptFailed(attemptId, exc))
									}
								})
							}
						}
					} catch {
						case NonFatal(exc) =>
							val wonCompletion = handshake.tryComplete()
							val opened = handshake.takeChannel()
							if opened ne null then {
								try opened.close() catch { case NonFatal(_) => () }
							}
							if wonCompletion then runOnSequencerIfOpen(onConnectAttemptFailed(attemptId, exc))
					}
				}
			}

			/** Handles connect, handshake, or timeout failure on [[sequencer]], evicting this session and failing over all queued and pending attempts.
			 * @param attemptId connect generation that failed.
			 * @param cause exception describing the connection or handshake failure. */
			private def onConnectAttemptFailed(attemptId: Int, cause: Throwable): Unit = {
				if !isClosed() && isConnecting && attemptId == connectAttemptId then {
					isConnecting = false
					activeHandshake = null
					removeSession(peerId, this)
					failoverAllSessionAttempts(cause)
				}
			}

			/** Promotes a completed TCP connect and version-negotiated handshake to [[activeTransport]] on [[sequencer]], attaches [[watchdog]] monitoring, starts the receive loop, and drains [[queuedAttempts]].
			 * @param attemptId connect generation that succeeded.
			 * @param socketChannel connected NIO.2 socket channel.
			 * @param endpoints initialized transmitter and receiver pair bound to `socketChannel`.
			 * @param monitor socket activity monitor tracked by [[watchdog]].
			 * @param agreedVersion wire protocol version selected by the remote participant. */
			private def onHandshakeSucceeded(
				attemptId: Int,
				socketChannel: AsynchronousSocketChannel,
				endpoints: TransportEndpoints[WireRequest],
				monitor: ChannelIoWatchdogMonitor,
				agreedVersion: ProtocolVersion
			): Unit = {
				if isClosed() || !isConnecting || attemptId != connectAttemptId then {
					transportRuntime.closeChannelAsync(socketChannel)
				} else {
					isConnecting = false
					activeHandshake = null
					val transport = new ActiveSessionTransport(socketChannel, endpoints.receiver, endpoints.transmitter, monitor, agreedVersion)
					activeTransport = transport
					watchdog.trackClientChannel(transport)
					receiveNext(transport)
					drainQueuedAttempts()
				}
			}

			/** Drains non-settled entries from [[queuedAttempts]] in FIFO order while [[activeTransport]] remains open. */
			private def drainQueuedAttempts(): Unit = {
				var transport = activeTransport
				while (transport ne null) && queuedAttempts.nonEmpty && !isClosed() do {
					val attempt = queuedAttempts.removeHead()
					if !attempt.isSettled then {
						transmitAttemptNow(attempt, transport.nn)
					}
					transport = activeTransport
				}
			}

			/** Allocates a wire [[CorrelationId]] and transmits `attempt` pipelined over `transport`, failing only that attempt on non-framing codec errors (`SerializationProblem` before wire output or `ByteSourceProblem`) and faulting the transport generation on connection/stream errors.
			 * @param attempt live request attempt to transmit.
			 * @param transport active session transport generation. */
			private def transmitAttemptNow(attempt: PendingAttempt, transport: ActiveSessionTransport): Unit = {
				val correlationId = CorrelationId(pendingRequests.nextKey)
				attempt.activeCorrelationId = correlationId
				pendingRequests.putNext(attempt).foreach { stale =>
					if !stale.isSettled && !isClosed() then {
						stale.isSettled = true
						stale.trapSync(new TimeoutException(s"CorrelationId ${stale.activeCorrelationId} lapsed upon circular sequence window exhaustion"))
					}
				}

				val message = try {
					attempt.buildWireRequest(correlationId)
				} catch {
					case NonFatal(exc) =>
						failIndividualAttempt(transport, correlationId, exc)
						return
				}
				try {
					transport.transmitter.transmit(message, transport.agreedVersion) {
						case PipelinedTransmitter.Delivered => ()
						case notDelivered: PipelinedTransmitter.NotDelivered =>
							val cause = toFailureException(s"$clientOperationLabel transmit to $peerId", notDelivered)
							// Keep the pooled session alive when framing is intact: pre-transmission serialization errors emit no bytes and ByteSource errors emit an in-band abort sentinel.
							notDelivered match {
								case sp: PipelinedTransmitter.SerializationProblem if !sp.aFragmentWasTransmitted =>
									runOnSequencerIfOpen(failIndividualAttempt(transport, correlationId, cause))
								case _: PipelinedTransmitter.ByteSourceProblem =>
									runOnSequencerIfOpen(failIndividualAttempt(transport, correlationId, cause))
								case _ =>
									runOnSequencerIfOpen {
										if activeTransport eq transport then handleTransportFault(transport, cause)
									}
							}
					}(using wireRequestSerializer)
				} catch {
					case NonFatal(exc) =>
						handleTransportFault(transport, exc)
				}
			}

			/** Fails a single in-flight attempt after an isolated non-framing codec or `ByteSource` failure without tearing down the pooled session.
			 * @param transport active session transport generation carrying `correlationId`.
			 * @param correlationId wire correlation identifier of the failed attempt.
			 * @param cause exception describing the isolated serialization or source failure. */
			private def failIndividualAttempt(transport: ActiveSessionTransport, correlationId: CorrelationId, cause: Throwable): Unit = {
				if !isClosed() && (activeTransport eq transport) then {
					pendingRequests.remove(correlationId.toShort).foreach { attempt =>
						if !attempt.isSettled then {
							attempt.isSettled = true
							attempt.trapSync(cause)
						}
					}
				}
			}

			/** Posts the next asynchronous [[TransportWireProtocol.WireResponse]] receive on `transport`, dispatching matched response outcomes on [[sequencer]] and closing unneeded staged resources.
			 * @param transport active session transport generation to receive from. */
			private def receiveNext(transport: ActiveSessionTransport): Unit = {
				if !isClosed() && (activeTransport eq transport) then {
					try {
						transport.receiver.receiveWithResources[protocol.WireResponse](
							transport.agreedVersion,
							0L,
							TimeUnit.MILLISECONDS
						) { (outcome, stagedResources) =>
							outcome match {
								case fault: Receiver.Fault =>
									stagedResources.closeQuietly()
									val cause: Throwable = fault match {
										case Receiver.ReceptionFailure(_, _, _, te: TimeoutException) => te
										case other => new IOException(s"Participant $peerId connection fault: $other")
									}
									runOnSequencerIfOpen(handleTransportFault(transport, cause))

								case rawReply =>
									val wireReply = rawReply.asInstanceOf[protocol.WireResponse]
									// Extract correlationId and payload via separate accessors to avoid Tuple2 allocation and Short boxing on every reply.
									val correlationId = protocol.wireResponseCorrelationId(wireReply)
									val response = protocol.wireResponsePayload(wireReply)
									if isClosed() then {
										stagedResources.closeQuietly()
									} else {
										val handedOff = runOnSequencerIfOpen {
											// Re-check closure and transport generation on sequencer because close() flips isClosed before draining sessions.
											if isClosed() || (activeTransport ne transport) then {
												stagedResources.closeQuietly()
											} else {
												try {
													val resolved = pendingRequests.remove(correlationId.toShort)
													if resolved.isEmpty then {
														stagedResources.closeQuietly()
													} else {
														val attempt = resolved.get
														if attempt.isSettled then {
															stagedResources.closeQuietly()
														} else {
															attempt.isSettled = true
															if !shouldRetainStagedResources(response) then stagedResources.closeQuietly()
															attempt.captureSync(response)
														}
													}
												} finally {
													// Always re-arm reception in finally so a throwing synchronous subscriber cannot stall subsequent pipelined replies.
													receiveNext(transport)
												}
											}
										}
										// Release staged resources immediately if sequencer rejected the handoff during concurrent shutdown.
										if !handedOff then stagedResources.closeQuietly()
									}
							}
						}(using wireResponseDeserializer)
					} catch {
						case NonFatal(exc) =>
							handleTransportFault(transport, exc)
					}
				}
			}

			/** Tears down `transport` if it is still the active generation, removes this session from [[sessions]], and triggers failover across all queued and in-flight attempts.
			 * @param transport transport generation that experienced a fault.
			 * @param cause transport or protocol fault triggering teardown. */
			private def handleTransportFault(transport: ActiveSessionTransport, cause: Throwable): Unit = {
				if activeTransport eq transport then {
					activeTransport = null
					watchdog.untrackClientChannel(transport)
					transportRuntime.closeChannelAsync(transport.channel)
					removeSession(peerId, this)
					failoverAllSessionAttempts(cause)
				}
			}

			/** Drains both [[queuedAttempts]] and [[pendingRequests]] and traps each unsettled attempt's captor with `cause` so the upper client layer fails over.
			 * @param cause underlying session failure propagated to each orphaned attempt. */
			private def failoverAllSessionAttempts(cause: Throwable): Unit = {
				val orphaned = mutable.ArrayBuffer[PendingAttempt]()
				while queuedAttempts.nonEmpty do {
					val attempt = queuedAttempts.removeHead()
					if !attempt.isSettled then orphaned.addOne(attempt)
				}
				if pendingRequests.nonEmpty then {
					val inFlight = pendingRequests.valuesToArray
					pendingRequests.clear()
					var index = 0
					while index < inFlight.length do {
						val attempt = inFlight(index)
						if !attempt.isSettled then orphaned.addOne(attempt)
						index += 1
					}
				}
				var index = 0
				while index < orphaned.length do {
					val attempt = orphaned(index)
					if !attempt.isSettled && !isClosed() then {
						attempt.isSettled = true
						attempt.trapSync(cause)
					}
					index += 1
				}
			}
		}

		/** Evicts `session` from [[sessions]] and invalidates the single-entry sticky cache if it references `session`. */
		private def removeSession(peerId: ParticipantId, session: ParticipantSession): Unit = {
			sessions.remove(peerId, session)
			// Invalidate by session identity so an evicted session is never reused even if cached under a distinct equal ParticipantId instance.
			if lastSession eq session then {
				lastSessionPeer = null
				lastSession = null
			}
		}

		/** Returns the existing [[ParticipantSession]] for `peerId` or creates and stores a new session on [[sequencer]].
		 * @param peerId target participant identifier.
		 * @return the [[ParticipantSession]] bound to `peerId`. */
		private def getOrCreateSession(peerId: ParticipantId): ParticipantSession = {
			// Fast-path by reference identity for consecutive requests targeting the same cached sticky leader.
			val cachedSession = lastSession
			if (cachedSession ne null) && (lastSessionPeer eq peerId) then cachedSession
			else {
				val existing = sessions.get(peerId)
				val resolved =
					if existing ne null then existing
					else {
						val created = new ParticipantSession(peerId)
						sessions.put(peerId, created)
						created
					}
				lastSessionPeer = peerId
				lastSession = resolved
				resolved
			}
		}

		/** Maps a [[PipelinedTransmitter.NotDelivered]] report into a [[Throwable]], preserving [[TimeoutException]] directly for upstream diagnostics.
		 * @param operation human-readable description of the failed transmit step.
		 * @param report failure report supplied by [[PipelinedTransmitter]].
		 * @return exception describing the delivery failure. */
		private def toFailureException(operation: String, report: PipelinedTransmitter.NotDelivered): Throwable = {
			extractNotDeliveredCause(report) match {
				case te: TimeoutException => te
				case cause => new IOException(s"$operation failed: $report", cause)
			}
		}
	}
}
