package readren.consensus
package nio2

import readren.common.Maybe
import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.{Deserializer, ProtocolVersion, Serializer}
import readren.sequencer.*

import java.net.SocketAddress
import java.util.concurrent.atomic.AtomicInteger

object Nio2ClusterAdminClientSdm {
	/** Configuration governing [[Nio2ClusterAdminClientSdm]] NIO.2 transport framing, request deadlines, and retry backoff.
	 * @param transportConfig underlying [[ClusterBridgeConfig]] governing buffer rings, protocol versions, and socket timeouts.
	 * @param requestTimeout end-to-end millisecond deadline applied to each [[ClusterAdminClientSdm.ClusterAdminClient.requestElectorateChange]] call across redirects, failover, and reconciliation retries.
	 * @param initialRetryDelay initial millisecond delay before starting a new retry round after all known participants fail or return non-terminal responses.
	 * @param maxRetryDelay maximum millisecond backoff cap between full retry rounds.
	 * @param attemptTimeout optional per-attempt millisecond timeout capping how long an individual dispatched RPC waits before failing over; defaults to [[Maybe.empty]] (bounded by `requestTimeout` and socket watchdog timeouts). */
	final case class Config(
		override val transportConfig: ClusterBridgeConfig = ClusterBridgeConfig.Default,
		override val requestTimeout: MilliDuration = 15000L,
		override val initialRetryDelay: MilliDuration = 25L,
		override val maxRetryDelay: MilliDuration = 500L,
		override val attemptTimeout: Maybe[MilliDuration] = Maybe.empty
	) extends Nio2PooledClientTransportCdm.Config {
		require(requestTimeout > 0L, s"requestTimeout must be positive, got $requestTimeout")
		require(initialRetryDelay > 0L, s"initialRetryDelay must be positive, got $initialRetryDelay")
		require(maxRetryDelay >= initialRetryDelay, s"maxRetryDelay ($maxRetryDelay) must be at least initialRetryDelay ($initialRetryDelay)")
		attemptTimeout.foreach { timeout =>
			require(timeout > 0L, s"attemptTimeout must be positive, got $timeout")
		}
	}

	object Config {
		/** Default configuration for [[Nio2ClusterAdminClientSdm]] with balanced timeouts and exponential retry backoff. */
		val Default: Config = Config()
	}

	/** Monotonic counter distinguishing self-owned thread pools across NIO.2 administrative client instances. */
	private val nextClientInstanceId: AtomicInteger = new AtomicInteger(0)
}

/** NIO.2 partial implementation of [[ClusterAdminClientSdm]] built directly over the 2-codec [[AdminClientWireProtocolCdm]] without depending on application command/response types or server-side [[Nio2ClusterBridgeCdm]].\
 * Upholds both "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads": DNS or directory resolution ([[contactAddressOf]]), socket open/connect/close, channel-group shutdown, and serialization/reception continuations all execute off [[sequencer]] and off NIO.2 socket threads.\
 * Enforces attempt deadlines via coarse watchdog sweeps over queued and in-flight correlation slots, and routes inter-round retry backoffs through [[SchedulingExtension.schedule]]. */
trait Nio2ClusterAdminClientSdm extends ClusterAdminClientSdm, AdminClientWireProtocolCdm, Nio2PooledClientTransportCdm {

	/** Scheduling sequencer confining all electorate-change routing state transitions, correlation tracking, retry backoffs, and returned [[sequencer.Capture]] completions. */
	override val sequencer: SchedulingDoer

	/** Transport, deadline, and backoff configuration governing administrative client instances created under this module. */
	override val clientConfig: Nio2ClusterAdminClientSdm.Config = Nio2ClusterAdminClientSdm.Config.Default

	/** Resolves the remote TCP socket address for a cluster participant.\
	 * Always invoked off [[sequencer]] on the blocking I/O executor, so implementations may perform DNS or directory lookups safely.
	 * @param id the target participant's [[ParticipantId]].
	 * @return the [[SocketAddress]] used when initiating an outbound connection to `id`. */
	override def contactAddressOf(id: ParticipantId): SocketAddress

	override private[nio2] type WireRequest = wireProtocol.AdminClientRequest
	override private[nio2] type ClientAppResponse = ElectorateChangeResponse[ParticipantId]

	override private[nio2] lazy val transportWireProtocol: TransportWireProtocol = new TransportWireProtocol {
		override type WireHandshakeResponse = wireProtocol.HandshakeResponse
		override type WireResponse = wireProtocol.AdminClientResponse

		override def wireRequestSerializer: Serializer[WireRequest] = wireProtocol.adminClientRequestSerializer
		override def handshakeResponseDeserializer: Deserializer[WireHandshakeResponse] = wireProtocol.handshakeResponseDeserializer
		override def wireResponseDeserializer: Deserializer[WireResponse] = wireProtocol.adminClientResponseDeserializer
		override def buildClientHandshake(versions: Set[ProtocolVersion]): WireRequest = wireProtocol.ClientHandshake(versions)
		override def interpretHandshakeResponse(response: WireHandshakeResponse): Either[String, ProtocolVersion] = response match {
			case wireProtocol.HandshakeAck(_, agreedVersion, _) => Right(agreedVersion)
			case wireProtocol.HandshakeReject(reason) => Left(s"rejected handshake: $reason")
		}
		override def wireResponseCorrelationId(response: WireResponse): CorrelationId = response match {
			case wireProtocol.SubmitElectorateChangeReply(correlationId, _) => correlationId
		}
		override def wireResponsePayload(response: WireResponse): ClientAppResponse = response match {
			case wireProtocol.SubmitElectorateChangeReply(_, resp) => resp
		}
	}

	/** Administrative [[PendingAttempt]] storing `requestId` and `desiredParticipants` directly to avoid intermediate tuple packing. */
	private final class PendingAdminAttempt(
		requestId: ElectorateChangeRequestId,
		desiredParticipants: Set[ParticipantId],
		deadlineTick: Long
	) extends PendingAttempt(deadlineTick) {
		override private[nio2] def buildWireRequest(correlationId: CorrelationId): WireRequest =
			wireProtocol.SubmitElectorateChange(correlationId, requestId, desiredParticipants)
	}

	override private[nio2] def clientThreadNamePrefix: String = "nio2-admin-client"
	override private[nio2] def clientOperationLabel: String = "Electorate change"
	override private[nio2] def nextClientInstanceId(): Int = Nio2ClusterAdminClientSdm.nextClientInstanceId.incrementAndGet()

	/** Creates the NIO.2 [[ClusterAdminClientSdm.AdminClientTransport]] instance backing a single [[ClusterAdminClientSdm.ClusterAdminClient]].
	 * @param isClosed thread-safe predicate returning `true` once shutdown has started on the owning client.
	 * @return a newly initialized [[Nio2AdminClientTransport]]. */
	override protected def newAdminClientTransport(isClosed: () => Boolean): AdminClientTransport =
		new Nio2AdminClientTransport(isClosed)

	/** Thin adapter exposing [[Nio2PooledClientTransportCdm.PooledClientTransport]] through [[ClusterAdminClientSdm.AdminClientTransport]].
	 * @param isClosed thread-safe predicate indicating whether the owning administrative client has begun closing. */
	private final class Nio2AdminClientTransport(isClosed: () => Boolean) extends AdminClientTransport {
		private val pooledTransport = new PooledClientTransport(isClosed)

		override def determineRequestDeadline(): RequestDeadline = pooledTransport.determineRequestDeadline()

		override def isDeadlineReached(deadline: RequestDeadline): Boolean = pooledTransport.isDeadlineReached(deadline)

		override def sendElectorateChange(
			participantId: ParticipantId,
			requestId: ElectorateChangeRequestId,
			desiredParticipants: Set[ParticipantId],
			deadline: RequestDeadline
		): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
			val failure = pooledTransport.preflightFailure(deadline)
			if failure.isDefined then failure.get
			else {
				val attempt = new PendingAdminAttempt(requestId, desiredParticipants, pooledTransport.computeAttemptDeadline(deadline))
				pooledTransport.dispatchAttempt(participantId, attempt)
			}
		}

		override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken =
			pooledTransport.scheduleBackoff(wakeUpsDone, deadline, callback)

		override def close(): Unit = pooledTransport.close()
	}
}
