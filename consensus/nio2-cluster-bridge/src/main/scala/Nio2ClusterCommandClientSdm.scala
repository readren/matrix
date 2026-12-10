package readren.consensus
package nio2

import readren.common.Maybe
import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.{Deserializer, ProtocolVersion, Serializer}
import readren.sequencer.*

import java.net.SocketAddress
import java.util.concurrent.atomic.AtomicInteger

object Nio2ClusterCommandClientSdm {
	/** Configuration governing [[Nio2ClusterCommandClientSdm]] NIO.2 transport framing, timeouts, and retry backoff.
	 * @param transportConfig underlying [[ClusterBridgeConfig]] governing buffer rings, protocol versions, and socket timeouts.
	 * @param commandTimeout end-to-end millisecond deadline applied to each [[ClusterCommandClientSdm.ClusterCommandClient.submit]] call across redirects, failover, and retry rounds.
	 * @param initialRetryDelay initial millisecond delay before starting a new retry round after all known participants reject or fail a command.
	 * @param maxRetryDelay maximum millisecond backoff cap between full retry rounds.
	 * @param attemptTimeout optional per-attempt millisecond timeout capping how long an individual dispatched RPC waits before failing over; defaults to [[Maybe.empty]] (bounded by `commandTimeout` and socket watchdog timeouts). */
	final case class Config(
		override val transportConfig: ClusterBridgeConfig = ClusterBridgeConfig.Default,
		commandTimeout: MilliDuration = 10000L,
		override val initialRetryDelay: MilliDuration = 25L,
		override val maxRetryDelay: MilliDuration = 500L,
		override val attemptTimeout: Maybe[MilliDuration] = Maybe.empty
	) extends Nio2PooledClientTransportCdm.Config {
		require(commandTimeout > 0L, s"commandTimeout must be positive, got $commandTimeout")
		require(initialRetryDelay > 0L, s"initialRetryDelay must be positive, got $initialRetryDelay")
		require(maxRetryDelay >= initialRetryDelay, s"maxRetryDelay ($maxRetryDelay) must be at least initialRetryDelay ($initialRetryDelay)")
		attemptTimeout.foreach { timeout =>
			require(timeout > 0L, s"attemptTimeout must be positive, got $timeout")
		}

		override private[nio2] def requestTimeout: MilliDuration = commandTimeout
	}

	object Config {
		/** Default configuration for [[Nio2ClusterCommandClientSdm]] with balanced timeouts and exponential retry backoff. */
		val Default: Config = Config()
	}

	/** Monotonic counter distinguishing self-owned thread pools across NIO.2 command client instances. */
	private val nextClientInstanceId: AtomicInteger = new AtomicInteger(0)
}

/** NIO.2 partial implementation of [[ClusterCommandClientSdm]] built directly over the 3-codec [[CommandClientWireProtocolCdm]] without depending on a server-side [[Nio2ClusterBridgeCdm]].\
 * Upholds both "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads": DNS or directory resolution ([[contactAddressOf]]), socket open/connect/close, channel-group shutdown, and serialization/reception continuations all execute off [[sequencer]] and off NIO.2 socket threads.\
 * Enforces attempt deadlines via coarse watchdog sweeps over queued and in-flight correlation slots, and routes inter-round retry backoffs through [[SchedulingExtension.schedule]]. */
trait Nio2ClusterCommandClientSdm extends ClusterCommandClientSdm, CommandClientWireProtocolCdm, Nio2PooledClientTransportCdm {

	/** Scheduling sequencer confining all routing state transitions, correlation tracking, retry backoffs, and returned [[sequencer.Capture]] completions. */
	override val sequencer: SchedulingDoer

	/** Transport, deadline, and backoff configuration governing client instances created under this module. */
	override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config.Default

	/** Resolves the remote TCP socket address for a cluster participant.\
	 * Always invoked off [[sequencer]] on the blocking I/O executor, so implementations may perform DNS or directory lookups safely.
	 * @param id the target participant's [[ParticipantId]].
	 * @return the [[SocketAddress]] used when initiating an outbound connection to `id`. */
	override def contactAddressOf(id: ParticipantId): SocketAddress

	override private[nio2] type WireRequest = wireProtocol.CommandClientRequest
	override private[nio2] type ClientAppResponse = ResponseToClient

	override private[nio2] lazy val transportWireProtocol: TransportWireProtocol = new TransportWireProtocol {
		override type WireHandshakeResponse = wireProtocol.HandshakeResponse
		override type WireResponse = wireProtocol.CommandClientResponse

		override def wireRequestSerializer: Serializer[WireRequest] = wireProtocol.commandClientRequestSerializer
		override def handshakeResponseDeserializer: Deserializer[WireHandshakeResponse] = wireProtocol.handshakeResponseDeserializer
		override def wireResponseDeserializer: Deserializer[WireResponse] = wireProtocol.commandClientResponseDeserializer
		override def buildClientHandshake(versions: Set[ProtocolVersion]): WireRequest = wireProtocol.ClientHandshake(versions)
		override def interpretHandshakeResponse(response: WireHandshakeResponse): Either[String, ProtocolVersion] = response match {
			case wireProtocol.HandshakeAck(_, agreedVersion, _) => Right(agreedVersion)
			case wireProtocol.HandshakeReject(reason) => Left(s"rejected handshake: $reason")
		}
		override def wireResponseCorrelationId(response: WireResponse): CorrelationId = response match {
			case wireProtocol.SubmitClientCommandReply(correlationId, _) => correlationId
		}
		override def wireResponsePayload(response: WireResponse): ClientAppResponse = response match {
			case wireProtocol.SubmitClientCommandReply(_, resp) => resp
		}
	}

	/** Command-specific [[PendingAttempt]] storing `command` and unboxed `attemptFlag` directly to avoid intermediate tuple packing and boxing. */
	private final class PendingCommandAttempt(
		command: ClientCommand,
		attemptFlag: CommandAttemptFlag,
		deadlineTick: Long
	) extends PendingAttempt(deadlineTick) {
		override private[nio2] def buildWireRequest(correlationId: CorrelationId): WireRequest =
			wireProtocol.SubmitClientCommand(correlationId, command, attemptFlag)
	}

	override private[nio2] def clientThreadNamePrefix: String = "nio2-cmd-client"
	override private[nio2] def clientOperationLabel: String = "Client command"
	override private[nio2] def nextClientInstanceId(): Int = Nio2ClusterCommandClientSdm.nextClientInstanceId.incrementAndGet()

	override private[nio2] def shouldRetainStagedResources(response: ClientAppResponse): Boolean = response match {
		// Only Processed delivers a StateMachineResponse that may own out-of-line staged resources; RedirectTo and Unable carry only routing hints.
		case _: Processed => true
		case _ => false
	}

	/** Creates the NIO.2 [[ClusterCommandClientSdm.CommandClientTransport]] instance backing a single [[ClusterCommandClientSdm.ClusterCommandClient]].
	 * @param isClosed thread-safe predicate returning `true` once shutdown has started on the owning client.
	 * @return a newly initialized [[Nio2CommandClientTransport]]. */
	override protected def newCommandClientTransport(isClosed: () => Boolean): CommandClientTransport =
		new Nio2CommandClientTransport(isClosed)

	/** Thin adapter exposing [[Nio2PooledClientTransportCdm.PooledClientTransport]] through [[ClusterCommandClientSdm.CommandClientTransport]].
	 * @param isClosed thread-safe predicate indicating whether the owning client has begun closing. */
	private final class Nio2CommandClientTransport(isClosed: () => Boolean) extends CommandClientTransport {
		private val pooledTransport = new PooledClientTransport(isClosed)

		override def determineRequestDeadline(command: ClientCommand): RequestDeadline = pooledTransport.determineRequestDeadline()

		override def isDeadlineReached(deadline: RequestDeadline): Boolean = pooledTransport.isDeadlineReached(deadline)

		override def sendCommand(
			participantId: ParticipantId,
			command: ClientCommand,
			attemptFlag: CommandAttemptFlag,
			deadline: RequestDeadline
		): sequencer.Capture[ResponseToClient] = {
			val failure = pooledTransport.preflightFailure(deadline)
			if failure.isDefined then failure.get
			else {
				val attempt = new PendingCommandAttempt(command, attemptFlag, pooledTransport.computeAttemptDeadline(deadline))
				pooledTransport.dispatchAttempt(participantId, attempt)
			}
		}

		override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken =
			pooledTransport.scheduleBackoff(wakeUpsDone, deadline, callback)

		override def close(): Unit = pooledTransport.close()
	}
}
