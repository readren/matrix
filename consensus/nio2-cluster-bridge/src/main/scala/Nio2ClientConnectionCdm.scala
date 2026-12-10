package readren.consensus
package nio2

import readren.consensus.protocol.GracefullyReleased
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*

import java.io.Closeable
import java.nio.channels.{AsynchronousSocketChannel, ClosedChannelException}
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.util.{Success, Try}
import scala.util.control.NonFatal

/** Mixin component definition module providing inbound client session tracking and command dispatch for [[Nio2ClusterBridgeCdm]]. */
private[nio2] trait Nio2ClientConnectionCdm { thisCdm: Nio2ClusterBridgeCdm =>

	import wireProtocol.{*, given}

	/** Sequencer-confined owner of active inbound [[ClientConnection]] sessions, watchdog registration, and shutdown detachment.
	 * @param watchdog watchdog tracking client read/write stall timeouts.
	 * @param transportRuntime runtime providing async channel closure if registration races with shutdown.
	 * @param isBridgeClosed predicate returning `true` once the owning bridge has begun shutting down.
	 * @param currentParticipantInboundPort accessor returning the currently bound [[ParticipantInboundPort]] or `null` when unbound. */
	private[nio2] final class ClientRegistry(
		watchdog: ConnectionWatchdog,
		transportRuntime: TransportRuntime[ClusterWireMessage],
		isBridgeClosed: () => Boolean,
		currentParticipantInboundPort: () => ParticipantInboundPort | Null
	) {
		/** Active inbound client connections tracked for orderly teardown on [[Nio2ClusterBridge.close]]. */
		private val clientConnections: mutable.Set[ClientConnection] = mutable.Set.empty

		/** Registers an accepted client connection and arms its inbound command/electorate-change reception loop. */
		def registerAccepted(
			socketChannel: AsynchronousSocketChannel,
			endpoints: TransportEndpoints[ClusterWireMessage],
			watchdogMonitor: ChannelIoWatchdogMonitor,
			agreedVersion: ProtocolVersion
		): Unit = {
			assert(sequencer.isInSequence)
			if isBridgeClosed() then {
				transportRuntime.closeChannelAsync(socketChannel)
			} else {
				watchdog.ensureStarted()
				val client = new ClientConnection(
					socketChannel,
					endpoints.receiver,
					endpoints.transmitter,
					watchdogMonitor,
					agreedVersion,
					watchdog,
					transportRuntime,
					isBridgeClosed,
					currentParticipantInboundPort,
					remove
				)
				clientConnections.add(client)
				watchdog.trackClientChannel(client)
				client.startReceiving()
			}
		}

		/** Unregisters a closed [[ClientConnection]] from the active client set. */
		private def remove(client: ClientConnection): Unit = clientConnections.remove(client)

		/** Detaches all active client connections, appends their sockets to `socketsToClose`, and clears [[clientConnections]]. */
		def detachAllForShutdown(socketsToClose: mutable.ArrayBuffer[Closeable]): Unit = {
			for client <- clientConnections.toArray do {
				socketsToClose.addOne(client.detachForShutdown())
			}
			clientConnections.clear()
		}
	}

	/** Active inbound client TCP connection handling [[ClusterWireSchema.SubmitClientCommand]] and [[ClusterWireSchema.SubmitElectorateChange]] requests on [[sequencer]].
	 * @param channel the underlying NIO.2 [[AsynchronousSocketChannel]] for this client session.
	 * @param receiver the single-flight [[Receiver]] reading inbound client requests.
	 * @param transmitter the pipelined [[PipelinedTransmitter]] sending replies back to the client.
	 * @param watchdogMonitor the connection-scoped [[ChannelIoWatchdogMonitor]] reporting physical socket read/write activity.
	 * @param agreedVersion the [[ProtocolVersion]] negotiated with the client during handshake.
	 * @param watchdog coarse watchdog tracking client read/write stall timeouts.
	 * @param transportRuntime runtime providing async channel closure.
	 * @param isBridgeClosed predicate returning `true` once the owning bridge has begun shutting down.
	 * @param currentParticipantInboundPort accessor returning the currently bound [[ParticipantInboundPort]] or `null` when unbound.
	 * @param onClosed callback invoked on [[sequencer]] when this client connection closes to remove it from [[ClientRegistry]]. */
	private final class ClientConnection(
		override val channel: AsynchronousSocketChannel,
		receiver: Receiver,
		transmitter: PipelinedTransmitter[ClusterWireMessage],
		override val watchdogMonitor: ChannelIoWatchdogMonitor,
		agreedVersion: ProtocolVersion,
		watchdog: ConnectionWatchdog,
		transportRuntime: TransportRuntime[ClusterWireMessage],
		isBridgeClosed: () => Boolean,
		currentParticipantInboundPort: () => ParticipantInboundPort | Null,
		onClosed: ClientConnection => Unit
	) extends WatchedSocketChannel {
		/** `true` while this client connection remains open and tracked for inbound request reception. */
		private var isConnected: Boolean = true
		/** Number of dispatched client RPCs whose response [[sequencer.Capture]] has not yet completed. */
		private var inFlightRequestCount: Int = 0
		/** `true` when inbound reception was paused upon reaching [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]] and must resume when an in-flight request completes. */
		private var receptionPaused: Boolean = false

		/** Re-arms single-flight reception when [[inFlightRequestCount]] is below [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]], or marks [[receptionPaused]] to apply TCP backpressure. */
		private def armNextReceiveIfPermitted(): Unit = {
			if isConnected && !isBridgeClosed() then {
				if inFlightRequestCount < bridgeConfig.maxInFlightClientRequestsPerConnection then {
					receptionPaused = false
					startReceiving()
				} else {
					receptionPaused = true
				}
			}
		}

		/** Accounts for completion of one in-flight client RPC and resumes paused reception when capacity frees up. */
		private def onRequestCompleted(): Unit = {
			if inFlightRequestCount > 0 then inFlightRequestCount -= 1
			if receptionPaused && isConnected && !isBridgeClosed() && inFlightRequestCount < bridgeConfig.maxInFlightClientRequestsPerConnection then {
				receptionPaused = false
				startReceiving()
			}
		}

		/** Dispatches one client RPC to the currently bound [[ParticipantInboundPort]] under [[inFlightRequestCount]] accounting, transmits the reply on success, enforces [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]] backpressure, and closes `stagedResources` when the request is rejected or abandoned prior to adoption. */
		private inline def dispatchClientRpc[R](
			requestName: String,
			corrId: CorrelationId,
			stagedResources: Receiver.StagedResources,
			inline invokeParticipantInboundPort: ParticipantInboundPort => sequencer.Capture[R],
			inline buildReply: R => ClusterWireMessage
		): Unit = {
			if !isConnected || isBridgeClosed() then stagedResources.closeQuietly()
			else {
				var handedToParticipantInboundPort = false
				var accountedCompleted = false
				try {
					val participantInboundPort = currentParticipantInboundPort()
					if participantInboundPort == null then stagedResources.closeQuietly()
					else {
						inFlightRequestCount += 1
						handedToParticipantInboundPort = true
						val cap = invokeParticipantInboundPort(participantInboundPort)
						cap.triggerSyncCallbacks(
							res => {
								if !accountedCompleted then {
									accountedCompleted = true
									onRequestCompleted()
								}
								if isConnected && !isBridgeClosed() then {
									transmitter.transmit(buildReply(res), agreedVersion) {
										case PipelinedTransmitter.Delivered => ()
										case notDelivered: PipelinedTransmitter.NotDelivered =>
											scribe.debug(s"Client connection failed to deliver $requestName reply (corrId=$corrId): $notDelivered")
									}(using clusterWireMessageSerializer)
								}
							},
							cause => {
								stagedResources.closeQuietly()
								if !accountedCompleted then {
									accountedCompleted = true
									onRequestCompleted()
								}
								cause match {
									case _: GracefullyReleased | _: ClosedChannelException =>
										scribe.debug(s"Inbound client $requestName (corrId=$corrId) aborted: ${cause.getMessage}", cause)
									case other =>
										scribe.warn(s"Inbound client $requestName (corrId=$corrId) failed without reply.", other)
								}
							}
						)
					}
				} catch {
					case NonFatal(e) =>
						stagedResources.closeQuietly()
						if handedToParticipantInboundPort && !accountedCompleted then {
							accountedCompleted = true
							if inFlightRequestCount > 0 then inFlightRequestCount -= 1
						}
						throw e
				} finally {
					armNextReceiveIfPermitted()
				}
			}
		}

		/** Arms single-flight reception on [[receiver]] with `timeout = 0` under the coarse watchdog for client RPC requests and tears down the connection on [[Receiver.Fault]]. */
		def startReceiving(): Unit = {
			if isConnected && !isBridgeClosed() then {
				receiver.receiveWithResources[ClientRpcRequest](
					agreedVersion,
					0L,
					TimeUnit.MILLISECONDS
				) { (outcome, stagedResources) =>
					outcome match {
						case SubmitClientCommand(corrId, command, attemptFlag) =>
							sequencer.run {
								dispatchClientRpc(
									"SubmitClientCommand",
									corrId,
									stagedResources,
									_.onCommandFromClient(command, attemptFlag),
									res => SubmitClientCommandReply(corrId, res)
								)
							}

						case SubmitElectorateChange(corrId, reqId, desiredSet) =>
							sequencer.run {
								dispatchClientRpc(
									"SubmitElectorateChange",
									corrId,
									stagedResources,
									_.requestElectorateChange(reqId, desiredSet),
									res => SubmitElectorateChangeReply(corrId, res)
								)
							}

						case fault: Receiver.Fault =>
							sequencer.run {
								close()
							}
					}
				}(using clientRpcRequestDeserializer)
			}
		}

		/** Detaches this client connection from watchdog tracking for ordered teardown during [[Nio2ClusterBridge.close]]. */
		def detachForShutdown(): Closeable = {
			isConnected = false
			watchdog.untrackClientChannel(this)
			channel
		}

		/** Marks the client connection disconnected, notifies [[onClosed]], detaches from [[ConnectionWatchdog]], and offloads closing its [[AsynchronousSocketChannel]] onto [[TransportRuntime.blockingIoExecutor]]. */
		private def close(): Unit = {
			isConnected = false
			onClosed(this)
			watchdog.untrackClientChannel(this)
			transportRuntime.closeChannelAsync(channel)
		}
	}
}
