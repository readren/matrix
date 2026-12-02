package readren.consensus
package nio2

import readren.common.{BlockingIoExecutor, Maybe}
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.ChannelOrigin

import java.io.IOException
import java.net.SocketAddress
import java.nio.channels.{AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{TimeUnit, TimeoutException}
import scala.util.Try
import scala.util.control.NonFatal

/** Mixin component definition module providing server socket acceptance, inbound/outbound handshake incubation, protocol negotiation, and simultaneous-connect tie-breaking for [[Nio2ClusterBridgeCdm]]. */
private[nio2] trait Nio2ConnectionEstablishmentCdm { thisCdm: Nio2ClusterBridgeCdm =>

	import wireProtocol.{*, given}
	import ConnectionWatchdog.HandshakeActive
	import Nio2ClusterBridgeCdm.*

	/** Selects the highest mutually supported [[ProtocolVersion]] according to [[ProtocolVersion.newerFirstOrdering]]. */
	private def determineAgreedVersion(peerVersions: Set[ProtocolVersion]): Maybe[ProtocolVersion] = {
		var best: Maybe[ProtocolVersion] = Maybe.empty
		for v <- bridgeConfig.supportedVersions do {
			if peerVersions.contains(v) && (best.isEmpty || ProtocolVersion.newerFirstOrdering.lt(v, best.get)) then {
				best = Maybe.some(v)
			}
		}
		best
	}

	/** Coordinates server socket acceptance, inbound peer/client handshake incubation, outbound peer connection initiation, and deterministic simultaneous-connect tie-breaking.
	 * @param boundParticipantId the [[ParticipantId]] of the local consensus participant served by the bridge.
	 * @param transportRuntime runtime owning executors, [[AsynchronousChannelGroup]], and endpoint construction.
	 * @param watchdog coarse watchdog monitoring handshake timeouts and steady-state socket stalls.
	 * @param peerRegistry canonical peer connection registry updated on handshake completion or connect failure.
	 * @param clientRegistry active client session registry populated on accepted client handshakes.
	 * @param isBridgeClosed predicate returning `true` once the owning bridge has begun shutting down. */
	private[nio2] final class ConnectionEstablishment(
		boundParticipantId: ParticipantId,
		transportRuntime: TransportRuntime[ClusterWireMessage],
		watchdog: ConnectionWatchdog,
		peerRegistry: PeerRegistry,
		clientRegistry: ClientRegistry,
		isBridgeClosed: () => Boolean
	) {
		/** Active listening server socket channel opened by [[startAccepting]], or `null` before start or after [[stopServerChannel]]. */
		private val serverChannelRef: AtomicReference[AsynchronousServerSocketChannel | Null] = new AtomicReference(null)

		/** Opens the server socket channel on [[localBindAddress]] bound to [[TransportRuntime.channelGroup]] (if not already started) and begins accepting inbound peer and client connections. */
		def startAccepting(): Unit = {
			if serverChannelRef.get() == null then {
				val ssc = AsynchronousServerSocketChannel.open(transportRuntime.channelGroup).bind(localBindAddress)
				if serverChannelRef.compareAndSet(null, ssc) then {
					sequencer.run {
						watchdog.ensureStarted()
					}
					acceptNext(ssc)
				} else {
					try ssc.close() catch { case NonFatal(_) => () }
				}
			}
		}

		/** Returns the actual bound local [[SocketAddress]] of the active server channel, falling back to [[localBindAddress]] if not open. */
		def localAddress: SocketAddress = {
			val ch = serverChannelRef.get()
			if ch != null && ch.isOpen then ch.getLocalAddress else localBindAddress
		}

		/** Atomically detaches and returns the active listening server channel (or `null` if none) during bridge shutdown. */
		def stopServerChannel(): AsynchronousServerSocketChannel | Null = serverChannelRef.getAndSet(null)

		/** Posts the next asynchronous [[AsynchronousServerSocketChannel.accept]] on `ssc` and hands accepted sockets to [[incubateAcceptedChannel]]. */
		private def acceptNext(ssc: AsynchronousServerSocketChannel): Unit = {
			if !isBridgeClosed() && ssc.isOpen then {
				ssc.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(socketChannel: AsynchronousSocketChannel, attachment: Null): Unit = {
						// Re-arm accept before handshake incubation so slow peers do not block other incoming connections.
						acceptNext(ssc)
						incubateAcceptedChannel(socketChannel)
					}

					override def failed(exc: Throwable, attachment: Null): Unit = {
						if !isBridgeClosed() && ssc.isOpen then {
							acceptNext(ssc)
						}
					}
				})
			}
		}

		/** Creates a [[PipelinedTransmitter]] and [[Receiver]] for an accepted TCP socket, performs the initial peer or client version handshake under the coarse watchdog, and hands the same endpoints to [[hatchAcceptedPeer]] or [[ClientRegistry.registerAccepted]]. */
		private def incubateAcceptedChannel(socketChannel: AsynchronousSocketChannel): Unit = {
			val handshake = watchdog.registerHandshake(socketChannel, _ => ())
			val monitor = handshake.watchdogMonitor
			val endpoints = transportRuntime.createTransportEndpoints(socketChannel, ChannelOrigin.ACCEPTED, monitor)
			if isBridgeClosed() && handshake.tryComplete() then {
				transportRuntime.closeChannelAsync(socketChannel)
			} else if isBridgeClosed() || handshake.state.get() != HandshakeActive then {
				if handshake.tryComplete() then transportRuntime.closeChannelAsync(socketChannel)
			} else {
				// Reuse the handshake Receiver and PipelinedTransmitter directly with timeout = 0 under the coarse watchdog so bytes already buffered after handshake are preserved.
				try {
					endpoints.receiver.receive[ClusterWireMessage](
						ProtocolVersion.OF_THIS_PROJECT,
						0L,
						TimeUnit.MILLISECONDS
					) {
						case PeerHandshake(remotePeerId, remoteVersions, remoteMaxInboundControlBytes) =>
							if !handshake.tryComplete() then {
								transportRuntime.closeChannelAsync(socketChannel)
							} else {
								val agreedOpt = determineAgreedVersion(remoteVersions)
								if agreedOpt.isEmpty then {
									endpoints.transmitter.transmit(
										HandshakeReject(s"Incompatible protocol version(s): $remoteVersions"),
										ProtocolVersion.OF_THIS_PROJECT
									) { _ =>
										transportRuntime.closeChannelAsync(socketChannel)
									}(using clusterWireMessageSerializer)
								} else {
									val agreedVersion = agreedOpt.get
									val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
									endpoints.transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
									sequencer.run {
										hatchAcceptedPeer(remotePeerId, socketChannel, endpoints, monitor, agreedVersion, remoteMaxInboundControlBytes)
									}
								}
							}

						case ClientHandshake(clientVersions) =>
							if !handshake.tryComplete() then {
								transportRuntime.closeChannelAsync(socketChannel)
							} else {
								val agreedOpt = determineAgreedVersion(clientVersions)
								if agreedOpt.isEmpty then {
									endpoints.transmitter.transmit(
										HandshakeReject(s"Incompatible protocol version(s): $clientVersions"),
										ProtocolVersion.OF_THIS_PROJECT
									) { _ =>
										transportRuntime.closeChannelAsync(socketChannel)
									}(using clusterWireMessageSerializer)
								} else {
									val agreedVersion = agreedOpt.get
									val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
									endpoints.transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
									sequencer.run {
										clientRegistry.registerAccepted(socketChannel, endpoints, monitor, agreedVersion)
									}
								}
							}

						case fault: Receiver.Fault =>
							handshake.tryComplete()
							transportRuntime.closeChannelAsync(socketChannel)

						case other: ClusterWireMessage =>
							handshake.tryComplete()
							closeInboundRequestResourcesQuietly(other)
							transportRuntime.closeChannelAsync(socketChannel)
					}(using clusterWireMessageDeserializer)
				} catch {
					case NonFatal(_) =>
						if handshake.tryComplete() then transportRuntime.closeChannelAsync(socketChannel)
				}
			}
		}

		/** Attaches an accepted peer channel to the canonical [[PeerConnection]] for `remotePeerId` via [[attachPeerWithTieBreaking]]. */
		private def hatchAcceptedPeer(
			remotePeerId: ParticipantId,
			socketChannel: AsynchronousSocketChannel,
			endpoints: TransportEndpoints[ClusterWireMessage],
			watchdogMonitor: ChannelIoWatchdogMonitor,
			agreedVersion: ProtocolVersion,
			remoteMaxInboundControlBytes: Int
		): Unit = {
			assert(sequencer.isInSequence)
			if isBridgeClosed() then {
				transportRuntime.closeChannelAsync(socketChannel)
			} else {
				watchdog.ensureStarted()
				val conn = peerRegistry.getOrCreate(remotePeerId)
				attachPeerWithTieBreaking(remotePeerId, conn, socketChannel, endpoints, watchdogMonitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.ACCEPTED)
			}
		}

		/** Resolves simultaneous-connect tie-breaking when `conn` already has an active transport, attaching the winning socket and closing the loser. */
		private def attachPeerWithTieBreaking(
			peerId: ParticipantId,
			conn: PeerConnection,
			socketChannel: AsynchronousSocketChannel,
			endpoints: TransportEndpoints[ClusterWireMessage],
			watchdogMonitor: ChannelIoWatchdogMonitor,
			agreedVersion: ProtocolVersion,
			remoteMaxInboundControlBytes: Int,
			origin: ChannelOrigin
		): Unit = {
			assert(sequencer.isInSequence)
			val shouldAttach = if conn.isConnected then {
				// Total-order tie-breaker: when boundParticipantId > peerId, the accepted channel wins so both peers retain the exact same socket.
				val cmp = participantIdComparator.compare(boundParticipantId, peerId)
				origin match {
					case ChannelOrigin.ACCEPTED => cmp > 0
					case ChannelOrigin.INITIATED => cmp <= 0
				}
			} else {
				true
			}
			if shouldAttach then {
				val transport = conn.attach(socketChannel, endpoints.receiver, endpoints.transmitter, watchdogMonitor, agreedVersion, remoteMaxInboundControlBytes, origin)
				peerRegistry.rememberParticipant(peerId)
				conn.startReceiving(transport)
			} else {
				transportRuntime.closeChannelAsync(socketChannel)
				if origin == ChannelOrigin.INITIATED then {
					conn.isConnecting = false
					conn.drainOutboundBacklog()
				}
			}
		}

		/** Pre-registers a [[ConnectionWatchdog.PendingHandshake]] on [[sequencer]] before dispatching TCP resolution, channel opening, and connection initiation onto [[TransportRuntime.blockingIoExecutor]] so even hanging DNS lookups expire under `connectTimeout`. */
		def startOutboundConnect(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int): Unit = {
			assert(sequencer.isInSequence)
			if isBridgeClosed() then {
				peerRegistry.remove(peerId, conn)
				conn.failAllPending(new ClosedChannelException())
			} else {
				watchdog.ensureStarted()
				conn.isConnecting = true
				val handshake = watchdog.registerHandshake(
					null,
					timeoutExc => {
						sequencer.run {
							if !isBridgeClosed() then peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, timeoutExc)
						}
					}
				)
				BlockingIoExecutor.executeStrictly(
					transportRuntime.blockingIoExecutor,
					() => initiateOutboundConnectAsync(peerId, conn, connectAttemptId, handshake)
				) { cause =>
					// Outbound connection initiation is forward-progress I/O: do not bypass a rejecting blockingIoExecutor; clean up the pending handshake and fail queued requests immediately on sequencer.
					if handshake.tryComplete() then {
						peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, cause)
					}
				}
			}
		}

		/** Resolves [[contactAddressOf]], opens the client [[AsynchronousSocketChannel]] on [[TransportRuntime.channelGroup]], and initiates non-blocking connect and handshake off [[sequencer]]. */
		private def initiateOutboundConnectAsync(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int, handshake: watchdog.PendingHandshake): Unit = {
			if !isBridgeClosed() && handshake.state.get() == HandshakeActive then {
				try {
					val targetAddress = contactAddressOf(peerId)
					if isBridgeClosed() then {
						if handshake.tryComplete() then {
							sequencer.run {
								peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
							}
						}
					} else if handshake.state.get() != HandshakeActive then {
						// Watchdog already expired during DNS lookup in contactAddressOf and triggered handshake.onTimeout.
						()
					} else {
						val clientChannel = AsynchronousSocketChannel.open(transportRuntime.channelGroup)
						handshake.channelRef.set(clientChannel)
						// Double-check state AFTER publishing clientChannel into channelRef so a concurrent sweep cannot miss closing it.
						if isBridgeClosed() then {
							handshake.tryComplete()
							handshake.channelRef.compareAndSet(clientChannel, null)
							try clientChannel.close() catch { case NonFatal(_) => () }
							sequencer.run {
								peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
							}
						} else if handshake.state.get() != HandshakeActive then {
							handshake.channelRef.compareAndSet(clientChannel, null)
							try clientChannel.close() catch { case NonFatal(_) => () }
						} else {
							clientChannel.connect(targetAddress, null, new CompletionHandler[Void, Null] {
								override def completed(result: Void, attachment: Null): Unit = {
									if isBridgeClosed() || handshake.state.get() != HandshakeActive then {
										handshake.tryComplete()
										handshake.channelRef.compareAndSet(clientChannel, null)
										transportRuntime.closeChannelAsync(clientChannel)
										if isBridgeClosed() then {
											sequencer.run {
												peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
											}
										}
									} else {
										val monitor = handshake.watchdogMonitor
										val endpoints = transportRuntime.createTransportEndpoints(clientChannel, ChannelOrigin.INITIATED, monitor)
										if handshake.state.get() != HandshakeActive then {
											transportRuntime.closeChannelAsync(clientChannel)
										} else {
											try {
												val handshakeMessage = PeerHandshake(boundParticipantId, bridgeConfig.supportedVersions, bridgeConfig.localReceiverControlCapacity)
												endpoints.transmitter.transmit(handshakeMessage, ProtocolVersion.OF_THIS_PROJECT) {
													case PipelinedTransmitter.Delivered => ()
													case notDelivered: PipelinedTransmitter.NotDelivered =>
														val wonCompletion = handshake.tryComplete()
														handshake.channelRef.compareAndSet(clientChannel, null)
														transportRuntime.closeChannelAsync(clientChannel)
														if wonCompletion then {
															val cause = extractNotDeliveredCause(notDelivered)
															val failureExc: Throwable = cause match {
																case te: TimeoutException => te
																case other => new IOException(s"Failed to transmit outbound handshake to $peerId: $notDelivered", other)
															}
															sequencer.run {
																peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, failureExc)
															}
														}
												}(using clusterWireMessageSerializer)

												// Reuse the handshake Receiver and PipelinedTransmitter directly with timeout = 0 under the coarse watchdog.
												endpoints.receiver.receive[ClusterWireMessage](
													ProtocolVersion.OF_THIS_PROJECT,
													0L,
													TimeUnit.MILLISECONDS
												) {
													case HandshakeAck(_, agreedVersion, remoteMaxInboundControlBytes) =>
														if !handshake.tryComplete() then {
															transportRuntime.closeChannelAsync(clientChannel)
														} else if !bridgeConfig.supportedVersions.contains(agreedVersion) then {
															transportRuntime.closeChannelAsync(clientChannel)
															sequencer.run {
																peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId agreed on unsupported protocol version: $agreedVersion"))
															}
														} else {
															sequencer.run {
																if isBridgeClosed() then {
																	transportRuntime.closeChannelAsync(clientChannel)
																	conn.isConnecting = false
																	peerRegistry.remove(peerId, conn)
																	conn.failAllPending(new ClosedChannelException())
																} else {
																	attachPeerWithTieBreaking(peerId, conn, clientChannel, endpoints, monitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.INITIATED)
																}
															}
														}

													case HandshakeReject(reason) =>
														val wonCompletion = handshake.tryComplete()
														transportRuntime.closeChannelAsync(clientChannel)
														if wonCompletion then {
															sequencer.run {
																peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId rejected handshake: $reason"))
															}
														}

													case fault: Receiver.Fault =>
														val wonCompletion = handshake.tryComplete()
														transportRuntime.closeChannelAsync(clientChannel)
														if wonCompletion then {
															val faultExc: Throwable = fault match {
																case Receiver.ReceptionFailure(_, _, _, te: TimeoutException) => te
																case other => new IOException(s"Peer $peerId connection fault during handshake: $other")
															}
															sequencer.run {
																peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, faultExc)
															}
														}

													case other: ClusterWireMessage =>
														val wonCompletion = handshake.tryComplete()
														closeInboundRequestResourcesQuietly(other)
														transportRuntime.closeChannelAsync(clientChannel)
														if wonCompletion then {
															sequencer.run {
																peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId sent unexpected initial message: $other"))
															}
														}
												}(using clusterWireMessageDeserializer)
											} catch {
												case NonFatal(exc) =>
													val wonCompletion = handshake.tryComplete()
													handshake.channelRef.compareAndSet(clientChannel, null)
													transportRuntime.closeChannelAsync(clientChannel)
													if wonCompletion then {
														sequencer.run {
															peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
														}
													}
											}
										}
									}
								}

								override def failed(exc: Throwable, attachment: Null): Unit = {
									val wonCompletion = handshake.tryComplete()
									handshake.channelRef.compareAndSet(clientChannel, null)
									transportRuntime.closeChannelAsync(clientChannel)
									if wonCompletion then {
										sequencer.run {
											peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
										}
									}
								}
							})
						}
					}
				} catch {
					case NonFatal(exc) =>
						val wonCompletion = handshake.tryComplete()
						val opened = handshake.channelRef.getAndSet(null)
						if opened ne null then {
							try opened.close() catch { case NonFatal(_) => () }
						}
						if wonCompletion then {
							sequencer.run {
								peerRegistry.failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
							}
						}
				}
			}
		}
	}
}
