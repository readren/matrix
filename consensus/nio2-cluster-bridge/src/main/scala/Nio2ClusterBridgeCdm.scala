package readren.consensus
package nio2

import readren.common.{ByteSource, ChunkedBufferByteSource, Maybe}
import readren.consensus.ConsensusClusterBridgeCdm
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.*

import java.io.IOException
import java.net.{InetSocketAddress, SocketAddress}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ExecutorService, Executors, ThreadFactory, TimeUnit, TimeoutException}
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.compiletime.deferred
import scala.reflect.ClassTag
import scala.util.Try
import scala.util.control.NonFatal

/** Component definition module implementing [[ConsensusClusterBridgeCdm]] over Java NIO.2 TCP channels.
 * Coordinates peer and client handshakes, single-threaded [[sequencer]]-confined RPC state, adaptive record-batch encoding, and out-of-line [[ByteSource]] streaming via [[PipelinedTransmitter]] and [[Receiver]]. */
trait Nio2ClusterBridgeCdm extends ConsensusClusterBridgeCdm { thisCdm =>

	override val sequencer: SchedulingDoer

	given participantIdSerializer: Serializer[ParticipantId] = deferred
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred
	given clientCommandSerializer: Serializer[ClientCommand] = deferred
	given clientCommandDeserializer: Deserializer[ClientCommand] = deferred
	given stateMachineResponseSerializer: Serializer[StateMachineResponse] = deferred
	given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = deferred

	/** Resolves the remote TCP socket address for a peer participant.
	 * @param id the target peer's [[ParticipantId]].
	 * @return the [[SocketAddress]] used when initiating an outbound connection to `id`. */
	def contactAddressOf(id: ParticipantId): SocketAddress

	/** Local TCP socket address to which the bridge's listening server channel binds when started. */
	def localBindAddress: SocketAddress

	/** Transport, timeout, buffer-ring, and batch-encoding configuration governing this bridge instance. */
	val bridgeConfig: ClusterBridgeConfig = ClusterBridgeConfig.Default

	/** Wire protocol definitions, discriminators, and derived codecs bound to this component definition module's domain types. */
	val wireProtocol: ClusterWireProtocol[thisCdm.type] = new ClusterWireProtocol[thisCdm.type](thisCdm)
	import wireProtocol.{*, given}

	/** Instantiates the background [[ExecutorService]] used by [[Nio2ClusterBridge]] to encode and decode record batches off the [[sequencer]] thread.
	 * Subclasses or test harnesses may override this factory to inject custom executors or deterministic scheduling.
	 * @param participantId the identifier of the participant owning the bridge instance.
	 * @return a newly created [[ExecutorService]] configured for batch codec work.*/
	protected def newBatchCodecExecutor(participantId: ParticipantId): ExecutorService = {
		val threadCounter = new AtomicInteger(0)
		val factory: ThreadFactory = (runnable: Runnable) => {
			val thread = new Thread(runnable, s"nio2-bridge-batch-codec-$participantId-${threadCounter.incrementAndGet()}")
			thread.setDaemon(true)
			thread
		}
		Executors.newFixedThreadPool(bridgeConfig.batchCodecParallelism, factory)
	}

	/** NIO.2 implementation of [[ClusterBridge]] bound to a single local participant.
	 * Accepts inbound peer and client connections, initiates outbound peer connections on demand, and routes all consensus RPCs on [[sequencer]].
	 * @param boundParticipantId the [[ParticipantId]] of the local consensus participant served by this bridge.*/
	class Nio2ClusterBridge(override val boundParticipantId: ParticipantId) extends thisCdm.ClusterBridge { thisBridge =>

		/** In-flight outbound RPC promise paired with its timeout schedule and socket generation.
		 * @param correlationId the 16-bit circular identifier matching the outbound request to its wire reply.
		 * @param timeoutSchedule the [[SchedulingDoer.Schedule]] handle cancelled upon reply, failure, or connection teardown.*/
		private final class PendingRpc[R](
			val correlationId: CorrelationId,
			val timeoutSchedule: sequencer.Schedule
		) extends sequencer.Captor[R] {
			// Tracks the connectionGeneration on which this RPC actually entered PipelinedTransmitter.transmit,
			// so tie-breaking supersession fails only requests transmitted on the replaced socket and preserves queued slots.
			var transmittedOnGeneration: Int = 0
		}

		/** FIFO slot in [[PeerConnection.outboundBacklog]] representing a pending outbound consensus RPC awaiting connection, async batch encoding, or head-of-line draining.
		 * @param correlationId the [[CorrelationId]] assigned to the pending RPC.
		 * @param records the raw consensus records to encode (empty for prepared non-batch RPCs).
		 * @param requestedStrategy the normalized [[RecordBatchEncodingStrategy]] chosen for this batch.
		 * @param snapshotOrNull non-null only for [[ClusterWireProtocol.InstallSnapshot]] requests so envelope sizing can measure [[SnapshotData]] without opening its payload stream.
		 * @param buildMessage factory assembling the final [[ClusterWireProtocol.ConsensusRpcRequest]] once its [[RecordBatch]] is ready.*/
		private final class OutboundSlot(
			val correlationId: CorrelationId,
			val records: IArray[Record],
			val requestedStrategy: RecordBatchEncodingStrategy,
			val snapshotOrNull: SnapshotData[ParticipantId] | Null,
			val buildMessage: RecordBatch => ConsensusRpcRequest
		) {
			var preparedMessage: ConsensusRpcRequest | Null = null
			var encodedBatch: EncodedRecordBatch | Null = null
			var encodingFailure: Throwable | Null = null
			var encodingStarted: Boolean = false
			var isAbandoned: Boolean = false
		}

		/** Sequencer-confined envelope byte-length measurer for [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]], replacing static headroom heuristics.
		 * Derives fixed non-batch envelope sizes by serializing dummy [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]] instances, and overrides [[Serializer.Writer.putByteSource]] to encode only the [[Long]] size VLQ without opening or reading [[SnapshotByteSource]] payload channels.*/
		private object envelopeMeasurer extends Serializer.Writer(new RecyclableIdentityIntMap()) {
			// Worst-case unused tail bytes per circular ring buffer when Serializer.Writer wraps to the next buffer for a contiguous primitive write.
			private inline val MaxPrimitiveAlignmentLoss = Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION - 1

			private val scratchBuffer = ByteBuffer.allocate(64)
			private val snapshotValueOrReference: ValueOrReferenceTest[SnapshotData[ParticipantId]] =
				ValueOrReferenceTest.whenReference[SnapshotData[ParticipantId]]
			private var countedBytes: Long = 0L
			private var currentVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT

			// Empty-chunk EncodedRecordBatch whose declared byteLength is Int.MaxValue so serialization writes the worst-case batch-length VLQ with zero payload bytes.
			private val dummyMaxLengthInlineBatch: RecordBatch =
				RecordBatch.EncodedInline(new EncodedRecordBatch(IArray.empty, Int.MaxValue.toLong, ProtocolVersion.OF_THIS_PROJECT))
			private val dummySnapshot: SnapshotData[ParticipantId] = SnapshotData[ParticipantId](
				lastIncludedRecordIndex = 0L,
				lastIncludedRecordTerm = PRE_INIT,
				latestElectorateChange = SoleElectorateChange[ParticipantId](PRE_INIT, "", PRE_INIT, Set.empty, Set.empty),
				latestElectorateChangeIndex = 0L,
				stateMachineSnapshot = new ChunkedBufferByteSource(IArray.empty, 0L)
			)
			private val dummyAppendRecords: ClusterWireMessage =
				new AppendRecords(CorrelationId.Initial, PRE_INIT, 0L, PRE_INIT, dummyMaxLengthInlineBatch, 0L, PRE_INIT)
			private val dummyInstallSnapshot: ClusterWireMessage =
				new InstallSnapshot(CorrelationId.Initial, PRE_INIT, dummySnapshot, dummyMaxLengthInlineBatch, 0L, PRE_INIT)

			private var measuredVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
			private var appendRecordsNonBatchBytes: Long = 0L
			private var installSnapshotFixedNonBatchBytes: Long = 0L
			measureAndCacheEnvelopeConstants(measuredVersion)

			override def governingVersion: ProtocolVersion = currentVersion

			override def position: Int = math.min(Int.MaxValue.toLong, countedBytes + scratchBuffer.position().toLong).toInt

			override protected def getBuffer(minimumRemaining: Int): ByteBuffer = {
				if scratchBuffer.remaining() < minimumRemaining then {
					countedBytes += scratchBuffer.position().toLong
					scratchBuffer.clear()
				}
				scratchBuffer
			}

			override def putByteSource(source: ByteSource): Unit = {
				val size = source.size
				if size < 0 then throw new Serializer.SerializationException(position, s"ByteSource size cannot be negative ($size)")
				putUnsignedLongVlq(size)
			}

			private def countSerializedBytes(version: ProtocolVersion)(encode: => Unit): Long = {
				resetDeduplication()
				scratchBuffer.clear()
				countedBytes = 0L
				currentVersion = version
				encode
				countedBytes + scratchBuffer.position().toLong
			}

			private def measureAndCacheEnvelopeConstants(version: ProtocolVersion): Unit = {
				appendRecordsNonBatchBytes = countSerializedBytes(version) {
					clusterWireMessageSerializer.serialize(dummyAppendRecords, this)
				}
				val dummySnapshotBytes = countSerializedBytes(version) {
					this.write(dummySnapshot)(using snapshotDataSerializer[ParticipantId], snapshotValueOrReference)
				}
				val dummyInstallSnapshotBytes = countSerializedBytes(version) {
					clusterWireMessageSerializer.serialize(dummyInstallSnapshot, this)
				}
				installSnapshotFixedNonBatchBytes = dummyInstallSnapshotBytes - dummySnapshotBytes
				measuredVersion = version
			}

			private def withAlignmentSlack(nonBatchBytes: Long): Int = {
				val usablePerBuffer = math.max(1, bridgeConfig.sizeOfBuffersInRing - MaxPrimitiveAlignmentLoss).toLong
				// Add 2 extra boundary margins: one for initial unaligned ring offset and one for the final batch/sentinel boundary.
				val crossedBoundaries = nonBatchBytes / usablePerBuffer + 2L
				val total = nonBatchBytes + crossedBoundaries * MaxPrimitiveAlignmentLoss.toLong
				math.min(Int.MaxValue.toLong, total).toInt
			}

			/** Measures the worst-case control-package byte footprint of all non-batch fields (plus ring-buffer alignment slack) for an [[ClusterWireProtocol.AppendRecords]] or [[ClusterWireProtocol.InstallSnapshot]] message.
			 * @param snapshotOrNull the [[SnapshotData]] for [[ClusterWireProtocol.InstallSnapshot]], or `null` for [[ClusterWireProtocol.AppendRecords]].
			 * @param version the negotiated [[ProtocolVersion]] governing serialization on the target connection.
			 * @return the conservative envelope byte count subtracted from the peer's inline control-package capacity.*/
			def measureEnvelopeBytes(snapshotOrNull: SnapshotData[ParticipantId] | Null, version: ProtocolVersion): Int = {
				if version != measuredVersion then {
					measureAndCacheEnvelopeConstants(version)
				}
				if snapshotOrNull eq null then withAlignmentSlack(appendRecordsNonBatchBytes)
				else {
					val snapshotMetaBytes = countSerializedBytes(version) {
						this.write(snapshotOrNull)(using snapshotDataSerializer[ParticipantId], snapshotValueOrReference)
					}
					withAlignmentSlack(installSnapshotFixedNonBatchBytes + snapshotMetaBytes)
				}
			}
		}

		private var boundDelegate: thisBridge.Delegate | Null = null
		private var serverChannel: AsynchronousServerSocketChannel | Null = null
		@volatile private var isClosed: Boolean = false

		private val batchCodecExecutor: ExecutorService = newBatchCodecExecutor(boundParticipantId)

		private var memorizedProbableParticipants: ListSet[ParticipantId] = ListSet.empty
		private val peerConnections: mutable.Map[ParticipantId, PeerConnection] = mutable.Map.empty
		private val clientConnections: mutable.Set[ClientConnection] = mutable.Set.empty

		override def getOtherProbableParticipants: ListSet[ParticipantId] = memorizedProbableParticipants

		override def setBound(delegate: thisBridge.Delegate): Unit = {
			boundDelegate = delegate
		}

		override def removeBound(): Unit = {
			boundDelegate = null
		}

		override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
			val activePeers = change match {
				case sole: SoleElectorateChange[ParticipantId] => sole.activeParticipants
				case joint: JointElectorateChange[ParticipantId] => joint.activeParticipants
			}
			for peer <- activePeers if peer != boundParticipantId do {
				memorizedProbableParticipants = memorizedProbableParticipants + peer
			}
		}

		override def onQuiesced(motive: Try[String]): Unit = close()

		override def requestWakeUp(reason: WakeUpReason, wakeUpsDone: Int, callback: () => Unit): WakeUpToken = {
			val baseDelay = reason match {
				case WakeUpReason.QuiescenceAuthorizationRetry => bridgeConfig.quiescenceAuthorizationRetryDelay
				// Exponential backoff for unreachable followers, capped at 2^5x and 5 seconds to bound discovery/catch-up latency.
				case WakeUpReason.UnreachableFollowersRetry => math.min(bridgeConfig.unreachableFollowersRetryDelay * (1L << math.min(wakeUpsDone, 5)), 5000L)
				case WakeUpReason.RetirementDriveRetry => bridgeConfig.retirementDriveRetryDelay
				case WakeUpReason.ReplicationLoopRetry => bridgeConfig.replicationLoopRetryDelay
			}
			val schedule = sequencer.newDelaySchedule(baseDelay)
			sequencer.schedule(schedule) { _ =>
				callback()
			}
			new WakeUpToken {
				override def cancel(): Unit = sequencer.cancel(schedule)
			}
		}

		/** Opens the server socket channel on [[localBindAddress]] (if not already started) and begins accepting inbound peer and client connections. */
		def start(): Unit = {
			if serverChannel == null then {
				val ssc = AsynchronousServerSocketChannel.open().bind(localBindAddress)
				serverChannel = ssc
				acceptNext(ssc)
			}
		}

		/** Returns the actual bound local [[SocketAddress]] of the active server channel (useful when [[localBindAddress]] uses ephemeral port `0`), falling back to [[localBindAddress]] if not open. */
		def localAddress: SocketAddress = {
			val ch = serverChannel
			if ch != null && ch.isOpen then ch.getLocalAddress else localBindAddress
		}

		/** Stops accepting new connections, closes the server socket immediately, and schedules orderly teardown of all peer/client connections and the batch codec executor on [[sequencer]]. */
		def close(): Unit = {
			isClosed = true
			if serverChannel != null then {
				try serverChannel.close() catch { case _: Throwable => () }
				serverChannel = null
			}
			// Teardown mutates connection maps and fails pending Captors, so it must execute on sequencer rather than the caller's thread.
			sequencer.run {
				for (_, conn) <- peerConnections do {
					conn.close()
				}
				peerConnections.clear()
				for client <- clientConnections do {
					client.close()
				}
				clientConnections.clear()
				memorizedProbableParticipants = ListSet.empty
				batchCodecExecutor.shutdown()
			}
		}

		/** Posts the next asynchronous [[AsynchronousServerSocketChannel.accept]] on `ssc` and hands accepted sockets to [[incubateAcceptedChannel]]. */
		private def acceptNext(ssc: AsynchronousServerSocketChannel): Unit = {
			if !isClosed && ssc.isOpen then {
				ssc.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(socketChannel: AsynchronousSocketChannel, attachment: Null): Unit = {
						// Re-arm accept before handshake incubation so slow peers do not block other incoming connections.
						acceptNext(ssc)
						incubateAcceptedChannel(socketChannel)
					}

					override def failed(exc: Throwable, attachment: Null): Unit = {
						if !isClosed && ssc.isOpen then {
							acceptNext(ssc)
						}
					}
				})
			}
		}

		/** Selects the highest mutually supported [[ProtocolVersion]] according to [[ProtocolVersion.newerFirstOrdering]]. */
		private def determineAgreedVersion(peerVersions: Set[ProtocolVersion]): Option[ProtocolVersion] = {
			bridgeConfig.supportedVersions.intersect(peerVersions).minOption(using ProtocolVersion.newerFirstOrdering)
		}

		/** Quietly closes any staged batch or snapshot [[ByteSource]] resources carried by an unexpected inbound request message. */
		private def closeInboundRequestResourcesQuietly(message: ClusterWireMessage): Unit = {
			message match {
				case AppendRecords(_, _, _, _, RecordBatch.EncodedOutOfLine(source), _, _) =>
					try source.close() catch { case NonFatal(_) => () }
				case InstallSnapshot(_, _, snapshot, batch, _, _) =>
					batch match {
						case RecordBatch.EncodedOutOfLine(source) =>
							try source.close() catch { case NonFatal(_) => () }
						case _ => ()
					}
					try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
				case _ => ()
			}
		}

		/** Creates a [[PipelinedTransmitter]] and [[Receiver]] for an accepted TCP socket, performs the initial peer or client version handshake, and hands the same [[Receiver]]/[[PipelinedTransmitter]] pair to [[hatchAcceptedPeer]] or [[hatchAcceptedClient]]. */
		private def incubateAcceptedChannel(socketChannel: AsynchronousSocketChannel): Unit = {
			val localAddr = try socketChannel.getLocalAddress catch { case _: Throwable => new InetSocketAddress("127.0.0.1", 0) }
			val remoteAddr = try Maybe(socketChannel.getRemoteAddress) catch { case _: Throwable => Maybe.empty }

			val transmitterContext = new PipelinedTransmitter.Context {
				override def myAddress: SocketAddress = localAddr
				override def oPeerAddress: Maybe[SocketAddress] = remoteAddr
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, remoteAddr)
			}
			val receiverContext = new Receiver.Context {
				override def myAddress: SocketAddress = localAddr
				override def oPeerAddress: Maybe[SocketAddress] = remoteAddr
				override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, remoteAddr)
			}

			val transmitter = new PipelinedTransmitter[ClusterWireMessage](
				socketChannel,
				transmitterContext,
				capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
				ringMaxLength = bridgeConfig.maxRingLengthForTransmission,
				ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
				streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
				maxGatheringBuffers = bridgeConfig.maxGatheringBuffers
			)
			val receiver = new Receiver(
				socketChannel,
				receiverContext,
				capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
				ringMaxLength = bridgeConfig.maxRingLengthForReception,
				ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
				allocationLimits = bridgeConfig.allocationLimits,
				byteSinkAllocator = bridgeConfig.inboundStagingAllocator,
				streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity
			)

			// Reuse the handshake Receiver and PipelinedTransmitter directly so bytes already buffered in DualEndedCircularStorage after the handshake are not lost.
			receiver.receive[ClusterWireMessage](
				ProtocolVersion.OF_THIS_PROJECT,
				bridgeConfig.connectTimeout,
				TimeUnit.MILLISECONDS
			) {
				case PeerHandshake(remotePeerId, remoteVersions, remoteMaxInboundControlBytes) =>
					determineAgreedVersion(remoteVersions) match {
						case None =>
							transmitter.transmit(
								HandshakeReject(s"Incompatible protocol version(s): $remoteVersions"),
								ProtocolVersion.OF_THIS_PROJECT
							) { _ =>
								try socketChannel.close() catch { case _: Throwable => () }
							}(using clusterWireMessageSerializer)
						case Some(agreedVersion) =>
							val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
							transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
							sequencer.run {
								hatchAcceptedPeer(remotePeerId, socketChannel, receiver, transmitter, agreedVersion, remoteMaxInboundControlBytes)
							}
					}

				case ClientHandshake(clientVersions) =>
					determineAgreedVersion(clientVersions) match {
						case None =>
							transmitter.transmit(
								HandshakeReject(s"Incompatible protocol version(s): $clientVersions"),
								ProtocolVersion.OF_THIS_PROJECT
							) { _ =>
								try socketChannel.close() catch { case _: Throwable => () }
							}(using clusterWireMessageSerializer)
						case Some(agreedVersion) =>
							val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
							transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
							sequencer.run {
								hatchAcceptedClient(socketChannel, receiver, transmitter, agreedVersion)
							}
					}

				case fault: Receiver.Fault =>
					try socketChannel.close() catch { case _: Throwable => () }

				case other: ClusterWireMessage =>
					closeInboundRequestResourcesQuietly(other)
					try socketChannel.close() catch { case _: Throwable => () }
			}(using clusterWireMessageDeserializer)
		}

		/** Attaches an accepted peer channel to the canonical [[PeerConnection]] for `remotePeerId`, applying deterministic simultaneous-connect tie-breaking if a connection is already active. */
		private def hatchAcceptedPeer(
			remotePeerId: ParticipantId,
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage],
			agreedVersion: ProtocolVersion,
			remoteMaxInboundControlBytes: Int
		): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				try socketChannel.close() catch { case _: Throwable => () }
			} else {
				val conn = getOrCreatePeerConnection(remotePeerId)
				if conn.isConnected then {
					// Total-order tie-breaker: when boundParticipantId > remotePeerId, the accepted channel wins so both peers retain the exact same socket.
					val cmp = participantIdComparator.compare(boundParticipantId, remotePeerId)
					if cmp > 0 then {
						conn.attach(socketChannel, receiver, transmitter, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.ACCEPTED)
						memorizedProbableParticipants = memorizedProbableParticipants + remotePeerId
						conn.startReceiving(conn.connectionGeneration)
					} else {
						try socketChannel.close() catch { case _: Throwable => () }
					}
				} else {
					conn.attach(socketChannel, receiver, transmitter, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.ACCEPTED)
					memorizedProbableParticipants = memorizedProbableParticipants + remotePeerId
					conn.startReceiving(conn.connectionGeneration)
				}
			}
		}

		/** Registers an accepted client connection and arms its inbound command/electorate-change reception loop. */
		private def hatchAcceptedClient(
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage],
			agreedVersion: ProtocolVersion
		): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				try socketChannel.close() catch { case _: Throwable => () }
			} else {
				val client = new ClientConnection(socketChannel, receiver, transmitter, agreedVersion)
				clientConnections.add(client)
				client.startReceiving()
			}
		}

		/** Returns the single canonical [[PeerConnection]] for `peerId`, creating one if absent. */
		private def getOrCreatePeerConnection(peerId: ParticipantId): PeerConnection = {
			assert(sequencer.isInSequence)
			peerConnections.getOrElseUpdate(peerId, new PeerConnection(peerId, ChannelOrigin.INITIATED))
		}

		/** Initiates an asynchronous outbound TCP connect and peer handshake for `conn`, guarding stale attempt callbacks with `connectAttemptId`. */
		private def startOutboundConnect(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				conn.failAllPending(new ClosedChannelException())
			} else {
				conn.isConnecting = true
				val targetAddress = contactAddressOf(peerId)
				val clientChannel = AsynchronousSocketChannel.open()
				clientChannel.connect(targetAddress, null, new CompletionHandler[Void, Null] {
					override def completed(result: Void, attachment: Null): Unit = {
						val localAddr = try clientChannel.getLocalAddress catch { case _: Throwable => new InetSocketAddress("127.0.0.1", 0) }
						val remoteAddr = try Maybe(clientChannel.getRemoteAddress) catch { case _: Throwable => Maybe.empty }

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

						val transmitter = new PipelinedTransmitter[ClusterWireMessage](
							clientChannel,
							transmitterContext,
							capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
							ringMaxLength = bridgeConfig.maxRingLengthForTransmission,
							ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
							streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
							maxGatheringBuffers = bridgeConfig.maxGatheringBuffers
						)
						val receiver = new Receiver(
							clientChannel,
							receiverContext,
							capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
							ringMaxLength = bridgeConfig.maxRingLengthForReception,
							ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
							allocationLimits = bridgeConfig.allocationLimits,
							byteSinkAllocator = bridgeConfig.inboundStagingAllocator,
							streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity
						)

						val handshakeMessage = PeerHandshake(boundParticipantId, bridgeConfig.supportedVersions, bridgeConfig.localReceiverControlCapacity)
						transmitter.transmit(handshakeMessage, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)

						// Reuse the handshake Receiver and PipelinedTransmitter directly so bytes already buffered in DualEndedCircularStorage after the handshake are not lost.
						receiver.receive[ClusterWireMessage](
							ProtocolVersion.OF_THIS_PROJECT,
							bridgeConfig.connectTimeout,
							TimeUnit.MILLISECONDS
						) {
							case HandshakeAck(_, agreedVersion, remoteMaxInboundControlBytes) =>
								if !bridgeConfig.supportedVersions.contains(agreedVersion) then {
									try clientChannel.close() catch { case _: Throwable => () }
									sequencer.run {
										if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
											conn.isConnecting = false
											conn.failAllPending(new IOException(s"Peer $peerId agreed on unsupported protocol version: $agreedVersion"))
											peerConnections.remove(peerId)
										}
									}
								} else {
									sequencer.run {
										if isClosed then {
											try clientChannel.close() catch { case _: Throwable => () }
											conn.failAllPending(new ClosedChannelException())
										} else if conn.isConnected then {
											val cmp = participantIdComparator.compare(boundParticipantId, peerId)
											if cmp > 0 then {
												// Existing accepted channel wins tie-breaker; close this redundant initiated channel and drain any pending slots on conn.
												try clientChannel.close() catch { case _: Throwable => () }
												conn.isConnecting = false
												conn.drainOutboundBacklog()
											} else {
												// Newly initiated channel wins tie-breaker over existing accepted channel.
												conn.attach(clientChannel, receiver, transmitter, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.INITIATED)
												memorizedProbableParticipants = memorizedProbableParticipants + peerId
												conn.startReceiving(conn.connectionGeneration)
											}
										} else {
											conn.attach(clientChannel, receiver, transmitter, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.INITIATED)
											memorizedProbableParticipants = memorizedProbableParticipants + peerId
											conn.startReceiving(conn.connectionGeneration)
										}
									}
								}

							case HandshakeReject(reason) =>
								try clientChannel.close() catch { case _: Throwable => () }
								sequencer.run {
									if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
										conn.isConnecting = false
										conn.failAllPending(new IOException(s"Peer $peerId rejected handshake: $reason"))
										peerConnections.remove(peerId)
									}
								}

							case fault: Receiver.Fault =>
								try clientChannel.close() catch { case _: Throwable => () }
								sequencer.run {
									if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
										conn.isConnecting = false
										conn.failAllPending(new IOException(s"Peer $peerId connection fault during handshake: $fault"))
										peerConnections.remove(peerId)
									}
								}

							case other: ClusterWireMessage =>
								closeInboundRequestResourcesQuietly(other)
								try clientChannel.close() catch { case _: Throwable => () }
								sequencer.run {
									if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
										conn.isConnecting = false
										conn.failAllPending(new IOException(s"Peer $peerId sent unexpected initial message: $other"))
										peerConnections.remove(peerId)
									}
								}
						}(using clusterWireMessageDeserializer)
					}

					override def failed(exc: Throwable, attachment: Null): Unit = {
						try clientChannel.close() catch { case _: Throwable => () }
						sequencer.run {
							if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
								conn.isConnecting = false
								conn.failAllPending(exc)
								peerConnections.remove(peerId)
							}
						}
					}
				})
			}
		}

		extension (destinationId: ParticipantId) {

			override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
				executeOutboundPreparedRpc[StateInfo](destinationId, corrId => HowAreYou(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout)
			}

			override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
				executeOutboundPreparedRpc[Ballot](destinationId, corrId => RequestBallot(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout)
			}

			override def appendRecords(
				inquirerTerm: Term,
				prevLogIndex: RecordIndex,
				prevLogTerm: Term,
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				executeOutboundBatchRpc[AppendResult](
					destinationId,
					batch,
					null,
					(corrId, recordBatch) => new AppendRecords(corrId, inquirerTerm, prevLogIndex, prevLogTerm, recordBatch, leaderCommit, termAtLeaderCommit),
					bridgeConfig.fastRpcTimeout
				)
			}

			override def installSnapshot(
				inquirerTerm: Term,
				snapshot: SnapshotData[ParticipantId],
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				executeOutboundBatchRpc[AppendResult](
					destinationId,
					batch,
					snapshot,
					(corrId, recordBatch) => new InstallSnapshot(corrId, inquirerTerm, snapshot, recordBatch, leaderCommit, termAtLeaderCommit),
					bridgeConfig.snapshotRpcTimeout
				)
			}

			override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
				executeOutboundPreparedRpc[Unit](
					destinationId,
					corrId => PermitQuiescence(corrId, indexOfGrantedSec),
					bridgeConfig.fastRpcTimeout
				)
			}
		}

		/** Allocates a [[CorrelationId]], schedules an RPC timeout, and registers the resulting [[PendingRpc]] on `conn`. */
		private def createAndRegisterPendingRpc[R](
			conn: PeerConnection,
			destinationId: ParticipantId,
			timeoutDuration: MilliDuration
		)(using ClassTag[R]): (CorrelationId, PendingRpc[R]) = {
			val corrId = conn.nextCorrelationId()
			val timeoutSchedule = sequencer.newDelaySchedule(timeoutDuration)
			val pendingRpc = new PendingRpc[R](corrId, timeoutSchedule)
			sequencer.schedule(timeoutSchedule) { _ =>
				conn.removePending(corrId).foreach { pending =>
					pending.asInstanceOf[sequencer.Captor[R]].trapSync(
						new TimeoutException(s"RPC to $destinationId with CorrelationId $corrId timed out after ${timeoutDuration}ms")
					)
				}
			}
			conn.registerPending(corrId, pendingRpc)
			(corrId, pendingRpc)
		}

		/** Dispatches a lightweight RPC request whose wire message does not require [[RecordBatch]] encoding or placement. */
		private def executeOutboundPreparedRpc[R](
			destinationId: ParticipantId,
			buildMessage: CorrelationId => ConsensusRpcRequest,
			timeoutDuration: MilliDuration
		)(using ClassTag[R]): sequencer.Capture[R] = {
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val conn = getOrCreatePeerConnection(destinationId)
				val (corrId, pendingRpc) = createAndRegisterPendingRpc[R](conn, destinationId, timeoutDuration)
				conn.enqueueOrTransmitPrepared(corrId, buildMessage(corrId))
				pendingRpc
			}
		}

		/** Dispatches a consensus replication or snapshot RPC carrying an [[IArray]] of [[Record]] batch subject to [[ClusterBridgeConfig.recordBatchEncodingSelector]] and inline-vs-stream placement. */
		private def executeOutboundBatchRpc[R](
			destinationId: ParticipantId,
			batch: IArray[Record],
			snapshotOrNull: SnapshotData[ParticipantId] | Null,
			buildMessage: (CorrelationId, RecordBatch) => ConsensusRpcRequest,
			timeoutDuration: MilliDuration
		)(using ClassTag[R]): sequencer.Capture[R] = {
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val conn = getOrCreatePeerConnection(destinationId)
				val (corrId, pendingRpc) = createAndRegisterPendingRpc[R](conn, destinationId, timeoutDuration)
				conn.enqueueOrTransmitBatch(corrId, batch, snapshotOrNull, recordBatch => buildMessage(corrId, recordBatch))
				pendingRpc
			}
		}

		/** Canonical, [[sequencer]]-confined per-peer connection state owning correlation-ID progression, pending RPC tracking, FIFO outbound batch staging, and socket generation lifecycle.
		 * Simultaneous-connect tie-breaking swaps the underlying transport handles on this single instance rather than allocating separate connection objects.
		 * @param peerId the remote participant's identifier.
		 * @param origin whether this connection was initially created as outbound-initiated or inbound-accepted.*/
		private final class PeerConnection(val peerId: ParticipantId, var origin: ChannelOrigin) {
			var channel: AsynchronousSocketChannel | Null = null
			var receiver: Receiver | Null = null
			var transmitter: PipelinedTransmitter[ClusterWireMessage] | Null = null
			var agreedVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
			var remoteMaxInboundControlPackageBytes: Int = bridgeConfig.localReceiverControlCapacity
			var isConnected: Boolean = false
			var isConnecting: Boolean = false
			var activeConnectAttemptId: Int = 0
			// Incremented on every attach or closeSilently so delayed async callbacks from superseded sockets are ignored.
			var connectionGeneration: Int = 0
			var lastCorrelationId: CorrelationId = CorrelationId.Initial

			val pendingRequests: mutable.Map[CorrelationId, PendingRpc[?]] = mutable.Map.empty
			val outboundBacklog: mutable.ArrayDeque[OutboundSlot] = mutable.ArrayDeque.empty

			/** Advances and returns the next 16-bit circular [[CorrelationId]] for this peer. */
			def nextCorrelationId(): CorrelationId = {
				val next = lastCorrelationId.next
				lastCorrelationId = next
				next
			}

			/** Stores `pending` under `corrId`, failing any uncompleted earlier RPC whose 16-bit [[CorrelationId]] has wrapped around and been reused. */
			def registerPending(corrId: CorrelationId, pending: PendingRpc[?]): Unit = {
				pendingRequests.remove(corrId).foreach { stale =>
					sequencer.cancel(stale.timeoutSchedule)
					stale.asInstanceOf[sequencer.Captor[Any]].trapSync(
						new TimeoutException(s"CorrelationId $corrId lapsed upon circular sequence wrap-around")
					)
				}
				pendingRequests.put(corrId, pending)
			}

			/** Removes and returns the [[PendingRpc]] for `corrId` if still awaiting a reply. */
			def removePending(corrId: CorrelationId): Option[PendingRpc[?]] = {
				pendingRequests.remove(corrId)
			}

			/** Removes `corrId` from [[pendingRequests]], cancels its timeout schedule, and traps its promise with `exc`. */
			def failPendingRequest(corrId: CorrelationId, exc: Throwable): Unit = {
				pendingRequests.remove(corrId).foreach { pending =>
					sequencer.cancel(pending.timeoutSchedule)
					pending.asInstanceOf[sequencer.Captor[Any]].trapSync(exc)
				}
			}

			private def effectiveStrategyFor(batch: IArray[Record]): RecordBatchEncodingStrategy = {
				// Normalize empty batches (e.g., commit-index updates) unconditionally to avoid staging allocations or worker thread hops.
				if batch.isEmpty then RecordBatchEncodingStrategy.Direct
				else bridgeConfig.recordBatchEncodingSelector(batch)
			}

			private def ensureConnecting(): Unit = {
				if !isConnected && !isConnecting then {
					activeConnectAttemptId += 1
					startOutboundConnect(peerId, this, activeConnectAttemptId)
				}
			}

			/** Attaches a handshaked socket channel and its transport handles to this canonical [[PeerConnection]], failing any requests already transmitted on a superseded socket generation and draining [[outboundBacklog]]. */
			def attach(
				newChannel: AsynchronousSocketChannel,
				newReceiver: Receiver,
				newTransmitter: PipelinedTransmitter[ClusterWireMessage],
				newAgreedVersion: ProtocolVersion,
				newRemoteMaxInboundControlBytes: Int,
				newOrigin: ChannelOrigin
			): Unit = {
				if isConnected || channel != null then {
					val supersededGen = connectionGeneration
					val oldChannel = channel
					channel = null
					receiver = null
					transmitter = null
					if oldChannel != null then {
						try oldChannel.close() catch { case _: Throwable => () }
					}
					if supersededGen > 0 then {
						// Fail only RPCs that were already transmitted on the superseded socket; unsent slots in outboundBacklog remain valid for the new socket.
						val supersededIds = pendingRequests.collect {
							case (corrId, pending) if pending.transmittedOnGeneration == supersededGen => corrId
						}.toList
						val supersededExc = new IOException(s"Connection to $peerId was superseded during simultaneous-connect tie-breaker")
						for corrId <- supersededIds do {
							failPendingRequest(corrId, supersededExc)
						}
					}
				}
				origin = newOrigin
				channel = newChannel
				receiver = newReceiver
				transmitter = newTransmitter
				agreedVersion = newAgreedVersion
				remoteMaxInboundControlPackageBytes = newRemoteMaxInboundControlBytes
				connectionGeneration += 1
				isConnected = true
				isConnecting = false

				// Defer async batch encoding until connected because RecordBatchCodec.encode requires the peer's negotiated agreedVersion.
				for slot <- outboundBacklog do {
					if !slot.isAbandoned && slot.requestedStrategy == RecordBatchEncodingStrategy.StagedOnCodecExecutor && !slot.encodingStarted then {
						startAsyncEncoding(slot)
					}
				}
				drainOutboundBacklog()
			}

			/** Transmits a prepared non-batch RPC immediately if connected with an empty backlog, or queues it in [[outboundBacklog]] and initiates connection if needed. */
			def enqueueOrTransmitPrepared(corrId: CorrelationId, msg: ConsensusRpcRequest): Unit = {
				if isConnected && transmitter != null && outboundBacklog.isEmpty then {
					transmitRequestNow(corrId, msg)
				} else {
					val slot = new OutboundSlot(
						correlationId = corrId,
						records = IArray.empty[Record],
						requestedStrategy = RecordBatchEncodingStrategy.Direct,
						snapshotOrNull = null,
						buildMessage = _ => msg
					)
					slot.preparedMessage = msg
					outboundBacklog.append(slot)
					if isConnected then drainOutboundBacklog()
					else ensureConnecting()
				}
			}

			/** Routes a batch-bearing RPC through the selected [[RecordBatchEncodingStrategy]], preserving per-peer FIFO order via [[outboundBacklog]] whenever disconnected or awaiting earlier async encodings. */
			def enqueueOrTransmitBatch(
				corrId: CorrelationId,
				batch: IArray[Record],
				snapshotOrNull: SnapshotData[ParticipantId] | Null,
				buildMessage: RecordBatch => ConsensusRpcRequest
			): Unit = {
				val strategy = effectiveStrategyFor(batch)
				if isConnected && transmitter != null && outboundBacklog.isEmpty then {
					strategy match {
						case RecordBatchEncodingStrategy.Direct =>
							transmitRequestNow(corrId, buildMessage(RecordBatch.Records(batch)))
						case RecordBatchEncodingStrategy.StagedOnSequencer =>
							try {
								val encoded = RecordBatchCodec.encode(batch, agreedVersion, bridgeConfig.allocationLimits)(using wireRecordBatchArraySerializer)
								placeAndTransmitEncoded(corrId, encoded, snapshotOrNull, buildMessage)
							} catch {
								case NonFatal(e) =>
									failPendingRequest(corrId, e)
							}
						case RecordBatchEncodingStrategy.StagedOnCodecExecutor =>
							val slot = new OutboundSlot(corrId, batch, strategy, snapshotOrNull, buildMessage)
							outboundBacklog.append(slot)
							startAsyncEncoding(slot)
					}
				} else {
					val slot = new OutboundSlot(corrId, batch, strategy, snapshotOrNull, buildMessage)
					if strategy == RecordBatchEncodingStrategy.Direct then {
						slot.preparedMessage = buildMessage(RecordBatch.Records(batch))
					}
					outboundBacklog.append(slot)
					if isConnected then {
						if strategy == RecordBatchEncodingStrategy.StagedOnCodecExecutor then {
							startAsyncEncoding(slot)
						}
						drainOutboundBacklog()
					} else {
						ensureConnecting()
					}
				}
			}

			/** Submits background record-batch encoding for `slot` to [[batchCodecExecutor]] when connected, re-encoding automatically if [[agreedVersion]] changes mid-flight due to connection replacement. */
			private def startAsyncEncoding(slot: OutboundSlot): Unit = {
				if !slot.encodingStarted && !slot.isAbandoned && isConnected then {
					slot.encodingStarted = true
					val targetVersion = agreedVersion
					val limits = bridgeConfig.allocationLimits
					val recordsToEncode = slot.records
					try {
						batchCodecExecutor.execute(() => {
							if !isClosed && !slot.isAbandoned then {
								try {
									val encoded = RecordBatchCodec.encode(recordsToEncode, targetVersion, limits)(using wireRecordBatchArraySerializer)
									sequencer.run {
										if !isClosed && !slot.isAbandoned then {
											// Connection supersession during async encoding may change agreedVersion; re-encode before transmitting.
											if isConnected && agreedVersion != targetVersion then {
												slot.encodingStarted = false
												startAsyncEncoding(slot)
											} else {
												slot.encodedBatch = encoded
												drainOutboundBacklog()
											}
										}
									}
								} catch {
									case NonFatal(e) =>
										sequencer.run {
											if !isClosed && !slot.isAbandoned then {
												slot.encodingFailure = e
												drainOutboundBacklog()
											}
										}
								}
							}
						})
					} catch {
						case NonFatal(e) =>
							slot.encodingFailure = e
					}
				}
			}

			/** Drains ready slots from the head of [[outboundBacklog]] into [[PipelinedTransmitter.transmit]] in strict FIFO order while connected, halting at the first slot still awaiting async encoding. */
			def drainOutboundBacklog(): Unit = {
				var waitingForAsyncHead = false
				while isConnected && transmitter != null && outboundBacklog.nonEmpty && !waitingForAsyncHead do {
					val head = outboundBacklog.head
					if head.isAbandoned || !pendingRequests.contains(head.correlationId) then {
						outboundBacklog.removeHead()
					} else if head.encodingFailure != null then {
						outboundBacklog.removeHead()
						failPendingRequest(head.correlationId, head.encodingFailure.nn)
					} else if head.preparedMessage != null then {
						outboundBacklog.removeHead()
						transmitRequestNow(head.correlationId, head.preparedMessage.nn)
					} else if head.encodedBatch != null then {
						val encoded = head.encodedBatch.nn
						if encoded.governingVersion != agreedVersion then {
							head.encodedBatch = null
							head.encodingStarted = false
							startAsyncEncoding(head)
							waitingForAsyncHead = true
						} else {
							outboundBacklog.removeHead()
							placeAndTransmitEncoded(head.correlationId, encoded, head.snapshotOrNull, head.buildMessage)
						}
					} else if head.requestedStrategy == RecordBatchEncodingStrategy.StagedOnSequencer then {
						outboundBacklog.removeHead()
						try {
							val encoded = RecordBatchCodec.encode(head.records, agreedVersion, bridgeConfig.allocationLimits)(using wireRecordBatchArraySerializer)
							placeAndTransmitEncoded(head.correlationId, encoded, head.snapshotOrNull, head.buildMessage)
						} catch {
							case NonFatal(e) =>
								failPendingRequest(head.correlationId, e)
						}
					} else {
						if !head.encodingStarted then {
							startAsyncEncoding(head)
						}
						if head.encodingFailure != null then {
							outboundBacklog.removeHead()
							failPendingRequest(head.correlationId, head.encodingFailure.nn)
						} else {
							// Stop draining instead of skipping ahead so fast follow-up RPCs cannot overtake an earlier batch still encoding.
							waitingForAsyncHead = true
						}
					}
				}
			}

			/** Measures the enclosing message envelope, selects inline vs. out-of-line [[RecordBatch]] placement via [[RecordBatchCodec.place]], and transmits the resulting request. */
			private def placeAndTransmitEncoded(
				corrId: CorrelationId,
				encoded: EncodedRecordBatch,
				snapshotOrNull: SnapshotData[ParticipantId] | Null,
				buildMessage: RecordBatch => ConsensusRpcRequest
			): Unit = {
				try {
					val envelopeBytes = envelopeMeasurer.measureEnvelopeBytes(snapshotOrNull, agreedVersion)
					val maxInlineBytes = bridgeConfig.maxInlineBatchBytesForPeer(remoteMaxInboundControlPackageBytes, envelopeBytes)
					val placed = RecordBatchCodec.place(encoded, maxInlineBytes)
					transmitRequestNow(corrId, buildMessage(placed))
				} catch {
					case NonFatal(e) =>
						failPendingRequest(corrId, e)
				}
			}

			/** Extracts the underlying [[Throwable]] cause from a [[PipelinedTransmitter.NotDelivered]] failure report. */
			private def extractNotDeliveredCause(report: PipelinedTransmitter.NotDelivered): Throwable = {
				report match {
					case PipelinedTransmitter.SerializationProblem(_, problem, _) => problem
					case PipelinedTransmitter.TransmissionFailure(_, cause) => cause
					case PipelinedTransmitter.ByteSourceProblem(_, cause) => cause
				}
			}

			/** Records the active [[connectionGeneration]] on the [[PendingRpc]] and submits `msg` to [[PipelinedTransmitter.transmit]], failing the RPC fast on [[sequencer]] if delivery fails. */
			private def transmitRequestNow(corrId: CorrelationId, msg: ConsensusRpcRequest): Unit = {
				val t = transmitter
				if t != null && isConnected then {
					val gen = connectionGeneration
					pendingRequests.get(corrId).foreach(_.transmittedOnGeneration = gen)
					try {
						t.transmit(msg, agreedVersion) {
							case PipelinedTransmitter.Delivered => ()
							case notDelivered: PipelinedTransmitter.NotDelivered =>
								val cause = extractNotDeliveredCause(notDelivered)
								sequencer.run {
									failPendingRequest(corrId, new IOException(s"Failed to transmit RPC $corrId to $peerId: $notDelivered", cause))
								}
						}(using clusterWireMessageSerializer)
					} catch {
						case NonFatal(e) =>
							failPendingRequest(corrId, e)
					}
				}
			}

			/** Arms single-flight reception on [[receiver]] for `expectedGeneration`, dispatching replies and inline requests directly on [[sequencer]] while offloading [[RecordBatch.EncodedOutOfLine]] decoding to [[batchCodecExecutor]] before resuming reception. */
			def startReceiving(expectedGeneration: Int): Unit = {
				val r = receiver
				if r != null && isConnected && !isClosed && connectionGeneration == expectedGeneration then {
					r.receive[ClusterWireMessage](
						agreedVersion,
						bridgeConfig.receiverTimeout,
						TimeUnit.MILLISECONDS
					) {
						case response: ConsensusRpcResponse =>
							sequencer.run {
								if !isClosed && isConnected && connectionGeneration == expectedGeneration then {
									if !response.correlationId.isLapsedRelativeTo(lastCorrelationId) then {
										pendingRequests.remove(response.correlationId).foreach { pending =>
											sequencer.cancel(pending.timeoutSchedule)
											response match {
												case HowAreYouReply(_, stateInfo) =>
													pending.asInstanceOf[sequencer.Captor[StateInfo]].captureSync(stateInfo)
												case RequestBallotReply(_, ballot) =>
													pending.asInstanceOf[sequencer.Captor[Ballot]].captureSync(ballot)
												case AppendRecordsReply(_, result) =>
													pending.asInstanceOf[sequencer.Captor[AppendResult]].captureSync(result)
												case InstallSnapshotReply(_, result) =>
													pending.asInstanceOf[sequencer.Captor[AppendResult]].captureSync(result)
												case PermitQuiescenceReply(_) =>
													pending.asInstanceOf[sequencer.Captor[Unit]].captureSync(())
											}
										}
									}
									startReceiving(expectedGeneration)
								}
							}

						case request: ConsensusRpcRequest =>
							extractOutOfLineBatchSource(request) match {
								case Some(batchSource) =>
									// Hold startReceiving(expectedGeneration) until off-sequencer decoding and dispatch complete to preserve per-peer FIFO ordering, bound staged memory, and apply TCP backpressure.
									if isClosed then {
										try batchSource.close() catch { case NonFatal(_) => () }
										closeInboundSnapshotIfPresent(request)
									} else {
										val decodeVersion = agreedVersion
										val limits = bridgeConfig.allocationLimits
										try {
											batchCodecExecutor.execute(() => {
												if isClosed then {
													try batchSource.close() catch { case NonFatal(_) => () }
													closeInboundSnapshotIfPresent(request)
												} else {
													var decodedRecords: IArray[Record] | Null = null
													var decodeFailure: Throwable | Null = null
													try {
														decodedRecords = RecordBatchCodec.decodeOutOfLine(batchSource, decodeVersion, limits)(using wireRecordBatchArrayDeserializer)
													} catch {
														case NonFatal(e) =>
															decodeFailure = e
													} finally {
														// Dispose the temporary batch stream immediately before handing records to the delegate.
														try batchSource.close() catch { case NonFatal(_) => () }
													}
													if decodeFailure != null then {
														closeInboundSnapshotIfPresent(request)
														val err = decodeFailure.nn
														sequencer.run {
															// Treat out-of-line decode/limit failures identically to transport channel faults to avoid leaving the stream desynchronized.
															handleInboundChannelFault(
																expectedGeneration,
																new IOException(s"Peer $peerId streamed record batch decode failed: ${err.getMessage}", err)
															)
														}
													} else {
														val records = decodedRecords.nn
														sequencer.run {
															if isClosed || !isConnected || connectionGeneration != expectedGeneration then {
																closeInboundSnapshotIfPresent(request)
															} else {
																dispatchDecodedInboundRequest(request, records)
																startReceiving(expectedGeneration)
															}
														}
													}
												}
											})
										} catch {
											case NonFatal(_) =>
												try batchSource.close() catch { case NonFatal(_) => () }
												closeInboundSnapshotIfPresent(request)
										}
									}

								case None =>
									sequencer.run {
										if isClosed || !isConnected || connectionGeneration != expectedGeneration then {
											closeInboundSnapshotIfPresent(request)
										} else {
											val inlineRecords = extractInlineRecords(request)
											dispatchDecodedInboundRequest(request, inlineRecords)
											startReceiving(expectedGeneration)
										}
									}
							}

						case fault: Receiver.Fault =>
							sequencer.run {
								handleInboundChannelFault(expectedGeneration, new IOException(s"Peer $peerId channel fault: $fault"))
							}

						case other: ClusterWireMessage =>
							closeInboundRequestResourcesQuietly(other)
							sequencer.run {
								if !isClosed && isConnected && connectionGeneration == expectedGeneration then {
									startReceiving(expectedGeneration)
								}
							}
					}(using clusterWireMessageDeserializer)
				}
			}

			/** Returns the staged [[ByteSource]] if `request` carries an out-of-line [[RecordBatch.EncodedOutOfLine]] payload. */
			private def extractOutOfLineBatchSource(request: ConsensusRpcRequest): Option[readren.common.ByteSource] = {
				request match {
					case AppendRecords(_, _, _, _, RecordBatch.EncodedOutOfLine(source), _, _) => Some(source)
					case InstallSnapshot(_, _, _, RecordBatch.EncodedOutOfLine(source), _, _) => Some(source)
					case _ => None
				}
			}

			/** Extracts the decoded [[IArray]] of [[Record]] (or empty array for non-batch requests) from a [[RecordBatch.Records]] request. */
			private def extractInlineRecords(request: ConsensusRpcRequest): IArray[Record] = {
				request match {
					case AppendRecords(_, _, _, _, RecordBatch.Records(records), _, _) => records
					case InstallSnapshot(_, _, _, RecordBatch.Records(records), _, _) => records
					case _ => IArray.empty[Record]
				}
			}

			/** Quietly closes [[SnapshotData.stateMachineSnapshot]] when an inbound [[ClusterWireProtocol.InstallSnapshot]] request is aborted or rejected before delegate adoption. */
			private def closeInboundSnapshotIfPresent(request: ConsensusRpcRequest): Unit = {
				request match {
					case InstallSnapshot(_, _, snapshot, _, _, _) =>
						try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
					case _ => ()
				}
			}

			/** Delivers a decoded inbound consensus request to [[boundDelegate]], transmitting the eventual reply and closing rejected snapshot streams on failure. */
			private def dispatchDecodedInboundRequest(request: ConsensusRpcRequest, decodedBatch: IArray[Record]): Unit = {
				val delegate = boundDelegate
				if delegate == null then {
					closeInboundSnapshotIfPresent(request)
				} else {
					request match {
						case HowAreYou(corrId, info) =>
							val cap = delegate.onHowAreYou(peerId, info)
							cap.andThen(
								stateInfo => transmitResponse(HowAreYouReply(corrId, stateInfo)),
								_ => ()
							)

						case RequestBallot(corrId, info) =>
							val cap = delegate.onRequestBallot(peerId, info)
							cap.andThen(
								ballot => transmitResponse(RequestBallotReply(corrId, ballot)),
								_ => ()
							)

						case AppendRecords(corrId, inqTerm, prevIdx, prevTerm, _, lCommit, termAtCommit) =>
							val cap = delegate.onAppendRecords(peerId, inqTerm, prevIdx, prevTerm, decodedBatch, lCommit, termAtCommit)
							cap.andThen(
								res => transmitResponse(AppendRecordsReply(corrId, res)),
								_ => ()
							)

						case InstallSnapshot(corrId, inqTerm, snapshot, _, lCommit, termAtCommit) =>
							// The delegate adopts snapshot ownership only on successful async completion; close it on synchronous throw or Capture failure.
							try {
								val cap = delegate.onInstallSnapshot(peerId, inqTerm, snapshot, decodedBatch, lCommit, termAtCommit)
								cap.andThen(
									res => transmitResponse(InstallSnapshotReply(corrId, res)),
									_ => {
										try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
									}
								)
							} catch {
								case NonFatal(e) =>
									try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
									throw e
							}

						case PermitQuiescence(corrId, secIdx) =>
							delegate.onQuiescencePermitted(peerId, secIdx)
							transmitResponse(PermitQuiescenceReply(corrId))
					}
				}
			}

			/** Tears down this [[PeerConnection]] when a reception or decode fault matches `expectedGeneration`, failing all pending requests and removing the peer from active routing. */
			private def handleInboundChannelFault(expectedGeneration: Int, cause: IOException): Unit = {
				if connectionGeneration == expectedGeneration then {
					failAllPending(cause)
					closeSilently()
					peerConnections.remove(peerId)
					memorizedProbableParticipants = memorizedProbableParticipants - peerId
				}
			}

			/** Sends a consensus RPC reply over the currently attached [[transmitter]] when connected. */
			private def transmitResponse(msg: ClusterWireMessage): Unit = {
				val t = transmitter
				if t != null && isConnected then {
					t.transmit(msg, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
				}
			}

			/** Marks all queued [[outboundBacklog]] slots abandoned, clears the backlog, and traps every pending request in [[pendingRequests]] with `exc`. */
			def failAllPending(exc: Throwable): Unit = {
				for slot <- outboundBacklog do {
					slot.isAbandoned = true
				}
				outboundBacklog.clear()
				for ((_, pending) <- pendingRequests) {
					sequencer.cancel(pending.timeoutSchedule)
					pending.asInstanceOf[sequencer.Captor[Any]].trapSync(exc)
				}
				pendingRequests.clear()
			}

			/** Closes the active socket channel and clears transport handles while advancing [[connectionGeneration]] without touching pending requests. */
			def closeSilently(): Unit = {
				isConnected = false
				isConnecting = false
				connectionGeneration += 1
				if channel != null then {
					try channel.close() catch { case _: Throwable => () }
					channel = null
				}
				receiver = null
				transmitter = null
			}

			/** Fails all pending and queued RPCs with [[ClosedChannelException]] and closes the underlying transport handles. */
			def close(): Unit = {
				failAllPending(new ClosedChannelException())
				closeSilently()
			}
		}

		/** Active inbound client TCP connection handling [[ClusterWireProtocol.SubmitClientCommand]] and [[ClusterWireProtocol.SubmitElectorateChange]] requests on [[sequencer]]. */
		private final class ClientConnection(
			val channel: AsynchronousSocketChannel,
			val receiver: Receiver,
			val transmitter: PipelinedTransmitter[ClusterWireMessage],
			val agreedVersion: ProtocolVersion
		) {
			var isConnected: Boolean = true

			/** Arms single-flight reception on [[receiver]] for client RPC requests and tears down the connection on [[Receiver.Fault]]. */
			def startReceiving(): Unit = {
				if isConnected && !isClosed then {
					receiver.receive[ClusterWireMessage](
						agreedVersion,
						bridgeConfig.receiverTimeout,
						TimeUnit.MILLISECONDS
					) {
						case SubmitClientCommand(corrId, command, attemptFlag) =>
							sequencer.run {
								val delegate = boundDelegate
								if delegate != null then {
									val cap = delegate.onCommandFromClient(command, attemptFlag)
									cap.andThen(
										res => transmitter.transmit(SubmitClientCommandReply(corrId, res), agreedVersion) { _ => () }(using clusterWireMessageSerializer),
										_ => ()
									)
								}
								startReceiving()
							}

						case SubmitElectorateChange(corrId, reqId, desiredSet) =>
							sequencer.run {
								val delegate = boundDelegate
								if delegate != null then {
									val cap = delegate.requestElectorateChange(reqId, desiredSet)
									cap.andThen(
										res => transmitter.transmit(SubmitElectorateChangeReply(corrId, res), agreedVersion) { _ => () }(using clusterWireMessageSerializer),
										_ => ()
									)
								}
								startReceiving()
							}

						case fault: Receiver.Fault =>
							sequencer.run {
								close()
							}

						case other: ClusterWireMessage =>
							closeInboundRequestResourcesQuietly(other)
							sequencer.run {
								startReceiving()
							}
					}(using clusterWireMessageDeserializer)
				}
			}

			/** Marks the client connection disconnected, closes its [[AsynchronousSocketChannel]], and removes it from [[clientConnections]]. */
			def close(): Unit = {
				isConnected = false
				try channel.close() catch { case _: Throwable => () }
				clientConnections.remove(this)
			}
		}
	}
}
