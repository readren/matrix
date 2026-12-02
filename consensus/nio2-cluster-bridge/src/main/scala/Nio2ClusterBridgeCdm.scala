package readren.consensus
package nio2

import readren.common.{BlockingIoExecutor, ByteSource, Maybe}
import readren.consensus.ConsensusClusterBridgeCdm
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.PipelinedTransmitter
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.ChannelOrigin
import readren.sequencer.*

import java.io.Closeable
import java.net.SocketAddress
import java.nio.channels.{AsynchronousChannelGroup, ClosedChannelException}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Executor, ExecutorService, Executors, ThreadFactory}
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.compiletime.deferred
import scala.util.Try
import scala.util.control.NonFatal

/** Component definition module implementing [[ConsensusClusterBridgeCdm]] over Java NIO.2 TCP channels.\
 * Coordinates peer and client handshakes, single-threaded [[sequencer]]-confined RPC state, adaptive record-batch encoding, and out-of-line [[ByteSource]] streaming via [[PipelinedTransmitter]] and [[Receiver]].\
 * Upholds both the "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads" invariants: DNS resolution ([[contactAddressOf]]), socket and file lifecycle calls, temporary staging file cleanup, pipelined inbound framing/deserialization continuations, outbound [[PipelinedTransmitter]] serialization, and non-empty [[RecordBatchEncodingStrategy.StagedOnCodecExecutor]] batch codec work all execute off [[sequencer]] and off the shared [[AsynchronousChannelGroup]] socket threads; hot-path socket I/O runs with `timeout = 0` and outbound peer RPCs use deadline ticks under a single coarse [[SchedulingExtension]] + [[CoarseClock]] watchdog rather than per-operation kernel or sequencer timers. */
trait Nio2ClusterBridgeCdm extends ConsensusClusterBridgeCdm, Nio2PeerConnectionCdm, Nio2ClientConnectionCdm, Nio2ConnectionEstablishmentCdm { thisCdm =>

	/** Scheduling sequencer confining all consensus state transitions, RPC bookkeeping, and coarse watchdog ticks for this bridge module. */
	override val sequencer: SchedulingDoer

	/** Wire serializer for [[ParticipantId]] values exchanged in handshakes, snapshots, and consensus RPCs. */
	given participantIdSerializer: Serializer[ParticipantId] = deferred
	/** Wire deserializer for [[ParticipantId]] values exchanged in handshakes, snapshots, and consensus RPCs. */
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred
	/** Wire serializer for [[ClientCommand]] payloads carried in log records and client submission RPCs. */
	given clientCommandSerializer: Serializer[ClientCommand] = deferred
	/** Wire deserializer for [[ClientCommand]] payloads carried in log records and client submission RPCs. */
	given clientCommandDeserializer: Deserializer[ClientCommand] = deferred
	/** Wire serializer for [[StateMachineResponse]] values returned to clients. */
	given stateMachineResponseSerializer: Serializer[StateMachineResponse] = deferred
	/** Wire deserializer for [[StateMachineResponse]] values returned to clients. */
	given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = deferred

	/** Resolves the remote TCP socket address for a peer participant.\
	 * Always invoked off [[sequencer]] on the bridge's blocking I/O executor, so implementations may perform DNS or directory lookups safely.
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
	import Nio2ClusterBridgeCdm.*

	/** Instantiates the background [[ExecutorService]] used by [[Nio2ClusterBridge]] to encode and decode record batches, offload pipelined reception continuations, and offload [[PipelinedTransmitter]] serialization off the [[sequencer]] thread.\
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

	/** Returns the [[Executor]] used by [[Nio2ClusterBridge]] to offload blocking socket lifecycle operations (`open`, `connect`, `close`) and [[contactAddressOf]] lookups off [[sequencer]].\
	 * Defaults to [[BlockingIoExecutor.Default]]. The bridge does not shut down the returned [[Executor]] on [[Nio2ClusterBridge.close]].
	 * @param participantId the identifier of the participant owning the bridge instance.
	 * @return an [[Executor]] for off-sequencer blocking I/O operations. */
	protected def blockingIoExecutorFor(participantId: ParticipantId): Executor = BlockingIoExecutor.Default

	/** Instantiates a bridge-owned fixed-pool [[AsynchronousChannelGroup]] used when [[ClusterBridgeConfig.channelGroup]] is [[Maybe.empty]].\
	 * Uses [[ClusterBridgeConfig.channelGroupThreadCount]] (default `2`) named daemon platform threads (`nio2-bridge-io-<participantId>-<n>`), preserving OpenJDK's `isFixed = true` fast path without sharing the unbounded JVM default channel group.
	 * @param participantId the identifier of the participant owning the bridge instance.
	 * @return a newly created fixed-pool [[AsynchronousChannelGroup]]. */
	protected def newChannelGroup(participantId: ParticipantId): AsynchronousChannelGroup = {
		val threadCounter = new AtomicInteger(0)
		val factory: ThreadFactory = (runnable: Runnable) => {
			val thread = new Thread(runnable, s"nio2-bridge-io-$participantId-${threadCounter.incrementAndGet()}")
			thread.setDaemon(true)
			thread
		}
		AsynchronousChannelGroup.withFixedThreadPool(bridgeConfig.channelGroupThreadCount, factory)
	}

	/** Quietly closes any staged batch or snapshot [[ByteSource]] resources carried by an unexpected inbound request message. */
	private[nio2] def closeInboundRequestResourcesQuietly(message: ClusterWireMessage): Unit = {
		message match {
			case AppendRecords(_, _, _, _, RecordBatch.EncodedOutOfLine(source, nestedSources), _, _) =>
				try source.close() catch { case NonFatal(_) => () }
				closeInboundNestedSourcesQuietly(nestedSources)
			case InstallSnapshot(_, _, snapshot, batch, _, _) =>
				batch match {
					case RecordBatch.EncodedOutOfLine(source, nestedSources) =>
						try source.close() catch { case NonFatal(_) => () }
						closeInboundNestedSourcesQuietly(nestedSources)
					case _ => ()
				}
				try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
			case _ => ()
		}
	}

	/** NIO.2 implementation of [[ClusterBridge]] bound to a single local participant.\
	 * Accepts inbound peer and client connections, initiates outbound peer connections off [[sequencer]] on demand, and routes all consensus RPC state transitions on [[sequencer]] without blocking.
	 * @param boundParticipantId the [[ParticipantId]] of the local consensus participant served by this bridge.*/
	class Nio2ClusterBridge(override val boundParticipantId: ParticipantId) extends thisCdm.ClusterBridge {

		/** Bound consensus participant inbound port receiving inbound RPCs and client commands on [[sequencer]], or `null` when unbound. */
		private var boundParticipantInboundPort: ParticipantInboundPort | Null = null
		/** Latch flag set on [[close]] to abort new accepts, outbound connects, watchdog ticks, and pending transport loops. */
		@volatile private var isClosed: Boolean = false

		/** Off-sequencer executor pool, [[AsynchronousChannelGroup]], and socket/executor teardown runtime. */
		private val transportRuntime: TransportRuntime[ClusterWireMessage] = new TransportRuntime[ClusterWireMessage](
			blockingIoExecutor = blockingIoExecutorFor(boundParticipantId),
			batchCodecExecutor = newBatchCodecExecutor(boundParticipantId),
			channelGroup = bridgeConfig.channelGroup.getOrElse(newChannelGroup(boundParticipantId)),
			ownsChannelGroup = bridgeConfig.channelGroup.isEmpty,
			bridgeConfig = bridgeConfig
		)
		/** Sequencer-confined measurement-only envelope byte-length measurer for batch placement headroom calculation. */
		private val envelopeMeasurer: EnvelopeMeasurer[thisCdm.type] = new EnvelopeMeasurer[thisCdm.type](wireProtocol, bridgeConfig.sizeOfBuffersInRing)
		/** Sequencer-confined per-record encoding cache shared across unaligned follower batches on this bridge instance. */
		private[nio2] val encodedRecordCache: EncodedRecordCache = new EncodedRecordCache(bridgeConfig.encodedRecordCacheMaxBytes)
		/** Coarse watchdog clock, stall sweep runner, and handshake timeout tracker. */
		private val watchdog: ConnectionWatchdog = new ConnectionWatchdog(
			sequencer,
			bridgeConfig,
			transportRuntime.blockingIoExecutor,
			() => isClosed,
			now => peerRegistry.expireTimedOutRpcs(now)
		)
		/** Sequencer-confined peer membership and canonical [[PeerConnection]] routing table. */
		private val peerRegistry: PeerRegistry = new PeerRegistry(
			boundParticipantId,
			peerId => new PeerConnection(
				peerId,
				ChannelOrigin.INITIATED,
				transportRuntime,
				watchdog,
				envelopeMeasurer,
				encodedRecordCache,
				() => isClosed,
				() => boundParticipantInboundPort,
				(id, conn) => {
					peerRegistry.remove(id, conn)
					peerRegistry.forgetIfNotInActiveElectorate(id)
				},
				(id, conn, attemptId) => connectionEstablishment.startOutboundConnect(id, conn, attemptId)
			)
		)
		/** Sequencer-confined active inbound client session registry. */
		private val clientRegistry: ClientRegistry = new ClientRegistry(watchdog, transportRuntime, () => isClosed, () => boundParticipantInboundPort)
		/** Server socket accept loop, handshake incubation, outbound connection initiation, and tie-breaking coordinator. */
		private val connectionEstablishment: ConnectionEstablishment = new ConnectionEstablishment(boundParticipantId, transportRuntime, watchdog, peerRegistry, clientRegistry, () => isClosed)

		/** Returns the set of remote cluster participant identifiers known to this bridge. */
		override def getOtherProbableParticipants: ListSet[ParticipantId] = peerRegistry.probableParticipants

		/** Binds `participantInboundPort` as the recipient of inbound consensus RPCs and client requests on [[sequencer]]. */
		override def setBound(participantInboundPort: ParticipantInboundPort): Unit = {
			boundParticipantInboundPort = participantInboundPort
		}

		/** Clears the active [[boundParticipantInboundPort]] so subsequent inbound requests close staged resources and drop cleanly. */
		override def removeBound(): Unit = {
			boundParticipantInboundPort = null
		}

		/** Synchronizes [[PeerRegistry.activeElectoratePeers]] and [[PeerRegistry.memorizedProbableParticipants]] with `change`, pruning excluded peers upon [[SoleElectorateChange]]. */
		override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
			peerRegistry.onActiveElectorateChanged(change)
		}

		/** Initiates orderly bridge shutdown via [[close]] when the consensus participant reaches quiescence. */
		override def onQuiesced(motive: Try[String]): Unit = close()

		/** Schedules a cancellable retry wake-up callback on [[sequencer]] after the backoff delay configured for `reason`.\
		 * Intentionally uses [[SchedulingExtension.schedule]] rather than [[ConnectionWatchdog]] because retry loops use sub-tick delays (e.g., [[ClusterBridgeConfig.replicationLoopRetryDelay]]) and run only on cold backoff paths. */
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

		/** Opens the server socket channel on [[localBindAddress]] bound to [[TransportRuntime.channelGroup]] (if not already started) and begins accepting inbound peer and client connections.\
		 * Bootstrap-only method intended to be called from host initialization outside [[sequencer]]. */
		def start(): Unit = connectionEstablishment.startAccepting()

		/** Returns the actual bound local [[SocketAddress]] of the active server channel (useful when [[localBindAddress]] uses ephemeral port `0`), falling back to [[localBindAddress]] if not open. */
		def localAddress: SocketAddress = connectionEstablishment.localAddress

		/** Stops accepting new connections, cancels the coarse watchdog, and schedules orderly off-sequencer teardown of the server socket, all peer/client/handshake sockets, the batch codec executor, and any bridge-owned [[TransportRuntime.channelGroup]]. */
		def close(): Unit = {
			isClosed = true
			val ssc = connectionEstablishment.stopServerChannel()
			val closeServerSync = !sequencer.isInSequence
			if closeServerSync && (ssc != null) then {
				try ssc.close() catch { case NonFatal(_) => () }
			}
			// Teardown mutates connection maps and fails pending Captors, so it must execute on sequencer rather than the caller's thread.
			sequencer.run {
				val socketsToClose = mutable.ArrayBuffer[Closeable]()
				if !closeServerSync && (ssc != null) then socketsToClose.addOne(ssc)
				watchdog.stopAndCollectHandshakeChannels(socketsToClose)
				peerRegistry.detachAllForShutdown(socketsToClose)
				clientRegistry.detachAllForShutdown(socketsToClose)
				encodedRecordCache.clear()
				transportRuntime.shutdown(socketsToClose)
			}
		}

		extension (destinationId: ParticipantId) {

			/** Sends a `HowAreYou` state-inquiry RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
				executeOutboundPreparedRpc[StateInfo](destinationId, corrId => HowAreYou(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout, watchdog.fastRpcTimeoutTicks)
			}

			/** Sends a `RequestBallot` leader-election RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
				executeOutboundPreparedRpc[Ballot](destinationId, corrId => RequestBallot(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout, watchdog.fastRpcTimeoutTicks)
			}

			/** Sends an `AppendRecords` replication RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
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
					bridgeConfig.fastRpcTimeout,
					watchdog.fastRpcTimeoutTicks
				)
			}

			/** Sends an `InstallSnapshot` state-transfer RPC to `destinationId` governed by [[ClusterBridgeConfig.snapshotRpcTimeout]]. */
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
					bridgeConfig.snapshotRpcTimeout,
					watchdog.snapshotRpcTimeoutTicks
				)
			}

			/** Sends a `PermitQuiescence` authorization RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
				executeOutboundPreparedRpc[Unit](
					destinationId,
					corrId => PermitQuiescence(corrId, indexOfGrantedSec),
					bridgeConfig.fastRpcTimeout,
					watchdog.fastRpcTimeoutTicks
				)
			}
		}

		/** Dispatches a lightweight RPC request whose wire message does not require [[RecordBatch]] encoding or placement. */
		private inline def executeOutboundPreparedRpc[R](
			destinationId: ParticipantId,
			inline buildMessage: CorrelationId => ConsensusRpcRequest,
			timeoutDuration: MilliDuration,
			timeoutTicks: Long
		): sequencer.Capture[R] = {
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val conn = peerRegistry.getOrCreate(destinationId)
				val pendingRpc = createAndRegisterPendingRpc[R](conn, timeoutDuration, timeoutTicks)
				conn.enqueueOrTransmitPrepared(pendingRpc.correlationId, buildMessage(pendingRpc.correlationId))
				pendingRpc
			}
		}

		/** Dispatches a consensus replication or snapshot RPC carrying an [[IArray]] of [[Record]] batch subject to [[ClusterBridgeConfig.recordBatchEncodingSelector]] and inline-vs-stream placement. */
		private def executeOutboundBatchRpc[R](
			destinationId: ParticipantId,
			batch: IArray[Record],
			snapshotOrNull: SnapshotData[ParticipantId] | Null,
			buildMessage: (CorrelationId, RecordBatch) => ConsensusRpcRequest,
			timeoutDuration: MilliDuration,
			timeoutTicks: Long
		): sequencer.Capture[R] = {
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val conn = peerRegistry.getOrCreate(destinationId)
				val pendingRpc = createAndRegisterPendingRpc[R](conn, timeoutDuration, timeoutTicks)
				val corrId = pendingRpc.correlationId
				conn.enqueueOrTransmitBatch(corrId, batch, snapshotOrNull, buildMessage)
				pendingRpc
			}
		}

		/** Allocates the next [[CorrelationId]], ensures the coarse watchdog clock is running, stamps the coarse expiration tick, and registers the resulting [[PendingRpc]] on `conn`. */
		private def createAndRegisterPendingRpc[R](
			conn: PeerConnection,
			timeoutDuration: MilliDuration,
			timeoutTicks: Long
		): PendingRpc[R] = {
			// Start the coarse watchdog before stamping deadlineTick because outbound RPCs may arrive before start()'s
			// asynchronous sequencer.run executes (or in outbound-only tests without start()); otherwise coarseClock would not advance.
			watchdog.ensureStarted()
			conn.registerNextPending[R](watchdog.currentTick + timeoutTicks, timeoutDuration)
		}
	}
}

/** Companion object hosting stateless helpers shared across [[Nio2ClusterBridgeCdm]]. */
object Nio2ClusterBridgeCdm {

	/** Extracts the underlying [[Throwable]] cause from a [[PipelinedTransmitter.NotDelivered]] failure report. */
	private[nio2] def extractNotDeliveredCause(report: PipelinedTransmitter.NotDelivered): Throwable = {
		report match {
			case PipelinedTransmitter.SerializationProblem(_, problem, _) => problem
			case PipelinedTransmitter.TransmissionFailure(_, cause) => cause
			case PipelinedTransmitter.ByteSourceProblem(_, cause) => cause
		}
	}

	/** Quietly closes all inbound-staged nested [[ByteSource]] instances carried by an unconsumed or rejected out-of-line batch. */
	private[nio2] def closeInboundNestedSourcesQuietly(sources: IArray[ByteSource]): Unit = {
		var index = 0
		while index < sources.length do {
			try sources(index).close() catch { case NonFatal(_) => () }
			index += 1
		}
	}
}
