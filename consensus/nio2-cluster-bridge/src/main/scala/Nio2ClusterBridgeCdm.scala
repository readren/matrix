package readren.consensus
package nio2

import readren.common.collections.ShortSequenceRingMap
import readren.common.{BlockingIoExecutor, ByteSource, ChunkedBufferByteSource, Maybe}
import readren.consensus.ConsensusClusterBridgeCdm
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, CoarseClock, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.*

import java.io.{Closeable, IOException}
import java.net.{InetSocketAddress, SocketAddress}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentHashMap, Executor, ExecutorService, Executors, ThreadFactory, TimeUnit, TimeoutException}
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.compiletime.deferred
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Component definition module implementing [[ConsensusClusterBridgeCdm]] over Java NIO.2 TCP channels.\
 * Coordinates peer and client handshakes, single-threaded [[sequencer]]-confined RPC state, adaptive record-batch encoding, and out-of-line [[ByteSource]] streaming via [[PipelinedTransmitter]] and [[Receiver]].\
 * Upholds both the "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads" invariants: DNS resolution ([[contactAddressOf]]), socket and file lifecycle calls, temporary staging file cleanup, pipelined inbound framing/deserialization continuations, outbound [[PipelinedTransmitter]] serialization, and non-empty [[RecordBatchEncodingStrategy.StagedOnCodecExecutor]] batch codec work all execute off [[sequencer]] and off the shared [[AsynchronousChannelGroup]] socket threads; hot-path socket I/O runs with `timeout = 0` and outbound peer RPCs use deadline ticks under a single coarse [[SchedulingExtension]] + [[CoarseClock]] watchdog rather than per-operation kernel or sequencer timers. */
trait Nio2ClusterBridgeCdm extends ConsensusClusterBridgeCdm { thisCdm =>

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

	/** NIO.2 implementation of [[ClusterBridge]] bound to a single local participant.\
	 * Accepts inbound peer and client connections, initiates outbound peer connections off [[sequencer]] on demand, and routes all consensus RPC state transitions on [[sequencer]] without blocking.
	 * @param boundParticipantId the [[ParticipantId]] of the local consensus participant served by this bridge.*/
	class Nio2ClusterBridge(override val boundParticipantId: ParticipantId) extends thisCdm.ClusterBridge { thisBridge =>

		/** In-flight outbound RPC promise paired with its coarse watchdog expiration tick, configured timeout duration, and socket generation.
		 * @param correlationId the 16-bit circular identifier matching the outbound request to its wire reply.
		 * @param deadlineTick the [[CoarseClock]] tick at or after which [[expireTimedOutRpcs]] fails this promise with a [[TimeoutException]].
		 * @param timeoutMillis the configured millisecond timeout reported in the [[TimeoutException]] message upon expiration. */
		private final class PendingRpc[R](
			val correlationId: CorrelationId,
			val deadlineTick: Long,
			val timeoutMillis: MilliDuration
		) extends sequencer.Captor[R] {
			/** Tracks the [[PeerConnection.connectionGeneration]] on which this RPC actually entered [[PipelinedTransmitter.transmit]], \
			 * so tie-breaking supersession fails only requests transmitted on the replaced socket and preserves queued slots. */
			var transmittedOnGeneration: Int = 0
		}

		/** FIFO slot in [[PeerConnection.outboundBacklog]] representing a pending outbound consensus RPC awaiting connection, async batch encoding, or head-of-line draining.
		 * @param correlationId the [[CorrelationId]] assigned to the pending RPC.
		 * @param records the raw consensus records to encode (empty for prepared non-batch RPCs).
		 * @param requestedStrategy the normalized [[RecordBatchEncodingStrategy]] chosen for this batch.
		 * @param snapshotOrNull non-null only for [[ClusterWireProtocol.InstallSnapshot]] requests so envelope sizing can measure [[SnapshotData]] without opening its payload stream.
		 * @param buildMessage factory assembling the final [[ClusterWireProtocol.ConsensusRpcRequest]] from `correlationId` and its placed [[RecordBatch]]. */
		private final class OutboundSlot(
			val correlationId: CorrelationId,
			val records: IArray[Record],
			val requestedStrategy: RecordBatchEncodingStrategy,
			val snapshotOrNull: SnapshotData[ParticipantId] | Null,
			val buildMessage: (CorrelationId, RecordBatch) => ConsensusRpcRequest
		) {
			/** Pre-built [[ClusterWireProtocol.ConsensusRpcRequest]] ready for immediate transmission when unstaged or non-batch, or `null` while awaiting batch encoding. */
			var preparedMessage: ConsensusRpcRequest | Null = null
			/** Pre-encoded [[EncodedRecordBatch]] ready for inline-vs-stream placement once async record encoding finishes, or `null` until resolved. */
			var encodedBatch: EncodedRecordBatch | Null = null
			/** Encoding or limit-check failure captured during batch preparation, delivered via [[PeerConnection.failPendingRequest]] in FIFO order on drain. */
			var encodingFailure: Throwable | Null = null
			/** Guard preventing duplicate [[PeerConnection.startAsyncEncoding]] submissions for this slot across reconnect or drain retries. */
			var encodingStarted: Boolean = false
			/** Cross-thread cancellation latch set on [[sequencer]] when [[PeerConnection.failAllPending]] clears the backlog and read on [[batchCodecExecutor]] so worker tasks skip uncached encoding and [[sequencer]] callbacks drop the slot cleanly without abandoning shared cache entries. */
			@volatile var isAbandoned: Boolean = false
		}

		/** Sequencer-confined measurement-only envelope byte-length measurer for [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]], replacing static headroom heuristics.
		 * Derives fixed non-batch envelope sizes by serializing dummy [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]] instances, and implements [[ByteSourceWriter]] to encode only length/count headers without opening or streaming payload channels (producing non-round-trippable byte counts solely for headroom sizing). */
		private object envelopeMeasurer extends Serializer.Writer(new RecyclableIdentityIntMap()), ByteSourceWriter {
			// Worst-case unused tail bytes per circular ring buffer when Serializer.Writer wraps to the next buffer for a contiguous primitive write.
			/** Maximum alignment slack bytes potentially left unused at a circular ring buffer boundary before a multi-byte primitive write. */
			private inline val MaxPrimitiveAlignmentLoss = Serializer.BUFFER_SIZE_REQUIRED_BY_MOST_DEMANDING_OPERATION - 1
			// ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR writes discriminator(1) + VLQ64(10 max) + VLQ32(5 max) = 16 bytes, whereas dummyMaxLengthInlineBatch writes discriminator(1) + VLQ32(5) = 6 bytes.
			/** Additional header byte margin between an out-of-line stream batch descriptor and the dummy inline batch descriptor used during envelope sizing. */
			private inline val IsolatedOutOfLineStreamHeaderMarginBytes = 10L

			/** Reusable single-buffer scratch window recycled across measurement passes. */
			private val scratchBuffer = ByteBuffer.allocate(64)
			/** Reference-deduplication policy matching [[SnapshotData]] wire serialization during envelope measurement. */
			private val snapshotValueOrReference: ValueOrReferenceTest[SnapshotData[ParticipantId]] =
				ValueOrReferenceTest.whenReference[SnapshotData[ParticipantId]]
			/** Cumulative serialized byte count across prior [[scratchBuffer]] flushes within the current measurement pass. */
			private var countedBytes: Long = 0L
			/** [[ProtocolVersion]] governing the active measurement pass. */
			private var currentVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT

			// Empty-chunk EncodedRecordBatch whose declared byteLength is Int.MaxValue so serialization writes the worst-case batch-length VLQ with zero payload bytes.
			/** Synthetic empty-payload inline [[RecordBatch]] carrying `Int.MaxValue` length to measure worst-case VLQ header overhead. */
			private val dummyMaxLengthInlineBatch: RecordBatch =
				RecordBatch.EncodedInline(new EncodedRecordBatch(ChunkedHeapWriter.EncodedPayload(IArray.empty, Int.MaxValue.toLong, IArray.empty), ProtocolVersion.OF_THIS_PROJECT))
			/** Synthetic [[SnapshotData]] instance used to subtract variable snapshot metadata size from fixed [[ClusterWireProtocol.InstallSnapshot]] envelope overhead. */
			private val dummySnapshot: SnapshotData[ParticipantId] = SnapshotData[ParticipantId](
				lastIncludedRecordIndex = 0L,
				lastIncludedRecordTerm = PRE_INIT,
				latestElectorateChange = SoleElectorateChange[ParticipantId](PRE_INIT, "", PRE_INIT, Set.empty, Set.empty),
				latestElectorateChangeIndex = 0L,
				stateMachineSnapshot = new ChunkedBufferByteSource(IArray.empty, 0L)
			)
			/** Synthetic [[ClusterWireProtocol.AppendRecords]] envelope template measured per protocol version. */
			private val dummyAppendRecords: ClusterWireMessage =
				new AppendRecords(CorrelationId.Initial, PRE_INIT, 0L, PRE_INIT, dummyMaxLengthInlineBatch, 0L, PRE_INIT)
			/** Synthetic [[ClusterWireProtocol.InstallSnapshot]] envelope template measured per protocol version. */
			private val dummyInstallSnapshot: ClusterWireMessage =
				new InstallSnapshot(CorrelationId.Initial, PRE_INIT, dummySnapshot, dummyMaxLengthInlineBatch, 0L, PRE_INIT)

			/** [[ProtocolVersion]] for which [[appendRecordsNonBatchBytes]] and [[installSnapshotFixedNonBatchBytes]] are currently cached. */
			private var measuredVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
			/** Cached non-batch serialized byte count for [[ClusterWireProtocol.AppendRecords]] under [[measuredVersion]]. */
			private var appendRecordsNonBatchBytes: Long = 0L
			/** Cached fixed non-batch serialized byte count for [[ClusterWireProtocol.InstallSnapshot]] excluding snapshot metadata under [[measuredVersion]]. */
			private var installSnapshotFixedNonBatchBytes: Long = 0L
			measureAndCacheEnvelopeConstants(measuredVersion)

			/** Returns the [[ProtocolVersion]] governing the active measurement pass. */
			override def governingVersion: ProtocolVersion = currentVersion

			/** Returns the current total measured byte position clamped to `Int.MaxValue`. */
			override def position: Int = math.min(Int.MaxValue.toLong, countedBytes + scratchBuffer.position().toLong).toInt

			/** Recycles [[scratchBuffer]] whenever fewer than `minimumRemaining` bytes remain, accumulating flushed bytes into [[countedBytes]]. */
			override protected def getBuffer(minimumRemaining: Int): ByteBuffer = {
				if scratchBuffer.remaining() < minimumRemaining then {
					countedBytes += scratchBuffer.position().toLong
					scratchBuffer.clear()
				}
				scratchBuffer
			}

			/** Measurement-only [[ByteSourceWriter.putByteSource]] encoding only `VLQ64(source.size)` without payload streaming. */
			override def putByteSource(source: ByteSource): Unit = {
				val size = source.size
				if size < 0 then throw new Serializer.SerializationException(position, s"ByteSource size cannot be negative ($size)")
				putUnsignedLongVlq(size)
			}

			/** Measurement-only [[ByteSourceWriter.putDeferredByteSources]] encoding only `VLQ32(sources.length)` without payload streaming. */
			override def putDeferredByteSources(sources: IArray[ByteSource]): Unit = {
				var index = 0
				while index < sources.length do {
					if sources(index).size <= 0L then {
						throw new Serializer.SerializationException(position, s"Deferred ByteSource at index $index must have positive size, got ${sources(index).size}")
					}
					index += 1
				}
				putUnsignedIntVlq(sources.length)
			}

			/** Resets writer state and returns the total serialized byte length produced by `encode` under `version`. */
			private def countSerializedBytes(version: ProtocolVersion)(encode: => Unit): Long = {
				resetDeduplication()
				scratchBuffer.clear()
				countedBytes = 0L
				currentVersion = version
				encode
				countedBytes + scratchBuffer.position().toLong
			}

			/** Pre-computes and caches the non-batch envelope byte constants for `version`. */
			private def measureAndCacheEnvelopeConstants(version: ProtocolVersion): Unit = {
				appendRecordsNonBatchBytes = countSerializedBytes(version) {
					clusterWireMessageSerializer.serialize(dummyAppendRecords, this)
				} + IsolatedOutOfLineStreamHeaderMarginBytes
				val dummySnapshotBytes = countSerializedBytes(version) {
					this.write(dummySnapshot)(using snapshotDataSerializer[ParticipantId], snapshotValueOrReference)
				}
				val dummyInstallSnapshotBytes = countSerializedBytes(version) {
					clusterWireMessageSerializer.serialize(dummyInstallSnapshot, this)
				}
				installSnapshotFixedNonBatchBytes = (dummyInstallSnapshotBytes - dummySnapshotBytes) + IsolatedOutOfLineStreamHeaderMarginBytes
				measuredVersion = version
			}

			/** Adds conservative ring-buffer boundary alignment slack to a raw `nonBatchBytes` envelope size. */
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

		/** Bound consensus participant delegate receiving inbound RPCs and client commands on [[sequencer]], or `null` when unbound. */
		private var boundDelegate: thisBridge.Delegate | Null = null
		/** Active listening server socket channel opened by [[start]], or `null` before start or after [[close]]. */
		private val serverChannelRef: AtomicReference[AsynchronousServerSocketChannel | Null] = new AtomicReference(null)
		/** Latch flag set on [[close]] to abort new accepts, outbound connects, watchdog ticks, and pending transport loops. */
		@volatile private var isClosed: Boolean = false

		/** Executor dedicated to off-sequencer blocking socket lifecycle operations (`open`, `connect`, `close`) and [[contactAddressOf]] lookups. */
		private val blockingIoExecutor: Executor = blockingIoExecutorFor(boundParticipantId)
		/** Worker pool dedicated to off-sequencer record-batch encoding/decoding and [[PipelinedTransmitter]] / [[Receiver]] serialization/deserialization offload. */
		private val batchCodecExecutor: ExecutorService = newBatchCodecExecutor(boundParticipantId)

		/** `true` when this bridge created [[channelGroup]] via [[newChannelGroup]] and must shut it down on [[close]]; `false` for externally injected groups. */
		private val ownsChannelGroup: Boolean = bridgeConfig.channelGroup.isEmpty

		/** Fixed-pool [[AsynchronousChannelGroup]] used for all server, peer, and client channels created by this bridge instance. */
		private val channelGroup: AsynchronousChannelGroup = bridgeConfig.channelGroup.getOrElse(newChannelGroup(boundParticipantId))

		/** Shared monotonic coarse tick clock advanced on [[sequencer]] and read lock-free by transport instances. */
		private val coarseClock: CoarseClock = new CoarseClock()

		/** Computes whole-tick threshold `ceil(timeoutMs / tickMs) + 1` so watchdog expiration never fires earlier than the configured millisecond bound (`actual >= expected`, firing within `[timeoutMs, timeoutMs + 2 * tickMs)` under steady ticking). */
		private inline def timeoutToTicks(timeoutMs: MilliDuration, tickMs: MilliDuration): Long =
			((timeoutMs + tickMs - 1L) / tickMs) + 1L

		/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.connectTimeout]] across TCP resolve/open/connect and version handshake. */
		private val connectTimeoutTicks: Long = timeoutToTicks(bridgeConfig.connectTimeout, bridgeConfig.watchdogTickInterval)

		/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.receiverTimeout]] across stalled steady-state socket reads. */
		private val receiverTimeoutTicks: Long = timeoutToTicks(bridgeConfig.receiverTimeout, bridgeConfig.watchdogTickInterval)

		/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.writeTimeout]] across stalled steady-state socket writes. */
		private val writeTimeoutTicks: Long = timeoutToTicks(bridgeConfig.writeTimeout, bridgeConfig.watchdogTickInterval)

		/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.fastRpcTimeout]] across outbound low-latency control and replication RPCs. */
		private val fastRpcTimeoutTicks: Long = timeoutToTicks(bridgeConfig.fastRpcTimeout, bridgeConfig.watchdogTickInterval)

		/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.snapshotRpcTimeout]] across outbound [[ClusterWireProtocol.InstallSnapshot]] RPCs. */
		private val snapshotRpcTimeoutTicks: Long = timeoutToTicks(bridgeConfig.snapshotRpcTimeout, bridgeConfig.watchdogTickInterval)

		/** Single-flight guard preventing overlapping watchdog sweep tasks on [[blockingIoExecutor]]. */
		private val sweepInFlight: java.util.concurrent.atomic.AtomicBoolean = new java.util.concurrent.atomic.AtomicBoolean(false)

		/** Periodic fixed-delay [[SchedulingExtension]] schedule driving [[coarseClock]], cancelled on [[close]]. */
		private var watchdogSchedule: Maybe[sequencer.Schedule] = Maybe.empty

		/** Active in-flight connect/handshake registrations monitored by [[runWatchdogSweep]] under [[connectTimeoutTicks]]. */
		private val trackedHandshakes: java.util.concurrent.ConcurrentHashMap.KeySetView[PendingHandshake, java.lang.Boolean] =
			ConcurrentHashMap.newKeySet[PendingHandshake]()

		/** Attached steady-state peer transports monitored by [[runWatchdogSweep]] for read/write stalls. */
		private val trackedPeerTransports: java.util.concurrent.ConcurrentHashMap.KeySetView[AttachedTransport, java.lang.Boolean] =
			ConcurrentHashMap.newKeySet[AttachedTransport]()

		/** Connected client connections monitored by [[runWatchdogSweep]] for read/write stalls. */
		private val trackedClientConnections: java.util.concurrent.ConcurrentHashMap.KeySetView[ClientConnection, java.lang.Boolean] =
			ConcurrentHashMap.newKeySet[ClientConnection]()

		/** Sequencer-confined per-record encoding cache shared across unaligned follower batches on this bridge instance. */
		private[nio2] val encodedRecordCache: EncodedRecordCache = new EncodedRecordCache(bridgeConfig.encodedRecordCacheMaxBytes)

		/** Known remote cluster peers retained across electorate transitions and active inbound handshakes, excluding [[boundParticipantId]]. */
		private var memorizedProbableParticipants: ListSet[ParticipantId] = ListSet.empty
		/** Latest active electorate peer set reported by [[onActiveElectorateChanged]] (excluding [[boundParticipantId]]), used to retain active members in [[memorizedProbableParticipants]] across transient socket faults. */
		private var activeElectoratePeers: Set[ParticipantId] = Set.empty
		/** Canonical [[sequencer]]-confined map of per-peer connection state keyed by remote [[ParticipantId]]. */
		private val peerConnections: mutable.Map[ParticipantId, PeerConnection] = mutable.Map.empty
		/** Flat [[sequencer]]-confined mirror of [[peerConnections]] values so [[expireTimedOutRpcs]] scans active connections by index with zero iterator allocations on idle ticks. */
		private val activePeerConnections: mutable.ArrayBuffer[PeerConnection] = mutable.ArrayBuffer.empty
		/** Active inbound client connections tracked for orderly teardown on [[close]]. */
		private val clientConnections: mutable.Set[ClientConnection] = mutable.Set.empty

		/** Handshake lifecycle state `0`: active and subject to [[connectTimeoutTicks]] watchdog expiration. */
		private inline val HandshakeActive = 0

		/** Handshake lifecycle state `1`: completed or torn down by normal handshake/error flow. */
		private inline val HandshakeCompleted = 1

		/** Handshake lifecycle state `2`: claimed and expired by the coarse watchdog sweep. */
		private inline val HandshakeTimedOut = 2

		/** Lock-free tracking record representing an outbound connect attempt (starting prior to [[contactAddressOf]]) or an inbound accepted handshake under [[connectTimeoutTicks]].\
		 * Pre-registering on [[sequencer]] before dispatching [[contactAddressOf]] ensures even hanging DNS lookups expire on schedule and close any late-opened socket immediately. */
		private final class PendingHandshake(
			val deadlineTick: Long,
			val onTimeout: TimeoutException => Unit
		) {
			/** Atomic state word (`HandshakeActive`, `HandshakeCompleted`, or `HandshakeTimedOut`) ensuring single-owner teardown vs. completion. */
			val state: AtomicInteger = new AtomicInteger(HandshakeActive)

			/** Cancellable socket slot populated once [[AsynchronousSocketChannel.open]] succeeds (or `null` if DNS/open has not completed yet). */
			val channelRef: AtomicReference[AsynchronousSocketChannel | Null] = new AtomicReference(null)

			/** Per-connection watchdog monitor passed to both [[Receiver]] and [[PipelinedTransmitter]] upon channel creation. */
			val watchdogMonitor: ChannelIoWatchdogMonitor = new ChannelIoWatchdogMonitor(coarseClock)

			/** Atomically transitions [[HandshakeActive]] to [[HandshakeCompleted]] and removes this record from [[trackedHandshakes]]; returns `false` if already completed or expired. */
			def tryComplete(): Boolean = {
				if state.compareAndSet(HandshakeActive, HandshakeCompleted) then {
					trackedHandshakes.remove(this)
					true
				} else {
					false
				}
			}
		}

		/** Immutable transport handle bound to a single socket generation so offloaded reception loops, handshake supersession, and teardown never race on mutable connection fields or trigger [[java.nio.channels.ReadPendingException]].
		 * @param generation monotonic [[PeerConnection.connectionGeneration]] assigned when this transport was attached.
		 * @param channel the underlying NIO.2 [[AsynchronousSocketChannel]] backing this transport generation.
		 * @param receiver the single-flight [[Receiver]] bound to `channel`.
		 * @param transmitter the pipelined [[PipelinedTransmitter]] bound to `channel`.
		 * @param watchdogMonitor the connection-scoped [[ChannelIoWatchdogMonitor]] reporting physical socket read/write progress.
		 * @param agreedVersion the highest mutually supported [[ProtocolVersion]] negotiated during handshake.
		 * @param remoteMaxInboundControlPackageBytes the remote peer's advertised control-package capacity in bytes.
		 * @param origin whether this socket was accepted inbound or initiated outbound. */
		private final class AttachedTransport(
			val generation: Int,
			val channel: AsynchronousSocketChannel,
			val receiver: Receiver,
			val transmitter: PipelinedTransmitter[ClusterWireMessage],
			val watchdogMonitor: ChannelIoWatchdogMonitor,
			val agreedVersion: ProtocolVersion,
			val remoteMaxInboundControlPackageBytes: Int,
			val origin: ChannelOrigin
		)

		/** Lazily starts the coarse periodic watchdog schedule on [[sequencer]].\
		 * Advances [[coarseClock]], dispatches [[runWatchdogSweep]] onto [[blockingIoExecutor]] via [[BlockingIoExecutor.tryExecute]], and runs [[expireTimedOutRpcs]] on [[sequencer]] (a zero-allocation-when-idle scan bounded by [[ConsensusParticipantSdm.maxInFlightAppendsPerPeer]] and cluster size). */
		private def ensureWatchdogStarted(): Unit = {
			assert(sequencer.isInSequence)
			if !isClosed && watchdogSchedule.isEmpty then {
				val schedule = sequencer.newFixedDelaySchedule(bridgeConfig.watchdogTickInterval, bridgeConfig.watchdogTickInterval)
				watchdogSchedule = Maybe.some(schedule)
				sequencer.schedule(schedule) { _ =>
					if !isClosed then {
						val now = coarseClock.advanceTick()
						if sweepInFlight.compareAndSet(false, true) then {
							if !BlockingIoExecutor.tryExecute(blockingIoExecutor, () => runWatchdogSweep(now)) then {
								// Periodic watchdog sweeps are droppable on executor rejection; release the single-flight gate so a subsequent tick can retry.
								sweepInFlight.set(false)
							}
						}
						expireTimedOutRpcs(now)
					}
				}
			}
		}

		/** Scans [[activePeerConnections]] on [[sequencer]] to fail outbound RPCs whose [[PendingRpc.deadlineTick]] has arrived at `now`.\
		 * Performs zero allocations when no RPC has expired, removes expired entries synchronously before posting each [[PendingRpc.trapSync]] onto its own [[sequencer.run]] turn, and relies on [[ConsensusParticipantSdm.maxInFlightAppendsPerPeer]] (default `2`) keeping total in-flight RPCs small across typical clusters. */
		private def expireTimedOutRpcs(now: Long): Unit = {
			assert(sequencer.isInSequence)
			// ConsensusParticipantSdm.maxInFlightAppendsPerPeer (default 2) keeps total in-flight RPCs small even at ~50 peers,
			// so scanning activePeerConnections by index directly avoids secondary timeout-queue bookkeeping and allocations on hot RPC paths.
			var expired: mutable.ArrayBuffer[(PeerConnection, PendingRpc[?])] | Null = null
			var connIndex = 0
			val connCount = activePeerConnections.length
			while connIndex < connCount do {
				val conn = activePeerConnections(connIndex)
				conn.pendingRequests.foreachValue { pending =>
					if (now - pending.deadlineTick) >= 0L then {
						// Collect lazily outside the inner map scan so conn.pendingRequests is never mutated during iteration.
						if expired eq null then expired = new mutable.ArrayBuffer[(PeerConnection, PendingRpc[?])]()
						expired.nn.addOne((conn, pending))
					}
				}
				connIndex += 1
			}
			if expired ne null then {
				val toExpire = expired.nn
				var index = 0
				while index < toExpire.length do {
					val (conn, pending) = toExpire(index)
					// Remove synchronously on the tick turn so PeerConnection.drainOutboundBacklog skips timed-out slots immediately,
					// subsequent ticks cannot double-expire this RPC, and late replies in PeerConnection.startReceiving cannot race with the timeout.
					conn.pendingRequests.remove(pending.correlationId.toShort)
					val peerId = conn.peerId
					val corrId = pending.correlationId
					val timeoutMillis = pending.timeoutMillis
					// Captor.trapSync invokes subscribers synchronously (DoerCorePart.scala), whereas StandardSchedulingDp's fixed-delay wrapper
					// re-throws uncaught exceptions into ScheduledExecutorService.scheduleWithFixedDelay—which permanently stops all future ticks
					// and would freeze coarseClock. Posting each trapSync on sequencer.run isolates subscriber exceptions, avoids sweep re-entrancy,
					// and yields across turns during timeout bursts.
					sequencer.run {
						pending.asInstanceOf[sequencer.Captor[Any]].trapSync(
							new TimeoutException(s"RPC to $peerId with CorrelationId $corrId timed out after ${timeoutMillis}ms")
						)
					}
					index += 1
				}
			}
		}

		/** Off-sequencer watchdog sweep inspecting active [[trackedHandshakes]], [[trackedPeerTransports]], and [[trackedClientConnections]] and closing expired sockets directly on [[blockingIoExecutor]]. */
		private def runWatchdogSweep(now: Long): Unit = {
			try {
				if !isClosed then {
					val hsIter = trackedHandshakes.iterator()
					while hsIter.hasNext do {
						val hs = hsIter.next()
						if (now - hs.deadlineTick) >= 0L && hs.state.compareAndSet(HandshakeActive, HandshakeTimedOut) then {
							trackedHandshakes.remove(hs)
							val timeoutExc = new TimeoutException(s"Handshake timed out after ${bridgeConfig.connectTimeout}ms")
							hs.watchdogMonitor.markTimedOut(timeoutExc)
							val ch = hs.channelRef.getAndSet(null)
							if ch ne null then try ch.close() catch { case NonFatal(_) => () }
							hs.onTimeout(timeoutExc)
						}
					}

					val peerIter = trackedPeerTransports.iterator()
					while peerIter.hasNext do {
						val transport = peerIter.next()
						val readExpired = transport.watchdogMonitor.isReadExpired(now, receiverTimeoutTicks)
						val writeExpired = transport.watchdogMonitor.isWriteExpired(now, writeTimeoutTicks)
						if readExpired || writeExpired then {
							trackedPeerTransports.remove(transport)
							if readExpired then {
								transport.watchdogMonitor.markTimedOut(new TimeoutException(s"Peer read timed out after ${bridgeConfig.receiverTimeout}ms"))
							}
							if writeExpired then {
								transport.watchdogMonitor.markTimedOut(new TimeoutException(s"Peer write timed out after ${bridgeConfig.writeTimeout}ms"))
							}
							try transport.channel.close() catch { case NonFatal(_) => () }
						}
					}

					val clientIter = trackedClientConnections.iterator()
					while clientIter.hasNext do {
						val client = clientIter.next()
						val readExpired = client.watchdogMonitor.isReadExpired(now, receiverTimeoutTicks)
						val writeExpired = client.watchdogMonitor.isWriteExpired(now, writeTimeoutTicks)
						if readExpired || writeExpired then {
							trackedClientConnections.remove(client)
							if readExpired then {
								client.watchdogMonitor.markTimedOut(new TimeoutException(s"Client read timed out after ${bridgeConfig.receiverTimeout}ms"))
							}
							if writeExpired then {
								client.watchdogMonitor.markTimedOut(new TimeoutException(s"Client write timed out after ${bridgeConfig.writeTimeout}ms"))
							}
							try client.channel.close() catch { case NonFatal(_) => () }
						}
					}
				}
			} finally {
				sweepInFlight.set(false)
			}
		}

		/** Guarantees closing `channel` off [[sequencer]] via [[BlockingIoExecutor.executeAlways]] so [[sequencer]] never executes blocking socket close I/O inline. */
		private def closeChannelAsync(channel: Closeable | Null): Unit = {
			if channel ne null then {
				BlockingIoExecutor.executeAlways(
					blockingIoExecutor,
					() => try channel.close() catch { case NonFatal(_) => () }
				)
			}
		}

		/** Returns the set of remote cluster participant identifiers known to this bridge. */
		override def getOtherProbableParticipants: ListSet[ParticipantId] = memorizedProbableParticipants

		/** Binds `delegate` as the recipient of inbound consensus RPCs and client requests on [[sequencer]]. */
		override def setBound(delegate: thisBridge.Delegate): Unit = {
			boundDelegate = delegate
		}

		/** Clears the active [[boundDelegate]] so subsequent inbound requests close staged resources and drop cleanly. */
		override def removeBound(): Unit = {
			boundDelegate = null
		}

		/** Synchronizes [[activeElectoratePeers]] and [[memorizedProbableParticipants]] with `change`, pruning excluded peers upon [[SoleElectorateChange]]. */
		override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
			change match {
				case sole: SoleElectorateChange[ParticipantId] =>
					val activePeers = sole.activeParticipants - boundParticipantId
					activeElectoratePeers = activePeers
					memorizedProbableParticipants = memorizedProbableParticipants.filter(activePeers.contains) ++ activePeers
				case joint: JointElectorateChange[ParticipantId] =>
					val activePeers = joint.activeParticipants - boundParticipantId
					activeElectoratePeers = activePeers
					memorizedProbableParticipants = memorizedProbableParticipants ++ activePeers
			}
		}

		/** Initiates orderly bridge shutdown via [[close]] when the consensus participant reaches quiescence. */
		override def onQuiesced(motive: Try[String]): Unit = close()

		/** Schedules a cancellable retry wake-up callback on [[sequencer]] after the backoff delay configured for `reason`.\
		 * Intentionally uses [[SchedulingExtension.schedule]] rather than [[coarseClock]] because retry loops use sub-tick delays (e.g., [[ClusterBridgeConfig.replicationLoopRetryDelay]]) and run only on cold backoff paths. */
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

		/** Opens the server socket channel on [[localBindAddress]] bound to [[channelGroup]] (if not already started) and begins accepting inbound peer and client connections.\
		 * Bootstrap-only method intended to be called from host initialization outside [[sequencer]]. */
		def start(): Unit = {
			if serverChannelRef.get() == null then {
				val ssc = AsynchronousServerSocketChannel.open(channelGroup).bind(localBindAddress)
				if serverChannelRef.compareAndSet(null, ssc) then {
					sequencer.run {
						ensureWatchdogStarted()
					}
					acceptNext(ssc)
				} else {
					try ssc.close() catch { case NonFatal(_) => () }
				}
			}
		}

		/** Returns the actual bound local [[SocketAddress]] of the active server channel (useful when [[localBindAddress]] uses ephemeral port `0`), falling back to [[localBindAddress]] if not open. */
		def localAddress: SocketAddress = {
			val ch = serverChannelRef.get()
			if ch != null && ch.isOpen then ch.getLocalAddress else localBindAddress
		}

		/** Stops accepting new connections, cancels the coarse watchdog, and schedules orderly off-sequencer teardown of the server socket, all peer/client/handshake sockets, the batch codec executor, and any bridge-owned [[channelGroup]]. */
		def close(): Unit = {
			isClosed = true
			val ssc = serverChannelRef.getAndSet(null)
			val closeServerSync = !sequencer.isInSequence
			if closeServerSync && (ssc != null) then {
				try ssc.close() catch { case NonFatal(_) => () }
			}
			// Teardown mutates connection maps and fails pending Captors, so it must execute on sequencer rather than the caller's thread.
			sequencer.run {
				watchdogSchedule.foreach(sequencer.cancel)
				watchdogSchedule = Maybe.empty

				val socketsToClose = mutable.ArrayBuffer[Closeable]()
				if !closeServerSync && (ssc != null) then socketsToClose.addOne(ssc)

				val hsIter = trackedHandshakes.iterator()
				while hsIter.hasNext do {
					val hs = hsIter.next()
					hs.tryComplete()
					val ch = hs.channelRef.getAndSet(null)
					if ch ne null then socketsToClose.addOne(ch)
				}
				trackedHandshakes.clear()
				trackedPeerTransports.clear()
				trackedClientConnections.clear()

				for conn <- thisBridge.peerConnections.values.toArray do {
					conn.detachAndFailAllPendingForShutdown().foreach(socketsToClose.addOne)
				}
				thisBridge.peerConnections.clear()
				thisBridge.activePeerConnections.clear()
				for client <- clientConnections.toArray do {
					socketsToClose.addOne(client.detachForShutdown())
				}
				thisBridge.clientConnections.clear()
				thisBridge.activeElectoratePeers = Set.empty
				thisBridge.memorizedProbableParticipants = ListSet.empty
				thisBridge.encodedRecordCache.clear()
				batchCodecExecutor.shutdown()

				if socketsToClose.nonEmpty || ownsChannelGroup then {
					// Close every channel before shutting down a bridge-owned channelGroup so callbacks unwind cleanly off sequencer.
					BlockingIoExecutor.executeAlways(
						blockingIoExecutor,
						() => {
							for ch <- socketsToClose do {
								try ch.close() catch { case NonFatal(_) => () }
							}
							if ownsChannelGroup then {
								try {
									channelGroup.shutdown()
									if !channelGroup.awaitTermination(500L, TimeUnit.MILLISECONDS) then {
										channelGroup.shutdownNow()
									}
								} catch {
									case NonFatal(_) => ()
								}
							}
						}
					)
				}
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
		private def determineAgreedVersion(peerVersions: Set[ProtocolVersion]): Maybe[ProtocolVersion] = {
			var best: Maybe[ProtocolVersion] = Maybe.empty
			for v <- bridgeConfig.supportedVersions do {
				if peerVersions.contains(v) && (best.isEmpty || ProtocolVersion.newerFirstOrdering.lt(v, best.get)) then {
					best = Maybe.some(v)
				}
			}
			best
		}

		/** Quietly closes all inbound-staged nested [[ByteSource]] instances carried by an unconsumed or rejected out-of-line batch. */
		private def closeInboundNestedSourcesQuietly(sources: IArray[ByteSource]): Unit = {
			var index = 0
			while index < sources.length do {
				try sources(index).close() catch { case NonFatal(_) => () }
				index += 1
			}
		}

		/** Quietly closes any staged batch or snapshot [[ByteSource]] resources carried by an unexpected inbound request message. */
		private def closeInboundRequestResourcesQuietly(message: ClusterWireMessage): Unit = {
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

		/** Creates a [[PipelinedTransmitter]] and [[Receiver]] for an accepted TCP socket, performs the initial peer or client version handshake under the coarse watchdog, and hands the same [[Receiver]]/[[PipelinedTransmitter]] pair to [[hatchAcceptedPeer]] or [[hatchAcceptedClient]]. */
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

			val handshake = new PendingHandshake(
				deadlineTick = coarseClock.currentTick + connectTimeoutTicks,
				onTimeout = _ => ()
			)
			handshake.channelRef.set(socketChannel)
			val monitor = handshake.watchdogMonitor

			val transmitter = new PipelinedTransmitter[ClusterWireMessage](
				socketChannel,
				transmitterContext,
				capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
				ringMaxLength = bridgeConfig.maxRingLengthForTransmission,
				ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
				streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
				maxGatheringBuffers = bridgeConfig.maxGatheringBuffers,
				serializationExecutor = Maybe.some(batchCodecExecutor),
				socketWriteObserver = monitor
			)
			val receiver = new Receiver(
				socketChannel,
				receiverContext,
				capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
				ringMaxLength = bridgeConfig.maxRingLengthForReception,
				ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
				allocationLimits = bridgeConfig.allocationLimits,
				byteSinkAllocator = bridgeConfig.inboundStagingAllocator,
				streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
				pipelinedContinuationExecutor = Maybe.some(batchCodecExecutor),
				blockingIoExecutor = blockingIoExecutor,
				socketReadObserver = monitor
			)

			trackedHandshakes.add(handshake)
			if isClosed && handshake.tryComplete() then {
				closeChannelAsync(socketChannel)
				return
			}

			// Reuse the handshake Receiver and PipelinedTransmitter directly with timeout = 0 under the coarse watchdog so bytes already buffered after handshake are preserved.
			try {
				receiver.receive[ClusterWireMessage](
					ProtocolVersion.OF_THIS_PROJECT,
					0L,
					TimeUnit.MILLISECONDS
				) {
					case PeerHandshake(remotePeerId, remoteVersions, remoteMaxInboundControlBytes) =>
						if !handshake.tryComplete() then {
							closeChannelAsync(socketChannel)
						} else {
							val agreedOpt = determineAgreedVersion(remoteVersions)
							if agreedOpt.isEmpty then {
								transmitter.transmit(
									HandshakeReject(s"Incompatible protocol version(s): $remoteVersions"),
									ProtocolVersion.OF_THIS_PROJECT
								) { _ =>
									closeChannelAsync(socketChannel)
								}(using clusterWireMessageSerializer)
							} else {
								val agreedVersion = agreedOpt.get
								val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
								transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
								sequencer.run {
									hatchAcceptedPeer(remotePeerId, socketChannel, receiver, transmitter, monitor, agreedVersion, remoteMaxInboundControlBytes)
								}
							}
						}

					case ClientHandshake(clientVersions) =>
						if !handshake.tryComplete() then {
							closeChannelAsync(socketChannel)
						} else {
							val agreedOpt = determineAgreedVersion(clientVersions)
							if agreedOpt.isEmpty then {
								transmitter.transmit(
									HandshakeReject(s"Incompatible protocol version(s): $clientVersions"),
									ProtocolVersion.OF_THIS_PROJECT
								) { _ =>
									closeChannelAsync(socketChannel)
								}(using clusterWireMessageSerializer)
							} else {
								val agreedVersion = agreedOpt.get
								val ack = HandshakeAck(boundParticipantId, agreedVersion, bridgeConfig.localReceiverControlCapacity)
								transmitter.transmit(ack, agreedVersion) { _ => () }(using clusterWireMessageSerializer)
								sequencer.run {
									hatchAcceptedClient(socketChannel, receiver, transmitter, monitor, agreedVersion)
								}
							}
						}

					case fault: Receiver.Fault =>
						handshake.tryComplete()
						closeChannelAsync(socketChannel)

					case other: ClusterWireMessage =>
						handshake.tryComplete()
						closeInboundRequestResourcesQuietly(other)
						closeChannelAsync(socketChannel)
				}(using clusterWireMessageDeserializer)
			} catch {
				case NonFatal(_) =>
					if handshake.tryComplete() then closeChannelAsync(socketChannel)
			}
		}

		/** Attaches an accepted peer channel to the canonical [[PeerConnection]] for `remotePeerId`, applying deterministic simultaneous-connect tie-breaking if a connection is already active. */
		private def hatchAcceptedPeer(
			remotePeerId: ParticipantId,
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage],
			watchdogMonitor: ChannelIoWatchdogMonitor,
			agreedVersion: ProtocolVersion,
			remoteMaxInboundControlBytes: Int
		): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				closeChannelAsync(socketChannel)
			} else {
				ensureWatchdogStarted()
				val conn = getOrCreatePeerConnection(remotePeerId)
				if conn.isConnected then {
					// Total-order tie-breaker: when boundParticipantId > remotePeerId, the accepted channel wins so both peers retain the exact same socket.
					val cmp = participantIdComparator.compare(boundParticipantId, remotePeerId)
					if cmp > 0 then {
						val transport = conn.attach(socketChannel, receiver, transmitter, watchdogMonitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.ACCEPTED)
						memorizedProbableParticipants = memorizedProbableParticipants + remotePeerId
						conn.startReceiving(transport)
					} else {
						closeChannelAsync(socketChannel)
					}
				} else {
					val transport = conn.attach(socketChannel, receiver, transmitter, watchdogMonitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.ACCEPTED)
					memorizedProbableParticipants = memorizedProbableParticipants + remotePeerId
					conn.startReceiving(transport)
				}
			}
		}

		/** Registers an accepted client connection and arms its inbound command/electorate-change reception loop. */
		private def hatchAcceptedClient(
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage],
			watchdogMonitor: ChannelIoWatchdogMonitor,
			agreedVersion: ProtocolVersion
		): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				closeChannelAsync(socketChannel)
			} else {
				ensureWatchdogStarted()
				val client = new ClientConnection(socketChannel, receiver, transmitter, watchdogMonitor, agreedVersion)
				clientConnections.add(client)
				trackedClientConnections.add(client)
				client.startReceiving()
			}
		}

		/** Returns the single canonical [[PeerConnection]] for `peerId`, creating one and registering it in [[peerConnections]] and [[activePeerConnections]] if absent. */
		private def getOrCreatePeerConnection(peerId: ParticipantId): PeerConnection = {
			assert(sequencer.isInSequence)
			peerConnections.get(peerId) match {
				case Some(existing) => existing
				case None =>
					val created = new PeerConnection(peerId, ChannelOrigin.INITIATED)
					peerConnections.put(peerId, created)
					activePeerConnections.addOne(created)
					created
			}
		}

		/** Removes `peerId` -> `expectedConn` from [[peerConnections]] and [[activePeerConnections]] when still mapped to that instance. */
		private def removePeerConnection(peerId: ParticipantId, expectedConn: PeerConnection): Unit = {
			assert(sequencer.isInSequence)
			if peerConnections.get(peerId).contains(expectedConn) then {
				peerConnections.remove(peerId)
				val idx = activePeerConnections.indexOf(expectedConn)
				if idx >= 0 then {
					val lastIdx = activePeerConnections.length - 1
					if idx != lastIdx then activePeerConnections(idx) = activePeerConnections(lastIdx)
					activePeerConnections.remove(lastIdx)
				}
			}
		}

		/** Fails an in-progress outbound connect attempt if still unmatched and unattached, removing `conn` from routing tables before trapping pending promises so synchronous `Captor.trapSync` retries register a fresh tracked connection instead of being evicted or orphaned. */
		private def failOutboundConnectAttempt(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int, cause: Throwable): Unit = {
			assert(sequencer.isInSequence)
			if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
				conn.isConnecting = false
				removePeerConnection(peerId, conn)
				conn.failAllPending(cause)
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

		/** Pre-registers a [[PendingHandshake]] on [[sequencer]] before dispatching TCP resolution, channel opening, and connection initiation onto [[blockingIoExecutor]] so even hanging DNS lookups expire under `connectTimeout`. */
		private def startOutboundConnect(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int): Unit = {
			assert(sequencer.isInSequence)
			if isClosed then {
				removePeerConnection(peerId, conn)
				conn.failAllPending(new ClosedChannelException())
			} else {
				ensureWatchdogStarted()
				conn.isConnecting = true
				val handshake = new PendingHandshake(
					deadlineTick = coarseClock.currentTick + connectTimeoutTicks,
					onTimeout = timeoutExc => {
						sequencer.run {
							if !isClosed then failOutboundConnectAttempt(peerId, conn, connectAttemptId, timeoutExc)
						}
					}
				)
				trackedHandshakes.add(handshake)
				BlockingIoExecutor.executeStrictly(
					blockingIoExecutor,
					() => initiateOutboundConnectAsync(peerId, conn, connectAttemptId, handshake)
				) { cause =>
					// Outbound connection initiation is forward-progress I/O: do not bypass a rejecting blockingIoExecutor; clean up the pending handshake and fail queued requests immediately on sequencer.
					if handshake.tryComplete() then {
						trackedHandshakes.remove(handshake)
						failOutboundConnectAttempt(peerId, conn, connectAttemptId, cause)
					}
				}
			}
		}

		/** Resolves [[contactAddressOf]], opens the client [[AsynchronousSocketChannel]] on [[channelGroup]], and initiates non-blocking connect and handshake off [[sequencer]]. */
		private def initiateOutboundConnectAsync(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int, handshake: PendingHandshake): Unit = {
			if !isClosed && handshake.state.get() == HandshakeActive then {
				try {
					val targetAddress = contactAddressOf(peerId)
					if isClosed then {
						if handshake.tryComplete() then {
							sequencer.run {
								failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
							}
						}
					} else if handshake.state.get() != HandshakeActive then {
						// Watchdog already expired during DNS lookup in contactAddressOf and triggered handshake.onTimeout.
						()
					} else {
						val clientChannel = AsynchronousSocketChannel.open(channelGroup)
						handshake.channelRef.set(clientChannel)
						// Double-check state AFTER publishing clientChannel into channelRef so a concurrent sweep cannot miss closing it.
						if isClosed then {
							handshake.tryComplete()
							handshake.channelRef.compareAndSet(clientChannel, null)
							try clientChannel.close() catch { case NonFatal(_) => () }
							sequencer.run {
								failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
							}
						} else if handshake.state.get() != HandshakeActive then {
							handshake.channelRef.compareAndSet(clientChannel, null)
							try clientChannel.close() catch { case NonFatal(_) => () }
						} else {
							clientChannel.connect(targetAddress, null, new CompletionHandler[Void, Null] {
								override def completed(result: Void, attachment: Null): Unit = {
									if isClosed || handshake.state.get() != HandshakeActive then {
										handshake.tryComplete()
										handshake.channelRef.compareAndSet(clientChannel, null)
										closeChannelAsync(clientChannel)
										if isClosed then {
											sequencer.run {
												failOutboundConnectAttempt(peerId, conn, connectAttemptId, new ClosedChannelException())
											}
										}
									} else {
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

										val monitor = handshake.watchdogMonitor
										val transmitter = new PipelinedTransmitter[ClusterWireMessage](
											clientChannel,
											transmitterContext,
											capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
											ringMaxLength = bridgeConfig.maxRingLengthForTransmission,
											ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
											streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
											maxGatheringBuffers = bridgeConfig.maxGatheringBuffers,
											serializationExecutor = Maybe.some(batchCodecExecutor),
											socketWriteObserver = monitor
										)
										val receiver = new Receiver(
											clientChannel,
											receiverContext,
											capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
											ringMaxLength = bridgeConfig.maxRingLengthForReception,
											ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
											allocationLimits = bridgeConfig.allocationLimits,
											byteSinkAllocator = bridgeConfig.inboundStagingAllocator,
											streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
											pipelinedContinuationExecutor = Maybe.some(batchCodecExecutor),
											blockingIoExecutor = blockingIoExecutor,
											socketReadObserver = monitor
										)
										if handshake.state.get() != HandshakeActive then {
											closeChannelAsync(clientChannel)
										} else {
											try {
												val handshakeMessage = PeerHandshake(boundParticipantId, bridgeConfig.supportedVersions, bridgeConfig.localReceiverControlCapacity)
												transmitter.transmit(handshakeMessage, ProtocolVersion.OF_THIS_PROJECT) {
													case PipelinedTransmitter.Delivered => ()
													case notDelivered: PipelinedTransmitter.NotDelivered =>
														val wonCompletion = handshake.tryComplete()
														handshake.channelRef.compareAndSet(clientChannel, null)
														closeChannelAsync(clientChannel)
														if wonCompletion then {
															val cause = extractNotDeliveredCause(notDelivered)
															val failureExc: Throwable = cause match {
																case te: TimeoutException => te
																case other => new IOException(s"Failed to transmit outbound handshake to $peerId: $notDelivered", other)
															}
															sequencer.run {
																failOutboundConnectAttempt(peerId, conn, connectAttemptId, failureExc)
															}
														}
												}(using clusterWireMessageSerializer)

												// Reuse the handshake Receiver and PipelinedTransmitter directly with timeout = 0 under the coarse watchdog.
												receiver.receive[ClusterWireMessage](
													ProtocolVersion.OF_THIS_PROJECT,
													0L,
													TimeUnit.MILLISECONDS
												) {
													case HandshakeAck(_, agreedVersion, remoteMaxInboundControlBytes) =>
														if !handshake.tryComplete() then {
															closeChannelAsync(clientChannel)
														} else if !bridgeConfig.supportedVersions.contains(agreedVersion) then {
															closeChannelAsync(clientChannel)
															sequencer.run {
																failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId agreed on unsupported protocol version: $agreedVersion"))
															}
														} else {
															sequencer.run {
																if isClosed then {
																	closeChannelAsync(clientChannel)
																	conn.isConnecting = false
																	removePeerConnection(peerId, conn)
																	conn.failAllPending(new ClosedChannelException())
																} else if conn.isConnected then {
																	val cmp = participantIdComparator.compare(boundParticipantId, peerId)
																	if cmp > 0 then {
																		// Existing accepted channel wins tie-breaker; close this redundant initiated channel and drain any pending slots on conn.
																		closeChannelAsync(clientChannel)
																		conn.isConnecting = false
																		conn.drainOutboundBacklog()
																	} else {
																		// Newly initiated channel wins tie-breaker over existing accepted channel.
																		val transport = conn.attach(clientChannel, receiver, transmitter, monitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.INITIATED)
																		memorizedProbableParticipants = memorizedProbableParticipants + peerId
																		conn.startReceiving(transport)
																	}
																} else {
																	val transport = conn.attach(clientChannel, receiver, transmitter, monitor, agreedVersion, remoteMaxInboundControlBytes, ChannelOrigin.INITIATED)
																	memorizedProbableParticipants = memorizedProbableParticipants + peerId
																	conn.startReceiving(transport)
																}
															}
														}

													case HandshakeReject(reason) =>
														val wonCompletion = handshake.tryComplete()
														closeChannelAsync(clientChannel)
														if wonCompletion then {
															sequencer.run {
																failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId rejected handshake: $reason"))
															}
														}

													case fault: Receiver.Fault =>
														val wonCompletion = handshake.tryComplete()
														closeChannelAsync(clientChannel)
														if wonCompletion then {
															val faultExc: Throwable = fault match {
																case Receiver.ReceptionFailure(_, _, _, te: TimeoutException) => te
																case other => new IOException(s"Peer $peerId connection fault during handshake: $other")
															}
															sequencer.run {
																failOutboundConnectAttempt(peerId, conn, connectAttemptId, faultExc)
															}
														}

													case other: ClusterWireMessage =>
														val wonCompletion = handshake.tryComplete()
														closeInboundRequestResourcesQuietly(other)
														closeChannelAsync(clientChannel)
														if wonCompletion then {
															sequencer.run {
																failOutboundConnectAttempt(peerId, conn, connectAttemptId, new IOException(s"Peer $peerId sent unexpected initial message: $other"))
															}
														}
												}(using clusterWireMessageDeserializer)
											} catch {
												case NonFatal(exc) =>
													val wonCompletion = handshake.tryComplete()
													handshake.channelRef.compareAndSet(clientChannel, null)
													closeChannelAsync(clientChannel)
													if wonCompletion then {
														sequencer.run {
															failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
														}
													}
											}
										}
									}
								}

								override def failed(exc: Throwable, attachment: Null): Unit = {
									val wonCompletion = handshake.tryComplete()
									handshake.channelRef.compareAndSet(clientChannel, null)
									closeChannelAsync(clientChannel)
									if wonCompletion then {
										sequencer.run {
											failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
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
								failOutboundConnectAttempt(peerId, conn, connectAttemptId, exc)
							}
						}
				}
			}
		}

		extension (destinationId: ParticipantId) {

			/** Sends a `HowAreYou` state-inquiry RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
				executeOutboundPreparedRpc[StateInfo](destinationId, corrId => HowAreYou(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout, fastRpcTimeoutTicks)
			}

			/** Sends a `RequestBallot` leader-election RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
				executeOutboundPreparedRpc[Ballot](destinationId, corrId => RequestBallot(corrId, inquirerInfo), bridgeConfig.fastRpcTimeout, fastRpcTimeoutTicks)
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
					fastRpcTimeoutTicks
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
					snapshotRpcTimeoutTicks
				)
			}

			/** Sends a `PermitQuiescence` authorization RPC to `destinationId` governed by [[ClusterBridgeConfig.fastRpcTimeout]]. */
			override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
				executeOutboundPreparedRpc[Unit](
					destinationId,
					corrId => PermitQuiescence(corrId, indexOfGrantedSec),
					bridgeConfig.fastRpcTimeout,
					fastRpcTimeoutTicks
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
				val conn = getOrCreatePeerConnection(destinationId)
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
				val conn = getOrCreatePeerConnection(destinationId)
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
			ensureWatchdogStarted()
			conn.registerNextPending[R](coarseClock.currentTick + timeoutTicks, timeoutDuration)
		}

		/** Canonical, [[sequencer]]-confined per-peer connection state owning correlation-ID progression, pending RPC tracking, FIFO outbound batch staging, and socket generation lifecycle.
		 * Simultaneous-connect tie-breaking swaps the underlying transport handles on this single instance rather than allocating separate connection objects.
		 * @param peerId the remote participant's identifier.
		 * @param origin whether this connection was initially created as outbound-initiated or inbound-accepted. */
		private final class PeerConnection(val peerId: ParticipantId, var origin: ChannelOrigin) {
			/** Currently attached transport generation, or `null` when disconnected or awaiting connection completion. */
			private var activeTransport: AttachedTransport | Null = null
			/** `true` while an outbound connection attempt is in progress for this peer. */
			var isConnecting: Boolean = false
			/** Monotonic identifier distinguishing outbound connect attempts so stale async connect completions/failures are ignored. */
			var activeConnectAttemptId: Int = 0
			/** Incremented on every [[attach]] or [[closeSilently]] so delayed async callbacks from superseded sockets are ignored. */
			var connectionGeneration: Int = 0

			/** Returns `true` when an [[AttachedTransport]] is currently bound to this peer connection. */
			inline def isConnected: Boolean = activeTransport != null

			/** In-flight outbound [[PendingRpc]] promises awaiting wire replies or coarse watchdog expiration, keyed by their circular 16-bit [[CorrelationId]]. */
			val pendingRequests: ShortSequenceRingMap[PendingRpc[?]] =
				new ShortSequenceRingMap[PendingRpc[?]](initialNextKey = CorrelationId.Initial.next.toShort)
			/** FIFO queue of outbound RPC slots waiting for connection establishment, async batch encoding, or head-of-line draining. */
			val outboundBacklog: mutable.ArrayDeque[OutboundSlot] = mutable.ArrayDeque.empty

			/** Allocates the next circular 16-bit [[CorrelationId]], constructs and registers the corresponding [[PendingRpc]] in [[pendingRequests]], and fails any uncompleted earlier RPC evicted when the 32,768-entry sequence window is exhausted. */
			def registerNextPending[R](deadlineTick: Long, timeoutDuration: MilliDuration): PendingRpc[R] = {
				val corrId = CorrelationId(pendingRequests.nextKey)
				val pendingRpc = new PendingRpc[R](corrId, deadlineTick, timeoutDuration)
				pendingRequests.putNext(pendingRpc).foreach { stale =>
					// Replacing stale in pendingRequests disarms its coarse timeout checked by expireTimedOutRpcs.
					stale.asInstanceOf[sequencer.Captor[Any]].trapSync(
						new TimeoutException(s"CorrelationId ${stale.correlationId} lapsed upon circular sequence window exhaustion")
					)
				}
				pendingRpc
			}

			/** Removes `corrId` from [[pendingRequests]] (disarming its coarse watchdog timeout) and traps its promise with `exc`. */
			def failPendingRequest(corrId: CorrelationId, exc: Throwable): Unit = {
				pendingRequests.remove(corrId.toShort).foreach { pending =>
					pending.asInstanceOf[sequencer.Captor[Any]].trapSync(exc)
				}
			}

			/** Normalizes the configured [[ClusterBridgeConfig.recordBatchEncodingSelector]] strategy for `batch`, forcing empty batches to [[RecordBatchEncodingStrategy.Unstaged]]. */
			private def effectiveStrategyFor(batch: IArray[Record]): RecordBatchEncodingStrategy = {
				// Normalize empty batches (e.g., commit-index updates) unconditionally to avoid staging allocations or worker thread hops.
				if batch.isEmpty then RecordBatchEncodingStrategy.Unstaged
				else bridgeConfig.recordBatchEncodingSelector(batch)
			}

			/** Initiates an outbound TCP connection attempt via [[startOutboundConnect]] when neither connected nor already connecting. */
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
				newWatchdogMonitor: ChannelIoWatchdogMonitor,
				newAgreedVersion: ProtocolVersion,
				newRemoteMaxInboundControlBytes: Int,
				newOrigin: ChannelOrigin
			): AttachedTransport = {
				val oldTransport = activeTransport
				if oldTransport != null then {
					trackedPeerTransports.remove(oldTransport)
					val supersededGen = oldTransport.generation
					activeTransport = null
					closeChannelAsync(oldTransport.channel)
					if supersededGen > 0 then {
						// Fail only RPCs that were already transmitted on the superseded socket; unsent slots in outboundBacklog remain valid for the new socket.
						var superseded: mutable.ArrayBuffer[PendingRpc[?]] | Null = null
						pendingRequests.foreachValue { pending =>
							if pending.transmittedOnGeneration == supersededGen then {
								if superseded eq null then superseded = new mutable.ArrayBuffer[PendingRpc[?]]()
								superseded.nn.addOne(pending)
							}
						}
						if superseded ne null then {
							val supersededExc = new IOException(s"Connection to $peerId was superseded during simultaneous-connect tie-breaker")
							val toFail = superseded.nn
							var index = 0
							while index < toFail.length do {
								failPendingRequest(toFail(index).correlationId, supersededExc)
								index += 1
							}
						}
					}
				}
				origin = newOrigin
				connectionGeneration += 1
				val transport = new AttachedTransport(
					generation = connectionGeneration,
					channel = newChannel,
					receiver = newReceiver,
					transmitter = newTransmitter,
					watchdogMonitor = newWatchdogMonitor,
					agreedVersion = newAgreedVersion,
					remoteMaxInboundControlPackageBytes = newRemoteMaxInboundControlBytes,
					origin = newOrigin
				)
				activeTransport = transport
				trackedPeerTransports.add(transport)
				isConnecting = false

				// Defer async batch encoding until connected because RecordBatchCodec.encode requires the peer's negotiated agreedVersion.
				for slot <- outboundBacklog do {
					if !slot.isAbandoned && slot.requestedStrategy == RecordBatchEncodingStrategy.StagedOnCodecExecutor && !slot.encodingStarted then {
						startAsyncEncoding(slot)
					}
				}
				drainOutboundBacklog()
				transport
			}

			/** Transmits a prepared non-batch RPC immediately if connected with an empty backlog, or queues it in [[outboundBacklog]] and initiates connection if needed. */
			def enqueueOrTransmitPrepared(corrId: CorrelationId, msg: ConsensusRpcRequest): Unit = {
				if isConnected && outboundBacklog.isEmpty then {
					transmitRequestNow(corrId, msg)
				} else {
					val slot = new OutboundSlot(
						correlationId = corrId,
						records = IArray.empty[Record],
						requestedStrategy = RecordBatchEncodingStrategy.Unstaged,
						snapshotOrNull = null,
						buildMessage = (_, _) => msg
					)
					slot.preparedMessage = msg
					outboundBacklog.append(slot)
					if isConnected then drainOutboundBacklog()
					else ensureConnecting()
				}
			}

			/** Encodes every record in `records` synchronously on [[sequencer]], reusing cached `Ready` entries and publishing newly encoded records via [[encodedRecordCache]]. */
			private def encodeStagedSynchronously(
				records: IArray[Record],
				version: ProtocolVersion,
				limits: AllocationLimits
			): EncodedRecordBatch = {
				if records.length > limits.maxCollectionElements then {
					throw new Serializer.SerializationException(0, s"Record batch length (${records.length}) exceeds maximum collection elements limit (${limits.maxCollectionElements})")
				}
				thisBridge.encodedRecordCache.drainReferenceQueue()
				val resolved = new Array[EncodedRecord](records.length)
				var index = 0
				while index < records.length do {
					val record = records(index)
					val cached = thisBridge.encodedRecordCache.lookupReady(record, version, drainQueue = false)
					if cached != null then {
						resolved(index) = cached
					} else {
						val encoded = RecordBatchCodec.encodeRecord(record, version, limits)(using wireRecordSerializer)
						thisBridge.encodedRecordCache.putReadyOrCompleteInFlight(record, version, encoded, drainQueue = false)
						resolved(index) = encoded
					}
					index += 1
				}
				RecordBatchCodec.assemble(IArray.unsafeFromArray(resolved), version, limits)
			}

			/** Routes a batch-bearing RPC through the selected [[RecordBatchEncodingStrategy]], preserving per-peer FIFO order via [[outboundBacklog]] whenever disconnected or awaiting earlier async encodings. */
			def enqueueOrTransmitBatch(
				corrId: CorrelationId,
				batch: IArray[Record],
				snapshotOrNull: SnapshotData[ParticipantId] | Null,
				buildMessage: (CorrelationId, RecordBatch) => ConsensusRpcRequest
			): Unit = {
				val strategy = effectiveStrategyFor(batch)
				val transport = activeTransport
				if transport != null && outboundBacklog.isEmpty then {
					strategy match {
						case RecordBatchEncodingStrategy.Unstaged =>
							transmitRequestNow(corrId, buildMessage(corrId, RecordBatch.Records(batch)))

						case RecordBatchEncodingStrategy.StagedOnSequencer =>
							try {
								val encoded = encodeStagedSynchronously(batch, transport.agreedVersion, bridgeConfig.allocationLimits)
								placeAndTransmitEncoded(corrId, encoded, snapshotOrNull, buildMessage, transport)
							} catch {
								case NonFatal(e) => failPendingRequest(corrId, e)
							}
						case RecordBatchEncodingStrategy.StagedOnCodecExecutor =>
							val limits = bridgeConfig.allocationLimits
							if batch.length > limits.maxCollectionElements then {
								failPendingRequest(corrId, new Serializer.SerializationException(0, s"Record batch length (${batch.length}) exceeds maximum collection elements limit (${limits.maxCollectionElements})"))
							} else {
								val targetVersion = transport.agreedVersion
								thisBridge.encodedRecordCache.drainReferenceQueue()
								val resolved = new Array[EncodedRecord](batch.length)
								var index = 0
								var firstMissIndex = -1
								while index < batch.length && firstMissIndex < 0 do {
									val cached = thisBridge.encodedRecordCache.lookupReady(batch(index), targetVersion, drainQueue = false)
									if cached != null then {
										resolved(index) = cached
										index += 1
									} else {
										firstMissIndex = index
									}
								}
								if firstMissIndex < 0 then {
									// Zero-slot 100% cache-hit fast path: assemble and place directly on `sequencer` without allocating an `OutboundSlot` or touching `outboundBacklog`.
									try {
										val encoded = RecordBatchCodec.assemble(IArray.unsafeFromArray(resolved), targetVersion, limits)
										placeAndTransmitEncoded(corrId, encoded, snapshotOrNull, buildMessage, transport)
									} catch {
										case NonFatal(e) => failPendingRequest(corrId, e)
									}
								} else {
									// Enqueue an `OutboundSlot` only when at least one record is not a `Ready` hit, resuming lookup from `firstMissIndex` without re-probing the resolved prefix.
									val slot = new OutboundSlot(corrId, batch, strategy, snapshotOrNull, buildMessage)
									outboundBacklog.append(slot)
									startAsyncEncoding(slot, preResolved = resolved, startIndex = firstMissIndex)
									if slot.encodedBatch != null || slot.encodingFailure != null then drainOutboundBacklog()
								}
							}
					}
				} else {
					val slot = new OutboundSlot(corrId, batch, strategy, snapshotOrNull, buildMessage)
					if strategy == RecordBatchEncodingStrategy.Unstaged then {
						slot.preparedMessage = buildMessage(corrId, RecordBatch.Records(batch))
					}
					outboundBacklog.append(slot)
					if isConnected then {
						if strategy == RecordBatchEncodingStrategy.StagedOnCodecExecutor then startAsyncEncoding(slot)
						drainOutboundBacklog()
					} else ensureConnecting()
				}
			}

			/** Resolves per-record cache hits on [[sequencer]], coalesces concurrent misses via [[EncodedRecordCache.InFlightEntry]], and encodes all misses and uncached records for `slot` in at most one batched `sequencer -> batchCodecExecutor -> sequencer` hop.\
			 * Hop and scheduling behavior by cache outcome:
			 *  - 100% cache hit (`remaining == 0`): zero hops to [[batchCodecExecutor]]; [[RecordBatchCodec.assemble]] runs synchronously on [[sequencer]].\
			 *  - One or more cache misses or cache disabled: all [[EncodedRecordCache.LookupResult.RegisteredMiss]] and [[EncodedRecordCache.LookupResult.CacheDisabled]] records in `slot` are collected and encoded sequentially inside a single batched `Runnable` on [[batchCodecExecutor]], returning in a single [[sequencer.run]] turn (never one hop per record).\
			 *  - [[EncodedRecordCache.LookupResult.AlreadyInFlight]] entries: coalesce onto the single batched hop already submitted by the originating peer without submitting another task.\
			 *  - Completion turns: when caching is enabled, each waiting follower slot posts one extra [[sequencer.run]] turn once its `remaining` count drops to `0` (once per slot, not per record) so per-follower assembly and backlog draining yield across turns; when caching is disabled, assembly executes directly inside the single return [[sequencer.run]].
			 * @param slot the queued [[OutboundSlot]] whose `records` are resolved against [[encodedRecordCache]] and assembled into `slot.encodedBatch`.
			 * @param preResolved optional array already populated up to `startIndex` (exclusive) by the caller's synchronous `Ready`-hit scan, or `null` to scan from index `0`.
			 * @param startIndex index in `slot.records` from which to start [[EncodedRecordCache.lookupOrRegister]]. */
			private def startAsyncEncoding(slot: OutboundSlot, preResolved: Array[EncodedRecord] | Null = null, startIndex: Int = 0): Unit = {
				val currentTransport = activeTransport
				if !slot.encodingStarted && !slot.isAbandoned && currentTransport != null then {
					slot.encodingStarted = true
					val targetVersion = currentTransport.agreedVersion
					val limits = bridgeConfig.allocationLimits
					val records = slot.records
					if preResolved == null && records.length > limits.maxCollectionElements then {
						slot.encodingFailure = new Serializer.SerializationException(0, s"Record batch length (${records.length}) exceeds maximum collection elements limit (${limits.maxCollectionElements})")
					} else {
						val resolved = if preResolved != null then preResolved.nn else new Array[EncodedRecord](records.length)
						var remaining = 0
						var firstFailure: Throwable | Null = null
						var newMisses: mutable.ArrayBuffer[(Record, EncodedRecordCache.InFlightEntry)] | Null = null
						var uncachedIndices: mutable.ArrayBuffer[Int] | Null = null

						/** Assembles `slot.encodedBatch` via [[RecordBatchCodec.assemble]] once `remaining` reaches `0`, re-resolving if [[activeTransport]] superseded `targetVersion`.
						 * @param triggerDrainOnReady `false` on the synchronous 100% cache-hit path (where the caller checks `slot.encodedBatch` and drains immediately without re-entrant recursion), and `true` on asynchronous completions to trigger [[drainOutboundBacklog]]. */
						def completeSlotIfResolved(triggerDrainOnReady: Boolean): Unit = {
							if remaining == 0 && !isClosed && !slot.isAbandoned then {
								val latestTransport = activeTransport
								if firstFailure != null then {
									slot.encodingFailure = firstFailure.nn
									if triggerDrainOnReady then drainOutboundBacklog()
								} else if latestTransport != null && latestTransport.agreedVersion != targetVersion then {
									// Connection supersession during async encoding changed agreedVersion; re-resolve under the new version.
									slot.encodingStarted = false
									startAsyncEncoding(slot)
									if triggerDrainOnReady && (slot.encodedBatch != null || slot.encodingFailure != null) then {
										drainOutboundBacklog()
									}
								} else {
									try {
										slot.encodedBatch = RecordBatchCodec.assemble(IArray.unsafeFromArray(resolved), targetVersion, limits)
									} catch {
										case NonFatal(e) =>
											slot.encodingFailure = e
									}
									if triggerDrainOnReady then drainOutboundBacklog()
								}
							}
						}

						/** Subscribes `slot` to a shared [[EncodedRecordCache.InFlightEntry]] waiter running synchronously on [[sequencer]] inside [[EncodedRecordCache.completeInFlight]], scheduling one [[sequencer.run]] yield turn for [[completeSlotIfResolved]] only when the final unresolved record drops `remaining` to `0`.
						 * @param slotIdx the zero-based index in `resolved` (matching `slot.records`) populated when `inFlight` completes.
						 * @param inFlight the shared [[EncodedRecordCache.InFlightEntry]] placeholder whose completion populates `resolved(slotIdx)`. */
						def subscribeToInFlight(slotIdx: Int, inFlight: EncodedRecordCache.InFlightEntry): Unit = {
							remaining += 1
							inFlight.addWaiter {
								case Success(enc) =>
									resolved(slotIdx) = enc
									remaining -= 1
									// Yield per-follower batch assembly and backlog draining onto separate sequencer turns.
									if remaining == 0 then {
										sequencer.run {
											completeSlotIfResolved(triggerDrainOnReady = true)
										}
									}
								case Failure(err) =>
									if firstFailure == null then firstFailure = err
									remaining -= 1
									if remaining == 0 then {
										sequencer.run {
											completeSlotIfResolved(triggerDrainOnReady = true)
										}
									}
							}
						}

						if preResolved == null then {
							// Drain evicted weak cache entries once per batch (`drainQueue = false` below) before classifying every record as Hit, AlreadyInFlight, RegisteredMiss, or CacheDisabled.
							thisBridge.encodedRecordCache.drainReferenceQueue()
						}
						var index = startIndex
						while index < records.length do {
							val record = records(index)
							thisBridge.encodedRecordCache.lookupOrRegister(record, targetVersion, drainQueue = false) match {
								case EncodedRecordCache.LookupResult.Hit(enc) =>
									resolved(index) = enc
								case EncodedRecordCache.LookupResult.AlreadyInFlight(inFlight) =>
									subscribeToInFlight(index, inFlight)
								case EncodedRecordCache.LookupResult.RegisteredMiss(inFlight) =>
									subscribeToInFlight(index, inFlight)
									if newMisses eq null then newMisses = new mutable.ArrayBuffer[(Record, EncodedRecordCache.InFlightEntry)]()
									newMisses.nn.addOne((record, inFlight))
								case EncodedRecordCache.LookupResult.CacheDisabled =>
									remaining += 1
									if uncachedIndices eq null then uncachedIndices = new mutable.ArrayBuffer[Int]()
									uncachedIndices.nn.addOne(index)
							}
							index += 1
						}

						if remaining == 0 then {
							// Zero-hop synchronous path: all records were already cached Ready hits.
							completeSlotIfResolved(triggerDrainOnReady = false)
						} else if (newMisses ne null) || (uncachedIndices ne null) then {
							// When `remaining > 0` and both buffers are null, every missing record is AlreadyInFlight on another peer's hop, so no new task is submitted.
							// Otherwise, batch all misses and uncached records into a single `Runnable` for one `sequencer -> batchCodecExecutor -> sequencer` hop.
							val missesToEncode = if newMisses eq null then null else newMisses.nn.toArray
							val uncachedToEncode = if uncachedIndices eq null then null else uncachedIndices.nn.toArray
							try {
								batchCodecExecutor.execute(() => {
									if !isClosed then {
										// Encode shared misses unconditionally even if `slot.isAbandoned` becomes true, because other followers may have subscribed to those InFlightEntry placeholders.
										val encodedMisses = if missesToEncode eq null then null else new Array[Try[EncodedRecord]](missesToEncode.nn.length)
										if encodedMisses != null then {
											val misses = missesToEncode.nn
											var mi = 0
											while mi < misses.length do {
												val rec = misses(mi)._1
												encodedMisses(mi) = try {
													Success(RecordBatchCodec.encodeRecord(rec, targetVersion, limits)(using wireRecordSerializer))
												} catch {
													case NonFatal(e) => Failure(e)
												}
												mi += 1
											}
										}
										// Uncached records belong exclusively to `slot`, so skip encoding them if `slot` was abandoned before execution reached here.
										val encodedUncached = if (uncachedToEncode eq null) || slot.isAbandoned then null else new Array[Try[EncodedRecord]](uncachedToEncode.nn.length)
										if encodedUncached != null then {
											val uncached = uncachedToEncode.nn
											var ui = 0
											while ui < uncached.length do {
												val idx = uncached(ui)
												encodedUncached(ui) = try {
													Success(RecordBatchCodec.encodeRecord(records(idx), targetVersion, limits)(using wireRecordSerializer))
												} catch {
													case NonFatal(e) => Failure(e)
												}
												ui += 1
											}
										}
										// Single return hop to `sequencer` completing all shared InFlightEntry placeholders together and resolving any uncached records directly.
										sequencer.run {
											if !isClosed then {
												// Always resolve shared InFlight entries even if the originating slot was abandoned so other waiting peers proceed without stalling.
												if encodedMisses != null then {
													val misses = missesToEncode.nn
													thisBridge.encodedRecordCache.drainReferenceQueue()
													var k = 0
													while k < misses.length do {
														thisBridge.encodedRecordCache.completeInFlight(misses(k)._2, encodedMisses(k), drainQueue = false)
														k += 1
													}
												}
												if encodedUncached != null then {
													val uncached = uncachedToEncode.nn
													var u = 0
													while u < uncached.length do {
														val slotIdx = uncached(u)
														encodedUncached(u) match {
															case Success(enc) => resolved(slotIdx) = enc
															case Failure(err) => if firstFailure == null then firstFailure = err
														}
														remaining -= 1
														u += 1
													}
													completeSlotIfResolved(triggerDrainOnReady = true)
												}
											}
										}
									}
								})
							} catch {
								case NonFatal(e) =>
									// Fail registered InFlightEntry placeholders on executor rejection so waiting peers are not permanently stalled.
									slot.encodingFailure = e
									if missesToEncode ne null then {
										val misses = missesToEncode.nn
										thisBridge.encodedRecordCache.drainReferenceQueue()
										var k = 0
										while k < misses.length do {
											thisBridge.encodedRecordCache.completeInFlight(misses(k)._2, Failure(e), drainQueue = false)
											k += 1
										}
									}
							}
						}
					}
				}
			}

			/** Drains ready slots from the head of [[outboundBacklog]] into [[PipelinedTransmitter.transmit]] in strict FIFO order while [[activeTransport]] is attached.\
			 * Each loop iteration handles the head slot according to its readiness:\
			 *  - Prunes slots abandoned by [[failAllPending]] or already removed from [[pendingRequests]] (e.g., expired by [[expireTimedOutRpcs]]) before any wire write occurs.\
			 *  - Delivers deferred encoding failures via [[failPendingRequest]] in FIFO order.\
			 *  - Transmits pre-built control messages (non-batch or [[RecordBatchEncodingStrategy.Unstaged]] batches queued behind earlier slots).\
			 *  - Re-encodes pre-staged batches whose [[EncodedRecordBatch.governingVersion]] no longer matches a newer transport's [[AttachedTransport.agreedVersion]], or places and transmits matching batches.\
			 *  - Synchronously encodes [[RecordBatchEncodingStrategy.StagedOnSequencer]] slots once connected, or initiates [[startAsyncEncoding]] and pauses draining at the first head slot still awaiting asynchronous encoding so later fast RPCs cannot overtake it. */
			def drainOutboundBacklog(): Unit = {
				var waitingForAsyncHead = false
				// Re-check `activeTransport != null` on every iteration because `failPendingRequest` (`Captor.trapSync`) or `transmitRequestNow` may synchronously trigger callbacks that detach or close the transport.
				while outboundBacklog.nonEmpty && !waitingForAsyncHead && activeTransport != null do {
					val transport = activeTransport.nn
					val head = outboundBacklog.head
					if head.isAbandoned || !pendingRequests.contains(head.correlationId.toShort) then {
						// Drop slots abandoned on teardown or already removed from `pendingRequests` (e.g., expired by `expireTimedOutRpcs` while waiting behind an earlier encoding slot) so stale requests never reach the wire.
						outboundBacklog.removeHead()
					} else if head.encodingFailure != null then {
						// Dequeue before calling `failPendingRequest` so synchronous `Captor.trapSync` subscribers cannot re-enter and observe the same failed head slot.
						outboundBacklog.removeHead()
						failPendingRequest(head.correlationId, head.encodingFailure.nn)
					} else if head.preparedMessage != null then {
						// Handles non-batch RPCs and `Unstaged` batch RPCs that were queued while disconnected or behind an earlier async slot.
						outboundBacklog.removeHead()
						transmitRequestNow(head.correlationId, head.preparedMessage.nn)
					} else if head.encodedBatch != null then {
						val encoded = head.encodedBatch.nn
						if encoded.governingVersion == transport.agreedVersion then {
							// Handles batch RPCs whose batch is already encoded with the agreed version.
							outboundBacklog.removeHead()
							placeAndTransmitEncoded(head.correlationId, encoded, head.snapshotOrNull, head.buildMessage, transport)
						} else {
							// `head` may have finished `startAsyncEncoding` under a previous `AttachedTransport`'s `agreedVersion` while waiting behind earlier backlog entries, after which a subsequent `attach` (e.g., simultaneous-connect tie-breaking where unsent backlog slots carry over) negotiated a different `agreedVersion`. Because `EncodedRecordBatch` stores wire bytes encoded specifically for `encoded.governingVersion`, transmitting them over a transport with a different `agreedVersion` would corrupt framing or deserialization; discard the stale batch and re-resolve under `transport.agreedVersion`.
							head.encodedBatch = null
							head.encodingStarted = false
							startAsyncEncoding(head)
							if head.encodingFailure == null && head.encodedBatch == null then {
								// Still awaiting off-sequencer encoding for the new version; leave `head` in place and pause draining until async completion.
								// If `startAsyncEncoding` resolved synchronously via cache hit or immediate failure, `waitingForAsyncHead` stays `false` so the next iteration handles `head` right away.
								waitingForAsyncHead = true
							}
						}
					} else if head.requestedStrategy == RecordBatchEncodingStrategy.StagedOnSequencer then {
						// Synchronously stage here rather than on enqueue because `transport.agreedVersion` is known only once connected and FIFO order behind earlier slots must be preserved.
						outboundBacklog.removeHead()
						try {
							val encoded = encodeStagedSynchronously(head.records, transport.agreedVersion, bridgeConfig.allocationLimits)
							placeAndTransmitEncoded(head.correlationId, encoded, head.snapshotOrNull, head.buildMessage, transport)
						} catch {
							case NonFatal(e) =>
								failPendingRequest(head.correlationId, e)
						}
					} else {
						// `StagedOnCodecExecutor` slot whose encoding was deferred while disconnected (when `agreedVersion` was not yet known) or has not yet finished.
						if !head.encodingStarted then {
							startAsyncEncoding(head)
						}
						if head.encodingFailure != null then {
							outboundBacklog.removeHead()
							failPendingRequest(head.correlationId, head.encodingFailure.nn)
						} else if head.encodedBatch != null then {
							// Synchronous 100% cache hit resolved head immediately; handle it on the next loop iteration.
							()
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
				buildMessage: (CorrelationId, RecordBatch) => ConsensusRpcRequest,
				transport: AttachedTransport
			): Unit = {
				try {
					val envelopeBytes = envelopeMeasurer.measureEnvelopeBytes(snapshotOrNull, transport.agreedVersion)
					val maxInlineBytes = bridgeConfig.maxInlineBatchBytesForPeer(transport.remoteMaxInboundControlPackageBytes, envelopeBytes)
					val placed = RecordBatchCodec.place(encoded, maxInlineBytes)
					transmitRequestNow(corrId, buildMessage(corrId, placed))
				} catch {
					case NonFatal(e) =>
						failPendingRequest(corrId, e)
				}
			}

			/** Records the active [[AttachedTransport.generation]] on the [[PendingRpc]] and submits `msg` to [[PipelinedTransmitter.transmit]], failing the RPC fast on [[sequencer]] if delivery fails. */
			private def transmitRequestNow(corrId: CorrelationId, msg: ConsensusRpcRequest): Unit = {
				val transport = activeTransport
				if transport != null then {
					val gen = transport.generation
					pendingRequests.get(corrId.toShort).foreach(_.transmittedOnGeneration = gen)
					try {
						transport.transmitter.transmit(msg, transport.agreedVersion) {
							case PipelinedTransmitter.Delivered => ()
							case notDelivered: PipelinedTransmitter.NotDelivered =>
								val cause = extractNotDeliveredCause(notDelivered)
								val failureExc: Throwable = cause match {
									case te: TimeoutException => te
									case other => new IOException(s"Failed to transmit RPC $corrId to $peerId: $notDelivered", other)
								}
								sequencer.run {
									failPendingRequest(corrId, failureExc)
								}
						}(using clusterWireMessageSerializer)
					} catch {
						case NonFatal(e) =>
							failPendingRequest(corrId, e)
					}
				}
			}

			/** Arms single-flight reception on `transport` (`Receiver`) with `timeout = 0` under the coarse watchdog, dispatching replies and inline requests directly on [[sequencer]] while offloading [[RecordBatch.EncodedOutOfLine]] decoding to [[batchCodecExecutor]] before resuming reception. */
			def startReceiving(transport: AttachedTransport): Unit = {
				if !isClosed && (activeTransport eq transport) then {
					transport.receiver.receive[ClusterWireMessage](
						transport.agreedVersion,
						0L,
						TimeUnit.MILLISECONDS
					) {
						case response: ConsensusRpcResponse =>
							sequencer.run {
								if !isClosed && (activeTransport eq transport) then {
									pendingRequests.remove(response.correlationId.toShort).foreach { pending =>
										// Removing from pendingRequests cancels the coarse RPC timeout inspected by expireTimedOutRpcs.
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
									startReceiving(transport)
								}
							}

						case request: ConsensusRpcRequest =>
							val outOfLineOpt = extractOutOfLineBatch(request)
							if outOfLineOpt.isDefined then {
								val outOfLineBatch = outOfLineOpt.get
								val batchSource = outOfLineBatch.source
								val nestedSources = outOfLineBatch.nestedByteSources
								// Hold startReceiving(transport) until off-sequencer decoding and dispatch complete to preserve per-peer FIFO ordering, bound staged memory, and apply TCP backpressure.
								if isClosed then {
									try batchSource.close() catch { case NonFatal(_) => () }
									closeInboundNestedSourcesQuietly(nestedSources)
									closeInboundSnapshotIfPresent(request)
								} else {
									val decodeVersion = transport.agreedVersion
									val limits = bridgeConfig.allocationLimits
									try {
										batchCodecExecutor.execute(() => {
											if isClosed then {
												try batchSource.close() catch { case NonFatal(_) => () }
												closeInboundNestedSourcesQuietly(nestedSources)
												closeInboundSnapshotIfPresent(request)
											} else {
												var decodedRecords: IArray[Record] | Null = null
												var decodeFailure: Throwable | Null = null
												try {
													decodedRecords = RecordBatchCodec.decodeOutOfLine(batchSource, nestedSources, decodeVersion, limits)(using wireRecordDeserializer)
												} catch {
													case NonFatal(e) =>
														decodeFailure = e
												} finally {
													// Dispose the temporary batch skeleton stream immediately before handing records to the delegate.
													try batchSource.close() catch { case NonFatal(_) => () }
												}
												if decodeFailure != null then {
													closeInboundNestedSourcesQuietly(nestedSources)
													closeInboundSnapshotIfPresent(request)
													val err = decodeFailure.nn
													sequencer.run {
														// Treat out-of-line decode/limit failures identically to transport channel faults to avoid leaving the stream desynchronized.
														handleInboundChannelFault(
															transport,
															new IOException(s"Peer $peerId streamed record batch decode failed: ${err.getMessage}", err)
														)
													}
												} else {
													val records = decodedRecords.nn
													sequencer.run {
														if isClosed || (activeTransport ne transport) then {
															closeInboundNestedSourcesQuietly(nestedSources)
															closeInboundSnapshotIfPresent(request)
														} else {
															try {
																dispatchDecodedInboundRequest(request, records)
															} finally {
																startReceiving(transport)
															}
														}
													}
												}
											}
										})
									} catch {
										case NonFatal(e) =>
											try batchSource.close() catch { case NonFatal(_) => () }
											closeInboundNestedSourcesQuietly(nestedSources)
											closeInboundSnapshotIfPresent(request)
											if !isClosed then {
												sequencer.run {
													handleInboundChannelFault(
														transport,
														new IOException(s"Peer $peerId codec executor rejected decode task: ${e.getMessage}", e)
													)
												}
											}
									}
								}
							} else {
								sequencer.run {
									if isClosed || (activeTransport ne transport) then {
										closeInboundSnapshotIfPresent(request)
									} else {
										val inlineRecords = extractInlineRecords(request)
										try {
											dispatchDecodedInboundRequest(request, inlineRecords)
										} finally {
											startReceiving(transport)
										}
									}
								}
							}

						case fault: Receiver.Fault =>
							val faultCause: Throwable = fault match {
								case Receiver.ReceptionFailure(_, _, _, te: TimeoutException) => te
								case other => new IOException(s"Peer $peerId channel fault: $other")
							}
							sequencer.run {
								handleInboundChannelFault(transport, faultCause)
							}

						case other: ClusterWireMessage =>
							closeInboundRequestResourcesQuietly(other)
							sequencer.run {
								if !isClosed && (activeTransport eq transport) then {
									startReceiving(transport)
								}
							}
					}(using clusterWireMessageDeserializer)
				}
			}

			/** Returns the out-of-line [[RecordBatch.EncodedOutOfLine]] payload if `request` carries one. */
			private def extractOutOfLineBatch(request: ConsensusRpcRequest): Maybe[RecordBatch.EncodedOutOfLine] = {
				request match {
					case AppendRecords(_, _, _, _, outOfLine: RecordBatch.EncodedOutOfLine, _, _) => Maybe.some(outOfLine)
					case InstallSnapshot(_, _, _, outOfLine: RecordBatch.EncodedOutOfLine, _, _) => Maybe.some(outOfLine)
					case _ => Maybe.empty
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
					request match {
						case AppendRecords(_, _, _, _, RecordBatch.EncodedOutOfLine(_, nestedSources), _, _) =>
							closeInboundNestedSourcesQuietly(nestedSources)
						case InstallSnapshot(_, _, _, RecordBatch.EncodedOutOfLine(_, nestedSources), _, _) =>
							closeInboundNestedSourcesQuietly(nestedSources)
						case _ => ()
					}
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

						case AppendRecords(corrId, inqTerm, prevIdx, prevTerm, batch, lCommit, termAtCommit) =>
							try {
								val cap = delegate.onAppendRecords(peerId, inqTerm, prevIdx, prevTerm, decodedBatch, lCommit, termAtCommit)
								cap.andThen(
									res => transmitResponse(AppendRecordsReply(corrId, res)),
									_ => batch match {
										case RecordBatch.EncodedOutOfLine(_, nestedSources) =>
											closeInboundNestedSourcesQuietly(nestedSources)
										case _ => ()
									}
								)
							} catch {
								case NonFatal(e) =>
									batch match {
										case RecordBatch.EncodedOutOfLine(_, nestedSources) =>
											closeInboundNestedSourcesQuietly(nestedSources)
										case _ => ()
									}
									throw e
							}

						case InstallSnapshot(corrId, inqTerm, snapshot, batch, lCommit, termAtCommit) =>
							// The delegate adopts snapshot and tail-batch ownership only on successful async completion; close them on synchronous throw or Capture failure.
							inline def closeUnadoptedResources(): Unit = {
								try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
								batch match {
									case RecordBatch.EncodedOutOfLine(_, nestedSources) =>
										closeInboundNestedSourcesQuietly(nestedSources)
									case _ => ()
								}
							}
							try {
								val cap = delegate.onInstallSnapshot(peerId, inqTerm, snapshot, decodedBatch, lCommit, termAtCommit)
								cap.andThen(
									res => transmitResponse(InstallSnapshotReply(corrId, res)),
									_ => closeUnadoptedResources()
								)
							} catch {
								case NonFatal(e) =>
									closeUnadoptedResources()
									throw e
							}

						case PermitQuiescence(corrId, secIdx) =>
							delegate.onQuiescencePermitted(peerId, secIdx)
							transmitResponse(PermitQuiescenceReply(corrId))
					}
				}
			}

			/** Tears down this [[PeerConnection]] when a reception or decode fault matches `transport`, detaching the socket and removing the peer from active routing before failing pending requests. */
			private def handleInboundChannelFault(transport: AttachedTransport, cause: Throwable): Unit = {
				if activeTransport eq transport then {
					// Detach and remove before failing pending promises so synchronous Captor.trapSync retries never transmit onto the dead transport or get orphaned outside peerConnections.
					closeSilently()
					removePeerConnection(peerId, this)
					if !activeElectoratePeers.contains(peerId) then memorizedProbableParticipants = memorizedProbableParticipants - peerId
					failAllPending(cause)
				}
			}

			/** Sends a consensus RPC reply over the currently attached [[AttachedTransport.transmitter]] when connected. */
			private def transmitResponse(msg: ClusterWireMessage): Unit = {
				val transport = activeTransport
				if transport != null then {
					transport.transmitter.transmit(msg, transport.agreedVersion) { _ => () }(using clusterWireMessageSerializer)
				}
			}

			/** Marks all queued [[outboundBacklog]] slots abandoned, clears the backlog, disarms coarse timeouts by clearing [[pendingRequests]], and traps every pending request with `exc`. */
			def failAllPending(exc: Throwable): Unit = {
				for slot <- outboundBacklog do slot.isAbandoned = true
				outboundBacklog.clear()
				if pendingRequests.nonEmpty then {
					// Snapshot and clear pendingRequests before calling Captor.trapSync (DoerCorePart.scala invokes subscribers
					// synchronously), preventing re-entrant callbacks from observing stale pending entries and disarming all coarse timeouts.
					val toFail = pendingRequests.valuesToArray
					pendingRequests.clear()
					var index = 0
					while index < toFail.length do {
						toFail(index).asInstanceOf[sequencer.Captor[Any]].trapSync(exc)
						index += 1
					}
				}
			}

			/** Detaches the active transport, removes it from watchdog tracking, offloads socket closure onto [[blockingIoExecutor]], and advances [[connectionGeneration]] without touching pending requests. */
			def closeSilently(): Unit = {
				val oldTransport = activeTransport
				activeTransport = null
				isConnecting = false
				connectionGeneration += 1
				if oldTransport != null then {
					trackedPeerTransports.remove(oldTransport)
					closeChannelAsync(oldTransport.channel)
				}
			}

			/** Fails all pending and queued RPCs with [[ClosedChannelException]] and returns any active channel handle for ordered teardown during [[Nio2ClusterBridge.close]]. */
			def detachAndFailAllPendingForShutdown(): Maybe[Closeable] = {
				failAllPending(new ClosedChannelException())
				val oldTransport = activeTransport
				activeTransport = null
				isConnecting = false
				connectionGeneration += 1
				if oldTransport != null then {
					trackedPeerTransports.remove(oldTransport)
					Maybe.some(oldTransport.channel)
				} else {
					Maybe.empty
				}
			}
		}

		/** Active inbound client TCP connection handling [[ClusterWireProtocol.SubmitClientCommand]] and [[ClusterWireProtocol.SubmitElectorateChange]] requests on [[sequencer]].
		 * @param channel the underlying NIO.2 [[AsynchronousSocketChannel]] for this client session.
		 * @param receiver the single-flight [[Receiver]] reading inbound client requests.
		 * @param transmitter the pipelined [[PipelinedTransmitter]] sending replies back to the client.
		 * @param watchdogMonitor the connection-scoped [[ChannelIoWatchdogMonitor]] reporting physical socket read/write activity.
		 * @param agreedVersion the [[ProtocolVersion]] negotiated with the client during handshake. */
		private final class ClientConnection(
			val channel: AsynchronousSocketChannel,
			val receiver: Receiver,
			val transmitter: PipelinedTransmitter[ClusterWireMessage],
			val watchdogMonitor: ChannelIoWatchdogMonitor,
			val agreedVersion: ProtocolVersion
		) {
			/** `true` while this client connection remains open and tracked for inbound request reception. */
			var isConnected: Boolean = true
			/** Number of dispatched client RPCs whose response [[sequencer.Capture]] has not yet completed. */
			private var inFlightRequestCount: Int = 0
			/** `true` when inbound reception was paused upon reaching [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]] and must resume when an in-flight request completes. */
			private var receptionPaused: Boolean = false

			/** Re-arms single-flight reception when [[inFlightRequestCount]] is below [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]], or marks [[receptionPaused]] to apply TCP backpressure. */
			private def armNextReceiveIfPermitted(): Unit = {
				if isConnected && !isClosed then {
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
				if receptionPaused && isConnected && !isClosed && inFlightRequestCount < bridgeConfig.maxInFlightClientRequestsPerConnection then {
					receptionPaused = false
					startReceiving()
				}
			}

			/** Dispatches one client RPC to [[boundDelegate]] under [[inFlightRequestCount]] accounting, transmits the reply on success, and enforces [[ClusterBridgeConfig.maxInFlightClientRequestsPerConnection]] backpressure. */
			private inline def dispatchClientRpc[R](
				inline invokeDelegate: thisBridge.Delegate => sequencer.Capture[R],
				inline buildReply: R => ClusterWireMessage
			): Unit = {
				if isConnected && !isClosed then {
					var handedToDelegate = false
					var accountedCompleted = false
					try {
						val delegate = boundDelegate
						if delegate != null then {
							inFlightRequestCount += 1
							handedToDelegate = true
							val cap = invokeDelegate(delegate)
							cap.triggerSyncCallbacks(
								res => {
									if !accountedCompleted then {
										accountedCompleted = true
										onRequestCompleted()
									}
									if isConnected && !isClosed then {
										transmitter.transmit(buildReply(res), agreedVersion) { _ => () }(using clusterWireMessageSerializer)
									}
								},
								_ => {
									if !accountedCompleted then {
										accountedCompleted = true
										onRequestCompleted()
									}
								}
							)
						}
					} catch {
						case NonFatal(e) =>
							if handedToDelegate && !accountedCompleted then {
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
				if isConnected && !isClosed then {
					receiver.receive[ClusterWireMessage](
						agreedVersion,
						0L,
						TimeUnit.MILLISECONDS
					) {
						case SubmitClientCommand(corrId, command, attemptFlag) =>
							sequencer.run {
								dispatchClientRpc(
									_.onCommandFromClient(command, attemptFlag),
									res => SubmitClientCommandReply(corrId, res)
								)
							}

						case SubmitElectorateChange(corrId, reqId, desiredSet) =>
							sequencer.run {
								dispatchClientRpc(
									_.requestElectorateChange(reqId, desiredSet),
									res => SubmitElectorateChangeReply(corrId, res)
								)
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

			/** Detaches this client connection from watchdog tracking for ordered teardown during [[Nio2ClusterBridge.close]]. */
			def detachForShutdown(): Closeable = {
				isConnected = false
				trackedClientConnections.remove(this)
				channel
			}

			/** Marks the client connection disconnected, removes it from [[clientConnections]] and [[trackedClientConnections]], and offloads closing its [[AsynchronousSocketChannel]] onto [[blockingIoExecutor]]. */
			def close(): Unit = {
				isConnected = false
				clientConnections.remove(this)
				trackedClientConnections.remove(this)
				closeChannelAsync(channel)
			}
		}
	}
}
