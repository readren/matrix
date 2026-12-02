package readren.consensus
package nio2

import readren.common.Maybe
import readren.common.collections.ShortSequenceRingMap
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.service.ChannelOrigin
import readren.sequencer.*

import java.io.{Closeable, IOException}
import java.nio.channels.{AsynchronousSocketChannel, ClosedChannelException}
import java.util.concurrent.{TimeUnit, TimeoutException}
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Mixin component definition module providing per-peer connection state, pipelined RPC tracking, outbound batch preparation, and canonical peer membership for [[Nio2ClusterBridgeCdm]]. */
private[nio2] trait Nio2PeerConnectionCdm { thisCdm: Nio2ClusterBridgeCdm =>

	import wireProtocol.{*, given}
	import Nio2ClusterBridgeCdm.*

	/** In-flight outbound RPC promise paired with its coarse watchdog expiration tick and configured timeout duration.
	 * @param correlationId the 16-bit circular identifier matching the outbound request to its wire reply.
	 * @param deadlineTick the [[CoarseClock]] tick at or after which [[PeerRegistry.expireTimedOutRpcs]] fails this promise with a [[TimeoutException]].
	 * @param timeoutMillis the configured millisecond timeout reported in the [[TimeoutException]] message upon expiration. */
	private[nio2] final class PendingRpc[R](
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
	private[nio2] final class OutboundSlot(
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
		/** Cross-thread cancellation latch set on [[sequencer]] when [[PeerConnection.failAllPending]] clears the backlog and read on [[TransportRuntime.batchCodecExecutor]] so worker tasks skip uncached encoding and [[sequencer]] callbacks drop the slot cleanly without abandoning shared cache entries. */
		@volatile var isAbandoned: Boolean = false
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
	private[nio2] final class AttachedTransport(
		val generation: Int,
		override val channel: AsynchronousSocketChannel,
		val receiver: Receiver,
		val transmitter: PipelinedTransmitter[ClusterWireMessage],
		override val watchdogMonitor: ChannelIoWatchdogMonitor,
		val agreedVersion: ProtocolVersion,
		val remoteMaxInboundControlPackageBytes: Int,
		val origin: ChannelOrigin
	) extends WatchedSocketChannel

	/** Sequencer-confined owner of known remote cluster peers, active electorate membership, canonical [[PeerConnection]] instances, and per-tick RPC deadline expiration.
	 * @param boundParticipantId the [[ParticipantId]] of the local consensus participant served by the bridge.
	 * @param createPeerConnection factory constructing a new canonical [[PeerConnection]] when a peer has no active entry. */
	private[nio2] final class PeerRegistry(
		boundParticipantId: ParticipantId,
		createPeerConnection: ParticipantId => PeerConnection
	) {
		/** Known remote cluster peers retained across electorate transitions and active inbound handshakes, excluding [[boundParticipantId]]. */
		private var memorizedProbableParticipants: ListSet[ParticipantId] = ListSet.empty
		/** Latest active electorate peer set reported by [[onActiveElectorateChanged]] (excluding [[boundParticipantId]]), used to retain active members in [[memorizedProbableParticipants]] across transient socket faults. */
		private var activeElectoratePeers: Set[ParticipantId] = Set.empty
		/** Canonical [[sequencer]]-confined map of per-peer connection state keyed by remote [[ParticipantId]]. */
		private val peerConnections: mutable.Map[ParticipantId, PeerConnection] = mutable.Map.empty
		/** Flat [[sequencer]]-confined mirror of [[peerConnections]] values so [[expireTimedOutRpcs]] scans active connections by index with zero iterator allocations on idle ticks. */
		private val activePeerConnections: mutable.ArrayBuffer[PeerConnection] = mutable.ArrayBuffer.empty

		/** Returns the set of remote cluster participant identifiers currently known to this bridge. */
		def probableParticipants: ListSet[ParticipantId] = memorizedProbableParticipants

		/** Records `peerId` in [[memorizedProbableParticipants]] after a successful peer connection attachment. */
		def rememberParticipant(peerId: ParticipantId): Unit = {
			memorizedProbableParticipants = memorizedProbableParticipants + peerId
		}

		/** Removes `peerId` from [[memorizedProbableParticipants]] on socket fault when it is not part of [[activeElectoratePeers]]. */
		def forgetIfNotInActiveElectorate(peerId: ParticipantId): Unit = {
			if !activeElectoratePeers.contains(peerId) then {
				memorizedProbableParticipants = memorizedProbableParticipants - peerId
			}
		}

		/** Synchronizes [[activeElectoratePeers]] and [[memorizedProbableParticipants]] with `change`, pruning excluded peers upon [[SoleElectorateChange]]. */
		def onActiveElectorateChanged(change: ElectorateChange[ParticipantId]): Unit = {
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

		/** Returns the single canonical [[PeerConnection]] for `peerId`, creating one and registering it in [[peerConnections]] and [[activePeerConnections]] if absent. */
		def getOrCreate(peerId: ParticipantId): PeerConnection = {
			assert(sequencer.isInSequence)
			peerConnections.get(peerId) match {
				case Some(existing) => existing
				case None =>
					val created = createPeerConnection(peerId)
					peerConnections.put(peerId, created)
					activePeerConnections.addOne(created)
					created
			}
		}

		/** Removes `peerId` -> `expectedConn` from [[peerConnections]] and [[activePeerConnections]] when still mapped to that instance. */
		def remove(peerId: ParticipantId, expectedConn: PeerConnection): Unit = {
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
		def failOutboundConnectAttempt(peerId: ParticipantId, conn: PeerConnection, connectAttemptId: Int, cause: Throwable): Unit = {
			assert(sequencer.isInSequence)
			if !conn.isConnected && conn.activeConnectAttemptId == connectAttemptId then {
				conn.isConnecting = false
				remove(peerId, conn)
				conn.failAllPending(cause)
			}
		}

		/** Scans [[activePeerConnections]] on [[sequencer]] to fail outbound RPCs whose [[PendingRpc.deadlineTick]] has arrived at `now`.\
		 * Performs zero allocations when no RPC has expired, removes expired entries synchronously before posting each [[PendingRpc.trapSync]] onto its own [[sequencer.run]] turn, and relies on [[ConsensusParticipantSdm.maxInFlightAppendsPerPeer]] (default `2`) keeping total in-flight RPCs small across typical clusters. */
		def expireTimedOutRpcs(now: Long): Unit = {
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

		/** Fails all pending RPCs across registered peers, collects open socket handles into `socketsToClose`, and clears peer routing state for shutdown. */
		def detachAllForShutdown(socketsToClose: mutable.ArrayBuffer[Closeable]): Unit = {
			for conn <- peerConnections.values.toArray do {
				conn.detachAndFailAllPendingForShutdown().foreach(socketsToClose.addOne)
			}
			peerConnections.clear()
			activePeerConnections.clear()
			activeElectoratePeers = Set.empty
			memorizedProbableParticipants = ListSet.empty
		}
	}

	/** Canonical, [[sequencer]]-confined per-peer connection state owning correlation-ID progression, pending RPC tracking, FIFO outbound batch staging, and socket generation lifecycle.
	 * Simultaneous-connect tie-breaking swaps the underlying transport handles on this single instance rather than allocating separate connection objects.
	 * @param peerId the remote participant's identifier.
	 * @param origin whether this connection was initially created as outbound-initiated or inbound-accepted.
	 * @param transportRuntime runtime owning off-sequencer executors and async channel closure.
	 * @param watchdog coarse watchdog monitoring steady-state transport read/write timeouts.
	 * @param envelopeMeasurer sequencer-confined envelope byte-length measurer for inline-vs-stream batch placement.
	 * @param encodedRecordCache sequencer-confined per-record encoding cache shared across peers.
	 * @param isBridgeClosed predicate returning `true` once the owning bridge has begun shutting down.
	 * @param currentParticipantInboundPort accessor returning the currently bound [[ParticipantInboundPort]] or `null` when unbound.
	 * @param onChannelFault callback invoked on [[sequencer]] to remove this peer from routing and probable-participant memory on channel fault.
	 * @param startOutboundConnect callback invoked on [[sequencer]] to initiate an outbound TCP connection attempt. */
	private[nio2] final class PeerConnection(
		val peerId: ParticipantId,
		var origin: ChannelOrigin,
		transportRuntime: TransportRuntime[ClusterWireMessage],
		watchdog: ConnectionWatchdog,
		envelopeMeasurer: EnvelopeMeasurer[thisCdm.type],
		encodedRecordCache: EncodedRecordCache,
		isBridgeClosed: () => Boolean,
		currentParticipantInboundPort: () => ParticipantInboundPort | Null,
		onChannelFault: (ParticipantId, PeerConnection) => Unit,
		startOutboundConnect: (ParticipantId, PeerConnection, Int) => Unit
	) {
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
				watchdog.untrackPeerTransport(oldTransport)
				val supersededGen = oldTransport.generation
				activeTransport = null
				transportRuntime.closeChannelAsync(oldTransport.channel)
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
			watchdog.trackPeerTransport(transport)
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
			encodedRecordCache.drainReferenceQueue()
			val resolved = new Array[EncodedRecord](records.length)
			var index = 0
			while index < records.length do {
				val record = records(index)
				val cached = encodedRecordCache.lookupReady(record, version, drainQueue = false)
				if cached != null then {
					resolved(index) = cached
				} else {
					val encoded = RecordBatchCodec.encodeRecord(record, version, limits)(using wireRecordSerializer)
					encodedRecordCache.putReadyOrCompleteInFlight(record, version, encoded, drainQueue = false)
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
							encodedRecordCache.drainReferenceQueue()
							val resolved = new Array[EncodedRecord](batch.length)
							var index = 0
							var firstMissIndex = -1
							while index < batch.length && firstMissIndex < 0 do {
								val cached = encodedRecordCache.lookupReady(batch(index), targetVersion, drainQueue = false)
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
		 *  - 100% cache hit (`remaining == 0`): zero hops to [[TransportRuntime.batchCodecExecutor]]; [[RecordBatchCodec.assemble]] runs synchronously on [[sequencer]].\
		 *  - One or more cache misses or cache disabled: all [[EncodedRecordCache.LookupResult.RegisteredMiss]] and [[EncodedRecordCache.LookupResult.CacheDisabled]] records in `slot` are collected and encoded sequentially inside a single batched `Runnable` on [[TransportRuntime.batchCodecExecutor]], returning in a single [[sequencer.run]] turn (never one hop per record).\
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
						if remaining == 0 && !isBridgeClosed() && !slot.isAbandoned then {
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
						encodedRecordCache.drainReferenceQueue()
					}
					var index = startIndex
					while index < records.length do {
						val record = records(index)
						encodedRecordCache.lookupOrRegister(record, targetVersion, drainQueue = false) match {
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
							transportRuntime.batchCodecExecutor.execute(() => {
								if !isBridgeClosed() then {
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
										if !isBridgeClosed() then {
											// Always resolve shared InFlight entries even if the originating slot was abandoned so other waiting peers proceed without stalling.
											if encodedMisses != null then {
												val misses = missesToEncode.nn
												encodedRecordCache.drainReferenceQueue()
												var k = 0
												while k < misses.length do {
													encodedRecordCache.completeInFlight(misses(k)._2, encodedMisses(k), drainQueue = false)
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
									encodedRecordCache.drainReferenceQueue()
									var k = 0
									while k < misses.length do {
										encodedRecordCache.completeInFlight(misses(k)._2, Failure(e), drainQueue = false)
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
		 *  - Prunes slots abandoned by [[failAllPending]] or already removed from [[pendingRequests]] (e.g., expired by [[PeerRegistry.expireTimedOutRpcs]]) before any wire write occurs.\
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

		/** Arms single-flight reception on `transport` (`Receiver`) with `timeout = 0` under the coarse watchdog, dispatching replies and inline requests directly on [[sequencer]] while offloading [[RecordBatch.EncodedOutOfLine]] decoding to [[TransportRuntime.batchCodecExecutor]] before resuming reception. */
		def startReceiving(transport: AttachedTransport): Unit = {
			if !isBridgeClosed() && (activeTransport eq transport) then {
				transport.receiver.receive[ClusterWireMessage](
					transport.agreedVersion,
					0L,
					TimeUnit.MILLISECONDS
				) {
					case response: ConsensusRpcResponse =>
						sequencer.run {
							if !isBridgeClosed() && (activeTransport eq transport) then {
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
							if isBridgeClosed() then {
								try batchSource.close() catch { case NonFatal(_) => () }
								closeInboundNestedSourcesQuietly(nestedSources)
								closeInboundSnapshotIfPresent(request)
							} else {
								val decodeVersion = transport.agreedVersion
								val limits = bridgeConfig.allocationLimits
								try {
									transportRuntime.batchCodecExecutor.execute(() => {
										if isBridgeClosed() then {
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
												// Dispose the temporary batch skeleton stream immediately before handing records to the participant inbound port.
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
													if isBridgeClosed() || (activeTransport ne transport) then {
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
										if !isBridgeClosed() then {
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
								if isBridgeClosed() || (activeTransport ne transport) then {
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
							if !isBridgeClosed() && (activeTransport eq transport) then {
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

		/** Quietly closes [[SnapshotData.stateMachineSnapshot]] when an inbound [[ClusterWireProtocol.InstallSnapshot]] request is aborted or rejected before participant inbound port adoption. */
		private def closeInboundSnapshotIfPresent(request: ConsensusRpcRequest): Unit = {
			request match {
				case InstallSnapshot(_, _, snapshot, _, _, _) =>
					try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
				case _ => ()
			}
		}

		/** Delivers a decoded inbound consensus request to the currently bound [[ParticipantInboundPort]], transmitting the eventual reply and closing rejected snapshot streams on failure. */
		private def dispatchDecodedInboundRequest(request: ConsensusRpcRequest, decodedBatch: IArray[Record]): Unit = {
			val participantInboundPort = currentParticipantInboundPort()
			if participantInboundPort == null then {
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
						val cap = participantInboundPort.onHowAreYou(peerId, info)
						cap.andThen(
							stateInfo => transmitResponse(HowAreYouReply(corrId, stateInfo)),
							_ => ()
						)

					case RequestBallot(corrId, info) =>
						val cap = participantInboundPort.onRequestBallot(peerId, info)
						cap.andThen(
							ballot => transmitResponse(RequestBallotReply(corrId, ballot)),
							_ => ()
						)

					case AppendRecords(corrId, inqTerm, prevIdx, prevTerm, batch, lCommit, termAtCommit) =>
						try {
							val cap = participantInboundPort.onAppendRecords(peerId, inqTerm, prevIdx, prevTerm, decodedBatch, lCommit, termAtCommit)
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
						// The participant inbound port adopts snapshot and tail-batch ownership only on successful async completion; close them on synchronous throw or Capture failure.
						inline def closeUnadoptedResources(): Unit = {
							try snapshot.stateMachineSnapshot.close() catch { case NonFatal(_) => () }
							batch match {
								case RecordBatch.EncodedOutOfLine(_, nestedSources) =>
									closeInboundNestedSourcesQuietly(nestedSources)
								case _ => ()
							}
						}
						try {
							val cap = participantInboundPort.onInstallSnapshot(peerId, inqTerm, snapshot, decodedBatch, lCommit, termAtCommit)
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
						participantInboundPort.onQuiescencePermitted(peerId, secIdx)
						transmitResponse(PermitQuiescenceReply(corrId))
				}
			}
		}

		/** Tears down this [[PeerConnection]] when a reception or decode fault matches `transport`, detaching the socket and invoking [[onChannelFault]] before failing pending requests. */
		private def handleInboundChannelFault(transport: AttachedTransport, cause: Throwable): Unit = {
			if activeTransport eq transport then {
				// Detach and remove before failing pending promises so synchronous Captor.trapSync retries never transmit onto the dead transport or get orphaned outside peerConnections.
				closeSilently()
				onChannelFault(peerId, this)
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

		/** Detaches the active transport, removes it from watchdog tracking, offloads socket closure onto [[TransportRuntime.blockingIoExecutor]], and advances [[connectionGeneration]] without touching pending requests. */
		def closeSilently(): Unit = {
			val oldTransport = activeTransport
			activeTransport = null
			isConnecting = false
			connectionGeneration += 1
			if oldTransport != null then {
				watchdog.untrackPeerTransport(oldTransport)
				transportRuntime.closeChannelAsync(oldTransport.channel)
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
				watchdog.untrackPeerTransport(oldTransport)
				Maybe.some(oldTransport.channel)
			} else {
				Maybe.empty
			}
		}
	}
}
