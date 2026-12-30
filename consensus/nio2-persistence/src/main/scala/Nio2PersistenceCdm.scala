package readren.consensus.persistence.nio2

import readren.common.{BlockingIoExecutor, ByteSource, Maybe}
import readren.consensus.ConsensusStorageCdm
import readren.consensus.persistence.nio2.engine.{StreamCompactionMetrics, StreamLoadSnapshot, WalEngine, WalSaveSubmission}
import readren.consensus.protocol.*
import readren.serialization.*

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.util
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.deferred
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

/** Component Definition Module (CDM) implementing [[ConsensusStorageCdm.Workspace]] and [[ConsensusStorageCdm.Storage]] backed by a shared per-WAL-device [[WalEngine]] and [[SnapshotStore]].\
 * Declares the 4 directional domain codecs (`participantIdSerializer`, `participantIdDeserializer`, `clientCommandSerializer`, `clientCommandDeserializer`) with identical names to `BridgeWireProtocolCdm` so a node mixing `ConsensusParticipantSdm with Nio2ClusterBridgeCdm with Nio2PersistenceCdm` supplies them once.\
 * Upholds all Milestone B invariants:
 *  - Strictly non-blocking `O(1)` `getRecordAt` and `getRecordsBetween` on `sequencer` via an in-memory power-of-2 circular ring buffer.
 *  - Automatic dual-mode `ByteSource`-backed `ClientCommand` re-anchoring onto immutable WAL slices (`WalSliceByteSource`) with immediate ephemeral staging cleanup post-`fsync`.
 *  - Two-stage offloaded snapshot persistence onto `BlockingIoExecutor` so multi-megabyte snapshot copies never stall the shared WAL writer thread.
 *  - Borrow-safe ownership across `truncateSuffix`, `truncatePrefix`, `resetLog`, failed saves, and `release()`. */
trait Nio2PersistenceCdm extends ConsensusStorageCdm {
	import Nio2PersistenceCdm.*
	import WalBinaryFormat.*

	/** Serializer for [[ParticipantId]] values persisted in `votedFor` and `ElectorateChange` records/snapshots. */
	given participantIdSerializer: Serializer[ParticipantId] = deferred

	/** Deserializer for [[ParticipantId]] values recovered from `votedFor` and `ElectorateChange` records/snapshots. */
	given participantIdDeserializer: Deserializer[ParticipantId] = deferred

	/** Serializer for [[ClientCommand]] entries persisted in `CommandRecord` WAL frames. */
	given clientCommandSerializer: Serializer[ClientCommand] = deferred

	/** Deserializer for [[ClientCommand]] entries recovered on `Storage.load` or re-hydrated post-`fsync` onto [[WalSliceByteSource]]s. */
	given clientCommandDeserializer: Deserializer[ClientCommand] = deferred

	override type WS = DurableWorkspace

	/** Threshold above which `Storage.save` offloads multi-record batch serialization onto `BlockingIoExecutor` instead of encoding inline on `sequencer`. */
	private final val InlineEncodeMaxRecords: Int = 16

	/** Reusable `sequencer`-confined writers for fast-path steady-state single-record saves (never touched off `sequencer`). */
	private lazy val sequencerOutWriter: WalBinaryWriter = new WalBinaryWriter(ProtocolVersion.OF_THIS_PROJECT, 1024)
	private lazy val sequencerNestedWriter: WalBinaryWriter = new WalBinaryWriter(ProtocolVersion.OF_THIS_PROJECT, 1024)

	/** Quietly invokes [[discardClientCommand]], logging and absorbing any non-fatal exception. */
	private def discardClientCommandQuietly(command: ClientCommand): Unit = {
		try discardClientCommand(command)
		catch {
			case NonFatal(e) => scribe.error(s"discardClientCommand threw unexpectedly for command $command:", e)
		}
	}

	/** Quietly invokes a retirement callback, logging and absorbing any non-fatal exception. */
	private def retireCommandQuietly(command: ClientCommand, callback: ClientCommand => Unit): Unit = {
		try callback(command)
		catch {
			case NonFatal(e) => scribe.error(s"retireEvictedCommand threw unexpectedly for command $command:", e)
		}
	}

	/** Quietly closes a [[SnapshotByteSource]], logging and absorbing any non-fatal exception. */
	private def closeSnapshotQuietly(source: SnapshotByteSource): Unit = {
		try source.close()
		catch {
			case NonFatal(e) => scribe.error("Closing SnapshotByteSource threw unexpectedly:", e)
		}
	}

	/** Immutable snapshot of pending mutations accumulated on a [[DurableWorkspace]] between consecutive `Storage.save` invocations. */
	private[nio2] final class PendingWorkspaceDelta(
		val dirtyTermAndVote: Boolean,
		val currentTerm: Term,
		val votedFor: Maybe[ParticipantId],
		val hasLogReset: Boolean,
		val hasTruncatePrefix: Boolean,
		val pendingSnapshot: Maybe[SnapshotData[ParticipantId]],
		val hasTruncateSuffix: Boolean,
		val truncateSuffixFrom: RecordIndex,
		val firstAppendedIndex: RecordIndex,
		val appendedRecords: Array[Record]
	) {
		inline def hasSnapshot: Boolean = (hasLogReset || hasTruncatePrefix) && pendingSnapshot.isDefined
		inline def isEmpty: Boolean =
			!dirtyTermAndVote && !hasLogReset && !hasTruncatePrefix && !hasTruncateSuffix && appendedRecords.isEmpty
	}

	/** `sequencer`-confined durable [[Workspace]] retaining the uncompacted log suffix in a power-of-2 circular array for strictly non-blocking `O(1)` reads while accumulating exact mutation deltas for atomic `STREAM_DELTA` persistence in [[DurableStorage.save]]. */
	final class DurableWorkspace private[nio2] (
		initialTerm: Term,
		initialVotedFor: Maybe[ParticipantId],
		initialSnapshot: Maybe[SnapshotData[ParticipantId]],
		initialLogBufferOffset: RecordIndex,
		initialRecords: Array[Record],
		initialRecordByteLengths: Array[Int],
		walEngine: WalEngine,
		compactionMetrics: StreamCompactionMetrics,
		compactionPolicy: WalCompactionPolicy
	) extends Workspace with WalCompactionContext {

		private var _currentTerm: Term = initialTerm
		private var _votedFor: Maybe[ParticipantId] = initialVotedFor
		private var _latestSnapshot: Maybe[SnapshotData[ParticipantId]] = initialSnapshot
		private var _logBufferOffset: RecordIndex = initialLogBufferOffset
		private var _firstEmptyRecordIndex: RecordIndex = initialLogBufferOffset + initialRecords.length
		private var _released: Boolean = false

		// Power-of-2 circular ring buffer retaining [logBufferOffset, firstEmptyRecordIndex).
		private var ringCapacity: Int = {
			var cap = 16
			while cap < initialRecords.length do cap <<= 1
			cap
		}
		private var ringMask: Int = ringCapacity - 1
		private var ringHead: Int = 0
		private var ringSize: Int = initialRecords.length
		private var ring: Array[Record] = {
			val arr = new Array[Record](ringCapacity)
			if initialRecords.nonEmpty then {
				System.arraycopy(initialRecords, 0, arr, 0, initialRecords.length)
			}
			arr
		}
		// Parallel primitive array storing each retained record's exact persisted WAL byte length (0L until Storage.save settles).
		private var recordByteLengths: Array[Int] = {
			val arr = new Array[Int](ringCapacity)
			if initialRecordByteLengths.nonEmpty then {
				System.arraycopy(initialRecordByteLengths, 0, arr, 0, initialRecordByteLengths.length)
			}
			arr
		}

		// Sequencer-confined incremental compactable-byte accounting invariant:
		// _logBufferOffset - 1L <= accountedAppliedIndex < _firstEmptyRecordIndex, and
		// _compactableRecordBytes equals the sum of recordByteLengths over [_logBufferOffset, accountedAppliedIndex].
		private var accountedAppliedIndex: RecordIndex = initialLogBufferOffset - 1L
		private var _compactableRecordBytes: Long = 0L

		// Transient evaluation cursor valid strictly during synchronous compactionPolicy.determineRetention(this).
		private var evaluationCompactableCount: Long = 0L
		private var evaluationUpperBound: RecordIndex = initialLogBufferOffset - 1L

		// Pending mutation delta state accumulated since the last Storage.load / Storage.save snapshot.
		private var dirtyTermAndVote: Boolean = false
		private var hasPendingLogReset: Boolean = false
		private var hasPendingTruncatePrefix: Boolean = false
		private var pendingSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty
		private var hasPendingTruncateSuffix: Boolean = false
		private var pendingTruncateSuffixFrom: RecordIndex = 0L
		/** Highest index up to which the current ring matches the already-durable log prefix; pending appends are always `[durableWatermark, _firstEmptyRecordIndex)`. */
		private var durableWatermark: RecordIndex = _firstEmptyRecordIndex

		/** Returns `true` if [[release]] has already been invoked on this workspace. */
		private[nio2] inline def isReleased: Boolean = _released

		override def getCurrentTerm: Term = _currentTerm

		override def setCurrentTerm(term: Term): Unit = {
			_currentTerm = term
			dirtyTermAndVote = true
		}

		override def getVotedFor: Maybe[ParticipantId] = _votedFor

		override def setVotedFor(votedFor: Maybe[ParticipantId]): Unit = {
			_votedFor = votedFor
			dirtyTermAndVote = true
		}

		override def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
			_currentTerm = term
			_votedFor = votedFor
			dirtyTermAndVote = true
		}

		override def logBufferOffset: RecordIndex = _logBufferOffset

		override def firstEmptyRecordIndex: RecordIndex = _firstEmptyRecordIndex

		override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = _latestSnapshot

		override def compactableRecordCount: Long = evaluationCompactableCount

		override def compactableRecordBytes: Long = _compactableRecordBytes

		override def pinnedSegmentAge: Long = {
			val oldestSegId = compactionMetrics.oldestRecordSegmentId
			if oldestSegId > 0L then (walEngine.currentActiveSegmentId - oldestSegId).max(0L) else 0L
		}

		override def compactableRecordBytesFromNewest(offsetFromNewest: Int): Long = {
			val targetIndex = evaluationUpperBound - offsetFromNewest.toLong
			if offsetFromNewest < 0 || targetIndex < _logBufferOffset || targetIndex > evaluationUpperBound then 0L
			else {
				val slot = (ringHead + (targetIndex - _logBufferOffset).toInt) & ringMask
				recordByteLengths(slot).toLong
			}
		}

		override def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
			if _released then ConsensusStorageCdm.NoCompaction
			else {
				// Clamp strictly to retained applied records so unapplied or uncommitted tail entries never contribute bytes or counts to compaction triggers.
				val upperBound = highestAppliedCommandIndex.min(_firstEmptyRecordIndex - 1L)
				val targetAccounted = upperBound.max(_logBufferOffset - 1L)
				if accountedAppliedIndex < targetAccounted then {
					var idx = accountedAppliedIndex + 1L
					while idx <= targetAccounted do {
						val slot = (ringHead + (idx - _logBufferOffset).toInt) & ringMask
						_compactableRecordBytes += recordByteLengths(slot).toLong
						idx += 1L
					}
					accountedAppliedIndex = targetAccounted
				} else if accountedAppliedIndex > targetAccounted then {
					var idx = accountedAppliedIndex
					while idx > targetAccounted do {
						val slot = (ringHead + (idx - _logBufferOffset).toInt) & ringMask
						_compactableRecordBytes -= recordByteLengths(slot).toLong
						idx -= 1L
					}
					accountedAppliedIndex = targetAccounted
				}
				val count = upperBound - _logBufferOffset + 1L
				if count <= 0L then ConsensusStorageCdm.NoCompaction
				else {
					evaluationCompactableCount = count
					evaluationUpperBound = upperBound
					compactionPolicy.determineRetention(this)
				}
			}
		}

		override def getRecordAt(index: RecordIndex): Record = {
			if index < _logBufferOffset || index >= _firstEmptyRecordIndex then {
				throw new IndexOutOfBoundsException(s"Record index $index out of workspace bounds [${_logBufferOffset}, ${_firstEmptyRecordIndex})")
			}
			val slot = (ringHead + (index - _logBufferOffset).toInt) & ringMask
			ring(slot)
		}

		override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
			if from > until then {
				throw new IllegalArgumentException(s"Invalid getRecordsBetween range: from ($from) > until ($until)")
			}
			if from == until then IArray.empty[Record]
			else {
				if from < _logBufferOffset || until > _firstEmptyRecordIndex then {
					throw new IndexOutOfBoundsException(s"Record range [$from, $until) out of workspace bounds [${_logBufferOffset}, ${_firstEmptyRecordIndex})")
				}
				val count = (until - from).toInt
				val out = new Array[Record](count)
				val startSlot = (ringHead + (from - _logBufferOffset).toInt) & ringMask
				val firstChunk = math.min(count, ringCapacity - startSlot)
				System.arraycopy(ring, startSlot, out, 0, firstChunk)
				if firstChunk < count then {
					System.arraycopy(ring, 0, out, firstChunk, count - firstChunk)
				}
				IArray.unsafeFromArray(out)
			}
		}

		override def appendRecord(record: Record): Unit = {
			ensureRingCapacityForOneMore()
			val slot = (ringHead + ringSize) & ringMask
			ring(slot) = record
			recordByteLengths(slot) = 0
			ringSize += 1
			_firstEmptyRecordIndex += 1L
		}

		override def truncateSuffix(fromIndex: RecordIndex): Unit = {
			if fromIndex < _firstEmptyRecordIndex then {
				val clampedFrom = math.max(_logBufferOffset, fromIndex)
				val targetSize = (clampedFrom - _logBufferOffset).toInt
				while ringSize > targetSize do {
					ringSize -= 1
					val slot = (ringHead + ringSize) & ringMask
					val removedIndex = _logBufferOffset + ringSize
					if removedIndex <= accountedAppliedIndex then {
						_compactableRecordBytes -= recordByteLengths(slot).toLong
					}
					recordByteLengths(slot) = 0
					val evicted = ring(slot)
					ring(slot) = null.asInstanceOf[Record]
					evicted match {
						case cr: CommandRecord[ClientCommand] @unchecked =>
							discardClientCommandQuietly(cr.command)
						case _ => ()
					}
				}
				_firstEmptyRecordIndex = clampedFrom
				if accountedAppliedIndex >= _firstEmptyRecordIndex then {
					accountedAppliedIndex = _firstEmptyRecordIndex - 1L
				}
				if accountedAppliedIndex < _logBufferOffset then _compactableRecordBytes = 0L
				if _firstEmptyRecordIndex < durableWatermark then {
					durableWatermark = _firstEmptyRecordIndex
					if !hasPendingLogReset then {
						if !hasPendingTruncateSuffix || clampedFrom < pendingTruncateSuffixFrom then {
							hasPendingTruncateSuffix = true
							pendingTruncateSuffixFrom = clampedFrom
						}
					}
				}
			}
		}

		override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
			val newOffset = snapshot.lastIncludedRecordIndex + 1L
			val dropLong = newOffset - _logBufferOffset
			if dropLong > 0L then {
				val dropCount = math.min(dropLong, ringSize.toLong).toInt
				var i = 0
				while i < dropCount do {
					val slot = (ringHead + i) & ringMask
					val removedIndex = _logBufferOffset + i
					if removedIndex <= accountedAppliedIndex then {
						_compactableRecordBytes -= recordByteLengths(slot).toLong
					}
					recordByteLengths(slot) = 0
					val evicted = ring(slot)
					ring(slot) = null.asInstanceOf[Record]
					evicted match {
						case cr: CommandRecord[ClientCommand] @unchecked =>
							discardClientCommandQuietly(cr.command)
						case _ => ()
					}
					i += 1
				}
				ringHead = (ringHead + dropCount) & ringMask
				ringSize -= dropCount
				_logBufferOffset = newOffset
				if _firstEmptyRecordIndex < newOffset then _firstEmptyRecordIndex = newOffset
				if accountedAppliedIndex < newOffset - 1L then {
					accountedAppliedIndex = newOffset - 1L
					_compactableRecordBytes = 0L
				}
			}
			// Do NOT close the displaced snapshot here; borrow-aware retirement is managed by PrimaryState after save settles.
			_latestSnapshot = Maybe(snapshot)
			pendingSnapshot = Maybe(snapshot)
			if durableWatermark < newOffset then durableWatermark = newOffset
			if hasPendingTruncateSuffix && pendingTruncateSuffixFrom <= newOffset then {
				hasPendingTruncateSuffix = false
			}
			if !hasPendingLogReset then {
				hasPendingTruncatePrefix = true
			}
		}

		override def resetLog(
			snapshot: SnapshotData[ParticipantId],
			tailRecords: IArray[Record],
			retireEvictedCommand: ClientCommand => Unit = discardClientCommand
		): Unit = {
			// Build identity lookup for tailRecords commands only when tailRecords contains CommandRecords so aliased commands are never retired.
			var aliasedCommands: util.IdentityHashMap[ClientCommand, java.lang.Boolean] | Null = null
			var t = 0
			while t < tailRecords.length do {
				tailRecords(t) match {
					case cr: CommandRecord[ClientCommand] @unchecked =>
						if aliasedCommands eq null then {
							aliasedCommands = new util.IdentityHashMap[ClientCommand, java.lang.Boolean](tailRecords.length)
						}
						aliasedCommands.nn.put(cr.command, java.lang.Boolean.TRUE)
					case _ => ()
				}
				t += 1
			}

			var i = 0
			while i < ringSize do {
				val slot = (ringHead + i) & ringMask
				val evicted = ring(slot)
				ring(slot) = null.asInstanceOf[Record]
				recordByteLengths(slot) = 0
				evicted match {
					case cr: CommandRecord[ClientCommand] @unchecked =>
						val isAliased = (aliasedCommands ne null) && aliasedCommands.nn.containsKey(cr.command)
						if !isAliased then retireCommandQuietly(cr.command, retireEvictedCommand)
					case _ => ()
				}
				i += 1
			}

			ringHead = 0
			ringSize = 0
			val newOffset = snapshot.lastIncludedRecordIndex + 1L
			_logBufferOffset = newOffset
			_firstEmptyRecordIndex = newOffset
			accountedAppliedIndex = newOffset - 1L
			_compactableRecordBytes = 0L

			// Do NOT close the displaced snapshot here; borrow-aware retirement is managed by PrimaryState after save settles.
			_latestSnapshot = Maybe(snapshot)
			hasPendingLogReset = true
			hasPendingTruncatePrefix = false
			hasPendingTruncateSuffix = false
			pendingSnapshot = Maybe(snapshot)
			durableWatermark = newOffset

			t = 0
			while t < tailRecords.length do {
				appendRecord(tailRecords(t))
				t += 1
			}
		}

		override def release(): sequencer.Capture[Unit] = {
			if !_released then {
				_released = true
				var i = 0
				while i < ringSize do {
					val slot = (ringHead + i) & ringMask
					val rec = ring(slot)
					ring(slot) = null.asInstanceOf[Record]
					recordByteLengths(slot) = 0
					rec match {
						case cr: CommandRecord[ClientCommand] @unchecked =>
							discardClientCommandQuietly(cr.command)
						case _ => ()
					}
					i += 1
				}
				ringHead = 0
				ringSize = 0
				accountedAppliedIndex = _logBufferOffset - 1L
				_compactableRecordBytes = 0L
				_latestSnapshot.foreach(snap => closeSnapshotQuietly(snap.stateMachineSnapshot))
				_latestSnapshot = Maybe.empty
				pendingSnapshot = Maybe.empty
			}
			sequencer.Capture_unit
		}

		/** Extracts and clears the accumulated mutation delta for [[DurableStorage.save]] strictly on `sequencer`. */
		private[nio2] def snapshotAndClearPendingDelta(): PendingWorkspaceDelta = {
			val appendCount = (_firstEmptyRecordIndex - durableWatermark).toInt
			val appended = if appendCount > 0 then {
				val arr = new Array[Record](appendCount)
				val startSlot = (ringHead + (durableWatermark - _logBufferOffset).toInt) & ringMask
				val firstChunk = math.min(appendCount, ringCapacity - startSlot)
				System.arraycopy(ring, startSlot, arr, 0, firstChunk)
				if firstChunk < appendCount then {
					System.arraycopy(ring, 0, arr, firstChunk, appendCount - firstChunk)
				}
				arr
			} else {
				EmptyRecordArray
			}

			val delta = new PendingWorkspaceDelta(
				dirtyTermAndVote = dirtyTermAndVote,
				currentTerm = _currentTerm,
				votedFor = _votedFor,
				hasLogReset = hasPendingLogReset,
				hasTruncatePrefix = hasPendingTruncatePrefix,
				pendingSnapshot = pendingSnapshot,
				hasTruncateSuffix = hasPendingTruncateSuffix,
				truncateSuffixFrom = pendingTruncateSuffixFrom,
				firstAppendedIndex = durableWatermark,
				appendedRecords = appended
			)

			dirtyTermAndVote = false
			hasPendingLogReset = false
			hasPendingTruncatePrefix = false
			pendingSnapshot = Maybe.empty
			hasPendingTruncateSuffix = false
			pendingTruncateSuffixFrom = 0L
			durableWatermark = _firstEmptyRecordIndex
			delta
		}

		/** Swaps a staged `CommandRecord` at `recordIndex` with its WAL-slice-backed re-anchored replacement and discards the original ephemeral command immediately on `sequencer`. */
		private[nio2] def swapReanchoredCommand(recordIndex: RecordIndex, reanchoredCommand: ClientCommand): Unit = {
			if !_released && recordIndex >= _logBufferOffset && recordIndex < _firstEmptyRecordIndex then {
				val slot = (ringHead + (recordIndex - _logBufferOffset).toInt) & ringMask
				ring(slot) match {
					case orig: CommandRecord[ClientCommand] @unchecked =>
						ring(slot) = CommandRecord(orig.term, reanchoredCommand)
						if orig.command ne reanchoredCommand then {
							discardClientCommandQuietly(orig.command)
						}
					case _ =>
						discardClientCommandQuietly(reanchoredCommand)
				}
			} else {
				discardClientCommandQuietly(reanchoredCommand)
			}
		}

		/** Swaps the workspace's active snapshot source from the ephemeral `expectedIncoming` source to the newly persisted `managedSource`, closing `expectedIncoming` immediately. */
		private[nio2] def swapPersistedSnapshotSource(
			expectedIncoming: SnapshotByteSource,
			managedSource: ManagedSnapshotByteSource
		): Unit = {
			if !_released && _latestSnapshot.isDefined then {
				val cur = _latestSnapshot.get
				if cur.stateMachineSnapshot eq expectedIncoming then {
					_latestSnapshot = Maybe(
						new SnapshotData[ParticipantId](
							cur.lastIncludedRecordIndex,
							cur.lastIncludedRecordTerm,
							cur.latestElectorateChange,
							cur.latestElectorateChangeIndex,
							managedSource
						)
					)
					if expectedIncoming ne managedSource then {
						closeSnapshotQuietly(expectedIncoming)
					}
				} else {
					managedSource.close()
				}
			} else {
				managedSource.close()
			}
		}

		/** Records exact persisted WAL byte lengths for `encodedRecords` starting at `firstAppendedIndex` strictly on `sequencer` after durability settles. */
		private[nio2] def recordPersistedByteLengths(firstAppendedIndex: RecordIndex, encodedRecords: Array[EncodedWalRecord]): Unit = {
			if !_released then {
				var i = 0
				while i < encodedRecords.length do {
					val idx = firstAppendedIndex + i
					if idx >= _logBufferOffset && idx < _firstEmptyRecordIndex then {
						val slot = (ringHead + (idx - _logBufferOffset).toInt) & ringMask
						val oldLen = recordByteLengths(slot)
						val newLen = encodedRecords(i).totalByteLength.toInt
						recordByteLengths(slot) = newLen
						if idx <= accountedAppliedIndex then {
							_compactableRecordBytes += (newLen.toLong - oldLen.toLong)
						}
					}
					i += 1
				}
			}
		}

		private def ensureRingCapacityForOneMore(): Unit = {
			if ringSize == ringCapacity then {
				val newCap = ringCapacity << 1
				val newRing = new Array[Record](newCap)
				val newByteLengths = new Array[Int](newCap)
				val firstChunk = ringCapacity - ringHead
				System.arraycopy(ring, ringHead, newRing, 0, firstChunk)
				System.arraycopy(recordByteLengths, ringHead, newByteLengths, 0, firstChunk)
				if ringHead > 0 then {
					System.arraycopy(ring, 0, newRing, firstChunk, ringHead)
					System.arraycopy(recordByteLengths, 0, newByteLengths, firstChunk, ringHead)
				}
				ring = newRing
				recordByteLengths = newByteLengths
				ringCapacity = newCap
				ringMask = newCap - 1
				ringHead = 0
			}
		}
	}

	/** Durable [[Storage]] SPI implementation binding a single logical [[WalStreamId]] onto a shared per-WAL-device [[WalEngine]].\
	 * Neither [[load]] nor [[save]] ever throws synchronously or blocks `sequencer`.
	 * @param walEngine shared per-device WAL engine handling multiplexed group-commit `fsync` and segment lifecycle.
	 * @param streamId unique [[WalStreamId]] identifying this participant's logical WAL stream and snapshot namespace (defaults to [[WalStreamId.Default]] for single-stream deployments).
	 * @param compactionPolicy optional per-stream [[WalCompactionPolicy]] overriding [[WalCompactionPolicy.defaultFor]] for `walEngine.config`. */
	final class DurableStorage(
		val walEngine: WalEngine,
		val streamId: WalStreamId = WalStreamId.Default,
		compactionPolicy: Maybe[WalCompactionPolicy] = Maybe.empty
	) extends Storage {

		/** Effective [[WalCompactionPolicy]] governing workspaces loaded through this storage instance, defaulting to [[WalCompactionPolicy.defaultFor]]. */
		val resolvedCompactionPolicy: WalCompactionPolicy =
			if compactionPolicy.isDefined then compactionPolicy.get else WalCompactionPolicy.defaultFor(walEngine.config)

		override def load: sequencer.Capture[DurableWorkspace] = {
			try {
				new sequencer.Captor[DurableWorkspace] { thisCaptor =>
					walEngine.requestLoadSnapshot(
						streamId,
						{
							case Failure(cause) =>
								sequencer.run {
									thisCaptor.trapSync(cause)
									()
								}

							case Success((snap, leasedHandles)) =>
								// Fast path when stream has never been persisted: no disk reads or domain deserialization needed.
								if !snap.hasMetadata && snap.recordLocations.isEmpty then {
									releaseTemporaryLeases(leasedHandles, runDeletionInline = false)
									sequencer.run {
										val ws = new DurableWorkspace(
											initialTerm = PRE_INIT,
											initialVotedFor = Maybe.empty,
											initialSnapshot = Maybe.empty,
											initialLogBufferOffset = 1L,
											initialRecords = EmptyRecordArray,
											initialRecordByteLengths = EmptyIntArray,
											walEngine = walEngine,
											compactionMetrics = snap.compactionMetrics,
											compactionPolicy = resolvedCompactionPolicy
										)
										thisCaptor.captureSync(ws)
										()
									}
								} else {
									BlockingIoExecutor.executeAlways(walEngine.config.blockingIoExecutor, () => {
										hydrateWorkspaceOnBlockingIo(snap, leasedHandles, thisCaptor)
									})
								}
						}
					)
				}
			} catch {
				case NonFatal(e) => sequencer.Failed(e)
			}
		}

		override def save(workspace: DurableWorkspace): sequencer.Capture[Unit] = {
			try {
				if workspace.isReleased then {
					return sequencer.Failed(new IllegalStateException(s"Cannot save already-released DurableWorkspace for stream ${streamId.toLong}"))
				}

				val delta = workspace.snapshotAndClearPendingDelta()
				if delta.isEmpty then {
					return sequencer.Capture_unit
				}

				val version = walEngine.config.codecVersion
				val needsOffload = delta.hasSnapshot || delta.appendedRecords.length > InlineEncodeMaxRecords

				if !needsOffload then {
					// Fast path on sequencer: zero disk I/O, small bounded encoding (embedded ByteSource payloads are NOT read or copied).
					val encodedVotedFor: Array[Byte] | Null =
						if delta.dirtyTermAndVote && delta.votedFor.isDefined then {
							encodeParticipantId(delta.votedFor.get, version, sequencerOutWriter)
						} else null

					val appendedRecords = delta.appendedRecords
					val encodedRecords: Array[EncodedWalRecord] =
						if appendedRecords.isEmpty then EmptyEncodedRecordArray
						else {
							val arr = new Array[EncodedWalRecord](appendedRecords.length)
							var i = 0
							while i < appendedRecords.length do {
								arr(i) = encodeRecord[ClientCommand, ParticipantId](appendedRecords(i), version, sequencerOutWriter, sequencerNestedWriter)
								i += 1
							}
							arr
						}

					val mask = buildMutationMask(delta)
					val req = new PendingSaveRequest(
						workspace = workspace,
						streamId = streamId,
						codecVersion = version,
						mutationMask = mask,
						currentTerm = delta.currentTerm,
						hasVotedFor = delta.dirtyTermAndVote && delta.votedFor.isDefined,
						initialEncodedVotedFor = encodedVotedFor,
						incomingSnapshotSource = Maybe.empty,
						truncateSuffixFrom = delta.truncateSuffixFrom,
						firstAppendedIndex = delta.firstAppendedIndex,
						initialEncodedRecords = encodedRecords
					)
					walEngine.submitSave(req)
					req
				} else {
					// Two-stage offloaded path onto BlockingIoExecutor: snapshot staging + bulk record encoding never block sequencer or the shared WAL writer thread.
					val mask = buildMutationMask(delta)
					val incomingSnapSrc = delta.pendingSnapshot.map(_.stateMachineSnapshot)
					val req = new PendingSaveRequest(
						workspace = workspace,
						streamId = streamId,
						codecVersion = version,
						mutationMask = mask,
						currentTerm = delta.currentTerm,
						hasVotedFor = delta.dirtyTermAndVote && delta.votedFor.isDefined,
						initialEncodedVotedFor = null,
						incomingSnapshotSource = incomingSnapSrc,
						truncateSuffixFrom = delta.truncateSuffixFrom,
						firstAppendedIndex = delta.firstAppendedIndex,
						initialEncodedRecords = EmptyEncodedRecordArray
					)

					BlockingIoExecutor.executeStrictly(walEngine.config.blockingIoExecutor, () => {
						prepareOffloadedSaveAndSubmit(delta, version, req)
					}) { rejection =>
						req.onWalFailed(rejection)
					}
					req
				}
			} catch {
				case NonFatal(e) => sequencer.Failed(e)
			}
		}

		/** Runs on `BlockingIoExecutor`: materializes any snapshot file atomically via [[SnapshotStore]], encodes `votedFor` and `appendedRecords`, and submits `req` to [[walEngine]]. */
		private def prepareOffloadedSaveAndSubmit(
			delta: PendingWorkspaceDelta,
			version: ProtocolVersion,
			req: PendingSaveRequest
		): Unit = {
			var stagedManaged: ManagedSnapshotByteSource | Null = null
			try {
				val outWriter = new WalBinaryWriter(version, 1024)
				val nestedWriter = new WalBinaryWriter(version, 1024)

				if delta.hasSnapshot then {
					val snap = delta.pendingSnapshot.get
					val encodedEc = encodeElectorateChange[ParticipantId](snap.latestElectorateChange, version, outWriter, nestedWriter)
					val snapSeq = walEngine.snapshotStore.allocateSequence()
					val (managed, payloadCrc) = walEngine.snapshotStore.stageAndPersistSnapshot(
						streamId = streamId,
						lastIncludedRecordIndex = snap.lastIncludedRecordIndex,
						lastIncludedRecordTerm = snap.lastIncludedRecordTerm,
						snapshotSequence = snapSeq,
						source = snap.stateMachineSnapshot
					)
					stagedManaged = managed
					val desc = RawSnapshotDescriptor(
						lastIncludedRecordIndex = snap.lastIncludedRecordIndex,
						lastIncludedRecordTerm = snap.lastIncludedRecordTerm,
						latestElectorateChangeIndex = snap.latestElectorateChangeIndex,
						encodedElectorateChange = encodedEc,
						codecVersion = version,
						snapshotSequence = snapSeq,
						snapshotPayloadLength = managed.size,
						snapshotPayloadCrc32c = payloadCrc
					)
					req.attachStagedSnapshot(desc, managed)
				}

				if delta.dirtyTermAndVote && delta.votedFor.isDefined then {
					req.attachEncodedVotedFor(encodeParticipantId(delta.votedFor.get, version, outWriter))
				}

				val appended = delta.appendedRecords
				if appended.nonEmpty then {
					val arr = new Array[EncodedWalRecord](appended.length)
					var i = 0
					while i < appended.length do {
						arr(i) = encodeRecord[ClientCommand, ParticipantId](appended(i), version, outWriter, nestedWriter)
						i += 1
					}
					req.attachEncodedRecords(arr)
				}

				walEngine.submitSave(req)
			} catch {
				case NonFatal(e) =>
					if stagedManaged ne null then {
						// Orphaned snapshot never committed to WAL: mark superseded and delete asynchronously.
						stagedManaged.nn.markSuperseded()
						stagedManaged.nn.close()
					}
					req.onWalFailed(e)
			}
		}

		/** Runs on `BlockingIoExecutor`: hydrates `votedFor`, `SnapshotData`, and all uncompacted `Record`s (using zero-copy [[WalSliceByteSource]]s for embedded `ByteSource` payloads) while holding temporary segment leases, then posts the constructed [[DurableWorkspace]] to `sequencer`. */
		private def hydrateWorkspaceOnBlockingIo(
			snap: StreamLoadSnapshot,
			leasedHandles: util.HashMap[java.lang.Long, WalSegmentHandle],
			captor: sequencer.Captor[DurableWorkspace]
		): Unit = {
			val openChannels = new util.HashMap[java.lang.Long, FileChannel]()
			val createdSlices = new ArrayBuffer[WalSliceByteSource]()
			var acquiredSnapshotSource: ManagedSnapshotByteSource | Null = null
			val limits = walEngine.config.allocationLimits

			try {
				val decodedVotedFor: Maybe[ParticipantId] =
					if snap.encodedVotedFor eq null then Maybe.empty
					else Maybe(decodeParticipantId[ParticipantId](snap.encodedVotedFor.nn, 0, snap.encodedVotedFor.nn.length, snap.votedForCodecVersion, limits))

				val decodedSnapshot: Maybe[SnapshotData[ParticipantId]] =
					if snap.snapshotDescriptor.isEmpty then Maybe.empty
					else {
						val desc = snap.snapshotDescriptor.get
						val ec = decodeElectorateChange[ParticipantId](desc.encodedElectorateChange, 0, desc.encodedElectorateChange.length, desc.codecVersion, limits)
						val managedOpt = snap.activeSnapshotLifecycle.flatMap(_.tryAcquireSourceHandle())
						if managedOpt.isEmpty then {
							throw new IOException(s"Durable snapshot lifecycle for stream ${streamId.toLong} (seq=${desc.snapshotSequence}) was already superseded during Storage.load")
						}
						acquiredSnapshotSource = managedOpt.get
						Maybe(
							new SnapshotData[ParticipantId](
								lastIncludedRecordIndex = desc.lastIncludedRecordIndex,
								lastIncludedRecordTerm = desc.lastIncludedRecordTerm,
								latestElectorateChange = ec,
								latestElectorateChangeIndex = desc.latestElectorateChangeIndex,
								stateMachineSnapshot = acquiredSnapshotSource.nn
							)
						)
					}

				val locs = snap.recordLocations
				val records = if locs.isEmpty then EmptyRecordArray else new Array[Record](locs.length)
				val recordByteLengths = if locs.isEmpty then EmptyIntArray else new Array[Int](locs.length)
				val smallBuf = ByteBuffer.allocate(9)
				val countLenBuf = ByteBuffer.allocate(8)

				var i = 0
				while i < locs.length do {
					val loc = locs(i)
					recordByteLengths(i) = loc.byteLength
					val segKey = java.lang.Long.valueOf(loc.segmentId)
					val segHandle = leasedHandles.get(segKey)
					if segHandle eq null then {
						throw new WalCorruptionException(s"Missing temporary segment lease for segment ${loc.segmentId} during Storage.load")
					}
					var ch = openChannels.get(segKey)
					if ch eq null then {
						ch = FileChannel.open(segHandle.path, StandardOpenOption.READ)
						openChannels.put(segKey, ch)
					}

					// Read first 5 bytes (kind + term) to decide zero-copy CommandRecord path vs compact metadata record path.
					smallBuf.clear()
					smallBuf.limit(5)
					readFullyAt(ch, smallBuf, loc.fileOffset)
					smallBuf.flip()
					val kind = smallBuf.get(0)
					val term = smallBuf.getInt(1).asInstanceOf[Term]

					records(i) = if kind == RecordKindCommand then {
						if loc.byteLength < 13 then {
							throw new WalCorruptionException(s"Truncated CommandRecord (${loc.byteLength} bytes) at index ${loc.recordIndex}")
						}
						// Read 4-byte skeletonByteLength at fileOffset + 5.
						countLenBuf.clear()
						countLenBuf.limit(4)
						readFullyAt(ch, countLenBuf, loc.fileOffset + 5L)
						countLenBuf.flip()
						val skelLen = countLenBuf.getInt(0)
						val maxSkelLen = loc.byteLength - 13
						if skelLen < 0 || skelLen > maxSkelLen then {
							throw new WalCorruptionException(s"Invalid CommandRecord skeleton length $skelLen (max $maxSkelLen) at index ${loc.recordIndex}")
						}
						val skelBytes = new Array[Byte](skelLen)
						if skelLen > 0 then {
							readFullyAt(ch, ByteBuffer.wrap(skelBytes), loc.fileOffset + 9L)
						}
						var cursor = loc.fileOffset + 9L + skelLen.toLong
						val recordEnd = loc.fileOffset + loc.byteLength.toLong

						// Read 4-byte embeddedByteSourceCount right after skeletonBytes.
						countLenBuf.clear()
						countLenBuf.limit(4)
						readFullyAt(ch, countLenBuf, cursor)
						countLenBuf.flip()
						val embeddedCount = countLenBuf.getInt(0)
						cursor += 4L
						if embeddedCount < 0 || embeddedCount > limits.maxCollectionElements then {
							throw new WalCorruptionException(s"Invalid embeddedByteSourceCount $embeddedCount at index ${loc.recordIndex}")
						}

						val embeddedSources: IArray[ByteSource] = if embeddedCount == 0 then {
							IArray.empty[ByteSource]
						} else {
							val sliceArr = new Array[ByteSource](embeddedCount)
							var s = 0
							while s < embeddedCount do {
								if cursor + 8L > recordEnd then {
									throw new WalCorruptionException(s"Truncated embedded ByteSource length header at index ${loc.recordIndex}")
								}
								countLenBuf.clear()
								readFullyAt(ch, countLenBuf, cursor)
								countLenBuf.flip()
								val payloadLen = countLenBuf.getLong(0)
								cursor += 8L
								if payloadLen <= 0L || cursor + payloadLen > recordEnd then {
									throw new WalCorruptionException(s"Invalid embedded ByteSource payload length $payloadLen at index ${loc.recordIndex}")
								}
								// Zero-copy slice directly over the immutable WAL segment file (acquires its own independent lease).
								val slice = WalSliceByteSource.acquirePinned(segHandle, cursor, payloadLen)
								createdSlices.addOne(slice)
								sliceArr(s) = slice
								cursor += payloadLen
								s += 1
							}
							IArray.unsafeFromArray(sliceArr)
						}
						if cursor != recordEnd then {
							throw new WalCorruptionException(s"CommandRecord length mismatch at index ${loc.recordIndex}: consumed ${cursor - loc.fileOffset}, expected ${loc.byteLength}")
						}
						val command = rehydrateCommand[ClientCommand](skelBytes, loc.codecVersion, embeddedSources, limits)
						CommandRecord(term, command)
					} else {
						val rawRec = new Array[Byte](loc.byteLength)
						readFullyAt(ch, ByteBuffer.wrap(rawRec), loc.fileOffset)
						decodeRecord[ClientCommand, ParticipantId](
							recordBytes = rawRec,
							offset = 0,
							length = rawRec.length,
							version = loc.codecVersion,
							allocationLimits = limits,
							sliceFactory = (_, _) => throw new WalCorruptionException("Non-command WAL record unexpectedly referenced embedded ByteSource")
						)
					}
					i += 1
				}

				sequencer.run {
					val ws = new DurableWorkspace(
						initialTerm = snap.currentTerm,
						initialVotedFor = decodedVotedFor,
						initialSnapshot = decodedSnapshot,
						initialLogBufferOffset = snap.logBufferOffset,
						initialRecords = records,
						initialRecordByteLengths = recordByteLengths,
						walEngine = walEngine,
						compactionMetrics = snap.compactionMetrics,
						compactionPolicy = resolvedCompactionPolicy
					)
					captor.captureSync(ws)
					()
				}
			} catch {
				case NonFatal(e) =>
					var s = 0
					while s < createdSlices.length do {
						try createdSlices(s).close() catch { case NonFatal(_) => () }
						s += 1
					}
					if acquiredSnapshotSource ne null then {
						try acquiredSnapshotSource.nn.close() catch { case NonFatal(_) => () }
					}
					sequencer.run {
						captor.trapSync(e)
						()
					}
			} finally {
				val chIt = openChannels.values().iterator()
				while chIt.hasNext do {
					try chIt.next().close() catch { case NonFatal(_) => () }
				}
				// Release temporary load leases strictly AFTER any WalSliceByteSources acquired their own independent leases.
				releaseTemporaryLeases(leasedHandles, runDeletionInline = true)
			}
		}

		private def buildMutationMask(delta: PendingWorkspaceDelta): Byte = {
			var mask = 0
			if delta.dirtyTermAndVote then mask |= MaskTermAndVote
			if delta.hasLogReset then mask |= MaskLogReset
			if delta.hasTruncatePrefix then mask |= MaskTruncatePrefix
			if delta.hasTruncateSuffix then mask |= MaskTruncateSuffix
			if delta.appendedRecords.nonEmpty then mask |= MaskAppendRecords
			mask.toByte
		}

		/** Single-allocation combined [[sequencer.Captor]], [[WalSaveSubmission]], and `sequencer` completion [[Runnable]]. */
		private final class PendingSaveRequest(
			workspace: DurableWorkspace,
			override val streamId: WalStreamId,
			override val codecVersion: ProtocolVersion,
			override val mutationMask: Byte,
			override val currentTerm: Term,
			override val hasVotedFor: Boolean,
			initialEncodedVotedFor: Array[Byte] | Null,
			incomingSnapshotSource: Maybe[SnapshotByteSource],
			override val truncateSuffixFrom: RecordIndex,
			override val firstAppendedIndex: RecordIndex,
			initialEncodedRecords: Array[EncodedWalRecord]
		) extends sequencer.Captor[Unit] with WalSaveSubmission with Runnable {

			private var _encodedVotedFor: Array[Byte] | Null = initialEncodedVotedFor
			private var _encodedRecords: Array[EncodedWalRecord] = initialEncodedRecords
			private var _snapshotDescriptor: Maybe[RawSnapshotDescriptor] = Maybe.empty
			private var _stagedSnapshotSource: Maybe[ManagedSnapshotByteSource] = Maybe.empty

			// Completion fields published from WAL writer thread / BlockingIoExecutor to sequencer via sequencer.executeSequentially(this).
			@volatile private var walCommitted: Boolean = false
			@volatile private var failureCause: Throwable | Null = null
			@volatile private var rehydratedCommands: Array[AnyRef | Null] | Null = null

			override def encodedVotedFor: Array[Byte] | Null = _encodedVotedFor
			override def snapshotDescriptor: Maybe[RawSnapshotDescriptor] = _snapshotDescriptor
			override def stagedSnapshotSource: Maybe[ManagedSnapshotByteSource] = _stagedSnapshotSource
			override def appendedRecordCount: Int = _encodedRecords.length
			override def appendedRecordAt(index: Int): EncodedWalRecord = _encodedRecords(index)

			def attachStagedSnapshot(desc: RawSnapshotDescriptor, managed: ManagedSnapshotByteSource): Unit = {
				_snapshotDescriptor = Maybe(desc)
				_stagedSnapshotSource = Maybe(managed)
			}

			def attachEncodedVotedFor(bytes: Array[Byte]): Unit = {
				_encodedVotedFor = bytes
			}

			def attachEncodedRecords(records: Array[EncodedWalRecord]): Unit = {
				_encodedRecords = records
			}

			override def onWalDurable(reanchoredSlices: Array[IArray[WalSliceByteSource]] | Null): Unit = {
				walCommitted = true
				if reanchoredSlices eq null then {
					// Fast path: zero embedded ByteSources -> post directly to sequencer without extra allocation or executor hop.
					sequencer.executeSequentially(this)
				} else {
					// Offload post-fsync re-hydration of ByteSource-backed ClientCommands off the shared WAL writer thread.
					BlockingIoExecutor.executeAlways(walEngine.config.blockingIoExecutor, () => {
						rehydrateEmbeddedCommandsAndPost(reanchoredSlices)
					})
				}
			}

			override def onWalFailed(cause: Throwable): Unit = {
				// Never mark a post-submit staged snapshot superseded here: if WAL failed during FileChannel.write/force, the un-fsynced WAL frame may already reside in the OS page cache and survive restart. Closing the handle without markSuperseded preserves the file if WAL recovers it, while WalRecoveryScanner.cleanupOrphanSnapshots deletes it cleanly if the WAL frame did not survive.
				_stagedSnapshotSource.foreach(_.close())
				_stagedSnapshotSource = Maybe.empty
				failureCause = cause
				sequencer.executeSequentially(this)
			}

			private def rehydrateEmbeddedCommandsAndPost(reanchoredSlices: Array[IArray[WalSliceByteSource]]): Unit = {
				val limits = walEngine.config.allocationLimits
				val decoded = new Array[AnyRef | Null](reanchoredSlices.length)
				try {
					var i = 0
					while i < reanchoredSlices.length do {
						val slices = reanchoredSlices(i)
						if slices.nonEmpty then {
							val skel = _encodedRecords(i).commandSkeletonBytes.nn
							decoded(i) = rehydrateCommand[ClientCommand](skel, codecVersion, slices, limits)
						}
						i += 1
					}
					rehydratedCommands = decoded
					sequencer.executeSequentially(this)
				} catch {
					case NonFatal(e) =>
						// Release every newly leased WalSliceByteSource on rehydration failure.
						var i = 0
						while i < reanchoredSlices.length do {
							val slices = reanchoredSlices(i)
							var s = 0
							while s < slices.length do {
								try slices(s).close() catch { case NonFatal(_) => () }
								s += 1
							}
							i += 1
						}
						failureCause = e
						sequencer.executeSequentially(this)
				}
			}

			/** Executes strictly on `sequencer` to install re-anchored commands/snapshots and settle this [[sequencer.Captor]]. */
			override def run(): Unit = {
				val err = failureCause
				if err ne null then {
					// If WAL already committed a snapshot before post-fsync rehydration failed, close our handle without marking it superseded.
					if walCommitted then _stagedSnapshotSource.foreach(_.close())
					this.trapSync(err)
				} else {
					val cmds = rehydratedCommands
					if cmds ne null then {
						var i = 0
						while i < cmds.length do {
							val reanchored = cmds(i)
							if reanchored ne null then {
								workspace.swapReanchoredCommand(firstAppendedIndex + i, reanchored.asInstanceOf[ClientCommand])
							}
							i += 1
						}
					}
					if _stagedSnapshotSource.isDefined && incomingSnapshotSource.isDefined then {
						workspace.swapPersistedSnapshotSource(incomingSnapshotSource.get, _stagedSnapshotSource.get)
					} else if _stagedSnapshotSource.isDefined then {
						_stagedSnapshotSource.get.close()
					}
					if _encodedRecords.nonEmpty then {
						workspace.recordPersistedByteLengths(firstAppendedIndex, _encodedRecords)
					}
					this.captureSync(())
				}
			}
		}
	}
}

private[nio2] object Nio2PersistenceCdm {
	private val EmptyRecordArray: Array[Record] = Array.empty[Record]
	private val EmptyIntArray: Array[Int] = Array.empty[Int]
	private val EmptyEncodedRecordArray: Array[WalBinaryFormat.EncodedWalRecord] = Array.empty[WalBinaryFormat.EncodedWalRecord]

	private def releaseTemporaryLeases(handles: util.HashMap[java.lang.Long, WalSegmentHandle], runDeletionInline: Boolean): Unit = {
		val it = handles.values().iterator()
		while it.hasNext do {
			it.next().releaseLease(runDeletionInline)
		}
	}

	private def readFullyAt(ch: FileChannel, buf: ByteBuffer, fileOffset: Long): Unit = {
		var pos = fileOffset
		while buf.hasRemaining do {
			val n = ch.read(buf, pos)
			if n < 0 then throw new IOException(s"Unexpected EOF reading WAL record at offset $pos")
			pos += n
		}
	}
}
