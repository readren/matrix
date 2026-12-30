package readren.consensus.persistence.nio2.engine

import readren.common.Maybe
import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.*
import readren.serialization.ProtocolVersion

import java.util
import scala.collection.mutable.ArrayBuffer

/** Location metadata of one live uncompacted record inside a WAL segment file, used by [[WalStreamEntry]], [[WalEngine]], and [[RolloverRelocator]]. */
private[nio2] final case class WalRecordLocation(
	recordIndex: RecordIndex,
	segmentId: Long,
	fileOffset: Long,
	byteLength: Int,
	walSequence: Long,
	codecVersion: ProtocolVersion
)

/** Narrow read-only view of a stream's live WAL segment bounds published lock-free from the WAL writer thread to `sequencer` for compaction policy evaluation. */
private[nio2] trait StreamCompactionMetrics {
	/** Returns the exact minimum segment identifier holding any live uncompacted record for this stream, or `0L` if the stream has no live uncompacted records. */
	def oldestRecordSegmentId: Long
}

/** Per-stream durable index state owned exclusively by the single WAL writer thread (and initialized during single-threaded startup recovery in [[WalRecoveryScanner]]).\
 * Tracks durable metadata, active snapshot descriptor/source, and live uncompacted record disk locations in zero-boxing primitive parallel circular arrays.
 * @param streamId the [[WalStreamId]] owned by this entry. */
private[engine] final class WalStreamEntry(val streamId: WalStreamId) extends StreamCompactionMetrics {

	/** Monotonic per-stream WAL sequence number incremented on every `STREAM_DELTA` and `STREAM_PURGED` commit. */
	var latestWalSequence: Long = 0L

	/** Highest `walSequence` of a `STREAM_PURGED` tombstone committed for this stream (`0L` if never purged). */
	var lastPurgedWalSequence: Long = 0L

	/** Segment identifier currently holding this stream's latest durable `(currentTerm, votedFor)` frame (`0L` if none). */
	var termAndVoteSegmentId: Long = 0L

	/** `walSequence` of the durable `(currentTerm, votedFor)` state currently residing on [[termAndVoteSegmentId]]. */
	var termAndVoteWalSequence: Long = 0L

	/** Live byte weight accounted on [[termAndVoteSegmentId]] for `(currentTerm, votedFor)`. */
	var termAndVoteLiveBytes: Long = 0L

	/** Segment identifier currently holding this stream's latest durable `snapshotDescriptor` (`0L` if no snapshot). */
	var snapshotSegmentId: Long = 0L

	/** `walSequence` of the durable `snapshotDescriptor` currently residing on [[snapshotSegmentId]]. */
	var snapshotWalSequence: Long = 0L

	/** Live byte weight accounted on [[snapshotSegmentId]] for `snapshotDescriptor`. */
	var snapshotLiveBytes: Long = 0L

	/** True once any term, vote, or snapshot has been durably persisted for this stream since creation or last purge. */
	var hasMetadata: Boolean = false

	/** Latest durable `currentTerm` (default [[PRE_INIT]]). */
	var currentTerm: Term = PRE_INIT

	/** Raw serialized bytes of `votedFor` (or `null` if `Maybe.empty`). */
	var encodedVotedFor: Array[Byte] | Null = null

	/** Governing [[ProtocolVersion]] of [[encodedVotedFor]]. */
	var votedForCodecVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT

	/** Latest durable snapshot descriptor, if any. */
	var snapshotDescriptor: Maybe[RawSnapshotDescriptor] = Maybe.empty

	/** Latest durable [[SnapshotFileLifecycle]] for [[snapshotDescriptor]], if any. */
	var activeSnapshotLifecycle: Maybe[SnapshotFileLifecycle] = Maybe.empty

	/** Durable `logBufferOffset` (`1L` initially or `snapshot.lastIncludedRecordIndex + 1`). */
	var durableLogBufferOffset: RecordIndex = 1L

	/** Durable `firstEmptyRecordIndex` (`durableLogBufferOffset + ringSize`). */
	var durableFirstEmptyRecordIndex: RecordIndex = 1L

	// Primitive parallel circular ring arrays indexed by `(ringHead + relIdx) & ringMask`.
	private var capacity: Int = 16
	private var ringMask: Int = 15
	private var ringHead: Int = 0
	private var ringSize: Int = 0
	private var recordSegmentIds: Array[Long] = new Array[Long](capacity)
	private var recordFileOffsets: Array[Long] = new Array[Long](capacity)
	private var recordByteLengths: Array[Int] = new Array[Int](capacity)
	private var recordWalSequences: Array[Long] = new Array[Long](capacity)
	private var recordCodecVersions: Array[Short] = new Array[Short](capacity)

	/** Published exact minimum segment identifier across all live uncompacted records in the ring (`0L` when empty), written exclusively by the WAL writer thread and read lock-free from `sequencer`. */
	@volatile private var _oldestRecordSegmentId: Long = 0L

	override def oldestRecordSegmentId: Long = _oldestRecordSegmentId

	/** Returns `true` if this stream has any live durable state (metadata, snapshot, or uncompacted records). */
	inline def isActive: Boolean = hasMetadata || ringSize > 0

	/** Returns the number of live uncompacted records tracked in this stream's ring. */
	inline def liveRecordCount: Int = ringSize

	/** Allocates the next monotonic `walSequence` for this stream. */
	def nextWalSequence(): Long = {
		latestWalSequence += 1L
		latestWalSequence
	}

	/** Grows all parallel circular ring arrays by 2x when full, preserving chronological order from `ringHead`. */
	private def ensureCapacityForOneMore(): Unit = {
		if ringSize == capacity then {
			val newCap = capacity << 1
			val newMask = newCap - 1
			val newSegs = new Array[Long](newCap)
			val newOffsets = new Array[Long](newCap)
			val newLens = new Array[Int](newCap)
			val newSeqs = new Array[Long](newCap)
			val newVers = new Array[Short](newCap)
			var i = 0
			while i < ringSize do {
				val oldSlot = (ringHead + i) & ringMask
				newSegs(i) = recordSegmentIds(oldSlot)
				newOffsets(i) = recordFileOffsets(oldSlot)
				newLens(i) = recordByteLengths(oldSlot)
				newSeqs(i) = recordWalSequences(oldSlot)
				newVers(i) = recordCodecVersions(oldSlot)
				i += 1
			}
			capacity = newCap
			ringMask = newMask
			ringHead = 0
			recordSegmentIds = newSegs
			recordFileOffsets = newOffsets
			recordByteLengths = newLens
			recordWalSequences = newSeqs
			recordCodecVersions = newVers
		}
	}

	/** Appends one durable record's on-disk location at `durableFirstEmptyRecordIndex`. */
	def appendRecordLocation(segmentId: Long, fileOffset: Long, byteLength: Int, walSequence: Long, codecVersion: ProtocolVersion): Unit = {
		ensureCapacityForOneMore()
		val slot = (ringHead + ringSize) & ringMask
		recordSegmentIds(slot) = segmentId
		recordFileOffsets(slot) = fileOffset
		recordByteLengths(slot) = byteLength
		recordWalSequences(slot) = walSequence
		recordCodecVersions(slot) = codecVersion.identifier.toShort
		ringSize += 1
		durableFirstEmptyRecordIndex += 1L
		// Update _oldestRecordSegmentId only when transitioning from empty or when recovery inserts an out-of-order relocated record, avoiding a @volatile store on steady-state appends.
		if _oldestRecordSegmentId == 0L || segmentId < _oldestRecordSegmentId then {
			_oldestRecordSegmentId = segmentId
		}
	}

	/** Truncates all record locations at indices `>= fromIndex`, updating ring bounds BEFORE invoking `onRemoved(segmentId, byteLength)` so pin reconciliation observes the post-truncation state. */
	def truncateSuffix(fromIndex: RecordIndex)(onRemoved: (Long, Int) => Unit): Unit = {
		if fromIndex < durableFirstEmptyRecordIndex then {
			val oldSize = ringSize
			val targetSize = math.max(0L, fromIndex - durableLogBufferOffset).toInt
			ringSize = targetSize
			durableFirstEmptyRecordIndex = durableLogBufferOffset + targetSize
			val currentOldest = _oldestRecordSegmentId
			var removedOldest = false
			var i = targetSize
			while i < oldSize do {
				val slot = (ringHead + i) & ringMask
				val segId = recordSegmentIds(slot)
				if segId == currentOldest then removedOldest = true
				onRemoved(segId, recordByteLengths(slot))
				i += 1
			}
			if ringSize == 0 then {
				if currentOldest != 0L then _oldestRecordSegmentId = 0L
			} else if removedOldest then {
				recomputeOldestRecordSegmentId()
			}
		}
	}

	/** Truncates all record locations at indices `< newOffset`, advancing ring bounds BEFORE invoking `onRemoved(segmentId, byteLength)` so pin reconciliation observes the post-truncation state. */
	def truncatePrefix(newOffset: RecordIndex)(onRemoved: (Long, Int) => Unit): Unit = {
		val dropLong = newOffset - durableLogBufferOffset
		if dropLong > 0L then {
			val oldHead = ringHead
			val dropCount = math.min(dropLong, ringSize.toLong).toInt
			ringHead = (oldHead + dropCount) & ringMask
			ringSize -= dropCount
			durableLogBufferOffset = newOffset
			if durableFirstEmptyRecordIndex < newOffset then durableFirstEmptyRecordIndex = newOffset
			val currentOldest = _oldestRecordSegmentId
			var removedOldest = false
			var i = 0
			while i < dropCount do {
				val slot = (oldHead + i) & ringMask
				val segId = recordSegmentIds(slot)
				if segId == currentOldest then removedOldest = true
				onRemoved(segId, recordByteLengths(slot))
				i += 1
			}
			if ringSize == 0 then {
				if currentOldest != 0L then _oldestRecordSegmentId = 0L
			} else if removedOldest then {
				recomputeOldestRecordSegmentId()
			}
		}
	}

	/** Clears all record locations and resets `[durableLogBufferOffset, durableFirstEmptyRecordIndex)` to `newOffset`, clearing ring bounds BEFORE invoking `onRemoved` so pin reconciliation observes the post-reset state. */
	def resetRecords(newOffset: RecordIndex)(onRemoved: (Long, Int) => Unit): Unit = {
		val oldHead = ringHead
		val oldSize = ringSize
		ringHead = 0
		ringSize = 0
		durableLogBufferOffset = newOffset
		durableFirstEmptyRecordIndex = newOffset
		if _oldestRecordSegmentId != 0L then _oldestRecordSegmentId = 0L
		var i = 0
		while i < oldSize do {
			val slot = (oldHead + i) & ringMask
			onRemoved(recordSegmentIds(slot), recordByteLengths(slot))
			i += 1
		}
	}

	/** Clears all live metadata, snapshot references, and record locations upon committing a `STREAM_PURGED` tombstone. */
	def clearOnPurge(purgeWalSequence: Long)(onRemovedRecord: (Long, Int) => Unit): Maybe[SnapshotFileLifecycle] = {
		val oldSnap = activeSnapshotLifecycle
		resetRecords(1L)(onRemovedRecord)
		lastPurgedWalSequence = purgeWalSequence
		termAndVoteSegmentId = 0L
		termAndVoteWalSequence = purgeWalSequence
		termAndVoteLiveBytes = 0L
		snapshotSegmentId = 0L
		snapshotWalSequence = purgeWalSequence
		snapshotLiveBytes = 0L
		hasMetadata = false
		currentTerm = PRE_INIT
		encodedVotedFor = null
		snapshotDescriptor = Maybe.empty
		activeSnapshotLifecycle = Maybe.empty
		oldSnap
	}

	/** Returns `true` if `recordIndex` is currently live in the ring AND still resides at `(expectedSegmentId, expectedFileOffset, expectedWalSequence)`. */
	def matchesLiveRecordLocation(recordIndex: RecordIndex, expectedSegmentId: Long, expectedFileOffset: Long, expectedWalSequence: Long): Boolean = {
		if recordIndex < durableLogBufferOffset || recordIndex >= durableFirstEmptyRecordIndex then false
		else {
			val slot = (ringHead + (recordIndex - durableLogBufferOffset).toInt) & ringMask
			recordSegmentIds(slot) == expectedSegmentId &&
				recordFileOffsets(slot) == expectedFileOffset &&
				recordWalSequences(slot) == expectedWalSequence
		}
	}

	/** Updates the disk location of a live record relocated from `oldSegmentId` to `newSegmentId`. */
	def relocateRecordLocation(recordIndex: RecordIndex, newSegmentId: Long, newFileOffset: Long): Unit = {
		val slot = (ringHead + (recordIndex - durableLogBufferOffset).toInt) & ringMask
		val oldSegmentId = recordSegmentIds(slot)
		recordSegmentIds(slot) = newSegmentId
		recordFileOffsets(slot) = newFileOffset
		// Recompute immediately when relocating a record off the current minimum segment so compaction checks never observe a stale segment age.
		if oldSegmentId == _oldestRecordSegmentId && newSegmentId != oldSegmentId then {
			recomputeOldestRecordSegmentId()
		}
	}

	/** Scans live records to compute the exact minimum segment identifier, issuing a `@volatile` store strictly when the minimum changes. */
	private def recomputeOldestRecordSegmentId(): Unit = {
		var minSeg = 0L
		var i = 0
		while i < ringSize do {
			val segId = recordSegmentIds((ringHead + i) & ringMask)
			if minSeg == 0L || segId < minSeg then minSeg = segId
			i += 1
		}
		if minSeg != _oldestRecordSegmentId then {
			_oldestRecordSegmentId = minSeg
		}
	}

	/** Returns `true` if this stream has at least one live metadata anchor (term/vote or snapshot) or uncompacted record residing on `segmentId`. */
	def hasLiveReferenceOnSegment(segmentId: Long): Boolean = {
		if termAndVoteSegmentId == segmentId || snapshotSegmentId == segmentId then true
		else {
			var found = false
			var i = 0
			while i < ringSize && !found do {
				val slot = (ringHead + i) & ringMask
				if recordSegmentIds(slot) == segmentId then found = true
				i += 1
			}
			found
		}
	}

	/** Appends all live [[WalRecordLocation]]s belonging to this stream that reside on `segmentId` into `out`. */
	def collectRecordsOnSegment(segmentId: Long, out: ArrayBuffer[WalRecordLocation]): Unit = {
		var i = 0
		while i < ringSize do {
			val slot = (ringHead + i) & ringMask
			if recordSegmentIds(slot) == segmentId then {
				out.addOne(
					WalRecordLocation(
						recordIndex = durableLogBufferOffset + i,
						segmentId = segmentId,
						fileOffset = recordFileOffsets(slot),
						byteLength = recordByteLengths(slot),
						walSequence = recordWalSequences(slot),
						codecVersion = ProtocolVersion(recordCodecVersions(slot).toInt & 0xffff)
					)
				)
			}
			i += 1
		}
	}

	/** Snapshots an immutable copy of all durable state needed by `Storage.load` on `BlockingIoExecutor` (strictly thread-safe once published). */
	def snapshotForLoad(): StreamLoadSnapshot = {
		val locs = new Array[WalRecordLocation](ringSize)
		var i = 0
		while i < ringSize do {
			val slot = (ringHead + i) & ringMask
			locs(i) = WalRecordLocation(
				recordIndex = durableLogBufferOffset + i,
				segmentId = recordSegmentIds(slot),
				fileOffset = recordFileOffsets(slot),
				byteLength = recordByteLengths(slot),
				walSequence = recordWalSequences(slot),
				codecVersion = ProtocolVersion(recordCodecVersions(slot).toInt & 0xffff)
			)
			i += 1
		}
		StreamLoadSnapshot(
			streamId = streamId,
			hasMetadata = hasMetadata,
			currentTerm = currentTerm,
			encodedVotedFor = if encodedVotedFor eq null then null else encodedVotedFor.nn.clone(),
			votedForCodecVersion = votedForCodecVersion,
			snapshotDescriptor = snapshotDescriptor,
			activeSnapshotLifecycle = activeSnapshotLifecycle,
			logBufferOffset = durableLogBufferOffset,
			recordLocations = IArray.unsafeFromArray(locs),
			compactionMetrics = this
		)
	}
}

/** Immutable point-in-time snapshot of a [[WalStreamEntry]] handed off from the WAL writer thread to `BlockingIoExecutor` during lazy `Storage.load` hydration. */
private[nio2] final case class StreamLoadSnapshot(
	streamId: WalStreamId,
	hasMetadata: Boolean,
	currentTerm: Term,
	encodedVotedFor: Array[Byte] | Null,
	votedForCodecVersion: ProtocolVersion,
	snapshotDescriptor: Maybe[RawSnapshotDescriptor],
	activeSnapshotLifecycle: Maybe[SnapshotFileLifecycle],
	logBufferOffset: RecordIndex,
	recordLocations: IArray[WalRecordLocation],
	compactionMetrics: StreamCompactionMetrics
)

/** Per-segment pin accounting entry owned exclusively by the WAL writer thread inside [[SegmentPinTracker]]. */
private[engine] final class SegmentPinState(
	val handle: WalSegmentHandle,
	var isSealed: Boolean,
	var totalWrittenBytes: Long
) {
	/** Estimated live bytes (records + metadata anchors) currently referencing this segment. */
	var liveBytes: Long = 0L

	/** Set of streams currently pinning this segment via metadata or live uncompacted records. */
	val pinningStreams: util.HashSet[java.lang.Long] = new util.HashSet[java.lang.Long]()
}

/** Tracks per-segment live byte estimates and pinning streams on the single WAL writer thread, triggering immediate asynchronous deletion of unpinned sealed segments and selecting relocation candidates on rollover. */
private[engine] final class SegmentPinTracker {
	private val segments: util.TreeMap[java.lang.Long, SegmentPinState] = new util.TreeMap[java.lang.Long, SegmentPinState]()

	/** Registers a newly opened or recovered segment handle. */
	def registerSegment(handle: WalSegmentHandle, isSealed: Boolean, totalWrittenBytes: Long): SegmentPinState = {
		val st = new SegmentPinState(handle, isSealed, totalWrittenBytes)
		segments.put(java.lang.Long.valueOf(handle.segmentId), st)
		st
	}

	/** Returns the [[SegmentPinState]] for `segmentId`, or `null` if unknown/already reclaimed. */
	def get(segmentId: Long): SegmentPinState | Null = segments.get(java.lang.Long.valueOf(segmentId))

	/** Records that `streamId` pins `segmentId` with `addedLiveBytes`. */
	def addPin(segmentId: Long, streamId: WalStreamId, addedLiveBytes: Long): Unit = {
		if segmentId > 0L then {
			val st = segments.get(java.lang.Long.valueOf(segmentId))
			if st ne null then {
				st.liveBytes += math.max(0L, addedLiveBytes)
				st.pinningStreams.add(java.lang.Long.valueOf(streamId.toLong))
			}
		}
	}

	/** Subtracts `removedLiveBytes` from `segmentId`, removing `streamId` from `pinningStreams` if `entry.hasLiveReferenceOnSegment(segmentId)` is now `false` and deleting `segmentId` asynchronously if it is sealed and unpinned. */
	def decrementLiveBytesAndReconcile(segmentId: Long, entry: WalStreamEntry, removedLiveBytes: Long): Unit = {
		if segmentId > 0L then {
			val st = segments.get(java.lang.Long.valueOf(segmentId))
			if st ne null then {
				st.liveBytes = math.max(0L, st.liveBytes - math.max(0L, removedLiveBytes))
				if !entry.hasLiveReferenceOnSegment(segmentId) then {
					st.pinningStreams.remove(java.lang.Long.valueOf(entry.streamId.toLong))
					maybeReclaimIfSealedAndUnpinned(st)
				}
			}
		}
	}

	/** Marks `segmentId` as sealed with final written byte count `totalBytes` and immediately reclaims it if unpinned. */
	def markSealed(segmentId: Long, totalBytes: Long): Unit = {
		val st = segments.get(java.lang.Long.valueOf(segmentId))
		if st ne null then {
			st.isSealed = true
			st.totalWrittenBytes = totalBytes
			maybeReclaimIfSealedAndUnpinned(st)
		}
	}

	/** Checks all sealed segments and reclaims any with zero pinning streams (used right after startup recovery). */
	def reclaimAllUnpinnedSealedSegments(): Int = {
		val toReclaim = new ArrayBuffer[SegmentPinState]()
		val it = segments.values().iterator()
		while it.hasNext do {
			val st = it.next()
			if st.isSealed && st.pinningStreams.isEmpty then toReclaim.addOne(st)
		}
		var i = 0
		while i < toReclaim.length do {
			val st = toReclaim(i)
			segments.remove(java.lang.Long.valueOf(st.handle.segmentId))
			st.handle.requestDeleteWhenUnleased()
			i += 1
		}
		toReclaim.length
	}

	/** Evaluates whether the oldest sealed segment qualifies for write-driven raw-frame relocation on segment rollover.\
	 * Triggers either when retained sealed segments exceed count/byte budgets (`sealedCount > maxRetainedSealedSegments || sealedTotalBytes > walReclamationThresholdBytes`) OR when the oldest sealed segment has aged past `maxRetainedSealedSegments` rollovers and is sparse (`liveRatio <= relocationLiveByteRatioThreshold`) even if intermediate hot-stream segments were compacted and reclaimed immediately. */
	def selectRelocationCandidate(
		activeSegmentId: Long,
		maxRetainedSealedSegments: Int,
		walReclamationThresholdBytes: Long,
		relocationLiveByteRatioThreshold: Double
	): Maybe[SegmentPinState] = {
		var sealedCount = 0
		var sealedTotalBytes = 0L
		var oldestSealed: SegmentPinState | Null = null
		val it = segments.values().iterator()
		while it.hasNext do {
			val st = it.next()
			if st.isSealed then {
				if oldestSealed eq null then oldestSealed = st
				sealedCount += 1
				sealedTotalBytes += st.totalWrittenBytes
			}
		}
		if oldestSealed ne null then {
			val candidate = oldestSealed.nn
			val denom = math.max(1L, candidate.totalWrittenBytes).toDouble
			val ratio = candidate.liveBytes.toDouble / denom
			val segmentAge = activeSegmentId - candidate.handle.segmentId
			val overBudget = sealedCount > maxRetainedSealedSegments || sealedTotalBytes > walReclamationThresholdBytes
			val staleSparse = segmentAge > maxRetainedSealedSegments.toLong && ratio <= relocationLiveByteRatioThreshold
			if (overBudget && (ratio <= relocationLiveByteRatioThreshold || sealedCount > maxRetainedSealedSegments)) || staleSparse then {
				Maybe(candidate)
			} else {
				Maybe.empty
			}
		} else {
			Maybe.empty
		}
	}

	/** Number of currently tracked sealed segments (for diagnostics and testing). */
	def sealedSegmentCount: Int = {
		var c = 0
		val it = segments.values().iterator()
		while it.hasNext do {
			if it.next().isSealed then c += 1
		}
		c
	}

	/** Total number of tracked segments (active + sealed). */
	def totalSegmentCount: Int = segments.size()

	private def maybeReclaimIfSealedAndUnpinned(st: SegmentPinState): Unit = {
		if st.isSealed && st.pinningStreams.isEmpty then {
			segments.remove(java.lang.Long.valueOf(st.handle.segmentId))
			st.handle.requestDeleteWhenUnleased()
		}
	}
}
