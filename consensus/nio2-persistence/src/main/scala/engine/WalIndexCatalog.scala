package readren.consensus.persistence.nio2.engine

import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.RecordIndex

import java.nio.file.Path
import java.util
import java.util.concurrent.Executor

/** Writer-thread-confined catalog unifying [[segmentHandles]], [[streamEntries]], and [[pinTracker]] so durable stream metadata, record pointers, segment handles, and pin accounting are always updated atomically under one owner.
 * @param recovery startup recovery state supplying the initial recovered segment handles, stream entries, and pin tracker. */
private[engine] final class WalIndexCatalog(recovery: WalRecoveryResult) {
	import WalBinaryFormat.*

	/** Map from segment ID to [[WalSegmentHandle]] for all live (active and retained sealed) WAL segments (owned exclusively by the WAL writer thread). */
	private val segmentHandles: util.HashMap[java.lang.Long, WalSegmentHandle] = recovery.segmentHandles

	/** Map from [[WalStreamId]] raw `Long` value to its durable [[WalStreamEntry]] index (owned exclusively by the WAL writer thread). */
	private val streamEntries: util.HashMap[java.lang.Long, WalStreamEntry] = recovery.streamEntries

	/** Per-segment live-byte and pinning-stream tracker driving immediate reclamation of unpinned sealed segments and rollover relocation candidate selection (owned exclusively by the WAL writer thread). */
	private val pinTracker: SegmentPinTracker = recovery.pinTracker

	/** Exact immutable set of active (non-purged) [[WalStreamId]]s recovered from disk during startup. */
	val recoveredStreamIds: Set[WalStreamId] = {
		val builder = Set.newBuilder[WalStreamId]
		val it = streamEntries.values().iterator()
		while it.hasNext do {
			val entry = it.next()
			if entry.isActive then builder += entry.streamId
		}
		builder.result()
	}

	/** Looks up the [[WalStreamEntry]] for `streamId`, inserting a fresh entry if none exists yet.
	 * @param streamId the [[WalStreamId]] to look up or initialize.
	 * @return the stream's mutable [[WalStreamEntry]]. */
	def getOrCreateStreamEntry(streamId: WalStreamId): WalStreamEntry = {
		val key = java.lang.Long.valueOf(streamId.toLong)
		var entry = streamEntries.get(key)
		if entry eq null then {
			entry = new WalStreamEntry(streamId)
			streamEntries.put(key, entry)
		}
		entry
	}

	/** Looks up the existing [[WalStreamEntry]] for `streamId`, or returns `null` if the stream has never been registered.
	 * @param streamId the [[WalStreamId]] to look up.
	 * @return the existing [[WalStreamEntry]], or `null`. */
	def getStreamEntryOrNull(streamId: WalStreamId): WalStreamEntry | Null = {
		streamEntries.get(java.lang.Long.valueOf(streamId.toLong))
	}

	/** Returns the [[WalSegmentHandle]] registered for `segmentId`.
	 * @param segmentId the WAL segment identifier.
	 * @return the live [[WalSegmentHandle]]. */
	def getSegmentHandle(segmentId: Long): WalSegmentHandle = {
		segmentHandles.get(java.lang.Long.valueOf(segmentId))
	}

	/** Registers a newly created active WAL segment in [[segmentHandles]] and [[pinTracker]].
	 * @param segmentId monotonic identifier of the new active segment.
	 * @param path filesystem path of the new segment file.
	 * @param blockingIoExecutor executor used for deferred asynchronous segment deletion.
	 * @return the newly registered [[WalSegmentHandle]]. */
	def registerActiveSegment(segmentId: Long, path: Path, blockingIoExecutor: Executor): WalSegmentHandle = {
		val handle = new WalSegmentHandle(segmentId, path, blockingIoExecutor)
		segmentHandles.put(java.lang.Long.valueOf(segmentId), handle)
		pinTracker.registerSegment(handle, isSealed = false, totalWrittenBytes = SegmentHeaderSize.toLong)
		handle
	}

	/** Marks `sealedSegmentId` as sealed in [[pinTracker]] with its final written byte length, immediately reclaiming it if zero streams pin it.
	 * @param sealedSegmentId identifier of the segment just sealed.
	 * @param finalWrittenBytes exact byte offset at the end of the `SEGMENT_SEALED` sentinel. */
	def markSegmentSealed(sealedSegmentId: Long, finalWrittenBytes: Long): Unit = {
		pinTracker.markSealed(sealedSegmentId, finalWrittenBytes)
	}

	/** Evaluates whether the oldest sealed segment qualifies for write-driven rollover relocation under `config`.
	 * @param activeSegmentId identifier of the newly opened active segment.
	 * @param config WAL relocation thresholds.
	 * @return the qualifying [[SegmentPinState]], or [[readren.common.Maybe.empty]] if none qualifies. */
	def selectRelocationCandidate(activeSegmentId: Long, config: WalConfig): readren.common.Maybe[SegmentPinState] = {
		pinTracker.selectRelocationCandidate(
			activeSegmentId,
			config.maxRetainedSealedSegments,
			config.walReclamationThresholdBytes,
			config.relocationLiveByteRatioThreshold
		)
	}

	/** Captures an immutable point-in-time [[StreamLoadSnapshot]] for `streamId` and acquires temporary [[WalSegmentHandle]] leases on every segment referenced by its live records so concurrent relocation cannot unlink them during hydration.
	 * @param streamId the [[WalStreamId]] to snapshot.
	 * @return pair of the immutable [[StreamLoadSnapshot]] and the map of temporarily leased [[WalSegmentHandle]]s. */
	def captureLoadSnapshot(streamId: WalStreamId): (StreamLoadSnapshot, util.HashMap[java.lang.Long, WalSegmentHandle]) = {
		val entry = getOrCreateStreamEntry(streamId)
		val snap = entry.snapshotForLoad()
		val leasedHandles = new util.HashMap[java.lang.Long, WalSegmentHandle]()
		var i = 0
		while i < snap.recordLocations.length do {
			val segId = snap.recordLocations(i).segmentId
			val key = java.lang.Long.valueOf(segId)
			if !leasedHandles.containsKey(key) then {
				val handle = segmentHandles.get(key)
				if handle eq null then {
					throw new WalCorruptionException(s"Missing WAL segment handle $segId while loading stream ${streamId.toLong}")
				}
				handle.acquirePinnedLease()
				leasedHandles.put(key, handle)
			}
			i += 1
		}
		(snap, leasedHandles)
	}

	/** Applies one durably committed `STREAM_DELTA` commit to [[streamEntries]] and [[pinTracker]], marks any superseded snapshot lifecycle, and acquires [[WalSliceByteSource]] leases for embedded [[readren.common.ByteSource]] payloads.
	 * @param commit the staged [[PendingSaveCommit]] whose WAL bytes are now durable.
	 * @return per-record arrays of newly leased [[WalSliceByteSource]] handles, or `null` when no appended record carried embedded [[readren.common.ByteSource]] payloads. */
	def applyCommittedSave(commit: PendingSaveCommit): Array[IArray[WalSliceByteSource]] | Null = {
		val save = commit.submission
		val entry = commit.entry
		val mask = save.mutationMask

		if (mask & MaskTermAndVote) != 0 then {
			val oldSegId = entry.termAndVoteSegmentId
			val oldBytes = entry.termAndVoteLiveBytes
			entry.currentTerm = save.currentTerm
			entry.encodedVotedFor = if save.hasVotedFor then save.encodedVotedFor else null
			entry.votedForCodecVersion = save.codecVersion
			entry.hasMetadata = true
			entry.termAndVoteSegmentId = commit.segmentId
			entry.termAndVoteWalSequence = commit.walSequence
			val newBytes = estimateTermAndVoteBytes(entry)
			entry.termAndVoteLiveBytes = newBytes
			pinTracker.addPin(commit.segmentId, entry.streamId, newBytes)
			if oldSegId > 0L then {
				pinTracker.decrementLiveBytesAndReconcile(oldSegId, entry, oldBytes)
			}
		}

		if (mask & MaskLogReset) != 0 then {
			val oldSegId = entry.snapshotSegmentId
			val oldBytes = entry.snapshotLiveBytes
			val desc = save.snapshotDescriptor.get
			val oldSnap = entry.activeSnapshotLifecycle
			entry.resetRecords(desc.lastIncludedRecordIndex + 1L) { (segId, byteLen) =>
				pinTracker.decrementLiveBytesAndReconcile(segId, entry, byteLen.toLong)
			}
			entry.snapshotDescriptor = save.snapshotDescriptor
			entry.activeSnapshotLifecycle = save.stagedSnapshotSource.map(_.lifecycle)
			entry.hasMetadata = true
			entry.snapshotSegmentId = commit.segmentId
			entry.snapshotWalSequence = commit.walSequence
			val newBytes = estimateSnapshotBytes(entry)
			entry.snapshotLiveBytes = newBytes
			pinTracker.addPin(commit.segmentId, entry.streamId, newBytes)
			if oldSegId > 0L then {
				pinTracker.decrementLiveBytesAndReconcile(oldSegId, entry, oldBytes)
			}
			// Mark the superseded durable snapshot strictly AFTER the replacement WAL frame is durably fsynced.
			oldSnap.foreach(_.markSuperseded())
		}

		if (mask & MaskTruncatePrefix) != 0 then {
			val oldSegId = entry.snapshotSegmentId
			val oldBytes = entry.snapshotLiveBytes
			val desc = save.snapshotDescriptor.get
			val oldSnap = entry.activeSnapshotLifecycle
			entry.truncatePrefix(desc.lastIncludedRecordIndex + 1L) { (segId, byteLen) =>
				pinTracker.decrementLiveBytesAndReconcile(segId, entry, byteLen.toLong)
			}
			entry.snapshotDescriptor = save.snapshotDescriptor
			entry.activeSnapshotLifecycle = save.stagedSnapshotSource.map(_.lifecycle)
			entry.hasMetadata = true
			entry.snapshotSegmentId = commit.segmentId
			entry.snapshotWalSequence = commit.walSequence
			val newBytes = estimateSnapshotBytes(entry)
			entry.snapshotLiveBytes = newBytes
			pinTracker.addPin(commit.segmentId, entry.streamId, newBytes)
			if oldSegId > 0L then {
				pinTracker.decrementLiveBytesAndReconcile(oldSegId, entry, oldBytes)
			}
			oldSnap.foreach(_.markSuperseded())
		}

		if (mask & MaskTruncateSuffix) != 0 then {
			entry.truncateSuffix(save.truncateSuffixFrom) { (segId, byteLen) =>
				pinTracker.decrementLiveBytesAndReconcile(segId, entry, byteLen.toLong)
			}
		}

		var reanchoredSlices: Array[IArray[WalSliceByteSource]] | Null = null
		if (mask & MaskAppendRecords) != 0 && (commit.recordFileOffsets ne null) then {
			assert(
				save.firstAppendedIndex == entry.durableFirstEmptyRecordIndex,
				s"WAL stream ${entry.streamId.toLong} non-contiguous append: firstAppendedIndex=${save.firstAppendedIndex}, expected=${entry.durableFirstEmptyRecordIndex}"
			)
			val offs = commit.recordFileOffsets.nn
			val lens = commit.recordByteLengths.nn
			val sliceOffs = commit.embeddedSliceOffsets
			val sliceLens = commit.embeddedSliceLengths
			if sliceOffs ne null then {
				reanchoredSlices = new Array[IArray[WalSliceByteSource]](offs.length)
			}
			var r = 0
			while r < offs.length do {
				entry.appendRecordLocation(commit.segmentId, offs(r), lens(r), commit.walSequence, save.codecVersion)
				pinTracker.addPin(commit.segmentId, entry.streamId, lens(r).toLong)
				if sliceOffs ne null then {
					val perRecOffs = sliceOffs.nn(r)
					if perRecOffs eq null then {
						reanchoredSlices.nn(r) = IArray.empty[WalSliceByteSource]
					} else {
						val perRecLens = sliceLens.nn(r)
						val slices = new Array[WalSliceByteSource](perRecOffs.length)
						var s = 0
						while s < perRecOffs.length do {
							slices(s) = WalSliceByteSource.acquirePinned(commit.segmentHandle, perRecOffs(s), perRecLens(s))
							s += 1
						}
						reanchoredSlices.nn(r) = IArray.unsafeFromArray(slices)
					}
				}
				r += 1
			}
		}
		reanchoredSlices
	}

	/** Applies one durably committed `STREAM_PURGED` tombstone, releasing every segment pin held by the stream and marking its last durable snapshot superseded.
	 * @param commit the staged [[PendingPurgeCommit]] whose tombstone frame is now durable. */
	def applyCommittedPurge(commit: PendingPurgeCommit): Unit = {
		val entry = commit.entry
		val oldTvSegId = entry.termAndVoteSegmentId
		val oldTvBytes = entry.termAndVoteLiveBytes
		val oldSnapSegId = entry.snapshotSegmentId
		val oldSnapBytes = entry.snapshotLiveBytes
		val touchedSegments = new util.HashSet[java.lang.Long]()
		if oldTvSegId > 0L then touchedSegments.add(java.lang.Long.valueOf(oldTvSegId))
		if oldSnapSegId > 0L then touchedSegments.add(java.lang.Long.valueOf(oldSnapSegId))

		val oldSnap = entry.clearOnPurge(commit.walSequence) { (segId, byteLen) =>
			touchedSegments.add(java.lang.Long.valueOf(segId))
			val st = pinTracker.get(segId)
			if st ne null then st.liveBytes = math.max(0L, st.liveBytes - byteLen.toLong)
		}
		if oldTvSegId > 0L then {
			val st = pinTracker.get(oldTvSegId)
			if st ne null then st.liveBytes = math.max(0L, st.liveBytes - oldTvBytes)
		}
		if oldSnapSegId > 0L then {
			val st = pinTracker.get(oldSnapSegId)
			if st ne null then st.liveBytes = math.max(0L, st.liveBytes - oldSnapBytes)
		}
		val it = touchedSegments.iterator()
		while it.hasNext do {
			pinTracker.decrementLiveBytesAndReconcile(it.next().longValue(), entry, 0L)
		}
		oldSnap.foreach(_.markSuperseded())
	}

	/** Migrates metadata pins for one durably committed `RELOCATED_ANCHOR` commit from `oldSegmentId` to `newSegmentId`.
	 * @param commit the staged [[PendingRelocatedAnchorCommit]] whose frame is now durable.
	 * @return `true` if at least one metadata pin migrated to `newSegmentId`. */
	def applyRelocatedAnchor(commit: PendingRelocatedAnchorCommit): Boolean = {
		val entry = commit.entry
		var relocatedAny = false
		if entry.hasMetadata && entry.termAndVoteSegmentId == commit.oldSegmentId then {
			val oldBytes = entry.termAndVoteLiveBytes
			entry.termAndVoteSegmentId = commit.newSegmentId
			entry.termAndVoteWalSequence = math.max(entry.termAndVoteWalSequence, commit.anchorWalSequence)
			entry.termAndVoteLiveBytes = commit.termAndVoteBytes
			pinTracker.addPin(commit.newSegmentId, entry.streamId, commit.termAndVoteBytes)
			pinTracker.decrementLiveBytesAndReconcile(commit.oldSegmentId, entry, oldBytes)
			relocatedAny = true
		}
		if entry.hasMetadata && entry.snapshotSegmentId == commit.oldSegmentId then {
			val oldBytes = entry.snapshotLiveBytes
			entry.snapshotSegmentId = commit.newSegmentId
			entry.snapshotWalSequence = math.max(entry.snapshotWalSequence, commit.anchorWalSequence)
			entry.snapshotLiveBytes = commit.snapshotBytes
			pinTracker.addPin(commit.newSegmentId, entry.streamId, commit.snapshotBytes)
			pinTracker.decrementLiveBytesAndReconcile(commit.oldSegmentId, entry, oldBytes)
			relocatedAny = true
		}
		relocatedAny
	}

	/** Migrates the disk pointer and segment pin for one durably committed `RELOCATED_RECORD` commit after re-verifying exact `(oldSegmentId, oldFileOffset, originWalSequence)` identity.
	 * @param commit the staged [[PendingRelocatedRecordCommit]] whose frame is now durable.
	 * @return `true` if the record was still live at its original location and migrated to `newSegmentId`. */
	def applyRelocatedRecord(commit: PendingRelocatedRecordCommit): Boolean = {
		val entry = commit.entry
		if entry.matchesLiveRecordLocation(commit.recordIndex, commit.oldSegmentId, commit.oldFileOffset, commit.originWalSequence) then {
			entry.relocateRecordLocation(commit.recordIndex, commit.newSegmentId, commit.newFileOffset)
			pinTracker.addPin(commit.newSegmentId, entry.streamId, commit.byteLength.toLong)
			pinTracker.decrementLiveBytesAndReconcile(commit.oldSegmentId, entry, commit.byteLength.toLong)
			true
		} else {
			false
		}
	}

	/** Estimates the live WAL byte weight of `entry`'s `(currentTerm, votedFor)` metadata for [[SegmentPinTracker]] accounting.
	 * @param entry the [[WalStreamEntry]] to inspect.
	 * @return estimated byte weight (`0L` if [[WalStreamEntry.hasMetadata]] is `false`). */
	def estimateTermAndVoteBytes(entry: WalStreamEntry): Long = {
		if !entry.hasMetadata then 0L
		else 32L + (if entry.encodedVotedFor eq null then 0L else entry.encodedVotedFor.nn.length.toLong)
	}

	/** Estimates the live WAL byte weight of `entry`'s active [[RawSnapshotDescriptor]] for [[SegmentPinTracker]] accounting.
	 * @param entry the [[WalStreamEntry]] to inspect.
	 * @return estimated byte weight (`0L` if [[WalStreamEntry.snapshotDescriptor]] is empty). */
	def estimateSnapshotBytes(entry: WalStreamEntry): Long = {
		entry.snapshotDescriptor.fold(0L)(d => 32L + encodedSnapshotDescriptorSize(d).toLong)
	}
}
