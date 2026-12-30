package readren.consensus.persistence.nio2.engine

import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.RecordIndex

import scala.collection.mutable.ArrayBuffer
import scala.util.Success
import scala.util.control.NonFatal

/** Stages one `STREAM_DELTA` write within a group-commit batch so [[GroupCommitStaging.commitStaged]] updates [[WalIndexCatalog]] and callbacks strictly after [[java.nio.channels.FileChannel.force]] returns cleanly.
 * @param submission the originating [[WalSaveSubmission]].
 * @param entry the target stream's [[WalStreamEntry]].
 * @param walSequence monotonic per-stream WAL sequence assigned to this `STREAM_DELTA` frame.
 * @param segmentId identifier of the WAL segment into which this frame was written.
 * @param segmentHandle [[WalSegmentHandle]] for `segmentId`, used to acquire [[WalSliceByteSource]] leases for embedded [[readren.common.ByteSource]] payloads.
 * @param recordFileOffsets on-disk file offsets for each appended record, or `null` when no records were appended.
 * @param recordByteLengths exact on-disk byte lengths for each appended record, or `null` when no records were appended.
 * @param embeddedSliceOffsets per-record arrays of on-disk byte offsets for embedded [[readren.common.ByteSource]] payloads, or `null` when no record carried embedded [[readren.common.ByteSource]]s.
 * @param embeddedSliceLengths per-record arrays of byte lengths for embedded [[readren.common.ByteSource]] payloads, or `null` when no record carried embedded [[readren.common.ByteSource]]s. */
private[engine] final class PendingSaveCommit(
	val submission: WalSaveSubmission,
	val entry: WalStreamEntry,
	val walSequence: Long,
	val segmentId: Long,
	val segmentHandle: WalSegmentHandle,
	val recordFileOffsets: Array[Long] | Null,
	val recordByteLengths: Array[Int] | Null,
	val embeddedSliceOffsets: Array[Array[Long]] | Null,
	val embeddedSliceLengths: Array[Array[Long]] | Null
)

/** Stages one `STREAM_PURGED` tombstone write within a group-commit batch until [[java.nio.channels.FileChannel.force]] completes.
 * @param submission the originating [[WalPurgeSubmission]].
 * @param entry the target stream's [[WalStreamEntry]] to clear upon commit.
 * @param walSequence monotonic per-stream WAL sequence assigned to the `STREAM_PURGED` tombstone frame. */
private[engine] final class PendingPurgeCommit(
	val submission: WalPurgeSubmission,
	val entry: WalStreamEntry,
	val walSequence: Long
)

/** Stages one `RELOCATED_ANCHOR` write within a group-commit batch until [[java.nio.channels.FileChannel.force]] completes.
 * @param entry the stream's [[WalStreamEntry]] whose metadata pins are migrating.
 * @param oldSegmentId sealed source segment identifier from which the anchor was relocated.
 * @param newSegmentId destination active segment identifier holding the newly written `RELOCATED_ANCHOR` frame.
 * @param anchorWalSequence watermark WAL sequence recorded in the `RELOCATED_ANCHOR` frame header.
 * @param termAndVoteBytes estimated live byte weight of the stream's `(currentTerm, votedFor)` metadata on `newSegmentId`.
 * @param snapshotBytes estimated live byte weight of the stream's snapshot descriptor on `newSegmentId`. */
private[engine] final class PendingRelocatedAnchorCommit(
	val entry: WalStreamEntry,
	val oldSegmentId: Long,
	val newSegmentId: Long,
	val anchorWalSequence: Long,
	val termAndVoteBytes: Long,
	val snapshotBytes: Long
)

/** Stages one `RELOCATED_RECORD` write within a group-commit batch until [[java.nio.channels.FileChannel.force]] completes.
 * @param entry the stream's [[WalStreamEntry]] owning the relocated record.
 * @param recordIndex log [[RecordIndex]] of the relocated record.
 * @param oldSegmentId sealed source segment identifier from which the record was copied.
 * @param oldFileOffset original byte offset inside `oldSegmentId`, re-verified during commit application.
 * @param originWalSequence original `walSequence` fencing this record against concurrent truncations or replacements.
 * @param newSegmentId destination active segment identifier holding the newly written `RELOCATED_RECORD` frame.
 * @param newFileOffset exact on-disk byte offset of the raw record payload inside `newSegmentId`.
 * @param byteLength exact byte length of the raw record payload. */
private[engine] final class PendingRelocatedRecordCommit(
	val entry: WalStreamEntry,
	val recordIndex: RecordIndex,
	val oldSegmentId: Long,
	val oldFileOffset: Long,
	val originWalSequence: Long,
	val newSegmentId: Long,
	val newFileOffset: Long,
	val byteLength: Int
)

/** Writer-thread-confined reusable staging buffers accumulating in-flight commits awaiting the active segment's [[java.nio.channels.FileChannel.force]] barrier, guaranteeing exact-once post-`force` notification or fault cleanup with zero steady-state collection allocations. */
private[engine] final class GroupCommitStaging {
	private val pendingSaves: ArrayBuffer[PendingSaveCommit] = new ArrayBuffer[PendingSaveCommit](32)
	private val pendingPurges: ArrayBuffer[PendingPurgeCommit] = new ArrayBuffer[PendingPurgeCommit](4)
	private val pendingRelocatedAnchors: ArrayBuffer[PendingRelocatedAnchorCommit] = new ArrayBuffer[PendingRelocatedAnchorCommit](4)
	private val pendingRelocatedRecords: ArrayBuffer[PendingRelocatedRecordCommit] = new ArrayBuffer[PendingRelocatedRecordCommit](8)
	private val completedRelocations: ArrayBuffer[WalRelocationSubmission] = new ArrayBuffer[WalRelocationSubmission](2)

	/** Stages a written `STREAM_DELTA` commit awaiting the next durability barrier. */
	def stageSave(commit: PendingSaveCommit): Unit = pendingSaves.addOne(commit)

	/** Stages a written `STREAM_PURGED` commit awaiting the next durability barrier. */
	def stagePurge(commit: PendingPurgeCommit): Unit = pendingPurges.addOne(commit)

	/** Stages a written `RELOCATED_ANCHOR` commit awaiting the next durability barrier. */
	def stageRelocatedAnchor(commit: PendingRelocatedAnchorCommit): Unit = pendingRelocatedAnchors.addOne(commit)

	/** Stages a written `RELOCATED_RECORD` commit awaiting the next durability barrier. */
	def stageRelocatedRecord(commit: PendingRelocatedRecordCommit): Unit = pendingRelocatedRecords.addOne(commit)

	/** Stages a [[WalRelocationSubmission]] whose completion callback must run after its batch finishes. */
	def stageCompletedRelocation(relocation: WalRelocationSubmission): Unit = completedRelocations.addOne(relocation)

	/** Applies all staged commits to `catalog`, updates `metrics`, invokes isolated completion callbacks, and clears every staging buffer strictly after [[java.nio.channels.FileChannel.force]] has succeeded.
	 * @param catalog durable stream and segment index catalog to mutate.
	 * @param metrics observability counters to update. */
	def commitStaged(catalog: WalIndexCatalog, metrics: WalEngineMetrics): Unit = {
		if pendingSaves.nonEmpty || pendingPurges.nonEmpty then metrics.recordCommittedGroup()

		var i = 0
		while i < pendingSaves.length do {
			val commit = pendingSaves(i)
			val reanchoredSlices = catalog.applyCommittedSave(commit)
			metrics.recordCommittedSave()
			try commit.submission.onWalDurable(reanchoredSlices)
			catch { case NonFatal(cbErr) => scribe.error(s"WAL save durability callback threw unexpected exception for stream ${commit.entry.streamId.toLong}", cbErr) }
			i += 1
		}

		var p = 0
		while p < pendingPurges.length do {
			val commit = pendingPurges(p)
			catalog.applyCommittedPurge(commit)
			try commit.submission.onComplete(Success(()))
			catch { case NonFatal(cbErr) => scribe.error(s"WAL purge completion callback threw unexpected exception for stream ${commit.entry.streamId.toLong}", cbErr) }
			p += 1
		}

		var a = 0
		while a < pendingRelocatedAnchors.length do {
			if catalog.applyRelocatedAnchor(pendingRelocatedAnchors(a)) then metrics.recordRelocatedAnchor()
			a += 1
		}

		var r = 0
		while r < pendingRelocatedRecords.length do {
			if catalog.applyRelocatedRecord(pendingRelocatedRecords(r)) then metrics.recordRelocatedRecord()
			r += 1
		}

		completeRemainingRelocations()
		clear()
	}

	/** Notifies any staged [[WalRelocationSubmission]] callbacks that emitted zero frames (for example, when every candidate became stale concurrently) and clears [[completedRelocations]]. */
	def completeRemainingRelocations(): Unit = {
		var c = 0
		while c < completedRelocations.length do {
			try completedRelocations(c).onCompleted()
			catch { case NonFatal(cbErr) => scribe.error("WAL relocation completion callback threw unexpected exception", cbErr) }
			c += 1
		}
		completedRelocations.clear()
	}

	/** Fails every uncommitted staged save, purge, and relocation submission with `cause` via `failNode` and clears all staging buffers.
	 * @param cause the fatal WAL engine failure exception.
	 * @param failNode dispatcher invoked once for each staged submission. */
	def failAllStaged(cause: Throwable, failNode: (WalRequestNode, Throwable) => Unit): Unit = {
		var s = 0
		while s < pendingSaves.length do {
			failNode(pendingSaves(s).submission, cause)
			s += 1
		}
		var p = 0
		while p < pendingPurges.length do {
			failNode(pendingPurges(p).submission, cause)
			p += 1
		}
		var c = 0
		while c < completedRelocations.length do {
			failNode(completedRelocations(c), cause)
			c += 1
		}
		clear()
	}

	/** Clears all five staging buffers so no references linger across batches or after failures. */
	def clear(): Unit = {
		pendingSaves.clear()
		pendingPurges.clear()
		pendingRelocatedAnchors.clear()
		pendingRelocatedRecords.clear()
		completedRelocations.clear()
	}
}
