package readren.consensus.persistence.nio2.engine

import readren.common.BlockingIoExecutor
import readren.consensus.persistence.nio2.*

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

/** Single-flight coordinator managing write-driven rollover relocation of dormant and sparse sealed WAL segments.\
 * Evaluates eligible sealed segments on the WAL writer thread (zero disk I/O), offloads raw-frame reads onto [[WalConfig.blockingIoExecutor]], and enqueues [[WalRelocationSubmission]] batches back onto the WAL writer thread for atomic liveness re-verification.
 * @param config WAL relocation thresholds and [[WalConfig.blockingIoExecutor]].
 * @param catalog writer-thread durable index catalog inspected during candidate selection.
 * @param isEngineStopped predicate returning `true` once the owning [[WalEngine]] is closed or fail-stop poisoned.
 * @param submitRelocation callback enqueueing a prepared [[WalRelocationSubmission]] onto the WAL writer queue. */
private[engine] final class RolloverRelocator(
	config: WalConfig,
	catalog: WalIndexCatalog,
	isEngineStopped: () => Boolean,
	submitRelocation: WalRelocationSubmission => Unit
) {
	/** Single-flight guard ensuring at most one rollover-triggered relocation read/commit cycle runs concurrently. */
	private val relocationInFlight: AtomicBoolean = new AtomicBoolean(false)

	/** Evaluates whether the oldest sealed segment qualifies for write-driven rollover relocation and dispatches a single-flight raw-frame read task onto [[WalConfig.blockingIoExecutor]] when it does.\
	 * Must be called exclusively on the WAL writer thread immediately after a segment rollover.
	 * @param activeSegmentId identifier of the newly opened active WAL segment. */
	def maybeScheduleOnRollover(activeSegmentId: Long): Unit = {
		if !isEngineStopped() && relocationInFlight.compareAndSet(false, true) then {
			val maybeCandidate = catalog.selectRelocationCandidate(activeSegmentId, config)
			if maybeCandidate.isDefined then {
				val candidate = maybeCandidate.get
				val segId = candidate.handle.segmentId
				val segHandle = candidate.handle
				if !segHandle.tryAcquireLease() then {
					relocationInFlight.set(false)
				} else {
					// Snapshot pinning stream IDs and live record locations on the WAL writer thread (zero disk I/O).
					val anchorStreamIds = new ArrayBuffer[WalStreamId]()
					val recordTasks = new ArrayBuffer[(WalStreamId, WalRecordLocation)]()
					var budgetBytes = 0L
					val it = candidate.pinningStreams.iterator()
					while it.hasNext && budgetBytes < config.maxRelocationBytesPerRollover do {
						val sid = WalStreamId(it.next().longValue())
						val entry = catalog.getStreamEntryOrNull(sid)
						if entry ne null then {
							if entry.hasMetadata && (entry.termAndVoteSegmentId == segId || entry.snapshotSegmentId == segId) then {
								anchorStreamIds.addOne(sid)
								budgetBytes += catalog.estimateTermAndVoteBytes(entry) + catalog.estimateSnapshotBytes(entry)
							}
							val recs = new ArrayBuffer[WalRecordLocation]()
							entry.collectRecordsOnSegment(segId, recs)
							var ri = 0
							while ri < recs.length && budgetBytes < config.maxRelocationBytesPerRollover do {
								recordTasks.addOne((sid, recs(ri)))
								budgetBytes += recs(ri).byteLength.toLong
								ri += 1
							}
						}
					}

					if anchorStreamIds.isEmpty && recordTasks.isEmpty then {
						segHandle.releaseLease(runDeletionInline = false)
						relocationInFlight.set(false)
					} else {
						val anchorArr = anchorStreamIds.toArray
						val recTaskArr = recordTasks.toArray
						BlockingIoExecutor.executeAlways(config.blockingIoExecutor, () => {
							runRelocationReadTask(segId, segHandle, anchorArr, recTaskArr)
						})
					}
				}
			} else {
				relocationInFlight.set(false)
			}
		}
	}

	/** Reads raw uncompacted record byte slices from `segHandle` on [[WalConfig.blockingIoExecutor]] without domain deserialization and submits a [[WalRelocationSubmission]] back to the WAL writer thread for atomic liveness re-verification. */
	private def runRelocationReadTask(
		sourceSegmentId: Long,
		segHandle: WalSegmentHandle,
		anchorStreamIds: Array[WalStreamId],
		recordTasks: Array[(WalStreamId, WalRecordLocation)]
	): Unit = {
		try {
			if isEngineStopped() then {
				relocationInFlight.set(false)
			} else {
				val relocatedRecords = new Array[RelocatedRecordPayload](recordTasks.length)
				if recordTasks.nonEmpty then {
					val ch = FileChannel.open(segHandle.path, StandardOpenOption.READ)
					try {
						var i = 0
						while i < recordTasks.length do {
							val (sid, loc) = recordTasks(i)
							val raw = new Array[Byte](loc.byteLength)
							val buf = ByteBuffer.wrap(raw)
							var pos = loc.fileOffset
							while buf.hasRemaining do {
								val n = ch.read(buf, pos)
								if n < 0 then throw new IOException(s"Unexpected EOF reading segment $sourceSegmentId at offset $pos during relocation")
								pos += n
							}
							relocatedRecords(i) = new RelocatedRecordPayload(sid, loc.recordIndex, loc.fileOffset, loc.walSequence, loc.codecVersion, raw)
							i += 1
						}
					} finally ch.close()
				}
				if isEngineStopped() then {
					relocationInFlight.set(false)
				} else {
					submitRelocation(new WalRelocationSubmission(sourceSegmentId, anchorStreamIds, relocatedRecords, () => relocationInFlight.set(false)))
				}
			}
		} catch {
			case NonFatal(e) =>
				scribe.warn(s"WAL segment $sourceSegmentId relocation read failed (will retry on next rollover)", e)
				relocationInFlight.set(false)
		} finally {
			segHandle.releaseLease(runDeletionInline = true)
		}
	}
}
