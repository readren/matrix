package readren.consensus.persistence.nio2.engine

import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.RecordIndex
import readren.serialization.ProtocolVersion

import java.util
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import scala.util.Try

/** Queued request instructing the WAL writer thread to append and commit a durable `STREAM_PURGED` tombstone frame for `streamId`.
 * @param streamId the [[WalStreamId]] to permanently decommission.
 * @param onComplete callback invoked off-sequencer once the purge frame commits or fails. */
private[engine] final class WalPurgeSubmission(
	val streamId: WalStreamId,
	val onComplete: Try[Unit] => Unit
) extends WalRequestNode

/** Queued non-writing request instructing the WAL writer thread to capture a point-in-time [[StreamLoadSnapshot]] and acquire temporary [[WalSegmentHandle]] leases for `streamId`.
 * @param streamId the [[WalStreamId]] to snapshot for `Storage.load`.
 * @param onComplete callback invoked off-sequencer with the captured [[StreamLoadSnapshot]] and leased segment handles, or a [[scala.util.Failure]]. */
private[engine] final class WalLoadSubmission(
	val streamId: WalStreamId,
	val onComplete: Try[(StreamLoadSnapshot, util.HashMap[java.lang.Long, WalSegmentHandle])] => Unit
) extends WalRequestNode

/** Raw uncompacted record bytes copied from a sealed source segment by [[RolloverRelocator]] awaiting atomic liveness re-verification on the WAL writer thread.
 * @param streamId owning [[WalStreamId]] of the record.
 * @param recordIndex log [[RecordIndex]] of the record.
 * @param sourceFileOffset original byte offset inside the sealed source segment, verified against [[WalStreamEntry.matchesLiveRecordLocation]].
 * @param originWalSequence original `walSequence` fencing this record against concurrent truncations or replacements.
 * @param codecVersion [[ProtocolVersion]] governing `rawBytes`.
 * @param rawBytes exact opaque serialized record bytes copied from disk without domain deserialization. */
private[engine] final class RelocatedRecordPayload(
	val streamId: WalStreamId,
	val recordIndex: RecordIndex,
	val sourceFileOffset: Long,
	val originWalSequence: Long,
	val codecVersion: ProtocolVersion,
	val rawBytes: Array[Byte]
)

/** Queued relocation batch produced by [[RolloverRelocator]] containing candidate metadata anchors and raw records copied from `sourceSegmentId`.
 * @param sourceSegmentId sealed source segment identifier being drained.
 * @param anchorStreamIds streams whose metadata anchors are candidates for `RELOCATED_ANCHOR` emission.
 * @param records pre-read [[RelocatedRecordPayload]] candidates for `RELOCATED_RECORD` emission.
 * @param onCompleted callback invoked after the relocation batch commits or fails to release the relocation single-flight guard. */
private[engine] final class WalRelocationSubmission(
	val sourceSegmentId: Long,
	val anchorStreamIds: Array[WalStreamId],
	val records: Array[RelocatedRecordPayload],
	val onCompleted: () => Unit
) extends WalRequestNode

/** Sentinel queue node enqueued by [[WalEngine.close]] to flush preceding work and terminate the WAL writer thread. */
private[engine] final class WalShutdownSubmission extends WalRequestNode

/** Lock-free intrusive MPSC Treiber-stack queue connecting concurrent caller threads to the single WAL writer thread, with atomic terminal sealing via [[WalRequestQueue.QueueClosedSentinel]] so post-shutdown submissions never strand. */
private[engine] final class WalRequestQueue {
	import WalRequestQueue.*

	/** Lock-free Treiber-stack head onto which callers push [[WalRequestNode]]s via CAS in [[enqueue]] and from which the WAL writer thread atomically swaps via [[drainFifo]] or [[drainAndSealFifo]]. */
	private val queueHead: AtomicReference[WalRequestNode | Null] = new AtomicReference(null)

	/** Performs a lock-free CAS push of `node` onto [[queueHead]], unparking `writerThread` strictly on the `null -> non-null` transition.\
	 * Returns `false` without pushing if [[drainAndSealFifo]] has already installed [[QueueClosedSentinel]].
	 * @param node the intrusive [[WalRequestNode]] to enqueue.
	 * @param writerThread the dedicated WAL writer thread to unpark on an empty-to-non-empty transition.
	 * @return `true` if `node` was enqueued, or `false` if the queue is already sealed. */
	def enqueue(node: WalRequestNode, writerThread: Thread): Boolean = {
		var prev: WalRequestNode | Null = null
		var published = false
		while !published do {
			prev = queueHead.get()
			if prev eq QueueClosedSentinel then return false
			node.nextNode = prev
			published = queueHead.compareAndSet(prev, node)
		}
		if prev eq null then {
			LockSupport.unpark(writerThread)
		}
		true
	}

	/** Atomically detaches the entire MPSC stack from [[queueHead]] and reverses it in place to restore strict FIFO arrival order.
	 * @return the head [[WalRequestNode]] of the reversed FIFO list, or `null` if the queue was empty or sealed. */
	def drainFifo(): WalRequestNode | Null = {
		val raw = queueHead.getAndSet(null)
		if (raw eq null) || (raw eq QueueClosedSentinel) then null
		else reverseNodeList(raw)
	}

	/** Atomically seals [[queueHead]] with [[QueueClosedSentinel]] and returns any residual queued nodes in FIFO order for failure notification during shutdown.
	 * @return the head [[WalRequestNode]] of any residual FIFO list, or `null` if none remained. */
	def drainAndSealFifo(): WalRequestNode | Null = {
		val raw = queueHead.getAndSet(QueueClosedSentinel)
		if (raw eq null) || (raw eq QueueClosedSentinel) then null
		else reverseNodeList(raw)
	}

	/** Returns the current top node on [[queueHead]] (strictly for white-box shutdown-race tests via [[WalEngine.peekQueueHeadForTesting]]). */
	private[engine] def peekHeadForTesting: WalRequestNode | Null = queueHead.get()
}

private[engine] object WalRequestQueue {
	/** Terminal tombstone atomically installed into [[WalRequestQueue.queueHead]] on writer-thread exit to reject any concurrent post-shutdown [[WalRequestQueue.enqueue]] without stranding the node. */
	private object QueueClosedSentinel extends WalRequestNode

	/** Reverses an intrusive Treiber-stack chain in place to restore strict FIFO arrival order. */
	private def reverseNodeList(head: WalRequestNode): WalRequestNode = {
		var curr: WalRequestNode | Null = head
		var prev: WalRequestNode | Null = null
		while curr ne null do {
			val next = curr.nextNode
			curr.nextNode = prev
			prev = curr
			curr = next
		}
		prev.nn
	}
}
