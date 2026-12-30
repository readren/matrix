package readren.consensus.persistence.nio2.engine

import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.*
import readren.serialization.ProtocolVersion

import java.io.IOException
import java.nio.channels.{FileChannel, FileLock}
import java.util
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.LockSupport
import scala.collection.mutable.ArrayBuffer
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Intrusive lock-free MPSC queue node processed strictly sequentially by [[WalEngine]]'s dedicated WAL writer thread. */
private[nio2] trait WalRequestNode {
	/** Intrusive link to the next queued [[WalRequestNode]] in the lock-free MPSC stack (reversed to FIFO order by [[WalRequestQueue.drainFifo]]). */
	@volatile private[engine] var nextNode: WalRequestNode | Null = null
}

/** Per-save WAL submission extended directly by [[Nio2PersistenceCdm.DurableStorage]]'s `PendingSaveRequest` (alongside a sequencer `Captor`) so steady-state single-record saves avoid an extra wrapper allocation. */
private[nio2] trait WalSaveSubmission extends WalRequestNode {
	/** Returns the [[WalStreamId]] identifying the target logical WAL stream for this save submission. */
	def streamId: WalStreamId

	/** Returns the [[ProtocolVersion]] written into the `STREAM_DELTA` frame header and governing the encoded payloads. */
	def codecVersion: ProtocolVersion

	/** Returns the bitmask of `STREAM_DELTA` mutation flags (combinations of [[WalBinaryFormat.MaskTermAndVote]], [[WalBinaryFormat.MaskLogReset]], [[WalBinaryFormat.MaskTruncatePrefix]], [[WalBinaryFormat.MaskTruncateSuffix]], and [[WalBinaryFormat.MaskAppendRecords]]). */
	def mutationMask: Byte

	/** Returns the consensus [[Term]] to persist when [[WalBinaryFormat.MaskTermAndVote]] is set in [[mutationMask]]. */
	def currentTerm: Term

	/** Returns `true` when a non-empty `votedFor` participant identifier accompanies [[currentTerm]] under [[WalBinaryFormat.MaskTermAndVote]]. */
	def hasVotedFor: Boolean

	/** Returns the pre-encoded `votedFor` byte array when [[hasVotedFor]] is `true`, or `null` otherwise. */
	def encodedVotedFor: Array[Byte] | Null

	/** Returns the [[RawSnapshotDescriptor]] to persist when [[WalBinaryFormat.MaskLogReset]] or [[WalBinaryFormat.MaskTruncatePrefix]] is set in [[mutationMask]], or [[readren.common.Maybe.empty]] otherwise. */
	def snapshotDescriptor: readren.common.Maybe[RawSnapshotDescriptor]

	/** Returns the already-staged durable [[ManagedSnapshotByteSource]] paired with [[snapshotDescriptor]], or [[readren.common.Maybe.empty]] when no snapshot is included. */
	def stagedSnapshotSource: readren.common.Maybe[ManagedSnapshotByteSource]

	/** Returns the inclusive log [[RecordIndex]] from which the suffix is truncated when [[WalBinaryFormat.MaskTruncateSuffix]] is set in [[mutationMask]]. */
	def truncateSuffixFrom: RecordIndex

	/** Returns the log [[RecordIndex]] of the first appended record when [[WalBinaryFormat.MaskAppendRecords]] is set in [[mutationMask]]. */
	def firstAppendedIndex: RecordIndex

	/** Returns the number of pre-encoded records to append when [[WalBinaryFormat.MaskAppendRecords]] is set in [[mutationMask]]. */
	def appendedRecordCount: Int

	/** Returns the `index`-th pre-encoded record in this submission's append batch.
	 * @param index zero-based offset within `[0, appendedRecordCount)`.
	 * @return the [[WalBinaryFormat.EncodedWalRecord]] at `index`. */
	def appendedRecordAt(index: Int): WalBinaryFormat.EncodedWalRecord

	/** Invoked off the caller's sequencer immediately after the WAL group-commit [[FileChannel.force]] barrier succeeds.
	 * @param reanchoredSlices `null` when no appended record carried embedded [[readren.common.ByteSource]] payloads; otherwise entry `i` holds the newly leased [[WalSliceByteSource]] handles for [[appendedRecordAt]]`(i)` (or [[IArray.empty]] for heap-only records in the same batch). */
	def onWalDurable(reanchoredSlices: Array[IArray[WalSliceByteSource]] | Null): Unit

	/** Invoked when persistence fails due to either pre-WAL per-stream validation or engine-wide WAL I/O poisoning.
	 * @param cause the [[Throwable]] describing the persistence failure. */
	def onWalFailed(cause: Throwable): Unit
}

/** Shared per-WAL-device append-only Write-Ahead Log engine multiplexing arbitrary heterogeneous [[WalStreamId]] streams onto a single adaptive self-clocking group-commit [[FileChannel.force]] pipeline.\
 * Operational granularity is one [[WalEngine]] per dedicated physical WAL drive (or independent storage volume).\
 * Coordinates six `private[engine]` single-responsibility collaborators: [[WalRequestQueue]], [[WalIndexCatalog]], [[GroupCommitStaging]], [[ActiveSegmentAppender]], [[RolloverRelocator]], and [[WalEngineMetrics]].\
 * Upholds all repository hard constraints:
 *  - Never blocks callers (sequencer or NIO.2 threads): [[submitSave]], [[requestLoadSnapshot]], and [[purgeStream]] push onto [[requestQueue]] in O(1) time.
 *  - Zero background I/O or timer threads when idle: [[runWriterLoop]] parks via [[LockSupport.park]] until work arrives.
 *  - Codec-agnostic multiplexing: [[ActiveSegmentAppender]] frames `votedFor`, `latestElectorateChange`, and `Record` payloads as length-prefixed opaque byte slices.
 *  - Write-driven rollover-triggered dormant-stream raw-frame relocation with `originWalSequence` fencing via [[RolloverRelocator]].
 *  - Engine-wide fail-stop poisoning via [[poisonEngine]] on [[FileChannel.write]] / [[FileChannel.force]] [[IOException]], while isolating pre-WAL per-stream validation faults strictly to the offending stream.
 * @param config WAL, snapshot, buffer, and relocation configuration governing this storage device.
 * @param snapshotStore companion [[SnapshotStore]] managing atomic `.snap` persistence and verification for streams on this device.
 * @param recovery startup recovery state produced by [[WalRecoveryScanner.openAndRecover]]. */
final class WalEngine private (
	val config: WalConfig,
	private[nio2] val snapshotStore: SnapshotStore,
	recovery: WalRecoveryResult
) extends AutoCloseable {

	/** Open [[FileChannel]] backing the exclusive `wal.lock` file, closed in [[runWriterLoop]]'s `finally` block on shutdown. */
	private val lockFileChannel: FileChannel = recovery.lockFileChannel

	/** Exclusive OS [[FileLock]] held on `wal.lock` for the lifetime of this [[WalEngine]], released on shutdown in [[runWriterLoop]]. */
	private val fileLock: FileLock = recovery.fileLock

	/** `true` when the host filesystem supports opening [[WalConfig.walDirectory]] as a read-only [[FileChannel]] for parent-directory `fsync` on segment creation (false on Windows NTFS). */
	private val supportsWalDirectoryFsync: Boolean = SnapshotStore.detectDirectoryFsyncSupport(config.walDirectory)

	/** Fail-stop fault latch recording the first fatal WAL I/O [[Throwable]] via [[poisonEngine]]; `null` while this engine is healthy. */
	private val faultRef: AtomicReference[Throwable | Null] = new AtomicReference(null)

	/** Idempotent shutdown flag set atomically by [[close]] to reject subsequent submissions and prevent duplicate shutdown nodes. */
	private val closedFlag: AtomicBoolean = new AtomicBoolean(false)

	/** Writer-thread-only flag set when a [[WalShutdownSubmission]] is observed (either in [[runWriterLoop]] or while draining [[requestQueue]] in [[poisonEngine]]) so the writer loop exits promptly without re-parking. */
	private var shutdownRequested: Boolean = false

	// Collaborators initialized strictly before launching writerThread.
	private val metrics: WalEngineMetrics = new WalEngineMetrics
	private val catalog: WalIndexCatalog = new WalIndexCatalog(recovery)
	private val staging: GroupCommitStaging = new GroupCommitStaging
	private val requestQueue: WalRequestQueue = new WalRequestQueue
	private val relocator: RolloverRelocator = new RolloverRelocator(
		config = config,
		catalog = catalog,
		isEngineStopped = () => isClosed || isFaulted,
		submitRelocation = enqueueNode
	)
	private val appender: ActiveSegmentAppender = new ActiveSegmentAppender(
		config = config,
		recovery = recovery,
		supportsWalDirectoryFsync = supportsWalDirectoryFsync,
		catalog = catalog,
		staging = staging,
		metrics = metrics,
		relocator = relocator
	)

	/** Exact immutable set of active (non-purged) [[WalStreamId]]s recovered from this WAL device during [[WalEngine.open]]. */
	val recoveredStreamIds: Set[WalStreamId] = catalog.recoveredStreamIds

	/** Number of torn crash-tail bytes repaired on the active tail segment during startup recovery (`0L` on clean recovery). */
	val recoveredTruncatedTailBytes: Long = recovery.truncatedTailBytes

	/** Number of physical [[FileChannel.force]] barriers executed since this [[WalEngine]] opened. */
	def fsyncCount: Long = metrics.fsyncCount

	/** Number of [[FileChannel.force]]`(true)` barriers (flushing file metadata including `i_size`) executed since this [[WalEngine]] opened. */
	private[nio2] def metadataForceCount: Long = metrics.metadataForceCount

	/** Number of group-commit batches durably committed since this [[WalEngine]] opened. */
	def committedGroupCount: Long = metrics.committedGroupCount

	/** Total number of [[WalSaveSubmission]]s durably committed since this [[WalEngine]] opened. */
	def committedSaveCount: Long = metrics.committedSaveCount

	/** Total number of WAL segment rollovers performed since this [[WalEngine]] opened. */
	def rolloverCount: Long = metrics.rolloverCount

	/** Total number of dormant-stream metadata anchors relocated during segment reclamation. */
	def relocatedAnchorCount: Long = metrics.relocatedAnchorCount

	/** Total number of uncompacted raw records relocated during segment reclamation. */
	def relocatedRecordCount: Long = metrics.relocatedRecordCount

	/** Identifier of the currently active tail WAL segment receiving new writes. */
	def currentActiveSegmentId: Long = appender.currentActiveSegmentId

	/** Returns `true` if this [[WalEngine]] has transitioned into its fail-stop poisoned state after a fatal WAL I/O error. */
	def isFaulted: Boolean = faultRef.get() ne null

	/** Returns `true` if [[close]] has been invoked on this [[WalEngine]]. */
	def isClosed: Boolean = closedFlag.get()

	/** Dedicated daemon platform [[Thread]] executing [[runWriterLoop]] to drain [[requestQueue]] and perform all sequential WAL writes and `fsync` barriers. */
	private val writerThread: Thread = {
		val t = new Thread(() => runWriterLoop(), s"matrix-wal-writer-${config.walDirectory.getFileName}")
		t.setDaemon(true)
		t.start()
		t
	}

	/** Submits a [[WalSaveSubmission]] onto [[requestQueue]] without blocking the caller.\
	 * If this engine is already closed or fail-stop poisoned, invokes [[WalSaveSubmission.onWalFailed]] immediately without enqueueing.
	 * @param submission the [[WalSaveSubmission]] to persist durably. */
	private[nio2] def submitSave(submission: WalSaveSubmission): Unit = {
		val existingFault = faultRef.get()
		if existingFault ne null then {
			submission.onWalFailed(new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault))
		} else if closedFlag.get() then {
			submission.onWalFailed(new IOException("WalEngine is closed"))
		} else {
			enqueueNode(submission)
		}
	}

	/** Requests an immutable point-in-time [[StreamLoadSnapshot]] (with temporary [[WalSegmentHandle]] leases held until the caller releases them) for lazy `Storage.load` hydration on [[readren.common.BlockingIoExecutor]].
	 * @param streamId the [[WalStreamId]] whose durable state is requested.
	 * @param onComplete callback invoked off-sequencer with the [[StreamLoadSnapshot]] and leased segment handles, or a [[Failure]] if this engine is closed, poisoned, or corrupted. */
	private[nio2] def requestLoadSnapshot(
		streamId: WalStreamId,
		onComplete: Try[(StreamLoadSnapshot, util.HashMap[java.lang.Long, WalSegmentHandle])] => Unit
	): Unit = {
		val existingFault = faultRef.get()
		if existingFault ne null then {
			onComplete(Failure(new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault)))
		} else if closedFlag.get() then {
			onComplete(Failure(new IOException("WalEngine is closed")))
		} else {
			enqueueNode(new WalLoadSubmission(streamId, onComplete))
		}
	}

	/** Permanently decommissions `streamId` on this WAL device by committing a durable `STREAM_PURGED` tombstone frame, releasing all segment pins held by `streamId`, and marking its last durable snapshot superseded for asynchronous deletion.\
	 * Must be invoked strictly after the hosted `ConsensusParticipant` has reached terminal `Quiesced` and its `Workspace.release()` has completed.
	 * @param streamId the [[WalStreamId]] to permanently purge.
	 * @param onComplete callback invoked off-sequencer once the `STREAM_PURGED` tombstone is durably flushed via [[FileChannel.force]] or fails. */
	def purgeStream(streamId: WalStreamId)(onComplete: Try[Unit] => Unit): Unit = {
		val existingFault = faultRef.get()
		if existingFault ne null then {
			onComplete(Failure(new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault)))
		} else if closedFlag.get() then {
			onComplete(Failure(new IOException("WalEngine is closed")))
		} else {
			enqueueNode(new WalPurgeSubmission(streamId, onComplete))
		}
	}

	/** Shuts down this [[WalEngine]] cleanly, draining any already-enqueued submissions, stopping [[writerThread]], closing the active segment channel, and releasing [[fileLock]] and [[lockFileChannel]]. */
	override def close(): Unit = {
		if closedFlag.compareAndSet(false, true) then {
			enqueueNode(new WalShutdownSubmission())
			try {
				// Join writerThread directly as the terminal completion barrier so close() returns immediately if writerThread has already exited instead of deadlocking on a separate latch.
				writerThread.join(10_000L)
			} catch {
				case _: InterruptedException =>
					Thread.currentThread().interrupt()
			}
		}
	}

	/** Returns the current top node on [[requestQueue]] (strictly for white-box shutdown-race tests within `nio2`). */
	private[nio2] def peekQueueHeadForTesting: WalRequestNode | Null = requestQueue.peekHeadForTesting

	/** Enqueues a raw [[WalRequestNode]] directly onto [[requestQueue]] bypassing the pre-check in [[submitSave]] (strictly for simulating concurrent pre-close straggler races in white-box tests within `nio2`). */
	private[nio2] def enqueueNodeForTesting(node: WalRequestNode): Unit = enqueueNode(node)

	/** Returns the terminal exception to report to rejected or stranded submissions according to whether this engine faulted or closed normally. */
	private def shutdownOrFaultException(): Throwable = {
		val existingFault = faultRef.get()
		if existingFault ne null then new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault)
		else new IOException("WalEngine is closed")
	}

	/** Pushes `node` onto [[requestQueue]], immediately failing it if [[runWriterLoop]] has already sealed the queue on shutdown. */
	private def enqueueNode(node: WalRequestNode): Unit = {
		if !requestQueue.enqueue(node, writerThread) then {
			failSingleNode(node, shutdownOrFaultException())
		}
	}

	//// Dedicated WAL Writer Thread Loop ////

	/** Main loop executed exclusively on [[writerThread]]: parks via [[LockSupport.park]] when idle, drains [[requestQueue]] in FIFO order, partitions load/relocation/shutdown/write nodes into bounded group-commit batches dispatched to [[processWriteGroup]], and seals [[requestQueue]] while closing channels and releasing `wal.lock` on exit. */
	private def runWriterLoop(): Unit = {
		val pendingGroup = new ArrayBuffer[WalRequestNode](32)

		try {
			while !shutdownRequested do {
				var head = requestQueue.drainFifo()
				if head eq null then {
					LockSupport.park()
					head = requestQueue.drainFifo()
				}

				if head ne null then {
					// Partition drained FIFO list into immediate non-writing load queries, isolated relocation batches, write batch submissions, and shutdown marker.
					var node = head
					var batchBytesEstimate = 0L
					while node ne null do {
						val next = node.nextNode
						node.nextNode = null
						node match {
							case loadSub: WalLoadSubmission =>
								// Flush any preceding writes first so load sees all previously enqueued mutations for its stream.
								if pendingGroup.nonEmpty then {
									processWriteGroup(pendingGroup)
									pendingGroup.clear()
									batchBytesEstimate = 0L
								}
								handleLoadSubmission(loadSub)
								node = next

							case reloc: WalRelocationSubmission =>
								// Flush preceding saves/purges before relocation and run relocation in its own isolated batch so liveness re-verification always inspects 100% committed WalStreamEntry state and RELOCATED_* frames never follow a same-batch truncation or reset on disk.
								if pendingGroup.nonEmpty then {
									processWriteGroup(pendingGroup)
									pendingGroup.clear()
									batchBytesEstimate = 0L
								}
								pendingGroup.addOne(reloc)
								processWriteGroup(pendingGroup)
								pendingGroup.clear()
								batchBytesEstimate = 0L
								node = next

							case _: WalShutdownSubmission =>
								if pendingGroup.nonEmpty then {
									processWriteGroup(pendingGroup)
									pendingGroup.clear()
									batchBytesEstimate = 0L
								}
								// Fail any nodes drained behind the shutdown marker rather than admitting new writes after close().
								if next ne null then failLinkedNodes(next, shutdownOrFaultException())
								shutdownRequested = true
								node = null

							case writeNode =>
								pendingGroup.addOne(writeNode)
								batchBytesEstimate += estimateNodeBytes(writeNode)
								if pendingGroup.length >= config.maxGroupCommitRequests || batchBytesEstimate >= config.maxGroupCommitBytes then {
									processWriteGroup(pendingGroup)
									pendingGroup.clear()
									batchBytesEstimate = 0L
								}
								node = next
						}
					}
					if pendingGroup.nonEmpty then {
						processWriteGroup(pendingGroup)
						pendingGroup.clear()
					}
				}
			}
		} catch {
			case NonFatal(e) =>
				poisonEngine(e, pendingGroup, 0)
		} finally {
			// Atomically seal requestQueue and fail any straggler nodes pushed while shutdown was draining.
			val residual = requestQueue.drainAndSealFifo()
			if residual ne null then failLinkedNodes(residual, shutdownOrFaultException())
			appender.closeActiveChannel()
			try fileLock.release() catch { case NonFatal(_) => () }
			try lockFileChannel.close() catch { case NonFatal(_) => () }
		}
	}

	/** Computes a fast byte-size estimate for `node` used by [[runWriterLoop]] to bound group-commit batch sizes against [[WalConfig.maxGroupCommitBytes]]. */
	private def estimateNodeBytes(node: WalRequestNode): Long = node match {
		case save: WalSaveSubmission =>
			var sz = 128L
			var i = 0
			while i < save.appendedRecordCount do {
				sz += save.appendedRecordAt(i).totalByteLength
				i += 1
			}
			sz
		case reloc: WalRelocationSubmission =>
			var sz = 64L * reloc.anchorStreamIds.length
			var i = 0
			while i < reloc.records.length do {
				sz += reloc.records(i).rawBytes.length + 48L
				i += 1
			}
			sz
		case _ => 64L
	}

	/** Handles a non-writing [[WalLoadSubmission]] directly on [[writerThread]] via [[catalog]]. */
	private def handleLoadSubmission(loadSub: WalLoadSubmission): Unit = {
		val existingFault = faultRef.get()
		if existingFault ne null then {
			loadSub.onComplete(Failure(new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault)))
		} else {
			try {
				loadSub.onComplete(Success(catalog.captureLoadSnapshot(loadSub.streamId)))
			} catch {
				case NonFatal(e) => loadSub.onComplete(Failure(e))
			}
		}
	}

	/** Encodes, writes, flushes via [[FileChannel.force]], and commits an entire drained group-commit batch behind a single durability barrier (handling mid-batch segment rollovers via [[appender]]). */
	private def processWriteGroup(group: ArrayBuffer[WalRequestNode]): Unit = {
		val existingFault = faultRef.get()
		if existingFault ne null then {
			val faultExc = new WalEngineFaultedException("WalEngine is fail-stop poisoned", existingFault)
			failNodes(group, 0, faultExc)
			return
		}

		staging.clear()
		appender.beginWriteGroup()

		// Index of the first node in `group` not yet staged in `staging` or rejected pre-WAL; ensures poisonEngine fails only uncommitted, unfailed submissions on mid-batch faults.
		var unstartedFromIdx = 0
		try {
			var idx = 0
			while idx < group.length do {
				group(idx) match {
					case save: WalSaveSubmission =>
						// Compute exact STREAM_DELTA body size upfront to enforce maxFrameBodyBytes before touching activeChannel.
						val bodySizeLong = appender.computeStreamDeltaBodySize(save)
						if bodySizeLong < 1L || bodySizeLong > config.maxFrameBodyBytes.toLong then {
							// Pre-WAL per-stream validation fault: isolate strictly to this stream without poisoning WalEngine, and advance unstartedFromIdx so a subsequent fault in the same batch cannot double-fail this submission.
							unstartedFromIdx = idx + 1
							failSingleNode(save, new IOException(s"WAL STREAM_DELTA body length $bodySizeLong exceeds maxFrameBodyBytes (${config.maxFrameBodyBytes})"))
						} else {
							appender.appendStreamDelta(save, bodySizeLong.toInt)
							unstartedFromIdx = idx + 1
						}

					case purge: WalPurgeSubmission =>
						appender.appendStreamPurged(purge)
						unstartedFromIdx = idx + 1

					case reloc: WalRelocationSubmission =>
						appender.appendRelocation(reloc)
						unstartedFromIdx = idx + 1

					case _ =>
						unstartedFromIdx = idx + 1
				}
				idx += 1
			}

			// Single group-commit fsync barrier for all frames still buffered in the active segment.
			appender.forceAndCommitCurrentSegment()
			// Complete any relocation submissions that emitted zero frames (for example, when all candidates became stale concurrently).
			staging.completeRemainingRelocations()
		} catch {
			case NonFatal(e) =>
				// Fail only uncommitted staged saves/purges, staged relocations, and unstarted group nodes from unstartedFromIdx onward so earlier nodes committed before a mid-batch rollover never receive onWalFailed.
				poisonEngine(e, group, unstartedFromIdx)
		} finally {
			staging.clear()
		}
	}

	/** Transitions this [[WalEngine]] to its permanent fail-stop poisoned state and traps all uncommitted staged submissions, unstarted nodes in `activeGroup` from `unstartedFromIdx` onward, and any remaining nodes queued in [[requestQueue]]. */
	private def poisonEngine(cause: Throwable, activeGroup: ArrayBuffer[WalRequestNode], unstartedFromIdx: Int): Unit = {
		faultRef.compareAndSet(null, cause)
		val faultExc = new WalEngineFaultedException(s"WalEngine fail-stop poisoned after WAL I/O failure: ${cause.getMessage}", faultRef.get().nn)
		staging.failAllStaged(faultExc, failSingleNode)
		failNodes(activeGroup, unstartedFromIdx, faultExc)
		activeGroup.clear()
		val rem = requestQueue.drainFifo()
		if rem ne null then failLinkedNodes(rem, faultExc)
	}

	/** Fails every [[WalRequestNode]] in `nodes` starting from `fromIdx` with `cause` by delegating each element to [[failSingleNode]]. */
	private def failNodes(nodes: ArrayBuffer[WalRequestNode], fromIdx: Int, cause: Throwable): Unit = {
		var i = fromIdx
		while i < nodes.length do {
			failSingleNode(nodes(i), cause)
			i += 1
		}
	}

	/** Walks a FIFO-linked list of [[WalRequestNode]]s, clearing each `nextNode` link and failing every node via [[failSingleNode]]. */
	private def failLinkedNodes(head: WalRequestNode, cause: Throwable): Unit = {
		var curr: WalRequestNode | Null = head
		while curr ne null do {
			val next = curr.nextNode
			curr.nextNode = null
			failSingleNode(curr, cause)
			curr = next
		}
	}

	/** Dispatches failure notification (or relocation/shutdown release) for a single [[WalRequestNode]] according to its concrete subtype, isolating any unexpected callback exception so remaining queued submissions are still notified. */
	private def failSingleNode(node: WalRequestNode, cause: Throwable): Unit = {
		try {
			node match {
				case save: WalSaveSubmission => save.onWalFailed(cause)
				case purge: WalPurgeSubmission => purge.onComplete(Failure(cause))
				case load: WalLoadSubmission => load.onComplete(Failure(cause))
				case reloc: WalRelocationSubmission => reloc.onCompleted()
				case _: WalShutdownSubmission => shutdownRequested = true
			}
		} catch {
			case NonFatal(cbErr) =>
				scribe.error("WAL failure notification callback threw unexpected exception", cbErr)
		}
	}
}

/** Companion object providing the [[WalEngine.open]] startup entry point. */
object WalEngine {

	/** Opens (or initializes) a [[WalEngine]] on [[WalConfig.walDirectory]], acquiring the exclusive `wal.lock`, running codec-agnostic crash recovery via [[WalRecoveryScanner.openAndRecover]], cleaning up orphan snapshots, and launching the dedicated WAL writer thread.\
	 * Must be called during host startup (off any sequencer or NIO.2 socket thread).
	 * @param config WAL and snapshot configuration for this storage device.
	 * @return the recovered, ready [[WalEngine]] instance. */
	def open(config: WalConfig): WalEngine = {
		val snapshotStore = new SnapshotStore(
			snapshotDirectory = config.resolvedSnapshotDirectory,
			streamTransferBufferCapacity = config.streamTransferBufferCapacity,
			blockingIoExecutor = config.blockingIoExecutor,
			ioHooks = config.ioHooks
		)
		val recovery = WalRecoveryScanner.openAndRecover(config, snapshotStore)
		new WalEngine(config, snapshotStore, recovery)
	}

	/** Returns the deterministic filesystem path for WAL segment `segmentId` inside `walDirectory` (for persistence recovery and relocation tests within `nio2`). */
	private[nio2] def segmentPath(walDirectory: java.nio.file.Path, segmentId: Long): java.nio.file.Path =
		WalRecoveryScanner.segmentPath(walDirectory, segmentId)
}
