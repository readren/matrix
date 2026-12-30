package readren.consensus.persistence.nio2.engine

import java.util.concurrent.atomic.AtomicLong

/** Thread-safe observability counters tracking [[WalEngine]] commits, `fsync` barriers, segment rollovers, and dormant-stream relocations. */
private[engine] final class WalEngineMetrics {
	private val _fsyncCount: AtomicLong = new AtomicLong(0L)
	private val _metadataForceCount: AtomicLong = new AtomicLong(0L)
	private val _committedGroupCount: AtomicLong = new AtomicLong(0L)
	private val _committedSaveCount: AtomicLong = new AtomicLong(0L)
	private val _rolloverCount: AtomicLong = new AtomicLong(0L)
	private val _relocatedAnchorCount: AtomicLong = new AtomicLong(0L)
	private val _relocatedRecordCount: AtomicLong = new AtomicLong(0L)

	/** Number of physical [[java.nio.channels.FileChannel.force]] barriers executed since the engine opened. */
	def fsyncCount: Long = _fsyncCount.get()

	/** Number of [[java.nio.channels.FileChannel.force]]`(true)` barriers (flushing file metadata including `i_size`) executed since the engine opened. */
	def metadataForceCount: Long = _metadataForceCount.get()

	/** Number of group-commit batches durably committed since the engine opened. */
	def committedGroupCount: Long = _committedGroupCount.get()

	/** Total number of [[WalSaveSubmission]]s durably committed since the engine opened. */
	def committedSaveCount: Long = _committedSaveCount.get()

	/** Total number of WAL segment rollovers performed since the engine opened. */
	def rolloverCount: Long = _rolloverCount.get()

	/** Total number of dormant-stream metadata anchors relocated during segment reclamation. */
	def relocatedAnchorCount: Long = _relocatedAnchorCount.get()

	/** Total number of uncompacted raw records relocated during segment reclamation. */
	def relocatedRecordCount: Long = _relocatedRecordCount.get()

	/** Records one completed [[java.nio.channels.FileChannel.force]] barrier, incrementing [[metadataForceCount]] when `flushedMetadata` is `true`. */
	def recordFsync(flushedMetadata: Boolean): Unit = {
		_fsyncCount.incrementAndGet()
		if flushedMetadata then _metadataForceCount.incrementAndGet()
	}

	/** Records one committed group batch containing at least one save or purge submission. */
	def recordCommittedGroup(): Unit = {
		_committedGroupCount.incrementAndGet()
	}

	/** Records one durably committed [[WalSaveSubmission]]. */
	def recordCommittedSave(): Unit = {
		_committedSaveCount.incrementAndGet()
	}

	/** Records one completed WAL segment rollover. */
	def recordRollover(): Unit = {
		_rolloverCount.incrementAndGet()
	}

	/** Records one relocated stream metadata anchor. */
	def recordRelocatedAnchor(): Unit = {
		_relocatedAnchorCount.incrementAndGet()
	}

	/** Records one relocated uncompacted record. */
	def recordRelocatedRecord(): Unit = {
		_relocatedRecordCount.incrementAndGet()
	}
}
