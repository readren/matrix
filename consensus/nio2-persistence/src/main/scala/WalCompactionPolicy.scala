package readren.consensus.persistence.nio2

import readren.consensus.ConsensusStorageCdm

/** Transient read-only view of a stream's compactable log metrics passed to [[WalCompactionPolicy.determineRetention]].\
 * Instances are valid strictly for the synchronous duration of the [[WalCompactionPolicy.determineRetention]] invocation on the owning participant's `sequencer`. */
trait WalCompactionContext {

	/** Returns the exact count of applied records eligible for snapshot compaction (`[logBufferOffset, highestAppliedCommandIndex]`). */
	def compactableRecordCount: Long

	/** Returns the aggregate persisted WAL byte length of applied records currently within `[logBufferOffset, highestAppliedCommandIndex]`. */
	def compactableRecordBytes: Long

	/** Returns the age in WAL segments of the oldest live uncompacted record relative to the active tail segment (`0L` if no live uncompacted record exists).\
	 * Evaluates lock-free cross-thread `@volatile` segment identifiers on demand; avoid calling this accessor when a policy rule does not depend on segment age. */
	def pinnedSegmentAge: Long

	/** Returns the persisted WAL byte length of the compactable applied record located `offsetFromNewest` slots behind the newest compactable record (`0` denotes the newest compactable record).
	 * @param offsetFromNewest zero-based offset backward from the newest compactable applied record.
	 * @return persisted byte length of the target record, or `0L` if the offset falls outside `[0, compactableRecordCount)`. */
	def compactableRecordBytesFromNewest(offsetFromNewest: Int): Long
}

/** Per-stream policy deciding when [[Nio2PersistenceCdm.DurableWorkspace]] triggers snapshot compaction and how many trailing applied records to retain.\
 * Declared as a `@FunctionalInterface` single-abstract-method trait accepting [[WalCompactionContext]] so steady-state compaction checks incur zero primitive boxing or tuple allocations. */
@FunctionalInterface
trait WalCompactionPolicy {

	/** Evaluates `context` and returns either a negative value (such as [[ConsensusStorageCdm.NoCompaction]]) to skip compaction or the non-negative count of trailing applied records to retain after compaction.
	 * @param context transient read-only metrics view for the stream's compactable applied range.
	 * @return [[ConsensusStorageCdm.NoCompaction]] (or any negative integer) to skip compaction, or a non-negative trailing record retention count. */
	def determineRetention(context: WalCompactionContext): Int
}

/** Factory methods and default thresholds for [[WalCompactionPolicy]]. */
object WalCompactionPolicy {

	/** Default maximum count of compactable applied records before count-based compaction triggers. */
	inline val DefaultMaxCompactableRecords = ConsensusStorageCdm.DefaultMaxCompactableRecords

	/** Default aggregate byte threshold of compactable applied records before byte-footprint compaction triggers (`32 MiB`). */
	inline val DefaultMaxCompactableBytes = 32L * 1024L * 1024L

	/** Default count of trailing applied records retained after count-based or byte-footprint compaction. */
	inline val DefaultRetentionCount = ConsensusStorageCdm.DefaultRetentionCount

	/** Default minimum compactable byte footprint required before the aging-segment rule compacts early (`1 MiB`). */
	inline val DefaultEarlyCompactionMinBytes = 1024L * 1024L

	/** Creates the default three-rule storage-aware compaction policy calibrated to `config` so early compaction triggers ahead of both segment-count and byte-budget background relocation thresholds.
	 * @param config the [[WalConfig]] governing the target [[engine.WalEngine]].
	 * @return a [[WalCompactionPolicy]] aligned with `config`. */
	def defaultFor(config: WalConfig): WalCompactionPolicy = {
		// Derive the effective segment retention horizon from both maxRetainedSealedSegments and walReclamationThresholdBytes / targetSegmentSize; using maxRetainedSealedSegments alone misses configurations where the byte budget forces relocation earlier than the segment-count limit.
		val byteBudgetSegments = math.max(1L, config.walReclamationThresholdBytes / config.targetSegmentSize)
		val effectiveRetainedSegments = math.min(config.maxRetainedSealedSegments.toLong, byteBudgetSegments)
		val earlyCompactionSegmentAge = math.max(1L, effectiveRetainedSegments - 1L)
		storageAware(earlyCompactionSegmentAge = earlyCompactionSegmentAge)
	}

	/** Creates a storage-aware three-rule [[WalCompactionPolicy]] preventing quadratic WAL relocation snow-plowing and bounding per-stream uncompacted byte footprints without thrashing on large payloads.\
	 * Rules are evaluated in descending eviction aggressiveness (aging-segment unpinning, then byte-footprint compaction with 50% hysteresis, then count-based compaction) so breaching multiple rules simultaneously resolves all breached constraints in a single snapshot instead of triggering back-to-back consecutive snapshots.
	 * @param maxCompactableRecords maximum count of compactable applied records allowed before count-based compaction triggers.
	 * @param maxCompactableBytes aggregate compactable byte threshold triggering byte-footprint compaction.
	 * @param defaultRetention target trailing applied record count retained after count-based compaction and upper bound for byte-footprint retention.
	 * @param earlyCompactionSegmentAge minimum segment age (`currentActiveSegmentId - oldestRecordSegmentId`) triggering early unpinning compaction when `compactableRecordBytes >= earlyCompactionMinBytes`.
	 * @param earlyCompactionMinBytes minimum compactable byte footprint required before the aging-segment rule triggers early compaction; smaller streams remain uncompacted and rely on background raw-frame relocation.
	 * @return the configured storage-aware [[WalCompactionPolicy]]. */
	def storageAware(
		maxCompactableRecords: Int = DefaultMaxCompactableRecords,
		maxCompactableBytes: Long = DefaultMaxCompactableBytes,
		defaultRetention: Int = DefaultRetentionCount,
		earlyCompactionSegmentAge: Long = 3L,
		earlyCompactionMinBytes: Long = DefaultEarlyCompactionMinBytes
	): WalCompactionPolicy = {
		require(maxCompactableRecords >= 0, s"maxCompactableRecords must be >= 0, got $maxCompactableRecords")
		require(maxCompactableBytes >= 1L, s"maxCompactableBytes must be >= 1, got $maxCompactableBytes")
		require(defaultRetention >= 0, s"defaultRetention must be >= 0, got $defaultRetention")
		require(earlyCompactionSegmentAge >= 1L, s"earlyCompactionSegmentAge must be >= 1, got $earlyCompactionSegmentAge")
		require(earlyCompactionMinBytes >= 0L, s"earlyCompactionMinBytes must be >= 0, got $earlyCompactionMinBytes")

		// Precompute the 50% retained byte budget outside the policy lambda to enforce hysteresis on byte-triggered compaction.
		val retainedByteBudget = maxCompactableBytes >>> 1

		(context: WalCompactionContext) => {
			val compactableBytes = context.compactableRecordBytes
			val compactableCount = context.compactableRecordCount

			// Evaluate rules strictly in order of most-aggressive eviction first: Aging-Segment (0 retention) -> Byte-Footprint (budget-shrunk retention <= defaultRetention) -> Count (defaultRetention clamped to maxCompactableRecords).
			// Evaluating Count before Byte-Footprint or Aging-Segment when multiple rules breach simultaneously would return a larger retention count, leave a large payload or an aging-segment record in the retained tail, and cause a second consecutive snapshot on the very next commit.

			// 1. Aging-Segment Snow-Plow Rule:
			// Check compactableBytes >= earlyCompactionMinBytes before reading context.pinnedSegmentAge so steady-state streams below earlyCompactionMinBytes execute zero @volatile segment-id reads.
			// Return fixed retention 0 so every compactable record on the aging segment is unpinned in a single snapshot; allowing a non-zero tail risks leaving records on that segment and re-triggering compaction on subsequent commits without unpinning it.
			if compactableBytes >= earlyCompactionMinBytes && context.pinnedSegmentAge >= earlyCompactionSegmentAge then {
				0
			} else if compactableBytes >= maxCompactableBytes then {
				// 2. Byte-Footprint Rule with 50% hysteresis:
				// Shrink retention backward from the newest compactable record until retained tail bytes fit within retainedByteBudget (maxCompactableBytes / 2).
				// Returning a static defaultRetention would leave a large payload sitting inside the retained tail (or keep steady multi-MiB payloads near maxCompactableBytes), causing consecutive redundant snapshots without meaningfully reducing compactableRecordBytes.
				val maxRetain = math.min(defaultRetention.toLong, compactableCount - 1L).max(0L).toInt
				var retain = 0
				var retainedBytes = 0L
				while retain < maxRetain && {
					val nextRecordBytes = context.compactableRecordBytesFromNewest(retain)
					retainedBytes + nextRecordBytes <= retainedByteBudget
				} do {
					retainedBytes += context.compactableRecordBytesFromNewest(retain)
					retain += 1
				}
				retain
			} else if compactableCount > maxCompactableRecords.toLong then {
				// 3. Count Rule:
				// Clamp retention to maxCompactableRecords so compaction always makes forward progress even if defaultRetention exceeds maxCompactableRecords.
				defaultRetention.min(maxCompactableRecords)
			} else {
				ConsensusStorageCdm.NoCompaction
			}
		}
	}

	/** Creates a pure count-based [[WalCompactionPolicy]] that ignores byte footprint and segment age (performing zero `@volatile` reads).
	 * @param maxCompactableRecords maximum count of compactable applied records allowed before compaction triggers.
	 * @param retentionCount desired count of trailing applied records to retain after compaction.
	 * @return a count-based [[WalCompactionPolicy]]. */
	def countBased(maxCompactableRecords: Int, retentionCount: Int): WalCompactionPolicy = {
		require(maxCompactableRecords >= 0, s"maxCompactableRecords must be >= 0, got $maxCompactableRecords")
		require(retentionCount >= 0, s"retentionCount must be >= 0, got $retentionCount")

		(context: WalCompactionContext) => {
			if context.compactableRecordCount > maxCompactableRecords.toLong then retentionCount.min(maxCompactableRecords)
			else ConsensusStorageCdm.NoCompaction
		}
	}
}
