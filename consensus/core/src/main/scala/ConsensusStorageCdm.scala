package readren.consensus

import protocol.*

import readren.common.*
import readren.sequencer.Doer

/** Component Definition Module (CDM) defining the persistence SPI ([[Workspace]], [[WS]], and [[Storage]]) required by a consensus participant.\
 * Extends [[ConsensusWireTypesCdm]] solely for domain identity and command types and declares single-threaded [[sequencer]] confinement, remaining strictly decoupled from electorate/quorum logic ([[ConsensusElectorateCdm]]), primary-state fusion orchestration ([[ConsensusPrimaryStateCdm]]), and network transport ([[ConsensusClusterBridgeCdm]]). */
trait ConsensusStorageCdm extends ConsensusWireTypesCdm {

	/** The execution sequencer confining all [[Workspace]] and [[Storage]] invocations. */
	val sequencer: Doer

	//// PERSISTENCE SPI ////

	/** Specifies the unit of work that a consensus participant requires to manage its persistent state.
	 *
	 * == Ownership Invariant ==
	 * A [[Workspace]] is the sole owner of both its active snapshot ([[latestSnapshot]]) and every [[CommandRecord.command]] adopted via [[appendRecord]] or [[resetLog]].\
	 * Implementations must release associated resources (invoking [[discardClientCommand]] or the caller-supplied retirement callback for in-memory workspaces, or unlinking WAL/staging storage for durable workspaces) when entries are truncated via [[truncateSuffix]] or [[truncatePrefix]], replaced via [[resetLog]], or purged via [[release]].\
	 * For snapshots, [[resetLog]] and [[truncatePrefix]] must not close superseded [[SnapshotByteSource]] instances directly because post-persistence, borrow-aware retirement is managed by [[ConsensusPrimaryStateCdm.PrimaryState]]; conversely, [[release]] retains responsibility for closing the active [[latestSnapshot]] once deferred behind any active applier.
	 *
	 * Instances of this trait must be accessed only within a `primaryStateUpdater` passed to the
	 * [[sequencer.CausalFence.advance]] method of the [[sequencer.CausalFence]] instance. */
	trait Workspace {

		/** The current term according to this participant.
		 * Initial value is zero (PRE_INIT). Zero means "before the first election". */
		def getCurrentTerm: Term

		def setCurrentTerm(term: Term): Unit

		/** The candidate participant id this participant voted for in [[getCurrentTerm]], or [[Maybe.empty]] if none. */
		def getVotedFor: Maybe[ParticipantId]

		/** Sets the candidate participant id this participant voted for in [[getCurrentTerm]]. */
		def setVotedFor(votedFor: Maybe[ParticipantId]): Unit

		/** Sets both the current term and the voted candidate atomically. */
		def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
			setCurrentTerm(term)
			setVotedFor(votedFor)
		}

		/** The index of the oldest [[Record]] stored in the log buffer. The initial value is 1. */
		def logBufferOffset: RecordIndex

		/** The index of the first empty entry in the log. The initial value is 1. */
		def firstEmptyRecordIndex: RecordIndex

		def getRecordAt(index: RecordIndex): Record

		/** Returns the records in the log starting at `from` and up to `until` exclusive. */
		def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record]

		/** Appends a record, transferring ownership of any [[CommandRecord.command]] to this [[Workspace]]. */
		def appendRecord(record: Record): Unit

		/** Discards all records in the log buffer starting from the specified index (inclusive), releasing any adopted [[CommandRecord.command]] resources in the truncated suffix. */
		def truncateSuffix(fromIndex: RecordIndex): Unit

		/** Replaces the whole log with the provided snapshot and tail records while transferring ownership of `snapshot` and `tailRecords` to this [[Workspace]].\
		 * Implementations must not close any superseded [[SnapshotByteSource]]; post-persistence, borrow-aware snapshot retirement is managed by the caller.\
		 * In-memory implementations must route non-aliased evicted [[CommandRecord.command]] values through `retireEvictedCommand` rather than calling [[discardClientCommand]] directly, so an actively borrowed command is deferred until state-machine application settles.
		 * @param snapshot the replacement [[SnapshotData]] establishing the new log baseline.
		 * @param tailRecords records following `snapshot` to populate the reset log buffer.
		 * @param retireEvictedCommand callback invoked for each non-aliased evicted command in in-memory workspaces. */
		def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit

		/** Truncates the log by replacing its earlier records with the provided snapshot and releasing any compacted [[CommandRecord.command]] resources.\
		 * After this call, [[logBufferOffset]] must return `snapshot.lastIncludedRecordIndex + 1`.\
		 * Implementations must not close any superseded [[SnapshotByteSource]]; post-persistence, borrow-aware snapshot retirement is managed by the caller.
		 * @param snapshot the consolidated [[SnapshotData]] to replace the truncated records. */
		def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit

		/** Returns the [[SnapshotData]] stored by the last call to [[truncatePrefix]] or [[resetLog]].
		 * @return the active [[SnapshotData]], or [[Maybe.empty]] if no snapshot is present. */
		def latestSnapshot: Maybe[SnapshotData[ParticipantId]]

		/** Evaluates whether log compaction should run given `highestAppliedCommandIndex` and returns how many trailing applied records to retain.\
		 * Must execute strictly on [[sequencer]] without blocking and evaluate solely against applied records at or below `highestAppliedCommandIndex`.
		 * @param highestAppliedCommandIndex the index of the highest record applied to the state machine.
		 * @return a negative value (such as [[ConsensusStorageCdm.NoCompaction]]) if compaction should not run, or the non-negative count of trailing applied records to retain. */
		def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
			ConsensusStorageCdm.countBasedCompactionRetention(
				logBufferOffset,
				highestAppliedCommandIndex,
				ConsensusStorageCdm.DefaultMaxCompactableRecords,
				ConsensusStorageCdm.DefaultRetentionCount
			)
		}

		/** Informs that this [[Workspace]] instance will not be referenced anymore and may be purged, closing any retained [[latestSnapshot]] and releasing all retained [[CommandRecord.command]] resources.\
		 * Must never throw synchronously; implementations must report any operational failure by returning a failed [[sequencer.Capture]] (for example [[sequencer.Failed]]). */
		def release(): sequencer.Capture[Unit]
	}

	/** The concrete workspace type provided by the host environment or test harness. */
	type WS <: Workspace

	/** Defines what a consensus participant requires from a persistence service to load and save its [[Workspace]].\
	 * Implementations may assume that all methods of this trait are invoked within the [[sequencer]] thread.\
	 * Both [[Storage.load]] and [[Storage.save]] must never throw synchronously; implementations must report all operational failures by returning a failed [[sequencer.Capture]] (for example [[sequencer.Failed]]). */
	trait Storage {
		/** Loads the [[Workspace]] from persistent storage.\
		 * Must never throw synchronously; operational failures must be returned as a failed [[sequencer.Capture]]. */
		def load: sequencer.Capture[WS]

		/** Saves the workspace to persistent storage.\
		 * Must never throw synchronously; operational failures must be returned as a failed [[sequencer.Capture]].
		 * Design Note: A failure to save the workspace should restart the [[ConsensusParticipantSdm.ConsensusParticipant]] as if it had crashed and lost all non-persistent variables. */
		def save(workspace: WS): sequencer.Capture[Unit]
	}
}

/** Shared compaction constants and reusable count-based default helper for [[ConsensusStorageCdm.Workspace]] implementations. */
object ConsensusStorageCdm {

	/** Sentinel returned by [[ConsensusStorageCdm.Workspace.determineCompactionRetention]] to indicate that log compaction should not run. */
	inline val NoCompaction = -1

	/** Default maximum count of compactable applied records before count-based compaction triggers. */
	inline val DefaultMaxCompactableRecords = 1000

	/** Default count of trailing applied records retained after a count-based compaction snapshot. */
	inline val DefaultRetentionCount = 10

	/** Computes a count-based compaction retention decision strictly over the inclusive applied range `[logBufferOffset, highestAppliedCommandIndex]`.
	 * @param logBufferOffset the index of the oldest record currently retained in the workspace log buffer.
	 * @param highestAppliedCommandIndex the index of the highest record applied to the state machine.
	 * @param maxCompactableRecords maximum count of applied records allowed before triggering compaction.
	 * @param retentionCount desired count of trailing applied records to retain after compaction.
	 * @return a non-negative retention count clamped to `maxCompactableRecords` when the compactable record count exceeds `maxCompactableRecords`, or [[NoCompaction]] otherwise. */
	def countBasedCompactionRetention(
		logBufferOffset: RecordIndex,
		highestAppliedCommandIndex: RecordIndex,
		maxCompactableRecords: Int,
		retentionCount: Int
	): Int = {
		// Add 1L to count the inclusive range [logBufferOffset, highestAppliedCommandIndex], avoiding the off-by-one that would allow maxCompactableRecords + 1 entries.
		val compactableRecordCount = highestAppliedCommandIndex - logBufferOffset + 1L
		if compactableRecordCount > maxCompactableRecords.toLong then retentionCount.min(maxCompactableRecords).max(0)
		else NoCompaction
	}
}
