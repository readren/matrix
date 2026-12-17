package readren.consensus

import protocol.*

import readren.common.*
import readren.common.Trace.Context

import scala.annotation.publicInBinary
import scala.util.control.NonFatal

/**
 * Component Definition Module (CDM) for consensus log persistence,
 * workspace management, and primary state operations.
 *
 * Requires [[ConsensusElectorateCdm]] for participant identification,
 * sequencer singleton access, and [[LogTermLookup]] contracts.
 */
trait ConsensusPrimaryStateCdm { this: ConsensusElectorateCdm =>

	//// PERSISTENCE SPI ////

	/** Specifies the unit of work that a consensus participant requires to manage its persistent state.
	 *
	 * == Ownership Invariant ==
	 * A [[Workspace]] is the sole owner of both its active snapshot ([[latestSnapshot]]) and every [[CommandRecord.command]] adopted via [[appendRecord]] or [[resetLog]].\
	 * Implementations must release associated resources (invoking [[discardClientCommand]] or the caller-supplied retirement callback for in-memory workspaces, or unlinking WAL/staging storage for durable workspaces) when entries are truncated via [[truncateSuffix]] or [[truncatePrefix]], replaced via [[resetLog]], or purged via [[release]].\
	 * For snapshots, [[resetLog]] and [[truncatePrefix]] must not close superseded [[SnapshotByteSource]] instances directly because post-persistence, borrow-aware retirement is managed by [[PrimaryState]]; conversely, [[release]] retains responsibility for closing the active [[latestSnapshot]] once deferred behind any active applier.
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
		 * Must never throw synchronously; operational failures must be returned as a failed [[sequencer.Capture]].\
		 * Design Note: A failure to save the workspace should restart the [[ConsensusParticipant]] as if it had crashed and lost all non-persistent variables. */
		def save(workspace: WS): sequencer.Capture[Unit]
	}

	//// REPORTING ////

	/** Report receptacle mutated during record fusion or snapshot replacement to communicate state updates. */
	trait FusionReport {
		/** True if records were appended to the local log buffer or the log was replaced by a snapshot. */
		var isFused: Boolean = false
		/** True if ownership of the incoming batch has been resolved (skipped prefix discarded and adopted suffix stored in the workspace). */
		var isBatchConsumed: Boolean = false
		/** True if the local [[Term]] was updated to match or exceed the provider's term. */
		var isTermUpdated: Boolean = false
		/** True if the local snapshot was updated and tail records were appended. */
		var isSnapshotUpdated: Boolean = false
	}

	//// PRIMARY STATE ////

	/** Zero-allocation no-op callback used when a workspace persistence operation needs no pre-propagation settlement hook. */
	private val NoOpSettled: () => Unit = () => ()

	/** A view of the participant’s current primary state (log, term, snapshot), and trivially derived state.
	 *
	 * == Causal Observation Invariant ==
	 * Accessing mutable state of the [[PrimaryState]] must occur either:
	 *  - Within an updater passed to the causal fence `advance` method. In this case, the call must occur before or during the completion of the [[sequencer.Capture]] returned by the updater; once that task has completed, the causal fence is closed and later calls are unsafe.
	 *  - Within a causally anchored consumer (i.e. consumers subscribed to the [[sequencer.Capture]] returned by either `advance` or `causalAnchor`). In this case, the call must occur synchronously during the consumer’s execution; it must not be deferred to code scheduled after the consumer has returned, since such deferred code would no longer be causally anchored.
	 * Direct observation of [[PrimaryState]] outside these mechanisms breaks causal consistency guarantees.
	 *
	 * == Causal Mutation Invariant ==
	 * Mutating the [[PrimaryState]] must be executed strictly within the safe temporal windows provided by the causal fence `advance` mechanism.
	 *
	 * @param workspace the underlying persistence unit holding term, vote, and log buffer.
	 * @param storage the persistence storage SPI used to persist workspace mutations.
	 * @param releaseWorkspace coordinates purging `workspace` safely once no command or snapshot applier is active.
	 * @param onSnapshotSourceRetired callback invoked on [[sequencer]] to retire a superseded [[SnapshotByteSource]] once replacement persistence settles.
	 * @param onClientCommandRetired callback invoked on [[sequencer]] to retire an evicted [[ClientCommand]] from [[Workspace.resetLog]] without discarding an actively borrowed command. */
	final class PrimaryState(
		@publicInBinary protected val workspace: WS,
		storage: Storage,
		releaseWorkspace: WS => sequencer.Capture[Unit] = _.release(),
		onSnapshotSourceRetired: SnapshotByteSource => Unit = _.close(),
		onClientCommandRetired: ClientCommand => Unit = discardClientCommand
	) extends LogTermLookup { thisPrimaryState =>

		/** The [[Term]] of this [[PrimaryState]]. Immutable after construction. */
		val currentTerm: Term = workspace.getCurrentTerm

		/** The participant id this participant voted for in [[currentTerm]]. */
		val votedFor: Maybe[ParticipantId] = workspace.getVotedFor

		/** Index of the first empty record in the log. Immutable after construction.
		 * This is trivially derived state. */
		val firstEmptyRecordIndex: RecordIndex = workspace.firstEmptyRecordIndex

		private var _indexOfLatestElectorateChange: RecordIndex = 0
		private var _maybeLatestElectorateChange: Maybe[ElectorateChange[ParticipantId]] = Maybe.empty

		{ // Constructor
			val offset = workspace.logBufferOffset
			var index = workspace.firstEmptyRecordIndex
			var record: Record | Null = null
			while index > offset && {
				index -= 1
				record = workspace.getRecordAt(index)
				!record.isInstanceOf[ElectorateChange[ParticipantId] @unchecked]
			} do ()
			record match {
				case cc: ElectorateChange[ParticipantId] @unchecked =>
					_indexOfLatestElectorateChange = index
					_maybeLatestElectorateChange = Maybe(cc)
				case _ =>
					if workspace.latestSnapshot.isDefined then {
						val snapshot = workspace.latestSnapshot.get
						_indexOfLatestElectorateChange = snapshot.latestElectorateChangeIndex
						_maybeLatestElectorateChange = Maybe(snapshot.latestElectorateChange)
					}
			}
		}

		/** @return the [[Record]] at the specified [[RecordIndex]].
		 * @note CAUTION: This method is not thread-safe. It must be called from within the [[sequencer]] thread.
		 * @throws java.lang.IndexOutOfBoundsException if the index is out of bounds.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		def getRecordAt(index: RecordIndex): Record = {
			if index >= logBufferOffset then workspace.getRecordAt(index)
			else latestSnapshot.fold(throw IndexOutOfBoundsException(s"Record at index $index is below lower bound 1.")) { snapshot =>
				if index == snapshot.latestElectorateChangeIndex then snapshot.latestElectorateChange
				else throw IndexOutOfBoundsException(s"Record at index $index is below logBufferOffset=$logBufferOffset and is not the latest electorate change.")
			}
		}

		/** @return the [[Term]] of the [[Record]] at the specified [[RecordIndex]].
		 * @note CAUTION: This method is not thread-safe. It must be called from within the [[sequencer]] thread.
		 * @throws java.lang.IndexOutOfBoundsException if the index is out of bounds.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		def getRecordTermAt(index: RecordIndex): Term = {
			if index >= logBufferOffset then getRecordAt(index).term
			else if index == 0 then PRE_INIT
			else latestSnapshot.fold(throw IndexOutOfBoundsException(s"Record's term at index $index is below lower bound zero.")) { snapshot =>
				if index == snapshot.latestElectorateChangeIndex then snapshot.latestElectorateChange.term
				else if index == snapshot.lastIncludedRecordIndex then snapshot.lastIncludedRecordTerm
				else throw IndexOutOfBoundsException(s"Record at index $index is below logBufferOffset=$logBufferOffset and is not the latest electorate change")
			}
		}

		/** @return the index of the last record included in the latest snapshot, or `0` if no snapshot exists.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		override def latestSnapshotLastIncludedRecordIndex: RecordIndex = {
			workspace.latestSnapshot.fold(0: RecordIndex)(_.lastIncludedRecordIndex)
		}

		/** @return the records in the log starting at `from` and up to `until` exclusive.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		inline def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
			workspace.getRecordsBetween(from, until)
		}

		/** @return the index of the oldest [[Record]] stored in the log buffer.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		inline def logBufferOffset: RecordIndex = workspace.logBufferOffset

		/** @return the index of the latest [[ElectorateChange]] record in the log or latest snapshot.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		inline def indexOfLatestElectorateChange: RecordIndex = _indexOfLatestElectorateChange

		/** @return the latest [[ElectorateChange]] in the log or latest snapshot, or [[Maybe.empty]] if none exists.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		inline def latestElectorateChange: Maybe[ElectorateChange[ParticipantId]] = _maybeLatestElectorateChange

		/** Updates the term in the workspace, clearing the vote if the term increased.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withTermUpdated(newTerm: Term)(using Trace.Context): sequencer.Capture[PrimaryState] = {
			if newTerm <= workspace.getCurrentTerm then sequencer.Keeper(thisPrimaryState)
			else {
				workspace.setTermAndVote(newTerm, Maybe.empty)
				saveWorkspace()
			}
		}

		/** Updates both the term and the voted candidate in the workspace.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withTermAndVoteUpdated(newTerm: Term, newVotedFor: Maybe[ParticipantId])(using Trace.Context): sequencer.Capture[PrimaryState] = {
			if newTerm < workspace.getCurrentTerm then sequencer.Keeper(thisPrimaryState)
			else if newTerm == workspace.getCurrentTerm && newVotedFor == workspace.getVotedFor then sequencer.Keeper(thisPrimaryState)
			else {
				workspace.setTermAndVote(newTerm, newVotedFor)
				saveWorkspace()
			}
		}

		/** Appends a single record to the log buffer, updating the term and clearing vote if term advanced.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withSingleRecordAppended(term: Term, record: Record)(using Trace.Context): sequencer.Capture[PrimaryState] = {
			if term > workspace.getCurrentTerm then workspace.setTermAndVote(term, Maybe.empty)
			else workspace.setCurrentTerm(term)
			workspace.appendRecord(record)
			saveWorkspace()
		}

		/** Tries to fuse the provided batch of [[Record]]s with the local log.
		 *
		 * Fusing occurs when the batch of records matches the local log up to `prevRecordIndex`, and either continues from there or overwrites conflicting uncommitted records.
		 *
		 * Design Notes:
		 *  - If the inquirer's term is greater than the local term, the local [[currentTerm]] is updated and the [[votedFor]] is cleared before attempting fusion.
		 *  - Suffix truncation only occurs if an existing record conflicts with a new record in the batch (i.e. same index, different term).
		 *  - If the batch extends the log without conflict, the new records are appended without truncating.
		 *  - Truncation never removes committed records because the leader's commit index is guaranteed to be consistent with all committed entries.
		 *
		 * @param term the [[Term]] of the provider of the batch of records.
		 * @param prevRecordIndex the index immediately before the first entry in the batch.
		 * @param prevRecordTerm the term of the entry immediately before the first entry in the batch.
		 * @param batch the [[Record]]s to fuse.
		 * @param commitIndex the participant's current commit watermark, preventing suffix truncation below committed records.
		 * @param reportReceptacle a [[FusionReport]] to be mutated by this method to communicate what happened during the update: The [[FusionReport.isFused]] is set if a record was fused; the [[FusionReport.isTermUpdated]] is set if the local term was updated.
		 * @return a [[Maybe]] containing either:
		 *  - a [[sequencer.Capture]] that yields the updated [[PrimaryState]] after successfully saving it in the [[Storage]];
		 *  - a failed [[sequencer.Capture]] if the saving failed;
		 *  - nothing ([[Maybe.empty]]) if either earlier [[Record]]s are needed, the term mismatches, or the batch fully predates the latest snapshot.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def tryFusingRecords(
			term: Term,
			prevRecordIndex: RecordIndex,
			prevRecordTerm: Term,
			batch: IArray[Record],
			commitIndex: RecordIndex,
			reportReceptacle: FusionReport
		)(using Trace.Context): Maybe[sequencer.Capture[PrimaryState]] = {
			var isMutated = false // memorizes if the workspace is mutated.

			// If the inquirer term is greater, update local term and clear vote
			if term > workspace.getCurrentTerm then {
				isMutated = true
				workspace.setTermAndVote(term, Maybe.empty)
				reportReceptacle.isTermUpdated = true
			}

			var indexInBatchOfFirstRecordToFuse: Int = 0
			// 1. Verify consistency assuming the Log Matching invariant holds.
			val isConsistent = {
				if prevRecordIndex >= thisPrimaryState.workspace.logBufferOffset then {
					prevRecordIndex < firstEmptyRecordIndex && prevRecordTerm == workspace.getRecordAt(prevRecordIndex).term
				} else {
					workspace.latestSnapshot.fold {
						prevRecordIndex == 0 && prevRecordTerm == PRE_INIT
					} { snapshot =>
						indexInBatchOfFirstRecordToFuse = (snapshot.lastIncludedRecordIndex - prevRecordIndex).toInt
						if indexInBatchOfFirstRecordToFuse == 0 then prevRecordTerm == snapshot.lastIncludedRecordTerm
						else if indexInBatchOfFirstRecordToFuse > batch.length then true
						else batch(indexInBatchOfFirstRecordToFuse - 1).term == snapshot.lastIncludedRecordTerm
					}
				}
			}

			if isConsistent then {
				reportReceptacle.isFused = true
				reportReceptacle.isBatchConsumed = true
				// Find the first index where the local log conflicts with the batch
				var readIndex = indexInBatchOfFirstRecordToFuse
				var compareIndex = prevRecordIndex + indexInBatchOfFirstRecordToFuse + 1
				while readIndex < batch.length && compareIndex < workspace.firstEmptyRecordIndex && {
					if workspace.getRecordAt(compareIndex).term == batch(readIndex).term then true
					else {
						isMutated = true
						workspace.truncateSuffix(compareIndex)
						false
					}
				} do {
					readIndex += 1
					compareIndex += 1
				}
				// Discard any skipped/duplicate batch prefix that will not be appended to the workspace, checking against reference aliasing at the matching log slot.
				val firstAdoptedBatchIndex = readIndex.min(batch.length)
				var skippedIndex = 0
				while skippedIndex < firstAdoptedBatchIndex do {
					batch(skippedIndex) match {
						case commandRecord: CommandRecord[ClientCommand] @unchecked =>
							val correspondingLogIndex = prevRecordIndex + skippedIndex + 1
							val isAliasedInWorkspace = correspondingLogIndex >= workspace.logBufferOffset && correspondingLogIndex < workspace.firstEmptyRecordIndex && (workspace.getRecordAt(correspondingLogIndex) match {
								case existing: CommandRecord[ClientCommand] @unchecked => existing.command eq commandRecord.command
								case _ => false
							})
							if !isAliasedInWorkspace then discardCommandQuietly(commandRecord.command)
						case _ => ()
					}
					skippedIndex += 1
				}
				// If the batch has records that are not in the local log, append them
				if readIndex < batch.length then {
					isMutated = true
					while {
						workspace.appendRecord(batch(readIndex))
						readIndex += 1
						readIndex < batch.length
					} do ()
				} else {
					if compareIndex <= commitIndex then compareIndex = commitIndex + 1
					// If the local log has records with lower terms than the inquirer's term that are not in the batch, truncate them.
					if term >= workspace.getCurrentTerm && compareIndex < workspace.firstEmptyRecordIndex && workspace.getRecordAt(compareIndex).term < term then {
						isMutated = true
						workspace.truncateSuffix(compareIndex)
					}
				}
			}

			if isMutated then Maybe(saveWorkspace()) else Maybe.empty
		}

		/** Truncates the log by replacing earlier records (up to and including the provided [[RecordIndex]]) with the provided snapshot.\
		 * The snapshot must be taken immediately after the last applied command of the removed records.\
		 * Any distinct previously stored [[SnapshotByteSource]] is retired via `onSnapshotSourceRetired` only after [[Storage.save]] settles.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withLogTruncated(term: Term, lastIncludedRecordIndex: RecordIndex, stateMachineSnapshot: SnapshotByteSource)(using Trace.Context): sequencer.Capture[PrimaryState] = {
			if term > workspace.getCurrentTerm then workspace.setTermAndVote(term, Maybe.empty)
			else workspace.setCurrentTerm(term)
			val lastIncludedRecordTerm = getRecordTermAt(lastIncludedRecordIndex)
			// Capture the displaced snapshot before truncatePrefix replaces workspace.latestSnapshot without closing it.
			val previousSnapshotSource = workspace.latestSnapshot.map(_.stateMachineSnapshot)

			val snapshot = if _indexOfLatestElectorateChange <= lastIncludedRecordIndex then {
				new SnapshotData[ParticipantId](lastIncludedRecordIndex, lastIncludedRecordTerm, _maybeLatestElectorateChange.get, _indexOfLatestElectorateChange, stateMachineSnapshot)
			} else {
				var relativeIndex = lastIncludedRecordIndex
				while relativeIndex >= workspace.logBufferOffset && !workspace.getRecordAt(relativeIndex).isInstanceOf[ElectorateChange[ParticipantId] @unchecked] do {
					relativeIndex -= 1
				}

				if relativeIndex >= workspace.logBufferOffset then {
					val cc = workspace.getRecordAt(relativeIndex).asInstanceOf[ElectorateChange[ParticipantId]]
					new SnapshotData[ParticipantId](lastIncludedRecordIndex, lastIncludedRecordTerm, cc, relativeIndex, stateMachineSnapshot)
				} else {
					val cc = workspace.latestSnapshot.get.latestElectorateChange
					val ccIndex = workspace.latestSnapshot.get.latestElectorateChangeIndex
					new SnapshotData[ParticipantId](lastIncludedRecordIndex, lastIncludedRecordTerm, cc, ccIndex, stateMachineSnapshot)
				}
			}

			workspace.truncatePrefix(snapshot)
			saveWorkspace(previousSnapshotSource, Maybe(stateMachineSnapshot))
		}

		/** Replaces the whole log with the provided snapshot followed by the provided records.\
		 * The snapshot must have been taken immediately after the last applied command of the removed records.\
		 * Any distinct previously stored [[SnapshotByteSource]] is retired via `onSnapshotSourceRetired` only after [[Storage.save]] settles, while `snapshot` itself is closed on save failure by deferred [[Workspace.release]].
		 * @param term the candidate term; updates the workspace term only when strictly greater than [[Workspace.getCurrentTerm]] so stale-term committed-prefix ingestion remains term-monotonic.
		 * @param snapshot the replacement [[SnapshotData]] to install as the new log baseline.
		 * @param tailRecords records following `snapshot` to append after reset.
		 * @param onSaveSettled optional callback invoked on [[sequencer]] when [[Storage.save]] settles (success or error), strictly before downstream [[PrimaryState]] observers run.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withLogReplaced(term: Term, snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], onSaveSettled: () => Unit = NoOpSettled)(using Trace.Context): sequencer.Capture[PrimaryState] = {
			// Capture the displaced snapshot before resetLog replaces workspace.latestSnapshot without closing it.
			val previousSnapshotSource = workspace.latestSnapshot.map(_.stateMachineSnapshot)
			workspace.resetLog(snapshot, tailRecords, onClientCommandRetired)
			if term > workspace.getCurrentTerm then workspace.setTermAndVote(term, Maybe.empty)
			saveWorkspace(previousSnapshotSource, Maybe(snapshot.stateMachineSnapshot), onSaveSettled)
		}

		/** Returns the [[SnapshotData]] stored by the last call to [[truncatePrefix]] or [[resetLog]], or [[Maybe.empty]] if none exists.
		 * @see [[PrimaryState]] for causal observation safety invariants. */
		inline def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = workspace.latestSnapshot

		/** Informs that this [[PrimaryState]]'s [[Workspace]] will not be referenced anymore and may be purged.
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		def withWorkspaceReleased(): sequencer.Capture[PrimaryState] = {
			releaseWorkspace(workspace)
			sequencer.Failed(new GracefullyReleased)
		}

		/** Quietly invokes [[discardClientCommand]] for `command`, logging and absorbing any non-fatal exception so record-fusion cleanup cannot disrupt consensus state transitions.
		 * @param command the [[ClientCommand]] whose host-managed resources should be released. */
		private def discardCommandQuietly(command: ClientCommand): Unit = {
			try discardClientCommand(command)
			catch {
				case NonFatal(e) => scribe.error(s"discardClientCommand threw unexpectedly for command $command:", e)
			}
		}

		/** Saves the [[Workspace]] of this [[PrimaryState]] in persistent storage, running `onSaveSettled` and snapshot/workspace cleanup before propagating the [[PrimaryState]] outcome.
		 * @param previousSnapshotSource snapshot source present in [[workspace]] before this mutation, if any.
		 * @param adoptedSnapshotSource replacement snapshot source introduced by this mutation, if any.
		 * @param onSaveSettled callback invoked when `storage.save` settles, strictly before downstream [[sequencer.CausalFence]] subscribers execute.
		 * @return the [[sequencer.Capture]] that yields the saved [[PrimaryState]].
		 * @see [[PrimaryState]] for causal mutation temporal safety invariants. */
		private def saveWorkspace(
			previousSnapshotSource: Maybe[SnapshotByteSource] = Maybe.empty,
			adoptedSnapshotSource: Maybe[SnapshotByteSource] = Maybe.empty,
			onSaveSettled: () => Unit = NoOpSettled
		)(using Trace.Context): sequencer.Capture[PrimaryState] = {
			new sequencer.Captor[PrimaryState] with sequencer.MonoObserver[Unit] { thisCaptor =>
				{ // Constructor
					storage.save(workspace).triggerSync(thisCaptor)
				}

				/** Completes persistence settlement hooks, retires any displaced snapshot source borrow-safely, and publishes the updated [[PrimaryState]]. */
				override def onSuccess(a: Unit): Unit = {
					// Run onSaveSettled strictly before captureSync so downstream CausalFence observers (such as handleAppendOutcome or reanchorAndContinue) see isLogReplacementInFlight cleared.
					onSaveSettled()
					if previousSnapshotSource.isDefined && !adoptedSnapshotSource.is(previousSnapshotSource.get) then {
						onSnapshotSourceRetired(previousSnapshotSource.get)
					}
					thisCaptor.captureSync(new PrimaryState(workspace, storage, releaseWorkspace, onSnapshotSourceRetired, onClientCommandRetired))
				}

				/** Runs settlement hooks, retires any orphaned prior snapshot, releases the workspace, and traps the [[sequencer.CausalFence]] on save failure. */
				override def onError(e: Throwable): Unit = {
					// Clear in-flight replacement state before trapping the fence.
					onSaveSettled()
					// resetLog/truncatePrefix replaced workspace.latestSnapshot with adoptedSnapshotSource without closing previousSnapshotSource, and trapSync below prevents StatefulRole.handleExit from running on the fence; retire the orphaned previousSnapshotSource borrow-safely while releaseWorkspace closes adoptedSnapshotSource.
					if previousSnapshotSource.isDefined && !adoptedSnapshotSource.is(previousSnapshotSource.get) then {
						onSnapshotSourceRetired(previousSnapshotSource.get)
					}
					releaseWorkspace(workspace)
					thisCaptor.trapSync(e)
				}
			}
		}

		override def toString: String = {
			s"PrimaryState(currentTerm=$currentTerm, votedFor=$votedFor, firstEmptyRecordIndex=$firstEmptyRecordIndex, indexOfTopElectorateChange=$indexOfLatestElectorateChange)"
		}
	}
}
