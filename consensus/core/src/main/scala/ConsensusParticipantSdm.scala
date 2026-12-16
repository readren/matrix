package readren.consensus

import protocol.*

import readren.common.*
import readren.common.Trace.Context
import readren.sequencer.*

import java.util
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.math.Ordering.Implicits.infixOrderingOps
import scala.reflect.ClassTag
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

object ConsensusParticipantSdm {
	final val assertionsEnabled: Boolean = classOf[ConsensusParticipantSdm].desiredAssertionStatus()
}


/**
 * A service definition module for the [[ConsensusParticipant]] service
 *
 * A "service definition module" is trait that encapsulates a concrete service class or trait, along with its required interfaces, configuration, and type abstractions.
 * The Sdm serves as a type-level namespace and structural container, enabling modular composition, dependency injection, and architectural clarity.
 * It typically includes:
 * - Abstract type members or parameters
 * - Required interfaces as nested traits or abstract methods
 * - Configuration as abstract vals
 * - A concrete service definition that depends on the above.
 *
 * This trait implements the [[Service Definition Module Pattern]], which serves multiple purposes:
 *
 * 1. **Type Parameter Container**: Defines abstract types (`ParticipantId`, `ClientCommand`) to eliminate the need for generic type parameters on the main service class.
 *
 * 2. **Cohesive Namespace**: Groups all consensus-related types, traits, and classes together in a single namespace,
 *    including response types, data structures, cluster interfaces, persistence abstractions, and the main service class.
 *
 * 3. **Configuration Interface**: Defines the required dependencies and configuration that implementations must provide,
 *    such as the sequencer, command application logic, and various timing parameters.
 *
 * 4. **Service Factory**: Provides the main [[ConsensusParticipant]] class that implements the consensus algorithm.
 *
 * This pattern enables a clean, type-safe API while avoiding the complexity of multiple generic type parameters
 * that would otherwise be needed for a service with many interrelated types.
 *
 * @see [[ConsensusParticipant]] for the main service implementation and detailed algorithm documentation
 * @define suppressSyntheticCompanionObject Suppresses the generation of the synthetic companion object. This dummy definition creates a name collision to prevent the compiler from generating a module for universal apply, thereby avoiding the bytecode overhead of a lazy-initialized nested module. By requiring a [[Nothing]] parameter, this method is made uncallable, ensuring any inadvertent use is caught at compile-time.
 */
trait ConsensusParticipantSdm extends ConsensusWireTypesCdm with ConsensusClusterBridgeCdm with ConsensusElectorateCdm with ConsensusPrimaryStateCdm { thisModule =>

	import ConsensusParticipantSdm.*

	/** The type of [[Workspace]] implementation. */
	type WS <: Workspace

	//// CONFIGURATION

	val MAX_RECURSION_DEPTH: Int = 20
	val MAX_PERMIT_QUIESCENCE_RETRIES: Int = 9

	/** Maximum number of inflight [[ClusterBridge.appendRecords]] calls.
	 * Must be greater than zero. */
	val maxInFlightAppendsPerPeer = 2

	/** Maximum number of retries done by the retirement driver of a ghost leader when the active electorate is an empty [[SoleElectorate]]. */
	def retiringParticipantMaxRetriesUnderEmptyElectorate: Int = 9

	/** Maximum number of log entries to retain before triggering compaction.
	 * Once the log exceeds this size and the commitIndex is sufficiently advanced, entries up to the highest applied command index are discarded and a snapshot is taken. */
	val logCompactionThreshold: Int = 1000

	/** Determines how many records to retain in the log when a compaction is fired. */
	def logRetentionAfterSnapshot: Int = 10

	//// STATE MACHINE

	/** Describes the interface that a [[ConsensusParticipant]] relies on to interact with the state machine. */
	trait StateMachine {
		/** Applies the given [[ClientCommand]] to the state machine.\
		 * The state machine borrows `command` strictly for the lifetime of the returned [[sequencer.Capture]].\
		 * Because [[Workspace]] retains the command for replication to lagging peers and recovery replay, implementations must neither close resources inside `command` nor retain references to embedded [[readren.common.ByteSource]] handles after the returned [[sequencer.Capture]] completes (symmetric with [[installSnapshot]]).
		 * @return a [[sequencer.Capture]] that yields the [[StateMachineResponse]]. */
		def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse]

		/** Returns a [[sequencer.Task]] that yields the [[RecordIndex]] most recently passed to [[applyClientCommand]] whose corresponding [[sequencer.Capture]] is completed.\
		 * If the implementation cannot determine this index or prefers to relay on the [[Workspace]]'s log, it should return zero. That instructs the [[ConsensusParticipant]] to install the [[Workspace]]'s latest snapshot and replay all the commands in its log.\
		 * This method is invoked only during recovery after restarts or persistence failures.
		 */
		def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex]

		/** Creates a snapshot of the state machine state at the moment of the call.\
		 * The implementation should support calls to [[StateMachine.applyClientCommand]] while this method is running, keeping the result invariant.\
		 * This method is called when the log exceeds the compaction threshold and all entries up to the highest applied command index have been applied.\
		 * @return a [[sequencer.Capture]] that yields the serialized state machine state. */
		def takeSnapshot(): sequencer.Capture[SnapshotByteSource]

		/** Installs a snapshot received from the leader, replacing the current state machine state.\
		 * Implementations act strictly as a borrower of `data` for the lifetime of the returned [[sequencer.Capture]]: they must close any reader or channel they open, complete all reads before fulfilling the returned [[sequencer.Capture]], and never invoke `data.close()` (symmetric with [[applyClientCommand]]).
		 * @param data the serialized state machine state.
		 * @return a [[sequencer.Capture]] that completes when the snapshot has been installed. */
		def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit]
	}

	//// NOTIFICATIONS

	trait NotificationListener {
		def onStarting(previous: RoleOrdinal): Unit

		def onStarted(previous: RoleOrdinal, term: Term, initialElectorateChange: ElectorateChange[ParticipantId], isSeed: Boolean): Unit

		def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit

		def onJoining(previous: RoleOrdinal): Unit

		def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit

		def onBecameCandidate(previous: RoleOrdinal, term: Term): Unit

		def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit

		def onBecameLeader(previous: RoleOrdinal, term: Term): Unit

		def onAbdicating(term: Term): Unit

		def onRetiring(previous: RoleOrdinal, term: Term): Unit

		def onRoleLeft(left: RoleOrdinal, term: Term): Unit

		def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit

		/** Called whenever a [[CommandRecord]] is applied to the [[StateMachine]]. */
		def onCommandApplied(appliedCommandIndex: RecordIndex, appliedCommandTerm: Term): Unit

		def onActiveElectorateChanged(currentRole: RoleOrdinal, currentTerm: Term, electorateChangeIndex: RecordIndex, electorateChange: ElectorateChange[ParticipantId]): Unit
	}

	/** A convenience [[NotificationListener]] implementation with no-op methods.\
	 * Extend this class and override only the methods you need. */
	open class DefaultNotificationListener extends NotificationListener {
		override def onStarting(previous: RoleOrdinal): Unit = ()

		override def onStarted(previous: RoleOrdinal, term: Term, initialElectorateChange: ElectorateChange[ParticipantId], isSeed: Boolean): Unit = ()

		override def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit = ()

		override def onJoining(previous: RoleOrdinal): Unit = ()

		override def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit = ()

		override def onBecameCandidate(previous: RoleOrdinal, term: Term): Unit = ()

		override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit = ()

		override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = ()

		override def onAbdicating(term: Term): Unit = ()

		override def onRetiring(previous: RoleOrdinal, term: Term): Unit = ()

		override def onRoleLeft(left: RoleOrdinal, term: Term): Unit = ()

		override def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit = ()

		override def onCommandApplied(appliedCommandIndex: RecordIndex, appliedCommandTerm: Term): Unit = ()

		override def onActiveElectorateChanged(currentRole: RoleOrdinal, currentTerm: Term, electorateChangeIndex: RecordIndex, electorateChange: ElectorateChange[ParticipantId]): Unit = ()
	}

	private inline def checkWithin(): Unit = {
		if ConsensusParticipantSdm.assertionsEnabled && !isInSequence then throw new AssertionError(Doer.checkWithinMsg(sequencer))
	}



	//// PARTICIPANT'S CONSENSUS SERVICE ////

	/**
	 * A service of consensus for managing a replicated log with other participants in a distributed system.
	 *
	 * This service algorithm enables multiple participants (typically hosted on different nodes) to reach agreement on values.
	 * Once consensus is reached on a value, that decision becomes final and irreversible.
	 *
	 * Like Raft, this consensus algorithm relies on strong leadership and makes progress when a majority of participants are available. The algorithm is based on the following core principles:
	 *
	 * - Each participant has a unique identifier.
	 * - Each participant operates in one of several behavioral states depending on his role: starting, isolated, candidate, follower, leader, or quiesced.
	 * - The system makes progress when a leader is elected and can replicate client commands to a majority of participants.
	 * - Only the leader accepts and processes client commands.
	 * - Time is divided into terms, with each term beginning with a leader election.
	 * - Each participant maintains a persistent log that stores client commands along with the term in which they were appended.
	 * - Each participant tracks a commit index representing the highest log entry known to be committed.
	 * - The leader maintains replication state for each follower, tracking the next record to send and the highest replicated record index.
	 *
	 * The key innovation of this algorithm is its deterministic election process, which differs from Raft in several ways:
	 *
	 * - No heartbeat mechanism: Elections are triggered by client fallback requests rather than periodic timeouts. Fallback requests are those that are a retry of a previous request sent to a different participant.
	 * - Deterministic candidate selection: All participants choose the same leader candidate when they have identical knowledge
	 *   of cluster state, even with partial information about other participants
	 * - Leader selection criteria (in order of precedence): highest current term, has leading role or not, participates in elections or not, highest commit-index term, highest commit-index, and lexicographically the smallest participant ID.
	 *
	 * The election process works as follows:
	 *
	 * - Elections are triggered when a client request is received by a participant in isolated or candidate state, or a follower if the request is marked with the "isFallback" flag.
	 * - The initiating participant queries other participants with "how are you" questions to update its role and view of the cluster state.
	 * - These queries include a flag indicating that "a leader may be missing" to prompt followers to update their own views and roles.
	 * - When a participant receives a "how are you" query, it responds with its current state information.
	 * - Participants in "isolated" or "candidate" also update their view of the cluster state and their role by querying other participants. Followers do the same but only if the query is tagged with "a leader may be missing".
	 * - A participant becomes leader if either:
	 *   - It receives responses from all participants (which means it has all the information necessary to unambiguously determine the leader without asking vor votes) and based on those responses the leader-selection-criteria points it as the chosen leader.
	 *   - It receives responses from a majority of participants and, when asked for their vote, all of them vote for it. Note that votes are requested only when a participant is not reachable.
	 * - The term number is incremented by the newly elected leader. The other participants notice about the new term when they receive an "append log records" request.
	 *
	 * Invariants:
	 * - Election Safety: at most one leader can be elected in a given term. §5.2
	 * - Leader Append-Only: a leader never overwrites or deletes entries in its log; it only appends new entries. §5.3
	 * - Log Matching: if two logs contain an entry with the same index and term, then the logs are identical in all entries up through the given index. §5.3
	 * - Leader Completeness: if a log entry is committed in a given term, then that entry will be present in the logs of the leaders for all higher-numbered terms. §5.4
	 * - State Machine Safety: if a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index. §5.4.3
	 *
	 * Design notes:
	 * - Only one [[ConsensusParticipant]] instance should exist per participant in the cluster.
	 * - All state mutations must occur within the sequencer thread to ensure consistency.
	 * @param maybeInitialParticipants The initial cluster participants if this node is starting as a seed node with an empty log; otherwise [[readren.common.Maybe.empty]] for dynamic joiners.
	 * @param initialListeners The listeners to notify of events.
	 */
	final class ConsensusParticipant(
		clusterBridge: ClusterBridge,
		storage: Storage,
		machine: StateMachine,
		val maybeInitialParticipants: Maybe[Set[ParticipantId]] = Maybe.empty,
		initialListeners: Iterable[NotificationListener] = Iterable.empty
	) { thisConsensusParticipant =>

		def this(clusterBridge: ClusterBridge, storage: Storage, machine: StateMachine, initialListeners: Iterable[NotificationListener]) = {
			this(clusterBridge, storage, machine, Maybe.empty, initialListeners)
		}

		import clusterBridge.*

		/** A [[sequencer.Capture]] of an [[AppendResult]] paired with its appendSerial. */
		private type AppendRequest = sequencer.Capture[(Int, AppendResult)]

		/** A code that identifies the kind of [[AppendResult]]. Positive values indicate that the replier is responsive and, therefore, any scheduled retry must be cancelled. */
		private type AppendOutcome = Int
		private inline val AO_SUCCESS = 1
		private inline val AO_NEEDS_EARLIER_RECORDS = 2
		private inline val AO_IS_RETIRING = 3
		private inline val AO_IS_QUIESCED = 4
		private inline val AO_IS_UNREACHABLE = -1
		private inline val AO_STALE = -2

		/** Decorates persistence storage so failures during [[Storage.save]] transition this participant to [[Quiesced]]. */
		private val coordinatingStorage: Storage = new Storage {
			/** Pre-allocated no-op success consumer for [[sequencer.Capture.andThen]] to avoid per-save closure allocations. */
			private val ignoreUnit: Unit => Unit = _ => ()

			/** Transitions this participant to [[Quiesced]] when persistence fails, invoked on [[sequencer]] by both failed captures and synchronous [[Storage.save]] throws. */
			private val onSaveFailure: Throwable => Unit = e => {
				Trace.init(() => s"$boundParticipantId: onStorageSaveFailure") {
					Trace.error(s"$boundParticipantId: Unexpected error while saving the workspace. This participant's consensus service is unable to continue following the leader and will quiesce.", e)
					become(Quiesced(Failure(e)))
				}
			}

			/** Invokes [[Storage.load]] while converting synchronous non-fatal throws into a failed [[sequencer.Capture]]. */
			override def load: sequencer.Capture[WS] = {
				try storage.load
				catch {
					case NonFatal(e) => sequencer.Failed(e)
				}
			}

			/** Invokes [[Storage.save]] while converting synchronous non-fatal throws via [[onSaveFailure]] into a failed [[sequencer.Capture]].
			 * @param workspace the mutated [[Workspace]] to persist.
			 * @return a [[sequencer.Capture]] completing when persistence finishes or failing with the persistence error. */
			override def save(workspace: WS): sequencer.Capture[Unit] = {
				// Separate obtaining the Capture from subscribing with andThen so synchronous Storage.save throws invoke onSaveFailure once and return Failed(e) for PrimaryState.saveWorkspace.
				val saveCapture =
					try storage.save(workspace)
					catch {
						case NonFatal(e) =>
							onSaveFailure(e)
							return sequencer.Failed(e)
					}
				saveCapture.andThen(ignoreUnit, onSaveFailure)
			}
		}

		/** The index of the highest entry known to be committed according to this participant.
		 * A log record is committed once the leader that created the record has replicated it on a majority of the participants.
		 * This also commits all preceding records in the leader’s log, including records created by previous leaders.
		 * CAUTION: This variable depends on the [[PrimaryState]] (as well as external states); mutations to the [[PrimaryState]] modify its value. To ensure deterministic causal ordering relative to these mutations, a [[StatefulRole]] must only access this variable within consumers synchronously subscribed to the [[sequencer.Capture]] returned by [[sequencer.CausalFence.causalAnchor]] or [[sequencer.CausalFence.advance]]-like methods on the [[StatefulRole.primaryStateFence]]. This ensures the variable is read in synchronization with the specific PrimaryState mutation it depends on. */
		private var commitIndex: RecordIndex = 0

		/** The index of the [[CommandRecord]] with the highest index whose command was successfully applied to the [[StateMachine]] of this [[ConsensusParticipant]].
		 * CAUTION: This variable depends on the [[PrimaryState]] (as well as external states); mutations to the [[PrimaryState]] modify its value. To ensure deterministic causal ordering relative to these mutations, a [[StatefulRole]] must only access this variable within consumers synchronously subscribed to the [[sequencer.Capture]] returned by [[sequencer.CausalFence.causalAnchor]] or [[sequencer.CausalFence.advance]]-like methods on the [[StatefulRole.primaryStateFence]]. This ensures the variable is read in synchronization with the specific PrimaryState mutation it depends on. */
		private var highestAppliedCommandIndex: RecordIndex = 0

		/** Tracks the asynchronous [[Workspace.release]] invocation so [[StatefulRole.handleExit]] awaits both the primary-state fence and any deferred command-applier settle before completing [[workspaceReleaseCompletion]]. */
		private var pendingWorkspaceReleaseCapture: sequencer.Capture[Unit] = sequencer.Capture_unit

		/** Releases `ws` immediately when [[decoupledCommandsApplierCompletion]] is already settled, or defers [[Workspace.release]] until the active command applier finishes, recording the resulting capture in [[pendingWorkspaceReleaseCapture]]. */
		private val releaseWorkspaceCallback: WS => sequencer.Capture[Unit] = ws => {
			val releaseCapture: sequencer.Capture[Unit] = {
				if decoupledCommandsApplierCompletion.isCompleted then ws.release()
				else {
					decoupledCommandsApplierCompletion.transformWith(new sequencer.MonoTransformer[Unit, sequencer.Capture[Unit]] {
						override def mapSuccess(a: Unit): sequencer.Capture[Unit] = ws.release()
						override def mapError(e: Throwable): sequencer.Capture[Unit] = ws.release()
					})
				}
			}
			pendingWorkspaceReleaseCapture = releaseCapture
			releaseCapture
		}

		/** Quietly invokes [[discardClientCommand]] for a single [[ClientCommand]] without letting non-fatal user exceptions disrupt consensus transitions.
		 * @param command the [[ClientCommand]] whose host-managed resources should be released. */
		private def discardCommandQuietly(command: ClientCommand): Unit = {
			try discardClientCommand(command)
			catch {
				case NonFatal(e) => scribe.error(s"$boundParticipantId: discardClientCommand threw unexpectedly for command $command:", e)
			}
		}

		/** Quietly invokes [[discardClientCommand]] for every [[CommandRecord]] contained in `records`.
		 * @param records the log records whose command payloads should be released. */
		private def discardCommandRecordsQuietly(records: IArray[Record]): Unit = {
			var i = 0
			while i < records.length do {
				records(i) match {
					case commandRecord: CommandRecord[ClientCommand] @unchecked => discardCommandQuietly(commandRecord.command)
					case _ => ()
				}
				i += 1
			}
		}

		/** The current role of this [[ConsensusParticipant]].
		 * @note The [[currentRole]] state is neither entirely derived from the [[PrimaryState]] nor orthogonal to it. They are interrelated.
		 * CAUTION: [[PrimaryState]] mutations depend on the value of this variable. Therefore, this variable value must be in sync with the [[PrimaryState]] by means of the [[StatefulRole.primaryStateFence]] game changing invariant. */
		private var currentRole: Role = new Starting

		/** Used to chain onto prior release covenants to ensure all previous workspace releases complete before advancing the [[PrimaryState]], guaranteeing a single observable completion handle for quiescence and disposal. */
		private var workspaceReleaseCompletion: sequencer.Capture[Unit] = sequencer.Keeper(())

		/** Memorizes the latest [[Electorate]] derived by the [[StatefulRole.deriveElectorateFrom]] method.\
		 * It is initialized by [[Starting.handleEnter]] with a synthetic [[JointElectorate]] before transitioning to a [[StatefulRole]] and stays defined as long as the [[currentRole]] is stateful.\
		 * CAUTION: This variable depends on the [[PrimaryState]]; mutations to the [[PrimaryState]] modify its value. To ensure deterministic causal ordering relative to these mutations, a [[StatefulRole]] must only access this variable within consumers synchronously subscribed to the [[sequencer.Capture]] returned by [[sequencer.CausalFence.causalAnchor]] or [[sequencer.CausalFence.advance]]-like methods on the [[StatefulRole.primaryStateFence]]. This ensures the variable is read in synchronization with the specific PrimaryState mutation it depends on. */
		private var latestDerivedElectorate: Maybe[Electorate] = Maybe.empty

		/** Memory where the [[Role.onQuiescencePermitted]] method stores the [[ParticipantId]] of the last quiescence grantor. */
		private var quiescenceGrantor: Maybe[ParticipantId] = Maybe.empty
		/** Memory where the [[Role.onQuiescencePermitted]] method stores the [[RecordIndex]] of the [[SoleElectorateChange]] with highest index for which quiescence was authorized to me. */
		private var indexOfSecUpToWhichIHavePermissionToQuiesce: RecordIndex = 0

		/** Stores the last [[StateInfo]] instance returned by [[Role.syncLocalStateInfo]]
		 * CAUTION: This variable depends on the [[PrimaryState]] (as well as external states); mutations to the [[PrimaryState]] modify its value. To ensure deterministic causal ordering relative to these mutations, a [[StatefulRole]] must only access this variable within consumers synchronously subscribed to the [[sequencer.Capture]] returned by [[sequencer.CausalFence.causalAnchor]] or [[sequencer.CausalFence.advance]]-like methods on the [[StatefulRole.primaryStateFence]]. This ensures the variable is read in synchronization with the specific PrimaryState mutation it depends on. */
		private var stateInfoExposedInLastInteraction: StateInfo = StateInfo(PRE_INIT, ER_NONE, PRE_INIT, 0, PRE_INIT, 0)


		/** Single-flight completion handle for the active decoupled command/snapshot application run; does not block [[StatefulRole.onInstallSnapshot]] persistence. */
		private var decoupledCommandsApplierCompletion: sequencer.Capture[Unit] = sequencer.Capture_unit

		/** True while [[PrimaryState.withLogReplaced]] has mutated the live [[Workspace]] and is awaiting [[Storage.save]] settlement.\
		 * Observed by [[DecoupledApplierRun]] to avoid reading replaced log entries or adopting an unpersisted snapshot before persistence settles. */
		private var isLogReplacementInFlight: Boolean = false

		/** Pre-allocated settlement callback passed to [[PrimaryState.withLogReplaced]] to clear [[isLogReplacementInFlight]] strictly before downstream [[sequencer.CausalFence]] observers run. */
		private val clearLogReplacementInFlight: () => Unit = () => isLogReplacementInFlight = false

		/** Snapshot byte source currently borrowed by an active [[StateMachine.installSnapshot]] execution, if any. */
		private var borrowedSnapshotSource: Maybe[SnapshotByteSource] = Maybe.empty

		/** True when [[retireSnapshotSource]] was requested while [[borrowedSnapshotSource]] was actively borrowed, deferring `close()` until [[endSnapshotBorrow]]. */
		private var isBorrowedSnapshotRetired: Boolean = false

		/** Client command currently borrowed by an active [[StateMachine.applyClientCommand]] execution, if any. */
		private var borrowedClientCommand: Maybe[ClientCommand] = Maybe.empty

		/** True when [[retireClientCommand]] was requested by [[Workspace.resetLog]] while [[borrowedClientCommand]] was actively borrowed, deferring [[discardClientCommand]] until [[endClientCommandBorrow]]. */
		private var isBorrowedClientCommandRetired: Boolean = false

		/** Completion handle tracking an active [[StateMachine.takeSnapshot]] call so [[StateMachine.installSnapshot]] never runs concurrently with it. */
		private var inFlightTakeSnapshotCompletion: sequencer.Capture[Unit] = sequencer.Capture_unit

		/** Marks `snapshotSource` as actively borrowed by [[StateMachine.installSnapshot]] on [[sequencer]].
		 * @param snapshotSource the [[SnapshotByteSource]] passed to [[StateMachine.installSnapshot]]. */
		private def beginSnapshotBorrow(snapshotSource: SnapshotByteSource): Unit = {
			checkWithin()
			// Single-flight applier invariant forbids overlapping StateMachine.installSnapshot calls.
			assert(borrowedSnapshotSource.isEmpty, "Concurrent StateMachine.installSnapshot borrow attempted.")
			borrowedSnapshotSource = Maybe(snapshotSource)
			isBorrowedSnapshotRetired = false
		}

		/** Retires a displaced [[SnapshotByteSource]] after persistence settles, deferring closure until [[endSnapshotBorrow]] if currently borrowed by [[StateMachine.installSnapshot]]. */
		private val retireSnapshotSource: SnapshotByteSource => Unit = snapshotSource => {
			checkWithin()
			// Pointer identity distinguishes the single active borrower from superseded intermediate snapshots.
			if borrowedSnapshotSource.is(snapshotSource) then isBorrowedSnapshotRetired = true
			else snapshotSource.close()
		}

		/** Ends the active [[StateMachine.installSnapshot]] borrow of `snapshotSource`, closing it immediately if [[retireSnapshotSource]] was invoked during the borrow.
		 * @param snapshotSource the [[SnapshotByteSource]] whose borrow has ended. */
		private def endSnapshotBorrow(snapshotSource: SnapshotByteSource): Unit = {
			checkWithin()
			assert(borrowedSnapshotSource.is(snapshotSource), "Mismatched endSnapshotBorrow.")
			// Read retirement flag before clearing borrow state because retireSnapshotSource may have flipped it while installSnapshot was pending.
			val shouldClose = isBorrowedSnapshotRetired
			borrowedSnapshotSource = Maybe.empty
			isBorrowedSnapshotRetired = false
			if shouldClose then snapshotSource.close()
		}

		/** Marks `command` as actively borrowed by [[StateMachine.applyClientCommand]] on [[sequencer]].
		 * @param command the [[ClientCommand]] passed to [[StateMachine.applyClientCommand]]. */
		private def beginClientCommandBorrow(command: ClientCommand): Unit = {
			checkWithin()
			// Single-flight applier invariant forbids overlapping StateMachine.applyClientCommand calls.
			assert(borrowedClientCommand.isEmpty, "Concurrent StateMachine.applyClientCommand borrow attempted.")
			borrowedClientCommand = Maybe(command)
			isBorrowedClientCommandRetired = false
		}

		/** Retires an evicted [[ClientCommand]] from [[Workspace.resetLog]], deferring [[discardClientCommand]] until [[endClientCommandBorrow]] if currently borrowed by [[StateMachine.applyClientCommand]]. */
		private val retireClientCommand: ClientCommand => Unit = command => {
			checkWithin()
			// Pointer identity protects the single actively borrowed command while all non-borrowed evicted commands discard immediately.
			if borrowedClientCommand.is(command) then isBorrowedClientCommandRetired = true
			else discardCommandQuietly(command)
		}

		/** Ends the active [[StateMachine.applyClientCommand]] borrow of `command`, discarding it if [[retireClientCommand]] was invoked during the borrow.
		 * @param command the [[ClientCommand]] whose borrow has ended. */
		private def endClientCommandBorrow(command: ClientCommand): Unit = {
			checkWithin()
			assert(borrowedClientCommand.is(command), "Mismatched endClientCommandBorrow.")
			// Read retirement flag before clearing borrow state because Workspace.resetLog may have invoked retireClientCommand while applyClientCommand was pending.
			val shouldDiscard = isBorrowedClientCommandRetired
			borrowedClientCommand = Maybe.empty
			isBorrowedClientCommandRetired = false
			if shouldDiscard then discardCommandQuietly(command)
		}

		private val notificationListeners: java.util.WeakHashMap[NotificationListener, None.type] = new util.WeakHashMap()

		/** The serial number of the last execution of [[StatefulRole.updateRole]]. */
		private var serialOfLastUpdateRoleExecution = 0
		private var incumbentUpdateRoleSerial = serialOfLastUpdateRoleExecution
		private var myStateInfoAtLastUpdateRoleStart: StateInfo = stateInfoExposedInLastInteraction
		private val updateRoleCoalescing = new ResultIncrementalCoalescing[Unit, sequencer.type](sequencer)

		private val coalescedHowAreYou = CoalescedQuery[(otherParticipantId: ParticipantId, stateInfo: StateInfo), StateInfo, sequencer.type](sequencer)(params =>
			params.otherParticipantId.howAreYou(params.stateInfo)
		)

		private val entryPointDelegate: ParticipantInboundPort = new ParticipantInboundPort {
			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] = {
				Trace.init(() => s"$boundParticipantId: onCommandFromClient") {
					checkWithin()
					currentRole.onCommandFromClient(command, attemptFlag).recover { e =>
						if !e.isInstanceOf[GracefullyReleased] then scribe.error(s"$boundParticipantId: Unexpected error processing client command: $command", e)
						val nextAttemptFlag = if attemptFlag == REDIRECTED then LEADERSHIP_VACATED else attemptFlag
						Maybe(Unable(nextAttemptFlag, clusterBridge.getOtherProbableParticipants))
					}
				}
			}

			override def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[StateInfo] =
				Trace.init(() => s"$boundParticipantId: onHowAreYou") {
					checkWithin()
					currentRole.onHowAreYou(inquirerId, inquirerInfo).recover {
						case _: GracefullyReleased => Maybe(currentRole.syncStatelessStateInfo())
						case _ => Maybe.empty
					}
				}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] =
				Trace.init(() => s"$boundParticipantId: onRequestBallot") {
					checkWithin()
					currentRole.onRequestBallot(inquirerId, inquirerInfo).recover {
						case _: GracefullyReleased =>
							val info = currentRole.syncStatelessStateInfo()
							Maybe(currentRole.blankBallot(info.currentTerm))
						case _ => Maybe.empty
					}
				}

			override def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] =
				Trace.init(() => s"$boundParticipantId: onAppendRecords") {
					checkWithin()
					currentRole.onAppendRecords(inquirerId, inquirerTerm, prevRecordIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit)
				}

			override def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] =
				Trace.init(() => s"$boundParticipantId: onInstallSnapshot") {
					checkWithin()
					currentRole.onInstallSnapshot(inquirerId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit)
				}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId]): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				Trace.init(() => s"$boundParticipantId: requestElectorateChange-$requestId") {
					checkWithin()
					handleElectorateChangeRequest(requestId, desiredParticipants)
				}
			}

			override def onQuiescencePermitted(grantorId: ParticipantId, indexOfGrantedSec: RecordIndex): Unit =
				Trace.init(() => s"$boundParticipantId: onQuiescencePermitted") {
					checkWithin()
					currentRole.onQuiescencePermitted(grantorId, indexOfGrantedSec)
				}
		}

		/** Dispatches an administrative electorate-change request to the active role and recovers [[GracefullyReleased]] according to the role settled after workspace release.\
		 * Exists because [[StatefulRole.handleExit]] releases `primaryStateFence` with [[GracefullyReleased]] whenever exiting into any non-[[StatefulRole]]—including [[Retiring]] as well as [[Quiesced]]. Unconditionally mapping [[GracefullyReleased]] to `Stopped` would drop [[Retiring.probableNewElectorateMembers]] routing hints during concurrent exclusions and break re-inclusion into [[Starting]].
		 * @param requestId unique administrative identifier of the electorate reconfiguration request.
		 * @param desiredParticipants complete desired participant set for the target electorate.
		 * @return a [[sequencer.Capture]] completing with the role-accurate [[ElectorateChangeResponse]]. */
		private def handleElectorateChangeRequest(
			requestId: ElectorateChangeRequestId,
			desiredParticipants: Set[ParticipantId]
		)(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
			val dispatchedRole = currentRole
			val recoverRoleTransition: Throwable => Maybe[sequencer.Capture[ElectorateChangeResponse[ParticipantId]]] = {
				case _: GracefullyReleased =>
					// become() sets currentRole before StatefulRole.handleExit() enqueues withWorkspaceReleased(), so currentRole already reflects the post-exit role when GracefullyReleased arrives.
					currentRole match {
						case retiring: Retiring =>
							// Return Excluded with successor electorate hints rather than Stopped so clients learn the live cluster and never confuse a retiring node with a quiesced one.
							Maybe(sequencer.Keeper(ElectorateChangeResponse.Excluded(retiring.probableNewElectorateMembers)))
						case _: Quiesced =>
							Maybe(sequencer.Keeper(ElectorateChangeResponse.Stopped()))
						case nextRole if nextRole ne dispatchedRole =>
							// Handle concurrent re-inclusion (StatefulRole -> Retiring -> Starting/fresh StatefulRole) while the old fence's release was queued behind persistence.
							Maybe(handleElectorateChangeRequest(requestId, desiredParticipants))
						case _ =>
							// Defensive guard against infinite recursion if GracefullyReleased ever arose without replacing dispatchedRole.
							Maybe.empty
					}
				case _ => Maybe.empty
			}
			dispatchedRole.requestElectorateChange(requestId, desiredParticipants).recoverWith(recoverRoleTransition)
		}

		{ // Constructor
			initialListeners.foreach(notificationListeners.put(_, None))
			clusterBridge.setBound(entryPointDelegate)
			Trace.init(() => s"$boundParticipantId: Ctor") {
				currentRole.handleEnter(currentRole)
			}
		}

		/** @return the ordinal of the current behavior. */
		def getRoleOrdinal: RoleOrdinal = currentRole.ordinal

		/** Returns diagnostic information for this participant's current role.
		 *
		 * @note CAUTION: The returned snapshot reflects the state of the active role.
		 * To guarantee causal consistency, this method should only be invoked when
		 * the participant's sequencer runnable queue is empty. */
		def inspectRole: RoleDiagnostic = currentRole.diagnosticInfo

		/** @return a [[sequencer.Task]] that quiesces this [[ConsensusParticipant]] instance. */
		def quiesce(): sequencer.Capture[Unit] = {
			Trace.init(() => s"$boundParticipantId: quiesces") {
				sequencer.Capture_defer { () =>
					val quiesced = Quiesced(Success("This ConsensusParticipant instance was forcefully quiesced."))
					become(quiesced).asInstanceOf[Quiesced].completed
				}
			}
		}

		/** Quiesces and disposes this [[ConsensusParticipant]] instance.
		 * @return a capturer of completion. */
		def dispose(): sequencer.Capture[Unit] = {
			quiesce().andThen(
				_ => {
					notificationListeners.clear()
					clusterBridge.removeBound()
				},
				error => scribe.error(s"The dispose of $boundParticipantId failed.", error)
			)
		}

		/** Synchronously transitions this [[ConsensusParticipant]]'s [[Role]] to the provided one if defined. */
		private def become(maybeNewRole: Maybe[Role])(using Trace.Context): Role = Trace.step("become") {
			checkWithin()
			maybeNewRole.foreach { newRole =>
				val previousRole = currentRole
				currentRole = newRole
				previousRole.handleExit()
				notifyListeners(_.onRoleLeft(previousRole.ordinal, previousRole.getCommittedTerm))
				newRole.handleEnter(previousRole)
			}
			currentRole
		}

		//// ROLE ////

		/**
		 * Abstract base class for the consensus participant behaviors at each role.
		 *
		 * Each subtype represents a different role in the consensus algorithm and implements the message handling logic specific to that role.
		 * Roles can transition to other roles based on received messages and internal logic.
		 *
		 * It also implements behavior that is common to the [[STARTING]] and [[QUIESCED]] roles.
		 *
		 * All [[Role]] methods are executed within the sequencer thread to ensure thread safety.
		 */
		private sealed abstract class Role { thisRole =>
			/** Handles a client command submission while this participant is in this [[Role]].
			 * @param command the [[ClientCommand]] submitted by the client.
			 * @param attemptFlag tracks whether this submission is an initial attempt, a redirect, or a leadership-vacated retry.
			 * @return a [[sequencer.Capture]] yielding the [[ResponseToClient]]. */
			def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient]

			def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[StateInfo]

			def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot]

			/** Handles an inbound [[ParticipantInboundPort.onAppendRecords]] request while this participant is in this [[Role]].
			 * @param inquirerId identifier of the peer sending the request.
			 * @param inquirerTerm the [[Term]] of the sending peer.
			 * @param prevRecordIndex index of the log record immediately preceding `batch`.
			 * @param prevRecordTerm term of the log record at `prevRecordIndex`.
			 * @param batch records proposed for fusion into the local log.
			 * @param leaderCommit highest commit index reported by the sending peer.
			 * @param termAtLeaderCommit term of the record at `leaderCommit`.
			 * @param isBatchAlreadyConsumed `true` when ownership of `batch` commands has already been resolved by a prior [[PrimaryState.tryFusingRecords]] pass and must not be discarded again if this role rejects the request.
			 * @return a [[sequencer.Capture]] yielding the [[AppendResult]]. */
			def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult]

			/** Handles an inbound [[ParticipantInboundPort.onInstallSnapshot]] request while this participant is in this [[Role]].
			 * @param inquirerId identifier of the peer sending the request.
			 * @param inquirerTerm the [[Term]] of the sending peer.
			 * @param snapshot the [[SnapshotData]] proposed to replace the local log prefix.
			 * @param batch tail records following `snapshot`.
			 * @param leaderCommit highest commit index reported by the sending peer.
			 * @param termAtLeaderCommit term of the record at `leaderCommit`.
			 * @param isBatchAlreadyConsumed `true` when ownership of `batch` commands has already been resolved by a prior fusion or log-replacement pass and must not be discarded again on rejection or role re-dispatch.
			 * @param isSnapshotAlreadyConsumed `true` when `snapshot` has already been adopted into [[Workspace]] by a prior log-replacement pass and must not be closed again on role re-dispatch.
			 * @return a [[sequencer.Capture]] yielding the [[AppendResult]]. */
			def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false, isSnapshotAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult]

			def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]]

			/** The ordinal corresponding to this [[Role]] */
			val ordinal: RoleOrdinal
			val rank: ElectionRank

			/** Hook invoked when a committed [[CommandRecord]] has been applied to the [[StateMachine]].
			 * Default implementation is a no-op; overridden by [[Leader]] to fulfill client response captors. */
			def handleCommandRecordApplied(appliedCommandIndex: RecordIndex, smr: StateMachineResponse): Unit = ()

			def diagnosticInfo: RoleDiagnostic = GenericRoleDiagnostic(ordinal)

			final def blankBallot(term: Term): Ballot = Ballot(term, granted = false, thisRole.rank)

			final def yieldsBlankBallot(term: Term): sequencer.Capture[Ballot] = sequencer.Keeper(blankBallot(term))

			/** Called by [[become]] after the previous [[Role]]'s [[Role.handleExit]] method has returned, and the [[currentRole]] variable set to this [[Role]] instance.
			 * This method is suitable to enqueue primary state updates that must happen before any updates enqueued after [[become]] returns. */
			def handleEnter(previous: Role)(using Trace.Context): Unit

			/** Called by [[become]] before transitioning to another role. */
			def handleExit()(using Trace.Context): Unit = ()

			def getCommittedTerm: Term = PRE_INIT

			/** Synchronizes and returns the current [[StateInfo]], refreshing state info if any state component changed since the last interaction.
			 * @param maybePrimaryState the current causally anchored [[PrimaryState]], which must be defined for [[StatefulRole]]s and empty for stateless roles. */
			def syncLocalStateInfo(maybePrimaryState: Maybe[PrimaryState])(using Trace.Context): StateInfo

			/** Convenience method for stateful callers. */
			inline final def syncStatefulStateInfo(primaryState: PrimaryState)(using Trace.Context): StateInfo = syncLocalStateInfo(Maybe(primaryState))

			/** Convenience method for stateless callers or fallback paths where no [[PrimaryState]] is held. */
			inline final def syncStatelessStateInfo()(using Trace.Context): StateInfo = syncLocalStateInfo(Maybe.empty)


			/** Returns a [[StateInfo]] that indicates disability to participate. */
			protected final def buildIneligibleInfo(term: Term): StateInfo = {
				val rememberedInfo = stateInfoExposedInLastInteraction
				val rank = thisRole.rank
				if rememberedInfo.matchesValues(term, rank, PRE_INIT, 0, PRE_INIT, 0) then rememberedInfo
				else {
					val newInfo = StateInfo(term, rank, PRE_INIT, 0, PRE_INIT, 0)
					stateInfoExposedInLastInteraction = newInfo
					newInfo
				}
			}

			/** @return `true` if this [[Role]] is a ghost [[Leader]] */
			def isGhost: Boolean = false

			/** @return `true` if this [[Role]] is a vanishing ghost [[Leader]] (excluded under an empty target electorate). */
			def isVanishingGhostLeader: Boolean = false

			final def onQuiescencePermitted(grantorId: ParticipantId, indexOfGrantedSec: RecordIndex)(using Trace.Context): Unit = {
				if indexOfGrantedSec > indexOfSecUpToWhichIHavePermissionToQuiesce then {
					quiescenceGrantor = Maybe(grantorId)
					indexOfSecUpToWhichIHavePermissionToQuiesce = indexOfGrantedSec
					becomeQuiescedIfEligible(indexOfGrantedSec)
				}
			}
		}

		//// STATEFUL ROLE ////

		/** Partial implementation of the [[Role]]s that accesses the [[PrimaryState]] of the bound participant.
		 * @param primaryStateFence the [[CausalFence]] that must be used to ensure causal ordering of the state updates. It must be propagated to subsequent [[StatefulRole]] instances. */
		private abstract class StatefulRole(val primaryStateFence: CausalFence[PrimaryState, sequencer.type]) extends Role { thisStatefulRole =>

			override def handleExit()(using Trace.Context): Unit = {
				if !currentRole.isInstanceOf[StatefulRole] then {
					workspaceReleaseCompletion = for {
						_ <- workspaceReleaseCompletion // Monotonically chains onto prior release completion capturer to ensure all previous workspace releases complete before advancing this fence, guaranteeing a single observable completion handle for quiescence and disposal.
						releaseResult <- primaryStateFence.advance(_.withWorkspaceReleased()).reconcile
						_ <- pendingWorkspaceReleaseCapture
						_ <- releaseResult match {
							case Success(_) | Failure(_: GracefullyReleased) => sequencer.Capture_unit
							case Failure(other) => sequencer.Failed(other)
						}
					} yield ()
				}
			}

			override final def getCommittedTerm: Term = primaryStateFence.committedState.map(_.currentTerm).getOrElse(PRE_INIT)


			/** Returns a [[StateInfo]] that reflects the provided [[PrimaryState]], the [[commitIndex]], and the [[rank]] of the bound participant. */
			override final def syncLocalStateInfo(maybePrimaryState: Maybe[PrimaryState])(using Trace.Context): StateInfo = Trace.step("syncLocalStateInfo") {
				assert(maybePrimaryState.isDefined, s"StatefulRole (${RoleOrdinal_nameOf(ordinal)}) requires a defined PrimaryState")
				val primaryState = maybePrimaryState.get
				val termAtCommitIndex = primaryState.getRecordTermAt(commitIndex)
				val lastRecordIndex = primaryState.firstEmptyRecordIndex - 1
				val lastRecordTerm = primaryState.getRecordTermAt(lastRecordIndex)

				val rememberedInfo = stateInfoExposedInLastInteraction
				if rememberedInfo.matchesValues(primaryState.currentTerm, thisStatefulRole.rank, termAtCommitIndex, commitIndex, lastRecordTerm, lastRecordIndex) then rememberedInfo
				else {
					val newInfo = StateInfo(primaryState.currentTerm, thisStatefulRole.rank, termAtCommitIndex, commitIndex, lastRecordTerm, lastRecordIndex)
					assert(newInfo.rank != ER_NONE)
					stateInfoExposedInLastInteraction = newInfo
					newInfo
				}
			}

			protected sealed trait DiscoveryReconciliation

			protected class DiscoveryReconciledReady(
				val primaryState: PrimaryState,
				val stateInfo: StateInfo,
				val peersReplies: IArray[Try[StateInfo]]
			) extends DiscoveryReconciliation

			protected class DiscoveryReconciledRestart(val primaryState: PrimaryState, val reason: String) extends DiscoveryReconciliation

			protected object DiscoveryReconciledRoleChanged extends DiscoveryReconciliation

			/** Candidate Nomination Decision Query: Pure synchronous calculation that determines the local candidate nomination from the reconciled state, discovery outcome, and discovered peer states. */
			def decideMyNomination(
				primaryState: PrimaryState,
				electorate: Electorate,
				stateInfo: StateInfo,
				outcome: DiscoveryQuorumOutcome,
				peersReplies: IArray[Try[StateInfo]]
			)(using Trace.Context): Maybe[CandidateNomination[ParticipantId]] = {
				outcome match {
					case _: DiscoveryQuorumOutcome_MajorityReached =>
						if electorate.isBoundIncluded || currentRole.isGhost then electorate.decideMyNomination(stateInfo, peersReplies)
						else Maybe.empty

					case _: DiscoveryQuorumOutcome_MajorityImpossible | _: DiscoveryQuorumOutcome_Stale =>
						Maybe.empty

					case activeLeader: DiscoveryQuorumOutcome_ActiveLeaderDetected[ParticipantId] @unchecked =>
						Maybe(CandidateNomination(
							primaryState.currentTerm,
							activeLeader.leaderId,
							candidateRank = ER_LEADING
						))
				}
			}

			/** Advances the local [[commitIndex]] as far as the peer, provided the [[Term]] of the local [[Record]] at the peer's [[StateInfo.commitIndex]] matches the peer's [[StateInfo.termAtCommitIndex]].\
			 * This advancement safety is guaranteed by Raft's Log Matching Property.
			 * @param primaryState the current [[PrimaryState]]
			 * @param peerStateInfo the peer's [[StateInfo]] */
			protected final def absorbHigherCommitIndex(primaryState: PrimaryState, peerStateInfo: StateInfo)(using Trace.Context): Boolean = {
				val firstEmptyRecordIndex = primaryState.firstEmptyRecordIndex
				val currentCommitIndex = commitIndex
				val peerCommitIndex = peerStateInfo.commitIndex
				// Using Raft's Log Matching Property, we can safely advance our commitIndex if a peer has a higher commitIndex and our logs match up to that index.
				if firstEmptyRecordIndex > peerCommitIndex
					&& peerCommitIndex > currentCommitIndex
					&& primaryState.getRecordTermAt(peerCommitIndex) == peerStateInfo.termAtCommitIndex
				then {
					commitIndex = peerCommitIndex
					notifyListeners(_.onCommitIndexChanged(currentCommitIndex, peerCommitIndex, currentRole.ordinal, primaryState.currentTerm))
					true
				} else false
			}

			/** Advances the local [[commitIndex]] as far as any of the provided peers, provided the local log matches their commit index. */
			protected final def absorbHigherCommitIndexFromPeers(primaryState: PrimaryState, peersReplies: IArray[Try[StateInfo]])(using Trace.Context): Boolean = {
				peersReplies.foldLeftWithIndex(false) { (absorbed, reply, peerIndex) =>
					if reply.isSuccess then absorbHigherCommitIndex(primaryState, reply.get) || absorbed
					else absorbed
				}
			}

			override final def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[StateInfo] = {
				for {
					primaryState1 <- updateTermIfLessThan(inquirerInfo.currentTerm) // Note that this may change the role.
					response <- {
						if currentRole ne this then currentRole.onHowAreYou(inquirerId, inquirerInfo)
						else sequencer.Keeper(syncStatefulStateInfo(primaryState1))
					}
				} yield response
			}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot] = {
				for {
					// if the term is stale, update it persistently before interacting with other participants so that they see this participant with its updated and persisted state.
					primaryState1 <- updateTermIfLessThan(inquirerInfo.currentTerm) // Note that this may change the role.
					myBallot <- {
						if currentRole ne thisStatefulRole then currentRole.onRequestBallot(inquirerId, inquirerInfo)
						else {
							var currentStateInfo = syncStatefulStateInfo(primaryState1)
							if absorbHigherCommitIndex(primaryState1, inquirerInfo) then currentStateInfo = syncStatefulStateInfo(primaryState1)
							val electorate1 = deriveElectorateFrom(primaryState1)
							if !electorate1.isBoundIncluded then {
								if !thisStatefulRole.isGhost then retireDueToExclusion(primaryState1, electorate1)
								if currentRole ne thisStatefulRole then currentRole.onRequestBallot(inquirerId, inquirerInfo)
								else yieldsBlankBallot(primaryState1.currentTerm)
							} else if inquirerInfo.currentTerm < primaryState1.currentTerm then {
								yieldsBlankBallot(primaryState1.currentTerm)
							} else {
								val isLogUpToDate = inquirerInfo.compareCompleteness(currentStateInfo) >= 0
								if !isLogUpToDate then {
									yieldsBlankBallot(primaryState1.currentTerm)
								} else {
									for {
										primaryState2 <- primaryStateFence.causalAnchor()
										vFinal <- {
											if currentRole ne this then currentRole.onRequestBallot(inquirerId, inquirerInfo)
											else if primaryState2.votedFor.isDefined && !primaryState2.votedFor.contains(inquirerId) then {
												currentRole.yieldsBlankBallot(primaryState2.currentTerm)
											} else if primaryState2.votedFor.contains(inquirerId) then {
												val grantedBallot = Ballot(primaryState2.currentTerm, granted = true, thisStatefulRole.rank)
												sequencer.Keeper(grantedBallot)
											} else {
												primaryStateFence.advanceIf { ps =>
													if currentRole.isInstanceOf[StatefulRole] && ps.currentTerm == inquirerInfo.currentTerm && (ps.votedFor.isEmpty || ps.votedFor.contains(inquirerId)) then {
														Maybe(ps.withTermAndVoteUpdated(inquirerInfo.currentTerm, Maybe(inquirerId)))
													} else Maybe.empty
												}.map { psSaved =>
													if psSaved.votedFor.contains(inquirerId) then {
														Ballot(psSaved.currentTerm, granted = true, thisStatefulRole.rank)
													} else currentRole.blankBallot(psSaved.currentTerm)
												}
											}
										}
									} yield vFinal
								}
							}
						}
					}
				} yield myBallot
			}

			/**
			 * Handles an AppendEntries RPC from the leader, attempting to reconcile log state and apply committed [[Record]]s.
			 *
			 * This method performs the following steps:
			 *
			 *   - Rejects the request if:
			 *     - This participant is still starting or was quiesced (`ordinal < ISOLATED`).
			 *     - The leader's term is stale (`inquirerTerm < currentTerm`).
			 *     - The leader's `prevRecordIndex` does not match the term at that index locally.
			 *     - This participant state transitions to a non-receptive one while updating this participant consensus state due toan electorate change [[Record]] among the received [[Record]]s that should be committed.
			 *
			 *   - Appends new records from the leader, resolving any log conflicts, and, if the leader's term is newer than this participant's current one, also updates `currentTerm` to `inquirerTerm`.
			 *
			 *   - If the term is updated (in the previous bullet) or this participant is not yet a follower, starts the role-update process in a decoupled manner.
			 *
			 *   - Updates the [[commitIndex]] as the minimum of `leaderCommit` and the index of the last appended record.
			 *
			 *   - If this participant state haven't changed to a no receptive one ([[Quiesced]], [[Starting]] or [[Retiring]]) while waiting the application of committed [[Record]]s of the kind that update this participant consensus state (like [[JointElectorateChange]] and [[JointElectorateChange]]), then :
			 *     - Persists the updated workspace via `storage.saves`.
			 *     - On failure to persist, transitions to `Quiesced` and returns a failed result.
			 *
			 *   - Starts, in a decoupled manner, the process that silently applies committed commands to the state machine in log order.
			 *
			 * @param inquirerId ID of the leader sending the AppendEntries request
			 * @param inquirerTerm Term of the leader
			 * @param prevRecordIndex Index of the record preceding the new entries
			 * @param prevRecordTerm Term of the preceding record
			 * @param batch The batch of records to append
			 * @param leaderCommit       Commit index reported by the leader
			 * @param termAtLeaderCommit Term of the record at `leaderCommit`.
			 * @param isBatchAlreadyConsumed `true` when ownership of `batch` commands was already resolved before re-dispatching to this role.
			 * @return a [[sequencer.Capture]] yielding the [[AppendResult]] with:
			 *  - the `success` field with true if, and only if, all the following are true when the appending was processed (specifically, when this participant's `primaryStateFence` was crossed):
			 *    * the [[PrimaryState]] is valid;
			 *    * `inquirerTerm >= currentTerm`;
			 *    * the role is either ISOLATED or FOLLOWER;
			 *    * the term of the log record at `prevRecordIndex` is equal to `prevRecordTerm`;
			 *  - the `term` field with `max(inquirerTerm, currentTerm)`.
			 *  - the `roleOrdinal` field tells the current role of this participant. */
			override final def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				Trace.trace(s"onAppendRecords($inquirerId, @$inquirerTerm, $prevRecordIndex, $prevRecordTerm, ${batch.mkString("[", ", ", "]")}, $leaderCommit, $termAtLeaderCommit) called")

				val handler = new primaryStateFence.Updater[PrimaryState] with FusionReport with sequencer.MonoTransformer[PrimaryState, sequencer.Capture[AppendResult]] {
					override def update(primaryState0: PrimaryState): Maybe[sequencer.Mono[PrimaryState]] = {
						val currentTerm = primaryState0.currentTerm
						// This participant proceeds to evaluate `PrimaryState` for mutation and update `FusionReport` only when `currentRole eq thisStatefulRole` (so the operational role has not changed before crossing `primaryStateFence`) and one of the following conditions holds:
						// 1. `inquirerTerm > currentTerm`: the inquirer holds a strictly higher term, so this participant must adopt `inquirerTerm`, step down if it is currently leading (`ER_LEADING`), and evaluate the incoming records against the local log.
						// 2. `inquirerTerm == currentTerm && currentRole.rank != ER_LEADING`: the inquirer belongs to the current term and this participant is not leading, so this participant can safely fuse the incoming records into its local log and follow the inquirer.
						// 3. `inquirerTerm < currentTerm && currentRole.rank != ER_LEADING && leaderCommit > commitIndex && prevRecordIndex + batch.length <= leaderCommit`: the inquirer's term is stale, this participant is not leading, `leaderCommit` exceeds the local `commitIndex`, and every record in `batch` is already committed in that stale term, so this participant can append those missing committed records and subsequently advance `commitIndex` in `handleAppendOutcome` (for example, to learn of its exclusion from a lower-term ghost leader after raising `currentTerm` during an aborted election). This complements the non-standard `commitIndex` absorption mechanism (in `absorbHigherCommitIndex` and the non-fused path of `handleAppendOutcome`), which advances `commitIndex` without mutating the log only when the local log already holds matching records up to `leaderCommit`. Every record in `batch` must be committed (`prevRecordIndex + batch.length <= leaderCommit`, with no trailing uncommitted records) because committed records cannot conflict with higher-term history under Raft's Leader Completeness invariant, whereas trailing uncommitted records from a stale term could conflict with and truncate higher-term uncommitted entries during log fusion.
						if (currentRole ne thisStatefulRole)
							|| (currentRole.rank == ER_LEADING && inquirerTerm <= currentTerm)
							|| (inquirerTerm < currentTerm && (leaderCommit <= commitIndex || prevRecordIndex + batch.length > leaderCommit))
						then Maybe.empty
						else primaryState0.tryFusingRecords(inquirerTerm, prevRecordIndex, prevRecordTerm, batch, commitIndex, this)
					}

					override def mapSuccess(primaryState1: PrimaryState): sequencer.Capture[AppendResult] = {
						val batchConsumed = isBatchAlreadyConsumed || isBatchConsumed
						if currentRole ne thisStatefulRole then currentRole.onAppendRecords(inquirerId, inquirerTerm, prevRecordIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit, batchConsumed)
						else handleAppendOutcome(primaryState1, inquirerId, inquirerTerm, Maybe.empty, prevRecordIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit, this, batchConsumed)
					}

					override def mapError(e: Throwable): sequencer.Capture[AppendResult] = {
						if !isBatchAlreadyConsumed && !isBatchConsumed then discardCommandRecordsQuietly(batch)
						sequencer.Failed(e)
					}
				}
				primaryStateFence.advanceIfWith(handler).transformWith(handler)
			}

			/** Handles a [[ParticipantInboundPort.onInstallSnapshot]] RPC from a peer by replacing the local log immediately inside [[primaryStateFence]] and scheduling decoupled [[StateMachine]] snapshot installation when conditions are met.\
			 * Persists [[PrimaryState.withLogReplaced]] without awaiting any in-flight command or snapshot applier run, flooring `commitIndex` at the snapshot's last included index and letting the decoupled applier re-anchor and install the latest persisted snapshot.
			 * @param isBatchAlreadyConsumed `true` when ownership of `batch` commands was already resolved before re-dispatching to this role.
			 * @param isSnapshotAlreadyConsumed `true` when `snapshot` was already adopted into [[Workspace]] before re-dispatching to this role. */
			override final def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false, isSnapshotAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				Trace.trace(s"onInstallSnapshot(inquirerId=$inquirerId, inquirerTerm=$inquirerTerm, $snapshot, ${batch.mkString("[", ", ", "]")}, leaderCommit=$leaderCommit, termAtCommitIndex=$termAtLeaderCommit) called")
				val handler = new primaryStateFence.Updater[PrimaryState] with FusionReport with sequencer.MonoTransformer[PrimaryState, sequencer.Capture[AppendResult]] {
					override def update(primaryState0: PrimaryState): Maybe[sequencer.Mono[PrimaryState]] = {
						val currentTerm = primaryState0.currentTerm
						val currentRole = thisConsensusParticipant.currentRole
						// This participant proceeds to evaluate `PrimaryState` for mutation and update `FusionReport` only when `currentRole eq thisStatefulRole` (so the operational role has not changed before crossing `primaryStateFence`) and one of the following conditions holds:
						// 1. `inquirerTerm > currentTerm`: the inquirer holds a strictly higher term, so this participant must adopt `inquirerTerm`, step down if it is currently leading (`ER_LEADING`), and evaluate the incoming snapshot and `batch` against the local log.
						// 2. `inquirerTerm == currentTerm && currentRole.rank != ER_LEADING`: the inquirer belongs to the current term and this participant is not leading, so this participant can safely evaluate and install the incoming snapshot (or fuse `batch` if the local log already covers `snapshot`) and follow the inquirer.
						// 3. `inquirerTerm < currentTerm && currentRole.rank != ER_LEADING && leaderCommit > commitIndex && snapshot.lastIncludedRecordIndex + batch.length <= leaderCommit`: the inquirer's term is stale, this participant is not leading, `leaderCommit` exceeds the local `commitIndex`, and both `snapshot` and every trailing record in `batch` are already committed in that stale term, so this participant can ingest that missing committed state and subsequently advance `commitIndex` in `handleAppendOutcome` (for example, to learn of its exclusion from a lower-term ghost leader after raising `currentTerm` during an aborted election). This complements the non-standard `commitIndex` absorption mechanism (in `absorbHigherCommitIndex` and the non-fused path of `handleAppendOutcome`), which advances `commitIndex` without mutating the log only when the local log already holds matching records up to `leaderCommit`. Requiring both `snapshot` and every record in `batch` to be committed (`snapshot.lastIncludedRecordIndex + batch.length <= leaderCommit`, with no trailing uncommitted records) is necessary because committed state cannot conflict with higher-term history under Raft's Leader Completeness invariant, whereas trailing uncommitted records from a stale term could conflict with and overwrite or truncate higher-term uncommitted entries during log replacement or fusion.
						if (currentRole ne thisStatefulRole)
							|| (currentRole.rank == ER_LEADING && inquirerTerm <= currentTerm)
							|| (inquirerTerm < currentTerm && (leaderCommit <= commitIndex || snapshot.lastIncludedRecordIndex + batch.length > leaderCommit))
						then Maybe.empty
						// If the received snapshot is older than what we already have in the local log, then fusion the batch records only.
						else if snapshot.lastIncludedRecordIndex < commitIndex || (
							snapshot.lastIncludedRecordIndex < primaryState0.firstEmptyRecordIndex
								&& primaryState0.getRecordTermAt(snapshot.lastIncludedRecordIndex) == snapshot.lastIncludedRecordTerm
							) then primaryState0.tryFusingRecords(inquirerTerm, snapshot.lastIncludedRecordIndex, snapshot.lastIncludedRecordTerm, batch, commitIndex, this)
						// Else, replace the log immediately inside primaryStateFence without waiting for any active DecoupledApplierRun; clearLogReplacementInFlight runs inside saveWorkspace before downstream observers execute.
						else {
							isSnapshotUpdated = true
							isFused = true
							isBatchConsumed = true
							if inquirerTerm > currentTerm then isTermUpdated = true
							// Guard DecoupledApplierRun against reading mutated Workspace state until Storage.save settles and clears isLogReplacementInFlight.
							isLogReplacementInFlight = true
							try {
								Maybe(primaryState0.withLogReplaced(currentTerm.max(inquirerTerm), snapshot, batch, clearLogReplacementInFlight))
							} catch {
								case NonFatal(e) =>
									isLogReplacementInFlight = false
									throw e
							}
						}
					}

					override def mapSuccess(primaryState1: PrimaryState): sequencer.Capture[AppendResult] = {
						val batchConsumed = isBatchAlreadyConsumed || isBatchConsumed
						val snapshotConsumed = isSnapshotAlreadyConsumed || isSnapshotUpdated
						if currentRole ne thisStatefulRole then currentRole.onInstallSnapshot(inquirerId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit, batchConsumed, snapshotConsumed)
						else {
							// Close the incoming snapshot immediately only if it was not adopted into Workspace.
							if !snapshotConsumed && !primaryState1.latestSnapshot.exists(_.stateMachineSnapshot eq snapshot.stateMachineSnapshot) then snapshot.stateMachineSnapshot.close()
							// Update derived state, trigger the decoupled snapshot-aware applier if idle, and yield the response to the inquirer.
							handleAppendOutcome(primaryState1, inquirerId, inquirerTerm, Maybe(snapshot), snapshot.lastIncludedRecordIndex, snapshot.lastIncludedRecordTerm, batch, leaderCommit, termAtLeaderCommit, this, batchConsumed)
						}
					}

					override def mapError(e: Throwable): sequencer.Capture[AppendResult] = {
						// If snapshot was already adopted by withLogReplaced, saveWorkspace.onError defers closing it via releaseWorkspaceCallback.
						if !isSnapshotAlreadyConsumed && !isSnapshotUpdated then snapshot.stateMachineSnapshot.close()
						if !isBatchAlreadyConsumed && !isBatchConsumed then discardCommandRecordsQuietly(batch)
						sequencer.Failed(e)
					}
				}
				primaryStateFence.advanceIfWith(handler).transformWith(handler)
			}

			/** Finalizes the participant's state and formulates the response after either [[onAppendRecords]] or [[onInstallSnapshot]] has been invoked.
			 *
			 * This method synchronizes the derived state (role, commit index, active electorate) with the outcome of a primary state mutation (log fusion or snapshot replacement) and handles any necessary side effects like triggering the command applier or role transitions.
			 *
			 * Specifically, it performs the following:
			 *  - Updates the local `commitIndex` based on the leader's commit and the local log's first empty index (floored by `snapshot.lastIncludedRecordIndex` when a snapshot was adopted).
			 *  - Updates the current role (e.g., becoming [[Follower]], [[Isolated]], or [[Retiring]]) based on the new electorate and term.
			 *  - Notifies listeners of commit index changes and starts the decoupled applier if idle.
			 *  - If the mutation was rejected, handles term supersession, out-of-band commit absorption, and calculates a "smart rejection" hint (`successOrIndexForNextAttempt`) to help the leader reach a verifiable point in the log.
			 *
			 * @param primaryState1 The [[PrimaryState]] resulting from the mutation attempt.
			 * @param inquirerId The identifier of the participant that initiated the replication.
			 * @param inquirerTerm The term of the inquirer.
			 * @param maybeSnapshot The snapshot data received, if any (only provided during snapshot installation).
			 * @param prevRecordIndex The index of the record immediately before the received batch.
			 * @param prevRecordTerm The term of the record at `prevRecordIndex`.
			 * @param batch The batch of records received.
			 * @param leaderCommit The highest commit index known by the leader.
			 * @param termAtLeaderCommit The term of the record at the leader's commit index.
			 * @param fusionReport A report describing what happened during the primary state update.
			 * @param isBatchAlreadyConsumed `true` when ownership of `batch` commands has already been resolved by fusion or log replacement and must not be discarded again.
			 * @return A [[sequencer.Capture]] yielding the [[AppendResult]] to be sent back to the leader. */
			private def handleAppendOutcome(primaryState1: PrimaryState, inquirerId: ParticipantId, inquirerTerm: Term, maybeSnapshot: Maybe[SnapshotData[ParticipantId]], prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, fusionReport: FusionReport, isBatchAlreadyConsumed: Boolean)(using Trace.Context): sequencer.Capture[AppendResult] = {
				assert(primaryStateFence.committedState.is(primaryState1))
				// If the local snapshot was updated or a record was fused.
				if fusionReport.isFused then {
					if fusionReport.isTermUpdated then {
						currentRole match {
							case leader: Leader => become(Abdicating(leader.leadedTerm, primaryState1.currentTerm, primaryStateFence, autonomous = false))
							case _ => // do nothing
						}
					}
					val previousCommitIndex = commitIndex
					// Snapshot replacement establishes a commit floor at lastIncludedRecordIndex even if leaderCommit arrived lower or unadjusted.
					val snapshotCommitFloor = if fusionReport.isSnapshotUpdated then maybeSnapshot.get.lastIncludedRecordIndex else 0L
					val newCommitIndex = (if leaderCommit < primaryState1.firstEmptyRecordIndex then leaderCommit else primaryState1.firstEmptyRecordIndex - 1).max(snapshotCommitFloor)
					// If the commitIndex is bumped, update it.
					if newCommitIndex > previousCommitIndex then commitIndex = newCommitIndex
					// Derive the active electorate from the updated primary state and commitIndex.
					val electorate1 = deriveElectorateFrom(primaryState1)
					// Update the currentRole:
					// If this participant belongs to the active electorate, update its role according to whether the inquirer belongs to the current term or is a stale-term peer providing missing committed records.
					if electorate1.isBoundIncluded then {
						// Current-term (or newly adopted higher-term) replication: follow the inquirer if it belongs to the active electorate, or isolate if it does not and this participant is joining, leading, or abdicating.
						if inquirerTerm == primaryState1.currentTerm then {
							// Become follower of the inquirer if it belongs to the active electorate.
							if electorate1.peers.contains(inquirerId) then become(Follower(primaryState1.currentTerm, inquirerId, primaryStateFence))
							// Become isolated if the inquirer is not in the active electorate and this participant is joining, leading, or abdicating.
							else {
								val cro = currentRole.ordinal
								if cro == JOINING || cro == LEADER || cro == ABDICATING then become(Isolated(primaryStateFence))
								// Keep the current role otherwise (ISOLATED or FOLLOWER).
								// Note that, if the inquirer is excluded and the current role is follower of an excluded participant, the role is not changed to isolated here because it might be following a ghost leader.
							}
						}
						// Stale-term committed-prefix fusion (`inquirerTerm < primaryState1.currentTerm`): never follow the stale-term inquirer, but promote a JOINING participant to Isolated now that its membership in the active electorate is established.
						else if currentRole.ordinal == JOINING then become(Isolated(primaryStateFence))
						// No-op otherwise (`inquirerTerm < primaryState1.currentTerm` and non-JOINING): ISOLATED is already election-eligible, FOLLOWER must keep its current followee, autonomous ABDICATING completes its own transition via handleEnter, and LEADER / non-autonomous ABDICATING cannot reach this branch.
					}
					// If this participant is excluded then retire.
					else currentRole match {
						case stateful: StatefulRole => stateful.retireDueToExclusion(primaryState1, electorate1)
						case _ =>
					}
					if newCommitIndex > previousCommitIndex then {
						// Notify the commitIndex bump.
						notifyListeners(_.onCommitIndexChanged(previousCommitIndex, newCommitIndex, currentRole.ordinal, primaryState1.currentTerm))
					}
					// Trigger the decoupled applier if idle whenever commitIndex advanced or a new snapshot was adopted; an already-running applier re-checks both before completing.
					if (newCommitIndex > previousCommitIndex || fusionReport.isSnapshotUpdated) && decoupledCommandsApplierCompletion.isCompleted && currentRole.isInstanceOf[StatefulRole] then {
						startApplyingCommittedCommands(primaryState1, fusionReport.isSnapshotUpdated)
					}
					sequencer.Keeper(AppendResult_Accepted(primaryState1.currentTerm, currentRole.ordinal))
				}
				// If the snapshot was not updated nor a record was fused, then:
				else {
					// Apply the role transition for an adopted higher term immediately (stepping down a superseded leader or switching a follower's followee) before evaluating out-of-band commit absorption.
					if fusionReport.isTermUpdated then thisStatefulRole.handleTermUpdated(primaryState1, Maybe(inquirerId))
					// None of the incoming records were adopted into `Workspace`; discard unconsumed command payloads now unless an earlier attempt already took ownership.
					if !isBatchAlreadyConsumed && !fusionReport.isBatchConsumed then discardCommandRecordsQuietly(batch)
					// Out-of-band commit absorption: even when the append is rejected (e.g., stale inquirer term or active leader role), Raft's Log Matching Property guarantees our prefix up to `leaderCommit` matches the sender's whenever our local term at `leaderCommit` equals `termAtLeaderCommit`. Advancing `commitIndex` here lets a newly elected higher-term leader or lagging node absorb prior-term commitments (such as an excluding configuration change) without waiting for a new-term quorum under Raft §5.4.2.
					// Defer absorption on a Joining participant when a non-stale probe fails alignment with unseen suffix entries (`prevRecordIndex + batch.length > leaderCommit`), because those missing entries may contain a newer re-including electorate change that supersedes a historical excluding SoleElectorateChange at `leaderCommit`; rejecting lets the leader rewind and deliver the matching suffix first, while stale-term ghost probes continue absorbing immediately.
					if leaderCommit > commitIndex
						&& primaryState1.firstEmptyRecordIndex > leaderCommit
						&& primaryState1.getRecordTermAt(leaderCommit) == termAtLeaderCommit
						&& !(currentRole.ordinal == JOINING && inquirerTerm >= primaryState1.currentTerm && prevRecordIndex + batch.length > leaderCommit)
					then {
						val previousCommitIndex = commitIndex
						commitIndex = leaderCommit
						notifyListeners(_.onCommitIndexChanged(previousCommitIndex, leaderCommit, currentRole.ordinal, primaryState1.currentTerm))
						currentRole match {
							// Reconcile the leader's active electorate (transitioning to a ghost or vanishing ghost leader if excluded), apply committed commands, and drive remaining replication/retirement pipelines.
							case leader: Leader => leader.onCommitIndexAbsorbed(primaryState1)
							case _ =>
								val electorate1 = deriveElectorateFrom(primaryState1)
								if !electorate1.isBoundIncluded then {
									// Transition to `Retiring` before building the rejection below so the response truthfully advertises `RETIRING` and `excludingElectorateIndex + 1`.
									currentRole match {
										case stateful: StatefulRole => stateful.retireDueToExclusion(primaryState1, electorate1)
										case _ => ()
									}
								} else if decoupledCommandsApplierCompletion.isCompleted && currentRole.isInstanceOf[StatefulRole] then {
									startApplyingCommittedCommands(primaryState1, mustInstallSnapshot = false)
								}
						}
					}
					currentRole match {
						// Report `RETIRING` with `excludingElectorateIndex + 1` so the sender knows this peer already committed its exclusion and needs no further records.
						case retiring: Retiring =>
							sequencer.Keeper(AppendResult_Rejected(retiring.finalTerm, retiring.excludingElectorateIndex + 1, retiring.ordinal))
						case _ =>
							// This point is reached if either the inquirer's term is stale, earlier records are needed, the terms at prevRecordIndex do not match, the batch fully predates the local latest snapshot, or the cluster is in an illegal state with two leaders. So, respond with a rejection asking for earlier records, pointing to the first record that is missing.
							val successOrIndexForNextAttempt: RecordIndex =
								if primaryState1.firstEmptyRecordIndex < prevRecordIndex then primaryState1.firstEmptyRecordIndex // This happens when no snapshot was received and earlier records are needed. Tell the leader to start from the local log's first empty index.
								else if prevRecordIndex + batch.length < primaryState1.logBufferOffset - 1L then primaryState1.firstEmptyRecordIndex // This happens when the batch fully predates the local latest snapshot. Suggesting firstEmptyRecordIndex helps the inquirer to jump to a verifiable point.
								else if prevRecordIndex > 0L then prevRecordIndex // This happens when the terms do not match.
								else 1L // This happens when the terms do not match at the first record of the log.
							sequencer.Keeper(AppendResult_Rejected(primaryState1.currentTerm, successOrIndexForNextAttempt, currentRole.ordinal))
					}
				}
			}


			/** Applies committed [[CommandRecord]]s and installs persisted snapshots silently and in a decoupled manner until reaching [[commitIndex]].\
			 * If a log replacement arrives while command application or snapshot installation is in flight, this process avoids reading mutated workspace state while persistence is pending, re-anchors on [[primaryStateFence]], installs the latest persisted snapshot (skipping obsolete log entries and superseded intermediate snapshots), and continues until caught up.\
			 * Mutates [[PrimaryState]] via [[startLogCompaction]] when the compaction threshold is exceeded upon finishing application, preserving the Decoupled Mutation Contract.
			 * @param primaryState0 the current causally anchored [[PrimaryState]].
			 * @param mustInstallSnapshot instructs to reset the [[StateMachine]] state from the latest snapshot in the current [[Workspace]]. */
			final def startApplyingCommittedCommands(primaryState0: PrimaryState, mustInstallSnapshot: Boolean)(using Trace.Context): Unit = {
				assert(decoupledCommandsApplierCompletion.isCompleted)

				val applierRun = new DecoupledApplierRun(primaryState0)
				// Publish completion handle before starting so synchronous completions or re-entrant checks observe the active run.
				decoupledCommandsApplierCompletion = applierRun
				applierRun.start(mustInstallSnapshot)
			}

			/** Single-flight decoupled command and snapshot applier combining the completion [[sequencer.Captor]] with the [[sequencer.MonoObserver]] to avoid per-command heap allocations.\
			 * Reads committed records from [[activePrimaryState]] strictly while `isLogReplacementInFlight` is false and no newer snapshot supersedes [[highestAppliedCommandIndex]], re-anchoring on [[primaryStateFence]] whenever a log replacement or snapshot installation completes.
			 * @param initialPrimaryState the causally anchored [[PrimaryState]] captured when the applier started. */
			private final class DecoupledApplierRun(initialPrimaryState: PrimaryState)(using Trace.Context)
				extends sequencer.Captor[Unit]
				with sequencer.MonoObserver[StateMachineResponse] { thisApplier =>

				/** Current anchored [[PrimaryState]] used to read committed records; replaced strictly by [[reanchorAndContinue]]. */
				private var activePrimaryState: PrimaryState = initialPrimaryState
				/** Log index of the [[CommandRecord]] currently in flight inside [[StateMachine.applyClientCommand]]. */
				private var inFlightCommandIndex: RecordIndex = 0L
				/** Term of the [[CommandRecord]] currently in flight inside [[StateMachine.applyClientCommand]]. */
				private var inFlightCommandTerm: Term = PRE_INIT
				/** Borrowed [[ClientCommand]] currently in flight inside [[StateMachine.applyClientCommand]], or `null` when idle. */
				private var inFlightCommand: ClientCommand | Null = null
				/** Sequencer execution serial captured immediately before invoking [[StateMachine.applyClientCommand]] to bound synchronous recursion depth. */
				private var previousExecutionSerial: Long = 0L
				/** Consecutive synchronous command applications executed within the same sequencer turn. */
				private var recursionDepth: Int = 0

				/** Starts decoupled execution from either snapshot installation or tail command application.\
				 * Re-anchors immediately if [[isLogReplacementInFlight]] is set so workspace reads never observe an unpersisted log reset.
				 * @param mustInstallSnapshot when `true`, forces installation from [[PrimaryState.latestSnapshot]] before applying tail records. */
				def start(mustInstallSnapshot: Boolean): Unit = {
					if isLogReplacementInFlight then reanchorAndContinue(0)
					else if mustInstallSnapshot || activePrimaryState.latestSnapshot.exists(_.lastIncludedRecordIndex > highestAppliedCommandIndex) then {
						startFromSnapshot(activePrimaryState.latestSnapshot.get, 0)
					} else {
						applyNextCommand()
					}
				}

				/** Re-anchors on [[primaryStateFence]] after a concurrent log replacement or snapshot installation and dispatches the next applier step against the committed state.
				 * @param snapshotInstallDepth count of consecutive synchronous snapshot installations used to bound stack depth. */
				private def reanchorAndContinue(snapshotInstallDepth: Int): Unit = {
					primaryStateFence.causalAnchor().triggerSync(new sequencer.MonoObserver[PrimaryState] {
						override def onSuccess(anchoredState: PrimaryState): Unit = {
							activePrimaryState = anchoredState
							// currentRole may have transitioned to Retiring or Quiesced while awaiting the anchor.
							if !currentRole.isInstanceOf[StatefulRole] then {
								thisApplier.captureSync(())
							} else if anchoredState.latestSnapshot.exists(_.lastIncludedRecordIndex > highestAppliedCommandIndex) then {
								val latestSnapshotData = anchoredState.latestSnapshot.get
								if snapshotInstallDepth < MAX_RECURSION_DEPTH then {
									startFromSnapshot(latestSnapshotData, snapshotInstallDepth)
								} else {
									// Yield a sequencer turn to keep stack depth O(1) when StateMachine.installSnapshot completes synchronously in a tight loop.
									sequencer.run {
										if currentRole.isInstanceOf[StatefulRole] then reanchorAndContinue(0)
										else thisApplier.captureSync(())
									}
								}
							} else if commitIndex > highestAppliedCommandIndex then {
								recursionDepth = 0
								applyNextCommand()
							} else {
								if highestAppliedCommandIndex - anchoredState.logBufferOffset > logCompactionThreshold then startLogCompaction()
								thisApplier.captureSync(())
							}
						}

						override def onError(e: Throwable): Unit = {
							if e.isInstanceOf[GracefullyReleased] then {
								thisApplier.captureSync(())
							} else {
								// Storage.save failure already transitioned to Quiesced via coordinatingStorage; fail without installing any unpersisted snapshot.
								Trace.error("Failure anchoring primary state in decoupled command applier:", e)
								thisApplier.trapSync(e)
							}
						}
					})
				}

				/** Installs `snapshotData` onto [[machine]] under borrow tracking and [[StateMachine.takeSnapshot]] serialization, then re-anchors to check for newer snapshots or tail commands.
				 * @param snapshotData persisted [[SnapshotData]] to install.
				 * @param snapshotInstallDepth current consecutive snapshot installation depth. */
				private def startFromSnapshot(snapshotData: SnapshotData[ParticipantId], snapshotInstallDepth: Int): Unit = {
					val snapshotSource = snapshotData.stateMachineSnapshot
					// Borrow snapshotSource prior to any async wait so superseding replacements defer closing it until installation finishes.
					beginSnapshotBorrow(snapshotSource)

					/** Invokes [[StateMachine.installSnapshot]] for `snapshotSource`, releasing the borrow on synchronous throw, success, or failure. */
					def invokeInstallSnapshot(): Unit = {
						val installCapture = try {
							machine.installSnapshot(snapshotSource)
						} catch {
							case NonFatal(e) =>
								endSnapshotBorrow(snapshotSource)
								Trace.error("Failure while starting snapshot installation on the state machine:", e)
								become(Quiesced(Failure(e)))
								thisApplier.trapSync(e)
								return
						}
						installCapture.triggerSync(new sequencer.MonoObserver[Unit] {
							override def onSuccess(a: Unit): Unit = {
								endSnapshotBorrow(snapshotSource)
								notifyListeners(_.onCommandApplied(snapshotData.lastIncludedRecordIndex, snapshotData.lastIncludedRecordTerm))
								// highestAppliedCommandIndex is also read by handleAppendOutcome, Starting, and LogCompactionRun; update strictly after installSnapshot succeeds.
								highestAppliedCommandIndex = snapshotData.lastIncludedRecordIndex
								reanchorAndContinue(snapshotInstallDepth + 1)
							}

							override def onError(e: Throwable): Unit = {
								endSnapshotBorrow(snapshotSource)
								Trace.error("Failure while or after installing a snapshot to the state machine:", e)
								become(Quiesced(Failure(e)))
								thisApplier.trapSync(e)
							}
						})
					}

					// Serialize against any in-flight StateMachine.takeSnapshot() before calling installSnapshot.
					if inFlightTakeSnapshotCompletion.isPending then {
						inFlightTakeSnapshotCompletion.triggerSync(new sequencer.MonoObserver[Unit] {
							override def onSuccess(a: Unit): Unit = {
								if !currentRole.isInstanceOf[StatefulRole] then {
									endSnapshotBorrow(snapshotSource)
									thisApplier.captureSync(())
								} else if isBorrowedSnapshotRetired || isLogReplacementInFlight then {
									// A newer snapshot superseded or is replacing this one while takeSnapshot was running; skip directly to re-anchoring.
									endSnapshotBorrow(snapshotSource)
									reanchorAndContinue(snapshotInstallDepth)
								} else {
									invokeInstallSnapshot()
								}
							}

							override def onError(e: Throwable): Unit = {
								endSnapshotBorrow(snapshotSource)
								if !currentRole.isInstanceOf[StatefulRole] then {
									thisApplier.captureSync(())
								} else {
									reanchorAndContinue(snapshotInstallDepth)
								}
							}
						})
					} else {
						invokeInstallSnapshot()
					}
				}

				/** Advances through committed non-command records in an iterative loop and dispatches the next committed [[CommandRecord]] to [[StateMachine.applyClientCommand]]. */
				private def applyNextCommand(): Unit = {
					// commitIndex can advance asynchronously via handleAppendOutcome or Leader.updateCommitIndex between iterations.
					while highestAppliedCommandIndex < commitIndex do {
						if !currentRole.isInstanceOf[StatefulRole] then {
							thisApplier.captureSync(())
							return
						}
						// Abort log reads immediately if an in-flight or persisted log replacement invalidated activePrimaryState's offset.
						if isLogReplacementInFlight || activePrimaryState.latestSnapshot.exists(_.lastIncludedRecordIndex > highestAppliedCommandIndex) then {
							reanchorAndContinue(0)
							return
						}
						val indexOfCommandToApply = highestAppliedCommandIndex + 1
						activePrimaryState.getRecordAt(indexOfCommandToApply) match {
							case command: CommandRecord[ClientCommand] @unchecked =>
								inFlightCommandIndex = indexOfCommandToApply
								inFlightCommandTerm = command.term
								inFlightCommand = command.command
								previousExecutionSerial = sequencer.currentExecutionSerial
								// Protect command from eager discard if a concurrent Workspace.resetLog evicts it while applyClientCommand is pending.
								beginClientCommandBorrow(command.command)
								val applyCapture = try {
									machine.applyClientCommand(indexOfCommandToApply, command.command)
								} catch {
									case NonFatal(e) =>
										inFlightCommand = null
										endClientCommandBorrow(command.command)
										Trace.error("Failure while starting command application on the state machine:", e)
										become(Quiesced(Failure(e)))
										thisApplier.trapSync(e)
										return
								}
								// Return immediately after triggerSync because synchronous completion invokes onSuccess/onError inline.
								applyCapture.triggerSync(thisApplier)
								return
							case _ =>
								highestAppliedCommandIndex = indexOfCommandToApply
						}
					}
					if !currentRole.isInstanceOf[StatefulRole] then {
						thisApplier.captureSync(())
					} else if isLogReplacementInFlight || activePrimaryState.latestSnapshot.exists(_.lastIncludedRecordIndex > highestAppliedCommandIndex) then {
						reanchorAndContinue(0)
					} else {
						if highestAppliedCommandIndex - activePrimaryState.logBufferOffset > logCompactionThreshold then startLogCompaction()
						thisApplier.captureSync(())
					}
				}

				/** Handles completion of [[StateMachine.applyClientCommand]], ending the command borrow, notifying listeners, and continuing tail application or re-anchoring on [[primaryStateFence]].
				 * @param smr the [[StateMachineResponse]] returned for [[inFlightCommandIndex]]. */
				override def onSuccess(smr: StateMachineResponse): Unit = {
					val appliedIndex = inFlightCommandIndex
					val appliedTerm = inFlightCommandTerm
					val appliedCommand = inFlightCommand.nn
					inFlightCommand = null
					// End borrow before updating highestAppliedCommandIndex so any deferred eviction discards cleanly before further progress.
					endClientCommandBorrow(appliedCommand)
					notifyListeners(_.onCommandApplied(appliedIndex, appliedTerm))
					highestAppliedCommandIndex = appliedIndex
					currentRole.handleCommandRecordApplied(appliedIndex, smr)
					// currentRole, isLogReplacementInFlight, and activePrimaryState.latestSnapshot may all have changed while applyClientCommand was in flight.
					if !currentRole.isInstanceOf[StatefulRole] then {
						thisApplier.captureSync(())
					} else if isLogReplacementInFlight || activePrimaryState.latestSnapshot.exists(_.lastIncludedRecordIndex > highestAppliedCommandIndex) then {
						reanchorAndContinue(0)
					} else if commitIndex > highestAppliedCommandIndex then {
						if sequencer.currentExecutionSerial != previousExecutionSerial then {
							recursionDepth = 0
							applyNextCommand()
						} else if recursionDepth < MAX_RECURSION_DEPTH then {
							recursionDepth += 1
							applyNextCommand()
						} else {
							recursionDepth = 0
							sequencer.run { applyNextCommand() }
						}
					} else {
						if highestAppliedCommandIndex - activePrimaryState.logBufferOffset > logCompactionThreshold then startLogCompaction()
						thisApplier.captureSync(())
					}
				}

				/** Ends any active command borrow and quiesces this participant when [[StateMachine.applyClientCommand]] fails.
				 * @param e the failure reported by [[StateMachine.applyClientCommand]]. */
				override def onError(e: Throwable): Unit = {
					val failedCommand = inFlightCommand
					inFlightCommand = null
					if failedCommand ne null then endClientCommandBorrow(failedCommand.nn)
					Trace.error("Failure while applying commands to the state machine:", e)
					become(Quiesced(Failure(e)))
					thisApplier.trapSync(e)
				}
			}

			/** Starts a decoupled log-compaction run if no [[StateMachine.takeSnapshot]] execution is already in flight.\
			 * Coordinates [[inFlightTakeSnapshotCompletion]] so [[StateMachine.installSnapshot]] never overlaps [[StateMachine.takeSnapshot]], and commits via conditional [[sequencer.CausalFence.advanceIfWith]] so compactions superseded by [[onInstallSnapshot]] close and discard their snapshots without failing on out-of-bounds truncation. */
			protected final def startLogCompaction()(using Trace.Context): Unit = {
				if inFlightTakeSnapshotCompletion.isPending then return
				// Decouple execution onto a dedicated sequencer turn to preserve the Decoupled Mutation Contract.
				sequencer.run {
					if currentRole.isInstanceOf[StatefulRole] && inFlightTakeSnapshotCompletion.isCompleted then {
						new LogCompactionRun().start()
					}
				}
			}

			/** Single-flight decoupled log compaction runner implementing Hazard A-2 bounds verification and [[StateMachine.takeSnapshot]] serialization without closure-captured heap boxes. */
			private final class LogCompactionRun(using Trace.Context)
				extends primaryStateFence.Updater[PrimaryState]
				with sequencer.MonoObserver[PrimaryState] { thisCompaction =>

				/** Target last-included record index computed from [[highestAppliedCommandIndex]] after anchoring on [[primaryStateFence]]. */
				private var lastIncludedIndex: RecordIndex = 0L
				/** Snapshot byte source produced by [[StateMachine.takeSnapshot]], or `null` if not yet generated. */
				private var compactionSnapshot: SnapshotByteSource | Null = null
				/** Set `true` only once [[PrimaryState.withLogTruncated]] adopts [[compactionSnapshot]] into [[Workspace]] inside [[update]]. */
				private var isCompactionAdopted: Boolean = false

				/** Anchors on [[primaryStateFence]] to capture a consistent compaction bound before invoking [[StateMachine.takeSnapshot]]. */
				def start(): Unit = {
					primaryStateFence.causalAnchor().triggerSync(new sequencer.MonoObserver[PrimaryState] {
						override def onSuccess(primaryState0: PrimaryState): Unit = {
							// currentRole or inFlightTakeSnapshotCompletion may have changed while awaiting primaryStateFence.
							if currentRole.isInstanceOf[StatefulRole] && inFlightTakeSnapshotCompletion.isCompleted then {
								lastIncludedIndex = highestAppliedCommandIndex - logRetentionAfterSnapshot.min(logCompactionThreshold)
								// Skip if a concurrent snapshot replacement already advanced past lastIncludedIndex or log retention leaves nothing to compact.
								if lastIncludedIndex >= primaryState0.logBufferOffset && lastIncludedIndex > primaryState0.latestSnapshotLastIncludedRecordIndex then {
									Trace.trace(s"$boundParticipantId: Starting log compaction up to index $lastIncludedIndex at term ${primaryState0.currentTerm}.")
									val takeSnapshotCovenant = sequencer.Captor[Unit]()
									// Publish takeSnapshotCovenant before calling takeSnapshot() so concurrent snapshot installation waits for capture completion.
									inFlightTakeSnapshotCompletion = takeSnapshotCovenant
									val takeCapture = try {
										machine.takeSnapshot()
									} catch {
										case NonFatal(e) =>
											takeSnapshotCovenant.captureSync(())
											Trace.error(s"$boundParticipantId: Fatal error during log compaction:", e)
											become(Quiesced(Failure(e)))
											return
									}
									takeCapture.triggerSync(new sequencer.MonoObserver[SnapshotByteSource] {
										override def onSuccess(snapshot: SnapshotByteSource): Unit = {
											compactionSnapshot = snapshot
											// Settle inFlightTakeSnapshotCompletion immediately when takeSnapshot() finishes, prior to persistence, so queued snapshot installations are unblocked cleanly.
											takeSnapshotCovenant.captureSync(())
											primaryStateFence.advanceIfWith(thisCompaction).triggerSync(thisCompaction)
										}

										override def onError(e: Throwable): Unit = {
											takeSnapshotCovenant.captureSync(())
											if !e.isInstanceOf[GracefullyReleased] then {
												Trace.error(s"$boundParticipantId: Fatal error during log compaction:", e)
												become(Quiesced(Failure(e)))
											}
										}
									})
								}
							}
						}

						override def onError(e: Throwable): Unit = {
							if e.isInstanceOf[GracefullyReleased] then {
								Trace.debug(s"$boundParticipantId: Log compaction cancelled because workspace was gracefully released.")
							} else {
								Trace.error(s"$boundParticipantId: Fatal error during log compaction:", e)
								become(Quiesced(Failure(e)))
							}
						}
					})
				}

				/** Conditionally truncates the log prefix up to [[lastIncludedIndex]] inside [[primaryStateFence]] if no superseding snapshot replacement has already moved past it.
				 * @param primaryState1 the committed [[PrimaryState]] observed when entering [[primaryStateFence]].
				 * @return `Some` persistence capture when truncation proceeds, or [[Maybe.empty]] if superseded or exited. */
				override def update(primaryState1: PrimaryState): Maybe[sequencer.Mono[PrimaryState]] = {
					// Re-verify bounds inside primaryStateFence because an intervening onInstallSnapshot may have replaced the log past lastIncludedIndex while takeSnapshot() was running.
					if currentRole.isInstanceOf[StatefulRole]
						&& lastIncludedIndex >= primaryState1.logBufferOffset
						&& lastIncludedIndex > primaryState1.latestSnapshotLastIncludedRecordIndex
					then {
						val saveCapture = primaryState1.withLogTruncated(primaryState1.currentTerm, lastIncludedIndex, compactionSnapshot.nn)
						// Mark adopted only after withLogTruncated hands compactionSnapshot to Workspace so synchronous exceptions still close compactionSnapshot in onError.
						isCompactionAdopted = true
						Maybe(saveCapture)
					} else Maybe.empty
				}

				/** Traces compaction completion or closes [[compactionSnapshot]] when [[update]] skipped compaction due to supersession or role exit.
				 * @param primaryState2 the resulting [[PrimaryState]] after conditional fence advancement. */
				override def onSuccess(primaryState2: PrimaryState): Unit = {
					if isCompactionAdopted then {
						Trace.trace(s"$boundParticipantId: Compacted log up to index $lastIncludedIndex at term ${primaryState2.currentTerm}.")
					} else {
						// Compaction was skipped due to role exit or superseding snapshot replacement; close the unadopted snapshot handle immediately.
						if compactionSnapshot ne null then compactionSnapshot.nn.close()
						Trace.trace(s"$boundParticipantId: Skipped stale log compaction up to index $lastIncludedIndex because log replacement moved past it.")
					}
				}

				/** Closes any unadopted [[compactionSnapshot]] and quiesces on non-release compaction failures.
				 * @param e the failure reported by [[primaryStateFence.advanceIfWith]]. */
				override def onError(e: Throwable): Unit = {
					// If advanceIfWith failed before withLogTruncated adopted compactionSnapshot (for example via GracefullyReleased), close the unadopted snapshot handle here.
					if !isCompactionAdopted && (compactionSnapshot ne null) then compactionSnapshot.nn.close()
					if e.isInstanceOf[GracefullyReleased] then {
						Trace.debug(s"$boundParticipantId: Log compaction cancelled because workspace was gracefully released.")
					} else {
						Trace.error(s"$boundParticipantId: Fatal error during log compaction:", e)
						become(Quiesced(Failure(e)))
					}
				}
			}

			/** @inheritdoc
			 * Wait in line for the [[PrimaryState]] and then delegate the request to the concrete stateful role. */
			override final def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				Trace.trace(s"Handling change to $desiredParticipants.")
				for {
					primaryState <- primaryStateFence.causalAnchor()
					response <- {
						// Delegate the request to the concrete role.
						currentRole match {
							case stateful: StatefulRole =>
								stateful.requestElectorateChange(primaryState, requestId, desiredParticipants)
							case stateless =>
								stateless.requestElectorateChange(requestId, desiredParticipants)
						}
					}
				} yield {
					Trace.trace(s"response: $response")
					response
				}
			}

			def requestElectorateChange(primaryState: PrimaryState, requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]]

			//// Role updaters

			/** Starts a process that updates the [[currentRole]] and [[PrimaryState.currentTerm]] based on the [[StateInfo]]s returned by calling [[ClusterBridge.howAreYou]] on the other participants and, if necessary, also based on the [[Ballot]]s returned by calling [[ClusterBridge.requestBallot]] on them.
			 * This process always ends immediately after a call to [[become]] returns. So, its [[Role]] outcome can be seen in the [[currentRole]] derived state variable.
			 * The [[currentRole]] is updated only if the desired one if not equivalent to the [[currentRole]]. If updated, any other in-flight [[updateRole]] process is canceled and immediately completed.
			 * Concurrent executions of this method return the same result. */
			final def updateRole()(using Trace.Context): sequencer.Capture[Unit] = {
				if assertionsEnabled then assert(currentRole eq this)
				for {
					primaryState <- primaryStateFence.causalAnchor()
					_ <- {
						if currentRole ne this then sequencer.Capture_unit
						else updateRole(primaryState)
					}
				} yield ()
			}


			/** Like [[updateRole]] but already knowing the current [[PrimaryState]].
			 * TODO rely on a heartbeat that bypasses the [[primaryStateFence]] to demote a leader. It the response the the heartbeat should contain a StateInfo to allow discarding false positives (when the follower persistence is silently stuck). */
			final def updateRole(primaryState0: PrimaryState)(using Context): sequencer.Capture[Unit] = {
				checkWithin()
				if assertionsEnabled then assert(currentRole eq this)

				// Identify this execution.
				serialOfLastUpdateRoleExecution += 1
				val serial = serialOfLastUpdateRoleExecution

				Trace.step(() => s"updateRole#$serial") {

					/** Checks if this specific execution of `updateRole` has become obsolete and must be aborted. This condition is met if the participant has transitioned to a different role or if a newer concurrent execution of `updateRole` has started. */
					inline def haveToAbort: Boolean = (currentRole ne this) || incumbentUpdateRoleSerial != serial

					/** Role decision logic when my candidate nomination is for a peer. */
					def whenNominatingAnother(primaryState2: PrimaryState, nomination: CandidateNomination[ParticipantId]): sequencer.Capture[Unit] = {
						if nomination.candidateRank == ER_LEADING then become(Follower(primaryState2.currentTerm, nomination.candidateId, primaryStateFence))
						else become(Isolated(primaryStateFence, Maybe(nomination.candidateId)))
						sequencer.Capture_unit
					}

					/** Continue the role update process based on the candidate nomination decision. */
					def updateRoleKnowingMyNomination(primaryState2: PrimaryState, electorateAtRequest: Electorate, myNomination: Maybe[CandidateNomination[ParticipantId]]): sequencer.Capture[Unit] = {
						if assertionsEnabled then assert(electorateAtRequest eq deriveElectorateFrom(primaryState2))
						myNomination.fold {
							// If no candidate was nominated (blank), then:
							if electorateAtRequest.isBoundIncluded then {
								become(Isolated(primaryStateFence))
								sequencer.Capture_unit
							} else {
								retireDueToExclusion(primaryState2, electorateAtRequest)
								sequencer.Capture_unit
							}
						} { nomination =>
							assert(nomination.term == primaryState2.currentTerm)

							// If excluded and not leading as ghost, then retire immediately.
							if !electorateAtRequest.isBoundIncluded && !this.isInstanceOf[Leader] then {
								retireDueToExclusion(primaryState2, electorateAtRequest)
								sequencer.Capture_unit
							}
							//							// If nominated candidate is an active leader, become/remain follower immediately without requiring a full discovery quorum.
							//							else if nomination.candidateRank == ER_LEADING then whenNominatingAnother(primaryState2, nomination)
							// If nominated candidate is other participant, become follower or isolated depending on whether the other is leading or not.
							else if nomination.candidateId != boundParticipantId then whenNominatingAnother(primaryState2, nomination)
							// If nomination is for myself and I am leading, abort the role update.
							else if this.ordinal == LEADER then sequencer.Capture_unit
							// If nomination is for myself and I am not leading, solicit ballots from all peers.
							else {
								val targetTerm = primaryState2.currentTerm.incremented
								for {
									primaryStateBumped <- primaryStateFence.advanceIf { (ps0: PrimaryState) =>
										if currentRole ne thisStatefulRole then Maybe.empty
										else Maybe(ps0.withTermAndVoteUpdated(targetTerm, Maybe(boundParticipantId)))
									}
									_ <- {
										if (currentRole ne thisStatefulRole) || primaryStateBumped.currentTerm < targetTerm then sequencer.Capture_unit
										else {
											val myStateInfoAtRequestBallot = syncStatefulStateInfo(primaryStateBumped)
											val inquires = for replierId <- electorateAtRequest.peers yield replierId.requestBallot(boundParticipantId, myStateInfoAtRequestBallot)
											for {
												quorumResult <- electorateAtRequest.accumulateVotingQuorum(myStateInfoAtRequestBallot, inquires)
												primaryState3 <- {
													Trace.trace(s"Replied ballots=${quorumResult.replies.zip(electorateAtRequest.peers).mkString("[", ", ", "]")}, latestTermSeen=${quorumResult.highestTermSeen}, outcome=${quorumResult.outcome}")
													updateTermIfLessThan(quorumResult.highestTermSeen) // Note that this may change the role.
												}
												_ <- {
													if haveToAbort then sequencer.Capture_unit
													else {
														// If the term was bumped (while waiting the votes from the other participants or due to a higher term seen in them), then the role update is responsibility of `StatefulRole.onTermBumped`; so abort this update. Restarting the role update here might collide with role changes caused by the bump.
														if primaryState3.currentTerm > primaryStateBumped.currentTerm then {
															assert(this.ordinal != LEADER) // because while leading the term should never change.
															sequencer.Capture_unit
														} else {
															quorumResult.outcome match {
																case _: VotingQuorumOutcome_Won =>
																	if assertionsEnabled then assert(nomination.candidateId == boundParticipantId)
																	val electorate3 = deriveElectorateFrom(primaryState3)
																	become(Leader(primaryState3.currentTerm, primaryState3, electorate3, primaryStateFence))
																	sequencer.Capture_unit
																case _: VotingQuorumOutcome_Lost =>
																	become(Isolated(primaryStateFence))
																	sequencer.Capture_unit
																case stale: VotingQuorumOutcome_Stale =>
																	Trace.trace(s"Restarting due to stale voting quorum outcome (${stale.higherTerm}).")
																	updateRole(primaryState3)
															}
														}
													}
												}
											} yield ()
										}
									}
								} yield ()
							}
						}
					}

					/** State Discovery Query: Inquires all peers in the provided [[Electorate]] how they are ([[ClusterBridge.howAreYou]]) and accumulates their replies into a [[DiscoveryQuorumResult]].\
					 * Pure query: performs zero mutations on [[PrimaryState]] or [[commitIndex]]. */
					inline def discoverPeersState(electorate: Electorate, stateInfo: StateInfo)(using Trace.Context): sequencer.Capture[DiscoveryQuorumResult[ParticipantId]] = {
						val inquiries = askHowOtherParticipantsAre(electorate.peers, stateInfo)
						electorate.accumulateDiscoveryQuorum(stateInfo, inquiries)
					}

					/** State Reconciliation Command: Ingests the discovery result by updating the term (if a higher term was seen), advancing the commit index (if absorptive), and checking for electorate shifts. */
					inline def reconcileDiscoveredState(electorateAtRequest: Electorate, discoveryResult: DiscoveryQuorumResult[ParticipantId])(using Trace.Context): sequencer.Capture[DiscoveryReconciliation] = {
						Trace.trace(s"Discovery replies=${discoveryResult.replies.zip(electorateAtRequest.peers).mkString("[", ", ", "]")}, latestTermSeen=${discoveryResult.highestTermSeen}, outcome=${discoveryResult.outcome}")
						for primaryState1 <- updateTermIfLessThan(discoveryResult.highestTermSeen) yield {
							if currentRole ne thisStatefulRole then DiscoveryReconciledRoleChanged
							else if absorbHigherCommitIndexFromPeers(primaryState1, discoveryResult.replies) then DiscoveryReconciledRestart(primaryState1, "commit index absorbed from peer")
							else {
								val electorate1 = deriveElectorateFrom(primaryState1)
								if electorate1 ne electorateAtRequest then DiscoveryReconciledRestart(primaryState1, s"electorate change (${electorateAtRequest.changeIndex}->${electorate1.changeIndex})")
								else DiscoveryReconciledReady(primaryState1, currentRole.syncStatefulStateInfo(primaryState1), discoveryResult.replies)
							}
						}
					}

					/** Starts a role update process by running state discovery, reconciliation, and local vote decision. */
					def start(primaryState1: PrimaryState): sequencer.Capture[Unit] = {
						incumbentUpdateRoleSerial = serial
						if currentRole ne thisStatefulRole then sequencer.Capture_unit
						else {
							val electorateAtRequest = deriveElectorateFrom(primaryState1)
							// If excluded and not leading as ghost, then retire immediately.
							if !electorateAtRequest.isBoundIncluded && !thisStatefulRole.isGhost then {
								retireDueToExclusion(primaryState1, electorateAtRequest)
								sequencer.Capture_unit
							} else {
								val stateInfo1 = syncStatefulStateInfo(primaryState1)
								for {
									discoveryResult <- discoverPeersState(electorateAtRequest, stateInfo1)
									_ <- {
										if haveToAbort then sequencer.Capture_unit
										else for {
											reconciliation <- reconcileDiscoveredState(electorateAtRequest, discoveryResult)
											_ <- {
												if haveToAbort then sequencer.Capture_unit
												else reconciliation match {
													case DiscoveryReconciledRoleChanged => sequencer.Capture_unit
													case restart: DiscoveryReconciledRestart =>
														Trace.trace(s"Restarting updateRole due to reconciliation: ${restart.reason}")
														updateRole(restart.primaryState)

													case ready: DiscoveryReconciledReady =>
														val myNomination = decideMyNomination(ready.primaryState, electorateAtRequest, ready.stateInfo, discoveryResult.outcome, ready.peersReplies)
														updateRoleKnowingMyNomination(ready.primaryState, electorateAtRequest, myNomination)
												}
											}
										} yield ()
									}
								} yield ()
							}
						}
					}

					// Coalesce the result of concurrent calls either, superseding ongoing executions started with obsolete StateInfo, or merging to the execution started with the same StateInfo.
					val resultCapture = updateRoleCoalescing.contend(true) {
						maybePreviousUpdateRoleExecution =>
							val myCurrentStateInfo = syncStatefulStateInfo(primaryState0)
							maybePreviousUpdateRoleExecution.fold {
								myStateInfoAtLastUpdateRoleStart = myCurrentStateInfo
								Trace.trace(s"No concurrent execution. StateInfo=$myCurrentStateInfo")
								start(primaryState0)
							} { previousUpdateRoleExecution =>
								if myCurrentStateInfo == myStateInfoAtLastUpdateRoleStart then {
									Trace.trace(s"Merging with incumbent execution. StateInfo=$myCurrentStateInfo")
									previousUpdateRoleExecution
								} else {
									Trace.trace(s"Superseding incumbent execution due to StateInfo change: old:$myStateInfoAtLastUpdateRoleStart, new=$myCurrentStateInfo")
									myStateInfoAtLastUpdateRoleStart = myCurrentStateInfo
									start(primaryState0)
								}
							}
					}
					resultCapture.andThen(
						_ => Trace.trace(s"Execution #$serial ended"),
						{
							case _: GracefullyReleased => Trace.trace(s"Execution #$serial canceled because the workspace was gracefully released.")
							case error => Trace.error(s"Execution #$serial failed unexpectedly.", error)
						}
					)
				}
			}

			/** Updates the [[Role]] of this [[ConsensusParticipant]] and then returns the [[sequencer.Capture]] returned by the [[Role.onCommandFromClient]] method applied to the updated [[Role]].
			 * @param command the [[ClientCommand]] submitted by the client.
			 * @param attemptFlag tracks whether this submission is an initial attempt, a redirect, or a leadership-vacated retry.
			 * @return a [[sequencer.Capture]] returned by [[Role.onCommandFromClient]] applied to the updated [[Role]]. */
			final def updateRoleAndThenCallsOnCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Context): sequencer.Capture[ResponseToClient] = {
				Trace.step("updateRoleAndThenCallsOnCommandFromClient") {
					Trace.trace(s"Current role=${RoleOrdinal_nameOf(ordinal)}, attemptFlag=$attemptFlag.")
					updateRole().transformWith(new sequencer.MonoTransformer[Unit, sequencer.Capture[ResponseToClient]] {
						override def mapSuccess(dummy: Unit): sequencer.Capture[ResponseToClient] = {
							if currentRole.ordinal >= FOLLOWER then {
								currentRole.onCommandFromClient(command, FIRST_ATTEMPT)
							} else {
								discardCommandQuietly(command)
								val nextAttemptFlag = if attemptFlag == REDIRECTED then LEADERSHIP_VACATED else attemptFlag
								currentRole match {
									case stateful: StatefulRole =>
										for primaryState <- stateful.primaryStateFence.causalAnchor() yield {
											val otherProbable = stateful.deriveElectorateFrom(primaryState).otherProbableParticipants
											val others = stateful match {
												case isolated: Isolated => isolated.maybeNominatedPeer.fold(otherProbable)(nominated => ListSet(nominated) ++ otherProbable)
												case _ => otherProbable
											}
											Unable(nextAttemptFlag, others)
										}

									case retiring: Retiring =>
										sequencer.Keeper(Unable(
											nextAttemptFlag,
											retiring.probableNewElectorateMembers ++ clusterBridge.getOtherProbableParticipants
										))

									case stateless =>
										sequencer.Keeper(Unable(nextAttemptFlag, clusterBridge.getOtherProbableParticipants))
								}
							}
						}

						override def mapError(e: Throwable): sequencer.Capture[ResponseToClient] = {
							discardCommandQuietly(command)
							sequencer.Failed(e)
						}
					})
				}
			}


			/** Derives the active [[Electorate]] state from the current [[PrimaryState]] and [[commitIndex]].
			 * Depends on, and updates, the [[latestDerivedElectorate]]. Also updates derived state stored in the [[Leader]] role when leading.
			 *
			 * CAUTION: the provided [[PrimaryState]] instance must be the current one. So, this method must be called only within the synchronous part of consumers subscribed synchronously to the [[sequencer.Capture]] returned by either [[sequencer.CausalFence.advance]]-like or [[sequencer.CausalFence.causalAnchor]] methods, passing the [[PrimaryState]] provided to the consumer. This requirement is needed because this method's side effects update derived state.
			 *  @note Accessing the current [[Electorate]] through this method ensures that the current [[Electorate]] is updated before any other derived-state update that depend on it.
			 * @param currentPrimaryState the current [[PrimaryState]].
			 * @return a [[Electorate]] derived from the provided [[PrimaryState]]. */
			final def deriveElectorateFrom(currentPrimaryState: PrimaryState)(using Context): Electorate = {
				assert(primaryStateFence.committedState.is(currentPrimaryState)) // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.

				val indexOfLatestElectorateChange = currentPrimaryState.indexOfLatestElectorateChange
				if indexOfLatestElectorateChange == 0 then latestDerivedElectorate.get
				else {
					val oldElectorate = latestDerivedElectorate.get
					val activeElectorateChange: ElectorateChange[ParticipantId] | Null = currentPrimaryState.latestElectorateChange.get match {
						case sec: SoleElectorateChange[ParticipantId] @unchecked =>
							if commitIndex >= indexOfLatestElectorateChange then sec
							else if sec.isCoupleOf(oldElectorate.backingElectorateChange) then null // null indicates to keep the current electorate as the active one.
							else sec.recreateCouple

						case jec: JointElectorateChange[ParticipantId] @unchecked =>
							jec
					}
					if activeElectorateChange == null || activeElectorateChange == oldElectorate.backingElectorateChange then oldElectorate
					else {
						val newElectorate = Electorate_from(activeElectorateChange, indexOfLatestElectorateChange, clusterBridge)
						latestDerivedElectorate = Maybe(newElectorate)
						val cro = currentRole.ordinal
						// Update the derived state stored in the `currentRole` instance. Only the Leader role has such state as of this writing.
						if cro == LEADER then currentRole.asInstanceOf[Leader].handleActiveElectorateChange(currentPrimaryState, oldElectorate, newElectorate, indexOfLatestElectorateChange)
						// Inform the cluster service and notify the listeners about the electorate change.
						clusterBridge.onActiveElectorateChanged(activeElectorateChange, indexOfLatestElectorateChange, cro)
						notifyListeners(_.onActiveElectorateChanged(cro, currentPrimaryState.currentTerm, indexOfLatestElectorateChange, activeElectorateChange))
						newElectorate
					}
				}
			}

			/** Queues an updater of the [[PrimaryState.currentTerm]] that does the following:
			 * - updates the [[PrimaryState.currentTerm]] if the provided [[Term]] is higher than it at the moment the updater is executed.
			 * - if the role is sensible to term updates, the [[currentRole]] is changed.
			 * @param seenTerm the [[Term]] to update the [[PrimaryState]] with, provided it is higher than the [[PrimaryState.currentTerm]] when the queued updater is executed. */
			final protected def updateTermIfLessThan(seenTerm: Term)(using Trace.Context): sequencer.Capture[PrimaryState] =
				Trace.step("updateTermIfLessThan") {
					val handler = new primaryStateFence.Updater[PrimaryState] with sequencer.MonoObserver[PrimaryState] {
						private var previousTerm: Term = PRE_INIT

						override def update(primaryState0: PrimaryState): Maybe[sequencer.Mono[PrimaryState]] = {
							previousTerm = primaryState0.currentTerm
							if currentRole.isInstanceOf[StatefulRole] && !currentRole.isVanishingGhostLeader && seenTerm > primaryState0.currentTerm then Maybe(primaryState0.withTermUpdated(seenTerm))
							else Maybe.empty
						}

						override def onSuccess(primaryState1: PrimaryState): Unit = {
							if primaryState1.currentTerm > previousTerm then currentRole match {
								case stateful: StatefulRole => stateful.handleTermUpdated(primaryState1, Maybe.empty)
								case _ =>
							}
						}

						override def onError(e: Throwable): Unit = ()
					}
					primaryStateFence.advanceIfWith(handler).andThen(handler)
				}

			/** Called by [[updateTermIfLessThan]] and [[handleAppendOutcome]] when the [[PrimaryState.currentTerm]] is updated because a higher term was observed.\
			 * The implementation should not mutate the [[PrimaryState]]
			 * @param primaryState the current [[PrimaryState]]
			 * @param maybeLeaderId the identifier of the leader, if known. */
			def handleTermUpdated(primaryState: PrimaryState, maybeLeaderId: Maybe[ParticipantId])(using Context): Unit = ()

			/** Retires this participant after observing an active [[Electorate]] that excludes it.\
			 * Transitions directly to [[Retiring]] when `excludingElectorate` is a [[SoleElectorate]] whose preceding electorate included this participant (requiring quiescence authorization), and transitions directly to [[Quiesced]] otherwise (when excluded by an earlier superseded change, never admitted as a [[Joining]] participant, or absent from a [[JointElectorate]]). Overridden by [[Leader.retireDueToExclusion]] for active leaders. */
			def retireDueToExclusion(primaryState: PrimaryState, excludingElectorate: Electorate)(using Trace.Context): Unit = {
				excludingElectorate match {
					case sole: SoleElectorate =>
						if sole.backingElectorateChange.oldParticipants.contains(boundParticipantId) then {
							become(Retiring(primaryState.currentTerm, sole.term, sole.changeIndex, sole.members))
						} else {
							become(Quiesced(Success(s"Not a member of the active sole electorate at index ${sole.changeIndex} or its preceding electorate.")))
						}
					case joint: JointElectorate =>
						become(Quiesced(Success(s"Not a member of the active joint electorate at index ${joint.changeIndex}.")))
				}
			}
		}

		//// QUIESCED ////

		/** A terminal [[Role]] that indicates this [[ConsensusParticipant]] service will be ready to be disposed after all the in-flight RPC calls it did have been heard.
		 *
		 * Taken when either:
		 *		- the bound participant has been excluded from the participant and completed its retirement.
		 *		- this [[ConsensusParticipant]] service was forcibly quiesced by executing the [[sequencer.Task]] returned by the [[quiesces]] method.
		 *		- an ineludible failure occurred. */
		private final class Quiesced(val motive: Try[String]) extends Role {
			override val ordinal: RoleOrdinal = QUIESCED
			override val rank: ElectionRank = ElectionRank_from(QUIESCED)

			/** A [[sequencer.Capture]] that is fulfilled when the all the allocated [[Workspace]]s are released. */
			def completed: sequencer.Capture[Unit] = workspaceReleaseCompletion

			override def handleEnter(previousRole: Role)(using Context): Unit = {
				Trace.step("Quiesced.onEnter") {
					notifyListeners(_.onBecameQuiesced(previousRole.ordinal, previousRole.getCommittedTerm, motive))
					clusterBridge.onQuiesced(motive)
				}
			}


			override def syncLocalStateInfo(maybePrimaryState: Maybe[PrimaryState])(using Context): StateInfo = {
				buildIneligibleInfo(PRE_INIT)
			}

			override def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[StateInfo] = {
				sequencer.Keeper(syncStatelessStateInfo())
			}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot] = {
				yieldsBlankBallot(PRE_INIT)
			}

			override def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				if !isBatchAlreadyConsumed then discardCommandRecordsQuietly(batch)
				sequencer.Keeper(AppendResult_Rejected(PRE_INIT, Long.MaxValue, ordinal))
			}

			/** Rejects inbound snapshot installations immediately while closing `snapshot` and discarding `batch` commands unless ownership was already transferred before re-dispatching to [[Quiesced]]. */
			override def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false, isSnapshotAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				if !isSnapshotAlreadyConsumed then snapshot.stateMachineSnapshot.close()
				if !isBatchAlreadyConsumed then discardCommandRecordsQuietly(batch)
				sequencer.Keeper(AppendResult_Rejected(PRE_INIT, Long.MaxValue, ordinal))
			}

			/** @inheritdoc
			 * This implementation responds with a rejection that propagates the received `attemptFlag` or-ing the [[FALLBACK]] bit to alert the participant with which the client would try next.
			 * Why the [[FALLBACK]] bit? Because the behavior of a [[Quiesced]] and a non-existent participant should be similar, given [[Quiesced]] is just a transient state before becoming inexistent. */
			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				discardCommandQuietly(command)
				sequencer.Keeper(Unable(attemptFlag | FALLBACK, clusterBridge.getOtherProbableParticipants))
			}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				sequencer.Keeper(ElectorateChangeResponse.Stopped())
			}
		}

		private def Quiesced(motive: Try[String]): Maybe[Quiesced] = {
			if currentRole.ordinal == QUIESCED then Maybe.empty
			else Maybe(new Quiesced(motive))
		}

		//// RETIRING ////

		/** A transitional [[Role]] before [[Quiesced]] to which a participant transitions to when a [[SoleElectorateChange]] that excludes it becomes active.\
		 * The life of this [[Role]] last until a stable [[Leader]] of a subsequent [[Term]] authorizes this participant to quiesce.\
		 * This [[Role]] is part of the **Retiring Quorum-Buffering** mechanism.\
		 * The purpose of this mechanism is to maintain the quorum safety of the old participant set during joint consensus.\
		 * By holding excluded participants in the [[RETIRING]] role, the system ensures they contribute toward the old set's quorum. Although they do not cast a specific vote, they effectively lower the required threshold of active votes by one, acting as a neutral "don't care" participant until a succeeding leader establishes a stable majority in the new electorate.\
		 * While in this role, the participant is stateless and waits for quiescence authorization from an incoming stable leader (or from its own prior leadership if its active electorate vanished). All retirement replication pipelines are encapsulated within and driven by the [[Leader]] role while active, ensuring followers commit the excluding change before ghost leader retirement.\
		 * @param finalTerm the [[Term]] during which this participant became [[Retiring]]. Used for [[AppendResult]] responses and as argument for the [[NotificationListener.onRetiring]] method.
		 * @param termAtExcludingElectorateIndex the [[Term]] of the [[SoleElectorateChange]] that excluded this participant causing its retirement. This is the term that a [[Retiring]] participant exposes in [[StateInfo]] during elections.
		 * @param excludingElectorateIndex the index of the [[SoleElectorateChange]] that excluded this participant causing its retirement.
		 * @param newElectorateMembers The members of the [[SoleElectorateChange]] that excluded this participant. */
		private final class Retiring(val finalTerm: Term, val termAtExcludingElectorateIndex: Term, val excludingElectorateIndex: RecordIndex, val newElectorateMembers: IArray[ParticipantId]) extends Role { thisRetiring =>
			override val ordinal: RoleOrdinal = RETIRING
			override val rank: ElectionRank = ElectionRank_from(RETIRING)

			if assertionsEnabled then assert(!newElectorateMembers.contains(boundParticipantId))

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				notifyListeners(_.onRetiring(previous.ordinal, finalTerm))
				becomeQuiescedIfEligible(excludingElectorateIndex)
			}


			override def syncLocalStateInfo(maybePrimaryState: Maybe[PrimaryState])(using Context): StateInfo = {
				if !stateInfoExposedInLastInteraction.matchesValues(termAtExcludingElectorateIndex, rank, termAtExcludingElectorateIndex, excludingElectorateIndex, termAtExcludingElectorateIndex, excludingElectorateIndex) then {
					stateInfoExposedInLastInteraction = StateInfo(termAtExcludingElectorateIndex, rank, termAtExcludingElectorateIndex, excludingElectorateIndex, termAtExcludingElectorateIndex, excludingElectorateIndex)
				}
				stateInfoExposedInLastInteraction
			}

			override def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[StateInfo] = {
				sequencer.Keeper(syncStatelessStateInfo())
			}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot] = {
				yieldsBlankBallot(termAtExcludingElectorateIndex)
			}

			def probableNewElectorateMembers: ListSet[ParticipantId] = {
				val builder = ListSet.newBuilder[ParticipantId]
				if quiescenceGrantor.isDefined && newElectorateMembers.contains(quiescenceGrantor.get) then builder.addOne(quiescenceGrantor.get)
				builder.addAll(newElectorateMembers).result()
			}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				sequencer.Keeper(ElectorateChangeResponse.Excluded(probableNewElectorateMembers))
			}

			/** @inheritdoc
			 * This implementation responds with a rejection that propagates the received `attemptFlag`. */
			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				discardCommandQuietly(command)
				sequencer.Keeper(Unable(
					attemptFlag,
					probableNewElectorateMembers ++ clusterBridge.getOtherProbableParticipants
				))
			}

			override def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				// Check if the received records contain a later [[ElectorateChange]] that includes this participant.
				if doesAnElectorateChangeExistIn(prevRecordIndex + 1, batch) then {
					// If yes, become starting and redirect the append records request to the new role.
					become(Starting)
						.onAppendRecords(inquirerId, inquirerTerm, prevRecordIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit, isBatchAlreadyConsumed)
				} else {
					// If not, discard batch commands and return a rejection.
					if !isBatchAlreadyConsumed then discardCommandRecordsQuietly(batch)
					sequencer.Keeper(AppendResult_Rejected(finalTerm, excludingElectorateIndex + 1, ordinal))
				}
			}

			/** Tells whether any of the provided records is an [[ElectorateChange]] that re-includes this participant strictly after the [[excludingElectorateIndex]].
			 * @param offset the [[RecordIndex]] of the first record.
			 * @param records the records to search in. */
			private def doesAnElectorateChangeExistIn(offset: RecordIndex, records: IArray[Record]): Boolean = {
				val excludingElectorateRelativeIndex = (thisRetiring.excludingElectorateIndex - offset).toInt
				var relativeIndex = records.length - 1
				while relativeIndex >= 0 && relativeIndex > excludingElectorateRelativeIndex do {
					records(relativeIndex) match {
						case ec: ElectorateChange[ParticipantId] @unchecked if ec.newParticipants.contains(boundParticipantId) => return true
						case _ => relativeIndex -= 1
					}
				}
				false
			}

			/** Evaluates an inbound snapshot installation against post-exclusion log entries, promoting back to [[Starting]] on re-inclusion or rejecting with the exclusion boundary while releasing unadopted payloads. */
			override def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false, isSnapshotAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				// Check if the received records or the snapshot contain a later [[ElectorateChange]] that includes this participant.
				if doesAnElectorateChangeExistIn(snapshot.lastIncludedRecordIndex + 1, batch)
					|| snapshot.latestElectorateChangeIndex > excludingElectorateIndex && snapshot.latestElectorateChange.newParticipants.contains(boundParticipantId)
				then {
					// If yes, become starting and redirect the install snapshot request to the new role.
					become(Starting).onInstallSnapshot(inquirerId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit, isBatchAlreadyConsumed, isSnapshotAlreadyConsumed)
				} else {
					// If not, release snapshot if unadopted, discard batch commands if unconsumed, and return a rejection.
					if !isSnapshotAlreadyConsumed then snapshot.stateMachineSnapshot.close()
					if !isBatchAlreadyConsumed then discardCommandRecordsQuietly(batch)
					sequencer.Keeper(AppendResult_Rejected(finalTerm, excludingElectorateIndex + 1, ordinal))
				}
			}
		}

		/**
		 * @param finalTerm the [[Term]] during which this participant became [[Retiring]]. Used only as argument for the [[NotificationListener.onRetiring]] method, and [[AppendResult]] responses.
		 * @param termAtExcludingElectorateIndex the [[Term]] of the [[SoleElectorateChange]] that excluded this participant causing its retirement. This is the term that a [[Retiring]] participant exposes in [[StateInfo]] during elections.
		 * @param excludingElectorateIndex the index of the [[SoleElectorateChange]] that excluded this participant causing its retirement.
		 * @param newElectorateMembers the electorate of the [[SoleElectorateChange]] that excluded this participant. */
		private def Retiring(finalTerm: Term, termAtExcludingElectorateIndex: Term, excludingElectorateIndex: RecordIndex, newElectorateMembers: IArray[ParticipantId]): Maybe[Retiring] = {
			currentRole match {
				case retiring: Retiring if retiring.excludingElectorateIndex == excludingElectorateIndex && retiring.termAtExcludingElectorateIndex == termAtExcludingElectorateIndex && retiring.finalTerm == finalTerm => Maybe.empty
				case _ => Maybe(new Retiring(finalTerm, termAtExcludingElectorateIndex, excludingElectorateIndex, newElectorateMembers))
			}
		}

		//// STARTING ////

		/** The behavior when the participant has the [[STARTING]] role. This is a transitory role during which the participant state is initialized.
		 * When initialization is completed it transitions to the [[Isolated]] or [[Joining]] state. */
		private final class Starting extends Role { thisStarting =>
			override val ordinal: RoleOrdinal = STARTING
			override val rank: ElectionRank = ElectionRank_from(STARTING)
			/** Is fulfilled after initializing this [[ConsensusParticipant]] and becoming another [[Role]]: [[Joining]], [[Isolated]], or [[Quiesced]]. */
			private val startingCompletedCovenant: sequencer.Captor[Maybe[PrimaryState]] = sequencer.Captor()

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				Trace.step("Starting.onEnter") {
					notifyListeners(_.onStarting(previous.ordinal))

					/** Handles an unexpected startup failure while awaiting barriers, loading the workspace, or recovering the state-machine watermark.\
					 * Transitions to [[Quiesced]] only if this [[Starting]] instance is still the [[currentRole]].
					 * @param e the failure observed during startup. */
					def handleStartupError(e: Throwable): Unit = {
						Trace.error(s"$boundParticipantId: Unexpected error while loading the consensus-service's workspace or recovering state machine:", e)
						if currentRole eq thisStarting then become(Quiesced(Failure(e)))
						startingCompletedCovenant.captureSync(Maybe.empty)
					}

					// Await any prior workspace release, decoupled command/snapshot applier, and takeSnapshot execution before touching durable storage or StateMachine state.
					val barrierCapture = for {
						_ <- workspaceReleaseCompletion.reconcile
						_ <- decoupledCommandsApplierCompletion.reconcile
						_ <- inFlightTakeSnapshotCompletion.reconcile
					} yield ()

					barrierCapture.triggerSync(new sequencer.MonoObserver[Unit] {
						override def onSuccess(dummy: Unit): Unit = {
							// currentRole may have transitioned to Quiesced via quiesce() while awaiting the startup barrier.
							if currentRole ne thisStarting then {
								startingCompletedCovenant.captureSync(Maybe.empty)
							} else {
								// Separate invoking storage.load from triggerSync so synchronous non-fatal throws transition cleanly via handleStartupError.
								val loadCapture =
									try storage.load
									catch {
										case NonFatal(e) =>
											handleStartupError(e)
											return
									}
								loadCapture.triggerSync(new sequencer.MonoObserver[WS] {
									override def onSuccess(loadedWorkspace: WS): Unit = {
										if currentRole ne thisStarting then {
											workspaceReleaseCompletion = workspaceReleaseCompletion.reconcile.flatMap(_ => releaseWorkspaceCallback(loadedWorkspace))
											startingCompletedCovenant.captureSync(Maybe.empty)
										} else {
											// Separate invoking recoverIndexOfLastAppliedCommand from triggerSync so synchronous non-fatal throws release loadedWorkspace and quiesce cleanly.
											val recoverCapture =
												try machine.recoverIndexOfLastAppliedCommand
												catch {
													case NonFatal(e) =>
														// Schedule workspace release before calling handleStartupError because machine.recoverIndexOfLastAppliedCommand threw before PrimaryState took ownership.
														workspaceReleaseCompletion = workspaceReleaseCompletion.reconcile.flatMap(_ => releaseWorkspaceCallback(loadedWorkspace))
														handleStartupError(e)
														return
												}
											recoverCapture.triggerSync(new sequencer.MonoObserver[RecordIndex] {
												override def onSuccess(recoveredHighestAppliedCommandIndex: RecordIndex): Unit = {
													if currentRole ne thisStarting then {
														workspaceReleaseCompletion = workspaceReleaseCompletion.reconcile.flatMap(_ => releaseWorkspaceCallback(loadedWorkspace))
														startingCompletedCovenant.captureSync(Maybe.empty)
													} else {
														val primaryState = new PrimaryState(loadedWorkspace, coordinatingStorage, releaseWorkspaceCallback, retireSnapshotSource, retireClientCommand)
														val indexOfLatestElectorateChange = primaryState.indexOfLatestElectorateChange
														val snapshotCommitIndex = loadedWorkspace.latestSnapshot.fold(0L)(_.lastIncludedRecordIndex)
														highestAppliedCommandIndex = recoveredHighestAppliedCommandIndex
														commitIndex = recoveredHighestAppliedCommandIndex.max(snapshotCommitIndex)
														if indexOfLatestElectorateChange == 0 then {
															loadedWorkspace.setTermAndVote(PRE_INIT, Maybe.empty)
															if maybeInitialParticipants.isDefined && !maybeInitialParticipants.get.contains(boundParticipantId) then {
																workspaceReleaseCompletion = workspaceReleaseCompletion.reconcile.flatMap(_ => releaseWorkspaceCallback(loadedWorkspace))
																become(Quiesced(Success(s"Start-up aborted because this ConsensusParticipant instance does not belong to the initial cluster-electorate.")))
																startingCompletedCovenant.captureSync(Maybe.empty)
															} else {
																val isSeed = maybeInitialParticipants.isDefined
																val newParticipants = maybeInitialParticipants.getOrElse(Set.empty)
																val rulingElectorateChange = new JointElectorateChange[ParticipantId](PRE_INIT, "Initial-Electorate", Set.empty, newParticipants)
																val electorate = Electorate_from(rulingElectorateChange, indexOfLatestElectorateChange, clusterBridge)
																latestDerivedElectorate = Maybe(electorate)
																val primaryStateFence = CausalFence[PrimaryState, sequencer.type](sequencer)(primaryState)
																notifyListeners(_.onStarted(previous.ordinal, primaryState.currentTerm, rulingElectorateChange, isSeed))
																if isSeed then become(Isolated(primaryStateFence))
																else become(Joining(primaryStateFence))
																startingCompletedCovenant.captureSync(Maybe(primaryState))
															}
														} else {
															val rulingElectorateChange = primaryState.latestElectorateChange.get match {
																// If the top electorate change in the log is a sole-kind one, then the previous joint electorate change rules until the commitIndex crosses the index of the top sole-kind one.
																case sec: SoleElectorateChange[ParticipantId] @unchecked =>
																	if commitIndex >= indexOfLatestElectorateChange then sec
																	else sec.recreateCouple

																// If the top electorate change in the log is a joint one, then it rules immediately.
																case jec: JointElectorateChange[ParticipantId] @unchecked =>
																	jec
															}
															val electorate = Electorate_from(rulingElectorateChange, indexOfLatestElectorateChange, clusterBridge)
															latestDerivedElectorate = Maybe(electorate)
															val primaryStateFence = CausalFence[PrimaryState, sequencer.type](sequencer)(primaryState)
															notifyListeners(_.onStarted(previous.ordinal, primaryState.currentTerm, rulingElectorateChange, false))
															if electorate.isBoundIncluded then become(Isolated(primaryStateFence))
															else become(Joining(primaryStateFence))
															// Eagerly start the applier when durable snapshot/log commits outpace the recovered watermark so crash recovery converges even on an idle cluster.
															if commitIndex > highestAppliedCommandIndex && decoupledCommandsApplierCompletion.isCompleted then {
																currentRole match {
																	case stateful: StatefulRole => stateful.startApplyingCommittedCommands(primaryState, mustInstallSnapshot = false)
																	case _ => ()
																}
															}
															startingCompletedCovenant.captureSync(Maybe(primaryState))
														}
													}
												}

												override def onError(e: Throwable): Unit = {
													workspaceReleaseCompletion = workspaceReleaseCompletion.reconcile.flatMap(_ => releaseWorkspaceCallback(loadedWorkspace))
													handleStartupError(e)
												}
											})
										}
									}

									override def onError(e: Throwable): Unit = handleStartupError(e)
								})
							}
						}

						override def onError(e: Throwable): Unit = handleStartupError(e)
					})
				}
			}

			override def syncLocalStateInfo(maybePrimaryState: Maybe[PrimaryState])(using Context): StateInfo = {
				buildIneligibleInfo(maybePrimaryState.fold(PRE_INIT)(_.currentTerm))
			}

			override def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[StateInfo] = {
				for {
					_ <- startingCompletedCovenant
					response <- currentRole.onHowAreYou(inquirerId, inquirerInfo)
				} yield response
			}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot] = {
				for {
					_ <- startingCompletedCovenant
					response <- currentRole.onRequestBallot(inquirerId, inquirerInfo)
				} yield response
			}

			override def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				for {
					_ <- startingCompletedCovenant
					response <- currentRole.onAppendRecords(inquirerId, inquirerTerm, prevRecordIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit, isBatchAlreadyConsumed)
				} yield response
			}

			/** Defers inbound snapshot installation behind [[startingCompletedCovenant]] and delegates with `isBatchAlreadyConsumed` and `isSnapshotAlreadyConsumed` preserved once startup completes. */
			override def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term, isBatchAlreadyConsumed: Boolean = false, isSnapshotAlreadyConsumed: Boolean = false)(using Trace.Context): sequencer.Capture[AppendResult] = {
				for {
					_ <- startingCompletedCovenant
					response <- currentRole.onInstallSnapshot(inquirerId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit, isBatchAlreadyConsumed, isSnapshotAlreadyConsumed)
				} yield response
			}

			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				for {
					_ <- startingCompletedCovenant
					rtc <- currentRole.onCommandFromClient(command, attemptFlag)
				} yield rtc
			}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				for {
					_ <- startingCompletedCovenant
					response <- currentRole.requestElectorateChange(requestId, desiredParticipantsSet)
				} yield response
			}
		}

		private def Starting: Maybe[Starting] = {
			currentRole match {
				case starting: Starting => Maybe.empty
				case _ => Maybe(new Starting)
			}
		}

		//// JOINING ////

		private final class Joining(psf: CausalFence[PrimaryState, sequencer.type]) extends StatefulRole(psf) { thisJoining =>
			/** The ordinal corresponding to this [[Role]] */
			override val ordinal: RoleOrdinal = JOINING
			override val rank: ElectionRank = ElectionRank_from(JOINING)

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				notifyListeners(_.onJoining(previous.ordinal))
			}

			override def decideMyNomination(primaryState: PrimaryState, electorate: Electorate, stateInfo: StateInfo, outcome: DiscoveryQuorumOutcome, peersReplies: IArray[Try[StateInfo]])(using Trace.Context): Maybe[CandidateNomination[ParticipantId]] = {
				Maybe.empty
			}

			override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo)(using Trace.Context): sequencer.Capture[Ballot] = {
				for {
					primaryState <- primaryStateFence.causalAnchor()
					response <- {
						if currentRole ne thisJoining then currentRole.onRequestBallot(inquirerId, inquirerInfo)
						else yieldsBlankBallot(primaryState.currentTerm)
					}
				} yield response
			}

			/** @inheritdoc
			 * This implementation responds with a rejection that propagates the received `attemptFlag`. */
			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				discardCommandQuietly(command)
				sequencer.Keeper(Unable(attemptFlag, latestDerivedElectorate.fold(clusterBridge.getOtherProbableParticipants)(_.otherProbableParticipants)))
			}

			override def requestElectorateChange(primaryState: PrimaryState, requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Trace.Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				sequencer.Keeper(ElectorateChangeResponse.CatchingUp(ListSet.from(deriveElectorateFrom(primaryState).peers)))
			}
		}

		private def Joining(psf: CausalFence[PrimaryState, sequencer.type]): Maybe[Joining] = {
			currentRole match {
				case joining: Joining if joining.primaryStateFence eq psf => Maybe.empty
				case _ => Maybe(new Joining(psf))
			}
		}

		//// ISOLATED ////

		/**
		 * Behavior when the participant has the [[ISOLATED]] role. Taken when reachability to a majority of the participants was not achieved or after the [[STARTING]] role has completed.
		 * The participant transitions to this state after [[Starting]] or when reachability to other participants drops below [[smallestMajority]].
		 * This state is abandoned when a majority of the participants are reachable.
		 * [[Ballot]]s cast by participants in this state are ignored.
		 */
		private class Isolated(psf: CausalFence[PrimaryState, sequencer.type], var maybeNominatedPeer: Maybe[ParticipantId] = Maybe.empty) extends StatefulRole(psf) { thisIsolated =>
			override val ordinal: RoleOrdinal = ISOLATED
			override val rank: ElectionRank = ElectionRank_from(ISOLATED)

			/**
			 * The main loop of the isolated state.
			 * It checks if the current term leader is reachable or the reachable participants including itself are the majority.
			 * If so, it becomes a follower or a candidate respectively.
			 * If not, it stays in the isolated state and checks again after a while.
			 */
			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				notifyListeners(_.onBecameIsolated(previous.ordinal, psf.committedState.fold(PRE_INIT)(_ => PRE_INIT)(_.currentTerm)))
			}

			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				checkWithin()
				primaryStateFence.causalAnchor().transformWith(new sequencer.MonoTransformer[PrimaryState, sequencer.Capture[ResponseToClient]] {
					override def mapSuccess(primaryState: PrimaryState): sequencer.Capture[ResponseToClient] = {
						if currentRole ne thisIsolated then currentRole.onCommandFromClient(command, attemptFlag)
						else updateRoleAndThenCallsOnCommandFromClient(command, attemptFlag)
					}

					override def mapError(e: Throwable): sequencer.Capture[ResponseToClient] = {
						discardCommandQuietly(command)
						sequencer.Failed(e)
					}
				})
			}

			override def requestElectorateChange(primaryState0: PrimaryState, requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				Trace.trace(s"Updating role from ${RoleOrdinal_nameOf(currentRole.ordinal)} due toan electorate change request. ")
				for {
					_ <- updateRole(primaryState0) // TODO consider making updateRole return the current primary state, so that the causalAnchor method call is not needed here (and other places also).
					primaryState <- primaryStateFence.causalAnchor()
					response <- {
						if currentRole ne thisIsolated then currentRole.requestElectorateChange(requestId, desiredParticipants)
						else {
							val electorate = deriveElectorateFrom(primaryState)
							val baseSuggested = ListSet.from(electorate.peers) ++ electorate.members
							val suggested = maybeNominatedPeer.fold(baseSuggested)(nominated => ListSet(nominated) ++ baseSuggested)
							sequencer.Keeper(ElectorateChangeResponse.Secluded(suggested))
						}
					}
				} yield response
			}
		}

		private def Isolated(psf: CausalFence[PrimaryState, sequencer.type], maybeNominatedPeer: Maybe[ParticipantId] = Maybe.empty): Maybe[Isolated] = {
			currentRole match {
				case isolated: Isolated if isolated.ordinal == ISOLATED && (isolated.primaryStateFence eq psf) =>
					isolated.maybeNominatedPeer = maybeNominatedPeer
					Maybe.empty
				case _ => Maybe(new Isolated(psf, maybeNominatedPeer))
			}
		}

		//// ABDICATING ////

		/** A transitional [[Role]] that:
		 *		- always comes immediately after [[Leader]] when a later [[Term]] is seen in a [[StateInfo]] of a peer or during higher-term replication handling;
		 *		- updates the [[Term]] to the provided one, and then transitions to [[Isolated]] or [[Retiring]] (when autonomous), or awaits the caller to resolve the target role (when non-autonomous).
		 *
		 * When `autonomous` is true, it behaves as [[Isolated]] except that, in the [[handleEnter]] life-cycle stage it enqueues an updater of the [[PrimaryState.currentTerm]] that sets it to the latest [[Term]] seen if not already; and then transitions to [[Retiring]] if this participant is excluded from the active [[Electorate]], or to [[Isolated]] otherwise.
		 * When `autonomous` is false, it represents the truthful abdication state during synchronous replication outcome handling while the caller updates the commit bounds, derives the electorate, and transitions to the target role.
		 *
		 * @param endedTerm the [[Term]] that concluded, during which this participant acted as [[Leader]].
		 * @param autonomous whether this role should self-drive term update and state resolution via [[primaryStateFence]].
		 * TODO Consider replacing this class with a method that transitions to [[Isolated]] or [[Retiring]] in a synchronous manner, and then enqueues a term update. The problem with the current class approach is the incorrect isolated-like behavior during the transition to retiring.
		 */
		private final class Abdicating(endedTerm: Term, latestTermSeen: Term, psf: CausalFence[PrimaryState, sequencer.type], autonomous: Boolean = true) extends Isolated(psf) { thisAbdicating =>
			override val ordinal: RoleOrdinal = ABDICATING

			override val rank: ElectionRank = ElectionRank_from(ABDICATING)

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				notifyListeners(_.onAbdicating(endedTerm))

				if autonomous then {
					val handler = new primaryStateFence.Updater[PrimaryState] with sequencer.MonoObserver[PrimaryState] {
						override def update(primaryState0: PrimaryState): Maybe[sequencer.Mono[PrimaryState]] = {
							if primaryState0.currentTerm >= latestTermSeen then Maybe.empty
							else Maybe(primaryState0.withTermUpdated(latestTermSeen))
						}

						override def onSuccess(primaryState1: PrimaryState): Unit = {
							if currentRole eq thisAbdicating then {
								// check if excluded from the new electorate.
								val updatedElectorate = deriveElectorateFrom(primaryState1)
								// if excluded, become Retiring
								if !updatedElectorate.isBoundIncluded then retireDueToExclusion(primaryState1, updatedElectorate)
								// else, become Isolated
								else become(Isolated(primaryStateFence))
							}
						}

						override def onError(e: Throwable): Unit = {
							e match {
								case _: GracefullyReleased =>
									Trace.debug(s"$boundParticipantId: Term update during abdication cancelled because workspace was gracefully released.")
								case other =>
									Trace.error(s"$boundParticipantId: Fatal error updating term during abdication:", other)
							}
							become(Quiesced(Failure(e)))
						}
					}
					primaryStateFence.advanceIfWith(handler).triggerSync(handler)
				}
			}
		}

		private def Abdicating(endedTerm: Term, latestTermSeen: Term, psf: CausalFence[PrimaryState, sequencer.type], autonomous: Boolean = true): Maybe[Abdicating] = {
			Maybe(new Abdicating(endedTerm, latestTermSeen, psf, autonomous))
		}

		//// FOLLOWER ////

		/**
		 * Behavior when the participant has the follower role. Taken when reachability to a majority of the participants is achieved and one of them has the [[Leader]] role and is in a higher or equal term.
		 *
		 * In this state, the participant acknowledges the specified leader.
		 * @param term the [[Term]] during which the followed participant is the leader. This field exists to differentiate [[Follower]] instances. // TODO explain why is necessary to differentiate them.
		 * @param followeeId The ID of the participant this follower is following.
		 */
		private final class Follower(val term: Term, val followeeId: ParticipantId, psf: CausalFence[PrimaryState, sequencer.type]) extends StatefulRole(psf) { thisFollower =>
			override val ordinal: RoleOrdinal = FOLLOWER
			override val rank: ElectionRank = ElectionRank_from(FOLLOWER)

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				notifyListeners(_.onBecameFollower(previous.ordinal, term, followeeId))
			}

			override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				primaryStateFence.causalAnchor().transformWith(new sequencer.MonoTransformer[PrimaryState, sequencer.Capture[ResponseToClient]] {
					override def mapSuccess(primaryState: PrimaryState): sequencer.Capture[ResponseToClient] = {
						if currentRole ne thisFollower then currentRole.onCommandFromClient(command, attemptFlag)
						else if attemptFlag == FIRST_ATTEMPT then {
							discardCommandQuietly(command)
							sequencer.Keeper(RedirectTo(ListSet(followeeId) ++ deriveElectorateFrom(primaryState).otherProbableParticipants))
						} else updateRoleAndThenCallsOnCommandFromClient(command, attemptFlag)
					}

					override def mapError(e: Throwable): sequencer.Capture[ResponseToClient] = {
						discardCommandQuietly(command)
						sequencer.Failed(e)
					}
				})
			}

			override def requestElectorateChange(primaryState0: PrimaryState, requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				Trace.trace(s"Updating role from ${RoleOrdinal_nameOf(currentRole.ordinal)} due toan electorate change request.")
				for {
					_ <- updateRole(primaryState0)
					primaryState1 <- primaryStateFence.causalAnchor()
					response <- {
						if currentRole ne thisFollower then currentRole.requestElectorateChange(requestId, desiredParticipants)
						else sequencer.Keeper(ElectorateChangeResponse.AskTheLeader(ListSet(followeeId) ++ deriveElectorateFrom(primaryState1).members))
					}
				} yield response
			}

			override def handleTermUpdated(primaryState: PrimaryState, maybeLeaderId: Maybe[ParticipantId])(using Context): Unit = {
				become(maybeLeaderId.fold(Isolated(primaryStateFence))(Follower(primaryState.currentTerm, _, primaryStateFence)))
			}
		}

		private def Follower(term: Term, leaderId: ParticipantId, psf: CausalFence[PrimaryState, sequencer.type]): Maybe[Follower] = {
			currentRole match {
				case follower: Follower if follower.term == term && follower.followeeId == leaderId && (follower.primaryStateFence eq psf) => Maybe.empty
				case _ => Maybe(new Follower(term, leaderId, psf))
			}
		}

		//// LEADER ////

		/**
		 * Behavior when the participant has the [[LEADER]] role. Taken when reachability to a majority of the participants is achieved, none of them is a [[Leader]] with higher or equal term, and wins the new leader election.
		 *
		 * In this state, the participant coordinates consensus decisions.
		 * @param leadedTerm the [[Term]] owned by this [[Leader]] instance.
		 * @param initialPrimaryState the current [[PrimaryState]] when this [[Leader]] instance was created. Intended to be used in the [[handleEnter]] method only. Do not use elsewhere.
		 * @param initialElectorate the active [[Electorate]] when this [[Leader]] instance was created. Intended to be used in the [[handleEnter]] method only. Do not use elsewhere.
		 * @param wsf the [[CausalFence]] that must be used to ensure causal ordering of the state updates. It must be propagated to subsequent [[StatefulRole]] instances.
		 * TODO replace the `initialPrimaryState` parameter with what is obtained from it. Storing an instance of [[PrimaryState]] is error prone.
		 */
		private final class Leader(val leadedTerm: Term, initialPrimaryState: PrimaryState, initialElectorate: Electorate, wsf: CausalFence[PrimaryState, sequencer.type]) extends StatefulRole(wsf) { thisLeader =>
			/** The outcome of the [[sequencer.Capture]] returned by a call to [[ClusterBridge.appendRecords]]. */
			private type AppendResponse = (Int, AppendResult)

			override val ordinal: RoleOrdinal = LEADER
			override val rank: ElectionRank = ElectionRank_from(LEADER)

			override def diagnosticInfo: RoleDiagnostic = {
				val electorate = latestDerivedElectorate.get
				val progress = electorate.peers.mapWithIndex { (peerId, idx) =>
					val lp = learnerProgressByIndex(idx)
					PeerProgressDiagnostic(peerId, lp.highestRecordIndexKnownToBeAppended, lp.highestRecordIndexKnowToBeCommitted)
				}
				LeaderRoleDiagnostic(ordinal, electorate.backingElectorateChange, progress)
			}

			private var learnerProgressByIndex: IArray[LearnerProgress] = IArray.tabulate(initialElectorate.peers.size)(_ => new LearnerProgress(initialPrimaryState.firstEmptyRecordIndex))

			/** Tracks the replication progress of peers that the leader is actively driving toward retirement, each represented by a [[LearnerProgress]].\
			 * Entries are populated by [[Leader.driveTheRetirements]] when the leader advances its commit watermark past a [[SoleElectorateChange]] (fulfilling a [[ConsensusParticipant.requestElectorateChange]] call) that excludes standing peers whose tracked committed index has not yet reached that record's [[RecordIndex]].\
			 * An entry is removed when the leader: (1) determines from received acknowledgments that the learner's committed index has reached or exceeded the excluding change index; (2) receives an append rejection indicating the peer has already entered [[Retiring]] or [[Quiesced]]; (3) exhausts [[retiringParticipantMaxRetriesUnderEmptyElectorate]] consecutive unreachable replication attempts while leading as a ghost under an empty active electorate; or (4) activates a subsequent configuration change that re-includes the participant in the cluster. */
			private val retiringLearnersById: mutable.Map[ParticipantId, LearnerProgress] = mutable.Map.empty

			/** Tracks participants whose retirement pipelines were decommissioned due to unreachable retry exhaustion under an empty electorate.
			 * These participants are skipped when authorizing quiescence because their commit watermarks were never advanced to the excluding SEC. */
			private val decommissionedRetirees: mutable.Set[ParticipantId] = mutable.Set.empty

			/** Memorizes the token for the pending wake-up used to retry failed calls to [[permitQuiescence]]. Needed to be able to cancel the retry. */
			private var retryPermitQuiescenceWakeUpToken: Maybe[WakeUpToken] = Maybe.empty
			private var allPermitQuiescenceAcknowledgesSubscription: Maybe[sequencer.Subscription] = Maybe.empty

			/** Knows the participants that are waiting for an acknowledgment to the quiescence authorizations, and the corresponding [[RecordIndex]] of the [[SoleElectorateChange]] for which the permission granted. */
			private val nonAcknowledgedQuiescencePermissions: mutable.Map[ParticipantId, RecordIndex] = mutable.Map.empty

			/** Tracks participants that have acknowledged quiescence authorization from this leader.
			 * These participants are omitted from subsequent quiescence authorizations within this tenure. */
			private val acknowledgedQuiescencePermissions: mutable.Set[ParticipantId] = mutable.Set.empty

			/** Either, the index of the [[SoleElectorateChange]] that excluded this leading participant causing it to become a ghost leader, or zero if in joint consensus or not excluded.
			 * Set by the [[Leader.driveTheRetirements]] method, which is called by [[deriveElectorateFrom]] when the active [[Electorate]] changes from a [[JointElectorate]] to a [[SoleElectorate]]. */
			private var indexOfSecThatExcludedMe: RecordIndex = 0

			/** Memorizes the index of the latest [[SoleElectorateChange]] for which quiescence permission to retirees was already granted, or the granting process has been started.
			 * See [[authorizeQuiescenceTo]]. */
			private var highestSecIndexForWhichQuiescenceAuthorizationToRetireesWasGranted: RecordIndex = 0L

			/** Tracks whether this leader has already driven the retirements of non-new participants for its initial committed [[SoleElectorateChange]].\
			 * A brand-new leader must drive the retirement of all historical non-new participants (`Universe \ Cnew`).\
			 * Subsequent sole electorate transitions occurring during this leader's tenure only drive the retirement of newly excluded peers (`Cold \ Cnew`), as earlier retirees remain tracked in [[retiringLearnersById]]. */
			private var hasDrivenInitialRetirements: Boolean = false

			/** Factory method for constructing a [[RecordBecomesCommittedCaptor]] to prevents the compiler to synthesize a companion object. */
			private inline def RecordBecomesCommittedCaptor(targetIndex: RecordIndex): RecordBecomesCommittedCaptor = new RecordBecomesCommittedCaptor(targetIndex)

			/** An asynchronous awaiter that completes with the current [[PrimaryState]] once [[commitIndex]] reaches or exceeds [[targetIndex]].
			 * @param targetIndex the [[RecordIndex]] that must become committed before fulfilling this captor. */
			private class RecordBecomesCommittedCaptor(val targetIndex: RecordIndex) extends sequencer.Captor[PrimaryState]

			/** A FIFO queue of awaiters waiting for [[commitIndex]] to advance to their respective target indices.
			 *
			 * Because records are committed monotonically in ascending index order, awaiters in this queue are ordered by non-decreasing [[RecordBecomesCommittedCaptor.targetIndex]], allowing [[updateCommitIndex]] to inspect and drain ready awaiters strictly from the head. */
			private val recordBecomesCommittedCaptors: mutable.ArrayDeque[RecordBecomesCommittedCaptor] = mutable.ArrayDeque.empty

			/** Factory method for constructing a [[ClientCommandResponseCaptor]] to prevent the compiler from synthesizing a companion object. */
			private inline def ClientCommandResponseCaptor(commandRecordIndex: RecordIndex): ClientCommandResponseCaptor = new ClientCommandResponseCaptor(commandRecordIndex)

			/** Captures the asynchronous outcome of a client command submitted to this leader.
			 * @param commandRecordIndex the log index assigned to this command in the leader's local log. */
			private class ClientCommandResponseCaptor(val commandRecordIndex: RecordIndex) extends sequencer.Captor[ResponseToClient]

			/** Builds the [[ResponseToClient]] for commands already adopted into the [[Workspace]] when this [[Leader]] vacates leadership without re-dispatching the adopted [[ClientCommand]]. */
			private def buildVacatedLeadershipResponse(): ResponseToClient = {
				val otherProbable = latestDerivedElectorate.fold(clusterBridge.getOtherProbableParticipants)(_.otherProbableParticipants)
				currentRole match {
					case follower: Follower =>
						RedirectTo(ListSet(follower.followeeId) ++ otherProbable)
					case _: Leader =>
						RedirectTo(ListSet(boundParticipantId) ++ otherProbable)
					case retiring: Retiring =>
						Unable(LEADERSHIP_VACATED, retiring.probableNewElectorateMembers ++ clusterBridge.getOtherProbableParticipants)
					case _: Quiesced =>
						Unable(LEADERSHIP_VACATED | FALLBACK, clusterBridge.getOtherProbableParticipants)
					case isolated: Isolated =>
						val others = isolated.maybeNominatedPeer.fold(otherProbable)(nominated => ListSet(nominated) ++ otherProbable)
						Unable(LEADERSHIP_VACATED, others)
					case _ =>
						Unable(LEADERSHIP_VACATED, otherProbable)
				}
			}

			/** A FIFO queue of in-flight client response captors awaiting state-machine application of their committed commands.\
			 * Entries are queued in strictly ascending order of [[ClientCommandResponseCaptor.commandRecordIndex]]. Upon sequential state-machine execution in [[handleCommandRecordApplied]], the head captor is dequeued and resolved with [[ConsensusParticipantSdm.ResponseToClient.Processed]]. */
			private val pendingClientResponses: mutable.ArrayDeque[ClientCommandResponseCaptor] = mutable.ArrayDeque.empty

			/** Tracks an in-flight cluster electorate transition initiated or resumed by this leader.\
			 * Holds the [[ElectorateChangeRequestId]] paired with the target participant set while joint consensus or sole configuration commitment is underway, preventing concurrent overlapping membership changes. */
			private var inProgressElectorateChange: Maybe[(ElectorateChangeRequestId, Set[ParticipantId])] = Maybe.empty

			override def handleEnter(previous: Role)(using Trace.Context): Unit = {
				Trace.step("Leader.onEnter") {
					notifyListeners(_.onBecameLeader(previous.ordinal, leadedTerm))

					val indexOfLatestElectorateChange = initialPrimaryState.indexOfLatestElectorateChange
					// if the log lacks a ElectorateChange record (is empty), create a synthetic one with the seed participants of the initial synthetic electorate (appointed in `latestDerivedElectorate` during Starting).
					if indexOfLatestElectorateChange == 0 then {
						val syntheticJec = latestDerivedElectorate.get.backingElectorateChange.asInstanceOf[JointElectorateChange[ParticipantId]]
						inProgressElectorateChange = Maybe((syntheticJec.requestId, syntheticJec.newParticipants))
						for {
							primaryState1 <- primaryStateFence.advance { primaryState0 =>
								primaryState0.withSingleRecordAppended(primaryState0.currentTerm, syntheticJec)
							}
							res <- appendALocalSecAndReplicateIt(syntheticJec, 1)
						} yield {
							if inProgressElectorateChange.exists(_._1 == syntheticJec.requestId) then inProgressElectorateChange = Maybe.empty
							res
						}
					}
					// if the log contains a ElectorateChange then:
					else initialPrimaryState.latestElectorateChange.get match {
						// If the top electorate change in the local log is a joint-kind one, continue the electorate transition process. This happens when the leader that started the first phase of the electorate change crashed or left the leadership before achieving the replication of the JointElectorateChange to a majority, or while storing the SoleElectorateChange in his persistent log.
						case jec: JointElectorateChange[ParticipantId @unchecked] =>
							inProgressElectorateChange = Maybe((jec.requestId, jec.newParticipants))
							continueWithSecondPhase(jec, indexOfLatestElectorateChange).map { response =>
								if inProgressElectorateChange.exists(_._1 == jec.requestId) then inProgressElectorateChange = Maybe.empty
								response
							}

						// If, on the contrary, is a sole-kind one
						case sec: SoleElectorateChange[ParticipantId @unchecked] =>
							// ... and it was committed (commitIndex >= its index in the log), program the driving of excluded participants to retirement.
							if commitIndex >= indexOfLatestElectorateChange then thisLeader.driveTheRetirements(initialPrimaryState, Maybe.empty, sec, indexOfLatestElectorateChange)
							// ... and it wasn't committed (commitIndex < its index in the log), drive its commitment eagerly.
							else {
								inProgressElectorateChange = Maybe((sec.requestId, sec.newParticipants))
								for {
									isSecReplicated <- replicateSec(initialPrimaryState, indexOfLatestElectorateChange)
									response <- {
										if isSecReplicated then sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](ElectorateChangeResponse.SuccessfullyChanged(indexOfLatestElectorateChange))
										else sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted(probableTargetsForElectorateChange()))
									}
								} yield {
									if inProgressElectorateChange.exists(_._1 == sec.requestId) then inProgressElectorateChange = Maybe.empty
									response
								}
							}
							
					}
				}
			}

			override def handleExit()(using Trace.Context): Unit = {
				learnerProgressByIndex.foreach(_.decommission())
				retiringLearnersById.values.foreach(_.decommission())
				retiringLearnersById.clear()
				retryPermitQuiescenceWakeUpToken.foreach(_.cancel())
				retryPermitQuiescenceWakeUpToken = Maybe.empty
				nonAcknowledgedQuiescencePermissions.clear()
				acknowledgedQuiescencePermissions.clear()
				allPermitQuiescenceAcknowledgesSubscription.foreach(_.unsubscribeSync())
				allPermitQuiescenceAcknowledgesSubscription = Maybe.empty
				inProgressElectorateChange = Maybe.empty
				val awaitersToSeize = recordBecomesCommittedCaptors.toArray
				recordBecomesCommittedCaptors.clear()
				val clientsToVacate = pendingClientResponses.toArray
				pendingClientResponses.clear()
				super.handleExit()

				// Decoupled Mutation Contract / Re-Entrance Prevention: Deferring awaiter seizure and vacated client notifications to `sequencer.run` ensures the enclosing role transition (e.g., `Abdicating` -> `Follower` inside `handleAppendOutcome`) and outer RPC turn complete atomically before commit awaiters react or vacated clients inspect `currentRole`. Already-adopted commands are never re-dispatched because `Workspace` owns their lifecycle.
				val dummyPrimaryState = sequencer.Capture_ready(initialPrimaryState) // Any PrimaryState instance is valid because continuations discard the payload when `currentRole ne thisLeader`.
				if awaitersToSeize.nonEmpty then {
					sequencer.run {
						awaitersToSeize.foreach(_.seizeWith(dummyPrimaryState, true))
					}
				}
				if clientsToVacate.nonEmpty then {
					sequencer.run {
						val response = buildVacatedLeadershipResponse()
						clientsToVacate.foreach(_.captureSync(response))
					}
				}
			}

			override def isGhost: Boolean = indexOfSecThatExcludedMe > 0

			override def isVanishingGhostLeader: Boolean = isGhost && latestDerivedElectorate.get.members.isEmpty

			/** Reconciles leader state after advancing [[commitIndex]] out-of-band via verified commit metadata. */
			def onCommitIndexAbsorbed(primaryState: PrimaryState)(using Trace.Context): Unit = {
				updateCommitIndex(primaryState)
				if currentRole eq thisLeader then driveReplicationPipelines(primaryState)
			}

			/** Updates the derived state that is stored in the [[Role]] instance and depends on the current [[Electorate]]. Only the [[Leader]] role has such state as this writing.
			 *  This implementation does two different things:
			 *  1) Updates the [[retirementDriverByParticipantId]] map to include any new old-electorate-only retiring participant (those that are not part of the new [[Electorate]], but still need more appends until their [[commitIndex]] reaches the index of the [[SoleElectorateChange]] that excluded them).
			 *  2) Recreates and initializes the [[learnerProgressByIndex]] array keeping the elements corresponding to the participants that remain and moving them to the appropriate index.
			 * @param oldElectorate the [[Electorate]] that determines which participants corresponds to each element of the [[learnerProgressByIndex]] array before the transition.
			 * @note This rearrangement wouldn't be necessary if maps instead of arrays were used. But considering these two collections are heavily used, efficiency was primed. */
			def handleActiveElectorateChange(currentPrimaryState: PrimaryState, oldElectorate: Electorate, newElectorate: Electorate, indexOfNewElectorateChange: RecordIndex)(using Context): Unit = Trace.step("handleActiveElectorateChange") {
				// Stop and remove retirement pipelines for any participant that is an active peer in the new electorate.
				retiringLearnersById.filterInPlace { (retireeId, learnerProgress) =>
					if newElectorate.activeParticipants.contains(retireeId) then {
						learnerProgress.decommission()
						false
					} else true
				}

				// Remove any re-included participant from acknowledgedQuiescencePermissions and nonAcknowledgedQuiescencePermissions so that any future exclusion generates a fresh authorization.
				newElectorate.activeParticipants.foreach { activeId =>
					acknowledgedQuiescencePermissions.remove(activeId)
					nonAcknowledgedQuiescencePermissions.remove(activeId)
				}

				// Decommission trackers for peers that are no longer active peers in the new electorate.
				oldElectorate.peers.foreachWithIndex { (oldPeerId, oldIdx) =>
					if !newElectorate.peers.contains(oldPeerId) then {
						learnerProgressByIndex(oldIdx).decommission()
					}
				}

				// Step one. Must be before step two.
				newElectorate.backingElectorateChange.match {
					case sec: SoleElectorateChange[ParticipantId] =>
						thisLeader.driveTheRetirements(currentPrimaryState, Maybe(oldElectorate), sec, indexOfNewElectorateChange)
					case jec: JointElectorateChange[ParticipantId] =>
						indexOfSecThatExcludedMe = 0
				}

				// Step two
				val newAllOtherParticipantsArrayLength = newElectorate.peers.length
				val newLearnerProgressByIndex: Array[LearnerProgress] = new Array(newAllOtherParticipantsArrayLength)

				var participantNewIndex = newAllOtherParticipantsArrayLength
				while participantNewIndex > 0 do {
					participantNewIndex -= 1
					val participantId = newElectorate.peers(participantNewIndex)
					val participantOldIndex = oldElectorate.peerIndexOf(participantId)
					if participantOldIndex >= 0 then {
						newLearnerProgressByIndex(participantNewIndex) = learnerProgressByIndex(participantOldIndex)
					} else {
						newLearnerProgressByIndex(participantNewIndex) = new LearnerProgress(indexOfNewElectorateChange)
					}
				}
				learnerProgressByIndex = IArray.unsafeFromArray(newLearnerProgressByIndex)
			}

			/** Drives the excluded participants (the ones that are not active in the provided [[SoleElectorateChange]]) to retirement.
			 *		- If this [[Leader]] is excluded, sets the threshold [[indexOfSecThatExcludedMe]]. The replication logic checks it after successful appends to decide if a transition to the [[Retiring]] [[Role]] is needed.
			 *		- Registers and starts a retirement pipeline via [[driveReplicationPipeline]] for each excluded follower that needs more appends to become [[Retiring]].
			 * Must be called a single time whenever the participant becomes [[Leader]] with a [[SoleElectorate]] or the participant is leading and the active [[Electorate]] transitions to a [[SoleElectorate]].
			 *
			 * @param primaryState the [[PrimaryState]] from which the transition is derived.
			 * @param maybeStandingElectorate the [[Electorate]] on which the [[Leader]] derived state is based, or [[Maybe.empty]] to indicate [[thisLeader]] is brand new (called from [[Leader.handleEnter]]). It's [[Electorate.backingElectorateChange]] may be the same as the received in the `soleElectorateChange` parameter. It is needed to know what is in each element of the [[indexOfNextRecordToSend_ByParticipantIndex]] and [[highestRecordIndexKnownToBeAppended_ByParticipantIndex]].
			 * @param soleElectorateChange the [[SoleElectorateChange]] that might exclude participants.
			 * @param soleElectorateChangeIndex the log index where the provided [[SoleElectorateChange]] is stored. */
			private def driveTheRetirements(primaryState: PrimaryState, maybeStandingElectorate: Maybe[Electorate], soleElectorateChange: SoleElectorateChange[ParticipantId], soleElectorateChangeIndex: RecordIndex)(using Context): Unit = Trace.step("driveTheRetirements") {
				assert(commitIndex >= soleElectorateChangeIndex && maybeStandingElectorate.fold(true)(_.isInstanceOf[JointElectorate]))

				// Stop pipelines for participants that become included.
				retiringLearnersById.filterInPlace { (retireeId, learnerProgress) =>
					if soleElectorateChange.newParticipants.contains(retireeId) then {
						learnerProgress.decommission()
						false
					} else true
				}

				// Find out which are the participants that become excluded.
				val newRetiringParticipants = soleElectorateChange.oldParticipants.diff(soleElectorateChange.newParticipants)
				val notNewParticipants = newRetiringParticipants.union(clusterBridge.getOtherProbableParticipants).diff(soleElectorateChange.newParticipants.union(decommissionedRetirees))

				// If this leader is excluded, set the threshold until which this leader will continue leading as a ghost.
				if newRetiringParticipants.contains(boundParticipantId) then thisLeader.indexOfSecThatExcludedMe = soleElectorateChangeIndex
				// If this leader continues as a stable leader (not a ghost), authorize the quiescence of the retiring followers.
				else authorizeQuiescenceTo(notNewParticipants.diff(acknowledgedQuiescencePermissions), soleElectorateChangeIndex, PRE_INIT)

				/** Creates and registers a [[LearnerProgress]] tracker and starts the continuous replication pipeline for the specified participant. */
				def start(participantId: ParticipantId, optimisticIndexOfNextRecordToSend: RecordIndex): Unit = {
					val learnerProgress = new LearnerProgress(optimisticIndexOfNextRecordToSend)
					learnerProgress.excludingSecIndex = soleElectorateChangeIndex
					retiringLearnersById.put(participantId, learnerProgress)
					driveReplicationPipeline(primaryState, participantId, learnerProgress, isRetiree = true)
				}

				// Start a replication pipeline for each participant that both, is not included, and we are not certain that it has committed the `soleElectorateChange`.
				maybeStandingElectorate.fold(
					// Logic for a brand-new Leader crowned under an already-committed configuration: Start a pipeline for all the excluded peers, each of which starts sending the `soleElectorateChange` record only.
					notNewParticipants.foreach { participantId =>
						if participantId != boundParticipantId then start(participantId, soleElectorateChangeIndex)
					}
				) { standingElectorate => // Logic for an incumbent Leader: Start a pipeline for all the excluded peers that haven't already committed the `soleElectorateChange`, each of which starts sending the records from the `indexOfNextRecordToSend` up to `soleElectorateChangeIndex`.
					val initialLearnerProgressByIndex = learnerProgressByIndex
					standingElectorate.peers.foreachWithIndex { (participantId, participantIndex) =>
						if initialLearnerProgressByIndex(participantIndex).highestRecordIndexKnowToBeCommitted < soleElectorateChangeIndex && newRetiringParticipants.contains(participantId)
						then start(participantId, initialLearnerProgressByIndex(participantIndex).optimisticIndexOfNextRecordToSend)
					}
					// If this leader has not yet driven initial retirements for historical non-active nodes (e.g. because it took over during an uncommitted electorate change), start pipelines for all historical excluded participants outside the standing electorate.
					if !hasDrivenInitialRetirements then {
						notNewParticipants.diff(newRetiringParticipants).foreach { participantId =>
							if participantId != boundParticipantId && !retiringLearnersById.contains(participantId) then start(participantId, soleElectorateChangeIndex)
						}
					}
				}
				hasDrivenInitialRetirements = true
			}

			/** Starts a process that insistently authorizes the quiescence of the participants specified in this and previous calls; allowing them to transition from [[Retiring]] to [[Quiesced]] provided they retire due to being excluded by a [[SoleElectorateChange]] at the `permittedElectorateChangeIndex`.
			 * @param targetPeers the participants to authorize the quiescence of.
			 * @param permittedSecIndex the index of the [[SoleElectorateChange]] for which the quiescence is authorized. The destination participant will quiesce only if it reaches the [[Retiring]] state with a [[Retiring.excludingElectorateIndex]] equal to or less than this value.
			 * @param vanishingSecTerm the [[Term]] of the vanishing [[SoleElectorateChange]] or [[PRE_INIT]] if not vanishing. Determines whether to include this participant in the set of participants to authorize the quiescence to. If the value isn't [[PRE_INIT]] then, after all the others have acknowledged the authorization, this participant will become [[Quiesced]].
			 * TODO Consider having independent attempts counter for each peer, or independent wake-up tokens for each permitted SEC index. */
			private def authorizeQuiescenceTo(targetPeers: Set[ParticipantId], permittedSecIndex: RecordIndex, vanishingSecTerm: Term)(using Trace.Context): Unit = {
				Trace.step(() => s"authorizeQuiescenceTo($targetPeers, $permittedSecIndex, $vanishingSecTerm)") {
					def loop(attemptsDone: Int): Unit = {
						val nonAcknowledgedQuiescencePermissionsArray = nonAcknowledgedQuiescencePermissions.toArray
						allPermitQuiescenceAcknowledgesSubscription.foreach(_.unsubscribeSync())
						val calls = for (participantId, indexOfAuthorizedSec) <- nonAcknowledgedQuiescencePermissionsArray yield participantId.permitQuiescence(indexOfAuthorizedSec)
						val subscription = sequencer.Capture_sequenceHardyToArray(calls).subscribeSync(new sequencer.MonoObserver[Array[Try[Unit]]] {
							override def onSuccess(responses: Array[Try[Unit]]): Unit = {
								Trace.trace(s"Quiescence permission acknowledgments: ${nonAcknowledgedQuiescencePermissionsArray.zip(responses).mkString("[", ", ", "]")}")
								IArray.unsafeFromArray(responses).foreachWithIndex { (response, arrayIndex) =>
									val (peerId, secIndexAssociatedToResponse) = nonAcknowledgedQuiescencePermissionsArray(arrayIndex)
									response match {
										case Failure(e) =>
											Trace.debug(s"$boundParticipantId: An attempt to permit $peerId to quiesce at $secIndexAssociatedToResponse failed after $attemptsDone attempts ${if secIndexAssociatedToResponse == permittedSecIndex then "" else s"(since the electorate change at $permittedSecIndex)"} with:", e)
										case _ =>
											if nonAcknowledgedQuiescencePermissions.get(peerId).contains(secIndexAssociatedToResponse) then {
												acknowledgedQuiescencePermissions.add(peerId)
												nonAcknowledgedQuiescencePermissions.remove(peerId)
											}
									}
								}
								if permittedSecIndex == highestSecIndexForWhichQuiescenceAuthorizationToRetireesWasGranted then {
									if nonAcknowledgedQuiescencePermissions.nonEmpty && attemptsDone < MAX_PERMIT_QUIESCENCE_RETRIES then {
										val token = requestWakeUp(
											WakeUpReason.QuiescenceAuthorizationRetry,
											attemptsDone,
											() => if permittedSecIndex == highestSecIndexForWhichQuiescenceAuthorizationToRetireesWasGranted then loop(attemptsDone + 1)
										)
										retryPermitQuiescenceWakeUpToken = Maybe(token)
									} else {
										if nonAcknowledgedQuiescencePermissions.nonEmpty then {
											Trace.warn(s"$boundParticipantId: The limit of attempts ($attemptsDone) to permit the participants $nonAcknowledgedQuiescencePermissions to quiesce at $permittedSecIndex has been reached.")
											nonAcknowledgedQuiescencePermissions.clear()
										}
										if currentRole eq thisLeader then {
											if vanishingSecTerm == PRE_INIT then triggerAbdicationIfPreconditionsAreMet()
											else {
												currentRole.onQuiescencePermitted(boundParticipantId, permittedSecIndex)
												become(Retiring(leadedTerm, vanishingSecTerm, indexOfSecThatExcludedMe, IArray.empty))
											}
										}
									}
								}
							}

							override def onError(e: Throwable): Unit = Trace.error("Should never happen:", e)
						})
						allPermitQuiescenceAcknowledgesSubscription = Maybe(subscription)
					}

					if permittedSecIndex > highestSecIndexForWhichQuiescenceAuthorizationToRetireesWasGranted then {
						highestSecIndexForWhichQuiescenceAuthorizationToRetireesWasGranted = permittedSecIndex
						retryPermitQuiescenceWakeUpToken.foreach(_.cancel())
						targetPeers.foreach { participantId => nonAcknowledgedQuiescencePermissions.put(participantId, permittedSecIndex) }
						loop(0)
					}
				}
			}

			private def probableTargetsForElectorateChange(): ListSet[ParticipantId] = currentRole match {
				case _: Leader =>
					val electorate = latestDerivedElectorate.get
					if electorate.isBoundIncluded then ListSet(boundParticipantId) ++ electorate.peers
					else ListSet.from(electorate.peers)
				case follower: Follower =>
					ListSet(follower.followeeId) ++ latestDerivedElectorate.fold(ListSet.empty[ParticipantId])(e => ListSet.from(e.members))
				case isolated: Isolated =>
					val base = latestDerivedElectorate.fold(ListSet.empty[ParticipantId])(e => ListSet.from(e.peers) ++ e.members)
					isolated.maybeNominatedPeer.fold(base)(nominated => ListSet(nominated) ++ base)
				case retiring: Retiring =>
					retiring.probableNewElectorateMembers
				case _ =>
					ListSet.empty
			}

			private def continueWithSecondPhase(jec: JointElectorateChange[ParticipantId], jecIndex: RecordIndex)(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				for {
					committedSecIndex <- appendALocalSecAndReplicateIt(jec, jecIndex)
					response <- {
						if committedSecIndex > 0L then sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](ElectorateChangeResponse.SuccessfullyChanged(committedSecIndex))
						else sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted(probableTargetsForElectorateChange()))
					}
				} yield response
			}

			private def replicateJecAndThenContinueWithSecondPhase(primaryState1: PrimaryState, jec: JointElectorateChange[ParticipantId], jecIndex: RecordIndex)(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = Trace.step(() => s"replicateJecAndThenContinueWithSecondPhase(jecIndex=$jecIndex)") {
				if currentRole ne thisLeader then {
					sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted(probableTargetsForElectorateChange()))
				} else {
					if assertionsEnabled then assert(primaryState1.currentTerm == leadedTerm)
					for {
						// Replicate to other participants.
						_ <- {
							driveReplicationPipelines(primaryState1)
							awaitCommitWatermark(primaryState1, jecIndex)
						}
						response <- sequencer.Capture_defer { () => // Design Tradeoff (Decoupled Mutation Contract): This manual deferral is the cost of the design decision that updateCommitIndex to run synchronously to avoid allocations and deferral overhead on the happy path without re-entrance bugs. Given that continueWithSecondPhase mutates primaryStateFence, execution is explicitly deferred.
							for {
								primaryState3 <- primaryStateFence.causalAnchor()
								result <- {
									if currentRole ne thisLeader then {
										val targets = probableTargetsForElectorateChange()
										sequencer.Keeper[ElectorateChangeResponse[ParticipantId]](if commitIndex >= jecIndex then ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted(targets) else ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted(targets))
									} else {
										assert(primaryState3.currentTerm == leadedTerm && commitIndex >= jecIndex)
										continueWithSecondPhase(jec, jecIndex)
									}
								}
							} yield result
						}
					} yield response
				}
			}

			/** Handles electorate-change request for [[Leader]]
			 * Attempts a [[Electorate]] change, starting with the first phase and, if successful, continuing with the second. */
			override def requestElectorateChange(primaryState0: PrimaryState, requestId: ElectorateChangeRequestId, desiredParticipants: Set[ParticipantId])(using Context): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				if inProgressElectorateChange.isDefined then {
					val (activeReqId, activeTargets) = inProgressElectorateChange.get
					val electorate0 = deriveElectorateFrom(primaryState0)
					val suggested =
						if activeTargets.contains(boundParticipantId) then ListSet(boundParticipantId) ++ activeTargets ++ electorate0.peers
						else {
							val firstTarget = electorate0.members.find(activeTargets.contains).orElse(activeTargets.minOption)
							ListSet.from(firstTarget) ++ activeTargets ++ ListSet(boundParticipantId) ++ electorate0.peers
						}
					Trace.trace(s"Rejecting electorate change request $requestId as leader because $activeReqId is already in progress")
					sequencer.Keeper(ElectorateChangeResponse.AnotherChangeInProgress(activeReqId, activeTargets, suggested))
				} else {
					Trace.trace(s"Handling the electorate change request $requestId as leader")
					inProgressElectorateChange = Maybe((requestId, desiredParticipants))
					sequencer.Capture_defer { () => // Design Tradeoff (Decoupled Mutation Contract): This manual deferral is the cost of the design decision that updateCommitIndex to run synchronously to avoid allocations and deferral overhead on the happy path without re-entrance bugs. Given the enclosed code mutates primaryStateFence, execution is explicitly deferred.
						if currentRole ne thisLeader then {
							inProgressElectorateChange = Maybe.empty
							currentRole.requestElectorateChange(requestId, desiredParticipants)
						} else for {
							primaryState1 <- primaryStateFence.causalAnchor()
							response <- {
								if currentRole ne thisLeader then {
									inProgressElectorateChange = Maybe.empty
									currentRole.requestElectorateChange(requestId, desiredParticipants)
								} else {
									val electorate1 = deriveElectorateFrom(primaryState1)
									val myStateInfo1 = syncStatefulStateInfo(primaryState1)
									Trace.trace(s"StateInfo=$myStateInfo1")
									electorate1 match {
										case sec1: SoleElectorate =>
											if desiredParticipants == sec1.stableParticipants then {
												inProgressElectorateChange = Maybe.empty
												sequencer.Keeper(ElectorateChangeResponse.AlreadyChanged(sec1.changeIndex))
											}
											// Do not start an electorate transition if this participant is excluded from both, the current, and the new electorate.
											else if !sec1.isBoundIncluded && !desiredParticipants.contains(boundParticipantId) then {
												inProgressElectorateChange = Maybe.empty
												sequencer.Keeper(ElectorateChangeResponse.WaitGhostLeaderIsDemoted(ListSet.from(sec1.members)))
											} else {
												// start the first phase of the electorate change
												val jec = new JointElectorateChange[ParticipantId](primaryState1.currentTerm, requestId, sec1.stableParticipants, desiredParticipants)
												Trace.trace(s"About to append JEC $jec")
												for {
													// Update primary state
													primaryState3 <- primaryStateFence.advanceIf { primaryState2 =>
														if currentRole ne thisLeader then Maybe.empty
														else {
															assert(primaryState2.currentTerm == leadedTerm)
															Maybe(primaryState2.withSingleRecordAppended(jec.term, jec))
														}
													}
													// replicate the JointElectorateChange and then start the second phase.
													response <- replicateJecAndThenContinueWithSecondPhase(primaryState3, jec, primaryState3.firstEmptyRecordIndex - 1)
												} yield {
													if inProgressElectorateChange.exists(_._1 == requestId) then inProgressElectorateChange = Maybe.empty
													response
												}
											}

										case jec1: JointElectorate =>
											// We re-evaluate state after waiting, so it must be stable unless there's a logic bug.
											// But if somehow we are here, we must not infinite loop. We'll return an error.
											inProgressElectorateChange = Maybe.empty
											sequencer.Keeper(ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted(probableTargetsForElectorateChange()))
									}
								}
							}
						} yield response
					}
				}
			}

			/** Starts the second phase of an electorate change.
			 * Appends a [[SoleElectorateChange]] instance in the local log, stores it, and then attempts to replicate it to the participants in both, old and new electorate as if its electorate was the corresponding [[JointElectorateChange]].
			 * @param correspondingJointElectorateChange the [[JointElectorateChange]] that initiated the first phase of the electorate change.
			 * @return a [[sequencer.Capture]] yielding the committed [[RecordIndex]] (`> 0L`) of the [[SoleElectorateChange]] on success, or `0L` when demoted or superseded before commitment. */
			private def appendALocalSecAndReplicateIt(correspondingJointElectorateChange: JointElectorateChange[ParticipantId], jecIndex: RecordIndex)(using Context): sequencer.Capture[RecordIndex] = {
				Trace.step(() => s"appendALocalSecAndReplicateIt(jecIndex=$jecIndex)") {
					for {
						primaryState1 <- primaryStateFence.advanceIf { primaryState0 =>
							if currentRole ne thisLeader then Maybe.empty
							else {
								assert(primaryState0.currentTerm == leadedTerm)
								if primaryState0.indexOfLatestElectorateChange > jecIndex then Maybe.empty
								else {
									val sec = new SoleElectorateChange[ParticipantId](primaryState0.currentTerm, correspondingJointElectorateChange.requestId, correspondingJointElectorateChange.term, correspondingJointElectorateChange.oldParticipants, correspondingJointElectorateChange.newParticipants)
									Maybe(primaryState0.withSingleRecordAppended(primaryState0.currentTerm, sec))
								}
							}
						}

						committedSecIndex <- {
							// TODO add a coupleIndex field in SoleElectorateChange and use it in the next if condition instead of the requestId (whose uniqueness depends on the user).
							if (currentRole eq thisLeader) && primaryState1.latestElectorateChange.exists(_.requestId == correspondingJointElectorateChange.requestId) then {
								val secIndex = primaryState1.indexOfLatestElectorateChange
								Trace.trace(s"Starting replication of SEC at $secIndex. The corresponding JEC is $correspondingJointElectorateChange at $jecIndex")
								replicateSec(primaryState1, secIndex).map(isCommitted => if isCommitted then secIndex else 0L)
							} else sequencer.Keeper(0L)
						}
					} yield committedSecIndex
				}
			}

			/** Replicates the specified [[SoleElectorateChange]] record (and all the preceding uncommitted records) in the local log to the peers.
			 * A no-op [[LeaderTransition]] record is appended if [[Record]]s of a previous [[Term]] are blocking the [[commitIndex]] advancement due to the Raft safety rule (§5.4.2): "A leader cannot determine commitment using entries from previous terms". This constraint is implemented in [[JointElectorate.indexOfTheCommittableRecordWithHighestIndex]].
			 * @return a [[sequencer.Capture]] that yields true when the SEC record becomes commited, or false when demoted if happens before.
			 * @note Decoupled Mutation Contract: Because this method mutates the [[primaryStateFence]] upfront via [[appendNoOpRecordLocally]] when handling prior-term records, callers must NEVER invoke this method synchronously from within [[updateCommitIndex]] or from a synchronous continuation of [[awaitCommitWatermark]] without explicitly deferring execution via [[sequencer.Capture_defer]]. */
			private def replicateSec(primaryState0: PrimaryState, secIndex: RecordIndex)(using Context): sequencer.Capture[Boolean] = {
				Trace.step("replicateSec") {
					if currentRole ne thisLeader then sequencer.Capture_false
					else if commitIndex >= secIndex then sequencer.Capture_true
					else {
						assert(primaryStateFence.committedState.is(primaryState0)) // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.
						assert(primaryState0.currentTerm == leadedTerm) // Assumes that the demotion due to higher term seen is always applied synchronously within a section causally ordered by the primaryStateFence. See the CausalFence's game changing invariant.
						val targetCapture: sequencer.Capture[(PrimaryState, RecordIndex)] = {
							if primaryState0.getRecordTermAt(secIndex) == leadedTerm then {
								sequencer.Capture_ready((primaryState0, secIndex))
							} else if primaryState0.firstEmptyRecordIndex - 1 > secIndex && primaryState0.getRecordTermAt(primaryState0.firstEmptyRecordIndex - 1) == leadedTerm then {
								// Defensive fallback: in case this method were ever invoked after current-term entries had already been appended to the log.
								sequencer.Capture_ready((primaryState0, primaryState0.firstEmptyRecordIndex - 1))
							} else {
								// If the SEC was appended in a previous term (which happens exclusively during leader takeover in `Leader.handleEnter`), Raft §5.4.2 prohibits committing it by counting replicas alone. At the moment of takeover, the newly crowned leader has appended zero records in `leadedTerm`. Therefore, this branch executes to append a no-op `LeaderTransition` record, which is simultaneously the first, last, and only record in `leadedTerm`.
								Trace.trace(s"Appending a no-op record to be able to commit records of previous [[Term]] transitively.")
								for primaryState1 <- appendNoOpRecordLocally() yield {
									(primaryState1, primaryState1.firstEmptyRecordIndex - 1)
								}
							}
						}

						for {
							(primaryState1, targetIndex) <- targetCapture
							_ <- {
								if currentRole ne thisLeader then sequencer.Capture_ready(primaryState1)
								else {
									driveReplicationPipelines(primaryState1)
									awaitCommitWatermark(primaryState1, targetIndex)
								}
							}
						} yield commitIndex >= secIndex
					}
				}
			}

			private def appendNoOpRecordLocally()(using Context): sequencer.Capture[PrimaryState] = {
				primaryStateFence.advanceIf { primaryState =>
					if primaryState.currentTerm != leadedTerm then Maybe.empty
					else Maybe(primaryState.withSingleRecordAppended(leadedTerm, LeaderTransition(leadedTerm)))
				}
			}

			def onCommandFromClient(clientCommand: ClientCommand, attemptFlag: CommandAttemptFlag)(using Trace.Context): sequencer.Capture[ResponseToClient] = {
				val handler = new primaryStateFence.Updater[PrimaryState] with sequencer.MonoTransformer[PrimaryState, sequencer.Capture[ResponseToClient]] {
					private var commandRecordIndex: RecordIndex = 0

					override def update(primaryState0: PrimaryState): Maybe[primaryStateFence.doer.Mono[PrimaryState]] = {
						if currentRole ne thisLeader then Maybe.empty
						else {
							val currentTerm = primaryState0.currentTerm
							assert(currentTerm == leadedTerm) // Assumes that the demotion due to higher term seen is always applied synchronously within a section causally ordered by the primaryStateFence. See the CausalFence's game changing invariant.
							commandRecordIndex = primaryState0.firstEmptyRecordIndex
							Maybe(primaryState0.withSingleRecordAppended(currentTerm, CommandRecord(currentTerm, clientCommand)))
						}
					}

					override def mapSuccess(primaryState1: PrimaryState): sequencer.Capture[ResponseToClient] = {
						if currentRole ne thisLeader then {
							if commandRecordIndex > 0 then sequencer.Keeper(buildVacatedLeadershipResponse())
							else currentRole.onCommandFromClient(clientCommand, LEADERSHIP_VACATED)
						} else {
							val clientCaptor = new ClientCommandResponseCaptor(commandRecordIndex)
							pendingClientResponses.addOne(clientCaptor)
							driveReplicationPipelines(primaryState1)
							clientCaptor
						}
					}

					override def mapError(e: Throwable): sequencer.Capture[ResponseToClient] = {
						if commandRecordIndex == 0 then discardCommandQuietly(clientCommand)
						sequencer.Failed(e)
					}
				}
				// First, append the command to the log if it wasn't already; second, replicate and await application to the state machine.
				primaryStateFence.advanceIfWith(handler).transformWith(handler)
			}

			/** Fulfills the pending client response captor associated with the newly applied command.\
			 * Because log appends and state-machine applications proceed in strictly monotonic index order, [[pendingClientResponses]] is maintained as a FIFO queue sorted by [[RecordIndex]]. The matching captor, if present, is guaranteed to reside at the head of the queue.\
			 * The index equality check safely ignores records for which no client response is pending, such as historical committed records from prior terms applied during catch-up, internal barrier or transition records, or commands whose leadership was already vacated and cleared via [[handleExit]].
			 * @param appliedCommandIndex the [[RecordIndex]] of the applied [[CommandRecord]].
			 * @param smr the [[StateMachineResponse]] returned by [[StateMachine.applyClientCommand]]. */
			override def handleCommandRecordApplied(appliedCommandIndex: RecordIndex, smr: StateMachineResponse): Unit = {
				if pendingClientResponses.nonEmpty && pendingClientResponses.head.commandRecordIndex == appliedCommandIndex then {
					val clientCaptor = pendingClientResponses.removeHead()
					clientCaptor.captureSync(Processed(appliedCommandIndex, smr))
				}
			}

			/** Triggers the continuous replication pipelines for all active and retiring learners.\
			 * Used to jump-start the replication process when new records are appended or when an electorate change occurs.
			 * @param primaryState the current primary state. */
			private def driveReplicationPipelines(primaryState: PrimaryState)(using Trace.Context): Unit = Trace.step("driveReplicationPipelines") {
				assert(primaryStateFence.committedState.is(primaryState)) // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.
				if currentRole ne thisLeader then return
				val electorateA = deriveElectorateFrom(primaryState)
				if currentRole ne thisLeader then return

				if electorateA.peers.length == 0 then updateCommitIndex(primaryState)
				else {
					electorateA.peers.foreachWithIndex { (learnerId, learnerIndex) =>
						driveReplicationPipeline(primaryState, learnerId, learnerProgressByIndex(learnerIndex), isRetiree = false)
					}
				}
				retiringLearnersById.foreach { (learnerId, learnerProgress) =>
					driveReplicationPipeline(primaryState, learnerId, learnerProgress, isRetiree = true)
				}

				if assertionsEnabled then {
					assert(currentRole eq thisLeader)
					assert(primaryStateFence.committedState.is(primaryState))
				}
			}

			/** Drives continuous log replication to a participant (either an active cluster peer or a retiring follower).
			 * Ensures that up to `maxInFlightAppendsPerPeer` append requests are in flight.
			 *
			 * @param primaryState0 the current primary state before anchoring.
			 * @param learnerId the ID of the participant.
			 * @param learnerProgress the state object tracking the replication progress of this participant.
			 * @param isRetiree whether the target participant is an excluded follower undergoing retirement synchronization. */
			private def driveReplicationPipeline(primaryState0: PrimaryState, learnerId: ParticipantId, learnerProgress: LearnerProgress, isRetiree: Boolean)(using Trace.Context): Unit = {
				assert(primaryStateFence.committedState.is(primaryState0), s"$primaryState0 != ${primaryStateFence.committedState}") // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.
				if learnerProgress.isDecommissioned || learnerProgress.inFlightAppendCount >= maxInFlightAppendsPerPeer || learnerProgress.unreachableRetryWakeUpToken.isDefined then return // TODO consider moving this condition to the callers site.

				val requestLeaderCommit = if isRetiree then learnerProgress.excludingSecIndex else commitIndex
				val fromIndex = learnerProgress.optimisticIndexOfNextRecordToSend
				val toIndex = if isRetiree then requestLeaderCommit + 1 else primaryState0.firstEmptyRecordIndex

				if toIndex > fromIndex then learnerProgress.optimisticIndexOfNextRecordToSend = toIndex
				// If the appending would be empty and the leaderCommit parameter would be equal or less than the known been committed, then skip the appending.
				else if requestLeaderCommit <= learnerProgress.highestRecordIndexKnowToBeCommitted then {
					// If also the target is being driven to retirement and the SEC is committed in the learner, then its retirement driving is complete.
					if isRetiree && learnerProgress.highestRecordIndexKnowToBeCommitted >= learnerProgress.excludingSecIndex then {
						retiringLearnersById.remove(learnerId)
						learnerProgress.decommission()
						triggerAbdicationIfPreconditionsAreMet()
					}
					return
				}
				// If not skipped then:
				val appendSerial = learnerProgress.lastEmittedAppendSerial + 1
				learnerProgress.lastEmittedAppendSerial = appendSerial

				val appendResultObserver = new sequencer.MonoObserver[AppendResult] with CompletionObserver[PrimaryState] { thisAppendResultObserver =>
					private var maybeAppendResult: Maybe[AppendResult] = Maybe.empty

					override def onSuccess(appendResult: AppendResult): Unit = {
						if (currentRole eq thisLeader) then {
							val seenTerm = appendResult.term
							// Vanishing ghost leaders ignore higher terms in outbound append replies so an aborted election on a lagging peer cannot prematurely abort shutdown; they yield only to an authoritative inbound append/snapshot from a higher-term leader.
							if thisLeader.leadedTerm >= seenTerm || thisLeader.isVanishingGhostLeader then {
								maybeAppendResult = Maybe(appendResult)
								// Anchor onto `primaryStateFence` so response handling and any out-of-band commit absorption run against a causally consistent `PrimaryState`.
								primaryStateFence.causalAnchor(thisAppendResultObserver)
							} else {
								// A strictly higher term supersedes a non-vanishing leader immediately; abdicate and persist `seenTerm`.
								Trace.trace(s"About to abdicate due to a higher term seen.")
								become(Abdicating(thisLeader.leadedTerm, seenTerm, primaryStateFence))
							}
						}
					}

					override def onError(e: Throwable): Unit = {
						Trace.debug(s"Replication with serial $appendSerial to $learnerId failed with:", e)
						if currentRole eq thisLeader then {
							primaryStateFence.causalAnchor(thisAppendResultObserver)
						}
					}

					/** Reconciles the replication pipeline and leader state inside a causally consistent [[PrimaryState]] window once [[sequencer.CausalFence.causalAnchor]] on [[StatefulRole.primaryStateFence]] resolves after an append RPC completes or fails.
					 * @param primaryState1 the anchored [[PrimaryState]] snapshot valid for the duration of this synchronous callback.
					 * @param originId the [[sequencer.CausalFence]] origin identifier associated with this causal anchor completion. */
					override def onSuccess(primaryState1: PrimaryState, originId: OriginId): Unit = {
						// Re-verify role and tracker liveness because leadership may have ended or the learner pipeline may have been decommissioned while awaiting the RPC or fence anchor.
						if (currentRole eq thisLeader) && !learnerProgress.isDecommissioned then {
							val electorate1 = deriveElectorateFrom(primaryState1)
							// A peer may become excluded between RPC dispatch and response processing (e.g., when a joint-to-sole transition commits), so evaluate exclusion against the current electorate.
							val isExcludedFromTarget = isRetiree || !electorate1.stableParticipants.contains(learnerId)
							val appendOutcome = handleAppendResponse(learnerId, learnerProgress, maybeAppendResult, appendSerial, primaryState0.currentTerm, toIndex, requestLeaderCommit, isExcludedFromTarget)

							// Any reachable outcome (positive code) clears accumulated unreachability counters and cancels any pending retry wake-up.
							if appendOutcome > 0 then {
								learnerProgress.unreachableAttempts = 0
								learnerProgress.unreachableAttemptsUnderEmptyElectorate = 0
								learnerProgress.unreachableRetryWakeUpToken.foreach(_.cancel())
								learnerProgress.unreachableRetryWakeUpToken = Maybe.empty
							}

							// TODO change the order of the `appendOutcome` comparisons from more to less probable to match.
							if appendOutcome == AO_NEEDS_EARLIER_RECORDS then {
								// Rewind and immediately resend from the peer's reported log boundary without waiting for a retry timer.
								driveReplicationPipeline(primaryState1, learnerId, learnerProgress, isRetiree)
							} else if appendOutcome == AO_IS_UNREACHABLE then {
								learnerProgress.unreachableAttempts += 1
								// Only a vanishing ghost leader (excluded under an empty target electorate) may abandon unreachable retirees after exhausting retries; active-electorate leaders must keep retrying.
								val canAbandonRetiree = isRetiree && thisLeader.isGhost && electorate1.members.isEmpty
								if canAbandonRetiree then learnerProgress.unreachableAttemptsUnderEmptyElectorate += 1
								if canAbandonRetiree && learnerProgress.unreachableAttemptsUnderEmptyElectorate >= retiringParticipantMaxRetriesUnderEmptyElectorate then {
									Trace.debug(s"$boundParticipantId: retiring participant $learnerId reached max retries (${learnerProgress.unreachableAttemptsUnderEmptyElectorate}) under empty active SEC, removing from retiring learners.")
									retiringLearnersById.remove(learnerId)
									learnerProgress.decommission()
									decommissionedRetirees.add(learnerId)
									updateCommitIndex(primaryState1)
								} else {
									learnerProgress.unreachableRetryWakeUpToken.foreach(_.cancel())
									val token = requestWakeUp(WakeUpReason.UnreachableFollowersRetry, learnerProgress.unreachableAttempts, () => {
										learnerProgress.unreachableRetryWakeUpToken = Maybe.empty
										// Re-anchor onto `primaryStateFence` when the retry timer fires so the pipeline evaluates fresh state.
										for primaryState2 <- primaryStateFence.causalAnchor() do {
											if (currentRole eq thisLeader) && !learnerProgress.isDecommissioned then {
												driveReplicationPipeline(primaryState2, learnerId, learnerProgress, isRetiree)
											}
										}
									})
									learnerProgress.unreachableRetryWakeUpToken = Maybe(token)
								}
							} else if appendOutcome == AO_SUCCESS then {
								val previousCommitIndex = commitIndex
								// Retiree pipelines are bounded by `excludingSecIndex` and do not contribute to quorum commitment; only active-electorate acknowledgments advance `commitIndex`.
								if !isRetiree then updateCommitIndex(primaryState1)
								if currentRole eq thisLeader then {
									// If `commitIndex` advanced, broadcast across all pipelines so caught-up idle peers learn the new watermark; otherwise continue pushing only to this learner.
									if commitIndex > previousCommitIndex then driveReplicationPipelines(primaryState1)
									else driveReplicationPipeline(primaryState1, learnerId, learnerProgress, isRetiree)
								}
							} else if appendOutcome == AO_IS_RETIRING || appendOutcome == AO_IS_QUIESCED then {
								// The excluded peer has committed its exclusion (or already quiesced), so stop driving its retirement pipeline.
								retiringLearnersById.remove(learnerId)
								learnerProgress.decommission()
								val previousCommitIndex = commitIndex
								if appendOutcome == AO_IS_RETIRING then {
									// Out-of-band leader commit absorption: if this higher-term leader has not yet committed the `SoleElectorateChange` that already retired the peer, verify that record in the local log and advance `commitIndex`.
									maybeAppendResult.foreach {
										case rejected: AppendResult_Rejected if rejected.term <= primaryState1.currentTerm =>
											val retireeExcludingElectorateIndex = rejected.firstEmptyRecordIndex - 1
											if retireeExcludingElectorateIndex > commitIndex && retireeExcludingElectorateIndex < primaryState1.firstEmptyRecordIndex then {
												primaryState1.getRecordAt(retireeExcludingElectorateIndex) match {
													case sec: SoleElectorateChange[ParticipantId] @unchecked if !sec.newParticipants.contains(learnerId) =>
														commitIndex = retireeExcludingElectorateIndex
														notifyListeners(_.onCommitIndexChanged(previousCommitIndex, retireeExcludingElectorateIndex, LEADER, primaryState1.currentTerm))
													case _ => ()
												}
											}
										case _ => ()
									}
								}
								// Evaluate updateCommitIndex to potentially trigger a ghost leader abdication.
								updateCommitIndex(primaryState1)
								// Drive all remaining pipelines if `commitIndex` advanced (e.g., via out-of-band absorption) so peers and ghost abdication converge.
								if (currentRole eq thisLeader) && commitIndex > previousCommitIndex then {
									driveReplicationPipelines(primaryState1)
								}
							}
						}
					}

					override def onError(e: Throwable, originId: OriginId): Unit = {
						if e.isInstanceOf[GracefullyReleased] then Trace.debug(s"Replication pipeline closed due to graceful quiescence.")
						else Trace.warn(s"Replication pipeline closed due to inability to obtain the primary state after append #$appendSerial to learner $learnerId:", e)
					}
				}
				requestAppend(learnerId, primaryState0, fromIndex, toIndex, requestLeaderCommit).triggerSync(appendResultObserver)
			}

			/**
			 * Issues an append RPC (`appendRecords` or `installSnapshot`) to a specific learner peer.
			 * Automatically selects `installSnapshot` if the learner's missing records precede the `logBufferOffset`.
			 *
			 * @param learnerId the ID of the destination peer.
			 * @param primaryState0 the current state of the participant.
			 * @param fromIndex the starting index from which records should be appended.
			 * @param toIndex the index before which records should be appended.
			 * @param requestCommitIndex the index up to which the learner can commit records.
			 * @return a [[sequencer.Capture]] holding the [[AppendResult]] response from the learner.
			 */
			private inline def requestAppend(learnerId: ParticipantId, primaryState0: PrimaryState, fromIndex: RecordIndex, toIndex: RecordIndex, requestCommitIndex: RecordIndex): sequencer.Capture[AppendResult] = {
				assert(primaryStateFence.committedState.is(primaryState0)) // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.
				val maybeLatestSnapshot = primaryState0.latestSnapshot
				val latestSnapshotLastIncludedRecordIndex = maybeLatestSnapshot.fold(0L)(_.lastIncludedRecordIndex)
				if fromIndex >= primaryState0.logBufferOffset && requestCommitIndex >= latestSnapshotLastIncludedRecordIndex then {
					// If the required records are present in the plain records buffer, dispatch the missing slice.
					// Identify the index of the record preceding the batch to enable log consistency validation.
					val previousRecordIndex = fromIndex - 1
					// Retrieve the term of the preceding record for log matching verification.
					// Retrieve term from the plain records buffer if the preceding index falls within its bounds, or from the snapshot boundary if it is immediately before.
					val previousRecordTerm = primaryState0.getRecordTermAt(previousRecordIndex)

					val recordsToSend = if fromIndex >= toIndex then IArray.empty[Record] else primaryState0.getRecordsBetween(fromIndex, toIndex)
					// Slice the suffix of plain records starting from `fromIndex` up to `targetIndexBound` and transmit it.
					learnerId.appendRecords(
						primaryState0.currentTerm,
						previousRecordIndex,
						previousRecordTerm,
						recordsToSend,
						requestCommitIndex,
						primaryState0.getRecordTermAt(requestCommitIndex)
					)
				} else {
					// If the participant requires historical records predating the plain log buffer, install the latest snapshot and subsequent plain records.
					val recordsToSend = if primaryState0.logBufferOffset >= toIndex then IArray.empty[Record] else primaryState0.getRecordsBetween(primaryState0.logBufferOffset, toIndex)
					val clampedRequestCommitIndex = requestCommitIndex.max(latestSnapshotLastIncludedRecordIndex)
					learnerId.installSnapshot(
						primaryState0.currentTerm,
						maybeLatestSnapshot.get,
						recordsToSend,
						clampedRequestCommitIndex,
						primaryState0.getRecordTermAt(clampedRequestCommitIndex)
					)
				}
			}

			/** Analyzes the response of an append RPC and updates the `LearnerProgress` accordingly. \
			 * It computes the optimistic and pessimistic indices for the next request and adjusts the highest known replicated/committed indices. \
			 * When `isExcludedFromTarget` is false, the response is evaluated for an active peer belonging to the target configuration: it never yields `AO_IS_RETIRING`, and a `RETIRING` role response is rewound to receive earlier records. \
			 * When `isExcludedFromTarget` is true, acknowledging or rejecting with [[roleOrdinal == RETIRING]] indicates retirement synchronization is complete (`AO_IS_RETIRING`).
			 * @note Out-of-order responses (where `appendSerial < lastReceivedAppendSerial`) are intentionally processed rather than dropped. They carry valid historical index data, and their potential to cause spurious backtracking is naturally neutralized by the monotonic watermarks (`highestRecordIndexKnownToBeAppended`). However, non-monotonic state like `respondedAsRetiring` must be explicitly guarded by `appendSerial` to prevent stale responses from overwriting the latest known state. \
			 * @param learnerId the identifier of the peer or retiring participant.
			 * @param learnerProgress the [[LearnerProgress]] instance for the participant.
			 * @param maybeAppendResult the response from the peer about the appending.
			 * @param appendSerial the serial number of the RPC request.
			 * @param appendRequestTerm the term passed to [[ClusterBridge.appendRecords]] as `inquirerTerm` parameter.
			 * @param indexAfterTopRecordSent index of the record after the one at the top of the records passed to `appendRecords`.
			 * @param appendRequestLeaderCommit the commit index passed to the `leaderCommit` parameter.
			 * @param isExcludedFromTarget whether the participant is excluded from the stable target [[Electorate]] (either driven to retirement or omitted from stable participants).
			 * @return the [[AppendOutcome]] categorizing the next step for the pipeline. */
			private inline def handleAppendResponse(learnerId: ParticipantId, learnerProgress: LearnerProgress, maybeAppendResult: Maybe[AppendResult], appendSerial: Int, appendRequestTerm: Term, indexAfterTopRecordSent: RecordIndex, appendRequestLeaderCommit: RecordIndex, isExcludedFromTarget: Boolean)(using Context): AppendOutcome = {
				maybeAppendResult.fold {
					if appendSerial > learnerProgress.lastReceivedAppendSerial then {
						learnerProgress.lastReceivedAppendSerial = appendSerial
						learnerProgress.optimisticIndexOfNextRecordToSend = learnerProgress.pessimisticIndexOfNextRecordToSend
						AO_IS_UNREACHABLE
					} else AO_STALE
				} {
					case result: AppendResult_Accepted =>
						// Guard non-monotonic state updates against stale, out-of-order responses.
						if appendSerial > learnerProgress.lastReceivedAppendSerial then {
							learnerProgress.lastReceivedAppendSerial = appendSerial
							learnerProgress.respondedAsRetiring = result.roleOrdinal == RETIRING
						}

						if appendSerial < learnerProgress.lastReceivedAppendSerial then AO_STALE
						else if isExcludedFromTarget && result.roleOrdinal == QUIESCED then AO_IS_QUIESCED
						else {
							val highestRecordIndexKnownToBeAppended = learnerProgress.highestRecordIndexKnownToBeAppended
							if indexAfterTopRecordSent <= highestRecordIndexKnownToBeAppended then {
								if isExcludedFromTarget && result.roleOrdinal == RETIRING then AO_IS_RETIRING else AO_SUCCESS
							} else {
								if appendRequestLeaderCommit > learnerProgress.highestRecordIndexKnowToBeCommitted then learnerProgress.highestRecordIndexKnowToBeCommitted = appendRequestLeaderCommit
								if indexAfterTopRecordSent > learnerProgress.pessimisticIndexOfNextRecordToSend then {
									learnerProgress.pessimisticIndexOfNextRecordToSend = indexAfterTopRecordSent
									if indexAfterTopRecordSent > learnerProgress.optimisticIndexOfNextRecordToSend then learnerProgress.optimisticIndexOfNextRecordToSend = indexAfterTopRecordSent
								}
								val indexOfTopRecordSent = indexAfterTopRecordSent - 1
								if indexOfTopRecordSent > highestRecordIndexKnownToBeAppended then learnerProgress.highestRecordIndexKnownToBeAppended = indexOfTopRecordSent
								if isExcludedFromTarget && result.roleOrdinal == RETIRING then AO_IS_RETIRING else AO_SUCCESS
							}
						}

					case result: AppendResult_Rejected =>
						// Guard non-monotonic state updates against stale, out-of-order responses.
						if appendSerial > learnerProgress.lastReceivedAppendSerial then {
							learnerProgress.lastReceivedAppendSerial = appendSerial
							learnerProgress.respondedAsRetiring = result.roleOrdinal == RETIRING
						}
						if appendSerial < learnerProgress.lastReceivedAppendSerial then AO_STALE
						else if result.roleOrdinal == QUIESCED then {
							if isExcludedFromTarget then AO_IS_QUIESCED
							else {
								Trace.debug(s"$boundParticipantId: The replication response from quiesced peer $learnerId is treated as unreachable to await its restart.")
								// If the peer transitioned to Quiesced during this probe and reported a concrete log boundary below our pessimistic baseline, rewind before scheduling backoff retries; terminal Quiesced replies report Long.MaxValue and leave pessimisticIndexOfNextRecordToSend unchanged.
								val learnerFirstEmptyRecordIndex = result.firstEmptyRecordIndex
								if learnerFirstEmptyRecordIndex < learnerProgress.pessimisticIndexOfNextRecordToSend then {
									learnerProgress.pessimisticIndexOfNextRecordToSend = learnerFirstEmptyRecordIndex
									val highestActual = learnerFirstEmptyRecordIndex - 1
									if learnerProgress.highestRecordIndexKnownToBeAppended > highestActual then {
										learnerProgress.highestRecordIndexKnownToBeAppended = highestActual
									}
								}
								learnerProgress.optimisticIndexOfNextRecordToSend = learnerProgress.pessimisticIndexOfNextRecordToSend
								AO_IS_UNREACHABLE
							}
						}
						else {
							val highestRecordIndexKnownToBeAppended = learnerProgress.highestRecordIndexKnownToBeAppended
							if indexAfterTopRecordSent <= highestRecordIndexKnownToBeAppended then {
								if isExcludedFromTarget && result.roleOrdinal == RETIRING then AO_IS_RETIRING else AO_SUCCESS
							} else {
								val learnerFirstEmptyRecordIndex = result.firstEmptyRecordIndex
								if isExcludedFromTarget && result.roleOrdinal == RETIRING then {
									val retireeExcludingElectorateIndex = learnerFirstEmptyRecordIndex - 1
									learnerProgress.highestRecordIndexKnowToBeCommitted = retireeExcludingElectorateIndex
									learnerProgress.pessimisticIndexOfNextRecordToSend = learnerFirstEmptyRecordIndex
									learnerProgress.optimisticIndexOfNextRecordToSend = learnerFirstEmptyRecordIndex
									learnerProgress.highestRecordIndexKnownToBeAppended = retireeExcludingElectorateIndex
									AO_IS_RETIRING
								} else {
									val indexForNextAttempt = learnerFirstEmptyRecordIndex
									learnerProgress.pessimisticIndexOfNextRecordToSend = indexForNextAttempt
									learnerProgress.optimisticIndexOfNextRecordToSend = indexForNextAttempt
									val highestActual = indexForNextAttempt - 1
									if learnerProgress.highestRecordIndexKnownToBeAppended > highestActual then {
										learnerProgress.highestRecordIndexKnownToBeAppended = highestActual
									}
									AO_NEEDS_EARLIER_RECORDS
								}
							}
						}
				}
			}

			/** Updates the actual [[commitIndex]] based on the highest record index that has been replicated during the leaded term to a quorum of learners.\
			 * If the commit index advances, this method notifies listeners, triggers the `recordBecomesCommittedCaptors`, and checks if the leader itself has been excluded from the cluster (becoming a ghost leader) to trigger quiescence.
			 * @param primaryState0 the current state of the participant. */
			private def updateCommitIndex(primaryState0: PrimaryState)(using Context): Unit = {
				assert(primaryStateFence.committedState.is(primaryState0), s"$primaryState0 != ${primaryStateFence.committedState}") // Fails if the primaryStateFence was touched after yielding the PrimaryState instance received as parameter.
				var electorate0A = deriveElectorateFrom(primaryState0)

				var keepLooping = true
				while keepLooping do {
					val previousCommitIndex = commitIndex
					val newCommitIndex = electorate0A.indexOfTheCommittableRecordWithHighestIndex(primaryState0, previousCommitIndex, learnerProgressByIndex)
					if newCommitIndex == previousCommitIndex then {
						keepLooping = false
					} else {
						commitIndex = newCommitIndex
						notifyListeners(_.onCommitIndexChanged(previousCommitIndex, newCommitIndex, LEADER, primaryState0.currentTerm))

						val electorate0B = deriveElectorateFrom(primaryState0)
						if electorate0B ne electorate0A then electorate0A = electorate0B
						else keepLooping = false
					}
				}

				// Dispatches fulfilled awaiters strictly in registration (FIFO) order from the head of the queue.
				// Because awaiters are appended in non-decreasing targetIndex order, fulfilled awaiters form a contiguous prefix.
				// Each fulfilled awaiter is dequeued prior to notification, preserving safety against re-entrant buffer modifications:
				// - If an observer synchronously adds a new awaiter, it is appended to the tail with a targetIndex > commitIndex, leaving head dispatch unaffected.
				// - If an observer synchronously triggers leadership exit (e.g., via abdication), handleExit seizes and clears the remaining buffer, terminating this loop immediately and safely.
				// - Under the Decoupled Mutation Contract, observers cannot synchronously mutate the primary state or advance the commit index, eliminating rescan loops.
				while (currentRole eq thisLeader) && recordBecomesCommittedCaptors.nonEmpty && commitIndex >= recordBecomesCommittedCaptors.head.targetIndex do {
					val awaiter = recordBecomesCommittedCaptors.removeHead()
					awaiter.captureSync(primaryState0)
				}

				// Start the decoupled applier if idle; an already-running DecoupledApplierRun re-checks commitIndex and latestSnapshot before completing.
				if (currentRole eq thisLeader) && commitIndex > highestAppliedCommandIndex && decoupledCommandsApplierCompletion.isCompleted then {
					startApplyingCommittedCommands(primaryState0, mustInstallSnapshot = false)
				}

				// Trigger abdication (in a decoupled maneer) if all the conditions become satisfied.
				triggerAbdicationIfPreconditionsAreMet()

				assert(primaryStateFence.committedState.is(primaryState0), "An observer of the awaiter mutated the primary state synchronously, violating the decoupled mutation contract.")
			}

			/** Captures an asynchronous event that completes when the `commitIndex` reaches or exceeds the specified target index.\
			 * If the current `commitIndex` is already greater than or equal to `targetIndex`, it returns a synchronous pre-completed capture.\
			 * Otherwise, it registers a `Captor` in the `recordBecomesCommittedCaptors` collection which will be fulfilled by `updateCommitIndex`.\
			 *
			 * @note Commitment Barrier Invariant: This method functions strictly as a commit-watermark barrier. It never completes while
			 * the leader remains in office unless `commitIndex >= targetIndex` (e.g. `commitIndex >= jecIndex` or `commitIndex >= commandRecordIndex`).
			 * Consequently, when this capture resolves while `currentRole eq thisLeader`, `commitIndex >= targetIndex` is already guaranteed
			 * to be true. It never completes with a failure or uncommitted status while leading; if quorum is lost, it remains suspended
			 * until the leader exits office (where awaiters are seized in [[handleExit]]).
			 *
			 * @param targetIndex the record index to wait for.
			 * @return a [[sequencer.Capture]] that resolves to the [[PrimaryState]] when the commit index reaches the target. */
			private def awaitCommitWatermark(primaryState: PrimaryState, targetIndex: RecordIndex)(using Context): sequencer.Capture[PrimaryState] = Trace.step(() => s"awaitCommitWatermark($targetIndex)") {
				assert(primaryStateFence.committedState.is(primaryState))
				if commitIndex >= targetIndex then sequencer.Capture_ready(primaryState)
				else {
					val awaiter = new RecordBecomesCommittedCaptor(targetIndex)
					recordBecomesCommittedCaptors.addOne(awaiter)
					awaiter
				}
			}

			private def triggerAbdicationIfPreconditionsAreMet()(using Trace.Context): Unit = {
				if (currentRole eq thisLeader) && isGhostAndAllLearnersCommittedTheExcludingSec then sequencer.run {
					if currentRole eq thisLeader then {
						for primaryState <- primaryStateFence.causalAnchor() do {
							if (currentRole eq thisLeader) && isGhost then {
								val electorate = deriveElectorateFrom(primaryState)
								retireDueToExclusion(primaryState, electorate)
							}
						}
					}
				}
			}

			/** @return true if leading as a ghost, all active learners have committed the [[SoleElectorateChange]] that excluded this ghost leader, and all the participants that are driven to retirement committed their corresponding excluding SECs. */
			private def isGhostAndAllLearnersCommittedTheExcludingSec: Boolean = {
				indexOfSecThatExcludedMe > 0
					&& learnerProgressByIndex.forall(_.highestRecordIndexKnowToBeCommitted >= indexOfSecThatExcludedMe)
					&& (latestDerivedElectorate.get.members.nonEmpty || retiringLearnersById.forall { entry =>
					entry._2.highestRecordIndexKnowToBeCommitted >= entry._2.excludingSecIndex
				})
			}

			/** Retires this [[Leader]] after observing an active [[Electorate]] that excludes it.
			 * When `excludingElectorate` is a non-empty [[SoleElectorate]], transitions immediately to [[Retiring]] so the successor electorate can authorize quiescence. When `excludingElectorate` is an empty (vanishing) [[SoleElectorate]], no successor leader will exist to authorize quiescence, so this ghost leader first invokes [[authorizeQuiescenceTo]] for remaining peers and then self-authorizes and retires upon completion. When `excludingElectorate` is a [[JointElectorate]], transitions directly to [[Quiesced]]. */
			override def retireDueToExclusion(primaryState: PrimaryState, excludingElectorate: Electorate)(using Trace.Context): Unit = {
				excludingElectorate match {
					case sole: SoleElectorate =>
						if sole.members.length > 0 then become(Retiring(primaryState.currentTerm, sole.term, sole.changeIndex, sole.members))
						else {
							val nonNewPeers: Set[ParticipantId] = sole.backingElectorateChange.oldParticipants.union(clusterBridge.getOtherProbableParticipants).filterNot(p => p == boundParticipantId || decommissionedRetirees.contains(p) || acknowledgedQuiescencePermissions.contains(p))
							authorizeQuiescenceTo(nonNewPeers, sole.changeIndex, sole.term)
						}

					case joint: JointElectorate =>
						become(Quiesced(Success(s"Not a member of the active joint electorate at index ${joint.changeIndex}.")))
				}
			}

			override def handleTermUpdated(primaryState: PrimaryState, maybeLeaderId: Maybe[ParticipantId])(using Context): Unit = {
				Trace.step("Leader.handleTermUpdated") {
					Trace.trace(s"About to abdicate due to term update.")
					become(maybeLeaderId.fold(Isolated(primaryStateFence))(Follower(primaryState.currentTerm, _, primaryStateFence)))
				}
			}
		}

		private def Leader(term: Term, primaryState: PrimaryState, electorate: Electorate, psf: CausalFence[PrimaryState, sequencer.type]): Maybe[Leader] = {
			currentRole match {
				case leader: Leader if leader.leadedTerm == term && (leader.primaryStateFence eq psf) => Maybe.empty
				case _ => Maybe(new Leader(term, primaryState, electorate, psf))
			}
		}

		//// LearnerProgress ////

		/** Defined to prevent the compiler from generating a synthetic companion. */
		private inline def LearnerProgress(firstEmptyRecordIndex: RecordIndex): LearnerProgress = new LearnerProgress(firstEmptyRecordIndex)

		/** Tracks the progress of replication to a specific learner peer within the continuous stream pipeline.
		 * @param firstEmptyRecordIndex the initial log index from which the leader will begin replicating. */
		private final class LearnerProgress(firstEmptyRecordIndex: RecordIndex) extends PeerProgressView {
			/** The index of the next record to send to the peer assuming the in-flight appends will fail.
			 * This is the index of the highest record for which an append result hasn't been received, successful or not.\
			 * Expresses the lower bound of unacknowledged log entries (where replication resumes if an in-flight attempt fails or a rejection occurs).
			 * Optimistically initialized to the first empty record index of the leader's workspace for all participants, assuming each follower's log is already up-to-date with the leader's log.
			 * If a follower's log is actually behind or inconsistent, this index is decremented upon rejection until logs align.
			 * @note TODO: Consider initializing it with the first empty record index unless the last filled ones are electorate changes, in which case initialize with the index of the first of them. Sending extra [[ElectorateChange]] instances is cheap and may avoid rejections due to need of an earlier [[Record]]. */
			var pessimisticIndexOfNextRecordToSend: RecordIndex = firstEmptyRecordIndex
			/** The index of the next record to send to the peer assuming the in-flight appends will succeed.
			 * If a follower's log is actually behind or inconsistent, this index is decremented upon rejection until logs align.
			 * @note TODO: Consider initializing it with the first empty record index unless the last filled ones are electorate changes, in which case initialize with the index of the first of them. Sending extra [[ElectorateChange]] instances is cheap and may avoid rejections due to need of an earlier [[Record]]. */
			var optimisticIndexOfNextRecordToSend: RecordIndex = pessimisticIndexOfNextRecordToSend
			/** The highest record index known to be replicated to the peer.
			 * This is the index of the highest record for which a successful append result hasn't been received.\
			 * Conservatively initialized to 0 at the start of the leader's term to ensure the leader does not overestimate follower replication state and retries appends if necessary. */
			var highestRecordIndexKnownToBeAppended: RecordIndex = 0
			/** The highest record index known to be committed by the peer.
			 * Conservatively initialized to 0 at the start of the leader's term to ensure the leader does not overestimate follower replication state and only advances commitIndex when a true majority is confirmed. */
			var highestRecordIndexKnowToBeCommitted: RecordIndex = 0
			/** Monotonic serial number of the last append RPC emitted to this peer. */
			var lastEmittedAppendSerial: Int = 0
			/** Monotonic serial number of the last append RPC response processed for this peer. */
			var lastReceivedAppendSerial: Int = 0
			/** The active timer token used for delaying retries to unreachable learners. */
			var unreachableRetryWakeUpToken: Maybe[WakeUpToken] = Maybe.empty
			/** Total consecutive unreachable outcomes for this learner. */
			var unreachableAttempts: Int = 0
			/** Consecutive unreachable outcomes for this learner while leading as ghost under an empty active electorate. */
			var unreachableAttemptsUnderEmptyElectorate: Int = 0
			/** True if the last append response from this peer indicated that it is in the RETIRING role. */
			var respondedAsRetiring: Boolean = false
			/** The index of the [[SoleElectorateChange]] that excludes this learner, or 0 if it is not retiring. */
			var excludingSecIndex: RecordIndex = 0
			/** Flag indicating whether this progress tracker has been decommissioned and should not issue or process appends. */
			var isDecommissioned: Boolean = false

			/** Decommissions this progress tracker, cancelling any scheduled unreachable retry timer. */
			def decommission(): Unit = {
				isDecommissioned = true
				unreachableRetryWakeUpToken.foreach(_.cancel())
				unreachableRetryWakeUpToken = Maybe.empty
			}

			/** @return true if the learner is retiring (i.e., it is excluding index is greater than 0). */
			inline def isRetiring: Boolean = excludingSecIndex > 0

			/** @return the current number of in-flight append requests sent to this peer. */
			inline def inFlightAppendCount: Int = lastEmittedAppendSerial - lastReceivedAppendSerial
		}

		//// MISCELLANEOUS

		/** Asks the [[Electorate.peers]] how they are ([[ClusterBridge.howAreYou]]) in a coalesced manner: If an equivalent question is in flight, reuses the same pending [[sequencer.Capture]] of the in-flight question; otherwise, a new request is done.
		 * @param participantsIds the [[ParticipantId]]s of the target participants.
		 * @param stateInfo the [[StateInfo]] to put in the inquires.
		 * @return An [[IndexedSeq]] containing a [[sequencer.Capture]] for each [[ParticipantId]] in the provided array. Each [[sequencer.Capture]] element is the one returned by [[ClusterBridge.howAreYou]] applied to the corresponding [[ParticipantId]] in the provided array. */
		private def askHowOtherParticipantsAre(participantsIds: IArray[ParticipantId], stateInfo: StateInfo): IArray[sequencer.Capture[StateInfo]] = {
			participantsIds.mapWithIndex { (participantId, _) =>
				coalescedHowAreYou.getOrStart((participantId, stateInfo), true)
			}
		}

		/** Attempts to transition this participant to the [[QUIESCED]] role.\
		 * This check is performed whenever a potential prerequisite for quiescence is met (e.g., entering the retiring role, or receiving permission to quiesce).\
		 * The transition proceeds if the participant is in the [[RETIRING]] role and protocol permission was granted at or after the excluding electorate change.\
		 * Outbound log replication pipelines and quiescence authorization tracking are strictly encapsulated within [[Leader]] and cease upon exiting that role (or upon completing the authorization loop in the case of a vanishing ghost leader). */
		private def becomeQuiescedIfEligible(indexOfExcludingSec: RecordIndex)(using Trace.Context): Unit = {
			Trace.step("becomeQuiescedIfEligible") {
				if currentRole.ordinal == RETIRING && quiescenceGrantor.isDefined && indexOfExcludingSec <= indexOfSecUpToWhichIHavePermissionToQuiesce
				then become(Quiesced(Success(s"The incoming leader ${quiescenceGrantor.value} authorized quiescence.")))
			}
		}

		private def illegalStateQuiesce(detail: String = "")(using Trace.Context): Role = {
			Trace.step("illegalStateQuiesce") {
				val failure = new IllegalStateException(s"Should never happen. $detail")
				Trace.error(s"Should never happen", failure)
				become(Quiesced(Failure(failure)))
			}
		}

		//// NOTIFICATIONS

		def subscribe(listener: NotificationListener): Unit = {
			checkWithin()
			notificationListeners.put(listener, None)
		}

		def unsubscribe(listener: NotificationListener): Boolean = {
			checkWithin()
			notificationListeners.remove(listener) eq None
		}

		/** @param notifier a function that receives a [[NotificationListener]] and calls one of its methods. */
		private def notifyListeners(notifier: NotificationListener => Unit)(using Trace.Context): Unit = {
			notificationListeners.forEach { (listener, _) =>
				try notifier(listener)
				catch {
					case NonFatal(e) => Trace.error(s"$boundParticipantId: A notification listener threw:", e)
				}
			}
		}
	}
}
