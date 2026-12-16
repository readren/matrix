package readren.consensus.env

import readren.consensus.protocol.*

import scala.collection.mutable

/** Categorizes the host [[readren.consensus.ConsensusParticipantSdm.StateMachine]] operation awaiting asynchronous completion in [[SimulatedStateMachineSubsystem]]. */
enum StateMachineOperationKind {
	/** Application of a committed client command at `index` with client serial `commandSerial`. */
	case ApplyClientCommand(index: RecordIndex, commandSerial: Int)
	/** Startup recovery query for the highest applied command log index. */
	case RecoverIndexOfLastAppliedCommand
	/** Capture of a serialized state machine snapshot for log compaction. */
	case TakeSnapshot
	/** Installation of a leader-supplied state machine snapshot. */
	case InstallSnapshot
}

/** A suspended state machine operation awaiting explicit completion or failure injection in [[SimulatedStateMachineSubsystem]].
 * @param opId unique identifier of this state machine operation.
 * @param nodeId identifier of the node whose state machine issued the operation.
 * @param kind the specific [[StateMachineOperationKind]] awaiting completion.
 * @param completeOp callback that executes the operation body and schedules completion on the node's [[StepDoer]].
 * @param failOp callback that schedules a failure on the node's [[StepDoer]]. */
final case class PendingStateMachineOperation(
	opId: StateMachineOpId,
	nodeId: NodeId,
	kind: StateMachineOperationKind,
	completeOp: () => Unit,
	failOp: Throwable => Unit
)

/** Asynchronous state machine queue and fault-injection subsystem (Tier 1) for [[ConsensusEnvironment]].
 *
 * Manages deferred [[EnvironmentNode.TestStateMachine]] operations whenever [[ConsensusEnvironment.localIoPolicy]] defers state machine execution, allowing discrete-event drivers and unit tests to interleave, reorder, or fail state machine completions deterministically.
 * @param env the owning [[ConsensusEnvironment]]. */
class SimulatedStateMachineSubsystem(env: ConsensusEnvironment) {
	/** Shared monotonic ID generator incremented by nextOperationId() and cleared by reset(). */
	private var opIdSequencer: StateMachineOpId = 0
	/** Shared pending queue also cleared by reset() and pruned by discardPendingOperationsFor() on node crash. */
	private val pendingOperationsMap: mutable.Map[StateMachineOpId, PendingStateMachineOperation] = mutable.Map.empty

	/** Resets the state machine operation ID counter and clears all pending operations. */
	private[env] def reset(): Unit = {
		opIdSequencer = 0
		pendingOperationsMap.clear()
	}

	/** Allocates the next monotonically increasing [[StateMachineOpId]]. */
	private[env] def nextOperationId(): StateMachineOpId = {
		opIdSequencer += 1
		opIdSequencer
	}

	/** Enqueues a suspended [[PendingStateMachineOperation]] into the pending registry. */
	private[env] def registerPendingOperation(op: PendingStateMachineOperation): Unit = {
		pendingOperationsMap(op.opId) = op
	}

	/** Removes all pending state machine operations owned by `nodeId` without invoking completion callbacks. */
	private[env] def discardPendingOperationsFor(nodeId: NodeId): Unit = {
		pendingOperationsMap.filterInPlace((_, op) => op.nodeId != nodeId)
	}

	/** Returns all currently suspended state machine operations across the cluster, ordered by `opId`. */
	def pendingOperations: Seq[PendingStateMachineOperation] = pendingOperationsMap.values.toSeq.sortBy(_.opId)

	/** Returns all currently suspended state machine operations for `ref`, ordered by `opId`. */
	def pendingOperationsFor(ref: NodeRef): Seq[PendingStateMachineOperation] = {
		val nodeId = ref.asNodeId
		pendingOperationsMap.values.filter(_.nodeId == nodeId).toSeq.sortBy(_.opId)
	}

	/** @return `true` if any state machine operation is currently pending across the cluster. */
	def hasPendingOperations: Boolean = pendingOperationsMap.nonEmpty

	/** @return `true` if `ref` currently has at least one pending state machine operation. */
	def hasPendingOperationsFor(ref: NodeRef): Boolean = {
		val nodeId = ref.asNodeId
		pendingOperationsMap.values.exists(_.nodeId == nodeId)
	}

	/** Completes a specific pending state machine operation.
	 * @param opId the identifier of the pending operation.
	 * @return `true` if the operation was found and completed; `false` otherwise. */
	def completeOperation(opId: StateMachineOpId): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteStateMachineOperation(opId)) {
		pendingOperationsMap.remove(opId).fold(false) { op =>
			op.completeOp()
			true
		}
	}

	/** Completes the oldest pending state machine operation for `nodeRef` in FIFO `opId` order.
	 * @param nodeRef the node whose next pending state machine operation should be completed.
	 * @return `true` if a pending operation existed for `nodeRef` and was completed; `false` otherwise. */
	def completeNextOperation(nodeRef: NodeRef): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteNextStateMachineOperation(nodeRef.asNodeId)) {
		// Inner completeOperation call is suppressed from re-recording by EnvironmentJournal.recordOrExecute's re-entrant replay guard.
		pendingOperationsFor(nodeRef).headOption.fold(false) { op =>
			completeOperation(op.opId)
		}
	}

	/** Completes all currently pending state machine operations for `nodeRef` in FIFO `opId` order.
	 * @param nodeRef the node whose pending operations should all be completed.
	 * @return the number of state machine operations completed. */
	def completeAllOperations(nodeRef: NodeRef): Int = env.journal.recordOrExecute(EnvOperation.CompleteAllStateMachineOperations(nodeRef.asNodeId)) {
		val matching = pendingOperationsFor(nodeRef)
		// Inner completeOperation calls are suppressed from re-recording by EnvironmentJournal.recordOrExecute's re-entrant replay guard.
		for op <- matching do completeOperation(op.opId)
		matching.size
	}

	/** Fails a specific pending state machine operation with `error`.
	 * @param opId the identifier of the pending state machine operation to fail.
	 * @param error the exception delivered to the caller.
	 * @return `true` if the operation was found and failed; `false` otherwise. */
	def failOperation(opId: StateMachineOpId, error: Throwable): Boolean = env.journal.recordOrExecute(EnvOperation.FailStateMachineOperation(opId, error.getMessage)) {
		pendingOperationsMap.remove(opId).fold(false) { op =>
			op.failOp(error)
			true
		}
	}
}
