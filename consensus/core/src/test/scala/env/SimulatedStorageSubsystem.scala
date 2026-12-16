package readren.consensus.env

import readren.common.Maybe
import readren.consensus.protocol.*

import scala.collection.mutable

/** A suspended persistence write operation awaiting explicit completion or failure injection in [[SimulatedStorageSubsystem]].
 * @param opId unique identifier of this persistence operation.
 * @param nodeId identifier of the node performing the workspace save.
 * @param term the term stored in the workspace being saved.
 * @param logBufferOffset the starting index of the log buffer in the workspace being saved.
 * @param firstEmptyRecordIndex the next unallocated log index in the workspace being saved.
 * @param records the snapshot of log records contained in the workspace being saved.
 * @param snapshot the latest state machine and configuration snapshot present in the workspace being saved.
 * @param completeOp callback that commits the workspace copy to durable memory and schedules completion on the node's [[StepDoer]].
 * @param failOp callback that schedules a persistence failure on the node's [[StepDoer]]. */
final case class PendingPersistence(
	opId: StorageOpId,
	nodeId: NodeId,
	term: Term,
	logBufferOffset: RecordIndex,
	firstEmptyRecordIndex: RecordIndex,
	records: IArray[Record],
	snapshot: Maybe[SnapshotData[NodeId]],
	completeOp: () => Unit,
	failOp: Throwable => Unit
)

/** Categorizes the workspace lifecycle operation awaiting asynchronous completion in [[SimulatedStorageSubsystem]]. */
enum StorageLifecycleOperationKind {
	/** Loading durable workspace state via [[EnvironmentNode.TestStorage.load]]. */
	case Load
	/** Purging mounted workspace resources via [[EnvironmentNode.TestWorkspace.release]]. */
	case Release
}

/** A suspended workspace lifecycle operation ([[StorageLifecycleOperationKind.Load]] or [[StorageLifecycleOperationKind.Release]]) awaiting explicit completion or failure injection in [[SimulatedStorageSubsystem]].
 * @param opId unique identifier of this lifecycle operation.
 * @param nodeId identifier of the node performing the storage lifecycle operation.
 * @param kind the specific [[StorageLifecycleOperationKind]] awaiting completion.
 * @param completeOp callback that performs the lifecycle work and schedules completion on the node's [[StepDoer]].
 * @param failOp callback that schedules a failure on the node's [[StepDoer]]. */
final case class PendingStorageLifecycleOperation(
	opId: StorageOpId,
	nodeId: NodeId,
	kind: StorageLifecycleOperationKind,
	completeOp: () => Unit,
	failOp: Throwable => Unit
)

/** Asynchronous persistence queue and storage fault-injection subsystem (Tier 1) for [[ConsensusEnvironment]].
 *
 * Manages workspace saves that exceed a node's automatic persistence thresholds ([[EnvironmentNode.autoSucceedUntilTerm]] or [[EnvironmentNode.autoSucceedUntilRecordIndex]]), as well as deferred [[EnvironmentNode.TestStorage.load]] and [[EnvironmentNode.TestWorkspace.release]] operations, allowing tests to interleave, delay, or fail disk operations deterministically.
 * @param env the owning [[ConsensusEnvironment]]. */
class SimulatedStorageSubsystem(env: ConsensusEnvironment) {
	/** Shared monotonic ID generator incremented by nextStorageOpId() and cleared by reset(), shared across saves and lifecycle ops to guarantee a disjoint ID namespace. */
	private var storageOpIdSequencer: StorageOpId = 0
	/** Shared pending queues also cleared by reset() and pruned by discardPendingPersistenceFor() on node crash. */
	private val pendingPersistenceMap: mutable.Map[StorageOpId, PendingPersistence] = mutable.Map.empty
	private val pendingLifecycleOperationsMap: mutable.Map[StorageOpId, PendingStorageLifecycleOperation] = mutable.Map.empty

	/** Resets the storage operation ID counter and clears all pending persistence and lifecycle operations. */
	private[env] def reset(): Unit = {
		storageOpIdSequencer = 0
		pendingPersistenceMap.clear()
		pendingLifecycleOperationsMap.clear()
	}

	/** Allocates the next monotonically increasing [[StorageOpId]]. */
	private[env] def nextStorageOpId(): StorageOpId = {
		storageOpIdSequencer += 1
		storageOpIdSequencer
	}

	/** Enqueues a suspended [[PendingPersistence]] operation into the pending registry. */
	private[env] def registerPendingPersistence(p: PendingPersistence): Unit = {
		pendingPersistenceMap(p.opId) = p
	}

	/** Enqueues a suspended [[PendingStorageLifecycleOperation]] into the pending registry. */
	private[env] def registerPendingLifecycleOperation(op: PendingStorageLifecycleOperation): Unit = {
		pendingLifecycleOperationsMap(op.opId) = op
	}

	/** Removes all pending persistence and lifecycle operations owned by `nodeId` without invoking completion callbacks. */
	private[env] def discardPendingPersistenceFor(nodeId: NodeId): Unit = {
		pendingPersistenceMap.filterInPlace((_, p) => p.nodeId != nodeId)
		pendingLifecycleOperationsMap.filterInPlace((_, op) => op.nodeId != nodeId)
	}

	/** Returns all currently suspended persistence operations across the cluster, ordered by `opId`. */
	def pendingPersistenceOperations: Seq[PendingPersistence] = pendingPersistenceMap.values.toSeq.sortBy(_.opId)

	/** Returns all currently suspended lifecycle operations (`Load` and `Release`) across the cluster, ordered by `opId`. */
	def pendingLifecycleOperations: Seq[PendingStorageLifecycleOperation] = pendingLifecycleOperationsMap.values.toSeq.sortBy(_.opId)

	/** @return `true` if any storage save or lifecycle operation is currently pending across the cluster. */
	def hasPendingOperations: Boolean = pendingPersistenceMap.nonEmpty || pendingLifecycleOperationsMap.nonEmpty

	/** @return `true` if `ref` currently has at least one pending storage save or lifecycle operation. */
	def hasPendingOperationsFor(ref: NodeRef): Boolean = {
		val nodeId = ref.asNodeId
		pendingPersistenceMap.values.exists(_.nodeId == nodeId) || pendingLifecycleOperationsMap.values.exists(_.nodeId == nodeId)
	}

	/** Returns all pending storage save and lifecycle operation IDs for `ref`, ordered by ascending `opId`. */
	def pendingOperationIdsFor(ref: NodeRef): Seq[StorageOpId] = {
		val nodeId = ref.asNodeId
		val saveIds = pendingPersistenceMap.values.collect { case p if p.nodeId == nodeId => p.opId }
		val lifecycleIds = pendingLifecycleOperationsMap.values.collect { case op if op.nodeId == nodeId => op.opId }
		(saveIds ++ lifecycleIds).toSeq.sorted
	}

	/** Completes a specific pending workspace save operation, committing its contents to the node's durable storage.
	 * @param opId the identifier of the pending storage save operation.
	 * @return true if the operation was found and completed; false otherwise. */
	def completeStorageSave(opId: StorageOpId): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteStorageSave(opId)) {
		pendingPersistenceMap.remove(opId).fold(false) { p =>
			p.completeOp()
			true
		}
	}

	/** Completes the oldest pending workspace save operation for `nodeRef` in FIFO order.
	 * @param nodeRef the node whose next pending save should be completed.
	 * @return true if a pending save existed for `nodeRef` and was completed; false otherwise. */
	def completeNextStorageSave(nodeRef: NodeRef): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteNextStorageSave(nodeRef.asNodeId)) {
		val nodeId = nodeRef.asNodeId
		pendingPersistenceOperations.find(_.nodeId == nodeId).fold(false) { p =>
			completeStorageSave(p.opId)
		}
	}

	/** Completes all currently pending workspace save operations for `nodeRef` in FIFO order.
	 * @param nodeRef the node whose pending saves should all be completed.
	 * @return the number of storage save operations completed. */
	def completeAllStorageSaves(nodeRef: NodeRef): Int = env.journal.recordOrExecute(EnvOperation.CompleteAllStorageSaves(nodeRef.asNodeId)) {
		val nodeId = nodeRef.asNodeId
		val matching = pendingPersistenceOperations.filter(_.nodeId == nodeId)
		for p <- matching do completeStorageSave(p.opId)
		matching.size
	}

	/** Fails a specific pending workspace save operation with `error`, leaving the node's previously saved memory intact.
	 * @param opId the identifier of the pending storage save operation to fail.
	 * @param error the exception delivered to the storage save caller.
	 * @return true if the operation was found and failed; false otherwise. */
	def failStorageSave(opId: StorageOpId, error: Throwable): Boolean = env.journal.recordOrExecute(EnvOperation.FailStorageSave(opId, error.getMessage)) {
		pendingPersistenceMap.remove(opId).fold(false) { p =>
			p.failOp(error)
			true
		}
	}

	/** Completes a specific pending storage lifecycle operation ([[StorageLifecycleOperationKind.Load]] or [[StorageLifecycleOperationKind.Release]]).
	 * @param opId the identifier of the pending lifecycle operation.
	 * @return `true` if the operation was found and completed; `false` otherwise. */
	def completeLifecycleOperation(opId: StorageOpId): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteStorageLifecycleOperation(opId)) {
		pendingLifecycleOperationsMap.remove(opId).fold(false) { op =>
			op.completeOp()
			true
		}
	}

	/** Fails a specific pending storage lifecycle operation with `error`.
	 * @param opId the identifier of the pending lifecycle operation to fail.
	 * @param error the exception delivered to the caller.
	 * @return `true` if the operation was found and failed; `false` otherwise. */
	def failLifecycleOperation(opId: StorageOpId, error: Throwable): Boolean = env.journal.recordOrExecute(EnvOperation.FailStorageLifecycleOperation(opId, error.getMessage)) {
		pendingLifecycleOperationsMap.remove(opId).fold(false) { op =>
			op.failOp(error)
			true
		}
	}

	/** Completes a specific pending storage save or lifecycle operation identified by `opId`.
	 * @param opId the operation identifier across saves, loads, and releases.
	 * @return `true` if a matching pending operation existed and was completed; `false` otherwise. */
	def completeOperation(opId: StorageOpId): Boolean = {
		// Relies on storageOpIdSequencer assigning disjoint IDs across both maps so at most one branch matches.
		if pendingPersistenceMap.contains(opId) then completeStorageSave(opId)
		else if pendingLifecycleOperationsMap.contains(opId) then completeLifecycleOperation(opId)
		else false
	}

	/** Completes the oldest pending storage save or lifecycle operation for `nodeRef` in FIFO `opId` order.
	 * @param nodeRef the node whose next pending storage operation should be completed.
	 * @return `true` if a pending storage operation existed for `nodeRef` and was completed; `false` otherwise. */
	def completeNextOperation(nodeRef: NodeRef): Boolean = env.journal.recordOrExecute(EnvOperation.CompleteNextStorageOperation(nodeRef.asNodeId)) {
		// Inner completeOperation calls are suppressed from re-recording by EnvironmentJournal.recordOrExecute's re-entrant replay guard.
		pendingOperationIdsFor(nodeRef).headOption.fold(false)(completeOperation)
	}

	/** Completes all currently pending storage save and lifecycle operations for `nodeRef` in FIFO `opId` order.
	 * @param nodeRef the node whose pending storage operations should all be completed.
	 * @return the number of storage operations completed. */
	def completeAllOperations(nodeRef: NodeRef): Int = env.journal.recordOrExecute(EnvOperation.CompleteAllStorageOperations(nodeRef.asNodeId)) {
		val ids = pendingOperationIdsFor(nodeRef)
		// Inner completeOperation calls are suppressed from re-recording by EnvironmentJournal.recordOrExecute's re-entrant replay guard.
		for id <- ids do completeOperation(id)
		ids.size
	}

	/** Toggles synchronous auto-succeed persistence mode vs. manual asynchronous persistence queueing for a specific node or across all nodes.
	 * @param targetNode the target node to toggle, or [[None]] (or `"all"`) to toggle all nodes in the cluster. */
	def toggleStorageAutoSucceed(targetNode: Option[NodeRef] = None): Unit = env.journal.recordOrExecute(EnvOperation.ToggleStorageAutoSucceed(targetNode.map(_.asNodeId))) {
		targetNode match {
			case Some(ref) if ref.asNodeId.nonEmpty && ref.asNodeId != "all" =>
				val n = env.node(ref)
				val currentlyAuto = n.autoSucceedUntilTerm == Int.MaxValue && n.autoSucceedUntilRecordIndex == Long.MaxValue
				if currentlyAuto then n._autoSucceedUntilRecordIndex = 0L
				else {
					n._autoSucceedUntilTerm = Int.MaxValue.asInstanceOf[Term]
					n._autoSucceedUntilRecordIndex = Long.MaxValue
				}
			case _ =>
				val anyAuto = (0 until env.clusterSize).exists(i => env.node(i).autoSucceedUntilTerm == Int.MaxValue && env.node(i).autoSucceedUntilRecordIndex == Long.MaxValue)
				for i <- 0 until env.clusterSize do {
					val n = env.node(i)
					if anyAuto then n._autoSucceedUntilRecordIndex = 0L
					else {
						n._autoSucceedUntilTerm = Int.MaxValue.asInstanceOf[Term]
						n._autoSucceedUntilRecordIndex = Long.MaxValue
					}
				}
		}
	}
}
