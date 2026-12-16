package readren.consensus

import munit.FunSuite
import readren.common.{BufferByteSource, Maybe}
import readren.consensus.ConsensusParticipantSdm.*
import readren.consensus.env.*
import readren.consensus.protocol.*
import readren.sequencer.Doer

import java.io.{ByteArrayOutputStream, ObjectOutputStream}
import scala.collection.mutable
import scala.compiletime.asMatchable
import scala.util.{Success, Try}

/** Deterministic simulation tests exposing the `onInstallSnapshot` stall, pipelined `AppendRecords` overtaking, Hazard A-2 compaction race, superseding snapshot deferral, and missing `Starting` recovery barrier bugs targeted by Solution A. */
class ConsensusSnapshotApplierTest extends FunSuite {

	/** Serializes a minimal synthetic state-machine snapshot payload matching [[EnvironmentNode.machine]]'s wire layout.
	 * @param highestSerial highest client command serial reflected in the snapshot.
	 * @param highestIndex log [[RecordIndex]] represented by the snapshot.
	 * @return encoded snapshot bytes suitable for [[BufferByteSource]]. */
	private def encodeStateMachineSnapshotBytes(highestSerial: Int, highestIndex: RecordIndex): Array[Byte] = {
		val bytes = ByteArrayOutputStream()
		val out = ObjectOutputStream(bytes)
		out.writeInt(highestSerial)
		out.writeLong(highestIndex)
		out.flush()
		bytes.toByteArray
	}

	/** Delivers network packets and drains all node sequencers in rounds until `condition` holds or `maxRounds` is exhausted.
	 * @param env the [[ConsensusEnvironment]] under test.
	 * @param maxRounds maximum delivery-and-drain rounds before failing.
	 * @param condition stop predicate evaluated after each simulation round. */
	private def stepUntil(env: ConsensusEnvironment, maxRounds: Int = 200)(condition: => Boolean): Unit = {
		var round = 0
		while !condition && round < maxRounds do {
			round += 1
			env.network.deliverAll()
			env.runAllNodesUntilIdle()
		}
		assert(condition, s"Condition was not reached within $maxRounds simulation rounds.")
	}

	/** Delivers packets solely between `nodeA` and `nodeB` and drains their sequencers in rounds until `condition` holds.
	 * @param env the [[ConsensusEnvironment]] under test.
	 * @param nodeA first node index in the isolated sub-quorum.
	 * @param nodeB second node index in the isolated sub-quorum.
	 * @param maxRounds maximum delivery-and-drain rounds before failing.
	 * @param condition stop predicate evaluated after each round. */
	private def stepBetween(env: ConsensusEnvironment, nodeA: Int, nodeB: Int, maxRounds: Int = 100)(condition: => Boolean): Unit = {
		var round = 0
		while !condition && round < maxRounds do {
			round += 1
			env.network.deliverAllBetween(nodeA, nodeB)
			env.network.deliverAllBetween(nodeB, nodeA)
			env.runNodeUntilIdle(nodeA)
			env.runNodeUntilIdle(nodeB)
		}
		assert(condition, s"Condition between nodes p-$nodeA and p-$nodeB was not reached within $maxRounds rounds.")
	}

	/** Submits `count` client commands to `leaderIdx` sequentially until each commits and settles, establishing an elected leader and committed baseline.
	 * @param env the [[ConsensusEnvironment]] under test.
	 * @param leaderIdx index of the target node to elect and drive.
	 * @param count number of commands to commit sequentially.
	 * @return the [[RecordIndex]] of the last committed command. */
	private def electLeaderAndCommit(env: ConsensusEnvironment, leaderIdx: Int, count: Int): RecordIndex = {
		var lastIndex = 0L
		for _ <- 1 to count do {
			val handle = env.submitClientCommand(leaderIdx, 1)
			stepUntil(env) {
				env.clientCommandStatus(handle.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
					env.network.pendingPackets.isEmpty
			}
			val ClientCommandStatus.Processed(idx, _) = env.clientCommandStatus(handle.commandId): @unchecked
			lastIndex = idx
		}
		lastIndex
	}

	/** Quiesces any active nodes in `env` and asserts zero leaked commands or unclosed snapshot handles across every node.
	 * @param env the [[ConsensusEnvironment]] to tear down and verify. */
	private def quiesceClusterAndAssertNoResourceLeaks(env: ConsensusEnvironment): Unit = {
		for i <- 0 until env.clusterSize do {
			val node = env.node(i)
			if !node.isDown && node.participant != null then {
				node.stepDoer.executeSequentially(() => node.participant.quiesce())
				env.runNodeUntilIdle(i)
			}
			node.assertNoResourceLeaks()
		}
	}

	/** Exercises Hazard A-1 by suspending `applyClientCommand` on `p-2`, delaying `Workspace.resetLog` persistence in [[SimulatedStorageSubsystem]], and settling `applyClientCommand` across either save success or save failure.
	 * @param failPersistence when `true`, fails `Storage.save` to verify prior durable snapshot preservation and clean working-resource disposal. */
	private def setupSuspendedApplierWithPendingInstallPersistence(failPersistence: Boolean): Unit = {
		val env = new ConsensusEnvironment(
			clusterSize = 3,
			maxInFlightAppendsPerPeer = 2,
			logCompactionThreshold = 3,
			initialLogRetentionAfterSnapshot = 1,
			remembersLastAppliedCommandIndex = true
		)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)

		var priorDurableSnapshotIndex = 0L
		if failPersistence then {
			// Ensure p-2 compacts and holds an initial durable snapshot before testing save failure.
			electLeaderAndCommit(env, leaderIdx = 0, count = 4)
			stepUntil(env) {
				node2.storage.savedMemory.maybeLatestSnapshot.isDefined
			}
			priorDurableSnapshotIndex = node2.storage.savedMemory.maybeLatestSnapshot.get.lastIncludedRecordIndex
		}

		// Suspend p-2's applyClientCommand on the next committed command.
		val targetApplyIndex = node2.machine.highestAppliedCommandIndex + 1L
		var suspendedApplyCaptor: Option[node2.sequencer.Captor[Int]] = None
		var suspendedApplyFinish: Option[() => Int] = None
		var installSnapshotInvoked = false

		node2.machine.setApplyClientCommandInterceptor { (index, _, applyDefault) =>
			if index == targetApplyIndex && suspendedApplyCaptor.isEmpty then {
				val captor = node2.sequencer.Captor[Int]()
				suspendedApplyCaptor = Some(captor)
				suspendedApplyFinish = Some(() => applyDefault())
				captor
			} else node2.sequencer.Keeper(applyDefault())
		}
		node2.machine.setInstallSnapshotInterceptor { (_, installDefault) =>
			installSnapshotInvoked = true
			installDefault()
			node2.sequencer.Capture_ready(Doer.successUnit)
		}

		val hA = env.submitClientCommand(0, 1)
		val hB = env.submitClientCommand(0, 1)
		stepUntil(env) {
			env.clientCommandStatus(hA.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
				env.clientCommandStatus(hB.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
				suspendedApplyCaptor.isDefined &&
				env.network.pendingPackets.isEmpty
		}

		// Advance p-0 and p-1 past p-2's log so p-0 compacts and triggers InstallSnapshot for p-2.
		for _ <- 1 to 6 do {
			val h = env.submitClientCommand(0, 1)
			stepBetween(env, 0, 1) {
				env.clientCommandStatus(h.commandId).isInstanceOf[ClientCommandStatus.Processed]
			}
		}
		stepBetween(env, 0, 1) {
			node0.storage.savedMemory.logBufferOffset > node2.storage.savedMemory.firstEmptyRecordIndex
		}

		// Drop stale undelivered packets in both directions with p-2 so p-0 retries and emits InstallSnapshot.
		while env.network.dropNext(0, 2) do ()
		while env.network.dropNext(2, 0) do ()
		env.runNodeUntilIdle(0)
		env.clock.advanceTimeMillis(2000)
		env.runNodeUntilIdle(0)
		assert(env.network.pendingPacketsBetween(0, 2).exists {
			case rp: RequestPacket => rp.rpc.isInstanceOf[ConsensusRpc.InstallSnapshot]
			case _ => false
		}, "Expected InstallSnapshot in transit to p-2.")

		// Gate persistence on p-2 so withLogReplaced mutates Workspace while Storage.save remains pending.
		env.updateDynamicSettings(autoSucceedUntilRecordIndex = Some(0L), targetNode = Some(2))
		var incomingTracked: Option[node2.TrackedSnapshotByteSource] = None
		node2.clusterBridge.setOnInboundSnapshotCloned(tracked => incomingTracked = Some(tracked))

		env.network.deliverAllBetween(0, 2)
		env.runNodeUntilIdle(2)

		assert(env.storage.hasPendingOperationsFor(2), "Expected Storage.save from withLogReplaced to be pending on p-2.")
		assert(!installSnapshotInvoked, "StateMachine.installSnapshot must not run before Storage.save settles.")
		assert(incomingTracked.isDefined, "Expected inbound snapshot source to be cloned and tracked.")

		if !failPersistence then {
			// Complete applyClientCommand BEFORE Storage.save completes: DecoupledApplierRun must wait for isLogReplacementInFlight to clear without IndexOutOfBoundsException.
			node2.stepDoer.executeSequentially(() => {
				val res = suspendedApplyFinish.get()
				suspendedApplyCaptor.get.captureSync(res)
			})
			env.runNodeUntilIdle(2)
			assertEquals(env.nodeRole(2), "FOLLOWER")
			assert(!installSnapshotInvoked, "installSnapshot must remain blocked while Storage.save is still in flight.")

			// Now allow Storage.save to succeed and converge the cluster.
			env.updateDynamicSettings(autoSucceedUntilRecordIndex = Some(Long.MaxValue), targetNode = Some(2))
			assert(env.storage.completeNextStorageSave(2))
			stepUntil(env) {
				env.network.pendingPackets.isEmpty &&
					node2.machine.highestAppliedCommandIndex == node0.machine.highestAppliedCommandIndex
			}
			assert(installSnapshotInvoked, "Expected snapshot installation after Storage.save succeeded.")
			env.oracle.checkLogMatching()
			quiesceClusterAndAssertNoResourceLeaks(env)
		} else {
			// Fail Storage.save first while applyClientCommand is still pending, then settle applyClientCommand.
			val opId = env.storage.pendingOperationIdsFor(2).head
			assert(env.storage.failStorageSave(opId, new java.io.IOException("simulated disk failure")))
			env.runNodeUntilIdle(2)
			assertEquals(env.nodeRole(2), "DOWN")
			assert(!installSnapshotInvoked, "Failed persistence must never install an unpersisted snapshot.")

			node2.stepDoer.executeSequentially(() => {
				val res = suspendedApplyFinish.get()
				suspendedApplyCaptor.get.captureSync(res)
			})
			env.runNodeUntilIdle(2)

			assertEquals(incomingTracked.get.closeCount, 1, "Unsaved incoming snapshot must be closed once after deferred workspace release.")
			val preservedDurable = node2.storage.savedMemory.maybeLatestSnapshot
			assert(preservedDurable.isDefined && preservedDurable.get.lastIncludedRecordIndex == priorDurableSnapshotIndex, "Durable prior snapshot must remain intact on save failure.")
			quiesceClusterAndAssertNoResourceLeaks(env)
		}
	}

	test("pipelined InstallSnapshot and AppendRecords accept in order without duplicate snapshots while command applier is suspended") {
		val env = new ConsensusEnvironment(
			clusterSize = 3,
			maxInFlightAppendsPerPeer = 2,
			logCompactionThreshold = 3,
			initialLogRetentionAfterSnapshot = 1,
			remembersLastAppliedCommandIndex = true
		)
		env.startAllNodes()
		val baselineIndex = electLeaderAndCommit(env, leaderIdx = 0, count = 1)
		assertEquals(env.nodeRole(0), "LEADER")

		val node0 = env.node(0)
		val node2 = env.node(2)

		val suspendTargetIndex = baselineIndex + 1L
		var suspendedApplyCaptor: Option[node2.sequencer.Captor[Int]] = None
		var suspendedApplyFinish: Option[() => Int] = None
		val appliedIndicesOnFollower = mutable.ArrayBuffer.empty[RecordIndex]

		node2.machine.setApplyClientCommandInterceptor { (index, _, applyDefault) =>
			if index == suspendTargetIndex && suspendedApplyCaptor.isEmpty then {
				val captor = node2.sequencer.Captor[Int]()
				suspendedApplyCaptor = Some(captor)
				suspendedApplyFinish = Some(() => {
					appliedIndicesOnFollower.addOne(index)
					applyDefault()
				})
				captor
			} else {
				appliedIndicesOnFollower.addOne(index)
				node2.sequencer.Keeper(applyDefault())
			}
		}

		// Replicate three commands so Lazy Raft's piggybacked leaderCommit reaches suspendTargetIndex + 1 on p-2, suspending p-2 at suspendTargetIndex.
		val hA = env.submitClientCommand(0, 1)
		val hB = env.submitClientCommand(0, 1)
		val hC = env.submitClientCommand(0, 1)
		stepUntil(env) {
			env.clientCommandStatus(hA.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
				env.clientCommandStatus(hB.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
				env.clientCommandStatus(hC.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
				suspendedApplyCaptor.isDefined
		}

		// Commit six more commands between p-0 and p-1 only, triggering log compaction on p-0 past p-2's log.
		for _ <- 1 to 6 do {
			val h = env.submitClientCommand(0, 1)
			stepBetween(env, 0, 1) {
				env.clientCommandStatus(h.commandId).isInstanceOf[ClientCommandStatus.Processed]
			}
		}
		stepBetween(env, 0, 1) {
			node0.storage.savedMemory.logBufferOffset > node2.storage.savedMemory.firstEmptyRecordIndex
		}

		// Track outbound InstallSnapshot RPCs from p-0 to p-2.
		var installSnapshotCount = 0
		env.network.rpcLifecycleListener = Some(new RpcLifecycleListener {
			override def onRpcEnqueued(packet: RequestPacket, currentTravelingCount: Int): Unit = {
				packet.rpc match {
					case _: ConsensusRpc.InstallSnapshot if packet.source == NodeId("p-0") && packet.destination == NodeId("p-2") =>
						installSnapshotCount += 1
					case _ => ()
				}
			}

			override def onRpcDelivering(req: RequestPacket, travelingCount: Int): Unit = ()

			override def onRpcCompleted(req: RequestPacket, outcome: Try[Any], travelingCount: Int): Unit = ()

			override def onResponseDelivered(resp: ResponsePacket, travelingCount: Int): Unit = ()
		})

		// Drop stale undelivered packets to p-2 so p-0 schedules a retry and emits InstallSnapshot on wakeup.
		while env.network.dropNext(0, 2) do ()
		env.runNodeUntilIdle(0)
		env.clock.advanceTimeMillis(2000)
		env.runNodeUntilIdle(0)
		assertEquals(installSnapshotCount, 1)

		val packetsToFollower = env.network.pendingPacketsBetween(0, 2)
		assert(packetsToFollower.nonEmpty, s"Expected InstallSnapshot in transit to p-2, found empty channel.")
		assert(packetsToFollower.exists {
			case rp: RequestPacket => rp.rpc.isInstanceOf[ConsensusRpc.InstallSnapshot]
			case _ => false
		}, s"Expected InstallSnapshot in channel (0, 2), got: $packetsToFollower")

		// Submit an additional command on p-0 so AppendRecords pipelines right behind InstallSnapshot while maxInFlightAppendsPerPeer = 2.
		val pipelinedHandle = env.submitClientCommand(0, 1)
		stepBetween(env, 0, 1) {
			env.clientCommandStatus(pipelinedHandle.commandId).isInstanceOf[ClientCommandStatus.Processed]
		}
		val inFlightToFollower = env.network.pendingPacketsBetween(0, 2)
		assert(inFlightToFollower.size >= 2, s"Expected pipelined InstallSnapshot + AppendRecords in channel (0, 2), got ${inFlightToFollower.size}")

		// Deliver both pipelined requests to p-2 while suspendedApplyCaptor is still pending.
		env.network.deliverAllBetween(0, 2)
		env.runNodeUntilIdle(2)

		val repliesFromFollower = env.network.pendingPacketsBetween(2, 0).collect {
			case rp: ResponsePacket => rp.response
		}
		assert(repliesFromFollower.size >= 2, s"Expected immediate replies for both InstallSnapshot and pipelined AppendRecords, got: $repliesFromFollower")
		assert(repliesFromFollower.forall {
			case Success(v) => v.asMatchable.isInstanceOf[AppendResult_Accepted]
			case _ => false
		}, s"Expected all pipelined replies from p-2 to be AppendResult_Accepted, got: $repliesFromFollower")

		// Deliver replies to p-0 and verify zero duplicate InstallSnapshot RPCs were triggered.
		val snapshotCountBeforeReplies = installSnapshotCount
		env.network.deliverAllBetween(2, 0)
		env.runNodeUntilIdle(0)
		assertEquals(installSnapshotCount, snapshotCountBeforeReplies)

		// Resume the suspended applyClientCommand on p-2 and let the cluster settle.
		node2.stepDoer.executeSequentially(() => {
			val res = suspendedApplyFinish.get()
			suspendedApplyCaptor.get.captureSync(res)
		})
		stepUntil(env) {
			env.network.pendingPackets.isEmpty &&
				node2.machine.highestAppliedCommandIndex == node0.machine.highestAppliedCommandIndex
		}

		// Index suspendTargetIndex + 1 (obsolete committed command) must have been skipped rather than applied via applyClientCommand.
		assert(!appliedIndicesOnFollower.contains(suspendTargetIndex + 1L), s"Expected obsolete index ${suspendTargetIndex + 1L} to be skipped after snapshot replacement, applied=$appliedIndicesOnFollower")
		assertEquals(node2.machine.highestAppliedCommandSerial, node0.machine.highestAppliedCommandSerial)
		assertEquals(node2.machine.highestAppliedCommandIndex, node0.machine.highestAppliedCommandIndex)
		env.oracle.checkLogMatching()
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("Hazard A-1 safe when applyClientCommand completes during pending Workspace.resetLog persistence") {
		setupSuspendedApplierWithPendingInstallPersistence(failPersistence = false)
	}

	test("Hazard A-1 safe and preserves prior durable snapshot when Workspace.resetLog persistence fails") {
		setupSuspendedApplierWithPendingInstallPersistence(failPersistence = true)
	}

	test("log compaction racing with InstallSnapshot serializes takeSnapshot and installSnapshot without quiescing follower") {
		val env = new ConsensusEnvironment(
			clusterSize = 3,
			maxInFlightAppendsPerPeer = 2,
			logCompactionThreshold = 3,
			initialLogRetentionAfterSnapshot = 1,
			remembersLastAppliedCommandIndex = true
		)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)

		var takeSnapshotPending = false
		var suspendedTakeSnapshotCaptor: Option[node2.sequencer.Captor[SnapshotByteSource]] = None
		var suspendedProduceDefault: Option[() => SnapshotByteSource] = None
		var compactionSource: Option[node2.TrackedSnapshotByteSource] = None
		var overlappingTakeAndInstall = false

		node2.machine.setTakeSnapshotInterceptor { produceDefault =>
			if suspendedTakeSnapshotCaptor.isEmpty then {
				takeSnapshotPending = true
				val captor = node2.sequencer.Captor[SnapshotByteSource]()
				suspendedTakeSnapshotCaptor = Some(captor)
				suspendedProduceDefault = Some(produceDefault)
				captor
			} else node2.sequencer.Keeper(produceDefault())
		}
		node2.machine.setInstallSnapshotInterceptor { (_, installDefault) =>
			if takeSnapshotPending then overlappingTakeAndInstall = true
			installDefault()
			node2.sequencer.Capture_ready(Doer.successUnit)
		}

		// Commit enough commands across all nodes to trigger startLogCompaction on p-2.
		for _ <- 1 to 5 do {
			val h = env.submitClientCommand(0, 1)
			stepUntil(env) {
				env.clientCommandStatus(h.commandId).isInstanceOf[ClientCommandStatus.Processed] &&
					env.network.pendingPackets.isEmpty
			}
		}
		assert(suspendedTakeSnapshotCaptor.isDefined, "Expected p-2 to initiate log compaction and suspend in takeSnapshot.")

		// Advance p-0 and p-1 past p-2's log so p-0 sends InstallSnapshot to p-2 while takeSnapshot is still pending.
		for _ <- 1 to 6 do {
			val h = env.submitClientCommand(0, 1)
			stepBetween(env, 0, 1) {
				env.clientCommandStatus(h.commandId).isInstanceOf[ClientCommandStatus.Processed]
			}
		}
		stepBetween(env, 0, 1) {
			node0.storage.savedMemory.logBufferOffset > node2.storage.savedMemory.firstEmptyRecordIndex
		}

		while !env.network.pendingPacketsBetween(0, 2).exists {
			case rp: RequestPacket => rp.rpc.isInstanceOf[ConsensusRpc.InstallSnapshot]
			case _ => false
		} do {
			env.network.deliverAllBetween(0, 2)
			env.runNodeUntilIdle(2)
			env.network.deliverAllBetween(2, 0)
			env.runNodeUntilIdle(0)
		}

		env.network.deliverAllBetween(0, 2)
		env.runNodeUntilIdle(2)
		assert(!overlappingTakeAndInstall, "installSnapshot must wait for in-flight takeSnapshot to complete.")
		assertEquals(env.nodeRole(2), "FOLLOWER")

		// Now complete takeSnapshot on p-2.
		node2.stepDoer.executeSequentially(() => {
			takeSnapshotPending = false
			val produced = suspendedProduceDefault.get().asInstanceOf[node2.TrackedSnapshotByteSource]
			compactionSource = Some(produced)
			suspendedTakeSnapshotCaptor.get.captureSync(produced)
		})
		stepUntil(env) {
			env.network.pendingPackets.isEmpty &&
				node2.machine.highestAppliedCommandIndex == node0.machine.highestAppliedCommandIndex
		}

		assert(!overlappingTakeAndInstall, "takeSnapshot and installSnapshot must never run concurrently.")
		assertEquals(compactionSource.get.closeCount, 1, "Discarded stale compaction SnapshotByteSource must be closed.")
		assertEquals(env.nodeRole(2), "FOLLOWER")
		assertEquals(node2.machine.highestAppliedCommandIndex, node0.machine.highestAppliedCommandIndex)
		env.oracle.checkLogMatching()
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("superseding snapshots during async installSnapshot accept immediately, keep borrowed snapshot open, and skip intermediate snapshot") {
		val env = new ConsensusEnvironment(clusterSize = 3, remembersLastAppliedCommandIndex = true)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)
		val electorateAtStart = node0.storage.savedMemory.getRecordAt(1L).asInstanceOf[ElectorateChange[NodeId]]
		val leaderTerm = node0.storage.savedMemory.currentTerm

		val initialSnapshot = SnapshotData(
			10L,
			leaderTerm,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 10, highestIndex = 10L))
		)
		val intermediateSnapshot = SnapshotData(
			20L,
			leaderTerm,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 20, highestIndex = 20L))
		)
		val latestSnapshot = SnapshotData(
			30L,
			leaderTerm,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 30, highestIndex = 30L))
		)

		val clonedInboundSources = mutable.ArrayBuffer.empty[node2.TrackedSnapshotByteSource]
		node2.clusterBridge.setOnInboundSnapshotCloned(tracked => clonedInboundSources.addOne(tracked))

		val installedSources = mutable.ArrayBuffer.empty[node2.TrackedSnapshotByteSource]
		var suspendedInitialInstall: Option[(node2.sequencer.Captor[Unit], () => Unit)] = None

		node2.machine.setInstallSnapshotInterceptor { (data, installDefault) =>
			val tracked = data.asInstanceOf[node2.TrackedSnapshotByteSource]
			installedSources.addOne(tracked)
			if suspendedInitialInstall.isEmpty then {
				val captor = node2.sequencer.Captor[Unit]()
				suspendedInitialInstall = Some((captor, installDefault))
				captor
			} else {
				installDefault()
				node2.sequencer.Capture_ready(Doer.successUnit)
			}
		}

		// Deliver initial snapshot to p-2; installSnapshot suspends before calling installDefault().
		var initialOutcome: Option[Try[AppendResult]] = None
		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort
				.onInstallSnapshot(NodeId("p-0"), leaderTerm, initialSnapshot, IArray.empty, 10L, leaderTerm)
				.triggerSyncCallbacks(res => initialOutcome = Some(Success(res)), err => fail(s"Unexpected initial failure: $err"))
		})
		env.runNodeUntilIdle(2)
		assert(suspendedInitialInstall.isDefined)
		assertEquals(clonedInboundSources.size, 1)
		val initialTracked = clonedInboundSources(0)
		assert(initialOutcome.exists(_.isSuccess), s"Initial InstallSnapshot must complete persistence immediately, got: $initialOutcome")
		assertEquals(initialTracked.closeCount, 0, "Borrowed initial snapshot must stay open while installSnapshot is running.")

		// Deliver intermediate and latest snapshots while initial is still installing.
		var intermediateOutcome: Option[Try[AppendResult]] = None
		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort
				.onInstallSnapshot(NodeId("p-0"), leaderTerm, intermediateSnapshot, IArray.empty, 20L, leaderTerm)
				.triggerSyncCallbacks(res => intermediateOutcome = Some(Success(res)), err => fail(s"Unexpected intermediate failure: $err"))
		})
		env.runNodeUntilIdle(2)
		assertEquals(clonedInboundSources.size, 2)
		val intermediateTracked = clonedInboundSources(1)
		assert(intermediateOutcome.exists {
			case Success(_: AppendResult_Accepted) => true
			case _ => false
		}, s"Intermediate InstallSnapshot must accept immediately without waiting on applier, got: $intermediateOutcome")
		assertEquals(initialTracked.closeCount, 0, "Borrowed initial snapshot must still stay open after intermediate replaces it.")
		assertEquals(intermediateTracked.closeCount, 0)

		var latestOutcome: Option[Try[AppendResult]] = None
		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort
				.onInstallSnapshot(NodeId("p-0"), leaderTerm, latestSnapshot, IArray.empty, 30L, leaderTerm)
				.triggerSyncCallbacks(res => latestOutcome = Some(Success(res)), err => fail(s"Unexpected latest failure: $err"))
		})
		env.runNodeUntilIdle(2)
		assertEquals(clonedInboundSources.size, 3)
		val latestTracked = clonedInboundSources(2)
		assert(latestOutcome.exists {
			case Success(_: AppendResult_Accepted) => true
			case _ => false
		}, s"Latest InstallSnapshot must accept immediately without waiting on applier, got: $latestOutcome")
		assertEquals(intermediateTracked.closeCount, 1, "Intermediate snapshot must be closed immediately once superseded by latest persistence.")
		assertEquals(initialTracked.closeCount, 0, "Initial snapshot must remain open until its active borrow ends.")
		assertEquals(installedSources.toList, List(initialTracked))

		// Complete initial snapshot installation and verify latest installs directly without installing intermediate.
		node2.stepDoer.executeSequentially(() => {
			val (captor, installDefault) = suspendedInitialInstall.get
			installDefault()
			captor.captureSync(())
		})
		env.runNodeUntilIdle(2)

		assertEquals(initialTracked.closeCount, 1, "Initial snapshot must be closed once its borrow completes.")
		assertEquals(latestTracked.closeCount, 0, "Current durable latest snapshot must remain open.")
		assertEquals(installedSources.toList, List(initialTracked, latestTracked))
		assertEquals(node2.machine.highestAppliedCommandIndex, 30L)
		assertEquals(node2.machine.highestAppliedCommandSerial, 30)
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("re-inclusion from Retiring to Starting while installSnapshot is in flight waits for applier completion before leaving Starting") {
		val env = new ConsensusEnvironment(
			clusterSize = 3,
			logCompactionThreshold = 3,
			initialLogRetentionAfterSnapshot = 1,
			remembersLastAppliedCommandIndex = false
		)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)

		// Commit commands on p-0 and p-1 until p-0 compacts and produces a real snapshot aligned with p-0's log.
		for _ <- 1 to 6 do {
			val h = env.submitClientCommand(0, 1)
			stepBetween(env, 0, 1) {
				env.clientCommandStatus(h.commandId).isInstanceOf[ClientCommandStatus.Processed]
			}
		}
		stepBetween(env, 0, 1) {
			node0.storage.savedMemory.maybeLatestSnapshot.isDefined
		}
		val leaderSnapshot = node0.storage.savedMemory.maybeLatestSnapshot.get
		val tailRecords = node0.storage.savedMemory.getRecordsBetween(leaderSnapshot.lastIncludedRecordIndex + 1L, node0.storage.savedMemory.firstEmptyRecordIndex)
		val leaderTerm = node0.storage.savedMemory.currentTerm

		var suspendedInstall: Option[(node2.sequencer.Captor[Unit], () => Unit)] = None

		node2.machine.setInstallSnapshotInterceptor { (_, installDefault) =>
			if suspendedInstall.isEmpty then {
				val captor = node2.sequencer.Captor[Unit]()
				suspendedInstall = Some((captor, installDefault))
				captor
			} else {
				installDefault()
				node2.sequencer.Capture_ready(Doer.successUnit)
			}
		}

		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort.onInstallSnapshot(
				NodeId("p-0"),
				leaderTerm,
				leaderSnapshot,
				tailRecords,
				leaderSnapshot.lastIncludedRecordIndex + tailRecords.length,
				leaderTerm
			)
		})
		env.runNodeUntilIdle(2)
		assert(suspendedInstall.isDefined)

		// Drop stale undelivered packets to/from p-2 so replication aligns cleanly from the installed snapshot.
		while env.network.dropNext(0, 2) do ()
		while env.network.dropNext(2, 0) do ()

		/** Delivers every pending network packet except `PermitQuiescence` requests targeting `p-2` so `p-2` remains in [[RETIRING]] until re-included. */
		def deliverAllExceptPermitQuiescenceToFollower(): Unit = {
			val packets = env.network.pendingPackets
			for pkt <- packets do {
				pkt match {
					case req: RequestPacket if req.destination == NodeId("p-2") && req.rpc.isInstanceOf[ConsensusRpc.PermitQuiescence] => ()
					case other => env.network.deliverPacket(other.id)
				}
			}
			env.runAllNodesUntilIdle()
		}

		// Exclude p-2 via electorate change to {p-0, p-1}, holding back PermitQuiescence so p-2 stays in Retiring.
		val excludeHandle = env.submitElectorateChange(0, Set(0, 1))
		var round = 0
		while !(env.nodeRole(2) == "RETIRING" && env.electorateChangeStatus(excludeHandle.requestId).isInstanceOf[ElectorateChangeStatus.Completed]) && round < 200 do {
			round += 1
			deliverAllExceptPermitQuiescenceToFollower()
		}
		assertEquals(env.nodeRole(2), "RETIRING")

		// Re-include p-2 via {p-0, p-1, p-2} while pre-retirement installSnapshot is STILL pending.
		val reIncludeHandle = env.submitElectorateChange(0, Set(0, 1, 2))
		round = 0
		while env.nodeRole(2) != "STARTING" && round < 200 do {
			round += 1
			deliverAllExceptPermitQuiescenceToFollower()
		}
		assertEquals(env.nodeRole(2), "STARTING")

		// Step p-2 while pre-retirement installSnapshot is still suspended; Starting must stay blocked behind applier barrier.
		env.runNodeUntilIdle(2)
		assertEquals(env.nodeRole(2), "STARTING")

		// Complete pre-retirement installSnapshot and let cluster finish re-inclusion.
		node2.stepDoer.executeSequentially(() => {
			val (captor, installDefault) = suspendedInstall.get
			installDefault()
			captor.captureSync(())
		})
		stepUntil(env) {
			env.nodeRole(2) == "FOLLOWER" &&
				env.electorateChangeStatus(reIncludeHandle.requestId).isInstanceOf[ElectorateChangeStatus.Completed]
		}
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("Scenario 6a: follower promoted to leader mid-installSnapshot completes snapshot before applying new leader command") {
		val env = new ConsensusEnvironment(clusterSize = 3, remembersLastAppliedCommandIndex = true)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)
		val electorateAtStart = node0.storage.savedMemory.getRecordAt(1L).asInstanceOf[ElectorateChange[NodeId]]
		val term1 = node0.storage.savedMemory.currentTerm

		val snapshot = SnapshotData(
			10L,
			term1,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 10, highestIndex = 10L))
		)

		val events = mutable.ArrayBuffer.empty[String]
		var suspendedInstall: Option[(node2.sequencer.Captor[Unit], () => Unit)] = None

		node2.machine.setInstallSnapshotInterceptor { (_, installDefault) =>
			events.addOne("installSnapshot-start")
			val captor = node2.sequencer.Captor[Unit]()
			suspendedInstall = Some((captor, installDefault))
			captor
		}
		node2.machine.setApplyClientCommandInterceptor { (index, _, applyDefault) =>
			events.addOne(s"applyClientCommand-$index")
			node2.sequencer.Keeper(applyDefault())
		}

		// Install snapshot on p-2 while installSnapshot suspends.
		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort.onInstallSnapshot(NodeId("p-0"), term1, snapshot, IArray.empty, 10L, term1)
		})
		env.runNodeUntilIdle(2)
		assert(suspendedInstall.isDefined)

		// Crash p-0 and trigger an election via a redirected client command so p-2 wins election in term 2 while installSnapshot is still pending.
		env.crashNode(0)
		while env.network.dropNext(0, 2) do ()
		while env.network.dropNext(2, 0) do ()
		val postSnapHandle = env.submitClientCommand(2, 1, attemptFlag = REDIRECTED)
		stepUntil(env) {
			env.nodeRole(2) == "LEADER" &&
				node2.storage.savedMemory.firstEmptyRecordIndex > 11L &&
				env.node(1).storage.savedMemory.firstEmptyRecordIndex > 11L
		}
		assertEquals(env.nodeRole(2), "LEADER")
		assert(!events.exists(_.startsWith("applyClientCommand-")), s"Leader must not apply new command before pending installSnapshot completes, events=$events")
		assertEquals(env.clientCommandStatus(postSnapHandle.commandId), ClientCommandStatus.InFlight)

		// Complete installSnapshot and verify the new leader command applies strictly afterward and resolves Processed.
		node2.stepDoer.executeSequentially(() => {
			val (captor, installDefault) = suspendedInstall.get
			installDefault()
			events.addOne("installSnapshot-end")
			captor.captureSync(())
		})
		stepUntil(env) {
			env.clientCommandStatus(postSnapHandle.commandId).isInstanceOf[ClientCommandStatus.Processed]
		}
		val installEndIdx = events.indexOf("installSnapshot-end")
		val applyIdx = events.indexWhere(_.startsWith("applyClientCommand-"))
		assert(installEndIdx >= 0 && applyIdx > installEndIdx, s"Expected applyClientCommand strictly after installSnapshot-end, events=$events")
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("Scenario 6b: quiesce mid-installSnapshot keeps borrowed snapshot open until install finishes and closes cleanly") {
		val env = new ConsensusEnvironment(clusterSize = 3, remembersLastAppliedCommandIndex = true)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)
		val electorateAtStart = node0.storage.savedMemory.getRecordAt(1L).asInstanceOf[ElectorateChange[NodeId]]
		val term1 = node0.storage.savedMemory.currentTerm

		val snapshot = SnapshotData(
			10L,
			term1,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 10, highestIndex = 10L))
		)

		var trackedInbound: Option[node2.TrackedSnapshotByteSource] = None
		node2.clusterBridge.setOnInboundSnapshotCloned(tracked => trackedInbound = Some(tracked))

		var suspendedInstall: Option[(node2.sequencer.Captor[Unit], () => Unit)] = None
		node2.machine.setInstallSnapshotInterceptor { (_, installDefault) =>
			if suspendedInstall.isEmpty then {
				val captor = node2.sequencer.Captor[Unit]()
				suspendedInstall = Some((captor, installDefault))
				captor
			} else {
				installDefault()
				node2.sequencer.Capture_ready(Doer.successUnit)
			}
		}

		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort.onInstallSnapshot(NodeId("p-0"), term1, snapshot, IArray.empty, 10L, term1)
		})
		env.runNodeUntilIdle(2)
		assert(suspendedInstall.isDefined)
		assert(trackedInbound.isDefined)
		assertEquals(trackedInbound.get.closeCount, 0)

		// Quiesce p-2 while installSnapshot is still borrowing trackedInbound.
		var quiesced = false
		node2.stepDoer.executeSequentially(() => {
			node2.participant.quiesce().triggerSyncCallbacks(_ => quiesced = true, err => fail(s"Unexpected quiesce failure: $err"))
		})
		env.runNodeUntilIdle(2)
		assert(!quiesced, "quiesce() must await deferred Workspace.release until installSnapshot settles.")
		assertEquals(trackedInbound.get.closeCount, 0, "Borrowed snapshot must stay open while installSnapshot is running.")

		// Finish installSnapshot -> releaseWorkspaceCallback runs Workspace.release and closes trackedInbound cleanly.
		node2.stepDoer.executeSequentially(() => {
			val (captor, installDefault) = suspendedInstall.get
			installDefault()
			captor.captureSync(())
		})
		env.runNodeUntilIdle(2)
		assert(quiesced)
		assertEquals(trackedInbound.get.closeCount, 1)
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("Scenario 6d: installSnapshot failure quiesces node, closes borrowed snapshot, and rejects subsequent RPCs") {
		val env = new ConsensusEnvironment(clusterSize = 3, remembersLastAppliedCommandIndex = true)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)
		val electorateAtStart = node0.storage.savedMemory.getRecordAt(1L).asInstanceOf[ElectorateChange[NodeId]]
		val term1 = node0.storage.savedMemory.currentTerm

		val snapshot = SnapshotData(
			10L,
			term1,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 1, highestIndex = 10L))
		)

		var trackedInbound: Option[node2.TrackedSnapshotByteSource] = None
		node2.clusterBridge.setOnInboundSnapshotCloned(tracked => trackedInbound = Some(tracked))
		node2.machine.setInstallSnapshotInterceptor { (_, _) =>
			node2.sequencer.Failed(new RuntimeException("simulated installSnapshot error"))
		}

		// Capture inbound port before onQuiesced clears participant reference on EnvironmentNode.
		val inboundPort = node2.clusterBridge.boundParticipantInboundPort
		node2.stepDoer.executeSequentially(() => {
			inboundPort.onInstallSnapshot(NodeId("p-0"), term1, snapshot, IArray.empty, 10L, term1)
		})
		env.runNodeUntilIdle(2)

		assertEquals(env.nodeRole(2), "DOWN")
		assert(trackedInbound.isDefined)
		assertEquals(trackedInbound.get.closeCount, 1, "Borrowed snapshot must be closed when installSnapshot fails.")

		var followUpResult: Option[AppendResult] = None
		node2.stepDoer.executeSequentially(() => {
			inboundPort.onAppendRecords(NodeId("p-0"), term1, 10L, term1, IArray.empty, 10L, term1).triggerSyncCallbacks(
				res => followUpResult = Some(res),
				err => fail(s"Expected immediate QUIESCED rejection, got error: $err")
			)
		})
		env.runNodeUntilIdle(2)

		followUpResult match {
			case Some(rejected: AppendResult_Rejected) => assertEquals(rejected.roleOrdinal, QUIESCED)
			case other => fail(s"Expected AppendResult_Rejected(_, _, QUIESCED), got: $other")
		}
		quiesceClusterAndAssertNoResourceLeaks(env)
	}

	test("Scenario 6e (Choice 3A): quiesce while withLogReplaced Storage.save is pending closes adopted snapshot once and returns QUIESCED rejection") {
		val env = new ConsensusEnvironment(clusterSize = 3, remembersLastAppliedCommandIndex = true)
		env.startAllNodes()
		electLeaderAndCommit(env, leaderIdx = 0, count = 1)

		val node0 = env.node(0)
		val node2 = env.node(2)
		val electorateAtStart = node0.storage.savedMemory.getRecordAt(1L).asInstanceOf[ElectorateChange[NodeId]]
		val term1 = node0.storage.savedMemory.currentTerm

		val snapshot = SnapshotData(
			10L,
			term1,
			electorateAtStart,
			1L,
			BufferByteSource(encodeStateMachineSnapshotBytes(highestSerial = 10, highestIndex = 10L))
		)

		var trackedInbound: Option[node2.TrackedSnapshotByteSource] = None
		node2.clusterBridge.setOnInboundSnapshotCloned(tracked => trackedInbound = Some(tracked))
		env.updateDynamicSettings(autoSucceedUntilRecordIndex = Some(0L), targetNode = Some(2))

		var installReply: Option[Try[AppendResult]] = None
		node2.stepDoer.executeSequentially(() => {
			node2.clusterBridge.boundParticipantInboundPort
				.onInstallSnapshot(NodeId("p-0"), term1, snapshot, IArray(CommandRecord(term1, TestClientCommand(99, "c99"))), 10L, term1)
				.triggerSyncCallbacks(res => installReply = Some(Success(res)), err => installReply = Some(scala.util.Failure(err)))
		})
		env.runNodeUntilIdle(2)
		assert(env.storage.hasPendingOperationsFor(2))
		assert(installReply.isEmpty)
		assert(trackedInbound.isDefined)

		// Quiesce p-2 while Storage.save is still pending, then complete Storage.save.
		node2.stepDoer.executeSequentially(() => node2.participant.quiesce())
		env.runNodeUntilIdle(2)
		assertEquals(trackedInbound.get.closeCount, 0)

		assert(env.storage.completeNextStorageSave(2))
		env.runNodeUntilIdle(2)

		installReply match {
			case Some(Success(rejected: AppendResult_Rejected)) =>
				assertEquals(rejected.roleOrdinal, QUIESCED)
			case other =>
				fail(s"Expected AppendResult_Rejected(_, _, QUIESCED) after mid-save quiesce, got: $other")
		}
		assertEquals(trackedInbound.get.closeCount, 1, "Adopted snapshot must be closed exactly once by deferred Workspace.release without double-close on Quiesced re-dispatch.")
		quiesceClusterAndAssertNoResourceLeaks(env)
	}
}
