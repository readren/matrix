package readren.consensus

import munit.FunSuite
import readren.consensus.ConsensusParticipantSdm.*
import readren.consensus.env.*
import readren.consensus.protocol.*

class ConsensusEnvironmentTest extends FunSuite {

	test("cluster startup and initial leader discovery, election, and command replication") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		// Nodes are initially in isolated or starting state
		assertEquals(env.network.pendingPackets.size, 0)

		// Client c-1 sends command to node p-0
		val handle = env.submitClientCommand(targetNode = 0, client = 1)
		assertEquals(env.clientCommandStatus(handle.commandId), ClientCommandStatus.InFlight)

		// Step p-0 to process the incoming client command: p-0 initiates leader discovery (HowAreYou to p-1, p-2)
		env.stepNode(0)
		val discoveryPackets = env.network.pendingPackets
		assertEquals(discoveryPackets.size, 2)
		assert(discoveryPackets.forall(_.source == NodeId("p-0")))

		// Deliver discovery requests to peers
		env.network.deliverNext(0, 1)
		env.network.deliverNext(0, 2)

		// Peers process HowAreYou RPCs and queue responses
		env.stepNode(1)
		env.stepNode(2)

		val responsesToDiscovery = env.network.pendingPackets
		assertEquals(responsesToDiscovery.size, 2)

		// Deliver responses back to p-0
		env.network.deliverAllTo(0)

		// p-0 processes responses and initiates election (RequestBallot)
		env.stepNode(0)
		env.stepNode(0)

		val voteRequests = env.network.pendingPackets
		assertEquals(voteRequests.size, 2)

		// Deliver vote requests to peers
		env.network.deliverNext(0, 1)
		env.network.deliverNext(0, 2)

		// Peers cast votes for p-0
		env.stepNode(1)
		env.stepNode(2)

		// Deliver votes back to p-0
		env.network.deliverAllTo(0)

		// p-0 processes votes, becomes leader, and appends the pending command
		env.runNodeUntilIdle(0)
		assertEquals(env.nodeRole(0), "LEADER")

		// Leader p-0 sends AppendRecords to p-1 and p-2 (initial config wave + client command wave)
		val appendPackets = env.network.pendingPackets
		assertEquals(appendPackets.size, 4)

		// Deliver AppendRecords to followers
		env.network.deliverAllTo(1)
		env.network.deliverAllTo(2)

		// Followers process AppendRecords and save to storage
		env.runNodeUntilIdle(1)
		env.runNodeUntilIdle(2)

		// Followers respond with append success
		val appendReplies = env.network.pendingPackets
		assertEquals(appendReplies.size, 4)

		// Deliver replies back to leader p-0
		env.network.deliverAllTo(0)

		// Leader processes quorum replication, commits, applies to state machine, and finishes client command
		env.runNodeUntilIdle(0)

		val ClientCommandStatus.Processed(_, res) = env.clientCommandStatus(handle.commandId): @unchecked
		assertEquals(res, 1)
	}

	test("dropped response packet allows quorum progress") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		// Submit initial command to elect p-0 as leader
		val h1 = env.submitClientCommand(0, 1)
		env.runAllNodesUntilIdle()

		// Deliver discovery and election
		while env.network.pendingPackets.nonEmpty do {
			env.network.deliverAll()
			env.runAllNodesUntilIdle()
		}

		assertEquals(env.nodeRole(0), "LEADER")
		val ClientCommandStatus.Processed(_, res1) = env.clientCommandStatus(h1.commandId): @unchecked
		assertEquals(res1, 1)

		// Submit second command to leader p-0
		val h2 = env.submitClientCommand(0, 1)
		env.runNodeUntilIdle(0)

		// p-0 sent AppendRecords to p-1 and p-2
		assertEquals(env.network.pendingPackets.size, 2)
		env.network.deliverNext(0, 1)
		env.network.deliverNext(0, 2)

		env.stepNode(1)
		env.stepNode(2)

		// Responses p-1 -> p-0 and p-2 -> p-0 are in flight
		assertEquals(env.network.pendingPackets.size, 2)

		// DROP the response from p-1 to p-0
		val dropped = env.network.dropNext(1, 0)
		assert(dropped)
		assertEquals(env.network.pendingPackets.size, 1)

		// Deliver the response from p-2 to p-0
		env.network.deliverNext(2, 0)

		// Leader p-0 processes p-2's ack: p-0 + p-2 form majority of 3
		env.runNodeUntilIdle(0)

		// Command commits despite p-1 response packet drop
		val ClientCommandStatus.Processed(_, res2) = env.clientCommandStatus(h2.commandId): @unchecked
		assertEquals(res2, 2)
	}

	test("threshold gated persistence pauses and resumes on demand") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		// Configure p-0 to gate persistence at record index 1
		env.updateDynamicSettings(autoSucceedUntilRecordIndex = Some(1), targetNode = Some(0))

		// Submit command to p-0
		val h1 = env.submitClientCommand(0, 1)

		// Run through discovery & election
		while env.storage.pendingPersistenceOperations.isEmpty && (env.network.pendingPackets.nonEmpty || env.nodeRole(0) != "LEADER") do {
			env.runAllNodesUntilIdle()
			env.network.deliverAll()
		}

		// When p-0 becomes leader and attempts to save record at index 1 to storage, it exceeds threshold
		env.runNodeUntilIdle(0)

		val pendingOps = env.storage.pendingPersistenceOperations
		assertEquals(pendingOps.size, 1)
		assertEquals(pendingOps.head.nodeId, NodeId("p-0"))

		// Complete the pending persistence explicitly
		val completed = env.storage.completeNextStorageSave(0)
		assert(completed)
		assertEquals(env.storage.pendingPersistenceOperations.size, 0)

		// Restore auto-persistence threshold so subsequent saves proceed
		env.updateDynamicSettings(autoSucceedUntilRecordIndex = Some(Long.MaxValue), targetNode = Some(0))

		// Now replication proceeds
		env.runAllNodesUntilIdle()
		while env.network.pendingPackets.nonEmpty do {
			env.network.deliverAll()
			env.runAllNodesUntilIdle()
		}

		assertEquals(env.nodeRole(0), "LEADER")
		val ClientCommandStatus.Processed(_, resFinal) = env.clientCommandStatus(h1.commandId): @unchecked
		assertEquals(resFinal, 1)
	}

	test("virtual clock and wake-up progression") {
		val env = new ConsensusEnvironment(clusterSize = 3, ticksPerMilli = 10)
		assertEquals(env.clock.currentVirtualTime, 0)

		var wakeUpFired = false
		val token = env.clock.registerWakeUp(env.node(0), WakeUpReason.UnreachableFollowersRetry, 0, () => {
			wakeUpFired = true
		})

		// Wakeup scheduled at 10ms * (0 + 1) * 10 = 100 ticks
		assertEquals(env.clock.pendingWakeUps.size, 1)
		assertEquals(env.clock.pendingWakeUps.head.scheduledTime, 100)

		// Advance 50 ticks: not yet expired
		val expired1 = env.clock.advanceTime(50)
		assertEquals(expired1.size, 0)
		assertEquals(env.clock.currentVirtualTime, 50)
		assert(!wakeUpFired)

		// Advance another 50 ticks: expires at 100
		val expired2 = env.clock.advanceTime(50)
		assertEquals(expired2.size, 1)
		assertEquals(env.clock.currentVirtualTime, 100)

		// Callback was enqueued to p-0's StepDoer
		env.stepNode(0)
		assert(wakeUpFired)
	}

	test("fenced voter rejects stale leader append preventing split-brain commit across terms") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		// 1. Initial startup: elect p-0 as leader of term 1 and commit command h1
		val h1 = env.submitClientCommand(targetNode = 0, client = 1)
		env.runAllNodesUntilIdle()
		while env.network.pendingPackets.nonEmpty do {
			env.network.deliverAll()
			env.runAllNodesUntilIdle()
		}

		assertEquals(env.nodeRole(0), "LEADER")
		val ClientCommandStatus.Processed(_, res1) = env.clientCommandStatus(h1.commandId): @unchecked
		assertEquals(res1, 1)

		// 2. Client submits command h2 to leader p-0
		val h2 = env.submitClientCommand(targetNode = 0, client = 1)
		env.runNodeUntilIdle(0)

		// p-0 appends command h2 at index 3 in term 1 and queues AppendRecords to p-1 and p-2
		assert(env.network.pendingPacketsBetween(0, 1).nonEmpty)
		assert(env.network.pendingPacketsBetween(0, 2).nonEmpty)

		// Simulate packet loss / partition from p-0 to p-1
		env.network.dropNext(0, 1)

		// 3. Client submits command h3 with FALLBACK to follower p-1, prompting election / role update
		val h3 = env.submitClientCommand(targetNode = 1, client = 2, attemptFlag = FALLBACK)
		env.stepNode(1)

		// Drop discovery queries to p-0 (simulating partition from p-0)
		while env.network.pendingPacketsBetween(1, 0).nonEmpty do env.network.dropNext(1, 0)
		while env.network.pendingPacketsBetween(1, 2).nonEmpty do env.network.deliverNext(1, 2)
		env.stepNode(2)

		while env.network.pendingPacketsBetween(2, 0).nonEmpty do env.network.dropNext(2, 0)
		while env.network.pendingPacketsBetween(2, 1).nonEmpty do env.network.deliverNext(2, 1)
		env.runNodeUntilIdle(1)

		// 4. p-1 launches Phase 2 (RequestBallot)
		while env.network.pendingPacketsBetween(1, 0).nonEmpty do env.network.dropNext(1, 0)
		while env.network.pendingPacketsBetween(1, 2).nonEmpty do env.network.deliverNext(1, 2)
		env.stepNode(2)

		// p-2 sends discovery to p-0: drop it and step p-2 so it completes discovery and casts vote
		while env.network.pendingPacketsBetween(2, 0).nonEmpty do env.network.dropNext(2, 0)
		env.runNodeUntilIdle(2)
		while env.network.pendingPacketsBetween(2, 0).nonEmpty do env.network.dropNext(2, 0)

		// Deliver p-2's vote back to p-1
		while env.network.pendingPacketsBetween(2, 1).nonEmpty do env.network.deliverNext(2, 1)
		env.runNodeUntilIdle(1)

		// p-1 receives p-2's vote and becomes leader of term 2
		assertEquals(env.nodeRole(1), "LEADER")
		assertEquals(env.node(1).storage.savedMemory.currentTerm, 2.asInstanceOf[Term])
		assertEquals(env.node(2).storage.savedMemory.currentTerm, 2.asInstanceOf[Term])
		assertEquals(env.node(2).storage.savedMemory.getVotedFor, readren.common.Maybe(NodeId("p-1")))

		// p-1 has queued AppendRecords for command h3 (term 2) to p-2. Hold it in flight!
		assert(env.network.pendingPacketsBetween(1, 2).exists(_.rpc.isInstanceOf[ConsensusRpc.AppendRecords]))

		// 5. Fatal race averted: deliver p-0's delayed AppendRecords (command h2, term 1) to p-2
		// Because p-2 epoch-fenced term 1 when voting for p-1, p-2 rejects p-0's append at term 1!
		env.network.deliverNext(0, 2)
		env.runNodeUntilIdle(2)

		// Deliver p-2's rejection back to p-0
		env.network.deliverNext(2, 0)
		env.runNodeUntilIdle(0)

		// p-0 receives p-2's rejection: p-0 discovers term 2, steps down, and does NOT commit index 3
		assert(env.clientCommandStatus(h2.commandId) != ClientCommandStatus.Processed)
		assertEquals(env.nodeRole(0), "ISOLATED")

		// 6. Now deliver p-1's AppendRecords (command h3, term 2) to p-2
		env.network.deliverNext(1, 2)
		env.stepNode(2)

		// Deliver p-2's acknowledgment back to p-1
		env.network.deliverNext(2, 1)
		env.runNodeUntilIdle(1)

		// p-1 receives p-2's ack: p-1 + p-2 forms majority in term 2!
		val ClientCommandStatus.Processed(recIdx3, res3) = env.clientCommandStatus(h3.commandId): @unchecked
		assertEquals(res3, 1)
		val p1Record = env.node(1).storage.savedMemory.getRecordAt(recIdx3)
		assertEquals(p1Record.term, 2.asInstanceOf[Term])
	}

	test("voting quorum: early victory elects leader without waiting for remaining peers") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// Reach majority on discovery: deliver to p-1, drop to p-2
		env.network.deliverNext(0, 1)
		env.network.dropNext(0, 2)
		env.stepNode(1)
		env.network.deliverNext(1, 0)
		env.runNodeUntilIdle(0)

		// RequestBallot triggered for peers p-1 and p-2
		val ballotRequests = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(ballotRequests.size, 2)

		// Deliver RequestBallot only to p-1, leaving p-2 in flight
		env.network.deliverNext(0, 1)
		env.stepNode(1)

		// p-1 queries p-2 to determine best candidate; drop it so p-1 resolves with p-0 as winner
		env.network.dropNext(1, 2)
		env.stepNode(1)

		// Now p-1 sends its vote for p-0 back to p-0
		env.network.deliverNext(1, 0)

		// p-0 processes p-1's vote: quorum won immediately (2/3) without waiting for p-2
		env.runNodeUntilIdle(0)
		assertEquals(env.nodeRole(0), "LEADER")

		// p-2's RequestBallot request is still in flight, never needed
		val remainingBallot = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(remainingBallot.size, 1)
		assertEquals(remainingBallot.head.destination, NodeId("p-2"))
	}

	test("voting quorum: early impossible loss demotes candidate to isolated without waiting for remaining peers") {
		val env = new ConsensusEnvironment(clusterSize = 5)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// Reach majority on discovery: deliver to p-1, p-2; drop p-3, p-4
		env.network.deliverNext(0, 1)
		env.network.deliverNext(0, 2)
		env.network.dropNext(0, 3)
		env.network.dropNext(0, 4)
		env.stepNode(1)
		env.stepNode(2)
		env.network.deliverNext(1, 0)
		env.network.deliverNext(2, 0)
		env.runNodeUntilIdle(0)

		// RequestBallot triggered for all 4 peers
		val ballotRequests = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(ballotRequests.size, 4)

		// Drop/fail 3 of them (p-1, p-2, p-3). Remaining possible votes = 1 (self) + 1 (p-4) = 2 <= 5/2
		env.network.dropNext(0, 1)
		env.network.dropNext(0, 2)
		env.network.dropNext(0, 3)
		env.runNodeUntilIdle(0)

		// p-0 immediately demotes to ISOLATED due to mathematical impossibility, without waiting for p-4
		assertEquals(env.nodeRole(0), "ISOLATED")

		// p-4's RequestBallot packet is still pending in channel, never delivered
		val remainingBallot = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(remainingBallot.size, 1)
		assertEquals(remainingBallot.head.destination, NodeId("p-4"))
	}

	test("voting quorum: higher term from peer aborts election immediately") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// Reach majority on discovery
		env.network.deliverNext(0, 1)
		env.network.dropNext(0, 2)
		env.stepNode(1)
		env.network.deliverNext(1, 0)
		env.runNodeUntilIdle(0)

		// RequestBallot triggered
		assertEquals(env.network.pendingPackets.count(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot]), 2)

		// Advance p-1's term via an AppendRecords RPC from a higher term (term 5)
		env.node(1).stepDoer.executeSequentially(() => {
			env.node(1).clusterBridge.boundParticipantInboundPort.onAppendRecords(NodeId("leader-5"), 5.asInstanceOf[Term], 0, 0.asInstanceOf[Term], IArray.empty[Record], 0, 0.asInstanceOf[Term])
		})
		env.stepNode(1)

		// Deliver RequestBallot to p-1 only
		env.network.deliverNext(0, 1)
		env.stepNode(1)
		env.network.deliverNext(1, 0)

		// p-0 receives vote with term 5: aborts and updates term without waiting for p-2
		env.runNodeUntilIdle(0)
		assertEquals(env.node(0).storage.savedMemory.currentTerm, 5.asInstanceOf[Term])
		assert(env.nodeRole(0) != "LEADER")

		// p-2's RequestBallot request is still pending
		val remainingBallot = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(remainingBallot.size, 1)
		assertEquals(remainingBallot.head.destination, NodeId("p-2"))
	}

	test("voting quorum: early termination unsubscribes remaining queries and ignores late arrivals") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// Reach majority on discovery
		env.network.deliverNext(0, 1)
		env.network.dropNext(0, 2)
		env.stepNode(1)
		env.network.deliverNext(1, 0)
		env.runNodeUntilIdle(0)

		// RequestBallot triggered
		assertEquals(env.network.pendingPackets.count(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot]), 2)

		// Win early with p-1's vote
		env.network.deliverNext(0, 1)
		env.stepNode(1)
		env.network.dropNext(1, 2)
		env.stepNode(1)
		env.network.deliverNext(1, 0)
		env.runNodeUntilIdle(0)
		assertEquals(env.nodeRole(0), "LEADER")

		// Now deliver late request to p-2 and its response back to p-0
		env.network.deliverNext(0, 2)
		env.stepNode(2)
		env.network.dropNext(2, 1)
		env.stepNode(2)
		env.network.deliverNext(2, 0)
		env.runNodeUntilIdle(0)

		// Leader p-0 remains stably LEADER without crashing or regressing
		assertEquals(env.nodeRole(0), "LEADER")
	}

	test("discovery quorum: early majority unblocks vote determination without waiting for delayed peer") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// howAreYou queries triggered for p-1 and p-2
		val hayRequests = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.HowAreYou])
		assertEquals(hayRequests.size, 2)

		// Deliver howAreYou to p-1 only, leave p-2 in flight
		env.network.deliverNext(0, 1)
		env.stepNode(1)
		env.network.deliverNext(1, 0)

		// p-0 receives p-1's state info: reaches discovery majority (2/3) without waiting for p-2
		env.runNodeUntilIdle(0)

		// Phase 2 (RequestBallot) is launched for both peers
		val ballotRequests = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot])
		assertEquals(ballotRequests.size, 2)

		// p-2's HAY request is still pending in flight
		val remainingHay = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.HowAreYou])
		assertEquals(remainingHay.size, 1)
	}

	test("discovery quorum: impossible majority demotes to isolated immediately") {
		val env = new ConsensusEnvironment(clusterSize = 5)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// 4 HAY queries sent to p-1, p-2, p-3, p-4
		assertEquals(env.network.pendingPackets.count(_.rpc.isInstanceOf[ConsensusRpc.HowAreYou]), 4)

		// Drop/fail 3 of them (p-1, p-2, p-3). Remaining possible = 1 (self) + 1 (p-4) = 2 <= 5/2
		env.network.dropNext(0, 1)
		env.network.dropNext(0, 2)
		env.network.dropNext(0, 3)
		env.runNodeUntilIdle(0)

		// p-0 immediately demotes to ISOLATED due to mathematical impossibility, without waiting for p-4
		assertEquals(env.nodeRole(0), "ISOLATED")

		// p-4's HAY request was never needed
		val remainingHay = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.HowAreYou])
		assertEquals(remainingHay.size, 1)
		assertEquals(remainingHay.head.destination, NodeId("p-4"))
	}

	test("discovery quorum: higher term or active leader detected in discovery aborts election") {
		val env = new ConsensusEnvironment(clusterSize = 3)
		env.startAllNodes()

		val h = env.submitClientCommand(0, 1)
		env.stepNode(0)

		// Advance p-1's term via an AppendRecords RPC from term 5
		env.node(1).stepDoer.executeSequentially(() => {
			env.node(1).clusterBridge.boundParticipantInboundPort.onAppendRecords(NodeId("leader-5"), 5.asInstanceOf[Term], 0, 0.asInstanceOf[Term], IArray.empty[Record], 0, 0.asInstanceOf[Term])
		})
		env.stepNode(1)

		// Deliver howAreYou to p-1 only
		env.network.deliverNext(0, 1)
		env.stepNode(1)
		env.network.deliverNext(1, 0)

		// p-0 receives StateInfo with term 5: aborts election and updates term without waiting for p-2
		env.runNodeUntilIdle(0)
		assertEquals(env.node(0).storage.savedMemory.currentTerm, 5.asInstanceOf[Term])
		assert(env.nodeRole(0) != "LEADER")
		assertEquals(env.network.pendingPackets.count(_.rpc.isInstanceOf[ConsensusRpc.RequestBallot]), 0)

		// p-2's HAY query is still pending
		val remainingHay = env.network.pendingPackets.filter(_.rpc.isInstanceOf[ConsensusRpc.HowAreYou])
		assertEquals(remainingHay.size, 1)
	}

	test("async storage load, save, release, state machine operations, and crash discard") {
		val env = new ConsensusEnvironment(
			clusterSize = 3,
			logCompactionThreshold = 2,
			initialLogRetentionAfterSnapshot = 0,
			localIoPolicy = LocalIoPolicy.AlwaysAsync
		)
		env.startAllNodes()

		// Storage.load must be queued asynchronously for every node on startup
		assertEquals(env.storage.pendingLifecycleOperations.count(_.kind == StorageLifecycleOperationKind.Load), 3)
		assert(!env.stateMachine.hasPendingOperations)

		// Complete Load on p-0 and advance it: RecoverIndexOfLastAppliedCommand must queue asynchronously
		assert(env.storage.completeNextOperation(0))
		env.runNodeUntilIdle(0)
		assertEquals(env.stateMachine.pendingOperationsFor(0).map(_.kind), List(StateMachineOperationKind.RecoverIndexOfLastAppliedCommand))

		// Complete startup on all nodes
		assert(env.storage.completeNextOperation(1))
		assert(env.storage.completeNextOperation(2))
		// Counters verifying that every asynchronous Recover, Apply, TakeSnapshot, and Release kind executes at least once before quiescence.
		var observedRecover = 0
		var observedApply = 0
		var observedTakeSnapshot = 0
		var observedRelease = 0

		/** Steps all nodes, completes pending storage saves/lifecycle ops and state machine ops, and delivers in-flight packets until idle or `maxSteps` iterations elapse.\
		 * @param maxSteps maximum drain iterations before returning control to the caller. */
		def drainCluster(maxSteps: Int = 500): Unit = {
			var steps = 0
			while steps < maxSteps && (
				env.allNodes.exists(_.stepDoer.hasPendingTasks) ||
					env.network.pendingPackets.nonEmpty ||
					env.storage.hasPendingOperations ||
					env.stateMachine.hasPendingOperations
			) do {
				steps += 1
				env.runAllNodesUntilIdle()
				env.storage.pendingPersistenceOperations.foreach(op => env.storage.completeStorageSave(op.opId))
				env.storage.pendingLifecycleOperations.foreach { op =>
					if op.kind == StorageLifecycleOperationKind.Release then observedRelease += 1
					env.storage.completeLifecycleOperation(op.opId)
				}
				env.stateMachine.pendingOperations.foreach { op =>
					op.kind match {
						case StateMachineOperationKind.RecoverIndexOfLastAppliedCommand => observedRecover += 1
						case StateMachineOperationKind.ApplyClientCommand(_, _) => observedApply += 1
						case StateMachineOperationKind.TakeSnapshot => observedTakeSnapshot += 1
						case StateMachineOperationKind.InstallSnapshot => ()
					}
					env.stateMachine.completeOperation(op.opId)
				}
				env.network.pendingPackets.foreach(p => env.network.deliverNext(p.source, p.destination))
				env.runAllNodesUntilIdle()
			}
		}

		drainCluster()
		assertEquals(observedRecover, 3)

		// Submit commands to drive election, ApplyClientCommand, and log compaction TakeSnapshot
		val h1 = env.submitClientCommand(targetNode = 0, client = 1)
		drainCluster()
		val ClientCommandStatus.Processed(_, res1) = env.clientCommandStatus(h1.commandId): @unchecked
		assertEquals(res1, 1)
		assert(observedApply >= 1)

		val leaderId = env.allNodes.find(n => env.nodeRole(n.myId) == "LEADER").map(_.myId).getOrElse(NodeId("p-0"))
		val h2 = env.submitClientCommand(targetNode = leaderId, client = 1)
		drainCluster()
		val ClientCommandStatus.Processed(_, res2) = env.clientCommandStatus(h2.commandId): @unchecked
		assertEquals(res2, 2)
		assert(observedTakeSnapshot >= 1)

		// Initiate graceful shutdown and verify Workspace.release is queued via SimulatedStorageSubsystem
		val shutdownTarget = env.allNodes.find(n => env.nodeRole(n.myId) == "LEADER").map(_.myId).getOrElse(NodeId("p-0"))
		val shutdownHandle = env.submitElectorateChange(targetNode = shutdownTarget, desiredParticipants = Set.empty[NodeId])
		var shutdownSteps = 0
		while shutdownSteps < 200 && (!env.oracle.areAllNodesQuiesced || env.storage.hasPendingOperations || env.stateMachine.hasPendingOperations) do {
			shutdownSteps += 1
			drainCluster(maxSteps = 50)
			if !env.oracle.areAllNodesQuiesced then {
				env.clock.advanceTime(1000)
				env.clock.pendingWakeUps.foreach(w => env.clock.triggerWakeUp(w.tokenId))
			}
		}
		assert(env.electorateChangeStatus(shutdownHandle.requestId).isInstanceOf[ElectorateChangeStatus.Completed])
		assert(env.oracle.areAllNodesQuiesced)
		assertEquals(observedRelease, 3)
		env.oracle.checkNoResourceLeaks()

		// Verify crashNode discards both pending storage lifecycle and pending state machine operations
		val crashEnv = new ConsensusEnvironment(
			clusterSize = 3,
			localIoPolicy = LocalIoPolicy.AlwaysAsync
		)
		crashEnv.startAllNodes()
		assert(crashEnv.storage.hasPendingOperationsFor(0))
		crashEnv.crashNode(0)
		assert(!crashEnv.storage.hasPendingOperationsFor(0))
		assert(!crashEnv.stateMachine.hasPendingOperationsFor(0))

		// Verify StateMachine.recover is queued after crash + restart when Load finishes
		crashEnv.restartNode(0)
		assert(crashEnv.storage.completeNextOperation(0))
		crashEnv.runNodeUntilIdle(0)
		assertEquals(crashEnv.stateMachine.pendingOperationsFor(0).map(_.kind), List(StateMachineOperationKind.RecoverIndexOfLastAppliedCommand))
		crashEnv.crashNode(0)
		assert(!crashEnv.stateMachine.hasPendingOperationsFor(0))
	}
}
