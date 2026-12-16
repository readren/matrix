package readren.consensus

import env.*
import protocol.*

import ClusterAdminClientSdm.ElectorateChangeOutcome
import munit.FunSuite
import readren.common.{Maybe, ScribeConfig}
import readren.consensus.ConsensusParticipantSdm.*
import scribe.Level

import java.nio.channels.ClosedChannelException
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.util.{Failure, Random, Success, Try}

/** Deterministic discrete-event chaos simulation tests wiring production [[ClusterCommandClientSdm]] and [[ClusterAdminClientSdm]] (via [[EnvClusterCommandClientSdm]] and [[EnvClusterAdminClientSdm]]) against live [[ConsensusParticipantSdm]] clusters inside [[ConsensusEnvironment]]. */
class ConsensusClientChaosSimulationTest extends FunSuite {

	ScribeConfig.init(deleteLogFilesOnLaunch = true)

	private val TicksPerNodeCycle: Int = 10
	private val ComputeDomainProbability: Float = 0.5f

	private def readLeaderHint(sequencer: StepDoer)(read: => Maybe[NodeId]): Maybe[NodeId] = {
		var hint: Maybe[NodeId] = Maybe.empty
		sequencer.run {
			hint = read
		}
		sequencer.walk()
		hint
	}

	private enum PartitionFaultMode {
		case Drop
		case Buffer
	}

	/** Encapsulates the deterministic two-tier simulation stepper, adversarial packet picker, local virtual-clock wake-up tracking, and controllable fault/partition injection over a [[ConsensusEnvironment]].
	 * @param env the target simulation environment.
	 * @param seed pseudo-random seed governing channel selection, compute/network arbitration, packet drops, and partitions.
	 * @param requestFailurePercentage percentage probability (0..100) that a request packet drops in transit even outside partitions.
	 * @param responseFailurePercentage percentage probability (0..100) that a response packet drops in transit even outside partitions.
	 * @param enablePartitions whether alternating symmetric/asymmetric `Drop`/`Buffer` partitions are injected cyclically.
	 * @param partitionBaseStepsPerChannel base duration coefficient per node for partitioned epochs.
	 * @param healedBaseStepsPerChannel base duration coefficient per node for healed epochs.
	 * @param asymmetricSplitProbability probability (0..1) that an injected partition severs only one direction.
	 * @param bufferPartitionProbability probability (0..1) that an injected partition buffers packets instead of dropping them.
	 * @param maxPartitionWakeUps maximum leader retry wake-ups elapsed inside a partition before healing. */
	private final class ChaosSimulationDriver(
		val env: ConsensusEnvironment,
		seed: Long,
		requestFailurePercentage: Int = 5,
		responseFailurePercentage: Int = 5,
		enablePartitions: Boolean = true,
		partitionBaseStepsPerChannel: Int = 12,
		healedBaseStepsPerChannel: Int = 18,
		asymmetricSplitProbability: Float = 0.25f,
		bufferPartitionProbability: Float = 0.5f,
		maxPartitionWakeUps: Int = 3
	) {
		val random: Random = new Random(seed)
		private val adversarialPicker = new AdversarialPacketPicker(env, random)
		private val nodeTimers: mutable.Map[NodeId, mutable.Map[WakeUpTokenId, Int]] = mutable.Map.empty
		for n <- env.allNodes do nodeTimers(n.myId) = mutable.Map.empty

		private var isPartitionActive: Boolean = false
		private var currentFaultMode: PartitionFaultMode = PartitionFaultMode.Drop
		private val severedChannels: mutable.Set[(NodeId, NodeId)] = mutable.Set.empty
		private var partitionEpochSteps: Int = 0
		private var healedEpochStepsTarget: Int = healedBaseStepsPerChannel * math.max(1, env.clusterSize)
		private var targetEpochSteps: Int = healedEpochStepsTarget
		private var leaderWakeUpsInPartition: Int = 0
		private var partitionsDisarmed: Boolean = !enablePartitions

		/** Explicit traffic-hold set allowing tests to pause delivery along specific directed channels temporarily without dropping packets. */
		val bufferedHoldChannels: mutable.Set[(NodeId, NodeId)] = mutable.Set.empty

		/** Buffers all traffic entering or leaving any node in `nodes` without dropping packets. */
		def isolateBuffered(nodes: Set[NodeId]): Unit = {
			bufferedHoldChannels.clear()
			for n <- env.allNodes; target <- nodes if n.myId != target do {
				bufferedHoldChannels.add((n.myId, target))
				bufferedHoldChannels.add((target, n.myId))
			}
		}

		/** Clears any explicit buffered-hold channels. */
		def clearBufferedIsolation(): Unit = bufferedHoldChannels.clear()

		/** Heals any active partition immediately while keeping cyclical injection armed if enabled. */
		def healPartition(): Unit = {
			isPartitionActive = false
			severedChannels.clear()
			leaderWakeUpsInPartition = 0
			partitionEpochSteps = 0
			targetEpochSteps = healedEpochStepsTarget
		}

		/** Permanently disables cyclical partition injection and clears active partition severs. */
		def disarmAndHeal(): Unit = {
			partitionsDisarmed = true
			if isPartitionActive then healPartition()
		}

		/** Re-arms cyclical partition injection when [[enablePartitions]] is true. */
		def rearmPartitions(): Unit = {
			if enablePartitions then partitionsDisarmed = false
		}

		/** Severs all cross-node channels in `Drop` mode and freezes cyclical healing until healed or disarmed explicitly. */
		def severAllChannelsFullDrop(): Unit = {
			partitionsDisarmed = true
			isPartitionActive = true
			currentFaultMode = PartitionFaultMode.Drop
			severedChannels.clear()
			for a <- env.allNodes; b <- env.allNodes if a.myId != b.myId do {
				severedChannels.add((a.myId, b.myId))
			}
			targetEpochSteps = Int.MaxValue / 2
		}

		private def maxPartitionSteps: Int = {
			val base = partitionBaseStepsPerChannel * math.max(1, env.clusterSize)
			if base > 1 then math.max(1, random.between(base / 2, base + 1)) else 1
		}

		private def startPartition(): Unit = {
			if !partitionsDisarmed && env.clusterSize >= 2 then {
				val mode = if random.nextFloat() < bufferPartitionProbability then PartitionFaultMode.Buffer else PartitionFaultMode.Drop
				val allNodeIds = env.allNodes.map(_.myId)
				val mask = Array.fill(env.clusterSize)(random.nextBoolean())
				if !mask.contains(true) then mask(random.nextInt(env.clusterSize)) = true
				if !mask.contains(false) then mask(random.nextInt(env.clusterSize)) = false
				val (subsetA, subsetB) = allNodeIds.zip(mask).partition(_._2) match {
					case (a, b) => (a.map(_._1), b.map(_._1))
				}
				severedChannels.clear()
				val isAsymmetric = random.nextFloat() < asymmetricSplitProbability
				if isAsymmetric then {
					if random.nextBoolean() then {
						for a <- subsetA; b <- subsetB do severedChannels.add((a, b))
					} else {
						for a <- subsetA; b <- subsetB do severedChannels.add((b, a))
					}
				} else {
					for a <- subsetA; b <- subsetB do {
						severedChannels.add((a, b))
						severedChannels.add((b, a))
					}
				}
				isPartitionActive = true
				currentFaultMode = mode
				leaderWakeUpsInPartition = 0
				partitionEpochSteps = 0
				targetEpochSteps = maxPartitionSteps
			}
		}

		private def advancePartitionEpoch(): Unit = {
			if !partitionsDisarmed then {
				partitionEpochSteps += 1
				if isPartitionActive then {
					if leaderWakeUpsInPartition >= maxPartitionWakeUps || partitionEpochSteps >= targetEpochSteps then healPartition()
				} else if partitionEpochSteps >= targetEpochSteps then {
					startPartition()
				}
			}
		}

		private def syncWakeUps(): Unit = {
			val currentWakeUps = env.clock.pendingWakeUps
			val activeIds = currentWakeUps.map(_.tokenId).toSet
			for w <- currentWakeUps do {
				val timersForNode = nodeTimers.getOrElseUpdate(w.nodeId, mutable.Map.empty)
				if !timersForNode.contains(w.tokenId) then {
					val initialTicks = math.max(1, w.scheduledTime - env.clock.currentVirtualTime)
					timersForNode(w.tokenId) = initialTicks
				}
			}
			for (_, timers) <- nodeTimers do {
				timers.filterInPlace((id, _) => activeIds.contains(id))
			}
		}

		private def deliverableChannels: Seq[(NodeId, NodeId)] = {
			val base = env.network.activeChannelKeys.filterNot(bufferedHoldChannels.contains)
			if isPartitionActive && currentFaultMode == PartitionFaultMode.Buffer then base.filterNot(severedChannels.contains)
			else base
		}

		private def fastForwardQuiescenceIfIdle(): Unit = {
			if deliverableChannels.isEmpty && !env.allNodes.exists(_.stepDoer.hasPendingTasks) then {
				val activeTimers = for {
					(nodeId, timers) <- nodeTimers
					(tokenId, remaining) <- timers
				} yield (nodeId, tokenId, remaining)

				if activeTimers.nonEmpty then {
					val minRemaining = activeTimers.map(_._3).min
					val expired = env.clock.advanceTime(minRemaining)
					if isPartitionActive then {
						leaderWakeUpsInPartition += expired.count(w =>
							w.reason == WakeUpReason.UnreachableFollowersRetry ||
								w.reason == WakeUpReason.QuiescenceAuthorizationRetry ||
								w.reason == WakeUpReason.RetirementDriveRetry
						)
					}
					for (_, timers) <- nodeTimers do {
						val matured = mutable.ArrayBuffer.empty[WakeUpTokenId]
						for (tokenId, remaining) <- timers do {
							val next = remaining - minRemaining
							if next <= 0 then matured.append(tokenId)
							else timers(tokenId) = next
						}
						for tokenId <- matured do {
							timers.remove(tokenId)
							env.clock.triggerWakeUp(tokenId)
						}
					}
				}
			}
		}

		private def dispatchNodeOrNetworkStep(): Unit = {
			adversarialPicker.advanceStep()
			val activeChannels = deliverableChannels
			val activeNodes = env.allNodes.filter(n => n.stepDoer.hasPendingTasks || nodeTimers.get(n.myId).exists(_.nonEmpty))
			val hasNetwork = activeChannels.nonEmpty
			val hasCompute = activeNodes.nonEmpty

			if hasNetwork || hasCompute then {
				val pickCompute =
					if hasNetwork && hasCompute then random.nextFloat() < ComputeDomainProbability
					else hasCompute

				if pickCompute then {
					val chosenNode = activeNodes(random.nextInt(activeNodes.size))
					if chosenNode.stepDoer.hasPendingTasks then env.stepNode(chosenNode.myId)
					nodeTimers.get(chosenNode.myId).foreach { timers =>
						val matured = mutable.ArrayBuffer.empty[WakeUpTokenId]
						for (tokenId, remaining) <- timers do {
							val next = remaining - TicksPerNodeCycle
							if next <= 0 then matured.append(tokenId)
							else timers(tokenId) = next
						}
						for tokenId <- matured do {
							timers.remove(tokenId)
							if isPartitionActive then {
								if env.clock.pendingWakeUps.find(_.tokenId == tokenId).exists(w =>
									w.reason == WakeUpReason.UnreachableFollowersRetry ||
										w.reason == WakeUpReason.QuiescenceAuthorizationRetry ||
										w.reason == WakeUpReason.RetirementDriveRetry
								) then {
									leaderWakeUpsInPartition += 1
								}
							}
							env.clock.triggerWakeUp(tokenId)
						}
					}
				} else {
					val (from, to) = adversarialPicker.selectChannel(activeChannels)
					if isPartitionActive && currentFaultMode == PartitionFaultMode.Drop && severedChannels.contains((from, to)) then {
						env.network.dropNext(from, to)
					} else {
						env.network.channelHeadPacket(from, to).foreach { headPacket =>
							val failureRate = if headPacket.isInstanceOf[RequestPacket] then requestFailurePercentage else responseFailurePercentage
							if random.nextInt(100) < failureRate then env.network.dropNext(from, to)
							else env.network.deliverNext(from, to)
						}
					}
				}
			}
		}

		/** Executes one discrete cluster + client step across all registered client SDM adapters. */
		def step(
			commandClients: Seq[EnvClusterCommandClientSdm] = Nil,
			adminClients: Seq[EnvClusterAdminClientSdm] = Nil
		): Unit = {
			commandClients.foreach(_.pollStep())
			adminClients.foreach(_.pollStep())
			advancePartitionEpoch()
			syncWakeUps()
			fastForwardQuiescenceIfIdle()
			dispatchNodeOrNetworkStep()
		}

		/** Runs until `condition` holds or `maxSteps` is exhausted, asserting that `condition` succeeded. */
		def runUntil(
			maxSteps: Int,
			commandClients: Seq[EnvClusterCommandClientSdm] = Nil,
			adminClients: Seq[EnvClusterAdminClientSdm] = Nil,
			failureContext: => String = "condition was not satisfied"
		)(condition: => Boolean): Int = {
			var steps = 0
			while !condition && steps < maxSteps do {
				steps += 1
				step(commandClients, adminClients)
			}
			assert(condition, s"Simulation exceeded $maxSteps steps: $failureContext (nonQuiesced=[${env.oracle.formatNonQuiescedNodesDiagnostic}])")
			steps
		}

		/** Gracefully decommissions the active cluster to `Set.empty` through `adminClient` and runs full oracle safety + resource leak checks. */
		def decommissionAndVerify(
			adminSdm: EnvClusterAdminClientSdm,
			adminClient: adminSdm.ClusterAdminClient,
			commandSdms: Seq[EnvClusterCommandClientSdm] = Nil,
			extraAdminSdms: Seq[EnvClusterAdminClientSdm] = Nil,
			requestId: String = "decommission-cluster",
			maxSteps: Int = 25000
		): Unit = {
			disarmAndHeal()
			clearBufferedIsolation()
			var outcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(Set.empty)
				adminClient.requestElectorateChange(requestId, Set.empty).triggerHardy() { tr =>
					outcome = Some(tr)
				}
			}
			val allAdmins = adminSdm +: extraAdminSdms
			runUntil(
				maxSteps = maxSteps,
				commandClients = commandSdms,
				adminClients = allAdmins,
				failureContext = s"decommission did not converge (outcome=$outcome)"
			)(outcome.isDefined && env.oracle.areAllNodesQuiesced)

			outcome match {
				case Some(Success(ElectorateChangeOutcome.Changed(electorateIndex))) =>
					assert(electorateIndex > 0L, s"Expected positive electorateIndex, got $electorateIndex")
					env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)
				case Some(Success(ElectorateChangeOutcome.AlreadyChanged(electorateIndex))) =>
					assert(electorateIndex > 0L, s"Expected positive electorateIndex, got $electorateIndex")
					env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)
				case other =>
					fail(s"Unexpected decommission outcome: $other")
			}

			env.oracle.checkLogMatching()
			env.runAllNodesUntilIdle()
			env.oracle.checkNoResourceLeaks()
		}
	}

	private def withTraceQuietOnSuccess(body: => Unit): Unit = {
		val previousRoot = scribe.Logger.root
		scribe.Logger.root.withMinimumLevel(Level.Info).replace()
		try body
		finally previousRoot.replace()
	}

	test("pipelined ClusterCommandClient fleet survives random partitions and node crash/restart") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(
				clusterSize = 5,
				logCompactionThreshold = 4,
				maxInFlightAppendsPerPeer = 2,
				initialRetiringParticipantMaxRetries = 25,
				initialLogRetentionAfterSnapshot = 1
			)
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 20261205L,
				requestFailurePercentage = 8,
				responseFailurePercentage = 8,
				enablePartitions = true
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-fleet", attemptTimeoutSteps = 220, requestDeadlineSteps = 12000)
			val adminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-fleet", attemptTimeoutSteps = 250, requestDeadlineSteps = 12000)

			val seedParticipants = ListSet.from((0 until 5).map(i => NodeId(s"p-$i")))
			val clients = (0 until 3).map(idx => (s"c-$idx", new commandSdm.ClusterCommandClient(seedParticipants)))
			val adminClient = new adminSdm.ClusterAdminClient(seedParticipants)

			val commandsPerClient = 12
			val pipelineWidth = 3
			val nextSerialToSubmit = Array.fill(clients.size)(1)
			val completedByClient = Array.fill(clients.size)(mutable.Map.empty[Int, Try[commandSdm.Processed]])
			val inFlightByClient = Array.fill(clients.size)(0)

			var crashTriggered = false
			var restartTriggered = false
			var crashedNodeId: Option[NodeId] = None
			var crashStep = 0

			def pumpClients(): Unit = {
				commandSdm.sequencer.run {
					for i <- clients.indices do {
						val (clientId, client) = clients(i)
						while inFlightByClient(i) < pipelineWidth && nextSerialToSubmit(i) <= commandsPerClient do {
							val serial = nextSerialToSubmit(i)
							nextSerialToSubmit(i) += 1
							inFlightByClient(i) += 1
							client.submit(TestClientCommand(serial, clientId)).triggerHardy() { tr =>
								inFlightByClient(i) -= 1
								completedByClient(i)(serial) = tr
							}
						}
					}
				}
			}

			def totalCompleted: Int = completedByClient.map(_.size).sum

			pumpClients()
			var steps = 0
			val maxSteps = 40000
			while totalCompleted < clients.size * commandsPerClient && steps < maxSteps do {
				steps += 1
				pumpClients()
				driver.step(commandClients = Seq(commandSdm), adminClients = Seq(adminSdm))

				if !crashTriggered && totalCompleted >= 10 then {
					val target = readLeaderHint(commandSdm.sequencer)(clients.head._2.currentLeaderHint).fold(NodeId("p-0"))(identity)
					env.crashNode(target)
					crashedNodeId = Some(target)
					crashTriggered = true
					crashStep = steps
				}
				if crashTriggered && !restartTriggered && steps - crashStep >= 180 then {
					crashedNodeId.foreach(env.restartNode)
					restartTriggered = true
				}
			}
			assert(totalCompleted == clients.size * commandsPerClient, s"Only $totalCompleted/${clients.size * commandsPerClient} commands completed within $maxSteps steps")

			if crashTriggered && !restartTriggered then {
				crashedNodeId.foreach(env.restartNode)
				restartTriggered = true
			}
			assert(crashTriggered && restartTriggered)

			for i <- clients.indices do {
				for serial <- 1 to commandsPerClient do {
					completedByClient(i).get(serial) match {
						case Some(Success(processed)) =>
							assertEquals(processed.content, serial)
						case other =>
							fail(s"Client c-$i command $serial failed or missing: $other")
					}
				}
			}

			clients.foreach(_._2.close())
			driver.decommissionAndVerify(adminSdm, adminClient, commandSdms = Seq(commandSdm))
			adminClient.close()
		}
	}

	test("ClusterAdminClient drives multi-step dynamic electorate reconfigurations including leader self-exclusion under concurrent command load") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(
				clusterSize = 5,
				initialSeedParticipants = Some(Set(0, 1, 2)),
				logCompactionThreshold = 4,
				maxInFlightAppendsPerPeer = 2,
				initialRetiringParticipantMaxRetries = 25
			)
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 778899L,
				requestFailurePercentage = 5,
				responseFailurePercentage = 5,
				enablePartitions = true
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-reconfig", attemptTimeoutSteps = 220, requestDeadlineSteps = 15000)
			val adminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-reconfig", attemptTimeoutSteps = 250, requestDeadlineSteps = 15000)

			val seedParticipants = ListSet(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"))
			val commandClients = (0 until 2).map(idx => (s"rc-$idx", new commandSdm.ClusterCommandClient(seedParticipants)))
			val adminClient = new adminSdm.ClusterAdminClient(seedParticipants)

			val nextSerial = Array(1, 1)
			val completed = Array.fill(2)(mutable.ArrayBuffer.empty[(Int, Try[commandSdm.Processed])])
			val inFlight = Array(0, 0)
			var keepSubmittingCommands = true

			def pumpCommands(): Unit = {
				if keepSubmittingCommands then {
					commandSdm.sequencer.run {
						for i <- commandClients.indices do {
							val (clientId, client) = commandClients(i)
							while inFlight(i) < 2 do {
								val s = nextSerial(i)
								nextSerial(i) += 1
								inFlight(i) += 1
								client.submit(TestClientCommand(s, clientId)).triggerHardy() { tr =>
									inFlight(i) -= 1
									completed(i).addOne((s, tr))
								}
							}
						}
					}
				}
			}

			def stepWithCommands(until: => Boolean, maxSteps: Int = 25000): Unit = {
				var steps = 0
				while !until && steps < maxSteps do {
					steps += 1
					pumpCommands()
					driver.step(commandClients = Seq(commandSdm), adminClients = Seq(adminSdm))
				}
				assert(until, s"Timed out after $maxSteps steps while driving reconfiguration under command load")
			}

			// Warm up until initial cluster processes initial commands and establishes leader hint
			stepWithCommands(completed.forall(_.size >= 3))

			// Phase 1: dynamically start p-3, p-4 and expand electorate from {p-0, p-1, p-2} -> {p-0, p-1, p-2, p-3, p-4}
			env.controlPlane.startDynamicNode(3)
			env.controlPlane.startDynamicNode(4)
			val expandedSet = Set(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"), NodeId("p-3"), NodeId("p-4"))
			var expandOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(expandedSet)
				adminClient.requestElectorateChange("expand-5", expandedSet).triggerHardy()(tr => expandOutcome = Some(tr))
			}
			stepWithCommands(expandOutcome.isDefined)
			expandOutcome match {
				case Some(Success(ElectorateChangeOutcome.Changed(idx))) =>
					assert(idx > 0L)
					env.controlPlane.onReconfigurationTerminal(expandedSet, isSuccessful = true)
				case Some(Success(ElectorateChangeOutcome.AlreadyChanged(idx))) =>
					assert(idx > 0L)
					env.controlPlane.onReconfigurationTerminal(expandedSet, isSuccessful = true)
				case other =>
					fail(s"Expansion to 5 nodes failed: $other")
			}

			// Phase 2: force leader self-exclusion by omitting the currently hinted leader
			val leaderToExclude = readLeaderHint(adminSdm.sequencer)(adminClient.currentLeaderHint).getOrElse(
				readLeaderHint(commandSdm.sequencer)(commandClients.head._2.currentLeaderHint).getOrElse(NodeId("p-0"))
			)
			val subsetWithoutLeader = expandedSet.filterNot(_ == leaderToExclude).take(3)
			assertEquals(subsetWithoutLeader.size, 3)
			var shiftOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(subsetWithoutLeader)
				adminClient.requestElectorateChange("shift-exclude-leader", subsetWithoutLeader).triggerHardy()(tr => shiftOutcome = Some(tr))
			}
			stepWithCommands(shiftOutcome.isDefined)
			shiftOutcome match {
				case Some(Success(ElectorateChangeOutcome.Changed(idx))) =>
					assert(idx > 0L)
					env.controlPlane.onReconfigurationTerminal(subsetWithoutLeader, isSuccessful = true)
				case Some(Success(ElectorateChangeOutcome.AlreadyChanged(idx))) =>
					assert(idx > 0L)
					env.controlPlane.onReconfigurationTerminal(subsetWithoutLeader, isSuccessful = true)
				case other =>
					fail(s"Leader-excluding shift to $subsetWithoutLeader failed: $other")
			}

			// Wait for all in-flight command submissions to finish cleanly after reconfiguration
			keepSubmittingCommands = false
			stepWithCommands(inFlight.forall(_ == 0))
			for i <- commandClients.indices do {
				assert(completed(i).nonEmpty)
				for (s, tr) <- completed(i) do {
					tr match {
						case Success(processed) => assertEquals(processed.content, s)
						case Failure(err) => fail(s"Concurrent command $s for rc-$i failed: $err")
					}
				}
			}

			commandClients.foreach(_._2.close())
			driver.decommissionAndVerify(adminSdm, adminClient, commandSdms = Seq(commandSdm))
			adminClient.close()
		}
	}

	test("ClusterAdminClient reconciles matching vs conflicting concurrent AnotherChangeInProgress against live consensus nodes") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(
				clusterSize = 6,
				initialSeedParticipants = Some(Set(0, 1, 2)),
				logCompactionThreshold = 5,
				maxInFlightAppendsPerPeer = 2
			)
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 314159L,
				requestFailurePercentage = 0,
				responseFailurePercentage = 0,
				enablePartitions = false
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-warmup")
			val adminSdm1 = new EnvClusterAdminClientSdm(env, tag = "admin-1", requestDeadlineSteps = 15000)
			val adminSdm2 = new EnvClusterAdminClientSdm(env, tag = "admin-2", requestDeadlineSteps = 15000)
			val adminSdm3 = new EnvClusterAdminClientSdm(env, tag = "admin-3", requestDeadlineSteps = 15000)

			val initialSeeds = ListSet(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"))
			val warmupClient = new commandSdm.ClusterCommandClient(initialSeeds)
			var warmupDone = false
			commandSdm.sequencer.run {
				warmupClient.submit(TestClientCommand(1, "warmup")).triggerHardy() { tr =>
					assert(tr.isSuccess, s"Warmup command failed: $tr")
					warmupDone = true
				}
			}
			driver.runUntil(maxSteps = 5000, commandClients = Seq(commandSdm)) (warmupDone)
			val activeLeader = readLeaderHint(commandSdm.sequencer)(warmupClient.currentLeaderHint).getOrElse(NodeId("p-0"))
			warmupClient.close()

			// Boot p-3, p-4, p-5 dynamically, then hold traffic to/from them so JointElectorateChange stays in flight on the leader
			env.controlPlane.startDynamicNode(3)
			env.controlPlane.startDynamicNode(4)
			env.controlPlane.startDynamicNode(5)
			val targetElectorate = Set(NodeId("p-3"), NodeId("p-4"), NodeId("p-5"))
			driver.isolateBuffered(targetElectorate)

			val leaderFirstSeeds = ListSet(activeLeader) ++ initialSeeds
			val adminClient1 = new adminSdm1.ClusterAdminClient(leaderFirstSeeds)
			val adminClient2 = new adminSdm2.ClusterAdminClient(leaderFirstSeeds)
			val adminClient3 = new adminSdm3.ClusterAdminClient(leaderFirstSeeds)
			val allAdmins = Seq(adminSdm1, adminSdm2, adminSdm3)

			var outcome1: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm1.sequencer.run {
				env.controlPlane.onReconfigurationProposed(targetElectorate)
				adminClient1.requestElectorateChange("req-shared", targetElectorate).triggerHardy()(tr => outcome1 = Some(tr))
			}
			// Advance briefly so adminClient1's RequestElectorateChange executes on the active leader and sets inProgressElectorateChange
			for _ <- 0 until 25 do driver.step(adminClients = allAdmins)
			assert(outcome1.isEmpty, "req-shared completed prematurely despite target quorum being buffered")

			// Submit conflicting request (different requestId) and matching request (same requestId & targets) concurrently
			var outcome2: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			var outcome3: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm3.sequencer.run {
				adminClient3.requestElectorateChange("req-conflict", Set(NodeId("p-0"), NodeId("p-1"))).triggerHardy()(tr => outcome3 = Some(tr))
			}
			adminSdm2.sequencer.run {
				adminClient2.requestElectorateChange("req-shared", targetElectorate).triggerHardy()(tr => outcome2 = Some(tr))
			}

			// Conflicting caller must resolve promptly with ConflictingChangeInProgress while shared request remains pending
			driver.runUntil(maxSteps = 2000, adminClients = allAdmins, failureContext = "conflicting admin request did not return ConflictingChangeInProgress") {
				outcome3.isDefined
			}
			outcome3 match {
				case Some(Success(ElectorateChangeOutcome.ConflictingChangeInProgress(inProgId, inProgTargets))) =>
					assertEquals(inProgId, "req-shared")
					assertEquals(inProgTargets, targetElectorate)
				case other =>
					fail(s"Expected ConflictingChangeInProgress for conflicting request, got: $other")
			}
			assert(outcome1.isEmpty, "req-shared should still be in progress before unbuffering")
			assert(outcome2.isEmpty, "matching caller must not fail promptly; it must wait and reconcile")

			// Release buffered traffic to p-3, p-4, p-5 and verify BOTH identical callers settle terminally
			driver.clearBufferedIsolation()
			driver.runUntil(maxSteps = 20000, adminClients = allAdmins, failureContext = s"shared callers did not converge (outcome1=$outcome1, outcome2=$outcome2)") {
				outcome1.isDefined && outcome2.isDefined
			}
			outcome1 match {
				case Some(Success(ElectorateChangeOutcome.Changed(idx))) => assert(idx > 0L)
				case Some(Success(ElectorateChangeOutcome.AlreadyChanged(idx))) => assert(idx > 0L)
				case other => fail(s"Unexpected primary caller outcome: $other")
			}
			outcome2 match {
				case Some(Success(ElectorateChangeOutcome.Changed(idx))) => assert(idx > 0L)
				case Some(Success(ElectorateChangeOutcome.AlreadyChanged(idx))) => assert(idx > 0L)
				case other => fail(s"Unexpected matching retry caller outcome: $other")
			}
			env.controlPlane.onReconfigurationTerminal(targetElectorate, isSuccessful = true)

			adminClient1.close()
			adminClient3.close()
			driver.decommissionAndVerify(adminSdm2, adminClient2, extraAdminSdms = Seq(adminSdm1, adminSdm3))
			adminClient2.close()
		}
	}

	test("ClusterCommandClient and ClusterAdminClient close cleanly mid-partition without stranding captures or leaking resources") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(clusterSize = 3)
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 555666L,
				requestFailurePercentage = 0,
				responseFailurePercentage = 0,
				enablePartitions = false
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-close", attemptTimeoutSteps = 50, requestDeadlineSteps = 10000)
			val adminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-close", attemptTimeoutSteps = 50, requestDeadlineSteps = 10000)

			val seeds = ListSet(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"))
			val commandClient = new commandSdm.ClusterCommandClient(seeds)
			val adminClient = new adminSdm.ClusterAdminClient(seeds)

			// Warm up the operational cluster so Initial-Electorate commits before severing channels
			var warmupDone = false
			commandSdm.sequencer.run {
				commandClient.submit(TestClientCommand(1, "close-c")).triggerHardy() { tr =>
					assert(tr.isSuccess, s"Warmup command failed: $tr")
					warmupDone = true
				}
			}
			driver.runUntil(maxSteps = 5000, commandClients = Seq(commandSdm))(warmupDone)

			// Sever all inter-node channels so no quorum can elect or commit anything
			driver.severAllChannelsFullDrop()

			val cmdResults = mutable.ArrayBuffer.empty[Try[commandSdm.Processed]]
			var adminResult: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			commandSdm.sequencer.run {
				for serial <- 2 to 5 do {
					commandClient.submit(TestClientCommand(serial, "close-c")).triggerHardy()(tr => cmdResults.addOne(tr))
				}
			}
			adminSdm.sequencer.run {
				adminClient.requestElectorateChange("blocked-reconfig", Set(NodeId("p-0"), NodeId("p-1"))).triggerHardy()(tr => adminResult = Some(tr))
			}

			for _ <- 0 until 80 do driver.step(commandClients = Seq(commandSdm), adminClients = Seq(adminSdm))
			assertEquals(cmdResults.size, 0)
			assert(adminResult.isEmpty)

			commandClient.close()
			adminClient.close()
			commandSdm.pollStep()
			adminSdm.pollStep()

			assertEquals(cmdResults.size, 4)
			assert(cmdResults.forall {
				case Failure(_: ClosedChannelException) => true
				case _ => false
			}, s"Expected ClosedChannelException for all pending command captures: $cmdResults")

			adminResult match {
				case Some(Failure(_: ClosedChannelException)) => ()
				case other => fail(s"Expected ClosedChannelException for pending admin capture, got: $other")
			}

			var postCloseCmd: Option[Try[commandSdm.Processed]] = None
			var postCloseAdmin: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			commandSdm.sequencer.run {
				commandClient.submit(TestClientCommand(6, "close-c")).triggerHardy()(tr => postCloseCmd = Some(tr))
			}
			adminSdm.sequencer.run {
				adminClient.requestElectorateChange("after-close", Set(NodeId("p-0"))).triggerHardy()(tr => postCloseAdmin = Some(tr))
			}
			commandSdm.sequencer.walk()
			adminSdm.sequencer.walk()
			assert(postCloseCmd.exists { case Failure(_: ClosedChannelException) => true; case _ => false })
			assert(postCloseAdmin.exists { case Failure(_: ClosedChannelException) => true; case _ => false })

			val cleanupAdminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-cleanup", requestDeadlineSteps = 10000)
			val cleanupAdminClient = new cleanupAdminSdm.ClusterAdminClient(seeds)
			driver.disarmAndHeal()
			var settleOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			cleanupAdminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(Set(NodeId("p-0"), NodeId("p-1")))
				cleanupAdminClient.requestElectorateChange("blocked-reconfig", Set(NodeId("p-0"), NodeId("p-1"))).triggerHardy()(tr => settleOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 15000, adminClients = Seq(cleanupAdminSdm), failureContext = s"interrupted blocked-reconfig did not settle (settleOutcome=$settleOutcome)")(settleOutcome.isDefined)
			assert(
				settleOutcome.exists {
					case Success(ElectorateChangeOutcome.Changed(_) | ElectorateChangeOutcome.AlreadyChanged(_)) => true
					case _ => false
				},
				s"Unexpected settle outcome for blocked-reconfig: $settleOutcome"
			)
			env.controlPlane.onReconfigurationTerminal(Set(NodeId("p-0"), NodeId("p-1")), isSuccessful = true)
			driver.decommissionAndVerify(cleanupAdminSdm, cleanupAdminClient)
			cleanupAdminClient.close()
		}
	}

	test("multi-seed chaos matrix with pipelined commands, dynamic electorate rotations, partitions, and graceful decommissioning") {
		withTraceQuietOnSuccess {
			final case class MatrixCase(
				seed: Long,
				clusterSize: Int,
				compactionThreshold: Int,
				maxInFlightAppends: Int,
				remembersAppliedIndex: Boolean
			)

			val cases = Seq(
				MatrixCase(101L, 3, 3, 1, remembersAppliedIndex = false),
				MatrixCase(202L, 4, 4, 2, remembersAppliedIndex = true),
				MatrixCase(303L, 5, 4, 2, remembersAppliedIndex = false),
				MatrixCase(404L, 4, 3, 1, remembersAppliedIndex = false)
			)

			for mc <- cases do {
				val initialCount = math.max(2, mc.clusterSize - 1)
				val initialIndices = (0 until initialCount).toSet
				val env = new ConsensusEnvironment(
					clusterSize = mc.clusterSize,
					initialSeedParticipants = Some(initialIndices),
					maxInFlightAppendsPerPeer = mc.maxInFlightAppends,
					logCompactionThreshold = mc.compactionThreshold,
					initialRetiringParticipantMaxRetries = 25,
					remembersLastAppliedCommandIndex = mc.remembersAppliedIndex
				)
				env.startAllNodes()

				val driver = new ChaosSimulationDriver(
					env = env,
					seed = mc.seed,
					requestFailurePercentage = 6,
					responseFailurePercentage = 6,
					enablePartitions = true
				)
				val commandSdm = new EnvClusterCommandClientSdm(env, tag = s"cmd-${mc.seed}", attemptTimeoutSteps = 220, requestDeadlineSteps = 15000)
				val adminSdm = new EnvClusterAdminClientSdm(env, tag = s"admin-${mc.seed}", attemptTimeoutSteps = 250, requestDeadlineSteps = 15000)

				val initialSeeds = ListSet.from(initialIndices.toSeq.sorted.map(i => NodeId(s"p-$i")))
				val cmdClient = new commandSdm.ClusterCommandClient(initialSeeds)
				val adminClient = new adminSdm.ClusterAdminClient(initialSeeds)

				val totalCommands = 16
				var nextSerial = 1
				var inFlight = 0
				val results = mutable.Map.empty[Int, Try[commandSdm.Processed]]
				var adminReconfigStarted = false
				var adminReconfigDone = false
				var targetIds = Set.empty[NodeId]

				def pumpCommands(): Unit = {
					commandSdm.sequencer.run {
						while inFlight < 3 && nextSerial <= totalCommands do {
							val s = nextSerial
							nextSerial += 1
							inFlight += 1
							cmdClient.submit(TestClientCommand(s, s"m-${mc.seed}")).triggerHardy() { tr =>
								inFlight -= 1
								results(s) = tr
							}
						}
					}
				}

				pumpCommands()
				var steps = 0
				val maxSteps = 45000
				while (results.size < totalCommands || !adminReconfigDone) && steps < maxSteps do {
					steps += 1
					pumpCommands()
					if !adminReconfigStarted && results.size >= totalCommands / 2 then {
						adminReconfigStarted = true
						val addedNodeIdx = mc.clusterSize - 1
						if !initialIndices.contains(addedNodeIdx) then {
							env.controlPlane.startDynamicNode(addedNodeIdx)
						}
						targetIds = (1 until mc.clusterSize).map(i => NodeId(s"p-$i")).toSet
						adminSdm.sequencer.run {
							env.controlPlane.onReconfigurationProposed(targetIds)
							adminClient.requestElectorateChange(s"rotate-${mc.seed}", targetIds).triggerCallbacks()(
								res => res match {
									case ElectorateChangeOutcome.Changed(idx) =>
										assert(idx > 0L)
										env.controlPlane.onReconfigurationTerminal(targetIds, isSuccessful = true)
										adminReconfigDone = true
									case ElectorateChangeOutcome.AlreadyChanged(idx) =>
										assert(idx > 0L)
										env.controlPlane.onReconfigurationTerminal(targetIds, isSuccessful = true)
										adminReconfigDone = true
									case other =>
										fail(s"[seed=${mc.seed}] Rotation to $targetIds failed: $other")
								},
								err => fail(s"[seed=${mc.seed}] Rotation to $targetIds failed: $err", err)
							)
						}
					}
					driver.step(commandClients = Seq(commandSdm), adminClients = Seq(adminSdm))
				}

				assert(results.size == totalCommands && adminReconfigDone, s"[seed=${mc.seed}] Timed out after $maxSteps steps (results=${results.size}/$totalCommands, adminReconfigDone=$adminReconfigDone)")
				for s <- 1 to totalCommands do {
					results.get(s) match {
						case Some(Success(processed)) => assertEquals(processed.content, s)
						case other => fail(s"[seed=${mc.seed}] Command $s failed: $other")
					}
				}

				cmdClient.close()
				driver.decommissionAndVerify(adminSdm, adminClient, commandSdms = Seq(commandSdm), requestId = s"decommission-${mc.seed}")
				adminClient.close()
			}
		}
	}

	test("stale ClusterAdminClient against a disjointly migrated cluster receives AllKnownParticipantsStopped instead of false success") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(
				clusterSize = 6,
				initialSeedParticipants = Some(Set(0, 1, 2)),
				logCompactionThreshold = 5,
				maxInFlightAppendsPerPeer = 2
			)
			// Keep retired p-0, p-1, p-2 reachable in QUIESCED so they answer ElectorateChangeResponse.Stopped rather than failing as down.
			for i <- 0 to 2 do env.updateDynamicSettings(dismantleOnQuiesced = Some(false), targetNode = Some(i))
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 909192L,
				requestFailurePercentage = 0,
				responseFailurePercentage = 0,
				enablePartitions = false
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-stale-check")
			val freshAdminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-fresh", requestDeadlineSteps = 12000)
			val staleAdminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-stale", requestDeadlineSteps = 12000)

			val oldSeeds = ListSet(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"))
			// Complete initial bootstrap election & Initial-Electorate SEC before proposing a disjoint migration.
			val warmupCmdClient = new commandSdm.ClusterCommandClient(oldSeeds)
			var warmupDone = false
			commandSdm.sequencer.run {
				warmupCmdClient.submit(TestClientCommand(0, "warmup-disjoint")).triggerHardy() { tr =>
					assert(tr.isSuccess, s"Warmup failed: $tr")
					warmupDone = true
				}
			}
			driver.runUntil(maxSteps = 5000, commandClients = Seq(commandSdm))(warmupDone)
			warmupCmdClient.close()

			val freshAdminClient = new freshAdminSdm.ClusterAdminClient(oldSeeds)
			val staleAdminClient = new staleAdminSdm.ClusterAdminClient(oldSeeds)

			env.controlPlane.startDynamicNode(3)
			env.controlPlane.startDynamicNode(4)
			env.controlPlane.startDynamicNode(5)
			val newElectorate = Set(NodeId("p-3"), NodeId("p-4"), NodeId("p-5"))

			var migrateOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			freshAdminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(newElectorate)
				freshAdminClient.requestElectorateChange("migrate-disjoint", newElectorate).triggerHardy()(tr => migrateOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 15000, adminClients = Seq(freshAdminSdm, staleAdminSdm), failureContext = s"disjoint migration stalled: $migrateOutcome") {
				migrateOutcome.isDefined && (0 to 2).forall(i => env.node(i).participant != null && env.node(i).participant.getRoleOrdinal <= RETIRING)
			}
			migrateOutcome match {
				case Some(Success(ElectorateChangeOutcome.Changed(idx))) =>
					assert(idx > 0L)
					env.controlPlane.onReconfigurationTerminal(newElectorate, isSuccessful = true)
				case other =>
					fail(s"Unexpected migration outcome: $other")
			}

			// Elect a leader on {p-3, p-4, p-5} via a normal client command, which authorizes quiescence for retired {p-0, p-1, p-2}.
			val newCmdClient = new commandSdm.ClusterCommandClient(ListSet.from(newElectorate))
			var cmdDone: Option[Try[commandSdm.Processed]] = None
			commandSdm.sequencer.run {
				newCmdClient.submit(TestClientCommand(1, "post-stale-check")).triggerHardy()(tr => cmdDone = Some(tr))
			}
			driver.runUntil(
				maxSteps = 15000,
				commandClients = Seq(commandSdm),
				adminClients = Seq(freshAdminSdm, staleAdminSdm),
				failureContext = s"post-migration leader election / retiree quiescence stalled (cmdDone=$cmdDone)"
			) {
				cmdDone.isDefined && (0 to 2).forall(i => env.node(i).participant != null && env.node(i).participant.getRoleOrdinal == QUIESCED)
			}
			assert(cmdDone.exists(_.isSuccess), s"Expected live migrated cluster to commit commands, got $cmdDone")
			newCmdClient.close()

			// Stale client seeded only with {p-0, p-1, p-2} probes them and must receive AllKnownParticipantsStopped (never false success).
			var staleOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			staleAdminSdm.sequencer.run {
				staleAdminClient.requestElectorateChange("stale-empty-or-reconfig", Set.empty).triggerHardy()(tr => staleOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 5000, adminClients = Seq(freshAdminSdm, staleAdminSdm), failureContext = s"stale client did not settle: $staleOutcome") {
				staleOutcome.isDefined
			}
			assertEquals(
				staleOutcome,
				Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(oldSeeds)))
			)

			staleAdminClient.close()
			driver.decommissionAndVerify(freshAdminSdm, freshAdminClient, commandSdms = Seq(commandSdm), extraAdminSdms = Seq(staleAdminSdm))
			freshAdminClient.close()
		}
	}

	test("disjoint migration with dismantled obsolete seeds recovers via AllKnownParticipantsStopped during empty-electorate shutdown") {
		withTraceQuietOnSuccess {
			val env = new ConsensusEnvironment(
				clusterSize = 6,
				initialSeedParticipants = Some(Set(0, 1, 2)),
				logCompactionThreshold = 5,
				maxInFlightAppendsPerPeer = 2,
				initialRetiringParticipantMaxRetries = 25
			)
			// p-0..p-2 dismantle on quiescence (simulating terminated seed nodes); p-3..p-5 stay reachable in QUIESCED to answer Stopped.
			for i <- 3 to 5 do env.updateDynamicSettings(dismantleOnQuiesced = Some(false), targetNode = Some(i))
			env.startAllNodes()

			val driver = new ChaosSimulationDriver(
				env = env,
				seed = 818283L,
				requestFailurePercentage = 0,
				responseFailurePercentage = 0,
				enablePartitions = false
			)
			val commandSdm = new EnvClusterCommandClientSdm(env, tag = "cmd-dismantled-warmup")
			val adminSdm = new EnvClusterAdminClientSdm(env, tag = "admin-dismantled-seeds", requestDeadlineSteps = 12000)
			val oldSeeds = ListSet(NodeId("p-0"), NodeId("p-1"), NodeId("p-2"))
			val warmupCmdClient = new commandSdm.ClusterCommandClient(oldSeeds)
			var warmupDone = false
			commandSdm.sequencer.run {
				warmupCmdClient.submit(TestClientCommand(0, "warmup-dismantled")).triggerHardy() { tr =>
					assert(tr.isSuccess, s"Warmup failed: $tr")
					warmupDone = true
				}
			}
			driver.runUntil(maxSteps = 5000, commandClients = Seq(commandSdm))(warmupDone)
			warmupCmdClient.close()

			val adminClient = new adminSdm.ClusterAdminClient(oldSeeds)

			env.controlPlane.startDynamicNode(3)
			env.controlPlane.startDynamicNode(4)
			env.controlPlane.startDynamicNode(5)
			val newElectorate = Set(NodeId("p-3"), NodeId("p-4"), NodeId("p-5"))

			var migrateOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(newElectorate)
				adminClient.requestElectorateChange("migrate-prune", newElectorate).triggerHardy()(tr => migrateOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 15000, adminClients = Seq(adminSdm), failureContext = s"migration did not finish: $migrateOutcome") {
				migrateOutcome.isDefined && (0 to 2).forall(i => env.node(i).isDown || (env.node(i).participant != null && env.node(i).participant.getRoleOrdinal <= RETIRING))
			}
			assert(migrateOutcome.exists { case Success(ElectorateChangeOutcome.Changed(idx)) => idx > 0L; case _ => false }, s"Unexpected migration outcome: $migrateOutcome")
			env.controlPlane.onReconfigurationTerminal(newElectorate, isSuccessful = true)

			// Drive a command on {p-3, p-4, p-5} so a new leader elects, authorizes p-0..p-2 to quiesce, and dismantles those obsolete seeds before shutdown.
			val postMigrateCmdClient = new commandSdm.ClusterCommandClient(ListSet.from(newElectorate))
			var postMigrateCmdDone = false
			commandSdm.sequencer.run {
				postMigrateCmdClient.submit(TestClientCommand(1, "elect-new-leader")).triggerHardy() { tr =>
					assert(tr.isSuccess, s"Post-migrate command failed: $tr")
					postMigrateCmdDone = true
				}
			}
			driver.runUntil(maxSteps = 15000, commandClients = Seq(commandSdm), adminClients = Seq(adminSdm), failureContext = s"old seeds did not dismantle (postMigrateCmdDone=$postMigrateCmdDone)") {
				postMigrateCmdDone && (0 to 2).forall(i => env.node(i).isDown)
			}
			postMigrateCmdClient.close()

			// Decommission {p-3, p-4, p-5} to Set.empty, then re-issue Set.empty (emulating lost-reply recovery after all active nodes quiesced while old seeds are dismantled).
			var shutdownOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				env.controlPlane.onReconfigurationProposed(Set.empty)
				adminClient.requestElectorateChange("shutdown-initial", Set.empty).triggerHardy()(tr => shutdownOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 20000, adminClients = Seq(adminSdm), failureContext = s"shutdown did not quiesce: $shutdownOutcome") {
				shutdownOutcome.isDefined && env.oracle.areAllNodesQuiesced
			}
			assert(shutdownOutcome.exists { case Success(ElectorateChangeOutcome.Changed(idx)) => idx > 0L; case _ => false }, s"Unexpected shutdown outcome: $shutdownOutcome")
			env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)

			var retryOutcome: Option[Try[ElectorateChangeOutcome[NodeId]]] = None
			adminSdm.sequencer.run {
				adminClient.requestElectorateChange("shutdown-lost-reply-recheck", Set.empty).triggerHardy()(tr => retryOutcome = Some(tr))
			}
			driver.runUntil(maxSteps = 4000, adminClients = Seq(adminSdm), failureContext = s"lost-reply recheck did not settle: $retryOutcome") {
				retryOutcome.isDefined
			}
			retryOutcome match {
				case Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(stopped))) =>
					assertEquals(stopped.toSet, newElectorate)
				case other =>
					fail(s"Expected AllKnownParticipantsStopped($newElectorate), got $other")
			}

			env.oracle.checkLogMatching()
			env.runAllNodesUntilIdle()
			env.oracle.checkNoResourceLeaks()
			adminClient.close()
		}
	}
}
