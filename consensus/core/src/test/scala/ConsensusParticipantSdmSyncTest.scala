package readren.consensus

import ClusterAdminClientSdm.ElectorateChangeOutcome
import ConsensusParticipantSdm.*
import env.*
import protocol.*

import munit.ScalaCheckSuite
import org.scalacheck.Test.Parameters
import org.scalacheck.{Gen, Prop}
import readren.common.ScribeConfig
import scribe.message.LoggableMessage
import scribe.modify.LogModifier
import scribe.output.TextOutput
import scribe.throwable.TraceLoggableMessage
import scribe.{Level, LogRecord, Priority}

import java.nio.channels.ClosedChannelException
import java.util.concurrent.TimeoutException
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.util.{Failure, Random, Success, Try}

object ConsensusParticipantSdmSyncTest {
	final val MAX_PERMIT_QUIESCENCE_RETRIES: Int = 9

	/** Minimum per-attempt timeout in virtual steps for administrative electorate-change RPCs. */
	private final val MinimumAdminAttemptTimeoutSteps: Int = 150

	/** Minimum initial backoff delay in virtual steps after an exhausted administrative candidate round. */
	private final val MinimumAdminBackoffBaseSteps: Int = 5

	/** Multiplier per cluster node determining initial retry-round backoff delays. */
	private final val BackoffBaseStepsPerNode: Int = 2

	/** Minimum upper cap in virtual steps for exponential administrative retry-round backoff delays. */
	private final val MinimumAdminBackoffMaximumSteps: Int = 40

	/** Divisor applied to the maximum partition epoch duration when capping exponential client retry backoff delays. */
	private final val PartitionEpochBackoffCapDivisor: Int = 4

	/** Minimum end-to-end virtual-step deadline budget allotted to each administrative reconfiguration request. */
	private final val MinimumAdminRequestDeadlineSteps: Int = 6000

	/** Minimum number of partition-plus-healed flight cycles included in each administrative request deadline. */
	private final val MinimumAdminDeadlineCycles: Int = 8

	/** Divisor converting `maxRetries` into administrative deadline cycles. */
	private final val AdminRetriesPerDeadlineCycle: Int = 3

	/** Fraction of a client request's total deadline budget past which active network partitions heal or disarm. */
	private final val PartitionPressureDeadlineFraction: Double = 0.5

	/** Minimum per-attempt timeout in virtual steps for linearizable client command RPCs. */
	private final val MinimumCommandAttemptTimeoutSteps: Int = 120

	/** Minimum initial backoff delay in virtual steps after an exhausted command candidate round. */
	private final val MinimumCommandBackoffBaseSteps: Int = 4

	/** Minimum upper cap in virtual steps for exponential command retry-round backoff delays. */
	private final val MinimumCommandBackoffMaximumSteps: Int = 32

	/** Minimum end-to-end virtual-step deadline budget allotted to each client command submission. */
	private final val MinimumCommandRequestDeadlineSteps: Int = 4000

	/** Minimum number of partition-plus-healed flight cycles included in each command deadline. */
	private final val MinimumCommandDeadlineCycles: Int = 8

	/** Divisor converting `maxRetries` into command deadline cycles. */
	private final val CommandRetriesPerDeadlineCycle: Int = 3

	/** Minimum number of concurrent client instances created per simulation run. */
	private final val MinimumClientPoolSize: Int = 3

	/** Exclusive upper bound on randomized additional clients beyond [[MinimumClientPoolSize]]. */
	private final val ClientPoolSizeVariance: Int = 2

	/** Minimum concurrent in-flight command pipeline depth per client instance. */
	private final val MinimumPipelineWindow: Int = 2

	/** Exclusive upper bound on randomized additional pipeline depth beyond [[MinimumPipelineWindow]]. */
	private final val PipelineWindowVariance: Int = 3
}

/** A synchronous, discrete-event invariant verification test suite for [[ConsensusParticipantSdm]],
 * backed by [[ConsensusEnvironment]].
 *
 * Replaces the multi-threaded cooperative scheduler and asynchronous network simulation
 * with a deterministic, single-threaded simulation loop using [[StepDoer]].
 */
class ConsensusParticipantSdmSyncTest extends ScalaCheckSuite {

	import ConsensusParticipantSdmSyncTest.*

	ScribeConfig.init(deleteLogFilesOnLaunch = true, modifiers = List(new LogModifier {
		override def id: String = "simulated-failures-filter"

		override def priority: Priority = Priority.Normal

		private def isSimulatedFailure(throwable: Throwable): Boolean = {
			val msg = throwable.getMessage
			msg != null && (
				msg.startsWith("Net: simulated failure") ||
					msg.startsWith("Net: target node is down") ||
					msg.startsWith("Network packet") ||
					msg.startsWith("Node ")
				)
		}

		override def apply(record: LogRecord): Option[LogRecord] = {
			if true then {
				val mappedMessages: List[scribe.message.LoggableMessage] = record.messages.map {
					case TraceLoggableMessage(throwable) if isSimulatedFailure(throwable) => LoggableMessage[String](TextOutput.apply)(throwable.getMessage)
					case x => x
				}
				Some(record.copy(messages = mappedMessages))
			} else {
				val filteredMessages = record.messages.filterNot {
					case TraceLoggableMessage(throwable) if isSimulatedFailure(throwable) => true
					case _ => false
				}
				if filteredMessages.size < record.messages.size then Some(record.copy(messages = filteredMessages)) else Some(record)
			}
		}

		override def withId(id: String): LogModifier = this
	}))

	override def scalaCheckTestParameters: Parameters = super.scalaCheckTestParameters.withMinSuccessfulTests(10000)

	/** Randomizable configuration parameters controlling participant behavior, compaction, pipelining, and asynchronous local I/O probabilities. */
	private case class NodeConfig(
		remembersLastAppliedCommandIndex: Boolean,
		logCompactionThreshold: Int,
		maxInFlightAppendsPerPeer: Int,
		logRetentionAfterSnapshot: Int,
		asyncStorageProbability: Float,
		asyncStateMachineProbability: Float
	)

	/** Generates randomized [[NodeConfig]] combinations covering synchronous, mixed probabilistic, and fully asynchronous local I/O modes. */
	private val genNodeConfig: Gen[NodeConfig] = for {
		remembersLastAppliedCommandIndex <- Gen.oneOf(true, false)
		logCompactionThreshold <- Gen.oneOf(3, 5)
		maxInFlightAppendsPerPeer <- Gen.oneOf(1, 2, 9)
		logRetentionAfterSnapshot <- Gen.oneOf(0, 1, 3)
		asyncStorageProbability <- Gen.oneOf(0.0f, 0.25f, 0.5f, 0.75f, 1.0f)
		asyncStateMachineProbability <- Gen.oneOf(0.0f, 0.25f, 0.5f, 0.75f, 1.0f)
	} yield NodeConfig(
		remembersLastAppliedCommandIndex,
		logCompactionThreshold,
		maxInFlightAppendsPerPeer,
		logRetentionAfterSnapshot,
		asyncStorageProbability,
		asyncStateMachineProbability
	)

	/** Fault mode applied to inter-node channels during an active network partition. */
	private enum PartitionFaultMode {
		case Drop
		case Buffer
	}

	/** Denominator basis for percentage probability evaluations. */
	private val PercentageBasis: Int = 100

	/** Drives a discrete-event simulation of the consensus cluster using [[ConsensusEnvironment]].\
	 * Interleaves node execution, asynchronous storage and state machine completions, pseudorandom packet delivery and drops, virtual time advancement, client command submission and retries, dynamic electorate noise, and network partitions.
	 * @param clusterSize total number of nodes participating in the simulation cluster.
	 * @param initialConfigMask bitmask indicating which node indices belong to the initial seed electorate.
	 * @param randomnessSeed seed value for deterministic pseudorandom number generation.
	 * @param startWithHighestPriorityParticipant true to target p-0 initially; false to target the highest node index.
	 * @param numberOfCommandsToSend total number of client commands to submit before initiating graceful shutdown.
	 * @param requestFailurePercentage integer percentage [0, 100] of outbound RPC request packets to drop.
	 * @param responseFailurePercentage integer percentage [0, 100] of outbound RPC response packets to drop.
	 * @param electorateChangeProbability probability per commit event of scheduling a dynamic noise electorate change.
	 * @param maxRetries retry budget for client commands and graceful shutdown before asserting non-progress.
	 * @param remembersLastAppliedCommandIndex whether participants persist their last applied command index.
	 * @param logCompactionThreshold log size threshold triggering background log compaction and snapshotting.
	 * @param maxInFlightAppendsPerPeer maximum concurrent unacknowledged append RPCs permitted per follower pipeline.
	 * @param logRetentionAfterSnapshot number of historical log entries retained behind snapshot compaction boundaries.
	 * @param computeDomainProbability relative weight determining Compute vs. Network arbitration when Local I/O is idle, and Compute / Local I/O weighting against Network when Local I/O operations are pending.
	 * @param ticksPerNodeCycle virtual time ticks deducted per compute node execution step.
	 * @param asymmetricSplitProbability probability of asymmetric channel cuts during network partitions.
	 * @param bufferPartitionProbability probability of buffering rather than dropping packets during partitions.
	 * @param maxPartitionWakeUps leader wake-up count threshold triggering early partition healing.
	 * @param partitionBaseStepsPerChannel base simulation steps per channel defining the partition epoch duration.
	 * @param healedBaseStepsPerChannel base simulation steps per channel defining the healed network epoch duration.
	 * @param emaSmoothingDecay decay factor for updating the exponential moving average of commit intervals.
	 * @param retiringParticipantMaxRetries retry quota for unreachable retirees before decommissioning under empty electorate.
	 * @param scribeLevel minimum Scribe logging level active during the simulation.
	 * @param maxPermitQuiescenceRetries maximum retries permitted while authorizing quiescence.
	 * @param asyncStorageProbability probability in [0.0f, 1.0f] that each storage operation defers asynchronously via [[SimulatedStorageSubsystem]] using the simulation PRNG (short-circuits without drawing at 0.0f and 1.0f).
	 * @param asyncStateMachineProbability probability in [0.0f, 1.0f] that each state machine operation defers asynchronously via [[SimulatedStateMachineSubsystem]] using the simulation PRNG (short-circuits without drawing at 0.0f and 1.0f).
	 * @return total number of dynamic noise electorate changes injected throughout the simulation. */
	private def runSimulation(
		clusterSize: Int,
		initialConfigMask: IArray[Boolean],
		randomnessSeed: Long,
		startWithHighestPriorityParticipant: Boolean,
		numberOfCommandsToSend: Int,
		requestFailurePercentage: Int,
		responseFailurePercentage: Int,
		electorateChangeProbability: Float,
		maxRetries: Int,
		remembersLastAppliedCommandIndex: Boolean,
		logCompactionThreshold: Int,
		maxInFlightAppendsPerPeer: Int,
		logRetentionAfterSnapshot: Int,
		computeDomainProbability: Float,
		ticksPerNodeCycle: Int,
		asymmetricSplitProbability: Float,
		bufferPartitionProbability: Float,
		maxPartitionWakeUps: Int,
		partitionBaseStepsPerChannel: Int,
		healedBaseStepsPerChannel: Int,
		emaSmoothingDecay: Double,
		retiringParticipantMaxRetries: Int,
		scribeLevel: Level,
		maxPermitQuiescenceRetries: Int = MAX_PERMIT_QUIESCENCE_RETRIES,
		asyncStorageProbability: Float = 0.0f,
		asyncStateMachineProbability: Float = 0.0f
	): Int = {
		scribe.Logger.root.withMinimumLevel(scribeLevel).replace()
		scribe.info(s"\n----------------\nBegin: clusterSize=$clusterSize, initialConfig=${initialConfigMask.mkString("[", ", ", "]")}, randomnessSeed=$randomnessSeed, startWithHighestPriorityParticipant=$startWithHighestPriorityParticipant, numberOfCommandsToSend=$numberOfCommandsToSend, requestFailurePercentage=$requestFailurePercentage, responseFailurePercentage=$responseFailurePercentage, electorateChangeProbability=$electorateChangeProbability, maxRetries=$maxRetries, remembersLastAppliedCommandIndex=$remembersLastAppliedCommandIndex, logCompactionThreshold=$logCompactionThreshold, maxInFlightAppendsPerPeer=$maxInFlightAppendsPerPeer, logRetentionAfterSnapshot=$logRetentionAfterSnapshot, computeDomainProbability=$computeDomainProbability, ticksPerNodeCycle=$ticksPerNodeCycle, asymmetricSplitProbability=$asymmetricSplitProbability, bufferPartitionProbability=$bufferPartitionProbability, maxPartitionWakeUps=$maxPartitionWakeUps, partitionBaseStepsPerChannel=$partitionBaseStepsPerChannel, healedBaseStepsPerChannel=$healedBaseStepsPerChannel, emaSmoothingDecay=$emaSmoothingDecay, retiringParticipantMaxRetries=$retiringParticipantMaxRetries, asyncStorageProbability=$asyncStorageProbability, asyncStateMachineProbability=$asyncStateMachineProbability, scribeLevel=$scribeLevel\n($clusterSize, IArray(${initialConfigMask.mkString(", ")}), ${randomnessSeed}L, $startWithHighestPriorityParticipant, $numberOfCommandsToSend, $requestFailurePercentage, $responseFailurePercentage, ${electorateChangeProbability}f, $maxRetries, $remembersLastAppliedCommandIndex, $logCompactionThreshold, $maxInFlightAppendsPerPeer, $logRetentionAfterSnapshot, ${computeDomainProbability}f, $ticksPerNodeCycle, ${asymmetricSplitProbability}f, ${bufferPartitionProbability}f, $maxPartitionWakeUps, $partitionBaseStepsPerChannel, $healedBaseStepsPerChannel, $emaSmoothingDecay, $retiringParticipantMaxRetries, ${asyncStorageProbability}f, ${asyncStateMachineProbability}f),")
		val testCompletionHeader = "**** TEST COMPLETED! **** Stopping the Net. Result:"
		var closingClients: Boolean = false
		var closeClientsOnExit: () => Unit = () => ()
		try {
			val random = new Random(randomnessSeed)
			val initialSeedSet: Set[NodeId] = (0 until clusterSize).filter(initialConfigMask).map(i => NodeId(s"p-$i")).toSet
			val initialSeeds: Set[NodeId] = if initialSeedSet.isEmpty then Set(NodeId("p-0")) else initialSeedSet
			val nodeMaxRecursionDepth: Int = random.between(2, 9)

			// Short-circuit 0.0f and 1.0f before consulting `random` so synchronous baselines and regression seeds preserve exact RNG parity.
			val localIoPolicy = new LocalIoPolicy {
				override def shouldDeferStorage(nodeId: NodeId): Boolean =
					asyncStorageProbability >= 1.0f || (asyncStorageProbability > 0.0f && random.nextFloat() < asyncStorageProbability)

				override def shouldDeferStateMachine(nodeId: NodeId): Boolean =
					asyncStateMachineProbability >= 1.0f || (asyncStateMachineProbability > 0.0f && random.nextFloat() < asyncStateMachineProbability)
			}

			val env = new ConsensusEnvironment(
				clusterSize = clusterSize,
				initialSeedParticipants = Some(initialSeeds),
				maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
				logCompactionThreshold = logCompactionThreshold,
				initialRetiringParticipantMaxRetries = retiringParticipantMaxRetries,
				initialLogRetentionAfterSnapshot = logRetentionAfterSnapshot,
				remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
				maxPermitQuiescenceRetries = maxPermitQuiescenceRetries,
				nodeMaxRecursionDepth = nodeMaxRecursionDepth,
				localIoPolicy = localIoPolicy
			)


			env.network.rpcLifecycleListener = Some(new RpcLifecycleListener {
				private def formatRpc(rpc: ConsensusRpc): String = rpc match {
					case ConsensusRpc.HowAreYou(inquirerInfo) =>
						s"HowAreYou(inquirerInfo=$inquirerInfo)"
					case ConsensusRpc.RequestBallot(inquirerId, inquirerInfo) =>
						s"RequestBallot(inquirerId=$inquirerId, inquirerInfo=$inquirerInfo)"
					case ConsensusRpc.AppendRecords(inquirerTerm, prevLogIndex, prevLogTerm, batch, leaderCommit, termAtLeaderCommit) =>
						val recordsStr = batch.mkString("[", ", ", "]")
						s"AppendRecords(inquirerTerm:$inquirerTerm, previousLogIndex:$prevLogIndex, previousLogTerm:$prevLogTerm, records:$recordsStr, leaderCommit:$leaderCommit, termAtLeaderCommit:$termAtLeaderCommit)"
					case ConsensusRpc.InstallSnapshot(inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit) =>
						val recordsStr = batch.mkString("[", ", ", "]")
						s"InstallSnapshot(inquirerTerm:$inquirerTerm, snapshot:$snapshot, records:$recordsStr, leaderCommit:$leaderCommit, termAtLeaderCommit:$termAtLeaderCommit)"
					case ConsensusRpc.PermitQuiescence(indexOfGrantedSec) =>
						s"PermitQuiescence(indexOfGrantedSec=$indexOfGrantedSec)"
				}

				override def onRpcEnqueued(req: RequestPacket, travelingCount: Int): Unit = {
					val senderRole = env.nodeRole(req.source)
					scribe.trace(s"${req.source} >- ${req.destination}: (${req.id}):${formatRpc(req.rpc)}, sent as $senderRole, $travelingCount messages on the way")
				}

				override def onRpcDelivering(req: RequestPacket, travelingCount: Int): Unit = {
					scribe.trace(s"${req.source} -> ${req.destination}: (${req.id}):${formatRpc(req.rpc)}, $travelingCount messages are traveling.")
				}

				override def onRpcCompleted(req: RequestPacket, outcome: Try[Any], travelingCount: Int): Unit = {
					val replierRole = env.nodeRole(req.destination)
					val resStr = outcome match {
						case Success(res) => s"`$res`"
						case Failure(e) => s"Failure($e)"
					}
					scribe.trace(s"${req.source} -< ${req.destination}: (${req.id}):${formatRpc(req.rpc)} returned $resStr as $replierRole, $travelingCount messages are traveling.")
				}

				override def onResponseDelivered(resp: ResponsePacket, travelingCount: Int): Unit = {
					scribe.trace(s"${resp.destination} <- ${resp.source}: (${resp.correlationRequestId}):${resp.response}, $travelingCount messages on the way")
				}
			})

			// Start initial seed participants
			env.startAllNodes()
			env.runAllNodesUntilIdle()

			// --- Simulation Derived Metrics & Timing Bounds ---
			/** Maximum duration in simulation steps of an active network partition. */
			val maxPartitionSteps: Int = (clusterSize * (clusterSize - 1) * partitionBaseStepsPerChannel).max(1)

			/** Target duration in simulation steps of a healed network connectivity epoch. */
			val healedEpochStepsTarget: Int = (clusterSize * (clusterSize - 1) * healedBaseStepsPerChannel).max(1)

			/** Timeout threshold for in-flight client commands and electorate changes, spanning a partition and healed cycle. */
			val maxInFlightSteps: Int = maxPartitionSteps + healedEpochStepsTarget

			/** Maximum graceful shutdown attempts before asserting failure. */
			val maxShutdownAttempts: Int = maxRetries

			/** Virtual steps to wait before re-submitting graceful shutdown after a conflicting in-progress electorate change is reported. */
			val shutdownConflictBackoffSteps: Int = clusterSize * ticksPerNodeCycle

			// Each deferred storage or state-machine op adds a Local I/O completion step plus a Compute continuation step on the node's StepDoer.
			val localIoBudgetMultiplier: Int = 1 + (if asyncStorageProbability > 0.0f then 2 else 0) + (if asyncStateMachineProbability > 0.0f then 2 else 0)

			/** Workload-scaled total simulation step budget bounding the main execution loop. */
			val maxTotalSteps: Int = (((numberOfCommandsToSend * maxRetries) + (maxShutdownAttempts * clusterSize)) * (maxPartitionSteps + healedEpochStepsTarget) / clusterSize) * localIoBudgetMultiplier

			/** Initial estimate for the exponential moving average of elapsed steps between consecutive commits. */
			val initialEmaStepsBetweenCommits: Double = (clusterSize + 1).toDouble * 4.0

			/** Weight applied to new commit interval delta samples in the exponential moving average calculation. */
			val emaSmoothingWeight: Double = 1.0 - emaSmoothingDecay

			/** Upper bound on commit interval delta samples to prevent partition stalls from distorting the moving average. */
			val maxEmaDeltaCap: Int = (maxPartitionSteps / 4).max(50)

			// --- Reconfiguration Coordination and Client State ---
			/** Seed participant pool ordered according to [[startWithHighestPriorityParticipant]] so initial unhinted client probes target the intended endpoint. */
			val orderedSeedParticipants: ListSet[NodeId] =
				if startWithHighestPriorityParticipant then ListSet.from(initialSeeds.toSeq.sorted)
				else ListSet.from(initialSeeds.toSeq.sorted.reverse)

			val adminAttemptTimeoutSteps: Int = math.max(MinimumAdminAttemptTimeoutSteps, maxInFlightSteps) * localIoBudgetMultiplier
			val adminBackoffBaseSteps: Int = math.max(MinimumAdminBackoffBaseSteps, clusterSize * BackoffBaseStepsPerNode)
			val adminBackoffMaximumSteps: Int = math.max(MinimumAdminBackoffMaximumSteps, maxPartitionSteps / PartitionEpochBackoffCapDivisor)
			val adminRequestDeadlineSteps: Int = math.max(MinimumAdminRequestDeadlineSteps, maxInFlightSteps * math.max(MinimumAdminDeadlineCycles, maxRetries / AdminRetriesPerDeadlineCycle)) * localIoBudgetMultiplier

			val adminSdm = new EnvClusterAdminClientSdm(
				env = env,
				tag = "sync-admin",
				backoffBaseSteps = adminBackoffBaseSteps,
				backoffMaxSteps = adminBackoffMaximumSteps,
				attemptTimeoutSteps = adminAttemptTimeoutSteps,
				requestDeadlineSteps = adminRequestDeadlineSteps
			)
			val adminClient = new adminSdm.ClusterAdminClient(orderedSeedParticipants)

			val commandAttemptTimeoutSteps: Int = math.max(MinimumCommandAttemptTimeoutSteps, maxInFlightSteps) * localIoBudgetMultiplier
			val commandBackoffBaseSteps: Int = math.max(MinimumCommandBackoffBaseSteps, clusterSize * BackoffBaseStepsPerNode)
			val commandBackoffMaximumSteps: Int = math.max(MinimumCommandBackoffMaximumSteps, maxPartitionSteps / PartitionEpochBackoffCapDivisor)
			val commandRequestDeadlineSteps: Int = math.max(MinimumCommandRequestDeadlineSteps, maxInFlightSteps * math.max(MinimumCommandDeadlineCycles, maxRetries / CommandRetriesPerDeadlineCycle)) * localIoBudgetMultiplier

			val commandSdm = new EnvClusterCommandClientSdm(
				env = env,
				tag = "sync-command",
				backoffBaseSteps = commandBackoffBaseSteps,
				backoffMaxSteps = commandBackoffMaximumSteps,
				attemptTimeoutSteps = commandAttemptTimeoutSteps,
				requestDeadlineSteps = commandRequestDeadlineSteps
			)

			/** Randomized pool of production [[ClusterCommandClientSdm.ClusterCommandClient]] instances driving concurrent command submissions and pipelining. */
			val clientPoolSize: Int = MinimumClientPoolSize + random.nextInt(ClientPoolSizeVariance)
			val pipelineWindows: IArray[Int] = IArray.fill(clientPoolSize)(MinimumPipelineWindow + random.nextInt(PipelineWindowVariance))
			val commandClients: IArray[commandSdm.ClusterCommandClient] = IArray.tabulate(clientPoolSize)(_ => new commandSdm.ClusterCommandClient(orderedSeedParticipants))

			val nextSerialToSubmit: Array[Int] = Array.fill(clientPoolSize)(1)
			val inFlightCount: Array[Int] = Array.fill(clientPoolSize)(0)
			val completedCount: Array[Int] = Array.fill(clientPoolSize)(0)
			var commandClientsClosed: Boolean = false
			var commandFailure: Option[Throwable] = None

			closeClientsOnExit = () => {
				if !commandClientsClosed then {
					commandClientsClosed = true
					commandClients.foreach(_.close())
				}
				commandSdm.sequencer.walk()
				adminClient.close()
				adminSdm.sequencer.walk()
			}

			val baseCommandsPerClient: Int = numberOfCommandsToSend / clientPoolSize
			val extraCommands: Int = numberOfCommandsToSend % clientPoolSize
			val targetCommandsPerClient: IArray[Int] = IArray.tabulate(clientPoolSize) { i =>
				baseCommandsPerClient + (if i < extraCommands then 1 else 0)
			}

			/** Elapsed discrete simulation step counter. */
			var totalSteps: Int = 0

			def pumpClients(): Unit = {
				if !commandClientsClosed then {
					var needsPump = false
					var idx = 0
					while idx < clientPoolSize && !needsPump do {
						if inFlightCount(idx) < pipelineWindows(idx) && nextSerialToSubmit(idx) <= targetCommandsPerClient(idx) then needsPump = true
						idx += 1
					}
					if needsPump then {
						commandSdm.sequencer.run {
							for i <- commandClients.indices do {
								val clientId = s"c-$i"
								val client = commandClients(i)
								while inFlightCount(i) < pipelineWindows(i) && nextSerialToSubmit(i) <= targetCommandsPerClient(i) do {
									val serial = nextSerialToSubmit(i)
									nextSerialToSubmit(i) += 1
									inFlightCount(i) += 1
									client.submit(TestClientCommand(serial, clientId)).triggerCallbacks()(
										processed => {
											assert(processed.content == serial, s"Client $clientId expected serial $serial, got ${processed.content}")
											inFlightCount(i) -= 1
											completedCount(i) += 1
										},
										{
											case _: ClosedChannelException if closingClients =>
												inFlightCount(i) -= 1
											case err =>
												inFlightCount(i) -= 1
												if commandFailure.isEmpty then {
													val nodeDiag = env.allNodes.map { n =>
														val sOps = env.storage.pendingOperationIdsFor(n.myId).size
														val mOps = env.stateMachine.pendingOperationsFor(n.myId).size
														val wUps = env.clock.pendingWakeUpsFor(n.myId).size
														s"${n.myId}(role=${env.nodeRole(n.myId)},firstEmpty=${n.storage.savedMemory.firstEmptyRecordIndex},offset=${n.storage.savedMemory.logBufferOffset},applied=${n.machine.highestAppliedCommandIndex},sOps=$sOps,mOps=$mOps,wUps=$wUps,hasDoer=${n.stepDoer.hasPendingTasks})"
													}.mkString("; ")
													commandFailure = Some(new AssertionError(s"Client $clientId command $serial failed (leaderHint=${client.currentLeaderHint}, backoffRounds=${commandSdm.maxActiveBackoffRounds}, presumedActive=${env.controlPlane.presumedActiveParticipants}, nonQuiesced=[${env.oracle.formatNonQuiescedNodesDiagnostic}], totalSteps=$totalSteps, pendingPackets=${env.network.pendingPackets.size}, nodes=[$nodeDiag]): $err", err))
												}
										}
									)
								}
							}
						}
					}
				}
			}

			/** Injects dynamic electorate changes triggered by commit advancements. */
			object ElectorateNoise {
				/** Total steps recorded at the most recent commit watermark advancement. */
				var lastCommitStep: Int = 0
				/** Highest committed record index observed on the cluster environment. */
				var lastCommittedIndex: Long = 0L
				/** Exponential moving average of elapsed steps between consecutive commits. */
				var emaStepsBetweenCommits: Double = initialEmaStepsBetweenCommits
				/** Scheduled simulation step for submitting the next noise electorate change. */
				var scheduledElectorateChangeStep: Option[Int] = None
				/** Total count of noise electorate changes injected throughout the simulation. */
				var noiseElectorateChangesCount: Int = 0
				/** True while a noise-triggered reconfiguration request is awaiting resolution from [[adminClient]]. */
				var activeNoiseRequest: Boolean = false

				/** Observes commit index progression, schedules noise events, and injects configuration changes. */
				def inject(): Unit = {
					val currentMaxCommitted = env.oracle.highestCommittedRecordIndex
					if currentMaxCommitted > lastCommittedIndex then {
						val deltaSteps = totalSteps - lastCommitStep
						lastCommitStep = totalSteps
						lastCommittedIndex = currentMaxCommitted
						emaStepsBetweenCommits = emaSmoothingDecay * emaStepsBetweenCommits + emaSmoothingWeight * math.min(deltaSteps, maxEmaDeltaCap)

						if electorateChangeProbability > 0.0f && scheduledElectorateChangeStep.isEmpty && !activeNoiseRequest then {
							if random.nextFloat() < electorateChangeProbability then {
								val delay = math.max(1, (random.nextFloat() * emaStepsBetweenCommits).toInt)
								scheduledElectorateChangeStep = Some(totalSteps + delay)
							}
						}
					}

					if scheduledElectorateChangeStep.exists(totalSteps >= _) then {
						scheduledElectorateChangeStep = None
						if !activeNoiseRequest then {
							val activeCandidates = env.controlPlane.presumedActiveParticipants.toSeq.sorted
							if activeCandidates.nonEmpty then {
								val newMask = Array.fill(activeCandidates.size)(random.nextBoolean())
								if !newMask.contains(true) then newMask(random.nextInt(activeCandidates.size)) = true
								val desiredParticipants = activeCandidates.indices.filter(newMask).map(activeCandidates).toSet
								if desiredParticipants != env.controlPlane.presumedActiveParticipants then {
									noiseElectorateChangesCount += 1
									val requestId = s"noise-$noiseElectorateChangesCount"
									activeNoiseRequest = true
									adminSdm.sequencer.run {
										env.controlPlane.onReconfigurationProposed(desiredParticipants)
										adminClient.requestElectorateChange(requestId, desiredParticipants).triggerCallbacks()(
											{
												case ElectorateChangeOutcome.Changed(electorateIndex) =>
													assert(electorateIndex > 0L, s"Expected positive electorateIndex for $requestId, got $electorateIndex")
													env.controlPlane.onReconfigurationTerminal(desiredParticipants, isSuccessful = true)
													activeNoiseRequest = false
												case ElectorateChangeOutcome.AlreadyChanged(electorateIndex) =>
													assert(electorateIndex > 0L, s"Expected positive electorateIndex for $requestId, got $electorateIndex")
													env.controlPlane.onReconfigurationTerminal(desiredParticipants, isSuccessful = true)
													activeNoiseRequest = false
												case _: ElectorateChangeOutcome.ConflictingChangeInProgress[?] =>
													env.controlPlane.onReconfigurationTerminal(desiredParticipants, isSuccessful = false)
													activeNoiseRequest = false
												case ElectorateChangeOutcome.AllKnownParticipantsStopped(stopped) =>
													throw new AssertionError(s"Unexpected AllKnownParticipantsStopped($stopped) during ElectorateNoise $requestId targeting $desiredParticipants (presumedActive=${env.controlPlane.presumedActiveParticipants})")
											},
											{
												case _: TimeoutException =>
													env.controlPlane.onReconfigurationTerminal(desiredParticipants, isSuccessful = false)
													activeNoiseRequest = false
												case _: ClosedChannelException if closingClients =>
													activeNoiseRequest = false
												case err =>
													throw new AssertionError(s"Unexpected ElectorateNoise failure for $requestId targeting $desiredParticipants: $err", err)
											}
										)
									}
								}
							}
						}
					}
				}
			}

			/** Drives cluster graceful shutdown by proposing an empty electorate and tracking quiescence retries under network faults. */
			object GracefulShutdown {
				/** True once the single graceful-shutdown empty-electorate request has been submitted to [[adminClient]]. */
				var shutdownSubmitted: Boolean = false
				/** True once an electorate change reducing participants to empty is committed or reconciled across all active participants. */
				var shutdownCommitted: Boolean = false
				/** Captures any fatal failure returned asynchronously by the graceful-shutdown request. */
				var shutdownFailure: Option[Throwable] = None
				/** Highest quiescence authorization retries observed across all nodes during post-commit shutdown. */
				var maxQuiescenceRetriesObserved: Int = 0
				/** Highest unreachable retiree replication retries observed across all nodes during post-commit shutdown. */
				var maxUnreachableRetriesObserved: Int = 0
				/** Number of times graceful shutdown was rejected due to a conflicting in-progress electorate change. */
				var shutdownConflictRetries: Int = 0
				/** Remaining virtual steps to wait before re-submitting graceful shutdown after a conflicting in-progress change. */
				var shutdownConflictBackoffRemaining: Int = 0

				/** Drives graceful shutdown requests until all nodes are unseated and quiesced. */
				def drive(): Unit = {
					ElectorateNoise.scheduledElectorateChangeStep = None

					shutdownFailure.foreach(err => throw err)

					if shutdownCommitted then {
						for w <- env.clock.pendingWakeUps do {
							if w.reason == WakeUpReason.QuiescenceAuthorizationRetry && w.wakeupsDone > maxQuiescenceRetriesObserved then {
								maxQuiescenceRetriesObserved = w.wakeupsDone
							} else if w.reason == WakeUpReason.UnreachableFollowersRetry && w.wakeupsDone > maxUnreachableRetriesObserved then {
								maxUnreachableRetriesObserved = w.wakeupsDone
							}
						}
					}

					val shouldDisarm = if !shutdownCommitted then {
						(shutdownSubmitted && adminSdm.hasActiveRequestPastDeadlineFraction(PartitionPressureDeadlineFraction)) ||
							shutdownConflictRetries >= math.max(1, (maxShutdownAttempts * PartitionPressureDeadlineFraction).toInt)
					} else {
						maxQuiescenceRetriesObserved >= math.max(1, maxPermitQuiescenceRetries / 2) ||
							maxUnreachableRetriesObserved >= math.max(1, env.retiringParticipantMaxRetries / 2)
					}

					if shouldDisarm && !NetworkPartitions.partitionsPermanentlyDisarmed then {
						NetworkPartitions.disarmAndHeal()
					}
					if shutdownConflictBackoffRemaining > 0 then {
						shutdownConflictBackoffRemaining -= 1
					} else if !shutdownCommitted && !shutdownSubmitted && !ElectorateNoise.activeNoiseRequest then {
						shutdownSubmitted = true
						adminSdm.sequencer.run {
							env.controlPlane.onReconfigurationProposed(Set.empty)
							adminClient.requestElectorateChange("graceful-shutdown", Set.empty).triggerCallbacks()(
								{
									case ElectorateChangeOutcome.Changed(electorateIndex) =>
										assert(electorateIndex > 0L, s"Expected positive electorateIndex for graceful-shutdown, got $electorateIndex")
										shutdownCommitted = true
										env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)
									case ElectorateChangeOutcome.AlreadyChanged(electorateIndex) =>
										assert(electorateIndex > 0L, s"Expected positive electorateIndex for graceful-shutdown, got $electorateIndex")
										shutdownCommitted = true
										env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)
									case ElectorateChangeOutcome.AllKnownParticipantsStopped(stopped) =>
										val presumedActive = env.controlPlane.presumedActiveParticipants
										if presumedActive.subsetOf(stopped) then {
											shutdownCommitted = true
											env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = true)
										} else {
											shutdownFailure = Some(new AssertionError(s"GracefulShutdown received AllKnownParticipantsStopped($stopped), which does not cover presumedActiveParticipants=$presumedActive"))
										}
									case conflict: ElectorateChangeOutcome.ConflictingChangeInProgress[?] =>
										env.controlPlane.onReconfigurationTerminal(Set.empty, isSuccessful = false)
										shutdownSubmitted = false
										shutdownConflictRetries += 1
										if shutdownConflictRetries > maxShutdownAttempts then {
											shutdownFailure = Some(new AssertionError(s"GracefulShutdown exceeded maxShutdownAttempts ($maxShutdownAttempts) due to persistent conflict $conflict (leaderHint=${adminClient.currentLeaderHint})"))
										} else {
											shutdownConflictBackoffRemaining = shutdownConflictBackoffSteps
										}
								},
								{
									case _: ClosedChannelException if closingClients => ()
									case err =>
										shutdownFailure = Some(new AssertionError(s"Cluster failed to gracefully shut down (leaderHint=${adminClient.currentLeaderHint}, backoffRounds=${adminSdm.maxActiveBackoffRounds}): $err", err))
								}
							)
						}
					}
				}
			}

			/** Injects network partitions, bipartite channel severing, and alternating healed epochs. */
			object NetworkPartitions {
				/** True while an active network partition is in effect; false during healed epochs. */
				var isPartitionActive: Boolean = false
				/** Active fault mode determining whether severed channels drop or buffer packets. */
				var currentFaultMode: PartitionFaultMode = PartitionFaultMode.Drop
				/** Directed channel pairs severed by the current partition topology. */
				val severedChannels: mutable.Set[(NodeId, NodeId)] = mutable.Set.empty
				/** Elapsed steps within the current partition or healed epoch. */
				var partitionEpochSteps: Int = 0
				/** Target step threshold for transitioning between partitioned and healed states. */
				var targetEpochSteps: Int = healedEpochStepsTarget
				/** Leader wake-up retry count observed during the active partition epoch. */
				var leaderWakeUpsInPartition: Int = 0
				/** Flag indicating whether partitions are permanently disarmed during cluster shutdown. */
				var partitionsPermanentlyDisarmed: Boolean = false

				/** Restores full network connectivity and resets partition epoch timers. */
				def healPartition(): Unit = {
					isPartitionActive = false
					severedChannels.clear()
					leaderWakeUpsInPartition = 0
					partitionEpochSteps = 0
					targetEpochSteps = healedEpochStepsTarget
					scribe.trace(s"Partition healed. Next partition in $targetEpochSteps steps.")
				}

				/** Permanently disarms future network partitions and immediately heals any existing partition. */
				def disarmAndHeal(): Unit = {
					partitionsPermanentlyDisarmed = true
					if isPartitionActive then healPartition()
				}

				/** Partitions the cluster into two subsets with directed or bidirectional channel severance. */
				def startPartition(): Unit = {
					if !partitionsPermanentlyDisarmed && clusterSize >= 2 then {
						val mode = if random.nextFloat() < bufferPartitionProbability then PartitionFaultMode.Buffer else PartitionFaultMode.Drop
						val allNodeIds = (0 until clusterSize).map(i => NodeId(s"p-$i"))
						val mask = Array.fill(clusterSize)(random.nextBoolean())
						if !mask.contains(true) then mask(random.nextInt(clusterSize)) = true
						if !mask.contains(false) then mask(random.nextInt(clusterSize)) = false
						val (subsetA, subsetB) = allNodeIds.zip(mask).partition(_._2) match {
							case (a, b) => (a.map(_._1), b.map(_._1))
						}
						severedChannels.clear()
						val isAsymmetric = random.nextFloat() < asymmetricSplitProbability
						if isAsymmetric then {
							val aToB = random.nextBoolean()
							if aToB then {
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
						scribe.trace(s"Partition started: mode=$mode, asymmetric=$isAsymmetric, severedChannels=$severedChannels, maxSteps=$targetEpochSteps")
					}
				}

				/** Advances partition epoch tracking and transitions between partitioned and healed network connectivity. */
				def advanceEpoch(): Unit = {
					if !partitionsPermanentlyDisarmed then {
						partitionEpochSteps += 1
						if isPartitionActive then {
							if leaderWakeUpsInPartition >= maxPartitionWakeUps || partitionEpochSteps >= targetEpochSteps then {
								healPartition()
							}
						} else {
							if partitionEpochSteps >= targetEpochSteps then {
								startPartition()
							}
						}
					}
				}
			}

			/** Tracks and synchronizes scheduled node wake-up timers with the environment. */
			object WakeUpSynchronization {
				/** Map associating each node with its active wake-up tokens and remaining ticks. */
				val nodeTimers: mutable.Map[NodeId, mutable.Map[WakeUpTokenId, Int]] = mutable.Map.empty
				for n <- env.allNodes do nodeTimers(n.myId) = mutable.Map.empty

				/** Ingests pending wake-up registrations from the environment and purges cancelled tokens. */
				def synchronize(): Unit = {
					val currentWakeUps = env.clock.pendingWakeUps
					val activeTokenIds = currentWakeUps.map(_.tokenId).toSet
					for w <- currentWakeUps do {
						val timersForNode = nodeTimers.getOrElseUpdate(w.nodeId, mutable.Map.empty)
						if !timersForNode.contains(w.tokenId) then {
							val initialTicks = math.max(1, w.scheduledTime - env.clock.currentVirtualTime)
							timersForNode(w.tokenId) = initialTicks
						}
					}
					for (_, timers) <- nodeTimers do {
						timers.filterInPlace((id, _) => activeTokenIds.contains(id))
					}
				}
			}

			/** Fast-forwards virtual time when compute queues, Local I/O queues, and deliverable network channels are drained. */
			object QuiescenceFastForward {
				/** Evaluates idle system state and advances virtual time directly to the earliest pending timer expiration. */
				def advanceIfIdle(): Unit = {
					val activeChannels = if NetworkPartitions.isPartitionActive && NetworkPartitions.currentFaultMode == PartitionFaultMode.Buffer then {
						env.network.activeChannelKeys.filterNot(NetworkPartitions.severedChannels.contains)
					} else {
						env.network.activeChannelKeys
					}
					// Wait until pending storage and state machine operations also drain so virtual time does not expire timeouts ahead of deferred local I/O.
					if activeChannels.isEmpty && !commandSdm.sequencer.hasPendingTasks && !adminSdm.sequencer.hasPendingTasks && !env.allNodes.exists(_.stepDoer.hasPendingTasks) && !env.storage.hasPendingOperations && !env.stateMachine.hasPendingOperations then {
						val allActiveTimerEntries = for {
							(nodeId, timers) <- WakeUpSynchronization.nodeTimers
							(tokenId, remaining) <- timers
						} yield (nodeId, tokenId, remaining)

						if allActiveTimerEntries.nonEmpty then {
							val minRemaining = allActiveTimerEntries.map(_._3).min
							val expired = env.clock.advanceTime(minRemaining)
							if NetworkPartitions.isPartitionActive then {
								NetworkPartitions.leaderWakeUpsInPartition += expired.count(w =>
									w.reason == WakeUpReason.UnreachableFollowersRetry ||
										w.reason == WakeUpReason.QuiescenceAuthorizationRetry ||
										w.reason == WakeUpReason.RetirementDriveRetry
								)
							}
							for (_, timers) <- WakeUpSynchronization.nodeTimers do {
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
			}

			/** Dedicated adversarial channel picker driving temporally correlated drift and semantic packet weighting. */
			val adversarialPicker = new AdversarialPacketPicker(env, random)

			/** Arbitrates Compute, Local I/O, and Network execution domains and dispatches discrete event steps with adversarial traffic shaping. */
			object DiscreteStepDispatcher {
				/** Executes one discrete simulation step by arbitrating between node task execution, asynchronous storage/state-machine completions, and packet transmission. */
				def dispatchNext(): Unit = {
					adversarialPicker.advanceStep()

					val currentActiveChannels = if NetworkPartitions.isPartitionActive && NetworkPartitions.currentFaultMode == PartitionFaultMode.Buffer then {
						env.network.activeChannelKeys.filterNot(NetworkPartitions.severedChannels.contains)
					} else {
						env.network.activeChannelKeys
					}
					val currentActiveNodes = env.allNodes.filter(n => n.stepDoer.hasPendingTasks || WakeUpSynchronization.nodeTimers.get(n.myId).exists(_.nonEmpty))
					val currentActiveIoNodes = env.allNodes.filter(n => env.storage.hasPendingOperationsFor(n.myId) || env.stateMachine.hasPendingOperationsFor(n.myId))
					val hasNetwork = currentActiveChannels.nonEmpty
					val hasCompute = currentActiveNodes.nonEmpty
					val hasLocalIo = currentActiveIoNodes.nonEmpty

					if hasNetwork || hasCompute || hasLocalIo then {
						// Selected domain codes: 0 = Compute, 1 = Network, 2 = Local I/O.
						val selectedDomain: Int =
							if !hasLocalIo then {
								// Preserve bit-for-bit RNG parity with synchronous baselines and regression seeds whenever no Local I/O operations are pending.
								val pickCompute = if hasNetwork && hasCompute then {
									random.nextFloat() < computeDomainProbability
								} else hasCompute
								if pickCompute then 0 else 1
							} else {
								// Three-domain weighted arbitration: active Compute and active Local I/O each carry weight computeDomainProbability against active Network (1 - computeDomainProbability).
								val computeWeight = if hasCompute then computeDomainProbability else 0.0f
								val networkWeight = if hasNetwork then 1.0f - computeDomainProbability else 0.0f
								val localIoWeight = computeDomainProbability
								val roll = random.nextFloat() * (computeWeight + networkWeight + localIoWeight)
								if roll < computeWeight then 0
								else if roll < computeWeight + networkWeight then 1
								else 2
							}

						if selectedDomain == 0 then {
							val chosenNode = currentActiveNodes(random.nextInt(currentActiveNodes.size))
							if chosenNode.stepDoer.hasPendingTasks then {
								env.stepNode(chosenNode.myId)
							}
							WakeUpSynchronization.nodeTimers.get(chosenNode.myId).foreach { timers =>
								val matured = mutable.ArrayBuffer.empty[WakeUpTokenId]
								for (tokenId, remaining) <- timers do {
									val next = remaining - ticksPerNodeCycle
									if next <= 0 then matured.append(tokenId)
									else timers(tokenId) = next
								}
								for tokenId <- matured do {
									timers.remove(tokenId)
									if NetworkPartitions.isPartitionActive then {
										if env.clock.pendingWakeUps.find(_.tokenId == tokenId).exists(w =>
											w.reason == WakeUpReason.UnreachableFollowersRetry ||
												w.reason == WakeUpReason.QuiescenceAuthorizationRetry ||
												w.reason == WakeUpReason.RetirementDriveRetry
										) then {
											NetworkPartitions.leaderWakeUpsInPartition += 1
										}
									}
									env.clock.triggerWakeUp(tokenId)
								}
							}
						} else if selectedDomain == 1 then {
							val (from, to) = adversarialPicker.selectChannel(currentActiveChannels)
							if NetworkPartitions.isPartitionActive && NetworkPartitions.currentFaultMode == PartitionFaultMode.Drop && NetworkPartitions.severedChannels.contains((from, to)) then {
								env.network.dropNext(from, to)
							} else {
								env.network.channelHeadPacket(from, to).foreach { headPacket =>
									val isRequest = headPacket.isInstanceOf[RequestPacket]
									val failureRate = if isRequest then requestFailurePercentage else responseFailurePercentage
									if random.nextInt(PercentageBasis) < failureRate then {
										env.network.dropNext(from, to)
									} else {
										env.network.deliverNext(from, to)
									}
								}
							}
						} else {
							val chosenNode = currentActiveIoNodes(random.nextInt(currentActiveIoNodes.size))
							val hasStorage = env.storage.hasPendingOperationsFor(chosenNode.myId)
							val hasStateMachine = env.stateMachine.hasPendingOperationsFor(chosenNode.myId)
							val pickStorage = if hasStorage && hasStateMachine then random.nextBoolean() else hasStorage
							// Selecting a random pending operation ID exercises out-of-order completion interleavings; completing an op only enqueues the continuation onto chosenNode.stepDoer for a later Compute step.
							if pickStorage then {
								val opIds = env.storage.pendingOperationIdsFor(chosenNode.myId)
								val chosenOpId = opIds(random.nextInt(opIds.size))
								env.storage.completeOperation(chosenOpId)
							} else {
								val ops = env.stateMachine.pendingOperationsFor(chosenNode.myId)
								val chosenOp = ops(random.nextInt(ops.size))
								env.stateMachine.completeOperation(chosenOp.opId)
							}
						}
					}
				}
			}

			def areAllCommandsCompleted: Boolean = commandClients.indices.forall { i =>
				completedCount(i) >= targetCommandsPerClient(i)
			}

			// Keep stepping until deferred Workspace.release, queued StepDoer continuations, and in-flight storage/state-machine ops finish even after areAllNodesQuiesced turns true, so post-loop checkNoResourceLeaks observes clean teardown.
			while (!env.oracle.areAllNodesQuiesced || !areAllCommandsCompleted || env.storage.hasPendingOperations || env.stateMachine.hasPendingOperations || env.allNodes.exists(_.stepDoer.hasPendingTasks)) && totalSteps < maxTotalSteps do {
				totalSteps += 1

				if !commandClientsClosed then {
					pumpClients()
					commandSdm.pollStep()
					commandFailure.foreach(err => throw err)
					if NetworkPartitions.isPartitionActive && commandSdm.hasActiveRequestPastDeadlineFraction(PartitionPressureDeadlineFraction) then {
						NetworkPartitions.healPartition()
					}
					if areAllCommandsCompleted then {
						commandClientsClosed = true
						commandClients.foreach(_.close())
						commandSdm.sequencer.walk()
						assert(!commandSdm.hasActiveWork, "Command SDM retained active work after all commands completed")
					}
				}

				if !areAllCommandsCompleted then {
					ElectorateNoise.inject()
				} else {
					GracefulShutdown.drive()
				}
				adminSdm.pollStep()
				if NetworkPartitions.isPartitionActive && ElectorateNoise.activeNoiseRequest && adminSdm.hasActiveRequestPastDeadlineFraction(PartitionPressureDeadlineFraction) then {
					NetworkPartitions.healPartition()
				}
				GracefulShutdown.shutdownFailure.foreach(err => throw err)

				NetworkPartitions.advanceEpoch()

				WakeUpSynchronization.synchronize()
				QuiescenceFastForward.advanceIfIdle()
				DiscreteStepDispatcher.dispatchNext()
			}

			if totalSteps >= maxTotalSteps then {
				val nonQuiesced = env.oracle.formatNonQuiescedNodesDiagnostic
				val totalCommandsSucceeded = completedCount.sum
				throw new AssertionError(s"Simulation reached step limit of $maxTotalSteps. Commands sent: $totalCommandsSucceeded/$numberOfCommandsToSend, allNodesQuiesced=${env.oracle.areAllNodesQuiesced}, nonQuiesced=[$nonQuiesced]")
			}
			assert(env.oracle.areAllNodesQuiesced, s"Not all nodes reached QUIESCED after simulation (shutdownSubmitted=${GracefulShutdown.shutdownSubmitted}, shutdownCommitted=${GracefulShutdown.shutdownCommitted}, backoffRounds=${adminSdm.maxActiveBackoffRounds})")

			closingClients = true
			if !commandClientsClosed then {
				commandClientsClosed = true
				commandClients.foreach(_.close())
				commandSdm.sequencer.walk()
			}
			assert(!commandSdm.hasActiveWork, "Command SDM retained active work after cluster quiescence")
			adminClient.close()
			adminSdm.sequencer.walk()
			assert(!adminSdm.hasActiveWork, "Admin SDM retained active work after cluster quiescence")

			// Final invariant verification
			env.oracle.checkLogMatching()
			env.runAllNodesUntilIdle()
			env.oracle.checkNoResourceLeaks()
			scribe.trace(s"$testCompletionHeader passed successfully (noise requests: ${ElectorateNoise.noiseElectorateChangesCount})")
			ElectorateNoise.noiseElectorateChangesCount
		} catch {
			case scala.util.control.NonFatal(e) =>
				scribe.trace(s"$testCompletionHeader failed with:", e)
				throw e
		} finally {
			closingClients = true
			closeClientsOnExit()
			scribe.Logger.root.withMinimumLevel(Level.Trace).replace()
		}
	}

	test("assertions are enabled") {
		if !ConsensusParticipantSdm.assertionsEnabled then println("Enable assertions for all tests to detect more bugs by adding the -ea VM option.")
		assert(ConsensusParticipantSdm.assertionsEnabled, "Assertions are not enabled. Enable VM option -ea.")
	}

	test("deterministic simulation baseline") {
		val scribeLevel = Level.Info
		val initialMask = IArray(true, true, true)
		runSimulation(
			clusterSize = 3,
			initialConfigMask = initialMask,
			randomnessSeed = 42L,
			startWithHighestPriorityParticipant = true,
			numberOfCommandsToSend = 10,
			requestFailurePercentage = 0,
			responseFailurePercentage = 0,
			electorateChangeProbability = 0.0f,
			maxRetries = 25,
			remembersLastAppliedCommandIndex = false,
			logCompactionThreshold = 5,
			maxInFlightAppendsPerPeer = 1,
			logRetentionAfterSnapshot = 0,
			computeDomainProbability = 0.5f,
			ticksPerNodeCycle = 10,
			asymmetricSplitProbability = 0.2f,
			bufferPartitionProbability = 0.5f,
			maxPartitionWakeUps = 3,
			partitionBaseStepsPerChannel = 15,
			healedBaseStepsPerChannel = 20,
			emaSmoothingDecay = 0.8,
			retiringParticipantMaxRetries = 25,
			scribeLevel = scribeLevel
		)
	}

	test("deterministic simulation with network failures") {
		val scribeLevel = Level.Info
		val initialMask = IArray(true, true, true)
		runSimulation(
			clusterSize = 3,
			initialConfigMask = initialMask,
			randomnessSeed = 12345L,
			startWithHighestPriorityParticipant = false,
			numberOfCommandsToSend = 10,
			requestFailurePercentage = 10,
			responseFailurePercentage = 10,
			electorateChangeProbability = 0.0f,
			maxRetries = 25,
			remembersLastAppliedCommandIndex = false,
			logCompactionThreshold = 5,
			maxInFlightAppendsPerPeer = 1,
			logRetentionAfterSnapshot = 0,
			computeDomainProbability = 0.5f,
			ticksPerNodeCycle = 10,
			asymmetricSplitProbability = 0.2f,
			bufferPartitionProbability = 0.5f,
			maxPartitionWakeUps = 3,
			partitionBaseStepsPerChannel = 15,
			healedBaseStepsPerChannel = 20,
			emaSmoothingDecay = 0.8,
			retiringParticipantMaxRetries = 25,
			scribeLevel = scribeLevel
		)
	}

	test("deterministic simulation with async storage and state machine") {
		val scribeLevel = Level.Info
		val initialMask = IArray(true, true, true)
		runSimulation(
			clusterSize = 3,
			initialConfigMask = initialMask,
			randomnessSeed = 12345L,
			startWithHighestPriorityParticipant = false,
			numberOfCommandsToSend = 10,
			requestFailurePercentage = 10,
			responseFailurePercentage = 10,
			electorateChangeProbability = 0.0f,
			maxRetries = 25,
			remembersLastAppliedCommandIndex = false,
			logCompactionThreshold = 5,
			maxInFlightAppendsPerPeer = 1,
			logRetentionAfterSnapshot = 0,
			computeDomainProbability = 0.5f,
			ticksPerNodeCycle = 10,
			asymmetricSplitProbability = 0.2f,
			bufferPartitionProbability = 0.5f,
			maxPartitionWakeUps = 3,
			partitionBaseStepsPerChannel = 15,
			healedBaseStepsPerChannel = 20,
			emaSmoothingDecay = 0.8,
			retiringParticipantMaxRetries = 25,
			scribeLevel = scribeLevel,
			asyncStorageProbability = 1.0f,
			asyncStateMachineProbability = 1.0f
		)
	}

	test("deterministic simulation with mixed async storage and state machine") {
		val scribeLevel = Level.Info
		val initialMask = IArray(true, true, true)
		runSimulation(
			clusterSize = 3,
			initialConfigMask = initialMask,
			randomnessSeed = 12345L,
			startWithHighestPriorityParticipant = false,
			numberOfCommandsToSend = 10,
			requestFailurePercentage = 10,
			responseFailurePercentage = 10,
			electorateChangeProbability = 0.0f,
			maxRetries = 25,
			remembersLastAppliedCommandIndex = false,
			logCompactionThreshold = 5,
			maxInFlightAppendsPerPeer = 1,
			logRetentionAfterSnapshot = 0,
			computeDomainProbability = 0.5f,
			ticksPerNodeCycle = 10,
			asymmetricSplitProbability = 0.2f,
			bufferPartitionProbability = 0.5f,
			maxPartitionWakeUps = 3,
			partitionBaseStepsPerChannel = 15,
			healedBaseStepsPerChannel = 20,
			emaSmoothingDecay = 0.8,
			retiringParticipantMaxRetries = 25,
			scribeLevel = scribeLevel,
			asyncStorageProbability = 0.5f,
			asyncStateMachineProbability = 0.5f
		)
	}

	property("All invariants must comply - without electorate changes noise") {
		val scribeLevel = Level.Info
		Prop.forAllNoShrink(
			Gen.choose(2, 5),
			Gen.oneOf(true, false),
			Gen.long,
			genNodeConfig
		) { (clusterSize, startWithHighestPriorityParticipant, netRandomnessSeed, nodeConfig) =>
			val initialMask = IArray.fill(clusterSize)(true)
			runSimulation(
				clusterSize = clusterSize,
				initialConfigMask = initialMask,
				randomnessSeed = netRandomnessSeed,
				startWithHighestPriorityParticipant = startWithHighestPriorityParticipant,
				numberOfCommandsToSend = 10,
				requestFailurePercentage = 10,
				responseFailurePercentage = 10,
				electorateChangeProbability = 0.0f,
				maxRetries = 25,
				remembersLastAppliedCommandIndex = nodeConfig.remembersLastAppliedCommandIndex,
				logCompactionThreshold = nodeConfig.logCompactionThreshold,
				maxInFlightAppendsPerPeer = nodeConfig.maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot = nodeConfig.logRetentionAfterSnapshot,
				computeDomainProbability = 0.5f,
				ticksPerNodeCycle = 10,
				asymmetricSplitProbability = 0.2f,
				bufferPartitionProbability = 0.5f,
				maxPartitionWakeUps = 3,
				partitionBaseStepsPerChannel = 15,
				healedBaseStepsPerChannel = 20,
				emaSmoothingDecay = 0.8,
				retiringParticipantMaxRetries = 25,
				scribeLevel = scribeLevel,
				asyncStorageProbability = nodeConfig.asyncStorageProbability,
				asyncStateMachineProbability = nodeConfig.asyncStateMachineProbability
			)
			true
		}
	}

	property("All invariants must comply - with electorate changes noise") {
		val scribeLevel = Level.Info
		var pbtSamplesCount = 0
		var pbtTotalNoiseRequests = 0
		Prop.forAllNoShrink(
			Gen.choose(3, 9),
			Gen.oneOf(true, false),
			Gen.long,
			genNodeConfig
		) { (clusterSize, startWithHighestPriorityParticipant, netRandomnessSeed, nodeConfig) =>
			val initialMask = IArray.fill(clusterSize)(true)
			val noiseCount = runSimulation(
				clusterSize = clusterSize,
				initialConfigMask = initialMask,
				randomnessSeed = netRandomnessSeed,
				startWithHighestPriorityParticipant = startWithHighestPriorityParticipant,
				numberOfCommandsToSend = 30,
				requestFailurePercentage = 10,
				responseFailurePercentage = 10,
				electorateChangeProbability = 0.1f,
				maxRetries = 25,
				remembersLastAppliedCommandIndex = nodeConfig.remembersLastAppliedCommandIndex,
				logCompactionThreshold = nodeConfig.logCompactionThreshold,
				maxInFlightAppendsPerPeer = nodeConfig.maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot = nodeConfig.logRetentionAfterSnapshot,
				computeDomainProbability = 0.5f,
				ticksPerNodeCycle = 10,
				asymmetricSplitProbability = 0.2f,
				bufferPartitionProbability = 0.5f,
				maxPartitionWakeUps = 3,
				partitionBaseStepsPerChannel = 15,
				healedBaseStepsPerChannel = 20,
				emaSmoothingDecay = 0.8,
				retiringParticipantMaxRetries = 25,
				scribeLevel = scribeLevel,
				asyncStorageProbability = nodeConfig.asyncStorageProbability,
				asyncStateMachineProbability = nodeConfig.asyncStateMachineProbability
			)
			pbtSamplesCount += 1
			pbtTotalNoiseRequests += noiseCount
			if pbtSamplesCount % 20 == 0 || pbtSamplesCount == 100 then {
				scribe.info(s"PBT noise frequency verification: samples=$pbtSamplesCount/100, aggregateNoiseRequests=$pbtTotalNoiseRequests, expectedMean=${pbtSamplesCount * 10 * 0.03}")
			}
			true
		}
	}

	/** Regression table for seeds that previously exposed failures during discrete-event simulation.
	 * Initialized as empty per design; entries are added upon discovering reproducible failing cases.
	 */
	test("Previous failing cases") {
		val scribeLevel = Level.Info
		type FailingCase = (
			clusterSize: Int,
			initialConfigMask: IArray[Boolean],
			randomnessSeed: Long,
			startWithHighestPriorityParticipant: Boolean,
			numberOfCommandsToSend: Int,
			requestFailurePercentage: Int,
			responseFailurePercentage: Int,
			electorateChangeProbability: Float,
			maxRetries: Int,
			remembersLastAppliedCommandIndex: Boolean,
			logCompactionThreshold: Int,
			maxInFlightAppendsPerPeer: Int,
			logRetentionAfterSnapshot: Int,
			computeDomainProbability: Float,
			ticksPerNodeCycle: Int,
			asymmetricSplitProbability: Float,
			bufferPartitionProbability: Float,
			maxPartitionWakeUps: Int,
			partitionBaseStepsPerChannel: Int,
			healedBaseStepsPerChannel: Int,
			emaSmoothingDecay: Double,
			retiringParticipantMaxRetries: Int
		)

		val failingCases = Seq[FailingCase](
			(5, IArray(true, true, true, true, true), -5671538015952334096L, true, 30, 10, 10, 0.1f, 25, false, 3, 1, 3, 0.5f, 10, 0.2f, 0.5f, 3, 15, 20, 0.8, 25),
			(4, IArray(true, true, true, true), -8358619522390041569L, false, 10, 10, 10, 0.0f, 25, false, 5, 2, 0, 0.5f, 10, 0.2f, 0.5f, 3, 15, 20, 0.8, 25),
			(6, IArray(true, true, true, true, true, true), 4140094243352111228L, false, 30, 10, 10, 0.1f, 25, true, 3, 9, 1, 0.5f, 10, 0.2f, 0.5f, 3, 15, 20, 0.8, 25)
		)

		for (caseData <- failingCases) {
			val (
				clusterSize,
				initialConfigMask,
				randomnessSeed,
				startWithHighestPriorityParticipant,
				numberOfCommandsToSend,
				requestFailurePercentage,
				responseFailurePercentage,
				electorateChangeProbability,
				maxRetries,
				remembersLastAppliedCommandIndex,
				logCompactionThreshold,
				maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot,
				computeDomainProbability,
				ticksPerNodeCycle,
				asymmetricSplitProbability,
				bufferPartitionProbability,
				maxPartitionWakeUps,
				partitionBaseStepsPerChannel,
				healedBaseStepsPerChannel,
				emaSmoothingDecay,
				retiringParticipantMaxRetries
			) = caseData
			runSimulation(
				clusterSize = clusterSize,
				initialConfigMask = initialConfigMask,
				randomnessSeed = randomnessSeed,
				startWithHighestPriorityParticipant = startWithHighestPriorityParticipant,
				numberOfCommandsToSend = numberOfCommandsToSend,
				requestFailurePercentage = requestFailurePercentage,
				responseFailurePercentage = responseFailurePercentage,
				electorateChangeProbability = electorateChangeProbability,
				maxRetries = maxRetries,
				remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
				logCompactionThreshold = logCompactionThreshold,
				maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot = logRetentionAfterSnapshot,
				computeDomainProbability = computeDomainProbability,
				ticksPerNodeCycle = ticksPerNodeCycle,
				asymmetricSplitProbability = asymmetricSplitProbability,
				bufferPartitionProbability = bufferPartitionProbability,
				maxPartitionWakeUps = maxPartitionWakeUps,
				partitionBaseStepsPerChannel = partitionBaseStepsPerChannel,
				healedBaseStepsPerChannel = healedBaseStepsPerChannel,
				emaSmoothingDecay = emaSmoothingDecay,
				retiringParticipantMaxRetries = retiringParticipantMaxRetries,
				scribeLevel = scribeLevel
			)
		}
	}

	test("All invariants special case") {
		val scribeLevel = Level.Trace
		val (
			clusterSize,
			initialConfigMask,
			randomnessSeed,
			startWithHighestPriorityParticipant,
			numberOfCommandsToSend,
			requestFailurePercentage,
			responseFailurePercentage,
			electorateChangeProbability,
			maxRetries,
			remembersLastAppliedCommandIndex,
			logCompactionThreshold,
			maxInFlightAppendsPerPeer,
			logRetentionAfterSnapshot,
			computeDomainProbability,
			ticksPerNodeCycle,
			asymmetricSplitProbability,
			bufferPartitionProbability,
			maxPartitionWakeUps,
			partitionBaseStepsPerChannel,
			healedBaseStepsPerChannel,
			emaSmoothingDecay,
			retiringParticipantMaxRetries
		) = (4, IArray(true, true, true, true), -8358619522390041569L, false, 10, 10, 10, 0.0f, 25, false, 5, 2, 0, 0.5f, 10, 0.2f, 0.5f, 3, 15, 20, 0.8, 25)
		runSimulation(
			clusterSize = clusterSize,
			initialConfigMask = initialConfigMask,
			randomnessSeed = randomnessSeed,
			startWithHighestPriorityParticipant = startWithHighestPriorityParticipant,
			numberOfCommandsToSend = numberOfCommandsToSend,
			requestFailurePercentage = requestFailurePercentage,
			responseFailurePercentage = responseFailurePercentage,
			electorateChangeProbability = electorateChangeProbability,
			maxRetries = maxRetries,
			remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
			logCompactionThreshold = logCompactionThreshold,
			maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
			logRetentionAfterSnapshot = logRetentionAfterSnapshot,
			computeDomainProbability = computeDomainProbability,
			ticksPerNodeCycle = ticksPerNodeCycle,
			asymmetricSplitProbability = asymmetricSplitProbability,
			bufferPartitionProbability = bufferPartitionProbability,
			maxPartitionWakeUps = maxPartitionWakeUps,
			partitionBaseStepsPerChannel = partitionBaseStepsPerChannel,
			healedBaseStepsPerChannel = healedBaseStepsPerChannel,
			emaSmoothingDecay = emaSmoothingDecay,
			retiringParticipantMaxRetries = retiringParticipantMaxRetries,
			scribeLevel = scribeLevel
		)
	}
}
