package readren.consensus

import protocol.*

import munit.ScalaCheckEffectSuite
import org.scalacheck.Gen
import org.scalacheck.Test.Parameters
import org.scalacheck.effect.PropF
import readren.common.{BufferByteSource, ByteSource, Maybe, ScribeConfig}
import readren.sequencer.providers.CooperativeFlatPollingSchedulerDp
import readren.sequencer.{Doer, MilliDuration, MilliTime, MonotonicClock}
import scribe.message.LoggableMessage
import scribe.modify.LogModifier
import scribe.output.TextOutput
import scribe.throwable.TraceLoggableMessage
import scribe.{Level, LogRecord, Priority}

import java.util.Comparator
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.{Executors, TimeUnit, TimeoutException}
import scala.collection.immutable.{ListMap, ListSet}
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.uninitialized
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.reflect.ClassTag
import scala.util.{Failure, Random, Success, Try}

/** A comprehensive test suite for the `ConsensusParticipantSdm` module, designed to verify the correctness and robustness of the distributed consensus algorithm. It uses `munit.ScalaCheckEffectSuite` and `ScalaCheck` for property-based testing, allowing for a wide range of scenarios to be tested with varying parameters.
 * In essence, `ConsensusParticipantSdmTest` provides a robust and well-structured approach to testing a complex distributed consensus algorithm by simulating a network environment, actively injecting faults and dynamic changes, and continuously verifying critical invariants that ensure correctness and safety.
 * */
class ConsensusParticipantSdmTest extends ScalaCheckEffectSuite {

	ScribeConfig.init(deleteLogFilesOnLaunch = true, modifiers = List(new LogModifier {
		override def id: String = "simulated-failures-filter"

		override def priority: Priority = Priority.Normal

		override def apply(record: LogRecord): Option[LogRecord] = {
			if true then {
				val mappedMessages: List[scribe.message.LoggableMessage] = record.messages.map {
					case TraceLoggableMessage(throwable) if throwable.getMessage != null && (throwable.getMessage.startsWith("Net: simulated failure") || throwable.getMessage.startsWith("Net: target node is down")) => LoggableMessage[String](TextOutput.apply)(throwable.getMessage)

					case x => x
				}
				Some(record.copy(messages = mappedMessages))
			} else {
				val filteredMessages = record.messages.filterNot {
					case TraceLoggableMessage(throwable) if throwable.getMessage != null && (throwable.getMessage.startsWith("Net: simulated failure") || throwable.getMessage.startsWith("Net: target node is down")) => true
					case _ => false
				}
				if filteredMessages.size < record.messages.size then Some(record.copy(messages = filteredMessages)) else Some(record)
			}
		}


		override def withId(id: String): LogModifier = this
	}))

	override def scalaCheckTestParameters: Parameters = super.scalaCheckTestParameters.withMinSuccessfulTests(500)

	//	override def scalaCheckInitialSeed = "mLbrswnMGqQ8czetIVPfw3Wh8rh8m-nkAjknVe4oiUE="

	override def munitTimeout: Duration = new FiniteDuration(6000, TimeUnit.SECONDS)

	/** Used by the main promise of each test only. Does not introduce randomness to the tests. */
	private given ExecutionContext = ExecutionContext.fromExecutor(Executors.newFixedThreadPool(4))

	// type TickTime = Int
	// type TickDuration = Int

	/** Identifier of a [[Node]]. Implements [[ConsensusParticipantSdm.ParticipantId]]. */
	private type Id = String


	private type ScheduSequen = CooperativeFlatPollingSchedulerDp.SchedulingDoerFacade

	/** Simulates the network environment in which the consensus participants operate.
	 * @param clusterSize the total number of [[Node]] instances involved.
	 * @param randomnessSeed the seed for the pseudo-randomness of the messages fate.
	 * @param requestFailurePercentage Probability (as a percentage) that a request message fails to reach its target [[Node]].
	 * @param responseFailurePercentage Probability (as a percentage) that a response message—sent in reply to a successfully delivered request—fails to reach the originating [[Node]].
	 * @param stimulusSettlingTime duration (in milliseconds) allotted for the system to settle after a stimulus (i.e., message delivery), before releasing the next traveling message.
	 *	This pause ensures that all [[Node]]s complete their internal processing and internode communication, preserving test determinism.
	 *	Note: Test execution time scales with this value, so avoid setting it excessively high.
	 * @param enqueueThresholdForEarlyDelivery Threshold for the number of traveling messages enqueued before one is delivered, even if the [[stimulusSettlingTime]] has not yet elapsed.
	 * 	When this threshold is reached, a single message is selected pseudo-randomly and delivered, allowing the system to progress without waiting for full settling.
	 *	This accelerates test execution while reducing delivery reordering. */
	private class Net(
		val clusterSize: Int,
		val randomnessSeed: Long = 0,
		requestFailurePercentage: Int = 10,
		responseFailurePercentage: Int = 10,
		electorateChangeBeforeRequestDelivered_probability: Float = 0.05,
		electorateChangeBeforeResponseDelivered_probability: Float = 0.05,
		electorateChangeAfterResponseDelivered_probability: Float = 0.05,
		threadPoolSize: Int = 1,
		stimulusSettlingTime: Int = 0,
		enqueueThresholdForEarlyDelivery: Int = Int.MaxValue
	) { thisNet =>
		val nodesIds: IndexedSeq[Id] = (0 until clusterSize).map(i => s"p-$i")

		//// The following fields implement the communication between nodes of this net.
		private type RequestId = (global: Int, channel: Int)
		private val random = new Random(randomnessSeed)
		val initialElectorateMask: ElectorateMask = {
			val a = Array.fill(clusterSize)(random.nextBoolean())
			if a.contains(true) then IArray.unsafeFromArray(a)
			else IArray.fill(clusterSize)(true)
		}
		private val channelBySenderByReceiver: Array[Array[Channel]] = Array.fill(clusterSize, clusterSize)(Channel())
		@volatile private var numberOfTravelingMessages: Int = 0
		private var lastGlobalRequestId: Int = 0

		/** Duration (expressed as the number of requests initiated by [[Node]]s) for which communication between two nodes remains in a failure state once it begins.
		 * This value represents the square root of the intended failure duration, due to the underlying probability distribution: the actual duration is sampled as the square of a uniform random variable. */
		private var failureMaxDurationSqrt: Int = initialElectorateMask.count(identity)

		/** The indices of the [[Node]]s in this [[Net]], indexed by node identifier. */
		private var indexById: Map[Id, Int] = Map.empty

		/** The [[Node]]s in this [[Net]], indexed by node index. */
		private val nodeByIndex: Array[Node | Null] = new Array(clusterSize)


		//// The following fields correspond to the mechanism that produces electorate changes. ////

		type ElectorateMask = IArray[Boolean]

		private var isConfigNoiseEnabled: Boolean = true

		private var electorateChangeRequestSequencer: Int = 0
		/** Counts how many times the [[TestClientCommand]] was sent. */
		private var commandsSentByClients_count = 0
		/** Counts how many times the [[injectElectorateNoise]] method was invoked in all nodes. The probability that an electorate change actually occurs in an invocation is very low. */
		private var electorateNoiseInjection_count = 0
		/** Counts how many times the [[injectElectorateNoise]] method was invoked since the last [[TestClientCommand]] was sent. */
		private var electorateNoiseInjectionsSinceLastClientCommand_count = 2 * clusterSize * clusterSize // Initialized with an estimation
		private var numberOfConfigNoiseInjectionsBetweenThePreviousTwoClientCommands = 0
		private var lastProposedElectorateMask: ElectorateMask = initialElectorateMask

		/** The [[ElectorateChange]] heard by the [[Node.clusterBridge.onActiveElectorateChanged]] of the leading node.
		 * CAUTION: This variable mutates nondeterministically. Where and when is it safe to reference it without introducing random noise? It is only safe to reference it if you take a static snapshot of it before initiating asynchronous operations, or during periods where all node workers are guaranteed to be quiescent. */
		private var activeElectorateChange: ElectorateChange[Id] = JointElectorateChange(PRE_INIT, "", Set.empty, nodesIncludedIn(initialElectorateMask))

		/** The index of the [[ElectorateChange]] heard by the [[Node.clusterBridge.onActiveElectorateChanged]] of the leading node.
		 * CAUTION: This variable mutates nondeterministically. Where and when is it safe to reference it without introducing random noise? It is only safe to reference it if you take a static snapshot of it before initiating asynchronous operations, or during periods where all node workers are guaranteed to be quiescent. */
		private var indexOfActiveElectorateChange: RecordIndex = 0

		//// The Provider of Doer instances. Will produce one Doer for the Net and one for each of the nodes. ////

		/** The provider of all the [[Doer]] instances used by this testing infrastructure. */
		val doerProvider = new CooperativeFlatPollingSchedulerDp.Impl(
			threadPoolSize = threadPoolSize,
			unhandledExceptionReporter = (doer, e) => scribe.error(s"Unhandled exception an operation executed by the sequencer tagged with ${doer.tag}", e),
			clock = clock
		)

		/** Set `true` by [[quiesceAndVerifyNoResourceLeaks]] and [[stop]] so [[onNodeQuiesced]] does not restart torn-down nodes; accessed strictly on [[netSequencer]]. */
		private var isShuttingDown: Boolean = false

		/** All the mutable variables used by this [[Net]] instance are accessed within this [[ScheduSequen]]. */
		val netSequencer: ScheduSequen = doerProvider.provide("net-sequencer")


		//// Node Management ////

		def addNode(node: Node): Unit = synchronized {
			assert(!indexById.contains(node.myId))
			val index = indexById.size
			indexById += node.myId -> index
			nodeByIndex(index) = node
		}

		def getNode(index: Int): Node = synchronized {
			nodeByIndex(index)
		}

		def getNode(id: String): Node = synchronized {
			nodeByIndex(indexById(id))
		}

		def indexOf(id: String): Int = synchronized {
			indexById(id)
		}

		def startAllNodes: netSequencer.Capture[Array[Unit]] = {
			val starters = for nodeIndex <- 0 until clusterSize yield {
				val node = getNode(nodeIndex)
				node.startIfNotRunning().onBehalfOf(netSequencer)
			}
			netSequencer.Capture_sequenceToArray(starters)
		}

		/** Quiesces every active [[Node]], clears lingering channel packets, and verifies zero leaked commands or unclosed snapshot sources across all nodes. */
		def quiesceAndVerifyNoResourceLeaks(): netSequencer.Capture[Maybe[String]] = {
			netSequencer.Capture_defer { () =>
				// Suppress onNodeQuiesced auto-restarts while tearing down the cluster for leak inspection.
				isShuttingDown = true
				numberOfTravelingMessages = 0
				for i <- 0 until clusterSize do {
					for j <- 0 until clusterSize do channelBySenderByReceiver(i)(j).clear()
				}
				val nodesStoppers = for i <- 0 until clusterSize yield {
					val node = getNode(i)
					val stopsNode = node.sequencer.Capture_defer(() => if node.isDown then node.sequencer.Capture_unit else node.participant.quiesce())
					netSequencer.Capture_from(node.sequencer)(stopsNode)
				}
				netSequencer.Capture_sequenceToArray(nodesStoppers).flatMap { _ =>
					val leakCheckers = for i <- 0 until clusterSize yield {
						val node = getNode(i)
						val checkNode = node.sequencer.Capture_apply(() => node.checkNoResourceLeaks())
						netSequencer.Capture_from(node.sequencer)(checkNode)
					}
					netSequencer.Capture_sequenceToArray(leakCheckers).map { results =>
						val leaks = ArrayBuffer.empty[String]
						results.foreach(_.foreach(leaks.addOne))
						if leaks.isEmpty then Maybe.empty
						else Maybe(s"Resource leak(s) detected: ${leaks.mkString("; ")}")
					}
				}
			}
		}

		/** Stops all the running [[Node]]s and clears all [[Channel]]s used to simulate the TCP communication between them. */
		def stop(): netSequencer.Capture[Array[Unit]] = {
			netSequencer.Capture_defer { () =>
				// Suppress onNodeQuiesced auto-restarts during final cluster shutdown.
				isShuttingDown = true
				val nodesStoppers = for i <- 0 until clusterSize yield {
					val node = getNode(i)
					val stopsNode = node.sequencer.Capture_defer(() => if node.isDown then node.sequencer.Capture_unit else node.participant.quiesce())
					netSequencer.Capture_from(node.sequencer)(stopsNode)
				}
				netSequencer.Capture_sequenceToArray(nodesStoppers)
					.andThen(
						{ _ =>
							numberOfTravelingMessages = 0
							for i <- 0 until clusterSize do {
								for j <- 0 until clusterSize do channelBySenderByReceiver(i)(j).clear()
							}
							doerProvider.shutdown()
						},
						error => throw new Exception(error) // TODO analyze what to do here
					)
			}
		}

		//// Deterministic clock ////

		object clock extends MonotonicClock { thisClock =>
			private type TickTime = Long
			private inline final val TICKS_PER_MILLI: 10 = 10

			private val tickTime: AtomicLong = new AtomicLong(0)
			private val suspendCallSerial: AtomicInteger = new AtomicInteger(0)

			override val InitialValue: MilliTime = 0
			override val MaxValue: MilliTime = Long.MaxValue

			override def currentTimeRoundedDown: MilliTime = tickTime.get / TICKS_PER_MILLI

			override def currentTimeRoundedUp: MilliTime = (tickTime.get + TICKS_PER_MILLI - 1) / TICKS_PER_MILLI

			def tick(): Unit = {
				tickTime.incrementAndGet()
			}

			override def suspend(lockObject: Object): Unit = {
				suspend(lockObject, 0)
			}

			/** Called from [[CooperativeFlatPollingSchedulerDp.lull]], within the [[Thread]] of the last worker (lockObject) that entered the sleep zone, when it sees all other workers are sleeping and there is a pending schedule. */
			override def suspend(lockObject: Object, duration: MilliDuration): Unit = {
				// scribe.trace(s"Net: clock.suspend($lockObject, $duration)")
				val callSerial = suspendCallSerial.incrementAndGet()
				// Brief timed wait to ensure the call was not spurious due to race conditions between workers in the sleep zone. If a new call occurs soon, ignore the previous one.
				if threadPoolSize > 1 then lockObject.wait(stimulusSettlingTime)
				if suspendCallSerial.get == callSerial then {
					// print(":") // This print is to see where the system settles.
					if netSequencer == null then lockObject.wait()
					// Block the worker thread synchronously if the system is completely settled
					else if duration == 0 && numberOfTravelingMessages == 0 then lockObject.wait()
					// Arguably, this point is reached when the system is settled (all the other workers are already sleeping, and this one intention is to follow them).
					// And arguably, the points where the system settles are deterministic with respect to the netSequencer at least. So, enqueueing a Runnable to the netSequencer here is deterministic. <-- Not true
					// Instead of suspending this, the only non-sleeping worker's thread, excite the system by queueing the following task to the netSequencer.
					else netSequencer.run {
						// Update the values of deterministic variables that track nondeterministic ones.
						onSystemSettled()
						// If messages are still traveling, dispatch one of them.
						if numberOfTravelingMessages > 0 then chooseAChannel().dispatchNext()
						// Else, if there is no message still traveling, advance the time up to the end of the suspension period. This causes the `CooperativeFlatPollingSchedulerDp.pollNextDoer` that will be called later by a worker, to poll the next scheduled task instead of entering the sleep zone again.
						else if duration > 0 then tickTime.addAndGet(duration * TICKS_PER_MILLI)
					}
				} // else print(".")
			}
		}

		private def onSystemSettled(): Unit = {
			failureMaxDurationSqrt = Math.max(1, Math.min(activeElectorateChange.oldParticipants.size, activeElectorateChange.newParticipants.size))
		}


		/** Represents a communication channel between two [[Node]]s, managing message queues and failure states.
		 * Mimics a TCP channel by maintaining delivery order. */
		private case class Channel() {
			private val queue: mutable.Queue[netSequencer.Task[Unit]] = mutable.Queue.empty
			private var lastRequestId = 0
			private var failingUntil: Int = 0

			def nextRequestId: RequestId = {
				assert(netSequencer.isInSequence)
				lastRequestId += 1
				lastGlobalRequestId += 1
				(lastGlobalRequestId, lastRequestId)
			}

			def enqueue(task: netSequencer.Task[Unit]): Unit = {
				assert(netSequencer.isInSequence)
				queue.enqueue(task)
				numberOfTravelingMessages += 1
				clock.tick()
			}

			def nonEmpty: Boolean = {
				assert(netSequencer.isInSequence)
				queue.nonEmpty
			}

			def dispatchNext(): Unit = {
				assert(netSequencer.isInSequence)
				numberOfTravelingMessages -= 1
				queue.dequeue().triggerAndForget(true)
			}

			def markAsFailing(durationSqrt: Int): Unit = {
				assert(netSequencer.isInSequence)
				failingUntil = lastGlobalRequestId + durationSqrt * durationSqrt
			}

			def isFailing: Boolean = {
				assert(netSequencer.isInSequence)
				lastGlobalRequestId <= failingUntil
			}

			def clear(): Unit = queue.clear()
		}

		extension (inquirerId: Id) {
			/** Provides a simulated Remote Procedure Call (RPC) mechanism between nodes, handling message queuing, delivery order (mimicking TCP), and the simulated failures.
			 * Performs a Remote Procedure Call from a [[Node]] of this [[Net]] (the inquirer) to another [[Node]] of this [[Net]] (the replier).
			 * Assumes that the set of [[Node]]s remains invariant since the first invocation.
			 * To simulate a real network, the order in which messages of different [[Channel]]s are delivered is modified randomly.
			 * Messages sent from a [[Node]] to another maintain delivery order to mimic TCP characteristics.
			 * The randomness is deterministic to allow reproducing a scenario.
			 * The fate of all the stages of an RPC are determined in advance in the first stage.
			 * @param replierId the identifier of the targeted [[Node]], the one on whose [[Node.sequencer]] is the `call` function is executed.
			 * @param call a function that takes the replier [[Node]] and returns a `replierNode.sequencer.Task` that yields the value to be yielded by the returned [[readren.sequencer.Doer.Capture]]. The function is called within the replier's [[Node.sequencer]].
			 * @return a [[netSequencer.Capture]] that yields the value yielded by the `replierNode.sequencer.Task` returned by applying the provided function `call` to the replier [[Node]].
			 * @throws RuntimeException if this [[Net]] does not contain the [[Node]]s identified with `inquirerId` and `replierId`. */
			def rpc[R](replierId: Id, requestDescription: String)(call: (replierNode: Node) => replierNode.sequencer.Capture[R]): netSequencer.Capture[R] = {

				if true then {
					val inquirerIndex = indexOf(inquirerId)
					val replierIndex = indexOf(replierId)
					val inquirerNode = getNode(inquirerIndex)
					assert(inquirerNode.sequencer.isInSequence)
					val inquirerRole = RoleOrdinal_nameOf(inquirerNode.participant.getRoleOrdinal)
					val captor = netSequencer.Captor[(Try[R], RequestId)]()
					netSequencer.run {
						val requestChannel = channelBySenderByReceiver(inquirerIndex)(replierIndex)
						val responseChannel = channelBySenderByReceiver(replierIndex)(inquirerIndex)
						val requestId = requestChannel.nextRequestId
						val requestChannelIsFailing = requestChannel.isFailing
						val responseChannelIsFailing = responseChannel.isFailing

						scribe.trace(s"$inquirerId >- $replierId: $requestId:$requestDescription, sent as $inquirerRole, $numberOfTravelingMessages messages on the way")

						// Determine the fate of this RPC before processing it.
						val requestIsCursed = requestChannelIsFailing || random.nextInt(100) < requestFailurePercentage
						val responseIsCursed = responseChannelIsFailing || random.nextInt(100) < responseFailurePercentage
						if !requestChannelIsFailing && requestIsCursed then {
							val failureDurationSqrt = random.nextInt(failureMaxDurationSqrt)
							requestChannel.markAsFailing(failureDurationSqrt)
						}
						if !responseChannelIsFailing && responseIsCursed then {
							val failureDurationSqrt = random.nextInt(failureMaxDurationSqrt)
							responseChannel.markAsFailing(failureDurationSqrt)
						}

						// Determine the fate of electorate changes during the different phases of this RPC.
						injectElectorateNoise(electorateChangeBeforeRequestDelivered_probability)

						// Create a lazy task that perform the RPC
						val replierNode = getNode(replierId)
						val requestingTask =
							if requestIsCursed then {
								netSequencer.Task_apply[Unit] { () =>
									injectElectorateNoise(electorateChangeBeforeResponseDelivered_probability)
									captor.capture((Failure(new RuntimeException(s"Net: simulated failure of request $requestId")), requestId), true)
									injectElectorateNoise(electorateChangeAfterResponseDelivered_probability)
								}
							} else {
								for {
									_ <- netSequencer.Task_apply(() => scribe.trace(s"$inquirerId -> $replierId: $requestId:$requestDescription, $numberOfTravelingMessages messages are traveling."))
									replyAndRole <- netSequencer.Task_from(replierNode.sequencer) {
										replierNode.sequencer.Task_defers { () =>
											if replierNode.isDown then replierNode.sequencer.Task_ready(null)
											else {
												for reply <- call(replierNode).reconcile yield reply -> (if replierNode.isDown then "DOWN" else RoleOrdinal_nameOf(replierNode.participant.getRoleOrdinal))
											}
										}
									}
								} yield replyAndRole match {
									case null =>
										scribe.trace(s"$inquirerId -< $replierId: $requestId:$requestDescription failed because the node is down, $numberOfTravelingMessages messages are traveling.")
										val respondingTask = netSequencer.Task_apply[Unit] { () =>
											injectElectorateNoise(electorateChangeBeforeResponseDelivered_probability)
											captor.capture((Failure(new RuntimeException(s"Net: target node is down: requestId=$requestId")), requestId), true)
											injectElectorateNoise(electorateChangeAfterResponseDelivered_probability)
										}
										responseChannel.enqueue(respondingTask)

									case reply -> replierRole =>
										reply match {
											case Success(r) => scribe.trace(s"$inquirerId -< $replierId: $requestId:$requestDescription returned `$r` as $replierRole, $numberOfTravelingMessages messages are traveling.")
											case Failure(e) => scribe.trace(s"$inquirerId -< $replierId: $requestId:$requestDescription failed with:", e)
										}
										val response =
											if responseIsCursed then Failure(new RuntimeException(s"Net: simulated failure of response $requestId"))
											else reply
										val respondingTask = netSequencer.Task_apply[Unit] { () =>
											injectElectorateNoise(electorateChangeBeforeResponseDelivered_probability)
											captor.capture((response, requestId), true)
											injectElectorateNoise(electorateChangeAfterResponseDelivered_probability)
										}
										responseChannel.enqueue(respondingTask)
								}
							}
						// Enqueue the lazy task that performs the RPC in the channel corresponding to the requests from the inquirer to the replier.
						requestChannel.enqueue(requestingTask)

						while numberOfTravelingMessages > enqueueThresholdForEarlyDelivery do chooseAChannel().dispatchNext()
					}

					netSequencer.Capture_defer { () =>
						captor.transform(new netSequencer.MonoTransformer[(Try[R], RequestId), Try[R]] {
							override def mapSuccess(a: (Try[R], RequestId)): Try[R] = {
								val (response, requestId) = a
								scribe.trace(s"$inquirerId <- $replierId: $requestId:$response, $numberOfTravelingMessages messages on the way")
								response
							}

							override def mapError(e: Throwable): Try[R] = Failure(e)

						})
					}
				} else {
					/// Simple implementation where RPCs always succeeds and adds no randomness
					val replierNode = getNode(replierId)
					replierNode.sequencer.Capture_defer[R](() => call(replierNode)).onBehalfOf(netSequencer)
				}
			}
		}

		private def chooseAChannel(): Channel = {
			val alternatives: mutable.Buffer[Channel] = mutable.Buffer.empty
			for i <- 0 until clusterSize do {
				for j <- 0 until clusterSize do {
					val channel = channelBySenderByReceiver(i)(j)
					if channel.nonEmpty then alternatives.addOne(channel)
				}
			}
			alternatives(random.between(0, alternatives.size))
		}

		//// Electorate changes injection ////

		/** Should be called when the client simulator sends a command to a consensus-participant, before it is received.
		 * Needed to allow the [[Net]] to count the number of commands sent, which is required to adjust the electorate noise probability. */
		def onBeforeClientCommandSent(): Unit = {
			numberOfConfigNoiseInjectionsBetweenThePreviousTwoClientCommands = electorateNoiseInjectionsSinceLastClientCommand_count
			electorateNoiseInjectionsSinceLastClientCommand_count = 0
			commandsSentByClients_count += 1
		}

		/** Introduces an electorate change during test execution based on the provided probability. */
		private def injectElectorateNoise(changeProbability: Float): Unit = {
			assert(netSequencer.isInSequence)
			if isConfigNoiseEnabled then {
				electorateNoiseInjection_count += 1
				electorateNoiseInjectionsSinceLastClientCommand_count += 1
				determineNewConfig(changeProbability).foreach { (previousConfigMask, newConfigMask) =>
					val electorateChangeRequest = createNewElectorateChangeRequestId()

					// trigger all those duties in their respective node's sequencer
					for electorateChangeReplies <- sendsElectorateChangeRequests(nodesIds, electorateChangeRequest, nodesIncludedIn(newConfigMask)) do {
						scribe.debug(s"Net: the electorate change request #$electorateChangeRequest sent to each node completed with: ${electorateChangeReplies.mkString("[", ", ", "]")}.")
					}
				}
			}
		}

		private def determineNewConfig(changeProbabilityBetweenClientCommands: Float): Maybe[(previousConfig: ElectorateMask, newConfig: ElectorateMask)] = {
			assert(netSequencer.isInSequence)
			val numberOfConfigNoiseInjectionsPerClientCommand = electorateNoiseInjection_count / commandsSentByClients_count
			val adjustedProbability = changeProbabilityBetweenClientCommands / numberOfConfigNoiseInjectionsPerClientCommand
			if random.nextFloat() >= adjustedProbability then Maybe.empty
			else {
				val newConfigMask = IArray.unsafeFromArray(Array.fill[Boolean](clusterSize)(random.nextBoolean()))
				if newConfigMask.contains(true) then {
					val oldConfigMask = lastProposedElectorateMask
					lastProposedElectorateMask = newConfigMask
					Maybe((oldConfigMask, newConfigMask))
				} else Maybe.empty
			}
		}

		private def createNewElectorateChangeRequestId(): String = {
			electorateChangeRequestSequencer += 1
			s"ccReq-$electorateChangeRequestSequencer"
		}

		/** Sends an electorate change request to each [[Node]] of this [[Net]].
		 * @return a [[Capture]] of the responses of the [[Node]]s */
		private def sendsElectorateChangeRequests(targetNodes: Seq[Id], electorateChangeRequest: String, includedParticipants: ListSet[Id]): netSequencer.Capture[ListMap[Id, ElectorateChangeResponse[Id]]] = {
			scribe.debug(s"Net: About to request (#$electorateChangeRequest) a electorate change to $includedParticipants")

			def loop(previousResponses: ListMap[Id, ElectorateChangeResponse[Id]], alreadyTriedNodes: List[Id]): netSequencer.Capture[ListMap[Id, ElectorateChangeResponse[Id]]] = {
				val remainingTargetNodes = ArrayBuffer.from[Id](targetNodes.filter(n => !alreadyTriedNodes.contains(n)))


				def takeRandomNode(): Node = {
					val nodeIndex = random.between(0, remainingTargetNodes.size)
					val nodeId = remainingTargetNodes.remove(nodeIndex)
					thisNet.getNode(nodeId)
				}

				if remainingTargetNodes.isEmpty then netSequencer.Keeper(previousResponses)
				else {
					val maybeNextNodeId: Maybe[Id] =
						if previousResponses.isEmpty then {
							// Start inquiring a random Node among the active ones in the activeElectorateChange
							Maybe(takeRandomNode().myId)
						} else {
							val previousResponse = previousResponses.last._2
							previousResponse match {
								case _: ElectorateChangeResponse.SuccessfullyChanged | _: ElectorateChangeResponse.AlreadyChanged =>
									Maybe.empty
								case _: ElectorateChangeResponse.WaitGhostLeaderIsDemoted[_] =>
									Maybe.empty
								case ElectorateChangeResponse.AskTheLeader(suggested) =>
									val leaderId = suggested.head
									val leaderIndex = remainingTargetNodes.indexOf(leaderId)
									if leaderIndex >= 0 then {
										val chosenLeaderId = remainingTargetNodes.remove(leaderIndex)
										Maybe(chosenLeaderId)
									} else Maybe(takeRandomNode().myId)

								case _: ElectorateChangeResponse.CatchingUp[_] | _: ElectorateChangeResponse.Excluded[_] | _: ElectorateChangeResponse.Secluded[_] | _: ElectorateChangeResponse.Stopped[_] | _: ElectorateChangeResponse.AnotherChangeInProgress[_] =>
									Maybe(takeRandomNode().myId)
								case _: ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted[_] | _: ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted[_] | _: ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted[_] =>
									Maybe.empty
							}
					}
					maybeNextNodeId.fold {
						netSequencer.Keeper(previousResponses)
					} { nextNodeId =>
						val node = thisNet.getNode(nextNodeId)
						val inquire = node.sequencer.Capture_defer(() =>
							node.clusterBridge.boundParticipantInboundPort.requestElectorateChange(electorateChangeRequest, includedParticipants)
						).onBehalfOf(netSequencer)
						for {
							response <- inquire
							recursion <- loop(previousResponses ++ ListMap(node.myId -> response), nextNodeId :: alreadyTriedNodes)
						} yield recursion
					}
				}
			}

			loop(ListMap.empty, Nil)
		}

		/** Gets the [[Id]]s of the [[Node]]s included in the provided electorate mask. */
		def nodesIncludedIn(electorateMask: ElectorateMask): ListSet[Id] = {
			val includedNodes = ListSet.newBuilder[Id]
			var nodeIndex = 0
			while nodeIndex < clusterSize do {
				if electorateMask(nodeIndex) then includedNodes.addOne(nodesIds(nodeIndex))
				nodeIndex += 1
			}
			includedNodes.result()
		}

		//// Consensus services lifecycle management ////

		/** Starts the participants in the Config-new-only set when the leading node active [[ElectorateChange]] changes to a [[JointElectorateChange]].\
		 * In a production environment the nodes wouldn't be started here but before calling [[ConsensusParticipantSdm.ParticipantInboundPort.requestElectorateChange]].
		 * Called by the leading node when its [[Node.clusterBridge.onActiveElectorateChanged]] method is called.\ */
		def onActiveElectorateChanged(change: ElectorateChange[Id], changeIndex: RecordIndex): Unit = {
			netSequencer.run {
				if !isShuttingDown && (change.term > activeElectorateChange.term || change.term == activeElectorateChange.term && changeIndex > indexOfActiveElectorateChange) then {
					scribe.trace(s"Net: onActiveElectorateChanged($change, index=$changeIndex) was called") // when readyToRetireParticipants=$readyToRetireParticipants, quiescedParticipants=$quiescedParticipants ")
					activeElectorateChange = change
					indexOfActiveElectorateChange = changeIndex
					change match {
						case tcc: JointElectorateChange[Id] =>
							for nodeIndex <- 0 until clusterSize do {
								val node = this.getNode(nodeIndex)
								if tcc.newParticipants.contains(node.myId) && !tcc.oldParticipants.contains(node.myId) then {
									node.startIfNotRunning().triggerAndForget(false)
								}
							}
						case _ => // Do nothing.
					}
				}
			}
		}

		/** Starts again a [[Node]] that was just [[QUIESCED]] due to a previous [[ElectorateChange]], if the active [[ElectorateChange]] includes it again.\
		 * Called by the [[QUIESCED]] [[Node]] when its [[Node.clusterBridge.onQuiesced]] method is called. */
		def onNodeQuiesced(node: Node): Unit = {
			netSequencer.run {
				scribe.trace(s"Net: onNodeQuiesced(${node.myId}) was called") // when indexOfActiveElectorateChange=$indexOfActiveElectorateChange, readyToRetireParticipants=$readyToRetireParticipants, quiescedParticipants=$quiescedParticipants ")
				if !isShuttingDown && activeElectorateChange.isActive(node.myId) then {
					node.startIfNotRunning().triggerAndForget(false)
				}
			}
		}

		/**
		 * Attempts to gracefully shut down the network by repeatedly requesting an electorate change to an empty set of participants.\
		 * In order to give the network time to process the request and handle any ongoing communication deterministically, it waits for the network to "settle" between failed attempts.\
		 * The test considers the network settled when either a maximum number of messages have been dispatched (`maxTotalIncrements`) or `stimulusSettlingTime` has passed without any new messages being dispatched.\
		 *
		 * @param maxAttempts The maximum number of electorate change requests before failing the shutdown process.
		 * @param durationBetweenAttempts The duration to wait between attempts to shut down.
		 * @return a [[netSequencer.Task]] yielding [[Maybe.empty]] on success, or a message detailing the failure if `maxAttempts` is reached.
		 */
		def shutDownGracefully(maxAttempts: Int, durationBetweenAttempts: MilliDuration = 9): netSequencer.Capture[Maybe[String]] = {
			netSequencer.checkWithin()

			def loop(failedAttempts: Int): netSequencer.Capture[Maybe[String]] = {
				if failedAttempts == maxAttempts then netSequencer.Keeper(Maybe(s"Net: graceful shutdown failed after $maxAttempts attempts"))
				else {
					val electorateChangeRequestId = createNewElectorateChangeRequestId()
					for {
						responses <- sendsElectorateChangeRequests(nodesIds, electorateChangeRequestId, ListSet.empty)
						maybeErrorMessage <- {
							if responses.exists { response => response._2.isTerminal }
								|| responses.forall { response => response._2.isInstanceOf[ElectorateChangeResponse.Stopped[?]] }
							then {
								scribe.trace(s"Net: Graceful shutdown of the net completed with: ${responses.mkString("[", ", ", "]")}")
								netSequencer.Keeper(Maybe.empty)
							}
							else {
								val attemptNumber = failedAttempts + 1
								scribe.trace(s"Net: Attempt #$attemptNumber to shutdown the net failed with ${responses.mkString("[", ", ", "]")}")
								netSequencer.Capture_delayFlat(netSequencer.newDelaySchedule(durationBetweenAttempts)) { _ => loop(failedAttempts + 1) }
							}
						}
					} yield maybeErrorMessage
				}
			}

			isConfigNoiseEnabled = false
			loop(0)
		}
	}

	/**
	 * Adapts [[ClusterCommandClientSdm]] to the in-memory [[Net]] simulation used by [[ConsensusParticipantSdmTest]].
	 * @param clientId logical identifier of this client stamped on every [[TestClientCommand]].
	 * @param net the network to use.
	 * @param startWithHighestPriorityParticipant determines from which side of the known participants set to seed initial command attempts. */
	private class Client[N <: Net](clientId: String, val net: N, startWithHighestPriorityParticipant: Boolean) {
		/** Triggers [[sendCommandsUntil]] over a [[ClusterCommandClientSdm]] wired to [[net.netSequencer]], converting consensus redirects, fallbacks, and retries into sequential [[TestClientCommand]] submissions until `predicate(commandIndex)` holds or `maxRetries` full rounds are exhausted.
		 * @param predicate termination predicate evaluated before each command index; returns true to stop cleanly.
		 * @param maxRetries maximum number of completed full-round backoffs before reporting that the cluster is stuck.
		 * @return a capture completing with [[Maybe.empty]] once `predicate` holds, or an error description when progress stalls. */
		def sendCommandsUntil(predicate: (commandIndex: Int) => Boolean, maxRetries: Int = 9): net.netSequencer.Capture[Maybe[String]] = {
			val initialKnown = net.nodesIncludedIn(net.initialElectorateMask)
			if initialKnown.isEmpty then net.netSequencer.Keeper(Maybe("The cluster got stuck unable to progress"))
			else {
				val seedParticipants: ListSet[Id] =
					if startWithHighestPriorityParticipant then initialKnown
					else ListSet.from(initialKnown.toSeq.reverse)

				val clientSdm = new ClusterCommandClientSdm {
					override type ParticipantId = Id
					override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
					override type ClientCommand = TestClientCommand
					override type StateMachineResponse = Int
					override type ClientId = String
					override val sequencer: net.netSequencer.type = net.netSequencer
					override def discardClientCommand(command: ClientCommand): Unit = ()

					override protected def newCommandClientTransport(isClosed: () => Boolean): CommandClientTransport =
						new CommandClientTransport {
							private var currentTick: Long = 0L

							override def determineRequestDeadline(command: ClientCommand): RequestDeadline = RequestDeadline.fromRaw(currentTick + maxRetries.toLong + 1L)

							override def isDeadlineReached(deadline: RequestDeadline): Boolean = currentTick >= deadline.toRaw

							override def sendCommand(
								participantId: ParticipantId,
								command: ClientCommand,
								attemptFlag: CommandAttemptFlag,
								deadline: RequestDeadline
							): net.netSequencer.Capture[ResponseToClient] = {
								val receiverNode = net.getNode(participantId)
								scribe.debug(s"Client: Sent command:${command.serial}, attemptFlag:$attemptFlag, to:${receiverNode.myId}")
								net.onBeforeClientCommandSent()

								net.netSequencer
									.Capture_from(receiverNode.sequencer)(receiverNode.sequencer.Capture_defer { () =>
										val inbound = receiverNode.clusterBridge.boundParticipantInboundPort
										if inbound == null then receiverNode.sequencer.Failed(new IllegalStateException(s"Node ${receiverNode.myId} inbound port is null"))
										else inbound.onCommandFromClient(command, attemptFlag)
									})
									.map {
										case receiverNode.Processed(idx, content) =>
											scribe.debug(s"Client: command `${command.serial}` was processed by ${receiverNode.myId} which replied with `$content`.")
											Processed(idx, content)
										case receiverNode.RedirectTo(otherParticipants) =>
											scribe.debug(s"Client: the follower ${receiverNode.myId} redirected the command `${command.serial}` to the leader ${otherParticipants.headOption.getOrElse("<none>")}.")
											RedirectTo(otherParticipants)
										case receiverNode.Unable(nextAttemptFlag, otherParticipants) =>
											scribe.debug(s"Client: the participant ${receiverNode.myId} is unable to process the command `${command.serial}`, nextAttemptFlag=$nextAttemptFlag, otherParticipants=$otherParticipants")
											Unable(nextAttemptFlag, otherParticipants)
									}
							}

							override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken = {
								if wakeUpsDone >= maxRetries then currentTick = deadline.toRaw
								else scribe.debug(s"Client: The command was tried with all the participants. Retrying all again. Attempts done so far: ${wakeUpsDone + 1}.")
								var cancelled = false
								net.netSequencer.run {
									if !cancelled && !isClosed() then callback()
								}
								new WakeUpToken {
									override def cancel(): Unit = cancelled = true
								}
							}

							override def close(): Unit = ()
						}
				}

				val commandClient = new clientSdm.ClusterCommandClient(seedParticipants)

				def sendCommandLoop(commandIndex: Int): net.netSequencer.Capture[Maybe[String]] = {
					if predicate.apply(commandIndex) then {
						commandClient.close()
						net.netSequencer.Keeper(Maybe.empty)
					} else {
						commandClient
							.submit(TestClientCommand(commandIndex, clientId))
							.castTypePath(net.netSequencer)
							.flatMap { _ => sendCommandLoop(commandIndex + 1) }
							.recoverWith {
								case _: TimeoutException =>
									commandClient.close()
									Maybe.some(net.netSequencer.Keeper(Maybe("The cluster got stuck unable to progress")))
								case err =>
									commandClient.close()
									Maybe.some(net.netSequencer.Keeper(Maybe(Option(err.getMessage).getOrElse(err.getClass.getSimpleName))))
							}
					}
				}

				net.netSequencer.Capture_defer[Maybe[String]](() =>
					sendCommandLoop(1)
				)
			}
		}
	}

	/** A callback interface to observe and react to internal state changes within a `Node` (log appends, overwrites, command applications). */
	private trait NodeStateChangesListener {
		/** Called when any entry in the log buffer of a [[Node]] is removed (either overwritten or just truncated).
		 * @param index the [[RecordIndex]] of the first removed entry.
		 * @param firstRemovedRecord the first stored [[Record]] that is removed. */
		def onLogTruncated(index: RecordIndex, firstRemovedRecord: Record): Unit = ()

		/** Called when a [[Record]] is appended to the log buffer. */
		def onRecordAppended(record: Record, index: RecordIndex): Unit = ()

		def onCommandApplied(command: TestClientCommand, index: RecordIndex): Unit = ()
	}

	/** An implementation of the [[ConsensusParticipantSdm]] for testing.
	 * @param myId the identifier of this participant.
	 * @param initialParticipants the initial participant identifiers known to this node.
	 * @param net the network simulation environment.
	 * @param remembersLastAppliedCommandIndex whether the state machine remembers the index of the last applied command.
	 * @param retirementDriveRetryPeriod the retry period for retirement driving.
	 * @param unreachableFollowersRetryPeriod the retry period when followers are unreachable.
	 * @param quiescenceAuthorizationRetryPeriod the retry period for quiescence authorization requests.
	 * @param MAX_RECURSION_DEPTH maximum call depth when recursively applying committed commands or processing learners.
	 * @param logCompactionThreshold maximum number of log entries to retain before triggering compaction.
	 * @param maxInFlightAppendsPerPeer maximum number of in-flight append-records calls per peer.
	 * @param logRetentionAfterSnapshot number of records to retain in the log after compaction. */
	private class Node(
		val myId: Id,
		initialParticipants: Set[Id],
		net: Net,
		val remembersLastAppliedCommandIndex: Boolean,
		retirementDriveRetryPeriod: MilliDuration,
		unreachableFollowersRetryPeriod: MilliDuration,
		quiescenceAuthorizationRetryPeriod: MilliDuration,
		override val MAX_RECURSION_DEPTH: Int,
		val logCompactionThreshold: Int,
		override val maxInFlightAppendsPerPeer: Int,
		val logRetentionAfterSnapshot: Int
	) extends ConsensusParticipantSdm { thisNode =>

		import net.rpc

		override type ParticipantId = Id
		override type ClientCommand = TestClientCommand
		override type StateMachineResponse = Int
		override type ClientId = String

		override val sequencer: ScheduSequen = net.doerProvider.provide(s"node-sequencer-$myId")

		/** [[ByteSource]] wrapper tracking snapshot lifecycle and reporting first disposal back to the owning [[Node]]. */
		final class TrackedSnapshotByteSource(
			val rawBytes: Array[Byte],
			onClose: TrackedSnapshotByteSource => Unit
		) extends ByteSource {
			var closeCount: Int = 0
			private val delegate = new BufferByteSource(java.nio.ByteBuffer.wrap(rawBytes))
			override val size: Long = delegate.size
			override def openAsyncReader(): ByteSource.AsyncReader = delegate.openAsyncReader()
			override def openChannel(): java.nio.channels.ReadableByteChannel = delegate.openChannel()
			override def transferTo(target: java.nio.channels.WritableByteChannel): Long = delegate.transferTo(target)
			override def close(): Unit = {
				closeCount += 1
				if closeCount == 1 then onClose(this)
				delegate.close()
			}
		}

		private val liveCommands = new java.util.IdentityHashMap[TestClientCommand, java.lang.Boolean]()
		private val discardedCommands = new java.util.IdentityHashMap[TestClientCommand, java.lang.Boolean]()
		private val liveSnapshots = new java.util.IdentityHashMap[TrackedSnapshotByteSource, java.lang.Boolean]()

		/** Extracts raw snapshot bytes cleanly regardless of whether `source` is tracked or a plain [[BufferByteSource]]. */
		private def readAllBytesFrom(source: ByteSource): Array[Byte] = {
			source match {
				case tracked: TrackedSnapshotByteSource => tracked.rawBytes
				case bbs: BufferByteSource =>
					val dup = bbs.buffer.duplicate()
					val arr = new Array[Byte](dup.remaining())
					dup.get(arr)
					arr
				case other =>
					val ch = other.openChannel()
					try {
						val out = new java.io.ByteArrayOutputStream()
						val buf = java.nio.ByteBuffer.allocate(1024)
						while ch.read(buf) != -1 do {
							buf.flip()
							while buf.hasRemaining do out.write(buf.get())
							buf.clear()
						}
						out.toByteArray
					} finally ch.close()
			}
		}

		/** Registers a live in-memory [[TestClientCommand]] owned by this node's active runtime or workspace. */
		private def registerLiveCommand(command: TestClientCommand): Unit = {
			liveCommands.put(command, java.lang.Boolean.TRUE)
		}

		/** Registers a live [[TrackedSnapshotByteSource]] owned by this node's active runtime or workspace. */
		private def registerLiveSnapshot(snapshot: TrackedSnapshotByteSource): Unit = {
			liveSnapshots.put(snapshot, java.lang.Boolean.TRUE)
		}

		/** Checks whether this node has zero leaked in-memory commands or unclosed snapshot sources. */
		def checkNoResourceLeaks(): Maybe[String] = {
			sequencer.checkWithin()
			if liveCommands.isEmpty && liveSnapshots.isEmpty then Maybe.empty
			else Maybe(s"$myId(liveCommands=${liveCommands.size()}, liveSnapshots=${liveSnapshots.size()})")
		}

		override def discardClientCommand(command: ClientCommand): Unit = {
			sequencer.checkWithin()
			if discardedCommands.containsKey(command) then {
				throw new AssertionError(s"Node $myId double-discarded command $command")
			}
			if liveCommands.remove(command) eq null then {
				throw new AssertionError(s"Node $myId discarded unowned or unregistered command $command")
			}
			discardedCommands.put(command, java.lang.Boolean.TRUE)
		}

		var statesChangesListener: NodeStateChangesListener = new NodeStateChangesListener() {
			override def onLogTruncated(index: RecordIndex, firstRemovedRecord: Record): Unit = ()
		}

		private var initialNotificationListener: NotificationListener = new DefaultNotificationListener()

		private var _participant: ConsensusParticipant = uninitialized

		inline def isDown: Boolean = _participant eq null

		/** @return the [[ConsensusParticipant]] service instance corresponding to this [[Node]]. */
		inline def participant: ConsensusParticipant = _participant

		/** Initializes this [[Node]]. Does not start the [[ConsensusParticipant]] service. */
		inline def initialize(initialNotificationListener: NotificationListener = DefaultNotificationListener()): Unit = {
			this.initialNotificationListener = initialNotificationListener
		}

		/** Creates the [[ConsensusParticipant]] service instance of this [[Node]]. */
		def startIfNotRunning(): sequencer.Capture[Unit] = {
			sequencer.Capture_apply { () =>
				if isDown || participant.getRoleOrdinal == QUIESCED then {
					scribe.debug(s"node-$myId: about to create the consensus participant service")
					val maybeSeeds = if initialParticipants.contains(myId) then Maybe(initialParticipants) else Maybe.empty
					_participant = ConsensusParticipant(clusterBridge, storage, machine, maybeSeeds, List(initialNotificationListener, notificationScribe))
				} else scribe.debug(s"node-$myId: service creation skipped because it is already running with role ${participant.getRoleOrdinal}.")
			}
		}

		def release(): Unit = {
			sequencer.run {
				_participant = null
				scribe.trace(s"node-$myId: consensus service was released")
			}
		}

		/** A simple [[StateMachine]] implementation that tracks applied commands. */
		object machine extends StateMachine {
			var highestAppliedCommandSerial: Int = 0
			var highestAppliedCommandIndex: RecordIndex = 0

			override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] = {
				sequencer.checkWithin()
				assert(!discardedCommands.containsKey(command), s"Node $myId applied an already-discarded command $command at index $index")
				if index > highestAppliedCommandIndex then highestAppliedCommandIndex = index
				if command.serial > highestAppliedCommandSerial then {
					assert(command.serial - highestAppliedCommandSerial == 1, s"command.serial=${command.serial}, highestAppliedCommandSerial=$highestAppliedCommandSerial")
					highestAppliedCommandSerial = command.serial
				}
				statesChangesListener.onCommandApplied(command, index)
				// TODO add delay
				sequencer.Keeper(command.serial)
			}

			override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
				sequencer.checkWithin()
				if remembersLastAppliedCommandIndex then sequencer.Keeper(highestAppliedCommandIndex)
				else {
					highestAppliedCommandSerial = 0
					highestAppliedCommandIndex = 0
					sequencer.Keeper(0)
				}
			}

			override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
				sequencer.checkWithin()
				// Serialize the applied commands map as a simple byte array
				val bytes = java.io.ByteArrayOutputStream()
				val out = java.io.ObjectOutputStream(bytes)
				out.writeInt(highestAppliedCommandSerial)
				out.writeLong(highestAppliedCommandIndex)
				out.flush()
				val snap = new TrackedSnapshotByteSource(bytes.toByteArray, s => liveSnapshots.remove(s))
				registerLiveSnapshot(snap)
				sequencer.Keeper(snap)
			}

			override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				data match {
					case tracked: TrackedSnapshotByteSource =>
						assert(tracked.closeCount == 0, s"Node $myId installed an already-closed snapshot")
					case _ => ()
				}
				val channel = data.openChannel()
				val in = java.io.ObjectInputStream(java.nio.channels.Channels.newInputStream(channel))
				try {
					highestAppliedCommandSerial = in.readInt()
					highestAppliedCommandIndex = in.readLong()
				} finally {
					in.close()
				}
				sequencer.Capture_ready(Doer.successUnit)
			}
		}

		/**
		 * Test instance and implementation of the [[ClusterBridge]] service interface required by the [[participant]] (the [[ConsensusParticipant]] service corresponding to a [[Node]]).
		 */
		object clusterBridge extends ClusterBridge {
			override val boundParticipantId: ParticipantId = myId

			var boundParticipantInboundPort: ParticipantInboundPort = uninitialized

			override def setBound(participantInboundPort: ParticipantInboundPort): Unit = {
				sequencer.checkWithin()
				this.boundParticipantInboundPort = new ParticipantInboundPort {
					private def cloneAndTrackBatch(batch: IArray[Record]): IArray[Record] = {
						batch.map {
							case cr: CommandRecord[TestClientCommand] @unchecked =>
								val cloned = new TestClientCommand(cr.command.serial, cr.command.clientId)
								registerLiveCommand(cloned)
								CommandRecord(cr.term, cloned)
							case other => other
						}
					}

					override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] = {
						val cloned = new TestClientCommand(command.serial, command.clientId)
						registerLiveCommand(cloned)
						participantInboundPort.onCommandFromClient(cloned, attemptFlag)
					}

					override def onHowAreYou(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[StateInfo] =
						participantInboundPort.onHowAreYou(inquirerId, inquirerInfo)

					override def onRequestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] =
						participantInboundPort.onRequestBallot(inquirerId, inquirerInfo)

					override def onAppendRecords(inquirerId: ParticipantId, inquirerTerm: Term, prevRecordIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] =
						participantInboundPort.onAppendRecords(inquirerId, inquirerTerm, prevRecordIndex, prevRecordTerm, cloneAndTrackBatch(batch), leaderCommit, termAtLeaderCommit)

					override def onInstallSnapshot(inquirerId: ParticipantId, inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
						val clonedSource = new TrackedSnapshotByteSource(readAllBytesFrom(snapshot.stateMachineSnapshot), s => liveSnapshots.remove(s))
						registerLiveSnapshot(clonedSource)
						val clonedSnap = SnapshotData(
							snapshot.lastIncludedRecordIndex,
							snapshot.lastIncludedRecordTerm,
							snapshot.latestElectorateChange,
							snapshot.latestElectorateChangeIndex,
							clonedSource
						)
						participantInboundPort.onInstallSnapshot(inquirerId, inquirerTerm, clonedSnap, cloneAndTrackBatch(batch), leaderCommit, termAtLeaderCommit)
					}

					override def onQuiescencePermitted(grantorId: ParticipantId, indexOfGrantedSec: RecordIndex): Unit =
						participantInboundPort.onQuiescencePermitted(grantorId, indexOfGrantedSec)

					override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[ParticipantId]): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] =
						participantInboundPort.requestElectorateChange(requestId, desiredParticipantsSet)
				}
			}

			/** Called by the [[ConsensusParticipant]] when it is leaving existence. */
			override def removeBound(): Unit = {
				sequencer.checkWithin()
				this.boundParticipantInboundPort = null
			}

			override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"cluster-$boundParticipantId: onElectorateChanged($change, index=$changeIndex, ${RoleOrdinal_nameOf(roleOrdinal)}) called.")
				if roleOrdinal == LEADER then net.onActiveElectorateChanged(change, changeIndex)
			}

			extension (replierId: ParticipantId) {


				override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
					sequencer.checkWithin()
					boundParticipantId.rpc[StateInfo](
						replierId,
						s"HowAreYou(inquirerInfo=$inquirerInfo)"
					) { replierNode =>
						replierNode.clusterBridge.boundParticipantInboundPort.onHowAreYou(boundParticipantId, inquirerInfo)
					}.onBehalfOf(sequencer)
				}

				override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
					sequencer.checkWithin()
					boundParticipantId.rpc[Ballot](
						replierId,
						s"RequestBallot(inquirerId:$inquirerId, inquirerInfo:$inquirerInfo)"
					) { replier =>
						replier.clusterBridge.boundParticipantInboundPort.onRequestBallot(inquirerId, inquirerInfo)
					}.onBehalfOf(sequencer)
				}

				override def appendRecords(inquirerTerm: Term, prevLogIndex: RecordIndex, prevLogTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
					sequencer.checkWithin()
					boundParticipantId.rpc[AppendResult](
						replierId,
						s"AppendRecords(inquirerTerm:$inquirerTerm, previousLogIndex:$prevLogIndex, previousLogTerm:$prevLogTerm, records:${batch.mkString("[", ", ", "]")}, leaderCommit:$leaderCommit, termAtLeaderCommit:$termAtLeaderCommit)"
					) { replier =>
						replier.clusterBridge.boundParticipantInboundPort.onAppendRecords(boundParticipantId, inquirerTerm, prevLogIndex, prevLogTerm, IArray.from(batch), leaderCommit, termAtLeaderCommit)
					}.onBehalfOf(sequencer)
				}

				override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
					sequencer.checkWithin()
					boundParticipantId.rpc[Unit](
						replierId,
						s"PermitQuiesce($indexOfGrantedSec)"
					) { replier =>
						replier.sequencer.Keeper(replier.clusterBridge.boundParticipantInboundPort.onQuiescencePermitted(boundParticipantId, indexOfGrantedSec))
					}.onBehalfOf(sequencer)
				}

				override def installSnapshot(inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
					sequencer.checkWithin()
					boundParticipantId.rpc[AppendResult](
						replierId,
						s"InstallSnapshot(inquirerTerm:$inquirerTerm, snapshot:$snapshot, records:${batch.mkString("[", ", ", "]")}, leaderCommit:$leaderCommit, termAtLeaderCommit:$termAtLeaderCommit)"
					) { replier =>
						replier.clusterBridge.boundParticipantInboundPort.onInstallSnapshot(boundParticipantId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit)
					}.onBehalfOf(sequencer)
				}
			}

			override def getOtherProbableParticipants: ListSet[ParticipantId] = ListSet.from(net.nodesIds) - myId

			override def onQuiesced(motive: Try[String]): Unit = {
				scribe.debug(s"cluster-$myId: `notifyQuiesced` was called with motive=$motive")
				net.onNodeQuiesced(thisNode)
			}

			override def requestWakeUp(reason: WakeUpReason, wakeupsDone: Int, callback: () => Unit): WakeUpToken = {
				val baseDuration = reason match {
					case WakeUpReason.RetirementDriveRetry => retirementDriveRetryPeriod
					case WakeUpReason.UnreachableFollowersRetry => unreachableFollowersRetryPeriod
					case WakeUpReason.QuiescenceAuthorizationRetry => quiescenceAuthorizationRetryPeriod
					case WakeUpReason.ReplicationLoopRetry => unreachableFollowersRetryPeriod
				}
				val delaySchedule: sequencer.Schedule = sequencer.newDelaySchedule(baseDuration * (wakeupsDone + 1))
				object token extends WakeUpToken, (sequencer.Schedule => Unit) {

					override def cancel(): Unit = {
						sequencer.cancel(delaySchedule)
					}

					override def apply(schedule: sequencer.Schedule): Unit =
						callback()
				}
				sequencer.schedule(delaySchedule)(token)
				token
			}
		}

		/**
		 * Test instance and implementation of the [[Storage]] service interface required by the [[participant]] (the [[ConsensusParticipant]] service corresponding to a [[Node]]).
		 * Uses an in-memory [[TestWorkspace]] for storing the participant's log and state.
		 */
		object storage extends Storage {
			private var savedMemory: WS = TestWorkspace()
			private[ConsensusParticipantSdmTest] var activeWorkspace: WS | Null = null

			/** Returns the active working [[TestWorkspace]] while mounted, or the durable [[savedMemory]] snapshot between restarts. */
			private[ConsensusParticipantSdmTest] def memory: WS = {
				if activeWorkspace ne null then activeWorkspace.nn else savedMemory
			}

			override def load: sequencer.Capture[WS] = {
				sequencer.checkWithin()
				val loaded = savedMemory.deepCopy(registerInNodeTracker = true)
				activeWorkspace = loaded
				sequencer.Keeper(loaded)
			} // TODO add a delay

			override def save(workspace: WS): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				savedMemory = workspace.deepCopy(registerInNodeTracker = false)
				sequencer.Keeper(Doer.successUnit) // TODO add a delay
			}
		}

		override type WS = TestWorkspace

		/**
		 * Test implementation of [[Workspace]]
		 */
		class TestWorkspace extends Workspace {
			private var currentTerm: Term = PRE_INIT
			private var _votedFor: Maybe[ParticipantId] = Maybe.empty
			private val logBuffer: mutable.ArrayBuffer[Record] = mutable.ArrayBuffer.empty
			private var _logBufferOffset: RecordIndex = 1
			private var maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

			/** Invokes `retire` for each unique evicted [[CommandRecord.command]] not aliased in `retained`. */
			private def discardEvicted(evicted: IterableOnce[Record], retained: collection.Seq[Record], retire: ClientCommand => Unit = discardClientCommand): Unit = {
				val evictedSeen = new java.util.IdentityHashMap[ClientCommand, java.lang.Boolean]()
				evicted.iterator.foreach {
					case commandRecord: CommandRecord[ClientCommand] @unchecked =>
						if !evictedSeen.containsKey(commandRecord.command) then {
							evictedSeen.put(commandRecord.command, java.lang.Boolean.TRUE)
							val stillRetained = retained.exists {
								case retainedRecord: CommandRecord[ClientCommand] @unchecked => retainedRecord.command eq commandRecord.command
								case _ => false
							}
							if !stillRetained then retire(commandRecord.command)
						}
					case _ => ()
				}
			}

			override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = {
				sequencer.checkWithin()
				maybeLatestSnapshot
			}

			override def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
				sequencer.checkWithin()
				ConsensusStorageCdm.countBasedCompactionRetention(
					_logBufferOffset,
					highestAppliedCommandIndex,
					logCompactionThreshold,
					logRetentionAfterSnapshot
				)
			}

			override def getCurrentTerm: Term = {
				sequencer.checkWithin()
				currentTerm
			}

			override def setCurrentTerm(term: Term): Unit = {
				sequencer.checkWithin()
				if term != currentTerm then _votedFor = Maybe.empty
				currentTerm = term
			}

			override def getVotedFor: Maybe[ParticipantId] = {
				sequencer.checkWithin()
				_votedFor
			}

			override def setVotedFor(votedFor: Maybe[ParticipantId]): Unit = {
				sequencer.checkWithin()
				_votedFor = votedFor
			}

			override def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
				sequencer.checkWithin()
				currentTerm = term
				_votedFor = votedFor
			}

			override def logBufferOffset: RecordIndex = {
				sequencer.checkWithin()
				_logBufferOffset
			}

			override def firstEmptyRecordIndex: RecordIndex = {
				sequencer.checkWithin()
				_logBufferOffset + logBuffer.size
			}

			override def getRecordAt(index: RecordIndex): Record = {
				sequencer.checkWithin()
				logBuffer((index - _logBufferOffset).toInt)
			}

			override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
				sequencer.checkWithin()
				val fromIndex = (from - logBufferOffset).toInt
				val untilIndex = (until - logBufferOffset).toInt
				val len = untilIndex - fromIndex
				if len <= 0 then IArray.empty
				else {
					val array = new Array[Record](len)
					Array.copy(logBuffer.toArray, fromIndex, array, 0, len)
					IArray.unsafeFromArray(array)
				}
			}

			override def appendRecord(record: Record): Unit = {
				sequencer.checkWithin()
				val index = firstEmptyRecordIndex
				logBuffer.addOne(record)
				statesChangesListener.onRecordAppended(record, index)
			}

			override def truncateSuffix(fromIndex: RecordIndex): Unit = {
				sequencer.checkWithin()
				val writeIndex = (fromIndex - _logBufferOffset).toInt
				if writeIndex < logBuffer.size then {
					val firstRemovedRecord = logBuffer(writeIndex)
					statesChangesListener.onLogTruncated(fromIndex, firstRemovedRecord)
					val retained = logBuffer.slice(0, writeIndex)
					val evicted = logBuffer.slice(writeIndex, logBuffer.size)
					logBuffer.takeInPlace(writeIndex)
					discardEvicted(evicted, retained)
				}
			}

			override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
				sequencer.checkWithin()
				val evicted = logBuffer.toArray
				logBuffer.clear()
				logBuffer.addAll(tailRecords)
				discardEvicted(evicted, tailRecords, retireEvictedCommand)
				// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
				maybeLatestSnapshot = Maybe(snapshot)
				val newOffset = snapshot.lastIncludedRecordIndex + 1
				_logBufferOffset = newOffset
			}

			override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
				sequencer.checkWithin()
				val newOffset = snapshot.lastIncludedRecordIndex + 1
				val dropCount = (newOffset - _logBufferOffset).toInt
				if dropCount > 0 then {
					val actualDrop = dropCount.min(logBuffer.size)
					val evicted = logBuffer.slice(0, actualDrop)
					if dropCount >= logBuffer.size then logBuffer.clear()
					else logBuffer.dropInPlace(dropCount)
					_logBufferOffset = newOffset
					discardEvicted(evicted, logBuffer)
				}
				// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
				maybeLatestSnapshot = Maybe(snapshot)
			}

			override def release(): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				scribe.debug(s"workspace-$myId: was released")
				val remaining = logBuffer.toArray
				logBuffer.clear()
				discardEvicted(remaining, Array.empty[Record])
				maybeLatestSnapshot.foreach(_.stateMachineSnapshot.close())
				maybeLatestSnapshot = Maybe.empty
				if storage.activeWorkspace eq this then storage.activeWorkspace = null
				sequencer.Capture_unit
			}

			/** Creates an isolated deep copy of this workspace to prevent aliasing between working memory and durable storage.
			 * @param registerInNodeTracker when `true`, registers cloned commands and snapshots as live resources owned by the loading node; when `false`, copies into un-tracked durable storage. */
			def deepCopy(registerInNodeTracker: Boolean = false): TestWorkspace = {
				val cp = new TestWorkspace()
				cp.currentTerm = this.currentTerm
				cp._votedFor = this._votedFor
				cp._logBufferOffset = this._logBufferOffset
				this.logBuffer.foreach {
					case cr: CommandRecord[TestClientCommand] @unchecked =>
						val clonedCmd = new TestClientCommand(cr.command.serial, cr.command.clientId)
						if registerInNodeTracker then registerLiveCommand(clonedCmd)
						cp.logBuffer.addOne(CommandRecord(cr.term, clonedCmd))
					case other =>
						cp.logBuffer.addOne(other)
				}
				cp.maybeLatestSnapshot = this.maybeLatestSnapshot.map { snap =>
					val rawBytes = readAllBytesFrom(snap.stateMachineSnapshot)
					val copiedSource: ByteSource =
						if registerInNodeTracker then {
							val tracked = new TrackedSnapshotByteSource(rawBytes, s => liveSnapshots.remove(s))
							registerLiveSnapshot(tracked)
							tracked
						} else new BufferByteSource(java.nio.ByteBuffer.wrap(rawBytes))
					SnapshotData(
						snap.lastIncludedRecordIndex,
						snap.lastIncludedRecordTerm,
						snap.latestElectorateChange,
						snap.latestElectorateChangeIndex,
						copiedSource
					)
				}
				cp
			}
		}

		object notificationScribe extends NotificationListener {
			override def onStarting(previous: RoleOrdinal): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: is starting.")
			}

			override def onStarted(previous: RoleOrdinal, term: Term, initialElectorateChange: ElectorateChange[ParticipantId], isSeed: Boolean): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: completed the start-up with: previousRole=$previous, term=$term, initialElectorateChange=$initialElectorateChange, isSeed=$isSeed")
			}

			override def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became quiesced from ${RoleOrdinal_nameOf(previous)} during term $term because $motive.")
			}

			override def onJoining(previous: RoleOrdinal): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: is catching-up to join.")
			}

			override def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became isolated from ${RoleOrdinal_nameOf(previous)} during term $term.")
			}

			override def onBecameCandidate(previous: RoleOrdinal, term: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became candidate from ${RoleOrdinal_nameOf(previous)} during term $term.")
			}

			override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became follower of $leaderId from ${RoleOrdinal_nameOf(previous)} during term $term")
			}

			override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became leader of term $term from ${RoleOrdinal_nameOf(previous)}")
			}

			override def onAbdicating(term: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: is handing off the leadership. The term $term is over.")
			}

			override def onRetiring(previous: RoleOrdinal, term: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: became retiree from ${RoleOrdinal_nameOf(previous)} at @$term.")
			}

			override def onRoleLeft(left: RoleOrdinal, term: Term): Unit = ()

			override def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: commitIndex changed from $previous to $current as ${RoleOrdinal_nameOf(as)} @$at}")
			}

			override def onCommandApplied(appliedCommandIndex: RecordIndex, appliedCommandTerm: Term): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: the command at index $appliedCommandIndex and term $appliedCommandTerm was applied to the state machine.")
			}

			override def onActiveElectorateChanged(currentRole: RoleOrdinal, currentTerm: Term, electorateChangeIndex: RecordIndex, electorateChange: ElectorateChange[ParticipantId]): Unit = {
				sequencer.checkWithin()
				scribe.debug(s"scribe-$myId: the active electorate has changed: currentBehavior=$currentRole, currentTerm=$currentTerm, changeIndex=$electorateChangeIndex, electorateChange=$electorateChange")
			}
		}
	}


	/** Helper to create and initialize [[Node]]s.
	 * @param net the [[Net]] where the created [[Node]] instances will be added.
	 * @param weakReferencesHolder a collection to which the created instances of [[NotificationListener]] are added in order to avoid being garbage-collected.
	 * @param remembersLastAppliedCommandIndex whether the state machine remembers the index of the last applied command.
	 * @param retirementDriveRetryPeriod the retry period for retirement driving.
	 * @param unreachableFollowersRetryPeriod the retry period when followers are unreachable.
	 * @param quiescenceAuthorizationRetryPeriod the retry period for quiescence authorization requests.
	 * @param MAX_RECURSION_DEPTH maximum call depth when recursively applying committed commands or processing learners.
	 * @param logCompactionThreshold maximum number of log entries to retain before triggering compaction.
	 * @param maxInFlightAppendsPerPeer maximum number of in-flight append-records calls per peer.
	 * @param logRetentionAfterSnapshot number of records to retain in the log after compaction.
	 * @param notificationListenerBuilder a function that takes the new [[Node]] and builds the [[NotificationListener]] to be passed to its [[ConsensusParticipantSdm.ConsensusParticipant]] service constructor. */
	private def createAndInitializeNodes[N <: Net](
		net: N,
		weakReferencesHolder: mutable.Buffer[AnyRef],
		remembersLastAppliedCommandIndex: Boolean,
		retirementDriveRetryPeriod: MilliDuration,
		unreachableFollowersRetryPeriod: MilliDuration,
		quiescenceAuthorizationRetryPeriod: MilliDuration,
		MAX_RECURSION_DEPTH: Int,
		logCompactionThreshold: Int,
		maxInFlightAppendsPerPeer: Int,
		logRetentionAfterSnapshot: Int
	)(notificationListenerBuilder: (node: Node) => node.NotificationListener): Unit = {

		val initialParticipants = net.nodesIncludedIn(net.initialElectorateMask)
		for id <- net.nodesIds do {
			val node = Node(
				id,
				initialParticipants,
				net,
				remembersLastAppliedCommandIndex,
				retirementDriveRetryPeriod,
				unreachableFollowersRetryPeriod,
				quiescenceAuthorizationRetryPeriod,
				MAX_RECURSION_DEPTH,
				logCompactionThreshold,
				maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot
			)
			net.addNode(node)
			val nl = notificationListenerBuilder(node)
			weakReferencesHolder.addOne(nl)
			node.initialize(nl)
		}
	}

	/** This is the core logic for verifying the correctness of the consensus algorithm. It sets up a simulated environment and then actively checks several critical invariants:
	 *  - Leader Append-Only: Ensures that a leader never overwrites or deletes entries in its log, only appends.
	 *  - Log Matching: Verifies that if two logs contain an entry with the same index and term, then the logs are identical up through that index.
	 *  - State Machine Safety: Guarantees that if a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index.
	 *  - Election Safety: Asserts that at most one leader can be elected in a given term.
	 *  - Leader Completeness: Confirms that if a log entry is committed in a given term, then that entry will be present in the logs of the leaders for all higher-numbered terms.
	 *
	 * These invariants are checked using the `NodeStateChangesListener` and by comparing the state across multiple simulated nodes. If any invariant is violated, the test fails immediately via a `Promise.tryFailure`.
	 * @param net the [[Net]] simulation environment.
	 * @param startWithHighestPriorityParticipant whether the client starts by communicating with the highest priority participant.
	 * @param remembersLastAppliedCommandIndex whether the state machine remembers the index of the last applied command.
	 * @param numberOfCommandsToSend total number of client commands to submit.
	 * @param maxRetries maximum retry attempts for client commands and graceful shutdown.
	 * @param retirementDriveRetryPeriod the retry period for retirement driving.
	 * @param unreachableFollowersRetryPeriod the retry period when followers are unreachable.
	 * @param quiescenceAuthorizationRetryPeriod the retry period for quiescence authorization requests.
	 * @param electorateChangeRetryPeriod the retry period for electorate changes during shutdown.
	 * @param MAX_RECURSION_DEPTH maximum call depth when recursively applying committed commands or processing learners.
	 * @param logCompactionThreshold maximum number of log entries to retain before triggering compaction.
	 * @param maxInFlightAppendsPerPeer maximum number of in-flight append-records calls per peer.
	 * @param logRetentionAfterSnapshot number of records to retain in the log after compaction. */
	private def testAllInvariants(
		net: Net,
		startWithHighestPriorityParticipant: Boolean,
		remembersLastAppliedCommandIndex: Boolean = false,
		numberOfCommandsToSend: Int = 20,
		maxRetries: Int = 20,
		retirementDriveRetryPeriod: MilliDuration = 10,
		unreachableFollowersRetryPeriod: MilliDuration = 10,
		quiescenceAuthorizationRetryPeriod: MilliDuration = 10,
		electorateChangeRetryPeriod: MilliDuration = 100,
		MAX_RECURSION_DEPTH: Int = 1,
		logCompactionThreshold: Int = 5,
		maxInFlightAppendsPerPeer: Int = 1,
		logRetentionAfterSnapshot: Int = 0
	): Future[Unit] = {
		val promise = Promise[Unit]()
		val clusterSize = net.clusterSize
		val netRandomnessSeed = net.randomnessSeed
		scribe.info(s"\n----------------\nBegin: clusterSize=$clusterSize, initialConfig=${net.initialElectorateMask.mkString("[", ", ", "]")}, startWithHighestPriorityParticipant=$startWithHighestPriorityParticipant, netRandomnessSeed=$netRandomnessSeed, remembersLastAppliedCommandIndex=$remembersLastAppliedCommandIndex, maxRecursionDepth=$MAX_RECURSION_DEPTH, logCompactionThreshold=$logCompactionThreshold, maxInFlightAppendsPerPeer=$maxInFlightAppendsPerPeer, logRetentionAfterSnapshot=$logRetentionAfterSnapshot\n($numberOfCommandsToSend, $clusterSize, $startWithHighestPriorityParticipant, ${netRandomnessSeed}L, $remembersLastAppliedCommandIndex, $MAX_RECURSION_DEPTH, $logCompactionThreshold, $maxInFlightAppendsPerPeer, $logRetentionAfterSnapshot),")
		val weakReferencesHolder = mutable.Buffer.empty[AnyRef]
		val leaderNodeByTerm: mutable.SortedMap[Term, Node] = mutable.SortedMap.empty
		val committedRecordsByNodeIndex: Array[mutable.Buffer[Record | None.type]] = Array.fill(clusterSize)(mutable.Buffer.empty)
		val appliedCommandsByNodeIndex: Array[mutable.SortedMap[Int, TestClientCommand]] = Array.fill(clusterSize)(mutable.SortedMap.empty)

		createAndInitializeNodes(
			net,
			weakReferencesHolder,
			remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
			retirementDriveRetryPeriod = retirementDriveRetryPeriod,
			unreachableFollowersRetryPeriod = unreachableFollowersRetryPeriod,
			quiescenceAuthorizationRetryPeriod = quiescenceAuthorizationRetryPeriod,
			MAX_RECURSION_DEPTH = MAX_RECURSION_DEPTH,
			logCompactionThreshold = logCompactionThreshold,
			maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
			logRetentionAfterSnapshot = logRetentionAfterSnapshot
		) { node =>
			node.statesChangesListener = new NodeStateChangesListener() {
				override def onLogTruncated(index: RecordIndex, firstRemovedRecord: Record): Unit = {
					// Defer the check to let the updating execution to complete the atomic changes.
					node.sequencer.run {
						// Checks Leader Append-Only: a leader never overwrites or deletes entries in its log
						if node.participant.getRoleOrdinal == LEADER then promise.tryFailure(new AssertionError(s"The participant ${node.myId} broke the 'append only rule' by truncating its log at index $index. Removed record: $firstRemovedRecord."))
					}
				}

				override def onRecordAppended(record: Record, index: RecordIndex): Unit = {
					// Checks Log Matching: if two logs contain an entry with the same index and term, then the logs are identical in all entries up through the given index. §5.3
					val thisNodeMemory = node.storage.memory
					val thisNodeFrom = thisNodeMemory.logBufferOffset.toInt
					val thisNodeUntil = thisNodeMemory.firstEmptyRecordIndex.toInt
					val thisNodeRecords = thisNodeMemory.getRecordsBetween(thisNodeFrom, thisNodeUntil)

					for nodeIndex <- 0 until clusterSize do {
						val otherNode = net.getNode(nodeIndex)
						if otherNode ne node then {
							otherNode.sequencer.run {
								val otherNodeMemory = otherNode.storage.memory
								val otherNodeFrom = otherNodeMemory.logBufferOffset.toInt
								val otherNodeUntil = otherNodeMemory.firstEmptyRecordIndex.toInt
								val otherNodeRecords = otherNodeMemory.getRecordsBetween(otherNodeFrom, otherNodeUntil)

								val maxFrom = math.max(thisNodeFrom, otherNodeFrom)
								val minUntil = math.min(thisNodeUntil, otherNodeUntil)
								// Find the last record with same term.								
								var indexOfLastRecordWithSameTerm = minUntil - 1
								while indexOfLastRecordWithSameTerm >= maxFrom && otherNodeRecords(indexOfLastRecordWithSameTerm - otherNodeFrom).term != thisNodeRecords(indexOfLastRecordWithSameTerm - thisNodeFrom).term do indexOfLastRecordWithSameTerm -= 1
								// Check all records up to that record index are identical.
								for index <- maxFrom to indexOfLastRecordWithSameTerm do {
									if otherNodeRecords(index - otherNodeFrom) != thisNodeRecords(index - thisNodeFrom) then promise.tryFailure(new AssertionError(s"The logs of nodes ${node.myId} and ${otherNode.myId} are not identical in all entries up through $indexOfLastRecordWithSameTerm despite the records at that index have the same term. ${node.myId}: from=$thisNodeFrom, records=${thisNodeRecords.mkString("[", ", ", "]")}; ${otherNode.myId}: from=$otherNodeFrom, records=${otherNodeRecords.mkString("[", ", ", "]")}"))
								}
							}
						}
					}
				}

				override def onCommandApplied(command: TestClientCommand, index: RecordIndex): Unit = {
					// Checks State Machine Safety: if a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index. §5.4.3
					val commandsAppliedToThisNode = appliedCommandsByNodeIndex(net.indexOf(node.myId))
					commandsAppliedToThisNode.get(index.toInt) match {
						case Some(previouslyAppliedCommand) =>
							if command != previouslyAppliedCommand then promise.tryFailure(new AssertionError(s"Two different commands with same log index were applied to the node ${node.myId}: previous=$previouslyAppliedCommand, new=$command"))
						case None =>
							commandsAppliedToThisNode(index.toInt) = command
					}

					for nodeIndex <- 0 until clusterSize do {
						val otherNode = net.getNode(nodeIndex)
						if otherNode ne node then {
							otherNode.sequencer.run {
								val commandsAppliedToTheOtherNode = appliedCommandsByNodeIndex(net.indexOf(otherNode.myId))
								commandsAppliedToTheOtherNode.get(index.toInt).foreach { commandAppliedToTheOtherNode =>
									if commandAppliedToTheOtherNode != command then promise.tryFailure(new AssertionError(s"The node ${node.myId} applied the command $command at index $index, which is different from the command $commandAppliedToTheOtherNode applied at the same index in node ${otherNode.myId}."))
								}
							}
						}
					}
				}
			}
			new node.DefaultNotificationListener() {
				override def onStarting(previous: RoleOrdinal): Unit = {
					if !node.remembersLastAppliedCommandIndex then {
						committedRecordsByNodeIndex(net.indexOf(node.myId)).clear()
						appliedCommandsByNodeIndex(net.indexOf(node.myId)).clear()
					}
				}

				override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = {
					// Checks Election Safety: at most one leader can be elected in a given term. §5.2
					leaderNodeByTerm.get(term) match {
						case Some(firstOwner) => promise.tryFailure(new AssertionError(s"Node ${node.myId} became leader at term $term despite node ${firstOwner.myId} was a leader of the same term before."))
						case None => leaderNodeByTerm.put(term, node)
					}
				}

				override def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit = {
					// Checks Leader Completeness: if a log entry is committed in a given term, then that entry will be present in the logs of the leaders for all higher-numbered terms. §5.4
					val thisNodeCommittedRecordsMemory = committedRecordsByNodeIndex(net.indexOf(node.myId))
					val thisNodeLogBufferOffset = node.storage.memory.logBufferOffset

					// Validate consistency for any overlapping records that were already recorded before restart/re-join
					val indexOfFirstRecordToCheck = (previous + 1).max(thisNodeLogBufferOffset) // clamped by the logBufferOffset to skip records that predate the last snapshot
					val indexOfLastRecordToCheck = current.min(thisNodeCommittedRecordsMemory.size.toLong) // clamped by the base1-index of the last record memorized in the parallel memory (which has base0).
					var checkIdx = indexOfFirstRecordToCheck
					while checkIdx <= indexOfLastRecordToCheck do {
						thisNodeCommittedRecordsMemory(checkIdx.toInt - 1) match {
							case contentInParallelMemory: Record =>
								val contentInStorage = node.storage.memory.getRecordAt(checkIdx)
								if contentInStorage != contentInParallelMemory then {
									promise.tryFailure(new AssertionError(s"Node ${node.myId} committed a different record at index $checkIdx after restart: previous=$contentInParallelMemory, current=$contentInStorage"))
								}
							case None => ()
						}
						checkIdx += 1
					}

					// Memorize the committed records in the parallel memory, filling potential holes with `None`.
					// Append only newly committed records beyond the previously recorded memory size
					val indexOfFirstRecordToAppendToParallelMemory = indexOfFirstRecordToCheck.max(thisNodeCommittedRecordsMemory.size + 1L)
					if indexOfFirstRecordToAppendToParallelMemory <= current then {
						val indexOfFirstRecordToAppendToParallelMemoryBase0 = indexOfFirstRecordToAppendToParallelMemory.toInt - 1
						val holeLength = indexOfFirstRecordToAppendToParallelMemoryBase0 - thisNodeCommittedRecordsMemory.size
						if holeLength > 0 then thisNodeCommittedRecordsMemory.addAll(Iterable.fill(holeLength)(None))
						val newCommittedRecords = node.storage.memory.getRecordsBetween(indexOfFirstRecordToAppendToParallelMemory, current + 1)
						thisNodeCommittedRecordsMemory.addAll(newCommittedRecords)
					}

					if as == LEADER then {
						// Check that records committed in the past by other nodes are present in the leader's log.
						val thisNodeMemory = node.storage.memory
						for nodeIndex <- 0 until clusterSize do {
							val otherNode = net.getNode(nodeIndex)
							if otherNode ne node then {
								val otherNodeCommittedRecordsMemory = committedRecordsByNodeIndex(nodeIndex)
								for (otherNodeCommittedRecord, recordIndexBase0) <- otherNodeCommittedRecordsMemory.zipWithIndex do {
									otherNodeCommittedRecord match {
										case None => ()
										case otherNodeCommittedRecord: Record =>
											val recordIndex = recordIndexBase0 + 1L
											if recordIndexBase0 < thisNodeCommittedRecordsMemory.size then {
												thisNodeCommittedRecordsMemory(recordIndexBase0) match {
													case None => ()
													case leaderCommittedRecord: Record =>
														if leaderCommittedRecord != otherNodeCommittedRecord then {
															promise.tryFailure(new AssertionError(s"Node ${otherNode.myId} has a committed record at index $recordIndex that differs from the record of the current leader ${node.myId}, which breaks the \"Leader completeness\" invariant. The committed records of each are: ${otherNode.myId} -> $otherNodeCommittedRecordsMemory; ${node.myId} -> $thisNodeCommittedRecordsMemory"))
														}
												}
											}
											// If a peer has committed records with higher index than this node commitIndex, they must either have a higher term (this node was deposed) or already exist identically in this leader's durable log.
											else if otherNodeCommittedRecord.term <= at then {
												if recordIndex >= thisNodeMemory.firstEmptyRecordIndex then {
													promise.tryFailure(new AssertionError(s"Node ${otherNode.myId} has committed record at index $recordIndex (term ${otherNodeCommittedRecord.term} <= $at) missing from leader ${node.myId}'s log (firstEmptyRecordIndex=${thisNodeMemory.firstEmptyRecordIndex}), which breaks the \"Leader completeness\" invariant."))
												} else if recordIndex >= thisNodeLogBufferOffset then {
													val leaderLogRecord = thisNodeMemory.getRecordAt(recordIndex)
													if leaderLogRecord != otherNodeCommittedRecord then {
														promise.tryFailure(new AssertionError(s"Node ${otherNode.myId} has committed record at index $recordIndex that differs from leader ${node.myId}'s log record, which breaks the \"Leader completeness\" invariant: ${otherNode.myId} -> $otherNodeCommittedRecord; ${node.myId} -> $leaderLogRecord"))
													}
												}
											}
									}
								}
							}
						}
					}
				}
			}
		}

		net.netSequencer.run {
			for {
				_ <- net.startAllNodes
				client = Client[net.type]("A", net, startWithHighestPriorityParticipant)
				maybeCommandErrorMsg <- client.sendCommandsUntil(commandIndex => commandIndex > numberOfCommandsToSend || promise.isCompleted, maxRetries)
				maybeErrorMsg <- maybeCommandErrorMsg.fold {
					val maxAuthAttempts = net.getNode(0).MAX_PERMIT_QUIESCENCE_RETRIES
					val authTotalTime = quiescenceAuthorizationRetryPeriod * (maxAuthAttempts + 1) * (maxAuthAttempts + 2) / 2
					val maxDriveAttempts = net.getNode(0).retiringParticipantMaxRetriesUnderEmptyElectorate
					val driveTotalTime = retirementDriveRetryPeriod * (maxDriveAttempts + 1) * (maxDriveAttempts + 2) / 2
					val maxNodeSettleTime = (authTotalTime + driveTotalTime) * net.clusterSize
					for {
						shutdownErr <- net.shutDownGracefully(maxRetries, maxNodeSettleTime)
						leakCheckErr <- shutdownErr.fold(net.quiesceAndVerifyNoResourceLeaks())(err => net.netSequencer.Keeper(Maybe(err)))
					} yield leakCheckErr
				} { errorMsg =>
					net.netSequencer.Keeper(Maybe(errorMsg))
				}
			} do maybeErrorMsg.fold(promise.tryComplete(Success(())))(errorMsg => promise.tryFailure(new AssertionError(errorMsg)))
		}

		promise.future.andThen { tr =>
			val header = "**** TEST COMPLETED! **** Stopping the Net. Result:"
			tr.fold(
				e => scribe.trace(s"$header failed with:", e),
				_ => scribe.trace(s"$header passed successfully")
			)
			net.stop()
				.toFuture()
				.map(_ => ())
		}
	}

	// A simple test to remind the user to run tests with assertions enabled (`-ea` VM option)
	test("assertions are enabled") {
		if !ConsensusParticipantSdm.assertionsEnabled then println("Enable assertions for all test to detect more bugs by adding the the -ea VM option.")
		if ConsensusParticipantSdm.assertionsEnabled then Future.successful(()) else Future.failed(new RuntimeException(""))
	}

	/** Randomizable configuration parameters for a [[Node]].
	 * @param remembersLastAppliedCommandIndex whether the state machine remembers the index of the last applied command.
	 * @param maxRecursionDepth maximum call depth when recursively applying committed commands or processing learners.
	 * @param logCompactionThreshold maximum number of log entries to retain before triggering compaction.
	 * @param maxInFlightAppendsPerPeer maximum number of in-flight append-records calls per peer.
	 * @param logRetentionAfterSnapshot number of records to retain in the log after compaction. */
	private case class NodeConfig(
		remembersLastAppliedCommandIndex: Boolean,
		maxRecursionDepth: Int,
		logCompactionThreshold: Int,
		maxInFlightAppendsPerPeer: Int,
		logRetentionAfterSnapshot: Int
	)

	/** ScalaCheck generator for [[NodeConfig]]. */
	private val genNodeConfig: Gen[NodeConfig] = for {
		remembersLastAppliedCommandIndex <- Gen.oneOf(true, false)
		maxRecursionDepth <- Gen.oneOf(0, 1, 9)
		logCompactionThreshold <- Gen.oneOf(3, 5)
		maxInFlightAppendsPerPeer <- Gen.oneOf(1, 2, 9)
		logRetentionAfterSnapshot <- Gen.oneOf(0, 1, 3)
	} yield NodeConfig(
		remembersLastAppliedCommandIndex,
		maxRecursionDepth,
		logCompactionThreshold,
		maxInFlightAppendsPerPeer,
		logRetentionAfterSnapshot
	)

	// A property-based test that runs many simulations with varying cluster sizes, starting participants, and random seeds, but *without* injecting electorate changes.
	test("All invariants must comply - without electorate changes noise".ignore) {
		scribe.Logger.root.withMinimumLevel(Level.Info).replace()
		inline val numberOfCommandsToSend = 10
		PropF.forAllNoShrinkF(
			Gen.choose(2, 7),
			Gen.oneOf(true, false),
			Gen.long,
			genNodeConfig
		) { (clusterSize, startWithHighestPriorityParticipant, netRandomnessSeed, nodeConfig) =>
			val net = new Net(clusterSize, randomnessSeed = netRandomnessSeed, requestFailurePercentage = 10, responseFailurePercentage = 10, electorateChangeBeforeRequestDelivered_probability = 0, electorateChangeBeforeResponseDelivered_probability = 0, electorateChangeAfterResponseDelivered_probability = 0)
			testAllInvariants(
				net,
				startWithHighestPriorityParticipant,
				remembersLastAppliedCommandIndex = nodeConfig.remembersLastAppliedCommandIndex,
				numberOfCommandsToSend = numberOfCommandsToSend,
				maxRetries = 15,
				retirementDriveRetryPeriod = clusterSize * 10,
				unreachableFollowersRetryPeriod = clusterSize * 10,
				quiescenceAuthorizationRetryPeriod = clusterSize * 10,
				electorateChangeRetryPeriod = clusterSize * 100,
				MAX_RECURSION_DEPTH = nodeConfig.maxRecursionDepth,
				logCompactionThreshold = nodeConfig.logCompactionThreshold,
				maxInFlightAppendsPerPeer = nodeConfig.maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot = nodeConfig.logRetentionAfterSnapshot
			)
		}
	}

	test("Previous failing cases") {
		scribe.Logger.root.withMinimumLevel(Level.Info).replace()
		type FailingCase = (
			numberOfCommandsToSend: Int,
			clusterSize: Int,
			startWithHighestPriorityParticipant: Boolean,
			netRandomnessSeed: Long,
			remembersLastAppliedCommandIndex: Boolean,
			maxRecursionDepth: Int,
			logCompactionThreshold: Int,
			maxInFlightAppendsPerPeer: Int,
			logRetentionAfterSnapshot: Int
		)
		val failingCases = Seq[FailingCase](
			(30, 1, true, 8391463564457489113L, false, 9, 3, 9, 3),
			(30, 6, true, -6953101425081795759L, false, 0, 5, 1, 0),
			(30, 4, true, 6565188240402498618L, true, 0, 3, 9, 0),
			(30, 3, true, 1494279300139860962L, false, 0, 5, 9, 0),
			(30, 6, false, 5418681597785684599L, false, 1, 5, 9, 3),
			(30, 2, true, -3834115379994352266L, false, 1, 5, 9, 0),
			(30, 4, true, -2499323556213279510L, false, 1, 5, 1, 0),
			(30, 4, true, -7641283460342501667L, true, 0, 3, 1, 1), // Primary state touched in wrong place
			(30, 6, false, -7096462650479832304L, false, 9, 3, 1, 0),
			(30, 3, true, -4148517921068024394L, false, 0, 5, 1, 0),
			(30, 2, false, -5783341547509500611L, true, 9, 3, 9, 3),
			(30, 10, true, 4021753203816662023L, false, 0, 5, 2, 0),
			(30, 8, true, 4118164278127760845L, true, 1, 3, 9, 3),
			(30, 10, true, -2595686814493846026L, true, 0, 3, 9, 3),
			(30, 9, false, -5356717205083865951L, false, 0, 5, 2, 1), // The super sample that exposed 4 bugs.
			(30, 5, true, -6412920902264911829L, false, 9, 3, 9, 0),
			(30, 5, false, -6344082515431853467L, false, 9, 5, 9, 3),
			(30, 12, false, -979546981164946039L, true, 0, 3, 1, 0),
			(30, 9, false, 7958057327002876682L, false, 1, 1, 9, 5),
			(30, 12, false, -2040876099453344345L, false, 1, 5, 1, 0),
			(30, 12, false, -4525504475399466095L, false, 1, 5, 1, 0),
			(30, 15, false, 5715498412747712398L, false, 1, 5, 1, 0),
			(30, 8, true, -8505862789124375259L, false, 1, 5, 1, 0),
			(30, 6, true, -8695189366888117562L, false, 1, 5, 1, 0),
			(30, 8, false, -7045886391286260825L, false, 1, 5, 1, 0),
			(30, 2, true, -5719502751839801933L, false, 1, 5, 1, 0),
			(30, 9, true, -5561042816536613276L, false, 1, 5, 1, 0),
			(30, 5, false, 3454827329483479159L, false, 1, 5, 1, 0), // strange situation during graceful shutdown
			(30, 6, false, 4377378712223639909L, false, 1, 5, 1, 0), // LeaderTransition record kind is used.
			(30, 8, true, 3219848794431902011L, false, 1, 5, 1, 0),
			(30, 3, false, 2486592392277813285L, false, 1, 5, 1, 0),
			(30, 4, true, 4513069980120952979L, false, 1, 5, 1, 0),
			(30, 6, false, -25160870373328826L, false, 1, 5, 1, 0),
			(30, 9, true, -7099459776600378137L, false, 1, 5, 1, 0),
			(30, 6, true, -4000233556805337121L, false, 1, 5, 1, 0),
			(30, 15, false, -8377836387231152620L, false, 1, 5, 1, 0),
			(30, 2, true, 5465215041039872636L, false, 1, 5, 1, 0),
			(30, 4, false, -2871391883553136003L, false, 1, 5, 1, 0),
			(30, 2, true, 5082886513912816935L, false, 1, 5, 1, 0), // hanged up without any error.
			(30, 15, false, 107166222495627916L, false, 1, 5, 1, 0),
			(30, 3, false, -4120685655909330148L, false, 1, 5, 1, 0),
			(30, 6, false, 4457054910789412562L, false, 1, 5, 1, 0), // Retiring finalTerm greater than termAtExcludingElectorateChange.
			(30, 6, true, 1187713772695268880L, false, 1, 5, 1, 0),
			(30, 15, true, -7036178255522478916L, false, 1, 5, 1, 0), // Does not converge
			(30, 4, false, -1201266674536539693L, false, 1, 5, 1, 0), // MatchError thrown at SoleElectorateChange.isCoupleOf
			(30, 7, false, -6232654863579614157L, false, 1, 5, 1, 0), // Net: graceful shutdown failed after 20 attempts
			(30, 3, true, -2370286264465510604L, false, 1, 5, 1, 0), // PanicException thrown in replicateJecAndThenStartSecondPhase
			(30, 2, true, 1380848690399351272L, false, 1, 5, 1, 0), // The node p-1 applied the command TestClientCommand(19,A) at index 22, which is different from the command TestClientCommand(18,A) applied at the same index in node p-0.
			(30, 3, false, -2547866549608645507L, false, 1, 5, 1, 0), // PanicException
			(30, 3, true, -7417113718760886059L, false, 1, 5, 1, 0), // "Should never happen" assertion triggered
			(30, 3, false, 7259924510493798812L, false, 1, 5, 1, 0),
			(30, 3, true, -7726398781820803091L, false, 1, 5, 1, 0), // assertion failed: currentPrimaryState eq primaryStateFence.committedState
			(30, 3, false, 3592691889253758326L, false, 1, 5, 1, 0),
			(30, 5, false, 2968913177794423906L, false, 1, 5, 1, 0),
			(30, 4, false, 1456932037162721701L, false, 1, 5, 1, 0),
			(30, 4, false, -6641646751628472743L, false, 0, 5, 2, 3), // Joining peer quiesced during misaligned probe and leader ignored QUIESCED rewind index
			(30, 6, true, -3911273111002702032L, true, 1, 3, 1, 0), // Joining/QUIESCED replication rewind livelock
		)

		failingCases.foldLeft(Future.successful(())) { (previousResult, failingCase) =>
			previousResult.flatMap { _ =>
				val (numberOfCommandsToSend, clusterSize, startWithHighestPriorityParticipant, netRandomnessSeed, remembersLastAppliedCommandIndex, maxRecursionDepth, logCompactionThreshold, maxInFlightAppendsPerPeer, logRetentionAfterSnapshot) = failingCase
				val net = new Net(clusterSize, randomnessSeed = netRandomnessSeed, requestFailurePercentage = 10, responseFailurePercentage = 10)
				testAllInvariants(
					net,
					startWithHighestPriorityParticipant,
					remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
					numberOfCommandsToSend = numberOfCommandsToSend,
					maxRetries = 15,
					retirementDriveRetryPeriod = clusterSize * 10,
					unreachableFollowersRetryPeriod = clusterSize * 10,
					quiescenceAuthorizationRetryPeriod = clusterSize * 10,
					electorateChangeRetryPeriod = clusterSize * 100,
					MAX_RECURSION_DEPTH = maxRecursionDepth,
					logCompactionThreshold = logCompactionThreshold,
					maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
					logRetentionAfterSnapshot = logRetentionAfterSnapshot
				)
			}
		}
	}
	// clusterSize=6, initialConfig=[false, true, false, true, false, true], startWithHighestPriorityParticipant=false, netRandomnessSeed=-7096462650479832304, remembersLastAppliedCommandIndex=false, maxRecursionDepth=9, logCompactionThreshold=3, maxInFlightAppendsPerPeer=1, logRetentionAfterSnapshot=0

	// A specific test run with a fixed random seed and configuration to debug or analyze particular scenarios.
	test("All invariants special case") {
		val (numberOfCommandsToSend, clusterSize, startWithHighestPriorityParticipant, netRandomnessSeed, remembersLastAppliedCommandIndex, maxRecursionDepth, logCompactionThreshold, maxInFlightAppendsPerPeer, logRetentionAfterSnapshot) =
			(30, 1, true, 8391463564457489113L, false, 9, 3, 9, 3)
		val net = new Net(clusterSize, randomnessSeed = netRandomnessSeed, requestFailurePercentage = 10, responseFailurePercentage = 10)
		testAllInvariants(
			net,
			startWithHighestPriorityParticipant,
			remembersLastAppliedCommandIndex = remembersLastAppliedCommandIndex,
			numberOfCommandsToSend = numberOfCommandsToSend,
			maxRetries = 15,
			retirementDriveRetryPeriod = clusterSize * 10,
			unreachableFollowersRetryPeriod = clusterSize * 10,
			quiescenceAuthorizationRetryPeriod = clusterSize * 10,
			electorateChangeRetryPeriod = clusterSize * 100,
			MAX_RECURSION_DEPTH = maxRecursionDepth,
			logCompactionThreshold = logCompactionThreshold,
			maxInFlightAppendsPerPeer = maxInFlightAppendsPerPeer,
			logRetentionAfterSnapshot = logRetentionAfterSnapshot
		)
	}

	// A property-based test that runs many simulations with varying cluster sizes, starting participants, and random seeds.
	test("All invariants must comply") {
		// Thread.sleep(20000)
		scribe.Logger.root.withMinimumLevel(Level.Info).replace()
		inline val numberOfCommandsToSend = 30
		PropF.forAllNoShrinkF(
			Gen.choose(1, 3), // 1, 2, 3; 2, 4, 6; 3, 6, 9; 4, 8, 12; 5, 10, 15
			Gen.choose(1, 2),
			Gen.oneOf(true, false),
			Gen.long,
			genNodeConfig
		) { (clusterSize1, clusterSize2, startWithHighestPriorityParticipant, netRandomnessSeed, nodeConfig) =>
			val clusterSize = clusterSize1 * clusterSize2
			val net = new Net(clusterSize, randomnessSeed = netRandomnessSeed, requestFailurePercentage = 10, responseFailurePercentage = 10)
			testAllInvariants(
				net,
				startWithHighestPriorityParticipant,
				remembersLastAppliedCommandIndex = nodeConfig.remembersLastAppliedCommandIndex,
				numberOfCommandsToSend = numberOfCommandsToSend,
				maxRetries = 15,
				retirementDriveRetryPeriod = clusterSize * 10,
				unreachableFollowersRetryPeriod = clusterSize * 10,
				quiescenceAuthorizationRetryPeriod = clusterSize * 10,
				electorateChangeRetryPeriod = clusterSize * 100,
				MAX_RECURSION_DEPTH = nodeConfig.maxRecursionDepth,
				logCompactionThreshold = nodeConfig.logCompactionThreshold,
				maxInFlightAppendsPerPeer = nodeConfig.maxInFlightAppendsPerPeer,
				logRetentionAfterSnapshot = nodeConfig.logRetentionAfterSnapshot
			)
		}
	}
}
