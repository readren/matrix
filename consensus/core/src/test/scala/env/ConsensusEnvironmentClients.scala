package readren.consensus.env

import readren.consensus.protocol.*
import readren.consensus.{ClusterAdminClientSdm, ClusterCommandClientSdm, TestClientCommand}

import java.nio.channels.ClosedChannelException
import java.util.Comparator
import java.util.concurrent.TimeoutException
import scala.collection.mutable

/** Deterministic virtual-step wake-up scheduler driving retry-round backoff [[WakeUpToken]] timers for [[ConsensusEnvironment]] client adapters.
 * @param sequencer the client [[StepDoer]] onto which matured callbacks are enqueued. */
final class StepWakeUpScheduler(val sequencer: StepDoer) {
	private final class ScheduledStepWakeUp(
		val triggerStep: Long,
		val callback: () => Unit,
		val requestDeadlineStep: Long = Long.MaxValue,
		val wakeUpsDone: Int = 0,
		var cancelled: Boolean = false
	)

	private var _currentStep: Long = 0L
	private val scheduled: mutable.ArrayBuffer[ScheduledStepWakeUp] = mutable.ArrayBuffer.empty

	/** Returns the monotonic step counter reached by [[advanceStep]]. */
	def currentStep: Long = _currentStep

	/** Schedules `callback` to be enqueued onto [[sequencer]] after `delaySteps` calls to [[advanceStep]].
	 * @param delaySteps non-negative number of steps to wait before firing; values <= 0 schedule on the next step.
	 * @param callback callback executed on [[sequencer]] if not cancelled prior to firing.
	 * @param requestDeadlineStep optional submission deadline step bounding the owning request, or `Long.MaxValue` if untracked.
	 * @param wakeUpsDone zero-based count of prior backoff cycles completed for the owning request.
	 * @return a [[WakeUpToken]] that cancels the pending callback when invoked. */
	def schedule(
		delaySteps: Int,
		callback: () => Unit,
		requestDeadlineStep: Long = Long.MaxValue,
		wakeUpsDone: Int = 0
	): WakeUpToken = {
		val delay = math.max(1, delaySteps)
		val entry = new ScheduledStepWakeUp(_currentStep + delay, callback, requestDeadlineStep, wakeUpsDone)
		scheduled.addOne(entry)
		new WakeUpToken {
			override def cancel(): Unit = entry.cancelled = true
		}
	}

	/** Advances the scheduler by one step and enqueues all matured, uncancelled wake-up callbacks onto [[sequencer]]. */
	def advanceStep(): Unit = {
		_currentStep += 1L
		if scheduled.nonEmpty && scheduled.exists(entry => entry.cancelled || entry.triggerStep <= _currentStep) then {
			val due = mutable.ArrayBuffer.empty[ScheduledStepWakeUp]
			val retained = mutable.ArrayBuffer.empty[ScheduledStepWakeUp]
			var idx = 0
			while idx < scheduled.length do {
				val entry = scheduled(idx)
				if !entry.cancelled then {
					if entry.triggerStep <= _currentStep then due.addOne(entry)
					else retained.addOne(entry)
				}
				idx += 1
			}
			scheduled.clear()
			scheduled.addAll(retained)
			var dueIdx = 0
			while dueIdx < due.length do {
				val entry = due(dueIdx)
				sequencer.run {
					if !entry.cancelled then entry.callback()
				}
				dueIdx += 1
			}
		}
	}

	/** Returns the highest elapsed step count among uncancelled wake-up entries carrying a finite `requestDeadlineStep`, or `0L` if none.
	 * @param requestDeadlineSteps total deadline budget in steps used to derive elapsed steps from remaining deadline steps. */
	def maxActiveElapsedSteps(requestDeadlineSteps: Long): Long = {
		var maxElapsed = 0L
		var idx = 0
		while idx < scheduled.length do {
			val entry = scheduled(idx)
			if !entry.cancelled && entry.requestDeadlineStep != Long.MaxValue then {
				val elapsed = requestDeadlineSteps - (entry.requestDeadlineStep - _currentStep)
				if elapsed > maxElapsed then maxElapsed = elapsed
			}
			idx += 1
		}
		maxElapsed
	}

	/** Returns the highest backoff round number (`wakeUpsDone + 1`) among uncancelled deadline-tracked wake-ups, or `0` if none. */
	def maxActiveBackoffRounds: Int = {
		var maxRounds = 0
		var idx = 0
		while idx < scheduled.length do {
			val entry = scheduled(idx)
			if !entry.cancelled && entry.requestDeadlineStep != Long.MaxValue then {
				val rounds = entry.wakeUpsDone + 1
				if rounds > maxRounds then maxRounds = rounds
			}
			idx += 1
		}
		maxRounds
	}

	/** Returns true if at least one non-cancelled wake-up remains scheduled. */
	def hasPendingWakeUps: Boolean = scheduled.exists(!_.cancelled)

	/** Cancels all pending wake-ups and clears the internal schedule buffer. */
	def cancelAll(): Unit = {
		var idx = 0
		while idx < scheduled.length do {
			scheduled(idx).cancelled = true
			idx += 1
		}
		scheduled.clear()
	}
}

/** Deterministic [[ConsensusEnvironment]] adapter (Tier 2) implementing [[ClusterCommandClientSdm]] over [[StepDoer]] and virtual-step budgets and wake-ups.
 * @param env the target simulation environment.
 * @param tag human-readable tag identifying this client adapter's [[StepDoer]].
 * @param backoffBaseSteps initial virtual-step delay for the first retry-round backoff cycle.
 * @param backoffMaxSteps upper cap in virtual steps for exponential retry-round backoff delays.
 * @param attemptTimeoutSteps maximum virtual steps an individual node RPC attempt may remain `InFlight` before failing over.
 * @param requestDeadlineSteps end-to-end virtual-step deadline budget allotted to each submitted command. */
class EnvClusterCommandClientSdm(
	val env: ConsensusEnvironment,
	tag: String = "env-command-client",
	val backoffBaseSteps: Int = 4,
	val backoffMaxSteps: Int = 32,
	val attemptTimeoutSteps: Int = 250,
	val requestDeadlineSteps: Int = 4000
) extends ClusterCommandClientSdm {

	override type ParticipantId = NodeId
	override val participantIdComparator: Comparator[ParticipantId] = (a, b) => Ordering.String.compare(a, b)
	override type ClientCommand = TestClientCommand
	override type StateMachineResponse = Int
	override type ClientId = String
	override val sequencer: StepDoer = new StepDoer(tag)
	override def discardClientCommand(command: ClientCommand): Unit = ()

	private final class InFlightCommandAttempt(
		val handle: ClientCommandHandle,
		val requestDeadlineStep: Long,
		val effectiveDeadlineStep: Long,
		val captor: sequencer.Captor[ResponseToClient],
		var settled: Boolean = false
	)

	private val wakeUpScheduler: StepWakeUpScheduler = new StepWakeUpScheduler(sequencer)
	private val activeAttempts: mutable.ArrayBuffer[InFlightCommandAttempt] = mutable.ArrayBuffer.empty

	override protected def newCommandClientTransport(isClosed: () => Boolean): CommandClientTransport =
		new CommandClientTransport {
			override def determineRequestDeadline(command: ClientCommand): RequestDeadline = RequestDeadline.fromRaw(wakeUpScheduler.currentStep + requestDeadlineSteps)

			override def isDeadlineReached(deadline: RequestDeadline): Boolean = wakeUpScheduler.currentStep >= deadline.toRaw

			override def sendCommand(
				participantId: ParticipantId,
				command: ClientCommand,
				attemptFlag: CommandAttemptFlag,
				deadline: RequestDeadline
			): sequencer.Capture[ResponseToClient] = {
				if isClosed() then sequencer.Failed(new ClosedChannelException())
				else {
					val now = wakeUpScheduler.currentStep
					val deadlineStep = deadline.toRaw
					if now >= deadlineStep then sequencer.Failed(new TimeoutException("Simulated command timed out prior to dispatch"))
					else {
						val handle = env.submitClientCommand(participantId, command.clientId, Some(command.serial), attemptFlag)
						val effectiveDeadline = math.min(deadlineStep, now + attemptTimeoutSteps)
						val captor = sequencer.Captor[ResponseToClient]()
						val attempt = new InFlightCommandAttempt(handle, deadlineStep, effectiveDeadline, captor)
						activeAttempts.addOne(attempt)
						captor
					}
				}
			}

			override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken = {
				val remainingSteps = deadline.toRaw - wakeUpScheduler.currentStep
				val shift = math.min(wakeUpsDone, 10)
				val desiredDelay = math.min(backoffMaxSteps, backoffBaseSteps * (1 << shift))
				val delaySteps =
					if remainingSteps <= 0L then 1
					else math.min(desiredDelay.toLong, remainingSteps).toInt
				wakeUpScheduler.schedule(
					delaySteps,
					() => {
						if !isClosed() then callback()
					},
					requestDeadlineStep = deadline.toRaw,
					wakeUpsDone = wakeUpsDone
				)
			}

			override def close(): Unit = {
				val snapshot = activeAttempts.toArray
				activeAttempts.clear()
				var idx = 0
				while idx < snapshot.length do {
					val attempt = snapshot(idx)
					if !attempt.settled then {
						attempt.settled = true
						attempt.captor.trapSync(new ClosedChannelException())
					}
					idx += 1
				}
				wakeUpScheduler.cancelAll()
			}
		}

	/** Advances virtual-step wake-ups by one step, polls all active command handles from [[env]], and drains pending [[sequencer]] tasks. */
	def pollStep(): Unit = {
		wakeUpScheduler.advanceStep()
		if activeAttempts.nonEmpty then {
			val currentStep = wakeUpScheduler.currentStep
			val snapshot = activeAttempts.toArray
			var idx = 0
			while idx < snapshot.length do {
				val attempt = snapshot(idx)
				if !attempt.settled then {
					env.clientCommandStatus(attempt.handle.commandId) match {
						case ClientCommandStatus.InFlight =>
							if currentStep >= attempt.effectiveDeadlineStep then {
								attempt.settled = true
								activeAttempts.subtractOne(attempt)
								sequencer.run {
									attempt.captor.trapSync(new TimeoutException(s"Simulated command attempt ${attempt.handle.commandId} to ${attempt.handle.targetNodeId} expired at step $currentStep"))
								}
							}
						case ClientCommandStatus.Processed(recIdx, response) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.captureSync(Processed(recIdx, response))
							}
						case ClientCommandStatus.Redirected(otherParticipants) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.captureSync(RedirectTo(otherParticipants))
							}
						case ClientCommandStatus.Unable(nextAttemptFlag, otherParticipants) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.captureSync(Unable(nextAttemptFlag, otherParticipants))
							}
						case ClientCommandStatus.Failed(cause) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.trapSync(cause)
							}
					}
				}
				idx += 1
			}
		}
		sequencer.walk()
	}

	/** Returns the highest elapsed step count across active command attempts and pending backoff wake-ups, or `0L` when idle. */
	def maxActiveRequestElapsedSteps: Long = {
		val currentStep = wakeUpScheduler.currentStep
		var maxElapsed = wakeUpScheduler.maxActiveElapsedSteps(requestDeadlineSteps.toLong)
		var idx = 0
		while idx < activeAttempts.length do {
			val attempt = activeAttempts(idx)
			if !attempt.settled then {
				val elapsed = requestDeadlineSteps.toLong - (attempt.requestDeadlineStep - currentStep)
				if elapsed > maxElapsed then maxElapsed = elapsed
			}
			idx += 1
		}
		maxElapsed
	}

	/** Returns true if any active command request has elapsed strictly more than `fraction` of [[requestDeadlineSteps]]. */
	def hasActiveRequestPastDeadlineFraction(fraction: Double): Boolean =
		maxActiveRequestElapsedSteps > (requestDeadlineSteps * fraction).toLong

	/** Returns the highest backoff round number (`wakeUpsDone + 1`) among pending command backoff wake-ups, or `0` if none. */
	def maxActiveBackoffRounds: Int = wakeUpScheduler.maxActiveBackoffRounds

	/** Returns true if this adapter has in-flight command attempts, scheduled wake-ups, or pending sequencer tasks. */
	def hasActiveWork: Boolean = activeAttempts.nonEmpty || wakeUpScheduler.hasPendingWakeUps || sequencer.hasPendingTasks
}

/** Deterministic [[ConsensusEnvironment]] adapter (Tier 2) implementing [[ClusterAdminClientSdm]] over [[StepDoer]] and virtual-step budgets and wake-ups.
 * @param env the target simulation environment.
 * @param tag human-readable tag identifying this admin client adapter's [[StepDoer]].
 * @param backoffBaseSteps initial virtual-step delay for the first retry-round backoff cycle.
 * @param backoffMaxSteps upper cap in virtual steps for exponential retry-round backoff delays.
 * @param attemptTimeoutSteps maximum virtual steps an individual electorate-change attempt may remain `InFlight` before failing over.
 * @param requestDeadlineSteps end-to-end virtual-step deadline budget allotted to each submitted reconfiguration request. */
class EnvClusterAdminClientSdm(
	val env: ConsensusEnvironment,
	tag: String = "env-admin-client",
	val backoffBaseSteps: Int = 5,
	val backoffMaxSteps: Int = 40,
	val attemptTimeoutSteps: Int = 300,
	val requestDeadlineSteps: Int = 6000
) extends ClusterAdminClientSdm {

	override type ParticipantId = NodeId
	override val participantIdComparator: Comparator[ParticipantId] = (a, b) => Ordering.String.compare(a, b)
	override val sequencer: StepDoer = new StepDoer(tag)

	private final class InFlightAdminAttempt(
		val handle: ElectorateChangeHandle,
		val requestDeadlineStep: Long,
		val effectiveDeadlineStep: Long,
		val captor: sequencer.Captor[ElectorateChangeResponse[ParticipantId]],
		var settled: Boolean = false
	)

	private val wakeUpScheduler: StepWakeUpScheduler = new StepWakeUpScheduler(sequencer)
	private val activeAttempts: mutable.ArrayBuffer[InFlightAdminAttempt] = mutable.ArrayBuffer.empty

	override protected def newAdminClientTransport(isClosed: () => Boolean): AdminClientTransport =
		new AdminClientTransport {
			override def determineRequestDeadline(): RequestDeadline = RequestDeadline.fromRaw(wakeUpScheduler.currentStep + requestDeadlineSteps)

			override def isDeadlineReached(deadline: RequestDeadline): Boolean = wakeUpScheduler.currentStep >= deadline.toRaw

			override def sendElectorateChange(
				participantId: ParticipantId,
				requestId: ElectorateChangeRequestId,
				desiredParticipants: Set[ParticipantId],
				deadline: RequestDeadline
			): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
				if isClosed() then sequencer.Failed(new ClosedChannelException())
				else {
					val now = wakeUpScheduler.currentStep
					val deadlineStep = deadline.toRaw
					if now >= deadlineStep then sequencer.Failed(new TimeoutException(s"Simulated electorate change '$requestId' timed out prior to dispatch"))
					else {
						val handle = env.submitElectorateChange(participantId, desiredParticipants, Some(requestId))
						val effectiveDeadline = math.min(deadlineStep, now + attemptTimeoutSteps)
						val captor = sequencer.Captor[ElectorateChangeResponse[ParticipantId]]()
						val attempt = new InFlightAdminAttempt(handle, deadlineStep, effectiveDeadline, captor)
						activeAttempts.addOne(attempt)
						captor
					}
				}
			}

			override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken = {
				val remainingSteps = deadline.toRaw - wakeUpScheduler.currentStep
				val shift = math.min(wakeUpsDone, 10)
				val desiredDelay = math.min(backoffMaxSteps, backoffBaseSteps * (1 << shift))
				val delaySteps =
					if remainingSteps <= 0L then 1
					else math.min(desiredDelay.toLong, remainingSteps).toInt
				wakeUpScheduler.schedule(
					delaySteps,
					() => {
						if !isClosed() then callback()
					},
					requestDeadlineStep = deadline.toRaw,
					wakeUpsDone = wakeUpsDone
				)
			}

			override def close(): Unit = {
				val snapshot = activeAttempts.toArray
				activeAttempts.clear()
				var idx = 0
				while idx < snapshot.length do {
					val attempt = snapshot(idx)
					if !attempt.settled then {
						attempt.settled = true
						attempt.captor.trapSync(new ClosedChannelException())
					}
					idx += 1
				}
				wakeUpScheduler.cancelAll()
			}
		}

	/** Advances virtual-step wake-ups by one step, polls all active electorate-change handles from [[env]], and drains pending [[sequencer]] tasks. */
	def pollStep(): Unit = {
		wakeUpScheduler.advanceStep()
		if activeAttempts.nonEmpty then {
			val currentStep = wakeUpScheduler.currentStep
			val snapshot = activeAttempts.toArray
			var idx = 0
			while idx < snapshot.length do {
				val attempt = snapshot(idx)
				if !attempt.settled then {
					env.electorateChangeAttemptStatus(attempt.handle.attemptId) match {
						case ElectorateChangeStatus.InFlight =>
							if currentStep >= attempt.effectiveDeadlineStep then {
								attempt.settled = true
								activeAttempts.subtractOne(attempt)
								sequencer.run {
									attempt.captor.trapSync(new TimeoutException(s"Simulated electorate change attempt ${attempt.handle.attemptId} (${attempt.handle.requestId}) to ${attempt.handle.targetNodeId} expired at step $currentStep"))
								}
							}
						case ElectorateChangeStatus.Completed(response) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.captureSync(response)
							}
						case ElectorateChangeStatus.Failed(cause) =>
							attempt.settled = true
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								attempt.captor.trapSync(cause)
							}
					}
				}
				idx += 1
			}
		}
		sequencer.walk()
	}

	/** Returns the highest elapsed step count across active administrative attempts and pending backoff wake-ups, or `0L` when idle. */
	def maxActiveRequestElapsedSteps: Long = {
		val currentStep = wakeUpScheduler.currentStep
		var maxElapsed = wakeUpScheduler.maxActiveElapsedSteps(requestDeadlineSteps.toLong)
		var idx = 0
		while idx < activeAttempts.length do {
			val attempt = activeAttempts(idx)
			if !attempt.settled then {
				val elapsed = requestDeadlineSteps.toLong - (attempt.requestDeadlineStep - currentStep)
				if elapsed > maxElapsed then maxElapsed = elapsed
			}
			idx += 1
		}
		maxElapsed
	}

	/** Returns true if any active administrative request has elapsed strictly more than `fraction` of [[requestDeadlineSteps]]. */
	def hasActiveRequestPastDeadlineFraction(fraction: Double): Boolean =
		maxActiveRequestElapsedSteps > (requestDeadlineSteps * fraction).toLong

	/** Returns the highest backoff round number (`wakeUpsDone + 1`) among pending administrative backoff wake-ups, or `0` if none. */
	def maxActiveBackoffRounds: Int = wakeUpScheduler.maxActiveBackoffRounds

	/** Returns true if this adapter has in-flight admin attempts, scheduled wake-ups, or pending sequencer tasks. */
	def hasActiveWork: Boolean = activeAttempts.nonEmpty || wakeUpScheduler.hasPendingWakeUps || sequencer.hasPendingTasks
}
