package readren.consensus

import protocol.*
import readren.common.Maybe
import readren.sequencer.*

import java.nio.channels.ClosedChannelException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.immutable.ListSet
import scala.collection.mutable

/** Transport-agnostic, clock-free service definition module providing a cluster-aware client dedicated to linearizable [[ClientCommand]] submission.\
 * All routing state transitions, sticky leader affinity, [[CommandAttemptFlag]] promotion, candidate queue management, retry orchestration, and returned [[sequencer.Capture]] completions execute strictly on [[sequencer]], while network transport, deadline accounting, and retry backoff timing are delegated to [[CommandClientTransport]]. */
trait ClusterCommandClientSdm extends ConsensusWireTypesCdm {

	/** Execution sequencer confining all command routing state transitions, retry scheduling callbacks, and returned [[sequencer.Capture]] completions. */
	val sequencer: Doer

	/** Required transport, deadline, and backoff delegate interface specifying the network and timing capabilities that [[ClusterCommandClient]] requires from the instance returned by [[newCommandClientTransport]].\
	 * Each [[ClusterCommandClient]] owns one dedicated [[CommandClientTransport]] delegate for its entire lifetime and invokes all methods on this trait strictly on [[sequencer]].\
	 * Implementations must never block [[sequencer]], must complete returned [[sequencer.Capture]] instances and invoke [[scheduleBackoff]] callbacks strictly on [[sequencer]], and must never throw synchronously from [[sequencer.Capture]]-returning methods (reporting all operational failures via a failed [[sequencer.Capture]]). */
	trait CommandClientTransport {
		/** Determines the end-to-end [[RequestDeadline]] for `command` submitted now, applying the transport's timeout policy (optionally tailored to `command`) against its private clock.\
		 * Invoked strictly on [[sequencer]] once per submission; implementations may lazily initialize or start non-blocking timer state on invocation. The deadline encoding, time units, and underlying clock or timer mechanism remain private to the transport implementation.
		 * @param command the newly submitted [[ClientCommand]] whose end-to-end deadline is being determined.
		 * @return the opaque [[RequestDeadline]] bounding how long the submission may remain pending. */
		def determineRequestDeadline(command: ClientCommand): RequestDeadline

		/** Returns `true` once `deadline` has been reached and the owning command submission must fail with [[java.util.concurrent.TimeoutException]].\
		 * Invoked strictly on [[sequencer]].
		 * @param deadline submission deadline determined by [[determineRequestDeadline]] for the active command submission. */
		def isDeadlineReached(deadline: RequestDeadline): Boolean

		/** Dispatches a single attempt of `command` to `participantId` with `attemptFlag` under `deadline`.\
		 * Invoked strictly on [[sequencer]]. Must not block [[sequencer]], and must complete the returned [[sequencer.Capture]] strictly on [[sequencer]] with either a protocol [[ResponseToClient]] or a failure [[Throwable]] (failing with [[java.util.concurrent.TimeoutException]] if the attempt outlives its per-attempt timeout or `deadline`, or [[java.nio.channels.ClosedChannelException]] once closed).
		 * @param participantId identifier of the target cluster participant.
		 * @param command client state-machine command payload to deliver.
		 * @param attemptFlag consensus routing flag describing how this attempt was routed or retried.
		 * @param deadline submission-scoped deadline bounding how long the attempt may remain pending.
		 * @return a [[sequencer.Capture]] resolving to the participant's [[ResponseToClient]] or failing on transport, timeout, or closure error. */
		def sendCommand(
			participantId: ParticipantId,
			command: ClientCommand,
			attemptFlag: CommandAttemptFlag,
			deadline: RequestDeadline
		): sequencer.Capture[ResponseToClient]

		/** Schedules a deferred retry `callback` on [[sequencer]] after an exhausted candidate round, respecting `deadline`.\
		 * Invoked strictly on [[sequencer]]. Must invoke `callback` at most once and strictly on [[sequencer]], unless aborted via the returned [[WakeUpToken]] or [[close]].
		 * @param wakeUpsDone zero-based count of prior backoff cycles completed for the same command.
		 * @param deadline submission-scoped deadline used to cap or reject the backoff delay.
		 * @param callback function to invoke on [[sequencer]] once the backoff delay elapses.
		 * @return a [[WakeUpToken]] that can be passed to [[WakeUpToken.cancel]] to abort the pending backoff. */
		def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken

		/** Initiates orderly delegate shutdown and cancellation of all pending transport operations and timers.\
		 * Invoked at most once and strictly on [[sequencer]] when the owning [[ClusterCommandClient]] closes; must not block [[sequencer]]. */
		def close(): Unit
	}

	/** Factory hook invoked once during [[ClusterCommandClient]] construction to instantiate the dedicated [[CommandClientTransport]] delegate owned by that client instance.
	 * @param isClosed thread-safe predicate returning `true` once [[ClusterCommandClient.close]] has been called, allowing off-sequencer transport callbacks to short-circuit cleanly.
	 * @return the dedicated [[CommandClientTransport]] delegate managing network and timing operations for the client. */
	protected def newCommandClientTransport(isClosed: () => Boolean): CommandClientTransport

	/** Cluster-aware, [[sequencer]]-confined client dedicated to linearizable [[ClientCommand]] submission.\
	 * Maintains sticky leader affinity, rotates across [[RedirectTo]] and [[Unable]] candidate lists with seed fallback, promotes [[CommandAttemptFlag]] ([[FIRST_ATTEMPT]], [[REDIRECTED]], [[FALLBACK]], [[LEADERSHIP_VACATED]]) automatically, and delegates request deadline determination via [[CommandClientTransport.determineRequestDeadline]] and retry delays via [[CommandClientTransport.scheduleBackoff]].
	 * @param seedParticipants non-empty initial set of known cluster participant identifiers used when no leader hint is cached or when advisory candidate lists are exhausted. */
	open class ClusterCommandClient(seedParticipants: ListSet[ParticipantId]) {
		require(seedParticipants.nonEmpty, "seedParticipants must not be empty")

		/** Latch flag set on [[close]] to abort new submissions, dispatches, and wake-up callbacks. */
		@volatile private var isClosed: Boolean = false

		/** Single-shot guard ensuring [[close]] schedules teardown on [[sequencer]] at most once. */
		private val closeScheduled: AtomicBoolean = new AtomicBoolean(false)

		/** Underlying transport and host-timing adapter owned by this client instance. */
		private val transport: CommandClientTransport = newCommandClientTransport(() => isClosed)

		/** Current cached leader identifier used as the preferred first target for new submissions. */
		private var leaderHint: Maybe[ParticipantId] = Maybe.empty

		/** Known participant identifiers discovered from [[seedParticipants]] and advisory consensus responses. */
		private var knownParticipants: ListSet[ParticipantId] = seedParticipants

		/** All active, non-completed commands tracked for orderly shutdown on [[close]].
		 * @note The order of submision is not mantained. */
		private val activeCommands: mutable.ArrayBuffer[PendingCommand] = mutable.ArrayBuffer.empty

		/** Returns the currently cached leader participant identifier, if any. Must be invoked on [[sequencer]]. */
		def currentLeaderHint: Maybe[ParticipantId] = {
			assert(sequencer.isInSequence)
			leaderHint
		}

		/** Submits `command` to the consensus cluster, automatically following redirects, promoting [[CommandAttemptFlag]] across failover, and retrying across participants until a terminal [[Processed]] response arrives or its [[RequestDeadline]] is reached.\
		 * Must be invoked on [[sequencer]]. Callers must keep any repeatable resources referenced by `command` valid until the returned [[sequencer.Capture]] completes.
		 * @param command the client state-machine command carrying deterministic deduplication identity.
		 * @return a [[sequencer.Capture]] completing with [[Processed]] on commit or failing with [[java.util.concurrent.TimeoutException]] or [[java.nio.channels.ClosedChannelException]]. */
		def submit(command: ClientCommand): sequencer.Capture[Processed] = {
			assert(sequencer.isInSequence)
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val pendingCommand = new PendingCommand(command, transport.determineRequestDeadline(command))
				pendingCommand.activeIndex = activeCommands.length
				activeCommands.addOne(pendingCommand)
				pendingCommand.start()
				pendingCommand
			}
		}

		/** Marks the client closed, cancels all active retry backoffs, fails active commands with [[java.nio.channels.ClosedChannelException]], and closes the underlying [[CommandClientTransport]].\
		 * Thread-safe and idempotent. */
		def close(): Unit = {
			isClosed = true
			if closeScheduled.compareAndSet(false, true) then {
				sequencer.run {
					val snapshot = activeCommands.toArray
					activeCommands.clear()
					// Mark commands settled and cancel backoffs before closing the transport so transport callbacks cannot trigger re-entrant retries.
					var cmdIndex = 0
					while cmdIndex < snapshot.length do {
						snapshot(cmdIndex).markClosedForShutdown()
						cmdIndex += 1
					}
					try transport.close()
					finally {
						var trapIndex = 0
						while trapIndex < snapshot.length do {
							val cmd = snapshot(trapIndex)
							// Isolate each subscriber notification on its own sequencer turn so one throwing callback cannot prevent sibling commands from failing.
							sequencer.run(cmd.trapSync(new ClosedChannelException()))
							trapIndex += 1
						}
					}
				}
			}
		}

		/** Updates [[leaderHint]] to `peer` only when the cached reference identity differs. */
		private def recordLeaderHint(peer: ParticipantId): Unit = {
			// Guard with reference identity to skip redundant reference stores (and G1GC post-write barriers on a promoted client) without invoking virtual equals on every committed command.
			if !leaderHint.is(peer) then leaderHint = Maybe(peer)
		}

		/** Updates [[leaderHint]] to the first participant in `advisoryOrder`, or clears it when `fromPeer` matches the current hint and `advisoryOrder` is empty. */
		private def updateLeaderHintFromAdvisory(fromPeer: ParticipantId, advisoryOrder: ListSet[ParticipantId]): Unit = {
			val iter = advisoryOrder.iterator
			// Update leaderHint to the first suggested peer, or clear it if the hinted peer returned an empty redirect.
			if iter.hasNext then leaderHint = Maybe.some(iter.next())
			else if leaderHint.contains(fromPeer) then leaderHint = Maybe.empty
		}

		/** Clears [[leaderHint]] if it currently matches `peer`. */
		private def clearLeaderHintIf(peer: ParticipantId): Unit = {
			if leaderHint.contains(peer) then leaderHint = Maybe.empty
		}

		/** Merges `participants` into [[knownParticipants]] in discovery order. */
		private def absorbParticipants(participants: ListSet[ParticipantId]): Unit = {
			knownParticipants = knownParticipants ++ participants
		}

		/** Lazily allocated cold-path routing, retry, backoff, and diagnostic failure state for a [[PendingCommand]] that leaves the steady-state fast path. */
		private final class FailoverState {
			/** Participants already attempted during the current retry round to enforce per-round cycle suppression. */
			private val roundAttempted: mutable.HashSet[ParticipantId] = mutable.HashSet.empty
			/** Ordered queue of remaining candidate participant identifiers for the current retry round. */
			private val candidateQueue: mutable.ArrayDeque[ParticipantId] = mutable.ArrayDeque.empty
			/** Number of completed retry rounds for which a backoff wake-up has been requested. */
			private var backoffRoundCount: Int = 0
			/** Active backoff cancellation token, or [[Maybe.empty]] when not waiting on backoff. */
			private var backoffToken: Maybe[WakeUpToken] = Maybe.empty
			/** Most recent transport failure observed while dispatching this command, included in timeout diagnostics. */
			private var _lastFailure: Throwable | Null = null

			/** Returns the most recent transport failure observed for timeout diagnostics, or `null` if none. */
			def lastFailure: Throwable | Null = _lastFailure

			/** Records `cause` for timeout diagnostics while preserving an earlier non-timeout failure across subsequent timeout retries. */
			def recordFailure(cause: Throwable): Unit = {
				// Preserve an earlier non-timeout failure across subsequent timeout retries so final timeout diagnostics retain the underlying transport cause.
				if !cause.isInstanceOf[TimeoutException] || (_lastFailure eq null) then {
					_lastFailure = cause
				}
			}

			/** Advances the backoff round counter and returns the zero-based count of wake-ups previously requested. */
			def advanceBackoffRound(): Int = {
				val wakeUpsDone = backoffRoundCount
				backoffRoundCount += 1
				wakeUpsDone
			}

			/** Returns `true` when `expectedRound` matches the current [[backoffRoundCount]]. */
			def isCurrentBackoffRound(expectedRound: Int): Boolean = backoffRoundCount == expectedRound

			/** Records the pending [[WakeUpToken]] for the current backoff round. */
			def setBackoffToken(token: WakeUpToken): Unit = backoffToken = Maybe.some(token)

			/** Clears [[backoffToken]] once the active backoff fires. */
			def clearBackoffToken(): Unit = backoffToken = Maybe.empty

			/** Cancels the pending retry-round backoff wake-up token if present and clears [[backoffToken]]. */
			def cancelBackoff(): Unit = {
				if backoffToken.isDefined then {
					backoffToken.get.cancel()
					backoffToken = Maybe.empty
				}
			}

			/** Populates [[candidateQueue]] and clears [[roundAttempted]] at the start of a retry round, prioritizing [[leaderHint]] followed by [[knownParticipants]] (which is an additive [[ListSet]] containing [[seedParticipants]]). */
			def seedCandidatesForRound(): Unit = {
				roundAttempted.clear()
				candidateQueue.clear()
				// knownParticipants is an additive deduplicated ListSet initialized from seedParticipants, so skipping only leaderHint avoids both a second seed pass and quadratic queue scans.
				val hint = leaderHint
				if hint.isDefined then {
					val leader = hint.get
					candidateQueue.append(leader)
					val iter = knownParticipants.iterator
					while iter.hasNext do {
						val peer = iter.next()
						if peer != leader then candidateQueue.append(peer)
					}
				} else {
					val iter = knownParticipants.iterator
					while iter.hasNext do {
						candidateQueue.append(iter.next())
					}
				}
			}

			/** Initializes candidate routing state when transitioning off the steady-state fast path after `triedPeer` did not settle.
			 * @param triedPeer participant already attempted during the fast-path dispatch. */
			def seedForInitialFailover(triedPeer: ParticipantId): Unit = {
				roundAttempted.add(triedPeer)
				// Another in-flight command may have updated leaderHint while triedPeer was pending; prioritize that newer leader ahead of the remaining known participants.
				val hint = leaderHint
				if hint.isDefined && hint.get != triedPeer then {
					val leader = hint.get
					candidateQueue.append(leader)
					val iter = knownParticipants.iterator
					while iter.hasNext do {
						val peer = iter.next()
						if peer != triedPeer && peer != leader then candidateQueue.append(peer)
					}
				} else {
					val iter = knownParticipants.iterator
					while iter.hasNext do {
						val peer = iter.next()
						if peer != triedPeer then candidateQueue.append(peer)
					}
				}
			}

			/** Prepends untried advisory candidates in priority order to the front of [[candidateQueue]] while removing duplicates later in the queue.
			 * @param advisoryOrder ordered participant suggestions returned in a [[RedirectTo]] or [[Unable]] response. */
			def prependUntriedCandidates(advisoryOrder: ListSet[ParticipantId]): Unit = {
				if advisoryOrder.nonEmpty then {
					val prepended = mutable.ArrayBuffer[ParticipantId]()
					val prependedSet = mutable.HashSet[ParticipantId]()
					val advIter = advisoryOrder.iterator
					while advIter.hasNext do {
						val candidate = advIter.next()
						if !roundAttempted.contains(candidate) && prependedSet.add(candidate) then {
							prepended.addOne(candidate)
						}
					}
					if prepended.nonEmpty then {
						val kept = mutable.ArrayBuffer[ParticipantId]()
						while candidateQueue.nonEmpty do {
							val existing = candidateQueue.removeHead()
							if !prependedSet.contains(existing) then kept.addOne(existing)
						}
						var i = 0
						while i < prepended.length do {
							candidateQueue.append(prepended(i))
							i += 1
						}
						var k = 0
						while k < kept.length do {
							candidateQueue.append(kept(k))
							k += 1
						}
					}
				}
			}

			/** Removes and returns the next untried candidate from [[candidateQueue]], recording it in [[roundAttempted]], or `null` once all candidates in the round are exhausted. */
			def pollNextUntriedCandidate(): ParticipantId | Null = {
				var nextTarget: ParticipantId | Null = null
				while (nextTarget eq null) && candidateQueue.nonEmpty do {
					val candidate = candidateQueue.removeHead()
					if !roundAttempted.contains(candidate) then {
						nextTarget = candidate
					}
				}
				if nextTarget ne null then roundAttempted.add(nextTarget.nn)
				nextTarget
			}
		}

		/** Sequencer-confined promise, attempt observer, and routing state for a single submitted [[ClientCommand]].
		 * @param command client state-machine command queued or in flight.
		 * @param deadline unboxed end-to-end [[RequestDeadline]] bounding this submission. */
		private final class PendingCommand(
			val command: ClientCommand,
			val deadline: RequestDeadline
		) extends sequencer.Captor[Processed], sequencer.MonoObserver[ResponseToClient] {
			/** Current [[CommandAttemptFlag]] sent on the next dispatch attempt for this command. */
			private var attemptFlag: CommandAttemptFlag = FIRST_ATTEMPT
			/** Target participant for the currently in-flight attempt, or `null` when idle or settled. */
			private var currentTarget: ParticipantId | Null = null
			/** Lazily allocated failover/retry state, populated only when no [[leaderHint]] is cached or the fast-path attempt does not settle with [[Processed]]. */
			private var failoverState: FailoverState | Null = null
			/** Slot index of this command inside [[activeCommands]], or `-1` when not registered. Needed to remove this instance from [[activeCommands]] in O(1). */
			var activeIndex: Int = -1
			/** Whether this command has reached terminal completion, deadline expiration, or client shutdown. */
			private var isSettled: Boolean = false

			/** Begins execution of this submitted command via the [[leaderHint]] fast path when available or the cold failover path otherwise. */
			def start(): Unit = {
				if transport.isDeadlineReached(deadline) then expire()
				else if leaderHint.isDefined then {
					// Fast-path directly to the cached leader without allocating FailoverState or building a candidate queue.
					val target = leaderHint.get
					currentTarget = target
					transport.sendCommand(target, command, attemptFlag, deadline).triggerSync(this)
				} else {
					// Failover state is created lazily only if there is no hint about which participant is the leader.
					val fs = new FailoverState()
					failoverState = fs
					fs.seedCandidatesForRound()
					dispatch(fs)
				}
			}

			/** Marks this command settled, detaches its slot index, and cancels any active retry backoff during [[close]]. */
			def markClosedForShutdown(): Unit = {
				activeIndex = -1
				isSettled = true
				cancelBackoff()
			}

			/** Cancels any pending retry-round backoff wake-up token on [[failoverState]]. */
			private def cancelBackoff(): Unit = {
				val fs = failoverState
				if fs ne null then fs.cancelBackoff()
			}

			/** Returns this command's [[FailoverState]], lazily allocating and seeding it with remaining [[knownParticipants]] when transitioning off the steady-state fast path.
			 * @param triedPeer participant already attempted during the fast-path dispatch. */
			private def ensureFailoverState(triedPeer: ParticipantId): FailoverState = {
				val existing = failoverState
				if existing ne null then existing
				else {
					val fs = new FailoverState()
					failoverState = fs
					fs.seedForInitialFailover(triedPeer)
					fs
				}
			}

			/** Dispatches this command to the next untried candidate in `fs`, expires if its deadline is reached, or schedules a backoff wait once all candidates in the current round are exhausted. */
			private def dispatch(fs: FailoverState): Unit = {
				if !isSettled && !isClosed then {
					if transport.isDeadlineReached(deadline) then expire()
					else {
						val nextTarget = fs.pollNextUntriedCandidate()
						if nextTarget ne null then {
							val target = nextTarget.nn
							currentTarget = target
							transport.sendCommand(target, command, attemptFlag, deadline).triggerSync(this)
						} else {
							scheduleBackoff(fs)
						}
					}
				}
			}

			/** Schedules a retry-round backoff for this command and prepares the next retry round's candidate queue, or expires immediately if its deadline is reached. */
			private def scheduleBackoff(fs: FailoverState): Unit = {
				if transport.isDeadlineReached(deadline) then expire()
				else {
					val wakeUpsDone = fs.advanceBackoffRound()
					val expectedBackoffRound = wakeUpsDone + 1
					// Track synchronous firing and the expected backoff round so a callback invoked inline during scheduleBackoff cannot have its cleared token overwritten.
					var firedSynchronously = false
					val backoffToken = transport.scheduleBackoff(
						wakeUpsDone,
						deadline,
						() => {
							if !isSettled && !isClosed && fs.isCurrentBackoffRound(expectedBackoffRound) then {
								firedSynchronously = true
								fs.clearBackoffToken()
								if transport.isDeadlineReached(deadline) then expire()
								else {
									// Seed candidates on wake-up rather than before sleeping so leader hints and membership discovered during backoff take priority.
									fs.seedCandidatesForRound()
									dispatch(fs)
								}
							}
						}
					)
					if !firedSynchronously && !isSettled && !isClosed && fs.isCurrentBackoffRound(expectedBackoffRound) then {
						fs.setBackoffToken(backoffToken)
					} else if !firedSynchronously then {
						backoffToken.cancel()
					}
				}
			}

			/** Expires this command once its [[RequestDeadline]] is reached, cancelling any backoff and failing the captor on a dedicated [[Doer.run]] turn so subscriber errors remain isolated. */
			private def expire(): Unit = {
				if !isSettled && !isClosed then {
					isSettled = true
					cancelBackoff()
					removeActiveCommand(this)
					val fs = failoverState
					val lastErr = if fs ne null then fs.lastFailure else null
					val timeoutExc =
						if lastErr eq null then new TimeoutException("Command timed out")
						else {
							val rawMsg = lastErr.getMessage
							val detail = if (rawMsg ne null) && rawMsg.nonEmpty then rawMsg else lastErr.getClass.getSimpleName
							val exc = new TimeoutException(s"Command timed out (last failure: $detail)")
							exc.initCause(lastErr)
							exc
						}
					// Isolate failure notification on its own sequencer turn so a throwing or re-entrant subscriber cannot abort transport failure loops, backoff wake-up callbacks, or caller state transitions.
					sequencer.run {
						trapSync(timeoutExc)
					}
				}
			}

			// PendingCommand acts as its own MonoObserver because at most one transport attempt is in flight per command, avoiding per-attempt callback allocations.
			override def onSuccess(response: ResponseToClient): Unit = {
				val target = currentTarget
				if !isSettled && !isClosed && (target ne null) then {
					val fromPeer = target.nn
					// Clear currentTarget before handling the response so a synchronous retry dispatch sets the next target without interference.
					currentTarget = null
					response match {
						case processed: Processed =>
							recordLeaderHint(fromPeer)
							isSettled = true
							cancelBackoff()
							removeActiveCommand(this)
							captureSync(processed)

						case RedirectTo(otherParticipants) =>
							// Materialize failover state before absorbing otherParticipants so prependUntriedCandidates places advisory targets ahead of previously known peers.
							val fs = ensureFailoverState(fromPeer)
							absorbParticipants(otherParticipants)
							updateLeaderHintFromAdvisory(fromPeer, otherParticipants)
							attemptFlag = if attemptFlag == FIRST_ATTEMPT then REDIRECTED else attemptFlag | REDIRECTED
							fs.prependUntriedCandidates(otherParticipants)
							dispatch(fs)

						case Unable(nextAttemptFlag, otherParticipants) =>
							// Materialize failover state before updating knownParticipants so advisory targets are prepended in priority order.
							val fs = ensureFailoverState(fromPeer)
							clearLeaderHintIf(fromPeer)
							absorbParticipants(otherParticipants)
							attemptFlag = nextAttemptFlag
							fs.prependUntriedCandidates(otherParticipants)
							dispatch(fs)
					}
				}
			}

			override def onError(cause: Throwable): Unit = {
				val target = currentTarget
				if !isSettled && !isClosed && (target ne null) then {
					val failedPeer = target.nn
					currentTarget = null
					clearLeaderHintIf(failedPeer)
					val fs = ensureFailoverState(failedPeer)
					fs.recordFailure(cause)
					if transport.isDeadlineReached(deadline) then expire()
					else {
						// Promote REDIRECTED directly to LEADERSHIP_VACATED when the redirected leader fails, signaling to the next peer that leadership appears vacated.
						attemptFlag = if attemptFlag == REDIRECTED then LEADERSHIP_VACATED else attemptFlag | FALLBACK
						dispatch(fs)
					}
				}
			}
		}

		/** Removes `cmd` from [[activeCommands]] in O(1) swap-and-pop time when settled or expired.
		 * @param cmd command state to remove. */
		private def removeActiveCommand(cmd: PendingCommand): Unit = {
			val idx = cmd.activeIndex
			if idx >= 0 then {
				// Swap-and-pop reordering is safe because activeCommands is iterated only during client shutdown.
				val lastIdx = activeCommands.length - 1
				if idx != lastIdx then {
					val moved = activeCommands(lastIdx)
					moved.activeIndex = idx
					activeCommands(idx) = moved
				}
				activeCommands.remove(lastIdx)
				cmd.activeIndex = -1
			}
		}
	}
}
