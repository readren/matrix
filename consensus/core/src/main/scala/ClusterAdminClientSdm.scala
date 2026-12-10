package readren.consensus

import protocol.*
import readren.common.Maybe
import readren.sequencer.*

import java.nio.channels.ClosedChannelException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.immutable.ListSet
import scala.collection.mutable

/** Transport-agnostic, clock-free service definition module providing a cluster-aware administrative client dedicated to dynamic electorate reconfiguration ([[ClusterAdminClient.requestElectorateChange]]).\
 * Depends strictly on [[ParticipantIdentityCdm]] (omitting application command and state-machine response types). All routing state transitions, sticky leader affinity, advisory participant discovery, candidate queue management, retry orchestration, and returned [[sequencer.Capture]] completions execute strictly on [[sequencer]], while network transport, deadline accounting, and retry backoff timing are delegated to [[AdminClientTransport]]. */
trait ClusterAdminClientSdm extends ParticipantIdentityCdm {

	/** Execution sequencer confining all electorate-change routing state transitions, retry scheduling callbacks, and returned [[sequencer.Capture]] completions. */
	val sequencer: Doer

	/** Required transport, deadline, and backoff delegate interface specifying the network and timing capabilities that [[ClusterAdminClient]] requires from the instance returned by [[newAdminClientTransport]].\
	 * Each [[ClusterAdminClient]] owns one dedicated [[AdminClientTransport]] delegate for its entire lifetime and invokes all methods on this trait strictly on [[sequencer]].\
	 * Implementations must never block [[sequencer]] and must complete returned [[sequencer.Capture]] instances and invoke [[scheduleBackoff]] callbacks strictly on [[sequencer]]. */
	trait AdminClientTransport {
		/** Determines the end-to-end [[RequestDeadline]] for an electorate reconfiguration request submitted now, applying the transport's configured timeout policy against its private clock.\
		 * Invoked strictly on [[sequencer]] once per submission; implementations may lazily initialize or start non-blocking timer state on invocation. The deadline encoding, time units, and underlying clock or timer mechanism remain private to the transport implementation.
		 * @return the opaque [[RequestDeadline]] bounding how long the reconfiguration request may remain pending. */
		def determineRequestDeadline(): RequestDeadline

		/** Returns `true` once `deadline` has been reached and the owning request must fail with [[java.util.concurrent.TimeoutException]].\
		 * Invoked strictly on [[sequencer]].
		 * @param deadline submission deadline determined by [[determineRequestDeadline]] for the active request. */
		def isDeadlineReached(deadline: RequestDeadline): Boolean

		/** Dispatches a single electorate-change attempt to `participantId` for `requestId` targeting `desiredParticipants` under `deadline`.\
		 * Invoked strictly on [[sequencer]]. Must not block [[sequencer]], and must complete the returned [[sequencer.Capture]] strictly on [[sequencer]] with either a protocol [[ElectorateChangeResponse]] or a failure [[Throwable]] (failing with [[java.util.concurrent.TimeoutException]] if the attempt outlives its per-attempt timeout or `deadline`, or [[java.nio.channels.ClosedChannelException]] once closed).
		 * @param participantId identifier of the target cluster participant.
		 * @param requestId unique administrative identifier of the electorate reconfiguration request.
		 * @param desiredParticipants complete desired participant set for the target electorate.
		 * @param deadline submission-scoped deadline bounding how long the attempt may remain pending.
		 * @return a [[sequencer.Capture]] resolving to the participant's [[ElectorateChangeResponse]] or failing on transport, timeout, or closure error. */
		def sendElectorateChange(
			participantId: ParticipantId,
			requestId: ElectorateChangeRequestId,
			desiredParticipants: Set[ParticipantId],
			deadline: RequestDeadline
		): sequencer.Capture[ElectorateChangeResponse[ParticipantId]]

		/** Schedules a deferred retry `callback` on [[sequencer]] after an exhausted round or matching [[ElectorateChangeResponse.AnotherChangeInProgress]], respecting `deadline`.\
		 * Invoked strictly on [[sequencer]]. Must invoke `callback` at most once and strictly on [[sequencer]], unless aborted via the returned [[WakeUpToken]] or [[close]].
		 * @param wakeUpsDone zero-based count of prior backoff cycles completed for the same request.
		 * @param deadline submission-scoped deadline used to cap or reject the backoff delay.
		 * @param callback function to invoke on [[sequencer]] once the backoff delay elapses.
		 * @return a [[WakeUpToken]] that can be passed to [[WakeUpToken.cancel]] to abort the pending backoff. */
		def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken

		/** Initiates orderly delegate shutdown and cancellation of all pending transport operations and timers.\
		 * Invoked at most once and strictly on [[sequencer]] when the owning [[ClusterAdminClient]] closes; must not block [[sequencer]]. */
		def close(): Unit
	}

	/** Factory hook invoked once during [[ClusterAdminClient]] construction to instantiate the dedicated [[AdminClientTransport]] delegate owned by that client instance.
	 * @param isClosed thread-safe predicate returning `true` once [[ClusterAdminClient.close]] has been called, allowing off-sequencer transport callbacks to short-circuit cleanly.
	 * @return the dedicated [[AdminClientTransport]] delegate managing network and timing operations for the client. */
	protected def newAdminClientTransport(isClosed: () => Boolean): AdminClientTransport

	/** Cluster-aware, [[sequencer]]-confined client dedicated to cluster electorate reconfiguration requests.\
	 * Maintains sticky leader affinity, follows advisory [[ElectorateChangeResponse.AskTheLeader]] redirections without mutating presumed membership on non-terminal hints, reconciles indeterminate `RequestTrackingLost*` responses and `WaitGhostLeaderIsDemoted` / `Excluded` / `Stopped` rotations across participants, retries non-conflicting `AnotherChangeInProgress` notifications via backoff, and returns conflicting `AnotherChangeInProgress` replies promptly to the caller.
	 * @param seedParticipants non-empty initial set of known cluster participant identifiers used when no leader hint is cached or when advisory candidate lists are exhausted. */
	open class ClusterAdminClient(seedParticipants: ListSet[ParticipantId]) {
		require(seedParticipants.nonEmpty, "seedParticipants must not be empty")

		/** Latch flag set on [[close]] to abort new submissions, dispatches, and wake-up callbacks. */
		@volatile private var isClosed: Boolean = false

		/** Single-shot guard ensuring [[close]] schedules teardown on [[sequencer]] at most once. */
		private val closeScheduled: AtomicBoolean = new AtomicBoolean(false)

		/** Underlying transport and host-timing adapter owned by this administrative client instance. */
		private val transport: AdminClientTransport = newAdminClientTransport(() => isClosed)

		/** Current cached leader identifier used as the preferred first target for new electorate-change requests. */
		private var leaderHint: Maybe[ParticipantId] = Maybe.empty

		/** Known participant identifiers discovered from [[seedParticipants]], advisory responses, and completed reconfigurations. */
		private var knownParticipants: ListSet[ParticipantId] = seedParticipants

		/** All active, non-completed electorate-change requests tracked for orderly shutdown on [[close]]. */
		private val activeRequests: mutable.ArrayBuffer[PendingElectorateChangeRequest] = mutable.ArrayBuffer.empty

		/** Returns the currently cached leader participant identifier, if any. Must be invoked on [[sequencer]]. */
		def currentLeaderHint: Maybe[ParticipantId] = {
			assert(sequencer.isInSequence)
			leaderHint
		}

		/** Submits an electorate reconfiguration request to the consensus cluster, following redirects and reconciling non-terminal outcomes until a terminal outcome ([[ElectorateChangeResponse.SuccessfullyChanged]] or [[ElectorateChangeResponse.AlreadyChanged]]), a conflicting [[ElectorateChangeResponse.AnotherChangeInProgress]], or [[RequestDeadline]] expiration occurs.\
		 * Must be invoked on [[sequencer]].
		 * @param requestId unique identifier distinguishing this reconfiguration request.
		 * @param desiredParticipants complete desired participant set for the target electorate.
		 * @return a [[sequencer.Capture]] completing with the terminal or conflicting [[ElectorateChangeResponse]], or failing with [[java.util.concurrent.TimeoutException]] or [[java.nio.channels.ClosedChannelException]]. */
		def requestElectorateChange(
			requestId: ElectorateChangeRequestId,
			desiredParticipants: Set[ParticipantId]
		): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
			assert(sequencer.isInSequence)
			if isClosed then sequencer.Failed(new ClosedChannelException())
			else {
				val pendingRequest = new PendingElectorateChangeRequest(requestId, desiredParticipants, transport.determineRequestDeadline())
				pendingRequest.activeIndex = activeRequests.length
				activeRequests.addOne(pendingRequest)
				pendingRequest.start()
				pendingRequest
			}
		}

		/** Marks the administrative client closed, cancels all active retry backoffs, fails active requests with [[java.nio.channels.ClosedChannelException]], and closes the underlying [[AdminClientTransport]].\
		 * Thread-safe and idempotent. */
		def close(): Unit = {
			isClosed = true
			if closeScheduled.compareAndSet(false, true) then {
				sequencer.run {
					val snapshot = activeRequests.toArray
					activeRequests.clear()
					// Mark requests settled and cancel backoffs before closing the transport so transport callbacks cannot trigger re-entrant retries.
					var requestIndex = 0
					while requestIndex < snapshot.length do {
						snapshot(requestIndex).markClosedForShutdown()
						requestIndex += 1
					}
					try transport.close()
					finally {
						var trapIndex = 0
						while trapIndex < snapshot.length do {
							val pending = snapshot(trapIndex)
							// Isolate each subscriber notification on its own sequencer turn so one throwing callback cannot prevent sibling requests from failing.
							sequencer.run(pending.trapSync(new ClosedChannelException()))
							trapIndex += 1
						}
					}
				}
			}
		}

		/** Updates [[leaderHint]] to `peer` only when the cached reference identity differs. */
		private def setLeaderHint(peer: ParticipantId): Unit = {
			// Guard with reference identity to skip redundant reference stores without invoking virtual equals on repeated hints.
			if !leaderHint.is(peer) then leaderHint = Maybe(peer)
		}

		/** Clears [[leaderHint]] if it currently matches `peer`. */
		private def clearLeaderHintIf(peer: ParticipantId): Unit = {
			if leaderHint.contains(peer) then leaderHint = Maybe.empty
		}

		/** Updates [[leaderHint]] to the first participant in `suggested`, or clears it when `fromPeer` matches the current hint and `suggested` is empty. */
		private def updateLeaderHintFromAdvisory(fromPeer: ParticipantId, suggested: Iterable[ParticipantId]): Unit = {
			val iter = suggested.iterator
			// Update leaderHint to the first suggested peer, or clear it if the hinted peer returned an empty advisory list.
			if iter.hasNext then setLeaderHint(iter.next())
			else clearLeaderHintIf(fromPeer)
		}

		/** Merges `participants` into [[knownParticipants]] in discovery order. */
		private def absorbParticipants(participants: Iterable[ParticipantId]): Unit = {
			knownParticipants = knownParticipants ++ participants
		}

		/** Prepends `participants` ahead of existing [[knownParticipants]] so subsequent rounds probe the newly committed electorate before retired peers. */
		private def prependKnownParticipants(participants: Set[ParticipantId]): Unit = {
			// Prepend desiredParticipants ahead of previously known peers so subsequent rounds probe members of the newly committed electorate before retired participants.
			knownParticipants = ListSet.from(participants) ++ knownParticipants
		}

		/** Removes `peer` from [[knownParticipants]] while preserving at least one known participant for future discovery. */
		private def removeParticipantIfNotLast(peer: ParticipantId): Unit = {
			// Keep at least one known participant so candidate discovery never becomes empty if every peer transiently reports exclusion.
			if knownParticipants.size > 1 then knownParticipants = knownParticipants - peer
		}

		/** Sequencer-confined promise, attempt observer, and routing state for a single submitted electorate reconfiguration request.
		 * @param requestId unique administrative identifier of the reconfiguration request.
		 * @param desiredParticipants target participant set requested for the cluster electorate.
		 * @param deadline unboxed end-to-end [[RequestDeadline]] bounding this request. */
		private final class PendingElectorateChangeRequest(
			val requestId: ElectorateChangeRequestId,
			val desiredParticipants: Set[ParticipantId],
			val deadline: RequestDeadline
		) extends sequencer.Captor[ElectorateChangeResponse[ParticipantId]], sequencer.MonoObserver[ElectorateChangeResponse[ParticipantId]] {
			/** Participants already attempted during the current retry round to enforce per-round cycle suppression. */
			private val roundAttempted: mutable.HashSet[ParticipantId] = mutable.HashSet.empty
			/** Ordered queue of remaining candidate participant identifiers for the current retry round. */
			private val candidateQueue: mutable.ArrayDeque[ParticipantId] = mutable.ArrayDeque.empty
			/** Target participant for the currently in-flight attempt, or `null` when idle or settled. */
			private var currentTarget: ParticipantId | Null = null
			/** Number of completed retry rounds for which a backoff wake-up has been requested. */
			private var backoffRoundCount: Int = 0
			/** Active backoff cancellation token, or [[Maybe.empty]] when not waiting on backoff. */
			private var backoffToken: Maybe[WakeUpToken] = Maybe.empty
			/** Most recent transport failure observed while dispatching this request, included in timeout diagnostics. */
			private var lastFailure: Throwable | Null = null
			/** Slot index of this request inside [[activeRequests]], or `-1` when not registered. */
			var activeIndex: Int = -1
			/** Whether this request has reached terminal completion, deadline expiration, or client shutdown. */
			private var isSettled: Boolean = false

			/** Begins execution of this submitted electorate-change request, expiring immediately if its deadline is already reached or starting the first candidate round otherwise. */
			def start(): Unit = {
				if transport.isDeadlineReached(deadline) then expire()
				else {
					seedCandidatesForRound()
					dispatch()
				}
			}

			/** Marks this request settled, detaches its slot index, and cancels any active retry backoff during [[close]]. */
			def markClosedForShutdown(): Unit = {
				activeIndex = -1
				isSettled = true
				cancelBackoff()
			}

			/** Cancels the pending retry-round backoff wake-up token if present and clears [[backoffToken]]. */
			private def cancelBackoff(): Unit = {
				if backoffToken.isDefined then {
					backoffToken.get.cancel()
					backoffToken = Maybe.empty
				}
			}

			/** Populates [[candidateQueue]] and clears [[roundAttempted]] at the start of a retry round, prioritizing [[leaderHint]] followed by [[knownParticipants]], [[seedParticipants]], and finally [[desiredParticipants]] for post-reconfiguration recovery. */
			private def seedCandidatesForRound(): Unit = {
				roundAttempted.clear()
				candidateQueue.clear()
				leaderHint.foreach { leader =>
					candidateQueue.append(leader)
				}
				for peer <- knownParticipants do {
					if !candidateQueue.contains(peer) then candidateQueue.append(peer)
				}
				for seed <- seedParticipants do {
					if !candidateQueue.contains(seed) then candidateQueue.append(seed)
				}
				for desired <- desiredParticipants do {
					if !candidateQueue.contains(desired) then candidateQueue.append(desired)
				}
			}

			/** Prepends untried advisory candidates in priority order to the front of [[candidateQueue]] while removing duplicates later in the queue.
			 * @param advisoryOrder ordered participant suggestions returned in a non-terminal [[ElectorateChangeResponse]]. */
			private def prependUntriedCandidates(advisoryOrder: Iterable[ParticipantId]): Unit = {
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

			/** Dispatches this request to the next untried candidate in [[candidateQueue]], expires if its deadline is reached, or schedules a backoff wait once all candidates in the current round are exhausted. */
			private def dispatch(): Unit = {
				if !isSettled && !isClosed then {
					if transport.isDeadlineReached(deadline) then expire()
					else {
						var nextTarget: ParticipantId | Null = null
						while (nextTarget eq null) && candidateQueue.nonEmpty do {
							val candidate = candidateQueue.removeHead()
							if !roundAttempted.contains(candidate) then {
								nextTarget = candidate
							}
						}
						if nextTarget ne null then {
							val target = nextTarget.nn
							roundAttempted.add(target)
							currentTarget = target
							transport.sendElectorateChange(target, requestId, desiredParticipants, deadline).triggerSync(this)
						} else {
							scheduleBackoff()
						}
					}
				}
			}

			/** Schedules a retry-round backoff for this request and prepares the next retry round's candidate queue, or expires immediately if its deadline is reached. */
			private def scheduleBackoff(): Unit = {
				if transport.isDeadlineReached(deadline) then expire()
				else {
					val wakeUpsDone = backoffRoundCount
					backoffRoundCount += 1
					val expectedBackoffRound = backoffRoundCount
					// Track synchronous firing and the expected backoff round so a callback invoked inline during scheduleBackoff cannot have its cleared token overwritten.
					var firedSynchronously = false
					val scheduledToken = transport.scheduleBackoff(
						wakeUpsDone,
						deadline,
						() => {
							if !isSettled && !isClosed && backoffRoundCount == expectedBackoffRound then {
								firedSynchronously = true
								backoffToken = Maybe.empty
								if transport.isDeadlineReached(deadline) then expire()
								else {
									// Seed candidates on wake-up rather than before sleeping so leader hints and membership discovered during backoff take priority.
									seedCandidatesForRound()
									dispatch()
								}
							}
						}
					)
					if !firedSynchronously && !isSettled && !isClosed && backoffRoundCount == expectedBackoffRound then {
						backoffToken = Maybe.some(scheduledToken)
					} else if !firedSynchronously then {
						scheduledToken.cancel()
					}
				}
			}

			/** Completes this request with `response` and cancels any active retry backoff.
			 * @param response terminal or conflicting response delivered to the captor caller. */
			private def settle(response: ElectorateChangeResponse[ParticipantId]): Unit = {
				isSettled = true
				cancelBackoff()
				removeActiveRequest(this)
				captureSync(response)
			}

			/** Updates routing state after receiving an excluded or stopped response from `fromPeer` and continues dispatch.
			 * @param fromPeer participant reporting excluded or stopped status.
			 * @param suggested advisory replacement participant hints. */
			private def handleExcludedOrStopped(fromPeer: ParticipantId, suggested: Iterable[ParticipantId]): Unit = {
				clearLeaderHintIf(fromPeer)
				absorbParticipants(suggested)
				removeParticipantIfNotLast(fromPeer)
				prependUntriedCandidates(suggested)
				dispatch()
			}

			/** Clears a stale leader hint on `fromPeer`, absorbs advisory `suggested` routing candidates, and continues dispatch.
			 * @param fromPeer participant returning the non-terminal response.
			 * @param suggested advisory candidate participants ordered by likelihood. */
			private def handleNonTerminalHint(fromPeer: ParticipantId, suggested: Iterable[ParticipantId]): Unit = {
				clearLeaderHintIf(fromPeer)
				absorbParticipants(suggested)
				prependUntriedCandidates(suggested)
				dispatch()
			}

			/** Expires this request once its [[RequestDeadline]] is reached, cancelling any backoff and failing the captor on a dedicated [[Doer.run]] turn so subscriber errors remain isolated. */
			private def expire(): Unit = {
				if !isSettled && !isClosed then {
					isSettled = true
					cancelBackoff()
					removeActiveRequest(this)
					val lastError = lastFailure
					val timeoutException =
						if lastError eq null then new TimeoutException(s"Electorate change request '$requestId' timed out")
						else {
							val rawMsg = lastError.getMessage
							val detail = if (rawMsg ne null) && rawMsg.nonEmpty then rawMsg else lastError.getClass.getSimpleName
							val exc = new TimeoutException(s"Electorate change request '$requestId' timed out (last failure: $detail)")
							exc.initCause(lastError)
							exc
						}
					// Isolate failure notification on its own sequencer turn so a throwing or re-entrant subscriber cannot abort transport failure loops, backoff wake-up callbacks, or caller state transitions.
					sequencer.run {
						trapSync(timeoutException)
					}
				}
			}

			// PendingElectorateChangeRequest acts as its own MonoObserver because at most one transport attempt is in flight per request, avoiding per-attempt callback allocations.
			override def onSuccess(response: ElectorateChangeResponse[ParticipantId]): Unit = {
				val target = currentTarget
				if !isSettled && !isClosed && (target ne null) then {
					val fromPeer = target.nn
					// Clear currentTarget before handling the response so a synchronous retry dispatch sets the next target without interference.
					currentTarget = null
					response match {
						case ElectorateChangeResponse.SuccessfullyChanged | ElectorateChangeResponse.AlreadyChanged =>
							// Retain fromPeer as leaderHint only if it remains in the new electorate; a self-excluding leader steps down after commit.
							if desiredParticipants.contains(fromPeer) then setLeaderHint(fromPeer)
							else clearLeaderHintIf(fromPeer)
							prependKnownParticipants(desiredParticipants)
							settle(response)

						case ElectorateChangeResponse.AnotherChangeInProgress(inProgressRequestId, inProgressTargetParticipants, _) =>
							val suggested = response.suggestedParticipants
							absorbParticipants(suggested)
							// Retry via backoff when the in-progress reconfiguration matches this request's identity or target electorate; settle immediately on a genuinely conflicting change.
							if inProgressRequestId == requestId || inProgressTargetParticipants == desiredParticipants then {
								val iter = suggested.iterator
								if iter.hasNext then setLeaderHint(iter.next())
								scheduleBackoff()
							} else {
								setLeaderHint(fromPeer)
								settle(response)
							}

						case _: ElectorateChangeResponse.AskTheLeader[?] =>
							val suggested = response.suggestedParticipants
							absorbParticipants(suggested)
							updateLeaderHintFromAdvisory(fromPeer, suggested)
							prependUntriedCandidates(suggested)
							dispatch()

						case _: (ElectorateChangeResponse.Excluded[?] | ElectorateChangeResponse.Stopped[?]) =>
							handleExcludedOrStopped(fromPeer, response.suggestedParticipants)

						case _: (
							ElectorateChangeResponse.WaitGhostLeaderIsDemoted[?] |
							ElectorateChangeResponse.CatchingUp[?] |
							ElectorateChangeResponse.Secluded[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted[?]
						) =>
							handleNonTerminalHint(fromPeer, response.suggestedParticipants)
					}
				}
			}

			override def onError(cause: Throwable): Unit = {
				val target = currentTarget
				if !isSettled && !isClosed && (target ne null) then {
					val failedPeer = target.nn
					currentTarget = null
					clearLeaderHintIf(failedPeer)
					// Preserve an earlier non-timeout failure across subsequent timeout retries so final timeout diagnostics retain the underlying transport cause.
					if !cause.isInstanceOf[TimeoutException] || (lastFailure eq null) then {
						lastFailure = cause
					}
					if transport.isDeadlineReached(deadline) then expire()
					else dispatch()
				}
			}
		}

		/** Removes `request` from [[activeRequests]] in O(1) swap-and-pop time when settled or expired.
		 * @param request request state to remove. */
		private def removeActiveRequest(request: PendingElectorateChangeRequest): Unit = {
			val idx = request.activeIndex
			if idx >= 0 then {
				// Swap-and-pop reordering is safe because activeRequests is iterated only during client shutdown.
				val lastIdx = activeRequests.length - 1
				if idx != lastIdx then {
					val moved = activeRequests(lastIdx)
					moved.activeIndex = idx
					activeRequests(idx) = moved
				}
				activeRequests.remove(lastIdx)
				request.activeIndex = -1
			}
		}
	}
}
