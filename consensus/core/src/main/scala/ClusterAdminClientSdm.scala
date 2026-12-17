package readren.consensus

import protocol.*
import readren.common.Maybe
import readren.sequencer.*

import java.nio.channels.ClosedChannelException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.immutable.ListSet
import scala.collection.mutable

/** Companion housing the client-level [[ElectorateChangeOutcome]] ADT returned by [[ClusterAdminClientSdm.ClusterAdminClient.requestElectorateChange]]. */
object ClusterAdminClientSdm {

	/** Resolved cluster-level outcome of an administrative electorate reconfiguration submitted via [[ClusterAdminClientSdm.ClusterAdminClient.requestElectorateChange]].\
	 * Transport, deadline, and client lifecycle failures remain on the [[readren.sequencer.Doer.Capture]] failure channel ([[java.util.concurrent.TimeoutException]] or [[java.nio.channels.ClosedChannelException]]). */
	enum ElectorateChangeOutcome[+P] {
		/** The requested electorate reconfiguration was durably replicated and committed by the cluster leader.
		 * @param electorateIndex the committed [[RecordIndex]] of the [[protocol.SoleElectorateChange]] record that established the target electorate. */
		case Changed(electorateIndex: RecordIndex) extends ElectorateChangeOutcome[Nothing]

		/** The cluster leader already had the requested target electorate committed when the request was evaluated.
		 * @param electorateIndex the committed [[RecordIndex]] of the [[protocol.SoleElectorateChange]] record corresponding to the already active electorate. */
		case AlreadyChanged(electorateIndex: RecordIndex) extends ElectorateChangeOutcome[Nothing]

		/** The cluster leader rejected the request because a different electorate reconfiguration is currently in progress (`inProgressRequestId != requestId` and `inProgressTargetParticipants != desiredParticipants`).
		 * @param inProgressRequestId identifier of the conflicting reconfiguration currently executing on the leader.
		 * @param inProgressTargetParticipants complete target participant set of the conflicting reconfiguration currently executing on the leader. */
		case ConflictingChangeInProgress[P](
			inProgressRequestId: ElectorateChangeRequestId,
			inProgressTargetParticipants: Set[P]
		) extends ElectorateChangeOutcome[P]

		/** Every candidate participant contacted across a complete round explicitly replied [[protocol.ElectorateChangeResponse.Stopped]] with zero transport failures, zero timeouts, and zero non-`Stopped` responses.\
		 * This outcome does not by itself prove that the requested target electorate was committed: callers with authoritative cluster inventory must compare [[stoppedParticipants]] against that inventory to distinguish a completed empty-electorate shutdown (for example after a lost reply) from a stale seed list targeting participants that were retired by an earlier disjoint migration.
		 * @param stoppedParticipants non-empty, insertion-ordered set of participant identifiers that explicitly returned [[protocol.ElectorateChangeResponse.Stopped]] during the unanimous round. */
		case AllKnownParticipantsStopped[P](
			stoppedParticipants: ListSet[P]
		) extends ElectorateChangeOutcome[P]
	}
}

/** Transport-agnostic, clock-free service definition module providing a cluster-aware administrative client dedicated to dynamic electorate reconfiguration ([[ClusterAdminClient.requestElectorateChange]]).\
 * Depends strictly on [[ParticipantIdentityCdm]] (omitting application command and state-machine response types). All routing state transitions, sticky leader affinity, advisory participant discovery, candidate queue management, retry orchestration, and returned [[sequencer.Capture]] completions execute strictly on [[sequencer]], while network transport, deadline accounting, and retry backoff timing are delegated to [[AdminClientTransport]]. */
trait ClusterAdminClientSdm extends ParticipantIdentityCdm {
	import ClusterAdminClientSdm.ElectorateChangeOutcome

	/** Execution sequencer confining all electorate-change routing state transitions, retry scheduling callbacks, and returned [[sequencer.Capture]] completions. */
	val sequencer: Doer

	/** Required transport, deadline, and backoff delegate interface specifying the network and timing capabilities that [[ClusterAdminClient]] requires from the instance returned by [[newAdminClientTransport]].\
	 * Each [[ClusterAdminClient]] owns one dedicated [[AdminClientTransport]] delegate for its entire lifetime and invokes all methods on this trait strictly on [[sequencer]].\
	 * Implementations must never block [[sequencer]], must complete returned [[sequencer.Capture]] instances and invoke [[scheduleBackoff]] callbacks strictly on [[sequencer]], and must never throw synchronously from [[sequencer.Capture]]-returning methods (reporting all operational failures via a failed [[sequencer.Capture]]). */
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
	 * Maintains sticky leader affinity, follows advisory [[ElectorateChangeResponse.AskTheLeader]] redirections without mutating presumed membership on non-terminal hints, prunes obsolete participants and fallback seeds strictly behind monotonic committed [[RecordIndex]] watermarks, reconciles indeterminate `RequestTrackingLost*` responses and `WaitGhostLeaderIsDemoted` / `Excluded` / `Stopped` rotations across participants, retries non-conflicting `AnotherChangeInProgress` notifications via backoff, settles promptly with [[ClusterAdminClientSdm.ElectorateChangeOutcome.AllKnownParticipantsStopped]] when a complete candidate round unanimously returns `Stopped`, and returns conflicting changes via [[ClusterAdminClientSdm.ElectorateChangeOutcome.ConflictingChangeInProgress]].
	 * @param seedParticipants non-empty initial set of known cluster participant identifiers used when no leader hint is cached or when advisory candidate lists are exhausted, until superseded by a committed non-empty reconfiguration watermark. */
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

		/** Fallback participant pool seeded from [[seedParticipants]] and pruned alongside [[knownParticipants]] when a higher committed non-empty reconfiguration watermark is observed. */
		private var fallbackParticipants: ListSet[ParticipantId] = seedParticipants

		/** Highest committed [[RecordIndex]] observed on terminal [[ElectorateChangeResponse.SuccessfullyChanged]] or [[ElectorateChangeResponse.AlreadyChanged]] replies. */
		private var highestObservedElectorateIndex: RecordIndex = 0L

		/** All active, non-completed electorate-change requests tracked for orderly shutdown on [[close]]. */
		private val activeRequests: mutable.ArrayBuffer[PendingElectorateChangeRequest] = mutable.ArrayBuffer.empty

		/** Returns the currently cached leader participant identifier, if any. Must be invoked on [[sequencer]]. */
		def currentLeaderHint: Maybe[ParticipantId] = {
			assert(sequencer.isInSequence)
			leaderHint
		}

		/** Submits an electorate reconfiguration request to the consensus cluster, following redirects and reconciling non-terminal outcomes until resolving with a [[ClusterAdminClientSdm.ElectorateChangeOutcome]] ([[ClusterAdminClientSdm.ElectorateChangeOutcome.Changed]], [[ClusterAdminClientSdm.ElectorateChangeOutcome.AlreadyChanged]], [[ClusterAdminClientSdm.ElectorateChangeOutcome.ConflictingChangeInProgress]], or [[ClusterAdminClientSdm.ElectorateChangeOutcome.AllKnownParticipantsStopped]]), or failing on [[RequestDeadline]] expiration or client closure.\
		 * Must be invoked on [[sequencer]].
		 * @param requestId unique identifier distinguishing this reconfiguration request.
		 * @param desiredParticipants complete desired participant set for the target electorate.
		 * @return a [[sequencer.Capture]] completing with the resolved [[ClusterAdminClientSdm.ElectorateChangeOutcome]], or failing with [[java.util.concurrent.TimeoutException]] or [[java.nio.channels.ClosedChannelException]]. */
		def requestElectorateChange(
			requestId: ElectorateChangeRequestId,
			desiredParticipants: Set[ParticipantId]
		): sequencer.Capture[ElectorateChangeOutcome[ParticipantId]] = {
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

		/** Updates [[leaderHint]], [[knownParticipants]], and [[fallbackParticipants]] using the committed [[RecordIndex]] watermark carried by terminal replies.\
		 * Only a strictly newer watermark may replace [[knownParticipants]] and [[fallbackParticipants]] (and never to an empty set), preventing delayed or reordered replies from an earlier configuration from erasing a newer settled electorate. */
		private def recordCommittedElectorate(fromPeer: ParticipantId, electorateIndex: RecordIndex, desiredParticipants: Set[ParticipantId]): Unit = {
			if electorateIndex > highestObservedElectorateIndex then {
				highestObservedElectorateIndex = electorateIndex
				// Retain fromPeer as leaderHint only if it remains in the newly committed electorate; a self-excluding leader steps down after commit.
				if desiredParticipants.contains(fromPeer) then setLeaderHint(fromPeer)
				else clearLeaderHintIf(fromPeer)
				if desiredParticipants.nonEmpty then {
					val committedSet = ListSet.from(desiredParticipants)
					knownParticipants = committedSet
					fallbackParticipants = committedSet
				}
			} else if electorateIndex == highestObservedElectorateIndex then {
				// Equal watermark preserves any fresher advisory hints absorbed after an external migration while keeping leaderHint current.
				if desiredParticipants.contains(fromPeer) then setLeaderHint(fromPeer)
				else clearLeaderHintIf(fromPeer)
			}
			// Stale replies (electorateIndex < highestObservedElectorateIndex) must not alter leaderHint, knownParticipants, or fallbackParticipants.
		}

		/** Moves `peer` to the tail of [[knownParticipants]] (and [[fallbackParticipants]] if present) without removing it, preserving full candidate coverage across multi-round shutdowns. */
		private def demoteKnownParticipant(peer: ParticipantId): Unit = {
			if knownParticipants.size > 1 && knownParticipants.contains(peer) then {
				knownParticipants = (knownParticipants - peer) + peer
			}
			if fallbackParticipants.size > 1 && fallbackParticipants.contains(peer) then {
				fallbackParticipants = (fallbackParticipants - peer) + peer
			}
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
		) extends sequencer.Captor[ElectorateChangeOutcome[ParticipantId]], sequencer.MonoObserver[ElectorateChangeResponse[ParticipantId]] {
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
			/** Whether every completed attempt in the current round has explicitly returned [[ElectorateChangeResponse.Stopped]]. */
			private var allRoundRepliesStopped: Boolean = true
			/** Lazily allocated buffer recording peers that returned [[ElectorateChangeResponse.Stopped]] while [[allRoundRepliesStopped]] holds. */
			private var roundStoppedParticipants: mutable.ArrayBuffer[ParticipantId] | Null = null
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

			/** Marks the current candidate round as not unanimously stopped and clears any collected [[roundStoppedParticipants]]. */
			private def markRoundNotUnanimouslyStopped(): Unit = {
				allRoundRepliesStopped = false
				if roundStoppedParticipants ne null then roundStoppedParticipants.nn.clear()
			}

			/** Records an explicit [[ElectorateChangeResponse.Stopped]] reply from `fromPeer` when the current round remains unanimously stopped. */
			private def recordStoppedReply(fromPeer: ParticipantId): Unit = {
				if allRoundRepliesStopped then {
					if roundStoppedParticipants eq null then roundStoppedParticipants = mutable.ArrayBuffer.empty
					roundStoppedParticipants.nn.addOne(fromPeer)
				}
			}

			/** Populates [[candidateQueue]], clears [[roundAttempted]], and resets round-unanimity tracking at the start of a retry round, prioritizing [[leaderHint]] followed by [[knownParticipants]], [[fallbackParticipants]], and finally [[desiredParticipants]] for post-reconfiguration recovery. */
			private def seedCandidatesForRound(): Unit = {
				roundAttempted.clear()
				candidateQueue.clear()
				allRoundRepliesStopped = true
				if roundStoppedParticipants ne null then roundStoppedParticipants.nn.clear()
				leaderHint.foreach { leader =>
					candidateQueue.append(leader)
				}
				for peer <- knownParticipants do {
					if !candidateQueue.contains(peer) then candidateQueue.append(peer)
				}
				for fallback <- fallbackParticipants do {
					if !candidateQueue.contains(fallback) then candidateQueue.append(fallback)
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

			/** Removes and returns the next candidate in [[candidateQueue]] that has not yet been attempted in this round, or `null` if none remain. */
			private def dequeueNextUntriedCandidate(): ParticipantId | Null = {
				var nextTarget: ParticipantId | Null = null
				while (nextTarget eq null) && candidateQueue.nonEmpty do {
					val candidate = candidateQueue.removeHead()
					if !roundAttempted.contains(candidate) then {
						nextTarget = candidate
					}
				}
				nextTarget
			}

			/** Dispatches this request to the next untried candidate in [[candidateQueue]], settles immediately with [[ClusterAdminClientSdm.ElectorateChangeOutcome.AllKnownParticipantsStopped]] when a complete round unanimously returned `Stopped`, expires if its deadline is reached before another dispatch or backoff, or schedules a backoff wait otherwise. */
			private def dispatch(): Unit = {
				if !isSettled && !isClosed then {
					var nextTarget = dequeueNextUntriedCandidate()
					if (nextTarget eq null) && allRoundRepliesStopped then {
						// Probe any candidates concurrently absorbed into knownParticipants or fallbackParticipants before declaring the round unanimously stopped.
						for peer <- knownParticipants do {
							if !roundAttempted.contains(peer) then candidateQueue.append(peer)
						}
						for peer <- fallbackParticipants do {
							if !roundAttempted.contains(peer) && !candidateQueue.contains(peer) then candidateQueue.append(peer)
						}
						nextTarget = dequeueNextUntriedCandidate()
					}
					if nextTarget ne null then {
						if transport.isDeadlineReached(deadline) then expire()
						else {
							val target = nextTarget.nn
							roundAttempted.add(target)
							currentTarget = target
							transport.sendElectorateChange(target, requestId, desiredParticipants, deadline).triggerSync(this)
						}
					} else if allRoundRepliesStopped && (roundStoppedParticipants ne null) && roundStoppedParticipants.nn.nonEmpty then {
						settle(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet.from(roundStoppedParticipants.nn)))
					} else {
						scheduleBackoff()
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

			/** Completes this request with `outcome` and cancels any active retry backoff.
			 * @param outcome resolved client-level outcome delivered to the captor caller. */
			private def settle(outcome: ElectorateChangeOutcome[ParticipantId]): Unit = {
				isSettled = true
				cancelBackoff()
				removeActiveRequest(this)
				captureSync(outcome)
			}

			/** Updates routing state after receiving an [[ElectorateChangeResponse.Excluded]] or [[ElectorateChangeResponse.Stopped]] reply from `fromPeer`, evicting `fromPeer` only when non-empty successor hints are provided and otherwise demoting it so multi-round empty-electorate shutdowns retain full candidate coverage.
			 * @param fromPeer participant reporting excluded or stopped status.
			 * @param suggested advisory replacement participant hints. */
			private def handleExcludedOrStopped(fromPeer: ParticipantId, suggested: Iterable[ParticipantId]): Unit = {
				clearLeaderHintIf(fromPeer)
				absorbParticipants(suggested)
				if suggested.nonEmpty then removeParticipantIfNotLast(fromPeer)
				else demoteKnownParticipant(fromPeer)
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
						case ElectorateChangeResponse.SuccessfullyChanged(electorateIndex) =>
							recordCommittedElectorate(fromPeer, electorateIndex, desiredParticipants)
							settle(ElectorateChangeOutcome.Changed(electorateIndex))

						case ElectorateChangeResponse.AlreadyChanged(electorateIndex) =>
							recordCommittedElectorate(fromPeer, electorateIndex, desiredParticipants)
							settle(ElectorateChangeOutcome.AlreadyChanged(electorateIndex))

						case ElectorateChangeResponse.AnotherChangeInProgress(inProgressRequestId, inProgressTargetParticipants, _) =>
							val suggested = response.suggestedParticipants
							absorbParticipants(suggested)
							// Retry via backoff when the in-progress reconfiguration matches this request's identity or target electorate; settle immediately on a genuinely conflicting change.
							if inProgressRequestId == requestId || inProgressTargetParticipants == desiredParticipants then {
								markRoundNotUnanimouslyStopped()
								val iter = suggested.iterator
								if iter.hasNext then setLeaderHint(iter.next())
								scheduleBackoff()
							} else {
								setLeaderHint(fromPeer)
								settle(ElectorateChangeOutcome.ConflictingChangeInProgress(inProgressRequestId, inProgressTargetParticipants))
							}

						case _: ElectorateChangeResponse.AskTheLeader[?] =>
							markRoundNotUnanimouslyStopped()
							val suggested = response.suggestedParticipants
							absorbParticipants(suggested)
							updateLeaderHintFromAdvisory(fromPeer, suggested)
							prependUntriedCandidates(suggested)
							dispatch()

						case _: ElectorateChangeResponse.Excluded[?] =>
							markRoundNotUnanimouslyStopped()
							handleExcludedOrStopped(fromPeer, response.suggestedParticipants)

						case _: ElectorateChangeResponse.Stopped[?] =>
							recordStoppedReply(fromPeer)
							handleExcludedOrStopped(fromPeer, response.suggestedParticipants)

						case _: (
							ElectorateChangeResponse.WaitGhostLeaderIsDemoted[?] |
							ElectorateChangeResponse.CatchingUp[?] |
							ElectorateChangeResponse.Secluded[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted[?] |
							ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted[?]
						) =>
							markRoundNotUnanimouslyStopped()
							handleNonTerminalHint(fromPeer, response.suggestedParticipants)
					}
				}
			}

			override def onError(cause: Throwable): Unit = {
				val target = currentTarget
				if !isSettled && !isClosed && (target ne null) then {
					val failedPeer = target.nn
					currentTarget = null
					markRoundNotUnanimouslyStopped()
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
