package readren.consensus

import ClusterAdminClientSdm.ElectorateChangeOutcome
import env.StepDoer
import protocol.*

import munit.FunSuite
import readren.common.Maybe

import java.io.IOException
import java.net.ConnectException
import java.nio.channels.ClosedChannelException
import java.util.Comparator
import java.util.concurrent.TimeoutException
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.util.{Failure, Success, Try}

/** Deterministic unit tests verifying [[ClusterAdminClientSdm]] routing, sticky leader caching, electorate-change response reconciliation, `AnotherChangeInProgress` handling, `RequestDeadline` / `scheduleBackoff` delegation, and close semantics using [[StepDoer]]. */
class ClusterAdminClientSdmTest extends FunSuite {

	private def readLeaderHint(h: Harness)(client: h.ClusterAdminClient): Maybe[String] = {
		var hint: Maybe[String] = Maybe.empty
		h.sequencer.run {
			hint = client.currentLeaderHint
		}
		h.sequencer.walk()
		hint
	}

	private final class ScriptedWakeUp(
		val wakeUpsDone: Int,
		val deadline: RequestDeadline,
		callback: () => Unit
	) extends WakeUpToken {
		var cancelled: Boolean = false
		var fired: Boolean = false

		override def cancel(): Unit = cancelled = true

		def fire(): Unit = {
			if !cancelled && !fired then {
				fired = true
				callback()
			}
		}
	}

	private class Harness(tag: String) extends ClusterAdminClientSdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String

		override val sequencer: StepDoer = new StepDoer(tag)

		final class ScriptedAttempt(
			val participantId: String,
			val requestId: ElectorateChangeRequestId,
			val desiredParticipants: Set[String],
			val deadline: RequestDeadline,
			val captor: sequencer.Captor[ElectorateChangeResponse[String]]
		)

		val sentAttempts: mutable.ArrayBuffer[(String, ElectorateChangeRequestId, Set[String])] = mutable.ArrayBuffer.empty
		val activeAttempts: mutable.ArrayBuffer[ScriptedAttempt] = mutable.ArrayBuffer.empty
		val allocatedDeadlines: mutable.ArrayBuffer[RequestDeadline] = mutable.ArrayBuffer.empty
		val wakeUps: mutable.ArrayBuffer[ScriptedWakeUp] = mutable.ArrayBuffer.empty
		var currentTick: Long = 0L
		var transportClosed: Boolean = false
		var transportCloseCount: Int = 0
		var autoRespond: (String, ElectorateChangeRequestId, Set[String]) => Option[Either[Throwable, ElectorateChangeResponse[String]]] =
			(_, _, _) => None

		def expireDeadline(deadline: RequestDeadline): Unit = {
			if (currentTick - deadline.toRaw) < 0L then currentTick = deadline.toRaw
		}

		override protected def newAdminClientTransport(isClosed: () => Boolean): AdminClientTransport =
			new AdminClientTransport {
				override def determineRequestDeadline(): RequestDeadline = {
					val d = RequestDeadline.fromRaw(currentTick + 100L)
					allocatedDeadlines.addOne(d)
					d
				}

				override def isDeadlineReached(deadline: RequestDeadline): Boolean = (currentTick - deadline.toRaw) >= 0L

				override def sendElectorateChange(
					participantId: String,
					requestId: ElectorateChangeRequestId,
					desiredParticipants: Set[String],
					deadline: RequestDeadline
				): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] = {
					sentAttempts.addOne((participantId, requestId, desiredParticipants))
					val captor = sequencer.Captor[ElectorateChangeResponse[String]]()
					val attempt = new ScriptedAttempt(participantId, requestId, desiredParticipants, deadline, captor)
					activeAttempts.addOne(attempt)
					autoRespond(participantId, requestId, desiredParticipants).foreach {
						case Right(response) =>
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								if !isClosed() then captor.captureSync(response)
							}
						case Left(error) =>
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								if !isClosed() then captor.trapSync(error)
							}
					}
					captor
				}

				override def scheduleBackoff(wakeUpsDone: Int, deadline: RequestDeadline, callback: () => Unit): WakeUpToken = {
					val token = new ScriptedWakeUp(wakeUpsDone, deadline, callback)
					wakeUps.addOne(token)
					token
				}

				override def close(): Unit = {
					transportClosed = true
					transportCloseCount += 1
					val snapshot = activeAttempts.toArray
					activeAttempts.clear()
					snapshot.foreach { attempt =>
						attempt.captor.trapSync(new ClosedChannelException())
					}
				}
			}

		def backoffWakeUps: Seq[ScriptedWakeUp] = wakeUps.toSeq
	}

	test("ClusterAdminClient follows AskTheLeader, caches sticky leader, allocates budgets, and clears excluded leader hint") {
		val h = new Harness("admin-sdm-redirect")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n2", "n1"))))
			case ("n2", "req-1", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(3L)))
			case ("n2", "req-2", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(5L)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		// First change keeps n2 in desiredParticipants -> n2 stays cached as leaderHint.
		var firstOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-1", Set("n2", "n3")).andThen(
				ok => firstOutcome = Some(Success(ok)),
				err => firstOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(firstOutcome, Some(Success(ElectorateChangeOutcome.Changed(3L))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n2"))
		assertEquals(h.sentAttempts.map(_._1).toSeq, Seq("n1", "n2"))
		assertEquals(h.allocatedDeadlines.length, 1)
		assert(h.backoffWakeUps.isEmpty)

		// Second change excludes n2 from desiredParticipants -> leaderHint clears once n2 reports SuccessfullyChanged.
		var secondOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-2", Set("n3", "n4")).andThen(
				ok => secondOutcome = Some(Success(ok)),
				err => secondOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(secondOutcome, Some(Success(ElectorateChangeOutcome.Changed(5L))))
		assertEquals(readLeaderHint(h)(client), Maybe.empty)
		assertEquals(h.sentAttempts.drop(2).map(_._1).toSeq, Seq("n2"))
		assertEquals(h.allocatedDeadlines.length, 2)
		assert(h.backoffWakeUps.isEmpty)
	}

	test("ClusterAdminClient reconciles indeterminate tracking-lost, ghost-leader, excluded, and failure responses until AlreadyChanged") {
		val h = new Harness("admin-sdm-reconcile")
		var n2Calls = 0
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted(ListSet("n2"))))
			case ("n2", _, _) =>
				n2Calls += 1
				if n2Calls == 1 then Some(Right(ElectorateChangeResponse.WaitGhostLeaderIsDemoted(ListSet("n3"))))
				else Some(Right(ElectorateChangeResponse.AlreadyChanged(4L)))
			case ("n3", _, _) => Some(Left(new IOException("n3 timed out")))
			case ("n4", _, _) => Some(Right(ElectorateChangeResponse.Excluded(ListSet("n2"))))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n4"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-reconcile", Set("n2", "n4")).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		// Round 1 tried n1, n2, n3, n4 and scheduled RetryRound backoff.
		assertEquals(h.sentAttempts.map(_._1).toSeq, Seq("n1", "n2", "n3", "n4"))
		assertEquals(h.backoffWakeUps.length, 1)
		assert(outcome.isEmpty)

		// Round 2 queries n2 again (promoted or healthy leader) and settles with AlreadyChanged.
		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		assertEquals(outcome, Some(Success(ElectorateChangeOutcome.AlreadyChanged(4L))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n2"))
	}

	test("ClusterAdminClient retries matching AnotherChangeInProgress via backoff and returns conflicting AnotherChangeInProgress promptly") {
		val h = new Harness("admin-sdm-in-progress")
		var n1Attempts = 0
		h.autoRespond = {
			case ("n1", "req-same", _) =>
				n1Attempts += 1
				if n1Attempts == 1 then Some(Right(ElectorateChangeResponse.AnotherChangeInProgress("req-same", Set("n1", "n2"), ListSet("n1"))))
				else Some(Right(ElectorateChangeResponse.SuccessfullyChanged(2L)))
			case ("n1", "req-other", _) =>
				Some(Right(ElectorateChangeResponse.AnotherChangeInProgress("req-conflict", Set("n1", "n3"), ListSet("n1"))))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		// Same requestId / target retries across backoff until SuccessfullyChanged.
		var sameOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-same", Set("n1", "n2")).andThen(
				ok => sameOutcome = Some(Success(ok)),
				err => sameOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.backoffWakeUps.length, 1)
		assert(sameOutcome.isEmpty)

		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()
		assertEquals(sameOutcome, Some(Success(ElectorateChangeOutcome.Changed(2L))))

		// Conflicting requestId & different desiredParticipants settles immediately with ConflictingChangeInProgress (omitting suggestedParticipants).
		var conflictOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-other", Set("n1", "n2")).andThen(
				ok => conflictOutcome = Some(Success(ok)),
				err => conflictOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(
			conflictOutcome,
			Some(Success(ElectorateChangeOutcome.ConflictingChangeInProgress("req-conflict", Set("n1", "n3"))))
		)
	}

	test("ClusterAdminClient schedules backoff with incrementing wakeUpsDone and fails with TimeoutException preserving last transport failure when budget expires") {
		val h = new Harness("admin-sdm-deadline")
		var parkOnThirdRound = false
		h.autoRespond = {
			case (_, _, _) if parkOnThirdRound => None
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case ("n2", _, _) => Some(Left(new IOException("n2 socket reset")))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-timeout", Set("n1", "n2")).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts.length, 2)
		assertEquals(h.backoffWakeUps.length, 1)
		assertEquals(h.backoffWakeUps(0).wakeUpsDone, 0)
		assert(outcome.isEmpty)

		h.sequencer.run {
			h.backoffWakeUps(0).fire()
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts.length, 4)
		assertEquals(h.backoffWakeUps.length, 2)
		assertEquals(h.backoffWakeUps(1).wakeUpsDone, 1)

		parkOnThirdRound = true
		h.sequencer.run {
			h.backoffWakeUps(1).fire()
		}
		h.sequencer.walk()
		assertEquals(h.activeAttempts.length, 1)
		val parkedAttempt = h.activeAttempts.head

		h.sequencer.run {
			h.expireDeadline(parkedAttempt.deadline)
			h.activeAttempts.subtractOne(parkedAttempt)
			parkedAttempt.captor.trapSync(new TimeoutException("attempt deadline reached"))
		}
		h.sequencer.walk()

		outcome match {
			case Some(Failure(te: TimeoutException)) =>
				assert(te.getMessage.nn.contains("n2 socket reset"), s"Expected last failure detail in TimeoutException message, got ${te.getMessage}")
			case other =>
				fail(s"Expected TimeoutException, got $other")
		}
	}

	test("ClusterAdminClient.close cancels active backoff tokens and fails active and subsequent submissions with ClosedChannelException") {
		val h = new Harness("admin-sdm-close")
		h.autoRespond = {
			case ("n1", "req-parked", _) => None
			case ("n1", "req-backoff", _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var parkedOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		var backoffOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-parked", Set("n1")).andThen(
				ok => parkedOutcome = Some(Success(ok)),
				err => parkedOutcome = Some(Failure(err))
			)
			client.requestElectorateChange("req-backoff", Set("n1")).andThen(
				ok => backoffOutcome = Some(Success(ok)),
				err => backoffOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.activeAttempts.count(_.requestId == "req-parked"), 1)
		assertEquals(h.backoffWakeUps.length, 1)

		client.close()
		h.sequencer.walk()

		assert(h.transportClosed)
		assertEquals(h.transportCloseCount, 1)
		assert(h.activeAttempts.isEmpty)
		assert(h.backoffWakeUps.head.cancelled)
		assert(parkedOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))
		assert(backoffOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))

		var postCloseOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-after", Set("n1")).andThen(
				ok => postCloseOutcome = Some(Success(ok)),
				err => postCloseOutcome = Some(Failure(err))
			)
		}
		client.close()
		h.sequencer.walk()

		assert(postCloseOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))
		assertEquals(h.transportCloseCount, 1)
	}

	test("ClusterAdminClient.close completes teardown and transport.close even when an earlier subscriber throws") {
		val h = new Harness("admin-sdm-close-isolation")
		h.autoRespond = {
			case ("n1", "req-1", _) => None
			case ("n1", "req-2", _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var secondOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-1", Set("n1")).andThen(
				_ => (),
				_ => throw new RuntimeException("subscriber failure on close")
			)
			client.requestElectorateChange("req-2", Set("n1")).andThen(
				ok => secondOutcome = Some(Success(ok)),
				err => secondOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.backoffWakeUps.length, 1)

		client.close()
		while h.sequencer.hasPendingTasks do {
			try h.sequencer.step()
			catch { case _: RuntimeException => () }
		}

		assert(h.transportClosed, "Expected transport.close() to run despite earlier subscriber exception")
		assertEquals(h.transportCloseCount, 1)
		assert(h.backoffWakeUps.head.cancelled, "Expected remaining backoff tokens to be cancelled")
		assert(secondOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])), s"Expected second request to fail with ClosedChannelException, got $secondOutcome")
	}

	test("ClusterAdminClient seeds retry candidates on backoff wake-up so leader hints learned while sleeping take priority") {
		val h = new Harness("admin-sdm-sleep-hint")
		h.autoRespond = {
			case ("n1", "req-sleep", _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case ("n2", "req-sleep", _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case ("n3", "req-sleep", _) => Some(Right(ElectorateChangeResponse.Secluded(ListSet.empty)))
			case ("n1", "req-learn", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n3"))))
			case ("n3", "req-learn", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(6L)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2", "n3"))

		var sleepOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		var learnOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-sleep", Set("n1", "n3")).andThen(
				ok => sleepOutcome = Some(Success(ok)),
				err => sleepOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.backoffWakeUps.length, 1)
		assert(sleepOutcome.isEmpty)

		h.sequencer.run {
			client.requestElectorateChange("req-learn", Set("n1", "n3")).andThen(
				ok => learnOutcome = Some(Success(ok)),
				err => learnOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(learnOutcome, Some(Success(ElectorateChangeOutcome.Changed(6L))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n3"))

		val attemptsBeforeWakeUp = h.sentAttempts.length
		h.autoRespond = {
			case ("n3", "req-sleep", _) => Some(Right(ElectorateChangeResponse.AlreadyChanged(6L)))
			case _ => None
		}
		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts(attemptsBeforeWakeUp)._1, "n3")
		assertEquals(sleepOutcome, Some(Success(ElectorateChangeOutcome.AlreadyChanged(6L))))
	}

	test("ClusterAdminClient TimeoutException attaches lastFailure cause and omits literal null when message is absent") {
		val h = new Harness("admin-sdm-null-msg")
		val closedCause = new ClosedChannelException()
		h.autoRespond = {
			case ("n1", _, _) => Some(Left(closedCause))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-fail", Set("n1")).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.backoffWakeUps.length, 1)

		h.sequencer.run {
			h.expireDeadline(h.backoffWakeUps.head.deadline)
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		outcome match {
			case Some(Failure(te: TimeoutException)) =>
				assert(te.getCause eq closedCause, s"Expected TimeoutException cause to be $closedCause, got ${te.getCause}")
				assert(!te.getMessage.nn.contains("null"), s"Unexpected literal 'null' in TimeoutException message: ${te.getMessage}")
			case other =>
				fail(s"Expected TimeoutException, got $other")
		}
	}

	test("ClusterAdminClient retains known participants across Stopped(empty) and Excluded(empty) replies for subsequent shutdown rounds") {
		val h = new Harness("admin-sdm-empty-hint-retention")
		h.autoRespond = {
			case ("n1", "req-expand", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(3L)))
			case ("n1", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.WaitGhostLeaderIsDemoted(ListSet.empty)))
			case ("n4", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n5", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Excluded(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		// Expand electorate so knownParticipants learns n4 and n5 while seedParticipants remains strictly {n1}.
		var expandOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-expand", Set("n1", "n4", "n5")).andThen(
				ok => expandOutcome = Some(Success(ok)),
				err => expandOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(expandOutcome, Some(Success(ElectorateChangeOutcome.Changed(3L))))

		// Submit empty-electorate shutdown: Round 1 observes WaitGhostLeaderIsDemoted(empty), Stopped(empty), and Excluded(empty).
		val attemptsBeforeRound1 = h.sentAttempts.length
		var shutdownOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-shutdown", Set.empty).andThen(
				ok => shutdownOutcome = Some(Success(ok)),
				err => shutdownOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		val round1Peers = h.sentAttempts.drop(attemptsBeforeRound1).map(_._1).toSet
		assertEquals(round1Peers, Set("n1", "n4", "n5"))
		assertEquals(h.backoffWakeUps.length, 1)
		assert(shutdownOutcome.isEmpty)

		// Round 2 must still probe n1, n4, and n5 and settle with AllKnownParticipantsStopped covering all three.
		val attemptsBeforeRound2 = h.sentAttempts.length
		h.autoRespond = {
			case (_, "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		val round2Peers = h.sentAttempts.drop(attemptsBeforeRound2).map(_._1).toSet
		assertEquals(round2Peers, Set("n1", "n4", "n5"), s"Expected Round 2 to retain all known participants after Stopped(empty)/Excluded(empty), got $round2Peers")
		assertEquals(shutdownOutcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n1", "n4", "n5")))))
	}

	test("ClusterAdminClient settles immediately with AllKnownParticipantsStopped when a complete candidate round unanimously returns Stopped") {
		val h = new Harness("admin-sdm-unanimous-stopped")
		h.autoRespond = {
			case (_, _, _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-stopped", Set("n3")).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts.map(_._1).toSeq, Seq("n1", "n2", "n3"))
		assert(h.backoffWakeUps.isEmpty)
		assertEquals(readLeaderHint(h)(client), Maybe.empty)
		assertEquals(outcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n1", "n2", "n3")))))
	}

	test("ClusterAdminClient settles with AllKnownParticipantsStopped even when RequestDeadline arrives on the final Stopped reply") {
		val h = new Harness("admin-sdm-stopped-at-deadline")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n2", _, _) => None
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-boundary", Set.empty).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.activeAttempts.length, 1)
		val lastAttempt = h.activeAttempts.remove(0)

		h.sequencer.run {
			h.expireDeadline(lastAttempt.deadline)
			lastAttempt.captor.captureSync(ElectorateChangeResponse.Stopped(ListSet.empty))
		}
		h.sequencer.walk()

		assertEquals(outcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n1", "n2")))))
	}

	test("ClusterAdminClient keeps retrying and expires with TimeoutException when Stopped is mixed with transport failures") {
		val h = new Harness("admin-sdm-mixed-stopped-error")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n2", _, _) => Some(Left(new IOException("n2 unreachable")))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-mixed-err", Set.empty).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.backoffWakeUps.length, 1)
		assert(outcome.isEmpty)

		h.sequencer.run {
			h.expireDeadline(h.backoffWakeUps.head.deadline)
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		outcome match {
			case Some(Failure(te: TimeoutException)) =>
				assert(te.getMessage.nn.contains("n2 unreachable"))
			case other =>
				fail(s"Expected TimeoutException, got $other")
		}
	}

	test("ClusterAdminClient never treats Stopped mixed with any non-Stopped response as AllKnownParticipantsStopped") {
		val nonStoppedResponses: Seq[(String, ElectorateChangeResponse[String])] = Seq(
			"AskTheLeader" -> ElectorateChangeResponse.AskTheLeader(ListSet("n1")),
			"Excluded" -> ElectorateChangeResponse.Excluded(ListSet("n1")),
			"CatchingUp" -> ElectorateChangeResponse.CatchingUp(ListSet.empty),
			"Secluded" -> ElectorateChangeResponse.Secluded(ListSet.empty),
			"WaitGhostLeaderIsDemoted" -> ElectorateChangeResponse.WaitGhostLeaderIsDemoted(ListSet.empty),
			"RequestTrackingLostAfterFirstPhaseStarted" -> ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted(ListSet.empty),
			"RequestTrackingLostAfterFirstPhaseCommitted" -> ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseCommitted(ListSet.empty),
			"RequestTrackingLostAfterSecondPhaseStarted" -> ElectorateChangeResponse.RequestTrackingLostAfterSecondPhaseStarted(ListSet.empty),
			"MatchingAnotherChangeInProgress" -> ElectorateChangeResponse.AnotherChangeInProgress("req-mixed", Set.empty, ListSet.empty)
		)

		for (label, response) <- nonStoppedResponses do {
			val h = new Harness(s"admin-sdm-mixed-$label")
			h.autoRespond = {
				case ("n1", _, _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
				case ("n2", _, _) => Some(Right(response))
				case _ => None
			}
			val client = new h.ClusterAdminClient(ListSet("n1", "n2"))
			var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
			h.sequencer.run {
				client.requestElectorateChange("req-mixed", Set.empty).andThen(
					ok => outcome = Some(Success(ok)),
					err => outcome = Some(Failure(err))
				)
			}
			h.sequencer.walk()
			assertEquals(h.backoffWakeUps.length, 1, s"Expected backoff for $label")
			assert(outcome.isEmpty, s"Expected $label not to settle prematurely, got $outcome")
		}
	}

	test("ClusterAdminClient prunes obsolete seedParticipants and prior members on higher electorateIndex watermark") {
		val h = new Harness("admin-sdm-watermark-prune")
		h.autoRespond = {
			case ("n1", "req-migrate", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(5L)))
			case ("n1", "req-shutdown", _) => Some(Left(new ConnectException("n1 dismantled")))
			case ("n2", "req-shutdown", _) => Some(Left(new ConnectException("n2 dismantled")))
			case ("n4", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n5", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var migrateOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-migrate", Set("n4", "n5")).andThen(
				ok => migrateOutcome = Some(Success(ok)),
				err => migrateOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(migrateOutcome, Some(Success(ElectorateChangeOutcome.Changed(5L))))

		val attemptsBeforeShutdown = h.sentAttempts.length
		var shutdownOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-shutdown", Set.empty).andThen(
				ok => shutdownOutcome = Some(Success(ok)),
				err => shutdownOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		val shutdownTargets = h.sentAttempts.drop(attemptsBeforeShutdown).map(_._1).toSet
		assertEquals(shutdownTargets, Set("n4", "n5"))
		assertEquals(shutdownOutcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n4", "n5")))))
	}

	test("ClusterAdminClient ignores stale lower-watermark terminal replies for routing state while settling the delayed request") {
		val h = new Harness("admin-sdm-stale-watermark")
		h.autoRespond = {
			case ("n1", "req-old", _) => None
			case ("n1", "req-new", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n4"))))
			case ("n4", "req-new", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(9L)))
			case ("n4", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n5", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n4"))

		var oldOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		var newOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-old", Set("n1", "n2")).andThen(
				ok => oldOutcome = Some(Success(ok)),
				err => oldOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.activeAttempts.length, 1)
		val inFlightOld = h.activeAttempts.remove(0)

		// Newer migration settles first at index 9L -> leaderHint = n4, known/fallback = {n4, n5}.
		h.sequencer.run {
			client.requestElectorateChange("req-new", Set("n4", "n5")).andThen(
				ok => newOutcome = Some(Success(ok)),
				err => newOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(newOutcome, Some(Success(ElectorateChangeOutcome.Changed(9L))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n4"))

		// Delayed older reply arrives at index 5L -> settles req-old, must NOT overwrite leaderHint or known/fallback back to {n1, n2}.
		h.sequencer.run {
			inFlightOld.captor.captureSync(ElectorateChangeResponse.SuccessfullyChanged(5L))
		}
		h.sequencer.walk()
		assertEquals(oldOutcome, Some(Success(ElectorateChangeOutcome.Changed(5L))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n4"))

		val attemptsBeforeShutdown = h.sentAttempts.length
		var shutdownOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-shutdown", Set.empty).andThen(
				ok => shutdownOutcome = Some(Success(ok)),
				err => shutdownOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.sentAttempts.drop(attemptsBeforeShutdown).map(_._1).toSet, Set("n4", "n5"))
		assertEquals(shutdownOutcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n4", "n5")))))
	}

	test("ClusterAdminClient equal-watermark AlreadyChanged preserves newer advisory hints and empty-electorate watermark preserves candidate pool") {
		val h = new Harness("admin-sdm-equal-and-empty-watermark")
		var n4Step = 0
		h.autoRespond = {
			case ("n4", "req-base", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(9L)))
			case ("n4", "req-equal", _) =>
				n4Step += 1
				if n4Step == 1 then Some(Right(ElectorateChangeResponse.Excluded(ListSet("n6"))))
				else Some(Right(ElectorateChangeResponse.AlreadyChanged(9L)))
			case ("n6", "req-equal", _) => Some(Right(ElectorateChangeResponse.AlreadyChanged(9L)))
			case ("n5" | "n6", "req-empty", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n4"))))
			case ("n4", "req-empty", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(12L)))
			case ("n5" | "n6", "req-stale", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n4"))))
			case ("n4", "req-stale", _) => Some(Right(ElectorateChangeResponse.AlreadyChanged(9L)))
			case ("n4", "req-probe", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n5", "req-probe", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n6", "req-probe", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n4"))

		var baseOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-base", Set("n4", "n5")).andThen(ok => baseOutcome = Some(Success(ok)), err => baseOutcome = Some(Failure(err)))
		}
		h.sequencer.walk()
		assertEquals(baseOutcome, Some(Success(ElectorateChangeOutcome.Changed(9L))))

		// Absorb n6 from Excluded, then observe equal-watermark AlreadyChanged(9L) -> n6 must remain in knownParticipants.
		var equalOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-equal", Set("n4", "n5")).andThen(ok => equalOutcome = Some(Success(ok)), err => equalOutcome = Some(Failure(err)))
		}
		h.sequencer.walk()
		assertEquals(equalOutcome, Some(Success(ElectorateChangeOutcome.AlreadyChanged(9L))))

		// Empty-electorate SuccessfullyChanged(12L) advances watermark without emptying known/fallback, and stale AlreadyChanged(9L) does not regress them.
		var emptyOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-empty", Set.empty).andThen(ok => emptyOutcome = Some(Success(ok)), err => emptyOutcome = Some(Failure(err)))
		}
		h.sequencer.walk()
		assertEquals(emptyOutcome, Some(Success(ElectorateChangeOutcome.Changed(12L))))

		var staleOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-stale", Set("n1")).andThen(ok => staleOutcome = Some(Success(ok)), err => staleOutcome = Some(Failure(err)))
		}
		h.sequencer.walk()
		assertEquals(staleOutcome, Some(Success(ElectorateChangeOutcome.AlreadyChanged(9L))))

		val attemptsBeforeProbe = h.sentAttempts.length
		var probeOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-probe", Set.empty).andThen(ok => probeOutcome = Some(Success(ok)), err => probeOutcome = Some(Failure(err)))
		}
		h.sequencer.walk()
		assertEquals(h.sentAttempts.drop(attemptsBeforeProbe).map(_._1).toSet, Set("n4", "n5", "n6"))
		assertEquals(probeOutcome, Some(Success(ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("n4", "n5", "n6")))))
	}

	test("ClusterAdminClient probes concurrently discovered knownParticipants before concluding AllKnownParticipantsStopped") {
		val h = new Harness("admin-sdm-concurrent-discovery")
		h.autoRespond = {
			case ("n1", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case ("n2", "req-shutdown", _) => None
			case ("n2", "req-learn", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n1"))))
			case ("n1", "req-learn", _) => Some(Right(ElectorateChangeResponse.AskTheLeader(ListSet("n3"))))
			case ("n3", "req-learn", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(10L)))
			case ("n3", "req-shutdown", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(11L)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2"))

		var shutdownOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-shutdown", Set.empty).andThen(
				ok => shutdownOutcome = Some(Success(ok)),
				err => shutdownOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.activeAttempts.length, 1)
		val parkedN2 = h.activeAttempts.remove(0)

		// Concurrent request learns n3 and advances watermark to {n3}.
		var learnOutcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-learn", Set("n3")).andThen(
				ok => learnOutcome = Some(Success(ok)),
				err => learnOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(learnOutcome, Some(Success(ElectorateChangeOutcome.Changed(10L))))

		// n2 now replies Stopped: req-shutdown must probe newly discovered n3 rather than settling AllKnownParticipantsStopped({n1, n2}).
		h.sequencer.run {
			parkedN2.captor.captureSync(ElectorateChangeResponse.Stopped(ListSet.empty))
		}
		h.sequencer.walk()

		assertEquals(shutdownOutcome, Some(Success(ElectorateChangeOutcome.Changed(11L))))
	}

	test("ClusterAdminClient probes advisory hints attached to Stopped(suggested) before settling") {
		val h = new Harness("admin-sdm-stopped-suggested")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet("n2"))))
			case ("n2", _, _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged(4L)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var outcome: Option[Try[ElectorateChangeOutcome[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-adv", Set("n2")).andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts.map(_._1).toSeq, Seq("n1", "n2"))
		assertEquals(outcome, Some(Success(ElectorateChangeOutcome.Changed(4L))))
	}
}
