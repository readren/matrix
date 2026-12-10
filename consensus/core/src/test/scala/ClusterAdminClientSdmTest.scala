package readren.consensus

import env.StepDoer
import protocol.*

import munit.FunSuite
import readren.common.Maybe

import java.io.IOException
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
			case ("n2", _, _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		// First change keeps n2 in desiredParticipants -> n2 stays cached as leaderHint.
		var firstOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-1", Set("n2", "n3")).andThen(
				ok => firstOutcome = Some(Success(ok)),
				err => firstOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(firstOutcome, Some(Success(ElectorateChangeResponse.SuccessfullyChanged)))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n2"))
		assertEquals(h.sentAttempts.map(_._1).toSeq, Seq("n1", "n2"))
		assertEquals(h.allocatedDeadlines.length, 1)
		assert(h.backoffWakeUps.isEmpty)

		// Second change excludes n2 from desiredParticipants -> leaderHint clears once n2 reports SuccessfullyChanged.
		var secondOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-2", Set("n3", "n4")).andThen(
				ok => secondOutcome = Some(Success(ok)),
				err => secondOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(secondOutcome, Some(Success(ElectorateChangeResponse.SuccessfullyChanged)))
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
				else Some(Right(ElectorateChangeResponse.AlreadyChanged))
			case ("n3", _, _) => Some(Left(new IOException("n3 timed out")))
			case ("n4", _, _) => Some(Right(ElectorateChangeResponse.Excluded(ListSet("n2"))))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n4"))

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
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

		assertEquals(outcome, Some(Success(ElectorateChangeResponse.AlreadyChanged)))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n2"))
	}

	test("ClusterAdminClient retries matching AnotherChangeInProgress via backoff and returns conflicting AnotherChangeInProgress promptly") {
		val h = new Harness("admin-sdm-in-progress")
		var n1Attempts = 0
		h.autoRespond = {
			case ("n1", "req-same", _) =>
				n1Attempts += 1
				if n1Attempts == 1 then Some(Right(ElectorateChangeResponse.AnotherChangeInProgress("req-same", Set("n1", "n2"), ListSet("n1"))))
				else Some(Right(ElectorateChangeResponse.SuccessfullyChanged))
			case ("n1", "req-other", _) =>
				Some(Right(ElectorateChangeResponse.AnotherChangeInProgress("req-conflict", Set("n1", "n3"), ListSet("n1"))))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		// Same requestId / target retries across backoff until SuccessfullyChanged.
		var sameOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
		assertEquals(sameOutcome, Some(Success(ElectorateChangeResponse.SuccessfullyChanged)))

		// Conflicting requestId & different desiredParticipants settles immediately with AnotherChangeInProgress.
		var conflictOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.sequencer.run {
			client.requestElectorateChange("req-other", Set("n1", "n2")).andThen(
				ok => conflictOutcome = Some(Success(ok)),
				err => conflictOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(
			conflictOutcome,
			Some(Success(ElectorateChangeResponse.AnotherChangeInProgress("req-conflict", Set("n1", "n3"), ListSet("n1"))))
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

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
			case ("n1", "req-backoff", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var parkedOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
		var backoffOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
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

		var postCloseOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
			case ("n1", "req-2", _) => Some(Right(ElectorateChangeResponse.Stopped(ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var secondOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
			case ("n3", "req-learn", _) => Some(Right(ElectorateChangeResponse.SuccessfullyChanged))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1", "n2", "n3"))

		var sleepOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
		var learnOutcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
		assertEquals(learnOutcome, Some(Success(ElectorateChangeResponse.SuccessfullyChanged)))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n3"))

		val attemptsBeforeWakeUp = h.sentAttempts.length
		h.autoRespond = {
			case ("n3", "req-sleep", _) => Some(Right(ElectorateChangeResponse.AlreadyChanged))
			case _ => None
		}
		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts(attemptsBeforeWakeUp)._1, "n3")
		assertEquals(sleepOutcome, Some(Success(ElectorateChangeResponse.AlreadyChanged)))
	}

	test("ClusterAdminClient TimeoutException attaches lastFailure cause and omits literal null when message is absent") {
		val h = new Harness("admin-sdm-null-msg")
		val closedCause = new ClosedChannelException()
		h.autoRespond = {
			case ("n1", _, _) => Some(Left(closedCause))
			case _ => None
		}
		val client = new h.ClusterAdminClient(ListSet("n1"))

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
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
}
