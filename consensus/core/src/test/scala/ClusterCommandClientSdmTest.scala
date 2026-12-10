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

/** Deterministic unit tests verifying [[ClusterCommandClientSdm]] routing, sticky leader caching, `CommandAttemptFlag` promotion, `RequestDeadline` expiration, `scheduleBackoff` delegation, and close semantics using [[StepDoer]]. */
class ClusterCommandClientSdmTest extends FunSuite {

	private def readLeaderHint(h: Harness)(client: h.ClusterCommandClient): Maybe[String] = {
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

	private class Harness(tag: String) extends ClusterCommandClientSdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override type StateMachineResponse = String
		override def discardClientCommand(command: String): Unit = ()

		override val sequencer: StepDoer = new StepDoer(tag)

		final class ScriptedAttempt(
			val participantId: String,
			val command: String,
			val attemptFlag: CommandAttemptFlag,
			val deadline: RequestDeadline,
			val captor: sequencer.Captor[ResponseToClient]
		)

		val sentAttempts: mutable.ArrayBuffer[(String, String, CommandAttemptFlag)] = mutable.ArrayBuffer.empty
		val activeAttempts: mutable.ArrayBuffer[ScriptedAttempt] = mutable.ArrayBuffer.empty
		val allocatedDeadlines: mutable.ArrayBuffer[RequestDeadline] = mutable.ArrayBuffer.empty
		val wakeUps: mutable.ArrayBuffer[ScriptedWakeUp] = mutable.ArrayBuffer.empty
		var currentTick: Long = 0L
		var transportClosed: Boolean = false
		var transportCloseCount: Int = 0
		var autoRespond: (String, String, CommandAttemptFlag) => Option[Either[Throwable, ResponseToClient]] =
			(_, _, _) => None

		def expireDeadline(deadline: RequestDeadline): Unit = {
			if (currentTick - deadline.toRaw) < 0L then currentTick = deadline.toRaw
		}

		override protected def newCommandClientTransport(isClosed: () => Boolean): CommandClientTransport =
			new CommandClientTransport {
				override def determineRequestDeadline(command: String): RequestDeadline = {
					val d = RequestDeadline.fromRaw(currentTick + 100L)
					allocatedDeadlines.addOne(d)
					d
				}

				override def isDeadlineReached(deadline: RequestDeadline): Boolean = (currentTick - deadline.toRaw) >= 0L

				override def sendCommand(
					participantId: String,
					command: String,
					attemptFlag: CommandAttemptFlag,
					deadline: RequestDeadline
				): sequencer.Capture[ResponseToClient] = {
					sentAttempts.addOne((participantId, command, attemptFlag))
					val captor = sequencer.Captor[ResponseToClient]()
					val attempt = new ScriptedAttempt(participantId, command, attemptFlag, deadline, captor)
					activeAttempts.addOne(attempt)
					autoRespond(participantId, command, attemptFlag).foreach {
						case Right(resp) =>
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								if !isClosed() then captor.captureSync(resp)
							}
						case Left(err) =>
							activeAttempts.subtractOne(attempt)
							sequencer.run {
								if !isClosed() then captor.trapSync(err)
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

	test("ClusterCommandClient follows RedirectTo, caches sticky leader, and settles without scheduling backoff upon commit") {
		val h = new Harness("sdm-redirect")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(h.RedirectTo(ListSet("n2", "n1"))))
			case ("n2", cmd, _) => Some(Right(h.Processed(10L, s"applied-$cmd")))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1"))

		var firstOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-1").andThen(
				ok => firstOutcome = Some(Success(ok)),
				err => firstOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(firstOutcome, Some(Success(h.Processed(10L, "applied-cmd-1"))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n2"))
		assertEquals(h.sentAttempts.toSeq, Seq(("n1", "cmd-1", FIRST_ATTEMPT), ("n2", "cmd-1", REDIRECTED)))
		assertEquals(h.allocatedDeadlines.length, 1)
		assert(h.backoffWakeUps.isEmpty)

		var secondOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-2").andThen(
				ok => secondOutcome = Some(Success(ok)),
				err => secondOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(secondOutcome, Some(Success(h.Processed(10L, "applied-cmd-2"))))
		assertEquals(h.sentAttempts.drop(2).toSeq, Seq(("n2", "cmd-2", FIRST_ATTEMPT)))
		assertEquals(h.allocatedDeadlines.length, 2)
		assert(h.backoffWakeUps.isEmpty)
	}

	test("ClusterCommandClient promotes CommandAttemptFlag across RedirectTo, failure, Unable hints, cycle suppression, and commit") {
		val h = new Harness("sdm-failover")
		h.autoRespond = {
			case ("n1", _, _) => Some(Right(h.RedirectTo(ListSet("n2", "n1"))))
			case ("n2", _, _) => Some(Left(new IOException("n2 unreachable")))
			case ("n3", _, _) => Some(Right(h.Unable(LEADERSHIP_VACATED | FALLBACK, ListSet("n4"))))
			case ("n4", cmd, _) => Some(Right(h.Processed(42L, s"ok-$cmd")))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1", "n3"))

		var outcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-failover").andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(outcome, Some(Success(h.Processed(42L, "ok-cmd-failover"))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n4"))
		assertEquals(
			h.sentAttempts.toSeq,
			Seq(
				("n1", "cmd-failover", FIRST_ATTEMPT),
				("n2", "cmd-failover", REDIRECTED),
				("n3", "cmd-failover", LEADERSHIP_VACATED),
				("n4", "cmd-failover", LEADERSHIP_VACATED | FALLBACK)
			)
		)
	}

	test("ClusterCommandClient schedules backoff with incrementing wakeUpsDone and fails with TimeoutException preserving last transport failure when budget expires") {
		val h = new Harness("sdm-deadline")
		var parkAttemptOnThirdRound = false
		h.autoRespond = {
			case (_, _, _) if parkAttemptOnThirdRound => None
			case ("n1", _, _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case ("n2", _, _) => Some(Left(new IOException("n2 socket reset")))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1", "n2"))

		var outcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-retry").andThen(
				ok => outcome = Some(Success(ok)),
				err => outcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		// Round 1 exhausted: scheduleBackoff requested with wakeUpsDone = 0.
		assertEquals(h.sentAttempts.length, 2)
		assertEquals(h.backoffWakeUps.length, 1)
		assertEquals(h.backoffWakeUps(0).wakeUpsDone, 0)
		assert(outcome.isEmpty)

		// Fire first backoff to run round 2, which also exhausts and schedules wakeUpsDone = 1.
		h.sequencer.run {
			h.backoffWakeUps(0).fire()
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts.length, 4)
		assertEquals(h.backoffWakeUps.length, 2)
		assertEquals(h.backoffWakeUps(1).wakeUpsDone, 1)

		// Fire second backoff with attempt parked in flight, then exhaust budget and fail the attempt capture.
		parkAttemptOnThirdRound = true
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

	test("ClusterCommandClient.close cancels active backoff tokens and fails active and subsequent submissions with ClosedChannelException") {
		val h = new Harness("sdm-close")
		h.autoRespond = {
			case ("n1", "cmd-parked", _) => None
			case ("n1", "cmd-backoff", _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1"))

		var parkedOutcome: Option[Try[h.Processed]] = None
		var backoffOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-parked").andThen(
				ok => parkedOutcome = Some(Success(ok)),
				err => parkedOutcome = Some(Failure(err))
			)
			client.submit("cmd-backoff").andThen(
				ok => backoffOutcome = Some(Success(ok)),
				err => backoffOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()

		assertEquals(h.activeAttempts.count(_.command == "cmd-parked"), 1)
		assertEquals(h.backoffWakeUps.length, 1)

		client.close()
		h.sequencer.walk()

		assert(h.transportClosed)
		assertEquals(h.transportCloseCount, 1)
		assert(h.activeAttempts.isEmpty)
		assert(h.backoffWakeUps.head.cancelled)
		assert(parkedOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))
		assert(backoffOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))

		// Subsequent submission and duplicate close remain idempotent and fail cleanly.
		var postCloseOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-after").andThen(
				ok => postCloseOutcome = Some(Success(ok)),
				err => postCloseOutcome = Some(Failure(err))
			)
		}
		client.close()
		h.sequencer.walk()

		assert(postCloseOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])))
		assertEquals(h.transportCloseCount, 1)
	}

	test("ClusterCommandClient.close completes teardown and transport.close even when an earlier subscriber throws") {
		val h = new Harness("sdm-close-isolation")
		h.autoRespond = {
			case ("n1", "cmd-1", _) => None
			case ("n1", "cmd-2", _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1"))

		var secondOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-1").andThen(
				_ => (),
				_ => throw new RuntimeException("subscriber failure on close")
			)
			client.submit("cmd-2").andThen(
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
		assert(secondOutcome.exists(_.failed.toOption.exists(_.isInstanceOf[ClosedChannelException])), s"Expected second command to fail with ClosedChannelException, got $secondOutcome")
	}

	test("ClusterCommandClient seeds retry candidates on backoff wake-up so leader hints learned while sleeping take priority") {
		val h = new Harness("sdm-sleep-hint")
		h.autoRespond = {
			case ("n1", "cmd-sleep", _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case ("n2", "cmd-sleep", _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case ("n3", "cmd-sleep", _) => Some(Right(h.Unable(FALLBACK, ListSet.empty)))
			case ("n1", "cmd-learn", _) => Some(Right(h.RedirectTo(ListSet("n3"))))
			case ("n3", "cmd-learn", _) => Some(Right(h.Processed(1L, "learned")))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1", "n2", "n3"))

		var sleepOutcome: Option[Try[h.Processed]] = None
		var learnOutcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-sleep").andThen(
				ok => sleepOutcome = Some(Success(ok)),
				err => sleepOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(h.backoffWakeUps.length, 1)
		assert(sleepOutcome.isEmpty)

		h.sequencer.run {
			client.submit("cmd-learn").andThen(
				ok => learnOutcome = Some(Success(ok)),
				err => learnOutcome = Some(Failure(err))
			)
		}
		h.sequencer.walk()
		assertEquals(learnOutcome, Some(Success(h.Processed(1L, "learned"))))
		assertEquals(readLeaderHint(h)(client), Maybe.some("n3"))

		val attemptsBeforeWakeUp = h.sentAttempts.length
		h.autoRespond = {
			case ("n3", "cmd-sleep", _) => Some(Right(h.Processed(2L, "woke")))
			case _ => None
		}
		h.sequencer.run {
			h.backoffWakeUps.head.fire()
		}
		h.sequencer.walk()

		assertEquals(h.sentAttempts(attemptsBeforeWakeUp)._1, "n3")
		assertEquals(sleepOutcome, Some(Success(h.Processed(2L, "woke"))))
	}

	test("ClusterCommandClient TimeoutException attaches lastFailure cause and omits literal null when message is absent") {
		val h = new Harness("sdm-null-msg")
		val closedCause = new ClosedChannelException()
		h.autoRespond = {
			case ("n1", _, _) => Some(Left(closedCause))
			case _ => None
		}
		val client = new h.ClusterCommandClient(ListSet("n1"))

		var outcome: Option[Try[h.Processed]] = None
		h.sequencer.run {
			client.submit("cmd-fail").andThen(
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
