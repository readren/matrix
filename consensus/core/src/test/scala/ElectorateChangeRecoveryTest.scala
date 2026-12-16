package readren.consensus

import ConsensusParticipantSdm.*
import env.StepDoer
import protocol.*

import munit.FunSuite
import readren.common.*

import java.util.Comparator
import scala.collection.immutable.ListSet
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.uninitialized
import scala.util.{Success, Try}

/** Deterministic unit tests verifying [[ConsensusParticipantSdm.ConsensusParticipant]] electorate-change recovery across [[GracefullyReleased]] workspace transitions. */
class ElectorateChangeRecoveryTest extends FunSuite {

	/** Casts an integer literal to a consensus [[Term]] for test readability. */
	private inline def term(value: Int): Term = value.asInstanceOf[Term]

	private final class MockWakeUpToken extends WakeUpToken {
		override def cancel(): Unit = ()
	}

	private final class ParticipantHarness(
		val participantId: String,
		val maybeInitialParticipants: Maybe[Set[String]]
	) extends ConsensusParticipantSdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override type StateMachineResponse = String
		override type WS = TestWorkspace

		override val sequencer: StepDoer = new StepDoer(participantId)
		override def discardClientCommand(command: ClientCommand): Unit = ()

		var releasedWorkspaceCount: Int = 0
		var probablePeers: ListSet[String] = maybeInitialParticipants.fold(ListSet.empty[String]) { members =>
			ListSet.from(members.filterNot(_ == participantId).toSeq.sorted)
		}

		var onHowAreYouRpc: (String, StateInfo) => sequencer.Capture[StateInfo] =
			(_, _) => sequencer.Captor[StateInfo]()
		var onRequestBallotRpc: (String, ParticipantId, StateInfo) => sequencer.Capture[Ballot] =
			(_, _, _) => sequencer.Captor[Ballot]()
		var onAppendRecordsRpc: (String, Term, RecordIndex, Term, IArray[Record], RecordIndex, Term) => sequencer.Capture[AppendResult] =
			(_, _, _, _, _, _, _) => sequencer.Captor[AppendResult]()
		var onInstallSnapshotRpc: (String, Term, SnapshotData[String], IArray[Record], RecordIndex, Term) => sequencer.Capture[AppendResult] =
			(_, _, _, _, _, _) => sequencer.Captor[AppendResult]()
		var onPermitQuiescenceRpc: (String, RecordIndex) => sequencer.Capture[Unit] =
			(_, _) => sequencer.Keeper(())

		final class TestWorkspace extends Workspace {
			var currentTerm: Term = PRE_INIT
			var votedFor: Maybe[ParticipantId] = Maybe.empty
			val logBuffer: ArrayBuffer[Record] = ArrayBuffer.empty
			var _logBufferOffset: RecordIndex = 1L
			var maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

			override def getCurrentTerm: Term = currentTerm
			override def setCurrentTerm(t: Term): Unit = currentTerm = t
			override def getVotedFor: Maybe[ParticipantId] = votedFor
			override def setVotedFor(v: Maybe[ParticipantId]): Unit = votedFor = v
			override def logBufferOffset: RecordIndex = _logBufferOffset
			override def firstEmptyRecordIndex: RecordIndex = _logBufferOffset + logBuffer.size
			override def getRecordAt(index: RecordIndex): Record = logBuffer((index - _logBufferOffset).toInt)
			override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
				val fromIdx = (from - _logBufferOffset).toInt
				val untilIdx = (until - _logBufferOffset).toInt
				IArray.from(logBuffer.slice(fromIdx, untilIdx))
			}
			override def appendRecord(record: Record): Unit = logBuffer.addOne(record)
			override def truncateSuffix(fromIndex: RecordIndex): Unit = {
				val cut = (fromIndex - _logBufferOffset).toInt
				if cut < logBuffer.size then logBuffer.takeInPlace(cut)
			}
			override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
				logBuffer.clear()
				logBuffer.addAll(tailRecords)
				maybeLatestSnapshot = Maybe(snapshot)
				_logBufferOffset = snapshot.lastIncludedRecordIndex + 1L
			}
			override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
				val newOffset = snapshot.lastIncludedRecordIndex + 1L
				val dropCount = (newOffset - _logBufferOffset).toInt
				if dropCount > 0 then {
					if dropCount >= logBuffer.size then logBuffer.clear()
					else logBuffer.dropInPlace(dropCount)
					_logBufferOffset = newOffset
				}
				maybeLatestSnapshot = Maybe(snapshot)
			}
			override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = maybeLatestSnapshot
			override def release(): sequencer.Capture[Unit] = {
				releasedWorkspaceCount += 1
				sequencer.Capture_unit
			}
		}

		val workspace: TestWorkspace = new TestWorkspace

		var nextSaveCapture: Maybe[sequencer.Capture[Unit]] = Maybe.empty
		var nextLoadCapture: Maybe[sequencer.Capture[TestWorkspace]] = Maybe.empty

		object testStorage extends Storage {
			override def load: sequencer.Capture[TestWorkspace] = {
				sequencer.checkWithin()
				nextLoadCapture.fold(sequencer.Keeper(workspace)) { deferred =>
					nextLoadCapture = Maybe.empty
					deferred
				}
			}
			override def save(ws: TestWorkspace): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				nextSaveCapture.fold(sequencer.Capture_unit) { deferred =>
					nextSaveCapture = Maybe.empty
					deferred
				}
			}
		}

		object testMachine extends StateMachine {
			override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] = {
				sequencer.checkWithin()
				sequencer.Keeper(s"ok-$command")
			}
			override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
				sequencer.checkWithin()
				sequencer.Keeper(0L)
			}
			override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
				sequencer.checkWithin()
				sequencer.Failed(new UnsupportedOperationException("not used in this test"))
			}
			override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				sequencer.Capture_unit
			}
		}

		var inboundPort: ParticipantInboundPort = uninitialized

		object testBridge extends ClusterBridge {
			override val boundParticipantId: ParticipantId = participantId
			override def getOtherProbableParticipants: ListSet[ParticipantId] = probablePeers
			override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = ()
			override def onQuiesced(motive: Try[String]): Unit = ()
			override def requestWakeUp(reason: WakeUpReason, wakeUpsDone: Int, callback: () => Unit): WakeUpToken = new MockWakeUpToken
			override def setBound(participantInboundPort: ParticipantInboundPort): Unit = inboundPort = participantInboundPort
			override def removeBound(): Unit = ()

			extension (destinationId: ParticipantId) {
				override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = onHowAreYouRpc(destinationId, inquirerInfo)
				override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = onRequestBallotRpc(destinationId, inquirerId, inquirerInfo)
				override def appendRecords(inquirerTerm: Term, prevLogIndex: RecordIndex, prevLogTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = onAppendRecordsRpc(destinationId, inquirerTerm, prevLogIndex, prevLogTerm, batch, leaderCommit, termAtLeaderCommit)
				override def installSnapshot(inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = onInstallSnapshotRpc(destinationId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit)
				override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = onPermitQuiescenceRpc(destinationId, indexOfGrantedSec)
			}
		}

		var participant: ConsensusParticipant = uninitialized

		/** Schedules `fn` on [[sequencer]], walks the deterministic queue to quiescence, and returns its result. */
		def runOnSequencer[A](fn: => A): A = {
			var result: Try[A] = null
			sequencer.executeSequentially(() => result = Try(fn))
			sequencer.walk()
			result.get
		}

		/** Evaluates `fn` on [[sequencer]], walks the deterministic queue to completion, and returns the settled `Try` outcome. */
		def captureResult[A](fn: => sequencer.Capture[A]): Try[A] = {
			var out: Try[A] = null
			sequencer.executeSequentially { () =>
				fn.subscribeSync(new sequencer.MonoObserver[A] {
					override def onSuccess(a: A): Unit = out = scala.util.Success(a)
					override def onError(e: Throwable): Unit = out = scala.util.Failure(e)
				})
			}
			sequencer.walk()
			out
		}

		/** Instantiates [[participant]] on [[sequencer]] and walks initial startup transitions to quiescence. */
		def boot(): Unit = {
			sequencer.executeSequentially { () =>
				participant = new ConsensusParticipant(testBridge, testStorage, testMachine, maybeInitialParticipants)
			}
			sequencer.walk()
		}
	}

	test("Isolated -> Retiring GracefullyReleased recovery during requestElectorateChange returns Excluded with new electorate hints instead of Stopped") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.boot()
		assertEquals(h.participant.getRoleOrdinal, ISOLATED)

		// Suspend Isolated.requestElectorateChange inside updateRole on the outbound howAreYou RPC.
		val howAreYouCaptor = h.sequencer.Captor[StateInfo]()
		h.onHowAreYouRpc = (_, _) => howAreYouCaptor

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.runOnSequencer {
			h.inboundPort.requestElectorateChange("req-isolated-race", Set("n1", "n3")).subscribeSync(new h.sequencer.MonoObserver[ElectorateChangeResponse[String]] {
				override def onSuccess(response: ElectorateChangeResponse[String]): Unit = outcome = Some(scala.util.Success(response))
				override def onError(error: Throwable): Unit = outcome = Some(scala.util.Failure(error))
			})
		}
		assert(outcome.isEmpty, s"Expected requestElectorateChange to suspend on updateRole, got $outcome")

		// Commit an excluding SoleElectorateChange while updateRole is suspended, transitioning Isolated -> Retiring and releasing the workspace fence with GracefullyReleased.
		val excludingSec = SoleElectorateChange[String](term(1), "req-exclude-n2", term(1), Set("n1", "n2"), Set("n1", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(excludingSec), 1L, term(1))
		).get
		assertEquals(h.participant.getRoleOrdinal, RETIRING)
		assertEquals(h.releasedWorkspaceCount, 1)

		// Unblock howAreYou so Isolated.requestElectorateChange reaches its post-updateRole causalAnchor() and fails with GracefullyReleased.
		h.runOnSequencer {
			howAreYouCaptor.trapSync(new RuntimeException("peer unreachable"))
		}

		assertEquals(h.participant.getRoleOrdinal, RETIRING)
		assertEquals(outcome, Some(Success(ElectorateChangeResponse.Excluded(ListSet("n1", "n3")))))
	}

	test("Follower -> Retiring GracefullyReleased recovery during requestElectorateChange returns Excluded with new electorate hints instead of Stopped") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.boot()

		val initialSec = SoleElectorateChange[String](term(1), "req-init", term(1), Set("n1", "n2"), Set("n1", "n2"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(initialSec), 1L, term(1))
		).get
		assertEquals(h.participant.getRoleOrdinal, FOLLOWER)

		// Suspend Follower.requestElectorateChange inside updateRole on the outbound howAreYou RPC.
		val howAreYouCaptor = h.sequencer.Captor[StateInfo]()
		h.onHowAreYouRpc = (_, _) => howAreYouCaptor

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.runOnSequencer {
			h.inboundPort.requestElectorateChange("req-follower-race", Set("n1", "n3")).subscribeSync(new h.sequencer.MonoObserver[ElectorateChangeResponse[String]] {
				override def onSuccess(response: ElectorateChangeResponse[String]): Unit = outcome = Some(scala.util.Success(response))
				override def onError(error: Throwable): Unit = outcome = Some(scala.util.Failure(error))
			})
		}
		assert(outcome.isEmpty, s"Expected requestElectorateChange to suspend on updateRole, got $outcome")

		// Commit an excluding SoleElectorateChange while updateRole is suspended, transitioning Follower -> Retiring and releasing the workspace fence with GracefullyReleased.
		val excludingSec = SoleElectorateChange[String](term(1), "req-exclude-n2", term(1), Set("n1", "n2"), Set("n1", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 1L, term(1), IArray(excludingSec), 2L, term(1))
		).get
		assertEquals(h.participant.getRoleOrdinal, RETIRING)
		assertEquals(h.releasedWorkspaceCount, 1)

		// Unblock howAreYou so Follower.requestElectorateChange reaches its post-updateRole causalAnchor() and fails with GracefullyReleased.
		h.runOnSequencer {
			howAreYouCaptor.trapSync(new RuntimeException("peer unreachable"))
		}

		assertEquals(h.participant.getRoleOrdinal, RETIRING)
		assertEquals(outcome, Some(Success(ElectorateChangeResponse.Excluded(ListSet("n1", "n3")))))
	}

	test("Leader -> Retiring GracefullyReleased recovery during requestElectorateChange returns Excluded with new electorate hints instead of Stopped") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Keeper(StateInfo(PRE_INIT, ER_JOINER, PRE_INIT, 0L, PRE_INIT, 0L))
		h.onRequestBallotRpc = (_, _, _) => h.sequencer.Keeper(Ballot(term(1), true, ER_CANDIDATE))
		h.onAppendRecordsRpc = (_, _, _, _, _, _, _) => h.sequencer.Keeper(new AppendResult_Accepted(term(1), FOLLOWER))
		h.boot()

		// Drive n2 from Isolated -> Leader at term 1 and complete its synthetic Initial-Electorate JEC->SEC replication.
		h.runOnSequencer {
			h.inboundPort.onCommandFromClient("warmup-election", FIRST_ATTEMPT)
		}
		assertEquals(h.participant.getRoleOrdinal, LEADER)

		// Suspend subsequent AppendRecords RPCs so Leader.requestElectorateChange appends JEC at index 3 and parks on awaitCommitWatermark.
		h.onAppendRecordsRpc = (_, _, _, _, _, _, _) => h.sequencer.Captor[AppendResult]()

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.runOnSequencer {
			h.inboundPort.requestElectorateChange("req-leader-race", Set("n1", "n3")).subscribeSync(new h.sequencer.MonoObserver[ElectorateChangeResponse[String]] {
				override def onSuccess(response: ElectorateChangeResponse[String]): Unit = outcome = Some(scala.util.Success(response))
				override def onError(error: Throwable): Unit = outcome = Some(scala.util.Failure(error))
			})
		}
		assert(outcome.isEmpty, s"Expected Leader.requestElectorateChange to suspend waiting for JEC commit, got $outcome")

		// Deliver a higher-term committed SoleElectorateChange excluding n2, transitioning Leader -> Abdicating -> Retiring and seizing awaiters while primaryStateFence releases with GracefullyReleased.
		val excludingSec = SoleElectorateChange[String](term(2), "req-exclude-n2", term(2), Set("n1", "n2"), Set("n1", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(2), 2L, term(1), IArray(excludingSec), 3L, term(2))
		).get

		assertEquals(h.participant.getRoleOrdinal, RETIRING)
		assertEquals(outcome, Some(Success(ElectorateChangeResponse.Excluded(ListSet("n1", "n3")))))
	}

	test("StatefulRole -> Quiesced GracefullyReleased recovery during requestElectorateChange returns Stopped") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.boot()

		val howAreYouCaptor = h.sequencer.Captor[StateInfo]()
		h.onHowAreYouRpc = (_, _) => howAreYouCaptor

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.runOnSequencer {
			h.inboundPort.requestElectorateChange("req-quiesced-race", Set("n1", "n3")).subscribeSync(new h.sequencer.MonoObserver[ElectorateChangeResponse[String]] {
				override def onSuccess(response: ElectorateChangeResponse[String]): Unit = outcome = Some(scala.util.Success(response))
				override def onError(error: Throwable): Unit = outcome = Some(scala.util.Failure(error))
			})
		}
		assert(outcome.isEmpty)

		// Transition Isolated -> Retiring -> Quiesced before howAreYou resumes.
		val excludingSec = SoleElectorateChange[String](term(1), "req-exclude-n2", term(1), Set("n1", "n2"), Set("n1", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(excludingSec), 1L, term(1))
		).get
		h.runOnSequencer {
			h.inboundPort.onQuiescencePermitted("n1", 1L)
		}
		assertEquals(h.participant.getRoleOrdinal, QUIESCED)

		h.runOnSequencer {
			howAreYouCaptor.trapSync(new RuntimeException("peer unreachable"))
		}

		assertEquals(h.participant.getRoleOrdinal, QUIESCED)
		assertEquals(outcome, Some(Success(ElectorateChangeResponse.Stopped(ListSet.empty))))
	}

	test("StatefulRole -> Retiring -> Starting re-inclusion race re-delegates instead of returning Stopped") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.boot()
		assertEquals(h.participant.getRoleOrdinal, ISOLATED)

		// Suspend Isolated.requestElectorateChange on the old primaryStateFence inside updateRole.
		val firstHowAreYouCaptor = h.sequencer.Captor[StateInfo]()
		h.onHowAreYouRpc = (_, _) => firstHowAreYouCaptor

		var outcome: Option[Try[ElectorateChangeResponse[String]]] = None
		h.runOnSequencer {
			h.inboundPort.requestElectorateChange("req-reinclusion-race", Set("n1", "n3")).subscribeSync(new h.sequencer.MonoObserver[ElectorateChangeResponse[String]] {
				override def onSuccess(response: ElectorateChangeResponse[String]): Unit = outcome = Some(scala.util.Success(response))
				override def onError(error: Throwable): Unit = outcome = Some(scala.util.Failure(error))
			})
		}
		assert(outcome.isEmpty)

		// Exclude n2 -> Retiring (releasing old primaryStateFence), then re-include n2 -> Starting -> Follower on a fresh primaryStateFence.
		val excludingSec = SoleElectorateChange[String](term(1), "req-exclude-n2", term(1), Set("n1", "n2"), Set("n1", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(excludingSec), 1L, term(1))
		).get
		assertEquals(h.participant.getRoleOrdinal, RETIRING)

		val reIncludingSec = SoleElectorateChange[String](term(1), "req-reinclude-n2", term(1), Set("n1", "n3"), Set("n1", "n2", "n3"))
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 1L, term(1), IArray(reIncludingSec), 2L, term(1))
		).get
		assertEquals(h.participant.getRoleOrdinal, FOLLOWER)

		// Now respond to the new role's updateRole RPC with an active leader StateInfo from n1, then unblock the old Isolated role's howAreYou captor.
		h.onHowAreYouRpc = (_, _) => h.sequencer.Keeper(StateInfo(term(1), ER_LEADING, term(1), 2L, term(1), 2L))
		h.runOnSequencer {
			firstHowAreYouCaptor.trapSync(new RuntimeException("old role rpc failed"))
		}

		assertEquals(h.participant.getRoleOrdinal, FOLLOWER)
		assertEquals(outcome, Some(Success(ElectorateChangeResponse.AskTheLeader(ListSet("n1", "n2", "n3")))))
	}
}
