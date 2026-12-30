package readren.consensus

import ConsensusParticipantSdm.*
import env.StepDoer
import protocol.*

import munit.FunSuite
import readren.common.*

import java.nio.ByteBuffer
import java.util.Comparator
import scala.collection.immutable.ListSet
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.uninitialized
import scala.util.{Success, Try}

/** Deterministic unit tests verifying the [[ConsensusWireTypesCdm.discardClientCommand]] and [[ConsensusStorageCdm.Workspace]] ownership contract across unadopted rejections, partial-fusion duplicate skips, suffix truncations, compactions, snapshot replacements, and deferred workspace releases. */
class ClientCommandDiscardTest extends FunSuite {

	private final class TrackedCommand(val label: String) {
		override def toString: String = s"TrackedCommand($label)"
	}

	/** Casts an integer literal to a consensus [[Term]] for test readability. */
	private inline def term(value: Int): Term = value.asInstanceOf[Term]

	private class MockWakeUpToken extends WakeUpToken {
		var cancelled: Boolean = false
		override def cancel(): Unit = cancelled = true
	}

	private class ParticipantHarness(
		val participantId: String,
		val maybeInitialParticipants: Maybe[Set[String]],
		val logCompactionThreshold: Int = 1000,
		val retentionAfterSnapshot: Int = 10
	) extends ConsensusParticipantSdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = TrackedCommand
		override type StateMachineResponse = String
		override type WS = TestWorkspace

		override val sequencer: StepDoer = new StepDoer(participantId)

		val appliedCommands: ArrayBuffer[(RecordIndex, TrackedCommand)] = ArrayBuffer.empty
		val discardedCommands: ArrayBuffer[TrackedCommand] = ArrayBuffer.empty
		val closedSnapshots: ArrayBuffer[ByteSource] = ArrayBuffer.empty
		var releasedWorkspaceCount: Int = 0
		var nextLoadCapture: Maybe[sequencer.Capture[TestWorkspace]] = Maybe.empty
		var nextSaveCapture: Maybe[sequencer.Capture[Unit]] = Maybe.empty
		var nextRecoverCapture: Maybe[sequencer.Capture[RecordIndex]] = Maybe.empty
		var nextTakeSnapshotCapture: Maybe[sequencer.Capture[SnapshotByteSource]] = Maybe.empty
		var pendingApplyCaptors: ArrayBuffer[(RecordIndex, TrackedCommand, sequencer.Captor[StateMachineResponse])] = ArrayBuffer.empty
		var autoCompleteApply: Boolean = true
		var initialRecoveredAppliedIndex: RecordIndex = 0L
		var customCompactionPolicy: Maybe[RecordIndex => Int] = Maybe.empty
		var takeSnapshotCallCount: Int = 0

		override def discardClientCommand(command: ClientCommand): Unit = {
			sequencer.checkWithin()
			discardedCommands.addOne(command)
		}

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

		final class TrackingSnapshotSource(val tag: String, bytes: Array[Byte] = Array.emptyByteArray) extends ByteSource {
			var closeCount: Int = 0
			private val delegate = new BufferByteSource(ByteBuffer.wrap(bytes))
			override val size: Long = delegate.size
			override def openAsyncReader(): ByteSource.AsyncReader = delegate.openAsyncReader()
			override def openChannel(): java.nio.channels.ReadableByteChannel = delegate.openChannel()
			override def transferTo(target: java.nio.channels.WritableByteChannel): Long = delegate.transferTo(target)
			override def close(): Unit = {
				closeCount += 1
				closedSnapshots.addOne(this)
				delegate.close()
			}
		}

		final class TestWorkspace extends Workspace {
			var currentTerm: Term = PRE_INIT
			var votedFor: Maybe[ParticipantId] = Maybe.empty
			val logBuffer: ArrayBuffer[Record] = ArrayBuffer.empty
			var _logBufferOffset: RecordIndex = 1L
			var maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

			/** Invokes `retire` for each unique evicted [[CommandRecord.command]] not aliased in `retained`. */
			private def discardEvicted(evicted: IterableOnce[Record], retained: collection.Seq[Record], retire: ClientCommand => Unit = discardClientCommand): Unit = {
				evicted.iterator.foreach {
					case commandRecord: CommandRecord[ClientCommand] @unchecked =>
						val stillRetained = retained.exists {
							case retainedRecord: CommandRecord[ClientCommand] @unchecked => retainedRecord.command eq commandRecord.command
							case _ => false
						}
						if !stillRetained then retire(commandRecord.command)
					case _ => ()
				}
			}

			override def getCurrentTerm: Term = currentTerm
			override def setCurrentTerm(t: Term): Unit = currentTerm = t
			override def getVotedFor: Maybe[ParticipantId] = votedFor
			override def setVotedFor(v: Maybe[ParticipantId]): Unit = votedFor = v
			override def logBufferOffset: RecordIndex = _logBufferOffset
			override def firstEmptyRecordIndex: RecordIndex = _logBufferOffset + logBuffer.size
			override def getRecordAt(index: RecordIndex): Record = logBuffer((index - _logBufferOffset).toInt)
			override def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
				customCompactionPolicy.fold(
					ConsensusStorageCdm.countBasedCompactionRetention(
						_logBufferOffset,
						highestAppliedCommandIndex,
						logCompactionThreshold,
						retentionAfterSnapshot
					)
				)(policy => policy(highestAppliedCommandIndex))
			}
			override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
				val fromIdx = (from - _logBufferOffset).toInt
				val untilIdx = (until - _logBufferOffset).toInt
				IArray.from(logBuffer.slice(fromIdx, untilIdx))
			}
			override def appendRecord(record: Record): Unit = logBuffer.addOne(record)
			override def truncateSuffix(fromIndex: RecordIndex): Unit = {
				val cut = (fromIndex - _logBufferOffset).toInt
				if cut < logBuffer.size then {
					val retained = logBuffer.slice(0, cut)
					val evicted = logBuffer.slice(cut, logBuffer.size)
					logBuffer.takeInPlace(cut)
					discardEvicted(evicted, retained)
				}
			}
			override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
				val evicted = logBuffer.toArray
				logBuffer.clear()
				logBuffer.addAll(tailRecords)
				discardEvicted(evicted, tailRecords, retireEvictedCommand)
				// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
				maybeLatestSnapshot = Maybe(snapshot)
				_logBufferOffset = snapshot.lastIncludedRecordIndex + 1L
			}
			override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
				val newOffset = snapshot.lastIncludedRecordIndex + 1L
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
			override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = maybeLatestSnapshot
			override def release(): sequencer.Capture[Unit] = {
				releasedWorkspaceCount += 1
				val remaining = logBuffer.toArray
				logBuffer.clear()
				discardEvicted(remaining, Array.empty[Record])
				maybeLatestSnapshot.foreach(_.stateMachineSnapshot.close())
				maybeLatestSnapshot = Maybe.empty
				sequencer.Capture_unit
			}
		}

		val workspace: TestWorkspace = new TestWorkspace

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
				appliedCommands.addOne((index, command))
				if autoCompleteApply then sequencer.Keeper(s"ok-${command.label}")
				else {
					val captor = sequencer.Captor[StateMachineResponse]()
					pendingApplyCaptors.addOne((index, command, captor))
					captor
				}
			}

			override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
				sequencer.checkWithin()
				nextRecoverCapture.fold(sequencer.Keeper(initialRecoveredAppliedIndex)) { deferred =>
					nextRecoverCapture = Maybe.empty
					deferred
				}
			}

			override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
				sequencer.checkWithin()
				takeSnapshotCallCount += 1
				nextTakeSnapshotCapture.fold(sequencer.Keeper(new TrackingSnapshotSource("compaction"))) { deferred =>
					nextTakeSnapshotCapture = Maybe.empty
					deferred
				}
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

		/** Returns the number of times [[discardClientCommand]] has been invoked for the exact `cmd` reference. */
		def discardCountOf(cmd: TrackedCommand): Int = discardedCommands.count(_ eq cmd)

		/** Instantiates [[participant]] on [[sequencer]] and walks initial startup transitions to quiescence. */
		def boot(): Unit = {
			sequencer.executeSequentially { () =>
				participant = new ConsensusParticipant(testBridge, testStorage, testMachine, maybeInitialParticipants)
			}
			sequencer.walk()
		}
	}

	test("onCommandFromClient rejects and discards exactly once across Joining, Isolated, Follower, Retiring, and Quiesced") {
		// 1. Joining participant rejects and discards.
		val joiner = new ParticipantHarness("n2", Maybe.empty)
		joiner.boot()
		assertEquals(joiner.participant.getRoleOrdinal, JOINING)
		val joinerCmd = new TrackedCommand("joiner-cmd")
		val joinerResp = joiner.captureResult(joiner.inboundPort.onCommandFromClient(joinerCmd, FIRST_ATTEMPT)).get
		assert(joinerResp.isInstanceOf[joiner.Unable])
		assertEquals(joiner.discardCountOf(joinerCmd), 1)

		// 2. Follower rejects FIRST_ATTEMPT with RedirectTo and discards; Isolated rejects with Unable and discards.
		val follower = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		follower.onHowAreYouRpc = (_, _) => follower.sequencer.Failed(new RuntimeException("offline"))
		follower.boot()
		assertEquals(follower.participant.getRoleOrdinal, ISOLATED)

		val isolatedCmd = new TrackedCommand("isolated-cmd")
		val isolatedResp = follower.captureResult(follower.inboundPort.onCommandFromClient(isolatedCmd, FIRST_ATTEMPT)).get
		assert(isolatedResp.isInstanceOf[follower.Unable])
		assertEquals(follower.discardCountOf(isolatedCmd), 1)

		val initialJec = JointElectorateChange[String](term(1), "init", Set.empty, Set("n1", "n2"))
		val initialSec = SoleElectorateChange[String](term(1), "init", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val appendRes = follower.captureResult(
			follower.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(initialJec, initialSec), 2L, term(1))
		).get
		assert(appendRes.isInstanceOf[AppendResult_Accepted])
		assertEquals(follower.participant.getRoleOrdinal, FOLLOWER)

		val followerCmd = new TrackedCommand("follower-cmd")
		val followerResp = follower.captureResult(follower.inboundPort.onCommandFromClient(followerCmd, FIRST_ATTEMPT)).get
		assert(followerResp.isInstanceOf[follower.RedirectTo])
		assertEquals(follower.discardCountOf(followerCmd), 1)

		// 3. Quiesced participant rejects and discards.
		follower.captureResult(follower.participant.quiesce()).get
		assertEquals(follower.participant.getRoleOrdinal, QUIESCED)
		val quiescedCmd = new TrackedCommand("quiesced-cmd")
		val quiescedResp = follower.captureResult(follower.inboundPort.onCommandFromClient(quiescedCmd, FIRST_ATTEMPT)).get
		assert(quiescedResp.isInstanceOf[follower.Unable])
		assertEquals(follower.discardCountOf(quiescedCmd), 1)

		// 4. Retiring participant rejects and discards.
		val retiree = new ParticipantHarness("n3", Maybe(Set("n1", "n2", "n3")))
		retiree.boot()
		val initSec = SoleElectorateChange[String](term(1), "s1", term(1), Set("n1", "n2", "n3"), Set("n1", "n2"))
		retiree.captureResult(
			retiree.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(initSec), 1L, term(1))
		).get
		assertEquals(retiree.participant.getRoleOrdinal, RETIRING)
		val retiringCmd = new TrackedCommand("retiring-cmd")
		val retiringResp = retiree.captureResult(retiree.inboundPort.onCommandFromClient(retiringCmd, FIRST_ATTEMPT)).get
		assert(retiringResp.isInstanceOf[retiree.Unable])
		assertEquals(retiree.discardCountOf(retiringCmd), 1)
	}

	test("Leader abdication keeps already-appended command alive in Workspace until truncateSuffix") {
		val h = new ParticipantHarness("n1", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Keeper(StateInfo(PRE_INIT, ER_CANDIDATE, PRE_INIT, 0L, PRE_INIT, 0L))
		h.onRequestBallotRpc = (_, _, _) => h.sequencer.Keeper(Ballot(term(1), granted = true, ER_CANDIDATE))
		h.onAppendRecordsRpc = (_, _, _, _, _, _, _) => h.sequencer.Captor[AppendResult]()
		h.boot()

		val bootstrapCmd = new TrackedCommand("bootstrap-cmd")
		var vacatedResp: Try[h.ResponseToClient] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onCommandFromClient(bootstrapCmd, FIRST_ATTEMPT).subscribeSync(new h.sequencer.MonoObserver[h.ResponseToClient] {
				override def onSuccess(r: h.ResponseToClient): Unit = vacatedResp = Success(r)
				override def onError(e: Throwable): Unit = vacatedResp = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()
		assertEquals(h.participant.getRoleOrdinal, LEADER)
		assert(h.workspace.logBuffer.exists {
			case cr: CommandRecord[TrackedCommand] @unchecked => cr.command eq bootstrapCmd
			case _ => false
		})
		assertEquals(h.discardCountOf(bootstrapCmd), 0)

		// n2 initiates an election in higher term 2 via RequestBallot, causing n1 to abdicate while bootstrapCmd stays in Workspace.
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("partitioned"))
		h.captureResult(
			h.inboundPort.onRequestBallot("n2", StateInfo(term(2), ER_CANDIDATE, term(1), 2L, term(1), 2L))
		).get
		assertEquals(h.participant.getRoleOrdinal, ISOLATED)
		assert(vacatedResp != null && vacatedResp.isSuccess)
		assertEquals(h.discardCountOf(bootstrapCmd), 0, "Vacated command still in Workspace must NOT be discarded prematurely")

		// Overwrite conflicting uncommitted index 3 with newTermCmd in term 2 -> TestWorkspace.truncateSuffix discards bootstrapCmd.
		val newTermCmd = new TrackedCommand("leader-term2-cmd")
		h.captureResult(
			h.inboundPort.onAppendRecords("n2", term(2), 2L, term(1), IArray(CommandRecord(term(2), newTermCmd)), 3L, term(2))
		).get
		assertEquals(h.discardCountOf(bootstrapCmd), 1, "Truncated vacated command must be discarded by Workspace exactly once")
		assertEquals(h.discardCountOf(newTermCmd), 0, "Adopted conflicting replacement must remain live in Workspace")
	}

	test("Leader.onCommandFromClient rejected before append when Leader abdicates during fence wait discards command once") {
		val h2 = new ParticipantHarness("n1", Maybe(Set("n1", "n2")))
		val outboundAppend = h2.sequencer.Captor[AppendResult]()
		h2.onHowAreYouRpc = (_, _) => h2.sequencer.Keeper(StateInfo(PRE_INIT, ER_CANDIDATE, PRE_INIT, 0L, PRE_INIT, 0L))
		h2.onRequestBallotRpc = (_, _, _) => h2.sequencer.Keeper(Ballot(term(1), granted = true, ER_CANDIDATE))
		h2.onAppendRecordsRpc = (_, _, _, _, _, _, _) => outboundAppend
		h2.boot()
		h2.sequencer.executeSequentially { () =>
			h2.inboundPort.onCommandFromClient(new TrackedCommand("make-leader"), FIRST_ATTEMPT)
		}
		h2.sequencer.walk()
		assertEquals(h2.participant.getRoleOrdinal, LEADER)

		val fenceBlocker = h2.sequencer.Captor[Unit]()
		h2.nextSaveCapture = Maybe(fenceBlocker)
		h2.sequencer.executeSequentially { () =>
			h2.inboundPort.onCommandFromClient(new TrackedCommand("hold-fence"), FIRST_ATTEMPT)
		}
		h2.sequencer.walk()

		val lateCmd = new TrackedCommand("late-unappended-cmd")
		var lateResp: Try[h2.ResponseToClient] = null
		h2.sequencer.executeSequentially { () =>
			h2.inboundPort.onCommandFromClient(lateCmd, FIRST_ATTEMPT).subscribeSync(new h2.sequencer.MonoObserver[h2.ResponseToClient] {
				override def onSuccess(r: h2.ResponseToClient): Unit = lateResp = Success(r)
				override def onError(e: Throwable): Unit = lateResp = scala.util.Failure(e)
			})
			outboundAppend.captureSync(AppendResult_Rejected(term(2), 0L, FOLLOWER))
		}
		h2.sequencer.walk()
		assertEquals(h2.discardCountOf(lateCmd), 0, "Not yet resolved while fence is blocked")

		h2.onHowAreYouRpc = (_, _) => h2.sequencer.Failed(new RuntimeException("partitioned"))
		h2.runOnSequencer(fenceBlocker.captureSync(()))
		assert(lateResp != null && lateResp.isSuccess)
		assert(lateResp.get.isInstanceOf[h2.Unable])
		assertEquals(h2.discardCountOf(lateCmd), 1, "Unappended command after pre-append abdication must be discarded exactly once")
	}

	test("onAppendRecords partial fusion, duplicate suppression, conflict suffix truncation, and stale term suffix truncation") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val cmdA1 = new TrackedCommand("A1")
		val cmdB1 = new TrackedCommand("B1")
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(ec, CommandRecord(term(1), cmdA1), CommandRecord(term(1), cmdB1)), 1L, term(1))
		).get
		assertEquals(h.discardCountOf(cmdA1), 0)
		assertEquals(h.discardCountOf(cmdB1), 0)

		// 1. Stale term AppendRecords rejected -> batch discarded immediately by ConsensusParticipant.
		val staleCmd = new TrackedCommand("stale-term")
		val staleRes = h.captureResult(
			h.inboundPort.onAppendRecords("n1", PRE_INIT, 3L, term(1), IArray(CommandRecord(PRE_INIT, staleCmd)), 1L, term(1))
		).get
		assert(staleRes.isInstanceOf[AppendResult_Rejected])
		assertEquals(h.discardCountOf(staleCmd), 1)

		// 2. Partial fusion: skipped duplicates discarded by PrimaryState.tryFusingRecords; appended suffix stays in Workspace.
		val cmdA1Copy = new TrackedCommand("A1-dup")
		val cmdB1Copy = new TrackedCommand("B1-dup")
		val cmdC1 = new TrackedCommand("C1-new")
		val partialRes = h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 1L, term(1), IArray(CommandRecord(term(1), cmdA1Copy), CommandRecord(term(1), cmdB1Copy), CommandRecord(term(1), cmdC1)), 1L, term(1))
		).get
		assert(partialRes.isInstanceOf[AppendResult_Accepted])
		assertEquals(h.discardCountOf(cmdA1Copy), 1, "Skipped prefix cmdA1Copy must be discarded")
		assertEquals(h.discardCountOf(cmdB1Copy), 1, "Skipped prefix cmdB1Copy must be discarded")
		assertEquals(h.discardCountOf(cmdC1), 0, "Appended cmdC1 must NOT be discarded")
		assertEquals(h.discardCountOf(cmdA1), 0)
		assertEquals(h.discardCountOf(cmdB1), 0)

		// 3. Partial fusion + conflict truncation: TestWorkspace.truncateSuffix discards cmdB1 & cmdC1.
		val cmdA1Copy2 = new TrackedCommand("A1-dup2")
		val cmdB2 = new TrackedCommand("B2-term2")
		val conflictRes = h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(2), 1L, term(1), IArray(CommandRecord(term(1), cmdA1Copy2), CommandRecord(term(2), cmdB2)), 1L, term(1))
		).get
		assert(conflictRes.isInstanceOf[AppendResult_Accepted])
		assertEquals(h.discardCountOf(cmdA1Copy2), 1)
		assertEquals(h.discardCountOf(cmdB1), 1, "Conflict-truncated cmdB1 must be discarded")
		assertEquals(h.discardCountOf(cmdC1), 1, "Conflict-truncated cmdC1 must be discarded")
		assertEquals(h.discardCountOf(cmdB2), 0)

		// 4. Trailing lower-term uncommitted suffix truncation without conflict.
		val cmdA1Copy3 = new TrackedCommand("A1-dup3")
		val emptySuffixRes = h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(3), 1L, term(1), IArray(CommandRecord(term(1), cmdA1Copy3)), 2L, term(1))
		).get
		assert(emptySuffixRes.isInstanceOf[AppendResult_Accepted])
		assertEquals(h.discardCountOf(cmdA1Copy3), 1)
		assertEquals(h.discardCountOf(cmdB2), 1, "Lower-term trailing uncommitted cmdB2 must be discarded on suffix truncation")
		assertEquals(h.discardCountOf(cmdA1), 0, "Committed cmdA1 remains in workspace")
	}

	test("onInstallSnapshot stale rejection, non-blocking acceptance with borrow-deferred command discard, and log compaction") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")), logCompactionThreshold = 3, retentionAfterSnapshot = 1)
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val c2 = new TrackedCommand("c2")
		val c3 = new TrackedCommand("c3")
		val c4 = new TrackedCommand("c4")
		h.autoCompleteApply = false
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(ec, CommandRecord(term(1), c2), CommandRecord(term(1), c3), CommandRecord(term(1), c4)), 2L, term(1))
		).get
		assertEquals(h.pendingApplyCaptors.size, 1)

		// 1. Stale snapshot rejected -> ConsensusParticipant closes snapshot and discards batch immediately.
		val staleSnap = new h.TrackingSnapshotSource("stale-snap")
		val staleBatchCmd = new TrackedCommand("stale-snap-tail")
		val staleSnapRes = h.captureResult(
			h.inboundPort.onInstallSnapshot(
				"n1", PRE_INIT, SnapshotData(2L, term(1), ec, 1L, staleSnap), IArray(CommandRecord(PRE_INIT, staleBatchCmd)), 2L, term(1)
			)
		).get
		assert(staleSnapRes.isInstanceOf[AppendResult_Rejected])
		assertEquals(staleSnap.closeCount, 1)
		assertEquals(h.discardCountOf(staleBatchCmd), 1)

		// 2. Useful snapshot while commands applier is pending on c2: accepts immediately, discards non-borrowed c3/c4, and defers c2 discard until applyClientCommand finishes.
		val persistedSnap = new h.TrackingSnapshotSource("persisted-snap")
		val tailCmd = new TrackedCommand("persisted-tail")
		var installRes: Try[AppendResult] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onInstallSnapshot(
				"n1", term(2), SnapshotData(10L, term(2), ec, 1L, persistedSnap), IArray(CommandRecord(term(2), tailCmd)), 10L, term(2)
			).subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = installRes = Success(r)
				override def onError(e: Throwable): Unit = installRes = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()
		assert(installRes != null && installRes.isSuccess, s"InstallSnapshot must accept without waiting on running applier, got: $installRes")
		assert(installRes.get.isInstanceOf[AppendResult_Accepted])
		assertEquals(persistedSnap.closeCount, 0)
		assertEquals(h.discardCountOf(tailCmd), 0)
		assertEquals(h.discardCountOf(c2), 0, "Actively borrowed c2 must NOT be discarded while applyClientCommand is pending")
		assertEquals(h.discardCountOf(c3), 1, "Non-borrowed evicted c3 must be discarded immediately")
		assertEquals(h.discardCountOf(c4), 1, "Non-borrowed evicted c4 must be discarded immediately")

		// Complete pending c2 apply -> borrow ends so deferred discard runs for c2 while preserving tailCmd and persistedSnap.
		h.runOnSequencer {
			h.pendingApplyCaptors.head._3.captureSync("done-c2")
		}
		assertEquals(h.discardCountOf(c2), 1)
		assertEquals(h.discardCountOf(tailCmd), 0)
		assertEquals(persistedSnap.closeCount, 0)

		// 3. Automatic log compaction triggers TestWorkspace.truncatePrefix and retires persistedSnap once persistence settles.
		h.autoCompleteApply = true
		val k12 = new TrackedCommand("k12")
		val k13 = new TrackedCommand("k13")
		val k14 = new TrackedCommand("k14")
		val k15 = new TrackedCommand("k15")
		h.captureResult(
			h.inboundPort.onAppendRecords(
				"n1", term(2), 11L, term(2),
				IArray(CommandRecord(term(2), k12), CommandRecord(term(2), k13), CommandRecord(term(2), k14), CommandRecord(term(2), k15)),
				15L, term(2)
			)
		).get
		assertEquals(persistedSnap.closeCount, 1, "Superseded persistedSnap must be closed once compaction persistence settles")
		assertEquals(h.discardCountOf(tailCmd), 1)
		assertEquals(h.discardCountOf(k12), 1)
		assertEquals(h.discardCountOf(k13), 1)
		assertEquals(h.discardCountOf(k14), 1)
		assertEquals(h.discardCountOf(k15), 0, "Retained post-compaction tail k15 must NOT be discarded")

		// 4. Quiesce releases workspace and TestWorkspace.release discards retained k15.
		h.captureResult(h.participant.quiesce()).get
		assertEquals(h.discardCountOf(k15), 1, "Quiesce workspace release must discard remaining retained command")
		assertEquals(h.releasedWorkspaceCount, 1)
	}

	test("quiesce while async applyClientCommand is in-flight defers Workspace.release until applier finishes") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val cmdActive = new TrackedCommand("active-apply")
		val cmdQueued = new TrackedCommand("queued-behind")
		h.autoCompleteApply = false
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(ec, CommandRecord(term(1), cmdActive), CommandRecord(term(1), cmdQueued)), 3L, term(1))
		).get

		assertEquals(h.pendingApplyCaptors.size, 1)
		assert(h.pendingApplyCaptors.head._2 eq cmdActive)

		// Initiate quiesce while cmdActive is mid-application: primaryStateFence trips immediately, while physical Workspace.release waits for decoupledCommandsApplierCompletion.
		var quiesceOutcome: Try[Unit] = null
		h.sequencer.executeSequentially { () =>
			h.participant.quiesce().subscribeSync(new h.sequencer.MonoObserver[Unit] {
				override def onSuccess(a: Unit): Unit = quiesceOutcome = Success(a)
				override def onError(e: Throwable): Unit = quiesceOutcome = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()
		assertEquals(h.participant.getRoleOrdinal, QUIESCED)
		assertEquals(quiesceOutcome, null, "quiesce() must await deferred Workspace.release until in-flight applier settles")
		assertEquals(h.releasedWorkspaceCount, 0, "Workspace.release() must NOT run while applyClientCommand is in-flight")
		assertEquals(h.discardCountOf(cmdActive), 0)
		assertEquals(h.discardCountOf(cmdQueued), 0)

		// Finish cmdActive application -> Workspace.release() runs synchronously after applier settles and discards all retained commands.
		h.runOnSequencer {
			h.pendingApplyCaptors.head._3.captureSync("applied")
		}
		assertEquals(h.releasedWorkspaceCount, 1)
		assertEquals(quiesceOutcome, Success(()))
		assertEquals(h.discardCountOf(cmdActive), 1)
		assertEquals(h.discardCountOf(cmdQueued), 1)
	}

	test("storage.save failure releases adopted workspace after active applier and discards all queued unadopted commands and snapshots once") {
		val h = new ParticipantHarness("n1", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Keeper(StateInfo(PRE_INIT, ER_CANDIDATE, PRE_INIT, 0L, PRE_INIT, 0L))
		h.onRequestBallotRpc = (_, _, _) => h.sequencer.Keeper(Ballot(term(1), granted = true, ER_CANDIDATE))
		h.onAppendRecordsRpc = (_, inqTerm, _, _, _, _, _) => h.sequencer.Keeper(AppendResult_Accepted(inqTerm, FOLLOWER))
		h.autoCompleteApply = false
		h.boot()

		val cActive = new TrackedCommand("c-active")
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onCommandFromClient(cActive, FIRST_ATTEMPT)
		}
		h.sequencer.walk()
		assertEquals(h.participant.getRoleOrdinal, LEADER)
		assertEquals(h.pendingApplyCaptors.size, 1)
		assert(h.pendingApplyCaptors.head._2 eq cActive)

		val saveCaptor = h.sequencer.Captor[Unit]()
		h.nextSaveCapture = Maybe(saveCaptor)
		val cAppended = new TrackedCommand("c-appended")
		var appendedOutcome: Try[h.ResponseToClient] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onCommandFromClient(cAppended, FIRST_ATTEMPT).subscribeSync(new h.sequencer.MonoObserver[h.ResponseToClient] {
				override def onSuccess(r: h.ResponseToClient): Unit = appendedOutcome = Success(r)
				override def onError(e: Throwable): Unit = appendedOutcome = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()

		val cQueuedClient = new TrackedCommand("c-queued-client")
		val cQueuedAppend = new TrackedCommand("c-queued-append")
		val cQueuedSnapTail = new TrackedCommand("c-queued-snap-tail")
		val queuedSnap = new h.TrackingSnapshotSource("queued-snap")
		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		var queuedClientOutcome: Try[h.ResponseToClient] = null
		var queuedAppendOutcome: Try[AppendResult] = null
		var queuedSnapOutcome: Try[AppendResult] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onCommandFromClient(cQueuedClient, FIRST_ATTEMPT).subscribeSync(new h.sequencer.MonoObserver[h.ResponseToClient] {
				override def onSuccess(r: h.ResponseToClient): Unit = queuedClientOutcome = Success(r)
				override def onError(e: Throwable): Unit = queuedClientOutcome = scala.util.Failure(e)
			})
			h.inboundPort.onAppendRecords("n2", term(2), 1L, term(1), IArray(CommandRecord(term(2), cQueuedAppend)), 1L, term(1)).subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = queuedAppendOutcome = Success(r)
				override def onError(e: Throwable): Unit = queuedAppendOutcome = scala.util.Failure(e)
			})
			h.inboundPort.onInstallSnapshot("n2", term(2), SnapshotData(10L, term(2), ec, 1L, queuedSnap), IArray(CommandRecord(term(2), cQueuedSnapTail)), 10L, term(2)).subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = queuedSnapOutcome = Success(r)
				override def onError(e: Throwable): Unit = queuedSnapOutcome = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()

		// Trap storage.save: participant quiesces, queued fence entrants fail and discard immediately, while Workspace.release awaits cActive apply.
		h.runOnSequencer {
			saveCaptor.trapSync(new java.io.IOException("disk full"))
		}
		assertEquals(h.participant.getRoleOrdinal, QUIESCED)
		assertEquals(h.releasedWorkspaceCount, 0, "Workspace.release must wait until in-flight applyClientCommand finishes")
		assertEquals(h.discardCountOf(cActive), 0)
		assertEquals(h.discardCountOf(cAppended), 0)
		assert(queuedClientOutcome != null && queuedClientOutcome.isSuccess && queuedClientOutcome.get.isInstanceOf[h.Unable])
		assert(queuedAppendOutcome != null && queuedAppendOutcome.isFailure)
		assert(queuedSnapOutcome != null && queuedSnapOutcome.isFailure)
		assertEquals(h.discardCountOf(cQueuedClient), 1)
		assertEquals(h.discardCountOf(cQueuedAppend), 1)
		assertEquals(h.discardCountOf(cQueuedSnapTail), 1)
		assertEquals(queuedSnap.closeCount, 1)

		// Finishing cActive triggers deferred Workspace.release and discards both cActive and cAppended once.
		h.runOnSequencer {
			h.pendingApplyCaptors.head._3.captureSync("done-active")
		}
		assertEquals(h.releasedWorkspaceCount, 1)
		assertEquals(h.discardCountOf(cActive), 1)
		assertEquals(h.discardCountOf(cAppended), 1)
		assertEquals(h.discardCountOf(cQueuedClient), 1)
		assertEquals(h.discardCountOf(cQueuedAppend), 1)
		assertEquals(h.discardCountOf(cQueuedSnapTail), 1)
		assertEquals(queuedSnap.closeCount, 1)
	}

	test("applyClientCommand failure after concurrent onInstallSnapshot quiesces, closes persisted snapshot, and discards borrowed command and tail batch once") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val c2 = new TrackedCommand("c2-failing")
		h.autoCompleteApply = false
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(ec, CommandRecord(term(1), c2)), 2L, term(1))
		).get
		assertEquals(h.pendingApplyCaptors.size, 1)

		val persistedSnap = new h.TrackingSnapshotSource("persisted-snap")
		val tailCmd = new TrackedCommand("persisted-tail")
		var installOutcome: Try[AppendResult] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onInstallSnapshot(
				"n1", term(2), SnapshotData(10L, term(2), ec, 1L, persistedSnap), IArray(CommandRecord(term(2), tailCmd)), 10L, term(2)
			).subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = installOutcome = Success(r)
				override def onError(e: Throwable): Unit = installOutcome = scala.util.Failure(e)
			})
		}
		h.sequencer.walk()
		assert(installOutcome != null && installOutcome.isSuccess && installOutcome.get.isInstanceOf[AppendResult_Accepted])
		assertEquals(persistedSnap.closeCount, 0)
		assertEquals(h.discardCountOf(tailCmd), 0)
		assertEquals(h.discardCountOf(c2), 0, "Actively borrowed c2 must remain alive until applyClientCommand settles")

		// Fail in-flight command application -> DecoupledApplierRun ends borrow for c2 and traps, triggering deferred Workspace.release closing persistedSnap and discarding tailCmd.
		h.runOnSequencer {
			h.pendingApplyCaptors.head._3.trapSync(new RuntimeException("state machine failure"))
		}
		assertEquals(h.participant.getRoleOrdinal, QUIESCED)
		assertEquals(h.releasedWorkspaceCount, 1)
		assertEquals(h.discardCountOf(c2), 1)
		assertEquals(persistedSnap.closeCount, 1)
		assertEquals(h.discardCountOf(tailCmd), 1)
	}

	test("Starting failure on storage.load and recoverIndexOfLastAppliedCommand discards queued requests and releases loaded workspace") {
		// 1. storage.load fails while requests queue on startingCompletedCovenant.
		val h1 = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		val loadCaptor = h1.sequencer.Captor[h1.TestWorkspace]()
		h1.nextLoadCapture = Maybe(loadCaptor)
		h1.boot()
		assertEquals(h1.participant.getRoleOrdinal, STARTING)

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val startCmd = new TrackedCommand("start-cmd")
		val startAppendCmd = new TrackedCommand("start-append-cmd")
		val startSnapTail = new TrackedCommand("start-snap-tail")
		val startSnap = new h1.TrackingSnapshotSource("start-snap")
		var cmdOut: Try[h1.ResponseToClient] = null
		var appendOut: Try[AppendResult] = null
		var snapOut: Try[AppendResult] = null
		h1.sequencer.executeSequentially { () =>
			h1.inboundPort.onCommandFromClient(startCmd, FIRST_ATTEMPT).subscribeSync(new h1.sequencer.MonoObserver[h1.ResponseToClient] {
				override def onSuccess(r: h1.ResponseToClient): Unit = cmdOut = Success(r)
				override def onError(e: Throwable): Unit = cmdOut = scala.util.Failure(e)
			})
			h1.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(CommandRecord(term(1), startAppendCmd)), 0L, PRE_INIT).subscribeSync(new h1.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = appendOut = Success(r)
				override def onError(e: Throwable): Unit = appendOut = scala.util.Failure(e)
			})
			h1.inboundPort.onInstallSnapshot("n1", term(1), SnapshotData(5L, term(1), ec, 1L, startSnap), IArray(CommandRecord(term(1), startSnapTail)), 5L, term(1)).subscribeSync(new h1.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = snapOut = Success(r)
				override def onError(e: Throwable): Unit = snapOut = scala.util.Failure(e)
			})
		}
		h1.sequencer.walk()

		h1.runOnSequencer {
			loadCaptor.trapSync(new RuntimeException("storage load failed"))
		}
		assertEquals(h1.participant.getRoleOrdinal, QUIESCED)
		assert(cmdOut.get.isInstanceOf[h1.Unable])
		assert(appendOut.get.isInstanceOf[AppendResult_Rejected])
		assert(snapOut.get.isInstanceOf[AppendResult_Rejected])
		assertEquals(h1.discardCountOf(startCmd), 1)
		assertEquals(h1.discardCountOf(startAppendCmd), 1)
		assertEquals(h1.discardCountOf(startSnapTail), 1)
		assertEquals(startSnap.closeCount, 1)

		// 2. recoverIndexOfLastAppliedCommand fails after storage.load succeeded -> loaded workspace must be released.
		val h2 = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		val preloadedSnap = new h2.TrackingSnapshotSource("preloaded-snap")
		val preloadedCmd = new TrackedCommand("preloaded-cmd")
		h2.workspace.resetLog(SnapshotData(1L, term(1), ec, 1L, preloadedSnap), IArray(CommandRecord(term(1), preloadedCmd)))
		val recoverCaptor = h2.sequencer.Captor[RecordIndex]()
		h2.nextRecoverCapture = Maybe(recoverCaptor)
		h2.boot()
		assertEquals(h2.participant.getRoleOrdinal, STARTING)

		h2.runOnSequencer {
			recoverCaptor.trapSync(new RuntimeException("recover index failed"))
		}
		assertEquals(h2.participant.getRoleOrdinal, QUIESCED)
		assertEquals(h2.releasedWorkspaceCount, 1)
		assertEquals(h2.discardCountOf(preloadedCmd), 1)
		assertEquals(preloadedSnap.closeCount, 1)
	}

	test("startLogCompaction cancelled by GracefullyReleased during async takeSnapshot closes unadopted snapshot") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")), logCompactionThreshold = 2, retentionAfterSnapshot = 1)
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val snapCaptor = h.sequencer.Captor[SnapshotByteSource]()
		h.nextTakeSnapshotCapture = Maybe(snapCaptor)

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		val c2 = new TrackedCommand("c2")
		val c3 = new TrackedCommand("c3")
		val c4 = new TrackedCommand("c4")
		h.captureResult(
			h.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray(ec, CommandRecord(term(1), c2), CommandRecord(term(1), c3), CommandRecord(term(1), c4)), 4L, term(1))
		).get

		// Compaction has invoked takeSnapshot() and is suspended on snapCaptor; quiesce releases the workspace first.
		h.captureResult(h.participant.quiesce()).get
		assertEquals(h.releasedWorkspaceCount, 1)
		assertEquals(h.discardCountOf(c2), 1)
		assertEquals(h.discardCountOf(c3), 1)
		assertEquals(h.discardCountOf(c4), 1)

		val compactionSnap = new h.TrackingSnapshotSource("compaction-cancelled")
		h.runOnSequencer {
			snapCaptor.captureSync(compactionSnap)
		}
		assertEquals(compactionSnap.closeCount, 1, "Unadopted snapshot from cancelled compaction must be closed instead of leaked")
	}

	test("synchronously failed Captures returned by Storage.save, Storage.load, and StateMachine.recoverIndexOfLastAppliedCommand quiesce cleanly without resource leaks") {
		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))

		// 1. Storage.save returns a synchronously failed Capture during onInstallSnapshot while applyClientCommand is borrowing c2 and priorSnap is in workspace.
		val h0 = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h0.onHowAreYouRpc = (_, _) => h0.sequencer.Failed(new RuntimeException("offline"))
		h0.boot()

		val priorSnap = new h0.TrackingSnapshotSource("prior-snap")
		val c2 = new TrackedCommand("c2-borrowed")
		h0.autoCompleteApply = false
		val setupRes = h0.captureResult(
			h0.inboundPort.onInstallSnapshot("n1", term(1), SnapshotData(5L, term(1), ec, 1L, priorSnap), IArray(CommandRecord(term(1), c2)), 6L, term(1))
		).get
		assert(setupRes.isInstanceOf[AppendResult_Accepted])
		assertEquals(h0.pendingApplyCaptors.size, 1)
		assertEquals(priorSnap.closeCount, 0)

		val adoptedSnap = new h0.TrackingSnapshotSource("adopted-snap")
		val tailCmd = new TrackedCommand("adopted-tail")
		h0.nextSaveCapture = Maybe(h0.sequencer.Failed(new RuntimeException("sync save failure")))
		val installOutcome = h0.captureResult(
			h0.inboundPort.onInstallSnapshot("n1", term(2), SnapshotData(10L, term(2), ec, 1L, adoptedSnap), IArray(CommandRecord(term(2), tailCmd)), 10L, term(2))
		)
		assert(installOutcome.isFailure, s"Expected onInstallSnapshot failure on synchronously failed save Capture, got $installOutcome")
		assertEquals(h0.participant.getRoleOrdinal, QUIESCED, "coordinatingStorage.save must quiesce participant on synchronously failed save Capture")
		assertEquals(priorSnap.closeCount, 1, "Displaced prior snapshot must close once after save settlement failure")
		assertEquals(h0.releasedWorkspaceCount, 0, "Workspace.release must stay deferred until active applyClientCommand borrow settles")
		assertEquals(adoptedSnap.closeCount, 0)
		assertEquals(h0.discardCountOf(c2), 0)

		// Finish active applyClientCommand -> DecoupledApplierRun discards borrowed c2 and unblocks deferred Workspace.release().
		h0.runOnSequencer {
			h0.pendingApplyCaptors.head._3.captureSync("ok-c2")
		}
		assertEquals(h0.releasedWorkspaceCount, 1)
		assertEquals(h0.discardCountOf(c2), 1)
		assertEquals(adoptedSnap.closeCount, 1)
		assertEquals(h0.discardCountOf(tailCmd), 1)

		val followUp0 = h0.captureResult(
			h0.inboundPort.onAppendRecords("n1", term(2), 10L, term(2), IArray.empty, 10L, term(2))
		).get
		followUp0 match {
			case rejected: AppendResult_Rejected => assertEquals(rejected.roleOrdinal, QUIESCED)
			case other => fail(s"Expected QUIESCED rejection after synchronously failed save Capture, got $other")
		}

		// 2. Storage.load returns a synchronously failed Capture during Starting.handleEnter -> quiesces without hanging queued requests.
		val h1 = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		h1.nextLoadCapture = Maybe(h1.sequencer.Failed(new RuntimeException("sync load failure")))
		h1.boot()
		assertEquals(h1.participant.getRoleOrdinal, QUIESCED)
		assertEquals(h1.releasedWorkspaceCount, 0)

		val followUp1 = h1.captureResult(
			h1.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray.empty, 0L, PRE_INIT)
		).get
		followUp1 match {
			case rejected: AppendResult_Rejected => assertEquals(rejected.roleOrdinal, QUIESCED)
			case other => fail(s"Expected QUIESCED rejection after synchronously failed load Capture, got $other")
		}

		// 3. StateMachine.recoverIndexOfLastAppliedCommand returns a synchronously failed Capture after Storage.load -> releases loaded workspace and quiesces.
		val h2 = new ParticipantHarness("n2", Maybe(Set("n1", "n2")))
		val preloadedSnap = new h2.TrackingSnapshotSource("preloaded-snap")
		val preloadedCmd = new TrackedCommand("preloaded-cmd")
		h2.workspace.resetLog(SnapshotData(1L, term(1), ec, 1L, preloadedSnap), IArray(CommandRecord(term(1), preloadedCmd)))
		h2.nextRecoverCapture = Maybe(h2.sequencer.Failed(new RuntimeException("sync recover failure")))
		h2.boot()
		assertEquals(h2.participant.getRoleOrdinal, QUIESCED)
		assertEquals(h2.releasedWorkspaceCount, 1)
		assertEquals(preloadedSnap.closeCount, 1)
		assertEquals(h2.discardCountOf(preloadedCmd), 1)

		val followUp2 = h2.captureResult(
			h2.inboundPort.onAppendRecords("n1", term(1), 0L, PRE_INIT, IArray.empty, 0L, PRE_INIT)
		).get
		followUp2 match {
			case rejected: AppendResult_Rejected => assertEquals(rejected.roleOrdinal, QUIESCED)
			case other => fail(s"Expected QUIESCED rejection after synchronously failed recover Capture, got $other")
		}
	}

	test("LogCompactionRun re-evaluates determineCompactionRetention after CausalFence anchor and skips redundant takeSnapshot") {
		val h = new ParticipantHarness("n2", Maybe(Set("n1", "n2")), logCompactionThreshold = 2, retentionAfterSnapshot = 0)
		h.onHowAreYouRpc = (_, _) => h.sequencer.Failed(new RuntimeException("offline"))
		h.boot()

		val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("n1", "n2"), Set("n1", "n2"))
		var allowCompaction = true
		h.customCompactionPolicy = Maybe(_ => if allowCompaction then 0 else ConsensusStorageCdm.NoCompaction)

		// Enqueue onAppendRecords without walking so LogCompactionRun is queued on sequencer after the apply turn completes.
		var appendOutcome: Try[AppendResult] = null
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onAppendRecords(
				"n1",
				term(1),
				0L,
				PRE_INIT,
				IArray(ec, CommandRecord(term(1), new TrackedCommand("c2")), CommandRecord(term(1), new TrackedCommand("c3"))),
				3L,
				term(1)
			).subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
				override def onSuccess(r: AppendResult): Unit = appendOutcome = Success(r)
				override def onError(e: Throwable): Unit = appendOutcome = scala.util.Failure(e)
			})
		}

		// Execute strictly the first sequencer turn (which applies commands and schedules startLogCompaction), then flip policy to NoCompaction before LogCompactionRun.start() runs.
		h.sequencer.step()
		assert(appendOutcome != null && appendOutcome.isSuccess, s"Expected onAppendRecords success, got $appendOutcome")
		allowCompaction = false
		h.sequencer.walk()

		assertEquals(h.takeSnapshotCallCount, 0, "LogCompactionRun.start() must re-evaluate determineCompactionRetention after CausalFence anchoring and skip takeSnapshot()")

		// Re-test with an intervening onInstallSnapshot already queued ahead of the deferred LogCompactionRun.start() turn.
		allowCompaction = true
		val c4 = new TrackedCommand("c4")
		val supersedingSnap = new h.TrackingSnapshotSource("superseding-snap")
		var installOutcome: Try[AppendResult] = null
		// Turn 1: appends c4, applies it, triggers maybeStartLogCompaction, and enqueues LogCompactionRun.start() as Turn 3.
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onAppendRecords("n1", term(1), 3L, term(1), IArray(CommandRecord(term(1), c4)), 4L, term(1))
				.subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
					override def onSuccess(r: AppendResult): Unit = ()
					override def onError(e: Throwable): Unit = ()
				})
		}
		// Turn 2: runs ahead of Turn 3 (LogCompactionRun.start()) and advances logBufferOffset to 11L.
		h.sequencer.executeSequentially { () =>
			h.inboundPort.onInstallSnapshot("n1", term(2), SnapshotData(10L, term(2), ec, 1L, supersedingSnap), IArray.empty, 10L, term(2))
				.subscribeSync(new h.sequencer.MonoObserver[AppendResult] {
					override def onSuccess(r: AppendResult): Unit = installOutcome = Success(r)
					override def onError(e: Throwable): Unit = installOutcome = scala.util.Failure(e)
				})
		}
		h.sequencer.walk()

		assert(installOutcome != null && installOutcome.isSuccess, s"Expected onInstallSnapshot success, got $installOutcome")
		assertEquals(h.takeSnapshotCallCount, 0, "LogCompactionRun.start() must skip takeSnapshot() when a superseding snapshot already passed the target index")
		assertEquals(h.workspace.logBufferOffset, 11L)
		h.captureResult(h.participant.quiesce()).get
	}
}
