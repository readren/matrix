package readren.consensus
package env

import protocol.*

import readren.common.{BufferByteSource, ByteSource, Maybe}
import readren.consensus.{ConsensusParticipantSdm, TestClientCommand}
import readren.sequencer.Doer

import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.compiletime.uninitialized
import scala.util.Try

/** A single simulated consensus participant node managed by [[ConsensusEnvironment]].
 *
 * Implements [[ConsensusParticipantSdm]] by binding a deterministic single-threaded [[StepDoer]] alongside simulated host bridges for state machine execution ([[TestStateMachine]]), in-memory workspace persistence ([[TestWorkspace]] and [[TestStorage]]), point-to-point transport ([[TestClusterBridge]]), and oracle notification hooks ([[notificationListener]]).
 * @param myId unique identifier of this node.
 * @param initialParticipants seed voting participants configured at cluster creation.
 * @param env the owning [[ConsensusEnvironment]]. */
class EnvironmentNode(
	val myId: NodeId,
	val initialParticipants: ListSet[NodeId],
	val env: ConsensusEnvironment
) extends ConsensusParticipantSdm { thisNode =>

	override type ParticipantId = NodeId
	override type ClientCommand = TestClientCommand
	override type StateMachineResponse = Int
	override type ClientId = String
	override type WS = TestWorkspace

	/** [[ByteSource]] wrapper tracking snapshot lifecycle and reporting first disposal back to the owning [[EnvironmentNode]]. */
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
	private[env] def registerLiveCommand(command: TestClientCommand): Unit = {
		liveCommands.put(command, java.lang.Boolean.TRUE)
	}

	/** Registers a live [[TrackedSnapshotByteSource]] owned by this node's active runtime or workspace. */
	private[env] def registerLiveSnapshot(snapshot: TrackedSnapshotByteSource): Unit = {
		liveSnapshots.put(snapshot, java.lang.Boolean.TRUE)
	}

	/** Discards all in-memory tracked resource handles when a node crashes abruptly. */
	private[env] def clearInMemoryResourceTrackingOnCrash(): Unit = {
		liveCommands.clear()
		discardedCommands.clear()
		liveSnapshots.clear()
	}

	/** Returns the count of live un-discarded [[TestClientCommand]] instances currently attributed to this node. */
	def liveCommandsCount: Int = liveCommands.size()

	/** Returns the count of live unclosed [[TrackedSnapshotByteSource]] instances currently attributed to this node. */
	def liveSnapshotsCount: Int = liveSnapshots.size()

	/** Verifies that this node has zero leaked in-memory commands or unclosed snapshot sources. */
	def assertNoResourceLeaks(): Unit = {
		if liveCommands.size() > 0 || liveSnapshots.size() > 0 then {
			throw new AssertionError(s"Node $myId leaked resources: liveCommands=${liveCommands.size()}, liveSnapshots=${liveSnapshots.size()}")
		}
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

	override val maxInFlightAppendsPerPeer: Int = env.maxInFlightAppendsPerPeer
	override val logCompactionThreshold: Int = env.logCompactionThreshold
	override val MAX_PERMIT_QUIESCENCE_RETRIES: Int = env.maxPermitQuiescenceRetries
	override val MAX_RECURSION_DEPTH: Int = env.nodeMaxRecursionDepth

	override def retiringParticipantMaxRetriesUnderEmptyElectorate: Int = env.retiringParticipantMaxRetries

	override def logRetentionAfterSnapshot: Int = env.logRetentionAfterSnapshot

	/** Deterministic single-threaded sequencer driving all state mutations on this node. */
	val stepDoer: StepDoer = new StepDoer(s"doer-$myId")
	override val sequencer: Doer = stepDoer

	/** True when this node should dismantle its [[ConsensusParticipant]] instance upon entering [[QUIESCED]]. */
	var dismantleOnQuiesced: Boolean = true

	/** True when this node is currently crashed, unstarted, or dismantled after quiescence. */
	var isDown: Boolean = true
	private var _participant: ConsensusParticipant = null
	private var crashGeneration: Int = 0

	/** Simulates an abrupt node crash by advancing [[crashGeneration]], dismantling volatile runtime state, discarding queued tasks, and clearing in-memory resource tracking. */
	private[env] def crash(): Unit = {
		crashGeneration += 1
		isDown = true
		_participant = null
		clusterBridge.removeBound()
		stepDoer.forgetPendingTasks()
		clearInMemoryResourceTrackingOnCrash()
	}

	/** The active [[ConsensusParticipant]] instance running on this node, or `null` if uninitialized or released. */
	inline def participant: ConsensusParticipant = _participant

	/** Returns the causally consistent [[RoleDiagnostic]] snapshot of the active participant role, or [[None]] if the node is down. */
	def inspectRole: Option[RoleDiagnostic] = {
		if isDown || _participant == null then None
		else Some(_participant.inspectRole)
	}

	/** Term threshold below which [[TestStorage.save]] completes synchronously; saves at or above this term are queued in [[SimulatedStorageSubsystem]]. */
	var autoSucceedUntilTerm: Term = Int.MaxValue.asInstanceOf[Term]

	/** Record index threshold up to which [[TestStorage.save]] completes synchronously; saves exceeding this index are queued in [[SimulatedStorageSubsystem]]. */
	var autoSucceedUntilRecordIndex: RecordIndex = Long.MaxValue

	/** Simulated state machine instance for this node. */
	val machine: TestStateMachine = new TestStateMachine()

	/** Simulated storage provider for this node. */
	val storage: TestStorage = new TestStorage()

	/** Simulated cluster transport bridge for this node. */
	val clusterBridge: TestClusterBridge = new TestClusterBridge()

	/** Instantiates and starts a [[ConsensusParticipant]] on this node if it is not currently running or if it has quiesced.
	 *
	 * Seed nodes (members of [[initialParticipants]]) receive the initial seed list on construction, whereas non-seed nodes start with [[Maybe.empty]] to exercise the joining learner flow. */
	def startIfNotRunning(): Unit = {
		stepDoer.executeSequentially(() => {
			if _participant == null || _participant.getRoleOrdinal == QUIESCED then {
				val maybeSeeds = if initialParticipants.contains(myId) then Maybe(initialParticipants) else Maybe.empty
				_participant = new ConsensusParticipant(
					clusterBridge,
					storage,
					machine,
					maybeSeeds,
					List(notificationListener)
				)
				isDown = false
			}
		})
		if !stepDoer.isInSequence then stepDoer.walk()
	}

	/** Permanently dismantles the active [[ConsensusParticipant]] instance and marks this node as down. */
	def release(): Unit = {
		stepDoer.executeSequentially(() => {
			_participant = null
			isDown = true
			env.controlPlane.onNodeQuiesced(myId)
		})
		if !stepDoer.isInSequence then stepDoer.walk()
	}

	/** In-memory [[StateMachine]] implementation tracking applied command watermarks and reporting command applications to [[ConsensusOracle]]. */
	class TestStateMachine extends StateMachine {
		/** Highest client command serial number applied by this state machine. */
		var highestAppliedCommandSerial: Int = 0

		/** Highest log [[RecordIndex]] applied by this state machine. */
		var highestAppliedCommandIndex: RecordIndex = 0

		override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] = {
			sequencer.checkWithin()
			assert(!discardedCommands.containsKey(command), s"Node $myId applied an already-discarded command $command at index $index")
			if index > highestAppliedCommandIndex then highestAppliedCommandIndex = index
			if command.serial > highestAppliedCommandSerial then highestAppliedCommandSerial = command.serial
			env.oracle.onCommandApplied(thisNode, command, index)
			sequencer.Keeper(command.serial)
		}

		override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
			sequencer.checkWithin()
			if env.remembersLastAppliedCommandIndex then sequencer.Keeper(highestAppliedCommandIndex)
			else {
				highestAppliedCommandSerial = 0
				highestAppliedCommandIndex = 0
				sequencer.Keeper(0)
			}
		}

		override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
			sequencer.checkWithin()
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

	/** In-memory [[Workspace]] implementation backing [[TestStorage]] and notifying [[ConsensusOracle]] upon suffix truncation. */
	class TestWorkspace extends Workspace {
		/** Current consensus term stored in this workspace. */
		var currentTerm: Term = PRE_INIT

		/** Candidate voted for in [[currentTerm]], or [[Maybe.empty]] if none. */
		var _votedFor: Maybe[ParticipantId] = Maybe.empty

		/** Contiguous in-memory log buffer starting at [[_logBufferOffset]]. */
		val logBuffer: mutable.ArrayBuffer[Record] = mutable.ArrayBuffer.empty

		/** Log index of the first entry in [[logBuffer]] (base 1). */
		var _logBufferOffset: RecordIndex = 1

		/** Most recent compaction or installed snapshot stored in this workspace. */
		var maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

		/** Invokes [[discardClientCommand]] for each unique evicted [[CommandRecord.command]] not aliased in `retained`. */
		private def discardEvicted(evicted: IterableOnce[Record], retained: collection.Seq[Record]): Unit = {
			val evictedSeen = new java.util.IdentityHashMap[ClientCommand, java.lang.Boolean]()
			evicted.iterator.foreach {
				case commandRecord: CommandRecord[ClientCommand] @unchecked =>
					if !evictedSeen.containsKey(commandRecord.command) then {
						evictedSeen.put(commandRecord.command, java.lang.Boolean.TRUE)
						val stillRetained = retained.exists {
							case retainedRecord: CommandRecord[ClientCommand] @unchecked => retainedRecord.command eq commandRecord.command
							case _ => false
						}
						if !stillRetained then discardClientCommand(commandRecord.command)
					}
				case _ => ()
			}
		}

		override def getCurrentTerm: Term = currentTerm

		override def setCurrentTerm(term: Term): Unit = {
			if term != currentTerm then _votedFor = Maybe.empty
			currentTerm = term
		}

		override def getVotedFor: Maybe[ParticipantId] = _votedFor

		override def setVotedFor(votedFor: Maybe[ParticipantId]): Unit = {
			_votedFor = votedFor
		}

		override def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
			currentTerm = term
			_votedFor = votedFor
		}

		override def logBufferOffset: RecordIndex = _logBufferOffset

		override def firstEmptyRecordIndex: RecordIndex = _logBufferOffset + logBuffer.size

		override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = maybeLatestSnapshot

		override def getRecordAt(index: RecordIndex): Record = {
			logBuffer((index - _logBufferOffset).toInt)
		}

		override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
			val fromIdx = (from - _logBufferOffset).toInt
			val untilIdx = (until - _logBufferOffset).toInt
			val len = untilIdx - fromIdx
			if len <= 0 then IArray.empty
			else {
				val arr = new Array[Record](len)
				Array.copy(logBuffer.toArray, fromIdx, arr, 0, len)
				IArray.unsafeFromArray(arr)
			}
		}

		override def appendRecord(record: Record): Unit = {
			logBuffer.addOne(record)
		}

		override def truncateSuffix(fromIndex: RecordIndex): Unit = {
			val writeIndex = (fromIndex - _logBufferOffset).toInt
			if writeIndex < logBuffer.size then {
				val firstRemoved = logBuffer(writeIndex)
				env.oracle.onLogTruncated(thisNode, fromIndex, firstRemoved)
				val retained = logBuffer.slice(0, writeIndex)
				val evicted = logBuffer.slice(writeIndex, logBuffer.size)
				logBuffer.takeInPlace(writeIndex)
				discardEvicted(evicted, retained)
			}
		}

		override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record]): Unit = {
			val evicted = logBuffer.toArray
			logBuffer.clear()
			logBuffer.addAll(tailRecords)
			discardEvicted(evicted, tailRecords)
			maybeLatestSnapshot.foreach { old =>
				if old.stateMachineSnapshot ne snapshot.stateMachineSnapshot then old.stateMachineSnapshot.close()
			}
			maybeLatestSnapshot = Maybe(snapshot)
			_logBufferOffset = snapshot.lastIncludedRecordIndex + 1
		}

		override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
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
			maybeLatestSnapshot.foreach { old =>
				if old.stateMachineSnapshot ne snapshot.stateMachineSnapshot then old.stateMachineSnapshot.close()
			}
			maybeLatestSnapshot = Maybe(snapshot)
		}

		override def release(): sequencer.Capture[Unit] = {
			val remaining = logBuffer.toArray
			logBuffer.clear()
			discardEvicted(remaining, Array.empty[Record])
			maybeLatestSnapshot.foreach(_.stateMachineSnapshot.close())
			maybeLatestSnapshot = Maybe.empty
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

	/** Simulated [[Storage]] implementation supporting both synchronous auto-succeed writes and deferred persistence queueing via [[SimulatedStorageSubsystem]]. */
	class TestStorage extends Storage {
		/** Durable snapshot of the most recently completed workspace save. */
		var savedMemory: TestWorkspace = new TestWorkspace()

		override def load: sequencer.Capture[TestWorkspace] = {
			sequencer.checkWithin()
			sequencer.Keeper(savedMemory.deepCopy(registerInNodeTracker = true))
		}

		override def save(workspace: TestWorkspace): sequencer.Capture[Unit] = {
			sequencer.checkWithin()
			val exceedsThreshold = workspace.getCurrentTerm >= autoSucceedUntilTerm || workspace.firstEmptyRecordIndex > autoSucceedUntilRecordIndex
			if !exceedsThreshold then {
				savedMemory = workspace.deepCopy(registerInNodeTracker = false)
				env.oracle.onStorageSaved(thisNode)
				sequencer.Capture_ready(Doer.successUnit)
			} else {
				val opId = env.storage.nextStorageOpId()
				val gen = crashGeneration
				val captor = sequencer.Captor[Unit]()
				val pending = PendingPersistence(
					opId = opId,
					nodeId = myId,
					term = workspace.getCurrentTerm,
					logBufferOffset = workspace.logBufferOffset,
					firstEmptyRecordIndex = workspace.firstEmptyRecordIndex,
					records = workspace.getRecordsBetween(workspace.logBufferOffset, workspace.firstEmptyRecordIndex),
					snapshot = workspace.latestSnapshot,
					completeOp = () => {
						if crashGeneration == gen then {
							savedMemory = workspace.deepCopy(registerInNodeTracker = false)
							env.oracle.onStorageSaved(thisNode)
							stepDoer.executeSequentially(() => {
								if crashGeneration == gen then captor.captureSync(())
							})
						}
					},
					failOp = err => {
						if crashGeneration == gen then {
							stepDoer.executeSequentially(() => {
								if crashGeneration == gen then captor.trapSync(err)
							})
						}
					}
				)
				env.storage.registerPendingPersistence(pending)
				captor
			}
		}
	}

	/** Simulated [[ClusterBridge]] host bridge routing outbound RPCs into [[SimulatedNetwork]] and timer requests into [[VirtualClock]]. */
	class TestClusterBridge extends ClusterBridge {
		override val boundParticipantId: ParticipantId = myId

		/** Inbound protocol port bound by the active [[ConsensusParticipant]]. */
		var boundParticipantInboundPort: ParticipantInboundPort = uninitialized

		/** Memorized set of other cluster nodes currently known by the cluster tier to be up and intended for consensus.
		 *
		 * Initialized to [[initialParticipants]] (excluding `myId`), updated locally via [[onActiveElectorateChanged]] when the bound [[ConsensusParticipant]] activates a configuration, or updated administratively via [[updateProbableParticipants]]. */
		private var memorizedOtherProbableParticipants: ListSet[ParticipantId] = ListSet.from(initialParticipants - myId)

		override def getOtherProbableParticipants: ListSet[ParticipantId] = memorizedOtherProbableParticipants

		/** Administrative update handler invoked by the control plane (Tier 2) to inform this cluster bridge of updated probable consensus participants.
		 *
		 * This method must be invoked within this node's [[stepDoer]]. In a production deployment, this update would be delivered by the cluster management daemon over a local control socket or actor mailbox without traversing the consensus network. */
		def updateProbableParticipants(probableParticipants: Set[ParticipantId]): Unit = {
			sequencer.checkWithin()
			memorizedOtherProbableParticipants = ListSet.from(probableParticipants - myId)
		}

		override def setBound(participantInboundPort: ParticipantInboundPort): Unit = {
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

		override def removeBound(): Unit = {
			this.boundParticipantInboundPort = null
		}

		override def onActiveElectorateChanged(change: ElectorateChange[ParticipantId], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
			sequencer.checkWithin()
			memorizedOtherProbableParticipants = (memorizedOtherProbableParticipants ++ change.newParticipants ++ change.oldParticipants) - myId
		}

		override def onQuiesced(motive: Try[String]): Unit = {
			if dismantleOnQuiesced then thisNode.release()
			else stepDoer.executeSequentially(() => env.controlPlane.onNodeQuiesced(myId))
		}

		override def requestWakeUp(reason: WakeUpReason, wakeupsDone: Int, callback: () => Unit): WakeUpToken = {
			env.clock.registerWakeUp(thisNode, reason, wakeupsDone, callback)
		}

		extension (destinationId: ParticipantId) {
			override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
				sequencer.checkWithin()
				val gen = crashGeneration
				val captor = sequencer.Captor[StateInfo]()
				val req = RequestPacket(
					id = env.network.nextPacketId(),
					source = myId,
					destination = destinationId,
					departureTime = env.clock.currentVirtualTime,
					rpc = ConsensusRpc.HowAreYou(inquirerInfo),
					completeCaller = res => stepDoer.executeSequentially(() => {
						if crashGeneration == gen then res.fold(e => captor.trapSync(e), v => captor.captureSync(v.asInstanceOf[StateInfo]))
					})
				)
				env.network.enqueuePacket(req)
				captor
			}

			override def requestBallot(inquirerId: ParticipantId, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
				sequencer.checkWithin()
				val gen = crashGeneration
				val captor = sequencer.Captor[Ballot]()
				val req = RequestPacket(
					id = env.network.nextPacketId(),
					source = myId,
					destination = destinationId,
					departureTime = env.clock.currentVirtualTime,
					rpc = ConsensusRpc.RequestBallot(inquirerId, inquirerInfo),
					completeCaller = res => stepDoer.executeSequentially(() => {
						if crashGeneration == gen then res.fold(e => captor.trapSync(e), v => captor.captureSync(v.asInstanceOf[Ballot]))
					})
				)
				env.network.enqueuePacket(req)
				captor
			}

			override def appendRecords(inquirerTerm: Term, prevLogIndex: RecordIndex, prevRecordTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
				sequencer.checkWithin()
				val gen = crashGeneration
				val captor = sequencer.Captor[AppendResult]()
				val req = RequestPacket(
					id = env.network.nextPacketId(),
					source = myId,
					destination = destinationId,
					departureTime = env.clock.currentVirtualTime,
					rpc = ConsensusRpc.AppendRecords(inquirerTerm, prevLogIndex, prevRecordTerm, batch, leaderCommit, termAtLeaderCommit),
					completeCaller = res => stepDoer.executeSequentially(() => {
						if crashGeneration == gen then res.fold(e => captor.trapSync(e), v => captor.captureSync(v.asInstanceOf[AppendResult]))
					})
				)
				env.network.enqueuePacket(req)
				captor
			}

			override def installSnapshot(inquirerTerm: Term, snapshot: SnapshotData[ParticipantId], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
				sequencer.checkWithin()
				val gen = crashGeneration
				val captor = sequencer.Captor[AppendResult]()
				val req = RequestPacket(
					id = env.network.nextPacketId(),
					source = myId,
					destination = destinationId,
					departureTime = env.clock.currentVirtualTime,
					rpc = ConsensusRpc.InstallSnapshot(inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit),
					completeCaller = res => stepDoer.executeSequentially(() => {
						if crashGeneration == gen then res.fold(e => captor.trapSync(e), v => captor.captureSync(v.asInstanceOf[AppendResult]))
					})
				)
				env.network.enqueuePacket(req)
				captor
			}

			override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				val gen = crashGeneration
				val captor = sequencer.Captor[Unit]()
				val req = RequestPacket(
					id = env.network.nextPacketId(),
					source = myId,
					destination = destinationId,
					departureTime = env.clock.currentVirtualTime,
					rpc = ConsensusRpc.PermitQuiescence(indexOfGrantedSec),
					completeCaller = res => stepDoer.executeSequentially(() => {
						if crashGeneration == gen then res.fold(e => captor.trapSync(e), _ => captor.captureSync(()))
					})
				)
				env.network.enqueuePacket(req)
				captor
			}
		}
	}

	/** Internal [[NotificationListener]] forwarding leadership elections and commit watermark advancements to [[ConsensusOracle]]. */
	object notificationListener extends NotificationListener {
		override def onStarting(previous: RoleOrdinal): Unit = ()

		override def onStarted(previous: RoleOrdinal, term: Term, initialElectorateChange: ElectorateChange[ParticipantId], isSeed: Boolean): Unit = ()

		override def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit = ()

		override def onJoining(previous: RoleOrdinal): Unit = ()

		override def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit = ()

		override def onBecameCandidate(previous: RoleOrdinal, term: Term): Unit = ()

		override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit = ()

		override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = {
			env.oracle.onBecameLeader(thisNode, term)
		}

		override def onAbdicating(term: Term): Unit = ()

		override def onRetiring(previous: RoleOrdinal, term: Term): Unit = ()

		override def onRoleLeft(left: RoleOrdinal, term: Term): Unit = ()

		override def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit = {
			env.oracle.onCommitIndexChanged(thisNode, previous, current, as, at)
		}

		override def onCommandApplied(appliedCommandIndex: RecordIndex, appliedCommandTerm: Term): Unit = ()

		override def onActiveElectorateChanged(currentRole: RoleOrdinal, currentTerm: Term, electorateChangeIndex: RecordIndex, electorateChange: ElectorateChange[ParticipantId]): Unit = ()
	}
}
