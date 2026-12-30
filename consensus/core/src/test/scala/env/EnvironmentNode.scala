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
		private var _closeCount: Int = 0

		/** Number of times [[close]] has been invoked on this snapshot source. */
		def closeCount: Int = _closeCount

		private val delegate = new BufferByteSource(java.nio.ByteBuffer.wrap(rawBytes))
		override val size: Long = delegate.size
		override def openAsyncReader(): ByteSource.AsyncReader = delegate.openAsyncReader()
		override def openChannel(): java.nio.channels.ReadableByteChannel = delegate.openChannel()
		override def transferTo(target: java.nio.channels.WritableByteChannel): Long = delegate.transferTo(target)
		override def close(): Unit = {
			_closeCount += 1
			if _closeCount == 1 then onClose(this)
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
	override val MAX_PERMIT_QUIESCENCE_RETRIES: Int = env.maxPermitQuiescenceRetries
	override val MAX_RECURSION_DEPTH: Int = env.nodeMaxRecursionDepth

	override def retiringParticipantMaxRetriesUnderEmptyElectorate: Int = env.retiringParticipantMaxRetries

	/** Deterministic single-threaded sequencer driving all state mutations on this node. */
	val stepDoer: StepDoer = new StepDoer(s"doer-$myId")
	override val sequencer: Doer = stepDoer

	// Mutated inside package env by ConsensusEnvironment.updateDynamicSettings; read during onQuiesced to choose dismantle vs. retained QUIESCED mode.
	private[env] var _dismantleOnQuiesced: Boolean = true

	/** True when this node should dismantle its [[ConsensusParticipant]] instance upon entering [[QUIESCED]]. */
	def dismantleOnQuiesced: Boolean = _dismantleOnQuiesced

	// Shared lifecycle flag mutated by crash(), startIfNotRunning(), restart(), and release().
	private var _isDown: Boolean = true

	/** True when this node is currently crashed, unstarted, or dismantled after quiescence. */
	def isDown: Boolean = _isDown

	private var _participant: ConsensusParticipant = null
	private var crashGeneration: Int = 0

	/** Simulates an abrupt node crash by advancing [[crashGeneration]], dismantling volatile runtime state, discarding queued tasks, and clearing in-memory resource tracking. */
	private[env] def crash(): Unit = {
		crashGeneration += 1
		_isDown = true
		_participant = null
		clusterBridge.removeBound()
		stepDoer.forgetPendingTasks()
		clearInMemoryResourceTrackingOnCrash()
		env.oracle.clearPendingLogTruncations(myId)
		storage.resetPendingAsyncSaveSettlements()
	}

	/** Marks this node available and starts its [[ConsensusParticipant]] from durable storage. */
	private[env] def restart(): Unit = {
		_isDown = false
		startIfNotRunning()
	}

	/** The active [[ConsensusParticipant]] instance running on this node, or `null` if uninitialized or released. */
	inline def participant: ConsensusParticipant = _participant

	/** Returns the causally consistent [[RoleDiagnostic]] snapshot of the active participant role, or [[None]] if the node is down. */
	def inspectRole: Option[RoleDiagnostic] = {
		if _isDown || _participant == null then None
		else Some(_participant.inspectRole)
	}

	// Mutated inside package env by ConsensusEnvironment.updateDynamicSettings and SimulatedStorageSubsystem.toggleStorageAutoSucceed.
	private[env] var _autoSucceedUntilTerm: Term = Int.MaxValue.asInstanceOf[Term]

	/** Term threshold below which [[TestStorage.save]] completes synchronously; saves at or above this term are queued in [[SimulatedStorageSubsystem]]. */
	def autoSucceedUntilTerm: Term = _autoSucceedUntilTerm

	// Mutated inside package env by ConsensusEnvironment.updateDynamicSettings and SimulatedStorageSubsystem.toggleStorageAutoSucceed.
	private[env] var _autoSucceedUntilRecordIndex: RecordIndex = Long.MaxValue

	/** Record index threshold up to which [[TestStorage.save]] completes synchronously; saves exceeding this index are queued in [[SimulatedStorageSubsystem]]. */
	def autoSucceedUntilRecordIndex: RecordIndex = _autoSucceedUntilRecordIndex

	/** Enqueues a deferred [[TestStateMachine]] operation into [[SimulatedStateMachineSubsystem]] and completes or fails its [[StepDoer.Captor]] only while the current [[crashGeneration]] matches.\
	 * @param kind the [[StateMachineOperationKind]] classifying the suspended operation.
	 * @param body synchronous state-machine execution thunk run inside [[stepDoer]] when completed. */
	private def queueAsyncStateMachineOp[A](kind: StateMachineOperationKind)(body: () => A): sequencer.Capture[A] = {
		val opId = env.stateMachine.nextOperationId()
		// Capture shared crashGeneration (also incremented by crash()) so stale completions/failures cannot affect a restarted participant.
		val gen = crashGeneration
		val captor = sequencer.Captor[A]()
		val pending = PendingStateMachineOperation(
			opId = opId,
			nodeId = myId,
			kind = kind,
			completeOp = () => {
				// completeOp runs outside stepDoer; avoid scheduling dead work if a crash already occurred.
				if crashGeneration == gen then {
					stepDoer.executeSequentially(() => {
						// Re-check crashGeneration inside stepDoer because crash() may interleave between enqueue and execution.
						if crashGeneration == gen then {
							try captor.captureSync(body())
							catch { case err: Throwable => captor.trapSync(err) }
						}
					})
				}
			},
			failOp = err => {
				// failOp runs outside stepDoer; skip scheduling if a crash already invalidated this generation.
				if crashGeneration == gen then {
					stepDoer.executeSequentially(() => {
						// Re-check crashGeneration on stepDoer before failing the captor.
						if crashGeneration == gen then captor.trapSync(err)
					})
				}
			}
		)
		env.stateMachine.registerPendingOperation(pending)
		captor
	}

	/** Enqueues a deferred [[TestStorage.load]] or [[TestWorkspace.release]] lifecycle operation into [[SimulatedStorageSubsystem]] with generation-guarded completion.\
	 * @param kind the [[StorageLifecycleOperationKind]] (`Load` or `Release`) classifying the suspended operation.
	 * @param body synchronous storage lifecycle thunk run inside [[stepDoer]] when completed. */
	private def queueAsyncStorageLifecycleOp[A](kind: StorageLifecycleOperationKind)(body: () => A): sequencer.Capture[A] = {
		val opId = env.storage.nextStorageOpId()
		// Capture shared crashGeneration (also incremented by crash()) so stale completions/failures cannot affect a restarted participant.
		val gen = crashGeneration
		val captor = sequencer.Captor[A]()
		val pending = PendingStorageLifecycleOperation(
			opId = opId,
			nodeId = myId,
			kind = kind,
			completeOp = () => {
				// completeOp runs outside stepDoer; skip scheduling if a crash already invalidated this generation.
				if crashGeneration == gen then {
					stepDoer.executeSequentially(() => {
						// Re-check crashGeneration inside stepDoer because crash() may interleave between enqueue and execution.
						if crashGeneration == gen then {
							try captor.captureSync(body())
							catch { case err: Throwable => captor.trapSync(err) }
						}
					})
				}
			},
			failOp = err => {
				// failOp runs outside stepDoer; skip scheduling if a crash already occurred.
				if crashGeneration == gen then {
					stepDoer.executeSequentially(() => {
						// Re-check crashGeneration on stepDoer before failing the captor.
						if crashGeneration == gen then captor.trapSync(err)
					})
				}
			}
		)
		env.storage.registerPendingLifecycleOperation(pending)
		captor
	}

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
				_isDown = false
			}
		})
		if !stepDoer.isInSequence then stepDoer.walk()
	}

	/** Permanently dismantles the active [[ConsensusParticipant]] instance and marks this node as down. */
	def release(): Unit = {
		stepDoer.executeSequentially(() => {
			_participant = null
			_isDown = true
			env.controlPlane.onNodeQuiesced(myId)
		})
		if !stepDoer.isInSequence then stepDoer.walk()
	}

	/** In-memory [[StateMachine]] implementation tracking applied command watermarks and reporting command applications to [[ConsensusOracle]]. */
	class TestStateMachine extends StateMachine {
		// Shared mutable watermarks mutated by applyClientCommand, recoverIndexOfLastAppliedCommand, installSnapshot, and seedAppliedWatermark.
		private var _highestAppliedCommandSerial: Int = 0

		/** Highest client command serial number applied by this state machine. */
		def highestAppliedCommandSerial: Int = _highestAppliedCommandSerial

		private var _highestAppliedCommandIndex: RecordIndex = 0

		/** Highest log [[RecordIndex]] applied by this state machine. */
		def highestAppliedCommandIndex: RecordIndex = _highestAppliedCommandIndex

		/** Seeds applied state-machine watermarks prior to node startup for pre-populated snapshot fixtures.\
		 * @param index highest applied log [[RecordIndex]].
		 * @param serial highest applied client command serial number. */
		def seedAppliedWatermark(index: RecordIndex, serial: Int = 0): Unit = {
			require(isDown, s"Cannot seed applied watermark while node $myId is running")
			_highestAppliedCommandIndex = index
			_highestAppliedCommandSerial = serial
		}

		private var _applyClientCommandInterceptor: (RecordIndex, ClientCommand, () => StateMachineResponse) => sequencer.Capture[StateMachineResponse] =
			defaultApplyClientCommandInterceptor

		/** Default implementation of [[applyClientCommand]] honoring [[ConsensusEnvironment.localIoPolicy]]. */
		private def defaultApplyClientCommandInterceptor(index: RecordIndex, command: ClientCommand, applyDefault: () => StateMachineResponse): sequencer.Capture[StateMachineResponse] = {
			if !env.localIoPolicy.shouldDeferStateMachine(myId) then sequencer.Keeper(applyDefault())
			else queueAsyncStateMachineOp(StateMachineOperationKind.ApplyClientCommand(index, command.serial))(applyDefault)
		}

		/** Registers a custom interceptor hook overriding [[applyClientCommand]] completion behavior for targeted tests (bypassing [[ConsensusEnvironment.localIoPolicy]] while installed). */
		def setApplyClientCommandInterceptor(hook: (RecordIndex, ClientCommand, () => StateMachineResponse) => sequencer.Capture[StateMachineResponse]): Unit = {
			_applyClientCommandInterceptor = hook
		}

		private var _takeSnapshotInterceptor: (() => SnapshotByteSource) => sequencer.Capture[SnapshotByteSource] =
			defaultTakeSnapshotInterceptor

		/** Default implementation of [[takeSnapshot]] honoring [[ConsensusEnvironment.localIoPolicy]]. */
		private def defaultTakeSnapshotInterceptor(produceDefault: () => SnapshotByteSource): sequencer.Capture[SnapshotByteSource] = {
			if !env.localIoPolicy.shouldDeferStateMachine(myId) then sequencer.Keeper(produceDefault())
			else queueAsyncStateMachineOp(StateMachineOperationKind.TakeSnapshot)(produceDefault)
		}

		/** Registers a custom interceptor hook overriding [[takeSnapshot]] completion behavior for targeted tests (bypassing [[ConsensusEnvironment.localIoPolicy]] while installed). */
		def setTakeSnapshotInterceptor(hook: (() => SnapshotByteSource) => sequencer.Capture[SnapshotByteSource]): Unit = {
			_takeSnapshotInterceptor = hook
		}

		private var _installSnapshotInterceptor: (SnapshotByteSource, () => Unit) => sequencer.Capture[Unit] =
			defaultInstallSnapshotInterceptor

		/** Default implementation of [[installSnapshot]] honoring [[ConsensusEnvironment.localIoPolicy]]. */
		private def defaultInstallSnapshotInterceptor(data: SnapshotByteSource, installDefault: () => Unit): sequencer.Capture[Unit] = {
			if !env.localIoPolicy.shouldDeferStateMachine(myId) then {
				installDefault()
				sequencer.Capture_ready(Doer.successUnit)
			} else queueAsyncStateMachineOp(StateMachineOperationKind.InstallSnapshot)(installDefault)
		}

		/** Registers a custom interceptor hook overriding [[installSnapshot]] completion behavior for targeted tests (bypassing [[ConsensusEnvironment.localIoPolicy]] while installed). */
		def setInstallSnapshotInterceptor(hook: (SnapshotByteSource, () => Unit) => sequencer.Capture[Unit]): Unit = {
			_installSnapshotInterceptor = hook
		}

		/** Restores all state-machine interceptor hooks to their default handlers honoring [[ConsensusEnvironment.localIoPolicy]]. */
		def clearInterceptors(): Unit = {
			_applyClientCommandInterceptor = defaultApplyClientCommandInterceptor
			_takeSnapshotInterceptor = defaultTakeSnapshotInterceptor
			_installSnapshotInterceptor = defaultInstallSnapshotInterceptor
		}

		override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] = {
			sequencer.checkWithin()
			// discardedCommands is also mutated by discardClientCommand (truncation, resetLog, release); check both at invocation and upon async completion to detect use-after-discard.
			assert(!discardedCommands.containsKey(command), s"Node $myId applied an already-discarded command $command at index $index")
			_applyClientCommandInterceptor(
				index,
				command,
				() => {
					sequencer.checkWithin()
					// Re-verify discardedCommands in case Workspace resetLog or release evicted this command while applyClientCommand was pending.
					assert(!discardedCommands.containsKey(command), s"Node $myId applied an already-discarded command $command at index $index")
					// Shared watermarks also mutated by recoverIndexOfLastAppliedCommand, installSnapshot, and seedAppliedWatermark.
					if index > _highestAppliedCommandIndex then _highestAppliedCommandIndex = index
					if command.serial > _highestAppliedCommandSerial then _highestAppliedCommandSerial = command.serial
					env.oracle.onCommandApplied(thisNode, command, index)
					command.serial
				}
			)
		}

		override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
			sequencer.checkWithin()
			val recoverDefault = () => {
				sequencer.checkWithin()
				// Shared watermarks also mutated by applyClientCommand, installSnapshot, and seedAppliedWatermark.
				if env.remembersLastAppliedCommandIndex then _highestAppliedCommandIndex
				else {
					_highestAppliedCommandSerial = 0
					_highestAppliedCommandIndex = 0
					0L
				}
			}
			if !env.localIoPolicy.shouldDeferStateMachine(myId) then sequencer.Keeper(recoverDefault())
			else queueAsyncStateMachineOp(StateMachineOperationKind.RecoverIndexOfLastAppliedCommand)(recoverDefault)
		}

		override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
			sequencer.checkWithin()
			// Capture shared mutable watermarks synchronously at invocation because concurrent applyClientCommand or installSnapshot completions may mutate them while takeSnapshot is pending.
			val capturedSerial = _highestAppliedCommandSerial
			val capturedIndex = _highestAppliedCommandIndex
			_takeSnapshotInterceptor { () =>
				sequencer.checkWithin()
				val bytes = java.io.ByteArrayOutputStream()
				val out = java.io.ObjectOutputStream(bytes)
				out.writeInt(capturedSerial)
				out.writeLong(capturedIndex)
				out.flush()
				val snap = new TrackedSnapshotByteSource(bytes.toByteArray, s => liveSnapshots.remove(s))
				registerLiveSnapshot(snap)
				snap
			}
		}

		override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] = {
			sequencer.checkWithin()
			_installSnapshotInterceptor(
				data,
				() => {
					sequencer.checkWithin()
					data match {
						case tracked: TrackedSnapshotByteSource =>
							// tracked.closeCount is also mutated by Workspace resetLog/truncatePrefix/release; checking on completion catches premature disposal while installSnapshot was pending.
							assert(tracked.closeCount == 0, s"Node $myId installed an already-closed snapshot")
						case _ => ()
					}
					val channel = data.openChannel()
					val in = java.io.ObjectInputStream(java.nio.channels.Channels.newInputStream(channel))
					try {
						// Shared watermarks also mutated by applyClientCommand, recoverIndexOfLastAppliedCommand, and seedAppliedWatermark.
						_highestAppliedCommandSerial = in.readInt()
						_highestAppliedCommandIndex = in.readLong()
					} finally {
						in.close()
					}
				}
			)
		}
	}

	/** In-memory [[Workspace]] implementation backing [[TestStorage]] and notifying [[ConsensusOracle]] upon suffix truncation. */
	class TestWorkspace extends Workspace {
		// Private mutable workspace state updated via Workspace protocol methods and pre-start TestStorage.seedDurableState.
		private var _currentTerm: Term = PRE_INIT

		/** Current consensus term stored in this workspace. */
		def currentTerm: Term = _currentTerm

		private var _votedFor: Maybe[ParticipantId] = Maybe.empty

		/** Contiguous in-memory log buffer starting at [[_logBufferOffset]]. */
		val logBuffer: mutable.ArrayBuffer[Record] = mutable.ArrayBuffer.empty

		private var _logBufferOffset: RecordIndex = 1
		private var _maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

		/** Most recent compaction or installed snapshot stored in this workspace. */
		def maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = _maybeLatestSnapshot

		/** Replaces durable fixture state atomically while keeping [[_logBufferOffset]] aligned with `snapshot` and closing any superseded snapshot. */
		private[EnvironmentNode] def seedState(
			term: Term,
			records: IterableOnce[Record],
			snapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty,
			votedFor: Maybe[ParticipantId] = Maybe.empty
		): Unit = {
			_currentTerm = term
			_votedFor = votedFor
			_maybeLatestSnapshot.foreach { old =>
				if snapshot.fold(true)(s => old.stateMachineSnapshot ne s.stateMachineSnapshot) then old.stateMachineSnapshot.close()
			}
			_maybeLatestSnapshot = snapshot
			_logBufferOffset = snapshot.fold(1L)(_.lastIncludedRecordIndex + 1)
			logBuffer.clear()
			logBuffer.addAll(records)
		}

		/** Invokes `retire` for each unique evicted [[CommandRecord.command]] not aliased in `retained`. */
		private def discardEvicted(evicted: IterableOnce[Record], retained: collection.Seq[Record], retire: ClientCommand => Unit = discardClientCommand): Unit = {
			val evictedSeen = new java.util.IdentityHashMap[ClientCommand, java.lang.Boolean]()
			evicted.iterator.foreach {
				case commandRecord: CommandRecord[ClientCommand] @unchecked =>
					if !evictedSeen.containsKey(commandRecord.command) then {
						evictedSeen.put(commandRecord.command, java.lang.Boolean.TRUE)
						val stillRetained = retained.exists {
							case retainedRecord: CommandRecord[ClientCommand] @unchecked => retainedRecord.command eq commandRecord.command
							case _ => false
						}
						if !stillRetained then retire(commandRecord.command)
					}
				case _ => ()
			}
		}

		override def getCurrentTerm: Term = _currentTerm

		override def setCurrentTerm(term: Term): Unit = {
			if term != _currentTerm then _votedFor = Maybe.empty
			_currentTerm = term
		}

		override def getVotedFor: Maybe[ParticipantId] = _votedFor

		override def setVotedFor(votedFor: Maybe[ParticipantId]): Unit = {
			_votedFor = votedFor
		}

		override def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
			_currentTerm = term
			_votedFor = votedFor
		}

		override def logBufferOffset: RecordIndex = _logBufferOffset

		override def firstEmptyRecordIndex: RecordIndex = _logBufferOffset + logBuffer.size

		override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = _maybeLatestSnapshot

		override def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
			ConsensusStorageCdm.countBasedCompactionRetention(
				_logBufferOffset,
				highestAppliedCommandIndex,
				env.logCompactionThreshold,
				env.logRetentionAfterSnapshot
			)
		}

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

		override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
			val evicted = logBuffer.toArray
			logBuffer.clear()
			logBuffer.addAll(tailRecords)
			discardEvicted(evicted, tailRecords, retireEvictedCommand)
			// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
			_maybeLatestSnapshot = Maybe(snapshot)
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
			// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
			_maybeLatestSnapshot = Maybe(snapshot)
		}

		override def release(): sequencer.Capture[Unit] = {
			sequencer.checkWithin()
			// Deferred execution still runs inside stepDoer so discardEvicted satisfies sequencer.checkWithin() while mutating shared logBuffer and _maybeLatestSnapshot.
			val executeRelease = () => {
				sequencer.checkWithin()
				val remaining = logBuffer.toArray
				// logBuffer and _maybeLatestSnapshot are also mutated by appendRecord, truncateSuffix, truncatePrefix, and resetLog.
				logBuffer.clear()
				discardEvicted(remaining, Array.empty[Record])
				_maybeLatestSnapshot.foreach(_.stateMachineSnapshot.close())
				_maybeLatestSnapshot = Maybe.empty
			}
			if !env.localIoPolicy.shouldDeferStorage(myId) then {
				executeRelease()
				sequencer.Capture_unit
			} else queueAsyncStorageLifecycleOp(StorageLifecycleOperationKind.Release)(executeRelease)
		}

		/** Creates an isolated deep copy of this workspace to prevent aliasing between working memory and durable storage.
		 * @param registerInNodeTracker when `true`, registers cloned commands and snapshots as live resources owned by the loading node; when `false`, copies into un-tracked durable storage. */
		def deepCopy(registerInNodeTracker: Boolean = false): TestWorkspace = {
			val cp = new TestWorkspace()
			cp._currentTerm = this._currentTerm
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
			cp._maybeLatestSnapshot = this._maybeLatestSnapshot.map { snap =>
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

	/** Simulated [[Storage]] implementation supporting synchronous auto-succeed mode as well as deferred `load` and `save` operations via [[SimulatedStorageSubsystem]]. */
	class TestStorage extends Storage {
		// Shared durable snapshot written only by save() completion and seedDurableState(), and read by load() and oracle assertions.
		private var _savedMemory: TestWorkspace = new TestWorkspace()

		// Counts deferred save operations whose StepDoer settlement callback has not yet executed on stepDoer.
		private var _pendingAsyncSaveSettlements: Int = 0

		/** True while any deferred [[save]] has not yet settled its continuation on [[stepDoer]]. */
		private[env] def hasPendingAsyncSaveSettlement: Boolean = _pendingAsyncSaveSettlements > 0

		/** Resets pending async save settlement tracking when this node crashes abruptly. */
		private[env] def resetPendingAsyncSaveSettlements(): Unit = {
			_pendingAsyncSaveSettlements = 0
		}

		/** Durable snapshot of the most recently completed workspace save. */
		def savedMemory: TestWorkspace = _savedMemory

		/** Seeds durable storage state before node startup while preserving snapshot-to-log-offset consistency.\
		 * @param term durable consensus term.
		 * @param records log records starting at `snapshot.lastIncludedRecordIndex + 1` (or `1` when empty).
		 * @param snapshot optional durable snapshot.
		 * @param votedFor optional voted-for candidate in `term`. */
		def seedDurableState(
			term: Term,
			records: IterableOnce[Record],
			snapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty,
			votedFor: Maybe[ParticipantId] = Maybe.empty
		): Unit = {
			require(isDown, s"Cannot seed durable state while node $myId is running")
			_savedMemory.seedState(term, records, snapshot, votedFor)
		}

		override def load: sequencer.Capture[TestWorkspace] = {
			sequencer.checkWithin()
			// Deep-copy _savedMemory when the load completes so reloaded state reflects writes saved before load finishes without aliasing.
			if !env.localIoPolicy.shouldDeferStorage(myId) then sequencer.Keeper(_savedMemory.deepCopy(registerInNodeTracker = true))
			else queueAsyncStorageLifecycleOp(StorageLifecycleOperationKind.Load)(() => _savedMemory.deepCopy(registerInNodeTracker = true))
		}

		override def save(workspace: TestWorkspace): sequencer.Capture[Unit] = {
			sequencer.checkWithin()
			// Threshold-based fault injection and localIoPolicy-driven async storage deferral operate orthogonally; either triggers queued persistence.
			val exceedsThreshold = workspace.getCurrentTerm >= _autoSucceedUntilTerm || workspace.firstEmptyRecordIndex > _autoSucceedUntilRecordIndex
			val shouldDefer = exceedsThreshold || env.localIoPolicy.shouldDeferStorage(myId)
			if !shouldDefer then {
				_savedMemory = workspace.deepCopy(registerInNodeTracker = false)
				env.oracle.onStorageSaved(thisNode)
				sequencer.Capture_ready(Doer.successUnit)
			} else {
				_pendingAsyncSaveSettlements += 1
				val opId = env.storage.nextStorageOpId()
				// Capture shared crashGeneration (also incremented by crash()) to ignore stale save completions/failures after crash.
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
						// Guard against crashes before writing shared _savedMemory and re-check inside stepDoer before completing captor.
						if crashGeneration == gen then {
							_savedMemory = workspace.deepCopy(registerInNodeTracker = false)
							env.oracle.onStorageSaved(thisNode)
							stepDoer.executeSequentially(() => {
								if crashGeneration == gen then {
									captor.captureSync(())
									// Decrement settlement counter only after captor subscribers execute role transitions.
									_pendingAsyncSaveSettlements -= 1
									// Flush deferred Leader Append-Only checks strictly after all chained CausalFence async saves settle.
									if !hasPendingAsyncSaveSettlement then env.oracle.flushPendingLogTruncations(thisNode)
								}
							})
						}
					},
					failOp = err => {
						// Guard both outer scheduling and inner stepDoer execution against interleaved crash().
						if crashGeneration == gen then {
							stepDoer.executeSequentially(() => {
								if crashGeneration == gen then {
									captor.trapSync(err)
									_pendingAsyncSaveSettlements -= 1
									if !hasPendingAsyncSaveSettlement then env.oracle.flushPendingLogTruncations(thisNode)
								}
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

		// Mutated only by setBound() and removeBound() when starting or crashing/dismantling this node.
		private var _boundParticipantInboundPort: ParticipantInboundPort = uninitialized

		/** Inbound protocol port bound by the active [[ConsensusParticipant]]. */
		def boundParticipantInboundPort: ParticipantInboundPort = _boundParticipantInboundPort

		private var _onInboundSnapshotCloned: TrackedSnapshotByteSource => Unit = _ => ()

		/** Registers an observation callback invoked whenever an inbound `onInstallSnapshot` request clones a [[TrackedSnapshotByteSource]]. */
		def setOnInboundSnapshotCloned(hook: TrackedSnapshotByteSource => Unit): Unit = {
			_onInboundSnapshotCloned = hook
		}

		/** Clears any registered inbound snapshot observation callback. */
		def clearOnInboundSnapshotCloned(): Unit = {
			_onInboundSnapshotCloned = _ => ()
		}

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
			this._boundParticipantInboundPort = new ParticipantInboundPort {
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
					_onInboundSnapshotCloned(clonedSource)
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
			this._boundParticipantInboundPort = null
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
