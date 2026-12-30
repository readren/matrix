package readren.consensus
package bridge.nio2

import munit.FunSuite
import readren.common.{BufferByteSource, ByteSource, FileByteSource, Maybe}
import readren.consensus.protocol.*
import readren.channel.nio2.RingLength
import readren.serialization.*
import readren.serialization.CommonSerializers.given
import readren.sequencer.SchedulingDoer

import java.net.{InetSocketAddress, SocketAddress}
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.file.Files
import java.util.Comparator
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import scala.collection.immutable.ListSet
import scala.collection.mutable
import scala.compiletime.uninitialized
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*
import scala.reflect.ClassTag
import scala.util.{Failure, Success, Try}

class ClusterBridgeIntegrationTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	override val munitTimeout: Duration = 60.seconds

	private val strSer: Serializer[String] = summon
	private val strDeser: Deserializer[String] = summon

	private inline def term(i: Int): Term = i.asInstanceOf[Term]

	// -------------------------------------------------------------------------
	// Multi-Node Loopback TCP Test Harness
	// -------------------------------------------------------------------------

	class TestNode(
		val nodeId: String,
		peerAddressLookup: String => SocketAddress,
		val schedulerDp: SchedulingDoerProvider,
		val initialElectorate: Set[String],
		leakGuard: StagingDirectoryLeakGuard,
		val customCompactionThreshold: Int = 1000,
		val customRetentionAfterSnapshot: Int = 10,
		val remembersLastAppliedCommandIndex: Boolean = true,
		val customBridgeConfig: Option[ClusterBridgeConfig] = None,
		val stagingInMemoryThreshold: Int = 64 * 1024
	) extends ConsensusParticipantSdm with Nio2ClusterBridgeCdm { thisNode =>

		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override type StateMachineResponse = String
		override type WS = MemoryWorkspace

		override val sequencer: SchedulingDoer = schedulerDp.provide(s"sequencer-$nodeId")

		/** [[ByteSource]] wrapper tracking snapshot lifecycle and reporting first disposal back to the owning [[TestNode]]. */
		final class TrackedByteSource(
			val delegate: ByteSource,
			onClose: TrackedByteSource => Unit
		) extends ByteSource {
			var closeCount: Int = 0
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

		private val liveCommands = new java.util.IdentityHashMap[ClientCommand, java.lang.Boolean]()
		private val discardedCommands = new java.util.IdentityHashMap[ClientCommand, java.lang.Boolean]()
		private val liveSnapshots = new java.util.IdentityHashMap[TrackedByteSource, java.lang.Boolean]()

		/** Extracts raw snapshot bytes cleanly regardless of whether `source` is tracked, in-memory, or file-backed. */
		private def readAllBytesFrom(source: ByteSource): Array[Byte] = {
			source match {
				case tracked: TrackedByteSource => readAllBytesFrom(tracked.delegate)
				case bbs: BufferByteSource =>
					val dup = bbs.buffer.duplicate()
					val arr = new Array[Byte](dup.remaining())
					dup.get(arr)
					arr
				case other =>
					val ch = other.openChannel()
					try {
						val out = new java.io.ByteArrayOutputStream()
						val buf = ByteBuffer.allocate(1024)
						while ch.read(buf) != -1 do {
							buf.flip()
							while buf.hasRemaining do out.write(buf.get())
							buf.clear()
						}
						out.toByteArray
					} finally ch.close()
			}
		}

		/** Registers a live in-memory [[ClientCommand]] owned by this node's active runtime or workspace. */
		private def registerLiveCommand(command: ClientCommand): Unit = {
			liveCommands.put(command, java.lang.Boolean.TRUE)
		}

		/** Registers a live [[TrackedByteSource]] snapshot handle owned by this node's active runtime or workspace. */
		private def registerLiveSnapshot(snapshot: TrackedByteSource): Unit = {
			liveSnapshots.put(snapshot, java.lang.Boolean.TRUE)
		}

		/** Verifies on [[sequencer]] that this node has zero leaked commands or unclosed snapshot sources. */
		def assertNoResourceLeaks(): Unit = {
			val p = Promise[Unit]()
			sequencer.run {
				try {
					assertEquals(liveCommands.size(), 0, s"Node $nodeId leaked ${liveCommands.size()} ClientCommand(s)")
					assertEquals(liveSnapshots.size(), 0, s"Node $nodeId leaked ${liveSnapshots.size()} snapshot ByteSource(s)")
					p.success(())
				} catch {
					case e: Throwable => p.failure(e)
				}
			}
			Await.result(p.future, 5.seconds)
		}

		override def discardClientCommand(command: ClientCommand): Unit = {
			sequencer.checkWithin()
			if discardedCommands.containsKey(command) then {
				throw new AssertionError(s"Node $nodeId double-discarded command $command")
			}
			if liveCommands.remove(command) eq null then {
				throw new AssertionError(s"Node $nodeId discarded unowned or unregistered command $command")
			}
			discardedCommands.put(command, java.lang.Boolean.TRUE)
		}

		override given participantIdSerializer: Serializer[ParticipantId] = strSer
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeser
		override given clientCommandSerializer: Serializer[ClientCommand] = strSer
		override given clientCommandDeserializer: Deserializer[ClientCommand] = strDeser
		override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = strSer

		override def contactAddressOf(id: ParticipantId): SocketAddress = peerAddressLookup(id)
		override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

		override val bridgeConfig: ClusterBridgeConfig = customBridgeConfig
			.map(_.copy(inboundStagingAllocator = leakGuard.allocator(inMemoryThreshold = stagingInMemoryThreshold)))
			.getOrElse(
				ClusterBridgeConfig(
					fastRpcTimeout = 4000L,
					snapshotRpcTimeout = 10000L,
					connectTimeout = 4000L,
					unreachableFollowersRetryDelay = 100L,
					replicationLoopRetryDelay = 50L,
					inboundStagingAllocator = leakGuard.allocator(inMemoryThreshold = stagingInMemoryThreshold)
				)
			)

		/** Subclass of [[Nio2ClusterBridge]] that clones and registers inbound [[ClientCommand]] and snapshot [[ByteSource]] instances for per-node leak accounting. */
		final class TrackingNio2ClusterBridge(id: ParticipantId) extends Nio2ClusterBridge(id) {
			override def setBound(participantInboundPort: ParticipantInboundPort): Unit = {
				val wrapped = new ParticipantInboundPort {
					private def cloneAndTrackBatch(batch: IArray[Record]): IArray[Record] = {
						batch.map {
							case cr: CommandRecord[ClientCommand] @unchecked =>
								val cloned = new java.lang.String(cr.command)
								registerLiveCommand(cloned)
								CommandRecord(cr.term, cloned)
							case other => other
						}
					}

					override def onCommandFromClient(command: ClientCommand, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] = {
						val cloned = new java.lang.String(command)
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
						val trackedSource = new TrackedByteSource(snapshot.stateMachineSnapshot, s => liveSnapshots.remove(s))
						registerLiveSnapshot(trackedSource)
						val wrappedSnap = SnapshotData(
							snapshot.lastIncludedRecordIndex,
							snapshot.lastIncludedRecordTerm,
							snapshot.latestElectorateChange,
							snapshot.latestElectorateChangeIndex,
							trackedSource
						)
						participantInboundPort.onInstallSnapshot(inquirerId, inquirerTerm, wrappedSnap, cloneAndTrackBatch(batch), leaderCommit, termAtLeaderCommit)
					}

					override def onQuiescencePermitted(grantorId: ParticipantId, indexOfGrantedSec: RecordIndex): Unit =
						participantInboundPort.onQuiescencePermitted(grantorId, indexOfGrantedSec)

					override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipantsSet: Set[ParticipantId]): sequencer.Capture[ElectorateChangeResponse[ParticipantId]] =
						participantInboundPort.requestElectorateChange(requestId, desiredParticipantsSet)
				}
				super.setBound(wrapped)
			}
		}

		var bridge: Nio2ClusterBridge = new TrackingNio2ClusterBridge(nodeId)

		val stateMachine: TestStateMachine = new TestStateMachine()
		val storage: MemoryStorage = new MemoryStorage(new MemoryWorkspace())
		def workspace: MemoryWorkspace = storage.currentWorkspace

		val listener: TestNotificationListener = new TestNotificationListener(nodeId)

		private var _participant: ConsensusParticipant = uninitialized
		def participant: ConsensusParticipant = _participant

		def startParticipant(): Unit = {
			val maybeSeeds = if initialElectorate.contains(nodeId) then Maybe(initialElectorate) else Maybe.empty
			val p = Promise[Unit]()
			sequencer.run {
				_participant = new ConsensusParticipant(bridge, storage, stateMachine, maybeSeeds, List(listener))
				p.success(())
			}
			Await.result(p.future, 5.seconds)
		}

		def stop(): Unit = {
			bridge.close()
			if _participant != null then {
				val p = Promise[Unit]()
				sequencer.run {
					_participant.dispose().andThen(
						_ => p.success(()),
						e => p.failure(e)
					)
				}
				Await.result(p.future, 5.seconds)
				_participant = null
			}
		}

		def restartWithFreshBridge(registeredAddressCallback: SocketAddress => Unit): Unit = {
			bridge.close()
			if _participant != null then {
				val stopOld = Promise[Unit]()
				sequencer.run {
					_participant.dispose().andThen(
						_ => stopOld.success(()),
						e => stopOld.failure(e)
					)
				}
				Await.result(stopOld.future, 5.seconds)
				_participant = null
			}
			bridge = new TrackingNio2ClusterBridge(nodeId)
			bridge.start()
			registeredAddressCallback(bridge.localAddress)
			val p = Promise[Unit]()
			sequencer.run {
				_participant = new ConsensusParticipant(bridge, storage, stateMachine, Maybe.empty, List(listener))
				p.success(())
			}
			Await.result(p.future, 5.seconds)
		}

		class MemoryWorkspace extends Workspace {
			private var currentTerm: Term = PRE_INIT
			private var _votedFor: Maybe[ParticipantId] = Maybe.empty
			val logBuffer: mutable.ArrayBuffer[Record] = mutable.ArrayBuffer.empty
			private var _logBufferOffset: RecordIndex = 1
			private var maybeLatestSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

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

			override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = {
				sequencer.checkWithin()
				maybeLatestSnapshot
			}

			override def determineCompactionRetention(highestAppliedCommandIndex: RecordIndex): Int = {
				sequencer.checkWithin()
				ConsensusStorageCdm.countBasedCompactionRetention(
					_logBufferOffset,
					highestAppliedCommandIndex,
					customCompactionThreshold,
					customRetentionAfterSnapshot
				)
			}

			override def getCurrentTerm: Term = {
				sequencer.checkWithin()
				currentTerm
			}

			override def setCurrentTerm(term: Term): Unit = {
				sequencer.checkWithin()
				if term != currentTerm then _votedFor = Maybe.empty
				currentTerm = term
			}

			override def getVotedFor: Maybe[ParticipantId] = {
				sequencer.checkWithin()
				_votedFor
			}

			override def setVotedFor(votedFor: Maybe[ParticipantId]): Unit = {
				sequencer.checkWithin()
				_votedFor = votedFor
			}

			override def setTermAndVote(term: Term, votedFor: Maybe[ParticipantId]): Unit = {
				sequencer.checkWithin()
				currentTerm = term
				_votedFor = votedFor
			}

			override def logBufferOffset: RecordIndex = {
				sequencer.checkWithin()
				_logBufferOffset
			}

			override def firstEmptyRecordIndex: RecordIndex = {
				sequencer.checkWithin()
				_logBufferOffset + logBuffer.size
			}

			override def getRecordAt(index: RecordIndex): Record = {
				sequencer.checkWithin()
				logBuffer((index - _logBufferOffset).toInt)
			}

			override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] = {
				sequencer.checkWithin()
				val fromIndex = (from - _logBufferOffset).toInt
				val untilIndex = (until - _logBufferOffset).toInt
				val len = untilIndex - fromIndex
				if len <= 0 then IArray.empty
				else {
					val array = new Array[Record](len)
					Array.copy(logBuffer.toArray, fromIndex, array, 0, len)
					IArray.unsafeFromArray(array)
				}
			}

			override def appendRecord(record: Record): Unit = {
				sequencer.checkWithin()
				logBuffer.addOne(record)
			}

			override def truncateSuffix(fromIndex: RecordIndex): Unit = {
				sequencer.checkWithin()
				val writeIndex = (fromIndex - _logBufferOffset).toInt
				if writeIndex < logBuffer.size then {
					val retained = logBuffer.slice(0, writeIndex)
					val evicted = logBuffer.slice(writeIndex, logBuffer.size)
					logBuffer.takeInPlace(writeIndex)
					discardEvicted(evicted, retained)
				}
			}

			override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
				sequencer.checkWithin()
				val evicted = logBuffer.toArray
				logBuffer.clear()
				logBuffer.addAll(tailRecords)
				discardEvicted(evicted, tailRecords, retireEvictedCommand)
				// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
				maybeLatestSnapshot = Maybe(snapshot)
				val newOffset = snapshot.lastIncludedRecordIndex + 1
				_logBufferOffset = newOffset
			}

			override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
				sequencer.checkWithin()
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
				maybeLatestSnapshot = Maybe(snapshot)
			}

			override def release(): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				val remaining = logBuffer.toArray
				logBuffer.clear()
				discardEvicted(remaining, Array.empty[Record])
				maybeLatestSnapshot.foreach(_.stateMachineSnapshot.close())
				maybeLatestSnapshot = Maybe.empty
				if storage.activeWorkspace eq this then storage.activeWorkspace = null
				sequencer.Capture_unit
			}

			/** Creates an isolated deep copy of this workspace to prevent aliasing between working memory and durable storage.
			 * @param registerInNodeTracker when `true`, registers cloned commands and snapshots as live resources owned by the loading node; when `false`, copies into un-tracked durable storage. */
			def deepCopy(registerInNodeTracker: Boolean = false): MemoryWorkspace = {
				val cp = new MemoryWorkspace()
				cp.currentTerm = this.currentTerm
				cp._votedFor = this._votedFor
				cp._logBufferOffset = this._logBufferOffset
				this.logBuffer.foreach {
					case cr: CommandRecord[ClientCommand] @unchecked =>
						val clonedCmd = new java.lang.String(cr.command)
						if registerInNodeTracker then registerLiveCommand(clonedCmd)
						cp.logBuffer.addOne(CommandRecord(cr.term, clonedCmd))
					case other =>
						cp.logBuffer.addOne(other)
				}
				cp.maybeLatestSnapshot = this.maybeLatestSnapshot.map { snap =>
					val rawBytes = readAllBytesFrom(snap.stateMachineSnapshot)
					val copiedSource: ByteSource =
						if registerInNodeTracker then {
							val tracked = new TrackedByteSource(new BufferByteSource(ByteBuffer.wrap(rawBytes)), s => liveSnapshots.remove(s))
							registerLiveSnapshot(tracked)
							tracked
						} else new BufferByteSource(ByteBuffer.wrap(rawBytes))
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

		class MemoryStorage(var savedMemory: MemoryWorkspace) extends Storage {
			private[ClusterBridgeIntegrationTest] var activeWorkspace: MemoryWorkspace | Null = null

			/** Returns the currently mounted [[MemoryWorkspace]], or the durable [[savedMemory]] when unmounted. */
			def currentWorkspace: MemoryWorkspace = if activeWorkspace ne null then activeWorkspace.nn else savedMemory

			override def load: sequencer.Capture[WS] = {
				sequencer.checkWithin()
				val loaded = savedMemory.deepCopy(registerInNodeTracker = true)
				activeWorkspace = loaded
				sequencer.Keeper(loaded)
			}

			override def save(workspace: WS): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				savedMemory = workspace.deepCopy(registerInNodeTracker = false)
				sequencer.Keeper(())
			}
		}

		class TestStateMachine extends StateMachine {
			val appliedCommands: mutable.Buffer[(RecordIndex, ClientCommand)] = mutable.ArrayBuffer.empty
			@volatile var highestAppliedIndex: RecordIndex = 0L
			@volatile var useFileSnapshot: Boolean = false
			/** Optional non-blocking delay injected into [[applyClientCommand]] for testing slow state machines under tight RPC timeouts. */
			@volatile var applyCommandDelayMillis: Long = 0L
			/** Optional non-blocking delay injected into [[installSnapshot]] for testing slow snapshot installation under tight RPC timeouts. */
			@volatile var installSnapshotDelayMillis: Long = 0L

			override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] = {
				sequencer.checkWithin()
				assert(!discardedCommands.containsKey(command), s"Node $nodeId applied an already-discarded command $command at index $index")
				// Guard against duplicate recording if recovery replays an index already recorded before restart.
				if index > highestAppliedIndex then {
					appliedCommands.addOne((index, command))
					highestAppliedIndex = index
				}
				val delay = applyCommandDelayMillis
				if delay <= 0L then sequencer.Keeper(s"ack-$command")
				else {
					val captor = sequencer.Captor[StateMachineResponse]()
					sequencer.schedule(sequencer.newDelaySchedule(delay))(_ => captor.captureSync(s"ack-$command"))
					captor
				}
			}

			override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
				sequencer.checkWithin()
				if remembersLastAppliedCommandIndex then sequencer.Keeper(highestAppliedIndex)
				else sequencer.Keeper(0L)
			}

			override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
				sequencer.checkWithin()
				val baos = new java.io.ByteArrayOutputStream()
				val oos = new java.io.ObjectOutputStream(baos)
				oos.writeLong(highestAppliedIndex)
				oos.writeInt(appliedCommands.size)
				for (idx, cmd) <- appliedCommands do {
					oos.writeLong(idx)
					oos.writeUTF(cmd)
				}
				oos.flush()
				val bytes = baos.toByteArray
				val backing: ByteSource =
					if useFileSnapshot then {
						val tempFile = leakGuard.createTempFile("state-machine-snapshot-", ".bin")
						Files.write(tempFile, bytes)
						new FileByteSource(tempFile, size = bytes.length.toLong, deleteOnClose = true)
					} else {
						new BufferByteSource(ByteBuffer.wrap(bytes))
					}
				val tracked = new TrackedByteSource(backing, s => liveSnapshots.remove(s))
				registerLiveSnapshot(tracked)
				sequencer.Keeper(tracked)
			}

			override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] = {
				sequencer.checkWithin()
				data match {
					case tracked: TrackedByteSource =>
						assert(tracked.closeCount == 0, s"Node $nodeId installed an already-closed snapshot")
					case _ => ()
				}
				val channel = data.openChannel()
				val in = new java.io.ObjectInputStream(Channels.newInputStream(channel))
				try {
					highestAppliedIndex = in.readLong()
					val count = in.readInt()
					appliedCommands.clear()
					var i = 0
					while i < count do {
						val idx = in.readLong()
						val cmd = in.readUTF()
						appliedCommands.addOne((idx, cmd))
						i += 1
					}
				} finally {
					in.close()
					channel.close()
				}
				val delay = installSnapshotDelayMillis
				if delay <= 0L then sequencer.Capture_unit
				else {
					val captor = sequencer.Captor[Unit]()
					sequencer.schedule(sequencer.newDelaySchedule(delay))(_ => captor.captureSync(()))
					captor
				}
			}
		}

		class TestNotificationListener(val targetNodeId: String) extends DefaultNotificationListener {
			@volatile var leaderTerm: Maybe[Term] = Maybe.empty
			@volatile var currentRole: RoleOrdinal = STARTING
			@volatile var followee: Maybe[ParticipantId] = Maybe.empty
			@volatile var commitIndex: RecordIndex = 0L
			@volatile var highestAppliedIndex: RecordIndex = 0L
			@volatile var isQuiesced: Boolean = false

			val leaderPromise: Promise[Term] = Promise()
			val followerPromise: Promise[(Term, ParticipantId)] = Promise()
			val quiescedPromise: Promise[Unit] = Promise()
			private val commandAppliedPromises: mutable.Map[RecordIndex, Promise[Unit]] = mutable.Map.empty

			def awaitApplied(index: RecordIndex): Future[Unit] = synchronized {
				if highestAppliedIndex >= index then Future.successful(())
				else commandAppliedPromises.getOrElseUpdate(index, Promise()).future
			}

			override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = {
				currentRole = LEADER
				leaderTerm = Maybe(term)
				leaderPromise.trySuccess(term)
			}

			override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit = {
				currentRole = FOLLOWER
				followee = Maybe(leaderId)
				followerPromise.trySuccess((term, leaderId))
			}

			override def onJoining(previous: RoleOrdinal): Unit = {
				currentRole = JOINING
			}

			override def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit = {
				currentRole = ISOLATED
			}

			override def onCommitIndexChanged(previous: RecordIndex, current: RecordIndex, as: RoleOrdinal, at: Term): Unit = {
				commitIndex = current
			}

			override def onCommandApplied(appliedCommandIndex: RecordIndex, appliedCommandTerm: Term): Unit = synchronized {
				highestAppliedIndex = appliedCommandIndex
				commandAppliedPromises.get(appliedCommandIndex).foreach(_.trySuccess(()))
			}

			override def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit = {
				currentRole = QUIESCED
				isQuiesced = true
				quiescedPromise.trySuccess(())
			}
		}
	}

	def withCluster(
		schedulingDoerProvider: SchedulingDoerProvider,
		nodeIds: List[String],
		initialElectorate: Set[String],
		compactionThreshold: Int = 1000,
		retentionAfterSnapshot: Int = 10,
		customBridgeConfig: Option[ClusterBridgeConfig] = None,
		stagingInMemoryThreshold: Int = 64 * 1024
	)(testBody: (Map[String, TestNode], ConcurrentHashMap[String, SocketAddress], SchedulingDoerProvider) => Unit): Unit = {
		StagingDirectoryLeakGuard.withGuard("matrix-cbi-") { leakGuard =>
			val addressRegistry = new ConcurrentHashMap[String, SocketAddress]()
			val peerLookup: String => SocketAddress = id => {
				val addr = addressRegistry.get(id)
				if addr == null then new InetSocketAddress("127.0.0.1", 0) else addr
			}

			val nodes = nodeIds.map { id =>
				id -> new TestNode(id, peerLookup, schedulingDoerProvider, initialElectorate, leakGuard, compactionThreshold, retentionAfterSnapshot, customBridgeConfig = customBridgeConfig, stagingInMemoryThreshold = stagingInMemoryThreshold)
			}.toMap

			var bodySucceeded = false
			try {
				for ((id, node) <- nodes) {
					node.bridge.start()
					addressRegistry.put(id, node.bridge.localAddress)
				}
				for ((_, node) <- nodes) {
					node.startParticipant()
				}

				testBody(nodes, addressRegistry, schedulingDoerProvider)
				bodySucceeded = true
			} finally {
				for ((_, node) <- nodes) {
					node.stop()
				}
				if bodySucceeded then {
					for ((_, node) <- nodes) {
						node.assertNoResourceLeaks()
					}
				}
			}
		}
	}

	def withClient[T](node: TestNode)(body: SingleNodeClientProbe[node.type] => T): T = {
		val client = new SingleNodeClientProbe[node.type](node)(node.bridge.localAddress)
		try {
			Await.result(client.connect(), 5.seconds)
			body(client)
		} finally {
			client.close()
		}
	}

	/** 3-codec [[Nio2ClusterCommandClientSdm]] bound to [[TestNode]] wire types and a dynamic participant address registry. */
	private final class IntegrationCommandClientSdm(
		override val sequencer: SchedulingDoer,
		addressRegistry: ConcurrentHashMap[String, SocketAddress],
		override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config.Default
	) extends Nio2ClusterCommandClientSdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String
		override given clientCommandSerializer: Serializer[ClientCommand] = strSer
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeser
		override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = strDeser
		override def contactAddressOf(id: ParticipantId): SocketAddress = {
			val addr = addressRegistry.get(id)
			if addr == null then new InetSocketAddress("127.0.0.1", 0) else addr
		}
	}

	/** Blocking test helper driving [[ClusterCommandClientSdm.ClusterCommandClient]] over its [[SchedulingDoer]]. */
	private final class CommandClientRunner(
		val sdm: IntegrationCommandClientSdm,
		seedParticipants: ListSet[String]
	) {
		val client: sdm.ClusterCommandClient = new sdm.ClusterCommandClient(seedParticipants)

		def submit(command: String, timeout: FiniteDuration = 10.seconds): sdm.Processed = {
			val promise = Promise[sdm.Processed]()
			sdm.sequencer.run {
				client.submit(command).andThen(promise.trySuccess, promise.tryFailure)
			}
			Await.result(promise.future, timeout)
		}

		def currentLeaderHint(timeout: FiniteDuration = 5.seconds): Maybe[String] = {
			val promise = Promise[Maybe[String]]()
			sdm.sequencer.run {
				promise.trySuccess(client.currentLeaderHint)
			}
			Await.result(promise.future, timeout)
		}

		def close(): Unit = client.close()
	}

	private def withCommandClient[T](
		schedulingDoerProvider: SchedulingDoerProvider,
		addressRegistry: ConcurrentHashMap[String, SocketAddress],
		seedParticipants: ListSet[String],
		clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config.Default,
		name: String = "cmd-client"
	)(body: CommandClientRunner => T): T = {
		val sdm = new IntegrationCommandClientSdm(schedulingDoerProvider.provide(name), addressRegistry, clientConfig)
		val runner = new CommandClientRunner(sdm, seedParticipants)
		try body(runner)
		finally runner.close()
	}

	// -------------------------------------------------------------------------
	// Planned End-to-End Scenarios
	// -------------------------------------------------------------------------

	testWithSchedulingProvider("Scenario 1 - Multi-node discovery and leader election over loopback TCP") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		withCluster(schedulingDoerProvider, clusterIds, clusterIds.toSet) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node2 = nodes("node-2")
			val node3 = nodes("node-3")

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s1-cmd") { runner =>
				val response = runner.submit("bootstrap-command")
				assertEquals(response.content, "ack-bootstrap-command")
				assert(response.recordIndex >= 1L)
				assertEquals(runner.currentLeaderHint(), Maybe.some("node-1"))
			}

			val electedTerm = Await.result(node1.listener.leaderPromise.future, 5.seconds)
			val (term2, followee2) = Await.result(node2.listener.followerPromise.future, 5.seconds)
			val (term3, followee3) = Await.result(node3.listener.followerPromise.future, 5.seconds)

			assertEquals(node1.listener.currentRole, LEADER)
			assertEquals(node2.listener.currentRole, FOLLOWER)
			assertEquals(node3.listener.currentRole, FOLLOWER)

			assertEquals(followee2, "node-1")
			assertEquals(followee3, "node-1")
			assertEquals(term2, electedTerm)
			assertEquals(term3, electedTerm)
		}
	}

	testWithSchedulingProvider("Scenario 2 - Linearizable client command replication and follower redirection") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		withCluster(schedulingDoerProvider, clusterIds, clusterIds.toSet) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node2 = nodes("node-2")
			val node3 = nodes("node-3")

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s2-bootstrap") { runner =>
				val r1 = runner.submit("cmd-1")
				assertEquals(r1.content, "ack-cmd-1")
			}

			Await.result(node1.listener.leaderPromise.future, 5.seconds)
			Await.result(node2.listener.followerPromise.future, 5.seconds)
			Await.result(node3.listener.followerPromise.future, 5.seconds)

			// Verify raw follower RedirectTo frame directly via SingleNodeClientProbe
			withClient(node2) { client2 =>
				val redirectResponse = Await.result(client2.sendCommand("cmd-redirect-probe", FIRST_ATTEMPT), 5.seconds)
				redirectResponse match {
					case node2.RedirectTo(candidates) =>
						assert(candidates.nonEmpty)
						assertEquals(candidates.head, "node-1")
					case other => fail(s"Expected RedirectTo, got: $other")
				}
			}

			// Verify end-to-end transparent follower redirection through Nio2ClusterCommandClientSdm seeded strictly on followers
			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-2", "node-3"), name = "s2-redirect") { runner =>
				val r2 = runner.submit("cmd-redirect")
				assertEquals(r2.content, "ack-cmd-redirect")
				assertEquals(runner.currentLeaderHint(), Maybe.some("node-1"))
				Await.result(node1.listener.awaitApplied(r2.recordIndex), 5.seconds)
				Await.result(node2.listener.awaitApplied(r2.recordIndex), 5.seconds)
				Await.result(node3.listener.awaitApplied(r2.recordIndex), 5.seconds)
			}

			assertEquals(node1.stateMachine.highestAppliedIndex, node2.stateMachine.highestAppliedIndex)
			assertEquals(node1.stateMachine.highestAppliedIndex, node3.stateMachine.highestAppliedIndex)
		}
	}

	testWithSchedulingProvider("Scenario 3 - Log compaction and streaming InstallSnapshot over TCP") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		withCluster(schedulingDoerProvider, clusterIds, clusterIds.toSet, compactionThreshold = 2, retentionAfterSnapshot = 1, stagingInMemoryThreshold = 32) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node2 = nodes("node-2")
			val node3 = nodes("node-3")

			node1.stateMachine.useFileSnapshot = true

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s3-cmd") { runner =>
				runner.submit("cmd-init", timeout = 5.seconds)
				Await.result(node1.listener.leaderPromise.future, 5.seconds)

				// Disconnect node-3 so it misses entries
				node3.bridge.close()

				// Commit multiple commands through quorum (node-1 + node-2) to exceed compaction threshold
				for (i <- 1 to 5) {
					runner.submit(s"cmd-compact-$i")
				}
			}

			// Wait for leader log compaction to advance logBufferOffset
			val deadline = System.currentTimeMillis() + 5000L
			var currentOffset = 1L
			while currentOffset <= 2 && System.currentTimeMillis() < deadline do {
				val p = Promise[RecordIndex]()
				node1.sequencer.run { p.success(node1.workspace.logBufferOffset) }
				currentOffset = Await.result(p.future, 1.second)
				if currentOffset <= 2 then Thread.sleep(50)
			}
			assert(currentOffset > 2, s"Expected logBufferOffset > 2, but was $currentOffset")

			// Reconnect node-3 with fresh bridge
			node3.restartWithFreshBridge(newAddr => addressRegistry.put("node-3", newAddr))

			// Reconnected follower should receive InstallSnapshot and catch up
			val highestIdx = node1.stateMachine.highestAppliedIndex
			Await.result(node3.listener.awaitApplied(highestIdx), 10.seconds)

			assertEquals(node3.stateMachine.highestAppliedIndex, highestIdx)

			// Verify installed snapshot obeys the borrowing invariant (still open in Workspace and readable via openChannel until Workspace.release).
			val snapCheckPromise = Promise[Unit]()
			node3.sequencer.run {
				try {
					val maybeSnap = node3.workspace.latestSnapshot
					assert(maybeSnap.isDefined, "node-3 must hold an installed snapshot in Workspace")
					val tracked = maybeSnap.get.stateMachineSnapshot.asInstanceOf[node3.TrackedByteSource]
					assertEquals(tracked.closeCount, 0, "StateMachine.installSnapshot must borrow without closing Workspace-owned snapshot")
					tracked.delegate match {
						case fbs: FileByteSource =>
							assert(Files.exists(fbs.path), s"Staged snapshot file ${fbs.path} must remain on disk while owned by Workspace")
						case other =>
							fail(s"Expected FileByteSource staging for Scenario 3 snapshot, got $other")
					}
					val ch = tracked.openChannel()
					try {
						val buf = ByteBuffer.allocate(math.max(1, tracked.size.toInt))
						var totalRead = 0
						var n = ch.read(buf)
						while n != -1 do {
							totalRead += n
							buf.clear()
							n = ch.read(buf)
						}
						assertEquals(totalRead.toLong, tracked.size)
					} finally ch.close()
					snapCheckPromise.success(())
				} catch {
					case e: Throwable => snapCheckPromise.failure(e)
				}
			}
			Await.result(snapCheckPromise.future, 2.seconds)
		}
	}

	testWithSchedulingProvider("Scenario 4 - Dynamic electorate change and node quiescence over TCP") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-cbi-s4-") { leakGuard =>
			val initialCluster = List("node-1", "node-2", "node-3")
			val addressRegistry = new ConcurrentHashMap[String, SocketAddress]()
			val peerLookup: String => SocketAddress = id => {
				val addr = addressRegistry.get(id)
				if addr == null then new InetSocketAddress("127.0.0.1", 0) else addr
			}

			val node1 = new TestNode("node-1", peerLookup, schedulerDp, initialCluster.toSet, leakGuard)
			val node2 = new TestNode("node-2", peerLookup, schedulerDp, initialCluster.toSet, leakGuard)
			val node3 = new TestNode("node-3", peerLookup, schedulerDp, initialCluster.toSet, leakGuard)
			val node4 = new TestNode("node-4", peerLookup, schedulerDp, Set.empty, leakGuard) // Dynamic joiner

			val allNodes = List(node1, node2, node3, node4)

			var bodySucceeded = false
			try {
				for (node <- allNodes) {
					node.bridge.start()
					addressRegistry.put(node.nodeId, node.bridge.localAddress)
				}
				for (node <- List(node1, node2, node3)) {
					node.startParticipant()
				}

				withCommandClient(schedulerDp, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s4-cmd") { runner =>
					runner.submit("bootstrap-electorate", timeout = 5.seconds)
					Await.result(node1.listener.leaderPromise.future, 5.seconds)

					// Start node-4 as dynamic joining participant
					node4.startParticipant()

					// Request electorate change through the 2-codec cluster-aware Nio2ClusterAdminClientSdm (seeded on followers to exercise AskTheLeader redirection)
					object AdminClientSdm extends Nio2ClusterAdminClientSdm {
						override type ParticipantId = String
						override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
						override val sequencer: SchedulingDoer = schedulerDp.provide("admin-client-seq")
						override given participantIdSerializer: Serializer[ParticipantId] = strSer
						override given participantIdDeserializer: Deserializer[ParticipantId] = strDeser
						override def contactAddressOf(id: ParticipantId): SocketAddress = peerLookup(id)
					}
					val adminClient = new AdminClientSdm.ClusterAdminClient(ListSet("node-2", "node-3"))
					try {
						val changePromise = Promise[ClusterAdminClientSdm.ElectorateChangeOutcome[String]]()
						AdminClientSdm.sequencer.run {
							adminClient.requestElectorateChange("req-reconfig-1", Set("node-1", "node-2", "node-4")).andThen(
								changePromise.trySuccess,
								changePromise.tryFailure
							)
						}
						val changeOutcome = Await.result(changePromise.future, 10.seconds)
						changeOutcome match {
							case ClusterAdminClientSdm.ElectorateChangeOutcome.Changed(electorateIndex) =>
								assert(electorateIndex > 0L, s"Expected positive electorateIndex, got $electorateIndex")
							case other =>
								fail(s"Expected Changed outcome, got $other")
						}
					} finally {
						adminClient.close()
					}

					// Subsequent commands commit across new electorate {node-1, node-2, node-4}
					val r = runner.submit("post-reconfig-command", timeout = 5.seconds)
					Await.result(node1.listener.awaitApplied(r.recordIndex), 5.seconds)
					Await.result(node2.listener.awaitApplied(r.recordIndex), 5.seconds)
					Await.result(node4.listener.awaitApplied(r.recordIndex), 5.seconds)
				}

				// Excluded node-3 must receive quiescence permission and transition to QUIESCED
				Await.result(node3.listener.quiescedPromise.future, 10.seconds)
				assertEquals(node3.listener.currentRole, QUIESCED)

				// node-4 must now be an active follower
				val (_, followee4) = Await.result(node4.listener.followerPromise.future, 10.seconds)
				assertEquals(followee4, "node-1")
				assertEquals(node4.listener.currentRole, FOLLOWER)
				bodySucceeded = true
			} finally {
				for (node <- allNodes) {
					node.stop()
				}
				if bodySucceeded then {
					for (node <- allNodes) {
						node.assertNoResourceLeaks()
					}
				}
			}
		}
	}

	testWithSchedulingProvider("Scenario 5 - Node disconnect, quorum commit, and reconnect recovery") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		withCluster(schedulingDoerProvider, clusterIds, clusterIds.toSet) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node2 = nodes("node-2")
			val node3 = nodes("node-3")

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s5-cmd") { runner =>
				runner.submit("cmd-baseline", timeout = 5.seconds)
				Await.result(node1.listener.leaderPromise.future, 5.seconds)

				// Disconnect node-3
				node3.bridge.close()

				// Quorum commits on surviving nodes {node-1, node-2}
				for (i <- 1 to 3) {
					val resp = runner.submit(s"cmd-quorum-$i", timeout = 5.seconds)
					Await.result(node1.listener.awaitApplied(resp.recordIndex), 5.seconds)
					Await.result(node2.listener.awaitApplied(resp.recordIndex), 5.seconds)
				}
			}

			// Restart node-3 with fresh bridge on new ephemeral port
			node3.restartWithFreshBridge(newAddr => addressRegistry.put("node-3", newAddr))

			// node-3 catches up with leader via replication loop
			val highestIdx = node1.stateMachine.highestAppliedIndex
			Await.result(node3.listener.awaitApplied(highestIdx), 10.seconds)

			assertEquals(node3.stateMachine.highestAppliedIndex, highestIdx)

			// Subsequent commands submitted via reconnected follower node-3 transparently redirect and commit across all three nodes
			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-3", "node-2"), name = "s5-after-reconnect") { runner =>
				val resp = runner.submit("cmd-after-reconnect", timeout = 5.seconds)
				assertEquals(runner.currentLeaderHint(), Maybe.some("node-1"))
				Await.result(node1.listener.awaitApplied(resp.recordIndex), 5.seconds)
				Await.result(node2.listener.awaitApplied(resp.recordIndex), 5.seconds)
				Await.result(node3.listener.awaitApplied(resp.recordIndex), 5.seconds)
			}
		}
	}

	testWithSchedulingProvider("Scenario 6 - Replication of oversized record batches exceeding control package capacity via out-of-line ByteSource streaming") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		// Constrain peer control package capacity to 4 * 4096 = 16 KiB while allowing client submissions up to 64 KiB
		val constrainedPeerConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1),
			fastRpcTimeout = 5000L,
			snapshotRpcTimeout = 10000L,
			connectTimeout = 4000L,
			unreachableFollowersRetryDelay = 100L,
			replicationLoopRetryDelay = 50L
		)
		withCluster(schedulingDoerProvider, clusterIds, clusterIds.toSet, customBridgeConfig = Some(constrainedPeerConfig)) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node2 = nodes("node-2")
			val node3 = nodes("node-3")

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s6-cmd") { runner =>
				runner.submit("cmd-init", timeout = 5.seconds)
				Await.result(node1.listener.leaderPromise.future, 5.seconds)

				// Disconnect node-3 while committing five 16 KiB commands (~80 KiB catch-up batch, far above stagedBatchInlineThreshold = 1 buffer / 4 KiB and 64 KiB control ring)
				node3.bridge.close()

				val largePayload = "L" * (16 * 1024)
				for i <- 1 to 5 do {
					val resp = runner.submit(s"large-$i-$largePayload", timeout = 5.seconds)
					Await.result(node1.listener.awaitApplied(resp.recordIndex), 5.seconds)
					Await.result(node2.listener.awaitApplied(resp.recordIndex), 5.seconds)
				}
			}

			// Reconnect node-3: leader replicates the entire 80 KiB catch-up batch in a single AppendRecords RPC streamed out-of-line
			node3.restartWithFreshBridge(newAddr => addressRegistry.put("node-3", newAddr))
			val highestIdx = node1.stateMachine.highestAppliedIndex
			Await.result(node3.listener.awaitApplied(highestIdx), 10.seconds)
			assertEquals(node3.stateMachine.highestAppliedIndex, highestIdx)
			assertEquals(node3.stateMachine.appliedCommands.toList, node1.stateMachine.appliedCommands.toList)
		}
	}

	testWithSchedulingProvider("Scenario 7 - Slow StateMachine exceeding fastRpcTimeout with pipelined InstallSnapshot and AppendRecords over TCP") { schedulingDoerProvider =>
		val clusterIds = List("node-1", "node-2", "node-3")
		val tightRpcConfig = ClusterBridgeConfig(
			fastRpcTimeout = 500L,
			snapshotRpcTimeout = 5000L,
			connectTimeout = 4000L,
			unreachableFollowersRetryDelay = 100L,
			replicationLoopRetryDelay = 50L
		)
		withCluster(
			schedulingDoerProvider,
			clusterIds,
			clusterIds.toSet,
			compactionThreshold = 2,
			retentionAfterSnapshot = 1,
			customBridgeConfig = Some(tightRpcConfig),
			stagingInMemoryThreshold = 32
		) { (nodes, addressRegistry, _) =>
			val node1 = nodes("node-1")
			val node3 = nodes("node-3")

			node1.stateMachine.useFileSnapshot = true
			node3.stateMachine.useFileSnapshot = true

			withCommandClient(schedulingDoerProvider, addressRegistry, ListSet("node-1", "node-2", "node-3"), name = "s7-cmd") { runner =>
				runner.submit("cmd-init", timeout = 5.seconds)
				Await.result(node1.listener.leaderPromise.future, 5.seconds)

				// Disconnect node-3 so it falls behind past node-1's compaction offset.
				node3.bridge.close()

				for i <- 1 to 5 do {
					runner.submit(s"cmd-pre-$i", timeout = 10.seconds)
				}

				val deadline = System.currentTimeMillis() + 5000L
				var currentOffset = 1L
				while currentOffset <= 2 && System.currentTimeMillis() < deadline do {
					val p = Promise[RecordIndex]()
					node1.sequencer.run { p.success(node1.workspace.logBufferOffset) }
					currentOffset = Await.result(p.future, 1.second)
					if currentOffset <= 2 then Thread.sleep(50)
				}
				assert(currentOffset > 2, s"Expected logBufferOffset > 2, but was $currentOffset")

				// Inject a 1200ms non-blocking delay (> 500ms fastRpcTimeout) into node-3's StateMachine operations.
				node3.stateMachine.applyCommandDelayMillis = 1200L
				node3.stateMachine.installSnapshotDelayMillis = 1200L

				// Reconnect node-3 and immediately submit pipelined writes while node-3 is applying/installing slowly.
				node3.restartWithFreshBridge(newAddr => addressRegistry.put("node-3", newAddr))
				val post1 = runner.submit("cmd-post-1", timeout = 10.seconds)
				val post2 = runner.submit("cmd-post-2", timeout = 10.seconds)
				Await.result(node1.listener.awaitApplied(post1.recordIndex), 5.seconds)
				Await.result(node1.listener.awaitApplied(post2.recordIndex), 5.seconds)
			}

			val highestIdx = node1.stateMachine.highestAppliedIndex
			Await.result(node3.listener.awaitApplied(highestIdx), 15.seconds)
			assertEquals(node3.stateMachine.highestAppliedIndex, highestIdx)
			assertEquals(node3.stateMachine.appliedCommands.toList, node1.stateMachine.appliedCommands.toList)

			// Verify node-3's retained snapshot FileByteSource remains intact on disk while owned, and deletes upon node stop.
			val snapPromise = Promise[Maybe[SnapshotData[String]]]()
			node3.sequencer.run { snapPromise.success(node3.workspace.latestSnapshot) }
			val maybeSnap = Await.result(snapPromise.future, 1.second)
			assert(maybeSnap.isDefined)
			val stagedSnapshotPathOpt = maybeSnap.get.stateMachineSnapshot match {
				case tracked: node3.TrackedByteSource =>
					tracked.delegate match {
						case fbs: FileByteSource => Some(fbs.path)
						case _ => None
					}
				case fbs: FileByteSource => Some(fbs.path)
				case _ => None
			}
			assert(stagedSnapshotPathOpt.isDefined, s"Expected FileByteSource-backed snapshot on node-3, got ${maybeSnap.get.stateMachineSnapshot}")
			node3.stop()
			stagedSnapshotPathOpt.foreach { path =>
				val deleteDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
				while Files.exists(path) && System.nanoTime() < deleteDeadline do Thread.sleep(10)
				assert(!Files.exists(path), s"Retired snapshot staging file $path was not deleted after node stop.")
			}
		}
	}
}
