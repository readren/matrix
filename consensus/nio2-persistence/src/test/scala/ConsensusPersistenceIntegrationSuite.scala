package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BufferByteSource, ByteSource, Maybe}
import readren.consensus.ConsensusParticipantSdm
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*
import readren.sequencer.{Doer, SchedulingDoer}
import readren.sequencer.providers.StandardSchedulingDp
import readren.serialization.*
import readren.serialization.CommonSerializers.given

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.immutable.ListSet
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** End-to-end 3-node integration tests wiring real [[ConsensusParticipantSdm]] instances directly to [[Nio2PersistenceCdm]] + shared per-node [[WalEngine]]s:
 *  - Single-stream 3-node leader election, command replication, log compaction (`truncatePrefix`), `InstallSnapshot` (`resetLog`) catch-up, and full restart recovery.
 *  - Multi-stream heterogeneous multiplexing: two distinct consensus groups (`SimpleCommand` and `StagedBlobCommand`) sharing one [[WalEngine]] per node.
 *  - Dynamic `ElectorateChange` removing a node, terminal `QUIESCED` + `Workspace.release()`, and `WalEngine.purgeStream` reclaiming decommissioned state. */
class ConsensusPersistenceIntegrationSuite extends FunSuite {

	/** In-memory asynchronous cluster router delivering consensus RPCs between [[DurableConsensusNode]]s belonging to the same consensus group. */
	private final class InMemoryGroupRouter[Cmd <: AnyRef](copyCommand: Cmd => Cmd) {
		private val nodes = new ConcurrentHashMap[String, DurableConsensusNode[Cmd]]()

		def register(node: DurableConsensusNode[Cmd]): Unit = {
			nodes.put(node.nodeId, node)
		}

		def unregister(nodeId: String): Unit = {
			nodes.remove(nodeId)
		}

		def get(nodeId: String): DurableConsensusNode[Cmd] | Null = nodes.get(nodeId)

		def cloneBatchForPeer(batch: IArray[Record]): IArray[Record] = {
			val arr = new Array[Record](batch.length)
			var i = 0
			while i < batch.length do {
				batch(i) match {
					case cr: CommandRecord[Cmd] @unchecked => arr(i) = CommandRecord(cr.term, copyCommand(cr.command))
					case other => arr(i) = other
				}
				i += 1
			}
			IArray.unsafeFromArray(arr)
		}

		def cloneSnapshotForPeer(snap: SnapshotData[String]): SnapshotData[String] = {
			val bytes = readAllBytesSync(snap.stateMachineSnapshot)
			new SnapshotData[String](
				snap.lastIncludedRecordIndex,
				snap.lastIncludedRecordTerm,
				snap.latestElectorateChange,
				snap.latestElectorateChangeIndex,
				BufferByteSource(bytes)
			)
		}
	}

	/** Full [[ConsensusParticipantSdm]] + [[Nio2PersistenceCdm]] test node backed by a real [[WalEngine]] and deterministic in-memory state machine. */
	private final class DurableConsensusNode[Cmd <: AnyRef](
		val nodeId: String,
		val walEngine: WalEngine,
		val streamId: WalStreamId,
		val router: InMemoryGroupRouter[Cmd],
		val initialProbablePeers: ListSet[String],
		override val sequencer: SchedulingDoer,
		val compactionPolicy: WalCompactionPolicy,
		cmdSer: Serializer[Cmd],
		cmdDeser: Deserializer[Cmd],
		extractKey: Cmd => String,
		discardCmd: Cmd => Unit
	) extends ConsensusParticipantSdm with Nio2PersistenceCdm { thisNode =>

		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = Cmd
		override type StateMachineResponse = String

		override given participantIdSerializer: Serializer[String] = summon[Serializer[String]]
		override given participantIdDeserializer: Deserializer[String] = summon[Deserializer[String]]
		override given clientCommandSerializer: Serializer[Cmd] = cmdSer
		override given clientCommandDeserializer: Deserializer[Cmd] = cmdDeser

		override def discardClientCommand(command: Cmd): Unit = discardCmd(command)

		@volatile var inboundPort: ParticipantInboundPort | Null = null
		@volatile var quiescedMotive: Maybe[Try[String]] = Maybe.empty
		@volatile var currentRole: RoleOrdinal = STARTING
		private val appliedLog = new ArrayBuffer[(RecordIndex, String)]()
		private val seenKeys = scala.collection.mutable.HashSet.empty[String]
		private var appliedCount: Int = 0
		private var lastAppliedIndex: RecordIndex = 0L
		private val _snapshotCount = new java.util.concurrent.atomic.AtomicInteger(0)

		/** Total number of `StateMachine.takeSnapshot()` calls executed by this node. */
		def snapshotCount: Int = _snapshotCount.get()

		/** Returns a snapshot of applied `(index, key)` entries (read safely on sequencer). */
		def snapshotAppliedEntries(): List[(RecordIndex, String)] = {
			runOnDoer(sequencer)(appliedLog.toList)
		}

		def latestAppliedCount(): Int = runOnDoer(sequencer)(appliedCount)

		private val stateMachine: StateMachine = new StateMachine {
			override def applyClientCommand(index: RecordIndex, command: Cmd): sequencer.Capture[String] = {
				val key = extractKey(command)
				if seenKeys.add(key) then {
					appliedLog += ((index, key))
					appliedCount += 1
				}
				lastAppliedIndex = index
				sequencer.Keeper(s"ok:$index:$key")
			}

			override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = {
				// Return 0 so ConsensusParticipant installs the durable snapshot and replays uncompacted WAL commands on restart!
				sequencer.Keeper(0L)
			}

			override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] = {
				_snapshotCount.incrementAndGet()
				val sb = new StringBuilder()
				sb.append(appliedCount).append('|')
				var i = 0
				while i < appliedLog.length do {
					if i > 0 then sb.append(',')
					val (idx, key) = appliedLog(i)
					sb.append(idx).append('=').append(key)
					i += 1
				}
				sequencer.Keeper(BufferByteSource(sb.toString.getBytes("UTF-8")))
			}

			override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] = {
				val raw = new String(readAllBytesSync(data), "UTF-8")
				appliedLog.clear()
				seenKeys.clear()
				val sep = raw.indexOf('|')
				if sep >= 0 then {
					appliedCount = raw.substring(0, sep).toInt
					val rest = raw.substring(sep + 1)
					if rest.nonEmpty then {
						val parts = rest.split(",")
						var i = 0
						while i < parts.length do {
							val eqIdx = parts(i).indexOf('=')
							if eqIdx > 0 then {
								val key = parts(i).substring(eqIdx + 1)
								seenKeys.add(key)
								appliedLog += ((parts(i).substring(0, eqIdx).toLong, key))
							}
							i += 1
						}
					}
				}
				sequencer.Capture_unit
			}
		}

		private val bridge: ClusterBridge = new ClusterBridge {
			override val boundParticipantId: String = nodeId
			@volatile private var probablePeers: ListSet[String] = initialProbablePeers - nodeId

			override def getOtherProbableParticipants: ListSet[String] = probablePeers

			override def onActiveElectorateChanged(change: ElectorateChange[String], changeIndex: RecordIndex, roleOrdinal: RoleOrdinal): Unit = {
				probablePeers = ListSet.from(change.newParticipants) - nodeId
			}

			override def onQuiesced(motive: Try[String]): Unit = {
				quiescedMotive = Maybe(motive)
			}

			override def requestWakeUp(reason: WakeUpReason, wakeUpsDone: Int, callback: () => Unit): WakeUpToken = {
				val cancelled = new AtomicBoolean(false)
				val delayMs = math.min(100L, 15L + wakeUpsDone.toLong * 10L)
				val schedule = sequencer.newDelaySchedule(delayMs)
				sequencer.schedule(schedule) { _ =>
					if !cancelled.get() then callback()
				}
				new WakeUpToken {
					override def cancel(): Unit = {
						cancelled.set(true)
						sequencer.cancel(schedule)
					}
				}
			}

			override def setBound(port: ParticipantInboundPort): Unit = {
				inboundPort = port
			}

			override def removeBound(): Unit = {
				inboundPort = null
			}

			private def bridgeCall[R](destId: String)(callOnTarget: (target: DurableConsensusNode[Cmd]) => target.sequencer.Capture[R]): sequencer.Capture[R] = {
				val target = router.get(destId)
				if target eq null then {
					sequencer.Failed(new java.io.IOException(s"Peer $destId is offline"))
				} else {
					new sequencer.Captor[R] { thisCaptor =>
						target.sequencer.run {
							if target.inboundPort eq null then {
								sequencer.run {
									thisCaptor.trapSync(new java.io.IOException(s"Peer $destId not bound"))
									()
								}
							} else {
								try {
									val remoteCap = callOnTarget(target)
									remoteCap.triggerSync(new target.sequencer.MonoObserver[R] {
										override def onSuccess(a: R): Unit = sequencer.run {
											thisCaptor.captureSync(a)
											()
										}
										override def onError(e: Throwable): Unit = sequencer.run {
											thisCaptor.trapSync(e)
											()
										}
									})
								} catch {
									case NonFatal(e) =>
										sequencer.run {
											thisCaptor.trapSync(e)
											()
										}
								}
							}
						}
					}
				}
			}

			extension (destinationId: String) {
				override def howAreYou(inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
					bridgeCall(destinationId) { target =>
						target.inboundPort.nn.onHowAreYou(nodeId, inquirerInfo)
					}
				}

				override def requestBallot(inquirerId: String, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
					bridgeCall(destinationId) { target =>
						target.inboundPort.nn.onRequestBallot(inquirerId, inquirerInfo)
					}
				}

				override def appendRecords(inquirerTerm: Term, prevLogIndex: RecordIndex, prevLogTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
					val cloned = router.cloneBatchForPeer(batch)
					bridgeCall(destinationId) { target =>
						target.inboundPort.nn.onAppendRecords(nodeId, inquirerTerm, prevLogIndex, prevLogTerm, cloned, leaderCommit, termAtLeaderCommit)
					}
				}

				override def installSnapshot(inquirerTerm: Term, snapshot: SnapshotData[String], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): sequencer.Capture[AppendResult] = {
					val clonedSnap = router.cloneSnapshotForPeer(snapshot)
					val clonedBatch = router.cloneBatchForPeer(batch)
					bridgeCall(destinationId) { target =>
						target.inboundPort.nn.onInstallSnapshot(nodeId, inquirerTerm, clonedSnap, clonedBatch, leaderCommit, termAtLeaderCommit)
					}
				}

				override def permitQuiescence(indexOfGrantedSec: RecordIndex): sequencer.Capture[Unit] = {
					val target = router.get(destinationId)
					if target eq null then sequencer.Failed(new java.io.IOException(s"Peer $destinationId is offline"))
					else {
						new sequencer.Captor[Unit] { thisCaptor =>
							target.sequencer.run {
								val port = target.inboundPort
								if port ne null then {
									port.onQuiescencePermitted(nodeId, indexOfGrantedSec)
									sequencer.run {
										thisCaptor.captureSync(())
										()
									}
								} else {
									sequencer.run {
										thisCaptor.trapSync(new java.io.IOException(s"Peer $destinationId not bound"))
										()
									}
								}
							}
						}
					}
				}
			}
		}

		private val listener: NotificationListener = new DefaultNotificationListener {
			override def onBecameLeader(previous: RoleOrdinal, term: Term): Unit = currentRole = LEADER
			override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: String): Unit = currentRole = FOLLOWER
			override def onBecameIsolated(previous: RoleOrdinal, term: Term): Unit = currentRole = ISOLATED
			override def onRetiring(previous: RoleOrdinal, term: Term): Unit = currentRole = RETIRING
			override def onBecameQuiesced(previous: RoleOrdinal, term: Term, motive: Try[String]): Unit = currentRole = QUIESCED
		}

		val storage: DurableStorage = new DurableStorage(walEngine, streamId, Maybe(compactionPolicy))
		@volatile var participant: ConsensusParticipant | Null = null

		def start(seedParticipants: Maybe[Set[String]]): Unit = {
			router.register(this)
			runOnDoer(sequencer) {
				participant = new ConsensusParticipant(bridge, storage, stateMachine, seedParticipants, List(listener))
			}
			assert(eventually(timeoutMs = 5000L)(inboundPort ne null), s"Node $nodeId failed to bind inboundPort")
		}

		def stop(): Unit = {
			router.unregister(nodeId)
			val p = participant
			if p ne null then {
				awaitCapture(sequencer)(p.quiesce())
			}
			assert(eventually(timeoutMs = 5000L)(quiescedMotive.isDefined), s"Node $nodeId did not quiesce on stop()")
		}

		def submitCommand(cmd: Cmd, flag: CommandAttemptFlag): ResponseToClient = {
			awaitCapture(sequencer)(inboundPort.nn.onCommandFromClient(cmd, flag))
		}

		def submitElectorateChange(reqId: String, desired: Set[String]): ElectorateChangeResponse[String] = {
			awaitCapture(sequencer)(inboundPort.nn.requestElectorateChange(reqId, desired))
		}
	}

	/** Submits a client command across `nodes`, following `RedirectTo` / `Unable` hints until `Processed`. */
	private def submitUntilProcessed[Cmd <: AnyRef](nodes: IndexedSeq[DurableConsensusNode[Cmd]], cmdFactory: () => Cmd, maxAttempts: Int = 40): (RecordIndex, String) = {
		var attempt = 0
		var targetIdx = 0
		var flag: CommandAttemptFlag = FIRST_ATTEMPT
		while attempt < maxAttempts do {
			val node = nodes(targetIdx % nodes.length)
			if node.inboundPort ne null then {
				val resp = node.submitCommand(cmdFactory(), flag)
				resp match {
					case node.Processed(idx, content) =>
						return (idx, content)
					case node.RedirectTo(others) =>
						val nextId = others.headOption
						nextId.foreach { id =>
							val found = nodes.indexWhere(_.nodeId == id)
							if found >= 0 then targetIdx = found
						}
						flag = FALLBACK
					case node.Unable(nextFlag, _) =>
						targetIdx = (targetIdx + 1) % nodes.length
						flag = nextFlag
						Thread.sleep(25L)
				}
			} else {
				targetIdx = (targetIdx + 1) % nodes.length
				Thread.sleep(25L)
			}
			attempt += 1
		}
		fail(s"Command did not reach Processed after $maxAttempts attempts")
	}

	test("3-node durable cluster: election, command commits, snapshot compaction, InstallSnapshot catch-up, and full restart recovery") {
		withTempDir("consensus-3node-single-") { dir =>
			withSchedulingDp { dp =>
				val ids = Vector("n1", "n2", "n3")
				val seedSet = ids.toSet
				val peerList = ListSet.from(ids)
				val dirs = ids.map(id => dir.resolve(id))
				val configs = dirs.map(d => WalConfig(walDirectory = d, targetSegmentSize = 32 * 1024L, preallocateSegments = false, maxRetainedSealedSegments = 2))

				val engines = configs.map(WalEngine.open)
				val router = new InMemoryGroupRouter[SimpleCommand](identity)
				val nodes = ids.indices.map { i =>
					new DurableConsensusNode[SimpleCommand](
						nodeId = ids(i),
						walEngine = engines(i),
						streamId = WalStreamId.Default,
						router = router,
						initialProbablePeers = peerList,
						sequencer = dp.provide(s"s-${ids(i)}"),
						compactionPolicy = WalCompactionPolicy.countBased(10, 2),
						cmdSer = summon[Serializer[SimpleCommand]],
						cmdDeser = summon[Deserializer[SimpleCommand]],
						extractKey = c => s"${c.seq}:${c.payload}",
						discardCmd = _ => ()
					)
				}

				try {
					nodes.foreach(_.start(Maybe(seedSet)))

					// Commit 25 commands -> triggers multiple snapshots/compactions across the 3 nodes!
					var seq = 1L
					while seq <= 25L do {
						val s = seq
						val (_, resp) = submitUntilProcessed(nodes, () => SimpleCommand("c1", s, s"val-$s"))
						assert(resp.endsWith(s":$s:val-$s"), s"Unexpected state machine response: $resp")
						seq += 1L
					}

					// Take node n3 offline while n1 + n2 commit 20 more commands (forcing n1/n2 to compact past n3's log!).
					nodes(2).stop()
					engines(2).close()

					while seq <= 45L do {
						val s = seq
						submitUntilProcessed(IndexedSeq(nodes(0), nodes(1)), () => SimpleCommand("c1", s, s"val-$s"))
						seq += 1L
					}

					// Restart node n3 from its durable WAL -> leader must catch n3 up via InstallSnapshot + tail replication!
					val n3EngineRestarted = WalEngine.open(configs(2))
					val n3Restarted = new DurableConsensusNode[SimpleCommand](
						nodeId = "n3",
						walEngine = n3EngineRestarted,
						streamId = WalStreamId.Default,
						router = router,
						initialProbablePeers = peerList,
						sequencer = dp.provide("s-n3-restarted"),
						compactionPolicy = WalCompactionPolicy.countBased(10, 2),
						cmdSer = summon[Serializer[SimpleCommand]],
						cmdDeser = summon[Deserializer[SimpleCommand]],
						extractKey = c => s"${c.seq}:${c.payload}",
						discardCmd = _ => ()
					)
					try {
						n3Restarted.start(Maybe.empty)
						// Commit 5 more commands so the leader replicates/installs snapshot onto n3Restarted.
						while seq <= 50L do {
							val s = seq
							submitUntilProcessed(IndexedSeq(nodes(0), nodes(1), n3Restarted), () => SimpleCommand("c1", s, s"val-$s"))
							seq += 1L
						}
						assert(
							eventually(timeoutMs = 10000L)(n3Restarted.latestAppliedCount() == 50),
							s"Restarted lagging follower n3 did not catch up to 50 applied commands (at ${n3Restarted.latestAppliedCount()})"
						)
						assertEquals(n3Restarted.snapshotAppliedEntries(), nodes(0).snapshotAppliedEntries())

						// Stop ALL 3 nodes cleanly and close all WAL engines.
						nodes(0).stop()
						nodes(1).stop()
						n3Restarted.stop()
					} finally {
						n3EngineRestarted.close()
					}
				} finally {
					engines(0).close()
					engines(1).close()
					if !engines(2).isClosed then engines(2).close()
				}

				// Full 3-node cold restart from disk: verify all 50 commands recovered identically and new commands commit cleanly!
				val recEngines = configs.map(WalEngine.open)
				val recRouter = new InMemoryGroupRouter[SimpleCommand](identity)
				val recNodes = ids.indices.map { i =>
					new DurableConsensusNode[SimpleCommand](
						nodeId = ids(i),
						walEngine = recEngines(i),
						streamId = WalStreamId.Default,
						router = recRouter,
						initialProbablePeers = peerList,
						sequencer = dp.provide(s"rec-${ids(i)}"),
						compactionPolicy = WalCompactionPolicy.countBased(10, 2),
						cmdSer = summon[Serializer[SimpleCommand]],
						cmdDeser = summon[Deserializer[SimpleCommand]],
						extractKey = c => s"${c.seq}:${c.payload}",
						discardCmd = _ => ()
					)
				}
				try {
					recNodes.foreach(_.start(Maybe.empty))
					// Submit command 51 to trigger leader election and full replay across recovered cluster.
					val (_, resp51) = submitUntilProcessed(recNodes, () => SimpleCommand("c1", 51L, "after-cold-restart"))
					assert(resp51.endsWith(":51:after-cold-restart"))
					assert(eventually(timeoutMs = 10000L)(recNodes.forall(_.latestAppliedCount() == 51)))
					assertEquals(recNodes(0).snapshotAppliedEntries(), recNodes(1).snapshotAppliedEntries())
					assertEquals(recNodes(1).snapshotAppliedEntries(), recNodes(2).snapshotAppliedEntries())
					recNodes.foreach(_.stop())
				} finally {
					recEngines.foreach(_.close())
				}
			}
		}
	}

	test("multi-stream heterogeneous multiplexing + dynamic ElectorateChange + terminal QUIESCED + purgeStream") {
		withTempDir("consensus-multi-stream-purge-") { dir =>
			withSchedulingDp { dp =>
				val ids = Vector("n1", "n2", "n3")
				val seedSet = ids.toSet
				val peerList = ListSet.from(ids)
				val configs = ids.map(id => WalConfig(walDirectory = dir.resolve(id), targetSegmentSize = 32 * 1024L, preallocateSegments = false))
				val engines = configs.map(WalEngine.open)

				val streamSimple = WalStreamId(1L)
				val streamBlob = WalStreamId(2L)
				val simpleRouter = new InMemoryGroupRouter[SimpleCommand](identity)
				val blobRouter = new InMemoryGroupRouter[StagedBlobCommand](cmd => new StagedBlobCommand(cmd.id, cmd.label, BufferByteSource(readAllBytesSync(cmd.blob))))

				val simpleNodes = ids.indices.map { i =>
					new DurableConsensusNode[SimpleCommand](
						nodeId = ids(i),
						walEngine = engines(i),
						streamId = streamSimple,
						router = simpleRouter,
						initialProbablePeers = peerList,
						sequencer = dp.provide(s"ms-simple-${ids(i)}"),
						compactionPolicy = WalCompactionPolicy.countBased(8, 2),
						cmdSer = summon[Serializer[SimpleCommand]],
						cmdDeser = summon[Deserializer[SimpleCommand]],
						extractKey = c => s"s:${c.seq}",
						discardCmd = _ => ()
					)
				}
				val blobNodes = ids.indices.map { i =>
					new DurableConsensusNode[StagedBlobCommand](
						nodeId = ids(i),
						walEngine = engines(i),
						streamId = streamBlob,
						router = blobRouter,
						initialProbablePeers = peerList,
						sequencer = dp.provide(s"ms-blob-${ids(i)}"),
						compactionPolicy = WalCompactionPolicy.countBased(8, 2),
						cmdSer = StagedBlobCommand.serializer,
						cmdDeser = StagedBlobCommand.deserializer,
						extractKey = c => s"b:${c.id}:${new String(readAllBytesSync(c.blob))}",
						discardCmd = _.blob.close()
					)
				}

				try {
					simpleNodes.foreach(_.start(Maybe(seedSet)))
					blobNodes.foreach(_.start(Maybe(seedSet)))

					// Commit commands on BOTH heterogeneous consensus groups concurrently sharing ONE WalEngine per node!
					var k = 1L
					while k <= 12L do {
						val idx = k
						submitUntilProcessed(simpleNodes, () => SimpleCommand("c", idx, s"p-$idx"))
						submitUntilProcessed(blobNodes, () => new StagedBlobCommand(idx, s"lbl-$idx", BufferByteSource(s"blob-data-$idx".getBytes("UTF-8"))))
						k += 1L
					}

					// Perform ElectorateChange on streamSimple removing "n3" -> desired set {n1, n2}.
					var ecDone = false
					var attempts = 0
					while !ecDone && attempts < 30 do {
						val leaderOpt = simpleNodes.find(_.currentRole == LEADER).orElse(Some(simpleNodes(0)))
						val resp = leaderOpt.get.submitElectorateChange("remove-n3", Set("n1", "n2"))
						if resp.isTerminal then ecDone = true
						else Thread.sleep(50L)
						attempts += 1
					}
					assert(ecDone, "ElectorateChange removing n3 did not complete")

					// Verify removed node n3 reaches terminal QUIESCED on streamSimple, then purge streamSimple on n3's WalEngine!
					assert(eventually(timeoutMs = 10000L)(simpleNodes(2).currentRole == QUIESCED && simpleNodes(2).quiescedMotive.isDefined), "Removed node n3 did not reach terminal QUIESCED")
					awaitPurge(engines(2), streamSimple)

					// Stop remaining nodes and close engines.
					simpleNodes(0).stop()
					simpleNodes(1).stop()
					blobNodes.foreach(_.stop())
				} finally {
					engines.foreach(_.close())
				}

				// Reopen n3's WalEngine: streamSimple must be GONE (purged!), while streamBlob on the SAME WalEngine must survive 100% intact!
				val n3Rec = WalEngine.open(configs(2))
				try {
					assert(!n3Rec.recoveredStreamIds.contains(streamSimple), "Purged streamSimple must not reappear after restart")
					assert(n3Rec.recoveredStreamIds.contains(streamBlob), "Co-located streamBlob must survive streamSimple purge intact")
				} finally n3Rec.close()
			}
		}
	}

	test("storage-aware aging-segment compaction prevents snow-plowing a slow stream while dormant stream still falls back to relocation") {
		withTempDir("consensus-anti-snowplow-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 16 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 2,
					walReclamationThresholdBytes = 256 * 1024L,
					relocationLiveByteRatioThreshold = 0.5,
					maxRelocationBytesPerRollover = 1024 * 1024L
				)
				val engine = WalEngine.open(cfg)
				val slowSid = WalStreamId(1L)
				val hotSid = WalStreamId(2L)
				val dormantSid = WalStreamId(3L)

				val slowRouter = new InMemoryGroupRouter[SimpleCommand](identity)
				val hotRouter = new InMemoryGroupRouter[SimpleCommand](identity)
				val slowPolicy = WalCompactionPolicy.storageAware(
					maxCompactableRecords = 1000,
					maxCompactableBytes = 32L * 1024L * 1024L,
					defaultRetention = 10,
					earlyCompactionSegmentAge = 1L,
					earlyCompactionMinBytes = 1024L
				)
				val hotPolicy = WalCompactionPolicy.countBased(maxCompactableRecords = 10, retentionCount = 1)

				val slowNode = new DurableConsensusNode[SimpleCommand](
					nodeId = "slow-1",
					walEngine = engine,
					streamId = slowSid,
					router = slowRouter,
					initialProbablePeers = ListSet("slow-1"),
					sequencer = dp.provide("slow-seq"),
					compactionPolicy = slowPolicy,
					cmdSer = summon[Serializer[SimpleCommand]],
					cmdDeser = summon[Deserializer[SimpleCommand]],
					extractKey = c => s"slow:${c.seq}",
					discardCmd = _ => ()
				)
				val hotNode = new DurableConsensusNode[SimpleCommand](
					nodeId = "hot-1",
					walEngine = engine,
					streamId = hotSid,
					router = hotRouter,
					initialProbablePeers = ListSet("hot-1"),
					sequencer = dp.provide("hot-seq"),
					compactionPolicy = hotPolicy,
					cmdSer = summon[Serializer[SimpleCommand]],
					cmdDeser = summon[Deserializer[SimpleCommand]],
					extractKey = c => s"hot:${c.seq}",
					discardCmd = _ => ()
				)

				try {
					// Seed a genuinely dormant stream on segment 1 (zero consensus participant running) so it relies on RolloverRelocator fallback.
					val dormantHost = new SimplePersistenceHost(dp.provide("dormant-seq"))
					val dormantSt = new dormantHost.DurableStorage(engine, dormantSid)
					val dormantWs = awaitCapture(dormantHost.sequencer)(dormantSt.load)
					awaitCapture(dormantHost.sequencer) {
						dormantWs.setTermAndVote(1.asInstanceOf[Term], Maybe("d-1"))
						dormantWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("d", 1L, "dormant-" + ("z" * 200))))
						dormantSt.save(dormantWs)
					}
					awaitCapture(dormantHost.sequencer)(dormantWs.release())

					// Start single-node slow and hot consensus participants sharing the same WalEngine.
					slowNode.start(Maybe(Set("slow-1")))
					hotNode.start(Maybe(Set("hot-1")))

					// Slow stream commits 3 records totaling > 1 KiB (far below maxCompactableRecords = 1000).
					for s <- 1L to 3L do {
						submitUntilProcessed(IndexedSeq(slowNode), () => SimpleCommand("slow", s, "p" * 400))
					}
					assertEquals(slowNode.snapshotCount, 0, "Slow stream must not compact on segment 1 before sibling rollovers")

					// Hot stream drives segment rollovers until segment 1 ages past earlyCompactionSegmentAge = 1.
					var hSeq = 1L
					while engine.currentActiveSegmentId < 2L do {
						submitUntilProcessed(IndexedSeq(hotNode), () => SimpleCommand("hot", hSeq, "h" * 1000))
						hSeq += 1L
					}

					// Commit one more slow command on segment 2: Aging-Segment Rule must trigger early compaction (0 retention) BEFORE relocation runs!
					val relocatedBeforeSlowCompaction = engine.relocatedRecordCount
					submitUntilProcessed(IndexedSeq(slowNode), () => SimpleCommand("slow", 4L, "q" * 400))
					assert(eventually(timeoutMs = 5000L)(slowNode.snapshotCount >= 1), "Slow stream must compact early via Aging-Segment Rule")
					assertEquals(engine.relocatedRecordCount, relocatedBeforeSlowCompaction, "Slow stream must unpin segment 1 via early compaction without relocating its records")

					// Continue driving hot stream rollovers so RolloverRelocator relocates the genuinely dormant stream off segment 1 and reclaims segment 1.
					val seg1Path = WalEngine.segmentPath(dir, 1L)
					while Files.exists(seg1Path) && hSeq < 150L do {
						submitUntilProcessed(IndexedSeq(hotNode), () => SimpleCommand("hot", hSeq, "h" * 1000))
						hSeq += 1L
					}
					assert(eventually(timeoutMs = 5000L)(!Files.exists(seg1Path)), "Dormant stream must be relocated off segment 1 so segment 1 is reclaimed")
					assertEquals(engine.relocatedRecordCount, 1L, "Strictly the single dormant record must be relocated off segment 1; slow stream must have zero relocated records")
					assert(engine.relocatedAnchorCount >= 1L, "Expected fallback metadata-anchor relocation for the dormant stream")

					// Run a second slow + hot rollover cycle and verify the slow stream compacts early again without relocating any slow-stream records.
					val segForSecondSlowBatch = engine.currentActiveSegmentId
					val relocatedBeforeSecondCycle = engine.relocatedRecordCount
					for s <- 5L to 7L do {
						submitUntilProcessed(IndexedSeq(slowNode), () => SimpleCommand("slow", s, "r" * 400))
					}
					while engine.currentActiveSegmentId <= segForSecondSlowBatch && hSeq < 250L do {
						submitUntilProcessed(IndexedSeq(hotNode), () => SimpleCommand("hot", hSeq, "h" * 1000))
						hSeq += 1L
					}
					submitUntilProcessed(IndexedSeq(slowNode), () => SimpleCommand("slow", 8L, "s" * 400))
					assert(eventually(timeoutMs = 5000L)(slowNode.snapshotCount >= 2), "Slow stream must compact early again on the second aging-segment cycle")
					assertEquals(engine.relocatedRecordCount, relocatedBeforeSecondCycle, "Second slow-stream cycle must unpin via early compaction without relocating slow-stream records")

					slowNode.stop()
					hotNode.stop()
				} finally engine.close()

				val recEngine = WalEngine.open(cfg)
				try {
					assert(recEngine.recoveredStreamIds.contains(slowSid))
					assert(recEngine.recoveredStreamIds.contains(hotSid))
					assert(recEngine.recoveredStreamIds.contains(dormantSid))
				} finally recEngine.close()
			}
		}
	}

	test("byte-triggered compaction evicts large StagedBlobCommand in one snapshot without thrashing and reclaims segments") {
		withTempDir("consensus-byte-compaction-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 16 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 2
				)
				val engine = WalEngine.open(cfg)
				val sid = WalStreamId(42L)
				val router = new InMemoryGroupRouter[StagedBlobCommand](cmd => new StagedBlobCommand(cmd.id, cmd.label, BufferByteSource(readAllBytesSync(cmd.blob))))
				val policy = WalCompactionPolicy.storageAware(
					maxCompactableRecords = 1000,
					maxCompactableBytes = 12L * 1024L,
					defaultRetention = 10,
					earlyCompactionSegmentAge = 10L,
					earlyCompactionMinBytes = 100L * 1024L * 1024L
				)
				val node = new DurableConsensusNode[StagedBlobCommand](
					nodeId = "b-1",
					walEngine = engine,
					streamId = sid,
					router = router,
					initialProbablePeers = ListSet("b-1"),
					sequencer = dp.provide("byte-seq"),
					compactionPolicy = policy,
					cmdSer = StagedBlobCommand.serializer,
					cmdDeser = StagedBlobCommand.deserializer,
					extractKey = c => s"b:${c.id}",
					discardCmd = _.blob.close()
				)

				try {
					node.start(Maybe(Set("b-1")))

					// Commit 3 small blob commands (far below maxCompactableRecords = 1000 and maxCompactableBytes = 12 KiB).
					for i <- 1L to 3L do {
						submitUntilProcessed(IndexedSeq(node), () => new StagedBlobCommand(i, s"s-$i", BufferByteSource("tiny".getBytes("UTF-8"))))
					}
					assertEquals(node.snapshotCount, 0)

					// Commit 1 large 14 KiB blob command backed by an ephemeral deleteOnClose staging file -> immediate staging unlink + exactly one byte-footprint snapshot with 0 retention.
					val stagingDir = dir.resolve("staging")
					Files.createDirectories(stagingDir)
					val (stagingPath, stagedSource) = createStagedFileSource(stagingDir, "large-4.bin", new Array[Byte](14 * 1024))
					submitUntilProcessed(IndexedSeq(node), () => new StagedBlobCommand(4L, "large-4", stagedSource))
					assert(eventually(timeoutMs = 5000L)(!Files.exists(stagingPath)), "Ephemeral staging file must be unlinked immediately after WAL re-anchoring")
					assert(eventually(timeoutMs = 5000L)(node.snapshotCount == 1), s"Expected 1 snapshot after large blob command, got ${node.snapshotCount}")

					// Commit 3 follow-up 2 KiB blob commands (total ~6 KiB < 12 KiB threshold, so no second compaction); the first command alone overflows the remaining ~1.5 KiB on segment 1, pushing all three onto segment 2 so zero live WalSliceByteSource leases remain on segment 1.
					for i <- 5L to 7L do {
						submitUntilProcessed(IndexedSeq(node), () => new StagedBlobCommand(i, s"s-$i", BufferByteSource(new Array[Byte](2 * 1024))))
					}
					Thread.sleep(100L)
					assertEquals(node.snapshotCount, 1, "Follow-up commands below byte threshold must not thrash snapshots after large payload eviction")
					assert(engine.currentActiveSegmentId >= 2L, s"Expected follow-up commands to roll onto segment >= 2, got active=${engine.currentActiveSegmentId}")

					// Drive a sibling stream across segment rollovers so segment 1 seals and verify segment 1 is deleted from disk (confirming WalSliceByteSource leases were released).
					val hotHost = new SimplePersistenceHost(dp.provide("byte-hot-seq"))
					val hotSt = new hotHost.DurableStorage(engine, WalStreamId(99L))
					val hotWs = awaitCapture(hotHost.sequencer)(hotSt.load)
					val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec-hot", 1.asInstanceOf[Term], Set("h"), Set("h"))
					val seg1Path = WalEngine.segmentPath(dir, 1L)
					var hotSeq = 1L
					while Files.exists(seg1Path) && hotSeq < 150L do {
						awaitCapture(hotHost.sequencer) {
							hotWs.setCurrentTerm(1.asInstanceOf[Term])
							hotWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("hot", hotSeq, "h" * 1000)))
							hotSt.save(hotWs)
						}
						if hotSeq % 10L == 0L then {
							awaitCapture(hotHost.sequencer) {
								hotWs.truncatePrefix(SnapshotData(hotSeq, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(s"hs-$hotSeq".getBytes)))
								hotSt.save(hotWs)
							}
						}
						hotSeq += 1L
					}
					val remainingLogs = Files.list(dir).filter(_.getFileName.toString.endsWith(".log")).map(_.getFileName.toString).toList
					assert(
						eventually(timeoutMs = 5000L)(!Files.exists(seg1Path)),
						s"Segment 1 must be reclaimed from disk once large payload is evicted and leases drain (active=${engine.currentActiveSegmentId}, rollovers=${engine.rolloverCount}, relocAnchors=${engine.relocatedAnchorCount}, relocRecords=${engine.relocatedRecordCount}, hotSeq=$hotSeq, logs=$remainingLogs)"
					)
					awaitCapture(hotHost.sequencer)(hotWs.release())

					node.stop()
				} finally engine.close()

				// Cold restart recovery must restore all 7 applied commands cleanly and accept command 8.
				val recEngine = WalEngine.open(cfg)
				val recNode = new DurableConsensusNode[StagedBlobCommand](
					nodeId = "b-1",
					walEngine = recEngine,
					streamId = sid,
					router = router,
					initialProbablePeers = ListSet("b-1"),
					sequencer = dp.provide("byte-seq-rec"),
					compactionPolicy = policy,
					cmdSer = StagedBlobCommand.serializer,
					cmdDeser = StagedBlobCommand.deserializer,
					extractKey = c => s"b:${c.id}",
					discardCmd = _.blob.close()
				)
				try {
					recNode.start(Maybe.empty)
					submitUntilProcessed(IndexedSeq(recNode), () => new StagedBlobCommand(8L, "after-restart", BufferByteSource("tiny".getBytes("UTF-8"))))
					assert(eventually(timeoutMs = 5000L)(recNode.latestAppliedCount() == 8), s"Expected 8 applied commands after cold restart, got ${recNode.latestAppliedCount()}")
					recNode.stop()
				} finally recEngine.close()
			}
		}
	}

	test("uncommitted large StagedBlobCommand in WAL tail does not trigger snapshot thrashing until committed and applied") {
		withTempDir("consensus-unapplied-tail-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 32 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				val sid = WalStreamId(77L)
				val router = new InMemoryGroupRouter[StagedBlobCommand](cmd => new StagedBlobCommand(cmd.id, cmd.label, BufferByteSource(readAllBytesSync(cmd.blob))))
				val policy = WalCompactionPolicy.storageAware(
					maxCompactableRecords = 1000,
					maxCompactableBytes = 12L * 1024L,
					defaultRetention = 10,
					earlyCompactionSegmentAge = 10L,
					earlyCompactionMinBytes = 100L * 1024L * 1024L
				)
				val follower = new DurableConsensusNode[StagedBlobCommand](
					nodeId = "n2",
					walEngine = engine,
					streamId = sid,
					router = router,
					initialProbablePeers = ListSet("n1", "n2"),
					sequencer = dp.provide("tail-follower-seq"),
					compactionPolicy = policy,
					cmdSer = StagedBlobCommand.serializer,
					cmdDeser = StagedBlobCommand.deserializer,
					extractKey = c => s"b:${c.id}",
					discardCmd = _.blob.close()
				)
				try {
					follower.start(Maybe(Set("n1", "n2")))
					val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec-1", 1.asInstanceOf[Term], Set("n1", "n2"), Set("n1", "n2"))
					val batch = IArray[Record](
						ec,
						CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(1L, "s1", BufferByteSource("tiny".getBytes("UTF-8")))),
						CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(2L, "s2", BufferByteSource("tiny".getBytes("UTF-8")))),
						CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(3L, "huge-3", BufferByteSource(new Array[Byte](14 * 1024))))
					)
					// Commit indices 1..3 while leaving the 14 KiB command at index 4 durably persisted but uncommitted/unapplied.
					val res1 = awaitCapture(follower.sequencer)(
						follower.inboundPort.nn.onAppendRecords("n1", 1.asInstanceOf[Term], 0L, PRE_INIT, batch, 3L, 1.asInstanceOf[Term])
					)
					assert(res1.isInstanceOf[AppendResult_Accepted], s"Expected accepted AppendRecords, got $res1")
					assert(eventually(timeoutMs = 5000L)(follower.latestAppliedCount() == 2))
					Thread.sleep(150L)
					assertEquals(follower.snapshotCount, 0, "Durable uncommitted 14 KiB tail entry must not trigger compaction")

					// Advance commitIndex to 4L -> huge-3 applies and triggers exactly one byte-footprint snapshot.
					val res2 = awaitCapture(follower.sequencer)(
						follower.inboundPort.nn.onAppendRecords("n1", 1.asInstanceOf[Term], 4L, 1.asInstanceOf[Term], IArray.empty, 4L, 1.asInstanceOf[Term])
					)
					assert(res2.isInstanceOf[AppendResult_Accepted])
					assert(eventually(timeoutMs = 5000L)(follower.latestAppliedCount() == 3))
					assert(eventually(timeoutMs = 5000L)(follower.snapshotCount == 1), s"Expected 1 snapshot after committing huge-3, got ${follower.snapshotCount}")

					// Commit one more small command -> must not thrash snapshots.
					val res3 = awaitCapture(follower.sequencer)(
						follower.inboundPort.nn.onAppendRecords(
							"n1",
							1.asInstanceOf[Term],
							4L,
							1.asInstanceOf[Term],
							IArray(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(4L, "s4", BufferByteSource("tiny".getBytes("UTF-8"))))),
							5L,
							1.asInstanceOf[Term]
						)
					)
					assert(res3.isInstanceOf[AppendResult_Accepted])
					assert(eventually(timeoutMs = 5000L)(follower.latestAppliedCount() == 4))
					Thread.sleep(100L)
					assertEquals(follower.snapshotCount, 1, "Follow-up small command must not re-trigger snapshot compaction")

					follower.stop()
				} finally engine.close()
			}
		}
	}
}
