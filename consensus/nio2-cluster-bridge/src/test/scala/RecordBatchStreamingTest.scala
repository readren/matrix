package readren.consensus
package bridge.nio2

import munit.ScalaCheckSuite
import readren.common.*
import readren.consensus.ConsensusWireTypesCdm
import readren.consensus.protocol.*
import readren.channel.nio2.{PipelinedTransmitter, Receiver, RingLengthExceededException}
import readren.channel.nio2.RingLength
import readren.serialization.*
import readren.serialization.CommonSerializers.given
import readren.channel.nio2.{ChannelId, ChannelOrigin}
import readren.sequencer.SchedulingDoer

import java.io.IOException
import java.net.{InetSocketAddress, SocketAddress}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler, ReadableByteChannel}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Comparator
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{TimeUnit, *}
import scala.collection.immutable.ListSet
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.uninitialized
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}

class RecordBatchStreamingTest extends ScalaCheckSuite with SchedulingDoerProviderSuiteSupport {

	override val munitTimeout: Duration = 60.seconds

	private def assertEventuallyDeleted(path: Path, timeoutMillis: Long = 5000L): Unit = {
		val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
		while Files.exists(path) && System.nanoTime() < deadline do Thread.sleep(5)
		assert(!Files.exists(path), s"Temporary staging file $path was not asynchronously deleted within ${timeoutMillis}ms")
	}

	object WireTestSdm extends ConsensusWireTypesCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String
	}

	private val strSerializer: Serializer[String] = summon
	private val strDeserializer: Deserializer[String] = summon

	private val wireProtocol = new TestClusterWireProtocol(WireTestSdm)
	import wireProtocol.{*, given}

	private inline def term(i: Int): Term = i.asInstanceOf[Term]

	//// 1. Transport-Generic Primitives Unit Tests ////

	test("ChunkedBufferByteSource supports multi-chunk reads, independent sessions, transferTo, and synchronous AsyncReader contract") {
		val chunk1 = ByteBuffer.wrap("Hello, ".getBytes(StandardCharsets.UTF_8))
		val chunk2 = ByteBuffer.wrap("chunked ".getBytes(StandardCharsets.UTF_8))
		val chunk3 = ByteBuffer.wrap("world!".getBytes(StandardCharsets.UTF_8))
		val source = ChunkedBufferByteSource(IArray(chunk1, chunk2, chunk3))
		val expectedBytes = "Hello, chunked world!".getBytes(StandardCharsets.UTF_8)

		assertEquals(source.size, expectedBytes.length.toLong)

		// 1. AsyncReader synchronous contract: never invokes CompletionHandler inline, returns bytes read >= 0 or -1 on EOF
		val reader1 = source.openAsyncReader()
		val reader2 = source.openAsyncReader()
		val handlerCalledInline = new AtomicBoolean(false)
		val forbiddenHandler = new CompletionHandler[Integer, Null] {
			override def completed(result: Integer, attachment: Null): Unit = handlerCalledInline.set(true)
			override def failed(exc: Throwable, attachment: Null): Unit = handlerCalledInline.set(true)
		}

		val acc1 = new ArrayBuffer[Byte]()
		val smallDst = ByteBuffer.allocate(5)
		var status = 0
		while {
			smallDst.clear()
			status = reader1.read(smallDst, null, forbiddenHandler)
			status > 0
		} do {
			smallDst.flip()
			while smallDst.hasRemaining do acc1.addOne(smallDst.get())
		}
		assertEquals(status, -1)
		assert(!handlerCalledInline.get(), "ChunkedBufferByteSource.AsyncReader must never invoke CompletionHandler inline")
		assertEquals(acc1.toSeq, expectedBytes.toSeq)

		// 2. Concurrent second reader session is completely independent of reader1's exhausted cursor
		val fullDst = ByteBuffer.allocate(64)
		val read2Count = reader2.read(fullDst, null, forbiddenHandler)
		assertEquals(read2Count, expectedBytes.length)
		fullDst.flip()
		val arr2 = new Array[Byte](fullDst.remaining())
		fullDst.get(arr2)
		assertEquals(arr2.toSeq, expectedBytes.toSeq)

		reader1.close()
		reader2.close()
		intercept[ClosedChannelException] {
			reader1.read(ByteBuffer.allocate(4), null, forbiddenHandler)
		}

		// 3. openChannel and transferTo
		val channel = source.openChannel()
		val chDst = ByteBuffer.allocate(expectedBytes.length)
		var totalChRead = 0
		while chDst.hasRemaining do {
			val n = channel.read(chDst)
			assert(n > 0)
			totalChRead += n
		}
		assertEquals(totalChRead, expectedBytes.length)
		assertEquals(channel.read(ByteBuffer.allocate(1)), -1)
		channel.close()

		val sinkBuffer = ByteBuffer.allocate(expectedBytes.length)
		val writable = new java.nio.channels.WritableByteChannel {
			override def write(src: ByteBuffer): Int = {
				val n = src.remaining()
				sinkBuffer.put(src)
				n
			}
			override def isOpen: Boolean = true
			override def close(): Unit = ()
		}
		assertEquals(source.transferTo(writable), expectedBytes.length.toLong)
		sinkBuffer.flip()
		val transferredBytes = new Array[Byte](sinkBuffer.remaining())
		sinkBuffer.get(transferredBytes)
		assertEquals(transferredBytes.toSeq, expectedBytes.toSeq)
	}

	test("ChunkedHeapWriter grows across chunk boundaries and enforces exact maxEncodedBytes limit") {
		val writer = new ChunkedHeapWriter(ProtocolVersion(1), chunkCapacity = 16, maxEncodedBytes = 30L)
		writer.putLong(0x0102030405060708L) // 8 bytes
		writer.putLong(0x1112131415161718L) // 16 bytes (fills chunk 1)
		writer.putInt(0x21222324)           // 20 bytes (allocates chunk 2)
		val tenBytes = Array.tabulate[Byte](10)(i => (i + 1).toByte)
		writer.putBytes(tenBytes)           // 30 bytes (exact limit)
		assertEquals(writer.totalBytesWritten, 30L)

		// Writing 1 more byte beyond 30L must fail with SerializationException
		intercept[Serializer.SerializationException] {
			writer.putByte(1: Byte)
		}

		val payload = writer.finish()
		assertEquals(payload.byteLength, 30L)
		val source = new ChunkedBufferByteSource(payload.chunks, payload.byteLength)
		val ch = source.openChannel()
		val reader = new ReadableChannelReader(ch, payload.byteLength, ProtocolVersion(1), transferBufferCapacity = 7)
		assertEquals(reader.readLong(), 0x0102030405060708L)
		assertEquals(reader.readLong(), 0x1112131415161718L)
		assertEquals(reader.readInt(), 0x21222324)
		assertEquals(reader.readBytes(10).toSeq, tenBytes.toSeq)
		reader.requireFullyConsumed()
		ch.close()
	}

	test("NestedScopeReader and ReadableChannelReader enforce region bounds, requireFullyConsumed, and support > Int.MaxValue stream bounds") {
		val writer = new ChunkedHeapWriter(ProtocolVersion(1), chunkCapacity = 64)
		writer.putInt(42)
		writer.putInt(99)
		val payload = writer.finish()
		assertEquals(payload.byteLength, 8L)

		val source = new ChunkedBufferByteSource(payload.chunks, payload.byteLength)
		val ch = source.openChannel()
		val channelReader = new ReadableChannelReader(ch, payload.byteLength, ProtocolVersion(1))
		val nested = new NestedScopeReader(channelReader, byteLength = 4)
		assertEquals(nested.readInt(), 42)
		nested.requireFullyConsumed()

		// Over-reading nested scope must throw LengthExceedsRemainingBytesException
		intercept[Deserializer.LengthExceedsRemainingBytesException] {
			nested.readByte()
		}

		// Under-consuming channelReader must fail requireFullyConsumed
		intercept[Deserializer.DeserializationException] {
			channelReader.requireFullyConsumed()
		}
		assertEquals(channelReader.readInt(), 99)
		channelReader.requireFullyConsumed()
		ch.close()

		// Synthetic > Int.MaxValue stream length clamping check without allocating 2 GiB
		val syntheticHugeSize = Int.MaxValue.toLong + 5000L
		val syntheticChannel = new ReadableByteChannel {
			override def read(dst: ByteBuffer): Int = {
				val n = dst.remaining()
				while dst.hasRemaining do dst.put(0: Byte)
				n
			}
			override def isOpen: Boolean = true
			override def close(): Unit = ()
		}
		val hugeReader = new ReadableChannelReader(syntheticHugeSizeChannel(syntheticChannel), syntheticHugeSize, ProtocolVersion(1))
		assertEquals(hugeReader.remainingStreamBytes, syntheticHugeSize)
		assertEquals(hugeReader.remainingContentBytes, Int.MaxValue)
		assertEquals(hugeReader.readLong(), 0L)
		assertEquals(hugeReader.remainingStreamBytes, syntheticHugeSize - 8L)
	}

	private def syntheticHugeSizeChannel(ch: ReadableByteChannel): ReadableByteChannel = ch

	//// 2. RecordBatch Wire Formats & Deduplication Scope Isolation Tests ////

	test("InstallSnapshot with preceding SnapshotData[P] references round-trips losslessly across EnclosingInlineArray, IsolatedInlineSlice, and IsolatedOutOfLineStream") {
		val p1 = new String("node-alpha")
		val p2 = new String("node-beta")
		val p3 = new String("node-gamma")

		// SnapshotData references p1 and p2 BEFORE the batch is serialized
		val snapshotElectorate = SoleElectorateChange[String](term(2), "snap-ec", term(1), Set(p1), Set(p1, p2))
		val snapPayloadBytes = "snapshot-binary-state".getBytes(StandardCharsets.UTF_8)

		val batchRecords: IArray[Record] = IArray(
			CommandRecord(term(3), "cmd-after-snap-1"),
			JointElectorateChange[String](term(3), "batch-ec-1", Set(p1, p2), Set(p1, p2, p3)),
			SoleElectorateChange[String](term(3), "batch-ec-1", term(3), Set(p1, p2), Set(p1, p2, p3)),
			LeaderTransition(term(3)),
			CommandRecord(term(3), "cmd-after-snap-2")
		)

		val encodedBatch = RecordBatchCodec.encode(batchRecords, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)

		// Placement boundary check
		val exactInline = RecordBatchCodec.place(encodedBatch, encodedBatch.byteLength.toInt)
		assert(exactInline.isInstanceOf[RecordBatch.EncodedInline])
		val oneByteOver = RecordBatchCodec.place(encodedBatch, encodedBatch.byteLength.toInt - 1)
		assert(oneByteOver.isInstanceOf[RecordBatch.EncodedOutOfLine])

		val variants: List[(String, RecordBatch)] = List(
			"EnclosingInlineArray (RecordBatch.Records)" -> RecordBatch.Records(batchRecords),
			"IsolatedInlineSlice (RecordBatch.EncodedInline)" -> RecordBatch.EncodedInline(encodedBatch),
			"IsolatedOutOfLineStream (RecordBatch.EncodedOutOfLine)" -> RecordBatch.EncodedOutOfLine(encodedBatch.toByteSource, encodedBatch.nestedByteSources)
		)

		for (label, recordBatchVariant) <- variants do {
			val msg: ClusterWireMessage = new InstallSnapshot(
				correlationId = CorrelationId(77.toShort),
				inquirerTerm = term(3),
				snapshot = SnapshotData[String](
					lastIncludedRecordIndex = 100L,
					lastIncludedRecordTerm = term(2),
					latestElectorateChange = snapshotElectorate,
					latestElectorateChangeIndex = 95L,
					stateMachineSnapshot = new BufferByteSource(ByteBuffer.wrap(snapPayloadBytes))
				),
				batch = recordBatchVariant,
				leaderCommit = 102L,
				termAtLeaderCommit = term(3)
			)

			val writer = new ChunkedHeapWriter(ProtocolVersion(1))
			clusterWireMessageSerializer.serialize(msg, writer)
			val payload = writer.finish()
			val ch = new ChunkedBufferByteSource(payload.chunks, payload.byteLength).openChannel()
			val reader = new ReadableChannelReader(ch, payload.byteLength, ProtocolVersion(1), nestedByteSources = payload.nestedByteSources)
			val decodedMsg = clusterWireMessageDeserializer.deserialize(reader).asInstanceOf[InstallSnapshot]
			reader.requireFullyConsumed()
			ch.close()

			try {
				assertEquals(decodedMsg.snapshot.latestElectorateChange, snapshotElectorate, s"Snapshot electorate mismatch in $label")
				val decodedRecords: IArray[Record] = decodedMsg.batch match {
					case RecordBatch.Records(r) => r
					case RecordBatch.EncodedOutOfLine(source, nestedSources) =>
						try {
							RecordBatchCodec.decodeOutOfLine(source, nestedSources, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordDeserializer)
						} finally {
							nestedSources.foreach(_.close())
							source.close()
						}
					case other => fail(s"Unexpected decoded RecordBatch variant in $label: $other")
				}
				assertEquals(decodedRecords.toSeq, batchRecords.toSeq, s"Decoded records mismatch in $label")
			} finally {
				decodedMsg.snapshot.stateMachineSnapshot.close()
			}
		}
	}

	//// 3. Nio2ClusterBridge End-to-End Streaming, Ordering, Fail-Fast & Teardown Tests ////

	private class BridgeHarnessNode(
		val nodeId: String,
		val schedulerDp: SchedulingDoerProvider,
		val addressMap: ConcurrentHashMap[String, SocketAddress],
		override val bridgeConfig: ClusterBridgeConfig,
		val customExecutorFactory: Option[String => ExecutorService] = None
	) extends Nio2ClusterBridgeCdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String

		override val sequencer: SchedulingDoer = schedulerDp.provide(s"seq-$nodeId")

		override given participantIdSerializer: Serializer[ParticipantId] = strSerializer
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
		override given clientCommandSerializer: Serializer[ClientCommand] = strSerializer
		override given clientCommandDeserializer: Deserializer[ClientCommand] = strDeserializer
		override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = strSerializer

		override def contactAddressOf(id: ParticipantId): SocketAddress =
			addressMap.getOrDefault(id, new InetSocketAddress("127.0.0.1", 0))

		override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

		override protected def newBatchCodecExecutor(participantId: ParticipantId): ExecutorService =
			customExecutorFactory.map(_(participantId)).getOrElse(super.newBatchCodecExecutor(participantId))

		val bridge: Nio2ClusterBridge = new Nio2ClusterBridge(nodeId)

		val receivedAppendBatches: CopyOnWriteArrayList[(Long, Seq[Record])] = new CopyOnWriteArrayList()
		val receivedSnapshots: CopyOnWriteArrayList[(Long, Array[Byte], Seq[Record])] = new CopyOnWriteArrayList()

		object StubParticipantInboundPort extends ParticipantInboundPort {
			override def onHowAreYou(inquirerId: String, inquirerInfo: StateInfo): sequencer.Capture[StateInfo] = {
				sequencer.checkWithin()
				sequencer.Keeper(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
			}

			override def onRequestBallot(inquirerId: String, inquirerInfo: StateInfo): sequencer.Capture[Ballot] = {
				sequencer.checkWithin()
				sequencer.Keeper(Ballot(term(1), true, ER_CANDIDATE))
			}

			override def onAppendRecords(
				inquirerId: String,
				inquirerTerm: Term,
				prevLogIndex: RecordIndex,
				prevLogTerm: Term,
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				sequencer.checkWithin()
				receivedAppendBatches.add((prevLogIndex, batch.toSeq))
				sequencer.Keeper(new AppendResult_Accepted(inquirerTerm, FOLLOWER))
			}

			override def onInstallSnapshot(
				inquirerId: String,
				inquirerTerm: Term,
				snapshot: SnapshotData[String],
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				sequencer.checkWithin()
				val ch = snapshot.stateMachineSnapshot.openChannel()
				val snapBytes = new Array[Byte](snapshot.stateMachineSnapshot.size.toInt)
				try {
					val buf = ByteBuffer.wrap(snapBytes)
					while buf.hasRemaining do ch.read(buf)
				} finally {
					ch.close()
					snapshot.stateMachineSnapshot.close()
				}
				receivedSnapshots.add((snapshot.lastIncludedRecordIndex, snapBytes, batch.toSeq))
				sequencer.Keeper(new AppendResult_Accepted(inquirerTerm, FOLLOWER))
			}

			override def onQuiescencePermitted(leaderId: String, indexOfGrantedSec: RecordIndex): Unit = {
				sequencer.checkWithin()
			}

			override def onCommandFromClient(command: String, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] = {
				sequencer.checkWithin()
				sequencer.Keeper(Processed(1L, s"ok:$command"))
			}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[String]): sequencer.Capture[ElectorateChangeResponse[String]] = {
				sequencer.checkWithin()
				sequencer.Keeper(ElectorateChangeResponse.SuccessfullyChanged(1L))
			}
		}

		def start(): Unit = {
			bridge.setBound(StubParticipantInboundPort)
			bridge.start()
			addressMap.put(nodeId, bridge.localAddress)
		}

		def stop(): Unit = {
			bridge.close()
		}
	}

	testWithSchedulingProvider("Per-peer FIFO ordering is preserved across interleaved StagedOnCodecExecutor, StagedOnSequencer, and Unstaged batches under worker jitter") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()

		// Select strategy based on batch length:
		// length == 0 -> Unstaged
		// length == 1 -> Unstaged
		// length == 2 -> StagedOnSequencer
		// length >= 3 -> StagedOnCodecExecutor
		val mixedConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1), // 256-byte inline cap so some staged batches go inline (IsolatedInlineSlice) and others go out-of-line (IsolatedOutOfLineStream)
			batchCodecParallelism = 4,
			recordBatchEncodingSelector = batch => {
				if batch.length <= 1 then RecordBatchEncodingStrategy.Unstaged
				else if batch.length == 2 then RecordBatchEncodingStrategy.Unstaged
				else RecordBatchEncodingStrategy.StagedOnCodecExecutor
			}
		)

		val jitterPool = Executors.newFixedThreadPool(4)
		val jitterFactory: String => ExecutorService = _ => new java.util.concurrent.AbstractExecutorService {
			override def execute(command: Runnable): Unit = {
				jitterPool.execute(() => {
					// Add reverse jitter so earlier submissions finish encoding after later ones
					Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextInt(2, 20).toLong)
					command.run()
				})
			}
			override def shutdown(): Unit = ()
			override def shutdownNow(): java.util.List[Runnable] = java.util.Collections.emptyList()
			override def isShutdown: Boolean = false
			override def isTerminated: Boolean = false
			override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = true
		}

		val leader = new BridgeHarnessNode("node-1", schedulerDp, addressMap, mixedConfig, Some(jitterFactory))
		val follower = new BridgeHarnessNode("node-2", schedulerDp, addressMap, mixedConfig)

		try {
			leader.start()
			follower.start()

			val totalRequests = 24
			val allDone = new CountDownLatch(totalRequests)
			val failures = new CopyOnWriteArrayList[Throwable]()

			leader.sequencer.run {
				import leader.bridge.*
				for seqNum <- 1 to totalRequests do {
					val batch: IArray[Record] = seqNum % 4 match {
						case 0 => IArray.empty[Record]
						case 1 => IArray(CommandRecord(term(1), s"inline-cmd-$seqNum"))
						case 2 => IArray(CommandRecord(term(1), s"seq-staged-$seqNum-a"), CommandRecord(term(1), s"seq-staged-$seqNum-b-" + ("X" * 200)))
						case 3 => IArray(
							CommandRecord(term(1), s"async-staged-$seqNum-1"),
							CommandRecord(term(1), s"async-staged-$seqNum-2"),
							CommandRecord(term(1), s"async-staged-$seqNum-3-" + ("Y" * (if seqNum % 2 == 0 then 20 else 500)))
						)
					}
					"node-2".appendRecords(term(1), seqNum.toLong, term(1), batch, seqNum.toLong, term(1)).andThen(
						_ => allDone.countDown(),
						err => {
							failures.add(err)
							allDone.countDown()
						}
					)
				}
			}

			assert(allDone.await(15, TimeUnit.SECONDS), "Timed out waiting for mixed-strategy AppendRecords RPCs")
			assertEquals(failures.size(), 0, s"Unexpected RPC failures: $failures")
			assertEquals(follower.receivedAppendBatches.size(), totalRequests)

			val observedIndices = (0 until totalRequests).map(i => follower.receivedAppendBatches.get(i)._1).toList
			assertEquals(observedIndices, (1 to totalRequests).map(_.toLong).toList, "Per-peer FIFO ordering was violated")
		} finally {
			leader.stop()
			follower.stop()
			jitterPool.shutdownNow()
		}
	}

	testWithSchedulingProvider("Oversized batch exceeding control package capacity succeeds under StagedOnCodecExecutor/StagedOnSequencer and fails fast under Unstaged") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()

		// Control package capacity = 4 buffers * 4096 bytes = 16 KiB
		val stagedConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			maxRingLengthForTransmission = RingLength(4),
			maxRingLengthForReception = RingLength(4),
			fastRpcTimeout = 10000L,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor
		)
		val inlineForcedConfig = stagedConfig.copy(
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.Unstaged
		)

		val leaderStaged = new BridgeHarnessNode("leader-staged", schedulerDp, addressMap, stagedConfig)
		val leaderInline = new BridgeHarnessNode("leader-inline", schedulerDp, addressMap, inlineForcedConfig)
		val follower = new BridgeHarnessNode("follower", schedulerDp, addressMap, stagedConfig)

		try {
			leaderStaged.start()
			leaderInline.start()
			follower.start()

			// 120 KiB batch (7.5x larger than the 16 KiB control package limit)
			val bigCommand = "Z" * (40 * 1024)
			val oversizedBatch: IArray[Record] = IArray(
				CommandRecord(term(1), bigCommand),
				CommandRecord(term(1), bigCommand),
				CommandRecord(term(1), bigCommand)
			)

			// 1. StagedOnCodecExecutor automatically streams out-of-line (IsolatedOutOfLineStream) and succeeds
			val stagedPromise = Promise[AppendResult]()
			leaderStaged.sequencer.run {
				import leaderStaged.bridge.*
				"follower".appendRecords(term(1), 1L, term(1), oversizedBatch, 1L, term(1)).andThen(
					res => stagedPromise.success(res),
					err => stagedPromise.failure(err)
				)
			}
			val stagedRes = Await.result(stagedPromise.future, 5.seconds)
			assert(stagedRes.isInstanceOf[AppendResult_Accepted])
			assertEquals(follower.receivedAppendBatches.size(), 1)
			assertEquals(follower.receivedAppendBatches.get(0)._2, oversizedBatch.toSeq)

			// 2. Forced Unstaged fails fast (well under the 10,000ms fastRpcTimeout) via NotDelivered report
			// First establish connection with an empty batch so we measure only transmission failure time
			val warmupPromise = Promise[AppendResult]()
			leaderInline.sequencer.run {
				import leaderInline.bridge.*
				"follower".appendRecords(term(1), 2L, term(1), IArray.empty[Record], 2L, term(1)).andThen(
					res => warmupPromise.success(res),
					err => warmupPromise.failure(err)
				)
			}
			Await.result(warmupPromise.future, 5.seconds)

			val startNanos = System.nanoTime()
			val inlineFailPromise = Promise[AppendResult]()
			leaderInline.sequencer.run {
				import leaderInline.bridge.*
				"follower".appendRecords(term(1), 3L, term(1), oversizedBatch, 3L, term(1)).andThen(
					res => inlineFailPromise.success(res),
					err => inlineFailPromise.failure(err)
				)
			}
			val failErr = intercept[IOException] {
				Await.result(inlineFailPromise.future, 3.seconds)
			}
			val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
			assert(elapsedMs < 2000L, s"Expected fail-fast completion (< 2000ms), but took ${elapsedMs}ms")
			assert(failErr.getCause.isInstanceOf[RingLengthExceededException], s"Expected cause RingLengthExceededException, got ${failErr.getCause}")

			// Connection remains healthy after pre-wire serialization failure: subsequent valid RPC succeeds
			val recoveryPromise = Promise[AppendResult]()
			leaderInline.sequencer.run {
				import leaderInline.bridge.*
				"follower".appendRecords(term(1), 4L, term(1), IArray(CommandRecord(term(1), "small-ok")), 4L, term(1)).andThen(
					res => recoveryPromise.success(res),
					err => recoveryPromise.failure(err)
				)
			}
			val recRes = Await.result(recoveryPromise.future, 5.seconds)
			assert(recRes.isInstanceOf[AppendResult_Accepted])
		} finally {
			leaderStaged.stop()
			leaderInline.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Handshake maxInboundControlPackageBytes negotiation bounds inline placement by remote receiver capacity and cleans up InstallSnapshot dual streams") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()

		val allocatedStagingFiles = new CopyOnWriteArrayList[Path]()
		val baseAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 1024)
		val trackingAllocator: ByteSink.Allocator = (expectedSize: Long) => {
			val sink = baseAllocator.allocate(expectedSize)
			sink.byteSource match {
				case fbs: FileByteSource => allocatedStagingFiles.add(fbs.path)
				case _ => ()
			}
			sink
		}

		// Leader has large 1 MiB transmitter ring and allows up to 64 inline buffers (512 KiB) locally
		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			maxRingLengthForTransmission = RingLength(128),
			stagedBatchInlineThreshold = RingLength(64),
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer
		)
		// Follower has tiny 16 KiB receiver control ring (2 buffers * 8192 bytes)
		val followerConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			maxRingLengthForReception = RingLength(2),
			inboundStagingAllocator = trackingAllocator
		)

		val leader = new BridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig)
		val follower = new BridgeHarnessNode("follower-node", schedulerDp, addressMap, followerConfig)

		try {
			leader.start()
			follower.start()

			// Send an InstallSnapshot with a 32 KiB stateMachineSnapshot AND a 40 KiB record batch.
			// 40 KiB is well below leader's local 512 KiB inline limit, but exceeds follower's 16 KiB receiver ring!
			// Thanks to handshake maxInboundControlPackageBytes advertisement, leader places the 40 KiB batch out-of-line (IsolatedOutOfLineStream).
			val snapBytes = Array.tabulate[Byte](32 * 1024)(i => (i & 0xff).toByte)
			val batchRecords: IArray[Record] = IArray(
				CommandRecord(term(2), "A" * (20 * 1024)),
				CommandRecord(term(2), "B" * (20 * 1024))
			)
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = 50L,
				lastIncludedRecordTerm = term(2),
				latestElectorateChange = SoleElectorateChange[String](term(2), "ec-snap", term(1), Set("leader-node"), Set("leader-node", "follower-node")),
				latestElectorateChangeIndex = 45L,
				stateMachineSnapshot = new BufferByteSource(ByteBuffer.wrap(snapBytes))
			)

			val snapPromise = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-node".installSnapshot(term(2), snapData, batchRecords, 52L, term(2)).andThen(
					res => snapPromise.success(res),
					err => snapPromise.failure(err)
				)
			}

			val res = Await.result(snapPromise.future, 10.seconds)
			assert(res.isInstanceOf[AppendResult_Accepted])
			assertEquals(follower.receivedSnapshots.size(), 1)
			val (idx, recvSnapBytes, recvBatch) = follower.receivedSnapshots.get(0)
			assertEquals(idx, 50L)
			assertEquals(recvSnapBytes.toSeq, snapBytes.toSeq)
			assertEquals(recvBatch, batchRecords.toSeq)

			// Both the snapshot staging file and the temporary batch staging file must have been allocated (> 1 KiB) and deleted on close!
			assertEquals(allocatedStagingFiles.size(), 2, "Expected 2 file-backed staging sinks (snapshot + out-of-line batch)")
			for path <- allocatedStagingFiles.toArray(new Array[Path](0)) do {
				assertEventuallyDeleted(path)
			}
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Inbound streamed batch violating follower AllocationLimits closes snapshot and batch staging files and tears down connection") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()

		val allocatedStagingFiles = new CopyOnWriteArrayList[Path]()
		val baseAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 64)
		val trackingAllocator: ByteSink.Allocator = (expectedSize: Long) => {
			val sink = baseAllocator.allocate(expectedSize)
			sink.byteSource match {
				case fbs: FileByteSource => allocatedStagingFiles.add(fbs.path)
				case _ => ()
			}
			sink
		}

		// Leader allows up to 1000 collection elements and caps inline packages at 1 small buffer (256 bytes) so the 25-record batch goes out-of-line
		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1),
			fastRpcTimeout = 5000L,
			snapshotRpcTimeout = 5000L,
			allocationLimits = new AllocationLimits(maxCollectionElements = 1000)
		)
		// Follower restricts maxCollectionElements = 20 (allowing 11-byte "leader-node" strings in handshake/snapshot metadata, while rejecting a 25-record streamed batch on the codec executor)
		val followerConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1),
			inboundStagingAllocator = trackingAllocator,
			allocationLimits = new AllocationLimits(maxCollectionElements = 20)
		)

		val leader = new BridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig)
		val follower = new BridgeHarnessNode("follower-node", schedulerDp, addressMap, followerConfig)

		try {
			leader.start()
			follower.start()

			val snapBytes = new Array[Byte](512)
			val twentyFiveRecords: IArray[Record] = IArray.tabulate(25)(i => CommandRecord(term(1), s"cmd-$i"))
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = 10L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("leader-node"), Set("leader-node")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = new BufferByteSource(ByteBuffer.wrap(snapBytes))
			)

			val snapPromise = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-node".installSnapshot(term(1), snapData, twentyFiveRecords, 35L, term(1)).andThen(
					res => snapPromise.success(res),
					err => snapPromise.failure(err)
				)
			}

			// Because the follower tears down the socket channel upon batch decode failure, the leader's Receiver detects EOF (ChannelClosedByPeer) and fails the pending RPC fast!
			intercept[IOException] {
				Await.result(snapPromise.future, 3.seconds)
			}
			assertEquals(follower.receivedSnapshots.size(), 0, "Corrupted/over-limit batch must never reach ParticipantInboundPort.onInstallSnapshot")
			assertEquals(allocatedStagingFiles.size(), 2)
			for path <- allocatedStagingFiles.toArray(new Array[Path](0)) do {
				assertEventuallyDeleted(path)
			}
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Simultaneous bidirectional connection establishment preserves canonical PeerConnection state and completes all queued RPCs") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 128,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1)
		)

		val nodeA = new BridgeHarnessNode("node-A", schedulerDp, addressMap, config)
		val nodeB = new BridgeHarnessNode("node-B", schedulerDp, addressMap, config)

		try {
			nodeA.start()
			nodeB.start()

			val totalPerSide = 8
			val doneLatch = new CountDownLatch(totalPerSide * 2)
			val failures = new CopyOnWriteArrayList[Throwable]()

			// Trigger simultaneous outbound connections and queued batch encodings from both sides at the same time
			nodeA.sequencer.run {
				import nodeA.bridge.*
				for i <- 1 to totalPerSide do {
					val batch: IArray[Record] = IArray(CommandRecord(term(1), s"from-A-$i-" + ("A" * 100)))
					"node-B".appendRecords(term(1), i.toLong, term(1), batch, i.toLong, term(1)).andThen(
						_ => doneLatch.countDown(),
						err => {
							failures.add(err)
							doneLatch.countDown()
						}
					)
				}
			}
			nodeB.sequencer.run {
				import nodeB.bridge.*
				for i <- 1 to totalPerSide do {
					val batch: IArray[Record] = IArray(CommandRecord(term(1), s"from-B-$i-" + ("B" * 100)))
					"node-A".appendRecords(term(1), i.toLong, term(1), batch, i.toLong, term(1)).andThen(
						_ => doneLatch.countDown(),
						err => {
							failures.add(err)
							doneLatch.countDown()
						}
					)
				}
			}

			assert(doneLatch.await(10, TimeUnit.SECONDS), "Timed out waiting for simultaneous bidirectional RPCs")
			assertEquals(failures.size(), 0, s"Unexpected failures during simultaneous connect: $failures")
			assertEquals(nodeB.receivedAppendBatches.size(), totalPerSide)
			assertEquals(nodeA.receivedAppendBatches.size(), totalPerSide)
		} finally {
			nodeA.stop()
			nodeB.stop()
		}
	}

	testWithSchedulingProvider("Measured envelope headroom forces large-metadata InstallSnapshot batches out-of-line instead of overflowing small control rings") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()

		val allocatedStagingFiles = new CopyOnWriteArrayList[Path]()
		val baseAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 512)
		val trackingAllocator: ByteSink.Allocator = (expectedSize: Long) => {
			val sink = baseAllocator.allocate(expectedSize)
			sink.byteSource match {
				case fbs: FileByteSource => allocatedStagingFiles.add(fbs.path)
				case _ => ()
			}
			sink
		}

		// 4 buffers * 4096 bytes = 16 KiB ring capacity; allow up to 16 KiB locally so placement is governed by measured envelope bytes
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			maxRingLengthForTransmission = RingLength(4),
			maxRingLengthForReception = RingLength(4),
			stagedBatchInlineThreshold = RingLength(4),
			inboundStagingAllocator = trackingAllocator,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer
		)
		assertEquals(config.maxInlineBatchBytesForPeer(config.localReceiverControlCapacity, 53), config.localReceiverControlCapacity - 53)

		val leader = new BridgeHarnessNode("leader-node", schedulerDp, addressMap, config)
		val follower = new BridgeHarnessNode("follower-node", schedulerDp, addressMap, config)

		try {
			leader.start()
			follower.start()

			// Construct SnapshotData with ~10 KiB of electorate metadata, leaving ~6 KiB in the 16 KiB ring.
			// A 7 KiB record batch would have exceeded 16 KiB total under a static capacity/2 (8 KiB) headroom heuristic,
			// but measured envelope sizing forces the batch out-of-line (IsolatedOutOfLineStream) cleanly.
			val largeMembers = (1 to 100).map(i => f"peer-node-identifier-$i%03d-" + ("M" * 80)).toSet
			val snapBytes = Array.tabulate[Byte](1024)(i => (i & 0xff).toByte)
			val batchRecords: IArray[Record] = IArray(CommandRecord(term(2), "C" * (7 * 1024)))
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = 20L,
				lastIncludedRecordTerm = term(2),
				latestElectorateChange = SoleElectorateChange[String](term(2), "ec-large", term(1), largeMembers, largeMembers),
				latestElectorateChangeIndex = 15L,
				stateMachineSnapshot = new BufferByteSource(ByteBuffer.wrap(snapBytes))
			)

			val snapPromise = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-node".installSnapshot(term(2), snapData, batchRecords, 21L, term(2)).andThen(
					res => snapPromise.success(res),
					err => snapPromise.failure(err)
				)
			}

			val res = Await.result(snapPromise.future, 10.seconds)
			assert(res.isInstanceOf[AppendResult_Accepted])
			assertEquals(follower.receivedSnapshots.size(), 1)
			val (idx, recvSnapBytes, recvBatch) = follower.receivedSnapshots.get(0)
			assertEquals(idx, 20L)
			assertEquals(recvSnapBytes.toSeq, snapBytes.toSeq)
			assertEquals(recvBatch, batchRecords.toSeq)

			assertEquals(allocatedStagingFiles.size(), 2, "Expected both snapshot and out-of-line batch to be staged")
			for path <- allocatedStagingFiles.toArray(new Array[Path](0)) do {
				assertEventuallyDeleted(path)
			}
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	//// 4. Iteration 1: Zero-Copy Trailing-Stream ByteSource Tests (IsolatedInlineSlice, IsolatedOutOfLineStream, Escaping & Cleanup) ////

	private case class BinaryCommand(tag: String, payload: ByteSource, secondPayload: Option[ByteSource] = None)

	private class BinaryBridgeHarnessNode(
		val nodeId: String,
		val schedulerDp: SchedulingDoerProvider,
		val addressMap: ConcurrentHashMap[String, SocketAddress],
		override val bridgeConfig: ClusterBridgeConfig,
		val onClientCmdSerialize: BinaryCommand => Unit = _ => (),
		val customDeserializer: Option[Deserializer[BinaryCommand]] = None
	) extends Nio2ClusterBridgeCdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = BinaryCommand
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String

		override val sequencer: SchedulingDoer = schedulerDp.provide(s"bin-seq-$nodeId")

		private val bsSerializer: Serializer[ByteSource] = summon
		private val bsDeserializer: Deserializer[ByteSource] = summon

		override given participantIdSerializer: Serializer[ParticipantId] = strSerializer
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
		override given clientCommandSerializer: Serializer[ClientCommand] = (cmd: BinaryCommand, writer: Serializer.Writer) => {
			onClientCmdSerialize(cmd)
			strSerializer.serialize(cmd.tag, writer)
			writer.write(cmd.payload)(using bsSerializer, ValueOrReferenceTest.whenReference)
			cmd.secondPayload match {
				case None => writer.putBoolean(false)
				case Some(extra) =>
					writer.putBoolean(true)
					writer.write(extra)(using bsSerializer, ValueOrReferenceTest.whenReference)
			}
		}
		override given clientCommandDeserializer: Deserializer[ClientCommand] = customDeserializer.getOrElse {
			(reader: Deserializer.Reader) => {
				val tag = strDeserializer.deserialize(reader)
				val payload = reader.read[ByteSource](using bsDeserializer, ValueOrReferenceTest.whenReference)
				val second =
					if reader.readBoolean() then Some(reader.read[ByteSource](using bsDeserializer, ValueOrReferenceTest.whenReference))
					else None
				BinaryCommand(tag, payload, second)
			}
		}
		override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = strSerializer

		override def contactAddressOf(id: ParticipantId): SocketAddress =
			addressMap.getOrDefault(id, new InetSocketAddress("127.0.0.1", 0))

		override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

		val bridge: Nio2ClusterBridge = new Nio2ClusterBridge(nodeId)
		val receivedAppendBatches: CopyOnWriteArrayList[(Long, Seq[Record])] = new CopyOnWriteArrayList()
		val receivedSnapshots: CopyOnWriteArrayList[(Long, Array[Byte], Seq[Record])] = new CopyOnWriteArrayList()

		private def readAndCloseSource(bs: ByteSource): Array[Byte] = {
			val ch = bs.openChannel()
			val arr = new Array[Byte](bs.size.toInt)
			try {
				val dst = ByteBuffer.wrap(arr)
				while dst.hasRemaining && ch.read(dst) >= 0 do ()
				arr
			} finally {
				ch.close()
				bs.close()
			}
		}

		object StubParticipantInboundPort extends ParticipantInboundPort {
			override def onHowAreYou(inquirerId: String, inquirerInfo: StateInfo): sequencer.Capture[StateInfo] =
				sequencer.Keeper(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))

			override def onRequestBallot(inquirerId: String, inquirerInfo: StateInfo): sequencer.Capture[Ballot] =
				sequencer.Keeper(Ballot(term(1), true, ER_CANDIDATE))

			override def onAppendRecords(
				inquirerId: String,
				inquirerTerm: Term,
				prevLogIndex: RecordIndex,
				prevLogTerm: Term,
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				receivedAppendBatches.add((prevLogIndex, batch.toSeq))
				sequencer.Keeper(new AppendResult_Accepted(inquirerTerm, FOLLOWER))
			}

			override def onInstallSnapshot(
				inquirerId: String,
				inquirerTerm: Term,
				snapshot: SnapshotData[String],
				batch: IArray[Record],
				leaderCommit: RecordIndex,
				termAtLeaderCommit: Term
			): sequencer.Capture[AppendResult] = {
				val snapBytes = readAndCloseSource(snapshot.stateMachineSnapshot)
				receivedSnapshots.add((snapshot.lastIncludedRecordIndex, snapBytes, batch.toSeq))
				sequencer.Keeper(new AppendResult_Accepted(inquirerTerm, FOLLOWER))
			}

			override def onQuiescencePermitted(leaderId: String, indexOfGrantedSec: RecordIndex): Unit = ()
			override def onCommandFromClient(command: BinaryCommand, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] =
				sequencer.Keeper(Processed(1L, s"ok:${command.tag}"))
			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[String]): sequencer.Capture[ElectorateChangeResponse[String]] =
				sequencer.Keeper(ElectorateChangeResponse.SuccessfullyChanged(1L))
		}

		def start(): Unit = {
			bridge.setBound(StubParticipantInboundPort)
			bridge.start()
			addressMap.put(nodeId, bridge.localAddress)
		}

		def startUnbound(): Unit = {
			bridge.start()
			addressMap.put(nodeId, bridge.localAddress)
		}

		def stop(): Unit = bridge.close()
	}

	private def drainAndVerifySource(source: ByteSource, expected: Array[Byte]): Unit = {
		val ch = source.openChannel()
		val dst = ByteBuffer.allocate(expected.length)
		try {
			while dst.hasRemaining && ch.read(dst) >= 0 do ()
			assertEquals(ch.read(ByteBuffer.allocate(1)), -1)
			assertEquals(dst.array().toSeq, expected.toSeq)
		} finally {
			ch.close()
			source.close()
		}
	}

	private final class TrackingSenderByteSource(delegate: ByteSource) extends ByteSource {
		val openChannelCalls = new java.util.concurrent.atomic.AtomicInteger(0)
		val openAsyncReaderCalls = new java.util.concurrent.atomic.AtomicInteger(0)
		val transferToCalls = new java.util.concurrent.atomic.AtomicInteger(0)
		val closeCalls = new java.util.concurrent.atomic.AtomicInteger(0)
		override val size: Long = delegate.size
		override def openChannel(): ReadableByteChannel = {
			openChannelCalls.incrementAndGet()
			delegate.openChannel()
		}
		override def transferTo(target: java.nio.channels.WritableByteChannel): Long = {
			transferToCalls.incrementAndGet()
			delegate.transferTo(target)
		}
		override def openAsyncReader(): ByteSource.AsyncReader = {
			openAsyncReaderCalls.incrementAndGet()
			delegate.openAsyncReader()
		}
		override def close(): Unit = {
			closeCalls.incrementAndGet()
			delegate.close()
		}
	}

	testWithEachSchedulingProvider("Staged AppendRecords and InstallSnapshot (StagedOnSequencer & StagedOnCodecExecutor) stream 0-byte, heap-staged, and FileByteSource commands zero-copy across IsolatedInlineSlice and IsolatedOutOfLineStream") { providerFactory =>
		val strategies = List(
			("StagedOnSequencer-IsolatedInlineSlice", RecordBatchEncodingStrategy.StagedOnSequencer, RingLength(16)),
			("StagedOnCodecExecutor-IsolatedInlineSlice", RecordBatchEncodingStrategy.StagedOnCodecExecutor, RingLength(16)),
			("StagedOnSequencer-IsolatedOutOfLineStream", RecordBatchEncodingStrategy.StagedOnSequencer, RingLength(1)),
			("StagedOnCodecExecutor-IsolatedOutOfLineStream", RecordBatchEncodingStrategy.StagedOnCodecExecutor, RingLength(1))
		)

		for (label, strategy, inlineThreshold) <- strategies do providerFactory.withProvider { schedulerDp =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val diskFile = Files.createTempFile("rbs-sender-", ".bin")
			val diskBytes = Array.tabulate[Byte](320)(i => ((i * 13) & 0xff).toByte)
			Files.write(diskFile, diskBytes)
			val senderFileSource = new TrackingSenderByteSource(new FileByteSource(diskFile, size = diskBytes.length.toLong, deleteOnClose = true))
			val smallBytes = "small-heap-payload-42".getBytes(StandardCharsets.UTF_8)
			val allocatedDiskPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = new ByteSink.DefaultAllocator(inMemoryThreshold = 128)
			val trackingAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => allocatedDiskPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}

			val limits = AllocationLimits(maxByteSourceBytes = 400L)
			val config = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				allocationLimits = limits,
				recordBatchEncodingSelector = _ => strategy,
				stagedBatchInlineThreshold = inlineThreshold,
				inboundStagingAllocator = trackingAlloc
			)
			val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, config)
			val follower = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, config)
			leader.start()
			follower.start()

			try {
				// Aggregate nested bytes (320 + 180 = 500) exceeds per-source maxByteSourceBytes (400), while each source <= 400
				val extraHeapBytes = Array.tabulate[Byte](180)(i => ((i + 5) & 0xff).toByte)
				val batch = IArray[Record](
					CommandRecord(term(1), BinaryCommand("zero-" + ("Z" * 260), BufferByteSource(Array.emptyByteArray))),
					CommandRecord(term(1), BinaryCommand("small", BufferByteSource(smallBytes), Some(BufferByteSource(extraHeapBytes)))),
					CommandRecord(term(1), BinaryCommand("disk", senderFileSource))
				)

				val appendPromise = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(
						res => appendPromise.success(res),
						err => appendPromise.failure(err)
					)
				}
				val appendRes = Await.result(appendPromise.future, 10.seconds)
				assert(appendRes.isInstanceOf[AppendResult_Accepted], s"Expected AppendResult_Accepted in $label, got $appendRes")
				assertEquals(senderFileSource.openChannelCalls.get(), 0, s"Sender staging must never call openChannel in $label")
				assertEquals(senderFileSource.transferToCalls.get(), 0, s"Sender staging must never call transferTo in $label")
				assertEquals(senderFileSource.openAsyncReaderCalls.get(), 1, s"Sender channel should be opened once via AsyncReader during socket transmission in $label")
				assertEquals(senderFileSource.closeCalls.get(), 0, s"Bridge must not close caller-owned ByteSource in $label")

				val (_, receivedRecords) = follower.receivedAppendBatches.get(0)
				assertEquals(receivedRecords.length, 3)
				val c0 = receivedRecords(0).asInstanceOf[CommandRecord[BinaryCommand]].command
				val c1 = receivedRecords(1).asInstanceOf[CommandRecord[BinaryCommand]].command
				val c2 = receivedRecords(2).asInstanceOf[CommandRecord[BinaryCommand]].command
				assert(c0.payload.isInstanceOf[BufferByteSource])
				drainAndVerifySource(c0.payload, Array.emptyByteArray)
				assert(c1.payload.isInstanceOf[BufferByteSource])
				drainAndVerifySource(c1.payload, smallBytes)
				assert(c1.secondPayload.get.isInstanceOf[FileByteSource], s"180B payload > 128B threshold should disk-stage in $label")
				drainAndVerifySource(c1.secondPayload.get, extraHeapBytes)
				assert(c2.payload.isInstanceOf[FileByteSource], s"320B payload > 128B threshold should disk-stage in $label")
				drainAndVerifySource(c2.payload, diskBytes)

				for path <- allocatedDiskPaths.toArray(new Array[Path](0)) do {
					assertEventuallyDeleted(path)
				}
			} finally {
				senderFileSource.close()
				leader.stop()
				follower.stop()
			}
		}
	}

	testWithEachSchedulingProvider("Writer.write deduplication handles ByteSource size == 64 (0x40 back-reference header escaping) and size == 0 across IsolatedInlineSlice and IsolatedOutOfLineStream") { providerFactory =>
		val sixtyFourBytes = Array.tabulate[Byte](64)(i => (i + 1).toByte)
		for (label, threshold) <- List(("IsolatedInlineSlice", RingLength(16)), ("IsolatedOutOfLineStream", RingLength(1))) do providerFactory.withProvider { schedulerDp =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val config = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer,
				stagedBatchInlineThreshold = threshold
			)
			val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, config)
			val follower = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, config)
			leader.start()
			follower.start()

			try {
				val shared64 = new BufferByteSource(ByteBuffer.wrap(sixtyFourBytes))
				val emptySrc = BufferByteSource(Array.emptyByteArray)
				// Repeating shared64 tests Writer.write ref dedup + 0x40 leading-byte escaping; fresh64 tests distinct size == 64 without false back-ref
				val fresh64 = new BufferByteSource(ByteBuffer.wrap(sixtyFourBytes))
				val batch = IArray[Record](
					CommandRecord(term(1), BinaryCommand("esc-a-" + ("E" * 260), shared64, Some(shared64))),
					CommandRecord(term(1), BinaryCommand("esc-b", fresh64, Some(emptySrc)))
				)
				val p = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(
						res => p.success(res),
						err => p.failure(err)
					)
				}
				assert(Await.result(p.future, 10.seconds).isInstanceOf[AppendResult_Accepted], s"Failed in $label")

				val (_, recs) = follower.receivedAppendBatches.get(0)
				val cmdA = recs(0).asInstanceOf[CommandRecord[BinaryCommand]].command
				val cmdB = recs(1).asInstanceOf[CommandRecord[BinaryCommand]].command
				drainAndVerifySource(cmdA.payload, sixtyFourBytes)
				assertEquals(cmdA.secondPayload.get.size, 64L)
				if cmdA.secondPayload.get ne cmdA.payload then drainAndVerifySource(cmdA.secondPayload.get, sixtyFourBytes)
				drainAndVerifySource(cmdB.payload, sixtyFourBytes)
				drainAndVerifySource(cmdB.secondPayload.get, Array.emptyByteArray)
			} finally {
				leader.stop()
				follower.stop()
			}
		}
	}

	testWithSchedulingProvider("Disconnect and re-encode/resend preserves caller-owned FileByteSource without closing it") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val senderFile = Files.createTempFile("rbs-resend-", ".bin")
		val payloadBytes = "re-encode-on-reconnect-payload".getBytes(StandardCharsets.UTF_8)
		Files.write(senderFile, payloadBytes)
		val callerSource = new TrackingSenderByteSource(new FileByteSource(senderFile, size = payloadBytes.length.toLong, deleteOnClose = true))

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer,
			stagedBatchInlineThreshold = RingLength(1)
		)
		val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, config)
		val follower1 = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, config)
		leader.start()
		follower1.start()

		try {
			val batch = IArray[Record](CommandRecord(term(1), BinaryCommand("cmd-1-" + ("R" * 260), callerSource)))
			val p1 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-node".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(
					res => p1.success(res),
					err => p1.failure(err)
				)
			}
			assert(Await.result(p1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			drainAndVerifySource(follower1.receivedAppendBatches.get(0)._2.head.asInstanceOf[CommandRecord[BinaryCommand]].command.payload, payloadBytes)

			// Tear down first follower connection and replace it with a fresh follower at a new address
			follower1.stop()
			val follower2 = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, config)
			follower2.start()
			try {
				assertEquals(callerSource.closeCalls.get(), 0)
				val p2 = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".appendRecords(term(1), 1L, term(1), batch, 1L, term(1)).andThen(
						res => p2.success(res),
						err => p2.failure(err)
					)
				}
				assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
				assertEquals(callerSource.closeCalls.get(), 0)
				assertEquals(callerSource.openAsyncReaderCalls.get(), 2)
				drainAndVerifySource(follower2.receivedAppendBatches.get(0)._2.head.asInstanceOf[CommandRecord[BinaryCommand]].command.payload, payloadBytes)
			} finally {
				follower2.stop()
			}
		} finally {
			callerSource.close()
			leader.stop()
		}
	}

	testWithEachSchedulingProvider("Inbound decode failure and unbound delegate deterministically clean up all staged skeleton, nested ByteSource, and snapshot temp files") { providerFactory =>
		def runCleanupScenario(unbindDelegate: Boolean, injectDecodeFailure: Boolean): Unit = providerFactory.withProvider { schedulerDp =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val stagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = new ByteSink.DefaultAllocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => stagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val failingDeserializer: Option[Deserializer[BinaryCommand]] =
				if injectDecodeFailure then Some(_ => throw new Deserializer.DeserializationException(0, "injected command decode failure"))
				else None

			val leaderConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer,
				stagedBatchInlineThreshold = RingLength(1)
			)
			val followerConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer,
				stagedBatchInlineThreshold = RingLength(1),
				inboundStagingAllocator = trackAlloc
			)
			val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig)
			val follower = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, followerConfig, customDeserializer = failingDeserializer)
			leader.start()
			if unbindDelegate then follower.startUnbound() else follower.start()

			val snapDisk = Files.createTempFile("rbs-cleanup-snap-", ".bin")
			Files.write(snapDisk, Array.fill[Byte](200)(7: Byte))
			val cmdDisk = Files.createTempFile("rbs-cleanup-cmd-", ".bin")
			Files.write(cmdDisk, Array.fill[Byte](200)(9: Byte))
			val snapSource = new FileByteSource(snapDisk, size = 200L, deleteOnClose = true)
			val cmdSource = new FileByteSource(cmdDisk, size = 200L, deleteOnClose = true)

			try {
				val snap = SnapshotData[String](10L, term(1), SoleElectorateChange[String](term(1), "req", term(1), Set("leader-node"), Set("leader-node", "follower-node")), 9L, snapSource)
				val batch = IArray[Record](CommandRecord(term(1), BinaryCommand("cleanup-" + ("C" * 260), cmdSource)))
				val snapResPromise = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".installSnapshot(term(1), snap, batch, 10L, term(1)).andThen(
						res => snapResPromise.trySuccess(res),
						err => snapResPromise.tryFailure(err)
					)
				}
				// Wait briefly until staged files have been allocated & pre-adoption cleanup runs
				val deadline = System.currentTimeMillis() + 5000L
				while stagedPaths.size() < 3 && System.currentTimeMillis() < deadline do Thread.sleep(10)
				assert(stagedPaths.size() >= 3, s"Expected snapshot + skeleton + nested command file sinks, got ${stagedPaths.size()}")

				// Wait for the inbound handler/failure response to settle and clean up staging files
				val cleanupDeadline = System.currentTimeMillis() + 5000L
				while stagedPaths.toArray(new Array[Path](0)).exists(Files.exists(_)) && System.currentTimeMillis() < cleanupDeadline do {
					Thread.sleep(20)
				}
				for p <- stagedPaths.toArray(new Array[Path](0)) do {
					assert(!Files.exists(p), s"Inbound staging file $p was not deleted (unbindDelegate=$unbindDelegate, injectDecodeFailure=$injectDecodeFailure)")
				}
			} finally {
				snapSource.close()
				cmdSource.close()
				leader.stop()
				follower.stop()
			}
		}

		runCleanupScenario(unbindDelegate = false, injectDecodeFailure = true)
		runCleanupScenario(unbindDelegate = true, injectDecodeFailure = false)
	}

	//// 5. Iteration 2: Leader Broadcast Per-Record Pre-Encoded Reuse & Cache Bounds Tests ////

	testWithSchedulingProvider("Overlapping unaligned follower suffixes reuse cached EncodedRecord instances across followers without re-serializing shared records") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serializeCounts = new ConcurrentHashMap[String, java.util.concurrent.atomic.AtomicInteger]()
		val onCmdSerialize: BinaryCommand => Unit = cmd =>
			serializeCounts.computeIfAbsent(cmd.tag, _ => new java.util.concurrent.atomic.AtomicInteger(0)).incrementAndGet()

		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer
		)
		val followerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192)
		val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig, onClientCmdSerialize = onCmdSerialize)
		val follower1 = new BinaryBridgeHarnessNode("follower-1", schedulerDp, addressMap, followerConfig)
		val follower2 = new BinaryBridgeHarnessNode("follower-2", schedulerDp, addressMap, followerConfig)
		leader.start()
		follower1.start()
		follower2.start()

		try {
			val records = IArray.tabulate(9)(i => CommandRecord(term(1), BinaryCommand(s"rec-${i + 1}", BufferByteSource(Array.fill[Byte](64)((i + 1).toByte)))))
			val suffix1 = records.slice(0, 6) // [R1..R6]
			val suffix2 = records.slice(3, 9) // [R4..R9]

			val p1 = Promise[AppendResult]()
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-1".appendRecords(term(1), 0L, term(0), suffix1, 0L, term(0)).andThen(p1.success, p1.failure)
				"follower-2".appendRecords(term(1), 3L, term(1), suffix2, 3L, term(1)).andThen(p2.success, p2.failure)
			}
			assert(Await.result(p1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])

			for i <- 1 to 9 do {
				assertEquals(serializeCounts.get(s"rec-$i").get(), 1, s"Record rec-$i should be serialized exactly once across overlapping suffixes")
			}
			assertEquals(follower1.receivedAppendBatches.get(0)._2.length, 6)
			assertEquals(follower2.receivedAppendBatches.get(0)._2.length, 6)
			for r <- follower1.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
			for r <- follower2.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
		} finally {
			leader.stop()
			follower1.stop()
			follower2.stop()
		}
	}

	testWithSchedulingProvider("Simultaneous StagedOnCodecExecutor broadcasts coalesce via InFlight without redundant serialization") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serializeCounts = new ConcurrentHashMap[String, java.util.concurrent.atomic.AtomicInteger]()
		val firstEntered = new CountDownLatch(1)
		val releaseWorker = new CountDownLatch(1)

		val gatedPool = Executors.newFixedThreadPool(2)
		val gatedConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor
		)
		val followerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192)

		val leader = new BinaryBridgeHarnessNode(
			"leader-node",
			schedulerDp,
			addressMap,
			gatedConfig,
			onClientCmdSerialize = cmd => {
				serializeCounts.computeIfAbsent(cmd.tag, _ => new java.util.concurrent.atomic.AtomicInteger(0)).incrementAndGet()
				if cmd.tag == "shared-2" then {
					firstEntered.countDown()
					releaseWorker.await(5, TimeUnit.SECONDS)
				}
			}
		) {
			override protected def newBatchCodecExecutor(participantId: String): ExecutorService = gatedPool
		}
		val follower1 = new BinaryBridgeHarnessNode("follower-1", schedulerDp, addressMap, followerConfig)
		val follower2 = new BinaryBridgeHarnessNode("follower-2", schedulerDp, addressMap, followerConfig)
		leader.start()
		follower1.start()
		follower2.start()

		try {
			val r1 = CommandRecord(term(1), BinaryCommand("shared-1", BufferByteSource(Array[Byte](1, 2))))
			val r2 = CommandRecord(term(1), BinaryCommand("shared-2", BufferByteSource(Array[Byte](3, 4))))
			val r3 = CommandRecord(term(1), BinaryCommand("shared-3", BufferByteSource(Array[Byte](5, 6))))
			val r4 = CommandRecord(term(1), BinaryCommand("shared-4", BufferByteSource(Array[Byte](7, 8))))

			val p1 = Promise[AppendResult]()
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-1".appendRecords(term(1), 0L, term(0), IArray(r1, r2, r3), 0L, term(0)).andThen(p1.success, p1.failure)
			}
			assert(firstEntered.await(5, TimeUnit.SECONDS), "Follower-1 async worker should enter serialization of shared-2")

			leader.sequencer.run {
				import leader.bridge.*
				"follower-2".appendRecords(term(1), 1L, term(1), IArray(r2, r3, r4), 1L, term(1)).andThen(p2.success, p2.failure)
			}
			// Give sequencer a moment to enqueue follower-2 onto shared InFlight entries, then release worker
			Thread.sleep(30)
			releaseWorker.countDown()

			assert(Await.result(p1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])

			for i <- 1 to 4 do {
				assertEquals(serializeCounts.get(s"shared-$i").get(), 1, s"Record shared-$i should be serialized once via InFlight coalescing")
			}
			for r <- follower1.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
			for r <- follower2.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
		} finally {
			releaseWorker.countDown()
			leader.stop()
			follower1.stop()
			follower2.stop()
			gatedPool.shutdownNow()
		}
	}

	testWithSchedulingProvider("Originating follower abandonment does not stall second follower awaiting shared InFlight records") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val enteredR1 = new CountDownLatch(1)
		val releaseR1 = new CountDownLatch(1)

		val executor = Executors.newFixedThreadPool(2)
		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			fastRpcTimeout = 400L,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor
		)
		val leader = new BinaryBridgeHarnessNode(
			"leader-node",
			schedulerDp,
			addressMap,
			leaderConfig,
			onClientCmdSerialize = cmd => {
				if cmd.tag == "abandon-r1" then {
					enteredR1.countDown()
					releaseR1.await(5, TimeUnit.SECONDS)
				}
			}
		) {
			override protected def newBatchCodecExecutor(participantId: String): ExecutorService = executor
		}
		val follower1 = new BinaryBridgeHarnessNode("follower-1", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 8192))
		val follower2 = new BinaryBridgeHarnessNode("follower-2", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 8192))
		leader.start()
		follower1.start()
		follower2.start()

		try {
			val r1 = CommandRecord(term(1), BinaryCommand("abandon-r1", BufferByteSource(Array[Byte](10, 20))))
			val r2 = CommandRecord(term(1), BinaryCommand("abandon-r2", BufferByteSource(Array[Byte](30, 40))))

			val p1 = Promise[AppendResult]()
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-1".appendRecords(term(1), 0L, term(0), IArray(r1, r2), 0L, term(0)).andThen(p1.trySuccess, p1.tryFailure)
			}
			assert(enteredR1.await(5, TimeUnit.SECONDS))

			// Enqueue follower-2 on the shared InFlight entries, then disconnect/stop follower-1 & let follower-1's RPC time out (abandoning slot)
			leader.sequencer.run {
				import leader.bridge.*
				"follower-2".appendRecords(term(1), 0L, term(0), IArray(r1, r2), 0L, term(0)).andThen(p2.trySuccess, p2.tryFailure)
			}
			follower1.stop()
			// Wait past fastRpcTimeout so follower-1's outbound slot is marked abandoned before R1 finishes encoding
			intercept[Throwable] {
				Await.result(p1.future, 3.seconds)
			}
			releaseR1.countDown()

			assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assertEquals(follower2.receivedAppendBatches.get(0)._2.length, 2)
			for r <- follower2.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
		} finally {
			releaseR1.countDown()
			leader.stop()
			follower1.stop()
			follower2.stop()
			executor.shutdownNow()
		}
	}

	testWithSchedulingProvider("Same cached EncodedRecords place IsolatedInlineSlice (EncodedInline) for large-ring peer and IsolatedOutOfLineStream (EncodedOutOfLine) for small-ring peer with FileByteSources") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serializeCounts = new java.util.concurrent.atomic.AtomicInteger(0)

		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			maxRingLengthForTransmission = RingLength(16),
			stagedBatchInlineThreshold = RingLength(4),
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer
		)
		// Large receiver accepts IsolatedInlineSlice inline (16 * 8 KiB)
		val inlineFollowerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192, maxRingLengthForReception = RingLength(16))
		// Small receiver advertises ~400B max inbound control package, forcing a ~700B skeleton batch onto IsolatedOutOfLineStream (EncodedOutOfLine)
		val outOfLineFollowerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 256, maxRingLengthForReception = RingLength(2))

		val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig, onClientCmdSerialize = _ => serializeCounts.incrementAndGet())
		val inlineFollower = new BinaryBridgeHarnessNode("follower-inline", schedulerDp, addressMap, inlineFollowerConfig)
		val oolFollower = new BinaryBridgeHarnessNode("follower-ool", schedulerDp, addressMap, outOfLineFollowerConfig)
		leader.start()
		inlineFollower.start()
		oolFollower.start()

		val tempFile = Files.createTempFile("rbs-hetero-", ".bin")
		val fileBytes = Array.tabulate[Byte](512)(i => ((i * 7) & 0xff).toByte)
		Files.write(tempFile, fileBytes)
		val trackedSource = new TrackingSenderByteSource(new FileByteSource(tempFile, size = fileBytes.length.toLong, deleteOnClose = true))

		try {
			val rec = CommandRecord(term(1), BinaryCommand("hetero-" + ("H" * 700), trackedSource))
			val batch = IArray[Record](rec)

			val p1 = Promise[AppendResult]()
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-inline".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(p1.success, p1.failure)
				"follower-ool".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(p2.success, p2.failure)
			}
			assert(Await.result(p1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])

			assertEquals(serializeCounts.get(), 1, "Record should be encoded once and placed into both IsolatedInlineSlice and IsolatedOutOfLineStream")
			assertEquals(trackedSource.openChannelCalls.get(), 0)
			assertEquals(trackedSource.transferToCalls.get(), 0)
			assertEquals(trackedSource.openAsyncReaderCalls.get(), 2, "Nested FileByteSource must be streamed once per peer socket")
			assertEquals(trackedSource.closeCalls.get(), 0)

			drainAndVerifySource(inlineFollower.receivedAppendBatches.get(0)._2.head.asInstanceOf[CommandRecord[BinaryCommand]].command.payload, fileBytes)
			drainAndVerifySource(oolFollower.receivedAppendBatches.get(0)._2.head.asInstanceOf[CommandRecord[BinaryCommand]].command.payload, fileBytes)
		} finally {
			trackedSource.close()
			leader.stop()
			inlineFollower.stop()
			oolFollower.stop()
		}
	}

	testWithSchedulingProvider("InstallSnapshot tail batch reuses per-record cache across StagedOnSequencer and StagedOnCodecExecutor") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serializeCounts = new java.util.concurrent.atomic.AtomicInteger(0)
		val strategyRef = new java.util.concurrent.atomic.AtomicReference(RecordBatchEncodingStrategy.StagedOnSequencer)

		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			recordBatchEncodingSelector = _ => strategyRef.get()
		)
		val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig, onClientCmdSerialize = _ => serializeCounts.incrementAndGet())
		val f1 = new BinaryBridgeHarnessNode("follower-1", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 8192))
		val f2 = new BinaryBridgeHarnessNode("follower-2", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 8192))
		leader.start()
		f1.start()
		f2.start()

		try {
			val r1 = CommandRecord(term(1), BinaryCommand("snap-tail-1", BufferByteSource("tail-a".getBytes(StandardCharsets.UTF_8))))
			val r2 = CommandRecord(term(1), BinaryCommand("snap-tail-2", BufferByteSource("tail-b".getBytes(StandardCharsets.UTF_8))))
			val batch = IArray[Record](r1, r2)

			val p1 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-1".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(p1.success, p1.failure)
			}
			assert(Await.result(p1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assertEquals(serializeCounts.get(), 2)

			strategyRef.set(RecordBatchEncodingStrategy.StagedOnCodecExecutor)
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = 5L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("leader-node"), Set("leader-node", "follower-2")),
				latestElectorateChangeIndex = 4L,
				stateMachineSnapshot = BufferByteSource("snap-state".getBytes(StandardCharsets.UTF_8))
			)
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"follower-2".installSnapshot(term(1), snapData, batch, 5L, term(1)).andThen(p2.success, p2.failure)
			}
			assert(Await.result(p2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			assertEquals(serializeCounts.get(), 2, "StagedOnCodecExecutor InstallSnapshot tail batch must reuse StagedOnSequencer cache entries")

			for r <- f1.receivedAppendBatches.get(0)._2 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
			for r <- f2.receivedSnapshots.get(0)._3 do r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
		} finally {
			leader.stop()
			f1.stop()
			f2.stop()
		}
	}

	test("Per-record scoping preserves intra-record reference deduplication while isolating consecutive records across IsolatedInlineSlice and IsolatedOutOfLineStream") {
		val p1 = new String("node-alpha")
		val p2 = new String("node-beta")
		// Within rec1: p1 appears in both previousConfig and newConfig (intra-record deduplication applies).
		// Across rec1 -> rec2: p1 and p2 appear again in rec2 (must NOT resolve from rec1's deduplication table).
		val rec1 = JointElectorateChange[String](term(2), "ec-1", Set(p1), Set(p1, p2))
		val rec2 = SoleElectorateChange[String](term(2), "ec-2", term(1), Set(p1, p2), Set(p2))
		val records = IArray[Record](rec1, rec2)

		val single1 = RecordBatchCodec.encodeRecord(rec1, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
		val single2 = RecordBatchCodec.encodeRecord(rec2, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
		val assembled = RecordBatchCodec.assemble(IArray(single1, single2), ProtocolVersion(1), AllocationLimits.Default)

		// Check intra-record deduplication: encoding single1 with a fresh vs unique participant pair confirms reference reuse inside rec1
		val rec1Distinct = JointElectorateChange[String](term(2), "ec-1", Set(new String("node-alpha")), Set(new String("node-alpha-2"), new String("node-beta")))
		val distinctSize = RecordBatchCodec.encodeRecord(rec1Distinct, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer).byteLength
		assert(single1.byteLength < distinctSize, s"Expected intra-record deduplication inside rec1 (${single1.byteLength} < $distinctSize)")

		// Verify IsolatedOutOfLineStream decodePerRecordScoped isolation
		val decodedOol = RecordBatchCodec.decodeOutOfLine(assembled.toByteSource, assembled.nestedByteSources, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordDeserializer)
		assertEquals(decodedOol.toSeq, records.toSeq)
		val oolRec1 = decodedOol(0).asInstanceOf[JointElectorateChange[String]]
		assert(oolRec1.oldParticipants.head.eq(oolRec1.newParticipants.find(_ == "node-alpha").get), "Intra-record deduplication should preserve identity within rec1")
		val oolRec2 = decodedOol(1).asInstanceOf[SoleElectorateChange[String]]
		assert(oolRec1.newParticipants.find(_ == "node-beta").get.ne(oolRec2.oldParticipants.find(_ == "node-beta").get), "Inter-record boundary must reset deduplication table")

		// Verify IsolatedInlineSlice (EncodedInline via NestedScopeReader + TestClusterWireProtocol) isolation
		val writer = new ChunkedHeapWriter(ProtocolVersion(1))
		clusterWireMessageSerializer.serialize(
			AppendRecords(CorrelationId(1.toShort), term(2), 0L, term(1), RecordBatch.EncodedInline(assembled), 0L, term(1)),
			writer
		)
		val wirePayload = writer.finish()
		val ch = new ChunkedBufferByteSource(wirePayload.chunks, wirePayload.byteLength).openChannel()
		val reader = new ReadableChannelReader(ch, wirePayload.byteLength, ProtocolVersion(1), nestedByteSources = wirePayload.nestedByteSources)
		val decodedInlineMsg = peerSessionMessageDeserializer.deserialize(reader).asInstanceOf[AppendRecords]
		reader.requireFullyConsumed()
		ch.close()
		val inlineRecs = decodedInlineMsg.batch match {
			case RecordBatch.Records(recs) => recs
			case other => fail(s"Expected RecordBatch.Records but got $other")
		}
		assertEquals(inlineRecs.toSeq, records.toSeq)
		val inRec1 = inlineRecs(0).asInstanceOf[JointElectorateChange[String]]
		assert(inRec1.oldParticipants.head.eq(inRec1.newParticipants.find(_ == "node-alpha").get))
		val inRec2 = inlineRecs(1).asInstanceOf[SoleElectorateChange[String]]
		assert(inRec1.newParticipants.find(_ == "node-beta").get.ne(inRec2.oldParticipants.find(_ == "node-beta").get))
	}

	test("EncodedRecordCache enforces LRU eviction, oversized bypass, failure non-caching, and weak-key GC reclamation") {
		val r1 = CommandRecord(term(1), "small-1-" + ("A" * 100))
		val r2 = CommandRecord(term(1), "small-2-" + ("B" * 100))
		val r3 = CommandRecord(term(1), "small-3-" + ("C" * 100))
		val rBig = CommandRecord(term(1), "oversized-" + ("Z" * 500))

		val e1 = RecordBatchCodec.encodeRecord(r1, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
		val e2 = RecordBatchCodec.encodeRecord(r2, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
		val e3 = RecordBatchCodec.encodeRecord(r3, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
		val eBig = RecordBatchCodec.encodeRecord(rBig, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)

		// Budget holds 2 small records (each ~115B) cleanly, evicting the 3rd, while rejecting rBig (> max)
		val budget = e1.byteLength + e2.byteLength + 10L
		assert(eBig.byteLength > budget)
		val cache = new EncodedRecordCache(maxSkeletonBytes = budget)
		cache.putReadyOrCompleteInFlight(r1, ProtocolVersion(1), e1)
		cache.putReadyOrCompleteInFlight(r2, ProtocolVersion(1), e2)
		assertEquals(cache.readyEntryCount, 2)
		assertEquals(cache.currentSkeletonBytes, e1.byteLength + e2.byteLength)

		// Access r1 to make r2 the LRU entry, then insert r3 -> r2 should be evicted while r1 and r3 remain
		assert(cache.lookupReady(r1, ProtocolVersion(1)) == e1)
		cache.putReadyOrCompleteInFlight(r3, ProtocolVersion(1), e3)
		assertEquals(cache.readyEntryCount, 2)
		assert(cache.lookupReady(r2, ProtocolVersion(1)) == null, "LRU entry r2 should have been evicted")
		assert(cache.lookupReady(r1, ProtocolVersion(1)) == e1, "MRU entry r1 should be retained")
		assert(cache.lookupReady(r3, ProtocolVersion(1)) == e3)

		// Oversized record bypasses cache without evicting existing entries
		cache.putReadyOrCompleteInFlight(rBig, ProtocolVersion(1), eBig)
		assertEquals(cache.readyEntryCount, 2)
		assert(cache.lookupReady(rBig, ProtocolVersion(1)) == null)
		assert(cache.lookupReady(r1, ProtocolVersion(1)) == e1)

		// Failure non-caching removes InFlight and permits subsequent retry
		val rFail = CommandRecord(term(1), "failing-rec")
		val miss = cache.lookupOrRegister(rFail, ProtocolVersion(1)).asInstanceOf[EncodedRecordCache.LookupResult.RegisteredMiss]
		var waiterSawFailure = false
		miss.entry.addWaiter(t => waiterSawFailure = t.isFailure)
		cache.completeInFlight(miss.entry, scala.util.Failure(new RuntimeException("boom")))
		assert(waiterSawFailure)
		assert(cache.lookupReady(rFail, ProtocolVersion(1)) == null)
		assert(cache.lookupOrRegister(rFail, ProtocolVersion(1)).isInstanceOf[EncodedRecordCache.LookupResult.RegisteredMiss])

		// Weak-key GC reclamation reclaims skeleton bytes when record becomes unreachable
		val weakCache = new EncodedRecordCache(1024L * 1024L)
		def insertEphemeral(): Unit = {
			val ephem = CommandRecord(term(1), "ephemeral-" + ("W" * 120))
			val encEphem = RecordBatchCodec.encodeRecord(ephem, ProtocolVersion(1), AllocationLimits.Default)(using wireRecordSerializer)
			weakCache.putReadyOrCompleteInFlight(ephem, ProtocolVersion(1), encEphem)
			assertEquals(weakCache.readyEntryCount, 1)
		}
		insertEphemeral()
		var attempts = 0
		while weakCache.readyEntryCount > 0 && attempts < 60 do {
			System.gc()
			System.runFinalization()
			Thread.sleep(25)
			attempts += 1
		}
		assertEquals(weakCache.readyEntryCount, 0, "GC'd ephemeral record key should be reclaimed via ReferenceQueue")
		assertEquals(weakCache.currentSkeletonBytes, 0L)
	}

	testWithSchedulingProvider("EncodedRecordCache 0L disablement bypasses caching end-to-end through Nio2ClusterBridge") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val zeroCacheSerializeCount = new java.util.concurrent.atomic.AtomicInteger(0)
		val zeroConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			encodedRecordCacheMaxBytes = 0L,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnSequencer
		)
		val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, zeroConfig, onClientCmdSerialize = _ => zeroCacheSerializeCount.incrementAndGet())
		val follower = new BinaryBridgeHarnessNode("follower-1", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 8192))
		leader.start()
		follower.start()
		try {
			val rec = CommandRecord(term(1), BinaryCommand("no-cache", BufferByteSource(Array[Byte](1, 2, 3))))
			val batch = IArray[Record](rec)
			for i <- 0 to 1 do {
				val p = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-1".appendRecords(term(1), i.toLong, if i == 0 then term(0) else term(1), batch, 0L, term(0)).andThen(p.success, p.failure)
				}
				assert(Await.result(p.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
			}
			assertEquals(zeroCacheSerializeCount.get(), 2, "0L encodedRecordCacheMaxBytes must disable caching cleanly")
			assertEquals(leader.bridge.encodedRecordCacheReadyEntryCount, 0)
			for idx <- 0 until follower.receivedAppendBatches.size(); r <- follower.receivedAppendBatches.get(idx)._2 do {
				r.asInstanceOf[CommandRecord[BinaryCommand]].command.payload.close()
			}
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Handshake plain receive rejects unexpected InstallSnapshot before allocating staging files") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-hs-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val stagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => stagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val serverConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 512,
				inboundStagingAllocator = trackAlloc
			)
			val server = new BinaryBridgeHarnessNode("server-node", schedulerDp, addressMap, serverConfig)
			server.start()

			val snapDisk = leakGuard.createTempFile("rbs-handshake-dos-", ".bin")
			Files.write(snapDisk, Array.fill[Byte](200)(4: Byte))
			val snapSource = new FileByteSource(snapDisk, size = 200L, deleteOnClose = true)
			val clientChannel = AsynchronousSocketChannel.open()
			try {
				clientChannel.connect(server.bridge.localAddress).get(5, TimeUnit.SECONDS)
				val txCtx = new PipelinedTransmitter.Context {
					override def myAddress: SocketAddress = clientChannel.getLocalAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(server.bridge.localAddress)
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(server.bridge.localAddress))
				}
				val rxCtx = new Receiver.Context {
					override def myAddress: SocketAddress = clientChannel.getLocalAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(server.bridge.localAddress)
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(server.bridge.localAddress))
				}
				val transmitter = new PipelinedTransmitter[server.wireProtocol.ClusterWireMessage](clientChannel, txCtx)
				val receiver = new Receiver(clientChannel, rxCtx)

				val eofPromise = Promise[Receiver.Fault]()
				receiver.receive[server.wireProtocol.HandshakeResponse](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case f: Receiver.Fault => eofPromise.trySuccess(f)
					case other => eofPromise.tryFailure(new AssertionError(s"Expected fault on closed handshake channel, got $other"))
				}(using server.wireProtocol.handshakeResponseDeserializer)

				val bogusSnapshot = server.wireProtocol.InstallSnapshot(
					correlationId = CorrelationId(1.toShort),
					inquirerTerm = term(1),
					snapshot = SnapshotData[String](1L, term(1), SoleElectorateChange[String](term(1), "req", term(1), Set("a"), Set("a")), 1L, snapSource),
					batch = IArray.empty[Record],
					leaderCommit = 1L,
					termAtLeaderCommit = term(1)
				)
				transmitter.transmit(bogusSnapshot, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using server.wireProtocol.clusterWireMessageSerializer)

				val fault = Await.result(eofPromise.future, 5.seconds)
				assert(fault.isInstanceOf[Receiver.ChannelClosedByPeer] || fault.isInstanceOf[Receiver.ReceptionFailure], s"Expected server teardown, got $fault")
				assertEquals(stagedPaths.size(), 0, "Handshake plain receive must reject streaming message before allocating any ByteSink")
			} finally {
				snapSource.close()
				try clientChannel.close() catch { case _: Throwable => () }
				server.stop()
			}
		}
	}

	testWithSchedulingProvider("Unbound ParticipantInboundPort closes staged ByteSource inside opaque ClientCommand") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-unbound-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val stagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => stagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val serverConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 512,
				inboundStagingAllocator = trackAlloc
			)
			val server = new BinaryBridgeHarnessNode("server-node", schedulerDp, addressMap, serverConfig)
			server.startUnbound()

			val cmdDisk = leakGuard.createTempFile("rbs-unbound-cmd-", ".bin")
			Files.write(cmdDisk, Array.fill[Byte](200)(6: Byte))
			val cmdSource = new FileByteSource(cmdDisk, size = 200L, deleteOnClose = true)
			val client = new SingleNodeClientProbe(server)(server.bridge.localAddress)(using strDeserializer)
			try {
				Await.result(client.connect(5000L), 5.seconds)
				client.sendCommand(BinaryCommand("unbound-opaque", cmdSource))

				val allocDeadline = System.currentTimeMillis() + 5000L
				while stagedPaths.isEmpty && System.currentTimeMillis() < allocDeadline do Thread.sleep(10)
				assertEquals(stagedPaths.size(), 1, "Expected 1 disk-staged ByteSource inside opaque ClientCommand")
				assertEventuallyDeleted(stagedPaths.get(0))
			} finally {
				cmdSource.close()
				client.close()
				server.stop()
			}
		}
	}

	testWithSchedulingProvider("Nio2ClusterCommandClientSdm rejects out-of-phase InstallSnapshot at discriminator before staging files") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-client-dos-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val clientStagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => clientStagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val transportConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 512,
				inboundStagingAllocator = trackAlloc
			)
			val dummySdm = new BinaryBridgeHarnessNode("dummy-sdm", schedulerDp, addressMap, transportConfig)
			val serverSocket = AsynchronousServerSocketChannel.open().bind(new InetSocketAddress("127.0.0.1", 0))
			val serverAddress = serverSocket.getLocalAddress
			val acceptFuture = serverSocket.accept()

			val snapDisk = leakGuard.createTempFile("rbs-client-dos-", ".bin")
			Files.write(snapDisk, Array.fill[Byte](200)(3: Byte))
			val snapSource = new FileByteSource(snapDisk, size = 200L, deleteOnClose = true)
			object CommandClientSdm extends Nio2ClusterCommandClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = BinaryCommand
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = String
				override val sequencer: SchedulingDoer = schedulerDp.provide("rbs-dos-client")
				override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
					transportConfig = transportConfig,
					commandTimeout = 5000L
				)
				override given clientCommandSerializer: Serializer[ClientCommand] = dummySdm.clientCommandSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
				override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = strDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = serverAddress
			}
			val client = new CommandClientSdm.ClusterCommandClient(ListSet("dummy-sdm"))
			var serverConn: AsynchronousSocketChannel | Null = null
			try {
				CommandClientSdm.sequencer.run {
					client.submit(BinaryCommand("trigger-connect", BufferByteSource(Array.emptyByteArray)))
				}
				serverConn = acceptFuture.get(5, TimeUnit.SECONDS)
				val rxCtx = new Receiver.Context {
					override def myAddress: SocketAddress = serverAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.empty
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty)
				}
				val txCtx = new PipelinedTransmitter.Context {
					override def myAddress: SocketAddress = serverAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.empty
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty)
				}
				val serverRx = new Receiver(serverConn, rxCtx)
				val serverTx = new PipelinedTransmitter[dummySdm.wireProtocol.ClusterWireMessage](serverConn, txCtx)

				val handshakePromise = Promise[dummySdm.wireProtocol.HandshakeRequest]()
				serverRx.receive[dummySdm.wireProtocol.HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case m: dummySdm.wireProtocol.HandshakeRequest => handshakePromise.trySuccess(m)
					case f: Receiver.Fault => handshakePromise.tryFailure(new RuntimeException(s"Fault: $f"))
				}(using dummySdm.wireProtocol.handshakeRequestDeserializer)
				assert(Await.result(handshakePromise.future, 5.seconds).isInstanceOf[dummySdm.wireProtocol.ClientHandshake])

				val ack = dummySdm.wireProtocol.HandshakeAck("dummy-sdm", ProtocolVersion.OF_THIS_PROJECT, transportConfig.localReceiverControlCapacity)
				serverTx.transmit(ack, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using dummySdm.wireProtocol.clusterWireMessageSerializer)

				val triggerReqPromise = Promise[dummySdm.wireProtocol.ClientRpcRequest]()
				serverRx.receive[dummySdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case m: dummySdm.wireProtocol.ClientRpcRequest => triggerReqPromise.trySuccess(m)
					case f: Receiver.Fault => triggerReqPromise.tryFailure(new RuntimeException(s"Fault: $f"))
				}(using dummySdm.wireProtocol.clientRpcRequestDeserializer)
				assert(Await.result(triggerReqPromise.future, 5.seconds).isInstanceOf[dummySdm.wireProtocol.SubmitClientCommand])

				val clientCloseObserved = Promise[Receiver.Fault]()
				serverRx.receive[dummySdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case f: Receiver.Fault => clientCloseObserved.trySuccess(f)
					case other => clientCloseObserved.tryFailure(new AssertionError(s"Expected client close fault, got $other"))
				}(using dummySdm.wireProtocol.clientRpcRequestDeserializer)

				val unexpectedStream = dummySdm.wireProtocol.InstallSnapshot(
					correlationId = CorrelationId(1.toShort),
					inquirerTerm = term(1),
					snapshot = SnapshotData[String](1L, term(1), SoleElectorateChange[String](term(1), "req", term(1), Set("a"), Set("a")), 1L, snapSource),
					batch = IArray.empty[Record],
					leaderCommit = 1L,
					termAtLeaderCommit = term(1)
				)
				serverTx.transmit(unexpectedStream, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using dummySdm.wireProtocol.clusterWireMessageSerializer)

				val fault = Await.result(clientCloseObserved.future, 5.seconds)
				assert(fault.isInstanceOf[Receiver.ChannelClosedByPeer] || fault.isInstanceOf[Receiver.ReceptionFailure], s"Expected client connection teardown, got $fault")
				assertEquals(clientStagedPaths.size(), 0, "Client must reject out-of-phase InstallSnapshot at byte 0 before staging")
			} finally {
				snapSource.close()
				client.close()
				dummySdm.stop()
				if serverConn != null then try serverConn.close() catch { case _: Throwable => () }
				try serverSocket.close() catch { case _: Throwable => () }
			}
		}
	}

	testWithSchedulingProvider("Nio2ClusterCommandClientSdm closes staged ByteSource on unmatched SubmitClientCommandReply") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-client-unmatched-") { leakGuard =>
			val clientStagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => clientStagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val transportConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 512,
				inboundStagingAllocator = trackAlloc
			)
			object ReplyStreamSdm extends BridgeWireProtocolCdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = String
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = ByteSource
				override given participantIdSerializer: Serializer[ParticipantId] = strSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
				override given clientCommandSerializer: Serializer[ClientCommand] = strSerializer
				override given clientCommandDeserializer: Deserializer[ClientCommand] = strDeserializer
				override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = summon[Serializer[ByteSource]]
			}

			val serverSocket = AsynchronousServerSocketChannel.open().bind(new InetSocketAddress("127.0.0.1", 0))
			val serverAddress = serverSocket.getLocalAddress
			val acceptFuture = serverSocket.accept()

			val replyDisk = leakGuard.createTempFile("rbs-client-unmatched-reply-", ".bin")
			Files.write(replyDisk, Array.fill[Byte](200)(11: Byte))
			val replySource = new FileByteSource(replyDisk, size = 200L, deleteOnClose = true)
			object ReplyStreamClientSdm extends Nio2ClusterCommandClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = String
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = ByteSource
				override val sequencer: SchedulingDoer = schedulerDp.provide("rbs-unmatched-client")
				override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
					transportConfig = transportConfig,
					commandTimeout = 5000L
				)
				override given clientCommandSerializer: Serializer[ClientCommand] = strSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
				override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = summon[Deserializer[ByteSource]]
				override def contactAddressOf(id: ParticipantId): SocketAddress = serverAddress
			}
			val client = new ReplyStreamClientSdm.ClusterCommandClient(ListSet("reply-sdm"))
			var serverConn: AsynchronousSocketChannel | Null = null
			try {
				ReplyStreamClientSdm.sequencer.run {
					client.submit("trigger-connect")
				}
				serverConn = acceptFuture.get(5, TimeUnit.SECONDS)
				val rxCtx = new Receiver.Context {
					override def myAddress: SocketAddress = serverAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.empty
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty)
				}
				val txCtx = new PipelinedTransmitter.Context {
					override def myAddress: SocketAddress = serverAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.empty
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty)
				}
				val serverRx = new Receiver(serverConn, rxCtx)
				val serverTx = new PipelinedTransmitter[ReplyStreamSdm.wireProtocol.ClusterWireMessage](serverConn, txCtx)

				val handshakePromise = Promise[ReplyStreamSdm.wireProtocol.HandshakeRequest]()
				serverRx.receive[ReplyStreamSdm.wireProtocol.HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case m: ReplyStreamSdm.wireProtocol.HandshakeRequest => handshakePromise.trySuccess(m)
					case f: Receiver.Fault => handshakePromise.tryFailure(new RuntimeException(s"Fault: $f"))
				}(using ReplyStreamSdm.wireProtocol.handshakeRequestDeserializer)
				assert(Await.result(handshakePromise.future, 5.seconds).isInstanceOf[ReplyStreamSdm.wireProtocol.ClientHandshake])

				val ack = ReplyStreamSdm.wireProtocol.HandshakeAck("reply-sdm", ProtocolVersion.OF_THIS_PROJECT, transportConfig.localReceiverControlCapacity)
				serverTx.transmit(ack, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using ReplyStreamSdm.wireProtocol.clusterWireMessageSerializer)

				val triggerReqPromise = Promise[ReplyStreamSdm.wireProtocol.ClientRpcRequest]()
				serverRx.receive[ReplyStreamSdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case m: ReplyStreamSdm.wireProtocol.ClientRpcRequest => triggerReqPromise.trySuccess(m)
					case f: Receiver.Fault => triggerReqPromise.tryFailure(new RuntimeException(s"Fault: $f"))
				}(using ReplyStreamSdm.wireProtocol.clientRpcRequestDeserializer)
				assert(Await.result(triggerReqPromise.future, 5.seconds).isInstanceOf[ReplyStreamSdm.wireProtocol.SubmitClientCommand])

				val unmatchedReply = ReplyStreamSdm.wireProtocol.SubmitClientCommandReply(
					CorrelationId(99.toShort),
					ReplyStreamSdm.Processed(1L, replySource)
				)
				serverTx.transmit(unmatchedReply, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using ReplyStreamSdm.wireProtocol.clusterWireMessageSerializer)

				val allocDeadline = System.currentTimeMillis() + 5000L
				while clientStagedPaths.isEmpty && System.currentTimeMillis() < allocDeadline do Thread.sleep(10)
				assertEquals(clientStagedPaths.size(), 1, "Expected 1 client-staged ByteSource from unmatched SubmitClientCommandReply")
				assertEventuallyDeleted(clientStagedPaths.get(0))
			} finally {
				replySource.close()
				client.close()
				if serverConn != null then try serverConn.close() catch { case _: Throwable => () }
				try serverSocket.close() catch { case _: Throwable => () }
			}
		}
	}

	testWithSchedulingProvider("Established ClientConnection rejects out-of-phase InstallSnapshot at byte 0 before allocating staging files") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-cc-dos-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val stagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => stagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val serverConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 512,
				inboundStagingAllocator = trackAlloc
			)
			val server = new BinaryBridgeHarnessNode("server-node", schedulerDp, addressMap, serverConfig)
			server.start()

			val snapDisk = leakGuard.createTempFile("rbs-client-conn-dos-", ".bin")
			Files.write(snapDisk, Array.fill[Byte](200)(12: Byte))
			val snapSource = new FileByteSource(snapDisk, size = 200L, deleteOnClose = true)
			val clientChannel = AsynchronousSocketChannel.open()
			try {
				clientChannel.connect(server.bridge.localAddress).get(5, TimeUnit.SECONDS)
				val txCtx = new PipelinedTransmitter.Context {
					override def myAddress: SocketAddress = clientChannel.getLocalAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(server.bridge.localAddress)
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(server.bridge.localAddress))
				}
				val rxCtx = new Receiver.Context {
					override def myAddress: SocketAddress = clientChannel.getLocalAddress
					override def oPeerAddress: Maybe[SocketAddress] = Maybe.some(server.bridge.localAddress)
					override def channelId: ChannelId = new ChannelId(ChannelOrigin.INITIATED, Maybe.some(server.bridge.localAddress))
				}
				val transmitter = new PipelinedTransmitter[server.wireProtocol.ClusterWireMessage](clientChannel, txCtx)
				val receiver = new Receiver(clientChannel, rxCtx)

				val ackPromise = Promise[server.wireProtocol.HandshakeResponse]()
				receiver.receive[server.wireProtocol.HandshakeResponse](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case m: server.wireProtocol.HandshakeResponse => ackPromise.trySuccess(m)
					case f: Receiver.Fault => ackPromise.tryFailure(new RuntimeException(s"Handshake fault: $f"))
				}(using server.wireProtocol.handshakeResponseDeserializer)
				transmitter.transmit(
					server.wireProtocol.ClientHandshake(serverConfig.supportedVersions),
					ProtocolVersion.OF_THIS_PROJECT
				) { _ => () }(using server.wireProtocol.clusterWireMessageSerializer)
				assert(Await.result(ackPromise.future, 5.seconds).isInstanceOf[server.wireProtocol.HandshakeAck])

				val serverClosePromise = Promise[Receiver.Fault]()
				receiver.receive[server.wireProtocol.HandshakeResponse](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
					case f: Receiver.Fault => serverClosePromise.trySuccess(f)
					case other => serverClosePromise.tryFailure(new AssertionError(s"Expected connection close fault, got $other"))
				}(using server.wireProtocol.handshakeResponseDeserializer)

				val bogusSnapshot = server.wireProtocol.InstallSnapshot(
					correlationId = CorrelationId(1.toShort),
					inquirerTerm = term(1),
					snapshot = SnapshotData[String](1L, term(1), SoleElectorateChange[String](term(1), "req", term(1), Set("a"), Set("a")), 1L, snapSource),
					batch = IArray.empty[Record],
					leaderCommit = 1L,
					termAtLeaderCommit = term(1)
				)
				transmitter.transmit(bogusSnapshot, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using server.wireProtocol.clusterWireMessageSerializer)

				val fault = Await.result(serverClosePromise.future, 5.seconds)
				assert(fault.isInstanceOf[Receiver.ChannelClosedByPeer] || fault.isInstanceOf[Receiver.ReceptionFailure], s"Expected server teardown, got $fault")
				assertEquals(stagedPaths.size(), 0, "Established ClientConnection must reject out-of-phase InstallSnapshot at byte 0 before staging")
			} finally {
				snapSource.close()
				try clientChannel.close() catch { case _: Throwable => () }
				server.stop()
			}
		}
	}

	testWithSchedulingProvider("Out-of-line InstallSnapshot adoption deletes batchSource skeleton immediately while snapshot and nested sources remain readable") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-adopt-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val stagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => stagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val leaderConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor,
				stagedBatchInlineThreshold = RingLength(1)
			)
			val followerConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor,
				stagedBatchInlineThreshold = RingLength(1),
				inboundStagingAllocator = trackAlloc
			)
			val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, leaderConfig)
			val follower = new BinaryBridgeHarnessNode("follower-node", schedulerDp, addressMap, followerConfig)
			leader.start()
			follower.start()

			val snapDisk = leakGuard.createTempFile("rbs-adopt-snap-", ".bin")
			val snapBytes = Array.fill[Byte](200)(5: Byte)
			Files.write(snapDisk, snapBytes)
			val cmdDisk = leakGuard.createTempFile("rbs-adopt-cmd-", ".bin")
			val cmdBytes = Array.fill[Byte](200)(8: Byte)
			Files.write(cmdDisk, cmdBytes)
			val snapSource = new FileByteSource(snapDisk, size = 200L, deleteOnClose = true)
			val cmdSource = new FileByteSource(cmdDisk, size = 200L, deleteOnClose = true)
			try {
				val snap = SnapshotData[String](10L, term(1), SoleElectorateChange[String](term(1), "req", term(1), Set("leader-node"), Set("leader-node", "follower-node")), 9L, snapSource)
				val batch = IArray[Record](CommandRecord(term(1), BinaryCommand("adopt-" + ("D" * 260), cmdSource)))
				val snapResPromise = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".installSnapshot(term(1), snap, batch, 10L, term(1)).andThen(snapResPromise.success, snapResPromise.failure)
				}
				val res = Await.result(snapResPromise.future, 10.seconds)
				assert(res.isInstanceOf[AppendResult_Accepted])
				assertEquals(stagedPaths.size(), 3, "Expected snapshot, batch skeleton, and nested command staging files")
				// Order of allocation during InstallSnapshot deserialization: 0 = stateMachineSnapshot, 1 = batchSource skeleton, 2 = nested command payload.
				assertEventuallyDeleted(stagedPaths.get(1))
				assert(Files.exists(stagedPaths.get(2)), "Adopted nested ByteSource must remain open and readable until follower consumes it")

				val (_, receivedSnapBytes, receivedBatch) = follower.receivedSnapshots.get(0)
				assertEquals(receivedSnapBytes.toSeq, snapBytes.toSeq)
				val adoptedNested = receivedBatch.head.asInstanceOf[CommandRecord[BinaryCommand]].command.payload
				drainAndVerifySource(adoptedNested, cmdBytes)
				assertEventuallyDeleted(stagedPaths.get(0))
				assertEventuallyDeleted(stagedPaths.get(2))
			} finally {
				snapSource.close()
				cmdSource.close()
				leader.stop()
				follower.stop()
			}
		}
	}

	testWithSchedulingProvider("ConsensusParticipant with discardClientCommand and Workspace ownership eagerly deletes staged FileByteSources on RedirectTo, partial-fusion duplicate skip, and quiesce") { schedulerDp =>
		StagingDirectoryLeakGuard.withGuard("matrix-rbs-discard-") { leakGuard =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val followerStagedPaths = new CopyOnWriteArrayList[Path]()
			val baseAlloc = leakGuard.allocator(inMemoryThreshold = 64)
			val trackAlloc: ByteSink.Allocator = expectedSize => {
				val sink = baseAlloc.allocate(expectedSize)
				sink match {
					case fbs: FileByteSink => followerStagedPaths.add(fbs.path)
					case _ => ()
				}
				sink
			}
			val transportConfig = ClusterBridgeConfig(
				sizeOfBuffersInRing = 256,
				maxRingLengthForTransmission = RingLength(16),
				maxRingLengthForReception = RingLength(16),
				recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor,
				stagedBatchInlineThreshold = RingLength(1),
				inboundStagingAllocator = trackAlloc
			)

			val discardedTags = new CopyOnWriteArrayList[String]()
			val discardedCommandSources = new CopyOnWriteArrayList[ByteSource]()

			class BinaryConsensusFollower(nodeId: String) extends ConsensusParticipantSdm with Nio2ClusterBridgeCdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = BinaryCommand
				override def discardClientCommand(command: ClientCommand): Unit = {
					sequencer.checkWithin()
					discardedTags.add(command.tag)
					discardedCommandSources.add(command.payload)
					command.payload.close()
				}
				override type StateMachineResponse = String

				override val sequencer: SchedulingDoer = schedulerDp.provide(s"discard-seq-$nodeId")
				override val bridgeConfig: ClusterBridgeConfig = transportConfig

				private val bsSerializer: Serializer[ByteSource] = summon
				private val bsDeserializer: Deserializer[ByteSource] = summon
				override given participantIdSerializer: Serializer[ParticipantId] = strSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer
				override given clientCommandSerializer: Serializer[ClientCommand] = (cmd: BinaryCommand, writer: Serializer.Writer) => {
					strSerializer.serialize(cmd.tag, writer)
					writer.write(cmd.payload)(using bsSerializer, ValueOrReferenceTest.whenReference)
					writer.putBoolean(false)
				}
				override given clientCommandDeserializer: Deserializer[ClientCommand] = (reader: Deserializer.Reader) => {
					val tag = strDeserializer.deserialize(reader)
					val payload = reader.read[ByteSource](using bsDeserializer, ValueOrReferenceTest.whenReference)
					reader.readBoolean()
					BinaryCommand(tag, payload, None)
				}
				override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = strSerializer

				override def contactAddressOf(id: ParticipantId): SocketAddress =
					addressMap.getOrDefault(id, new InetSocketAddress("127.0.0.1", 0))
				override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

				val bridge: Nio2ClusterBridge = new Nio2ClusterBridge(nodeId)
				override type WS = MemoryWorkspace

				final class MemoryWorkspace extends Workspace {
					var currentTerm: Term = PRE_INIT
					var votedFor: Maybe[ParticipantId] = Maybe.empty
					val logBuffer = new scala.collection.mutable.ArrayBuffer[Record]()
					var _offset: RecordIndex = 1L
					var maybeSnapshot: Maybe[SnapshotData[ParticipantId]] = Maybe.empty

					/** Invokes `retire` for each evicted [[CommandRecord]] whose command instance is not aliased in `retained`. */
					private def discardEvictedCommands(evicted: IterableOnce[Record], retained: collection.Seq[Record], retire: ClientCommand => Unit = discardClientCommand): Unit = {
						evicted.iterator.foreach {
							case cr: CommandRecord[ClientCommand] @unchecked =>
								val stillRetained = retained.exists {
									case r: CommandRecord[ClientCommand] @unchecked => r.command eq cr.command
									case _ => false
								}
								if !stillRetained then retire(cr.command)
							case _ => ()
						}
					}

					override def getCurrentTerm: Term = currentTerm
					override def setCurrentTerm(t: Term): Unit = currentTerm = t
					override def getVotedFor: Maybe[ParticipantId] = votedFor
					override def setVotedFor(v: Maybe[ParticipantId]): Unit = votedFor = v
					override def logBufferOffset: RecordIndex = _offset
					override def firstEmptyRecordIndex: RecordIndex = _offset + logBuffer.size
					override def getRecordAt(index: RecordIndex): Record = logBuffer((index - _offset).toInt)
					override def getRecordsBetween(from: RecordIndex, until: RecordIndex): IArray[Record] =
						IArray.from(logBuffer.slice((from - _offset).toInt, (until - _offset).toInt))
					override def appendRecord(record: Record): Unit = logBuffer.addOne(record)
					override def truncateSuffix(fromIndex: RecordIndex): Unit = {
						val cut = (fromIndex - _offset).toInt
						if cut < logBuffer.size then {
							val retained = logBuffer.slice(0, cut)
							val evicted = logBuffer.slice(cut, logBuffer.size)
							logBuffer.takeInPlace(cut)
							discardEvictedCommands(evicted, retained)
						}
					}
					override def resetLog(snapshot: SnapshotData[ParticipantId], tailRecords: IArray[Record], retireEvictedCommand: ClientCommand => Unit = discardClientCommand): Unit = {
						val oldRecords = logBuffer.toArray
						logBuffer.clear()
						logBuffer.addAll(tailRecords)
						discardEvictedCommands(oldRecords, tailRecords, retireEvictedCommand)
						// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
						maybeSnapshot = Maybe(snapshot)
						_offset = snapshot.lastIncludedRecordIndex + 1L
					}
					override def truncatePrefix(snapshot: SnapshotData[ParticipantId]): Unit = {
						val newOffset = snapshot.lastIncludedRecordIndex + 1L
						val dropCount = (newOffset - _offset).toInt
						if dropCount > 0 then {
							val actualDrop = dropCount.min(logBuffer.size)
							val evicted = logBuffer.slice(0, actualDrop)
							if dropCount >= logBuffer.size then logBuffer.clear()
							else logBuffer.dropInPlace(dropCount)
							_offset = newOffset
							discardEvictedCommands(evicted, logBuffer)
						}
						// Superseded snapshots are retired post-persistence and borrow-safely by PrimaryState.
						maybeSnapshot = Maybe(snapshot)
					}
					override def latestSnapshot: Maybe[SnapshotData[ParticipantId]] = maybeSnapshot
					override def release(): sequencer.Capture[Unit] = {
						val remaining = logBuffer.toArray
						logBuffer.clear()
						discardEvictedCommands(remaining, Array.empty[Record])
						maybeSnapshot.foreach(_.stateMachineSnapshot.close())
						maybeSnapshot = Maybe.empty
						sequencer.Capture_unit
					}
				}

				val ws = new MemoryWorkspace

				object memStorage extends Storage {
					override def load: sequencer.Capture[WS] = sequencer.Keeper(ws)
					override def save(workspace: WS): sequencer.Capture[Unit] = sequencer.Capture_unit
				}

				object machine extends StateMachine {
					override def applyClientCommand(index: RecordIndex, command: ClientCommand): sequencer.Capture[StateMachineResponse] =
						sequencer.Keeper(s"ok-${command.tag}")
					override def recoverIndexOfLastAppliedCommand: sequencer.Capture[RecordIndex] = sequencer.Keeper(0L)
					override def takeSnapshot(): sequencer.Capture[SnapshotByteSource] =
						sequencer.Keeper(new BufferByteSource(ByteBuffer.allocate(0)))
					override def installSnapshot(data: SnapshotByteSource): sequencer.Capture[Unit] =
						sequencer.Capture_unit
				}

				val becameFollowerPromise = Promise[Unit]()
				// Retain a strong reference because ConsensusParticipant registers listeners in a WeakHashMap.
				private val listener: DefaultNotificationListener = new DefaultNotificationListener {
					override def onBecameFollower(previous: RoleOrdinal, term: Term, leaderId: ParticipantId): Unit =
						becameFollowerPromise.trySuccess(())
				}
				var participant: ConsensusParticipant = uninitialized
				@volatile var stopped: Boolean = false

				/** Boots [[participant]] and [[bridge]] on [[sequencer]], registers the bound socket address in `addressMap`, and awaits startup completion. */
				def start(): Unit = {
					val startedPromise = Promise[Unit]()
					sequencer.run {
						participant = new ConsensusParticipant(
							bridge,
							memStorage,
							machine,
							Maybe(Set("leader-node", "follower-node")),
							Seq(listener)
						)
						bridge.start()
						addressMap.put(nodeId, bridge.localAddress)
						startedPromise.trySuccess(())
					}
					Await.result(startedPromise.future, 5.seconds)
				}

				/** Disposes [[participant]] on [[sequencer]] (awaiting deferred workspace release) and closes [[bridge]] idempotently. */
				def stop(): Unit = {
					if !stopped then {
						stopped = true
						val done = Promise[Unit]()
						sequencer.run {
							if participant != null then participant.dispose().andThen(_ => done.trySuccess(()), done.tryFailure)
							else done.trySuccess(())
						}
						Await.result(done.future, 10.seconds)
						bridge.close()
					}
				}
			}

			val leader = new BinaryBridgeHarnessNode("leader-node", schedulerDp, addressMap, ClusterBridgeConfig(sizeOfBuffersInRing = 256, maxRingLengthForTransmission = RingLength(16), maxRingLengthForReception = RingLength(16), recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor, stagedBatchInlineThreshold = RingLength(1)))
			val follower = new BinaryConsensusFollower("follower-node")
			leader.start()
			follower.start()

			val f1Disk = leakGuard.createTempFile("rbs-disc-1-", ".bin")
			val f1Bytes = Array.fill[Byte](200)(1: Byte)
			Files.write(f1Disk, f1Bytes)
			val f2Disk = leakGuard.createTempFile("rbs-disc-client-", ".bin")
			Files.write(f2Disk, Array.fill[Byte](200)(2: Byte))
			val f3Disk = leakGuard.createTempFile("rbs-disc-dup-", ".bin")
			Files.write(f3Disk, Array.fill[Byte](200)(3: Byte))
			val f4Disk = leakGuard.createTempFile("rbs-disc-new-", ".bin")
			val f4Bytes = Array.fill[Byte](200)(4: Byte)
			Files.write(f4Disk, f4Bytes)

			val s1 = new FileByteSource(f1Disk, size = 200L, deleteOnClose = true)
			val s2 = new FileByteSource(f2Disk, size = 200L, deleteOnClose = true)
			val s3 = new FileByteSource(f3Disk, size = 200L, deleteOnClose = true)
			val s4 = new FileByteSource(f4Disk, size = 200L, deleteOnClose = true)
			val client = new SingleNodeClientProbe(follower)(follower.bridge.localAddress)(using strDeserializer)
			try {
				// 1. Append initial EC (idx 1) + cmd-1 (idx 2, staged file index 1 on follower after batchSource index 0)
				val ec = SoleElectorateChange[String](term(1), "ec", term(1), Set("leader-node", "follower-node"), Set("leader-node", "follower-node"))
				val append1 = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".appendRecords(
						term(1), 0L, PRE_INIT,
						IArray(ec, CommandRecord(term(1), BinaryCommand("cmd-1-" + ("A" * 260), s1))),
						1L, term(1)
					).andThen(append1.success, append1.failure)
				}
				assert(Await.result(append1.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
				Await.result(follower.becameFollowerPromise.future, 5.seconds)
				assertEquals(followerStagedPaths.size(), 2)
				assertEventuallyDeleted(followerStagedPaths.get(0)) // batchSource skeleton
				val retainedCmd1Path = followerStagedPaths.get(1)
				assert(Files.exists(retainedCmd1Path), "Adopted cmd-1 temp file must stay open in follower workspace")

				// 2. Submit client command carrying FileByteSource to Follower -> RedirectTo + eager discard deletes follower staged file!
				Await.result(client.connect(5000L), 5.seconds)
				val clientReply = Await.result(client.sendCommand(BinaryCommand("client-rejected", s2)), 5.seconds)
				assert(clientReply.isInstanceOf[follower.RedirectTo])
				assertEquals(followerStagedPaths.size(), 3)
				val rejectedClientPath = followerStagedPaths.get(2)
				assertEventuallyDeleted(rejectedClientPath)
				assert(discardedTags.contains("client-rejected"))
				assert(Files.exists(retainedCmd1Path))

				// 3. Send out-of-line AppendRecords with [dup(idx 2), new(idx 3)] -> dup discarded immediately, new stays open!
				val append2 = Promise[AppendResult]()
				leader.sequencer.run {
					import leader.bridge.*
					"follower-node".appendRecords(
						term(1), 1L, term(1),
						IArray(
							CommandRecord(term(1), BinaryCommand("cmd-1-dup-" + ("B" * 260), s3)),
							CommandRecord(term(1), BinaryCommand("cmd-2-new-" + ("C" * 260), s4))
						),
						1L, term(1)
					).andThen(append2.success, append2.failure)
				}
				assert(Await.result(append2.future, 10.seconds).isInstanceOf[AppendResult_Accepted])
				assertEquals(followerStagedPaths.size(), 6)
				assertEventuallyDeleted(followerStagedPaths.get(3)) // batchSource 2 skeleton
				assertEventuallyDeleted(followerStagedPaths.get(4)) // skipped duplicate cmd-1-dup
				val retainedCmd2Path = followerStagedPaths.get(5)
				assert(Files.exists(retainedCmd2Path), "Adopted cmd-2-new temp file must remain open in workspace")
				assertEquals(discardedTags.size(), 2)

				// 4. Quiesce/dispose follower -> workspace release discards remaining cmd-1 and cmd-2-new, deleting their temp files!
				follower.stop()
				assertEventuallyDeleted(retainedCmd1Path)
				assertEventuallyDeleted(retainedCmd2Path)
				assertEquals(discardedTags.size(), 4)
			} finally {
				s1.close()
				s2.close()
				s3.close()
				s4.close()
				client.close()
				leader.stop()
				if !follower.stopped then follower.stop()
			}
		}
	}
}
