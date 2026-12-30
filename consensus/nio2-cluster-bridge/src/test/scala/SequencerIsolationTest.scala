package readren.consensus
package bridge.nio2

import munit.FunSuite
import readren.common.*
import readren.consensus.protocol.*
import readren.channel.nio2.{PipelinedTransmitter, Receiver}
import readren.channel.nio2.RingLength
import readren.serialization.VLQ
import readren.serialization.*
import readren.serialization.CommonSerializers.given
import readren.sequencer.{Doer, MilliDuration, SchedulingDoer, SchedulingExtension}
import readren.sequencer.providers.StandardSchedulingDp

import java.io.{ByteArrayOutputStream, IOException}
import java.net.{InetSocketAddress, SocketAddress, StandardSocketOptions}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousSocketChannel, CompletionHandler, ServerSocketChannel, SocketChannel}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Comparator
import java.util.concurrent.*
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.collection.immutable.ListSet
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}
import scala.util.Success

class SequencerIsolationTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	override val munitTimeout: Duration = 60.seconds

	private val strSerializer: Serializer[String] = summon
	private val strDeserializer: Deserializer[String] = summon

	private case class BinaryPayloadCommand(label: String, payload: ByteSource)

	private inline def term(i: Int): Term = i.asInstanceOf[Term]

	private def assertEventuallyDeleted(path: Path, timeoutMillis: Long = 5000L): Unit = {
		val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
		while Files.exists(path) && System.nanoTime() < deadline do Thread.sleep(5)
		assert(!Files.exists(path), s"Temporary staging file $path was not deleted within ${timeoutMillis}ms")
	}

	/** Delegating [[SchedulingDoer]] test wrapper recording schedule allocations, activations, and cancellations while preserving [[Doer.isInSequence]] identity. */
	private final class CountingSchedulingDoer(val delegate: SchedulingDoer) extends Doer, SchedulingExtension {
		override type Tag = delegate.Tag
		override val tag: Tag = delegate.tag
		override type Schedule = delegate.Schedule
		override type Delay = delegate.Delay

		val delayScheduleCount = new AtomicInteger(0)
		val fixedRateScheduleCount = new AtomicInteger(0)
		val fixedDelayScheduleCount = new AtomicInteger(0)
		val scheduleCount = new AtomicInteger(0)
		val cancelCount = new AtomicInteger(0)

		override def executeSequentially(runnable: Runnable): Unit = delegate.executeSequentially(runnable)
		override def currentExecutionSerial: Doer.ExecutionSerial = delegate.currentExecutionSerial
		override def currentlyRunningDoer: Maybe[Doer] =
			if delegate.currentlyRunningDoer.value eq delegate then Maybe.some(this)
			else delegate.currentlyRunningDoer

		override def newDelaySchedule(delay: MilliDuration): Delay = {
			delayScheduleCount.incrementAndGet()
			delegate.newDelaySchedule(delay)
		}

		override def newFixedRateSchedule(initialDelay: MilliDuration, interval: MilliDuration): Schedule = {
			fixedRateScheduleCount.incrementAndGet()
			delegate.newFixedRateSchedule(initialDelay, interval)
		}

		override def newFixedDelaySchedule(initialDelay: MilliDuration, delay: MilliDuration): Schedule = {
			fixedDelayScheduleCount.incrementAndGet()
			delegate.newFixedDelaySchedule(initialDelay, delay)
		}

		override def scheduleSequentially(schedule: Schedule, routine: Schedule => Unit): Unit = {
			scheduleCount.incrementAndGet()
			delegate.scheduleSequentially(schedule, routine)
		}

		override def cancel(schedule: Schedule): Unit = {
			cancelCount.incrementAndGet()
			delegate.cancel(schedule)
		}

		override def cancelAll(): Unit = delegate.cancelAll()
		override def wasActivated(schedule: Schedule): Boolean = delegate.wasActivated(schedule)
		override def isCanceled(schedule: Schedule): Boolean = delegate.isCanceled(schedule)
	}

	/** Instrumented [[Nio2ClusterBridgeCdm]] harness that records a failure whenever `sequencer.isInSequence` is true inside codecs, DNS lookups, staging sink allocation/writes/sealing/discard, file deletion, or blocking I/O executor tasks. */
	private class InstrumentedNode(
		val nodeId: String,
		val schedulerDp: SchedulingDoerProvider,
		val addressMap: ConcurrentHashMap[String, SocketAddress],
		baseConfig: ClusterBridgeConfig,
		inMemoryStagingThreshold: Int = 64,
		customContactAddress: Option[String => SocketAddress] = None,
		customBlockingIoExecutor: Option[Executor] = None,
		customBatchCodecExecutor: Option[ExecutorService] = None,
		onCodecSubmissionOnSequencer: Int => Unit = _ => (),
		enforceDualIsolation: Boolean = false,
		customSequencer: Option[SchedulingDoer] = None,
		onSerializeParticipantId: String => Unit = _ => (),
		onSerializeClientCommand: BinaryPayloadCommand => Unit = _ => ()
	) extends Nio2ClusterBridgeCdm {

		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = BinaryPayloadCommand
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String

		override val sequencer: SchedulingDoer = customSequencer.getOrElse(schedulerDp.provide(s"iso-seq-$nodeId"))

		val violations = new CopyOnWriteArrayList[String]()
		val stagedPaths = new CopyOnWriteArrayList[Path]()
		val receivedSnapshots = new CopyOnWriteArrayList[(Long, Array[Byte], Seq[Record])]()
		val receivedBatches = new CopyOnWriteArrayList[(Long, Seq[Record])]()
		val receivedClientCommands = new CopyOnWriteArrayList[String]()
		val contactAddressCalls = new AtomicInteger(0)
		val blockingIoTaskCount = new AtomicInteger(0)
		@volatile var rejectSnapshots: Boolean = false
		@volatile var onBeforeSnapshotRejectClose: () => Unit = () => ()
		@volatile var throwOnInstallSnapshot: Boolean = false
		@volatile var failAsyncInstallSnapshot: Boolean = false

		private def checkNotOnSequencer(operation: String): Unit = {
			if sequencer.isInSequence then {
				val trace = Thread.currentThread().getStackTrace.take(12).mkString("\n  at ")
				violations.add(s"[$nodeId] $operation executed on sequencer thread (${Thread.currentThread().getName}):\n  at $trace")
			}
		}

		private def checkNotOnSequencerOrNio(operation: String): Unit = {
			checkNotOnSequencer(operation)
			val tName = Thread.currentThread().getName
			if enforceDualIsolation && tName.startsWith("nio2-bridge-io-") then {
				val trace = Thread.currentThread().getStackTrace.take(12).mkString("\n  at ")
				violations.add(s"[$nodeId] $operation executed on NIO.2 thread ($tName):\n  at $trace")
			}
		}

		private val bsSerializer: Serializer[ByteSource] = summon
		private val bsDeserializer: Deserializer[ByteSource] = summon

		override given participantIdSerializer: Serializer[ParticipantId] = (id: ParticipantId, writer: Serializer.Writer) => {
			onSerializeParticipantId(id)
			strSerializer.serialize(id, writer)
		}
		override given participantIdDeserializer: Deserializer[ParticipantId] = strDeserializer

		override given clientCommandSerializer: Serializer[ClientCommand] = (cmd: BinaryPayloadCommand, writer: Serializer.Writer) => {
			checkNotOnSequencer("clientCommandSerializer.serialize")
			onSerializeClientCommand(cmd)
			strSerializer.serialize(cmd.label, writer)
			writer.write(cmd.payload)(using bsSerializer, ValueOrReferenceTest.whenReference)
		}

		override given clientCommandDeserializer: Deserializer[ClientCommand] = (reader: Deserializer.Reader) => {
			checkNotOnSequencer("clientCommandDeserializer.deserialize")
			val label = strDeserializer.deserialize(reader)
			val payload = reader.read[ByteSource](using bsDeserializer, ValueOrReferenceTest.whenReference)
			BinaryPayloadCommand(label, payload)
		}

		override given stateMachineResponseSerializer: Serializer[StateMachineResponse] = (resp: String, writer: Serializer.Writer) => {
			checkNotOnSequencer("stateMachineResponseSerializer.serialize")
			strSerializer.serialize(resp, writer)
		}

		given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = (reader: Deserializer.Reader) => {
			checkNotOnSequencer("stateMachineResponseDeserializer.deserialize")
			strDeserializer.deserialize(reader)
		}

		private val instrumentedDeleteExecutor: Executor = (task: Runnable) => {
			val targetExec = customBlockingIoExecutor.getOrElse(BlockingIoExecutor.Default)
			targetExec.execute(() => {
				checkNotOnSequencerOrNio("blockingIo.filesystemTask")
				task.run()
			})
		}

		private val baseAllocator = new ByteSink.DefaultAllocator(
			inMemoryThreshold = inMemoryStagingThreshold,
			blockingIoExecutor = instrumentedDeleteExecutor
		)

		private val instrumentedAllocator: ByteSink.Allocator = (expectedSize: Long) => {
			checkNotOnSequencer("ByteSink.Allocator.allocate")
			val delegate = baseAllocator.allocate(expectedSize)
			delegate.byteSource match {
				case fbs: FileByteSource =>
					if enforceDualIsolation && Files.exists(fbs.path) then {
						violations.add(s"[$nodeId] DefaultAllocator.allocate materialized temp file eagerly on ${Thread.currentThread().getName}: ${fbs.path}")
					}
					stagedPaths.add(fbs.path)
				case _ => ()
			}
			new ByteSink {
				override def byteSource: ByteSource = delegate.byteSource
				override def expectedSize: Long = delegate.expectedSize
				override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
					checkNotOnSequencer("ByteSink.write")
					delegate.write(src, attachment, handler)
				}
				override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
					checkNotOnSequencer("ByteSink.seal")
					delegate.seal(attachment, handler)
				}
				override def discard(): Unit = {
					checkNotOnSequencer("ByteSink.discard")
					delegate.discard()
				}
			}
		}

		override val bridgeConfig: ClusterBridgeConfig = baseConfig.copy(inboundStagingAllocator = instrumentedAllocator)

		override protected def blockingIoExecutorFor(participantId: ParticipantId): Executor = {
			val underlying = customBlockingIoExecutor.getOrElse(BlockingIoExecutor.Default)
			(task: Runnable) => {
				blockingIoTaskCount.incrementAndGet()
				underlying.execute(() => {
					checkNotOnSequencerOrNio("blockingIoExecutor.task")
					task.run()
				})
			}
		}

		override protected def newBatchCodecExecutor(participantId: ParticipantId): ExecutorService = {
			val delegate = customBatchCodecExecutor.getOrElse(super.newBatchCodecExecutor(participantId))
			new AbstractExecutorService {
				override def shutdown(): Unit = delegate.shutdown()
				override def shutdownNow(): java.util.List[Runnable] = delegate.shutdownNow()
				override def isShutdown: Boolean = delegate.isShutdown
				override def isTerminated: Boolean = delegate.isTerminated
				override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = delegate.awaitTermination(timeout, unit)
				override def execute(command: Runnable): Unit = {
					if sequencer.isInSequence then onCodecSubmissionOnSequencer(sequencer.currentExecutionSerial)
					delegate.execute(() => {
						checkNotOnSequencer("batchCodecExecutor.task")
						command.run()
					})
				}
			}
		}

		override def contactAddressOf(id: ParticipantId): SocketAddress = {
			contactAddressCalls.incrementAndGet()
			checkNotOnSequencerOrNio("contactAddressOf")
			customContactAddress match {
				case Some(fn) => fn(id)
				case None => addressMap.getOrDefault(id, new InetSocketAddress("127.0.0.1", 0))
			}
		}

		override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

		val bridge: Nio2ClusterBridge = new Nio2ClusterBridge(nodeId)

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
				Predef.assert(sequencer.isInSequence)
				receivedBatches.add((prevLogIndex, batch.toSeq))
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
				assert(sequencer.isInSequence)
				if throwOnInstallSnapshot then throw new IllegalStateException("simulated synchronous onInstallSnapshot error")
				if failAsyncInstallSnapshot then {
					val cap = sequencer.Captor[AppendResult]()
					sequencer.run {
						cap.trapSync(new IOException("simulated async onInstallSnapshot failure"))
					}
					cap
				} else if rejectSnapshots then {
					onBeforeSnapshotRejectClose()
					snapshot.stateMachineSnapshot.close()
					for rec <- batch do {
						rec match {
							case cmd: CommandRecord[?] =>
								cmd.command match {
									case bpc: BinaryPayloadCommand => bpc.payload.close()
									case _ => ()
								}
							case _ => ()
						}
					}
					sequencer.Keeper(new AppendResult_Rejected(inquirerTerm, snapshot.lastIncludedRecordIndex, FOLLOWER))
				} else {
					val ch = snapshot.stateMachineSnapshot.openChannel()
					val arr = new Array[Byte](snapshot.stateMachineSnapshot.size.toInt)
					try {
						val dst = ByteBuffer.wrap(arr)
						while dst.hasRemaining && ch.read(dst) >= 0 do ()
					} finally {
						ch.close()
						snapshot.stateMachineSnapshot.close()
					}
					receivedSnapshots.add((snapshot.lastIncludedRecordIndex, arr, batch.toSeq))
					sequencer.Keeper(new AppendResult_Accepted(inquirerTerm, FOLLOWER))
				}
			}

			override def onQuiescencePermitted(leaderId: String, indexOfGrantedSec: RecordIndex): Unit = ()

			override def onCommandFromClient(command: BinaryPayloadCommand, attemptFlag: CommandAttemptFlag): sequencer.Capture[ResponseToClient] = {
				Predef.assert(sequencer.isInSequence)
				receivedClientCommands.add(command.label)
				command.payload.close()
				sequencer.Keeper(Processed(1L, s"ok:${command.label}"))
			}

			override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[String]): sequencer.Capture[ElectorateChangeResponse[String]] =
				sequencer.Keeper(ElectorateChangeResponse.SuccessfullyChanged(1L))
		}

		def start(): Unit = {
			bridge.setBound(StubParticipantInboundPort)
			bridge.start()
			addressMap.put(nodeId, bridge.localAddress)
		}

		def stop(): Unit = bridge.close()

		def assertNoViolations(): Unit = {
			assert(violations.isEmpty, s"Sequencer isolation violations on $nodeId:\n${violations.toArray.mkString("\n")}")
		}
	}

	private def encodeWirePackage[M](
		msg: M,
		serializer: Serializer[M],
		version: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
	): Array[Byte] = {
		val writer = new ChunkedHeapWriter(version)
		serializer.serialize(msg, writer)
		val encoded = writer.finish()
		val out = new ByteArrayOutputStream()
		VLQ.encodeUnsignedInt(encoded.byteLength.toInt, b => out.write(b & 0xff))
		for buf <- encoded.chunks do {
			val dup = buf.duplicate()
			val arr = new Array[Byte](dup.remaining())
			dup.get(arr)
			out.write(arr)
		}
		if encoded.nestedByteSources.isEmpty then {
			out.write(0)
		} else {
			out.write(PipelinedTransmitter.STREAM_FOLLOWS_SENTINEL_ENCODED)
			for src <- encoded.nestedByteSources do {
				out.write(PipelinedTransmitter.SUBSTREAM_BEGIN_TAG)
				VLQ.encodeUnsignedLong(src.size, b => out.write(b & 0xff))
				val ch = src.openChannel()
				try {
					val buf = ByteBuffer.allocate(src.size.toInt)
					while buf.hasRemaining && ch.read(buf) >= 0 do ()
					buf.flip()
					VLQ.encodeUnsignedInt(buf.remaining(), b => out.write(b & 0xff))
					val arr = new Array[Byte](buf.remaining())
					buf.get(arr)
					out.write(arr)
				} finally {
					ch.close()
				}
				out.write(0)
			}
			out.write(PipelinedTransmitter.SUBSTREAM_END_TAG)
		}
		out.toByteArray
	}

	private def readWirePackage[M](
		sock: SocketChannel,
		deserializer: Deserializer[M],
		version: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
	): M = {
		def readExactByte(): Byte = {
			val b = ByteBuffer.allocate(1)
			while b.hasRemaining do {
				if sock.read(b) < 0 then throw new IOException("Unexpected EOF reading wire package")
			}
			b.get(0)
		}
		def readVlqLong(): Long = {
			var acc = 0L
			var shift = 0
			var done = false
			while !done do {
				val b = readExactByte()
				acc |= (b.toLong & 0x7fL) << shift
				shift += 7
				if (b & 0x80) == 0 then done = true
			}
			acc
		}
		val payloadOut = new ByteArrayOutputStream()
		var sentinel = 0L
		var finishedControl = false
		while !finishedControl do {
			val frameLen = readVlqLong()
			if frameLen == 0L then {
				sentinel = 0L
				finishedControl = true
			} else if frameLen == PipelinedTransmitter.STREAM_FOLLOWS_SENTINEL then {
				sentinel = frameLen
				finishedControl = true
			} else {
				val arr = new Array[Byte](frameLen.toInt)
				val buf = ByteBuffer.wrap(arr)
				while buf.hasRemaining do {
					if sock.read(buf) < 0 then throw new IOException("Unexpected EOF inside frame")
				}
				payloadOut.write(arr)
			}
		}
		val controlBytes = payloadOut.toByteArray
		val src = BufferByteSource(controlBytes)
		val ch = src.openChannel()
		val reader = new ReadableChannelReader(ch, controlBytes.length.toLong, version)
		try {
			val decoded = deserializer.deserialize(reader)
			reader.requireFullyConsumed()
			decoded
		} finally {
			ch.close()
		}
	}

	testWithSchedulingProvider("Pipelined inbound bursts (writeEndBuffer & streamTransferLeftover) across EnclosingInlineArray, IsolatedInlineSlice, IsolatedOutOfLineStream, and SubmitClientCommand never execute codecs or sink I/O on sequencer") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			streamTransferBufferCapacity = 4096,
			stagedBatchInlineThreshold = RingLength(4),
			fastRpcTimeout = 5000L
		)
		val receiverNode = new InstrumentedNode("rx-node", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		receiverNode.start()

		val peerSock = SocketChannel.open(receiverNode.bridge.localAddress)
		val clientSock = SocketChannel.open(receiverNode.bridge.localAddress)
		try {
			val fullProto = new TestClusterWireProtocol[receiverNode.type](receiverNode)(using
				receiverNode.participantIdSerializer,
				receiverNode.participantIdDeserializer,
				receiverNode.clientCommandSerializer,
				receiverNode.clientCommandDeserializer,
				receiverNode.stateMachineResponseSerializer,
				receiverNode.stateMachineResponseDeserializer
			)
			import fullProto.{*, given}
			val msgSer = clusterWireMessageSerializer.asInstanceOf[Serializer[Any]]
			val msgDeser = clusterWireMessageDeserializer.asInstanceOf[Deserializer[Any]]

			// 1. Peer handshake, then send one giant TCP write packing:
			//    EnclosingInlineArray (Records) + IsolatedInlineSlice (EncodedInline) + IsolatedOutOfLineStream (EncodedOutOfLine with >64B FileByteSink stream) + trailing EnclosingInlineArray
			peerSock.write(ByteBuffer.wrap(encodeWirePackage(PeerHandshake("tx-peer", config.supportedVersions, config.localReceiverControlCapacity), msgSer)))
			val peerAck = readWirePackage(peerSock, msgDeser).asInstanceOf[HandshakeAck]
			val ver = peerAck.agreedVersion

			val enclosingInlineArrayRecord = CommandRecord(term(1), BinaryPayloadCommand("enclosing-inline-array", BufferByteSource(Array[Byte](1, 2))))
			val isolatedInlineSliceRecord = CommandRecord(term(1), BinaryPayloadCommand("isolated-inline-slice", BufferByteSource(Array.emptyByteArray)))
			val encodedIsolatedInlineSlice = RecordBatchCodec.encode(IArray(isolatedInlineSliceRecord), ver, config.allocationLimits)(using wireRecordSerializer)
			val largePayload = Array.tabulate[Byte](256)(i => (i & 0x7f).toByte)
			val isolatedOutOfLineStreamRecord = CommandRecord(term(1), BinaryPayloadCommand("isolated-out-of-line-stream", BufferByteSource(largePayload)))
			val encodedIsolatedOutOfLineStream = RecordBatchCodec.encode(IArray(isolatedOutOfLineStreamRecord), ver, config.allocationLimits)(using wireRecordSerializer)

			val m1 = AppendRecords(CorrelationId(1.toShort), term(1), 0L, term(0), IArray(enclosingInlineArrayRecord), 0L, term(0))
			val m2 = new AppendRecords(CorrelationId(2.toShort), term(1), 1L, term(1), RecordBatch.EncodedInline(encodedIsolatedInlineSlice), 0L, term(0))
			val m3 = new AppendRecords(CorrelationId(3.toShort), term(1), 2L, term(1), RecordBatch.EncodedOutOfLine(encodedIsolatedOutOfLineStream.toByteSource, encodedIsolatedOutOfLineStream.nestedByteSources), 0L, term(0))
			val m4 = AppendRecords(CorrelationId(4.toShort), term(1), 3L, term(1), IArray(enclosingInlineArrayRecord), 0L, term(0))

			val burst = encodeWirePackage(m1, msgSer, ver) ++
				encodeWirePackage(m2, msgSer, ver) ++
				encodeWirePackage(m3, msgSer, ver) ++
				encodeWirePackage(m4, msgSer, ver)
			val burstBuf = ByteBuffer.wrap(burst)
			while burstBuf.hasRemaining do peerSock.write(burstBuf)

			for _ <- 1 to 4 do {
				val reply = readWirePackage(peerSock, msgDeser, ver).asInstanceOf[AppendRecordsReply]
				assert(reply.appendResult.isInstanceOf[AppendResult_Accepted])
			}
			assertEquals(receiverNode.receivedBatches.size(), 4)
			// Close delivered nested ByteSources and verify staged files delete cleanly off sequencer.
			for i <- 0 until receiverNode.receivedBatches.size() do {
				for rec <- receiverNode.receivedBatches.get(i)._2 do {
					rec.asInstanceOf[CommandRecord[BinaryPayloadCommand]].command.payload.close()
				}
			}
			for path <- receiverNode.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)

			// 2. Client handshake, then pack 5 SubmitClientCommand messages in one burst (pipelining cmds 2..5 in writeEndBuffer).
			clientSock.write(ByteBuffer.wrap(encodeWirePackage(ClientHandshake(config.supportedVersions), msgSer)))
			val clientAck = readWirePackage(clientSock, msgDeser).asInstanceOf[HandshakeAck]
			val cVer = clientAck.agreedVersion

			val cmdBurstOut = new ByteArrayOutputStream()
			for i <- 1 to 5 do {
				val cmdMsg = SubmitClientCommand(CorrelationId(i.toShort), BinaryPayloadCommand(s"cli-$i", BufferByteSource(Array.tabulate[Byte](128)(_.toByte))), FIRST_ATTEMPT)
				cmdBurstOut.write(encodeWirePackage(cmdMsg, msgSer, cVer))
			}
			val cmdBuf = ByteBuffer.wrap(cmdBurstOut.toByteArray)
			while cmdBuf.hasRemaining do clientSock.write(cmdBuf)

			for _ <- 1 to 5 do {
				val resp = readWirePackage(clientSock, msgDeser, cVer).asInstanceOf[SubmitClientCommandReply]
				assert(resp.response.isInstanceOf[receiverNode.Processed])
			}
			assertEquals(receiverNode.receivedClientCommands.size(), 5)
			for path <- receiverNode.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)

			receiverNode.assertNoViolations()
		} finally {
			try peerSock.close() catch { case _: Throwable => () }
			try clientSock.close() catch { case _: Throwable => () }
			receiverNode.stop()
		}
	}

	testWithSchedulingProvider("Outbound connect offloads contactAddressOf, open, and connect off sequencer and routes contactAddressOf failure back to sequencer") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(sizeOfBuffersInRing = 4096, fastRpcTimeout = 5000L)

		val leader = new InstrumentedNode(
			"dns-leader",
			schedulerDp,
			addressMap,
			config,
			customContactAddress = Some {
				case "bad-peer" => throw new IOException("simulated DNS failure")
				case other => addressMap.getOrDefault(other, new InetSocketAddress("127.0.0.1", 0))
			}
		)
		val follower = new InstrumentedNode("good-follower", schedulerDp, addressMap, config)
		leader.start()
		follower.start()

		try {
			val badPromise = Promise[StateInfo]()
			val goodPromise = Promise[StateInfo]()
			leader.sequencer.run {
				import leader.bridge.*
				"bad-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(
					res => badPromise.success(res),
					err => badPromise.failure(err)
				)
				"good-follower".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(
					res => goodPromise.success(res),
					err => goodPromise.failure(err)
				)
			}

			val dnsErr = intercept[IOException] {
				Await.result(badPromise.future, 5.seconds)
			}
			assert(dnsErr.getMessage.contains("simulated DNS failure"))
			val goodRes = Await.result(goodPromise.future, 5.seconds)
			assertEquals(goodRes.currentTerm, term(1))
			assert(leader.contactAddressCalls.get() >= 2)
			assert(leader.blockingIoTaskCount.get() >= 2)
			leader.assertNoViolations()
			follower.assertNoViolations()
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Simultaneous-connect supersession under pipelined bursts incurs zero sequencer violations or ReadPendingException") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1),
			fastRpcTimeout = 5000L
		)
		val nodeA = new InstrumentedNode("node-a", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		val nodeB = new InstrumentedNode("node-b", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		nodeA.start()
		nodeB.start()

		try {
			val doneLatch = new CountDownLatch(6)
			val failures = new CopyOnWriteArrayList[Throwable]()
			for i <- 1 to 3 do {
				val payloadA = Array.tabulate[Byte](128)(j => ((i + j) & 0x7f).toByte)
				val payloadB = Array.tabulate[Byte](128)(j => ((i * 3 + j) & 0x7f).toByte)
				nodeA.sequencer.run {
					import nodeA.bridge.*
					"node-b".appendRecords(
						term(1), i.toLong - 1L, if i == 1 then term(0) else term(1),
						IArray(CommandRecord(term(1), BinaryPayloadCommand(s"a-$i", BufferByteSource(payloadA)))),
						0L, term(0)
					).andThen(_ => doneLatch.countDown(), err => { failures.add(err); doneLatch.countDown() })
				}
				nodeB.sequencer.run {
					import nodeB.bridge.*
					"node-a".appendRecords(
						term(1), i.toLong - 1L, if i == 1 then term(0) else term(1),
						IArray(CommandRecord(term(1), BinaryPayloadCommand(s"b-$i", BufferByteSource(payloadB)))),
						0L, term(0)
					).andThen(_ => doneLatch.countDown(), err => { failures.add(err); doneLatch.countDown() })
				}
			}

			if !doneLatch.await(10, TimeUnit.SECONDS) then {
				import scala.jdk.CollectionConverters.*
				val dumps = Thread.getAllStackTraces().asScala.collect {
					case (t, st) if {
						val n = t.getName
						n.contains("pool-") || n.contains("nio2-bridge") || n.contains("Thread-") || n.toLowerCase.contains("scheduler")
					} =>
						s"Thread[${t.getName}, state=${t.getState}]:\n  " + st.take(15).mkString("\n  ")
				}.mkString("\n")
				fail(
					s"Timed out waiting for simultaneous bidirectional pipelined RPCs: remaining=${doneLatch.getCount}, nodeA.received=${nodeA.receivedBatches.size()}, nodeB.received=${nodeB.receivedBatches.size()}, failures=${failures.toArray.mkString(", ")}, violationsA=${nodeA.violations.size()}, violationsB=${nodeB.violations.size()}\n$dumps"
				)
			}
			assert(failures.isEmpty, s"Unexpected failures during simultaneous connect: ${failures.toArray.mkString(", ")}")

			// Verify that both directions also exchange follow-up RPCs cleanly over the converged canonical socket.
			def sendConvergedAppend(from: InstrumentedNode, toId: String, label: String, payload: Array[Byte]): Unit = {
				val reply = Promise[AppendResult]()
				from.sequencer.run {
					import from.bridge.*
					toId.appendRecords(
						term(1), 3L, term(1),
						IArray(CommandRecord(term(1), BinaryPayloadCommand(label, BufferByteSource(payload)))),
						0L, term(0)
					).andThen(reply.success, reply.failure)
				}
				Await.result(reply.future, 10.seconds)
			}
			sendConvergedAppend(nodeA, "node-b", "a-converged", Array.fill[Byte](128)(0x2a: Byte))
			sendConvergedAppend(nodeB, "node-a", "b-converged", Array.fill[Byte](128)(0x2b: Byte))

			for i <- 0 until nodeA.receivedBatches.size(); r <- nodeA.receivedBatches.get(i)._2 do r.asInstanceOf[CommandRecord[BinaryPayloadCommand]].command.payload.close()
			for i <- 0 until nodeB.receivedBatches.size(); r <- nodeB.receivedBatches.get(i)._2 do r.asInstanceOf[CommandRecord[BinaryPayloadCommand]].command.payload.close()
			for path <- nodeA.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)
			for path <- nodeB.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)

			nodeA.assertNoViolations()
			nodeB.assertNoViolations()
		} finally {
			nodeA.stop()
			nodeB.stop()
		}
	}

	testWithSchedulingProvider("Unbound delegate and onInstallSnapshot rejection, sync throw, and async Capture failure close FileByteSource off sequencer") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(16),
			maxRingLengthForReception = RingLength(16),
			stagedBatchInlineThreshold = RingLength(1),
			fastRpcTimeout = 500L,
			snapshotRpcTimeout = 500L
		)
		val leader = new InstrumentedNode("snap-leader", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		val follower = new InstrumentedNode("snap-follower", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		leader.start()
		follower.start()

		def sendSnapshot(idx: Long): Future[AppendResult] = {
			val p = Promise[AppendResult]()
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = idx,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("snap-leader"), Set("snap-leader", "snap-follower")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = BufferByteSource(Array.tabulate[Byte](256)(i => (i & 0x7f).toByte))
			)
			val tail = IArray[Record](CommandRecord(term(1), BinaryPayloadCommand("tail-" + ("T" * 300) + s"-$idx", BufferByteSource(Array.tabulate[Byte](128)(_.toByte)))))
			leader.sequencer.run {
				import leader.bridge.*
				"snap-follower".installSnapshot(term(1), snapData, tail, idx, term(1)).andThen(p.trySuccess, p.tryFailure)
			}
			new CompletableFuture[AppendResult]() {
				p.future.onComplete {
					case scala.util.Success(v) => complete(v)
					case scala.util.Failure(e) => completeExceptionally(e)
				}(using scala.concurrent.ExecutionContext.parasitic)
			}
		}

		try {
			// 1. onInstallSnapshot returns AppendResult_Rejected and closes snapshot off sequencer.
			follower.rejectSnapshots = true
			val rejRes = sendSnapshot(10L).get(5, TimeUnit.SECONDS)
			assert(rejRes.isInstanceOf[AppendResult_Rejected])

			// 2. onInstallSnapshot fails Capture asynchronously.
			follower.rejectSnapshots = false
			follower.failAsyncInstallSnapshot = true
			intercept[ExecutionException] {
				sendSnapshot(20L).get(5, TimeUnit.SECONDS)
			}

			// 3. onInstallSnapshot throws synchronously (caught inside bridge guard, closes snapshot off sequencer).
			follower.failAsyncInstallSnapshot = false
			follower.throwOnInstallSnapshot = true
			intercept[ExecutionException] {
				sendSnapshot(30L).get(5, TimeUnit.SECONDS)
			}

			// 4. Unbound delegate closes snapshot and nested sources off sequencer.
			follower.throwOnInstallSnapshot = false
			val unboundLatch = new CountDownLatch(1)
			follower.sequencer.run {
				follower.bridge.removeBound()
				unboundLatch.countDown()
			}
			assert(unboundLatch.await(5, TimeUnit.SECONDS))
			intercept[ExecutionException] {
				sendSnapshot(40L).get(5, TimeUnit.SECONDS)
			}

			for path <- follower.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)
			assertEquals(follower.stagedPaths.size(), 12, "Expected 4 snapshot files + 4 out-of-line batch skeleton files + 4 nested command payload files")
			leader.assertNoViolations()
			follower.assertNoViolations()
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("RejectedExecutionException on shut-down blockingIoExecutor falls back cleanly during FileByteSource.close and bridge teardown") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val ioPool = Executors.newSingleThreadExecutor()

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			stagedBatchInlineThreshold = RingLength(1),
			fastRpcTimeout = 5000L,
			snapshotRpcTimeout = 5000L
		)
		val leader = new InstrumentedNode("rej-leader", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64)
		val follower = new InstrumentedNode(
			"rej-follower",
			schedulerDp,
			addressMap,
			config,
			inMemoryStagingThreshold = 64,
			customBlockingIoExecutor = Some(ioPool)
		)
		follower.rejectSnapshots = true
		follower.onBeforeSnapshotRejectClose = () => {
			ioPool.shutdownNow()
			()
		}
		leader.start()
		follower.start()

		try {
			val snapData = SnapshotData[String](
				lastIncludedRecordIndex = 5L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("rej-leader"), Set("rej-leader", "rej-follower")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = BufferByteSource(Array.tabulate[Byte](256)(i => (i & 0x7f).toByte))
			)
			val p = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"rej-follower".installSnapshot(term(1), snapData, IArray.empty, 5L, term(1)).andThen(p.trySuccess, p.tryFailure)
			}
			val res = Await.result(p.future, 5.seconds)
			assert(res.isInstanceOf[AppendResult_Rejected])

			for path <- follower.stagedPaths.toArray(new Array[Path](0)) do assertEventuallyDeleted(path)

			// Trigger bridge teardown directly on sequencer while ioPool rejects every close task.
			val quiesceLatch = new CountDownLatch(1)
			follower.sequencer.run {
				follower.bridge.onQuiesced(Success("shutdown-fallback-test"))
				quiesceLatch.countDown()
			}
			assert(quiesceLatch.await(5, TimeUnit.SECONDS))
			// Let scheduled sequencer teardown run.
			val drained = new CountDownLatch(1)
			follower.sequencer.run(drained.countDown())
			assert(drained.await(5, TimeUnit.SECONDS))

			leader.assertNoViolations()
			follower.assertNoViolations()
		} finally {
			ioPool.shutdownNow()
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("RejectedExecutionException on shut-down blockingIoExecutor fails forward-progress outbound connect without falling back") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val shutDownIoPool = Executors.newSingleThreadExecutor()
		shutDownIoPool.shutdownNow()

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			fastRpcTimeout = 5000L
		)
		val leader = new InstrumentedNode(
			"strict-leader",
			schedulerDp,
			addressMap,
			config,
			customBlockingIoExecutor = Some(shutDownIoPool),
			enforceDualIsolation = true
		)
		val follower = new InstrumentedNode("strict-follower", schedulerDp, addressMap, config, enforceDualIsolation = true)
		leader.start()
		follower.start()

		try {
			val p = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"strict-follower".appendRecords(term(1), 0L, term(0), IArray.empty, 0L, term(0)).andThen(p.trySuccess, p.tryFailure)
			}
			val exc = intercept[Throwable] {
				Await.result(p.future, 5.seconds)
			}
			assert(exc.isInstanceOf[RejectedExecutionException] || (exc.getCause != null && exc.getCause.isInstanceOf[RejectedExecutionException]))
			assertEquals(follower.receivedBatches.size(), 0, "Outbound connect must not fall back to BlockingIoExecutor.Default when blockingIoExecutor rejects")

			leader.assertNoViolations()
			follower.assertNoViolations()
		} finally {
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("onQuiesced bridge teardown on sequencer offloads serverChannel and peer/client socket close") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(sizeOfBuffersInRing = 4096, fastRpcTimeout = 5000L)

		val nodeA = new InstrumentedNode("quiesce-a", schedulerDp, addressMap, config)
		val nodeB = new InstrumentedNode("quiesce-b", schedulerDp, addressMap, config)
		nodeA.start()
		nodeB.start()

		val client = new SingleNodeClientProbe[nodeA.type](nodeA)(nodeA.bridge.localAddress, config)(using nodeA.stateMachineResponseDeserializer)
		try {
			// Establish active peer connection and active client connection on nodeA.
			val peerRpc = Promise[StateInfo]()
			nodeA.sequencer.run {
				import nodeA.bridge.*
				"quiesce-b".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(peerRpc.trySuccess, peerRpc.tryFailure)
			}
			Await.result(peerRpc.future, 5.seconds)
			Await.result(client.connect(), 5.seconds)
			val cliResp = Await.result(client.sendCommand(BinaryPayloadCommand("ping", BufferByteSource(Array[Byte](1, 2)))), 5.seconds)
			assert(cliResp.isInstanceOf[nodeA.Processed])

			val tasksBefore = nodeA.blockingIoTaskCount.get()
			val done = new CountDownLatch(1)
			nodeA.sequencer.run {
				nodeA.bridge.onQuiesced(Success("quiesced"))
				done.countDown()
			}
			assert(done.await(5, TimeUnit.SECONDS))
			val drained = new CountDownLatch(1)
			nodeA.sequencer.run(drained.countDown())
			assert(drained.await(5, TimeUnit.SECONDS))

			// Bridge close batches serverChannel, peer sockets, client sockets, and channelGroup teardown off sequencer onto blockingIoExecutor.
			assert(nodeA.blockingIoTaskCount.get() - tasksBefore >= 1)
			val failedCmd = client.sendCommand(BinaryPayloadCommand("after-quiesce", BufferByteSource(Array[Byte](1))))
			intercept[Throwable](Await.result(failedCmd, 2.seconds))
			nodeA.assertNoViolations()
			nodeB.assertNoViolations()
		} finally {
			client.close()
			nodeA.stop()
			nodeB.stop()
		}
	}

	test("Nio2ClusterCommandClientSdm processes 2500 pipelined SubmitClientCommandReply messages in O(1) stack depth") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { schedulerDp =>
			val addressMap = new ConcurrentHashMap[String, SocketAddress]()
			val transportConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192, receiverTimeout = 10000L)
			val dummyCdm = new InstrumentedNode("cli-cdm", schedulerDp, addressMap, transportConfig)
			val fullProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
				dummyCdm.participantIdSerializer,
				dummyCdm.participantIdDeserializer,
				dummyCdm.clientCommandSerializer,
				dummyCdm.clientCommandDeserializer,
				dummyCdm.stateMachineResponseSerializer,
				dummyCdm.stateMachineResponseDeserializer
			)
			import fullProto.{*, given}
			val msgSer = clusterWireMessageSerializer.asInstanceOf[Serializer[Any]]
			val msgDeser = clusterWireMessageDeserializer.asInstanceOf[Deserializer[Any]]

			val serverSocket = ServerSocketChannel.open()
			serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
			val acceptedFuture = Promise[SocketChannel]()
			val serverThread = Thread.ofVirtual().start(() => {
				try {
					val ch = serverSocket.accept()
					acceptedFuture.success(ch)
				} catch {
					case t: Throwable => acceptedFuture.tryFailure(t)
				}
			})

			object PipelinedClientSdm extends Nio2ClusterCommandClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = BinaryPayloadCommand
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = String
				override val sequencer: SchedulingDoer = schedulerDp.provide("pipelined-client-seq")
				override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
					transportConfig = transportConfig,
					commandTimeout = 15000L
				)
				override given clientCommandSerializer: Serializer[ClientCommand] = dummyCdm.clientCommandSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = dummyCdm.participantIdDeserializer
				override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = dummyCdm.stateMachineResponseDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = serverSocket.getLocalAddress
			}
			val client = new PipelinedClientSdm.ClusterCommandClient(ListSet("srv"))
			try {
				val count = 2500
				val responsePromises = IndexedSeq.fill(count)(Promise[PipelinedClientSdm.Processed]())
				PipelinedClientSdm.sequencer.run {
					var idx = 0
					while idx < count do {
						val promise = responsePromises(idx)
						client.submit(BinaryPayloadCommand(s"cmd-${idx + 1}", BufferByteSource(Array.emptyByteArray))).andThen(
							promise.success,
							promise.failure
						)
						idx += 1
					}
				}

				val srvSock = Await.result(acceptedFuture.future, 5.seconds)
				try {
					val hs = readWirePackage(srvSock, msgDeser).asInstanceOf[ClientHandshake]
					assert(hs.supportedVersions.contains(ProtocolVersion.OF_THIS_PROJECT))
					srvSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("srv", ProtocolVersion.OF_THIS_PROJECT, transportConfig.localReceiverControlCapacity), msgSer)))

					// Drain the 2,500 outbound SubmitClientCommand frames and write all 2,500 SubmitClientCommandReply frames back.
					val repliesOut = new ByteArrayOutputStream()
					for _ <- 1 to count do {
						val req = readWirePackage(srvSock, msgDeser).asInstanceOf[SubmitClientCommand]
						repliesOut.write(encodeWirePackage(SubmitClientCommandReply(req.correlationId, dummyCdm.Processed(1L, "ok")), msgSer))
					}
					val replyBuf = ByteBuffer.wrap(repliesOut.toByteArray)
					while replyBuf.hasRemaining do srvSock.write(replyBuf)

					for (promise, idx) <- responsePromises.zipWithIndex do {
						val resp = Await.result(promise.future, 10.seconds)
						assertEquals(resp, PipelinedClientSdm.Processed(1L, "ok"), s"Unexpected response at $idx: $resp")
					}
				} finally {
					try srvSock.close() catch { case _: Throwable => () }
				}
			} finally {
				dummyCdm.stop()
				client.close()
				try serverSocket.close() catch { case _: Throwable => () }
			}
		}
	}

	testWithSchedulingProvider("Multi-follower StagedOnCodecExecutor broadcast yields RecordBatchCodec.assemble across distinct sequencer turns") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val gatedCodecPool = Executors.newFixedThreadPool(2)
		val observedSubmissionSerials = new CopyOnWriteArrayList[Integer]()

		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			fastRpcTimeout = 10000L,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor
		)
		val followerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192)

		val leader = new InstrumentedNode(
			"fanout-leader",
			schedulerDp,
			addressMap,
			leaderConfig,
			customBatchCodecExecutor = Some(gatedCodecPool),
			onCodecSubmissionOnSequencer = serial => observedSubmissionSerials.add(Integer.valueOf(serial))
		)
		val followers = (1 to 4).map(i => new InstrumentedNode(s"fanout-f$i", schedulerDp, addressMap, followerConfig))
		leader.start()
		followers.foreach(_.start())

		try {
			// Hold gatedCodecPool worker threads until all 4 followers attach to the shared InFlight entries.
			val releaseEncoding = new CountDownLatch(1)

			// First pre-connect all 4 followers so attach() / handshake does not interfere with turn serials.
			val preConnect = followers.map { f =>
				val p = Promise[StateInfo]()
				leader.sequencer.run {
					import leader.bridge.*
					f.nodeId.howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(p.trySuccess, p.tryFailure)
				}
				p.future
			}
			preConnect.foreach(f => Await.result(f, 5.seconds))
			observedSubmissionSerials.clear()

			try {
				// gatedCodecPool has 2 threads; submit 2 barrier tasks to pause both threads until all 4 followers enqueue.
				val bothThreadsPaused = new CountDownLatch(2)
				for _ <- 1 to 2 do {
					gatedCodecPool.execute(() => {
						bothThreadsPaused.countDown()
						releaseEncoding.await(5, TimeUnit.SECONDS)
					})
				}
				assert(bothThreadsPaused.await(5, TimeUnit.SECONDS))

				val r1 = CommandRecord(term(1), BinaryPayloadCommand("shared-a", BufferByteSource(Array[Byte](1, 2))))
				val r2 = CommandRecord(term(1), BinaryPayloadCommand("shared-b", BufferByteSource(Array[Byte](3, 4))))
				val batch = IArray[Record](r1, r2)

				val rpcFutures = followers.map { f =>
					val p = Promise[AppendResult]()
					leader.sequencer.run {
						import leader.bridge.*
						f.nodeId.appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).andThen(p.trySuccess, p.tryFailure)
					}
					p.future
				}

				// Wait until follower 1 has submitted the single shared batch encoding task onto gatedCodecPool, and followers 2..4 have subscribed on sequencer.
				val registeredLatch = new CountDownLatch(1)
				leader.sequencer.run(registeredLatch.countDown())
				assert(registeredLatch.await(5, TimeUnit.SECONDS))
				releaseEncoding.countDown()

				rpcFutures.foreach { f =>
					val res = Await.result(f, 10.seconds)
					assert(res.isInstanceOf[AppendResult_Accepted])
				}

				// Expect 1 shared encoding task + 4 PipelinedTransmitter serialization tasks submitted from sequencer,
				// and the 4 PipelinedTransmitter tasks (the last 4 submissions) must execute on 4 DISTINCT sequencer.currentExecutionSerial turns!
				val serials = observedSubmissionSerials.toArray(new Array[Integer](0)).toList.map(_.intValue())
				assert(serials.size >= 5, s"Expected >= 5 codec submissions on sequencer, got $serials")
				val transmitSerials = serials.takeRight(4)
				assertEquals(transmitSerials.distinct.size, 4, s"Expected 4 distinct sequencer turns for multi-follower fan-out, got $serials")

				leader.assertNoViolations()
				followers.foreach(_.assertNoViolations())
			} finally {
				releaseEncoding.countDown()
			}
		} finally {
			leader.stop()
			followers.foreach(_.stop())
			gatedCodecPool.shutdownNow()
		}
	}

	testWithSchedulingProvider("Dual thread-isolation: neither sequencer nor nio2-bridge-io threads execute blocking filesystem or socket lifecycle I/O") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 256,
			maxRingLengthForTransmission = RingLength(4),
			maxRingLengthForReception = RingLength(4),
			minRingLengthOnIdle = RingLength(2),
			fastRpcTimeout = 10000L,
			snapshotRpcTimeout = 10000L,
			stagedBatchInlineThreshold = RingLength(2),
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor,
			channelGroupThreadCount = 2
		)

		val nodeA = new InstrumentedNode("dual-a", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64, enforceDualIsolation = true)
		val nodeB = new InstrumentedNode("dual-b", schedulerDp, addressMap, config, inMemoryStagingThreshold = 64, enforceDualIsolation = true)
		nodeA.start()
		nodeB.start()

		val snapPath = Files.createTempFile("dual-iso-snap-", ".bin")
		val snapBytes = Array.tabulate[Byte](8192)(i => (i % 251).toByte)
		Files.write(snapPath, snapBytes)
		val senderSource = FileByteSource.fromPath(snapPath, deleteOnClose = true)

		try {
			val records = IArray.tabulate(6)(i =>
				CommandRecord(term(1), BinaryPayloadCommand(s"dual-$i", BufferByteSource(Array.fill[Byte](40)((i + 1).toByte))))
			)
			val batchFut = {
				val p = Promise[AppendResult]()
				nodeA.sequencer.run {
					import nodeA.bridge.*
					"dual-b".appendRecords(term(1), 0L, term(0), records, 0L, term(0)).andThen(p.trySuccess, p.tryFailure)
				}
				p.future
			}
			val batchResult = Await.result(batchFut, 10.seconds)
			assert(batchResult.isInstanceOf[AppendResult_Accepted])

			val snap = SnapshotData[String](
				lastIncludedRecordIndex = 6L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "c1", term(1), Set("dual-a", "dual-b"), Set("dual-a", "dual-b")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = senderSource
			)
			val snapFut = {
				val p = Promise[AppendResult]()
				nodeA.sequencer.run {
					import nodeA.bridge.*
					"dual-b".installSnapshot(term(1), snap, records, 6L, term(1)).andThen(p.trySuccess, p.tryFailure)
				}
				p.future
			}
			val snapResult = Await.result(snapFut, 10.seconds)
			assert(snapResult.isInstanceOf[AppendResult_Accepted])
			assertEquals(nodeB.receivedSnapshots.size(), 1)
			assert(nodeB.blockingIoTaskCount.get() > 0 || !nodeB.stagedPaths.isEmpty)
			nodeA.assertNoViolations()
			nodeB.assertNoViolations()
		} finally {
			senderSource.close()
			nodeA.stop()
			nodeB.stop()
			assertEventuallyDeleted(snapPath)
			nodeB.stagedPaths.forEach(p => assertEventuallyDeleted(p))
		}
	}

	testWithSchedulingProvider("Watchdog expires stalled read with TimeoutException no earlier than configured receiverTimeout") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("stalled-reader-peer", serverSocket.getLocalAddress)

		val receiverTimeoutMs = 150L
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 3000L,
			fastRpcTimeout = 5000L,
			receiverTimeout = receiverTimeoutMs,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("watchdog-read-init", schedulerDp, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("watchdog-read-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val acceptedPromise = Promise[SocketChannel]()
		Thread.ofVirtual().start(() => {
			try {
				val sock = serverSocket.accept()
				acceptedPromise.trySuccess(sock)
			} catch {
				case t: Throwable => acceptedPromise.tryFailure(t)
			}
		})

		try {
			val startNanos = System.nanoTime()
			val rpcPromise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				"stalled-reader-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.andThen(rpcPromise.trySuccess, rpcPromise.tryFailure)
			}

			val srvSock = Await.result(acceptedPromise.future, 5.seconds)
			try {
				val hs = readWirePackage(srvSock, msgDeser).asInstanceOf[PeerHandshake]
				assertEquals(hs.senderId, "watchdog-read-init")
				srvSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("stalled-reader-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))
				// Drain the HowAreYou request frame and then remain silent so Receiver's armed read stalls.
				val _ = readWirePackage(srvSock, msgDeser)

				val failure = intercept[TimeoutException] {
					Await.result(rpcPromise.future, 5.seconds)
				}
				val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
				assert(elapsedMillis >= receiverTimeoutMs, s"Watchdog read timeout fired early: elapsed=${elapsedMillis}ms < ${receiverTimeoutMs}ms")
				assert(failure.getMessage.toLowerCase.contains("read timed out"))
			} finally {
				try srvSock.close() catch { case _: Throwable => () }
			}
		} finally {
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
		}
	}

	testWithSchedulingProvider("Watchdog keeps idle connections alive across multiple writeTimeout windows and fails stalled writes with TimeoutException") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val idleConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			fastRpcTimeout = 5000L,
			receiverTimeout = 5000L,
			writeTimeout = 150L,
			watchdogTickInterval = 50L
		)
		val nodeA = new InstrumentedNode("idle-a", schedulerDp, addressMap, idleConfig)
		val nodeB = new InstrumentedNode("idle-b", schedulerDp, addressMap, idleConfig)
		nodeA.start()
		nodeB.start()

		try {
			val p1 = Promise[StateInfo]()
			nodeA.sequencer.run {
				import nodeA.bridge.*
				"idle-b".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(p1.trySuccess, p1.tryFailure)
			}
			Await.result(p1.future, 5.seconds)

			// Wait 3x writeTimeout while completely idle: activeWriteStartTick == 0L on ChannelIoWatchdogMonitor must prevent false write timeout.
			Thread.sleep(450L)
			val p2 = Promise[StateInfo]()
			nodeA.sequencer.run {
				import nodeA.bridge.*
				"idle-b".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(p2.trySuccess, p2.tryFailure)
			}
			Await.result(p2.future, 5.seconds)
		} finally {
			nodeA.stop()
			nodeB.stop()
		}

		// Stalled write test: raw server stops reading on a tiny receive buffer while sender streams 16 MiB.
		val srvAddrMap = new ConcurrentHashMap[String, SocketAddress]()
		val srvSockChan = ServerSocketChannel.open()
		srvSockChan.setOption(StandardSocketOptions.SO_RCVBUF, Integer.valueOf(1024))
		srvSockChan.bind(new InetSocketAddress("127.0.0.1", 0))
		srvAddrMap.put("blackhole-write-peer", srvSockChan.getLocalAddress)

		val writeStallConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			connectTimeout = 3000L,
			snapshotRpcTimeout = 10000L,
			receiverTimeout = 10000L,
			writeTimeout = 200L,
			watchdogTickInterval = 50L
		)
		val senderNode = new InstrumentedNode("write-stall-init", schedulerDp, srvAddrMap, writeStallConfig)
		senderNode.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("write-stall-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val acceptedPromise = Promise[SocketChannel]()
		Thread.ofVirtual().start(() => {
			try acceptedPromise.trySuccess(srvSockChan.accept()) catch { case t: Throwable => acceptedPromise.tryFailure(t) }
		})

		val zeroSrc = new ByteSource {
			override val size: Long = 16L * 1024L * 1024L
			override def openChannel(): java.nio.channels.ReadableByteChannel = ???
			override def transferTo(target: java.nio.channels.WritableByteChannel): Long = ???
			override def openAsyncReader(): ByteSource.AsyncReader = new ByteSource.AsyncReader {
				private var rem = size
				override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
					if rem <= 0L then -1
					else {
						val n = math.min(dst.remaining().toLong, rem).toInt
						dst.position(dst.position() + n)
						rem -= n
						n
					}
				}
			}
		}

		try {
			val rpcPromise = Promise[AppendResult]()
			val snap = SnapshotData[String](
				lastIncludedRecordIndex = 1L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "c1", term(1), Set("write-stall-init", "blackhole-write-peer"), Set("write-stall-init", "blackhole-write-peer")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = zeroSrc
			)
			senderNode.sequencer.run {
				import senderNode.bridge.*
				"blackhole-write-peer".installSnapshot(term(1), snap, IArray.empty, 1L, term(1)).andThen(rpcPromise.trySuccess, rpcPromise.tryFailure)
			}

			val peerSock = Await.result(acceptedPromise.future, 5.seconds)
			try {
				peerSock.setOption(StandardSocketOptions.SO_RCVBUF, Integer.valueOf(1024))
				val _ = readWirePackage(peerSock, msgDeser).asInstanceOf[PeerHandshake]
				peerSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("blackhole-write-peer", ProtocolVersion.OF_THIS_PROJECT, writeStallConfig.localReceiverControlCapacity), msgSer)))
				// Stop reading completely so OS send buffer fills and stalls PTX socket write.
				val exc = intercept[TimeoutException] {
					Await.result(rpcPromise.future, 5.seconds)
				}
				assert(exc.getMessage.contains("timed out"))
			} finally {
				try peerSock.close() catch { case _: Throwable => () }
			}
		} finally {
			senderNode.stop()
			try srvSockChan.close() catch { case _: Throwable => () }
		}
	}

	testWithSchedulingProvider("Watchdog tracks per-chunk write progress on ChannelIoWatchdogMonitor so healthy trickled streaming longer than writeTimeout succeeds") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 4096,
			streamTransferBufferCapacity = 1024,
			connectTimeout = 3000L,
			snapshotRpcTimeout = 10000L,
			receiverTimeout = 200L,
			writeTimeout = 200L,
			watchdogTickInterval = 50L
		)
		val leader = new InstrumentedNode("trickle-leader", schedulerDp, addressMap, config)
		val follower = new InstrumentedNode("trickle-follower", schedulerDp, addressMap, config)
		leader.start()
		follower.start()

		val ioExec = Executors.newSingleThreadScheduledExecutor()
		// 6 chunks x 65ms = ~390ms total transfer time (> 200ms receiverTimeout and writeTimeout), each chunk < 200ms.
		val trickledSource = new ByteSource {
			private val chunkCount = 6
			private val chunkSize = 1024
			override val size: Long = (chunkCount * chunkSize).toLong
			override def openChannel(): java.nio.channels.ReadableByteChannel = ???
			override def transferTo(target: java.nio.channels.WritableByteChannel): Long = ???
			override def openAsyncReader(): ByteSource.AsyncReader = new ByteSource.AsyncReader {
				private var delivered = 0
				override def read[A](dst: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
					val remaining = size.toInt - delivered
					if remaining <= 0 then -1
					else {
						val toWrite = math.min(chunkSize, math.min(dst.remaining(), remaining))
						delivered += toWrite
						ioExec.schedule(
							(() => {
								dst.put(Array.fill[Byte](toWrite)(0x2a.toByte))
								handler.asInstanceOf[CompletionHandler[Integer, Any]].completed(Integer.valueOf(toWrite), attachment)
							}): Runnable,
							65L,
							TimeUnit.MILLISECONDS
						)
						ByteSource.AsyncReader.PENDING
					}
				}
			}
		}

		try {
			val snap = SnapshotData[String](
				lastIncludedRecordIndex = 1L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "c1", term(1), Set("trickle-leader", "trickle-follower"), Set("trickle-leader", "trickle-follower")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = trickledSource
			)
			val rpcPromise = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"trickle-follower".installSnapshot(term(1), snap, IArray.empty, 1L, term(1)).andThen(rpcPromise.trySuccess, rpcPromise.tryFailure)
			}
			val result = Await.result(rpcPromise.future, 10.seconds)
			assert(result.isInstanceOf[AppendResult_Accepted], s"Healthy trickled transfer should complete without false timeout, got $result")
			assertEquals(follower.receivedSnapshots.size(), 1)
		} finally {
			ioExec.shutdownNow()
			leader.stop()
			follower.stop()
		}
	}

	testWithSchedulingProvider("Watchdog expires hanging contactAddressOf DNS lookup under connectTimeout and closes late-opened sockets") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		val dnsGate = new CountDownLatch(1)
		val acceptCount = new AtomicInteger(0)
		@volatile var stopped = false
		Thread.ofVirtual().start(() => {
			while !stopped do {
				try {
					val sock = serverSocket.accept()
					acceptCount.incrementAndGet()
					sock.close()
				} catch {
					case _: Throwable => ()
				}
			}
		})

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 150L,
			fastRpcTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val node = new InstrumentedNode(
			"dns-timeout-node",
			schedulerDp,
			addressMap,
			config,
			customContactAddress = Some(_ => {
				dnsGate.await(5, TimeUnit.SECONDS)
				serverSocket.getLocalAddress
			})
		)
		node.start()

		try {
			val rpcPromise = Promise[StateInfo]()
			node.sequencer.run {
				import node.bridge.*
				"slow-dns-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(rpcPromise.trySuccess, rpcPromise.tryFailure)
			}

			val exc = intercept[TimeoutException] {
				Await.result(rpcPromise.future, 3.seconds)
			}
			assert(exc.getMessage.contains("Handshake timed out"))

			// Unblock DNS after connectTimeout already expired; late socket must NOT connect to serverSocket.
			dnsGate.countDown()
			Thread.sleep(150L)
			assertEquals(acceptCount.get(), 0, "Expired outbound DNS attempt must abort without connecting a late socket")
		} finally {
			stopped = true
			dnsGate.countDown()
			node.stop()
			try serverSocket.close() catch { case _: Throwable => () }
		}
	}

	testWithSchedulingProvider("External vs owned AsynchronousChannelGroup lifecycle for Nio2ClusterBridge, Nio2ClusterCommandClientSdm, and Nio2ClusterAdminClientSdm") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val externalGroup = AsynchronousChannelGroup.withFixedThreadPool(1, (r: Runnable) => {
			val t = new Thread(r, "external-shared-nio2")
			t.setDaemon(true)
			t
		})

		try {
			val extBridgeConfig = ClusterBridgeConfig(channelGroup = Maybe.some(externalGroup))
			val ownedBridgeConfig = ClusterBridgeConfig(channelGroup = Maybe.empty, channelGroupThreadCount = 2)

			val extNode = new InstrumentedNode("ext-cg-node", schedulerDp, addressMap, extBridgeConfig)
			val ownedNode = new InstrumentedNode("owned-cg-node", schedulerDp, addressMap, ownedBridgeConfig)
			extNode.start()
			ownedNode.start()

			object ExtCmdSdm extends Nio2ClusterCommandClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = BinaryPayloadCommand
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = String
				override val sequencer: SchedulingDoer = schedulerDp.provide("ext-cmd-client-seq")
				override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(transportConfig = extBridgeConfig)
				override given clientCommandSerializer: Serializer[ClientCommand] = extNode.clientCommandSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = extNode.participantIdDeserializer
				override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = extNode.stateMachineResponseDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = extNode.bridge.localAddress
			}
			object ExtAdminSdm extends Nio2ClusterAdminClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override val sequencer: SchedulingDoer = schedulerDp.provide("ext-admin-client-seq")
				override val clientConfig: Nio2ClusterAdminClientSdm.Config = Nio2ClusterAdminClientSdm.Config(transportConfig = extBridgeConfig)
				override given participantIdSerializer: Serializer[ParticipantId] = extNode.participantIdSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = extNode.participantIdDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = extNode.bridge.localAddress
			}
			object OwnedCmdSdm extends Nio2ClusterCommandClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override type ClientId = String
				override type ClientCommand = BinaryPayloadCommand
				override def discardClientCommand(command: ClientCommand): Unit = ()
				override type StateMachineResponse = String
				override val sequencer: SchedulingDoer = schedulerDp.provide("owned-cmd-client-seq")
				override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(transportConfig = ownedBridgeConfig)
				override given clientCommandSerializer: Serializer[ClientCommand] = ownedNode.clientCommandSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = ownedNode.participantIdDeserializer
				override given stateMachineResponseDeserializer: Deserializer[StateMachineResponse] = ownedNode.stateMachineResponseDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = ownedNode.bridge.localAddress
			}
			object OwnedAdminSdm extends Nio2ClusterAdminClientSdm {
				override type ParticipantId = String
				override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
				override val sequencer: SchedulingDoer = schedulerDp.provide("owned-admin-client-seq")
				override val clientConfig: Nio2ClusterAdminClientSdm.Config = Nio2ClusterAdminClientSdm.Config(transportConfig = ownedBridgeConfig)
				override given participantIdSerializer: Serializer[ParticipantId] = ownedNode.participantIdSerializer
				override given participantIdDeserializer: Deserializer[ParticipantId] = ownedNode.participantIdDeserializer
				override def contactAddressOf(id: ParticipantId): SocketAddress = ownedNode.bridge.localAddress
			}

			val extCmdClient = new ExtCmdSdm.ClusterCommandClient(ListSet("ext-cg-node"))
			val extAdminClient = new ExtAdminSdm.ClusterAdminClient(ListSet("ext-cg-node"))
			val ownedCmdClient = new OwnedCmdSdm.ClusterCommandClient(ListSet("owned-cg-node"))
			val ownedAdminClient = new OwnedAdminSdm.ClusterAdminClient(ListSet("owned-cg-node"))
			try {
				val extCmdPromise = Promise[ExtCmdSdm.Processed]()
				ExtCmdSdm.sequencer.run {
					extCmdClient.submit(BinaryPayloadCommand("cg-ext", BufferByteSource(Array.emptyByteArray))).andThen(extCmdPromise.success, extCmdPromise.failure)
				}
				val extAdminPromise = Promise[ClusterAdminClientSdm.ElectorateChangeOutcome[String]]()
				ExtAdminSdm.sequencer.run {
					extAdminClient.requestElectorateChange("req-cg-ext", Set("ext-cg-node")).andThen(extAdminPromise.success, extAdminPromise.failure)
				}
				val ownedCmdPromise = Promise[OwnedCmdSdm.Processed]()
				OwnedCmdSdm.sequencer.run {
					ownedCmdClient.submit(BinaryPayloadCommand("cg-owned", BufferByteSource(Array.emptyByteArray))).andThen(ownedCmdPromise.success, ownedCmdPromise.failure)
				}
				val ownedAdminPromise = Promise[ClusterAdminClientSdm.ElectorateChangeOutcome[String]]()
				OwnedAdminSdm.sequencer.run {
					ownedAdminClient.requestElectorateChange("req-cg-owned", Set("owned-cg-node")).andThen(ownedAdminPromise.success, ownedAdminPromise.failure)
				}

				assertEquals(Await.result(extCmdPromise.future, 5.seconds), ExtCmdSdm.Processed(1L, "ok:cg-ext"))
				assertEquals(Await.result(extAdminPromise.future, 5.seconds), ClusterAdminClientSdm.ElectorateChangeOutcome.Changed(1L))
				assertEquals(Await.result(ownedCmdPromise.future, 5.seconds), OwnedCmdSdm.Processed(1L, "ok:cg-owned"))
				assertEquals(Await.result(ownedAdminPromise.future, 5.seconds), ClusterAdminClientSdm.ElectorateChangeOutcome.Changed(1L))

				extCmdClient.close()
				extAdminClient.close()
				extNode.stop()
				Thread.sleep(100L)
				assert(!externalGroup.isShutdown, "Externally injected AsynchronousChannelGroup must NEVER be shut down by bridge or clients")

				ownedCmdClient.close()
				ownedAdminClient.close()
				ownedNode.stop()
				val ping = new CountDownLatch(1)
				ownedNode.sequencer.run(ping.countDown())
				assert(ping.await(5, TimeUnit.SECONDS))
				ownedNode.assertNoViolations()
				extNode.assertNoViolations()
			} finally {
				extCmdClient.close()
				extAdminClient.close()
				ownedCmdClient.close()
				ownedAdminClient.close()
				extNode.stop()
				ownedNode.stop()
			}
		} finally {
			externalGroup.shutdownNow()
		}
	}

	testWithSchedulingProvider("Outbound RPCs use coarseClock instead of per-RPC sequencer.schedule or sequencer.cancel") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			fastRpcTimeout = 5000L,
			snapshotRpcTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val countingSequencer = new CountingSchedulingDoer(schedulerDp.provide("counting-sender"))
		val sender = new InstrumentedNode("counting-sender", schedulerDp, addressMap, config, customSequencer = Some(countingSequencer))
		val receiver = new InstrumentedNode("counting-receiver", schedulerDp, addressMap, config)
		sender.start()
		receiver.start()

		try {
			val futures = (1 to 20).map { i =>
				if i % 5 == 0 then {
					val p = Promise[AppendResult]()
					val snap = SnapshotData[String](
						lastIncludedRecordIndex = i.toLong,
						lastIncludedRecordTerm = term(1),
						latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("counting-sender", "counting-receiver"), Set("counting-sender", "counting-receiver")),
						latestElectorateChangeIndex = 1L,
						stateMachineSnapshot = BufferByteSource(Array[Byte](1, 2, 3))
					)
					sender.sequencer.run {
						import sender.bridge.*
						"counting-receiver".installSnapshot(term(1), snap, IArray.empty, i.toLong, term(1)).andThen(p.trySuccess, p.tryFailure)
					}
					p.future
				} else if i % 2 == 0 then {
					val p = Promise[AppendResult]()
					sender.sequencer.run {
						import sender.bridge.*
						"counting-receiver".appendRecords(term(1), 0L, term(0), IArray.empty, 0L, term(0)).andThen(p.trySuccess, p.tryFailure)
					}
					p.future
				} else {
					val p = Promise[StateInfo]()
					sender.sequencer.run {
						import sender.bridge.*
						"counting-receiver".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).andThen(p.trySuccess, p.tryFailure)
					}
					p.future
				}
			}

			futures.foreach(f => Await.result(f, 5.seconds))
			assertEquals(countingSequencer.delayScheduleCount.get(), 0)
			assertEquals(countingSequencer.fixedRateScheduleCount.get(), 0)
			assertEquals(countingSequencer.fixedDelayScheduleCount.get(), 1)
			assertEquals(countingSequencer.scheduleCount.get(), 1)
			assertEquals(countingSequencer.cancelCount.get(), 0)

			sender.stop()
			val drained = new CountDownLatch(1)
			sender.sequencer.run(drained.countDown())
			assert(drained.await(5, TimeUnit.SECONDS))
			assertEquals(countingSequencer.cancelCount.get(), 1)

			sender.assertNoViolations()
			receiver.assertNoViolations()
		} finally {
			sender.stop()
			receiver.stop()
		}
	}

	testWithSchedulingProvider("Coarse watchdog expires fastRpcTimeout no earlier than configured without closing the peer connection") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("silent-fast-rpc-peer", serverSocket.getLocalAddress)

		val fastTimeoutMs = 150L
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 3000L,
			fastRpcTimeout = fastTimeoutMs,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("coarse-fast-init", schedulerDp, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("coarse-fast-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val acceptedPromise = Promise[SocketChannel]()
		Thread.ofVirtual().start(() => {
			try acceptedPromise.trySuccess(serverSocket.accept()) catch { case t: Throwable => acceptedPromise.tryFailure(t) }
		})

		try {
			val startNanos = System.nanoTime()
			val firstRpcPromise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				"silent-fast-rpc-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.andThen(firstRpcPromise.trySuccess, firstRpcPromise.tryFailure)
			}

			val srvSock = Await.result(acceptedPromise.future, 5.seconds)
			try {
				val _ = readWirePackage(srvSock, msgDeser).asInstanceOf[PeerHandshake]
				srvSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("silent-fast-rpc-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))
				val _ = readWirePackage(srvSock, msgDeser).asInstanceOf[HowAreYou]

				val timeoutExc = intercept[TimeoutException] {
					Await.result(firstRpcPromise.future, 5.seconds)
				}
				val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
				assert(elapsedMillis >= fastTimeoutMs, s"Coarse fastRpcTimeout fired early: elapsed=${elapsedMillis}ms < ${fastTimeoutMs}ms")
				assert(timeoutExc.getMessage.contains(s"timed out after ${fastTimeoutMs}ms"))

				// Verify the peer socket remains open and usable for subsequent RPCs after an individual RPC timeout.
				val secondRpcPromise = Promise[StateInfo]()
				initiator.sequencer.run {
					import initiator.bridge.*
					"silent-fast-rpc-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
						.andThen(secondRpcPromise.trySuccess, secondRpcPromise.tryFailure)
				}
				val secondReq = readWirePackage(srvSock, msgDeser).asInstanceOf[HowAreYou]
				val expectedInfo = StateInfo(term(2), ER_CANDIDATE, term(2), 4L, term(2), 3L)
				srvSock.write(ByteBuffer.wrap(encodeWirePackage(HowAreYouReply(secondReq.correlationId, expectedInfo), msgSer)))
				val replyInfo = Await.result(secondRpcPromise.future, 5.seconds)
				assertEquals(replyInfo.currentTerm, term(2))
			} finally {
				try srvSock.close() catch { case _: Throwable => () }
			}
		} finally {
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
		}
	}

	testWithSchedulingProvider("Coarse watchdog enforces distinct fastRpcTimeout and snapshotRpcTimeout independently") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("silent-dual-timeout-peer", serverSocket.getLocalAddress)

		val fastTimeoutMs = 150L
		val snapshotTimeoutMs = 450L
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 3000L,
			fastRpcTimeout = fastTimeoutMs,
			snapshotRpcTimeout = snapshotTimeoutMs,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("coarse-dual-init", schedulerDp, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("coarse-dual-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val acceptedPromise = Promise[SocketChannel]()
		Thread.ofVirtual().start(() => {
			try acceptedPromise.trySuccess(serverSocket.accept()) catch { case t: Throwable => acceptedPromise.tryFailure(t) }
		})

		try {
			val startNanos = System.nanoTime()
			val snapshotPromise = Promise[AppendResult]()
			val fastPromise = Promise[StateInfo]()
			val snap = SnapshotData[String](
				lastIncludedRecordIndex = 1L,
				lastIncludedRecordTerm = term(1),
				latestElectorateChange = SoleElectorateChange[String](term(1), "ec", term(1), Set("coarse-dual-init", "silent-dual-timeout-peer"), Set("coarse-dual-init", "silent-dual-timeout-peer")),
				latestElectorateChangeIndex = 1L,
				stateMachineSnapshot = BufferByteSource(Array[Byte](1, 2, 3))
			)
			initiator.sequencer.run {
				import initiator.bridge.*
				"silent-dual-timeout-peer".installSnapshot(term(1), snap, IArray.empty, 1L, term(1))
					.andThen(snapshotPromise.trySuccess, snapshotPromise.tryFailure)
				"silent-dual-timeout-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.andThen(fastPromise.trySuccess, fastPromise.tryFailure)
			}

			val srvSock = Await.result(acceptedPromise.future, 5.seconds)
			try {
				val _ = readWirePackage(srvSock, msgDeser).asInstanceOf[PeerHandshake]
				srvSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("silent-dual-timeout-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))

				val fastExc = intercept[TimeoutException] {
					Await.result(fastPromise.future, 5.seconds)
				}
				val fastElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
				assert(fastElapsed >= fastTimeoutMs, s"fastRpcTimeout fired early: elapsed=${fastElapsed}ms < ${fastTimeoutMs}ms")
				assert(fastExc.getMessage.contains(s"timed out after ${fastTimeoutMs}ms"))
				assert(!snapshotPromise.isCompleted, "snapshotRpcTimeout must not expire early when fastRpcTimeout expires")

				val snapExc = intercept[TimeoutException] {
					Await.result(snapshotPromise.future, 5.seconds)
				}
				val snapElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
				assert(snapElapsed >= snapshotTimeoutMs, s"snapshotRpcTimeout fired early: elapsed=${snapElapsed}ms < ${snapshotTimeoutMs}ms")
				assert(snapExc.getMessage.contains(s"timed out after ${snapshotTimeoutMs}ms"))
			} finally {
				try srvSock.close() catch { case _: Throwable => () }
			}
		} finally {
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
		}
	}

	test("Coarse RPC timeout isolates Captor subscriber exceptions onto separate sequencer turns so watchdogSchedule survives") {
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("watchdog-survival-peer", serverSocket.getLocalAddress)

		val subscriberThrowLatch = new CountDownLatch(1)
		val unexpectedErrors = new CopyOnWriteArrayList[Throwable]()
		val provider: SchedulingDoerProvider = new StandardSchedulingDp.Impl(
			unhandledExceptionReporter = (_, exc) => {
				if exc.getMessage == "simulated subscriber failure" then subscriberThrowLatch.countDown()
				else unexpectedErrors.add(exc)
			}
		)

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 3000L,
			fastRpcTimeout = 150L,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("survival-init", provider, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = provider.provide("survival-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val acceptedPromise = Promise[SocketChannel]()
		Thread.ofVirtual().start(() => {
			try acceptedPromise.trySuccess(serverSocket.accept()) catch { case t: Throwable => acceptedPromise.tryFailure(t) }
		})

		try {
			val rpc2Promise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				val rpc1 = "watchdog-survival-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
				rpc1.andThen(_ => (), _ => throw new RuntimeException("simulated subscriber failure"))
				"watchdog-survival-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.andThen(rpc2Promise.trySuccess, rpc2Promise.tryFailure)
			}

			val srvSock = Await.result(acceptedPromise.future, 5.seconds)
			try {
				val _ = readWirePackage(srvSock, msgDeser).asInstanceOf[PeerHandshake]
				srvSock.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("watchdog-survival-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))

				assert(subscriberThrowLatch.await(5, TimeUnit.SECONDS), "Expected Captor subscriber exception to be reported on its own sequencer turn")
				intercept[TimeoutException] {
					Await.result(rpc2Promise.future, 5.seconds)
				}

				// Submit a third RPC after the subscriber exception: if watchdogSchedule survived on StandardSchedulingDp, it must also expire cleanly.
				val rpc3Promise = Promise[StateInfo]()
				initiator.sequencer.run {
					import initiator.bridge.*
					"watchdog-survival-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
						.andThen(rpc3Promise.trySuccess, rpc3Promise.tryFailure)
				}
				intercept[TimeoutException] {
					Await.result(rpc3Promise.future, 5.seconds)
				}
				assert(unexpectedErrors.isEmpty, s"Unexpected unhandled exceptions: ${unexpectedErrors.toArray.mkString(", ")}")
			} finally {
				try srvSock.close() catch { case _: Throwable => () }
			}
		} finally {
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
			provider.shutdown()
			provider.awaitTermination(5, TimeUnit.SECONDS)
		}
	}

	testWithSchedulingProvider("Re-entrant RPC submitted inside onError during inbound channel fault reconnects instead of being orphaned") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("reentrant-fault-peer", serverSocket.getLocalAddress)

		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 2000L,
			fastRpcTimeout = 250L,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("reentrant-fault-init", schedulerDp, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("reentrant-fault-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val expectedInfo = StateInfo(term(2), ER_CANDIDATE, term(2), 4L, term(2), 3L)
		val peerWorker = Thread.ofVirtual().start(() => {
			var srvSock1: SocketChannel | Null = null
			var srvSock2: SocketChannel | Null = null
			try {
				srvSock1 = serverSocket.accept()
				try {
					val _ = readWirePackage(srvSock1.nn, msgDeser).asInstanceOf[PeerHandshake]
					srvSock1.nn.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("reentrant-fault-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))
					val _ = readWirePackage(srvSock1.nn, msgDeser).asInstanceOf[HowAreYou]
				} finally {
					if srvSock1 != null then try srvSock1.nn.close() catch { case _: Throwable => () }
				}

				srvSock2 = serverSocket.accept()
				try {
					val _ = readWirePackage(srvSock2.nn, msgDeser).asInstanceOf[PeerHandshake]
					srvSock2.nn.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("reentrant-fault-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))
					val retryReq = readWirePackage(srvSock2.nn, msgDeser).asInstanceOf[HowAreYou]
					srvSock2.nn.write(ByteBuffer.wrap(encodeWirePackage(HowAreYouReply(retryReq.correlationId, expectedInfo), msgSer)))
				} finally {
					if srvSock2 != null then try srvSock2.nn.close() catch { case _: Throwable => () }
				}
			} catch {
				case _: Throwable => ()
			}
		})

		try {
			val firstRpcPromise = Promise[StateInfo]()
			val retryRpcPromise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				"reentrant-fault-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.triggerSyncCallbacks(
						firstRpcPromise.trySuccess,
						err => {
							firstRpcPromise.tryFailure(err)
							"reentrant-fault-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
								.triggerSyncCallbacks(retryRpcPromise.trySuccess, retryRpcPromise.tryFailure)
						}
					)
			}

			intercept[IOException] {
				Await.result(firstRpcPromise.future, 5.seconds)
			}
			val replyInfo = Await.result(retryRpcPromise.future, 3.seconds)
			assertEquals(replyInfo.currentTerm, term(2))
		} finally {
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
			peerWorker.join(2000L)
		}
	}

	testWithSchedulingProvider("Re-entrant RPC submitted inside onError during failed outbound connect remains tracked by coarse watchdog") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("reentrant-connect-peer", serverSocket.getLocalAddress)

		val fastTimeoutMs = 200L
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 2000L,
			fastRpcTimeout = fastTimeoutMs,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode("reentrant-connect-init", schedulerDp, addressMap, config)
		initiator.start()

		val dummyCdm = new Nio2ClusterBridgeCdm {
			override type ParticipantId = String
			override val participantIdComparator: Comparator[String] = Ordering.String
			override type ClientId = String
			override type ClientCommand = BinaryPayloadCommand
			override def discardClientCommand(command: ClientCommand): Unit = ()
			override type StateMachineResponse = String
			override val sequencer: SchedulingDoer = schedulerDp.provide("reentrant-connect-codec")
			override given participantIdSerializer: Serializer[String] = strSerializer
			override given participantIdDeserializer: Deserializer[String] = strDeserializer
			override given clientCommandSerializer: Serializer[BinaryPayloadCommand] = (_, _) => ()
			override given clientCommandDeserializer: Deserializer[BinaryPayloadCommand] = _ => BinaryPayloadCommand("", BufferByteSource(Array.emptyByteArray))
			override given stateMachineResponseSerializer: Serializer[String] = strSerializer
			override def contactAddressOf(id: String): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
			override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		}
		val dummyProto = new TestClusterWireProtocol[dummyCdm.type](dummyCdm)(using
			dummyCdm.participantIdSerializer,
			dummyCdm.participantIdDeserializer,
			dummyCdm.clientCommandSerializer,
			dummyCdm.clientCommandDeserializer,
			dummyCdm.stateMachineResponseSerializer,
			strDeserializer
		)
		val msgSer = dummyProto.clusterWireMessageSerializer
		val msgDeser = dummyProto.clusterWireMessageDeserializer
		import dummyProto.*

		val releasePeerLatch = new CountDownLatch(1)
		val peerWorker = Thread.ofVirtual().start(() => {
			var srvSock1: SocketChannel | Null = null
			var srvSock2: SocketChannel | Null = null
			try {
				srvSock1 = serverSocket.accept()
				try {
					val _ = readWirePackage(srvSock1.nn, msgDeser).asInstanceOf[PeerHandshake]
					srvSock1.nn.write(ByteBuffer.wrap(encodeWirePackage(HandshakeReject("transient-reject"), msgSer)))
				} finally {
					if srvSock1 != null then try srvSock1.nn.close() catch { case _: Throwable => () }
				}

				srvSock2 = serverSocket.accept()
				try {
					val _ = readWirePackage(srvSock2.nn, msgDeser).asInstanceOf[PeerHandshake]
					srvSock2.nn.write(ByteBuffer.wrap(encodeWirePackage(HandshakeAck("reentrant-connect-peer", ProtocolVersion.OF_THIS_PROJECT, config.localReceiverControlCapacity), msgSer)))
					val _ = readWirePackage(srvSock2.nn, msgDeser).asInstanceOf[HowAreYou]
					releasePeerLatch.await(10L, TimeUnit.SECONDS)
				} finally {
					if srvSock2 != null then try srvSock2.nn.close() catch { case _: Throwable => () }
				}
			} catch {
				case _: Throwable => ()
			}
		})

		try {
			val firstRpcPromise = Promise[StateInfo]()
			val retryRpcPromise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				"reentrant-connect-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.triggerSyncCallbacks(
						firstRpcPromise.trySuccess,
						err => {
							firstRpcPromise.tryFailure(err)
							"reentrant-connect-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
								.triggerSyncCallbacks(retryRpcPromise.trySuccess, retryRpcPromise.tryFailure)
						}
					)
			}

			intercept[IOException] {
				Await.result(firstRpcPromise.future, 5.seconds)
			}
			val timeoutExc = intercept[TimeoutException] {
				Await.result(retryRpcPromise.future, 2.seconds)
			}
			assert(
				timeoutExc.getMessage != null && timeoutExc.getMessage.contains(s"timed out after ${fastTimeoutMs}ms"),
				s"Expected coarse bridge RPC timeout after ${fastTimeoutMs}ms (not orphaned future hang), got: $timeoutExc"
			)
		} finally {
			releasePeerLatch.countDown()
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
			peerWorker.join(2000L)
		}
	}

	testWithSchedulingProvider("Outbound PeerHandshake NotDelivered fails connect fast without waiting for connectTimeout") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val serverSocket = ServerSocketChannel.open()
		serverSocket.bind(new InetSocketAddress("127.0.0.1", 0))
		addressMap.put("silent-hs-peer", serverSocket.getLocalAddress)

		val longTimeoutMs = 5000L
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = longTimeoutMs,
			fastRpcTimeout = longTimeoutMs,
			receiverTimeout = 10000L,
			writeTimeout = 10000L,
			watchdogTickInterval = 50L
		)
		val initiator = new InstrumentedNode(
			"bad-handshake-init",
			schedulerDp,
			addressMap,
			config,
			onSerializeParticipantId = id => {
				if id == "bad-handshake-init" then {
					throw new Serializer.SerializationException(0, "simulated handshake serialization failure")
				}
			}
		)
		initiator.start()

		val releasePeerLatch = new CountDownLatch(1)
		val peerWorker = Thread.ofVirtual().start(() => {
			var srvSock: SocketChannel | Null = null
			try {
				srvSock = serverSocket.accept()
				releasePeerLatch.await(10L, TimeUnit.SECONDS)
			} catch {
				case _: Throwable => ()
			} finally {
				if srvSock != null then try srvSock.nn.close() catch { case _: Throwable => () }
			}
		})

		try {
			val startNanos = System.nanoTime()
			val rpcPromise = Promise[StateInfo]()
			initiator.sequencer.run {
				import initiator.bridge.*
				"silent-hs-peer".howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L))
					.triggerSyncCallbacks(rpcPromise.trySuccess, rpcPromise.tryFailure)
			}

			val exc = intercept[IOException] {
				Await.result(rpcPromise.future, 2.seconds)
			}
			val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
			assert(elapsedMillis < 2000L, s"Outbound handshake NotDelivered took ${elapsedMillis}ms instead of failing fast before connectTimeout=${longTimeoutMs}ms")
			assert(exc.getMessage != null && exc.getMessage.contains("Failed to transmit outbound handshake"), s"Unexpected failure message: ${exc.getMessage}")
		} finally {
			releasePeerLatch.countDown()
			initiator.stop()
			try serverSocket.close() catch { case _: Throwable => () }
			peerWorker.join(2000L)
		}
	}

	testWithSchedulingProvider("ClientConnection enforces maxInFlightClientRequestsPerConnection backpressure and resumes on completion") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val config = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			connectTimeout = 3000L,
			receiverTimeout = 5000L,
			writeTimeout = 5000L,
			watchdogTickInterval = 50L,
			maxInFlightClientRequestsPerConnection = 2
		)
		val server = new InstrumentedNode("bp-server", schedulerDp, addressMap, config)
		server.start()

		val fullProto = new TestClusterWireProtocol[server.type](server)(using
			server.participantIdSerializer,
			server.participantIdDeserializer,
			server.clientCommandSerializer,
			server.clientCommandDeserializer,
			server.stateMachineResponseSerializer,
			server.stateMachineResponseDeserializer
		)
		import fullProto.{*, given}
		val msgSer = clusterWireMessageSerializer
		val msgDeser = clusterWireMessageDeserializer

		val dispatched = new ConcurrentLinkedQueue[(String, server.sequencer.Captor[server.ResponseToClient])]()
		val dispatchSemaphore = new Semaphore(0)
		val delegateReady = new CountDownLatch(1)

		server.sequencer.run {
			server.bridge.setBound(new server.ParticipantInboundPort {
				override def onHowAreYou(inquirerId: String, inquirerInfo: StateInfo): server.sequencer.Capture[StateInfo] =
					server.StubParticipantInboundPort.onHowAreYou(inquirerId, inquirerInfo)
				override def onRequestBallot(inquirerId: String, inquirerInfo: StateInfo): server.sequencer.Capture[Ballot] =
					server.StubParticipantInboundPort.onRequestBallot(inquirerId, inquirerInfo)
				override def onAppendRecords(inquirerId: String, inquirerTerm: Term, prevLogIndex: RecordIndex, prevLogTerm: Term, batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): server.sequencer.Capture[AppendResult] =
					server.StubParticipantInboundPort.onAppendRecords(inquirerId, inquirerTerm, prevLogIndex, prevLogTerm, batch, leaderCommit, termAtLeaderCommit)
				override def onInstallSnapshot(inquirerId: String, inquirerTerm: Term, snapshot: SnapshotData[String], batch: IArray[Record], leaderCommit: RecordIndex, termAtLeaderCommit: Term): server.sequencer.Capture[AppendResult] =
					server.StubParticipantInboundPort.onInstallSnapshot(inquirerId, inquirerTerm, snapshot, batch, leaderCommit, termAtLeaderCommit)
				override def onQuiescencePermitted(leaderId: String, indexOfGrantedSec: RecordIndex): Unit = ()
				override def onCommandFromClient(command: BinaryPayloadCommand, attemptFlag: CommandAttemptFlag): server.sequencer.Capture[server.ResponseToClient] = {
					command.payload.close()
					val cap = server.sequencer.Captor[server.ResponseToClient]()
					dispatched.add((command.label, cap))
					dispatchSemaphore.release()
					cap
				}
				override def requestElectorateChange(requestId: ElectorateChangeRequestId, desiredParticipants: Set[String]): server.sequencer.Capture[ElectorateChangeResponse[String]] =
					server.StubParticipantInboundPort.requestElectorateChange(requestId, desiredParticipants)
			})
			delegateReady.countDown()
		}
		assert(delegateReady.await(5, TimeUnit.SECONDS))

		val clientSock = SocketChannel.open(server.bridge.localAddress)
		try {
			clientSock.write(ByteBuffer.wrap(encodeWirePackage(ClientHandshake(Set(ProtocolVersion.OF_THIS_PROJECT)), msgSer)))
			val ack = readWirePackage(clientSock, msgDeser).asInstanceOf[HandshakeAck]
			assertEquals(ack.responderId, "bp-server")

			val out = new ByteArrayOutputStream()
			for idx <- 1 to 3 do {
				val cmd = SubmitClientCommand(CorrelationId(idx.toShort), BinaryPayloadCommand(s"cmd-$idx", BufferByteSource(Array.emptyByteArray)), FIRST_ATTEMPT)
				out.write(encodeWirePackage(cmd, msgSer))
			}
			val buf = ByteBuffer.wrap(out.toByteArray)
			while buf.hasRemaining do clientSock.write(buf)

			assert(dispatchSemaphore.tryAcquire(2, 5, TimeUnit.SECONDS), "Expected first 2 pipelined client commands to be dispatched immediately")
			Thread.sleep(150L)
			assertEquals(dispatched.size(), 2)

			val firstEntry = dispatched.poll()
			assertEquals(firstEntry._1, "cmd-1")
			server.sequencer.run {
				firstEntry._2.captureSync(server.Processed(1L, "ok:cmd-1"))
			}

			assert(dispatchSemaphore.tryAcquire(1, 5, TimeUnit.SECONDS), "Expected 3rd client command to resume and dispatch after 1st completed")
			assertEquals(dispatched.size(), 2)

			val secondEntry = dispatched.poll()
			val thirdEntry = dispatched.poll()
			assertEquals(secondEntry._1, "cmd-2")
			assertEquals(thirdEntry._1, "cmd-3")
			server.sequencer.run {
				secondEntry._2.captureSync(server.Processed(2L, "ok:cmd-2"))
				thirdEntry._2.captureSync(server.Processed(3L, "ok:cmd-3"))
			}

			val replies = (1 to 3).map(_ => readWirePackage(clientSock, msgDeser).asInstanceOf[SubmitClientCommandReply])
			val labels = replies.map(_.response.asInstanceOf[server.Processed].content)
			assertEquals(labels.toSet, Set("ok:cmd-1", "ok:cmd-2", "ok:cmd-3"))
		} finally {
			try clientSock.close() catch { case _: Throwable => () }
			server.stop()
		}
	}

	testWithSchedulingProvider("StagedOnCodecExecutor 100% cache hit transmits synchronously without batchCodecExecutor encoding task") { schedulerDp =>
		val addressMap = new ConcurrentHashMap[String, SocketAddress]()
		val codecPool = Executors.newFixedThreadPool(2)
		val codecTaskCount = new AtomicInteger(0)
		val cmdSerializeCount = new AtomicInteger(0)

		val countedCodecExec = new AbstractExecutorService {
			override def shutdown(): Unit = codecPool.shutdown()
			override def shutdownNow(): java.util.List[Runnable] = codecPool.shutdownNow()
			override def isShutdown: Boolean = codecPool.isShutdown
			override def isTerminated: Boolean = codecPool.isTerminated
			override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = codecPool.awaitTermination(timeout, unit)
			override def execute(command: Runnable): Unit = {
				codecTaskCount.incrementAndGet()
				codecPool.execute(command)
			}
		}

		val leaderConfig = ClusterBridgeConfig(
			sizeOfBuffersInRing = 8192,
			fastRpcTimeout = 5000L,
			recordBatchEncodingSelector = _ => RecordBatchEncodingStrategy.StagedOnCodecExecutor,
			encodedRecordCacheMaxBytes = 1024L * 1024L
		)
		val followerConfig = ClusterBridgeConfig(sizeOfBuffersInRing = 8192)

		val leader = new InstrumentedNode(
			"cache-hit-leader",
			schedulerDp,
			addressMap,
			leaderConfig,
			customBatchCodecExecutor = Some(countedCodecExec),
			onSerializeClientCommand = _ => cmdSerializeCount.incrementAndGet()
		)
		val follower1 = new InstrumentedNode("cache-hit-f1", schedulerDp, addressMap, followerConfig)
		val follower2 = new InstrumentedNode("cache-hit-f2", schedulerDp, addressMap, followerConfig)
		leader.start()
		follower1.start()
		follower2.start()

		try {
			// Pre-connect both followers before measuring cache-hit batch transmission.
			for f <- List(follower1, follower2) do {
				val p = Promise[StateInfo]()
				leader.sequencer.run {
					import leader.bridge.*
					f.nodeId.howAreYou(StateInfo(term(1), ER_CANDIDATE, term(1), 0L, term(1), 0L)).triggerSyncCallbacks(p.trySuccess, p.tryFailure)
				}
				Await.result(p.future, 5.seconds)
			}

			val batch = IArray[Record](
				CommandRecord(term(1), BinaryPayloadCommand("cached-1", BufferByteSource(Array[Byte](10, 20)))),
				CommandRecord(term(1), BinaryPayloadCommand("cached-2", BufferByteSource(Array[Byte](30, 40))))
			)

			// Warm encodedRecordCache by sending to follower 1 first.
			val p1 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"cache-hit-f1".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).triggerSyncCallbacks(p1.trySuccess, p1.tryFailure)
			}
			assert(Await.result(p1.future, 5.seconds).isInstanceOf[AppendResult_Accepted])
			assertEquals(cmdSerializeCount.get(), 2)

			// Reset counters and send the same batch to follower 2: 100% cache hit must take the synchronous fast path without submitting a batch-encoding task.
			codecTaskCount.set(0)
			cmdSerializeCount.set(0)
			val p2 = Promise[AppendResult]()
			leader.sequencer.run {
				import leader.bridge.*
				"cache-hit-f2".appendRecords(term(1), 0L, term(0), batch, 0L, term(0)).triggerSyncCallbacks(p2.trySuccess, p2.tryFailure)
			}
			assert(Await.result(p2.future, 5.seconds).isInstanceOf[AppendResult_Accepted])
			assertEquals(cmdSerializeCount.get(), 0)
			// Only 1 task is submitted to batchCodecExecutor (PipelinedTransmitter's control serialization), with 0 startAsyncEncoding tasks.
			assertEquals(codecTaskCount.get(), 1)
			assertEquals(follower2.receivedBatches.size(), 1)
		} finally {
			leader.stop()
			follower1.stop()
			follower2.stop()
			codecPool.shutdownNow()
		}
	}
}
