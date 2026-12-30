package readren.channel.nio2

import Receiver.{Fault, ReceptionFailure}
import readren.serialization.VLQ
import readren.serialization.{AllocationLimits, ByteSourceReader, Deserializer, ProtocolVersion}

import munit.FunSuite
import readren.common.{BufferByteSource, ByteSink, ByteSource, Maybe}

import java.io.{ByteArrayOutputStream, IOException}
import java.net.{InetSocketAddress, SocketAddress, SocketOption}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousCloseException, AsynchronousSocketChannel, Channels, ClosedChannelException, CompletionHandler}
import java.util
import java.util.Collections
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executor, Executors, Future, RejectedExecutionException, TimeUnit, TimeoutException}
import scala.collection.mutable.ArrayBuffer

class ReceiverSuite extends FunSuite {

	private case class WireFrameMessage(payload: Array[Byte], trailingStream: Option[ByteSource])

	private given Deserializer[WireFrameMessage] = (reader: Deserializer.Reader) => {
		val hasTrailingStream = reader.readByte() != 0
		val payloadLength = reader.readUnsignedIntVlq()
		val payload = reader.readBytes(payloadLength)
		val trailingStream = if hasTrailingStream then Some(ByteSourceReader.readByteSource(reader)) else None
		WireFrameMessage(payload, trailingStream)
	}

	private class ScriptedReadSocketChannel(
		initialChunks: List[Array[Byte]],
		closeFailure: Option[Throwable] = None
	) extends AsynchronousSocketChannel(null) {
		private val localAddress = new InetSocketAddress("127.0.0.1", 9101)
		private val remoteAddress = new InetSocketAddress("127.0.0.1", 9102)
		private val pendingChunks = new util.ArrayDeque[Array[Byte]]()
		private val closed = new AtomicBoolean(false)

		val closeInvocationCount = new AtomicInteger(0)
		val recordedReadBounds = new ArrayBuffer[(Int, Int)]()

		initialChunks.foreach { chunk =>
			if chunk.nonEmpty then pendingChunks.addLast(chunk.clone())
		}

		override def isOpen: Boolean = !closed.get()

		override def close(): Unit = {
			closeInvocationCount.incrementAndGet()
			closed.set(true)
			closeFailure.foreach(throw _)
		}

		override def getLocalAddress: SocketAddress = localAddress
		override def getRemoteAddress: SocketAddress = remoteAddress
		override def supportedOptions(): util.Set[SocketOption[?]] = Collections.emptySet()
		override def bind(local: SocketAddress): AsynchronousSocketChannel = this
		override def setOption[T](name: SocketOption[T], value: T): AsynchronousSocketChannel = this
		override def shutdownInput(): AsynchronousSocketChannel = this
		override def shutdownOutput(): AsynchronousSocketChannel = this
		override def getOption[T](name: SocketOption[T]): T = throw new UnsupportedOperationException()
		override def connect[A](remote: SocketAddress, attachment: A, handler: CompletionHandler[Void, ? >: A]): Unit = throw new UnsupportedOperationException()
		override def connect(remote: SocketAddress): Future[Void] = throw new UnsupportedOperationException()

		override def read[A](
			destination: ByteBuffer,
			timeout: Long,
			unit: TimeUnit,
			attachment: A,
			handler: CompletionHandler[Integer, ? >: A]
		): Unit = {
			recordedReadBounds.addOne((destination.position(), destination.limit()))
			val anyHandler = handler.asInstanceOf[CompletionHandler[Integer, Any]]
			if closed.get() then anyHandler.failed(new ClosedChannelException(), attachment)
			else if pendingChunks.isEmpty then anyHandler.completed(Integer.valueOf(-1), attachment)
			else {
				val chunk = pendingChunks.poll()
				val bytesToCopy = math.min(chunk.length, destination.remaining())
				assert(bytesToCopy > 0, s"Expected positive writable space in destination buffer, got position=${destination.position()}, limit=${destination.limit()}")
				destination.put(chunk, 0, bytesToCopy)
				if bytesToCopy < chunk.length then pendingChunks.addFirst(util.Arrays.copyOfRange(chunk, bytesToCopy, chunk.length))
				anyHandler.completed(Integer.valueOf(bytesToCopy), attachment)
			}
		}

		override def read(destination: ByteBuffer): Future[Integer] = throw new UnsupportedOperationException()
		override def read[A](destinations: Array[ByteBuffer], offset: Int, length: Int, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[java.lang.Long, ? >: A]): Unit = throw new UnsupportedOperationException()
		override def write[A](source: ByteBuffer, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Unit = throw new UnsupportedOperationException()
		override def write(source: ByteBuffer): Future[Integer] = throw new UnsupportedOperationException()
		override def write[A](sources: Array[ByteBuffer], offset: Int, length: Int, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[java.lang.Long, ? >: A]): Unit = throw new UnsupportedOperationException()
	}

	private def encodeVlqUnsignedInt(value: Int): Array[Byte] = {
		val output = new ByteArrayOutputStream()
		VLQ.encodeUnsignedInt(value, (byte: Byte) => output.write(byte & 0xff))
		output.toByteArray
	}

	private def encodePlainPayloadControlBytes(payload: Array[Byte]): Array[Byte] = {
		val output = new ByteArrayOutputStream()
		output.write(0)
		output.write(encodeVlqUnsignedInt(payload.length))
		output.write(payload)
		output.toByteArray
	}

	private def encodeFrames(frames: List[Array[Byte]], sentinel: Array[Byte]): Array[Byte] = {
		val output = new ByteArrayOutputStream()
		frames.foreach { frameContent =>
			output.write(encodeVlqUnsignedInt(frameContent.length))
			output.write(frameContent)
		}
		output.write(sentinel)
		output.toByteArray
	}

	private def readAllStreamBytes(byteSource: ByteSource): Array[Byte] = {
		val output = new ByteArrayOutputStream()
		val writableChannel = Channels.newChannel(output)
		try byteSource.transferTo(writableChannel) finally writableChannel.close()
		output.toByteArray
	}

	private def createContext(channel: AsynchronousSocketChannel): (SocketAddress, Maybe[SocketAddress], ChannelId, Receiver.Context) = {
		val localAddress = channel.getLocalAddress
		val remoteAddress = Maybe.some(channel.getRemoteAddress)
		val createdChannelId = new ChannelId(ChannelOrigin.ACCEPTED, Maybe.some(localAddress))
		val context = new Receiver.Context {
			override def myAddress: SocketAddress = localAddress
			override def oPeerAddress: Maybe[SocketAddress] = remoteAddress
			override def channelId: ChannelId = createdChannelId
		}
		(localAddress, remoteAddress, createdChannelId, context)
	}

	test("first reception enforces buffersInitialLimit before extending for a split multi-byte header") {
		val capacityOfBuferInRing = 28
		val expectedInitialLimit = capacityOfBuferInRing - VLQ.INT_MAX_LENGTH + 1
		val expectedPayload = Array.tabulate[Byte](150)(index => (index & 0x7f).toByte)
		val controlBytes = encodePlainPayloadControlBytes(expectedPayload)
		assertEquals(controlBytes.length, 153)

		val firstFrameContent = util.Arrays.copyOfRange(controlBytes, 0, 25)
		val secondFrameContent = util.Arrays.copyOfRange(controlBytes, 25, controlBytes.length)
		assertEquals(secondFrameContent.length, 128)

		val wireBytes = encodeFrames(List(firstFrameContent, secondFrameContent), Array(0.toByte))
		val firstChunkLength = 27
		val channel = new ScriptedReadSocketChannel(
			List(
				util.Arrays.copyOfRange(wireBytes, 0, firstChunkLength),
				util.Arrays.copyOfRange(wireBytes, firstChunkLength, wireBytes.length)
			)
		)
		val (_, _, _, context) = createContext(channel)
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = capacityOfBuferInRing, ringMaxLength = RingLength(16))

		var recordedOutcome: WireFrameMessage | Fault | Null = null
		receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			recordedOutcome = outcome
		}

		assertEquals(channel.recordedReadBounds.head, (0, expectedInitialLimit))
		channel.recordedReadBounds.foreach {
			case (0, limit) => assertEquals(limit, expectedInitialLimit)
			case _ => ()
		}

		recordedOutcome match {
			case message: WireFrameMessage =>
				assertEquals(message.trailingStream, None)
				assert(util.Arrays.equals(message.payload, expectedPayload))
			case other =>
				fail(s"Expected WireFrameMessage, got $other")
		}
	}

	test("trailing stream Case 2 compaction resets limit to buffersInitialLimit before pipelined split header") {
		val capacityOfBufferInRing = 32
		val expectedInitialLimit = capacityOfBufferInRing - VLQ.INT_MAX_LENGTH + 1
		val expectedStreamPayload = Array(0x5a.toByte)
		val firstMessageControlBytes = Array[Byte](1, 0, expectedStreamPayload.length.toByte)
		val firstMessageWireBytes = {
			val output = new ByteArrayOutputStream()
			output.write(encodeFrames(List(firstMessageControlBytes), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			output.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(expectedStreamPayload.length.toLong, b => output.write(b & 0xff))
			output.write(expectedStreamPayload.length)
			output.write(expectedStreamPayload)
			output.write(0)
			output.write(Transmitter.SUBSTREAM_END_TAG)
			output.toByteArray
		}
		assertEquals(firstMessageWireBytes.length, 15)

		val expectedSecondPayload = Array.tabulate[Byte](148)(index => ((index + 7) & 0x7f).toByte)
		val secondControlBytes = encodePlainPayloadControlBytes(expectedSecondPayload)
		assertEquals(secondControlBytes.length, 151)

		val secondMessageFrameOne = util.Arrays.copyOfRange(secondControlBytes, 0, 13)
		val secondMessageFrameTwo = util.Arrays.copyOfRange(secondControlBytes, 13, 23)
		val secondMessageFrameThree = util.Arrays.copyOfRange(secondControlBytes, 23, secondControlBytes.length)
		assertEquals(secondMessageFrameThree.length, 128)
		val secondMessageWireBytes = encodeFrames(List(secondMessageFrameOne, secondMessageFrameTwo, secondMessageFrameThree), Array(0.toByte))

		val combinedWire = new Array[Byte](firstMessageWireBytes.length + secondMessageWireBytes.length)
		System.arraycopy(firstMessageWireBytes, 0, combinedWire, 0, firstMessageWireBytes.length)
		System.arraycopy(secondMessageWireBytes, 0, combinedWire, firstMessageWireBytes.length, secondMessageWireBytes.length)

		val firstChunkEnd = expectedInitialLimit
		val secondChunkEnd = firstChunkEnd + 13
		val channel = new ScriptedReadSocketChannel(
			List(
				util.Arrays.copyOfRange(combinedWire, 0, firstChunkEnd),
				util.Arrays.copyOfRange(combinedWire, firstChunkEnd, secondChunkEnd),
				util.Arrays.copyOfRange(combinedWire, secondChunkEnd, combinedWire.length)
			)
		)
		val (_, _, _, context) = createContext(channel)
		val receiver = new Receiver(
			channel,
			context,
			capacityOfBufferInRing = capacityOfBufferInRing,
			ringMaxLength = RingLength(16),
			byteSinkAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 64)
		)

		var firstOutcome: WireFrameMessage | Fault | Null = null
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (outcome, _) =>
			firstOutcome = outcome
		}

		firstOutcome match {
			case message: WireFrameMessage =>
				assertEquals(message.payload.length, 0)
				val streamBytes = message.trailingStream.map(readAllStreamBytes).getOrElse(fail("Expected trailing stream on first message"))
				assert(util.Arrays.equals(streamBytes, expectedStreamPayload))
			case other =>
				fail(s"Expected first WireFrameMessage, got $other")
		}

		var secondOutcome: WireFrameMessage | Fault | Null = null
		receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			secondOutcome = outcome
		}

		assertEquals(channel.recordedReadBounds(0), (0, expectedInitialLimit))
		assertEquals(channel.recordedReadBounds(1), (13, expectedInitialLimit))
		assertEquals(channel.recordedReadBounds(2), (26, 25 + VLQ.INT_MAX_LENGTH))

		secondOutcome match {
			case message: WireFrameMessage =>
				assertEquals(message.trailingStream, None)
				assert(util.Arrays.equals(message.payload, expectedSecondPayload))
			case other =>
				fail(s"Expected second WireFrameMessage, got $other")
		}
	}

	test("framing scan overflow exception reports ReceptionFailure and closes channel") {
		val malformedFrameHeader = Array.fill[Byte](7)(0x81.toByte) :+ 0x01.toByte
		val channel = new ScriptedReadSocketChannel(List(malformedFrameHeader))
		val (localAddress, remoteAddress, channelId, context) = createContext(channel)
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = 64, ringMaxLength = RingLength(4))

		var recordedOutcome: WireFrameMessage | Fault | Null = null
		receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			recordedOutcome = outcome
		}

		val closeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
		while channel.closeInvocationCount.get() < 1 && System.nanoTime() < closeDeadline do Thread.sleep(1)
		assertEquals(channel.closeInvocationCount.get(), 1)
		assert(!channel.isOpen)
		recordedOutcome match {
			case ReceptionFailure(actualMyAddress, actualPeerAddress, actualChannelId, cause) =>
				assertEquals(actualMyAddress, localAddress)
				assertEquals(actualPeerAddress, remoteAddress)
				assertEquals(actualChannelId, channelId)
				assert(cause.isInstanceOf[VLQ.IntegerOverflowException], s"Expected VLQ.IntegerOverflowException, got $cause")
			case other =>
				fail(s"Expected ReceptionFailure, got $other")
		}
	}

	test("framing scan failure delivers ReceptionFailure even if closing channel throws NonFatal IOException") {
		val malformedFrameHeader = Array.fill[Byte](7)(0x81.toByte) :+ 0x01.toByte
		val channel = new ScriptedReadSocketChannel(
			List(malformedFrameHeader),
			closeFailure = Some(new IOException("simulated close error"))
		)
		val (localAddress, remoteAddress, channelId, context) = createContext(channel)
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = 64, ringMaxLength = RingLength(4))

		var recordedOutcome: WireFrameMessage | Fault | Null = null
		receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			recordedOutcome = outcome
		}

		val closeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
		while channel.closeInvocationCount.get() < 1 && System.nanoTime() < closeDeadline do Thread.sleep(1)
		assertEquals(channel.closeInvocationCount.get(), 1)
		recordedOutcome match {
			case ReceptionFailure(actualMyAddress, actualPeerAddress, actualChannelId, cause) =>
				assertEquals(actualMyAddress, localAddress)
				assertEquals(actualPeerAddress, remoteAddress)
				assertEquals(actualChannelId, channelId)
				assert(cause.isInstanceOf[VLQ.IntegerOverflowException], s"Expected VLQ.IntegerOverflowException, got $cause")
			case other =>
				fail(s"Expected ReceptionFailure, got $other")
		}
	}

	private case class WireDeferredMessage(id: Int, sources: IArray[ByteSource])

	private given Deserializer[WireDeferredMessage] = (reader: Deserializer.Reader) => {
		val id = reader.readInt()
		val sources = ByteSourceReader.readDeferredByteSources(reader)
		WireDeferredMessage(id, sources)
	}

	private final class SpySink(override val expectedSize: Long) extends ByteSink {
		val discarded = new AtomicBoolean(false)
		val sealedFlag = new AtomicBoolean(false)
		private val buf = ByteBuffer.allocate(expectedSize.toInt)
		override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
			val n = math.min(src.remaining(), buf.remaining())
			val slice = src.slice()
			slice.limit(n)
			buf.put(slice)
			src.position(src.position() + n)
			n
		}
		override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
			sealedFlag.set(true)
			true
		}
		override def discard(): Unit = discarded.set(true)
		override val byteSource: ByteSource = new ByteSource {
			override val size: Long = expectedSize
			override def openChannel() = {
				val dup = buf.asReadOnlyBuffer()
				dup.flip()
				new BufferByteSource(dup).openChannel()
			}
			override def transferTo(target: java.nio.channels.WritableByteChannel): Long = {
				val dup = buf.asReadOnlyBuffer()
				dup.flip()
				new BufferByteSource(dup).transferTo(target)
			}
			override def openAsyncReader() = {
				val dup = buf.asReadOnlyBuffer()
				dup.flip()
				new BufferByteSource(dup).openAsyncReader()
			}
		}
	}

	test("control Fault on STREAM_FOLLOWS_SENTINEL immediately closes channel and discards queued FixedSinks without draining trailing stream") {
		val failingDeser: Deserializer[WireFrameMessage] = (reader: Deserializer.Reader) => {
			reader.readByte()
			val _ = ByteSourceReader.readByteSource(reader)
			throw new Deserializer.DeserializationException(reader.position, "mid-control failure after enqueuing FixedSink")
		}

		// Frame: hasTrailing=1, declaredSize=10, then bogus bytes, followed by STREAM_FOLLOWS_SENTINEL and trailing bytes in same read chunk
		val frame = Array[Byte](1, 10)
		val wire = encodeFrames(List(frame), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array.fill[Byte](32)(0x7f.toByte)
		val channel = new ScriptedReadSocketChannel(List(wire))
		val (_, _, _, context) = createContext(channel)
		val allocatedSinks = new ArrayBuffer[SpySink]()
		val spyAllocator: ByteSink.Allocator = (expectedSize: Long) => {
			val s = new SpySink(expectedSize)
			allocatedSinks += s
			s
		}
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), byteSinkAllocator = spyAllocator)

		var outcome: WireFrameMessage | Fault | Null = null
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) =>
			outcome = o
		}(using failingDeser)

		val closeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
		while channel.closeInvocationCount.get() < 1 && System.nanoTime() < closeDeadline do Thread.sleep(1)
		assertEquals(channel.closeInvocationCount.get(), 1)
		assertEquals(channel.recordedReadBounds.size, 1, "Receiver must not read trailing stream after control fault")
		assertEquals(allocatedSinks.size, 1)
		assert(allocatedSinks.head.discarded.get(), "Queued FixedSink must be discarded on fail-fast control Fault")
		assert(outcome.isInstanceOf[Receiver.DeserializationProblem])
	}

	test("Receiver handles readDeferredByteSources, clean in-band aborts (0x02, 0x00+0x02, EOF drift sentinel), and stays open for follow-up") {
		def encodeDeferredControl(id: Int, count: Int): Array[Byte] = {
			val out = new ByteArrayOutputStream()
			out.write((id >>> 24) & 0xff)
			out.write((id >>> 16) & 0xff)
			out.write((id >>> 8) & 0xff)
			out.write(id & 0xff)
			out.write(encodeVlqUnsignedInt(count))
			out.toByteArray
		}
		def encodeSubstream(payload: Array[Byte], appendCorruptedSentinel: Boolean = false): Array[Byte] = {
			val out = new ByteArrayOutputStream()
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(payload.length.toLong, b => out.write(b & 0xff))
			out.write(encodeVlqUnsignedInt(payload.length))
			out.write(payload)
			if appendCorruptedSentinel then out.write(Transmitter.CORRUPTED_PACKAGE_SENTINEL_ENCODED)
			else out.write(0)
			out.toByteArray
		}

		val s1 = Array[Byte](1, 2, 3, 4)
		val s2 = Array[Byte](5, 6, 7, 8, 9)
		val msg1Wire = encodeFrames(List(encodeDeferredControl(1, 2)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++
			encodeSubstream(s1) ++ encodeSubstream(s2) ++ Array(Transmitter.SUBSTREAM_END_TAG)
		// Message 2: pre-header abort (0x02) immediately after STREAM_FOLLOWS_SENTINEL
		val msg2Wire = encodeFrames(List(encodeDeferredControl(2, 1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++
			Array(Transmitter.SUBSTREAM_ABORT_TAG)
		// Message 3: first substream ends (0x00), second aborts pre-header (0x02) -> SUBSTREAM_ABORT_TAG
		val msg3Wire = encodeFrames(List(encodeDeferredControl(3, 2)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++
			encodeSubstream(s1) ++ Array(Transmitter.SUBSTREAM_ABORT_TAG)
		// Message 4: declared 4 bytes delivered, then peer detects EOF drift and sends CORRUPTED_PACKAGE_SENTINEL instead of 0x00
		val msg4Wire = encodeFrames(List(encodeDeferredControl(4, 1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++
			encodeSubstream(s1, appendCorruptedSentinel = true)
		// Message 5: clean deferred follow-up verifying connection stayed healthy
		val msg5Wire = encodeFrames(List(encodeDeferredControl(5, 1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++
			encodeSubstream(s2) ++ Array(Transmitter.SUBSTREAM_END_TAG)

		val allWire = msg1Wire ++ msg2Wire ++ msg3Wire ++ msg4Wire ++ msg5Wire
		val channel = new ScriptedReadSocketChannel(List(allWire))
		val (_, _, _, context) = createContext(channel)
		val allocatedSinks = new ArrayBuffer[SpySink]()
		val receiver = new Receiver(
			channel,
			context,
			capacityOfBufferInRing = 512,
			ringMaxLength = RingLength(8),
			byteSinkAllocator = n => { val s = new SpySink(n); allocatedSinks += s; s }
		)

		val outcomes = ArrayBuffer[WireDeferredMessage | Fault]()
		for _ <- 1 to 2 do {
			receiver.receiveWithResources[WireDeferredMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) =>
				outcomes += o
			}
		}

		assertEquals(channel.closeInvocationCount.get(), 0)
		assertEquals(outcomes.size, 2)
		outcomes(0) match {
			case m: WireDeferredMessage =>
				assertEquals(m.id, 1)
				assertEquals(readAllStreamBytes(m.sources(0)).toSeq, s1.toSeq)
				assertEquals(readAllStreamBytes(m.sources(1)).toSeq, s2.toSeq)
			case other => fail(s"Expected msg 1 success, got $other")
		}
		outcomes(1) match {
			case m: WireDeferredMessage =>
				assertEquals(m.id, 5)
				assertEquals(readAllStreamBytes(m.sources(0)).toSeq, s2.toSeq)
			case other => fail(s"Expected msg 5 success, got $other")
		}
		// Sinks allocated for msg3's first substream and msg4's aborted substream must be discarded
		assertEquals(allocatedSinks.count(_.discarded.get()), 2)
	}

	test("Receiver faults and closes channel on malformed substream framing and DynamicBundle allocation limit violations") {
		def runFaultCase(wire: Array[Byte], maxByteSourceBytes: Long = Long.MaxValue): Receiver.Fault = {
			val channel = new ScriptedReadSocketChannel(List(wire))
			val (_, _, _, context) = createContext(channel)
			val limits = AllocationLimits(maxByteSourceBytes = maxByteSourceBytes)
			val receiver = new Receiver(channel, context, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), allocationLimits = limits, blockingIoExecutor = (task: Runnable) => task.run())
			var out: WireDeferredMessage | Fault | Null = null
			receiver.receiveWithResources[WireDeferredMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) => out = o }
			val closeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
			while channel.closeInvocationCount.get() < 1 && System.nanoTime() < closeDeadline do Thread.sleep(1)
			assertEquals(channel.closeInvocationCount.get(), 1)
			out.asInstanceOf[Receiver.Fault]
		}

		def deferredCtrl(count: Int): Array[Byte] = {
			val out = new ByteArrayOutputStream()
			out.write(Array[Byte](0, 0, 0, 1))
			out.write(encodeVlqUnsignedInt(count))
			out.toByteArray
		}

		// 1. Invalid boundary tag (0x05)
		val badTagWire = encodeFrames(List(deferredCtrl(1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array(0x05.toByte)
		assert(runFaultCase(badTagWire).isInstanceOf[Receiver.DeserializerAndFrameMismatch])

		// 2. DynamicBundle exceeding maxByteSourceBytes before sink allocation
		val overLimitWire = {
			val out = new ByteArrayOutputStream()
			out.write(encodeFrames(List(deferredCtrl(1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(500L, b => out.write(b & 0xff))
			out.toByteArray
		}
		runFaultCase(overLimitWire, maxByteSourceBytes = 100L) match {
			case Receiver.DeserializationProblem(cause) => assert(cause.isInstanceOf[Deserializer.AllocationThresholdExceededException])
			case other => fail(s"Expected DeserializationProblem, got $other")
		}

		// 3. Premature SUBSTREAM_END_TAG while expectation still pending
		val prematureEndWire = encodeFrames(List(deferredCtrl(1)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array(Transmitter.SUBSTREAM_END_TAG)
		assert(runFaultCase(prematureEndWire).isInstanceOf[Receiver.DeserializerAndFrameMismatch])

		// 4. Extra SUBSTREAM_BEGIN_TAG after expectations exhausted (count = 0? Wait: readDeferredByteSources with count=0 returns no STREAM_FOLLOWS, so send 1 substream for FixedSink(5) then extra SUBSTREAM_BEGIN_TAG)
		val extraSubstreamChannel = new ScriptedReadSocketChannel(List({
			val out = new ByteArrayOutputStream()
			out.write(encodeFrames(List(Array[Byte](1, 0, 2)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(2L, b => out.write(b & 0xff))
			out.write(2); out.write(1); out.write(2); out.write(0)
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(2L, b => out.write(b & 0xff))
			out.toByteArray
		}))
		val (_, _, _, extraCtx) = createContext(extraSubstreamChannel)
		val extraRx = new Receiver(extraSubstreamChannel, extraCtx, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), blockingIoExecutor = (task: Runnable) => task.run())
		var extraOut: WireFrameMessage | Fault | Null = null
		extraRx.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) => extraOut = o }
		assertEquals(extraSubstreamChannel.closeInvocationCount.get(), 1)
		assert(extraOut.isInstanceOf[Receiver.DeserializerAndFrameMismatch])

		// 5. Declared size mismatch against FixedSink (FixedSink expects 4, wire header says 5)
		val sizeMismatchChannel = new ScriptedReadSocketChannel(List({
			val out = new ByteArrayOutputStream()
			out.write(encodeFrames(List(Array[Byte](1, 0, 4)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(5L, b => out.write(b & 0xff))
			out.toByteArray
		}))
		val (_, _, _, mmCtx) = createContext(sizeMismatchChannel)
		val mmSinks = new ArrayBuffer[SpySink]()
		val mmRx = new Receiver(sizeMismatchChannel, mmCtx, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), byteSinkAllocator = n => { val s = new SpySink(n); mmSinks += s; s }, blockingIoExecutor = (task: Runnable) => task.run())
		var mmOut: WireFrameMessage | Fault | Null = null
		mmRx.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) => mmOut = o }
		assertEquals(sizeMismatchChannel.closeInvocationCount.get(), 1)
		assert(mmOut.isInstanceOf[Receiver.DeserializerAndFrameMismatch])
		assert(mmSinks.head.discarded.get())
	}

	test("pipelinedContinuationExecutor skips executor on idle path and offloads writeEndBuffer continuations") {
		val workerExec = Executors.newSingleThreadExecutor { runnable =>
			val t = new Thread(runnable, "receiver-pipelined-worker")
			t.setDaemon(true)
			t
		}
		try {
			val submittedCount = new AtomicInteger(0)
			val recordingExec: Executor = (task: Runnable) => {
				submittedCount.incrementAndGet()
				workerExec.execute(task)
			}

			val msg1 = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](1, 2, 3))), Array(0.toByte))
			val msg2 = encodeFrames(List(Array[Byte](1, 0, 4)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ {
				val out = new ByteArrayOutputStream()
				out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
				VLQ.encodeUnsignedLong(4L, b => out.write(b & 0xff))
				out.write(4); out.write(Array[Byte](10, 20, 30, 40)); out.write(0)
				out.write(Transmitter.SUBSTREAM_END_TAG)
				out.toByteArray
			}
			val msg3 = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](9, 8))), Array(0.toByte))

			// Deliver all 3 messages in the first socket read so msg2 and msg3 sit buffered in writeEndBuffer.
			val channel = new ScriptedReadSocketChannel(List(msg1 ++ msg2 ++ msg3))
			val (_, _, _, context) = createContext(channel)
			val callerThread = Thread.currentThread()
			val deserThreads = new ArrayBuffer[Thread]()
			val allocThreads = new ArrayBuffer[Thread]()
			val sinkWriteThreads = new ArrayBuffer[Thread]()
			val sinkSealThreads = new ArrayBuffer[Thread]()

			val spyAllocator: ByteSink.Allocator = expectedSize => {
				allocThreads += Thread.currentThread()
				val delegate = new SpySink(expectedSize)
				new ByteSink {
					override def byteSource: ByteSource = delegate.byteSource
					override def expectedSize: Long = delegate.expectedSize
					override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int = {
						sinkWriteThreads += Thread.currentThread()
						delegate.write(src, attachment, handler)
					}
					override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
						sinkSealThreads += Thread.currentThread()
						delegate.seal(attachment, handler)
					}
					override def discard(): Unit = delegate.discard()
				}
			}

			val trackingDeser: Deserializer[WireFrameMessage] = (reader: Deserializer.Reader) => {
				deserThreads += Thread.currentThread()
				summon[Deserializer[WireFrameMessage]].deserialize(reader)
			}

			val receiver = new Receiver(
				channel,
				context,
				capacityOfBufferInRing = 512,
				ringMaxLength = RingLength(8),
				byteSinkAllocator = spyAllocator,
				pipelinedContinuationExecutor = Maybe.some(recordingExec)
			)

			// 1. Idle call runs channel.read directly on caller thread with 0 executor submissions.
			var out1: WireFrameMessage | Fault | Null = null
			receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { o =>
				out1 = o
			}(using trackingDeser)
			assertEquals(submittedCount.get(), 0)
			assertEquals(deserThreads.head, callerThread)
			assert(out1.isInstanceOf[WireFrameMessage])

			// 2. Pipelined msg2 (in writeEndBuffer) must dispatch onto workerExec without touching callerThread.
			val latch2 = new CountDownLatch(1)
			val out2 = new AtomicReference[WireFrameMessage | Fault | Null](null)
			receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) =>
				out2.set(o)
				latch2.countDown()
			}(using trackingDeser)
			assert(latch2.await(5, TimeUnit.SECONDS))
			assertEquals(submittedCount.get(), 1)
			assertEquals(deserThreads(1).getName, "receiver-pipelined-worker")
			assert(allocThreads.forall(_.getName == "receiver-pipelined-worker"))
			assert(sinkWriteThreads.forall(_.getName == "receiver-pipelined-worker"))
			assert(sinkSealThreads.forall(_.getName == "receiver-pipelined-worker"))
			assert(out2.get().isInstanceOf[WireFrameMessage])

			// 3. Pipelined msg3 (also in writeEndBuffer) also dispatches onto workerExec.
			val latch3 = new CountDownLatch(1)
			val out3 = new AtomicReference[WireFrameMessage | Fault | Null](null)
			receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { o =>
				out3.set(o)
				latch3.countDown()
			}(using trackingDeser)
			assert(latch3.await(5, TimeUnit.SECONDS))
			assertEquals(submittedCount.get(), 2)
			assertEquals(deserThreads(2).getName, "receiver-pipelined-worker")
			assert(out3.get().isInstanceOf[WireFrameMessage])
		} finally {
			workerExec.shutdownNow()
		}
	}

	test("pipelinedContinuationExecutor offloads streamTransferLeftover continuations and handles RejectedExecutionException") {
		val workerExec = Executors.newSingleThreadExecutor { runnable =>
			val t = new Thread(runnable, "receiver-leftover-worker")
			t.setDaemon(true)
			t
		}
		try {
			// Stream payload larger than circular buffer so msg1 spills into streamTransferBuffer and leaves msg2 in streamTransferLeftover.
			val streamPayload = Array.tabulate[Byte](120)(i => (i & 0x7f).toByte)
			val msg1 = encodeFrames(List(Array[Byte](1, 0, streamPayload.length.toByte)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ {
				val out = new ByteArrayOutputStream()
				out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
				VLQ.encodeUnsignedLong(streamPayload.length.toLong, b => out.write(b & 0xff))
				out.write(encodeVlqUnsignedInt(streamPayload.length))
				out.write(streamPayload)
				out.write(0)
				out.write(Transmitter.SUBSTREAM_END_TAG)
				out.toByteArray
			}
			val msg2 = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](42, 43))), Array(0.toByte))
			val msg3 = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](99))), Array(0.toByte))

			val channel = new ScriptedReadSocketChannel(List(msg1 ++ msg2 ++ msg3))
			val (_, _, _, context) = createContext(channel)
			val callerThread = Thread.currentThread()
			val deserThreadRef = new AtomicReference[Thread]()
			val trackingDeser: Deserializer[WireFrameMessage] = (reader: Deserializer.Reader) => {
				deserThreadRef.set(Thread.currentThread())
				summon[Deserializer[WireFrameMessage]].deserialize(reader)
			}

			val rejectFlag = new AtomicBoolean(false)
			val toggleExec: Executor = (task: Runnable) => {
				if rejectFlag.get() then throw new RejectedExecutionException("simulated shutdown")
				workerExec.execute(task)
			}

			val receiver = new Receiver(
				channel,
				context,
				capacityOfBufferInRing = 32,
				ringMaxLength = RingLength(8),
				streamTransferBufferCapacity = 512,
				pipelinedContinuationExecutor = Maybe.some(toggleExec)
			)

			var out1: WireFrameMessage | Fault | Null = null
			receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) => out1 = o }
			assert(out1.isInstanceOf[WireFrameMessage])

			// msg2 sits in streamTransferLeftover and must run on workerExec.
			val latch2 = new CountDownLatch(1)
			val out2 = new AtomicReference[WireFrameMessage | Fault | Null](null)
			receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { o =>
				out2.set(o)
				latch2.countDown()
			}(using trackingDeser)
			assert(latch2.await(5, TimeUnit.SECONDS))
			assert(deserThreadRef.get() ne callerThread)
			assertEquals(deserThreadRef.get().getName, "receiver-leftover-worker")
			assert(out2.get().isInstanceOf[WireFrameMessage])

			// RejectedExecutionException on msg3 must deliver ReceptionFailure without running Deserializer or closing channel inline.
			rejectFlag.set(true)
			deserThreadRef.set(null)
			var out3: WireFrameMessage | Fault | Null = null
			receiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { o => out3 = o }(using trackingDeser)
			assert(out3.isInstanceOf[Receiver.ReceptionFailure])
			assertEquals(deserThreadRef.get(), null)
			assertEquals(channel.closeInvocationCount.get(), 0)
		} finally {
			workerExec.shutdownNow()
		}
	}

	test("Receiver skips 5000 consecutive pipelined TAINTED and streamAbortedByPeer packages in O(1) stack depth") {
		val taintedPkg = encodeFrames(List(Array[Byte](0, 1, 0x7f)), Transmitter.CORRUPTED_PACKAGE_SENTINEL_ENCODED)
		val validPayload = Array[Byte](11, 22, 33)
		val validPkg = encodeFrames(List(encodePlainPayloadControlBytes(validPayload)), Array(0.toByte))

		// 1. 5,000 consecutive TAINTED frames followed by a valid message.
		val taintedBurstOut = new ByteArrayOutputStream()
		for _ <- 1 to 5000 do taintedBurstOut.write(taintedPkg)
		taintedBurstOut.write(validPkg)
		val taintedChannel = new ScriptedReadSocketChannel(List(taintedBurstOut.toByteArray))
		val (_, _, _, taintedCtx) = createContext(taintedChannel)
		val taintedRx = new Receiver(taintedChannel, taintedCtx, capacityOfBufferInRing = 64, ringMaxLength = RingLength(4))
		var taintedOut: WireFrameMessage | Fault | Null = null
		taintedRx.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { o => taintedOut = o }
		taintedOut match {
			case m: WireFrameMessage => assert(util.Arrays.equals(m.payload, validPayload))
			case other => fail(s"Expected valid message after 5000 TAINTED skips, got $other")
		}

		// 2. 5,000 consecutive streamAbortedByPeer frames (alternating SUBSTREAM_ABORT_TAG and CORRUPTED_PACKAGE_SENTINEL) followed by a valid message.
		val abortPreHeaderPkg = encodeFrames(List(Array[Byte](1, 0, 2)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array(Transmitter.SUBSTREAM_ABORT_TAG)
		val abortMidChunkPkg = encodeFrames(List(Array[Byte](1, 0, 2)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ {
			val out = new ByteArrayOutputStream()
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(2L, b => out.write(b & 0xff))
			out.write(Transmitter.CORRUPTED_PACKAGE_SENTINEL_ENCODED)
			out.toByteArray
		}
		val abortBurstOut = new ByteArrayOutputStream()
		for idx <- 1 to 5000 do {
			if idx % 2 == 0 then abortBurstOut.write(abortPreHeaderPkg)
			else abortBurstOut.write(abortMidChunkPkg)
		}
		abortBurstOut.write(validPkg)
		val abortChannel = new ScriptedReadSocketChannel(List(abortBurstOut.toByteArray))
		val (_, _, _, abortCtx) = createContext(abortChannel)
		val abortRx = new Receiver(abortChannel, abortCtx, capacityOfBufferInRing = 64, ringMaxLength = RingLength(4))
		var abortOut: WireFrameMessage | Fault | Null = null
		abortRx.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { (o, _) => abortOut = o }
		abortOut match {
			case m: WireFrameMessage => assert(util.Arrays.equals(m.payload, validPayload))
			case other => fail(s"Expected valid message after 5000 streamAbortedByPeer skips, got $other")
		}
		assertEquals(abortChannel.closeInvocationCount.get(), 0)
	}

	test("Receiver awaits async ByteSink.seal in trampoline before delivery and rolls back sealed sinks on subsequent substream failure") {
		val pendingSeals = new ConcurrentLinkedQueue[(CompletionHandler[Void, Null], Null)]()
		val asyncSealWorker = Executors.newSingleThreadExecutor { r =>
			val t = new Thread(r, "async-seal-worker")
			t.setDaemon(true)
			t
		}
		try {
			val p1 = Array[Byte](1, 2, 3, 4)
			val msg1Wire = encodeFrames(List(Array[Byte](1, 0, 4)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ {
				val out = new ByteArrayOutputStream()
				out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
				VLQ.encodeUnsignedLong(4L, b => out.write(b & 0xff))
				out.write(4); out.write(p1); out.write(0)
				out.write(Transmitter.SUBSTREAM_END_TAG)
				out.toByteArray
			}

			val asyncAllocator: ByteSink.Allocator = (expectedSize: Long) => {
				val base = new SpySink(expectedSize)
				new ByteSink {
					override def byteSource: ByteSource = base.byteSource
					override def expectedSize: Long = base.expectedSize
					override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int =
						base.write(src, attachment, handler)
					override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
						base.sealedFlag.set(true)
						val h = handler.asInstanceOf[CompletionHandler[Void, Null]]
						pendingSeals.add((h, null))
						false
					}
					override def discard(): Unit = base.discard()
				}
			}

			val chan1 = new ScriptedReadSocketChannel(List(msg1Wire))
			val (_, _, _, ctx1) = createContext(chan1)
			val rx1 = new Receiver(chan1, ctx1, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), byteSinkAllocator = asyncAllocator)
			val outcomeRef = new AtomicReference[WireFrameMessage | Fault | Null](null)
			val done1 = new CountDownLatch(1)
			rx1.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { (o, _) =>
				outcomeRef.set(o)
				done1.countDown()
			}

			// Message must NOT be delivered until async ByteSink.seal handler completes.
			assertEquals(done1.getCount, 1L)
			assertEquals(pendingSeals.size(), 1)
			val (sealHandler, sealAtt) = pendingSeals.poll()
			asyncSealWorker.execute(() => sealHandler.completed(null, sealAtt))
			assert(done1.await(5, TimeUnit.SECONDS))
			outcomeRef.get() match {
				case m: WireFrameMessage =>
					assertEquals(readAllStreamBytes(m.trailingStream.get).toSeq, p1.toSeq)
				case other =>
					fail(s"Expected WireFrameMessage after async seal, got $other")
			}

			// Verify rollback: first substream seals asynchronously, second substream fails in seal -> BOTH sinks discarded.
			val discardedFlags = new ArrayBuffer[AtomicBoolean]()
			val failSecondSealFlag = new AtomicBoolean(false)
			val rollbackAlloc: ByteSink.Allocator = (expectedSize: Long) => {
				val base = new SpySink(expectedSize)
				discardedFlags += base.discarded
				val shouldFail = discardedFlags.size == 2
				new ByteSink {
					override def byteSource: ByteSource = base.byteSource
					override def expectedSize: Long = base.expectedSize
					override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int =
						base.write(src, attachment, handler)
					override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean = {
						val h = handler.asInstanceOf[CompletionHandler[Void, Any]]
						asyncSealWorker.execute { () =>
							if shouldFail then h.failed(new IOException("seal disk full"), attachment)
							else {
								base.sealedFlag.set(true)
								h.completed(null, attachment)
							}
						}
						false
					}
					override def discard(): Unit = base.discard()
				}
			}

			given Deserializer[(ByteSource, ByteSource)] = (reader: Deserializer.Reader) => {
				val s1 = ByteSourceReader.readByteSource(reader)
				val s2 = ByteSourceReader.readByteSource(reader)
				(s1, s2)
			}
			val msg2Wire = {
				val ctrl = new ByteArrayOutputStream()
				VLQ.encodeUnsignedLong(3L, b => ctrl.write(b & 0xff))
				VLQ.encodeUnsignedLong(3L, b => ctrl.write(b & 0xff))
				val out = new ByteArrayOutputStream()
				out.write(encodeFrames(List(ctrl.toByteArray), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
				for _ <- 1 to 2 do {
					out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
					VLQ.encodeUnsignedLong(3L, b => out.write(b & 0xff))
					out.write(3); out.write(Array[Byte](7, 8, 9)); out.write(0)
				}
				out.write(Transmitter.SUBSTREAM_END_TAG)
				out.toByteArray
			}
			val chan2 = new ScriptedReadSocketChannel(List(msg2Wire))
			val (_, _, _, ctx2) = createContext(chan2)
			val rx2 = new Receiver(chan2, ctx2, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), byteSinkAllocator = rollbackAlloc, blockingIoExecutor = (r: Runnable) => r.run())
			val done2 = new CountDownLatch(1)
			val out2 = new AtomicReference[(ByteSource, ByteSource) | Fault | Null](null)
			rx2.receiveWithResources[(ByteSource, ByteSource)](ProtocolVersion.OF_THIS_PROJECT) { (o, _) =>
				out2.set(o)
				done2.countDown()
			}
			assert(done2.await(5, TimeUnit.SECONDS))
			assert(out2.get().isInstanceOf[Receiver.ReceptionFailure])
			assertEquals(discardedFlags.size, 2)
			assert(discardedFlags.forall(_.get()), "Both sealed and failed sinks must be discarded on seal failure")
			assertEquals(chan2.closeInvocationCount.get(), 1)
		} finally {
			asyncSealWorker.shutdownNow()
		}
	}

	test("Receiver hoisted single-flight handler handles 5000 re-entrant receives, offloads fault closes, and translates watchdog Timeouts") {
		val singleMsg = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](1, 2, 3))), Array(0.toByte))
		val burst = new ByteArrayOutputStream()
		for _ <- 1 to 5000 do burst.write(singleMsg)
		val chan5000 = new ScriptedReadSocketChannel(List(burst.toByteArray))
		val (_, _, _, ctx5000) = createContext(chan5000)
		val rx5000 = new Receiver(chan5000, ctx5000, capacityOfBufferInRing = 512, ringMaxLength = RingLength(8))
		var receivedCount = 0
		def pumpNext(): Unit = {
			if receivedCount < 5000 then {
				rx5000.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) {
					case _: WireFrameMessage =>
						receivedCount += 1
						pumpNext()
					case other =>
						fail(s"Unexpected fault at count $receivedCount: $other")
				}
			}
		}
		pumpNext()
		assertEquals(receivedCount, 5000)

		// Verify clock tracking, pause == 0, fault close offload onto blockingIoExecutor, and TimeoutException translation.
		val clock = new CoarseClock()
		clock.advanceTick() // tick = 2
		val queuedCloses = new ConcurrentLinkedQueue[Runnable]()
		val gatedCloseExec: Executor = (r: Runnable) => queuedCloses.add(r)
		val pendingReadHandler = new AtomicReference[CompletionHandler[Integer, Any]]()
		val pendingReadAtt = new AtomicReference[Any]()
		val timeoutChan = new ScriptedReadSocketChannel(Nil) {
			override def read[A](destination: ByteBuffer, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Unit = {
				pendingReadAtt.set(attachment)
				pendingReadHandler.set(handler.asInstanceOf[CompletionHandler[Integer, Any]])
			}
		}
		val (_, _, _, toCtx) = createContext(timeoutChan)
		val monitor = new ChannelIoWatchdogMonitor(clock)
		val toRx = new Receiver(timeoutChan, toCtx, blockingIoExecutor = gatedCloseExec, socketReadObserver = monitor)
		assertEquals(monitor.activeReadStartTick, 0L)

		var faultOutcome: WireFrameMessage | Fault | Null = null
		toRx.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { o => faultOutcome = o }
		assertEquals(monitor.activeReadStartTick, 2L)

		val expectedTimeout = new TimeoutException("watchdog read timeout")
		monitor.markTimedOut(expectedTimeout)
		pendingReadHandler.get().failed(new AsynchronousCloseException(), pendingReadAtt.get())
		assertEquals(monitor.activeReadStartTick, 0L)
		faultOutcome match {
			case ReceptionFailure(_, _, _, exc) => assertEquals(exc, expectedTimeout)
			case other => fail(s"Expected ReceptionFailure wrapping TimeoutException, got $other")
		}

		// Also verify -1 EOF translation via externalReadTerminationCause when a locally closed socket signals EOF instead of an exception.
		var eofFaultOutcome: WireFrameMessage | Fault | Null = null
		toRx.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { o => eofFaultOutcome = o }
		assertEquals(monitor.activeReadStartTick, 2L)
		pendingReadHandler.get().completed(Integer.valueOf(-1), pendingReadAtt.get().asInstanceOf[ByteBuffer])
		assertEquals(monitor.activeReadStartTick, 0L)
		eofFaultOutcome match {
			case ReceptionFailure(_, _, _, exc) => assertEquals(exc, expectedTimeout)
			case other => fail(s"Expected ReceptionFailure wrapping TimeoutException on watchdog EOF, got $other")
		}

		// Verify framing scan fault offloads channel.close() onto blockingIoExecutor (never caller thread).
		val badVarint = new Array[Byte](10)
		java.util.Arrays.fill(badVarint, 0x80.toByte)
		val faultCloseChan = new ScriptedReadSocketChannel(List(badVarint))
		val (_, _, _, fcCtx) = createContext(faultCloseChan)
		val fcRx = new Receiver(faultCloseChan, fcCtx, blockingIoExecutor = gatedCloseExec)
		var fcOut: WireFrameMessage | Fault | Null = null
		fcRx.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { o => fcOut = o }
		assert(fcOut.isInstanceOf[Receiver.ReceptionFailure])
		assertEquals(faultCloseChan.closeInvocationCount.get(), 0, "Fault-path channel.close() must offload onto blockingIoExecutor")
		assertEquals(queuedCloses.size(), 1)
		queuedCloses.poll().run()
		assertEquals(faultCloseChan.closeInvocationCount.get(), 1)
	}

	test("plain receive fails fast with UnexpectedStagedResourceException before allocating ByteSink for FixedSink and DynamicBundle") {
		// 1. FixedSink case (stageOutOfLineByteSource with size > 0)
		val fixedWire = encodeFrames(List(Array[Byte](1, 0, 10)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array.fill[Byte](16)(1.toByte)
		val fixedChannel = new ScriptedReadSocketChannel(List(fixedWire))
		val (_, _, _, fixedContext) = createContext(fixedChannel)
		val fixedAllocCount = new AtomicInteger(0)
		val countingAllocator: ByteSink.Allocator = expectedSize => {
			fixedAllocCount.incrementAndGet()
			new SpySink(expectedSize)
		}
		val fixedReceiver = new Receiver(fixedChannel, fixedContext, capacityOfBufferInRing = 256, ringMaxLength = RingLength(8), byteSinkAllocator = countingAllocator, blockingIoExecutor = (r: Runnable) => r.run())

		var fixedOutcome: WireFrameMessage | Fault | Null = null
		fixedReceiver.receive[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			fixedOutcome = outcome
		}
		fixedOutcome match {
			case Receiver.DeserializationProblem(exc: Receiver.UnexpectedStagedResourceException) =>
				assert(exc.getMessage.contains("receiveWithResources"))
			case other =>
				fail(s"Expected DeserializationProblem(UnexpectedStagedResourceException), got $other")
		}
		assertEquals(fixedAllocCount.get(), 0)
		assertEquals(fixedChannel.closeInvocationCount.get(), 1)

		// 2. DynamicBundle case (stageDeferredByteSources with count > 0)
		val deferredControl = Array[Byte](0, 0, 0, 1) ++ encodeVlqUnsignedInt(2)
		val deferredWire = encodeFrames(List(deferredControl), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED) ++ Array.fill[Byte](16)(2.toByte)
		val deferredChannel = new ScriptedReadSocketChannel(List(deferredWire))
		val (_, _, _, deferredContext) = createContext(deferredChannel)
		val deferredAllocCount = new AtomicInteger(0)
		val deferredReceiver = new Receiver(
			deferredChannel,
			deferredContext,
			capacityOfBufferInRing = 256,
			ringMaxLength = RingLength(8),
			byteSinkAllocator = expectedSize => {
				deferredAllocCount.incrementAndGet()
				new SpySink(expectedSize)
			},
			blockingIoExecutor = (r: Runnable) => r.run()
		)

		var deferredOutcome: WireDeferredMessage | Fault | Null = null
		deferredReceiver.receive[WireDeferredMessage](ProtocolVersion.OF_THIS_PROJECT, 1L, TimeUnit.SECONDS) { outcome =>
			deferredOutcome = outcome
		}
		deferredOutcome match {
			case Receiver.DeserializationProblem(_: Receiver.UnexpectedStagedResourceException) => ()
			case other => fail(s"Expected DeserializationProblem(UnexpectedStagedResourceException), got $other")
		}
		assertEquals(deferredAllocCount.get(), 0)
		assertEquals(deferredChannel.closeInvocationCount.get(), 1)
	}

	test("receiveWithResources delivers StagedResources.Empty for non-streaming and Fault outcomes, and closes staged sources idempotently") {
		val closedCounts = new ArrayBuffer[AtomicInteger]()
		val trackingAllocator: ByteSink.Allocator = expectedSize => {
			val closeCounter = new AtomicInteger(0)
			closedCounts += closeCounter
			val delegate = new SpySink(expectedSize)
			new ByteSink {
				override def expectedSize: Long = delegate.expectedSize
				override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int =
					delegate.write(src, attachment, handler)
				override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean =
					delegate.seal(attachment, handler)
				override def discard(): Unit = delegate.discard()
				override val byteSource: ByteSource = new ByteSource {
					override val size: Long = delegate.byteSource.size
					override def openAsyncReader(): ByteSource.AsyncReader = delegate.byteSource.openAsyncReader()
					override def openChannel() = delegate.byteSource.openChannel()
					override def transferTo(target: java.nio.channels.WritableByteChannel): Long = delegate.byteSource.transferTo(target)
					override def close(): Unit = closeCounter.incrementAndGet()
				}
			}
		}

		def encodeSingleStreamMsg(payload: Array[Byte]): Array[Byte] = {
			val out = new ByteArrayOutputStream()
			out.write(encodeFrames(List(Array[Byte](1, 0, payload.length.toByte)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(payload.length.toLong, b => out.write(b & 0xff))
			out.write(payload.length)
			out.write(payload)
			out.write(0)
			out.write(Transmitter.SUBSTREAM_END_TAG)
			out.toByteArray
		}

		val plainMsg = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](1, 2, 3))), Array(0.toByte))
		val streamMsg = encodeSingleStreamMsg(Array[Byte](10, 20, 30, 40))
		val followUpPlain = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](7, 8))), Array(0.toByte))

		val channel = new ScriptedReadSocketChannel(List(plainMsg ++ streamMsg ++ followUpPlain))
		val (_, _, _, context) = createContext(channel)
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = 512, ringMaxLength = RingLength(8), byteSinkAllocator = trackingAllocator)

		var out1: WireFrameMessage | Fault | Null = null
		var res1: Receiver.StagedResources = Receiver.StagedResources.Empty
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { (o, r) =>
			out1 = o
			res1 = r
		}
		assert(out1.isInstanceOf[WireFrameMessage])
		assert(res1.isEmpty)

		var out2: WireFrameMessage | Fault | Null = null
		var res2: Receiver.StagedResources = Receiver.StagedResources.Empty
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { (o, r) =>
			out2 = o
			res2 = r
		}
		assert(out2.isInstanceOf[WireFrameMessage])
		assert(res2.nonEmpty)
		assertEquals(closedCounts.size, 1)
		assertEquals(closedCounts.head.get(), 0)
		res2.closeQuietly()
		res2.closeQuietly()
		assertEquals(closedCounts.head.get(), 2)

		var out3: WireFrameMessage | Fault | Null = null
		var res3: Receiver.StagedResources = Receiver.StagedResources.Empty
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { (o, r) =>
			out3 = o
			res3 = r
		}
		assert(out3.isInstanceOf[WireFrameMessage])
		assert(res3.isEmpty)

		// EOF fault after pipelined stream delivers StagedResources.Empty.
		var out4: WireFrameMessage | Fault | Null = null
		var res4: Receiver.StagedResources = res2
		receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) { (o, r) =>
			out4 = o
			res4 = r
		}
		assert(out4.isInstanceOf[Receiver.ChannelClosedByPeer])
		assert(res4.isEmpty)
	}

	test("receiveWithResources isolates StagedResources across re-entrant trampoline iterations") {
		val closedCounts = new ArrayBuffer[AtomicInteger]()
		val trackingAllocator: ByteSink.Allocator = expectedSize => {
			val closeCounter = new AtomicInteger(0)
			closedCounts += closeCounter
			val delegate = new SpySink(expectedSize)
			new ByteSink {
				override def expectedSize: Long = delegate.expectedSize
				override def write[A](src: ByteBuffer, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Int =
					delegate.write(src, attachment, handler)
				override def seal[A](attachment: A, handler: CompletionHandler[Void, ? >: A]): Boolean =
					delegate.seal(attachment, handler)
				override def discard(): Unit = delegate.discard()
				override val byteSource: ByteSource = new ByteSource {
					override val size: Long = delegate.byteSource.size
					override def openAsyncReader(): ByteSource.AsyncReader = delegate.byteSource.openAsyncReader()
					override def openChannel() = delegate.byteSource.openChannel()
					override def transferTo(target: java.nio.channels.WritableByteChannel): Long = delegate.byteSource.transferTo(target)
					override def close(): Unit = closeCounter.incrementAndGet()
				}
			}
		}

		def encodeSingleStreamMsg(payload: Array[Byte]): Array[Byte] = {
			val out = new ByteArrayOutputStream()
			out.write(encodeFrames(List(Array[Byte](1, 0, payload.length.toByte)), Transmitter.STREAM_FOLLOWS_SENTINEL_ENCODED))
			out.write(Transmitter.SUBSTREAM_BEGIN_TAG)
			VLQ.encodeUnsignedLong(payload.length.toLong, b => out.write(b & 0xff))
			out.write(payload.length)
			out.write(payload)
			out.write(0)
			out.write(Transmitter.SUBSTREAM_END_TAG)
			out.toByteArray
		}

		val msg1 = encodeSingleStreamMsg(Array[Byte](1, 2, 3))
		val msg2 = encodeFrames(List(encodePlainPayloadControlBytes(Array[Byte](9))), Array(0.toByte))
		val msg3 = encodeSingleStreamMsg(Array[Byte](4, 5, 6, 7))
		val channel = new ScriptedReadSocketChannel(List(msg1 ++ msg2 ++ msg3))
		val (_, _, _, context) = createContext(channel)
		val receiver = new Receiver(channel, context, capacityOfBufferInRing = 512, ringMaxLength = RingLength(8), byteSinkAllocator = trackingAllocator)

		val capturedResources = new ArrayBuffer[Receiver.StagedResources]()
		def pumpThree(): Unit = {
			if capturedResources.size < 3 then {
				receiver.receiveWithResources[WireFrameMessage](ProtocolVersion.OF_THIS_PROJECT) {
					case (_: WireFrameMessage, stagedResources) =>
						capturedResources += stagedResources
						pumpThree()
					case (other, _) =>
						fail(s"Unexpected fault: $other")
				}
			}
		}
		pumpThree()

		assertEquals(capturedResources.size, 3)
		assertEquals(closedCounts.size, 2)
		assert(capturedResources(0).nonEmpty)
		assert(capturedResources(1).isEmpty)
		assert(capturedResources(2).nonEmpty)

		capturedResources(0).closeQuietly()
		assertEquals(closedCounts(0).get(), 1)
		assertEquals(closedCounts(1).get(), 0)
	}

	test("Receiver constructor rejects aggregate buffer capacity exceeding Int.MaxValue") {
		intercept[IllegalArgumentException] {
			new Receiver(null, null, capacityOfBufferInRing = 1024 * 1024, ringMaxLength = RingLength(3000))
		}
	}
}