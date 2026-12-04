package readren.nexus
package cluster
package channel

import cluster.channel.Receiver.*
import cluster.misc.LoggingTools.*
import cluster.misc.{DualEndedCircularStorage, RingLength, VLQ}
import cluster.serialization.{AllocationLimits, ByteSourceReader, Deserializer, InlineStagedByteSourceReader, ProtocolVersion, RecyclableObjectBuffer}
import cluster.service.ChannelId
import cluster.service.Protocol.ContactAddress

import readren.common.{BlockingIoExecutor, ByteSink, ByteSource, Maybe}
import scribe.LogFeature

import java.net.SocketAddress
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousSocketChannel, CompletionHandler}
import java.util as util
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{Executor, TimeUnit}
import scala.compiletime.asMatchable
import scala.concurrent.{Future, Promise}
import scala.util.control.NonFatal

object Receiver {
	/** Maximum byte length of a single-frame VLQ header reserved at the tail of each circular storage buffer. */
	inline val FRAME_HEADER_MAX_SIZE = VLQ.INT_MAX_LENGTH

	/** Default buffer capacity (8 KiB) for each direct circular storage buffer. */
	inline val DEFAULT_CAPACITY_FOR_BUFFERS_IN_RING = 8192
	/** Default maximum number of buffers in the [[DualEndedCircularStorage]]. */
	val DEFAULT_RING_MAX_LENGTH: RingLength = RingLength(128)
	/** Default minimum number of buffers retained in each [[cluster.misc.DualEndedCircularStorage]] on idle reception. */
	val DEFAULT_RING_MIN_LENGTH_ON_IDLE: RingLength = RingLength(2)

	/** Default capacity (64 KiB) for the direct streaming transfer buffer. */
	inline val DEFAULT_STREAM_TRANSFER_BUFFER_CAPACITY = 65536

	/** Computes the maximum payload bytes guaranteed to fit in a single-frame package received into a [[Receiver]] ring (for example from [[PipelinedTransmitter]] or [[Transmitter]]), accounting for per-buffer `buffersInitialLimit` headroom plus the single frame header and terminal sentinel (with at least 1 sentinel byte preceding `buffersInitialLimit`).
	 * @param ringMaxLength the maximum number of buffers in the [[DualEndedCircularStorage]] ring.
	 * @param capacityOfBufferInRing the byte capacity of each buffer in the ring.
	 * @return the guaranteed single-frame payload byte capacity. */
	inline def maxSingleFramePackagePayloadBytes(ringMaxLength: RingLength, capacityOfBufferInRing: Int): Int = {
		ringMaxLength * (capacityOfBufferInRing - (FRAME_HEADER_MAX_SIZE - 1)) - (FRAME_HEADER_MAX_SIZE + 1)
	}

	/** Maximum single-frame package payload bytes guaranteed under [[DEFAULT_RING_MAX_LENGTH]] and [[DEFAULT_CAPACITY_FOR_BUFFERS_IN_RING]]. */
	val DEFAULT_MAX_SINGLE_FRAME_PACKAGE_PAYLOAD_BYTES: Int = maxSingleFramePackagePayloadBytes(DEFAULT_RING_MAX_LENGTH, DEFAULT_CAPACITY_FOR_BUFFERS_IN_RING)

	/** Lazy handle for deferred [[Receiver]] message reception. */
	type Lazy[A <: Matchable] = misc.Lazy[A, Fault]

	/** Base type for reception failure outcomes delivered by [[Receiver]]. */
	sealed trait Fault {
		/** Generates diagnostic features for structured logging of this fault. */
		def logFeatures: Seq[LogFeature] = List(this.toString)

		/** Combines an explanatory message with this fault's log features for logging output.
		 * @param message An explanatory description of the error context.
		 * @return A sequence of [[scribe.LogFeature]] entries including the message and fault details. */
		def scribeContent(message: String): Seq[LogFeature] = message +: logFeatures
	}

	/** Indicates that the remote peer closed the connection gracefully while `missingBytesAccordingToLastFrame` of an in-flight frame were still expected (or `0` at a package boundary). */
	case class ChannelClosedByPeer(missingBytesAccordingToLastFrame: Int) extends Fault

	/** Indicates a structural mismatch between framing headers/trailing-stream tags and what the [[cluster.serialization.Deserializer]] expected. */
	case class DeserializerAndFrameMismatch(origin: LengthMismatchException) extends Fault

	/** Indicates that the [[cluster.serialization.Deserializer]] left `remainingBytes` unread before the package terminator. */
	case class TheDeserializerHasNotConsumedTheWholePackage(remainingBytes: Int, deserializerResult: Any) extends Fault

	/** Indicates that the [[cluster.serialization.Deserializer]] failed with an exception while reading the package payload. */
	case class DeserializationProblem(problem: Throwable) extends Fault {
		override def logFeatures: Seq[LogFeature] = List(this.toString, problem)
	}

	/** Diagnostic reception failure caused by an underlying socket, timeout, or executor I/O exception. */
	case class ReceptionFailure(myAddress: ContactAddress, peerContactAddress: Maybe[ContactAddress], channelId: ChannelId, cause: Throwable) extends Fault {
		override def logFeatures: Seq[LogFeature] = List(this.toString, cause)
	}

	/** The [[Deserializer]] expected more bytes than contained in the received package (a sequence of frames finalized with an empty frame). */
	class LengthMismatchException(message: String = "Unexpected end of package") extends RuntimeException(message)

	/** The received bytes are less than the package size. A package is a sequence of frames finalized with an empty one. */
	class UnexpectedBufferEnd extends RuntimeException("The buffer was consumed before the package end.")

	/** Exception thrown when a message requiring out-of-line [[readren.common.ByteSource]] staging is received by a [[Receiver.receive]] or [[Receiver.receiveWithAttachment]] callback that does not accept [[StagedResources]]. */
	final class UnexpectedStagedResourceException(position: Int)
		extends Deserializer.DeserializationException(
			position,
			"Received a message requiring out-of-line ByteSource staging on a Receiver.receive call that does not accept StagedResources; use receiveWithResources or receiveWithAttachmentAndResources."
		)

	/** Immutable, zero-overhead handle owning all [[readren.common.ByteSource]] instances staged by [[Receiver]] for a single delivered message. */
	opaque type StagedResources = IArray[ByteSource]

	/** Companion object providing [[StagedResources.Empty]], internal sink-draining construction, and disposal extensions for [[StagedResources]]. */
	object StagedResources {
		/** Zero-allocation empty instance used for non-streaming messages and [[Receiver.Fault]] outcomes. */
		val Empty: StagedResources = IArray.empty[ByteSource]

		/** Drains `completedByteSinks` into an immutable [[StagedResources]] snapshot, returning [[Empty]] without allocation when no sinks were staged. */
		private[channel] def fromCompletedSinks(completedByteSinks: util.ArrayDeque[ByteSink]): StagedResources = {
			val count = completedByteSinks.size()
			if count == 0 then Empty
			else {
				val sources = new Array[ByteSource](count)
				var index = 0
				while !completedByteSinks.isEmpty do {
					sources(index) = completedByteSinks.poll().byteSource
					index += 1
				}
				IArray.unsafeFromArray(sources)
			}
		}

		extension (self: StagedResources) {
			/** Returns `true` when no out-of-line [[readren.common.ByteSource]] resources were staged for this message. */
			inline def isEmpty: Boolean = self.length == 0

			/** Returns `true` when at least one out-of-line [[readren.common.ByteSource]] resource was staged for this message. */
			inline def nonEmpty: Boolean = self.length > 0

			/** Quietly closes every staged [[readren.common.ByteSource]] without blocking or propagating non-fatal exceptions.\
			 * Safe to invoke from any thread and safe to invoke repeatedly because [[readren.common.ByteSource.close]] is idempotent and thread-safe. */
			def closeQuietly(): Unit = {
				var index = 0
				while index < self.length do {
					try self(index).close() catch { case NonFatal(_) => () }
					index += 1
				}
			}
		}
	}

	/** Exception thrown when an incoming control package exceeds the receiver's configured circular storage capacity. */
	class RingLengthExceededException(message: String) extends Exception(message)

	private enum SentinelFound derives CanEqual {
		case NONE, SPLIT, UNTAINTED, TAINTED, STREAM_FOLLOWS
	}

	/** Expectation queued during control package deserialization describing either a pre-sized single [[readren.common.ByteSink]] or a deferred array of dynamically discovered substreams. */
	private sealed trait PendingSubstreamExpectation

	/** Fixed expectation wrapping a pre-sized [[readren.common.ByteSink]] allocated eagerly by `stageOutOfLineByteSource`. */
	private final case class FixedSink(sink: ByteSink) extends PendingSubstreamExpectation

	/** Deferred expectation populated progressively during trailing stream reception by `bindNextSubstreamSink`. */
	private final class DynamicBundle(val target: Array[ByteSource]) extends PendingSubstreamExpectation {
		var nextIndex: Int = 0
	}

	private inline val SUBSTREAM_PARSE_BOUNDARY_TAG = 0
	private inline val SUBSTREAM_PARSE_DECLARED_SIZE = 1
	private inline val SUBSTREAM_PARSE_CHUNK_HEADER = 2
	private inline val SUBSTREAM_INGEST_CHUNK_PAYLOAD = 3

	private inline val FRAMING_NONE = 0
	private inline val FRAMING_START_PACKAGE = 1
	private inline val FRAMING_BUFFER_RECEIVED = 2
	private inline val FRAMING_READ_FAILED = 3

	trait Context {
		/** The local contact address representing this node. */
		def myAddress: ContactAddress

		/** The optional contact address representing the remote peer, or [[readren.common.Maybe.empty]] if unknown. */
		def oPeerAddress: Maybe[ContactAddress]

		/** The unique identifier of the communication channel. */
		def channelId: ChannelId

		/** Formats the peer address as a human-readable string for diagnostic logs. */
		def showPeerAddress: String = oPeerAddress.fold("not-accesible")(_.toString)
	}
}

/** A capability for receiving messages over an [[java.nio.channels.AsynchronousSocketChannel]].\
 *
 * Upholds both the "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads" invariants:
 *  - When [[pipelinedContinuationExecutor]] is defined, pipelined continuations that find unconsumed bytes already buffered in circular storage or [[streamTransferLeftover]] are dispatched off the caller thread (such as a `sequencer`) onto [[pipelinedContinuationExecutor]], while non-pipelined idle calls invoke [[java.nio.channels.AsynchronousSocketChannel.read]] directly with zero extra thread hops.
 *  - All fatal fault-path `channel.close()` calls are offloaded onto [[blockingIoExecutor]] so NIO.2 socket completion threads never block closing sockets.
 *  - Reports physical socket read lifecycle events to a connection-scoped [[socketReadObserver]] (such as [[ChannelIoWatchdogMonitor]]), allowing steady-state callers to pass `timeout = 0L` without allocating per-read OpenJDK timers or coupling [[Receiver]] to [[CoarseClock]].
 *  - Hoists framing and trailing-stream completion handlers to class-level reusable single-flight fields to avoid per-message heap allocations.
 *
 * Note: The underlying [[java.nio.channels.AsynchronousSocketChannel]] is not thread-safe and supports only one reception at a time. Concurrent attempts to receive messages will result in undefined behavior.
 *
 * Vocabulary: A "package" is a sequence of frames followed by a sentinel.
 *
 * @param channel The channel that connects the peer with us.
 * @param context Diagnostic addressing context for local and peer endpoints.
 * @param capacityOfBufferInRing The capacity of each buffer of the [[misc.DualEndedCircularStorage]].
 * @param ringMaxLength The maximum number of buffers allowed in [[misc.DualEndedCircularStorage]].
 * @param ringMinLengthOnIdle The minimum number of buffers retained when circular storage is pruned during idle transitions.
 * @param allocationLimits The security bounds governing maximum permissible allocations during deserialization.
 * @param byteSinkAllocator Allocator responsible for provisioning [[readren.common.ByteSink]] instances for out-of-line streams.
 * @param streamTransferBufferCapacity The capacity of the direct buffer used to transfer streaming chunks.
 * @param pipelinedContinuationExecutor Optional [[Executor]] onto which buffered/pipelined reception continuations are dispatched off the caller thread; when [[Maybe.empty]], buffered continuations run inline on the calling thread.
 * @param blockingIoExecutor [[Executor]] onto which fault-path socket closures are offloaded (defaults to [[BlockingIoExecutor.Default]]).
 * @param socketReadObserver Connection-scoped observer notified of physical socket read lifecycle events for external coarse watchdog monitoring (defaults to [[SocketReadObserver.NoOp]]). */
class Receiver(
	channel: AsynchronousSocketChannel,
	context: Context,
	capacityOfBufferInRing: Int = Receiver.DEFAULT_CAPACITY_FOR_BUFFERS_IN_RING,
	val ringMaxLength: RingLength = DEFAULT_RING_MAX_LENGTH,
	val ringMinLengthOnIdle: RingLength = DEFAULT_RING_MIN_LENGTH_ON_IDLE,
	val allocationLimits: AllocationLimits = AllocationLimits.Default,
	val byteSinkAllocator: ByteSink.Allocator = ByteSink.DefaultAllocator,
	val streamTransferBufferCapacity: Int = Receiver.DEFAULT_STREAM_TRANSFER_BUFFER_CAPACITY,
	val pipelinedContinuationExecutor: Maybe[Executor] = Maybe.empty,
	val blockingIoExecutor: Executor = BlockingIoExecutor.Default,
	val socketReadObserver: SocketReadObserver = SocketReadObserver.NoOp
) {
	private val buffersInitialLimit = capacityOfBufferInRing - FRAME_HEADER_MAX_SIZE + 1
	require(streamTransferBufferCapacity > 0, s"streamTransferBufferCapacity must be positive, got $streamTransferBufferCapacity")
	private val streamTransferBuffer: ByteBuffer = ByteBuffer.allocateDirect(streamTransferBufferCapacity)
	/** @note Concurrency invariant: Reusable queue safely shared across inbound message receptions because Receiver enforces single-flight message processing per socket channel. */
	private val pendingSubstreams: util.ArrayDeque[PendingSubstreamExpectation] = new util.ArrayDeque[PendingSubstreamExpectation]()
	/** Staging sinks that have already been filled and polled from [[pendingSubstreams]] during the active message's trailing stream, retained until the message completes so they can be discarded if a subsequent stream in the same package aborts or faults. */
	private val completedByteSinks: util.ArrayDeque[ByteSink] = new util.ArrayDeque[ByteSink]()

	/** Discards all unconsumed staging sinks queued in [[pendingSubstreams]] on abort or framing failure. */
	private def discardPendingSubstreams(): Unit = {
		while !pendingSubstreams.isEmpty do {
			pendingSubstreams.poll() match {
				case FixedSink(sink) =>
					try sink.discard() catch { case NonFatal(_) => () }
				case _: DynamicBundle => ()
			}
		}
	}

	assert(capacityOfBufferInRing > FRAME_HEADER_MAX_SIZE)
	require(ringMaxLength.toLong * capacityOfBufferInRing.toLong <= Int.MaxValue, s"Aggregate circular buffer capacity (${ringMaxLength.toLong * capacityOfBufferInRing.toLong} bytes) exceeds Int.MaxValue")
	private val totalBufferCapacity: Int = ringMaxLength * capacityOfBufferInRing
	private val circularStorage: DualEndedCircularStorage[ByteBuffer] = new DualEndedCircularStorage[ByteBuffer](() => ByteBuffer.allocateDirect(capacityOfBufferInRing), ringMaxLength)

	/** The total number of buffers currently allocated in circular storage. */
	def ringLength: RingLength = circularStorage.ringLength
	private val deduplicationBuffer: RecyclableObjectBuffer = new RecyclableObjectBuffer()

	/** Isolated staging buffer holding pipelined bytes that arrived in [[streamTransferBuffer]] past the terminal chunk sentinel of a trailing stream.
	 * Pipelined TCP streams may pack the beginning of subsequent messages into the same socket read that delivers the stream's final chunk sentinel. Slicing or retaining these leftover bytes in [[streamTransferBuffer]] directly is unsafe because if the subsequent message also contains a trailing stream, [[streamTransferBuffer]] will be immediately cleared and reused for the next stream's network reads, clobbering the unconsumed header bytes in-place. Staging leftover bytes in this dedicated, isolated buffer decouples downstream message framing from stream buffer recycling, eliminates cross-stream memory aliasing, and guarantees that circular storage ingestion proceeds deterministically without premature ring distribution. */
	private var streamTransferLeftover: ByteBuffer | Null = null

	/** Offloads closing [[channel]] onto [[blockingIoExecutor]] via [[BlockingIoExecutor.executeAlways]] so fatal framing/stream teardown never blocks NIO.2 socket threads or a caller sequencer. */
	private def closeChannelAsync(): Unit = {
		BlockingIoExecutor.executeAlways(
			blockingIoExecutor,
			() => {
				// Suppress secondary close exceptions so staging sink cleanup and fault callback delivery preserve the primary fault.
				try channel.close() catch { case NonFatal(_) => () }
			}
		)
	}

	// ====================================================================================================
	// Hoisted Single-Flight Reception & Framing State
	// Concurrency invariant: Enforced by Receiver's single-flight receive contract and trampoline atomics.
	// Per-call callback fields (`activeOnComplete`, `activeAttachment`, `activeDeserializer`, `activeStreamOutcome`, `activeMsgVersion`)
	// MUST be captured locally and cleared via `clearActiveReceptionState` strictly before invoking the user callback so re-entrant `receive` calls inside `onComplete` never observe or overwrite prior call state.
	// ====================================================================================================

	/** Protocol version governing deserialization of the active [[receiveWithAttachment]] call. */
	private var activeMsgVersion: ProtocolVersion = ProtocolVersion.NOT_SPECIFIED

	/** Per-call timeout forwarded to [[channel.read]] when greater than zero (or `0L` when governed by a coarse watchdog). */
	private var activeTimeout: Long = 0L

	/** Time unit associated with [[activeTimeout]]. */
	private var activeTimeUnit: TimeUnit = TimeUnit.MILLISECONDS

	/** User-supplied attachment passed through to [[activeOnComplete]]. */
	private var activeAttachment: Any = null

	/** Single-flight completion callback for the active [[receiveWithAttachment]] invocation. */
	private var activeOnComplete: (Any, Any) => Unit = null

	/** Single-flight resource-aware completion callback for the active [[receiveWithAttachmentAndResources]] invocation. */
	private var activeOnCompleteWithResources: (Any, Any, StagedResources) => Unit = null

	/** Whether the active reception accepts out-of-line staged [[readren.common.ByteSource]] resources via [[StagedResources]]. */
	private var activeCallbackAcceptsResources: Boolean = false

	/** Type-erased deserializer bound to the active [[receiveWithAttachment]] invocation. */
	private var activeDeserializer: Deserializer[Any] = null

	/** Deserialized control message held while its trailing substreams are ingested in [[trailingStreamState]]. */
	private var activeStreamOutcome: Any = null

	/** Atomic thread guard tracking ownership of the hoisted synchronous completion-delivery trampoline to keep re-entrant `receive` calls inside `onComplete` in $O(1)$ stack depth. */
	private val deliveryLoopThread: AtomicReference[Thread | Null] = new AtomicReference(null)
	private var inDeliveryCallback: Boolean = false
	private var reentrantReceiveQueued: Boolean = false
	private var syncDeliveryCompleted: Boolean = false
	private var syncDeliveryResult: Any = null
	/** [[StagedResources]] paired with [[syncDeliveryResult]] when a synchronous re-entrant reception completes inside [[deliverCapturedCompletion]]. */
	private var syncDeliveryStagedResources: StagedResources = StagedResources.Empty

	/** Clears per-invocation reception callback and deserializer references strictly before invoking the completion callback. */
	private def clearActiveReceptionState(): Unit = {
		activeMsgVersion = ProtocolVersion.NOT_SPECIFIED
		activeAttachment = null
		activeOnComplete = null
		activeOnCompleteWithResources = null
		activeCallbackAcceptsResources = false
		activeDeserializer = null
		activeStreamOutcome = null
	}

	/** Captures the active callback and attachment, clears single-flight reception state cleanly, and delivers `result` and `stagedResources`.\
	 * Uses a zero-allocation per-instance trampoline keyed by [[deliveryLoopThread]] so thousands of re-entrant [[receive]] calls invoked synchronously inside `onComplete` execute iteratively in $O(1)$ stack space.
	 * @param result the deserialized message or [[Receiver.Fault]] to deliver.
	 * @param stagedResources the [[StagedResources]] staged for `result`, or [[StagedResources.Empty]] when no trailing streams were staged. */
	private def deliverCapturedCompletion(result: Any, stagedResources: StagedResources = StagedResources.Empty): Unit = {
		val currentThread = Thread.currentThread()
		if deliveryLoopThread.get() eq currentThread then {
			syncDeliveryResult = result
			syncDeliveryStagedResources = stagedResources
			syncDeliveryCompleted = true
		} else if deliveryLoopThread.compareAndSet(null, currentThread) then {
			try {
				var nextResult: Any = result
				var nextResources: StagedResources = stagedResources
				var continueLoop = true
				while continueLoop do {
					val callback = activeOnComplete
					val callbackWithResources = activeOnCompleteWithResources
					val att = activeAttachment
					clearActiveReceptionState()
					reentrantReceiveQueued = false
					syncDeliveryCompleted = false
					syncDeliveryResult = null
					syncDeliveryStagedResources = StagedResources.Empty
					inDeliveryCallback = true
					try {
						if callbackWithResources ne null then callbackWithResources(nextResult, att, nextResources)
						else if callback ne null then callback(nextResult, att)
					} finally {
						inDeliveryCallback = false
					}
					if reentrantReceiveQueued then {
						reentrantReceiveQueued = false
						initiateQueuedReceive()
						if syncDeliveryCompleted then {
							syncDeliveryCompleted = false
							nextResult = syncDeliveryResult
							nextResources = syncDeliveryStagedResources
							syncDeliveryResult = null
							syncDeliveryStagedResources = StagedResources.Empty
						} else {
							continueLoop = false
						}
					} else {
						continueLoop = false
					}
				}
			} finally {
				inDeliveryCallback = false
				reentrantReceiveQueued = false
				syncDeliveryCompleted = false
				syncDeliveryResult = null
				syncDeliveryStagedResources = StagedResources.Empty
				deliveryLoopThread.compareAndSet(currentThread, null)
			}
		} else {
			val callback = activeOnComplete
			val callbackWithResources = activeOnCompleteWithResources
			val att = activeAttachment
			clearActiveReceptionState()
			if callbackWithResources ne null then callbackWithResources(result, att, stagedResources)
			else if callback ne null then callback(result, att)
		}
	}

	/** Intercepts read requests intended for circular storage, transparently feeding staged pipelined bytes before delegating to the underlying socket [[channel]].\
	 * When a trailing stream terminates, any leftover bytes staged in [[streamTransferLeftover]] are siphoned into the target circular storage buffer (`dst`) through standard [[java.nio.channels.CompletionHandler.completed]] dispatches. Once [[streamTransferLeftover]] is completely drained, this interceptor falls back to physical socket reads via [[java.nio.channels.AsynchronousSocketChannel.read]]. Virtualizing socket reads ensures that pipelined bytes re-enter circular storage strictly through the standard framing loop, preserving frame header decoding, split-header continuation, buffer limit extensions, and read-pointer advancement invariants without ad-hoc buffer slicing.
	 * @param dst The destination circular storage buffer to receive incoming bytes.
	 * @param timeout The maximum duration allowed for the physical read operation.
	 * @param timeUnit The time unit of the `timeout` argument.
	 * @param att The attachment object passed to the completion handler.
	 * @param completionHandler The callback notified when bytes have been transferred into `dst` or upon physical I/O failure. */
	private def readChannel(dst: ByteBuffer, timeout: Long, timeUnit: TimeUnit, att: ByteBuffer, completionHandler: CompletionHandler[Integer, ByteBuffer]): Unit = {
		if streamTransferLeftover != null && streamTransferLeftover.hasRemaining then {
			// Siphon available leftover bytes into dst up to the remaining capacity of dst.
			val toCopy = math.min(dst.remaining(), streamTransferLeftover.remaining())
			val slice = streamTransferLeftover.slice()
			slice.limit(toCopy)
			dst.put(slice)
			streamTransferLeftover.position(streamTransferLeftover.position() + toCopy)
			// Release reference immediately once fully drained to enable prompt garbage collection.
			if !streamTransferLeftover.hasRemaining then streamTransferLeftover = null
			// Simulate an asynchronous channel read completion with the exact byte count copied.
			completionHandler.completed(toCopy, att)
		} else {
			streamTransferLeftover = null
			socketReadObserver.onSocketReadStarted()
			try {
				channel.read(dst, timeout, timeUnit, att, completionHandler)
			} catch {
				case NonFatal(e) =>
					completionHandler.failed(e, att)
			}
		}
	}

	/** A [[misc.VLQ.ByteReader]] that reads the bytes from the [[java.nio.ByteBuffer]] it is attached to, consuming its content.
	 * Design note: Defining this object here (as a member of [[Receiver]] instead of locally - at the usage site) is not neat, but it prevents the creation of a [[misc.VLQ.ByteReader]] instance for each frame received from the channel. */
	private object frameHeaderReader extends VLQ.ByteReader {
		private var bufferPositionedAtFrameHeader: ByteBuffer | Null = null

		/** Attaches this reader to the provided buffer.
		 * - Buffer must already be positioned at the header start.
		 * - Actual mutation (consumption) of the buffer will happen when the `readByte()` method is called by the VLQ decoder method.
		 * @param bufferPositionedAtFrameHeader A [[java.nio.ByteBuffer]] that contains and points to the frame header to be read. */
		def attachTo(bufferPositionedAtFrameHeader: ByteBuffer): Unit = {
			this.bufferPositionedAtFrameHeader = bufferPositionedAtFrameHeader
		}

		/** Reads the next byte from the attached buffer, advancing its position. */
		override def readByte(): Byte =
			bufferPositionedAtFrameHeader.get()
	}

	/** A [[misc.VLQ.ByteReader]] that reads the bytes from [[java.nio.ByteBuffer]] it is attached to, without mutating it.
	 * Design note: Defining this object here (as a member of [[Receiver]] instead of locally - at the usage site) is not neat, but it prevents the creation of a [[misc.VLQ.ByteReader]] instance for each frame received from the channel. */
	private object frameHeaderFetcher extends VLQ.BoundedByteReader {
		private var backingBuffer: ByteBuffer | Null = null
		private var startingReadPosition: Int = 0
		private var readPosition: Int = 0
		private var limit: Int = 0

		/** The total number of bytes inspected by this reader since it was last attached. */
		inline def numberOfBytesRead: Int = readPosition - startingReadPosition

		/** Attaches this reader to the provided [[java.nio.ByteBuffer]] at the specified position with the specified limit.
		 * The buffer is not mutated by this method nor the [[readByte]]
		 * @param bufferWithHeader A [[java.nio.ByteBuffer]] that contains the frame header to be read.
		 * @param headerPosition The absolute position of the frame header within the provided buffer.
		 * @param limit The absolute limit within the buffer beyond which reading must not proceed. */
		def attachTo(bufferWithHeader: ByteBuffer, headerPosition: Int, limit: Int): Unit = {
			backingBuffer = bufferWithHeader
			startingReadPosition = headerPosition
			readPosition = headerPosition
			this.limit = limit
		}

		/** Checks whether more uninspected bytes remain before the limit. */
		override def hasMoreBytes: Boolean = readPosition < limit

		/** Reads the next byte of the attached buffer without mutating it. */
		override def readByte(): Byte = {
			val byte = backingBuffer.get(readPosition)
			readPosition += 1
			byte
		}
	}

	/** Hoisted single-flight trailing-stream ingestion state machine shared across streaming messages on this [[Receiver]] to avoid per-message handler and trampoline allocations. */
	private object trailingStreamState {
		private var parseState: Int = SUBSTREAM_PARSE_BOUNDARY_TAG
		private var currentSink: ByteSink | Null = null
		private var currentSinkBytesRemaining: Long = 0L
		private var currentChunkBytesRemaining: Int = 0
		private var streamFinished: Boolean = false
		private var streamAbortedByPeer: Boolean = false
		private var streamProtocolFault: Fault | Null = null

		private var declaredSizeAccum: Long = 0L
		private var declaredSizeShift: Int = 0
		private var chunkHeaderValue: Int = 0
		private var chunkHeaderShift: Int = 0
		private var currentActiveSource: ByteBuffer | Null = null
		private var sinkToSealOnComplete: ByteSink | Null = null

		/** Single-flight trampoline coordinating synchronous, inline, and async sink-write, sink-seal, and channel-read completions in $O(1)$ stack depth. */
		private val streamTrampoline: AtomicInteger = new AtomicInteger(0)
		@volatile private var awaitingSinkWrite: Boolean = false
		@volatile private var sinkWriteCompleted: Boolean = false
		@volatile private var sinkWriteFailed: Throwable | Null = null
		@volatile private var awaitingSinkSeal: Boolean = false
		@volatile private var sinkSealCompleted: Boolean = false
		@volatile private var sinkSealFailed: Throwable | Null = null
		@volatile private var awaitingChannelRead: Boolean = false
		@volatile private var channelReadCompleted: Boolean = false
		@volatile private var channelReadResult: Int = 0
		@volatile private var channelReadFailed: Throwable | Null = null

		/** Resets all trailing-stream parsing and trampoline flags before starting ingestion for `initialSource`. */
		def start(initialSource: ByteBuffer): Unit = {
			parseState = SUBSTREAM_PARSE_BOUNDARY_TAG
			currentSink = null
			currentSinkBytesRemaining = 0L
			currentChunkBytesRemaining = 0
			streamFinished = false
			streamAbortedByPeer = false
			streamProtocolFault = null
			declaredSizeAccum = 0L
			declaredSizeShift = 0
			chunkHeaderValue = 0
			chunkHeaderShift = 0
			currentActiveSource = initialSource
			sinkToSealOnComplete = null
			streamTrampoline.set(0)
			awaitingSinkWrite = false
			sinkWriteCompleted = false
			sinkWriteFailed = null
			awaitingSinkSeal = false
			sinkSealCompleted = false
			sinkSealFailed = null
			awaitingChannelRead = false
			channelReadCompleted = false
			channelReadResult = 0
			channelReadFailed = null
			scheduleStreamIngestion()
		}

		/** Closes and discards all pending, active, and previously sealed staging sinks of the current message to delete temporary files asynchronously upon faults or aborts. */
		private def cleanupStagingSinks(): Unit = {
			if sinkToSealOnComplete != null then {
				// Rollback teardown: Suppress secondary discard errors to prevent masking primary failure causes
				try sinkToSealOnComplete.discard() catch { case NonFatal(_) => () }
				sinkToSealOnComplete = null
			}
			if currentSink != null then {
				// Rollback teardown: Suppress secondary discard errors to prevent masking primary failure causes
				try currentSink.discard() catch { case NonFatal(_) => () }
				currentSink = null
			}
			discardPendingSubstreams()
			while !completedByteSinks.isEmpty do {
				val sink = completedByteSinks.poll()
				// Rollback loop: Suppress secondary discard errors to ensure already-sealed staging sinks of an aborted multi-stream package are cleaned up
				try sink.discard() catch { case NonFatal(_) => () }
			}
		}

		/** Binds the next substream expectation in [[pendingSubstreams]] to `wireSubstreamSize`, validating [[FixedSink]] sizes or allocating a [[DynamicBundle]] sink just-in-time. */
		private def bindNextSubstreamSink(wireSubstreamSize: Long): Unit = {
			val head = pendingSubstreams.peek()
			if head == null then {
				streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Unexpected substream of $wireSubstreamSize bytes with no pending substream expectation"))
			} else {
				head match {
					case FixedSink(sink) =>
						pendingSubstreams.poll()
						if wireSubstreamSize != sink.expectedSize then {
							try sink.discard() catch { case NonFatal(_) => () }
							streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Substream declared size ($wireSubstreamSize) does not match expected size (${sink.expectedSize})"))
						} else {
							currentSink = sink
							currentSinkBytesRemaining = wireSubstreamSize
							chunkHeaderValue = 0
							chunkHeaderShift = 0
							parseState = SUBSTREAM_PARSE_CHUNK_HEADER
						}
					case bundle: DynamicBundle =>
						if wireSubstreamSize == 0L then {
							bundle.target(bundle.nextIndex) = readren.common.BufferByteSource(Array.emptyByteArray)
							bundle.nextIndex += 1
							if bundle.nextIndex == bundle.target.length then pendingSubstreams.poll()
							currentSink = null
							currentSinkBytesRemaining = 0L
							chunkHeaderValue = 0
							chunkHeaderShift = 0
							parseState = SUBSTREAM_PARSE_CHUNK_HEADER
						} else if wireSubstreamSize > allocationLimits.maxByteSourceBytes then {
							streamProtocolFault = DeserializationProblem(new Deserializer.AllocationThresholdExceededException(0, wireSubstreamSize, allocationLimits.maxByteSourceBytes, "DeferredByteSources"))
						} else {
							val allocatedSink = try {
								byteSinkAllocator.allocate(wireSubstreamSize)
							} catch {
								case NonFatal(e) =>
									streamProtocolFault = ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, e)
									null
							}
							if allocatedSink != null then {
								bundle.target(bundle.nextIndex) = allocatedSink.byteSource
								bundle.nextIndex += 1
								if bundle.nextIndex == bundle.target.length then pendingSubstreams.poll()
								currentSink = allocatedSink
								currentSinkBytesRemaining = wireSubstreamSize
								chunkHeaderValue = 0
								chunkHeaderShift = 0
								parseState = SUBSTREAM_PARSE_CHUNK_HEADER
							}
						}
				}
			}
		}

		/** Starts sealing [[sinkToSealOnComplete]] if non-null; returns `true` when sealing is completing asynchronously via [[sinkSealHandler]] and the trampoline must yield. */
		private def initiateSinkSealIfPending(): Boolean = {
			val sinkToSeal = sinkToSealOnComplete
			if sinkToSeal == null then false
			else {
				sinkToSealOnComplete = null
				// Arm awaitingSinkSeal before calling seal() so concurrent callbacks on sinkSealHandler are serialized by streamTrampoline.
				awaitingSinkSeal = true
				val completedSync = try {
					sinkToSeal.seal(null, sinkSealHandler)
				} catch {
					case NonFatal(e) =>
						awaitingSinkSeal = false
						streamProtocolFault = ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, e)
						true
				}
				if completedSync then {
					awaitingSinkSeal = false
					false
				} else {
					true
				}
			}
		}

		/** Finalizes trailing stream reception, safely isolating pipelined leftover bytes and completing the reception lifecycle.
		 * @param leftoverSource The buffer holding unconsumed bytes following the terminal stream marker, or `null`. */
		private def finishTrailingStream(leftoverSource: ByteBuffer | Null): Unit = {
			// Catch up the read-end of circular storage: any buffers preceding writeEnd from previous reads are marked consumed.
			while circularStorage.advanceReadEnd() do ()
			val target = circularStorage.writeEnd
			val existingStaged = streamTransferLeftover
			val stagedRem = if existingStaged != null then existingStaged.remaining() else 0
			if (leftoverSource ne target) || stagedRem > 0 then {
				// Any unconsumed pipelined bytes in `leftoverSource` followed by any remaining bytes in `streamTransferLeftover` belong to subsequent messages.
				val leftoverRem = if leftoverSource != null then leftoverSource.remaining() else 0
				if leftoverRem + stagedRem > 0 then {
					val staged = ByteBuffer.allocate(leftoverRem + stagedRem)
					if leftoverRem > 0 then staged.put(leftoverSource.nn)
					if stagedRem > 0 then staged.put(existingStaged.nn)
					staged.flip()
					streamTransferLeftover = staged
				} else {
					streamTransferLeftover = null
				}
				target.clear()
				target.limit(buffersInitialLimit)
			} else {
				// Entire stream fit inside `writeEnd`; compact unconsumed pipelined bytes in-place without allocation.
				target.compact()
				assert(target.position <= buffersInitialLimit)
				target.limit(buffersInitialLimit)
				streamTransferLeftover = null
			}
			val curTarget = circularStorage.writeEnd
			if curTarget.position == 0 && streamTransferLeftover == null then circularStorage.pruneTo(ringMinLengthOnIdle)

			currentActiveSource = null

			if streamProtocolFault != null then {
				val fault = streamProtocolFault.nn
				streamProtocolFault = null
				closeChannelAsync()
				cleanupStagingSinks()
				deliverCapturedCompletion(fault)
			} else if streamAbortedByPeer then {
				cleanupStagingSinks()
				scribe.warn(s"Reception progress at `${context.myAddress}` from `${context.showPeerAddress}`: A package with an aborted trailing stream was skipped")
				framingHandler.requestPackageRestart()
			} else if !pendingSubstreams.isEmpty || currentSink != null || currentSinkBytesRemaining != 0L then {
				closeChannelAsync()
				cleanupStagingSinks()
				deliverCapturedCompletion(DeserializerAndFrameMismatch(new LengthMismatchException()))
			} else {
				pendingSubstreams.clear()
				val stagedResources = StagedResources.fromCompletedSinks(completedByteSinks)
				val outcome = activeStreamOutcome
				deliverCapturedCompletion(outcome, stagedResources)
			}
		}

		/** Asynchronous completion handler for chunk writes dispatched to staging [[readren.common.ByteSink]] instances. */
		private object sinkWriteHandler extends CompletionHandler[Integer, Null] {
			override def completed(written: Integer, att: Null): Unit = {
				sinkWriteCompleted = true
				scheduleStreamIngestion()
			}

			override def failed(exc: Throwable, att: Null): Unit = {
				sinkWriteFailed = exc
				scheduleStreamIngestion()
			}
		}

		/** Asynchronous completion handler notified when [[ByteSink.seal]] finishes asynchronously off-thread. */
		private object sinkSealHandler extends CompletionHandler[Void, Null] {
			override def completed(ignored: Void, att: Null): Unit = {
				sinkSealCompleted = true
				scheduleStreamIngestion()
			}

			override def failed(exc: Throwable, att: Null): Unit = {
				sinkSealFailed = exc
				scheduleStreamIngestion()
			}
		}

		/** Asynchronous completion handler for channel reads into [[streamTransferBuffer]] during trailing stream ingestion. */
		private object streamReader extends CompletionHandler[Integer, ByteBuffer] {
			override def completed(bytesRead: Integer, buf: ByteBuffer): Unit = {
				socketReadObserver.onSocketReadCompleted()
				channelReadResult = bytesRead.intValue()
				channelReadCompleted = true
				scheduleStreamIngestion()
			}

			override def failed(exc: Throwable, buf: ByteBuffer): Unit = {
				channelReadFailed = socketReadObserver.onSocketReadFailed(exc)
				scheduleStreamIngestion()
			}
		}

		/** Executes a single serialized step of trailing stream ingestion under [[streamTrampoline]] ownership, returning `0` while in progress, `1` when the stream has finished or faulted, `2` on peer EOF during a stream read, or `3` on a socket read exception. */
		private def stepStreamIngestion(): Int = {
			if awaitingSinkWrite then {
				val failExc = sinkWriteFailed
				if failExc != null then {
					sinkWriteFailed = null
					awaitingSinkWrite = false
					if sinkToSealOnComplete != null then {
						try sinkToSealOnComplete.discard() catch { case NonFatal(_) => () }
						sinkToSealOnComplete = null
					}
					streamProtocolFault = ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, failExc)
				} else if sinkWriteCompleted then {
					sinkWriteCompleted = false
					awaitingSinkWrite = false
					initiateSinkSealIfPending()
				} else {
					return 0
				}
			}

			if awaitingSinkSeal then {
				val failExc = sinkSealFailed
				if failExc != null then {
					sinkSealFailed = null
					awaitingSinkSeal = false
					streamProtocolFault = ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, failExc)
				} else if sinkSealCompleted then {
					sinkSealCompleted = false
					awaitingSinkSeal = false
				} else {
					return 0
				}
			}

			if awaitingChannelRead then {
				if channelReadFailed != null then {
					awaitingChannelRead = false
					return 3
				} else if channelReadCompleted then {
					val bytesRead = channelReadResult
					channelReadCompleted = false
					awaitingChannelRead = false
					if bytesRead == -1 then {
						return 2
					} else {
						streamTransferBuffer.flip()
						currentActiveSource = streamTransferBuffer
					}
				} else {
					return 0
				}
			}

			val source = currentActiveSource.nn
			while !awaitingSinkWrite && !awaitingSinkSeal && source.hasRemaining && !streamFinished && (streamProtocolFault == null) do {
				(parseState: @scala.annotation.switch) match {
					case SUBSTREAM_PARSE_BOUNDARY_TAG =>
						val tag = source.get()
						if tag == Transmitter.SUBSTREAM_END_TAG then {
							streamFinished = true
						} else if tag == Transmitter.SUBSTREAM_ABORT_TAG then {
							streamAbortedByPeer = true
							streamFinished = true
						} else if tag == Transmitter.SUBSTREAM_BEGIN_TAG then {
							declaredSizeAccum = 0L
							declaredSizeShift = 0
							parseState = SUBSTREAM_PARSE_DECLARED_SIZE
						} else {
							streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Invalid trailing substream boundary tag: $tag"))
						}

					case SUBSTREAM_PARSE_DECLARED_SIZE =>
						var headerComplete = false
						while source.hasRemaining && !headerComplete do {
							val b = source.get()
							if declaredSizeShift > 63 || (declaredSizeShift == 63 && (b & 0xfe) != 0) then {
								streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException("Substream declared size VLQ continuation length exceeds 64 bits"))
								headerComplete = true
							} else {
								declaredSizeAccum |= (b.toLong & 0x7fL) << declaredSizeShift
								declaredSizeShift += 7
								if (b & 0x80) == 0 then headerComplete = true
							}
						}
						if headerComplete && (streamProtocolFault == null) then {
							val wireSubstreamSize = declaredSizeAccum
							declaredSizeAccum = 0L
							declaredSizeShift = 0
							if wireSubstreamSize <= 0L then {
								streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Invalid substream declared size: $wireSubstreamSize"))
							} else {
								bindNextSubstreamSink(wireSubstreamSize)
							}
						}

					case SUBSTREAM_PARSE_CHUNK_HEADER =>
						var headerComplete = false
						while source.hasRemaining && !headerComplete do {
							val b = source.get()
							// Security guard: Reject VLQ sequences exceeding 5 continuation bytes (32-bit unsigned) to prevent integer overflow and busy-spins.
							if chunkHeaderShift > 28 || (chunkHeaderShift == 28 && (b & 0x80) != 0) then {
								streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException("Chunk header VLQ continuation length exceeds maximum 5 bytes"))
								headerComplete = true
							} else {
								chunkHeaderValue |= (b & 0x7f) << chunkHeaderShift
								chunkHeaderShift += 7
								if (b & 0x80) == 0 then headerComplete = true
							}
						}
						if headerComplete && (streamProtocolFault == null) then {
							val chunkLen = chunkHeaderValue
							chunkHeaderValue = 0
							chunkHeaderShift = 0
							if chunkLen == 0 then {
								if currentSinkBytesRemaining != 0L then {
									streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Substream terminated early with $currentSinkBytesRemaining unread bytes remaining"))
								} else {
									parseState = SUBSTREAM_PARSE_BOUNDARY_TAG
								}
							} else if chunkLen == Transmitter.CORRUPTED_PACKAGE_SENTINEL.toInt then {
								streamAbortedByPeer = true
								streamFinished = true
							} else if chunkLen < 0 || chunkLen.toLong > currentSinkBytesRemaining then {
								streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException(s"Invalid chunk length: $chunkLen (substream remaining: $currentSinkBytesRemaining)"))
							} else {
								currentChunkBytesRemaining = chunkLen
								parseState = SUBSTREAM_INGEST_CHUNK_PAYLOAD
							}
						}

					case SUBSTREAM_INGEST_CHUNK_PAYLOAD =>
						val sinkForThisWrite = currentSink
						if sinkForThisWrite == null then {
							streamProtocolFault = DeserializerAndFrameMismatch(new LengthMismatchException())
						} else {
							val available = math.min(source.remaining(), currentChunkBytesRemaining)
							val toWrite = math.min(available.toLong, currentSinkBytesRemaining).toInt
							val slice = source.slice()
							slice.limit(toWrite)
							source.position(source.position() + toWrite)
							currentSinkBytesRemaining -= toWrite
							currentChunkBytesRemaining -= toWrite

							if currentSinkBytesRemaining == 0L then {
								sinkToSealOnComplete = sinkForThisWrite
								completedByteSinks.add(sinkForThisWrite)
								currentSink = null
							}
							if currentChunkBytesRemaining == 0 then {
								parseState = SUBSTREAM_PARSE_CHUNK_HEADER
							}

							// Arm awaitingSinkWrite before calling write() so inline or fast-async callbacks on sinkWriteHandler are serialized by streamTrampoline.
							awaitingSinkWrite = true
							val writeStatus = try {
								sinkForThisWrite.write(slice, null, sinkWriteHandler)
							} catch {
								case NonFatal(e) =>
									awaitingSinkWrite = false
									if sinkToSealOnComplete != null then {
										try sinkToSealOnComplete.discard() catch { case NonFatal(_) => () }
										sinkToSealOnComplete = null
									}
									streamProtocolFault = ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, e)
									0
							}
							if awaitingSinkWrite && writeStatus != ByteSink.PENDING then {
								// Synchronous completion without invoking sinkWriteHandler: initiate async or sync seal immediately.
								awaitingSinkWrite = false
								initiateSinkSealIfPending()
							}
						}
				}
			}

			if awaitingSinkWrite || awaitingSinkSeal then {
				0
			} else if streamFinished || streamProtocolFault != null then {
				1
			} else {
				// Current buffer drained and no sink write or seal is pending: Read next chunk into streamTransferBuffer via readChannel.
				streamTransferBuffer.clear()
				awaitingChannelRead = true
				readChannel(streamTransferBuffer, activeTimeout, activeTimeUnit, streamTransferBuffer, streamReader)
				0
			}
		}

		/** Drives [[stepStreamIngestion]] iteratively using [[streamTrampoline]] to serialize synchronous, async-seal, and multi-threaded channel completions in $O(1)$ stack depth. */
		def scheduleStreamIngestion(): Unit = {
			if streamTrampoline.getAndIncrement() == 0 then {
				var terminalAction = 0
				var terminalReadError: Throwable | Null = null
				while {
					terminalAction = stepStreamIngestion()
					if terminalAction != 0 then {
						terminalReadError = channelReadFailed
						channelReadFailed = null
						streamTrampoline.set(0)
						false
					} else {
						streamTrampoline.decrementAndGet() > 0
					}
				} do ()
				(terminalAction: @scala.annotation.switch) match {
					case 1 =>
						finishTrailingStream(currentActiveSource)
					case 2 =>
						closeChannelAsync()
						cleanupStagingSinks()
						deliverCapturedCompletion(
							socketReadObserver.externalReadTerminationCause().fold[Fault](
								ChannelClosedByPeer(currentChunkBytesRemaining)
							)(cause => ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, cause))
						)
					case 3 =>
						closeChannelAsync()
						cleanupStagingSinks()
						deliverCapturedCompletion(ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, terminalReadError.nn))
					case _ => ()
				}
			}
		}
	}

	/** Hoisted single-flight control framing and deserialization handler reused across all [[receiveWithAttachment]] calls to eliminate per-message object allocations. */
	private object framingHandler extends Deserializer.Reader(deduplicationBuffer, allocationLimits), CompletionHandler[Integer, ByteBuffer], ByteSourceReader, InlineStagedByteSourceReader { thisHandler =>

		private var remainingContentBytesUntilNextFrameHeader = 0
		private var readEndBuffer: ByteBuffer = circularStorage.readEnd
		private var nextFrameHeaderPosRelativeToReadEndBufferBase = 0
		private var packageContentBytesCommitted: Int = 0
		private var currentPackageContentBytesBound: Int = Int.MaxValue

		private val framingTrampoline: AtomicInteger = new AtomicInteger(0)
		private val framingDriverThread: AtomicReference[Thread | Null] = new AtomicReference(null)
		private var syncRestartPending: Boolean = false
		@volatile private var pendingAction: Int = FRAMING_NONE
		@volatile private var pendingBytesReceived: Int = 0
		@volatile private var pendingWriteEndBuffer: ByteBuffer | Null = null
		@volatile private var pendingReadFailure: Throwable | Null = null

		/** Resets per-package deserialization and framing cursors before starting or iteratively restarting a package. */
		def resetForNextPackage(): Unit = {
			deduplicationBuffer.reset()
			pendingSubstreams.clear()
			completedByteSinks.clear()
			remainingContentBytesUntilNextFrameHeader = 0
			readEndBuffer = circularStorage.readEnd
			nextFrameHeaderPosRelativeToReadEndBufferBase = 0
			packageContentBytesCommitted = 0
			currentPackageContentBytesBound = Int.MaxValue
		}

		/** The protocol version governing deserialization of this message. */
		override def governingVersion: ProtocolVersion = activeMsgVersion

		/** The current read position within the active circular storage buffer. */
		override def position: Int = readEndBuffer.position

		/** The remaining content bytes bound for the current package. */
		override def remainingContentBytes: Int = currentPackageContentBytesBound

		/** @inheritdoc */
		override def readByteSource(): ByteSource = {
			val size = readUnsignedLongVlq()
			if size < 0L then throw new Deserializer.NegativeLengthException(position, size, "ByteSource")
			if size == 0L then readren.common.BufferByteSource(Array.emptyByteArray)
			else stageOutOfLineByteSource(size)
		}

		/** @inheritdoc */
		override def readDeferredByteSources(): IArray[ByteSource] = {
			val count = validateCollectionLength(readUnsignedIntVlq(), 0, "DeferredByteSources")
			stageDeferredByteSources(count)
		}

		private[cluster] override def stageOutOfLineByteSource(declaredSize: Long): ByteSource = {
			if declaredSize < 0L then throw new Deserializer.NegativeLengthException(position, declaredSize, "ByteSource")
			if declaredSize == 0L then readren.common.BufferByteSource(Array.emptyByteArray)
			else {
				if !activeCallbackAcceptsResources then throw new UnexpectedStagedResourceException(position)
				if declaredSize > thisHandler.allocationLimits.maxByteSourceBytes then {
					throw new Deserializer.AllocationThresholdExceededException(position, declaredSize, thisHandler.allocationLimits.maxByteSourceBytes, "ByteSource")
				}
				val sink = byteSinkAllocator.allocate(declaredSize)
				pendingSubstreams.add(FixedSink(sink))
				sink.byteSource
			}
		}

		private[cluster] override def stageDeferredByteSources(count: Int): IArray[ByteSource] = {
			if count < 0 then throw new Deserializer.NegativeLengthException(position, count.toLong, "DeferredByteSources")
			if count > thisHandler.allocationLimits.maxCollectionElements then {
				throw new Deserializer.AllocationThresholdExceededException(position, count.toLong, thisHandler.allocationLimits.maxCollectionElements, "DeferredByteSources")
			}
			if count == 0 then IArray.empty[ByteSource]
			else {
				if !activeCallbackAcceptsResources then throw new UnexpectedStagedResourceException(position)
				val target = new Array[ByteSource](count)
				pendingSubstreams.add(new DynamicBundle(target))
				IArray.unsafeFromArray(target)
			}
		}

		/** Peeks the next byte without advancing the read position, skipping frame headers if encountered.
		 * @throws LengthMismatchException if the [[cluster.serialization.Deserializer]] tries to read more bytes than \
		 * contained in the package. A package is a sequence of frames finalized with an empty frame.
		 * @throws UnexpectedBufferEnd if all received bytes were consumed and the package was not fully read. */
		override def peekByte: Byte = {
			skipFrameHeader()
			readEndBuffer.get(readEndBuffer.position)
		}

		/** Reads the next content byte, advancing the read position and skipping frame headers if encountered.
		 * @throws LengthMismatchException if the [[cluster.serialization.Deserializer]] tries to read more bytes than \
		 * contained in the package.
		 * @throws UnexpectedBufferEnd if all received bytes were consumed and the package was not fully read. */
		override def readByte(): Byte = {
			skipFrameHeader()
			readEndBuffer.get()
		}

		/** Advances circular storage read-end to the next buffer or throws [[UnexpectedBufferEnd]] if no buffers remain.
		 * @throws UnexpectedBufferEnd if all received bytes were consumed and the package was not fully read. */
		private def advanceReadEndOrFail(): Unit = {
			if circularStorage.advanceReadEnd() then {
				nextFrameHeaderPosRelativeToReadEndBufferBase -= readEndBuffer.limit
				readEndBuffer = circularStorage.readEnd
			}
			else throw new UnexpectedBufferEnd()
		}

		/** Skips frame headers and buffer boundaries such that the next call to [[readEndBuffer.get()]] returns a content byte.
		 * @throws LengthMismatchException if the [[cluster.serialization.Deserializer]] tries to read more bytes than \
		 * contained in the package. A package is a sequence of frames finalized with an empty frame.
		 * @throws UnexpectedBufferEnd if all received bytes were consumed and the package was not fully read. */
		private def skipFrameHeader(): Unit = {
			if readEndBuffer.remaining == 0 then advanceReadEndOrFail()

			if readEndBuffer.position == nextFrameHeaderPosRelativeToReadEndBufferBase then {
				frameHeaderReader.attachTo(readEndBuffer)
				val currentFrameContentLength = VLQ.decodeUnsignedInt(frameHeaderReader)
				if currentFrameContentLength == 0 then throw new LengthMismatchException()
				nextFrameHeaderPosRelativeToReadEndBufferBase = readEndBuffer.position() + currentFrameContentLength
				if readEndBuffer.remaining == 0 then advanceReadEndOrFail()
			}
		}

		/** Reads a 16-bit signed integer, skipping frame headers and crossing buffer boundaries if necessary. */
		override def readShort(): Short = {
			skipFrameHeader()
			val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
			if bytesUntilHeader >= 2 && readEndBuffer.remaining >= 2 then readEndBuffer.getShort
			else super.readShort()
		}

		/** Reads a 32-bit signed integer, skipping frame headers and crossing buffer boundaries if necessary. */
		override def readInt(): Int = {
			skipFrameHeader()
			val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
			if bytesUntilHeader >= 4 && readEndBuffer.remaining >= 4 then readEndBuffer.getInt
			else super.readInt()
		}

		/** Reads a 64-bit signed integer, skipping frame headers and crossing buffer boundaries if necessary. */
		override def readLong(): Long = {
			skipFrameHeader()
			val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
			if bytesUntilHeader >= 8 && readEndBuffer.remaining >= 8 then readEndBuffer.getLong
			else super.readLong()
		}

		/** Reads a 32-bit floating point number, skipping frame headers and crossing buffer boundaries if necessary. */
		override def readFloat(): Float = {
			skipFrameHeader()
			val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
			if bytesUntilHeader >= 4 && readEndBuffer.remaining >= 4 then readEndBuffer.getFloat
			else super.readFloat()
		}

		/** Reads a 64-bit floating point number, skipping frame headers and crossing buffer boundaries if necessary. */
		override def readDouble(): Double = {
			skipFrameHeader()
			val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
			if bytesUntilHeader >= 8 && readEndBuffer.remaining >= 8 then readEndBuffer.getDouble
			else super.readDouble()
		}

		/** Reads a contiguous sequence of bytes into the destination array, skipping frame headers across buffers.
		 * @param destination The array into which bytes are written.
		 * @param offset The starting offset within the destination array.
		 * @param length The number of bytes to read into the destination array. */
		override def readBytes(destination: Array[Byte], offset: Int, length: Int): Unit = {
			var currOffset = offset
			var remaining = length
			while remaining > 0 do {
				skipFrameHeader()
				val bytesUntilHeader = nextFrameHeaderPosRelativeToReadEndBufferBase - readEndBuffer.position
				val available = math.min(readEndBuffer.remaining, bytesUntilHeader)
				val chunk = math.min(remaining, available)
				readEndBuffer.get(destination, currOffset, chunk)
				currOffset += chunk
				remaining -= chunk
			}
		}

		/** Deserializes the control package frames into a message instance or returns a diagnostic [[Receiver.Fault]].
		 * @param writeEndBuffer The buffer containing the final bytes of the received control package.
		 * @param sentinelPos The buffer position where the package-terminating sentinel was identified.
		 * @param totalContentBytes The total number of content payload bytes received across all package frames.
		 * @return Either the successfully deserialized message, or a [[Receiver.Fault]] describing the failure. */
		private def deserializePackage(writeEndBuffer: ByteBuffer, sentinelPos: Int, totalContentBytes: Int): Any = {
			scribe.trace(s"Reception progress at `${context.myAddress}` from `${context.showPeerAddress}`: before deserialization: sentinelPos=$sentinelPos, nextFrameHeaderPosRelativeToReadEndBufferBase=$nextFrameHeaderPosRelativeToReadEndBufferBase, readEndPos=${readEndBuffer.position()}, circularStorage=${show.circularStorage(circularStorage, false).end}")
			currentPackageContentBytesBound = totalContentBytes
			try {
				skipFrameHeader()
				val message = activeDeserializer.deserialize(thisHandler)
				// Catch up readEndBuffer to writeEndBuffer if all bytes in previous buffers were consumed
				while (readEndBuffer ne writeEndBuffer) && !readEndBuffer.hasRemaining do {
					if circularStorage.advanceReadEnd() then {
						nextFrameHeaderPosRelativeToReadEndBufferBase -= readEndBuffer.limit
						readEndBuffer = circularStorage.readEnd
					}
				}
				// if the deserializer consumed all the bytes in the package, return a successful outcome.
				if (readEndBuffer eq writeEndBuffer) && readEndBuffer.position() == sentinelPos then message
				// else return a faulty outcome
				else {
					var notConsumedBytesAccumulator = 0
					if readEndBuffer ne writeEndBuffer then {
						notConsumedBytesAccumulator += readEndBuffer.remaining()
						while circularStorage.advanceReadEnd() && (circularStorage.readEnd ne writeEndBuffer) do {
							notConsumedBytesAccumulator += circularStorage.readEnd.remaining()
						}
						notConsumedBytesAccumulator += sentinelPos - writeEndBuffer.position()
					} else {
						notConsumedBytesAccumulator += sentinelPos - readEndBuffer.position()
					}
					TheDeserializerHasNotConsumedTheWholePackage(notConsumedBytesAccumulator, message)
				}
			} catch {
				case lme: LengthMismatchException => DeserializerAndFrameMismatch(lme)
				case NonFatal(e) => DeserializationProblem(e)
			} finally {
				currentPackageContentBytesBound = Int.MaxValue
			}
		}

		/** Prepares circular storage for the next message reception cycle by compacting unconsumed bytes or advancing the write-end.
		 * @param writeEndBuffer The active write-end buffer after receiving the package sentinel.
		 * @param sentinelPos The position of the package sentinel within `writeEndBuffer`.
		 * @param posOfFirstRemainingByteOfTheWriteEndBuffer The position immediately following the last received byte. */
		inline private def prepareCircularStorageForNextReception(writeEndBuffer: ByteBuffer, sentinelPos: Int, posOfFirstRemainingByteOfTheWriteEndBuffer: Int): Unit = {
			val nextPackageHeaderPos = sentinelPos + 1
			while circularStorage.advanceReadEnd() do ()
			writeEndBuffer.position(nextPackageHeaderPos)
			writeEndBuffer.limit(posOfFirstRemainingByteOfTheWriteEndBuffer)
			writeEndBuffer.compact()
			writeEndBuffer.limit(buffersInitialLimit)
		}

		/** Enters the iterative framing loop for buffered/pipelined reception continuations. */
		def startBufferedReception(): Unit = {
			pendingAction = FRAMING_START_PACKAGE
			driveFramingLoop()
		}

		/** Schedules an iterative package restart in $O(1)$ stack space after a peer-aborted trailing stream is skipped. */
		def requestPackageRestart(): Unit = {
			pendingAction = FRAMING_START_PACKAGE
			if framingDriverThread.get() eq Thread.currentThread() then syncRestartPending = true
			else driveFramingLoop()
		}

		/** Siphons leftover pipelined bytes from [[streamTransferLeftover]] into `dst` or arms an asynchronous socket read on [[channel]]. */
		private def siphonOrReadChannel(dst: ByteBuffer): Unit = {
			if streamTransferLeftover != null && streamTransferLeftover.hasRemaining then {
				val toCopy = math.min(dst.remaining(), streamTransferLeftover.remaining())
				val slice = streamTransferLeftover.slice()
				slice.limit(toCopy)
				dst.put(slice)
				streamTransferLeftover.position(streamTransferLeftover.position() + toCopy)
				if !streamTransferLeftover.hasRemaining then streamTransferLeftover = null
				pendingBytesReceived = toCopy
				pendingWriteEndBuffer = dst
				pendingAction = FRAMING_BUFFER_RECEIVED
				framingTrampoline.incrementAndGet()
			} else {
				streamTransferLeftover = null
				socketReadObserver.onSocketReadStarted()
				try {
					channel.read(dst, activeTimeout, activeTimeUnit, dst, thisHandler)
				} catch {
					case NonFatal(e) =>
						pendingReadFailure = socketReadObserver.onSocketReadFailed(e)
						pendingAction = FRAMING_READ_FAILED
						framingTrampoline.incrementAndGet()
				}
			}
		}

		/** Drives the framing state machine iteratively under [[framingTrampoline]] and [[framingDriverThread]] ownership so synchronous leftover siphons, `TAINTED` skips, and `streamAbortedByPeer` restarts run in $O(1)$ stack depth. */
		private def driveFramingLoop(): Unit = {
			if framingTrampoline.getAndIncrement() == 0 then {
				var done = false
				while !done do {
					var deliverTerminal = false
					var terminalResult: Any = null
					var pendingTrailingStreamSource: ByteBuffer | Null = null

					def recordTerminal(result: Any): Unit = {
						terminalResult = result
						deliverTerminal = true
						framingTrampoline.set(0)
					}

					def recordStartTrailingStream(outcome: Any, source: ByteBuffer): Unit = {
						activeStreamOutcome = outcome
						pendingTrailingStreamSource = source
						framingTrampoline.set(0)
					}

					while {
						val action = pendingAction
						pendingAction = FRAMING_NONE
						(action: @scala.annotation.switch) match {
							case FRAMING_START_PACKAGE =>
								resetForNextPackage()
								val writeEnd = circularStorage.writeEnd
								if writeEnd.position > 0 then {
									pendingBytesReceived = 0
									pendingWriteEndBuffer = writeEnd
									pendingAction = FRAMING_BUFFER_RECEIVED
									framingTrampoline.incrementAndGet()
								} else {
									writeEnd.limit(buffersInitialLimit)
									siphonOrReadChannel(writeEnd)
								}

							case FRAMING_BUFFER_RECEIVED =>
								val bytesReceived = pendingBytesReceived
								val writeEndBuffer = pendingWriteEndBuffer.nn
								pendingWriteEndBuffer = null
								processBufferReceived(bytesReceived, writeEndBuffer, recordTerminal, recordStartTrailingStream)

							case FRAMING_READ_FAILED =>
								val exc = pendingReadFailure.nn
								pendingReadFailure = null
								packageContentBytesCommitted = 0
								recordTerminal(ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, exc))

							case _ => ()
						}
						!deliverTerminal && (pendingTrailingStreamSource eq null) && framingTrampoline.decrementAndGet() > 0
					} do ()

					if deliverTerminal then {
						done = true
						deliverCapturedCompletion(terminalResult)
					} else if pendingTrailingStreamSource ne null then {
						val me = Thread.currentThread()
						if framingDriverThread.compareAndSet(null, me) then {
							var restarted = false
							try {
								syncRestartPending = false
								trailingStreamState.start(pendingTrailingStreamSource.nn)
								restarted = syncRestartPending
							} finally {
								syncRestartPending = false
								framingDriverThread.compareAndSet(me, null)
							}
							if restarted then {
								// Synchronous streamAbortedByPeer restart: claim trampoline permit 1 and iterate in the outer loop.
								framingTrampoline.set(1)
							} else {
								done = true
							}
						} else {
							done = true
							trailingStreamState.start(pendingTrailingStreamSource.nn)
						}
					} else {
						done = true
					}
				}
			}
		}

		/** Processes received bytes in `writeEndBuffer`, parsing frame headers and package sentinels and signaling terminal delivery, trailing-stream handoff, or iterative continuation. */
		private def processBufferReceived(
			bytesReceived: Int,
			writeEndBuffer: ByteBuffer,
			recordTerminal: Any => Unit,
			recordStartTrailingStream: (Any, ByteBuffer) => Unit
		): Unit = {
			scribe.trace(s"Reception progress at `${context.myAddress}` from `${context.showPeerAddress}`: bytesReceived=$bytesReceived, remainingContentBytesUntilNextFrameHeader=$remainingContentBytesUntilNextFrameHeader, writeEndBuffer=${show.fillingByteBuffer(writeEndBuffer)}")
			if bytesReceived == -1 then {
				packageContentBytesCommitted = 0
				recordTerminal(
					socketReadObserver.externalReadTerminationCause().fold[Fault](
						ChannelClosedByPeer(remainingContentBytesUntilNextFrameHeader)
					)(cause => ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, cause))
				)
			} else {
				val posAfterLastReceivedByte = writeEndBuffer.position

				var nextFrameHeaderPos = remainingContentBytesUntilNextFrameHeader
				var currentBufferContentBytes = 0
				var sentinelFound = SentinelFound.NONE
				var lastDecodedContentLength = 0L
				// Find, within the write-end buffer, either the package's sentinel, a split frame-header, or the position of the next frame-header beyond received bytes.
				try {
					while nextFrameHeaderPos < posAfterLastReceivedByte && sentinelFound == SentinelFound.NONE do {
						frameHeaderFetcher.attachTo(writeEndBuffer, nextFrameHeaderPos, posAfterLastReceivedByte)
						val nextFrameContentLength = VLQ.tryToDecodeUnsignedInt(frameHeaderFetcher)
						lastDecodedContentLength = nextFrameContentLength
						if nextFrameContentLength == 0L then sentinelFound = SentinelFound.UNTAINTED
						else if nextFrameContentLength == -1L then sentinelFound = SentinelFound.SPLIT
						else if nextFrameContentLength == Transmitter.CORRUPTED_PACKAGE_SENTINEL then sentinelFound = SentinelFound.TAINTED
						else if nextFrameContentLength == Transmitter.STREAM_FOLLOWS_SENTINEL then sentinelFound = SentinelFound.STREAM_FOLLOWS
						else if nextFrameContentLength > totalBufferCapacity then sentinelFound = SentinelFound.TAINTED
						else {
							val frameContentLength = nextFrameContentLength.toInt
							currentBufferContentBytes += frameContentLength
							nextFrameHeaderPos += frameContentLength + frameHeaderFetcher.numberOfBytesRead
						}
					}
				} catch {
					case NonFatal(e) =>
						packageContentBytesCommitted = 0
						closeChannelAsync()
						recordTerminal(ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, e))
						return
				}

				if sentinelFound eq SentinelFound.UNTAINTED then {
					writeEndBuffer.flip()
					val totalPackageContentBytes = packageContentBytesCommitted + currentBufferContentBytes
					packageContentBytesCommitted = 0
					val outcome = deserializePackage(writeEndBuffer, nextFrameHeaderPos, totalPackageContentBytes)
					prepareCircularStorageForNextReception(writeEndBuffer, nextFrameHeaderPos, posAfterLastReceivedByte)
					if writeEndBuffer.position == 0 && streamTransferLeftover == null then circularStorage.pruneTo(ringMinLengthOnIdle)
					if !pendingSubstreams.isEmpty then {
						discardPendingSubstreams()
						recordTerminal(DeserializerAndFrameMismatch(new LengthMismatchException()))
					} else {
						recordTerminal(outcome)
					}
				}
				else if sentinelFound eq SentinelFound.STREAM_FOLLOWS then {
					writeEndBuffer.flip()
					val totalPackageContentBytes = packageContentBytesCommitted + currentBufferContentBytes
					packageContentBytesCommitted = 0
					val sentinelPos = nextFrameHeaderPos
					val sentinelLen = frameHeaderFetcher.numberOfBytesRead
					val trailingStreamStartPos = sentinelPos + sentinelLen
					deserializePackage(writeEndBuffer, sentinelPos, totalPackageContentBytes).asMatchable match {
						case fault: Fault =>
							while circularStorage.advanceReadEnd() do ()
							circularStorage.writeEnd.clear()
							streamTransferLeftover = null
							circularStorage.pruneTo(ringMinLengthOnIdle)
							closeChannelAsync()
							discardPendingSubstreams()
							completedByteSinks.clear()
							recordTerminal(fault)
						case message =>
							writeEndBuffer.position(trailingStreamStartPos)
							writeEndBuffer.limit(posAfterLastReceivedByte)
							recordStartTrailingStream(message, writeEndBuffer)
					}
				}
				else if sentinelFound eq SentinelFound.TAINTED then {
					packageContentBytesCommitted = 0
					while circularStorage.advanceReadEnd() do ()
					val sentinelLen = if lastDecodedContentLength == Transmitter.CORRUPTED_PACKAGE_SENTINEL then Transmitter.CORRUPTED_PACKAGE_SENTINEL_ENCODED.length else frameHeaderFetcher.numberOfBytesRead
					writeEndBuffer.position(math.min(nextFrameHeaderPos + sentinelLen, posAfterLastReceivedByte))
					writeEndBuffer.limit(posAfterLastReceivedByte)
					writeEndBuffer.compact()
					writeEndBuffer.limit(buffersInitialLimit)
					if writeEndBuffer.position == 0 && streamTransferLeftover == null then circularStorage.pruneTo(ringMinLengthOnIdle)
					scribe.warn(s"Reception progress at `${context.myAddress}` from `${context.showPeerAddress}`: A corrupted package was skipped")
					pendingAction = FRAMING_START_PACKAGE
					framingTrampoline.incrementAndGet()
				}
				else if sentinelFound eq SentinelFound.SPLIT then {
					val necessarySpaceToStoreTheMissingPart = FRAME_HEADER_MAX_SIZE - frameHeaderFetcher.numberOfBytesRead
					if writeEndBuffer.remaining() < necessarySpaceToStoreTheMissingPart then {
						assert(nextFrameHeaderPos <= buffersInitialLimit)
						writeEndBuffer.limit(nextFrameHeaderPos + FRAME_HEADER_MAX_SIZE)
					}
					siphonOrReadChannel(writeEndBuffer)
				}
				else if writeEndBuffer.hasRemaining && writeEndBuffer.limit == buffersInitialLimit then {
					siphonOrReadChannel(writeEndBuffer)
				}
				else {
					writeEndBuffer.flip()
					remainingContentBytesUntilNextFrameHeader = nextFrameHeaderPos - writeEndBuffer.limit
					packageContentBytesCommitted += currentBufferContentBytes
					circularStorage.advanceWriteEnd().fold {
						packageContentBytesCommitted = 0
						recordTerminal(ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, new RingLengthExceededException(s"Message reception exceeded maximum buffer capacity ($ringMaxLength buffers of $capacityOfBufferInRing bytes)")))
					} { nextWriteBuffer =>
						nextWriteBuffer.clear()
						nextWriteBuffer.limit(buffersInitialLimit)
						siphonOrReadChannel(nextWriteBuffer)
					}
				}
			}
		}

		/** Handles completion of a socket channel read into `writeEndBuffer`, notifying [[socketReadObserver]] and scheduling the iterative framing loop.
		 * @param bytesReceived The number of bytes read from the socket channel, or -1 on peer disconnect.
		 * @param writeEndBuffer The circular storage buffer receiving incoming bytes. */
		override def completed(bytesReceived: Integer, writeEndBuffer: ByteBuffer): Unit = {
			socketReadObserver.onSocketReadCompleted()
			pendingBytesReceived = bytesReceived.intValue()
			pendingWriteEndBuffer = writeEndBuffer
			pendingAction = FRAMING_BUFFER_RECEIVED
			driveFramingLoop()
		}

		/** Schedules delivery of a [[Receiver.ReceptionFailure]] when a socket channel read operation fails, delegating failure translation to [[socketReadObserver]].
		 * @param exc The network I/O exception that caused the read to fail.
		 * @param writeEndBuffer The buffer that was targeted by the failed read operation. */
		override def failed(exc: Throwable, writeEndBuffer: ByteBuffer): Unit = {
			pendingReadFailure = socketReadObserver.onSocketReadFailed(exc)
			pendingAction = FRAMING_READ_FAILED
			driveFramingLoop()
		}
	}

	/** Starts consuming bytes received or being received through the [[channel]] and uses them as the source for the provided [[cluster.serialization.Deserializer]].\
	 * Rejects messages requiring non-empty out-of-line [[readren.common.ByteSource]] staging via [[Receiver.DeserializationProblem]]([[Receiver.UnexpectedStagedResourceException]]) before allocating staging sinks; callers expecting out-of-line streams must use [[receiveWithAttachmentAndResources]] or [[receiveWithResources]].\
	 * When buffered pipelined bytes already reside in circular storage or [[streamTransferLeftover]] and [[pipelinedContinuationExecutor]] is defined, processing is dispatched off the calling thread onto [[pipelinedContinuationExecutor]]; when idle, [[java.nio.channels.AsynchronousSocketChannel.read]] is invoked directly with zero extra thread hops.\
	 * Consecutive `TAINTED` and peer-aborted trailing-stream packages are skipped iteratively in $O(1)$ stack space.
	 *
	 * @param msgVersion The version of the received message. This value depends on the project version of the peer.
	 * @param attachment An attachment of type `A` that is passed through to the `onComplete` callback.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation without per-op kernel timers).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param onComplete A callback that is invoked with either the deserialized message of type `M` or a [[Receiver.Fault]] object, along with the provided `attachment`.
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize the incoming bytes into a message of type `M`.
	 * @tparam M The type of the message to deserialize.
	 * @tparam A The type of the attachment passed through to the completion callback.
	 * @throws java.nio.channels.ReadPendingException if a read operation is already in flight on this channel.
	 * @throws java.nio.channels.ShutdownChannelGroupException if the underlying channel group has shut down. */
	def receiveWithAttachment[M, A](
		msgVersion: ProtocolVersion,
		attachment: A,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(onComplete: (M | Fault, A) => Unit)(using deserializer: Deserializer[M]): Unit = {
		activeMsgVersion = msgVersion
		activeTimeout = timeout
		activeTimeUnit = timeUnit
		activeAttachment = attachment
		activeOnComplete = onComplete.asInstanceOf[(Any, Any) => Unit]
		activeOnCompleteWithResources = null
		activeCallbackAcceptsResources = false
		activeDeserializer = deserializer.asInstanceOf[Deserializer[Any]]

		if inDeliveryCallback && (deliveryLoopThread.get() eq Thread.currentThread()) then {
			reentrantReceiveQueued = true
		} else {
			initiateQueuedReceive()
		}
	}

	/** Starts consuming bytes received or being received through the [[channel]] and uses them as the source for the provided [[cluster.serialization.Deserializer]], passing a [[Receiver.StagedResources]] handle owning all out-of-line staged [[readren.common.ByteSource]] instances.\
	 * Non-streaming messages and [[Receiver.Fault]] outcomes deliver [[Receiver.StagedResources.Empty]] with zero heap allocation.\
	 * When buffered pipelined bytes already reside in circular storage or [[streamTransferLeftover]] and [[pipelinedContinuationExecutor]] is defined, processing is dispatched off the calling thread onto [[pipelinedContinuationExecutor]]; when idle, [[java.nio.channels.AsynchronousSocketChannel.read]] is invoked directly with zero extra thread hops.\
	 * Consecutive `TAINTED` and peer-aborted trailing-stream packages are skipped iteratively in $O(1)$ stack space.
	 *
	 * @param msgVersion The version of the received message. This value depends on the project version of the peer.
	 * @param attachment An attachment of type `A` that is passed through to the `onComplete` callback.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation without per-op kernel timers).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param onComplete A callback invoked with the deserialized message of type `M` or a [[Receiver.Fault]], the provided `attachment`, and the [[Receiver.StagedResources]] staged for the message.
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize the incoming bytes into a message of type `M`.
	 * @tparam M The type of the message to deserialize.
	 * @tparam A The type of the attachment passed through to the completion callback.
	 * @throws java.nio.channels.ReadPendingException if a read operation is already in flight on this channel.
	 * @throws java.nio.channels.ShutdownChannelGroupException if the underlying channel group has shut down. */
	def receiveWithAttachmentAndResources[M, A](
		msgVersion: ProtocolVersion,
		attachment: A,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(onComplete: (M | Fault, A, StagedResources) => Unit)(using deserializer: Deserializer[M]): Unit = {
		activeMsgVersion = msgVersion
		activeTimeout = timeout
		activeTimeUnit = timeUnit
		activeAttachment = attachment
		activeOnComplete = null
		activeOnCompleteWithResources = onComplete.asInstanceOf[(Any, Any, StagedResources) => Unit]
		activeCallbackAcceptsResources = true
		activeDeserializer = deserializer.asInstanceOf[Deserializer[Any]]

		if inDeliveryCallback && (deliveryLoopThread.get() eq Thread.currentThread()) then {
			reentrantReceiveQueued = true
		} else {
			initiateQueuedReceive()
		}
	}

	/** Initiates socket read or buffered/pipelined continuation processing for the staged single-flight reception fields. */
	private def initiateQueuedReceive(): Unit = {
		val writeEndBuffer = circularStorage.writeEnd
		val hasBufferedBytes = writeEndBuffer.position > 0 || (streamTransferLeftover != null && streamTransferLeftover.hasRemaining)
		if !hasBufferedBytes then {
			// Idle fast path: invoke channel.read directly on the caller thread with zero extra thread hops.
			framingHandler.resetForNextPackage()
			streamTransferLeftover = null
			writeEndBuffer.limit(buffersInitialLimit)
			socketReadObserver.onSocketReadStarted()
			try {
				channel.read(writeEndBuffer, activeTimeout, activeTimeUnit, writeEndBuffer, framingHandler)
			} catch {
				case NonFatal(e) =>
					clearActiveReceptionState()
					throw socketReadObserver.onSocketReadFailed(e)
			}
		} else if pipelinedContinuationExecutor.isDefined then {
			try {
				pipelinedContinuationExecutor.get.execute(() => framingHandler.startBufferedReception())
			} catch {
				case NonFatal(e) =>
					// Capture callback and clear hoisted single-flight state BEFORE notifying so caller never sees stale active state on rejection.
					deliverCapturedCompletion(ReceptionFailure(context.myAddress, context.oPeerAddress, context.channelId, e))
			}
		} else {
			framingHandler.startBufferedReception()
		}
	}

	/** Receives a message of type `M` from the channel without an attachment, invoking the completion callback upon completion.\
	 * Rejects messages requiring non-empty out-of-line [[readren.common.ByteSource]] staging via [[Receiver.DeserializationProblem]]([[Receiver.UnexpectedStagedResourceException]]); callers expecting out-of-line streams must use [[receiveWithResources]].
	 * @param msgVersion The protocol version expected for the received message.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param onComplete A callback invoked with either the deserialized message of type `M` or a [[Receiver.Fault]].
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize incoming bytes into `M`.
	 * @tparam M The expected message type.
	 * @throws java.nio.channels.ReadPendingException if a read operation is already in flight on this channel.
	 * @throws java.nio.channels.ShutdownChannelGroupException if the underlying channel group has shut down. */
	inline def receive[M](
		msgVersion: ProtocolVersion,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(inline onComplete: M | Fault => Unit)(using deserializer: Deserializer[M]): Unit = {
		receiveWithAttachment[M, Null](msgVersion, null, timeout, timeUnit) { (outcome, dummy) => onComplete(outcome) }
	}

	/** Receives a message of type `M` from the channel without an attachment, invoking the completion callback with the message (or [[Receiver.Fault]]) and the [[Receiver.StagedResources]] handle owning all out-of-line staged [[readren.common.ByteSource]] instances.\
	 * Non-streaming messages and [[Receiver.Fault]] outcomes deliver [[Receiver.StagedResources.Empty]] with zero heap allocation.
	 * @param msgVersion The protocol version expected for the received message.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param onComplete A callback invoked with either the deserialized message of type `M` or a [[Receiver.Fault]], alongside the [[Receiver.StagedResources]] staged for the message.
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize incoming bytes into `M`.
	 * @tparam M The expected message type.
	 * @throws java.nio.channels.ReadPendingException if a read operation is already in flight on this channel.
	 * @throws java.nio.channels.ShutdownChannelGroupException if the underlying channel group has shut down. */
	inline def receiveWithResources[M](
		msgVersion: ProtocolVersion,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(inline onComplete: (M | Fault, StagedResources) => Unit)(using deserializer: Deserializer[M]): Unit = {
		receiveWithAttachmentAndResources[M, Null](msgVersion, null, timeout, timeUnit) { (outcome, dummy, stagedResources) => onComplete(outcome, stagedResources) }
	}

	/** Receives a message of type `M` lazily, deferring socket read initiation until explicitly triggered.
	 * @param msgVersion The protocol version expected for the received message.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize incoming bytes into `M`.
	 * @tparam M The expected message type.
	 * @return A [[Receiver.Lazy]] instance whose [[Receiver.Lazy.trigger]] method initiates reception. */
	def receivesLazily[M <: Matchable](
		msgVersion: ProtocolVersion,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(using deserializer: Deserializer[M]): Lazy[M] = new Lazy[M] {
		/** Initiates reception of the message and registers the completion callback.
		 * @param onComplete A callback invoked with either the deserialized message or a [[Receiver.Fault]]. */
		override def trigger(onComplete: M | Fault => Unit): Unit = {
			receiveWithAttachment[M, Unit](msgVersion, (), timeout, timeUnit) { (outcome, dummy) => onComplete(outcome) }
		}
	}

	/** Receives a message of type `M` eagerly, returning a [[scala.concurrent.Future]] completed when the message arrives.
	 * @param msgVersion The protocol version expected for the received message.
	 * @param timeout The maximum time to wait for the first chunk of bytes and between chunks of bytes (defaults to `0L` for coarse-watchdog operation).
	 * @param timeUnit The unit of time for the `timeout` parameter (defaults to [[TimeUnit.MILLISECONDS]]).
	 * @param deserializer An implicit [[cluster.serialization.Deserializer]] used to deserialize incoming bytes into `M`.
	 * @tparam M The expected message type.
	 * @return A [[scala.concurrent.Future]] yielding either the deserialized message `M` or a [[Receiver.Fault]]. */
	def receiveFuture[M](
		msgVersion: ProtocolVersion,
		timeout: Long = 0L,
		timeUnit: TimeUnit = TimeUnit.MILLISECONDS
	)(using deserializer: Deserializer[M]): Future[M | Fault] = {
		val promise = Promise[M | Fault]()
		receiveWithAttachment[M, Unit](msgVersion, (), timeout, timeUnit) { (outcome, dummy) => promise.success(outcome) }
		promise.future
	}
}
