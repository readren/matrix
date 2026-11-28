package readren.nexus
package cluster.channel

import cluster.misc.{RingLength, VLQ}
import cluster.serialization.Serializer.SerializationException
import cluster.service.ChannelId
import cluster.service.Protocol.ContactAddress

import readren.common.Maybe

/** Shared wire framing sentinels, configuration defaults, diagnostic context, and completion report types used across channel transmitter implementations. */
object TransmissionProtocol {
	/** Outcome report delivered to the completion callback of a message transmission operation. */
	sealed trait Report

	/** Report delivered when message serialization and channel transmission complete successfully. */
	case object Delivered extends Report

	/** Marker trait for transmission reports indicating that the message was not delivered completely. */
	sealed trait NotDelivered extends Report

	/** Report delivered when transmission fails due to a [[cluster.serialization.Serializer.SerializationException]].
	 * @param rootMessage The complete message that was intended for serialization and transmission.
	 * @param problem The exception thrown by the serializer.
	 * @param aFragmentWasTransmitted Indicates whether a fragment of the message reached the channel before the serialization failure occurred (`false` by default for serialize-before-transmit pipelines). */
	case class SerializationProblem(rootMessage: Any, problem: SerializationException, aFragmentWasTransmitted: Boolean = false) extends NotDelivered

	/** Report delivered when transmission fails due to a channel I/O error or buffer capacity exhaustion.
	 * @param rootMessage The complete message that was intended for transmission.
	 * @param cause The underlying exception that caused transmission to fail. */
	case class TransmissionFailure(rootMessage: Any, cause: Throwable) extends NotDelivered

	/** Report delivered when reading an out-of-line [[readren.common.ByteSource]] fails, encounters premature EOF, or suffers size drift during trailing stream transmission.
	 * @param rootMessage The complete message whose trailing stream failed.
	 * @param cause The underlying I/O or framing exception encountered while reading the [[readren.common.ByteSource]]. */
	case class ByteSourceProblem(rootMessage: Any, cause: Throwable) extends NotDelivered

	/** Pre-encodes a 32-bit unsigned sentinel value into its fixed 5-byte [[cluster.misc.VLQ]] representation at class initialization time.
	 * @param sentinelValue The unsigned 32-bit sentinel value (stored in a `Long`) to encode.
	 * @return A 5-byte array containing the [[cluster.misc.VLQ]] encoding of `sentinelValue`. */
	private def encodeSentinel(sentinelValue: Long): Array[Byte] = {
		val array = new Array[Byte](VLQ.INT_MAX_LENGTH)
		val writer: VLQ.ByteWriter = new VLQ.ByteWriter {
			var pos = 0
			override def putByte(byte: Byte): Unit = {
				array(pos) = byte
				pos += 1
			}
		}
		VLQ.encodeUnsignedInt(sentinelValue.toInt, writer)
		array
	}

	/** Special reserved frame-length value (`-2` in 32-bit two's complement) used as the in-band sentinel of a corrupted or aborted package. */
	inline val CORRUPTED_PACKAGE_SENTINEL = 0xffff_fffeL

	/** Pre-encoded 5-byte unsigned VLQ representation of [[TransmissionProtocol.CORRUPTED_PACKAGE_SENTINEL]]. */
	val CORRUPTED_PACKAGE_SENTINEL_ENCODED: Array[Byte] = encodeSentinel(CORRUPTED_PACKAGE_SENTINEL)

	/** Special reserved frame-length value (`-3` in 32-bit two's complement) indicating that a control package is immediately followed by a sequence of self-framed trailing substreams (`Substream* (SUBSTREAM_END_TAG | SUBSTREAM_ABORT_TAG)`), where each substream begins with [[SUBSTREAM_BEGIN_TAG]] followed by `VLQ64(substreamSize > 0)`, length-prefixed chunks (`VLQ32(chunkLen > 0)` + payload), and a terminal `0x00` chunk header or [[CORRUPTED_PACKAGE_SENTINEL]]. */
	inline val STREAM_FOLLOWS_SENTINEL = 0xffff_fffdL

	/** Pre-encoded 5-byte unsigned VLQ representation of [[TransmissionProtocol.STREAM_FOLLOWS_SENTINEL]]. */
	val STREAM_FOLLOWS_SENTINEL_ENCODED: Array[Byte] = encodeSentinel(STREAM_FOLLOWS_SENTINEL)

	/** Trailing-stream boundary tag (`0x00`) marking uncorrupted completion of all substreams in the message. */
	final val SUBSTREAM_END_TAG: Byte = 0x00

	/** Trailing-stream boundary tag (`0x01`) introducing the next substream, followed immediately by `VLQ64(substreamSize > 0)` and chunk frames. */
	final val SUBSTREAM_BEGIN_TAG: Byte = 0x01

	/** Trailing-stream boundary tag (`0x02`) signaling a clean in-band peer abort at a substream boundary prior to emitting a substream header. */
	final val SUBSTREAM_ABORT_TAG: Byte = 0x02

	/** Default capacity for the buffers in a [[cluster.misc.DualEndedCircularStorage]]. */
	inline val DEFAULT_CAPACITY_FOR_BUFFERS_IN_RING = 8192

	/** Default maximum number of buffers in a [[cluster.misc.DualEndedCircularStorage]]. */
	val DEFAULT_RING_MAX_LENGTH: RingLength = RingLength(128)

	/** Default minimum number of buffers retained in each [[cluster.misc.DualEndedCircularStorage]] on idle transitions. */
	val DEFAULT_RING_MIN_LENGTH_ON_IDLE: RingLength = RingLength(2)

	/** Default capacity (64 KiB) for the direct streaming transfer buffer. */
	inline val DEFAULT_STREAM_TRANSFER_BUFFER_CAPACITY = 65536

	/** Default maximum number of [[java.nio.ByteBuffer]] instances submitted in a single gathering socket write call. */
	inline val DEFAULT_MAX_GATHERING_BUFFERS = 16

	/** Diagnostic addressing context associated with a communication channel. */
	trait Context {
		/** The local contact address representing this node. */
		def myAddress: ContactAddress

		/** The optional contact address representing the remote peer, or [[readren.common.Maybe.empty]] if unknown. */
		def oPeerAddress: Maybe[ContactAddress]

		/** The unique identifier of the communication channel. */
		def channelId: ChannelId

		/** Formats the peer address as a human-readable string for diagnostic logs. */
		def showPeerAddress: String = oPeerAddress.fold("unknown")(_.toString)
	}
}
