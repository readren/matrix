package readren.nexus
package cluster.serialization

import readren.common.ByteSource

/** Capability sub-trait for [[Serializer.Writer]] implementations that support strict out-of-line [[ByteSource]] serialization.
 *
 * ==Caller and Serializer Contract==
 *  - '''Deferred write-side lifetime:''' Callers and [[Serializer]] implementations must keep every [[ByteSource]] passed to [[ByteSourceWriter]] immutable and unclosed until transmission completes or serialization throws, because transport writers may read payloads asynchronously after `serialize` returns.
 *
 * ==Implementation Contract==
 *  - '''Matched framing symmetry:''' Paired [[ByteSourceWriter]] and [[ByteSourceReader]] implementations must agree on control-frame length headers and trailing-stream staging across all [[ByteSource]] hooks. Measurement-only writers that omit payload streaming must document that they do not produce round-trippable streams.
 *  - '''Non-ownership on write:''' Implementations must never call [[ByteSource.close]] on caller-supplied [[ByteSource]] instances (closing only reader sessions they open themselves).
 *  - '''Validation:''' [[putByteSource]] must reject `source.size < 0L` with [[Serializer.SerializationException]]; [[putDeferredByteSources]] must reject any element with `source.size <= 0L` with [[Serializer.SerializationException]].
 *  - '''Back-reference escaping compliance:''' Because [[ByteSource]] uses [[ValueOrReferenceTest.whenReference]], every method emitting control-frame bytes must write its leading byte via [[Serializer.Writer]]'s escaping `put*` methods (`putUnsignedLongVlq`, `putUnsignedIntVlq`, `putByte`) rather than raw `getBuffer`, ensuring a leading `0x40` (`BACK_REFERENCE_HEADER`) is escaped and `haveToEscape` is cleared. */
trait ByteSourceWriter { this: Serializer.Writer =>

	/** Serializes a single [[ByteSource]] by writing its declared byte length into the control frame and queueing non-empty payloads out-of-line.
	 * @param source the [[ByteSource]] to serialize.
	 * @throws Serializer.SerializationException if `source.size < 0L`. */
	def putByteSource(source: ByteSource): Unit

	/** Serializes a bundle of non-empty deferred [[ByteSource]] handles in `O(1)` control-package space by emitting only the element count into the control frame and queueing all elements out-of-line.
	 * @param sources the non-empty [[ByteSource]] elements to transmit as self-framed trailing substreams.
	 * @throws Serializer.SerializationException if any element has `size <= 0L`. */
	def putDeferredByteSources(sources: IArray[ByteSource]): Unit
}

object ByteSourceWriter {

	/** Dispatches [[ByteSourceWriter.putByteSource]] when `writer` mixes in [[ByteSourceWriter]].
	 * @param writer the target [[Serializer.Writer]].
	 * @param source the [[ByteSource]] to serialize.
	 * @throws UnsupportedOperationException if `writer` does not mix in [[ByteSourceWriter]]. */
	def putByteSource(writer: Serializer.Writer, source: ByteSource): Unit = writer match {
		case capable: ByteSourceWriter => capable.putByteSource(source)
		case _ => throw new UnsupportedOperationException(s"${writer.getClass.getName} does not implement ByteSourceWriter")
	}

	/** Dispatches [[ByteSourceWriter.putDeferredByteSources]] when `writer` mixes in [[ByteSourceWriter]].
	 * @param writer the target [[Serializer.Writer]].
	 * @param sources the deferred [[ByteSource]] bundle to serialize.
	 * @throws UnsupportedOperationException if `writer` does not mix in [[ByteSourceWriter]]. */
	def putDeferredByteSources(writer: Serializer.Writer, sources: IArray[ByteSource]): Unit = writer match {
		case capable: ByteSourceWriter => capable.putDeferredByteSources(sources)
		case _ => throw new UnsupportedOperationException(s"${writer.getClass.getName} does not implement ByteSourceWriter")
	}
}

/** Package-private capability sub-trait enabling inline-staged payloads (such as Tag `1` `RecordBatch.EncodedInline`) to enqueue nested [[ByteSource]]s onto the enclosing transport trailing stream with zero extra control-package bytes. */
private[cluster] trait InlineStagedByteSourceWriter { this: Serializer.Writer =>

	/** Enqueues pre-captured non-empty nested [[ByteSource]] instances directly onto the trailing stream without writing additional control-frame headers.
	 * @param sources the non-empty [[ByteSource]] instances already accounted for by inline length placeholders.
	 * @throws Serializer.SerializationException if any element has `size <= 0L`. */
	private[cluster] def enqueueOutOfLineByteSources(sources: IArray[ByteSource]): Unit
}
