package readren.nexus
package cluster.serialization

import readren.common.ByteSource

/** Capability sub-trait for [[Deserializer.Reader]] implementations that support strict out-of-line [[ByteSource]] deserialization.
 *
 * ==Caller and Deserializer Contract==
 *  - '''Deferred read-side readiness:''' A [[Deserializer]] must never open, read, inspect, or dereference elements of any [[ByteSource]] (or the deferred `IArray[ByteSource]` returned by [[readDeferredByteSources]]) during `deserialize`, because deferred slots are populated during trailing-stream reception prior to message delivery; it may query `source.size` only on handles returned by [[readByteSource]] and store handles in the constructed message. When receiving via [[cluster.channel.Receiver.receiveWithResources]] or [[cluster.channel.Receiver.receiveWithAttachmentAndResources]], [[cluster.channel.Receiver]] transfers ownership of all staged non-empty [[ByteSource]] handles in a [[cluster.channel.Receiver.StagedResources]] handle so the post-delivery owner can close all unconsumed resources uniformly; plain [[cluster.channel.Receiver.receive]] and [[cluster.channel.Receiver.receiveWithAttachment]] reject messages that stage non-empty [[ByteSource]] handles with [[cluster.channel.Receiver.UnexpectedStagedResourceException]] before allocating staging sinks.
 *
 * ==Implementation Contract==
 *  - '''Matched framing symmetry:''' Paired [[ByteSourceWriter]] and [[ByteSourceReader]] implementations must agree on control-frame length headers and trailing-stream staging across all hooks.
 *  - '''Validation and allocation bounds:''' Implementations must reject negative lengths with [[Deserializer.NegativeLengthException]] and declared sizes exceeding `allocationLimits.maxByteSourceBytes` with [[Deserializer.AllocationThresholdExceededException]] before allocating staging buffers or files; bundle counts must be validated via [[Deserializer.Reader.validateCollectionLength]]. */
trait ByteSourceReader { this: Deserializer.Reader =>

	/** Deserializes a single [[ByteSource]] handle by reading its declared byte length from the control frame and staging non-empty payloads out-of-line.
	 * @return a deferred [[ByteSource]] handle whose bytes are populated before message delivery.
	 * @throws Deserializer.NegativeLengthException if the decoded length is negative.
	 * @throws Deserializer.AllocationThresholdExceededException if the declared length exceeds `allocationLimits.maxByteSourceBytes`. */
	def readByteSource(): ByteSource

	/** Deserializes a bundle of non-empty deferred [[ByteSource]] handles whose individual byte lengths arrive in self-framed trailing substreams.
	 * The returned array's slots are populated asynchronously during trailing-stream reception prior to message delivery; deserializers must store the array without dereferencing its elements inside `deserialize`.
	 * @return an immutable array of deferred [[ByteSource]] handles populated before message delivery.
	 * @throws Deserializer.NegativeLengthException if the count is negative.
	 * @throws Deserializer.AllocationThresholdExceededException if the count exceeds `allocationLimits.maxCollectionElements`. */
	def readDeferredByteSources(): IArray[ByteSource]
}

object ByteSourceReader {

	/** Dispatches [[ByteSourceReader.readByteSource]] when `reader` mixes in [[ByteSourceReader]].
	 * @param reader the source [[Deserializer.Reader]].
	 * @return the deserialized [[ByteSource]] handle.
	 * @throws UnsupportedOperationException if `reader` does not mix in [[ByteSourceReader]]. */
	def readByteSource(reader: Deserializer.Reader): ByteSource = reader match {
		case capable: ByteSourceReader => capable.readByteSource()
		case _ => throw new UnsupportedOperationException(s"${reader.getClass.getName} does not implement ByteSourceReader")
	}

	/** Dispatches [[ByteSourceReader.readDeferredByteSources]] when `reader` mixes in [[ByteSourceReader]].
	 * @param reader the source [[Deserializer.Reader]].
	 * @return the deserialized array of deferred [[ByteSource]] handles.
	 * @throws UnsupportedOperationException if `reader` does not mix in [[ByteSourceReader]]. */
	def readDeferredByteSources(reader: Deserializer.Reader): IArray[ByteSource] = reader match {
		case capable: ByteSourceReader => capable.readDeferredByteSources()
		case _ => throw new UnsupportedOperationException(s"${reader.getClass.getName} does not implement ByteSourceReader")
	}
}

/** Package-private capability sub-trait enabling [[NestedScopeReader]] to forward nested [[ByteSource]] staging requests to the enclosing transport reader without reading payload bytes inline. */
private[cluster] trait InlineStagedByteSourceReader { this: Deserializer.Reader =>

	/** Stages an out-of-line [[ByteSource]] of `declaredSize` bytes on the enclosing transport reader.
	 * @param declaredSize the already-decoded byte length (`>= 0L`).
	 * @return the deferred [[ByteSource]] handle.
	 * @throws Deserializer.NegativeLengthException if `declaredSize < 0L`.
	 * @throws Deserializer.AllocationThresholdExceededException if `declaredSize > allocationLimits.maxByteSourceBytes`. */
	private[cluster] def stageOutOfLineByteSource(declaredSize: Long): ByteSource

	/** Stages a bundle of `count` deferred [[ByteSource]] handles on the enclosing transport reader.
	 * @param count the already-validated bundle element count (`>= 0`).
	 * @return the deferred [[ByteSource]] array populated before message delivery. */
	private[cluster] def stageDeferredByteSources(count: Int): IArray[ByteSource]
}
