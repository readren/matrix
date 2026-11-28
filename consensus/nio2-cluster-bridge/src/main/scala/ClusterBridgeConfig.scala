package readren.consensus
package nio2

import readren.common.{ByteSink, Maybe}
import readren.consensus.protocol.Record
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.misc.{DualEndedCircularStorage, RingLength}
import readren.nexus.cluster.serialization.{AllocationLimits, ProtocolVersion}
import readren.sequencer.MilliDuration

import java.nio.channels.AsynchronousChannelGroup

/** Strategy controlling whether an outbound record batch is serialized unstaged during [[PipelinedTransmitter]] control serialization or pre-encoded (staged) per record prior to placement, and which execution context performs that pre-encoding.\
 * Staged strategies pre-encode individual records into immutable [[EncodedRecord]] chunks, assemble them zero-copy into an [[EncodedRecordBatch]], and place the assembled batch either inline within the control package ([[RecordBatch.EncodedInline]], [[RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR]]) or out-of-line as a trailing [[readren.common.ByteSource]] stream ([[RecordBatch.EncodedOutOfLine]], [[RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR]]) according to [[ClusterBridgeConfig.maxInlineBatchBytesForPeer]].\
 * Because each record is pre-encoded independently for cross-follower reuse and exact sizing, staged strategies use isolated per-record reference-deduplication scopes (reset at every record boundary) rather than sharing the enclosing message's deduplication table.\
 * Per-record encoding cache: when [[ClusterBridgeConfig.encodedRecordCacheMaxBytes]] is positive, both staged strategies reuse cached [[EncodedRecord]] entries on the participant's sequencer across unaligned follower batches and pre-encode only cache misses (whereas [[Unstaged]] bypasses the cache). Under [[StagedOnCodecExecutor]], concurrent follower misses for the same record coalesce into a single off-sequencer encoding, and a batch whose records are all cache hits is assembled synchronously on the sequencer with zero executor hops.*/
enum RecordBatchEncodingStrategy {
	/** Passed as [[RecordBatch.Records]] directly to [[PipelinedTransmitter.transmit]] without pre-encoding or staging heap-chunk allocation, and serialized inline within the enclosing message's reference-deduplication scope ([[RecordBatch.ENCLOSING_INLINE_ARRAY_DISCRIMINATOR]]).\
	 * In [[Nio2ClusterBridgeCdm.Nio2ClusterBridge]], [[PipelinedTransmitter]] offloads the resulting control-package serialization onto the bridge's off-sequencer codec executor, avoiding the extra pre-encoding completion round-trip back to the sequencer.\
	 * The record batch itself never spills to a trailing stream and fails fast on control-package ring overflow, although any [[readren.common.ByteSource]] fields embedded inside commands still stream out-of-line.*/
	case Unstaged
	/** Pre-encodes records synchronously on the participant's sequencer in isolated per-record reference-deduplication scopes, assembles them zero-copy into an [[EncodedRecordBatch]], and places the batch inline ([[RecordBatch.EncodedInline]], [[RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR]]) or out-of-line ([[RecordBatch.EncodedOutOfLine]], [[RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR]]) according to [[ClusterBridgeConfig.maxInlineBatchBytesForPeer]].*/
	case StagedOnSequencer
	/** Pre-encodes records asynchronously on the bridge's off-sequencer codec executor in isolated per-record reference-deduplication scopes, then returns to the participant's sequencer for zero-copy assembly into an [[EncodedRecordBatch]] and inline ([[RecordBatch.EncodedInline]], [[RecordBatch.ISOLATED_INLINE_SLICE_DISCRIMINATOR]]) or out-of-line ([[RecordBatch.EncodedOutOfLine]], [[RecordBatch.ISOLATED_OUT_OF_LINE_STREAM_DISCRIMINATOR]]) placement according to [[ClusterBridgeConfig.maxInlineBatchBytesForPeer]].*/
	case StagedOnCodecExecutor
}

/** Operational configuration for the NIO2 cluster transport bridge.
 * @param sizeOfBuffersInRing byte capacity of each direct buffer allocated by each [[DualEndedCircularStorage]] used for both transmission and reception. The [[PipelinedTransmitter]] uses two [[DualEndedCircularStorage]] and the [[Receiver]] uses one. [[DualEndedCircularStorage]] instances are used only for the control package (the inline part of the wired message).
 * @param maxRingLengthForTransmission maximum number of direct buffers allowed in each of the two [[DualEndedCircularStorage]] of the [[PipelinedTransmitter]].
 * @param maxRingLengthForReception maximum number of direct buffers allowed in the [[DualEndedCircularStorage]] of the [[Receiver]].
 * @param minRingLengthOnIdle minimum number of direct buffers preserved in the [[DualEndedCircularStorage]] instances when the channel is idle. Applies for both, transmission and reception.
 * @param streamTransferBufferCapacity byte capacity of the direct buffer used for the trailing stream (out-of-line part of the message). Applies to both, transmission and reception.
 * @param maxGatheringBuffers maximum number of [[java.nio.ByteBuffer]] entries submitted per gathering socket write call in [[PipelinedTransmitter]].
 * @param allocationLimits limits enforced on dynamic memory allocations during serialization.
 * @param supportedVersions set of protocol versions supported by this participant, exchanged during handshakes to negotiate the highest mutually supported version.
 * @param connectTimeout maximum duration to await asynchronous peer TCP channel establishment.
 * @param fastRpcTimeout maximum duration to await responses for low-latency control and replication RPCs \
 * (`HowAreYou`, `RequestBallot`, `AppendRecords`, `PermitQuiescence`); enforced via [[watchdogTickInterval]] and must be positive.
 * @param snapshotRpcTimeout maximum duration to await completion of streaming state machine snapshot installations \
 * (`InstallSnapshot`); enforced via [[watchdogTickInterval]] and must be positive.
 * @param clientRpcTimeout maximum duration to await completion of client command and electorate mutations.
 * @param receiverTimeout maximum duration to await inbound network frames before timing out.
 * @param writeTimeout maximum duration to await completion of stalled outbound socket write operations under the coarse watchdog before failing the connection.
 * @param watchdogTickInterval coarse periodic watchdog tick period used by [[readren.sequencer.SchedulingExtension]] to advance [[readren.nexus.cluster.channel.CoarseClock]] and enforce outbound peer RPC timeouts ([[fastRpcTimeout]], [[snapshotRpcTimeout]]) alongside stalled handshakes, reads, and writes using a `ceil(timeoutMs / tickMs) + 1` tick threshold without per-operation kernel or sequencer timers.
 * @param channelGroup optional caller-injected [[AsynchronousChannelGroup]] shared across sockets; when [[Maybe.empty]], the bridge creates and owns a fixed daemon pool sized by [[channelGroupThreadCount]].
 * @param channelGroupThreadCount number of fixed daemon platform threads allocated when [[channelGroup]] is [[Maybe.empty]] (default `2`, preserving OpenJDK `isFixed = true`).
 * @param quiescenceAuthorizationRetryDelay backoff delay before retrying quiescence authorization upon transport rejection.
 * @param unreachableFollowersRetryDelay backoff delay before retrying replication to unreachable cluster peers.
 * @param retirementDriveRetryDelay backoff delay between subsequent retirement drive attempts.
 * @param replicationLoopRetryDelay delay before retrying failed replication loops on active leaders.
 * @param recordBatchEncodingSelector function selecting the [[RecordBatchEncodingStrategy]] for outbound [[ClusterWireProtocol.AppendRecords]] and [[ClusterWireProtocol.InstallSnapshot]] batches; empty batches are always normalized to [[RecordBatchEncodingStrategy.Unstaged]].
 * @param stagedBatchInlineThreshold threshold determining whether the batch field of a staged [[ClusterWireProtocol.AppendRecords]] or [[ClusterWireProtocol.InstallSnapshot]] message is wired inline (within the control package) or out-of-line (in the trailing stream) when encoded using [[RecordBatchEncodingStrategy.StagedOnSequencer]] or [[RecordBatchEncodingStrategy.StagedOnCodecExecutor]] (batches using [[RecordBatchEncodingStrategy.Unstaged]] are always wired inline). Measured in circular buffers needed in the transmitter ring to hold the entire control package (the whole message except any streamed snapshot byte source of `InstallSnapshot`). A staged batch is wired inline if that control package fits within this many transmitter ring buffers and also within both the local transmitter ring and the remote receiver ring. Values exceeding [[maxRingLengthForTransmission]] are clamped to [[maxRingLengthForTransmission]]. Default is twice the default [[minRingLengthOnIdle]].
 * @param batchCodecParallelism number of worker threads in the bridge's off-sequencer record-batch codec executor.
 * @param inboundStagingAllocator [[ByteSink.Allocator]] provisioned to [[Receiver]] instances for staging inbound out-of-line byte streams.
 * @param encodedRecordCacheMaxBytes maximum aggregate skeleton bytes retained in the per-record encoding cache (`0L` disables per-record caching).
 * @param maxInFlightClientRequestsPerConnection maximum number of concurrent in-flight client RPCs admitted per inbound client connection before reception pauses to apply TCP backpressure; must be at least 1.*/
final case class ClusterBridgeConfig(
	sizeOfBuffersInRing: Int = 8192,
	maxRingLengthForTransmission: RingLength = PipelinedTransmitter.DEFAULT_RING_MAX_LENGTH,
	maxRingLengthForReception: RingLength = Receiver.DEFAULT_RING_MAX_LENGTH,
	minRingLengthOnIdle: RingLength = ClusterBridgeConfig.DefaultRingMinLengthOnIdle,
	streamTransferBufferCapacity: Int = PipelinedTransmitter.DEFAULT_STREAM_TRANSFER_BUFFER_CAPACITY,
	maxGatheringBuffers: Int = PipelinedTransmitter.DEFAULT_MAX_GATHERING_BUFFERS,
	allocationLimits: AllocationLimits = AllocationLimits.Default,
	supportedVersions: Set[ProtocolVersion] = Set(ProtocolVersion.OF_THIS_PROJECT),
	connectTimeout: MilliDuration = 5000L,
	fastRpcTimeout: MilliDuration = 2000L,
	snapshotRpcTimeout: MilliDuration = 30000L,
	clientRpcTimeout: MilliDuration = 5000L,
	receiverTimeout: MilliDuration = 60000L,
	writeTimeout: MilliDuration = 5000L,
	watchdogTickInterval: MilliDuration = 250L,
	channelGroup: Maybe[AsynchronousChannelGroup] = Maybe.empty,
	channelGroupThreadCount: Int = 2,
	quiescenceAuthorizationRetryDelay: MilliDuration = 200L,
	unreachableFollowersRetryDelay: MilliDuration = 500L,
	retirementDriveRetryDelay: MilliDuration = 500L,
	replicationLoopRetryDelay: MilliDuration = 100L,
	recordBatchEncodingSelector: IArray[Record] => RecordBatchEncodingStrategy = ClusterBridgeConfig.DefaultRecordBatchEncodingSelector,
	stagedBatchInlineThreshold: RingLength = ClusterBridgeConfig.DefaultStagedBatchInlineThreshold,
	batchCodecParallelism: Int = ClusterBridgeConfig.DefaultBatchCodecParallelism,
	inboundStagingAllocator: ByteSink.Allocator = ClusterBridgeConfig.DefaultInboundStagingAllocator,
	encodedRecordCacheMaxBytes: Long = ClusterBridgeConfig.DefaultEncodedRecordCacheMaxBytes,
	maxInFlightClientRequestsPerConnection: Int = ClusterBridgeConfig.DefaultMaxInFlightClientRequestsPerConnection
) {
	require(sizeOfBuffersInRing > Receiver.FRAME_HEADER_MAX_SIZE, s"sizeOfBuffersInRing ($sizeOfBuffersInRing) must exceed FRAME_HEADER_MAX_SIZE (${Receiver.FRAME_HEADER_MAX_SIZE})")
	require(maxRingLengthForTransmission.toLong * sizeOfBuffersInRing.toLong <= Int.MaxValue, s"Aggregate transmitter circular buffer capacity (${maxRingLengthForTransmission.toLong * sizeOfBuffersInRing.toLong} bytes) exceeds Int.MaxValue")
	require(maxRingLengthForReception.toLong * sizeOfBuffersInRing.toLong <= Int.MaxValue, s"Aggregate receiver circular buffer capacity (${maxRingLengthForReception.toLong * sizeOfBuffersInRing.toLong} bytes) exceeds Int.MaxValue")
	require(streamTransferBufferCapacity > 0, s"streamTransferBufferCapacity must be positive, got $streamTransferBufferCapacity")
	require(maxGatheringBuffers >= 2, s"maxGatheringBuffers must be at least 2, got $maxGatheringBuffers")
	require(batchCodecParallelism >= 1, s"batchCodecParallelism must be at least 1, got $batchCodecParallelism")
	require(encodedRecordCacheMaxBytes >= 0L, s"encodedRecordCacheMaxBytes must be non-negative, got $encodedRecordCacheMaxBytes")
	require(connectTimeout > 0L, s"connectTimeout must be positive, got $connectTimeout")
	require(fastRpcTimeout > 0L, s"fastRpcTimeout must be positive, got $fastRpcTimeout")
	require(snapshotRpcTimeout > 0L, s"snapshotRpcTimeout must be positive, got $snapshotRpcTimeout")
	require(receiverTimeout > 0L, s"receiverTimeout must be positive, got $receiverTimeout")
	require(writeTimeout > 0L, s"writeTimeout must be positive, got $writeTimeout")
	require(watchdogTickInterval > 0L, s"watchdogTickInterval must be positive, got $watchdogTickInterval")
	require(channelGroupThreadCount >= 1, s"channelGroupThreadCount must be at least 1, got $channelGroupThreadCount")
	require(maxInFlightClientRequestsPerConnection >= 1, s"maxInFlightClientRequestsPerConnection must be at least 1, got $maxInFlightClientRequestsPerConnection")

	/** Maximum control package payload bytes that the local [[PipelinedTransmitter]] can serialize into its circular buffer ring. */
	val localTransmitterControlCapacity: Int = maxRingLengthForTransmission * sizeOfBuffersInRing

	/** Maximum single-frame control package payload bytes guaranteed to fit in the local [[Receiver]]'s circular buffer ring, delegated to [[Receiver.maxSingleFramePackagePayloadBytes]]. */
	val localReceiverControlCapacity: Int = Receiver.maxSingleFramePackagePayloadBytes(maxRingLengthForReception, sizeOfBuffersInRing)

	/** Effective number of transmitter circular buffers permitted for a single inline control package (`min(stagedBatchInlineThreshold, maxRingLengthForTransmission)`). */
	val effectiveStagedBatchInlineThreshold: RingLength = RingLength.min(stagedBatchInlineThreshold, maxRingLengthForTransmission)

	/** Local transmitter control-package byte ceiling imposed by [[effectiveStagedBatchInlineThreshold]]. */
	val localInlineTransmitterControlCapacity: Int = effectiveStagedBatchInlineThreshold * sizeOfBuffersInRing

	/** Computes the maximum byte size of a pre-encoded batch that may be inlined into a control package sent to a peer advertising `remoteMaxInboundControlPackageBytes`, subtracting `envelopeBytes` for the enclosing message's non-batch fields and framing slack.
	 * @param remoteMaxInboundControlPackageBytes the receiver control package byte capacity advertised by the remote peer during handshake.
	 * @param envelopeBytes the serialized byte footprint (plus buffer-boundary alignment slack) of all non-batch fields in the enclosing control package.
	 * @return the maximum byte length of an [[EncodedRecordBatch]] that can be placed inline on this connection.*/
	def maxInlineBatchBytesForPeer(remoteMaxInboundControlPackageBytes: Int, envelopeBytes: Int): Int = {
		val negotiatedControlCapacity = math.min(localInlineTransmitterControlCapacity, math.max(0, remoteMaxInboundControlPackageBytes))
		math.max(0L, negotiatedControlCapacity.toLong - math.max(0, envelopeBytes).toLong).toInt
	}
}

object ClusterBridgeConfig {
	/** Default minimum number of direct buffers preserved per circular storage ring when idle. */
	val DefaultRingMinLengthOnIdle: RingLength = RingLength(2)

	/** Default transmitter-ring buffer-count threshold for staging pre-encoded batches inline in control packages (`DefaultRingMinLengthOnIdle * 2`). */
	val DefaultStagedBatchInlineThreshold: RingLength = RingLength(DefaultRingMinLengthOnIdle * 2)

	/** Default selector: [[RecordBatchEncodingStrategy.Unstaged]] for empty batches and [[RecordBatchEncodingStrategy.StagedOnCodecExecutor]] for all non-empty batches.*/
	val DefaultRecordBatchEncodingSelector: IArray[Record] => RecordBatchEncodingStrategy =
		batch => if batch.isEmpty then RecordBatchEncodingStrategy.Unstaged else RecordBatchEncodingStrategy.StagedOnCodecExecutor

	/** Default number of worker threads in the off-sequencer batch codec executor. */
	val DefaultBatchCodecParallelism: Int = math.max(2, Runtime.getRuntime.availableProcessors() / 2)

	/** Default inbound staging allocator keeping streams up to 4 MiB in heap memory before spilling to temporary disk files. */
	val DefaultInboundStagingAllocator: ByteSink.Allocator =
		new ByteSink.DefaultAllocator(inMemoryThreshold = 4 * 1024 * 1024)

	/** Default maximum aggregate skeleton bytes cached for per-record reuse across followers (32 MiB). */
	val DefaultEncodedRecordCacheMaxBytes: Long = 32L * 1024L * 1024L

	/** Default maximum number of concurrent in-flight client RPCs admitted per inbound client connection before reception pauses for TCP backpressure. */
	val DefaultMaxInFlightClientRequestsPerConnection: Int = 64

	val Default: ClusterBridgeConfig = ClusterBridgeConfig()
}
