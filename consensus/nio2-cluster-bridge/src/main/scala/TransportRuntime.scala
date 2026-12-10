package readren.consensus
package nio2

import readren.common.{BlockingIoExecutor, Maybe}
import readren.nexus.cluster.channel.{ChannelIoWatchdogMonitor, PipelinedTransmitter, Receiver}
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}

import java.io.Closeable
import java.net.{InetSocketAddress, SocketAddress}
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousServerSocketChannel, AsynchronousSocketChannel}
import java.util.concurrent.{Executor, ExecutorService, TimeUnit}
import scala.collection.mutable
import scala.util.control.NonFatal

/** Shared channel diagnostic context implementing both [[PipelinedTransmitter.Context]] and [[Receiver.Context]] for a single TCP socket.
 * @param myAddress local TCP socket address bound to the channel.
 * @param oPeerAddress optional remote TCP socket address when available.
 * @param channelId unique channel identifier carrying connection origin and remote address. */
private[nio2] final class ChannelTransportContext(
	override val myAddress: SocketAddress,
	override val oPeerAddress: Maybe[SocketAddress],
	override val channelId: ChannelId
) extends PipelinedTransmitter.Context, Receiver.Context {
	/** Formats the peer address for diagnostic logs, resolving the default-method diamond between [[PipelinedTransmitter.Context]] and [[Receiver.Context]]. */
	override def showPeerAddress: String = oPeerAddress.fold("unknown")(_.toString)
}

/** Paired [[Receiver]] and [[PipelinedTransmitter]] bound to a single NIO.2 socket channel.
 * @param receiver the single-flight [[Receiver]] reading wire messages from the socket.
 * @param transmitter the pipelined [[PipelinedTransmitter]] writing wire messages to the socket. */
private[nio2] final class TransportEndpoints[M](
	val receiver: Receiver,
	val transmitter: PipelinedTransmitter[M]
)

/** Owns the bridge's off-sequencer executors, [[AsynchronousChannelGroup]], transport endpoint factory, and asynchronous channel/executor teardown.
 * @param blockingIoExecutor executor dedicated to off-sequencer blocking socket lifecycle operations (`open`, `connect`, `close`) and address resolution.
 * @param batchCodecExecutorService worker pool dedicated to off-sequencer record-batch encoding/decoding and [[PipelinedTransmitter]] / [[Receiver]] serialization/deserialization offload.
 * @param channelGroup fixed-pool [[AsynchronousChannelGroup]] used for all server, peer, and client channels created by the owning bridge instance.
 * @param ownsChannelGroup `true` when the owning bridge created [[channelGroup]] and must shut it down on close; `false` for externally injected groups.
 * @param bridgeConfig transport, buffer-ring, and staging configuration governing created endpoints. */
private[nio2] final class TransportRuntime[M](
	val blockingIoExecutor: Executor,
	batchCodecExecutorService: ExecutorService,
	channelGroup: AsynchronousChannelGroup,
	ownsChannelGroup: Boolean,
	bridgeConfig: ClusterBridgeConfig
) {

	/** Non-shutdown-able [[Executor]] view of the batch-codec worker pool for off-sequencer codec tasks. */
	val batchCodecExecutor: Executor = batchCodecExecutorService

	/** Opens and binds a new [[AsynchronousServerSocketChannel]] on `bindAddress` registered with this runtime's channel group. */
	def openServerChannel(bindAddress: SocketAddress): AsynchronousServerSocketChannel =
		AsynchronousServerSocketChannel.open(channelGroup).bind(bindAddress)

	/** Opens a new [[AsynchronousSocketChannel]] registered with this runtime's channel group. */
	def openSocketChannel(): AsynchronousSocketChannel =
		AsynchronousSocketChannel.open(channelGroup)

	/** Guarantees closing `channel` off the caller thread via [[BlockingIoExecutor.executeAlways]] so the sequencer never executes blocking socket close I/O inline. */
	def closeChannelAsync(channel: Closeable | Null): Unit = {
		if channel ne null then {
			BlockingIoExecutor.executeAlways(
				blockingIoExecutor,
				() => try channel.close() catch { case NonFatal(_) => () }
			)
		}
	}

	/** Constructs a paired [[Receiver]] and [[PipelinedTransmitter]] for `socketChannel` sharing `watchdogMonitor`. */
	def createTransportEndpoints(
		socketChannel: AsynchronousSocketChannel,
		origin: ChannelOrigin,
		watchdogMonitor: ChannelIoWatchdogMonitor
	): TransportEndpoints[M] = {
		val localAddr = try socketChannel.getLocalAddress catch { case _: Throwable => new InetSocketAddress("127.0.0.1", 0) }
		val remoteAddr = try Maybe(socketChannel.getRemoteAddress) catch { case _: Throwable => Maybe.empty }
		val transportContext = new ChannelTransportContext(localAddr, remoteAddr, new ChannelId(origin, remoteAddr))

		val transmitter = new PipelinedTransmitter[M](
			socketChannel,
			transportContext,
			capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
			ringMaxLength = bridgeConfig.maxRingLengthForTransmission,
			ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
			streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
			maxGatheringBuffers = bridgeConfig.maxGatheringBuffers,
			serializationExecutor = Maybe.some(batchCodecExecutor),
			socketWriteObserver = watchdogMonitor
		)
		val receiver = new Receiver(
			socketChannel,
			transportContext,
			capacityOfBufferInRing = bridgeConfig.sizeOfBuffersInRing,
			ringMaxLength = bridgeConfig.maxRingLengthForReception,
			ringMinLengthOnIdle = bridgeConfig.minRingLengthOnIdle,
			allocationLimits = bridgeConfig.allocationLimits,
			byteSinkAllocator = bridgeConfig.inboundStagingAllocator,
			streamTransferBufferCapacity = bridgeConfig.streamTransferBufferCapacity,
			pipelinedContinuationExecutor = Maybe.some(batchCodecExecutor),
			blockingIoExecutor = blockingIoExecutor,
			socketReadObserver = watchdogMonitor
		)
		new TransportEndpoints[M](receiver, transmitter)
	}

	/** Shuts down the batch-codec executor pool and schedules off-sequencer closure of `socketsToClose` followed by any bridge-owned channel group. */
	def shutdown(socketsToClose: mutable.ArrayBuffer[Closeable]): Unit = {
		batchCodecExecutorService.shutdown()
		if socketsToClose.nonEmpty || ownsChannelGroup then {
			// Close every channel before shutting down a bridge-owned channelGroup so callbacks unwind cleanly off the sequencer.
			BlockingIoExecutor.executeAlways(
				blockingIoExecutor,
				() => {
					for ch <- socketsToClose do {
						try ch.close() catch { case NonFatal(_) => () }
					}
					if ownsChannelGroup then {
						try {
							channelGroup.shutdown()
							if !channelGroup.awaitTermination(500L, TimeUnit.MILLISECONDS) then {
								channelGroup.shutdownNow()
							}
						} catch {
							case NonFatal(_) => ()
						}
					}
				}
			)
		}
	}
}
