package readren.consensus
package bridge.nio2

import readren.common.{BlockingIoExecutor, Maybe}
import readren.channel.nio2.{ChannelIoWatchdogMonitor, CoarseClock}
import readren.sequencer.{MilliDuration, SchedulingDoer}

import java.io.Closeable
import java.nio.channels.AsynchronousSocketChannel
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentHashMap, Executor, TimeoutException}
import scala.collection.mutable
import scala.util.control.NonFatal

/** Common socket-and-watchdog contract implemented by active peer transports and client connections monitored by [[ConnectionWatchdog]]. */
private[nio2] trait WatchedSocketChannel {
	def channel: AsynchronousSocketChannel
	def watchdogMonitor: ChannelIoWatchdogMonitor
}

/** Common cancellation contract implemented by [[ConnectionWatchdog.PendingHandshake]] so peer connections can cancel superseded outbound connect attempts or post-superseded waits without path-dependent [[ConnectionWatchdog]] types. */
private[nio2] trait CancellableHandshake {
	def tryComplete(): Boolean
	def takeChannel(): AsynchronousSocketChannel | Null
}

/** Companion object hosting handshake lifecycle state constants and tick-conversion helpers for [[ConnectionWatchdog]]. */
private[nio2] object ConnectionWatchdog {

	/** Handshake lifecycle state `0`: active and subject to [[ClusterBridgeConfig.connectTimeout]] watchdog expiration. */
	private inline val HandshakeActive = 0

	/** Handshake lifecycle state `1`: completed or torn down by normal handshake/error flow. */
	private inline val HandshakeCompleted = 1

	/** Handshake lifecycle state `2`: claimed and expired by the coarse watchdog sweep. */
	private inline val HandshakeTimedOut = 2

	/** Computes whole-tick threshold `ceil(timeoutMs / tickMs) + 1` so watchdog expiration never fires earlier than the configured millisecond bound (`actual >= expected`, firing within `[timeoutMs, timeoutMs + 2 * tickMs)` under steady ticking). */
	inline def timeoutToTicks(timeoutMs: MilliDuration, tickMs: MilliDuration): Long =
		((timeoutMs + tickMs - 1L) / tickMs) + 1L
}

/** Manages the shared [[CoarseClock]], periodic [[SchedulingExtension]] watchdog ticks, off-sequencer socket stall sweeps, and connect/handshake timeout registrations.
 * @param sequencer scheduling sequencer confining periodic ticks and [[PendingHandshake]] start.
 * @param bridgeConfig transport and timeout configuration governing tick intervals and expiration thresholds.
 * @param blockingIoExecutor executor running off-sequencer watchdog socket sweep and close operations.
 * @param isBridgeClosed predicate returning `true` once the owning bridge has begun shutting down.
 * @param onSequencerTick callback invoked on [[sequencer]] after advancing [[coarseClock]] on each tick. */
private[nio2] final class ConnectionWatchdog(
	sequencer: SchedulingDoer,
	bridgeConfig: ClusterBridgeConfig,
	blockingIoExecutor: Executor,
	isBridgeClosed: () => Boolean,
	onSequencerTick: Long => Unit
) {
	import ConnectionWatchdog.*

	/** Shared monotonic coarse tick clock advanced on [[sequencer]] and read lock-free by transport instances. */
	private val coarseClock: CoarseClock = new CoarseClock()

	/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.connectTimeout]] across TCP resolve/open/connect and version handshake. */
	val connectTimeoutTicks: Long = timeoutToTicks(bridgeConfig.connectTimeout, bridgeConfig.watchdogTickInterval)

	/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.receiverTimeout]] across stalled steady-state socket reads. */
	private val receiverTimeoutTicks: Long = timeoutToTicks(bridgeConfig.receiverTimeout, bridgeConfig.watchdogTickInterval)

	/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.writeTimeout]] across stalled steady-state socket writes. */
	private val writeTimeoutTicks: Long = timeoutToTicks(bridgeConfig.writeTimeout, bridgeConfig.watchdogTickInterval)

	/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.fastRpcTimeout]] across outbound low-latency control and replication RPCs. */
	val fastRpcTimeoutTicks: Long = timeoutToTicks(bridgeConfig.fastRpcTimeout, bridgeConfig.watchdogTickInterval)

	/** Coarse-tick threshold enforcing [[ClusterBridgeConfig.snapshotRpcTimeout]] across outbound [[ClusterWireSchema.InstallSnapshot]] RPCs. */
	val snapshotRpcTimeoutTicks: Long = timeoutToTicks(bridgeConfig.snapshotRpcTimeout, bridgeConfig.watchdogTickInterval)

	/** Single-flight guard preventing overlapping watchdog sweep tasks on [[blockingIoExecutor]]. */
	private val sweepInFlight: AtomicBoolean = new AtomicBoolean(false)

	/** Periodic fixed-delay [[SchedulingExtension]] schedule driving [[coarseClock]], cancelled on bridge shutdown. */
	private var watchdogSchedule: Maybe[sequencer.Schedule] = Maybe.empty

	/** Active in-flight connect/handshake registrations monitored by [[runSweep]] under [[connectTimeoutTicks]]. */
	private val trackedHandshakes: ConcurrentHashMap.KeySetView[PendingHandshake, java.lang.Boolean] =
		ConcurrentHashMap.newKeySet[PendingHandshake]()

	/** Attached steady-state peer transports monitored by [[runSweep]] for read/write stalls. */
	private val trackedPeerTransports: ConcurrentHashMap.KeySetView[WatchedSocketChannel, java.lang.Boolean] =
		ConcurrentHashMap.newKeySet[WatchedSocketChannel]()

	/** Connected client channels monitored by [[runSweep]] for read/write stalls. */
	private val trackedClientChannels: ConcurrentHashMap.KeySetView[WatchedSocketChannel, java.lang.Boolean] =
		ConcurrentHashMap.newKeySet[WatchedSocketChannel]()

	/** Lock-free tracking record representing an outbound connect attempt (starting prior to address resolution) or an inbound accepted handshake under [[connectTimeoutTicks]].\
	 * Pre-registering on [[sequencer]] before dispatching address resolution ensures even hanging DNS lookups expire on schedule and close any late-opened socket immediately. */
	final class PendingHandshake private[ConnectionWatchdog] (
		val deadlineTick: Long,
		private[ConnectionWatchdog] val onTimeout: TimeoutException => Unit
	) extends CancellableHandshake {
		/** Atomic state word (`HandshakeActive`, `HandshakeCompleted`, or `HandshakeTimedOut`) ensuring single-owner teardown vs. completion. */
		private val state: AtomicInteger = new AtomicInteger(HandshakeActive)

		/** Returns the internal handshake lifecycle state code (`0` = active, `1` = completed, `2` = timed out) for test diagnostics. */
		def currentState: Int = state.get

		/** Returns `true` while this handshake is still active (neither completed nor timed out). */
		def isActive: Boolean = state.get() == HandshakeActive

		private[ConnectionWatchdog] def compareStateAndSet(expectedValue: Int, newValue: Int): Boolean = state.compareAndSet(expectedValue, newValue)

		/** Cancellable socket slot populated once [[AsynchronousSocketChannel.open]] succeeds (or `null` if DNS/open has not completed yet). */
		private val channelRef: AtomicReference[AsynchronousSocketChannel | Null] = new AtomicReference(null)

		/** Binds `channel` as the cancellable socket tracked by this handshake. */
		def attachChannel(channel: AsynchronousSocketChannel): Unit = channelRef.set(channel)

		/** Atomically clears the tracked socket only if it still equals `expectedChannel`, returning `true` when cleared. */
		def detachChannelIfMatches(expectedChannel: AsynchronousSocketChannel): Boolean = channelRef.compareAndSet(expectedChannel, null)

		/** Atomically removes and returns the tracked socket (or `null` if none). */
		def takeChannel(): AsynchronousSocketChannel | Null = channelRef.getAndSet(null)

		/** Per-connection watchdog monitor passed to both [[Receiver]] and [[PipelinedTransmitter]] upon channel creation. */
		val watchdogMonitor: ChannelIoWatchdogMonitor = new ChannelIoWatchdogMonitor(coarseClock)

		/** Atomically transitions this handshake from active to completed and removes this record from [[trackedHandshakes]]; returns `false` if already completed or expired. */
		def tryComplete(): Boolean = {
			if state.compareAndSet(HandshakeActive, HandshakeCompleted) then {
				trackedHandshakes.remove(this)
				true
			} else {
				false
			}
		}
	}

	/** Returns the current monotonic coarse watchdog tick. */
	def currentTick: Long = coarseClock.currentTick

	/** Lazily starts the coarse periodic watchdog schedule on [[sequencer]].\
	 * Advances [[coarseClock]], dispatches [[runSweep]] onto [[blockingIoExecutor]] via [[BlockingIoExecutor.tryExecute]], and invokes [[onSequencerTick]] on [[sequencer]]. */
	def ensureStarted(): Unit = {
		assert(sequencer.isInSequence)
		if !isBridgeClosed() && watchdogSchedule.isEmpty then {
			val schedule = sequencer.newFixedDelaySchedule(bridgeConfig.watchdogTickInterval, bridgeConfig.watchdogTickInterval)
			watchdogSchedule = Maybe.some(schedule)
			sequencer.schedule(schedule) { _ =>
				if !isBridgeClosed() then {
					val now = coarseClock.advanceTick()
					if sweepInFlight.compareAndSet(false, true) then {
						if !BlockingIoExecutor.tryExecute(blockingIoExecutor, () => runSweep(now)) then {
							// Periodic watchdog sweeps are droppable on executor rejection; release the single-flight gate so a subsequent tick can retry.
							sweepInFlight.set(false)
						}
					}
					onSequencerTick(now)
				}
			}
		}
	}

	/** Registers a [[PendingHandshake]] expiring at `currentTick + connectTimeoutTicks` and optionally binds `initialChannelOrNull` before tracking begins. */
	def registerHandshake(initialChannelOrNull: AsynchronousSocketChannel | Null, onTimeout: TimeoutException => Unit): PendingHandshake = {
		val handshake = new PendingHandshake(
			deadlineTick = coarseClock.currentTick + connectTimeoutTicks,
			onTimeout = onTimeout
		)
		if initialChannelOrNull ne null then handshake.attachChannel(initialChannelOrNull)
		trackedHandshakes.add(handshake)
		handshake
	}

	/** Registers an active peer transport channel for read/write stall monitoring. */
	def trackPeerTransport(transport: WatchedSocketChannel): Unit = trackedPeerTransports.add(transport)

	/** Unregisters a detached peer transport channel from read/write stall monitoring. */
	def untrackPeerTransport(transport: WatchedSocketChannel): Unit = trackedPeerTransports.remove(transport)

	/** Registers a connected client channel for read/write stall monitoring. */
	def trackClientChannel(clientChannel: WatchedSocketChannel): Unit = trackedClientChannels.add(clientChannel)

	/** Unregisters a detached client channel from read/write stall monitoring. */
	def untrackClientChannel(clientChannel: WatchedSocketChannel): Unit = trackedClientChannels.remove(clientChannel)

	/** Cancels the periodic watchdog schedule, completes active handshakes while collecting their sockets into `socketsToClose`, and clears all tracking sets. */
	def stopAndCollectHandshakeChannels(socketsToClose: mutable.ArrayBuffer[Closeable]): Unit = {
		watchdogSchedule.foreach(sequencer.cancel)
		watchdogSchedule = Maybe.empty

		val hsIter = trackedHandshakes.iterator()
		while hsIter.hasNext do {
			val hs = hsIter.next()
			hs.tryComplete()
			val ch = hs.takeChannel()
			if ch ne null then socketsToClose.addOne(ch)
		}
		trackedHandshakes.clear()
		trackedPeerTransports.clear()
		trackedClientChannels.clear()
	}

	/** Off-sequencer watchdog sweep inspecting active [[trackedHandshakes]], [[trackedPeerTransports]], and [[trackedClientChannels]] and closing expired sockets directly on [[blockingIoExecutor]]. */
	private def runSweep(now: Long): Unit = {
		try {
			if !isBridgeClosed() then {
				val hsIter = trackedHandshakes.iterator()
				while hsIter.hasNext do {
					val hs = hsIter.next()
					if (now - hs.deadlineTick) >= 0L && hs.compareStateAndSet(HandshakeActive, HandshakeTimedOut) then {
						trackedHandshakes.remove(hs)
						val timeoutExc = new TimeoutException(s"Handshake timed out after ${bridgeConfig.connectTimeout}ms")
						hs.watchdogMonitor.markTimedOut(timeoutExc)
						val ch = hs.takeChannel()
						if ch ne null then try ch.close() catch { case NonFatal(_) => () }
						hs.onTimeout(timeoutExc)
					}
				}

				sweepChannels(trackedPeerTransports, now, "Peer")
				sweepChannels(trackedClientChannels, now, "Client")
			}
		} finally {
			sweepInFlight.set(false)
		}
	}

	/** Scans `channels` at coarse tick `now`, marking stalled read or write monitors as timed out and closing expired sockets directly on [[blockingIoExecutor]]. */
	private def sweepChannels(
		channels: ConcurrentHashMap.KeySetView[WatchedSocketChannel, java.lang.Boolean],
		now: Long,
		roleLabel: String
	): Unit = {
		val iterator = channels.iterator()
		while iterator.hasNext do {
			val monitoredChannel = iterator.next()
			val readExpired = monitoredChannel.watchdogMonitor.isReadExpired(now, receiverTimeoutTicks)
			val writeExpired = monitoredChannel.watchdogMonitor.isWriteExpired(now, writeTimeoutTicks)
			if readExpired || writeExpired then {
				channels.remove(monitoredChannel)
				if readExpired then {
					monitoredChannel.watchdogMonitor.markTimedOut(new TimeoutException(s"$roleLabel read timed out after ${bridgeConfig.receiverTimeout}ms"))
				}
				if writeExpired then {
					monitoredChannel.watchdogMonitor.markTimedOut(new TimeoutException(s"$roleLabel write timed out after ${bridgeConfig.writeTimeout}ms"))
				}
				try monitoredChannel.channel.close() catch { case NonFatal(_) => () }
			}
		}
	}
}
