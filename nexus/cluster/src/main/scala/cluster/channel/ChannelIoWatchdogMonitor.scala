package readren.nexus
package cluster.channel

import readren.common.Maybe

import java.nio.channels.{AsynchronousCloseException, ClosedChannelException}
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference

/** Per-connection coarse-watchdog state tracking socket read/write progress, monotonic outbound write activity, and watchdog [[TimeoutException]] translation.\
 * Designed to be instantiated once per socket connection and passed as both [[SocketReadObserver]] to [[Receiver]] and [[SocketWriteObserver]] to [[PipelinedTransmitter]], [[Transmitter]], or [[SequentialTransmitter]].\
 * Correlating [[activeReadStartTick]] with [[lastWriteActivityTick]] prevents false read timeouts on duplex connections while long outbound chunk transfers delay the peer's response—without relying on periodic sweep sampling of transient in-flight write states.
 * @param clock the shared [[CoarseClock]] providing monotonic positive tick stamps (`>= 1L`). */
final class ChannelIoWatchdogMonitor(val clock: CoarseClock) extends SocketReadObserver, SocketWriteObserver {

	/** Coarse tick at which the currently in-flight physical socket read started, or `0L` when no physical read is armed. */
	@volatile private var _activeReadStartTick: Long = 0L

	/** Coarse tick at which the currently in-flight physical socket write started, or `0L` when no physical write is pending. */
	@volatile private var _activeWriteStartTick: Long = 0L

	/** Monotonic coarse tick of the most recent outbound socket write start or completion (`>= 1L`), or `0L` before any write.\
	 * Never reset to `0L` between chunks so periodic watchdog sweeps never miss brief loopback writes between slow disk-reader pauses. */
	@volatile private var _lastWriteActivityTick: Long = 0L

	/** Earliest [[TimeoutException]] recorded by an external watchdog before closing the channel, used to translate subsequent NIO.2 close exceptions or Windows IOCP EOFs. */
	private val _timedOutCause: AtomicReference[TimeoutException | Null] = new AtomicReference(null)

	/** Returns the [[CoarseClock]] tick when the active physical socket read started, or `0L` when idle/paused. */
	def activeReadStartTick: Long = _activeReadStartTick

	/** Returns the [[CoarseClock]] tick when the active physical socket write started, or `0L` when idle/between chunks. */
	def activeWriteStartTick: Long = _activeWriteStartTick

	/** Returns the [[CoarseClock]] tick of the latest outbound socket write start or successful completion, or `0L` if no write has occurred. */
	def lastWriteActivityTick: Long = _lastWriteActivityTick

	/** Records [[TimeoutException]] as the timeout cause if none has been recorded yet.\
	 * Must be called before closing the socket channel so subsequent NIO.2 failure/EOF callbacks observe `cause`.
	 * @param cause the [[TimeoutException]] explaining the read, write, or handshake stall. */
	def markTimedOut(cause: TimeoutException): Unit = {
		_timedOutCause.compareAndSet(null, cause)
	}

	/** Checks whether an armed socket read has been stalled without inbound completion or outbound write activity for at least `readTimeoutTicks`.
	 * @param currentTick the current [[CoarseClock.currentTick]] sampled by the watchdog sweep.
	 * @param readTimeoutTicks whole-tick read timeout threshold (`ceil(timeoutMs / tickMs) + 1`).
	 * @return `true` if a physical read is active and both `readStart` and `lastWriteActivityTick` have aged past `readTimeoutTicks`. */
	def isReadExpired(currentTick: Long, readTimeoutTicks: Long): Boolean = {
		val readStart = _activeReadStartTick
		if readStart == 0L then false
		else {
			val effectiveReadStart = math.max(readStart, _lastWriteActivityTick)
			(currentTick - effectiveReadStart) >= readTimeoutTicks
		}
	}

	/** Checks whether an in-flight physical socket write has been stalled for at least `writeTimeoutTicks`.
	 * @param currentTick the current [[CoarseClock.currentTick]] sampled by the watchdog sweep.
	 * @param writeTimeoutTicks whole-tick write timeout threshold (`ceil(timeoutMs / tickMs) + 1`).
	 * @return `true` if a physical write is active and has aged past `writeTimeoutTicks`. */
	def isWriteExpired(currentTick: Long, writeTimeoutTicks: Long): Boolean = {
		val writeStart = _activeWriteStartTick
		writeStart != 0L && (currentTick - writeStart) >= writeTimeoutTicks
	}

	override def onSocketReadStarted(): Unit = {
		_activeReadStartTick = clock.currentTick
	}

	override def onSocketReadCompleted(): Unit = {
		_activeReadStartTick = 0L
	}

	override def onSocketReadFailed(cause: Throwable): Throwable = {
		_activeReadStartTick = 0L
		translateCloseIfTimedOut(cause)
	}

	override def externalReadTerminationCause(): Maybe[Throwable] =
		Maybe(_timedOutCause.get())

	override def onSocketWriteStarted(): Unit = {
		val tick = clock.currentTick
		_activeWriteStartTick = tick
		_lastWriteActivityTick = tick
	}

	override def onSocketWriteCompleted(): Unit = {
		_lastWriteActivityTick = clock.currentTick
		_activeWriteStartTick = 0L
	}

	override def onSocketWriteFailed(cause: Throwable): Throwable = {
		// Clear in-flight state without advancing _lastWriteActivityTick so failed writes never postpone read timeout detection.
		_activeWriteStartTick = 0L
		translateCloseIfTimedOut(cause)
	}

	/** Translates [[AsynchronousCloseException]] or [[ClosedChannelException]] into the recorded watchdog [[TimeoutException]] when [[markTimedOut]] has fired. */
	private def translateCloseIfTimedOut(cause: Throwable): Throwable = {
		val timeoutExc = _timedOutCause.get()
		if (timeoutExc ne null) && (cause.isInstanceOf[AsynchronousCloseException] || cause.isInstanceOf[ClosedChannelException]) then timeoutExc
		else cause
	}
}
