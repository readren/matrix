package readren.nexus
package cluster.channel

/** Shared monotonic coarse-tick source driving allocation-free watchdog timeout checks via [[ChannelIoWatchdogMonitor]].\
 * Tick value `0L` is permanently reserved as the idle/inactive progress-stamp sentinel; [[currentTick]] initializes at `1L` and wraps back to `1L` on signed 64-bit overflow so active timestamps are always strictly positive. */
final class CoarseClock {

	/** Current monotonic coarse tick, written by the watchdog ticker (e.g., on `sequencer`) and read lock-free by NIO.2 I/O callbacks. */
	@volatile private var _currentTick: Long = 1L

	/** Returns the current monotonic coarse tick (`>= 1L`). */
	def currentTick: Long = _currentTick

	/** Advances [[currentTick]] by one step and returns the updated positive tick value.
	 * @return the newly advanced tick (`>= 1L`). */
	def advanceTick(): Long = {
		val candidate = _currentTick + 1L
		// Reserve 0L strictly as the idle/inactive sentinel on transport activity stamps.
		val next = if candidate <= 0L then 1L else candidate
		_currentTick = next
		next
	}
}
