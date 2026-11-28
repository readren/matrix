package readren.common
package collections

import scala.reflect.ClassTag

object ShortSequenceRingMap {
	/** Minimum backing array capacity allocated for a [[ShortSequenceRingMap]] instance. */
	inline val MinCapacity = 8

	/** Default initial backing array capacity allocated when `initialCapacity` is omitted. */
	inline val DefaultInitialCapacity = 8

	/** Maximum backing array capacity (`2^15`), bounding the active sequence window to `32,768` entries so signed 16-bit half-space disambiguation holds cleanly without wrap-around ambiguity. */
	inline val MaxCapacity = 1 << 15

	private def ceilingPowerOfTwo(n: Int): Int = {
		if n <= MinCapacity then MinCapacity
		else if n >= MaxCapacity then MaxCapacity
		else {
			val highest = Integer.highestOneBit(n)
			if highest == n then n else highest << 1
		}
	}
}

/** A zero-allocation sliding-window ring map for monotonically assigned primitive `Short` keys and non-null reference values. \
 * Assigns consecutive 16-bit sequence keys via [[putNext]], indexes values directly with `key & mask` in a power-of-two array up to [[ShortSequenceRingMap.MaxCapacity]] (`32,768`), dynamically grows as the live window span widens, shrinks back to its initial retained capacity when emptied, and evicts the pinned head entry if the active window reaches `MaxCapacity`.
 * @param initialCapacity requested minimum initial slot capacity (rounded up to a power of two in `[MinCapacity, MaxCapacity]`).
 * @param initialNextKey first `Short` sequence key assigned by [[putNext]] (default `0`).
 * @tparam V the non-null reference value type stored in the ring map. */
final class ShortSequenceRingMap[V <: AnyRef](
	initialCapacity: Int = ShortSequenceRingMap.DefaultInitialCapacity,
	initialNextKey: Short = 0.toShort
) {
	require(initialCapacity > 0, s"initialCapacity must be positive, got $initialCapacity")

	private val minRetainedCapacity: Int = ShortSequenceRingMap.ceilingPowerOfTwo(initialCapacity)
	private var capacity: Int = minRetainedCapacity
	private var mask: Int = capacity - 1
	private var values: Array[AnyRef | Null] = new Array[AnyRef | Null](capacity)

	/** Unsigned 16-bit key of the oldest live entry when [[liveCount]] is positive, or equal to [[tailId]] when empty. */
	private var headId: Int = initialNextKey & 0xffff
	/** Unsigned 16-bit key that will be assigned to the next entry inserted by [[putNext]]. */
	private var tailId: Int = headId
	private var liveCount: Int = 0

	/** Returns the number of live entries currently stored in this ring map. */
	def size: Int = liveCount

	/** Returns `true` if this ring map contains no live entries. */
	def isEmpty: Boolean = liveCount == 0

	/** Returns `true` if this ring map contains at least one live entry. */
	def nonEmpty: Boolean = liveCount > 0

	/** Returns the `Short` key that will be assigned to the next entry inserted by [[putNext]]. */
	def nextKey: Short = tailId.toShort

	/** Returns the `Short` key of the oldest live entry (equal to [[nextKey]] when empty). */
	def headKey: Short = headId.toShort

	/** Returns the modular span `[0, MaxCapacity]` between [[headKey]] and [[nextKey]]. */
	def windowSpan: Int = (tailId - headId) & 0xffff

	/** Returns the current length of the backing slot array (for inline iteration). */
	def slotCapacity: Int = capacity

	/** Returns the value stored at raw backing slot `slot`, or `null` if that slot is unoccupied. */
	def valueAtSlot(slot: Int): V | Null = values(slot).asInstanceOf[V | Null]

	/** Returns the value associated with `key` if it lies within the active window, wrapped in a zero-allocation [[Maybe]]. */
	def get(key: Short): Maybe[V] = {
		if liveCount == 0 then Maybe.empty
		else {
			val keyUnsigned = key & 0xffff
			val offset = (keyUnsigned - headId) & 0xffff
			val currentSpan = (tailId - headId) & 0xffff
			if offset < currentSpan then {
				val existing = values(keyUnsigned & mask)
				if existing ne null then Maybe[V](existing.asInstanceOf[V]) else Maybe.empty
			} else Maybe.empty
		}
	}

	/** Returns `true` if this ring map contains a live entry for `key`. */
	def contains(key: Short): Boolean = get(key).isDefined

	/** Assigns [[nextKey]] to non-null `value`, grows the backing array if the window span fills the current capacity below [[ShortSequenceRingMap.MaxCapacity]], and returns any evicted pinned-head value if the 32,768-entry window is full. */
	def putNext(value: V): Maybe[V] = {
		require(value ne null, "Null values are not supported in ShortSequenceRingMap")
		if liveCount == 0 then {
			headId = tailId
			values(tailId & mask) = value
			tailId = (tailId + 1) & 0xffff
			liveCount = 1
			Maybe.empty
		} else {
			val currentSpan = (tailId - headId) & 0xffff
			if currentSpan < capacity then {
				values(tailId & mask) = value
				tailId = (tailId + 1) & 0xffff
				liveCount += 1
				Maybe.empty
			} else if capacity < ShortSequenceRingMap.MaxCapacity then {
				grow()
				values(tailId & mask) = value
				tailId = (tailId + 1) & 0xffff
				liveCount += 1
				Maybe.empty
			} else {
				val assignedKey = tailId
				val slot = assignedKey & mask
				val evicted = values(slot).asInstanceOf[V]
				values(slot) = value
				tailId = (assignedKey + 1) & 0xffff
				if liveCount == 1 then headId = assignedKey
				else {
					var nextHead = (headId + 1) & 0xffff
					while values(nextHead & mask) eq null do nextHead = (nextHead + 1) & 0xffff
					headId = nextHead
				}
				Maybe[V](evicted)
			}
		}
	}

	/** Removes the entry for `key` if present within the active window, advancing [[headKey]] past any contiguous holes and shrinking expanded storage when empty. */
	def remove(key: Short): Maybe[V] = {
		if liveCount == 0 then Maybe.empty
		else {
			val keyUnsigned = key & 0xffff
			val offset = (keyUnsigned - headId) & 0xffff
			val currentSpan = (tailId - headId) & 0xffff
			if offset >= currentSpan then Maybe.empty
			else {
				val slot = keyUnsigned & mask
				val existing = values(slot)
				if existing eq null then Maybe.empty
				else {
					values(slot) = null
					liveCount -= 1
					if liveCount == 0 then {
						headId = tailId
						shrinkIfExpanded()
					} else if keyUnsigned == headId then {
						var nextHead = (headId + 1) & 0xffff
						while values(nextHead & mask) eq null do nextHead = (nextHead + 1) & 0xffff
						headId = nextHead
					}
					Maybe[V](existing.asInstanceOf[V])
				}
			}
		}
	}

	/** Removes all entries in-place, shrinks expanded storage back to the retained initial capacity, and preserves monotonic [[nextKey]] progression. */
	def clear(): Unit = {
		if liveCount > 0 then {
			if capacity > minRetainedCapacity then {
				capacity = minRetainedCapacity
				mask = capacity - 1
				values = new Array[AnyRef | Null](capacity)
			} else {
				val currentSpan = (tailId - headId) & 0xffff
				var i = 0
				while i < currentSpan do {
					values((headId + i) & mask) = null
					i += 1
				}
			}
			liveCount = 0
			headId = tailId
		}
	}

	/** Copies all currently live values in sequence order into a freshly allocated array of exact length [[size]]. */
	def valuesToArray(using ClassTag[V]): Array[V] = {
		val result = new Array[V](liveCount)
		if liveCount > 0 then {
			val currentSpan = (tailId - headId) & 0xffff
			var i = 0
			var cursor = 0
			while i < currentSpan do {
				val value = values((headId + i) & mask)
				if value ne null then {
					result(cursor) = value.asInstanceOf[V]
					cursor += 1
				}
				i += 1
			}
		}
		result
	}

	/** Iterates over every live value in sequence order without allocating an iterator or closure. */
	inline def foreachValue(inline f: V => Unit): Unit = {
		if nonEmpty then {
			val start = headKey & 0xffff
			val count = windowSpan
			val slotMask = slotCapacity - 1
			var i = 0
			while i < count do {
				val value = valueAtSlot((start + i) & slotMask)
				if value ne null then f(value.nn)
				i += 1
			}
		}
	}

	private def grow(): Unit = {
		val oldMask = mask
		val oldValues = values
		val currentSpan = (tailId - headId) & 0xffff

		val newCapacity = capacity << 1
		val newMask = newCapacity - 1
		val newValues = new Array[AnyRef | Null](newCapacity)

		var i = 0
		while i < currentSpan do {
			val keyUnsigned = (headId + i) & 0xffff
			val value = oldValues(keyUnsigned & oldMask)
			if value ne null then newValues(keyUnsigned & newMask) = value
			i += 1
		}

		capacity = newCapacity
		mask = newMask
		values = newValues
	}

	private def shrinkIfExpanded(): Unit = {
		if capacity > minRetainedCapacity then {
			capacity = minRetainedCapacity
			mask = capacity - 1
			values = new Array[AnyRef | Null](capacity)
		}
	}
}
