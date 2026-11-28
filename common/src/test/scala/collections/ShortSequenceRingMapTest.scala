package readren.common
package collections

import munit.FunSuite

import scala.collection.mutable.ArrayBuffer

class ShortSequenceRingMapTest extends FunSuite {

	private final class Entry(val label: String)

	test("empty ring reports initial state and ignores lookups/removals") {
		val ring = new ShortSequenceRingMap[Entry](initialNextKey = 42.toShort)
		assert(ring.isEmpty)
		assert(!ring.nonEmpty)
		assertEquals(ring.size, 0)
		assertEquals(ring.windowSpan, 0)
		assertEquals(ring.nextKey, 42.toShort)
		assertEquals(ring.headKey, 42.toShort)
		assertEquals(ring.slotCapacity, ShortSequenceRingMap.DefaultInitialCapacity)
		assertEquals(ring.get(42.toShort), Maybe.empty)
		assertEquals(ring.get(0.toShort), Maybe.empty)
		assert(!ring.contains(42.toShort))
		assertEquals(ring.remove(42.toShort), Maybe.empty)
		assertEquals(ring.valuesToArray.length, 0)
	}

	test("sequential putNext and FIFO removal advance headKey and nextKey") {
		val ring = new ShortSequenceRingMap[Entry](initialNextKey = 1.toShort)
		val e1 = new Entry("1")
		val e2 = new Entry("2")
		val e3 = new Entry("3")

		assertEquals(ring.nextKey, 1.toShort)
		assertEquals(ring.putNext(e1), Maybe.empty)
		assertEquals(ring.putNext(e2), Maybe.empty)
		assertEquals(ring.putNext(e3), Maybe.empty)

		assertEquals(ring.size, 3)
		assertEquals(ring.headKey, 1.toShort)
		assertEquals(ring.nextKey, 4.toShort)
		assertEquals(ring.windowSpan, 3)
		assertEquals(ring.get(1.toShort), Maybe(e1))
		assertEquals(ring.get(2.toShort), Maybe(e2))
		assertEquals(ring.get(3.toShort), Maybe(e3))
		assertEquals(ring.get(4.toShort), Maybe.empty)
		assert(ring.contains(2.toShort))

		assertEquals(ring.remove(1.toShort), Maybe(e1))
		assertEquals(ring.size, 2)
		assertEquals(ring.headKey, 2.toShort)
		assertEquals(ring.windowSpan, 2)

		assertEquals(ring.remove(2.toShort), Maybe(e2))
		assertEquals(ring.size, 1)
		assertEquals(ring.headKey, 3.toShort)
		assertEquals(ring.windowSpan, 1)

		assertEquals(ring.remove(3.toShort), Maybe(e3))
		assertEquals(ring.size, 0)
		assert(ring.isEmpty)
		assertEquals(ring.headKey, 4.toShort)
		assertEquals(ring.nextKey, 4.toShort)
		assertEquals(ring.windowSpan, 0)
	}

	test("out-of-order removals leave holes, skip contiguous holes on head removal, and shrink on empty") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 10.toShort)
		val entries = Array.tabulate(20)(i => new Entry(s"v$i"))
		var i = 0
		while i < entries.length do {
			assertEquals(ring.putNext(entries(i)), Maybe.empty)
			i += 1
		}
		assertEquals(ring.slotCapacity, 32)
		assertEquals(ring.size, 20)
		assertEquals(ring.windowSpan, 20)

		assertEquals(ring.remove(11.toShort), Maybe(entries(1)))
		assertEquals(ring.remove(12.toShort), Maybe(entries(2)))
		assertEquals(ring.remove(11.toShort), Maybe.empty)
		assertEquals(ring.size, 18)
		assertEquals(ring.headKey, 10.toShort)
		assertEquals(ring.get(11.toShort), Maybe.empty)
		assertEquals(ring.get(12.toShort), Maybe.empty)

		// Removing head skips contiguous holes at 11 and 12 directly to 13.
		assertEquals(ring.remove(10.toShort), Maybe(entries(0)))
		assertEquals(ring.headKey, 13.toShort)
		assertEquals(ring.size, 17)
		assertEquals(ring.windowSpan, 17)
		assertEquals(ring.slotCapacity, 32)

		var k = 13
		while k < 30 do {
			assertEquals(ring.remove(k.toShort), Maybe(entries(k - 10)))
			k += 1
		}
		assert(ring.isEmpty)
		assertEquals(ring.windowSpan, 0)
		assertEquals(ring.headKey, 30.toShort)
		assertEquals(ring.nextKey, 30.toShort)
		assertEquals(ring.slotCapacity, 8)
	}

	test("dynamic growth preserves entries across Short.MaxValue and -1 wrap-around boundaries") {
		val boundaries = List((Short.MaxValue - 10).toShort, (-10).toShort)
		for startKey <- boundaries do {
			val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = startKey)
			val inserted = Array.tabulate(60)(i => new Entry(s"item-$i"))
			val keys = Array.tabulate(60)(i => (startKey + i).toShort)

			var i = 0
			while i < inserted.length do {
				assertEquals(ring.putNext(inserted(i)), Maybe.empty)
				i += 1
			}

			assertEquals(ring.slotCapacity, 64)
			assertEquals(ring.size, 60)
			assertEquals(ring.windowSpan, 60)
			assertEquals(ring.headKey, keys(0))
			assertEquals(ring.nextKey, (startKey + 60).toShort)

			i = 0
			while i < inserted.length do {
				assertEquals(ring.get(keys(i)), Maybe(inserted(i)))
				i += 1
			}
			assertEquals(ring.get((startKey - 1).toShort), Maybe.empty)
			assertEquals(ring.get((startKey + 60).toShort), Maybe.empty)
		}
	}

	test("clear resets entries and expanded storage while preserving monotonic nextKey") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 5.toShort)
		var i = 0
		while i < 20 do {
			assertEquals(ring.putNext(new Entry(s"e$i")), Maybe.empty)
			i += 1
		}
		assertEquals(ring.slotCapacity, 32)
		assertEquals(ring.nextKey, 25.toShort)

		ring.clear()
		assert(ring.isEmpty)
		assertEquals(ring.size, 0)
		assertEquals(ring.windowSpan, 0)
		assertEquals(ring.slotCapacity, 8)
		assertEquals(ring.headKey, 25.toShort)
		assertEquals(ring.nextKey, 25.toShort)
		assertEquals(ring.get(5.toShort), Maybe.empty)

		val nextEntry = new Entry("after-clear")
		assertEquals(ring.putNext(nextEntry), Maybe.empty)
		assertEquals(ring.headKey, 25.toShort)
		assertEquals(ring.nextKey, 26.toShort)
		assertEquals(ring.get(25.toShort), Maybe(nextEntry))
	}

	test("dense window of MaxCapacity evicts pinned head on the 32,769th insertion") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 1.toShort)
		val maxCap = ShortSequenceRingMap.MaxCapacity
		val inserted = new Array[Entry](maxCap)
		var i = 0
		while i < maxCap do {
			val entry = new Entry(s"d$i")
			inserted(i) = entry
			assertEquals(ring.putNext(entry), Maybe.empty)
			i += 1
		}

		assertEquals(ring.size, maxCap)
		assertEquals(ring.windowSpan, maxCap)
		assertEquals(ring.slotCapacity, maxCap)
		assertEquals(ring.headKey, 1.toShort)
		assertEquals(ring.nextKey, (1 + maxCap).toShort)

		val overflowEntry = new Entry("overflow")
		assertEquals(ring.putNext(overflowEntry), Maybe(inserted(0)))
		assertEquals(ring.size, maxCap)
		assertEquals(ring.windowSpan, maxCap)
		assertEquals(ring.headKey, 2.toShort)
		assertEquals(ring.nextKey, (2 + maxCap).toShort)
		assertEquals(ring.get(1.toShort), Maybe.empty)
		assertEquals(ring.get((1 + maxCap).toShort), Maybe(overflowEntry))
		assertEquals(ring.get(2.toShort), Maybe(inserted(1)))
	}

	test("sparse pinned-head window at MaxCapacity collapses to single live entry when liveCount == 1") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 100.toShort)
		val maxCap = ShortSequenceRingMap.MaxCapacity
		val pinned = new Entry("pinned")
		assertEquals(ring.putNext(pinned), Maybe.empty)

		var i = 1
		while i < maxCap do {
			val key = ring.nextKey
			assertEquals(ring.putNext(new Entry(s"t$i")), Maybe.empty)
			assert(ring.remove(key).isDefined)
			i += 1
		}

		assertEquals(ring.size, 1)
		assertEquals(ring.windowSpan, maxCap)
		assertEquals(ring.headKey, 100.toShort)

		val replacementKey = ring.nextKey
		val replacement = new Entry("replacement")
		assertEquals(ring.putNext(replacement), Maybe(pinned))
		assertEquals(ring.size, 1)
		assertEquals(ring.windowSpan, 1)
		assertEquals(ring.headKey, replacementKey)
		assertEquals(ring.nextKey, (replacementKey + 1).toShort)
		assertEquals(ring.get(100.toShort), Maybe.empty)
		assertEquals(ring.get(replacementKey), Maybe(replacement))
	}

	test("sparse pinned-head window with multiple live entries advances headKey past holes on eviction") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 0.toShort)
		val maxCap = ShortSequenceRingMap.MaxCapacity
		val headEntry = new Entry("head")
		val secondLive = new Entry("second-live")
		assertEquals(ring.putNext(headEntry), Maybe.empty)

		var i = 1
		while i < maxCap do {
			val key = ring.nextKey
			if i == 1000 then {
				assertEquals(ring.putNext(secondLive), Maybe.empty)
			} else {
				assertEquals(ring.putNext(new Entry(s"gap$i")), Maybe.empty)
				assert(ring.remove(key).isDefined)
			}
			i += 1
		}

		assertEquals(ring.size, 2)
		assertEquals(ring.windowSpan, maxCap)
		assertEquals(ring.headKey, 0.toShort)

		val newKey = ring.nextKey
		val thirdLive = new Entry("third-live")
		assertEquals(ring.putNext(thirdLive), Maybe(headEntry))
		assertEquals(ring.size, 2)
		assertEquals(ring.headKey, 1000.toShort)
		assertEquals(ring.get(0.toShort), Maybe.empty)
		assertEquals(ring.get(1000.toShort), Maybe(secondLive))
		assertEquals(ring.get(newKey), Maybe(thirdLive))
	}

	test("handles more than 65,536 sequential insertions with steady removals") {
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = 1.toShort)
		var total = 0
		while total < 70000 do {
			val k = ring.nextKey
			val e = new Entry(s"cycle-$total")
			assertEquals(ring.putNext(e), Maybe.empty)
			assertEquals(ring.get(k), Maybe(e))
			assertEquals(ring.remove(k), Maybe(e))
			total += 1
		}
		assert(ring.isEmpty)
		assertEquals(ring.nextKey, (1 + 70000).toShort)
	}

	test("foreachValue and valuesToArray preserve sequence order across wrap-around while skipping holes") {
		val start = (Short.MaxValue - 5).toShort
		val ring = new ShortSequenceRingMap[Entry](initialCapacity = 8, initialNextKey = start)
		val all = Array.tabulate(15)(i => new Entry(s"ord-$i"))
		for e <- all do assertEquals(ring.putNext(e), Maybe.empty)

		// Remove some interior and head elements to create holes across wrap-around.
		assert(ring.remove((start + 0).toShort).isDefined)
		assert(ring.remove((start + 3).toShort).isDefined)
		assert(ring.remove((start + 6).toShort).isDefined)
		assert(ring.remove((start + 10).toShort).isDefined)

		val expected = Array(all(1), all(2), all(4), all(5), all(7), all(8), all(9), all(11), all(12), all(13), all(14))
		val viaForEach = ArrayBuffer.empty[Entry]
		ring.foreachValue(viaForEach.addOne)

		assertEquals(viaForEach.toSeq, expected.toSeq)
		assertEquals(ring.valuesToArray.toSeq, expected.toSeq)
	}

	test("rejects non-positive initialCapacity and null values") {
		intercept[IllegalArgumentException](new ShortSequenceRingMap[Entry](initialCapacity = 0))
		intercept[IllegalArgumentException](new ShortSequenceRingMap[Entry](initialCapacity = -4))
		val ring = new ShortSequenceRingMap[Entry]()
		intercept[IllegalArgumentException](ring.putNext(null.asInstanceOf[Entry]))
	}
}
