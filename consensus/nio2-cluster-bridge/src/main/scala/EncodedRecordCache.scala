package readren.consensus
package nio2

import protocol.Record
import readren.nexus.cluster.serialization.ProtocolVersion

import java.lang.ref.{ReferenceQueue, WeakReference}
import java.util
import scala.collection.mutable.ArrayBuffer
import scala.compiletime.asMatchable
import scala.util.Try

private[nio2] object EncodedRecordCache {
	/** Lookup outcome returned by [[EncodedRecordCache.lookupOrRegister]]. */
	sealed trait LookupResult

	object LookupResult {
		/** The record is already pre-encoded for `governingVersion`. */
		final case class Hit(encoded: EncodedRecord) extends LookupResult

		/** Another concurrent request is already encoding this `(record, governingVersion)` pair on an off-sequencer worker. */
		final case class AlreadyInFlight(entry: InFlightEntry) extends LookupResult

		/** No cached or in-flight entry existed; this caller registered `entry` and owns submitting its encoding work. */
		final case class RegisteredMiss(entry: InFlightEntry) extends LookupResult

		/** Caching is disabled (`maxSkeletonBytes == 0L`); callers should encode directly without caching. */
		case object CacheDisabled extends LookupResult
	}

	private final class WeakIdentityKey(
		record: Record,
		val governingVersion: ProtocolVersion,
		queue: ReferenceQueue[Record] | Null
	) extends WeakReference[Record](record, queue) {
		val identityHash: Int = System.identityHashCode(record)

		override val hashCode: Int = identityHash * 31 + governingVersion.identifier

		override def equals(other: Any): Boolean = other.asMatchable match {
			case that: WeakIdentityKey =>
				if this.asInstanceOf[AnyRef] eq that.asInstanceOf[AnyRef] then true
				else {
					val selfRef = this.get
					val thatRef = that.get
					(selfRef != null) && (thatRef != null) && (selfRef eq thatRef) && governingVersion == that.governingVersion
				}
			case _ => false
		}
	}

	/** Sequencer-confined handle representing a single-flight off-sequencer encoding operation. */
	final class InFlightEntry private[EncodedRecordCache] (
		private[EncodedRecordCache] val key: WeakIdentityKey
	) {
		private[EncodedRecordCache] val waiters: ArrayBuffer[Try[EncodedRecord] => Unit] = new ArrayBuffer(2)
		private[EncodedRecordCache] var settled: Boolean = false

		/** Registers a waiter callback to be invoked on the `sequencer` thread when this in-flight encoding completes. */
		def addWaiter(callback: Try[EncodedRecord] => Unit): Unit = waiters.addOne(callback)
	}
}

/** Sequencer-confined cache of pre-encoded single [[Record]] instances keyed by object identity (`eq`) and [[ProtocolVersion]]. \
 * Enables leader broadcasts targeting multiple followers with unaligned `[fromIndex, toIndex)` log slices to share per-record serialization work and skeleton buffers without changing consensus core interfaces or owning caller-provided [[readren.common.ByteSource]] lifetimes. \
 * Cleared entries are reclaimed automatically via a [[ReferenceQueue]] when source [[Record]] instances leave the consensus log and become unreachable, and retained `Ready` skeleton bytes are bounded by LRU eviction under `maxSkeletonBytes`.
 * @param maxSkeletonBytes maximum aggregate skeleton bytes retained in cached `Ready` entries (`0L` disables caching). */
private[nio2] final class EncodedRecordCache(val maxSkeletonBytes: Long) {
	import EncodedRecordCache.*
	require(maxSkeletonBytes >= 0L, s"maxSkeletonBytes must be non-negative, got $maxSkeletonBytes")

	private sealed trait CacheEntry
	private final case class ReadyEntry(encoded: EncodedRecord) extends CacheEntry
	private final class InFlightWrapper(val inFlight: InFlightEntry) extends CacheEntry

	private val referenceQueue = new ReferenceQueue[Record]()
	private val entries = new util.LinkedHashMap[WeakIdentityKey, CacheEntry](64, 0.75f, true)
	private var totalReadySkeletonBytes: Long = 0L
	private var readyCount: Int = 0

	/** Returns `true` when caching is enabled (`maxSkeletonBytes > 0L`). */
	inline def isEnabled: Boolean = maxSkeletonBytes > 0L

	/** Drains GC'd [[Record]] keys from [[referenceQueue]], subtracting their skeleton bytes from [[totalReadySkeletonBytes]]. */
	def drainReferenceQueue(): Unit = {
		var polled = referenceQueue.poll()
		while polled != null do {
			val weakKey = polled.asInstanceOf[WeakIdentityKey]
			entries.remove(weakKey) match {
				case ReadyEntry(enc) =>
					totalReadySkeletonBytes -= enc.byteLength
					readyCount -= 1
				case _ => ()
			}
			polled = referenceQueue.poll()
		}
	}

	/** Current aggregate skeleton bytes retained in cached `Ready` entries (for diagnostics and testing). */
	def currentSkeletonBytes: Long = {
		drainReferenceQueue()
		totalReadySkeletonBytes
	}

	/** Current count of cached `Ready` entries (for diagnostics and testing). */
	def readyEntryCount: Int = {
		drainReferenceQueue()
		readyCount
	}

	/** Looks up an already-encoded [[EncodedRecord]] for `record` and `version` if `Ready` (updating LRU order), or returns `null` if absent or currently `InFlight`. */
	def lookupReady(record: Record, version: ProtocolVersion, drainQueue: Boolean = true): EncodedRecord | Null = {
		if maxSkeletonBytes == 0L then null
		else {
			if drainQueue then drainReferenceQueue()
			val probe = new WeakIdentityKey(record, version, null)
			entries.get(probe) match {
				case ReadyEntry(enc) => enc
				case _ => null
			}
		}
	}

	/** Looks up `(record, version)` for off-sequencer single-flight encoding, returning an existing `Hit`, an existing `AlreadyInFlight`, a newly registered `RegisteredMiss`, or `CacheDisabled`. */
	def lookupOrRegister(record: Record, version: ProtocolVersion, drainQueue: Boolean = true): LookupResult = {
		if maxSkeletonBytes == 0L then LookupResult.CacheDisabled
		else {
			if drainQueue then drainReferenceQueue()
			val probe = new WeakIdentityKey(record, version, null)
			entries.get(probe) match {
				case ReadyEntry(enc) => LookupResult.Hit(enc)
				case w: InFlightWrapper => LookupResult.AlreadyInFlight(w.inFlight)
				case null =>
					val storedKey = new WeakIdentityKey(record, version, referenceQueue)
					val inFlight = new InFlightEntry(storedKey)
					entries.put(storedKey, new InFlightWrapper(inFlight))
					LookupResult.RegisteredMiss(inFlight)
			}
		}
	}

	/** Stores a synchronously encoded `encoded` result for `record` and `version`, promoting any concurrent `InFlightEntry` waiters if one was active. */
	def putReadyOrCompleteInFlight(record: Record, version: ProtocolVersion, encoded: EncodedRecord, drainQueue: Boolean = true): Unit = {
		if maxSkeletonBytes > 0L then {
			if drainQueue then drainReferenceQueue()
			val probe = new WeakIdentityKey(record, version, null)
			entries.get(probe) match {
				case w: InFlightWrapper =>
					completeInFlight(w.inFlight, scala.util.Success(encoded), drainQueue = false)
				case _: ReadyEntry => ()
				case null =>
					if encoded.byteLength <= maxSkeletonBytes then {
						val key = new WeakIdentityKey(record, version, referenceQueue)
						entries.put(key, ReadyEntry(encoded))
						totalReadySkeletonBytes += encoded.byteLength
						readyCount += 1
						evictIfOverBudget()
					}
			}
		}
	}

	/** Completes a registered `inFlight` entry on the `sequencer` thread, storing `Ready` when under `maxSkeletonBytes`, skipping insertion for failures or oversized records, and notifying all waiters. */
	def completeInFlight(inFlight: InFlightEntry, result: Try[EncodedRecord], drainQueue: Boolean = true): Unit = {
		if drainQueue then drainReferenceQueue()
		if !inFlight.settled then {
			inFlight.settled = true
			val current = entries.get(inFlight.key)
			current match {
				case w: InFlightWrapper if w.inFlight eq inFlight =>
					result match {
						case scala.util.Success(encoded) if encoded.byteLength <= maxSkeletonBytes =>
							entries.put(inFlight.key, ReadyEntry(encoded))
							totalReadySkeletonBytes += encoded.byteLength
							readyCount += 1
							evictIfOverBudget()
						case _ =>
							entries.remove(inFlight.key)
					}
				case _ => ()
			}
			val waiters = inFlight.waiters
			var i = 0
			while i < waiters.length do {
				waiters(i)(result)
				i += 1
			}
			waiters.clear()
		}
	}

	/** Evicts oldest `ReadyEntry` items in LRU order until [[totalReadySkeletonBytes]] is within [[maxSkeletonBytes]], leaving active `InFlightWrapper` entries undisturbed. */
	private def evictIfOverBudget(): Unit = {
		if totalReadySkeletonBytes > maxSkeletonBytes then {
			val iterator = entries.entrySet().iterator()
			while totalReadySkeletonBytes > maxSkeletonBytes && iterator.hasNext do {
				val mapEntry = iterator.next()
				mapEntry.getValue match {
					case ReadyEntry(enc) =>
						totalReadySkeletonBytes -= enc.byteLength
						readyCount -= 1
						iterator.remove()
					case _: InFlightWrapper => ()
				}
			}
		}
	}

	/** Clears all cached and pending entries on bridge teardown without failing unnotified waiters. */
	def clear(): Unit = {
		entries.clear()
		totalReadySkeletonBytes = 0L
		readyCount = 0
		while referenceQueue.poll() != null do ()
	}
}
