package readren.consensus.persistence.nio2.engine

import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}
import readren.consensus.persistence.nio2.WalStreamId
import readren.consensus.protocol.RecordIndex
import readren.serialization.ProtocolVersion

import scala.collection.mutable

/** Property-based tests verifying [[WalStreamEntry.oldestRecordSegmentId]] maintains the exact minimum segment identifier across arbitrary ring growth, wrap-around, non-monotonic relocations, truncations, resets, purges, and out-of-order recovery insertions. */
class WalStreamEntryPropertySuite extends ScalaCheckSuite {

	private enum EntryStep {
		case Append(count: Int)
		case Rollover
		case Relocate(pickOldestBias: Boolean, targetOffsetFromOldest: Int)
		case TruncatePrefix(dropCount: Int)
		case TruncateSuffix(cutOffset: Int)
		case ResetRecords(jump: Long)
		case Purge
	}

	private val codecVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT

	private def expectedMin(oracle: mutable.HashMap[RecordIndex, Long]): Long = {
		if oracle.isEmpty then 0L else oracle.values.min
	}

	property("WalStreamEntry.oldestRecordSegmentId equals exact minimum segment across random appends, rollovers, relocations, truncations, resets, and purges") {
		val genStep: Gen[EntryStep] = Gen.frequency(
			5 -> Gen.choose(1, 5).map(EntryStep.Append(_)),
			2 -> Gen.const(EntryStep.Rollover),
			3 -> (for {
				bias <- Gen.oneOf(true, false)
				offset <- Gen.choose(0, 20)
			} yield EntryStep.Relocate(bias, offset)),
			2 -> Gen.choose(0, 12).map(EntryStep.TruncatePrefix(_)),
			2 -> Gen.choose(0, 12).map(EntryStep.TruncateSuffix(_)),
			1 -> Gen.choose(0L, 4L).map(EntryStep.ResetRecords(_)),
			1 -> Gen.const(EntryStep.Purge)
		)
		val genSteps = Gen.choose(60, 100).flatMap(n => Gen.listOfN(n, genStep))

		Prop.forAll(genSteps) { steps =>
			val entry = new WalStreamEntry(WalStreamId(1L))
			val oracle = mutable.HashMap.empty[RecordIndex, Long]
			var activeSegmentId = 1L

			steps.foreach {
				case EntryStep.Append(count) =>
					var i = 0
					while i < count do {
						val idx = entry.durableFirstEmptyRecordIndex
						entry.appendRecordLocation(activeSegmentId, idx * 16L, 16, entry.nextWalSequence(), codecVersion)
						oracle.put(idx, activeSegmentId)
						i += 1
					}

				case EntryStep.Rollover =>
					activeSegmentId += 1L

				case EntryStep.Relocate(pickOldestBias, targetOffset) =>
					if oracle.nonEmpty then {
						val minSeg = expectedMin(oracle)
						val targetIdx = if pickOldestBias then {
							val onMin = oracle.iterator.collect { case (idx, seg) if seg == minSeg => idx }.toVector
							onMin(targetOffset % onMin.length)
						} else {
							val live = entry.liveRecordCount
							entry.durableLogBufferOffset + (targetOffset % live).toLong
						}
						// Relocate to activeSegmentId (creates non-monotonic segment IDs when older records move ahead of newer ones).
						entry.relocateRecordLocation(targetIdx, activeSegmentId, targetIdx * 32L)
						oracle.put(targetIdx, activeSegmentId)
					}

				case EntryStep.TruncatePrefix(dropCount) =>
					val newOffset = entry.durableLogBufferOffset + dropCount.toLong
					val oldOffset = entry.durableLogBufferOffset
					entry.truncatePrefix(newOffset)((_, _) => ())
					var idx = oldOffset
					while idx < newOffset do {
						oracle.remove(idx)
						idx += 1L
					}

				case EntryStep.TruncateSuffix(cutOffset) =>
					val oldEnd = entry.durableFirstEmptyRecordIndex
					val cut = entry.durableLogBufferOffset + math.min(cutOffset, entry.liveRecordCount).toLong
					entry.truncateSuffix(cut)((_, _) => ())
					var idx = cut
					while idx < oldEnd do {
						oracle.remove(idx)
						idx += 1L
					}

				case EntryStep.ResetRecords(jump) =>
					val newOffset = entry.durableFirstEmptyRecordIndex + jump
					entry.resetRecords(newOffset)((_, _) => ())
					oracle.clear()

				case EntryStep.Purge =>
					entry.clearOnPurge(entry.nextWalSequence())((_, _) => ())
					oracle.clear()
			}

			assertEquals(entry.oldestRecordSegmentId, expectedMin(oracle), s"Mismatch after step sequence; live=${entry.liveRecordCount}")
		}
	}

	private enum PostOp {
		case Prefix(dropCount: Int)
		case Suffix(cutOffset: Int)
		case Relocate(pos: Int, newSeg: Long)
	}

	property("WalStreamEntry.oldestRecordSegmentId handles out-of-order recovery segment IDs followed by truncations and relocations") {
		val genRecovery = for {
			n <- Gen.choose(1, 40)
			segIds <- Gen.listOfN(n, Gen.choose(1L, 12L))
			postOps <- Gen.listOfN(30, Gen.oneOf(
				Gen.choose(0, 8).map(PostOp.Prefix(_)),
				Gen.choose(0, 8).map(PostOp.Suffix(_)),
				for {
					pos <- Gen.choose(0, 40)
					newSeg <- Gen.choose(1L, 20L)
				} yield PostOp.Relocate(pos, newSeg)
			))
		} yield (segIds, postOps)

		Prop.forAll(genRecovery) { case (segIds, postOps) =>
			val entry = new WalStreamEntry(WalStreamId(2L))
			val oracle = mutable.HashMap.empty[RecordIndex, Long]

			segIds.foreach { segId =>
				val idx = entry.durableFirstEmptyRecordIndex
				entry.appendRecordLocation(segId, idx * 8L, 8, entry.nextWalSequence(), codecVersion)
				oracle.put(idx, segId)
				assertEquals(entry.oldestRecordSegmentId, expectedMin(oracle))
			}

			postOps.foreach {
				case PostOp.Prefix(dropCount) =>
					val oldOffset = entry.durableLogBufferOffset
					val newOffset = oldOffset + dropCount.toLong
					entry.truncatePrefix(newOffset)((_, _) => ())
					var idx = oldOffset
					while idx < newOffset do {
						oracle.remove(idx)
						idx += 1L
					}

				case PostOp.Suffix(cutOffset) =>
					val oldEnd = entry.durableFirstEmptyRecordIndex
					val cut = entry.durableLogBufferOffset + math.min(cutOffset, entry.liveRecordCount).toLong
					entry.truncateSuffix(cut)((_, _) => ())
					var idx = cut
					while idx < oldEnd do {
						oracle.remove(idx)
						idx += 1L
					}

				case PostOp.Relocate(pos, newSeg) =>
					if entry.liveRecordCount > 0 then {
						val idx = entry.durableLogBufferOffset + (pos % entry.liveRecordCount).toLong
						entry.relocateRecordLocation(idx, newSeg, idx * 16L)
						oracle.put(idx, newSeg)
					}
			}

			assertEquals(entry.oldestRecordSegmentId, expectedMin(oracle))
		}
	}
}
