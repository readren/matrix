package readren.consensus.persistence.nio2

import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}
import readren.common.{BufferByteSource, Maybe}
import readren.consensus.ConsensusStorageCdm
import readren.consensus.env.StepDoer
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.{StreamCompactionMetrics, WalEngine}
import readren.consensus.protocol.*

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

/** Unit, property-based, and storage-level tests for [[WalCompactionPolicy]], `DurableWorkspace` incremental compactable byte accounting, unapplied-tail immunity, and exact `WalStreamEntry.oldestRecordSegmentId` maintenance across rollovers, truncations, resets, recovery, and relocation. */
class WalCompactionPolicySuite extends ScalaCheckSuite {

	/** Minimal spy [[WalCompactionContext]] verifying rule logic and confirming `pinnedSegmentAge` is skipped when below `earlyCompactionMinBytes`. */
	private final class SpyCompactionContext(
		val compactableRecordCount: Long,
		val compactableRecordBytes: Long,
		age: Long,
		sizesFromNewest: Array[Long] = Array.emptyLongArray
	) extends WalCompactionContext {
		var pinnedSegmentAgeReads: Int = 0

		override def pinnedSegmentAge: Long = {
			pinnedSegmentAgeReads += 1
			age
		}

		override def compactableRecordBytesFromNewest(offsetFromNewest: Int): Long = {
			if offsetFromNewest >= 0 && offsetFromNewest < sizesFromNewest.length then sizesFromNewest(offsetFromNewest)
			else 0L
		}
	}

	private val ec: SoleElectorateChange[String] =
		SoleElectorateChange(1.asInstanceOf[Term], "ec-1", 1.asInstanceOf[Term], Set("n1"), Set("n1"))

	test("countBased and storageAware Count Rule trigger accurately, clamp retention, and skip volatile age reads") {
		val countPolicy = WalCompactionPolicy.countBased(maxCompactableRecords = 10, retentionCount = 3)
		val atLimit = new SpyCompactionContext(compactableRecordCount = 10L, compactableRecordBytes = 100L * 1024L * 1024L, age = 99L)
		assertEquals(countPolicy.determineRetention(atLimit), ConsensusStorageCdm.NoCompaction)
		assertEquals(atLimit.pinnedSegmentAgeReads, 0)

		val overLimit = new SpyCompactionContext(compactableRecordCount = 11L, compactableRecordBytes = 100L, age = 99L)
		assertEquals(countPolicy.determineRetention(overLimit), 3)
		assertEquals(overLimit.pinnedSegmentAgeReads, 0)

		val clamped = WalCompactionPolicy.countBased(maxCompactableRecords = 2, retentionCount = 10)
		assertEquals(clamped.determineRetention(new SpyCompactionContext(3L, 0L, 0L)), 2)

		val zeroThreshold = WalCompactionPolicy.countBased(maxCompactableRecords = 0, retentionCount = 5)
		assertEquals(zeroThreshold.determineRetention(new SpyCompactionContext(1L, 0L, 0L)), 0)
		assertEquals(zeroThreshold.determineRetention(new SpyCompactionContext(0L, 0L, 0L)), ConsensusStorageCdm.NoCompaction)

		val storagePolicy = WalCompactionPolicy.storageAware(
			maxCompactableRecords = 10,
			maxCompactableBytes = 1024L * 1024L,
			defaultRetention = 15,
			earlyCompactionSegmentAge = 3L,
			earlyCompactionMinBytes = 64L * 1024L
		)
		val belowMinBytes = new SpyCompactionContext(compactableRecordCount = 11L, compactableRecordBytes = 1024L, age = 10L)
		assertEquals(storagePolicy.determineRetention(belowMinBytes), 10)
		assertEquals(belowMinBytes.pinnedSegmentAgeReads, 0, "Aging-segment volatile read must be skipped when compactableRecordBytes < earlyCompactionMinBytes")
	}

	test("storageAware Byte-Footprint Rule enforces 50% hysteresis and evicts large payloads in a single snapshot") {
		val maxBytes = 32L * 1024L * 1024L
		val policy = WalCompactionPolicy.storageAware(
			maxCompactableRecords = 1000,
			maxCompactableBytes = maxBytes,
			defaultRetention = 10,
			earlyCompactionSegmentAge = 3L,
			earlyCompactionMinBytes = 1024L * 1024L
		)

		// (a) Single record >= maxCompactableBytes returns 0.
		val singleHuge = new SpyCompactionContext(
			compactableRecordCount = 1L,
			compactableRecordBytes = maxBytes,
			age = 0L,
			sizesFromNewest = Array(maxBytes)
		)
		assertEquals(policy.determineRetention(singleHuge), 0)

		// (b) Large record inside the last defaultRetention (10) applied records shrinks retention so the large record is evicted immediately.
		// Newest-to-oldest: [100B, 100B, 40MiB, 100B, ...]
		val largeInTail = new SpyCompactionContext(
			compactableRecordCount = 20L,
			compactableRecordBytes = 40L * 1024L * 1024L + 1900L,
			age = 0L,
			sizesFromNewest = Array(100L, 100L, 40L * 1024L * 1024L, 100L, 100L, 100L, 100L, 100L, 100L, 100L)
		)
		assertEquals(policy.determineRetention(largeInTail), 2, "Must shrink retention to exclude the 40 MiB payload sitting at offset 2 from newest")

		// (c) Large record older than defaultRetention (10) small records preserves all defaultRetention tail records.
		val largeBeforeTail = new SpyCompactionContext(
			compactableRecordCount = 15L,
			compactableRecordBytes = 40L * 1024L * 1024L + 1400L,
			age = 0L,
			sizesFromNewest = Array.fill(10)(100L)
		)
		assertEquals(policy.determineRetention(largeBeforeTail), 10)

		// (d) Steady 4 MiB records against 32 MiB threshold (16 MiB hysteresis budget) retain exactly 4 records (16 MiB), not 7 (28 MiB).
		val steady4MiB = 4L * 1024L * 1024L
		val steadyStream = new SpyCompactionContext(
			compactableRecordCount = 8L,
			compactableRecordBytes = 8L * steady4MiB,
			age = 0L,
			sizesFromNewest = Array.fill(8)(steady4MiB)
		)
		assertEquals(policy.determineRetention(steadyStream), 4, "Hysteresis budget (16 MiB) must retain 4 records of 4 MiB each")
	}

	test("storageAware evaluates Aging-Segment -> Byte-Footprint -> Count in descending aggressiveness order") {
		val policy = WalCompactionPolicy.storageAware(
			maxCompactableRecords = 10,
			maxCompactableBytes = 1000L,
			defaultRetention = 8,
			earlyCompactionSegmentAge = 3L,
			earlyCompactionMinBytes = 200L
		)

		// Aging-Segment below earlyCompactionMinBytes does not trigger and skips volatile read.
		val tooSmallForAge = new SpyCompactionContext(5L, 199L, age = 10L)
		assertEquals(policy.determineRetention(tooSmallForAge), ConsensusStorageCdm.NoCompaction)
		assertEquals(tooSmallForAge.pinnedSegmentAgeReads, 0)

		// Aging-Segment at threshold triggers 0 retention even when Count and Byte-Footprint also breach.
		val allBreached = new SpyCompactionContext(
			compactableRecordCount = 20L,
			compactableRecordBytes = 1500L,
			age = 3L,
			sizesFromNewest = Array(100L, 100L, 100L, 100L, 100L, 100L, 100L, 100L)
		)
		assertEquals(policy.determineRetention(allBreached), 0, "Aging-Segment rule must take priority over Byte-Footprint and Count rules")

		// Count + Byte-Footprint both breached (age below threshold) returns Byte-Footprint's shrunk retention, not Count's defaultRetention (8).
		val byteAndCount = new SpyCompactionContext(
			compactableRecordCount = 20L,
			compactableRecordBytes = 1200L,
			age = 2L,
			sizesFromNewest = Array(200L, 200L, 300L, 200L, 200L, 100L, 100L, 100L)
		)
		// Hysteresis budget = 500 bytes: newest two (200 + 200 = 400 <= 500) fit; third (+300 = 700 > 500) does not.
		assertEquals(policy.determineRetention(byteAndCount), 2, "Byte-Footprint rule must take priority over Count rule")
	}

	test("WalCompactionPolicy.defaultFor derives earlyCompactionSegmentAge from both maxRetainedSealedSegments and walReclamationThresholdBytes") {
		withTempDir("wal-policy-defaultfor-") { dir =>
			// Segment-count tighter than byte budget: min(4, 1024/64=16) - 1 = 3.
			val countTight = WalConfig(
				walDirectory = dir.resolve("a"),
				targetSegmentSize = 64L * 1024L,
				maxRetainedSealedSegments = 4,
				walReclamationThresholdBytes = 1024L * 1024L
			)
			val policyCountTight = WalCompactionPolicy.defaultFor(countTight)
			assertEquals(policyCountTight.determineRetention(new SpyCompactionContext(5L, 2L * 1024L * 1024L, age = 2L)), ConsensusStorageCdm.NoCompaction)
			assertEquals(policyCountTight.determineRetention(new SpyCompactionContext(5L, 2L * 1024L * 1024L, age = 3L)), 0)

			// Byte budget tighter than segment-count: min(10, 128/64=2) - 1 = 1.
			val byteTight = WalConfig(
				walDirectory = dir.resolve("b"),
				targetSegmentSize = 64L * 1024L,
				maxRetainedSealedSegments = 10,
				walReclamationThresholdBytes = 128L * 1024L
			)
			val policyByteTight = WalCompactionPolicy.defaultFor(byteTight)
			assertEquals(policyByteTight.determineRetention(new SpyCompactionContext(5L, 2L * 1024L * 1024L, age = 0L)), ConsensusStorageCdm.NoCompaction)
			assertEquals(policyByteTight.determineRetention(new SpyCompactionContext(5L, 2L * 1024L * 1024L, age = 1L)), 0)
		}
	}

	test("DurableWorkspace tracks compactableRecordBytes accurately with unapplied-tail immunity across save, load, truncate, reset, and release") {
		withTempDir("wal-ws-bytes-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 64 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				val sid = WalStreamId(7L)
				val maxCompactableBytes = 8 * 1024L
				val policy = WalCompactionPolicy.storageAware(
					maxCompactableRecords = 100,
					maxCompactableBytes = maxCompactableBytes,
					defaultRetention = 5,
					earlyCompactionSegmentAge = 10L,
					earlyCompactionMinBytes = maxCompactableBytes * 10L
				)
				try {
					val host = new BlobPersistenceHost(dp.provide("ws-bytes"))
					val storage = new host.DurableStorage(engine, sid, Maybe(policy))
					val ws = awaitCapture(host.sequencer)(storage.load)

					// Append two small records (1, 2) and one large record (3, ~12 KiB).
					val largeBlob = new Array[Byte](12 * 1024)
					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(1L, "s1", BufferByteSource("tiny-1".getBytes))))
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(2L, "s2", BufferByteSource("tiny-2".getBytes))))
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(3L, "huge-3", BufferByteSource(largeBlob))))
						storage.save(ws)
					}

					// Unapplied-tail immunity: evaluating at highestAppliedCommandIndex = 2L sees ONLY records 1 and 2, NOT the 12 KiB record 3.
					runOnDoer(host.sequencer) {
						assertEquals(ws.determineCompactionRetention(2L), ConsensusStorageCdm.NoCompaction)
						assert(ws.compactableRecordBytes < 1024L, s"Unapplied record 3 must not inflate compactableRecordBytes, got ${ws.compactableRecordBytes}")

						// Advancing highestAppliedCommandIndex to 3L includes record 3 and triggers byte compaction returning 0 to evict it immediately.
						assertEquals(ws.determineCompactionRetention(3L), 0)
						assert(ws.compactableRecordBytes >= largeBlob.length.toLong, s"Expected compactableRecordBytes >= ${largeBlob.length}, got ${ws.compactableRecordBytes}")
					}

					// Truncate suffix removes record 3 and drops compactableRecordBytes back below threshold.
					awaitCapture(host.sequencer) {
						ws.truncateSuffix(3L)
						storage.save(ws)
					}
					runOnDoer(host.sequencer) {
						assertEquals(ws.determineCompactionRetention(2L), ConsensusStorageCdm.NoCompaction)
						assert(ws.compactableRecordBytes < 1024L)
					}

					// Re-append record 3 (~12 KiB), save, release, and verify cold reload preserves exact recordByteLengths.
					awaitCapture(host.sequencer) {
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(3L, "huge-3b", BufferByteSource(largeBlob))))
						storage.save(ws)
					}
					awaitCapture(host.sequencer)(ws.release())
					runOnDoer(host.sequencer) {
						assertEquals(ws.determineCompactionRetention(3L), ConsensusStorageCdm.NoCompaction, "Released workspace must return NoCompaction")
						assertEquals(ws.compactableRecordBytes, 0L)
					}
				} finally engine.close()

				val recEngine = WalEngine.open(cfg)
				try {
					val host = new BlobPersistenceHost(dp.provide("ws-bytes-rec"))
					val storage = new host.DurableStorage(recEngine, sid, Maybe(policy))
					val ws = awaitCapture(host.sequencer)(storage.load)
					runOnDoer(host.sequencer) {
						assertEquals(ws.determineCompactionRetention(2L), ConsensusStorageCdm.NoCompaction)
						assert(ws.compactableRecordBytes < 1024L)
						assertEquals(ws.determineCompactionRetention(3L), 0)
						assert(ws.compactableRecordBytes >= largeBlobBytesSizeHint)
					}
					// truncatePrefix past record 3 drops compactable bytes back to 0.
					awaitCapture(host.sequencer) {
						ws.truncatePrefix(SnapshotData(3L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("snap".getBytes)))
						storage.save(ws)
					}
					runOnDoer(host.sequencer) {
						assertEquals(ws.compactableRecordBytes, 0L)
						assertEquals(ws.determineCompactionRetention(3L), ConsensusStorageCdm.NoCompaction)
					}
					// resetLog clears any newly appended compactable bytes.
					awaitCapture(host.sequencer) {
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], new StagedBlobCommand(4L, "huge-4", BufferByteSource(new Array[Byte](12 * 1024)))))
						storage.save(ws)
					}
					runOnDoer(host.sequencer) {
						assertEquals(ws.determineCompactionRetention(4L), 0)
						ws.resetLog(SnapshotData(4L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("reset".getBytes)), IArray.empty)
						assertEquals(ws.compactableRecordBytes, 0L)
						assertEquals(ws.determineCompactionRetention(4L), ConsensusStorageCdm.NoCompaction)
					}
					awaitCapture(host.sequencer)(ws.release())
				} finally recEngine.close()
			}
		}
	}

	private inline val largeBlobBytesSizeHint = 12L * 1024L

	test("WalStreamEntry oldestRecordSegmentId refreshes accurately across rollovers, truncations, resets, purge, recovery, and relocation") {
		withTempDir("wal-oldest-seg-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 16 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 2,
					relocationLiveByteRatioThreshold = 0.5,
					maxRelocationBytesPerRollover = 1024 * 1024L
				)
				val engine = WalEngine.open(cfg)
				val slowSid = WalStreamId(1L)
				val hotSid = WalStreamId(2L)
				val slowHost = new SimplePersistenceHost(dp.provide("slow-age"))
				val hotHost = new SimplePersistenceHost(dp.provide("hot-age"))

				try {
					val slowSt = new slowHost.DurableStorage(engine, slowSid)
					val slowWs = awaitCapture(slowHost.sequencer)(slowSt.load)
					assertEquals(runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge), 0L)

					// Write records 1..2 on segment 1.
					awaitCapture(slowHost.sequencer) {
						slowWs.setCurrentTerm(1.asInstanceOf[Term])
						slowWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("s", 1L, "a" * 200)))
						slowWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("s", 2L, "b" * 200)))
						slowSt.save(slowWs)
					}
					assertEquals(engine.currentActiveSegmentId, 1L)
					assertEquals(runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge), 0L)

					// Hot stream forces one rollover to segment 2 while slow stream still pins segment 1.
					val hotSt = new hotHost.DurableStorage(engine, hotSid)
					val hotWs = awaitCapture(hotHost.sequencer)(hotSt.load)
					var hotSeq = 1L
					while engine.currentActiveSegmentId < 2L do {
						awaitCapture(hotHost.sequencer) {
							hotWs.setCurrentTerm(1.asInstanceOf[Term])
							hotWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", hotSeq, "x" * 1000)))
							hotSt.save(hotWs)
						}
						hotSeq += 1L
					}
					assert(runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge) >= 1L)

					// Append record 3 on segment 2, then truncatePrefix past records 1..2 -> oldestRecordSegmentId advances to segment 2 (age drops to 0).
					awaitCapture(slowHost.sequencer) {
						slowWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("s", 3L, "c" * 200)))
						slowSt.save(slowWs)
					}
					awaitCapture(slowHost.sequencer) {
						slowWs.truncatePrefix(SnapshotData(2L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("snap-2".getBytes)))
						slowSt.save(slowWs)
					}
					assertEquals(runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge), 0L)

					// Roll hot stream multiple times with compaction so RolloverRelocator relocates slowWs's record 3 off segment 2.
					val startSegForSlowRec3 = engine.currentActiveSegmentId
					val startRelocated = engine.relocatedRecordCount
					while engine.relocatedRecordCount == startRelocated && hotSeq < 300L do {
						awaitCapture(hotHost.sequencer) {
							hotWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", hotSeq, "y" * 1000)))
							hotSt.save(hotWs)
						}
						if hotSeq % 10L == 0L then {
							awaitCapture(hotHost.sequencer) {
								hotWs.truncatePrefix(SnapshotData(hotSeq, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(s"hs-$hotSeq".getBytes)))
								hotSt.save(hotWs)
							}
						}
						hotSeq += 1L
					}
					assert(engine.relocatedRecordCount > startRelocated, "Expected RolloverRelocator to relocate slowWs record 3")
					assert(
						eventually(timeoutMs = 5000L)(
							runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge) < (engine.currentActiveSegmentId - startSegForSlowRec3)
						),
						"oldestRecordSegmentId must refresh immediately after background relocation moves the oldest record"
					)

					// truncateSuffix clearing all records resets age to 0.
					awaitCapture(slowHost.sequencer) {
						slowWs.truncateSuffix(3L)
						slowSt.save(slowWs)
					}
					assertEquals(runOnDoer(slowHost.sequencer)(slowWs.pinnedSegmentAge), 0L)

					// Write a record, then purgeStream and confirm age is 0 and stream is gone on reopen.
					awaitCapture(slowHost.sequencer) {
						slowWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("s", 3L, "d" * 100)))
						slowSt.save(slowWs)
					}
					awaitCapture(slowHost.sequencer)(slowWs.release())
					awaitPurge(engine, slowSid)
					awaitCapture(hotHost.sequencer)(hotWs.release())
				} finally engine.close()

				val rec = WalEngine.open(cfg)
				try {
					assert(!rec.recoveredStreamIds.contains(slowSid))
					assert(rec.recoveredStreamIds.contains(hotSid))
				} finally rec.close()
			}
		}
	}

	test("WalCompactionPolicy factory methods reject invalid threshold parameters") {
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(maxCompactableRecords = -1))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(maxCompactableBytes = 0L))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(maxCompactableBytes = -1L))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(defaultRetention = -1))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(earlyCompactionSegmentAge = 0L))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(earlyCompactionSegmentAge = -1L))
		intercept[IllegalArgumentException](WalCompactionPolicy.storageAware(earlyCompactionMinBytes = -1L))
		intercept[IllegalArgumentException](WalCompactionPolicy.countBased(maxCompactableRecords = -1, retentionCount = 0))
		intercept[IllegalArgumentException](WalCompactionPolicy.countBased(maxCompactableRecords = 0, retentionCount = -1))
	}

	property("WalCompactionPolicy.storageAware and countBased uphold forward progress, 50% hysteresis maximality, priority dominance, and lazy volatile reads") {
		val genConfig = for {
			maxRecords <- Gen.oneOf(Gen.const(0), Gen.const(1), Gen.choose(2, 30))
			maxBytes <- Gen.oneOf(Gen.const(1L), Gen.const(2L), Gen.choose(10L, 10000L))
			defaultRetention <- Gen.oneOf(Gen.const(0), Gen.choose(1, 35))
			earlyAge <- Gen.choose(1L, 8L)
			earlyMinBytes <- Gen.oneOf(Gen.const(0L), Gen.choose(1L, 12000L))
			pinnedAge <- Gen.choose(0L, 10L)
			n <- Gen.choose(1, 35)
			sizesFromNewest <- Gen.listOfN(n, Gen.oneOf(Gen.choose(1L, 50L), Gen.choose(100L, 6000L), Gen.choose(8000L, 15000L)))
		} yield (maxRecords, maxBytes, defaultRetention, earlyAge, earlyMinBytes, pinnedAge, sizesFromNewest)

		Prop.forAll(genConfig) { case (maxRecords, maxBytes, defaultRetention, earlyAge, earlyMinBytes, pinnedAge, sizesFromNewest) =>
			val count = sizesFromNewest.length.toLong
			val bytes = sizesFromNewest.sum
			val sizeArray = sizesFromNewest.toArray

			// countBased must agree with ConsensusStorageCdm.countBasedCompactionRetention and never read pinnedSegmentAge.
			val countSpy = new SpyCompactionContext(count, bytes, pinnedAge, sizeArray)
			val countPolicy = WalCompactionPolicy.countBased(maxRecords, defaultRetention)
			val countResult = countPolicy.determineRetention(countSpy)
			val expectedCountResult = ConsensusStorageCdm.countBasedCompactionRetention(1L, count, maxRecords, defaultRetention)
			assertEquals(countResult, expectedCountResult)
			assertEquals(countSpy.pinnedSegmentAgeReads, 0)

			// storageAware invariants.
			val spy = new SpyCompactionContext(count, bytes, pinnedAge, sizeArray)
			val policy = WalCompactionPolicy.storageAware(
				maxCompactableRecords = maxRecords,
				maxCompactableBytes = maxBytes,
				defaultRetention = defaultRetention,
				earlyCompactionSegmentAge = earlyAge,
				earlyCompactionMinBytes = earlyMinBytes
			)
			val retention = policy.determineRetention(spy)

			// Zero volatile reads when compactableRecordBytes < earlyCompactionMinBytes.
			if bytes < earlyMinBytes then {
				assertEquals(spy.pinnedSegmentAgeReads, 0, s"Expected zero pinnedSegmentAge reads when bytes ($bytes) < earlyMinBytes ($earlyMinBytes)")
			}

			// Forward progress: every compaction decision retains strictly fewer than compactableRecordCount records.
			if retention >= 0 then {
				assert(retention < count, s"Expected retention ($retention) < count ($count)")
			}

			// Exact priority dominance: Aging-Segment (0) -> Byte-Footprint (50% hysteresis) -> Count -> NoCompaction.
			if bytes >= earlyMinBytes && pinnedAge >= earlyAge then {
				assertEquals(retention, 0, "Aging-Segment rule must dominate Byte-Footprint and Count rules")
			} else if bytes >= maxBytes then {
				val budget = maxBytes >>> 1
				val maxRetain = math.min(defaultRetention.toLong, count - 1L).max(0L).toInt
				val retainedSum = sizesFromNewest.take(retention).sum
				assert(retention >= 0 && retention <= maxRetain, s"Byte-Footprint retention $retention outside [0, $maxRetain]")
				assert(retainedSum <= budget && retainedSum < maxBytes, s"Retained sum $retainedSum exceeded budget $budget (maxBytes=$maxBytes)")
				val isMaximal = retention == maxRetain || (retainedSum + sizeArray(retention) > budget)
				assert(isMaximal, s"Byte-Footprint retention $retention is not maximal for budget $budget (next=${sizeArray(retention)})")
			} else if count > maxRecords.toLong then {
				assertEquals(retention, defaultRetention.min(maxRecords))
			} else {
				assertEquals(retention, ConsensusStorageCdm.NoCompaction)
			}
		}
	}

	private enum WorkspaceStep {
		case AppendBatch(lengths: Vector[Int], persistNow: Boolean, persistOnePending: Boolean)
		case TruncatePrefix(dropOffset: Int)
		case TruncateSuffix(cutOffset: Int)
		case ResetLog(jump: Long, tailLengths: Vector[Int], persistTail: Boolean)
		case Evaluate(appliedMode: Int)
	}

	property("DurableWorkspace incremental compactableRecordBytes and compactableRecordBytesFromNewest match reference oracle across arbitrary ring wraps, resizes, truncations, and resets") {
		val genLength = Gen.oneOf(Gen.choose(1, 50), Gen.choose(200, 4000))
		val genStep: Gen[WorkspaceStep] = Gen.frequency(
			5 -> (for {
				k <- Gen.choose(1, 5)
				lens <- Gen.listOfN(k, genLength)
				persistNow <- Gen.oneOf(true, false)
				persistPending <- Gen.oneOf(true, false)
			} yield WorkspaceStep.AppendBatch(lens.toVector, persistNow, persistPending)),
			2 -> Gen.choose(-1, 10).map(WorkspaceStep.TruncatePrefix(_)),
			2 -> Gen.choose(-1, 10).map(WorkspaceStep.TruncateSuffix(_)),
			1 -> (for {
				jump <- Gen.choose(0L, 5L)
				tailCount <- Gen.choose(0, 4)
				tailLens <- Gen.listOfN(tailCount, genLength)
				persistTail <- Gen.oneOf(true, false)
			} yield WorkspaceStep.ResetLog(jump, tailLens.toVector, persistTail)),
			2 -> Gen.choose(0, 4).map(WorkspaceStep.Evaluate(_))
		)
		val genSteps = Gen.choose(60, 100).flatMap(n => Gen.listOfN(n, genStep))

		Prop.forAll(genSteps) { steps =>
			val doer = new StepDoer("ws-pbt")
			val host = new SimplePersistenceHost(doer)
			var oracleOffset: RecordIndex = 1L
			var oracleFirstEmpty: RecordIndex = 1L
			val oracleLengths = mutable.HashMap.empty[RecordIndex, Int]
			val pendingBatches = mutable.ArrayDeque.empty[(RecordIndex, Array[WalBinaryFormat.EncodedWalRecord])]

			var expectedCount = 0L
			var expectedBytes = 0L
			var expectedUpperBound = 0L
			var checkActive = false

			val inspectorPolicy: WalCompactionPolicy = (ctx: WalCompactionContext) => {
				if checkActive then {
					assertEquals(ctx.compactableRecordCount, expectedCount, s"compactableRecordCount mismatch (offset=$oracleOffset, firstEmpty=$oracleFirstEmpty)")
					assertEquals(ctx.compactableRecordBytes, expectedBytes, s"compactableRecordBytes mismatch (offset=$oracleOffset, firstEmpty=$oracleFirstEmpty, upperBound=$expectedUpperBound)")
					var k = 0
					while k < expectedCount.toInt do {
						val expectedLen = oracleLengths.getOrElse(expectedUpperBound - k.toLong, 0).toLong
						assertEquals(ctx.compactableRecordBytesFromNewest(k), expectedLen, s"compactableRecordBytesFromNewest($k) mismatch at index ${expectedUpperBound - k.toLong}")
						k += 1
					}
					assertEquals(ctx.compactableRecordBytesFromNewest(-1), 0L)
					assertEquals(ctx.compactableRecordBytesFromNewest(expectedCount.toInt), 0L)
				}
				ConsensusStorageCdm.NoCompaction
			}

			val stubMetrics: StreamCompactionMetrics = new StreamCompactionMetrics {
				override def oldestRecordSegmentId: Long = 0L
			}
			val ws = new host.DurableWorkspace(
				initialTerm = 1.asInstanceOf[Term],
				initialVotedFor = Maybe.empty,
				initialSnapshot = Maybe.empty,
				initialLogBufferOffset = 1L,
				initialRecords = Array.empty[Record],
				initialRecordByteLengths = Array.empty[Int],
				walEngine = null.asInstanceOf[WalEngine],
				compactionMetrics = stubMetrics,
				compactionPolicy = inspectorPolicy
			)

			def verifyAt(highestApplied: RecordIndex): Unit = {
				val upperBound = highestApplied.min(oracleFirstEmpty - 1L)
				val count = (upperBound - oracleOffset + 1L).max(0L)
				if count <= 0L then {
					checkActive = false
					assertEquals(ws.determineCompactionRetention(highestApplied), ConsensusStorageCdm.NoCompaction)
					assertEquals(ws.compactableRecordBytes, 0L)
				} else {
					var sum = 0L
					var idx = oracleOffset
					while idx <= upperBound do {
						sum += oracleLengths.getOrElse(idx, 0).toLong
						idx += 1L
					}
					expectedCount = count
					expectedBytes = sum
					expectedUpperBound = upperBound
					checkActive = true
					assertEquals(ws.determineCompactionRetention(highestApplied), ConsensusStorageCdm.NoCompaction)
					checkActive = false
				}
			}

			def verifyAllBounds(): Unit = {
				// Underflow, partial mid-range, exact tail, overshoot, and retreating index check.
				verifyAt(oracleOffset - 1L)
				val liveCount = oracleFirstEmpty - oracleOffset
				if liveCount > 0L then {
					verifyAt(oracleOffset + liveCount / 2L)
					verifyAt(oracleFirstEmpty - 1L)
					verifyAt(oracleFirstEmpty + 3L)
					verifyAt(oracleOffset)
					verifyAt(oracleFirstEmpty - 1L)
				} else {
					verifyAt(oracleFirstEmpty + 3L)
				}
			}

			def makeEncodedBatch(lengths: Vector[Int]): Array[WalBinaryFormat.EncodedWalRecord] = {
				val arr = new Array[WalBinaryFormat.EncodedWalRecord](lengths.length)
				var i = 0
				while i < lengths.length do {
					arr(i) = new WalBinaryFormat.EncodedWalRecord(Array.emptyByteArray, lengths(i), IArray.empty, null)
					i += 1
				}
				arr
			}

			def applyPersistedBatchToOracle(firstIdx: RecordIndex, encoded: Array[WalBinaryFormat.EncodedWalRecord]): Unit = {
				var i = 0
				while i < encoded.length do {
					val idx = firstIdx + i
					if idx >= oracleOffset && idx < oracleFirstEmpty then {
						oracleLengths.put(idx, encoded(i).totalByteLength.toInt)
					}
					i += 1
				}
			}

			def makeSnap(lastIncluded: RecordIndex): SnapshotData[String] =
				SnapshotData(lastIncluded, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(Array.emptyByteArray))

			var seq = 1L
			steps.foreach {
				case WorkspaceStep.AppendBatch(lengths, persistNow, persistPending) =>
					val firstIdx = oracleFirstEmpty
					lengths.foreach { _ =>
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", seq, "p")))
						oracleLengths.put(oracleFirstEmpty, 0)
						oracleFirstEmpty += 1L
						seq += 1L
					}
					val encoded = makeEncodedBatch(lengths)
					if persistNow then {
						ws.recordPersistedByteLengths(firstIdx, encoded)
						applyPersistedBatchToOracle(firstIdx, encoded)
					} else {
						pendingBatches.append((firstIdx, encoded))
					}
					if persistPending && pendingBatches.nonEmpty then {
						val (pFirst, pEnc) = pendingBatches.removeHead()
						ws.recordPersistedByteLengths(pFirst, pEnc)
						applyPersistedBatchToOracle(pFirst, pEnc)
					}
					verifyAllBounds()

				case WorkspaceStep.TruncatePrefix(dropOffset) =>
					val liveCount = (oracleFirstEmpty - oracleOffset).toInt
					val drop = if dropOffset < 0 then 0 else if dropOffset > liveCount + 2 then liveCount + 2 else dropOffset
					val newOffset = oracleOffset + drop.toLong
					if newOffset > oracleOffset then {
						ws.truncatePrefix(makeSnap(newOffset - 1L))
						var idx = oracleOffset
						while idx < newOffset do {
							oracleLengths.remove(idx)
							idx += 1L
						}
						oracleOffset = newOffset
						if oracleFirstEmpty < newOffset then oracleFirstEmpty = newOffset
						pendingBatches.filterInPlace { case (f, enc) => f + enc.length > oracleOffset }
					}
					verifyAllBounds()

				case WorkspaceStep.TruncateSuffix(cutOffset) =>
					val liveCount = (oracleFirstEmpty - oracleOffset).toInt
					val cut = if cutOffset < 0 then oracleOffset else oracleOffset + math.min(cutOffset, liveCount).toLong
					ws.truncateSuffix(cut)
					if cut < oracleFirstEmpty then {
						var idx = cut
						while idx < oracleFirstEmpty do {
							oracleLengths.remove(idx)
							idx += 1L
						}
						oracleFirstEmpty = cut
					}
					verifyAllBounds()

				case WorkspaceStep.ResetLog(jump, tailLengths, persistTail) =>
					val lastIncluded = oracleFirstEmpty + jump
					val tailRecords = Array.tabulate[Record](tailLengths.length) { _ =>
						val s = seq
						seq += 1L
						CommandRecord(1.asInstanceOf[Term], SimpleCommand("r", s, "t"))
					}
					ws.resetLog(makeSnap(lastIncluded), IArray.unsafeFromArray(tailRecords))
					oracleLengths.clear()
					pendingBatches.clear()
					oracleOffset = lastIncluded + 1L
					oracleFirstEmpty = oracleOffset
					tailLengths.foreach { _ =>
						oracleLengths.put(oracleFirstEmpty, 0)
						oracleFirstEmpty += 1L
					}
					if tailLengths.nonEmpty then {
						val encoded = makeEncodedBatch(tailLengths)
						if persistTail then {
							ws.recordPersistedByteLengths(oracleOffset, encoded)
							applyPersistedBatchToOracle(oracleOffset, encoded)
						} else {
							pendingBatches.append((oracleOffset, encoded))
						}
					}
					verifyAllBounds()

				case WorkspaceStep.Evaluate(mode) =>
					val live = oracleFirstEmpty - oracleOffset
					val candidate = mode match {
						case 0 => oracleOffset - 1L
						case 1 => oracleOffset
						case 2 => oracleOffset + live / 2L
						case 3 => oracleFirstEmpty - 1L
						case _ => oracleFirstEmpty + 5L
					}
					verifyAt(candidate)
			}
		}
	}
}
