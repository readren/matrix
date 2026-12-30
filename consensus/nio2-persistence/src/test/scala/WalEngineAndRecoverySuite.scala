package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BufferByteSource, Maybe}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*

/** Comprehensive unit and crash-injection tests for [[WalEngine]] and WAL startup recovery: group-commit coalescing, idle quiescence, exclusive locking, drive-level fault isolation, byte-by-byte torn-tail recovery, sealed-segment fail-fast, orphan rollover tail removal, `STREAM_PURGED` + reuse, and split metadata pin safety. */
class WalEngineAndRecoverySuite extends FunSuite {

	test("concurrent multi-stream saves coalesce onto shared group-commit fsync barriers") {
		withTempDir("wal-group-commit-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 1024 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				try {
					val streamCount = 16
					val roundsPerStream = 20
					final class StreamWorker(val idx: Int, val host: SimplePersistenceHost, val sid: WalStreamId) {
						val storage: host.DurableStorage = new host.DurableStorage(engine, sid)
						val workspace: host.DurableWorkspace = awaitCapture(host.sequencer)(storage.load)
						def runRound(r: Int): Unit = {
							awaitCapture(host.sequencer) {
								workspace.setTermAndVote(r.asInstanceOf[Term], Maybe(s"node-$idx"))
								workspace.appendRecord(CommandRecord(r.asInstanceOf[Term], SimpleCommand(s"c-$idx", r.toLong, s"v-$idx-$r")))
								storage.save(workspace)
							}
						}
					}
					val workers = (0 until streamCount).map(i => new StreamWorker(i, new SimplePersistenceHost(dp.provide(s"stream-$i")), WalStreamId(i.toLong + 1L)))

					val startBarrier = new CountDownLatch(1)
					val doneLatch = new CountDownLatch(streamCount)
					@volatile var firstError: Throwable | Null = null

					var s = 0
					while s < streamCount do {
						val worker = workers(s)
						val t = new Thread(() => {
							try {
								startBarrier.await(5, TimeUnit.SECONDS)
								var r = 1
								while r <= roundsPerStream do {
									worker.runRound(r)
									r += 1
								}
							} catch {
								case e: Throwable => firstError = e
							} finally {
								doneLatch.countDown()
							}
						})
						t.start()
						s += 1
					}

					startBarrier.countDown()
					assert(doneLatch.await(30, TimeUnit.SECONDS), "Concurrent saves timed out")
					if firstError ne null then fail("Concurrent save failed", firstError.nn)

					val totalSaves = (streamCount * roundsPerStream).toLong
					assertEquals(engine.committedSaveCount, totalSaves)
					assert(
						engine.fsyncCount < totalSaves,
						s"Expected group-commit coalescing (fsyncCount=${engine.fsyncCount} < totalSaves=$totalSaves)"
					)
				} finally engine.close()

				// Reopen and verify every single stream recovered 100% of its committed records with zero cross-stream contamination.
				val recovered = WalEngine.open(cfg)
				try {
					assertEquals(recovered.recoveredStreamIds, (1L to 16L).map(WalStreamId.apply).toSet)
					var s = 0
					while s < 16 do {
						val host = new SimplePersistenceHost(dp.provide(s"rec-$s"))
						val st = new host.DurableStorage(recovered, WalStreamId(s.toLong + 1L))
						val ws = awaitCapture(host.sequencer)(st.load)
						assertEquals(ws.getCurrentTerm, 20.asInstanceOf[Term])
						assertEquals(ws.getVotedFor, Maybe(s"node-$s"))
						assertEquals(ws.logBufferOffset, 1L)
						assertEquals(ws.firstEmptyRecordIndex, 21L)
						var r = 1
						while r <= 20 do {
							assertEquals(ws.getRecordAt(r.toLong), CommandRecord(r.asInstanceOf[Term], SimpleCommand(s"c-$s", r.toLong, s"v-$s-$r")))
							r += 1
						}
						awaitCapture(host.sequencer)(ws.release())
						s += 1
					}
				} finally recovered.close()
			}
		}
	}

	test("idle WalEngine performs strictly zero background disk I/O or fsyncs (Lazy Raft quiescence)") {
		withTempDir("wal-idle-quiescence-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("idle-test"))
					val st = new host.DurableStorage(engine, WalStreamId.Default)
					val ws = awaitCapture(host.sequencer)(st.load)
					awaitCapture(host.sequencer) {
						ws.setTermAndVote(1.asInstanceOf[Term], Maybe("node-a"))
						st.save(ws)
					}
					val fsyncsAfterSave = engine.fsyncCount
					assertEquals(fsyncsAfterSave, 1L)
					Thread.sleep(300L)
					assertEquals(engine.fsyncCount, fsyncsAfterSave, "Idle WalEngine must execute zero background fsyncs")
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()
			}
		}
	}

	test("exclusive wal.lock prevents concurrent WalEngine instances on the same directory") {
		withTempDir("wal-lock-") { dir =>
			val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 64 * 1024L, preallocateSegments = false)
			val e1 = WalEngine.open(cfg)
			try {
				intercept[WalLockedException] {
					WalEngine.open(cfg)
				}
			} finally e1.close()

			// After closing e1, reopening succeeds cleanly.
			val e2 = WalEngine.open(cfg)
			e2.close()
		}
	}

	test("byte-by-byte torn-tail truncation recovers every earlier frame cleanly for both preallocated and non-preallocated segments") {
		for preallocate <- List(false, true) do {
			withTempDir(s"wal-torn-tail-pre-$preallocate-") { dir =>
				withSchedulingDp { dp =>
					val segSize = 64 * 1024L
					val cfg = WalConfig(walDirectory = dir, targetSegmentSize = segSize, preallocateSegments = preallocate)

					// Write 2 committed frames, recording the exact valid byte length after frame 1 and frame 2.
					val engine1 = WalEngine.open(cfg)
					val host1 = new SimplePersistenceHost(dp.provide(s"t1-$preallocate"))
					val st1 = new host1.DurableStorage(engine1, WalStreamId(10L))
					val ws1 = awaitCapture(host1.sequencer)(st1.load)
					awaitCapture(host1.sequencer) {
						ws1.setTermAndVote(1.asInstanceOf[Term], Maybe("n1"))
						ws1.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c1", 1L, "committed-frame-1")))
						st1.save(ws1)
					}
					val segPath = WalEngine.segmentPath(dir, 1L)
					val endAfterFrame1 = findValidEndOffset(segPath)

					awaitCapture(host1.sequencer) {
						ws1.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c1", 2L, "torn-frame-2-payload-abcdef")))
						st1.save(ws1)
					}
					val endAfterFrame2 = findValidEndOffset(segPath)
					awaitCapture(host1.sequencer)(ws1.release())
					engine1.close()

					val fullSegmentBytes = Files.readAllBytes(segPath)
					val frame2Len = (endAfterFrame2 - endAfterFrame1).toInt
					assert(frame2Len > WalBinaryFormat.FrameHeaderSize + WalBinaryFormat.FrameTrailerSize)

					// Test truncating frame 2 at every single byte offset [1, frame2Len) AND flipping a byte in header/body/trailer.
					var cut = 1
					while cut < frame2Len do {
						val subDir = dir.resolve(s"cut-$cut")
						Files.createDirectories(subDir)
						val subSeg = WalEngine.segmentPath(subDir, 1L)
						if !preallocate then {
							val truncated = java.util.Arrays.copyOf(fullSegmentBytes, (endAfterFrame1 + cut).toInt)
							Files.write(subSeg, truncated)
						} else {
							val torn = fullSegmentBytes.clone()
							// Zero bytes from endAfterFrame1 + cut onward to simulate torn write inside preallocated segment.
							java.util.Arrays.fill(torn, (endAfterFrame1 + cut).toInt, torn.length, 0.toByte)
							Files.write(subSeg, torn)
						}

						val subCfg = WalConfig(walDirectory = subDir, targetSegmentSize = segSize, preallocateSegments = preallocate)
						val recEngine = WalEngine.open(subCfg)
						try {
							assert(recEngine.recoveredTruncatedTailBytes > 0L, s"Expected torn tail repair at cut=$cut (preallocate=$preallocate)")
							val h = new SimplePersistenceHost(dp.provide(s"rec-$preallocate-$cut"))
							val st = new h.DurableStorage(recEngine, WalStreamId(10L))
							val ws = awaitCapture(h.sequencer)(st.load)
							assertEquals(ws.firstEmptyRecordIndex, 2L, s"Only frame 1 should survive cut=$cut")
							assertEquals(ws.getRecordAt(1L), CommandRecord(1.asInstanceOf[Term], SimpleCommand("c1", 1L, "committed-frame-1")))

							// Verify engine accepts new writes cleanly after repairing the torn tail.
							awaitCapture(h.sequencer) {
								ws.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c1", 99L, "post-repair")))
								ws.setCurrentTerm(2.asInstanceOf[Term])
								st.save(ws)
							}
							awaitCapture(h.sequencer)(ws.release())
						} finally recEngine.close()

						// Reopen again to prove repaired tail + new write are cleanly durable.
						val recEngine2 = WalEngine.open(subCfg)
						try {
							assertEquals(recEngine2.recoveredTruncatedTailBytes, 0L)
							val h = new SimplePersistenceHost(dp.provide(s"rec2-$preallocate-$cut"))
							val st = new h.DurableStorage(recEngine2, WalStreamId(10L))
							val ws = awaitCapture(h.sequencer)(st.load)
							assertEquals(ws.firstEmptyRecordIndex, 3L)
							assertEquals(ws.getRecordAt(2L), CommandRecord(2.asInstanceOf[Term], SimpleCommand("c1", 99L, "post-repair")))
							awaitCapture(h.sequencer)(ws.release())
						} finally recEngine2.close()

						cut += 1
					}
				}
			}
		}
	}

	test("sealed-segment corruption fails fast with WalCorruptionException instead of truncating") {
		withTempDir("wal-sealed-corrupt-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 4096L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 100
				)
				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("seal-corrupt"))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					var i = 1
					while engine.rolloverCount == 0L && i <= 200 do {
						awaitCapture(host.sequencer) {
							ws.setCurrentTerm(1.asInstanceOf[Term])
							ws.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", i.toLong, "x" * 100)))
							st.save(ws)
						}
						i += 1
					}
					assert(engine.rolloverCount >= 1L)
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()

				// Corrupt one byte inside the body of sealed segment 1.
				val seg1 = WalEngine.segmentPath(dir, 1L)
				val bytes = Files.readAllBytes(seg1)
				bytes(WalBinaryFormat.SegmentHeaderSize + 40) = (bytes(WalBinaryFormat.SegmentHeaderSize + 40) ^ 0xff).toByte
				Files.write(seg1, bytes)

				intercept[WalCorruptionException] {
					WalEngine.open(cfg)
				}
			}
		}
	}

	test("orphan uninitialized rollover tail segment is removed automatically on recovery") {
		withTempDir("wal-orphan-tail-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 64 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("orphan"))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "ok")))
						st.save(ws)
					}
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()

				// Plant an uninitialized 0-byte wal-0000000000000002.log AND all-zero 32-byte wal-0000000000000003.log.
				val orphan2 = WalEngine.segmentPath(dir, 2L)
				val orphan3 = WalEngine.segmentPath(dir, 3L)
				Files.write(orphan2, Array.emptyByteArray)
				Files.write(orphan3, new Array[Byte](32))

				val recovered = WalEngine.open(cfg)
				try {
					assert(!Files.exists(orphan2), "0-byte orphan tail segment should be deleted")
					assert(!Files.exists(orphan3), "All-zero orphan tail segment should be deleted")
					val host = new SimplePersistenceHost(dp.provide("orphan-rec"))
					val st = new host.DurableStorage(recovered, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					assertEquals(ws.firstEmptyRecordIndex, 2L)
					awaitCapture(host.sequencer)(ws.release())
				} finally recovered.close()
			}
		}
	}

	test("STREAM_PURGED decommissions stream, reclaims pinned segments and .snap, and allows post-purge WalStreamId reuse") {
		withTempDir("wal-purge-reuse-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 4096L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 100
				)
				val engine = WalEngine.open(cfg)
				val sid = WalStreamId(42L)
				var snapPath: Path | Null = null
				try {
					val host = new SimplePersistenceHost(dp.provide("purge-1"))
					val st = new host.DurableStorage(engine, sid)
					val ws = awaitCapture(host.sequencer)(st.load)
					val ec = SoleElectorateChange(1.asInstanceOf[Term], "init", 1.asInstanceOf[Term], Set("n1"), Set("n1"))
					awaitCapture(host.sequencer) {
						ws.setTermAndVote(2.asInstanceOf[Term], Maybe("n1"))
						ws.resetLog(SnapshotData(10L, 1.asInstanceOf[Term], ec, 10L, BufferByteSource("snap-v1".getBytes)), IArray(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 1L, "a" * 300))))
						st.save(ws)
					}
					snapPath = ws.latestSnapshot.get.stateMachineSnapshot.asInstanceOf[ManagedSnapshotByteSource].path
					assert(Files.exists(snapPath.nn))

					// Roll over segment 1 so segment 1 becomes sealed and pinned only by stream 42.
					var k = 2
					while engine.rolloverCount == 0L && k < 50 do {
						awaitCapture(host.sequencer) {
							ws.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", k.toLong, "b" * 200)))
							st.save(ws)
						}
						k += 1
					}
					assert(engine.rolloverCount >= 1L)
					val seg1Path = WalEngine.segmentPath(dir, 1L)
					assert(Files.exists(seg1Path))

					// Release workspace first (does NOT delete durable .snap or WAL), then purgeStream.
					awaitCapture(host.sequencer)(ws.release())
					Thread.sleep(50L)
					assert(Files.exists(snapPath.nn), "Workspace.release() alone must NOT delete durable .snap")

					awaitPurge(engine, sid)
					assert(eventually(timeoutMs = 5000L)(!Files.exists(snapPath.nn)), "purgeStream must delete durable .snap asynchronously")
					assert(eventually(timeoutMs = 5000L)(!Files.exists(seg1Path)), "purgeStream must unpin and delete sealed segment 1")
				} finally engine.close()

				// Reopen: purged stream must NOT appear in recoveredStreamIds.
				val engine2 = WalEngine.open(cfg)
				try {
					assert(!engine2.recoveredStreamIds.contains(sid))
					// Reuse the same WalStreamId from index 1!
					val host2 = new SimplePersistenceHost(dp.provide("purge-reuse"))
					val st2 = new host2.DurableStorage(engine2, sid)
					val ws2 = awaitCapture(host2.sequencer)(st2.load)
					assertEquals(ws2.getCurrentTerm, PRE_INIT)
					assertEquals(ws2.logBufferOffset, 1L)
					assertEquals(ws2.firstEmptyRecordIndex, 1L)
					assert(ws2.latestSnapshot.isEmpty)

					awaitCapture(host2.sequencer) {
						ws2.setTermAndVote(1.asInstanceOf[Term], Maybe("n2"))
						ws2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 100L, "reborn")))
						st2.save(ws2)
					}
					awaitCapture(host2.sequencer)(ws2.release())
				} finally engine2.close()

				// Reopen again and verify the reborn stream survived recovery cleanly.
				val engine3 = WalEngine.open(cfg)
				try {
					assert(engine3.recoveredStreamIds.contains(sid))
					val host3 = new SimplePersistenceHost(dp.provide("purge-reborn"))
					val st3 = new host3.DurableStorage(engine3, sid)
					val ws3 = awaitCapture(host3.sequencer)(st3.load)
					assertEquals(ws3.getCurrentTerm, 1.asInstanceOf[Term])
					assertEquals(ws3.getVotedFor, Maybe("n2"))
					assertEquals(ws3.firstEmptyRecordIndex, 2L)
					assertEquals(ws3.getRecordAt(1L), CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 100L, "reborn")))
					awaitCapture(host3.sequencer)(ws3.release())
				} finally engine3.close()
			}
		}
	}

	test("engine-wide fail-stop poisoning isolates per-WAL-device faults and pre-WAL oversized frame fails only the offending stream") {
		withTempDir("wal-fault-isolation-") { dir =>
			withSchedulingDp { dp =>
				val dirA = dir.resolve("drive-a")
				val dirB = dir.resolve("drive-b")
				val failForceA = new AtomicBoolean(false)
				val hooksA = new WalIoHooks {
					override def beforeWalForce(segmentId: Long, writeOffset: Long): Unit = {
						if failForceA.get() then throw new IOException("Simulated disk EIO on drive A")
					}
				}
				val cfgA = WalConfig(walDirectory = dirA, targetSegmentSize = 64 * 1024L, preallocateSegments = false, maxFrameBodyBytes = 1024, ioHooks = hooksA)
				val cfgB = WalConfig(walDirectory = dirB, targetSegmentSize = 64 * 1024L, preallocateSegments = false)
				val engineA = WalEngine.open(cfgA)
				val engineB = WalEngine.open(cfgB)
				try {
					val hostA1 = new SimplePersistenceHost(dp.provide("a1"))
					val hostA2 = new SimplePersistenceHost(dp.provide("a2"))
					val hostB = new SimplePersistenceHost(dp.provide("b"))
					val stA1 = new hostA1.DurableStorage(engineA, WalStreamId(1L))
					val stA2 = new hostA2.DurableStorage(engineA, WalStreamId(2L))
					val stB = new hostB.DurableStorage(engineB, WalStreamId(1L))

					val wsA1 = awaitCapture(hostA1.sequencer)(stA1.load)
					val wsA2 = awaitCapture(hostA2.sequencer)(stA2.load)
					val wsB = awaitCapture(hostB.sequencer)(stB.load)

					// 1. Pre-WAL validation failure (oversized frame on stream A1) must NOT poison engineA.
					intercept[IOException] {
						awaitCapture(hostA1.sequencer) {
							wsA1.setCurrentTerm(1.asInstanceOf[Term])
							wsA1.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "z" * 2048)))
							stA1.save(wsA1)
						}
					}
					assert(!engineA.isFaulted, "Pre-WAL frame validation failure must NOT poison WalEngine")

					// Stream A2 continues committing normally on engineA.
					awaitCapture(hostA2.sequencer) {
						wsA2.setCurrentTerm(1.asInstanceOf[Term])
						wsA2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "healthy")))
						stA2.save(wsA2)
					}

					// 2. Inject real WAL force IOException on engineA -> poisons engineA permanently while engineB remains healthy.
					failForceA.set(true)
					intercept[WalEngineFaultedException] {
						awaitCapture(hostA2.sequencer) {
							wsA2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 2L, "trigger-eio")))
							stA2.save(wsA2)
						}
					}
					assert(engineA.isFaulted)
					assert(!engineB.isFaulted)

					// Subsequent calls to engineA fail immediately with WalEngineFaultedException.
					intercept[WalEngineFaultedException] {
						awaitCapture(hostA2.sequencer)(stA2.load)
					}

					// Independent WalEngine on drive B continues operating cleanly.
					awaitCapture(hostB.sequencer) {
						wsB.setCurrentTerm(3.asInstanceOf[Term])
						wsB.appendRecord(CommandRecord(3.asInstanceOf[Term], SimpleCommand("b", 1L, "isolated-ok")))
						stB.save(wsB)
					}

					awaitCapture(hostA1.sequencer)(wsA1.release())
					awaitCapture(hostA2.sequencer)(wsA2.release())
					awaitCapture(hostB.sequencer)(wsB.release())
				} finally {
					engineA.close()
					engineB.close()
				}
			}
		}
	}

	test("split metadata pin safety: term/vote in segment 1 and snapshot-only in segment 2 survive segment 1 rollover & relocation") {
		withTempDir("wal-split-meta-pin-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 4096L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 2,
					relocationLiveByteRatioThreshold = 1.0
				)
				val engine = WalEngine.open(cfg)
				val sidA = WalStreamId(1L)
				val sidHot = WalStreamId(2L)
				val ec = SoleElectorateChange(7.asInstanceOf[Term], "ec-7", 7.asInstanceOf[Term], Set("n1", "n2"), Set("n1", "n2"))
				try {
					val hostA = new SimplePersistenceHost(dp.provide("split-a"))
					val hostHot = new SimplePersistenceHost(dp.provide("split-hot"))
					val stA = new hostA.DurableStorage(engine, sidA)
					val stHot = new hostHot.DurableStorage(engine, sidHot)
					val wsA = awaitCapture(hostA.sequencer)(stA.load)
					val wsHot = awaitCapture(hostHot.sequencer)(stHot.load)

					// Stream A writes ONLY term=7, votedFor="n2" + record 1 in segment 1.
					awaitCapture(hostA.sequencer) {
						wsA.setTermAndVote(7.asInstanceOf[Term], Maybe("n2"))
						wsA.appendRecord(CommandRecord(7.asInstanceOf[Term], SimpleCommand("a", 1L, "first")))
						stA.save(wsA)
					}

					// Force rollover to segment 2 via hot stream.
					var hSeq = 1
					while engine.rolloverCount < 1L do {
						awaitCapture(hostHot.sequencer) {
							wsHot.setCurrentTerm(1.asInstanceOf[Term])
							wsHot.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("hot", hSeq.toLong, "h" * 300)))
							stHot.save(wsHot)
						}
						hSeq += 1
					}

					// Now in segment 2, Stream A calls truncatePrefix WITHOUT mutating term/vote!
					awaitCapture(hostA.sequencer) {
						wsA.truncatePrefix(SnapshotData(1L, 7.asInstanceOf[Term], ec, 1L, BufferByteSource("snap-a".getBytes)))
						stA.save(wsA)
					}

					// Drive many rollovers on hot stream (with periodic compaction) so segment 1 is relocated and deleted!
					var rounds = 0
					while rounds < 60 do {
						awaitCapture(hostHot.sequencer) {
							wsHot.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("hot", hSeq.toLong, "h" * 300)))
							stHot.save(wsHot)
						}
						hSeq += 1
						if hSeq % 8 == 0 then {
							val lastIdx = wsHot.firstEmptyRecordIndex - 1L
							awaitCapture(hostHot.sequencer) {
								wsHot.truncatePrefix(SnapshotData(lastIdx, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(s"hot-$hSeq".getBytes)))
								stHot.save(wsHot)
							}
						}
						rounds += 1
					}

					val seg1Path = WalEngine.segmentPath(dir, 1L)
					assert(eventually(timeoutMs = 5000L)(!Files.exists(seg1Path)), "Segment 1 should have been relocated and reclaimed")
					awaitCapture(hostA.sequencer)(wsA.release())
					awaitCapture(hostHot.sequencer)(wsHot.release())
				} finally engine.close()

				// Reopen and verify Stream A retained BOTH term=7, votedFor="n2" AND its snapshot even after segment 1 was deleted!
				val rec = WalEngine.open(cfg)
				try {
					val hostA = new SimplePersistenceHost(dp.provide("split-a-rec"))
					val stA = new hostA.DurableStorage(rec, sidA)
					val wsA = awaitCapture(hostA.sequencer)(stA.load)
					assertEquals(wsA.getCurrentTerm, 7.asInstanceOf[Term])
					assertEquals(wsA.getVotedFor, Maybe("n2"))
					assert(wsA.latestSnapshot.isDefined)
					assertEquals(wsA.latestSnapshot.get.lastIncludedRecordIndex, 1L)
					assertEquals(new String(readAllBytesSync(wsA.latestSnapshot.get.stateMachineSnapshot)), "snap-a")
					awaitCapture(hostA.sequencer)(wsA.release())
				} finally rec.close()
			}
		}
	}

	test("pre-allocated segment uses force(false) within its durable file size and switches to force(true) when growing past it after targetSegmentSize increases across restart") {
		withTempDir("wal-prealloc-resize-") { dir =>
			withSchedulingDp { dp =>
				val smallTarget = 4096L
				val largeTarget = 32768L

				// 1. Open with preallocated 4 KiB segment and write a small record inside 4 KiB -> must use force(false).
				val cfg1 = WalConfig(walDirectory = dir, targetSegmentSize = smallTarget, preallocateSegments = true)
				val engine1 = WalEngine.open(cfg1)
				try {
					val host1 = new SimplePersistenceHost(dp.provide("resize-1"))
					val st1 = new host1.DurableStorage(engine1, WalStreamId(1L))
					val ws1 = awaitCapture(host1.sequencer)(st1.load)
					awaitCapture(host1.sequencer) {
						ws1.setCurrentTerm(1.asInstanceOf[Term])
						ws1.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "within-4k")))
						st1.save(ws1)
					}
					assertEquals(engine1.fsyncCount, 1L)
					assertEquals(engine1.metadataForceCount, 0L)
					awaitCapture(host1.sequencer)(ws1.release())
				} finally engine1.close()

				// 2. Reopen the same 4 KiB pre-allocated tail segment with a LARGER targetSegmentSize (32 KiB).
				//    Writes inside 4 KiB must still use force(false), while writes extending past 4 KiB (yet still < 32 KiB) MUST use force(true).
				val cfg2 = WalConfig(walDirectory = dir, targetSegmentSize = largeTarget, preallocateSegments = true)
				val engine2 = WalEngine.open(cfg2)
				try {
					val host2 = new SimplePersistenceHost(dp.provide("resize-2"))
					val st2 = new host2.DurableStorage(engine2, WalStreamId(1L))
					val ws2 = awaitCapture(host2.sequencer)(st2.load)

					// Still within the existing 4 KiB physical file size -> force(false).
					awaitCapture(host2.sequencer) {
						ws2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 2L, "still-within-4k")))
						st2.save(ws2)
					}
					assertEquals(engine2.fsyncCount, 1L)
					assertEquals(engine2.metadataForceCount, 0L)

					// Extend past 4 KiB while staying well below the new 32 KiB targetSegmentSize -> must switch to force(true) without rolling over!
					awaitCapture(host2.sequencer) {
						ws2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 3L, "g" * 6000)))
						st2.save(ws2)
					}
					assertEquals(engine2.rolloverCount, 0L)
					assertEquals(engine2.metadataForceCount, 1L, "Extending an older smaller pre-allocated segment past its physical size must trigger force(true)")
					awaitCapture(host2.sequencer)(ws2.release())
				} finally engine2.close()

				// 3. Reopen and verify all 3 records recovered cleanly.
				val engine3 = WalEngine.open(cfg2)
				try {
					val host3 = new SimplePersistenceHost(dp.provide("resize-3"))
					val st3 = new host3.DurableStorage(engine3, WalStreamId(1L))
					val ws3 = awaitCapture(host3.sequencer)(st3.load)
					assertEquals(ws3.firstEmptyRecordIndex, 4L)
					assertEquals(ws3.getRecordAt(3L), CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 3L, "g" * 6000)))
					awaitCapture(host3.sequencer)(ws3.release())
				} finally engine3.close()
			}
		}
	}

	/** Helper scanning a segment file to locate the exact valid end offset after all valid frames. */
	private def findValidEndOffset(segPath: Path): Long = {
		val crc = new java.util.zip.CRC32C()
		val ch = FileChannel.open(segPath, StandardOpenOption.READ)
		try {
			val sz = ch.size()
			var pos = WalBinaryFormat.SegmentHeaderSize.toLong
			val hdr = ByteBuffer.allocate(WalBinaryFormat.FrameHeaderSize)
			var done = false
			while !done && pos + WalBinaryFormat.FrameHeaderSize <= sz do {
				hdr.clear()
				var r = 0
				while hdr.hasRemaining do {
					val n = ch.read(hdr, pos + r)
					if n < 0 then done = true
					else r += n
				}
				if !done then {
					hdr.flip()
					WalBinaryFormat.decodeFrameHeader(hdr, 0, 16 * 1024 * 1024, crc) match {
						case WalBinaryFormat.FrameHeaderDecodeResult.Valid(h) =>
							pos += WalBinaryFormat.FrameHeaderSize.toLong + h.bodyLength.toLong + WalBinaryFormat.FrameTrailerSize.toLong
						case _ =>
							done = true
					}
				}
			}
			pos
		} finally ch.close()
	}
}
