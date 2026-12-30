package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BufferByteSource, Maybe}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.util.Random

/** Tests for write-driven rollover-triggered dormant-stream WAL relocation: bounded disk retention, zero wakeup of dormant streams, embedded `ByteSource` record relocation, `originWalSequence` fencing under concurrent mutations, and crash cut-points. */
class WalRelocationSuite extends FunSuite {

	test("dormant stream pinning oldest segment is relocated transparently during hot-stream rollovers with bounded disk usage and zero wakeup") {
		withTempDir("wal-reloc-dormant-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 16 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 2,
					relocationLiveByteRatioThreshold = 0.5,
					maxRelocationBytesPerRollover = 1024 * 1024L
				)
				val ec = SoleElectorateChange(3.asInstanceOf[Term], "ec-3", 3.asInstanceOf[Term], Set("n1", "n2", "n3"), Set("n1", "n2", "n3"))
				val dormantBlobBytes = new Array[Byte](2048)
				new Random(404L).nextBytes(dormantBlobBytes)

				val engine = WalEngine.open(cfg)
				val dormantSid = WalStreamId(10L)
				val hotSid = WalStreamId(20L)
				try {
					// Dormant stream writes term, vote, snapshot at index 5, and uncompacted records 6..8 (including a ByteSource command), then releases workspace and goes silent!
					val dormantHost = new BlobPersistenceHost(dp.provide("dormant"))
					val dormantSt = new dormantHost.DurableStorage(engine, dormantSid)
					val dormantWs = awaitCapture(dormantHost.sequencer)(dormantSt.load)
					awaitCapture(dormantHost.sequencer) {
						dormantWs.setTermAndVote(5.asInstanceOf[Term], Maybe("n2"))
						dormantWs.resetLog(
							SnapshotData(5L, 3.asInstanceOf[Term], ec, 5L, BufferByteSource("dormant-snap-state".getBytes)),
							IArray(
								LeaderTransition(4.asInstanceOf[Term]),
								CommandRecord(5.asInstanceOf[Term], new StagedBlobCommand(77L, "dormant-blob", BufferByteSource(dormantBlobBytes))),
								CommandRecord(5.asInstanceOf[Term], new StagedBlobCommand(78L, "dormant-small", BufferByteSource("tiny".getBytes)))
							)
						)
						dormantSt.save(dormantWs)
					}
					// Release dormant workspace so no in-memory WalSliceByteSource holds a segment-1 reader lease (simulating passivated/dormant stream).
					awaitCapture(dormantHost.sequencer)(dormantWs.release())

					// Hot stream writes across many rollovers with periodic prefix compaction.
					val hotHost = new SimplePersistenceHost(dp.provide("hot"))
					val hotSt = new hotHost.DurableStorage(engine, hotSid)
					val hotWs = awaitCapture(hotHost.sequencer)(hotSt.load)
					var seq = 1L
					while seq <= 250L do {
						awaitCapture(hotHost.sequencer) {
							hotWs.setCurrentTerm(1.asInstanceOf[Term])
							hotWs.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("hot", seq, "x" * 600)))
							hotSt.save(hotWs)
						}
						if seq % 15L == 0L then {
							awaitCapture(hotHost.sequencer) {
								hotWs.truncatePrefix(SnapshotData(seq, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(s"hot-snap-$seq".getBytes)))
								hotSt.save(hotWs)
							}
						}
						seq += 1L
					}

					assert(engine.rolloverCount >= 5L, s"Expected multiple rollovers, got ${engine.rolloverCount}")
					val seg1Path = WalEngine.segmentPath(dir, 1L)
					assert(eventually(timeoutMs = 5000L)(!Files.exists(seg1Path)), "Old segment 1 must be relocated and deleted from disk")
					assert(engine.relocatedAnchorCount > 0L, "Expected relocated metadata anchor count > 0")
					assert(engine.relocatedRecordCount >= 3L, s"Expected >= 3 relocated records, got ${engine.relocatedRecordCount}")

					val remainingSegments = Files.list(dir).filter(p => p.getFileName.toString.endsWith(".log")).toList
					assert(
						remainingSegments.size() <= 6,
						s"Expected bounded WAL segment retention, found ${remainingSegments.size()} segments: $remainingSegments"
					)
					awaitCapture(hotHost.sequencer)(hotWs.release())
				} finally engine.close()

				// Reopen WalEngine and verify dormant stream recovered 100% identically despite segment 1 having been deleted!
				val rec = WalEngine.open(cfg)
				try {
					val dormantHost = new BlobPersistenceHost(dp.provide("dormant-rec"))
					val dormantSt = new dormantHost.DurableStorage(rec, dormantSid)
					val ws = awaitCapture(dormantHost.sequencer)(dormantSt.load)
					assertEquals(ws.getCurrentTerm, 5.asInstanceOf[Term])
					assertEquals(ws.getVotedFor, Maybe("n2"))
					assertEquals(ws.logBufferOffset, 6L)
					assertEquals(ws.firstEmptyRecordIndex, 9L)
					assertEquals(new String(readAllBytesSync(ws.latestSnapshot.get.stateMachineSnapshot)), "dormant-snap-state")
					assertEquals(ws.getRecordAt(6L), LeaderTransition(4.asInstanceOf[Term]))

					val rec7 = ws.getRecordAt(7L).asInstanceOf[CommandRecord[StagedBlobCommand]]
					assertEquals(rec7.term, 5.asInstanceOf[Term])
					assertEquals(rec7.command.id, 77L)
					assertEquals(rec7.command.label, "dormant-blob")
					assertEquals(readAllBytesSync(rec7.command.blob).toSeq, dormantBlobBytes.toSeq)

					val rec8 = ws.getRecordAt(8L).asInstanceOf[CommandRecord[StagedBlobCommand]]
					assertEquals(rec8.command.id, 78L)
					assertEquals(new String(readAllBytesSync(rec8.command.blob)), "tiny")

					awaitCapture(dormantHost.sequencer)(ws.release())
				} finally rec.close()
			}
		}
	}

	test("concurrent relocation races against active stream TruncateSuffix, TruncatePrefix, and LogReset without resurrecting stale records") {
		withTempDir("wal-reloc-race-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 8 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 1,
					relocationLiveByteRatioThreshold = 1.0,
					maxRelocationBytesPerRollover = 1024 * 1024L
				)
				val ec = SoleElectorateChange(2.asInstanceOf[Term], "ec", 2.asInstanceOf[Term], Set("n1"), Set("n1"))
				val engine = WalEngine.open(cfg)
				val racingSid = WalStreamId(1L)
				val hotSid = WalStreamId(2L)
				try {
					val hostR = new SimplePersistenceHost(dp.provide("race-r"))
					val hostH = new SimplePersistenceHost(dp.provide("race-h"))
					val stR = new hostR.DurableStorage(engine, racingSid)
					val stH = new hostH.DurableStorage(engine, hotSid)
					val wsR = awaitCapture(hostR.sequencer)(stR.load)
					val wsH = awaitCapture(hostH.sequencer)(stH.load)

					// Racing stream writes records 1..10 into segment 1.
					awaitCapture(hostR.sequencer) {
						wsR.setCurrentTerm(1.asInstanceOf[Term])
						var i = 1
						while i <= 10 do {
							wsR.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("r", i.toLong, "old-" + i)))
							i += 1
						}
						stR.save(wsR)
					}

					// Concurrently drive hot-stream rollovers (triggering relocation of segment 1) while racing stream truncates suffix 6..10, appends new 6..8, and compacts prefix 1..5!
					val stopHot = new AtomicBoolean(false)
					val hotThread = new Thread(() => {
						var k = 1L
						while !stopHot.get() && k <= 120L do {
							awaitCapture(hostH.sequencer) {
								wsH.setCurrentTerm(1.asInstanceOf[Term])
								wsH.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", k, "h" * 500)))
								stH.save(wsH)
							}
							if k % 10L == 0L then {
								awaitCapture(hostH.sequencer) {
									wsH.truncatePrefix(SnapshotData(k, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(s"h-$k".getBytes)))
									stH.save(wsH)
								}
							}
							k += 1L
						}
					})
					hotThread.start()

					// Perform rapid mutations on racingSid while rollovers/relocations fire concurrently.
					awaitCapture(hostR.sequencer) {
						wsR.truncateSuffix(6L)
						wsR.setCurrentTerm(2.asInstanceOf[Term])
						wsR.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("r", 600L, "new-6")))
						wsR.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("r", 700L, "new-7")))
						stR.save(wsR)
					}
					awaitCapture(hostR.sequencer) {
						wsR.truncatePrefix(SnapshotData(5L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("r-snap-5".getBytes)))
						stR.save(wsR)
					}

					hotThread.join(15000L)
					stopHot.set(true)
					awaitCapture(hostR.sequencer)(wsR.release())
					awaitCapture(hostH.sequencer)(wsH.release())
				} finally engine.close()

				// Reopen and verify racingSid has strictly [6, 8) with new-6, new-7 and NO resurrected old records 1..5 or old 6..10!
				val rec = WalEngine.open(cfg)
				try {
					val hostR = new SimplePersistenceHost(dp.provide("race-r-rec"))
					val wsR = awaitCapture(hostR.sequencer)(new hostR.DurableStorage(rec, racingSid).load)
					assertEquals(wsR.getCurrentTerm, 2.asInstanceOf[Term])
					assertEquals(wsR.logBufferOffset, 6L)
					assertEquals(wsR.firstEmptyRecordIndex, 8L)
					assertEquals(wsR.getRecordAt(6L), CommandRecord(2.asInstanceOf[Term], SimpleCommand("r", 600L, "new-6")))
					assertEquals(wsR.getRecordAt(7L), CommandRecord(2.asInstanceOf[Term], SimpleCommand("r", 700L, "new-7")))
					assertEquals(new String(readAllBytesSync(wsR.latestSnapshot.get.stateMachineSnapshot)), "r-snap-5")
					awaitCapture(hostR.sequencer)(wsR.release())
				} finally rec.close()
			}
		}
	}

	test("recovery succeeds cleanly when crashing immediately after relocation fsync before old segment deletion") {
		withTempDir("wal-reloc-crash-window-") { dir =>
			withSchedulingDp { dp =>
				// Keep an active reader lease on segment 1 (via an unclosed WalSliceByteSource) so segment 1 stays on disk after relocation fsync, simulating crash between relocation commit and old segment delete!
				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 8 * 1024L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 1,
					relocationLiveByteRatioThreshold = 1.0
				)
				val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec", 1.asInstanceOf[Term], Set("n1"), Set("n1"))
				val engine = WalEngine.open(cfg)
				val sid1 = WalStreamId(1L)
				val sid2 = WalStreamId(2L)
				try {
					val host1 = new BlobPersistenceHost(dp.provide("win-1"))
					val host2 = new SimplePersistenceHost(dp.provide("win-2"))
					val st1 = new host1.DurableStorage(engine, sid1)
					val st2 = new host2.DurableStorage(engine, sid2)
					val ws1 = awaitCapture(host1.sequencer)(st1.load)
					val ws2 = awaitCapture(host2.sequencer)(st2.load)

					// Keep ws1 open (NOT released!) so its WalSliceByteSource holds a reader lease on segment 1, delaying unlink!
					awaitCapture(host1.sequencer) {
						ws1.setTermAndVote(3.asInstanceOf[Term], Maybe("n1"))
						ws1.appendRecord(CommandRecord(3.asInstanceOf[Term], new StagedBlobCommand(9L, "pinned", BufferByteSource("pinned-payload".getBytes))))
						st1.save(ws1)
					}

					var k = 1L
					while engine.relocatedRecordCount == 0L && k <= 100L do {
						awaitCapture(host2.sequencer) {
							ws2.setCurrentTerm(1.asInstanceOf[Term])
							ws2.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", k, "x" * 500)))
							st2.save(ws2)
						}
						if k % 8L == 0L then {
							awaitCapture(host2.sequencer) {
								ws2.truncatePrefix(SnapshotData(k, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("s".getBytes)))
								st2.save(ws2)
							}
						}
						k += 1L
					}
					assert(engine.relocatedRecordCount >= 1L)
					// Segment 1 STILL exists on disk because ws1's WalSliceByteSource holds its lease!
					val seg1 = WalEngine.segmentPath(dir, 1L)
					assert(Files.exists(seg1), "Segment 1 should still exist on disk while WalSliceByteSource lease is held")

					// Close WalEngine BEFORE releasing ws1 -> leaves both segment 1 AND relocated frames on disk!
					engine.close()
					awaitCapture(host1.sequencer)(ws1.release())
					awaitCapture(host2.sequencer)(ws2.release())
				} finally {
					if !engine.isClosed then engine.close()
				}

				// Reopen: recovery must see both old segment 1 AND relocated frames, repoint pins to newer segment, and immediately reclaim unpinned segment 1!
				val rec = WalEngine.open(cfg)
				try {
					val seg1 = WalEngine.segmentPath(dir, 1L)
					assert(eventually(timeoutMs = 5000L)(!Files.exists(seg1)), "Recovery should immediately reclaim unpinned sealed segment 1 after repointing to relocated frames")
					val host1 = new BlobPersistenceHost(dp.provide("win-1-rec"))
					val ws1 = awaitCapture(host1.sequencer)(new host1.DurableStorage(rec, sid1).load)
					assertEquals(ws1.getCurrentTerm, 3.asInstanceOf[Term])
					assertEquals(ws1.getVotedFor, Maybe("n1"))
					val rec1 = ws1.getRecordAt(1L).asInstanceOf[CommandRecord[StagedBlobCommand]]
					assertEquals(rec1.command.id, 9L)
					assertEquals(new String(readAllBytesSync(rec1.command.blob)), "pinned-payload")
					awaitCapture(host1.sequencer)(ws1.release())
				} finally rec.close()
			}
		}
	}
}
