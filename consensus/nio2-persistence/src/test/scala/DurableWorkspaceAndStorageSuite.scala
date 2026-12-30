package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BufferByteSource, Maybe}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.mutable.ArrayBuffer
import scala.util.Random

/** Tests for [[Nio2PersistenceCdm.DurableWorkspace]] and [[Nio2PersistenceCdm.DurableStorage]]: full `Workspace` SPI compliance, circular ring wrap/growth, borrow-safe `resetLog`, automatic `ByteSource` re-anchoring onto [[WalSliceByteSource]] with immediate `/tmp` unlink, heterogeneous command types sharing one [[WalEngine]], non-blocking `sequencer` verification, and save-failure safety. */
class DurableWorkspaceAndStorageSuite extends FunSuite {

	test("DurableWorkspace ring buffer wrap-around, growth, truncateSuffix, truncatePrefix, and borrow-safe resetLog") {
		withTempDir("ws-spi-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false)
				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("ws-spi"))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)

					// Append 40 records (forcing ring growth 16 -> 32 -> 64).
					runOnDoer(host.sequencer) {
						ws.setTermAndVote(1.asInstanceOf[Term], Maybe("p1"))
						var i = 1
						while i <= 40 do {
							ws.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", i.toLong, s"p-$i")))
							i += 1
						}
						assertEquals(ws.logBufferOffset, 1L)
						assertEquals(ws.firstEmptyRecordIndex, 41L)
						assertEquals(ws.getRecordsBetween(10L, 15L).length, 5)
						assertEquals(ws.getRecordAt(12L), CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 12L, "p-12")))
					}
					awaitCapture(host.sequencer)(st.save(ws))

					// Truncate prefix to index 30 (advancing ringHead), then append 35 more records to exercise wrap-around!
					val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec", 1.asInstanceOf[Term], Set("p1"), Set("p1"))
					runOnDoer(host.sequencer) {
						ws.truncatePrefix(SnapshotData(30L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource("snap-30".getBytes)))
						assertEquals(ws.logBufferOffset, 31L)
						assertEquals(ws.firstEmptyRecordIndex, 41L)
						// Commands 1..30 were discarded.
						assertEquals(host.discardedCommands.size, 30)

						var i = 41
						while i <= 75 do {
							ws.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", i.toLong, s"p-$i")))
							i += 1
						}
						ws.setCurrentTerm(2.asInstanceOf[Term])
						// Verify getRecordsBetween across ring wrap boundary.
						val slice = ws.getRecordsBetween(55L, 76L)
						assertEquals(slice.length, 21)
						assertEquals(slice(0), CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 55L, "p-55")))
						assertEquals(slice(20), CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 75L, "p-75")))
					}
					awaitCapture(host.sequencer)(st.save(ws))

					// Truncate suffix from 70 and append replacements 70'..72'.
					runOnDoer(host.sequencer) {
						ws.truncateSuffix(70L)
						assertEquals(ws.firstEmptyRecordIndex, 70L)
						ws.appendRecord(CommandRecord(3.asInstanceOf[Term], SimpleCommand("c", 700L, "new-70")))
						ws.appendRecord(CommandRecord(3.asInstanceOf[Term], SimpleCommand("c", 701L, "new-71")))
						ws.setCurrentTerm(3.asInstanceOf[Term])
					}
					awaitCapture(host.sequencer)(st.save(ws))

					// resetLog routes non-aliased evicted commands through retireEvictedCommand and preserves aliased tail commands.
					val retiredViaCallback = new ArrayBuffer[SimpleCommand]()
					runOnDoer(host.sequencer) {
						val aliasedRec = ws.getRecordAt(71L).asInstanceOf[CommandRecord[SimpleCommand]]
						val newSnap = SnapshotData(80L, 3.asInstanceOf[Term], ec, 1L, BufferByteSource("snap-80".getBytes))
						ws.resetLog(newSnap, IArray(aliasedRec), cmd => retiredViaCallback += cmd)
						assertEquals(ws.logBufferOffset, 81L)
						assertEquals(ws.firstEmptyRecordIndex, 82L)
						assert(!retiredViaCallback.exists(_ eq aliasedRec.command), "Aliased command in tailRecords must NOT be retired")
						assertEquals(retiredViaCallback.length, 40) // 31..70 (40 non-aliased evicted commands)
					}
					awaitCapture(host.sequencer)(st.save(ws))
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()

				// Reopen and verify exact state after truncatePrefix + truncateSuffix + resetLog!
				val rec = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("ws-spi-rec"))
					val st = new host.DurableStorage(rec, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					assertEquals(ws.getCurrentTerm, 3.asInstanceOf[Term])
					assertEquals(ws.logBufferOffset, 81L)
					assertEquals(ws.firstEmptyRecordIndex, 82L)
					assertEquals(ws.getRecordAt(81L), CommandRecord(3.asInstanceOf[Term], SimpleCommand("c", 701L, "new-71")))
					assertEquals(new String(readAllBytesSync(ws.latestSnapshot.get.stateMachineSnapshot)), "snap-80")
					awaitCapture(host.sequencer)(ws.release())
				} finally rec.close()
			}
		}
	}

	test("ByteSource-backed ClientCommand auto-reanchors to WalSliceByteSource, unlinks /tmp staging immediately post-fsync, and recovers zero-copy") {
		withTempDir("ws-reanchor-") { dir =>
			withSchedulingDp { dp =>
				val stagingDir = dir.resolve("tmp-staging")
				Files.createDirectories(stagingDir)
				val walDir = dir.resolve("wal")
				val cfg = WalConfig(walDirectory = walDir, targetSegmentSize = 1024 * 1024L, preallocateSegments = false)

				val payload = new Array[Byte](128 * 1024)
				new Random(777L).nextBytes(payload)

				val engine = WalEngine.open(cfg)
				try {
					val host = new BlobPersistenceHost(dp.provide("blob-1"))
					val st = new host.DurableStorage(engine, WalStreamId(5L))
					val ws = awaitCapture(host.sequencer)(st.load)

					val (stagingPath, stagedSource) = createStagedFileSource(stagingDir, "cmd-1.bin", payload)
					assert(Files.exists(stagingPath))
					val originalCmd = new StagedBlobCommand(101L, "big-blob", stagedSource)

					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], originalCmd))
						st.save(ws)
					}

					// Immediately after Storage.save settles: original command discarded and ephemeral staging file unlinked!
					assert(host.discardedIds.contains(101L), "Original staged command must be discarded immediately after WAL fsync")
					assert(eventually(timeoutMs = 5000L)(!Files.exists(stagingPath)), "Ephemeral staging file must be unlinked immediately after WAL fsync")

					// Ring slot now holds a WalSliceByteSource-backed re-anchored command.
					val reanchoredRec = runOnDoer(host.sequencer)(ws.getRecordAt(1L).asInstanceOf[CommandRecord[StagedBlobCommand]])
					assert(reanchoredRec.command ne originalCmd)
					assert(reanchoredRec.command.blob.isInstanceOf[WalSliceByteSource])
					assertEquals(reanchoredRec.command.id, 101L)
					assertEquals(reanchoredRec.command.label, "big-blob")

					// Repeatable zero-copy sync and async reads directly from WAL segment slice.
					assertEquals(readAllBytesSync(reanchoredRec.command.blob).toSeq, payload.toSeq)
					assertEquals(readAllBytesAsync(reanchoredRec.command.blob, chunkSize = 4096).toSeq, payload.toSeq)

					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()

				// Reopen WalEngine and verify Storage.load recovers the exact 128 KiB WalSliceByteSource zero-copy!
				val rec = WalEngine.open(cfg)
				try {
					val host = new BlobPersistenceHost(dp.provide("blob-rec"))
					val st = new host.DurableStorage(rec, WalStreamId(5L))
					val ws = awaitCapture(host.sequencer)(st.load)
					val loadedRec = runOnDoer(host.sequencer)(ws.getRecordAt(1L).asInstanceOf[CommandRecord[StagedBlobCommand]])
					assert(loadedRec.command.blob.isInstanceOf[WalSliceByteSource])
					assertEquals(loadedRec.command.id, 101L)
					assertEquals(loadedRec.command.label, "big-blob")
					assertEquals(readAllBytesSync(loadedRec.command.blob).toSeq, payload.toSeq)
					assertEquals(readAllBytesAsync(loadedRec.command.blob, chunkSize = 8192).toSeq, payload.toSeq)
					awaitCapture(host.sequencer)(ws.release())
				} finally rec.close()
			}
		}
	}

	test("heterogeneous ClientCommand types share one WalEngine without cross-stream interference") {
		withTempDir("ws-heterogeneous-") { dir =>
			withSchedulingDp { dp =>
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false)
				val blobBytes = new Array[Byte](16 * 1024)
				new Random(314L).nextBytes(blobBytes)

				val engine = WalEngine.open(cfg)
				try {
					val simpleHost = new SimplePersistenceHost(dp.provide("hetero-simple"))
					val blobHost = new BlobPersistenceHost(dp.provide("hetero-blob"))
					val simpleStorage = new simpleHost.DurableStorage(engine, WalStreamId(100L))
					val blobStorage = new blobHost.DurableStorage(engine, WalStreamId(200L))

					val wsSimple = awaitCapture(simpleHost.sequencer)(simpleStorage.load)
					val wsBlob = awaitCapture(blobHost.sequencer)(blobStorage.load)

					awaitCapture(simpleHost.sequencer) {
						wsSimple.setTermAndVote(2.asInstanceOf[Term], Maybe("s1"))
						wsSimple.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 1L, "text-cmd")))
						simpleStorage.save(wsSimple)
					}
					awaitCapture(blobHost.sequencer) {
						wsBlob.setTermAndVote(4.asInstanceOf[Term], Maybe("b1"))
						wsBlob.appendRecord(CommandRecord(4.asInstanceOf[Term], new StagedBlobCommand(7L, "binary", BufferByteSource(blobBytes))))
						blobStorage.save(wsBlob)
					}

					awaitCapture(simpleHost.sequencer)(wsSimple.release())
					awaitCapture(blobHost.sequencer)(wsBlob.release())
				} finally engine.close()

				val rec = WalEngine.open(cfg)
				try {
					assertEquals(rec.recoveredStreamIds, Set(WalStreamId(100L), WalStreamId(200L)))
					val simpleHost = new SimplePersistenceHost(dp.provide("hetero-simple-rec"))
					val blobHost = new BlobPersistenceHost(dp.provide("hetero-blob-rec"))
					val wsSimple = awaitCapture(simpleHost.sequencer)(new simpleHost.DurableStorage(rec, WalStreamId(100L)).load)
					val wsBlob = awaitCapture(blobHost.sequencer)(new blobHost.DurableStorage(rec, WalStreamId(200L)).load)

					assertEquals(wsSimple.getCurrentTerm, 2.asInstanceOf[Term])
					assertEquals(wsSimple.getRecordAt(1L), CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 1L, "text-cmd")))

					assertEquals(wsBlob.getCurrentTerm, 4.asInstanceOf[Term])
					val recBlob = wsBlob.getRecordAt(1L).asInstanceOf[CommandRecord[StagedBlobCommand]].command
					assertEquals(recBlob.id, 7L)
					assertEquals(readAllBytesSync(recBlob.blob).toSeq, blobBytes.toSeq)

					awaitCapture(simpleHost.sequencer)(wsSimple.release())
					awaitCapture(blobHost.sequencer)(wsBlob.release())
				} finally rec.close()
			}
		}
	}

	test("Storage.save and snapshot staging NEVER execute blocking I/O on the sequencer thread") {
		withTempDir("ws-no-seq-block-") { dir =>
			withSchedulingDp { dp =>
				val sequencerThreadRef = new AtomicReference[Thread](null)
				val ioRanOnSequencer = new AtomicBoolean(false)
				val hooks = new WalIoHooks {
					private def check(): Unit = {
						val seqT = sequencerThreadRef.get()
						if (seqT ne null) && (Thread.currentThread() eq seqT) then ioRanOnSequencer.set(true)
					}
					override def beforeWalWrite(segmentId: Long, offset: Long, byteCount: Int): Unit = check()
					override def beforeWalForce(segmentId: Long, writeOffset: Long): Unit = check()
					override def beforeSnapshotRename(tmpPath: Path, finalPath: Path): Unit = check()
				}
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false, ioHooks = hooks)
				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("no-block"))
					runOnDoer(host.sequencer)(sequencerThreadRef.set(Thread.currentThread()))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)

					val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec", 1.asInstanceOf[Term], Set("n1"), Set("n1"))
					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "hello")))
						ws.truncatePrefix(SnapshotData(1L, 1.asInstanceOf[Term], ec, 1L, BufferByteSource(new Array[Byte](32 * 1024))))
						st.save(ws)
					}
					assert(!ioRanOnSequencer.get(), "Blocking WAL/snapshot I/O must never run on the sequencer thread")
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()
			}
		}
	}

	test("failed snapshot save leaves prior durable snapshot intact on disk and cleans up orphaned snapshot file on restart") {
		withTempDir("ws-failed-snap-save-") { dir =>
			withSchedulingDp { dp =>
				val failNextWrite = new AtomicBoolean(false)
				val hooks = new WalIoHooks {
					override def beforeWalWrite(segmentId: Long, offset: Long, byteCount: Int): Unit = {
						if failNextWrite.get() then throw new IOException("Simulated WAL write failure after snapshot staged")
					}
				}
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false, ioHooks = hooks)
				val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec", 1.asInstanceOf[Term], Set("n1"), Set("n1"))
				var durableSnap1Path: Path | Null = null

				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("fail-snap"))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)

					// Commit snapshot 1 cleanly.
					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.resetLog(SnapshotData(5L, 1.asInstanceOf[Term], ec, 5L, BufferByteSource("snap-1-durable".getBytes)), IArray.empty)
						st.save(ws)
					}
					durableSnap1Path = ws.latestSnapshot.get.stateMachineSnapshot.asInstanceOf[ManagedSnapshotByteSource].path
					val oldSnapHandle = ws.latestSnapshot.get.stateMachineSnapshot

					// Fail WAL write during snapshot 2 save (after snapshot 2's .snap file was already staged, before any WAL bytes hit disk!).
					failNextWrite.set(true)
					intercept[WalEngineFaultedException] {
						awaitCapture(host.sequencer) {
							ws.resetLog(SnapshotData(10L, 1.asInstanceOf[Term], ec, 5L, BufferByteSource("snap-2-uncommitted".getBytes)), IArray.empty)
							st.save(ws)
						}
					}
					// Simulate PrimaryState.saveWorkspace.onError retiring oldSnapHandle and releasing workspace.
					oldSnapHandle.close()
					awaitCapture(host.sequencer)(ws.release())
					Thread.sleep(150L)

					assert(Files.exists(durableSnap1Path.nn), "Prior durable snapshot 1 must NEVER be deleted when snapshot 2 save fails")
				} finally engine.close()

				// Reopen cleanly and verify snapshot 1 is recovered intact and zero orphan snapshot 2 files remain!
				val rec = WalEngine.open(WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false))
				try {
					val host = new SimplePersistenceHost(dp.provide("fail-snap-rec"))
					val st = new host.DurableStorage(rec, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					assert(ws.latestSnapshot.isDefined)
					assertEquals(ws.latestSnapshot.get.lastIncludedRecordIndex, 5L)
					assertEquals(new String(readAllBytesSync(ws.latestSnapshot.get.stateMachineSnapshot)), "snap-1-durable")
					val snapFiles = Files.list(cfg.resolvedSnapshotDirectory).toList
					assertEquals(snapFiles.size(), 1, s"Expected only 1 durable .snap file after recovery, found: $snapFiles")
					awaitCapture(host.sequencer)(ws.release())
				} finally rec.close()
			}
		}
	}

	test("WAL force IOException after un-fsynced write preserves staged snapshot file so same-OS recovery never sees a dangling reference") {
		withTempDir("ws-failed-force-snap-") { dir =>
			withSchedulingDp { dp =>
				val failNextForce = new AtomicBoolean(false)
				val hooks = new WalIoHooks {
					override def beforeWalForce(segmentId: Long, writeOffset: Long): Unit = {
						if failNextForce.get() then throw new IOException("Simulated EIO on FileChannel.force after write hit page cache")
					}
				}
				val cfg = WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false, ioHooks = hooks)
				val ec = SoleElectorateChange(1.asInstanceOf[Term], "ec", 1.asInstanceOf[Term], Set("n1"), Set("n1"))

				val engine = WalEngine.open(cfg)
				try {
					val host = new SimplePersistenceHost(dp.provide("fail-force"))
					val st = new host.DurableStorage(engine, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)

					awaitCapture(host.sequencer) {
						ws.setCurrentTerm(1.asInstanceOf[Term])
						ws.resetLog(SnapshotData(5L, 1.asInstanceOf[Term], ec, 5L, BufferByteSource("snap-1".getBytes)), IArray.empty)
						st.save(ws)
					}

					failNextForce.set(true)
					intercept[WalEngineFaultedException] {
						awaitCapture(host.sequencer) {
							ws.resetLog(SnapshotData(10L, 1.asInstanceOf[Term], ec, 5L, BufferByteSource("snap-2-page-cache".getBytes)), IArray.empty)
							st.save(ws)
						}
					}
					awaitCapture(host.sequencer)(ws.release())
				} finally engine.close()

				// Same-OS reopen: un-fsynced WAL frame survived in OS page cache -> snapshot 2 MUST still exist on disk and recover cleanly!
				val rec = WalEngine.open(WalConfig(walDirectory = dir, targetSegmentSize = 256 * 1024L, preallocateSegments = false))
				try {
					val host = new SimplePersistenceHost(dp.provide("fail-force-rec"))
					val st = new host.DurableStorage(rec, WalStreamId(1L))
					val ws = awaitCapture(host.sequencer)(st.load)
					assert(ws.latestSnapshot.isDefined)
					assertEquals(ws.latestSnapshot.get.lastIncludedRecordIndex, 10L)
					assertEquals(new String(readAllBytesSync(ws.latestSnapshot.get.stateMachineSnapshot)), "snap-2-page-cache")
					awaitCapture(host.sequencer)(ws.release())
				} finally rec.close()
			}
		}
	}
}
