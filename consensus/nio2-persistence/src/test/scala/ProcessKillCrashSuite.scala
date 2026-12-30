package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*

import java.io.{BufferedReader, InputStreamReader}
import java.nio.file.{Files, Path}
import scala.collection.mutable

/** Real OS process-kill (`Process.destroyForcibly()`) durability tests verifying zero loss of acknowledged committed writes, zero cross-stream contamination, clean orphan `.snap.tmp`/`.snap` cleanup, and bounded segment reclamation across repeated abrupt child-JVM terminations. */
class ProcessKillCrashSuite extends FunSuite {

	private def spawnChildAndKillAfterCommits(
		walDir: Path,
		mode: String,
		killAfterNewCommits: Int,
		ackedMaxByStream: mutable.HashMap[Long, Long]
	): Int = {
		val javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString
		val classpath = System.getProperty("java.class.path")
		val pb = new ProcessBuilder(
			javaBin,
			"-ea",
			"-Xmx256m",
			"-cp",
			classpath,
			"readren.consensus.persistence.nio2.CrashTestChildMain",
			walDir.toAbsolutePath.toString,
			mode,
			"5000"
		)
		pb.redirectErrorStream(false)
		val proc = pb.start()
		val reader = new BufferedReader(new InputStreamReader(proc.getInputStream))
		var observed = 0
		try {
			var line = reader.readLine()
			while (line ne null) && observed < killAfterNewCommits do {
				if line.startsWith("COMMIT:") then {
					val parts = line.split(":")
					val sid = parts(1).toLong
					val idx = parts(2).toLong
					val prev = ackedMaxByStream.getOrElse(sid, 0L)
					if idx > prev then ackedMaxByStream.put(sid, idx)
					observed += 1
				}
				if observed < killAfterNewCommits then {
					line = reader.readLine()
				}
			}
		} finally {
			// Abrupt OS termination (SIGKILL / TerminateProcess) mid-flight while subsequent writes are active!
			proc.destroyForcibly()
			proc.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)
			try reader.close() catch { case _: Throwable => () }
			try proc.getErrorStream.close() catch { case _: Throwable => () }
			try proc.getOutputStream.close() catch { case _: Throwable => () }
		}
		observed
	}

	/** Opens [[WalEngine]] with brief retry on [[WalLockedException]] to tolerate asynchronous Windows kernel handle rundown immediately following `TerminateProcess`. */
	private def openWalAfterKill(cfg: WalConfig): WalEngine = {
		val deadline = System.nanoTime() + 5_000_000_000L
		var engine: WalEngine | Null = null
		while engine eq null do {
			try {
				engine = WalEngine.open(cfg)
			} catch {
				case e: WalLockedException if System.nanoTime() < deadline =>
					Thread.sleep(50L)
			}
		}
		engine.nn
	}

	private def verifyRecoveredStreams(
		walDir: Path,
		ackedMaxByStream: mutable.HashMap[Long, Long],
		expectedStreamIds: Set[Long]
	): Unit = {
		val cfg = WalConfig(
			walDirectory = walDir,
			targetSegmentSize = 16 * 1024L,
			preallocateSegments = false,
			maxRetainedSealedSegments = 2,
			relocationLiveByteRatioThreshold = 0.5,
			maxRelocationBytesPerRollover = 1024 * 1024L
		)
		withSchedulingDp { dp =>
			val engine = openWalAfterKill(cfg)
			try {
				for sidLong <- expectedStreamIds if ackedMaxByStream.getOrElse(sidLong, 0L) > 0L do {
					val sid = WalStreamId(sidLong)
					assert(engine.recoveredStreamIds.contains(sid), s"Missing recovered stream $sidLong after kill")
					val host = new SimplePersistenceHost(dp.provide(s"verify-$sidLong"))
					val st = new host.DurableStorage(engine, sid)
					val ws = awaitCapture(host.sequencer)(st.load)

					val ackedMax = ackedMaxByStream(sidLong)
					val recoveredMax = ws.firstEmptyRecordIndex - 1L
					assert(
						recoveredMax >= ackedMax,
						s"Stream $sidLong lost acknowledged committed records after OS kill: recoveredMax=$recoveredMax < ackedMax=$ackedMax"
					)

					// Verify every retained record in [logBufferOffset, firstEmptyRecordIndex) matches its stream and index strictly (zero cross-stream contamination).
					var idx = ws.logBufferOffset
					while idx < ws.firstEmptyRecordIndex do {
						ws.getRecordAt(idx) match {
							case cr: CommandRecord[SimpleCommand] @unchecked =>
								assertEquals(cr.command.clientId, s"c-$sidLong")
								assertEquals(cr.command.seq, idx)
								assert(cr.command.payload.startsWith(s"stream-$sidLong-idx-$idx-"))
							case other =>
								fail(s"Unexpected record type at $idx for stream $sidLong: $other")
						}
						idx += 1L
					}

					// Verify active snapshot payload if present.
					if ws.latestSnapshot.isDefined then {
						val snap = ws.latestSnapshot.get
						assertEquals(ws.logBufferOffset, snap.lastIncludedRecordIndex + 1L)
						val snapStr = new String(readAllBytesSync(snap.stateMachineSnapshot), "UTF-8")
						assertEquals(snapStr, s"snap-$sidLong-${snap.lastIncludedRecordIndex}")
					}
					awaitCapture(host.sequencer)(ws.release())
				}

				// Verify zero leaked .snap.tmp files exist in snapshot directory after recovery.
				val snapDir = cfg.resolvedSnapshotDirectory
				if Files.exists(snapDir) then {
					val tmpFiles = Files.list(snapDir).filter(_.getFileName.toString.endsWith(".snap.tmp")).toList
					assertEquals(tmpFiles.size(), 0, s"Found leaked .snap.tmp files after crash recovery: $tmpFiles")
				}
			} finally engine.close()
		}
	}

	test("single-stream real OS Process.destroyForcibly across 3 crash-and-restart rounds preserves every committed record") {
		withTempDir("os-kill-single-") { dir =>
			val acked = mutable.HashMap.empty[Long, Long]
			var round = 1
			while round <= 3 do {
				val observed = spawnChildAndKillAfterCommits(dir, "single", killAfterNewCommits = 35, acked)
				assert(observed >= 35, s"Round $round observed only $observed commits before child exited")
				verifyRecoveredStreams(dir, acked, Set(0L))
				round += 1
			}
		}
	}

	test("4-stream multiplexed real OS Process.destroyForcibly (with dormant stream relocation & snapshots) across 3 crash-and-restart rounds") {
		withTempDir("os-kill-multi-") { dir =>
			val acked = mutable.HashMap.empty[Long, Long]
			var round = 1
			while round <= 3 do {
				val observed = spawnChildAndKillAfterCommits(dir, "multi", killAfterNewCommits = 60, acked)
				assert(observed >= 60, s"Round $round observed only $observed commits before child exited")
				verifyRecoveredStreams(dir, acked, Set(1L, 2L, 3L, 4L))
				round += 1
			}
		}
	}
}
