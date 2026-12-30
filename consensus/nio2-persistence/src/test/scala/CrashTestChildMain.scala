package readren.consensus.persistence.nio2

import readren.common.{BufferByteSource, Maybe}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*

import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

/** Standalone child-JVM driver invoked by [[ProcessKillCrashSuite]] via `ProcessBuilder` and abruptly terminated with `Process.destroyForcibly()` mid-workload to test genuine OS crash durability.
 *
 * Args: `<walDir> <mode: single|multi> <targetCommitsPerStream>`
 * Protocol: Flushes `COMMIT:<streamId>:<recordIndex>:<term>` to stdout strictly AFTER `Storage.save(ws)` settles (post-`fsync`). */
object CrashTestChildMain {

	def main(args: Array[String]): Unit = {
		val walDir = Path.of(args(0))
		val mode = args(1)
		val targetCommits = args(2).toInt

		val cfg = WalConfig(
			walDirectory = walDir,
			targetSegmentSize = 16 * 1024L,
			preallocateSegments = false,
			maxRetainedSealedSegments = 2,
			relocationLiveByteRatioThreshold = 0.5,
			maxRelocationBytesPerRollover = 1024 * 1024L
		)
		val ec = SoleElectorateChange(1.asInstanceOf[Term], "init", 1.asInstanceOf[Term], Set("n1"), Set("n1"))
		val engine = WalEngine.open(cfg)

		withSchedulingDp { dp =>
			val streamIds: Vector[WalStreamId] =
				if mode == "single" then Vector(WalStreamId.Default)
				else Vector(WalStreamId(1L), WalStreamId(2L), WalStreamId(3L), WalStreamId(4L))

			val stdoutLock = new Object()
			val doneLatch = new CountDownLatch(streamIds.length)

			var sIdx = 0
			while sIdx < streamIds.length do {
				val sid = streamIds(sIdx)
				val isDormantStream = mode == "multi" && sid.toLong == 4L
				val t = new Thread(() => {
					val host = new SimplePersistenceHost(dp.provide(s"child-${sid.toLong}"))
					val st = new host.DurableStorage(engine, sid)
					val ws = awaitCapture(host.sequencer)(st.load)

					val maxForThisStream = if isDormantStream then 2 else targetCommits
					var step = 0
					while step < maxForThisStream do {
						val nextIdx = runOnDoer(host.sequencer)(ws.firstEmptyRecordIndex)
						val term = math.max(1, ws.getCurrentTerm).asInstanceOf[Term]
						val payload = s"stream-${sid.toLong}-idx-$nextIdx-" + ("x" * 250)
						awaitCapture(host.sequencer) {
							ws.setTermAndVote(term, Maybe("n1"))
							ws.appendRecord(CommandRecord(term, SimpleCommand(s"c-${sid.toLong}", nextIdx, payload)))
							if !isDormantStream && nextIdx > 1L && nextIdx % 12L == 0L then {
								ws.truncatePrefix(
									SnapshotData(
										lastIncludedRecordIndex = nextIdx - 2L,
										lastIncludedRecordTerm = term,
										latestElectorateChange = ec,
										latestElectorateChangeIndex = 1L,
										stateMachineSnapshot = BufferByteSource(s"snap-${sid.toLong}-${nextIdx - 2L}".getBytes("UTF-8"))
									)
								)
							}
							st.save(ws)
						}
						// Flush COMMIT marker strictly AFTER Storage.save settled (post-fsync).
						stdoutLock.synchronized {
							System.out.println(s"COMMIT:${sid.toLong}:$nextIdx:$term")
							System.out.flush()
						}
						step += 1
					}
					doneLatch.countDown()
				})
				t.start()
				sIdx += 1
			}

			doneLatch.await()
			engine.close()
			System.out.println("DONE")
			System.out.flush()
		}
	}
}
