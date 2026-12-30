package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BlockingIoExecutor, Maybe}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.persistence.nio2.engine.{WalEngine, WalRequestNode, WalSaveSubmission}
import readren.consensus.protocol.*
import readren.serialization.*
import readren.serialization.CommonSerializers.given

import java.io.IOException
import java.util.concurrent.{CountDownLatch, Executor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.*

/** Regression test suite targeting the three blocking concurrency and failure-path bugs identified during the Milestone B pre-merge audit of [[WalEngine]]:
 *  1. Same-batch `WalSaveSubmission` vs. `WalRelocationSubmission` live-index overwrite in `applyCommittedGroupState` Step 4.
 *  2. Mid-batch segment-rollover failure causing `poisonEngine` to invoke `onWalFailed` on earlier submissions in the same batch that already received `onWalDurable`.
 *  3. `WalEngine.close()` deadlocking when `writerThread` terminates early and stranding concurrent submissions pushed onto `queueHead` as shutdown drains. */
class WalEngineBlockingBugsSuite extends FunSuite {

	/** Minimal [[WalSaveSubmission]] recording exact `onWalDurable` and `onWalFailed` invocation counts. */
	private final class RecordingSaveSubmission(
		override val streamId: WalStreamId,
		override val firstAppendedIndex: RecordIndex,
		encodedRecord: WalBinaryFormat.EncodedWalRecord,
		term: Term = 1.asInstanceOf[Term]
	) extends WalSaveSubmission {
		val durableCount: AtomicInteger = new AtomicInteger(0)
		val failedCount: AtomicInteger = new AtomicInteger(0)
		val firstFailure: AtomicReference[Throwable | Null] = new AtomicReference(null)
		val settledLatch: CountDownLatch = new CountDownLatch(1)

		override def codecVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
		override def mutationMask: Byte = (WalBinaryFormat.MaskTermAndVote | WalBinaryFormat.MaskAppendRecords).toByte
		override def currentTerm: Term = term
		override def hasVotedFor: Boolean = false
		override def encodedVotedFor: Array[Byte] | Null = null
		override def snapshotDescriptor: Maybe[RawSnapshotDescriptor] = Maybe.empty
		override def stagedSnapshotSource: Maybe[ManagedSnapshotByteSource] = Maybe.empty
		override def truncateSuffixFrom: RecordIndex = 0L
		override def appendedRecordCount: Int = 1
		override def appendedRecordAt(index: Int): WalBinaryFormat.EncodedWalRecord = encodedRecord

		override def onWalDurable(reanchoredSlices: Array[IArray[WalSliceByteSource]] | Null): Unit = {
			durableCount.incrementAndGet()
			settledLatch.countDown()
		}

		override def onWalFailed(cause: Throwable): Unit = {
			failedCount.incrementAndGet()
			firstFailure.compareAndSet(null, cause)
			settledLatch.countDown()
		}
	}

	private def encodeSimpleRecord(term: Term, cmd: SimpleCommand): WalBinaryFormat.EncodedWalRecord = {
		val version = ProtocolVersion.OF_THIS_PROJECT
		val outWriter = new WalBinaryFormat.WalBinaryWriter(version, 256)
		val nestedWriter = new WalBinaryFormat.WalBinaryWriter(version, 256)
		WalBinaryFormat.encodeRecord[SimpleCommand, String](CommandRecord(term, cmd), version, outWriter, nestedWriter)
	}

	test("Bug 1: same-batch WalSaveSubmission (TruncateSuffix + Append) followed by stale WalRelocationSubmission must NOT overwrite live WalStreamEntry index") {
		withTempDir("wal-bug1-same-batch-reloc-") { dir =>
			withSchedulingDp { dp =>
				val interceptNextRelocation = new AtomicBoolean(false)
				val relocationCapturedLatch = new CountDownLatch(1)
				val relocationReleaseLatch = new CountDownLatch(1)
				val relocationEnqueuedLatch = new CountDownLatch(1)

				val pauseNextForce = new AtomicBoolean(false)
				val writerPausedInForceLatch = new CountDownLatch(1)
				val writerResumeLatch = new CountDownLatch(1)

				val gatingExecutor: Executor = (command: Runnable) => {
					if interceptNextRelocation.compareAndSet(true, false) then {
						val t = new Thread(() => {
							relocationCapturedLatch.countDown()
							relocationReleaseLatch.await(10, TimeUnit.SECONDS)
							try command.run()
							finally relocationEnqueuedLatch.countDown()
						}, "test-relocation-gate")
						t.setDaemon(true)
						t.start()
					} else {
						BlockingIoExecutor.Default.execute(command)
					}
				}

				val hooks = new WalIoHooks {
					override def beforeWalForce(segmentId: Long, endOffset: Long): Unit = {
						if pauseNextForce.compareAndSet(true, false) then {
							writerPausedInForceLatch.countDown()
							writerResumeLatch.await(10, TimeUnit.SECONDS)
						}
					}
				}

				val cfg = WalConfig(
					walDirectory = dir,
					targetSegmentSize = 4096L,
					preallocateSegments = false,
					maxRetainedSealedSegments = 1,
					relocationLiveByteRatioThreshold = 1.0,
					maxRelocationBytesPerRollover = 1024 * 1024L,
					blockingIoExecutor = gatingExecutor,
					ioHooks = hooks
				)

				val engine = WalEngine.open(cfg)
				val targetSid = WalStreamId(1L)
				val hotSid = WalStreamId(2L)
				val gateSid = WalStreamId(3L)

				try {
					val hostTarget = new SimplePersistenceHost(dp.provide("bug1-target"))
					val hostHot = new SimplePersistenceHost(dp.provide("bug1-hot"))
					val hostGate = new SimplePersistenceHost(dp.provide("bug1-gate"))

					val stTarget = new hostTarget.DurableStorage(engine, targetSid)
					val stHot = new hostHot.DurableStorage(engine, hotSid)
					val stGate = new hostGate.DurableStorage(engine, gateSid)

					val wsTarget = awaitCapture(hostTarget.sequencer)(stTarget.load)
					val wsHot = awaitCapture(hostHot.sequencer)(stHot.load)
					val wsGate = awaitCapture(hostGate.sequencer)(stGate.load)

					// 1. Write OLD record at index 1 of targetStream into segment 1.
					awaitCapture(hostTarget.sequencer) {
						wsTarget.setCurrentTerm(1.asInstanceOf[Term])
						wsTarget.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("c", 1L, "OLD-PAYLOAD-AAA")))
						stTarget.save(wsTarget)
					}

					// 2. Roll over once to segment 2 (sealedCount == 1 == maxRetainedSealedSegments -> no relocation yet).
					var hSeq = 1L
					while engine.rolloverCount < 1L do {
						awaitCapture(hostHot.sequencer) {
							wsHot.setCurrentTerm(1.asInstanceOf[Term])
							wsHot.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", hSeq, "h" * 600)))
							stHot.save(wsHot)
						}
						hSeq += 1L
					}

					// 3. Intercept the relocation task triggered on rollover 2 (segment 1 -> segment 3).
					interceptNextRelocation.set(true)
					while engine.rolloverCount < 2L do {
						awaitCapture(hostHot.sequencer) {
							wsHot.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("h", hSeq, "h" * 600)))
							stHot.save(wsHot)
						}
						hSeq += 1L
					}
					assert(relocationCapturedLatch.await(5, TimeUnit.SECONDS), "Expected rollover 2 to schedule relocation of segment 1")

					// 4. Pause the WAL writer thread inside beforeWalForce on gateStream so targetStream's save and WalRelocationSubmission coalesce into ONE processWriteGroup batch.
					pauseNextForce.set(true)
					val gateSavePromise = Promise[Unit]()
					hostGate.sequencer.run {
						wsGate.setCurrentTerm(1.asInstanceOf[Term])
						wsGate.appendRecord(CommandRecord(1.asInstanceOf[Term], SimpleCommand("g", 1L, "gate")))
						stGate.save(wsGate).triggerSync(new hostGate.sequencer.MonoObserver[Unit] {
							override def onSuccess(a: Unit): Unit = gateSavePromise.trySuccess(())
							override def onError(e: Throwable): Unit = gateSavePromise.tryFailure(e)
						})
					}
					assert(writerPausedInForceLatch.await(5, TimeUnit.SECONDS), "WAL writer did not pause in beforeWalForce")

					// 5. Enqueue targetStream's TruncateSuffix(1) + Append(NEW-PAYLOAD-BBB) FIRST, then let runRelocationReadTask enqueue WalRelocationSubmission(OLD-PAYLOAD-AAA) SECOND.
					val targetSaveEnqueuedLatch = new CountDownLatch(1)
					val targetSavePromise = Promise[Unit]()
					hostTarget.sequencer.run {
						wsTarget.truncateSuffix(1L)
						wsTarget.setCurrentTerm(2.asInstanceOf[Term])
						wsTarget.appendRecord(CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 1L, "NEW-PAYLOAD-BBB")))
						stTarget.save(wsTarget).triggerSync(new hostTarget.sequencer.MonoObserver[Unit] {
							override def onSuccess(a: Unit): Unit = targetSavePromise.trySuccess(())
							override def onError(e: Throwable): Unit = targetSavePromise.tryFailure(e)
						})
						targetSaveEnqueuedLatch.countDown()
					}
					assert(targetSaveEnqueuedLatch.await(5, TimeUnit.SECONDS), "targetStream save did not enqueue")

					relocationReleaseLatch.countDown()
					assert(relocationEnqueuedLatch.await(5, TimeUnit.SECONDS), "Relocation read task did not finish enqueueing")

					// 6. Resume WAL writer -> drains [PendingSaveRequest(NEW-PAYLOAD-BBB), WalRelocationSubmission(OLD-PAYLOAD-AAA)] into the same processWriteGroup batch!
					writerResumeLatch.countDown()
					Await.result(gateSavePromise.future, 10.seconds)
					Await.result(targetSavePromise.future, 10.seconds)

					// 7. Reload targetStream from the live WalEngine index: must read NEW-PAYLOAD-BBB (term 2), NOT the stale relocated OLD-PAYLOAD-AAA (term 1).
					awaitCapture(hostTarget.sequencer)(wsTarget.release())
					val reloaded = awaitCapture(hostTarget.sequencer)(stTarget.load)
					try {
						assertEquals(reloaded.getCurrentTerm, 2.asInstanceOf[Term])
						assertEquals(reloaded.firstEmptyRecordIndex, 2L)
						assertEquals(
							reloaded.getRecordAt(1L),
							CommandRecord(2.asInstanceOf[Term], SimpleCommand("c", 1L, "NEW-PAYLOAD-BBB")),
							"Live WalStreamEntry index at record 1 was overwritten by a stale same-batch RELOCATED_RECORD"
						)
					} finally {
						awaitCapture(hostTarget.sequencer)(reloaded.release())
					}

					awaitCapture(hostHot.sequencer)(wsHot.release())
					awaitCapture(hostGate.sequencer)(wsGate.release())
				} finally {
					relocationReleaseLatch.countDown()
					writerResumeLatch.countDown()
					engine.close()
				}
			}
		}
	}

	test("Bug 2: mid-batch segment rollover IOException must NOT invoke onWalFailed on earlier submissions that already received onWalDurable") {
		withTempDir("wal-bug2-mid-batch-rollover-") { dir =>
			val pauseNextForce = new AtomicBoolean(false)
			val writerPausedInForceLatch = new CountDownLatch(1)
			val writerResumeLatch = new CountDownLatch(1)
			val failRolloverToSeg2 = new AtomicBoolean(false)

			val hooks = new WalIoHooks {
				override def beforeWalForce(segmentId: Long, endOffset: Long): Unit = {
					if pauseNextForce.compareAndSet(true, false) then {
						writerPausedInForceLatch.countDown()
						writerResumeLatch.await(10, TimeUnit.SECONDS)
					}
				}

				override def beforeSegmentRollover(nextSegmentId: Long): Unit = {
					if failRolloverToSeg2.get() && nextSegmentId == 2L then {
						throw new IOException("Simulated disk fault creating segment 2 during mid-batch rollover")
					}
				}
			}

			val cfg = WalConfig(
				walDirectory = dir,
				targetSegmentSize = 4096L,
				preallocateSegments = false,
				ioHooks = hooks
			)

			val engine = WalEngine.open(cfg)
			try {
				// 1. Fill segment 1 to ~2100 bytes so one ~1100-byte save still fits and a second ~1100-byte save in the same batch triggers rollover to segment 2.
				val warmup = new RecordingSaveSubmission(WalStreamId(1L), 1L, encodeSimpleRecord(1.asInstanceOf[Term], SimpleCommand("w", 1L, "w" * 2000)))
				engine.submitSave(warmup)
				assert(warmup.settledLatch.await(5, TimeUnit.SECONDS), "warmup save timed out")
				assertEquals(warmup.durableCount.get(), 1)

				// 2. Pause WAL writer inside beforeWalForce on a small gate save so save1 and save2 coalesce into ONE processWriteGroup batch.
				pauseNextForce.set(true)
				val gate = new RecordingSaveSubmission(WalStreamId(2L), 1L, encodeSimpleRecord(1.asInstanceOf[Term], SimpleCommand("g", 1L, "g" * 50)))
				engine.submitSave(gate)
				assert(writerPausedInForceLatch.await(5, TimeUnit.SECONDS), "WAL writer did not pause in beforeWalForce")

				// 3. Arm rollover failure and enqueue save1 (fits in segment 1) followed by save2 (triggers rollover to segment 2 after save1 is committed).
				failRolloverToSeg2.set(true)
				val save1 = new RecordingSaveSubmission(WalStreamId(3L), 1L, encodeSimpleRecord(1.asInstanceOf[Term], SimpleCommand("s1", 1L, "1" * 1000)))
				val save2 = new RecordingSaveSubmission(WalStreamId(4L), 1L, encodeSimpleRecord(1.asInstanceOf[Term], SimpleCommand("s2", 1L, "2" * 1000)))
				engine.submitSave(save1)
				engine.submitSave(save2)

				// 4. Resume WAL writer.
				writerResumeLatch.countDown()

				assert(gate.settledLatch.await(5, TimeUnit.SECONDS), "gate save did not settle")
				assert(save1.settledLatch.await(5, TimeUnit.SECONDS), "save1 did not settle")
				assert(save2.settledLatch.await(5, TimeUnit.SECONDS), "save2 did not settle")

				// Give poisonEngine a brief window to finish notifying all nodes in the failed batch.
				assert(eventually(timeoutMs = 2000L)(engine.isFaulted), "WalEngine should transition to faulted after rollover IOException")

				assertEquals(save1.durableCount.get(), 1, "save1 committed before rollover and must invoke onWalDurable exactly once")
				assertEquals(
					save1.failedCount.get(),
					0,
					"save1 already committed via onWalDurable before rollover and must NOT also receive onWalFailed"
				)
				assertEquals(save2.durableCount.get(), 0, "save2 failed during rollover and must not receive onWalDurable")
				assertEquals(save2.failedCount.get(), 1, "save2 must receive onWalFailed exactly once")
			} finally {
				writerResumeLatch.countDown()
				engine.close()
			}
		}
	}

	test("Bug 3a: WalEngine.close() must NOT deadlock indefinitely if writerThread has already terminated") {
		withTempDir("wal-bug3a-dead-writer-close-") { dir =>
			val failForce = new AtomicBoolean(false)
			val hooks = new WalIoHooks {
				override def beforeWalForce(segmentId: Long, endOffset: Long): Unit = {
					if failForce.get() then throw new IOException("Simulated EIO triggering poisonEngine")
				}
			}
			val cfg = WalConfig(
				walDirectory = dir,
				targetSegmentSize = 64 * 1024L,
				preallocateSegments = false,
				ioHooks = hooks
			)

			val engine = WalEngine.open(cfg)
			val callbackInvoked = new CountDownLatch(1)
			failForce.set(true)

			// Trigger poisonEngine where the notified callback throws a RuntimeException, causing runWriterLoop to exit before close() is called.
			engine.purgeStream(WalStreamId(1L)) { _ =>
				callbackInvoked.countDown()
				throw new RuntimeException("Simulated throwing user callback during poisonEngine")
			}

			assert(callbackInvoked.await(5, TimeUnit.SECONDS), "purgeStream failure callback was not invoked")
			assert(eventually(timeoutMs = 2000L)(engine.isFaulted), "WalEngine should be faulted")
			// Wait briefly for writerThread to finish its finally block and terminate.
			Thread.sleep(150L)

			val closeCompleted = new CountDownLatch(1)
			val closerThread = new Thread(() => {
				engine.close()
				closeCompleted.countDown()
			}, "test-wal-closer")
			closerThread.setDaemon(true)
			closerThread.start()

			val closedInTime = closeCompleted.await(3, TimeUnit.SECONDS)
			if !closedInTime then {
				closerThread.interrupt()
			}
			assert(closedInTime, "WalEngine.close() deadlocked waiting on doneLatch after writerThread had already terminated")
		}
	}

	test("Bug 3b: straggler submission pushed onto queueHead after WalShutdownSubmission is drained must still settle on close (never hang)") {
		withTempDir("wal-bug3b-close-straggler-") { dir =>
			val pauseNextForce = new AtomicBoolean(false)
			val writerPausedInForceLatch = new CountDownLatch(1)
			val writerResumeForceLatch = new CountDownLatch(1)

			val trackAfterForce = new AtomicBoolean(false)
			val afterForceCount = new AtomicInteger(0)
			val writerPausedAfterSaveALatch = new CountDownLatch(1)
			val writerResumeAfterSaveALatch = new CountDownLatch(1)

			val hooks = new WalIoHooks {
				override def beforeWalForce(segmentId: Long, endOffset: Long): Unit = {
					if pauseNextForce.compareAndSet(true, false) then {
						writerPausedInForceLatch.countDown()
						writerResumeForceLatch.await(10, TimeUnit.SECONDS)
					}
				}

				override def afterWalForce(segmentId: Long, endOffset: Long): Unit = {
					if trackAfterForce.get() && afterForceCount.incrementAndGet() == 2 then {
						writerPausedAfterSaveALatch.countDown()
						writerResumeAfterSaveALatch.await(10, TimeUnit.SECONDS)
					}
				}
			}

			val cfg = WalConfig(
				walDirectory = dir,
				targetSegmentSize = 64 * 1024L,
				preallocateSegments = false,
				ioHooks = hooks
			)

			val engine = WalEngine.open(cfg)
			try {
				val enc = encodeSimpleRecord(1.asInstanceOf[Term], SimpleCommand("straggler", 1L, "payload"))

				// 1. Pause writerThread inside beforeWalForce on gate so saveA and WalShutdownSubmission accumulate together in requestQueue.
				pauseNextForce.set(true)
				val gate = new RecordingSaveSubmission(WalStreamId(1L), 1L, enc)
				engine.submitSave(gate)
				assert(writerPausedInForceLatch.await(5, TimeUnit.SECONDS), "WAL writer did not pause in beforeWalForce")

				// 2. Enqueue saveA, then start close() so requestQueue holds [WalShutdownSubmission -> saveA].
				val saveA = new RecordingSaveSubmission(WalStreamId(2L), 1L, enc)
				engine.submitSave(saveA)

				val closerThread = new Thread(() => engine.close(), "test-wal-closer-3b")
				closerThread.setDaemon(true)
				closerThread.start()
				assert(
					eventually(timeoutMs = 5000L) {
						val head = engine.peekQueueHeadForTesting
						engine.isClosed && (head ne null) && (head ne saveA)
					},
					"Expected WalShutdownSubmission to be enqueued above saveA in requestQueue"
				)

				// 3. Resume gate: afterForce #1 is gate, then drainFifo() detaches [saveA, WalShutdownSubmission] (emptying requestQueue), and afterForce #2 pauses inside case shutdown while flushing saveA.
				trackAfterForce.set(true)
				writerResumeForceLatch.countDown()
				assert(writerPausedAfterSaveALatch.await(5, TimeUnit.SECONDS), "WAL writer did not pause inside afterWalForce for saveA during shutdown")

				// 4. Simulate a concurrent caller that passed closedFlag.get() == false prior to close() and resumed at enqueueNode(straggler) right after drainFifo() drained WalShutdownSubmission.
				val straggler = new RecordingSaveSubmission(WalStreamId(3L), 1L, enc)
				engine.enqueueNodeForTesting(straggler)

				// 5. Resume writerThread so runWriterLoop finishes shutdown and exits.
				writerResumeAfterSaveALatch.countDown()
				closerThread.join(5000L)
				assert(!closerThread.isAlive, "WalEngine.close() did not return promptly")
				assert(gate.settledLatch.await(5, TimeUnit.SECONDS), "gate save did not settle")
				assert(saveA.settledLatch.await(5, TimeUnit.SECONDS), "saveA did not settle")
				assertEquals(saveA.durableCount.get(), 1)

				// 6. Verify straggler was drained and settled during shutdown rather than stranded in queueHead forever.
				assert(
					straggler.settledLatch.await(1, TimeUnit.SECONDS),
					"Straggler submission pushed onto queueHead after WalShutdownSubmission was drained remained stranded after WalEngine.close()"
				)
				assertEquals(
					straggler.durableCount.get() + straggler.failedCount.get(),
					1,
					s"Straggler submission must settle exactly once (durable=${straggler.durableCount.get()}, failed=${straggler.failedCount.get()})"
				)
			} finally {
				writerResumeForceLatch.countDown()
				writerResumeAfterSaveALatch.countDown()
				engine.close()
			}
		}
	}
}
