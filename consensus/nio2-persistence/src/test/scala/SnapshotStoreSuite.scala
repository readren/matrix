package readren.consensus.persistence.nio2

import munit.FunSuite
import readren.common.{BlockingIoExecutor, BufferByteSource}
import readren.consensus.persistence.nio2.PersistenceTestSupport.*
import readren.consensus.protocol.Term
import readren.serialization.ProtocolVersion

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, FileChannel}
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Random

/** Tests for [[SnapshotStore]], [[SnapshotFileLifecycle]], and [[ManagedSnapshotByteSource]]: atomic staging, concurrent repeatable reads, Windows-safe deferred deletion, non-deletion on non-superseded close, orphan cleanup, and checksum verification. */
class SnapshotStoreSuite extends FunSuite {

	test("stageAndPersistSnapshot writes verifiable .snap file and supports concurrent repeatable sync/async/transferTo reads") {
		withTempDir("snap-store-reads-") { dir =>
			val store = new SnapshotStore(dir, 4096, BlockingIoExecutor.Default, WalIoHooks.NoOp)
			val payload = new Array[Byte](20000)
			new Random(42L).nextBytes(payload)

			val streamId = WalStreamId(7L)
			val seq = store.allocateSequence()
			val (managed, crc) = store.stageAndPersistSnapshot(streamId, 100L, 4.asInstanceOf[Term], seq, BufferByteSource(payload))
			try {
				assertEquals(managed.size, payload.length.toLong)
				assert(Files.exists(managed.path))
				assert(!Files.exists(store.tempSnapshotPath(streamId, 100L, seq)))

				// Repeatable sync channel reads.
				assertEquals(readAllBytesSync(managed).toSeq, payload.toSeq)
				assertEquals(readAllBytesSync(managed).toSeq, payload.toSeq)

				// Repeatable async reader reads with small chunks.
				assertEquals(readAllBytesAsync(managed, chunkSize = 777).toSeq, payload.toSeq)
				assertEquals(readAllBytesAsync(managed, chunkSize = 4096).toSeq, payload.toSeq)

				// Zero-copy transferTo into a temp file.
				val copyPath = dir.resolve("transfer-copy.bin")
				val outCh = FileChannel.open(copyPath, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
				try {
					val copied = managed.transferTo(outCh)
					assertEquals(copied, payload.length.toLong)
				} finally outCh.close()
				assertEquals(Files.readAllBytes(copyPath).toSeq, payload.toSeq)

				// Verify full checksum verification on recovery succeeds.
				val desc = RawSnapshotDescriptor(100L, 4.asInstanceOf[Term], 50L, Array[Byte](1, 2, 3), ProtocolVersion.OF_THIS_PROJECT, seq, payload.length.toLong, crc)
				val recoveredLifecycle = store.verifyAndOpenRecoveredSnapshot(streamId, desc, verifyFullChecksum = true)
				val recoveredHandle = recoveredLifecycle.acquireInitialSourceHandle()
				try {
					assertEquals(readAllBytesSync(recoveredHandle).toSeq, payload.toSeq)
				} finally recoveredHandle.close()
			} finally {
				managed.close()
			}
		}
	}

	test("closing a non-superseded ManagedSnapshotByteSource NEVER deletes the durable .snap file and allows in-process restart handle re-acquisition") {
		withTempDir("snap-store-nondelete-") { dir =>
			val store = new SnapshotStore(dir, 4096, BlockingIoExecutor.Default, WalIoHooks.NoOp)
			val payload = "durable-snapshot-state".getBytes("UTF-8")
			val (handle1, _) = store.stageAndPersistSnapshot(WalStreamId(1L), 10L, 2.asInstanceOf[Term], store.allocateSequence(), BufferByteSource(payload))
			val lifecycle = handle1.lifecycle

			// Simulate Workspace.release() without supersession.
			handle1.close()
			Thread.sleep(100L)
			assert(Files.exists(handle1.path), "Durable .snap file must NOT be deleted when closed without supersession")

			// Closed handle rejects new readers.
			intercept[ClosedChannelException] {
				handle1.openChannel()
			}

			// In-process restart acquires a fresh open handle on the same SnapshotFileLifecycle.
			val handle2Opt = lifecycle.tryAcquireSourceHandle()
			assert(handle2Opt.isDefined)
			val handle2 = handle2Opt.get
			assertEquals(readAllBytesSync(handle2).toSeq, payload.toSeq)

			// Now supersede while handle2 is open: file must remain on disk until handle2 closes.
			lifecycle.markSuperseded()
			assert(lifecycle.tryAcquireSourceHandle().isEmpty, "Superseded lifecycle must reject new source handles")
			Thread.sleep(100L)
			assert(Files.exists(handle2.path), "Superseded .snap file must stay on disk while an open handle remains")

			// Closing handle2 drops activeHandleCount to 0 -> async deletion runs.
			handle2.close()
			assert(eventually(timeoutMs = 5000L)(!Files.exists(handle2.path)), "Superseded .snap file should be deleted asynchronously once last handle closes")
		}
	}

	test("Windows-safe deferred deletion waits until all open readers close after markSuperseded + close") {
		withTempDir("snap-store-deferred-delete-") { dir =>
			val store = new SnapshotStore(dir, 4096, BlockingIoExecutor.Default, WalIoHooks.NoOp)
			val payload = new Array[Byte](8192)
			new Random(99L).nextBytes(payload)
			val (managed, _) = store.stageAndPersistSnapshot(WalStreamId(2L), 20L, 3.asInstanceOf[Term], store.allocateSequence(), BufferByteSource(payload))

			// Open both a sync channel and an async reader before supersession & close.
			val ch = managed.openChannel()
			val asyncReader = managed.openAsyncReader()

			// Read first chunk from asyncReader so its underlying FileChannel is opened on disk.
			val firstChunk = ByteBuffer.allocate(512)
			val firstLatch = new java.util.concurrent.CountDownLatch(1)
			val firstRes = asyncReader.read(
				firstChunk,
				(),
				new java.nio.channels.CompletionHandler[Integer, Unit] {
					override def completed(result: Integer, attachment: Unit): Unit = firstLatch.countDown()
					override def failed(exc: Throwable, attachment: Unit): Unit = firstLatch.countDown()
				}
			)
			if firstRes == readren.common.ByteSource.AsyncReader.PENDING then assert(firstLatch.await(5, java.util.concurrent.TimeUnit.SECONDS))

			managed.markSuperseded()
			managed.close()
			Thread.sleep(100L)
			assert(Files.exists(managed.path), "File must remain pinned while sync channel and async reader are open")

			// Close sync channel -> async reader still pins the file.
			ch.close()
			Thread.sleep(100L)
			assert(Files.exists(managed.path), "File must remain pinned while async reader is still open")

			// Close async reader -> file is now asynchronously unlinked cleanly even on Windows.
			asyncReader.close()
			assert(eventually(timeoutMs = 5000L)(!Files.exists(managed.path)), "File should be deleted once all readers close")
		}
	}

	test("verifyAndOpenRecoveredSnapshot detects payload bit-flip when verifyFullChecksum=true and ignores payload bit-flip when false") {
		withTempDir("snap-store-corrupt-") { dir =>
			val store = new SnapshotStore(dir, 1024, BlockingIoExecutor.Default, WalIoHooks.NoOp)
			val payload = new Array[Byte](4096)
			new Random(123L).nextBytes(payload)
			val streamId = WalStreamId(9L)
			val seq = store.allocateSequence()
			val (managed, crc) = store.stageAndPersistSnapshot(streamId, 50L, 5.asInstanceOf[Term], seq, BufferByteSource(payload))
			val path = managed.path
			managed.close()

			// Flip one bit inside the payload body (offset 48 + 500).
			val raw = Files.readAllBytes(path)
			raw(WalBinaryFormat.SnapshotHeaderSize + 500) = (raw(WalBinaryFormat.SnapshotHeaderSize + 500) ^ 0x80).toByte
			Files.write(path, raw)

			val desc = RawSnapshotDescriptor(50L, 5.asInstanceOf[Term], 50L, Array[Byte](9), ProtocolVersion.OF_THIS_PROJECT, seq, payload.length.toLong, crc)
			intercept[WalCorruptionException] {
				store.verifyAndOpenRecoveredSnapshot(streamId, desc, verifyFullChecksum = true)
			}

			// Header-only verification skips full payload scan when verifyFullChecksum = false.
			val fastLifecycle = store.verifyAndOpenRecoveredSnapshot(streamId, desc, verifyFullChecksum = false)
			assertEquals(fastLifecycle.payloadLength, payload.length.toLong)
		}
	}

	test("cleanupOrphanSnapshots removes .snap.tmp and unreferenced .snap files while keeping referenced .snap files") {
		withTempDir("snap-store-orphans-") { dir =>
			val failRename = new AtomicBoolean(true)
			val hooks = new WalIoHooks {
				override def beforeSnapshotRename(tmpPath: Path, finalPath: Path): Unit = {
					if failRename.get() then throw new IOException("Simulated crash before atomic rename")
				}
			}
			val store = new SnapshotStore(dir, 1024, BlockingIoExecutor.Default, hooks)

			// Failed stage leaves zero .snap.tmp (cleaned up in catch), and we also plant a synthetic .snap.tmp to simulate abrupt power loss.
			intercept[IOException] {
				store.stageAndPersistSnapshot(WalStreamId(1L), 1L, 1.asInstanceOf[Term], store.allocateSequence(), BufferByteSource("x".getBytes))
			}
			val strayTmp = dir.resolve("stream-0000000000000001-idx-0000000000000001-seq-0000000000000099.snap.tmp")
			Files.write(strayTmp, "partial".getBytes)

			failRename.set(false)
			val (kept, _) = store.stageAndPersistSnapshot(WalStreamId(1L), 10L, 2.asInstanceOf[Term], store.allocateSequence(), BufferByteSource("kept".getBytes))
			val (unreferenced, _) = store.stageAndPersistSnapshot(WalStreamId(1L), 20L, 2.asInstanceOf[Term], store.allocateSequence(), BufferByteSource("orphan".getBytes))
			kept.close()
			unreferenced.close()

			val deleted = store.cleanupOrphanSnapshots(Set(kept.path.toAbsolutePath.normalize()))
			assertEquals(deleted, 2)
			assert(Files.exists(kept.path))
			assert(!Files.exists(strayTmp))
			assert(!Files.exists(unreferenced.path))
		}
	}
}
