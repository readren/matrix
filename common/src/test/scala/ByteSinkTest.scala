package readren.common

import munit.FunSuite

import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executor, RejectedExecutionException, TimeUnit}
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.*

class ByteSinkTest extends FunSuite {

	private def assertEventuallyDeleted(path: Path, timeoutMillis: Long = 5000L): Unit = {
		val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
		while Files.exists(path) && System.nanoTime() < deadline do Thread.sleep(5)
		assert(!Files.exists(path), s"File $path was not asynchronously deleted within ${timeoutMillis}ms")
	}

	private def sealSyncOrAsync(sink: ByteSink): Boolean = {
		val p = Promise[Unit]()
		val callbackInvokedInline = new AtomicBoolean(false)
		val sync = sink.seal(null, new CompletionHandler[Void, Null] {
			override def completed(result: Void, attachment: Null): Unit = {
				callbackInvokedInline.set(true)
				p.trySuccess(())
			}
			override def failed(exc: Throwable, attachment: Null): Unit = {
				callbackInvokedInline.set(true)
				p.tryFailure(exc)
			}
		})
		if !sync then Await.result(p.future, 2.seconds)
		else assert(!callbackInvokedInline.get(), "Synchronous seal() must not invoke CompletionHandler")
		sync
	}

	private def writeSyncOrAsync(sink: ByteSink, chunk: ByteBuffer): Int = {
		val p = Promise[Int]()
		val status = sink.write(chunk, null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = p.success(res)
			override def failed(exc: Throwable, att: Null): Unit = p.failure(exc)
		})
		if status == ByteSink.PENDING then Await.result(p.future, 2.seconds) else {
			assert(!p.isCompleted)
			status
		}
	}

	test("BufferByteSink accumulates written buffers synchronously into a heap-backed BufferByteSource") {
		val totalSize = 30
		val sink = new BufferByteSink(totalSize)
		assertEquals(sink.expectedSize, 30L)
		assert(!sink.byteSource.buffer.isDirect)

		val chunk1 = ByteBuffer.wrap("1234567890".getBytes(StandardCharsets.UTF_8))
		val chunk2 = ByteBuffer.wrap("abcdefghij".getBytes(StandardCharsets.UTF_8))
		val chunk3 = ByteBuffer.wrap("ABCDEFGHIJ".getBytes(StandardCharsets.UTF_8))

		assertEquals(sink.write(chunk1, null, null), 10)
		assertEquals(sink.write(chunk2, null, null), 10)
		assertEquals(sink.write(chunk3, null, null), 10)
		assertEquals(sealSyncOrAsync(sink), true)

		val source = sink.byteSource
		assertEquals(source.size, 30L)
		val ch = source.openChannel()
		val readBuf = ByteBuffer.allocate(30)
		ch.read(readBuf)
		ch.close()
		readBuf.flip()
		assertEquals(new String(readBuf.array(), StandardCharsets.UTF_8), "1234567890abcdefghijABCDEFGHIJ")
	}

	test("BufferByteSink can wrap an existing ByteBuffer slice and derive expectedSize from remaining") {
		val backing = ByteBuffer.allocate(20)
		backing.position(4)
		backing.limit(14)
		val sink = new BufferByteSink(backing)
		assertEquals(sink.expectedSize, 10L)

		val chunk = ByteBuffer.wrap("0123456789".getBytes(StandardCharsets.UTF_8))
		assertEquals(sink.write(chunk, null, null), 10)
		assertEquals(sealSyncOrAsync(sink), true)

		val source = sink.byteSource
		assertEquals(source.size, 10L)
		val out = ByteBuffer.allocate(10)
		val ch = source.openChannel()
		ch.read(out)
		ch.close()
		out.flip()
		assertEquals(new String(out.array(), StandardCharsets.UTF_8), "0123456789")
	}

	test("FileByteSink writes chunks asynchronously, seals asynchronously on success, and discard removes file on failure") {
		val tempFile = Files.createTempFile("test-file-sink-", ".bin")
		val totalBytes = 24L
		val sink = new FileByteSink(tempFile, totalBytes)
		assertEquals(sink.expectedSize, 24L)

		val part1 = ByteBuffer.wrap("FirstChunk-8".getBytes(StandardCharsets.UTF_8))
		val part2 = ByteBuffer.wrap("SecondChunk-".getBytes(StandardCharsets.UTF_8))

		assertEquals(writeSyncOrAsync(sink, part1), 12)
		assertEquals(writeSyncOrAsync(sink, part2), 12)
		assertEquals(sealSyncOrAsync(sink), false)

		val source = sink.byteSource
		assertEquals(source.size, 24L)
		val verifyBuf = ByteBuffer.allocate(24)
		val verifyCh = source.openChannel()
		while verifyBuf.hasRemaining && verifyCh.read(verifyBuf) >= 0 do ()
		verifyCh.close()
		verifyBuf.flip()
		assertEquals(StandardCharsets.UTF_8.decode(verifyBuf).toString, "FirstChunk-8SecondChunk-")
		source.close()
		assertEventuallyDeleted(tempFile)

		val discardTemp = Files.createTempFile("test-discard-sink-", ".bin")
		val discardSink = new FileByteSink(discardTemp, 100L)
		assert(Files.exists(discardTemp))
		discardSink.discard()
		assertEventuallyDeleted(discardTemp)
	}

	test("DefaultAllocator selects BufferByteSink for <= 64KB and lazy FileByteSink with zero syscalls until first flush") {
		val smallSink = ByteSink.DefaultAllocator.allocate(64 * 1024)
		assert(smallSink.isInstanceOf[BufferByteSink])

		val dispatchedTasks = new ConcurrentLinkedQueue[Runnable]()
		val instrumentedExec: Executor = (task: Runnable) => dispatchedTasks.add(task)
		val countingAllocator = new ByteSink.DefaultAllocator(blockingIoExecutor = instrumentedExec)

		val lazySink = countingAllocator.allocate(64 * 1024 + 1).asInstanceOf[FileByteSink]
		val lazyPath = lazySink.path
		assert(lazySink.createNewFile)
		assert(!Files.exists(lazyPath), "DefaultAllocator.allocate must not create any temp file on disk prior to first flush")
		assertEquals(dispatchedTasks.size(), 0)

		// Pre-flush discard must perform zero syscalls, schedule no tasks, and disarm FileByteSource Cleaner.
		lazySink.discard()
		assert(!Files.exists(lazyPath))
		assertEquals(dispatchedTasks.size(), 0, "Pre-flush discard on lazy FileByteSink must not dispatch deletion tasks")

		// Subsequent GC of projected FileByteSource after pre-flush discard must still schedule 0 tasks.
		assertEquals(lazySink.byteSource.path, lazyPath)
		System.gc()
		System.runFinalization()
		Thread.sleep(30)
		assertEquals(dispatchedTasks.size(), 0)

		// Verify 0-byte lazy FileByteSink seal materializes file cleanly on disk.
		val zeroLazy = ByteSink.DefaultAllocator.allocate(65 * 1024).asInstanceOf[FileByteSink]
		assert(!Files.exists(zeroLazy.path))
		assertEquals(sealSyncOrAsync(zeroLazy), false)
		assert(Files.exists(zeroLazy.path), "seal() on zero-write lazy FileByteSink must create empty backing file")
		zeroLazy.byteSource.close()
		assertEventuallyDeleted(zeroLazy.path)
	}

	test("TC-10: FileByteSink.write drains multi-fragment chunk buffer completely") {
		val tempFile = Files.createTempFile("test-partial-write-sink-", ".bin")
		val totalBytes = 100L
		val sink = new FileByteSink(tempFile, totalBytes)
		val rawData = ("A" * 50 + "B" * 50).getBytes(StandardCharsets.UTF_8)
		val chunk = ByteBuffer.wrap(rawData)

		val p = Promise[Int]()
		val writeRes = sink.write(chunk, null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = p.success(res)
			override def failed(exc: Throwable, att: Null): Unit = p.failure(exc)
		})
		assertEquals(writeRes, ByteSink.PENDING)
		val written = Await.result(p.future, 2.seconds)
		assertEquals(written, 100)
		assertEquals(chunk.remaining(), 0)

		assertEquals(sealSyncOrAsync(sink), false)
		val source = sink.byteSource
		assertEquals(source.size, 100L)
		val readBuf = ByteBuffer.allocate(100)
		val ch = source.openChannel()
		ch.read(readBuf)
		ch.close()
		source.close()
		assertEquals(readBuf.array().toSeq, rawData.toSeq)
	}

	test("TC-11: FileByteSink.seal finalizes staging file and rejects subsequent writes synchronously without invoking handler") {
		val tempFile = Files.createTempFile("test-seal-exc-sink-", ".bin")
		val sink = new FileByteSink(tempFile, 10L)
		assertEquals(sealSyncOrAsync(sink), false)
		val chunk = ByteBuffer.wrap("12345".getBytes(StandardCharsets.UTF_8))
		var completedInvoked = false
		var failedInvoked = false
		val handler = new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = completedInvoked = true
			override def failed(exc: Throwable, att: Null): Unit = failedInvoked = true
		}
		intercept[ClosedChannelException] {
			sink.write(chunk, null, handler)
		}
		assert(!completedInvoked, "CompletionHandler.completed must not be invoked when throwing ClosedChannelException synchronously")
		assert(!failedInvoked, "CompletionHandler.failed must not be invoked when throwing ClosedChannelException synchronously")
		sink.byteSource.close()
	}

	test("FileByteSink.discard and BufferByteSink.seal/discard reject subsequent writes and seals appropriately without invoking handler") {
		var completedInvoked = false
		var failedInvoked = false
		val handler = new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = completedInvoked = true
			override def failed(exc: Throwable, att: Null): Unit = failedInvoked = true
		}

		val fileSink = new FileByteSink(Files.createTempFile("test-discard-exc-sink-", ".bin"), 10L)
		fileSink.discard()
		intercept[ClosedChannelException] {
			fileSink.write(ByteBuffer.wrap("123".getBytes(StandardCharsets.UTF_8)), null, handler)
		}
		intercept[ClosedChannelException] {
			fileSink.seal(null, new CompletionHandler[Void, Null] {
				override def completed(result: Void, attachment: Null): Unit = completedInvoked = true
				override def failed(exc: Throwable, attachment: Null): Unit = failedInvoked = true
			})
		}

		val sealedBufSink = new BufferByteSink(10)
		assertEquals(sealSyncOrAsync(sealedBufSink), true)
		intercept[ClosedChannelException] {
			sealedBufSink.write(ByteBuffer.wrap("123".getBytes(StandardCharsets.UTF_8)), null, handler)
		}

		val discardedBufSink = new BufferByteSink(10)
		discardedBufSink.discard()
		intercept[ClosedChannelException] {
			discardedBufSink.write(ByteBuffer.wrap("123".getBytes(StandardCharsets.UTF_8)), null, handler)
		}
		intercept[ClosedChannelException] {
			discardedBufSink.seal(null, new CompletionHandler[Void, Null] {
				override def completed(result: Void, attachment: Null): Unit = completedInvoked = true
				override def failed(exc: Throwable, attachment: Null): Unit = failedInvoked = true
			})
		}

		assert(!completedInvoked)
		assert(!failedInvoked)
	}

	test("O4: FileByteSink coalesces small writes synchronously, splits cross-block writes, and bypasses full blocks") {
		val tempFile = Files.createTempFile("test-coalesce-sink-", ".bin")
		val payload = "0123456789abcdefghijklmnopqrstuvwxyzABCD".getBytes(StandardCharsets.UTF_8) // 40 bytes
		val sink = new FileByteSink(tempFile, payload.length.toLong, blockBufferCapacity = 16)

		val p1 = Promise[Int]()
		assertEquals(sink.write(ByteBuffer.wrap(payload, 0, 5), null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = p1.success(res)
			override def failed(exc: Throwable, att: Null): Unit = p1.failure(exc)
		}), 5)
		assert(!p1.isCompleted)

		assertEquals(writeSyncOrAsync(sink, ByteBuffer.wrap(payload, 5, 7)), 7)

		val p3 = Promise[Int]()
		val s3 = sink.write(ByteBuffer.wrap(payload, 12, 10), null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = p3.success(res)
			override def failed(exc: Throwable, att: Null): Unit = p3.failure(exc)
		})
		assertEquals(s3, ByteSink.PENDING)
		assertEquals(Await.result(p3.future, 2.seconds), 10)

		assertEquals(writeSyncOrAsync(sink, ByteBuffer.wrap(payload, 22, 6)), 6)
		assertEquals(writeSyncOrAsync(sink, ByteBuffer.wrap(payload, 28, 12)), 12)

		assertEquals(sealSyncOrAsync(sink), false)
		val source = sink.byteSource
		val readBack = Files.readAllBytes(tempFile)
		assertEquals(readBack.toSeq, payload.toSeq)
		source.close()
		assertEventuallyDeleted(tempFile)
	}

	test("O4: FileByteSink seal flushes buffered tail even if written bytes are below expectedSize") {
		val tempFile = Files.createTempFile("test-seal-tail-sink-", ".bin")
		val sink = new FileByteSink(tempFile, expectedSize = 100L, blockBufferCapacity = 64)
		val tail = "partial-tail-bytes".getBytes(StandardCharsets.UTF_8)
		assertEquals(writeSyncOrAsync(sink, ByteBuffer.wrap(tail)), tail.length)
		assertEquals(sealSyncOrAsync(sink), false)
		assertEquals(Files.readAllBytes(tempFile).toSeq, tail.toSeq)
		sink.byteSource.close()
	}

	test("O4: FileByteSink bypasses staging buffer when incoming write covers blockBufferCapacity") {
		val tempFile = Files.createTempFile("test-bypass-sink-", ".bin")
		val payload = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".getBytes(StandardCharsets.UTF_8) // 36 bytes
		val sink = new FileByteSink(tempFile, expectedSize = payload.length.toLong, blockBufferCapacity = 16)

		val p1 = Promise[Int]()
		val s1 = sink.write(ByteBuffer.wrap(payload, 0, 20), null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = p1.success(res)
			override def failed(exc: Throwable, att: Null): Unit = p1.failure(exc)
		})
		assertEquals(s1, ByteSink.PENDING)
		assertEquals(Await.result(p1.future, 2.seconds), 20)

		assertEquals(writeSyncOrAsync(sink, ByteBuffer.wrap(payload, 20, 16)), 16)
		assertEquals(sealSyncOrAsync(sink), false)
		assertEquals(Files.readAllBytes(tempFile).toSeq, payload.toSeq)
		sink.byteSource.close()
	}

	test("FileByteSink coordinates discard() while an open/write is in flight on blockingIoExecutor without leaking files") {
		val queuedTasks = new ConcurrentLinkedQueue[Runnable]()
		val gatedExecutor: Executor = (task: Runnable) => queuedTasks.add(task)
		val alloc = new ByteSink.DefaultAllocator(inMemoryThreshold = 4, blockingIoExecutor = gatedExecutor)
		val sink = alloc.allocate(16L).asInstanceOf[FileByteSink]

		val writeDone = new AtomicBoolean(false)
		val writeFailure = Promise[Throwable]()
		val status = sink.write(ByteBuffer.wrap(new Array[Byte](16)), null, new CompletionHandler[Integer, Null] {
			override def completed(res: Integer, att: Null): Unit = {
				writeDone.set(true)
			}
			override def failed(exc: Throwable, att: Null): Unit = {
				writeDone.set(true)
				writeFailure.trySuccess(exc)
			}
		})
		assertEquals(status, ByteSink.PENDING)
		assert(!writeDone.get(), "FileByteSink.write must never invoke handler before returning PENDING")
		assertEquals(queuedTasks.size(), 1)

		// Discard while write task is queued/in-flight on blockingIoExecutor.
		sink.discard()
		assertEquals(queuedTasks.size(), 1, "Discard during active opInFlight must delegate cleanup to the completing task")

		// Execute the gated task and confirm handler fails with ClosedChannelException and zero file exists.
		queuedTasks.poll().run()
		val err = Await.result(writeFailure.future, 2.seconds)
		assert(err.isInstanceOf[ClosedChannelException])
		assert(!Files.exists(sink.path), "In-flight discard must clean up any file path without leaking")
	}

	test("FileByteSink opens channel lazily: seal and discard work before and after writes, and post-close writes fail") {
		// 1. seal() before any write (0-byte sink)
		val emptyFile = Files.createTempFile("test-lazy-empty-", ".bin")
		val emptySink = new FileByteSink(emptyFile, 0L)
		assertEquals(sealSyncOrAsync(emptySink), false)
		assertEquals(emptySink.byteSource.size, 0L)
		intercept[ClosedChannelException] {
			emptySink.write(ByteBuffer.allocate(0), null, null)
		}
		emptySink.byteSource.close()
		assertEventuallyDeleted(emptyFile)

		// 2. discard() before any write
		val unopenFile = Files.createTempFile("test-lazy-discard-unopen-", ".bin")
		val unopenSink = new FileByteSink(unopenFile, 64L)
		unopenSink.discard()
		assertEventuallyDeleted(unopenFile)
		intercept[ClosedChannelException] {
			unopenSink.write(ByteBuffer.wrap(Array[Byte](1, 2, 3)), null, null)
		}

		// 3. discard() after physical write flush
		val flushedFile = Files.createTempFile("test-lazy-discard-flushed-", ".bin")
		val flushedSink = new FileByteSink(flushedFile, 32L)
		assertEquals(writeSyncOrAsync(flushedSink, ByteBuffer.wrap(new Array[Byte](16))), 16)
		flushedSink.discard()
		assertEventuallyDeleted(flushedFile)
		intercept[ClosedChannelException] {
			flushedSink.write(ByteBuffer.wrap(Array[Byte](1)), null, null)
		}
	}

	test("FileByteSink.write and seal propagate RejectedExecutionException synchronously without invoking handler or falling back, and clean up created files") {
		val shouldReject = new AtomicBoolean(true)
		val toggleableExecutor: Executor = (task: Runnable) => {
			if shouldReject.get() then throw new RejectedExecutionException("simulated shutdown")
			else BlockingIoExecutor.Default.execute(task)
		}

		// 1. Rejection on first pre-flush write: throws synchronously, never creates file, transitions sink to discarded.
		val alloc1 = new ByteSink.DefaultAllocator(inMemoryThreshold = 4, blockingIoExecutor = toggleableExecutor)
		val sink1 = alloc1.allocate(16L).asInstanceOf[FileByteSink]
		val writeHandlerInvoked = new AtomicBoolean(false)
		intercept[RejectedExecutionException] {
			sink1.write(ByteBuffer.wrap(new Array[Byte](16)), null, new CompletionHandler[Integer, Null] {
				override def completed(res: Integer, att: Null): Unit = writeHandlerInvoked.set(true)
				override def failed(exc: Throwable, att: Null): Unit = writeHandlerInvoked.set(true)
			})
		}
		assert(!writeHandlerInvoked.get(), "CompletionHandler must not be invoked when write throws synchronously")
		assert(!Files.exists(sink1.path), "Pre-flush write rejection must not create a staging file on disk")
		intercept[ClosedChannelException] {
			sink1.write(ByteBuffer.wrap(new Array[Byte](4)), null, null)
		}

		// 2. Rejection on seal after a physical write flush created the file: throws synchronously, rolls back to discarded, and deletes the file via executeAlways.
		shouldReject.set(false)
		val alloc2 = new ByteSink.DefaultAllocator(inMemoryThreshold = 4, blockingIoExecutor = toggleableExecutor)
		val sink2 = alloc2.allocate(80000L).asInstanceOf[FileByteSink]
		assertEquals(writeSyncOrAsync(sink2, ByteBuffer.wrap(new Array[Byte](FileByteSink.DefaultBlockBufferCapacity))), FileByteSink.DefaultBlockBufferCapacity)
		assert(Files.exists(sink2.path), "Full-block flush must have created staging file before seal rejection")

		shouldReject.set(true)
		val sealHandlerInvoked = new AtomicBoolean(false)
		intercept[RejectedExecutionException] {
			sink2.seal(null, new CompletionHandler[Void, Null] {
				override def completed(res: Void, att: Null): Unit = sealHandlerInvoked.set(true)
				override def failed(exc: Throwable, att: Null): Unit = sealHandlerInvoked.set(true)
			})
		}
		assert(!sealHandlerInvoked.get(), "CompletionHandler must not be invoked when seal throws synchronously")
		assertEventuallyDeleted(sink2.path)
		intercept[ClosedChannelException] {
			sink2.write(ByteBuffer.wrap(new Array[Byte](1)), null, null)
		}
	}
}
