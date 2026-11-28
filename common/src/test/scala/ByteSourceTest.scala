package readren.common

import munit.FunSuite

import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, CompletionHandler}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, Executor, RejectedExecutionException, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.*

class ByteSourceTest extends FunSuite {

	private def assertEventuallyDeleted(path: Path, timeoutMillis: Long = 5000L): Unit = {
		val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
		while Files.exists(path) && System.nanoTime() < deadline do Thread.sleep(5)
		assert(!Files.exists(path), s"File $path was not asynchronously deleted within ${timeoutMillis}ms")
	}

	test("BufferByteSource openAsyncReader reads content sequentially and signals EOF synchronously") {
		val data = "Hello BufferByteSource AsyncReader".getBytes(StandardCharsets.UTF_8)
		val source = BufferByteSource(data)
		assertEquals(source.size, data.length.toLong)

		val reader = source.openAsyncReader()
		val dst = ByteBuffer.allocate(10)

		val firstRead = reader.read(dst, null, null)
		assertEquals(firstRead, 10)
		assertEquals(dst.position(), 10)

		val remainingDst = ByteBuffer.allocate(100)
		val secondRead = reader.read(remainingDst, null, null)
		assertEquals(secondRead, data.length - 10)

		val emptyDst = ByteBuffer.allocate(10)
		val eofResult = reader.read(emptyDst, null, null)
		assertEquals(eofResult, -1)

		reader.close()
	}

	test("BufferByteSource AsyncReader throws ClosedChannelException when read after close without invoking handler") {
		val source = BufferByteSource("closed-reader-test".getBytes(StandardCharsets.UTF_8))
		val reader = source.openAsyncReader()
		reader.close()

		var completedInvoked = false
		var failedInvoked = false
		val handler = new CompletionHandler[Integer, Null] {
			override def completed(result: Integer, attachment: Null): Unit = completedInvoked = true
			override def failed(exc: Throwable, attachment: Null): Unit = failedInvoked = true
		}

		intercept[ClosedChannelException] {
			reader.read(ByteBuffer.allocate(8), null, handler)
		}
		assert(!completedInvoked, "CompletionHandler.completed must not be invoked when throwing synchronously")
		assert(!failedInvoked, "CompletionHandler.failed must not be invoked when throwing ClosedChannelException synchronously")
	}

	test("FileByteSource openAsyncReader reads content accurately and deleteOnClose works") {
		val tempFile = Files.createTempFile("test-file-bytesource-", ".bin")
		val rawContent = "Asynchronous file reading with known size and lifecycle cleanup".getBytes(StandardCharsets.UTF_8)
		Files.write(tempFile, rawContent)

		val source = new FileByteSource(tempFile, size = rawContent.length.toLong, deleteOnClose = true)
		assertEquals(source.size, rawContent.length.toLong)

		val reader = source.openAsyncReader()
		val dst = ByteBuffer.allocate(rawContent.length)
		val readPromise = Promise[Int]()
		reader.read(dst, null, new CompletionHandler[Integer, Null] {
			override def completed(result: Integer, att: Null): Unit = readPromise.success(result)
			override def failed(exc: Throwable, att: Null): Unit = readPromise.failure(exc)
		})
		val bytesRead = Await.result(readPromise.future, 2.seconds)
		assertEquals(bytesRead, rawContent.length)
		dst.flip()
		val readArray = new Array[Byte](dst.remaining())
		dst.get(readArray)
		assertEquals(new String(readArray, StandardCharsets.UTF_8), new String(rawContent, StandardCharsets.UTF_8))

		reader.close()
		source.close()
		assertEventuallyDeleted(tempFile)
	}

	test("FileByteSource AsyncReader throws ClosedChannelException when read after close without invoking handler") {
		val tempFile = Files.createTempFile("test-closed-file-source-", ".bin")
		Files.write(tempFile, "closed-file-reader".getBytes(StandardCharsets.UTF_8))
		val source = FileByteSource.fromPath(tempFile, deleteOnClose = true)
		val reader = source.openAsyncReader()
		reader.close()

		var completedInvoked = false
		var failedInvoked = false
		val handler = new CompletionHandler[Integer, Null] {
			override def completed(result: Integer, attachment: Null): Unit = completedInvoked = true
			override def failed(exc: Throwable, attachment: Null): Unit = failedInvoked = true
		}

		intercept[ClosedChannelException] {
			reader.read(ByteBuffer.allocate(8), null, handler)
		}
		assert(!completedInvoked, "CompletionHandler.completed must not be invoked when throwing synchronously")
		assert(!failedInvoked, "CompletionHandler.failed must not be invoked when throwing ClosedChannelException synchronously")
		source.close()
	}

	test("BufferByteSource supports repeatable independent readers without cursor interference") {
		val data = "Repeatable extraction independence".getBytes(StandardCharsets.UTF_8)
		val source = BufferByteSource(data)

		val r1 = source.openChannel()
		val r2 = source.openChannel()

		val b1 = ByteBuffer.allocate(10)
		val b2 = ByteBuffer.allocate(20)

		assertEquals(r1.read(b1), 10)
		assertEquals(r2.read(b2), 20)

		r1.close()
		r2.close()
	}

	test("BufferByteSource async reading is stack-safe over tens of thousands of chunks") {
		val totalBytes = 100000
		val raw = new Array[Byte](totalBytes)
		val source = BufferByteSource(raw)
		val reader = source.openAsyncReader()
		val chunkBuf = ByteBuffer.allocate(1)

		var readCount = 0
		var done = false

		while !done do {
			chunkBuf.clear()
			val res = reader.read(chunkBuf, null, null)
			if res == -1 then done = true
			else readCount += res
		}

		assertEquals(readCount, totalBytes)
		reader.close()
	}

	test("TC-13: FileByteSource deleteOnClose unlinks file on JVM garbage collection via Cleaner") {
		val tempFile = Files.createTempFile("test-cleaner-source-", ".bin")
		Files.write(tempFile, "cleaner-content".getBytes(StandardCharsets.UTF_8))
		assert(Files.exists(tempFile))

		def allocateAndDrop(): Unit = {
			val source = new FileByteSource(tempFile, size = 15L, deleteOnClose = true)
			assert(source.size == 15L)
		}

		allocateAndDrop()

		var attempts = 0
		while Files.exists(tempFile) && attempts < 50 do {
			System.gc()
			System.runFinalization()
			Thread.sleep(50)
			attempts += 1
		}
		assert(!Files.exists(tempFile), "Cleaner should delete the temporary file after FileByteSource is garbage collected")
	}

	test("FileByteSource rejects negative size and FileByteSource.fromPath captures exact size") {
		val tempFile = Files.createTempFile("test-from-path-", ".bin")
		val payload = "FileByteSource.fromPath exact size check".getBytes(StandardCharsets.UTF_8)
		Files.write(tempFile, payload)

		intercept[IllegalArgumentException] {
			new FileByteSource(tempFile, size = -1L, deleteOnClose = false)
		}

		val source = FileByteSource.fromPath(tempFile, deleteOnClose = true)
		try {
			assertEquals(source.size, payload.length.toLong)
			val ch = source.openChannel()
			try {
				val dst = ByteBuffer.allocate(payload.length)
				while dst.hasRemaining && ch.read(dst) >= 0 do ()
				assertEquals(dst.array().toSeq, payload.toSeq)
			} finally {
				ch.close()
			}
		} finally {
			source.close()
		}
		assertEventuallyDeleted(tempFile)
	}

	test("FileByteSource.close disarms Cleaner, delegates deletion asynchronously onto blockingIoExecutor, and is idempotent") {
		val tempFile = Files.createTempFile("test-async-close-", ".bin")
		Files.write(tempFile, "async-close-payload".getBytes(StandardCharsets.UTF_8))

		val queuedTasks = new java.util.concurrent.ConcurrentLinkedQueue[Runnable]()
		val gatedExecutor: Executor = (task: Runnable) => queuedTasks.add(task)
		val source = new FileByteSource(tempFile, size = 19L, deleteOnClose = true, blockingIoExecutor = gatedExecutor)

		// First close() must disarm Cleaner without executing Files.deleteIfExists inline and enqueue exactly one deletion task.
		source.close()
		assert(Files.exists(tempFile), "close() must not delete file synchronously on the calling thread")
		assertEquals(queuedTasks.size(), 1)

		// Idempotent second close() must not enqueue a duplicate deletion task.
		source.close()
		assertEquals(queuedTasks.size(), 1)

		// Execute the queued deletion task on a background thread and verify deletion.
		val task = queuedTasks.poll()
		val done = new CountDownLatch(1)
		Thread.ofVirtual().start(() => {
			task.run()
			done.countDown()
		})
		assert(done.await(5, TimeUnit.SECONDS))
		assert(!Files.exists(tempFile))
	}

	test("FileByteSource.close falls back to non-blocking daemon virtual thread on RejectedExecutionException") {
		val tempFile = Files.createTempFile("test-rejected-close-", ".bin")
		Files.write(tempFile, "rejected-close-payload".getBytes(StandardCharsets.UTF_8))

		val rejectingExecutor: Executor = (_: Runnable) => throw new RejectedExecutionException("simulated shutdown")
		val source = new FileByteSource(tempFile, size = 22L, deleteOnClose = true, blockingIoExecutor = rejectingExecutor)
		source.close()
		assertEventuallyDeleted(tempFile)

		val callerThread = Thread.currentThread()
		val execThreadRef = new AtomicReference[Thread]()
		val isDaemon = new AtomicBoolean(false)
		val isVirtual = new AtomicBoolean(false)
		val latch = new CountDownLatch(1)
		BlockingIoExecutor.executeAlways(rejectingExecutor) {
			val t = Thread.currentThread()
			execThreadRef.set(t)
			isDaemon.set(t.isDaemon)
			isVirtual.set(t.isVirtual)
			latch.countDown()
		}
		assert(latch.await(5, TimeUnit.SECONDS))
		assert(execThreadRef.get() ne callerThread, "Fallback execution must never run inline on caller thread")
		assert(isDaemon.get(), "Fallback thread must be a daemon thread")
		assert(isVirtual.get(), "Fallback thread must be a virtual thread")
	}

	test("FileByteSource.openAsyncReader is lazy, defers deletion until all AsyncReader/openChannel handles close, and never invokes handler before PENDING") {
		val tempFile = Files.createTempFile("test-refcount-source-", ".bin")
		val payload = "Windows-safe refcounted FileByteSource lifecycle".getBytes(StandardCharsets.UTF_8)
		Files.write(tempFile, payload)

		val queuedTasks = new java.util.concurrent.ConcurrentLinkedQueue[Runnable]()
		val gatedExecutor: Executor = (task: Runnable) => queuedTasks.add(task)
		val source = new FileByteSource(tempFile, size = payload.length.toLong, deleteOnClose = true, blockingIoExecutor = gatedExecutor)

		// openAsyncReader() must perform zero syscalls and dispatch 0 tasks until first read().
		val reader = source.openAsyncReader()
		assertEquals(queuedTasks.size(), 0)

		// Concurrent openChannel() handle must also hold deletion back until closed.
		val ch = source.openChannel()

		val dst = ByteBuffer.allocate(payload.length)
		val readDone = new AtomicBoolean(false)
		val readPromise = Promise[Int]()
		val readStatus = reader.read(dst, null, new CompletionHandler[Integer, Null] {
			override def completed(result: Integer, att: Null): Unit = {
				readDone.set(true)
				readPromise.trySuccess(result)
			}
			override def failed(exc: Throwable, att: Null): Unit = {
				readDone.set(true)
				readPromise.tryFailure(exc)
			}
		})
		assertEquals(readStatus, ByteSource.AsyncReader.PENDING)
		assert(!readDone.get(), "AsyncReader.read must never invoke CompletionHandler inline before returning PENDING")
		assertEquals(queuedTasks.size(), 1)

		// Drain first read on blockingIoExecutor.
		queuedTasks.poll().run()
		assertEquals(Await.result(readPromise.future, 2.seconds), payload.length)

		// Closing FileByteSource while reader and channel remain active must NOT delete the file or schedule deletion yet.
		source.close()
		assert(Files.exists(tempFile), "FileByteSource.close() must defer deletion while handles remain open")
		assertEquals(queuedTasks.size(), 0)

		// Close AsyncReader -> dispatches async FileChannel.close() + refcount decrement onto gatedExecutor (channel still open!).
		reader.close()
		assertEquals(queuedTasks.size(), 1)
		queuedTasks.poll().run()
		assert(Files.exists(tempFile), "File must remain intact until openChannel() handle also closes")

		// Close openChannel() -> decrements final handle to 0 -> schedules deletion on gatedExecutor!
		ch.close()
		assert(Files.exists(tempFile), "Deletion still runs off caller via blockingIoExecutor")
		assertEquals(queuedTasks.size(), 1)
		queuedTasks.poll().run()
		assert(!Files.exists(tempFile), "Backing temp file must be deleted once final handle closes")
	}

	test("BlockingIoExecutor.executeStrictly and tryExecute never fall back to Default on rejection") {
		val rejectingExecutor: Executor = (_: Runnable) => throw new RejectedExecutionException("simulated shutdown")
		val executed = new AtomicBoolean(false)

		intercept[RejectedExecutionException] {
			BlockingIoExecutor.executeStrictly(rejectingExecutor, () => executed.set(true))
		}
		assert(!executed.get(), "executeStrictly must not fall back to Default when requiredExecutor rejects")

		val capturedCause = new AtomicReference[Throwable]()
		BlockingIoExecutor.executeStrictly(rejectingExecutor, () => executed.set(true)) { cause =>
			capturedCause.set(cause)
		}
		assert(capturedCause.get().isInstanceOf[RejectedExecutionException])
		assert(!executed.get(), "executeStrictly with failure handler must not fall back to Default")

		assertEquals(BlockingIoExecutor.tryExecute(rejectingExecutor) { executed.set(true) }, false)
		assert(!executed.get(), "tryExecute must return false without falling back when requiredExecutor rejects")

		val acceptingLatch = new CountDownLatch(1)
		val accepted = BlockingIoExecutor.tryExecute(BlockingIoExecutor.Default) {
			acceptingLatch.countDown()
		}
		assertEquals(accepted, true)
		assert(acceptingLatch.await(5, TimeUnit.SECONDS))
	}

	test("FileByteSource.AsyncReader.read propagates RejectedExecutionException synchronously without invoking handler and still closes cleanly via executeAlways") {
		val tempFile = Files.createTempFile("test-strict-read-rejection-", ".bin")
		val payload = "strict-reader-rejection".getBytes(StandardCharsets.UTF_8)
		Files.write(tempFile, payload)

		val rejectingExecutor: Executor = (_: Runnable) => throw new RejectedExecutionException("simulated shutdown")
		val source = new FileByteSource(tempFile, size = payload.length.toLong, deleteOnClose = true, blockingIoExecutor = rejectingExecutor)
		val reader = source.openAsyncReader()

		val handlerInvoked = new AtomicBoolean(false)
		val dst = ByteBuffer.allocate(payload.length)
		intercept[RejectedExecutionException] {
			reader.read(dst, null, new CompletionHandler[Integer, Null] {
				override def completed(result: Integer, att: Null): Unit = handlerInvoked.set(true)
				override def failed(exc: Throwable, att: Null): Unit = handlerInvoked.set(true)
			})
		}
		assert(!handlerInvoked.get(), "Handler must not be invoked when AsyncReader.read throws submission rejection synchronously")

		// Verify readInFlight was rolled back and teardown falls back via executeAlways to delete the file.
		reader.close()
		source.close()
		assertEventuallyDeleted(tempFile)
	}
}
