package readren.consensus
package bridge.nio2

import readren.common.{BlockingIoExecutor, BufferByteSink, ByteSink, FileByteSink}

import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Test-suite guard isolating all staged [[FileByteSink]] temporary files and explicit test files inside a dedicated temporary directory and asserting zero OS file leaks upon teardown.
 * @param prefix filename prefix used when creating the isolated staging directory. */
final class StagingDirectoryLeakGuard(prefix: String = "matrix-os-leak-check-") {

	/** Dedicated temporary directory owning all files created or staged under this guard. */
	val stagingDir: Path = Files.createTempDirectory(prefix)

	private val nonce: String = UUID.randomUUID().toString
	private val fileSeq: AtomicLong = new AtomicLong(0L)

	/** Returns a non-blocking [[ByteSink.Allocator]] routing streams exceeding `inMemoryThreshold` into lazy [[FileByteSink]] paths inside [[stagingDir]].
	 * @param inMemoryThreshold byte length threshold below which allocations stay in memory via [[BufferByteSink]].
	 * @param blockingIoExecutor executor used by [[FileByteSink]] for off-thread file creation, chunk I/O, and deletion.
	 * @return a configured [[ByteSink.Allocator]]. */
	def allocator(
		inMemoryThreshold: Int = 64 * 1024,
		blockingIoExecutor: Executor = BlockingIoExecutor.Default
	): ByteSink.Allocator = { expectedSize =>
		if expectedSize <= inMemoryThreshold then new BufferByteSink(expectedSize.toInt)
		else {
			val stagedPath = stagingDir.resolve(s"staged-$nonce-${fileSeq.incrementAndGet()}.bin")
			new FileByteSink(stagedPath, expectedSize, blockingIoExecutor = blockingIoExecutor, createNewFile = true)
		}
	}

	/** Creates a temporary file directly inside [[stagingDir]] so its deletion is audited by [[assertNoLeakedFiles]].
	 * @param filePrefix filename prefix passed to [[Files.createTempFile]].
	 * @param fileSuffix filename suffix passed to [[Files.createTempFile]].
	 * @return the newly created [[Path]] inside [[stagingDir]]. */
	def createTempFile(filePrefix: String, fileSuffix: String = ".bin"): Path =
		Files.createTempFile(stagingDir, filePrefix, fileSuffix)

	/** Returns the sorted list of regular/residual files currently present inside [[stagingDir]], or `Nil` if [[stagingDir]] no longer exists. */
	def listRemainingFiles(): List[Path] = {
		if !Files.exists(stagingDir) then Nil
		else {
			val stream = Files.list(stagingDir)
			try stream.iterator().asScala.toList.sortBy(_.getFileName.toString)
			finally stream.close()
		}
	}

	/** Waits up to `timeoutMs` for asynchronous deletions on [[BlockingIoExecutor]] to drain, fails with an [[AssertionError]] if any file remains inside [[stagingDir]], and removes [[stagingDir]] afterward.
	 * @param timeoutMs maximum time in milliseconds to wait for pending async file unlinks before failing. */
	def assertNoLeakedFiles(timeoutMs: Long = 5000L): Unit = {
		try {
			val deadline = System.currentTimeMillis() + timeoutMs
			var remaining = listRemainingFiles()
			while remaining.nonEmpty && System.currentTimeMillis() < deadline do {
				Thread.sleep(25L)
				remaining = listRemainingFiles()
			}
			if remaining.nonEmpty then {
				val names = remaining.map(_.getFileName.toString).mkString(", ")
				throw new AssertionError(s"OS temporary file leak detected in $stagingDir: surviving file(s) [$names]")
			}
		} finally cleanupQuietly()
	}

	/** Best-effort removal of any remaining files inside [[stagingDir]] followed by [[stagingDir]] itself without propagating exceptions. */
	def cleanupQuietly(): Unit = {
		try {
			listRemainingFiles().foreach { p =>
				try Files.deleteIfExists(p) catch { case NonFatal(_) => () }
			}
			Files.deleteIfExists(stagingDir)
		} catch {
			case NonFatal(_) => ()
		}
	}
}

object StagingDirectoryLeakGuard {

	/** Executes `body` under a dedicated [[StagingDirectoryLeakGuard]], asserting zero leftover OS temporary files on normal completion and cleaning up quietly on failure so original test errors are never masked.
	 * @param prefix directory prefix passed to [[StagingDirectoryLeakGuard]].
	 * @param timeoutMs maximum wait in milliseconds for async file deletions during normal teardown.
	 * @param body test closure receiving the active [[StagingDirectoryLeakGuard]].
	 * @return the value returned by `body`. */
	def withGuard[A](prefix: String = "matrix-os-leak-check-", timeoutMs: Long = 5000L)(body: StagingDirectoryLeakGuard => A): A = {
		val guard = new StagingDirectoryLeakGuard(prefix)
		var succeeded = false
		try {
			val result = body(guard)
			succeeded = true
			result
		} finally {
			if succeeded then guard.assertNoLeakedFiles(timeoutMs)
			else guard.cleanupQuietly()
		}
	}
}
