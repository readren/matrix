package readren.consensus.persistence.nio2

import readren.common.{BlockingIoExecutor, BufferByteSource, ByteSource, FileByteSource, Maybe}
import readren.consensus.persistence.nio2.engine.WalEngine
import readren.consensus.protocol.*
import readren.sequencer.{Doer, SchedulingDoer}
import readren.sequencer.providers.StandardSchedulingDp
import readren.serialization.*
import readren.serialization.CommonSerializers.given

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.channels.CompletionHandler
import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, Executor, TimeUnit}
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Shared test fixtures, domain command codecs, temporary-directory cleanup helpers, and async `Capture` runners for `consensus/nio2-persistence` test suites. */
object PersistenceTestSupport {

	/** Simple heap-only client command for unit, property, and consensus integration tests. */
	final case class SimpleCommand(clientId: String, seq: Long, payload: String)

	object SimpleCommand {
		given serializer: Serializer[SimpleCommand] = Serializer.derive[SimpleCommand]
		given deserializer: Deserializer[SimpleCommand] = Deserializer.derive[SimpleCommand]
	}

	/** Client command carrying an out-of-line [[ByteSource]] payload to exercise automatic WAL streaming and [[WalSliceByteSource]] re-anchoring. */
	final class StagedBlobCommand(val id: Long, val label: String, val blob: ByteSource) {
		override def toString: String = s"StagedBlobCommand(id=$id, label=$label, size=${blob.size})"
	}

	object StagedBlobCommand {
		private val stringSer: Serializer[String] = summon[Serializer[String]]
		private val stringDeser: Deserializer[String] = summon[Deserializer[String]]

		given serializer: Serializer[StagedBlobCommand] = (cmd: StagedBlobCommand, writer: Serializer.Writer) => {
			writer.putLong(cmd.id)
			stringSer.serialize(cmd.label, writer)
			writer.asInstanceOf[ByteSourceWriter].putByteSource(cmd.blob)
		}

		given deserializer: Deserializer[StagedBlobCommand] = (reader: Deserializer.Reader) => {
			val id = reader.readLong()
			val label = stringDeser.deserialize(reader)
			val blob = reader.asInstanceOf[ByteSourceReader].readByteSource()
			new StagedBlobCommand(id, label, blob)
		}
	}

	/** Client command carrying multiple out-of-line [[ByteSource]]s (testing multi-slice re-anchoring in a single `CommandRecord`). */
	final class MultiBlobCommand(val id: Long, val first: ByteSource, val second: ByteSource)

	object MultiBlobCommand {
		given serializer: Serializer[MultiBlobCommand] = (cmd: MultiBlobCommand, writer: Serializer.Writer) => {
			writer.putLong(cmd.id)
			val bsw = writer.asInstanceOf[ByteSourceWriter]
			bsw.putByteSource(cmd.first)
			bsw.putByteSource(cmd.second)
		}

		given deserializer: Deserializer[MultiBlobCommand] = (reader: Deserializer.Reader) => {
			val id = reader.readLong()
			val bsr = reader.asInstanceOf[ByteSourceReader]
			val first = bsr.readByteSource()
			val second = bsr.readByteSource()
			new MultiBlobCommand(id, first, second)
		}
	}

	/** Creates an isolated temporary directory, runs `body`, and recursively deletes it afterward (with brief Windows retry for async deletions). */
	def withTempDir[A](prefix: String)(body: Path => A): A = {
		val dir = Files.createTempDirectory(prefix)
		try body(dir)
		finally deleteRecursivelyBestEffort(dir)
	}

	/** Recursively deletes a temporary test directory, tolerating brief Windows async handle release races. */
	def deleteRecursivelyBestEffort(root: Path): Unit = {
		if Files.exists(root) then {
			var attempt = 0
			var deleted = false
			while attempt < 20 && !deleted do {
				try {
					val stream = Files.walk(root)
					try {
						val paths = stream.sorted(java.util.Comparator.reverseOrder()).toList
						val it = paths.iterator()
						while it.hasNext do {
							Files.deleteIfExists(it.next())
						}
					} finally stream.close()
					deleted = !Files.exists(root)
				} catch {
					case NonFatal(_) =>
						Thread.sleep(25L)
				}
				attempt += 1
			}
		}
	}

	/** Creates a fresh `deleteOnClose = true` [[FileByteSource]]-backed temporary staging file containing `bytes` and returns `(stagingPath, byteSource)`. */
	def createStagedFileSource(stagingDir: Path, name: String, bytes: Array[Byte], executor: Executor = BlockingIoExecutor.Default): (Path, ByteSource) = {
		val path = stagingDir.resolve(name)
		Files.write(path, bytes)
		val source = new FileByteSource(path, size = bytes.length.toLong, deleteOnClose = true, blockingIoExecutor = executor)
		(path, source)
	}

	/** Reads every byte from `source` synchronously via `openChannel()`. */
	def readAllBytesSync(source: ByteSource): Array[Byte] = {
		val ch = source.openChannel()
		try {
			val out = new ByteArrayOutputStream(math.min(Int.MaxValue.toLong, source.size).toInt)
			val buf = ByteBuffer.allocate(8192)
			var done = false
			while !done do {
				buf.clear()
				val n = ch.read(buf)
				if n < 0 then done = true
				else if n > 0 then {
					buf.flip()
					val arr = new Array[Byte](buf.remaining())
					buf.get(arr)
					out.write(arr)
				}
			}
			out.toByteArray
		} finally ch.close()
	}

	/** Reads every byte from `source` asynchronously via `openAsyncReader()`. */
	def readAllBytesAsync(source: ByteSource, chunkSize: Int = 1024, timeout: FiniteDuration = 10.seconds): Array[Byte] = {
		val reader = source.openAsyncReader()
		val promise = Promise[Array[Byte]]()
		val out = new ByteArrayOutputStream()
		val buf = ByteBuffer.allocate(chunkSize)

		def pump(): Unit = {
			try {
				var continue = true
				while continue do {
					buf.clear()
					val res = reader.read(
						buf,
						(),
						new CompletionHandler[Integer, Unit] {
							override def completed(result: Integer, attachment: Unit): Unit = {
								val n = result.intValue()
								if n < 0 then {
									try reader.close() finally promise.trySuccess(out.toByteArray)
								} else {
									if n > 0 then {
										buf.flip()
										val arr = new Array[Byte](buf.remaining())
										buf.get(arr)
										out.write(arr)
									}
									pump()
								}
							}
							override def failed(exc: Throwable, attachment: Unit): Unit = {
								try reader.close() finally promise.tryFailure(exc)
							}
						}
					)
					if res == ByteSource.AsyncReader.PENDING then {
						continue = false
					} else if res < 0 then {
						continue = false
						try reader.close() finally promise.trySuccess(out.toByteArray)
					} else if res > 0 then {
						buf.flip()
						val arr = new Array[Byte](buf.remaining())
						buf.get(arr)
						out.write(arr)
					}
				}
			} catch {
				case NonFatal(e) =>
					try reader.close() finally promise.tryFailure(e)
			}
		}

		pump()
		Await.result(promise.future, timeout)
	}

	/** Awaits a [[Doer.Capture]] by triggering it on `doer` and blocking the test thread up to `timeout`. */
	def awaitCapture[A](doer: Doer)(build: => doer.Capture[A], timeout: FiniteDuration = 15.seconds): A = {
		val promise = Promise[A]()
		doer.run {
			try {
				val cap = build
				cap.triggerSync(new doer.MonoObserver[A] {
					override def onSuccess(a: A): Unit = promise.trySuccess(a)
					override def onError(e: Throwable): Unit = promise.tryFailure(e)
				})
			} catch {
				case NonFatal(e) => promise.tryFailure(e)
			}
		}
		Await.result(promise.future, timeout)
	}

	/** Executes `body` strictly on `doer` and awaits its result on the calling test thread. */
	def runOnDoer[A](doer: Doer, timeout: FiniteDuration = 15.seconds)(body: => A): A = {
		val promise = Promise[A]()
		doer.run {
			try promise.trySuccess(body)
			catch { case NonFatal(e) => promise.tryFailure(e) }
		}
		Await.result(promise.future, timeout)
	}

	/** Awaits `WalEngine.purgeStream(streamId)` synchronously for test verification. */
	def awaitPurge(engine: WalEngine, streamId: WalStreamId, timeout: FiniteDuration = 10.seconds): Unit = {
		val promise = Promise[Unit]()
		engine.purgeStream(streamId)(t => promise.tryComplete(t))
		Await.result(promise.future, timeout)
	}

	/** Polls `condition` until true or `timeoutMs` expires, returning the final boolean result. */
	def eventually(timeoutMs: Long = 5000L, pollMs: Long = 20L)(condition: => Boolean): Boolean = {
		val deadline = System.nanoTime() + timeoutMs * 1_000_000L
		var ok = condition
		while !ok && System.nanoTime() < deadline do {
			Thread.sleep(pollMs)
			ok = condition
		}
		ok
	}

	/** Creates a fresh [[StandardSchedulingDp.Impl]], runs `body`, and shuts it down cleanly. */
	def withSchedulingDp[A](body: StandardSchedulingDp.Impl => A): A = {
		val dp = new StandardSchedulingDp.Impl(unhandledExceptionReporter = (_, e) => e.printStackTrace())
		try body(dp)
		finally {
			dp.shutdown()
			dp.awaitTermination(5, TimeUnit.SECONDS)
		}
	}

	/** Standalone [[Nio2PersistenceCdm]] host parameterized by `SimpleCommand` for storage/workspace tests. */
	final class SimplePersistenceHost(override val sequencer: Doer) extends Nio2PersistenceCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = SimpleCommand
		override type StateMachineResponse = String

		@volatile var discardedCommands: List[SimpleCommand] = Nil
		private val discardLock = new Object()

		override def discardClientCommand(command: SimpleCommand): Unit = {
			discardLock.synchronized {
				discardedCommands = command :: discardedCommands
			}
		}

		override given participantIdSerializer: Serializer[String] = summon[Serializer[String]]
		override given participantIdDeserializer: Deserializer[String] = summon[Deserializer[String]]
		override given clientCommandSerializer: Serializer[SimpleCommand] = summon[Serializer[SimpleCommand]]
		override given clientCommandDeserializer: Deserializer[SimpleCommand] = summon[Deserializer[SimpleCommand]]
	}

	/** Standalone [[Nio2PersistenceCdm]] host parameterized by `StagedBlobCommand` for `ByteSource` re-anchoring tests. */
	final class BlobPersistenceHost(override val sequencer: Doer) extends Nio2PersistenceCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = StagedBlobCommand
		override type StateMachineResponse = String

		private val discardLock = new Object()
		@volatile var discardedIds: List[Long] = Nil

		override def discardClientCommand(command: StagedBlobCommand): Unit = {
			discardLock.synchronized {
				discardedIds = command.id :: discardedIds
			}
			command.blob.close()
		}

		override given participantIdSerializer: Serializer[String] = summon[Serializer[String]]
		override given participantIdDeserializer: Deserializer[String] = summon[Deserializer[String]]
		override given clientCommandSerializer: Serializer[StagedBlobCommand] = StagedBlobCommand.serializer
		override given clientCommandDeserializer: Deserializer[StagedBlobCommand] = StagedBlobCommand.deserializer
	}
}
