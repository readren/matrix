package readren.consensus.persistence.nio2

import readren.common.ByteSource
import readren.consensus.protocol.{RecordIndex, Term}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption, StandardOpenOption}
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong
import java.util.zip.CRC32C
import scala.util.control.NonFatal

/** Manages atomic `.snap` file staging, cross-platform parent-directory `fsync`, recovery integrity verification, and startup orphan cleanup in [[snapshotDirectory]].
 * @param snapshotDirectory directory storing durable `.snap` files and ephemeral `.snap.tmp` staging files.
 * @param streamTransferBufferCapacity byte capacity of the streaming buffer used when copying snapshot payloads and verifying checksums.
 * @param blockingIoExecutor executor passed to constructed [[ManagedSnapshotByteSource]] instances.
 * @param ioHooks optional instrumentation hooks invoked around atomic snapshot rename. */
private[nio2] final class SnapshotStore(
	val snapshotDirectory: Path,
	val streamTransferBufferCapacity: Int,
	val blockingIoExecutor: Executor,
	val ioHooks: WalIoHooks
) {
	import SnapshotStore.*
	import WalBinaryFormat.*

	Files.createDirectories(snapshotDirectory)

	/** Monotonic snapshot generation sequence initialized above any recovered `.snap` file generation on disk. */
	private val nextSequenceCounter: AtomicLong = new AtomicLong(1L)

	/** True when `FileChannel.open(snapshotDirectory, READ)` + `force(true)` is supported on this OS/filesystem (false on Windows NTFS). */
	private val supportsDirectoryFsync: Boolean = detectDirectoryFsyncSupport(snapshotDirectory)

	/** Advances [[nextSequenceCounter]] so newly staged snapshots strictly exceed `maxRecoveredSequence`. */
	def advanceSequencePast(maxRecoveredSequence: Long): Unit = {
		var done = false
		while !done do {
			val cur = nextSequenceCounter.get()
			val target = maxRecoveredSequence + 1L
			if cur >= target then done = true
			else done = nextSequenceCounter.compareAndSet(cur, target)
		}
	}

	/** Allocates the next unique positive snapshot sequence number. */
	def allocateSequence(): Long = nextSequenceCounter.getAndIncrement()

	/** Deterministic path for a durable `.snap` file belonging to `(streamId, lastIncludedRecordIndex, snapshotSequence)`. */
	def snapshotPath(streamId: WalStreamId, lastIncludedRecordIndex: RecordIndex, snapshotSequence: Long): Path =
		snapshotDirectory.resolve(f"stream-${streamId.toHexString}-idx-$lastIncludedRecordIndex%016d-seq-$snapshotSequence%016d.snap")

	/** Deterministic path for a staging `.snap.tmp` file. */
	def tempSnapshotPath(streamId: WalStreamId, lastIncludedRecordIndex: RecordIndex, snapshotSequence: Long): Path =
		snapshotDirectory.resolve(f"stream-${streamId.toHexString}-idx-$lastIncludedRecordIndex%016d-seq-$snapshotSequence%016d.snap.tmp")

	/** Atomically writes `source` into a durable `.snap` file via `.snap.tmp` staging + `force(true)` + `ATOMIC_MOVE` + POSIX parent-directory `fsync`.\
	 * Must be executed strictly on `BlockingIoExecutor` (never on `sequencer` or the WAL writer thread).
	 * @return `(managedSource, payloadCrc32c)` for the newly materialized durable `.snap` file. */
	def stageAndPersistSnapshot(
		streamId: WalStreamId,
		lastIncludedRecordIndex: RecordIndex,
		lastIncludedRecordTerm: Term,
		snapshotSequence: Long,
		source: ByteSource
	): (ManagedSnapshotByteSource, Int) = {
		val payloadLength = source.size
		if payloadLength < 0L then throw new IOException(s"Snapshot ByteSource reported negative size: $payloadLength")

		val tmpPath = tempSnapshotPath(streamId, lastIncludedRecordIndex, snapshotSequence)
		val finalPath = snapshotPath(streamId, lastIncludedRecordIndex, snapshotSequence)
		val crc32c = new CRC32C()
		val headerBuf = ByteBuffer.allocate(SnapshotHeaderSize)
		headerBuf.putInt(SnapshotMagic)
		headerBuf.putShort(SnapshotFormatVersion)
		headerBuf.putShort(0.toShort)
		headerBuf.putLong(streamId.toLong)
		headerBuf.putLong(lastIncludedRecordIndex)
		headerBuf.putInt(lastIncludedRecordTerm)
		headerBuf.putLong(snapshotSequence)
		headerBuf.putLong(payloadLength)
		val headerCrc = computeMaskedCrc32c(crc32c, headerBuf, 0, SnapshotHeaderCrcPrefixSize)
		headerBuf.putInt(headerCrc)
		headerBuf.flip()

		// Prepare cumulative payload CRC starting over the 48-byte header.
		val payloadCrcState = new CRC32C()
		payloadCrcState.update(headerBuf.duplicate())

		var movedToFinal = false
		try {
			val ch = FileChannel.open(tmpPath, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
			try {
				writeFully(ch, headerBuf)

				if payloadLength > 0L then {
					val transferBuf = ByteBuffer.allocateDirect(math.min(streamTransferBufferCapacity.toLong, payloadLength).toInt)
					val srcChannel = source.openChannel()
					try {
						var copied = 0L
						while copied < payloadLength do {
							transferBuf.clear()
							val remaining = payloadLength - copied
							if remaining < transferBuf.capacity().toLong then transferBuf.limit(remaining.toInt)
							val n = srcChannel.read(transferBuf)
							if n < 0 then {
								throw new IOException(s"Snapshot ByteSource reached premature EOF at $copied/$payloadLength bytes")
							}
							if n > 0 then {
								transferBuf.flip()
								payloadCrcState.update(transferBuf.duplicate())
								writeFully(ch, transferBuf)
								copied += n
							}
						}
					} finally {
						srcChannel.close()
					}
				}

				val payloadCrc = maskCrc32c(payloadCrcState.getValue.toInt)
				val trailerBuf = ByteBuffer.allocate(SnapshotTrailerSize)
				trailerBuf.putInt(payloadCrc)
				trailerBuf.flip()
				writeFully(ch, trailerBuf)
				ch.force(true)
				ch.close()

				ioHooks.beforeSnapshotRename(tmpPath, finalPath)
				moveAtomically(tmpPath, finalPath)
				movedToFinal = true
				fsyncDirectoryIfSupported()
				ioHooks.afterSnapshotRename(finalPath)

				val lifecycle = new SnapshotFileLifecycle(finalPath, payloadLength, snapshotSequence, blockingIoExecutor)
				val managed = lifecycle.acquireInitialSourceHandle()
				(managed, payloadCrc)
			} catch {
				case NonFatal(e) =>
					try ch.close() catch { case NonFatal(_) => () }
					throw e
			}
		} catch {
			case NonFatal(e) =>
				if !movedToFinal then {
					try Files.deleteIfExists(tmpPath) catch { case NonFatal(_) => () }
				}
				throw e
		}
	}

	/** Verifies that the durable `.snap` file referenced by `descriptor` exists, matches all header fields, has exact physical length `48 + payloadLength + 4`, and (when `verifyFullChecksum` is `true`) matches `descriptor.snapshotPayloadCrc32c`.
	 * @return a ready [[SnapshotFileLifecycle]] wrapping the verified durable `.snap` file (with zero open source handles until `Storage.load` acquires one).
	 * @throws WalCorruptionException if the file is missing, truncated, or fails header/checksum validation. */
	def verifyAndOpenRecoveredSnapshot(
		streamId: WalStreamId,
		descriptor: RawSnapshotDescriptor,
		verifyFullChecksum: Boolean
	): SnapshotFileLifecycle = {
		val path = snapshotPath(streamId, descriptor.lastIncludedRecordIndex, descriptor.snapshotSequence)
		if !Files.exists(path) then {
			throw new WalCorruptionException(s"Missing durable snapshot file for stream ${streamId.toLong}: $path")
		}
		val ch = FileChannel.open(path, StandardOpenOption.READ)
		try {
			val expectedFileSize = SnapshotHeaderSize.toLong + descriptor.snapshotPayloadLength + SnapshotTrailerSize.toLong
			val actualFileSize = ch.size()
			if actualFileSize != expectedFileSize then {
				throw new WalCorruptionException(s"Snapshot file size mismatch for $path: actual $actualFileSize != expected $expectedFileSize")
			}

			val crc32c = new CRC32C()
			val headerBuf = ByteBuffer.allocate(SnapshotHeaderSize)
			readFully(ch, headerBuf, 0L)
			headerBuf.flip()

			val magic = headerBuf.getInt(0)
			if magic != SnapshotMagic then {
				throw new WalCorruptionException(f"Invalid snapshot magic in $path: 0x$magic%08x")
			}
			val ver = headerBuf.getShort(4)
			if ver != SnapshotFormatVersion then {
				throw new WalCorruptionException(s"Unsupported snapshot format version $ver in $path")
			}
			val fileStreamId = WalStreamId(headerBuf.getLong(8))
			val fileLastIdx = headerBuf.getLong(16)
			val fileLastTerm = headerBuf.getInt(24).asInstanceOf[Term]
			val fileSnapSeq = headerBuf.getLong(28)
			val filePayloadLen = headerBuf.getLong(36)
			val storedHeaderCrc = headerBuf.getInt(44)
			val computedHeaderCrc = computeMaskedCrc32c(crc32c, headerBuf, 0, SnapshotHeaderCrcPrefixSize)
			if storedHeaderCrc != computedHeaderCrc then {
				throw new WalCorruptionException(f"Snapshot header CRC mismatch in $path: stored 0x$storedHeaderCrc%08x != computed 0x$computedHeaderCrc%08x")
			}
			if fileStreamId != streamId ||
				fileLastIdx != descriptor.lastIncludedRecordIndex ||
				fileLastTerm != descriptor.lastIncludedRecordTerm ||
				fileSnapSeq != descriptor.snapshotSequence ||
				filePayloadLen != descriptor.snapshotPayloadLength
			then {
				throw new WalCorruptionException(
					s"Snapshot header metadata mismatch in $path: header=($fileStreamId, $fileLastIdx, $fileLastTerm, $fileSnapSeq, $filePayloadLen) != WAL=($streamId, ${descriptor.lastIncludedRecordIndex}, ${descriptor.lastIncludedRecordTerm}, ${descriptor.snapshotSequence}, ${descriptor.snapshotPayloadLength})"
				)
			}

			val trailerBuf = ByteBuffer.allocate(SnapshotTrailerSize)
			readFully(ch, trailerBuf, SnapshotHeaderSize.toLong + descriptor.snapshotPayloadLength)
			trailerBuf.flip()
			val storedPayloadCrc = trailerBuf.getInt(0)
			if storedPayloadCrc != descriptor.snapshotPayloadCrc32c then {
				throw new WalCorruptionException(f"Snapshot trailer CRC differs from WAL descriptor for $path: file 0x$storedPayloadCrc%08x != WAL 0x${descriptor.snapshotPayloadCrc32c}%08x")
			}

			if verifyFullChecksum then {
				val fullCrc = new CRC32C()
				fullCrc.update(headerBuf.duplicate())
				if descriptor.snapshotPayloadLength > 0L then {
					val buf = ByteBuffer.allocateDirect(math.min(streamTransferBufferCapacity.toLong, descriptor.snapshotPayloadLength).toInt)
					var pos = SnapshotHeaderSize.toLong
					val end = SnapshotHeaderSize.toLong + descriptor.snapshotPayloadLength
					while pos < end do {
						buf.clear()
						val rem = end - pos
						if rem < buf.capacity().toLong then buf.limit(rem.toInt)
						val n = ch.read(buf, pos)
						if n <= 0 then throw new WalCorruptionException(s"Unexpected EOF while verifying snapshot checksum for $path at offset $pos")
						buf.flip()
						fullCrc.update(buf)
						pos += n
					}
				}
				val computedPayloadCrc = maskCrc32c(fullCrc.getValue.toInt)
				if computedPayloadCrc != storedPayloadCrc then {
					throw new WalCorruptionException(f"Snapshot payload CRC mismatch in $path: stored 0x$storedPayloadCrc%08x != computed 0x$computedPayloadCrc%08x")
				}
			}

			new SnapshotFileLifecycle(path, descriptor.snapshotPayloadLength, descriptor.snapshotSequence, blockingIoExecutor)
		} finally {
			ch.close()
		}
	}

	/** Deletes all `.snap.tmp` files and any `.snap` files in [[snapshotDirectory]] not present in `referencedPaths`, returning the number of deleted files. */
	def cleanupOrphanSnapshots(referencedPaths: Set[Path]): Int = {
		var deleted = 0
		val stream = Files.list(snapshotDirectory)
		try {
			val it = stream.iterator()
			while it.hasNext do {
				val entry = it.next()
				val name = entry.getFileName.toString
				if name.endsWith(".snap.tmp") then {
					if Files.deleteIfExists(entry) then deleted += 1
				} else if name.endsWith(".snap") && !referencedPaths.contains(entry.toAbsolutePath.normalize()) then {
					if Files.deleteIfExists(entry) then deleted += 1
				}
			}
		} finally {
			stream.close()
		}
		if deleted > 0 then fsyncDirectoryIfSupported()
		deleted
	}

	/** Flushes parent-directory metadata on POSIX filesystems (no-op on Windows NTFS where directory `FileChannel.open` is unsupported). */
	def fsyncDirectoryIfSupported(): Unit = {
		if supportsDirectoryFsync then {
			val dirCh = FileChannel.open(snapshotDirectory, StandardOpenOption.READ)
			try dirCh.force(true) finally dirCh.close()
		}
	}
}

private[nio2] object SnapshotStore {

	/** Probes once whether `FileChannel.open(dir, READ)` + `force(true)` is supported by the host OS/filesystem. */
	def detectDirectoryFsyncSupport(dir: Path): Boolean = {
		try {
			val ch = FileChannel.open(dir, StandardOpenOption.READ)
			try {
				ch.force(true)
				true
			} finally ch.close()
		} catch {
			case NonFatal(_) => false
		}
	}

	/** Performs atomic rename, falling back to `REPLACE_EXISTING` only if the underlying filesystem throws `AtomicMoveNotSupportedException`. */
	private def moveAtomically(src: Path, dst: Path): Unit = {
		try {
			Files.move(src, dst, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
		} catch {
			case _: AtomicMoveNotSupportedException =>
				Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING)
		}
	}

	private def writeFully(ch: FileChannel, buf: ByteBuffer): Unit = {
		while buf.hasRemaining do {
			val n = ch.write(buf)
			if n <= 0 then throw new IOException("FileChannel.write made zero progress while writing snapshot")
		}
	}

	private def readFully(ch: FileChannel, buf: ByteBuffer, fileOffset: Long): Unit = {
		var pos = fileOffset
		while buf.hasRemaining do {
			val n = ch.read(buf, pos)
			if n < 0 then throw new WalCorruptionException(s"Unexpected EOF reading snapshot at offset $pos")
			pos += n
		}
	}
}
