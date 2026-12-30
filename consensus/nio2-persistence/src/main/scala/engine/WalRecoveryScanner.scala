package readren.consensus.persistence.nio2.engine

import readren.common.Maybe
import readren.consensus.persistence.nio2.*
import readren.consensus.protocol.*
import readren.serialization.ProtocolVersion

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.{Files, Path, StandardOpenOption}
import java.security.SecureRandom
import java.util
import java.util.zip.CRC32C
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

/** Complete startup state returned by [[WalRecoveryScanner.openAndRecover]] to initialize [[WalEngine]]. */
private[engine] final class WalRecoveryResult(
	val walInstanceId: Long,
	val activeSegmentId: Long,
	val activeSegmentChannel: FileChannel,
	val activeSegmentWriteOffset: Long,
	val activeSegmentDurableFileSize: Long,
	val activeSegmentPreallocated: Boolean,
	val lockFileChannel: FileChannel,
	val fileLock: FileLock,
	val segmentHandles: util.HashMap[java.lang.Long, WalSegmentHandle],
	val streamEntries: util.HashMap[java.lang.Long, WalStreamEntry],
	val pinTracker: SegmentPinTracker,
	val truncatedTailBytes: Long
)

/** Codec-agnostic startup WAL recovery scanner.\
 * Acquires the exclusive `wal.lock`, validates segment headers and `walInstanceId`, fails fast on sealed-segment corruption, truncates torn crash tails on the active tail segment, demultiplexes all frames by [[WalStreamId]] with zero domain codec dependencies, validates per-stream record contiguity and snapshot integrity, and cleans up orphan `.snap.tmp` and unreferenced `.snap` files. */
private[engine] object WalRecoveryScanner {
	import WalBinaryFormat.*

	private val SegmentFilePrefix = "wal-"
	private val SegmentFileSuffix = ".log"
	private val LockFileName = "wal.lock"

	/** Deterministic filename for WAL segment `segmentId`. */
	def segmentPath(walDirectory: Path, segmentId: Long): Path =
		walDirectory.resolve(f"$SegmentFilePrefix$segmentId%016d$SegmentFileSuffix")

	/** Parses a segment identifier from a `wal-0000000000000001.log` filename, returning `-1L` if the name does not match. */
	def parseSegmentId(fileName: String): Long = {
		if fileName.startsWith(SegmentFilePrefix) && fileName.endsWith(SegmentFileSuffix) &&
			fileName.length == SegmentFilePrefix.length + 16 + SegmentFileSuffix.length
		then {
			try java.lang.Long.parseLong(fileName.substring(SegmentFilePrefix.length, SegmentFilePrefix.length + 16))
			catch { case _: NumberFormatException => -1L }
		} else -1L
	}

	/** Temporary per-stream recovery accumulator allowing out-of-order restoration from `RELOCATED_RECORD` frames before verifying strict `[logBufferOffset, firstEmptyRecordIndex)` contiguity at end of scan. */
	private final class RecoveredRecordMeta(
		val segmentId: Long,
		val fileOffset: Long,
		val byteLength: Int,
		val walSequence: Long,
		val codecVersion: ProtocolVersion,
		val term: Term
	)

	private final class StreamRecoveryAcc(val streamId: WalStreamId) {
		var latestWalSequence: Long = 0L
		var lastPurgedWalSequence: Long = 0L
		var termAndVoteSegmentId: Long = 0L
		var termAndVoteWalSequence: Long = 0L
		var snapshotSegmentId: Long = 0L
		var snapshotWalSequence: Long = 0L
		var hasMetadata: Boolean = false
		var currentTerm: Term = PRE_INIT
		var encodedVotedFor: Array[Byte] | Null = null
		var votedForCodecVersion: ProtocolVersion = ProtocolVersion.OF_THIS_PROJECT
		var snapshotDescriptor: Maybe[RawSnapshotDescriptor] = Maybe.empty
		var logBufferOffset: RecordIndex = 1L
		var firstEmptyRecordIndex: RecordIndex = 1L
		val records: util.HashMap[java.lang.Long, RecoveredRecordMeta] = new util.HashMap[java.lang.Long, RecoveredRecordMeta]()
	}

	/** Acquires `wal.lock`, recovers all WAL segments and active snapshots, and returns the initialized [[WalRecoveryResult]]. */
	def openAndRecover(config: WalConfig, snapshotStore: SnapshotStore): WalRecoveryResult = {
		Files.createDirectories(config.walDirectory)
		val lockPath = config.walDirectory.resolve(LockFileName)
		val lockChannel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
		val fileLock = try {
			val lock = lockChannel.tryLock()
			if lock eq null then {
				lockChannel.close()
				throw new WalLockedException(lockPath)
			}
			lock
		} catch {
			case e: WalLockedException => throw e
			case _: OverlappingFileLockException =>
				try lockChannel.close() catch { case NonFatal(_) => () }
				throw new WalLockedException(lockPath)
			case NonFatal(e) =>
				try lockChannel.close() catch { case NonFatal(_) => () }
				throw e
		}

		try {
			recoverUnderLock(config, snapshotStore, lockChannel, fileLock)
		} catch {
			case NonFatal(e) =>
				try fileLock.release() catch { case NonFatal(_) => () }
				try lockChannel.close() catch { case NonFatal(_) => () }
				throw e
		}
	}

	/** Creates and initializes a brand-new WAL segment file (`segmentId`), optionally pre-allocating it to `config.targetSegmentSize`, and `fsync`s the segment and WAL directory. */
	def createAndInitializeSegment(
		config: WalConfig,
		segmentId: Long,
		walInstanceId: Long,
		crc32c: CRC32C,
		supportsWalDirFsync: Boolean
	): (FileChannel, Path) = {
		val path = segmentPath(config.walDirectory, segmentId)
		val ch = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)
		try {
			if config.preallocateSegments then {
				// Extend and zero-initialize the segment to targetSegmentSize so steady-state commits can use fdatasync (force(false)).
				preallocateZeroSegment(ch, config.targetSegmentSize)
			}
			val hdr = ByteBuffer.allocate(SegmentHeaderSize)
			encodeSegmentHeader(hdr, segmentId, walInstanceId, config.preallocateSegments, crc32c)
			writeFullyAt(ch, hdr, 0L)
			ch.force(true)
			ch.position(SegmentHeaderSize.toLong)
			if supportsWalDirFsync then {
				val dirCh = FileChannel.open(config.walDirectory, StandardOpenOption.READ)
				try dirCh.force(true) finally dirCh.close()
			}
			(ch, path)
		} catch {
			case NonFatal(e) =>
				try ch.close() catch { case NonFatal(_) => () }
				try Files.deleteIfExists(path) catch { case NonFatal(_) => () }
				throw e
		}
	}

	private def preallocateZeroSegment(ch: FileChannel, targetSize: Long): Unit = {
		val chunkSize = math.min(64 * 1024L, targetSize).toInt
		val zeroBuf = ByteBuffer.allocateDirect(chunkSize)
		var pos = 0L
		while pos < targetSize do {
			zeroBuf.clear()
			val rem = targetSize - pos
			if rem < chunkSize.toLong then zeroBuf.limit(rem.toInt)
			writeFullyAt(ch, zeroBuf, pos)
			pos += (if rem < chunkSize.toLong then rem else chunkSize.toLong)
		}
	}

	private def recoverUnderLock(
		config: WalConfig,
		snapshotStore: SnapshotStore,
		lockChannel: FileChannel,
		fileLock: FileLock
	): WalRecoveryResult = {
		val supportsWalDirFsync = SnapshotStore.detectDirectoryFsyncSupport(config.walDirectory)
		val crc32c = new CRC32C()

		// Discover and sort all wal-*.log segments in ascending segmentId order.
		val discovered = new ArrayBuffer[(Long, Path)]()
		val dirStream = Files.list(config.walDirectory)
		try {
			val it = dirStream.iterator()
			while it.hasNext do {
				val p = it.next()
				val segId = parseSegmentId(p.getFileName.toString)
				if segId > 0L then discovered.addOne((segId, p))
			}
		} finally dirStream.close()
		discovered.sortInPlaceBy(_._1)

		// Remove an uninitialized orphan rollover tail segment (crash after creating S_max before writing its 32-byte header).
		while discovered.nonEmpty && isUninitializedOrphanTail(discovered.last._2, crc32c) do {
			val (_, orphanPath) = discovered.remove(discovered.length - 1)
			scribe.warn(s"Removing uninitialized orphan rollover WAL tail segment: $orphanPath")
			Files.deleteIfExists(orphanPath)
		}

		// Clean empty WAL directory case: create segment 1 with a fresh random walInstanceId.
		if discovered.isEmpty then {
			val instanceId = new SecureRandom().nextLong() match {
				case 0L => 1L
				case v => v
			}
			val (ch, path) = createAndInitializeSegment(config, 1L, instanceId, crc32c, supportsWalDirFsync)
			val handle = new WalSegmentHandle(1L, path, config.blockingIoExecutor)
			val handles = new util.HashMap[java.lang.Long, WalSegmentHandle]()
			handles.put(java.lang.Long.valueOf(1L), handle)
			val pinTracker = new SegmentPinTracker()
			pinTracker.registerSegment(handle, isSealed = false, totalWrittenBytes = SegmentHeaderSize.toLong)
			snapshotStore.cleanupOrphanSnapshots(Set.empty)
			return new WalRecoveryResult(
				walInstanceId = instanceId,
				activeSegmentId = 1L,
				activeSegmentChannel = ch,
				activeSegmentWriteOffset = SegmentHeaderSize.toLong,
				activeSegmentDurableFileSize = ch.size(),
				activeSegmentPreallocated = config.preallocateSegments,
				lockFileChannel = lockChannel,
				fileLock = fileLock,
				segmentHandles = handles,
				streamEntries = new util.HashMap[java.lang.Long, WalStreamEntry](),
				pinTracker = pinTracker,
				truncatedTailBytes = 0L
			)
		}

		val segmentHandles = new util.HashMap[java.lang.Long, WalSegmentHandle]()
		val pinTracker = new SegmentPinTracker()
		val recoveryStreams = new util.HashMap[java.lang.Long, StreamRecoveryAcc]()

		var expectedWalInstanceId: Long = 0L
		var hasExpectedInstanceId: Boolean = false
		var truncatedTailBytes: Long = 0L
		var tailChannel: FileChannel | Null = null
		var tailWriteOffset: Long = SegmentHeaderSize.toLong
		var tailDurableFileSize: Long = SegmentHeaderSize.toLong
		var tailPreallocated: Boolean = false
		var tailSealedNextSegmentId: Long = 0L

		var segIdx = 0
		while segIdx < discovered.length do {
			val (segId, segPath) = discovered(segIdx)
			val isActiveTail = segIdx == discovered.length - 1
			val openOpts = if isActiveTail then Array(StandardOpenOption.READ, StandardOpenOption.WRITE) else Array(StandardOpenOption.READ)
			val ch = FileChannel.open(segPath, openOpts*)
			var keepChannelOpen = false
			try {
				val fileSize = ch.size()
				if fileSize < SegmentHeaderSize.toLong then {
					throw new WalCorruptionException(s"WAL segment $segPath is shorter than $SegmentHeaderSize bytes ($fileSize)")
				}
				val hdrBuf = ByteBuffer.allocate(SegmentHeaderSize)
				readFullyAt(ch, hdrBuf, 0L)
				hdrBuf.flip()
				val segHdr = decodeSegmentHeader(hdrBuf, crc32c)
				if segHdr.segmentId != segId then {
					throw new WalCorruptionException(s"WAL segment header ID (${segHdr.segmentId}) does not match filename ($segId) for $segPath")
				}
				if !hasExpectedInstanceId then {
					expectedWalInstanceId = segHdr.walInstanceId
					hasExpectedInstanceId = true
				} else if segHdr.walInstanceId != expectedWalInstanceId then {
					throw new WalCorruptionException(s"WAL segment $segPath has mismatched walInstanceId ${segHdr.walInstanceId} (expected $expectedWalInstanceId)")
				}

				val handle = new WalSegmentHandle(segId, segPath, config.blockingIoExecutor)
				segmentHandles.put(java.lang.Long.valueOf(segId), handle)

				val scanOutcome = scanSegmentFrames(
					ch = ch,
					segId = segId,
					segPath = segPath,
					fileSize = fileSize,
					isActiveTail = isActiveTail,
					isPreallocated = segHdr.isPreallocated,
					config = config,
					crc32c = crc32c,
					recoveryStreams = recoveryStreams
				)

				if !isActiveTail then {
					if !scanOutcome.sawSealedMarker then {
						throw new WalCorruptionException(s"Sealed WAL segment $segPath ended without SEGMENT_SEALED marker at offset ${scanOutcome.validEndOffset}")
					}
					pinTracker.registerSegment(handle, isSealed = true, totalWrittenBytes = scanOutcome.validEndOffset)
				} else {
					truncatedTailBytes = scanOutcome.truncatedBytes
					if scanOutcome.sawSealedMarker then {
						// Active tail segment had already been sealed before crash; register it sealed and roll over to nextSegmentId below.
						pinTracker.registerSegment(handle, isSealed = true, totalWrittenBytes = scanOutcome.validEndOffset)
						tailSealedNextSegmentId = scanOutcome.sealedNextSegmentId
					} else {
						pinTracker.registerSegment(handle, isSealed = false, totalWrittenBytes = scanOutcome.validEndOffset)
						tailChannel = ch
						tailWriteOffset = scanOutcome.validEndOffset
						// Query the physical size after scanSegmentFrames (which may have truncated a torn tail and forced it) so WalEngine detects any subsequent i_size growth accurately even if targetSegmentSize changed across restarts.
						tailDurableFileSize = ch.size()
						tailPreallocated = segHdr.isPreallocated
						ch.position(tailWriteOffset)
						keepChannelOpen = true
					}
				}
			} finally {
				if !keepChannelOpen then ch.close()
			}
			segIdx += 1
		}

		// If the highest segment on disk already carried SEGMENT_SEALED (crash after sealing before creating next segment), create the next segment now.
		val finalActiveSegmentId: Long = if tailChannel ne null then {
			discovered.last._1
		} else {
			val nextId = if tailSealedNextSegmentId > discovered.last._1 then tailSealedNextSegmentId else discovered.last._1 + 1L
			val (newCh, newPath) = createAndInitializeSegment(config, nextId, expectedWalInstanceId, crc32c, supportsWalDirFsync)
			val newHandle = new WalSegmentHandle(nextId, newPath, config.blockingIoExecutor)
			segmentHandles.put(java.lang.Long.valueOf(nextId), newHandle)
			pinTracker.registerSegment(newHandle, isSealed = false, totalWrittenBytes = SegmentHeaderSize.toLong)
			tailChannel = newCh
			tailWriteOffset = SegmentHeaderSize.toLong
			tailDurableFileSize = newCh.size()
			tailPreallocated = config.preallocateSegments
			nextId
		}

		// Validate end-of-scan contiguity, term invariants, and active snapshots across all streams, building WalStreamEntries and pin counts.
		val streamEntries = new util.HashMap[java.lang.Long, WalStreamEntry]()
		val referencedSnapPaths = scala.collection.mutable.HashSet.empty[Path]
		var maxSnapSeq = 0L

		try {
			val it = recoveryStreams.values().iterator()
			while it.hasNext do {
				val acc = it.next()
				val entry = new WalStreamEntry(acc.streamId)
				entry.latestWalSequence = acc.latestWalSequence
				entry.lastPurgedWalSequence = acc.lastPurgedWalSequence
				entry.termAndVoteSegmentId = acc.termAndVoteSegmentId
				entry.termAndVoteWalSequence = acc.termAndVoteWalSequence
				entry.snapshotSegmentId = acc.snapshotSegmentId
				entry.snapshotWalSequence = acc.snapshotWalSequence
				entry.hasMetadata = acc.hasMetadata
				entry.currentTerm = acc.currentTerm
				entry.encodedVotedFor = acc.encodedVotedFor
				entry.votedForCodecVersion = acc.votedForCodecVersion
				entry.snapshotDescriptor = acc.snapshotDescriptor
				entry.durableLogBufferOffset = acc.logBufferOffset
				entry.durableFirstEmptyRecordIndex = acc.logBufferOffset

				if acc.hasMetadata || !acc.records.isEmpty then {
					// Validate snapshot if present.
					if acc.snapshotDescriptor.isDefined then {
						val desc = acc.snapshotDescriptor.get
						if desc.lastIncludedRecordTerm > acc.currentTerm then {
							throw new WalCorruptionException(
								s"Recovered stream ${acc.streamId.toLong} has snapshot term ${desc.lastIncludedRecordTerm} > currentTerm ${acc.currentTerm}"
							)
						}
						val lifecycle = snapshotStore.verifyAndOpenRecoveredSnapshot(acc.streamId, desc, config.verifySnapshotChecksumOnRecovery)
						entry.activeSnapshotLifecycle = Maybe(lifecycle)
						referencedSnapPaths.add(lifecycle.path.toAbsolutePath.normalize())
						if desc.snapshotSequence > maxSnapSeq then maxSnapSeq = desc.snapshotSequence
					}

					// Validate strict contiguity over [logBufferOffset, firstEmptyRecordIndex).
					val expectedCount = acc.firstEmptyRecordIndex - acc.logBufferOffset
					if expectedCount < 0L || expectedCount != acc.records.size().toLong then {
						throw new WalCorruptionException(
							s"Recovered stream ${acc.streamId.toLong} record count mismatch: expected $expectedCount contiguous records in [${acc.logBufferOffset}, ${acc.firstEmptyRecordIndex}), found ${acc.records.size()}"
						)
					}
					if acc.termAndVoteSegmentId > 0L then {
						val tvBytes = 32L + (if acc.encodedVotedFor eq null then 0L else acc.encodedVotedFor.nn.length.toLong)
						entry.termAndVoteLiveBytes = tvBytes
						pinTracker.addPin(acc.termAndVoteSegmentId, acc.streamId, tvBytes)
					}
					if acc.snapshotSegmentId > 0L then {
						val snapBytes = 32L + acc.snapshotDescriptor.fold(0L)(d => encodedSnapshotDescriptorSize(d).toLong)
						entry.snapshotLiveBytes = snapBytes
						pinTracker.addPin(acc.snapshotSegmentId, acc.streamId, snapBytes)
					}
					var recIdx = acc.logBufferOffset
					while recIdx < acc.firstEmptyRecordIndex do {
						val meta = acc.records.get(java.lang.Long.valueOf(recIdx))
						if meta eq null then {
							throw new WalCorruptionException(
								s"Recovered stream ${acc.streamId.toLong} missing contiguous record at index $recIdx within [${acc.logBufferOffset}, ${acc.firstEmptyRecordIndex})"
							)
						}
						if meta.term > acc.currentTerm then {
							throw new WalCorruptionException(
								s"Recovered stream ${acc.streamId.toLong} record at index $recIdx has term ${meta.term} > currentTerm ${acc.currentTerm}"
							)
						}
						entry.appendRecordLocation(meta.segmentId, meta.fileOffset, meta.byteLength, meta.walSequence, meta.codecVersion)
						pinTracker.addPin(meta.segmentId, acc.streamId, meta.byteLength.toLong)
						recIdx += 1L
					}
				}
				streamEntries.put(java.lang.Long.valueOf(acc.streamId.toLong), entry)
			}

			if maxSnapSeq > 0L then snapshotStore.advanceSequencePast(maxSnapSeq)
			snapshotStore.cleanupOrphanSnapshots(referencedSnapPaths.toSet)
			pinTracker.reclaimAllUnpinnedSealedSegments()

			new WalRecoveryResult(
				walInstanceId = expectedWalInstanceId,
				activeSegmentId = finalActiveSegmentId,
				activeSegmentChannel = tailChannel.nn,
				activeSegmentWriteOffset = tailWriteOffset,
				activeSegmentDurableFileSize = tailDurableFileSize,
				activeSegmentPreallocated = tailPreallocated,
				lockFileChannel = lockChannel,
				fileLock = fileLock,
				segmentHandles = segmentHandles,
				streamEntries = streamEntries,
				pinTracker = pinTracker,
				truncatedTailBytes = truncatedTailBytes
			)
		} catch {
			case NonFatal(e) =>
				if tailChannel ne null then try tailChannel.nn.close() catch { case NonFatal(_) => () }
				throw e
		}
	}

	private final case class SegmentScanOutcome(
		validEndOffset: Long,
		sawSealedMarker: Boolean,
		sealedNextSegmentId: Long,
		truncatedBytes: Long
	)

	/** Scans all sequential frames inside one WAL segment, truncating torn crash tails on the active tail segment and throwing [[WalCorruptionException]] on any sealed-segment defect. */
	private def scanSegmentFrames(
		ch: FileChannel,
		segId: Long,
		segPath: Path,
		fileSize: Long,
		isActiveTail: Boolean,
		isPreallocated: Boolean,
		config: WalConfig,
		crc32c: CRC32C,
		recoveryStreams: util.HashMap[java.lang.Long, StreamRecoveryAcc]
	): SegmentScanOutcome = {
		val hdrBuf = ByteBuffer.allocate(FrameHeaderSize)
		val trailerBuf = ByteBuffer.allocate(FrameTrailerSize)
		var pos = SegmentHeaderSize.toLong
		var sawSealed = false
		var sealedNextId = 0L
		var truncatedBytes = 0L
		var done = false

		def handleTornOrCorrupt(reason: String): Unit = {
			if !isActiveTail then {
				throw new WalCorruptionException(s"Corrupt sealed WAL segment $segPath at offset $pos: $reason")
			}
			// Torn crash tail on the active tail segment: clean up bytes from `pos` onward and durably persist the repair.
			val dirtyTailBytes = fileSize - pos
			truncatedBytes = dirtyTailBytes
			scribe.warn(s"Truncating torn WAL crash tail on active segment $segId ($segPath) at offset $pos ($dirtyTailBytes bytes): $reason")
			if isPreallocated && fileSize >= config.targetSegmentSize then {
				// Zero-fill the torn tail region up to the end of the dirty area (at least one header block) so pre-allocation stays intact.
				zeroFillTail(ch, pos, fileSize)
			} else {
				ch.truncate(pos)
			}
			ch.force(true)
			done = true
		}

		while !done && pos < fileSize do {
			val remaining = fileSize - pos
			if remaining < FrameHeaderSize.toLong then {
				// Check whether remaining tail bytes are pure zeros in a pre-allocated segment.
				val remBuf = ByteBuffer.allocate(remaining.toInt)
				readFullyAt(ch, remBuf, pos)
				remBuf.flip()
				if isAllZeros(remBuf, 0, remaining.toInt) && isActiveTail then {
					done = true
				} else {
					handleTornOrCorrupt(s"Truncated frame header ($remaining bytes remaining)")
				}
			} else {
				hdrBuf.clear()
				readFullyAt(ch, hdrBuf, pos)
				hdrBuf.flip()
				decodeFrameHeader(hdrBuf, 0, config.maxFrameBodyBytes, crc32c) match {
					case FrameHeaderDecodeResult.CleanZeroTail =>
						if !isActiveTail then {
							throw new WalCorruptionException(s"Sealed WAL segment $segPath hit zero tail without SEGMENT_SEALED at offset $pos")
						}
						done = true

					case FrameHeaderDecodeResult.Invalid(reason) =>
						handleTornOrCorrupt(reason)

					case FrameHeaderDecodeResult.Valid(header) =>
						val bodyOffset = pos + FrameHeaderSize.toLong
						val frameEnd = bodyOffset + header.bodyLength.toLong + FrameTrailerSize.toLong
						if frameEnd > fileSize then {
							handleTornOrCorrupt(s"Truncated frame body/trailer: needed $frameEnd > fileSize $fileSize")
						} else {
							// Stream-verify bodyCrc32c over header[0..24) || body without necessarily allocating huge buffers for small frames.
							val bodyBytes = new Array[Byte](header.bodyLength)
							if header.bodyLength > 0 then {
								readFullyAt(ch, ByteBuffer.wrap(bodyBytes), bodyOffset)
							}
							trailerBuf.clear()
							readFullyAt(ch, trailerBuf, bodyOffset + header.bodyLength.toLong)
							trailerBuf.flip()
							val storedBodyCrc = trailerBuf.getInt(0)

							crc32c.reset()
							val hdrPrefixDup = hdrBuf.duplicate()
							hdrPrefixDup.limit(FrameHeaderCrcPrefixSize).position(0)
							crc32c.update(hdrPrefixDup)
							if header.bodyLength > 0 then crc32c.update(bodyBytes, 0, header.bodyLength)
							val computedBodyCrc = maskCrc32c(crc32c.getValue.toInt)

							if storedBodyCrc != computedBodyCrc then {
								handleTornOrCorrupt(f"Body CRC mismatch: stored 0x$storedBodyCrc%08x != computed 0x$computedBodyCrc%08x")
							} else {
								header.frameType match {
									case FrameTypeSegmentSealed =>
										if header.bodyLength != 8 then {
											throw new WalCorruptionException(s"Invalid SEGMENT_SEALED bodyLength ${header.bodyLength} in $segPath at $pos")
										}
										val r = new WalBinaryReader(bodyBytes, 0, 8, header.codecVersion, IArray.empty, config.allocationLimits)
										sealedNextId = r.readLong()
										sawSealed = true
										pos = frameEnd
										done = true

									case FrameTypeStreamPurged =>
										if header.bodyLength != 0 then {
											throw new WalCorruptionException(s"Invalid STREAM_PURGED bodyLength ${header.bodyLength} in $segPath at $pos")
										}
										val acc = getOrCreateAcc(recoveryStreams, header.streamId)
										if header.walSequence > acc.latestWalSequence then acc.latestWalSequence = header.walSequence
										acc.lastPurgedWalSequence = math.max(acc.lastPurgedWalSequence, header.walSequence)
										acc.termAndVoteSegmentId = 0L
										acc.termAndVoteWalSequence = header.walSequence
										acc.snapshotSegmentId = 0L
										acc.snapshotWalSequence = header.walSequence
										acc.hasMetadata = false
										acc.currentTerm = PRE_INIT
										acc.encodedVotedFor = null
										acc.snapshotDescriptor = Maybe.empty
										acc.logBufferOffset = 1L
										acc.firstEmptyRecordIndex = 1L
										acc.records.clear()
										pos = frameEnd

									case FrameTypeStreamDelta =>
										applyStreamDelta(segId, bodyOffset, header, bodyBytes, config, recoveryStreams)
										pos = frameEnd

									case FrameTypeRelocatedAnchor =>
										applyRelocatedAnchor(segId, header, bodyBytes, config, recoveryStreams)
										pos = frameEnd

									case FrameTypeRelocatedRecord =>
										applyRelocatedRecord(segId, bodyOffset, header, bodyBytes, config, recoveryStreams)
										pos = frameEnd

									case other =>
										throw new WalCorruptionException(s"Unexpected WAL frameType $other in $segPath at $pos")
								}
							}
						}
				}
			}
		}

		SegmentScanOutcome(pos, sawSealed, sealedNextId, truncatedBytes)
	}

	private def getOrCreateAcc(map: util.HashMap[java.lang.Long, StreamRecoveryAcc], streamId: WalStreamId): StreamRecoveryAcc = {
		val key = java.lang.Long.valueOf(streamId.toLong)
		var acc = map.get(key)
		if acc eq null then {
			acc = new StreamRecoveryAcc(streamId)
			map.put(key, acc)
		}
		acc
	}

	private def applyStreamDelta(
		segId: Long,
		bodyOffset: Long,
		header: FrameHeader,
		bodyBytes: Array[Byte],
		config: WalConfig,
		recoveryStreams: util.HashMap[java.lang.Long, StreamRecoveryAcc]
	): Unit = {
		val acc = getOrCreateAcc(recoveryStreams, header.streamId)
		if header.walSequence > acc.latestWalSequence then acc.latestWalSequence = header.walSequence

		val reader = new WalBinaryReader(bodyBytes, 0, bodyBytes.length, header.codecVersion, IArray.empty, config.allocationLimits)
		val mask = reader.readByte()

		if (mask & MaskTermAndVote) != 0 then {
			acc.currentTerm = reader.readInt().asInstanceOf[Term]
			val hasVote = reader.readByte()
			if hasVote == 1 then {
				val voteLen = reader.readInt()
				acc.encodedVotedFor = reader.readBytes(voteLen)
				acc.votedForCodecVersion = header.codecVersion
			} else if hasVote == 0 then {
				acc.encodedVotedFor = null
			} else {
				throw new WalCorruptionException(s"Invalid hasVotedFor byte $hasVote in STREAM_DELTA")
			}
			acc.hasMetadata = true
			acc.termAndVoteSegmentId = segId
			acc.termAndVoteWalSequence = header.walSequence
		}

		if (mask & MaskLogReset) != 0 then {
			val snap = readSnapshotDescriptor(reader, header.codecVersion)
			acc.records.clear()
			acc.snapshotDescriptor = Maybe(snap)
			acc.logBufferOffset = snap.lastIncludedRecordIndex + 1L
			acc.firstEmptyRecordIndex = acc.logBufferOffset
			acc.hasMetadata = true
			acc.snapshotSegmentId = segId
			acc.snapshotWalSequence = header.walSequence
		}

		if (mask & MaskTruncatePrefix) != 0 then {
			val snap = readSnapshotDescriptor(reader, header.codecVersion)
			val newOffset = snap.lastIncludedRecordIndex + 1L
			var idx = acc.logBufferOffset
			while idx < newOffset && idx < acc.firstEmptyRecordIndex do {
				acc.records.remove(java.lang.Long.valueOf(idx))
				idx += 1L
			}
			acc.snapshotDescriptor = Maybe(snap)
			acc.logBufferOffset = newOffset
			if acc.firstEmptyRecordIndex < newOffset then acc.firstEmptyRecordIndex = newOffset
			acc.hasMetadata = true
			acc.snapshotSegmentId = segId
			acc.snapshotWalSequence = header.walSequence
		}

		if (mask & MaskTruncateSuffix) != 0 then {
			val fromIdx = reader.readLong()
			var idx = fromIdx
			while idx < acc.firstEmptyRecordIndex do {
				acc.records.remove(java.lang.Long.valueOf(idx))
				idx += 1L
			}
			if fromIdx < acc.firstEmptyRecordIndex then {
				acc.firstEmptyRecordIndex = math.max(acc.logBufferOffset, fromIdx)
			}
		}

		if (mask & MaskAppendRecords) != 0 then {
			val firstIdx = reader.readLong()
			val count = reader.validateCollectionLength(reader.readInt(), 4, "StreamDeltaRecords")
			var i = 0
			while i < count do {
				val recLen = reader.readInt()
				if recLen < 5 || recLen > reader.remainingContentBytes then {
					throw new WalCorruptionException(s"Invalid record byte length $recLen in STREAM_DELTA")
				}
				val recRelOffset = reader.position
				val recTerm = peekRecordTerm(bodyBytes, recRelOffset, recLen)
				val recIndex = firstIdx + i
				acc.records.put(
					java.lang.Long.valueOf(recIndex),
					new RecoveredRecordMeta(segId, bodyOffset + recRelOffset.toLong, recLen, header.walSequence, header.codecVersion, recTerm)
				)
				reader.skipBytes(recLen)
				i += 1
			}
			val newEnd = firstIdx + count
			if newEnd > acc.firstEmptyRecordIndex then acc.firstEmptyRecordIndex = newEnd
		}

		reader.requireFullyConsumed()
	}

	private def applyRelocatedAnchor(
		segId: Long,
		header: FrameHeader,
		bodyBytes: Array[Byte],
		config: WalConfig,
		recoveryStreams: util.HashMap[java.lang.Long, StreamRecoveryAcc]
	): Unit = {
		val acc = getOrCreateAcc(recoveryStreams, header.streamId)
		if header.walSequence > acc.latestWalSequence then acc.latestWalSequence = header.walSequence
		if header.walSequence > acc.lastPurgedWalSequence then {
			val reader = new WalBinaryReader(bodyBytes, 0, bodyBytes.length, header.codecVersion, IArray.empty, config.allocationLimits)
			val term = reader.readInt().asInstanceOf[Term]
			val hasVote = reader.readByte()
			val voteBytes: Array[Byte] | Null = if hasVote == 1 then {
				val voteLen = reader.readInt()
				reader.readBytes(voteLen)
			} else if hasVote == 0 then null
			else throw new WalCorruptionException(s"Invalid hasVotedFor byte $hasVote in RELOCATED_ANCHOR")
			val hasSnap = reader.readByte()
			val maybeSnap: Maybe[RawSnapshotDescriptor] = if hasSnap == 1 then {
				val snapCodecVer = ProtocolVersion(reader.readShort().toInt & 0xffff)
				Maybe(readSnapshotDescriptor(reader, snapCodecVer))
			} else if hasSnap == 0 then Maybe.empty
			else throw new WalCorruptionException(s"Invalid hasSnapshot byte $hasSnap in RELOCATED_ANCHOR")
			reader.requireFullyConsumed()

			// Restore or repoint term/vote if this relocated anchor is at least as recent as the current term/vote watermark.
			if acc.termAndVoteWalSequence <= header.walSequence then {
				if acc.termAndVoteWalSequence < header.walSequence then {
					acc.currentTerm = term
					acc.encodedVotedFor = voteBytes
					acc.votedForCodecVersion = header.codecVersion
					acc.hasMetadata = true
				}
				acc.termAndVoteSegmentId = segId
				acc.termAndVoteWalSequence = header.walSequence
			}
			// Restore or repoint snapshot if present and at least as recent as the current snapshot watermark.
			if maybeSnap.isDefined && acc.snapshotWalSequence <= header.walSequence then {
				if acc.snapshotWalSequence < header.walSequence then {
					acc.snapshotDescriptor = maybeSnap
					acc.hasMetadata = true
					val snapOffset = maybeSnap.get.lastIncludedRecordIndex + 1L
					if acc.logBufferOffset < snapOffset then acc.logBufferOffset = snapOffset
					if acc.firstEmptyRecordIndex < snapOffset then acc.firstEmptyRecordIndex = snapOffset
				}
				acc.snapshotSegmentId = segId
				acc.snapshotWalSequence = header.walSequence
			}
		}
	}

	private def applyRelocatedRecord(
		segId: Long,
		bodyOffset: Long,
		header: FrameHeader,
		bodyBytes: Array[Byte],
		config: WalConfig,
		recoveryStreams: util.HashMap[java.lang.Long, StreamRecoveryAcc]
	): Unit = {
		val acc = getOrCreateAcc(recoveryStreams, header.streamId)
		if header.walSequence > acc.latestWalSequence then acc.latestWalSequence = header.walSequence
		if header.walSequence > acc.lastPurgedWalSequence then {
			val reader = new WalBinaryReader(bodyBytes, 0, bodyBytes.length, header.codecVersion, IArray.empty, config.allocationLimits)
			val recIndex = reader.readLong()
			val recLen = reader.readInt()
			if recLen < 5 || recLen != reader.remainingContentBytes then {
				throw new WalCorruptionException(s"Invalid RELOCATED_RECORD byteLength $recLen (remaining ${reader.remainingContentBytes})")
			}
			val recRelOffset = reader.position
			val recTerm = peekRecordTerm(bodyBytes, recRelOffset, recLen)
			val key = java.lang.Long.valueOf(recIndex)
			val existing = acc.records.get(key)
			if (existing eq null) && recIndex >= acc.logBufferOffset then {
				// Restore record whose original segment was already reclaimed.
				acc.records.put(key, new RecoveredRecordMeta(segId, bodyOffset + recRelOffset.toLong, recLen, header.walSequence, header.codecVersion, recTerm))
				if recIndex + 1L > acc.firstEmptyRecordIndex then acc.firstEmptyRecordIndex = recIndex + 1L
			} else if (existing ne null) && existing.walSequence == header.walSequence then {
				// Update record pointer to the newer relocated segment so the old segment can be unpinned cleanly.
				acc.records.put(key, new RecoveredRecordMeta(segId, bodyOffset + recRelOffset.toLong, recLen, header.walSequence, header.codecVersion, recTerm))
			}
		}
	}

	/** Returns `true` if `path` is an uninitialized orphan rollover tail segment (`< 32` bytes or all-zero 32-byte header). */
	private def isUninitializedOrphanTail(path: Path, crc32c: CRC32C): Boolean = {
		val ch = FileChannel.open(path, StandardOpenOption.READ)
		try {
			val sz = ch.size()
			if sz < SegmentHeaderSize.toLong then true
			else {
				val hdr = ByteBuffer.allocate(SegmentHeaderSize)
				readFullyAt(ch, hdr, 0L)
				hdr.flip()
				isAllZeros(hdr, 0, SegmentHeaderSize)
			}
		} finally ch.close()
	}

	private def zeroFillTail(ch: FileChannel, startOffset: Long, endOffset: Long): Unit = {
		val chunkSize = math.min(64 * 1024L, endOffset - startOffset).toInt
		if chunkSize > 0 then {
			val zeros = ByteBuffer.allocateDirect(chunkSize)
			var pos = startOffset
			while pos < endOffset do {
				zeros.clear()
				val rem = endOffset - pos
				if rem < chunkSize.toLong then zeros.limit(rem.toInt)
				writeFullyAt(ch, zeros, pos)
				pos += (if rem < chunkSize.toLong then rem else chunkSize.toLong)
			}
		}
	}

	private def readFullyAt(ch: FileChannel, buf: ByteBuffer, fileOffset: Long): Unit = {
		var pos = fileOffset
		while buf.hasRemaining do {
			val n = ch.read(buf, pos)
			if n < 0 then throw new IOException(s"Unexpected EOF at offset $pos")
			pos += n
		}
	}

	private def writeFullyAt(ch: FileChannel, buf: ByteBuffer, fileOffset: Long): Unit = {
		var pos = fileOffset
		while buf.hasRemaining do {
			val n = ch.write(buf, pos)
			if n <= 0 then throw new IOException(s"FileChannel.write made zero progress at offset $pos")
			pos += n
		}
	}
}
