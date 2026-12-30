package readren.consensus.persistence.nio2.engine

import readren.consensus.persistence.nio2.*
import readren.serialization.ProtocolVersion

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.zip.CRC32C
import scala.util.control.NonFatal

/** Writer-thread-confined physical WAL segment appender encapsulating the active segment [[FileChannel]], durable file-size watermark (`i_size`), reusable direct and scratch buffers, masked `CRC32C` frame encoding, durability barriers, and segment rollover.
 * @param config WAL segment sizing, buffer, pre-allocation, and I/O hook configuration.
 * @param recovery startup recovery state initializing the active segment channel, offset, durable physical size, and pre-allocation mode.
 * @param supportsWalDirectoryFsync `true` when the host filesystem permits opening [[WalConfig.walDirectory]] for parent-directory `fsync`.
 * @param catalog writer-thread durable index catalog updated on segment rollover and commit.
 * @param staging reusable batch commit staging coordinator flushed after every [[FileChannel.force]].
 * @param metrics observability counters incremented on `force` and rollover.
 * @param relocator rollover relocation coordinator notified whenever a segment is sealed. */
private[engine] final class ActiveSegmentAppender(
	config: WalConfig,
	recovery: WalRecoveryResult,
	supportsWalDirectoryFsync: Boolean,
	catalog: WalIndexCatalog,
	staging: GroupCommitStaging,
	metrics: WalEngineMetrics,
	relocator: RolloverRelocator
) {
	import WalBinaryFormat.*

	/** Random non-zero identifier written into every WAL segment header created by this engine instance to detect cross-directory segment mixing on recovery. */
	private val walInstanceId: Long = recovery.walInstanceId

	// Active WAL tail segment state (owned exclusively by the WAL writer thread).
	private var activeSegmentId: Long = recovery.activeSegmentId
	@volatile private var _publishedActiveSegmentId: Long = recovery.activeSegmentId
	private var activeChannel: FileChannel = recovery.activeSegmentChannel
	private var activeWriteOffset: Long = recovery.activeSegmentWriteOffset
	private var activeDurableFileSize: Long = recovery.activeSegmentDurableFileSize
	private var activePreallocated: Boolean = recovery.activeSegmentPreallocated

	/** Returns the identifier of the currently active tail WAL segment published for lock-free cross-thread reads. */
	def currentActiveSegmentId: Long = _publishedActiveSegmentId

	// Reusable writer-thread buffers and checksum state (zero steady-state allocation).
	private val writeBuffer: ByteBuffer = ByteBuffer.allocateDirect(config.writeBufferCapacity)
	private val streamTransferBuffer: ByteBuffer = ByteBuffer.allocateDirect(config.streamTransferBufferCapacity)
	private val scratchHeaderBuffer: ByteBuffer = ByteBuffer.allocate(FrameHeaderSize)
	private val scratchTrailerBuffer: ByteBuffer = ByteBuffer.allocate(FrameTrailerSize)
	private val scratchMetadataBuffer: ByteBuffer = ByteBuffer.allocate(12)
	private val headerCrc32c: CRC32C = new CRC32C()
	private val bodyCrc32c: CRC32C = new CRC32C()
	private val scratchStructWriter: WalBinaryWriter = new WalBinaryWriter(config.codecVersion, 1024)

	// Per-batch streaming write state reset by beginWriteGroup() and forceAndCommitCurrentSegment().
	private var bufferBaseFileOffset: Long = activeWriteOffset
	private var wroteAnyBytes: Boolean = false
	private var grewPastDurableFileSize: Boolean = false

	/** Resets per-batch write-buffer tracking before encoding a new group-commit batch. */
	def beginWriteGroup(): Unit = {
		writeBuffer.clear()
		bufferBaseFileOffset = activeWriteOffset
		wroteAnyBytes = false
		grewPastDurableFileSize = false
	}

	/** Computes the exact serialized body length in bytes of the `STREAM_DELTA` frame for `save` prior to writing any bytes to [[activeChannel]].
	 * @param save the [[WalSaveSubmission]] to measure.
	 * @return exact `STREAM_DELTA` body byte count (excluding the 28-byte frame header and 4-byte CRC trailer). */
	def computeStreamDeltaBodySize(save: WalSaveSubmission): Long = {
		var total = 1L // mutationMask
		val mask = save.mutationMask
		if (mask & MaskTermAndVote) != 0 then {
			total += 4L + 1L
			if save.hasVotedFor then total += 4L + save.encodedVotedFor.nn.length.toLong
		}
		if (mask & MaskLogReset) != 0 then {
			total += encodedSnapshotDescriptorSize(save.snapshotDescriptor.get).toLong
		}
		if (mask & MaskTruncatePrefix) != 0 then {
			total += encodedSnapshotDescriptorSize(save.snapshotDescriptor.get).toLong
		}
		if (mask & MaskTruncateSuffix) != 0 then {
			total += 8L
		}
		if (mask & MaskAppendRecords) != 0 then {
			total += 8L + 4L
			var i = 0
			while i < save.appendedRecordCount do {
				total += 4L + save.appendedRecordAt(i).totalByteLength
				i += 1
			}
		}
		total
	}

	/** Encodes and streams one `STREAM_DELTA` frame into the active WAL segment (rolling over first if needed) and stages its [[PendingSaveCommit]] in [[staging]].
	 * @param save validated [[WalSaveSubmission]] whose body size is within [[WalConfig.maxFrameBodyBytes]].
	 * @param bodyLength exact pre-computed body byte length. */
	def appendStreamDelta(save: WalSaveSubmission, bodyLength: Int): Unit = {
		val totalFrameSize = FrameHeaderSize.toLong + bodyLength.toLong + FrameTrailerSize.toLong
		rolloverSegmentIfNeeded(totalFrameSize)

		val entry = catalog.getOrCreateStreamEntry(save.streamId)
		val walSeq = entry.nextWalSequence()
		val currentSegId = activeSegmentId
		val currentHandle = catalog.getSegmentHandle(currentSegId)
		val frameStartOffset = beginFrame(FrameTypeStreamDelta, save.codecVersion, bodyLength, save.streamId, walSeq)

		// Encode structural STREAM_DELTA prefix fields into scratchStructWriter.
		scratchStructWriter.reset(save.codecVersion)
		scratchStructWriter.putRawByte(save.mutationMask)
		if (save.mutationMask & MaskTermAndVote) != 0 then {
			scratchStructWriter.putRawInt(save.currentTerm)
			if save.hasVotedFor then {
				val voteBytes = save.encodedVotedFor.nn
				scratchStructWriter.putRawByte(1.toByte)
				scratchStructWriter.putRawInt(voteBytes.length)
				scratchStructWriter.putRawBytes(voteBytes, 0, voteBytes.length)
			} else {
				scratchStructWriter.putRawByte(0.toByte)
			}
		}
		if (save.mutationMask & MaskLogReset) != 0 then {
			writeSnapshotDescriptor(scratchStructWriter, save.snapshotDescriptor.get)
		}
		if (save.mutationMask & MaskTruncatePrefix) != 0 then {
			writeSnapshotDescriptor(scratchStructWriter, save.snapshotDescriptor.get)
		}
		if (save.mutationMask & MaskTruncateSuffix) != 0 then {
			scratchStructWriter.putRawLong(save.truncateSuffixFrom)
		}
		if (save.mutationMask & MaskAppendRecords) != 0 then {
			scratchStructWriter.putRawLong(save.firstAppendedIndex)
			scratchStructWriter.putRawInt(save.appendedRecordCount)
		}
		appendBytesToStream(scratchStructWriter.rawArray, 0, scratchStructWriter.position, updateBodyCrc = true)
		var cursorFileOffset = frameStartOffset + FrameHeaderSize.toLong + scratchStructWriter.position.toLong

		// Stream appended records (recording exact on-disk record and embedded ByteSource offsets).
		val recCount = if (save.mutationMask & MaskAppendRecords) != 0 then save.appendedRecordCount else 0
		var recOffsets: Array[Long] | Null = null
		var recLengths: Array[Int] | Null = null
		var sliceOffsets: Array[Array[Long]] | Null = null
		var sliceLengths: Array[Array[Long]] | Null = null
		if recCount > 0 then {
			recOffsets = new Array[Long](recCount)
			recLengths = new Array[Int](recCount)
			var r = 0
			while r < recCount do {
				val enc = save.appendedRecordAt(r)
				val recTotalLen = enc.totalByteLength.toInt
				scratchMetadataBuffer.clear()
				scratchMetadataBuffer.putInt(recTotalLen)
				scratchMetadataBuffer.flip()
				appendByteBufferToStream(scratchMetadataBuffer, updateBodyCrc = true)
				cursorFileOffset += 4L

				recOffsets.nn(r) = cursorFileOffset
				recLengths.nn(r) = recTotalLen

				appendBytesToStream(enc.prefixBytes, 0, enc.prefixLength, updateBodyCrc = true)
				cursorFileOffset += enc.prefixLength.toLong

				val sources = enc.embeddedByteSources
				if sources.nonEmpty then {
					if sliceOffsets eq null then {
						sliceOffsets = new Array[Array[Long]](recCount)
						sliceLengths = new Array[Array[Long]](recCount)
					}
					val perRecOffs = new Array[Long](sources.length)
					val perRecLens = new Array[Long](sources.length)
					var s = 0
					while s < sources.length do {
						val src = sources(s)
						val srcSize = src.size
						scratchMetadataBuffer.clear()
						scratchMetadataBuffer.putLong(srcSize)
						scratchMetadataBuffer.flip()
						appendByteBufferToStream(scratchMetadataBuffer, updateBodyCrc = true)
						cursorFileOffset += 8L

						perRecOffs(s) = cursorFileOffset
						perRecLens(s) = srcSize

						// Stream ByteSource payload through reusable direct streamTransferBuffer into writeBuffer/channel.
						val srcCh = src.openChannel()
						try {
							var copied = 0L
							while copied < srcSize do {
								streamTransferBuffer.clear()
								val rem = srcSize - copied
								if rem < streamTransferBuffer.capacity().toLong then streamTransferBuffer.limit(rem.toInt)
								val n = srcCh.read(streamTransferBuffer)
								if n < 0 then {
									throw new IOException(s"Embedded ByteSource reached premature EOF at $copied/$srcSize bytes")
								}
								if n > 0 then {
									streamTransferBuffer.flip()
									appendByteBufferToStream(streamTransferBuffer, updateBodyCrc = true)
									copied += n
								}
							}
						} finally {
							srcCh.close()
						}
						cursorFileOffset += srcSize
						s += 1
					}
					sliceOffsets.nn(r) = perRecOffs
					sliceLengths.nn(r) = perRecLens
				}
				r += 1
			}
		}

		assert(cursorFileOffset == frameStartOffset + FrameHeaderSize.toLong + bodyLength.toLong, s"WAL frame body length mismatch: wrote ${cursorFileOffset - frameStartOffset - FrameHeaderSize}, expected $bodyLength")
		finishFrame(frameStartOffset, totalFrameSize)

		staging.stageSave(
			new PendingSaveCommit(
				submission = save,
				entry = entry,
				walSequence = walSeq,
				segmentId = currentSegId,
				segmentHandle = currentHandle,
				recordFileOffsets = recOffsets,
				recordByteLengths = recLengths,
				embeddedSliceOffsets = sliceOffsets,
				embeddedSliceLengths = sliceLengths
			)
		)
	}

	/** Encodes and streams one `STREAM_PURGED` tombstone frame into the active WAL segment (rolling over first if needed) and stages its [[PendingPurgeCommit]].
	 * @param purge the [[WalPurgeSubmission]] to persist. */
	def appendStreamPurged(purge: WalPurgeSubmission): Unit = {
		val totalFrameSize = FrameHeaderSize.toLong + FrameTrailerSize.toLong
		rolloverSegmentIfNeeded(totalFrameSize)
		val entry = catalog.getOrCreateStreamEntry(purge.streamId)
		val walSeq = entry.nextWalSequence()
		val frameStartOffset = beginFrame(FrameTypeStreamPurged, ProtocolVersion(0), 0, purge.streamId, walSeq)
		finishFrame(frameStartOffset, totalFrameSize)
		staging.stagePurge(new PendingPurgeCommit(purge, entry, walSeq))
	}

	/** Atomically re-verifies every candidate metadata anchor and raw record in `relocation` against [[catalog]], writes surviving `RELOCATED_ANCHOR` and `RELOCATED_RECORD` frames into the active segment, and stages their commits.
	 * @param relocation the [[WalRelocationSubmission]] to evaluate and emit. */
	def appendRelocation(relocation: WalRelocationSubmission): Unit = {
		var a = 0
		while a < relocation.anchorStreamIds.length do {
			val sid = relocation.anchorStreamIds(a)
			val entry = catalog.getStreamEntryOrNull(sid)
			if (entry ne null) && entry.hasMetadata && (entry.termAndVoteSegmentId == relocation.sourceSegmentId || entry.snapshotSegmentId == relocation.sourceSegmentId) then {
				scratchStructWriter.reset(entry.votedForCodecVersion)
				scratchStructWriter.putRawInt(entry.currentTerm)
				if entry.encodedVotedFor ne null then {
					val vb = entry.encodedVotedFor.nn
					scratchStructWriter.putRawByte(1.toByte)
					scratchStructWriter.putRawInt(vb.length)
					scratchStructWriter.putRawBytes(vb, 0, vb.length)
				} else {
					scratchStructWriter.putRawByte(0.toByte)
				}
				if entry.snapshotDescriptor.isDefined then {
					val desc = entry.snapshotDescriptor.get
					scratchStructWriter.putRawByte(1.toByte)
					scratchStructWriter.putRawByte((desc.codecVersion.identifier >>> 8).toByte)
					scratchStructWriter.putRawByte((desc.codecVersion.identifier & 0xff).toByte)
					writeSnapshotDescriptor(scratchStructWriter, desc)
				} else {
					scratchStructWriter.putRawByte(0.toByte)
				}
				val bodyLen = scratchStructWriter.position
				val totalFrameSize = FrameHeaderSize.toLong + bodyLen.toLong + FrameTrailerSize.toLong
				rolloverSegmentIfNeeded(totalFrameSize)

				val anchorWalSeq = math.max(entry.termAndVoteWalSequence, entry.snapshotWalSequence)
				val frameStart = beginFrame(FrameTypeRelocatedAnchor, entry.votedForCodecVersion, bodyLen, entry.streamId, anchorWalSeq)
				appendBytesToStream(scratchStructWriter.rawArray, 0, bodyLen, updateBodyCrc = true)
				finishFrame(frameStart, totalFrameSize)

				val tvBytes = catalog.estimateTermAndVoteBytes(entry)
				val snapBytes = catalog.estimateSnapshotBytes(entry)
				staging.stageRelocatedAnchor(new PendingRelocatedAnchorCommit(entry, relocation.sourceSegmentId, activeSegmentId, anchorWalSeq, tvBytes, snapBytes))
			}
			a += 1
		}

		var r = 0
		while r < relocation.records.length do {
			val cand = relocation.records(r)
			val entry = catalog.getStreamEntryOrNull(cand.streamId)
			if (entry ne null) && entry.matchesLiveRecordLocation(cand.recordIndex, relocation.sourceSegmentId, cand.sourceFileOffset, cand.originWalSequence) then {
				val bodyLen = 8 + 4 + cand.rawBytes.length
				val totalFrameSize = FrameHeaderSize.toLong + bodyLen.toLong + FrameTrailerSize.toLong
				rolloverSegmentIfNeeded(totalFrameSize)

				val frameStart = beginFrame(FrameTypeRelocatedRecord, cand.codecVersion, bodyLen, cand.streamId, cand.originWalSequence)
				scratchMetadataBuffer.clear()
				scratchMetadataBuffer.putLong(cand.recordIndex)
				scratchMetadataBuffer.putInt(cand.rawBytes.length)
				scratchMetadataBuffer.flip()
				appendByteBufferToStream(scratchMetadataBuffer, updateBodyCrc = true)
				val newRecordFileOffset = frameStart + FrameHeaderSize.toLong + 12L
				appendBytesToStream(cand.rawBytes, 0, cand.rawBytes.length, updateBodyCrc = true)
				finishFrame(frameStart, totalFrameSize)

				staging.stageRelocatedRecord(
					new PendingRelocatedRecordCommit(entry, cand.recordIndex, relocation.sourceSegmentId, cand.sourceFileOffset, cand.originWalSequence, activeSegmentId, newRecordFileOffset, cand.rawBytes.length)
				)
			}
			r += 1
		}
		staging.stageCompletedRelocation(relocation)
	}

	/** Flushes all buffered bytes in [[writeBuffer]], executes the [[FileChannel.force]] durability barrier (switching to `force(true)` when non-preallocated or growing past [[activeDurableFileSize]]), advances [[activeDurableFileSize]], and commits all staged updates in [[staging]]. */
	def forceAndCommitCurrentSegment(): Unit = {
		flushWriteBufferToChannel()
		if wroteAnyBytes then {
			config.ioHooks.beforeWalForce(activeSegmentId, activeWriteOffset)
			val forceMeta = !activePreallocated || grewPastDurableFileSize
			activeChannel.force(forceMeta)
			if activeWriteOffset > activeDurableFileSize then activeDurableFileSize = activeWriteOffset
			metrics.recordFsync(forceMeta)
			config.ioHooks.afterWalForce(activeSegmentId, activeWriteOffset)
			staging.commitStaged(catalog, metrics)
			wroteAnyBytes = false
			grewPastDurableFileSize = false
		}
	}

	/** Closes [[activeChannel]] quietly during WAL writer shutdown. */
	def closeActiveChannel(): Unit = {
		try activeChannel.close() catch { case NonFatal(_) => () }
	}

	/** Encodes a 28-byte WAL frame header into [[scratchHeaderBuffer]], resets [[bodyCrc32c]] over header bytes `[0, 24)`, streams the header into [[writeBuffer]], and returns the frame's starting file offset. */
	private def beginFrame(
		frameType: Byte,
		codecVersion: ProtocolVersion,
		bodyLength: Int,
		streamId: WalStreamId,
		walSequence: Long
	): Long = {
		val frameStartOffset = activeWriteOffset
		putFrameHeader(scratchHeaderBuffer, 0, frameType, codecVersion, bodyLength, streamId, walSequence, headerCrc32c)
		scratchHeaderBuffer.limit(FrameHeaderSize).position(0)
		bodyCrc32c.reset()
		bodyCrc32c.update(scratchHeaderBuffer.array(), 0, FrameHeaderCrcPrefixSize)
		appendByteBufferToStream(scratchHeaderBuffer, updateBodyCrc = false)
		frameStartOffset
	}

	/** Appends the 4-byte masked `bodyCrc32c` trailer via [[scratchTrailerBuffer]], advances [[activeWriteOffset]], and marks [[wroteAnyBytes]]. */
	private def finishFrame(frameStartOffset: Long, totalFrameSize: Long): Unit = {
		val trailerCrc = maskCrc32c(bodyCrc32c.getValue.toInt)
		scratchTrailerBuffer.clear()
		scratchTrailerBuffer.putInt(trailerCrc)
		scratchTrailerBuffer.flip()
		appendByteBufferToStream(scratchTrailerBuffer, updateBodyCrc = false)
		activeWriteOffset = frameStartOffset + totalFrameSize
		wroteAnyBytes = true
	}

	/** Seals the active segment and opens the next segment whenever the active segment already contains at least one frame and adding `incomingFrameTotalBytes` plus the `SEGMENT_SEALED` sentinel would exceed [[WalConfig.targetSegmentSize]]. */
	private def rolloverSegmentIfNeeded(incomingFrameTotalBytes: Long): Unit = {
		val sealSize = FrameHeaderSize.toLong + 8L + FrameTrailerSize.toLong
		if activeWriteOffset > SegmentHeaderSize.toLong && activeWriteOffset + incomingFrameTotalBytes + sealSize > config.targetSegmentSize then {
			val nextSegmentId = activeSegmentId + 1L
			val sealOffset = beginFrame(FrameTypeSegmentSealed, ProtocolVersion(0), 8, WalStreamId.Default, 0L)
			scratchMetadataBuffer.clear()
			scratchMetadataBuffer.putLong(nextSegmentId)
			scratchMetadataBuffer.flip()
			appendByteBufferToStream(scratchMetadataBuffer, updateBodyCrc = true)
			finishFrame(sealOffset, sealSize)

			// Commit every earlier frame already staged in this segment before sealing and rotating to nextSegmentId.
			forceAndCommitCurrentSegment()

			val sealedSegmentId = activeSegmentId
			val sealedFinalBytes = activeWriteOffset
			activeChannel.close()

			config.ioHooks.beforeSegmentRollover(nextSegmentId)
			val (newCh, newPath) = WalRecoveryScanner.createAndInitializeSegment(config, nextSegmentId, walInstanceId, headerCrc32c, supportsWalDirectoryFsync)
			catalog.registerActiveSegment(nextSegmentId, newPath, config.blockingIoExecutor)

			activeSegmentId = nextSegmentId
			_publishedActiveSegmentId = nextSegmentId
			activeChannel = newCh
			activeWriteOffset = SegmentHeaderSize.toLong
			activeDurableFileSize = newCh.size()
			activePreallocated = config.preallocateSegments
			bufferBaseFileOffset = SegmentHeaderSize.toLong
			metrics.recordRollover()

			catalog.markSegmentSealed(sealedSegmentId, sealedFinalBytes)
			relocator.maybeScheduleOnRollover(activeSegmentId)
		}
	}

	private def flushWriteBufferToChannel(): Unit = {
		if writeBuffer.position() > 0 then {
			writeBuffer.flip()
			val byteCount = writeBuffer.remaining()
			config.ioHooks.beforeWalWrite(activeSegmentId, bufferBaseFileOffset, byteCount)
			var pos = bufferBaseFileOffset
			while writeBuffer.hasRemaining do {
				val n = activeChannel.write(writeBuffer, pos)
				if n <= 0 then throw new IOException(s"FileChannel.write made zero progress on segment $activeSegmentId at offset $pos")
				pos += n
			}
			bufferBaseFileOffset = pos
			writeBuffer.clear()
			if pos > activeDurableFileSize then grewPastDurableFileSize = true
		}
	}

	private def appendBytesToStream(src: Array[Byte], offset: Int, length: Int, updateBodyCrc: Boolean): Unit = {
		if updateBodyCrc && length > 0 then bodyCrc32c.update(src, offset, length)
		var rem = length
		var srcPos = offset
		while rem > 0 do {
			if writeBuffer.remaining() == 0 then flushWriteBufferToChannel()
			val chunk = math.min(rem, writeBuffer.remaining())
			writeBuffer.put(src, srcPos, chunk)
			srcPos += chunk
			rem -= chunk
		}
	}

	private def appendByteBufferToStream(src: ByteBuffer, updateBodyCrc: Boolean): Unit = {
		if updateBodyCrc && src.hasRemaining then {
			val savedPos = src.position()
			bodyCrc32c.update(src)
			src.position(savedPos)
		}
		while src.hasRemaining do {
			if writeBuffer.remaining() == 0 then flushWriteBufferToChannel()
			val chunk = math.min(src.remaining(), writeBuffer.remaining())
			val origLimit = src.limit()
			src.limit(src.position() + chunk)
			writeBuffer.put(src)
			src.limit(origLimit)
		}
	}
}
