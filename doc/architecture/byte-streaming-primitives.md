---
type: "Concept"
title: "Byte Streaming Primitives (ByteSource & ByteSink)"
description: "Capabilities, operational models, lifecycle state machines, and concurrency contracts of the transport-agnostic ByteSource and ByteSink primitives in common."
tags: ["common", "primitives", "byte-source", "byte-sink", "streaming", "io"]
timestamp: "2026-12-02T17:00:00Z"
---

# Byte Streaming Primitives: `ByteSource` & `ByteSink`

The `readren.common` module provides foundational, transport-agnostic abstractions for handling finite sequences of binary data: [`ByteSource`](../common/src/main/scala/ByteSource.scala) (an immutable, repeatable supplier of sequential byte streams) and [`ByteSink`](../common/src/main/scala/ByteSink.scala) (a single-use, write-only staged accumulator that transitions into a [`ByteSource`](../common/src/main/scala/ByteSource.scala)). See [Common Primitive Wrappers](common-primitives.md) for lightweight value wrappers ([`Maybe`](../common/src/main/scala/Maybe.scala) and [`Trial`](../common/src/main/scala/Trial.scala)), and [Cluster Binary Serialization](cluster-serialization.md) for network framing integration.

---

## 1. Architectural Motivation & Transport Agnosticism

Traditional JVM streaming primitives—such as `java.io.InputStream` and `java.nio.channels.ReadableByteChannel`—are single-use, cursor-advancing streams: consuming bytes advances an internal pointer destructively, precluding concurrent reads or replayability without intermediate heap buffering. Furthermore, tightly coupling binary payloads to network packet frames or circular direct-buffer rings forces higher-level components to manage socket backpressure and buffer exhaustion.

`ByteSource` and `ByteSink` decouple the representation of bulk binary data from network transports, physical storage engines, and actor thread pools:
- **Decoupled Representation:** A `ByteSource` represents binary content independently of where it resides (in a direct `ByteBuffer`, on disk, or in memory-mapped files).
- **Transport Agnosticism:** Core consensus, persistence SPIs, and business logic interact exclusively with `ByteSource` and `ByteSink`. Network serializers, socket transmitters, and file writers consume or produce these abstractions without leaking channel-specific mechanics into domain models.

---

## 2. `ByteSource`: Capabilities & Operational Invariants

A `ByteSource` represents an immutable, repeatable supplier of sequential bytes with a known bounded extent.

- **Bounded Extent & Immutable Exact Size Invariant:** Every `ByteSource` has an immutable, queryable exact byte length (`val size: Long`). It does not model infinite, continuous, or unknown-length streams. `FileByteSource` receives the exact `size: Long` at construction (validating non-negativity, with `FileByteSource.fromPath` deriving it from file metadata) so `size` is available without extra I/O on construction or reads.
- **Multi-Session Repeatable Extraction Invariant:** Reading bytes from a `ByteSource` is strictly non-destructive. Invoking `openAsyncReader()` or `openChannel()` produces a fresh, independent reading session positioned at offset 0. Multiple reading sessions can execute concurrently or sequentially over the same `ByteSource` instance without shared cursor mutations, data races, or cursor degradation.
- **Dual Modality (Push vs Pull) Invariant:** `ByteSource` provides two symmetrical extraction models:
  - *Asynchronous Push (`openAsyncReader()`):* Non-blocking sequential reading via `ByteSource.AsyncReader` using standard Java NIO.2 `CompletionHandler` callbacks, optimized for event-driven, non-blocking execution pipelines.
  - *Synchronous Pull (`openChannel()`):* Standard blocking channel reads via `java.nio.channels.ReadableByteChannel`, enabling seamless integration with conventional stream decoders and legacy I/O pipelines while keeping backing file lifecycle refcounted.
- **Zero-Copy Bulk Transfer Invariant:** `ByteSource` exposes `transferTo(target: WritableByteChannel): Long`. When backed by persistent file channels (`FileByteSource`), implementations acquire an internal refcounted handle and leverage kernel-level zero-copy primitives (`FileChannel.transferTo` via OS `sendfile`) to stream data directly into target channels without copying bytes through JVM heap or user-space memory.
- **Deterministic, Idempotent, Thread-Safe Non-Blocking Lifecycle Invariant:** `ByteSource` extends `java.lang.AutoCloseable`. Implementations of `ByteSource.close()` must be strictly idempotent (repeated invocations are safe no-ops), thread-safe (safe to invoke concurrently or from arbitrary threads), and non-blocking (offloading filesystem unlinks or blocking teardown onto an off-sequencer executor), and every `ByteSink.Allocator` must project `ByteSource` instances that uphold this contract. Opening an asynchronous reader (`openAsyncReader()`) is pure and lazy: it performs no filesystem syscalls on the calling thread and dispatches the underlying `FileChannel` open and reads strictly onto `blockingIoExecutor` via `BlockingIoExecutor.executeStrictly` upon the first `read(...)` invocation (always reporting asynchronous `PENDING` completions on that executor rather than invoking `CompletionHandler` inline, and rolling back state and propagating submission rejections synchronously without silent executor fallback). Closing the root `ByteSource`, closing an individual `AsyncReader` or `ReadableByteChannel` session, and GC `Cleaner` callbacks execute asynchronously via `BlockingIoExecutor.executeAlways`, preferring `blockingIoExecutor` and falling back to `BlockingIoExecutor.Default` if rejected so filesystem unlinks never run synchronously on caller threads or race against open readers or channels on platforms with mandatory file locks (such as Windows `AccessDeniedException`): a unified atomic lifecycle coordinator tracks pending close state, pre-flush disarm state, and active handle counts across `AsyncReader` sessions, `openChannel(): ReadableByteChannel`, and `transferTo`, deferring `Files.deleteIfExists` until the final active handle is released (while still allowing immediate `Cleaner` disarm with zero syscalls when discarded prior to file creation). Closing an individual `AsyncReader` or `ReadableByteChannel` session decrements the parent's active-handle count without invalidating other concurrent reader sessions.
- **Chunked In-Memory Representation (`ChunkedBufferByteSource`):** In addition to single-buffer (`BufferByteSource`) and file-backed (`FileByteSource`) implementations, `ChunkedBufferByteSource` wraps an immutable sequence of read-only or flipped `ByteBuffer` chunks (`IArray[ByteBuffer]`) with immutable 64-bit `size: Long` accounting. It supports multi-session extraction by duplicating chunk cursors per session without copying payload bytes or hitting the 2 GiB single-`ByteBuffer` addressing ceiling.

---

## 3. `ByteSource.AsyncReader`: Concurrency & Single-Flight Contract

`ByteSource.AsyncReader` represents an active, sequential asynchronous reading session over a `ByteSource`.

- **Single-Flight Invariant:** At most one asynchronous `read` operation may be pending per `AsyncReader` instance at any point in time. Invoking `read(...)` while a prior `read(...)` is in progress is strictly prohibited and results in undefined behavior or channel faults.
- **Cross-Thread Serialized Continuity Invariant:** Successive non-overlapping `read` invocations do not require single-thread caller affinity. Under the Java Memory Model (JLS §17.4.5), NIO.2 completion hand-offs through thread pools establish a happens-before relationship between the completion of read $N$ (including internal offset advances) and the initiation of read $N+1$. Therefore, successive reads may safely be triggered from arbitrary thread pool workers (such as from within completion handler callbacks) without requiring `AtomicLong` or internal synchronization locks.
- **Synchronous Return vs. Inline Callback Invariant:** Implementations of `AsyncReader.read` must never invoke `CompletionHandler` inline before returning `PENDING`: synchronous completions are reported via the `Int` return value, synchronous entry-time failures (such as `ClosedChannelException` on a closed reader) throw directly without invoking `CompletionHandler`, and only post-`PENDING` continuations notify `CompletionHandler`. Callers without an iterative trampoline rely on this separation to prevent unbounded stack recursion and inverted callback ordering.

---

## 4. `ByteSink`: Staged Ingestion & Lifecycle State Machine

A `ByteSink` is a single-use, write-only staged accumulator that ingests bytes asynchronously and transitions into an immutable `ByteSource`.

- **Staging Pre-Allocation & Declared Size Invariant:** A `ByteSink` is provisioned with an `expectedSize: Long`, allowing backing storage implementations to pre-allocate memory buffers or reserve disk blocks upfront, eliminating repeated dynamic reallocation overhead.
- **Early Handle Projection Invariant:** The projected `ByteSource` handle (`def byteSource: ByteSource`) is available immediately upon `ByteSink` instantiation, prior to byte transfer. This allows caller frameworks to synchronously assemble enclosing messages, domain wrappers, or metadata envelopes while the underlying binary bytes are still streaming into the sink.
- **Incremental Non-Blocking Ingestion Invariant:** `write(src, attachment, handler)` ingests byte chunks asynchronously without blocking socket or `sequencer` threads. Each write operation consumes all available bytes between `src.position()` and `src.limit()` before completing, and at most one write or terminal operation may be pending at any given time (single-flight invariant). Forward-progress flushes execute strictly on `blockingIoExecutor` via `BlockingIoExecutor.executeStrictly`; if submission is rejected, `FileByteSink` transitions to the discarded state, triggers off-caller cleanup via `BlockingIoExecutor.executeAlways` for any already created file or handle, and rethrows synchronously without invoking `CompletionHandler`. Symmetrically with `ByteSource.AsyncReader.read`, implementations must never invoke `CompletionHandler` inline before returning `ByteSink.PENDING`: synchronous completions are reported via the `Int` return value, synchronous entry-time failures (such as `ClosedChannelException` after sealing or discarding) throw directly without invoking `CompletionHandler`, and only post-`PENDING` continuations notify `CompletionHandler`.
- **Dual-Mode Asynchronous Sealing & Strict Terminal State Machine Invariant (`seal` vs `discard`):** An active `ByteSink` begins in the *Ingesting* state and must transition into exactly one of two mutually exclusive terminal states:
  - *`seal(attachment, handler): Boolean` (Success):* Flushes any buffered tail, closes write channel descriptors, and commits the underlying data to an immutable state, enabling the projected `ByteSource` to be safely read. Returning `true` indicates synchronous zero-allocation completion (e.g., `BufferByteSink` or an already-empty `FileByteSink`); returning `false` indicates asynchronous completion strictly on `blockingIoExecutor` via `handler` (submission rejections discard and unlink any staged file via `BlockingIoExecutor.executeAlways` and throw synchronously without invoking `handler`). Callers must never invoke `CompletionHandler` inline before returning `false`.
  - *`discard()` (Abort/Fault):* Aborts ingestion non-blockingly, guarantees closure of any open or in-flight write channel off the caller thread via `BlockingIoExecutor.executeAlways`, and unlinks any ephemeral backing file only if created, preventing abandoned staging artifacts from leaking storage. When discarded before any write flush opens the backing file, `FileByteSink` performs zero filesystem syscalls and atomically disarms its projected `FileByteSource` cleaner.

---

## 5. `ByteSink.Allocator`: Tiered Staging Strategy

The `ByteSink.Allocator` strategy isolates producers from physical storage topology decisions:

- **Tiered Staging Allocation Invariant:** `DefaultAllocator` dynamically selects the storage medium based on declared stream extent:
  - *In-Memory Tier ( $\le 64$ KiB):* Streams below or equal to the staging threshold are staged in heap memory buffers (`BufferByteSink`), avoiding file descriptor allocation, disk latency, and off-heap direct-memory cleaner overhead (`BufferByteSink` can also wrap a caller-supplied writable `ByteBuffer` directly).
  - *Disk Tier ( $> 64$ KiB):* Streams exceeding the staging threshold are staged in temporary files (`FileByteSink`) accessed via standard `FileChannel` operations dispatched onto `blockingIoExecutor` (such as Java 21 virtual threads), ensuring that neither `sequencer` threads nor NIO.2 socket completion threads block on filesystem syscalls and keeping direct memory consumption strictly $O(1)$. `ByteSink.DefaultAllocator` generates a collision-resistant path purely in memory (UUID plus monotonic sequence counter) without calling `Files.createTempFile`, and `FileByteSink` creates the file lazily via `StandardOpenOption.CREATE_NEW` on the first non-trivial write flush while enforcing POSIX owner-only `0600` permissions when the filesystem supports POSIX views. `FileByteSink` coalesces sub-block writes synchronously in a lazily allocated heap staging block buffer (by default 64 KiB, capped to `expectedSize` when positive) until a full block is accumulated, `expectedSize` is reached, or `seal(attachment, handler)` flushes any remaining tail, while bypassing staging with zero copy whenever no buffered bytes are pending and an incoming buffer covers a full block or completes the expected stream, hoisting its asynchronous write state to avoid per-write allocations.

---

## 6. Illustrative Applications (Non-Normative)

While `ByteSource` and `ByteSink` are completely transport-agnostic, their design specifically enables high-performance distributed systems patterns:

1. **Out-of-Line Network Message Streaming:** Network transports ([Cluster Binary Serialization](cluster-serialization.md)) can transfer large binary payloads out-of-line in chunked trailing streams following control packages. Senders stream `ByteSource` chunks directly into network socket channels, while receivers stage incoming chunks into a `ByteSink` without exhausting direct-buffer circular storage rings.
2. **Distributed Consensus State Machine Snapshots:** In consensus engines ([Lazy Multi-Raft Consensus](lazy-multi-raft-consensus.md)), state machine snapshots are captured as persistent `ByteSource` instances. Because `ByteSource` is repeatable, a leader can stream the identical snapshot concurrently to multiple lagging followers without cursor contention or intermediate heap array allocations (`IArray[Byte]`).
3. **Application Gateway Spooling:** Gateways and proxies can ingest multipart client uploads into a `ByteSink`, validate business headers upfront via early handle projection, and subsequently stream the sealed `ByteSource` to downstream services or durable object storage.
