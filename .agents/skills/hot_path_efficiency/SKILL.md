---
name: hot-path-efficiency
description: Mandatory allocation, boxing, memory-ordering, and algorithmic efficiency rules for steady-state hot paths in this repository. Trigger this skill before designing, authoring, refactoring, or auditing any per-command, per-RPC, per-frame, per-message, or per-tick runtime code in common, sequencer, nexus, or consensus.
---

# Hot-Path Efficiency Principles

This skill defines concrete, verifiable performance rules for steady-state runtime paths in this codebase so that per-command, per-RPC, per-frame, per-message, and per-tick code avoids unnecessary heap allocations, boxing, virtual dispatch, redundant scans, and memory barriers without over-complicating cold paths.

## 1. Classify Hot Paths vs. Cold Paths First

Before designing, writing, or reviewing any stateful runtime component, explicitly classify its fields and methods into two tiers:

- **Steady-state hot paths:** Per-command submission and completion, per-RPC dispatch and reply handling, per-frame serialization and deserialization, per-message actor dispatch, per-tick watchdog sweeps, and per-task sequencer scheduling.
- **Cold paths:** Connection establishment and handshake, redirect/failover/backoff rounds, dynamic electorate reconfiguration, shutdown and teardown, and one-time initialization.

Enforce strict allocation and barrier discipline on hot paths. Keep cold paths simple and clear; do not obscure cold-path control flow with micro-optimizations that never execute during steady state.

## 2. Keep Cold-Path State Lazy (Zero Eager Fallback Allocations)

- **Never eagerly allocate fallback collections on per-request records:** Do not initialize retry, failover, backoff, or diagnostic collections (`mutable.HashSet`, `mutable.ArrayDeque`, `mutable.ArrayBuffer`, `mutable.HashMap`) in the constructor of a per-request or per-message state object.
- **Group cold-path fields behind one nullable slot:** Place retry/failover state (such as candidate queues, attempted-peer sets, backoff round counters, wake-up tokens, and diagnostic causes) into a dedicated nested class referenced by a single `var failoverState: FailoverState | Null = null` field, allocated only when the steady-state fast path fails, redirects, or schedules backoff.
- **Fast-path steady-state dispatch and sweeps:** When a cached target (such as `leaderHint`) is defined, dispatch directly without building a candidate queue. On periodic watchdog sweeps, scan read-only before allocating temporary expiration buffers so ticks with zero expirations allocate nothing.

## 3. Minimize Per-Message Objects, Closures, and Boxing

- **Merge single-flight `Captor` and `MonoObserver` roles:** When a per-request record already extends `sequencer.Captor[R]` and has at most one downstream transport attempt in flight at a time, have that record also extend `sequencer.MonoObserver[A]` and register it via `.triggerSync(record)` instead of allocating callback closures with `triggerSyncCallbacks(...)`.
- **Extend `sequencer.Captor` directly on transport attempt records:** Avoid allocating a tracking wrapper (`PendingAttempt`) that holds a separate `sequencer.Captor` field when the tracking record itself can extend `sequencer.Captor[A]`.
- **Ban `Tuple2`, `Option`, and boxed primitives across internal hot-path SPIs:** Never pack hot-path arguments or return values into `Tuple2` (for example `(command, attemptFlag)` or `(correlationId, response)`), `scala.Option`, or boxed primitives/opaque types (`Byte`, `Short`, `Int`, `Long`, `CorrelationId`, `CommandAttemptFlag`) across internal traits or helpers. Prefer separate accessor methods (such as `wireResponseCorrelationId(frame)` and `wireResponsePayload(frame)`), direct parameters, or zero-allocation `readren.common.Maybe`.
- **Respect `Maybe` constraints:** Always prefer `readren.common.Maybe` over `scala.Option` in performance-critical modules, and never wrap nullable types (`T | Null`) inside `Maybe`.

## 4. Collection, Loop, and Comparison Discipline

- **Eliminate $O(N^2)$ scans and redundant copies:** Never call linear `.contains` inside loops over `ArrayDeque` or `ArrayBuffer` when invariants already guarantee uniqueness (for example, an additive `ListSet` initialized from seed participants does not need a second loop over those seeds or linear deduplication against them).
- **Prefer indexed `while` loops over allocating combinators:** On hot paths, avoid `.map`, `.filter`, `.flatMap`, `.zip`, and closure-capturing `for`-comprehensions over small collections; use indexed `while` loops or direct iterators.
- **Prefer pointer identity (`eq` / `Maybe.is`) over virtual `.equals` when valid:** When a hot-path value is normally the exact same reference cached earlier (such as a sticky `ParticipantId` returned from the leader), compare with `eq` or `Maybe.is` instead of `Maybe.contains` or `==` to avoid virtual `.equals` dispatch.
- **Cache sticky map lookups only when warranted:** If a hot path repeatedly queries a `HashMap` with the same sticky key on consecutive requests, a single-entry `(lastKey, lastValue)` pointer-identity cache invalidated on removal/close can eliminate repeated hashing and equality checks cleanly.

## 5. Memory-Ordering and JVM GC Write-Barrier Discipline

- **Never annotate sequencer-confined fields with `@volatile`:** Reserve `@volatile` strictly for cross-thread lifecycle latches (such as `isClosed` or `isMarkedToStop`). Public inspection methods for sequencer-confined state must enforce `assert(sequencer.isInSequence)` rather than weakening hot-path fields to `@volatile` for off-sequencer convenience or test assertions.
- **Avoid unconditional non-null reference overwrites on long-lived objects:** Even without `@volatile`, storing a cross-region non-null reference into a promoted old-generation object triggers G1GC's post-write barrier (including a `StoreLoad` fence on JDK 21) to synchronize with background concurrent refinement threads. On hot paths where a cached reference rarely changes, guard the store with pointer identity (`if !leaderHint.is(fromPeer) then leaderHint = Maybe(fromPeer)`).
- **Do not over-guard `null` writes or young objects:** Writing `null` (`Maybe.empty`) or mutating freshly allocated young-generation objects exits early in G1GC's fast-path filter with no fence, so avoid convoluted guards there unless they also improve clarity.

## 6. Contrast Examples (Rejected vs. Accepted)

### Eager Fallback Collections & Callback Closures

```scala
// Rejected: allocates HashSet, ArrayDeque, and an anonymous MonoObserver on every steady-state command.
private final class PendingCommand(val command: ClientCommand) extends sequencer.Captor[Processed] {
	val roundAttempted: mutable.HashSet[ParticipantId] = mutable.HashSet.empty
	val candidateQueue: mutable.ArrayDeque[ParticipantId] = mutable.ArrayDeque.empty
}

transport.sendCommand(target, cmd.command, cmd.attemptFlag, cmd.budget).triggerSyncCallbacks(
	response => handleCommandResponse(cmd, target, response),
	cause => handleAttemptFailure(cmd, target, cause)
)

// Accepted: zero fallback collection or observer allocations on the steady-state fast path.
private final class PendingCommand(val command: ClientCommand) extends sequencer.Captor[Processed], sequencer.MonoObserver[ResponseToClient] {
	var currentTarget: ParticipantId | Null = null
	var failoverState: FailoverState | Null = null
	override def onSuccess(response: ResponseToClient): Unit = handleCommandResponse(this, currentTarget.nn, response)
	override def onError(cause: Throwable): Unit = handleAttemptFailure(this, currentTarget.nn, cause)
}

cmd.currentTarget = target
transport.sendCommand(target, cmd.command, cmd.attemptFlag, cmd.budget).triggerSync(cmd)
```

### Tuple & Primitive Boxing Across Internal Boundaries

```scala
// Rejected: allocates a Tuple2 and boxes CorrelationId (Short) on every reply.
def unpackWireResponse(response: WireResponse): (CorrelationId, ClientAppResponse)

// Accepted: zero-allocation typed accessors.
def wireResponseCorrelationId(response: WireResponse): CorrelationId
def wireResponsePayload(response: WireResponse): ClientAppResponse
```

### Sequencer-Confined Hot Fields & G1GC Post-Write Barriers

```scala
// Rejected: volatile store barrier on every commit and virtual .equals or redundant old-gen store.
@volatile private var leaderHint: Maybe[ParticipantId] = Maybe.empty
leaderHint = Maybe.some(fromPeer)

// Accepted: plain sequencer-confined field with pointer-identity guard skipping unchanged stores.
private var leaderHint: Maybe[ParticipantId] = Maybe.empty
if !leaderHint.is(fromPeer) then leaderHint = Maybe(fromPeer)
```

## 7. Mandatory Steady-State Allocation Inventory (Design & Audit Gate)

Before finalizing any design proposal, implementation, refactoring, or branch readiness audit touching `common`, `sequencer`, `nexus`, or `consensus` runtime code, produce an explicit **Steady-State Allocation Inventory** tracing one normal request/reply round-trip and listing:

1. **Heap object allocations (`new`):** Every allocated record, `Captor`, `MonoObserver`, buffer, or collection.
2. **Closures, tuples, and boxing sites:** Every lambda capturing state, `Tuple`, `Option`, or boxed primitive/opaque value.
3. **Collection operations:** Every hash lookup, linear scan, or immutable collection copy.
4. **Memory barriers and old-gen stores:** Every `@volatile` read/write and every unconditional reference write on long-lived objects.

Every remaining allocation on the steady-state hot path must have an explicit justification (such as an unavoidable per-RPC tracking record or a documented SPI boundary). Eliminate every unjustified allocation before completing the task.
