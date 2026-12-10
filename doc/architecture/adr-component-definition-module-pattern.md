---
type: "Decision"
title: "Service and Component Definition Module (SDM/CDM) Patterns"
description: "Self-contained architectural specification and design rationale for the Service Definition Module (SDM) and Component Definition Module (CDM) patterns in Scala 3, contrasted with traditional object containment."
tags: ["design-history", "architecture"]
timestamp: "2026-12-07T18:53:00Z"
---

# ADR: Service and Component Definition Module (SDM/CDM) Patterns

## Context

In Scala 3, library-grade distributed or asynchronous services frequently parameterize their behavior over multiple caller-supplied domain types (such as node identifiers, request payloads, and response values), shared infrastructure configuration (such as codecs and timeouts), and an execution primitive that exposes path-dependent types. When these services are assembled using conventional top-level generic classes and constructor containment, type signatures expand across every layer, constructor parameter lists grow unwieldy, and path-dependent types fail to unify across collaborator boundaries without heavyweight type-level plumbing.

This architectural decision record specifies two complementary Scala 3 module patterns—the **Service Definition Module (SDM)** pattern and its decomposition counterpart, the **Component Definition Module (CDM)** pattern—and contrasts each directly with traditional object containment. In short, an **SDM** is a Scala trait that specifies abstract member types, shared immutable dependencies, and a nested service class inside one module namespace, while a **CDM** is a cohesive partial slice of an SDM composed via subtyping or horizontal self-type mixins.

---

## Part 1: The Service Definition Module (SDM) Pattern

### 1.1 Problem — The Traditional Containment Approach

Every example in this document builds incrementally on a single minimal Scala 3 domain: a replicated job dispatch service (`JobDispatcher`) executing over a path-dependent `Sequencer` primitive. Both the containment and SDM/CDM designs across Part 1 and Part 2 share these two concrete foundation definitions:

```scala
trait Sequencer {
  type Async[+A]
  def succeed[A](value: A): Async[A]
  def fail[A](cause: Throwable): Async[A]
  def flatMap[A, B](handle: Async[A])(next: A => Async[B]): Async[B]
}

final case class DispatcherConfig(maxInFlightJobs: Int, maxRedirects: Int)
```

Here `sequencer.Async[A]` is path-dependent on a specific `Sequencer` instance: two references `firstSequencer: Sequencer` and `secondSequencer: Sequencer` produce distinct, incompatible types `firstSequencer.Async[A]` and `secondSequencer.Async[A]` unless the compiler can prove that both references denote the exact same singleton value.

Under conventional object-oriented containment, each subsystem of the job dispatcher is defined as a top-level generic class, and shared dependencies are passed explicitly through constructors:

```scala
sealed trait DispatchOutcome[+NodeId, +JobResult]
object DispatchOutcome {
  final case class Completed[+JobResult](result: JobResult) extends DispatchOutcome[Nothing, JobResult]
  final case class Redirected[+NodeId](target: NodeId) extends DispatchOutcome[NodeId, Nothing]
  final case class Rejected(reason: String) extends DispatchOutcome[Nothing, Nothing]
}

trait WireGateway[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton] {
  val sequencer: S
  def sendJob(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome[NodeId, JobResult]]
}

final class RetryTracker[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton](
  val sequencer: S,
  config: DispatcherConfig,
  onRedirected: (NodeId, NodeId) => Unit,
  gateway: WireGateway[NodeId, JobPayload, JobResult, S]
) {
  def dispatchWithRedirect(target: NodeId, payload: JobPayload, remainingRedirects: Int = config.maxRedirects): sequencer.Async[DispatchOutcome[NodeId, JobResult]] = {
    sequencer.flatMap(gateway.sendJob(target, payload)) {
      case DispatchOutcome.Redirected(nextTarget) if remainingRedirects > 0 =>
        onRedirected(target, nextTarget)
        dispatchWithRedirect(nextTarget, payload, remainingRedirects - 1)
      case other => sequencer.succeed(other)
    }
  }
}

final class JobDispatcher[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton](
  val localNode: NodeId,
  val sequencer: S,
  config: DispatcherConfig,
  validatePayload: JobPayload => Boolean,
  onRedirected: (NodeId, NodeId) => Unit,
  gateway: WireGateway[NodeId, JobPayload, JobResult, S]
) {
  private val retryTracker = new RetryTracker(sequencer, config, onRedirected, gateway)
  private var activeJobCount: Int = 0
  private var isClosed: Boolean = false

  def submit(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome[NodeId, JobResult]] = {
    if (isClosed || activeJobCount >= config.maxInFlightJobs) {
      sequencer.succeed(DispatchOutcome.Rejected("unavailable"))
    } else if (!validatePayload(payload)) {
      sequencer.succeed(DispatchOutcome.Rejected("invalid payload"))
    } else {
      retryTracker.dispatchWithRedirect(target, payload)
    }
  }

  def close(): Unit = {
    isClosed = true
  }
}
```

This containment structure creates three compounding problems in Scala 3:

- **Type Parameter Explosion:** Every trait, helper class, outcome ADT, and call site touching the service's abstract types must repeat `[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton]`. Adding one more domain type (such as a metadata or error type) requires editing signatures across the entire codebase.
- **Constructor and Wiring Bloat:** Shared immutable configuration (`config`), behavioral hooks (`validatePayload`, `onRedirected`), and infrastructure handles (`sequencer`) must be threaded manually through constructors at every layer of the object graph, even when outer classes such as `JobDispatcher` accept `onRedirected` solely to forward it to `RetryTracker`.
- **Path-Dependent Type Friction:** Without the singleton type parameter `S <: Sequencer & Singleton`, holding `val sequencer: Sequencer` as a constructor field in two separate classes (`RetryTracker` and `WireGateway`) causes the Scala 3 compiler to treat `tracker.sequencer.Async[DispatchOutcome[NodeId, JobResult]]` and `gateway.sequencer.Async[DispatchOutcome[NodeId, JobResult]]` as unrelated types, rejecting `sequencer.flatMap(gateway.sendJob(...))` at compile time. Avoiding the compile error under containment forces either singleton type bounds (`S <: Sequencer & Singleton`) propagated through every generic class, explicit type-equality proofs (`=:=`), or runtime adapter conversions and unchecked casts.

### 1.2 The SDM Mental Model

A **Service Definition Module (SDM)** resolves these three problems by inverting the nesting structure: instead of defining top-level generic classes that receive shared parameters through constructors, an SDM trait specifies the module-level abstract types, shared configuration values, behavioral hooks, and cohesive family of mutually path-dependent member types—including the actual service class—inside one enclosing module namespace.

Using an SDM separates a service cleanly into three distinct conceptual levels:

1. **The SDM Trait (Compile-Time Specification):** Declares abstract member types (`NodeId`, `JobPayload`, `JobResult`), module-level value and behavioral parameters (`sequencer`, `config`, validation and redirect hooks), nested data and SPI types (`DispatchOutcome`, `WireGateway`, `RetryTracker`), and the nested service class (`JobDispatcher`). No runtime service exists at this level.
2. **A Concrete Runtime SDM Object or Instance (Single Parameter Binding):** Extends the SDM trait (as a top-level `object` or an instantiated subclass) and binds all abstract types, the `sequencer`, `config`, and behavioral hooks once.
3. **Instances of the Nested Service Class (Independent Runtime Lifecycles):** Constructed from the concrete SDM object (`new sdm.JobDispatcher(nodeA, gatewayA)`, `new sdm.JobDispatcher(nodeB, gatewayB)`). Multiple independent service instances may be instantiated from the exact same runtime SDM object, each owning its own isolated mutable state and shutdown lifecycle.

### 1.3 Solution — The SDM Pattern (Compared with Containment)

Rewriting the exact same service as an SDM replaces repeated generic type parameters with abstract member types on an enclosing trait and places the service class and its collaborating types inside that trait, keeping `config` abstract with no default so the comparison remains strictly symmetric with the containment version:

```scala
trait JobDispatcherSdm {
  type NodeId
  type JobPayload
  type JobResult

  val sequencer: Sequencer
  val config: DispatcherConfig

  def validatePayload(payload: JobPayload): Boolean
  def onRedirected(from: NodeId, to: NodeId): Unit

  sealed trait DispatchOutcome
  final case class Completed(result: JobResult) extends DispatchOutcome
  final case class Redirected(target: NodeId) extends DispatchOutcome
  final case class Rejected(reason: String) extends DispatchOutcome

  trait WireGateway {
    def sendJob(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome]
  }

  final class RetryTracker(gateway: WireGateway) {
    def dispatchWithRedirect(target: NodeId, payload: JobPayload, remainingRedirects: Int = config.maxRedirects): sequencer.Async[DispatchOutcome] = {
      sequencer.flatMap(gateway.sendJob(target, payload)) {
        case Redirected(nextTarget) if remainingRedirects > 0 =>
          onRedirected(target, nextTarget)
          dispatchWithRedirect(nextTarget, payload, remainingRedirects - 1)
        case other => sequencer.succeed(other)
      }
    }
  }

  final class JobDispatcher(val localNode: NodeId, gateway: WireGateway) {
    private val retryTracker = new RetryTracker(gateway)
    private var activeJobCount: Int = 0
    private var isClosed: Boolean = false

    def submit(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome] = {
      if (isClosed || activeJobCount >= config.maxInFlightJobs) {
        sequencer.succeed(Rejected("unavailable"))
      } else if (!validatePayload(payload)) {
        sequencer.succeed(Rejected("invalid payload"))
      } else {
        retryTracker.dispatchWithRedirect(target, payload)
      }
    }

    def close(): Unit = {
      isClosed = true
    }
  }
}
```

A concrete runtime SDM object binds the abstract types, `sequencer`, `config`, and behavioral hooks once, and constructs multiple independent service instances from that binding:

```scala
object ProductionDispatcherSdm extends JobDispatcherSdm {
  override type NodeId = String
  override type JobPayload = String
  override type JobResult = Int

  override val sequencer: Sequencer = productionSequencer
  override val config: DispatcherConfig = DispatcherConfig(maxInFlightJobs = 64, maxRedirects = 2)

  override def validatePayload(payload: String): Boolean = payload.nonEmpty
  override def onRedirected(from: String, to: String): Unit = ()
}

val primaryDispatcher = new ProductionDispatcherSdm.JobDispatcher("node-alpha", alphaGateway)
val secondaryDispatcher = new ProductionDispatcherSdm.JobDispatcher("node-beta", betaGateway)
```

#### Direct Comparison Against Containment

- **Signature Ergonomics:** `WireGateway`, `RetryTracker`, `DispatchOutcome`, and `JobDispatcher` carry zero generic type parameters and zero boilerplate configuration or hook forwarding arguments. `JobDispatcher` instantiates `new RetryTracker(gateway)` directly instead of threading `sequencer`, `config`, and `onRedirected` through its own constructor. Adding a new abstract member type to `JobDispatcherSdm` requires no signature changes on nested types that do not reference it.
- **Automatic Path-Dependent Type Unification:** Because `WireGateway`, `RetryTracker`, and `JobDispatcher` all reside inside the same enclosing `JobDispatcherSdm` instance, every reference to `sequencer.Async[DispatchOutcome]` resolves to the single enclosing `this.sequencer` path. The compiler unifies return types across `WireGateway.sendJob`, `RetryTracker.dispatchWithRedirect`, and `JobDispatcher.submit` automatically, with zero singleton type bounds (`S <: Sequencer & Singleton`), zero type-equality evidence, and zero runtime casts or adapter allocations.

#### Precise Scoping Rules: SDM Trait Versus Nested Service Class

Because multiple independent service instances (`primaryDispatcher` and `secondaryDispatcher`) may be constructed from one runtime SDM object (`ProductionDispatcherSdm`), member placement between the SDM trait and the nested service class obeys a strict boundary:

- **Belongs on the SDM Trait:**
  - Abstract `val` declarations representing shared, immutable module dependencies (such as `val sequencer: Sequencer` and `val config: DispatcherConfig`).
  - Self-contained immutable default `val` declarations that do not read abstract or subclass-overridden members (for example, a constant limit `val defaultBatchLimit: Int = 32` when a default is appropriate).
  - Stateless, immutable derived `lazy val` members that depend on abstract or overridden `val`s (for example, `final lazy val maxTotalAttempts: Int = config.maxRedirects + 1`, or a derived wire protocol built from abstract codecs as introduced in Part 2).
  - `def` factory methods and behavioral strategy hooks (such as `def validatePayload(payload: JobPayload): Boolean` and `def onRedirected(from: NodeId, to: NodeId): Unit`).
- **Must Never Live on the SDM Trait (Even as `lazy val`):**
  - **Mutable or lifecycle-bound runtime state**—including `activeJobCount`, `isClosed` flags, active connection pools, pending request maps, retry timers, mutable caches, thread pools, or executors. Placing such state on the SDM trait causes sibling service instances constructed from the same runtime SDM object (`primaryDispatcher` and `secondaryDispatcher`) to silently share mutable state and corrupt one another's shutdown lifecycles. All mutable and lifecycle-bound state must live inside the nested service class (`JobDispatcher`) or nested runtime classes instantiated per service instance.
  - **Eager `val` initializers that read abstract or subclass-overridden members.** In Scala, superclass and trait bodies execute before subclass `val` fields are initialized; an eager `val maxTotalAttempts: Int = config.maxRedirects + 1` on `JobDispatcherSdm` throws a `NullPointerException` during construction of `ProductionDispatcherSdm` because `config` is still `null` when the trait body runs. Any trait-level derived immutable value depending on abstract or overridden members must be declared `lazy val` (or `def`).

#### Honest Tradeoffs Compared with Containment

- **Single Binding per Runtime SDM Object:** A concrete SDM object fixes one set of abstract types, configuration values, and hooks. Running two services with different `JobPayload` types or different `DispatcherConfig` values requires two distinct SDM objects or instances, whereas top-level generic classes can be parameterized differently at every `new` call site.
- **Path-Dependent Service Type Coupling:** The runtime type of a service instance is `ProductionDispatcherSdm.JobDispatcher` (path-dependent on the enclosing SDM instance), not a single global type `JobDispatcher[String, String, Int, S]`. Generic utility code operating across services created from different SDM instances must accept the SDM instance as a parameter (`def inspect(sdm: JobDispatcherSdm)(service: sdm.JobDispatcher): Unit`) or use wildcard types (`JobDispatcherSdm#JobDispatcher`).
- **Trait Initialization-Order Discipline:** Authors of SDM traits must maintain strict discipline regarding `lazy val` versus eager `val` initialization whenever trait members depend on subclass overrides.

---

## Part 2: The Component Definition Module (CDM) Pattern

As a real-world service grows beyond a few hundred lines, a single monolithic SDM trait accumulates distinct responsibilities—for example, domain types, wire serialization codecs, routing and admission policies, and pooled network transport. Decomposing that monolithic SDM cleanly requires deciding how extracted subsystems interact with the SDM's abstract types and path-dependent `sequencer`.

### 2.1 Problem — Decomposing a Large SDM via Containment

Suppose `JobDispatcherSdm` expands to encompass four subsystems: (1) core job and outcome types, (2) wire protocol codecs, (3) a routing and load-admission policy that inspects per-node capacity, and (4) a pooled network transport managing sockets, correlation maps, and timeout watchdogs. Adding wire serialization and network transport introduces two concrete transport foundation types:

```scala
trait Codec[A] {
  def encode(value: A): Array[Byte]
  def decode(bytes: Array[Byte]): A
}

final case class EndpointAddress(host: String, port: Int)
```

Attempting to split this monolithic SDM by extracting subsystems into top-level standalone collaborator classes held by containment inside `JobDispatcher` reintroduces every problem the SDM pattern originally eliminated:

```scala
final class RoutingPolicy[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton](
  config: DispatcherConfig,
  dispatcher: JobDispatcher[NodeId, JobPayload, JobResult, S]
) {
  def selectTarget(candidates: IndexedSeq[NodeId]): Option[NodeId] = {
    // Requires inspecting per-node load owned by dispatcher -> circular back-reference
    ???
  }
}

final class PooledTransport[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton](
  localNode: NodeId,
  val sequencer: S,
  config: DispatcherConfig,
  nodeIdCodec: Codec[NodeId],
  payloadCodec: Codec[JobPayload],
  resultCodec: Codec[JobResult],
  resolveEndpoint: NodeId => EndpointAddress
) {
  def sendJob(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome[NodeId, JobResult]] = ???
}
```

Extracting SDM subsystems as top-level contained classes fails along three axes:

- **Return of Type Parameter Explosion and Constructor Bloat:** Every extracted collaborator (`RoutingPolicy`, `PooledTransport`) must re-declare `[NodeId, JobPayload, JobResult, S <: Sequencer & Singleton]` and accept every codec, configuration object, and hook through its constructor.
- **Broken Path-Dependent Type Unification:** Across the boundary between `JobDispatcher` (inside the SDM) and `PooledTransport` (outside the SDM), `this.sequencer.Async[...]` and `transport.sequencer.Async[...]` no longer unify automatically unless `PooledTransport` carries a singleton type parameter `S <: Sequencer & Singleton` or callers insert path casts.
- **Circular Back-References and Leaky Coupling:** When an extracted collaborator such as `RoutingPolicy` needs to read sibling state owned by the service (such as current in-flight job counts or draining status per node), passing `dispatcher` creates a circular reference between `JobDispatcher` and `RoutingPolicy` and exposes internal mutable collections across the boundary.

### 2.2 Solution — The CDM Pattern (Compared with Containment)

A **Component Definition Module (CDM)** is the natural extension of the SDM mental model: a top-level Scala trait representing a cohesive partial slice of an SDM's type-and-parameter specification. Instead of extracting type-dependent subsystems out of the module namespace into top-level generic classes, each subsystem is authored as a focused CDM trait and assembled into the parent SDM via subtyping or horizontal mixin inheritance with self-types (`this: BaseCdm =>`).

#### 1. Structural Composition and Horizontal Self-Types

The expanded `JobDispatcherSdm` splits cleanly into four focused CDM traits rooted in a minimal type-only base CDM (`JobTypesCdm`):

```scala
trait JobTypesCdm {
  type NodeId
  type JobPayload
  type JobResult

  sealed trait DispatchOutcome
  final case class Completed(result: JobResult) extends DispatchOutcome
  final case class Redirected(target: NodeId) extends DispatchOutcome
  final case class Rejected(reason: String) extends DispatchOutcome
}

trait JobWireProtocolCdm { this: JobTypesCdm =>
  val nodeIdCodec: Codec[NodeId]
  val payloadCodec: Codec[JobPayload]
  val resultCodec: Codec[JobResult]

  final class WireProtocol {
    def encodeJob(target: NodeId, payload: JobPayload): Array[Byte] = ???
    def decodeOutcome(bytes: Array[Byte]): DispatchOutcome = ???
  }

  final lazy val wireProtocol: WireProtocol = new WireProtocol
}
```

When a peer CDM depends on types or capabilities declared in another CDM, it expresses that dependency via a **horizontal self-type** (`this: JobTypesCdm =>` or `this: JobTypesCdm & JobWireProtocolCdm =>`) rather than building a deep vertical inheritance tower. Self-types preserve semantic honesty—a wire protocol or routing policy *requires* job types rather than *being* a job-types module—while giving every CDM direct, zero-parameter access to `NodeId`, `JobPayload`, `JobResult`, `DispatchOutcome`, and the shared `sequencer`.

#### 2. Narrow Read-Only View Traits

To prevent a sibling CDM from depending on internal mutable service structures or holding circular back-references to `JobDispatcher`, the CDM declares minimal read-only view traits for cross-boundary inspection:

```scala
trait JobRoutingCdm { this: JobTypesCdm =>
  val sequencer: Sequencer
  val config: DispatcherConfig

  trait NodeCapacityView {
    def inFlightCount: Int
    def isDraining: Boolean
  }

  trait TopologyLookup {
    def activeNodes: IndexedSeq[NodeId]
    def capacityOf(node: NodeId): NodeCapacityView
  }

  final class RoutingPolicy(topology: TopologyLookup) {
    def selectTarget(): Option[NodeId] = {
      topology.activeNodes
        .filter { node =>
          val capacity = topology.capacityOf(node)
          !capacity.isDraining && capacity.inFlightCount < config.maxInFlightJobs
        }
        .minByOption(node => topology.capacityOf(node).inFlightCount)
    }
  }
}
```

`JobRoutingCdm` has zero knowledge of how `JobDispatcher` stores connection buffers, queues, or mutable node slots. Internal coordinator classes inside `JobDispatcher` implement `NodeCapacityView` and `TopologyLookup`, establishing strictly unidirectional information flow.

#### 3. Instance-Scoped Nested Runtime Classes Inside Infrastructure CDMs

An infrastructure CDM—such as a pooled network transport—obeys the exact same trait-versus-instance scoping rules established for SDMs: abstract `val`s, immutable defaults, stateless derived `lazy val`s, and lifted callback ports belong on the CDM trait, while all mutable connection maps, pending request tables, watchdogs, and lifecycle flags remain strictly inside an instance-scoped nested runtime class instantiated once per service instance:

```scala
trait PooledTransportCdm { this: JobTypesCdm & JobWireProtocolCdm =>
  val sequencer: Sequencer
  val config: DispatcherConfig
  val ioExecutor: java.util.concurrent.Executor

  def resolveEndpoint(node: NodeId): EndpointAddress

  // Lifted onto the CDM trait (not nested inside PooledTransport) to avoid back-references
  trait InboundDispatchPort {
    def onInboundJob(sender: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome]
  }

  final class PooledTransport(val localNode: NodeId, inboundPort: InboundDispatchPort) {
    private val watchdog = new TimeoutWatchdog(tickMillis = 250L, executor = ioExecutor)
    private val frameEstimator = new FrameSizeEstimator(maxFrameBytes = 65_536)
    private val openChannels = scala.collection.mutable.HashMap.empty[NodeId, EndpointAddress]
    private var isClosed: Boolean = false

    def sendJob(target: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome] = {
      if (isClosed) {
        sequencer.succeed(Rejected("transport closed"))
      } else {
        val encoded = wireProtocol.encodeJob(target, payload)
        frameEstimator.validateSize(encoded.length)
        openChannels.getOrElseUpdate(target, resolveEndpoint(target))
        ???
      }
    }

    def close(): Unit = {
      isClosed = true
      openChannels.clear()
      watchdog.stop()
    }
  }
}
```

Lifting `InboundDispatchPort` onto `PooledTransportCdm` rather than nesting it inside `PooledTransport` eliminates path-dependent coupling to a particular `PooledTransport` instance: `JobDispatcher` can construct the inbound callback adapter first and pass it directly into `new PooledTransport(localNode, inboundPort)` without cyclic back-references.

#### 4. Flat Root SDM Assembly

The root SDM assembles all peer CDMs horizontally via flat mixin inheritance. Abstract `val`s with identical names and compatible types (`sequencer`, `config`) unify automatically across mixed traits:

```scala
trait JobDispatcherSdm extends JobTypesCdm, JobWireProtocolCdm, JobRoutingCdm, PooledTransportCdm {
  final class JobDispatcher(val localNode: NodeId) {
    private final class NodeSlot extends NodeCapacityView {
      var inFlightCount: Int = 0
      var isDraining: Boolean = false
    }

    private val slots = scala.collection.mutable.HashMap.empty[NodeId, NodeSlot]

    private val topologyView: TopologyLookup = new TopologyLookup {
      override def activeNodes: IndexedSeq[NodeId] = slots.keys.toIndexedSeq
      override def capacityOf(node: NodeId): NodeCapacityView = slots(node)
    }

    private val inboundPort: InboundDispatchPort = new InboundDispatchPort {
      override def onInboundJob(sender: NodeId, payload: JobPayload): sequencer.Async[DispatchOutcome] = ???
    }

    private val routingPolicy = new RoutingPolicy(topologyView)
    private val transport = new PooledTransport(localNode, inboundPort)

    def submit(payload: JobPayload): sequencer.Async[DispatchOutcome] = {
      routingPolicy.selectTarget() match {
        case Some(target) => transport.sendJob(target, payload)
        case None => sequencer.succeed(Rejected("no available capacity"))
      }
    }

    def close(): Unit = {
      transport.close()
    }
  }
}
```

Every subsystem (`RoutingPolicy`, `PooledTransport`, `InboundDispatchPort`, `WireProtocol`, and `JobDispatcher`) shares `NodeId`, `JobPayload`, `JobResult`, `DispatchOutcome`, and `sequencer.Async[DispatchOutcome]` with zero generic type parameters and zero path casts.

#### 5. Hybrid Decision Boundary: Mixin CDM Versus Standalone Containment Collaborator

The CDM pattern does **not** replace object containment everywhere. Extracting every helper into a mixin CDM trait needlessly couples type-agnostic utilities to a module hierarchy. Production services should apply a **hybrid decomposition** governed by a clear dependency boundary:

```scala
// Top-level standalone collaborators held by containment inside PooledTransport:
final class TimeoutWatchdog(tickMillis: Long, executor: java.util.concurrent.Executor) {
  def register(deadlineTick: Long, onExpired: () => Unit): Unit = ???
  def stop(): Unit = ???
}

final class FrameSizeEstimator(maxFrameBytes: Int) {
  def validateSize(byteCount: Int): Unit = {
    if (byteCount > maxFrameBytes) {
      throw new IllegalArgumentException(s"Frame size $byteCount exceeds limit $maxFrameBytes")
    }
  }
}
```

| Criterion | Mixin CDM Trait (`JobRoutingCdm`, `PooledTransportCdm`) | Standalone Containment Collaborator (`TimeoutWatchdog`, `FrameSizeEstimator`) |
| --- | --- | --- |
| **Dependency profile** | Depends on SDM abstract member types (`NodeId`, `JobPayload`, `JobResult`), path-dependent `sequencer.Async[A]` types, or derived codecs (`wireProtocol`). | Depends only on narrow concrete types (`Long`, `Executor`, `DispatcherConfig`, raw byte buffers, or standalone interfaces). |
| **Generic & path ergonomics** | Eliminates repeated generic parameters and unifies `sequencer.Async[A]` automatically without singleton bounds or casts. | Needs zero or trivial type parameters already; containment adds no signature or path-dependent friction. |
| **Encapsulation & instantiation** | Nested runtime classes require an enclosing CDM instance and share the CDM mixin namespace. | Independently instantiable with `new`, strictly `private`-encapsulated inside its owner, and directly unit-testable without subclassing any CDM trait. |
| **Reuse outside the SDM** | Reusable only by other SDMs that extend or satisfy the CDM's self-type contract. | Reusable freely anywhere in the codebase, including outside any SDM hierarchy. |

Rule of thumb: **Use a mixin CDM trait** when extracting the component into a top-level class would force repeating SDM abstract type parameters or introducing singleton type bounds (`S <: Sequencer & Singleton`) to unify path-dependent types. **Keep the component as a top-level standalone class held by containment** whenever its dependencies are concrete and narrow.

#### 6. Honest Tradeoffs of Mixin CDMs Versus Containment

- **Single-Slot Type and Hook Binding per Concrete SDM Object:** Because mixin traits collapse into a single shared namespace on a concrete SDM object, two SDMs that bind the same CDM trait with different abstract member types or parameter hooks cannot be mixed into one Scala object. Under containment, a single class can trivially hold two differently parameterized collaborator instances side by side.
- **No Standalone Instantiation of Nested Runtime Classes:** A nested class such as `PooledTransport` cannot be instantiated without an enclosing instance of `PooledTransportCdm` (and its self-type prerequisites). Unit testing a CDM in isolation requires constructing a lightweight test fixture extending that CDM, whereas standalone contained classes can be constructed directly.
- **Namespace and `protected` Hook Exposure:** Any `protected` helper or hook declared on a mixin CDM becomes part of the subclass namespace of downstream SDM extensions. Internal infrastructure CDMs should therefore restrict visibility with package-private modifiers (such as `private[transport]`) and keep public trait surfaces minimal so internal mechanics do not leak into downstream user APIs.

---

## Relationship to Established Patterns

The names *Service Definition Module (SDM)* and *Component Definition Module (CDM)* are local conventions rather than standard textbook names. Structurally, they specialize Scala's object-encoded ML functors (*Scalable Component Abstractions*, Odersky & Zenger, 2005) and family polymorphism for services parameterized by abstract domain types and path-dependent execution primitives.

Because CDM composition uses Scala traits, nested types, and self-types (`this: JobTypesCdm =>`), it is frequently mistaken for the classic **Cake Pattern** (which is widely regarded as an antipattern in Scala). SDM and CDM deliberately diverge from the Cake Pattern in three ways:

- **Single-Service Scope, Not Application-Wide Dependency Injection:** The Cake Pattern wires unrelated application services into one flat trait hierarchy. SDM and CDM restrict mixin composition strictly to the internal slices of a single cohesive service that share abstract member types and a path-dependent `sequencer`.
- **Stateless Module Traits, Not Stateful Singleton Containers:** The Cake Pattern typically instantiates stateful service singletons directly as `val` fields on component traits, causing initialization-order fragility and shared lifecycle coupling. SDM forbids mutable or lifecycle-bound state on module traits and confines all runtime state to independently constructed `new sdm.JobDispatcher(...)` instances.
- **Hybrid Containment Boundary:** Rather than turning every helper into a mixin trait, CDM applies mixin inheritance only where abstract types or path-dependent unification require it, keeping narrow concrete-dependency collaborators (`TimeoutWatchdog`, `FrameSizeEstimator`) as top-level standalone classes held by containment.

---

## Consequences

- Services with multiple abstract domain types and path-dependent asynchronous primitives gain concise, parameter-free signatures and zero-cost compile-time path-dependent type unification through SDMs.
- Large SDMs decompose cleanly into focused, independently understandable CDM slices without sacrificing type unity, while narrow concrete utilities remain standalone classes held by containment for maximum encapsulation and testability.
- Strict separation between trait-level immutable specifications and instance-scoped nested runtime classes guarantees that multiple service instances constructed from one runtime SDM object remain completely isolated in mutable state and lifecycle management.
