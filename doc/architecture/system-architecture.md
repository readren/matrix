---
type: "Concept"
title: "Multi-Raft System Architecture"
description: "Architectural design, scalability analysis, and trade-offs of the distributed Multi-Raft application framework with co-located persistence and Senate-to-Council governance separation."
tags: [ "user-guide", "consensus", "nexus" ]
timestamp: "2026-12-21T20:12:00Z"
---

# Multi-Raft System Architecture

This document describes the architectural foundation of the distributed application framework, centering on a hierarchical consensus topology that separates cluster-wide governance (**Senate**) from partitioned application state (**Councils**) using a reactive, heartbeat-less **Lazy Multi-Raft** protocol with co-located persistence. For the single-council consensus state machine and protocol specification, see [Lazy Raft Consensus Protocol Specification](lazy-multi-raft-consensus.md).

---

## 1. Concurrency, Contention, and Gunther's Universal Scalability Law (USL)

When scaling distributed systems and actor-based runtimes, performance degradation is often non-linear. To model and analyze scaling limits, we apply **Gunther's Universal Scalability Law (USL)**. The law relates throughput \(X (N)\) to
concurrency level or node count \(N\):

\[X (N) = \frac{\lambda N}{1 + \alpha (N - 1) + \beta N (N - 1)}\]

Where:

- \(\lambda\): The scale factor representing the baseline throughput of a single standalone node.
- \(\alpha\): The **Contention Coefficient**, representing serialization, queueing, and locking delays due to competition for shared linear resources.
- \(\beta\): The **Coherence Coefficient**, representing the crosstalk or synchronization penalty required to maintain a consistent state across all nodes. This penalty grows quadratically \(O (N^2)\) with node count.

### Superlinear Performance Degradation in Standard Raft

In a standard, monolithic Raft implementation, performance degrades superlinearly as the cluster scales due to three primary bottlenecks:

1. **Leader Contention (\(\alpha\) factor):** All client reads, writes, and metadata coordination are routed through a single leader node. The leader must serialize data, process network packets, and maintain \(N-1\) concurrent round-trip
   replication streams, creating a severe CPU and network bottleneck.
2. **Physical Coherence Costs (\(\beta\) factor):** Every write command requires a write-ahead log (WAL) write with disk synchronization (`fsync`) across a majority quorum (\(N/2 + 1\)). As \(N\) scales, tail latencies from random I/O
   delays on slower followers drag down overall system throughput.
3. **Leader Election Network Storms:** Under extreme load, leader heartbeats may be delayed or dropped. This triggers election timeouts, causing followers to flood the network with `RequestVote` RPCs. Coordination traffic spikes from \(O
   (N)\) to \(O (N^2)\), dropping useful throughput to zero.

---

## 2. Architectural Pillars of the Lazy Multi-Raft Framework

To bypass the scaling ceilings of monolithic consensus systems (such as standard Akka or Orleans clustering), this framework employs a decentralized, co-located architecture with independent per-council consensus and local storage (eliminating centralized database tiers and cluster-wide write coordination), defined by three core pillars. A `ConsensusParticipant` belonging to the `Senate`'s consensus group is called a **`Senator`**. Hosting a `Senator` and hosting `Council` `ConsensusParticipant`s are architecturally orthogonal (a node may host a `Senator`, `Council` participants, or both); the 5-node diagram below illustrates the default homogeneous deployment for small-to-medium clusters, in which every node hosts one `Senator` alongside `ConsensusParticipant`s for the subset of 3-node `Council`s assigned to it:

```
+-------------------+   +-------------------+   +-------------------+   +-------------------+   +-------------------+
|      Node 1       |   |      Node 2       |   |      Node 3       |   |      Node 4       |   |      Node 5       |
| +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |
| | Senator (L)   |<+===+>| Senator (F)   |<+===+>| Senator (F)   |<+===+>| Senator (F)   |<+===+>| Senator (F)   | |
| +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |
|                   |   |                   |   |                   |   |                   |   |                   |
| +---------------+ |   | +---------------+ |   | +---------------+ |   |                   |   |                   |
| | Council A (L) |<+---+>| Council A (F) |<+---+>| Council A (F) | |   |                   |   |                   |
| +---------------+ |   | +---------------+ |   | +---------------+ |   |                   |   |                   |
|                   |   |                   |   | +---------------+ |   | +---------------+ |   | +---------------+ |
|                   |   |                   |   | | Council B (F) |<+---+>| Council B (L) |<+---+>| Council B (F) | |
|                   |   |                   |   | +---------------+ |   | +---------------+ |   | +---------------+ |
|         |         |   |         |         |   |         |         |   |         |         |   |         |         |
|         v         |   |         v         |   |         v         |   |         v         |   |         v         |
| +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |
| | WAL Engine(s) | |   | | WAL Engine(s) | |   | | WAL Engine(s) | |   | | WAL Engine(s) | |   | | WAL Engine(s) | |
| |  + State DB   | |   | |  + State DB   | |   | |  + State DB   | |   | |  + State DB   | |   | |  + State DB   | |
| +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |   | +---------------+ |
+-------------------+   +-------------------+   +-------------------+   +-------------------+   +-------------------+
Legend:  <===> Senate Lazy Raft (5 Senators)   <---> Council Lazy Raft (3-node subset)   (L)=Leader  (F)=Follower
```

### I. Reactive Lazy Consensus (Heartbeat-less)

Standard Raft requires periodic background heartbeats to maintain leader status and detect node failures. The **Lazy Raft** variant eliminates background heartbeats entirely:

- **Zero Idle Load:** When there is no client traffic, background network and CPU usage across inactive councils is exactly zero.
- **On-Demand Fault Detection:** Node failure and leadership loss are detected reactively upon the arrival of client commands or state inquiries (see [State Discovery Phase (`HowAreYou` / Pre-Vote)](lazy-multi-raft-consensus.md#i-multi-phase-reactive-election-architecture)).
- **Adaptive Pipelining ("First-Stitch" Recovery):** Because Lazy Raft emits no background heartbeats, an idle council retains its active leader without background traffic, whereas a newly started, passivated, or leader-less council (following a crash or leadership loss) has no active leader until client traffic arrives. When a client sends a command to a leaderless node, the node does not reject the request or force the client to retry. Instead, it pauses the client's command in memory while using that very request as a trigger to run a fast, on-demand leader election (see [Multi-Phase Reactive Election Architecture](lazy-multi-raft-consensus.md#i-multi-phase-reactive-election-architecture)). The moment the new leader takes office, it immediately executes the paused command in its initial replication batch. To the client, the request succeeds seamlessly without error handling—the brief election process simply manifests as a few milliseconds of extra latency on that first write.

### II. Multi-Raft Councils & Entity Sharding (Blast Radius Isolation)

Instead of forcing all actors or entities to coordinate through a single monolithic consensus group, the framework partitions application state across independent **Councils** (each **Council**, identified cluster-wide by a `CouncilId`, owns one Lazy Raft consensus group and replicated state machine; the `Senate` is **not** a `Council`, though both the `Senate` and each `Council` own a Lazy Raft consensus group):

- **Consensus Group & `ConsensusParticipant` Association Model:** Each `Council` (and similarly the `Senate`) owns one Lazy Raft consensus group composed of `ConsensusParticipant` instances (its `Electorate`, tracked by the `Senate` and transitioned via `ElectorateChange`) distributed across distinct cluster nodes (at most one `ConsensusParticipant` per consensus group on any node). `ConsensusParticipant` serves as the association entity between a `Node` and a consensus group: each `Node` hosts at most one `Senator` (the `Senate`'s `ConsensusParticipant`) and zero or more `ConsensusParticipant`s for distinct `Council`s. On its hosting node, each `ConsensusParticipant` owns one logical WAL stream (identified at the persistence layer by a `WalStreamId`) and snapshot lifecycle in its assigned per-drive shared `WalEngine`, paired with one co-located `StateMachine` partition.
- **Static Entity-to-Council Placement (`CouncilResolver`):** Application routing maps domain entities to councils via a pure, stateless, dependency-free `CouncilResolver(entityId) -> CouncilId` driven strictly by static configuration above the consensus, routing, and persistence layers. Each entity type owns its own fixed-size hash-sharded pool of councils (typically a small multiple of the planned maximum cluster size, such as 10–12 times the node count per entity type, e.g., `poolBaseId + (hash(entityId) mod poolSize)`), preserving independent `ClientCommand` and `StateMachine` types and cross-domain blast-radius isolation while idle entities passivate independently inside each council's co-located `StateMachine`. Statically addressed dedicated subsystems or coarse singleton aggregates are modeled uniformly as fixed-size pools of size `1` (constant `CouncilId`). Dynamic runtime per-entity overrides (such as promoting arbitrary entities out of a hash pool at runtime) are excluded so `CouncilResolver` never acquires runtime directory dependencies.
- **Blast Radius Isolation:** Contention, disk I/O latency, or temporary node failures within Council A do not impact or block Councils B, C, or D.
- **High Entity Density with Zero Idle Load:** Because inactive Lazy Raft councils emit zero background heartbeats and individual domain entities passivate within their hosting council's co-located `StateMachine`, a cluster can host hundreds to thousands of councils (and millions of passivated entities across them) with linearizable per-council consistency, zero idle coordination traffic, and a compact Senate routing table.

### III. Co-localized Persistence (No Centralized Database Tier)

Traditional actor frameworks separate compute nodes from a centralized database tier. This framework couples compute and storage on each physical node, keeping nodes independent of one another while multiplexing local councils over one shared WAL engine per dedicated physical WAL device (or independent storage volume) alongside co-located database storage (a single-drive host runs one WAL engine per node, while a multi-drive host runs one WAL engine per physical WAL drive for linear WAL throughput scaling and drive-level fault isolation):

- **Zero-Network Reads:** Each node hosting a `ConsensusParticipant` of a council serves session-consistent local reads directly from its co-located, embedded database (via memory mapping or fast IPC) with microsecond latency whenever its local applied watermark satisfies the caller's target index (see [Read Consistency Architecture](lazy-multi-raft-consensus.md#v-read-consistency-architecture--omission-of-quorum-verified-reads-readindex)).
- **Local Quorum Writes:** Network writes are restricted strictly to replicating the write-ahead log across the small quorum of `ConsensusParticipant`s in that council's consensus group (typically 3 participants across 3 nodes, needing a majority of 2).
- **Linear Scaling:** Adding physical nodes scales compute power and I/O capacity concurrently, avoiding centralized storage bottlenecks.

---

## 3. Senate Governance vs. Partitioned Councils

The framework enforces a strict hierarchical separation between cluster-wide governance and partitioned application execution:

1. **Senate (Cluster Governance & Placement — Standard or Lazy Raft):** The singular cluster-wide governance entity backed by a cluster-wide consensus group managing cluster membership and the compact `CouncilId -> Electorate` routing directory. Cluster-wide node additions and removals on the Senate's consensus group are driven via `ElectorateChange` by an external cluster control plane or operator, while the Senate in turn acts as the membership authority governing each Council's `Electorate`.
2. **Councils (Partitioned Application State — Lazy Multi-Raft):** Independent domain units—each backed by its own Lazy Raft consensus group—to which the Senate delegates authority over specific partitions of application state, handling application messages, entity state replication, in-council entity passivation, and local state transitions within their co-located state machines.

### Fault Tolerance & Network Partitions

- **Senate Authority:** If a network partition isolates a `Node` (along with any `Senator` or `Council` `ConsensusParticipant`s it hosts) in a minority partition and transport health signals, reactive RPC failures, or an external cluster control plane report the node loss, the `Senate` (maintaining majority quorum elsewhere) reassigns affected council electorates in the majority partition. Any isolated `Senator` in the minority partition cannot form a `Senate` majority quorum and is therefore blocked from committing council topology changes, while excluded `Council` participants transition through retirement to quiescence (see [Participant Exclusion, Retirement Dynamics & Quiescence Protocol](lazy-multi-raft-consensus.md#1-participant-exclusion-retirement-dynamics--quiescence-protocol) and [Electorate Change Protocol & Response Semantics](lazy-multi-raft-consensus.md#5-electorate-change-protocol--response-semantics)).
- **Senate Electorate Sizing & Routing Replication Trade-off (Total vs. Bounded Senator Membership):**
  - *Total Senator Membership (Recommended Default for Small-to-Medium Homogeneous Clusters, $N \lesssim 50$):* Every node in the cluster hosts one voting `Senator`, replicating the compact cluster routing table (`CouncilId -> Electorate`) locally into every node's `Senator` `StateMachine`. Because consensus units are tracked strictly at the `CouncilId` level (hundreds to low thousands of councils rather than per-entity entries), council topology updates are infrequent, and Lazy Raft emits zero background heartbeat traffic, the overhead of replicating topology changes across all `Senator`s is negligible. All nodes can apply `CouncilResolver(entityId) -> CouncilId` locally to resolve the target council's `Electorate` without a directory hop and perform **Zero-RTT Routing**, directing client commands to the leader in a single network hop via each client's cached sticky leader hint (updating automatically via `RedirectTo` if leadership has moved).
  - *Bounded Senate Electorate & Council-Only Nodes (Large, Multi-Zone, or High-Churn Clusters):* Because `Senate` membership and `Council` membership are orthogonal `Electorate`s, larger clusters ($N \gtrsim 50\text{–}100$), asymmetric multi-zone deployments, or auto-scaling worker tiers can cap the `Senate`'s `Electorate` to a balanced subset of dedicated or co-hosted `Senator` nodes (e.g., 7–25 across failure domains) while running **Council-only nodes** that host only `Council` `ConsensusParticipant`s. This bounds $O(N)$ `Senate` replication/election fan-out, prevents elastic worker churn from serializing `Senate` `ElectorateChange` transitions, and avoids skewing failure-domain quorum majorities. Council-only nodes maintain a simple local `CouncilId -> Electorate` routing cache populated on demand from `Senator`s and refreshed upon stale redirects or evictions (similar to Akka Cluster Sharding's lazy location cache).
  - *Quorum Response Latency Analysis:* Under standard Raft, scaling quorum size (\(N/2 + 1\)) is assumed to degrade write latency. However, because the leader dispatches replication requests in parallel over non-blocking NIO channels, quorum latency is governed by **Order Statistics** (specifically the distribution of the median value). The leader does not wait for the slowest node, but for the \( (N/2 + 1)\)-th node. As \(N\) scales within the moderate-cluster envelope, the availability of competing healthy nodes mitigates tail-latency spikes, keeping quorum response time nearly constant.
  - *Availability and Blast Radius:* Relying on an undersized fixed subset of nodes (e.g., a 5-node `Senate` in a 49-node cluster) creates a small failure threshold where losing 3 of those 5 nodes halts the `Senate` even while dozens of other nodes remain healthy. By contrast, configuring all nodes as voting `Senator`s in a 49-node cluster requires 25 simultaneous failures to halt the `Senate` (and bounded multi-zone `Senate`s in larger clusters can be sized to match the cluster's target fault-domain tolerance).

---

## 4. Agnostic Persistence via Inversion of Control (IoC)

The framework strictly separates the consensus engine's durability mechanism from the user's business state, allowing application developers to employ any embedded database engine (such as RocksDB, SQLite, or LMDB) as long as it is
co-located on the node.

```
+------------------------------------------------------------+
|                  Matrix Runtime Framework                  |
+------------------------------------------------------------+
       |                                             |
       v (Storage SPI: Workspace)                    v (Application SPI: StateMachine)
+----------------------------+               +----------------------------+
| Consensus Log (WAL)        |               | State Machine (State)      |
| Exclusive to Framework     |               | Defined by Application     |
| (Raw record buffer & meta) |               | (Domain state & snapshots) |
+----------------------------+               +----------------------------+
```

### Separation of Concerns: Storage SPI vs. Consensus State Machine

To prevent storage implementations from having to duplicate complex consensus logic, the framework enforces a strict architectural boundary between storage I/O and consensus invariant verification:

1. **Storage SPI (`Workspace`):** An unopinionated, sequential storage interface provided by the host environment or tests. It provides primitive I/O operations: appending raw records, truncating suffixes on log conflict, truncating
   prefixes on compaction, and storing term/vote metadata and serialized snapshots. It remains completely oblivious to Raft invariants, term validation, or membership mechanics
   (see [Storage SPI Contract & Persistence Boundary](lazy-multi-raft-consensus.md#ii-storage-spi-contract-workspace--storage--persistence-boundary)).
2. **Consensus State Machine (`PrimaryState`):** The internal consensus component that enforces Raft invariants: validating Log Matching properties, orchestrating log fusion, tracking electorate changes across log and snapshot boundaries,
   and managing volatile commit indices (see [Decoupled Mutation Contract & Causal State Synchronization](lazy-multi-raft-consensus.md#6-decoupled-mutation-contract--causal-state-synchronization)).

By pushing all Raft invariants into the consensus state machine, custom storage implementers only need to implement raw record storage and truncation without handling array-copy conflict resolution or retrospective configuration discovery.

### Delegation of Client Command Deduplication to the State Machine

The consensus engine treats client commands as opaque payloads, strictly limiting its responsibility to durable ordering, quorum replication, and commit index advancement. Monotonic request sequencing, per-client deduplication, freshness
ordering, and retry filtering are decoupled from the consensus log and delegated to the application-level state machine.

This architectural boundary is necessitated by log compaction: once committed log entries are compacted and truncated past snapshot boundaries, the consensus log buffer no longer retains historical client entries to evaluate client-specific
sequence freshness or detect replayed commands. Because client session state and sequence watermarks are maintained within the application state machine, deduplication state is naturally captured across snapshots and transferred during
snapshot installation without coupling the storage SPI to application identity schemas
(see [Application State Machine SPI & Deduplication Boundaries](lazy-multi-raft-consensus.md#iii-application-state-machine-spi-statemachine--deduplication-boundaries)).

---

## 5. Architectural Trade-off Summary

| Characteristic       | Traditional Frameworks (Akka / Orleans)                  | Matrix Lazy Multi-Raft Framework                                  |
|:---------------------|:---------------------------------------------------------|:------------------------------------------------------------------|
| **Idle Load**        | High (constant background Gossip & Heartbeats)           | Zero (no-traffic background quiescence)                           |
| **Failover Pattern** | Storm-inducing (simultaneous cluster-wide elections)     | Progressive (triggered on-demand per council upon client command)     |
| **Data Locality**    | Network-bound (external database queries over TCP)       | Co-located (local reads via memory/IPC in microsecond latencies)      |
| **Consistency**      | Often Eventual Consistency or CRDTs                      | Strong Consistency (Linearizable) per council                         |
| **Scaling Cost**     | Quadratic coordination bottleneck (\(O(N^2)\) crosstalk) | Linear (independent council quorums, zero crosstalk between councils) |

---

## 6. Runtime Integration & Component Relationships

The framework ties together distinct foundation modules to achieve deterministic distributed execution:

- **Single-Threaded Execution (`sequencer/core`):** Every consensus participant and council state machine executes strictly within a dedicated single-threaded sequencer ([`Doer`](sequencer-core.md)) using causal promises for ordered mutations ([CausalFence and the Decoupled Mutation Contract](adr-causal-fence-state-synchronization.md)). This eliminates thread synchronization, locks, and actor re-entrancy bugs on the hot path.
- **Actor Runtime (`nexus/core`):** Each node runs a node-local **`NodeParticipantHost`** actant supervisor (alongside service delegates structured via the [Service and Component Definition Module (SDM/CDM) Patterns](adr-component-definition-module-pattern.md)) that starts, supervises, passivates, and dismantles the `ConsensusParticipant` instances hosted on that node (both its optional `Senator` and its `Council` participants), binds each participant to its per-drive `WalEngine` (`WalStreamId`) and co-located `StateMachine`, and reacts to `Senate` placement updates.
- **Binary Serialization (`serialization`):** Compile-time macro-derived binary codecs (`Serializer` / `Deserializer`), VLQ framing, `ProtocolVersion` schema evolution, reference deduplication, and strict out-of-line `ByteSource` capability hooks (`ByteSourceWriter` / `ByteSourceReader`), shared across both network transport and durable WAL persistence without coupling persistence to sockets or actor runtimes.
- **NIO.2 Framed Channel Transport (`channel/nio2`):** Consensus-agnostic non-blocking NIO.2 TCP framing channels (`readren.channel.nio2`: `PipelinedTransmitter`, `Receiver`, `DualEndedCircularStorage`, `ChannelIoWatchdogMonitor`, `CoarseClock`), depending solely on `common` and `serialization`.
- **Cluster Transport Bridge (`consensus/nio2-cluster-bridge`):** Consensus RPC framing, handshaking, correlation tracking, and asynchronous peer/client connection lifecycles (`readren.consensus.bridge.nio2`) built over `channel/nio2` and `serialization` without polling.
- **Consensus Engine (`consensus`):** Individual `Council` members and the cluster-wide `Senate` execute the reactive protocol defined in the [Lazy Raft Consensus Protocol Specification](lazy-multi-raft-consensus.md).
