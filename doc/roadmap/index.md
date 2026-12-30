---
type: "Index"
title: "Matrix System Architecture Roadmap"
description: "Central dashboard, architectural alignment matrix, gap analysis, dependency graph, and milestone tracker for transitioning Matrix to a production-grade Multi-Raft application runtime."
tags: [ "roadmap", "index", "consensus", "cluster", "nexus" ]
timestamp: "2026-12-29T23:45:00Z"
---

# Matrix System Architecture Roadmap

This bundle establishes the operational roadmap, architectural gap analysis, milestone specifications, and dependency graph for transitioning the Matrix framework from a verified single-council consensus prototype to a production-grade distributed Multi-Raft application runtime as specified in the [Multi-Raft System Architecture](../architecture/system-architecture.md).

---

## 1. Architectural Alignment Matrix

The following matrix compares each architectural pillar and invariant defined in the [Multi-Raft System Architecture](../architecture/system-architecture.md) against the current implementation in the codebase.

| Architectural Pillar / Subsystem          | Specified Architecture in OKF                                                                                                              | Current Codebase Implementation                                                                                                     | Status                           |
|:------------------------------------------|:-------------------------------------------------------------------------------------------------------------------------------------------|:------------------------------------------------------------------------------------------------------------------------------------|:---------------------------------|
| **Deterministic Sequencing**              | Single-threaded actor execution using causal promises and mutation barriers.                                                               | Implemented via `Doer` and `CausalFence` in `sequencer/core`.                                                                       | **Complete (100%)**              |
| **Reactive Lazy Consensus**               | Heartbeat-less, zero-idle load, on-demand `HowAreYou` discovery, pre-vote ballot election, centralized command applier, follower parity.   | Fully implemented in `ConsensusParticipantSdm`; verified with property tests in `ConsensusParticipantSdmSyncTest`.                  | **Complete (100% Core Logic)**   |
| **Cluster Network Transport**             | Non-blocking NIO2 asynchronous socket channels, pipelined frame transmitters (`PipelinedTransmitter`), and handshaking.                  | Production bridge implemented in `Nio2ClusterBridgeCdm` (`consensus/nio2-cluster-bridge`) using `PipelinedTransmitter` (superseding the legacy `SequentialTransmitter` / `Transmitter` pair). All Milestone M-A deliverables—consensus/client RPCs, correlation tracking, version negotiation, trailing stream `ByteSource` transfers, correctness/concurrency defects (Category 1: C1-C9), state hoisting (O1), `FileByteSink` small-write coalescing (O4), `BufferByteSink` heap allocation / buffer injection (O5), Category 3 hygiene/forwarder-removal/`RingLength` asymmetric TX/RX config, documentation/comment integrity (Category 4), test hardening (Category 5), and Category 6 adaptive `RecordBatchEncodingStrategy` / exact-size `ByteSource` batch streaming—are completed. Non-blocking optimizations (O3, O6, O7, pooled `ByteSink.Allocator` O8), leader broadcast `EncodedRecordBatch` reuse across followers, elastic streaming pool governance, and legacy transmitter decommissioning are tracked separately in [Transport Optimization & Cleanup Backlog](backlog-transport-optimizations.md). | **Complete (100% M-A)**          |
| **Co-located Persistence**                | Decoupled Storage SPI (`Workspace`) co-located with compute, handling prefix/suffix truncation, raw WAL appends, and snapshot persistence. | Implemented in `consensus/nio2-persistence` (`engine.WalEngine` with modular `private[engine]` collaborators, `SnapshotStore`, `ManagedSnapshotByteSource`, `WalSliceByteSource`, and `Nio2PersistenceCdm` over `ConsensusStorageCdm`) with `WalStreamId`-multiplexed group-commit `fsync`, zero idle I/O, automatic `ByteSource` command re-anchoring, dormant-stream WAL relocation, and `STREAM_PURGED` decommissioning; verified across unit, property, crash-injection, audit regression, 3-node consensus integration, and real OS process-kill tests. | **Complete (100% M-B)**          |
| **Supervised Actor Runtime**              | Per-node `NodeParticipantHost` supervisors, workers, and delegates managed as supervised actants structured via Component Definition Modules. | Core actor runtime exists in `ActantCore` and `Nexus` (`nexus/core`), but consensus participants are unhosted.                      | **Partial (30% Engine Only)**    |
| **Multi-Raft Councils & Entity Sharding** | Independent Lazy Raft `Council`s (`CouncilId`) with pure, static `CouncilResolver(entityId) -> CouncilId` placement (one fixed-size hash-sharded council pool per entity type with in-council entity passivation plus statically addressed size-`1` dedicated councils for subsystems or singleton aggregates) and blast radius isolation. | Not implemented. Codebase only hosts a single council instance. No `NodeParticipantHost`, activation manager, or routing layer.     | **Unimplemented (0%)**           |
| **Senate Governance & Routing**           | Cluster-wide `Senate` managing cluster membership and `Council` electorates with total routing replication (Zero-RTT electorate resolution plus sticky leader hints). | Not implemented. No Senate state machine or council directory replication.                                                          | **Unimplemented (0%)**           |

---

## 2. Current Architectural Gap Analysis

The consensus engine has achieved mathematical and algorithmic correctness under isolated single-council deterministic simulation. However, three foundational gaps prevent this engine from operating as a production distributed runtime:

1. **Physical Transport Streaming Gap [RESOLVED — OPTIONAL TUNING DEFERRED]**: All correctness defects (C1-C9), baseline memory/I/O optimizations (O1/O4/O5), Category 3 hygiene/forwarder/`RingLength` cleanups, and Category 6 adaptive `RecordBatchEncodingStrategy` and `ByteSource` batch streaming are resolved in Milestone M-A. Non-blocking throughput optimizations (`O3`, `O6`, `O7`, pooled `ByteSink.Allocator` `O8`), leader broadcast `EncodedRecordBatch` reuse across followers, elastic multi-council pool governance, and legacy transmitter pair removal evaluation are tracked independently in [Transport Optimization & Cleanup Backlog](backlog-transport-optimizations.md) and do not block Milestones M-B, M-C, or M-D.
2. **Physical Persistence Gap [RESOLVED]**: Completed in Milestone M-B (`consensus/nio2-persistence`). The `WalStreamId`-multiplexed per-WAL-device group-commit `WalEngine`, atomic `SnapshotStore`, `DurableWorkspace`, and `DurableStorage` (`Nio2PersistenceCdm`) implement physical durability, suffix/prefix truncation, zero-copy `WalSliceByteSource` command re-anchoring, dormant-stream WAL relocation, `STREAM_PURGED` decommissioning, and crash recovery without modifying `consensus/core`.
3. **Multi-Raft & Lifecycle Orchestration Gap**: The architecture requires hosting hundreds to thousands of dormant or active Lazy Raft councils (serving millions of passivated domain entities via pure, static `CouncilResolver` placement) that activate on demand upon client command arrival ("first-stitch" recovery). Currently, there is neither an actor lifecycle bridge connecting consensus participants to `nexus/core` nor a `NodeParticipantHost` multiplexing inbound requests and lifecycles across multiple hosted `ConsensusParticipant`s.

---

## 3. Implementation Dependency Graph & Execution Paths

The following graph illustrates the structural dependencies between implementation milestones:

```mermaid
graph TD
    Current["Verified Single-Council State Machine (ConsensusParticipantSdm)"]
    MA["Milestone A: Physical Network Transport Bridge (consensus/nio2-cluster-bridge)"]
    MB["Milestone B: Durable Co-located Storage Engine (Workspace SPI)"]
    MC["Milestone C: Actor Runtime Supervised Hosting (nexus/core)"]
    MD["Milestone D: Multi-Raft Councils & Senate Governance"]
    Current --> MA
    Current --> MB
    Current --> MC
    MA --> MD
    MB --> MD
    MC --> MD
```

### Viable Execution Paths

- **Path 1 (Network-First: M-A &rarr; M-B &rarr; M-C &rarr; M-D)**: Connects `consensus` to the NIO.2 channel transport (`consensus/nio2-cluster-bridge` + `serialization`) first. Enables multi-process distributed testing across physical loopback/network nodes early, proving serialized RPCs over TCP before introducing disk I/O.
- **Path 2 (Storage-First: M-B &rarr; M-A &rarr; M-C &rarr; M-D)**: Implements the durable `Workspace` first. Proves physical durability, restart recovery, suffix truncation, and snapshot persistence on disk using the deterministic test
  harness before introducing network non-determinism.
- **Path 3 (Concurrent Foundation: [M-A + M-B] &rarr; M-C &rarr; M-D)**: Develops the network bridge and storage engine concurrently, as they are fully decoupled via explicit SPI boundaries (`ClusterBridge` and `Workspace`).

---

## 4. Milestone Status Dashboard

| Milestone ID | Title                               | Target Modules               | Status      | Primary Prerequisite                   | Details                                                             |
|:-------------|:------------------------------------|:-----------------------------|:------------|:---------------------------------------|:--------------------------------------------------------------------|
| **M-A**      | Physical Network Transport Bridge   | `serialization`, `channel/nio2`, `consensus/nio2-cluster-bridge`, `consensus/core` | `[COMPLETED]` (100%) | Single-Council Consensus Engine (Passed)          | [Specification](milestones/milestone-a-network-transport-bridge.md) |
| **M-B**      | Durable Co-located Storage Engine   | `consensus/nio2-persistence`, `serialization`, `common`            | `[COMPLETED]` (100%) | Single-Council Consensus Engine (Passed)          | [Specification](milestones/milestone-b-durable-storage-engine.md)   |
| **M-C**      | Actor Runtime Supervised Hosting    | `nexus/core`, `consensus`                                          | `[TODO]`             | Single-Council Consensus Engine (Passed)          | [Specification](milestones/milestone-c-actor-runtime-hosting.md)    |
| **M-D**      | Multi-Raft Councils & Senate Governance | `consensus`, `nexus/core`                                      | `[BLOCKED]`          | Milestones M-A, M-B, and M-C                      | [Specification](milestones/milestone-d-multi-raft-sharding.md)      |
| **T-OPT**    | Transport Optimization & Cleanup    | `common`, `serialization`, `channel/nio2`, `consensus/nio2-cluster-bridge`         | `[DEFERRED]`         | Milestone M-A (Passed); non-blocking for M-B/C/D  | [Backlog](backlog-transport-optimizations.md)                       |
| **C-OPT**    | Consensus, Storage Write & Leader Distribution Optimizations | `consensus/core`, `consensus` | `[DEFERRED]` | Milestone M-B (Passed); non-blocking for M-B/C/D | [Backlog](backlog-consensus-optimizations.md) |
| **H-OPT**    | Host Runtime & Application Workflow Conventions | `nexus/core`, `consensus` | `[DEFERRED]` | Milestones M-C and M-D; non-blocking for M-B/C/D | [Backlog](backlog-host-runtime-conventions.md) |

---

## 5. Potential Future Convenience Features

This section catalogs architectural enhancements, specialized adapters, and convenience features that provide concrete performance, ergonomics, or determinism advantages under advanced deployment topologies, but are deferred until concrete consumer components require them:

- **Consensus Snapshot Concurrency Governor & Elastic Transport Streaming Pool**: Relocated alongside Optimization `O8` (`Pooled ByteSink.Allocator`) into the [Transport Optimization & Cleanup Backlog](backlog-transport-optimizations.md) so multi-council concurrency governance ( $K$ concurrent transfers) and node-wide direct/heap buffer pooling are designed together once Multi-Raft council coordination (`M-D`) establishes council concurrency bounds.
- **Profiling-Driven Consensus Write & Leader Distribution Optimizations (Intra-Council Command Batching, Opt-In `persistedIndex` Pipelining, Rendezvous-Hashed Per-Council Tie-Breaking & Event-Driven Voluntary Leadership Transfer)**: Tracked in the [Consensus, Storage Write & Leader Distribution Optimization Backlog](backlog-consensus-optimizations.md) (`C-OPT`) so `consensus/core` retains its single-watermark `Storage.save` durability contract through Milestones M-B and M-D while keeping single-council write optimizations and multi-council leader load-distribution optimizations cleanly tracked as post-M-B/M-D candidates.
- **Host Runtime & Application Workflow Conventions (Outbox-Aware Autonomous Saga Resumption)**: Tracked in the [Host Runtime & Application Workflow Conventions Backlog](backlog-host-runtime-conventions.md) (`H-OPT`) as an optional host-layer convention enabling in-flight transactional outbox sagas to resume autonomously after a leader crash without client polling while preserving zero idle load for Councils with empty outboxes.

---

## 6. Architectural References

- [Multi-Raft System Architecture](../architecture/system-architecture.md): Scalability analysis, USL framing, Senate governance vs. partitioned councils, and lazy consensus pillars.
- [Lazy Raft Consensus Protocol Specification](../architecture/lazy-multi-raft-consensus.md): Formal single-council state machine invariants, message specifications, and election mechanics.
- [CausalFence and Decoupled Mutation Contract](../architecture/adr-causal-fence-state-synchronization.md): Deterministic mutation barrier and ordered notification invariants.
- [Service and Component Definition Module (SDM/CDM) Patterns](../architecture/adr-component-definition-module-pattern.md): Standardized service decomposition architecture.
