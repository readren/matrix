---
type: "Milestone"
id: "M-D"
title: "Multi-Raft Councils & Senate Governance"
status: "BLOCKED"
progress_percentage: 0
target_modules: ["consensus", "nexus/*"]
prerequisites: ["M-A", "M-B", "M-C"]
timestamp: "2026-12-21T20:12:00Z"
---

# Milestone D: Multi-Raft Councils & Senate Governance

**Status**: `[BLOCKED]` | **Progress**: 0% | **Target Modules**: `consensus`, `nexus/*` | **Parent Roadmap**: [Matrix System Architecture Roadmap](../index.md)

---

## 1. Objective & Architectural Value

- **Objective**: Implement the per-node `NodeParticipantHost`, the cluster-wide `Senate` governance group, and the Zero-RTT routing layer specified in Sections 2, 3, and 6 of the [Multi-Raft System Architecture](../../architecture/system-architecture.md).
- **Architectural Value**: Unlocks horizontal scalability, actor-level concurrency, and blast-radius isolation. Organizes partitioned application consensus around independent Lazy Raft **Councils** (`CouncilId`) governed by the cluster-wide **Senate** while routing entities through a pure, static, dependency-free `CouncilResolver(entityId) -> CouncilId` (one fixed-size hash-sharded council pool per entity type with in-council entity passivation, plus statically addressed size-`1` dedicated councils for subsystems or singleton aggregates, excluding dynamic runtime per-entity overrides), activating passivated or leaderless councils reactively on demand via "First-Stitch" recovery when client commands arrive while maintaining zero background idle load.

---

## 2. Scope & Deliverables

### In-Scope

- **Senate (Cluster Governance & Placement)**: Singular cluster-wide governance entity backed by a Lazy Raft consensus group of `Senator`s (its `ConsensusParticipant`s) managing the compact `CouncilId -> Electorate` council directory, cluster membership, and topology versioning.
- **Routing Replication & Council-Only Node Cache**: Replicate `CouncilId -> Electorate` placement tables directly to every node hosting a `Senator` (the default Total Senator Membership topology for small-to-medium homogeneous clusters) and support a simple on-demand local routing cache populated from `Senator`s for Council-only nodes in bounded-`Senate` deployments, enabling local `CouncilResolver` resolution and Zero-RTT routing to council leaders via each client's sticky leader hint.
- **Static Entity-to-Council Resolution (`CouncilResolver`)**: Provide a pure, stateless, dependency-free `CouncilResolver(entityId) -> CouncilId` placement SPI driven strictly by static configuration above the consensus and persistence layers, supporting one fixed-size hash-sharded council pool per entity type (such as 10–12 times the target maximum node count per entity type) with independent in-council entity passivation, plus statically addressed size-`1` dedicated councils for subsystems or singleton aggregates (excluding dynamic runtime per-entity overrides).
- **Per-Node Participant Host (`NodeParticipantHost`)**: Node-local `nexus/core` supervisor running on each cluster node managing the lifecycle of dormant vs. active hosted `ConsensusParticipant`s (its optional `Senator` and its `Council` participants), mapping the `Senate`'s consensus group and each `CouncilId` onto disjoint `WalStreamId`s, discovering existing stream-to-drive bindings via each `WalEngine.recoveredStreamIds` on startup, and binding each participant's `DurableWorkspace` / `DurableStorage` handles to its assigned per-WAL-device group-committing `WalEngine` delivered in [Milestone M-B](milestone-b-durable-storage-engine.md) (achieving cross-stream `fsync` amortization per physical WAL drive with zero changes to `consensus/core`).
- **Reactive "First-Stitch" Activation**: Implement on-demand council activation that pauses arriving client commands on leaderless councils and executes them immediately upon new leader coronation.
- **Council Blast Radius Isolation**: Verify that partitions, heavy I/O load, or failures within Council A do not impact concurrent operation of Council B, supporting physical isolation of dedicated Raft WAL devices from co-located `StateMachine` database storage (and multi-drive WAL isolation across independent `WalEngine` instances) so DB compactions or single-drive faults do not induce cluster-wide Raft `fsync` stalls.

### Out-of-Scope

- Cross-council distributed transactions (two-phase commit across distinct councils).

---

## 3. Dependencies & Prerequisites

- **Upstream Prerequisites**:
    - Milestone M-A: Physical Network Transport Bridge (enables multi-node RPC replication).
    - Milestone M-B: Durable Co-located Storage Engine (enables `WalStreamId`-tagged WAL persistence, cross-stream `fsync` group commit, and crash recovery).
    - Milestone M-C: Actor Runtime Supervised Hosting (enables hundreds to thousands of council actants in memory).
- **Downstream Dependents**: Production Multi-Raft Application Framework release.

---

## 4. Detailed Work Breakdown

- [ ] Design the `Senate` state machine and compact `CouncilId -> Electorate` council directory schema.
- [ ] Define the pure, static `CouncilResolver(entityId) -> CouncilId` routing SPI supporting one fixed-size hash-sharded council pool per entity type (with in-council entity passivation) and statically addressed size-`1` dedicated councils.
- [ ] Implement total routing directory replication across cluster nodes for Zero-RTT dispatch.
- [ ] Implement `NodeParticipantHost` managing hosted `ConsensusParticipant` lifecycles, dormant instantiations, `WalEngine` (`WalStreamId`) bindings, and quiescent disposal.
- [ ] Implement reactive "first-stitch" recovery pausing client commands during on-demand elections.
- [ ] Implement client-side router directing commands to council leaders based on local routing tables.
- [ ] Create cluster simulation tests verifying council blast-radius isolation under heavy load and node failures.

---

## 5. Acceptance Criteria & Verification

1. Council topology changes replicated via the `Senate` propagate to all nodes, enabling single-hop client command delivery.
2. Inactive councils consume zero CPU and background network traffic while dormant.
3. Arriving client commands to dormant councils seamlessly trigger on-demand elections and execute without client-side retry errors.
4. Total failure or partition of a single council has zero observable impact on the throughput or latency of adjacent councils.

---

## 6. References

- [Multi-Raft System Architecture: Architectural Pillars](../../architecture/system-architecture.md#2-architectural-pillars-of-the-lazy-multi-raft-framework)
- [Multi-Raft System Architecture: Senate Governance vs. Partitioned Councils](../../architecture/system-architecture.md#3-senate-governance-vs-partitioned-councils)
- [Lazy Raft Consensus Protocol Specification: Reactive Election Architecture](../../architecture/lazy-multi-raft-consensus.md#i-multi-phase-reactive-election-architecture)
