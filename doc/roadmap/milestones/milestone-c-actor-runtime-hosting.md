---
type: "Milestone"
id: "M-C"
title: "Actor Runtime Supervised Hosting"
status: "TODO"
progress_percentage: 0
target_modules: ["nexus/core", "consensus"]
prerequisites: ["single-group-consensus-engine"]
timestamp: "2026-12-16T19:14:00Z"
---

# Milestone C: Actor Runtime Supervised Hosting (`consensus` &harr; `nexus/core`)

**Status**: `[TODO]` | **Progress**: 0% | **Target Modules**: `nexus/core`, `consensus` | **Parent Roadmap**: [Matrix System Architecture Roadmap](../index.md)

---

## 1. Objective & Architectural Value

- **Objective**: Package the consensus participant into a supervised lifecycle host actant within `nexus/core` using the Component Definition Module (CDM) pattern.
- **Architectural Value**: Formalizes lifecycle management, failure supervision, coordinated teardown, and quiescence handling for consensus participants as first-class citizens of the Matrix actor runtime, bridging consensus execution to the actant supervision tree while keeping client command submission decoupled via `ClusterCommandClientSdm`.

---

## 2. Scope & Deliverables

### In-Scope

- **Consensus Actant Behavior**: Create a lifecycle-focused actant behavior (`Behavior` in `nexus/core`) wrapping `ConsensusParticipantSdm`, binding `ConsensusParticipantSdm.sequencer` to the hosting `Actant.doer` and restricting its mailbox protocol to Nexus `Signal`s and internal lifecycle/fault events.
- **Supervision & Failure Handling**: Map consensus crash and quiescence events (`onBecameQuiesced`, persistent storage exceptions, unrecoverable bridge faults) to actant supervisor directives (`Restart`, `Stop`, `Escalate`) and deterministic teardown (`ClusterBridge.removeBound()`, `Workspace`, and `StateMachine` cleanup).
- **Supervision Test Suite**: Validate actant supervision tree behavior under simulated consensus crashes, quiescence, restarts, and cascading teardown.

### Out-of-Scope

- Network serialization (handled in Milestone M-A).
- Client command routing, retries, and submission (handled directly by client actants via `ClusterCommandClientSdm` / `Nio2ClusterCommandClientSdm`, or a hybrid local-shortcut `CommandClientTransport`, rather than through `ConsensusParticipantActant`'s mailbox).
- Multi-raft sharding coordination (handled in Milestone M-D).

---

## 3. Dependencies & Prerequisites

- **Upstream Prerequisite**: Complete and verified single-group consensus state machine (`ConsensusParticipantSdm`).
- **Downstream Dependents**: Milestone M-D (Multi-Raft Sharding & Control Plane Coordinator).

---

## 4. Detailed Work Breakdown

- [ ] Design the narrow lifecycle and supervision protocol for `ConsensusParticipantActant` (Nexus `Signal`s and internal consensus lifecycle/fault events only; no `ClientCommand` mailbox ingress).
- [ ] Implement `ConsensusParticipantActant` behavior module in `nexus/core` binding `ConsensusParticipantSdm.sequencer` to the hosting `Actant.doer`.
- [ ] Implement supervision hooks translating quiescence (`onBecameQuiesced`) and unrecoverable storage or bridge failures to actant lifecycle directives and deterministic resource cleanup.
- [ ] Implement unit and integration tests verifying actant supervision, restart, quiescence handling, and graceful teardown.

---

## 5. Acceptance Criteria & Verification

1. Consensus participants can be spawned, supervised, and stopped through `Nexus` and `ActantCore` APIs.
2. Lifecycle signals and consensus state transitions share the hosting actant's single-threaded `doer` (`sequencer`) without blocking the host worker thread, while client command submission remains decoupled via `ClusterCommandClientSdm`.
3. Unhandled persistence failures cleanly trigger actant supervisor recovery strategies without leaking file handles or memory.

---

## 6. References

- [Multi-Raft System Architecture: Runtime Integration](../../architecture/system-architecture.md#6-runtime-integration--component-relationships)
- [Service and Component Definition Module (SDM/CDM) Patterns](../../architecture/adr-component-definition-module-pattern.md)
- [ActantCore Source Code](file:///C:/Projects/tools/matrix/nexus/core/src/main/scala/core/ActantCore.scala)
- [Nexus Source Code](file:///C:/Projects/tools/matrix/nexus/core/src/main/scala/core/Nexus.scala)
- [ClusterCommandClientSdm Source Code](file:///C:/Projects/tools/matrix/consensus/core/src/main/scala/ClusterCommandClientSdm.scala)
