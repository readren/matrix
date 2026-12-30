---
type: "Backlog"
id: "H-OPT"
title: "Host Runtime & Application Workflow Conventions Backlog"
status: "DEFERRED"
priority: "Post-M-C/M-D / Opt-In Application Convenience (non-blocking for M-B, M-C, and M-D)"
target_modules: ["nexus/core", "consensus"]
prerequisites: ["M-C", "M-D"]
timestamp: "2026-12-20T15:46:00Z"
---

# Host Runtime & Application Workflow Conventions Backlog (`nexus/core`, `consensus`)

**Status**: `[DEFERRED]` | **Scope**: Optional host-layer conventions and reusable workflow primitives layered above `ConsensusParticipantSdm` | **Parent Roadmap**: [Matrix System Architecture Roadmap](index.md)

This track consolidates optional host-layer integration patterns and reusable application-runtime conveniences built strictly on top of `ConsensusParticipantSdm`, [Milestone C: Actor Runtime Supervised Hosting](milestones/milestone-c-actor-runtime-hosting.md), and [Milestone D: Multi-Raft Councils & Senate Governance](milestones/milestone-d-multi-raft-sharding.md). None of these items modify `consensus/core` protocol safety, `Storage`, or Milestone B's WAL persistence engine, and none block Milestones M-B, M-C, or M-D.

---

## 1. Deterministic External Side Effects & Autonomous Saga Resumption

- [ ] `[Workflow / Outbox Liveness]` **Outbox-Aware Autonomous Saga Resumption Convention (`OutboxWorker` & Pending-Work Liveness Hook)**: Provide an optional, reusable host-layer convention for deterministic external-service workflows and multi-step sagas (such as coordinating external HTTP/RPC services without performing non-deterministic external I/O inside `StateMachine.applyClientCommand` or blocking `DecoupledApplierRun`). Under the Transactional Outbox pattern, a Council's `StateMachine` atomically persists domain transitions alongside pending outbox tasks (tagged with deterministic idempotency keys), while a non-authoritative leader-side `OutboxWorker` executes outbound calls asynchronously off-sequencer and submits deterministic completion commands back via `ClusterCommandClientSdm`. Because Lazy Raft eliminates background heartbeats and autonomous follower election timers, a leader crash while `outbox.nonEmpty` would otherwise pause in-flight sagas until an external client retries or polls. Implementing this optional host-layer convention must satisfy the following invariants:
  - **Zero Consensus Core Coupling:** Require zero changes to `consensus/core` replication, `Storage`, or `Workspace`; wire `OutboxWorker` acyclically via `ConsensusParticipantSdm.NotificationListener` (`onBecameLeader`, `onAbdicating`, `onRoleLeft`, `onCommitIndexChanged`, `onCommandApplied`) and a read-only outbox query view on `StateMachine` sharing the Council member's `sequencer`.
  - **Strict Lazy Raft Quiescence Preservation:** Councils with `outbox.isEmpty` must incur strictly zero background timers, health probes, or network traffic.
  - **Pending-Work-Scoped Follower Liveness Trigger:** Strictly while `outbox.nonEmpty` on a hosted follower, monitor leader-connection drop notifications from `consensus/nio2-cluster-bridge` (or a coarse watchdog armed exclusively while `outbox.nonEmpty`) to trigger a reactive Lazy Raft discovery/election so a surviving member assumes leadership autonomously without waiting for external client polling.
  - **Takeover Catch-Up & Raft §5.4.2 Anchoring:** Upon `onBecameLeader`, defer the single takeover scan of `pendingOutboxTasks()` until `highestAppliedCommandIndex >= commitIndex` (submitting a current-term no-op/advance anchor if woken solely for outbox recovery so prior-term entries achieve commitment under Raft §5.4.2), and dispatch only tasks not already in `inFlightTaskIds`.
  - **Leader-Generation Fencing & Idempotent State Guards:** Increment a local `leaderGeneration` counter on leadership entry and exit (`onAbdicating` / `onRoleLeft`), cancelling pending external backoff timers and dropping stale async HTTP completions on abdication, while relying on deterministic idempotency keys externally and `outbox.contains(taskId)` guards inside `StateMachine.applyClientCommand` to absorb duplicate completion commands safely.
