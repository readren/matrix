---
type: "Concept"
title: "Lazy Raft Consensus Protocol Specification"
description: "Specification of the reactive, heartbeat-less single-council consensus state machine, covering role lifecycles, on-demand elections, dynamic membership, log compaction, and causal state synchronization."
tags: [ "user-guide", "consensus", "sequencer" ]
timestamp: "2026-12-30T17:30:00Z"
---

# Lazy Raft Consensus Protocol Specification

This document provides the formal architectural specification for the reactive, single-council **Lazy Raft** consensus protocol engine implemented in `consensus/core/src/main/scala/ConsensusParticipantSdm.scala`. For cluster-wide topology, Senate-to-Council governance separation, and Multi-Raft council architecture, see [Multi-Raft System Architecture](system-architecture.md). For verification harnesses and simulation models, see [Consensus Simulation & Test Framework](consensus-test-framework.md).

---

## 1. Participant Exclusion, Retirement Dynamics & Quiescence Protocol

When cluster membership changes, nodes removed from the active cluster topology must be safely transitioned from active consensus participation to complete network quiescence without violating linearizability or causing election deadlocks.

### I. Participant Role Lifecycle, Unanchored Joining & Electorate Transition Overview

A participant node in the consensus engine moves through distinct operational roles during its lifecycle:

```
[ Starting ]
     |
     +---> (Included in storage config) ---> [ Isolated ] ---> [ Candidate / Follower / Leader ]
     |                                                                      |
     +---> (Unanchored / not in config) ---> [ Joining ]                  | (Excluded by Sole Electorate Change)
                                                  |                         v
                                                  | (Included via Append) [ Retiring ]
                                                  v                         |
                                             [ Follower ]                   v
                                                                       [ Quiesced ] (Zero Network Load)
```

- **Active Roles (Leader, Follower, Candidate):** Process client commands, participate in leader elections, and replicate log entries.
- **Starting Role:** Initializes consensus state from local storage without requiring external knowledge of configuration indices. If the node's identifier is included in its latest recovered configuration, it transitions to `Isolated`. If
  unanchored (not included in local storage configuration), it transitions directly to `Joining`.
- **Joining Role (Unanchored Learner):** Operates as a passive, non-voting learner awaiting log replication. It does not solicit votes or participate in leader elections. Upon receiving replicated log records or a snapshot containing the
  electorate change that includes it, the joiner fuses the records into its local log, evaluates inclusion, and transitions directly to `Follower`.
- **Retiring Role:** Entered when a sole electorate change excludes the participant from the cluster. The participant stops proposing client commands and cannot win elections for subsequent terms. It remains active solely to catch up its
  local log to the excluding electorate entry.
- **Quiesced Role:** Terminal resting state where the participant halts all background network traffic, timers, and RPC handling.

---

### II. Retirement Replication Driver Architecture

When an electorate transition excludes one or more participants (moving from a joint electorate to a sole electorate), the leader initiates targeted replication processes (pipelines) to push records to the excluded participants until they
reach the retirement boundary (the SoleElectorateChange that excluded them).

- **Leader Push over Follower Pull:** The cluster leader actively drives replication to non-active participants. This eliminates the need for a pull-based `RetirementDriver` on the follower. Because the new leader relies on the cluster
  transport layer (via `ClusterBridge.getOtherProbableParticipants`) to discover all live nodes, it can spin up pipelines for any non-active nodes (including those excluded by past leaders). Consequently, an abdicating leader can safely
  tear down its own pipelines, knowing the new leader will pick up the slack.
- **Initial Retirement Driving on Takeover:** When a newly crowned leader takes over, its registry of active retirement drivers is initially empty. If the leader takes over under an already-committed configuration, it immediately initiates
  replication pipelines for all historical non-active nodes (`Universe \ Cnew`). If the leader assumes office during an uncommitted configuration transition (an uncommitted joint or sole electorate change), it must defer initializing
  retirement pipelines until that transition's sole electorate change is committed; upon that commitment, it must drive the retirement of all historical non-active nodes (`Universe \ Cnew`), rather than treating itself as an incumbent
  leader that only drives newly excluded peers (`Cold \ Cnew`). Subsequent configuration transitions occurring continuously within that leader's tenure only need to initiate pipelines for newly excluded peers (`Cold \ Cnew`), as earlier
  unquiesced retirees remain tracked in its registry.
- **Strict Upper Boundary (TargetIndexBound):** The pipeline restricts the logs sent to the participant strictly up to the log index of the excluding electorate change (`secIndex`).
- **LeaderCommit Clamping & Ghost Records:** When sending `AppendRecords`, the `leaderCommit` sent to the excluded participant MUST NEVER exceed the `secIndex`. If the retiring participant has unverified, trailing "ghost" records in its log
  (e.g., from a past term where it was active), an empty `AppendRecords` (bounded by `secIndex`) will not truncate them. If the leader sent a `leaderCommit > secIndex`, the participant would execute
  `commitIndex = min(leaderCommit, indexOfLastNewEntry)` and falsely commit its ghost records, corrupting its state machine. Therefore, `requestLeaderCommit` is tightly clamped.
- **Snapshot Fallback (Wiping Ghost Records):** If the leader's log has been compacted past the `secIndex`, it cannot send a `requestLeaderCommit <= secIndex` (as `getRecordTermAt` would throw an `IndexOutOfBoundsException`). Instead, the
  pipeline falls back to sending an `InstallSnapshot`. This safely resolves the dilemma: because the snapshot fully replaces the follower's log, all unverified trailing ghost records are wiped out. The follower safely adopts the verified
  state (which includes its own exclusion) and its `commitIndex` safely advances past `secIndex` without risking corruption.
- **Stateless Retiring Role:** The follower only transitions to the `Retiring` role *after* it has successfully committed the excluding electorate change. Because it has already committed its own exclusion, it has no need to process further
  records. Thus, the `Retiring` role is appropriately stateless and rejects all incoming `AppendRecords` or `InstallSnapshot` requests (unless they contain a new electorate change that re-includes it). This rejection signals the leader's
  pipeline to terminate.
- **Non-Fatal Pipeline Aborts (`GracefullyReleased`):** Background pipelines rely on `CausalFence` operations (like `causalAnchor()`). These operations can fail non-fatally with a `GracefullyReleased` exception if the role loses
  statefulness (e.g., the leader demotes). When this happens, the capture fails gracefully, and the replication pipeline silently and safely halts, recognizing that the leader role is shutting down.
- **Driver Lifecycle & Registry Cleanup:** The leader maintains an active tracking registry of all running retirement drivers. The pipeline is terminated and the participant is removed from tracking once it acknowledges that it has
  committed the excluding configuration change (e.g., by responding with an `AppendResult_Rejected` citing the `RETIRING` role).

---

### III. Quiescence Protocol & Convergence Preconditions

Quiescence authorization ensures that a retiring participant does not shut down prematurely before its peers have recognized its exclusion and authorized its departure.

- **Quiescence Authorization Flow:**
    1. Upon committing an excluding electorate change, the leader broadcasts quiescence authorization permissions (`PermitQuiesce`) to all excluded participants that have not been decommissioned due to unreachable retry exhaustion.
    2. Retiring participants acknowledge the permission and record the authorized electorate change index.
    3. If initial permission requests fail due to transient network drops, the leader retries permission delivery up to a configured retry limit before clearing remaining unacknowledged permissions.
- **Convergence Preconditions for Quiescence:** A participant in the `Retiring` role can transition to `Quiesced` if and only if the following conditions converge:
    1. **Role Eligibility:** The participant's current role is `Retiring`.
    2. **Outbound Pipeline & Authorization Encapsulation:** Active retirement log replication pipelines and outbound quiescence authorization tracking are strictly encapsulated within the `Leader` role lifecycle; because ghost leaders
       remain in office until all outbound quiescence permissions are acknowledged or retry limits are exhausted, all pipelines, wake-up retry tokens, permission tracking maps, and acknowledgment subscriptions terminate unconditionally upon
       leaving `Leader`, ensuring retiring participants are stateless and never harbor active or leaked drivers or unacknowledged permission tracking.
    3. **Permission Grant:** Explicit quiescence authorization has been granted by the cluster (received from an active leader, or self-authorized by a vanishing ghost leader once all peers have acknowledged or retries are exhausted).
    4. **Index Verification:** The authorized electorate change index is greater than or equal to the participant's excluding electorate index.
    5. **Vanishing Ghost Leader Term Immutability & Authoritative Higher-Term Handoff Invariant:** After the leader commits an empty sole electorate configuration change ($C_{\text{new}} = \emptyset$), becoming a vanishing ghost leader, a majority of $C_{\text{old}}$ participants that have not yet committed the excluding sole electorate change can still legally elect a successor leader in a higher term. To preserve Raft's Single-Leader-Per-Term invariant, a vanishing ghost leader's leadership term is strictly immutable: it must never forge or promote its term upon observing higher terms in discovery queries (`HowAreYou`), ballot solicitations (`RequestBallot`), or outbound replication responses, and must neither grant votes nor retire prematurely prior to learner convergence. Unlike a normal leader—which abdicates immediately upon observing any strictly higher term in those signals—a vanishing ghost leader abdicates only when an authoritative inbound `AppendRecords` or `InstallSnapshot` arrives from a strictly higher-term leader, preserving canonical Raft higher-term precedence without premature shutdown aborts from aborted elections or term-promotion collisions.
    6. **Stale-Term Committed-Prefix Ingestion Invariant:** To guarantee liveness and convergence of graceful cluster shutdown when an aborted or unsuccessful election inflates a lagging non-leading participant's persistent term above a vanishing ghost leader's term, a non-leading stateful participant (`Follower`, `Isolated`, or `Joining`) is permitted to ingest a lower-term `AppendRecords` or `InstallSnapshot` strictly when `leaderCommit` advances its local `commitIndex` and every carried record falls at or below `leaderCommit`. By non-Byzantine Raft State Machine Safety and Leader Completeness, committed prefixes cannot conflict with any higher-term committed history. Stale-term committed-prefix ingestion must never lower `currentTerm`, clear `votedFor`, truncate uncommitted suffix entries beyond `leaderCommit`, or adopt the stale sender as `Follower`.
    7. **Out-of-Band Leader Commit Absorption Invariant:** When a newly elected higher-term leader takes office while a prior leader has already committed a configuration change (and potentially retired a majority of $C_{\text{old}}$ peers, preventing the new leader from forming a current-term quorum under Raft §5.4.2), the active leader may advance its local `commitIndex` out-of-band without stepping down whenever either (a) a rejected inbound append carries a verified `(leaderCommit, termAtLeaderCommit)` matching its local log via Raft's Log Matching Property, or (b) an excluded peer responds to replication with `AppendResult_Rejected` indicating `RETIRING` at a term at or below the leader's term and an excluding sole electorate change index present in the leader's log. Advancing `commitIndex` reconciles the leader's active electorate, transitions it into the sole vanishing ghost leader of its term when excluded, and drives remaining retirement and quiescence authorizations to completion. Conversely, an unanchored `Joining` participant receiving a misaligned non-stale replication probe carrying unseen entries beyond `leaderCommit` defers out-of-band commit absorption and exclusion retirement until the leader rewinds and delivers the matching log suffix, preventing premature terminal quiescence against a historical excluding sole electorate change while catching up to a re-including configuration.

---

### IV. Retiring Participant Election StateInfo Invariant

- **Excluding-Electorate Index Bounding in StateInfo:** To prevent election deadlock during cluster electorate transitions, a participant in the retiring state must report the term and index of the excluding electorate change as its
  committed state information (`StateInfo`), even if its local log contains committed records at higher indices.
- **Election Deadlock Prevention:** Reporting post-exclusion log indices during election coordination would allow an excluded node with higher log indices to block active cluster members from achieving a decisive election outcome. Bounding
  the exposed state to the excluding electorate change ensures active participants can elect a valid leader without being blocked by retiring nodes.

---

### V. Per-Peer In-Flight Append Backpressure & Domain Result ADT

- **Monotonic Serial Generation:** Every append RPC emitted to a learner is tagged with a monotonically increasing serial number per peer.
- **Self-Healing Response Acknowledgement:** The leader tracks the highest acknowledged append serial number per peer. Processing a higher serial number automatically acknowledges all preceding in-flight requests for that peer.
- **In-Flight Bound Enforcement:** The difference between the last emitted append serial number and the last acknowledged append serial number defines the in-flight count. When this count reaches the configured threshold
  (`maxInFlightAppendsPerPeer`), further emissions to that peer are deferred.
- **Domain Outcome Safety:** Append RPC outcomes are explicitly typed as ADT variants (`Accepted`, `Rejected`, `SkippedDueToBackpressure`, `SkippedOutOfConfiguration`, `Failed`) eliminating magic-number status flags and heap-allocated error
  wrappers.
- **Backpressure Deferral Invariant:** Deferring an append request due to in-flight backpressure emits a `SkippedDueToBackpressure` domain result. Processing `SkippedDueToBackpressure` is a strict no-op on peer progress state, leaving
  pessimistic and optimistic replication indices completely unchanged.
- **Implicit Log-Range Batch Consolidation Under Backpressure:** The leader does not maintain a separate pending-command batch queue for replication. While per-peer emissions are deferred at or above `maxInFlightAppendsPerPeer` (or while an unreachable-peer retry timer is active), the leader continues adopting incoming client commands into its local log without advancing that peer's optimistic next-send index; once an in-flight append settles and opens a slot (or the retry timer fires), the replication driver slices the entire contiguous range from the peer's preserved next-send index through the current log tail into a single `AppendRecords` batch (or falls back to `InstallSnapshot` with trailing records if log compaction has overtaken that index).
- **Per-Command Local Persistence Granularity:** Batch consolidation applies solely to outbound peer replication RPCs; the leader still appends and persists each incoming client command individually through `CausalFence`-serialized `Workspace` saves before driving replication pipelines.

---

## 2. Commitment, Universal Log Fusion & Log Compaction Safety Invariants

### I. Strict Commitment Verification Before State Machine Application

- **Uncommitted Entry Barrier:** A leader must never apply a command record to its state machine, respond success to a client, or trigger log compaction based solely on peer RPC transport success.
- **Raft §5.4.2 Transitive Commitment Constraint:** Log entries from previous terms cannot be committed directly by majority acknowledgment alone. They can only be committed indirectly by committing a log entry from the leader's current
  term.
- **Upfront Current-Term Entry Insertion for Prior-Term Records:** Under Raft §5.4.2, a leader cannot advance its commit index directly on an uncommitted entry appended in a previous term. If an uncommitted entry (such as a recovered sole
  electorate change) has a term strictly lower than the leader's active term and no subsequent entry in the active term exists in the log, the leader must append a current-term no-op transition entry upfront before awaiting commitment.
  Awaiting commitment directly on a previous-term entry without a current-term entry in the log deadlocks, as commitment verification rules permanently refuse to advance the commit index.
- **In-Flight Electorate Transition Pipeline Serializability:** Upon assuming leadership with an uncommitted electorate change in the persistent log, the replication pipeline driving that electorate change to commitment must be linked to
  the leader's in-flight electorate change completion handle. Subsequent electorate change requests must serialize behind this recovery pipeline. Permitting subsequent electorate changes to execute before the recovered electorate change
  reaches the commit index causes false transitional-phase rejections, as the cluster electorate remains derived from the uncommitted joint state.
- **Commit Watermark Barrier Invariant:** Awaiting record commitment functions strictly as a monotonic watermark barrier, never an RPC-style request-reply operation. The barrier never resolves with an uncommitted or failure status while the
  leader remains in office. When the barrier resolves for an active leader, the target record index is mathematically guaranteed to be committed. In the event of quorum loss or network partition, the barrier remains suspended indefinitely
  until quorum is restored or the leader is deposed and exits office, eliminating phantom retry loops in post-barrier continuations.
- **Peer vs. Retiree Replication Pipeline Disjunction:** An active peer participating in the current cluster electorate cannot simultaneously be tracked as a retiring participant. When the active electorate changes to include a participant,
  any pending retirement pipeline and quiescence authorization for that participant must be cancelled and removed. Furthermore, if an active peer responds with a role of `RETIRING` (because it has not yet received the electorate change that
  includes it), the leader must treat the rejection as needing earlier records rather than abandoning replication. The leader must rewind replication to include the electorate change entry that brings the follower out of retirement,
  preventing deadlock.
- **Retiree Replication Invariant Under Quorum Authority:** Active leaders and ghost leaders governing a non-empty active electorate must persistently replicate log records to excluded participants without abandonment, as cluster liveness
  is governed by the surviving voting configuration. Decommissioning unreachable retirees upon retry exhaustion is strictly confined to the terminal cluster shutdown state where the active electorate is empty and no successor leadership can
  arise. Decommissioned retirees are omitted from subsequent quiescence authorization broadcasts, as their commit watermarks were never advanced to the excluding configuration change.
- **Independent Exclusion Commitment Invariant for Retiring Participants:** When a ghost leader evaluates learner progress to determine eligibility for abdication, commitment of retiring learners must be verified against each participant's
  individual excluding configuration change index rather than the ghost leader's own exclusion index, ensuring participants retired in prior configuration changes complete retirement without requiring log records from subsequent tenures.
- **Quiescence Permission Deduplication Across Successive Transitions:** Participants that have acknowledged quiescence authorization from the active leader are omitted from subsequent quiescence authorization broadcasts within that
  leadership tenure, preventing redundant RPC retry loops targeting already-quiesced nodes. If an excluded participant is subsequently re-included in a succeeding active electorate, its acknowledged quiescence state is cleared so that any
  future exclusion generates a fresh authorization for the new configuration change.

---

### II. Universal Log Fusion & Obsolete Suffix Truncation Invariants

- **Universal Scope:** Log matching and fusion invariants apply to all participants processing replication RPCs (`AppendRecords`), regardless of their current role (`Follower`, `Joining`, `Isolated`, or `Retiring`).
- **Conflict Truncation:** During log fusion, if an existing local record at index $i$ differs in term from the corresponding record in the incoming batch, the local log is truncated from index $i$ onwards before appending the remaining
  batch entries.
- **Obsolete Trailing Suffix Truncation:** When all entries in an incoming batch match the local log without term conflicts, but the local log holds uncommitted entries extending beyond the applied batch:
    - The evaluation boundary advances to the first uncommitted entry, calculated as $\max (\text{appliedIndex} + 1, \text{commitIndex} + 1)$.
    - If the entry at this uncommitted boundary was written under a term strictly lower than the active leader's term, that entry and all subsequent records represent uncommitted remnants from a superseded term.
    - The participant must truncate its log starting at this uncommitted boundary.
- **Committed Data Invariant:** Suffix truncation is strictly bounded by the participant's verified commit baseline (`commitIndex + 1`), ensuring committed records are never mutated or truncated.
- **Current-Term Invariant:** If uncommitted trailing records have terms matching the active leader's term, they are preserved as valid extensions established under the current leadership tenure.

---

### III. Log Compaction Boundaries

- **Committed-Only Compaction Invariant:** Log compaction and log truncation must operate strictly within the bounds of committed log entries. A node must never truncate log entries beyond its verified commit index.
- **Compaction Truncation Bounds:** Log compaction truncation index must never fall below the in-memory log buffer offset. Compaction initiation and trailing retention count are owned solely by `Workspace` via `determineCompactionRetention`, evaluated strictly against compactable applied records up to `highestAppliedCommandIndex` so unapplied or uncommitted tail entries never trigger premature snapshots.
- **Recovered Commit Floor Invariant:** Commands applied to the state machine or embedded in a persistent snapshot are mathematically guaranteed to have been committed by quorum. Upon startup or crash recovery, a participant must advance
  its volatile commit index to reflect the recovered applied command index and snapshot boundary, ensuring candidate state information accurately advertises the verified committed baseline during leader elections.
- **State Machine Synchronization:** State machine application index and log compaction truncation point must never exceed the verified commit index.
- **Snapshot-Superseded Log Record Fusion Invariant:** When a follower receives an `AppendRecords` RPC containing log records whose indices fall strictly below or at the follower's locally committed snapshot boundary, the batch is evaluated
  as consistent without requiring previous log index matching against compacted history, because entries prior to a verified snapshot are mathematically guaranteed to have achieved quorum commitment.

---

### IV. Client Response Contract & Commit Watermark Invariant

- **Commit Watermark Invariant:** Whenever a leader successfully commits and applies a client command to its state machine, the positive acknowledgement (`Processed`) must expose both the resulting `RecordIndex` of the committed command in
  the distributed log and the application's `StateMachineResponse`.
- **Decoupled Session Consistency:** Exposing `RecordIndex` directly in the consensus response contract allows client runtimes, gateway routers, and caching layers to track monotonically increasing commit watermarks without deserializing or
  coupling to application-specific `StateMachineResponse` envelopes, enabling standardized read-your-writes and session-level linearizable consistency across cluster participants.

---

### V. Read Consistency Architecture & Omission of Quorum-Verified Reads (ReadIndex)

- **Omission of Quorum-Verified Reads (`ReadIndex`):** The framework deliberately omits lease-free linearizable read protocols (such as Raft's `ReadIndex`) as well as physical clock-based leader leases. In an idle Lazy Multi-Raft cluster hosting hundreds to thousands of quiescent councils, executing an on-demand quorum exchange for read operations destroys network quiescence, introduces distributed round-trip network latency, and turns read paths into consensus bottlenecks.
- **Session Consistency via Applied Watermark Barrier:** Read operations are served directly from co-located state machines or embedded databases by gating queries on the monotonic applied watermark
  (`highestAppliedCommandIndex >= targetIndex`). Clients, gateways, or caching layers propagate the `RecordIndex` returned by prior write operations as their `targetIndex`, ensuring monotonic reads and read-your-writes guarantees without
  distributed consensus overhead.
- **Applied Boundary vs. Commit Boundary:** Read barriers must synchronize strictly against the state machine's application index (`highestAppliedCommandIndex`), never the consensus `commitIndex`. While reaching `commitIndex` guarantees log
  durability across a quorum, the co-located database only reflects state mutations once the entry is sequentially applied via `applyClientCommand`. Reading when `commitIndex >= targetIndex` before state machine application completes yields
  stale or unapplied state.
- **In-Memory Sequencer Awaiters vs. External Database Triggers:** Synchronization against a pending `targetIndex` is performed strictly in memory within the single-threaded sequencer (`Doer`) using non-blocking reactive awaiters attached
  to the state machine applier. The co-located database functions as an embedded storage sink driven sequentially by the consensus participant; it requires no external database triggers, polling, or storage-level notification mechanisms to
  notify readers when a watermark is reached.

---

## 3. Ghost Leader Electorate Transition & Learner Convergence Dynamics

### I. Ghost Leader Electorate Transition Invariant

- **Ghost Leader Definition:** When a leader commits a sole electorate change that excludes itself from the target electorate, it enters a transitional ghost leader state. The ghost leader remains responsible for driving followers to commit
  the excluding electorate change, but cannot initiate or lead subsequent electorate transitions.
- **Ghost Leader Abdication Convergence Preconditions:** A ghost leader relinquishes office to the `Retiring` role if and only if two conditions converge: (1) universal exclusion commitment—all active included learners and retiring learners
  have committed their corresponding excluding configuration changes; and (2) complete quiescence permission acknowledgment—all outbound quiescence authorization permissions granted by this leader have been acknowledged by the recipients
  (or permission retry limits have been exhausted and unacknowledged entries cleared). Surviving members in a non-empty sole electorate form election quorums independently without consulting the excluded ghost leader, guaranteeing that
  prolonging ghost leadership until outbound quiescence permissions are acknowledged cannot deadlock succeeding elections.
- **Electorate Validation Scope:** A ghost leader evaluates its universal commitment condition strictly against the current active electorate and active retiring learners. Historical tracking capacities or learners excluded by prior
  electorates must not influence this eligibility check, preventing stale tracking data from stalling the leader's retirement.
- **Exclusion Rejection Barrier:** If a ghost leader receives a request for a new electorate change from which it is also excluded:
    - If all abdication convergence preconditions are met, the ghost leader transitions immediately to `Retiring` and delegates request handling to the new role.
    - If one or more active learners have not yet committed the excluding electorate change or quiescence permissions remain unacknowledged, the ghost leader cannot transition to `Retiring` and must reject the request with a status
      instructing the caller to wait for the ghost leader to be demoted (`WaitGhostLeaderIsDemoted`), rather than synchronously re-triggering replication loops.

---

### II. Asynchronous Learner Convergence vs. Quorum Progress Decoupling

- **Quorum vs. Universal Convergence Decoupling:** Replication waves complete successfully as soon as a majority quorum of active peers acknowledges append RPCs. Conversely, leader retirement transitions require universal (100%)
  acknowledgment across all active learners.
- **Asynchronous Retry Decoupling:** When a replication wave completes via majority quorum while lagging or unreachable learners remain pending, retries targeting unreachable learners must be scheduled asynchronously on dedicated timers.
  Ghost leaders must never execute re-entrant, synchronous replication loops during electorate change request handling.
- **Commit Watermark Broadcast Invariant:** When the leader's commit index advances upon receiving an append acknowledgment from any peer, replication must be triggered across all active and retiring peer pipelines. In a heartbeat-free lazy
  consensus architecture, idle peer pipelines (whose logs are caught up but whose knowledge of the commit index is stale) only learn of newly committed records when the leader drives replication. Failure to broadcast commit index
  advancements leaves idle followers unaware of commitments, preventing excluded ghost leaders from observing universal learner acknowledgment and retiring.

---

## 4. On-Demand Election Protocol, Single-Vote-Per-Term Invariant & Promotion Dynamics

### I. Multi-Phase Reactive Election Architecture

Unlike monolithic consensus systems with background heartbeat timeouts, leader elections are executed on-demand in coordinated phases:

1. **State Discovery Phase (`HowAreYou` / Pre-Vote):**
    - An uncoordinated participant (`Isolated`) encountering client commands or leadership loss broadcasts state discovery queries (`HowAreYou`) to all reachable peers in the active electorate.
    - This phase is term-neutral and acts as a reactive Pre-Vote: querying nodes do not advance their terms, ensuring active leaders are never disrupted by exploratory queries from partitioned or restarting nodes.
   - Responding peers expose a snapshot of their local consensus state (`StateInfo`), containing their current term, election rank, commit index, and log tail metadata.
2. **Deterministic Candidate Nomination (`decideMyNomination`):**
    - Each participant evaluates contenders using a deterministic, total-order comparison function over `(currentTerm, isLeading, lastRecordTerm, lastRecordIndex, isCandidate, membershipTier, participantId)`.
    - **Precedence Order & Safety Invariants:**
        - `currentTerm`: Higher terms strictly dominate lower terms.
        - `isLeading` over Log Completeness: An active leader (`ER_LEADING`) within the same term takes precedence over other participants regardless of log tail comparisons. Assuming term invariants hold, this avoids unnecessary leadership
          churn, abdications, and re-elections during exploratory discovery.
        - Log Completeness over `isCandidate`: Log completeness (`lastRecordTerm`, then `lastRecordIndex`) strictly dominates candidate status (`ER_CANDIDATE`). Lagging candidates cannot bypass more complete logs held by retiring
          (`ER_RETIREE`) or joining (`ER_JOINER`) participants. If a non-candidate peer holds newer committed entries, the comparison prioritizes that peer's state, preventing the candidate from voting for itself or achieving nomination
          until it absorbs those committed records.
        - `isCandidate` over Non-Candidate: Among participants with equal terms and identical log completeness, active candidates take precedence over passive participants (followers, retirees, joiners).
        - 3-Tier Electorate Membership Hierarchy (Surviving > Retiring > Joining): Among contenders with identical log completeness and candidate status during joint consensus transitions, candidates are ranked according to a deterministic
          3-tier membership hierarchy: Surviving ( $C_{\text{old}} \cap C_{\text{new}}$, Tier 2) > Retiring ( $C_{\text{old}} \setminus C_{\text{new}}$, Tier 1) > Joining / New-Only ( $C_{\text{new}} \setminus C_{\text{old}}$, Tier 0). This
          ranking satisfies three fundamental invariants:
            - Election Liveness Invariant (Old-Set Precedence: Tiers 2 and 1 over Tier 0): In joint consensus transitions, nodes transition to joint consensus immediately upon appending a transitional joint configuration record
              (`JointElectorateChange`), prior to commitment. If a leader crashes while this joint record is uncommitted, lagging nodes operating under the prior stable configuration ( $SoleElectorate (C_{\text{old}})$) discover and vote
              exclusively for peers within $C_{\text{old}}$. If nodes operating under joint consensus were to elect a new-only peer ( $C_{\text{new}} \setminus C_{\text{old}}$), votes would deterministically split: $C_{\text{old}}$ nodes
              would vote for an old node, while joint nodes would vote for the new-only node. Because the joint configuration entry is uncommitted, it cannot be committed out-of-band via log matching; only a newly elected leader can
              replicate uncommitted records via append RPCs. Because joint consensus requires independent majorities in both $C_{\text{old}}$ and $C_{\text{new}}$, a split vote permanently deadlocks election quorums. Prioritizing candidates
              belonging to $C_{\text{old}}$ (Tiers 2 and 1) strictly over new-only candidates (Tier 0) guarantees election convergence and eliminates livelock.
            - Ghost Leader Elimination Invariant (Surviving Precedence: Tier 2 over Tier 1): When both a surviving node ( $C_{\text{old}} \cap C_{\text{new}}$) and a retiring node ( $C_{\text{old}} \setminus C_{\text{new}}$) hold the
              uncommitted joint entry with identical log completeness and candidate rank, treating them symmetrically causes tie-breaking to arbitrate by identifier. If the retiring node has a lower identifier, it wins the election, commits
              the joint configuration, and appends the subsequent stable configuration ( $SoleElectorateChange (C_{\text{new}})$) from which it is excluded. Upon committing this sole configuration, the retiring leader transitions to a Ghost
              Leader and must step down, triggering a secondary leader election. Prioritizing surviving nodes ( $C_{\text{old}} \cap C_{\text{new}}$, Tier 2) over retiring nodes ( $C_{\text{old}} \setminus C_{\text{new}}$, Tier 1) eliminates
              this redundant handover, establishing stable leadership in a single election round.
            - Disjoint Cluster Migration Invariant ( $C_{\text{old}} \cap C_{\text{new}} = \emptyset$): In complete cluster migrations where Tier 2 is empty, the hierarchy degrades gracefully to Tier 1
              ( $C_{\text{old}} \setminus C_{\text{new}}$) over Tier 0 ( $C_{\text{new}} \setminus C_{\text{old}}$). An old node is elected, commits the new configuration, and executes a planned handover to $C_{\text{new}}$, preserving
              liveness even with zero surviving nodes.
        - `participantId`: Deterministic tie-breaker ensuring that all participants with identical peer views select the exact same candidate.
3. **Candidate Elevation & Preemptive Term Bumping:**
    - When a participant deterministically selects itself and has observed responses from a majority of active participants, it initiates Phase 2.
    - Before issuing vote solicitations, the candidate advances its term to $T_{\text{target}} = \max (T_{\text{observed}}) + 1$, records its vote for itself, and persists $(T_{\text{target}}, \text{votedFor} = \text{self})$ in stable
      storage via the primary state causal fence.
4. **Voting Phase (`RequestBallot`) & Voter Epoch Fencing:**
    - The candidate solicits explicit ballots via `RequestBallot` carrying $T_{\text{target}}$ and its updated `StateInfo`.
    - Responding peers observing $T_{\text{target}} > T_{\text{local}}$ atomically advance their local term to $T_{\text{target}}$ and clear prior votes in persistent storage before evaluating the solicitation.
    - Peers evaluate the solicitation against log completeness and single-vote-per-term constraints. If the candidate's log is up-to-date and the voter has not voted for another candidate in $T_{\text{target}}$, the voter persists
      `votedFor = candidateId` and returns an affirmative `Ballot(term = targetTerm, granted = true, voterRank)` exposing its own role rank. If the vote is denied or the voter is ineligible, it returns a non-granted
      `Ballot(term, granted = false, voterRank)`.
    - Local Voter Evaluation Boundary: Voters evaluate vote solicitations strictly against local log completeness and the single-vote-per-term invariant without dispatching discovery queries (`HowAreYou`) to third-party peers. This
      prevents $O (N^2)$ query cascades and ensures that an unreachable or partitioned minority cannot deadlock majority quorum formation.
    - Epoch Fencing Effect: Advancing and persisting $T_{\text{target}}$ permanently fences the voter against all prior terms ( $\le T_{\text{target}} - 1$). Any delayed append requests from an old deposed leader at prior terms are
      unconditionally rejected with `StaleTerm`.
5. **Quorum & Role Inauguration:**
    - Sole Electorate Quorum: Evaluated by aggregating returned ballots. The accumulator seeds its matching count with the candidate's own granted vote, counting affirmative `Ballot(granted = true)` responses across the electorate without
      requiring candidate ID comparison. A candidate must receive affirmative ballots for $T_{\text{target}}$ from a strict majority (`> N / 2`) of active electorate participants.
    - Joint Electorate Quorum (Joint Consensus): A candidate must receive a strict majority of affirmative ballots in **both** the old electorate set ( $E_{\text{old}}$) and the new electorate set ( $E_{\text{new}}$).
    - If the candidate obtains the required quorum, it transitions directly into `Leader(term = targetTerm)` using the freshly anchored primary state and active electorate. Because the term and self-vote were committed to persistent storage
      prior to vote collection, no intermediate promoting role or post-election persistence barrier is required. If quorum is not attained, the participant transitions to `Isolated` to await subsequent triggers or client commands.

---

### II. Canonical Raft Term Invariants & Single-Vote-Per-Term Dynamics

- **Monotonic Term Progression:** Every participant maintains a durable monotonic term counter (`currentTerm`). Monotonic term bumping guarantees that distinct election epochs are strictly partitioned across time.
- **Preemptive Candidate Advancement:** A candidate bumping its term to $T_{\text{target}} = \max (T_{\text{observed}}) + 1$ persists $(T_{\text{target}}, \text{votedFor} = \text{self})$ atomically before soliciting votes.
- **One Vote per Term Invariant:** A participant may cast at most one vote per term. When a vote is granted, the candidate's identity is recorded in persistent storage (`Workspace.votedFor`) alongside the term. Advancing to a higher term
  clears the recorded vote.
- **Split-Brain Prevention:** Because voters persist their term and granted vote before responding to `RequestBallot`, intersecting majorities across terms are prevented from acknowledging divergent logs, strictly preserving Raft's Leader
  Completeness and State Machine Safety without requiring secondary ballot counters.
- **Higher-Term Supersession & Non-Mutual Abdication:** Standard Raft term ordering establishes a strict, one-way precedence in which higher-term leadership always supersedes lower-term leadership without mutual abdication. Any stateful participant—including an active leader (except a vanishing ghost leader on non-authoritative signals)—adopts any strictly higher observed term, clears `votedFor`, and immediately abdicates leadership when leading; conversely, an active leader rejects inbound replication requests carrying lower terms without stepping down.

---

### III. Direct Leadership Inauguration & In-Flight Cleanup Invariants

- **Pre-Election Persistence & Direct Inauguration:** Unlike legacy designs that defer term bumping until after quorum acquisition, the term is advanced and persisted alongside the self-vote *prior* to Phase 2 vote collection. Consequently,
  securing an election quorum allows the node to immediately and synchronously inaugurate `Leader(term = targetTerm)` without entering an intermediate transitional state or gating inbound RPC traffic behind promise covenants.
- **Strict Role-Exit Cleanliness:** All active replication waves and retry tokens are canceled upon role transitions. Role references are updated before invoking exit handlers to ensure synchronous cancellation continuations immediately
  observe that the node is no longer in the previous role.
- **Leadership Inauguration:** Upon entering leadership, the leader initializes learner replication progress baselines from the first uncommitted record index and immediately drives replication to active peers.

---

### IV. Out-of-Band Commit Index Absorption Invariant (Log Matching Safety)

- **Deadlock Vulnerability with Ineligible Candidates:** Because log completeness strictly dominates candidate rank (`completeness > isCandidate`), an active candidate in Phase 1 discovery will lose the election to a retiring (`ER_RETIREE`)
  or joining (`ER_JOINER`) participant whenever that peer possesses a higher commit index or a more complete log tail. Retiring and joining participants are structurally ineligible for leadership (`rank != ER_LEADING` and cannot transition
  to `Leader`). Consequently, they will never broadcast `AppendRecords` to advance followers' commit indices. If candidates were restricted to standard Raft leader-driven commit index advancement, candidates would repeatedly yield blank
  votes or select ineligible peers, causing the cluster to deadlock indefinitely.
- **Out-of-Band Advancement via Raft's Log Matching Property:** To break election deadlocks without requiring heartbeats or active leaders, active participants evaluate out-of-band commit index absorption
  (`absorbHigherCommitIndexFromPeers`). By Raft's Log Matching Property: *If two entries in different logs have the same index and term, the logs are identical in all preceding entries.* An active participant safely advances its local
  `commitIndex` out-of-band to a peer's `peerCommitIndex` without leader intervention if and only
  if: $$\text{firstEmptyRecordIndex} > \text{peerCommitIndex} \quad \text{and} \quad \text{getRecordTermAt} (\text{peerCommitIndex}) == \text{peerStateInfo.termAtCommitIndex}$$ Matching the term at `peerCommitIndex` provides mathematical
  proof that all entries up to `peerCommitIndex` in the local log are identical to the committed entries on the peer.
- **Post-Absorption Dynamic Electorate Transition:** Once `commitIndex` is advanced, the node triggers local application of newly committed commands and electorate entries. When the absorbed commit index covers the `SoleElectorateChange`
  that finalized a retiree's exclusion, the candidate updates its active electorate, removes the retired peer from consideration, and becomes eligible to secure majority quorum and inaugurate leadership in the subsequent election round.

---

### V. Early-Terminating Quorum Accumulation & Strict Phase Isolation

- **Reactive Incremental Evaluation:** Rather than awaiting all in-flight peer responses across the entire electorate, election phases evaluate decisive quorum conditions reactively upon each individual reply. In a sole electorate,
  solicitations achieve decisive resolution early as soon as a strict majority ( $> N / 2$) of affirmative responses are collected, or as soon as accumulated rejections and failures prove that obtaining a majority is mathematically
  impossible ( $N - \text{failures} \le N / 2$). In joint electorates ( $E_{\text{old}} \to E_{\text{new}}$), independent majorities in both the old and new participant sets are strictly required; accumulation short-circuits to success when
  both subsets reach majority, or short-circuits to failure immediately if failures in either subset preclude reaching a majority.
- **Immediate Higher Term and Active Leader Short-Circuiting:** In both Phase 1 discovery and Phase 2 voting, receiving an RPC response from a peer carrying a term higher than the local term ( $T_{\text{peer}} > T_{\text{local}}$)
  immediately short-circuits the accumulator with a stale outcome, aborting election progression without awaiting pending peer replies. In Phase 1 discovery, observing an active leader ( $T_{\text{peer}} == T_{\text{local}}$ with rank
  `ER_LEADING`) immediately terminates state discovery and transitions the participant to `Follower` under that leader.
- **Strict Phase Isolation & Disposal of Trailing Queries:** The instant an accumulator reaches a decisive outcome, it unconditionally invokes an unsubscription callback to cancel and discard all remaining in-flight peer inquiries. Trailing
  discovery queries are strictly prohibited from resolving or preempting state across role transitions into Phase 2 voting. Because Phase 2 voting is mandatory and enforces epoch fencing alongside log completeness verification, trailing
  Phase 1 discovery replies are mathematically redundant for consensus safety. Eliminating cross-phase preemption prevents causal timeline desynchronization and ensures clean, decoupled actor role transitions. Aborted inquiries are resolved
  with cancellation failures to release memory without triggering error recovery routines.
- **Command-Query Separation in State Discovery:** State discovery evaluation operates strictly as a side-effect-free query that collects peer metadata without mutating local log state, commit indices, or terms. Upon discovery completion, a
  dedicated reconciliation command phase ingests peer replies, updates observed terms, absorbs eligible commit indices via Log Matching, and adjusts peer caches. Once state is reconciled, a synchronous query evaluates candidate completeness
  to compute the candidate nomination (`CandidateNomination`). When an active leader of the current term is observed during early-terminating discovery, the evaluation returns a nomination pointing to that leader rather than executing a
  role mutation directly or returning an empty nomination. The subsequent command phase executes the role transition to follower unconditionally upon evaluating an active leader nomination, bypassing numerical discovery quorum requirements
  because the existence of an active leader in the current term constitutes decisive mathematical proof of quorum validity.

---

## 5. Electorate Change Protocol & Response Semantics

- **Client Interaction & Terminality Classification:** Electorate change requests adhere to a strict interaction contract partitioned by terminality:
    - **Terminal Responses:** `SuccessfullyChanged(electorateIndex: RecordIndex)` and `AlreadyChanged(electorateIndex: RecordIndex)` represent definitive consensus outcomes (a newly committed or already matching configuration stamped with the committed `SoleElectorateChange` log `RecordIndex` watermark) that definitively satisfy the requester and terminate client retry loops.
    - **Non-Terminal Responses:** Represent transient rejections, busy states, redirections, or interrupted request tracking (`WaitGhostLeaderIsDemoted`, `AnotherChangeInProgress`, `AskTheLeader`, `CatchingUp`, `Excluded`, `Secluded`,
      `Stopped`, and lost tracking outcomes). Non-terminal responses instruct the client coordinator on how and where to retry without implying request failure.
- **Rejection of Concurrent Configuration Changes & Coordinator Synchronization:** The leader enforces that at most one configuration transition is active at any time. When an electorate change request is submitted while another transition
  is actively in progress (undergoing joint or sole consensus replication and commitment), the leader does not queue or chain the proposal behind the active transition. Instead, it rejects the request non-terminally with
  `AnotherChangeInProgress`, communicating the identifier of the active request, its target configuration membership, and active peer routing hints. Rejecting concurrent proposals prevents unbounded proposal queueing on the leader, which
  would otherwise execute stale reconfigurations against nodes that have already been excluded, decommissioned, and permanently shut down by intervening configuration changes. When an external coordinator receives `AnotherChangeInProgress`
  whose reported in-progress target configuration matches the coordinator's own desired configuration, the coordinator must continue retrying and polling that transition until a terminal outcome (`SuccessfullyChanged` or `AlreadyChanged`)
  is observed, thereby keeping coordinator in-flight tracking synchronized with the active cluster transition and preventing premature termination of tracking or candidate pool corruption.
- **Leader Redirection Semantics:** When a client command or electorate change request is submitted to a follower, the response provides an explicit redirection (`RedirectTo` or `AskTheLeader`) carrying an insertion-ordered `ListSet` of candidate targets with the currently followed leader (`followeeId`) positioned as the first element, followed by fallback electorate candidates. This allows callers to retarget the active consensus leader directly on the first retry attempt and seamlessly fall back to remaining electorate members if the leader has become unreachable.
- **Strongly-Typed Participant Identifiers and Probability-Ordered Candidate Routing Hints:** Electorate change response contracts (`ElectorateChangeResponse[+P]`) and non-terminal client command responses (`RedirectTo` and `Unable`) carry candidate routing suggestions backed by an insertion-ordered, deduplicated `ListSet` on every concrete variant (`suggestedParticipants: Iterable[P]` exposed covariantly on `ElectorateChangeResponse[+P]` and `otherParticipants: ListSet[ParticipantId]` on client command responses) ordered in descending probability that each participant is the next appropriate target to contact, even when the response variant implies that the responder itself is the primary target. Rather than over-complicating set construction with full multi-key sorting, ordering logic prioritizes placing the highest-probability candidate at the head of the backing `ListSet`: followers place their followed leader (`followeeId`) first followed by active electorate peers; isolated participants place their most recently nominated election candidate first (when available) followed by active peers and self; retiring participants place the quiescence-authorizing leader first (when included in the excluding configuration) followed by the excluding configuration members; leaders rejecting concurrent configuration proposals (`AnotherChangeInProgress`) or reporting lost tracking place themselves first when included in the active target configuration, or place a surviving peer ( $C_{\text{old}} \cap C_{\text{new}}$) first when self-excluding; and joint consensus configurations place a surviving peer ( $C_{\text{old}} \cap C_{\text{new}}$) ahead of retiring-only ( $C_{\text{old}} \setminus C_{\text{new}}$) and joining-only ( $C_{\text{new}} \setminus C_{\text{old}}$) peers. While client command rejections (`Unable`) exclude the responding node from `otherParticipants` because the responder cannot execute the command in its current role, electorate change responses (`suggestedParticipants`) include the responder whenever it remains a valid candidate for subsequent configuration coordination. Roles lacking consensus-derived membership knowledge (such as `Stopped` or `Quiesced`) return an empty `ListSet`, and terminal responses (`SuccessfullyChanged` and `AlreadyChanged`) carry only the committed `SoleElectorateChange` log `RecordIndex` watermark while extending `ElectorateChangeResponse[Nothing]` with an empty `ListSet`.
- **Role-Accurate `GracefullyReleased` Recovery on Administrative Entry:** Because exiting any stateful role toward retirement (`Retiring`) or terminal quiescence (`Quiesced`) releases the primary-state causal fence with `GracefullyReleased`, administrative electorate-change entry recovery inspects the post-exit role settled atomically prior to fence release rather than unconditionally mapping `GracefullyReleased` to `Stopped`. Settling into `Retiring` yields `Excluded` carrying successor electorate hints, settling into `Quiesced` yields `Stopped`, and concurrent re-inclusion that replaces the exited role with `Starting` or a fresh stateful role re-delegates the request to the active role.
- **Electorate Transition Quiescence Decoupling:** Successful replication and commitment of an electorate change across a majority quorum immediately yields a terminal response to the client. Terminality is strictly decoupled from the
  subsequent, asynchronous retirement and quiescence of excluded participants; the coordinator is unblocked the moment the configuration is durably committed in the Raft log.
- **Ghost Leader Quiescence & Commit Watermark Fulfillment Order:** When a leader is excluded by an active configuration change (operating as a ghost leader to conclude membership transitions) and all active and retiring participants have
  committed that excluding configuration change, the leader must not relinquish office or initiate quiescence before advancing the commit watermark to include all eligible entries in its term and resolving completion handlers. Advancing the
  commit watermark prior to role exit guarantees that in-flight client commands and the configuration change itself are durably committed and reported to callers while the leader remains authoritative, ensuring second-phase membership
  replication concludes with a terminal confirmation rather than aborted request tracking, and that participant retirement and quiescence authorization proceed strictly after all log entries committable in that term are finalized.
- **Commit Watermark Lower-Bound Monotonicity:** Commit watermark evaluation across both sole and joint consensus configurations is monotonically non-decreasing and bounded below by the existing commit index. When no uncommitted entries in
  the current term have achieved majority replication, the evaluation unconditionally preserves the existing watermark, ensuring that commit indices never regress.
- **Ingress Gating Precondition for Graceful Decommissioning:** When executing graceful cluster decommissioning by submitting an electorate change to the empty set (`Set.empty`), the host integration layer, ingress gateway, or
  `ClusterBridge` is architecturally required to gate, reject, or drain inbound client command traffic prior to or concurrently with issuing the empty electorate change request. Once the empty configuration is committed to the Raft log, all
  cluster participants transition to `RETIRING` and `QUIESCED` roles, in which inbound client commands are permanently rejected with `Unable` and cannot be committed due to the absence of voting members. Failing to gate client traffic at
  the ingress tier results in persistent client-side retry exhaustion and spurious communication errors against a decommissioned cluster.
- **Active Electorate Replication Resilience over Quiescence:** When an active voting member of the current electorate (including newly introduced participants in transitional joint consensus) returns a quiesced status in response to log replication—such as when processing a delayed quiescence authorization or transitional restart from an earlier configuration change—the leader must strictly distinguish between retiring followers and active cluster peers. While retiring followers terminate replication and decommission progress tracking upon reaching quiescence, active cluster peers must not be decommissioned. The leader treats quiescence from an active peer as transient unreachability: if the quiesced peer reports a concrete log boundary below the leader's pessimistic replication baseline, the leader rewinds its pessimistic replication baseline and clamps its known-appended watermark accordingly before rolling back optimistic send indices and scheduling exponential backoff retry timers (whereas a terminal already-quiesced sentinel preserves the existing baseline), resuming replication from the aligned suffix as soon as the participant re-initializes into a joining or follower role and preventing permanent joint quorum stall.
- **Client Eviction on Excluded Response:** An `Excluded` response explicitly informs the client coordinator that the targeted participant is no longer a voting member of the cluster configuration. Client-side request routing and target
  rotation must immediately evict the excluded node from active target pools rather than treating the response as transient seclusion subject to retry backoffs.
- **Active-Pool Target Prioritization during Administrative Coordination:** Client coordination of cluster administration operations (such as graceful shutdown or sequential membership changes) must prioritize known active voting
  participants over historical or retiring nodes during candidate selection and round-robin target rotation. Routing administration requests against retiring nodes wastes retry budgets and triggers unnecessary backoff delays while active
  nodes await election and replication.
- **Joint Consensus Retirement Recognition for Excluded Followers:** During two-phase joint consensus ( $C_{\text{old}, \text{new}}$), participants belonging solely to the prior configuration ( $C_{\text{old}} \setminus C_{\text{new}}$) are
  excluded from the target stable configuration ( $C_{\text{new}}$). When an excluded follower commits the excluding sole configuration change and enters role `RETIRING`, its log is permanently bounded by its excluding configuration index.
  The leader must recognize `RETIRING` responses from excluded peers as terminal retirement synchronization, decommissioning further replication to them and evaluating commit index advancement. Because `JointElectorate` quorums recognize
  retirement responses from old-only peers as satisfying old-configuration replication requirements, this enables the leader to satisfy old-configuration quorum requirements, commit current-term anchor entries, and finalize the transition
  to the stable configuration.
- **Obsolete Leader Immediate Abdication and Electorate Isolation Invariant:** When a leader receives a valid replication payload (such as log record append or snapshot installation) presenting a strictly higher term from a successor
  leader, the node is definitively obsolete. The participant must immediately abdicate and decommission its leadership state prior to advancing commit watermarks or deriving the active configuration state. Because configuration derivation
  updates active electorate state and triggers role-specific configuration hooks, retaining an obsolete leader instance during electorate derivation causes legacy replication pipelines and retirement drivers to execute against a truncated
  or snapshot-replaced primary state log, attempting to inspect purged log indices. Immediate abdication guarantees that leadership replication mechanisms are synchronously dismantled, preserves truthful lifecycle notification ordering, and
  enables clean subsequent resolution to a retiring role (if excluded by the new configuration), a follower role (if following an active peer), or an isolated role.
- **Transitional Joint Consensus Quorum-Buffering for Re-included Retirees:** During two-phase joint consensus ( $C_{\text{old}, \text{new}}$), a newcomer belonging to the target configuration ( $C_{\text{new}} \setminus C_{\text{old}}$) may
  be a participant excluded by a prior committed configuration change that is currently in the `RETIRING` role awaiting quiescence authorization or catch-up. Because such participants have not yet received the transitional configuration
  change, they cannot participate as active voters and cast blank ballots. Just as joining participants (`ER_JOINER`) buffer the quorum of $C_{\text{new}}$ while catching up, retiring participants belonging
  to $C_{\text{new}} \setminus C_{\text{old}}$ (`ER_RETIREE`) contribute toward $C_{\text{new}}$'s quorum threshold. Recognizing both `ER_JOINER` and re-included `ER_RETIREE` as non-voting quorum buffers preserves quorum evaluation liveness
  for $C_{\text{new}}$, allowing surviving members of $C_{\text{old}}$ to elect a leader that replicates the transitional configuration and returns the retiree to active participation.
- **Stateful Role Immediate Retirement on Exclusion Invariant:** When a participant in a stateful role absorbs a higher commit index that advances the commit watermark past an excluding configuration change, the participant is excluded from
  the active electorate. The node must immediately transition to the `RETIRING` role upon processing the interaction, ensuring subsequent ballots and state exchanges truthfully report the retiree rank during election and discovery
  interactions.
- **Retiring Participant Re-inclusion Invariant:** When a participant in the `RETIRING` role receives an authoritative replication payload (delivered via log record batches or state machine snapshots), it evaluates re-inclusion against any
  configuration change whose log index exceeds its excluding configuration index. Because committed configurations are preserved as either transitional joint configuration records (`JointElectorateChange`) or stable configuration records
  (`SoleElectorateChange`), any subsequent configuration change that includes the participant in its target membership ( $C_{\text{new}}$) constitutes authoritative proof of re-inclusion. Upon observing such a configuration change in
  uncompacted log entries or snapshot metadata, the participant immediately transitions from retirement to initialization (`STARTING`) to reload persistent state, synchronize with the active leader, and resume active cluster participation.

---

## 6. Decoupled Mutation Contract & Causal State Synchronization

To guarantee strictly sequential state transitions without the stalling overhead of Thread/Actor-blocking or the race-condition vulnerabilities of Mutexes (lock-and-release), the consensus participant wraps its `PrimaryState` inside a
`CausalFence`. This acts as a non-blocking promise queue dedicated solely to state synchronization (see [CausalFence and the Decoupled Mutation Contract](adr-causal-fence-state-synchronization.md)).

### The Game-Changing Invariant & Temporal Window of Causal Safety

By attaching continuations synchronously to the `Capture` returned by `advance` or `causalAnchor`, the algorithm guarantees execution ordering. Continuations inherently execute in the exact causal timeline slot following the anchored
mutation, ensuring they receive the perfectly synchronized, fresh state.

Crucially, this guarantee is strictly bounded by the **Temporal Window of Causal Safety**:
- The causal guarantee holds only during the synchronous execution of a consumer synchronously subscribed to the returned `Capture`.
- Once execution yields, crosses an asynchronous completion (such as `waitRecordBecomesCommitted`), or defers via `Capture_defer`, the captured `PrimaryState` reference is obsolete and outside the causal window.
- Any subsequent derivation of electorate, role synchronization, or invariant verification that inspects `PrimaryState` after an asynchronous boundary or deferred dispatch MUST acquire a fresh anchor via `primaryStateFence.causalAnchor()`
  and perform derivations strictly within that anchor's synchronous continuation.

### The Decoupled Mutation Contract (An Asymmetric Performance Decision)

While `CausalFence` enforces the sequential timeline, the consensus algorithm specifically enforces an asymmetric **Decoupled Mutation Contract** across all internal reactive notification boundaries (such as commit watermark awaiter
fulfillment
and state event observers).

This contract strictly mandates that observers and continuation callbacks MUST NOT synchronously mutate the protected `PrimaryState` (`CausalFence`) within their notification context. Any consequential state mutation or side-effect
resulting from a notification (such as appending records, transitioning electorate phases, or initiating log compaction) must be decoupled from the notification stack—either by self-deferring via `sequencer.Capture_defer` or dispatching via
`sequencer.run`.

#### 1. Rationale: The Hot-Path Performance Asymmetry

The Decoupled Mutation Contract is an intentional architectural tradeoff designed to optimize the primary throughput path of the consensus engine:

- **Zero-Cost Happy Path for Client Commands:** In a production consensus cluster, over 99.999% of commit index advancements represent client command replication. On this hot path, when a command commits, the leader applies the command to
  the state machine, notifies client awaiters, and returns the response. Applying committed records to the state machine does not mutate the `PrimaryState` or touch the `CausalFence`. Because the contract guarantees that awaiters do not
  mutate the fence, commit index advancement can notify awaiters synchronously on the current thread stack. This eliminates task-queue allocations, trampoline scheduling, and dispatch latency, allowing the happy path to execute with
  absolute minimum overhead.
- **Asymmetric Caller Burden:** In exchange for zero-overhead execution on the dominant hot path, callers that execute state-mutating logic bear the architectural burden of explicit self-deferral. Seldom-traveled paths—such as the fallback
  branches of command replication (appending no-op records), electorate transition completions (advancing from joint to sole electorates), and sequential electorate transition chaining—must explicitly wrap their continuations in
  `Capture_defer`.
- **Role Exit Decoupling & Re-Entrancy Prevention:** During role transitions (such as leader abdication), in-flight watermark awaiters and vacated client response captors must be resolved in a decoupled manner (e.g., via `sequencer.run`). Deferring resolution guarantees that enclosing role transitions (e.g., `Abdicating` -> `Follower`) and outer RPC turns complete atomically before commit awaiters trigger role evaluations or vacated clients inspect the settled active role. Commands already adopted into `Workspace` are never re-dispatched internally on leadership vacation; vacated captors complete directly with `RedirectTo` (when following an active leader or still leading) or `Unable(LEADERSHIP_VACATED, ...)` against the settled role.

#### 2. Rejection of Alternative 1: Synchronous Inline Re-Anchoring

A naive alternative to the contract would be to permit observers to mutate the state synchronously, under the assumption that the notifier could simply re-anchor after calling each observer. This alternative is structurally impossible:

- **The Asynchronous Promise Reality:** `CausalFence.causalAnchor()` is fundamentally an asynchronous primitive that returns a `Capture[PrimaryState]`, not a synchronous value. The moment an advance is enqueued onto the fence (such as an
  observer appending an entry to disk), the new state does not exist synchronously; it is an in-flight operation awaiting persistence or pipeline sequencing.
- **Inability to Resume Synchronously:** A synchronous loop (such as iterating over fulfilled watermark awaiters during commit advancement) cannot block or inline-await an asynchronous promise. To pass a freshly anchored state to subsequent
  awaiters,
  the entire remainder of the loop would have to be severed and converted into an asynchronous callback chain (`awaiter.seizeWith(causalAnchor())`), destroying synchronous stack execution.

#### 3. Rejection of Alternative 2: Dynamic Mutation Detection

Another tempting design is dynamic fallback detection: having commit index advancement notify synchronously by default, but dynamically check if the fence was modified
(`!primaryStateFence.committedState.is(primaryState0) || !primaryStateFence.isEmpty`), re-anchoring remaining awaiters only when a mutation occurs. This alternative was formally rejected due to two fatal concurrency hazards:

- **Intra-Batch Turn Splitting (Execution Reordering):** If a commit index advancement satisfies multiple awaiters simultaneously (e.g., an electorate change and subsequent client commands), and an early awaiter mutates the fence,
  dynamically re-anchoring subsequent awaiters via `seizeWith(causalAnchor())` defers them to future sequencer turns. Consequently, awaiters that achieved consensus within the exact same batch are arbitrarily split across different
  execution frames, violating linear dispatch expectations.
- **Stack Re-Entrancy and State Invalidation:** Allowing an observer to mutate the fence synchronously executes arbitrary state mutation logic while commit index advancement is actively running on the call stack. The observer's callback
  could alter roles (triggering abdication or follower transitions), schedule pipeline drives, or mutate the pending awaiter collection while the outer loop is still traversing it.

#### 4. The Resulting Purity Invariant

By enforcing the Decoupled Mutation Contract, commit index advancement maintains the strict assertion: `assert(primaryStateFence.committedState.is(primaryState0))`. This mathematical invariant proves that commit index calculation and
notification is strictly pure with respect to the causal state. It guarantees that a valid `PrimaryState` reference remains pristine and temporally safe from the beginning of the notification loop to the end, eliminating re-entrancy bugs,
stale-state references, and batch turn-splitting.

---

## 7. Diagnostic Inspection & Causally Consistent Observation

- **Quiescent Diagnostic State Boundary:** Diagnostic observation of internal participant and role state (such as peer learner replication progress and electorate tracking) must not bypass single-threaded sequencer confinement or observe
  partially applied causal mutations.
- **Inter-Step Temporal Consistency:** In discrete-event simulation, test harnesses, and external diagnostics, inspecting the active role's diagnostic snapshot is causally consistent at step boundaries (whenever a discrete sequencer step
  completes or when the runnable queue is empty). At these boundaries, all synchronous causal chain derivations (including active electorate changes and peer replication metrics) are guaranteed to be in identical lockstep.
- **Three-Tier Operational vs. Verification Oracle Boundary:** Discrete-event simulation and verification environments enforce a strict three-tier architectural boundary separating operational execution from privileged correctness
  inspection: (1) the physical environment and network control tier governs message delivery, packet loss, virtual time advancement, asynchronous persistence completion, and node execution stepping; (2) the external client and control-plane
  gateway tier mediates command submissions and configuration transitions strictly through client-visible protocol responses without inspecting internal node state; and (3) the omniscient invariant oracle tier is quarantined into a
  dedicated verification component reserved exclusively for cross-node safety assertions (including Election Safety, Leader Completeness, Log Matching, Leader Append-Only, and State Machine Safety), ensuring that external coordination and
  failover logic never rely on privileged internal state.
- **Deterministic Journal Replay & Reset Completeness Invariant:** Discrete-event operation journals that support timeline rollback (`undo`), forward re-execution (`redo`), and checkpoint tag restoration rely on full state reconstruction
  from an initial environment reset followed by deterministic operation replay. For replay to be strictly isomorphic to the original execution, environment reset must purge all subsystem state across all three tiers—including physical
  network channels, virtual clock timers, suspended persistence queues, client session counters, in-flight reconfiguration tracking tables, and oracle history buffers—and execute baseline initialization with journal recording suppressed so
  that replayed operations never accumulate duplicate journal entries or observe residual state from rolled-back branches.

---

## 8. Host Integration SPI Contracts & Boundaries

The consensus state machine in `ConsensusParticipantSdm` delegates all external capabilities (network communication, disk persistence, and domain state transitions) to three distinct host Service Provider Interfaces (SPIs), while the transport-agnostic cluster clients delegate network and timer operations to `CommandClientTransport` and `AdminClientTransport`.

- **No-Throw `Capture` SPI Contract (Fail-Fast Alignment):** All `sequencer.Capture`-returning methods across host SPI traits (`ClusterBridge`, `Storage`, `Workspace.release`, `StateMachine`, `CommandClientTransport`, and `AdminClientTransport`) must never throw synchronously. Implementations must report all operational failures by returning a failed `Capture` (such as `sequencer.Failed`). In alignment with [Simplify Sequencer Error Handling and Unify Exception Routing](adr-simplify-error-handling.md), `consensus/core` does not wrap `Capture`-returning SPI invocations in defensive `try-catch` blocks; a synchronous throw constitutes a contract violation that propagates fail-fast to `DoerProvider.onUnhandledException`.

### I. Cluster Communication Bridge (`ClusterBridge`)

- **Synchronous Cluster-Tier Probable-Participant Memorization Contract:** The host bridge method `ClusterBridge.getOtherProbableParticipants` returns a synchronous `ListSet[ParticipantId]` rather than an asynchronous `Capture`. This
  signature mandates that the host cluster tier proactively maintain and memorize within the participant's sequencer the optimistic set of other cluster nodes currently intended for consensus, ordered from most to least probable certainty
  of availability. By maintaining this probability-ordered view as nodes join, become reachable, crash, or leave, the cluster tier enables the consensus engine to synchronously extract high-priority fallback routing candidates for client
  responses and discover candidate peers during vanishing-electorate teardown without issuing asynchronous queries.
- **Asynchronous Completion Guarantee:** The consensus engine delegates all inter-participant communication to the host-provided transport bridge (`ClusterBridge`). All outbound RPC methods (`howAreYou`, `requestBallot`, `appendRecords`)
  return an asynchronous completion handle (`Capture[R]`) that contractually must resolve to either `Success` or `Failure`. The consensus state machine does not maintain internal per-request timeout watchdogs, relying strictly on the host
  layer to bound request lifecycles.
- **Aggregation vs. Pipelined Quorum Resilience:** While pipelined log replication makes forward progress upon reaching quorum without waiting for lagging peers, discovery and election phases aggregate responses across candidate peers
  (e.g., collecting state reports across the full electorate). If an outbound query is dropped without notifying the caller's completion observer of a transport failure, the aggregation pipeline awaits completion indefinitely, stalling the
  single-threaded participant actor.
- **Simulation Harness Equivalence:** In discrete-event simulation and test environments, dropping an in-flight network packet must resolve the sender's pending completion observer with a transport failure to emulate transport timeouts or
  connection termination. Silent removal of packets without failure resolution creates an artificial permanent deadlock that violates the reactive completion contract.
- **Uniform Transport Failure Handling:** The consensus protocol is fail-silent and retry-driven with respect to transport errors. All network-level failures are handled uniformly regardless of the underlying exception class; specific
  exception discrimination provides no algorithmic differentiation within the consensus engine.

- **Consensus Protocol Binary Codec Invariants:** Interservice cluster RPCs serialize domain entities (`StateInfo`, `Ballot`, `AppendResult`, `ElectorateChange`, `Record`, `SnapshotData`, `ElectorateChangeResponse`, and `ResponseToClient`) via compile-time derived codecs. Codecs enforce explicit representation invariants: `AppendResult` is a pure wire protocol sum type consisting solely of `AppendResult_Accepted` and `AppendResult_Rejected`, strictly excluding synthetic failure types from serialization; transport-level RPC failures are captured asynchronously as transport errors without crossing the wire as protocol payloads; terms are encoded as fixed-width 4-byte integers to guarantee constant overhead and avoid sign ambiguities, role ordinals and election ranks are encoded as single raw bytes, and collections preserving insertion order (`ListSet`) guarantee deterministic advisory ordering for peer redirection and ghost leader demotion. Payload streaming for state machine snapshots decouples zero-copy channel transfers from in-memory buffering using size-prefixed readable byte channels.
- **Physical Wire Protocol Framing & Correlation Invariants:** Transport framing across physical NIO2 socket channels serializes `ConsensusWireTypesCdm`-based frames (`ClusterWireMessage`) defined once alongside their single-source discriminator table (`wireMessageDc`) in a shared schema trait (`ClusterWireSchema`), using discrete numerical bands in `DiscriminationCriteria` under `FLAT` match mode (handshake frames 1–4, consensus requests 10–14, consensus responses 30–34, client requests 50–51, client responses 70–71). Because `DiscriminationCriteria[-S]` is contravariant in `S`, inbound reception for `ClusterWireSchema`-based roles deserializes each connection phase using statically narrowed phase-specific deserializers (`HandshakeRequest`, `HandshakeResponse`, `PeerSessionMessage`, `ClientRpcRequest`, and `CommandClientResponse`), rejecting out-of-phase discriminators (as well as `SubmitElectorateChangeReply` on a command-only client) at byte 0 before reading message fields or staging trailing `ByteSource` streams. Role-specific directional protocols eliminate unused codec and domain-type requirements across all three production roles: `BridgeWireProtocol` requires the 5 server-relevant codecs (both directions of `ParticipantId` and `ClientCommand`, plus outbound `StateMachineResponse` serialization), `CommandClientWireProtocol` requires only the 3 command-client codecs (outbound `ClientCommand` serialization, inbound `ParticipantId` deserialization, and inbound `StateMachineResponse` deserialization), and `AdminClientWireProtocol` (rooted strictly at `ParticipantIdentityCdm` without extending `ClusterWireSchema`) defines its own minimal `AdminWireMessage` sealed hierarchy (`AdminClientRequest`, `HandshakeResponse`, and `AdminClientResponse`) with a mirrored `adminWireMessageDc` table sharing identical wire discriminator bytes, requiring only the 2 participant-identity codecs (`ParticipantId` serialization and deserialization, rejecting `SubmitClientCommandReply` at byte 0 with zero dependency on `ClientCommand`, `StateMachineResponse`, record batches, or snapshots), while the full 6-codec `TestClusterWireProtocol` and raw `SingleNodeClientProbe` exist solely in test suites. Asynchronous RPC multiplexing maps in-flight request/response exchanges across a shared TCP connection via a 16-bit signed correlation identifier (`CorrelationId = Short`). Circular sequence arithmetic enforces signed 16-bit wrap-around difference (`(x - lastIssued).toShort > 0`) to detect when more than 32,767 subsequent requests have been issued since an in-flight awaiter `x`, evicting and failing the expired awaiter to prevent ambiguous response pairing upon circular sequence reuse across the signed boundary ( $2^{15}-1 \rightarrow -2^{15}$) without JVM 32-bit widening hazards. Trailing log batches (`batch: IArray[Record]`) and streaming state-machine snapshots (`SnapshotData[P]`) are framed within boundary-delimited packages without channel teardown on transmission faults.
- **Socket Lifecycle, Handshake Incubation & Receiver Continuity:** Inbound physical socket channels accepted via `AsynchronousServerSocketChannel` pass through an incubation phase to exchange handshake frames (`PeerHandshake` or `ClientHandshake`) before reaching active operational status. The `Receiver` instance created for an accepted socket channel must be retained across the entire lifetime of that channel and propagated directly to the active connection handle (`PeerConnection` or `ClientConnection`). Discarding the receiver after the initial handshake frame drops unconsumed bytes buffered during TCP reads into `DualEndedCircularStorage`, corrupting the byte stream for downstream consensus RPCs. The receiver is discarded and its direct buffer storage deallocated only if the handshake is rejected, encounters an I/O fault, or is superseded by a concurrent connection under deterministic tie-breaking.
- **Physical Network Loopback Test Harness & Ephemeral Port Resolution Invariant:** Multi-node loopback cluster testing binds transport bridges to ephemeral local ports (`InetSocketAddress("127.0.0.1", 0)`) to eliminate TCP port collisions across concurrent test executions. Dynamic peer address resolution maps logical node identifiers to dynamic socket addresses via a thread-safe registry (`ConcurrentHashMap[ParticipantId, SocketAddress]`), ensuring that when crashed or partitioned nodes are restarted with fresh socket channels and newly bound ephemeral ports, cluster discovery and reconnecting peers immediately resolve the updated local endpoints without static port configuration.
- **PipelinedTransmitter Two-Stage Enqueue-Before-Handoff Invariant:** In two-stage pipelined outbound transmission (`PipelinedTransmitter`, used across cluster services and the NIO2 consensus bridge alongside legacy `SequentialTransmitter`), callers must enqueue pending messages into the lock-free FIFO queue before attempting an atomic queue-count increment or idle-claim transition, guaranteeing visibility of the queued item before any completing serialization or transmission thread attempts to drain it, while decoupling control serialization from socket I/O transmission via isolated per-stage storage rings swapped on handoff.
- **Physical Transport Stream Snapshot Reception Invariant:** Streaming snapshot transfers over physical TCP channels serializes snapshot metadata (`SnapshotData`) and byte source streams across size-delimited boundaries via Generic Out-of-Line `ByteSource` Serialization (Model A). Snapshot metadata is encoded within the framed control package, while raw snapshot bytes stream out-of-line in a trailing chunked stream following `STREAM_FOLLOWS_SENTINEL`. The transport `Receiver` eagerly streams incoming chunks directly into staging storage (`ByteSink`) prior to consensus message delivery without buffering bytes in `DualEndedCircularStorage` or heap arrays, preserving zero-copy throughput while guaranteeing that unconsumed bytes remaining in receiver storage are seamlessly retained for subsequent consensus RPC frames.
- **Heartbeat-Free Application-Level Snapshot Atomicity & Transport Chunking Invariant:** In classical Raft, snapshot transmission mandates fine-grained application-level chunking RPCs (transferring byte offsets, raw chunks, and terminal flags) to interleave periodic heartbeats and prevent followers from incurring false election timeouts during large transfers. Because Lazy Raft is heartbeat-less and eliminates autonomous background election timers on followers, snapshot delivery cannot starve heartbeats or provoke spurious leadership elections. The consensus state machine contract treats snapshot replication as an atomic logical operation (`InstallSnapshot`), delegating frame partitioning, streaming channel transfers, buffer flow control, and byte reassembly entirely to the underlying cluster transport layer.
- **Dynamic Protocol Version Negotiation & Handshake Evolution Invariant:** Connecting peers and client sessions negotiate wire capabilities dynamically during channel incubation by exchanging supported version sets (`supportedVersions: Set[ProtocolVersion]`) in initial handshake frames (`PeerHandshake` and `ClientHandshake`). The accepting transport bridge computes the intersection of local and remote supported versions, selecting the highest mutually supported version via `newerFirstOrdering` (`common.minOption(using ProtocolVersion.newerFirstOrdering)`) and returning it in `HandshakeAck(responderId, agreedVersion)`. If the intersection is empty, the connection is rejected via `HandshakeReject` and closed immediately. The agreed version governs all downstream transmission and reception serialization cycles across the active connection lifecycle (`PeerConnection` and `ClientConnection`), decoupling rolling node deployments and wire-level protocol advancements from binary lockstep requirements.

### II. Storage SPI Contract (`Workspace` & `Storage`) & Persistence Boundary

- **Unopinionated Sequential Storage SPI:** The consensus participant accesses persistent state through the `Workspace` interface, managed by a host-provided `Storage` service (`load: Capture[WS]`, `save(workspace: WS): Capture[Unit]`).
  `Workspace` provides primitive sequential operations: appending raw records, truncating conflicting suffixes (`truncateSuffix`), truncating compacted prefixes (`truncatePrefix`), resetting logs to snapshot baselines (`resetLog`), and
  durably recording current terms and cast votes (`setTermAndVote`). `Workspace` is the single source of truth for compaction initiation and trailing retention count via `determineCompactionRetention(highestAppliedCommandIndex)`, keeping storage-specific metrics (such as persisted byte footprints or WAL segment ages) strictly encapsulated behind the persistence SPI without widening `Storage.save`.
- **Encapsulation of Raft Log Matching Invariants:** The storage SPI is intentionally unopinionated and completely decoupled from Raft consensus rules. It performs no term conflict detection, retroactive electorate scanning, or log matching
  verification. All Raft invariants—such as term-based conflict detection, uncommitted trailing suffix truncation, and configuration change extraction—are executed exclusively within the consensus state machine (`PrimaryState`) across the
  `CausalFence` before mutating the underlying workspace.
- **Atomic Causal Durability & Failure Semantics:** All mutations to `Workspace` are sequenced inside causal updates (`CausalFence.advance`). A failure of the underlying `Storage.save` represents an unrecoverable persistence fault; the consensus participant treats storage write failures as fatal to the active role, shutting down or restarting the participant as a crash-recovery event to prevent diverging volatile state from persistent history.
- **Workspace Adopted-Command & Release Deferral Ownership Invariant:** Symmetrical with snapshot ownership (`workspace.latestSnapshot`), `Workspace` is the sole owner of every `CommandRecord` payload adopted via `appendRecord` or `resetLog`. In-memory `Workspace` implementations invoke `discardClientCommand` on entries removed by `truncateSuffix`, `truncatePrefix`, or `release`, and delegate eviction of replaced `CommandRecord` payloads in `resetLog` to a caller-supplied borrow-aware retirement callback so an actively borrowed `StateMachine.applyClientCommand` payload is never discarded until application settles; durable WAL-backed implementations persist staged `ByteSource` payloads during `Storage.save`, release ephemeral staging storage immediately upon durability, and manage WAL segment reclamation autonomously without synchronous `getRecordAt` scans on `sequencer`. When releasing a workspace upon leaving stateful participation or encountering a storage save failure, `PrimaryState` closes the causal fence immediately while deferring physical `Workspace.release()` until any in-flight command applier settles.

### III. Application State Machine SPI (`StateMachine`) & Deduplication Boundaries

- **Sequential Command Application Contract:** The consensus engine interfaces with the business domain exclusively through the `StateMachine` trait (`applyClientCommand`, `recoverIndexOfLastAppliedCommand`, `takeSnapshot`, `installSnapshot`). Client commands committed across a majority quorum are applied sequentially in strictly increasing log index order. The state machine exposes its applied watermark through `recoverIndexOfLastAppliedCommand` during recovery to establish the commit floor. `StateMachine.applyClientCommand` borrows each command strictly for the duration of its returned `Capture` (symmetric with `installSnapshot`), never closing resources retained by `Workspace` or retaining `ByteSource` handles past settlement.
- **Dynamic Role Dispatch for Command Application Invariant:** Applying committed log records to the state machine is a participant-level obligation that proceeds continuously across stateful role transitions. Notification of state-machine command application dispatches dynamically to the participant's active role rather than the historical role instance that scheduled the applier. This guarantees that when a node transitions from follower to leader and commits subsequent client commands, the active leader directly receives state-machine application callbacks to fulfill matching in-flight client response covenants, preventing command response stalls across role transitions.
- **Non-Blocking Snapshot Generation:** When `Workspace.determineCompactionRetention` returns a non-negative retention count yielding a forward compaction target, the participant schedules a decoupled compaction run that re-evaluates `Workspace.determineCompactionRetention` after anchoring on the causal fence (preventing stale pre-handoff decisions from triggering redundant snapshots) before invoking `StateMachine.takeSnapshot()`. The state machine implementation must support taking snapshots without blocking concurrent client command execution, and must guarantee that the captured snapshot state reflects state transitions strictly up to the requested index.
- **Streaming Snapshot Carrier & Repeatable Async Reader Invariant:** The consensus engine models snapshot streams through `SnapshotByteSource`, which extends `readren.common.ByteSource` directly. `SnapshotByteSource` supplies fresh non-blocking `ByteSource.AsyncReader` instances on demand (`openAsyncReader()`). Raw, single-use streams or active channel cursors are forbidden in snapshot metadata to ensure that snapshots can be replicated concurrently to multiple lagging followers or re-transmitted upon packet loss without cursor degradation.
- **Zero-Copy Transport and Non-Blocking Async Invariant:** When backed by persistent files, `SnapshotByteSource` streams directly between disk and network channels using non-blocking asynchronous I/O and a single reusable 64 KiB direct transfer buffer, eliminating intermediate heap allocations (`IArray[Byte]`). In-memory environments wrap reusable direct memory buffers (`BufferByteSource`) without disk dependencies. Blocking channel transfers and file descriptor acquisitions are strictly offloaded from the single-threaded `sequencer: Doer`, returning asynchronous `Capture` handles to prevent latency spikes on the sequencer thread.
- **Persistence-First Snapshot Acceptance & Applier Decoupling Invariant:** Inbound `InstallSnapshot` replication executes log replacement and workspace persistence immediately inside the causal fence without awaiting completion of any in-flight `StateMachine.applyClientCommand` or `StateMachine.installSnapshot` execution, preserving strict FIFO causal ordering with pipelined `AppendRecords` RPCs (including stale-term committed-prefix snapshot ingestion) and preventing fast-RPC timeout cascades against slow state machines.
- **Commit Floor for Snapshot Replacement Invariant:** Replacing the local log with an adopted snapshot unconditionally advances the participant commit watermark to at least the snapshot's last included record index before triggering or continuing decoupled state-machine application.
- **Causal Fence Boundary for Log-Replacement-Aware Command Application Invariant:** The decoupled single-flight command applier never reads workspace records or adopts a new snapshot while a log replacement persistence write is in flight; upon observing an in-flight or persisted log replacement after an asynchronous state-machine step, it aborts obsolete log entries, re-anchors on the causal fence, and installs the latest persisted snapshot (skipping superseded intermediate snapshots) before resuming tail application or completing.
- **Compaction vs. Snapshot Replacement & StateMachine Serialization Invariant:** Decoupled log compaction commits conditionally via the causal fence, discarding and closing its generated snapshot if an intervening snapshot replacement superseded the compaction target, and `StateMachine.installSnapshot` awaits any in-flight `StateMachine.takeSnapshot` before executing so snapshot capture and installation never run concurrently.
- **Recovery Barrier Invariant:** `Starting` awaits completion of any prior workspace release, decoupled command/snapshot applier run, and in-flight snapshot capture before loading durable storage or recovering the state-machine watermark, and eagerly starts the applier on recovery when the commit watermark exceeds the recovered applied watermark.
- **Borrow-Aware Snapshot Lifecycle & Post-Persistence Retirement Invariant:** `Workspace.resetLog` and `Workspace.truncatePrefix` do not close superseded `SnapshotByteSource` instances directly; `PrimaryState` retires superseded handles strictly after replacing persistence settles (both on success and when save failure orphans the prior working handle) and after any active `StateMachine.installSnapshot` borrower completes, while `Workspace.release()` closes the workspace's active `latestSnapshot` once deferred behind any active applier run. `StateMachine.installSnapshot` operates strictly as a borrower of `SnapshotByteSource`, closing only the readers or channels it opens and never invoking `close()` on the source itself, while rejected `onInstallSnapshot` payloads that are not adopted into `Workspace` are closed immediately (avoiding duplicate closure if role transition occurred after adoption).
- **Unadopted Client Command Discard Contract (`ConsensusWireTypesCdm.discardClientCommand`):** `ConsensusWireTypesCdm` declares an abstract `discardClientCommand(command: ClientCommand): Unit` destructor (enforcing compile-time implementation wherever `ClientCommand` is bound and requiring strictly non-blocking, idempotent, non-throwing execution). Once a `ClientCommand` enters `ConsensusParticipant`, the consensus layer invokes `discardClientCommand` for commands rejected without workspace adoption (non-appending `onCommandFromClient` rejections across `Quiesced`, `Retiring`, `Joining`, `Follower`, `Isolated`, or pre-append `Leader` failure/abdication; whole-batch `onAppendRecords` / `onInstallSnapshot` rejections; and non-aliased duplicate prefixes skipped during `PrimaryState.tryFusingRecords`). Conversely, once `Leader.onCommandFromClient` appends a command to `Workspace`, `Workspace` owns it exclusively: leadership vacation (`Leader.handleExit` or post-append abdication during `Leader.onCommandFromClient`) never re-dispatches already-adopted commands internally to `Role.onCommandFromClient`, preventing both use-after-free after higher-term suffix truncation and dual-slot aliasing, and instead resolves the in-flight client response captor directly against the settled role (`RedirectTo` pointing to the followed leader when transitioning to `Follower`, or `Unable(LEADERSHIP_VACATED, ...)` otherwise).
- **Delegation of Monotonic Client Sequence Tracking and Deduplication:** The consensus engine treats `ClientCommand` as an opaque binary payload, deliberately omitting client identity tracking, monotonic sequence validation, and request
  deduplication from the distributed log. Because log compaction truncates committed log entries past snapshot boundaries, the consensus log cannot durably retain per-client sequence histories to filter replayed or retried commands across
  node crashes or leadership transitions. Delegating deduplication to the application state machine ensures that client sequence watermarks and transaction deduplication tables are preserved within domain snapshots, transferred atomically
  during snapshot installation, and survive log compaction without coupling the consensus storage SPI to application-specific session schemas.

### IV. Component Definition Module (CDM) Decomposition & Service Aggregation Invariant

The consensus core and its NIO.2 transport adapters are structured according to the general Scala 3 [Service and Component Definition Module (SDM/CDM) Patterns](adr-component-definition-module-pattern.md).

- **Directed Acyclic CDM Decomposition Invariant:** The consensus architecture decomposes into a directed acyclic graph (DAG) of fine-grained Component Definition Modules (CDMs) rooted in `ParticipantIdentityCdm` (declaring strictly `ParticipantId` and its canonical comparator) and `ConsensusWireTypesCdm` (extending `ParticipantIdentityCdm` with client commands, state-machine responses, and `ResponseToClient` while maintaining zero threading or execution dependencies). Administrative client modules (`ClusterAdminClientSdm` and `AdminClientWireProtocolCdm`) root directly at `ParticipantIdentityCdm` without depending on application commands or state-machine responses. Peer CDMs branch from `ConsensusWireTypesCdm`: `ConsensusClusterBridgeCdm` defines the cluster networking and membership SPI (`ClusterBridge`, `ParticipantInboundPort`, and single-threaded `sequencer: Doer` confinement); `ConsensusStorageCdm` defines the persistence SPI (`Workspace`, `WS`, `Storage`, and `sequencer: Doer` confinement) with zero coupling to electorate or primary-state internals; `ConsensusElectorateCdm` defines electorate strategies and quorum evaluation rules; and `ConsensusPrimaryStateCdm` defines primary-state orchestration (`PrimaryState`, `FusionReport`), remaining completely decoupled from network transport.
- **Electorate Domain Authority Terminology:** Within `ConsensusElectorateCdm`, consensus voting and membership authorities are modeled directly through the `Electorate` hierarchy—subclassed by `SoleElectorate` (single stable consensus) and `JointElectorate` (two-phase transitional consensus)—with membership transitions represented by `ElectorateChange` and participating cluster nodes modeled directly as `members`, avoiding semantic ambiguity with general cluster runtime settings.
- **Narrow Read-Only Structural View Traits (`PeerProgressView` & `LogTermLookup`):** To keep `ConsensusElectorateCdm` decoupled from mutable coordinator internals and prevent cyclic dependencies, the electorate CDM specifies minimal read-only view traits implemented by internal SDM classes for unidirectional data flow: `PeerProgressView` exposes strictly the append watermark and retirement flag needed for quorum progress calculations without coupling to `LearnerProgress` replication buffers, and `LogTermLookup` exposes strictly record term queries and snapshot index boundaries without coupling to `PrimaryState` or `CausalFence`.
- **Horizontal Self-Type Composition & Pure State-Mutator Decoupling:** Rather than forming a vertical inheritance tower, `ConsensusPrimaryStateCdm` declares a horizontal self-type requirement (`this: ConsensusStorageCdm & ConsensusElectorateCdm =>`) to unify `ParticipantId`, persistence SPI (`Workspace`, `WS`, `Storage`), `LogTermLookup`, and `sequencer` while preserving semantic honesty. State transitions inside `ConsensusPrimaryStateCdm` remain pure persistence pipelines completely isolated from coordinator role transitions (`become`) and coordinator identity (`boundParticipantId`): mutators return `Capture[PrimaryState]` executing `storage.save(workspace)` without inspecting or mutating active roles, accept coordination progress watermarks explicitly (such as `commitIndex: RecordIndex` for suffix truncation bounds) rather than reading mutable coordinator state, and allow persistence faults to be intercepted at the service boundary via decorating storage handles or causal fence observers to drive deterministic lifecycle transitions (such as quiescence).
- **Peripheral Adapter Decoupling Invariant:** Infrastructure adapters (such as `Nio2ClusterBridgeCdm`, `Nio2ClusterCommandClientSdm`, and `Nio2ClusterAdminClientSdm` in `consensus/nio2-cluster-bridge`, or persistence adapters such as `Nio2PersistenceCdm` extending strictly `ConsensusStorageCdm` in `consensus/nio2-persistence`) extend only their target CDM/SDM port and role-minimal directional wire protocol CDM (`BridgeWireProtocolCdm` with 5 codecs for server bridges; `CommandClientWireProtocolCdm` with 3 codecs for command clients; `AdminClientWireProtocolCdm` with 2 codecs for administrative electorate-change clients). Peripheral transport and persistence adapters must never inherit or implement internal consensus algorithm mechanics, primary-state orchestration, log matching routines, or quorum calculations, enforcing the Interface Segregation and Dependency Inversion Principles across physical network and storage boundaries.
- **NIO.2 Bridge & Client Hybrid Decomposition Inventory:** Because NIO.2 transport adapters can instantiate multiple independent runtime service instances per concrete CDM or SDM object, `consensus/nio2-cluster-bridge` applies a three-part hybrid decomposition:
  - *Instance-Scoped `Nio2ClusterBridge` Wiring & Lifted `ParticipantInboundPort`:* Mutable connection registries, coarse watchdogs, off-sequencer executors, channel groups, and caches remain scoped per service instance inside the nested `Nio2ClusterBridge` class and its eagerly instantiated `private final class` collaborators rather than hoisted onto `Nio2ClusterBridgeCdm`. Lifting `ConsensusClusterBridgeCdm.ParticipantInboundPort` out of the nested bridge class onto the bridge CDM contract eliminates path-dependent coupling to the runtime bridge instance, allowing collaborators to receive narrow dependencies and callbacks directly instead of holding back-references to `Nio2ClusterBridge`.
  - *Package-Private Mixin CDM Traits:* Components that genuinely depend on CDM abstract member types, path-dependent `sequencer` types, and derived wire codecs are organized as `private[nio2]` mixin traits: `Nio2PeerConnectionCdm`, `Nio2ClientConnectionCdm`, and `Nio2ConnectionEstablishmentCdm` (self-typed to and mixed into `Nio2ClusterBridgeCdm`), and `Nio2PooledClientTransportCdm` (mixed into `Nio2ClusterCommandClientSdm` and `Nio2ClusterAdminClientSdm`). Mutable or lifecycle-bound runtime state remains strictly inside instance-scoped nested runtime classes (such as `PooledClientTransport` and per-bridge connection classes), while abstract `val`s, immutable defaults, and stateless derived `lazy val`s may live on the traits. Where multiple host SDMs share a package-private mixin CDM, configuration bundles use `private[nio2]` `Nio2PooledClientTransportCdm.Config` as a companion requirement trait implemented by companion-scoped SDM configuration classes (`Nio2ClusterCommandClientSdm.Config` and `Nio2ClusterAdminClientSdm.Config`), while `Nio2PooledClientTransportCdm` declares the nested `private[nio2]` `TransportWireProtocol` port trait over `WireRequest` and `ClientAppResponse` (paired with host-specialized `PendingAttempt` request builders), implemented by `Nio2ClusterCommandClientSdm` and `Nio2ClusterAdminClientSdm` over `wireProtocol` so directional wire-protocol classes remain decoupled from pooled transport.
  - *Top-Level Package-Private Standalone Collaborators:* Narrow-dependency transport and protocol utilities requiring at most concrete types (`ClusterBridgeConfig`, `SchedulingDoer`, `Executor`, or directional wire protocol contracts)—specifically `ConnectionWatchdog` (paired with the `private[nio2]` `WatchedSocketChannel` contract trait), `TransportRuntime` / `TransportEndpoints` / `ChannelTransportContext`, and `EnvelopeMeasurer`—are extracted into top-level `private[nio2]` `final` classes (or traits for lightweight structural contracts), enabling independent instantiation, unit testing, and reuse across participant bridges and cluster clients without constructing a CDM hierarchy or incurring megamorphic dispatch.
- **Root SDM Service Composition Invariant:** The top-level service definition module (`ConsensusParticipantSdm`) serves exclusively as the aggregate namespace that unifies the peer CDMs (`ConsensusWireTypesCdm`, `ConsensusClusterBridgeCdm`, `ConsensusStorageCdm`, `ConsensusElectorateCdm`, and `ConsensusPrimaryStateCdm`) via mixin inheritance to construct and instantiate the concrete `ConsensusParticipant` actor. Downstream participant nodes and simulation harnesses implement `ConsensusParticipantSdm` directly, fulfilling all path-dependent type constraints without manual component wiring.

### V. Cluster Client Architecture (`ClusterCommandClientSdm` / `Nio2ClusterCommandClientSdm` & `ClusterAdminClientSdm` / `Nio2ClusterAdminClientSdm`)

- **Command Submission vs. Administrative Role Separation Invariant:** Linearizable application command submission (`ClusterCommandClientSdm`) is decoupled from administrative electorate reconfiguration (`ClusterAdminClientSdm`), allowing command clients to stay isolated from cluster membership mutation privileges while allowing administrative clients and external control planes to depend strictly on `ParticipantIdentityCdm` and 2 participant codecs without application command or state-machine codecs.
- **Clock-Free Transport-Agnostic Protocol Core & Required Transport Delegate Invariant:** Both `ClusterCommandClientSdm` and `ClusterAdminClientSdm` reside in `consensus/core`, maintain zero dependency on wall-clock timestamps, millisecond durations, or `SchedulingDoer`, and confine all routing and retry state strictly to `sequencer: Doer`. Each `ClusterCommandClient` and `ClusterAdminClient` instantiates and privately owns a dedicated `CommandClientTransport` or `AdminClientTransport` delegate via its `protected` SDM factory hook (`newCommandClientTransport` / `newAdminClientTransport`), invoking all delegate methods (including at-most-once `close()`) strictly on `sequencer` without blocking it, while delegating deadline determination via unboxed `opaque final type RequestDeadline = Long` (`determineRequestDeadline(command)` on `CommandClientTransport` for optionally command-specific deadline policy, `determineRequestDeadline()` on `AdminClientTransport`, and `isDeadlineReached`, whose encoding, units, and timer mechanism remain private to each transport implementation while permitting non-blocking lazy timer startup on invocation), `sequencer.Capture`-returning attempt dispatch (`sendCommand` / `sendElectorateChange`), and inter-round retry timing (`scheduleBackoff` returning `WakeUpToken`) without callback wrappers, custom cancellation handles, or caller-supplied per-request deadline parameters on client submission APIs.
- **Sticky Leader Routing, Cycle Suppression & Command/Admin Response Semantics Invariant:** Both clients cache a sticky, sequencer-confined `currentLeaderHint`, seed retry-round candidate queues upon backoff wake-up so leader hints and membership updates learned while sleeping take effect immediately, prioritize untried advisory candidates ahead of known and fallback participants with per-round cycle suppression, isolate `RequestDeadline` expiration `TimeoutException` notifications (preserving underlying cause chains) and shutdown failures (`close()`) onto dedicated `sequencer.run` turns so subscriber exceptions never abort `transport.close()` or sibling notifications, and preserve non-timeout diagnostic failures across subsequent per-attempt timeouts. `ClusterCommandClient` promotes `CommandAttemptFlag` across retries (`FIRST_ATTEMPT` -> `REDIRECTED` -> `LEADERSHIP_VACATED` / `FALLBACK` / `Unable.nextAttemptFlag`) and settles strictly on `Processed`. `ClusterAdminClient.requestElectorateChange` decouples administrative callers from single-participant wire `ElectorateChangeResponse` variants by resolving to the cluster-level `ClusterAdminClientSdm.ElectorateChangeOutcome` ADT (`Changed(electorateIndex)`, `AlreadyChanged(electorateIndex)`, `ConflictingChangeInProgress(inProgressRequestId, inProgressTargetParticipants)`, and `AllKnownParticipantsStopped(stoppedParticipants)`). `ClusterAdminClient` includes target electorate participants as lowest-priority recovery seeds, follows `AskTheLeader` advisories without inferring membership changes from redirects, updates routing pools monotonically behind the highest observed committed `RecordIndex` watermark (replacing `knownParticipants` and mutable fallback seeds strictly on higher watermarks with non-empty target sets while never regressing on lower, equal, or empty-electorate watermarks), evicts excluded or stopped nodes with non-empty successor hints while demoting empty-hint `Excluded`/`Stopped` nodes to preserve complete candidate coverage across multi-round shutdowns, reconciles `WaitGhostLeaderIsDemoted`/`CatchingUp`/`Secluded`/`RequestTrackingLost*` and transport faults across participants until `Changed` or `AlreadyChanged` (retaining `currentLeaderHint` only when the responding leader remains in the target electorate), retries matching `AnotherChangeInProgress` notifications via `scheduleBackoff`, returns conflicting changes promptly as `ConflictingChangeInProgress`, and settles with `AllKnownParticipantsStopped` only when a complete candidate round—including any concurrently absorbed active or fallback participants—finishes with every attempted participant explicitly returning `Stopped` and zero failures, timeouts, or non-`Stopped` responses, leaving callers with authoritative cluster inventory to distinguish a completed empty-electorate shutdown from an obsolete seed list.
- **Shared NIO.2 Pooled Client Transport Mixin CDM, Watchdog Sweeps & Resource Ownership Invariant:** `Nio2ClusterCommandClientSdm` (extending `ClusterCommandClientSdm`, 3-codec `CommandClientWireProtocolCdm`, and `Nio2PooledClientTransportCdm`) and `Nio2ClusterAdminClientSdm` (extending `ClusterAdminClientSdm`, 2-codec `AdminClientWireProtocolCdm`, and `Nio2PooledClientTransportCdm`) share the internal `PooledClientTransport` runtime over `TransportRuntime` and `ConnectionWatchdog` without generic transport type parameters or path-dependent casts. Both uphold non-blocking sequencer and NIO.2 socket-thread guarantees (offloading `contactAddressOf`, socket lifecycle calls, and framing/codecs), reject disallowed steady-state response discriminators at byte 0 (`SubmitElectorateChangeReply` on command clients; `SubmitClientCommandReply` on admin clients), enforce end-to-end `RequestDeadline` deadlines and optional per-attempt timeouts directly on `ConnectionWatchdog` coarse sweeps over queued pending attempts and `ShortSequenceRingMap` (evicting expired `CorrelationId` slots prior to trapping captors on separate `sequencer.run` turns while tracking sockets under the client watchdog role), fail only the affected request on isolated non-framing codec errors (`SerializationProblem` prior to wire output and `ByteSourceProblem`) without tearing down healthy pooled sessions, preserve receive-loop continuity across synchronous subscriber exceptions, route retry backoffs through `SchedulingExtension.schedule` capped by remaining deadline ticks, and close both unhanded sockets during concurrent handshake shutdown and staged reception resources whenever requests are rejected, expired, closed concurrently, or non-terminal while transferring staged ownership strictly for delivered `Processed` command responses.

---

## 9. Node Lifecycle & Control Plane Synchronization Invariants

- **Terminal Quiescence Irreversibility Invariant:** Quiescence is an irreversible terminal lifecycle state indicating that a retiring participant has satisfied its retirement obligations, committed its excluding configuration change, and
  acknowledged explicit quiescence authorization from the cluster leader. Because the active leader clears quiescence authorization tracking once acknowledged, it will never reissue quiescence permission for that configuration change.
  Resurrecting a quiesced participant under the prior configuration violates quiescence finality: upon receiving leader replication, the resurrected node adopts the excluding configuration and enters `Retiring`, but cannot re-obtain
  quiescence authorization. Host environments and supervisors must enforce finality upon receiving a quiesced notification by permanently dismantling the participant instance rather than maintaining node-level administrative resurrection
  targets.
- **Presumed Active Electorate Tracking under Epistemic Uncertainty:** Because an external control plane or coordinator interacts with the cluster strictly through client-facing endpoints without omniscient access to internal node logs, its
  view of cluster membership represents a presumed active electorate rather than proven internal state. The coordinator updates this presumed electorate strictly upon observing terminal configuration responses (`SuccessfullyChanged` or
  `AlreadyChanged`) or authoritative exclusion rejections (`Excluded`), using it alongside the target configurations of in-flight proposals to prioritize routing candidates and evaluate fault-tolerance quorum budgets.
- **Reconciliation of Indeterminate Configuration Responses:** When a leadership transition or network partition yields an indeterminate outcome for a proposed configuration change (e.g., loss of request tracking after an initial phase is
  logged or committed), the control plane must not prematurely abandon the proposal or revert its presumed electorate tracking. It must reconcile the proposal state with the newly elected leader until obtaining a definitive terminal
  response, preventing divergence between the consensus log and external control-plane tracking.
- **Leader Redirection Advisory Invariant (`AskTheLeader` Non-Membership):** Receiving an `AskTheLeader(suggested)` redirection communicates purely advisory peer-routing state with the responder's known leader at the head of `suggested`; it conveys no authoritative statement regarding active voting electorate membership. Because a leader excluded by a committed configuration change continues to lead as a transitional ghost leader to drive configuration convergence, the designated leader at the head of `suggested` may itself be excluded from the active electorate. The external coordinator must never mutate its presumed active electorate based on `AskTheLeader`. Active electorate membership is updated strictly upon receiving definitive terminal outcomes (`SuccessfullyChanged`, `AlreadyChanged`, or explicit membership derivation from committed configuration changes).
- **Ghost Leader Ballot Rejection Invariant:** A transitional ghost leader driving configuration convergence under a vanished (empty) electorate remains in the leader role strictly to dispatch quiescence permissions to excluded peers, but cannot grant ballots or participate in future elections. When receiving a ballot request while excluded by an active configuration that transitioned to an empty electorate, the ghost leader must immediately reject the vote request with a blank ballot rather than delegating re-entrantly to itself, ensuring that election requests fail fast when no valid electorate exists.
