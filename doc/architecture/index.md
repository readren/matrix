---
type: "Index"
title: "Matrix Project Knowledge Base"
description: "Index of all architectural and operational specifications."
tags: ["index", "documentation"]
timestamp: "2026-12-06T18:52:00Z"
---

# Matrix Project Knowledge Base

## Core Architecture

- [Multi-Raft System Architecture](system-architecture.md)
- [Lazy Raft Consensus Protocol Specification](lazy-multi-raft-consensus.md)

## Components

- [Sequencer Core](sequencer-core.md)
- [Cluster Binary Serialization & Macro Derivation](cluster-serialization.md)
- [Cluster Binary Serialization Developer Guide](cluster-serialization-guide.md)
- [Durable Co-located Storage Engine (consensus/nio2-persistence)](durable-storage-engine.md)
- [Consensus Simulation & Test Framework](consensus-test-framework.md)

## Guidelines

- [Coding Guidelines](coding-guidelines.md)
- [Common Primitives](common-primitives.md)
- [Byte Streaming Primitives (ByteSource & ByteSink)](byte-streaming-primitives.md)

## Design Decisions (ADRs)

- [CausalFence and the Decoupled Mutation Contract](adr-causal-fence-state-synchronization.md)
- [Service and Component Definition Module (SDM/CDM) Patterns](adr-component-definition-module-pattern.md)
- [Design of Scheduling and Timing Extensions](adr-scheduling-subscription-design.md)
- [Design Discussion Transcript: Lazy Multi-Raft](transcript-lazy-multi-raft-design.md)
- [Simplify Sequencer Error Handling](adr-simplify-error-handling.md)
- [Evaluation of Spare-Slot Pattern](adr-spare-slot-pattern-evaluation.md)
- [Generic Out-of-Line ByteSource Serialization and Constant-Memory Trailing Streams](adr-trailing-stream-bulk-byte-source-transfer.md)
- [Size-Agnostic Consensus Record-Batch Encoding, Isolated Deduplication Scopes, and Negotiated Inline-vs-Stream Placement](adr-record-batch-encoding-placement.md)
