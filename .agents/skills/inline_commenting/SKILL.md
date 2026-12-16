---
name: inline-commenting
description: Criteria, placement, structure, and wording conventions for writing inline comments in this repository. Trigger this skill before authoring, editing, or refactoring code with complex logic, invariant/contract dependencies, mutable state shared across mutation sites, asynchronous wiring, or stateful transitions.
---

# Inline Commenting Guidelines

Follow these criteria, placement, structure, and wording rules when writing inline comments so readers can trace complex asynchronous and stateful logic linearly and without ambiguity.

## 1. When to Write Inline Comments

Write inline comments whenever any of the following conditions apply:

- **Complex logic:** The control flow, asynchronous wiring, concurrency interaction, or algorithmic step is non-trivial to trace at a glance.
- **Invariant or contract dependencies:** The correctness or ordering of the code depends on an architectural invariant, protocol contract, or caller/callee precondition that is not self-evident from the local syntax alone.
- **Shared mutable state:** The logic reads or updates mutable state that is also mutated elsewhere (for example, across callbacks, re-entrant turns, or sibling methods).

## 2. Placement & Locality

- **Colocate each comment with the exact statement it governs:** Never pack explanations of later subscription, wiring, or mutation statements into a single forward-looking comment above an earlier object declaration. Place each explanation immediately beside or above the statement that actually performs that step.
- **Separate object roles from call-site ordering:** Above an object instantiation, state *what the object is* and *what roles it fulfills*. Place *why it is subscribed or invoked in a specific order* at the wiring site itself.
- **Use bulleted role headers for consolidated objects:** When a single instance plays multiple roles or phases (for example, acting as an observer for two different `Captor`s), introduce it with a short header line followed by one indented `//   - ...` bullet per role.
- **Narrate complex asynchronous choreography in execution order:** In non-trivial multi-step wiring or state transitions, annotate each step sequentially so a reader can verify the execution flow top to bottom without jumping back to an earlier summary paragraph.
- **Preserve narrative completeness inside commented blocks:** When surrounding lines in an orchestrated block carry inline comments, also include brief narration for intervening straightforward statements if omitting them would leave a gap in the step-by-step flow. Avoid adding trivial restatement comments in isolation when surrounding lines are uncommented.

## 3. Semantics & Wording

- **Prioritize unambiguous clarity for non-native English readers:** Concise abstractions are acceptable when they are direct and immediately clear to a non-native English speaker. Avoid vague, idiomatic, or overly compressed verbs that hide the runtime mechanism (for example, `"allowed downstream steps to advance ..."`). Whenever a compact phrase could be ambiguous, write the literal mechanical cause-and-effect chain (`X happens, which causes Y and, therefore, Z`).
- **State trigger and timing conditions explicitly:** For subscriptions, callbacks, and guarded mutations, explicitly state *when* the action runs and under what state precondition (for example, before exposing a handle, after a captor settles, or provided a rollback was not invoked earlier).
- **Do not personify passive data:** Never write passive data values (messages, RPC payloads, snapshots, records, tokens, or bare flags) as grammatical subjects performing actions to save words. Name the actual executable or control-flow construct that performs the action—such as a method, handler, callback, component, check, or guard.
- **Lead executable step comments with imperative verbs:** Begin comments for executable statements with direct imperative verbs (`Create ...`, `Subscribe ...`, `Update ...`, `Skip if ...`), pairing what the statement does with *why* its position or guard matters.

## 4. Contrast Examples (Rejected vs. Accepted)

### Forward-Looking Block vs. Colocated Step Narration

```scala
// Rejected: packs later subscription order into a single dense block above the observer declaration.
// Register a single forwarding bridge on thisStepCaptor first and on lec second so FIFO runs completionObserver first.
val consolidatedObserver = new doer.MonoObserver[A] { ... }
if completionObserver ne CompletionIgnorer then thisStepCaptor.triggerSync(consolidatedObserver)
lastEnqueuedCaptor = thisStepCaptor
lec.triggerSync(consolidatedObserver)

// Accepted: role bullets at the declaration, ordering and trigger comments colocated at each step.
// Create a MonoObserver that works for both cases:
//   - as observer of lec (which settles when the previous step completes) to update lastCommittedCaptor and settle thisStepCaptor;
//   - and as observer of thisStepCaptor (which settles when this step completes) to forward its result to completionObserver.
val consolidatedObserver = new doer.MonoObserver[A] { ... }
// Subscribe consolidatedObserver to thisStepCaptor before exposing it so it is the first subscriber and executes before any later subscriber, after thisStepCaptor is settled.
if completionObserver ne CompletionIgnorer then thisStepCaptor.triggerSync(consolidatedObserver)
// Update this fence's lastEnqueuedCaptor to point to thisStepCaptor.
lastEnqueuedCaptor = thisStepCaptor
// Subscribe consolidatedObserver to the previous step's captor to update lastCommittedCaptor and settle thisStepCaptor when it settles.
lec.triggerSync(consolidatedObserver)
```

### Vague Compression vs. Explicit Cause-and-Effect

```scala
// Rejected: compressed verbs ("allowed", "advance") obscure what actually happened at runtime.
// Skip if synchronous rollback already settled thisStepCaptor and allowed downstream steps to advance lastCommittedCaptor.

// Accepted: literal cause-and-effect chain that is unambiguous to non-native English readers.
// Skip if primaryStateUpdater called rollback synchronously, which settled thisStepCaptor and, therefore, may have triggered subsequent steps that moved lastCommittedCaptor to a newer captor.
```

### Personified Passive Data vs. Actual Acting Construct

```scala
// Rejected: passive data ("InstallSnapshot RPC", "flag") is personified as the acting subject.
// An incoming InstallSnapshot RPC resets the log and advances commitIndex.
// The flag blocks re-entry while replacement is in flight.

// Accepted: names the actual executable or control-flow construct performing the action.
// When handling an InstallSnapshot RPC, onInstallSnapshot resets the log and raises commitIndex.
// The isLogReplacementInFlight guard blocks re-entry while replacement is in flight.
```
