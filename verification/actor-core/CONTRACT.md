# Actor Core Behavioral Contract

Status: design draft for review.
Scope: the process-local actor core in `src/`, its worker transition, and the
engine seam that drives workers.

This document is normative for the Lean oracle. Rust conformance is empirical:
the oracle checks shared histories and generated traces; it is not a
Rust-to-Lean refinement proof. See `ORACLE.md` for the case protocol.

## 1. Terms

- **Endpoint**: an actor or an inbox in one address space.
- **Address**: an opaque endpoint identity. Addresses are not locations and
  do not promise a worker, thread, node, or transport.
- **Message occurrence**: one admitted submission. Two equal message values
  submitted twice are two distinct occurrences.
- **Admission**: the runtime accepts a send. Admission is not delivery.
- **Delivery**: an admitted occurrence is placed in an endpoint's pending set.
  Delivery may be dropped or reordered by the contract's delivery policy.
- **Selection**: an occurrence is moved from pending to in-flight for an actor,
  or returned by an inbox receive.
- **Consumption**: terminal selection by a handler or inbox receive.
- **Worker**: a logical owner of a disjoint actor set with one synchronous
  transition, `try_tick`.
- **Driver**: the execution host's single owner of one worker.
- **Engine**: the component that drives workers and hosts supporting work.

Normative words: **MUST**, **MUST NOT**, **SHOULD**, **MAY**.

## 2. Scope and trust boundary

In scope:

- actors, inboxes, addresses, typed message occurrences;
- admission, drop, delivery, selection, consumption;
- serialized actor execution, state continuity, isolation;
- receiver-side message typing;
- inbox close and receive behavior;
- basic lifecycle: start, stop, panic, suspend, resume, cleanup;
- worker ingress staging and budgets;
- engine driver non-reentrancy and wakeup obligations.

Out of scope:

- transport, serialization, retries, remote delivery, persistence;
- OS scheduling, thread memory model, and code generation;
- durability, exactly-once delivery, cluster membership;
- timers, names, groups, watches, and other extensions;
- admin mutation APIs;
- handler termination and user-code correctness.

Trusted assumptions:

- Rust's type system and safe-code guarantees hold; core forbids unsafe code.
- Type-erased payloads carry an accurate type tag, as `std::any::TypeId`
  does; a wrong downcast returns `None` rather than fabricating a value.
- A handler is deterministic for a given local state and message. The model
  does not constrain what user code does, only the effects it reports.
- Panics are unwind panics caught at documented boundaries. Abort panics,
  double panics, allocation failure, and destructor panics are outside the
  model.
- OS scheduling is represented by an explicit schedule. The model proves
  safety for every schedule; it does not prove a particular schedule occurs.
- Admin operations are privileged and outside the actor contract. They must
  not be used to justify actor behavior.

## 3. Occurrence status

Each admitted occurrence has exactly one status. Status transitions are:

```text
admitted  -> delivered | dropped
delivered -> selecting | consumed | mismatch | dropped
selecting -> consumed | panicConsumed
```

`consumed` means a handler completed or an inbox receive returned the message.
`panicConsumed` means an actor selected the message and its handler panicked.
`mismatch` means the receiver rejected the payload tag before user code saw it.
`dropped` means the occurrence was discarded without user code.

`consumed`, `panicConsumed`, `mismatch`, and `dropped` are terminal. No
transition may leave a terminal status or consume the same occurrence twice.

Delivery policy defaults:

- occurrences MAY be dropped;
- occurrences MAY be delivered in any order;
- each occurrence is delivered at most once;
- duplication is not part of the core contract. If a transport produces
  duplicate receipts, each receipt is a distinct occurrence and the
  application must deduplicate.

A `local` implementation policy may be lossless and ordered. That is an
implementation property and a refinement of this contract, never a guarantee
available to portable protocols.

## 4. Actor and message guarantees

| ID | Guarantee |
|---|---|
| `CORE-ACCEPT` | `send` either rejects without creating an occurrence or admits exactly one fresh occurrence. Admission alone never implies delivery or handling. |
| `CORE-OCC` | Occurrence identity is distinct from message value. Equal values submitted separately are distinct occurrences. |
| `CORE-DELIVERY` | Delivered occurrences may be reordered and MAY be dropped. No ordering (including per-sender order), latency, or eventual-delivery guarantee exists. |
| `CORE-SINGLE` | An occurrence is selected for user code at most once. Consumption is terminal. |
| `CORE-TYPE` | Message payloads are untrusted at the receiving boundary. An occurrence whose tag differs from the endpoint's declared type is consumed/dropped as `mismatch` and MUST NOT reach a handler, `try_recv`, or `recv`. |
| `CORE-SER` | At most one handler invocation per actor is in flight at a time. |
| `CORE-CONT` | A handler starts from the local state left by the previous completed handler. A panicking handler's local state is discarded with the actor and is not observed again. |
| `CORE-ISO` | Core exposes an actor through its address and handler invocations, not through its owned local state. Only the actor's handler and privileged admin operations may read or replace that state. |
| `CORE-INBOX` | An inbox is a typed endpoint in the same address space. Dropping its receiving handle closes it, removes its address, and causes later sends to fail. Accepted-but-unconsumed messages MAY be discarded on close. |
| `CORE-RECV` | `try_recv` is nonblocking and returns at most one pending message. `recv` blocks until it returns one pending message or a close error. Neither implies progress by actors or delivery. |
| `CORE-LIFE` | `on_start` runs at most once, before the first handler. `on_stop` runs at most once for graceful stop. A stopped or poisoned actor receives no further handlers. |
| `CORE-PANIC` | A handler or `on_start` panic poisons and removes the actor, discards its mailbox, does not call `on_stop`, and does not affect sibling actors. |
| `CORE-SUSP` | A suspended actor processes no messages. Pending messages remain pending until resume, stop, or cleanup. |
| `CORE-DEATH` | A monitor or watcher observes at most one death notification per subscription, after the actor is removed, carrying the recorded reason and exit value. |
| `CORE-INGRESS` | Worker ingress preserves each item exactly once. Actors spawned during a pass are installed before messages staged for them are delivered. |
| `ENGINE-NR` | Each worker is owned by at most one driver. Worker ticks for the same worker never overlap. |
| `ENGINE-WAKE` | Under the engine's scheduling policy, a parked driver is woken when work becomes available; a send is not silently lost behind a parking transition. |
| `IMPL-PROGRESS` | Conditional only: under fair driver scheduling, handler termination, and finite effects, a pending message at a runnable actor is eventually selected. This is not a core guarantee. |

## 5. Explicit non-guarantees

The core MUST NOT be assumed to provide:

- message delivery, ordering, or per-sender ordering;
- duplication, deduplication, at-least-once, or exactly-once delivery;
- eventual handling, fairness, starvation freedom, latency, or throughput;
- handler termination;
- mailbox bounds or backpressure;
- local reliability as a portable guarantee;
- persistence, recovery, retry, acknowledgement, or transport;
- actor migration, load balancing, or placement stability beyond spawn;
- admin isolation or persistence;
- extension semantics beyond the documented hooks;
- any behavior of the OS scheduler or Rust memory model.

## 6. Lifecycle

Spawn creates an address and a `fresh` actor. The first worker pass may run
`on_start`; after a successful start the actor is `running`. A start panic
poisons the actor.

A graceful stop sets the actor to `stopping`, discards queued occurrences, and
runs `on_stop` at cleanup. A panic sets `poisoned`, discards queued
occurrences, and skips `on_stop`. Cleanup removes the endpoint and its routing
entry. Death notification, when configured, is delivered after removal.

Suspension prevents selection but retains pending occurrences. Resume makes
them selectable again. Admin stop, replace-state, and suspend/resume are
privileged transitions outside this contract; when modeled, they apply only
between worker ticks.

## 7. Engine

Each worker MUST have at most one driver. A driver's `try_tick` runs one
synchronous worker transition to completion; it MUST NOT invoke the same worker
concurrently or recursively.

Ingress queues, spawn requests, and admin commands are drained by the worker.
A busy worker re-arms; an idle worker registers for wakeup before checking
queues and does not lose an enqueue racing with parking. Supporting work must
not stall actor ticks, and actor ticks must not stall unrelated supporting
work, under the engine's scheduling policy.

Core safety does not depend on fairness. `IMPL-PROGRESS` is stated only under
explicit fair-driver, termination, and finite-effect assumptions. `CORE-RECV`
never promises that a blocked caller is eventually woken.

## 8. Worker pass

A worker transition is bounded and ordered as follows:

1. drain a bounded spawn batch;
2. drain bounded transfer ingress, parking items for uninstalled actors;
3. drain bounded admin ingress;
4. run per-worker extension tick work;
5. visit each actor, run `on_start` once, process at most the actor message
   budget, and stage local sends;
6. drain a second bounded spawn batch;
7. install actors spawned during the pass, then deliver staged local messages;
8. handle extension requests from handlers;
9. clean up stopped or poisoned actors and emit death notifications.

Ordering between queues is not part of the contract. The pass is a refinement
of the weak spec; lossless routing is not guaranteed.

## 9. Rust mapping

| Rust construct | Model |
|---|---|
| `Runtime::send_to` | admission |
| `InboxRegistry` / transfer / pending-local | delivery |
| `ActorSlot.mailbox` | endpoint pending set |
| `Worker::try_tick` | one worker transition |
| `tick_all` / `begin` | selection |
| `handle_any` downcast | receiver type gate |
| `StopSignal` / `StopWithSignal` | lifecycle transition |
| `catch_unwind` | panic outcome |
| `address_map` | endpoint map |
| spawn requests | fresh endpoint |
| `Runtime::stop_actor`, admin | privileged lifecycle/admin transitions |

The mapping is reviewed, not proved mechanically. Kani and Loom cover the
small Rust primitives where the mapping is not obvious.

## 10. Change control

A change to a `CORE-*` statement requires:

- updating this document and the oracle cases;
- updating the corresponding Lean theorem or predicate;
- recording the mapping in `obligations.md`;
- running the shared histories against Rust.

Implementation changes that do not alter the contract must still pass the
oracle. A known implementation divergence is recorded, not hidden in a weaker
test.
