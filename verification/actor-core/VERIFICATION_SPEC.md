# Swactor Actor Core Model-Based Verification Specification

| Field | Value |
|---|---|
| Status | Draft v0.1 |
| Scope | Actor core in `src/`, its worker transition, and the engine seam |
| Artifacts | Lean model, bounded checker, Rust adapters, generated cases, coverage report |
| Out of scope | Transport, distribution, raw-wire parsing, OS scheduling, full Rust refinement |

## 1. Purpose

Define one verification architecture in which:

1. Every actor-core surface is represented by a Lean transition system, or explicitly declared unmodeled with a reason.
2. Every model action has a Rust adapter and a total, deterministic observation.
3. Lean is used in two roles:
   - bounded exhaustive checker of legal traces and reachable states;
   - oracle for conformance histories, generated cases, and fuzz seeds.
4. Coverage is measured: adapter coverage, transition coverage, and Rust line/branch coverage from generated executions.
5. Gaps are visible: a Rust decision path with no model action is not silently counted as covered.

This adapts the JobSet model-based verification architecture to a Rust actor
runtime. Veil's `#gen_spec`/`#model_check` machinery is replaced by a plain Lean
executable model, a bounded checker, and a small generator.

## 2. Goals and non-goals

### Goals

| ID | Goal |
|---|---|
| G1 | Inventory every core surface; list every unmodeled surface with a reason |
| G2 | Prove the core contract invariants for arbitrary traces where possible |
| G3 | Exhaustively check bounded reachable traces against the finite invariant |
| G4 | Define one Rust adapter and observation per observable model action |
| G5 | Generate deterministic histories and fuzz seeds from the same transition system |
| G6 | Measure adapter coverage, transition coverage, and Rust coverage |
| G7 | Make model↔code gaps explicit |
| G8 | Keep model events named after Rust functions and worker phases |

### Non-goals

| ID | Non-goal |
|---|---|
| N1 | Proving raw input parsing or byte codecs |
| N2 | Proving the OS scheduler, threads, or memory model |
| N3 | Full Rust-to-Lean refinement |
| N4 | Transport, distribution, and remote delivery |
| N5 | Admin and extension behavior as part of the core contract |
| N6 | Performance, fairness, or latency verification |
| N7 | Exhaustive state-space exploration at production scale |
| N8 | CI dashboards or release gating |

## 3. Definitions

| Term | Meaning |
|---|---|
| **Model** | Lean definitions in `Basic.lean`, `Spec.lean`, `Invariants.lean` |
| **Action** | One model transition label: `spawn`, `admit`, `deliver`, `begin`, `endOk`, `endPanic`, `mismatch`, `recv`, `closeInbox`, `stop`, `cleanup`, `suspend`, `resume` |
| **Adapter** | Rust code that sets up a fixture, invokes the real runtime, observes the result, and compares it to the model |
| **Observation** | Total deterministic projection from Rust state/result to a model-visible observation |
| **Trace** | Sequence of actions and observations |
| **Oracle** | Lean model or bounded checker used to judge a Rust execution |
| **Coverage** | Adapter coverage, transition coverage, or Rust line/branch coverage |
| **Gap** | A model action without an adapter, or a Rust path with no model action |

## 4. Surface inventory

| # | Surface | Rust entry points | Model | Status |
|---|---|---|---|---|
| 4.1 | Admission / send | `Runtime::send_to`, `Ctx::send` | `admit` | modeled |
| 4.2 | Inbox | `Runtime::new_inbox`, `Inbox::try_recv`, `Drop` | `newInbox`, `recv`, `closeInbox` | modeled |
| 4.3 | Actor selection | `Worker::tick_all`, `AnyActor::handle_any` | `begin`, `endOk`, `endPanic`, `mismatch` | modeled; adapter uses `tick` |
| 4.4 | Lifecycle | `on_start`, `on_stop`, `stop_self`, panic cleanup | `start`, `stop`, `cleanup` | partial |
| 4.5 | Worker ingress | transfer/spawn/admin queues, `DeferredIngress`, budgets | `Ingress.pass` | modeled; adapters partial |
| 4.6 | Engine | core driver, park/wake, task substrate | `Driver.lean` | modeled; adapters in engine harness |
| 4.7 | Admin | `RuntimeAdmin` inspect/stop/suspend/resume/replace | `Admin.lean` state transitions and frame lemmas | privileged; modeled separately, outside core |
| 4.8 | Extensions | names, groups, watches, timers | not modeled | outside core |
| 4.9 | Transport/distribution | codecs, remote routing | not modeled | excluded |

## 5. Architecture

```mermaid
flowchart LR
  L[Lean model] --> B[Bounded checker]
  L --> P[Proofs]
  L --> G[Case/trace generator]
  G --> T[Rust histories]
  G --> F[Fuzz seeds]
  B --> O[Oracle]
  T --> A[Rust adapters]
  F --> A
  A --> C[Coverage report]
  A --> X[Gap list]
```

The contract is between the **Lean transition system** and the **Rust adapters**.
The Lean source-to-transition step is ordinary Lean elaboration; `Properties.lean`
and `Invariants.lean` are the proof layer; `Check.lean` is the bounded checker.

## 6. Abstraction and input classes

| Input | Classes | Bound in checker |
|---|---|---|
| Address | `0`, `1`, `2`, fresh | 3 addresses |
| Occurrence id | `0..3`, fresh | 4 ids |
| Message tag | `0`, `1` | 2 tags |
| Message value | `0`, `1` | 2 values |
| Actor status | fresh/running/suspended/stopping/poisoned | model enum |
| Occurrence status | admitted/delivered/selecting/consumed/panicConsumed/mismatch/dropped | model enum |
| Delivery policy | local, lossy | local in Rust; lossy in model |
| Budget | 0, 1, 2, default | Rust harness; not in checker |
| Panic | none, handler panic | model + Rust |

Raw values outside these classes are not enumerated. The bounded checker is a
finite slice, not a proof of all production states.

## 7. Adapter contract

Every observable action defines:

| Part | Responsibility |
|---|---|
| `Setup(action, inputs)` | Build runtime, actors, inboxes, config, and fixtures |
| `Invoke(fixture)` | Call the real API or tick the real host |
| `Observe(fixture)` | Total deterministic projection to case observations |
| `Expected` | Model next state or allowed observation set |

Rules:

| ID | Rule |
|---|---|
| A1 | Every observable model action has exactly one adapter |
| A2 | Every adapter has an observation and expected result |
| A3 | Environment actions are realizable by ticking, sending, or admin calls, not by editing model state |
| A4 | Fixtures are isolated per adapter |
| A5 | Adapter inputs are classes from §6 |
| A6 | Observation equality is the pass criterion |

Internal actions (`deliver`, `begin`, `endOk`) are not directly callable from
Rust. They are either witnessed by a `tick` adapter or observed through a
test-only trace hook. The current v0 protocol is model-level; the Rust harness
uses observable actions and maps back to the model. This is the largest
adapter gap.

## 8. Surface specifications

### 8.1 Admission and receiver typing

| Item | Content |
|---|---|
| Rust | `Runtime::send_to`, `Ctx::send`, `InboxRegistry::try_deliver`, `AnyActor::handle_any` |
| Actions | `admit`, `deliver`, `mismatch` |
| Properties | acceptance ≠ delivery; wrong type never reaches user code; failed admission creates no occurrence |
| Adapters | external send; inbox send; wrong-type send; unknown target |
| Current evidence | `admit_tracked`, `admit_unknown`; Rust `inbox_type_mismatch`, `actor_type_mismatch`, `unknown_target` |

### 8.2 Inbox

| Item | Content |
|---|---|
| Rust | `new_inbox`, `try_recv`, `recv`, `Drop` |
| Actions | `newInbox`, `recv`, `closeInbox`, `mismatch` |
| Properties | typed receive; single receive; drop removes address; later sends fail |
| Adapters | empty receive; typed receive; wrong-type send; drop then send |
| Current evidence | `recv_type_ok`, `closeInbox_removed`; Rust `inbox_typed`, `inbox_type_mismatch`, `inbox_closed` |

Bounded checker: `Check.lean` explores 1,119,364 event histories from four
initial states at depth 4; 1,786 reach a legal state; zero finite-invariant
failures; 22/22 alphabet actions including `drop`. This is bounded, not an
exhaustive state-space check.

### 8.3 Actor selection

| Item | Content |
|---|---|
| Rust | `Worker::tick_all`, `handle_any`, `on_start` |
| Actions | `start`, `begin`, `endOk`, `endPanic` |
| Properties | one in-flight handler; typed selection; panic isolation; state continuity |
| Adapters | tick after send; self-send; panic; sibling progress |
| Current evidence | `begin_requires_idle`, `begin_inFlight`, `begin_type_ok`, `endPanic_type_ok`; Rust `actor_continuity`, `panic_isolation` |

### 8.4 Lifecycle

| Item | Content |
|---|---|
| Rust | `stop_self`, `Runtime::stop_actor`, cleanup, suspend/resume |
| Actions | `stop`, `cleanup`, `suspend`, `resume` |
| Properties | stop clears pending; no handler after stop; suspended actor does not select |
| Adapters | stop-after-one; suspend/resume |
| Current evidence | `stop_clears_pending`, `cleanup_removed`; Rust `stop_after_one`, `suspend_resume` |

### 8.6 Finite abstraction and BFS closure

`Abstract.lean` defines the finite state space used by the closure checker:

| Component | Definition |
|---|---|
| Bounds | `(A,O,T,V,L)` bounds addresses, occurrence ids, type tags, message values, and local-state classes |
| Abstract state | arrays of `A` endpoints and `O` tracked occurrences plus the two cursors |
| Concretization | `toState` maps slots below the bounds, absent above them |
| Abstraction | `ofState` projects, sorts pending sets, forgets terminal occurrences, and canonicalizes occurrence identities |
| Step | `stepAbsDirect` mirrors `Spec.step?` on arrays; `stepAbs` is the specification-facing concrete-step-then-reabstract definition |
| Alphabet | `eventsFor` is the declared cartesian alphabet; `candidateEvents` is the live-state conservative subset used by BFS |

Terminal occurrence statuses are inert, so forgetting them preserves every
future behavior. Pending order is not observable by the contract: `begin` and
`recv` select by id, and delivery order is unconstrained. Occurrence ids are
interchangeable within a state; `canonOcc` sorts by target, status, type
result, message class, and pending/in-flight membership and assigns the
smallest ids. These are quotient maps, not weakening of the checked
invariants.

`CheckBFS.lean` performs breadth-first exploration with a visited set:

1. seed all declared initial states that fit the bounds;
2. for each state, check the bounds-relative structural invariant;
3. take every candidate transition, canonicalize, and enqueue unseen states;
4. stop only at a fixed point; a state cap or timeout reports
   `closure=false` and exits non-zero.

`ACTOR_CORE_BFS_VERIFY_STEPS=1` compares every direct step with `stepAbs` on
the reachable states. `ACTOR_CORE_BFS_DIFF_DEPTH` replays the depth checker and
requires every representable depth-`d` final state to occur in the BFS
closure. `cases/bfs-metrics.json` records bounds, states, edges, maximum
depth, failures, closure, event count, and elapsed time.

Measured closure bounds (host-dependent):

| Bounds `(A,O,T,V,L)` | States | Edges | Depth | Result |
|---|---|---|---|---|
| `(2,2,2,1,1)` | 7,667 | 48,556 | 12 | closure, 0 failures, depth-4 differential 0 misses |
| `(2,3,2,1,1)` | 28,387 | 227,310 | 13 | closure, 0 failures, depth-4 differential 0 misses |
| `(3,3,2,1,1)` | 905,089 | 8,930,208 | 18 | closure, 0 failures, 802.6 s on t480 |

`(3,4,2,1,1)` was attempted and exceeded the resource budget; it is not
claimed as closed. The measured closure bound is `(3,3,2,1,1)` on the
verification hosts. Separately, `Represent.reachable_representable` proves a
trace-relative parametrization: every trace from the empty state is
representable at some bounds, and `SimulationReachable.absSimulation_reachable`
proves the matching non-canonical step simulation; a single fixed bound over
arbitrary tags is not possible (`Limits.fixed_bounds_reject_tag_two`). This is the practical state-space ceiling for the current
occurrence/pending representation (see L10 in the gap ledger).

The result is **abstraction-exhaustive** for the declared bounds. It is not
production-exhaustive: `State` still has unbounded `Nat` addresses,
occurrence ids, counters, and message values. `Refinement.lean` proves
`stepAbs_sound`, `stepAbs_rep`, `abs_simulates_canonical` (simulation on
canonical concrete states), `absSimulationCanonical`, and full invariant
transfer (`checkWF_wellFormed`) from the bounds-relative BFS invariant to the
unbounded structural `WellFormed` predicate. `Canonical b s` means
`toState b (ofState b s) = s`; the checker starts from canonical states and
`stepAbs` re-abstracts after each step, so every visited state is canonical.
Arbitrary non-canonical spelling differs by terminal forgetting, pending-set
sorting, and occurrence-id renaming; that general renaming simulation is an
explicit claim boundary, not a proved theorem. The step-verification mode
exercises every direct step against the specification-facing step on all
reachable states. Stop, close, panic, and cleanup retire admitted/delivered
occurrences targeting the endpoint (`Occurrences.lean`), and `Replay.lean`
emits one `dropped` observation per discarded label.

### Symmetry and representativeness boundary

Pending queues are multisets at the contract boundary: neither delivery order
nor selection order is observable. `Abstract.canon` sorts pending sets and
`canonOcc` renames nonterminal occurrence ids by observable content
(target, status, type tag, value, pending/in-flight flags). The BFS therefore
explores one representative per symmetry class. This is a sound reduction for
the contract, and every abstract step is checked against a concrete step
(`stepAbs_sound`), so a reported counterexample is real. It is not a theorem
that the declared bounds represent every finite concrete trace: the bounds are
an under-approximation, `(3,4,2,1,1)` exceeded the resource budget, and
`(3,3,2,1,1)` reached the cap without closure. Closure at `(2,3,2,1,1)` is
abstraction-exhaustive for those bounds, not production-exhaustive. The general
symmetry/parametrization theorem remains an explicit claim boundary.

## 9. Generation and oracle

| Input | Generated artifact | Oracle |
|---|---|---|
| Model action | deterministic adapter test | model next observation |
| Trace | replay history | model trace |
| Bounded trace | bounded-check regression | finite invariant |
| Action + input class | fuzz seed | allowed observation set |
| Multi-worker schedule | stress case | allowed outcome set |

Current generator is the bounded checker's sequence set, the shared
`cases/core.cases`, and `Fuzz.lean`, which emits `cases/generated.cases` for
the Rust replay test `tests/actor_core_generated.rs` and `cases/model.cases`
for `Replay.lean`. The runtime corpus covers lifecycle, send/recv/close,
admin, metrics, worker, and tick commands; model-only internal rows are listed
by `fuzz.sh` and checked by the Lean oracle. The test-only `CoreTraceHook`
exposes every internal event for direct attribution, but the generated runtime
corpus does not yet assert internal deliver/drop/begin/end events; the
generated-corpus closure claim is limited to public-boundary observations.
`minimize-selftest.sh` runs the deterministic minimizer regression.

## 10. Coverage

| Metric | Definition | Current source |
|---|---|---|
| Adapter coverage `AC` | declared adapter rows with a scenario / model rows | `ACTION_ADAPTERS` plus engine contract rows; measured by `coverage.sh` |
| Transition coverage `TC` | actions whose mapped Rust regions ran in the declared scenario / model actions | per-scenario profiles, `coverage_manifest.json` |
| Rust line coverage `RC_l` | covered scoped lines / scoped lines | `coverage.sh`; generated in `COVERAGE.md` |
| Rust region coverage `RC_r` | covered scoped regions / scoped regions | `coverage.sh`; generated in `COVERAGE.md` |
| Rust branch coverage `RC_b` | covered scoped branches / scoped branches | `coverage.sh --branch`; generated in `COVERAGE.md` |
| Gap count | scoped functions with uncovered regions and no adapter | `coverage/gaps.json` gap ledger |

The exact file/function scope, per-surface thresholds, action-to-symbol map,
and gap classifications are checked in as `coverage_manifest.json`.
`coverage.sh` runs one test per scenario plus the trace-hook test, collects an
isolated llvm profile, merges the core and engine profiles, and rewrites the
generated sections of `COVERAGE.md`. Internal `deliver`/`begin`/`endOk`/
`endPanic` attribution remains function-level for the scenario matrix; the
`CoreTraceHook` provides event-level observation for trace tests.

Coverage measures realization, not correctness. High coverage does not replace
the contract proofs.

## 11. Gaps and completeness

Gap types: missing adapter; missing observation; unmodeled Rust block; missing
model action; stale model.

A surface is complete when:

1. every observable action has an adapter and observation;
2. every model transition is exercised;
3. every scoped Rust decision is reached or listed as a gap;
4. every property has a verdict and a test/trace;
5. code changes since the model are reflected in the mapping.

The repo is complete when every row in §4 is covered or explicitly unmodeled.

## 12. Assumptions and limits

| ID | Assumption/limit |
|---|---|
| L1 | Type tags are accurate `TypeId` values; wrong downcasts return `None` |
| L2 | Handler transitions are deterministic for a given local state and message |
| L3 | Panics are unwind panics caught at documented boundaries |
| L4 | OS scheduling is represented by an explicit schedule |
| L5 | The bounded checker covers only the classes and depth in §6 |
| L6 | Internal `deliver`/`begin`/`end` actions need a tick adapter or trace hook |
| L7 | Local Rust delivery may be stronger than the lossy contract |
| L8 | Admin and extensions are outside the core contract |
| L9 | Rust line/branch coverage is not a correctness proof |
| L10 | Transport/distribution are out of scope |

## 13. Phases and deliverables

| Phase | Scope | Deliverables |
|---|---|---|
| 0 | Contract, terminal invariant, bounded checker, inbox/admission adapters | `CONTRACT.md`, `Invariants.lean`, `Check.lean`, Rust harness, matrix |
| 1 | Structural `WellFormed` preservation | `WF.step_wf` for all events; `Lemmas.lean`, `WFHelpers.lean` |
| 2 | Actor selection/lifecycle adapters | lifecycle, panic, cleanup, isolation, death, distinct-occurrence adapters |
| 3 | Worker ingress `Exec` model | `Ingress.lean`; deferred ingress, budgets, spawn-before-delivery |
| 4 | Engine driver model | `Driver.lean`; non-reentrancy, wakeup, progress engine harness |
| 5 | Coverage wiring | `coverage.sh`, `coverage_manifest.json`, generated `COVERAGE.md`; per-scenario profiles, per-transition yield, gap ledger |

## 14. Open decisions

| ID | Decision | Options |
|---|---|---|
| D1 | Internal action exposure | resolved: test-only `CoreTraceHook` in `src/trace.rs`; events carry trace-local ids |
| D2 | Checker state exploration | resolved: finite-state BFS over `Abstract.lean`; depth checker kept as differential oracle |
| D3 | Generator output | shared text histories vs JSONL/jq |
| D4 | Coverage threshold | resolved: 100% reachable regions plus per-surface AC/TC; raw line/branch floors are regression guards |
| D5 | Liveness | safety only vs fair-driver conditional progress |

## 15. Requirement index

| Group | IDs | Meaning |
|---|---|---|
| G | G1–G8 | Goals |
| N | N1–N8 | Non-goals |
| A | A1–A6 | Adapter rules |
| L | L1–L10 | Assumptions and limits |
| D | D1–D5 | Open decisions |
