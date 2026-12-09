# Actor Core Oracle

Normative contract and executable Lean model for the `src/` actor core.

- `CONTRACT.md`: scope, status lattice, guarantees, assumptions.
- `ORACLE.md`: shared case language, observations, comparison rules.
- `Basic.lean`: addresses, occurrences, endpoint state, status helpers.
- `Spec.lean`: executable weak transition relation.
- `Properties.lean`: first safety theorems.
- `Invariants.lean`: terminal-status invariant, structural `WellFormed` predicate.
- `Lemmas.lean` / `WFHelpers.lean` / `WF.lean`: structural `WellFormed` preservation for every event.
- `ContractLemmas.lean`: local-state continuity and isolation for `endOk`.
- `ContractExtensions.lean`: `CORE-CONT`, `CORE-ISO`, and `CORE-SUSP` lemmas
  (continuity, local-state frame, suspension/resume pending preservation).
- `Occurrences.lean`: stop/close/panic/cleanup retirement of admitted and
  delivered occurrences, dropped-label accounting, and conditional terminality.
- `Discipline.lean`: reachable selecting-in-flight discipline, unconditional
  retirement terminality, and the finite-closure `checkDiscipline` predicate.
- `Death.lean`: `CORE-DEATH` subscription/exit/notification extension model
  with a preserved duplicate-free watcher/notice invariant.
- `FullSpec.lean`: the full transition relation (`fullStep?`) with core
  projection, `WellFormed`/discipline transfer, and death-invariant transfer.
- `Effects.lean`: handler `send`/`stopSelf`/`suspendSelf` effects applied as
  legal core transitions, with trace and invariant preservation.
- `SchedulerLiveness.lean`: per-worker liveness under fair rounds and the
  scheduled-worker/driver refinement mapping.
- `AdminProtocol.lean`: request/reply protocol with authorization, correlation,
  at-most-once service, timeouts, census, and typed get/replace.
- `Limits.lean`: a reachable tag-`2` state rejected by the default bounds,
  pinning the fixed-bounds boundary.
- `Represent.lean` / `Live.lean`: trace-relative bounds theorem and the
  reachable live-target invariant.
- `Rename.lean` / `Sort.lean` / `Forget.lean` / `Canon.lean`: occurrence
  renaming, pending permutation, terminal forgetting, and their abstraction
  invariance lemmas.
- `Simulation.lean` / `SimulationFull.lean` / `Final.lean` / `Hid.lean` /
  `SimSetupProof.lean` / `SimulationUnconditional.lean` /
  `SimulationReachable.lean`: the relational non-canonical simulation chain and
  the unconditional reachable-step theorem.
- `Abstract.lean`: finite abstract state, bounds, symmetry canonicalization,
  direct and specification-facing abstract transitions.
- `CheckBFS.lean` / `CheckBFSMain.lean`: breadth-first closure of the abstract
  transition system with state/edge/depth metrics and a differential check
  against the depth checker.
- `Refinement.lean`: `ofState`/`toState`, representability, canonical-state
  simulation (`AbsSimulationCanonical`), and the documented renaming boundary.
- `Admin.lean`: privileged admin snapshot/replace/stop/suspend/resume model; `WellFormed` preservation and frame lemmas.
- `Ingress.lean`: worker-pass `Exec` model (drains, budgets,
  install-before-delivery, transfer permutation exactness).
- `Driver.lean`: engine driver poll/park/wake model.
- `Scheduler.lean`: multi-worker ownership, fair-round progress, tick ownership clearing.
- `Replay.lean`: case parser and oracle runner.
- `Fuzz.lean`: deterministic runtime/model corpus generator with coverage-guided retention and mutation.
- `Check.lean`: bounded exhaustive trace checker over a finite alphabet with a
  bitmask action-coverage accumulator.
- `VERIFICATION_SPEC.md`: JobSet-style verification architecture, inventory, adapter contract, coverage and gaps.
- `COVERAGE.md`: bounded-checker, adapter, and Rust line/region coverage report.
- `cases/core.cases`: shared regression histories.
- `obligations.md`: contract-to-evidence ledger and known gaps.

Run:

```sh
./ci.sh                 # fmt + check + BFS closure + multi-seed fuzz + coverage
./check.sh
./check-bfs.sh          # finite abstraction closure + depth differential
cargo test --locked -p swactor --test actor_core_oracle
cargo test --locked -p swactor-engine --test actor_core_engine
cargo test --locked -p swactor --test actor_core_trace
./coverage.sh
./minimize-selftest.sh
ACTOR_FUZZ_ROUNDS=4 ./fuzz.sh
```

`lean-toolchain` pins Lean 4.33.1 for elan; `check.sh` prints the resolved
version, compiles the model, and runs the case corpus. `ACTOR_CORE_DEPTH`
selects the bounded-checker depth (default 4; depth 5 has been run at
25,745,372 sequences with 0 failures; depth 6 was attempted and killed by the
host after ~5 minutes — see `COVERAGE.md`). The depth checker is bounded over
the declared finite alphabet and depth.

`check-bfs.sh` is the stronger state-space check. It explores every reachable
state of the finite abstraction until a fixed point and fails on non-closure,
an invariant failure, a selecting-in-flight discipline failure, a state/time
cap, or a depth-checker state missing from the closure. Bounds are `ACTOR_CORE_BFS_BOUNDS=A,O,T,V,L`; the default
`2,2,2,1,1` closes quickly for CI. `ACTOR_CORE_BFS_DIFF_DEPTH` (default 4)
controls the depth differential. A verified extended run uses
`ACTOR_CORE_BFS_BOUNDS=2,3,2,1,1` and `ACTOR_CORE_BFS_TIMEOUT=900`.
`(3,3,2,1,1)` now closes at 905,089 states / 8,930,208 edges (802.6 s on
t480); `(3,4)` remains over the resource budget. A cap is never reported as
closure.
`ACTOR_CORE_BFS_VERIFY_STEPS=1` additionally compares every direct abstract
step with the specification-facing step. `ACTOR_CORE_BFS_FULL_ALPHABET=1`
uses the complete declared alphabet instead of the state-local candidate
subset; CI runs it, and the candidate and full alphabets produce identical
closures at `(2,2)` and `(2,3)`.

The result is **abstraction-exhaustive** for the declared bounds, not
production-exhaustive: the concrete model has unbounded addresses,
occurrence ids, counters, and message values. Generated `.olean`/`.ilean`
files are ignored.

Verified on the `t480` host (8 cores, 15 GiB): `./check.sh` (depth 4, 0
failures, 22/22), `./check-bfs.sh` at `(2,2,2,1,1)` with step verification
(7,667 states, closure, 0 differential misses), the extended
`(2,3,2,1,1)` closure (28,387 states, 227,310 edges, depth 13, 0 differential
misses), the generated corpus replay, `actor_core_trace`, and the engine
harness all pass. The `(3,3,2,1,1)` run closed at 905,089 states in 802.6 s;
`(3,4)` exceeded the resource budget.

CI: `.forgejo/workflows/actor-core-verification.yml` installs the pinned Rust
nightly, `cargo-llvm-cov` 0.9.4, and elan, then runs `./ci.sh`;
`.forgejo/workflows/actor-core-nightly.yml` schedules the full 5400 s long
campaign; a bounded long-mode smoke (`ACTOR_FUZZ_MAX_SECONDS=45`,
8 rounds, 128 mutations) passes locally and on `t480` with 695 runtime / 731
model cases retained and replayed.
`ACTOR_FUZZ_ROUNDS` defaults to 4 in CI. Each round generates `ACTOR_FUZZ_CASES`
runtime candidates and `ACTOR_FUZZ_MUTATIONS` mutations (defaults 64/64),
retains coverage-adding cases, and replays both corpora. A full long campaign
(`ACTOR_FUZZ_LONG=1`, `ACTOR_FUZZ_MAX_SECONDS=5400`, 4 workers) completed 64/64
rounds in 637 s on t480 with 27,412 runtime and 28,158 model cases replayed and
exit 0.

Status: phases 0-5 plus the finite abstraction. The oracle has 10 passing
cases. The terminal-status invariant and structural `WellFormed` preservation
are proved over arbitrary traces. `CORE-CONT`, `CORE-ISO`, and `CORE-SUSP`
have local-state/pending lemmas; `CORE-DEATH` has a preserved
subscription/notice invariant (duplicate-free watchers, one notice per pair);
ingress has exact spawn/admin accounting and a transfer permutation theorem.
Stop, close, panic, and cleanup retire admitted/delivered occurrences
targeting the endpoint, and the replay emits one `dropped` observation per
discarded label. `Discipline.lean` proves the reachable invariant that every
`selecting` occurrence is in flight; retirement terminality is therefore
unconditional for reachable states. `Refinement.lean` proves simulation for canonical spellings
(`AbsSimulationCanonical`). `Rename.lean`, `Sort.lean`, `Forget.lean`, and
`Canon.lean` prove the three non-canonical step transformations;
`SimulationFull.lean`, `Final.lean`, and `SimSetupProof.lean` supply the
renaming and finite-permutation bridges; `SimulationUnconditional.absSimulation`
is the step-level theorem for reachable invariants, and
`SimulationReachable.absSimulation_reachable` is the unconditional theorem for
every trace from `emptyState` (bounds chosen at the target state).
`Represent.reachable_representable` gives the matching trace-relative
representativeness theorem. Delivery is lossy/reorderable at the contract
boundary; the `local` case policy is deterministic. The Rust harness
(`tests/actor_core_oracle.rs`) runs the scenario matrix; the engine harness
runs 8 scenario tests plus 1 declaration test (including the eight-config
worker-race corpus); `tests/actor_core_trace.rs`
checks the D1 trace hook directly; the generated runtime corpus now installs
the hook and asserts internal admit/deliver/begin/endOk/endPanic/lifecycle
events (a wrong-typed send followed by suspension leaves the mismatch event
pending and is covered directly by the trace test). The adapter matrix realizes
16/16 core actions and all 3 engine rows. `AdminProtocol.lean` adds authorization, correlation,
at-most-once service, timeout, census, and typed get/replace; the Rust
`admin_surface` covers timeout, delayed reply, double stop, and typed replace.
`SchedulerLiveness.lean` proves each worker drains after its own pending count
of fair rounds and maps a round step to one driver poll. `coverage.sh` measures per-scenario line, region, branch,
and per-transition yield and rewrites `COVERAGE.md`; `fuzz.sh` runs the
generated corpus and its coverage-guided retained corpus against the runtime.
Scoped reachable-region coverage is 100% (`RC_l` 98.02%, `RC_b` 86.61% raw
because compiler-instrumented and trace-hook-only unreachable arms remain);
every uncovered region is classified `unreachable`. Coverage is realization, not a
completeness claim. The state-space result is abstraction-exhaustive at `(3,3,2,1,1)`
(905,089 states, closure); `(3,4,2,1,1)` remains a resource cap. The universal
theorems cover the stated invariants over arbitrary traces, and the
trace-relative simulation/representativeness theorems cover arbitrary
non-canonical spellings. The production system remains unbounded.
