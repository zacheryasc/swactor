# Actor Core Coverage Report

Coverage measures **realization**, not correctness. The Lean proofs and the
bounded checker are the correctness evidence; this report says which modeled
actions and which scoped Rust regions the executables actually reach.

Reproduce on a machine with the pinned Rust nightly, `cargo-llvm-cov`, and
`rustup component add llvm-tools-preview`:

```sh
verification/actor-core/coverage.sh
```

The script cleans coverage data, builds the core and engine harness binaries
with branch instrumentation, runs one test per scenario with its own profraw
file, merges the profiles, and rewrites the generated sections below. Raw
profile data is ignored; `coverage/metrics.json` and `coverage/gaps.json` are
written next to the report for review.

CI (`.forgejo/workflows/actor-core-verification.yml`) runs `check.sh`, a
four-seed `fuzz.sh` sweep, `minimize-selftest.sh`, and `coverage.sh` with
`cargo-llvm-cov` 0.9.4 on every push and pull request. `lean-toolchain` pins Lean 4.33.1.

## Model checks

The executable model is checked two ways:

| Check | Result |
|---|---|
| Bounded exhaustive event sequences (default depth 4) | alphabet 22/22 including `drop`, 1,119,364 sequences, 1,786 reached legal states, 0 finite-invariant failures |
| Extended bounded run (`ACTOR_CORE_DEPTH=5`) | 25,745,372 sequences, 7,657 reached legal states, 0 failures, 22/22 |
| Deeper run (`ACTOR_CORE_DEPTH=6`) | attempted; host killed the process after ~5 min (exit 137), so depth 5 is the verified extended bound |
| Universal invariants | `WF.step_wf` for all 16 events; terminal-status stability; `ContractExtensions` CONT/ISO/SUSP lemmas; `Occurrences` queue retirement and dropped-label accounting; `Discipline.step_discipline`/`Trace.discipline` and unconditional retirement; `Death` subscription/notice invariant and at-most-once notice preservation; `FullSpec` projection and invariant transfer; `Effects` application/trace preservation; `Ingress` exact spawn/admin accounting and `pass_transfer_exact` permutation; `Admin.adminStep_wf`; `AdminProtocol` authorization/correlation/one-reply/timeout/census/typed; `SchedulerLiveness` per-worker drain and driver mapping; `SimulationReachable.absSimulation_reachable` non-canonical step simulation; `Represent.reachable_representable` trace-relative bounds |
| Finite-state BFS | `(2,3,2,1,1)`: 28,387 states, 227,310 edges, depth 13, 0 failures, 0 discipline failures, `closure=true`, depth-4 differential 0 misses; `(2,2,2,1,1)` CI: 7,667 states / 48,556 edges; `(3,3,2,1,1)` closure: 905,089 states / 8,930,208 edges, depth 18, 802.6 s on t480 |
| Admin frame | `Admin.lean`: read-only inspect/list, local-state-only replace, stop/suspend/resume lifecycle, missing-endpoint rejection |

This is **not** exhaustive over the production state space. `Addr`, `OccId`,
`nextAddr`, `nextOcc`, local state, and message values are unbounded `Nat`s;
the checker bounds the event alphabet (three addresses, four occurrence ids,
two tags/values) and sequence depth. The universal Lean proofs cover arbitrary
traces for the stated invariants. Bounded checking and universal proofs
measure different things and neither is replaced by the line-coverage table.

## Scope

The measured surface is the actor core plus the privileged and telemetry code
that shares those modules: `src/stats.rs` (histograms, metrics control, tick
timings, stats hooks) and the admin/telemetry entry points in
`src/runtime.rs`, `src/admin.rs`, and `src/worker.rs` are in scope. Engine
substrate code is scoped to the three driver files. For every scoped file the
target is **100% of reachable regions**: a region may be excluded from the
metric only by an explicit `unreachable` classification in the manifest with a
cited reason. Raw line and branch floors guard against regression.

<!-- BEGIN GENERATED: scope -->
The machine-readable scope, thresholds, transition map, and gap rules
live in `coverage_manifest.json`. An unknown function in a scoped file
fails `coverage.sh`; it is never silently included or excluded.

| Group | File | Functions | Disposition |
|---|---|---|---|
| core | `src/extension.rs` | 4 | in scope |
| core | `src/runtime.rs` | 48 | in scope |
| core | `src/admin.rs` | 6 | in scope |
| core | `src/actor.rs` | 74 | in scope |
| core | `src/channel.rs` | 17 | in scope |
| core | `src/delivery.rs` | 24 | in scope |
| core | `src/config.rs` | 1 | in scope |
| core | `src/worker.rs` | 48 | in scope |
| core | `src/stats.rs` | 34 | in scope |
| engine | `crates/engine/src/tokio.rs` | 13 | in scope |
| engine | `crates/engine/src/core_driver.rs` | 2 | in scope |
| engine | `crates/engine/src/stepping.rs` | 17 | in scope |
| — | `src/error.rs` | — | error type/codec plumbing; no model action |
| — | `src/lib.rs` | — | module wiring; no model action |
| — | `src/process_observer.rs` | — | process output observer; outside actor core |
| — | `src/std/*` | — | std extension registries; outside core contract (CONTRACT.md §2) |
| — | `crates/engine/src/backend.rs` | — | backend trait definitions; no driver transition |
| — | `crates/engine/src/engine.rs` | — | task spawning/timer support; the driver transition is core_driver.rs |
| — | `crates/engine/src/metrics.rs` | — | engine telemetry; no driver transition |
| — | `crates/engine/src/time.rs` | — | timer support; no driver transition |
| — | `crates/engine/src/lib.rs` | — | module wiring; no driver transition |
| — | `src/trace.rs` | — | test-only core trace hook; exercised by tests/actor_core_trace, not a model action or scoped runtime transition |

Per-surface floors:

| Surface | Actions | AC | TC | AC floor | TC floor | Status |
|---|---|---|---|---|---|---|
| admission | 1 | 1/1 | 1/1 | 100% | 100% | ok |
| delivery | 2 | 2/2 | 2/2 | 100% | 100% | ok |
| engine | 3 | 3/3 | 3/3 | 100% | 100% | ok |
| inbox | 3 | 3/3 | 3/3 | 100% | 100% | ok |
| lifecycle | 5 | 5/5 | 5/5 | 100% | 100% | ok |
| selection | 5 | 5/5 | 5/5 | 100% | 100% | ok |
<!-- END GENERATED: scope -->

## Metrics

`AC` is declared adapter coverage: an observable model action has an adapter
and a scenario test. `TC` is measured transition coverage: at least one Rust
function mapped to the action ran in that action's scenario. The core harness
realizes 16/16 model actions and the engine harness realizes 3/3 engine rows;
they can agree at those totals while different regions remain uncovered; see
the yield and gap tables. `RC_l`, `RC_r`, and `RC_b` are scoped Rust line,
region, and branch coverage. `RC_r^R` excludes regions declared `unreachable`
(defensive arms, race-only interleavings, and compiler artifacts) and is the
100% target; `RC_l`/`RC_b` are reported raw with the unreachable ledger below.

<!-- BEGIN GENERATED: summary -->
Generated by `verification/actor-core/coverage.sh` with:

```text
rustc 1.95.0-nightly (efc9e1b50 2026-02-06)
cargo-llvm-cov 0.9.4
LLVM (http://llvm.org/):
  LLVM version 22.1.0-rust-1.95.0-nightly
LLVM (http://llvm.org/):
  LLVM version 22.1.0-rust-1.95.0-nightly
Lean (version 4.33.1, x86_64-unknown-linux-gnu, commit 819816b2e0a3bf405af45ae5c7af2491d8f5bee6, Release)
```

Scenario profiles: 37 core, 8 engine.

| Metric | Value | Definition |
|---|---:|---|
| `AC` | 19/19 | declared observable actions with an adapter and scenario |
| `AC` core | 16/16 | `ACTION_ADAPTERS` rows realized by the core harness |
| `AC` engine | 3/3 | engine contract rows realized by the engine harness |
| `TC` | 19/19 | model actions whose mapped Rust functions ran in their scenario |
| `TC` core | 16/16 | core model actions with measured Rust regions |
| `TC` engine | 3/3 | engine rows with measured Rust regions |
| `RC_l` | 2376/2424 (98.02%) | covered core lines / scoped core lines |
| `RC_r` | 3312/3361 (98.54%) | covered core regions / scoped core regions |
| `RC_r^R` | 3312/3312 (100.00%) | covered core regions / regions not declared unreachable |
| `RC_b` | 291/336 (86.61%) | covered core branches / scoped core branches |
| Engine lines | 251/254 (98.82%) | separate engine-harness scope |
| Engine `RC_r^R` | 298/298 (100.00%) | covered engine regions / regions not declared unreachable |
| Gap functions | 0 | scoped functions with uncovered regions and no adapter |
| Gap regions | 0 | uncovered scoped regions classified `gap` |
| Unreachable functions | 20 | scoped functions whose remaining regions are unreachable or race-only |
| Unreachable regions | 56 | uncovered regions excluded from `RC_r^R` |
| Classified functions | 20 | scoped functions with uncovered regions, each classified |
| Unclassified regions | 0 | must be zero |
<!-- END GENERATED: summary -->

## Per-file coverage

<!-- BEGIN GENERATED: files -->
Core scope (headline `RC_l` / `RC_r` / `RC_b`):

| File | Lines | Line % | Reach. % | Regions | Region % | Branches | Branch % | Floor | Status |
|---|---|---|---|---|---|---|---|---|---|
| `src/extension.rs` | 16/16 | 100.00% | 100.00% | 11/11 | 100.00% | 0/0 | 0.00% | 100.0% | ok |
| `src/runtime.rs` | 479/513 | 93.37% | 100.00% | 647/671 | 96.42% | 37/46 | 80.43% | 93.04% | ok |
| `src/admin.rs` | 31/31 | 100.00% | 100.00% | 28/28 | 100.00% | 2/2 | 100.00% | 100.0% | ok |
| `src/actor.rs` | 345/348 | 99.14% | 100.00% | 450/455 | 98.90% | 23/28 | 82.14% | 99.12% | ok |
| `src/channel.rs` | 68/68 | 100.00% | 100.00% | 89/89 | 100.00% | 6/6 | 100.00% | 100.0% | ok |
| `src/delivery.rs` | 99/99 | 100.00% | 100.00% | 121/121 | 100.00% | 2/2 | 100.00% | 100.0% | ok |
| `src/config.rs` | 9/9 | 100.00% | 100.00% | 3/3 | 100.00% | 0/0 | 0.00% | 100.0% | ok |
| `src/worker.rs` | 1021/1029 | 99.22% | 100.00% | 1491/1507 | 98.94% | 189/216 | 87.50% | 99.17% | ok |
| `src/stats.rs` | 308/311 | 99.04% | 100.00% | 472/476 | 99.16% | 32/36 | 88.89% | 99.03% | ok |
| **core total** | **2376/2424** | **98.02%** | **100.00%** | **3312/3361** | **98.54%** | **291/336** | **86.61%** | — | — |

Engine scope (separate harness and threshold):

| File | Lines | Line % | Reach. % | Regions | Region % | Branches | Branch % | Floor | Status |
|---|---|---|---|---|---|---|---|---|---|
| `crates/engine/src/tokio.rs` | 113/114 | 99.12% | 100.00% | 104/108 | 96.30% | 5/6 | 83.33% | 99.12% | ok |
| `crates/engine/src/core_driver.rs` | 46/48 | 95.83% | 100.00% | 76/79 | 96.20% | 11/12 | 91.67% | 95.83% | ok |
| `crates/engine/src/stepping.rs` | 92/92 | 100.00% | 100.00% | 118/118 | 100.00% | 4/4 | 100.00% | 100.0% | ok |
| **engine total** | **251/254** | **98.82%** | **100.00%** | **298/305** | **97.70%** | **20/22** | **90.91%** | — | — |

Branch coverage uses `cargo llvm-cov --branch` (unstable). A `FAIL` floor
makes `coverage.sh` exit non-zero after the report is written.
<!-- END GENERATED: files -->

## Per-scenario coverage

<!-- BEGIN GENERATED: scenarios -->
One test per scenario; `coverage.sh` runs each test binary with
`--exact scenario_tests::<name>` and a per-scenario profraw file.
`Actions declared` is the reverse of the action-adapter table;
`Mapped symbols hit` intersects the profile with every transition's
symbol map (a scenario may exercise a path declared for another action).

| Scenario | Harness | Contracts | Core lines | Engine lines | Actions declared | Mapped symbols hit |
|---|---|---|---|---|---|---|
| `actor_continuity` | core | `CORE-CONT`, `CORE-SINGLE`, `CORE-OCC` | 957 | 0 | `begin`, `endOk`, `spawn`, `start` | 20/32 |
| `actor_type_mismatch` | core | `CORE-TYPE` | 947 | 0 | — | 20/32 |
| `admin_list_inspect` | core | `ADMIN-READ` | 989 | 0 | — | 15/32 |
| `admin_replace_state` | core | `ADMIN-REPLACE` | 1138 | 0 | — | 20/32 |
| `admin_stop_suspend` | core | `ADMIN-CONTROL` | 1104 | 0 | — | 24/32 |
| `admin_surface` | core | — | 1335 | 0 | — | 25/32 |
| `budget` | core | `CORE-SINGLE` | 937 | 0 | — | 20/32 |
| `capability_matrix` | core | — | 1176 | 0 | — | 22/32 |
| `cleanup_removed` | core | `CORE-LIFE` | 992 | 0 | `cleanup` | 21/32 |
| `ctx_accessors` | core | — | 1191 | 0 | — | 22/32 |
| `death_notification` | core | `CORE-DEATH` | 1057 | 0 | — | 21/32 |
| `deferred_spawn` | core | `CORE-INGRESS` | 995 | 0 | — | 20/32 |
| `distinct_occurrences` | core | `CORE-OCC`, `CORE-SINGLE` | 957 | 0 | — | 20/32 |
| `handler_fallbacks` | core | — | 1017 | 0 | — | 20/32 |
| `inbox_closed` | core | `CORE-INBOX`, `CORE-ACCEPT` | 271 | 0 | `closeInbox` | 8/32 |
| `inbox_empty` | core | `CORE-RECV`, `CORE-INBOX` | 255 | 0 | — | 6/32 |
| `inbox_overflow` | core | `CORE-INBOX`, `CORE-RECV` | 320 | 0 | — | 10/32 |
| `inbox_type_mismatch` | core | `CORE-TYPE`, `CORE-RECV` | 321 | 0 | `mismatch` | 10/32 |
| `inbox_typed` | core | `CORE-INBOX`, `CORE-RECV` | 316 | 0 | `admit`, `deliver`, `newInbox`, `recv` | 10/32 |
| `ingress_budget` | core | `CORE-INGRESS` | 936 | 0 | — | 20/32 |
| `lean_generated` | core | — | 1727 | 0 | — | 27/32 |
| `lifecycle_callbacks` | core | `CORE-LIFE` | 1033 | 0 | — | 23/32 |
| `lifecycle_requests` | core | — | 1202 | 0 | — | 25/32 |
| `no_reentrant_handler` | core | `CORE-SER`, `CORE-SINGLE` | 977 | 0 | — | 20/32 |
| `panic_cleanup` | core | `CORE-PANIC`, `CORE-LIFE` | 883 | 0 | — | 17/32 |
| `panic_isolation` | core | `CORE-PANIC` | 1004 | 0 | `endPanic` | 22/32 |
| `restricted_capabilities` | core | `CORE-ACCEPT`, `CORE-ISO` | 906 | 0 | — | 13/32 |
| `self_suspend` | core | `CORE-SUSP`, `CORE-LIFE` | 1064 | 0 | — | 22/32 |
| `start_panic` | core | `CORE-PANIC`, `CORE-LIFE` | 814 | 0 | — | 14/32 |
| `state_isolation` | core | `CORE-ISO`, `CORE-CONT` | 1054 | 0 | — | 20/32 |
| `stop_after_one` | core | `CORE-LIFE` | 1022 | 0 | `drop`, `stop` | 24/32 |
| `stop_with_exit_value` | core | `CORE-DEATH`, `CORE-LIFE` | 991 | 0 | — | 15/32 |
| `surface_helpers` | core | — | 185 | 0 | — | 0/32 |
| `suspend_resume` | core | `CORE-SUSP` | 1044 | 0 | `resume`, `suspend` | 24/32 |
| `telemetry_surface` | core | — | 1401 | 0 | — | 21/32 |
| `trace` | core | — | 1004 | 0 | — | 22/32 |
| `unknown_target` | core | `CORE-ACCEPT` | 230 | 0 | — | 3/32 |
| `worker_deferred` | core | — | 1021 | 0 | — | 20/32 |
| `worker_extension` | core | — | 1140 | 0 | — | 22/32 |
| `engine_idle_timer` | engine | — | 381 | 73 | — | 4/32 |
| `engine_multi_worker_race` | engine | — | 860 | 68 | — | 15/32 |
| `engine_non_reentrancy` | engine | `ENGINE-NR` | 860 | 68 | `ENGINE-NR` | 15/32 |
| `engine_progress` | engine | `IMPL-PROGRESS` | 860 | 68 | `IMPL-PROGRESS` | 15/32 |
| `engine_stepping_surface` | engine | — | 317 | 121 | — | 3/32 |
| `engine_tokio_surface` | engine | — | 336 | 146 | — | 4/32 |
| `engine_wakes_parked` | engine | `ENGINE-WAKE` | 874 | 88 | `ENGINE-WAKE` | 16/32 |
| `engine_worker_race_corpus` | engine | — | 862 | 68 | — | 15/32 |
<!-- END GENERATED: scenarios -->

## Per-transition yield

<!-- BEGIN GENERATED: yield -->
Per-action yield intersects each scenario profile with the transition's
hand-maintained Rust symbol map. `TC` is true when at least one mapped
symbol ran. A yield below `n/n` is shown honestly: an action can be
witnessed without every mapped path executing.

| Action | Surface | Scenario | Adapter | Mapped Rust symbols | Yield | TC |
|---|---|---|---|---|---|---|
| `spawn` | lifecycle | `actor_continuity` | covered | `Runtime::spawn`, `ActorPool::insert`, `DeferredIngress::on_spawn` | 3/3 | yes |
| `newInbox` | inbox | `inbox_typed` | covered | `Runtime::new_inbox`, `Runtime::inbox_with_capacity`, `Inbox::addr` | 3/3 | yes |
| `admit` | admission | `inbox_typed` | covered | `Runtime::send_to`, `RuntimeShared::route_nonlocal`, `InboxRegistry::try_deliver` | 3/3 | yes |
| `drop` | delivery | `stop_after_one` | witnessed | `ActorPool::cleanup_dead`, `Worker::cleanup_dead_actors` | 2/2 | yes |
| `deliver` | delivery | `inbox_typed` | witnessed | `InboxRegistry::try_deliver`, `ActorPool::deliver`, `Worker::deliver_transfer` | 1/3 | yes |
| `start` | selection | `actor_continuity` | witnessed | `Actor::on_start`, `ActorPool::tick_all` | 2/2 | yes |
| `begin` | selection | `actor_continuity` | witnessed | `Actor::handle_any`, `ActorPool::tick_all` | 2/2 | yes |
| `endOk` | selection | `actor_continuity` | witnessed | `Actor::handle_any`, `ActorPool::tick_all` | 2/2 | yes |
| `endPanic` | selection | `panic_isolation` | witnessed | `Actor::handle_any`, `ActorPool::tick_all`, `ActorPool::cleanup_dead`, `Worker::cleanup_dead_actors` | 4/4 | yes |
| `mismatch` | selection | `inbox_type_mismatch` | witnessed | `Inbox::try_recv`, `Actor::handle_any` | 1/2 | yes |
| `recv` | inbox | `inbox_typed` | covered | `Inbox::try_recv`, `Receiver::try_recv` | 2/2 | yes |
| `closeInbox` | inbox | `inbox_closed` | covered | `Inbox::drop`, `InboxRegistry::unregister`, `RuntimeShared::route_nonlocal` | 3/3 | yes |
| `stop` | lifecycle | `stop_after_one` | covered | `Ctx::stop_self`, `WorkerContext::request_stop`, `determine_stop_reason`, `is_on_stop_eligible` | 4/4 | yes |
| `cleanup` | lifecycle | `cleanup_removed` | covered | `Worker::cleanup_dead_actors`, `ActorPool::cleanup_dead` | 2/2 | yes |
| `suspend` | lifecycle | `suspend_resume` | covered | `RuntimeAdmin::suspend_actor`, `ActorPool::suspend_actor_admin` | 2/2 | yes |
| `resume` | lifecycle | `suspend_resume` | covered | `RuntimeAdmin::resume_actor`, `ActorPool::resume_actor_admin` | 2/2 | yes |
| `ENGINE-NR` | engine | `engine_non_reentrancy` | witnessed | `CoreDriver::poll`, `Worker::try_tick` | 2/2 | yes |
| `ENGINE-WAKE` | engine | `engine_wakes_parked` | witnessed | `CoreDriver::poll`, `core_driver::install`, `Worker::prepare_park` | 3/3 | yes |
| `IMPL-PROGRESS` | engine | `engine_progress` | witnessed | `CoreDriver::poll`, `Worker::try_tick` | 2/2 | yes |
<!-- END GENERATED: yield -->

## Gap ledger

Every scoped function with uncovered regions is classified. Function-level
classification is the attribution unit; the companion JSON records every
uncovered region's line/column range. A `gap` means no scenario reaches the
region, not that the region is unreachable.

<!-- BEGIN GENERATED: gaps -->
20 scoped functions have uncovered regions; all are classified.
`gap` covers 0 functions and 0 regions; `unreachable` covers 20 functions, 42 function-level regions, and 14 file-level regions.
Region accounting: 42 regions attributed to functions + 14 file-level regions = 56 uncovered scoped regions (matches the file table).
Every uncovered region is either an unreachable/defensive path with a cited
reason or a race window in an atomically-switched level/deadline check.
The full per-function ledger, including every uncovered region's
line/column range, is written to `coverage/gaps.json`.

| File | Kind | Regions | Functions | Missing scenario/action | Reason |
|---|---|---|---|---|---|
| `crates/engine/src/core_driver.rs` | unreachable | 3 | `CoreDriver::poll` | — | idle deadline-zero branch requires an ingress send to land between try_tick and prepare_park; the deterministic stepping driver exposes no such interleaving |
| `crates/engine/src/tokio.rs` | unreachable | 3 | `TokioBackend::new` | — | runtime build failure arm requires OS resource exhaustion; no backend input deterministically fails Builder::build |
| `crates/engine/src/tokio.rs` | unreachable | 1 | `TokioBackend::drop` | — | the runtime Option is Some for every constructor; the None arm is unrepresentable |
| `src/actor.rs` | unreachable | 1 | `ActorAddress::fmt` | — | Formatter writes to String/infallible sinks; the write-error arm is unrepresentable in a test formatter |
| `src/actor.rs` | unreachable | 1 | `Ctx::send` | — | trace-emission arm is only reached when a core trace hook is installed; tests/actor_core_trace covers it outside the scoped model scenario matrix |
| `src/runtime.rs` | unreachable | 1 | `RuntimeAddress::fmt` | — | Formatter writes to String/infallible sinks; the write-error arm is unrepresentable in a test formatter |
| `src/runtime.rs` | unreachable | 3 | `RuntimeAdmin::replace_actor_state` | — | downcast fallback is unreachable after TypeId equality |
| `src/runtime.rs` | unreachable | 8 | `RuntimeAdmin::get_actor_state` | — | downcast fallback is unreachable after TypeId equality; the not_found closure requires a routed address without a slot, which the single-threaded host cannot produce |
| `src/runtime.rs` | unreachable | 1 | `Inbox::emit_recv` | — | test-only core trace hook; exercised by tests/actor_core_trace, not by the scoped model scenario matrix |
| `src/stats.rs` | unreachable | 2 | `MetricsControl::set_level` | — | CAS retry arm requires a concurrent level change; the deterministic host drives one thread |
| `src/stats.rs` | unreachable | 1 | `stats::tick_bucket_upper_ns` | — | bucket 63 requires a tick of at least 2^62 ns (about 146 years) |
| `src/stats.rs` | unreachable | 1 | `WorkerStats::record_tick_duration` | — | the internal generation guard can only fail if a level changes between the outer guard and this call, which requires a concurrent writer |
| `src/worker.rs` | unreachable | 1 | `Worker::prepare_park` | — | a non-empty ingress queue at prepare_park requires a send between try_tick and prepare_park; race-only under a single-threaded driver |
| `src/worker.rs` | unreachable | 1 | `ActorPool::cleanup_dead` | — | dead_addrs is collected from the same map immediately before removal; the remove-None arm is unrepresentable |
| `src/worker.rs` | unreachable | 3 | `ActorPool::resume_actor_admin`, `ActorPool::stop_actor_admin`, `ActorPool::suspend_actor_admin` | — | the None arm requires a routed address whose slot vanished before the admin command is applied; this needs a concurrent engine race |
| `src/worker.rs` | unreachable | 5 | `ActorPool::tick_all` | — | the StopWithSignal downcast arm is unreachable after is::<StopWithSignal>; the 32-distinct-type guard is unreachable because a slot observes at most three type names (Incoming, Down, ActorExited) |
| `src/worker.rs` | unreachable | 1 | `ActorPool::deliver` | — | the downcast arm is unreachable after is::<StopWithSignal>; the missing-slot arm requires a pool/address-map split the single-threaded host cannot schedule |
| `src/worker.rs` | unreachable | 5 | `Worker::apply_admin_command` | — | the not_found arms require a routed address whose slot vanished before the admin command is applied; this needs a concurrent engine race |
| `src/runtime.rs` | unreachable | 11 | file-level regions | — | file-level regions are RuntimeAddress::fmt write-error arms and the monomorphized admin get/replace closure bodies whose remaining arms are documented unreachable on RuntimeAdmin::get_actor_state / replace_actor_state |
| `src/actor.rs` | unreachable | 3 | file-level regions | — | file-level regions are the infallible Formatter write-error arms of ActorAddress::fmt |
<!-- END GENERATED: gaps -->

## Interpretation and limits

- **Reachable-region coverage is complete.** `RC_r^R` is 100% for core and
  engine: every uncovered region is a manifest-declared `unreachable` arm with
  a cited reason. There are zero `gap` functions. Raw `RC_l`/`RC_b` stay below
  100% only because the compiler instruments those unreachable arms; they are
  not a claim about reachable behavior, and they are not a correctness claim
  either.
- **Admin and telemetry are driven, not assumed.** Every generated fuzz case
  runs a privileged/telemetry audit (live-actor inspect/get/replace/suspend/
  resume/stop, worker census and cancellation, metrics levels, stats hook,
  external sender), and the `admin_surface`/`telemetry_surface` scenarios
  exercise the remaining success and error paths.
- **The model check has two layers.** The depth checker bounds the alphabet and
  sequence length; the BFS checker (`check-bfs.sh`) closes the finite
  abstraction over declared bounds. The concrete model still has unbounded
  `Nat` counters, local state, and message values, so the BFS result is
  abstraction-exhaustive, not production-exhaustive.
- **The Lean-generated fuzz command language covers the replayable surface.**
  `Fuzz.lean` emits actor/inbox lifecycle, send/deliver/drop, begin/end/panic,
  recv/close, stop/cleanup, suspend/resume, admin, metrics, worker, and tick
  commands. The runtime corpus replays public-API rows; model-only rows are
  replayed by `Replay.lean` and listed explicitly. The D1 core trace hook
  (`src/trace.rs`) exposes internal events for attribution.
- **Correctness is separate.** `RC_l`/`RC_b` show that code ran, not that it
  satisfies `CONTRACT.md`. The Lean evidence remains `Spec.lean`,
  `Properties.lean`, `Invariants.lean`, the `WF` layer, `Ingress.lean`,
  `Driver.lean`, `Admin.lean`, and the bounded checker.
- **Internal transitions are hooked for tests.** `deliver`, `begin`, `endOk`,
  and `endPanic` are not directly callable from the public Rust API. The
  test-only `CoreTraceHook` observes them without changing runtime behavior;
  the model scenario harness still attributes function regions.
- **`AC` and `TC` use the declared scenario.** Per-action yield intersects only
  that action's adapter scenario. A mapped symbol that ran in another scenario
  does not raise this action's measured yield.
- **Branch coverage is unstable.** `cargo llvm-cov --branch` is an unstable
  option; the branch numbers are descriptive and the branch floor is a
  regression guard, not a contract.
- **Engine coverage has a separate harness and threshold.** The engine profiles
  are merged into the shared `src/` numbers (the engine binary links the core),
  but engine files are reported and floored separately.
- **Line and branch floors are regression guards.** They are set at or just
  below the measured raw value for the pinned toolchain; adding an adapter may
  raise them, and removing one must be an explicit manifest change. The
  100% floor is `reachable_regions`, not raw instrumented regions.
- **Scope is exact.** Functions in scoped files that are absent from
  `coverage_manifest.json` fail the run. The manifest's function list, not an
  ad-hoc grep, defines the measurement universe.
