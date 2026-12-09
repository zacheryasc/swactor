# Actor Core Obligations

Status: phases 0-6 plus the finite abstraction, the selecting-in-flight
discipline, the full death/effect layer, admin protocol, and fair-round
scheduler liveness. `lean-toolchain` pins Lean 4.33.1; `check.sh` prints the
resolved version and compiles the model without `sorry`.

## Evidence

| Layer | Artifact | What it establishes |
|---|---|---|
| Normative contract | `CONTRACT.md` | Scope, status lattice, guarantees, assumptions |
| Case protocol | `ORACLE.md` | Shared observation vocabulary and comparison rules |
| Executable model | `Spec.lean` | Legal transitions and statuses |
| Safety lemmas | `Properties.lean` | First mechanical checks of the contract |
| Oracle replay | `Replay.lean` | Shared cases execute against the model |
| Rust harness | `tests/actor_core_oracle.rs`, `crates/engine/tests/actor_core_engine.rs` | Emits the observation vocabulary; per-scenario tests drive measured coverage |
| Trace hook | `src/trace.rs`, `tests/actor_core_trace.rs` | Every internal action is observable in a test without changing runtime behavior |
| Finite abstraction | `Abstract.lean`, `CheckBFS.lean`, `Refinement.lean` | BFS closure over declared bounds, differential vs depth checker, step-mode cross-check |
| Occurrence retirement | `Occurrences.lean`, `Discipline.lean` | admitted/delivered occurrences targeting a retired endpoint are dropped; every selecting occurrence is in flight, so retirement is unconditional |
| Death discipline | `Death.lean`, `FullSpec.lean` | watcher/notice invariant, delivered pair removal, no second notice, full-step projection |
| Ingress exactness | `Ingress.lean` | remaining, delivered, and deferred transfer items permute the input queue |
| Handler effects | `Effects.lean` | recorded effects apply as legal core transitions and preserve `WellFormed`/discipline |
| Scheduler | `Scheduler.lean`, `SchedulerLiveness.lean` | fair-round safety, per-worker liveness, driver refinement mapping |
| Admin protocol | `AdminProtocol.lean` | authorization, correlation, at-most-once service, timeout, census, typed get/replace |
| Non-canonical simulation | `SimulationReachable.absSimulation_reachable` | every reachable concrete step has an abstract event at target-relative bounds; terminal forgetting, pending permutation, and occurrence renaming composed |
| Representativeness | `Represent.reachable_representable` | every trace from `emptyState` is representable at some bounds; fixed-bounds form is false (`Limits`) |

## Contract to evidence

| ID | Lean evidence | Oracle cases | Rust evidence | Status |
|---|---|---|---|---|
| `CORE-ACCEPT` | `admit_unknown`, `admit_tracked` | `unknown_target`, `close_inbox` | `inbox_closed`, `unknown_target` | covered |
| `CORE-OCC` | distinct occurrence ids by `nextOcc`; `distinct_occurrences`; `step_wf` | `distinct_occurrences` | `actor_continuity`, `distinct_occurrences` | covered |
| `CORE-DELIVERY` | `deliver`/`drop` transitions; `stop_clears_pending`; `stop_retires_discipline`, `closeInbox_retires_discipline`, `cleanup_retires_discipline`, `endPanic_retires_discipline` | `close_inbox`, `stop_discards_pending` | `stop_after_one`, `inbox_closed` | covered |
| `CORE-SINGLE` | `Trace.terminal_stable`, `consumed_stable`, `panicConsumed_stable`, `step_wf` | `actor_handle`, `distinct_occurrences` | `actor_continuity`, `budget`, `distinct_occurrences`, `no_reentrant_handler` | covered |
| `CORE-TYPE` | `begin_type_ok`, `recv_type_ok`, `endOk_type_ok`, `endPanic_type_ok` | `inbox_type_mismatch`, `actor_type_mismatch` | `inbox_type_mismatch`, `actor_type_mismatch` | covered |
| `CORE-SER` | `begin_requires_idle`, `begin_inFlight` | `actor_handle` | `no_reentrant_handler` | covered |
| `CORE-CONT` | `endOk_sets_local`, `begin_preserves_local`, `endOk_then_begin_local` | `actor_continuity` | `actor_continuity`, `state_isolation` | covered (model) |
| `CORE-ISO` | `endOk_local_isolated`, `localAt_endOk_other`, `start_sets_running`, `stop_sets_stopping`, `suspend_sets_suspended`, `resume_sets_running` | `state_isolation` | `state_isolation` | covered (model) |
| `CORE-INBOX` | `closeInbox_removed` | `close_inbox` | `inbox_closed`, `inbox_typed` | covered |
| `CORE-RECV` | `recv_type_ok` | `inbox_typed`, `inbox_type_mismatch` | `inbox_typed`, `inbox_type_mismatch` | covered |
| `CORE-LIFE` | start/stop/cleanup transitions; `stop_clears_pending`, `cleanup_removed`, `step_wf`, `stop_retires_discipline`, `cleanup_retires_discipline` | `stop_discards_pending`, `actor_panic` | `stop_after_one`, `lifecycle_callbacks`, `cleanup_removed`, `panic_cleanup` | covered |
| `CORE-PANIC` | `endPanic_type_ok`; poison/cleanup transitions; `step_wf`; `endPanic_retires_discipline` | `actor_panic` | `panic_isolation`, `panic_cleanup` | covered |
| `CORE-SUSP` | `suspend_sets_suspended`, `resume_sets_running`, `suspend_preserves_pending`, `resume_preserves_pending`, `suspend_then_begin_none`, `suspended_no_begin` | `suspend_resume` | `suspend_resume` | covered (model) |
| `CORE-DEATH` | `Death.lean`: `death_requires_removed`, `death_requires_exit`, `death_carries_exit`, `DeathInv`, `deathStep_inv`, `death_removes_watcher`, `death_no_repeat`; `FullSpec.fullStep_deathInv` | none | `death_notification`, `stop_with_exit_value` | covered (model): subscriptions are duplicate-free and each pair records at most one notice |
| `CORE-INGRESS` | `Ingress.pass`, `pass_ready_targets_installed`, `pass_spawn_exact`, `pass_admin_exact`, `pass_transfer_exact`, budgets | none | `deferred_spawn`, `ingress_budget` | covered (model): transfer is a permutation; spawn/admin accounting exact |
| `ADMIN-READ` | `admin_inspect_eq`, `admin_list_eq`; `AdminProtocol.census_atomic` | `admin_list_inspect` | `admin_list_inspect`, `admin_surface` census | covered |
| `ADMIN-REPLACE` | `admin_replace_local`, `admin_replace_preserves_tracked`, `admin_replace_preserves_cursors`; typed mismatch/match lemmas | `admin_replace_state` | `admin_replace_state`, `admin_surface` typed replace | covered (model + Rust) |
| `ADMIN-CONTROL` | `adminStep_wf`, `admin_suspend_sets_status`, `admin_resume_sets_status`, `admin_missing_*` | `admin_stop_suspend` | `admin_stop_suspend` | covered |
| `ADMIN-AUTH` | `AdminProtocol.issue_requires_authorized` | none | capability handle (`RuntimeAdmin`) | covered (model) |
| `ADMIN-CORRELATION` | `AdminProtocol.serve_correlated` | none | `admin_surface` reply address/timeout | covered (model) |
| `ADMIN-ONE-REPLY` | `AdminProtocol.serve_at_most_once` | none | `admin_surface` double stop / delayed reply | covered (model) |
| `ADMIN-TIMEOUT` | `AdminProtocol.timeout_no_reply`, `timeout_removes_pending` | none | `admin_surface` `timeout:Err(Timeout)` | covered (model + Rust) |
| `ADMIN-CENSUS` | `AdminProtocol.census_atomic` | none | `admin_surface` census reply | covered (model) |
| `ADMIN-TYPED` | `typed_get_mismatch_preserves`, `typed_replace_mismatch_preserves`, `typed_replace_matching` | `admin_replace_state` | `admin_surface` `replace_wrong_type` | covered (model + Rust) |
| `ENGINE-NR` | `Driver.poll_ticks_once`, `poll_no_recursive_tick`; `Scheduler.acquire_owned`; `SchedulerLiveness.acquire_driverView` | none | engine harness `engine_non_reentrancy` | covered (engine harness + scheduler abstraction; not Rust code refinement) |
| `ENGINE-WAKE` | `Driver.no_lost_wake` | none | engine harness `engine_wakes_parked` | covered (engine harness + driver/scheduler abstraction) |
| `IMPL-PROGRESS` | `Ingress.pass_ready_targets_installed`, `Driver.no_lost_wake`, `Scheduler.round_progress`, `SchedulerLiveness.roundN_drains` | none | engine harness `engine_progress`, `engine_multi_worker_race` | covered (fair-round safety + per-worker liveness; not OS fairness) |

## Residual boundaries

- General simulation and representativeness are closed above; the remaining
  boundaries are resource and scheduling scopes, not unproved contract rows.
- Engine/native fuzz harness stability: the `fuzz_ir` gate condvar now publishes
  its predicate under the waiter's mutex, removing a lost-wakeup that produced
  an intermittent 5 s join timeout; 100 consecutive local and 20 consecutive
  t480 full `fuzz_ir` runs pass. This is harness stability, not an engine
  semantic change.
- Trace-hook attribution is direct in `tests/actor_core_trace.rs`; the
  generated runtime corpus now installs the hook and asserts internal
  `admit`/`deliver`/`begin`/`endOk`/`endPanic`/lifecycle events for the
  synchronous paths. Wrong-typed actor sends that are followed by a suspension
  can leave the runtime `mismatch` event pending, so that row remains
  public-boundary and is covered directly by `tests/actor_core_trace.rs`.
- Fuzz-to-Rust-region accounting is measured for the scenario suite by
  `coverage.sh` and for the retained corpus by `fuzz-coverage.sh`
  (`ACTOR_FUZZ_COVERAGE=1 ./fuzz.sh`). The runtime seed set includes a
  four-worker/four-actor template; the engine harness has an eight-config
  worker-race corpus (`engine_worker_race_corpus`), though `fuzz.sh` itself
  does not generate engine cases.
- The full nightly campaign ran on t480 under `ACTOR_FUZZ_LONG=1`
  (`ACTOR_FUZZ_MAX_SECONDS=5400`, 4 workers): 64/64 rounds completed in 637 s,
  27,412 runtime cases and 28,158 model cases retained and replayed, exit 0.
  The run is round-capped before the 5400 s wall cap. It found and motivated a
  replay-harness fix: `flush`/`end` now pass the actor's current local state to
  `endOk` instead of hard-coding `0`, so admin-replaced state is preserved.
- Handler effects are applied by `Effects.applyEffects?` as subsequent core
  events. The runtime may interleave self-stop/suspend with handler return; the
  model chooses the post-`endOk` order and proves that order preserves the core
  invariants.
- `CORE-DEATH` is a conservative extension over `DeathState`; `FullSpec` proves
  the projection and invariant transfer, but lifecycle callbacks (`on_start`,
  `on_stop`, death notifications) are still modeled as transitions, not callback
  bodies. `ADMIN-*` authorization is a capability bit, not a transport or
  cryptographic authentication proof.
- Scheduler liveness is per-worker under the declared fair-round assumption. It
  is not a wall-clock or OS-fairness proof, and the refinement target is the
  `Driver` abstraction, not the Rust `CoreDriver`/`Worker` code.

## Coverage

See `COVERAGE.md`, generated by `coverage.sh` from per-scenario profiles.
Bounded checker: 1,119,364 histories, 1,786 reached, 0 invariant failures,
22/22 bounded actions including `drop`. BFS now also checks
`Discipline.checkDiscipline` on every visited state: `(2,2,2,1,1)` 7,667
states / 48,556 edges, `(2,3,2,1,1)` 28,387 states / 227,310 edges, both
`closure=true`, 0 discipline failures, depth-4 differential 0 misses.
`(3,3,2,1,1)` closed on t480: 905,089 states / 8,930,208 edges, depth 18,
`closure=true`, 0 invariant/discipline failures, 802.6 s. `(3,4,2,1,1)` remains
over the resource budget and is not claimed.
Structural `WellFormed` preservation is proved for all 16 events; the
selecting-in-flight discipline is proved for all 16 events and all traces.
Rust core harness: 37 scenario tests plus 2 matrix tests; direct adapters
9/16, witnessed 7/16, gaps 0/16. Engine harness: 6 scenario tests plus 1
declaration test. Lean-generated runtime/model corpora: the coverage-guided
`fuzz.sh` loop retains cases in `cases/retained.cases` and
`cases/model-retained.cases`; `tests/actor_core_generated.rs` replays the
runtime corpus and `Replay.lean` replays the model corpus. Measured with the
pinned toolchain: core `AC` 19/19, `TC` 19/19, `RC_l` 98.02%, `RC_r^R` 100%,
`RC_b` 86.61%; engine rows 3/3 at a separate threshold, `RC_r^R` 100%. All 56
uncovered core regions and 7 engine regions are classified `unreachable` with
cited reasons; there are zero `gap` functions. Coverage is realization, not
correctness.
