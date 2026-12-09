# Actor Core Completion Matrix

The executable matrix lives in `tests/actor_core_oracle.rs` as `CONTRACT_IDS`,
`SCENARIOS`, and `MATRIX`. The test fails if a contract id is missing, a row
names a missing scenario, a scenario names an unknown contract, or a scenario
is not listed under every contract it claims.

The main Rust harness observes public runtime behavior: send acceptance,
`try_recv` results, handler replies, panic isolation, stop effects, and admin
outcomes. Internal deliver/begin/end events are observed separately by the
test-only `CoreTraceHook` (`src/trace.rs`, `tests/actor_core_trace.rs`) and are
model-checked by `Replay.lean`.

| Contract | Lean evidence | Rust-observable scenario | Status |
|---|---|---|---|
| `CORE-ACCEPT` | `admit_unknown`, `admit_tracked` | `inbox_closed`, `unknown_target` | covered |
| `CORE-OCC` | `admit_tracked`, `step_wf` | `actor_continuity`, `distinct_occurrences` | covered |
| `CORE-DELIVERY` | `step_terminal`, `stop_clears_pending`, `retireTargeting_queued`, `retireTargeting_terminal_at`; `stop_retires_discipline`, `closeInbox_retires_discipline`, `cleanup_retires_discipline`, `endPanic_retires_discipline` | `stop_after_one`, `inbox_closed` | covered |
| `CORE-SINGLE` | `Trace.terminal_stable`, `consumed_stable`, `step_wf` | `actor_continuity`, `budget`, `distinct_occurrences`, `no_reentrant_handler` | covered |
| `CORE-TYPE` | `begin_type_ok`, `recv_type_ok`, `endOk_type_ok` | `inbox_type_mismatch`, `actor_type_mismatch` | covered |
| `CORE-SER` | `begin_requires_idle`, `begin_inFlight` | `no_reentrant_handler` | covered |
| `CORE-CONT` | `endOk_sets_local`, `begin_preserves_local`, `endOk_then_begin_local` | `actor_continuity`, `state_isolation` | covered (model) |
| `CORE-ISO` | `endOk_local_isolated`, `localAt_endOk_other`, `start_sets_running`, `stop_sets_stopping`, `suspend_sets_suspended`, `resume_sets_running` | `state_isolation` | covered (model) |
| `CORE-INBOX` | `closeInbox_removed` | `inbox_closed`, `inbox_typed` | covered |
| `CORE-RECV` | `recv_type_ok` | `inbox_typed`, `inbox_type_mismatch` | covered |
| `CORE-LIFE` | `stop_clears_pending`, `cleanup_removed`, `step_wf`, `stop_retires_discipline`, `cleanup_retires_discipline` | `stop_after_one`, `lifecycle_callbacks`, `cleanup_removed`, `panic_cleanup` | covered |
| `CORE-PANIC` | `endPanic_type_ok`, `step_wf`, `endPanic_retires_discipline` | `panic_isolation`, `panic_cleanup` | covered |
| `CORE-SUSP` | `suspend_sets_suspended`, `resume_sets_running`, `suspend_preserves_pending`, `resume_preserves_pending`, `suspend_then_begin_none`, `suspended_no_begin` | `suspend_resume` | covered (model) |
| `CORE-DEATH` | `Death.lean`: `death_requires_removed`, `death_requires_exit`, `death_carries_exit`, `DeathInv`, `deathStep_inv`, `death_removes_watcher`, `death_no_repeat`; `FullSpec.fullStep_deathInv` | `death_notification`, `stop_with_exit_value` | covered (model) |
| `CORE-INGRESS` | `Ingress.pass`, `pass_ready_targets_installed`, `pass_spawn_exact`, `pass_admin_exact`, `pass_transfer_exact`, budgets | `deferred_spawn`, `ingress_budget` | covered (model) |
| `ADMIN-READ` | `admin_inspect_eq`, `admin_list_eq` | `admin_list_inspect` | covered |
| `ADMIN-REPLACE` | `admin_replace_local`, `admin_replace_preserves_tracked`, `admin_replace_preserves_cursors` | `admin_replace_state` | covered |
| `ADMIN-CONTROL` | `adminStep_wf`, `admin_suspend_sets_status`, `admin_resume_sets_status`, `admin_missing_*` | `admin_stop_suspend` | covered |
| `ADMIN-AUTH` | `AdminProtocol.issue_requires_authorized` | none | covered (model) |
| `ADMIN-CORRELATION` | `AdminProtocol.serve_correlated` | `admin_surface` reply address | covered (model + Rust) |
| `ADMIN-ONE-REPLY` | `AdminProtocol.serve_at_most_once` | `admin_surface` double stop / delayed reply | covered (model + Rust) |
| `ADMIN-TIMEOUT` | `AdminProtocol.timeout_no_reply`, `timeout_removes_pending` | `admin_surface` `timeout:Err(Timeout)` | covered (model + Rust) |
| `ADMIN-CENSUS` | `AdminProtocol.census_atomic` | `admin_surface` census reply | covered (model + Rust) |
| `ADMIN-TYPED` | `typed_get_mismatch_preserves`, `typed_replace_mismatch_preserves`, `typed_replace_matching` | `admin_replace_state`, `admin_surface` `replace_wrong_type` | covered (model + Rust) |
| `ENGINE-NR` | `Driver.poll_ticks_once`, `Driver.poll_no_recursive_tick`, `Scheduler.acquire_owned`, `SchedulerLiveness.acquire_driverView` | engine harness `engine_non_reentrancy` | covered (engine harness + scheduler abstraction; not Rust code refinement) |
| `ENGINE-WAKE` | `Driver.no_lost_wake` | engine harness `engine_wakes_parked` | covered (engine harness + driver/scheduler abstraction) |
| `IMPL-PROGRESS` | `Ingress.pass_ready_targets_installed`, `Scheduler.round_progress`, `SchedulerLiveness.roundN_drains` | engine harness `engine_progress` | covered (fair-round safety + per-worker liveness) |

## Scenario observations

- `inbox_typed`: `created`, `send:ok`, `recv:7`.
- `inbox_type_mismatch`: wrong-type send is accepted and discarded; correct
  send is returned.
- `inbox_closed`: send after drop is rejected.
- `actor_continuity`: two messages observe counts 1 then 2.
- `actor_type_mismatch`: a wrong-typed payload produces no reply; a later
  correct payload replies.
- `panic_isolation`: a panicking actor does not prevent a sibling reply.
- `stop_after_one`: only the first handler completes; queued messages are
  discarded.
- `suspend_resume`: no reply while suspended; reply after resume.
- `budget`: one tick processes at most the configured actor budget.
- `deferred_spawn`: parent spawn and child send complete through staged
  ingress.
- `unknown_target`: send to an unregistered address is rejected.
- `distinct_occurrences`: two equal payload values produce two replies.
- `cleanup_removed`: a cleaned actor rejects sends and admin inspection.
- `lifecycle_callbacks`: start and stop each run once; queued work after stop is discarded.
- `panic_cleanup`: `on_stop` is skipped after a panic and cleanup removes the actor.
- `no_reentrant_handler`: a self-send does not re-enter the handler; max depth 1.
- `state_isolation`: admin snapshots observe independent actor state.
- `death_notification`: one watch notification is delivered after target removal.
- `ingress_budget`: one worker ingress budget admits one transfer per pass.
- `inbox_empty`: an empty inbox returns no value.
- `inbox_overflow`: a capacity-1 inbox retains overflow messages in order.
- `self_suspend`: a self-suspended actor wakes only after admin resume.
- `stop_with_exit_value`: a typed stop value reaches a watcher after removal.
- `start_panic`: an `on_start` panic poisons and cleans up the actor.
- `restricted_capabilities`: an empty capability set denies send and spawn.
- `admin_list_inspect`: census and inspect return current summaries; missing actors report not-found.
- `admin_replace_state`: replace changes only local state; a mismatched address is rejected.
- `admin_stop_suspend`: admin suspend blocks handlers; admin stop removes the actor.

## Lean-generated corpus

`Fuzz.lean` generates deterministic runtime and local-policy corpora in the
shared case protocol (`cases/generated.cases`, `cases/model.cases`). The runtime
corpus covers inbox/actor lifecycle, send/recv/close, stop/cleanup,
suspend/resume, panic, admin, metrics, worker, and tick commands.
`tests/actor_core_generated.rs` replays it through public APIs; `Replay.lean`
replays the local-policy corpus including internal deliver/drop/begin/end.
`fuzz.sh` runs the coverage-guided retention loop, replays both corpora, and
minimizes failures; `minimize-selftest.sh` exercises the minimizer on a
deterministic failing probe. Runtime-corpus admin transitions are restricted to
`Fuzz.adminSafe` states, where the runtime's idempotent suspend/resume/stop
flags agree with the model's core lifecycle preconditions. `deliver`/`drop`/`begin`/`end`/`panic` remain
model-only commands in the runtime corpus, but the replayer installs the
test-only `CoreTraceHook` and asserts internal
`admit`/`deliver`/`begin`/`endOk`/`endPanic` and lifecycle events for the
synchronous paths. A wrong-typed actor send followed by suspension can leave
the runtime `mismatch` event pending; that row remains public-boundary and is
covered directly by `tests/actor_core_trace.rs`.

## Engine harness

`crates/engine/tests/actor_core_engine.rs` supplies the ENGINE-NR,
ENGINE-WAKE, and IMPL-PROGRESS observations over the stepping and Tokio
backends. It also has a four-worker, multi-send scenario and an
eight-config worker-race corpus that exercise cross-worker routing and backend
stepping without OS threads. The root matrix
covers those rows under the engine harness plus the fair-round scheduler
abstraction; Admin rows are privileged operator-tool rows, modeled in
`Admin.lean` rather than `Spec.lean`; they are not part of the actor contract.

## Simulation and representativeness

| ID | Lean evidence | Scope |
|---|---|---|
| `L1` | `SimulationReachable.absSimulation_reachable`; `SimulationUnconditional.absSimulation` | Every reachable concrete step has an abstract event at bounds chosen for the target state. The chain composes terminal forgetting, pending permutation, and occurrence renaming; `Simulation.absSimulation_relational` is the intermediate conditional form. |
| `L2` | `Represent.reachable_representable`; `Represent.exists_bounds_representable` | Every trace from `emptyState` is representable at some bounds. A fixed-bounds theorem is false (`Limits.fixed_bounds_reject_tag_two`); `(3,4,2,1,1)` remains a resource cap. |

## Next matrix work

- Assert the remaining wrong-typed-send `mismatch` row when a generated case
  suspends before the runtime's next tick (the synchronous internal rows are
  now asserted).
- Keep the engine worker-race corpus in the regular harness; `fuzz.sh` does
  not generate engine cases.

## Action adapter coverage

`ACTION_ADAPTERS` in `tests/actor_core_oracle.rs` lists every model action.

| Action | Rust scenario | Kind |
|---|---|---|
| `spawn` | `actor_continuity` | direct |
| `newInbox` | `inbox_typed` | direct |
| `admit` | `inbox_typed` | direct |
| `drop` | `stop_after_one` | witnessed by stop cleanup |
| `deliver` | `inbox_typed` | witnessed by receive/tick |
| `start` | `actor_continuity` | witnessed by tick |
| `begin` | `actor_continuity` | witnessed by tick |
| `endOk` | `actor_continuity` | witnessed by tick |
| `endPanic` | `panic_isolation` | witnessed by tick |
| `mismatch` | `inbox_type_mismatch` | witnessed by receive |
| `recv` | `inbox_typed` | direct |
| `closeInbox` | `inbox_closed` | direct |
| `stop` | `stop_after_one` | direct |
| `cleanup` | `cleanup_removed` | direct |
| `suspend` | `suspend_resume` | direct |
| `resume` | `suspend_resume` | direct |

The adapter test rejects duplicate actions, unknown scenario names, a gap with
an adapter, or a non-gap without one.

- Direct adapters: 9/16.
- Witnessed through a tick/receive adapter: 7/16.
- Declared gaps: 0/16.
- Realized actions: 16/16.

This is a declared adapter matrix. Phase 5 measures it: `coverage.sh` runs one
test per scenario and intersects each profile with the Rust symbol map in
`coverage_manifest.json`. With the pinned toolchain the core rows measure
`TC` 16/16 and `AC` 16/16; per-action yield, per-file `RC_l`/`RC_r`/`RC_b`, and
the gap ledger are in `COVERAGE.md`. Engine rows are measured by the separate
engine harness and reported with a separate threshold.
