# Switchboard fuzzing reconciliation

Status: reconciliation completed with explicitly accepted platform and cleanup gaps, 2026-11-18; not a release approval. Native Windows and final Docker/Wine E2E qualification remain incomplete. The original review below is historical. Commands, executable identities, outcomes and retained cleanup ownership are recorded in the [evidence ledger](../specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md#reconciliation-evidence-2026-11-18).

## Implementation disposition

| Item | Resolution and verification boundary |
|---|---|
| F01 | Native adapter uses `forget-name`; Windows GNU release builds. Actual native Windows execution remains unqualified. |
| F02 | One saved-history lifetime predicate and prefix-preserving selection serve replay/reduction/adapters. Linux retained/full/selected/fresh checks pass. Earlier Wine runs preserved both case histories, but final current-source Wine replay qualification is blocked by Docker and is not reported as passed. |
| F03 | Process admission/reduction and final signatures preserve the session's termination cause and completion role. Process regressions pass. |
| F04 | Malformed decoding checks the independent successful prefix and terminal error; reduction retains both. Prefix and semantic reduction checks pass. |
| F05 | Unsupported replay is non-success; attempted/completed/unsupported counts and required-support qualification are separate. Actual Windows-target replay and mixed-campaign checks under Wine/Xvfb both correctly exited nonzero. |
| F06 | Linux-only EOF implementation, observations and process containment state are compile-gated; Unix-only test helpers are gated too. FreeBSD test-target type checking passes. |
| F07 | Schema-2 manifests record effective package features and compile-time provenance, separately from launch environment. Default/alternate builds and same-binary replays validate the distinction. |
| F08 | Pipe feeders are polled with both pumps while the source write half stays alive. Boundary payloads complete and child ownership is joined. |
| F09 | EOF before Ready or authoritative status is an error; real Exit and remote startup-error outcomes remain distinct. Regressions pass. |
| F10 | Driver obligations must be executable at admission and observed before completion credit; reducers retain required checks. Coverage contracts and the native driver campaign pass. |
| F11 | Independent final replay retains its actual outcome and compares the original invariant/class/causal role; alternate failures and success are not reproduction. Regressions pass. |
| F12 | Journals reference bounded, hash-bound saved plans and actions; admission/writing/recovery share budget enforcement. The live multi-megabyte plan and recovery corruption/budget checks pass. |
| F13 | Successful fresh live-membership completion centrally credits startup; failed/stale observations do not. Contracts and Linux startup qualification pass. Earlier Wine runs completed startup obligations but failed later; final Wine qualification remains incomplete. |
| F14 | Wine assertions retain their exact snapshot and early exits capture bounded raw output. Workload, evidence and cleanup failures remain separate. Capture/cleanup regressions pass; live final-mismatch qualification remains incomplete. |
| F15 | Expected identities are compared against frozen inputs before workload launch; provenance uses the same inputs. Atomic-replacement contracts and actual exact-build rejection pass. |
| Q01 | Both sanitized unchanged stress programs and original/pre-fix/current outcomes are retained in the corpus. Both current replays pass after pinning noq's upstream compaction fix; routine generator bounds were not used as closure. |
| Q02 | README documents the tested policy-enabled Linux release cross-build/copy/native-run route for both executables. Native Windows Job/ConPTY qualification remains not run. |
| Q03 | Offline fixture permissions are limited to process/thread creation outside actors and four exact relay/probe mint boundaries; timing still uses its exact registry. Policy/spec agree and compile contracts pass. |
| N01 | Redundant engine-construction smoke removed; behavioral execution and policy contracts retain the real obligations. |
| N02 | Browser fixture header now documents Ctrl-C, matching its existing shutdown mechanism. |
| N03 | Historical design sections are labeled; current status points to the ledger. README distinguishes seeded generation from materialized replay. |

### Accepted qualification and cleanup gaps

- The isolated Linux regression passed: all 17 fixed actions, all 12 generated cases and all 13 coverage labels, with clean cleanup. The saved plan and limits are identical to the earlier deadline failure. The ledger retains both outcomes and their distinct build identities.
- Native Windows remains **unqualified**, by explicit user decision to finish reconciliation with that platform gap recorded. The native F01/F02/F13/Q02 acceptance scenarios have not run. Cross-compilation and Wine do not satisfy native console/ConPTY acceptance.
- Final Docker/Wine E2E qualification remains **incomplete**, also explicitly accepted by the user. The latest soak hit member startup timeout; full replay timed out creating its network; selected replay was cancelled. The final independent-startup and final-byte checks did not start. These outcomes do not qualify F02/F13/F14.
- Owned-resource cleanup remains **incomplete**. The retained ownership roots and ownership-validated cleanup commands are in the ledger. No Docker restart, global prune or unrelated resource deletion was performed.
- No staging, commit, remote push or publication was performed. Existing unrelated worktree changes were preserved.

## Goal and working rules

Make the new fuzzers' replay, reduction, coverage and platform claims trustworthy without replacing the crate-local design or building a universal fuzz framework. The overall approach is sound: real components/processes, independent expected histories, bounded campaigns, materialized cases and negative-oracle checks.

Use the existing authorities:

- [Component specification](../specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_SPEC.md).
- [Component evidence ledger](../specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md).
- [E2E plan](../specs/drafts/SWITCHBOARD_E2E_FUZZ_PLAN.md).
- [Product behavior contract](../../apps/switchboard/SWITCHBOARD_SPEC.md).
- [Dashboard restrictions](../../crates/dashboard/AGENTS.md): telemetry consumer, never a controller of observed programs.

Re-read the relevant symbols before changing them; line anchors describe this review snapshot. Preserve other worktree changes. Fix causal defects, not diagnostic wording. Do not make a test green by suppressing errors, dropping a failing workload or treating unsupported execution as success. Keep product fixes independently attributable to their reproducers.

Priority meanings: **P1** blocks the affected advertised workflow; **P2** correctness/evidence defect; **P3** maintenance/documentation cleanup. A platform-specific finding does not invalidate the observed Linux regression pass.

## Verification baseline, not a new all-green claim

The preceding review inspected saved logs, actual artifact outcomes and selected source paths. No test/build/lint suite was rerun for this handoff; the read-only `git diff --check` was clean. Saved successes establish that tests ran, not that every current feature/platform is qualified.

| Evidence inspected | Observed result | Limit |
|---|---|---|
| `/tmp/{swactor,engine,transport}-corpus.log` | Passing campaigns: 30, 13 and 27 programs respectively | Bounded configurations; not workspace-wide qualification |
| `/tmp/{dist,tel,dash}-run.log` | Passing campaigns: 40, 24 and 12 programs respectively | Later source changes require their own evidence; these are historical logs |
| `/tmp/sb-accept3.log` and subsequent recorded test output | Switchboard: 7 tests / 53 programs passed | Includes a redundant composition smoke noted below |
| Recorded driver output and `/tmp/iroh-corpus/iroh-driver-32384-1795051408648575165` | 6 tests / 34 programs passed | No-default-feature lane; no native Windows claim |
| `/tmp/switchboard-e2e-6651-1795051712746153033/{summary,outcome,builds}.json` | Linux regression: 13 cases, all 13 coverage labels, no reported cleanup errors | Does not exercise the excluded stress workloads or native Windows |

The production binary SHA-256 matched that final E2E artifact when reviewed: `4154ca19ce52e2866d3e05ed59e16d175b81a23c7012a05ea0e1deb3f4f7dfb7`. Recompute after rebuilding; do not reuse that identity as evidence for new code. Temporary artifacts may disappear; preserve small sanitized reproducers before relying on them for handoff.

The old process artifact `/tmp/swactor-process-fuzz-artifacts/case-1885959047-19720-51` is **not proof of an unresolved production cancellation bug**. Its original program demanded pidfd-based `Finished` before fixture readiness could be observed. The current seed keeps cancellation, `Complete` and `Joined` without that inappropriate check; later passing results supersede the old campaign failure. Its reduction still demonstrates F03.

## Original correctness findings (historical review)

### F01 — P1: native Windows invokes a nonexistent subcommand

**Evidence:** [Windows action interpreter](../../tools/switchboard-e2e-fuzz/src/windows.rs#L837) invokes `switchboard forget NAME`; [production dispatch](../../apps/switchboard/src/main.rs#L313) accepts `forget-name`. Generated cases include `Action::Forget`, so this breaks the native Windows campaign even if earlier actions succeed.

**Reconcile:** use the production command spelling. Keep execution through the actual CLI, not a direct edit of the pins file.

**Acceptance:** on native Windows, forget an existing pin, forget it again, and verify the intended name behavior while an already-open session remains usable. A cross-build alone does not close the runtime qualification item.

### F02 — P2: Wine/Windows replay destroys retained soak fixtures

**Evidence:** [replay](../../tools/switchboard-e2e-fuzz/src/main.rs#L193) changes the profile to `Replay`. [Wine grouping](../../tools/switchboard-e2e-fuzz/src/wine.rs#L296) and [Windows cleanup](../../tools/switchboard-e2e-fuzz/src/windows.rs#L1256) retain fixtures only for `Soak`. A saved history whose next case uses a preceding retained session is therefore reset during replay. The validator already recognizes retained replay from case dependencies/retained sessions in [generate.rs](../../tools/switchboard-e2e-fuzz/src/generate.rs#L565).

**Reconcile:** derive fixture lifetime from saved history semantics, consistently across adapters, rather than from the UI operation's profile label. Preserve the prerequisite prefix when selecting a dependent case. A small shared decision helper is reasonable; a second replay executor is not.

**Acceptance:** save a two-case soak retaining a live session/name state; replay the full history and a dependent selected case on the affected lanes. The second case must observe the same retained fixture and valid prerequisite history. Fresh-case replay must still reset fixtures.

### F03 — P2: process minimization can delete the cause of termination

**Evidence:** [reducer](../../crates/process/src/fuzz_ir/corpus.rs#L299) accepts the same broad invariant after deletion; [validator](../../crates/process/src/fuzz_ir/schema.rs#L329) imposes no prerequisites on `Finished`. The retained artifact above reduces `Spawn(GatedInput), Cancel, Observe(Finished)` to `Spawn(GatedInput), Observe(Finished)`. Waiting for a deliberately gated live child to finish is a different timeout, not a reproduction of failed cancellation.

**Reconcile:** model the termination preconditions and preserve the causal operation/obligation when reducing. Extend signature precision only where needed; do not compare unstable error text or pin arbitrary step indexes. Keep existing readiness/backpressure protection.

**Acceptance:** reduction cannot remove the only cancel/stop/exit-release that makes completion obligatory. An otherwise valid live-gated program must not qualify as a same-failure candidate. Preserve the original and the final candidate's actual replay outcome independently.

### F04 — P2: malformed multi-frame oracle ignores the decoded prefix

**Evidence:** [frame oracle](../../apps/switchboard/src/fuzz_ir/frames.rs#L509) accumulates the expected successful prefix, but its error branch checks only `error`/`eof`. Missing, duplicated or invented frames before malformed/truncated input can pass that branch.

**Reconcile:** compare the successfully decoded prefix on failure as well as success. Keep the terminal error/EOF checks; do not require a damaged frame itself to be returned.

**Acceptance:** execute valid frames followed by a damaged frame. Copies of the observed history with a prefix frame removed, duplicated or substituted must fail the expected oracle identity; the real correct prefix plus error must pass. Reduction must retain the prerequisite valid-prefix/damaged-tail structure.

### F05 — P2: unsupported explicit replay can report success

**Evidence:** [Switchboard campaign loop](../../apps/switchboard/src/fuzz_ir.rs#L274) catches `unsupported_capability`, increments a count and returns a passing test; its banner uses all `cases.len()` as the number passed. A saved [Unix directory-mode case](../../apps/switchboard/src/fuzz_ir/names.rs#L191) replayed on Windows is a concrete unsupported path.

**Reconcile:** distinguish attempted, completed and unsupported programs. Explicit replay must report that it did not execute successfully, rather than return a green qualification. Routine optional lanes may remain explicitly unsupported, but must not satisfy required coverage or inflate passed counts. Do not turn a platform gap into a product failure.

**Acceptance:** replay one unsupported materialized case and obtain an unambiguous non-success outcome. A mixed optional campaign reports accurate completed/unsupported counts; required unsupported coverage cannot pass.

### F06 — P2: a Linux-only local-session body is not fully compile-gated

**Evidence:** [module registration](../../apps/switchboard/src/fuzz_ir.rs#L30) enables `session` for all Unix targets. In [observe_terminal_eof](../../apps/switchboard/src/fuzz_ir/session.rs#L658), the early non-Linux return does not remove the remainder from Rust type checking: `session` is declared only under `cfg(target_os = "linux")`, then used unconditionally. This is a source-level non-Linux Unix compilation defect, not a runtime test result from a macOS/BSD host.

**Reconcile:** put the whole Linux-dependent implementation behind the proper compile-time boundary and retain an explicit unsupported result for other targets, or narrowly gate the affected operation. Do not silently advertise Linux pidfd semantics as portable Unix behavior or unnecessarily remove portable frame/name coverage.

**Acceptance:** the affected test target type-checks on a supported non-Linux Unix target. Unsupported terminal-EOF execution has the reporting behavior from F05. Linux execution remains real child/terminal coverage.

### F07 — P2: component manifests can misidentify the tested build

**Evidence:** [core manifest](../../tests/fuzz_ir.rs#L183) lists only `std`, `serde` and `transport`, omitting enabled features such as default `getrandom` and selectable `no_random`, `tracing` and `wasm` from [Cargo.toml](../../Cargo.toml#L106). Core, [engine](../../crates/engine/tests/fuzz_ir.rs#L145) and [transport](../../crates/transport/tests/fuzz_ir.rs#L144) report the launch-time `RUSTUP_TOOLCHAIN` environment value, not necessarily the compiler that built a directly launched test binary. A toolchain name is also weaker than an exact compiler identity.

**Reconcile:** make the claimed fields accurate: all effective features of the owning package, the actual build/target/compiler identity where available, and a clearly separate optional launch environment. Do not label an environment guess as a compiled fact. Keep the small local schema; do not make a repository-wide manifest framework a prerequisite.

**Acceptance:** a default core run includes `getrandom`; supported alternate feature configurations produce distinct truthful manifests. Launching the same compiled test binary with a changed/unset `RUSTUP_TOOLCHAIN` must not relabel its build. Preserve replay compatibility or explicitly version any incompatible artifact change.

### F08 — P2: the pipe fixture deadlocks on admitted input sizes

**Evidence:** [pipe_echo_script](../../apps/switchboard/src/fuzz_ir/session.rs#L455) awaits writing the entire encoded stdin plus close frame into a 256-byte duplex before starting its reader. The two frame headers add ten bytes: 247-byte input already exceeds the buffer. [Admission](../../apps/switchboard/src/fuzz_ir/session.rs#L149) allows up to 4096 bytes for both `PipeEcho` and `Concurrent`. This is a deterministic fixture scheduling deadlock, not evidence that the production child mishandles backpressure.

**Reconcile:** poll the bounded feeder concurrently with the real input/output pumps, with correct EOF/ownership teardown. Do not shrink the accepted input range or enlarge the buffer merely to hide the scheduling defect.

**Acceptance:** replay inputs of 246, 247 and 4096 bytes, including two concurrent sessions. Exact stdout/stderr and exit 23 must be observed without a harness timeout, and all children/resources must be released.

### F09 — P2: EOF before Ready is modeled as a spurious product failure

**Evidence:** [ClientOutput oracle](../../apps/switchboard/src/fuzz_ir/session.rs#L816) sets the final EOF error only if `expected_ready` is true. Admitted `[Ping]` or `[Ping, Ping]` streams therefore expect no error. The actual [await_ready](../../apps/switchboard/src/shell_cli.rs#L77) correctly rejects EOF before Ready. This produces a false `switchboard.status` finding and can contaminate same-invariant reduction.

**Reconcile:** model both incomplete startup and incomplete post-Ready output as errors. Preserve the distinction between a real remote exit status and protocol/connection failure; do not change production behavior to agree with the oracle.

**Acceptance:** both ping-only streams yield `ready=false`, `error=true` without an oracle violation. Ready followed by EOF still fails appropriately; a complete Ready/output/Exit sequence still yields its real status.

### F10 — P2: driver coverage requirements are labels, not enforced obligations

**Evidence:** [SavedCase validation/execution](../../crates/iroh-driver/src/fuzz_ir.rs#L226) checks required-coverage string lengths but never reconciles those requirements with executed checks. [Carrier admission](../../crates/iroh-driver/src/fuzz_ir/carrier.rs#L72) permits empty steps; [execution](../../crates/iroh-driver/src/fuzz_ir/carrier.rs#L197) then creates no world and the oracle accepts empty observations. A valid-principal carrier case can thus declare `driver.carrier-binding` and pass without exercising it. Reductions copy the unchanged declarations.

**Reconcile:** distinguish requested, actually reached and completed obligations using observed actions/checks. Reject impossible requirements before execution where that can be established, and fail unmet required obligations afterward. Do not substitute a nonempty-step check alone for coverage verification: nonempty but irrelevant programs must not receive credit either.

**Acceptance:** the empty carrier example cannot pass its declared binding obligation; neither can an unrelated nonempty program. The actual carrier-verification operation can complete that obligation. Reduced/replayed programs report only obligations they actually retain and complete.

### F11 — P2: driver final replay labels a different failure as reproduced

**Evidence:** [failed_case](../../crates/iroh-driver/src/fuzz_ir.rs#L414) correctly separates a matching failure from the fallback branch, but the fallback writes `reproduced: other.is_err()`. A different invariant/class/causal role, including a fixture setup failure, is therefore recorded as successful reproduction.

**Reconcile:** derive reproduction solely from the original semantic signature; preserve a different failure as an alternate observed outcome. Keep final replay separate from the predicate that selected the candidate.

**Acceptance:** matching failure means reproduced; success and different-signature failure both mean not reproduced. The original evidence and alternate final outcome remain available even when minimization was nondeterministic.

### F12 — P2: admitted plans can exceed the first journal record's cap

**Evidence:** [plan admission](../../tools/switchboard-e2e-fuzz/src/generate.rs#L534) accounts for total evidence bytes, but [Evidence::new](../../tools/switchboard-e2e-fuzz/src/evidence.rs#L115) writes the whole plan as one record, subject to a separate [1 MiB record cap](../../tools/switchboard-e2e-fuzz/src/evidence.rs#L147). A bounded 300,001-byte binary workload with its byte-exact oracle can exceed that serialized record size while satisfying overall payload/stream/evidence/file limits. It is accepted, then fails before doing work.

**Reconcile:** align admission with the durable representation. Prefer referencing/hash-binding the already saved immutable plan, or another bounded representation that preserves required large-stream cases, over duplicating a huge plan inside one record. At minimum, reject impossible record sizes before allocating a supervisor/fixture. Do not silently discard oracle bytes or remove required queue-crossing coverage.

**Acceptance:** an adequately budgeted large-stream plan is usable, and an inadmissible representation receives a clear admission error before workload setup. Journal recovery still identifies the exact materialized plan, with record and total budgets enforced.

### F13 — P2: successful membership does not complete Startup on Wine/Windows

**Evidence:** [admission](../../tools/switchboard-e2e-fuzz/src/generate.rs#L810) allows Startup coverage from `Membership`. [Wine completion](../../tools/switchboard-e2e-fuzz/src/wine.rs#L527) updates recovery bookkeeping only, and the [Windows interpreter](../../tools/switchboard-e2e-fuzz/src/windows.rs#L713) only runs the barrier. Neither credits Startup. A saved start-operator/start-member/membership case with those nodes as its retained baseline can complete every operation and still fail coverage.

**Reconcile:** make admitted obligations and observed completion consistent across lanes. Credit successful membership evidence, not merely the presence of an action; retain the separate recovery/freshness requirements where applicable.

**Acceptance:** the minimal Startup case completes coverage on Wine/native Windows after the barrier actually succeeds. A failed or stale membership observation receives no credit.

### F14 — P2: Wine can delete the bytes that explain a failure

**Evidence:** [Wine's exact-stream oracle](../../tools/switchboard-e2e-fuzz/src/wine.rs#L464) reads the current private output file. An error in event handling bypasses the [final capture](../../tools/switchboard-e2e-fuzz/src/wine.rs#L568); the driver is dropped and the loop exits. Bytes written after the preceding periodic capture may be used to fail the oracle but never reach public evidence. Successful [supervisor cleanup](../../tools/switchboard-e2e-fuzz/src/supervisor_linux.rs#L290) then deletes the private root.

**Reconcile:** retain the exact bytes used by the failed assertion and perform bounded final capture on early exits before private cleanup. Preserve the original workload failure separately from evidence/cleanup problems. Do not keep whole private trees or secrets as a substitute for deliberate public evidence.

**Acceptance:** a final mismatching chunk immediately before an `expect` event survives in the raw artifact after cleanup. If capture itself fails, both the original finding and the evidence failure remain explicit.

### F15 — P2: replay checks identity before, not after, freezing the executable

**Evidence:** [replay precheck](../../tools/switchboard-e2e-fuzz/src/main.rs#L222) hashes the caller's mutable build path. [Supervisor freezing](../../tools/switchboard-e2e-fuzz/src/supervisor.rs#L145) happens later. If an atomic build replacement occurs between those points, freezing consistently copies/hashes the new executable and replay can run it without `--allow-cross-build`, recording `cross_build=false`. The source-before/copy/source-after checks correctly catch mutation during freezing, but not this earlier comparison gap.

**Reconcile:** carry the expected saved identities into the freeze/admission boundary and compare them with the actual frozen inputs before starting workload execution. Compute cross-build provenance from those same selected inputs; avoid a second independent precheck.

**Acceptance:** using owned fixture copies, replace the input between the initial selection and freezing. Exact replay must reject the mismatch; explicitly permitted candidate verification must record the changed build and cross-build status. No live/user binary needs to be mutated for this test.

## Evidence and platform decisions to reconcile

### Q01 — qualification risk: retain and disposition the excluded stress failures

**Evidence:** [large simultaneous stream exclusion](../../tools/switchboard-e2e-fuzz/src/generate.rs#L9) records an aborted-stream product finding. [Chunk generation](../../tools/switchboard-e2e-fuzz/src/generate.rs#L277) avoids one-byte fragmentation of large expanded shell commands. Previous saved outcomes include:

- `/tmp/switchboard-e2e-31028-1795046789300808001`: product `exit-status` failure, case 13 / step 384.
- `/tmp/sbe-stress-3`: product `stdin-delivery` failure, case 2 / step 30; the recorded investigation also found `too many gaps in stream buffer`.

These failures were observed on earlier binaries. This review does **not** establish that either still reproduces after the later shell-client BrokenPipe fix. Conversely, the passing default plan excludes these workloads and does not establish that they were fixed.

**Reconcile:** preserve sanitized materialized reproducers, original failure/build identity and the product contract involved. Run those exact programs against the candidate build once the owning fix is ready. If reproducible, fix the responsible product behavior or obtain an explicit contract/scope decision; do not erase the finding by lowering generator bounds. A separately named bounded stress profile is reasonable, with its incomplete status visible in the ledger.

**Acceptance:** every retained finding has a recorded current-build outcome and disposition. A default green campaign must not be summarized as resolving an unexecuted finding.

### Q02 — P2 platform prerequisite: native Windows build instructions need a viable route

**Historical evidence:** the README at review time instructed native Windows `cargo build`. The repository [.cargo/config.toml](../../.cargo/config.toml#L4) installs a Python rustc wrapper that [unconditionally imports Unix-only `fcntl`](../../tools/actor-control-flow-lint/workspace-rustc.py#L6). This build infrastructure conflicted with that route; it was not proof of a Windows runtime defect. The [current Windows qualification guide](../../apps/switchboard/TESTING.md#native-windows) documents the cross-build route.

**Reconcile:** either provide a genuinely supported native build with equivalent architecture-policy enforcement, or document the tested Linux cross-build/copy/native-execution workflow for both executables. Prefer an honest tested delivery route over expanding platform scope just to repair a command example. Do not recommend silently disabling the policy wrapper.

**Acceptance:** follow the published preparation instructions in the claimed environment, then execute on native Windows. Until that host evidence exists, keep Windows explicitly unqualified; Wine and cross-compilation do not substitute for console/ConPTY execution.

### Q03 — P3 policy decision: make the fixture exemption's boundary explicit

**Evidence:** [FIXTURE_OWNERS](../../tools/actor-control-flow-lint/driver.rs#L37) and the [early capability return](../../tools/actor-control-flow-lint/driver.rs#L444) exempt the entire E2E package from all matching capabilities, not just the particular process/thread/relay seams described in the comment. Timing checks still run first; do not claim they were disabled. The component [specification](../specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_SPEC.md) §16.3 says not to introduce a broad package exemption.

**Reconcile:** explicitly decide whether the offline E2E fixture is outside that component rule. Prefer audited capability categories or exact fixture boundaries over an exemption that silently includes future capabilities. If the package-level boundary is intentional, document its rationale and add compile-policy contracts proving it cannot authorize product actors or unrelated crates. Do not broaden product permissions to accommodate test helpers.

**Acceptance:** the selected fixture operations compile; an otherwise forbidden product call and an unrelated package still fail with the intended policy diagnostic. The spec and implementation describe the same exception.

## Smaller maintenance nits

- **N01 — redundant test:** [fuzz_ir_composition_roots](../../apps/switchboard/src/fuzz_ir.rs#L257) only constructs/drops an engine; `programs` already installs the same mint capability and exercises engines. Remove the extra bare-success test unless it is given a distinct consumer-visible lifecycle invariant. Compiler-policy acceptance belongs in the existing policy contract suite, not an inflated behavioral test count.
- **N02 — browser fixture shutdown documentation:** the [example header](../../crates/dashboard/examples/fuzz_browser_smoke.rs#L3) says it stays alive until stdin closes, but [the implementation](../../crates/dashboard/examples/fuzz_browser_smoke.rs#L50) waits for Ctrl-C. Document the actual ownership boundary; do not add a second shutdown mechanism solely to match stale prose. Keep browser proof tied to the displayed page.
- **N03 — historical versus current docs:** the component spec still calls most IRs proposed; the implemented E2E plan's §2 describes pre-migration fleet/script behavior as present tense. Label those sections as historical starting state and point current status at the ledger. The README at review time called seeded generation “Replay”; [current instructions](../../apps/switchboard/TESTING.md#reliability-and-isolated-fleet-tests) distinguish regeneration from materialized-case replay. Preserve normative requirements rather than rewriting them down to current coverage.

## Suggested ownership and execution order

1. **Evidence preservation/integration owner:** preserve the Q01 inputs and baseline identities before changing generators; own shared README/spec/ledger/policy edits. Keep existing user changes intact.
2. **E2E/platform and evidence slice:** F01/F02/F12/F13/F14/F15 and Q02. Own the platform adapters, plan admission, supervisor identity boundary and evidence handling. Keep these shared files under one integration owner; do not duplicate lifecycle logic.
3. **Process slice:** F03. Own `crates/process/src/fuzz_ir/{schema,corpus}.rs` and narrowly necessary regressions.
4. **Switchboard-local slice:** F04/F05/F06/F08/F09/N01. Own the local oracles, fixture pumps, runner reporting and compile gates; keep production protocol semantics unchanged.
5. **Driver slice:** F10/F11. Own driver required-coverage accounting and final reduction/replay evidence.
6. **Metadata slice:** F07. Own the three component manifest emitters and schema documentation.
7. **Integration owner:** reconcile Q03/N02/N03, collect actual outcomes and update one final status ledger. Do not claim another agent's unexecuted acceptance criteria as a pass.

Independent slices can proceed concurrently after evidence is preserved. One owner integrates shared documentation/configuration. Product fixes discovered by Q01 should be separate from harness cleanups and backed by their original reproducer.

## Focused verification for the implementation agent

Run only the commands/scenarios relevant to the files changed, once after that slice is complete. These are suggested future checks, not results from this review:

```sh
# E2E helper logic; does not qualify native platform execution.
cargo test --locked -p switchboard-e2e-fuzz --lib

# Changed process reducer/admission and managed-session behavior.
cargo test --locked -p swactor-process --lib output::fuzz_ir -- --nocapture --test-threads=1

# Changed Switchboard local oracles/reporting.
cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture

# Changed driver coverage/reduction evidence.
cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture

# Manifest-owning targets, only when those emitters change.
cargo test --locked -p swactor --features serde,transport --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-engine --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-transport --test fuzz_ir -- --nocapture

# Policy decisions, only when the compiler policy changes.
cargo test --locked -p actor-control-flow-lint-tests --test contracts

# Production Linux acceptance, when runner/product behavior changes.
cargo test --locked -p switchboard --test fleet production_fleet_and_seeded_chaos -- --nocapture
```

Additional required scenarios are not replaced by the commands above: dependent-history replay on Wine/native Windows (F02), actual Windows forget behavior (F01), unsupported replay reporting (F05), non-Linux Unix type checking (F06), changed launch environment versus compiled manifest identity (F07), buffer-boundary feeder progress (F08), incomplete startup (F09), unmet driver obligations and different-signature final replay (F10/F11), large journal envelopes (F12), platform membership coverage (F13), final-chunk evidence retention (F14), frozen-input replay identity (F15), and the preserved stress reproducers (Q01). A missing host is a stated qualification gap, not a green check.

Add regression tests for the concrete failure modes, not source-text matching, helper wiring, test counts or incidental wording. Keep tests deterministic/isolated where possible; real OS behavior needs bounded real-resource evidence. Preserve cleanup errors separately from workload errors. No broad workspace suite or long soak is implied by this handoff.

## Completion and Git hygiene

- Close each confirmed item with a source change plus its specific observed acceptance result; record explicit decisions for the qualification/policy items.
- Record executed versus unsupported/not-run lanes separately, including exact build identities and required coverage not completed.
- Ensure saved cases still replay without regeneration and reducers cannot convert the finding into an unrelated failure.
- Update the existing ledger/READMEs rather than adding another competing behavioral contract.
- Stage the required new modules/tool package as well as tracked edits. The pre-handoff snapshot had 77 untracked files and about 50,000 new lines; a tracked-files-only commit would omit required code.
- Do not stage private keys, live `.config` state, target output, raw unreviewed `/tmp` trees or container credentials. Preserve only sanitized regression inputs and intentionally chosen public evidence.
- No remote push or publication is part of this handoff.
