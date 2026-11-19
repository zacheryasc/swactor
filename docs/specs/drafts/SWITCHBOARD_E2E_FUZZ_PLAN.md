# Switchboard end-to-end fuzzing buildout

Status: implemented in `tools/switchboard-e2e-fuzz`. The
[evidence ledger](SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md) distinguishes historical
campaign passes from current focused verification and incomplete qualification.
Recorded Linux stress/retained replay checks and the isolated complete Linux
regression passed on their recorded binaries. Final Docker/Wine E2E qualification
and cleanup remain incomplete; native Windows Job/ConPTY remains unqualified
despite the tested cross-build. The user explicitly accepted closing reconciliation
with these gaps recorded, not as platform passes.
The acceptance criteria below remain normative. See the repository README for
implemented commands and prerequisites.

## 1. Objective and ownership

Build a replayable, model-based campaign runner for the **production Switchboard application**, complementing the component-crate fuzzers rather than duplicating them.

The system under test is the complete path:

```text
production CLI -> private operator IPC -> production operator
              -> authenticated transport -> production member
              -> real shell -> real child processes
              -> output/exit through the same path back to the CLI
```

Discovery, name persistence, telemetry, restart recovery, terminal handling, and teardown are part of this composition. An in-process replacement of the application, a direct process-crate test, or a successful transport connection is not an E2E pass.

The normative behavior is [SWITCHBOARD_SPEC.md](../../../apps/switchboard/SWITCHBOARD_SPEC.md). This plan adds a verification workflow, not stronger delivery guarantees. It does not promise ordered actor messages, exactly-once commands, transparent retries, session reattachment, or arbitrary-grandchild containment after Linux daemon SIGKILL.

### Boundary with component fuzzing

| Owner | Exhaustive/model coverage stays there | Switchboard E2E contribution |
|---|---|---|
| Core / engine | Actor scheduling, wakeups, timer/cancellation interleavings | A saturated or failing session does not prevent other real sessions and nodes from progressing |
| Process | Queue admission, ordered output, writer cancellation, native process ownership | Bytes/status/EOF/cancellation survive CLI, IPC, network, shell and process composition |
| Driver / distribution | Connection revisions, stale observation permutations, admission and routing state machines | Autonomous departure/rejoin and restart recovery actually reach the application's discovery and shell paths |
| Transport / application codecs | Exhaustive framing, truncation and invalid-length mutations | Representative malformed sequences are rejected at real IPC/network ingress without execution or daemon loss |
| Telemetry / dashboard | Stream identities, cursor ordering, codec/subscriber invariants | Fresh application observations refer to the correct node/lifetime and agree with externally observed behavior |
| Switchboard E2E | Application-level state and invariants | Authority, persistent name routing, concurrent sessions, fault isolation, shell behavior and complete ownership cleanup |

The runner must not depend on the implementation/API of unfinished component fuzzers. Regressions can be reduced further into the owning component suite, but an integration failure retains an E2E reproducer.

## 2. Historical foundations and migration constraints

This section records the pre-migration fleet/script starting state and the
constraints that shaped the implementation. It is not a description of the
current `fleet.rs` entrypoint or wrapper: both now invoke the shared runner.
Current evidence and qualification gaps live in the
[component/E2E ledger](SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md); the migration and
product requirements below remain normative.

### Switchboard

- [`apps/switchboard/tests/fleet.rs`](../../../apps/switchboard/tests/fleet.rs) already launches copied production binaries with disposable identities, isolated environment/IPC state and an owned loopback relay. It retains public action/output evidence and cleans private run state.
- Its fixed scenarios cover bytes/status, EOF, concurrency, real CLI PTY disconnect/restoration, input/output backpressure, node/client faults, persistent names and duplicate names.
- The superseded generated tail had six numeric action choices, two members, 1–64 actions, and mostly serial execution followed by shell-readiness probes. It had no standalone typed case replay/shrinking workflow; its campaign owner deadline was 480 seconds.
- `Fleet::ready` issues a shell command. It cannot establish that membership recovered **without** command-triggered traffic. The new runner must observe autonomous membership convergence before its post-recovery shell probe.
- `Fleet::Process` primarily retains output in memory and writes evidence during drop. Long-running campaigns need bounded, incremental capture and crash-explicit action records.
- [`main.rs`](../../../apps/switchboard/src/main.rs), [`remote_shell.rs`](../../../apps/switchboard/src/remote_shell.rs), [`local_control.rs`](../../../apps/switchboard/src/local_control.rs), [`names.rs`](../../../apps/switchboard/src/names.rs), [`shell_cli.rs`](../../../apps/switchboard/src/shell_cli.rs), [`cli_terminal.rs`](../../../apps/switchboard/src/cli_terminal.rs), and [`telemetry.rs`](../../../apps/switchboard/src/telemetry.rs) provide the real execution and observation surfaces. No new production debug endpoint is needed.
- Bootstrap is loaded beside the executable. `--state` alone does not isolate the default-data-directory IPC endpoint. Daemon and CLI need matching disposable HOME/XDG or Windows application-data environments.
- The startup banner proves neither shell admission nor membership convergence. Telemetry is lifetime/position-qualified; a retained old frame is not a fresh recovery observation.
- [`tools/switchboard-powershell-e2e.sh`](../../../tools/switchboard-powershell-e2e.sh) provides substantial real PowerShell/Wine pipe-mode coverage and ownership checks, but requires an externally supplied HTTPS relay. It is not an isolated seeded campaign as-is, and redirected clients do not exercise native console/ConPTY composition.
- The older root PowerShell implementation plan describes a superseded pipe-only design. Current application code and `SWITCHBOARD_SPEC.md` govern this work.

### Component evidence already in this tree

Representative complementary suites include process `src/output_tests.rs` and `tests/stdin_process.rs`, driver `src/iroh_driver_reconnect_tests.rs`, distribution `tests/membership_revisions.rs`, engine `tests/engine_contract.rs`, transport `tests/codec_invariants.rs`, and telemetry `tests/telemetry_invariants.rs`. Their existence is not a claim that they currently pass or that the component-fuzzer buildout is complete.

### Myelin precedent

Adopt the approach in [`tools/myelin-e2e-fuzz/src`](../../../tools/myelin-e2e-fuzz/src): typed cases (`ir.rs`), deterministic generation (`corpus.rs`), independent invariants (`oracle.rs`), planned versus completed coverage (`coverage.rs`), replay/reduction (`shrink.rs`, `diagnosis.rs`), and bounded lifecycle/evidence (`budget.rs`, `evidence.rs`, `runner.rs`).

Do **not** import `ClusterHarness`, paid provisioning, Myelin namespace/process models, binding qualification, fixed five-node phases, or Myelin case counts.

Small deadline and durable-record patterns are reusable; copying entire modules is not the default. For example, Myelin's journal keeps records in memory, its storage has Unix-specific locking, and its payload packing is Myelin-specific. Keep Switchboard helpers private and bounded unless the component-fuzzer work already supplies an appropriate shared utility. Do not make a new universal fuzzing framework a prerequisite.

A historical Myelin diagnostic reached node readiness but failed fixture setup before any generated case. Preserve that distinction: setup failure is reported as setup failure with zero completed workload coverage. The E2E fixture owns all its setup; production startup must not secretly initialize test data.

## 3. Deliverable and repository shape

Add `tools/switchboard-e2e-fuzz` as one workspace package with a small library and CLI. The harness runs a caller-supplied production executable; it does not link a replacement Switchboard application.

Suggested internal boundaries, split into files only as needed:

- `case`: versioned case/action/observation types and validity/resource admission.
- `generate`: seeded state-aware generation and fixed/persisted regression cases.
- `fleet`: fixture ownership, real CLI/daemon control, relay and platform adapters.
- `observe`: byte streams, terminal state, process identities and existing telemetry.
- `oracle`: independent application-level state, outcomes and failure signatures.
- `runner`: concurrency/barriers, deadlines, campaign profiles and restoration.
- `evidence`: bounded durable artifacts and completed-coverage accounting.
- `shrink`: prerequisite-preserving case and retained-history reduction.

Move reusable fixture behavior out of `apps/switchboard/tests/fleet.rs`. Keep that file as a thin integration entrypoint invoking the shared runner with `env!("CARGO_BIN_EXE_switchboard")`. The tool must not depend on the Switchboard package, avoiding a dev-dependency cycle. Preserve the existing fixed regression coverage during migration; do not leave two independently evolving fleet implementations.

Proposed user operations:

- `plan`: materialize seeded cases, target coverage and resource/deadline limits without starting a fleet.
- `run`: execute a saved plan with explicit binary/platform inputs and an artifact directory.
- `replay`: execute a saved case or retained-history reproducer, independently of the current generator.
- `shrink`: reduce an existing failure within a separate bounded diagnostic allowance.
- `cleanup`: discharge interrupted-run ownership obligations using private, verified ownership records.

All operations share one implementation. Do not add acceptance steps that exist only as prose or require an unpublished script. Builds/images are prepared before execution; a run freezes executable/image identities rather than following changing Cargo outputs or mutable image tags.

## 4. Case model and execution

A saved case contains schema/generator versions, logical node/session IDs, initial identities and name relationships, bounded payload descriptions, action dependencies, explicit barriers, fault schedule, expected invariant classes and resource limits. Actual private keys and host paths are not part of publishable cases. Each replay creates fresh private identities preserving the same logical relationships; restarts within that replay retain those identities.

### Actions

Generate meaningful application operations, not arbitrary shell source:

- Start/stop/pause/resume/restart operator or member; preserve state or explicitly replace a member identity.
- Connect by public identity or friendly name; keep multiple sessions open, including multiple sessions on one member.
- Send bounded chunks, close stdin, vary final-newline completion, slow/stop output consumption, disconnect gracefully or kill the CLI.
- Execute safe shell recipes for exact binary streams, nonzero exits, persistent variables/current directory, long quiet work, and owned child trees.
- Rename an advertisement through node restart; bind/forget a name; introduce a duplicate or substitute identity.
- Exercise actual terminal input, resize, native Ctrl-C and local Ctrl-].
- Run a bounded set of unauthorized-peer and malformed/opening-order cases against existing interfaces.

Use real shells. A small platform workload helper may supply binary payloads and deterministic child barriers **when launched by that shell**, but cannot replace the shell for shell-state, parsing, interactive or authorization proofs. All generated files and side effects remain under the fixture's private directories.

### Scheduling

The generator understands legal application state and deliberately generated rejection cases. It selects bounded overlapping activities instead of waiting for every operation to complete before generating the next. Fairly service all active streams unless a case explicitly withholds one consumer.

Barrier examples: fresh membership alive/offline, nonce command marker, owned child identity observed, output pipe proven full, EOF sent, CLI termination, or terminal dimensions observed remotely. A sleep is not proof that an operation reached its intended fault boundary. Jitter may be generated and recorded, but the intended barrier still needs evidence.

Seed determinism covers the scenario, not OS/network scheduling. Save the materialized program and actual observation order. For races with multiple legal outcomes, the oracle accepts the contract's allowed outcomes; it must not require one scheduling winner.

### Two state regimes

1. **Fresh-case fuzzing:** a fresh declared application state per case. Primary lane for attribution, replay and shrinking.
2. **Retained-state soak:** preserve daemons, identity/name state and explicitly retained sessions across an ordered sequence. Do not reset the condition being tested after every operation. Check baseline plus declared retained resources at designated case boundaries; quarantine/stop the fixture if restoration cannot be proven.

A restart is not a clean reset: name pins and other persistent state survive. Retained-state reproducers include the state-producing prefix across restart boundaries unless a genuinely reconstructible checkpoint replaces it.

## 5. Application oracles and coverage

Use model expectations derived from the generated operations, not the production implementation's own state machine. Production telemetry is evidence, not the source of expected answers.

| Coverage family | Required externally observed result |
|---|---|
| Startup/rejoin | Both startup orders converge; after failure/restart, fresh membership converges before any shell recovery probe; a subsequent command reaches the expected identity |
| Authority | A fresh untrusted peer and an enrolled non-operator cannot open shells on members; rejection occurs without the test command executing; legitimate sessions remain usable |
| Names | First-use ambiguity fails; full IDs remain selectable; pins survive offline periods and operator restarts; substitutes receive no intended command; forget is idempotent and leaves existing sessions intact |
| Pipes | Per-stream exact bytes, including NUL/invalid UTF-8 and payloads beyond bounded buffers; distinct stderr/stdout; real exit status; EOF drains accepted input/output and completes an unterminated final command |
| Session state | Variables/directory persist within one shell, are isolated between sessions, and do not leak into a fresh reconnect |
| Backpressure | Proven slow/full input/output does not prevent independent cancellation or a healthy sibling session; completion cannot silently truncate output and report success |
| Terminal | Production CLI actually selects terminal mode; resize and Ctrl-C reach the remote native terminal; Ctrl-] disconnects independently; local modes restore on normal/error/disconnect paths |
| Failure isolation | Client/member/operator faults have the correct affected scope; a quiet healthy session survives another member's failure; owned work terminates within the applicable bound |
| No automatic replay | An execution-confirmed side effect is not repeated by reconnect/recovery without new user input; ambiguous interrupted commands are not incorrectly asserted to have never executed |
| Invalid ingress | Representative fragmented/truncated/invalid-state frames are boundedly rejected; no unintended execution or daemon death; a later legitimate session succeeds |
| Ownership | Ordinary completion, cancellation, startup failure and interrupted runner cleanup discharge the exact run-owned resources without harming an unrelated sentinel fixture |

Do not demand total order between independent stdout/stderr, exact PTY bytes across OSes, actor FIFO, or deterministic internal stale-message permutations. Terminal checks use semantic markers/native terminal state; byte-exact binary assertions belong to pipe mode or an explicitly raw terminal workload.

Exercise chunk boundaries already relevant to the application: 4096-byte process output chunks, 16 KiB protocol/input boundaries, and output comfortably exceeding the documented 64 x 4096-byte native stream capacity. Component tests retain exact queue-internal proofs. E2E backpressure and resource-limit observations must not be advertised as a proof of every internal memory bound.

Track planned, reached, completed and failed coverage separately, by invariant, platform/mode, selector type, lifecycle fault and relevant interaction. In particular, concurrency and cancellation-under-backpressure need observed overlap/fullness, not action labels. Startup failure, missing barriers, missing evidence, unsupported required capabilities and exhausted budgets cannot satisfy coverage.

## 6. Isolation, observation and lifecycle safety

### Fixture isolation

- Copied/frozen production executables with adjacent fixture bootstrap; isolated per-node state and default-data paths, fixed safe shell/environment, private working directories and short Unix IPC paths.
- One owned local relay, ephemeral dashboard ports, no installed operator key, public relay, live configuration, unrelated container or host-wide firewall mutation.
- Separate identities for negative authorization cases. No key material in public artifacts.
- Linux local execution requires no Docker. Container/Wine execution owns uniquely labelled containers, networks and volumes, and validates exact ownership before mutation.

### Observation

- Separate dashboard reachability, same-user IPC response, membership convergence, shell admission and command-execution barriers.
- Consume existing dashboard/telemetry surfaces with node ID, producer lifetime, position and a pre-operation cursor. Preserve raw evidence used by assertions. Never use a stale cached alive record as a recovery barrier or debug-formatted strings as a stable protocol.
- Inspect the harness-owned `names.json` for persistence corroboration, but require command routing and restart behavior as the E2E proof.
- Use real PID/start identities or Windows process handles, not names or PID reuse-prone lookup. Capture output incrementally with explicit byte limits, retaining bounded failure context.
- Keep harness supervision and terminal-state observations independent of the process implementation under test wherever possible; do not let a shared process-adapter defect manufacture both action and proof.

### Deadlines and cleanup

- One monotonic campaign deadline, subordinate case/operation deadlines, bounded diagnostic work, and a **reserved cleanup budget not cancelled with the workload**.
- Do not impose shell-output-idle timeouts. The transport contract permits quiet sessions; receive-progress loss is bounded by the existing 30-second/five-second-sample policy plus explicit scheduling/cleanup headroom. The current fleet's 45-second waits are a starting reference, not a new product timeout.
- Account for name-resolution fanout and selected fault cases when admitting a plan. A campaign containing real liveness deadlines cannot be promised to finish within an arbitrary tiny smoke limit.
- Establish an independent supervisor/watchdog before launching fixture resources. Workload panic, deadlock or death must not depend on its own event loop/Drop to trigger cleanup. Linux supervision needs run-scoped orphan ownership (for example, a dedicated subreaper supervisor, with delegated cgroup containment where available); Windows supervision uses independently retained process/Job ownership. Do not require privileged host-wide cleanup.
- Keep durable private ownership records sufficient for interrupted-run cleanup, including nonce/root, process birth identity and exact container IDs/labels. Recovery must validate ownership and never signal arbitrary PIDs from an untrusted artifact.
- Distinguish product cleanup proof from the harness's final containment cleanup. The watchdog killing an orphan does not turn a failed product teardown into a pass. Preserve both original failure and cleanup failures.
- Relay outage is reported as relay outage. Do not claim a network partition unless every relevant path is actually isolated; direct QUIC may survive. Process pause/death suffices for the initial local receive-liveness cases.

## 7. Replay, evidence and shrinking

Persist before executing destructive actions:

- Materialized plan/case and versions; immutable executable hashes, platform/shell/image identity and effective nonsecret configuration.
- Action intent and barrier prerequisites, followed by observations and terminal result.
- Per-session raw outputs, relevant telemetry, process identities and timestamps on a monotonic run timeline.
- Coverage completion, stable failure signature and separate cleanup outcome.

Use atomic artifact commits and an append-only, sequence-checked journal with explicit interrupted-tail handling. Bound on-disk bytes and in-memory indexes; do not retain an entire long soak in memory. Stop explicitly on evidence budget exhaustion rather than silently discarding proof. Initial implementation need not copy Myelin's compression/object graph infrastructure.

Distinguish product invariant violation, fixture/setup failure, harness/evidence failure, and deadline exhaustion. A timeout retains the pending predicate and last observed state; it is not automatically attributed to a product bug. A crash between action start and completion is interrupted/unknown, not permission to resume by replaying that action in the old fixture.

Replay creates a fresh fixture from the saved initial state and action history. Use fresh private keys with stable logical-role mapping; pin the original binaries for exact reproduction, or explicitly mark replay against a candidate build as cross-build verification. Never silently regenerate the case with a newer generator.

Shrinking proceeds from fewer independent activities/history segments to fewer actions, nodes, sessions, payload bytes/chunks and unnecessary delays. Every candidate must:

1. Remain structurally valid, retaining create-before-use, ownership, execution markers and state-producing prerequisites.
2. Reproduce the **same invariant/failure class and causal role**, not just another error or timeout.
3. Record cleanup results independently; a contaminated fixture cannot validate subsequent candidates.

For timing-sensitive failures, bounded repeated attempts record reproduced/attempted counts. Do not hide failed reproductions or discard the original when minimization runs out of budget. Promote confirmed minimized cases into the regression corpus with their invariant ID and platform requirements.

## 8. Runtime lanes and scope

| Lane | Proof and limits |
|---|---|
| Native Linux pipes | Default local lane: actual CLI, IPC, operator/member, relay, shell, identities, state and faults |
| Native Linux terminal | Actual production CLI under a real PTY; all three standard descriptors must be terminals to select this path |
| Linux operator -> Windows/Wine member | Port the existing real PowerShell scenarios into the same case runner; own a container-reachable local relay and pin the executable/image; no external-relay dependency |
| Native Windows console/operator | Actual Windows local IPC, console input/modes and ConPTY behavior; Windows process/Job cleanup; a Linux-host pipe client does not prove this lane |

Linux is the first implementation and routine developer lane, not a claim of complete Windows qualification. Windows/Wine pipes and native Windows console are explicit buildout phases with separate required coverage. Missing runtime capability is reported, never silently substituted by cross-compilation or mock execution.

Paid provisioning, public/WAN deployment, arbitrary SSH infrastructure and a general network-fault framework are outside this local buildout. A later isolated multi-host/network-namespace lane can reuse the saved application cases without changing their semantics.

## 9. Implementation sequence and exit criteria

| Phase | Change | Exit criterion |
|---|---|---|
| 1. One real runner | Add tool package; extract the fleet fixture; thin existing integration entrypoint; frozen inputs, independent cleanup owner and baseline evidence | Existing fixed Linux scenarios execute through both integration and standalone entrypoints with no lost coverage; injected runner death cleans only owned resources and preserves failure evidence |
| 2. Replayable cases | Versioned state/actions/barriers, safe workload recipes, independent observations/oracle; materialize existing scenarios | Saved cases replay without the generator; autonomous recovery is proven before shell probes; invalid cases fail admission before launching resources |
| 3. Stateful generation | Bounded overlapping sessions and node/name/fault actions; fresh-case campaigns; explicit coverage obligations | Saved seeds produce identical plans; a real generated campaign exercises overlap, buffer-boundary payloads and fault isolation; no silent coverage skips |
| 4. Failure diagnosis | Durable action journal, typed failures, interrupted-run cleanup, dependency-aware shrinking and regression promotion | Harness-focused tests reject wrong-failure shrink candidates and missing prerequisites; a real saved regression replays through production binaries; runner interruption remains an interrupted result, never a pass |
| 5. Retained-state soak | Ordered histories, declared retained resources, freshness cursors, restoration checks and prefix reduction | Long bounded campaigns reuse live application state; a history-dependent regression remains reproducible across restart/name-persistence boundaries; cleanup/restoration failures stop reuse |
| 6. Platform completion | Migrate PowerShell pipe scenarios; local container-reachable relay; native Windows console/process ownership adapter | Each advertised lane executes the real runtime and publishes its own completed ledger; native console/ConPTY claims require that runtime, not Linux pipe/Wine evidence |

Phases 1–4 establish the local Linux fuzzing tool; phases 5–6 complete retained-state and platform coverage. Do not label an earlier phase as completion of this whole plan.

Do not change unrelated product behavior while extracting the harness. When a campaign discovers a product defect, preserve the reproducer first and keep the product fix independently attributable.

## 10. Verification and delivery

- Keep the existing bounded fleet integration command working through the shared implementation. Update the targeted `.config/nextest.toml` override only if the actual entrypoint/deadline changes; do not loosen broad suite timeouts.
- Use focused deterministic harness tests for uncertain edges: case admission, partially committed evidence, freshness/lifetime handling, prerequisite-preserving shrinking, cancellation-independent cleanup and ownership rejection. Test outcomes, not serialized wording or source structure.
- Prove each new execution feature with a real production-binary scenario. In particular, actual PTY/native-console operation is mandatory for terminal claims.
- Publish one machine-readable summary and artifact path containing selected profile/lanes, build identities, planned/completed coverage, failure class and cleanup result. A partial run remains partial/failing for its requested profile.
- Distinguish bounded regression, generated fresh-state, retained-state soak and diagnostic replay profiles. Each requested profile declares its required coverage and finite resource limits; no arbitrary copy of Myelin's case counts or timing ceilings.
- Update the README with only implemented build/plan/run/replay/shrink/cleanup commands and their platform prerequisites. Keep the application behavior contract in `SWITCHBOARD_SPEC.md`, not a second competing specification.

Completion means a standalone, safely isolated, production-path runner with generated concurrency/fault cases, honest coverage, durable reproductions, useful minimization, retained-state diagnosis and explicitly verified platform lanes. Merely increasing `SWITCHBOARD_FLEET_STEPS` is not this deliverable.
