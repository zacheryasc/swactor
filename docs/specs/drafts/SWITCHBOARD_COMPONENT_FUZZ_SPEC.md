# Switchboard component behavioral fuzz IR specification

Status: normative implementation specification. The proposed/starting-state descriptions below record the pre-buildout design, not current implementation status. All baseline crates now have local IR implementations; executed coverage and remaining gaps are tracked in the [evidence ledger](SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md). Normative acceptance criteria are unchanged; existence does not establish complete feature or platform qualification.

## 1. Purpose, authority, and completion boundary

Create small, crate-local, replayable behavioral programs for every first-party crate in Switchboard's baseline runtime dependency closure. Programs must compose operations on reused resources, execute the real component, and compare observations with an independently maintained model.

This is a specification for **how to build and qualify the fuzzers**, not a replacement specification for the product. It does not introduce FIFO actor delivery, reliable network delivery, transparent command retries, exactly-once execution, session reattachment, or a new universal fuzz framework.

The product authority is:

- [Switchboard behavior and acceptance contract](../../../apps/switchboard/SWITCHBOARD_SPEC.md).
- [Engine contract](../../../crates/engine/ENGINE_SPEC.md).
- [Managed-process contract](../../../crates/process/SWACTOR_MANAGED_PROCESS_SPEC.md).
- [Iroh driver contract](../../../crates/iroh-driver/IROH_DRIVER_SPEC.md).
- [Telemetry contract](../../../crates/telemetry/TELEMETRY_SPEC.md).
- Public API documentation and existing behavioral tests where no standalone contract exists.

The companion [Switchboard E2E plan](SWITCHBOARD_E2E_FUZZ_PLAN.md) owns production CLI/IPC/network/shell composition, autonomous recovery, retained-state fleet campaigns, and platform-level integration. This document defines its component foundation and the handoff between the two layers; it does not create a second fleet runner.

### 1.1 Meaning of “per crate”

Each included crate gets an identifiable runner, typed program vocabulary, independent oracle, generation policy, replay path, shrinker, bounds, and evidence-based coverage ledger. A crate may have several small sublanguages when the underlying semantics differ.

“Per crate” does **not** mean one new Cargo package per crate, one giant operation enum for the workspace, or an obligation to retest third-party internals. Keep test support in the owning crate. Existing focused tests remain useful; generated programs add state reuse, interaction coverage, replay, and reduction rather than merely shuffling those tests.

Completion has three separately reported levels:

1. **Baseline component complete:** every baseline sublanguage below has its required operations, invariants, interactions, artifacts, replay, and reduction proof.
2. **Platform complete:** every advertised native platform/mode has actual runtime evidence. Linux does not qualify Windows; a Windows build does not qualify ConPTY; Wine does not qualify native Windows console behavior.
3. **Switchboard composition complete:** the companion E2E runner exercises the production path and satisfies its own acceptance criteria. Passing components alone is not this result.

Additional whole-crate surfaces and feature-gated extensions are explicitly identified. They cannot silently disappear from a claim of whole-crate coverage, but they are not prerequisites for the narrower Switchboard baseline unless Switchboard starts using them.

### 1.2 Historical repository-inspection limits

At specification authoring time, the dependency scope below was reconstructed from the root and crate manifests and Switchboard's composition root. Cargo metadata/tree could not load the concurrently added `tools/switchboard-e2e-fuzz` manifest because its targets were not yet present. That historical limitation is not the current implementation state; current command/feature evidence belongs in the ledger.

Before implementing a lane, record the resolved features for that lane once the concurrent workspace changes are complete. Do not use `--workspace` as a substitute for a package-scoped feature audit: feature unification can enable optional APIs that Switchboard itself does not request.

No product tests were run to author this specification. Previously reported pilot results are historical evidence, not fresh qualification of the entire current checkout.

## 2. Exact scope and dependency map

### 2.1 Baseline first-party packages

| Package | Location | Switchboard responsibility | Required IR families | Starting status |
|---|---|---|---|---|
| `swactor` | Repository root | Actor lifecycle, routing, inboxes, synchronous worker transitions, standard extensions | Runtime/lifecycle; inbox/admin; multiworker schedules | Existing example/property/Loom tests; new typed replayable IR required |
| `swactor-engine` | `crates/engine` | Own worker progression, supporting tasks, time, blocking and owned I/O work | Stepped task/time; ownership/completion; native progress | Existing contract tests and stepping backend; new IR required |
| `swactor-transport` | `crates/transport` | Typed codecs, registration, actor-address routing, transport identity/signatures | Codec/registry; route delivery; cryptographic wrapper inputs | Existing property sequences; add materialized replay and model-aware reduction |
| `telemetry` | `crates/telemetry` | Catalogs, bounded submission/fanout, retention, stream identities and raw-frame ingest | Endpoint/catalog; retention/subscription; ingest/wire | Existing independent-ledger properties; extend into full typed IR |
| `distribution` | `crates/distribution` | Transport-observed membership, claims, route readiness, service registry and metadata | Event membership/routing; separate classic SWIM; admission/wire extensions | Event and bounded classic SWIM pilots implemented |
| `iroh-driver` | `crates/iroh-driver` | Authenticated endpoints, actor transport, connection generations, join/reconnect, telemetry QUIC | Endpoint/peer lifecycle; actor carrier; telemetry wire/collector | Existing real-endpoint/reconnect tests; new IR required |
| `swactor-process` | `crates/process` | Native child/session ownership, stdin, ordered output, PTY/ConPTY | Managed sessions; platform adapters; selected supporting-operation extensions | Linux managed-session pilot implemented |
| `dashboard` | `crates/dashboard` | Read-only telemetry projections, fleet/live explorer, HTTP/SSE | View projection; request/query/SSE adapter | Existing focused view tests; new IR required |
| `switchboard` | `apps/switchboard` | Frame/session protocol, pinned-name persistence, local IPC, CLI terminal, lifecycle composition | Frames/pumps; names/state; local IPC/terminal; node lifecycle | Existing inline/property tests; new local IR required |

The runtime graph is:

```mermaid
flowchart TD
    S[Switchboard] --> D[dashboard]
    S --> I[iroh-driver]
    S --> R[distribution]
    S --> P[swactor-process]
    S --> T[telemetry]
    S --> W[swactor-transport]
    S --> E[swactor-engine]
    S --> C[swactor]
    D --> I
    D --> T
    D --> E
    D --> C
    I --> R
    I --> T
    I --> W
    I --> E
    I --> C
    R --> T
    R --> W
    R --> C
    P --> T
    P --> E
    P --> C
    T --> W
    T --> E
    T --> C
    W --> C
    E --> C
```

The distribution package additionally uses the engine in tests. That is a harness dependency, not a new production dependency edge.

### 2.2 Features and excluded packages

Switchboard and dashboard both specify `iroh-driver` with `default-features = false`. The driver ordinarily defaults to its `data-plane` feature; that default must not leak into a claim about the isolated Switchboard baseline. Switchboard uses the native Tokio engine and the core's serde/transport surfaces. The process dependency also requests core `no_random`; capture the actual unified feature set rather than inferring behavior from one dependency declaration.

| Package/surface | Baseline decision | Trigger for a separate specification increment |
|---|---|---|
| `data-plane` | Excluded: optional driver dependency is disabled by both Switchboard and dashboard | Switchboard enables blob/edge/data-stream APIs or another selected dependency enables the feature |
| `swactor-process-context` | Excluded: not in baseline closure | Switchboard adopts contextual process/descriptor orchestration |
| `protocol-telemetry` | Excluded: not pulled in by the baseline; distinct from `telemetry` | A new baseline dependency uses its protocol transition model |
| `provisioning` | Excluded | Switchboard begins provisioning infrastructure rather than discovering existing nodes |
| `myelin-control-contract`, `apps/myelin` | Excluded | Application requirements explicitly adopt those contracts |
| Python/WASM bindings and WASM crypto | Excluded | A Switchboard execution path is exposed through those bindings |
| Dashboard `demo-control` | Excluded from baseline read-only dashboard proof | The application explicitly enables the optional command bridge |
| Driver blob/edge/stream modules | Excluded with `data-plane` | Test under an explicit additional feature profile, not as ordinary actor/telemetry transport |
| `switchboard-e2e-fuzz` | Test/tool layer, not a daemon runtime component | Governed by the existing E2E plan; use its common fleet runner |
| `xtask`, compiler-policy tooling, benchmarks, VastAI tools | Supporting tooling, not runtime subjects here | Only add dedicated fuzz work when separately requested |
| Tokio, iroh/QUIC, serde, OS kernels and crypto dependencies | Exercise their integration boundaries through real components | Do not claim to fuzz or prove the third-party implementations internally |

If the closure changes, update this table, the selected feature profiles, and the coverage ledger together. Do not silently broaden a runner through Cargo feature unification.

## 3. Non-negotiable design rules

1. **Real component execution.** The executor calls production APIs or a test-only observation/composition seam around the production implementation. It must not execute a second fake component and call that the SUT.
2. **Independent expectations.** The model implements a small mathematical/state contract. Production merge, revision acceptance, route selection, decoding, projection or status-selection code must not calculate its own expected answer.
3. **Explicit reused resources.** Generate programs over stable typed identities: actor, node, stream, lifetime, connection, session, callback, future, timer, channel, endpoint and frame producer. Resource reuse is the source of meaningful transitions.
4. **Admissibility differs from success.** A valid program may intentionally call an API that must reject. Invalid resource references, impossible ownership or an unsupported schema are harness admission failures, not product test cases.
5. **Observations are not predictions.** Record call results, emitted frames, source revisions, native identity/exit and completion. Never silently copy them into expected state to make an assertion pass.
6. **Partial orders, not invented FIFO.** An actor's transitions are serialized, but its notifications are unordered. Explicit streams and documented queues may have ordering contracts. Each model declares its own order domain.
7. **No invisible retry.** An adapter must not retry a command, replay a frame or recreate a failed resource unless the IR requests it or the production contract explicitly owns that retry.
8. **Finite work and independent cleanup.** Bound materialization, decoding, execution, observation, artifacts and shrinking. Native work has an external failure owner; watchdog cleanup is not proof that product cleanup succeeded.
9. **Replay the materialized program.** A seed is provenance. A newer generator must not reinterpret an old saved case.
10. **Same semantic failure.** Reduction preserves prerequisites and a normalized failure signature. A shorter timeout, different error, missing fixture or different resource failure is not a successful reduction.
11. **Honest capability accounting.** Missing runtime support, insufficient permissions, missing barriers, setup failures and skipped operations do not satisfy requested coverage.
12. **Small local implementations.** Share conventions before sharing code. Do not make a harness service, scheduler framework, global coverage database or cross-crate trait hierarchy a prerequisite.

### 3.1 Allowed and forbidden seams

Allowed seams include an existing `SteppingBackend`, explicit clock input to a pure projection, read-only queue/ownership observation under `cfg(test)`, captured outbox frames, fixture-owned channels and gates, and invoking an existing stale-event handler with a genuinely captured old event.

A seam must not change production ordering, acknowledgement rules, retries, authorization, memory admission or cleanup behavior. Test-only code must disappear from production builds. Do not export private product internals merely to make an integration test convenient; a child unit-test module is preferable where private access is essential.

Disallowed shortcuts include forcing a parser to accept bytes, overwriting SUT state with the model, clearing a production queue to simulate cancellation success, marking a resource exited without checking its native identity, inserting synthetic authenticated-peer facts into an E2E proof, or using an observed result as its own oracle.

A controlled fixture may emit deterministic bytes, gates, identities and statuses. It is not a replacement for the process supervisor, network endpoint, application shell, or dashboard server being tested.

### 3.2 Contract conflicts must remain visible

Two known documentation tensions require explicit treatment:

- The engine specification's broad exclusions still say cancellation/shutdown are deferred, while its detailed capability section and current APIs specify weak-handle invalidation, joinable blocking work, owned I/O threads, actor-timer cancellation and nonblocking native shutdown. Test the **specific documented API obligations**; do not invent a stronger universal cancellation guarantee or omit those APIs because of the older broad exclusion.
- The process specification describes stdout/stderr telemetry mirroring near `ProcessOutputConfig`, while its later lifecycle section says the core registers no stdout/stderr channels. Establish the intended current behavior from the adapter and existing tests before extending the mirror oracle. Do not resolve that discrepancy by weakening all telemetry assertions or imposing the wrong blanket rule.

A discovered disagreement among spec, tests and implementation is recorded as a contract question with evidence. It is not silently resolved by making the model mimic current implementation output.

## 4. Common case, observation, and runner contract

These are shared **semantic requirements**, not a mandate to migrate every crate into one serialized type. Preserve the existing distribution/process case schemas unless a justified extension requires a version change.

### 4.1 Case envelope

A new runner's case must represent:

| Field | Requirement |
|---|---|
| `schema_version` | Required; reject unsupported versions before execution |
| `generator_version` | Provenance only; not needed to regenerate during replay |
| `language` | Crate-local sublanguage, such as event-membership or managed-session |
| `seed` | Original generation seed; decimal CLI/env representation should follow the pilots |
| `profile` / capabilities | Required target OS/backend/features/modes and selected coverage obligations |
| Fixture declaration | Symbolic initial objects and relationships; no live user keys or machine-specific paths |
| Resource limits | Explicit bounds on actions, resources, bytes, virtual time, native deadlines and evidence |
| Instructions | Stable instruction ID, typed operation, typed resource references; dependencies either explicit or derivable |
| Payload recipes | Literal bytes or a specified deterministic pattern; expansion checked before allocation |
| Observation obligations | Named barriers/invariants required to complete the case, not prefilled “actual” outputs |

Illustrative structure, not a currently supported cross-crate JSON format:

```text
Case {
    schema_version,
    generator_version,
    seed,
    language,
    required_capabilities,
    limits,
    initial_fixture,
    instructions: [Instruction { id, operation }],
    required_coverage
}
```

Use an enum for operations and bounded structs for data. Do not serialize generated closures, Rust `TypeId`, pointers, native file descriptors, wall-clock `Instant`, actual actor addresses or host PIDs as replay identities. The executor binds symbolic identities to fresh runtime values.

Source-assigned revisions, stream lifetimes and protocol sequence values may be explicit program data where the subject contract requires them. Keep their types distinct; a connection generation is not a SWIM incarnation, telemetry lifetime, route-attempt ID or registry timestamp.

For authenticated fixtures, use newly generated private keys or deterministic **test-only** key seeds. Public artifacts identify logical principals and public identities, not reusable live secrets. Keep Git revision identifiers opaque and record the hash algorithm for binary/content fingerprints; do not require a fixed Git object-ID length. A 32-byte Ed25519 seed is a different concept from a repository hash.

### 4.2 Pre-execution validation

Validation must complete without starting OS children, sockets or product tasks. It checks:

- Encoded input size before deserialization, nested collection sizes, numeric conversions and payload-expansion arithmetic.
- Supported schema, language, feature/platform capabilities and nonzero required campaign counts.
- Create-before-use, unique live ownership, non-reused instruction IDs, valid frame producers and callback/future handles.
- Whether an operation is supported in the selected mode: pipe EOF is not terminal EOF; Windows descriptors are not Unix descriptors.
- Pending borrows: starting a future does not release its borrowed resource merely because one poll returned `Pending`.
- Explicit rejection recipes are representable without invalidating the IR itself.
- Gates and causal prerequisites needed for the asserted observation are still present.
- Aggregate resource/evidence budgets, not only a per-payload bound.
- Cleanup can be represented for every created native resource.

Do not “repair” an invalid replay by inserting missing producers, reopening a closed owner, renumbering a connection generation across an inequality, or increasing a deadline. Reject it with a harness-admission result.

A length prefix can declare a huge size while the input file is small. Decoder campaigns must bound the **SUT process's** memory/work externally as well as the corpus size. Do not allocate the declared amount in the generator merely to construct an adversarial header. If a decoder lacks a product allocation bound, report that fact; a harness cap is not evidence that the product is bounded.

### 4.3 Model state and allowed outcomes

Separate three concerns:

1. **Generation/admission state:** enough to produce legal programs and deliberate rejection cases.
2. **Reference model:** expected state and permitted observations derived from the contract.
3. **Runtime bindings:** actual handles, addresses, native identities, encoded captures and outstanding futures.

Generation may reuse the reference model, but the executor must not use model state to bypass product transitions. The oracle can consume raw observations and compare them to model predictions.

For a race, represent a bounded set of permitted histories rather than one assumed winner. Examples:

- Dropping a polled process write future does not prove that the bytes were never admitted.
- Cancelling an actor timer after it fires cannot retract an already delivered message.
- Cancellation racing ordinary process exit can return the real ordinary status.
- An unordered actor notification can arrive after a newer source revision and must be rejected by the consumer, not prohibited by the harness scheduler.

Keep the alternative-history set bounded. Simplify equivalent states, limit abandonment branches, and reject programs whose oracle search would exceed the declared budget. Do not replace a precise oracle with “any result is acceptable.”

### 4.4 Executor phases and asynchronous operations

A case executes as:

```text
admit -> create private fixture -> execute instructions -> discharge observations
      -> check terminal obligations -> release owned resources -> report cleanup
```

Each instruction records intent before a side effect, then its result/observations. A crash between them is interrupted/unknown, not successful completion and not permission to repeat the side effect in a retained fixture.

Pending APIs use explicit `Begin`, `Poll`, `DropFuture`, `Await/ObserveReady` and owner-drop operations where relevant. An interpreter must not synchronously await a deliberately blocked write before reaching the cancellation instruction intended to unblock it.

Store pending futures with safe ownership. Dropping a future must restore a temporarily borrowed handle when the API would preserve that handle. It must not silently become `DropInput`, `DropStream`, `CloseConnection` or `StopActorOwner`.

Fairly service active observations unless the program explicitly withholds a consumer. A runner-induced starvation or abandoned native join is a harness defect, not a product failure.

### 4.5 Barriers and ordering domains

| Subject | Appropriate barrier | Invalid substitute |
|---|---|---|
| Core | Explicit worker transition plus observed inbox/state result | Sleep or presumed mailbox order |
| Engine virtual time | Task poll/step and explicit time advance | Native wall time |
| Distribution | Captured source event/frame plus controlled consumer step | Assigning revision at observer arrival |
| Process startup | Actual startup event plus fixture/native identity where needed | Successful spawn admission alone |
| Process backpressure | Measured actual capacity/fullness and a live gated producer | A write future returned `Pending` once |
| Driver delivery | Receiving actor/frame sink or protocol completion | Connection cache size or dial-status text |
| Telemetry | Endpoint tick and observed accepted/published frames | Assuming a submission already has a position |
| Dashboard | Explicit model clock and snapshot/detail after ingestion | Browser screenshot as proof of server state correctness |
| Application recovery | Fresh membership observation before a command probe | Sending a shell command and calling that autonomous recovery |
| Cleanup | Exact OS identity/handle exit and owned work completion | The watchdog eventually killed everything |

Use independent stdout/stderr sequences, not a combined ordering. Use one ordered sequence for a native merged terminal stream. Compare emitted message/frame multisets where no order is promised. Preserve duplicates unless the subject explicitly deduplicates them.

### 4.6 Failure signature and classification

New or extended runners should normalize failures as:

```text
FailureSignature {
    crate,
    language,
    invariant_id,
    failure_class,
    causal_role,
    operation_class,
    relevant_platform_mode
}
```

The signature excludes arbitrary step numbers, fresh IDs, PIDs, temp paths, entire debug output and source line numbers. `causal_role` identifies the relationship that matters, such as “old connection closes replacement,” “cancelled blocked writer,” or “late older producer lifetime,” rather than the incidental numeric ID.

Keep detail and observed evidence separately. Distinguish:

- Product invariant violation.
- Product panic/crash, with a normalized identity rather than “any panic.”
- Invalid case.
- Fixture/setup failure.
- Harness/evidence failure, including a worker that exits successfully without its expected result file.
- Unsupported required capability.
- Deadline/budget exhaustion with the pending predicate and last state.
- Cleanup failure, in addition to the original failure.
- Interrupted or incomplete execution.

A timeout is not automatically a product defect. If the required preconditions and progress contract were established, it may support a progress violation; otherwise report the actual uncertainty.

The distribution pilot currently primarily compares invariant strings, and the process pilot compares an invariant enum. Preserve that working baseline but strengthen signatures before broadening native/racy reductions; do not claim those pilots already enforce all the fields above.

### 4.7 Evidence and replay

Every failure retains:

- Original fully materialized case, before shrinking.
- Schema/generator version and symbolic fixture declaration.
- Build identity, target, toolchain, effective features, backend and platform capabilities.
- Append-only or incrementally committed observations sufficient to locate the last completed instruction.
- Original failure signature/detail and separate cleanup outcome.
- Reduced candidate, attempts, acceptance/rejection reasons and independent replay result.
- Replay command and capability requirements.

Successful cases may be retained through the existing `*_FUZZ_CORPUS_DIR` convention. A successful summary still records required versus completed coverage and the build/profile identity.

Artifact writes are bounded and report failures. A missing/malformed result, failed artifact write or truncated journal cannot be converted into an empty successful observation set. Avoid serializing integer-keyed maps through internally tagged JSON enums where deserialization changes key interpretation; use typed entry arrays or an explicitly round-trip-tested representation. The process pilot already uses descriptor pairs for this reason.

Materialize before execution when needed to preserve crash evidence. Commit final artifacts atomically where practical; retain an identifiable interrupted tail rather than claiming the final summary was written. Long campaigns must not keep every full observation history in RAM.

Replay ignores the current generator. It recreates fresh fixture resources preserving logical identity relationships. Exact-build reproduction and candidate-build verification are distinct modes. Native replay preserves operations and controlled barriers, not OS/network scheduling.

### 4.8 Reduction algorithm

Reduction is bounded iterative search:

1. Recheck the original failure/signature under the selected reproduction policy.
2. Remove unrelated resource groups and independent instruction chunks.
3. Remove individual instructions while retaining dependency closure and observation obligations.
4. Simplify identities, revision values, durations, payload lengths/chunks, strings and counts.
5. Revalidate every candidate before touching the SUT.
6. Execute in a fresh or proven-restored fixture.
7. Accept only the same semantic signature with successful cleanup classification.
8. Replay the final candidate independently and retain its evidence.

Dependency examples include spawn-before-use; registration-before-channel reference; frame producer-before-delivery/replay; original observation-before-duplicate; current replacement-before-stale-close; listener-before-connect; gate readiness/fullness-before-cancel; new lifetime-before-old-lifetime rejection; original stop-before-duplicate-stop no-op.

Do not rename stable producer IDs in a way that retargets an emitted-frame reference. If identities are compacted, do it through an explicit validated renaming preserving equality, inequality, ownership and source relationships.

Payload reduction must retain the tested boundary when it is causal: a full-buffer test cannot shrink below the capacity threshold and still count as backpressure coverage. Time reduction preserves before/at/after relationships and cannot turn a cancellation race into an unrelated deadline failure.

Report “reduced candidate,” not a proven global minimum. If an active native attempt can outlive the inter-attempt shrink deadline, include that attempt bound in the total diagnostic budget. Preserve the original if a reduction is flaky or no longer reproduces.

### 4.9 Generator and coverage policy

Every sublanguage combines:

- A stable corpus derived from existing observable properties.
- State-aware generated sequences biased toward reusing existing resources.
- Boundary values and deliberately valid rejection cases.
- A small interaction matrix requiring specific overlapping states.
- Separate malformed-input mutations at actual parsing boundaries.

A reasonable initial bias is to select existing live/recently terminal resources more often than creating new ones. The exact weights are tuning parameters, not coverage evidence. Avoid one monotonically growing happy-path trace, unconstrained random method calls, and pairwise operations on unrelated resources.

Record **planned**, **reached**, **completed**, **failed**, **unsupported** and **not reached** obligations. An action label is not completion. For example, `Cancel` only completes “cancel under output pressure” after fullness, a live owner, cancellation and native termination are all observed.

Require coverage by operation class, outcome class, relevant state, ownership mode, invariant, and the explicitly selected interaction pairs. Do not require an explosive full Cartesian product. Do not mandate code-coverage instrumentation before useful behavioral campaigns can run.

### 4.10 Oracle-negative proof

For each independent oracle family, take a valid actual observation history and deliberately corrupt a **copy** in a consumer-visible way: wrong byte, duplicate terminal event, missing admission notice, changed destination, stale revision acceptance, cross-lifetime contamination or false success after loss.

Require that the oracle rejects the corrupted history with the expected invariant, and that a reduction retains the same failure. Also reject a smaller candidate that fails differently or loses a prerequisite.

This proof never changes production behavior. A fixture intentionally returning an API error is a useful rejection scenario but is not, by itself, proof that the oracle catches a lying observation.

## 5. Existing pilots: preserve, extend, do not overstate

### 5.1 Distribution pilot

Current files:

- [Top-level runner](../../../crates/distribution/tests/fuzz_ir.rs).
- [Event language/model](../../../crates/distribution/tests/fuzz_ir/event.rs), [executor](../../../crates/distribution/tests/fuzz_ir/event_runtime.rs), [generator](../../../crates/distribution/tests/fuzz_ir/event_generate.rs), [negative-oracle tests](../../../crates/distribution/tests/fuzz_ir/event_oracle_tests.rs).
- [Classic SWIM language/model/executor](../../../crates/distribution/tests/fuzz_ir/swim.rs).

Current event bounds are two nodes, two actor symbols, one reused service name, up to 320 instructions and 16 callback IDs. Instructions have stable producer identities. Frames are canonicalized for stable referencing; actor messages are not made FIFO. Each product instruction establishes a causal stepping boundary.

Current SWIM bounds are four nodes, up to 256 steps and bounded relative time. Periodic/dead sweeps are parked and Lifeguard is disabled. It is not a complete exploration of every SWIM configuration or actor scheduling interleaving.

The runner stores schema/generator versions, consumes saved programs directly, bounds JSON input to 4 MiB, and limits reduction to 128 attempts with a 15-second inter-attempt budget. Default generation is eight programs per language, not eight total. Its existing failure artifacts do not yet satisfy every proposed build-manifest/signature/coverage-ledger requirement in this document.

### 5.2 Process pilot

Current files:

- [Runner and worker isolation](../../../crates/process/src/fuzz_ir.rs).
- [Schema and validator](../../../crates/process/src/fuzz_ir/schema.rs).
- [Native executor and oracle](../../../crates/process/src/fuzz_ir/runner.rs).
- [Bounded child fixtures](../../../crates/process/src/fuzz_ir/fixture.rs).
- [Stable/generated corpus and reduction](../../../crates/process/src/fuzz_ir/corpus.rs).

Current modes: `ActorNull`, `ActorPipe`, `ActorTerminal`, `ActorResources`, `StreamPipe`, `StreamTerminal`. The pilot uses disabled telemetry mirroring. It does not prove all `operations.rs` helpers or Windows behavior.

Current fixtures: echo, interactive pre-EOF echo, gated input, finite burst, gated exit, TERM normal/ignore/respond, environment/cwd/descriptor report, and terminal byte/size report. They are fixed native recipes, not arbitrary generated shell strings.

Current defaults are four sessions, 512 steps, 2 MiB aggregate payload, 2.5-second operation bound, 12-second case wall bound, 24 shrink attempts and a 15-second inter-attempt shrink budget. Validation permits only bounded explicit overrides. There are 23 stable seed programs and four additional generated programs by default.

The worker is independently supervised using Linux process identities/pidfds. Missing result evidence fails. The parent retains partial observations after worker failure and distinguishes its containment cleanup from product completion. The fixtures have no grandchildren; this is not proof of Linux crash-time descendant containment.

Current metadata includes a Git revision and compiled-source FNV-1a identity hints. Those hints are explicitly not security digests or a complete immutable build manifest. Add binary/toolchain/feature identity when strengthening provenance; do not mislabel the current hints as cryptographic build verification.

### 5.3 Historical proof and current commands

The pilot implementation session reported 16 distribution programs and 27 process programs passing, with all corresponding saved JSON replays and oracle/shrinker regressions passing. These are bounded initial results, not exhaustive coverage or a claim about subsequent concurrent changes.

Existing commands are documented in the [development guide](../../development.md#component-behavior-fuzz-irs). Keep them working during extension:

```sh
cargo test --locked -p distribution --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-process --lib output::fuzz_ir -- --nocapture --test-threads=1

DISTRIBUTION_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p distribution --test fuzz_ir programs -- --exact --nocapture
PROCESS_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-process --lib output::fuzz_ir::managed_session_programs -- --exact --nocapture
```

## 6. `swactor`: runtime, lifecycle, inbox and admin programs

### 6.1 Contract and evidence

Use [actor lifecycle tests](../../../tests/actor_lifecycle.rs), [message delivery tests](../../../tests/message_delivery.rs), [runtime admin tests](../../../tests/runtime_admin.rs), [multicore tests](../../../tests/multicore.rs), [existing property tests](../../../tests/proptest_runtime.rs), [standard-extension tests](../../../tests/std_extension.rs), and [inbox wake Loom model](../../../tests/inbox_wake_loom.rs).

Important existing properties include `budget_limits_per_actor_processing`, `panic_isolation_and_cleanup`, `watch_notification_contract`, `dropping_inbox_or_cancelled_ask_unregisters_address`, `admin_suspend_queues_messages_until_resume`, and rejection of wrong type/address state replacement.

The existing property state machine does not by itself provide a complete delivery/lifecycle oracle. Extend useful model ideas without treating counters or “runtime did not panic” as the expected behavior.

### 6.2 Languages and state

**Runtime lifecycle/routing:** bounded actor kinds (echo, commutative counter/set, lifecycle probe, parent/child probe, panic-on-designated-message), symbolic addresses and message IDs, worker placement, watch relations and terminal state.

**Inbox/ask/admin:** inbox ownership, outstanding request IDs, receiver futures, state snapshots, suspension, and actor slot metadata.

**Multiworker:** the same visible actor model with explicit worker progress schedules. Use the actual public worker-driving seam; do not expose mutable worker state solely for the fuzzer.

State records admitted sends separately from executed handlers and replies. A send to an existing address is not permission to claim delivery despite an intervening stop/panic. Prefer commutative actor behavior when order is not the subject; otherwise accept every ordering allowed by the observed transition constraints.

### 6.3 Required vocabulary

| Operation group | Operations and preconditions | Expected observable contract |
|---|---|---|
| Construction | Create runtime/worker configuration; create inbox; spawn actor kind; spawn child through actor transition | Symbol maps bind to real resources; startup becomes observable only after progress |
| Delivery | Send typed value/message token; send through handler; send to deliberately unknown or exited address | Return outcome recorded; no fabricated handler execution; destination/type isolation |
| Progress | Tick configured worker or all workers; bounded tick repetition | No concurrent access to one worker; only documented budget/progress obligations |
| Lifecycle | Request stop; actor self-stop; designated panic; parent/child creation and stop decisions | Lifecycle and cleanup follow existing decision contracts; siblings continue |
| Watch/standard extensions | Watch/unwatch where exposed; register/resolve/unregister names; join/leave/query groups where exposed | Notifications/results belong to the right relation; cleanup does not leave stale ownership; no FIFO assumption |
| Inbox/ask | Begin receive/ask; poll; drop receive future; drop inbox/cancel ask; send reply | Correct wake/registration/ownership behavior and no reply cross-talk |
| Admin | List, inspect, capture state, replace compatible state, wrong-type/address replacement, suspend, resume | Slot metadata preserved as specified; rejection is non-mutating; suspension and resumption are distinct states |
| Observation | Drain selected inbox; inspect actor/state/placement; observe exit and bounded stats | Observations identify their resource and causal message; stats are corroboration, not delivery proof |

Only serialize operations that have a real API adapter. A type mismatch that Rust makes impossible must not be invented as an ordinary typed send; test it only at an existing dynamic/raw boundary with an explicit rejection recipe.

### 6.4 Invariants

- `core.serialization`: no overlapping handler transitions for one actor, including under multiple workers.
- `core.destination`: observed message/reply belongs to the intended resource; no cross-inbox or sibling contamination.
- `core.delivery-accounting`: no fabricated or duplicated handling in the controlled local scenario; distinguish rejected, pending and observed sends.
- `core.lifecycle`: start/stop/panic/parent decisions produce the documented observable lifecycle without reviving a terminal actor.
- `core.panic-isolation`: a panicking actor does not prevent a healthy sibling's explicitly driven progress.
- `core.budget`: the per-actor budget property holds in the setup covered by the contract; no universal fairness deadline is inferred.
- `core.inbox-ownership`: dropping/cancelling owners unregisters the address as specified and a cancelled receive does not fabricate consumption.
- `core.wakeup`: send-before-registration, send-after-registration, spurious polls and coalesced progress do not strand an available reply.
- `core.admin-atomicity`: invalid replacement leaves prior state/slot metadata unchanged; valid replacement preserves identity and placement.
- `core.suspension`: queued work is not processed while suspended; it can progress after resume under explicit driving.
- `core.extensions`: registry/group/watch results remain scoped to their owning runtime and actor lifetime.

Check absence only after a meaningful closed transition boundary or bounded local progress obligation. Do not turn “not yet delivered” into “lost” while deliberately withholding all worker progress.

### 6.5 Generation and interactions

Generate actor counts around zero/one/several, worker counts one/two/several, message counts below/at/above actor budget, empty/nonempty inboxes, live/stopped/panicked actors, and compatible/incompatible admin snapshots.

Required interactions: send-before-start installation; send/stop race; panic plus sibling progress; watch plus target exit and watcher destruction; child spawn plus parent decision; ask cancellation plus late reply; suspend plus accumulated sends plus resume; state replacement plus queued messages; cross-worker traffic plus delayed worker progress; repeated extension registration/removal on the same name/group.

For native concurrent submissions, do not predict which submission wins an unordered arrival race. The deterministic lane controls explicit transitions; the native lane validates safety and bounded fixture progress.

### 6.6 Worked program and reduction

```text
CreateInbox(I)
Spawn(A, Counter(reply=I)); Spawn(B, PanicProbe)
TickAll
Suspend(A); Send(A, token=x, delta=1); Send(B, trigger_panic)
TickAll
Observe(A unchanged and alive; B terminal)
Resume(A); TickAll
Observe(I contains the reply for x exactly as permitted; A count=1)
CaptureState(A, S); ReplaceState(A, wrong_address(S)) -> rejection
Observe(A identity, count and worker placement unchanged)
```

Reduction must retain spawn, suspension/resumption, message identity and the corresponding observations. A shrink that deletes the panic no longer covers panic isolation; one that removes suspension no longer covers deferred execution.

Oracle-negative proof: alter the actual reply's destination/count or add a second handling record, then require the corresponding invariant and same-signature reduction. Keep existing Loom synchronization proofs separate; randomized native schedules do not replace them.

### 6.7 Build map and acceptance

Proposed files: `tests/fuzz_ir.rs` with private `tests/fuzz_ir/{case,model,runner,generate,shrink}.rs`, merging modules when small. Keep core independent of engine. Serialization is test-only; do not make serde a new unconditional shipping requirement for the core.

Acceptance requires deterministic replay of controlled programs, explicit rejection/ownership coverage, a multiworker program with real worker progression, negative-oracle/reducer proof, and preservation of existing Loom tests. No core FIFO implementation change is allowed as part of harness construction.

## 7. `swactor-engine`: stepped time, ownership and native progress

### 7.1 Contract and evidence

Use [engine contract tests](../../../crates/engine/tests/engine_contract.rs), [unit tests](../../../crates/engine/tests/engine_unit.rs), [public engine APIs](../../../crates/engine/src/engine.rs), [time primitives](../../../crates/engine/src/time.rs), and [stepping backend](../../../crates/engine/src/stepping.rs).

Existing evidence includes no ambient Tokio runtime requirement, automatic core driving, non-concurrent worker ticks, actor/supporting-work progress, monotonic clock, timer/interval behavior, and `engine_shutdown_does_not_wait_for_running_blocking_io`.

The engine owns scheduling, not actor message ordering. Task-spawning authority is separate from clock/blocking capability. Compiler enforcement of which code may mint/hold `TaskSpawner` remains compiler-policy coverage, not a runtime fuzz invariant inferred from behavior.

### 7.2 Models and operations

| Language | Model state | Required operations |
|---|---|---|
| Stepped tasks/time | Engine/backend identity, virtual time, task gates/results, timers/intervals/timeouts, actor-timer state | Construct; spawn finite or gated task; step; advance time; create/poll/drop timer; interval tick; timeout around gated future; schedule actor message; cancel actor timer; observe |
| Completion and ownership | Weak handles, blocking admission, queued/running/completed/panicked work, owned thread handle, ownership snapshot, single completion value | Clone supplied handles; submit detached/owned/joinable work; spawn owned I/O; release fixture gate; observe finished; join/drop owner; complete/poll/wait completion under safe boundary; drop engine; submit after shutdown |
| Native progress | Real Tokio engine with small pool, actor probe, supporting task and independent blocking/owned-I/O gate | Start work; establish blocked boundary; require healthy actor/task progress; release; join; shut down under external watchdog |

No operation creates a raw task/thread outside the existing permitted composition/substrate boundaries. Test roots mint task authority and supply it explicitly. Blocking joins do not run inside actor callbacks or an async worker whose progress they require.

### 7.3 Invariants and edge semantics

- `engine.capabilities`: binding an integration that requires unsupported capabilities fails at the defined construction/admission boundary. Do not assert that every valid engine must offer all capabilities.
- `engine.clock`: live-backend time is monotonic; virtual advances produce deterministic timer boundary observations.
- `engine.timer`: no early completion; dropping a waiting future does not manufacture a completion; timeout winner follows the defined polling boundary when simultaneous readiness is ambiguous.
- `engine.interval`: use actual interval semantics from the time API; do not assume Tokio-style catch-up or immediate-first-tick behavior without its contract.
- `engine.actor-timer`: cancellation is idempotent and wakes/releases pending timer work. A message already fired at the cancellation race may still arrive; its consumer must use a generation/operation ID.
- `engine.nonreentrancy`: at most one transition runs for each worker.
- `engine.progress-independence`: a controlled blocked supporting operation does not stall unrelated actor/task progress in the native scenario; no arbitrary universal throughput bound.
- `engine.weak-lifetime`: retained handles do not keep a dropped engine alive. Post-drop task submission is discarded as documented; blocking/owned-thread admission rejects; a newly requested closed-handle timer does not fire.
- `engine.join-result`: joinable blocking work returns its value, panic or queued-work cancellation rather than waiting forever after discarded queued work.
- `engine.owned-io`: explicit join and owner drop join the actual thread after the adapter releases its gate; no detachment and no leaked ownership count on panic/rejection.
- `engine.shutdown-boundary`: native engine drop does not wait for an already running blocking syscall. This is not a promise that such work is forcibly stopped; the adapter must release/join it.
- `engine.completion`: only the specified first completion is accepted/consumed; deadline observation leaves a pending completion pending. A documented panic on consuming an already consumed value is a deliberate misuse outcome, not a spontaneous product panic.

### 7.4 Generation, traces and shrinking

Generate before/at/after timer deadlines; zero/small delays; repeated cancellation; timer fire then cancel; completed task versus blocked task; join before/after a release only when the interpreter can avoid blocking itself; panic versus normal completion; one occupied blocking-pool slot plus independently owned I/O; engine drop with queued versus running work; use of cloned weak handles after drop.

```text
Construct(E, SteppingBackend)
ScheduleActorTimer(T, op=g1, deadline=5)
AdvanceTime(4); Step; Observe(no timer message)
Cancel(T); Step; AdvanceTime(1); Step
Observe(no new g1 message if cancellation preceded firing)
CreateTimer(U, delay=2); AdvanceTime(2); Step; Observe(U ready)
DropEngine(E)
SubmitOwnedWork(retained_sender, owned_value) -> rejection with ownership retained
```

Native companion: occupy the only ordinary blocking slot behind gate A; start a resource-owned I/O thread behind gate B; observe healthy actor/task progress; release B and join it; release A; observe ownership returning to the declared baseline. A separate watchdog bounds the entire fixture.

Shrink preserves engine construction, capability requirements, gate ownership, deadline inequalities and the distinction between queued and running work. Do not turn a native progress failure into a leaked test gate. Negative proof: change an observed timer to “ready before deadline,” drop a required owned-work completion, or falsify returned ownership after rejection.

### 7.5 Build map and acceptance

Proposed `crates/engine/tests/fuzz_ir.rs` and private helper modules, plus a small internal test child only where ownership observation is already private. Deterministic and native profiles remain distinct.

Acceptance: identical stepped observations on replay; real native progress/non-reentrancy evidence; panic/rejection/join cases; safe shutdown test without claiming forced blocking cancellation; negative-oracle/reduction proof; no new direct task/thread/timer bypasses of compiler policy.

## 8. `swactor-transport`: registry, codec, routing and identity wrappers

### 8.1 Contract and evidence

Use [codec invariants](../../../crates/transport/tests/codec_invariants.rs), [transport API tests](../../../crates/transport/tests/transport_api.rs), [codec registry](../../../crates/transport/src/codec.rs), [router/transports](../../../crates/transport/src/transport.rs), [JSON codec](../../../crates/transport/src/json_codec.rs), and [crypto wrapper](../../../crates/transport/src/crypto.rs).

This crate is synchronous. It does not own QUIC framing, connection generations, network retries, eventual delivery or global order. Those belong elsewhere.

### 8.2 Vocabulary and independent model

Use a bounded set of fixture message types with an independently specified encoding: integer, byte string, tagged tuple and explicit rejecting codec. Symbols identify codec type, wire tag, actor address, route transport, receiver and test key.

Operations:

- Register symmetric codec, encoder-only or decoder-only.
- Attempt duplicate type/tag and partial-map conflicts.
- Encode a known fixture value; encode an unregistered type; deliberately pass a wrong boxed type at the real dynamic boundary.
- Decode known/unknown tags, valid/malformed payloads and codec-declared rejection.
- Receive a `WireEnvelope` through the real registry/runtime ingress.
- Add, replace and remove an actor route; send remotely; send locally through the composed runtime.
- Drop an in-memory transport receiver; send afterward; observe the returned error.
- Construct test keypair from seed; sign bytes; verify under correct/wrong key, mutated payload or signature.

Reference state contains type-to-encoder and tag-to-decoder maps, expected fixture values/bytes, route binding and receiver ownership. Cryptographic validity is derived from known message/key relationships and verified known-answer cases, not from asking the same production verification call whether it should accept.

### 8.3 Required invariants

- `transport.registration-atomic`: a failed registration changes neither side of the registry. A partial conflict cannot leave the other half inserted.
- `transport.codec-value`: returned tag, bytes and decoded value match the independent fixture format.
- `transport.error-isolation`: unknown type/tag, wrong boxed type and malformed/rejected decode preserve existing registrations and do not deliver a fabricated message.
- `transport.route-selection`: replacement/removal selects only the current route; a missing route cannot produce a recorded send.
- `transport.local-bypass`: a local runtime send does not spuriously use the remote sink.
- `transport.receiver-lifetime`: receiver loss produces the specified transport error, not silent successful receipt.
- `transport.signature-binding`: the signature binds the exact message to the exact key; malformed or mismatched inputs are rejected without panic.

Do not use only encode/decode round trips: two mutually wrong implementations can round-trip. Include independent fixture encodings and known vectors. Do not add application framing expectations to `WireEnvelope` unless that envelope itself defines them.

### 8.4 Generation, reduction and worked trace

Generate collisions on the same type/tag; unknown tags near registered tags; empty/boundary payloads; malformed JSON and invalid UTF-8 only where relevant; remove/rebind the same actor address; two destinations sharing a transport; one dead receiver while another remains healthy; signature mutations in each signed field.

```text
Register(Number, tag=N, expected big-endian fixture codec)
RegisterDecoder(OtherType, tag=N) -> conflict
Encode(Number(7)); Decode(N, encoded_7) -> Number(7)
BindRoute(A, transport=X); BindRoute(A, transport=Y)
Send(A, Number(7)); Observe(only Y received that envelope)
RemoveRoute(A); Send(A, Number(8)) -> missing-route result
Observe(original Number registration unchanged)
```

Shrinking retains the original registration/conflict, current route producer and receipt being checked. For a missing-route rejection it must preserve the removal or declared absent initial state, rather than insisting all sends require a route. Oracle-negative proof corrupts a captured destination or registry fingerprint while keeping the actual SUT run unchanged.

### 8.5 Build map and acceptance

Proposed `crates/transport/tests/fuzz_ir.rs`, with separate codec, router and crypto operation families if useful. Reuse existing proptest strategies and fixture codecs instead of introducing a new parsing library.

Acceptance: generated registry/route reuse, independent encoding assertions, all conflict classes, malformed input and receiver-loss outcomes, deterministic saved replay, same-failure reduction, and no false network-order/reliability claims.

## 9. `telemetry`: catalogs, positions, fanout, retention and ingest

### 9.1 Contract and evidence

Use [telemetry invariant ledger](../../../crates/telemetry/tests/telemetry_invariants.rs), [endpoint tests](../../../crates/telemetry/tests/t_telemetry_endpoint.rs), [legacy real-I/O tests](../../../crates/telemetry/tests/t_telemetry_realio.rs), and the crate's contract.

The subject is the opaque-frame pipeline. Payload semantics belong to records/views. A `Position` is assigned when an accepted submission is drained, across the entire stream, not independently per channel and not at submission time.

Live catalog-aware `TelemetryEvent` and legacy raw `Delivery` are separate vocabularies. `StreamEnded` exists as an event, but the endpoint does not expose a public `end_stream` operation; do not invent one in the endpoint IR.

### 9.2 Languages, model and operations

| Language | State | Operations |
|---|---|---|
| Catalog/mux | Full stream ID, name/ID/content catalog, bounded accepted queue, shared next position, rejection counters | Create endpoint/capacity; register content; identical/conflicting registration; submit bytes; tick; inspect catalog/counters |
| Subscription/retention | Subscriber owners, filtered creation snapshot, bounded future-event queues, drop counts, retained frame suffix | Subscribe with source/channel filters; retained subscribe; receive/drain; withhold consumer; drop subscriber; tick/publish |
| Ingest/store | Map by full `(node, lifetime)` and position; first stored frame; derived interior gaps | Ingest frame; duplicate identical/conflicting frame; reorder arrivals; inspect stream/store/gaps |
| Wire/records | Typed raw envelope and bounded byte inputs | Encode/decode known delivery; mutate magic/length/string/trailing bytes as applicable; decode valid/invalid record payload |

Use symbolic stream/channel/subscription/frame IDs. Channel IDs are local to their stream. Same node with a different lifetime is a different stream. Raw payloads remain bytes even when they contain invalid UTF-8.

### 9.3 Invariants that must not be “simplified”

- `telemetry.catalog`: identical registration returns the existing ID without another declaration; conflicting content fails without catalog/fanout mutation.
- `telemetry.position`: accepted drained submissions receive one stream-wide monotonic sequence; rejected submissions consume no position.
- `telemetry.payload`: every retained/received/stored frame preserves the original opaque payload and channel identity.
- `telemetry.snapshot-filter`: subscription creation snapshots apply the specified source/channel filters.
- `telemetry.live-fanout`: current endpoint tests explicitly establish that future events are broadcast without reapplying those snapshot filters. Do not implement a “filtered forever” oracle.
- `telemetry.slow-subscriber`: one full/disconnected subscriber does not block or corrupt another; its loss/drop counter is explicit.
- `telemetry.no-subscriber`: ticks still drain accepted input when no subscriber exists; absence of subscribers does not make the mux retain forever.
- `telemetry.retention`: retained replay is a bounded frame suffix subject to frame and payload-byte limits; positions are not renumbered. Channel catalog state and retained frame state are distinct.
- `telemetry.first-insert`: conflicting duplicate ingestion at an existing `(stream, position)` does not overwrite the first frame.
- `telemetry.identity`: equal positions in different nodes/lifetimes cannot collide.
- `telemetry.gaps`: gaps describe interior missing runs from present positions; sparse channels do not imply per-channel data loss because positions are stream-wide.
- `telemetry.wire`: truncation, trailing bytes, invalid lengths and invalid required UTF-8 reject according to the wire contract without panic or a fabricated event.
- `telemetry.record-boundary`: failure to decode a structured record does not mutate the opaque transport/store contract.

Concurrent submitters may race for queue order. Only predict that order when fixture synchronization establishes it; otherwise compare accepted membership and the documented ordered drain, not the generator's wall-clock invocation order.

### 9.4 Required interaction matrix

| Pair | Required cases |
|---|---|
| Registration × publication | Subscribe before declaration; identical re-registration; conflict after useful frames; late declaration |
| Channels × position | Interleave two channels; reject on full mux; tick and resume; sparse channel positions |
| Subscribers × pressure | One slow and one fast; capacity one; drop full subscriber; later healthy publication |
| Filters × live events | Matching/nonmatching initial snapshots followed by post-subscription declaration and frames |
| Retention × creation | Before/at/after frame and byte caps; oversized frame; late subscriber; retained/live transition |
| Ingest × identity | Two lives of one node, two nodes at equal position, reordered delivery, conflicting duplicates |
| Gap × bounds | Small and very large interior gaps without allocating one entry per missing position |
| Payload × representation | Opaque bytes, valid record, malformed record, unusual but valid strings, trailing wire bytes |

### 9.5 Worked program and reduction

```text
CreateEndpoint(S, mux_capacity=1)
Register(S, channel=A); Register(S, channel=B)
Subscribe(Fast, filtered_snapshot=A); Subscribe(Slow, capacity=1)
Submit(A, x) -> accepted; Submit(B, y) -> full/rejected
Tick(S); Drain(Fast)
Submit(B, z) -> accepted; Tick(S); Drain(Fast)
Observe(x and z have consecutive stream positions; y has none)
Observe(Slow loss is explicit and did not change Fast's payloads)
RetainedSubscribe(Late); Observe(original retained positions)
Ingest(S, position=p, x); Ingest(S, position=p, conflicting_q)
Observe(first frame remains x)
```

Model declaration events as well as frames when calculating subscriber capacity. A capacity-one queue may already contain a declaration; the reference model must not count only data frames.

Shrink retains registrations, subscriber creation/snapshot boundary, the filling events and rejected submission, and the original frame before a conflicting duplicate. Negative proof removes an observed rejection counter, assigns a position to rejected data, or substitutes the duplicate payload in the copied store snapshot.

### 9.6 Build map and acceptance

Proposed `crates/telemetry/tests/fuzz_ir.rs`, borrowing the existing ledger's concepts rather than replacing it with implementation-derived expectations. Keep endpoint, ingest and wire models separate enough that their order rules cannot leak into one another.

Acceptance: filtered-snapshot/broadcast-live distinction, retention/live boundary, slow/fast isolation, cross-lifetime identity, first-insert behavior, malformed-wire coverage, saved replay and meaningful reduction. Existing UDP real-I/O tests prove envelope preservation/reconstruction of received datagrams, not reliable delivery or QUIC behavior.

## 10. `distribution`: event membership, claims, routes, registry and classic SWIM

### 10.1 Contract and evidence

Use the existing pilot plus [membership revisions](../../../crates/distribution/tests/membership_revisions.rs), [pending admission](../../../crates/distribution/tests/membership_pending_admission.rs), [directory unbinding](../../../crates/distribution/tests/directory_unbind.rs), [routing](../../../crates/distribution/tests/routing.rs), [gossip data](../../../crates/distribution/tests/gossip_data.rs), [wire tests](../../../crates/distribution/tests/wire.rs), [SWIM core](../../../crates/distribution/tests/swim_core.rs), and [SWIM actor tests](../../../crates/distribution/tests/swim_actor.rs).

Switchboard installs transport-observed event membership. Classic SWIM is a separate same-crate language, not an alternative interpretation of the same generation field.

### 10.2 Event-language vocabulary and state

Preserve existing operations:

```text
Connect(peer) -> source event identity/generation
Disconnect(connection)
DeliverMembership(observer_node, Directory|Registry|Metadata, recorded_event)
RegisterClaim(observer_node, actor, owner, claim_generation, optional_tamper)
NewCallback(id, Watch|Completion)
WatchRoutes(node, callback)
DropCallback(callback)
EnsureRoute(node, claim, peer, attempt, callback)
Ack(node, authenticated_from, actor, generation, attempt)
Resolve(node, actor)
RegisterName(node, actor)
UnregisterName(node)
SetRelay(node, value)
SetNodeName(node, value)
SyncTo(node, peer, service)
DeliverFrame(recorded_frame)
ReplayFrame(recorded_frame)
DropFrame(recorded_frame)
StepActors(node, budget)
Observe(node)
```

The independent model tracks each observer's accepted connection generation and terminal state, independently selected signed claim winner, published/bound routes, pending exact route attempts, callback lifetime, name records/tombstones, metadata generations and source-produced frames.

A frame reference names its producing instruction, output slot, kind and destination. It must not become a reference to an unrelated frame when a preceding instruction is removed. Canonical frame ordering is only a stable serialization/reference device, not an actor FIFO contract.

### 10.3 Invariants

- `distribution.source-revision`: connection generation is assigned before unordered observer delivery.
- `distribution.terminal-generation`: dead/closed is terminal within a generation; a higher generation supersedes every older observation.
- `distribution.consumer-consistency`: directory, registry and metadata consumers independently reject stale membership; a correct top-level membership actor does not excuse a stale downstream consumer.
- `distribution.signed-claim`: forged/mutated owner or generation cannot win; valid competing claims follow the documented deterministic winner rule.
- `distribution.route-ready`: route acknowledgement is emitted only after the route is installed/published and matches peer, actor, claim generation and attempt.
- `distribution.stale-ack`: a superseded/wrong-peer/wrong-generation/wrong-attempt ACK cannot complete the current request.
- `distribution.callback-lifetime`: a dropped callback is not invoked; a live callback receives only relevant changes/completion under the documented behavior.
- `distribution.unbind`: terminal membership removes reachability/binding; replacement reachability is not removed by an old close.
- `distribution.name-tombstone`: reconnect may restore cached actor routing but must not silently resurrect a tombstoned service registration.
- `distribution.metadata`: rejected/stale records do not overwrite current relay/name metadata; updates remain scoped to their author.
- `distribution.distribution`: synchronization converges only after the program supplies the necessary deliveries; intentional frame loss is not modeled as eventual reliability.

Do not call production `MembershipVersions::accept` or claim-merge methods to determine expected acceptance. Use the independent ordering rules directly.

### 10.4 Required expansion beyond the pilot

The two-node/two-actor/one-name pilot is an intentional useful bound, not a complete model of the crate. Expand in independently reviewable increments:

1. **Admission language:** discovery/join request, pending admission, duplicate suppression, authenticated transport connection, failed send and pending cleanup. Assert discovery does not itself admit a peer.
2. **Registry/metadata breadth:** several reused names and metadata updates, conflicting authors, tombstone retention/GC only under the actual configured policy, and stale records after reconnect.
3. **Wire boundary:** round-trip known messages plus independently malformed codec payloads and signed-field mutations. Do not turn arbitrary invalid JSON into a valid claim producer.
4. **Scheduling breadth:** retain current causal stepping as the deterministic lane; add selected overlapping outstanding operations with an allowed-history oracle where the contract permits it. Do not simply remove the stepping barriers and keep single-order expected snapshots.
5. **Routing consumer proof:** after route readiness, send a controlled typed application message through the real bound route and check destination, rather than relying only on a route-map count.

### 10.5 Classic SWIM language

Preserve `Tick`, `Join`, `Leave`, `SendFailed`, source-side `Author`, `Ping`, `Ack`, `PingReq`, `IndirectAck`, captured `Deliver`, `Duplicate`, and `Lose`.

Model independently:

- Peer membership/incarnation with the specified state dominance rule.
- Author-incarnation freezing before delivery.
- Direct and indirect probe identity and phase.
- Correct peer/sequence/target matching for ACKs and relay responses.
- Suspicion timeout, self-refutation and terminal observations.
- Dissemination budget/replacement and duplicate/loss behavior.

Required invariants include no stale ACK completing a new probe, no incorrect peer relay completing another target, no lower-incarnation resurrection, correct self-refutation, and consumer notices matching accepted membership changes.

Do not pin incidental relay iteration order or packet order where the contract allows several eligible relays. Compare permitted recipient sets/multisets and protocol identities.

Periodic probing, dead-peer sweeps, Lifeguard adjustments and actor-driven scheduling are **separate additional profiles**. Their completion requires independent models and explicit clock/configuration rules; the current frozen/disabled pilot cannot count toward them automatically. They are whole-SWIM completion work, not Switchboard's transport-event membership baseline.

### 10.6 Worked trace and reduction

```text
Publish actor X and service N on peer A
Connect(A) -> generation 1
Connect(A) -> generation 2
Deliver Alive(A,2) to every consumer
Deliver Dead(A,1) to every consumer
Observe(X reachable, N unchanged)
Hold route ACK for attempt q1; issue attempt q2
Deliver ACK(q1); Observe(q2 remains pending)
Deliver ACK(q2); Observe(correct binding and completion)
Deliver Dead(A,2), then delayed Alive(A,2)
Observe(X unreachable, N tombstoned)
Connect(A) -> generation 3; deliver Alive(A,3)
Observe(cached route restored, N still tombstoned)
```

Shrink preserves producer events and generation inequalities, the replacement connection, exact attempt identities, callback ownership and the name tombstone prefix. A smaller trace that merely fails because no claim exists is not the same stale-generation violation.

Negative proof uses a valid observed snapshot with a resurrected route or missing membership notice; the existing pilot regressions provide the pattern. Add distinct signatures for stale acceptance, wrong binding and missing callback before expanding reductions across more domains.

### 10.7 Acceptance

Preserve current runner/replay commands and existing two sublanguages. Complete the Switchboard baseline admission and actual route-use gaps, add semantic failure identity/build evidence, and prove that malformed/rejected inputs do not mutate the prior useful state. Report optional classic SWIM profiles separately.

## 11. `iroh-driver`: real endpoints, carrier identity, reconnect and telemetry QUIC

### 11.1 Contract and evidence

Use [driver specification](../../../crates/iroh-driver/IROH_DRIVER_SPEC.md), [reconnect tests](../../../crates/iroh-driver/src/iroh_driver_reconnect_tests.rs), [driver integration tests](../../../crates/iroh-driver/tests/iroh_driver.rs), [endpoint advertisement tests](../../../crates/iroh-driver/tests/endpoint_advertisement.rs), [telemetry transport tests](../../../crates/iroh-driver/tests/telemetry_transport.rs), and [telemetry adapter](../../../crates/iroh-driver/src/telemetry_transport.rs).

Baseline runs use `--no-default-features`. The production actor ALPN and telemetry ALPN are distinct. The shell ALPN belongs to Switchboard's application adapter, not the driver's actor codec model.

### 11.2 Split the languages

**Endpoint/peer lifecycle:** real keys/endpoints, allow lists, endpoint-address knowledge, asynchronous joins, actor-only versus cluster peers, current connection and source generation, reconnect attempts and closure.

**Actor-carrier integration:** real actor bridge and encoded messages, peer-specific pending sends, authenticated carrier checks, route-readiness messages and delivery sinks.

**Telemetry wire/collector:** actual QUIC pull request/header/event framing, connection lifetime, cursor/stream observations, reconnect and cancellation ownership.

Pure endpoint advertisement and byte-format transformations may run deterministically. Real QUIC, relay and process-liveness scenarios are native external-resource lanes with recorded barriers, not deterministic scheduler simulation.

### 11.3 Vocabulary and model

| Group | Required operations |
|---|---|
| Fixture | Create test identity; start endpoint/engine; supply allow list and selected ALPNs; advertise direct-capable or relay-only address |
| Peer lifecycle | Join; observe admission/status; connect actor-only; request leave; close current connection; restart same identity; create replacement identity; close driver |
| Carrier traffic | Register receiving actor/bridge; enqueue tagged message; observe receipt; withhold/release captured application work only at legitimate boundaries; create failed dial; send fresh traffic after terminal failure |
| Stale events | Capture source connection event; replace connection; deliver captured old-generation close/leave through the existing real handler seam |
| Authorization | Allowed/denied inbound peer; allowed/denied outbound attempt; wrong authenticated carrier for route-readiness input |
| Telemetry | Start producer/server; start pull collector; send declaration/frame batch/end event where supported; fragment/truncate actual wire; close serving connection; await reconnect/header; cancel/drop collector; observe completion |
| Observation | Received frame token, authenticated peer, generation-qualified membership, current connection identity, collector completion, actual emitted telemetry events |

The model does not predict random connection timing. It tracks logical relationships and accepts only protocol-valid transitions at established barriers. A diagnostic `JoinStatus`, peer count or cached address is not proof that an actor received a frame.

### 11.4 Invariants

- `driver.peer-auth`: denied authenticated peers do not gain accepted actor delivery or cluster membership through the denied path.
- `driver.carrier-binding`: route readiness belongs to the authenticated carrier and claim owner, not a peer ID asserted inside an untrusted payload.
- `driver.generation`: replacement connection advances source generation; old reader/close/leave work cannot evict the replacement or create a new false terminal transition.
- `driver.actor-only`: actor-only connections do not accidentally become admitted cluster membership.
- `driver.failed-admission`: failed admission releases its connection/resources and does not leave a usable unauthorized route.
- `driver.fresh-after-exhaustion`: terminally exhausted dial work cannot replay stale pending frames into a later connection; fresh requests and unrelated peer traffic retain their documented behavior.
- `driver.stable-identity`: restart/rejoin with the same key preserves identity while using a new connection lifetime.
- `driver.advertisement`: relay-only advertisements remove direct addresses and preserve the configured relay; absence of a required relay rejects.
- `driver.telemetry-frame`: parsed flow/stream/channel/position/payload match independent format expectations, with no cross-flow contamination.
- `driver.collector-cancel`: cancel/drop is idempotent, interrupts pending I/O/backoff and prevents further work after the observed terminal completion boundary.
- `driver.shutdown`: closing the driver/endpoint releases the owned protocol work according to its API; classify cleanup independently.

Do not demand exactly-once application delivery across failures, global FIFO across QUIC streams/connections, or membership reliability under deliberately undelivered traffic. Ordered bytes inside one QUIC stream do not order actor notifications.

Authenticated peer identity, peer authorization and relay-server TLS policy are three distinct checks. A successful custom-relay connection does not prove relay certificate verification has been strengthened. Relay outage is not a network partition when a direct path survives.

### 11.5 Wire inputs and bounds

The current telemetry pull request uses `DSQR`, a 16-byte flow ID, a little-endian `u16` token length, token bytes and a JSON request. The subscription stream uses its own `DSQ2` header. Event kinds include channel declaration, ordinary frame batch, stream end, LZ4 batch and Zstd batch. Current batching targets 256 KiB and at most 1,024 events; these batching thresholds are not automatically universal decoder allocation limits.

Required malformed cases: every header/length/token/request truncation; wrong magic; token at the representable boundary and writer-side overlength rejection; invalid JSON; unknown event kind; malformed declared event/frame counts; bad compressed blocks; declared versus actual decompressed-size mismatch; truncated end marker; valid prefix followed by invalid suffix. Preserve prior complete events according to parser semantics; do not require transactional rollback of an entire stream unless its contract says so.

Use external memory/work limits for adversarial declared lengths/decompression. The generator itself remains bounded. A successful round trip is not sufficient wire compatibility proof; include independently assembled valid frames and independently expected field values.

### 11.6 Generation, worked trace and reduction

Reuse two or three endpoints/principals, multiple connections for the same identity and multiple frame tokens. Cross current/stale generation, allowed/denied principal, actor-only/cluster peer, direct-capable/relay-only address, live/cancelled collector and current/new lifetime. Prefer a stable interaction corpus plus bounded generated suffixes over long probabilistic sleeps.

```text
Start endpoints A,B with explicit mutual admission
Join B to A; observe admitted generation g1
Send token x; await B's receiving actor
Capture close event for g1
Replace connection; observe admitted generation g2
Deliver captured close(g1)
Send token y; await B's receiving actor
Observe(g2 still current; no false leave of replacement)
Start telemetry pull C; observe header and one exact frame
Cancel(C); await collector completion
Observe(no new subscription/header attempt after completed cancellation)
```

A fixture can cancel at I/O/backoff barriers; it must not inject fake receive progress into the product. Reductions keep the successful replacement before stale closure, identity/authorization relations, frame producer and receipt, and the terminal collector boundary. Do not reduce a rejected unauthorized peer into an ordinary connection failure and call it an auth counterexample.

Negative proof: alter the observed carrier identity, generation or post-cancel completion history in a copy. Require a signature distinct from malformed-wire or setup failure.

### 11.7 Build map and acceptance

Put replayable schema/model/generation in test-only crate-local modules. Follow the existing private reconnect-test arrangement for access to source-generation handlers; real endpoint integration can remain an integration target. The executor must still run real driver endpoints/bridges.

Acceptance requires actual no-default-feature endpoint/actor traffic, stale-generation survival, denied-peer absence proof after a closed observation boundary, fresh work after failed dialing, telemetry malformed-wire/reconnect/cancellation, bounded independent cleanup, and replay/reduction evidence. Do not count data-plane tests or a mock transport as completion of this lane.

## 12. `swactor-process`: native managed-session programs and platform completion

### 12.1 Contract and evidence

Preserve the existing pilot and use [ordered output tests](../../../crates/process/src/output_tests.rs), [stdin tests](../../../crates/process/tests/stdin_process.rs), [stage-two API tests](../../../crates/process/tests/public_api_stage2.rs), [resource tests](../../../crates/process/tests/process_resources.rs), and [Windows tests](../../../crates/process/tests/windows_process.rs).

There are two distinct output contracts: legacy actor observations are unordered; the unique owned output stream is ordered and bounded. Never apply the stream's arrival order to actor notifications.

### 12.2 Existing vocabulary to retain

```text
CreateResources(resources)
CreateEndpoint(endpoint, payload)
AddDescriptor(resources, endpoint, target)
Spawn(session, mode, fixture_spec)
BeginWrite(session, payload, future)
BeginClosePipe(session, future)
BeginReceive(session, future)
BeginResize(session, size, future)
Poll(future)
DropFuture(future)
ReleaseFixtureGate(session, gate)
Stop(session, optional_grace)
Cancel(session)
DropInput(session)
DropStream(session)
StopActorOwner(session)
DriveActors(budget)
Observe(session, readiness|response|fullness|input-blocked|alive|stop-seen|
        no-escalation|terminal-size|finished|complete|joined)
```

The model tracks mode, startup/admission, fixture gates, accepted input histories, stdin closure, pending futures, retained owners, output per descriptor, terminal status, OS identity and owned-work completion. It must distinguish “future abandoned” from “handle dropped.”

### 12.3 Required invariants

- `process.admission`: successful API admission does not imply OS startup; missing executable yields the specified terminal spawn failure and no successful startup.
- `process.input-limit`: writes beyond 16 KiB reject before admission without changing accepted input; empty write succeeds only while open.
- `process.input-order`: admitted writes follow the managed input contract; close drains earlier accepted writes, is idempotent and rejects later writes with the specified closed-input outcome.
- `process.abandoned-future`: dropping an unpolled write does not admit it; dropping a polled write may leave admitted work; the retained handle remains usable.
- `process.receive-cancel`: abandoning a pending receive does not consume the next stream item.
- `process.ordered-output`: successful stream startup, exact per-stream bytes, one authoritative terminal result, then end; no output after terminal completion.
- `process.actor-history`: actor observations may arrive reordered, but eventual lifecycle multiplicity/payload attribution must be correct at the terminal observation boundary.
- `process.output-bound`: actual admitted queue occupancy respects 64 chunks of 4096 bytes; account separately for native pending chunks/scratch/OS buffers.
- `process.no-truncated-success`: normal EOF/exit drains every promised byte; cancellation/failure may truncate only as explicitly permitted, not relabel truncation as successful full delivery.
- `process.cancel-independence`: full input/output and retained input handles cannot prevent native cancellation and owned-work release.
- `process.stop-policy`: repeated stop does not replace/tighten/extend the first stop policy; no-grace escalation is not invented.
- `process.real-status`: exit status is the actual platform result, not a fabricated universal “cancelled” status.
- `process.isolation`: blocked/cancelled session A cannot corrupt or prevent explicitly serviced session B.
- `process.native-facts`: argv/env/cwd/descriptor ownership and terminal size are observed in the actual child, not echoed from the requested configuration.
- `process.ownership`: exact native identity exits and readers/writers/supervisor are joined where the API promises it; unrelated sentinel process survives.

### 12.4 Native outcome rules

The cancellation oracle must encode fixture- and platform-specific permitted outcomes. On Linux, output-reader closure can race TERM/KILL and produce pipe `SIGPIPE` or terminal hangup; a TERM-responsive fixture may exit with its defined response code; ordinary completion may win after its completion prerequisites. Do not whitelist every signal or exit code, and do not assume cancellation always produces `SIGKILL`.

For pipe mode, stdout/stderr remain separate and individually exact. For PTY/ConPTY, native merging/transformation applies; use an explicitly raw fixture for byte-exact assertions and semantic terminal probes otherwise. Ctrl-C is terminal input, not the same operation as `Cancel`.

Pipe-input drop means EOF after admitted writes, not automatic child cancellation. Terminal input has no half-close API. Output owner drop/cancel owns termination. Do not join an intentionally live I/O resource before releasing its cancellation/EOF condition.

### 12.5 Required interactions and extensions

Preserve the pilot's two-session blocked-A/healthy-B scenarios, pre-EOF responses, actual output saturation, input-blocked cancellation, repeated stop, abandoned write/receive reuse, environment/cwd/descriptor probes and terminal resize.

Add bounded coverage for:

1. Cancel/stop before observed startup, including eventual spawn failure.
2. Valid/invalid initial terminal dimensions, platform-specific coordinate limits, and resize while input is pending.
3. A richer reused-handle generated suffix, not only echo-family compositions, with model-bounded alternatives.
4. Telemetry mirroring after resolving the documented mirror contract: upstream behavior is independent of mirror admission failure; duplicate labels and malformed labels reject at the proper boundary.
5. Owned descendants and native foreground/background process groups in separate safe fixture profiles. Keep ordinary cleanup, deliberate escape and hard daemon death distinct.
6. Native Windows pipe and ConPTY adapters using real process handles/Jobs, argv escaping, environment/cwd, console-control behavior and atomic process/Job admission.
7. Representative public supporting helpers used by Switchboard/fleet tooling, when in the selected call path: supervised command output, wait/watch cancellation, line/raw stream mapping, submission rejection and ownership return. Their semantics need a separate small operation language rather than being forced into managed `Session` state.

For broader whole-crate helper coverage, inventory all exports in [lib.rs](../../../crates/process/src/lib.rs). Unix descriptors and Linux procfs identity helpers are platform-specific. A managed-session pass does not qualify every helper automatically.

### 12.6 Worked trace and reduction

```text
Spawn(A, StreamPipe, gated finite burst larger than output capacity)
Observe(A ready and output actually full)
BeginWrite(A, bytes larger than native input capacity, F)
Observe(A input blocked with F outstanding)
Spawn(B, StreamPipe, InteractiveEcho)
Write(B, first); Observe(B response before EOF)
Write(B, too_large) -> rejected without mutation
ClosePipe(B); Write(B, later) -> closed-input rejection
Observe(B exact stdout/stderr, real exit, stream end)
Cancel(A) without draining A
Observe(F settled, A exited, ownership joined)
Drain permitted already-admitted A output; check cancellation outcome
```

Shrink retains readiness/fullness and the live blocked future; it must not shrink the burst below the measured saturation requirement. Keep B's complete proof when the signature is isolation rather than merely A's termination.

Negative proof duplicates a real terminal event or changes a completed byte; reduction must preserve the corresponding invariant. The existing regression already demonstrates structural and payload reduction over real histories.

### 12.7 Platform and acceptance

Linux requires `/proc`, pidfds and short owned Unix-socket paths. Native Windows requires an actual supported Windows host/console/ConPTY environment. Wine is separately labelled supplementary evidence. A successful cross-build is not runtime qualification.

Acceptance preserves the existing Linux pilot and closes the selected baseline gaps with real children, not mocked statuses. Every advertised platform reports its own completed operation/invariant ledger. Linux direct-child parent-death protection does not become an arbitrary-grandchild guarantee; full crash containment needs an explicitly configured installation-level boundary.

## 13. `dashboard`: read-only projection and HTTP/SSE programs

### 13.1 Contract and evidence

Use [dashboard README](../../../crates/dashboard/README.md), [live explorer](../../../crates/dashboard/src/live_explorer.rs), [fleet/control-plane projection](../../../crates/dashboard/src/control_plane.rs), [view registry](../../../crates/dashboard/src/view.rs), [store](../../../crates/dashboard/src/store.rs), [server](../../../crates/dashboard/src/server.rs), and [remote telemetry adapter](../../../crates/dashboard/src/remote_telemetry.rs).

Existing live-explorer tests cover quiet-channel retention, newer-lifetime eviction, stale stream limits and snapshot payload bounds. Optional `demo-control` properties do not qualify the read-only telemetry view path used by Switchboard.

### 13.2 Split projection, adapter and browser proofs

**Projection IR:** actual Rust views with explicit test time, recognized/unrecognized channel data, stream/lifetime identity and snapshots/details.

**HTTP/SSE IR:** actual router/server request handling, listener readiness, view/detail/frame routes, broadcast subscription, lag and disconnect.

**Browser proof:** separate actual browser scenario when claiming rendered behavior. Rust JSON assertions cannot prove DOM rendering, browser sorting/selection, reconnect behavior or terminal-visible page layout. Do not make a new browser fuzz framework a dependency of the initial component models.

### 13.3 Vocabulary and model

Operations: create dashboard/config; register known test view/plugin where supported; ingest catalog-qualified frame; ingest deliberately raw frame; advance model time; query snapshot; query detail; query recent frames; request known/unknown HTTP view; send bounded raw query; connect SSE; publish; withhold/drain subscriber; disconnect; shut down and observe listener completion.

Symbols identify full stream `(node, life)`, channel, actor address, view, request and subscriber. The model tracks stream generation, per-channel frame suffix, activity time, stale/live pools, selected decoded fields, actor rows, bounded outputs, recent-frame window and SSE outcomes.

For Switchboard baseline, generate `runtime.actors`, `switchboard.node`, stream/origin metadata and relevant process-output records, plus unknown/malformed inputs. Provisioning/Myelin-specific view folds may be an additional dashboard-whole-crate profile; their appearance in a generic dashboard module does not pull provisioning crates into Switchboard's dependency closure.

### 13.4 Invariants and exact current boundaries

- `dashboard.lifetime`: a newer lifetime supersedes the older view for the same node as specified; late old-life data cannot resurrect/contaminate it.
- `dashboard.channel-retention`: busy channels do not evict a quiet channel's entire history merely by being busy. Current explorer retention is 500 frames per stream/channel.
- `dashboard.snapshot-bound`: current bootstrap snapshot limits are 500 frames and 256 KiB raw payload; channel sampling and output ordering follow the documented view contract. Those are snapshot bounds, not a claim of globally constant memory for arbitrarily many live streams/channels.
- `dashboard.staleness`: use the actual activity/expiry policy, including the current eight-second live threshold and fifty-stale-stream cap. Live entries are not silently treated as stale just to satisfy a test-size cap.
- `dashboard.payload-class`: only supported structured content is decoded; malformed JSON/MessagePack does not fabricate actors/status. Opaque/text data remains distinguishable.
- `dashboard.catalog`: ordinary ingestion derives channel meaning from the catalog. Raw-frame fallback or malformed direct channel strings are separate input classes.
- `dashboard.projection`: recognized fields are folded into the correct stream/actor identity; unrelated records do not produce false updates.
- `dashboard.detail`: detail lookup belongs to the requested view/resource; unknown detail/view follows the real absence/HTTP response contract.
- `dashboard.read-only`: baseline observation routes do not execute control commands or mutate remote actors.
- `dashboard.sse-loss`: broadcast lag is explicitly represented as a `lagged` event/count, not claimed as successful delivery or replay of skipped frames.
- `dashboard.owner`: disconnected subscribers/listeners/remote adapters release their owned work under the API's supported observation boundary.

Current routes include `/events`, `/api/frames`, `/api/views`, `/api/view/<path>`, `/api/view/<path>/detail?<query>` and `/view/<path>`. Generate query cases against the actual parser: missing/repeated/encoded keys and malformed escapes must not be assigned conventional URL-decoding behavior that the implementation does not define.

### 13.5 Interaction matrix and reduction

Required cases: same-node increasing lifetime plus delayed old frame; two nodes at equal position; quiet/busy channels around retention caps; snapshot byte cap with a mix of large/small frames; live-to-stale threshold just before/at/after; fifty/over-fifty stale streams; valid record then malformed record for the same actor; valid but irrelevant schema; known/missing detail; healthy and lagged SSE subscribers; shutdown with open subscription.

```text
Ingest(node=A, life=1, channel=quiet, value=q)
Ingest(node=A, life=1, channel=busy, enough frames to cross its cap)
Snapshot -> quiet q retained; busy suffix bounded
Ingest(node=A, life=2, current status)
Ingest(node=A, life=1, delayed status)
Snapshot/Detail -> only current lifetime contributes
ConnectSSE(Slow); publish beyond its capacity; drain
Observe(explicit lag, not an assertion of lossless replay)
```

Use `ingest_at`/`snapshot_at` or an equivalent private clock seam; do not sleep through TTLs. The model clock drives only time-dependent projection behavior, not browser state.

Shrink retains the superseding lifetime, cap-crossing prefix, relevant channel/resource, and the lag-producing subscriber. Negative proof inserts a late-life resurrection or false decoded actor into the copied snapshot.

### 13.6 Build map and acceptance

Proposed crate-local `fuzz_ir` modules with private child tests next to time-sensitive views when necessary, and a separate request/SSE adapter target. Reuse actual view implementations; do not create a second HTML page or a mock dashboard as the SUT.

Acceptance requires independent projection expectations, bounded snapshot/retention cases, actual query/HTTP status/body behavior, explicit SSE lag, saved replay/reduction and no accidental `demo-control` enablement. Any claim about the displayed page additionally requires actual browser evidence on the changed surface.

## 14. `switchboard`: local application IRs below fleet E2E

### 14.1 Contract and evidence

Use [protocol](../../../apps/switchboard/src/protocol.rs), [remote shell](../../../apps/switchboard/src/remote_shell.rs), [CLI pumps](../../../apps/switchboard/src/shell_cli.rs), [terminal adapter](../../../apps/switchboard/src/cli_terminal.rs), [name bindings](../../../apps/switchboard/src/names.rs), [local control](../../../apps/switchboard/src/local_control.rs), [bootstrap](../../../apps/switchboard/src/bootstrap.rs), [lifecycle](../../../apps/switchboard/src/lifecycle.rs), [membership composition](../../../apps/switchboard/src/cluster.rs), [telemetry composition](../../../apps/switchboard/src/telemetry.rs), and the production [composition root](../../../apps/switchboard/src/main.rs).

The binary's unit-test configuration currently excludes several composition-root modules and production-only service paths. A passing unit-test target does not prove those paths. Introduce only the smallest testable pure seam needed, or exercise the production binary through the E2E runner; do not substitute a permissive test service for authorization.

### 14.2 Frame and pump language

The real frame vocabulary is `Open`, `OpenTerminal`, `Resize`, `Describe`, `Name`, `Ready`, `Stdin`, `Stdout`, `Stderr`, `Exit`, `Error`, `StdinClosed`, `Ping`, and `ForgetName`.

Current framing uses one tag byte, a big-endian `u32` payload length and type-specific payload. General payload limit is 16 KiB. Selectors/forgotten names are nonempty and at most 256 bytes; name responses allow their documented empty case; error text is at most 4096 bytes; exit is signed 32-bit; terminal dimensions are nonzero big-endian `u16` pairs with further native ConPTY limits enforced by the process adapter.

Operations:

- Encode typed frame; independently inspect tag/length/fields.
- Feed frame bytes in specified fragments; stop after any header/payload prefix; concatenate frames; close transport.
- Begin/poll/drop a parse future only where the owning caller's contract supports cancellation; ordinary `read_frame` is not assumed restartable after partial consumption.
- Preserve one pinned parse across watchdog ticks in startup/output pumps.
- Feed legal/illegal frame orders for startup, pipe input, terminal input and output.
- Begin local/remote input/output pump; withhold reader/writer; send EOF; disconnect; observe byte/status result.
- Use actual child sessions where testing process/pump interaction, not only a byte-duplex fixture.

Required invariants:

- `switchboard.frame-fields`: exact independent tag/length/byte/status interpretation; malformed/truncated frames reject boundedly.
- `switchboard.open-order`: invalid opening frame or wrong target cannot start a shell.
- `switchboard.startup`: `Ready` follows actual successful process startup; startup failure is explicit.
- `switchboard.partial-read`: watchdog ticks do not discard a partially consumed header/payload or duplicate a frame.
- `switchboard.pipe-eof`: stdin closure drains prior input and leaves output pumping until authoritative exit; repeated/late invalid input follows the real protocol error contract.
- `switchboard.terminal-eof`: terminal EOF/disconnect cancels the session rather than inventing a half-close.
- `switchboard.status`: broken stdin does not replace a real nonzero process exit; signal-to-shell-code mapping follows the application adapter.
- `switchboard.stream-separation`: pipe stdout/stderr remain separate; terminal output stays merged; no global pipe ordering assumption.
- `switchboard.final-newline`: redirected final-command completion follows the CLI's existing newline behavior without replaying a command.
- `switchboard.quiet`: watchdog pings/liveness do not turn lack of shell output into a command timeout.

Existing tests such as `partial_startup_and_output_frames_survive_watchdog_ticks`, `broken_stdin_does_not_mask_a_real_nonzero_exit`, and `eof_finishes_unterminated_commands_without_ending_the_output_pump` become seed programs rather than being deleted as redundant.

### 14.3 Names, bootstrap and persistent local state

Model name pins by operator identity and exact friendly name, advertisement candidates separately, and durable versus in-memory state separately.

Operations: create/load private state; persist/reload a valid identity; load valid/invalid bootstrap; remember absent/same/conflicting name; lookup; forget absent/present name; reopen bindings; introduce malformed/foreign-version/foreign-operator state; produce a fixture-owned pre-commit filesystem failure; inspect committed file and in-memory result; restart producer telemetry generation.

Required properties:

- A first-use friendly name needs exactly one reachable candidate; full public ID is independently selectable.
- An existing pin never changes because of discovery, offline status, label change, a substitute key or restart.
- Forget is idempotent, does not revoke the peer and does not modify existing sessions.
- Failed **pre-commit** writes do not create memory-only bindings and do not delete the prior binding on failed forget.
- A post-rename directory-sync error is not equivalent to pre-commit rollback: current code intentionally keeps memory aligned with the committed file. Model commit phase explicitly; an error return alone cannot mean “old state guaranteed.”
- Malformed/foreign name state is an error, not permission to reset trust.
- Identity state with invalid key length is an error; a valid retained key preserves identity. Two daemons sharing one state directory is outside the supported configuration, not a race the model must make safe.
- Bootstrap location is beside the executable, not the process working directory; unknown fields/config errors follow the real parser.
- Telemetry producer generation advances across restart without reusing the prior lifetime/position identity; invalid or exhausted generation is not silently reset.

Filesystem fault scenarios must act on owned filesystem resources or a declared external fault boundary. Never edit production memory to pretend a commit failed. If a post-commit crash/durability boundary cannot be established in the selected environment, mark that obligation unqualified rather than claiming a power-loss guarantee.

The pure name map is not enough to prove first-use resolution or shell routing. Those require the real service/E2E path with execution markers at the selected identity.

### 14.4 Local IPC and terminal language

IPC operations: create safe/unsafe owned endpoint directories; bind; connect; prove live endpoint; close; leave a stale endpoint; rebind; inspect permissions/peer credentials; attempt unsupported/unsafe path; drop listener; observe only the owned socket removed. On Windows, use actual named-pipe/user-security semantics rather than translating Unix file-mode assertions.

Terminal operations: acquire real PTY/native console; establish baseline modes; begin production CLI terminal path; send ordinary bytes, split Unicode/native key events, Ctrl-C, Ctrl-], resize and overload; block the outbound byte writer; disconnect or fail; inspect terminal modes and owned process completion.

Required invariants:

- `switchboard.ipc-ownership`: a live/unowned/unsafe endpoint is not unlinked; stale replacement and drop cleanup only affect the verified owned endpoint.
- `switchboard.same-user`: local control uses the platform's real user boundary; a public discovery name is not local IPC authority.
- `switchboard.disconnect-priority`: Ctrl-] bypasses a full byte queue/backpressured writer.
- `switchboard.input-overflow`: bounded admission overflow yields explicit disconnect/error, never silent input loss. Current console admission bound is sixteen input/resize events.
- `switchboard.ctrl-c`: Ctrl-C is delivered as native terminal input, not mapped to local session cancellation.
- `switchboard.terminal-restore`: normal, error and disconnect paths restore the real local terminal state.
- `switchboard.key-translation`: native Windows key modifiers and split Unicode/VT sequences retain their documented meaning; ordinary input is not re-encoded twice.

A test that invokes only a Rust key-translation function does not prove native console restoration. A pipe-only client does not prove the CLI selected terminal mode: all required standard descriptors must actually be terminals.

### 14.5 Node lifecycle and membership/telemetry composition

Use actual lifecycle actor transitions and engine timers. Operations: start lifecycle owner; observe effect request; return current peer snapshots; notify change; advance retry/telemetry timers; deliver stale/duplicate timer notification; stop with result; drop owner; inspect completion and outstanding effects.

Model at most the contractually relevant effects: observing peer state, attempting joins for configured disconnected/nonjoining peers, retry while absent, telemetry publication, terminal completion and timer cancellation. Do not pin an exact incidental count of coalesced wake notifications.

The membership fanout must apply source generations consistently before updating directory/registry/metadata and the application watch view. The telemetry composition must publish the correct node/operator/lifetime identity and not let an old record establish fresh recovery.

Autonomous rejoin is finally qualified through production E2E: no shell command may be needed to trigger recovery. Shell authorization is likewise a production connection proof: only the pinned operator's authenticated identity may open a member's shell; enrollment, configured peer reachability and names do not grant that authority.

### 14.6 Worked programs and shrink rules

```text
Names:
Load(operator O, empty owned state)
Remember("desk", A); Reopen; Observe(pin=A)
Advertise substitute B with label "desk"
Resolve through real service; Observe(commands still target A or fail if A offline)
Forget("desk"); Observe(existing session to A unaffected)
Next first-use resolve with A and B both matching -> ambiguity, no execution
```

```text
Pump:
Feed startup Ready in fragmented header/payload boundaries
Advance several watchdog ticks while preserving the same pending read
Complete frame; Observe(exactly one startup)
Send stdin; send pipe EOF; withhold local stdin afterward
Drain stdout/stderr and nonzero Exit
Observe(real status without waiting for more stdin)
```

```text
Terminal:
Open production CLI under real PTY/native console
Record terminal modes; establish remote terminal session
Fill local byte path while withholding downstream consumption
Send Ctrl-]
Observe(disconnect, owned-session termination, restored local modes)
```

Reduce names only while preserving equality/collision/pin relationships and the durable commit prefix. Preserve partial-read boundaries and watchdog overlap in parser reductions. Preserve real fullness and the same terminal mode in disconnect reductions. Corrupt a copied history with wrong pinned destination, duplicate Ready or false restored modes for oracle-negative proof.

### 14.7 Build map and acceptance

Proposed test-only application `fuzz_ir` module with `frames`, `names`, `session`, `ipc_terminal` and `lifecycle` sublanguages as needed. Follow existing `engine_test!`/test composition conventions. Pure helper extraction may remove an unnecessary composition-root `cfg(not(test))` barrier, but must not replace the production authentication/dial/startup path.

Acceptance requires local replay/reduction for frames/pumps and durable-name behavior, actual native IPC/terminal observations for those claims, and explicit E2E handoff for authorization, TOFU resolution, recovery and production telemetry. A binary unit test compiled without the production service cannot be advertised as shell-authorization proof.

## 15. Cross-crate responsibility and E2E handoff

Each boundary has an owner for exhaustive component exploration and a separate integration witness:

| Boundary | Component proof owner | Required integration witness | Forbidden shortcut |
|---|---|---|---|
| Runtime ↔ engine | Core state transitions; engine scheduling/non-reentrancy | Real actor and supporting task progress under one engine | Manually tick actors beside production engine and call it engine proof |
| Runtime ↔ transport | Registry/type/route correctness | Typed message reaches intended remote actor through configured sink | Count encoded bytes without checking receiver |
| Driver ↔ distribution | Authenticated source generations; stale consumer rejection | Replacement survives delayed old close in real bridge | Assign generation after unordered arrival |
| Distribution ↔ shell selection | Reachability/metadata; application pin policy | Command marker reaches pinned identity or selection fails | Treat advertised name as authority |
| Process ↔ shell pumps | Native bytes/status/ownership; application frame state | Exact output and real exit through production member path | Ordered actor notifications substituted for output stream |
| Telemetry ↔ driver | Endpoint positions/catalog; QUIC framing/collector ownership | Remote header/event identities and payload preserved | UDP smoke treated as QUIC/reconnect proof |
| Telemetry ↔ dashboard | Catalog/stream lifetime; view projection | Current producer lifetime reaches correct view/detail | Old cached alive record treated as recovery |
| CLI ↔ local IPC | User/endpoint ownership; frame/input state | Actual production CLI connects to disposable operator IPC | Direct service call counted as CLI proof |
| Terminal ↔ process ↔ CLI | Native PTY/ConPTY and input/resize contracts | Ctrl-C, Ctrl-], modes and cleanup observed on production surface | Pipe fixture counted as console/PTY evidence |
| Failure ↔ cleanup | Component owner semantics | Production sessions die within applicable fault boundary while healthy siblings survive | Harness kill counted as product cleanup |

When E2E finds a failure, retain the E2E reproducer, then reduce a second case into the responsible component if possible. The component regression does not replace the integration reproducer when the failure requires composition.

Do not make the E2E tool import unfinished private component fuzzers. Shared semantics and stable artifact conventions are enough. Extract genuinely reused small fixture ownership/evidence utilities only after actual duplication exists.

## 16. Repository layout and execution interfaces

### 16.1 Historical proposed file placement

This table records the original layout proposal. Implemented paths and execution commands are tracked in the ledger; the ownership and grouping rules remain normative. Keep the existing distribution/process layouts unchanged unless their own extension requires a focused refactor.

| Owner | Planned registration | Private implementation grouping |
|---|---|---|
| Core | `tests/fuzz_ir.rs` | `tests/fuzz_ir/` for case/model/runtime/generation/reduction |
| Engine | `crates/engine/tests/fuzz_ir.rs` | Stepped/native profiles plus private ownership tests if needed |
| Transport | `crates/transport/tests/fuzz_ir.rs` | Registry/router/crypto languages |
| Telemetry | `crates/telemetry/tests/fuzz_ir.rs` | Endpoint/retention/ingest/wire models |
| Distribution | Existing `tests/fuzz_ir.rs` | Extend current event/SWIM modules; add admission/wire modules when needed |
| Driver | Test-only child following reconnect-test pattern; optional integration `tests/fuzz_ir.rs` | Shared local case types; real endpoint executor; telemetry wire language |
| Process | Existing `output::fuzz_ir` | Extend current schema/runner/corpus; add native Windows/helper profiles separately |
| Dashboard | Test-only `fuzz_ir` child modules and/or `tests/fuzz_ir.rs` | Projection clocks/private access; HTTP/SSE adapter kept distinct |
| Switchboard | Test-only binary `fuzz_ir` module | Frames, names, sessions, IPC/terminal, lifecycle |

Use ordinary modules, not mandatory one-file-per-concept boilerplate. A small language may fit in one file. Avoid test-only public exports or compatibility re-exports just to normalize file layout.

New serialization/random helpers should use existing dependencies where available. Add only necessary test dependencies where missing. Do not turn test serialization into a new default production capability or introduce another PRNG convention without a reason.

### 16.2 Runner controls

New runners should follow the pilots' environment shape:

```text
<PREFIX>_FUZZ_SEED
<PREFIX>_FUZZ_CASES
<PREFIX>_FUZZ_REPLAY
<PREFIX>_FUZZ_CORPUS_DIR
<PREFIX>_FUZZ_ARTIFACT_DIR
```

Proposed prefixes: `SWACTOR`, `ENGINE`, `TRANSPORT`, `TELEMETRY`, `IROH_DRIVER`, `DASHBOARD`, and `SWITCHBOARD_COMPONENT`. Retain `DISTRIBUTION` and `PROCESS` unchanged. Keep `SWITCHBOARD_COMPONENT` distinct from existing fleet/E2E controls.

Each runner documents whether `CASES` means total programs, per-language programs, or additional generated programs after a stable corpus. Do not silently normalize the two existing pilots' different count semantics.

A profile selector, when needed, chooses declared capabilities and coverage obligations. It must not silently fall back from native terminal to pipes, from Windows to Wine, or from QUIC to an in-memory transport.

The standalone E2E CLI keeps its own plan/run/replay/shrink/cleanup interface specified by the companion plan. There is no requirement to build a new cross-crate component CLI.

### 16.3 Focused acceptance commands

These commands originated as the implementation proposal. Consult the ledger for actual executed results and unsupported lanes; a listed command is not a passing qualification claim:

```sh
cargo test --locked -p swactor --features serde,transport --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-engine --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-transport --test fuzz_ir -- --nocapture
cargo test --locked -p telemetry --test fuzz_ir -- --nocapture
cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture
cargo test --locked -p dashboard --lib fuzz_ir -- --nocapture
cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture
```

If a private-access requirement leads to an integration rather than unit target, record the actual selected command and test path in the owning section/README when delivered. Do not leave commands pointing at a permanently skipped or nonexistent target.

Preserve existing nextest policy: the workspace currently limits concurrency and gives ordinary tests a 180-second final termination boundary; the production fleet has a targeted longer override. A component runner must finish its workload, diagnostics and cleanup before its selected external runner limit. Change only a justified target-specific override; do not loosen all suite timeouts.

Raw timing/thread calls remain governed by the compiler policy. Test-only external-resource watchdog/control waits need exact audited boundary registration in the existing policy where required; engine time handles modeled timers. Do not add a broad package exemption.

The offline E2E tool is not a component/product execution owner. Its audited
exception permits only process ownership and OS supervision threads outside actor
handlers, plus task-capability minting at the four named relay/probe fixture
composition boundaries. Raw task scheduling, arbitrary minting and future
capability categories remain forbidden; exact timing registration still applies.
Compiler-policy contracts exercise both allowed fixtures and forbidden actor,
unrelated-package, scheduling, minting and timing operations.

## 17. Resource profiles, platforms and campaign operation

### 17.1 Bounds to declare

Every profile explicitly bounds instructions, live objects, queued/retained frames, active futures, payload expansion, parse nesting, virtual time, native processes/threads/connections, artifact bytes, oracle alternatives, operation/case/campaign time, shrink attempts and cleanup reserve.

Use the following as **initial design budgets**, not product limits or measured throughput promises:

| Profile | Initial bounded working set | Time/containment policy |
|---|---|---|
| Core deterministic | Up to 8 actors, 4 inboxes, 4 workers, 256 instructions, bounded messages per tick | Explicit tick budget and finite case fuse |
| Engine stepped | Up to 8 tasks/timers and 4 blocking/owned-work objects, 256 instructions | Virtual deadlines; independent native fuse for blocking work |
| Transport deterministic | Up to 8 fixture codec types/tags, 8 routes, 256 instructions, 64 KiB materialized payload budget | Finite in-process steps; isolated decoder worker for hostile allocation headers if applicable |
| Telemetry deterministic | Up to 4 streams, 8 channels per stream, 4 subscribers, 256 instructions, small configurable capacities | Explicit ticks/time; aggregate frame/evidence cap |
| Distribution event/SWIM | Preserve existing pilot limits initially | Explicit stepping/relative time; bounded reductions |
| Process Linux | Preserve validated existing pilot limits initially | Per-operation/case watchdog plus reserved parent cleanup |
| Driver native | 2–3 owned endpoints/principals, at most a few concurrent connections/collectors, short typed programs | Case bounds must fit actual liveness/retry policy; do not compress real 30-second receive-progress obligations into a 2-second test |
| Dashboard projection | Small stream/channel set normally; explicit cap-crossing scenarios for 500-frame and 50-stale boundaries | Virtual activity time; separate HTTP/SSE native fuse |
| Switchboard local | Small frame/name/session set, two simultaneous sessions for isolation, boundary payloads | Engine clocks where possible; real terminal/process watchdog where required |

A cap-crossing seed may have a distinct admitted profile; do not accidentally prohibit a required boundary test with an undersized generic generator cap. Conversely, do not raise every generated case's limits just to accommodate one rare boundary.

Native cleanup budget is reserved and not consumed by workload cancellation. Cleanup must run even after the workload budget expires. Do not launch a case that cannot fit its required proof plus cleanup in the remaining campaign allowance.

### 17.2 Platform matrix

| Lane | Required proof | Explicit non-claim |
|---|---|---|
| Portable deterministic Rust | Core/codec/model/view/endpoint logic under supported build configuration | Does not prove every target or native schedule |
| Native Linux | Real engine, QUIC, IPC, child/PTY, pidfd and ownership behavior | No arbitrary escaped-grandchild containment after daemon death |
| Native Windows pipes | Real process handles, Job ownership, named pipes, argv/env/cwd and status | Not native console/ConPTY proof |
| Native Windows console/ConPTY | Actual console input/modes, resize/Ctrl-C, ConPTY and Job teardown | Not qualified by cross-compilation or redirected pipe clients |
| Linux-host Wine | Explicit patched image/runtime capability evidence | Supplementary; not interchangeable with native Windows |
| Browser | Actual displayed dashboard behavior on isolated server | Rust snapshot/API tests alone do not prove it |
| Loom | Bounded selected synchronization state space | Not whole-runtime OS/network schedule exploration |

Other Unix systems require their own capability assessment. Linux `/proc`, pidfds, terminal-session cleanup and PDEATHSIG must not be described as generic Unix guarantees.

### 17.3 Routine execution policy

- **Change gate:** targeted fixed regression corpus plus a small deterministic generated set for the changed owner; native scenarios only where the change touches that surface.
- **Scheduled component campaign:** rotating recorded seeds, larger bounded programs/interaction obligations and saved failure evidence; keep worker/process concurrency within fixture limits.
- **Native platform campaign:** dedicated declared Linux/Windows/Wine capabilities; no accidental shared user identities or public relay reliance.
- **E2E campaign:** run the companion tool's declared fresh-state/retained-state profiles against frozen production binaries.
- **Diagnosis:** separate replay/shrink budget and exact original artifacts. Reproduction statistics remain visible for native races.

Do not make a long soak a prerequisite for every local edit. Do not use a short smoke pass to claim retained-state or platform completeness. No paid/public infrastructure is needed for this component buildout.

## 18. Implementation order, ownership and acceptance gates

### 18.1 Work packages

| Package | Deliverable | Depends on | Exit evidence |
|---|---|---|---|
| A. Preserve pilots and record baseline | Existing distribution/process commands, schemas and bounds; clear coverage manifests/gaps | Valid workspace manifests after concurrent changes | Replays preserved; no regression in selected existing paths |
| B. Core runtime IR | Runtime/inbox/admin/multiworker languages | None beyond core tests | Independent message/lifecycle model, deterministic replay and negative/reduction proof |
| C. Engine IR | Stepped task/time plus native ownership/progress | Existing stepping/native engine, not completion of core fuzzer | Time/capability/weak-owner/join cases; native gate proof |
| D. Transport IR | Registry/codec/router/signature programs | Existing runtime test fixture, not new universal harness | Atomic rejection, exact fixture codecs, route/receiver lifetime and replay |
| E. Telemetry IR | Extend ledger into endpoint/retention/ingest/wire languages | Existing telemetry API | Snapshot/live distinction, pressure/isolation, retention, duplicate/identity and reduction |
| F. Distribution completion | Admission, route-use, selected metadata/wire/scheduling extensions | Existing pilot; transport APIs | Source revisions and downstream consistency under reused state |
| G. Driver IR | Real no-default-feature endpoint/carrier/telemetry programs | Existing engine, transport, telemetry fixtures | Auth/generation/reconnect/cancel and real receipt evidence |
| H. Process completion | Selected Linux gaps; explicit Windows/native helper lanes | Existing pilot/engine capabilities | Actual native ownership, bytes/status and platform-specific ledgers |
| I. Dashboard IR | Projection plus HTTP/SSE | Existing telemetry types and clock seams | Independent view model, caps/lifetimes/query/lag; browser proof only for visual claims |
| J. Switchboard local IR | Frame/pump/name/IPC/terminal/lifecycle languages | Existing component APIs, not all fuzzers completed | Real application-level boundaries with exact limits and durable-state semantics |
| K. Composition qualification | E2E handoff and regression promotion | Companion E2E runner and production binary | Full CLI/IPC/network/member/shell path, fresh recovery and platform evidence |

B/C/D/E can proceed independently after their local contracts are pinned. F/H extend the existing pilots. G/I/J may build adapters against existing product APIs while the lower-level fuzzers are being implemented; they must not wait for a shared fuzz framework. K must not replace unfinished component evidence with a fleet smoke test.

Each work package owns its crate-local test files. A single integration owner handles shared Cargo/README/policy changes. Do not overwrite concurrent E2E or repository-hash migration work.

### 18.2 Per-language acceptance checklist

A language is complete only when all applicable items have evidence:

- Exact supported API slice, platform/features and exclusions documented.
- Stable typed input schema and resource/ownership validator.
- Actual SUT executor; no fake state-transition replacement.
- Independent model covering success, rejection, no-op, pending and terminal states.
- Stable meaningful corpus derived from existing properties.
- State-aware generation reusing resources and reaching specified interactions.
- Required barriers actually observed; no coverage credited from labels alone.
- Bounded malformed-input path where the component parses untrusted bytes.
- Case/operation/evidence/oracle-search limits and cleanup ownership enforced.
- Saved replay independent of generator and environment-specific IDs.
- Semantic failure identity, original evidence and cleanup outcome retained.
- Dependency-preserving structural and data reduction with final replay evidence.
- Oracle-negative test on a corrupted copy of a real history.
- Wrong-failure and missing-prerequisite reductions rejected.
- A real smoke scenario for each new execution surface; actual runtime for native/visual claims.
- Existing targeted contract tests preserved or updated only for a deliberate approved contract change.
- Runnable commands, prerequisites and actual coverage status documented.

### 18.3 Concrete oracle qualification map

| Owner | Corrupt copied evidence | Required failure identity | Must preserve while shrinking |
|---|---|---|---|
| Core | Duplicate handler/reply or wrong destination | Delivery accounting/destination | Spawn, send token and receiving inbox |
| Engine | Timer completes early or owned-work completion disappears | Timer boundary/owned completion | Timer creation/deadline or actual job admission/gate |
| Transport | Route receipt names old transport after rebind | Route selection | Original route, replacement and send |
| Telemetry | Rejected submit gains position; duplicate overwrites original | Position/first-insert | Full queue/rejection or original ingest |
| Distribution | Old close removes replacement; notice removed | Terminal-generation/consumer notice | Source events, generation inequality and delivery |
| Driver | Old carrier evicts current connection | Generation/carrier binding | Real replacement and captured old event |
| Process | Duplicate terminal or wrong successful output byte | Lifecycle/output bytes | Native spawn, output/terminal observation, relevant readiness |
| Dashboard | Old lifetime appears in current snapshot | Lifetime/projection | New-life ingestion before late old-life frame |
| Switchboard | Command routed to substitute; partial frame counted twice | Pin identity/partial-read | Durable pin/substitute or pinned read/watchdog boundary |

These checks qualify the oracle/reducer, not the product's tolerance of injected lies. Production remains unchanged during them.

## 19. Open decisions resolved by this specification

- **Scope:** nine baseline runtime crates; optional/Myelin/tool packages are explicitly outside the runtime map.
- **Framework:** crate-local code and shared semantics; no universal crate/service prerequisite.
- **Primary generation:** typed state-aware programs with reused IDs; existing property generators are inputs, not a replacement for saved programs.
- **Ordering:** model only contractually ordered streams/queues; never add actor FIFO.
- **Replay:** materialized programs, fresh fixture bindings, recorded native observation order, no claim of OS schedule replay.
- **Shrinking:** stable semantic signature plus dependency closure; never “any failure.”
- **State:** fresh component fixtures by default; retained application histories belong to the E2E plan unless a component explicitly models persistence/reopen.
- **Platforms:** Linux first, Windows/Wine/browser separately qualified; no silent fallback.
- **Security boundary:** test authenticated identity, authorization, names and relay trust separately; use only fixture-owned resources.
- **Evidence:** incomplete setup/observations/cleanup are not passes; original artifacts survive diagnosis.
- **Verification effort:** targeted component scenarios and contract checks; broad suites/soaks are explicit profiles, not automatic work after every edit.

Remaining implementation choices are local engineering details: module splits, concrete case counts, exact bounded generator weights, and minimal private observation seams. Any choice that changes observable product guarantees, drops a required interaction, weakens cleanup or narrows a platform claim requires an explicit specification change rather than a silent implementation shortcut.
