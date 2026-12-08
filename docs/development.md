# Runtime and development

[Project overview](../README.md) · [Switchboard guide](../apps/switchboard/README.md) · [Myelin guide](../apps/myelin/README.md)

## The underlying programming model

An actor is a Rust struct implementing `ActorInterface`. Its state transitions
are serialized; messages are ordinary `Clone + Send + Sync` values. Actor
addresses are independent of their current host. Network delivery requires a
registered codec and an installed transport; location transparency does not
promise ordered or exactly-once delivery.

```rust
use swactor::actor::{ActorInterface, Ctx};
use swactor::runtime::{RuntimeConfig, RuntimeParts, SingleThreadRuntime};

struct Counter { count: u64 }

impl ActorInterface for Counter {
    type Incoming = ();
    type Response = ();
    fn handle(&mut self, _ctx: &Ctx, _: Self::Incoming) {
        self.count += 1;
    }
}

fn main() -> Result<(), swactor::Error> {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let address = runtime.spawn(Counter { count: 0 })?;
    runtime.send_to(address, ())?;
    for _ in 0..3 { host.tick(); }
    Ok(())
}
```

Native applications hand `RuntimeParts` to the engine. WASM hosts can step the
runtime explicitly; see [ping-pong](../examples/ping-pong). Naming, death
monitoring and process groups are available through the standard extension.
Ordered process output and bulk data use explicit streams rather than assuming
actor-mailbox ordering.

| Layer | Entry point |
| --- | --- |
| Actors, addressing, scheduling | [`src/`](../src) |
| Native and stepped execution | [Engine contract](../crates/engine/ENGINE_SPEC.md) |
| Identity, codecs, cluster membership and routing | [`transport`](../crates/transport), [`distribution`](../crates/distribution) |
| QUIC, NAT traversal and relays | [Iroh driver contract](../crates/iroh-driver/IROH_DRIVER_SPEC.md) |
| Managed OS processes | [Process contract](../crates/process/SWACTOR_MANAGED_PROCESS_SPEC.md) |
| Shared-memory and network data streams | [`data-plane`](../crates/data-plane) |
| Observation and presentation | [Telemetry contract](../crates/telemetry/TELEMETRY_SPEC.md), [dashboard](../crates/dashboard/README.md) |
| Language bindings | [`bindings`](../crates/bindings) |

## Repository history

The current checkout uses Git's SHA-256 object format. The [archived SHA-1
repository](https://example.invalid/code/zacheryasc/swactor-archive) retains earlier
history and PR discussions. Converted heads are under `refs/archive/`; fetch
those explicitly only when needed:

```sh
git fetch origin '+refs/archive/*:refs/archive/*'
```

## Developing

Requires the pinned nightly toolchain (`rust-toolchain.toml`):

```sh
cargo check              # native default members
cargo lint              # compiler-enforced architecture and timeout policy
cargo xtask test          # see `cargo xtask --help`
```

`cargo lint` runs the actor-policy compiler and Clippy separately over the
host workspace, including all targets and features. Policy changes invalidate
the affected workspace compilations; no clean build is necessary.

To review one package's task submissions, blocking work, actor timers, and
approved timing exceptions, request compiler notes with source locations:

```sh
MYELIN_ACTOR_LINT_TRACE=audit:switchboard cargo check -p switchboard --all-features
```

Review who *decides*, not just who schedules. An I/O adapter can perform a
bounded operation and report its outcome; an actor owns the next lifecycle
transition. Register external deadlines at concrete operations, not around
arbitrary futures. Normal actor sends and transitions need no registry entry.

### CI gate and pre-push hook

There is no hosted runner. The gate is a command that records what it ran:

```sh
cargo xtask ci            # format check + lint + sanity test gate
cargo xtask ci --heavy    # full fuzz counts and full fleet campaign deadline
cargo xtask ci --install-hook
```

The default test gate runs one generated program per fuzz language and caps the
production fleet/seeded-chaos campaign at 300 seconds with two generated cases.
`--heavy` uses the normal fuzz counts and the full campaign deadline.

A successful run on a clean tree writes `target/ci/<commit>.json`. The
`--install-hook` command installs `tools/ci/pre-push`, which refuses to push a
commit without a stamp recording `clean: true` and `ok: true`; it does not run
tests itself. `cargo xtask ci --allow-dirty` records a stamp for a dirty tree
but the hook rejects it, so it is only useful for inspecting gate behavior.
Stamps are local artifacts under `target/`; re-run the gate after any change
and re-commit before pushing.

The language bindings (`crates/bindings/*`) build on demand with `-p` or
`--workspace` using a supported language toolchain; normal native iteration
uses the workspace `default-members`.

Dependency refreshes must retain compatibility with that pinned nightly. After
`cargo update`, keep `generator` at `0.8.9` with
`cargo update -p generator --precise 0.8.9`: `0.8.12` uses standard-library APIs
that are still unstable on the pinned compiler. The iroh client, base, and relay
packages are locked together at `1.4.1`.

The WASM runtime uses the stepping engine with a browser-compatible monotonic
clock; its dependency graph does not enable native OS randomness. Build fresh
Node bindings and run their behavioral suite with:

```sh
rustup target add wasm32-unknown-unknown
wasm-pack build crates/bindings/wasm-runtime --target nodejs --out-name wasm --dev -- --locked
node crates/bindings/wasm-runtime/test.mjs
```

The raw crypto module is a separate workspace with its own lockfile:

```sh
cargo build --manifest-path crates/bindings/wasm-crypto/Cargo.toml \
  --target wasm32-unknown-unknown --release --locked
```

It has no Rust test suite; building it alone does not verify signing behavior.

### Component behavior fuzz IRs

Crate-local, test-only harnesses generate typed programs over reused resource
IDs, execute the real components, and check independently modeled behavior:

- `crates/distribution/tests/fuzz_ir`: event-mode claims, membership revisions, routes,
  callbacks, names/tombstones and metadata, a separate classic SWIM model, a real
  `TransportMembershipActor` admission language, and codec wire/malformed inputs.
  Event programs use two nodes and causal stepping barriers and now prove actual
  application route use after binding; SWIM uses four nodes and relative clocks,
  with periodic/dead sweeps parked and Lifeguard disabled.
- `crates/process/src/fuzz_ir`: Linux native actor/stream sessions, pending and abandoned
  I/O, EOF, backpressure, stop/cancel/owner teardown, environment/cwd/descriptors,
  private PTYs, pre-startup cancellation and terminal spawn failure. It requires
  `/proc`, pidfds and short Unix socket paths. Fixtures run in isolated test
  workers; this is not Windows runtime coverage or a Linux hard-crash
  grandchild-containment claim.
- `tests/fuzz_ir`: `swactor` runtime/lifecycle, inbox/ask/admin and multiworker
  programs. Stable seeds cover send-before-start, send/stop races, panic plus
  sibling progress, watch exit and watcher destruction, child spawn plus parent
  decision, ask cancellation with a late reply, suspend/accumulate/resume,
  state replacement with queued messages, cross-worker traffic under delayed
  worker progress, and repeated name/group registration and removal. Every
  documented `core.*` invariant is completed by the stable corpus.
- `crates/engine/tests/fuzz_ir`: stepped tasks and virtual time, actor and
  interval timers, weak-lifetime/ownership snapshots, joinable and owned
  blocking work, completion, a real Tokio progress companion, and a
  deterministic discarding substrate for queued-work cancellation. The native
  companion holds blocking and owned-I/O work behind gates while actor and
  supporting-task progress, shutdown, and post-drop joins are observed.
- `apps/switchboard-files/src/fuzz_ir`: durable host claim/revoke state, the
  real share directories and upload publication, record/body framing, a real
  loopback host endpoint and phone client, and the Android UI/service contract
  model. The default campaign is seconds; the exchange lane uses no relay.
- `crates/data-plane/tests/fuzz_ir.rs`: Linux ring ownership under fail-fast
  opens, FIFO leases, fragmentation, cancellation, release and shutdown.
  Both lanes run all 243 five-step one-ring histories and fixed mixed-size
  regressions. Sanity adds one generated history; heavy/direct runs add 128
  by default. Set `DATA_PLANE_FUZZ_SEED` (decimal) to repeat a campaign and
  `DATA_PLANE_FUZZ_CASES` (1–1024) to change its size. Proptest shrinks failures.
- `crates/transport/tests/fuzz_ir`: symmetric/partial codec registration,
  independent wire encodings, malformed decode, route replacement and receiver
  loss, local-runtime bypass, and Ed25519 known-answer/signature-binding checks.
- `crates/telemetry/tests/fuzz_ir`: catalog/mux positions, subscription/retention,
  ingest/store identity and gaps, and wire/record malformed inputs. See
  `crates/telemetry/tests/fuzz_ir/README.md`.
- `crates/dashboard/src/fuzz_ir`: live-explorer and fleet projections, the
  Myelin provisioning/event/log fold, and the real HTTP/SSE router. A separate
  example starts a real listener for browser-rendered evidence. See
  `crates/dashboard/README.md`.
- `crates/iroh-driver/src/fuzz_ir`: real no-default-feature endpoint/peer
  lifecycle, actor carrier, telemetry wire/native QUIC streams and deterministic
  advertisement masking. Native collector reconnect remains with the crate's
  dedicated telemetry-transport tests, not this bounded IR.
- `apps/switchboard/src/fuzz_ir`: frames/partial reads, durable names/bootstrap/
  identity/generation, real pipe and terminal sessions, owned local IPC and
  lifecycle effects. Production authorization, TOFU routing, recovery and
  telemetry composition remain E2E handoffs.

```sh
cargo test --locked -p distribution --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-process --lib output::fuzz_ir -- --nocapture --test-threads=1
cargo test --locked -p swactor --features serde,transport --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-engine --test fuzz_ir -- --nocapture
cargo test --locked -p data-plane --test fuzz_ir
cargo test --locked -p swactor-transport --test fuzz_ir -- --nocapture
cargo test --locked -p telemetry --test fuzz_ir -- --nocapture
cargo test --locked -p dashboard --lib fuzz_ir -- --nocapture
cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture
cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture
cargo test --locked -p switchboard --test fleet production_fleet_and_seeded_chaos -- --nocapture
```

Use `DISTRIBUTION_FUZZ_SEED`, `PROCESS_FUZZ_SEED`, `SWACTOR_FUZZ_SEED`,
`ENGINE_FUZZ_SEED`, `TRANSPORT_FUZZ_SEED`, `TELEMETRY_FUZZ_SEED`,
`DASHBOARD_FUZZ_SEED`, `IROH_DRIVER_FUZZ_SEED` and
`SWITCHBOARD_COMPONENT_FUZZ_SEED` for decimal generation seeds.
`DISTRIBUTION_FUZZ_CASES` defaults to eight programs per language (maximum 256);
`TELEMETRY_FUZZ_CASES` defaults to six programs per language (maximum 128);
`DASHBOARD_FUZZ_CASES` defaults to four programs per language (maximum 64);
`IROH_DRIVER_FUZZ_CASES` and `SWITCHBOARD_COMPONENT_FUZZ_CASES` mean additional
programs per language after their stable corpora (maximum 64 and 16).
`PROCESS_FUZZ_CASES` defaults to four additional generated programs after its
stable corpus (maximum 64). `SWACTOR_FUZZ_CASES` and `TRANSPORT_FUZZ_CASES`
default to eight additional programs per language after their stable corpora
(maximum 64); `ENGINE_FUZZ_CASES` defaults to eight stepped programs after its
stable scenarios. These are short behavioral campaigns, not claims of exhaustive
crate coverage.

`SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED=1` additionally requires every
selected local program to complete. Optional unsupported programs are counted
separately; an unsupported materialized replay is always non-success, not a
product failure or a candidate for product-failure reduction.

The core, engine and transport runners record a `coverage.json` ledger when
`*_FUZZ_CORPUS_DIR` is set, with `planned`, `reached`, `completed`, `failed`,
`unsupported` and `not_reached` invariant and interaction obligations. Their
campaign fails when a required invariant or core interaction is not completed by
the stable corpus. Replay mode reports the obligations covered by that single
program, not a full campaign ledger. A failing case also writes the partial
ledger before retaining the original program, evidence and a reduced candidate.
Those corpus and failure directories also retain schema-2 `run-manifest.json`:
package, campaign profile, all effective owning-package features, and compiled
`build` metadata (verbose rustc identity, target/host triples, Cargo profile,
optimization/debug settings and encoded rustflags). `launch_rustup_toolchain`
is only the optional launch environment, never the identity of the compiler.
Materialized cases remain schema 1 and replay independently of manifest changes.
The other crate-local runners report required coverage on stderr and retain
program/observation or original/minimal evidence without claiming the same
manifest schema.

Set the corresponding `*_FUZZ_CORPUS_DIR` to retain successful input programs.
Distribution prints a unique run subdirectory containing `*-case.json` and
observations; process writes `case-*.json` into the selected directory;
telemetry/dashboard print their fresh run subdirectories.
Replay the stored program, not merely its seed:

```sh
DISTRIBUTION_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p distribution --test fuzz_ir programs -- --exact --nocapture
PROCESS_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-process --lib output::fuzz_ir::managed_session_programs -- --exact --nocapture
SWACTOR_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor --features serde,transport --test fuzz_ir programs -- --exact --nocapture
ENGINE_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-engine --test fuzz_ir programs -- --exact --nocapture
TRANSPORT_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-transport --test fuzz_ir programs -- --exact --nocapture
TELEMETRY_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p telemetry --test fuzz_ir programs -- --exact --nocapture
DASHBOARD_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p dashboard --lib fuzz_ir::programs -- --exact --nocapture
IROH_DRIVER_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir::programs -- --exact --nocapture
SWITCHBOARD_COMPONENT_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p switchboard --bin switchboard fuzz_ir::programs -- --exact --nocapture
```

Failures retain the original program, observed evidence and a reduced candidate;
`DISTRIBUTION_FUZZ_ARTIFACT_DIR`, `PROCESS_FUZZ_ARTIFACT_DIR`,
`SWACTOR_FUZZ_ARTIFACT_DIR`, `ENGINE_FUZZ_ARTIFACT_DIR`,
`TRANSPORT_FUZZ_ARTIFACT_DIR`, `TELEMETRY_FUZZ_ARTIFACT_DIR`,
`DASHBOARD_FUZZ_ARTIFACT_DIR`, `IROH_DRIVER_FUZZ_ARTIFACT_DIR` and
`SWITCHBOARD_COMPONENT_FUZZ_ARTIFACT_DIR` override their temporary artifact roots.
Reduction validates prerequisites and preserves the violated invariant,
including readiness/backpressure conditions. Native replay preserves
the controlled partial order, not OS scheduling. Oracle-negative regressions
damage recorded histories only; they never replace or fault-inject the product.

### Myelin protocol qualification

The fuzz-harness CLI plans and executes native Rust protocol qualification:

```sh
cargo run -p myelin-e2e-fuzz -- --plan-campaign campaign.json \
  --artifacts target/campaign-plan --deadline-secs 600
cargo run -p myelin-e2e-fuzz -- --run-campaign launch.json \
  --artifacts target/campaign-run --deadline-secs 7200
```

`campaign.json` is the bounded `CampaignConfig`. `launch.json` binds the
generated plan to one provider, runtime image, fixture policy, and per-case
deadline. The runner rejects provider or image identities that differ from the
plan. It owns readiness, regression and generated cases, restart recovery,
deployment-fault verification, exact destructive-survivor phases, durable
progress evidence, and teardown.

`--prepare-artifacts` stages the native workload without Python bindings.
Python conformance is a separate gate using a binding-enabled image/payload
(`--prepare-python-artifacts`):

```sh
cargo run -p myelin-e2e-fuzz -- --run-python-conformance binding-launch.json \
  --artifacts target/binding-conformance --deadline-secs 7200
```

This compares a selected corpus against native Rust and checks Python-only
behavior. Binding results cannot grant or revoke formal protocol qualification.
Plans and artifacts from the previous mixed execution schema must be regenerated.

Myelin owns orchestrator/node behavior and operational provider implementations.
The harness uses `myelin-fixture-orchestrator` to inject static SSH, mock, and
paid-admission fixture policy into the same application. It also owns deployment
fault barriers, direct telemetry subscriptions, replay cursors, JSONL archives,
and baseline-relative cleanup checks; none requires a production-only debug
endpoint or frame-log option. Dashboard subscriptions belong to `crates/dashboard`.
`Dockerfile.e2e` installs the native workload; `Dockerfile.e2e-python` adds the
Python conformance launcher and binding wheel.

The framework also provides ordered accumulated-state diagnosis, typed
protocol-owner evidence, digest-addressed crash-recoverable journals, causal
timing, verified deployment reuse, bounded fixture census, baseline-relative
quiescence, resource-bounded case-wave planning, and validated per-execution
event cursors. Reduced developer coverage remains explicitly non-acceptance
evidence and cannot satisfy the formal ledger or case-count contract.
Historical `--smoke-only` and `--failure-cases` commands remain unsupported,
and historical campaign results are not current acceptance evidence.

