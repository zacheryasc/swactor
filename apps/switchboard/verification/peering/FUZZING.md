# Fuzz lanes

Three complementary lanes; none replaces the Lean model checking.

## Deterministic histories (PR gate)

- `fuzz.sh`: Lean `Fuzz.lean` → generated `.cases` → `Replay.lean` (model) and
  `peering_generated` (production-backed stores and shared gate predicates;
  the connection/stream/session table is the conformance `Authority`).
- `check.sh` / `check-bfs.sh`: Lean proofs and bounded closure.
- `cargo test -p switchboard --test peering_oracle`: committed oracle cases.
- `cargo nextest run -p switchboard`: binary tests include the component
  languages and the default mutation budget.

## Coverage limits

- The general generator has one branch per `Spec.Event` constructor (24/24).
  `Fuzz.lean` prepends a directed case that drives every constructor, and
  `oracle-metrics.sh --check` gates both the 24 generator branches and the
  24 constructor kinds actually present in the retained Rust corpus.
- Retention keeps a case when it adds an action, a state signature, or a
  `(command, resulting-state)` transition. Every retained candidate is then
  minimized (`minimizeCandidate`) against its final state and every retained
  expectation: command units are dropped only when replay still satisfies all
  observations. `shrink.sh` regenerates the Lean trace for each candidate it
  tests.
- The mutation lane checks panic/non-panic invariants, not model-oracle
  mismatches. A surviving authority mutant is not a finding in this lane.
- `shrink.sh CASE_FILE` delta-debugs a failing case against the shared Lean
  replay, regenerating the trace for every candidate and writing the minimal
  case under `cases/regressions/`; `shrink.sh --self-test` proves the reducer on
  an injected adapter fault. The nightly gate requires the self-test report.
- `oracle-metrics.sh --check` enforces the target/ratchet rows and reports the
  pending/nightly-only rows; see `COVERAGE.md`. The retained-constructor row
  reads the generated corpus, so run `fuzz.sh` first (as `ci.sh` does).

## Mutation and splice (PR default, nightly long)

`src/fuzz_ir/mutation.rs` mutates saved programs at two levels:

- typed ACL and signed-record histories (`access::Case`, `records::Case`);
- JSON-level mutation and splice of every `SavedCase` (delete/duplicate/swap/
  truncate operations, boundary numbers, dictionary strings, byte-array edits,
  and prefix/suffix splices of two cases of the same language).

A mutation is a finding only when execution panics (or the language's oracle
reports a non-panic invariant). Mutations that realize histories the language
rejects are counted and dropped: the generator owns oracle expectations.

Controls:

- `SWITCHBOARD_COMPONENT_FUZZ_MUTATIONS` (default 64, max 65536)
- `SWITCHBOARD_COMPONENT_FUZZ_MUTATION_SEED`
- `SWITCHBOARD_COMPONENT_FUZZ_MUTATION_KINDS` (e.g. `frames,names,lifecycle,ipc`)
- `SWITCHBOARD_PEERING_MUTATIONS` (typed ACL/record mutations, default 64)

Nightly runs 10k generic mutants over the cheap languages and 2k typed
ACL/record mutants; `mutation-campaign` in the nightly workflow.

## Critical-function mutation score (nightly)

`mutants.sh` is a separate gate from the panic-only mutation lane. It runs
`cargo-mutants` over the authority decision functions and fails on any
surviving mutant:

| Target | Functions |
|---|---|
| `records` | `PeerRecord::verify`, `wins_over`, `PeerRecordStore::{merge,insert_local}` |
| `access` | `State::{allows,is_admitted,authorized_for}`, `Access::{grant,revoke,drop_peer}` |
| `authority` | shared connection/stream/session/effect/control gates, production `Lifecycle` transitions, and `revocation_decision` |

The scoped campaign reported 50 killed, 0 survived, and 0 timeouts before the
production `Lifecycle` methods were added to the filter; the nightly job
re-establishes the score for the wider target. The script writes
`coverage/mutation-report.json` with killed, survived, and timeout counts.
`oracle-metrics.sh --nightly --only mutation.kill_score` requires a 100% score. An empty or interrupted report is a failure, not a
zero-survivor pass. `MUTANTS_TARGET` selects one target for local iteration;
the nightly job runs all three.

## libFuzzer parser lane (nightly)

`apps/switchboard/fuzz` is a cargo-fuzz workspace (not a root-workspace member)
over four byte parsers:

| Target | Production source |
|---|---|
| `acl_document` | `Access::fuzz_document` → decode, validate, re-encode |
| `admin_request` | `src/admin.rs` JSON `handle` and CLI `parse_args` |
| `peer_record` | `PeerRecord` decode, verify, double merge, encode |
| `frame` | `protocol::read_frame` → `write_frame` → `read_frame` |

`admin` and `protocol` are binary modules, so the fuzz crate includes them by
path (`fuzz/src/lib.rs`); the source is the production file, not a copy.

Run locally:

```bash
apps/switchboard/verification/peering/fuzz-libfuzzer.sh            # all targets, 60 s each
apps/switchboard/verification/peering/fuzz-libfuzzer.sh peer_record
PEERING_LIBFUZZER_SECONDS=600 apps/switchboard/verification/peering/fuzz-libfuzzer.sh
```

Committing a crash:

```bash
apps/switchboard/verification/peering/fuzz-promote.sh <target> <artifact>
```

The script copies the hash-named input into
`verification/peering/cases/libfuzzer/<target>/` and replays it once. The
committed directory is a seed corpus for every later run and is replayed by
the nightly job. Requires a nightly toolchain with `llvm-tools-preview` and
`rust-src` (cargo-fuzz defaults to `--build-std`).

## Concurrency lane

`cargo test -p switchboard --bin switchboard concurrency_` covers:

- 4 threads granting 16 peers through one `Access`: exact revision, no lost
  grants, and a durable reload;
- a reader checking snapshot revision monotonicity, grant/block disjointness,
  and `allows` agreement under 50 rounds of concurrent mutations;
- the revocation watcher closing a live iroh connection on capability revoke,
  on partial revoke, and on admission drop.

`loom` is not used: production state is `tokio::sync::watch` plus `std::sync`
locks; substituting either would require a parallel implementation. Repeating
real-thread interleavings is the native evidence; the model check remains the
exhaustive argument.
