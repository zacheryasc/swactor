# Switchboard component fuzz coverage ledger

Status: implementation evidence for the component IRs. Commands below were run
on Linux x86-64. This ledger is not a claim about Windows-native console,
production relay/TLS policy, or exhaustive scheduler exploration.

## Commands

| Crate | Command | Notes |
|---|---|---|
| `distribution` | `cargo test --locked -p distribution --test fuzz_ir -- --nocapture` | event, admission, classic SWIM, wire |
| `swactor-process` | `cargo test --locked -p swactor-process --lib fuzz_ir -- --nocapture` | isolated native worker; Linux |
| `telemetry` | `cargo test --locked -p telemetry --test fuzz_ir -- --nocapture` | catalog, subscription, ingest, wire |
| `dashboard` | `cargo test --locked -p dashboard --lib fuzz_ir -- --nocapture` | explorer, fleet, provisioning, HTTP/SSE |
| `iroh-driver` | `cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture` | real endpoints/QUIC where the lane supports it |
| `switchboard` | `cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture` | frames, names, IPC/terminal, lifecycle |
| E2E | `cargo test --locked -p switchboard --test fleet production_fleet_and_seeded_chaos -- --nocapture` | production CLI/daemon path |

Controls follow the `<PREFIX>_FUZZ_{SEED,CASES,REPLAY,CORPUS_DIR,ARTIFACT_DIR}`
shape. `CASES` is per-language for distribution/telemetry/dashboard, additional
generated programs after the stable corpus for process, and additional programs
for driver/switchboard. Replay consumes a materialized JSON case and never
regenerates it from the seed.

## Reconciliation evidence (2026-11-18)

The [reconciliation handoff](../../drafts/SWITCHBOARD_FUZZ_RECONCILIATION.md)
tracks the findings and their acceptance criteria. Historical campaign results
below do not replace the focused results recorded here.

| Verification | Observed result | Evidence |
|---|---|---|
| Core default; engine; transport manifest targets | 6 tests each; 30 / 13 / 27 programs | `/tmp/f07-reconcile/{core-default,engine-default,transport-default}.log` |
| Core `--no-default-features --features std,serde,transport,no_random,tracing` | 6 tests; 30 programs | `/tmp/f07-reconcile/core-alternate.log` |
| Same compiled core/engine/transport binary with unset/changed `RUSTUP_TOOLCHAIN` | All six materialized replays passed; compiler/build fields and executable hashes unchanged | `/tmp/f07-reconcile/launch-identity-results.json` |
| Process `output::fuzz_ir`, serial | 8 tests passed, including real gated-stop completion and causal reduction | `/tmp/process-f03-tests.log` |
| Driver, no default features | 10 tests / 34 programs passed; empty/irrelevant obligations rejected and alternate final replay not reproduced | `/tmp/sbr-driver-tests.log` |
| Compiler-policy contracts | 2 tests passed, including allowed offline fixture operations and forbidden actors/unrelated packages/scheduling/minting/timing | `/tmp/sbr-final-policy.log` |
| Switchboard local, required support | 10 tests passed; 53 attempted / 53 completed / 0 unsupported | `/tmp/sbr-final-local.log` |
| E2E harness contracts | 34 tests passed, including retained prefixes, bounded recovery, capture failures and frozen-input identity | `/tmp/sbr-e2e-lib-tests.log` |
| Final Wine teardown/capture contracts | 4 tests passed; timed-out removal requires absence proof, failed/foreign/still-present observations cannot pass, and workload/capture/cleanup outcomes stay separate | `/tmp/sbr-final-wine-tests.log` |
| Live large-plan run | 2,146,048-byte saved plan passed; largest journal record 3,018 bytes; clean cleanup | `/tmp/sbr-large-envelope` |
| Exact-build mismatch | Rejected as `Setup/replay-build (frozen-input)` before journal/workload creation | `/tmp/sbr-exact-build-rejection` |
| Windows GNU preparation | Both release executables built with the policy wrapper enabled; combined debug build failed upstream PE export-ordinal limit | `/tmp/sbr-windows-release-build.log`, `/tmp/sbr-windows-build.log` |
| Non-Linux Unix test compilation | `cargo check --locked -p switchboard --bin switchboard --tests --target x86_64-unknown-freebsd` passed; no FreeBSD runtime claim | `/tmp/sbr-final-freebsd.log` |
| Linux retained fixture | Two-case soak, full saved replay and dependent case-2 selection passed; all retained obligations complete; clean cleanup | `/tmp/sbr-linux-{soak,full-replay,selected-replay}` |
| Linux independent replay-profile cases | Both startup-only cases passed with distinct per-fixture identities and clean cleanup | `/tmp/sbr-linux-fresh` |
| Windows component unsupported reporting, Wine 10/Xvfb | Actual saved replay: 1 attempted / 0 completed / 1 unsupported; required-support campaign: 22 / 21 / 1. Both exited 101 as required, not success | `/tmp/sbr-unsupported-xvfb.log`, `/tmp/sbr-required-xvfb.log` |
| Earlier full Linux regression | **Incomplete**: fixed case hit its 420-second bound at `DuplicateNames`; 11/17 fixed actions completed; generated cases not reached | `/tmp/sbr-fleet.log`, `/tmp/switchboard-e2e-19912-1795054784622342661` |
| Isolated full Linux regression | **Passed**: 17/17 fixed actions, 12/12 generated cases (32 steps each), all 13 coverage labels; clean cleanup; identical saved plan and limits | `/tmp/sbr-fleet-isolated.log`, `/tmp/switchboard-e2e-11517-1795057473882526306` |
| Initial Wine attempt | Member startup predicate deadline, then Docker API/cleanup timeouts; later ownership-validated cleanup completed without errors | `/tmp/sbr-wine-soak`, `/tmp/sbr-wine-cleanup-final.log` |
| Earlier Wine retained soak after Docker recovery | Both cases passed with the same held session and clean cleanup | `/tmp/sbr-wine-v2-soak` |
| Earlier Wine full/selected saved replay | Both case histories completed, including the producer prefix; final helper exit 1 made both runs **non-success** | `/tmp/sbr-wine-v2-{full,selected}` |
| Earlier Wine independent startup cases | Both startup obligations completed; final helper exit 1 made the run **non-success** | `/tmp/sbr-wine-v2-fresh` |
| Earlier Wine final-mismatch probe | **Not reached**: member startup deadline at case 1 / step 2; no live final-chunk assertion credit | `/tmp/sbr-wine-v2-mismatch` |
| Final Wine retained soak | **Failed**: member startup deadline; Docker cleanup timed out and remains incomplete | `/tmp/sbr-wine-complete-soak` |
| Final Wine full replay | **Failed setup**: Docker network creation timed out; cleanup also timed out | `/tmp/sbr-wine-complete-full` |
| Final Wine selected replay | **Cancelled** after Docker stopped responding; journal and ownership records retained, no terminal outcome | `/tmp/sbr-wine-complete-selected` |
| Final Wine independent-startup / final-byte scenarios | **Not run**: batch stopped before these scenarios; explicitly accepted qualification gap | No success or final-byte credit |

Core/engine/transport manifests are schema 2; saved programs remain schema 1.
`build` records compile-time verbose rustc identity, target/host, Cargo profile,
optimization/debug settings and encoded rustflags. `launch_rustup_toolchain`
is a separate nullable launch fact. The observed compiler was
`rustc 1.95.0-nightly (efc9e1b50 2026-02-06)`, LLVM 22.1.0, targeting
`x86_64-unknown-linux-gnu`. Default core features were
`default,getrandom,serde,std,transport`; the alternate reported
`no_random,serde,std,tracing,transport`. All four feature lists matched Cargo's
compiler-artifact metadata.

The Windows component test executable used for the reporting proof was
`473bc4abfb58b36a3e08ddee905b2d8799c0749df1cfbbf0e346834bb1a5ba37`.
The initial host-Wine attempts could not initialize without a display; the
successful run used an isolated Xvfb display and private prefix. This proves
runner accounting on an unsupported Windows capability, not native console,
Job/ConPTY, or the patched Docker/Wine E2E fixture.

## Distribution

Languages: `event` (real directory/registry/metadata actors, callbacks, route
acks, frame delivery), `admission` (real `TransportMembershipActor`), `swim`
(classic SWIM with controlled time), `wire` (real codecs).

| Invariant | Evidence |
|---|---|
| `distribution.source-revision` | event source-event capture; admission generation ordering |
| `distribution.terminal-generation` | event old-close/supersession; admission delayed old `Disconnected` |
| `distribution.consumer-consistency` | event per-observer directory/registry/metadata snapshots |
| `distribution.signed-claim` | event tampered generation/host claims; wire signed payload round trip |
| `distribution.route-ready` | event ack-after-binding check |
| `distribution.stale-ack` | event wrong peer/actor/generation/attempt ACKs |
| `distribution.callback-lifetime` | event watch/completion counters after drop |
| `distribution.unbind` | event dead generation and replacement route snapshots |
| `distribution.name-tombstone` | event tombstone plus reconnect/restore cases |
| `distribution.metadata` | event relay/name update scoping and dead-peer hiding |
| `distribution.distribution` | SWIM delivery/loss/duplicate sequences; event explicit frames |
| route use (extension) | `event.route_use` sends a typed application envelope through the real `RouteViewTransport` and checks the host/destination |
| admission (extension) | `distribution.admission` discovery/pending/send-failure/transport-connected model |
| wire boundary (extension) | `distribution.wire` known round trips, truncation/trailing/wrong-tag/invalid JSON/local-only rejection |

Known gaps: generated event programs still use a single reused service name and
one relay per node; multi-name/metadata breadth and allowed-history scheduling
beyond the causal stepping lane are not complete. Classic SWIM periodic/dead
sweeps and Lifeguard remain separate profiles.

## Process

Languages: managed-session native worker on Linux. Seed corpus includes pipe/
terminal/actor modes, resources/descriptors, gated input/output saturation,
cancel/stop policy, abandoned futures, isolation, terminal resize, missing
executable, and pre-startup cancellation.

| Invariant | Evidence |
|---|---|
| `process.admission` | missing-executable seeds require terminal `SpawnFailed`, never `Started` |
| `process.input-limit` | generated `MAX_WRITE`/`MAX_WRITE+1` writes |
| `process.input-order` | close/drain/late-write seeds and admitted-history checks |
| `process.abandoned-future` | polled/unpolled write and close drops |
| `process.receive-cancel` | abandoned receive followed by a new receive |
| `process.ordered-output` | stream stdout/stderr exact bytes and terminal end |
| `process.actor-history` | actor byte conservation, unordered mailbox |
| `process.output-bound` | measured queue-full at 64 chunks/4096 bytes |
| `process.no-truncated-success` | completion checks full admitted histories |
| `process.cancel-independence` | blocked-A/healthy-B; cancellation with retained handles |
| `process.stop-policy` | repeated stop and no-escalation seeds |
| `process.real-status` | fixture/platform exit status or permitted signal |
| `process.isolation` | healthy session `Alive` while another is gated/cancelled |
| `process.native-facts` | child reports argv/env/cwd/descriptors/terminal size |
| `process.ownership` | pidfd identity exit plus joined blocking work |

Existing `public_api_stage2` and `lifecycle` tests cover telemetry mirror
admission/duplicate-label behavior; the fuzz IR keeps mirroring disabled. Native
Windows pipe/ConPTY and descendant/process-group profiles are not run on this
Linux host and remain explicit unsupported lanes. Linux direct-child
containment is not a hard-crash grandchild guarantee.

Completion admission and reduction now retain the termination obligation
(cancel, first stop policy, owner teardown or fixture exit/EOF release), the
session and completion role. A live gated child without such a cause is not a
same-failure candidate. `minimal-result.json` is the independent final replay;
`shrink.json` preserves original/final semantic signatures and reproduction,
separately from the original case/failure/observations.

## Telemetry

See `crates/telemetry/tests/fuzz_ir/README.md` for the full 13-invariant map and
the four language descriptions. The runner retains original/minimal cases and
corrupted-history oracle-negative regressions.

## Dashboard

See `crates/dashboard/README.md` for the explorer/fleet/http/provisioning
language map and the 11-invariant mapping. The provisioning profile covers
synthetic Myelin pre-join cards, phase/log routing, joins, terminal removal and
late-log suppression. A real-listener browser smoke is
`crates/dashboard/examples/fuzz_browser_smoke.rs`; observed Chromium evidence:
fleet page title/nav, `0 provisioning · 1 live · 0 stale`, node `browser-node`
life 7, label `browser-smoke`, `1 actors`.

## Driver

`cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture`
passes 10 tests / 34 programs in the reconciliation run above. Languages cover real endpoint/peer lifecycle
(admission, generations, stale eviction, restart/replacement, shutdown), real
actor carrier traffic (carrier binding, failed admission, fresh work after
dial exhaustion), deterministic postcard/varint event records including
malformed/trailing/compressed cases, native `DSQR` pull and `DSQ2`
header/event streams over real QUIC, and deterministic advertisement masking.
Each language has a corrupted-history oracle-negative test. Native collector
reconnect/cancellation is exercised by the crate's dedicated
`tests/telemetry_transport.rs` target
(`pull_collector_cancellation_interrupts_inflight_io`,
`pull_replays_startup_and_disconnect_frames_without_duplicates`, both green),
not by this bounded IR's throwaway-stream programs. Relay-only real joins and custom
relay TLS policy are not claimed.

Each saved required obligation must be possible at admission and observed in
successful checks before completion credit. Requested/reached/completed coverage
is retained with observations; reductions cannot discard a required check.
`minimal-replay.json` contains the actual final outcome and matches reproduction
only against the original invariant/class/causal role, never merely `is_err()`.

## Switchboard local

`cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture`
completed all 53 programs. The reconciliation checks above cover all 10 tests
across the focused run and corrected reducer test. Languages cover independent frame fields and
partial reads, pipe/terminal session pumps with real children and status,
durable name pins/commit phases/identity/bootstrap/generation, owned IPC
permissions/stale replacement/input overflow, and lifecycle actor/engine-timer
effects. Frames and names have corrupted-history oracle-negative reductions.
Native console mode acquisition/restoration, the 16-event console admission
bound, same-user foreign-UID IPC credentials, and Windows ConPTY are unsupported
in this unit target. Production E2E remains the owner of shell authorization,
TOFU/pin selection under real services, autonomous recovery and production
telemetry identity.

Malformed-tail checks retain the independently decoded prefix as well as the
terminal parse error. Reducers keep that prefix-plus-damage prerequisite.
Pipe fixtures poll the bounded feeder with both pumps and join process ownership;
246-, 247- and 4096-byte inputs crossed the 256-byte duplex boundary. EOF before
Ready is an error; Ready followed by EOF without status is also an error;
Ready/Exit and remote startup errors retain their distinct outcomes.
Unsupported replay is non-success, never a product failure to shrink. Optional
campaigns report attempted/completed/unsupported separately;
`SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED=1` requires every selected case.

### Native exec extension

The Switchboard frame and session languages now include direct exec. The frame
model independently encodes/decodes executable and argument boundaries, rejects
malformed/count/length/NUL/trailing-data cases, and retains bounded generation,
replay and reduction. Session programs drive the real `Service::request` and
client input pump: literal/empty/Unicode arguments, binary stdin without newline
completion, separate output streams, selected exit status, spawn failure and
Linux owned-process/descendant cancellation. Corrupted-history tests exercise
the exec oracles. Generator version is 2; saved version-1-schema cases still replay.

Verification on Linux:

```sh
SWITCHBOARD_COMPONENT_FUZZ_SEED=20261119 \
SWITCHBOARD_COMPONENT_FUZZ_CASES=16 \
SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED=1 \
SWITCHBOARD_COMPONENT_FUZZ_CORPUS_DIR=/tmp/switchboard-exec-ir-corpus \
  cargo test --locked -p switchboard --bin switchboard -- --nocapture
```

Observed: 44 tests passed; 167/167 behavioral programs completed with no
unsupported cases. Saved cases and observations:
`/tmp/switchboard-exec-ir-corpus/switchboard-component-491-1795112127362261071`.

An isolated native CLI smoke run also passed 25 checks using disposable operator
and member identities and a private loopback relay. It exercised literal argv,
binary EOF at frame boundaries and 1,048,577 bytes, stdout/stderr and nonzero/signal
status, missing executable, ID/name selection, malformed CLI/oversized requests,
upload/download, three concurrent copies, exec invoked under a real PTY while
retaining remote pipes, cancellation with a retained pidfd, subsequent recovery,
and unchanged legacy piped connect. The throwaway runner and script were removed;
permanent exec regressions remain in the frame/session IRs and CLI/protocol tests.

Live VPS deployment subsequently exposed a fast-exit race absent from the
loopback smoke: QUIC `STOP_SENDING` on stdin could win over the already-sent
stdout/Exit and turn success into a transport-write error. The operator now
recognizes that input-half closure while continuing to drain authoritative output
and observe local cancellation. Connection-loss and other write errors still
fail. A deterministic real-QUIC stopped-input regression passed with the complete
12-test `remote_shell::tests` target.


## E2E composition

Historical Linux production campaigns passed with clean reported cleanup
(`/tmp/sbe-soak-run`, `/tmp/sbe-replay-fixed`).
`/tmp/sbe-replay-fixed` completes all 13 coverage labels: startup, recovery,
authority, names, pipes, session-state, backpressure, terminal,
failure-isolation, no-replay, invalid-ingress, ownership and concurrency. A
Wine pipe lane campaign passed both saved cases after a fixture-image correction
(`/tmp/sbe-wine-fixed`, `/tmp/sbe-wine-full2`), but Wine is supplementary
evidence, not native Windows console/ConPTY qualification. The default Linux
regression initially exposed a real client bug: a broken stdin pipe replaced the
remote shell's exit 76 with client exit 1. `shell_cli::forward_input` now treats
BrokenPipe like the daemon-side input pump (receive owns the real exit); a
single-case replay `/tmp/sbe-case3-fix` completed all five required labels and
cleanup in 12.9 s. The final default regression
`/tmp/switchboard-e2e-6651-1795051712746153033` passed all 13 cases and all 13
coverage labels with clean reported cleanup in 468 s. E2E artifacts retain
frozen build hashes, plan, journal, per-case coverage and raw lane logs.

The earlier reconciliation Linux run exhausted its case bound on binary
`7481e0b3b4f65af9378d698495375de48681e30a73d1612de2a93f46b2ea43cc`.
Fixed action 12 (`DuplicateNames`) started at 417.248 s and failed at 421.138 s.
Cleanup completed; the remaining fixed obligations and generated cases were
not completed in that run.

The isolated full acceptance run
`/tmp/switchboard-e2e-11517-1795057473882526306` passed in 482.30 s:
17/17 fixed actions (215.409 s), 12/12 generated cases with 32 steps each,
and all 13 coverage labels. Cleanup reported no errors or killed leftovers.
The materialized plan exactly matches the earlier failed run:
SHA-256 `46280baf7de5e0d98fe9e6626111af9493759806a877daa8bb07c8d7fa1ff276`,
with unchanged campaign/case/operation/cleanup limits of 900/420/45/20 seconds.
Frozen production binary:
`e7ffc1ee8ae0c111a70c9b65e897647d0971f5e8aa59d22b47778f39bc1bc422`.
No native fixture code, workload, negative case, oracle or durability boundary
was changed to obtain the pass. Earlier 11.763 s and 7.063 s gaps between
completion and the next intent fall in durable evidence updates, not product
waits. Environmental storage/build contention is the inferred cause, not a
controlled same-binary result: the isolated command rebuilt the executable.

The initial Wine attempt retained its original
`Deadline/wine-action-deadline` (case 1 / step 2), raw startup output, and separate
network/evidence/cleanup failures. Docker container inspect and logs also timed
out. After Docker became responsive, ownership-validated cleanup completed:
two Docker resources removed, no errors (`/tmp/sbr-wine-cleanup-final.log`).
No global Docker reset/prune or unrelated resource deletion was used.

The subsequent Wine two-case retained soak `/tmp/sbr-wine-v2-soak` passed with
clean cleanup. Full and selected-case saved replays preserved the held session
and completed both cases, but each helper then exited 1
(`Product/powershell-workload`). The two independent startup-only cases also
completed their startup obligations before helper exit 1. These are **not
overall passes**: case-complete records do not erase final failures.

The earlier final-mismatch probe stopped at member startup (case 1 / step 2),
before the assertion. Its final-chunk qualification is therefore not completed;
the deterministic file-backed capture and secondary-error regressions are the
available evidence for that path. Those five earlier Wine outcomes report complete
parent cleanup with no errors; this does **not** describe the final attempts below.
Native Windows remains **not run**.

These Wine attempts used Linux executable
`7481e0b3b4f65af9378d698495375de48681e30a73d1612de2a93f46b2ea43cc`,
Windows executable
`7bb023e47fe1b267d8075d110db3dd24b2cba60347b893ce4b1fc7918849e88b`,
and image
`sha256:f46e7da723cd4cc7c98eb90175c16bba4ef012b6892c7efe811f2f9eb8582fa4`.
Full and selected saved replays recorded `cross_build=false`.

The final helper separates workload status, helper exit status, capture errors
and cleanup results. Graceful container/volume teardown shares the saved operation
deadline; the independent supervisor retains its separate cleanup reserve.
Timed-out removal requests require a subsequent successful absence observation,
and failed listings cannot become empty sets. Four focused regression tests
passed (`/tmp/sbr-final-wine-tests.log`); final live qualification did not pass.

In the final batch, `/tmp/sbr-wine-complete-soak` failed with
`Deadline/wine-action-deadline` at case 1 / step 2 and incomplete cleanup.
`/tmp/sbr-wine-complete-full` failed with `Setup/docker-command` while creating
its network; Docker also timed out listing resources for cleanup. The selected
replay was cancelled to stop accumulating resources. Its journal and ownership
records remain, but there is no terminal outcome or cleanup-success report.
The independent-startup and final-byte scenarios did not start.

These final attempts froze Linux executable
`095bee8ccc425234e18d804bb9a5056f2058a29577f01d5dc3a34e44687a8830`,
the same Windows executable and image identified above. They used runner
`a1f7eb3c730542942e0a3abf9c72728776de139cc7afaab3c1100351d1cb07fc`.
Do not substitute the earlier Linux campaign or earlier Wine case-complete records
for qualification of these final attempts.

The user explicitly accepted closing reconciliation with final Docker/Wine E2E
qualification **incomplete** and cleanup **incomplete**. Owned Docker resources
may remain. Preserve these private ownership roots until Docker is restored and
ownership-validated cleanup reports success; do not delete the roots first:

```sh
runner=target/debug/switchboard-e2e-fuzz
$runner cleanup --ownership /tmp/sbe-150718e954db8f526df3
$runner cleanup --ownership /tmp/sbe-3c5f18e9550da2393a6e
$runner cleanup --ownership /tmp/sbe-47dc18e95533b85f1529
```

No Docker restart, global prune or unrelated resource deletion was performed.
Failure evidence and the original non-success outcomes remain intact.

All recorded local child and supervisor PIDs were absent at handoff. This does
not establish Docker cleanup; the ownership roots remain intentionally retained.

### Retained stress disposition

The sanitized corpus under `tools/switchboard-e2e-fuzz/corpus` retains both
independent failing cases, original executable identities/outcomes, the
pre-transport-fix candidate outcomes and current verified outcomes. No operation,
payload, oracle or resource budget changed between preserved input and replay.

| Case | Original observation | Before transport fix | Current replay |
|---|---|---|---|
| `large-stream` | expected exit 48, got 1; binary stderr | passed | passed, all case obligations complete, clean cleanup (`/tmp/sbr-large-fixed`) |
| `one-byte-input` | `stdin-delivery` broken pipe, case 2 / step 30 | reproduced; peer reported `too many gaps in stream buffer` | passed, all case obligations complete, clean cleanup (`/tmp/sbr-one-byte-fixed`) |

`Cargo.toml`/`Cargo.lock` pin upstream noq's contiguous-buffer compaction fix
at `3ff2822f9e6ef327501f75cd6bc0f7d0f3e9b76a`
([upstream #866](https://github.com/n0-computer/noq/pull/866)).
This is a transport correction, not a larger cap or generator-only workaround.
The routine regression bounds do not substitute for these saved stress replays.
Their replay notes explicitly mark candidate verification as cross-build.

| Executable snapshot | SHA-256 |
|---|---|
| Original stress production binary | `b5776bcbcaf62d9ec7306840b3b4abdf2dde6bac298695cf145194355e041bc8` |
| Before-transport-fix Linux candidate | `93fe0225f68c6e477c55f053842ccdc0c063c78989689b4bd6e4f63cb6e44252` |
| Corrected Linux stress candidate | `370762930e4438130b26e10a4bed15d12a0e8e39becfdcaf604e3f115eed6e2b` |
| Corrected Linux stress runner | `68168d35bbc9c4deb7a7addd53593f7d8dc93b1a93fd856d6188415d7e393822` |
| Windows GNU release production binary | `7bb023e47fe1b267d8075d110db3dd24b2cba60347b893ce4b1fc7918849e88b` |
| Windows GNU release runner | `e244aca4531422fc742a8c7e40f82eb084c563b759c239d515ece3388440fceb` |
| Final Wine qualification Linux input | `095bee8ccc425234e18d804bb9a5056f2058a29577f01d5dc3a34e44687a8830` |
| Final Wine qualification runner | `a1f7eb3c730542942e0a3abf9c72728776de139cc7afaab3c1100351d1cb07fc` |

## Declared bounds (initial profiles)

| Language | Bounds |
|---|---|
| distribution event | 2 nodes, 2 actor symbols, 1 reused service name, 320 instructions, 16 callbacks, multiset egress |
| distribution admission | 3 peers, 128 instructions, 8-step scheduler slices, generations <= 64 |
| distribution SWIM | 4 nodes, 256 steps, bounded relative time, frozen periodic/dead sweeps, Lifeguard disabled |
| distribution wire | 128 instructions, 4 KiB per materialized payload, 8 peers, bounded piggyback |
| process Linux | 4 sessions, 512 steps, 2 MiB aggregate declared payload, 2.5 s operation, 12 s case wall, 24 shrink attempts / 15 s |
| telemetry | 4 streams, 8 channels, 4 subscribers, 256 instructions, explicit capacities and aggregate frame caps |
| dashboard projection | normal small stream/channel sets plus explicit 500-frame, 256 KiB, 8 s and 50-stale boundary seeds |
| dashboard HTTP/SSE | bounded actions/frames, real listener/SSE native fuse, explicit lag count |
| driver native | 2-3 principals/endpoints, bounded connections/collectors, real liveness/retry durations |
| switchboard local | small frame/name/session sets, two sessions for isolation, bounded terminal events and engine timers |

## Platform status

| Lane | Evidence on this host | Non-claim |
|---|---|---|
| Portable deterministic | distribution event/admission/wire, telemetry, dashboard projections/HTTP, driver wire/advertisement | Does not prove a target or native schedule |
| Native Linux | component/native stress and retained-history passes; recorded isolated E2E campaign passed all 13 cases and coverage labels | No arbitrary escaped-grandchild containment after daemon death; evidence is tied to its recorded executable |
| Native Windows pipes/console | not run; policy-enabled release cross-build exists; user explicitly accepted closing reconciliation with this lane unqualified | Native F01/F02/F13/Q02 acceptance remains not run; Wine, cross-compilation and pipe clients do not qualify it |
| Wine | Historical patched-Wine pipe campaigns and Wine 10/Xvfb component reporting proof; final Docker/Wine E2E qualification and cleanup incomplete, explicitly accepted by the user | Final F02/F13/F14 runtime gates remain unqualified; not native Windows console/ConPTY proof |
| Non-Linux Unix | FreeBSD application and test-target type checking passed | No native execution claim; Linux terminal EOF remains explicitly unsupported |
| Browser | Chromium fleet page: title/nav, totals, node identity/label, actor count | Not every interactive DOM/SSE/browser behavior |
| Loom | existing bounded synchronization tests, separate target | Not whole-runtime OS/network schedule exploration |

## Oracle-negative map (§18.3)

| Owner | Corrupted copied history | Required failure identity | Preserved during reduction |
|---|---|---|---|
| Distribution | stale close removes replacement; rejected submit gains position; duplicate overwrites store | `event.published_routes` / `distribution.admission` / `distribution.wire` | source events, generation inequality, original ingest |
| Driver | stale carrier evicts replacement; wrong carrier identity; malformed post-cancel/telemetry history | `driver.generation` / `driver.carrier-binding` / `driver.telemetry-frame` | replacement connection, carrier facts, frame producer |
| Process | duplicate terminal event or changed completed byte | `Lifecycle` / `OutputBytes` | native spawn, admitted bytes, completion barrier |
| Dashboard | late old lifetime appears current; false decoded actor; lagged SSE treated as delivery | `dashboard.lifetime` / `dashboard.projection` / `dashboard.sse-loss` | new-life ingestion, snapshot/detail boundary, subscriber |
| Switchboard | duplicated partial frame; substituted pinned destination | `switchboard.partial-read` / `switchboard.name-pin` | fragmented read, pin identity and durable state |
| Telemetry | rejected submit gains position; duplicate overwrites original; corrupted envelope | `telemetry.position` / `telemetry.first-insert` / `telemetry.wire` | full queue/rejection or original ingest |
