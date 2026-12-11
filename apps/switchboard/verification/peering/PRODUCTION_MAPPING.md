# Production Mapping — Lean Events to Service Paths

Status: companion to `CONTRACT.md` §7 and `ORACLE.md`. This file is normative
for the conformance seam: every `Spec.Event` and every production operation must
name the shared Rust method it drives. Unmapped events are not allowed; a
declared abstraction is allowed only with its trust boundary written down.

Scope: `G1a` (production-seam conformance). This is not a mechanized
refinement proof (`G1b`, Track E).

## 1. Shared objects

| Object | Production path | Conformance path |
|---|---|---|
| `Access` | node-local ACL store loaded in `main` | same store, loaded by the adapter |
| `Authority::Lifecycle` | `Arc<Authority>` owned by `main` and every service | same type, driven by `tests/peering/support.rs` |
| lifecycle trace | `Access::authority_trace`, opt-in | captured and replayed by `peering_trace` |
| production connection seam | `Authority::authorize_connection` | same |
| production stream/session seam | `Authority::begin_stream` / `begin_session` and leases | same |

Gateway rule: no service constructs an `Access::ConnectionAuthorization`
directly. Each accept path calls `Authority::authorize_connection` and spawns
the returned `AuthorizedConnection`, which retires its lifecycle slot when the
transport or the ACL watcher closes.

## 2. Condition/limit events

| Lean event | Production call site | Shared Rust method | Lean event emitted by adapter | State touched | Exactness |
|---|---|---|---|---|---|
| `connect` | `remote_shell::Service::run` accept (`gate=None`); `telemetry_access::serve` (`gate=telemetry`); `machine::Server::run` (`gate=machine`) | `Authority::authorize_connection` → `Lifecycle::open_connection` / `connect` | `connect SLOT PEER GATE` | `conns` | exact |
| `disconnect` | `AuthorizedConnection::spawn` closure (transport close or watcher revocation); `Lifecycle::close_peer` via revoke/drop | `Authority::disconnect` | `disconnect SLOT` | `conns`, open streams of the peer | exact |
| `openStream` | `remote_shell::Service::request`: shell/exec/terminal request, copy request | `Authority::begin_stream` → `Lifecycle::open_stream` | `open` / `denyOpen` | `streams` | exact |
| `startStream` | same request, immediately before dispatch/effect | `StreamLease::start` → `Authority::start_stream` | `start` / `denyStart` | `streams` | exact; real second ACL check |
| `effectStream` | before `spawn_process_stream` / `spawn_terminal_stream`, before `file_copy::serve` | `StreamLease::effect` → `Authority::effect_stream` | `effect` / `denyEffect` | none (gate only) | exact |
| `startSession` | `remote_shell::Service::request` after target check for open/exec/terminal | `Authority::begin_session` → `Lifecycle::start_session` | `startSession` / `denyStartSession` | `sessions` | exact |
| `effectSession` | immediately before shell/exec dispatch | `SessionLease::effect` | `effectSession` / `denyEffectSession` | none | exact |
| `controlSession` | no production caller yet (`SessionLease::control` exists) | `Authority::control_session` | `controlSession` / `denyControlSession` | none | declared unused; the model gate is exercised by the oracle |
| `cancelSession` | `SessionLease::drop` at request end/error | `Authority::cancel_session` | `cancelSession` | `sessions` | exact |
| `releaseSession` | none | `Authority::release_session` | `releaseSession` | `sessions` | **declared exclusion**: production has no sealed/drained closing handshake; sessions end by cancellation |
| `aclChange` | `Authority::grant`; central `Access::subscribe` task in `main`; revoke/drop close the peer directly | `Authority::acl_change` | emitted implicitly by `grant`; explicit `aclChange` case is adapter-only | `conns`, streams | exact for `grant`/`revoke`/`drop`; the model has no standalone ACL-refresh service event |
| revoke/drop closure | `Authority::revoke` / `drop_peer` → `Lifecycle::close_peer`; watcher closes transport | `Authority::revoke`, `Authority::drop_peer` | `revoke`/`drop` | `conns`, open streams | exact |
| `restart` | process restart constructs a fresh `Authority::new` from the ACL directory | `Authority::new` (composition root) | `restart` | ACL reload; lifecycle cleared | exact at the composition root; in-process `Authority::restart` exists for the adapter |
| `loadCorrupt` | corrupt ACL documents make `Access::load` return an error before any service starts | `Access::load` | `loadCorrupt` | none (production refuses startup) | **declared abstraction**: the model continues from an empty ACL; production fails closed at startup |

## 3. Hint events

| Lean event | Production source | Shared Rust method | Exactness |
|---|---|---|---|
| `gossip` | `distribution::peer_record_actor` gossip batch | `PeerRecordStore::merge` (actor-owned store) | exact at the store API; actor scheduling/budgets are outside |
| `snapshot` | membership snapshot merge | `PeerRecordStore::merge` | exact at the store API |
| `announce` | peer-map announce | `PeerRecordStore::merge` | exact at the store API; `revision = 0` rejected by `PeerRecord::verify` |
| `resign` | self-record re-sign | `PeerRecord::signed` + merge | exact |
| `tick` | none in production | `Authority::tick` (adapter only) | **declared observation**: the model's gossip counter is adapter state; production rate limiting lives in `PeerRecordActor` |
| `nameRemember` / `nameForget` | local control name commands | `NameBindings::{remember,forget}` | exact |
| `describe` | `Frame::Describe`, admission-only | `Authority::describe` / `Access::is_admitted` | exact; never a capability |

## 4. Declared abstractions

These are the only places where a production operation has no one-to-one Lean
event. Each has a dedicated test and a written boundary; none is a silent
omission.

1. **Stream completion (`cancelStream`).** Production cancels a stream at
   request end. `Spec` reaches `cancelled` only through `disconnect`,
   `revoke`, `drop`, or `aclChange`; there is no `cancelStream` constructor.
   Completion is liveness cleanup, not authorization, and is not traced. The
   authorization evidence is the `open → start → effect` sequence.
2. **Telemetry frames on the reusable shell transport.** `Frame::Echo` /
   `Frame::Sample` are checked against `telemetry` per frame. The model has no
   telemetry stream capability (`Cap.streamCap` is shell/copy only); telemetry
   is a connection gate. The dedicated `TELEMETRY_ALPN` path is mapped exactly
   as `connect gate=telemetry`. The frame-level re-check is covered by the
   shell gate tests and the telemetry connection trace.
3. **`SessionId` pre-negotiation.** The frame is a permission probe before the
   request type is known. It checks `stream_allowed(shell)` but opens no stream;
   the real stream/session starts after the request is classified.
4. **Standalone `aclChange`.** Production has no service operation that only
   refreshes the ACL; refreshes are consequences of `grant`/`revoke`/`drop` or
   external `Access` mutations observed by the central subscription. The
   adapter still exposes `aclChange` because `Spec` does; the production trace
   renders it as the `aclChange` consequence of the preceding mutation.
5. **Auxiliary echo/sample probes.** `Observability::serve_auxiliary` serves
   measurement frames on already-established non-shell/telemetry connections.
   It re-checks `telemetry` per connection (`auxiliary_allowed`) but allocates
   no stream/session slot and performs no file or process effect. It is a
   measurement probe, not a shell/copy/telemetry capability stream; the
   dedicated telemetry service is the lifecycle-tracked path. Gated by
   `auxiliary_probe_requires_telemetry_not_admission_alone`.

## 5. Decision D1 — stream open/start split

Production keeps two phases:

- `open`: request receipt authorizes the exact capability, target, and admission.
- `start`: immediately before dispatch, the same shared predicate is re-checked.

This is a real re-check, not a synthesized second event: an ACL change between
receipt and dispatch denies the dispatch (`StreamLease::start` returns false),
which is the security property the model's `startStream` encodes. No adapter
event is fabricated.

## 6. Trace gate

`tests/peering_trace.rs` drives the production `Authority`, records every
lifecycle transition, renders the shared case language, runs
`ReplayMain.lean`, and replays the commands through a fresh production
`Authority` with full canonical-state comparison after every command. The gate
is `runtime.trace.mismatches = 0` and `runtime.lifecycle_mismatches = 0`
(`coverage/trace-report.json`).

What the trace does not prove: service scheduling, OS I/O, key custody, and the
actor/store internals listed above. Those are declared boundaries in
`CONTRACT.md`.
