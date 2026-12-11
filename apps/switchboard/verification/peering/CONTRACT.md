# Peering Authority Contract

Status: implementation evidence for `distributed-peering`. This contract is the
normative interface between the Lean model, the finite checker, and the Rust
implementation.

Evidence scope: this is model-oracle conformance, not a mechanized refinement
proof. See §7 for the current oracle surface and its trust boundary.

## 1. Scope

In scope:

- Node-local ACL load, validation, grant, revoke, drop, durable commit, restart.
- Admission, dial set, and transport allow-list refresh.
- Per-stream shell/copy authorization; per-connection telemetry/machine
  authorization plus a revocation watcher.
- Revocation, cancellation, no-replay, and in-flight completion.
- Signed record validation, merge, dissemination bounds, cache, and self-resign.
- Names/status as non-authoritative hints.
- The existing session and file-copy models as separate gates.

Out of scope (assumptions or non-claims):

- Ed25519, QUIC, TLS, key custody, and a same-OS-user attacker.
- Kernel containment and OS process cleanup.
- Proof of filesystem durability or power-loss behavior; the model treats each
  staged file as complete. Native failpoint tests exercise the staged-rename
  protocol and restart after a simulated power loss (`access::tests`).
- OS scheduling, wall-clock deadlines, and network liveness.
- Remote ACL administration, delegation, group ACLs, key rotation, and mixed
  version fleets.

Network model: peers are authenticated by the QUIC key. The adversary may drop,
reorder, duplicate, replay, and flood frames and records, but cannot forge
signatures. Local IPC is the only ACL writer; the local OS user is trusted.

## 2. Authority rule

For a local ACL `a`, peer `p`, and capability `c`:

```
allows(a, p, c) := p ∉ a.blocked ∧ p ∈ a.peers ∧ c ∈ a.caps p
admitted(a, p)  := p ≠ a.node ∧ p ∉ a.blocked ∧ (p ∈ a.peers ∨ p ∈ a.seeds)
```

Admission permits transport and `Describe` only. A seed has no capabilities.
Only `grant` clears `blocked`; every other transition preserves it. The local
node cannot be a peer, a blocked key, or a seed after load.

## 3. Enforcement points

| Surface | Check point | Evidence |
|---|---|---|
| shell / exec | stream request and dispatch: target equals receiving node and `shell` allowed; session start additionally requires `shell`, not another capability | `Authority.startStream`, `Authority.startSession`, `Invariants.start_stream_evidence` |
| copy | stream dispatch before any file work: target and `copy` allowed | `Copy.admit`, `Copy.denied_no_file_effect` |
| telemetry | connection accept: `telemetry` allowed; watcher closes | `Guarantees.conn_gate`, Rust gate tests |
| machine | connection accept: `machine` allowed; watcher closes | `Guarantees.conn_gate`, Rust gate tests |
| `Describe` | admission only | `Admission.admission_not_capability` |
| records / names / labels | never authority | `Event.isHint` frame lemmas |

Telemetry and machine use the connection gate; this is the accepted wording of
`AUTH-CONNGATE` and spec `AUTH-8`. Revocation closes the whole connection, a
safe over-approximation of per-session cancellation; active effects may finish.

## 4. Durable commit

A local mutation stages a complete candidate, writes and syncs it, renames it,
then syncs the directory. The model exposes three outcomes:

- `success`: memory and disk both become the candidate; admission refreshes.
- `failBeforeRename`: memory and disk are unchanged.
- `failAfterRename`: memory is unchanged; disk holds the new complete ACL.
  Restart loads the old or the new complete ACL, never a partial file.

Corrupt, foreign-node, version-mismatched, unknown-field, unknown-capability,
over-bound, or self-blocking ACLs refuse startup. A missing file is the empty
ACL.

Native tests cover the realization: an injected failure before rename leaves
memory and disk unchanged, an injected directory-sync failure after rename
leaves memory old while disk holds the complete candidate, and a process exit
before/after rename restarts from the old/new complete file respectively.

## 4.1 Connection revocation

`Access::authorize_connection` subscribes before sampling the ACL, then returns
the sampled baseline. The watcher closes the connection when a later successful
revoke/drop occurs, when a capability is removed, or when admission is lost.
Revoke/drop generations are monotone per key, so a revoke coalesced with a
restoring grant still closes. Deterministic stepping-engine tests cover the
interleavings; the decision and watcher share one baseline.

## 5. Records

A record is self-signed, revisioned, and at most 4 KiB. Invalid records never
enter the map. Merge keeps the greater revision, then the lexicographically
smaller signature byte string. The map is bounded to 256 records; a new key is
dropped when full, and a cache with excess records selects deterministically
(self record first, then higher revision, then lower node ID). Records never
change `allows` or admission. Blocked keys may remain as non-admitted hints but
are never dialed or authorized.

## 6. Non-claims

- No mechanized Rust-to-Lean refinement. The conformance harness replays every
  `Spec.Event` constructor through the real ACL, record store, name bindings,
  and the shared gate predicates. Connection/stream/session lifecycle state is
  held by `switchboard::authority::Authority`; production services own that
  `Arc<Authority>` and drive the same table for accept, stream, and session
  transitions. This is model-oracle conformance over the production seam
  (`G1a`), not a mechanized refinement proof (`G1b`, Track E).
- Bounded core equivalence is checked, not refinement. `crates/peering-core` is
  an I/O-free transcription of `AbsState.step`; `CoreTable.lean` enumerates
  every reachable state of the declared finite abstraction crossed with every
  event in its alphabet, and `core-equivalence.sh` replays every row through
  the core. This proves the pure core matches the bounded Lean transition
  table, not that production `Lifecycle` refines the core or that I/O, key
  custody, or async scheduling matches.
- The oracle compares the full canonical projection after every command
  (`cases/trace.tsv`); it does not prove equivalence for state outside that
  projection, for BFS bounds beyond the exported corpus, or for production
  scheduling. The lifecycle-table seam is closed (`G1a`); the production
  trace, exact record-map differential, and nightly mutation gate are in
  place. Mechanized refinement (`G1b`) remains outside Track E.
- No proof for Ed25519, QUIC/TLS, kernel containment, filesystem power loss, or
  OS scheduling; native failpoint and deterministic scheduler campaigns cover
  the ACL commit and revocation-watcher realization.
- `granted` is a witness-backed historical fact, not a current ACL predicate:
  `History.granted_stream_start_authorized` and
  `History.live_session_start_authorized` recover the ACL snapshot at the
  successful start. A later revoke can deny the pair while the in-flight
  effect remains permitted.
- No unconditional liveness or peer-map convergence theorem. `Liveness.tick_trace`
  preserves ACL, streams, sessions, and records under a tick-only schedule;
  `Liveness.open_stream_not_forced` keeps an open stream pending for any finite
  tick horizon. `Liveness.WeakFairStart` and `Liveness.FairGossip` are external
  scheduling assumptions, not proved properties. `Liveness.announce_converges`
  proves only that a valid record's first announcement is followed by a
  whole-state fixed point under duplicate delivery.
- The safety invariant is unbounded (`WF.trace_invariant`); the finite checker
  declares its enumeration bounds and reports `closure=false` on a cap or
  timeout. A capped run must refuse closure; `check-bfs.sh` asserts that with
  `PEERING_BFS_EXPECT_INCOMPLETE`. Unbounded safety does not imply liveness or
  full functional correctness.
- No migration or mixed-version compatibility proof.
- Accepted residuals and open proof/realization gaps are tracked in
  `GAP_REGISTER.md`; G1a, G2–G5, G7–G11, G12–G18, and G19–G23 are closed.
  G1b (mechanized refinement) is outside Track E; G6 (host admin) is a
  deployment boundary. G10 is bounded by `PLATFORM.md`; G4 by the supervised
  VM lane.

## 7. Oracle surface and trust boundary

| Layer | Current status |
|---|---|
| Lean `Spec.step?` | semantic oracle, unbounded invariant |
| `Access`, `PeerRecordStore`, `NameBindings` | real Rust stores |
| ACL/admin/record/name decisions | real Rust paths |
| `switchboard::authority::{stream_allowed,session_allowed,revocation_decision}` | shared production predicates |
| connection/stream/session lifecycle table | production `Authority`, driven by shell/telemetry/machine services and the conformance adapter |
| canonical state | full projection after every command (`cases/trace.tsv`) |
| BFS | finite closure and exported transition corpus; each edge replayed with exact state |
| bounded core equivalence | `crates/peering-core` matches every row of `CoreTable.lean`'s total table (every reachable state × every event); zero mismatches gated |
| fuzz | seeded generator, 24/24 constructors; directed seed plus novelty retention; retained candidates minimized; constructor kinds gated |
| mutation | `cargo-mutants` nightly gate over `Access`, the six authority gates, the production `Lifecycle` transitions, and record merge; scoped campaign 50 killed, 0 survived, 0 timeout before the lifecycle addition |
| production traces | real `Access` decisions and production lifecycle transitions replayed through Lean; service scheduling remains outside |

`oracle-metrics.sh --check` enforces the `target` and `ratchet` rows in
`COVERAGE.md` in PR CI. The nightly long campaign enforces the same rows, and
`oracle-metrics.sh --check --nightly --only mutation.kill_score` enforces the
mutation gate after `mutants.sh`. Rows marked `pending` are target work and must
not be cited as met.
