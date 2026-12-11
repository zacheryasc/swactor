# Switchboard Distributed Peering — Formal Verification Plan

> Implementation note: this plan is implemented on `distributed-peering` as
> model-oracle conformance, not a mechanized refinement proof. The production
> lifecycle seam is closed (G1a/G19) and the mutation gate remains nightly;
> trace and record-map differentials are gated. Mechanized refinement (G1b)
> is outside Track E. The evidence ledger is `apps/switchboard/verification/peering/obligations.md`; the
> architecture and findings resolutions are in
> `apps/switchboard/verification/peering/VERIFICATION_SPEC.md`, and the
> maintained gap register is `apps/switchboard/verification/peering/GAP_REGISTER.md`.

| Field | Value |
|---|---|
| Status | Model, bounded evidence, and production-seam conformance implemented on `distributed-peering`; G1b mechanized refinement outside Track E; G20 nightly mutation gate. Evidence in `apps/switchboard/verification/peering/obligations.md` |
| Target branch | `distributed-peering` |
| Verified snapshot | `674c3f2` (`test(switchboard): cover local-authority security boundaries`) |
| Source spec | `apps/switchboard/DISTRIBUTED_PEERING_SPEC.md` at `7cd893c` |
| Authored | 2026-12-11 on `development`; move/cherry-pick this file to the branch when implementation starts |
| Verification style | Actor-core pattern: executable Lean model, universal theorems, finite BFS closure, Rust adapters, fuzz, coverage, obligation ledger |

This document is the working plan for model-based verification of the new
Switchboard peering protocol. It is intentionally explicit about what the
current Rust code does, what the Lean model will prove, and where the two do
not yet agree.

## 0. How to use this document

1. Do phase 0 first: freeze the inventory and resolve or record the findings in
   section 10.
2. Add the model under `apps/switchboard/verification/peering/` with its own
   `lean-toolchain`, build scripts, and case files. Do not replace the existing
   `SessionAuthority.lean` / `FileCopy.lean` gate.
3. Treat the guarantee IDs in section 5 as the contract. A row is closed only
   when its Lean theorem compiles without `sorry`, its adapter/oracle evidence
   exists, and its coverage classification is recorded in `obligations.md`.
4. Never report a bounded run as production-exhaustive, and never report a
   checker resource cap as closure.

## 1. Protocol summary (verified against `674c3f2`)

The protocol replaces the pinned-operator role with a node-local capability
ACL.

| Capability | Operation class | Effect |
|---|---|---|
| `shell` | `connect`, `exec` | Process creation as the daemon user; root when the member runs `--host-admin` |
| `copy` | `cp` upload/download | Arbitrary user-file read/write; no process |
| `telemetry` | live pulls and wire samples | Read telemetry; no process |
| `machine` | resource create/exec/terminate | Process creation through the machine backend |

Authority facts verified in code:

- `access.json` is the sole authority. It is written only through the local
  same-user control endpoint (`admin.rs` is reachable only from
  `remote_shell::local_session`, not from a network `Frame::Admin`).
- Admission is `grants ∪ seeds \ blocked`; blocked wins; a seed has no
  capabilities; the node removes itself from seeds at load.
- `bootstrap.json` v2 has no operator key. Its `peers` list is seeds only.
- `Describe` requires admission only. Shell/exec and copy check capability per
  stream/request before the effect. Telemetry and machine check capability when
  the connection is accepted and install a revocation watcher.
- Revocation closes the whole connection if any previously held capability is
  removed or admission is lost. Connection closure cancels every stream it
  carries.
- Peer records are self-signed, revisioned hints. They never authorize. Merge
  keeps a winner by revision, then signature-byte order. Snapshots are sent on
  membership Alive; announcements follow merge winners.
- Names are local aliases; resolution only probes admitted peers.

## 2. Scope and trust boundary

In scope:

- ACL load, validation, grant, revoke, drop, durable commit, restart.
- Admission, dial set, transport allow-list refresh.
- Per-stream/request capability enforcement for shell/exec and copy.
- Per-connection capability admission plus revocation for telemetry and machine.
- Revocation/cancellation and no-replay.
- Signed record validation, merge, dissemination, cache, bounds.
- Names/status as non-authoritative hints.
- Existing session lifecycle and copy publication semantics (reuse).

Out of scope, declared as assumptions or non-claims:

- Ed25519, QUIC, TLS, key custody, same-OS-user attacker.
- Kernel containment/enforcement and OS process cleanup.
- Filesystem durability and power-loss behavior beyond the ACL commit protocol.
- OS scheduling, wall-clock deadlines, and network liveness.
- Remote ACL administration, delegation, group ACLs, key rotation.
- Mixed-version fleets and migration from `operator_public_key`.

Network model: peers are authenticated by QUIC key; the adversary may drop,
reorder, duplicate, replay, and flood frames and records, but cannot forge
signatures. The local OS user is trusted; local IPC is the only ACL writer.

## 3. Model architecture

Follow `verification/actor-core`: normative contract, executable spec, universal
theorems, finite abstraction with BFS closure, shared case replay, Rust
adapters, deterministic fuzz, coverage, and an obligation ledger.

```
apps/switchboard/verification/peering/
  CONTRACT.md              scope, assumptions, guarantees
  VERIFICATION_SPEC.md     architecture, inventory, adapter contract, gaps
  ORACLE.md                case language, observations, comparison rules
  obligations.md           guarantee-to-evidence ledger
  GAP_REGISTER.md          maintained priority gap register
  COVERAGE.md              generated coverage report
  Basic.lean               peers, capabilities, labels, records
  Acl.lean                 allows/admitted, grant/revoke/drop, blocked/seeds
  Store.lean               staged commit, rename, dir sync, failure/restart
  Admission.lean           admission set, dial restriction, allow-list refresh
  Authority.lean           connections, streams, sessions, effect gate
  Revocation.lean          revoke/drop, close, no new start, no replay
  Merge.lean               record validity, total order, merge, self-resign
  Bounds.lean              ACL/record/snapshot/rate ceilings
  Session.lean             generalized SessionAuthority
  Copy.lean                reuse of FileCopy plus capability premise
  Spec.lean                full transition relation
  Invariants.lean          WellFormed + authority/non-authority invariants
  Abstract.lean            finite peer/cap/blocked/conn/stream state
  Check.lean               depth checker
  CheckBFS.lean            closure checker and differential modes
  Replay.lean              shared case runner
  Fuzz.lean                deterministic generator, retention, mutation
  Represent.lean           trace-relative representability
  Limits.lean              fixed-bound ceiling witness
  cases/*.cases            shared histories
  check.sh / check-bfs.sh / fuzz.sh / coverage.sh / ci.sh
```

The existing `SessionAuthority.lean` and `FileCopy.lean` remain the gate for
session/copy semantics. `Session.lean` imports or mirrors the generalized
authority predicate; `Copy.lean` reuses `FileCopy` (its admission is already an
abstract boolean, so no rewrite is required).

## 4. State and transitions

```lean
inductive Cap | shell | copy | telemetry | machine

structure Grant where
  caps  : Finset Cap
  label : Option String

structure Acl where
  node    : Node
  peers   : Peer → Option Grant
  blocked : Finset Peer
  seeds   : Finset Peer

def Acl.allows (a) (p) (c) : Bool :=
  p ∉ a.blocked ∧ ∃ g, a.peers p = some g ∧ c ∈ g.caps

def Acl.admitted (a) (p) : Bool :=
  p ≠ a.node ∧ p ∉ a.blocked ∧
    ((∃ g, a.peers p = some g) ∨ p ∈ a.seeds)
```

Runtime state adds `disk : Acl`, `conns`, `streams`, `sessions`, `map`, and
`rate`. Events:

| Group | Events |
|---|---|
| Local | `grant`, `revoke`, `drop`, `commitOk`, `commitFail`, `restart`, `loadCorrupt` |
| Transport | `connect p`, `disconnect c`, `openStream c p cap`, `closeConn c` |
| Effect | `start s p cap`, `effect s e`, `cancel s`, `finish s`, `release s` |
| Records | `gossip p r`, `snapshot p rs`, `announce p r`, `resign`, `merge`, `tick` |
| Watch | `aclChange` (re-evaluate connection grants) |

Effect gates:

```lean
-- shell/exec and copy: checked when the stream's first request is dispatched
def streamAuthorized (s) (requester target) (cap) : Prop :=
  target = s.acl.node ∧ s.acl.allows requester cap

-- telemetry/machine: checked when the connection is accepted;
-- aclChange closes the connection if a held capability disappears
def connAuthorized (s) (requester) (cap) : Prop :=
  s.acl.allows requester cap
```

`start` additionally requires `session.phase = fresh`; `effect` requires
`live`; `cancel` requires `fresh ∨ live`; `release` requires `closing` plus the
session's own sealed-empty boundary. This mirrors the current code.

## 5. Correctness guarantees

### 5.1 Authority

| ID | Guarantee |
|---|---|
| `AUTH-DENY` | Absent grant, absent capability, or blocked key implies no effect. |
| `AUTH-EXACT` | Any process/file/telemetry/machine effect implies the local ACL granted that exact capability at the authorizing event. |
| `AUTH-ORTH` | A grant of capability X never enables capability Y. |
| `AUTH-ADMIT` | Admission permits transport and `Describe` only; it confers no capability. |
| `AUTH-TARGET` | A shell/copy/machine request is authorized only when its target equals the receiving node. |
| `AUTH-NODELEG` | Authority on B is only B's grant to the requester; A's grant to B does not transfer authority; no proxy path exists. |
| `AUTH-LOCAL` | Only same-user local control events mutate grants, blocked, or seeds. Peer records, names, labels, status, and seeds never change `allows`. |
| `AUTH-SELF` | A node cannot grant or drop itself; a valid ACL cannot contain a self grant or self block. |
| `AUTH-BLOCKED` | Blocked wins over seeds and grants until an explicit `grant`; `drop` cannot be undone by gossip or a seed. |
| `AUTH-DURABLE` | On a successful commit, memory and disk equal the new ACL. On failure before rename, neither changes. On failure after rename but before directory sync, memory is unchanged and disk may contain the new complete ACL; restart yields the old or the new complete ACL, never a partial file. |
| `AUTH-RESTART` | Restart loads exactly the committed ACL; missing means empty; corrupt, foreign-node, version mismatch, unknown field, or unknown capability refuses startup. |
| `AUTH-BOUND` | ACL peers and blocked entries remain within 256; labels are at most 128 UTF-8 bytes and control-free. |

### 5.2 Streams, connections, revocation, replay

| ID | Guarantee |
|---|---|
| `AUTH-PERSTREAM` | Shell/exec and copy re-check the authenticated key, target, and capability at each stream's dispatch point. A sibling stream or connection possession cannot confer a capability. |
| `AUTH-CONNGATE` | A telemetry or machine connection is accepted only when the capability is present; a watcher closes it if any held capability is later removed or admission is lost. No request is serviced after close. |
| `AUTH-REVOKE` | After revoke/drop removes `(key, cap)`, no new effect for that pair starts. Matching live streams are canceled; the implementation closes the whole connection, which is a safe over-approximation of per-session cancellation. |
| `AUTH-INFLIGHT` | An effect already in progress may complete; cancellation cannot undo it. The guarantee is no new start, no replay, and no post-cancel success claim. |
| `AUTH-NOREPLAY` | Reconnect, revoke, transport failure, and restart never replay a command, file operation, or machine action. |
| `AUTH-COPYSCOPE` | `copy` denial occurs before any file operation; no process is created. |
| `AUTH-TELEMETRY` | Telemetry serving requires `telemetry`, binds the stream's node to the authenticated key, and never exposes ACL, blocked, or names. |
| `AUTH-MACHINE` | Machine create/exec/terminate requires `machine`; the member target check is enforced before dispatch. |

### 5.3 Sessions and effects (reuse, generalized)

| ID | Guarantee |
|---|---|
| `SESS-START` | Start requires fresh phase, grant, authentication, correct target, and a confined boundary. |
| `SESS-ONE` | At most one start per logical session. |
| `SESS-CONTROL` | Control requires live phase, grant, authentication. |
| `SESS-RELEASE` | Release requires the session's own boundary and sealed emptiness; distinct sessions have distinct boundaries. |
| `SESS-ISO` | An operation on one session leaves other sessions and boundaries unchanged. |
| `SESS-CLOSE` | Closing never publishes `Ready`; finished is terminal; no notification reopens input. |
| `SESS-EVIDENCE` | Normal completion requires sealed emptiness and drained output; cancellation requires sealed emptiness. |
| `COPY-PUBLISH` | Publication only after declared bytes, marker, and clean finish; acknowledgment ordering preserved; unknown outcome is not success. |

### 5.4 Peer map (non-authority and convergence)

| ID | Guarantee |
|---|---|
| `MAP-VERIFY` | Invalid, oversized, wrong-version, or malformed records never enter the map. |
| `MAP-ORDER` | Valid records for one node are totally ordered by `(revision, tie-break)`; merge keeps the maximum. |
| `MAP-CONFLUENCE` | Merge is idempotent, commutative, and associative over valid records: the final map is a function of the record set, independent of arrival order. |
| `MAP-MONOTONE` | A lower revision never replaces a higher one; equal-revision ties are stable. |
| `MAP-SELF` | A verified self-record with higher revision causes `revision + 1` re-signing; revision is monotone; an unverified self-record has no effect. |
| `MAP-NONAUTH` | Map contents never affect `allows` or admission; blocked keys' records are dropped and never dialed. |
| `MAP-BOUND` | At most 256 records, 4 KiB per record, 64 KiB per snapshot, and 64 records/s/peer; excess is dropped deterministically. |
| `MAP-CACHE` | Missing, corrupt, or foreign cache starts empty and logs; it never resets or alters the ACL. |

### 5.5 Model-integrity guarantees

| ID | Guarantee |
|---|---|
| `META-TOTAL` | The executable step function is total and deterministic on state × event; illegal events return `none`. |
| `META-SOUND` | The executable function and the inductive `Step` relation agree (`step?_sound`, `step?_complete`). |
| `META-CLEAN` | No `sorry`, no new `axiom`, no `partial`; `#print axioms` is audited in CI. |
| `META-BFS` | Every enqueued abstract state is reachable via a concrete path; a fixed point is closure; a cap or timeout is never reported as closure. |
| `META-DIFF` | Direct abstract steps agree with specification-facing steps on every reachable state. |
| `META-QUOTIENT` | Canonicalization is a sound quotient: renamed/reordered spellings have identical future behavior. |
| `META-BOUNDARY` | Representability is trace-relative; fixed bounds are not claimed for arbitrary peer/record sets. |

## 6. Coverage matrix

### 6.1 Surface inventory

| Surface | Rust entry points | Model | Current status |
|---|---|---|---|
| ACL file and mutation | `access.rs::{load,grant,revoke,drop_peer,update,commit}` | `Acl`, `Store` | unmodeled |
| Admin protocol | `admin.rs::{handle,parse_args}` | `Spec` local events | unmodeled |
| Local transport | `local_control.rs` bind/peer/user checks | premise `localUser` | unmodeled |
| Bootstrap/admission | `bootstrap.rs`, `main.rs` seeds, `PeerAllowList` | `Admission` | unmodeled |
| Shell/exec gate | `remote_shell.rs::request` | `Authority.streamAuthorized` | partial (`granted` predicate only) |
| Copy gate | `file_copy.rs::serve` | `Copy` | partial (`authorized` boolean only) |
| Telemetry gate | `telemetry_access.rs::serve` | `Authority.connAuthorized` | unmodeled |
| Machine gate | `machine/server.rs::run` | `Authority.connAuthorized` | unmodeled |
| Revocation | `access.rs::spawn_revocation_watch` | `Revocation` | unmodeled |
| Peer records | `peer_record.rs` | `Merge` | unmodeled |
| Peer dissemination | `peer_record_actor.rs` | `Merge`, `Bounds` | unmodeled |
| Cache | `peer_store.rs` | `Merge` | unmodeled |
| Names | `names.rs` | non-authority invariant | unmodeled |
| Session lifecycle | `SessionAuthority.lean` | `Session` | partial: grant predicate generalized; revoke/cancel absent |
| Copy publication | `FileCopy.lean` | `Copy` | existing; admission already abstract |

### 6.2 Guarantee-to-evidence matrix

Legend: `P` = universal Lean proof, `B` = bounded exhaustive, `O` = shared
oracle case, `A` = Rust adapter/test, `F` = fuzz/fault. "planned" means the
evidence does not exist yet; "partial" means some Rust evidence exists.

| Guarantee | Lean | B/O | Rust | Fuzz/fault | Status |
|---|---|---|---|---|---|
| `AUTH-DENY` | `allows_false_iff` | B | `default_is_deny_and_capabilities_are_exact` | ACL IR | partial: unit test exists |
| `AUTH-EXACT` | `effect_requires_cap` | B, O | capability matrix | ACL IR | planned |
| `AUTH-ORTH` | `grant_cap_iff` | B | `default_is_deny_and_capabilities_are_exact` | mutation | partial |
| `AUTH-ADMIT` | `admit_not_allows` | B | `seeds_are_admitted_without_capabilities...` | ACL IR | partial |
| `AUTH-TARGET` | `effect_target_eq_node` | B, O | wrong-target tests | frame IR | planned |
| `AUTH-NODELEG` | `no_proxy_step` | B | two-node denial | fleet | planned |
| `AUTH-LOCAL` | `mutate_only_local` | B | local IPC tests | IPC IR | planned |
| `AUTH-SELF` | `self_rejected` | O | `self_mutation_and_contradictory...` | mutation | partial |
| `AUTH-BLOCKED` | `blocked_wins`, `drop_sticky` | B, O | `drop_blocks_and_grant_unblocks` | ACL IR | partial |
| `AUTH-DURABLE` | `commit_atomic` | B | fault-injected commit | fault | planned |
| `AUTH-RESTART` | `restart_loads_disk` | B, O | `grants_survive_restart...`, `foreign_or_corrupt...` | corrupt files | partial |
| `AUTH-BOUND` | `acl_bound_inv` | B | boundary tests | flood | gap F4 (runtime mutation) |
| `AUTH-PERSTREAM` | `stream_gate` | B, O | multi-stream matrix | schedule fuzz | planned |
| `AUTH-CONNGATE` | `conn_gate`, `watch_closes` | B, O | telemetry/machine denial | schedule fuzz | planned |
| `AUTH-REVOKE` | `revoke_no_new_effect` | B, O | `revoking_a_capability_closes...`, `dropping_admission...` | revoke races | partial: tests exist |
| `AUTH-INFLIGHT` | `inflight_may_finish` | B | in-flight revoke | schedule fuzz | planned |
| `AUTH-NOREPLAY` | `no_replay` | B | reconnect tests | fleet | partial (`SessionAuthority`) |
| `AUTH-COPYSCOPE` | `copy_gate_before_effect` | B, O | copy denial | copy IR | planned |
| `AUTH-TELEMETRY` | `telemetry_gate` | B, O | cap and leak scan | frame IR | planned |
| `AUTH-MACHINE` | `machine_gate` | B, O | machine denial | fleet | planned |
| `SESS-*` | `SessionAuthority` | B, O | session tests | schedule fuzz | partial: `granted` only, no revoke/cancel |
| `COPY-PUBLISH` | `FileCopy` | B, O | copy tests | copy IR | existing model |
| `MAP-VERIFY` | `merge_invalid_noop` | B, O | `signature_roundtrip...` | record IR | partial |
| `MAP-ORDER` | `wins_total` | B | `higher_revision_wins...` | record IR | partial |
| `MAP-CONFLUENCE` | `merge_comm`, `merge_assoc`, `merge_idem` | B | proptest | record IR | planned |
| `MAP-MONOTONE` | `merge_monotone` | B | revision tests | record IR | planned |
| `MAP-SELF` | `resign_monotone` | B, O | self-resign cases | record IR | gap F3/F10 |
| `MAP-NONAUTH` | `merge_acl_frame` | B | authority tests | record IR | gap F18 |
| `MAP-BOUND` | `map_card_le` | B | flood tests | flood | gap F1/F2/F5/F16/F17 |
| `MAP-CACHE` | `load_corrupt_empty` | B, O | peer-store load tests | corrupt files | planned |
| `META-*` | all | all | harness | - | planned |

### 6.3 New acceptance cases beyond spec P1–P20

| ID | Scenario | Expected |
|---|---|---|
| P21 | Admitted peer sends forged self-record with huge revision | No resign from an unverified record; revision unchanged |
| P22 | Snapshot/announce flood across reconnects | Rate/bound enforced; ACL unchanged |
| P23 | Runtime grant/drop beyond 256 entries | Rejected or explicitly bounded; no silent growth |
| P24 | Grant concurrent with an in-flight request | Request observes one ACL snapshot; no torn state |
| P25 | Revoke during process launch | No new process after revoke; launch/seal fence holds |
| P26 | Cached connection, sibling streams: shell plus copy | Copy denied without `copy`; shell unaffected |
| P27 | Commit failure (ENOSPC, rename, dir sync) | Memory unchanged; disk is old or a complete new ACL; explicit error |
| P28 | Crash after rename before directory sync | Reopen yields old or new complete ACL, never partial |
| P29 | Telemetry payload scan | No ACL, blocked list, or names leakage |
| P30 | `--host-admin` root member | Root effect still requires `shell`; containment premise documented |

## 7. Test plan

### T0 — Universal proofs

- Compile with `lean -DwarningAsError=true`; no `sorry`; `#print axioms` audit.
- Prove authority, revocation, durability, merge, and bounds theorems for
  arbitrary traces.
- Import the generalized session/copy models rather than duplicating their
  semantics.

### T1 — Shared oracle cases

- `cases/authority.cases`: grant/revoke/drop sequences with per-step
  observations.
- `cases/streams.cases`: multi-stream, denial, wrong target, revoke.
- `cases/records.cases`: revisions, ties, invalid records, snapshots,
  self-resign.
- Run the same files from `Replay.lean` and Rust `tests/peering_oracle.rs`.

### T2 — Bounded exhaustive

- Depth checker over a small alphabet: 2–3 peers, 4 capabilities, 1–2
  blocked/seeds, 1–2 connections, 1–2 streams, 1–2 sessions.
- BFS closure at `(P,C,B,K,S) = (2,4,1,2,1)`; then attempt `(3,4,2,2,2)`.
  Record states, edges, depth, and elapsed time in `cases/bfs-metrics.json`.
- Differential modes: direct vs specification-facing steps; depth-checker
  final states present in the BFS closure.
- A state/time cap is `closure=false`, never success.

### T3 — Rust unit and property tests

- `access.rs`: load/validate, grant/revoke/drop, blocked/seed precedence,
  commit/restart, corrupt/foreign/version/unknown field, bounds.
- `admin.rs`: protocol version, unknown op, self mutation, response bounds,
  same-user enforcement, network unreachability.
- `peer_record.rs`: signature/tamper, version/size, revision/tie,
  proptest confluence/idempotence.
- `peer_record_actor.rs`: snapshot/announce, rate limit including snapshots,
  invalid self-record, duplicate, reorder, blocked drop, resync.
- `remote_shell.rs`: capability matrix per frame, deny-without-frame,
  multi-stream isolation, target mismatch, revoke close, cached connection.
- `file_copy.rs`: capability denial before file effect, publish ordering,
  unknown outcome.
- `telemetry_access.rs`: capability denial, source binding, ACL leak scan.
- `machine/server.rs`: capability denial before action, member-target check,
  revocation.
- `bootstrap.rs`, `names.rs`, `local_control.rs`, `main.rs`: admission, dial
  set, fixed per-user endpoint, no remote ACL path.

### T4 — Adapter and trace harness

- Test-only `AuthTrace` hook emitting `admit/deny/grant/revoke/drop/connect/
  stream/start/effect/cancel/release/merge` observations without changing
  behavior.
- One adapter per observable model action: setup, invoke, observe, expected.
- Direct trace assertions for internal events; public-boundary tests where an
  event is not directly callable.

### T5 — Differential model-to-Rust histories

- Generated histories through the real ACL/admin/record code and the Lean
  oracle.
- Deterministic barriers for concurrency: revoke vs start, grant vs request,
  snapshot vs announce, restart vs request.
- Any mismatch is retained as a minimized case.

### T6 — Fuzz

Two deterministic generators, seeded and replayable:

- `fuzz_ir/access.rs`: load, grant, revoke, drop, connect, open, start,
  effect, cancel, disconnect, gossip, snapshot, restart, corrupt, crash.
- `fuzz_ir/records.rs`: valid/invalid records, revisions, ties, 2–3 peers,
  snapshot/announce, blocked, self-resign, flood.

Rules:

- Coverage-guided retention over `(action, phase, capability, outcome, denial
  reason)`.
- Mutation flips capabilities, revisions, block/admit state, field sizes, and
  ordering.
- Delta-debugging minimizer with a self-test.
- Budgets: rounds, cases, mutations, wall time; deterministic seeds; no
  unbounded memory.
- Bounded smoke in PR CI; long campaign in nightly CI.

### T7 — Fault injection and native E2E

- Commit failpoints: stage failure, rename failure, directory-sync failure,
  ENOSPC; crash/restart from the same state directory.
- Corrupt/truncate ACL, bootstrap, names, and peer-records; verify refuse versus
  start-empty rules.
- Connection faults: close during request, revoke during launch, late frames,
  duplicate frames, oversized records.
- Disposable fleet with a local relay, temporary identities/state, and P1–P30;
  no live keys or external relay.
- Host-admin root member: capability still gates; containment difference is a
  premise, not a proof.

### T8 — Coverage

- `coverage.sh`: per-scenario line/region/branch coverage for ACL, admission,
  gates, revocation, and records; transition-yield matrix.
- Adapter coverage: every model action has an adapter; every Rust decision path
  maps to an action or is explicitly classified.
- Classify every uncovered region as `unreachable`, `test-only`, or `gap`.
  Zero unclassified.
- Coverage is realization, not correctness.

### T9 — CI gates

```sh
cargo fmt --check
cargo clippy -p switchboard -p distribution --all-targets
cargo nextest run --locked -p switchboard -p distribution
cargo xtask check-switchboard-session
apps/switchboard/verification/peering/check.sh
CHECK_BOUNDS=2,4,1,2,1 CHECK_DIFF=1 apps/switchboard/verification/peering/check-bfs.sh
cargo test --locked -p switchboard --test peering_oracle
cargo test --locked -p switchboard --test peering_generated
FUZZ_ROUNDS=4 apps/switchboard/verification/peering/fuzz.sh
apps/switchboard/verification/peering/coverage.sh
```

Nightly: larger BFS bounds, long fuzz campaign, native fleet matrix, retained
minimized regressions.

## 8. Phases and exit criteria

| Phase | Work | Exit |
|---|---|---|
| 0 | Freeze scope; inventory every surface; resolve or record findings F1–F18 | Contract and inventory reviewed; no unclassified surface |
| 1 | `Basic`/`Acl`/`Store`; default deny, orthogonality, blocked, self, durable commit, restart | All `AUTH-*` ACL theorems compile; oracle cases pass |
| 2 | Admission, stream and connection gates, target, no delegation | `AUTH-ADMIT/TARGET/NODELEG/PERSTREAM/CONNGATE` proved; deny matrix |
| 3 | Revocation, session generalization, copy premise | `AUTH-REVOKE/INFLIGHT/NOREPLAY` and `SESS-*`; P25/P26 pass |
| 4 | Record merge, self-resign, cache, bounds | `MAP-*` proved; confluence proptest and record IR pass |
| 5 | Finite abstraction, BFS, differential | Closure at declared bounds; invariants hold; metrics recorded |
| 6 | Rust adapters, trace hook, shared cases | Every action observed; oracle/generated tests pass |
| 7 | Fuzz, coverage, CI, obligation ledger | CI green; coverage classified; gaps zero |
| 8 | Long campaign, mutation testing, docs | Nightly green; model-mutation tests fail as expected; `COVERAGE.md` and `obligations.md` regenerated |

## 9. Findings and obligations

These were verified by reading `distributed-peering` at `674c3f2`. Each must be
fixed or accepted as a documented boundary before the corresponding guarantee
is claimed.

| ID | Finding | Affected guarantee | Required action |
|---|---|---|---|
| F1 | `PeerRecordStore::merge` does not enforce `MAX_RECORDS=256`; per-message snapshot cap does not bound the accumulated map; `PeerMap::cap_ok` is unused. | `MAP-BOUND` | Cap the store deterministically or weaken the guarantee. |
| F2 | `peer_record_actor.rs` rate-limits announcements but not snapshots; reconnecting can bypass spec `MAP-17`. | `MAP-BOUND` | Rate-limit snapshots or document the exemption. |
| F3 | `peer_record_actor.rs` reads `observed_self` revision before signature verification; an admitted peer's invalid self-record can force a resign revision. | `MAP-SELF` | Verify self-records before trusting their revision. |
| F4 | `access.rs::grant`/`drop_peer` enforce `MAX_PEERS`/`MAX_BLOCKED` only at load; runtime mutation can exceed them. | `AUTH-BOUND` | Enforce at mutation or document. |
| F5 | `peer_store.rs` load keeps the first 256 valid records in file order; spec `MAP-8` says deterministic excess drop. | `MAP-BOUND` | Define and implement a deterministic selection. |
| F6 | Revocation closes the whole connection, while `OP-6` says cancel matching sessions. Over-approximation is safe but broader. | `AUTH-REVOKE` | Align contract wording or refine to per-session cancellation. |
| F7 | `BOOT-5` requires sorted seeds; `bootstrap.rs` checks uniqueness and the 64 cap but not sort order. | `AUTH-RESTART` | Enforce sorted or relax the requirement. |
| F8 | ACL `caps`/`blocked` are deserialized into `BTreeSet`, so unsorted/duplicate JSON is silently normalized rather than rejected. | `AUTH-RESTART` | State canonicalization explicitly or validate. |
| F9 | `PeerAllowList::open()` retains an open-admission mode (`from_file()` retains a legacy file-backed closed allow-list); production Switchboard uses `closed()` plus the ACL, but spec `AUTH-5` says no open mode may exist. | `AUTH-ADMIT` | Remove/gate the open mode or classify it as test-only. |
| F10 | `PeerRecordStore::insert_local` is unconditional; `SetLocal` can regress the self revision, and startup uses `wrapping_add(1)` (a `u64::MAX` self revision wraps to 1). | `MAP-SELF` | Make self insert monotone; use a checked/saturating successor. |
| F11 | Spec `MAP-3` specifies a canonical record hash tie-break; the code compares signature bytes. | `MAP-ORDER` | Pin the contract to signature bytes or change the code. |
| F12 | Spec §12.1 says `FileCopy.lean` needs an operator-to-capability change; the model already uses an abstract `authorized` boolean. `SessionAuthority.lean` is only partially generalized (grant predicate added; no revoke/cancel transition). | `SESS-*`, `COPY-PUBLISH` | Correct the spec's verification section; extend the session model. |
| F13 | A hand-edited `access.json` can put the local node in `blocked`; load accepts it (only peers/blocked overlap is rejected), while `AUTH-SELF` says a node cannot drop itself. | `AUTH-SELF` | Reject self-block at load or state that only the CLI forbids it. |
| F14 | Telemetry and machine check capability at connection accept, not per request; spec `AUTH-8` says per stream/request. The watcher closes on revocation, so the safety effect holds, but the enforcement point differs. | `AUTH-CONNGATE` | Align the spec wording or re-check per request. |
| F15 | The copy path acquires a copy slot before the capability check, so a denied request briefly consumes capacity. | `AUTH-COPYSCOPE` | No authority issue; check capability first for cleanliness. |
| F16 | At the actor level, snapshots are bounded by record count (256), not by the 64 KiB byte ceiling; no decoded byte check is present and a transport-level cap was not established in this review. `BATCH=16` on send does not bound a malicious receive. | `MAP-BOUND` | Enforce a decoded byte ceiling or document count-only. |
| F17 | `PeerRecordGossip.from` is payload data, not authenticated transport identity; it drives rate limiting and the announce `except` set, so an admitted peer can claim arbitrary senders. | `MAP-BOUND` | Bind `from` to the authenticated sender or rate-limit by connection. |
| F18 | `drop_peer` changes only the ACL; the blocked key's record remains in the peer map, can be loaded from cache, announced, and shown by `peers`. Dialing is excluded because the admitted set excludes it, but spec `MAP-10` says blocked records must be dropped. | `MAP-NONAUTH` | Purge blocked records from the map on drop, or align the spec. |

Additional verified notes:

- `Access::load` removes the local node from seeds; the spec does not state
  this explicitly. Record it as a model invariant.
- `Describe` is admission-only in both spec and code.
- Network `Frame::Admin` is not handled; admin is local-only.
- `copy` re-checks target inside `file_copy::serve`.
- `machine` checks `request.key.member` before dispatch.

## 10. Non-claims

- No Rust-to-Lean refinement; adapters are conformance tests.
- No proof of Ed25519, QUIC/TLS, kernel containment, filesystem durability, or
  power-loss behavior.
- No OS-scheduler or wall-clock liveness; progress is conditional on scheduled
  tasks and honored cancellation.
- No bound proof for arbitrary peer counts or record sets; bounds are finite and
  declared.
- No migration or mixed-version compatibility proof.
- Same-OS-user access to the daemon, its key, or its state is out of scope.

## 11. Definition of done

- `CONTRACT.md`, `VERIFICATION_SPEC.md`, `ORACLE.md`, `obligations.md`, and
  `COVERAGE.md` exist under `apps/switchboard/verification/peering/`.
- Every guarantee row in section 5 has Lean evidence and an oracle/adapter/fuzz
  mapping; every row is `proved`, `checked`, or explicitly `boundary`.
- `check.sh`, `check-bfs.sh`, `fuzz.sh`, `coverage.sh`, and the Rust oracle and
  generated suites pass on the verification host.
- BFS closure at declared bounds; differential checks clean; no `sorry` or new
  axioms.
- Long campaign passes with minimized retained cases.
- Findings F1–F18 are fixed or recorded as accepted boundaries with citations.

## Appendix A — Source map

| Area | Files |
|---|---|
| Spec | `apps/switchboard/DISTRIBUTED_PEERING_SPEC.md` |
| ACL and revocation | `apps/switchboard/src/access.rs` |
| Local admin | `apps/switchboard/src/admin.rs`, `apps/switchboard/src/local_control.rs` |
| Shell/exec gate | `apps/switchboard/src/remote_shell.rs` |
| Copy gate | `apps/switchboard/src/file_copy.rs` |
| Telemetry gate | `apps/switchboard/src/telemetry_access.rs` |
| Machine gate | `apps/switchboard/src/machine/server.rs` |
| Admission and startup | `apps/switchboard/src/main.rs`, `apps/switchboard/src/bootstrap.rs`, `crates/distribution/src/peer_auth.rs` |
| Records | `crates/distribution/src/peer_record.rs`, `crates/distribution/src/peer_record_actor.rs`, `apps/switchboard/src/peer_store.rs` |
| Names | `apps/switchboard/src/names.rs` |
| Existing models | `apps/switchboard/verification/SessionAuthority.lean`, `apps/switchboard/verification/FileCopy.lean` |
| Existing gate | `xtask` `check-switchboard-session` |

## Appendix B — Commands

```sh
# Existing switchboard model gate
cargo xtask check-switchboard-session

# Planned peering model
apps/switchboard/verification/peering/check.sh
CHECK_BOUNDS=2,4,1,2,1 CHECK_DIFF=1 apps/switchboard/verification/peering/check-bfs.sh
FUZZ_ROUNDS=4 apps/switchboard/verification/peering/fuzz.sh
apps/switchboard/verification/peering/coverage.sh

# Rust evidence
cargo nextest run --locked -p switchboard -p distribution
cargo test --locked -p switchboard --test peering_oracle
cargo test --locked -p switchboard --test peering_generated
```
