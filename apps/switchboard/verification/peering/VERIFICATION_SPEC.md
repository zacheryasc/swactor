# Peering Verification Architecture

## 1. Layering

The model follows the actor-core pattern: an executable transition function, an
inductive `Step` relation defined by that function, universal theorems over
traces, a finite abstraction with BFS closure, shared oracle cases, Rust
adapters, deterministic generation, and an obligation ledger.

Evidence scope: model-oracle conformance over the production seam, not a
mechanized Rust-to-Lean refinement proof. The current oracle surface and the
Track E boundary are listed in `COVERAGE.md` and `GAP_REGISTER.md` (G1a closed,
G1b outside Track E); G19–G23 and the residual coverage gaps are closed.

```
Basic.lean       nodes, capabilities, ACL, records
Acl.lean         allows/admitted, grant/revoke/drop, WF preservation
Store.lean       staged commit outcomes and restart
Admission.lean   effective admitted set and dial restriction
Authority.lean   stream/session gates, target checks, phase machine
Revocation.lean  named revocation/in-flight interface over Spec/Invariants
Merge.lean       record validity, total order, merge laws, resign
Bounds.lean      ACL/record/snapshot/rate ceilings
Session.lean     generalized SessionAuthority with revoke
Copy.lean        copy capability premise before publication
Spec.lean        full state, events, step?, Step/Trace, guarantees
Invariants.lean  WellFormed, frame lemmas, bounds preservation
Reachability.lean unbounded WF induction: step preservation and trace invariant
History.lean     ghost start witnesses: historical authorization (G13)
Liveness.lean    record-delivery stabilization and the liveness/fairness boundary (G12)
Abstract.lean    finite peer/cap/blocked/conn/stream/session state
Check.lean       depth checker and invariant check
CheckBFS.lean    closure checker, differential, metrics
Replay.lean      shared case runner
Fuzz.lean        seeded generation and retention
Represent.lean   trace-relative representability
Limits.lean      declared fixed-bound ceiling witness
```

`SessionAuthority.lean` and `FileCopy.lean` remain the existing session/copy
gates. The peering model mirrors the generalized authority predicate and adds
the missing revoke transition; it does not replace those files.

## 2. State and events

`Spec.State` holds `memory`, `disk`, `admission`, `conns`, `streams`, `sessions`,
`records`, `rate`, and `names`. Events are grouped as local mutations, transport,
stream/session effects, records, and watch/name observations. `step?` is total
and deterministic; illegal or denied events return `none`. `Step` is the
single-constructor relation `step? s e = some s'`.

## 3. Gate placement

- `openStream` is the request gate: the connection is open and admitted, the
  capability is a stream capability, the target is the local node, and
  `allows(peer, cap)` holds. A denied request has no successor state.
- `startStream` re-checks `phase = open`, `target = node`, and
  `allows(peer, cap)`, covering a revocation between request and dispatch.
- `startSession` checks `phase = fresh`, `cap = shell`, `target = node`, and
  `allows`; telemetry and machine are connection gates, never session
  capabilities.
- `effectStream`/`effectSession` require the `granted` witness set only by a
  successful start. This models "no new start after revoke" while allowing an
  in-flight effect to finish.
- `connect` with a telemetry/machine gate checks `allows` at accept.
- `aclChange` closes conn-gated connections whose capability or admission is
  gone and cancels streams that have not started.
- Successful revoke/drop close the peer's connections; open streams are
  cancelled; live sessions retain their in-flight effect permission.

## 4. Unbounded induction

`Reachability.lean` proves the state invariant for all reachable states, not
only the bounded quotient. `WF.step` is case-complete over all 24 events and
preserves ACL well-formedness, admission exactness, record bounds/validity,
connection admission/gates, stream targets, and live-session targets for an
arbitrary `State`. `WF.trace_invariant` then inducts over `Trace`:

```lean
theorem WF.trace_invariant (hinit : WF initial)
    (trace : Trace initial s events) : WF s
```

The induction has no peer, record, or event-count bound. `Guarantees` exposes
the resulting unbounded safety facts (`reachable_open_conn_admitted`,
`reachable_open_conn_gate`, `reachable_granted_stream_target`,
`reachable_live_session`, record bounds/validity). A validated grant now also
re-evaluates connection gates, so a capability removal closes affected
telemetry/machine connections.

## 4.1 Historical authorization

`WF` is current-state only. `History.lean` adds a ghost history over `Trace`:

- `StartWitness` records the started slot, peer, capability, target, and the
  complete ACL snapshot used by the successful start gate.
- `HistoryTrace` ties each witness to the exact transition that produced it;
  `HistoryTrace.ofTrace` constructs the history for every executable trace.
- `HistoryOK` proves every current `granted` stream and session has a matching
  witness for the same peer/capability/target in that history.

`granted_stream_start_authorized` and `live_session_start_authorized` expose
the result: "authorized at start" is recovered from the trace, not inferred
from the current ACL. `Liveness`/revocation can therefore distinguish
in-flight permission from a current grant without weakening `WF`.

## 4.2 Liveness and convergence boundary

`Liveness.lean` separates local stabilization from unproved liveness:

- `announce_idempotent`, `announce_repeat_stable`, and `announce_converges`
  prove that a duplicate valid announcement is a whole-state fixed point, via
  `insert_idem` and the merge-order laws.
- `tick_trace`, `open_stream_not_forced`, and `records_unchanged_under_ticks`
  are machine-checked counterexamples to unconditional progress: a tick-only
  schedule can keep an open stream pending for any finite horizon and never
  changes the record map.
- `WeakFairStart` and `FairGossip` are external schedule assumptions. The model
  has no remote peer stores, so no global convergence theorem is claimed.

## 4.3 Finite abstraction

`AbsState` bounds peers, capabilities, blocked bits, connection slots, stream
slots, and session slots. It tracks the authority-relevant ACL, connection gate,
stream phase/grant, and session phase/grant. Records and durability are proved
separately and are not part of the closure state. This is a declared quotient:
`Represent.lean` and `Limits.lean` record the boundary, and the checker never
claims a bound outside it. The finite checker remains useful for reachability
and for finding counterexamples; it is no longer the only safety evidence.

### 4.4 Bounded core equivalence (Track E)

`crates/peering-core` is a no-I/O, no-lock transcription of `AbsState.step`
over the same bounded state. `CoreTable.lean` exports the total table for the
declared bound: every state reachable from `Check.initialStates` crossed with
every event, with `deny` or the exact target index. `tests/peering_core.rs`
rejects missing, duplicate, or partial rows and replays every row through the
pure core; `core-equivalence.sh`
regenerates the table, rejects drift from the committed artifact, and runs an
injected-mismatch negative control. The metric `core.equivalence` is gated at
zero mismatches and `core.rows` is ratcheted.

This is exhaustive equivalence over the reachable quotient of the finite
abstraction, not a proof about arbitrary states or the production `Lifecycle`
seam. The Rust mask domain is peers <= 64 and caps <= 32; wider bounds are
refused by the generator. Kani was not required: explicit enumeration of the
full finite domain is a bounded verifier with the same scope; a symbolic harness
can replace it without changing the table or the gate.

## 5. Findings F1-F18

| ID | Resolution | Evidence |
|---|---|---|
| F1 | `PeerRecordStore::merge` rejects a new key at `MAX_RECORDS` | `store_caps_new_records_and_self_insert_is_monotone` |
| F2 | Snapshots are rate-limited per sender and bounded by encoded bytes | `snapshot_fits`, `snapshot_limited` |
| F3 | Self-revision is read only from verified self records | `invalid_self_records_do_not_drive_resigning` |
| F4 | Runtime grant/drop enforce peer/blocked ceilings | `runtime_peer_and_blocked_bounds_are_enforced` |
| F5 | Cache excess selection is deterministic and keeps self first | `excess_cache_records_are_dropped_deterministically_and_keep_self` |
| F6 | Whole-connection close is recorded as a safe over-approximation | `CONTRACT.md` §3 |
| F7 | Bootstrap seeds must be unique and sorted | `seeds_must_be_unique_and_sorted` |
| F8 | BTreeSet canonicalization is stated rather than treated as rejection | `DISTRIBUTED_PEERING_SPEC.md` ACL-6 |
| F9 | Open allow-list is gated to `test-support`; production uses closed+ACL | feature gate + `closed_mode_denies_every_peer_until_explicitly_added` |
| F10 | `insert_local` is monotone; startup uses checked successor | `store_caps_new_records_and_self_insert_is_monotone` |
| F11 | Spec pins the merge tie-break to signature bytes | `DISTRIBUTED_PEERING_SPEC.md` MAP-3 |
| F12 | Spec §12.1 now points at the peering Session/Copy models | `DISTRIBUTED_PEERING_SPEC.md` |
| F13 | ACL load rejects a self-blocking document | `self_block_is_rejected_at_load` |
| F14 | Spec states connection-accept checks for telemetry/machine | `DISTRIBUTED_PEERING_SPEC.md` AUTH-8 |
| F15 | Copy capability check precedes slot acquisition | `remote_shell.rs` Copy branch |
| F16 | Snapshot decoded byte ceiling is enforced | `snapshot_fits` test |
| F17 | Actor-wide gossip budget bounds a spoofed `from` | `global_limited`; per-sender budget retained for fairness |
| F18 | Blocked records are never dialed/authorized; spec allows cache hints | `DISTRIBUTED_PEERING_SPEC.md` MAP-10 |

## 6. Checks

`check.sh` compiles every model file with warnings as errors, rejects `sorry`,
runs the depth checker, and replays the shared cases. `check-bfs.sh` explores
the finite closure and runs the depth differential. A state cap or timeout is
`closure=false` and exits non-zero; `PEERING_BFS_EXPECT_INCOMPLETE=1` asserts
that refusal, and CI exercises it at a tiny cap. `fuzz.sh` generates seeded
histories, replays the model corpus, and replays the runtime corpus through Rust.
`coverage.sh` produces `COVERAGE.md`; coverage is realization, not correctness.
The maintained gap register is `GAP_REGISTER.md`; G1a, G2–G5, G7–G11, and
P3 residuals G12–G18 are closed there. G19–G23 are closed by the production
lifecycle trace and record-map differentials. G1b is outside Track E.

### 6.1 Oracle conformance (G1a closed; G1b outside Track E)

`Conformance.lean` enumerates all 24 `Spec.Event` constructors and checks that
`cases/conformance.cases` drives each one. `check.sh` generates
`cases/trace.tsv` from the executable model; `tests/peering_oracle.rs` and
`tests/peering_conformance.rs` load that trace and compare the full canonical
projection after every command. `BfsCorpus.lean` exports every finite-closure
edge; `tests/peering_bfs.rs` replays each edge with exact state.
`CoreTable.lean` exports the total bounded transition table;
`core-equivalence.sh` rejects drift, replays every reachable state × event
through `crates/peering-core`, and asserts that an injected mismatch fails the
comparator.
`Schema.lean` generates `cases/schema.json` and `src/peering_schema.rs`, and
`tests/peering_schema.rs` enforces the exhaustive handler trait.

G1a is closed because production services drive the shared
`switchboard::authority::Authority` lifecycle table, `tests/peering_trace.rs`
replays recorded production lifecycle transitions through `ReplayMain.lean`
(`runtime.{trace,lifecycle}_mismatches = 0`), and `PRODUCTION_MAPPING.md` names
every event and declared abstraction. `tests/peering_record_map.rs` compares
the exact equal-revision record map. The BFS bound remains finite and the
nightly mutation gate remains scoped evidence. G1b (mechanized refinement)
is not claimed; this is model-oracle conformance.

### 6.2 Oracle gates

`oracle-metrics.sh --check` runs after the differential tests in PR and nightly
CI and enforces the `target`/`ratchet` rows in `COVERAGE.md`. The nightly
mutation job enforces `mutation.kill_score` after `mutants.sh`. Rows marked
`pending` are target work and must not be cited as met. `check-bfs.sh` enforces closure/refusal,
`coverage.sh --check` ratchets modeled-surface coverage, and `check.sh`
regenerates and diffs the schema.

### 6.3 Native fault and scheduler campaigns (G2, G3)

`access::tests` injects commit failures before and after the rename, and runs a
child process that exits without destructors before/after rename. Restart loads
exactly the previous or new complete file, and a staging file is never parsed.
The revocation watcher is driven by `SteppingBackend`: revoke+grant coalescing,
unrelated grants, admission loss, transport close, and authorization-baseline
races are deterministic. Remote-shell tests cover deny-after-revoke and
in-flight-session continuation.
