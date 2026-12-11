# Peering Obligation Ledger

Legend: **P** universal Lean proof, **B** bounded exhaustive, **O** shared oracle
case, **A** Rust adapter/unit test, **F** fuzz/fault. Status is one of
`proved`, `checked` (bounded/adapter evidence, not a universal theorem), or
`boundary` (declared non-claim).

| Guarantee | Lean evidence | B/O | Rust / F | Status |
|---|---|---|---|---|
| `AUTH-DENY` | `Guarantees.allows_false_iff`, `Acl.blocked_not_allows` | B, O | ACL unit tests | proved |
| `AUTH-EXACT` | `Invariants.start_stream_evidence`, `effect_session_evidence`; `Authority.start_stream_requires_allows` | B, O | capability matrix tests | proved at authorizing event |
| `AUTH-ORTH` | `Guarantees.grant_orthogonal`, `Acl.grant_allows_self_some` | B, O | exact-capability tests | proved |
| `AUTH-ADMIT` | `Admission.admission_not_capability`, `Guarantees.admit_not_allows` | B, O | seed admission tests | proved |
| `AUTH-TARGET` | `Authority.start_stream_requires_target`, `start_session_requires_target`, `Invariants.effect_session_target` | B, O | wrong-target cases | proved |
| `AUTH-NODELEG` | `Guarantees.no_proxy_step` | B | two-node denial tests | proved |
| `AUTH-LOCAL` | `Invariants.hint_event_frame`, `snapshot_frame`, `announce_frame`, `resign_frame`, `name_frame`; local mutations are the only ACL writers | B | local IPC tests | proved for hint frames; mutation exclusivity by construction |
| `AUTH-SELF` | `Acl.WF.node_not_blocked`, `Guarantees.self_grant_refused`, `self_drop_refused` | B, O | `self_block_is_rejected_at_load`, self-mutation tests | proved |
| `AUTH-BLOCKED` | `Acl.blocked_not_allows`, `Guarantees.blocked_wins`, `Invariants.drop_no_new_start` | B, O | drop-block-grant tests | proved immediate deny; sticky across non-grant events by ACL transition |
| `AUTH-DURABLE` | `Store.Durable.*`, `Guarantees.commit_*` | B | native pre/post-rename and power-loss failpoint tests | proved; fault-injected on the real filesystem path |
| `AUTH-RESTART` | `Guarantees.restart_loads_disk`, `loadCorrupt_refuses`, `Acl.WF.empty` | B, O | restart/corrupt/foreign tests | proved for model; adapter tests for I/O |
| `AUTH-BOUND` | `Acl.WF`, `Acl.grant_wf`, `drop_wf`, `RecordMap.nodes_bound` | B | runtime bounds, cache selection tests | proved at both ACL and map ceilings |
| `AUTH-PERSTREAM` | `Invariants.start_stream_evidence`, `Authority.startStream` | B, O | sibling-stream cases | proved |
| `AUTH-CONNGATE` | `Guarantees.conn_gate`, `WF.step`, `WF.trace_invariant`, `AbsState.refreshConns` + `checkWF` | B | telemetry/machine denial tests | proved: gate and watcher closure for every reachable state |
| `AUTH-REVOKE` | `Invariants.revoke_no_new_start`, `drop_no_new_start` | B, O | deterministic watcher/shell revoke tests | proved; scheduler campaign |
| `AUTH-INFLIGHT` | `Invariants.inflight_effect_independent`, `effect_session_evidence` | B | in-flight revoke tests | proved: an effect on a live/granted session does not re-check the ACL |
| `AUTH-HISTORY` | `History.HistoryTrace.ofTrace`, `HistoryOK.ofHistory`, `granted_stream_start_authorized`, `live_session_start_authorized` | B, O | - | proved: every current grant has a historical start witness carrying the ACL snapshot that authorized it |
| `MAP-STABLE` | `Liveness.mergeMap_idem`, `insert_idem`, `announce_idempotent`, `announce_repeat_stable`, `announce_converges` | B | record IR duplicate/announce cases | proved: duplicate valid-record delivery is a whole-state fixed point |
| `LIVE-BOUNDARY` | `Liveness.tick_trace`, `open_stream_not_forced`, `records_unchanged_under_ticks`; `WeakFairStart`, `FairGossip` definitions | B | - | boundary: no unconditional start liveness or global peer-map convergence; fairness is an external assumption |
| `AUTH-NOREPLAY` | `SessionModel.noReplay`, `Authority.start_session_fresh` | B | reconnect tests | proved |
| `AUTH-COPYSCOPE` | `Copy.denied_no_file_effect`, `copy_gate_before_effect` | B, O | copy-denial tests | proved; slot acquisition ordered after gate |
| `AUTH-TELEMETRY` | `Guarantees.conn_gate` | B, O | telemetry gate tests; `node_status_payload_excludes_local_authority`; `telemetry_egress` policy tests | checked: connection gate proved; ACL/blocked/names excluded by the node-status projection and a payload-level wire scan |
| `AUTH-MACHINE` | `Guarantees.conn_gate` | B, O | machine denial tests | checked: feature-gated coverage |
| `SESS-START` | `SessionModel.spawnRequiresAuthorityAndContainment` | B, O | session cases | proved |
| `SESS-ONE` | `SessionModel.noReplay` | B, O | reconnect cases | proved |
| `SESS-CONTROL` | `SessionModel.controlRequiresAuthority` | B, O | session cases | proved |
| `SESS-RELEASE` | `SessionModel.releaseRequiresOwnedEmptyBoundary` | B, O | release cases | proved |
| `SESS-ISO` | `SessionModel.otherSessionUnchanged` | B | multi-session cases | proved |
| `SESS-CLOSE` | existing `SessionAuthority` actor phase theorems | B, O | `cargo xtask check-switchboard-session` | proved by existing gate |
| `SESS-EVIDENCE` | existing `SessionAuthority.completionNeedsEvidence` | B, O | existing gate | proved by existing gate |
| `COPY-PUBLISH` | existing `FileCopy.publishRequiresVerifiedPayload`; `Copy.admit` premise | B, O | copy cases | proved by existing gate plus capability premise |
| `MAP-VERIFY` | `RecordMap.invalid_noop`, `Merge.mergeMap_invalid` | B, O | signature/tamper tests | proved |
| `MAP-ORDER` | `Record.merge_comm`, `better_revision_ge_*` | B | revision/tie tests | proved |
| `MAP-CONFLUENCE` | `Record.merge_comm`, `merge_assoc`, `merge_idem` | B | record proptest/unit tests | proved as key-order laws |
| `MAP-MONOTONE` | `Record.merge_monotone`, `better_revision_ge_*` | B | revision tests | proved |
| `MAP-SELF` | `Merge.resign_monotone`, `resign_unverified`; actor verifies self records | B, O | `invalid_self_records_do_not_drive_resigning` | proved model + adapter helper |
| `MAP-NONAUTH` | `Invariants.hint_event_frame`, `snapshot_frame`, `announce_frame` | B | authority tests | proved: records never mutate ACL/admission |
| `MAP-BOUND` | `RecordMap.nodes_bound`, `Bounds.snapshot_*`, `rate_bound`, `mergeBatch_bound` | B | actor fit tests, cache test | proved; actor-wide budget adds F17 defense |
| `MAP-CACHE` | `Bounds` + `peer_store` deterministic selection | B, O | cache load test | checked: load is adapter-tested; corrupt/foreign starts empty |
| `META-TOTAL` | `Guarantees.step_deterministic`; `step?` is total | all | compile + harness | proved |
| `META-SOUND` | `Step` is defined by `step? = some next` | all | compile | proved definitionally |
| `META-REFINE` | none (explicitly not a refinement proof) | O | `Conformance` all 24 constructors; full canonical trace; BFS edge replay; schema exhaustiveness; production lifecycle trace; real `Access` trace; exact record map | **G1a closed**: production seam conformance; **G1b outside Track E**: mechanized refinement not claimed |
| `META-CLEAN` | no `sorry`; `check.sh` scans; `Audit.lean` prints axioms (only standard `propext`/`Quot.sound` and `Classical.choice`) | - | CI | proved by build gate |
| `META-INDUCTIVE` | `WF.step` over all events; `WF.trace_invariant`; `Guarantees.reachable_*` | B | compile + audit | proved for every reachable state, unbounded peers/records/events |
| `META-BFS` | `CheckBFS.run` exits non-zero on cap/timeout; metrics JSON | B | `check-bfs.sh` cap lane (`PEERING_BFS_EXPECT_INCOMPLETE=1`) | checked at declared bounds; (3,4,2,2,2) reports closure=false; capped refusal is asserted |
| `META-DIFF` | `stepAbs_eq_direct`; depth states checked against closure | B | `check-bfs.sh` differential | checked at declared depth |
| `META-CORE-EQUIV` | `CoreTable.lean` total table over every reachable state × event; `crates/peering-core` pure transcription of `AbsState.step` | B | `tests/peering_core.rs` replays every row; `core-equivalence.sh` drift + injected-mismatch control; `core.equivalence` zero mismatches | checked: bounded core equivalence over the reachable quotient only; production refinement remains outside Track E (G1b) |
| `META-QUOTIENT` | `Represent.representable_sizes`; unbounded safety in `WF.trace_invariant` | B | - | boundary: BFS enumeration is quotient-only; safety is unbounded |
| `META-BOUNDARY` | `Limits.fixed_boundary`, `Represent.boundary_is_declared` | B | - | boundary: no arbitrary peer/record bound |

## Findings

F1-F18 are resolved in `VERIFICATION_SPEC.md` §5. The maintained gap register is
`GAP_REGISTER.md`; G12–G18 and G22–G23 are closed. G13 is the ghost-history invariant
(`AUTH-HISTORY`); G12 is duplicate-delivery stabilization plus an explicit
liveness/convergence non-claim (`MAP-STABLE`, `LIVE-BOUNDARY`); G14–G18 are
documented boundaries. Accepted
boundaries:

- F6: connection close is broader than per-session cancellation; safe.
- F8: ACL JSON canonicalization is explicit; unsorted/duplicate arrays are
  normalized.
- F14: telemetry/machine gate at accept with a watcher; shell/copy per stream.
- F18: blocked records may remain as non-admitted hints; they are never dialed or
  authorized.
- F17: the per-sender rate limit remains a fairness hint; the actor-wide budget
  is the bound. A spoofed `from` can still choose the announce `except` target,
  which only delays convergence; snapshots repair it.

## Rust fuzz languages

`apps/switchboard/src/fuzz_ir/access.rs` drives real ACL load, grant, revoke, drop,
corruption, and restart histories. `apps/switchboard/src/fuzz_ir/records.rs` drives
real signed-record merge, invalid-record rejection, self-resign, and flood
histories. Both are seeded and replayable; the shared stream/authority corpus is
generated by `Fuzz.lean` and replayed by `peering_generated`.

## Known coverage gaps

- `machine/server.rs` is feature-gated and not in the default coverage profile.
- `peer_record_actor.rs` runtime paths are exercised by the live `records_actor`
  campaign (snapshot, announce, flood, resign) and by actor-wide budget unit
  tests; the campaign runs from the switchboard binary.
- `remote_shell.rs` OS containment branches are test-only on this host.
- BFS `(3,4,2,2,2)` exceeds the declared state cap and is recorded as
  `closure=false`; this is a checker budget, not a limit on `WF.trace_invariant`.
- The unbounded invariant proves safety (`WF`), not full functional correctness
  or mechanized Rust refinement. The current evidence is model-oracle
  conformance: every `Spec.Event` constructor, full canonical state per
  command, BFS edge replay, generated schema, a real `Access` authority trace,
  and the exact record map. Production lifecycle conformance and mutation
  scoring are closed for the production seam (G1a, G19–G21); G1b is outside Track E. `Liveness.lean` proves duplicate-delivery stabilization
  and a tick-only non-progress witness; unconditional liveness and global
  peer-map convergence remain explicit non-claims (`CONTRACT.md` §6).
- Historical authorization is proved at the trace level (`AUTH-HISTORY`); it
  does not turn `granted` into a current-ACL predicate.

## Acceptance cases P21-P30

| Case | Evidence | Status |
|---|---|---|
| P21 forged self record | `invalid_self_records_do_not_drive_resigning` | checked |
| P22 snapshot/announce flood | `snapshot_byte_and_record_ceilings_are_enforced`, `global_limited`, `actor_wide_budget_bounds_gossip_from_distinct_claimed_senders`, record IR | checked at actor budget |
| P23 runtime ACL bound | `runtime_peer_and_blocked_bounds_are_enforced` | checked |
| P24 grant vs in-flight request | `inflight_effect_independent`, BFS closure states; deterministic watcher and shell tests | model-checked and scheduler-checked |
| P25 revoke during launch | `revoke_no_new_start`, `inflight_effect_independent`; `revocation_watch_closes_when_revoke_and_grant_coalesce` | model-checked and scheduler-checked |
| P26 sibling shell/copy streams | `cases/streams.cases` `sibling_streams` | oracle-checked |
| P27 commit failure | `Store.Durable.commit_*`; `commit_failure_*`, `power_loss_*` | model-checked and native-fault-checked |
| P28 crash after rename | `Durable.restart_after_fail_after`; `power_loss_after_rename_restarts_the_new_complete_acl` | model-checked and power-loss-checked |
| P29 telemetry payload scan | `node_status_payload_excludes_local_authority`; `telemetry_egress::tests`; egress filter on every JSON live payload | wire-checked |
| P30 host-admin root member | `CONTRACT.md` §3 and plan non-claims | boundary |

Native failpoint injection and the deterministic scheduler campaign are in the
default test lane. A host-admin containment campaign remains outside it; the
model proofs and adapter tests cover the authority ordering.
