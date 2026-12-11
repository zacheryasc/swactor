# Peering Verification — Gap Register

Status: maintained with the `distributed-peering` evidence set. Counts are an
evidence snapshot; re-verify them before quoting a release claim. `CONTRACT.md`
is normative for scope and non-claims; `obligations.md` is the authoritative
per-guarantee ledger.

Evidence scope: model-oracle conformance, not a mechanized Rust-to-Lean
refinement proof. This register records the remaining production-conformance
and oracle-surface gaps, not just proof gaps.

Closed by the current evidence set: **G2–G3, G5, G7–G9, G12–G18, G22–G23**. Open: **G1,
G4, G10–G11, G19–G21**. Boundary: **G6**. P0 count remains **0**.

## Priority model

| Priority | Meaning |
|---|---|
| **P0** | Known authorization bypass or false safety claim in a shipped path. |
| **P1** | Blocks an end-to-end “verified implementation” claim; close before relying on the proof for production. |
| **P2** | Material assurance gap on reachable behavior; schedule before broad rollout. |
| **P3** | Safe over-approximation, documented boundary, or low-risk residual. |

## P1 — blocks the strong claim

| ID | Status | Gap | Evidence / exit criterion |
|---|---|---|---|
| **G1** | **open** | Rust-to-Lean refinement / production conformance | `Conformance.lean` enumerates all 24 `Spec.Event` constructors; `check.sh` emits `cases/trace.tsv`; `peering_oracle`/`peering_conformance` compare full canonical state; `peering_bfs` replays BFS edges; `peering_trace` replays a real `Access` authority trace; `peering_record_map` replays the exact record map. Still test-local: the `Authority` lifecycle table; mutation score is nightly-gated. | Exit: production lifecycle seam plus G20 gate; model-oracle conformance alone is not a refinement proof. |
| **G2** | **closed** | Native commit failpoints / power loss | `access::tests` injects failure before/after rename and runs child-process crash cuts; restart loads exactly the previous or new complete ACL, and staging files are never parsed. P27/P28 now cite native-fault evidence. |
| **G3** | **closed** | Scheduler interleaving campaign | `SteppingBackend` watcher tests cover revoke+grant coalescing, unrelated grants, admission loss, transport close, and authorization-baseline races; the native concurrency lane exercises real threads and live revocations. |
| **G4** | **open** | `machine/server.rs` coverage | Feature-gated integration exists, but the object is excluded from the default coverage profile. Exit: include the feature and exercise accept/deny/error paths. |
| **G5** | **closed** | Telemetry payload scan | `telemetry_egress` builds network payloads from an explicit allow-list and disables emission on any authority field (`node_status_payload_excludes_local_authority`, `telemetry_egress::tests`); P29 is wire-checked. |
| **G6** | **boundary** | Host-admin containment | P30 / `CONTRACT.md` §3. A root-equivalent host admin can bypass in-process authority; keep explicit in deployment docs unless the threat model changes. |

## P1/P2 — oracle-surface gaps (G19–G21; G22–G23 closed)

| ID | Priority | Status | Gap | Evidence | Exit criterion |
|---|---|---|---|---|---|
| **G19** | P1 | **open** | Lifecycle table is test-local | Production calls `authority::{stream_allowed,session_allowed,revocation_decision}`; `Authority` holds conns/streams/sessions only for the conformance harness. | Production services drive the same lifecycle table, or a seam-equivalence proof/test covers the difference. |
| **G20** | P1 | **closed** | No mutation kill score | `mutants.sh` runs `cargo-mutants` over `Access`, ACL load/document/label validation, the pure authority gates, and record merge; it writes `coverage/mutation-report.json` and the nightly workflow enforces `mutation.kill_score = 100`. The final ACL campaign (`MUTANTS_TARGET=acl`) killed 20 of 20 tested mutants (8 access, 12 authority) with 0 survivors and 0 timeouts; 33 mutants were unviable. The record target remains separately gated. The test-local `Authority` lifecycle table is excluded and tracked by G19. | Closed for production authority surfaces; keep the metric target enforced. |
| **G21** | P2 | **open** | Fuzz vocabulary and retention | The general generator now has 24/24 constructor branches and prepends a directed case that drives every constructor; `oracle-metrics.sh` gates 24/24 retained constructor kinds in the Rust-replayed corpus. The ACL lane retains transitions and minimizes with a self-tested reducer. The general lane now also retains novel `(command, resulting-state)` transitions. Still open: general retained cases are not minimized (the ACL lane's reducer is self-tested but not wired into general fuzz). | 24/24 event kinds reachable (met); transition retention (met); minimized general regressions; keep the ratchet enforced. |
| **G22** | P1 | **closed** | Production trace replay | `Access::authority_trace` records grant/revoke/drop and allow/admit/authorize decisions from the real store; `peering_trace` renders them as the shared case language, replays through `ReplayMain.lean`, and writes `coverage/trace-report.json`. The gate enforces zero mismatches. | Closed. |
| **G23** | P2 | **closed** | Record-map tie differential | `peering_record_map` constructs equal-revision records with distinct signatures, compares the full `(node, revision, tie, valid)` map against `MapDiffMain.lean`, and writes `coverage/peer-map-report.json`; the gate enforces zero mismatches. Cache pruning remains covered by `PeerRecordStore` unit tests, not this map differential. | Closed for the tie map; cache pruning stays in store tests. |

## P2 — material coverage gaps

| ID | Status | Gap | Current coverage / evidence | Exit criterion |
|---|---|---|---|---|
| **G7** | **closed** | `peer_record_actor.rs` live runtime paths | `fuzz_ir/records_actor` drives the real actor through `SteppingBackend` for membership sync/snapshot, gossip announce, flood, resign, and budget drops (`dispatch_and_actor_languages`, `oversized_gossip_batch_is_dropped_by_the_live_actor`); the actor-wide and per-sender budgets are unit-tested (`spoofed_senders_share_one_actor_wide_gossip_budget`, `per_sender_and_batch_ceilings_are_enforced`). Aggregate profile: 91.8% lines, 69.0% branches. | Live actor campaign covering snapshot/announce/flood/resign |
| **G8** | **closed** | `admin.rs` operator mutation surface | `fuzz_ir/admin` drives load/grant/revoke/drop/peers/status against a real ACL and peer map; branch tests cover malformed envelopes, wrong-type and missing fields, oversized responses, seed/blocked de-duplication, and list omissions (`admin_language_campaign`, `malformed_envelopes_and_oversized_responses_are_rejected`, `peers_skip_seed_duplicates_and_report_list_omissions`). Aggregate profile: 98.0% lines, 96.2% branches. | Branch-level tests for all admin request/response and error paths |
| **G9** | **closed** | `file_copy.rs` | `file_copy::tests` covers gate denial before any file effect, partial-body abort preserving the old file, complete upload/download publication, idle-progress extension, relay round trips, and relay error/disconnect paths (`serve_denies_before_any_file_effect`, `serve_abort_after_partial_body_keeps_the_old_file`, `serve_put_and_get_move_only_complete_payloads`, `relay_put_and_get_round_trip_local_copy_clients`, `relay_rejects_invalid_member_response_and_client_disconnect`). Aggregate profile: 82.1% lines, 81.2% branches. | Denial, partial-write, abort, and resume paths tested |
| **G10** | **open** | `remote_shell.rs` OS containment | Containment branches remain test-only on this host. | Platform matrix or explicitly limited host support |
| **G11** | **open** | `peer_store.rs` cache behavior | Cache validation and deterministic pruning are adapter-tested; branch coverage remains partial. | Corrupt/foreign/oversize cache and pruning tests |
| **G12** | **closed** | Liveness / convergence | `Liveness.lean` proves duplicate-delivery stabilization and a tick-only non-progress witness; unconditional liveness and global convergence remain explicit non-claims (`CONTRACT.md` §6, `LIVE-BOUNDARY`). | Documented non-claim plus stabilization theorem |
| **G13** | **closed** | Historical authorization witness | `History.granted_stream_start_authorized` and `History.live_session_start_authorized` recover the ACL snapshot at a successful start (`AUTH-HISTORY`). | Ghost-history invariant or trace-level authorization theorem |

## P3 — closed boundaries

| ID | Residual | Handling | Evidence |
|---|---|---|---|
| **G14** | BFS `(3,4,2,2,2)` closure | The finite checker must refuse `closure=true` whenever a state cap or timeout fires. A capped PR-lane run and the nightly `(3,4,2,2,2)` run assert exit non-zero plus `closure=false`; unbounded safety is `WF.trace_invariant`. | `CheckBFS.lean` `BFS.run`/`bfsMain`; `check-bfs.sh` `PEERING_BFS_EXPECT_INCOMPLETE`; `ci.sh` cap lane; nightly workflow |
| **G15** | F17 spoofed `from` / `except` target | Per-sender budgets are a fairness hint only. The actor-wide budget accumulates across claimed senders, so a spoofed `from` cannot reset flood accounting; a spoofed `except` can delay convergence and a snapshot repairs it. | `PeerRecordActor::global_limited`; `records_actor` seed cases; `spoofed_senders_share_one_actor_wide_gossip_budget`; `MAP-BOUND` |
| **G16** | F6 whole-connection close | Accepted safe over-approximation of per-session cancellation. Revocation closes the connection even when another capability remains; an active effect may finish. | `CONTRACT.md` §3; `concurrency_partial_revoke_closes_the_whole_connection`; `AUTH-CONNGATE` |
| **G17** | F18 blocked records as hints | Records never authorize and are never consulted for dialing. Admission and the dial set come from `Access::{is_admitted,admitted}` (grants ∪ seeds minus blocked); telemetry also filters records by admission. A blocked key’s valid record may remain a status/cache hint. | `CONTRACT.md` §5; `DISTRIBUTED_PEERING_SPEC.md` MAP-10; `access.rs` `admitted`; `telemetry.rs` membership filter; `MAP-NONAUTH` |
| **G18** | Protocol constants (`MAX_PEERS`, `MAX_RECORDS`) | Protocol design choice, not an induction limitation. The model and Rust use the same ceilings; bound preservation is proved (`Acl.WF`, `RecordMap.nodes_bound`), and runtime enforcement is tested. | `Basic.lean` constants; `access.rs`/`peer_record.rs` constants; `runtime_peer_and_blocked_bounds_are_enforced`; `store_caps_new_records_and_self_insert_is_monotone` |

## Remaining sequencing

1. **G19** — production lifecycle seam; blocks the strong conformance claim.
2. **G20** — keep the nightly mutation gate enforced at zero survivors for the scoped production surfaces.
3. **G21** — fuzz transition coverage and shrinking.
4. **G4, G10–G11** — machine coverage, platform containment, and cache branches.
5. **G14–G18, G22–G23** — closed; maintain as documented boundaries/tests. Re-open only if the threat model or declared constants change.

## What is not a gap

- The unbounded `WF.step` / `WF.trace_invariant` induction is complete for the modelled safety invariant.
- `Classical.choice` in the audit is a standard Lean axiom, not an unproved assumption.
- Missing coverage is realization evidence, not a proof obligation. Missing production conformance is the open obligation (G1, G19–G21); the current oracle is conformance evidence, not refinement.
