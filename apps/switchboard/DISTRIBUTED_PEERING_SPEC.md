# Switchboard Distributed Peering & Local Authority — Spec

**Status:** APPROVED; first implementation on `distributed-peering`  
**Target:** `apps/switchboard`  
**Path:** `apps/switchboard/DISTRIBUTED_PEERING_SPEC.md`  
**Supersedes:** operator-authority rules in `SWITCHBOARD_SPEC.md` §1, §2, §4, §6, §8  
**Verification:** `apps/switchboard/verification/SessionAuthority.lean`

## 0. Scope

| In scope | Out of scope |
|---|---|
| Per-node ACL and capability authorization | Global ACL / consensus / leader election |
| Signed, gossip-distributed peer map | Public DHT or external directory service |
| Removal of the operator role | Myelin run/workload orchestration |
| Local control and names on every node | Remote ACL administration |
| Telemetry, copy, machine authorization | Key rotation, invitations, group ACLs (deferred) |
| Config/contract/test changes | Migration from `operator_public_key` (none) |

## 1. Terms

| Term | Definition |
|---|---|
| Node | One Switchboard daemon with one persistent Ed25519 identity |
| Node ID | Public key; canonical text is the value printed by `switchboard identity` |
| Capability | One authorized operation class |
| ACL | Node-local map `Node ID → {label, caps}` plus `blocked` |
| Admitted | Node ID is in the ACL or bootstrap seeds, and not blocked |
| Seed | Bootstrap peer admitted for map exchange only; no capabilities |
| Peer record | Self-signed, revisioned node advertisement |
| Map | Set of peer records known to a node |
| Status | Local transport observation for a peer |
| Local user | OS user owning the daemon process and local control endpoint |

## 2. Authority model

| Layer | Writer | Consistency | Authorizes? |
|---|---|---|---|
| ACL (`access.json`) | Local same-user IPC only | Immediate, durable, single-writer | **Yes — sole authority** |
| Peer map (`peer-records.json`) | Gossip + local cache | Eventually consistent, revisioned | **No** |
| Status | Local transport observations | Ephemeral | **No** |
| Names (`names.json`) | Local same-user IPC only | Immediate, durable | **No** |

| ID | Requirement |
|---|---|
| AUTH-1 | Every remote operation MUST be authorized by the local ACL using the authenticated QUIC key and the operation's capability. |
| AUTH-2 | Map records, roster hints, advertised names, labels, status, and seeds MUST NOT authorize any operation. |
| AUTH-3 | Grants MUST NOT be delegated, forwarded, or used as evidence on another node. |
| AUTH-4 | There MUST be no global authority, quorum, leader, or consensus in the protocol. |
| AUTH-5 | Transport admission MUST use the same admitted key set as the ACL; open admission mode MUST NOT exist. |
| AUTH-6 | Default MUST be deny: absent ACL entry, absent capability, or blocked key → deny. |
| AUTH-7 | Capabilities MUST be orthogonal; no capability implies another. |
| AUTH-8 | Shell/exec and copy MUST be checked per stream/request. Telemetry and machine are checked when the connection is accepted, and a watcher MUST close the connection if the capability or admission is later removed. |
| AUTH-9 | Revocation MUST deny new operations and cancel matching live sessions. Closing the whole connection is an accepted safe over-approximation. |
| AUTH-10 | A remote operation on node B is authorized only by B's ACL entry for the requester. A's ACL entry for B enables transport/dialing, not authority over B. |

### 2.1 Directionality

| Action | Requires |
|---|---|
| A dials B | B admits A **and** A's ACL contains B |
| A opens shell/exec on B | B grants A `shell` |
| A uploads/downloads to B | B grants A `copy` |
| A reads B's live telemetry | B grants A `telemetry` |
| A controls B's machine resources | B grants A `machine` |
| A receives B's peer-map records | B admits A |
| A commands C through B | Not permitted; no proxying or delegation |

## 3. Local ACL

### 3.1 File

Path: `<state>/access.json`  
Mode: owner-only (`0600`; platform equivalent on Windows)  
Signing: none; file ownership + same-user IPC are the trust boundary.

```json
{
  "version": 1,
  "node": "<self-node-id>",
  "peers": {
    "<peer-node-id>": {
      "label": "thinkpad-t480",
      "caps": ["shell", "copy", "telemetry", "machine"]
    }
  },
  "blocked": ["<peer-node-id>"]
}
```

| ID | Requirement |
|---|---|
| ACL-1 | `version` MUST be `1`; unknown versions MUST refuse startup. |
| ACL-2 | `node` MUST equal the local identity; mismatch MUST refuse startup. |
| ACL-3 | Unknown fields or capability strings MUST refuse startup. |
| ACL-4 | `blocked` and `peers` keys MUST be disjoint; overlap MUST refuse startup. |
| ACL-5 | Every entry in `peers` is admitted, even with an empty `caps` array. |
| ACL-6 | `caps` MUST be unique and sorted; `blocked` MUST be unique and sorted. The implementation deserializes both into `BTreeSet`, so unsorted/duplicate JSON is normalized rather than rejected. |
| ACL-7 | A missing `access.json` is an empty ACL. A corrupt file MUST refuse startup. |
| ACL-8 | ACL changes MUST be committed atomically and durably before becoming effective in memory. A failed commit MUST leave memory unchanged. |
| ACL-9 | The ACL MUST NOT be distributed, replicated, cached by peers, or included in telemetry. |

### 3.2 Capabilities

| Capability | Operations | Notes |
|---|---|---|
| `shell` | `connect`, `exec` | Process creation as the daemon user; root on `--host-admin` |
| `copy` | `cp` upload/download | No process creation; still arbitrary user-file write |
| `telemetry` | Live telemetry reads, wire-sample actions | No process creation |
| `machine` | Machine resource create/exec/terminate | Feature-gated; process creation |

### 3.3 Local commands

| Command | Effect |
|---|---|
| `switchboard grant NODE [--caps C,...] [--label L]` | Admit NODE; add/replace caps; clear NODE from `blocked` |
| `switchboard revoke NODE [--caps C,...]` | Remove listed caps, or all caps if omitted; keep admission |
| `switchboard drop NODE` | Remove admission, add to `blocked`, close connections, cancel sessions |
| `switchboard peers` | Show ACL entries, known records, and local status |
| `switchboard status` | Show self identity, name, control endpoint, ACL/map counts |
| `switchboard forget-name NAME` | Remove a local alias |

| ID | Requirement |
|---|---|
| CLI-1 | ACL commands MUST be idempotent. |
| CLI-2 | ACL commands MUST be available only through the local same-user control endpoint. |
| CLI-3 | ACL changes MUST take effect before the command returns. |
| CLI-4 | `grant` MUST NOT grant capabilities not explicitly named. |
| CLI-5 | `drop` MUST be sticky: a seed or later gossip MUST NOT re-admit the blocked key. |
| CLI-6 | A remote peer with `shell` may run the local CLI; this is shell's power, not a remote ACL API. |

## 4. Bootstrap

Path: `bootstrap.json` beside the executable.

```json
{
  "version": 2,
  "relay_url": "https://relay.example.com/",
  "dashboard": { "bind": "127.0.0.1:9091" },
  "peers": ["<seed-node-id>", "<seed-node-id>"]
}
```

| ID | Requirement |
|---|---|
| BOOT-1 | `version` MUST be `2`. Version 1 or missing MUST refuse startup. |
| BOOT-2 | `operator_public_key` MUST NOT exist; its presence MUST refuse startup. |
| BOOT-3 | `peers` entries are seeds: admitted for map exchange, no capabilities, not persisted to `access.json`. |
| BOOT-4 | Effective admission = `access.json peers ∪ bootstrap.peers \ blocked`; blocked wins. |
| BOOT-5 | `peers` MUST be unique, sorted, and at most 64 entries. |
| BOOT-6 | `relay_url` absent = public iroh discovery; present = custom relay. Certificate verification MUST remain enabled. |
| BOOT-7 | Installers MUST write version 2. No legacy installer path is required. |

## 5. Distributed peer map

### 5.1 Record

```json
{
  "version": 1,
  "node": "<node-id>",
  "revision": 7,
  "relay_url": "https://relay.example.com/",
  "direct_addrs": ["192.0.2.10:4433"],
  "label": "thinkpad-t480",
  "issued_at_unix_ms": 1796911428715,
  "signature": "<ed25519-signature>"
}
```

Signature covers the canonical serialized payload of all fields except `signature`. Verification uses `node`.

| ID | Requirement |
|---|---|
| MAP-1 | Every record MUST be self-signed by its `node` key. |
| MAP-2 | Every merge MUST verify the signature; invalid records MUST be dropped without affecting the ACL or connection. |
| MAP-3 | Merge order: higher `revision` wins; equal revisions use the lexicographically smaller signature byte string; lower revisions are ignored. A verified self record with a higher revision drives `revision + 1` re-signing. |
| MAP-4 | `issued_at_unix_ms` is informational only; it MUST NOT affect merge, expiry, or admission. |
| MAP-5 | A local record MUST be regenerated when label, relay, or addresses change; revision MUST increase. |
| MAP-6 | On receiving a self-record with a higher revision, the node MUST adopt `revision + 1`, re-sign its current local fields, and announce. |
| MAP-7 | A record MUST be at most 4 KiB; `label` ≤128 UTF-8 bytes; `relay_url` ≤256 bytes; `direct_addrs` ≤8. |
| MAP-8 | The map MUST hold at most 256 records. Excess records MUST be dropped deterministically. |
| MAP-9 | Records MUST NOT contain capabilities, grants, blocked keys, or names bindings. |
| MAP-10 | A blocked key's records MUST NOT be dialed or used for authorization. They MAY remain in the cache as non-admitted hints and be shown by `peers`; a pinned-name resolution still probes only admitted peers. |

### 5.2 Persistence

Path: `<state>/peer-records.json`  
Role: cache only; not authority.

```json
{
  "version": 1,
  "node": "<self-node-id>",
  "self_revision": 7,
  "records": [ "<PeerRecord>" ]
}
```

| ID | Requirement |
|---|---|
| MAP-11 | Missing, corrupt, foreign-node, or invalid-record map files MUST start an empty map, log the condition, and continue startup. |
| MAP-12 | Map writes SHOULD be atomic; write failure MUST NOT fail requests or affect the ACL. |
| MAP-13 | Startup MUST validate every cached record and drop invalid entries. |
| MAP-14 | Map contents MUST survive restart except for invalid/corrupt entries. |

### 5.3 Dissemination

Transport: existing authenticated actor bridge; no new ALPN and no central service.

| Message | Direction | Payload | Bound |
|---|---|---|---|
| `PeerSnapshot` | On each transport connect to an admitted peer | Full map | ≤64 KiB, ≤256 records |
| `PeerAnnounce` | On local record change or newly merged winner | One record | ≤4 KiB |

| ID | Requirement |
|---|---|
| MAP-15 | Both sides of a newly connected admitted peer MUST send their snapshots. |
| MAP-16 | A merged winner MUST be announced to admitted connected peers except the sender. |
| MAP-17 | Receivers MUST rate-limit to 64 records/second/peer; excess MUST be dropped. |
| MAP-18 | There MUST be no periodic gossip timer; reconnect snapshots repair lost announcements. |
| MAP-19 | Roster/join hints MAY be retained for status, but MUST NOT cause a dial to a key absent from the admitted set. |

### 5.4 Status and names

| ID | Requirement |
|---|---|
| MAP-20 | Status MUST be local: `connected`, `connecting`, `unreachable`, or `unknown`. No global liveness claim. |
| MAP-21 | Names MUST remain local aliases per node, scoped to the node's own identity. Peer-record labels are untrusted hints. |
| MAP-22 | Name resolution MUST probe only admitted peers and MUST preserve existing TOFU/ambiguity rules. |
| MAP-23 | A map record for a non-admitted key MAY be displayed as "known, not admitted"; it MUST NOT be dialed. |
| MAP-24 | Telemetry served over the network MUST NOT expose the ACL, blocked list, or names bindings. The node-status projection carries transport, membership, and peer-map observations only; JSON egress drops any record naming an authority field. |

### 5.5 Names file

Path: `<state>/names.json`

```json
{
  "version": 1,
  "node": "<self-node-id>",
  "names": { "laptop": "<node-id>" }
}
```

| ID | Requirement |
|---|---|
| NAME-1 | `node` MUST equal the local identity; mismatch MUST refuse startup. |
| NAME-2 | Corrupt names state MUST refuse startup; it MUST NOT silently reset bindings. |
| NAME-3 | `forget-name` MUST remain idempotent and MUST NOT revoke access. |

## 6. Operation authorization

| ALPN / stream | First operation | Capability | Check point |
|---|---|---|---|
| `swactor/shell/1,2` | `Describe` | none beyond admission | stream dispatch |
| `swactor/shell/1,2` | terminal / `exec` | `shell` | before process launch |
| `swactor/shell/1,2` | `CopyPut` / `CopyGet` | `copy` | before file access |
| telemetry | pull / sample | `telemetry` | before read or sample work |
| machine | machine request | `machine` | before resource action |

| ID | Requirement |
|---|---|
| OP-1 | Admission to transport MUST NOT imply any capability. |
| OP-2 | A connection carrying multiple streams MUST enforce capability per stream. |
| OP-3 | The target member ID in a request MUST match the receiving node; mismatch MUST deny. |
| OP-4 | A denied request MUST produce an explicit error/close and MUST NOT create a process, file, or telemetry work. |
| OP-5 | Session state MUST bind the authenticated remote key, capability, and logical request. |
| OP-6 | Revocation MUST cancel sessions whose `(key, capability)` is no longer granted. Cancellation does not undo already-performed effects. |
| OP-7 | Transport failure and revocation MUST NOT replay a command or file operation. |
| OP-8 | Existing shell/copy/machine/telemetry wire frames SHOULD remain unchanged; only authorization semantics change. |
| OP-9 | Fleet-wide actions are N independent requests with per-peer outcomes; no distributed transaction or global order. |

## 7. Node behavior

### 7.1 Startup

| Step | Behavior |
|---|---|
| 1 | Load/create identity key |
| 2 | Validate `bootstrap.json` v2 |
| 3 | Load ACL; missing = empty; corrupt = fail |
| 4 | Load names; missing = empty; corrupt = fail |
| 5 | Load map cache; corrupt = empty + log |
| 6 | Build admitted set = ACL ∪ seeds \ blocked |
| 7 | Bind local control endpoint |
| 8 | Populate transport admission from admitted set |
| 9 | Start peer-directory actor and map snapshot exchange |
| 10 | Start lifecycle joins for admitted peers |
| 11 | Start shell/copy/telemetry/machine services with authorizer |

| ID | Requirement |
|---|---|
| SVC-1 | Local control MUST exist on every node. |
| SVC-2 | One daemon per OS user per host; the control endpoint MUST be a fixed per-user path, not keyed by node role. |
| SVC-3 | Local control MUST authenticate same-user peer credentials; other users MUST be denied. |
| SVC-4 | Names and target resolution MUST exist on every node, scoped to self. |
| SVC-5 | Startup/status output MUST NOT contain `operator` or `member` roles. |
| SVC-6 | No code path may branch on identity equality with a configured operator key. |

### 7.2 Grant / revoke transaction

```
CLI -> local IPC -> validate candidate ACL -> atomic commit -> swap snapshot
    -> update transport admission -> schedule joins for new peers
    -> cancel sessions for removed caps -> reply
```

| Failure | Result |
|---|---|
| Validation fails | No change |
| Commit fails | No change; explicit error |
| Session cancel fails | New streams still denied; log error; drop closes connection |

### 7.3 Inbound request

```
QUIC authenticated key
  -> key admitted? no: close "admission denied"
  -> ALPN accepted
  -> stream first frame
     -> Describe: return name/version
     -> shell/exec: cap shell? no: deny
     -> copy: cap copy? no: deny
     -> telemetry: cap telemetry? no: close
     -> machine: cap machine? no: close
```

## 8. Orchestration removal

| Concern | Current | New |
|---|---|---|
| Authority config | `Bootstrap.operator_public_key` | Removed; ACL + seeds |
| Remote auth check | `peer == operator` | `Authorizer::allows(peer, cap)` |
| Transport admission | Operator open; members allow operator | All nodes: ACL ∪ seeds; deny by default |
| Local control | Only operator; socket keyed by operator | Every node; fixed per-user socket |
| Names | Only operator; scoped to operator | Every node; scoped to self |
| Peer discovery | Roster dials; operator hub | Signed map hints; dial admitted only |
| Telemetry | Operator pulls; members serve operator | Any node may pull from peers granting `telemetry`; every node serves |
| Machine | Operator-only client/server | Any node; `machine` cap |
| Dashboard | Operator fleet view | Per-node local view; optional collection |
| Lifecycle | `is_operator` echo gate | Local config; no role |
| Status JSON | `operator_public_key`, `role` | `self_node`, local peer view |

### 8.1 Code map

| File | Change |
|---|---|
| `apps/switchboard/src/bootstrap.rs` | v2 schema; remove `operator_public_key` |
| `apps/switchboard/src/access.rs` | **New**: ACL types, load/commit, `Authorizer`, admission view |
| `crates/distribution/src/peer_record.rs` | **New**: signed record, payload, verify, merge |
| `crates/distribution/src/peer_record_actor.rs` | **New**: snapshot/announce actor |
| `crates/distribution/src/messages.rs` | Register peer-directory codec tags |
| `apps/switchboard/src/cluster.rs` | Wire peer-directory actor; admission from ACL; remove operator assumptions |
| `apps/switchboard/src/main.rs` | Remove `is_operator`; authorizer; seeds; every-node control/names; status output |
| `apps/switchboard/src/remote_shell.rs` | Authorizer; per-stream checks; names on every node |
| `apps/switchboard/src/file_copy.rs` | `copy` authorization path |
| `apps/switchboard/src/telemetry.rs` | Remove operator; local collector policy |
| `apps/switchboard/src/telemetry_access.rs` | `telemetry` capability; no pinned peer |
| `apps/switchboard/src/machine/server.rs` | `machine` capability; no operator |
| `apps/switchboard/src/machine/client.rs` | Any local node; target passed per call |
| `apps/switchboard/src/local_control.rs` | Fixed per-user endpoint; grant/revoke/drop/status commands |
| `apps/switchboard/src/names.rs` | Scope to self key; every node |
| `apps/switchboard/src/lifecycle.rs` | Remove `is_operator`; join admitted set |
| `apps/switchboard/src/linux_service.rs` | Validate bootstrap v2; host-admin checks |
| `apps/switchboard/src/windows_service.rs` | Validate bootstrap v2; service state |
| `apps/switchboard/SWITCHBOARD_SPEC.md` | Update §1, §2, §4, §6, §8 |
| `apps/switchboard/verification/SessionAuthority.lean` | Generalize pinned operator to `(key, capability)` grants |

## 9. Security and limits

| Threat | Effect | Mitigation |
|---|---|---|
| Forged peer record | Spoof address/label, redirect dials | Ed25519 self-signature; verify every merge; map never authorizes |
| Forged label/name | Wrong TOFU binding | Labels are hints; probe admitted peers; ambiguity error; local pins |
| Revoked key keeps session | Continued access | Per-stream ACL check; revoke cancels matching sessions/connections |
| Compromised key with `shell` | Root on granting nodes | Default deny; least privilege; per-device keys; prompt `drop` |
| Unknown key connects | DoS / probing | Transport admission deny by default; no open mode |
| Record flood | Memory/CPU | 4 KiB/record, 256 records, 64 KiB snapshot, 64 records/s/peer |
| Stale record replay | Stale endpoint | Revision merge; lower revision ignored |
| Clock skew | Wrong merge | Revision only; time informational |
| ACL copied between nodes | Wrong grants | `node` binding; fail closed |
| Map/roster causes unadmitted dial | Unsolicited connections | Dial set = admitted set; rosters are status hints |
| Telemetry leaks ACL | Grant disclosure | Network telemetry excludes ACL/blocked/names; local dashboard only |
| Local attacker | Full control | Out of scope; same OS user is the authority |

| Limit | Value |
|---|---|
| Seeds | 64 |
| ACL peers | 256 |
| Blocked keys | 256 |
| Map records | 256 |
| Record size | 4 KiB |
| Snapshot size | 64 KiB |
| Announce rate | 64 records/s/peer |
| Label | 128 UTF-8 bytes |
| Relay URL | 256 bytes |
| Direct addresses | 8 |
| Shell connections per peer | 16 (existing) |
| Concurrent copies | 8 (existing) |
| Telemetry collectors | existing `MAX_COLLECTORS` |

## 10. Failure behavior

| Condition | Behavior |
|---|---|
| ACL missing | Start with empty ACL |
| ACL corrupt / version / node mismatch / unknown cap | Refuse startup; explicit error |
| Bootstrap missing / invalid / version 1 / operator field | Refuse startup; explicit error |
| Names corrupt / node mismatch | Refuse startup; no silent reset |
| Map missing / corrupt / foreign node | Start empty; log |
| Invalid incoming record | Drop; keep connection and ACL |
| Oversized snapshot/announce | Reject; rate-limit; no ACL impact |
| ACL commit failure | No memory change; CLI error |
| Map write failure | Log; keep memory; retry on next change |
| Peer offline | Local status; retry while admitted; other peers unaffected |
| Unknown inbound key | Close "admission denied" |
| Admitted key lacks capability | Deny operation; other capabilities unaffected |
| Revoke while session active | Cancel matching sessions; new operations denied |
| Node restart | Keys/ACL/names/map reload; no operator config |
| State lost, identity kept | Empty ACL = deny; map relearns; self-record revision adopts observed+1 |
| State and identity lost | New node ID; must be granted again |

## 11. Compatibility

| ID | Requirement |
|---|---|
| COMP-1 | There is no migration from `operator_public_key`. Version 1 bootstrap MUST fail with guidance. |
| COMP-2 | Existing node identity keys SHOULD be preserved; node IDs remain stable. |
| COMP-3 | Existing shell/copy/machine/telemetry wire frames SHOULD remain; authorization changes only. |
| COMP-4 | Mixed-version fleets are unsupported. Upgrade all nodes or use SSH fallback. |
| COMP-5 | `--host-admin`, `--machine-config`, `--name`, `--relay`, `--state`, `--peer`, and `--dashboard-port` remain node-local options. |
| COMP-6 | The first node starts with empty peers; subsequent nodes are added by granting their printed node ID on each existing node. |

## 12. Verification

### 12.1 Model

| Model | Change |
|---|---|
| `verification/peering/Session.lean` | Generalizes the pinned-operator predicate to `(key, capability)` and adds an explicit revoke transition; the original `SessionAuthority.lean` gate remains and is still run by `cargo xtask check-switchboard-session`. |
| `verification/peering/Copy.lean` | Adds the `copy` capability premise before the existing `FileCopy.lean` publication model; `FileCopy.lean` already accepts an abstract admission boolean and needs no rewrite. |
| New record model | Merge confluence: revision/tie ordering converges independent of arrival order; invalid signatures never enter the map |

### 12.2 Test matrix

| ID | Setup | Expected |
|---|---|---|
| P1 | A/B mutual `shell` | A→B exec exact stdout/exit |
| P2 | A grants B `copy` only | B shell A denied; copy works |
| P3 | A grants B `telemetry` only | B pulls telemetry; shell denied |
| P4 | A-B-C; B admits A/C; A does not admit C | A learns C record; A cannot dial C |
| P5 | B sends forged record for C | A drops record; connections unaffected |
| P6 | Old revision / equal revision | Merge stable and deterministic |
| P7 | Revoke B on A during B shell | Session canceled; new shell denied |
| P8 | Drop B | Connection closed; blocked; seed cannot re-admit |
| P9 | Restart with ACL/map/names | State persists; node ID unchanged |
| P10 | Corrupt map file | Starts empty; ACL intact |
| P11 | ACL node mismatch | Startup refused |
| P12 | Local IPC from another user | Denied |
| P13 | Partition / rejoin | No cross-impact; map converges |
| P14 | Bootstrap v1 / operator field | Startup refused |
| P15 | A grants B `machine` | Machine action works; without cap denied |
| P16 | Two peers advertise same label | Ambiguous; pinned name works |
| P17 | Self-record revision lost | Node adopts observed+1 and re-announces |
| P18 | Record flood | Bounded; peer rate-limited; ACL unchanged |
| P19 | Telemetry payload inspection | No ACL/blocked/names leakage |
| P20 | Existing shell/copy/machine wire tests | Frames unchanged; only auth results differ |

### 12.3 Checks

| Gate | Command |
|---|---|
| Unit/integration | `cargo test -p switchboard -p distribution` |
| Model | `cargo xtask check-switchboard-session` |
| Lint/format | `cargo fmt --check`, `cargo clippy -p switchboard -p distribution --all-targets` |
| Native fleet | existing `TESTING.md` reliability harness, updated for ACL |
| Fuzz | existing `fuzz_ir` names/lifecycle/IPC targets + new ACL/record merge targets |

## 13. Deferred

| Item | Reason |
|---|---|
| Invitations / introducer signatures | Explicit grants + SSH are sufficient for a personal fleet |
| Group ACLs | Local convenience; no protocol need |
| Capability expiry | Adds clock/revocation complexity |
| Global ACL replication | Violates local authority |
| Key rotation | Use a new identity and re-grant |
| Record tombstones / GC | Bounded map; offline records are valid hints |
| Public DHT / external directory | iroh discovery + gossip suffices |
| Remote ACL administration | Shell already grants that power; no separate API |

## 14. Locked decisions

| Decision | Choice |
|---|---|
| ACL scope | All remote surfaces: `shell`, `copy`, `telemetry`, `machine` |
| Admission | Explicit ACL entries + bootstrap seeds; no open mode |
| Introductions/invites | Deferred |
| Legacy | None; SSH fallback |
| Revocation | Cancels matching live sessions |
| Telemetry collection | Demand-driven/local config; no privileged collector |
| Names | Local aliases; advertised labels are hints |
| Map authority | Hints only; never authorization |
