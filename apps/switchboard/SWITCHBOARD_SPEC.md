# Switchboard behavior and acceptance contract

This contract covers Switchboard's process/transport adapters. It does not change
the Swactor core delivery contract. `MUST` and `MUST NOT` describe observable
requirements, not a particular queue, thread count, or wire implementation.
Authority and peering are normative in
[`DISTRIBUTED_PEERING_SPEC.md`](DISTRIBUTED_PEERING_SPEC.md); where this file says
"operator" it means the requesting node or CLI, not a protocol role.

## 1. Topology and authority

- Every node has its own persistent private identity and a local `access.json`
  ACL. `bootstrap.json` version 2 lists the relay, dashboard bind, and seed peers;
  it carries no authority and no operator key.
- Omitting `relay_url` selects iroh's public relays and signed public address
  discovery. An explicit `relay_url` (or `--relay URL` override) retains the
  custom-relay fleet path without public discovery. Neither mode changes
  authorization or the shell protocol.
- Installing and starting a node makes it discoverable to its admitted peers.
  It retries while an admitted seed is absent; start order is irrelevant.
- A remote operation is authorized only by the target node's ACL entry for the
  authenticated QUIC key: `shell`, `copy`, `telemetry`, or `machine`.
  Discovery, peer records, advertised names, labels, membership, status, and
  bootstrap seeds NEVER grant any capability.
- Transport admission is the same local admitted key set; there is no open
  admission mode. Missing, corrupt, or foreign authority state fails closed.
- There is no global orchestrator, leader, quorum, or replicated ACL. Fleet
  actions are independent per-peer requests with per-peer outcomes.
- Telemetry authority is a local `telemetry` capability. Any node may serve live
  telemetry to a granted key; no node owns fleet-wide telemetry authority.
  Network telemetry MUST NOT include the ACL, blocked keys, or names bindings.
- Before publishing collected telemetry, Switchboard MUST match the stream's
  node ID to the authenticated peer key and constrain every initial or late
  channel declaration to that stream and lifetime. A mismatch MUST NOT modify
  another source's catalog, frames, or replay position.
- Automatic collectors, concurrent pulls, peer-record maps, and per-stream
  catalogs MUST be bounded. Pull-request and answer-header reads MUST have finite
  deadlines.
- Cross-member application access, a VPN interface, DNS integration, replicated
  controllers, and automatic leader election are outside this contract.

## 2. The device namespace

A namespace is the local node's friendly device names mapped to public node
identities. It is not a filesystem namespace, distributed registry service, or new
crate. The full public node ID is always an unambiguous selector.

- `--name` supplies a discovery/display label; it is not a credential.
- On first successful resolution of an unbound friendly name, the node MUST find
  exactly one reachable admitted matching identity and durably bind that name
  before opening a shell. Multiple matches are an ambiguity error.
- First use is explicitly trust-on-first-use (TOFU), not proof of physical device
  identity. A user requiring a verified first connection uses the independently
  obtained full public node ID. Pinning prevents later substitution; it does not
  authenticate an unknown device's initial label.
- Once bound, a name MUST select only its stored public key. Offline status, a new
  node claiming the same label, a label change, or a node restart MUST NOT
  silently change the binding. Discovery is not consulted to replace that identity.
- `switchboard forget-name NAME` explicitly removes an alias through the private
  same-user local IPC endpoint. It is idempotent, does not revoke a device, and
  does not change existing sessions. The next named connection uses first-use rules.
- A device that loses its private key is a different identity. Reusing its name
  requires the explicit forget operation; ordinary restarts never require this.
- Each node stores bindings in `names.json` under its state directory, scoped to
  its public identity. Changes MUST use a synced, atomic replacement; a failed
  pre-commit write MUST NOT create a memory-only binding. Invalid/foreign persisted
  state is an error, never permission to silently reset trust.
- Peers do not receive this inventory. Peer-record labels are untrusted hints.
  Existing identity keys and telemetry generations are retained; there is no state
  migration or key reset.

## 3. Actor delivery and source truth

Swactor serializes an actor's transitions. It does NOT guarantee message arrival
order, global order, eventual network delivery, or reliable command execution.

- Actor notifications MUST NOT be used as an implicitly ordered byte stream.
- A notification may be delayed or delivered after a newer notification. Consumers
  must read authoritative state or compare source-assigned revisions.
- Required byte order belongs to an explicit stream. It must not be implemented by
  making the generic actor mailbox FIFO or adding per-message handshake machinery.

## 4. Membership, sign-on, and sign-off

The transport connection owner is authoritative for connection generations.
Revisions are assigned where connection changes are observed, before actor delivery.

- A new connection generation supersedes every observation of an older generation.
- A closed/dead observation is terminal within its generation. An old connected/alive
  notification cannot resurrect it; a replacement connection uses a newer generation.
- Duplicate observations are idempotent. Delayed close/leave from a replaced
  connection MUST NOT evict the replacement.
- The membership actor and downstream membership consumers MUST apply the same
  stale-observation rejection. Generating revisions only after unordered arrival is
  insufficient. Classic failure-detector SWIM keeps its separate incarnation rules.
- Disconnect is availability state, not deletion of identity or name bindings.
- After a node restarts or connectivity returns, admitted peers rejoin
  autonomously. Users must not have to send a shell command to trigger recovery.
  No retry may replay a user's previous shell command.
- The signed peer-record map MAY be exchanged with admitted peers. It is a hint:
  it never changes transport admission or operation authority, and a partial map
  is normal.

## 5. Process streams and shell sessions

Each shell or exec QUIC stream owns one process session. `swactor/shell/2`
negotiates independent stream cancellation and permits a client to reuse the
authenticated connection for new sessions to the same target node. The client
retains at most 16 such connections for reuse; eviction does not stop
active sessions. `swactor/shell/1` still uses a dedicated connection per session.
Reconnection starts a fresh session; there is no reattachment or retained output.
Before a request is sent, a closed cached connection may be replaced. After any
request write is attempted, transport failure MUST NOT trigger an automatic retry.

- Each session owns its process and byte streams; shell data never traverses
  actor mailboxes.
- On normal completion, the stream produces successful startup, all accepted
  stdout/stderr bytes, and then the authoritative exit status. A spawn failure
  has one terminal failure and no successful startup.
- Native output admission is bounded. Readers backpressure when the stream is
  full; an actor or async worker MUST NOT wait synchronously for output space.
  Linux pipe sessions read at most one output frame ahead of the transport
  and otherwise backpressure through OS pipes. Native reader sessions queue at
  most 64 chunks of 4096 bytes, plus one pending chunk per reader and OS buffers.
  Control and terminal state do not consume byte slots.
- Delayed/coalesced/reordered actor wake notifications cannot change stream order,
  lose its bytes, duplicate completion, or regress completed process state.
- Piped stdout and stderr remain distinct and byte-exact. Native terminal output
  remains the OS-provided merged PTY/ConPTY byte stream. No global ordering between
  independent stdout and stderr streams is promised.
- Stdin EOF drains previously accepted input and closes stdin without cancelling
  the process. Piped `connect` retains final-command newline completion; direct
  `exec` MUST NOT append, interpret, or otherwise transform stdin bytes.
- Explicit cancellation/disconnect is not normal completion: unread output may be
  discarded to release a blocked producer. It MUST NOT be reported as successful
  delivery of all output. Commands may already have executed; they are never replayed.
- Cancellation/owner teardown is independent of input and output backpressure.
  Retained input handles or a stopped output consumer cannot indefinitely prevent
  process termination and release of owned readers/writers.
- Session cleanup targets only the session's owned process tree. It does not kill
  the requesting node, target node, another session, or unrelated host processes. This ownership
  model is not a sandbox against descendants deliberately escaping OS containment.
- Terminal Ctrl-C is native input, not local session cancellation. Ctrl-] is local
  disconnect and cannot wait behind a backpressured input write. If bounded local
  input admission overflows, disconnect with an explicit error rather than silently
  dropping bytes or blocking the disconnect mechanism.
  The console reader admits at most 16 input/resize events without blocking.
- Normal/error/disconnect paths restore local terminal state. Quiet or long-running
  commands are not failed solely because they produce no output.

### Direct execution

- `switchboard exec DEVICE -- PROGRAM [ARG...]` MUST execute that program with
  the supplied argument boundaries, including empty arguments, without implicit
  shell interpretation. A shell command requires an explicitly selected shell.
- Exec MUST reuse the same `shell` capability authorization, name pins, stream
  ownership, stdout/stderr separation, exit status, cancellation and no-replay
  semantics. It MUST use pipes regardless of whether the client's descriptors are
  terminals.
- Exec inherits the target process's environment, working directory and OS
  permissions. No environment/cwd override or PTY option is introduced.
- The opening request MUST be bounded to 16 KiB, preserve UTF-8 arguments, reject
  an empty program or NUL in program/arguments, and reject malformed field lengths,
  argument counts and trailing payload before process creation.
- Basic files may be streamed through exec. This does not imply atomic
  replacement, interrupted-copy recovery, filesystem metadata or SFTP support.

Process adapter stream ownership and platform details are defined in
[`SWACTOR_MANAGED_PROCESS_SPEC.md`](../../crates/process/SWACTOR_MANAGED_PROCESS_SPEC.md).
The generic actor-output API is unordered; clients needing stream order must use
an explicit stream rather than assume the actor API provides it.

### Single-file copies

`switchboard cp SOURCE DEST` uses the local control socket, the same authenticated
connection and name resolution as `exec`, and a new stream per file. The target
checks the requester's `copy` capability and the requested target before any file
operation. There is no process admission or shell expansion on this path.

An upload request carries the literal path, source basename and byte length.
The member accepts the request before the client sends raw bytes. The member
publishes the temporary file only after the declared bytes, an explicit
completion marker, and a clean QUIC finish, then acknowledges publication.
A download response carries the basename and length before raw bytes. The
local relay forwards completion only after the exact length, remote marker,
and clean remote finish. A transport FIN without the marker is not completion.
The local client publishes only after the relay's marker. Both receivers
stage in the destination directory and rename into place. A lost upload
acknowledgment means unknown outcome; no request is replayed.

A daemon admits up to eight simultaneous copies, independent of shell
capacity. A copy with no stream progress for 30 seconds is aborted on its
own stream. This is an I/O deadline, not a bound on native filesystem calls
or a promise to undo a rename that may already have begun.

The [Lean copy model](verification/FileCopy.lean) checks the admission,
completion, publication, and acknowledgment ordering for arbitrary legal
histories. Rust runs the same fixed histories. Stateful fuzzing exercises
actual file contents and staging cleanup; isolated native tests check that
QUIC faults and the CLI obey the same contract. The model assumes truthful
transport and rename observations: it does not verify QUIC, the filesystem,
or power-loss durability.

### Verified authority and containment target

The [Lean session model](verification/SessionAuthority.lean) applies to both
`connect` and `exec`. `cargo xtask check-switchboard-session` checks the proofs
and runs the shared lifecycle histories with the pinned Lean toolchain. The
same check runs in `cargo xtask ci`; the Rust tests use the same history file.

- Start and remote control require an authenticated peer holding the local
  `shell` capability, the intended target node, and the logical session the
  request belongs to. A reconnect cannot start the same logical request again.
  A compromised authorized key is outside this guarantee; the key does not
  authenticate a human.
- Start requires a session-owned OS boundary already enforcing the requested
  containment policy, including configured limits. User code must not run
  before attachment. If enforcement cannot be established, reject the start.
- Cleanup may report release only after admission is sealed and the entire
  owned boundary is empty, not merely after the shell exits. Session boundaries
  use distinct logical identities, including across OS handle reuse.

Lean proves these safety properties for histories of arbitrary length and any
number of sessions under the abstract observations in `Policy`. It does not
verify the Rust callers, kernel, or eventual teardown. Native conformance must
establish authenticated session binding, confinement before user code, and
sealed emptiness; fault tests must show that disconnect, normal exit, and
member death drive teardown even with descendants or blocked I/O. Linux
`connect` and `exec` require a private PID namespace and an independent
cleanup owner armed before launching the command. The backend accepts
release only after observing namespace init exit through its pidfd.
Process containment does not restrict filesystem or network
effects beyond the workload's OS permissions and does not enforce resource
quotas. Windows retains its native Job Object path.

The adapter contract is semantic: transport produces authenticated control;
the process backend produces confined-start and sealed-empty observations.
An optimization may map its internal steps to unchanged state or group
multiple legal transitions. Only changes that affect these observations or
their ordering reopen the corresponding adapter obligation.

### Session lifecycle actor design

`remote_shell::Service::request` admits one session actor after authenticating
the peer and validating the target. `Open`, `OpenTerminal`, and `Exec` use the
same lifecycle. The actor's `handle` applies a pure transition function and
dispatches effects; it does not do native process operations or pump bytes.
Its private address and session-scoped handles are not chosen by wire IDs.

| State | Event | Transition and effect |
| --- | --- | --- |
| `Starting` | Enter with authenticated admission | Issue one `Launch` for the owned lease. No input or `Ready` yet. |
| `Starting` | Confined start confirmed | Enter `Running`; expose the session handles and allow `Ready`. |
| `Starting` or `Running` | Cancel, disconnect, or startup failure | Enter `Closing`; revoke further control and issue `SealAndStop` for the same lease, even if launch has not answered. |
| `Starting` or `Running` | Child exit observed | Enter `Closing`; retain the child status, issue `SealAndStop`, and allow output to drain. If exit arrives first, retain the verified startup fact and publish the normal startup response before output or status; do not reopen input. |
| `Closing` | Cancel or disconnect during normal drain | Abandon the pending normal outcome and stop waiting for the output consumer; cleanup still requires sealed-empty confirmation. |
| `Closing` | Late startup or duplicate notification | Never reopen input or issue another launch. After cancellation, never publish `Ready`; on normal exit, send the startup response only once. |
| `Closing` | Sealed-empty confirmed or output drained | Record the corresponding fact for that lease. Enter `Finished` on confirmed cleanup plus child status and drain for normal completion, or on confirmed cleanup alone for cancellation. An error can be reported without claiming release. |
| `Finished` | Any late message | No new effects and no second outcome. |

Assign the lease identity before dispatching launch so shutdown can name it
even during setup. Effect results carry that identity. Actor delivery is not
FIFO: use cumulative backend observations or merge monotonic facts so an
exit observed before a start notification cannot be lost. Once closing has
begun, no notification can re-enable the session. Cleanup errors do not
count as release.

The effect backend must fence launch against sealing for the same lease:
either the child starts confined and is then stopped, or sealing wins and
no child starts. An actor ignoring a late startup notification does not
enforce this OS guarantee. The backend retains cleanup ownership if the
member process dies; it cannot depend on that member's mailbox or `Drop`.
The request to close and the backend's seal are distinct: the latter orders
the abstract close against a concurrent launch.
The actor remains the sole authority on the session's protocol outcome.

The Lean policy is the abstract contract, not this actor implementation.
The actor refinement must show that each externally visible effect maps
to a legal policy transition; internal bookkeeping need not be modeled.
Exercise real actor delivery with reordered startup and exit observations,
cancel during launch, stale lease receipts, and two concurrent sessions.

### Correctness model for piped exec

The model describes one request per logical session, from authenticated member
admission to the client's terminal outcome and release of session-owned
resources. Model a successful start, ordered stdin admission and pipe EOF,
stdout/stderr admission and delivery, child exit, client completion, abort,
and resource release as distinct events. A child can exit before its output
has drained or its status reaches the client.

**Safety**, for every finite execution prefix:

- **Admission and ownership.** A child starts at most once for a session, only
  after admission from a peer holding the target's `shell` capability. A failed
  spawn has no successful start. Transport recovery cannot issue a second start
  for the old request. Release affects only resources owned by that session;
  actions on one session cannot deliver bytes or a terminal result to another.
- **Stream integrity.** Delivered bytes on each output stream are an exact
  prefix of bytes admitted to that stream on the member, in their original
  order. Output admission means acceptance by the managed process output path,
  not a write attempted by the child's application. At normal client
  completion, the two delivered prefixes equal their full admitted streams and
  the client reports the authoritative child status, including nonzero exits.
  There is no ordering requirement between the two streams.
- **Stdin half-close.** Bytes that reach the OS pipe are an exact prefix of
  accepted stdin. A delivered EOF follows the accepted writes and does not
  request cancellation. If the child closes the pipe early or the session
  aborts, some writes may fail; this is not evidence the child consumed input.
- **Terminal outcome.** Client completion is final and reported at most once.
  An abort that takes effect before normal client completion cannot be reported
  as a completed delivery. An already observed normal completion is not
  revoked by later disconnect or cleanup. Transport failure does not imply
  the command never started.

**Conditional progress.** Once cancellation or disconnect is observed by the
session owner, teardown can proceed even if neither data stream makes further
progress and input is blocked. It eventually releases the session's owned
resources assuming enabled control and cleanup work is scheduled and the OS
honors the termination and release operations. Normal completion requires the
child to exit, the I/O path to finish draining, and the client to keep reading.
This is not a deadline or a guarantee of delivery on a failed connection.

**Refinement boundary.** Compare session histories by logical IDs, per-stream
byte sequences, and lifecycle events. Split or coalesce chunks before comparing;
buffer layout, wakeups, task placement, and polling order are not model state.
The model uses small finite backlogs to reach full-buffer schedules; production
resource ceilings above remain separate requirements. A concrete history must
admit a legal abstract history that preserves per-stream byte order, outcomes,
and causal dependencies such as data before EOF and output before completion.

These stream guarantees are separate from the Lean authority and containment
model. Retain native process, PTY, QUIC, and fleet fault tests for them.

## 6. Failure boundaries

- Target node failure affects its sessions; healthy nodes must remain usable.
- The transport closes connections after thirty seconds without observed
  authenticated receive progress, checked every five seconds. Local path retries
  cannot keep a dead peer alive. QUIC keepalive replies preserve quiet commands;
  this is not a shell-output timeout and never causes command replay.
- A requesting node's failure ends its sessions; peers retain identity and retry
  after it returns. Transport failure is not evidence that a command never executed.
- Revoking a capability closes the inbound connection that carried it, cancelling
  all of its streams; unaffected peers and later requests are independent.
- Graceful shutdown cancels/releases owned work before reporting completion.
  Hard process death bypasses userspace cleanup; tests must distinguish OS-enforced
  containment from graceful owner-drop guarantees rather than assume Drop ran.
  Linux begins user code only after an independent guard has armed a lease
  on the PID namespace init; target death closes that lease. Windows retains
  kill-on-close Job ownership.
- Backpressure must not turn into silently truncated successful output. Resource
  exhaustion/admission failure must have an explicit observable error.
- HTTPS relay certificates are verified, including for custom relays.
  Authenticated peer identity and relay-server certificate trust are distinct
  boundaries; selecting a custom relay does not disable certificate verification.

## 7. Acceptance and fault testing

Use real production binaries, real children, the native engine, and a disposable
local relay. The harness owns all identities, state directories, IPC namespaces,
processes, and relay endpoints. It must not use the user's node key, live
network configuration, external relay, or unrelated containers.

| Scenario | Required observation |
| --- | --- |
| Nodes first / peers first | Same admitted peers autonomously converge and accept granted shells. |
| Peer departure and rejoin | Offline then online; identity and remembered name unchanged. |
| Node restart | Existing admitted identities rejoin; name pins survive. |
| Old close after new connection | Replacement remains alive and usable. |
| Old alive after same-generation close | Offline state is not resurrected. |
| Unknown duplicate name | Named connection fails as ambiguous; public-ID selection works. |
| Familiar-name substitute | It receives no commands intended for the pinned identity. |
| Output larger than stream capacity | Exact bytes and real exit status, without overflow-as-success. |
| Slow/full input or output | Independent cancellation and subsequent fresh-session success. |
| Native CLI Ctrl-] | Session terminates and the actual local terminal modes are restored. |
| Concurrent sessions | Output, exit status, cancellation, and working state remain isolated. |
| Quiet session during another member's hard crash | Failed session terminates within the transport bound; the quiet healthy session still accepts input and returns its real exit status. |
| CLI death / node pause / node kill | Failure is observable; no automatic command replay; healthy nodes survive. |
| Malformed/truncated frames | Bounded rejection without daemon failure or unintended execution. |
| Native exec | Literal argv, exact binary stdin/EOF, distinct stdout/stderr, real exit status, no implicit PTY, observable spawn failure and owned-tree cancellation. |
| Seeded repeated churn | Replayable action trace, stable identities, no stale membership takeover. |

Model/property tests deliberately permute source-versioned observations and vary
stream payloads/chunking. Process tests check behavior, not queue internals or
incidental wording. Campaigns have finite deadlines, out-of-band cleanup, and a
reported seed/action history. Relay loss alone must not be called a network
partition when direct QUIC connectivity can survive it.

Changes are accepted against these observable rules. They do not add a core FIFO
contract, exactly-once execution, transparent command retries, or cross-node access.

Runnable native checks and seeded replay commands are in the
[README reliability section](TESTING.md#reliability-and-isolated-fleet-tests).
The native CLI proof runs the production client under a real PTY and compares
terminal modes before and after disconnect. Windows process/ConPTY tests require
a native Windows host or the existing patched Wine fixture; cross-compilation
alone is not a runtime proof.

## 8. Live dashboard observability

- Each node's dashboard is a local projection. It MUST NOT claim global fleet
  truth, and browser authorization grants actions only for that local node.
- Passive observation MUST use bounded live telemetry, not trace runs, recorder
  files, trace archives, alerts, or per-packet event storage.
- Runtime metrics default to Basic counters. Off and unavailable timings MUST
  remain visibly unavailable; dashboard observation MUST NOT change the level.
  Detailed samples crossing a level-generation transition are invalid.
- Task rosters group by the seven fixed engine task kinds. Group age/activity is
  sampled, not a claim about an individual task's identity or lifetime.
- Transport and daemon-echo RTT MUST be distinguished by connection, path epoch,
  and age. Passive echo MUST NOT dial peers or launch processes.
- Byte rates MUST use monotonic producer-time deltas within one counter epoch.
  Resets, stale data and missing capabilities MUST NOT look like measured zero.
- Session byte counters measure forwarded payload only. Both endpoint reports
  MUST NOT be summed; uncorrelated output MUST NOT imply response latency.
- Topology MUST represent an observed relay as a node, not a dashed-edge style.
  Advertised relay addresses alone MUST NOT imply an active path.
- Wire-sample actions belong to Switchboard, never generic dashboard views.
  Authorization MUST be an explicit local browser action: JSON `POST {}` to
  `/api/switchboard/authorization` with `X-Switchboard-Authorize: 1`, an exact
  matching Origin/Host, and Host restricted to the bound numeric loopback
  authority or `localhost` at the actual listener port. No CORS is enabled.
  This trusts local browser/machine access, NOT OS-user identity or private IPC.
  A 15-minute HttpOnly SameSite=Strict session and session CSRF protect actions;
  responders independently require the peer's local `telemetry` capability.
  GET returns `available`, `authorized`, and session-only `csrf_token`.
  Unauthenticated observers remain read-only; non-loopback actions fail.
  Retired wire bootstrap tags 20 and 21 MUST reject and MUST NOT be reused.
- Samples MUST enforce duration, aggregate payload and concurrency limits on
  both endpoints, release resources on cancel/deadline/disconnect, and retain
  results only briefly. They MUST NOT execute commands or publish trace files.
- Publications, incomplete chunk assembly, row coverage and detail trends MUST
  be bounded. Coverage loss and publication drops remain explicit.
