# Switchboard behavior and acceptance contract

This contract covers the existing single-operator Switchboard application and its
process/transport adapters. It does not change the Swactor core delivery contract.
`MUST` and `MUST NOT` describe observable requirements, not a particular queue,
thread count, or wire implementation.

## 1. Topology and authority

- One persistent operator identity belongs to the laptop. Each member has its own
  persistent private identity and pins the operator public key in `bootstrap.json`.
- Omitting `relay_url` selects iroh's public relays and signed public address
  discovery. An explicit `relay_url` (or `--relay URL` override) retains the
  custom-relay fleet path without public discovery. Neither mode changes the
  pinned operator's authority or the shell protocol.
- Installing and starting a member makes it discoverable to the operator. The
  member retries while the configured operator is absent; starting the operator
  first is not required.
- Only the pinned operator may open a member's OS shell. Discovery, enrollment,
  advertised names, and membership observations never grant operator authority.
- Enrollment remains public in this contract. It is not an authenticated invitation
  system, and knowing the public bootstrap is not proof of installation approval.
  Existing transport allow lists and shell authorization remain separate checks.
- Telemetry authority is separate from enrollment. The operator MUST NOT serve
  network telemetry pulls; members MUST serve them only to the authenticated
  pinned operator. Their local read-only dashboards remain available.
- Before publishing collected telemetry, Switchboard MUST match the stream's
  node ID to the authenticated member key and constrain every initial or late
  channel declaration to that stream and lifetime. A mismatch MUST NOT modify
  another source's catalog, frames, or replay position.
- Automatic collectors, concurrent member pulls, and per-stream catalogs MUST
  be bounded. Pull-request and answer-header reads MUST have finite deadlines.
- Cross-member application access, a VPN interface, DNS integration, replicated
  controllers, and automatic operator election are outside this contract.

## 2. The device namespace

A namespace is the operator's existing friendly device names mapped to public node
identities. It is not a filesystem namespace, distributed registry service, or new
crate. The full public node ID is always an unambiguous selector.

- `--name` supplies a discovery/display label; it is not a credential.
- On first successful resolution of an unbound friendly name, the operator MUST
  find exactly one reachable matching identity and durably bind that name before
  opening a shell. Multiple matches are an ambiguity error.
- First use is explicitly trust-on-first-use (TOFU), not proof of physical device
  identity. An operator requiring a verified first connection uses the independently
  obtained full public node ID. Pinning prevents later substitution; it does not
  authenticate an unknown device's initial label.
- Once bound, a name MUST select only its stored public key. Offline status, a new
  node claiming the same label, a label change, or an operator restart MUST NOT
  silently change the binding. Discovery is not consulted to replace that identity.
- `switchboard forget-name NAME` explicitly removes an alias through the private
  same-user operator IPC endpoint. It is idempotent, does not revoke a device, and
  does not change existing sessions. The next named connection uses first-use rules.
- A device that loses its private key is a different identity. Reusing its name
  requires the explicit forget operation; ordinary restarts never require this.
- The operator stores bindings in `names.json` under its existing state directory,
  scoped to its public identity. Changes MUST use a synced, atomic replacement;
  a failed pre-commit write MUST NOT create a memory-only binding. Invalid/foreign
  persisted state is an error, never permission to silently reset trust.
- Members do not need a copy of this inventory. Existing identity keys, bootstrap,
  and telemetry generations are retained; there is no state migration or key reset.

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
- After the operator/member restarts or connectivity returns, configured peers
  rejoin autonomously. Operators must not have to send a shell command to trigger
  recovery. No retry may replay a user's previous shell command.

## 5. Process streams and shell sessions

Each connection owns one process session. Reconnection starts a fresh session;
there is no reattachment or retained-output feature.

- Switchboard obtains process events and bytes from an explicitly ordered,
  resource-owned output stream, not ordinary `ProcessOutput` actor delivery.
- On normal completion, the stream produces successful startup, all accepted
  stdout/stderr bytes, and then the authoritative exit status. A spawn failure
  has one terminal failure and no successful startup.
- Native output admission is bounded. Readers backpressure when the stream is
  full; an actor or async worker MUST NOT wait synchronously for output space.
  The native queue holds at most 64 chunks of 4096 bytes, plus one pending chunk
  per reader and OS buffers; control and terminal state do not consume byte slots.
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
  the operator, member, another session, or unrelated host processes. This ownership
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
- Exec MUST reuse the same operator authorization, name pins, stream ownership,
  stdout/stderr separation, exit status, cancellation and no-replay semantics.
  It MUST use pipes regardless of whether the client's descriptors are terminals.
- Exec inherits the member process's environment, working directory and OS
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

## 6. Failure boundaries

- Member failure affects its sessions; healthy members must remain usable.
- The transport closes connections after thirty seconds without observed
  authenticated receive progress, checked every five seconds. Local path retries
  cannot keep a dead peer alive. QUIC keepalive replies preserve quiet commands;
  this is not a shell-output timeout and never causes command replay.
- Operator failure ends its sessions; members retain identity and retry after it
  returns. Transport failure is not evidence that a command never executed.
- Graceful shutdown cancels/releases owned work before reporting completion.
  Hard process death bypasses userspace cleanup; tests must distinguish OS-enforced
  containment from graceful owner-drop guarantees rather than assume Drop ran.
  Linux parent-death signaling protects the directly owned child, not arbitrary
  grandchildren. Full crash-time descendant containment requires installation-level
  cgroups/service containment; Windows retains kill-on-close Job ownership.
- Backpressure must not turn into silently truncated successful output. Resource
  exhaustion/admission failure must have an explicit observable error.
- HTTPS relay certificates are verified, including for custom relays.
  Authenticated peer identity and relay-server certificate trust are distinct
  boundaries; selecting a custom relay does not disable certificate verification.

## 7. Acceptance and fault testing

Use real production binaries, real children, the native engine, and a disposable
local relay. The harness owns all identities, state directories, IPC namespaces,
processes, and relay endpoints. It must not use the user's operator key, live
network configuration, external relay, or unrelated containers.

| Scenario | Required observation |
| --- | --- |
| Operator first / members first | Same members autonomously converge and accept operator shells. |
| Member departure and rejoin | Offline then online; identity and remembered name unchanged. |
| Operator restart | Existing member identities rejoin; name pins survive. |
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
  responders independently require pinned-operator peer authorization.
  GET returns `available`, `authorized`, and session-only `csrf_token`.
  Unauthenticated observers remain read-only; member/non-loopback actions fail.
  Retired wire bootstrap tags 20 and 21 MUST reject and MUST NOT be reused.
- Samples MUST enforce duration, aggregate payload and concurrency limits on
  both endpoints, release resources on cancel/deadline/disconnect, and retain
  results only briefly. They MUST NOT execute commands or publish trace files.
- Publications, incomplete chunk assembly, row coverage and detail trends MUST
  be bounded. Coverage loss and publication drops remain explicit.
