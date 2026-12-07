# Swactor Managed Process Specification

Id: 8
Last modified: efdf2ea4bd9330831e814057ef2ccc7135d07d4c
Last reviewed:
> Any edit to this spec must update `Last modified` above to the current `git HEAD` commit.

`swactor-process` provides actor and explicitly owned stream interfaces for
launching, supervising, stopping, and observing operating-system child processes.

The crate owns process lifecycle/control, optional piped stdin, and opt-in native
interactive terminals. Default spawns retain null stdin and separate stdout and
stderr pipes. Terminal spawns merge native terminal bytes into `ProcessOutput::Stdout`.

---

## 1. Public API

The crate exports:

```text
ProcessSpec
ProcessLifecycleObservability
ProcessOutputConfig
ProcessCommand
ProcessOutput
ExitStatus
ProcessStdin
TerminalSize
TerminalInput
ProcessOutputStream
spawn_process_stream
spawn_terminal_stream
spawn_local_process
spawn_local_process_with_stdin
spawn_local_terminal
send_process_command
```


### 1.1 ProcessSpec

```text
ProcessSpec {
    command: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    working_dir: Option<PathBuf>,
    label: Option<String>,
}
```

`command` names the executable directly, without an implicit terminal wrapper.
Windows terminal creation uses native `CreateProcessW`; other paths use
`std::process::Command`.

`args` are passed as direct argv entries, with native Windows argument escaping.
The crate does not shell-parse, expand, or split argument strings.

`env` contains child environment overrides.

`working_dir`, when present, is passed as the child current working directory.

`label`, when present, is the lifecycle telemetry label source. When `label` is
absent, the label source is the basename of `command`.

### 1.2 ProcessOutputConfig

```text
ProcessOutputConfig::disabled(upstream: ActorAddress) -> ProcessOutputConfig
ProcessOutputConfig::telemetry_mirror(
    upstream: ActorAddress,
    producer: TelemetryProducer,
) -> ProcessOutputConfig
ProcessOutputConfig::upstream(&self) -> ActorAddress
ProcessOutputConfig::observability(&self) -> ProcessLifecycleObservability
```

`upstream` is the actor address that receives every public `ProcessOutput`.
Actor delivery is **unordered**, including lifecycle versus bytes. Serialized
actor handlers do not imply ordered arrival. This legacy output API does not
provide bounded consumer backpressure; use `ProcessOutputStream` for byte streams.

`disabled` sends only upstream `ProcessOutput`.

`telemetry_mirror` sends every `ProcessOutput` upstream, mirrors lifecycle
records to `proc.<label>.lifecycle`, and mirrors raw child bytes to
`proc.<label>.stdout` and `proc.<label>.stderr`.

### 1.3 ProcessLifecycleObservability

```text
ProcessLifecycleObservability::Disabled
ProcessLifecycleObservability::TelemetryMirror
```

This setting controls telemetry mirroring. Child stdout/stderr are always
delivered upstream; the mirror additionally publishes those bytes.

### 1.4 ProcessCommand

```text
ProcessCommand::Stop {
    kill_after: Option<Duration>,
}
ProcessCommand::Cancel
```

`Stop` asks the supervisor to terminate the child process. `kill_after`, when
present, is the grace duration before kill escalation.

`Cancel` immediately cancels the owned process tree and reports its observed
exit, without a graceful-stop interval.

### 1.5 ProcessOutput

```text
ProcessOutput::Stdout(Vec<u8>)
ProcessOutput::Stderr(Vec<u8>)
ProcessOutput::Started { pid: u32 }
ProcessOutput::SpawnFailed { error: String }
ProcessOutput::Exited { status: ExitStatus }
ProcessOutput::Error { error: String }
```

`Started` means the OS child spawned and `pid` is the child process id.

`SpawnFailed` means the process actor was created but the OS child did not spawn.

`Exited` means the OS child reached a terminal status.

`Error` means the process supervisor or process actor hit an operational failure
other than OS spawn failure.

### 1.6 ExitStatus

```text
ExitStatus::Code(i32)
ExitStatus::Signal(i32)
ExitStatus::Unknown
```

### 1.7 Spawn and command helpers

```text
spawn_local_process(
    blocking: &BlockingWorkSender,
    ctx: &Ctx,
    sender: &ExternalSender,
    spec: ProcessSpec,
    output: ProcessOutputConfig,
) -> Result<ActorAddress, Error>
```

`spawn_local_process` validates lifecycle output configuration, creates one
process actor, wires its private supervisor wake path, and returns the process
actor address.

Success from `spawn_local_process` means the process actor was created. It does
not mean the OS child spawned successfully. OS spawn success or failure is
reported later as `ProcessOutput`.

`spawn_local_process_with_resources` takes the same leading blocking capability
and additionally receives `ProcessSpawnResources` before `output`. The actor
retains only `BlockingWorkSender`, never task-spawning authority. The caller
supplies the blocking route from its engine composition.

`spawn_local_process_with_stdin` takes the same arguments as
`spawn_local_process` and returns `Result<(ActorAddress, ProcessStdin), Error>`.
It enables piped stdin without changing `ProcessSpec`, commands, output events,
or either existing spawn helper. Its success likewise means actor creation;
OS spawn success/failure arrives through existing output events.

The supporting blocking-operation helpers also require an explicit leading
`&BlockingWorkSender`: `command_output_until`, `SupervisedChild::spawn`,
`watch_process`, and the `spawn_*` child, stream, command, channel, and signal
helpers. Detached operations submit one boxed effect without allocating a join
completion. Operations whose owner joins or cancels work use
`BlockingWorkSender::submit_joinable`; `ProcessWatch` still cancels and joins its
observer, and `SupervisedChild` still kills/reaps its owned group and joins stdin,
stdout, stderr, and the exit waiter before releasing ownership.

Rejected submission reports the existing typed error observation for child,
identity, command-output, and mapped stream observers; stream observers also
receive their terminal close event. No OS command is started after submission
is rejected. `spawn_child_wait` returns `Result<(), Child>`, and
`spawn_shared_child_wait` returns `Result<(), Arc<Mutex<Option<Child>>>>`: an error
returns the original child ownership, without killing or dropping it. The
caller must retain that ownership or explicitly stop and reap the child.
`spawn_line_reader` reports an error and close on rejection, and its returned
handle has no pending work to join.

The Unix stream adapter instead accepts
`spawn_unix_stream_listener(tasks: TaskSpawner, path, handler)`: its listener and
connection tasks use that explicitly supplied capability. It does not require
an `EngineHandle`. Only binary entrypoints and test roots mint `TaskSpawner`;
neither process actors nor their incoming messages carry it.

```text
send_process_command(
    sender: &ExternalSender,
    process: ActorAddress,
    command: ProcessCommand,
) -> Result<(), Error>
```

`send_process_command` is the public helper for sending process commands. It
wraps the public `ProcessCommand` in the actor's private mailbox type.

### 1.8 Managed stdin

```text
ProcessStdin::write_all(&mut self, bytes: Vec<u8>) -> impl Future<Output = io::Result<()>>
ProcessStdin::close(&mut self) -> impl Future<Output = io::Result<()>>
```

`ProcessStdin` is not cloneable. Writes are FIFO and limited to 16 KiB per request;
larger writes return `InvalidInput` before admission. An empty write succeeds
without an OS write only while input is open. Write completion acknowledges all
bytes reaching the OS pipe, not execution by the child.

One capacity-one Tokio request channel, with a oneshot acknowledgment per
Write/Close request, permits one in-flight write and one queued write: at most
32 KiB of newly accepted pending input. A cancelled write future does not retract
bytes already accepted by the writer.

`close` delivers EOF after earlier accepted writes, is idempotent, and prevents
subsequent writes (`BrokenPipe`). Unavailable or terminated input already counts
as closed. Dropping the handle closes the request channel; accepted writes drain
before EOF, without cancelling an otherwise healthy child.

Spawn/admission failure, child exit, cancellation, and owner teardown settle
accepted acknowledgments. Write errors are returned to the writer's caller,
not substituted for the process's authoritative terminal output.

### 1.9 Managed terminals

```text
TerminalSize { rows: u16, cols: u16 }
spawn_local_terminal(
    blocking: &BlockingWorkSender,
    ctx: &Ctx,
    sender: &ExternalSender,
    spec: ProcessSpec,
    size: TerminalSize,
    output: ProcessOutputConfig,
) -> Result<(ActorAddress, TerminalInput), Error>
TerminalInput::write_all(&mut self, bytes: Vec<u8>) -> impl Future<Output = io::Result<()>>
TerminalInput::resize(&mut self, size: TerminalSize) -> impl Future<Output = io::Result<()>>
```

`TerminalSize` is Copy/Clone/Debug/PartialEq/Eq. Both dimensions must be nonzero;
ConPTY also requires dimensions to fit signed 16-bit coordinates. Invalid initial
dimensions fail before actor creation. The terminal input handle is not cloneable.
Writes share managed stdin's 16 KiB request limit, capacity-one channel, ordered
acknowledgments, cancellation semantics, and engine-owned writer. Resize requests
use that same FIFO and acknowledge native window-size application.

Terminal spawning uses the same process actor, lifecycle events, and teardown
commands as pipe spawning. Linux uses a private PTY, a new session, and a
controlling terminal with native foreground process groups. All three standard
descriptors refer to the slave; the parent retains no slave descriptor. Native
line editing, history, echo, prompts, and Ctrl-C belong to the configured shell
and terminal driver, not to a line-oriented application protocol. The crate does
not choose the shell or override its environment.

Windows uses ConPTY (Windows 10 version 1809 or newer) and places both HPCON and
the kill-on-close Job list in the same process-creation attribute list. Native
CreateProcessW explicitly supplies NULL standard handles, not the host's pipes
or NUL-device handles, so redirected daemon stdio cannot override ConPTY.
Executable search, argv escaping, environment overrides, and working-directory
selection remain managed by the process owner. There is no post-spawn ownership
gap and no wrapper executable. Console input is not configured with
`CREATE_NEW_PROCESS_GROUP`, which would disable Ctrl-C.

Terminal output, including stderr, is a single uninterpreted byte stream through
`Stdout`. Native source order is Started, bytes, then Exited/Error, but actor
delivery may reorder those observations. Only the explicit output stream below
preserves consumption order. Redirected/scripted callers use separate pipe output.

There is no terminal close-input operation. The application must send Cancel on
connection EOF/disconnect. Retained input handles cannot delay exit or
cancellation; later writes/resizes fail with BrokenPipe.

### 1.10 Owned ordered output streams

```text
spawn_process_stream(&BlockingWorkSender, ProcessSpec)
    -> Result<(ProcessOutputStream, ProcessStdin), Error>
spawn_terminal_stream(&BlockingWorkSender, ProcessSpec, TerminalSize)
    -> Result<(ProcessOutputStream, TerminalInput), Error>
ProcessOutputStream::recv(&mut self) -> impl Future<Output = Option<ProcessOutput>>
ProcessOutputStream::recv_batch<const N: usize>(&mut self, limit: usize)
    -> impl Future<Output = (Option<ProcessOutput>, [Vec<u8>; N])>
ProcessOutputStream::cancel(&self) -> Result<(), String>
ProcessOutputStream::stop(&self, Option<Duration>) -> Result<(), String>
```

These helpers admit an owned native supervisor, not an actor. Admission success
does not imply OS spawn success; `recv` first reports `Started` or a terminal
startup failure. A successful session yields exact bytes, then one real terminal
status, then `None`. A cancelled receive future consumes nothing. No runtime
actor scheduling, FIFO mailbox assumption, acknowledgment protocol, retransmission,
or sequence numbering participates in byte/lifecycle delivery.

The unique, non-cloneable receiver owns a queue of at most **64 chunks of 4096
bytes** (256 KiB total admitted output, shared by stdout and stderr). Each native
reader additionally owns one pending chunk and a 4096-byte scratch buffer; native
pipe/PTY/ConPTY buffers are separate finite OS buffers. Admission blocks only the
native reader on a condition variable. There is no upstream byte `SegQueue` on
this path and no actor callback waits on output space or I/O. Lifecycle slots
are separate from bounded byte admission; terminal visibility waits for joined
readers and drained queued bytes. Coalesced notifications only wake the receiver
to inspect authoritative state; notification order/count carries no data.

Pipe output preserves byte order within each descriptor and stdout/stderr
separation; it cannot reconstruct a total order between independent descriptors.
Native terminal output is a single merged sequence and retains native terminal
transformations. Chunks are transport boundaries, not shell lines or writes.
`recv_batch` returns the next event without waiting for a full batch. If that
event is data, it can take up to N more already-queued chunks of that same stream
without exceeding the byte limit. The first event is never split; unused slots
are empty. This does not change native admission or the behavior of `recv`.

On Unix, `spawn_process_with_stdio` takes all three child stdio descriptors
and returns a lifecycle-only process owner. No managed I/O workers participate.
Callers that relay pipes must drain **both** output descriptors to EOF as well as
observe process exit before reporting successful completion.

Normal EOF/exit drains every byte, even for a slow consumer. A full queue applies
backpressure rather than treating the session as failed. `stop` retains normal
draining; it can therefore await consumer progress. `cancel` independently stops
output admission, wakes blocked readers, and requests tree cancellation without
waiting for input/output consumption. Already queued bytes remain readable;
unread native bytes may be truncated only by this explicit cancellation or by
an operational failure, never silently on successful completion.

Dropping the stream cancels and synchronously joins native ownership, even when
input handles remain alive or output is full. Applications must not drop this
resource inside an actor callback. The input handle is a separate EOF owner:
dropping pipe input drains accepted writes and sends EOF without cancellation;
dropping terminal input is not a half-close operation. Connection loss requires
dropping/cancelling the output owner. Switchboard uses this stream directly,
without an intermediate byte-relay actor or overflow-as-failure output bridge.


---

## 2. Runtime topology

Each managed session owns one OS child lifecycle. The legacy interface uses a
process actor; `ProcessOutputStream` owns the same native supervisor directly.

The actor owns:

- lifecycle state;
- the configured upstream output address;
- optional lifecycle telemetry mirror state;
- the engine's blocking-work submission capability;
- a private joinable supervisor work handle.

The private supervisor operation runs on the engine's blocking substrate and owns:

- the child process handle and pid;
- blocking-prone child exit polling;
- terminate/kill signal delivery;
- the stop kill deadline;
- one engine-owned `process-input-writer` thread for an opted-in stdin pipe or terminal;
- private input shutdown control containing a closed flag and weak request sender.

The child process owns its own execution.

The supervisor operation is not a public actor and not a public extension point.
All supporting execution is submitted through engine capabilities; the process
crate never creates an OS thread or a raw executor task.

---

## 3. Child spawn behavior

The supervisor starts the child with:

```text
Command::new(&spec.command)
cmd.args(&spec.args)
cmd.env(key, value) for each spec.env entry
cmd.current_dir(dir) when spec.working_dir is Some(dir)
cmd.stdin(Stdio::null())
cmd.stdout(Stdio::piped())
cmd.stderr(Stdio::piped())
cmd.spawn()
```

The crate does not invoke a shell unless the caller explicitly sets `command` to
a shell executable and supplies shell arguments.

By default, child stdin is connected to a null handle. The opt-in stdin helper
instead uses `Stdio::piped()` and transfers `ChildStdin` to exactly one
`BlockingWorkSender::spawn_owned_thread` writer. Its blocking `Write::write_all`
retries Interrupted and never blocks the actor or supervisor command/wait loop.
Close/channel EOF closes the pipe. Tokio is used only for channels; the process
crate constructs no runtime and spawns no executor tasks for managed input.

In pipe mode stdout and stderr are read in bounded native chunks. The owned
stream admits those chunks at a finite queue bound and delivers them before its
terminal lifecycle output. Legacy actor sends retain no delivery-order guarantee.
Terminal mode has one merged reader and exposes resize through its input handle;
neither mode exposes arbitrary signal commands.

Writer admission failure after child creation follows supervisor-error cleanup
and reports `Error`, not `SpawnFailed`.

If `cmd.spawn()` fails, the actor emits exactly one terminal
`ProcessOutput::SpawnFailed { error }` and does not emit `Started`, `Exited`, or
`Error` for that spawn failure.

### Windows process ownership

The managed process API supports Windows 10 and later. The Windows supervisor
uses the pinned nightly's `windows_process_extensions_raw_attribute` API to
install a kill-on-close Job Object atomically during child creation. Pipe mode
also creates a new console process group. Descendants cannot escape the job
before admission.
Process exit and command arrival use Windows wait handles, not polling.
Normal leader exit, cancellation, errors, and owner teardown close the job,
reap the leader, shut down/join input, and join output readers before reporting
completion. Piped stdin uses ordinary `ChildStdin`; atomic Job admission remains
unchanged.

Inherited Unix descriptor mappings and Linux procfs identity/adoption helpers
are not exported on Windows. This does not provide a Windows service installer,
SSH implementation, or terminal emulation.

---

## 4. Lifecycle output delivery

The actor sends each public `ProcessOutput` to the configured upstream actor.

When `ProcessOutputConfig::telemetry_mirror` is used, lifecycle outputs are
encoded as JSON on `proc.<label>.lifecycle`; stdout/stderr retain their real byte
content on text-stream channels. Telemetry submit failure is ignored and does
not suppress upstream output or emit `ProcessOutput::Error`.

Native source emission follows observed lifecycle, **not actor arrival order**:

- successful spawn emits `Started`, then stdout/stderr chunks, before terminal `Exited`;
- spawn failure emits `SpawnFailed` without `Started` or `Exited`;
- supervisor failure emits `Error`;
- after a terminal output, later public stop attempts emit no additional
  `ProcessOutput`.

The private actor wake path coalesces notifications and drains authoritative
supervisor events; stale/duplicate/reordered wakes cannot replay lifecycle state.
This does not make public `ProcessOutput` actor messages ordered. Consumers that
need bytes-before-terminal use the owned stream, never mailbox arrival order.

---

## 5. Lifecycle telemetry labels and records

The label source is:

1. `ProcessSpec::label`, when present;
2. otherwise, the final non-empty path segment of `ProcessSpec::command`;
3. otherwise, the full `command` string.

The label sanitizer:

- trims source whitespace;
- lowercases ASCII alphanumeric characters;
- preserves `_` and `-`;
- replaces every other character with `_`;
- collapses repeated `_`;
- trims leading and trailing `_`;
- rejects an empty sanitized result with:

```text
invalid process lifecycle label: empty segment
```

The lifecycle channel name is:

```text
proc.<label>.lifecycle
```

When lifecycle mirroring is enabled, the channel is registered as:

```text
ChannelContent::JsonRecord {
    schema: Some("swactor_process.lifecycle.v1")
}
```

Duplicate lifecycle labels on the same telemetry stream are rejected before the
process actor is spawned with an error containing:

```text
duplicate process lifecycle telemetry channel: proc.<label>.lifecycle on stream <stream>
```

Lifecycle JSON records are:

```json
{"event":"started","pid":123}
{"event":"spawn_failed","error":"..."}
{"event":"exited","status":{"kind":"code","value":0}}
{"event":"exited","status":{"kind":"signal","value":9}}
{"event":"exited","status":{"kind":"unknown"}}
{"event":"error","error":"..."}
```

The managed-process core registers no `proc.<label>.stdout` or
`proc.<label>.stderr` channels.

---

## 6. Stop semantics

Use `send_process_command` with `ProcessCommand::Stop { kill_after }` to request
shutdown.

If stop is requested before the child reports successful spawn, the actor queues
the stop intent. When the child later starts, the actor still emits `Started`
first, asks the supervisor to terminate the child, and later emits terminal
`Exited` unless a supervisor failure occurs.

If stop is requested before an OS spawn failure is reported, the actor still
emits only `SpawnFailed` for that failed spawn.

If the child is running, Linux sends SIGTERM to its process group. Windows pipe
mode sends CTRL_BREAK to its new console process group; this requires a shared
console. A failed delivery is a supervisor error followed by owned-tree cleanup.
Windows terminal Stop instead hangs up the terminal and cancels its owned Job
immediately: the host cannot send console control events into a different
pseudo-console session. Ctrl-C input remains an ordinary terminal byte and does
not invoke Stop or Cancel.

If `kill_after` is `Some(duration)`, the supervisor cancels the process tree
after that deadline if the child has not exited: SIGKILL on Linux, closing
the kill-on-close Job Object on Windows.

Otherwise, if `kill_after` is `None`, the supervisor does not schedule kill escalation.

Duplicate stop while already stopping is a no-op. It does not tighten, extend,
or replace the original kill deadline.

Stop after terminal output is a no-op if the actor is still alive. If the actor
has already stopped, sending the command may fail at the runtime address layer;
that failure does not produce process output.

---

## 7. Actor and supervisor cleanup

The actor uses a private mailbox wrapper so supervisor wake messages and public
process commands share one actor input type without changing the Swactor runtime.

The actor drains supervisor events when it starts, when it receives a supervisor
wake, and before/after applying a public stop command.

The supervisor sends a private `ThreadFinished` event when its blocking operation reaches the
end of process supervision. The actor stops itself only after a terminal state is
recorded and the supervisor handle has been cleared.

If the actor stops while the supervisor is still present, dropping its handle
requests immediate cancellation and synchronously joins the operation. Child
ownership cancels the process tree and reaps the leader before input/output
workers are joined, including during unwinding.

Input shutdown independently sets a shared closed flag and briefly upgrades a
weak request sender to try to enqueue a private Shutdown wake. A full queue
already wakes the writer, which checks the flag before each request/write.
No supervisor retains a strong request sender: dropping the public pipe input
handle still produces EOF. Shutdown rejects new writes and releases queued
acknowledgments. Unix pipe writers use nonblocking writes and bounded native
readiness waits with the shutdown flag, so failed child kill cannot leave a
writer joined indefinitely on a full pipe. Windows Job teardown releases blocked
pipe writes. The request-channel wake independently releases an idle writer.
Neither ordinary exit nor Cancel waits for that public handle to drop.

Unix terminal masters use nonblocking I/O. A saturated writer polls both terminal
writability and a private cancellation socket; shutdown closes the peer socket
before process teardown, waking the writer without relying on slave hangup to
interrupt a kernel-blocked write. Kill/reap still precedes all worker joins.
Duplicated master descriptors share O_NONBLOCK, so the output reader also polls
readability on EAGAIN and drains until EOF (Linux EIO), rather than discarding
output at the first idle read.

Linux terminal cleanup additionally kills every live member of the owned session,
including foreground/background jobs with process groups different from the
shell's group. The leader is kept unreaped while procfs membership is reconciled;
pidfds retain each exact process identity through kill and descriptor release.
The session is rescanned for children forked before termination. As with the
existing process-group ownership model, this is not a sandbox for descendants
that deliberately escape into a new session.

Windows cleanup closes the Job and reaps the child before closing HPCON, while
the terminal output reader is still draining. Only then are input and output
workers joined. Closing HPCON before draining or joining readers before console
close can deadlock; setup failures instead close unadmitted pipe endpoints.

All native output readers have cancellation-aware bounded readiness waits. Owner
cancellation releases both a full admission queue and an idle native reader;
error cleanup cancels readers before joining, including failed kill paths. Unix
cleanup does not wait indefinitely for a leader it could not kill: it reports
failure and releases I/O rather than claiming successful termination.

Linux installs `PR_SET_PDEATHSIG(SIGKILL)` in the child before exec and rechecks
`getppid` against the captured parent process id to close the setup race. Linux
ties this signal to the creating supervisor thread, which remains alive through
reaping. Abrupt daemon death therefore kills the directly owned child. Windows
retains atomic kill-on-close Job admission for both pipes and ConPTY, including
hard daemon death. Linux parent-death signaling is not inherited by arbitrary
grandchildren; installation-level cgroup/service containment is still needed
for all descendants surviving a hard daemon kill or deliberately escaping the
owned process group/session. Other Unix platforms do not gain Linux PDEATHSIG.
