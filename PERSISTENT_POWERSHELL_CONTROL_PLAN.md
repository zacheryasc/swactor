# Persistent piped PowerShell control

## Context

Deliver a simple remote-help tool: a Windows friend runs Switchboard with its adjacent public bootstrap file; a passive operator daemon serves `switchboard connect <computer>` through the relay, with one persistent PowerShell preserving variables and working directory throughout the console. Use ordinary stdin/stdout/stderr pipes and existing managed-process ownership, not PTY/ConPTY, SSH, raw-terminal handling, resizing, a new RPC framework or a management command family.

Closing/killing the CLI or pressing Ctrl-C ends its PowerShell session, not either Swactor node; reconnecting starts a fresh shell. This is a command console, not a full-screen terminal: console-only interaction is not emulated, and remote programs retain ordinary redirected-PowerShell behavior.

## Confirmed implementation baseline

- `crates/process/src/types.rs::ProcessSpec` contains command, args, env, working_dir and label. `message.rs` exposes Stop/Cancel and existing Stdout/Stderr/Started/SpawnFailed/Exited/Error events. Both supervisors explicitly use null stdin. The process-crate terminal additions were reverted and must not return.
- `ProcessActor` and the Linux/Windows supervisors already own spawn, termination, reaping and output-reader threads. Windows admits the child into a kill-on-close Job through `PROC_THREAD_ATTRIBUTE_JOB_LIST` before it can execute. Preserve that invariant and current default behavior.
- Paused app files `local_control.rs`, `protocol.rs`, `remote_terminal.rs`, `terminal_cli.rs`, and main wiring remain. They include unavailable terminal API references; this is an existing incomplete baseline, not a working terminal feature.
- Private same-user IPC already exists: Unix socket/lock ownership and permissions; Windows named-pipe owner-only DACL, local-client restriction and server-user checks. Existing application streams provide the authenticated network path; no independent general-purpose RPC framework was found in the inspected Switchboard/core sources.
- `IrohDriver::build` in `crates/iroh-driver/src/iroh_driver.rs` calls `clear_ip_transports()` for custom relays, so this deployment already uses relay-only transport. It also currently skips custom-relay certificate verification. Do not change that unrelated policy here or claim it was fixed.
- The current Wine image recipe pins Wine 11.0 and genuine Windows PowerShell 7.6.6/.NET 10. PowerShell executed under Wine with a console, but **the intended all-pipes child launch is unverified**. Verification below is mandatory; a zero exit code without command output is not proof.
- Read-only runtime inspection found `switchboard-windows` using the old node/sshd launcher and volume `switchboard-windows-state:/wine`, and diagnostic container `switchboard-pwsh-runtime`. No operator process was running at inspection. Recheck immediately before operational changes. Preserve `.config/switchboard/identity.key` and the member identity at `/wine/drive_c/ProgramData/Switchboard/identity.key`.

## Approach

### 1. Add only opt-in managed stdin

In `crates/process`, leave `ProcessSpec`, `ProcessCommand`, `ProcessOutput`, `spawn_local_process`, and `spawn_local_process_with_resources` source-compatible and semantically unchanged. Default children still get null stdin. A separate opt-in spawn matches the existing explicit resource-aware spawn pattern and avoids modifying every caller/spec literal.

Add `src/stdin.rs` and export these symbols from `src/lib.rs`:

```rust
pub struct ProcessStdin { /* private, not Clone */ }
impl ProcessStdin {
    pub async fn write_all(&mut self, bytes: Vec<u8>) -> std::io::Result<()>;
    pub async fn close(&mut self) -> std::io::Result<()>;
}
pub fn spawn_local_process_with_stdin(
    blocking: &swactor_engine::BlockingWorkSender,
    ctx: &swactor::actor::Ctx,
    sender: &swactor::runtime::ExternalSender,
    spec: ProcessSpec,
    output: ProcessOutputConfig,
) -> Result<(swactor::actor::ActorAddress, ProcessStdin), swactor::Error>;
```

Implement this beside the existing helper in `spawn.rs`; factor private construction rather than duplicating process actors/supervisors. Extend only private `ProcessActor::new`/`ProcessSupervisorThread::start` plumbing with an optional input receiver. `ActorAddress` still identifies the existing process actor; spawn success still means actor creation, with OS success/failure reported by existing outputs.

Use a Tokio bounded channel of capacity **1** for private Write/Close requests, each with a oneshot acknowledgment. Add `tokio = { workspace = true, features = ["sync"] }` to process production dependencies for channels only; do not construct a runtime or spawn executor tasks in this crate. This direct dependency reuses the engine's existing Tokio stack.

Input contract:
- Maximum write is **16 KiB**; larger requests return `InvalidInput` before enqueueing. An empty write on an open handle succeeds without an OS write.
- A write completes only after all bytes reach the OS pipe; this does not mean PowerShell executed them. One non-cloneable mutable handle preserves FIFO order. One in-flight request plus one queued request bounds new pending input to 32 KiB.
- `close` closes stdin after prior accepted writes, is idempotent, and prevents later writes (`BrokenPipe`). Already terminated/unavailable input counts as closed for `close`, but writes fail.
- Dropping the input handle closes the sender; accepted writes drain before EOF. Dropping it alone does not cancel a generic process. The app session guard is responsible for cancellation.
- Spawn failure, writer/thread admission failure, child exit and cancellation settle all accepted acknowledgments; no future waits forever. Cancellation of a write future does not promise that already accepted bytes were not written.

For each opt-in child, set `Stdio::piped()` on stdin, take its `ChildStdin`, and create exactly one engine-owned writer via `BlockingWorkSender::spawn_owned_thread`. The writer performs FIFO blocking `Write::write_all`, handles Interrupted, acknowledges results, and closes the pipe on Close/channel EOF. Do **not** block `ProcessActor` or the supervisor wait/command loop on a pipe write: that would prevent cancellation when a child stops reading.

Reuse the owned `process-input-writer`/kill-before-join pattern already present behind Linux `crates/process/src/operations.rs::SupervisedChild::spawn` (one-shot input at roughly lines 852–965). That public API accepts a finite `Option<Arc<[u8]>>` and is Linux-only, so it does not already solve persistent portable managed stdin. Do not refactor that existing helper or replace Windows supervision; adapt the established ownership pattern to the new bounded request writer.

Store/join the writer with the existing child owner. On cancellation/error/normal exit, first perform existing group/Job cancellation and leader reaping so child read ends close and blocked writes wake; then settle/drain pending requests and join the writer, retaining existing output-drain-before-terminal-event ordering. Preserve Linux group ownership, Windows atomic Job admission and existing Stop/Cancel behavior. Writer admission failure after OS creation follows the existing post-spawn supervisor-error cleanup path, not a false SpawnFailed event. No additional Windows console/ConPTY features or native process-launch implementation are needed.

Also provide an independent **supervisor-triggered input shutdown**, not merely child termination: an idle writer can be blocked waiting for requests while the caller still holds its input handle. Store a closed flag and a weak request sender in the private writer control. Shutdown sets closed and upgrades the weak sender only long enough to `try_send` a private Shutdown wake; if the queue is full, the writer checks closed before its next request/write instead. Dropping the last public handle still closes the channel because the supervisor does not retain a strong sender. Reject new writes once closed, fail/drop queued acknowledgments, and wake both idle and blocked writers before joining. Test ordinary exit and Cancel with an idle retained input handle as well as saturated input.

### 2. Replace the paused terminal path with a pipe-session adapter

This step depends on step 1. Steps 2–3 form one coordinated app cutover: update the protocol, service, CLI and main together, then build the app, rather than leaving intermediate callers of removed terminal APIs. The process crate can be checked independently first. Add no process spawning to Switchboard outside `swactor-process`.

Add `pub runtime: swactor::runtime::Runtime` to `remote_shell::Service` and pass the existing `runtime.clone()` from main. Use `runtime.spawn(ShellSessionActor { ... })` to obtain the actor Ctx required by the process helper, and `runtime.create_sender()` for its existing process-control route; do not invent an async unmanaged spawn path. Construct each `ProcessSpec` with `command = self.shell.clone()`, the arguments below, empty env overrides, inherited node working directory (`working_dir: None`) and `label: Some("remote-shell".to_owned())`.

Rename `apps/switchboard/src/remote_terminal.rs` to `remote_shell.rs` and `terminal_cli.rs` to `shell_cli.rs`, and update all main imports/calls. Reuse the existing service topology: local private IPC → daemon → authenticated iroh bidirectional stream → remote session. Keep `local_control.rs`'s endpoint namespace, permission checks, locking, stale-endpoint handling and peer verification; it is already suitable for this role and requires no second server.

Set the network ALPN to **`b"swactor/shell/1"`** on both sides and remove the old ALPN. Keep the current name-or-full-public-ID selector. Unique names resolve using existing authenticated Describe/Name exchanges with Alive peers; duplicate names fail with the existing instruction to use a full ID. No reachable match is an error, not an auto-enrollment/pairing action.

In `protocol.rs`, retain the five-byte header (one tag byte + big-endian u32 length), the **16 KiB** payload limit, UTF-8 validation for text and bounded error messages. Replace the enum and all codec matches in one cutover:

| Tag | Frame | Payload |
|---|---|---|
| 0 | `Open { target: String }` | nonempty UTF-8 target, at most 256 bytes |
| 1 | `Describe` | empty |
| 2 | `Name(String)` | UTF-8 name, at most 256 bytes |
| 3 | `Ready` | empty |
| 4 | `Stdin(Vec<u8>)` | raw bytes, at most 16 KiB |
| 5 | `Stdout(Vec<u8>)` | raw bytes, at most 16 KiB |
| 6 | `Stderr(Vec<u8>)` | raw bytes, at most 16 KiB |
| 7 | `Exit(i32)` | four-byte big-endian signed code |
| 8 | `Error(String)` | UTF-8, at most 4096 bytes |
| 9 | `StdinClosed` | empty |
| 10 | `Ping` | empty; daemon-to-local-CLI only, ignored by the CLI |

Remove dimensions, Resize, merged Output and terminal Close semantics. Unsupported tags, malformed lengths, partial-frame EOF and invalid opening order are errors. `StdinClosed` is ordered EOF, **not** connection cancellation. It must be followed by output/Exit, not an immediate stream teardown. Read futures must remain alive across concurrent output selection, or have a dedicated reader, so a partially read frame cannot be discarded and desynchronize the stream.

Preserve authenticated peer gating **before Describe or process creation**: only `peer.0 == operator.as_bytes()` may use the shell service; reject others with application close code **1** and reason **`operator identity required`**. Validate Open's resolved full target ID against the receiver identity. Cluster enrollment and advertised names never grant operator authority. Bind local control only when the local node holds the pinned operator identity.

Add one private `ShellSessionActor` in `remote_shell.rs`:
- Give it the engine blocking capability and runtime sender. In `on_start`, use `spawn_local_process_with_stdin` with `ProcessOutputConfig::disabled(ctx.self_addr())`. Install a process-cancellation guard immediately when the process actor address becomes known, before any fallible/async handoff. Move the guard, process address and input handle through the oneshot to the stream owner; failed/abandoned handoff drops the guard and cancels the process. If the session actor is stopped before handoff, its owned guard cancels too. Its incoming message type is existing `ProcessOutput`.
- Wait for real `ProcessOutput::Started` before Ready. Forward SpawnFailed/supervisor Error as protocol Error; no Ready on failed creation.
- Map Stdout/Stderr to distinct frames and Exited to the actual status (`Code(c) → c`, `Signal(s) → 128+s`, Unknown → 1). Ordinary shell stderr is **not** a protocol failure.
- Bridge process events to the stream task with a bounded 256-event channel; if this new bridge overflows, explicitly fail with **`remote output consumer stalled`**, cancel the process and stop the session actor using a separate one-shot failure notification. Never silently drop output or add an unbounded app queue. Preserve existing process-core output routing rather than redesigning its queues in this stdin change; this does not claim globally bounded core output memory.
- A normally dropped failure notifier is not a failure: continue draining the ordered event channel to its terminal event. Only an explicit overflow/error value preempts normal output; losing a notifier sender on actor completion must not mask Exited.
- Stop the session actor after terminal output; abandonment/receiver closure stops it too. The guard issues existing `ProcessCommand::Cancel` on stream/connection cancellation, startup abandonment or abnormal drop. Do not assume a spawned actor is automatically stopped when its parent actor disappears. Ordinary process completion disarms the guard.

Drive input and output independently at **both member and daemon**: the member input pump awaits stdin write acknowledgments while output keeps draining; the daemon input pump forwards StdinClosed and stays alive for output/Exit rather than winning the outer select and tearing down the stream. Closing an already closed child input is harmless. If a write gets BrokenPipe, stop accepting input and let the output pump deliver the authoritative process terminal event; do not replace a real Exited(23) with an input-error exit. Other input I/O failures are protocol errors. On actual IPC/QUIC disconnect, cancel the whole request and its process. Ending one session never stops either node or another session.

Observe CLI loss even when its stdin pump is blocked forwarding input: the daemon's single local-output writer sends an empty **Ping once per second** while awaiting remote startup or remote output. A closed local pipe/socket makes this write fail and cancels the outgoing connection, releasing a backpressured remote child. This is local IPC liveness, not a terminal or a new remote job API. The CLI accepts/ignores Ping both before Ready and during streaming, before enqueueing output data. Keep the startup/remote read futures pinned across watchdog ticks to preserve partial frames. Hold a connection-close guard as soon as remote dial succeeds so abandoning startup also closes/cancels the remote request. Add only the exact external-I/O timing boundaries for these watchdog reads, not a broad policy exemption.

Windows shell arguments are exactly `-NoLogo -NoProfile -InputFormat Text -OutputFormat Text -Command -`, with `-Command -` last. **Do not add `-NonInteractive`**: it unnecessarily changes Read-Host/confirmation behavior for manual control. Normal Windows uses existing default `powershell.exe`; Docker keeps the existing `--shell Z:\opt\powershell\pwsh.exe` override. Use PowerShell's documented standard-input command loop, not a custom eval wrapper or one child per command. Keep the existing Unix shell default/override behavior without PowerShell-only arguments so local process tests remain useful; Windows is the required real E2E target.

Update the five existing `remote_terminal::Service` resource-deadline entries in `tools/actor-control-flow-lint/timing_policy.rs` for the clean module cutover: retain renamed request/dial/describe/local-opening boundaries (10s, 10s, 3s, 10s); move the old nested 30s child-admission boundary into `remote_shell::Service::await_startup`. That function is allowed two timeout callsites: the absolute 30s admission deadline and a one-second watchdog around the **same pinned** admission read. Add `remote_shell::Service::forward_output` with one timeout callsite around each pinned external read for the one-second IPC probe. Match exact compiler-reported closure paths if refactoring renumbers them; purpose/count remain as specified. No generic timing exemption.

The watchdog helpers are private Service methods with exact interfaces:
```rust
async fn await_startup<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    &self, remote: &mut R, local: &mut W,
) -> anyhow::Result<()>;
async fn forward_output<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    &self, remote: &mut R, local: &mut W,
) -> anyhow::Result<()>;
```
No equivalent idle-IPC-disconnect probe exists in the current pumps. `await_startup` validates the remote Ready/Error while writing local Ping on watchdog ticks; the caller then writes local Ready. `forward_output` forwards Stdout/Stderr/Exit/Error and writes local Ping on idle ticks. One task owns local writes at a time; there are no concurrent interleaved frame writes. Keep the existing dial deadline; before dial succeeds no remote child exists, and after it succeeds the connection guard owns cancellation through opening and the 30s admission wait.

### 3. Make `connect` a lightweight plain-stdio client

Keep main's early `connect <computer>` dispatch, adjacent-bootstrap lookup, one-worker engine-owned I/O execution and completion/status handling. It must not load/create a node identity, initialize an iroh endpoint, join the cluster or spawn the remote child locally.

Replace all of the old raw-mode client with ordinary async stdin/stdout/stderr in `shell_cli.rs`, running inside the existing engine-hosted task. Use `tokio::io::{stdin, stdout, stderr}` and bounded frame readers; no raw Tokio runtime or raw `tokio::spawn`. The engine backend already uses `shutdown_background` for non-cancellable stdio work, so remote completion must not wait for the user to press Enter. The CLI owns no remote OS child and main exits after flushing delivered output and closing IPC.

In `apps/switchboard/Cargo.toml`, change the existing Tokio dependency to `tokio = { workspace = true, features = ["io-std"] }`: workspace `io-util` alone does not expose Tokio's stdio functions.

- Send Open with just the target; await Ready/Error while ignoring local Ping frames. If stdin is a terminal, emit one connection/help banner on stderr. Do not fabricate a remote prompt or command-completion markers.
- Read stdin in chunks no larger than MAX_DATA and forward bytes unchanged. Local OS cooked input supplies basic line editing/echo; no TTY requirement, custom history, key map or terminal emulator.
- On stdin EOF, append a newline only if nonempty input lacked a final LF, send StdinClosed, and keep receiving until Exit/Error. This supports piped scripts and final unterminated commands.
- Write Stdout and Stderr to their corresponding local streams, preserving bytes and order within each stream; do not claim a total ordering between the two. Stream output while input remains open.
- Return the remote Exit code. Missing daemon, unreachable/ambiguous peer, spawn failure or protocol/transport failure returns 1 with stderr diagnostics. A normal EOF is not an error.
- No CLI raw mode means no restoration machinery is needed. Leave Ctrl-C/window-close behavior to normal OS process termination: closing IPC makes the daemon cancel that session. There is no special Ctrl+] escape. Remove the old CLI signal/raw-console/key-mapping code.

Remove app-only `crossterm` and `futures-util` dependencies and no-longer-used Windows console feature flags; keep Windows named-pipe security/identity features and libc required by local_control. Rename `examples/terminal_access_probe.rs` to `examples/shell_access_probe.rs`, update the ALPN and messages, and reuse its fresh-identity authorization test. Clean-cutover search must find no remaining `spawn_terminal`, `TerminalEvent`, `TerminalSize`, `Frame::Resize`, `swactor/terminal/1`, crossterm, or old module imports in the Switchboard/process feature files; unrelated uses elsewhere are not targets.

### 4. Supply the PowerShell-only Docker dummy and passive daemon

Candidate artifact/image preparation depends on successful steps 1–3 and native/Windows builds and happens **before verification B**. Normally do the original-key daemon/live-dummy rollout after B/C pass. If Wine alone blocks the Windows gate, keep the current dummy unchanged, finish the reachable native/authorization checks and start the native daemon as a clearly reported partial deliverable; do not claim remote Windows control passed. Do not stop the current dummy while preparing/testing its replacement. Reuse `apps/switchboard/wine/Dockerfile` pins:
- Wine package `11.0.0.0~trixie-1`; source SHA-256 `c07a6857933c1fc60dff5448d79f39c92481c1e9db5aa628db9d0358446e0701`.
- Official Windows x64 PowerShell 7.6.6 ZIP SHA-256 `02fe458be20493fbdf43f61ea20610b811ee6c738ab1676c61b9cfcd1a33c860`, executable `/opt/powershell/pwsh.exe`.
- Existing Wine crypt32/socket source fixes and API probes remain; they are not permission to add more Wine work. No Linux PowerShell, PTY/ConPTY, native-Windows-DLL override, authentication/ownership weakening, or extra GUI runtime as a hidden fallback.

Before gate B, rebuild the Windows binary and manually refresh the existing Windows distribution ZIP from exactly that binary and `apps/switchboard/bootstrap.json` using a fresh temporary archive followed by atomic replacement. `cargo build` still does not package automatically. Build the candidate image from that refreshed ZIP, never the stale pre-change archive. Docker's explicit build-context whitelist must include only its actual recipe inputs; never copy the repository, operator state or private keys into the image.

```sh
mkdir -p target/switchboard-dist
stage=$(mktemp -d target/switchboard-package.XXXXXX)
zip -q -j "$stage/switchboard-windows-x86_64.zip" \
  target/x86_64-pc-windows-gnu/debug/switchboard.exe apps/switchboard/bootstrap.json
mv "$stage/switchboard-windows-x86_64.zip" target/switchboard-dist/switchboard-windows-x86_64.zip
docker build --platform linux/amd64 -f apps/switchboard/wine/Dockerfile \
  -t switchboard-powershell:local .
```

After gates B/C pass, use that verified `switchboard-powershell:local` image to recreate only the task-owned `switchboard-windows` container after confirming its identity volume and fixture label still match. Preserve `switchboard-windows-state`; do not delete/reinitialize its contents. New launch has one Windows node and **no sshd**:

```sh
docker run -d --init --name switchboard-windows \
  --label swactor.fixture=switchboard-powershell --network bridge \
  --mount type=volume,src=switchboard-windows-state,dst=/wine \
  --mount "type=bind,src=$PWD/apps/switchboard/bootstrap.json,dst=/opt/switchboard/bootstrap.json,readonly" \
  switchboard-powershell:local \
  /opt/wine-stable/bin/wine /opt/switchboard/switchboard.exe \
  --state 'C:\ProgramData\Switchboard' --name windows-wine --dashboard-port 9091 \
  --shell 'Z:\opt\powershell\pwsh.exe'
```

Do not pass `-t`, `-i`, `-p`, host networking, host executable bind mounts, SSH credentials or the master's private key. New image contains the rebuilt member binary. Wine prefix/node state remains persistent. Stop/remove only obsolete task-owned diagnostic resources after their needed diagnostics are captured; leave unrelated containers alone.

Run the operator as the regular existing node in a detached Linux session, not a new daemon subcommand or installer. Systemd is unavailable here; use `nohup setsid -f` with stdin `/dev/null`, private log/PID files and the existing identity:


Before running any identity command for the live daemon, require the existing `.config/switchboard/identity.key` file to exist; hash it and save its permissions. Compare `target/debug/switchboard identity --state .config/switchboard` with `operator_public_key` in the adjacent bootstrap. A mismatch or missing key stops live rollout with an explicit diagnostic: never regenerate the operator key or rewrite the trust pin to make it match.
```sh
# Run from repository root; preflight verifies any existing listener/process first.
( umask 077
  nohup setsid -f sh -c '
    echo $$ > .config/switchboard/daemon.pid
    exec target/debug/switchboard --state .config/switchboard --name operator
  ' </dev/null >>.config/switchboard/daemon.log 2>&1
)
```

Record/check the launch PID against command line and working directory; never kill by name or trust a stale PID alone. If a known existing operator uses this state, stop it gracefully before replacement. If port 9091 belongs to an unrelated process, leave that process alone and add existing `--dashboard-port 0` to this operator launch, obtaining its dashboard URL from the log. Keep key contents/permissions unchanged. Verify its public ID still matches bootstrap and its private control listener is ready. No automatic boot service, new daemon CLI, or second operator identity is introduced.

## Critical files & anchors

- `crates/process/src/supervisor_windows.rs::ProcessOwner::{spawn,finish}` — atomic Job admission and kill/reap-before-reader-join must also release a blocked stdin writer.
- `crates/process/src/supervisor.rs::{supervisor_thread_main,finish_with_exit,finish_with_error}` — all Linux completion/error paths must settle pending input and join it after child/group cleanup.
- `crates/process/src/actor.rs::{on_start,on_stop,handle_thread_event}` — carry opt-in input ownership without changing existing lifecycle semantics or blocking actors.
- `apps/switchboard/src/local_control.rs::{bind,connect,Listener}` — retain its real same-user authentication and stale/live-endpoint protection; daemon `--state` does not change the per-user IPC lookup.
- `tools/actor-control-flow-lint/timing_policy.rs` existing five Switchboard entries near lines 159–193 — move exact external-I/O boundaries with the module rename, not a broad lint exemption.

## Verification

All commands run from `/home/aaron/data/swactor-development`. Prerequisites: Cargo toolchain/current GNU Windows target and linker, Docker, Bash, zip/unzip, jq, timeout and reachable configured relay. `apps/switchboard/bootstrap.json` remains adjacent to executable copies. Do not use Python on the friend's machine or add a runtime wrapper to the ZIP.

### A. Deterministic process-library checks

Add `crates/process/tests/stdin_process.rs` using the real self-invoked child/harness conventions in `public_api_stage2.rs` and `windows_process.rs`. Tests must prove actual child behavior, not source strings or counters:
1. Existing default spawn gets EOF/null stdin and existing APIs remain usable.
2. Opt-in writes `first`, waits for child acknowledgment before sending `second`, then closes: exact ordered bytes and both output streams arrive before expected exit. Output must arrive **before EOF**, detecting buffered/unusable interactive input.
3. Binary bytes and payloads larger than one OS pipe buffer pass via multiple <=16 KiB writes; verify exact bytes/digest, not just length.
4. >16 KiB input rejects deterministically; close twice succeeds; write after close fails. A final accepted write precedes EOF.
5. Failed OS spawn and early child exit resolve pending write/close operations instead of hanging.
6. Cancel a real child that has announced readiness but deliberately never reads stdin, with a write outstanding; assert write failure, real child/owned-descendant reaping and joined cleanup. Use controlled child handshakes and process handles/pidfds, not sleep-as-proof or PID reuse assumptions.
7. Drop the input handle to deliver EOF without killing an otherwise healthy child. Cancel/drop the process owner to release all pending acknowledgments.
8. Exit normally and Cancel with the input handle retained but no write outstanding; require owner cleanup to finish without waiting for that handle to be dropped. This specifically catches an idle writer stranded in receive.

Run the narrow target and existing baseline process contracts:

```sh
cargo test -p swactor-process --test stdin_process
cargo test -p swactor-process --test public_api_stage1 --test public_api_stage2
cargo build -p switchboard
cargo build -p switchboard --target x86_64-pc-windows-gnu
cargo test -p switchboard --bin switchboard
cargo build -p switchboard --example shell_access_probe
cargo test -p swactor-process --target x86_64-pc-windows-gnu \
  --test stdin_process --test windows_process --no-run --message-format=json
```

Add only relevant app regressions: split/oversized/malformed shell frames; independent stdout/stderr; partial frames surviving concurrent output/watchdog ticks; EOF does not terminate output early; child input BrokenPipe does not mask its real exit status; local IPC security tests remain. Verify output-bridge overflow **adapter-locally** with a real controlled child and a deliberately unconsumed receiver, requiring explicit error and child cleanup; do not modify core queues or expose production test knobs to force it over Docker. Remove the old raw-key/resize tests with their obsolete code rather than re-pinning wording.

### B. Genuine Windows pipe-mode prerequisite

After the candidate ZIP/image preparation above and before live rollout, run the cross-compiled `stdin_process`/existing Windows process tests in a disposable prefix in that same image, without a Docker TTY. Obtain exact executable paths from Cargo's JSON output and mount them read-only under `/opt/process-tests`; run `wine <test.exe> --nocapture --test-threads=1` with an outer 90-second fuse.

Add a Windows-only ignored test named `windows_powershell_pipe_session` in `stdin_process.rs`, annotated `#[ignore = "requires the Windows PowerShell fixture"]`. Explicitly run it with `SWACTOR_POWERSHELL_EXE='Z:\opt\powershell\pwsh.exe'` and `wine <stdin_process.exe> --ignored --exact windows_powershell_pipe_session --nocapture`. The ignored test must fail if its environment/executable is absent, not skip or silently pass. Generic stdin tests remain runnable without PowerShell/Docker.

That test launches the configured Windows path through **the actual new process API**, with all three standard handles piped and the production PowerShell arguments. Send two commands while input stays open; require a first marker before sending the next, then explicit stdout/stderr markers and `exit 23`. Require real Started, output and Exited(Code(23)). A zero-code `wine pwsh` invocation, TTY test, mock or Linux shell does not satisfy this.

PowerShell reports `$IsWindows = $true`, version `7.6.6`, Windows `.NET 10...`, and an executable path ending in `\pwsh.exe`. If startup fails, a tiny Windows test child on the same supervisor path reports GetStdHandle/GetFileType/GetConsoleMode: stdin must be a valid **pipe**, not null or a console. Native diagnostics may enable FileSystem APIs in Windows **dev** dependencies only; production stdin uses ChildStdin and needs no new console features.

### C. Full daemon → relay → Docker PowerShell E2E

Add `tools/switchboard-powershell-e2e.sh`, a host Bash test utility, not part of the Windows distribution. It creates a private `mktemp` directory and exports `XDG_DATA_HOME="$work/data"` for every host fixture process. Stage the native executable, run its `identity --state "$work/operator"` to create a fresh **test** operator, and write a two-field public bootstrap from that ID and the `--relay` URL beside the staged executable. Bind-mount this **generated** file over `/opt/switchboard/bootstrap.json` in a uniquely named member with a fresh labeled volume. The detached test master uses `--state "$work/operator" --dashboard-port 0`. Never alter the real key, original volume, live public profile or real IPC namespace. The custom-relay driver disables direct IP transports; no Docker IP/port discovery or publication is used.

The script traps cleanup of only PIDs it started and Docker objects with its unique label; no global pkill/prune. Use a 180-second outer fuse and 30-second marker/exit bounds, preserving diagnostics on failure. FIFOs keep input open; open each writer after its CLI launch, and explicitly close **all active FIFO writer descriptors in every later child/daemon launch**, not just the first client. Capture stdout/stderr separately. Enable Bash job control for the SIGINT test so background clients do not inherit ignored SIGINT.

Exact public entry point:

```sh
timeout 180 bash tools/switchboard-powershell-e2e.sh --relay https://example.invalid:3341
```

Scenarios, with unique ASCII nonces to avoid banner/old-output false positives:
1. Start the Docker member **before** the detached test operator, prove its original generated member ID is retained when the operator appears, then connect by its unique name. Repeat with operator first. Nodes need no manual key/address exchange beyond the generated public bootstrap.
2. Keep the CLI input FIFO open. Send a command setting `$global:swactorProof`, creating a unique directory under `$env:TEMP`, changing into it, and printing `$PID`. Wait for its marker, then send another command printing the variable, current directory and PID. Require exact value/path and the **same PID**, proving no per-command subprocess or runspace reset.
3. Assert the Windows/version/framework/executable facts from gate B over the actual relay session. Forward a multi-line PowerShell block with a terminating blank line and require its output.
4. Send `[Console]::Out.WriteLine('OUT_<nonce>'); [Console]::Error.WriteLine('ERR_<nonce>')`; require each marker on its matching local descriptor. Also require ordinary `Write-Output $global:swactorProof` before stdin EOF, proving the real PowerShell pipeline works, not just direct Console calls. A normal nonterminating Write-Error must not terminate the session: a following marker still arrives.
5. Send `exit 23`; require CLI exit 23 and master/member still alive. Open another session and require no prior `$global:swactorProof` state. Repeat using the node's full public ID.
6. In a fresh session send a command with no final LF, close the input FIFO, require its output and clean session completion. Empty input closes cleanly too. The master stays usable.
7. Record a session's PowerShell PID and start time, run a long `Start-Sleep`, send SIGINT to the CLI, and require prompt CLI termination. In a new session, query that exact process identity and require it gone; the process-library child-tree test covers descendants. Repeat by abruptly terminating the CLI. Both nodes remain usable.
8. Close a connection during opening and while input is backpressured; require no orphan PowerShell and a subsequent successful session. Verify this actual cancellation path, including the local Ping watchdog; do not add production test controls to force core queue overflow.
9. Run `shell_access_probe` with a **fresh non-operator identity** against the test operator's new ALPN; require authenticated application rejection code 1. It must fail to open a shell even though the operator accepts membership enrollment.
10. Gracefully stop the test master during a session, require client failure and remote child cleanup, then restart it with the same key and obtain a new successful session. Stop/restart the member with its same volume; old session fails, later session succeeds and member ID is unchanged.
11. Assert no Docker published ports/host networking, no master private-state mount, original operator key fingerprint unchanged, and a separate CLI process that never creates an identity or binds an iroh endpoint.

Execution order is A → refreshed public ZIP/candidate image from step 4 → B → C → original-key/live-volume rollout. Do not replace a failing Windows stage with a Linux-only passing test. After C passes, perform the daemon/dummy rollout and show one manual `target/debug/switchboard connect windows-wine` session with a stateful command and `exit`. Leave that daemon and member running for the user; remove only temporary E2E fixtures.

## Assumptions & contingencies

- Confirmed choice: state persists only within a connected console. Ctrl-C/window close cancels that shell; there is no reattachment or retained-output store. EOF is ordered stdin closure and output draining, not an early network disconnect; Ctrl-C remains available to end a long-running command.
- Confirmed scope: if Wine prevents genuine pipe-mode PowerShell/Job ownership from working, collect the exact failure, finish reachable process/client tests, and report **Windows Docker E2E blocked/not passed**. Do not add Wine patches, GUI/PTY/ConPTY machinery, weaken Job admission, substitute Linux PowerShell or silently downgrade the runtime. Do not replace the user's running dummy or advertise a working end-to-end setup without that gate. Native Windows verification may then be requested separately; it is not assumed available.
- Node authorization uses the existing pinned operator identity and normal remote OS permissions, not administrator/UAC bypass. The friend's closing the app terminates its owned sessions.
- The configured relay is an external prerequisite. If it is unavailable, report the network failure and retain the unchanged identity/configuration; do not substitute direct Docker addressing, another relay, or a new enrollment mechanism.
- Existing user changes take precedence. Reinspect exact files/PIDs/container labels before edits or replacement. Preserve unrelated changes, private identities, member volume and unrelated running services.
