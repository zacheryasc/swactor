# swactor

A small, WASM-first actor runtime for Rust: one trait, location-transparent
addresses, and a built-in cluster. Actors are ordinary structs; a message is
any `Clone + Send + Sync` type; an address works the same whether the actor
lives in this process, on a peer, or behind NAT on another node.

## See it run

One command boots a supervisor — a real swactor engine with a real `iroh`
endpoint and the dashboard — plus a fleet of node processes that join it over
QUIC, then keeps that fleet alive:

```sh
cargo xtask demo    # --nodes 8 --port 9871 --docker also work
```

Open the dashboard it prints and watch the system act like one:

- **Fleet Control** (`/view/demo-control`) — the reconciler's
  current-vs-desired state as counters, each node's stage
  (`New → LeaseRequested → … → SwactorJoined → HandedOff`), and the
  command/result feeds. Press **kill** on a node: the reconciler notices the
  death and provisions a replacement, for real.
- **Fleet** (`/view/fleet`) — per-node cards with PID and lifecycle; click
  through to an actor roster and per-actor dossier.

Nodes are ordinary child processes (or, with `--docker`, scratch containers
on their own bridge network), so `kill -9` from a shell triggers the same
recovery. Ctrl-C tears everything down.

## Standalone node: Switchboard

`apps/switchboard` is a minimal swactor node, independent of Myelin: persistent
identity, trusted peers, relay connectivity, event-driven membership and
distribution actors, a read-only dashboard, and an operator-only piped shell.
No provisioning, SSH, or Docker dependency in the app.

Switchboard builds require Git and a native SHA-256 checkout, not a Gitless
source archive or the old SHA-1 repository:

```sh
git clone --branch development ssh://git@example.invalid:2223/zacheryasc/swactor.git
cd swactor
```

The [archived SHA-1 repository](https://example.invalid/code/zacheryasc/swactor-archive)
retains historical code and PR discussions. Converted hosted
branches and PR heads are preserved under `refs/archive/`; ordinary clones do
not fetch these refs. Fetch them explicitly when historical PR code is needed:

```sh
git fetch origin '+refs/archive/*:refs/archive/*'
```

`switchboard --version` (or `-V`) prints the full 64-character Git commit ID,
with `-dirty` appended if the build checkout contains staged, unstaged, or
non-ignored untracked changes anywhere in the repository. This is source
provenance, not a binary/toolchain fingerprint; dirty builds do not identify
their uncommitted contents. Install only builds from clean commits.
Cargo refreshes the identity on every build, including Git-only changes and
linked worktrees, without `cargo clean`. The executable needs neither Git nor
bootstrap/state files to report its embedded version.

Build the app and prepare a deployment bootstrap in ignored local configuration.
The checked-in template uses iroh's public relays and contains an intentionally
invalid `operator_public_key` placeholder. Keep the operator's existing state
directory when upgrading; do not generate a replacement identity.

```sh
cargo build -p switchboard
mkdir -p .config/switchboard
test -f .config/switchboard/bootstrap.json || \
  cp apps/switchboard/bootstrap.json .config/switchboard/bootstrap.json
target/debug/switchboard identity --state .config/switchboard
```

Replace the placeholder in `.config/switchboard/bootstrap.json` with the printed
public ID. Nodes refuse to start until a valid operator key is configured.
Then copy the configured bootstrap beside the executable and start the operator:

```sh
cp .config/switchboard/bootstrap.json target/debug/bootstrap.json
target/debug/switchboard --state .config/switchboard --name operator
```

Open `http://127.0.0.1:9091/`. The shared Fleet dashboard shows the local node
and joined remote members on the pinned operator, without an orchestration
service. Cards show CPU, memory, storage, GPU and network summaries; open a node
for per-thread CPU history, capacities, GPU names, interfaces and its actor roster.
Members keep a local dashboard and serve the same telemetry to the operator.

Each node samples `host.cpu`, `host.memory`, `host.storage`, `host.gpu` and
`host.net` independently on engine-owned blocking workers at one-second intervals.
CPU/network rates need two samples. The existing CPU, memory, storage and network
collectors use Linux host interfaces; GPU collection requires NVIDIA's `nvidia-smi`.
Unavailable probes report diagnostics, not invented zero readings. Upgrade member
binaries as well as the operator: older members do not publish hardware channels.

The shared Telemetry live explorer at `/view/telemetry/live` exposes local and
collected remote streams, including the `host.*` channels, `runtime.actors` and `switchboard.node`.
The latter contains node identity, operator/member role, relay, peer connectivity,
membership, join status, and build provenance (`version`, `git_commit`,
`git_dirty`). Startup logs also print `version`. JSON snapshots are at `/api/view/fleet` and
`/api/view/telemetry/live`; `/events` streams live frames over SSE.
HTTP defaults to loopback; remote telemetry uses the existing authenticated
QUIC transport. Switchboard owns no custom dashboard HTML.

To expose the dashboard, add `"dashboard": {"bind": "192.168.1.10:9091"}` to the
existing `bootstrap.json` beside that node's executable, using its own LAN IP.
Omitting `dashboard` keeps `127.0.0.1:9091`. IPv6 addresses use `[address]:port`;
`0.0.0.0:9091` listens on all IPv4 interfaces, not just LAN. Restart the node to
apply the setting. `--dashboard-port` overrides only the port, not the bind IP.

The bootstrap pins the operator public key. Fresh nodes can enroll with the
operator without a manual two-way identity exchange: enrollment is open, but
clients trust only the pinned operator. Joining does not confer operator authority.
Bootstrap changes are trust changes; distribute them deliberately.

Omit `relay_url` to use iroh's public n0 relays and signed address discovery.
Discovery publishes the node's public identity and relay address, allowing peers
on different home relays to find each other; it does not grant shell authority.
For a self-hosted fleet, add `"relay_url": "https://relay.example.com"` to the
local deployment bootstrap and distribute that configured copy to all nodes.
Explicit custom-relay mode does not use public address discovery.
`--relay URL` still overrides the bootstrap setting.

Distribute a ZIP containing exactly `switchboard` (or `switchboard.exe`) and the
configured `bootstrap.json`, not the checked-in template. No launcher, script, or
packaging command is part of the app. The bootstrap contains `operator_public_key`,
an optional `relay_url`, and an optional `dashboard.bind` address. Private identity
keys and state must never be included.

For the Windows GNU build:

```sh
cargo build -p switchboard --target x86_64-pc-windows-gnu
```

Cross-compilation requires the corresponding Rust target and GNU linker.

Extract both files together. Launch the extracted `switchboard` (or
`switchboard.exe`) by its path from any working directory: it loads
`bootstrap.json` beside the executable, not from the working directory. A missing
or invalid bootstrap file is a startup error. On POSIX, use an extractor that
preserves executable permissions, or run `chmod +x` on the extracted binary.

Identity is persistent in the default per-user state directory; `--state DIR`
overrides it. The existing operator must retain its known identity:

```sh
target/debug/switchboard --state .config/switchboard --name operator
```

Retain private state for a stable identity, never distribute it, and never share
one state directory between running nodes. Ctrl-C or SIGTERM stops the node.
Retain `telemetry-generation` alongside the identity: each startup advances the
stream lifetime so observers can distinguish a restarted node from old frames.
Shell access requires the pinned operator identity and retains ordinary remote
OS permissions; enrollment never grants shell access or administrator rights.

Iroh can establish direct IP connections, with relays as fallback. HTTPS relays,
including custom relays, use normal TLS certificate verification; self-signed
relay certificates are no longer implicitly trusted. Plain HTTP loopback relays
remain supported for isolated tests. Switchboard does not alter relay-server
configuration.

### Persistent Linux services

The operator and members run the same foreground executable; the operator role
comes from its retained identity matching `bootstrap.json`, not a separate
orchestrator program. Install the executable and bootstrap together in a stable
directory outside the build tree. Keep private state separate from releases and
preserve `identity.key`, `names.json` (operator), and `telemetry-generation`.

Use the host's existing supervisor rather than assuming systemd:

- **systemd:** `Type=simple`, an explicit account, `UMask=0077`,
  `Restart=on-failure`, and `KillMode=control-group`. User services need lingering
  to run before login and after logout.
- **SysV:** a boot-enabled init script plus a real respawning supervisor such as
  `daemon(1)`. A backgrounded process alone does not provide restart supervision.
  Put the service tree in a dedicated cgroup and clean it on stop/restart.
- **OpenWrt:** an enabled `/etc/rc.common` service with `USE_PROCD=1`,
  `procd_set_param respawn`, and stdout/stderr directed to the system log.

Set `HOME`, the shell path, and the state path explicitly. The operator CLI must
run as the same user with the same application-data environment as the daemon:
its control socket is per-user, even when `--state` overrides identity storage.
Shells inherit the service account's privileges; root members expose root shells
to the operator. Keep dashboards on loopback. A running service without a usable
route and DNS to its relay cannot join the fleet.

Before relying on an installation, verify a shell and its exit status, then
restart the service and check autonomous reconnection with unchanged public IDs.
Verify new member IDs through the installation channel before trusting names;
public enrollment and first-use names are not device approval.

Switchboard's network telemetry policy is separate from the generic telemetry
crate: members serve only their pinned operator, and the operator does not serve
network telemetry pulls. Public enrollment does not grant telemetry access.
Collected stream IDs must match the authenticated member's public key; initial
and subsequently declared channels must belong to that same stream/lifetime.
Malformed or foreign-source declarations are rejected before dashboard publication.
Switchboard bounds automatic collectors (32), concurrent member pulls (4), channels
per stream (256), and request/header waits (10 seconds). These application limits
are not a comprehensive transport-level denial-of-service defense. The local
dashboard remains readable by local users and should stay bound to loopback.

### Live release procedure

There is no repository-wide one-command deployer yet. Use this explicit release
contract rather than deploying whichever executable happens to be in `target/`:

1. Commit the tested changes and push the intended revision. Build with `--locked`
   from that clean revision for each required Linux architecture.
2. Freeze the binaries and public bootstrap in a release directory; record the
   full `--version`, SHA-256 hashes, target identities, and service startup methods.
3. Reach enrolled members through Switchboard. Stage the binary beside the live
   executable, verify its hash and revision, preserve the prior executable, then
   rename the staged file into place. Preserve keys, name pins and telemetry state.
4. Restart with the host's existing supervisor. Expect existing sessions to end.
   Schedule restarts outside the member's process group, or submit an asynchronous
   service restart and verify reconnection rather than treating connection loss
   as proof of failure or success.
5. Verify the **running process's** revision, unchanged identity, and an exec
   command with exact input/output and a nonzero exit status. Record per-host
   results; restore the prior binary and restart if acceptance fails.

An unprivileged system-service member can update without SSH when its account
owns the installation directory and may restart only its own service. A root-owned
sudoers rule can authorize the exact command
`/usr/bin/systemctl --no-block restart switchboard.service`; keep the unit file
root-owned and `User=switchboard`. This does not grant arbitrary root commands.
Do not silently fall back to SSH: unavailable or insufficiently privileged targets
remain pending unless that access is explicitly authorized.

### Interactive shells and redirected I/O

Keep the operator node running with its existing key, then use a separate client:

```sh
target/debug/switchboard connect windows-wine
target/debug/switchboard connect linux-demo
# A full public node ID also works; an unbound duplicate name requires the full ID.
printf 'Write-Output "hello"\nexit 23\n' | target/debug/switchboard connect windows-wine
```

The CLI uses private same-user IPC to the operator daemon, which opens an
authenticated `swactor/shell/1` stream through the relay. It creates no node
identity or transport endpoint. Only the pinned operator may describe or control
a member; public enrollment and advertised names do not confer that authority.

The operator remembers a friendly name's public key on first use in `names.json`
under its existing state directory. That binding survives restarts and offline
periods; another device advertising the name cannot replace it. First use is
trust-on-first-use, not installation approval; use an independently verified full
public ID when necessary. To explicitly release an old name:

```sh
target/debug/switchboard forget-name linux-demo
```

This removes only the alias, not the device or existing sessions. The next named
connection applies first-use discovery again. Existing keys and bootstrap stay intact.

Each connection owns one shell, preserving variables and working directory until
it exits or the client disconnects. Reconnecting starts fresh; there is no
reattachment or retained output. The CLI returns the real shell exit status.

When stdin, stdout, and stderr are all terminals, the session uses a native Linux
PTY or Windows ConPTY. Prompts, cursor movement, editing, history, console programs,
and window resizing belong to the remote shell. Ctrl-C cancels the input line or
interrupts the running command without ending the shell. Ctrl-D exits from an empty
prompt; within a line it deletes the character under the cursor. Ctrl-] disconnects.
There are no input-line receipts or synthetic prompts.
The client restores its local terminal modes on normal exit, disconnect, and errors.
Closing the client cancels that session's owned process tree, not either node.

Redirect any standard stream to select ordinary pipes instead. Stdout and stderr
remain separate and byte-exact, without terminal escape sequences or client
feedback. Stdin EOF finishes an unterminated final command with a newline, closes
remote stdin, and keeps draining output. Ctrl-C cancels this piped session.
Shell output uses an explicit bounded process stream, not actor-message ordering.
Slow readers backpressure the child; normal completion drains output before exit.
Cancellation remains independent of full input/output buffers. A saturated local
terminal input queue fails explicitly rather than silently dropping keystrokes.
Connections that receive no authenticated transport traffic are closed after
30–35 seconds under normal scheduling, even while QUIC retries alternate paths.
QUIC keepalive replies preserve quiet commands; this is not an output-idle timeout.

Windows defaults to `powershell.exe`; `--shell PATH` selects another executable.
Interactive PowerShell starts without profiles and configures PSReadLine's Emacs
key bindings, with predictive suggestions disabled when supported. Piped PowerShell
uses `-NoLogo -NoProfile -InputFormat Text -OutputFormat Text -Command -`. Unix uses
`$SHELL` or `/bin/sh`, adding `-i` for interactive sessions.

### Direct execution and streaming files

```sh
switchboard exec linux-demo -- printf '%s\n' 'one literal argument'
printf 'input bytes' | switchboard exec linux-demo -- cat
# Shell interpretation is explicit:
switchboard exec linux-demo -- sh -c 'uname -a; exit 23'
# Download and upload (ordinary streaming copies, not atomic file replacement):
switchboard exec linux-demo -- cat /remote/file > local-file
switchboard exec linux-demo -- sh -c 'cat > "$1"' sh /remote/file < local-file
```

`exec` uses the same operator authorization, pinned device names, and session
ownership as `connect`. It executes the program and arguments directly, without
implicit shell parsing or expansion, and always uses pipes—even from a terminal.
The `--` separator and program are required. Stdin is byte-exact: EOF closes it
without appending a newline; stdout/stderr remain separate and the CLI returns the
program's exit status. Disconnect cancels the owned process tree; requests are
never automatically replayed.

The program inherits the member service account, environment, working directory,
and PATH lookup. Program/argument text must be UTF-8 without NUL; empty arguments
are preserved. The complete opening payload is bounded to 16 KiB. Upgrade both
operator and member before using `exec`; older nodes reject the new request.
Streaming uploads can overwrite destinations and leave partial files on failure.
No resume, metadata preservation, directory protocol, or port forwarding is added.

### Reliability and isolated fleet tests

The [Switchboard behavior contract](apps/switchboard/SWITCHBOARD_SPEC.md) defines
identity, naming, sign-on/off, unordered notifications, shell streams, and failures.
No new crate, VPN, or enrollment service is introduced.

```sh
cargo nextest run --locked -p swactor-process -p switchboard
# Regenerate a bounded local campaign with a chosen action seed:
SWITCHBOARD_FLEET_SEED=123 SWITCHBOARD_FLEET_STEPS=12 \
  cargo test --locked -p switchboard --test fleet -- --nocapture
```

The `switchboard` integration test and the standalone
[`switchboard-e2e-fuzz`](tools/switchboard-e2e-fuzz) command invoke one shared
runner: frozen copies of the production binaries, disposable identities, a
private loopback relay and an independent supervisor outside the workload's
event loop. The fixed regression programs cover exact bytes/exit status, native
CLI disconnect and terminal restoration, name substitution, pauses, crashes,
restarts, overload, invalid ingress and child-tree ownership. Generated programs
add overlapping sessions and buffer-boundary payloads. Typed plans are saved
before execution; every action has a durable intent/result record.

```sh
cargo build -p switchboard -p switchboard-e2e-fuzz
runner=target/debug/switchboard-e2e-fuzz
$runner plan --profile regression --lane linux --seed 123 --steps 12 --out plan.json
$runner run --plan plan.json --binary target/debug/switchboard \
  --artifacts /tmp/new-switchboard-run
$runner replay --plan plan.json --case 1 --builds /tmp/new-switchboard-run/builds.json \
  --binary target/debug/switchboard --artifacts /tmp/new-switchboard-replay
$runner shrink --plan plan.json --artifacts /tmp/failed-run \
  --binary target/debug/switchboard --out /tmp/new-switchboard-diagnostic
$runner cleanup --ownership /tmp/sbe-PRIVATE_NONCE
```

`plan` supports `regression`, `generated` and `soak` profiles. `run` and `replay`
require a fresh artifact directory and publish `plan.json`, `journal.jsonl`,
`coverage.json`, `outcome.json` and `summary.json`; an interrupted action remains
unknown rather than being replayed in the old fixture. `cleanup` accepts only a
same-user private ownership root, validates process birth identities and the
run's environment tag, and removes only resources carrying that run's Docker
label. A partial profile is reported as partial/failing. The Linux lane requires
`/proc`, pidfds (Linux 5.3+), `/bin/sh`, `stty`, `sleep`, and `yes`; Docker and
Wine are needed only for the Wine lane. A short `TMPDIR` can select another
volume; Unix socket paths must fit 108 bytes. Campaigns accept 1–64 generated
cases and honor the saved monotonic deadline and evidence budget.

Replay selects fixture lifetime from the saved history, not the diagnostic
profile label. Selecting a dependent case retains its state-producing prefix;
independent cases still receive fresh fixtures. Journals reference a bounded,
hash-bound `plan.json` instead of duplicating payloads in every record. Both
writer and recovery enforce the saved evidence budget. Expected executable
identity is checked after freezing inputs, before starting the workload.

The separately retained stress cases in
`tools/switchboard-e2e-fuzz/corpus/{large-stream,one-byte-input}` are not replaced
by a green default campaign. Each directory preserves an unchanged independent
failing case, its original build hashes and a sanitized original outcome:

```sh
case=tools/switchboard-e2e-fuzz/corpus/one-byte-input
$runner replay --plan "$case/plan.json" --builds "$case/builds.json" \
  --allow-cross-build --binary target/debug/switchboard \
  --artifacts /tmp/new-switchboard-stress
```

The one-byte-input finding exposed noq 1.4.0's rejection of contiguous buffered
data. Cargo pins the [upstream compaction fix](https://github.com/n0-computer/noq/pull/866)
at `3ff2822f9e6ef327501f75cd6bc0f7d0f3e9b76a`; it does not change the input range
or transport buffer caps. Current replay dispositions belong in the
[evidence ledger](docs/specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md).

Linux hard-crash protection kills the directly owned child; containing arbitrary
descendants after daemon death still requires installation-level cgroups/service
containment. Windows uses kill-on-close Jobs. This is not a sandbox.

### Linux Docker member

`connect` addresses a running Switchboard node, not an arbitrary Docker container.
The container must run Switchboard with the public bootstrap pinned to this
operator and reach the configured relay. No SSH server, Docker socket access, or
published container ports are required. This provides remote shells, not SSH file
transfer, forwarding, or session reattachment.

The Linux fixture runs Bash as an unprivileged user:

```sh
cargo build -p switchboard
cp .config/switchboard/bootstrap.json target/debug/bootstrap.json
docker build -f apps/switchboard/linux/Dockerfile -t switchboard-linux:local .
docker run -d --init --name switchboard-linux \
  --label swactor.fixture=switchboard-linux-live \
  --mount type=volume,src=switchboard-linux-state,dst=/var/lib/switchboard/state \
  switchboard-linux:local
target/debug/switchboard connect linux-demo
```

The image includes the configured `target/debug/bootstrap.json`, never the
operator's private key. Refresh that deployment copy before building the image.
The named volume preserves the member identity across container replacement.
`docker stop switchboard-linux` pauses it; `docker start switchboard-linux` resumes it.

### Docker/Wine PowerShell verification

The host-only fixture pins Wine 11.0 and genuine Windows PowerShell 7.6.6/.NET 10.
It retains the Wine crypt32/socket and headless-console inheritance fixes.
The ConPTY patch implements native resize signals and routes Ctrl-C through console
input instead of closing the console host. Managed-process regressions exercise
resize and interruption. No native Windows DLL overrides, SSH, or Linux PowerShell
fallback are used.

Wine 11 also lacks a VT output parser. The fixture rejects that unsupported mode
instead of counting escape bytes as screen cells, so PSReadLine uses its own
native Win32 console renderer. The Wine renderer repaints only changed characters,
not the entire typed prefix on every key. ConPTY drawing is batched over 16 ms,
with only the frame's final cursor visibility emitted instead of per-key hide/show
pairs. Editing, history, and colors remain native;
Windows programs requiring VT-only output remain a Wine limitation.

After building the Windows GNU executable, manually refresh the public ZIP
before building the image; `cargo build` does not package it:

```sh
mkdir -p target/switchboard-dist
stage=$(mktemp -d target/switchboard-package.XXXXXX)
zip -q -j "$stage/switchboard-windows-x86_64.zip" \
  target/x86_64-pc-windows-gnu/debug/switchboard.exe .config/switchboard/bootstrap.json
mv "$stage/switchboard-windows-x86_64.zip" target/switchboard-dist/switchboard-windows-x86_64.zip
rmdir "$stage"
docker build --platform linux/amd64 -f apps/switchboard/wine/Dockerfile \
  -t switchboard-powershell:local .
```

An image build or a console-based PowerShell invocation is not proof of pipe-mode
support. First run the cross-compiled `stdin_process` and `windows_process`
contracts in a disposable prefix without a Docker TTY, then explicitly run
`windows_powershell_pipe_session` with `SWACTOR_POWERSHELL_EXE` pointing to
`Z:\opt\powershell\pwsh.exe`. It must produce both command markers before EOF,
report Windows/7.6.6/.NET 10, and exit 23 through the managed process API.

Wine's redirected Unix launcher has no console object to inherit. The runtime
patch gives its Windows console children a real headless console: PowerShell
opens `CONOUT$` during initialization even when all three standard streams are
redirected. Those streams remain ordinary pipes; no PTY or GUI server is used.

The fixture uses Wine's `wow64` loader mode and Docker `SIGINT`. This keeps
the x64 node in the process receiving shutdown, rather than a 32-bit
`start.exe` intermediary that ignores Ctrl-C. Docker stop then invokes the
node's existing Windows shutdown handler and closes its relay sessions.
The Docker-only entrypoint forwards shutdown to the node, then shuts down its
private `wineserver` and waits for the persistent prefix registry to be saved.
Exiting the container earlier loses boot-driver registration and breaks drive
discovery on restart.

The native regression also checks atomic Job admission, exact pipe bytes and
exit with stdin still open, and that `DETACHED_PROCESS` stays detached:

```sh
docker run --rm --init --network none switchboard-powershell:local \
  wine /opt/wine-checks/check-headless.exe
```

After that prerequisite passes, the Wine lane builds its own local
container-reachable relay and runs the shared case runner:

```sh
cargo build -p switchboard -p switchboard-e2e-fuzz
cargo build -p switchboard --target x86_64-pc-windows-gnu
timeout 600 bash tools/switchboard-powershell-e2e.sh \
  --image switchboard-terminal-wine:local \
  --artifacts /tmp/new-switchboard-wine-run
```

The compatibility wrapper requires Bash, Docker, Python 3, `jq`, `curl`,
`strace`, `timeout` and the standard Unix tools. It plans the saved Wine
regression case (the eleven original persistent PowerShell scenarios, plus the
bounded generated tail) and executes it through `switchboard-e2e-fuzz`. No
external relay is used. The adapter owns a uniquely
labelled container, network and volume, validates each immutable ID and label
before mutation, and records the image identity. It checks stateful commands,
separate streams, EOF, disconnect/backpressure cleanup, authorization, restarts,
identity persistence and isolation, retaining raw evidence and deleting only its
own fixtures. No ports or private host state are mounted/published.

Wine records workload, evidence-capture and cleanup failures separately. The
helper's graceful container/volume teardown shares the saved operation deadline;
the independent supervisor retains its separate cleanup reserve. Cleanup succeeds
only after owned resources are proven absent. A failed Docker listing is unknown,
not an empty resource set, and case completion cannot hide a cleanup failure.

Native Windows console/ConPTY behavior is a separate, **unqualified** lane.
Prepare both executables on Linux with the repository's compiler-policy wrapper
enabled; its Unix `fcntl` dependency does not support native Windows Cargo builds.
Use the pinned Rust toolchain and MinGW cross-linker (`x86_64-w64-mingw32-gcc`):

```sh
rustup target add x86_64-pc-windows-gnu
cargo build --locked --release -p switchboard -p switchboard-e2e-fuzz \
  --target x86_64-pc-windows-gnu
```

Copy `target/x86_64-pc-windows-gnu/release/{switchboard,switchboard-e2e-fuzz}.exe`
to an otherwise empty directory on Windows. The runner creates its own private
bootstrap and identities; do not copy live configuration or disable the policy
wrapper. In a native PowerShell console in that directory:

```powershell
.\switchboard-e2e-fuzz.exe plan --profile regression --lane windows `
  --seed 1 --steps 1 --out plan.json
.\switchboard-e2e-fuzz.exe run --plan plan.json `
  --binary .\switchboard.exe --artifacts new-artifacts
```

A cross-compiled binary, a redirected pipe client, or the Wine lane is not
native-console proof. Running the Windows lane on Linux reports
`Unsupported/platform` before launching any fixture.

The combined Windows GNU debug build exceeds the PE export-ordinal limit in
`iroh-relay`; the release command above successfully builds both executables
with the policy wrapper enabled. Native execution, Job containment and ConPTY
qualification still require a real Windows host.

Do not replace the live member until both Windows lanes pass. A failing gate must
not be hidden by changing standard streams, weakening Job ownership, or replacing
Windows PowerShell. The distributed ZIP remains just the binary and public bootstrap.

#### Stopping and cleaning up

`exit` or closing the client releases that session's owned shell/process tree.
It does not stop either node. To pause the Wine demo without losing its identity:

```sh
docker stop switchboard-windows
# Later, resume the same container and persistent state:
docker start switchboard-windows
```

Keep the `switchboard-windows-state` and `switchboard-linux-state` volumes and the
operator's identity directory.
The E2E utility removes its own test processes, containers, and volumes, but
retains the private directory printed as `E2E diagnostics retained: ...`, including
disposable test identities and binary copies. Keep a useful passing/failing run,
then remove only explicitly selected old diagnostic directories. Obsolete stopped
fixture containers can likewise be removed after checking their names and mounts.
Do not use a global Docker prune to clean up this fixture.



## What it is

Every actor is one trait. There is no separate message trait to implement —
anything `Clone + Send + Sync` is a message by blanket impl:

```rust
// src/actor.rs
pub trait Message: 'static + Sized + Clone + Send + Sync {}
impl<T: 'static + Sized + Clone + Send + Sync> Message for T {}

pub trait ActorInterface: 'static + Send {
    type Incoming: Message;
    type Response: Message;
    fn handle(&mut self, ctx: &Ctx, msg: Self::Incoming);
    // ...on_start, on_stop, handle_down (death monitoring) as needed
}
```

You can drive core explicitly with `SingleThreadRuntime` (the WASM-friendly
host) or hand `RuntimeParts` to an engine substrate:

```rust
use swactor::actor::{ActorInterface, Ctx};
use swactor::runtime::{RuntimeConfig, RuntimeParts, SingleThreadRuntime};

struct Counter { count: u64 }

impl ActorInterface for Counter {
    type Incoming = ();            // `()` is Clone + Send + Sync, so it's a message
    type Response = ();
    fn handle(&mut self, _ctx: &Ctx, _: Self::Incoming) {
        self.count += 1;
        println!("hit #{self.count}");
    }
}

fn main() -> Result<(), swactor::Error> {
    let parts = RuntimeParts::new(RuntimeConfig::default()); // 1 worker by default
    let rt = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let addr = rt.spawn(Counter { count: 0 })?;
    rt.send_to(addr, ())?;
    for _ in 0..3 { host.tick(); }                         // spawn → handle → done
    Ok(())
}
```

`RuntimeConfig` exposes worker count, actor/worker ingress budgets, actor
capacity, and channel buffer sizing. The per-tick actor budget is inspired by
BEAM's reduction count, so one chatty mailbox can't starve the rest.

## Features

Each feature is shown in the code that implements it.

### Route messages by actor_id across cluster boundaries

An actor's identity is a 32-byte address, not a pointer:

```rust
// src/actor.rs
pub struct ActorAddress(pub [u8; 32]);
```

You send to it the same way whether it lives in this process, on a peer across
the room, or behind NAT on another continent — one call, `ctx.send(addr, msg)`.
The locality decision is exactly one address-map lookup; a miss hands the
message to the cluster transport instead of a local worker:

```rust
// src/delivery.rs — the cluster boundary
fn route_nonlocal(&self, addr: ActorAddress, msg: Box<dyn Any + Send>) -> Result<(), Error> {
    #[cfg(feature = "transport")]
    {
        if self.inbox_registry.contains(&addr) {        // a pending reply inbox
            return self.inbox_registry.try_deliver(addr, msg);
        }
        if let Some(sink) = self.remote_sink {          // ← off this node
            return sink.send(addr, msg);
        }
    }
    self.inbox_registry.try_deliver(addr, msg)
}
```

The transport seam is a single trait — any cluster driver satisfies it:

```rust
// src/runtime.rs
pub trait RemoteSink: Send + Sync {
    fn send(&self, addr: ActorAddress, msg: Box<dyn Any + Send>) -> Result<(), Error>;
}
```

Where `addr` lives is resolved from a signed, gossiped directory: a host-signed
`DirectoryEntry` binds `actor_addr → node_id`, backed by an LRU `LocationCache`.
The node's own mailbox (`node_id → ActorAddress`) is rebound on restart without
changing identity, which is why `NodeId` and `ActorAddress` are deliberately
distinct types.

### WASM by default

The same runtime that runs on a thread pool also compiles to `wasm32` and steps
one tick at a time from a host (browser, Node, an embedding app). Randomness,
timers, and the address map all have a no-op/wasm path behind the `wasm`
feature. The [ping-pong demo](examples/ping-pong) is one runtime compiled to a
`.wasm` cdylib and driven by Node:

```sh
cd examples/ping-pong && ./run.sh
```

### Built-in engine and driver, tasks included

A node ships batteries-included: the actor engine (worker threads), a network
driver, and the pump/fanout tasks that wire them — you don't assemble the glue.
The driver's edge surface is a deliberately tiny reader/writer port; all edge
logic — lifecycle, ring bookkeeping, ingress parsing — lives in the data-plane:

```rust
// crates/data-plane/src/edge_wire.rs — the whole transport contract
pub trait EdgeTransport {
    type Writer: EdgeWriter;
    type PeerAddr: Clone;
    fn open_writer(&mut self, edge_id: EdgeId, peer: &Self::PeerAddr)
        -> Result<Self::Writer, String>;
    fn drain_events(&mut self) -> Vec<WireEvent>;
}
// crates/iroh-driver: `impl EdgeTransport for IrohDriver`

### `iroh` integration — QUIC, TLS, and NAT traversal

The bundled driver is [iroh](https://iroh.computer): QUIC-based peer transport
with built-in TLS, NAT hole-punching, and relay-server fallback. You hand it a
Tokio engine and it runs accepts, dials, stream I/O, retries, and shutdown on
it; peers are admitted through an optional allow-list:

```rust
// crates/iroh-driver/src/iroh_driver.rs
pub struct IrohDriverConfig {
    pub secret_key: Option<SecretKey>,   // None → fresh random identity
    pub relay_mode: RelayMode,           // default: n0 production relays
    pub node: DistributedNodeConfig,
    pub peer_auth: Option<Arc<Mutex<PeerAllowList>>>,
    pub additional_alpns: Vec<Vec<u8>>,  // opaque to the driver
}
```

### Built-in SWIM cluster

Membership is a real SWIM implementation — direct + indirect (relay) probes,
suspicion timers, and Lifeguard local-health scaling — not heartbeats. The probe
state machine emits typed actions; the host adapter turns them into sends:

```rust
// crates/distribution/src/swim/probe.rs
pub enum SwimAction {
    SendPing { to: NodeId, sequence: u64 },
    SendPingReq { relay: NodeId, target: NodeId, sequence: u64 }, // indirect probe
    Suspect(NodeId),
    DeclareDead(NodeId),
    Diag(SwimDiagEvent), // RTT samples — observation only, no protocol effect
}
```

Name bindings, node metadata (relay URL, human name), and the actor→host
directory each run as independent gossip actors, so the cluster goes quiet once
it converges.

### OTP-style standard library

Behind the `std` feature, one extension adds the patterns you reach for:
symbolic naming, death monitoring (watching), and process groups. Install it on
the runtime and actors get `CtxWatching` / `CtxNaming`:

```rust
// src/std/extension.rs
pub struct StdExtension {
    name_registry: NameRegistry,    // logical names → addresses
    watch_registry: WatchRegistry,  // exit notifications
    group_registry: GroupRegistry,  // named groups / pub-sub
}
// runtime.with_extension(Arc::new(StdExtension::new()));
```

### Process manager for external processes

Treat an OS process like an actor. Describe it, spawn it onto the runtime, and
send it commands; its lifecycle (started / exited / signaled) arrives as
messages:

```rust
// crates/process/src/types.rs
pub struct ProcessSpec {
    pub command: String,
    pub args: Vec<String>,
    pub env: HashMap<String, String>,
    pub working_dir: Option<std::path::PathBuf>,
    pub label: Option<String>,
}
```

### Zero-copy movement of large byte objects

The data-plane ships large, *typed* byte objects between actors — and across
nodes — without copying. The motivating workload is sharded inference: one GPU's
output activation is the next GPU's input, so it rides a bounded ring leased from
a shared arena. A ring is either local (IPC between two actors on one node) or
the two ends of a QUIC edge:

```text
producer → egress ring ──QUIC──▶ ingress ring → consumer
           (arena lease; zero-copy at both ends)
```

What travels on a wire edge is typed, so the receiver knows what arrived:

```rust
// crates/data-plane/src/edge_lifecycle.rs
pub struct ObjectSpec {
    pub kind: ObjectKind,        // Activation
    pub dtype: DType,            // F16
    pub max_extent_bytes: u64,
}
```

The edge runtime owns the lifecycle: lease a byte range, install an ingress or
egress ring, and release it only with a `QuiescenceProof`, so a range is never
recycled under a live reader. The worker consumes whole objects off its ingress
ring as plain bytes:

```rust
// crates/data-plane/src/edge_runtime.rs
match read_object_record(buffer, object_spec, false)? {
    ObjectRecordRead::Incomplete => Ok(None),      // wait for more bytes
    ObjectRecordRead::Complete(record) => {        // a full activation arrived
        let bytes: Vec<u8> = buffer.drain(..record.total_len).collect();
        // ... written into the edge's arena ring, then loaded on the worker
    }
}
```

### Custom metrics through the telemetry

Telemetry is a deliberately dumb pipe: producers tag bytes with a channel id,
nothing in the middle interprets the payload, and views are read-time
projections. To add a metric stream, define a type and implement one constant —
no schema registry to negotiate with:

```rust
// crates/telemetry/src/record.rs
pub trait Record {
    const CHANNEL: &'static str;
}

// crates/data-plane/src/arena.rs — the arena publishes its own health this way
impl Record for ArenaSample {
    const CHANNEL: &'static str = ARENA_SAMPLE_CHANNEL; // "mvp.arena"
}
```

### Built-in dashboard

A read-only HTML/SSE dashboard renders the frames the telemetry already
carries — workers, the actor roster, per-actor dossiers, fleet hardware. It sends
no control signals back, so the whole thing is one Axum router:

```rust
// crates/dashboard/src/server.rs
fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(root_page))
        .route("/events", get(frame_stream))                 // live frames over SSE
        .route("/api/frames", get(recent_frames))
        .route("/api/views", get(views_json))
        .route("/api/view/{*path}", get(view_snapshot))
        .route("/view/{*path}", get(view_page))
        .with_state(state)
}
```

## Architecture

The workspace builds upward from a tiny core. Each crate is one responsibility:

```mermaid
flowchart TD
    app["myelin<br/>node · orchestrator"]
    driver["iroh-driver<br/>QUIC network driver"]
    dist["distribution<br/>SWIM · registry · directory"]
    dash["dashboard<br/>read-only view over telemetry"]
    proc["process<br/>managed external processes"]
    dp["data-plane<br/>zero-copy byte movement · IPC · links"]
    ds["telemetry<br/>metrics / telemetry pipe"]
    trans["transport<br/>codec · identity · crypto"]
    core["swactor<br/>core runtime + std (OTP)<br/>ActorInterface · Ctx"]

    app --> driver
    app --> dist
    app --> dp
    app --> dash
    app --> proc
    driver --> dist
    driver --> ds
    dist --> trans
    dist --> ds
    dash --> ds
    proc --> ds
    ds --> trans
    trans --> core
    dp --> core
    ds --> core
    proc --> core
```

| Crate | Role |
| --- | --- |
| `swactor` (`src/`) | Core runtime: the actor trait, `Ctx`, scheduler, address map, channels |
| `crates/transport` | Codec registry, node identity, message signing — transport-agnostic |
| `crates/distribution` | Clustering: SWIM membership, naming, metadata + actor directory gossip |
| `crates/iroh-driver` | iroh/QUIC network driver with its pump/fanout tasks |
| `crates/telemetry` | Metrics / telemetry pipe — nothing in the middle interprets payloads |
| `crates/data-plane` | Zero-copy movement of large typed byte objects over IPC or a network link |
| `crates/process` | Managed external process lifecycle and owned spawn resources |
| `crates/dashboard` | Read-only HTML/SSE dashboard over telemetry frames |
| `crates/provisioning` | Cloud node provisioning |
| `crates/bindings/{python,wasm-runtime,wasm-crypto}` | Language / target bindings |
| `apps/myelin` | Inference orchestration and worker application |
| `apps/switchboard` | Minimal standalone node with relay/peer configuration and a live dashboard |
| `tools/vastai` | Vast.ai GPU-marketplace tooling |

## Used for

- **A drop-in replacement for GPU jobs on cloud infrastructure.** `apps/myelin`
  ships an orchestrator plus a containerized worker node
  (`apps/myelin/node-image`) that provisions, stages models, and runs them.
- **Orchestration for sharded inference.** The standard node image ships the
  Rust node and Python binding; workload-specific images add framework
  runtimes such as tinygrad or the planned vLLM backend.

### Myelin event-driven lifecycle

Myelin advances on commands, readiness, connection changes, completion, and
explicit cancellation—not elapsed time. Transport membership replaces scheduled
SWIM probes in this application; namespace recovery and retries wait for concrete
route/provider observations. A silent resource can remain pending until an
observation or cancellation arrives. Graceful process stop and explicit force-stop
are separate operations.

The compiler wrapper rejects temporal types and timer/clock APIs in Myelin,
including tests. Dependency implementations may use time internally; Myelin must
not configure their timing policy. Dashboard updates use pushed control revisions,
and the node-image helpers do not poll clocks.

The Vast.ai adapter requires the dashboard HTTP server and public HTTPS ingress
for `/api/providers/vastai/webhook` and `/api/providers/vastai/ssh-ready`. Set
`MYELIN_VASTAI_WEBHOOK_URL` to the full webhook URL and
`MYELIN_VASTAI_WEBHOOK_EVENTS` to comma-separated official notification keys.
Supply `MYELIN_VASTAI_WEBHOOK_SECRET` and `MYELIN_VASTAI_WEBHOOK_USER_ID` for an
existing registration, or set `MYELIN_VASTAI_WEBHOOK_REGISTER=true` to register
using the configured API key. Keep the adapter's state directory durable:
registration identity, accepted event IDs, readiness credentials, and lease
ownership survive restart. Provider notifications invalidate snapshots; they do
not directly assert node readiness. There is no timed polling fallback.

### Myelin demo workflows

Build and start the local-process version with its own durable state:

```sh
cargo build --locked -p myelin --bins
MYELIN_DASHBOARD_PORT=9781 target/debug/myelin-orchestrator \
  --provider process --state-dir .config/myelin-process --relay-mode disabled
```

Open `http://127.0.0.1:9781/provision`, provision three nodes, then open **Fleet**.
Each worker has one card with its actor roster, hardware observations and output.
Select an actor for its dossier; **Telemetry live explorer** exposes streams,
channels and decoded frames. Hardware values are observations, not continuous
sampling when the workers are idle. Managed cards follow observed lifecycle
state rather than treating idle telemetry as worker failure.
Fatal errors and actor panic locations remain visible on the launching
terminal's stderr even if telemetry capture has already stopped.

Use **Kill** on a worker, Shift-click fleet cards for bulk termination, or open
the orchestrator card and choose **Shutdown all**. Confirmation dialogs can be
canceled without issuing a command. Provision, kill and provider-configuration
HTTP endpoints return the control owner's acknowledgement or an HTTP 409
rejection, not merely acceptance into a mailbox.

Stopping the orchestrator preserves provisioned workers for adoption. Restart
with the same state directory to recover them without creating replacements.
Recovery republishes the current control and data-directory bindings to retained
workers, replacing stale registry entries. A persisted `running` phase is not
proof that live reconnection has completed.
Contextual jobs additionally require explicit discovery after restart:
`GET /api/control/contextual/nodes/{node_id}?control_request_id={fresh_id}`.
This exact-node health observation reattaches live request/execution identities
before querying `/{request_id}/events` or posting `/{request_id}/stop` under
`/api/control/contextual`. Recovery reports a new event incarnation and an
explicit history gap; previously acknowledged output is not reconstructed.

For native Python contextual jobs, build the launcher with
`cargo build --locked -p python --bin myelin-e2e-python --no-default-features --features launcher`.
Submit its absolute path through `/api/control/contextual/spawn`, using
`--source-file` or `--source-env` to supply an `async main(ctx)` program.
Contextual stdout/stderr appear in the worker's **Node output** panel and in
the live explorer's `proc.<label>.stdout` / `proc.<label>.stderr` channels.
Its runtime includes the standard actor extension required by the inherited
data plane. Match the launcher's Python shared library and standard library to
the worker host; the local interpreter need not match a cloud image.
Stream opening is a rendezvous: start the reader and writer concurrently, on
the same namespace path. Waiting for writer entry before starting the reader
will wait for that missing peer.

Use **Shutdown all** before stopping the orchestrator when the demo is finished.

For the real Vast.ai version, configure `VAST_API_KEY`, an account-registered
`MYELIN_VASTAI_SSH_IDENTITY`, a compatible node image and the HTTPS webhook
settings above. Expose **only** the two signed callback routes publicly; keep
the unauthenticated dashboard/control API on loopback. Official notification
keys include `client:instance_created`, `client:instance_started`,
`client:instance_stopped`, `client:instance_deleted`, `client:instance_online`,
`client:instance_offline` and `client:error_msgs`
([Vast.ai webhook reference](https://docs.vast.ai/guides/reference/notification-webhooks)).

```sh
MYELIN_DASHBOARD_PORT=9782 target/debug/myelin-orchestrator \
  --provider vastai --state-dir .config/myelin-vastai \
  --vastai-disk-gb 10 --vastai-max-dph-total 0.20 --relay-mode default
```

Open `http://127.0.0.1:9782/provision`. **Search without leasing** is read-only;
filter and sort offers, select exact IDs, then confirm provision. Returned total
hourly prices are checked against the requested search cap. Acquisition is paid:
select a small bounded fleet, monitor readiness and explicitly terminate it.
Before acquisition, the selected ask is queried by `ask_contract_id` and checked
against provisioning constraints. Grouped search results are not authoritative
evidence that an exact ask vanished; a different ask is never substituted.
An offer rejected before a create request is sent owns no lease. Ambiguous
create outcomes remain durably owned until authoritative cleanup resolves them;
do not treat a network error as proof that no paid resource exists.
Destroying a worker releases its contract; stopping the orchestrator alone does
not. Preserve webhook registration/state while adopting workers, and remove
temporary registrations/ingress after all owned contracts are gone.

`--deployment-bundle PATH` can install a current worker into an existing image
without rebuilding or publishing that image. The bundle is a plain tar containing
`deployment.json` and `payload.tar`; the latter is a gzip-compressed tar containing
executable `bin/myelin-worker`. The descriptor records
`artifact_digest` (`sha256:` of compressed payload), `executable_digest`
(`sha256:` of worker bytes), and a unique `deployment_generation`. Descriptor
comparison is semantic JSON equality, independent of formatting or key order.
Payload directory entries must be explicit (for example, archive `bin/` with
its contents, not only `bin/myelin-worker`); optional roots are `python/` and
`support/`. Worker artifact/generation attestations are injected only when the
validated worker is activated, not into container init or SSH processes; the
generation fence still rejects unsupervised processes carrying worker identity.
The worker's architecture and required glibc version must match the image.
A minimal bundle can be assembled without building or publishing an image:

```sh
mkdir -p target/myelin-bundle/stage/bin
cp target/debug/myelin-worker target/myelin-bundle/stage/bin/
tar -czf target/myelin-bundle/payload.tar -C target/myelin-bundle/stage bin
python3 - <<'PY'
import hashlib, json, pathlib, uuid
root = pathlib.Path("target/myelin-bundle")
def digest(path):
    with path.open("rb") as source:
        return "sha256:" + hashlib.file_digest(source, "sha256").hexdigest()
(root / "deployment.json").write_text(json.dumps({
    "artifact_digest": digest(root / "payload.tar"),
    "executable_digest": digest(root / "stage/bin/myelin-worker"),
    "deployment_generation": uuid.uuid4().hex,
}))
PY
tar -cf target/myelin-bundle/deployment.tar -C target/myelin-bundle deployment.json payload.tar
```


### Qualification status

Python's runtime-starting `run()` API remains removed. Contextual Python
workloads are launched by the native `/usr/local/bin/myelin-e2e-python`
executable: its Rust entrypoint constructs the engine, runtime, and
`TaskSpawner`, then evaluates the generated `async main(ctx)` against the
inherited process context. Python does not construct the runtime or mint task
authority; no FFI task-authority exception is provided. The manually stepped
Python actor runtime remains supported.

This launcher and the native campaign runner do not by themselves authorize an
immutable image build, warm qualification, or paid acquisition. Those actions
still require the complete ordered campaign and current identity-matching
evidence.

## Examples

**Working:** [`examples/ping-pong`](examples/ping-pong) — two actors volley on a
single-threaded runtime compiled to WebAssembly, driven tick-by-tick from Node.
Shows spawning, message passing, and death monitoring in one file.

**Single-node swarm game:** [`examples/swarm-game/run.py`](examples/swarm-game/run.py)
runs MPE2 `simple_spread` with three cooperative agents and one shared tinygrad
policy. Run `uv run --script examples/swarm-game/run.py` (set `DEV=CPU` for a
CPU-only run). Each step batches all three observations into one model call,
applies the three actions, and reports landmark coverage and agent returns.
The model has random weights: this boots the actual game and inference loop,
but does not train a policy or use Swactor.

**Planned** (tracked in `.deployment-notes/ROADMAP.md`):

- Two actors talking in-process, over IPC, and across a WAN — in Rust, Python,
  and WASM — from the same code.
- Typed chunk streaming across IPC or WAN.
- A non-trivially sharded training job (not easily expressed in Ray).
- A full pipeline-parallel example of a model sharded across N ≥ 3 cheap GPUs.

## Developing

Requires the pinned nightly toolchain (`rust-toolchain.toml`):

```sh
cargo check              # native default members
cargo lint              # compiler-enforced architecture and timeout policy
cargo xtask test          # see `cargo xtask --help`
```

The language bindings (`crates/bindings/*`) build on demand with `-p` or
`--workspace` using a supported language toolchain; normal native iteration
uses the workspace `default-members`.

Dependency refreshes must retain compatibility with that pinned nightly. After
`cargo update`, keep `generator` at `0.8.9` with
`cargo update -p generator --precise 0.8.9`: `0.8.12` uses standard-library APIs
that are still unstable on the pinned compiler. The iroh client, base, and relay
packages are locked together at `1.4.1`.

The WASM runtime uses the stepping engine with a browser-compatible monotonic
clock; its dependency graph does not enable native OS randomness. Build fresh
Node bindings and run their behavioral suite with:

```sh
rustup target add wasm32-unknown-unknown
wasm-pack build crates/bindings/wasm-runtime --target nodejs --out-name wasm --dev -- --locked
node crates/bindings/wasm-runtime/test.mjs
```

The raw crypto module is a separate workspace with its own lockfile:

```sh
cargo build --manifest-path crates/bindings/wasm-crypto/Cargo.toml \
  --target wasm32-unknown-unknown --release --locked
```

It has no Rust test suite; building it alone does not verify signing behavior.

### Component behavior fuzz IRs

Crate-local, test-only harnesses generate typed programs over reused resource
IDs, execute the real components, and check independently modeled behavior:

- `crates/distribution/tests/fuzz_ir`: event-mode claims, membership revisions, routes,
  callbacks, names/tombstones and metadata, a separate classic SWIM model, a real
  `TransportMembershipActor` admission language, and codec wire/malformed inputs.
  Event programs use two nodes and causal stepping barriers and now prove actual
  application route use after binding; SWIM uses four nodes and relative clocks,
  with periodic/dead sweeps parked and Lifeguard disabled.
- `crates/process/src/fuzz_ir`: Linux native actor/stream sessions, pending and abandoned
  I/O, EOF, backpressure, stop/cancel/owner teardown, environment/cwd/descriptors,
  private PTYs, pre-startup cancellation and terminal spawn failure. It requires
  `/proc`, pidfds and short Unix socket paths. Fixtures run in isolated test
  workers; this is not Windows runtime coverage or a Linux hard-crash
  grandchild-containment claim.
- `tests/fuzz_ir`: `swactor` runtime/lifecycle, inbox/ask/admin and multiworker
  programs. Stable seeds cover send-before-start, send/stop races, panic plus
  sibling progress, watch exit and watcher destruction, child spawn plus parent
  decision, ask cancellation with a late reply, suspend/accumulate/resume,
  state replacement with queued messages, cross-worker traffic under delayed
  worker progress, and repeated name/group registration and removal. Every
  documented `core.*` invariant is completed by the stable corpus.
- `crates/engine/tests/fuzz_ir`: stepped tasks and virtual time, actor and
  interval timers, weak-lifetime/ownership snapshots, joinable and owned
  blocking work, completion, a real Tokio progress companion, and a
  deterministic discarding substrate for queued-work cancellation. The native
  companion holds blocking and owned-I/O work behind gates while actor and
  supporting-task progress, shutdown, and post-drop joins are observed.
- `crates/transport/tests/fuzz_ir`: symmetric/partial codec registration,
  independent wire encodings, malformed decode, route replacement and receiver
  loss, local-runtime bypass, and Ed25519 known-answer/signature-binding checks.
- `crates/telemetry/tests/fuzz_ir`: catalog/mux positions, subscription/retention,
  ingest/store identity and gaps, and wire/record malformed inputs. See
  `crates/telemetry/tests/fuzz_ir/README.md`.
- `crates/dashboard/src/fuzz_ir`: live-explorer and fleet projections, the
  Myelin provisioning/event/log fold, and the real HTTP/SSE router. A separate
  example starts a real listener for browser-rendered evidence. See
  `crates/dashboard/README.md`.
- `crates/iroh-driver/src/fuzz_ir`: real no-default-feature endpoint/peer
  lifecycle, actor carrier, telemetry wire/native QUIC streams and deterministic
  advertisement masking. Native collector reconnect remains with the crate's
  dedicated telemetry-transport tests, not this bounded IR.
- `apps/switchboard/src/fuzz_ir`: frames/partial reads, durable names/bootstrap/
  identity/generation, real pipe and terminal sessions, owned local IPC and
  lifecycle effects. Production authorization, TOFU routing, recovery and
  telemetry composition remain E2E handoffs.

```sh
cargo test --locked -p distribution --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-process --lib output::fuzz_ir -- --nocapture --test-threads=1
cargo test --locked -p swactor --features serde,transport --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-engine --test fuzz_ir -- --nocapture
cargo test --locked -p swactor-transport --test fuzz_ir -- --nocapture
cargo test --locked -p telemetry --test fuzz_ir -- --nocapture
cargo test --locked -p dashboard --lib fuzz_ir -- --nocapture
cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir -- --nocapture
cargo test --locked -p switchboard --bin switchboard fuzz_ir -- --nocapture
cargo test --locked -p switchboard --test fleet production_fleet_and_seeded_chaos -- --nocapture
```

Use `DISTRIBUTION_FUZZ_SEED`, `PROCESS_FUZZ_SEED`, `SWACTOR_FUZZ_SEED`,
`ENGINE_FUZZ_SEED`, `TRANSPORT_FUZZ_SEED`, `TELEMETRY_FUZZ_SEED`,
`DASHBOARD_FUZZ_SEED`, `IROH_DRIVER_FUZZ_SEED` and
`SWITCHBOARD_COMPONENT_FUZZ_SEED` for decimal generation seeds.
`DISTRIBUTION_FUZZ_CASES` defaults to eight programs per language (maximum 256);
`TELEMETRY_FUZZ_CASES` defaults to six programs per language (maximum 128);
`DASHBOARD_FUZZ_CASES` defaults to four programs per language (maximum 64);
`IROH_DRIVER_FUZZ_CASES` and `SWITCHBOARD_COMPONENT_FUZZ_CASES` mean additional
programs per language after their stable corpora (maximum 64 and 16).
`PROCESS_FUZZ_CASES` defaults to four additional generated programs after its
stable corpus (maximum 64). `SWACTOR_FUZZ_CASES` and `TRANSPORT_FUZZ_CASES`
default to eight additional programs per language after their stable corpora
(maximum 64); `ENGINE_FUZZ_CASES` defaults to eight stepped programs after its
stable scenarios. These are short behavioral campaigns, not claims of exhaustive
crate coverage.

`SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED=1` additionally requires every
selected local program to complete. Optional unsupported programs are counted
separately; an unsupported materialized replay is always non-success, not a
product failure or a candidate for product-failure reduction.

The core, engine and transport runners record a `coverage.json` ledger when
`*_FUZZ_CORPUS_DIR` is set, with `planned`, `reached`, `completed`, `failed`,
`unsupported` and `not_reached` invariant and interaction obligations. Their
campaign fails when a required invariant or core interaction is not completed by
the stable corpus. Replay mode reports the obligations covered by that single
program, not a full campaign ledger. A failing case also writes the partial
ledger before retaining the original program, evidence and a reduced candidate.
Those corpus and failure directories also retain schema-2 `run-manifest.json`:
package, campaign profile, all effective owning-package features, and compiled
`build` metadata (verbose rustc identity, target/host triples, Cargo profile,
optimization/debug settings and encoded rustflags). `launch_rustup_toolchain`
is only the optional launch environment, never the identity of the compiler.
Materialized cases remain schema 1 and replay independently of manifest changes.
The other crate-local runners report required coverage on stderr and retain
program/observation or original/minimal evidence without claiming the same
manifest schema.

Set the corresponding `*_FUZZ_CORPUS_DIR` to retain successful input programs.
Distribution prints a unique run subdirectory containing `*-case.json` and
observations; process writes `case-*.json` into the selected directory;
telemetry/dashboard print their fresh run subdirectories.
Replay the stored program, not merely its seed:

```sh
DISTRIBUTION_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p distribution --test fuzz_ir programs -- --exact --nocapture
PROCESS_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-process --lib output::fuzz_ir::managed_session_programs -- --exact --nocapture
SWACTOR_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor --features serde,transport --test fuzz_ir programs -- --exact --nocapture
ENGINE_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-engine --test fuzz_ir programs -- --exact --nocapture
TRANSPORT_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p swactor-transport --test fuzz_ir programs -- --exact --nocapture
TELEMETRY_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p telemetry --test fuzz_ir programs -- --exact --nocapture
DASHBOARD_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p dashboard --lib fuzz_ir::programs -- --exact --nocapture
IROH_DRIVER_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p iroh-driver --no-default-features --lib fuzz_ir::programs -- --exact --nocapture
SWITCHBOARD_COMPONENT_FUZZ_REPLAY=/path/to/case.json \
  cargo test --locked -p switchboard --bin switchboard fuzz_ir::programs -- --exact --nocapture
```

Failures retain the original program, observed evidence and a reduced candidate;
`DISTRIBUTION_FUZZ_ARTIFACT_DIR`, `PROCESS_FUZZ_ARTIFACT_DIR`,
`SWACTOR_FUZZ_ARTIFACT_DIR`, `ENGINE_FUZZ_ARTIFACT_DIR`,
`TRANSPORT_FUZZ_ARTIFACT_DIR`, `TELEMETRY_FUZZ_ARTIFACT_DIR`,
`DASHBOARD_FUZZ_ARTIFACT_DIR`, `IROH_DRIVER_FUZZ_ARTIFACT_DIR` and
`SWITCHBOARD_COMPONENT_FUZZ_ARTIFACT_DIR` override their temporary artifact roots.
Reduction validates prerequisites and preserves the violated invariant,
including readiness/backpressure conditions. Native replay preserves
the controlled partial order, not OS scheduling. Oracle-negative regressions
damage recorded histories only; they never replace or fault-inject the product.

### Myelin protocol qualification

The fuzz-harness CLI plans and executes native Rust protocol qualification:

```sh
cargo run -p myelin-e2e-fuzz -- --plan-campaign campaign.json \
  --artifacts target/campaign-plan --deadline-secs 600
cargo run -p myelin-e2e-fuzz -- --run-campaign launch.json \
  --artifacts target/campaign-run --deadline-secs 7200
```

`campaign.json` is the bounded `CampaignConfig`. `launch.json` binds the
generated plan to one provider, runtime image, fixture policy, and per-case
deadline. The runner rejects provider or image identities that differ from the
plan. It owns readiness, regression and generated cases, restart recovery,
deployment-fault verification, exact destructive-survivor phases, durable
progress evidence, and teardown.

`--prepare-artifacts` stages the native workload without Python bindings.
Python conformance is a separate gate using a binding-enabled image/payload
(`--prepare-python-artifacts`):

```sh
cargo run -p myelin-e2e-fuzz -- --run-python-conformance binding-launch.json \
  --artifacts target/binding-conformance --deadline-secs 7200
```

This compares a selected corpus against native Rust and checks Python-only
behavior. Binding results cannot grant or revoke formal protocol qualification.
Plans and artifacts from the previous mixed execution schema must be regenerated.

Myelin owns orchestrator/node behavior and operational provider implementations.
The harness uses `myelin-fixture-orchestrator` to inject static SSH, mock, and
paid-admission fixture policy into the same application. It also owns deployment
fault barriers, direct telemetry subscriptions, replay cursors, JSONL archives,
and baseline-relative cleanup checks; none requires a production-only debug
endpoint or frame-log option. Dashboard subscriptions belong to `crates/dashboard`.
`Dockerfile.e2e` installs the native workload; `Dockerfile.e2e-python` adds the
Python conformance launcher and binding wheel.

The framework also provides ordered accumulated-state diagnosis, typed
protocol-owner evidence, digest-addressed crash-recoverable journals, causal
timing, verified deployment reuse, bounded fixture census, baseline-relative
quiescence, resource-bounded case-wave planning, and validated per-execution
event cursors. Reduced developer coverage remains explicitly non-acceptance
evidence and cannot satisfy the formal ledger or case-count contract.
Historical `--smoke-only` and `--failure-cases` commands remain unsupported,
and historical campaign results are not current acceptance evidence.

## Status

swactor is early and under active development. The runtime, clustering, and the
`myelin` node are exercised by the workspace test suite, but APIs are still
moving.

## License

Licensed under the [GNU Affero General Public License v3.0 only]
(./LICENSE) (`AGPL-3.0-only`). The AGPL's network clause (§13) requires anyone
who runs a modified swactor as a network service to offer its source to users.
The copyright holder is not bound by their own license and may relicense future
releases freely; external contributors should expect a CLA requirement before
changes are merged.
