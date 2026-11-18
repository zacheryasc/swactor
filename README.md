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
git clone --branch development ssh://git@example.invalid:2223/zacheryasc/swactor-sha256.git
cd swactor-sha256
```

The [original SHA-1 repository](https://example.invalid/code/zacheryasc/swactor)
remains available for historical links and PR discussions. Converted hosted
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

Build the app and place its public bootstrap configuration beside the executable:

```sh
cargo build -p switchboard
cp apps/switchboard/bootstrap.json target/debug/bootstrap.json
target/debug/switchboard --name workstation
```

Open `http://127.0.0.1:9091/`. The shared Fleet dashboard shows the local node
and its actor roster. On the pinned operator (master), it also shows joined
remote members and their actor rosters; no orchestration service is required.
Members keep a local dashboard and serve their telemetry to the operator.

The shared Telemetry live explorer at `/view/telemetry/live` exposes local and
collected remote streams, including `runtime.actors` and `switchboard.node`.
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

The bootstrap pins the relay URL and operator public key. Fresh nodes can enroll
with the operator without a manual two-way identity exchange: enrollment is open,
but clients trust only the pinned operator. Joining does not confer operator
authority. Bootstrap changes are trust changes; distribute them deliberately.

Distribute a ZIP containing exactly `switchboard` (or `switchboard.exe`) and
`bootstrap.json`. No launcher, script, or packaging command is part of the app.
The bootstrap file contains `relay_url`, `operator_public_key`, and an optional
`dashboard.bind` address; private identity keys and state must never be included.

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

Iroh can establish direct IP connections, with the configured relay as fallback.
Transport caveat: the shared `iroh-driver` disables TLS certificate verification
for custom relays. Switchboard inherits that behavior; it does not alter
relay-server configuration.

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

### Reliability and isolated fleet tests

The [Switchboard behavior contract](apps/switchboard/SWITCHBOARD_SPEC.md) defines
identity, naming, sign-on/off, unordered notifications, shell streams, and failures.
No new crate, VPN, or enrollment service is introduced.

```sh
cargo nextest run --locked -p swactor-process -p switchboard
# Replay a bounded local campaign with a chosen action seed:
SWITCHBOARD_FLEET_SEED=123 SWITCHBOARD_FLEET_STEPS=12 \
  cargo test --locked -p switchboard --test fleet -- --nocapture
```

The Linux fleet harness uses production binaries, disposable identities and a
loopback relay. It exercises exact bytes/exit status, native CLI disconnect and
terminal restoration, name substitution, pauses, crashes, restarts, overload and
seeded churn. It never uses the installed operator's identity or public relay.
It requires `/proc`, pidfds (Linux 5.3+), `/bin/sh`, `stty`, `sleep`, and `yes`.
Seeds and action traces are printed; public evidence remains under the printed
`sbf-*/evidence` directory (under `/tmp` by default). Test keys, sockets and binary
copies are removed. A short `TMPDIR` can select another volume; Unix socket paths
must fit 108 bytes. Campaigns accept 1–64 generated actions and have a 480-second
owner deadline.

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
docker build -f apps/switchboard/linux/Dockerfile -t switchboard-linux:local .
docker run -d --init --name switchboard-linux \
  --label swactor.fixture=switchboard-linux-live \
  --mount type=volume,src=switchboard-linux-state,dst=/var/lib/switchboard/state \
  switchboard-linux:local
target/debug/switchboard connect linux-demo
```

The image includes the public `apps/switchboard/bootstrap.json`, never the
operator's private key. The named volume preserves the member identity across
container replacement. `docker stop switchboard-linux` pauses it;
`docker start switchboard-linux` resumes it.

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
  target/x86_64-pc-windows-gnu/debug/switchboard.exe apps/switchboard/bootstrap.json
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

After that prerequisite passes:

```sh
cargo build -p switchboard --example shell_access_probe
timeout 180 bash tools/switchboard-powershell-e2e.sh --relay https://example.invalid:3341
```

The host utility requires Bash, Docker, jq, strace and the standard Unix tools.
It creates a fresh test operator, public bootstrap, private IPC namespace and
labeled member volume; never the live operator key or member volume. It checks
stateful commands, separate streams, EOF, disconnect/backpressure cleanup,
authorization, restarts and isolation, retaining diagnostics and deleting only
its own running fixtures. No ports or private host state are mounted/published.
Do not replace the live member until both Windows gates pass. A failing gate must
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
