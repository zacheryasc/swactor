// Unit tests exclude the binary composition root; production builds still
// check every entrypoint-only item and import with the workspace's strict lints.

#[cfg(test)]
macro_rules! engine_test {
    (|$tasks:ident| $body:block) => {{
        let engine = swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig {
                worker_threads: 1, ..Default::default()
            }).unwrap(),
        ).unwrap();
        let $tasks = engine.task_spawner();
        crate::test_support::run($tasks.clone(), async move $body);
    }};
    ($body:block) => {{
        let engine = swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig {
                worker_threads: 1, ..Default::default()
            }).unwrap(),
        ).unwrap();
        crate::test_support::run(engine.task_spawner(), async move $body);
    }};
}

#[cfg(test)]
mod test_support {
    pub fn run(
        tasks: swactor_engine::TaskSpawner,
        test: impl Future<Output = ()> + Send + 'static,
    ) {
        use futures_util::FutureExt as _;
        let (done, receive) = std::sync::mpsc::channel();
        tasks.spawn(async move {
            let result = std::panic::AssertUnwindSafe(test).catch_unwind().await;
            let _ = done.send(result);
        });
        match receive.recv_timeout(std::time::Duration::from_secs(20)) {
            Ok(Ok(())) => {}
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => panic!("shell/IPC test task failed or stalled: Timeout"),
        }
    }
}

mod admin;
mod bootstrap;
mod cli_terminal;
#[cfg(not(test))]
mod cluster;
mod file_copy;
mod generation;
mod lifecycle;
#[cfg(all(not(test), target_os = "linux"))]
mod linux_service;
mod live_publication;
#[cfg(any(not(test), unix))]
mod local_control;
#[cfg(all(not(test), feature = "machine", target_os = "linux"))]
mod machine_member;
mod measurement;
use switchboard::names;
mod observability;
mod observability_view;
mod perf;
mod protocol;
mod remote_shell;
mod runtime_pressure;
mod shell_cli;
mod sshshim;
#[cfg(not(test))]
mod telemetry;
mod telemetry_access;
mod telemetry_egress;
mod trace;
mod trace_cli;
#[cfg(all(not(test), windows))]
mod windows_service;

#[cfg(test)]
mod acl_tests {
    use std::collections::BTreeSet;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::path::PathBuf;

    use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey};
    use switchboard::access::{Access, Capability};

    struct StateDir(PathBuf);

    impl StateDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "switchboard-access-{}",
                SecretKey::generate().public()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for StateDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn endpoint_address(endpoint: &Endpoint) -> EndpointAddr {
        let mut address = EndpointAddr::new(endpoint.id());
        for mut socket in endpoint.bound_sockets() {
            if socket.ip().is_unspecified() {
                socket.set_ip(if socket.is_ipv4() {
                    Ipv4Addr::LOCALHOST.into()
                } else {
                    Ipv6Addr::LOCALHOST.into()
                });
            }
            address = address.with_ip_addr(socket);
        }
        address
    }

    #[derive(Clone, Copy)]
    enum Revocation {
        Capabilities,
        Admission,
    }

    async fn assert_revocation_closes(tasks: swactor_engine::TaskSpawner, change: Revocation) {
        let state = StateDir::new();
        let server_key = SecretKey::generate();
        let client_key = SecretKey::generate();
        let server_id = server_key.public();
        let client_id = client_key.public();
        let access = Access::load(&state.0, server_id, BTreeSet::new()).unwrap();
        access
            .grant(client_id, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        let server = Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(server_key)
            .relay_mode(RelayMode::Disabled)
            .alpns(vec![b"switchboard/test/1".to_vec()])
            .bind()
            .await
            .unwrap();
        let client = Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(client_key)
            .relay_mode(RelayMode::Disabled)
            .alpns(vec![b"switchboard/test/1".to_vec()])
            .bind()
            .await
            .unwrap();
        let address = endpoint_address(&server);
        let (client_conn, server_conn) = tokio::join!(
            async {
                client
                    .connect(address, b"switchboard/test/1")
                    .await
                    .unwrap()
            },
            async { server.accept().await.unwrap().await.unwrap() },
        );
        access
            .authorize_connection(&client_id, None)
            .expect("granted peer is authorized")
            .spawn(&tasks, server_conn);
        match change {
            Revocation::Capabilities => access.revoke(client_id, None).unwrap(),
            Revocation::Admission => access.drop_peer(client_id).unwrap(),
        };
        let reason = client_conn.closed().await;
        assert!(
            matches!(&reason, iroh::endpoint::ConnectionError::ApplicationClosed(close)
                    if u64::from(close.error_code) == 1),
            "revocation did not close the connection: {reason:?}"
        );
        client.close().await;
        server.close().await;
    }

    #[test]
    fn revoking_a_capability_closes_the_active_connection() {
        engine_test!(|tasks| {
            assert_revocation_closes(tasks, Revocation::Capabilities).await;
        });
    }

    #[test]
    fn dropping_admission_closes_the_active_connection() {
        engine_test!(|tasks| {
            assert_revocation_closes(tasks, Revocation::Admission).await;
        });
    }
}

#[cfg(test)]
mod fuzz_ir;

#[cfg(not(test))]
use std::collections::{BTreeMap, BTreeSet};
#[cfg(not(test))]
use std::io::IsTerminal;
#[cfg(not(test))]
use std::path::PathBuf;
#[cfg(not(test))]
use std::sync::Arc;

#[cfg(not(test))]
use anyhow::{Context, Result, bail, ensure};
#[cfg(not(test))]
use dashboard::{DashboardConfig, DashboardHandle};
#[cfg(not(test))]
use distribution::peer_auth::PeerAllowList;
#[cfg(not(test))]
use distribution::peer_record_actor::PeerMapView;
#[cfg(not(test))]
use distribution::types::NodeId;
#[cfg(not(test))]
use iroh::{EndpointAddr, PublicKey, RelayMode, RelayUrl, SecretKey};
#[cfg(not(test))]
use iroh_driver::{IrohDriver, IrohDriverConfig, JoinPhase};
#[cfg(not(test))]
use parking_lot::{Mutex, RwLock};
#[cfg(not(test))]
use swactor::actor::ActorAddress;
#[cfg(not(test))]
use swactor::runtime::Runtime;
#[cfg(not(test))]
use swactor_engine::{ActorCompletion, Engine, TaskKind, TaskSpawner, TokioBackend, TokioConfig};

#[cfg(not(test))]
use bootstrap::Bootstrap;
#[cfg(not(test))]
use lifecycle::{Effect, Lifecycle, NodeIn, PeerObservation};
#[cfg(not(test))]
use switchboard::access::Access;
#[cfg(not(test))]
use switchboard::peer_store;
#[cfg(not(test))]
use telemetry::TelemetryPeers;

#[cfg(not(test))]
mod build_info;

#[cfg(not(test))]
const HELP: &str = "Switchboard — a standalone swactor node\n\
Usage: switchboard [identity] [OPTIONS]\n\
       switchboard connect <computer>\n\
       switchboard exec <computer> -- <program> [args...]\n\
       switchboard trace <computer> [--mib 16,64,256] [--repeat N] [workload options]\n\
       switchboard trace connect <computer> [--out PATH]\n\
       switchboard trace exec <computer> [--out PATH] -- <program> [args...]\n\
       switchboard trace workload <computer> [--out PATH] [--mib N] [--direction ...] [--source ...] [--probe]\n\
       switchboard trace sweep <computer> [--mib 16,64,256] [--repeat N] [--out PATH]\n\
       switchboard forget-name <computer>\n\
       switchboard status\n\
       switchboard peers\n\
       switchboard grant NODE [--caps shell,copy,telemetry,machine] [--label NAME]\n\
       switchboard revoke NODE [--caps shell,copy,telemetry,machine]\n\
       switchboard drop NODE\n\
  connect COMPUTER         Open an interactive terminal (redirected I/O uses ordinary pipes)\n\
  exec COMPUTER -- PROGRAM [ARG...]  Execute directly with byte-exact pipes (no shell expansion)\n\
  cp SOURCE DEST           Copy one file; exactly one operand is COMPUTER:PATH\n\
  trace COMPUTER           Default performance sweep: 16,64,256 MiB, 3 interleaved repeats\n\
  trace connect COMPUTER   Run the real client, keep a trace, and show its report\n\
  trace exec COMPUTER -- PROGRAM [ARG...]  Byte-exact exec with a trace and report\n\
  trace workload COMPUTER [--mib N] [--direction ...] [--source ...] [--probe]\n\
                                              Run a deterministic transfer workload\n\
                                              Reports default to target/trace/ (SWITCHBOARD_TRACE_DIR overrides)\n\
  trace sweep COMPUTER [--mib LIST] [--repeat N]\n\
                                              Same sweep, explicit command; sizes are fixed, not adaptive\n\
                                              Choose sizes for several seconds of transfer, excluding probe sleeps\n\
  trace --help             Show all sweep/workload options (rates in MiB/s)\n\
  --metrics off|basic|detailed                 Trace recording level (default: detailed)\n\
  forget-name COMPUTER     Explicitly remove a remembered name-to-key binding\n\
  identity                 Create/load the identity and print its public node ID, then exit\n\
  --state PATH             Identity, ACL, peer-map, and name directory (default: per-user application data).\n\
                           The CLI control socket always stays in that default directory.\n\
  --name NAME              Advertised node label (default: Switchboard)\n\
  --relay URL              Override the relay (default: bootstrap URL or iroh public relays)\n\
  --peer NODE_ID           Admit an additional seed peer (repeatable)\n\
  --dashboard-port PORT    Override dashboard.bind port (0 chooses a free port)\n\
  --shell PATH             Remote shell executable (default: PowerShell on Windows, $SHELL on Unix)\n\
  -V, --version            Print the Git source revision and exit\n\
  -h, --help               Show this help\n\n\
Every node authorizes remote operations only through its local access.json ACL.\n\
bootstrap.json lists seed peers and the relay; it carries no authority.\n\
The same identity directory must not be used by multiple running nodes.\n\
Interactive connect forwards Ctrl-C to the remote shell; Ctrl-] disconnects.";

#[cfg(all(not(test), windows))]
const WINDOWS_HELP: &str = "\n\nWindows service (run as Administrator):\n\
  install-service          Install and start Switchboard Remote Access as LocalSystem\n\
  uninstall-service        Stop and remove the service and its identity";

#[cfg(all(not(test), target_os = "linux"))]
const LINUX_HELP: &str = "\n\nLinux admin access:\n\
  install-service          Install and start the root member on systemd (run as root)\n\
  uninstall-service        Stop and remove the installed root member and its identity\n\
  --host-admin              Run a root member in the host namespaces";

#[cfg(all(not(test), feature = "machine", target_os = "linux"))]
const MACHINE_HELP: &str = "\n\nMachine (opt-in):\n\
  machine-install DIR      Install an empty machine ledger as the unprivileged member\n\
  --machine-config PATH    Enable the machine backend on a member (absolute path)";

#[cfg(not(test))]
struct Options {
    identity: bool,
    state: PathBuf,
    name: String,
    bootstrap: PathBuf,
    relay: Option<RelayUrl>,
    peers: Vec<PublicKey>,
    dashboard_port: Option<u16>,
    shell: String,
    #[cfg(target_os = "linux")]
    host_admin: bool,
    #[cfg(all(feature = "machine", target_os = "linux"))]
    machine_config: Option<PathBuf>,
}

#[cfg(not(test))]
impl Options {
    fn new(state: PathBuf, name: String) -> Result<Self> {
        Ok(Self {
            identity: false,
            state,
            name,
            bootstrap: Bootstrap::default_path()?,
            relay: None,
            peers: Vec::new(),
            dashboard_port: None,
            shell: if cfg!(windows) {
                "powershell.exe".to_owned()
            } else {
                std::env::var("SHELL").unwrap_or_else(|_| "/bin/sh".to_owned())
            },
            #[cfg(target_os = "linux")]
            host_admin: false,
            #[cfg(all(feature = "machine", target_os = "linux"))]
            machine_config: None,
        })
    }

    fn parse(mut args: impl Iterator<Item = String>) -> Result<Option<Self>> {
        let mut options = Self::new(default_state()?, "Switchboard".to_owned())?;
        while let Some(arg) = args.next() {
            if arg == "--help" || arg == "-h" {
                println!("{HELP}");
                #[cfg(all(feature = "machine", target_os = "linux"))]
                println!("{MACHINE_HELP}");
                #[cfg(windows)]
                println!("{WINDOWS_HELP}");
                #[cfg(target_os = "linux")]
                println!("{LINUX_HELP}");
                return Ok(None);
            }
            if arg == "identity" {
                options.identity = true;
                continue;
            }
            #[cfg(target_os = "linux")]
            if arg == "--host-admin" {
                options.host_admin = true;
                continue;
            }
            let value = args
                .next()
                .with_context(|| format!("missing value for {arg}"))?;
            match arg.as_str() {
                "--state" => options.state = value.into(),
                "--name" => options.name = value,
                "--relay" => options.relay = Some(value.parse().context("invalid relay URL")?),
                "--peer" => {
                    let peer = value.parse().context("invalid peer node ID")?;
                    if !options.peers.contains(&peer) {
                        options.peers.push(peer);
                    }
                }
                "--dashboard-port" => {
                    options.dashboard_port = Some(value.parse().context("invalid dashboard port")?)
                }
                "--shell" => options.shell = value,
                #[cfg(all(feature = "machine", target_os = "linux"))]
                "--machine-config" => {
                    ensure!(
                        options.machine_config.is_none(),
                        "--machine-config specified twice"
                    );
                    options.machine_config = Some(value.into());
                }
                _ => bail!("unknown option {arg}; use --help"),
            }
        }
        Ok(Some(options))
    }
}

#[cfg(not(test))]
fn default_state() -> Result<PathBuf> {
    #[cfg(windows)]
    let root = std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .map(PathBuf::from)
        .context("set LOCALAPPDATA or pass --state PATH")?;
    #[cfg(target_os = "macos")]
    let root = PathBuf::from(std::env::var_os("HOME").context("set HOME or pass --state PATH")?)
        .join("Library/Application Support");
    #[cfg(not(any(windows, target_os = "macos")))]
    let root = match std::env::var_os("XDG_DATA_HOME") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(std::env::var_os("HOME").context("set HOME or pass --state PATH")?)
            .join(".local/share"),
    };
    Ok(root.join("switchboard"))
}

#[cfg(not(test))]
fn identity(options: &Options) -> Result<SecretKey> {
    load_identity(&options.state)
}

// Shared with the local IR: a retained 32-byte key keeps the identity, while a
// short/long key file is an error rather than an invitation to regenerate it.
fn load_identity(state: &std::path::Path) -> anyhow::Result<iroh::SecretKey> {
    use anyhow::Context;
    use std::fs::{self, OpenOptions};
    use std::io::Write;

    let mut directory = fs::DirBuilder::new();
    directory.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory
        .create(state)
        .context("create identity directory")?;
    let path = state.join("identity.key");
    match fs::read(&path) {
        Ok(bytes) => {
            let seed: [u8; 32] = bytes
                .try_into()
                .map_err(|_| anyhow::anyhow!("{} must contain exactly 32 bytes", path.display()))?;
            Ok(iroh::SecretKey::from_bytes(&seed))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let key = iroh::SecretKey::generate();
            let mut file = OpenOptions::new();
            file.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                file.mode(0o600);
            }
            file.open(&path)
                .context("create identity key")?
                .write_all(&key.to_bytes())?;
            Ok(key)
        }
        Err(error) => Err(error).with_context(|| format!("read identity {}", path.display())),
    }
}

#[cfg(not(test))]
struct PeerSource {
    access: Access,
    relay: Option<RelayUrl>,
}

#[cfg(not(test))]
async fn drive_peers(
    driver: &IrohDriver,
    runtime: &Runtime,
    owner: ActorAddress,
    mut effects: tokio::sync::mpsc::UnboundedReceiver<Effect>,
    telemetry_wake: tokio::sync::mpsc::Sender<()>,
    observability: &observability::Observability,
    source: PeerSource,
) -> Result<()> {
    let PeerSource { access, relay } = source;
    let mut changes = driver.connection_changes();
    let mut access_changes = access.subscribe();
    let mut admitted: BTreeSet<PublicKey> = access.snapshot().admitted().into_iter().collect();
    let peers = || access.snapshot().admitted();
    let address = |peer: PublicKey| match &relay {
        Some(relay) => EndpointAddr::new(peer).with_relay_url(relay.clone()),
        None => EndpointAddr::new(peer),
    };
    loop {
        let message = tokio::select! {
            effect = effects.recv() => match effect.context("node lifecycle closed")? {
                Effect::Observe => {
                    let statuses = driver.join_statuses();
                    NodeIn::Peers(peers().into_iter().map(|peer| {
                        let id = NodeId(*peer.as_bytes());
                        PeerObservation {
                            connected: driver.has_active_connection(&id),
                            joining: statuses.get(&id).is_some_and(|status| matches!(
                                status.phase, JoinPhase::Connecting { .. } | JoinPhase::Sending { .. }
                            )),
                        }
                    }).collect())
                }
                Effect::Join(index) => {
                    if let Some(peer) = peers().get(index).copied() {
                        driver.join(std::slice::from_ref(&address(peer)));
                    }
                    continue;
                }
                Effect::Telemetry => {
                    match telemetry_wake.try_send(()) {
                        Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {}
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(())) => {
                            bail!("telemetry stopped unexpectedly");
                        }
                    }
                    continue;
                }
                Effect::Echo => {
                    observability.tick_passive_echo();
                    continue;
                }
            },
            result = access_changes.changed() => {
                result.context("ACL observer closed")?;
                let current: BTreeSet<PublicKey> =
                    access.snapshot().admitted().into_iter().collect();
                for removed in admitted.difference(&current) {
                    driver.close_peer(&NodeId(*removed.as_bytes()));
                }
                admitted = current;
                NodeIn::Changed
            }
            result = changes.changed() => {
                result.context("transport observer closed")?;
                ensure!(*changes.borrow_and_update() != 0, "transport closed");
                NodeIn::Changed
            }
        };
        runtime
            .send_to(owner, message)
            .map_err(|error| anyhow::anyhow!("deliver transport observation: {error:?}"))?;
    }
}

#[cfg(not(test))]
struct ClientCompletion {
    done: ActorCompletion<Result<i32, String>>,
    result: Option<Result<i32, String>>,
}

#[cfg(not(test))]
impl Drop for ClientCompletion {
    fn drop(&mut self) {
        let result = self
            .result
            .take()
            .unwrap_or_else(|| Err("shell client task stopped unexpectedly".to_owned()));
        let _ = self.done.complete(result);
    }
}

#[cfg(not(test))]
struct TerminalObservation {
    runtime: Runtime,
    owner: ActorAddress,
    result: Option<Result<(), String>>,
}

#[cfg(not(test))]
impl Drop for TerminalObservation {
    fn drop(&mut self) {
        let result = self
            .result
            .take()
            .unwrap_or_else(|| Err("node task stopped unexpectedly".to_owned()));
        let _ = self.runtime.send_to(self.owner, NodeIn::Stopped(result));
    }
}

#[cfg(not(test))]
enum NodeLifetime {
    Console,
    #[cfg(windows)]
    Service,
}

#[cfg(not(test))]
impl NodeLifetime {
    fn ready(&self) -> Result<()> {
        #[cfg(windows)]
        if matches!(self, Self::Service) {
            windows_service::ready()?;
        }
        Ok(())
    }

    async fn stopped(self) -> Result<()> {
        #[cfg(windows)]
        if matches!(self, Self::Service) {
            windows_service::stop_requested().await;
            return Ok(());
        }
        stop_signal().await
    }
}

#[cfg(not(test))]
async fn stop_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {},
            _ = hangup.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[cfg(not(test))]
fn client_engine() -> Result<(Engine, Runtime)> {
    // Retain the runtime for non-destructive snapshots before engine destruction.
    let parts = swactor::runtime::RuntimeParts::new(cluster::runtime_config());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            ..Default::default()
        })?,
    )?;
    Ok((engine, runtime))
}

#[cfg(not(test))]
fn wait_for_client_value<T: Send + 'static>(
    engine: Engine,
    tasks: TaskSpawner,
    task: impl Future<Output = T> + Send + 'static,
) -> T {
    let completion = ActorCompletion::new();
    let done = completion.clone();
    tasks.spawn(async move {
        let _ = done.complete(task.await);
    });
    let value = completion.wait();
    drop(engine);
    value
}

#[cfg(not(test))]
fn wait_for_client(
    engine: Engine,
    tasks: TaskSpawner,
    task: impl Future<Output = Result<i32>> + Send + 'static,
) -> Result<i32> {
    let completion = ActorCompletion::new();
    let observation = ClientCompletion {
        done: completion.clone(),
        result: None,
    };
    tasks.spawn(async move {
        let mut observation = observation;
        observation.result = Some(
            tokio::select! {
                result = task => result,
                result = stop_signal() => result.map(|()| 130),
            }
            .map_err(|error| format!("{error:#}")),
        );
    });
    let result = completion.wait().map_err(anyhow::Error::msg);
    drop(engine);
    result
}

#[cfg(not(test))]
struct ClientOptions {
    trace: shell_cli::TraceOptions,
    discard_stdout: bool,
    input_bytes: Option<u64>,
    requested: Option<swactor::stats::MetricsLevel>,
}

#[cfg(not(test))]
fn run_client(
    engine: Engine,
    runtime: Runtime,
    tasks: TaskSpawner,
    target: String,
    exec: Option<(String, Vec<String>)>,
    options: ClientOptions,
) -> Result<i32> {
    let ClientOptions {
        mut trace,
        discard_stdout,
        input_bytes,
        requested,
    } = options;
    // Exec's redirected stderr belongs to the remote program. Workload runs
    // discard the payload and keep their usual measurement diagnostics.
    let passthrough_exec = exec.is_some() && !discard_stdout;
    let blocking = engine.handle().blocking_work_sender();
    let source = measurement::Source::new(runtime, &engine);
    let measured = if let Some(path) = &trace.path {
        let mut info: serde_json::Value = trace
            .info
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?
            .unwrap_or_else(|| serde_json::json!({}));
        let info = info
            .as_object_mut()
            .context("trace metadata must be an object")?;
        let id = info
            .get("run_id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(measurement::run_id);
        let client = path.with_extension("client.metrics.json");
        let operator = path.with_extension("operator.metrics.json");
        let level = requested.unwrap_or(swactor::stats::MetricsLevel::Detailed);
        info.insert("run_id".into(), id.clone().into());
        info.insert(
            "client_metrics".into(),
            client
                .file_name()
                .context("client sidecar name")?
                .to_string_lossy()
                .into_owned()
                .into(),
        );
        info.insert(
            "operator_metrics".into(),
            operator
                .file_name()
                .context("operator sidecar name")?
                .to_string_lossy()
                .into_owned()
                .into(),
        );
        info.insert(
            "client_metrics_level".into(),
            measurement::level_name(level).into(),
        );
        info.insert(
            "operator_metrics_level".into(),
            measurement::level_name(level).into(),
        );
        trace.info = Some(serde_json::to_string(info)?);
        Some((id, level, client, operator))
    } else {
        None
    };
    wait_for_client(engine, tasks, async move {
        let mut recording = None;
        let result: Result<i32> = async {
            let origin = if requested.is_some() {
                "explicit"
            } else {
                "default"
            };
            let capture = if let Some((id, level, _, _)) = &measured {
                let operator = measurement::Session::begin(id, *level).await?;
                let client = measurement::ClientCapture::begin(source, id, *level)?;
                Some((operator, client))
            } else {
                None
            };
            let code = shell_cli::run(
                target,
                exec,
                &blocking,
                trace,
                discard_stdout,
                input_bytes,
                &mut recording,
            )
            .await?;
            if code != 0 {
                return Ok(code);
            }
            if let Some((operator, client)) = capture {
                let client = client.finish(origin)?;
                let operator = operator.finish(origin).await?;
                if !passthrough_exec || std::io::stderr().is_terminal() {
                    let limitations: Vec<_> = [("client", &client), ("operator", &operator)]
                        .into_iter()
                        .flat_map(|(role, sidecar)| {
                            sidecar["capabilities"]["limitations"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(serde_json::Value::as_str)
                                .filter(|text| text.contains("unavailable"))
                                .map(move |text| format!("{role}: {text}"))
                        })
                        .collect();
                    if !limitations.is_empty() {
                        eprintln!("Trace limitations: {}", limitations.join("; "));
                    }
                }
                let (_, _, client_path, operator_path) =
                    measured.as_ref().expect("measured session paths");
                measurement::write_sidecar(client_path, &client)?;
                measurement::write_sidecar(operator_path, &operator)?;
            }
            Ok(code)
        }
        .await;
        match result {
            Ok(0) => {
                if let Some(recording) = recording {
                    recording.finish()?;
                }
                Ok(0)
            }
            Ok(code) => {
                if let Some(recording) = recording
                    && let Err(error) = recording.abort()
                {
                    eprintln!("Trace cleanup after remote exit {code}: {error:#}");
                }
                Ok(code)
            }
            Err(error) => {
                if let Some(recording) = recording
                    && let Err(cleanup) = recording.abort()
                {
                    return Err(error.context(format!("trace cleanup also failed: {cleanup:#}")));
                }
                Err(error)
            }
        }
    })
}

#[cfg(not(test))]
pub(crate) fn run_probe(
    engine: Engine,
    tasks: TaskSpawner,
    target: String,
    config: shell_cli::ProbeConfig,
) -> Result<i32> {
    let blocking = engine.handle().blocking_work_sender();
    wait_for_client(engine, tasks, async move {
        shell_cli::probe(target, config, &blocking)
            .await
            .map(|()| 0)
    })
}

#[cfg(not(test))]
fn run_forget_name(engine: Engine, tasks: TaskSpawner, name: String) -> Result<i32> {
    wait_for_client(engine, tasks, async move {
        shell_cli::forget_name(name).await.map(|()| 0)
    })
}

#[cfg(not(test))]
type NodeEngine = fn(swactor::runtime::RuntimeParts, TokioConfig) -> Result<(Engine, TaskSpawner)>;

#[cfg(not(test))]
fn main() -> Result<()> {
    let argv0 = std::env::args_os().next().unwrap_or_default();
    if let Some(role) = std::path::Path::new(&argv0)
        .file_name()
        .and_then(sshshim::Role::from_argv0)
    {
        let argv: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
        let targets = match sshshim::dispatch::preflight(role, &argv) {
            Ok(targets) => targets,
            Err(error) => {
                eprintln!("{}: {error}", role.program());
                std::process::exit(error.exit_code());
            }
        };
        let features = match targets.features.clone() {
            Some(target) => {
                let (engine, _runtime) = client_engine()?;
                let tasks = engine.task_spawner().with_label(TaskKind::Client);
                Some(wait_for_client_value(engine, tasks, async move {
                    sshshim::native::peer_features(&target).await
                }))
            }
            None => None,
        };
        let bridge = match targets.bridge_after_features(features).cloned() {
            Some(target) => match sshshim::openssh::bridge_support_current(role) {
                Ok(sshshim::openssh::BridgeSupport::Ready { .. }) => {
                    let (engine, _runtime) = client_engine()?;
                    let tasks = engine.task_spawner().with_label(TaskKind::Client);
                    wait_for_client_value(engine, tasks, async move {
                        sshshim::plan::peer_bridge_status(&target).await
                    })
                }
                Ok(sshshim::openssh::BridgeSupport::Unavailable(
                    sshshim::openssh::BridgeUnavailable::Platform,
                )) => Err(sshshim::plan::BridgeStatus::Disabled),
                Ok(sshshim::openssh::BridgeSupport::Unavailable(_)) => {
                    Err(sshshim::plan::BridgeStatus::VersionUnsupported)
                }
                Err(error) => {
                    eprintln!("{}: {error}", role.program());
                    std::process::exit(error.exit_code());
                }
            },
            None => Err(sshshim::plan::BridgeStatus::ProtocolError),
        };
        let mut plan =
            match sshshim::dispatch::prepare_with_features(role, argv, &bridge, features)? {
                sshshim::dispatch::Dispatch::Exit(code) => std::process::exit(code),
                sshshim::dispatch::Dispatch::Execute(plan) => plan,
            };
        // A child spawned for a native `-f` must finish native setup. Falling
        // back to another tier here would let the parent exit 0 without the
        // session the plan promised.
        if sshshim::detach::is_child() && plan.tier != sshshim::Tier::Native {
            eprintln!(
                "{}: native -f cannot fall back to another tier after detaching",
                role.program()
            );
            std::process::exit(sshshim::HARD_FAILURE_EXIT);
        }
        let result = match plan.tier {
            sshshim::Tier::Native => {
                match sshshim::detach::spawn_if_requested(&plan) {
                    Ok(Some(status)) => std::process::exit(status),
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!("{}: {error}", role.program());
                        std::process::exit(error.exit_code());
                    }
                }
                let (engine, _runtime) = client_engine()?;
                let blocking = engine.handle().blocking_work_sender();
                let clock = engine.handle();
                let tasks = engine.task_spawner().with_label(TaskKind::Client);
                let plan = plan.clone();
                wait_for_client(engine, tasks, async move {
                    sshshim::native::drive(&plan, blocking, clock).await
                })
            }
            sshshim::Tier::Bridged => sshshim::delegate::run_bridged(
                &mut plan,
                bridge.expect("tier two requires an authenticated bridge offer"),
            ),
            sshshim::Tier::Direct => sshshim::exec::run_direct(&plan),
        };
        std::process::exit(sshshim::dispatch::finish(role, result));
    }
    if let Some(result) =
        sshshim::install::try_cli(&std::env::args_os().skip(1).collect::<Vec<_>>())
    {
        std::process::exit(result?);
    }
    let make_engine: NodeEngine = |parts, config| {
        let engine = Engine::new(parts, TokioBackend::new(config)?)?;
        let tasks = engine.task_spawner();
        Ok((engine, tasks))
    };
    let mut args = std::env::args().skip(1);
    let first = args.next();
    #[cfg(windows)]
    match first.as_deref() {
        Some("__windows_service") => {
            ensure!(
                args.next().is_none(),
                "unexpected Windows service arguments"
            );
            return windows_service::dispatch(make_engine);
        }
        Some("install-service" | "uninstall-service") => {
            ensure!(args.next().is_none(), "unexpected Windows setup arguments");
            return windows_service::setup(first.as_deref() == Some("install-service"));
        }
        Some("__install_service" | "__uninstall_service") => {
            ensure!(args.next().is_none(), "unexpected Windows setup arguments");
            return windows_service::apply(first.as_deref() == Some("__install_service"));
        }
        _ => {}
    }
    #[cfg(target_os = "linux")]
    if let Some(mode @ ("__shell_namespace_init" | "__shell_namespace_guard")) = first.as_deref() {
        return remote_shell::run_containment_helper(mode, args);
    }
    #[cfg(target_os = "linux")]
    if let Some(mode @ ("install-service" | "uninstall-service")) = first.as_deref() {
        ensure!(args.next().is_none(), "usage: switchboard {mode}");
        return linux_service::setup(mode == "install-service");
    }
    if matches!(first.as_deref(), Some("--version" | "-V")) {
        ensure!(args.next().is_none(), "usage: switchboard --version");
        println!("{}", build_info::VERSION);
        return Ok(());
    }
    #[cfg(all(feature = "machine", target_os = "linux"))]
    if first.as_deref() == Some("machine-install") {
        const USAGE: &str = "usage: switchboard machine-install <absolute-ledger-dir>";
        let directory = args.next().context(USAGE)?;
        ensure!(args.next().is_none(), "{USAGE}");
        return machine_member::install(std::path::Path::new(&directory));
    }
    if matches!(
        first.as_deref(),
        Some("status" | "peers" | "grant" | "revoke" | "drop")
    ) {
        let command = first.as_deref().expect("matched command");
        let request = admin::parse_args(command, args)?;
        let (engine, _) = client_engine()?;
        let tasks = engine.task_spawner().with_label(TaskKind::Client);
        let code = wait_for_client(engine, tasks, async move {
            shell_cli::admin(request).await.map(|()| 0)
        })?;
        std::process::exit(code);
    }
    if first.as_deref() == Some("cp") {
        let copy = file_copy::Command::parse(args)?;
        let (engine, _) = client_engine()?;
        let tasks = engine.task_spawner().with_label(TaskKind::Client);
        let clock = engine.handle();
        let code = wait_for_client(
            engine,
            tasks,
            async move { copy.run(&clock).await.map(|()| 0) },
        )?;
        std::process::exit(code);
    }
    if first.as_deref() == Some("trace") {
        let code = trace_cli::run(args.collect(), |spec| {
            let (engine, runtime) = client_engine()?;
            if spec.trace_path.is_none() || spec.probe.is_some() {
                engine.metrics_control().set_level(
                    spec.metrics
                        .unwrap_or(swactor::stats::MetricsLevel::Detailed),
                );
            }
            let tasks = engine.task_spawner().with_label(TaskKind::Client);
            if let Some(probe) = spec.probe {
                run_probe(engine, tasks, spec.target, probe)
            } else {
                run_client(
                    engine,
                    runtime,
                    tasks,
                    spec.target,
                    spec.exec,
                    ClientOptions {
                        trace: shell_cli::TraceOptions {
                            path: spec.trace_path,
                            env: false,
                            info: spec.info,
                        },
                        discard_stdout: spec.discard_stdout,
                        input_bytes: spec.input_bytes,
                        requested: spec.metrics,
                    },
                )
            }
        })?;
        std::process::exit(code);
    }
    if matches!(first.as_deref(), Some("connect" | "exec" | "forget-name")) {
        let forget_name = first.as_deref() == Some("forget-name");
        let execute = first.as_deref() == Some("exec");
        let usage = if forget_name {
            "usage: switchboard forget-name <computer>"
        } else if execute {
            "usage: switchboard exec <computer> -- <program> [args...]"
        } else {
            "usage: switchboard connect <computer>"
        };
        let target = args.next().context(usage)?;
        let exec = if execute {
            ensure!(args.next().as_deref() == Some("--"), "{usage}");
            let program = args.next().context(usage)?;
            ensure!(!program.is_empty(), "{usage}");
            Some((program, args.collect()))
        } else {
            ensure!(args.next().is_none(), "{usage}");
            None
        };
        let (engine, runtime) = client_engine()?;
        let tasks = engine.task_spawner().with_label(TaskKind::Client);
        let code = if forget_name {
            run_forget_name(engine, tasks, target)?
        } else {
            run_client(
                engine,
                runtime,
                tasks,
                target,
                exec,
                ClientOptions {
                    trace: shell_cli::TraceOptions {
                        path: None,
                        env: true,
                        info: None,
                    },
                    discard_stdout: false,
                    input_bytes: None,
                    requested: None,
                },
            )?
        };
        std::process::exit(code);
    }
    if first.as_deref() == Some("proxy") {
        let (engine, _runtime) = client_engine()?;
        let tasks = engine.task_spawner().with_label(TaskKind::Client);
        let code = wait_for_client(engine, tasks, async move {
            sshshim::bridge::run_proxy(std::env::args_os().skip(2).collect()).await
        })?;
        std::process::exit(code);
    }
    let Some(options) = Options::parse(first.into_iter().chain(args))? else {
        return Ok(());
    };
    run_node(options, NodeLifetime::Console, make_engine)
}

#[cfg(not(test))]
fn run_node(mut options: Options, lifetime: NodeLifetime, make_engine: NodeEngine) -> Result<()> {
    #[cfg(target_os = "linux")]
    ensure!(
        !options.host_admin || rustix::process::geteuid().is_root(),
        "--host-admin requires root"
    );
    #[cfg(all(feature = "machine", target_os = "linux"))]
    if options.machine_config.is_some() {
        ensure!(
            !options.identity,
            "--machine-config requires a running member"
        );
    }
    let secret = identity(&options)?;
    if options.identity {
        println!("{}", secret.public());
        return Ok(());
    }
    let bootstrap = Bootstrap::load(&options.bootstrap)?;
    let relay = options.relay.take().or(bootstrap.relay_url);
    let node = secret.public();
    let signing = distribution::crypto::Keypair::from_bytes(&secret.to_bytes());
    #[cfg(target_os = "linux")]
    if options.host_admin {
        ensure!(
            bootstrap.dashboard.bind.ip().is_loopback(),
            "--host-admin requires a loopback dashboard address"
        );
    }
    #[cfg(all(feature = "machine", target_os = "linux"))]
    let machine_config = options
        .machine_config
        .as_deref()
        .map(machine_member::load)
        .transpose()
        .context("load machine member configuration")?;
    let names = Arc::new(names::NameBindings::load(&options.state, node)?);
    let mut seeds: BTreeSet<PublicKey> = bootstrap.peers.iter().copied().collect();
    seeds.extend(options.peers.iter().copied());
    // A shared bootstrap may list every node, including this one.
    seeds.remove(&node);
    let authority = Arc::new(switchboard::authority::Authority::new(
        &options.state,
        node,
        seeds,
    )?);
    let access = authority.access().clone();
    let admission = Arc::new(Mutex::new(PeerAllowList::closed()));
    access.bind_admission(admission.clone());
    let perf = perf::load()?;
    let runtime_config = perf
        .as_ref()
        .map(|(config, _)| config.runtime_config())
        .unwrap_or_else(cluster::runtime_config);
    let tokio_config = perf
        .as_ref()
        .map(|(config, _)| config.tokio_config())
        .unwrap_or_default();
    let (parts, codec, router) = cluster::runtime_parts_with(runtime_config);
    let runtime = parts.runtime().clone();
    let telemetry = telemetry::NodeTelemetry::new(&options.state, node, &options.name)?;
    telemetry.install_stats_hook(&runtime);
    let (engine, tasks) = make_engine(parts, tokio_config)?;
    let metrics = Arc::clone(engine.metrics());
    let clock = engine.handle();
    // Every ACL update refreshes the shared lifecycle table, including
    // mutations that bypass `Authority` (embedders and fault-injection tests).
    {
        let authority = Arc::clone(&authority);
        let mut changes = authority.access().subscribe();
        tasks.with_label(TaskKind::Node).spawn(async move {
            while changes.changed().await.is_ok() {
                authority.acl_change();
            }
        });
    }
    #[cfg(all(feature = "machine", target_os = "linux"))]
    let machine = machine_config
        .map(|config| machine_member::Running::open(&runtime, &clock, tasks.clone(), config))
        .transpose()
        .context("start configured machine member")?;
    let alpns = vec![
        #[cfg(target_os = "linux")]
        remote_shell::REUSABLE_ALPN.to_vec(),
        iroh_driver::TELEMETRY_ALPN.to_vec(),
        remote_shell::ALPN.to_vec(),
        sshshim::forward::ALPN.to_vec(),
        sshshim::bridge::ALPN.to_vec(),
        sshshim::bridge::INFO_ALPN.to_vec(),
    ];
    #[cfg(feature = "machine")]
    let alpns = {
        let mut alpns = alpns;
        alpns.push(switchboard::machine::wire::ALPN.to_vec());
        alpns
    };
    let mut driver = IrohDriver::with_engine(
        tasks.with_label(TaskKind::Transport),
        clock.clone(),
        IrohDriverConfig {
            secret_key: Some(secret),
            relay_mode: relay
                .clone()
                .map_or(RelayMode::Default, |url| RelayMode::Custom(url.into())),
            bind_port: None,
            node: Default::default(),
            peer_auth: Some(admission),
            additional_alpns: alpns,
        },
    )
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    driver.retain_telemetry_connections();
    let loaded_map = peer_store::load(&options.state, node);
    let peer_view: PeerMapView = Arc::new(RwLock::new(BTreeMap::new()));
    let map_tasks = tasks.with_label(TaskKind::Node);
    let map_notify =
        peer_store::spawn_persistence(&map_tasks, options.state.clone(), node, peer_view.clone());
    let self_record = peer_store::self_record(
        &signing,
        loaded_map.self_revision.saturating_add(1),
        &driver,
        &options.name,
    );
    let resign: distribution::peer_record_actor::PeerMapResign = {
        let signing = signing.clone();
        let relay = driver.home_relay_url().map(|url| url.to_string());
        let name = options.name.clone();
        Arc::new(move |revision| {
            Some(peer_store::record_at(
                &signing,
                revision,
                relay.clone(),
                &name,
            ))
        })
    };
    let (membership, peer_map) = cluster::install(
        &mut driver,
        runtime.clone(),
        codec,
        router,
        options.name.clone(),
        cluster::PeerMapConfig {
            self_record,
            records: loaded_map.records,
            notify: map_notify,
            resign,
            view: peer_view,
        },
    )
    .map_err(|error| anyhow::anyhow!("start distribution actors: {error:?}"))?;
    let driver = Arc::new(driver);
    #[cfg(feature = "machine")]
    let machine_client = Some(
        switchboard::machine::Client::new(driver.endpoint(), clock.clone())
            .map_err(|error| anyhow::anyhow!(error.detail))?,
    );
    #[cfg(feature = "machine")]
    let machine_transport = switchboard::machine::Server::new(
        driver.clone(),
        Arc::clone(&authority),
        clock.clone(),
        tasks.with_label(TaskKind::Transport),
    );
    #[cfg(all(feature = "machine", target_os = "linux"))]
    let machine_transport = if let Some(member) = &machine {
        machine_transport.with_member(member.control())
    } else {
        machine_transport
    };
    let completion = ActorCompletion::new();
    let (effects, effect_requests) = tokio::sync::mpsc::unbounded_channel();
    let owner = runtime
        .spawn(Lifecycle::new(
            clock.clone(),
            runtime.create_sender(),
            effects,
            completion.clone(),
        ))
        .map_err(|error| anyhow::anyhow!("start node lifecycle: {error:?}"))?;
    let observability = observability::Observability::new(
        driver.clone(),
        clock.clone(),
        tasks.with_label(TaskKind::Telemetry),
        access.clone(),
    );
    let (observability_view, observability_pages, script_url) = observability_view::registration();
    #[cfg(feature = "machine")]
    let browser_auth = observability.browser_auth();
    #[cfg(feature = "machine")]
    let machine_controls = dashboard::DashboardPlugin::new(switchboard::machine_control::routes(
        browser_auth.clone(),
        machine_client,
        clock.clone(),
        relay.clone(),
    ));
    #[cfg(feature = "machine")]
    let resources_page = Some({
        let names = Arc::clone(&names);
        let admitted = access.snapshot().admitted();
        switchboard::machine_control::resources_plugin(browser_auth.clone(), move || {
            let mut members: Vec<_> = names
                .pinned()
                .into_iter()
                .map(|(name, node)| (Some(name), node))
                .collect();
            members.extend(admitted.iter().copied().map(|node| (None, node)));
            // Prefer the persisted alias for each ID over its unnamed entry.
            members.sort_by(|a, b| a.1.cmp(&b.1).then(b.0.is_some().cmp(&a.0.is_some())));
            members.dedup_by_key(|member| member.1);
            members.sort_unstable();
            members
        })
    });
    let dashboard_bind = std::net::SocketAddr::new(
        bootstrap.dashboard.bind.ip(),
        options
            .dashboard_port
            .unwrap_or(bootstrap.dashboard.bind.port()),
    );
    let dashboard = DashboardHandle::new(DashboardConfig {
        bind: dashboard_bind.ip(),
        port: dashboard_bind.port(),
        page_script_urls: vec![script_url.to_owned()],
        ..Default::default()
    });
    dashboard.register_view(observability_view);
    let shell_service = Arc::new(remote_shell::Service {
        tasks: tasks.with_label(TaskKind::ShellSession),
        #[cfg(target_os = "linux")]
        runtime: runtime.clone(),
        #[cfg(target_os = "linux")]
        next_lease: std::sync::atomic::AtomicU64::new(0),
        #[cfg(target_os = "linux")]
        host_admin: options.host_admin,
        clock: clock.clone(),
        driver: driver.clone(),
        relay: relay.clone(),
        membership: membership.clone(),
        access: access.clone(),
        authority: Some(Arc::clone(&authority)),
        peer_map: peer_map.clone(),
        name: options.name.clone(),
        shell: options.shell,
        names,
        observability: observability.clone(),
        measurement: measurement::Source::new(runtime.clone(), &engine),
        measurement_lease: measurement::LeaseSlot::default(),
        connections: remote_shell::Connections::default(),
        copy_slots: tokio::sync::Semaphore::new(file_copy::SLOTS),
    });
    let bridge_config = Arc::new(
        sshshim::bridge::from_environment(&options.state).unwrap_or_else(|| {
            sshshim::bridge::PeerConfig::new(options.state.clone(), Vec::new(), None)
        }),
    );
    let bridge_sessions = Arc::new(sshshim::bridge::Sessions::new(
        sshshim::bridge::Limits::default(),
    ));
    {
        let config = Arc::clone(&bridge_config);
        let driver = driver.clone();
        let authority = Arc::clone(&authority);
        let clock = clock.clone();
        let accept_tasks = tasks.with_label(TaskKind::ShellSession);
        let connection_tasks = accept_tasks.clone();
        accept_tasks.spawn(async move {
            let mut ingress = driver.ingress_changed();
            loop {
                for alpn in [sshshim::bridge::ALPN, sshshim::bridge::INFO_ALPN] {
                    for (peer, connection) in driver.drain_accepted_for_alpn(alpn) {
                        let Ok(peer_key) = PublicKey::from_bytes(&peer.0) else {
                            connection.close(1u32.into(), b"invalid peer");
                            continue;
                        };
                        let Some(authorization) = authority.authorize_connection(&peer_key, None)
                        else {
                            connection.close(1u32.into(), b"admission denied");
                            continue;
                        };
                        let conn_slot = authorization.connection_id();
                        authorization.spawn(&connection_tasks, connection.clone());
                        let observation = driver.transport_observer().register(&connection);
                        let config = Arc::clone(&config);
                        let sessions = Arc::clone(&bridge_sessions);
                        let authority = Arc::clone(&authority);
                        let clock = clock.clone();
                        connection_tasks.spawn(async move {
                            let _observation = observation;
                            let info = connection.alpn() == sshshim::bridge::INFO_ALPN;
                            while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                                let result = if info {
                                    sshshim::bridge::serve_probe_stream(
                                        &config, &sessions, &authority, conn_slot, peer_key,
                                        &mut recv, &mut send,
                                    )
                                    .await
                                } else {
                                    sshshim::bridge::serve_stream(
                                        &config,
                                        &sessions,
                                        &authority,
                                        &clock,
                                        sshshim::bridge::Handoff {
                                            conn_slot,
                                            peer: peer_key,
                                        },
                                        &mut recv,
                                        &mut send,
                                    )
                                    .await
                                };
                                match result {
                                    Ok(()) => {
                                        let _ = send.finish();
                                    }
                                    Err(sshshim::bridge::ServeError::Unauthorized) => {
                                        connection.close(1u32.into(), b"admission denied");
                                        break;
                                    }
                                    Err(error) => {
                                        eprintln!("Bridge: {error}");
                                        break;
                                    }
                                }
                            }
                        });
                    }
                }
                if ingress.changed().await.is_err() {
                    break;
                }
            }
        });
    }
    {
        let forwarding = Arc::new(sshshim::forward::Service {
            tasks: tasks.with_label(TaskKind::ShellSession),
            clock: clock.clone(),
            driver: driver.clone(),
            access: access.clone(),
            authority: Some(Arc::clone(&authority)),
            resolver: None,
            relay: relay.clone(),
            limits: sshshim::forward::Limits::default(),
            counters: Arc::new(sshshim::forward::Counters::default()),
        });
        tasks.with_label(TaskKind::ShellSession).spawn(async move {
            if let Err(error) = forwarding.run().await {
                eprintln!("Forwarding: {error:#}");
            }
        });
    }
    let telemetry_tasks = tasks.with_label(TaskKind::Telemetry);
    let telemetry_wake = telemetry.spawn(
        &telemetry_tasks,
        &clock,
        TelemetryPeers {
            driver: driver.clone(),
            dashboard: dashboard.clone(),
            membership,
            access: access.clone(),
            authority: Arc::clone(&authority),
            peer_map: peer_map.clone(),
            relay: relay.clone(),
            observability: observability.clone(),
            metrics: Arc::clone(&metrics),
        },
    );
    let plugins = vec![observability_pages, observability.plugin(dashboard_bind)];
    #[cfg(feature = "machine")]
    let plugins = {
        let mut plugins = plugins;
        plugins.push(machine_controls);
        plugins.extend(resources_page);
        plugins
    };
    let server = dashboard.http_server_with_plugins(plugins);
    let perf_runtime = runtime.clone();
    let terminal = TerminalObservation {
        runtime: runtime.clone(),
        owner,
        result: None,
    };
    #[cfg(all(feature = "machine", target_os = "linux"))]
    let machine_configured = machine.is_some();
    tasks.with_label(TaskKind::Node).spawn(async move {
        let mut terminal = terminal;
        tokio::pin!(server);
        let remote_shells = shell_service.run();
        tokio::pin!(remote_shells);
        #[cfg(feature = "machine")]
        let machine_sessions = Arc::new(machine_transport).run();
        #[cfg(feature = "machine")]
        tokio::pin!(machine_sessions);
        let result = async {
            let address = tokio::select! {
                address = dashboard.wait_until_ready() => address?,
                _ = &mut server => bail!("dashboard stopped during startup"),
            };
            observability.set_dashboard_address(address);
            println!("Version: {}", build_info::VERSION);
            println!(
                "Node: {}\nName: {}\nPeers: {} admitted, {} known\nDashboard: http://{address}/",
                driver.listen_addr(),
                options.name,
                access.snapshot().admitted().len(),
                peer_map.len(),
            );
            #[cfg(all(feature = "machine", target_os = "linux"))]
            {
                let machine_status = if machine_configured {
                    "enabled"
                } else {
                    "unsupported (not configured)"
                };
                println!("Machine backend: {machine_status}");
            }
            #[cfg(unix)]
            match local_control::socket_path() {
                Ok(path) => println!("Control: {}", path.display()),
                Err(error) => println!("Control: unavailable ({error:#})"),
            }
            lifetime.ready()?;
            let node = async {
                tokio::select! {
                    result = lifetime.stopped() => result,
                    result = drive_peers(&driver, &runtime, owner, effect_requests, telemetry_wake, &observability, PeerSource { access: access.clone(), relay: relay.clone() }) => result,
                    result = &mut remote_shells => result.context("shell session service stopped"),
                    _ = &mut server => bail!("dashboard stopped unexpectedly"),
                }
            };
            #[cfg(feature = "machine")]
            let node = async {
                tokio::select! {
                    result = node => result,
                    _ = &mut machine_sessions => bail!("machine transport stopped"),
                }
            };
            node.await
        }.await;
        dashboard.shutdown();
        driver.close().await;
        terminal.result = Some(result.map_err(|error| error.to_string()));
    });
    let _perf = match &perf {
        Some((config, output)) if config.recording => Some(perf::Recorder::start(
            config,
            output,
            perf_runtime,
            clock.clone(),
            Arc::clone(&metrics),
        )?),
        _ => None,
    };
    let result = completion.wait().map_err(anyhow::Error::msg);
    #[cfg(all(feature = "machine", target_os = "linux"))]
    let result = match (
        result,
        machine.map(machine_member::Running::shutdown).transpose(),
    ) {
        (result, Ok(_)) => result,
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(shutdown)) => Err(error.context(format!("{shutdown:#}"))),
    };
    drop(engine);
    result
}
