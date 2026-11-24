//! Application endpoint only: no Switchboard identity, membership, or control socket.

#[path = "matrix/cli.rs"]
mod cli;
#[path = "matrix/proxy.rs"]
mod proxy;

use std::{
    collections::HashSet,
    future::Future,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, SecretKey, endpoint::presets};
use swactor::{
    actor::{ActorInterface, Ctx},
    runtime::{Runtime, RuntimeParts},
};
use swactor_engine::{
    ActorCompletion, ActorTimer, Engine, EngineHandle, TaskSpawner, TokioBackend, TokioConfig,
};
use tokio::{
    io::{self, AsyncReadExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, watch},
};

const ALPN: &[u8] = b"switchboard/matrix/1";
const OPEN: u8 = 1;
const READY: u8 = 1;
#[cfg(not(test))]
const HTTPS: u16 = 443;
const MAX_CONNECTIONS: usize = 32;
const MAX_ALLOWLIST: usize = 64 * 1024;
const SETUP_TIMEOUT: Duration = Duration::from_secs(15);
const RELOAD_INTERVAL: Duration = Duration::from_secs(2);

type Guests = HashSet<PublicKey>;

#[cfg(not(test))]
fn main() -> Result<()> {
    let Some(command) = cli::parse()? else {
        return Ok(());
    };
    if let cli::Command::Identity { key } = command {
        println!("{}", cli::load_key(&key)?.public());
        return Ok(());
    }
    let parts = RuntimeParts::new(Default::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            ..Default::default()
        })?,
    )?;
    let clock = engine.handle();
    let tasks = engine.task_spawner();
    let service_tasks = tasks.clone();
    run_task(tasks, async move {
        tokio::select! {
            result = run(command, runtime, clock, service_tasks) => result,
            signal = tokio::signal::ctrl_c() => signal.context("wait for interrupt"),
        }
    })
}

struct RunningTask(Option<ActorCompletion<Result<()>>>);

impl Drop for RunningTask {
    fn drop(&mut self) {
        if let Some(completion) = self.0.take() {
            let _ = completion.complete(Err(anyhow::anyhow!("Matrix task stopped unexpectedly")));
        }
    }
}

fn run_task(
    tasks: TaskSpawner,
    task: impl Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    let completion = ActorCompletion::new();
    let mut task_completion = RunningTask(Some(completion.clone()));
    tasks.spawn(async move {
        let result = task.await;
        if let Some(completion) = task_completion.0.take() {
            let _ = completion.complete(result);
        }
    });
    completion.wait()
}

#[cfg(not(test))]
async fn run(
    command: cli::Command,
    runtime: Runtime,
    clock: EngineHandle,
    tasks: TaskSpawner,
) -> Result<()> {
    use cli::Command::*;
    match command {
        Identity { .. } => unreachable!("identity handled before engine startup"),
        Serve {
            key,
            allow,
            matrix_ip,
            relay,
        } => {
            let guests = read_guests(&allow).await?;
            let endpoint = bind(
                cli::load_key(&key)?,
                relay.map_or(RelayMode::Default, |url| RelayMode::custom([url])),
                true,
            )
            .await?;
            io_deadline(&clock, SETUP_TIMEOUT, endpoint.online())
                .await
                .context("Matrix relay did not come online")?;
            let address = endpoint.addr();
            let relay = address.relay_urls().next().context("missing relay URL")?;
            println!("Matrix server {} via {relay}", address.id);
            let (_timer, reload) = allowlist_reloads(&runtime, &clock)?;
            serve(
                endpoint,
                SocketAddrV4::new(matrix_ip, HTTPS),
                allow,
                guests,
                reload,
                clock,
                tasks,
            )
            .await
        }
        Connect {
            key,
            server,
            relay,
            authority,
            port,
        } => {
            let endpoint = bind(
                cli::load_key(&key)?,
                RelayMode::custom([relay.clone()]),
                false,
            )
            .await?;
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
            println!(
                "Matrix HTTPS proxy {} for {authority}",
                listener.local_addr()?
            );
            connect(
                endpoint,
                EndpointAddr::new(server).with_relay_url(relay),
                authority,
                listener,
                clock,
                tasks,
            )
            .await
        }
    }
}

fn io_deadline<F: Future>(
    clock: &EngineHandle,
    delay: Duration,
    future: F,
) -> impl Future<Output = io::Result<F::Output>> {
    let timer = clock.timeout(delay, future);
    async move { timer.await.map_err(|_| io::ErrorKind::TimedOut.into()) }
}

struct AllowlistTicker(mpsc::Sender<()>);

impl ActorInterface for AllowlistTicker {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _: &Ctx<'_>, (): ()) {
        let _ = self.0.try_send(());
    }
}

fn allowlist_reloads(
    runtime: &Runtime,
    clock: &EngineHandle,
) -> Result<(ActorTimer, mpsc::Receiver<()>)> {
    let (tick, reload) = mpsc::channel(1);
    let actor = runtime
        .spawn(AllowlistTicker(tick))
        .map_err(|error| anyhow::anyhow!("start allowlist watcher: {error:?}"))?;
    let timer = clock.send_every(RELOAD_INTERVAL, runtime.create_sender(), actor, ());
    Ok((timer, reload))
}

async fn bind(key: SecretKey, relay: RelayMode, server: bool) -> Result<Endpoint> {
    let transport = iroh::endpoint::QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(u32::from(server).into())
        .max_concurrent_uni_streams(0u32.into())
        .build();
    Ok(Endpoint::builder(presets::Minimal)
        .secret_key(key)
        .relay_mode(relay)
        .alpns(if server { vec![ALPN.to_vec()] } else { vec![] })
        .transport_config(transport)
        .bind()
        .await?)
}

async fn read_guests(path: &Path) -> Result<Guests> {
    let read = async {
        ensure!(
            tokio::fs::metadata(path).await?.is_file(),
            "expected a regular file"
        );
        let file = tokio::fs::File::open(path).await?;
        let mut text = String::new();
        file.take((MAX_ALLOWLIST + 1) as u64)
            .read_to_string(&mut text)
            .await?;
        ensure!(
            text.len() <= MAX_ALLOWLIST,
            "allowlist exceeds {MAX_ALLOWLIST} bytes"
        );
        text.lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| line.parse().context("invalid guest endpoint ID"))
            .collect()
    };
    read.await
        .with_context(|| format!("read guest allowlist {}", path.display()))
}

async fn serve(
    endpoint: Endpoint,
    target: SocketAddrV4,
    allow: PathBuf,
    initial_guests: Guests,
    mut reload: mpsc::Receiver<()>,
    clock: EngineHandle,
    tasks: TaskSpawner,
) -> Result<()> {
    let (allowed, _) = watch::channel(initial_guests);
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut unreadable = false;
    loop {
        tokio::select! {
            tick = reload.recv() => {
                tick.context("allowlist watcher stopped")?;
                let guests = match read_guests(&allow).await {
                    Ok(guests) => {
                        unreadable = false;
                        guests
                    }
                    Err(error) => {
                        if !unreadable {
                            eprintln!("{error:#}; denying all Matrix guests");
                            unreadable = true;
                        }
                        Guests::new()
                    }
                };
                allowed.send_if_modified(|previous| {
                    if *previous == guests {
                        return false;
                    }
                    *previous = guests;
                    true
                });
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { return Ok(()) };
                let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                let mut guests = allowed.subscribe();
                let clock = clock.clone();
                tasks.spawn(async move {
                    let _slot = slot;
                    if let Ok(Ok(connection)) =
                        io_deadline(&clock, SETUP_TIMEOUT, async move { incoming.await }).await
                    {
                        let peer = connection.remote_id();
                        if !guests.borrow_and_update().contains(&peer) {
                            connection.close(1u32.into(), b"Matrix access denied");
                            return;
                        }
                        tokio::select! {
                            // Prefer revocation if both branches become ready together.
                            biased;
                            _ = guests.wait_for(|keys| !keys.contains(&peer)) => {
                                connection.close(1u32.into(), b"Matrix access revoked");
                            }
                            _ = serve_stream(&clock, &connection, target) => {}
                        }
                    }
                });
            }
        }
    }
}

async fn serve_stream(
    clock: &EngineHandle,
    connection: &iroh::endpoint::Connection,
    target: SocketAddrV4,
) -> Result<()> {
    let (mut send, recv, mut tcp) = io_deadline(clock, SETUP_TIMEOUT, async {
        let (send, mut recv) = connection.accept_bi().await?;
        ensure!(recv.read_u8().await? == OPEN, "invalid Matrix open message");
        let tcp = TcpStream::connect(target).await?;
        Ok::<_, anyhow::Error>((send, recv, tcp))
    })
    .await??;
    send.write_all(&[READY]).await?;
    let mut stream = io::join(recv, send);
    io::copy_bidirectional(&mut tcp, &mut stream).await?;
    let (_, send) = stream.into_inner();
    io_deadline(clock, SETUP_TIMEOUT, send.stopped()).await??;
    Ok(())
}

async fn connect(
    endpoint: Endpoint,
    server: EndpointAddr,
    authority: String,
    listener: TcpListener,
    clock: EngineHandle,
    tasks: TaskSpawner,
) -> Result<()> {
    let authority: Arc<str> = authority.into();
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (tcp, _) = listener.accept().await?;
        let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let endpoint = endpoint.clone();
        let server = server.clone();
        let authority = Arc::clone(&authority);
        let clock = clock.clone();
        tasks.spawn(async move {
            let _slot = slot;
            if let Ok(tcp) = proxy::request(&clock, tcp, &authority).await
                && let Err(error) = connect_stream(&clock, &endpoint, server, tcp).await
            {
                eprintln!("Matrix tunnel: {error:#}");
            }
        });
    }
}

async fn connect_stream(
    clock: &EngineHandle,
    endpoint: &Endpoint,
    server: EndpointAddr,
    mut tcp: io::BufStream<TcpStream>,
) -> Result<()> {
    let opening = io_deadline(clock, SETUP_TIMEOUT, async {
        let connection = endpoint.connect(server, ALPN).await?;
        let (mut send, mut recv) = connection.open_bi().await?;
        send.write_all(&[OPEN]).await?;
        ensure!(
            recv.read_u8().await? == READY,
            "invalid Matrix ready message"
        );
        Ok::<_, anyhow::Error>((connection, recv, send))
    })
    .await
    .context("connecting to Matrix server timed out")
    .and_then(|result| result);
    let (_connection, recv, send) = match opening {
        Ok(streams) => streams,
        Err(error) => {
            let _ = proxy::unavailable(&mut tcp).await;
            return Err(error);
        }
    };
    proxy::ready(&mut tcp).await?;
    let mut stream = io::join(recv, send);
    io::copy_bidirectional(&mut tcp, &mut stream).await?;
    let (_, send) = stream.into_inner();
    io_deadline(clock, SETUP_TIMEOUT, send.stopped()).await??;
    Ok(())
}

#[cfg(test)]
#[path = "matrix/tests.rs"]
mod tests;
