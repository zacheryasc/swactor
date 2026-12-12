//! Client half of native forwarding (`-L`, `-R`, `-D`, `-W`, config forwards).
//!
//! The shim process never owns the node identity. It binds local listeners,
//! connects the daemon's private forwarding socket, and drives the local mux;
//! the daemon relays each logical stream over the forwarding ALPN.
//!
//! All I/O is driven by one foreground future. The shim has no scheduler
//! capability of its own, so listeners and streams live in `FuturesUnordered`
//! and close when the control stream or the invocation ends.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(not(test))]
use anyhow::Context;
use anyhow::{Result, bail, ensure};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use iroh::PublicKey;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;

use super::bind::{self, BoundListener};
use super::mux::{self, MuxFrame, StreamEvent, StreamReceiver, Streams};
use super::net::{self, NetRead, NetStream, NetWrite};
use super::socks;
use super::wire::{self, Dial, Direction, ErrorCode, Family, ForwardOpen, Listener, MAX_DATA};
#[cfg(not(test))]
use crate::sshshim::HARD_FAILURE_EXIT;
use crate::sshshim::{BindSpec, DialSpec, ForwardSpec, Plan, Target};

type BoxTask = Pin<Box<dyn Future<Output = ()> + Send>>;

pub struct BoundReport {
    #[cfg(not(test))]
    pub open: ForwardOpen,
    pub bound: Option<SocketAddr>,
    pub allocated: bool,
}

pub struct Forwarding {
    session: Arc<LocalSession>,
    run: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    pub reports: Vec<BoundReport>,
}

impl Forwarding {
    /// Drive every listener and accepted stream until the control stream ends.
    /// A clean end is still a failure for a forwarding-only invocation.
    pub async fn wait(&mut self) -> Result<()> {
        let Some(run) = self.run.take() else {
            bail!("forwarding session already stopped");
        };
        run.await;
        bail!("forwarding session closed")
    }

    /// Request an orderly close and drop every local/remote listener at once.
    pub async fn shutdown(&mut self) {
        let _ = self.session.send(MuxFrame::Close).await;
        self.run.take();
    }
}

impl Drop for Forwarding {
    fn drop(&mut self) {
        self.run.take();
    }
}

struct OpenPlan {
    open: ForwardOpen,
    /// Bound in this process for `-L` and `-D`.
    listener: Option<BoundListener>,
    /// Client target for a `-R` accepted stream.
    remote_dial: Option<(Dial, Family)>,
    dynamic: bool,
    requested_zero: bool,
}

struct StdioPlan {
    open: ForwardOpen,
}

struct Prepared {
    target: PublicKey,
    exit_on_failure: bool,
    opens: Vec<OpenPlan>,
    stdio: Option<StdioPlan>,
}

#[derive(Debug)]
enum ControlEvent {
    Ready {
        id: u64,
        bound: Option<SocketAddr>,
    },
    Accept {
        id: u64,
        stream_id: u64,
    },
    Error {
        id: u64,
        stream_id: Option<u64>,
        code: ErrorCode,
    },
    Close,
}

/// One private mux connection. Writes are serialized so frames from concurrent
/// listeners and bridges never interleave on the wire; reads are owned by the
/// foreground event loop.
struct LocalSession {
    write: Mutex<OwnedWriteHalf>,
    read: Mutex<OwnedReadHalf>,
    streams: Arc<Streams>,
    next: AtomicU64,
}

impl LocalSession {
    async fn connect(path: &Path) -> Result<Arc<Self>> {
        let stream = mux::local::connect(path).await?;
        let (read, write) = stream.into_split();
        Ok(Arc::new(Self {
            write: Mutex::new(write),
            read: Mutex::new(read),
            streams: Arc::new(Streams::default()),
            next: AtomicU64::new(1),
        }))
    }

    async fn send(&self, frame: MuxFrame) -> Result<()> {
        let mut write = self.write.lock().await;
        mux::write(&mut *write, &frame)
            .await
            .map_err(|_| anyhow::anyhow!("forwarding relay disconnected"))
    }

    fn next_stream(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed) & !wire::REMOTE_STREAM_BIT
    }

    /// Read local mux frames until a control event is available. Data frames
    /// are dispatched to their per-stream receiver before returning.
    async fn next_event(&self) -> Option<ControlEvent> {
        let mut read = self.read.lock().await;
        loop {
            match mux::read(&mut *read).await {
                Ok(Some(frame)) => match frame {
                    MuxFrame::Ready { id, bound } => {
                        return Some(ControlEvent::Ready { id, bound });
                    }
                    MuxFrame::Accept { id, stream_id } => {
                        return Some(ControlEvent::Accept { id, stream_id });
                    }
                    MuxFrame::Error {
                        id,
                        stream_id,
                        code,
                    } => {
                        return Some(ControlEvent::Error {
                            id,
                            stream_id,
                            code,
                        });
                    }
                    MuxFrame::Data {
                        stream_id, bytes, ..
                    } => {
                        self.streams.dispatch(stream_id, StreamEvent::Data(bytes));
                    }
                    MuxFrame::Fin { stream_id, .. } => {
                        self.streams.dispatch(stream_id, StreamEvent::Fin);
                    }
                    MuxFrame::Reset { stream_id, .. } => {
                        self.streams.dispatch(stream_id, StreamEvent::Reset);
                    }
                    MuxFrame::Close
                    | MuxFrame::Hello { .. }
                    | MuxFrame::Open(_)
                    | MuxFrame::Connect { .. } => {
                        self.streams.reset_all();
                        return Some(ControlEvent::Close);
                    }
                },
                Ok(None) | Err(_) => {
                    self.streams.reset_all();
                    return Some(ControlEvent::Close);
                }
            }
        }
    }
}

/// Build the plan's forwarding work, binding local listeners before any peer
/// success is reported. Failures obey `ExitOnForwardFailure`.
async fn prepare(plan: &Plan) -> Result<Prepared> {
    let target = resolve_target(plan)?;
    let family = bind::family(plan);
    let exit_on_failure = bind::option_flag(plan, "ExitOnForwardFailure");
    let clear = bind::option_flag(plan, "ClearAllForwardings");
    if clear {
        return Ok(Prepared {
            target,
            exit_on_failure,
            opens: Vec::new(),
            stdio: None,
        });
    }
    let host = &plan.host;
    let mut local: Vec<ForwardSpec> = host.local_forwards.clone();
    for spec in &plan.parsed.forwards {
        if !local.contains(spec) && !host.remote_forwards.contains(spec) {
            // Lane A's parsed list has no direction; a bound spec not claimed
            // by the config lane is the local-forward fallback. An unbound
            // spec is `-W` and unambiguous.
            local.push(spec.clone());
        }
    }
    let mut dynamic: Vec<BindSpec> = host.dynamic_forwards.clone();
    for bind in &plan.parsed.dynamic_forwards {
        if !dynamic.contains(bind) {
            dynamic.push(bind.clone());
        }
    }

    let mut opens = Vec::new();
    let mut stdio = None;
    let mut next_id = 1u64;
    for spec in &local {
        let Some(bind) = &spec.bind else {
            let dial = dial_of(&spec.dial)?;
            let open = ForwardOpen {
                id: next_id,
                direction: Direction::Stdio,
                listener: Listener::None,
                dial,
                family,
            };
            open.validate()?;
            next_id += 1;
            ensure!(
                stdio.is_none(),
                "only one stdio forwarding target is supported"
            );
            stdio = Some(StdioPlan { open });
            continue;
        };
        let dial = dial_of(&spec.dial)?;
        ensure!(
            !matches!(dial, Dial::Socks5),
            "dynamic forwarding needs a SOCKS listener"
        );
        let listener = match bind::bind(&bind_of(bind), family).await {
            Ok(listener) => listener,
            Err(error) if exit_on_failure => return Err(error),
            Err(error) => {
                eprintln!("ssh: {error:#}");
                continue;
            }
        };
        let requested_zero = bound_port(bind) == Some(0);
        opens.push(OpenPlan {
            open: ForwardOpen {
                id: next_id,
                direction: Direction::Local,
                listener: Listener::None,
                dial,
                family,
            },
            listener: Some(listener),
            remote_dial: None,
            dynamic: false,
            requested_zero,
        });
        next_id += 1;
    }
    for bind in &dynamic {
        let listener = match bind::bind(&bind_of(bind), family).await {
            Ok(listener) => listener,
            Err(error) if exit_on_failure => return Err(error),
            Err(error) => {
                eprintln!("ssh: {error:#}");
                continue;
            }
        };
        opens.push(OpenPlan {
            open: ForwardOpen {
                id: next_id,
                direction: Direction::Local,
                listener: Listener::None,
                dial: Dial::Socks5,
                family,
            },
            listener: Some(listener),
            remote_dial: None,
            dynamic: true,
            requested_zero: bound_port(bind) == Some(0),
        });
        next_id += 1;
    }
    for spec in &host.remote_forwards {
        let Some(bind) = &spec.bind else {
            bail!("a remote forward needs a peer listener");
        };
        let dial = dial_of(&spec.dial)?;
        let listener = bind_of(bind);
        listener.validate()?;
        let open = ForwardOpen {
            id: next_id,
            direction: Direction::Remote,
            listener,
            dial,
            family,
        };
        open.validate()?;
        opens.push(OpenPlan {
            requested_zero: bound_port(bind) == Some(0),
            open,
            listener: None,
            remote_dial: Some((dial_of(&spec.dial)?, family)),
            dynamic: false,
        });
        next_id += 1;
    }
    Ok(Prepared {
        target,
        exit_on_failure,
        opens,
        stdio,
    })
}

fn resolve_target(plan: &Plan) -> Result<PublicKey> {
    match &plan.target {
        Some(Target::Key(key)) => Ok(*key),
        Some(Target::Name(name)) => {
            if let Ok(key) = name.parse::<PublicKey>() {
                return Ok(key);
            }
            resolve_name(name)
        }
        None => bail!("native forwarding has no resolved destination"),
    }
}

#[cfg(not(test))]
fn resolve_name(name: &str) -> Result<PublicKey> {
    let path = crate::default_state()?.join("names.json");
    let bytes =
        std::fs::read(&path).with_context(|| format!("read node names {}", path.display()))?;
    let document: serde_json::Value = serde_json::from_slice(&bytes)?;
    let key = document
        .get("names")
        .and_then(|names| names.get(name))
        .and_then(|value| value.as_str())
        .with_context(|| format!("no pinned node named {name:?}"))?;
    key.parse().context("pinned node key")
}

#[cfg(test)]
fn resolve_name(name: &str) -> Result<PublicKey> {
    bail!("no pinned node named {name:?}")
}

fn bound_port(bind: &BindSpec) -> Option<u16> {
    match bind {
        BindSpec::Tcp { port, .. } => Some(*port),
        BindSpec::Unix(_) => None,
    }
}

fn bind_of(bind: &BindSpec) -> Listener {
    match bind {
        BindSpec::Tcp { host, port } => Listener::Tcp {
            host: host.clone(),
            port: *port,
        },
        BindSpec::Unix(path) => Listener::Unix(path.clone()),
    }
}

fn dial_of(dial: &DialSpec) -> Result<Dial> {
    Ok(match dial {
        DialSpec::Tcp { host, port } => Dial::Tcp {
            host: host.clone(),
            port: *port,
        },
        DialSpec::Unix(path) => Dial::Unix(path.clone()),
    })
}

async fn start_opens(
    target: PublicKey,
    exit_on_failure: bool,
    opens: Vec<OpenPlan>,
    path: &Path,
) -> Result<Option<Forwarding>> {
    if opens.is_empty() {
        return Ok(None);
    }
    let session = LocalSession::connect(path).await?;
    session
        .send(MuxFrame::Hello {
            target: target.to_string(),
        })
        .await?;
    for op in &opens {
        session.send(MuxFrame::Open(op.open.clone())).await?;
    }
    let remotes: HashMap<u64, (Dial, Family)> = opens
        .iter()
        .filter_map(|op| op.remote_dial.clone().map(|dial| (op.open.id, dial)))
        .collect();
    let mut pending: BTreeSet<u64> = opens.iter().map(|op| op.open.id).collect();
    let mut ready: HashMap<u64, Option<SocketAddr>> = HashMap::new();
    let mut failed = BTreeSet::new();
    while !pending.is_empty() {
        match session.next_event().await {
            Some(ControlEvent::Ready { id, bound }) => {
                pending.remove(&id);
                ready.insert(id, bound);
            }
            Some(ControlEvent::Error {
                id,
                stream_id: None,
                ..
            }) => {
                pending.remove(&id);
                failed.insert(id);
            }
            Some(ControlEvent::Error { .. }) => {}
            Some(ControlEvent::Accept { .. }) => {}
            Some(ControlEvent::Close) | None => {
                bail!("forwarding session closed during setup");
            }
        }
    }
    if exit_on_failure && !failed.is_empty() {
        bail!("a requested forwarding could not be established");
    }
    let mut reports = Vec::new();
    for op in &opens {
        if failed.contains(&op.open.id) {
            continue;
        }
        let bound = match (&op.listener, op.open.direction) {
            (Some(listener), _) => listener.address(),
            (None, Direction::Remote) => ready.get(&op.open.id).copied().flatten(),
            (None, _) => None,
        };
        let allocated = op.requested_zero && bound.is_some_and(|address| address.port() != 0);
        reports.push(BoundReport {
            #[cfg(not(test))]
            open: op.open.clone(),
            bound,
            allocated,
        });
    }
    if reports.is_empty() {
        let _ = session.send(MuxFrame::Close).await;
        return Ok(None);
    }
    let mut listeners = Vec::new();
    for mut op in opens {
        if failed.contains(&op.open.id) {
            continue;
        }
        if let Some(listener) = op.listener.take() {
            listeners.push((op.open.id, listener, op.dynamic));
        }
    }
    let run_session = session.clone();
    let remotes = Arc::new(remotes);
    let run = Box::pin(async move {
        let mut tasks: FuturesUnordered<BoxTask> = FuturesUnordered::new();
        for (open_id, listener, dynamic) in listeners {
            let session = run_session.clone();
            tasks.push(Box::pin(async move {
                listener_task(session, open_id, listener, dynamic).await;
            }));
        }
        loop {
            tokio::select! {
                event = run_session.next_event() => {
                    match event {
                        Some(ControlEvent::Accept { id, stream_id }) => {
                            let Some((dial, family)) = remotes.get(&id).cloned() else {
                                let _ = run_session
                                    .send(MuxFrame::Reset { id, stream_id })
                                    .await;
                                continue;
                            };
                            let session = run_session.clone();
                            tasks.push(Box::pin(async move {
                                if let Err(error) =
                                    remote_stream(session, id, stream_id, dial, family).await
                                {
                                    eprintln!("Forwarding accepted stream: {error:#}");
                                }
                            }));
                        }
                        Some(ControlEvent::Close) | None => break,
                        Some(_) => {}
                    }
                }
                _ = tasks.next(), if !tasks.is_empty() => {}
            }
        }
    });
    Ok(Some(Forwarding {
        session,
        run: Some(run),
        reports,
    }))
}

async fn remote_stream(
    session: Arc<LocalSession>,
    id: u64,
    stream_id: u64,
    dial: Dial,
    family: Family,
) -> Result<()> {
    let target = match net::dial(&dial, family).await {
        Ok(target) => target,
        Err(error) => {
            let _ = session.send(MuxFrame::Reset { id, stream_id }).await;
            return Err(error);
        }
    };
    let events = session.streams.register(stream_id);
    if session
        .send(MuxFrame::Connect {
            id,
            stream_id,
            dial: None,
        })
        .await
        .is_err()
    {
        session.streams.remove(stream_id);
        return Ok(());
    }
    let (read, write) = target.split();
    bridge(&session, read, write, id, stream_id, events).await
}

async fn listener_task(
    session: Arc<LocalSession>,
    open_id: u64,
    listener: BoundListener,
    dynamic: bool,
) {
    let mut connections: FuturesUnordered<BoxTask> = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok(accepted) = accepted else { break };
                let session = session.clone();
                connections.push(Box::pin(async move {
                    if dynamic {
                        socks_connection(session, open_id, accepted).await;
                    } else {
                        plain_connection(session, open_id, accepted).await;
                    }
                }));
            }
            _ = connections.next(), if !connections.is_empty() => {}
        }
    }
}

async fn plain_connection(
    session: Arc<LocalSession>,
    open_id: u64,
    accepted: super::bind::Accepted,
) {
    let stream = NetStream::from_accepted(accepted);
    let (read, write) = stream.split();
    let stream_id = session.next_stream();
    let events = session.streams.register(stream_id);
    if session
        .send(MuxFrame::Connect {
            id: open_id,
            stream_id,
            dial: None,
        })
        .await
        .is_err()
    {
        session.streams.remove(stream_id);
        return;
    }
    let _ = bridge(&session, read, write, open_id, stream_id, events).await;
}

async fn socks_connection(
    session: Arc<LocalSession>,
    open_id: u64,
    accepted: super::bind::Accepted,
) {
    let stream = NetStream::from_accepted(accepted);
    let (mut read, mut write) = stream.split();
    let dial = match socks::negotiate(&mut read, &mut write).await {
        Ok(Some(dial)) => dial,
        Ok(None) | Err(_) => return,
    };
    let stream_id = session.next_stream();
    let events = session.streams.register(stream_id);
    if session
        .send(MuxFrame::Connect {
            id: open_id,
            stream_id,
            dial: Some(dial),
        })
        .await
        .is_err()
    {
        session.streams.remove(stream_id);
        return;
    }
    if socks::success(&mut write).await.is_err() {
        session.streams.remove(stream_id);
        let _ = session
            .send(MuxFrame::Reset {
                id: open_id,
                stream_id,
            })
            .await;
        return;
    }
    let _ = bridge(&session, read, write, open_id, stream_id, events).await;
}

async fn bridge(
    session: &LocalSession,
    mut read: NetRead,
    mut write: NetWrite,
    open_id: u64,
    stream_id: u64,
    mut events: StreamReceiver,
) -> Result<()> {
    let to_mux = async {
        let mut buffer = vec![0; MAX_DATA];
        loop {
            let count = read.read(&mut buffer).await?;
            if count == 0 {
                session
                    .send(MuxFrame::Fin {
                        id: open_id,
                        stream_id,
                    })
                    .await?;
                return Ok::<(), anyhow::Error>(());
            }
            session
                .send(MuxFrame::Data {
                    id: open_id,
                    stream_id,
                    bytes: buffer[..count].to_vec(),
                })
                .await?;
        }
    };
    let from_mux = async {
        while let Some(event) = events.recv().await {
            match event {
                StreamEvent::Data(bytes) => write.write_all(&bytes).await?,
                StreamEvent::Fin => {
                    write.shutdown().await?;
                    return Ok::<(), anyhow::Error>(());
                }
                StreamEvent::Reset => bail!("forwarded stream reset"),
            }
        }
        bail!("forwarded stream closed")
    };
    tokio::pin!(to_mux, from_mux);
    let mut to_done = false;
    let mut from_done = false;
    while !(to_done && from_done) {
        tokio::select! {
            result = &mut to_mux, if !to_done => {
                if let Err(error) = result {
                    let _ = session.send(MuxFrame::Reset { id: open_id, stream_id }).await;
                    return Err(error);
                }
                to_done = true;
            }
            result = &mut from_mux, if !from_done => {
                result?;
                from_done = true;
            }
        }
    }
    Ok(())
}

async fn stdio_forward<R, W>(
    plan: &StdioPlan,
    target: PublicKey,
    path: &Path,
    input: &mut R,
    output: &mut W,
) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let session = LocalSession::connect(path).await?;
    session
        .send(MuxFrame::Hello {
            target: target.to_string(),
        })
        .await?;
    session.send(MuxFrame::Open(plan.open.clone())).await?;
    loop {
        match session.next_event().await {
            Some(ControlEvent::Ready { id, .. }) if id == plan.open.id => break,
            Some(ControlEvent::Error { id, code, .. }) if id == plan.open.id => {
                bail!("stdio forwarding failed ({code:?})")
            }
            Some(ControlEvent::Close) | None => bail!("forwarding session closed during setup"),
            Some(_) => {}
        }
    }
    let stream_id = 1u64;
    let mut events = session.streams.register(stream_id);
    let to_peer = async {
        let mut buffer = vec![0; MAX_DATA];
        loop {
            let count = input.read(&mut buffer).await?;
            if count == 0 {
                session
                    .send(MuxFrame::Fin {
                        id: plan.open.id,
                        stream_id,
                    })
                    .await?;
                return Ok::<(), anyhow::Error>(());
            }
            session
                .send(MuxFrame::Data {
                    id: plan.open.id,
                    stream_id,
                    bytes: buffer[..count].to_vec(),
                })
                .await?;
        }
    };
    let from_peer = async {
        while let Some(event) = events.recv().await {
            match event {
                StreamEvent::Data(bytes) => output.write_all(&bytes).await?,
                StreamEvent::Fin => {
                    output.flush().await?;
                    return Ok::<(), anyhow::Error>(());
                }
                StreamEvent::Reset => bail!("stdio forwarding reset"),
            }
        }
        bail!("stdio forwarding closed")
    };
    tokio::pin!(to_peer, from_peer);
    let mut to_done = false;
    let mut from_done = false;
    while !(to_done && from_done) {
        tokio::select! {
            event = session.next_event(), if !from_done => {
                match event {
                    Some(ControlEvent::Close) | None => bail!("forwarding session closed"),
                    Some(ControlEvent::Error { id, code, .. }) if id == plan.open.id => {
                        bail!("stdio forwarding failed ({code:?})")
                    }
                    _ => {}
                }
            }
            result = &mut from_peer, if !from_done => {
                result?;
                from_done = true;
            }
            result = &mut to_peer, if !to_done => {
                if let Err(error) = result {
                    let _ = session
                        .send(MuxFrame::Reset {
                            id: plan.open.id,
                            stream_id,
                        })
                        .await;
                    return Err(error);
                }
                to_done = true;
            }
        }
    }
    Ok(())
}

/// Start listener/remote forwards for a native session or a forwarding-only
/// invocation. Stdio targets are rejected here: they need stdin/stdout.
pub async fn start_forwards(plan: &Plan, path: &Path) -> Result<Option<Forwarding>> {
    let Prepared {
        target,
        exit_on_failure,
        opens,
        stdio,
        ..
    } = prepare(plan).await?;
    ensure!(
        stdio.is_none(),
        "stdio forwarding cannot be attached without its input and output"
    );
    start_opens(target, exit_on_failure, opens, path).await
}

/// Attach the forwarding half to a native shell using the daemon's default
/// rendezvous. The returned handle owns every local listener and peer forward;
/// dropping it tears them down. Poll [`Forwarding::wait`] beside the shell or
/// call [`Forwarding::shutdown`] for an ordered close.
#[cfg(not(test))]
pub async fn attach(plan: &Plan) -> Result<Option<Forwarding>> {
    #[cfg(all(unix, not(test)))]
    {
        let path = mux::default_path()?;
        start_forwards(plan, &path).await
    }
    #[cfg(all(unix, test))]
    {
        let path = mux::test_path(&std::env::temp_dir());
        start_forwards(plan, &path).await
    }
    #[cfg(not(unix))]
    {
        let _ = plan;
        bail!("native forwarding requires a Unix local control channel")
    }
}

#[cfg(not(test))]
pub(crate) async fn run_at(plan: &Plan, path: &Path) -> Result<i32> {
    let Prepared {
        target,
        exit_on_failure,
        opens,
        stdio,
        ..
    } = prepare(plan).await?;
    let mut forwarding = start_opens(target, exit_on_failure, opens, path).await?;
    print_allocations(forwarding.as_ref());
    // Every requested forward has reported bound and a forwarding-only
    // invocation has no shell `Ready` of its own. The parent already exited
    // after this report; the child owns the mux and listeners.
    crate::sshshim::detach::report_ready();
    if let Some(stdio) = stdio {
        let mut input = tokio::io::stdin();
        let mut output = tokio::io::stdout();
        let result = if let Some(forwarding) = &mut forwarding {
            tokio::select! {
                result = stdio_forward(&stdio, target, path, &mut input, &mut output) => result,
                _ = forwarding.wait() => Err(anyhow::anyhow!("forwarding session closed")),
            }
        } else {
            stdio_forward(&stdio, target, path, &mut input, &mut output).await
        };
        if let Some(forwarding) = &mut forwarding {
            forwarding.shutdown().await;
        }
        return match result {
            Ok(()) => Ok(0),
            Err(error) => {
                eprintln!("ssh: {error:#}");
                Ok(HARD_FAILURE_EXIT)
            }
        };
    }
    let Some(mut forwarding) = forwarding else {
        return Ok(0);
    };
    let result = tokio::select! {
        result = forwarding.wait() => Some(result),
        _ = tokio::signal::ctrl_c() => None,
    };
    forwarding.shutdown().await;
    match result {
        None => Ok(130),
        Some(Ok(())) => Ok(0),
        Some(Err(error)) => {
            eprintln!("ssh: {error:#}");
            Ok(HARD_FAILURE_EXIT)
        }
    }
}

#[cfg(not(test))]
fn print_allocations(forwarding: Option<&Forwarding>) {
    let Some(forwarding) = forwarding else {
        return;
    };
    for report in &forwarding.reports {
        if !report.allocated {
            continue;
        }
        if let Some(address) = report.bound {
            let kind = match report.open.direction {
                Direction::Remote => "remote",
                Direction::Local if matches!(report.open.dial, Dial::Socks5) => "dynamic",
                _ => "local",
            };
            eprintln!(
                "Allocated port {} for {kind} forward to {}",
                address.port(),
                report.open.dial.label()
            );
        }
    }
}

#[cfg(not(test))]
pub async fn run_plan(plan: &Plan) -> Result<i32> {
    #[cfg(not(test))]
    let path = mux::default_path()?;
    #[cfg(test)]
    let path = std::env::temp_dir().join(format!(
        "switchboard-forward-run-{}.sock",
        std::process::id()
    ));
    run_at(plan, &path).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sshshim::{EffectiveHost, ParsedInvocation, Role, Tier};

    #[test]
    fn wire_direction_and_family_are_stable() {
        assert_eq!(Direction::Local as u8, 0);
        assert_eq!(Family::V6 as u8, 2);
    }

    fn plan_with(
        local: Vec<ForwardSpec>,
        dynamic: Vec<BindSpec>,
        remote: Vec<ForwardSpec>,
    ) -> Plan {
        let mut host = EffectiveHost::empty("peer");
        host.local_forwards = local;
        host.dynamic_forwards = dynamic;
        host.remote_forwards = remote;
        Plan {
            role: Role::Ssh,
            tier: Tier::Native,
            argv: Vec::new(),
            target: Some(Target::Key(
                iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
            )),
            host,
            required: BTreeSet::new(),
            parsed: ParsedInvocation::empty(Role::Ssh, Vec::new()),
            explain: Vec::new(),
        }
    }

    fn local_spec(dial: DialSpec) -> ForwardSpec {
        ForwardSpec {
            bind: Some(BindSpec::Tcp {
                host: Some("127.0.0.1".to_owned()),
                port: 0,
            }),
            dial,
        }
    }

    #[cfg(unix)]
    fn private_dir(tag: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt as _;
        let directory =
            std::env::temp_dir().join(format!("switchboard-forward-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir(&directory).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = mux::test_path(&directory);
        (directory, path)
    }

    #[cfg(unix)]
    async fn open_local_forward(path: &Path) -> (Plan, Forwarding, tokio::net::UnixStream, u64) {
        let listener = mux::local::Listener::bind(path).unwrap();
        let plan = plan_with(
            vec![local_spec(DialSpec::Tcp {
                host: "127.0.0.1".to_owned(),
                port: 9,
            })],
            Vec::new(),
            Vec::new(),
        );
        let daemon = async {
            let mut local = listener.accept().await.unwrap();
            let hello = mux::read(&mut local).await.unwrap().unwrap();
            assert!(matches!(hello, MuxFrame::Hello { .. }));
            let open = mux::read(&mut local).await.unwrap().unwrap();
            let MuxFrame::Open(open) = open else {
                panic!("expected an open frame")
            };
            assert_eq!(open.direction, Direction::Local);
            mux::write(
                &mut local,
                &MuxFrame::Ready {
                    id: open.id,
                    bound: None,
                },
            )
            .await
            .unwrap();
            (local, open.id)
        };
        let (started, (local, id)) = tokio::join!(start_forwards(&plan, path), daemon);
        (plan, started.unwrap().unwrap(), local, id)
    }

    #[cfg(unix)]
    async fn ping_pong(
        app: &mut tokio::net::TcpStream,
        local: &mut tokio::net::UnixStream,
        id: u64,
    ) -> u64 {
        let MuxFrame::Connect { stream_id, .. } = mux::read(local).await.unwrap().unwrap() else {
            panic!("expected a connect frame")
        };
        app.write_all(b"ping").await.unwrap();
        let mut request = Vec::new();
        while request.len() < 4 {
            let MuxFrame::Data {
                id: open,
                stream_id: stream,
                bytes,
            } = mux::read(local).await.unwrap().unwrap()
            else {
                panic!("expected a data frame")
            };
            assert_eq!((open, stream), (id, stream_id));
            request.extend_from_slice(&bytes);
        }
        assert_eq!(request, b"ping");
        mux::write(
            local,
            &MuxFrame::Data {
                id,
                stream_id,
                bytes: b"pong".to_vec(),
            },
        )
        .await
        .unwrap();
        let mut reply = [0; 4];
        app.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"pong");
        stream_id
    }

    #[cfg(unix)]
    #[test]
    fn attached_forward_moves_bytes_until_shell_exit() {
        engine_test!({
            let (directory, path) = private_dir("attached");
            let (plan, forwarding, mut local, id) = open_local_forward(&path).await;
            let bound = forwarding.reports[0].bound.unwrap();
            let mut app = tokio::net::TcpStream::connect(bound).await.unwrap();

            // Keep the shell pending until the round trip finishes, leaving
            // the TCP connection open when the shell exits.
            let shell = async {
                ping_pong(&mut app, &mut local, id).await;
                Ok(37)
            };
            let status = crate::sshshim::native::run_attached(&plan, forwarding, shell)
                .await
                .unwrap();
            assert_eq!(status, 37);
            assert_eq!(mux::read(&mut local).await.unwrap(), Some(MuxFrame::Close));
            assert_eq!(app.read(&mut [0]).await.unwrap(), 0);
            assert!(tokio::net::TcpStream::connect(bound).await.is_err());
            let _ = std::fs::remove_dir_all(&directory);
        });
    }

    #[cfg(unix)]
    #[test]
    fn local_forward_moves_bytes_and_reports_port_zero() {
        engine_test!({
            let (directory, path) = private_dir("client");
            let (_, mut forwarding, mut local, id) = open_local_forward(&path).await;
            let bound = forwarding.reports[0].bound.expect("TCP bound address");
            assert_ne!(bound.port(), 0);

            let app = async {
                let mut app = tokio::net::TcpStream::connect(bound).await.unwrap();
                let stream_id = ping_pong(&mut app, &mut local, id).await;
                mux::write(&mut local, &MuxFrame::Fin { id, stream_id })
                    .await
                    .unwrap();
                let mut rest = Vec::new();
                app.read_to_end(&mut rest).await.unwrap();
                assert!(rest.is_empty());
                mux::write(&mut local, &MuxFrame::Close).await.unwrap();
            };
            let (closed, ()) = tokio::join!(forwarding.wait(), app);
            assert!(closed.is_err());
            drop(forwarding);
            let _ = std::fs::remove_dir_all(&directory);
        });
    }

    #[cfg(unix)]
    #[test]
    fn socks_connect_dials_the_per_stream_target() {
        engine_test!({
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let (directory, path) = private_dir("socks");
            let listener = mux::local::Listener::bind(&path).unwrap();
            let plan = plan_with(
                Vec::new(),
                vec![BindSpec::Tcp {
                    host: Some("127.0.0.1".to_owned()),
                    port: 0,
                }],
                Vec::new(),
            );
            let daemon = async {
                let mut local = listener.accept().await.unwrap();
                let _ = mux::read(&mut local).await.unwrap().unwrap();
                let open = mux::read(&mut local).await.unwrap().unwrap();
                let MuxFrame::Open(open) = open else {
                    panic!("expected an open frame")
                };
                assert_eq!(open.dial, Dial::Socks5);
                mux::write(
                    &mut local,
                    &MuxFrame::Ready {
                        id: open.id,
                        bound: None,
                    },
                )
                .await
                .unwrap();
                (local, open.id)
            };
            let (started, (mut local, id)) = tokio::join!(start_forwards(&plan, &path), daemon);
            let mut forwarding = started.unwrap().unwrap();
            let bound = forwarding.reports[0].bound.expect("TCP bound address");

            let app = async {
                let mut app = tokio::net::TcpStream::connect(bound).await.unwrap();
                app.write_all(&[5, 1, 0]).await.unwrap();
                let mut hello = [0; 2];
                app.read_exact(&mut hello).await.unwrap();
                assert_eq!(hello, [5, 0]);
                app.write_all(&[5, 1, 0, 1, 127, 0, 0, 1, 0, 80])
                    .await
                    .unwrap();
                let mut reply = [0; 10];
                app.read_exact(&mut reply).await.unwrap();
                assert_eq!(reply, [5, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
                let connect = mux::read(&mut local).await.unwrap().unwrap();
                let MuxFrame::Connect {
                    stream_id,
                    dial: Some(Dial::Tcp { host, port }),
                    ..
                } = connect
                else {
                    panic!("expected a dynamic connect")
                };
                assert_eq!((host.as_str(), port), ("127.0.0.1", 80));
                mux::write(
                    &mut local,
                    &MuxFrame::Data {
                        id,
                        stream_id,
                        bytes: b"pong".to_vec(),
                    },
                )
                .await
                .unwrap();
                let mut pong = [0; 4];
                app.read_exact(&mut pong).await.unwrap();
                assert_eq!(&pong, b"pong");
                app.write_all(b"ping").await.unwrap();
                let ping = match mux::read(&mut local).await.unwrap().unwrap() {
                    MuxFrame::Data { bytes, .. } => bytes,
                    other => panic!("unexpected frame {other:?}"),
                };
                assert_eq!(ping, b"ping");
                mux::write(&mut local, &MuxFrame::Fin { id, stream_id })
                    .await
                    .unwrap();
                let mut rest = Vec::new();
                app.read_to_end(&mut rest).await.unwrap();
                assert!(rest.is_empty());
                app.shutdown().await.unwrap();
                loop {
                    match mux::read(&mut local).await.unwrap().unwrap() {
                        MuxFrame::Fin { .. } => break,
                        MuxFrame::Data { .. } => {}
                        other => panic!("unexpected frame {other:?}"),
                    }
                }
                mux::write(&mut local, &MuxFrame::Close).await.unwrap();
            };
            let (closed, ()) = tokio::join!(forwarding.wait(), app);
            assert!(closed.is_err());
            drop(forwarding);
            let _ = std::fs::remove_dir_all(&directory);
        });
    }

    #[cfg(unix)]
    #[test]
    fn stdio_forward_is_byte_exact_in_both_directions() {
        engine_test!({
            use tokio::io::AsyncReadExt;

            let (directory, path) = private_dir("stdio");
            let listener = mux::local::Listener::bind(&path).unwrap();
            let open = ForwardOpen {
                id: 1,
                direction: Direction::Stdio,
                listener: Listener::None,
                dial: Dial::Tcp {
                    host: "127.0.0.1".to_owned(),
                    port: 9,
                },
                family: Family::Any,
            };
            let stdio = StdioPlan { open: open.clone() };
            let target = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
            let (mut input_writer, mut input_reader) = tokio::io::duplex(64);
            let (mut output_writer, mut output_reader) = tokio::io::duplex(64);

            let daemon = async {
                let mut local = listener.accept().await.unwrap();
                let hello = mux::read(&mut local).await.unwrap().unwrap();
                assert!(matches!(hello, MuxFrame::Hello { .. }));
                assert_eq!(
                    mux::read(&mut local).await.unwrap().unwrap(),
                    MuxFrame::Open(open.clone())
                );
                mux::write(
                    &mut local,
                    &MuxFrame::Ready {
                        id: open.id,
                        bound: None,
                    },
                )
                .await
                .unwrap();
                mux::write(
                    &mut local,
                    &MuxFrame::Data {
                        id: open.id,
                        stream_id: 1,
                        bytes: b"world".to_vec(),
                    },
                )
                .await
                .unwrap();
                mux::write(
                    &mut local,
                    &MuxFrame::Fin {
                        id: open.id,
                        stream_id: 1,
                    },
                )
                .await
                .unwrap();
                input_writer.write_all(b"hello").await.unwrap();
                input_writer.shutdown().await.unwrap();
                let data = match mux::read(&mut local).await.unwrap().unwrap() {
                    MuxFrame::Data { bytes, .. } => bytes,
                    other => panic!("unexpected frame {other:?}"),
                };
                assert_eq!(data, b"hello");
                loop {
                    match mux::read(&mut local).await.unwrap().unwrap() {
                        MuxFrame::Fin { .. } => break,
                        MuxFrame::Data { .. } => {}
                        other => panic!("unexpected frame {other:?}"),
                    }
                }
                let mut received = [0; 5];
                output_reader.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, b"world");
                let _ = mux::write(&mut local, &MuxFrame::Close).await;
            };
            let (result, ()) = tokio::join!(
                stdio_forward(&stdio, target, &path, &mut input_reader, &mut output_writer,),
                daemon
            );
            result.unwrap();
            let _ = std::fs::remove_dir_all(&directory);
        });
    }

    #[cfg(unix)]
    #[test]
    fn remote_forward_dials_the_accepted_target() {
        engine_test!({
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let (directory, path) = private_dir("remote");
            let listener = mux::local::Listener::bind(&path).unwrap();
            let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let target_port = target.local_addr().unwrap().port();
            let plan = plan_with(
                Vec::new(),
                Vec::new(),
                vec![ForwardSpec {
                    bind: Some(BindSpec::Tcp {
                        host: Some("127.0.0.1".to_owned()),
                        port: 0,
                    }),
                    dial: DialSpec::Tcp {
                        host: "127.0.0.1".to_owned(),
                        port: target_port,
                    },
                }],
            );
            let daemon = async {
                let mut local = listener.accept().await.unwrap();
                let _ = mux::read(&mut local).await.unwrap().unwrap();
                let open = mux::read(&mut local).await.unwrap().unwrap();
                let MuxFrame::Open(open) = open else {
                    panic!("expected an open frame")
                };
                assert_eq!(open.direction, Direction::Remote);
                let bound: SocketAddr = "127.0.0.1:50000".parse().unwrap();
                mux::write(
                    &mut local,
                    &MuxFrame::Ready {
                        id: open.id,
                        bound: Some(bound),
                    },
                )
                .await
                .unwrap();
                (local, open.id)
            };
            let (started, (mut local, id)) = tokio::join!(start_forwards(&plan, &path), daemon);
            let mut forwarding = started.unwrap().unwrap();
            assert_eq!(
                forwarding.reports[0].bound,
                Some("127.0.0.1:50000".parse().unwrap())
            );
            assert!(forwarding.reports[0].allocated);

            let stream_id = wire::REMOTE_STREAM_BIT | 7;
            let daemon = async {
                mux::write(&mut local, &MuxFrame::Accept { id, stream_id })
                    .await
                    .unwrap();
                let connect = mux::read(&mut local).await.unwrap().unwrap();
                let MuxFrame::Connect {
                    id: got_id,
                    stream_id: got_stream,
                    dial: None,
                } = connect
                else {
                    panic!("expected a remote connect")
                };
                assert_eq!((got_id, got_stream), (id, stream_id));
                mux::write(
                    &mut local,
                    &MuxFrame::Data {
                        id,
                        stream_id,
                        bytes: b"remote".to_vec(),
                    },
                )
                .await
                .unwrap();
                let echoed = match mux::read(&mut local).await.unwrap().unwrap() {
                    MuxFrame::Data { bytes, .. } => bytes,
                    other => panic!("unexpected frame {other:?}"),
                };
                assert_eq!(echoed, b"remote");
                mux::write(&mut local, &MuxFrame::Fin { id, stream_id })
                    .await
                    .unwrap();
                loop {
                    match mux::read(&mut local).await.unwrap().unwrap() {
                        MuxFrame::Fin { .. } => break,
                        MuxFrame::Data { .. } => {}
                        other => panic!("unexpected frame {other:?}"),
                    }
                }
                mux::write(&mut local, &MuxFrame::Close).await.unwrap();
            };
            let target = async {
                let (mut stream, _) = target.accept().await.unwrap();
                let mut bytes = [0; 6];
                stream.read_exact(&mut bytes).await.unwrap();
                assert_eq!(&bytes, b"remote");
                stream.write_all(&bytes).await.unwrap();
                let mut rest = Vec::new();
                stream.read_to_end(&mut rest).await.unwrap();
                assert!(rest.is_empty());
            };
            let (closed, (), ()) = tokio::join!(forwarding.wait(), daemon, target);
            assert!(closed.is_err());
            drop(forwarding);
            let _ = std::fs::remove_dir_all(&directory);
        });
    }
}
