//! Application-owned passive observations and explicitly authorized bounded wire samples.
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use crate::protocol::{Frame, MAX_DATA, read_frame, write_frame};
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use iroh::endpoint::Connection;
use iroh_driver::IrohDriver;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, watch};

const SHELL_ALPN: &[u8] = b"swactor/shell/1";
const MAX_BYTES: u32 = 1024 * 1024;
const MAX_ACTIVE_ROWS: usize = 1024;
const MAX_TERMINAL_ROWS: usize = 128;
const SESSION_RETENTION_NS: u64 = 30_000_000_000;
const MAX_SAMPLE_MS: u32 = 5000;

#[derive(Clone)]
pub struct Observability(Arc<Inner>);
struct Inner {
    driver: Arc<IrohDriver>,
    clock: EngineHandle,
    tasks: TaskSpawner,
    operator: bool,
    pinned_operator: iroh::PublicKey,
    epoch: Instant,
    next_id: AtomicU64,
    sessions: Mutex<VecDeque<Arc<Session>>>,
    totals: [AtomicU64; 3],
    active: AtomicU64,
    auth: Mutex<Auth>,
    samples: Mutex<VecDeque<Sample>>,
    responder_slots: Semaphore,
    echoes: Mutex<HashMap<u64, Echo>>,
    passive: Mutex<Passive>,
}
#[derive(Default)]
struct Auth {
    // Present only on a local operator dashboard.
    authorities: Option<[String; 2]>,
    sessions: HashMap<String, BrowserSession>,
}
struct BrowserSession {
    csrf: String,
    expires: Instant,
}
struct Echo {
    measured: Instant,
    rtt_ns: Option<u64>,
    status: &'static str,
    path_epoch: u64,
}
#[derive(Default)]
struct Passive {
    served: std::collections::HashSet<u64>,
    last_peer: HashMap<[u8; 32], Instant>,
    outstanding: std::collections::HashSet<[u8; 32]>,
    snapshots: Vec<iroh_driver::TransportSnapshot>,
    refreshed: Option<Instant>,
    last_admission: Option<Instant>,
    cursor: usize,
}
struct Session {
    id: u64,
    target: String,
    mode: &'static str,
    started: Instant,
    bytes: [AtomicU64; 3],
    last_ns: AtomicU64,
    ready_ns: AtomicU64,
    state: AtomicU64,
    ended_ns: AtomicU64,
}
/// Counts only successfully forwarded payload; drop records cancellation unless exit was seen.
pub struct SessionGuard {
    owner: Observability,
    row: Arc<Session>,
}
impl SessionGuard {
    pub fn id(&self) -> u64 {
        self.row.id
    }
    pub fn ready(&self) {
        self.row
            .ready_ns
            .store(ns(self.row.started.elapsed()), Ordering::Relaxed);
        self.row.state.store(1, Ordering::Relaxed);
    }
    pub fn forwarded(&self, frame: &Frame) {
        let (index, len) = match frame {
            Frame::Stdin(b) => (0, b.len()),
            Frame::Stdout(b) => (1, b.len()),
            Frame::Stderr(b) => (2, b.len()),
            Frame::Exit(_) => {
                self.row.state.store(2, Ordering::Relaxed);
                return;
            }
            Frame::Error(_) => {
                self.row.state.store(3, Ordering::Relaxed);
                return;
            }
            _ => return,
        };
        self.row.bytes[index].fetch_add(len as u64, Ordering::Relaxed);
        self.owner.0.totals[index].fetch_add(len as u64, Ordering::Relaxed);
        self.row
            .last_ns
            .store(ns(self.row.started.elapsed()), Ordering::Relaxed);
    }
}
impl Drop for SessionGuard {
    fn drop(&mut self) {
        if self.row.state.load(Ordering::Relaxed) < 2 {
            self.row.state.store(4, Ordering::Relaxed);
        }
        self.row
            .ended_ns
            .store(ns(self.owner.0.epoch.elapsed()).max(1), Ordering::Release);
        self.owner.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}
fn ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}
fn secret() -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(64);
    for byte in rand::random::<[u8; 32]>() {
        let _ = write!(text, "{byte:02x}");
    }
    text
}
impl Observability {
    pub fn register_connection(
        &self,
        connection: &Connection,
    ) -> iroh_driver::ConnectionRegistration {
        self.0.driver.transport_observer().register(connection)
    }
    pub fn new(
        driver: Arc<IrohDriver>,
        clock: EngineHandle,
        tasks: TaskSpawner,
        pinned_operator: iroh::PublicKey,
        is_operator: bool,
    ) -> Self {
        Self(Arc::new(Inner {
            driver,
            clock,
            tasks,
            pinned_operator,
            operator: is_operator,
            epoch: Instant::now(),
            next_id: AtomicU64::new(1),
            sessions: Mutex::new(VecDeque::new()),
            totals: std::array::from_fn(|_| AtomicU64::new(0)),
            active: AtomicU64::new(0),
            auth: Mutex::new(Auth::default()),
            samples: Mutex::new(VecDeque::new()),
            responder_slots: Semaphore::new(1),
            echoes: Mutex::new(HashMap::new()),
            passive: Mutex::new(Passive::default()),
        }))
    }
    pub fn session(&self, target: String, exec: bool) -> SessionGuard {
        let row = Arc::new(Session {
            id: self.0.next_id.fetch_add(1, Ordering::Relaxed),
            target,
            mode: if exec { "exec" } else { "shell" },
            started: Instant::now(),
            bytes: std::array::from_fn(|_| AtomicU64::new(0)),
            last_ns: AtomicU64::new(0),
            ready_ns: AtomicU64::new(0),
            state: AtomicU64::new(0),
            ended_ns: AtomicU64::new(0),
        });
        self.0.active.fetch_add(1, Ordering::Relaxed);
        let mut rows = self.0.sessions.lock();
        prune_sessions(&mut rows, ns(self.0.epoch.elapsed()));
        // Rotate coverage at admission without imposing limits on real work.
        if rows.len() >= MAX_ACTIVE_ROWS + MAX_TERMINAL_ROWS {
            rows.pop_front();
        }
        rows.push_back(row.clone());
        SessionGuard {
            owner: self.clone(),
            row,
        }
    }
    pub fn set_dashboard_address(&self, bind: SocketAddr) {
        let local = self.0.operator && bind.ip().is_loopback() && bind.port() != 0;
        self.0.auth.lock().authorities =
            local.then(|| [bind.to_string(), format!("localhost:{}", bind.port())]);
    }
    pub fn plugin(&self, bind: SocketAddr) -> dashboard::DashboardPlugin {
        self.set_dashboard_address(bind);
        dashboard::DashboardPlugin::new(
            Router::new()
                .route(
                    "/api/switchboard/authorization",
                    get(authorization).post(authorize),
                )
                .route("/api/switchboard/wire-samples", post(start_sample))
                .route(
                    "/api/switchboard/wire-samples/{id}",
                    get(sample_by_id).delete(sample_by_id),
                )
                .layer(axum::extract::DefaultBodyLimit::max(4096))
                .with_state(self.clone()),
        )
    }
    pub fn snapshots(&self, seq: u64, mono_ns: u64) -> [(&'static str, Value); 3] {
        let now = ns(self.0.epoch.elapsed());
        let mut sessions = self.0.sessions.lock();
        prune_sessions(&mut sessions, now);
        let mut active_rows = 0;
        let offset = if sessions.is_empty() {
            0
        } else {
            (seq as usize).wrapping_mul(MAX_ACTIVE_ROWS) % sessions.len()
        };
        let rows: Vec<_> = sessions.iter().cycle().skip(offset).take(sessions.len()).filter(|s| {
            if s.ended_ns.load(Ordering::Acquire) == 0 { active_rows += 1; active_rows <= MAX_ACTIVE_ROWS } else { true }
        }).map(|s| {
            let elapsed = ns(s.started.elapsed());
            let ready = s.ready_ns.load(Ordering::Relaxed);
            json!({"id":s.id,"target":s.target,"mode":s.mode,"state":match s.state.load(Ordering::Relaxed) {0=>"starting",1=>"running",2=>"exited",3=>"failed",_=>"cancelled"},"stdin_bytes":s.bytes[0].load(Ordering::Relaxed),"stdout_bytes":s.bytes[1].load(Ordering::Relaxed),"stderr_bytes":s.bytes[2].load(Ordering::Relaxed),"age_ns":elapsed,"idle_ns":elapsed.saturating_sub(s.last_ns.load(Ordering::Relaxed)),"startup_ready_ns":if ready == 0 {None} else {Some(ready)},"last_response_latency_ns":null,"perspective":"operator"})
        }).collect();
        let active = self.0.active.load(Ordering::Relaxed);
        drop(sessions);
        let omitted = active.saturating_sub(active_rows.min(MAX_ACTIVE_ROWS) as u64);
        let sessions = json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":mono_ns,"capabilities":{"session_io":self.0.operator,"correlated_response_latency":false},"coverage":{"complete":omitted==0,"total":rows.len() as u64+omitted,"omitted":omitted},"active":active,"rows":rows});
        let traffic = json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":mono_ns,"capabilities":{"fleet_mix":false},"coverage":{"complete":true},"accounting_scope":"operator session payload successfully forwarded; not QUIC bytes","estimated":true,"stdin_bytes":self.0.totals[0].load(Ordering::Relaxed),"stdout_bytes":self.0.totals[1].load(Ordering::Relaxed),"stderr_bytes":self.0.totals[2].load(Ordering::Relaxed),"unassigned_bytes":null});
        [
            ("switchboard.wire", self.wire_snapshot(seq, mono_ns)),
            ("switchboard.sessions", sessions),
            ("switchboard.traffic", traffic),
        ]
    }
}
fn prune_sessions(rows: &mut VecDeque<Arc<Session>>, now: u64) {
    let mut terminal = 0;
    rows.retain(|row| match row.ended_ns.load(Ordering::Acquire) {
        0 => true,
        ended if now.saturating_sub(ended) < SESSION_RETENTION_NS => {
            terminal += 1;
            terminal <= MAX_TERMINAL_ROWS
        }
        _ => false,
    });
}

#[derive(Clone, Deserialize)]
struct SampleRequest {
    peer: String,
    kind: String,
    #[serde(default = "default_duration")]
    duration_ms: u32,
    #[serde(default = "default_bytes")]
    bytes: u32,
}
fn default_duration() -> u32 {
    2000
}
fn default_bytes() -> u32 {
    256 * 1024
}
struct Sample {
    owner: String,
    peer: iroh::PublicKey,
    result: SampleResult,
    cancel: watch::Sender<bool>,
    ended: Option<Instant>,
}

#[derive(Serialize)]
struct SampleResult {
    id: String,
    peer: String,
    kind: String,
    state: &'static str,
    completed_bytes: u32,
    elapsed_ns: Option<u64>,
    rtt_ns: Option<u64>,
    // Omit while running; a successful terminal result has error: null.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Option<String>>,
}

type HttpError = (StatusCode, &'static str);
type HttpResult = std::result::Result<Response, HttpError>;

fn single_header(headers: &HeaderMap, name: impl header::AsHeaderName) -> Option<&str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

impl Auth {
    fn allowed_host<'a>(&self, headers: &'a HeaderMap) -> Option<&'a str> {
        let host = single_header(headers, header::HOST)?;
        self.authorities
            .as_ref()?
            .iter()
            .any(|allowed| allowed == host)
            .then_some(host)
    }

    fn session(&self, token: &str) -> Option<&BrowserSession> {
        self.sessions
            .get(token)
            .filter(|s| s.expires > Instant::now())
    }
}

fn same_origin(headers: &HeaderMap, host: &str) -> bool {
    single_header(headers, header::ORIGIN).and_then(|origin| origin.strip_prefix("http://"))
        == Some(host)
}
fn session_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| part.trim().strip_prefix("switchboard_session="))
}
fn authorized<'a>(
    obs: &Observability,
    headers: &'a HeaderMap,
    action: bool,
) -> std::result::Result<&'a str, HttpError> {
    let auth = obs.0.auth.lock();
    let host = auth
        .allowed_host(headers)
        .ok_or((StatusCode::FORBIDDEN, "local operator dashboard required"))?;
    if action && !same_origin(headers, host) {
        return Err((StatusCode::FORBIDDEN, "same-origin request required"));
    }
    let token = session_cookie(headers).ok_or((
        StatusCode::UNAUTHORIZED,
        "authorize samples in the local dashboard",
    ))?;
    let session = auth
        .session(token)
        .ok_or((StatusCode::UNAUTHORIZED, "dashboard session expired"))?;
    if action
        && headers
            .get("x-switchboard-csrf")
            .and_then(|v| v.to_str().ok())
            != Some(session.csrf.as_str())
    {
        return Err((StatusCode::FORBIDDEN, "CSRF token required"));
    }
    Ok(token)
}
async fn authorization(State(obs): State<Observability>, headers: HeaderMap) -> HttpResult {
    let auth = obs.0.auth.lock();
    let available = auth.authorities.is_some();
    if available && auth.allowed_host(&headers).is_none() {
        return Err((StatusCode::FORBIDDEN, "local dashboard Host required"));
    }
    let session = session_cookie(&headers)
        .and_then(|id| auth.session(id))
        .filter(|_| available);
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "available": available,
            "authorized": session.is_some(),
            "csrf_token": session.map(|s| &s.csrf)
        })),
    )
        .into_response())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationRequest {}
async fn authorize(
    State(obs): State<Observability>,
    headers: HeaderMap,
    Json(_request): Json<AuthorizationRequest>,
) -> HttpResult {
    let mut auth = obs.0.auth.lock();
    if !auth
        .allowed_host(&headers)
        .is_some_and(|host| same_origin(&headers, host))
    {
        return Err((
            StatusCode::FORBIDDEN,
            "local same-origin operator request required",
        ));
    }
    if single_header(&headers, "x-switchboard-authorize") != Some("1") {
        return Err((
            StatusCode::FORBIDDEN,
            "explicit dashboard authorization required",
        ));
    }
    let now = Instant::now();
    auth.sessions.retain(|_, session| session.expires > now);
    if auth.sessions.len() >= 32 {
        return Err((StatusCode::TOO_MANY_REQUESTS, "dashboard session limit"));
    }
    let token = secret();
    let csrf = secret();
    let payload = json!({"authorized": true, "csrf_token": csrf});
    let cookie = format!(
        "switchboard_session={token}; HttpOnly; SameSite=Strict; Path=/api/switchboard; Max-Age=900"
    );
    auth.sessions.insert(
        token,
        BrowserSession {
            csrf,
            expires: now + Duration::from_secs(900),
        },
    );
    Ok((
        [(header::SET_COOKIE, cookie)],
        [(header::CACHE_CONTROL, "no-store")],
        Json(payload),
    )
        .into_response())
}
fn prune_samples(samples: &mut VecDeque<Sample>) {
    samples.retain(|sample| {
        sample
            .ended
            .is_none_or(|ended| ended.elapsed() < Duration::from_secs(60))
    });
    // Completion can add only one terminal entry over the cap.
    if samples.iter().filter(|s| s.ended.is_some()).count() > 32 {
        let oldest = samples.iter().position(|s| s.ended.is_some()).unwrap();
        samples.remove(oldest);
    }
}

fn valid_sample_budget(bytes: u32, duration_ms: u32) -> bool {
    bytes <= MAX_BYTES && (1..=MAX_SAMPLE_MS).contains(&duration_ms)
}
async fn start_sample(
    State(obs): State<Observability>,
    headers: HeaderMap,
    Json(request): Json<SampleRequest>,
) -> HttpResult {
    let owner = authorized(&obs, &headers, true)?;
    let valid_budget = valid_sample_budget(request.bytes, request.duration_ms);
    let kind = match (request.kind.as_str(), valid_budget) {
        ("echo", true) => 0,
        ("upload", true) => 1,
        ("download", true) => 2,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "sample limits: echo/upload/download, 1 MiB, 1..5000 ms",
            ));
        }
    };
    let peer = request
        .peer
        .parse::<iroh::PublicKey>()
        .map_err(|_| (StatusCode::BAD_REQUEST, "peer must be a public node ID"))?;
    let (id, cancelled) = {
        let mut samples = obs.0.samples.lock();
        prune_samples(&mut samples);
        let mut active = samples.iter().filter(|s| s.ended.is_none());
        if active.clone().count() >= 2 || active.any(|s| s.peer == peer) {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                "sample already active; no pending queue",
            ));
        }
        let id = secret();
        let (cancel, cancelled) = watch::channel(false);
        samples.push_back(Sample {
            owner: owner.to_owned(),
            peer,
            result: SampleResult {
                id: id.clone(),
                peer: request.peer,
                kind: request.kind,
                state: "running",
                completed_bytes: 0,
                elapsed_ns: None,
                rtt_ns: None,
                error: None,
            },
            cancel,
            ended: None,
        });
        (id, cancelled)
    };
    let task_obs = obs.clone();
    let response = (
        StatusCode::ACCEPTED,
        Json(json!({"id": id, "state": "running"})),
    )
        .into_response();
    obs.0.tasks.spawn(async move {
        task_obs
            .run_sample(
                &id,
                peer,
                kind,
                request.bytes,
                request.duration_ms,
                cancelled,
            )
            .await;
    });
    Ok(response)
}
async fn sample_by_id(
    State(obs): State<Observability>,
    Path(id): Path<String>,
    headers: HeaderMap,
    method: Method,
) -> HttpResult {
    let cancel = method == Method::DELETE;
    let owner = authorized(&obs, &headers, cancel)?;
    let mut samples = obs.0.samples.lock();
    prune_samples(&mut samples);
    let sample = samples
        .iter()
        .find(|s| s.result.id == id && s.owner == owner)
        .ok_or((StatusCode::NOT_FOUND, "unknown sample"))?;
    Ok(if cancel {
        sample.cancel.send_replace(true);
        Json(&sample.result).into_response()
    } else {
        ([(header::CACHE_CONTROL, "no-store")], Json(&sample.result)).into_response()
    })
}

async fn transfer_sample(
    recv: &mut (impl AsyncRead + Unpin),
    send: &mut (impl AsyncWrite + Unpin),
    sending: bool,
    bytes: u32,
    completed: &mut u32,
) -> Result<()> {
    if bytes == 0 {
        return Ok(());
    }
    let mut buffer = [0; MAX_DATA];
    while *completed < bytes {
        let count = (bytes - *completed).min(MAX_DATA as u32) as usize;
        if sending {
            send.write_all(&buffer[..count]).await?;
        } else {
            recv.read_exact(&mut buffer[..count]).await?;
        }
        *completed += count as u32;
    }
    Ok(())
}

impl Observability {
    /// Called only after the enclosing service authenticates the pinned operator.
    pub async fn respond(
        &self,
        request: Frame,
        recv: &mut (impl AsyncRead + Unpin),
        send: &mut (impl AsyncWrite + Unpin),
    ) -> Result<()> {
        let (kind, bytes, duration_ms) = match request {
            Frame::Echo(token) => return write_frame(send, &Frame::EchoReply(token)).await,
            Frame::Sample {
                kind,
                bytes,
                duration_ms,
            } => (kind, bytes, duration_ms),
            _ => bail!("expected daemon echo or bounded sample"),
        };
        ensure!(
            kind <= 2 && valid_sample_budget(bytes, duration_ms),
            "sample exceeds limits"
        );
        let _permit = self
            .0
            .responder_slots
            .try_acquire()
            .context("sample responder busy")?;
        self.0
            .clock
            .timeout(Duration::from_millis(duration_ms as u64), async {
                write_frame(send, &Frame::Ready).await?;
                let Some(Frame::Echo(token)) = read_frame(recv).await? else {
                    bail!("expected echo");
                };
                write_frame(send, &Frame::EchoReply(token)).await?;
                let mut completed = 0;
                if kind != 0 {
                    transfer_sample(recv, send, kind == 2, bytes, &mut completed).await?;
                }
                write_frame(send, &Frame::SampleDone(completed)).await
            })
            .await
            .map_err(|_| anyhow::anyhow!("sample deadline"))?
    }
    pub fn serve_auxiliary(&self, connection: Connection) {
        if connection.remote_id() != self.0.pinned_operator {
            return;
        }
        let obs = self.clone();
        self.0.tasks.spawn(async move {
            let slots = Arc::new(Semaphore::new(2));
            while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                let Ok(permit) = slots.clone().try_acquire_owned() else {
                    continue;
                };
                let handler = obs.clone();
                obs.0.tasks.spawn(async move {
                    let _permit = permit;
                    let _ = handler
                        .0
                        .clock
                        .timeout(Duration::from_secs(5), async {
                            if let Some(request) = read_frame(&mut recv).await? {
                                handler.respond(request, &mut recv, &mut send).await?;
                            }
                            Ok::<_, anyhow::Error>(())
                        })
                        .await;
                    let _ = send.finish();
                });
            }
        });
    }
    async fn run_sample(
        &self,
        id: &str,
        peer: iroh::PublicKey,
        kind: u8,
        bytes: u32,
        duration_ms: u32,
        mut cancelled: watch::Receiver<bool>,
    ) {
        let mut completed = 0;
        let mut elapsed = 0;
        let mut rtt = 0;
        let operation = async {
            // Explicit action may establish a dedicated daemon connection; passive echo never does.
            let connection = self
                .0
                .clock
                .timeout(
                    Duration::from_secs(5),
                    self.0.driver.endpoint().connect(peer, SHELL_ALPN),
                )
                .await
                .map_err(|_| anyhow::anyhow!("sample connection setup timed out"))??;
            let _registration = self.0.driver.transport_observer().register(&connection);
            struct Close(Connection);
            impl Drop for Close {
                fn drop(&mut self) {
                    self.0.close(0u32.into(), b"sample ended");
                }
            }
            let connection = Close(connection);
            let (mut send, mut recv) = connection.0.open_bi().await?;
            write_frame(
                &mut send,
                &Frame::Sample {
                    kind,
                    bytes,
                    duration_ms,
                },
            )
            .await?;
            ensure!(
                matches!(read_frame(&mut recv).await?, Some(Frame::Ready)),
                "sample responder rejected request"
            );
            let started = Instant::now();
            struct Window<'a>(Instant, &'a mut u64);
            impl Drop for Window<'_> {
                fn drop(&mut self) {
                    *self.1 = ns(self.0.elapsed());
                }
            }
            let _window = Window(started, &mut elapsed);
            let measured = async {
                let token = rand::random::<u64>();
                write_frame(&mut send, &Frame::Echo(token)).await?;
                ensure!(
                    matches!(read_frame(&mut recv).await?,Some(Frame::EchoReply(value)) if value==token),
                    "invalid echo correlation"
                );
                rtt = ns(started.elapsed());
                if kind != 0 {
                    transfer_sample(&mut recv, &mut send, kind == 1, bytes, &mut completed).await?;
                }
                let expected = if kind == 0 { 0 } else { bytes };
                ensure!(
                    matches!(read_frame(&mut recv).await?,Some(Frame::SampleDone(value)) if value==expected),
                    "sample completion mismatch"
                );
                Ok::<_, anyhow::Error>(())
            };
            self.0
                .clock
                .timeout(Duration::from_millis(duration_ms as u64), measured)
                .await
                .map_err(|_| anyhow::anyhow!("sample deadline"))?
        };
        let (state, error) = tokio::select! {
            _ = cancelled.changed() => ("cancelled", None),
            result = self.0.clock.timeout(Duration::from_secs(10), operation) => match result {
                Ok(Ok(())) => ("completed", None),
                Ok(Err(error)) => {
                    let error = error.to_string();
                    (if error.contains("deadline") { "deadline" } else { "failed" }, Some(error))
                }
                Err(_) => ("deadline", Some("sample absolute deadline".to_owned())),
            }
        };
        let mut samples = self.0.samples.lock();
        if let Some(sample) = samples.iter_mut().find(|s| s.result.id == id) {
            sample.result.state = state;
            sample.result.completed_bytes = completed;
            sample.result.elapsed_ns = Some(elapsed);
            sample.result.rtt_ns = (rtt != 0).then_some(rtt);
            sample.result.error = Some(error);
            sample.ended = Some(Instant::now());
        }
        prune_samples(&mut samples);
    }
}

impl Observability {
    fn wire_snapshot(&self, seq: u64, mono_ns: u64) -> Value {
        let observations = self.0.driver.transport_observer().snapshot();
        let total = observations.len();
        let echoes = self.0.echoes.lock();
        let offset = if total == 0 {
            0
        } else {
            (seq as usize).wrapping_mul(1024) % total
        };
        let rows: Vec<_> = observations.iter().cycle().skip(offset).take(total.min(1024)).map(|s| {
            let relay = s.paths.iter().find(|p| p.selected).and_then(|p| match &p.remote_addr {iroh::TransportAddr::Relay(url)=>Some(url.to_string()),_=>None});
            let paths: Vec<_> = s.paths.iter().map(|p| {
                let local = match &p.local_addr {iroh::endpoint::LocalTransportAddr::Ip(ip)=>ip.map(|ip|ip.to_string()),iroh::endpoint::LocalTransportAddr::Relay(url)=>Some(url.to_string()),_=>None};
                json!({"id":p.id.to_string(),"selected":p.selected,"remote_addr":p.remote_addr.to_string(),"local_addr":local,"rtt_ns":ns(p.rtt),"mtu":p.mtu,"congestion_window_bytes":p.congestion_window_bytes})
            }).collect();
            let echo = echoes.get(&s.generation);
            json!({"peer":iroh::PublicKey::from_bytes(&s.peer.0).map(|id|id.to_string()).unwrap_or_default(),"service_alpn":String::from_utf8_lossy(&s.service_alpn),"generation":s.generation,"connected":s.connected,"path_kind":match s.path_kind {iroh_driver::TransportPathKind::Direct=>"direct",iroh_driver::TransportPathKind::Relay=>"relay",_=>"unknown"},"path_epoch":s.path_epoch,"active_relay_url":relay,"path_rtt_ns":s.path_rtt.map(ns),"rx_bytes":s.counters.rx_bytes,"tx_bytes":s.counters.tx_bytes,"sent_packets":s.counters.sent_packets,"lost_packets":s.counters.lost_packets,"accounting_scope":"QUIC UDP payload excludes IP/UDP/relay headers; sent/lost ack-tracked packets include MTUD probes","mtu":s.mtu,"congestion_window_bytes":s.congestion_window_bytes,"paths":paths,"capabilities":{"path_rtt":s.path_rtt.is_some(),"mtu":s.mtu.is_some(),"congestion_window":s.congestion_window_bytes.is_some(),"echo":self.0.operator},"echo":{"rtt_ns":echo.and_then(|e|e.rtt_ns),"status":echo.map_or("unavailable",|e|e.status),"age_ns":echo.map(|e|ns(e.measured.elapsed())),"generation":s.generation,"path_epoch":echo.map(|e|e.path_epoch)}})
        }).collect();
        json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":mono_ns,"capabilities":{"transport":true,"echo":self.0.operator},"coverage":{"total":total,"omitted":total.saturating_sub(1024),"complete":total<=1024},"rows":rows})
    }
    /// Called by the lifecycle actor's typed 100ms observation tick. Only
    /// external QUIC I/O is spawned; scheduling policy remains in the actor.
    pub fn tick_passive_echo(&self) {
        let observer = self.0.driver.transport_observer();
        let mut passive = self.0.passive.lock();
        let Passive {
            served,
            last_peer,
            outstanding,
            snapshots,
            refreshed,
            last_admission,
            cursor,
        } = &mut *passive;
        if refreshed.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) {
            *snapshots = observer.snapshot();
            *refreshed = Some(Instant::now());
            served.retain(|generation| {
                snapshots
                    .iter()
                    .any(|s| s.connected && s.generation == *generation)
            });
            for snapshot in snapshots.iter() {
                if snapshot.connected
                    && snapshot.peer.0 == *self.0.pinned_operator.as_bytes()
                    && snapshot.service_alpn != SHELL_ALPN
                    && snapshot.service_alpn != iroh_driver::TELEMETRY_ALPN
                    && !served.contains(&snapshot.generation)
                    && let Some(connection) = observer.connection(snapshot.generation)
                {
                    self.serve_auxiliary(connection);
                    served.insert(snapshot.generation);
                }
            }
        }
        if !self.0.operator
            || last_admission.is_some_and(|at| at.elapsed() < Duration::from_millis(100))
        {
            return;
        }
        last_peer.retain(|_, at| at.elapsed() < Duration::from_secs(5));
        let count = snapshots.len();
        if count == 0 {
            return;
        }
        for _ in 0..count {
            *cursor = (*cursor + 1) % count;
            let row = &snapshots[*cursor];
            if !row.connected
                || last_peer.contains_key(&row.peer.0)
                || outstanding.contains(&row.peer.0)
            {
                continue;
            }
            let Some(connection) = observer.connection(row.generation) else {
                continue;
            };
            *last_admission = Some(Instant::now());
            last_peer.insert(row.peer.0, Instant::now());
            outstanding.insert(row.peer.0);
            let obs = self.clone();
            let (peer, generation, path_epoch) = (row.peer.0, row.generation, row.path_epoch);
            self.0.tasks.spawn(async move {
                let rtt_ns = obs.probe_echo(connection).await;
                obs.0.passive.lock().outstanding.remove(&peer);
                let mut echoes = obs.0.echoes.lock();
                if echoes.len() >= 1024
                    && !echoes.contains_key(&generation)
                    && let Some(oldest) = echoes
                        .iter()
                        .min_by_key(|(_, echo)| echo.measured)
                        .map(|(&key, _)| key)
                {
                    echoes.remove(&oldest);
                }
                echoes.insert(
                    generation,
                    Echo {
                        measured: Instant::now(),
                        rtt_ns,
                        status: if rtt_ns.is_some() { "ok" } else { "timeout" },
                        path_epoch,
                    },
                );
            });
            break;
        }
    }
    async fn probe_echo(&self, connection: Connection) -> Option<u64> {
        self.0.clock.timeout(Duration::from_secs(2),async {
            let (mut send,mut recv)=connection.open_bi().await?;
            let token=rand::random::<u64>();let start=Instant::now();
            write_frame(&mut send,&Frame::Echo(token)).await?;
            ensure!(matches!(read_frame(&mut recv).await?,Some(Frame::EchoReply(value)) if value==token),"echo correlation mismatch");
            let _=send.finish();
            Ok::<_,anyhow::Error>(ns(start.elapsed()))
        }).await.ok().and_then(Result::ok)
    }
}

#[cfg(test)]
impl Observability {
    pub(crate) fn for_test(
        clock: EngineHandle,
        tasks: TaskSpawner,
        operator: iroh::PublicKey,
    ) -> Self {
        let driver = Arc::new(
            IrohDriver::with_engine(
                tasks.clone(),
                clock.clone(),
                iroh_driver::IrohDriverConfig {
                    secret_key: None,
                    relay_mode: iroh::RelayMode::Disabled,
                    bind_port: None,
                    node: Default::default(),
                    peer_auth: None,
                    additional_alpns: vec![SHELL_ALPN.to_vec()],
                },
            )
            .unwrap(),
        );
        Self::new(driver, clock, tasks, operator, true)
    }
}

#[cfg(test)]
#[path = "observability_tests.rs"]
mod tests;
