//! `exchange`: real host endpoint plus real phone client over local QUIC.

use std::{
    collections::BTreeMap,
    fs,
    net::{IpAddr, Ipv4Addr},
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, anyhow};
use iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey,
    endpoint::{Connection, QuicTransportConfig, presets},
};
use serde::{Deserialize, Serialize};
use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::{io::AsyncWriteExt, sync::oneshot};

use super::{
    Failure,
    support::{self, Random},
};
use crate::{
    ALPN, Client, MAX_FILES, Operation, Request, Response, expect_fin, file_engine,
    host::{
        server,
        share::Share,
        state::{self, Authorization},
    },
    read_record, run_file_task, send_body, validate_name, write_record,
};

const MAX_OPS: usize = 24;
const MAX_BYTES: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    List,
    Download {
        name: String,
    },
    Upload {
        name: String,
        bytes: Vec<u8>,
        mode: UploadMode,
    },
    NewPhone,
    Restart,
    Revoke,
    Raw {
        request: RawRequest,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadMode {
    Complete,
    Short,
    NoMarker,
    Trailing,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "request", rename_all = "snake_case", deny_unknown_fields)]
pub enum RawRequest {
    TrailingList,
    Malformed,
    ShortUpload { name: String, bytes: Vec<u8> },
    MissingMarker { name: String, bytes: Vec<u8> },
    TrailingUpload { name: String, bytes: Vec<u8> },
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Debug, Serialize)]
pub struct StepObs {
    pub outcome: Outcome,
    pub to_phone: Vec<String>,
    pub from_phone: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    List {
        names: Vec<String>,
        more: bool,
        failed: bool,
    },
    Download {
        bytes: Option<Vec<u8>>,
    },
    Upload {
        published: bool,
    },
    Raw {
        response: String,
    },
    Ack,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("exchange ops must be 1..={MAX_OPS}"));
        }
        for op in &self.ops {
            let (names, bytes) = match op {
                Op::Download { name } => (vec![name], 0),
                Op::Upload { name, bytes, .. } => (vec![name], bytes.len()),
                Op::Raw { request } => match request {
                    RawRequest::ShortUpload { name, bytes }
                    | RawRequest::MissingMarker { name, bytes }
                    | RawRequest::TrailingUpload { name, bytes } => (vec![name], bytes.len()),
                    RawRequest::TrailingList | RawRequest::Malformed => (Vec::new(), 0),
                },
                _ => (Vec::new(), 0),
            };
            if names
                .iter()
                .any(|name| name.len() > 255 || name.contains('\0'))
            {
                return Err("exchange name is invalid".to_owned());
            }
            if bytes > MAX_BYTES {
                return Err("exchange payload exceeds 512 bytes".to_owned());
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        let engine = file_engine().map_err(|error| {
            Failure::fixture("exchange.fixture", format!("create engine: {error:#}"))
        })?;
        let clock = engine.handle();
        let tasks = super::support::tasks(&engine);
        let scenario_tasks = tasks.clone();
        let ops = self.ops.clone();
        let observation = run_file_task(&tasks, async move {
            scenario(clock, scenario_tasks, ops)
                .await
                .map_err(|failure| anyhow!("{failure:?}"))
        })
        .map_err(|error| {
            Failure::fixture("exchange.fixture", format!("run exchange: {error:#}"))
        })?;
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::model(
                "exchange.steps",
                format!(
                    "observed {} steps for {} operations",
                    observation.steps.len(),
                    self.ops.len()
                ),
            ));
        }
        let mut model = Model::new();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            let expected = model.step(op);
            if !same_outcome(&expected, &step.outcome) {
                return Err(Failure::model(
                    "exchange.transition",
                    format!(
                        "step {index} {op:?}: expected {expected:?}, observed {:?}",
                        step.outcome
                    ),
                ));
            }
            if step.to_phone != model.to_phone_names() {
                return Err(Failure::model(
                    "exchange.to_phone",
                    format!(
                        "step {index}: expected To phone {:?}, observed {:?}",
                        model.to_phone_names(),
                        step.to_phone
                    ),
                ));
            }
            if step.from_phone != model.incoming_names() {
                return Err(Failure::model(
                    "exchange.from_phone",
                    format!(
                        "step {index}: expected From phone {:?}, observed {:?}",
                        model.incoming_names(),
                        step.from_phone
                    ),
                ));
            }
        }
        Ok(())
    }

    pub fn shrink(&self) -> Vec<Self> {
        let mut variants = Vec::new();
        for index in 0..self.ops.len() {
            let mut ops = self.ops.clone();
            ops.remove(index);
            if !ops.is_empty() {
                variants.push(Self { ops });
            }
        }
        variants
    }
}

fn same_outcome(expected: &Outcome, observed: &Outcome) -> bool {
    match (expected, observed) {
        (
            Outcome::List {
                names: an,
                more: am,
                failed: af,
            },
            Outcome::List {
                names: bn,
                more: bm,
                failed: bf,
            },
        ) => an == bn && am == bm && af == bf,
        (Outcome::Download { bytes: a }, Outcome::Download { bytes: b }) => a == b,
        (Outcome::Upload { published: a }, Outcome::Upload { published: b }) => a == b,
        (Outcome::Raw { response: a }, Outcome::Raw { response: b }) => a == b,
        (Outcome::Ack, Outcome::Ack) => true,
        _ => false,
    }
}

#[derive(Default)]
struct Model {
    to_phone: BTreeMap<String, Vec<u8>>,
    from_phone: BTreeMap<String, Vec<u8>>,
    pending: bool,
    allowed: Option<u64>,
    current: u64,
}

impl Model {
    fn new() -> Self {
        let mut model = Self {
            pending: true,
            ..Self::default()
        };
        for (name, bytes) in [
            ("hello.txt", b"hello".to_vec()),
            ("photo.png", vec![1, 2, 3]),
            ("zero.bin", Vec::new()),
            ("unicode-β.txt", b"unicode".to_vec()),
        ] {
            model.to_phone.insert(name.to_owned(), bytes);
        }
        model
    }

    fn step(&mut self, op: &Op) -> Outcome {
        match op {
            Op::List => {
                if self.claim() {
                    Outcome::List {
                        names: self.listing(),
                        more: self.to_phone.len() > MAX_FILES,
                        failed: false,
                    }
                } else {
                    Outcome::List {
                        names: Vec::new(),
                        more: false,
                        failed: true,
                    }
                }
            }
            Op::Download { name } => {
                if validate_name(name).is_ok() && self.claim() {
                    Outcome::Download {
                        bytes: self.to_phone.get(name).cloned(),
                    }
                } else {
                    Outcome::Download { bytes: None }
                }
            }
            Op::Upload { name, bytes, mode } => {
                let valid = validate_name(name).is_ok();
                let allowed = valid && self.claim();
                let published = allowed
                    && matches!(mode, UploadMode::Complete)
                    && !self.from_phone.contains_key(name);
                if published {
                    self.from_phone.insert(name.clone(), bytes.clone());
                }
                Outcome::Upload { published }
            }
            Op::NewPhone => {
                self.current += 1;
                Outcome::Ack
            }
            Op::Restart | Op::Revoke => {
                if matches!(op, Op::Revoke) {
                    self.allowed = None;
                    self.pending = false;
                }
                Outcome::Ack
            }
            Op::Raw { request } => match request {
                RawRequest::TrailingList | RawRequest::Malformed => Outcome::Raw {
                    response: "Error".to_owned(),
                },
                RawRequest::ShortUpload { .. }
                | RawRequest::MissingMarker { .. }
                | RawRequest::TrailingUpload { .. } => {
                    if self.claim() {
                        Outcome::Raw {
                            response: "Error".to_owned(),
                        }
                    } else {
                        Outcome::Raw {
                            response: "Denied".to_owned(),
                        }
                    }
                }
            },
        }
    }

    fn claim(&mut self) -> bool {
        if self.pending && self.allowed.is_none() {
            self.allowed = Some(self.current);
            self.pending = false;
        }
        self.allowed == Some(self.current)
    }

    fn listing(&self) -> Vec<String> {
        let mut names: Vec<_> = self.to_phone.keys().cloned().collect();
        names.sort_unstable();
        names.truncate(MAX_FILES);
        names
    }

    fn to_phone_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.to_phone.keys().cloned().collect();
        names.sort_unstable();
        names
    }

    fn incoming_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.from_phone.keys().cloned().collect();
        names.sort_unstable();
        names
    }
}

struct Host {
    root: std::path::PathBuf,
    grant: String,
    endpoint: Endpoint,
    address: EndpointAddr,
    done: oneshot::Receiver<Result<()>>,
}

impl Host {
    async fn start(
        root: &Path,
        grant: Option<String>,
        clock: &EngineHandle,
        tasks: &TaskSpawner,
    ) -> Result<Self> {
        let state_path = root.join("state");
        let grant = match grant {
            Some(grant) => grant,
            None => state::provision(&state_path, support::relay(0))?.grant,
        };
        let (auth, key, _) = Authorization::open(&state_path)?;
        let share_path = root.join("share");
        let share = Arc::new(Share::open(&share_path)?);
        let transport = QuicTransportConfig::builder()
            .max_concurrent_bidi_streams(1u32.into())
            .max_concurrent_uni_streams(0u32.into())
            .build();
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(key)
            .relay_mode(RelayMode::Disabled)
            .alpns(vec![ALPN.to_vec()])
            .transport_config(transport)
            .bind_addr((Ipv4Addr::LOCALHOST, 0))
            .context("bind test host endpoint")?
            .bind()
            .await
            .context("start test host endpoint")?;
        let address = direct_addr(&endpoint);
        let (done, receiver) = oneshot::channel();
        let auth = Arc::new(auth);
        tasks.spawn({
            let clock = clock.clone();
            let tasks = tasks.clone();
            let endpoint = endpoint.clone();
            async move {
                let result = server::serve_endpoint(&clock, &tasks, endpoint, auth, share).await;
                let _ = done.send(result);
            }
        });
        Ok(Self {
            root: root.to_owned(),
            grant,
            endpoint,
            address,
            done: receiver,
        })
    }

    async fn stop(self) -> Result<()> {
        self.endpoint.close().await;
        self.done
            .await
            .map_err(|_| anyhow!("test host task ended without a result"))?
    }
}

struct Phone {
    key: SecretKey,
    grant: String,
    clock: EngineHandle,
    client: Client,
}

impl Phone {
    async fn new(
        key: SecretKey,
        grant: String,
        address: EndpointAddr,
        clock: EngineHandle,
    ) -> Result<Self> {
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(key.clone())
            .relay_mode(RelayMode::Disabled)
            .bind()
            .await
            .context("start test phone endpoint")?;
        Ok(Self {
            key,
            grant: grant.clone(),
            clock: clock.clone(),
            client: Client::new(endpoint, address, grant, clock),
        })
    }

    async fn rewire(self, address: EndpointAddr) -> Result<Self> {
        self.client.close().await;
        Self::new(self.key, self.grant, address, self.clock).await
    }

    async fn close(self) {
        self.client.close().await;
    }
}

async fn scenario(
    clock: EngineHandle,
    tasks: TaskSpawner,
    ops: Vec<Op>,
) -> Result<Observation, Failure> {
    let temp = support::tempdir("switchboard-files-exchange-");
    let root = temp.path().to_path_buf();
    let outgoing = root.join("share").join("To phone");
    fs::create_dir_all(&outgoing).map_err(|error| {
        Failure::fixture("exchange.fixture", format!("create To phone: {error}"))
    })?;
    for (name, bytes) in [
        ("hello.txt", b"hello".to_vec()),
        ("photo.png", vec![1, 2, 3]),
        ("zero.bin", Vec::new()),
        ("unicode-β.txt", b"unicode".to_vec()),
    ] {
        fs::write(outgoing.join(name), bytes).map_err(|error| {
            Failure::fixture("exchange.fixture", format!("write fixture: {error}"))
        })?;
    }
    let mut host = Host::start(&root, None, &clock, &tasks)
        .await
        .map_err(|error| Failure::fixture("exchange.host", format!("{error:#}")))?;
    let mut phone = Phone::new(
        SecretKey::generate(),
        host.grant.clone(),
        host.address.clone(),
        clock.clone(),
    )
    .await
    .map_err(|error| Failure::fixture("exchange.phone", format!("{error:#}")))?;
    let mut steps = Vec::with_capacity(ops.len());
    for op in &ops {
        let outcome =
            match op {
                Op::List => match phone.client.list().await {
                    Ok(listing) => Outcome::List {
                        names: listing.files.into_iter().map(|file| file.name).collect(),
                        more: listing.more,
                        failed: false,
                    },
                    Err(_) => Outcome::List {
                        names: Vec::new(),
                        more: false,
                        failed: true,
                    },
                },
                Op::Download { name } => {
                    let mut bytes = Vec::new();
                    match phone.client.download(name, &mut bytes, |_, _| {}).await {
                        Ok(()) => Outcome::Download { bytes: Some(bytes) },
                        Err(_) => Outcome::Download { bytes: None },
                    }
                }
                Op::Upload { name, bytes, mode } => {
                    let published = upload(&phone, &clock, name, bytes, *mode).await;
                    Outcome::Upload { published }
                }
                Op::NewPhone => {
                    phone.close().await;
                    phone = Phone::new(
                        SecretKey::generate(),
                        host.grant.clone(),
                        host.address.clone(),
                        clock.clone(),
                    )
                    .await
                    .map_err(|error| Failure::fixture("exchange.phone", format!("{error:#}")))?;
                    Outcome::Ack
                }
                Op::Restart => {
                    let branch = host.root.clone();
                    let grant = host.grant.clone();
                    host.stop().await.map_err(|error| {
                        Failure::fixture("exchange.host", format!("stop host: {error:#}"))
                    })?;
                    host = Host::start(&branch, Some(grant), &clock, &tasks)
                        .await
                        .map_err(|error| Failure::fixture("exchange.host", format!("{error:#}")))?;
                    phone = phone.rewire(host.address.clone()).await.map_err(|error| {
                        Failure::fixture("exchange.phone", format!("{error:#}"))
                    })?;
                    Outcome::Ack
                }
                Op::Revoke => {
                    let branch = host.root.clone();
                    let grant = host.grant.clone();
                    host.stop().await.map_err(|error| {
                        Failure::fixture("exchange.host", format!("stop host: {error:#}"))
                    })?;
                    state::revoke(&branch.join("state")).map_err(|error| {
                        Failure::fixture("exchange.host", format!("revoke: {error:#}"))
                    })?;
                    host = Host::start(&branch, Some(grant), &clock, &tasks)
                        .await
                        .map_err(|error| Failure::fixture("exchange.host", format!("{error:#}")))?;
                    phone = phone.rewire(host.address.clone()).await.map_err(|error| {
                        Failure::fixture("exchange.phone", format!("{error:#}"))
                    })?;
                    Outcome::Ack
                }
                Op::Raw { request } => Outcome::Raw {
                    response: raw(&phone, &clock, request)
                        .await
                        .unwrap_or_else(|error| format!("transport-error: {error:#}")),
                },
            };
        steps.push(StepObs {
            outcome,
            to_phone: visible(&outgoing),
            from_phone: published_names(&root.join("share").join("From phone")),
        });
    }
    phone.close().await;
    host.stop()
        .await
        .map_err(|error| Failure::fixture("exchange.host", format!("stop host: {error:#}")))?;
    Ok(Observation { steps })
}

async fn upload(
    phone: &Phone,
    clock: &EngineHandle,
    name: &str,
    bytes: &[u8],
    mode: UploadMode,
) -> bool {
    match mode {
        UploadMode::Complete => phone
            .client
            .upload(name, bytes.len() as u64, &mut &bytes[..], |_, _| {})
            .await
            .is_ok(),
        UploadMode::Short | UploadMode::NoMarker | UploadMode::Trailing => {
            let response = raw_upload(phone, clock, name, bytes, mode).await;
            matches!(response, Ok(Response::Published))
        }
    }
}

async fn raw(phone: &Phone, clock: &EngineHandle, request: &RawRequest) -> Result<String> {
    if let RawRequest::Malformed = request {
        let (mut send, mut recv) = connect(phone).await?;
        send.write_all(b"\0\0\0\x01{").await?;
        send.finish()?;
        return response_name(clock, &mut recv).await;
    }
    if let RawRequest::TrailingList = request {
        let (mut send, mut recv) = connect(phone).await?;
        write_record(
            clock,
            &mut send,
            &Request {
                grant: Some(phone.grant.clone()),
                operation: Operation::List,
            },
        )
        .await?;
        send.write_u8(0).await?;
        send.finish()?;
        return response_name(clock, &mut recv).await;
    }
    let (name, bytes, mode) = match request {
        RawRequest::ShortUpload { name, bytes } => (name, bytes, UploadMode::Short),
        RawRequest::MissingMarker { name, bytes } => (name, bytes, UploadMode::NoMarker),
        RawRequest::TrailingUpload { name, bytes } => (name, bytes, UploadMode::Trailing),
        _ => unreachable!(),
    };
    match raw_upload(phone, clock, name, bytes, mode).await? {
        Response::Published => Ok("Published".to_owned()),
        Response::Denied => Ok("Denied".to_owned()),
        Response::Error { .. } => Ok("Error".to_owned()),
        Response::File { .. } => Ok("File".to_owned()),
        Response::Ready => Ok("Ready".to_owned()),
        Response::Files { .. } => Ok("Files".to_owned()),
    }
}

async fn raw_upload(
    phone: &Phone,
    clock: &EngineHandle,
    name: &str,
    bytes: &[u8],
    mode: UploadMode,
) -> Result<Response> {
    let (mut send, mut recv) = connect(phone).await?;
    write_record(
        clock,
        &mut send,
        &Request {
            grant: Some(phone.grant.clone()),
            operation: Operation::Upload {
                name: name.to_owned(),
                size: bytes.len() as u64,
            },
        },
    )
    .await?;
    let ready = read_record::<Response>(clock, &mut recv).await?;
    if !matches!(ready, Response::Ready) {
        return Ok(ready);
    }
    match mode {
        UploadMode::Short => {
            if !bytes.is_empty() {
                send.write_all(&bytes[..bytes.len() - 1]).await?;
            }
            send.finish()?;
        }
        UploadMode::NoMarker => {
            send.write_all(bytes).await?;
            send.finish()?;
        }
        UploadMode::Trailing => {
            send_body(
                clock,
                &mut &bytes[..],
                &mut send,
                bytes.len() as u64,
                |_, _| {},
            )
            .await?;
            send.write_u8(0).await?;
            send.finish()?;
        }
        UploadMode::Complete => unreachable!(),
    }
    read_record::<Response>(clock, &mut recv).await
}

async fn connect(
    phone: &Phone,
) -> Result<(iroh::endpoint::SendStream, iroh::endpoint::RecvStream)> {
    let connection: Connection = phone
        .client
        .endpoint()
        .connect(phone.client.destination().clone(), ALPN)
        .await?;
    let (send, recv) = connection.open_bi().await?;
    Ok((send, recv))
}

async fn response_name(
    clock: &EngineHandle,
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<String> {
    let response = read_record::<Response>(clock, recv).await?;
    let _ = expect_fin(clock, recv).await;
    Ok(match response {
        Response::Files { .. } => "Files".to_owned(),
        Response::File { .. } => "File".to_owned(),
        Response::Ready => "Ready".to_owned(),
        Response::Published => "Published".to_owned(),
        Response::Denied => "Denied".to_owned(),
        Response::Error { .. } => "Error".to_owned(),
    })
}

fn direct_addr(endpoint: &Endpoint) -> EndpointAddr {
    let mut address = EndpointAddr::new(endpoint.id());
    for mut socket in endpoint.bound_sockets() {
        if socket.ip().is_unspecified() {
            socket.set_ip(match socket.ip() {
                IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                IpAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        address = address.with_ip_addr(socket);
    }
    address
}

fn visible(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            if validate_name(&name).is_err() {
                return None;
            }
            entry.metadata().ok()?.is_file().then_some(name)
        })
        .collect();
    names.sort_unstable();
    names
}

fn published_names(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            (!name.starts_with(".tmp")).then_some(name)
        })
        .collect();
    names.sort_unstable();
    names
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![Op::NewPhone, Op::List, Op::List],
        },
        Case {
            ops: vec![
                Op::Revoke,
                Op::List,
                Op::Raw {
                    request: RawRequest::ShortUpload {
                        name: "denied.txt".to_owned(),
                        bytes: b"denied".to_vec(),
                    },
                },
                Op::Restart,
                Op::List,
            ],
        },
        Case {
            ops: vec![
                Op::List,
                Op::Download {
                    name: "zero.bin".to_owned(),
                },
                Op::Download {
                    name: "unicode-β.txt".to_owned(),
                },
                Op::Upload {
                    name: "empty.txt".to_owned(),
                    bytes: Vec::new(),
                    mode: UploadMode::Complete,
                },
                Op::Download {
                    name: "empty.txt".to_owned(),
                },
            ],
        },
        Case {
            ops: vec![
                Op::Restart,
                Op::List,
                Op::Upload {
                    name: "after-restart.txt".to_owned(),
                    bytes: b"restart".to_vec(),
                    mode: UploadMode::Complete,
                },
            ],
        },
        Case {
            ops: vec![
                Op::List,
                Op::Download {
                    name: "hello.txt".to_owned(),
                },
                Op::Upload {
                    name: "new.txt".to_owned(),
                    bytes: b"new".to_vec(),
                    mode: UploadMode::Complete,
                },
                Op::Upload {
                    name: "new.txt".to_owned(),
                    bytes: b"duplicate".to_vec(),
                    mode: UploadMode::Complete,
                },
                Op::Download {
                    name: "missing.txt".to_owned(),
                },
            ],
        },
        Case {
            ops: vec![
                Op::List,
                Op::NewPhone,
                Op::List,
                Op::Restart,
                Op::List,
                Op::Revoke,
                Op::List,
            ],
        },
        Case {
            ops: vec![
                Op::List,
                Op::Upload {
                    name: "short.txt".to_owned(),
                    bytes: b"abc".to_vec(),
                    mode: UploadMode::Short,
                },
                Op::Upload {
                    name: "marker.txt".to_owned(),
                    bytes: b"abc".to_vec(),
                    mode: UploadMode::NoMarker,
                },
                Op::Upload {
                    name: "trailing.txt".to_owned(),
                    bytes: b"abc".to_vec(),
                    mode: UploadMode::Trailing,
                },
                Op::Upload {
                    name: "../escape".to_owned(),
                    bytes: Vec::new(),
                    mode: UploadMode::Complete,
                },
            ],
        },
        Case {
            ops: vec![
                Op::Raw {
                    request: RawRequest::TrailingList,
                },
                Op::Raw {
                    request: RawRequest::Malformed,
                },
                Op::Raw {
                    request: RawRequest::ShortUpload {
                        name: "raw-short.txt".to_owned(),
                        bytes: b"abc".to_vec(),
                    },
                },
                Op::Raw {
                    request: RawRequest::MissingMarker {
                        name: "raw-marker.txt".to_owned(),
                        bytes: b"abc".to_vec(),
                    },
                },
                Op::Raw {
                    request: RawRequest::TrailingUpload {
                        name: "raw-trailing.txt".to_owned(),
                        bytes: b"abc".to_vec(),
                    },
                },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random::new(seed);
    (0..count)
        .map(|_| {
            let length = 3 + random.below(7) as usize;
            let mut ops = vec![Op::List];
            for _ in 1..length {
                ops.push(match random.below(10) {
                    0 => Op::List,
                    1 => Op::Download {
                        name: ["hello.txt", "photo.png", "zero.bin", "missing.txt"]
                            [random.below(4) as usize]
                            .to_owned(),
                    },
                    2 => Op::Upload {
                        name: format!("new-{}.txt", random.below(8)),
                        bytes: random.bytes(16),
                        mode: match random.below(4) {
                            0 => UploadMode::Complete,
                            1 => UploadMode::Short,
                            2 => UploadMode::NoMarker,
                            _ => UploadMode::Trailing,
                        },
                    },
                    3 => Op::NewPhone,
                    4 => Op::Restart,
                    5 => Op::Revoke,
                    6 => Op::Raw {
                        request: RawRequest::TrailingList,
                    },
                    7 => Op::Raw {
                        request: RawRequest::Malformed,
                    },
                    8 => Op::Raw {
                        request: RawRequest::ShortUpload {
                            name: format!("raw-{}.txt", random.below(8)),
                            bytes: random.bytes(16),
                        },
                    },
                    _ => Op::Download {
                        name: random.name(),
                    },
                });
            }
            Case { ops }
        })
        .collect()
}

pub(super) fn corrupt(_case: &Case, observation: &mut Observation) {
    if let Some(step) = observation.steps.first_mut() {
        step.outcome = Outcome::Upload { published: true };
    }
}

#[test]
fn parallel_transfers_preserve_each_file() {
    super::support::install_mint(|engine| engine.task_spawner());
    let engine = file_engine().expect("engine");
    let clock = engine.handle();
    let tasks = super::support::tasks(&engine);
    let scenario_tasks = tasks.clone();
    let root = super::support::tempdir("switchboard-files-parallel-");
    let root_path = root.path().to_path_buf();
    let outgoing = root_path.join("share").join("To phone");
    fs::create_dir_all(&outgoing).expect("To phone");
    fs::write(outgoing.join("photo.png"), [1, 2, 3]).expect("fixture");
    run_file_task(&tasks, async move {
        let host = Host::start(&root_path, None, &clock, &scenario_tasks).await?;
        let key = SecretKey::generate();
        let first = Phone::new(
            key.clone(),
            host.grant.clone(),
            host.address.clone(),
            clock.clone(),
        )
        .await?;
        first.client.list().await?;
        let phones = [
            Phone::new(
                key.clone(),
                host.grant.clone(),
                host.address.clone(),
                clock.clone(),
            )
            .await?,
            Phone::new(
                key.clone(),
                host.grant.clone(),
                host.address.clone(),
                clock.clone(),
            )
            .await?,
            Phone::new(
                key.clone(),
                host.grant.clone(),
                host.address.clone(),
                clock.clone(),
            )
            .await?,
            Phone::new(
                key.clone(),
                host.grant.clone(),
                host.address.clone(),
                clock.clone(),
            )
            .await?,
        ];
        let [p0, p1, p2, p3] = &phones;
        let (a, b, c, d) = tokio::join!(download(p0), download(p1), download(p2), download(p3),);
        for bytes in [a?, b?, c?, d?] {
            assert_eq!(bytes, [1, 2, 3]);
        }
        let (a, b, c, d) = tokio::join!(
            parallel_upload(p0, "parallel-0.txt"),
            parallel_upload(p1, "parallel-1.txt"),
            parallel_upload(p2, "parallel-2.txt"),
            parallel_upload(p3, "parallel-3.txt"),
        );
        a?;
        b?;
        c?;
        d?;
        for index in 0..4 {
            assert_eq!(
                fs::read(
                    root_path
                        .join("share")
                        .join("From phone")
                        .join(format!("parallel-{index}.txt"))
                )?,
                b"parallel"
            );
        }
        for phone in phones {
            phone.close().await;
        }
        first.close().await;
        host.stop().await?;
        Ok(())
    })
    .expect("parallel transfer scenario");
}

async fn download(phone: &Phone) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    phone
        .client
        .download("photo.png", &mut bytes, |_, _| {})
        .await?;
    Ok(bytes)
}

async fn parallel_upload(phone: &Phone, name: &str) -> Result<()> {
    phone
        .client
        .upload(name, 8, &mut &b"parallel"[..], |_, _| {})
        .await
}

#[test]
fn seeds_traverse_exchange_outcomes() {
    super::support::install_mint(|engine| engine.task_spawner());
    let mut list = [false; 2];
    let mut download = [false; 2];
    let mut upload = [false; 2];
    let mut raw_error = false;
    let mut raw_denied = false;
    let mut ack = false;
    for case in seeds() {
        let observation = case.execute().expect("exchange seed executes");
        for step in observation.steps {
            match step.outcome {
                Outcome::List { failed, .. } => list[usize::from(failed)] = true,
                Outcome::Download { bytes } => download[usize::from(bytes.is_some())] = true,
                Outcome::Upload { published } => upload[usize::from(published)] = true,
                Outcome::Raw { response } => {
                    raw_error |= response == "Error";
                    raw_denied |= response == "Denied";
                }
                Outcome::Ack => ack = true,
            }
        }
    }
    assert!(
        list.into_iter().all(|seen| seen),
        "list success and failure are exercised"
    );
    assert!(
        download.into_iter().all(|seen| seen),
        "download success and failure are exercised"
    );
    assert!(
        upload.into_iter().all(|seen| seen),
        "upload success and failure are exercised"
    );
    assert!(
        raw_error && raw_denied,
        "raw errors and denials are exercised"
    );
    assert!(ack, "control operations are exercised");
}
