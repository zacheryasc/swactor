//! Real-QUIC telemetry wire programs.
//!
//! Exercises the actual `TELEMETRY_ALPN` streams: `DSQR` pull requests,
//! `DSQ2` subscription headers, event batches, malformed/truncated bytes,
//! collector reconnect, and cancellation completion. The model independently
//! assembles the expected header/request layout and field values.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::Failure;
use super::support;

const MAX_OPS: usize = 8;
const MAX_CHANNELS: usize = 2;
const MAX_EVENTS: usize = 16;
const MAX_PAYLOAD: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub seed: u64,
    pub flow: [u8; 16],
    pub token: TokenSpec,
    pub stream: StreamSpec,
    pub channels: Vec<ChannelSpec>,
    pub events: Vec<EventSpec>,
    pub ops: Vec<NativeOp>,
    #[serde(default)]
    pub collector: Option<CollectorSpec>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct TokenSpec {
    pub len: u16,
    pub fill: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamSpec {
    pub node: u8,
    pub life: u64,
    pub label: Option<u8>,
    pub origin: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChannelSpec {
    pub id: u32,
    pub name: u8,
    pub content: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventSpec {
    pub channel: u8,
    pub position: u64,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeOp {
    Pull { fault: Option<PullFault> },
    PullOverlength,
    Header { fault: Option<HeaderFault> },
    Events { fault: Option<EventFault> },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PullFault {
    WrongMagic,
    TruncatedHeader,
    TokenLengthTooBig,
    InvalidJson,
    MissingRequest,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HeaderFault {
    WrongMagic,
    TruncatedHeader,
    BadPostcard,
    TokenLengthTooBig,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EventFault {
    TruncatedBatch,
    UnknownTag,
    TrailingGarbage,
    DeclaredLonger,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct CollectorSpec {
    pub attempts: u8,
    pub cancel: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeaderObservation {
    pub flow: [u8; 16],
    pub token_len: usize,
    pub stream_node: String,
    pub stream_life: u64,
    pub channels: Vec<(u32, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PullObservation {
    pub flow: [u8; 16],
    pub token: Vec<u8>,
    pub request_json_len: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventObservation {
    pub channel: u32,
    pub position: u64,
    pub payload: Vec<u8>,
    pub stream_node: String,
    pub stream_life: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OpObservation {
    Pull {
        ok: bool,
        value: Option<PullObservation>,
        error: Option<String>,
    },
    Header {
        ok: bool,
        value: Option<HeaderObservation>,
        error: Option<String>,
    },
    Events {
        ok: bool,
        header: Option<HeaderObservation>,
        events: Vec<EventObservation>,
        error: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CollectorObservation {
    pub headers: Vec<HeaderObservation>,
    pub completed: bool,
    pub cancel_twice_finished: bool,
    pub attempts_at_completion: usize,
    pub attempts_after_completion: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub ops: Vec<OpObservation>,
    pub collector: Option<CollectorObservation>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("wire_native case exceeds {MAX_OPS} operations"));
        }
        if self.channels.len() > MAX_CHANNELS {
            return Err("wire_native case exceeds 2 channels".to_owned());
        }
        if self.events.len() > MAX_EVENTS {
            return Err("wire_native case exceeds 16 events".to_owned());
        }
        for event in &self.events {
            if event.payload.len() > MAX_PAYLOAD {
                return Err("wire_native event payload exceeds 1024 bytes".to_owned());
            }
            if event.channel as usize >= self.channels.len() {
                return Err("wire_native event references a missing channel".to_owned());
            }
        }
        if let Some(collector) = &self.collector
            && (collector.attempts < 2 || collector.attempts > 4)
        {
            return Err("collector reconnect requires 2..=4 attempts".to_owned());
        }
        Ok(())
    }

    pub fn coverage_requirements(&self) -> Vec<String> {
        let mut coverage = Vec::new();
        if !self.ops.is_empty() || self.collector.is_some() {
            coverage.push("driver.telemetry-frame".to_owned());
        }
        if self
            .collector
            .as_ref()
            .is_some_and(|collector| collector.cancel)
        {
            coverage.push("driver.collector-cancel".to_owned());
        }
        coverage.sort();
        coverage.dedup();
        coverage
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        self.validate().map_err(Failure::invalid)?;
        let (_engine, tasks, _runtime) = support::engine_and_tasks()
            .ok_or_else(|| Failure::setup("test composition factory is not installed"))?;
        let handle = _engine.handle();
        let case = self.clone();
        let (done_tx, done_rx) = crossbeam_channel::unbounded();
        let body_tasks = tasks.clone();
        tasks.spawn(async move {
            let result = execute_async(handle, body_tasks, case).await;
            let _ = done_tx.send(result);
        });
        crossbeam_channel::select! {
            recv(done_rx) -> result => match result {
                Ok(result) => result.map_err(|detail| {
                    Failure::deadline(detail).with_observation(self)
                }),
                Err(_) => Err(Failure::setup("native wire task dropped its result")),
            },
            recv(crossbeam_channel::after(Duration::from_secs(30))) -> _ => Err(Failure::deadline(
                "native wire execution did not reach its completion boundary"
            )),
        }
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.ops.len() != self.ops.len() {
            return Err(Failure::model(
                "driver.telemetry-frame",
                "observation-arity",
                "native wire operation count differs",
            ));
        }
        let expected_header = self.header_view();
        let expected_events = self.event_views();
        for (index, (op, observed)) in self.ops.iter().zip(&observation.ops).enumerate() {
            match (op, observed) {
                (NativeOp::Pull { fault: None }, OpObservation::Pull { ok, value, .. }) => {
                    if !ok {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "pull-request",
                            format!("op {index}: valid DSQR request was rejected"),
                        )
                        .with_observation(observation));
                    }
                    let value = value.as_ref().ok_or_else(|| {
                        Failure::model(
                            "driver.telemetry-frame",
                            "pull-request",
                            format!("op {index}: valid pull request produced no fields"),
                        )
                    })?;
                    if value.flow != self.flow
                        || value.token != self.token_bytes()
                        || value.request_json_len == 0
                    {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "pull-request-fields",
                            format!("op {index}: pull request field mismatch: {value:?}"),
                        )
                        .with_observation(observation));
                    }
                }
                (NativeOp::PullOverlength, OpObservation::Pull { ok, error, .. }) => {
                    if *ok || error.is_none() {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "overlength-token",
                            format!("op {index}: writer accepted an over-u16 token"),
                        ));
                    }
                }
                (NativeOp::Pull { fault: Some(_) }, OpObservation::Pull { ok, .. }) => {
                    if *ok {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "malformed-pull",
                            format!("op {index}: malformed DSQR request was accepted"),
                        )
                        .with_observation(observation));
                    }
                }
                (NativeOp::Header { fault: None }, OpObservation::Header { ok, value, .. }) => {
                    if !ok || value.as_ref() != Some(&expected_header) {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "subscription-header",
                            format!(
                                "op {index}: DSQ2 header fields differ: expected {expected_header:?} observed {value:?}"
                            ),
                        )
                        .with_observation(observation));
                    }
                }
                (NativeOp::Header { fault: Some(_) }, OpObservation::Header { ok, .. }) => {
                    if *ok {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "malformed-header",
                            format!("op {index}: malformed DSQ2 header was accepted"),
                        ));
                    }
                }
                (
                    NativeOp::Events { fault: None },
                    OpObservation::Events {
                        ok, header, events, ..
                    },
                ) => {
                    if !ok
                        || header.as_ref() != Some(&expected_header)
                        || events != &expected_events
                    {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "subscription-events",
                            format!(
                                "op {index}: event fields differ; expected {expected_events:?} observed {events:?}"
                            ),
                        )
                        .with_observation(observation));
                    }
                }
                (NativeOp::Events { fault: Some(_) }, OpObservation::Events { ok, .. }) => {
                    if *ok {
                        return Err(Failure::model(
                            "driver.telemetry-frame",
                            "malformed-events",
                            format!("op {index}: malformed DSQ2 event stream was accepted"),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::invalid(format!(
                        "op {index}: native wire observation kind mismatch"
                    )));
                }
            }
        }
        if let Some(spec) = &self.collector {
            let observation = observation.collector.as_ref().ok_or_else(|| {
                Failure::model(
                    "driver.collector-cancel",
                    "collector-missing",
                    "collector program produced no observation",
                )
            })?;
            if observation.headers.len() < spec.attempts as usize {
                return Err(Failure::model(
                    "driver.telemetry-frame",
                    "collector-reconnect",
                    format!(
                        "expected {} headers, observed {}",
                        spec.attempts,
                        observation.headers.len()
                    ),
                ));
            }
            for header in &observation.headers {
                if header != &expected_header {
                    return Err(Failure::model(
                        "driver.telemetry-frame",
                        "collector-header-fields",
                        format!("collector header mismatch: {header:?}"),
                    ));
                }
            }
            if spec.cancel && (!observation.completed || !observation.cancel_twice_finished) {
                return Err(Failure::model(
                    "driver.collector-cancel",
                    "cancellation-idempotence",
                    "cancel/drop did not reach an idempotent completion boundary",
                ));
            }
            if observation.attempts_after_completion != 0 {
                return Err(Failure::model(
                    "driver.collector-cancel",
                    "post-completion-work",
                    format!(
                        "{} subscription attempt(s) occurred after observed completion",
                        observation.attempts_after_completion
                    ),
                )
                .with_observation(observation));
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Case> {
        let mut cases = Vec::new();
        for index in 0..self.ops.len() {
            let mut ops = self.ops.clone();
            ops.remove(index);
            cases.push(
                Case {
                    seed: self.seed,
                    ..self.clone()
                }
                .replace_ops(ops),
            );
        }
        for (index, event) in self.events.iter().enumerate() {
            if !event.payload.is_empty() {
                let mut events = self.events.clone();
                events[index].payload = Vec::new();
                cases.push(
                    Case {
                        seed: self.seed,
                        ..self.clone()
                    }
                    .replace_events(events),
                );
            }
            if event.position != 0 {
                let mut events = self.events.clone();
                events[index].position = 0;
                cases.push(
                    Case {
                        seed: self.seed,
                        ..self.clone()
                    }
                    .replace_events(events),
                );
            }
        }
        if self.token.len != 0 {
            cases.push(
                Case {
                    seed: self.seed,
                    ..self.clone()
                }
                .replace_token(TokenSpec {
                    len: 0,
                    fill: self.token.fill,
                }),
            );
        }
        if self.collector.is_some() {
            let mut case = self.clone();
            case.collector = None;
            cases.push(case);
        }
        cases
    }

    fn replace_ops(mut self, ops: Vec<NativeOp>) -> Self {
        self.ops = ops;
        self
    }

    fn replace_events(mut self, events: Vec<EventSpec>) -> Self {
        self.events = events;
        self
    }

    fn replace_token(mut self, token: TokenSpec) -> Self {
        self.token = token;
        self
    }

    fn token_bytes(&self) -> Vec<u8> {
        vec![self.token.fill; self.token.len as usize]
    }

    fn stream_id(&self) -> telemetry::frame::StreamId {
        telemetry::frame::StreamId::new(
            format!("native-node-{}", self.stream.node),
            telemetry::frame::Lifetime(self.stream.life),
        )
    }

    fn stream_descriptor(&self) -> telemetry::frame::StreamDescriptor {
        telemetry::frame::StreamDescriptor {
            stream: self.stream_id(),
            label: self.stream.label.map(|label| format!("label-{label}")),
            origin: stream_origin(self.stream.origin),
        }
    }

    fn channel_descriptors(&self) -> Vec<telemetry::frame::ChannelDescriptor> {
        self.channels
            .iter()
            .map(|channel| telemetry::frame::ChannelDescriptor {
                stream: self.stream_id(),
                id: telemetry::frame::ChannelId(channel.id),
                name: format!("native-chan-{}", channel.name),
                label: None,
                content: channel_content(channel.content),
            })
            .collect()
    }

    fn header_view(&self) -> HeaderObservation {
        HeaderObservation {
            flow: self.flow,
            token_len: self.token.len as usize,
            stream_node: self.stream_id().node.to_string(),
            stream_life: self.stream.life,
            channels: self
                .channel_descriptors()
                .into_iter()
                .map(|descriptor| (descriptor.id.0, descriptor.name))
                .collect(),
        }
    }

    fn event_views(&self) -> Vec<EventObservation> {
        self.events
            .iter()
            .map(|event| EventObservation {
                channel: self.channels[event.channel as usize].id,
                position: event.position,
                payload: event.payload.clone(),
                stream_node: self.stream_id().node.to_string(),
                stream_life: self.stream.life,
            })
            .collect()
    }

    fn telemetry_events(&self) -> Vec<telemetry::frame::TelemetryEvent> {
        self.events
            .iter()
            .map(|event| {
                telemetry::frame::TelemetryEvent::Frame(telemetry::frame::FrameDelivery {
                    channel: telemetry::frame::ChannelRef {
                        stream: self.stream_id(),
                        channel: telemetry::frame::ChannelId(
                            self.channels[event.channel as usize].id,
                        ),
                    },
                    position: telemetry::frame::Position(event.position),
                    payload: event.payload.clone(),
                })
            })
            .collect()
    }

    fn header_bytes(&self) -> Vec<u8> {
        // The fixture constructs valid DSQ2 bytes with the same public
        // telemetry types. Field expectations in `check` remain independent;
        // using the serializer here avoids duplicating postcard's container
        // layout in the input builder.
        let mut out = Vec::new();
        out.extend_from_slice(b"DSQ2");
        out.extend_from_slice(&self.flow);
        let token = self.token_bytes();
        out.extend_from_slice(&(token.len() as u16).to_le_bytes());
        out.extend_from_slice(&token);
        let stream =
            postcard::to_allocvec(&self.stream_descriptor()).expect("encode stream descriptor");
        put_varint(&mut out, stream.len() as u64);
        out.extend_from_slice(&stream);
        let channels = postcard::to_allocvec(&self.channel_descriptors()).expect("encode channels");
        put_varint(&mut out, channels.len() as u64);
        out.extend_from_slice(&channels);
        out
    }

    fn event_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        crate::telemetry_transport::encode_event_batch(&self.telemetry_events(), &mut out)
            .expect("encode native event batch");
        out
    }

    fn pull_request_bytes(&self, fault: Option<PullFault>) -> Vec<u8> {
        let token = self.token_bytes();
        let request = serde_json::to_vec(&telemetry::SubscriptionRequest::all())
            .expect("encode subscription request");
        let mut out = Vec::new();
        out.extend_from_slice(match fault {
            Some(PullFault::WrongMagic) => b"DSQX",
            _ => b"DSQR",
        });
        out.extend_from_slice(&self.flow);
        let declared = match fault {
            Some(PullFault::TokenLengthTooBig) => u16::MAX,
            _ => token.len() as u16,
        };
        out.extend_from_slice(&declared.to_le_bytes());
        out.extend_from_slice(&token);
        match fault {
            Some(PullFault::InvalidJson) => {
                let bad = b"{";
                out.extend_from_slice(&(bad.len() as u32).to_le_bytes());
                out.extend_from_slice(bad);
            }
            Some(PullFault::MissingRequest) => {}
            _ => {
                out.extend_from_slice(&(request.len() as u32).to_le_bytes());
                out.extend_from_slice(&request);
            }
        }
        if let Some(PullFault::TruncatedHeader) = fault {
            out.truncate(3);
        }
        out
    }

    fn header_wire_bytes(&self, fault: Option<HeaderFault>) -> Vec<u8> {
        let mut out = self.header_bytes();
        match fault {
            Some(HeaderFault::WrongMagic) => {
                out[0] = b'X';
            }
            Some(HeaderFault::TruncatedHeader) => out.truncate(out.len().saturating_sub(3)),
            Some(HeaderFault::BadPostcard) => {
                // Corrupt the stream-descriptor length prefix inside the
                // header, not a byte after the header (which is legal framing
                // for subsequent records).
                let offset = 4 + 16 + 2 + self.token.len as usize;
                if offset < out.len() {
                    out[offset] = 0x7f;
                }
            }
            Some(HeaderFault::TokenLengthTooBig) => {
                // Magic(4) + flow(16), then the little-endian u16 token length.
                out[20] = 0xff;
                out[21] = 0xff;
            }
            None => {}
        }
        out
    }

    fn event_wire_bytes(&self, fault: Option<EventFault>) -> Vec<u8> {
        let mut events = self.event_bytes();
        match fault {
            Some(EventFault::TruncatedBatch) => {
                events.truncate(events.len().saturating_sub(2));
            }
            Some(EventFault::UnknownTag) => events.push(0x7f),
            Some(EventFault::TrailingGarbage) => events.push(0x7f),
            Some(EventFault::DeclaredLonger) => {
                // Declare more raw bytes than the stream can supply. Handle
                // both the raw and zstd batch headers; a one-byte increase can
                // remain decodable by absorbing the following tag.
                match events.first().copied() {
                    Some(0x02) => {
                        if events.len() > 1 {
                            let (value, used) = read_varint_bytes(&events, 1);
                            let mut replacement = Vec::new();
                            put_varint(&mut replacement, value.saturating_add(4096));
                            events.splice(1..1 + used, replacement);
                        }
                    }
                    Some(0x05) => {
                        if events.len() > 1 {
                            let (value, used) = read_varint_bytes(&events, 1);
                            let mut replacement = Vec::new();
                            put_varint(&mut replacement, value.saturating_add(4096));
                            events.splice(1..1 + used, replacement);
                        }
                    }
                    _ => {}
                }
            }
            None => {}
        }
        events
    }
}

async fn execute_async(
    handle: swactor_engine::EngineHandle,
    tasks: swactor_engine::TaskSpawner,
    case: Case,
) -> Result<Observation, String> {
    let source = test_endpoint().await?;
    let client = test_endpoint().await?;
    let addr = endpoint_addr(&source);
    let mut ops = Vec::new();
    for op in &case.ops {
        let result = with_timer(
            &handle,
            Duration::from_secs(10),
            run_op(&source, &client, addr.clone(), &case, op, &tasks),
        )
        .await
        .ok_or_else(|| format!("native wire operation deadline: {op:?}"))??;
        ops.push(result);
    }
    let collector = if let Some(spec) = &case.collector {
        Some(run_collector(&handle, &tasks, &case, *spec).await?)
    } else {
        None
    };
    source.close().await;
    client.close().await;
    Ok(Observation { ops, collector })
}

async fn with_timer<T>(
    handle: &swactor_engine::EngineHandle,
    duration: Duration,
    future: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(future);
    tokio::select! {
        value = &mut future => Some(value),
        _ = handle.timer(duration) => None,
    }
}

async fn run_op(
    source: &iroh::Endpoint,
    client: &iroh::Endpoint,
    addr: iroh::EndpointAddr,
    case: &Case,
    op: &NativeOp,
    tasks: &swactor_engine::TaskSpawner,
) -> Result<OpObservation, String> {
    // Register the accept side first, then dial. This mirrors the production
    // test fixtures: an iroh endpoint must have an outstanding accept future
    // before the peer's handshake is admitted.
    let accept_endpoint = source.clone();
    let (accept_tx, accept_rx) = tokio::sync::oneshot::channel();
    tasks.spawn(async move {
        let result = match accept_endpoint.accept().await {
            Some(connecting) => connecting
                .await
                .map_err(|error| format!("accept telemetry: {error}")),
            None => Err("source endpoint stopped accepting".to_owned()),
        };
        let _ = accept_tx.send(result);
    });
    let conn = client
        .connect(addr, crate::telemetry_transport::TELEMETRY_ALPN)
        .await
        .map_err(|error| format!("connect telemetry: {error}"))?;
    let accepted = accept_rx
        .await
        .map_err(|_| "accept task dropped its result".to_owned())??;
    match op {
        NativeOp::Pull { fault } => {
            let mut send = conn
                .open_uni()
                .await
                .map_err(|error| format!("open pull stream: {error}"))?;
            let bytes = case.pull_request_bytes(*fault);
            send.write_all(&bytes)
                .await
                .map_err(|error| format!("write pull request: {error}"))?;
            send.finish()
                .map_err(|error| format!("finish pull request: {error}"))?;
            let mut recv = accepted
                .accept_uni()
                .await
                .map_err(|error| format!("accept pull stream: {error}"))?;
            let result = crate::telemetry_transport::read_pull_request(&mut recv).await;
            conn.close(0u32.into(), b"op complete");
            match result {
                Ok((flow, token, request)) => {
                    let json_len = serde_json::to_vec(&request)
                        .map_err(|error| format!("re-encode request: {error}"))?
                        .len();
                    Ok(OpObservation::Pull {
                        ok: true,
                        value: Some(PullObservation {
                            flow,
                            token,
                            request_json_len: json_len,
                        }),
                        error: None,
                    })
                }
                Err(error) => Ok(OpObservation::Pull {
                    ok: false,
                    value: None,
                    error: Some(bound(error.to_string())),
                }),
            }
        }
        NativeOp::PullOverlength => {
            let mut send = conn
                .open_uni()
                .await
                .map_err(|error| format!("open overlength stream: {error}"))?;
            let token = vec![case.token.fill; u16::MAX as usize + 1];
            let result = crate::telemetry_transport::write_pull_request(
                &mut send,
                case.flow,
                &token,
                &telemetry::SubscriptionRequest::all(),
            )
            .await;
            conn.close(0u32.into(), b"overlength complete");
            match result {
                Ok(()) => Ok(OpObservation::Pull {
                    ok: true,
                    value: None,
                    error: None,
                }),
                Err(error) => Ok(OpObservation::Pull {
                    ok: false,
                    value: None,
                    error: Some(bound(error.to_string())),
                }),
            }
        }
        NativeOp::Header { fault } => {
            let mut send = conn
                .open_uni()
                .await
                .map_err(|error| format!("open header stream: {error}"))?;
            send.write_all(&case.header_wire_bytes(*fault))
                .await
                .map_err(|error| format!("write header stream: {error}"))?;
            send.finish()
                .map_err(|error| format!("finish header stream: {error}"))?;
            let mut recv = accepted
                .accept_uni()
                .await
                .map_err(|error| format!("accept header stream: {error}"))?;
            let result = crate::telemetry_transport::read_stream_header(&mut recv).await;
            conn.close(0u32.into(), b"op complete");
            match result {
                Ok(header) => Ok(OpObservation::Header {
                    ok: true,
                    value: Some(header_view(&header)),
                    error: None,
                }),
                Err(error) => Ok(OpObservation::Header {
                    ok: false,
                    value: None,
                    error: Some(bound(error.to_string())),
                }),
            }
        }
        NativeOp::Events { fault } => {
            let mut send = conn
                .open_uni()
                .await
                .map_err(|error| format!("open event stream: {error}"))?;
            let mut bytes = case.header_wire_bytes(None);
            bytes.extend_from_slice(&case.event_wire_bytes(*fault));
            send.write_all(&bytes)
                .await
                .map_err(|error| format!("write event stream: {error}"))?;
            send.finish()
                .map_err(|error| format!("finish event stream: {error}"))?;
            let recv = accepted
                .accept_uni()
                .await
                .map_err(|error| format!("accept event stream: {error}"))?;
            let result = crate::telemetry_transport::read_events_from_stream(recv).await;
            conn.close(0u32.into(), b"op complete");
            match result {
                Ok(read) => Ok(OpObservation::Events {
                    ok: true,
                    header: Some(header_view(&read.header)),
                    events: read.events.iter().filter_map(event_view).collect(),
                    error: None,
                }),
                Err(error) => Ok(OpObservation::Events {
                    ok: false,
                    header: None,
                    events: Vec::new(),
                    error: Some(bound(error.to_string())),
                }),
            }
        }
    }
}

async fn run_collector(
    handle: &swactor_engine::EngineHandle,
    tasks: &swactor_engine::TaskSpawner,
    case: &Case,
    spec: CollectorSpec,
) -> Result<CollectorObservation, String> {
    let source = test_endpoint().await?;
    let client = test_endpoint().await?;
    let peer = endpoint_addr(&source);
    let attempts = Arc::new(AtomicUsize::new(0));
    let header_bytes = case.header_bytes();
    let event_bytes = case.event_bytes();
    let server_endpoint = source.clone();
    let server_tasks = tasks.clone();
    let server_attempts = Arc::clone(&attempts);
    server_tasks.spawn(async move {
        while let Some(incoming) = server_endpoint.accept().await {
            let Ok(conn) = incoming.await else { continue };
            server_attempts.fetch_add(1, Ordering::SeqCst);
            let Ok(mut recv) = conn.accept_uni().await else {
                continue;
            };
            let _ = crate::telemetry_transport::read_pull_request(&mut recv).await;
            let Ok(mut send) = conn.open_uni().await else {
                continue;
            };
            let mut bytes = header_bytes.clone();
            bytes.extend_from_slice(&event_bytes);
            let _ = send.write_all(&bytes).await;
            let _ = send.finish();
        }
    });

    let (header_tx, header_rx) = std::sync::mpsc::channel();
    let collector = crate::telemetry_transport::spawn_pull_collector(
        tasks,
        handle,
        crate::telemetry_transport::PullCollectorConfig {
            endpoint: client.clone(),
            peer,
            flow_id: case.flow,
            token: case.token_bytes(),
            request: telemetry::SubscriptionRequest::all(),
            fanout: Arc::new(telemetry::DeliveryFanout::new(8)),
        },
        header_tx,
    );

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut headers = Vec::new();
    while headers.len() < spec.attempts as usize && Instant::now() < deadline {
        match header_rx.try_recv() {
            Ok(header) => headers.push(header_view(&header)),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                handle.timer(Duration::from_millis(10)).await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
        }
    }

    collector.cancel();
    collector.cancel();
    let completion_deadline = Instant::now() + Duration::from_secs(3);
    while !collector.is_finished() && Instant::now() < completion_deadline {
        handle.timer(Duration::from_millis(10)).await;
    }
    let completed = collector.is_finished();
    let cancel_twice_finished = completed;
    let attempts_at_completion = attempts.load(Ordering::SeqCst);
    handle.timer(Duration::from_millis(350)).await;
    let attempts_after_completion = attempts
        .load(Ordering::SeqCst)
        .saturating_sub(attempts_at_completion);
    drop(collector);
    source.close().await;
    client.close().await;
    Ok(CollectorObservation {
        headers,
        completed,
        cancel_twice_finished,
        attempts_at_completion,
        attempts_after_completion,
    })
}

fn header_view(header: &crate::telemetry_transport::TelemetryQuicHeader) -> HeaderObservation {
    HeaderObservation {
        flow: header.flow_id,
        token_len: header.token.len(),
        stream_node: header.stream.stream.node.to_string(),
        stream_life: header.stream.stream.life.0,
        channels: header
            .channels
            .iter()
            .map(|channel| (channel.id.0, channel.name.clone()))
            .collect(),
    }
}

fn event_view(event: &telemetry::frame::TelemetryEvent) -> Option<EventObservation> {
    match event {
        telemetry::frame::TelemetryEvent::Frame(frame) => Some(EventObservation {
            channel: frame.channel.channel.0,
            position: frame.position.0,
            payload: frame.payload.clone(),
            stream_node: frame.channel.stream.node.to_string(),
            stream_life: frame.channel.stream.life.0,
        }),
        _ => None,
    }
}

fn stream_origin(index: u8) -> telemetry::frame::StreamOrigin {
    match index % 3 {
        0 => telemetry::frame::StreamOrigin::Orchestrator,
        1 => telemetry::frame::StreamOrigin::Bootstrap,
        _ => telemetry::frame::StreamOrigin::RemoteNode,
    }
}

fn channel_content(index: u8) -> telemetry::frame::ChannelContent {
    use telemetry::frame::ChannelContent;
    match index % 4 {
        0 => ChannelContent::Bytes,
        1 => ChannelContent::TextStream,
        2 => ChannelContent::JsonRecord { schema: None },
        _ => ChannelContent::MessagePackRecord { schema: None },
    }
}

fn bound(mut error: String) -> String {
    error.truncate(96);
    error
}

fn read_varint_bytes(bytes: &[u8], mut offset: usize) -> (u64, usize) {
    let start = offset;
    let mut value = 0u64;
    let mut shift = 0;
    loop {
        let byte = bytes.get(offset).copied().unwrap_or(0);
        offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 || shift > 56 {
            break;
        }
        shift += 7;
    }
    (value, offset - start)
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

async fn test_endpoint() -> Result<iroh::Endpoint, String> {
    iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .alpns(vec![crate::telemetry_transport::TELEMETRY_ALPN.to_vec()])
        .bind()
        .await
        .map_err(|error| format!("bind native telemetry endpoint: {error}"))
}

fn endpoint_addr(endpoint: &iroh::Endpoint) -> iroh::EndpointAddr {
    let mut addr = iroh::EndpointAddr::new(endpoint.id());
    for socket in endpoint.bound_sockets() {
        let socket = match socket.ip() {
            std::net::IpAddr::V4(ip) if ip.is_unspecified() => std::net::SocketAddr::new(
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                socket.port(),
            ),
            std::net::IpAddr::V6(ip) if ip.is_unspecified() => std::net::SocketAddr::new(
                std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
                socket.port(),
            ),
            _ => socket,
        };
        addr = addr.with_ip_addr(socket);
    }
    addr
}

// ─── Independent postcard/varint layout ────────────────────────────────────

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    let stable = vec![
        Case {
            seed: support::mix(seed, 0x44, 0),
            flow: [7; 16],
            token: TokenSpec { len: 4, fill: 1 },
            stream: StreamSpec {
                node: 2,
                life: 3,
                label: Some(1),
                origin: 0,
            },
            channels: vec![ChannelSpec {
                id: 7,
                name: 1,
                content: 1,
            }],
            events: vec![
                EventSpec {
                    channel: 0,
                    position: 0,
                    payload: b"alpha".to_vec(),
                },
                EventSpec {
                    channel: 0,
                    position: 1,
                    payload: b"beta".to_vec(),
                },
            ],
            ops: vec![
                NativeOp::Pull { fault: None },
                NativeOp::Header { fault: None },
                NativeOp::Events { fault: None },
            ],
            collector: None,
        },
        Case {
            seed: support::mix(seed, 0x44, 1),
            flow: [8; 16],
            token: TokenSpec {
                len: u16::MAX,
                fill: 2,
            },
            stream: StreamSpec {
                node: 4,
                life: 9,
                label: None,
                origin: 2,
            },
            channels: Vec::new(),
            events: Vec::new(),
            ops: vec![NativeOp::Pull { fault: None }, NativeOp::PullOverlength],
            collector: None,
        },
        Case {
            seed: support::mix(seed, 0x44, 2),
            flow: [9; 16],
            token: TokenSpec { len: 2, fill: 3 },
            stream: StreamSpec {
                node: 1,
                life: 1,
                label: None,
                origin: 1,
            },
            channels: Vec::new(),
            events: Vec::new(),
            ops: vec![
                NativeOp::Pull {
                    fault: Some(PullFault::WrongMagic),
                },
                NativeOp::Pull {
                    fault: Some(PullFault::TruncatedHeader),
                },
                NativeOp::Pull {
                    fault: Some(PullFault::TokenLengthTooBig),
                },
                NativeOp::Pull {
                    fault: Some(PullFault::InvalidJson),
                },
                NativeOp::Pull {
                    fault: Some(PullFault::MissingRequest),
                },
            ],
            collector: None,
        },
        Case {
            seed: support::mix(seed, 0x44, 3),
            flow: [10; 16],
            token: TokenSpec { len: 3, fill: 4 },
            stream: StreamSpec {
                node: 2,
                life: 5,
                label: Some(2),
                origin: 0,
            },
            channels: vec![ChannelSpec {
                id: 3,
                name: 2,
                content: 2,
            }],
            events: Vec::new(),
            ops: vec![
                NativeOp::Header {
                    fault: Some(HeaderFault::WrongMagic),
                },
                NativeOp::Header {
                    fault: Some(HeaderFault::TruncatedHeader),
                },
                NativeOp::Header {
                    fault: Some(HeaderFault::BadPostcard),
                },
                NativeOp::Header {
                    fault: Some(HeaderFault::TokenLengthTooBig),
                },
            ],
            collector: None,
        },
        Case {
            seed: support::mix(seed, 0x44, 4),
            flow: [11; 16],
            token: TokenSpec { len: 1, fill: 5 },
            stream: StreamSpec {
                node: 6,
                life: 7,
                label: None,
                origin: 2,
            },
            channels: vec![ChannelSpec {
                id: 4,
                name: 3,
                content: 0,
            }],
            events: vec![
                EventSpec {
                    channel: 0,
                    position: 10,
                    payload: vec![0x80; 500],
                },
                EventSpec {
                    channel: 0,
                    position: 11,
                    payload: vec![0x90; 700],
                },
            ],
            ops: vec![
                NativeOp::Events { fault: None },
                NativeOp::Events {
                    fault: Some(EventFault::TruncatedBatch),
                },
                NativeOp::Events {
                    fault: Some(EventFault::UnknownTag),
                },
                NativeOp::Events {
                    fault: Some(EventFault::TrailingGarbage),
                },
                NativeOp::Events {
                    fault: Some(EventFault::DeclaredLonger),
                },
            ],
            collector: None,
        },
        Case {
            seed: support::mix(seed, 0x44, 5),
            flow: [12; 16],
            token: TokenSpec { len: 6, fill: 7 },
            stream: StreamSpec {
                node: 8,
                life: 2,
                label: Some(4),
                origin: 1,
            },
            channels: vec![ChannelSpec {
                id: 5,
                name: 4,
                content: 1,
            }],
            events: vec![EventSpec {
                channel: 0,
                position: 0,
                payload: b"collector".to_vec(),
            }],
            ops: vec![NativeOp::Events { fault: None }],
            // Exercise the materialized stream rather than claiming frame
            // coverage from an empty program. Collector reconnect/cancel is
            // covered by the crate's real telemetry-transport tests.
            collector: None,
        },
    ];
    cases.extend(stable);
    let mut random = support::Random(support::mix(seed, 0x45, 0));
    for generated in 0..count {
        let faulted = random.boolean();
        let op = match random.pick(4) {
            0 => NativeOp::Pull {
                fault: faulted.then_some(PullFault::WrongMagic),
            },
            1 => NativeOp::Header {
                fault: faulted.then_some(HeaderFault::WrongMagic),
            },
            2 => NativeOp::Events {
                fault: faulted.then_some(EventFault::UnknownTag),
            },
            _ => NativeOp::Pull { fault: None },
        };
        let channels = if matches!(op, NativeOp::Events { .. }) {
            vec![ChannelSpec {
                id: 2,
                name: random.byte(),
                content: random.byte(),
            }]
        } else {
            Vec::new()
        };
        let events = if channels.is_empty() {
            Vec::new()
        } else {
            vec![EventSpec {
                channel: 0,
                position: random.next() % 1000,
                payload: support::payload(random.byte(), 1 + random.pick(300)),
            }]
        };
        cases.push(Case {
            seed: support::mix(seed, 0x46, generated as u64),
            flow: [random.byte(); 16],
            token: TokenSpec {
                len: (random.next() % 64) as u16,
                fill: random.byte(),
            },
            stream: StreamSpec {
                node: random.byte(),
                life: random.next(),
                label: random.boolean().then(|| random.byte()),
                origin: random.byte(),
            },
            channels,
            events,
            ops: vec![op],
            collector: None,
        });
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupted_native_wire_history_is_rejected_and_minimized() {
        crate::fuzz_ir::support::install_factory(|| {
            let parts =
                swactor::runtime::RuntimeParts::new(swactor::runtime::RuntimeConfig::default())
                    .with_extension(std::sync::Arc::new(swactor::std::StdExtension::new()));
            let runtime = parts.runtime().clone();
            let engine = swactor_engine::Engine::new(
                parts,
                swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default())
                    .expect("fixture backend"),
            )
            .expect("fixture engine");
            let tasks = engine.task_spawner();
            (engine, tasks, runtime)
        });
        let case = Case {
            seed: 9,
            flow: [3; 16],
            token: TokenSpec { len: 2, fill: 1 },
            stream: StreamSpec {
                node: 2,
                life: 4,
                label: None,
                origin: 0,
            },
            channels: vec![ChannelSpec {
                id: 7,
                name: 1,
                content: 1,
            }],
            events: vec![EventSpec {
                channel: 0,
                position: 0,
                payload: b"x".to_vec(),
            }],
            ops: vec![
                NativeOp::Header { fault: None },
                NativeOp::Header { fault: None },
                NativeOp::Events { fault: None },
            ],
            collector: None,
        };
        let corrupt = |case: &Case| -> Result<(), Failure> {
            let mut observation = case.run()?;
            let mut corrupted = false;
            for op in &mut observation.ops {
                if let OpObservation::Events { events, .. } = op
                    && let Some(event) = events.first_mut()
                {
                    event.payload.push(0xff);
                    corrupted = true;
                    break;
                }
            }
            if !corrupted {
                return Ok(());
            }
            case.check(&observation)
        };
        let failure = corrupt(&case).expect_err("corrupted event payload passed");
        eprintln!("native wire oracle failure: {failure:?}");
        assert_eq!(failure.invariant, "driver.telemetry-frame");
        let saved =
            crate::fuzz_ir::SavedCase::new(9, crate::fuzz_ir::Program::WireNative(case.clone()));
        let reduced = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::WireNative(case) = &candidate.program else {
                panic!("shrink changed language")
            };
            corrupt(case)
        });
        let crate::fuzz_ir::Program::WireNative(reduced_case) = reduced.program else {
            panic!("shrink changed language")
        };
        reduced_case.validate().unwrap();
        assert!(reduced_case.ops.len() < case.ops.len());
        assert_eq!(
            corrupt(&reduced_case).unwrap_err().invariant,
            "driver.telemetry-frame"
        );
        let mut without_events = case.clone();
        without_events
            .ops
            .retain(|op| matches!(op, NativeOp::Header { .. }));
        assert!(corrupt(&without_events).is_ok());
        // A candidate that loses its header producer is a different failure.
        let mut without_header = case.clone();
        without_header
            .ops
            .retain(|op| matches!(op, NativeOp::Events { .. }));
        let wrong = case.check(
            &without_header
                .run()
                .expect("header-less stream still reads"),
        );
        assert!(wrong.is_err());
    }
}
