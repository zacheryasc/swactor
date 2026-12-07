//! `http`: the real axum router, route/query status and body behavior,
//! broadcast SSE delivery/lag and receiver release. Listener bind/readiness is
//! covered by the separate real-TCP smoke test below.

use axum::body::{Body, Bytes};
use axum::http::{Method, Request, header};
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tower::ServiceExt;

use crate::server;
use crate::{DashboardConfig, DashboardHandle, FrameEvent, StreamEvent};

use super::support::*;
use crate::fuzz_ir::Failure;

pub const MAX_ACTIONS: usize = 60;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Route {
    RecentFrames,
    Views,
    LiveSnapshot,
    FleetSnapshot,
    LivePage,
    UnknownView,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum DetailVariant {
    Known,
    UnknownActor,
    MalformedQuery,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum PostRoute {
    Control,
    Frames,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub frame_buffer: u8,
    pub raw_history: u8,
    pub actions: Vec<Action>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Action {
    Publish {
        node: NodeSpec,
        life: LifeSpec,
        channel: ChanSpec,
        position: u64,
        payload: PayloadSpec,
        content: ContentSpec,
        raw: bool,
    },
    ActorPublish {
        node: NodeSpec,
        life: LifeSpec,
        actor: ActorSpec,
        sequence: u16,
    },
    Request {
        route: Route,
    },
    Detail {
        node: NodeSpec,
        life: LifeSpec,
        actor: ActorSpec,
        variant: DetailVariant,
    },
    SseConnect,
    SsePublish {
        count: u8,
        sequence: u16,
    },
    SseRead,
    SseDisconnect,
    Post {
        route: PostRoute,
    },
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct FrameObs {
    pub node: String,
    pub life: u64,
    pub channel: String,
    pub position: u64,
    pub payload: Vec<u8>,
    pub decoded: Option<Value>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub enum BodyObs {
    Frames(Vec<FrameObs>),
    Views {
        ids: Vec<String>,
        plugin_pages: usize,
    },
    Shape {
        frames_present: bool,
        totals_present: bool,
    },
    Detail {
        address: Option<String>,
    },
    Html {
        nav: bool,
    },
    Empty,
}

#[derive(Debug, Serialize)]
pub enum Step {
    Publish,
    Response {
        status: u16,
        content_type: Option<String>,
        body: BodyObs,
    },
    SseConnect {
        receivers: usize,
    },
    SseEvent {
        event: String,
        data: String,
    },
    SseDisconnect {
        receivers: usize,
    },
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Clone)]
struct FrameModel {
    node: String,
    life: u64,
    channel: String,
    position: u64,
    payload: Vec<u8>,
    content: ContentSpec,
}

impl FrameModel {
    fn decoded(&self) -> Option<Value> {
        match self.content {
            ContentSpec::Json => serde_json::from_slice(&self.payload).ok(),
            ContentSpec::MessagePack => telemetry::decode_record_value(&self.payload).ok(),
            ContentSpec::Bytes | ContentSpec::Text => None,
        }
    }

    fn obs(&self) -> FrameObs {
        FrameObs {
            node: self.node.clone(),
            life: self.life,
            channel: self.channel.clone(),
            position: self.position,
            payload: self.payload.clone(),
            decoded: self.decoded(),
        }
    }
}

#[derive(Default)]
struct Model {
    published: Vec<FrameModel>,
    actors: BTreeSet<(u8, u64, u8)>,
    sse_connected: bool,
    sse_unread: usize,
    sse_read: bool,
}

impl Model {
    fn push(&mut self, frame: FrameModel) {
        self.published.push(frame);
    }

    fn recent(&self, cap: usize) -> Vec<FrameObs> {
        let start = self.published.len().saturating_sub(cap);
        self.published[start..]
            .iter()
            .map(FrameModel::obs)
            .collect()
    }
}

fn frame_event(
    node: NodeSpec,
    life: LifeSpec,
    channel: ChanSpec,
    position: u64,
    payload: PayloadSpec,
    content: ContentSpec,
) -> FrameEvent {
    FrameEvent {
        stream: StreamEvent {
            node: node.name(),
            life: life.value(),
            origin: None,
            label: None,
        },
        channel: channel.name(),
        position,
        payload: payload.bytes(),
        content: content.content(),
    }
}

fn census_event(node: NodeSpec, life: LifeSpec, actor: ActorSpec, sequence: u16) -> FrameEvent {
    let value = census_payload(
        Some(0),
        7,
        sequence,
        &[ActorInit {
            actor,
            actor_type: actor.0 % 3,
            name: actor.0,
            mailbox_depth: 1,
            messages_processed: 3,
            message_type: 0,
            poisoned: false,
            counts: vec![(0, 2)],
        }],
    );
    FrameEvent {
        stream: StreamEvent {
            node: node.name(),
            life: life.value(),
            origin: Some("remote-node".to_owned()),
            label: None,
        },
        channel: "runtime.actors".to_owned(),
        position: sequence as u64,
        payload: serde_json::to_vec(&value).expect("census serializes"),
        content: ContentSpec::Json.content(),
    }
}

fn sse_frame(sequence: u16, index: u8) -> FrameEvent {
    FrameEvent {
        stream: StreamEvent {
            node: "node-0".to_owned(),
            life: 1,
            origin: None,
            label: None,
        },
        channel: "runtime.actors".to_owned(),
        position: sequence as u64 + index as u64,
        payload: serde_json::to_vec(&json!({ "sequence": sequence as u64 + index as u64 }))
            .expect("sse payload serializes"),
        content: ContentSpec::Json.content(),
    }
}

fn frame_model(event: &FrameEvent, content: ContentSpec) -> FrameModel {
    FrameModel {
        node: event.stream.node.clone(),
        life: event.stream.life,
        channel: event.channel.clone(),
        position: event.position,
        payload: event.payload.clone(),
        content,
    }
}

fn parse_frames(bytes: &[u8]) -> Result<Vec<FrameObs>, String> {
    let value: Value = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
    value
        .as_array()
        .ok_or("frames response is not an array")?
        .iter()
        .map(|frame| {
            let stream = frame.get("stream").ok_or("frame has no stream")?;
            Ok(FrameObs {
                node: stream
                    .get("node")
                    .and_then(Value::as_str)
                    .ok_or("frame has no node")?
                    .to_owned(),
                life: stream
                    .get("life")
                    .and_then(Value::as_u64)
                    .ok_or("frame has no life")?,
                channel: frame
                    .get("channel")
                    .and_then(Value::as_str)
                    .ok_or("frame has no channel")?
                    .to_owned(),
                position: frame
                    .get("position")
                    .and_then(Value::as_u64)
                    .ok_or("frame has no position")?,
                payload: frame
                    .get("payload")
                    .and_then(Value::as_array)
                    .ok_or("frame has no payload")?
                    .iter()
                    .map(|byte| {
                        byte.as_u64()
                            .and_then(|byte| u8::try_from(byte).ok())
                            .ok_or("payload byte outside u8")
                    })
                    .collect::<Result<Vec<u8>, _>>()?,
                decoded: frame
                    .get("decoded_payload")
                    .cloned()
                    .filter(|value| !value.is_null()),
            })
        })
        .collect()
}

async fn response_body(
    response: axum::response::Response,
    route: Route,
) -> Result<BodyObs, String> {
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .map_err(|error| error.to_string())?;
    match route {
        Route::RecentFrames => Ok(BodyObs::Frames(parse_frames(&bytes)?)),
        Route::Views => {
            let value: Value = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
            let ids = value
                .get("views")
                .and_then(Value::as_array)
                .ok_or("views response has no views")?
                .iter()
                .filter_map(|view| view.get("id").and_then(Value::as_str).map(str::to_owned))
                .collect::<Vec<_>>();
            let plugin_pages = value
                .get("plugin_pages")
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0);
            Ok(BodyObs::Views { ids, plugin_pages })
        }
        Route::LiveSnapshot | Route::FleetSnapshot => {
            let value: Value = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
            Ok(BodyObs::Shape {
                frames_present: value.get("frames").is_some_and(Value::is_array),
                totals_present: value.get("totals").is_some_and(Value::is_object),
            })
        }
        Route::LivePage => Ok(BodyObs::Html {
            nav: String::from_utf8_lossy(&bytes).contains("sw-nav"),
        }),
        Route::UnknownView => Ok(BodyObs::Empty),
    }
}

fn uri(route: Route) -> &'static str {
    match route {
        Route::RecentFrames => "/api/frames",
        Route::Views => "/api/views",
        Route::LiveSnapshot => "/api/view/telemetry/live",
        Route::FleetSnapshot => "/api/view/fleet",
        Route::LivePage => "/view/telemetry/live",
        Route::UnknownView => "/api/view/not-a-view",
    }
}

type SseStream = BoxStream<'static, Result<Bytes, axum::Error>>;

async fn next_sse_event(
    stream: &mut SseStream,
    buffer: &mut Vec<u8>,
) -> Result<(String, String), Failure> {
    loop {
        if let Some(event) = take_event(buffer) {
            return Ok(event);
        }
        let chunk = stream
            .next()
            .await
            .ok_or_else(|| Failure::new("dashboard.sse-loss", "SSE stream ended"))?
            .map_err(|error| Failure::new("dashboard.sse-loss", error.to_string()))?;
        buffer.extend_from_slice(&chunk);
    }
}

fn take_event(buffer: &mut Vec<u8>) -> Option<(String, String)> {
    let (position, width) = buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| (position, 4))
        .or_else(|| {
            buffer
                .windows(2)
                .position(|window| window == b"\n\n")
                .map(|position| (position, 2))
        })?;
    let block = buffer[..position].to_vec();
    buffer.drain(..position + width);
    let text = String::from_utf8_lossy(&block);
    let mut event = "message".to_owned();
    let mut data = Vec::new();
    let mut any = false;
    for line in text.lines() {
        if line.starts_with(':') {
            continue;
        }
        if let Some(value) = line.strip_prefix("event:") {
            event = value.trim().to_owned();
            any = true;
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push(value.trim().to_owned());
            any = true;
        }
    }
    any.then(|| (event, data.join("\n")))
}

fn detail_uri(node: NodeSpec, life: LifeSpec, actor: ActorSpec, variant: DetailVariant) -> String {
    let key = format!("{}#{}", node.name(), life.value()).replace('#', "%23");
    match variant {
        DetailVariant::Known => format!(
            "/api/view/fleet/detail?stream={key}&actor={}",
            actor.address()
        ),
        DetailVariant::UnknownActor => {
            format!("/api/view/fleet/detail?stream={key}&actor=actor-99")
        }
        DetailVariant::MalformedQuery => format!(
            "/api/view/fleet/detail?stream=%zz&actor={}",
            actor.address()
        ),
    }
}

fn detail_obs(bytes: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    value
        .get("address")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.actions.len() > MAX_ACTIONS {
            return Err(format!("at most {MAX_ACTIONS} actions"));
        }
        if self.frame_buffer == 0 || self.frame_buffer > 4 {
            return Err("frame buffer outside 1..=4".into());
        }
        if self.raw_history == 0 || self.raw_history > 16 {
            return Err("raw history outside 1..=16".into());
        }
        let mut connected = false;
        let mut read = false;
        let mut unread = 0usize;
        for (index, action) in self.actions.iter().enumerate() {
            match action {
                Action::Publish { node, life, .. } | Action::ActorPublish { node, life, .. } => {
                    if node.0 > 2 || life.value() == 0 || life.value() > 3 {
                        return Err(format!(
                            "instruction {index}: fixture identity outside range"
                        ));
                    }
                }
                Action::Request { .. } | Action::Post { .. } => {}
                Action::Detail {
                    node, life, actor, ..
                } => {
                    if node.0 > 2 || life.value() == 0 || life.value() > 3 || actor.0 > 8 {
                        return Err(format!(
                            "instruction {index}: detail identity outside range"
                        ));
                    }
                }
                Action::SseConnect => {
                    if connected {
                        return Err(format!("instruction {index}: SSE already connected"));
                    }
                    connected = true;
                    read = false;
                    unread = 0;
                }
                Action::SsePublish { count, .. } => {
                    if !connected {
                        return Err(format!("instruction {index}: SSE publish before connect"));
                    }
                    if *count == 0 || *count > 8 {
                        return Err(format!("instruction {index}: SSE publish outside 1..=8"));
                    }
                    unread += *count as usize;
                }
                Action::SseRead => {
                    if !connected || unread == 0 || read {
                        return Err(format!(
                            "instruction {index}: SSE read without unread connection"
                        ));
                    }
                    read = true;
                }
                Action::SseDisconnect => {
                    if !connected {
                        return Err(format!(
                            "instruction {index}: SSE disconnect before connect"
                        ));
                    }
                    connected = false;
                    read = false;
                    unread = 0;
                }
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        for width in [self.actions.len() / 2, 4, 2, 1] {
            if width == 0 || width > self.actions.len() {
                continue;
            }
            for start in (0..=self.actions.len() - width).step_by(width) {
                let mut reduced = self.clone();
                reduced.actions.drain(start..start + width);
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        result
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("http.invalid_case", error))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| Failure::new("http.runtime", error.to_string()))?;
        let observation = runtime.block_on(self.run())?;
        self.check(&observation)
            .map_err(|failure| failure.with_observation(&observation))?;
        Ok(observation)
    }

    async fn run(&self) -> Result<Observation, Failure> {
        let handle = DashboardHandle::new(DashboardConfig {
            frame_buffer: self.frame_buffer as usize,
            raw_frame_history: self.raw_history as usize,
            ..DashboardConfig::default()
        });
        let state = handle.server_state(Vec::new());
        let app = server::router(state);
        let frames = handle.frames.clone();
        let mut sse: Option<(SseStream, Vec<u8>)> = None;
        let mut observation = Observation::default();
        for action in &self.actions {
            let step = match action {
                Action::Publish {
                    node,
                    life,
                    channel,
                    position,
                    payload,
                    content,
                    raw,
                } => {
                    if *raw {
                        let event = frame_event(
                            *node,
                            *life,
                            *channel,
                            *position,
                            *payload,
                            ContentSpec::Bytes,
                        );
                        let stream = telemetry::frame::StreamId::new(
                            telemetry::frame::NodeId::new(&event.stream.node),
                            telemetry::frame::Lifetime(event.stream.life),
                        );
                        let frame = telemetry::frame::Frame::new(
                            telemetry::frame::ChannelId(0),
                            telemetry::frame::Position(event.position),
                            event.payload.clone(),
                        );
                        handle.ingest(&stream, &frame);
                    } else {
                        handle.publish(frame_event(
                            *node, *life, *channel, *position, *payload, *content,
                        ));
                    }
                    Step::Publish
                }
                Action::ActorPublish {
                    node,
                    life,
                    actor,
                    sequence,
                } => {
                    handle.publish(census_event(*node, *life, *actor, *sequence));
                    Step::Publish
                }
                Action::Request { route } => {
                    let response = app
                        .clone()
                        .oneshot(
                            Request::builder()
                                .method(Method::GET)
                                .uri(uri(*route))
                                .body(Body::empty())
                                .expect("request builds"),
                        )
                        .await
                        .map_err(|error| Failure::new("http.transport", error.to_string()))?;
                    let status = response.status().as_u16();
                    let content_type = response
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let body = response_body(response, *route)
                        .await
                        .map_err(|error| Failure::new("dashboard.http-route", error))?;
                    Step::Response {
                        status,
                        content_type,
                        body,
                    }
                }
                Action::Detail {
                    node,
                    life,
                    actor,
                    variant,
                } => {
                    let response = app
                        .clone()
                        .oneshot(
                            Request::builder()
                                .method(Method::GET)
                                .uri(detail_uri(*node, *life, *actor, *variant))
                                .body(Body::empty())
                                .expect("request builds"),
                        )
                        .await
                        .map_err(|error| Failure::new("http.transport", error.to_string()))?;
                    let status = response.status().as_u16();
                    let content_type = response
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                        .await
                        .map_err(|error| Failure::new("http.transport", error.to_string()))?;
                    let body = BodyObs::Detail {
                        address: detail_obs(&bytes),
                    };
                    Step::Response {
                        status,
                        content_type,
                        body,
                    }
                }
                Action::SseConnect => {
                    let response = app
                        .clone()
                        .oneshot(
                            Request::builder()
                                .method(Method::GET)
                                .uri("/events")
                                .body(Body::empty())
                                .expect("request builds"),
                        )
                        .await
                        .map_err(|error| Failure::new("http.transport", error.to_string()))?;
                    if response.status().as_u16() != 200 {
                        return Err(Failure::new(
                            "dashboard.sse-loss",
                            format!("SSE connect returned {}", response.status()),
                        ));
                    }
                    let stream = response.into_body().into_data_stream().boxed();
                    sse = Some((stream, Vec::new()));
                    Step::SseConnect {
                        receivers: frames.receiver_count(),
                    }
                }
                Action::SsePublish { count, sequence } => {
                    for index in 0..*count {
                        handle.publish(sse_frame(*sequence, index));
                    }
                    Step::Publish
                }
                Action::SseRead => {
                    let Some((stream, buffer)) = sse.as_mut() else {
                        return Err(Failure::new("http.invalid_case", "SSE read before connect"));
                    };
                    let (event, data) = next_sse_event(stream, buffer).await?;
                    Step::SseEvent { event, data }
                }
                Action::SseDisconnect => {
                    drop(sse.take());
                    tokio::task::yield_now().await;
                    Step::SseDisconnect {
                        receivers: frames.receiver_count(),
                    }
                }
                Action::Post { route } => {
                    let path = match route {
                        PostRoute::Control => "/control/kill",
                        PostRoute::Frames => "/api/frames",
                    };
                    let response = app
                        .clone()
                        .oneshot(
                            Request::builder()
                                .method(Method::POST)
                                .uri(path)
                                .header(header::CONTENT_TYPE, "application/json")
                                .body(Body::from("{}"))
                                .expect("request builds"),
                        )
                        .await
                        .map_err(|error| Failure::new("http.transport", error.to_string()))?;
                    let status = response.status().as_u16();
                    Step::Response {
                        status,
                        content_type: None,
                        body: BodyObs::Empty,
                    }
                }
            };
            observation.steps.push(step);
        }
        drop(sse);
        Ok(observation)
    }

    fn sse_capacity(&self) -> usize {
        // tokio broadcast rounds its slot count up to a power of two.
        (self.frame_buffer as usize).next_power_of_two()
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.actions.len() {
            return Err(Failure::new(
                "http.observation_shape",
                "step count does not match actions",
            ));
        }
        let mut model = Model::default();
        for (index, (action, step)) in self.actions.iter().zip(&observation.steps).enumerate() {
            match (action, step) {
                (
                    Action::Publish {
                        node,
                        life,
                        channel,
                        position,
                        payload,
                        content,
                        raw,
                    },
                    Step::Publish,
                ) => {
                    model.push(FrameModel {
                        node: node.name(),
                        life: life.value(),
                        channel: if *raw { "0".to_owned() } else { channel.name() },
                        position: *position,
                        payload: payload.bytes(),
                        content: if *raw { ContentSpec::Bytes } else { *content },
                    });
                }
                (
                    Action::ActorPublish {
                        node,
                        life,
                        actor,
                        sequence,
                    },
                    Step::Publish,
                ) => {
                    let event = census_event(*node, *life, *actor, *sequence);
                    model.actors.insert((node.0, life.value(), actor.0));
                    model.push(frame_model(&event, ContentSpec::Json));
                }
                (
                    Action::Request { route },
                    Step::Response {
                        status,
                        content_type,
                        body,
                    },
                ) => {
                    let (expected_status, expected_body, expected_type) =
                        expected_request(&model, *route, self.raw_history as usize);
                    if *status != expected_status {
                        return Err(Failure::new(
                            if matches!(route, Route::UnknownView) {
                                "dashboard.detail"
                            } else {
                                "dashboard.http-route"
                            },
                            format!(
                                "instruction {index}: expected status {expected_status}; observed {status}"
                            ),
                        ));
                    }
                    if let Some(expected_type) = expected_type
                        && !content_type
                            .as_deref()
                            .is_some_and(|actual| actual.starts_with(expected_type))
                    {
                        return Err(Failure::new(
                            "dashboard.http-route",
                            format!(
                                "instruction {index}: expected content type {expected_type}; observed {content_type:?}"
                            ),
                        ));
                    }
                    if *body != expected_body {
                        return Err(classify_body(index, &expected_body, body));
                    }
                }
                (
                    Action::Detail {
                        node,
                        life,
                        actor,
                        variant,
                    },
                    Step::Response {
                        status,
                        content_type,
                        body,
                    },
                ) => {
                    let known = model.actors.contains(&(node.0, life.value(), actor.0));
                    let expected_status = match variant {
                        DetailVariant::Known if known => 200,
                        _ => 404,
                    };
                    if *status != expected_status {
                        return Err(Failure::new(
                            "dashboard.detail",
                            format!(
                                "instruction {index}: expected status {expected_status}; observed {status}"
                            ),
                        ));
                    }
                    if expected_status == 200 {
                        if !content_type
                            .as_deref()
                            .is_some_and(|value| value.starts_with("application/json"))
                        {
                            return Err(Failure::new(
                                "dashboard.detail",
                                "detail response is not JSON",
                            ));
                        }
                        let expected = BodyObs::Detail {
                            address: Some(actor.address()),
                        };
                        if *body != expected {
                            return Err(Failure::new(
                                "dashboard.detail",
                                format!(
                                    "instruction {index}: expected {expected:?}; observed {body:?}"
                                ),
                            ));
                        }
                    }
                }
                (Action::SseConnect, Step::SseConnect { receivers }) => {
                    if *receivers != 1 {
                        return Err(Failure::new(
                            "dashboard.owner",
                            format!(
                                "instruction {index}: expected one SSE receiver; observed {receivers}"
                            ),
                        ));
                    }
                    model.sse_connected = true;
                    model.sse_unread = 0;
                }
                (Action::SsePublish { count, sequence }, Step::Publish) => {
                    for index in 0..*count {
                        let event = sse_frame(*sequence, index);
                        model.push(frame_model(&event, ContentSpec::Json));
                        model.sse_unread += 1;
                    }
                }
                (Action::SseRead, Step::SseEvent { event, data }) => {
                    if model.sse_unread > self.sse_capacity() {
                        if event != "lagged" {
                            return Err(Failure::new(
                                "dashboard.sse-loss",
                                format!("instruction {index}: expected lagged; observed {event}"),
                            ));
                        }
                        let skipped = model.sse_unread - self.sse_capacity();
                        let expected = json!({ "skipped": skipped });
                        let actual: Value = serde_json::from_str(data).map_err(|error| {
                            Failure::new("dashboard.sse-loss", format!("invalid lag data: {error}"))
                        })?;
                        if actual != expected {
                            return Err(Failure::new(
                                "dashboard.sse-loss",
                                format!(
                                    "instruction {index}: expected {expected}; observed {actual}"
                                ),
                            ));
                        }
                    } else if event != "frame" {
                        return Err(Failure::new(
                            "dashboard.sse-loss",
                            format!("instruction {index}: expected frame; observed {event}"),
                        ));
                    }
                    model.sse_unread = 0;
                    model.sse_read = true;
                }
                (Action::SseDisconnect, Step::SseDisconnect { receivers }) => {
                    if *receivers != 0 {
                        return Err(Failure::new(
                            "dashboard.owner",
                            format!("instruction {index}: SSE receiver not released: {receivers}"),
                        ));
                    }
                    model.sse_connected = false;
                    model.sse_unread = 0;
                }
                (Action::Post { route }, Step::Response { status, .. }) => {
                    let expected = match route {
                        #[cfg(feature = "demo-control")]
                        PostRoute::Control => 400,
                        #[cfg(not(feature = "demo-control"))]
                        PostRoute::Control => 404,
                        PostRoute::Frames => 405,
                    };
                    if *status != expected {
                        return Err(Failure::new(
                            "dashboard.read-only",
                            format!(
                                "instruction {index}: expected status {expected}; observed {status}"
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "http.observation_shape",
                        format!("instruction {index}: step kind does not match action"),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn expected_view_ids() -> Vec<String> {
    [
        "telemetry/live",
        "fleet",
        #[cfg(feature = "demo-control")]
        "demo-control",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn expected_request(
    model: &Model,
    route: Route,
    raw_history: usize,
) -> (u16, BodyObs, Option<&'static str>) {
    match route {
        Route::RecentFrames => (
            200,
            BodyObs::Frames(model.recent(raw_history)),
            Some("application/json"),
        ),
        Route::Views => (
            200,
            BodyObs::Views {
                ids: expected_view_ids(),
                plugin_pages: 0,
            },
            Some("application/json"),
        ),
        Route::LiveSnapshot => (
            200,
            BodyObs::Shape {
                frames_present: true,
                totals_present: false,
            },
            Some("application/json"),
        ),
        Route::FleetSnapshot => (
            200,
            BodyObs::Shape {
                frames_present: false,
                totals_present: true,
            },
            Some("application/json"),
        ),
        Route::LivePage => (200, BodyObs::Html { nav: true }, Some("text/html")),
        Route::UnknownView => (404, BodyObs::Empty, None),
    }
}

fn classify_body(index: usize, expected: &BodyObs, actual: &BodyObs) -> Failure {
    match (expected, actual) {
        (BodyObs::Frames(expected), BodyObs::Frames(actual)) => {
            if expected.len() != actual.len() {
                return Failure::new(
                    "dashboard.snapshot-bound",
                    format!(
                        "instruction {index}: expected {} frames; observed {}",
                        expected.len(),
                        actual.len()
                    ),
                );
            }
            if expected
                .iter()
                .zip(actual)
                .any(|(expected, actual)| expected.decoded != actual.decoded)
            {
                return Failure::new(
                    "dashboard.catalog",
                    format!("instruction {index}: raw/catalog payload class differed"),
                );
            }
            Failure::new(
                "dashboard.http-route",
                format!("instruction {index}: frame body differed"),
            )
        }
        (BodyObs::Views { ids: expected, .. }, BodyObs::Views { ids: actual, .. }) => Failure::new(
            "dashboard.http-route",
            format!("instruction {index}: expected views {expected:?}; observed {actual:?}"),
        ),
        (BodyObs::Detail { .. }, _) => Failure::new(
            "dashboard.detail",
            format!("instruction {index}: detail body differed"),
        ),
        _ => Failure::new(
            "dashboard.http-route",
            format!("instruction {index}: expected {expected:?}; observed {actual:?}"),
        ),
    }
}

struct Builder {
    actions: Vec<Action>,
}

struct PublishStream {
    node: u8,
    life: u64,
}

impl Builder {
    fn new() -> Self {
        Self {
            actions: Vec::new(),
        }
    }

    fn publish(
        &mut self,
        stream: PublishStream,
        channel: ChanSpec,
        position: u64,
        payload: PayloadSpec,
        content: ContentSpec,
        raw: bool,
    ) {
        self.actions.push(Action::Publish {
            node: NodeSpec(stream.node % 3),
            life: LifeSpec(stream.life),
            channel,
            position,
            payload,
            content,
            raw,
        });
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0x7a7a_0c0d);
    (0..count)
        .map(|program| {
            let frame_buffer = 2 + (program % 3) as u8;
            let raw_history = 4;
            let mut builder = Builder::new();
            match program % 4 {
                0 => {
                    builder.actions.push(Action::ActorPublish {
                        node: NodeSpec(0),
                        life: LifeSpec(1),
                        actor: ActorSpec(0),
                        sequence: 1,
                    });
                    for route in [
                        Route::RecentFrames,
                        Route::Views,
                        Route::LiveSnapshot,
                        Route::FleetSnapshot,
                    ] {
                        builder.actions.push(Action::Request { route });
                    }
                    builder.actions.push(Action::Detail {
                        node: NodeSpec(0),
                        life: LifeSpec(1),
                        actor: ActorSpec(0),
                        variant: DetailVariant::Known,
                    });
                    builder.actions.push(Action::Detail {
                        node: NodeSpec(0),
                        life: LifeSpec(1),
                        actor: ActorSpec(1),
                        variant: DetailVariant::UnknownActor,
                    });
                    builder.actions.push(Action::Detail {
                        node: NodeSpec(0),
                        life: LifeSpec(1),
                        actor: ActorSpec(0),
                        variant: DetailVariant::MalformedQuery,
                    });
                    builder.actions.push(Action::Request {
                        route: Route::UnknownView,
                    });
                    builder.actions.push(Action::Request {
                        route: Route::LivePage,
                    });
                    builder.actions.push(Action::Post {
                        route: PostRoute::Control,
                    });
                    builder.actions.push(Action::Post {
                        route: PostRoute::Frames,
                    });
                    builder.actions.push(Action::SseConnect);
                    builder.actions.push(Action::SsePublish {
                        count: 1,
                        sequence: 10,
                    });
                    builder.actions.push(Action::SseRead);
                    builder.actions.push(Action::SseDisconnect);
                    builder.actions.push(Action::SseConnect);
                    builder.actions.push(Action::SsePublish {
                        count: frame_buffer + 3,
                        sequence: 20,
                    });
                    builder.actions.push(Action::SseRead);
                    builder.actions.push(Action::SseDisconnect);
                    builder.actions.push(Action::Request {
                        route: Route::RecentFrames,
                    });
                }
                1 => {
                    builder.publish(
                        PublishStream { node: 0, life: 1 },
                        ChanSpec::RuntimeActors,
                        1,
                        PayloadSpec::Json(1),
                        ContentSpec::Json,
                        false,
                    );
                    builder.publish(
                        PublishStream { node: 0, life: 1 },
                        ChanSpec::RuntimeActors,
                        2,
                        PayloadSpec::Json(2),
                        ContentSpec::Bytes,
                        true,
                    );
                    builder.publish(
                        PublishStream { node: 1, life: 1 },
                        ChanSpec::Mystery(1),
                        3,
                        PayloadSpec::InvalidJson,
                        ContentSpec::Json,
                        false,
                    );
                    builder.actions.push(Action::Request {
                        route: Route::RecentFrames,
                    });
                    builder.actions.push(Action::SseConnect);
                    builder.actions.push(Action::SsePublish {
                        count: frame_buffer + 2,
                        sequence: 5,
                    });
                    builder.actions.push(Action::SseRead);
                    builder.actions.push(Action::SseDisconnect);
                }
                2 => {
                    for index in 0..(raw_history + 3) {
                        builder.publish(
                            PublishStream { node: 0, life: 1 },
                            ChanSpec::RuntimeActors,
                            index as u64,
                            PayloadSpec::Json(index),
                            ContentSpec::Json,
                            false,
                        );
                    }
                    builder.actions.push(Action::Request {
                        route: Route::RecentFrames,
                    });
                    builder.actions.push(Action::Request {
                        route: Route::Views,
                    });
                    builder.actions.push(Action::Request {
                        route: Route::LiveSnapshot,
                    });
                }
                _ => {
                    let limit = 6 + random.pick(12);
                    for _ in 0..limit {
                        match random.pick(8) {
                            0 | 1 => {
                                let index = random.byte();
                                builder.publish(
                                    PublishStream {
                                        node: random.byte() % 3,
                                        life: 1 + (random.byte() % 2) as u64,
                                    },
                                    [
                                        ChanSpec::RuntimeActors,
                                        ChanSpec::Mystery(1),
                                        ChanSpec::HostCpu,
                                    ][random.pick(3)],
                                    index as u64,
                                    PayloadSpec::Json(random.byte()),
                                    if random.pick(2) == 0 {
                                        ContentSpec::Json
                                    } else {
                                        ContentSpec::Bytes
                                    },
                                    random.pick(3) == 0,
                                );
                            }
                            2 | 3 => builder.actions.push(Action::Request {
                                route: [
                                    Route::RecentFrames,
                                    Route::Views,
                                    Route::LiveSnapshot,
                                    Route::FleetSnapshot,
                                ][random.pick(4)],
                            }),
                            4 => builder.actions.push(Action::Detail {
                                node: NodeSpec(random.byte() % 3),
                                life: LifeSpec(1 + (random.byte() % 2) as u64),
                                actor: ActorSpec(random.byte() % 4),
                                variant: [DetailVariant::Known, DetailVariant::UnknownActor]
                                    [random.pick(2)],
                            }),
                            5 => builder.actions.push(Action::Post {
                                route: [PostRoute::Control, PostRoute::Frames][random.pick(2)],
                            }),
                            _ => {
                                if program % 2 == 0 {
                                    builder.actions.push(Action::ActorPublish {
                                        node: NodeSpec(random.byte() % 2),
                                        life: LifeSpec(1),
                                        actor: ActorSpec(random.byte() % 4),
                                        sequence: random.byte() as u16,
                                    });
                                } else {
                                    builder.actions.push(Action::Request {
                                        route: Route::UnknownView,
                                    });
                                }
                            }
                        }
                    }
                    builder.actions.push(Action::Request {
                        route: Route::RecentFrames,
                    });
                }
            }
            Case {
                frame_buffer,
                raw_history,
                actions: builder.actions,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inconsistent_lag(case: &Case) -> Result<(), Failure> {
        let mut observation = case.execute()?;
        let mut corrupted = false;
        for step in &mut observation.steps {
            if let Step::SseEvent { event, data } = step
                && event == "lagged"
            {
                let mut value: Value = serde_json::from_str(data).unwrap_or_else(|_| json!({}));
                value["skipped"] = json!(value["skipped"].as_u64().unwrap_or(0) + 1);
                *data = value.to_string();
                corrupted = true;
            }
            if corrupted {
                break;
            }
        }
        if !corrupted {
            return Ok(());
        }
        case.check(&observation)
    }

    #[test]
    fn listener_smoke_binds_serves_and_shuts_down() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let handle = DashboardHandle::new(DashboardConfig {
                port: 0,
                ..DashboardConfig::default()
            });
            let client = async {
                let address = handle.wait_until_ready().await.expect("listener ready");
                let mut stream = tokio::net::TcpStream::connect(address)
                    .await
                    .expect("connect dashboard");
                stream
                    .write_all(
                        b"GET /api/frames HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .expect("write request");
                let mut response = Vec::new();
                stream
                    .read_to_end(&mut response)
                    .await
                    .expect("read response");
                let response = String::from_utf8_lossy(&response);
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                assert!(
                    response.contains("[") && response.contains("]"),
                    "{response}"
                );
                handle.shutdown();
            };
            tokio::join!(handle.http_server(), client);
        });
    }

    #[test]
    fn disconnect_releases_open_sse_demand_and_allows_shutdown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let handle = DashboardHandle::new(DashboardConfig {
                port: 0,
                ..DashboardConfig::default()
            });
            let client = async {
                let mut demand = handle.sampling_demand().subscribe();
                let address = handle.wait_until_ready().await.expect("listener ready");
                let mut stream = tokio::net::TcpStream::connect(address)
                    .await
                    .expect("connect dashboard");
                stream
                    .write_all(
                        b"GET /events HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n",
                    )
                    .await
                    .expect("write SSE request");
                let mut headers = Vec::new();
                let mut chunk = [0u8; 256];
                while !headers.windows(4).any(|window| window == b"\r\n\r\n") {
                    let count = stream.read(&mut chunk).await.expect("read SSE headers");
                    assert!(count > 0, "SSE connection closed before headers");
                    headers.extend_from_slice(&chunk[..count]);
                }
                let headers = String::from_utf8_lossy(&headers);
                assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
                assert!(headers.contains("text/event-stream"), "{headers}");
                assert!(
                    *demand.borrow(),
                    "SSE headers sent without a sampling watcher"
                );
                drop(stream);
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    demand.wait_for(|active| !*active),
                )
                .await
                .expect("disconnected SSE kept hardware sampling active")
                .expect("dashboard closed demand channel");
                handle.shutdown();
            };
            tokio::join!(handle.http_server(), client);
        });
    }

    #[test]
    fn corrupted_lag_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            frame_buffer: 2,
            raw_history: 4,
            actions: vec![
                Action::SseConnect,
                Action::SsePublish {
                    count: 5,
                    sequence: 1,
                },
                Action::SseRead,
                Action::SseDisconnect,
                Action::Request {
                    route: Route::RecentFrames,
                },
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_lag(&case).unwrap_err();
        assert_eq!(failure.invariant, "dashboard.sse-loss");
        let saved = crate::fuzz_ir::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::fuzz_ir::Program::Http(case.clone()),
        };
        let minimized = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Http(case) = &candidate.program else {
                panic!("http shrink changed language")
            };
            inconsistent_lag(case)
        });
        let crate::fuzz_ir::Program::Http(reduced) = minimized.program else {
            panic!("http shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.actions.len() < case.actions.len());
        assert_eq!(
            inconsistent_lag(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        let mut no_read = case.clone();
        no_read.actions.remove(2);
        assert!(inconsistent_lag(&no_read).is_ok());
    }
}
