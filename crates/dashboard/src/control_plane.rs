//! Fused control-plane view: machine stats and actor stats per node stream.
//!
//! swactor is the control plane for data and hardware; this page surfaces
//! both. Every telemetry stream (`node#life`) folds into one [`FusedNode`]
//! holding the machine side ([`NodeHardwareState`]: `host.*` samples,
//! managed-process lifecycle) and the actor side ([`RuntimeState`]:
//! `runtime.actors` / `runtime.stats` frames). The page renders three
//! levels: node cards → per-node roster → per-actor dossier (via the
//! `/api/view/fleet/detail` endpoint).
//!
//! Provisioning attempts join runtime streams by their explicit run identity,
//! not the independently allocated telemetry lifetime. Managed node liveness
//! follows lifecycle observations; silence alone does not stop an event-driven
//! worker. Other streams use [`LIVE_TTL`]. Stale cards render separately and
//! are capped at [`STALE_POOL_CAP`]. Newer telemetry lifetimes supersede older
//! generations of the same node.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use serde::Serialize;
use serde_json::{Value, json};
use telemetry::frame::{Frame, StreamId};

use crate::hardware_view::{
    CpuSnapshot, GpuSnapshot, HardwareHistorySnapshot, NodeHardwareState, duration_ms,
    saturating_u32,
};
use crate::swactor::{ActorState, RUNTIME_ACTORS, RUNTIME_STATS, RuntimeState};
use crate::view::DashboardView;
use crate::{FrameEvent, StreamEvent};

const CONTROL_PLANE_HTML: &str = include_str!("control_plane_page.html");
/// A stream is live while any frame arrived within this window.
const LIVE_TTL: Duration = Duration::from_secs(8);
/// Hard cap on retained stale streams; oldest are evicted.
const STALE_POOL_CAP: usize = 50;
/// Stream origin of the process hosting this dashboard. Its card can never
/// go meaningfully stale: if that publisher were silent, no page would render.
const ORIGIN_ORCHESTRATOR: &str = "orchestrator";
const OUTPUT_TAIL_CAP: usize = 50;
const PROVISIONING_EVENTS: &str = "myelin.provisioning.events";
const ORCHESTRATOR_LOGS: &str = "myelin.orchestrator.logs";
const PROVISIONING_LOG_PREFIX: &str = "myelin.provisioning.logs.node.";

/// Fused control-plane view serving `/` and `/view/fleet`.
#[derive(Default)]
pub struct ControlPlaneView {
    state: RwLock<FusedState>,
}

#[derive(Default)]
struct FusedState {
    // At most one telemetry generation survives for a node. Provisioning, in
    // contrast, can have multiple independent run IDs for the same node.
    streams: BTreeMap<String, FusedNode>,
    provisioning: BTreeMap<String, FusedNode>,
    finished_provisioning: BTreeSet<String>,
    stale_check_after: Option<Instant>,
    pressure_budget: PressureBudget,
}

struct FusedNode {
    key: String,
    stream: StreamEvent,
    last_seen: Instant,
    hardware: NodeHardwareState,
    actors: RuntimeState,
    pressure: crate::runtime_pressure::RuntimePressure,
    pressure_assembly: crate::record_assembly::RecordAssembly,
    output: NodeOutputState,
    origin: Option<String>,
    label: Option<String>,
    provision_run_id: Option<u64>,
    managed_live: Option<bool>,
}

impl FusedNode {
    fn new(stream: &StreamEvent, now: Instant) -> Self {
        Self {
            key: stream_key(stream),
            stream: stream.clone(),
            last_seen: now,
            hardware: NodeHardwareState::new(now),
            actors: RuntimeState::new(now),
            pressure: Default::default(),
            pressure_assembly: Default::default(),
            output: Default::default(),
            origin: stream.origin.clone(),
            label: stream.label.clone(),
            provision_run_id: None,
            managed_live: None,
        }
    }

    fn pressure_bytes(&self) -> usize {
        self.pressure.retained_bytes() + self.pressure_assembly.retained_bytes()
    }

    fn stopped(&self) -> bool {
        self.managed_live == Some(false) && !self.is_orchestrator()
    }

    fn is_orchestrator(&self) -> bool {
        self.origin.as_deref() == Some(ORIGIN_ORCHESTRATOR)
    }

    fn is_live(&self, now: Instant) -> bool {
        self.is_orchestrator()
            || self
                .managed_live
                .unwrap_or_else(|| now.duration_since(self.last_seen) <= LIVE_TTL)
    }
}

#[derive(Default)]
struct NodeOutputState {
    lines: VecDeque<NodeOutputLine>,
    phase: Option<String>,
    partials: BTreeMap<(String, String), String>,
    last_output: Option<Instant>,
}

#[derive(Clone, Serialize)]
struct NodeOutputLine {
    source: String,
    phase: String,
    text: String,
}

impl NodeOutputState {
    fn set_phase(&mut self, phase: impl Into<String>) {
        self.phase = Some(phase.into());
    }

    fn push_line(&mut self, source: &str, phase: &str, text: impl Into<String>, now: Instant) {
        if self.lines.len() == OUTPUT_TAIL_CAP {
            self.lines.pop_front();
        }
        self.lines.push_back(NodeOutputLine {
            source: source.to_owned(),
            phase: phase.to_owned(),
            text: text.into(),
        });
        self.phase = Some(phase.to_owned());
        self.last_output = Some(now);
    }

    fn push_chunk(&mut self, source: &str, phase: &str, payload: &[u8], now: Instant) {
        let key = (source.to_owned(), phase.to_owned());
        let mut buffered = self.partials.remove(&key).unwrap_or_default();
        buffered.push_str(&String::from_utf8_lossy(payload));
        while let Some(newline) = buffered.find('\n') {
            let mut line = buffered.drain(..=newline).collect::<String>();
            line.truncate(line.trim_end_matches(['\r', '\n']).len());
            self.push_line(source, phase, line, now);
        }
        if !buffered.is_empty() {
            self.partials.insert(key, buffered);
        }
        if !payload.is_empty() {
            self.phase = Some(phase.to_owned());
            self.last_output = Some(now);
        }
    }

    fn snapshot_lines(&self) -> Vec<NodeOutputLine> {
        let mut lines = self.lines.iter().cloned().collect::<Vec<_>>();
        lines.extend(
            self.partials
                .iter()
                .filter(|(_, text)| !text.is_empty())
                .map(|((source, phase), text)| NodeOutputLine {
                    source: source.clone(),
                    phase: phase.clone(),
                    text: text.clone(),
                }),
        );
        if lines.len() > OUTPUT_TAIL_CAP {
            lines.drain(..lines.len() - OUTPUT_TAIL_CAP);
        }
        lines
    }
}

impl DashboardView for ControlPlaneView {
    fn id(&self) -> &'static str {
        "fleet"
    }

    fn title(&self) -> &'static str {
        "Fleet"
    }

    fn path(&self) -> &'static str {
        "fleet"
    }

    fn channels(&self) -> &'static [&'static str] {
        // All channels: the machine side and the actor side each ignore what
        // does not concern them.
        &[]
    }

    fn ingest(&self, stream: &StreamId, frame: &Frame, event: &FrameEvent) {
        let _ = (stream, frame);
        self.ingest_at(event, Instant::now());
    }

    fn snapshot_json(&self) -> Value {
        self.snapshot_at(Instant::now())
    }

    fn snapshot_json_with_query(&self, query: &str) -> Value {
        if query_param(query, "projection").as_deref() == Some("overview") {
            self.overview_at(Instant::now())
        } else {
            self.snapshot_json()
        }
    }

    fn detail_json(&self, query: &str) -> Option<Value> {
        self.detail_at(query, Instant::now())
    }

    fn html(&self) -> Option<&'static str> {
        Some(CONTROL_PLANE_HTML)
    }
}

impl ControlPlaneView {
    pub(crate) fn ingest_at(&self, event: &FrameEvent, now: Instant) {
        let channel = event.channel.as_str();
        // Every frame still proves liveness. Only decode a generic payload if
        // a fold will use it; hardware samples are read directly into records.
        let decoded_payload = if matches!(
            channel,
            RUNTIME_ACTORS
                | RUNTIME_STATS
                | "runtime.pressure"
                | "node.status"
                | ORCHESTRATOR_LOGS
                | PROVISIONING_EVENTS
        ) || channel.starts_with(PROVISIONING_LOG_PREFIX)
            || channel.starts_with("myelin.node.")
            || (channel.starts_with("proc.") && channel.ends_with(".lifecycle"))
        {
            event.decoded_payload()
        } else {
            None
        };
        let routed = provisioning_output(event, decoded_payload.as_ref());
        let reported_run = worker_run_id(event, decoded_payload.as_ref());
        let state = &mut *self.state.write();
        let life = state.streams.get(&event.stream.node).map(|n| n.stream.life);
        if life.is_some_and(|life| life > event.stream.life) {
            return;
        }

        let mut install = life != Some(event.stream.life);
        let mut became_stale = false;
        if let Some(routed) = routed {
            if routed.stream.origin.as_deref() == Some("bootstrap") {
                let key = stream_key(&routed.stream);
                let terminal = matches!(routed.phase.as_str(), "failed" | "stopped");
                let joined = state.streams.get_mut(&routed.stream.node).filter(|node| {
                    node.provision_run_id.unwrap_or(node.stream.life) == routed.stream.life
                });
                if let Some(node) = joined {
                    let was_stopped = node.stopped();
                    apply_routed_output(node, &routed, now);
                    became_stale = !was_stopped && node.stopped();
                } else if terminal {
                    state.provisioning.remove(&key);
                } else if !state.finished_provisioning.contains(&key)
                    || routed.phase != "provisioning"
                {
                    let pending = state
                        .provisioning
                        .entry(key.clone())
                        .or_insert_with(|| FusedNode::new(&routed.stream, now));
                    apply_routed_output(pending, &routed, now);
                    prune_provisioning(&mut state.provisioning);
                }
                if terminal {
                    state.finished_provisioning.insert(key);
                    prune_finished_provisioning(&mut state.finished_provisioning);
                } else if routed.phase != "provisioning" {
                    state.finished_provisioning.remove(&key);
                }
            } else {
                // Orchestrator logs target their own telemetry stream.
                if install {
                    state.install_stream(&event.stream, now);
                }
                apply_routed_output(
                    state.streams.get_mut(&event.stream.node).unwrap(),
                    &routed,
                    now,
                );
                state.prune_stale(now, false);
                install = !state.streams.contains_key(&event.stream.node);
            }
        }

        if install {
            state.install_stream(&event.stream, now);
        }
        {
            let node = state.streams.get_mut(&event.stream.node).unwrap();
            let run_id = reported_run.or(node.provision_run_id);
            let joined = if state.provisioning.is_empty()
                || event.stream.origin.as_deref() == Some(ORIGIN_ORCHESTRATOR)
            {
                None
            } else if let Some(run) = run_id.filter(|run| *run != event.stream.life) {
                state
                    .provisioning
                    .remove(&format!("{}#{run}", event.stream.node))
            } else {
                state.provisioning.remove(&node.key)
            };
            let was_stopped = node.stopped();
            node.last_seen = now;
            // Later events may carry descriptor metadata the first lacked.
            if event.stream.origin.is_some() {
                node.origin.clone_from(&event.stream.origin);
            }
            if event.stream.label.is_some() {
                node.label.clone_from(&event.stream.label);
            }
            if let Some(run_id) = run_id {
                node.provision_run_id = Some(run_id);
            }
            if let Some(mut pending) = joined {
                node.provision_run_id = Some(pending.stream.life);
                node.managed_live = pending.managed_live;
                pending.output.lines.append(&mut node.output.lines);
                while pending.output.lines.len() > OUTPUT_TAIL_CAP {
                    pending.output.lines.pop_front();
                }
                node.output.lines = pending.output.lines;
                if node.output.phase.is_none() {
                    node.output.phase = pending.output.phase;
                }
                node.output.last_output = node.output.last_output.max(pending.output.last_output);
            }
            became_stale |= !was_stopped && node.stopped();
            node.hardware.update(event, decoded_payload.as_ref(), now);
            node.actors
                .update(&event.channel, decoded_payload.as_ref(), now);
            if event.channel == "runtime.pressure"
                && let Some(value) = decoded_payload
            {
                state.pressure_budget.update(node, value, now);
            }
            if let Some((source, phase)) = process_output_channel(&event.channel) {
                node.output.push_chunk(source, &phase, &event.payload, now);
            }
        }
        state.prune_stale(now, became_stale);
        state.pressure_budget.expire(&mut state.streams, now);
        state.pressure_budget.enforce(&mut state.streams);
    }

    fn read_after_expiry(&self, now: Instant) -> parking_lot::RwLockReadGuard<'_, FusedState> {
        let state = self.state.read();
        if !state.pressure_budget.expiry_due(now) {
            return state;
        }
        drop(state);
        let mut guard = self.state.write();
        let state = &mut *guard;
        state.pressure_budget.expire(&mut state.streams, now);
        parking_lot::RwLockWriteGuard::downgrade(guard)
    }

    pub(crate) fn snapshot_at(&self, now: Instant) -> Value {
        let snapshot = {
            let state = self.read_after_expiry(now);
            state.snapshot(now, |node, live| node_card(node, live, now, &node.hardware))
        };
        json!(snapshot)
    }

    fn overview_at(&self, now: Instant) -> Value {
        // Ingest enforces the pressure budget. The overview only reads its
        // coverage flag (expiry frees chunks but does not clear incomplete).
        let snapshot = self.state.read().snapshot(now, |node, live| {
            let mut pressure = node.pressure.overview(now);
            pressure["incomplete"] = json!(node.pressure_assembly.incomplete());
            NodeOverview {
                status: node_status(node, live, now),
                hardware: node.hardware.overview(),
                runtime_pressure: pressure,
                phase: node.output.phase.clone(),
            }
        });
        json!(snapshot)
    }

    pub(crate) fn detail_at(&self, query: &str, now: Instant) -> Option<Value> {
        let stream = query_param(query, "stream")?;
        let task_kind = query_param(query, "task");
        let actor_key = query_param(query, "actor");
        if task_kind.is_none() && actor_key.is_none() {
            let state = self.state.read();
            let pending = state.provisioning.get(&stream);
            let node = pending.or_else(|| state.stream_for_key(&stream))?;
            let mirror = (query_param(query, "hardware").as_deref() == Some("orchestrator")
                && !node.is_orchestrator())
            .then(|| {
                state
                    .streams
                    .values()
                    .filter(|n| n.is_orchestrator())
                    .min_by_key(|n| &n.key)
            })
            .flatten();
            let card = node_card(
                node,
                pending.is_some() || node.is_live(now),
                now,
                &mirror.unwrap_or(node).hardware,
            );
            let mirrored = mirror.is_some();
            drop(state);
            let mut detail = json!(card);
            if mirrored {
                detail["hardware_mirrored"] = json!(true);
            }
            return Some(detail);
        }
        let state = self.read_after_expiry(now);
        let node = state.stream_for_key(&stream)?;
        if let Some(kind) = task_kind {
            let mut detail = node.pressure.detail(&kind, now)?;
            detail["incomplete"] = json!(node.pressure_assembly.incomplete());
            return Some(detail);
        }
        let actor = node.actors.actors.get(&actor_key?)?;
        Some(actor_detail(
            actor,
            &node.stream,
            &stream,
            now,
            node.origin.clone(),
            node.label.clone(),
        ))
    }
}

impl FusedState {
    fn stream_for_key(&self, key: &str) -> Option<&FusedNode> {
        let (name, _) = key.rsplit_once('#')?;
        self.streams.get(name).filter(|node| node.key == key)
    }

    fn install_stream(&mut self, stream: &StreamEvent, now: Instant) {
        if let Some(old) = self
            .streams
            .insert(stream.node.clone(), FusedNode::new(stream, now))
        {
            self.pressure_budget.forget(&old);
        }
    }

    fn prune_stale(&mut self, now: Instant, became_stale: bool) {
        if self.streams.len() <= STALE_POOL_CAP {
            self.stale_check_after = None;
            return;
        }
        // A refreshed TTL cannot make a node stale until now + LIVE_TTL.
        // Managed stops, unlike TTLs, can make it stale immediately. The
        // deadline is a lower bound even when concurrent frames arrive late.
        let fresh_until = now + LIVE_TTL;
        if !became_stale
            && let Some(after) = &mut self.stale_check_after
            && now <= *after
        {
            *after = (*after).min(fresh_until);
            return;
        }
        let mut next_check = fresh_until;
        let mut stale = Vec::new();
        for node in self.streams.values() {
            if !node.is_live(now) {
                stale.push(node);
            } else if node.managed_live.is_none() && !node.is_orchestrator() {
                next_check = next_check.min(node.last_seen + LIVE_TTL);
            }
        }
        self.stale_check_after = Some(next_check);
        if stale.len() > STALE_POOL_CAP {
            stale.sort_unstable_by(|a, b| (a.last_seen, &a.key).cmp(&(b.last_seen, &b.key)));
            let evict = stale[..stale.len() - STALE_POOL_CAP]
                .iter()
                .map(|node| node.stream.node.clone())
                .collect::<Vec<_>>();
            for name in evict {
                let node = self.streams.remove(&name).unwrap();
                self.pressure_budget.forget(&node);
            }
        }
    }

    /// Classify, order and cap the pools before materializing any cards.
    /// Both projections use the same generation, lifecycle and ordering rules.
    fn snapshot<T>(&self, now: Instant, card: impl Fn(&FusedNode, bool) -> T) -> FusedSnapshot<T> {
        let mut provisioning: Vec<_> = self.provisioning.values().collect();
        let (mut live, mut stale): (Vec<_>, Vec<_>) =
            self.streams.values().partition(|node| node.is_live(now));
        provisioning
            .sort_by(|a, b| (&a.stream.node, a.stream.life).cmp(&(&b.stream.node, b.stream.life)));
        live.sort_by(|a, b| {
            (!a.is_orchestrator(), &a.stream.node, a.stream.life).cmp(&(
                !b.is_orchestrator(),
                &b.stream.node,
                b.stream.life,
            ))
        });
        stale.sort_unstable_by_key(|node| {
            (
                std::cmp::Reverse(duration_ms(now.duration_since(node.last_seen))),
                &node.key,
            )
        });
        stale.truncate(STALE_POOL_CAP);
        FusedSnapshot {
            totals: fused_totals(provisioning.len(), live.len(), stale.len()),
            provisioning: provisioning.into_iter().map(|n| card(n, true)).collect(),
            live: live.into_iter().map(|n| card(n, true)).collect(),
            stale: stale.into_iter().map(|n| card(n, false)).collect(),
        }
    }
}

struct RoutedProvisionOutput {
    stream: StreamEvent,
    phase: String,
    source: Option<String>,
    text: Option<String>,
}

fn worker_run_id(event: &FrameEvent, payload: Option<&Value>) -> Option<u64> {
    if !event.channel.starts_with("myelin.node.")
        || event.stream.origin.as_deref() == Some(ORIGIN_ORCHESTRATOR)
    {
        return None;
    }
    let payload = payload?;
    let node_id = payload.get("node_id")?.as_u64()?;
    if event.stream.node.parse::<u64>().ok() != Some(node_id) {
        return None;
    }
    payload.get("run_id")?.as_u64()
}

fn provisioning_output(
    event: &FrameEvent,
    decoded_payload: Option<&Value>,
) -> Option<RoutedProvisionOutput> {
    let value = decoded_payload?;
    if event.channel == ORCHESTRATOR_LOGS {
        return Some(RoutedProvisionOutput {
            stream: event.stream.clone(),
            phase: "running".to_owned(),
            source: value
                .get("source")
                .and_then(Value::as_str)
                .map(str::to_owned),
            text: value.get("line").and_then(Value::as_str).map(str::to_owned),
        });
    }
    let (run_id, node_id, phase, source, text) = if event.channel == PROVISIONING_EVENTS {
        let event = value.get("event")?;
        let kind = event.get("kind").and_then(Value::as_str)?;
        let phase = match kind {
            "Requested" => "requested",
            "Creating" => "creating",
            "Bootstrapping" => "bootstrapping",
            "Joining" => "joining",
            "Acknowledging" => "acknowledging",
            "NodeLive" => "running",
            "ProvisionFailed" => "failed",
            "NodeStopped" => "stopped",
            _ => return None,
        };
        (
            event.get("run_id").and_then(Value::as_u64)?,
            event.get("node_id").and_then(Value::as_u64)?,
            phase.to_owned(),
            event
                .get("message")
                .and_then(Value::as_str)
                .map(|_| "provider".to_owned()),
            event
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned),
        )
    } else if event.channel.starts_with(PROVISIONING_LOG_PREFIX) {
        let line = value.get("line")?;
        let source = line
            .get("stream")
            .and_then(Value::as_str)
            .unwrap_or("Provider")
            .to_ascii_lowercase();
        (
            line.get("run_id").and_then(Value::as_u64)?,
            line.get("node_id").and_then(Value::as_u64)?,
            "provisioning".to_owned(),
            Some(source),
            line.get("line").and_then(Value::as_str).map(str::to_owned),
        )
    } else {
        return None;
    };
    Some(RoutedProvisionOutput {
        stream: StreamEvent {
            node: node_id.to_string(),
            life: run_id,
            origin: Some("bootstrap".to_owned()),
            label: Some("pending node".to_owned()),
        },
        phase,
        source,
        text,
    })
}

fn apply_routed_output(node: &mut FusedNode, routed: &RoutedProvisionOutput, now: Instant) {
    node.last_seen = now;
    if routed.stream.origin.as_deref() == Some("bootstrap") {
        node.provision_run_id = Some(routed.stream.life);
        match routed.phase.as_str() {
            "running" => node.managed_live = Some(true),
            "failed" | "stopped" => node.managed_live = Some(false),
            "requested" | "creating" | "bootstrapping" | "joining" | "acknowledging" => {
                node.managed_live = None;
            }
            _ => {}
        }
    }
    let phase = if routed.phase == "provisioning" {
        node.output
            .phase
            .clone()
            .unwrap_or_else(|| routed.phase.clone())
    } else {
        routed.phase.clone()
    };
    node.output.set_phase(&phase);
    if let (Some(source), Some(text)) = (&routed.source, &routed.text) {
        node.output.push_line(source, &phase, text.clone(), now);
    }
}

fn prune_provisioning(provisioning: &mut BTreeMap<String, FusedNode>) {
    if provisioning.len() <= STALE_POOL_CAP {
        return;
    }
    let mut oldest = provisioning
        .iter()
        .map(|(key, node)| (key.clone(), node.last_seen))
        .collect::<Vec<_>>();
    oldest.sort_by_key(|(_, seen)| *seen);
    for (key, _) in oldest.into_iter().take(provisioning.len() - STALE_POOL_CAP) {
        provisioning.remove(&key);
    }
}

fn process_output_channel(channel: &str) -> Option<(&'static str, String)> {
    let label = channel.strip_prefix("proc.")?;
    if let Some(phase) = label.strip_suffix(".stdout") {
        return Some(("stdout", phase.to_owned()));
    }
    label
        .strip_suffix(".stderr")
        .map(|phase| ("stderr", phase.to_owned()))
}

fn prune_finished_provisioning(finished: &mut BTreeSet<String>) {
    while finished.len() > STALE_POOL_CAP {
        let Some(oldest) = finished.first().cloned() else {
            break;
        };
        finished.remove(&oldest);
    }
}

/// Only changes to pressure data, not ordinary traffic, affect the byte total.
/// Keep one deadline per partial publication; there is no timer/polling task.
#[derive(Default)]
struct PressureBudget {
    bytes: usize,
    deadlines: BTreeSet<(Instant, String)>,
}

impl PressureBudget {
    const LIMIT: usize = 4 * 1024 * 1024;

    fn forget(&mut self, node: &FusedNode) {
        self.bytes -= node.pressure_bytes();
        if let Some(at) = node.pressure_assembly.deadline() {
            self.deadlines.remove(&(at, node.stream.node.clone()));
        }
    }

    fn update(&mut self, node: &mut FusedNode, value: Value, now: Instant) {
        let old_deadline = node.pressure_assembly.deadline();
        self.bytes -= node.pressure_bytes();
        if let Some(value) = node.pressure_assembly.ingest(value, now) {
            node.pressure.update(&value, now);
        }
        self.bytes += node.pressure_bytes();
        let deadline = node.pressure_assembly.deadline();
        if old_deadline != deadline {
            if let Some(at) = old_deadline {
                self.deadlines.remove(&(at, node.stream.node.clone()));
            }
            if let Some(at) = deadline {
                self.deadlines.insert((at, node.stream.node.clone()));
            }
        }
    }

    fn expiry_due(&self, now: Instant) -> bool {
        self.deadlines.first().is_some_and(|(at, _)| *at < now)
    }

    fn expire(&mut self, streams: &mut BTreeMap<String, FusedNode>, now: Instant) {
        while self.expiry_due(now) {
            let (_, name) = self.deadlines.pop_first().unwrap();
            let assembly = &mut streams.get_mut(&name).unwrap().pressure_assembly;
            self.bytes -= assembly.retained_bytes();
            assembly.expire(now);
        }
    }

    fn enforce(&mut self, streams: &mut BTreeMap<String, FusedNode>) {
        if self.bytes <= Self::LIMIT {
            return;
        }
        self.bytes = 0;
        for node in streams.values_mut() {
            node.pressure.clear_trends();
            self.bytes += node.pressure_bytes();
        }
        if self.bytes > Self::LIMIT {
            let mut oldest: Vec<_> = streams.values_mut().collect();
            oldest.sort_unstable_by(|a, b| (a.last_seen, &a.key).cmp(&(b.last_seen, &b.key)));
            for node in oldest {
                self.forget(node);
                node.pressure.evict();
                node.pressure_assembly = Default::default();
                if self.bytes <= Self::LIMIT {
                    break;
                }
            }
        }
    }
}

#[derive(Serialize)]
struct FusedSnapshot<T> {
    totals: FusedTotals,
    provisioning: Vec<T>,
    live: Vec<T>,
    stale: Vec<T>,
}

#[derive(Default, Serialize)]
struct FusedTotals {
    provisioning_nodes: u32,
    live_nodes: u32,
    stale_nodes: u32,
}

#[derive(Serialize)]
struct NodeStatus {
    stream: StreamKeySnapshot,
    live: bool,
    last_seen_ms_ago: u64,
    actor_summary: ActorSummarySnapshot,
    process: Option<crate::hardware_view::ProcessSnapshot>,
}

#[derive(Serialize)]
struct NodeOverview {
    #[serde(flatten)]
    status: NodeStatus,
    hardware: Value,
    phase: Option<String>,
    runtime_pressure: Value,
}

#[derive(Serialize)]
struct NodeCard {
    #[serde(flatten)]
    status: NodeStatus,
    last_sample_unix_ms: Option<u64>,
    errors: Vec<String>,
    cpu: Option<CpuSnapshot>,
    gpu: Option<GpuSnapshot>,
    memory: Option<telemetry::hardware::memory::HostMemorySample>,
    net: Option<crate::hardware_view::NetSnapshot>,
    storage: Option<telemetry::hardware::storage::HostStorageSample>,
    history: Vec<HardwareHistorySnapshot>,
    output: NodeOutputSnapshot,
    runtime_pressure: Value,
    /// Aggregate-only roster rows; heavy per-actor detail lives behind the
    /// detail endpoint so snapshot payload stays independent of ring sizes.
    roster: Vec<RosterRow>,
}

#[derive(Serialize)]
struct StreamKeySnapshot {
    key: String,
    node: String,
    life: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
}

#[derive(Default, Serialize)]
struct ActorSummarySnapshot {
    actors: u32,
    msg_per_sec: f64,
    mailbox_depth: u32,
    poisoned: u32,
    uptime_ms: Option<u64>,
    num_workers: Option<u32>,
}

#[derive(Serialize)]
struct NodeOutputSnapshot {
    phase: Option<String>,
    last_output_ms_ago: Option<u64>,
    lines: Vec<NodeOutputLine>,
}

#[derive(Serialize)]
struct RosterRow {
    address: String,
    name: Option<String>,
    actor_type: Option<String>,
    message_type: Option<String>,
    state: &'static str,
    mailbox_depth: u32,
    messages_processed: u64,
    msg_per_sec: f64,
    worker_id: Option<u32>,
    poisoned: bool,
    last_msg_type: Option<String>,
    last_active_ms_ago: Option<u64>,
}

#[derive(Serialize)]
struct ActorDetail {
    stream: StreamKeySnapshot,
    address: String,
    name: Option<String>,
    actor_type: Option<String>,
    message_type: Option<String>,
    worker_id: Option<u32>,
    state: &'static str,
    poisoned: bool,
    mailbox_depth: u32,
    mailbox_growth: f64,
    messages_processed: u64,
    msg_per_sec: f64,
    last_msg_type: Option<String>,
    message_type_counts: Vec<MessageTypeCountSnapshot>,
    history: Vec<ActorHistoryPoint>,
    last_active_ms_ago: Option<u64>,
    receipts: Vec<ReceiptSnapshot>,
    sampled_out: u64,
}

#[derive(Serialize)]
struct MessageTypeCountSnapshot {
    message_type: String,
    count: u64,
}

#[derive(Serialize)]
struct ActorHistoryPoint {
    ms_ago: u64,
    mailbox_depth: u32,
    msg_per_sec: f64,
}

#[derive(Serialize)]
struct ReceiptSnapshot {
    ms_ago: u64,
    ty: String,
    folded: u64,
}

fn stream_key(stream: &StreamEvent) -> String {
    format!("{}#{}", stream.node, stream.life)
}

fn node_status(node: &FusedNode, live: bool, now: Instant) -> NodeStatus {
    let totals = node.actors.totals_at(now);
    NodeStatus {
        stream: StreamKeySnapshot {
            key: node.key.clone(),
            node: node.stream.node.clone(),
            life: node.stream.life,
            origin: node.origin.clone(),
            label: node.label.clone(),
        },
        live,
        last_seen_ms_ago: duration_ms(now.duration_since(node.last_seen)),
        process: node.hardware.process.clone(),
        actor_summary: ActorSummarySnapshot {
            actors: totals.actors,
            msg_per_sec: totals.msg_per_sec,
            mailbox_depth: totals.mailbox_depth,
            poisoned: totals.poisoned,
            uptime_ms: node.actors.uptime_ms,
            num_workers: node.actors.num_workers,
        },
    }
}

fn node_card(node: &FusedNode, live: bool, now: Instant, hardware: &NodeHardwareState) -> NodeCard {
    // Address-keyed map order is the stable default. Volatile telemetry must
    // not move a row out from under the pointer; the page offers explicit sorts.
    let roster: Vec<RosterRow> = node
        .actors
        .actors
        .values()
        .map(|actor| roster_row(actor, now))
        .collect();
    NodeCard {
        status: node_status(node, live, now),
        last_sample_unix_ms: hardware.last_sample_unix_ms(),
        errors: hardware.errors(),
        cpu: hardware.cpu.as_ref().map(CpuSnapshot::from),
        gpu: hardware.gpu.as_ref().map(GpuSnapshot::from),
        memory: hardware.memory.clone(),
        net: hardware.net.clone(),
        storage: hardware.storage.clone(),
        history: hardware
            .history
            .iter()
            .map(|sample| HardwareHistorySnapshot {
                ms_ago: duration_ms(now.duration_since(sample.at)),
                sample_unix_ms: sample.sample_unix_ms,
                cpu_total_percent: sample.cpu_total_percent,
                cpu_cores_percent: sample.cpu_cores_percent.to_vec(),
                gpu_max_percent: sample.gpu_max_percent,
                gpu_memory_used_mib: sample.gpu_memory_used_mib,
                gpu_memory_total_mib: sample.gpu_memory_total_mib,
                net_rx_bps: sample.net_rx_bps,
                net_tx_bps: sample.net_tx_bps,
                memory_used_percent: sample.memory_used_percent,
                memory_pressure_some_avg10: sample.memory_pressure_some_avg10,
                storage_used_percent: sample.storage_used_percent,
                io_pressure_some_avg10: sample.io_pressure_some_avg10,
            })
            .collect(),
        output: NodeOutputSnapshot {
            phase: node.output.phase.clone(),
            last_output_ms_ago: node
                .output
                .last_output
                .map(|last| duration_ms(now.duration_since(last))),
            lines: node.output.snapshot_lines(),
        },
        runtime_pressure: {
            let mut pressure = node.pressure.snapshot(now);
            pressure["incomplete"] = json!(node.pressure_assembly.incomplete());
            pressure
        },
        roster,
    }
}

fn roster_row(actor: &ActorState, now: Instant) -> RosterRow {
    RosterRow {
        address: actor.address.clone(),
        name: actor.name.clone(),
        actor_type: actor.actor_type.clone(),
        message_type: actor.message_type.clone(),
        state: if actor.poisoned {
            "poisoned"
        } else {
            "running"
        },
        mailbox_depth: actor.mailbox_depth,
        messages_processed: actor.messages_processed,
        msg_per_sec: actor.rate_at(now),
        worker_id: actor.worker_id,
        poisoned: actor.poisoned,
        last_active_ms_ago: actor
            .last_active
            .map(|last| duration_ms(now.duration_since(last))),
        last_msg_type: actor.last_msg_type.clone(),
    }
}

fn actor_detail(
    actor: &ActorState,
    stream: &StreamEvent,
    stream_key_value: &str,
    now: Instant,
    origin: Option<String>,
    label: Option<String>,
) -> Value {
    let detail = ActorDetail {
        stream: StreamKeySnapshot {
            key: stream_key_value.to_owned(),
            node: stream.node.clone(),
            life: stream.life,
            origin,
            label,
        },
        address: actor.address.clone(),
        name: actor.name.clone(),
        actor_type: actor.actor_type.clone(),
        message_type: actor.message_type.clone(),
        worker_id: actor.worker_id,
        state: if actor.poisoned {
            "poisoned"
        } else {
            "running"
        },
        poisoned: actor.poisoned,
        mailbox_depth: actor.mailbox_depth,
        mailbox_growth: actor.mailbox_growth,
        messages_processed: actor.messages_processed,
        msg_per_sec: actor.rate_at(now),
        last_msg_type: actor.last_msg_type.clone(),
        last_active_ms_ago: actor
            .last_active
            .map(|last| duration_ms(now.duration_since(last))),
        message_type_counts: actor
            .message_type_counts
            .iter()
            .map(|(message_type, count)| MessageTypeCountSnapshot {
                message_type: message_type.clone(),
                count: *count,
            })
            .collect(),
        history: actor
            .history
            .iter()
            .map(|sample| ActorHistoryPoint {
                ms_ago: duration_ms(now.duration_since(sample.at)),
                mailbox_depth: sample.mailbox_depth,
                msg_per_sec: sample.msg_per_sec,
            })
            .collect(),
        receipts: actor
            .receipts
            .iter()
            .map(|receipt| ReceiptSnapshot {
                ms_ago: duration_ms(now.duration_since(receipt.at)),
                ty: receipt.ty.clone(),
                folded: receipt.folded,
            })
            .collect(),
        sampled_out: actor.sampled_out,
    };
    serde_json::to_value(detail).unwrap_or_else(|_| json!({}))
}

fn fused_totals(provisioning_len: usize, live_len: usize, stale_len: usize) -> FusedTotals {
    FusedTotals {
        provisioning_nodes: saturating_u32(provisioning_len),
        live_nodes: saturating_u32(live_len),
        stale_nodes: saturating_u32(stale_len),
    }
}

/// Minimal `application/x-www-form-urlencoded` reader with percent-decoding
/// (stream keys contain `#`, encoded as `%23`).
fn query_param(query: &str, key: &str) -> Option<String> {
    for pair in query.split('&') {
        let mut parts = pair.splitn(2, '=');
        if parts.next() == Some(key) {
            return parts.next().map(percent_decode);
        }
    }
    None
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = bytes
                .get(index + 1..index + 3)
                .and_then(|slice| std::str::from_utf8(slice).ok())
                .and_then(|slice| u8::from_str_radix(slice, 16).ok());
            if let Some(byte) = hex {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use telemetry::frame::{ChannelContent, ChannelId, Lifetime, NodeId, Position};

    fn ingest_json(
        view: &ControlPlaneView,
        stream: &StreamId,
        position: u64,
        channel: &str,
        payload: Vec<u8>,
    ) {
        let frame = Frame::new(ChannelId(1), Position(position), payload);
        let event = FrameEvent {
            stream: crate::StreamEvent {
                node: stream.node.as_str().to_string(),
                life: stream.life.0,
                origin: None,
                label: None,
            },
            channel: channel.to_string(),
            position,
            payload: frame.payload.clone(),
            content: ChannelContent::JsonRecord { schema: None },
        };
        view.ingest(stream, &frame, &event);
    }

    fn ingest_messagepack(
        view: &ControlPlaneView,
        stream: &StreamId,
        position: u64,
        channel: &str,
        payload: &Value,
    ) {
        let payload = telemetry::encode_record(payload).expect("MessagePack payload");
        let frame = Frame::new(ChannelId(1), Position(position), payload);
        let event = FrameEvent {
            stream: crate::StreamEvent {
                node: stream.node.as_str().to_string(),
                life: stream.life.0,
                origin: None,
                label: None,
            },
            channel: channel.to_string(),
            position,
            payload: frame.payload.clone(),
            content: ChannelContent::MessagePackRecord { schema: None },
        };
        view.ingest(stream, &frame, &event);
    }

    #[test]
    fn stream_origin_and_label_surface_on_cards() {
        let view = ControlPlaneView::default();
        let stream = StreamId::new(NodeId::new("supervisor"), Lifetime(1));
        let frame = Frame::new(ChannelId(1), Position(0), actors_payload(0, json!([])));
        let event = FrameEvent {
            stream: crate::StreamEvent {
                node: "supervisor".to_owned(),
                life: 1,
                origin: Some("orchestrator".to_owned()),
                label: Some("provisioning supervisor".to_owned()),
            },
            channel: "runtime.actors".to_owned(),
            position: 0,
            payload: frame.payload.clone(),
            content: ChannelContent::JsonRecord { schema: None },
        };
        view.ingest(&stream, &frame, &event);

        let snapshot = view.snapshot_json();
        let card = &snapshot["live"][0]["stream"];
        assert_eq!(card["origin"], json!("orchestrator"));
        assert_eq!(card["label"], json!("provisioning supervisor"));
    }

    #[test]
    fn provisioning_tail_merges_into_joined_node_card() {
        let view = ControlPlaneView::default();
        let orchestrator = StreamId::new(NodeId::new("orchestrator"), Lifetime(42));
        ingest_json(
            &view,
            &orchestrator,
            0,
            PROVISIONING_EVENTS,
            serde_json::to_vec(&json!({
                "event": {
                    "run_id": 42,
                    "node_id": 7,
                    "kind": "Requested",
                    "message": "leasing GPU"
                }
            }))
            .unwrap(),
        );
        let pending = view.snapshot_json();
        let pending_card = pending["provisioning"]
            .as_array()
            .unwrap()
            .iter()
            .find(|card| card["stream"]["node"] == "7")
            .expect("pending card");
        assert_eq!(pending_card["stream"]["origin"], "bootstrap");
        assert_eq!(pending_card["output"]["phase"], "requested");
        let detail = view.detail_json("stream=7%2342").expect("pending detail");
        assert_eq!(detail["output"]["lines"], pending_card["output"]["lines"]);
        assert_eq!(detail["live"], true);
        assert_eq!(
            view.overview_at(Instant::now())["provisioning"][0]["phase"],
            "requested"
        );
        {
            let mut state = view.state.write();
            state
                .provisioning
                .get_mut("7#42")
                .expect("provisioning node")
                .last_seen -= LIVE_TTL + Duration::from_secs(1);
        }
        let aged = view.snapshot_json();
        assert_eq!(aged["provisioning"].as_array().map(Vec::len), Some(1));
        assert_eq!(aged["stale"].as_array().map(Vec::len), Some(0));

        ingest_json(
            &view,
            &orchestrator,
            1,
            "myelin.provisioning.logs.node.7.stdout",
            serde_json::to_vec(&json!({
                "line": {
                    "run_id": 42,
                    "node_id": 7,
                    "stream": "Stdout",
                    "line": "runtime starting"
                }
            }))
            .unwrap(),
        );
        let remote = StreamId::new(NodeId::new("7"), Lifetime(43));
        ingest_json(
            &view,
            &remote,
            0,
            "myelin.node.runtime",
            serde_json::to_vec(&json!({"run_id": 42, "node_id": 7})).unwrap(),
        );
        ingest_json(
            &view,
            &remote,
            2,
            "proc.contextual-python.stdout",
            b"process output\n".to_vec(),
        );

        let joined = view.snapshot_json();
        assert_eq!(joined["provisioning"].as_array().map(Vec::len), Some(0));
        let cards = joined["live"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|card| card["stream"]["node"] == "7")
            .collect::<Vec<_>>();
        assert_eq!(cards.len(), 1, "join keeps one visual identity");
        assert_eq!(cards[0]["output"]["phase"], "contextual-python");
        assert_eq!(cards[0]["output"]["lines"].as_array().unwrap().len(), 3);
        assert_eq!(cards[0]["output"]["lines"][2]["source"], "stdout");
        assert_eq!(cards[0]["output"]["lines"][2]["text"], "process output");

        // Lifecycle events must still reach the joined stream after its
        // independently allocated telemetry generation replaces the pending card.
        for (position, kind, expected_live) in [(3, "NodeLive", true), (4, "NodeStopped", false)] {
            ingest_json(
                &view,
                &orchestrator,
                position,
                PROVISIONING_EVENTS,
                serde_json::to_vec(&json!({
                    "event": {"run_id": 42, "node_id": 7, "kind": kind}
                }))
                .unwrap(),
            );
            let snapshot = view.snapshot_at(Instant::now() + LIVE_TTL + Duration::from_secs(1));
            assert_eq!(snapshot["provisioning"].as_array().unwrap().len(), 0);
            let pool = if expected_live { "live" } else { "stale" };
            let card = snapshot[pool]
                .as_array()
                .unwrap()
                .iter()
                .find(|card| card["stream"]["node"] == "7")
                .expect("managed worker card");
            assert_eq!(card["stream"]["life"], 43);
            assert_eq!(card["live"], expected_live);
            assert_eq!(
                card["output"]["phase"],
                if expected_live { "running" } else { "stopped" }
            );
        }
    }

    #[test]
    fn orchestrator_stdio_stays_on_the_orchestrator_stream() {
        let event = FrameEvent {
            stream: crate::StreamEvent {
                node: "myelin-orchestrator".to_owned(),
                life: 42,
                origin: Some("orchestrator".to_owned()),
                label: Some("provisioning supervisor".to_owned()),
            },
            channel: ORCHESTRATOR_LOGS.to_owned(),
            position: 0,
            payload: serde_json::to_vec(&json!({
                "source": "stderr",
                "line": "SSH identity registered"
            }))
            .unwrap(),
            content: ChannelContent::JsonRecord { schema: None },
        };

        let decoded = event.decoded_payload();
        let routed = provisioning_output(&event, decoded.as_ref()).expect("orchestrator log route");

        assert_eq!(routed.stream.node, "myelin-orchestrator");
        assert_eq!(routed.stream.origin.as_deref(), Some("orchestrator"));
        assert_eq!(routed.source.as_deref(), Some("stderr"));
        assert_eq!(routed.text.as_deref(), Some("SSH identity registered"));
    }
    #[test]
    fn terminal_provisioning_is_removed_and_late_logs_do_not_recreate_it() {
        let view = ControlPlaneView::default();
        let orchestrator = StreamId::new(NodeId::new("orchestrator"), Lifetime(42));
        for (position, kind) in [(0, "Requested"), (1, "NodeStopped")] {
            ingest_json(
                &view,
                &orchestrator,
                position,
                PROVISIONING_EVENTS,
                serde_json::to_vec(&json!({
                    "event": {
                        "run_id": 42,
                        "node_id": 7,
                        "kind": kind
                    }
                }))
                .unwrap(),
            );
        }
        ingest_json(
            &view,
            &orchestrator,
            2,
            "myelin.provisioning.logs.node.7.stdout",
            serde_json::to_vec(&json!({
                "line": {
                    "run_id": 42,
                    "node_id": 7,
                    "stream": "Stdout",
                    "line": "late output"
                }
            }))
            .unwrap(),
        );
        for node_id in 100_u64..175 {
            ingest_json(
                &view,
                &orchestrator,
                node_id,
                PROVISIONING_EVENTS,
                serde_json::to_vec(&json!({
                    "event": {
                        "run_id": 42,
                        "node_id": node_id,
                        "kind": "NodeStopped"
                    }
                }))
                .unwrap(),
            );
        }

        let snapshot = view.snapshot_json();
        assert_eq!(snapshot["provisioning"].as_array().map(Vec::len), Some(0));
        assert_eq!(snapshot["stale"].as_array().map(Vec::len), Some(0));
        assert_eq!(
            view.state.read().finished_provisioning.len(),
            STALE_POOL_CAP
        );
    }

    fn actors_payload(worker: u32, actors: serde_json::Value) -> Vec<u8> {
        serde_json::json!({ "worker_id": worker, "actors": actors })
            .to_string()
            .into_bytes()
    }

    #[test]
    fn live_and_stale_streams_render_in_separate_pools() {
        let view = ControlPlaneView::default();
        let live = StreamId::new(NodeId::new("live-node"), Lifetime(1));
        let stale = StreamId::new(NodeId::new("stale-node"), Lifetime(1));
        ingest_json(
            &view,
            &live,
            0,
            "runtime.actors",
            actors_payload(
                0,
                serde_json::json!([{ "address": "aa", "actor_type": "PingActor",
                    "messages_processed": 3, "last_msg_type": "Ping" }]),
            ),
        );
        ingest_json(
            &view,
            &stale,
            0,
            "runtime.actors",
            actors_payload(0, serde_json::json!([{ "address": "bb" }])),
        );

        let snapshot = view.snapshot_json();
        // Freshly ingested: both live.
        assert_eq!(snapshot["live"].as_array().map(Vec::len), Some(2));
        assert_eq!(snapshot["totals"]["live_nodes"].as_u64(), Some(2));

        // The stale pool split is time-based; simulate by direct state surgery
        // because Instant cannot be rewound through the public API.
        {
            let mut state = view.state.write();
            let node = state.streams.get_mut("stale-node").expect("stale node");
            node.last_seen -= LIVE_TTL + Duration::from_secs(1);
        }
        let snapshot = view.snapshot_json();
        let live_nodes = snapshot["live"].as_array().expect("live array");
        let stale_nodes = snapshot["stale"].as_array().expect("stale array");
        assert_eq!(live_nodes.len(), 1);
        assert_eq!(stale_nodes.len(), 1);
        assert_eq!(live_nodes[0]["stream"]["node"], json!("live-node"));
        assert_eq!(stale_nodes[0]["stream"]["node"], json!("stale-node"));
        assert_eq!(snapshot["totals"]["stale_nodes"].as_u64(), Some(1));
    }

    #[test]
    fn orchestrator_stream_stays_live_beyond_ttl_and_survives_pool_eviction() {
        let view = ControlPlaneView::default();
        let orch = StreamId::new(NodeId::new("orch"), Lifetime(1));
        let worker = StreamId::new(NodeId::new("worker"), Lifetime(1));
        let frame = Frame::new(ChannelId(1), Position(0), actors_payload(0, json!([])));
        for (stream, origin) in [(&orch, Some("orchestrator")), (&worker, None)] {
            let event = FrameEvent {
                stream: crate::StreamEvent {
                    node: stream.node.as_str().to_string(),
                    life: stream.life.0,
                    origin: origin.map(str::to_owned),
                    label: None,
                },
                channel: "runtime.actors".to_owned(),
                position: 0,
                payload: frame.payload.clone(),
                content: ChannelContent::JsonRecord { schema: None },
            };
            view.ingest(stream, &frame, &event);
        }
        {
            let mut state = view.state.write();
            for node in state.streams.values_mut() {
                node.last_seen -= LIVE_TTL + Duration::from_secs(1);
            }
        }

        let snapshot = view.snapshot_json();
        let live = snapshot["live"].as_array().expect("live array");
        assert_eq!(live.len(), 1, "only the orchestrator stays live");
        assert_eq!(live[0]["stream"]["node"], json!("orch"));
        assert_eq!(live[0]["live"], json!(true));
        assert_eq!(snapshot["stale"].as_array().map(Vec::len), Some(1));

        // The stale-pool eviction sweep must not remove the orchestrator
        // stream even when it is the oldest entry.
        let fresh = StreamId::new(NodeId::new("fresh"), Lifetime(1));
        ingest_json(
            &view,
            &fresh,
            0,
            "runtime.actors",
            actors_payload(0, json!([])),
        );
        let snapshot = view.snapshot_json();
        let still_live: Vec<&str> = snapshot["live"]
            .as_array()
            .expect("live array")
            .iter()
            .map(|card| card["stream"]["node"].as_str().expect("node"))
            .collect();
        assert!(
            still_live.contains(&"orch"),
            "orchestrator evicted: {still_live:?}"
        );
        // Orchestrator leads the live pool regardless of node name order.
        assert_eq!(still_live.first(), Some(&"orch"));
    }

    #[test]
    fn hardware_channels_fold_into_fleet_snapshot() {
        let view = ControlPlaneView::default();
        let stream = StreamId::new(NodeId::new("worker"), Lifetime(1));
        let cpu = json!({
            "schema":"host.cpu.v1",
            "seq":1,
            "sample_unix_ms":1_000,
            "query_elapsed_ms":1,
            "host":{
                "logical_cpus":8,
                "total_percent":42.5,
                "idle_percent":57.5,
                "iowait_percent":0.0,
                "steal_percent":0.0,
                "load1":1.0,
                "load5":0.5,
                "load15":0.25
            },
            "cores":[
                {"index":0,"total_percent":25.0,"idle_percent":75.0,"iowait_percent":0.0,"steal_percent":0.0},
                {"index":1,"total_percent":60.0,"idle_percent":40.0,"iowait_percent":0.0,"steal_percent":0.0}
            ],
            "processes":[],
            "error":null
        });
        let gpu = json!({
            "schema":"host.gpu.v1",
            "seq":1,
            "sample_unix_ms":1_000,
            "query_elapsed_ms":2,
            "gpus":[{
                "index":0,
                "uuid":"gpu-0",
                "name":"test gpu",
                "memory_used_mib":512,
                "memory_total_mib":4096,
                "utilization_gpu_percent":71,
                "utilization_memory_percent":12,
                "temperature_c":55,
                "power_draw_w":25.0
            }],
            "processes":[],
            "error":null
        });
        let memory = json!({
            "schema":"host.memory.v1",
            "seq":1,
            "sample_unix_ms":2_000,
            "query_elapsed_ms":1,
            "total_bytes":16_000,
            "available_bytes":4_000,
            "used_bytes":12_000,
            "cached_bytes":2_000,
            "swap_total_bytes":8_000,
            "swap_used_bytes":1_000,
            "pressure":{
                "some_avg10":1.25,
                "some_avg60":0.75,
                "some_avg300":0.5,
                "some_total_us":100,
                "full_avg10":0.1,
                "full_avg60":0.05,
                "full_avg300":0.01,
                "full_total_us":10
            },
            "error":null
        });
        let net_sample = |seq, sample_unix_ms, rx_bytes, tx_bytes| {
            json!({
                "schema":"host.net.v1",
                "seq":seq,
                "sample_unix_ms":sample_unix_ms,
                "interfaces":[{
                    "name":"eth0",
                    "rx_bytes":rx_bytes,
                    "tx_bytes":tx_bytes,
                    "rx_packets":10,
                    "tx_packets":10,
                    "rx_errors":0,
                    "tx_errors":0,
                    "rx_dropped":0,
                    "tx_dropped":0
                }],
                "error":null
            })
        };
        let storage = json!({
            "schema":"host.storage.v1",
            "seq":1,
            "sample_unix_ms":2_000,
            "query_elapsed_ms":1,
            "filesystems":[{
                "mount":"/",
                "total_bytes":100_000,
                "used_bytes":80_000,
                "available_bytes":20_000,
                "used_percent":80.0
            }],
            "pressure":{
                "some_avg10":2.5,
                "some_avg60":1.5,
                "some_avg300":0.5,
                "some_total_us":200,
                "full_avg10":0.2,
                "full_avg60":0.1,
                "full_avg300":0.05,
                "full_total_us":20
            },
            "error":null
        });

        for (position, channel, payload) in [
            (0, "host.cpu", cpu),
            (1, "host.gpu", gpu),
            (2, "host.memory", memory),
            (3, "host.net", net_sample(0, 1_000, 1_000, 2_000)),
            (4, "host.net", net_sample(1, 2_000, 2_000, 3_500)),
            (5, "host.storage", storage),
        ] {
            ingest_messagepack(&view, &stream, position, channel, &payload);
        }

        let snapshot = view.snapshot_json();
        let node = &snapshot["live"][0];
        assert_eq!(node["cpu"]["host"]["total_percent"], json!(42.5));
        assert_eq!(node["gpu"]["gpus"][0]["utilization_gpu_percent"], json!(71));
        assert_eq!(node["cpu"]["cores"][1]["total_percent"], json!(60.0));
        assert_eq!(node["memory"]["used_bytes"], json!(12_000));
        assert_eq!(node["net"]["interfaces"][0]["rx_bps"], json!(1_000.0));
        assert_eq!(node["net"]["interfaces"][0]["tx_bps"], json!(1_500.0));
        assert_eq!(
            node["storage"]["filesystems"][0]["used_percent"],
            json!(80.0)
        );
        for section in ["cpu", "gpu", "memory", "net", "storage"] {
            assert!(
                node[section].get("error").is_none(),
                "{section} emitted a null error field"
            );
        }
        assert_eq!(node["history"][0]["cpu_cores_percent"], json!([25.0, 60.0]));
        assert_eq!(
            node["history"][0]["memory_pressure_some_avg10"],
            json!(1.25)
        );
        assert_eq!(node["history"][0]["io_pressure_some_avg10"], json!(2.5));
        let overview = view.snapshot_json_with_query("projection=overview");
        let hardware = &overview["live"][0]["hardware"];
        assert_eq!(hardware["cpu_percent"], 42.5);
        assert_eq!(hardware["gpu_percent"], 71);
        assert_eq!(hardware["storage_percent"], 80.0);
        assert_eq!(hardware["used_bytes"], 12_000);
        assert_eq!(hardware["rx_bps"], 1_000.0);
        assert_eq!(hardware["tx_bps"], 1_500.0);
        assert_eq!(node["last_sample_unix_ms"], json!(2_000));
        assert!(node["errors"].as_array().expect("errors").is_empty());

        // The first sample after resuming may be missed. Do not average the
        // unwatched interval into the next observed interface rate.
        let mut resumed = net_sample(4, 20_000, 12_000, 15_000);
        resumed["sampling_epoch"] = json!(3);
        ingest_messagepack(&view, &stream, 6, "host.net", &resumed);
        let resumed = view.snapshot_json();
        let interface = &resumed["live"][0]["net"]["interfaces"][0];
        assert_eq!(interface["rx_bytes"], 12_000);
        assert!(interface["rx_bps"].is_null() && interface["tx_bps"].is_null());
    }

    #[test]
    fn roster_default_order_does_not_follow_volatile_throughput() {
        let view = ControlPlaneView::default();
        let stream = StreamId::new(NodeId::new("node"), Lifetime(1));
        ingest_json(
            &view,
            &stream,
            0,
            "runtime.actors",
            actors_payload(
                0,
                json!([
                    { "address": "zz", "messages_processed": 100 },
                    { "address": "aa", "messages_processed": 1 }
                ]),
            ),
        );
        {
            let mut state = view.state.write();
            let actors = &mut state.streams.get_mut("node").expect("node").actors.actors;
            actors.get_mut("zz").expect("zz actor").msg_per_sec = 10_000.0;
            actors.get_mut("aa").expect("aa actor").msg_per_sec = 1.0;
        }

        let snapshot = view.snapshot_json();
        let addresses: Vec<&str> = snapshot["live"][0]["roster"]
            .as_array()
            .expect("roster")
            .iter()
            .map(|actor| actor["address"].as_str().expect("address"))
            .collect();
        assert_eq!(addresses, vec!["aa", "zz"]);
    }

    #[test]
    fn newer_life_generation_evicts_superseded_stream() {
        let view = ControlPlaneView::default();
        let old = StreamId::new(NodeId::new("node"), Lifetime(1));
        let new = StreamId::new(NodeId::new("node"), Lifetime(2));
        ingest_json(
            &view,
            &old,
            0,
            "runtime.actors",
            actors_payload(0, json!([])),
        );
        ingest_json(
            &view,
            &new,
            0,
            "runtime.actors",
            actors_payload(0, json!([])),
        );
        ingest_json(
            &view,
            &old,
            1,
            "runtime.actors",
            actors_payload(0, json!([])),
        );

        let snapshot = view.snapshot_json();
        let nodes: Vec<&str> = snapshot["live"]
            .as_array()
            .expect("live array")
            .iter()
            .map(|node| node["stream"]["key"].as_str().expect("key"))
            .collect();
        assert_eq!(nodes, vec!["node#2"]);
    }

    #[test]
    fn stale_pool_is_hard_capped() {
        let view = ControlPlaneView::default();
        let start = Instant::now();
        let mut event = FrameEvent {
            stream: StreamEvent {
                node: String::new(),
                life: 1,
                origin: None,
                label: None,
            },
            channel: "runtime.actors".into(),
            position: 0,
            payload: actors_payload(0, json!([])),
            content: ChannelContent::JsonRecord { schema: None },
        };
        for index in 0..STALE_POOL_CAP + 5 {
            event.stream.node = format!("old-{index:02}");
            view.ingest_at(&event, start);
        }
        event.stream.node = "fresh".into();
        view.ingest_at(&event, start + LIVE_TTL);
        assert!(
            view.detail_at("stream=old-00%231", start + LIVE_TTL)
                .is_some()
        );
        let after = start + LIVE_TTL + Duration::from_nanos(1);
        view.ingest_at(&event, after);
        assert!(view.detail_at("stream=old-04%231", after).is_none());
        assert!(view.detail_at("stream=old-05%231", after).is_some());
        assert_eq!(view.state.read().streams.len(), STALE_POOL_CAP + 1);
    }

    #[test]
    fn managed_stops_enforce_stale_cap_before_any_ttl_expires() {
        let start = Instant::now();
        let view = ControlPlaneView::default();
        let mut event = FrameEvent {
            stream: StreamEvent {
                node: String::new(),
                life: 9,
                origin: None,
                label: None,
            },
            channel: "runtime.actors".into(),
            position: 0,
            payload: actors_payload(0, json!([])),
            content: ChannelContent::JsonRecord { schema: None },
        };
        for id in 0..=STALE_POOL_CAP {
            event.stream.node = id.to_string();
            view.ingest_at(&event, start);
        }
        event.stream.node = "supervisor".into();
        event.stream.origin = Some(ORIGIN_ORCHESTRATOR.into());
        event.channel = PROVISIONING_EVENTS.into();
        for id in 0..=STALE_POOL_CAP {
            event.payload = serde_json::to_vec(&json!({
                "event":{"run_id":9, "node_id":id, "kind":"NodeStopped"}
            }))
            .unwrap();
            view.ingest_at(&event, start + Duration::from_millis(id as u64));
        }
        assert!(view.detail_at("stream=0%239", start).is_none());
        assert_eq!(
            view.detail_at("stream=1%239", start).unwrap()["live"],
            false
        );
    }

    #[test]
    fn pressure_budget_releases_partial_bytes_at_expiry_eviction_and_generation_change() {
        // Two current rows fit together once trends are cleared, unless an
        // 8 KiB partial is still retained. Exercise both sides of its deadline.
        let kinds = [
            "node",
            "client",
            "shell-session",
            "telemetry",
            "dashboard",
            "transport",
            "other",
        ];
        let mut value = json!({
            "schema_version":1, "sample_seq":1, "sample_mono_ns":1, "metrics_level":"basic",
            "timing_epoch":0, "tasks":kinds.map(|kind| json!({"kind":kind})), "extra":""
        });
        let padding = 130_900 - serde_json::to_vec(&value).unwrap().len();
        value["extra"] = json!("x".repeat(padding));
        let sample = serde_json::to_vec(&value).unwrap();
        let chunk = serde_json::to_vec(&json!({
            "schema_version":1, "sample_seq":2, "sample_mono_ns":2, "snapshot_id":2,
            "chunk_index":0, "chunk_count":2, "chunk_data":"x".repeat(8192)
        }))
        .unwrap();
        let ttl = Duration::from_secs(3);
        for (delay, replace, evicted) in [
            (ttl, false, true),
            (ttl + Duration::from_nanos(1), false, false),
            (Duration::from_secs(1), true, false),
        ] {
            let view = ControlPlaneView::default();
            let start = Instant::now();
            let mut event = FrameEvent {
                stream: StreamEvent {
                    node: "a#worker".into(),
                    life: 1,
                    origin: None,
                    label: None,
                },
                channel: "runtime.pressure".into(),
                position: 0,
                payload: sample.clone(),
                content: ChannelContent::JsonRecord { schema: None },
            };
            view.ingest_at(&event, start);
            event.payload.clone_from(&chunk);
            view.ingest_at(&event, start);
            event.payload.clone_from(&sample);
            if replace {
                event.stream.life = 2;
                view.ingest_at(&event, start);
                assert!(view.detail_at("stream=a%23worker%231", start).is_none());
            }
            event.stream.node = "b".into();
            view.ingest_at(&event, start + delay);
            let query = format!("stream=a%23worker%23{}&task=node", event.stream.life);
            let detail = view
                .detail_at(&query, start + ttl + Duration::from_secs(1))
                .unwrap();
            assert_eq!(detail["error"].is_string(), evicted);
            assert_eq!(detail["incomplete"], !replace && !evicted);
            assert_eq!(detail["sample_seq"], 1);
            assert_eq!(detail["group"]["trend"], json!([]));
            assert_eq!(detail["available"], !evicted);
        }
    }

    #[test]
    fn detail_returns_actor_diet_and_receipts() {
        let view = ControlPlaneView::default();
        let stream = StreamId::new(NodeId::new("node"), Lifetime(4));
        ingest_json(
            &view,
            &stream,
            0,
            "runtime.actors",
            actors_payload(
                7,
                serde_json::json!([{
                    "address": "ff00",
                    "actor_type": "OrchestratorActor",
                    "message_type": "OrchestratorMsg",
                    "mailbox_depth": 2,
                    "messages_processed": 10,
                    "last_msg_type": "Ping",
                    "message_type_counts": [ { "ty": "Ping", "count": 6 },
                                             { "ty": "Pong", "count": 4 } ]
                }]),
            ),
        );

        let detail = view
            .detail_json("stream=node%234&actor=ff00")
            .expect("detail");
        assert_eq!(detail["address"], json!("ff00"));
        assert_eq!(detail["actor_type"], json!("OrchestratorActor"));
        assert_eq!(detail["worker_id"], json!(7));
        assert_eq!(
            detail["message_type_counts"][0]["message_type"],
            json!("Ping")
        );
        assert_eq!(detail["receipts"].as_array().map(Vec::len), Some(1));
        assert_eq!(detail["receipts"][0]["ty"], json!("Ping"));
    }

    #[test]
    fn message_jump_folds_into_one_receipt_with_sampled_count() {
        let view = ControlPlaneView::default();
        let stream = StreamId::new(NodeId::new("node"), Lifetime(1));
        ingest_json(
            &view,
            &stream,
            0,
            "runtime.actors",
            actors_payload(
                0,
                serde_json::json!([{ "address": "aa", "messages_processed": 1,
                    "last_msg_type": "Ping" }]),
            ),
        );
        // Same-tick follow-up: a jump of 4 messages within the interval.
        ingest_json(
            &view,
            &stream,
            1,
            "runtime.actors",
            actors_payload(
                0,
                serde_json::json!([{ "address": "aa", "messages_processed": 5,
                    "last_msg_type": "Ping" }]),
            ),
        );

        let detail = view
            .detail_json("stream=node%231&actor=aa")
            .expect("detail");
        let receipts = detail["receipts"].as_array().expect("receipts");
        assert_eq!(receipts.len(), 1);
        assert_eq!(detail["sampled_out"].as_u64(), Some(4));
    }

    #[test]
    fn overview_keeps_pool_identity_but_only_the_selected_node_materializes_detail() {
        let view = ControlPlaneView::default();
        let start = Instant::now();
        let actors: Vec<_> = (0..32).map(|i| json!({"address":format!("actor-{i}"),"actor_type":"Fixture","messages_processed":i})).collect();
        for i in 0..3 {
            let stream = StreamEvent {
                node: format!("node-{i}"),
                life: 7,
                origin: (i == 2).then(|| "orchestrator".to_owned()),
                label: Some(format!("fixture {i}")),
            };
            let mut event = FrameEvent {
                stream,
                channel: "runtime.actors".into(),
                position: 0,
                payload: actors_payload(0, json!(actors)),
                content: ChannelContent::JsonRecord { schema: None },
            };
            view.ingest_at(&event, start);
            event.channel = "host.memory".into();
            for tick in 0..30 {
                event.position = tick;
                event.payload = serde_json::to_vec(&json!({
                    "schema":"host.memory.v1","seq":tick,"sample_unix_ms":tick*1000,
                    "query_elapsed_ms":1,"total_bytes":8000,"used_bytes":1000+i,
                }))
                .unwrap();
                view.ingest_at(&event, start + Duration::from_secs(tick));
            }
            event.channel = "proc.example.stdout".into();
            event.content = ChannelContent::TextStream;
            event.payload = format!("selected output {i}\n").into_bytes();
            view.ingest_at(&event, start + Duration::from_secs(29));
        }
        let now = start + Duration::from_secs(40);
        let full = view.snapshot_at(now);
        let overview = view.overview_at(now);
        assert_eq!(overview["totals"], full["totals"]);
        assert_eq!(overview["live"][0]["stream"]["node"], "node-2");
        assert_eq!(overview["stale"].as_array().unwrap().len(), 2);
        for pool in ["live", "stale"] {
            for (card, summary) in full[pool]
                .as_array()
                .unwrap()
                .iter()
                .zip(overview[pool].as_array().unwrap())
            {
                for field in [
                    "stream",
                    "actor_summary",
                    "live",
                    "last_seen_ms_ago",
                    "process",
                ] {
                    assert_eq!(summary[field], card[field]);
                }
                assert_eq!(card["history"].as_array().unwrap().len(), 30);
                assert_eq!(card["roster"].as_array().unwrap().len(), 32);
                assert_eq!(card["output"]["lines"].as_array().unwrap().len(), 1);
                assert_eq!(summary["phase"], card["output"]["phase"]);
                for field in ["history", "roster", "output", "cpu", "net"] {
                    assert!(summary.get(field).is_none());
                }
                assert!(summary["runtime_pressure"].get("groups").is_none());
            }
        }
        let focused = view.detail_at("stream=node-0%237", now).unwrap();
        assert_eq!(focused, full["stale"][0]);
        let mirrored = view
            .detail_at("stream=node-0%237&hardware=orchestrator", now)
            .unwrap();
        assert_eq!(mirrored["memory"], full["live"][0]["memory"]);
        assert_eq!(mirrored["output"], focused["output"]);
        assert_eq!(mirrored["hardware_mirrored"], true);
        assert!(view.detail_at("stream=node-0%236", now).is_none());
        let size = |value: &Value| serde_json::to_vec(value).unwrap().len();
        eprintln!(
            "fleet JSON bytes: full={} overview={} selected={}",
            size(&full),
            size(&overview),
            size(&focused)
        );
        assert!(size(&overview) < size(&full) / 10);
    }

    /// `cargo test -p dashboard --release --lib host_net_ingest_scaling -- --ignored --nocapture`
    #[test]
    #[ignore = "scoped fleet ingest microbenchmark"]
    fn host_net_ingest_scaling() {
        const FRAMES: u64 = 20_000;
        for streams in [1, 8, 32] {
            let now = Instant::now();
            let view = ControlPlaneView::default();
            let mut event = FrameEvent {
                stream: StreamEvent {
                    node: String::new(),
                    life: 1,
                    origin: None,
                    label: None,
                },
                channel: "host.net".into(),
                position: 0,
                payload: br#"{"schema":"host.net.v1","seq":1,"sample_unix_ms":1000,"interfaces":[{"name":"eth0","rx_bytes":100,"tx_bytes":200,"rx_packets":1,"tx_packets":2,"rx_errors":0,"tx_errors":0,"rx_dropped":0,"tx_dropped":0}]}"#.to_vec(),
                content: ChannelContent::JsonRecord { schema: None },
            };
            for index in 0..streams {
                event.stream.node = format!("worker-{index:02}");
                view.ingest_at(&event, now);
            }
            let mut samples = [0; 7];
            for sample in &mut samples {
                let start = Instant::now();
                for position in 0..FRAMES {
                    event.position = position;
                    view.ingest_at(std::hint::black_box(&event), Instant::now());
                }
                *sample = start.elapsed().as_nanos() / u128::from(FRAMES);
            }
            samples.sort_unstable();
            eprintln!(
                "{streams} streams: {} ns/host.net frame (median)",
                samples[3]
            );
        }
    }

    #[test]
    fn detail_requires_known_stream() {
        let view = ControlPlaneView::default();
        assert!(view.detail_json("").is_none());
        assert!(view.detail_json("stream=node%231").is_none());
    }

    #[test]
    fn percent_decoding_handles_hash_and_plus() {
        assert_eq!(
            query_param("stream=node%234&actor=ab", "stream").as_deref(),
            Some("node#4")
        );
        assert_eq!(query_param("a=1&actor=cd", "actor").as_deref(), Some("cd"));
        assert_eq!(query_param("stream=x", "actor"), None);
    }
}
