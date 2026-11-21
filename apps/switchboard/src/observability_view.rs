//! Application-owned read-only wire/session projection shared by fleet and topology.
use axum::{Router, routing::get};
use dashboard::{
    DashboardPlugin, FrameEvent, PluginPage, record_assembly::RecordAssembly, view::DashboardView,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use telemetry::frame::{Frame, StreamId};

const FAMILIES: [&str; 3] = [
    "switchboard.wire",
    "switchboard.sessions",
    "switchboard.traffic",
];
const RETENTION_BYTES: usize = 4 * 1024 * 1024;
const STALE_AFTER: Duration = Duration::from_secs(8);
const SCRIPT_URL: &str = "/switchboard/observability.js";

pub fn registration() -> (Arc<dyn DashboardView>, DashboardPlugin, &'static str) {
    let routes = Router::new().route(
        SCRIPT_URL,
        get(|| async {
            (
                [(
                    axum::http::header::CONTENT_TYPE,
                    "text/javascript; charset=utf-8",
                )],
                include_str!("observability_page.js"),
            )
        }),
    );
    let plugin = DashboardPlugin::new(routes).with_page(PluginPage::new(
        "switchboard-topology",
        "Topology",
        "/view/switchboard/topology",
        include_str!("topology_page.html"),
    ));
    (Arc::new(ObservabilityView::default()), plugin, SCRIPT_URL)
}

#[derive(Default)]
struct ObservabilityView {
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    streams: BTreeMap<String, Producer>,
    evictions: u64,
}
struct Producer {
    node: String,
    label: Option<String>,
    life: u64,
    seen: Instant,
    families: [Family; 3],
}
#[derive(Default)]
struct Family {
    assembly: RecordAssembly,
    seq: Option<u64>,
    seen: Option<Instant>,
    coverage: Value,
    capabilities: Value,
    rows: BTreeMap<String, Row>,
    error: Option<String>,
    drops: u64,
}
struct Row {
    value: Value,
    mono: u64,
    seen: Instant,
    rates: Value,
    trend: VecDeque<Value>,
    trend_mono: Option<u64>,
    bytes: usize,
}

impl DashboardView for ObservabilityView {
    fn id(&self) -> &'static str {
        "switchboard/observability"
    }
    fn title(&self) -> &'static str {
        "Wire and sessions"
    }
    fn show_in_nav(&self) -> bool {
        false
    }
    fn channels(&self) -> &'static [&'static str] {
        &FAMILIES
    }
    fn ingest(&self, _: &StreamId, _: &Frame, event: &FrameEvent) {
        let Some(index) = FAMILIES.iter().position(|name| *name == event.channel) else {
            return;
        };
        let Some(value) = event.decoded_payload() else {
            return;
        };
        self.state.lock().unwrap().ingest(
            &event.stream.node,
            event.stream.label.as_deref(),
            event.stream.life,
            index,
            value,
            Instant::now(),
        );
    }
    fn snapshot_json(&self) -> Value {
        self.state.lock().unwrap().snapshot(Instant::now())
    }
    fn detail_json(&self, query: &str) -> Option<Value> {
        let args: BTreeMap<String, String> =
            axum::extract::Query::<BTreeMap<String, String>>::try_from_uri(
                &format!("/?{query}").parse::<axum::http::Uri>().ok()?,
            )
            .ok()?
            .0;
        let stream = args.get("stream")?;
        let family = args.get("family").map(String::as_str).unwrap_or("wire");
        let index = match family {
            "wire" => 0,
            "sessions" => 1,
            "traffic" => 2,
            _ => return None,
        };
        let mut state = self.state.lock().unwrap();
        let producer = state.streams.get_mut(stream)?;
        let now = Instant::now();
        producer.families[index].assembly.expire(now);
        let family = &producer.families[index];
        let row = if let Some(id) = args.get("id") {
            Some((id.as_str(), family.rows.get(id)?))
        } else {
            None
        };
        let mut result = family.snapshot(now, true, row);
        result["producer"] = json!(producer.node);
        result["label"] = json!(producer.label);
        result["stream"] = json!(stream);
        Some(result)
    }
}
impl State {
    fn ingest(
        &mut self,
        node: &str,
        label: Option<&str>,
        life: u64,
        index: usize,
        value: Value,
        now: Instant,
    ) {
        if self
            .streams
            .values()
            .any(|p| p.node == node && p.life > life)
        {
            return;
        }
        self.streams.retain(|_, p| p.node != node || p.life >= life);
        let key = format!("{node}#{life}");
        let producer = self.streams.entry(key).or_insert_with(|| Producer {
            node: node.to_owned(),
            label: None,
            life,
            seen: now,
            families: std::array::from_fn(|_| Family::default()),
        });
        producer.seen = now;
        if producer.label.as_deref() != label {
            producer.label = label.map(str::to_owned);
        }
        let family = &mut producer.families[index];
        if let Some(value) = family.assembly.ingest(value, now) {
            family.update(index, value, now);
        }
        self.prune(now);
    }
    fn prune(&mut self, now: Instant) {
        for producer in self.streams.values_mut() {
            for family in &mut producer.families {
                family.assembly.expire(now);
            }
        }
        let mut stale: Vec<_> = self
            .streams
            .iter()
            .filter(|(_, p)| now.saturating_duration_since(p.seen) > STALE_AFTER)
            .map(|(key, p)| (key.clone(), p.seen))
            .collect();
        stale.sort_by_key(|(_, seen)| *seen);
        let remove = stale.len().saturating_sub(50);
        for (key, _) in stale.into_iter().take(remove) {
            self.streams.remove(&key);
            self.evictions += 1;
        }
        let mut bytes: usize = self
            .streams
            .values()
            .flat_map(|p| &p.families)
            .map(Family::retained_bytes)
            .sum();
        if bytes > RETENTION_BYTES {
            for row in self
                .streams
                .values_mut()
                .flat_map(|p| &mut p.families)
                .flat_map(|f| f.rows.values_mut())
            {
                bytes = bytes.saturating_sub(row.trend.len() * 1024);
                row.trend.clear();
            }
            for family in self.streams.values_mut().flat_map(|p| &mut p.families) {
                if bytes <= RETENTION_BYTES {
                    break;
                }
                let removed = family
                    .rows
                    .extract_if(.., |_, row| {
                        if bytes <= RETENTION_BYTES || !row.completed() {
                            return false;
                        }
                        bytes = bytes.saturating_sub(row.bytes);
                        true
                    })
                    .count() as u64;
                if removed != 0 {
                    let omitted = family.coverage["retention_omitted"].as_u64().unwrap_or(0);
                    family.coverage["retention_omitted"] = json!(omitted + removed);
                    self.evictions += removed;
                }
            }
        }
        while bytes > RETENTION_BYTES || self.streams.len() > 128 {
            let Some(key) = self
                .streams
                .iter()
                .min_by_key(|(_, p)| p.seen)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            if let Some(p) = self.streams.remove(&key) {
                bytes = bytes.saturating_sub(p.families.iter().map(Family::retained_bytes).sum());
                self.evictions += 1;
            }
        }
    }
    fn snapshot(&mut self, now: Instant) -> Value {
        self.prune(now);
        let mut result = json!({"retention_evictions":self.evictions,
            "traffic_semantics":"Estimated application payload, not exact QUIC wire accounting. No residual or fleet-wide mix is inferred."});
        result["producers"] = self
            .streams
            .iter()
            .map(|(key, p)| {
                let [wire, sessions, traffic] = &p.families;
                let mut producer =
                    json!({"stream":key,"node":p.node,"label":p.label,"life":p.life});
                producer["wire"] = wire.snapshot(now, false, None);
                producer["sessions"] = sessions.snapshot(now, false, None);
                producer["traffic"] = traffic.snapshot(now, false, None);
                producer
            })
            .collect();
        result
    }
}
impl Family {
    fn retained_bytes(&self) -> usize {
        4096 + self.assembly.retained_bytes()
            + self
                .rows
                .values()
                .map(|row| row.bytes + row.trend.len() * 1024)
                .sum::<usize>()
    }
    fn update(&mut self, index: usize, mut value: Value, now: Instant) {
        let (Some(seq), Some(mono)) = (
            value["sample_seq"].as_u64(),
            value["sample_mono_ns"].as_u64(),
        ) else {
            return;
        };
        if let Some(error) = value["error"]
            .as_str()
            .filter(|_| value["available"] == false)
        {
            self.drops = value["publication_drops"].as_u64().unwrap_or(self.drops);
            self.seq = Some(seq);
            self.error = Some(error.chars().take(256).collect());
            return;
        }
        let rows = if index == 2 {
            vec![
                json!({"id":"session-payload","stdin_bytes":value["stdin_bytes"],
                "stdout_bytes":value["stdout_bytes"],"stderr_bytes":value["stderr_bytes"],
                "estimated":value["estimated"],"accounting_scope":value["accounting_scope"],
                "unassigned_bytes":value["unassigned_bytes"]}),
            ]
        } else if let Value::Array(rows) = value["rows"].take() {
            rows
        } else {
            return;
        };
        let complete = value["coverage"]["complete"] == true;
        let mut next = if complete {
            BTreeMap::new()
        } else {
            std::mem::take(&mut self.rows)
        };
        let mut rejected = rows.len().saturating_sub(1024);
        let mut invalid_rows = 0;
        for incoming in rows.into_iter().take(1024) {
            let Some(id) = row_id(index, &incoming) else {
                invalid_rows += 1;
                continue;
            };
            let bytes = serde_json::to_vec(&incoming)
                .map(|v| v.len() * 16)
                .unwrap_or(usize::MAX);
            if bytes > 128 * 1024 {
                rejected += 1;
                continue;
            }
            let previous = if complete {
                self.rows.remove(&id)
            } else {
                next.remove(&id)
            };
            let rates = previous
                .as_ref()
                .map(|old| rates(index, &old.value, &incoming, old.mono, mono))
                .unwrap_or(Value::Null);
            let (mut trend, mut trend_mono) = previous
                .map(|old| (old.trend, old.trend_mono))
                .unwrap_or_default();
            if rates.is_null() {
                trend.clear();
                trend_mono = None;
            }
            if trend_mono.is_none_or(|last| mono.saturating_sub(last) >= 1_000_000_000) {
                if trend.len() == 60 {
                    trend.pop_front();
                }
                trend.push_back(json!({"sample_mono_ns":mono,"rates":rates,"path_rtt_ns":incoming["path_rtt_ns"],"echo_rtt_ns":incoming["echo"]["rtt_ns"]}));
                trend_mono = Some(mono);
            }
            next.insert(
                id,
                Row {
                    value: incoming,
                    mono,
                    seen: now,
                    rates,
                    trend,
                    trend_mono,
                    bytes,
                },
            );
        }
        let overflow = next.len().saturating_sub(1024) + rejected;
        while next.len() > 1024 {
            let key = next
                .iter()
                .min_by_key(|(_, r)| r.seen)
                .map(|(key, _)| key.clone())
                .unwrap();
            next.remove(&key);
        }
        self.rows = next;
        self.seq = Some(seq);
        self.seen = Some(now);
        self.coverage = json!({"complete":complete && invalid_rows == 0 && overflow == 0,
            "total":value["coverage"]["total"].as_u64(),"omitted":value["coverage"]["omitted"].as_u64(),
            "retention_omitted":overflow,"invalid_rows":invalid_rows});
        self.capabilities =
            if serde_json::to_vec(&value["capabilities"]).is_ok_and(|v| v.len() <= 2048) {
                value["capabilities"].take()
            } else {
                json!({"available":false,"error":"capability metadata exceeds budget"})
            };
        self.drops = value["publication_drops"].as_u64().unwrap_or(0);
        self.error = if invalid_rows > 0 {
            Some("snapshot contains invalid row identities".into())
        } else {
            (overflow > 0).then(|| "roster exceeds retention budget".into())
        };
    }
    fn snapshot(&self, now: Instant, detail: bool, row: Option<(&str, &Row)>) -> Value {
        let age = self.seen.map(|at| now.saturating_duration_since(at));
        let mut result = json!({"available":self.seen.is_some() && self.error.is_none(),"sample_seq":self.seq,
            "sample_age_ms":age.map(|v| v.as_millis() as u64),"stale":age.is_some_and(|v| v > STALE_AFTER),
            "incomplete":self.assembly.incomplete(),"coverage":self.coverage,"capabilities":self.capabilities,
            "publication_drops":self.drops,"error":self.error});
        result["rows"] = match row {
            Some((id, row)) => Value::Array(vec![row.snapshot(id, now, detail)]),
            None => self
                .rows
                .iter()
                .map(|(id, row)| row.snapshot(id, now, detail))
                .collect(),
        };
        result
    }
}
impl Row {
    fn completed(&self) -> bool {
        self.value["connected"] == false
            || matches!(
                self.value["state"].as_str(),
                Some("exited" | "cancelled" | "failed" | "completed")
            )
    }

    fn snapshot(&self, id: &str, now: Instant, detail: bool) -> Value {
        let age = now.saturating_duration_since(self.seen);
        let stale = age > STALE_AFTER;
        let mut result = json!({"id":id,"observation":self.value,"sample_age_ms":age.as_millis() as u64,"stale":stale,"rates":if stale { &Value::Null } else { &self.rates }});
        if detail {
            result["trend"] = json!(self.trend);
        }
        result
    }
}
fn row_id(index: usize, row: &Value) -> Option<String> {
    match index {
        0 => Some(format!(
            "{}:{}:{}",
            row["peer"].as_str()?,
            row["service_alpn"].as_str()?,
            row["generation"].as_u64()?
        )),
        1 => row["id"].as_u64().map(|id| id.to_string()),
        _ => row["id"].as_str().map(str::to_owned),
    }
}
fn rates(index: usize, old: &Value, new: &Value, before: u64, after: u64) -> Value {
    let Some(elapsed) = after.checked_sub(before).filter(|v| *v > 0) else {
        return Value::Null;
    };
    if old["accounting_scope"] != new["accounting_scope"]
        || (index == 0 && old["path_epoch"] != new["path_epoch"])
    {
        return Value::Null;
    }
    let fields: &[&str] = if index == 0 {
        &["rx_bytes", "tx_bytes", "sent_packets", "lost_packets"]
    } else {
        &["stdin_bytes", "stdout_bytes", "stderr_bytes"]
    };
    let mut result = json!({});
    let mut deltas = [None; 4];
    for (&field, delta) in fields.iter().zip(&mut deltas) {
        if let Some((before, after)) = old[field].as_u64().zip(new[field].as_u64()) {
            *delta = after.checked_sub(before);
            if delta.is_none() {
                return Value::Null;
            }
        }
        result[field] = json!(delta.map(|delta| delta as f64 * 1e9 / elapsed as f64));
    }
    if index == 0 {
        let [_, _, sent, lost] = deltas;
        result["loss_ratio"] = json!(
            sent.zip(lost)
                .filter(|(sent, lost)| *sent > 0 && lost <= sent)
                .map(|(sent, lost)| lost as f64 / sent as f64)
        );
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use telemetry::frame::{ChannelContent, ChannelId, Lifetime, NodeId, Position};

    fn ingest_json(view: &dyn DashboardView, life: u64, channel: &str, value: Value) {
        let stream = StreamId::new(NodeId::new("node"), Lifetime(life));
        let position = value["sample_seq"].as_u64().unwrap();
        let frame = Frame::new(
            ChannelId(1),
            Position(position),
            serde_json::to_vec(&value).unwrap(),
        );
        let event = FrameEvent {
            stream: dashboard::StreamEvent {
                node: "node".into(),
                life,
                origin: None,
                label: Some("thinkpad".into()),
            },
            channel: channel.into(),
            position,
            payload: frame.payload.clone(),
            content: ChannelContent::JsonRecord { schema: None },
        };
        view.ingest(&stream, &frame, &event);
    }
    fn sample(seq: u64, complete: bool, rows: Value) -> Value {
        json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":seq*1_000_000_000,"coverage":{"complete":complete},"rows":rows})
    }
    fn wire(generation: u64, bytes: u64) -> Value {
        json!({"peer":"peer","service_alpn":"shell","generation":generation,"path_epoch":1,"rx_bytes":bytes,"tx_bytes":bytes,"sent_packets":10,"lost_packets":0})
    }
    #[test]
    fn first_duplicate_reset_reconnect_and_lifetime_have_no_fabricated_rates() {
        let (view, _plugin, _script) = registration();
        let publish = |life, value| ingest_json(view.as_ref(), life, "switchboard.wire", value);
        let detail = || {
            view.detail_json("stream=node%231&family=wire&id=peer%3Ashell%3A1")
                .unwrap()
        };
        publish(1, sample(1, true, json!([wire(1, 10)])));
        assert_eq!(view.snapshot_json()["producers"][0]["label"], "thinkpad");
        assert_eq!(detail()["label"], "thinkpad");
        assert!(view.snapshot_json()["producers"][0]["wire"]["rows"][0]["rates"].is_null());
        assert!(detail()["rows"][0]["rates"].is_null());
        publish(1, sample(2, true, json!([wire(1, 20)])));
        assert_eq!(detail()["rows"][0]["rates"]["rx_bytes"], 10.0);
        assert_eq!(detail()["rows"][0]["trend"].as_array().unwrap().len(), 2);
        publish(1, sample(2, true, json!([])));
        assert_eq!(detail()["rows"][0]["observation"]["rx_bytes"], 20);
        publish(1, sample(3, true, json!([wire(1, 2)])));
        assert!(detail()["rows"][0]["rates"].is_null());
        publish(1, sample(4, true, json!([wire(2, 30)])));
        assert!(
            view.detail_json("stream=node%231&family=wire&id=peer%3Ashell%3A1")
                .is_none()
        );
        assert!(view.snapshot_json()["producers"][0]["wire"]["rows"][0]["rates"].is_null());
        publish(2, sample(1, true, json!([wire(1, 10)])));
        assert!(view.detail_json("stream=node%231&family=wire").is_none());
        publish(1, sample(5, true, json!([])));
        let snapshot = view.snapshot_json();
        assert_eq!(snapshot["producers"].as_array().unwrap().len(), 1);
        assert_eq!(snapshot["producers"][0]["stream"], "node#2");
        assert!(view.detail_json("stream=node%232&family=unknown").is_none());
        assert!(
            view.detail_json("stream=node%232&family=wire&id=missing")
                .is_none()
        );
    }
    #[test]
    fn partial_rosters_do_not_remove_entities_and_fresh_sessions_do_not_refresh_wire() {
        let now = Instant::now();
        let mut state = State::default();
        state.ingest(
            "node",
            None,
            1,
            0,
            sample(1, true, json!([wire(1, 10)])),
            now,
        );
        state.ingest("node", None, 1, 0, sample(2, false, json!([])), now);
        assert_eq!(state.streams["node#1"].families[0].rows.len(), 1);
        state.ingest(
            "node",
            None,
            1,
            1,
            sample(10, true, json!([])),
            now + Duration::from_secs(10),
        );
        let snapshot = state.snapshot(now + Duration::from_secs(10));
        assert_eq!(snapshot["producers"][0]["wire"]["stale"], true);
        assert_eq!(snapshot["producers"][0]["sessions"]["stale"], false);
        state.ingest(
            "node",
            None,
            1,
            0,
            sample(3, true, json!([])),
            now + Duration::from_secs(10),
        );
        assert!(state.streams["node#1"].families[0].rows.is_empty());
    }
    #[test]
    fn migration_and_missing_counters_do_not_invent_loss_or_rates() {
        let old = wire(1, 10);
        let mut new = wire(1, 20);
        new["path_epoch"] = json!(2);
        assert!(rates(0, &old, &new, 1, 2).is_null());
        new["path_epoch"] = json!(1);
        new["sent_packets"] = Value::Null;
        assert!(rates(0, &old, &new, 1, 2)["loss_ratio"].is_null());
        assert!(rates(0, &old, &new, 2, 2).is_null());
    }
    #[test]
    fn chunk_rosters_replace_only_on_completion_and_trends_remain_bounded() {
        let now = Instant::now();
        let mut state = State::default();
        for seq in 1..70 {
            state.ingest(
                "node",
                None,
                1,
                0,
                sample(seq, true, json!([wire(1, seq)])),
                now,
            );
        }
        assert_eq!(
            state.streams["node#1"].families[0]
                .rows
                .values()
                .next()
                .unwrap()
                .trend
                .len(),
            60
        );
        let encoded = serde_json::to_string(&sample(70, true, json!([]))).unwrap();
        let split = encoded.len() / 2;
        let chunk = |index, data: &str| json!({"schema_version":1,"sample_seq":70,"sample_mono_ns":70_000_000_000u64,"snapshot_id":70,"chunk_index":index,"chunk_count":2,"chunk_data":data});
        state.ingest("node", None, 1, 0, chunk(0, &encoded[..split]), now);
        assert_eq!(state.streams["node#1"].families[0].rows.len(), 1);
        assert!(state.streams["node#1"].families[0].assembly.incomplete());
        state.ingest("node", None, 1, 0, chunk(1, &encoded[split..]), now);
        assert!(state.streams["node#1"].families[0].rows.is_empty());
        assert!(!state.streams["node#1"].families[0].assembly.incomplete());
    }
    #[test]
    fn retention_is_bounded_and_session_rates_keep_input_output_direction() {
        let now = Instant::now();
        let mut state = State::default();
        for i in 0..256 {
            state.ingest(
                &format!("node-{i}"),
                None,
                1,
                0,
                sample(1, true, json!([wire(1, 1)])),
                now,
            );
        }
        assert!(state.streams.len() <= 128);
        assert!(
            state
                .streams
                .values()
                .flat_map(|p| &p.families)
                .map(Family::retained_bytes)
                .sum::<usize>()
                <= RETENTION_BYTES
        );
        assert!(state.evictions > 0);
        let before = json!({"stdin_bytes":10,"stdout_bytes":20,"stderr_bytes":30,"last_response_latency_ns":null});
        let after = json!({"stdin_bytes":20,"stdout_bytes":40,"stderr_bytes":60,"last_response_latency_ns":null});
        let result = rates(1, &before, &after, 1_000_000_000, 2_000_000_000);
        assert_eq!(result["stdin_bytes"], 10.0);
        assert_eq!(result["stdout_bytes"], 20.0);
        assert_eq!(result["stderr_bytes"], 30.0);
        assert!(after["last_response_latency_ns"].is_null());
    }
    #[test]
    fn traffic_singleton_preserves_scope_and_has_no_synthetic_residual() {
        let now = Instant::now();
        let mut family = Family::default();
        let sample = |seq, input| {
            json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":seq*1_000_000_000u64,
            "coverage":{"complete":true},"capabilities":{"fleet_mix":false},"estimated":true,
            "stdin_bytes":input,"stdout_bytes":20,"stderr_bytes":0,"unassigned_bytes":null,
            "accounting_scope":"operator session payload"})
        };
        family.update(2, sample(1, 10), now);
        family.update(2, sample(2, 20), now);
        let row = &family.rows["session-payload"];
        assert_eq!(row.rates["stdin_bytes"], 10.0);
        assert_eq!(row.value["accounting_scope"], "operator session payload");
        assert!(row.value["unassigned_bytes"].is_null());
    }
    #[test]
    fn numeric_session_ids_flow_through_real_view_and_invalid_ids_are_not_budget_loss() {
        let (view, _plugin, _script) = registration();
        let session = |bytes| {
            json!({"id":u64::MAX,"target":"member","mode":"exec","state":"running",
            "perspective":"operator","stdin_bytes":0,"stdout_bytes":bytes,"stderr_bytes":0})
        };
        ingest_json(
            view.as_ref(),
            1,
            "switchboard.sessions",
            sample(1, true, json!([session(10)])),
        );
        ingest_json(
            view.as_ref(),
            1,
            "switchboard.sessions",
            sample(2, true, json!([session(40)])),
        );
        let detail = view
            .detail_json("stream=node%231&family=sessions&id=18446744073709551615")
            .unwrap();
        assert_eq!(detail["available"], true);
        assert_eq!(detail["coverage"]["retention_omitted"], 0);
        assert_eq!(detail["rows"][0]["id"], "18446744073709551615");
        assert_eq!(detail["rows"][0]["observation"]["id"], json!(u64::MAX));
        assert_eq!(detail["rows"][0]["rates"]["stdout_bytes"], 30.0);
        ingest_json(
            view.as_ref(),
            1,
            "switchboard.sessions",
            sample(3, true, json!([{"id":{"bad":1}}])),
        );
        let detail = view.detail_json("stream=node%231&family=sessions").unwrap();
        assert_eq!(detail["coverage"]["retention_omitted"], 0);
        assert_eq!(detail["coverage"]["invalid_rows"], 1);
        assert_eq!(detail["coverage"]["complete"], false);
        assert_eq!(detail["error"], "snapshot contains invalid row identities");
    }
    #[test]
    fn labels_follow_stream_metadata_without_reviving_old_lifetimes() {
        let now = Instant::now();
        let mut state = State::default();
        state.ingest(
            "node",
            Some("thinkpad"),
            1,
            0,
            sample(1, true, json!([])),
            now,
        );
        state.ingest(
            "node",
            Some("laptop"),
            1,
            0,
            sample(2, true, json!([])),
            now,
        );
        assert_eq!(state.snapshot(now)["producers"][0]["label"], "laptop");
        state.ingest(
            "node",
            Some("new-life"),
            2,
            0,
            sample(1, true, json!([])),
            now,
        );
        state.ingest(
            "node",
            Some("old-life"),
            1,
            0,
            sample(3, true, json!([])),
            now,
        );
        assert_eq!(state.snapshot(now)["producers"][0]["label"], "new-life");
    }
}
