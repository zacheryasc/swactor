//! Real-listener/browser smoke for the dashboard's rendered control plane.
//!
//! Prints `READY <url>` after the actual HTTP listener binds, publishes actor,
//! output and changing task-pressure frames, then stays alive until Ctrl-C.
//! `fleet_reading_regression.js` exercises the live rendered page externally;
//! this example does not fake DOM state.

use dashboard::{DashboardConfig, DashboardHandle, FrameEvent, StreamEvent};
use telemetry::frame::{ChannelContent, ChannelId, Frame, Lifetime, NodeId, Position, StreamId};

#[tokio::main]
async fn main() {
    let handle = DashboardHandle::new(DashboardConfig {
        port: 0,
        ..DashboardConfig::default()
    });
    let server = handle.http_server();
    let scenario = async {
        let address = handle
            .wait_until_ready()
            .await
            .expect("dashboard listener binds");
        println!("READY http://{address}/");
        println!("READY http://{address}/view/fleet");

        let stream = StreamEvent {
            node: "browser-node".to_owned(),
            life: 7,
            origin: Some("orchestrator".to_owned()),
            label: Some("browser-smoke".to_owned()),
        };
        handle.publish(FrameEvent {
        stream: stream.clone(),
        channel: "runtime.actors".to_owned(),
        position: 1,
        payload: br#"{"worker_id":0,"actors":[{"address":"actor-01","actor_type":"BrowserProbe","messages_processed":3,"last_msg_type":"Ping"}]}"#.to_vec(),
        content: ChannelContent::JsonRecord { schema: Some("runtime.actors".to_owned()) },
    });
        handle.publish(FrameEvent {
            stream: stream.clone(),
            channel: "proc.running.stdout".to_owned(),
            position: 2,
            payload: b"hello from the browser smoke\n".to_vec(),
            content: ChannelContent::TextStream,
        });
        // A second life makes eager, unselected-node requests observable in
        // the browser's network trace. It ages into the stale pool naturally.
        handle.publish(FrameEvent {
            stream: StreamEvent {
                node: "other-node".into(),
                life: 8,
                origin: None,
                label: Some("unselected fixture".into()),
            },
            channel: "proc.running.stdout".into(),
            position: 1,
            payload: b"this output belongs to the other node\n".to_vec(),
            content: ChannelContent::TextStream,
        });
        // Keep the catalog identity types exercised even though published events
        // carry the dashboard's already-decoded stream view.
        let _ = (
            StreamId::new(NodeId::new("browser-node"), Lifetime(7)),
            ChannelId(1),
            Position(1),
            Frame::new(ChannelId(1), Position(1), vec![]),
        );

        // Keep real samples changing while the browser reads an open dossier.
        let started = std::time::Instant::now();
        let mut ticks = tokio::time::interval(std::time::Duration::from_secs(1));
        let shutdown = tokio::signal::ctrl_c();
        tokio::pin!(shutdown);
        let mut seq = 0u64;
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                _ = ticks.tick() => {
                    seq += 1;
                    let active = seq % 3;
                    let payload = serde_json::json!({
                        "schema_version": 1,
                        "sample_seq": seq,
                        "sample_mono_ns": started.elapsed().as_nanos() as u64,
                        "metrics_level": "detailed",
                        "timing_epoch": 1,
                        "snapshot_consistent": true,
                        "publication_drops": 0,
                        "tasks": (["node", "client", "shell-session", "telemetry", "dashboard", "transport", "other"]
                            .map(|kind| serde_json::json!({
                                "kind": kind, "active": active, "peak_active": 2,
                                "started": seq * 3, "completed": seq * 3 - active,
                                "cancelled": 0, "polls": seq * 20,
                                "wait_ns": seq * 1000, "run_ns": seq * 2000,
                                "pending_ns": seq * 3000, "lifetime_ns": seq * 6000,
                                "wait_histogram": [seq, 0, 0], "run_histogram": [0, seq, 0],
                                "pending_histogram": [0, 0, seq], "lifetime_histogram": [seq, seq, 0]
                            }))),
                        "blocking": {"active": active, "submitted": seq, "started": seq, "completed": seq - 1, "panicked": 0, "discarded": 0},
                        "timer": {"armed": seq, "fired": seq - 1, "cancelled": 0, "late_ns": seq * 100, "max_late_ns": 100},
                        "core": [{"worker": 0, "polls": seq * 20, "busy_polls": seq * 10, "idle_polls": seq * 10, "parks": seq, "park_ns": seq * 1000, "park_histogram": [seq, 0, 0]}]
                    });
                    handle.publish(FrameEvent {
                        stream: stream.clone(),
                        channel: "runtime.pressure".to_owned(),
                        position: seq + 2,
                        payload: serde_json::to_vec(&payload).expect("serializable pressure sample"),
                        content: ChannelContent::JsonRecord { schema: Some("runtime.pressure".to_owned()) },
                    });
                }
            }
        }
        handle.shutdown();
    };
    tokio::join!(server, scenario);
}
