//! Real-listener/browser smoke for the dashboard's rendered control plane.
//!
//! Prints `READY <url>` after the actual HTTP listener binds, publishes one
//! catalog-qualified actor frame and one process-output frame, then stays alive
//! until Ctrl-C requests shutdown. Browser evidence is captured externally against the
//! printed URL; this example does not fake DOM state.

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
            stream,
            channel: "proc.running.stdout".to_owned(),
            position: 2,
            payload: b"hello from the browser smoke\n".to_vec(),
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

        // Leave the real listener up for external browser evidence; Ctrl-C is
        // the explicit external ownership boundary for this smoke process.
        let _ = tokio::signal::ctrl_c().await;
        handle.shutdown();
    };
    tokio::join!(server, scenario);
}
