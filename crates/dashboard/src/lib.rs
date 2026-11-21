#[cfg(feature = "demo-control")]
pub mod control;
mod control_plane;
#[cfg(feature = "demo-control")]
mod demo_control;
#[cfg(test)]
mod fuzz_ir;
mod hardware_view;
mod live_explorer;
pub mod record_assembly;
mod remote_telemetry;
mod runtime_pressure;
mod server;
mod store;
pub mod swactor;
pub mod view;

pub use control_plane::ControlPlaneView;
pub use remote_telemetry::RemoteTelemetry;

use std::sync::Arc;
use std::{io, net::SocketAddr};

use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};
use telemetry::frame::{ChannelContent, ChannelId, Frame, Lifetime, NodeId, Position, StreamId};
use tokio::sync::{broadcast, watch};

use crate::store::DashboardStore;
use crate::view::{DashboardView, ViewRegistry};

/// An application-owned page rendered inside the dashboard shell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginPage {
    pub id: &'static str,
    pub title: &'static str,
    pub path: &'static str,
    pub html: &'static str,
}

impl PluginPage {
    pub const fn new(
        id: &'static str,
        title: &'static str,
        path: &'static str,
        html: &'static str,
    ) -> Self {
        Self {
            id,
            title,
            path,
            html,
        }
    }
}

/// Application routes and their dashboard-visible pages.
pub struct DashboardPlugin {
    pub pages: Vec<PluginPage>,
    pub routes: axum::Router,
}

impl DashboardPlugin {
    pub fn new(routes: axum::Router) -> Self {
        Self {
            pages: Vec::new(),
            routes,
        }
    }

    pub fn with_page(mut self, page: PluginPage) -> Self {
        self.pages.push(page);
        self
    }
}

/// Configuration for the telemetry dashboard server.
#[derive(Debug, Clone)]
pub struct DashboardConfig {
    /// Interface to listen on; defaults to IPv4 loopback.
    pub bind: std::net::IpAddr,
    pub port: u16,
    /// Number of raw frame events retained by the SSE channel for slow clients.
    pub frame_buffer: usize,
    /// Number of recent raw frames retained for `/api/frames`.
    pub raw_frame_history: usize,
    /// Embedding-owned scripts appended to dashboard pages. The dashboard does
    /// not define their behavior or gain mutation capabilities from them.
    pub page_script_urls: Vec<String>,
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            bind: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 9090,
            frame_buffer: 1024,
            raw_frame_history: 1024,
            page_script_urls: Vec::new(),
        }
    }
}

/// Shape emitted for each incoming telemetry frame.
#[derive(Debug, Clone)]
pub struct FrameEvent {
    pub stream: StreamEvent,
    pub channel: String,
    pub position: u64,
    pub payload: Vec<u8>,
    pub content: ChannelContent,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamEvent {
    pub node: String,
    pub life: u64,
    /// Stream-descriptor metadata when the publisher knows it (catalog
    /// truth). `None` on raw ingest paths that never saw a descriptor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

impl StreamEvent {
    fn new(stream: &StreamId) -> Self {
        Self {
            node: stream.node.as_str().to_string(),
            life: stream.life.0,
            origin: None,
            label: None,
        }
    }
}

impl FrameEvent {
    pub fn new(stream: &StreamId, frame: &Frame) -> Self {
        Self::new_with_content(stream, frame, ChannelContent::Bytes)
    }

    pub fn new_with_content(stream: &StreamId, frame: &Frame, content: ChannelContent) -> Self {
        Self {
            stream: StreamEvent::new(stream),
            channel: frame.channel.to_string(),
            position: frame.position.0,
            payload: frame.payload.clone(),
            content,
        }
    }

    pub fn decoded_payload(&self) -> Option<serde_json::Value> {
        match &self.content {
            ChannelContent::JsonRecord { .. } => serde_json::from_slice(&self.payload).ok(),
            ChannelContent::MessagePackRecord { .. } => {
                telemetry::decode_record_value(&self.payload).ok()
            }
            ChannelContent::Bytes | ChannelContent::TextStream => None,
        }
    }

    pub(crate) fn to_telemetry_parts(&self) -> Option<(StreamId, Frame)> {
        let stream = StreamId::new(NodeId::new(&self.stream.node), Lifetime(self.stream.life));
        let channel = self
            .channel
            .parse::<u32>()
            .map(ChannelId)
            .unwrap_or(ChannelId(0));
        let frame = Frame::new(channel, Position(self.position), self.payload.clone());
        Some((stream, frame))
    }
}

impl Serialize for FrameEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut frame = serializer.serialize_struct("FrameEvent", 6)?;
        frame.serialize_field("stream", &self.stream)?;
        frame.serialize_field("channel", &self.channel)?;
        frame.serialize_field("position", &self.position)?;
        frame.serialize_field("payload", &self.payload)?;
        frame.serialize_field("content", &self.content)?;
        frame.serialize_field("decoded_payload", &self.decoded_payload())?;
        frame.end()
    }
}

/// Handle to the read-only dashboard server.
///
/// The handle's data path publishes observed telemetry frames to HTTP clients
/// and registered views. It does not send signals back to producers or mutate
/// runtime state.
#[derive(Clone)]
pub struct DashboardHandle {
    address: SocketAddr,
    frames: broadcast::Sender<FrameEvent>,
    store: Arc<DashboardStore>,
    views: Arc<ViewRegistry>,
    page_script_urls: Arc<Vec<String>>,
    shutdown_requested: watch::Sender<bool>,
    ready: watch::Sender<Option<Result<SocketAddr, Arc<io::Error>>>>,
}

impl DashboardHandle {
    /// Create the telemetry dashboard state.
    ///
    /// The HTTP server future is obtained from [`DashboardHandle::http_server`]
    /// and scheduled by the owning swactor engine.
    pub fn new(config: DashboardConfig) -> Self {
        let views = Arc::new(ViewRegistry::new());
        views.register(Arc::new(live_explorer::LiveTelemetryExplorer::default()));
        views.register(Arc::new(ControlPlaneView::default()));
        #[cfg(feature = "demo-control")]
        views.register(Arc::new(demo_control::DemoControlView::default()));
        let store = Arc::new(DashboardStore::new(
            config.raw_frame_history,
            Arc::clone(&views),
        ));
        let (frames, _) = broadcast::channel(config.frame_buffer.max(1));
        Self {
            address: SocketAddr::new(config.bind, config.port),
            frames,
            store,
            page_script_urls: Arc::new(config.page_script_urls),
            views,
            shutdown_requested: watch::channel(false).0,
            ready: watch::channel(None).0,
        }
    }

    /// Register a read-only view. External crates can keep their interpretation
    /// code beside their component and plug it into this registry.
    pub fn register_view(&self, view: Arc<dyn DashboardView>) {
        self.views.register(view);
    }

    /// Publish one incoming telemetry frame to raw clients and all matching views.
    pub fn ingest(&self, stream: &StreamId, frame: &Frame) {
        let event = self.store.ingest(stream, frame);
        let _ = self.frames.send(event);
    }

    /// Publish an already-serialized frame event to raw clients and views.
    pub fn publish(&self, event: FrameEvent) {
        self.store.publish(event.clone());
        let _ = self.frames.send(event);
    }

    /// Stop the HTTP server.
    pub fn shutdown(&self) {
        self.shutdown_requested.send_replace(true);
    }

    /// Wait for the engine-hosted server to bind, returning its actual address.
    ///
    /// Port zero is supported. Bind failures are reported to observers, and
    /// callers that subscribe after startup still receive the recorded result.
    pub async fn wait_until_ready(&self) -> io::Result<SocketAddr> {
        let mut ready = self.ready.subscribe();
        let state = ready
            .wait_for(Option::is_some)
            .await
            .expect("dashboard handle retains the readiness sender");
        match state.as_ref().expect("dashboard startup result") {
            Ok(address) => Ok(*address),
            Err(error) => Err(io::Error::new(error.kind(), error.to_string())),
        }
    }

    /// Build the HTTP server future for an embedding runtime to poll directly.
    pub fn http_server(&self) -> impl Future<Output = ()> + Send + 'static {
        let state = server::AppState {
            frames: self.frames.clone(),
            store: Arc::clone(&self.store),
            views: Arc::clone(&self.views),
            plugin_pages: Arc::new(Vec::new()),
            page_script_urls: Arc::clone(&self.page_script_urls),
            shutdown_requested: self.shutdown_requested.clone(),
            ready: self.ready.clone(),
        };
        let address = self.address;
        async move {
            server::run_server(state, address).await;
        }
    }

    /// Build the dashboard server with application-owned routes on the same
    /// origin. The dashboard router remains read-only; mutation handlers stay
    /// in the embedding application.
    pub fn http_server_with_routes(
        &self,
        routes: axum::Router,
    ) -> impl Future<Output = ()> + Send + 'static {
        let state = server::AppState {
            frames: self.frames.clone(),
            store: Arc::clone(&self.store),
            views: Arc::clone(&self.views),
            plugin_pages: Arc::new(Vec::new()),
            page_script_urls: Arc::clone(&self.page_script_urls),
            shutdown_requested: self.shutdown_requested.clone(),
            ready: self.ready.clone(),
        };
        let address = self.address;
        async move {
            server::run_server_with_routes(state, address, routes).await;
        }
    }

    /// Build the dashboard with application plugins. Plugin pages are served
    /// by the dashboard and automatically participate in shared navigation.
    pub fn http_server_with_plugins(
        &self,
        plugins: Vec<DashboardPlugin>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let mut routes = axum::Router::new();
        let mut plugin_pages = Vec::new();
        for plugin in plugins {
            routes = routes.merge(plugin.routes);
            plugin_pages.extend(plugin.pages);
        }
        let state = server::AppState {
            frames: self.frames.clone(),
            store: Arc::clone(&self.store),
            views: Arc::clone(&self.views),
            plugin_pages: Arc::new(plugin_pages),
            page_script_urls: Arc::clone(&self.page_script_urls),
            shutdown_requested: self.shutdown_requested.clone(),
            ready: self.ready.clone(),
        };
        let address = self.address;
        async move {
            server::run_server_with_routes(state, address, routes).await;
        }
    }
    /// Schedule the dashboard HTTP server through an explicitly supplied task capability.
    pub fn spawn(&self, tasks: &swactor_engine::TaskSpawner) {
        tasks
            .with_label(swactor_engine::TaskKind::Dashboard)
            .spawn(self.http_server());
    }

    /// Schedule the dashboard HTTP server through an explicitly supplied task capability.
    pub fn spawn_with_plugins(
        &self,
        tasks: &swactor_engine::TaskSpawner,
        plugins: Vec<DashboardPlugin>,
    ) {
        tasks
            .with_label(swactor_engine::TaskKind::Dashboard)
            .spawn(self.http_server_with_plugins(plugins));
    }
}

/// Create the telemetry dashboard state.
///
/// The HTTP server future is obtained from [`DashboardHandle::http_server`] and
/// scheduled by the owning swactor engine.
pub fn start_dashboard(config: DashboardConfig) -> DashboardHandle {
    DashboardHandle::new(config)
}
