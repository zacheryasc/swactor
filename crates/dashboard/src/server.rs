use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::stream::FuturesUnordered;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

use crate::store::DashboardStore;
use crate::view::ViewRegistry;
use crate::{FrameBroadcast, PluginPage, SamplingDemand};

const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_LEASE: Duration = Duration::from_secs(3);
// Count a socket before it starts parsing headers and until HTTP finishes.
const HTTP_CONNECTION_LIMIT: usize = 128;

#[derive(Clone)]
pub(crate) struct AppState {
    pub frames: Arc<FrameBroadcast>,
    pub store: Arc<DashboardStore>,
    pub views: Arc<ViewRegistry>,
    pub plugin_pages: Arc<Vec<PluginPage>>,
    pub page_script_urls: Arc<Vec<String>>,
    pub sampling_demand: SamplingDemand,
    pub snapshot_deadline: watch::Sender<Option<Instant>>,
    pub shutdown_requested: tokio::sync::watch::Sender<bool>,
    pub ready:
        tokio::sync::watch::Sender<Option<Result<std::net::SocketAddr, Arc<std::io::Error>>>>,
}

async fn bind_listener(address: SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(address).await
}

pub(crate) async fn run_server(state: AppState, address: SocketAddr) {
    run_server_with_routes(state, address, Router::new()).await;
}

pub(crate) async fn run_server_with_routes(state: AppState, address: SocketAddr, extra: Router) {
    run_with_connection_limit(state, address, extra, HTTP_CONNECTION_LIMIT).await;
}

async fn run_with_connection_limit(
    state: AppState,
    address: SocketAddr,
    extra: Router,
    connection_limit: usize,
) {
    let startup = async {
        let listener = bind_listener(address).await?;
        let address = listener.local_addr()?;
        Ok::<_, std::io::Error>((listener, address))
    }
    .await;
    let (mut listener, address) = match startup {
        Ok(bound) => bound,
        Err(error) => {
            let error = Arc::new(error);
            state.ready.send_replace(Some(Err(Arc::clone(&error))));
            panic!("failed to bind HTTP server: {error}");
        }
    };
    state.ready.send_replace(Some(Ok(address)));
    let shutdown_requested = state.shutdown_requested.clone();
    let mut shutdown = shutdown_requested.subscribe();
    let leases = expire_snapshot_lease(
        state.snapshot_deadline.subscribe(),
        state.sampling_demand.clone(),
    );
    tokio::pin!(leases);
    let service = TowerToHyperService::new(router(state).merge(extra));
    let mut http = http1::Builder::new();
    // Hyper disarms this timer after parsing headers. Body reads, handlers
    // and accepted response streams are outside this deadline.
    http.timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);

    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|requested| *requested) => break,
            _ = &mut leases => unreachable!("service retains the lease sender"),
            Some(_) = connections.next() => {},
            (stream, _) = axum::serve::Listener::accept(&mut listener) => {
                if connections.len() >= connection_limit {
                    // Refuse the socket without parsing it or allocating a connection future.
                    continue;
                }
                let connection = http.serve_connection(TokioIo::new(stream), service.clone()).with_upgrades();
                let mut shutdown = shutdown_requested.subscribe();
                connections.push(async move {
                    tokio::pin!(connection);
                    tokio::select! {
                        biased;
                        _ = async { let _ = shutdown.wait_for(|requested| *requested).await; } => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                        _ = &mut connection => {}
                    }
                });
            }
        }
    }
    drop(listener);
    while connections.next().await.is_some() {}
}

pub(crate) fn router(state: AppState) -> Router {
    let mut router = Router::new()
        .route("/", get(root_page))
        .route("/events", get(frame_stream))
        .route("/api/watch", get(watch_page))
        .route("/api/frames", get(recent_frames))
        .route("/api/views", get(views_json))
        .route("/api/view/{*path}", get(view_snapshot))
        .route("/view/{*path}", get(view_page));
    for page in state.plugin_pages.iter().cloned() {
        router = router.route(
            page.path,
            get(move |State(state): State<AppState>| {
                let page = page.clone();
                async move { Html(inject_nav(page.html, page.id, &state)) }
            }),
        );
    }
    #[cfg(feature = "demo-control")]
    let router = router
        .route("/control/kill", axum::routing::post(control_kill))
        .route("/control/provision", axum::routing::post(control_provision))
        .route("/control/remove", axum::routing::post(control_remove))
        .route("/control/edge", axum::routing::post(control_edge));
    router.with_state(state)
}

#[cfg(feature = "demo-control")]
async fn control_kill(Json(command): Json<crate::control::ControlCommand>) -> impl IntoResponse {
    match command {
        crate::control::ControlCommand::Kill { .. } => {
            if crate::control::dispatch(command) {
                StatusCode::ACCEPTED
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

#[cfg(feature = "demo-control")]
async fn control_provision(
    Json(command): Json<crate::control::ControlCommand>,
) -> impl IntoResponse {
    match command {
        crate::control::ControlCommand::Provision { .. } => {
            if crate::control::dispatch(command) {
                StatusCode::ACCEPTED
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

#[cfg(feature = "demo-control")]
async fn control_remove(Json(command): Json<crate::control::ControlCommand>) -> impl IntoResponse {
    match command {
        crate::control::ControlCommand::Remove { .. } => {
            if crate::control::dispatch(command) {
                StatusCode::ACCEPTED
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

#[cfg(feature = "demo-control")]
async fn control_edge(Json(command): Json<crate::control::ControlCommand>) -> impl IntoResponse {
    match command {
        crate::control::ControlCommand::EstablishEdge { .. } => {
            if crate::control::dispatch(command) {
                StatusCode::ACCEPTED
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

async fn root_page(State(state): State<AppState>) -> Response {
    // Home is the fleet control-plane view.
    match state.views.html("fleet") {
        Some(html) => Html(inject_nav(html, "fleet", &state)).into_response(),
        None => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "fleet control-plane view missing",
        )
            .into_response(),
    }
}

/// Placeholder marker pages include to receive the shared navbar.
const NAV_PLACEHOLDER: &str = "<!--swactor:nav-->";

/// Build the unified top navbar from the view registry (registration order,
/// active by served path). Fleet links to `/` — it is the home page.
fn inject_nav(html: &str, active_path: &str, state: &AppState) -> String {
    let mut links = Vec::new();
    for view in state.views.descriptors() {
        if !view.show_in_nav {
            continue;
        }
        let href = if view.path == "fleet" {
            "/".to_owned()
        } else {
            view.page.clone()
        };
        let active = view.path == active_path;
        links.push(format!(
            r#"<a href="{}"{}>{}</a>"#,
            escape_html(&href),
            if active {
                r#" aria-current="page" data-active="true""#
            } else {
                ""
            },
            escape_html(view.title),
        ));
    }
    for page in state.plugin_pages.iter() {
        links.push(format!(
            r#"<a href="{}"{}>{}</a>"#,
            escape_html(page.path),
            if page.id == active_path {
                r#" aria-current="page" data-active="true""#
            } else {
                ""
            },
            escape_html(page.title),
        ));
    }
    let nav = format!(
        concat!(
            "<script>{}</script>",
            r#"<script>try{{var t=localStorage.getItem('swactor-theme');document.documentElement.dataset.theme=t||(matchMedia('(prefers-color-scheme: light)').matches?'light':'dark')}}catch(e){{}}</script>"#,
            r#"<style>"#,
            r#".sw-nav{{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin:0 0 16px;padding:8px;"#,
            r#"background:#001220;border:1px solid #14406a;border-radius:2px;}}"#,
            r#".sw-nav a{{padding:6px 10px;color:#c7d3de;border:1px solid transparent;border-bottom:2px solid transparent;"#,
            r#"border-radius:2px;text-decoration:none;font:600 13px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;"#,
            r#"transition:color .12s,background .12s,border-color .12s;}}"#,
            r#".sw-nav a:hover{{color:#ffffff;background:#001c38;}}"#,
            r#".sw-nav a:focus-visible{{outline:2px solid #5cd5ff;outline-offset:2px;}}"#,
            r#".sw-nav a[data-active="true"]{{color:#ff9900;border-bottom-color:#ff9900;}}"#,
            r#".sw-nav .sw-theme{{margin-left:auto;cursor:pointer;background:transparent;border:1px solid #14406a;"#,
            r#"color:#c7d3de;border-radius:2px;font:600 13px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;padding:6px 10px;}}"#,
            r#".sw-nav .sw-theme:hover{{color:#ffffff;background:#001c38;border-color:#5cd5ff;}}"#,
            r#":root[data-theme="light"] .sw-nav{{background:#ffffff;border-color:#dcdce0;}}"#,
            r#":root[data-theme="light"] .sw-nav a{{color:#696c77;}}"#,
            r#":root[data-theme="light"] .sw-nav a:hover{{color:#383a42;background:#f0f0f0;}}"#,
            r#":root[data-theme="light"] .sw-nav a[data-active="true"]{{color:#986801;border-bottom-color:#986801;}}"#,
            r#":root[data-theme="light"] .sw-nav .sw-theme{{border-color:#dcdce0;color:#696c77;}}"#,
            r#":root[data-theme="light"] .sw-nav .sw-theme:hover{{color:#383a42;background:#f0f0f0;border-color:#0184bc;}}"#,
            r#"</style>"#,
            r#"<nav class="sw-nav" aria-label="Dashboard views">{}"#,
            r#"<button class="sw-theme" aria-label="Toggle light or dark theme" title="Toggle light or dark theme""#,
            r#" onclick="var d=document.documentElement;d.dataset.theme=d.dataset.theme==='light'?'dark':'light';try{{localStorage.setItem('swactor-theme',d.dataset.theme)}}catch(e){{}}">◐</button></nav>"#,
        ),
        include_str!("visible_page.js"),
        links.join("")
    );
    let rendered = if html.contains(NAV_PLACEHOLDER) {
        html.replace(NAV_PLACEHOLDER, &nav)
    } else {
        let at = html.find("</head>").unwrap_or(html.len());
        let (before, after) = html.split_at(at);
        [
            before,
            "<script>",
            include_str!("visible_page.js"),
            "</script>",
            after,
        ]
        .concat()
    };
    if state.page_script_urls.is_empty() {
        return rendered;
    }
    let scripts = state
        .page_script_urls
        .iter()
        .map(|url| format!(r#"<script src="{}"></script>"#, escape_html(url)))
        .collect::<String>();
    rendered.replacen("</body>", &format!("{scripts}</body>"), 1)
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

// One renewable lease per server, not one task or timer per request. A renewal
// can only extend the deadline, so it need not interrupt an existing sleep.
async fn expire_snapshot_lease(
    mut deadlines: watch::Receiver<Option<Instant>>,
    demand: SamplingDemand,
) {
    let mut watcher = None;
    loop {
        let deadline = *deadlines.borrow_and_update();
        if let Some(deadline) = deadline.filter(|until| *until > Instant::now()) {
            watcher.get_or_insert_with(|| demand.acquire());
            tokio::time::sleep_until(deadline).await;
        } else {
            drop(watcher.take());
            if deadlines.changed().await.is_err() {
                return;
            }
        }
    }
}

impl AppState {
    fn renew_snapshot_lease(&self) {
        self.snapshot_deadline
            .send_replace(Some(Instant::now() + SNAPSHOT_LEASE));
    }
}

async fn recent_frames(
    State(state): State<AppState>,
    request: axum::extract::Request,
) -> Json<crate::store::RecentFrames> {
    if !request.headers().contains_key("x-dashboard-watched") {
        state.renew_snapshot_lease();
    }
    Json(state.store.recent_frames())
}

async fn views_json(State(state): State<AppState>) -> Json<serde_json::Value> {
    let pages = state
        .plugin_pages
        .iter()
        .map(|page| {
            serde_json::json!({
                "id": page.id,
                "title": page.title,
                "path": page.path,
            })
        })
        .collect::<Vec<_>>();
    Json(serde_json::json!({
        "views": state.views.descriptors(),
        "plugin_pages": pages,
    }))
}

async fn view_snapshot(
    Path(path): Path<String>,
    RawQuery(query): RawQuery,
    State(state): State<AppState>,
    request: axum::extract::Request,
) -> Response {
    // `/api/view/<path>/detail?<query>` serves bounded per-entity detail.
    if let Some(base) = path.strip_suffix("/detail") {
        let query = query.unwrap_or_default();
        return match state.views.detail(base, &query) {
            Some(snapshot) => {
                let hardware_detail = base != "fleet"
                    || !query
                        .split('&')
                        .any(|p| p.starts_with("actor=") || p.starts_with("task="));
                if hardware_detail
                    && !request.headers().contains_key("x-dashboard-watched")
                    && state.views.observes_hardware(base)
                {
                    state.renew_snapshot_lease();
                }
                Json(snapshot).into_response()
            }
            None => (StatusCode::NOT_FOUND, "unknown dashboard detail").into_response(),
        };
    }
    match state
        .views
        .snapshot(&path, query.as_deref().unwrap_or_default())
    {
        Some(snapshot) => {
            if !request.headers().contains_key("x-dashboard-watched")
                && state.views.observes_hardware(&path)
            {
                state.renew_snapshot_lease();
            }
            Json(snapshot).into_response()
        }
        None => (StatusCode::NOT_FOUND, "unknown dashboard view").into_response(),
    }
}

async fn view_page(Path(path): Path<String>, State(state): State<AppState>) -> Response {
    match state.views.html(&path) {
        Some(html) => Html(inject_nav(html, &path, &state)).into_response(),
        None => (StatusCode::NOT_FOUND, "unknown dashboard view").into_response(),
    }
}

fn watched_events<S>(
    state: AppState,
    events: S,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>>
where
    S: tokio_stream::Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let watcher = state.sampling_demand.acquire();
    let mut shutdown = state.shutdown_requested.subscribe();
    let events = futures_util::StreamExt::take_until(events, async move {
        let _watcher = watcher;
        let _ = shutdown.wait_for(|stop| *stop).await;
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

async fn watch_page(State(state): State<AppState>) -> impl IntoResponse {
    watched_events(state, futures_util::stream::pending())
}

async fn frame_stream(
    State(state): State<AppState>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let events = BroadcastStream::new(state.frames.subscribe()).filter_map(|frame| {
        let event = match frame {
            Ok(frame) => {
                let json = serde_json::to_string(frame.as_ref()).ok()?;
                Event::default().event("frame").data(json)
            }
            Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                let json = serde_json::json!({ "skipped": skipped }).to_string();
                Event::default().event("lagged").data(json)
            }
        };
        Some(Ok(event))
    });
    watched_events(state, events)
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "demo-control")]
    use std::sync::{LazyLock, Mutex};

    use super::*;
    #[cfg(feature = "demo-control")]
    use axum::body::Body;
    #[cfg(feature = "demo-control")]
    use axum::http::Request;
    #[cfg(feature = "demo-control")]
    use proptest::prelude::*;
    #[cfg(feature = "demo-control")]
    use tower::util::ServiceExt;

    #[tokio::test]
    async fn shutdown_requested_before_listener_start_is_retained() {
        let dashboard = crate::DashboardHandle::new(crate::DashboardConfig {
            port: 0,
            ..Default::default()
        });
        dashboard.shutdown();
        dashboard.http_server().await;
        // Startup remains observable even after the already-requested shutdown.
        let address = dashboard.wait_until_ready().await.unwrap();
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        drop(listener);
    }

    #[test]
    fn header_deadline_closes_incomplete_request_and_shutdown_drains_accepted_response() {
        use swactor::runtime::RuntimeParts;
        use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;
        use tokio::sync::Notify;

        let engine = Engine::new(
            RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig::default()).unwrap(),
        )
        .unwrap();
        let done = ActorCompletion::new();
        let finish = done.clone();
        engine.task_spawner().spawn(async move {
            let dashboard = crate::DashboardHandle::new(crate::DashboardConfig {
                port: 0,
                ..Default::default()
            });
            let accepted = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let routes = Router::new().route(
                "/accepted",
                get({
                    let accepted = accepted.clone();
                    let release = release.clone();
                    move || async move {
                        accepted.notify_one();
                        release.notified().await;
                        "accepted response"
                    }
                }),
            );
            tokio::join!(dashboard.http_server_with_routes(routes), async {
                let address = dashboard.wait_until_ready().await.unwrap();
                let mut active = TcpStream::connect(address).await.unwrap();
                active
                    .write_all(b"GET /accepted HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                accepted.notified().await;

                let mut incomplete = TcpStream::connect(address).await.unwrap();
                incomplete
                    .write_all(b"GET /accepted HTTP/1.1\r\nHost: localhost\r\n")
                    .await
                    .unwrap();
                let mut reply = Vec::new();
                incomplete.read_to_end(&mut reply).await.unwrap();
                assert!(
                    reply.is_empty(),
                    "an incomplete request reached routing: {reply:?}"
                );

                dashboard.shutdown();
                loop {
                    match TcpStream::connect(address).await {
                        Ok(_) => tokio::task::yield_now().await,
                        Err(error) => {
                            // Closing a listener can reset a socket already in its accept backlog.
                            assert!(matches!(
                                error.kind(),
                                std::io::ErrorKind::ConnectionRefused
                                    | std::io::ErrorKind::ConnectionReset
                            ));
                            break;
                        }
                    }
                }
                release.notify_one();
                active.read_to_end(&mut reply).await.unwrap();
                assert!(reply.starts_with(b"HTTP/1.1 200 OK\r\n"));
                assert!(reply.ends_with(b"\r\n\r\naccepted response"), "{reply:?}");
            });
            let _ = finish.complete(());
        });
        done.wait_deadline(HEADER_READ_TIMEOUT + Duration::from_secs(5))
            .expect("dashboard did not expire incomplete headers and drain its accepted response");
    }

    #[test]
    fn full_listener_refuses_new_http_connections_and_reclaims_a_slot() {
        use std::io::ErrorKind;
        use swactor::runtime::RuntimeParts;
        use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpStream;

        const REQUEST: &[u8] =
            b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        const NO_CONTENT: &str = "HTTP/1.1 204 No Content\r\n";
        let engine = Engine::new(
            RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig::default()).unwrap(),
        )
        .unwrap();
        let done = ActorCompletion::new();
        let finish = done.clone();
        engine.task_spawner().spawn(async move {
            let state =
                state_with_plugin(PluginPage::new("limit-test", "Limit test", "/limit", ""));
            let mut ready = state.ready.subscribe();
            let shutdown = state.shutdown_requested.clone();
            let routes = Router::new().route("/ready", get(|| async { StatusCode::NO_CONTENT }));
            tokio::join!(
                run_with_connection_limit(state, ([127, 0, 0, 1], 0).into(), routes, 1),
                async {
                    let address = ready
                        .wait_for(Option::is_some)
                        .await
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .as_ref()
                        .copied()
                        .unwrap();
                    let mut active = BufReader::new(TcpStream::connect(address).await.unwrap());
                    active
                        .get_mut()
                        .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\n\r\n")
                        .await
                        .unwrap();
                    let mut line = String::new();
                    active.read_line(&mut line).await.unwrap();
                    assert_eq!(line, NO_CONTENT);
                    loop {
                        line.clear();
                        assert_ne!(active.read_line(&mut line).await.unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                    }
                    // A known admitted socket now waits for the end of its next header.
                    active
                        .get_mut()
                        .write_all(&REQUEST[..REQUEST.len() - 2])
                        .await
                        .unwrap();
                    let mut excess = TcpStream::connect(address).await.unwrap();
                    let refusal = match excess.write_all(REQUEST).await {
                        Ok(()) => excess.read(&mut [0]).await,
                        Err(error) => Err(error),
                    };
                    match refusal {
                        Ok(0) => (),
                        Err(error)
                            if matches!(
                                error.kind(),
                                ErrorKind::ConnectionReset | ErrorKind::BrokenPipe
                            ) => {}
                        other => panic!("excess socket reached HTTP: {other:?}"),
                    }
                    active.get_mut().write_all(b"\r\n").await.unwrap();
                    let mut response = Vec::new();
                    active.read_to_end(&mut response).await.unwrap();
                    assert!(response.starts_with(NO_CONTENT.as_bytes()));
                    let mut fresh = TcpStream::connect(address).await.unwrap();
                    fresh.write_all(REQUEST).await.unwrap();
                    response.clear();
                    fresh.read_to_end(&mut response).await.unwrap();
                    assert!(response.starts_with(NO_CONTENT.as_bytes()));
                    shutdown.send_replace(true);
                }
            );
            let _ = finish.complete(());
        });
        done.wait_deadline(HEADER_READ_TIMEOUT)
            .expect("dashboard did not refuse and reclaim an HTTP connection slot");
    }

    fn state_with_plugin(page: PluginPage) -> AppState {
        let views = Arc::new(ViewRegistry::new());
        let store = Arc::new(DashboardStore::new(1, Arc::clone(&views)));
        let frames = FrameBroadcast::new(1);
        AppState {
            frames,
            store,
            views,
            plugin_pages: Arc::new(vec![page]),
            page_script_urls: Arc::new(Vec::new()),
            sampling_demand: SamplingDemand::new(),
            snapshot_deadline: watch::channel(None).0,
            shutdown_requested: tokio::sync::watch::channel(false).0,
            ready: tokio::sync::watch::channel(None).0,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn watchers_and_renewable_snapshots_share_demand_without_extending_browser_visits() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let dashboard = crate::DashboardHandle::new(Default::default());
        let state = dashboard.server_state(Vec::new());
        let observed = dashboard.sampling_demand().subscribe();
        let leases = expire_snapshot_lease(
            state.snapshot_deadline.subscribe(),
            state.sampling_demand.clone(),
        );
        tokio::pin!(leases);
        let app = router(state);
        let request = |uri, watched| {
            let mut req = Request::get(uri);
            if watched {
                req = req.header("X-Dashboard-Watched", "1");
            }
            app.clone().oneshot(req.body(Body::empty()).unwrap())
        };
        let page = request("/api/watch", false).await.unwrap();
        let frames = request("/events", false).await.unwrap();
        assert!(*observed.borrow());
        drop(page);
        assert!(
            *observed.borrow(),
            "the raw frame reader is still connected"
        );
        drop(
            request("/api/view/fleet?projection=overview", true)
                .await
                .unwrap(),
        );
        drop(frames);
        assert!(futures_util::poll!(&mut leases).is_pending());
        assert!(!*observed.borrow(), "browser polls must not leave a lease");

        drop(request("/api/frames", false).await.unwrap());
        assert!(futures_util::poll!(&mut leases).is_pending());
        assert!(*observed.borrow());
        tokio::time::advance(SNAPSHOT_LEASE / 2).await;
        drop(request("/api/view/telemetry/live", false).await.unwrap());
        tokio::time::advance(SNAPSHOT_LEASE / 2).await;
        assert!(futures_util::poll!(&mut leases).is_pending());
        assert!(
            *observed.borrow(),
            "second snapshot renewed the original lease"
        );
        let frames = request("/events", false).await.unwrap();
        tokio::time::advance(SNAPSHOT_LEASE / 2).await;
        assert!(futures_util::poll!(&mut leases).is_pending());
        assert!(
            *observed.borrow(),
            "expiry cannot cancel a connected reader"
        );
        drop(frames);
        assert!(
            !*observed.borrow(),
            "the snapshot lease should have expired"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_and_unknown_views_do_not_wake_sampling() {
        let dashboard = crate::DashboardHandle::new(Default::default());
        let state = dashboard.server_state(Vec::new());
        let mut deadlines = state.snapshot_deadline.subscribe();
        let _ = views_json(State(state.clone())).await;
        let missing = view_snapshot(
            Path("missing".into()),
            RawQuery(None),
            State(state.clone()),
            axum::extract::Request::new(axum::body::Body::empty()),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(!deadlines.has_changed().unwrap());
        let response = view_snapshot(
            Path("fleet".into()),
            RawQuery(None),
            State(state),
            axum::extract::Request::new(axum::body::Body::empty()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(deadlines.borrow_and_update().is_some());
    }

    #[tokio::test]
    async fn dashboard_listener_defaults_to_loopback() {
        let config = crate::DashboardConfig::default();
        let listener = bind_listener(SocketAddr::new(config.bind, 0))
            .await
            .expect("bind dashboard listener");
        let address = listener.local_addr().expect("read dashboard address");
        assert!(address.ip().is_loopback(), "dashboard bound to {address}");
    }

    #[test]
    fn registered_plugin_page_appears_in_shared_navigation() {
        let state = state_with_plugin(PluginPage::new(
            "provision",
            "Provision",
            "/provision",
            "<!--swactor:nav-->",
        ));
        let rendered = inject_nav("<!--swactor:nav-->", "provision", &state);
        assert!(rendered.contains(r#"<a href="/provision""#));
        assert!(rendered.contains(r#"aria-current="page" data-active="true">Provision</a>"#));
    }

    #[cfg(feature = "demo-control")]
    const HTTP_RESPONSE_BUDGET: Duration = Duration::from_secs(1);

    #[cfg(feature = "demo-control")]
    static TEST_CONTROL_RECEIVER: LazyLock<
        Mutex<std::sync::mpsc::Receiver<crate::control::ControlCommand>>,
    > = LazyLock::new(|| {
        let (sender, receiver) = std::sync::mpsc::channel();
        crate::control::set_control_sender(sender).expect("install dashboard test control sink");
        Mutex::new(receiver)
    });

    #[cfg(feature = "demo-control")]
    fn test_control_receiver()
    -> &'static Mutex<std::sync::mpsc::Receiver<crate::control::ControlCommand>> {
        &TEST_CONTROL_RECEIVER
    }

    #[cfg(feature = "demo-control")]
    #[derive(Clone, Debug)]
    struct HttpAction {
        route: u8,
        payload: u8,
        value: u8,
    }

    #[cfg(feature = "demo-control")]
    impl HttpAction {
        fn uri(&self) -> &'static str {
            match self.route % 4 {
                0 => "/control/kill",
                1 => "/control/provision",
                2 => "/control/remove",
                _ => "/control/edge",
            }
        }

        fn command_json(&self, route: u8) -> String {
            let command_id = format!("repeated-{}", self.value % 4);
            match route % 4 {
                0 => serde_json::json!({
                    "Kill": {
                        "command_id": command_id,
                        "node": format!("node-{}", self.value),
                    }
                })
                .to_string(),
                1 => serde_json::json!({
                    "Provision": {
                        "command_id": command_id,
                        "count": self.value,
                    }
                })
                .to_string(),
                2 => serde_json::json!({
                    "Remove": {
                        "command_id": command_id,
                        "count": self.value,
                    }
                })
                .to_string(),
                _ => serde_json::json!({
                    "EstablishEdge": {
                        "command_id": command_id,
                        "node": format!("node-{}", self.value),
                    }
                })
                .to_string(),
            }
        }

        fn body(&self) -> String {
            match self.payload % 5 {
                0 => self.command_json(self.route),
                1 => match self.value % 6 {
                    0 => String::new(),
                    1 => "{".to_owned(),
                    2 => "[".to_owned(),
                    3 => "{\"".to_owned(),
                    4 => "{\"command_id\":".to_owned(),
                    _ => "not-json".to_owned(),
                },
                2 => {
                    let command_id = format!("repeated-{}", self.value % 4);
                    match self.route % 4 {
                        0 => serde_json::json!({
                            "Kill": {"command_id": command_id}
                        })
                        .to_string(),
                        1 => serde_json::json!({
                            "Provision": {"count": self.value}
                        })
                        .to_string(),
                        2 => serde_json::json!({
                            "Remove": {"command_id": command_id}
                        })
                        .to_string(),
                        _ => serde_json::json!({
                            "EstablishEdge": {"node": format!("node-{}", self.value)}
                        })
                        .to_string(),
                    }
                }
                3 => self.command_json(self.route.wrapping_add(1)),
                _ => match self.route % 4 {
                    0 => r#"{"Kill":{"command_id":7,"node":[]}}"#.to_owned(),
                    1 => r#"{"Provision":{"command_id":7,"count":"one"}}"#.to_owned(),
                    2 => r#"{"Remove":{"command_id":[],"count":-1}}"#.to_owned(),
                    _ => r#"{"EstablishEdge":{"command_id":false,"node":7}}"#.to_owned(),
                },
            }
        }

        fn is_valid_for_route(&self) -> bool {
            self.payload.is_multiple_of(5)
        }
    }

    #[cfg(feature = "demo-control")]
    #[derive(Clone, Debug)]
    struct HttpObservation {
        index: usize,
        uri: &'static str,
        body: String,
        expected_valid: bool,
        status: StatusCode,
    }

    #[cfg(feature = "demo-control")]
    async fn send_control_request(
        app: Router,
        index: usize,
        action: HttpAction,
    ) -> Result<HttpObservation, String> {
        let uri = action.uri();
        let body = action.body();
        let expected_valid = action.is_valid_for_route();
        let request = Request::post(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.clone()))
            .map_err(|error| format!("build dashboard request: {error}"))?;
        let response = tokio::time::timeout(HTTP_RESPONSE_BUDGET, app.oneshot(request))
            .await
            .map_err(|_| format!("request {index} {uri} exceeded {HTTP_RESPONSE_BUDGET:?}"))?
            .map_err(|error| format!("route dashboard request: {error}"))?;
        Ok(HttpObservation {
            index,
            uri,
            body,
            expected_valid,
            status: response.status(),
        })
    }

    #[cfg(feature = "demo-control")]
    fn http_invariant_failure(
        actions: &[HttpAction],
        responses: &[HttpObservation],
        forwarded: usize,
    ) -> Option<String> {
        let expected_forwarded = actions
            .iter()
            .filter(|action| action.is_valid_for_route())
            .count();
        let terminal = responses.len() == actions.len();
        let response_log = responses
            .iter()
            .map(|response| {
                format!(
                    "#{} {} body={:?} -> {}",
                    response.index, response.uri, response.body, response.status,
                )
            })
            .collect::<Vec<_>>();
        let statuses_valid = responses.iter().all(|response| {
            !response.status.is_server_error()
                && if response.expected_valid {
                    response.status == StatusCode::ACCEPTED
                } else {
                    response.status.is_client_error()
                }
        });
        if terminal && statuses_valid && forwarded == expected_forwarded {
            None
        } else {
            Some(format!(
                "terminal={terminal}, expected_forwarded={expected_forwarded}, \
                 forwarded={forwarded}, responses={response_log:?}, \
                 actor_census=dashboard HTTP routes own no actors"
            ))
        }
    }

    #[cfg(feature = "demo-control")]
    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 128,
            max_shrink_iters: 2_000,
            ..ProptestConfig::default()
        })]

        #[test]
        fn generated_control_http_sequences_are_bounded_and_typed(
            raw_actions in prop::collection::vec(
                (any::<u8>(), any::<u8>(), any::<u8>()),
                0..=32,
            ),
            concurrent in any::<bool>(),
        ) {
            let actions = raw_actions
                .into_iter()
                .map(|(route, payload, value)| HttpAction {
                    route,
                    payload,
                    value,
                })
                .collect::<Vec<_>>();
            let receiver = test_control_receiver();
            while receiver
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .try_recv()
                .is_ok()
            {}
            let state = state_with_plugin(PluginPage::new(
                "control-test",
                "Control test",
                "/control-test",
                "",
            ));
            let current_thread = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build current-thread dashboard HTTP runtime");
            let outcome = current_thread.block_on(async {
                let mut responses = Vec::with_capacity(actions.len());
                if concurrent {
                    let requests = actions.iter().cloned().enumerate().map(|(index, action)| {
                        send_control_request(router(state.clone()), index, action)
                    });
                    for result in futures_util::future::join_all(requests).await {
                        responses.push(result?);
                    }
                } else {
                    for (index, action) in actions.iter().cloned().enumerate() {
                        responses.push(
                            send_control_request(router(state.clone()), index, action).await?,
                        );
                    }
                }
                responses.sort_by_key(|response| response.index);
                Ok::<_, String>(responses)
            });
            prop_assert!(
                outcome.is_ok(),
                "dashboard HTTP request did not terminate; actions={:?}; error={:?}; \
                 responses=[]; actor_census=dashboard HTTP routes own no actors",
                actions,
                outcome.as_ref().err(),
            );
            let responses = outcome.expect("outcome checked above");
            let forwarded = {
                let receiver = receiver
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                receiver.try_iter().count()
            };
            let failure = http_invariant_failure(&actions, &responses, forwarded);
            prop_assert!(
                failure.is_none(),
                "dashboard HTTP invariant failed; actions={:?}; responses={:?}; failure={}",
                actions,
                responses,
                failure.unwrap_or_default(),
            );
        }
    }

    #[cfg(feature = "demo-control")]
    #[test]
    fn control_http_invariant_rejects_a_controlled_server_error() {
        let actions = vec![HttpAction {
            route: 0,
            payload: 1,
            value: 0,
        }];
        let responses = vec![HttpObservation {
            index: 0,
            uri: actions[0].uri(),
            body: actions[0].body(),
            expected_valid: false,
            status: StatusCode::INTERNAL_SERVER_ERROR,
        }];
        assert!(
            http_invariant_failure(&actions, &responses, 0).is_some(),
            "HTTP invariant accepted a controlled 5xx response for invalid JSON"
        );
    }
}
