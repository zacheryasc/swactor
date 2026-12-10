//! Shared local browser authorization for Switchboard control routes.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;

/// Authorization for a node's loopback dashboard. This trusts access to the
/// local machine, not OS user identity. Clones share listener and session state.
#[derive(Clone, Default)]
pub struct BrowserAuth {
    state: Arc<Mutex<AuthState>>,
}

#[derive(Default)]
struct AuthState {
    // Present only when the bound listener is loopback.
    authorities: Option<[String; 2]>,
    sessions: HashMap<String, BrowserSession>,
}

struct BrowserSession {
    csrf: String,
    expires: Instant,
}

type HttpError = (StatusCode, &'static str);
type HttpResult = Result<Response, HttpError>;

impl BrowserAuth {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the actual bound listener address; wildcard and unbound addresses
    /// do not grant browser authorization.
    pub fn set_dashboard_address(&self, bind: SocketAddr) {
        let local = bind.ip().is_loopback() && bind.port() != 0;
        self.state.lock().authorities =
            local.then(|| [bind.to_string(), format!("localhost:{}", bind.port())]);
    }

    pub fn routes(&self) -> Router {
        Router::new()
            .route(
                "/api/switchboard/authorization",
                get(authorization).post(authorize),
            )
            .layer(DefaultBodyLimit::max(4096))
            .with_state(self.clone())
    }

    /// Require a live local session, and for actions also require matching
    /// Origin and session CSRF. The returned token identifies the session and
    /// must not be exposed to callers or logged.
    pub fn authorize_request<'a>(
        &self,
        headers: &'a HeaderMap,
        action: bool,
    ) -> Result<&'a str, (StatusCode, &'static str)> {
        let auth = self.state.lock();
        let host = auth
            .allowed_host(headers)
            .ok_or((StatusCode::FORBIDDEN, "local dashboard required"))?;
        if action && !same_origin(headers, host) {
            return Err((StatusCode::FORBIDDEN, "same-origin request required"));
        }
        let token = session_cookie(headers)
            .ok_or((StatusCode::UNAUTHORIZED, "authorize in the local dashboard"))?;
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
}

impl AuthState {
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

fn single_header(headers: &HeaderMap, name: impl header::AsHeaderName) -> Option<&str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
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

fn secret() -> String {
    let [first, second] = rand::random::<[u128; 2]>();
    format!("{first:032x}{second:032x}")
}

async fn authorization(State(browser): State<BrowserAuth>, headers: HeaderMap) -> HttpResult {
    let auth = browser.state.lock();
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
    State(browser): State<BrowserAuth>,
    headers: HeaderMap,
    Json(_request): Json<AuthorizationRequest>,
) -> HttpResult {
    let mut auth = browser.state.lock();
    if !auth
        .allowed_host(&headers)
        .is_some_and(|host| same_origin(&headers, host))
    {
        return Err((StatusCode::FORBIDDEN, "local same-origin request required"));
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

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "machine")]
    use std::net::Ipv4Addr;
    #[cfg(feature = "machine")]
    use std::panic::{AssertUnwindSafe, resume_unwind};
    use std::pin::pin;
    use std::task::{Context, Waker};

    use axum::{body::Body, http::Request};
    #[cfg(feature = "machine")]
    use dashboard::{DashboardConfig, DashboardHandle, DashboardPlugin};
    #[cfg(feature = "machine")]
    use futures_util::FutureExt;
    #[cfg(feature = "machine")]
    use swactor::runtime::RuntimeParts;
    #[cfg(feature = "machine")]
    use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};
    #[cfg(feature = "machine")]
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[cfg(feature = "machine")]
    use tokio::net::TcpStream;
    use tower::ServiceExt;

    #[cfg(feature = "machine")]
    use crate::machine_control;

    #[test]
    fn expired_session_loses_authority_and_is_pruned_on_next_authorization() {
        // The test drives the actual router with in-memory HTTP bodies; no
        // listener, clock delay, or executor is needed to exercise expiry.
        assert!(
            pin!(exercise_expiry())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    }

    async fn exercise_expiry() {
        let auth = BrowserAuth::new();
        auth.set_dashboard_address("127.0.0.1:9091".parse().unwrap());
        let routes = auth.routes();
        let post = || {
            Request::post("/api/switchboard/authorization")
                .header(header::HOST, "127.0.0.1:9091")
                .header(header::ORIGIN, "http://127.0.0.1:9091")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-switchboard-authorize", "1")
                .body(Body::from("{}"))
                .unwrap()
        };
        let response = routes.clone().oneshot(post()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
        let mut get = Request::get("/api/switchboard/authorization")
            .header(header::HOST, "127.0.0.1:9091")
            .header(header::COOKIE, cookie.split_once(';').unwrap().0)
            .body(Body::empty())
            .unwrap();
        let token = auth.authorize_request(get.headers(), false).unwrap();
        let csrf = {
            let mut state = auth.state.lock();
            let session = state.sessions.get_mut(token).unwrap();
            session.expires = Instant::now();
            session.csrf.clone()
        };
        get.headers_mut()
            .insert(header::ORIGIN, "http://127.0.0.1:9091".parse().unwrap());
        get.headers_mut()
            .insert("x-switchboard-csrf", csrf.parse().unwrap());
        for action in [false, true] {
            assert_eq!(
                auth.authorize_request(get.headers(), action).unwrap_err().0,
                StatusCode::UNAUTHORIZED
            );
        }
        let response = routes.clone().oneshot(get).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            json!({"available":true,"authorized":false,"csrf_token":null})
        );
        let response = routes.oneshot(post()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(auth.state.lock().sessions.len(), 1);
    }

    #[test]
    #[cfg(feature = "machine")]
    fn expired_session_rejects_machine_requests_over_loopback_http() {
        let parts = RuntimeParts::new(Default::default());
        let engine =
            Engine::new(parts, TokioBackend::new(TokioConfig::default()).unwrap()).unwrap();
        let clock = engine.handle();
        let completion = ActorCompletion::new();
        let finish = completion.clone();
        engine.task_spawner().spawn(async move {
            let dashboard = DashboardHandle::new(DashboardConfig {
                bind: Ipv4Addr::LOCALHOST.into(),
                port: 0,
                ..Default::default()
            });
            let auth = BrowserAuth::new();
            let routes =
                auth.routes()
                    .merge(machine_control::routes(auth.clone(), None, clock, None));
            let (_, result) = tokio::join!(
                dashboard.http_server_with_plugins(vec![DashboardPlugin::new(routes)]),
                async {
                    let result = AssertUnwindSafe(exercise_machine_expiry(&dashboard, &auth))
                        .catch_unwind()
                        .await;
                    dashboard.shutdown();
                    result
                }
            );
            let _ = finish.complete(result);
        });
        if let Err(panic) = completion
            .wait_deadline(Duration::from_secs(8))
            .expect("machine expiry HTTP test did not complete")
        {
            resume_unwind(panic);
        }
    }

    #[cfg(feature = "machine")]
    async fn exercise_machine_expiry(dashboard: &DashboardHandle, auth: &BrowserAuth) {
        let address = dashboard.wait_until_ready().await.unwrap();
        auth.set_dashboard_address(address);
        let (status, headers, body) = http_json(
            address,
            "POST",
            "/api/switchboard/authorization",
            "x-switchboard-authorize: 1\r\n",
            "{}",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["authorized"], true);
        let cookie = headers[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .split_once(';')
            .unwrap()
            .0;
        let csrf = body["csrf_token"].as_str().unwrap();
        let session = cookie.strip_prefix("switchboard_session=").unwrap();
        let credentials = format!("Cookie: {cookie}\r\nx-switchboard-csrf: {csrf}\r\n");

        // The Ed25519 basepoint is a valid route parameter without an endpoint.
        let mut key = [0x66; 32];
        key[0] = 0x58;
        let node = iroh::PublicKey::from_bytes(&key).unwrap();
        let resources = format!("/api/switchboard/machine/members/{node}/resources");
        let requests = [("GET", ""), ("POST", "{}")];
        // This specific 403 proves the fresh session passed browser admission
        // and got as far as the missing machine client.
        for (method, body) in requests {
            let (status, _, reply) =
                http_json(address, method, &resources, &credentials, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method}: {reply}");
            assert_eq!(
                reply,
                json!({"code":"forbidden","detail":"local dashboard required"})
            );
        }

        auth.state.lock().sessions.get_mut(session).unwrap().expires = Instant::now();

        for (method, body) in requests {
            let (status, _, reply) =
                http_json(address, method, &resources, &credentials, body).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method}: {reply}");
            assert_eq!(
                reply,
                json!({"code":"unauthorized","detail":"dashboard session expired"})
            );
        }
    }

    #[cfg(feature = "machine")]
    async fn http_json(
        address: SocketAddr,
        method: &str,
        path: &str,
        headers: &str,
        body: &str,
    ) -> (StatusCode, HeaderMap, serde_json::Value) {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let len = body.len();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nOrigin: http://{address}\r\n\
             Connection: close\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\
             {headers}\r\n{body}"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = std::str::from_utf8(&response).unwrap();
        let (head, payload) = response
            .split_once("\r\n\r\n")
            .expect("HTTP response headers");
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .unwrap()
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let headers = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (
                    name.parse::<header::HeaderName>().unwrap(),
                    value.trim().parse::<header::HeaderValue>().unwrap(),
                )
            })
            .collect();
        let body = serde_json::from_str(payload)
            .unwrap_or_else(|error| panic!("{method} {path}: {error}: {payload}"));
        (status, headers, body)
    }
}
