use super::*;
use axum::{body::Body, http::Request};
use std::collections::BTreeSet;
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use tower::ServiceExt;

macro_rules! run {
    ($test:expr) => {{
        let engine = Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig {
                worker_threads: 2,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        run(engine.handle(), engine.task_spawner(), $test);
    }};
}

fn run<F: Future<Output = ()> + Send + 'static>(
    clock: EngineHandle,
    tasks: TaskSpawner,
    test: impl FnOnce(Observability) -> F + Send + 'static,
) {
    let obs = Observability::for_test(clock, tasks.clone(), iroh::SecretKey::generate().public());
    crate::test_support::run(tasks, async move {
        test(obs.clone()).await;
        obs.0.driver.close().await;
    });
}
fn origin() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(header::ORIGIN, "http://127.0.0.1:9091".parse().unwrap());
    headers.insert(header::HOST, "127.0.0.1:9091".parse().unwrap());
    headers.insert("x-switchboard-authorize", "1".parse().unwrap());
    headers
}

async fn response_json(response: Response) -> Value {
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn session_headers(mut headers: HeaderMap, response: Response) -> (HeaderMap, Value) {
    let cookie = response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    headers.insert(header::COOKIE, cookie.parse().unwrap());
    let value = response_json(response).await;
    headers.insert(
        "x-switchboard-csrf",
        value["csrf_token"].as_str().unwrap().parse().unwrap(),
    );
    (headers, value)
}

async fn get_authorization(routes: &Router, headers: HeaderMap) -> Response {
    let mut request = Request::get("/api/switchboard/authorization")
        .body(Body::empty())
        .unwrap();
    *request.headers_mut() = headers;
    routes.clone().oneshot(request).await.unwrap()
}

async fn post_authorization(routes: &Router, mut headers: HeaderMap) -> Response {
    headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
    send_authorization(routes, headers, "{}").await
}

async fn send_authorization(routes: &Router, headers: HeaderMap, body: &'static str) -> Response {
    let mut request = Request::post("/api/switchboard/authorization")
        .body(Body::from(body))
        .unwrap();
    *request.headers_mut() = headers;
    routes.clone().oneshot(request).await.unwrap()
}

async fn issue_session(routes: &Router, headers: HeaderMap) -> HeaderMap {
    let response = post_authorization(routes, headers.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    session_headers(headers, response).await.0
}

#[test]
fn local_button_authorization_origin_host_and_csrf() {
    run!(|obs| async move {
        let auth = obs.browser_auth();
        let plugin = obs.plugin("127.0.0.1:0".parse().unwrap());
        assert!(plugin.pages.is_empty());
        let routes = plugin.routes;
        for address in ["0.0.0.0:9091", "192.0.2.1:9091", "127.0.0.1:0"] {
            obs.set_dashboard_address(address.parse().unwrap());
            assert_eq!(
                post_authorization(&routes, origin()).await.status(),
                StatusCode::FORBIDDEN
            );
            let response = get_authorization(&routes, origin()).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response_json(response).await,
                json!({"available":false,"authorized":false,"csrf_token":null})
            );
        }
        obs.set_dashboard_address("127.0.0.1:9091".parse().unwrap());
        for (name, value) in [
            ("origin", None),
            ("origin", Some("http://evil.invalid")),
            ("origin", Some("null")),
            ("origin", Some("http://localhost:9091")),
            ("host", None),
            ("host", Some("evil.invalid:9091")),
            ("host", Some("localhost.evil.invalid:9091")),
            ("host", Some("localhost:9092")),
            ("x-switchboard-authorize", None),
            ("x-switchboard-authorize", Some("0")),
        ] {
            let mut headers = origin();
            if let Some(value) = value {
                headers.insert(name, value.parse().unwrap());
            } else {
                headers.remove(name);
            }
            let response = post_authorization(&routes, headers).await;
            assert!(response.headers().get(header::SET_COOKIE).is_none());
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "{name}: {value:?}"
            );
        }
        let anonymous = get_authorization(&routes, origin()).await;
        assert_eq!(anonymous.status(), StatusCode::OK);
        assert!(anonymous.headers().get(header::SET_COOKIE).is_none());
        assert_eq!(
            response_json(anonymous).await,
            json!({"available":true,"authorized":false,"csrf_token":null})
        );
        let response = post_authorization(&routes, origin()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let set_cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(
            set_cookie.contains("HttpOnly; SameSite=Strict; Path=/api/switchboard; Max-Age=900")
        );
        assert!(
            response
                .headers()
                .get("access-control-allow-origin")
                .is_none()
        );
        let (mut headers, value) = session_headers(origin(), response).await;
        let mut without_csrf = headers.clone();
        without_csrf.remove("x-switchboard-csrf");
        assert_eq!(
            auth.authorize_request(&without_csrf, true).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
        assert!(auth.authorize_request(&without_csrf, false).is_ok());
        let mut wrong_csrf = headers.clone();
        wrong_csrf.insert("x-switchboard-csrf", "not-the-token".parse().unwrap());
        assert_eq!(
            auth.authorize_request(&wrong_csrf, true).unwrap_err().0,
            StatusCode::FORBIDDEN
        );
        assert!(auth.authorize_request(&headers, true).is_ok());
        let response = get_authorization(&routes, headers.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            response_json(response).await,
            json!({"available":true,"authorized":true,"csrf_token":value["csrf_token"]})
        );
        let mut wrong_host = headers.clone();
        wrong_host.insert(header::HOST, "evil.invalid:9091".parse().unwrap());
        assert!(auth.authorize_request(&wrong_host, true).is_err());
        assert!(auth.authorize_request(&wrong_host, false).is_err());
        assert_eq!(
            get_authorization(&routes, wrong_host).await.status(),
            StatusCode::FORBIDDEN
        );
        headers.insert(header::ORIGIN, "http://evil.invalid".parse().unwrap());
        assert!(auth.authorize_request(&headers, true).is_err());
    });
}

#[test]
fn local_button_authorization_aliases_member_and_session_limit() {
    run!(|obs| async move {
        let auth = obs.browser_auth();
        let routes = auth.routes();
        for (bind, authority) in [
            ("127.0.0.1:9091", "localhost:9091"),
            ("[::1]:9091", "[::1]:9091"),
            ("[::1]:9091", "localhost:9091"),
        ] {
            obs.set_dashboard_address(bind.parse().unwrap());
            let mut headers = origin();
            headers.insert(header::HOST, authority.parse().unwrap());
            headers.insert(
                header::ORIGIN,
                format!("http://{authority}").parse().unwrap(),
            );
            let mut headers = issue_session(&routes, headers).await;
            assert!(auth.authorize_request(&headers, true).is_ok());
            headers.insert(
                header::ORIGIN,
                "http://localhost.evil.invalid:9091".parse().unwrap(),
            );
            assert!(auth.authorize_request(&headers, true).is_err());
        }
        let member_observability = Observability::new(
            obs.0.driver.clone(),
            obs.0.clock.clone(),
            obs.0.tasks.clone(),
            obs.0.access.clone(),
        );
        member_observability.set_dashboard_address("127.0.0.1:9091".parse().unwrap());
        let member = member_observability.plugin("127.0.0.1:9091".parse().unwrap());
        assert_eq!(
            post_authorization(&member.routes, origin()).await.status(),
            StatusCode::OK
        );
        let response = get_authorization(&member.routes, origin()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response_json(response).await,
            json!({"available":true,"authorized":false,"csrf_token":null})
        );
        obs.set_dashboard_address("127.0.0.1:9091".parse().unwrap());
        for _ in 3..32 {
            assert_eq!(
                post_authorization(&routes, origin()).await.status(),
                StatusCode::OK
            );
        }
        assert_eq!(
            post_authorization(&routes, origin()).await.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    });
}

#[test]
fn local_button_authorization_requires_json_object() {
    run!(|obs| async move {
        let routes = obs.plugin("127.0.0.1:9091".parse().unwrap()).routes;
        for (content_type, body, expected) in [
            (None, "{}", StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (Some("text/plain"), "{}", StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (
                Some("application/x-www-form-urlencoded"),
                "",
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
            (
                Some("application/json"),
                "null",
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                Some("application/json"),
                "{\"capability\":\"obsolete\"}",
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (Some("application/json"), "{}", StatusCode::OK),
        ] {
            let mut headers = origin();
            if let Some(content_type) = content_type {
                headers.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
            }
            let response = send_authorization(&routes, headers, body).await;
            assert_eq!(response.status(), expected);
        }
    });
}
#[test]
fn sessions_are_cumulative_bounded_and_uncorrelated() {
    run!(|obs| async move {
        let guard = obs.session("peer".into(), true);
        assert_ne!(guard.id(), 0);
        guard.ready();
        guard.forwarded(&SessionKind::Stdin, 17);
        guard.forwarded(&SessionKind::Stdout, 23);
        guard.forwarded(&SessionKind::Stderr, 5);
        let snapshot = obs.snapshots(1, 1);
        let row = &snapshot[1].1["rows"][0];
        assert_eq!(row["stdin_bytes"], 17);
        assert_eq!(row["stdout_bytes"], 23);
        assert_eq!(row["stderr_bytes"], 5);
        assert!(row["last_response_latency_ns"].is_null());
        assert_eq!(row["state"], "running");
        guard.forwarded(&SessionKind::Control(Frame::Exit(0)), 0);
        drop(guard);
        assert_eq!(obs.snapshots(2, 2)[1].1["rows"][0]["state"], "exited");
        let guards: Vec<_> = (0..1200)
            .map(|_| obs.session("peer".into(), false))
            .collect();
        let snapshot = obs.snapshots(3, 3);
        assert_eq!(snapshot[1].1["active"], 1200);
        assert!(snapshot[1].1["coverage"]["omitted"].as_u64().unwrap() > 0);
        assert!(snapshot[1].1["rows"].as_array().unwrap().len() <= 1152);
        assert_eq!(snapshot[2].1["stdin_bytes"], 17);
        drop(guards);
        assert!(obs.snapshots(4, 4)[1].1["rows"].as_array().unwrap().len() <= 128);
    });
}

#[test]
fn expired_sessions_do_not_use_the_terminal_row_budget() {
    run!(|obs| async move {
        for _ in 0..MAX_TERMINAL_ROWS {
            drop(obs.session("expired".into(), false));
        }
        let recent = obs.session("recent".into(), false);
        let recent_id = recent.id();
        drop(recent);

        let mut rows = obs.0.sessions.lock();
        let now = SESSION_RETENTION_NS + 1;
        for row in rows.iter().take(MAX_TERMINAL_ROWS) {
            row.ended_ns.store(1, Ordering::Release);
        }
        rows.back().unwrap().ended_ns.store(now, Ordering::Release);
        prune_sessions(&mut rows, now);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, recent_id);
    });
}

#[test]
fn in_memory_transfer_protocol_enforces_bounds_and_correlates_echo() {
    run!(|obs| async move {
        for kind in 0..=2 {
            let (client, server) = tokio::io::duplex(32768);
            let (mut recv, mut send) = tokio::io::split(server);
            let (mut client_recv, mut client_send) = tokio::io::split(client);
            let responder = obs.respond(
                Frame::Sample {
                    kind,
                    bytes: 65536,
                    duration_ms: 2000,
                },
                &mut recv,
                &mut send,
            );
            let caller = async {
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::Ready)
                );
                write_frame(&mut client_send, &Frame::Echo(123))
                    .await
                    .unwrap();
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::EchoReply(123))
                );
                let mut payload = [0u8; MAX_DATA];
                for _ in 0..4 {
                    if kind == 1 {
                        client_send.write_all(&payload).await.unwrap();
                    }
                    if kind == 2 {
                        client_recv.read_exact(&mut payload).await.unwrap();
                    }
                }
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::SampleDone(if kind == 0 { 0 } else { 65536 }))
                );
            };
            let (result, ()) = tokio::join!(responder, caller);
            result.unwrap();
        }
        let mut input = &b""[..];
        let mut output = Vec::new();
        assert!(
            obs.respond(
                Frame::Sample {
                    kind: 1,
                    bytes: MAX_BYTES + 1,
                    duration_ms: 100
                },
                &mut input,
                &mut output
            )
            .await
            .is_err()
        );
        assert!(output.is_empty());
    });
}

fn upload_request(duration_ms: u32) -> Frame {
    Frame::Sample {
        kind: 1,
        bytes: 1024,
        duration_ms,
    }
}

#[test]
fn responder_deadline_and_disconnect_release_permit() {
    run!(|obs| async move {
        let (client, server) = tokio::io::duplex(128);
        let (mut recv, mut send) = tokio::io::split(server);
        let result = obs.respond(upload_request(1), &mut recv, &mut send).await;
        assert!(result.is_err());
        assert_eq!(obs.0.responder_slots.available_permits(), 1);
        drop(client);
        assert!(
            obs.respond(upload_request(100), &mut recv, &mut send)
                .await
                .is_err()
        );
        assert_eq!(obs.0.responder_slots.available_permits(), 1);
    });
}
#[test]
fn protocol_rejects_oversized_sample_before_payload_allocation() {
    run!(|_| async move {
        let mut bytes = vec![18, 0, 0, 0, 9, 1];
        bytes.extend_from_slice(&(MAX_BYTES + 1).to_be_bytes());
        bytes.extend_from_slice(&2000u32.to_be_bytes());
        assert!(read_frame(&mut bytes.as_slice()).await.is_err());
        for tag in [20, 21] {
            let mut retired = vec![tag, 0, 0, 0, if tag == 20 { 0 } else { 64 }];
            retired.extend(std::iter::repeat_n(b'a', if tag == 20 { 0 } else { 64 }));
            assert!(read_frame(&mut retired.as_slice()).await.is_err());
        }
        for frame in [
            Frame::Echo(42),
            Frame::EchoReply(42),
            Frame::SessionId(99),
            Frame::Sample {
                kind: 2,
                bytes: MAX_BYTES,
                duration_ms: 5000,
            },
            Frame::SampleDone(MAX_BYTES),
        ] {
            let mut encoded = Vec::new();
            write_frame(&mut encoded, &frame).await.unwrap();
            assert_eq!(
                read_frame(&mut encoded.as_slice()).await.unwrap(),
                Some(frame)
            );
        }
    });
}

#[test]
fn sample_routes_reject_anonymous_oversized_and_concurrent_actions() {
    run!(|obs| async move {
        let routes = obs.plugin("127.0.0.1:9091".parse().unwrap()).routes;
        // Iroh accepts both hex and base32 encodings for the same node ID.
        let peer = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
        let alias = "25NJQAMCWEFLPVKL73J4SZAHHIHOC4XT3KTCGJNPAINGR5YHKENA";
        let request = SampleRequest {
            peer: peer.into(),
            kind: "upload".into(),
            duration_ms: 2000,
            bytes: 262144,
        };
        assert_eq!(
            start_sample(State(obs.clone()), origin(), Json(request.clone()))
                .await
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        let headers = issue_session(&routes, origin()).await;
        let mut without_csrf = headers.clone();
        without_csrf.remove("x-switchboard-csrf");
        assert_eq!(
            start_sample(State(obs.clone()), without_csrf, Json(request.clone()))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        let mut oversized = request.clone();
        oversized.bytes = MAX_BYTES + 1;
        assert_eq!(
            start_sample(State(obs.clone()), headers.clone(), Json(oversized))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
        let owner = obs
            .browser_auth()
            .authorize_request(&headers, true)
            .unwrap();
        let (cancel, mut cancelled) = watch::channel(false);
        obs.0.samples.lock().push_back(Sample {
            owner: owner.to_owned(),
            peer: peer.parse().unwrap(),
            result: SampleResult {
                id: "active".into(),
                peer: peer.into(),
                kind: request.kind.clone(),
                state: "running",
                completed_bytes: 0,
                elapsed_ns: None,
                rtt_ns: None,
                error: None,
            },
            cancel,
            ended: None,
        });
        for peer in [peer, alias] {
            let alias_request = SampleRequest {
                peer: peer.into(),
                ..request.clone()
            };
            assert_eq!(
                start_sample(State(obs.clone()), headers.clone(), Json(alias_request))
                    .await
                    .unwrap_err()
                    .0,
                StatusCode::TOO_MANY_REQUESTS
            );
        }
        let sample_action = |id: &str, headers: &HeaderMap, method| {
            sample_by_id(
                State(obs.clone()),
                Path(id.to_owned()),
                headers.clone(),
                method,
            )
        };
        let active = |headers: &HeaderMap, method| sample_action("active", headers, method);
        assert!(active(&HeaderMap::new(), Method::GET).await.is_err());
        let other_headers = issue_session(&routes, origin()).await;
        for method in [Method::GET, Method::DELETE] {
            assert_eq!(
                active(&other_headers, method).await.unwrap_err().0,
                StatusCode::NOT_FOUND
            );
        }
        assert!(!*cancelled.borrow());
        assert_eq!(
            active(&headers, Method::GET).await.unwrap().status(),
            StatusCode::OK
        );
        let anonymous = get_authorization(&routes, origin()).await;
        let anonymous_value = response_json(anonymous).await;
        assert_eq!(anonymous_value["authorized"], false);
        assert!(anonymous_value["csrf_token"].is_null());
        active(&headers, Method::DELETE).await.unwrap();
        cancelled.changed().await.unwrap();
        assert!(*cancelled.borrow());
        let response = start_sample(
            State(obs.clone()),
            headers.clone(),
            Json(SampleRequest {
                peer: iroh::SecretKey::generate().public().to_string(),
                kind: "echo".into(),
                duration_ms: 1,
                bytes: 0,
            }),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let value = response_json(response).await;
        let sample_id = value["id"].as_str().unwrap();
        assert_eq!(
            sample_action(sample_id, &headers, Method::GET)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        sample_action(sample_id, &headers, Method::DELETE)
            .await
            .unwrap();
        obs.0.samples.lock()[0].ended = Some(Instant::now() - Duration::from_secs(60));
        assert_eq!(
            active(&headers, Method::DELETE).await.unwrap_err().0,
            StatusCode::NOT_FOUND
        );
    });
}

#[test]
fn cancelling_live_responder_and_mid_upload_disconnect_release_permit() {
    run!(|obs| async move {
        let (mut client, server) = tokio::io::duplex(128);
        let (mut recv, mut send) = tokio::io::split(server);
        let mut responder = Box::pin(obs.respond(upload_request(5000), &mut recv, &mut send));
        tokio::select! {
            result=&mut responder => panic!("responder finished before cancellation: {result:?}"),
            ready=read_frame(&mut client) => assert_eq!(ready.unwrap(),Some(Frame::Ready)),
        }
        assert_eq!(obs.0.responder_slots.available_permits(), 0);
        drop(responder);
        assert_eq!(obs.0.responder_slots.available_permits(), 1);
        drop(client);

        let (mut client, server) = tokio::io::duplex(128);
        let (mut recv, mut send) = tokio::io::split(server);
        let responder = obs.respond(upload_request(5000), &mut recv, &mut send);
        let disconnect = async move {
            assert_eq!(read_frame(&mut client).await.unwrap(), Some(Frame::Ready));
            write_frame(&mut client, &Frame::Echo(17)).await.unwrap();
            assert_eq!(
                read_frame(&mut client).await.unwrap(),
                Some(Frame::EchoReply(17))
            );
            client.write_all(&[0; 8]).await.unwrap();
            drop(client);
        };
        let (result, ()) = tokio::join!(responder, disconnect);
        assert!(result.is_err());
        assert_eq!(obs.0.responder_slots.available_permits(), 1);
    });
}

#[test]
fn passive_tick_never_dials_an_empty_fleet() {
    run!(|obs| async move {
        let snapshot = obs.snapshots(1, 1);
        assert_eq!(snapshot[0].1["rows"], json!([]));
        obs.tick_passive_echo();
        let passive = obs.0.passive.lock();
        assert!(passive.outstanding.is_empty());
        assert!(passive.last_admission.is_none());
        assert!(obs.0.driver.transport_observer().snapshot().is_empty());
    });
}

#[test]
fn auxiliary_probe_requires_telemetry_not_admission_alone() {
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let access = switchboard::access::Access::in_memory(node, [(peer, BTreeSet::new())]);
    assert!(!super::auxiliary_allowed(&access, &peer));
    access
        .grant(peer, Some(BTreeSet::from([Capability::Telemetry])), None)
        .unwrap();
    assert!(super::auxiliary_allowed(&access, &peer));
}
