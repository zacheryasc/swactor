use std::io::Write;
use std::net::{SocketAddr, SocketAddrV4};
use std::os::fd::OwnedFd;
use std::time::Duration;

use axum::http::{HeaderMap, header};
use dashboard::{DashboardConfig, DashboardHandle, DashboardPlugin};
use iroh::address_lookup::memory::MemoryLookup;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde_json::{Value, json};
use switchboard::{browser_auth::BrowserAuth, machine_control};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::{
    CALL, Call, Client, Connection, Endpoint, EndpointAddr, ExecEvent, FixtureClock, Id, Ipv4Addr,
    Observed, OpenFlags, Operation, Outcome, Path, Phase, PublicKey, RAM, Request, Response, STORE,
    TaskSpawner, WORKSPACE, address, create, endpoint, key, observed, phase, systemctl, tick, wire,
};

#[path = "http/exec_contract.rs"]
mod exec_contract;
#[path = "http/overload.rs"]
mod overload;

const HTTP_CALL: Duration = Duration::from_secs(8);
const AUTHORIZATION: &str = "/api/switchboard/authorization";
const EXACT_RAM: i64 = (1_i64 << 53) + 3;

pub(super) async fn contract(
    clock: &FixtureClock,
    tasks: &TaskSpawner,
    operator: &Endpoint,
    client: &Client,
    member: &EndpointAddr,
    enrolled: &Endpoint,
    cgroup: &Path,
) {
    let relay = endpoint(key(), &[wire::ALPN]).await;
    let selected = address(&relay);
    operator
        .address_lookup()
        .unwrap()
        .add(MemoryLookup::from_endpoint_info([
            member.clone(),
            selected.clone(),
        ]));
    enrolled
        .address_lookup()
        .unwrap()
        .add(MemoryLookup::from_endpoint_info([member.clone()]));
    let auth = BrowserAuth::new(true);
    let before = observed(cgroup);
    let session = {
        let browser = dashboard(Ipv4Addr::LOCALHOST, &auth, client, clock, tasks).await;
        let session = browser.authorize().await;
        no_machine_session(clock, &relay, denials(&browser, &session, selected.id)).await;
        session
    };
    {
        let browser = dashboard(Ipv4Addr::UNSPECIFIED, &auth, client, clock, tasks).await;
        no_machine_session(clock, &relay, async {
            let mut headers = browser.headers(Some(&session));
            browser
                .request(
                    "POST",
                    &path(selected.id, "instances"),
                    &headers,
                    Some(&create_body("http-nonloopback")),
                )
                .await
                .expect_code(403, "forbidden");
            browser
                .request("GET", &path(selected.id, "resources"), &headers, None)
                .await
                .expect_code(403, "forbidden");
            headers.insert("x-switchboard-authorize", "1".parse().unwrap());
            browser
                .request("POST", AUTHORIZATION, &headers, Some(&json!({})))
                .await
                .expect_status(403);
        })
        .await;
    }
    let wrong_operator = Client::new(enrolled.clone(), enrolled.id(), clock.0.clone()).unwrap();
    {
        let browser = dashboard(Ipv4Addr::LOCALHOST, &auth, &wrong_operator, clock, tasks).await;
        let session = browser.authorize().await;
        browser
            .request(
                "POST",
                &path(member.id, "instances"),
                &browser.headers(Some(&session)),
                Some(&create_body("http-member-denied")),
            )
            .await
            .expect_code(403, "member_unauthorized");
    }
    assert_eq!(observed(cgroup), before);
    println!(
        "P04 HTTP: local policy denied requests without a machine session; a valid browser session could not override installed-member Iroh authorization"
    );

    {
        let browser = dashboard(Ipv4Addr::LOCALHOST, &auth, client, clock, tasks).await;
        let session = browser.authorize().await;
        let headers = browser.headers(Some(&session));
        let after_denials = observed(cgroup);
        no_machine_session(clock, &relay, async {
            let reply = browser
                .raw_request("POST", &path(selected.id, "instances"), &headers, b"{", 100)
                .await
                .expect_code(504, "deadline");
            assert!(
                reply.get("resolution").is_none(),
                "pre-submission deadline was made ambiguous"
            );
        })
        .await;
        assert_eq!(observed(cgroup), after_denials);
        println!(
            "P03 HTTP: stalled body exhausted the pre-submission budget without a machine session"
        );
        resources(&browser, &headers, client, member, &relay, cgroup).await;
        let fault_relay = FaultRelay {
            endpoint: &relay,
            operator: operator.id(),
            upstream: client,
            member,
        };
        for cut in [Cut::BeforeForward, Cut::AfterCommit, Cut::AfterSetup] {
            ambiguous_create(&browser, &headers, &fault_relay, cgroup, cut).await;
        }
        exec_contract::contract(&browser, &headers, &fault_relay, cgroup).await;
        overload::contract(&browser, &headers, client, member, cgroup).await;
        overload::iroh(&browser, client, member, operator, cgroup).await;
        overload::sustained_dispatch(&browser, &headers, client, member, operator, cgroup).await;
    }
    println!(
        "P03 HTTP: three Create deadline cuts, one explicit original-token replay each on new sessions, one durable setup per token, and verified native cleanup"
    );
}

async fn dashboard<'a>(
    bind: Ipv4Addr,
    auth: &BrowserAuth,
    client: &Client,
    clock: &'a FixtureClock,
    tasks: &TaskSpawner,
) -> Browser<'a> {
    let dashboard = DashboardHandle::new(DashboardConfig {
        bind: bind.into(),
        port: 0,
        ..Default::default()
    });
    let routes = auth.routes().merge(machine_control::routes(
        auth.clone(),
        Some(client.clone()),
        clock.0.clone(),
        None,
    ));
    dashboard.spawn_with_plugins(tasks, vec![DashboardPlugin::new(routes)]);
    let bound = clock
        .fuse(CALL, dashboard.wait_until_ready())
        .await
        .unwrap()
        .unwrap();
    auth.set_dashboard_address(bound);
    Browser {
        clock,
        address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, bound.port()).into(),
        dashboard,
    }
}

struct Browser<'a> {
    clock: &'a FixtureClock,
    address: SocketAddr,
    dashboard: DashboardHandle,
}

impl Drop for Browser<'_> {
    fn drop(&mut self) {
        self.dashboard.shutdown();
    }
}

struct Session {
    cookie: String,
    csrf: String,
}

impl Browser<'_> {
    fn headers(&self, session: Option<&Session>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, self.address.to_string().parse().unwrap());
        headers.insert(
            header::ORIGIN,
            format!("http://{}", self.address).parse().unwrap(),
        );
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        if let Some(session) = session {
            headers.insert(header::COOKIE, session.cookie.parse().unwrap());
            headers.insert("x-switchboard-csrf", session.csrf.parse().unwrap());
        }
        headers
    }

    async fn authorize(&self) -> Session {
        let mut headers = self.headers(None);
        headers.insert("x-switchboard-authorize", "1".parse().unwrap());
        let response = self
            .request("POST", AUTHORIZATION, &headers, Some(&json!({})))
            .await;
        let cookie = response.headers[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned();
        assert!(cookie.starts_with("switchboard_session="));
        assert!(
            !response
                .headers
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
        let value = response.json(200);
        assert_eq!(value["authorized"], true);
        Session {
            cookie,
            csrf: text(&value["csrf_token"]).into(),
        }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        headers: &HeaderMap,
        body: Option<&Value>,
    ) -> Reply {
        let body = body
            .map(|body| serde_json::to_vec(body).unwrap())
            .unwrap_or_default();
        self.raw_request(method, path, headers, &body, body.len())
            .await
    }

    async fn raw_request(
        &self,
        method: &str,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        len: usize,
    ) -> Reply {
        let bytes = self
            .clock
            .fuse(HTTP_CALL, async {
                let mut stream = self.open_request(method, path, headers, body, len).await;
                let mut response = Vec::new();
                stream.read_to_end(&mut response).await.unwrap();
                response
            })
            .await
            .unwrap_or_else(|_| panic!("HTTP fixture deadline: {method} {path}"));
        let boundary = bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .expect("HTTP response headers");
        let mut lines = std::str::from_utf8(&bytes[..boundary])
            .unwrap()
            .split("\r\n");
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
                    value.trim().parse().unwrap(),
                )
            })
            .collect();
        Reply {
            status,
            headers,
            body: bytes[boundary + 4..].to_vec(),
            route: format!("{method} {path}"),
        }
    }

    async fn open_request(
        &self,
        method: &str,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        len: usize,
    ) -> TcpStream {
        let mut request = Vec::new();
        write!(
            request,
            "{method} {path} HTTP/1.1\r\nConnection: close\r\nContent-Length: {len}\r\n"
        )
        .unwrap();
        for (name, value) in headers {
            write!(request, "{name}: {}\r\n", value.to_str().unwrap()).unwrap();
        }
        request.extend_from_slice(b"\r\n");
        request.extend_from_slice(body);
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        stream.write_all(&request).await.unwrap();
        stream
    }
}

struct Reply {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
    route: String,
}

impl Reply {
    fn expect_status(&self, status: u16) {
        assert_eq!(
            self.status,
            status,
            "{}: {}",
            self.route,
            String::from_utf8_lossy(&self.body)
        );
    }

    fn json(self, status: u16) -> Value {
        self.expect_status(status);
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "{}: {error}: {}",
                self.route,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    fn expect_code(self, status: u16, code: &str) -> Value {
        let value = self.json(status);
        assert_eq!(value["code"], code, "{value}");
        value
    }
}

fn path(node: PublicKey, suffix: &str) -> String {
    format!("/api/switchboard/machine/members/{node}/{suffix}")
}

fn text(value: &Value) -> &str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("expected JSON string, got {value}"))
}

fn id_hex(id: Id) -> String {
    format!("{:032x}", u128::from_be_bytes(id))
}

fn create_body(token: &str) -> Value {
    json!({"token": token, "rootfs": "fixture", "cores": 1, "ram": RAM.to_string(), "workspace": WORKSPACE.to_string()})
}

async fn no_machine_session(
    clock: &FixtureClock,
    peer: &Endpoint,
    scenario: impl Future<Output = ()>,
) {
    let incoming = peer.accept();
    tokio::pin!(incoming);
    tokio::select! {
        biased;
        _ = &mut incoming => panic!("request unexpectedly reached fixture machine endpoint"),
        () = scenario => {},
    }
    assert!(
        clock
            .fuse(Duration::from_millis(200), incoming)
            .await
            .is_err(),
        "late machine session"
    );
}

async fn denials(browser: &Browser<'_>, session: &Session, node: PublicKey) {
    let create = path(node, "instances");
    let resources = path(node, "resources");
    let offer = path(node, "offer");
    let terminate = path(node, &format!("instances/{}/terminate", id_hex([0; 16])));
    let body = create_body("http-policy-denied");
    browser
        .request("GET", &resources, &browser.headers(None), None)
        .await
        .expect_code(401, "unauthorized");
    browser
        .request("POST", &create, &browser.headers(None), Some(&body))
        .await
        .expect_code(401, "unauthorized");
    for (name, value, status, code) in [
        (
            "cookie",
            Some("switchboard_session=not-issued"),
            401,
            "unauthorized",
        ),
        ("origin", None, 403, "forbidden"),
        ("origin", Some("http://foreign.invalid"), 403, "forbidden"),
        ("host", Some("forged.invalid"), 403, "forbidden"),
        ("x-switchboard-csrf", None, 403, "forbidden"),
        ("x-switchboard-csrf", Some("incorrect"), 403, "forbidden"),
        ("content-type", Some("text/plain"), 415, "content_type"),
    ] {
        let mut headers = browser.headers(Some(session));
        if let Some(value) = value {
            headers.insert(name, value.parse().unwrap());
        } else {
            headers.remove(name);
        }
        browser
            .request("POST", &create, &headers, Some(&body))
            .await
            .expect_code(status, code);
    }
    let mut headers = browser.headers(Some(session));
    headers.insert(header::HOST, "forged.invalid".parse().unwrap());
    browser
        .request("GET", &resources, &headers, None)
        .await
        .expect_code(403, "forbidden");
    let headers = browser.headers(Some(session));
    for (route, body) in [
        (&create, body),
        (
            &offer,
            json!({"expected":"0","ram":"0","workspace":"0","pool":null,"cores":[]}),
        ),
        (&terminate, json!({})),
    ] {
        browser
            .request("GET", route, &headers, Some(&body))
            .await
            .expect_status(405);
    }
}

async fn resources(
    browser: &Browser<'_>,
    actions: &HeaderMap,
    client: &Client,
    member: &EndpointAddr,
    relay: &Endpoint,
    cgroup: &Path,
) {
    let node = member.id;
    let expected_node = node.to_string();
    let route = path(node, "resources");
    let mut reads = actions.clone();
    reads.remove(header::ORIGIN);
    reads.remove("x-switchboard-csrf");
    let initial = browser.request("GET", &route, &reads, None).await.json(200);
    assert_eq!(initial["node"], expected_node);
    assert_eq!(initial["page"]["kind"], "summary");
    assert_eq!(
        initial["page"]["offered_ram"],
        ((1_i64 << 53) + 1).to_string()
    );
    let snapshot = text(&initial["snapshot"]);
    let topology_route = format!("{route}?section=topology&at={snapshot}&offset=0");
    let topology = browser
        .request("GET", &topology_route, &reads, None)
        .await
        .json(200);
    assert_eq!(
        (&topology["node"], &topology["revision"]),
        (&initial["node"], &initial["revision"])
    );
    assert_eq!(topology["page"]["kind"], "topology");
    let cores: Vec<_> = topology["page"]["cores"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["eligible"] == true)
        .take(2)
        .map(|row| row["identity"].clone())
        .collect();
    assert_eq!(cores.len(), 2);
    let offer = json!({
        "expected": initial["offer_revision"], "ram": EXACT_RAM.to_string(),
        "workspace": (2 * WORKSPACE).to_string(), "pool": initial["page"]["capacity"]["pool"], "cores": cores,
    });
    let offer_route = path(node, "offer");
    let updated = browser
        .request("PUT", &offer_route, actions, Some(&offer))
        .await
        .json(200);
    assert_eq!(updated["node"], expected_node);
    let revision = text(&updated["revision"]);
    assert_eq!(
        revision.parse::<i64>().unwrap(),
        text(&initial["offer_revision"]).parse::<i64>().unwrap() + 1
    );
    let after_offer = observed(cgroup);
    let conflict = browser
        .request("PUT", &offer_route, actions, Some(&offer))
        .await
        .expect_code(409, "conflict");
    assert_eq!(conflict["revision"], revision);
    browser
        .request(
            "GET",
            &format!("{route}?section=offered&at={snapshot}&offset=0"),
            &reads,
            None,
        )
        .await
        .expect_code(409, "conflict");
    let other = format!(
        "{}?section=topology&at={snapshot}&offset=0",
        path(relay.id(), "resources")
    );
    no_machine_session(browser.clock, relay, async {
        browser
            .request("GET", &other, &reads, None)
            .await
            .expect_code(400, "invalid");
    })
    .await;
    assert_eq!(observed(cgroup), after_offer);
    let before_refresh = browser.request("GET", &route, &reads, None).await.json(200);
    let refreshed = browser
        .request("POST", &route, actions, Some(&json!({})))
        .await
        .json(200);
    assert_eq!(refreshed, json!({"node": expected_node, "refreshed": true}));
    let summary = browser.request("GET", &route, &reads, None).await.json(200);
    assert_eq!(summary["offer_revision"], revision);
    assert_eq!(summary["page"]["offered_ram"], EXACT_RAM.to_string());
    assert_eq!(
        summary["revision"]["state"],
        before_refresh["revision"]["state"]
    );
    assert!(snapshot_seq(&summary) > snapshot_seq(&before_refresh));
    let stale = format!(
        "{route}?section=offered&at={}",
        text(&before_refresh["snapshot"])
    );
    browser
        .request("GET", &stale, &reads, None)
        .await
        .expect_code(409, "conflict");
    let offered_route = format!(
        "{route}?section=offered&at={}&offset=0",
        text(&summary["snapshot"])
    );
    let offered = browser
        .request("GET", &offered_route, &reads, None)
        .await
        .json(200);
    assert_eq!(offered["page"]["kind"], "offered");
    assert_eq!(offered["page"]["cores"], offer["cores"]);

    let token = "http-direct-create";
    let created = browser
        .request(
            "POST",
            &path(node, "instances"),
            actions,
            Some(&create_body(token)),
        )
        .await
        .json(202);
    let id = text(&created["id"]);
    assert_eq!(
        created,
        json!({"node": expected_node, "id": id, "phase": "pending", "replay": false, "token": token})
    );
    let running = wait_phase(browser, &reads, node, id, "running").await;
    assert_eq!(running["ram"], RAM.to_string());
    assert_eq!(running["workspace"], WORKSPACE.to_string());
    let summary = browser.request("GET", &route, &reads, None).await.json(200);
    let held_route = format!("{route}?section=held&at={}", text(&summary["snapshot"]));
    let held = browser
        .request("GET", &held_route, &reads, None)
        .await
        .json(200);
    assert_eq!(held["page"]["kind"], "held");
    assert_eq!(held["page"]["instance"]["id"], id);
    let beyond = browser
        .request("GET", &format!("{held_route}&after={id}"), &reads, None)
        .await
        .json(200);
    assert!(beyond["page"]["instance"].is_null());
    assert_running_allocation(&after_offer, &observed(cgroup));
    live_cursor(browser, &reads, client, member, &summary, &running).await;
    terminate(browser, actions, node, id, cgroup).await;
    println!(
        "P05 HTTP: full member identity, node-bound resource cursor, stale snapshots and offer conflicts, and exact decimal bytes above 2^53"
    );
}

fn snapshot_seq(summary: &Value) -> u64 {
    text(&summary["revision"]["snapshot_seq"]).parse().unwrap()
}

async fn live_cursor(
    browser: &Browser<'_>,
    reads: &HeaderMap,
    client: &Client,
    member: &EndpointAddr,
    idle: &Value,
    running: &Value,
) {
    let id = text(&running["id"]);
    let instance_route = path(member.id, &format!("instances/{id}"));
    let resources_route = path(member.id, "resources");
    let held = |view: &Value| {
        format!(
            "{resources_route}?section=held&at={}",
            text(&view["snapshot"])
        )
    };
    assert_eq!(running["exec_busy"], false);
    assert_eq!(running["snapshot_seq"], idle["revision"]["snapshot_seq"]);
    let Call::Exec(mut exec) = client
        .call(
            member.clone(),
            Operation::Exec {
                id: u128::from_str_radix(id, 16).unwrap().to_be_bytes(),
                argv: vec!["/exec-probe".into(), "hold".into()],
            },
            CALL,
        )
        .await
        .unwrap()
    else {
        panic!("missing live Exec witness");
    };
    assert_eq!(
        browser
            .clock
            .fuse(CALL, exec.next())
            .await
            .unwrap()
            .unwrap(),
        Some(ExecEvent::Stdout(b"in-flight\n".to_vec()))
    );
    let busy = browser
        .request("GET", &instance_route, reads, None)
        .await
        .json(200);
    assert_eq!(busy["exec_busy"], true);
    let active = browser
        .request("GET", &resources_route, reads, None)
        .await
        .json(200);
    assert_eq!(busy["snapshot_seq"], active["revision"]["snapshot_seq"]);
    assert!(snapshot_seq(&active) > snapshot_seq(idle));
    for field in ["store", "epoch", "state", "host"] {
        assert_eq!(
            active["revision"][field], idle["revision"][field],
            "{field} changed during Exec admission"
        );
    }
    browser
        .request("GET", &held(idle), reads, None)
        .await
        .expect_code(409, "conflict");
    let fresh = browser
        .request("GET", &held(&active), reads, None)
        .await
        .json(200);
    assert_eq!(fresh["page"]["instance"]["id"], id);
    assert_eq!(fresh["snapshot"], active["snapshot"]);

    drop(exec);
    let settled = browser
        .clock
        .fuse(CALL, async {
            loop {
                let state = browser
                    .request("GET", &instance_route, reads, None)
                    .await
                    .json(200);
                assert_eq!(state["phase"], "running");
                if state["exec_busy"] == false {
                    break state;
                }
                tick(browser.clock).await;
            }
        })
        .await
        .expect("Exec lease did not settle after disconnect");
    let final_view = browser
        .request("GET", &resources_route, reads, None)
        .await
        .json(200);
    assert_eq!(
        final_view["revision"]["snapshot_seq"],
        settled["snapshot_seq"]
    );
    assert!(snapshot_seq(&final_view) > snapshot_seq(&active));
    assert_eq!(final_view["revision"]["state"], idle["revision"]["state"]);
    browser
        .request("GET", &held(&active), reads, None)
        .await
        .expect_code(409, "conflict");
    println!(
        "P05 HTTP live cursor: Exec lease admission and settlement invalidated held pages with no durable change"
    );
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    BeforeForward,
    AfterCommit,
    AfterSetup,
}

/// Dampen only the workspace owner long enough to observe ledger commit before
/// any native allocation. The VM's root controller owns the process tree.
struct PausedWorkspace(OwnedFd);

impl PausedWorkspace {
    async fn new(clock: &FixtureClock) -> Self {
        let value = systemctl(&[
            "show",
            "-p",
            "MainPID",
            "--value",
            "switchboard-machine-workspace.service",
        ]);
        let pid = Pid::from_raw(value.trim().parse().unwrap()).unwrap();
        let guard = Self(pidfd_open(pid, PidfdFlags::empty()).unwrap());
        pidfd_send_signal(&guard.0, Signal::STOP).unwrap();
        clock
            .fuse(CALL, async {
                loop {
                    let status =
                        std::fs::read_to_string(format!("/proc/{}/status", pid.as_raw_pid()))
                            .unwrap();
                    if status.lines().any(|line| line.starts_with("State:\tT")) {
                        break;
                    }
                    tick(clock).await;
                }
            })
            .await
            .expect("fixture workspace owner did not stop");
        guard
    }
}

impl Drop for PausedWorkspace {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(&self.0, Signal::CONT);
    }
}

// Only this fixture identity is selected by the browser for the fault cases.
// Its sole upstream is the installed member, authenticated by the real client.
struct FaultRelay<'a> {
    endpoint: &'a Endpoint,
    operator: PublicKey,
    upstream: &'a Client,
    member: &'a EndpointAddr,
}

async fn ambiguous_create(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    relay: &FaultRelay<'_>,
    cgroup: &Path,
    cut: Cut,
) {
    let token = match cut {
        Cut::BeforeForward => "http-cut-before-forward",
        Cut::AfterCommit => "http-cut-after-commit",
        Cut::AfterSetup => "http-cut-after-setup",
    };
    let route = path(relay.endpoint.id(), "instances");
    let expected_node = relay.endpoint.id().to_string();
    let body = create_body(token);
    let before = observed(cgroup);
    assert!(token_row(token).is_none());
    let relay_once = async {
        let (connection, mut send, request) = relay.receive(token).await;
        let mut committed = None;
        no_machine_session(browser.clock, relay.endpoint, async {
            if !matches!(cut, Cut::BeforeForward) {
                let paused = if matches!(cut, Cut::AfterCommit) {
                    Some(PausedWorkspace::new(browser.clock).await)
                } else {
                    None
                };
                let result = relay.forward(&request).await;
                let Outcome::Created {
                    id,
                    phase: Phase::Pending,
                    replay: false,
                } = result
                else {
                    panic!("no initial Create ACK: {result:?}");
                };
                committed = Some(id);
                if let Some(paused) = paused {
                    assert_eq!(token_row(token), Some((id, "pending".into(), 1)));
                    let owned = observed(cgroup);
                    assert_eq!(
                        owned.member,
                        (
                            before.member.0 + 1,
                            before.member.1 + 1,
                            before.member.2 + 1
                        )
                    );
                    assert_eq!(owned.workspace, before.workspace);
                    assert!(
                        owned.backing.is_empty()
                            && owned.mounts.is_empty()
                            && owned.leaves.is_empty()
                            && owned.loops.is_empty()
                    );
                    drop(paused);
                }
                if matches!(cut, Cut::AfterSetup) {
                    phase(
                        relay.upstream,
                        relay.member,
                        browser.clock,
                        id,
                        Phase::Running,
                    )
                    .await;
                    wire::write_response(
                        &mut send,
                        &Response {
                            key: request.key,
                            result,
                        },
                    )
                    .await
                    .unwrap();
                }
            }
            // Do not drop the send stream (which sends FIN) until the caller
            // closes: the response deadline, not an EOF, ends the HTTP call.
            let _ = connection.closed().await;
        })
        .await;
        (request.key, committed)
    };
    let (response, (original, committed)) = browser
        .clock
        .fuse(HTTP_CALL, async {
            tokio::join!(
                browser.request("POST", &route, headers, Some(&body)),
                relay_once
            )
        })
        .await
        .unwrap_or_else(|_| panic!("fixture did not complete Create cut {cut:?}"));
    let unknown = response.expect_code(504, "outcome_unknown");
    assert_eq!(
        unknown["resolution"],
        json!({"node": expected_node, "token": token})
    );
    let running = if let Some(id) = committed {
        wait_phase(browser, headers, relay.member.id, &id_hex(id), "running").await;
        assert_eq!(token_row(token), Some((id, "running".into(), 1)));
        let running = observed(cgroup);
        assert_running_allocation(&before, &running);
        Some(running)
    } else {
        assert!(token_row(token).is_none());
        assert_eq!(observed(cgroup), before);
        None
    };

    let relay_replay = async {
        let (connection, mut send, request) = relay.receive(token).await;
        assert_ne!(
            request.key.request, original.request,
            "replay did not have a fresh request identity"
        );
        let result = relay.forward(&request).await;
        let Outcome::Created { id, replay, .. } = result else {
            panic!("no Create resolution: {result:?}");
        };
        assert_eq!(replay, committed.is_some());
        if let Some(committed) = committed {
            assert_eq!(id, committed);
        }
        wire::write_response(
            &mut send,
            &Response {
                key: request.key,
                result,
            },
        )
        .await
        .unwrap();
        send.finish().unwrap();
        let _ = connection.closed().await;
        id
    };
    let (response, resolved) = browser
        .clock
        .fuse(HTTP_CALL, async {
            tokio::join!(
                browser.request("POST", &route, headers, Some(&body)),
                relay_replay
            )
        })
        .await
        .unwrap();
    let receipt = response.json(if committed.is_some() { 200 } else { 202 });
    let id = id_hex(resolved);
    assert_eq!(
        receipt,
        json!({
            "node": expected_node, "id": id, "phase": if committed.is_some() { "running" } else { "pending" },
            "replay": committed.is_some(), "token": token,
        })
    );
    wait_phase(browser, headers, relay.member.id, &id, "running").await;
    assert_eq!(token_row(token), Some((resolved, "running".into(), 1)));
    let current = observed(cgroup);
    if let Some(running) = running {
        assert_eq!(current, running);
    } else {
        assert_running_allocation(&before, &current);
    }
    terminate(browser, headers, relay.member.id, &id, cgroup).await;
    assert_eq!(token_row(token), Some((resolved, "terminated".into(), 1)));
}

impl FaultRelay<'_> {
    async fn receive(
        &self,
        token: &str,
    ) -> (
        iroh::endpoint::Connection,
        iroh::endpoint::SendStream,
        Request,
    ) {
        let connection = self.endpoint.accept().await.unwrap().await.unwrap();
        assert_eq!(connection.remote_id(), self.operator);
        assert_eq!(connection.alpn(), wire::ALPN);
        let (send, mut recv) = connection.accept_bi().await.unwrap();
        let request = wire::read_request(&mut recv).await.unwrap();
        assert_eq!(
            AsyncReadExt::read(&mut recv, &mut [0]).await.unwrap(),
            0,
            "expected request FIN"
        );
        assert_eq!(request.key.member, *self.endpoint.id().as_bytes());
        assert_eq!(request.operation, create(token));
        (connection, send, request)
    }

    async fn forward(&self, request: &Request) -> Outcome {
        let budget = Duration::from_millis(u64::from(request.remaining_ms));
        match self
            .upstream
            .call(self.member.clone(), request.operation.clone(), budget)
            .await
            .unwrap()
        {
            Call::Response(result) => result,
            Call::Exec(_) => panic!("relay only forwards a fixture Create"),
        }
    }
}

fn token_row(token: &str) -> Option<(Id, String, i64)> {
    use rusqlite::OptionalExtension;
    let ledger = Connection::open_with_flags(STORE, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    ledger.query_row(
        "SELECT id, phase, (SELECT count(*) FROM native_operations WHERE instance_id = instances.id AND kind = 'setup') FROM instances WHERE token = ?1",
        [token], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional().unwrap()
}

fn assert_running_allocation(before: &Observed, running: &Observed) {
    assert_eq!(
        running.member,
        (
            before.member.0 + 1,
            before.member.1 + 1,
            before.member.2 + 1
        )
    );
    assert_eq!(running.workspace, before.workspace + 1);
    assert_eq!(
        (
            running.backing.len(),
            running.mounts.len(),
            running.leaves.len(),
            running.loops.lines().count()
        ),
        (1, 1, 1, 1)
    );
}

async fn wait_phase(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    node: PublicKey,
    id: &str,
    expected: &str,
) -> Value {
    let route = path(node, &format!("instances/{id}"));
    browser
        .clock
        .fuse(CALL, async {
            loop {
                let status = browser
                    .request("GET", &route, headers, None)
                    .await
                    .json(200);
                assert_eq!(status["node"], node.to_string());
                assert_eq!(status["id"], id);
                if status["phase"] == expected {
                    return status;
                }
                tick(browser.clock).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{node} instance {id} did not reach {expected}"))
}

async fn terminate(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    node: PublicKey,
    id: &str,
    cgroup: &Path,
) {
    let route = path(node, &format!("instances/{id}/terminate"));
    let reply = browser
        .request("POST", &route, headers, Some(&json!({})))
        .await
        .json(202);
    assert_eq!(reply["node"], node.to_string());
    assert_eq!(reply["id"], id);
    assert_eq!(reply["phase"], "shutting_down");
    wait_phase(browser, headers, node, id, "terminated").await;
    let cleaned = observed(cgroup);
    assert_eq!(cleaned.member.1, 0);
    assert!(
        cleaned.backing.is_empty()
            && cleaned.mounts.is_empty()
            && cleaned.leaves.is_empty()
            && cleaned.loops.is_empty()
    );
}
