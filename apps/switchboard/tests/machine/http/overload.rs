use std::fs;
use std::time::Instant;

use futures_util::future::join_all;
use iroh::endpoint::{Connection as Peer, ConnectionError, RecvStream, SendStream};
use switchboard::machine::wire::{Code, ExecEnd, Key};

use super::super::{JOURNAL, MEMBER};
use super::exec_contract::ExecResponse;
use super::*;

const HTTP_EXEC: usize = 8;
const IROH_HEADERS: usize = 16;
const IROH_EXEC: usize = 8;
const IROH_STATUS: usize = 8;
const IROH_TEARDOWN: usize = 8;
const SERVICE_EXEC: usize = 16;
const HTTP_BURST: usize = 4;
const CONTROL: Duration = Duration::from_secs(2);
const RECOVERY: Duration = Duration::from_secs(4);
const NATIVE: Duration = Duration::from_secs(5);
const INCOMPLETE: Duration = Duration::from_secs(6);
const PRESSURE_WINDOW: Duration = Duration::from_millis(200);
const LEASE_MIN: Duration = Duration::from_millis(4500);
const HEADER_OBSERVATION: Duration = Duration::from_millis(100);
const DISPATCH_PERIOD: Duration = Duration::from_millis(200);
const DISPATCH_ROUNDS: u32 = 27;
const DISPATCH_WINDOW_LIMIT: Duration = Duration::from_secs(8);
const CONTINUE: &[u8; 25] = b"HTTP/1.1 100 Continue\r\n\r\n";
const RECORD: &[u8] = br#"{"argv":["/exec-probe","record"]}"#;
const QUIET: &[u8] = br#"{"argv":["/exec-probe","quiet"]}"#;

// Sampled process ceilings above a warmed baseline, not production quotas or
// claims about unsampled peaks. Count both ends of the fixture's HTTP sockets.
const ALLOWANCE: Usage = Usage {
    fds: 48,
    threads: 4,
    rss_kib: 32 * 1024,
};
const RECOVERED_FDS: usize = 6;
const WORKSPACE_UNIT: &str = "switchboard-machine-workspace.service";

#[derive(Clone, Copy, Debug)]
struct Usage {
    fds: usize,
    threads: usize,
    rss_kib: usize,
}

impl Usage {
    fn read(pid: u32) -> Self {
        let proc = format!("/proc/{pid}");
        let status = fs::read_to_string(format!("{proc}/status")).unwrap();
        let number = |field| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(field))
                .unwrap()
                .split_ascii_whitespace()
                .next()
                .unwrap()
                .parse()
                .unwrap()
        };
        Self {
            fds: fs::read_dir(format!("{proc}/fd")).unwrap().count(),
            threads: number("Threads:"),
            rss_kib: number("VmRSS:"),
        }
    }

    fn observe(&mut self, pid: u32, base: Self) -> Self {
        let current = Self::read(pid);
        self.fds = self.fds.max(current.fds);
        self.threads = self.threads.max(current.threads);
        self.rss_kib = self.rss_kib.max(current.rss_kib);
        assert!(
            self.fds <= base.fds + ALLOWANCE.fds
                && self.threads <= base.threads + ALLOWANCE.threads
                && self.rss_kib <= base.rss_kib + ALLOWANCE.rss_kib,
            "PID {pid}: base={base:?}, sampled peak={self:?}, allowed delta={ALLOWANCE:?}"
        );
        current
    }
}

struct NativeEvidence {
    units: [String; 2],
    epochs: [i64; 2],
    pids: [u32; 3],
    base: [Usage; 3],
    peak: [Usage; 3],
}

impl NativeEvidence {
    fn units() -> [String; 2] {
        [MEMBER, WORKSPACE_UNIT].map(|unit| {
            systemctl(&[
                "show",
                "-p",
                "MainPID",
                "-p",
                "NRestarts",
                "-p",
                "ExecMainStartTimestampMonotonic",
                unit,
            ])
        })
    }

    fn epochs() -> [i64; 2] {
        [
            (STORE, "SELECT owner_epoch FROM metadata"),
            (JOURNAL, "SELECT owner_epoch FROM binding"),
        ]
        .map(|(db, sql)| {
            Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap()
                .query_one(sql, [], |row| row.get(0))
                .unwrap()
        })
    }

    fn new() -> Self {
        let units = Self::units();
        let [member, workspace] = units.each_ref().map(|unit| {
            unit.lines()
                .find_map(|line| line.strip_prefix("MainPID="))
                .unwrap()
                .parse::<u32>()
                .unwrap()
        });
        assert!(member > 1 && workspace > 1);
        let pids = [std::process::id(), member, workspace];
        let base = pids.map(Usage::read);
        Self {
            units,
            epochs: Self::epochs(),
            pids,
            base,
            peak: base,
        }
    }

    fn sample(&mut self) -> [Usage; 3] {
        std::array::from_fn(|i| self.peak[i].observe(self.pids[i], self.base[i]))
    }

    async fn recovered(mut self, clock: &Deadlines, layer: &str) {
        let begin = Instant::now();
        step(clock, RECOVERY, "process FD recovery", async {
            loop {
                if self
                    .sample()
                    .iter()
                    .zip(self.base)
                    .all(|(now, base)| now.fds <= base.fds + RECOVERED_FDS)
                {
                    break;
                }
                tick(clock).await;
            }
        })
        .await;
        assert_eq!(
            Self::units(),
            self.units,
            "a service restarted during {layer} pressure"
        );
        assert_eq!(
            Self::epochs(),
            self.epochs,
            "an owner epoch changed during {layer} pressure"
        );
        println!(
            "P06 {layer} process evidence [fixture, member, workspace]: pids={:?} baseline={:?} sampled_peak={:?} fd_recovery={:?}, epochs={:?}; services did not restart",
            self.pids,
            self.base,
            self.peak,
            begin.elapsed(),
            self.epochs
        );
    }
}

async fn step<T>(
    clock: &Deadlines,
    limit: Duration,
    label: &str,
    work: impl Future<Output = T>,
) -> T {
    clock
        .within(limit, work)
        .await
        .unwrap_or_else(|_| panic!("P06 {label} exceeded {limit:?}"))
}

struct Guest {
    id: Id,
    name: String,
    token: &'static str,
}

impl Guest {
    async fn create(
        browser: &Browser<'_>,
        headers: &HeaderMap,
        node: PublicKey,
        token: &'static str,
    ) -> Self {
        let receipt = step(
            browser.clock,
            CONTROL,
            "Create receipt",
            browser.request(
                "POST",
                &path(node, "instances"),
                headers,
                Some(&create_body(token)),
            ),
        )
        .await
        .json(202);
        let name = text(&receipt["id"]).to_owned();
        let id = u128::from_str_radix(&name, 16).unwrap().to_be_bytes();
        let guest = Self { id, name, token };
        wait_phase(browser, headers, node, &guest.name, "running").await;
        assert_eq!(token_row(token), Some((id, "running".into(), 1)));
        guest
    }

    fn route(&self, node: PublicKey, suffix: &str) -> String {
        path(node, &format!("instances/{}{suffix}", self.name))
    }
    fn work(&self, file: &str) -> std::path::PathBuf {
        Path::new("/state/mounts")
            .join(&self.name)
            .join("data")
            .join(file)
    }

    fn pids(&self, group: &Path) -> Vec<u32> {
        fs::read_to_string(group.join(&self.name).join("cgroup.procs"))
            .unwrap()
            .split_whitespace()
            .map(|pid| pid.parse().unwrap())
            .collect()
    }

    fn recorded(&self, count: usize) {
        assert_eq!(
            fs::read(self.work("exec-count")).unwrap(),
            b"x".repeat(count)
        );
    }

    fn removed(&self, group: &Path) {
        assert!(!group.join(&self.name).exists());
        assert!(
            !self
                .work("exec-count")
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .exists()
        );
        assert_eq!(
            token_row(self.token),
            Some((self.id, "terminated".into(), 1))
        );
        let ledger = Connection::open_with_flags(STORE, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert_eq!(ledger.query_one("SELECT count(*) FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown' AND settled = 1",
            [self.id], |r| r.get::<_, u32>(0)).unwrap(), 1);
    }
}

fn clean(before: &Observed, after: &Observed, guests: u32) {
    assert_eq!(
        after.member,
        (
            before.member.0 + guests,
            before.member.1,
            before.member.2 + 2 * guests
        )
    );
    assert_eq!(after.metadata.1, before.metadata.1);
    assert_eq!(after.workspace, before.workspace + guests); // Durable workspace tombstones are retained.
    assert_eq!(after.backing, before.backing);
    assert_eq!(after.mounts, before.mounts);
    assert_eq!(after.leaves, before.leaves);
    assert_eq!(after.loops, before.loops);
}

async fn http_record(browser: &Browser<'_>, headers: &HeaderMap, route: &str) -> Duration {
    let begin = Instant::now();
    step(browser.clock, CONTROL, "HTTP useful Exec", async {
        let mutating = browser
            .open_request("POST", route, headers, RECORD, RECORD.len())
            .await;
        completed(mutating).await;
    })
    .await;
    begin.elapsed()
}

async fn completed(stream: TcpStream) {
    let output = ExecResponse::read(stream).await.finish().await;
    assert!(output.complete);
    assert_eq!(output.terminal, Some(json!({"kind":"exited","code":0})));
}

struct WaitingBody {
    started: Instant,
    stream: TcpStream,
}

async fn waiting_bodies(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    route: &str,
    count: usize,
) -> Vec<WaitingBody> {
    let mut expect = headers.clone();
    expect.insert(header::EXPECT, "100-continue".parse().unwrap());
    step(
        browser.clock,
        CONTROL,
        "authenticated HTTP body admissions",
        join_all((0..count).map(|_| async {
            let started = Instant::now();
            let mut stream = browser
                .open_request(
                    "POST",
                    route,
                    &expect,
                    &RECORD[..RECORD.len() - 1],
                    RECORD.len(),
                )
                .await;
            let mut reply = [0; CONTINUE.len()];
            stream.read_exact(&mut reply).await.unwrap();
            assert_eq!(
                &reply, CONTINUE,
                "the route did not begin reading this admitted body"
            );
            WaitingBody { started, stream }
        })),
    )
    .await
}

async fn http_overflow(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    route: &str,
    count: usize,
) -> Duration {
    let begin = Instant::now();
    let body = serde_json::from_slice(RECORD).unwrap();
    step(
        browser.clock,
        CONTROL,
        "HTTP Exec overflow rejections",
        join_all((0..count).map(|_| async {
            let busy = browser
                .request("POST", route, headers, Some(&body))
                .await
                .expect_code(429, "busy");
            assert_eq!(
                busy["detail"], "operator control lane is full",
                "overflow reached the member"
            );
        })),
    )
    .await;
    begin.elapsed()
}

async fn http_status(browser: &Browser<'_>, headers: &HeaderMap, route: &str) -> Value {
    step(
        browser.clock,
        CONTROL,
        "HTTP status",
        browser.request("GET", route, headers, None),
    )
    .await
    .json(200)
}

async fn http_header_deadline(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    status: &str,
    exec: &str,
) {
    println!(
        "P06 HTTP pre-route declared: one incomplete header, close age={LEASE_MIN:?}..={INCOMPLETE:?}; status and useful Exec each within {CONTROL:?}"
    );
    let started = Instant::now();
    let (age, (status_elapsed, useful, control_age)) = step(
        browser.clock,
        INCOMPLETE,
        "HTTP stalled header deadline",
        async {
            let mut stream = TcpStream::connect(browser.address).await.unwrap();
            let request_line = format!("GET {status} HTTP/1.1\r\n");
            stream.write_all(request_line.as_bytes()).await.unwrap();
            let mut fields = b"Connection: close\r\n".to_vec();
            for (name, value) in headers {
                write!(fields, "{name}: {}\r\n", value.to_str().unwrap()).unwrap();
            }
            // Send normal session headers, but keep the socket open without the
            // empty line that would complete the request and let Hyper route it.
            stream.write_all(&fields).await.unwrap();
            tokio::join!(
                async {
                    let mut byte = [0];
                    assert_eq!(
                        stream.read(&mut byte).await.unwrap(),
                        0,
                        "incomplete HTTP header received a response"
                    );
                    started.elapsed()
                },
                async {
                    let status_started = Instant::now();
                    let state = http_status(browser, headers, status).await;
                    assert_eq!(state["phase"], "running");
                    assert_eq!(state["exec_busy"], false);
                    let status_elapsed = status_started.elapsed();
                    let useful = http_record(browser, headers, exec).await;
                    (status_elapsed, useful, started.elapsed())
                },
            )
        },
    )
    .await;
    assert!(
        (LEASE_MIN..=INCOMPLETE).contains(&age),
        "unexpected HTTP header lease age: {age:?}"
    );
    assert!(
        control_age < age,
        "healthy controls did not finish before header expiry: {control_age:?} >= {age:?}"
    );
    println!(
        "P06 HTTP pre-route observed: close without response at {age:?}; while pending, healthy status={status_elapsed:?}, useful Exec={useful:?} (both finished by age {control_age:?})"
    );
}

async fn http_stop(browser: &Browser<'_>, headers: &HeaderMap, route: &str) -> Duration {
    let begin = Instant::now();
    let reply = step(
        browser.clock,
        CONTROL,
        "HTTP Terminate under load",
        browser.request("POST", route, headers, Some(&json!({}))),
    )
    .await
    .json(202);
    assert_eq!(reply["phase"], "shutting_down");
    begin.elapsed()
}

pub(super) async fn contract(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    client: &Client,
    member: &EndpointAddr,
    cgroup: &Path,
) {
    println!(
        "P06 predeclared: HTTP Exec={HTTP_EXEC}; Iroh header/Exec/status/teardown={IROH_HEADERS}/{IROH_EXEC}/{IROH_STATUS}/{IROH_TEARDOWN}; service Exec={SERVICE_EXEC}, per-instance=1, running guest capacity=2; control/admission={CONTROL:?}, incomplete lease age={LEASE_MIN:?}..={INCOMPLETE:?}, recovery={RECOVERY:?}, native phase={NATIVE:?}, pressure window={PRESSURE_WINDOW:?}, resource delta={ALLOWANCE:?}, recovered FD delta={RECOVERED_FDS}"
    );
    assert_eq!(
        swactor_machine::service::Limits::default().exec,
        SERVICE_EXEC
    );
    let before = observed(cgroup);
    let (stopped, sibling) = tokio::join!(
        Guest::create(browser, headers, member.id, "p06-http-stop"),
        Guest::create(browser, headers, member.id, "p06-http-work"),
    );
    let stop_exec = stopped.route(member.id, "/exec");
    let work_exec = sibling.route(member.id, "/exec");
    let sibling_status = sibling.route(member.id, "");
    http_header_deadline(browser, headers, &sibling_status, &work_exec).await;
    sibling.recorded(1);
    let stopped_idle = stopped.pids(cgroup);
    let running = observed(cgroup);
    assert_eq!(running.workspace, before.workspace + 2);
    assert_eq!(
        (
            running.member.1,
            running.backing.len(),
            running.mounts.len(),
            running.leaves.len(),
            running.loops.lines().count()
        ),
        (2, 2, 2, 2, 2)
    );
    let mut native = NativeEvidence::new();

    let oldest = Instant::now();
    let hold = step(
        browser.clock,
        CONTROL,
        "HTTP lifetime slot and guest marker",
        async {
            let stream = browser
                .open_request("POST", &stop_exec, headers, QUIET, QUIET.len())
                .await;
            let hold = ExecResponse::read(stream).await;
            while !stopped.work("quiet-ready").is_file() {
                tick(browser.clock).await;
            }
            hold
        },
    )
    .await;
    assert!(
        stopped
            .pids(cgroup)
            .iter()
            .any(|pid| !stopped_idle.contains(pid))
    );
    let mut waiting = waiting_bodies(browser, headers, &work_exec, HTTP_EXEC - 1).await;
    native.sample();
    let first = http_overflow(browser, headers, &work_exec, HTTP_BURST).await;
    let _ = browser
        .clock
        .within(PRESSURE_WINDOW, std::future::pending::<()>())
        .await;
    let second = http_overflow(browser, headers, &work_exec, HTTP_BURST).await;
    assert_eq!(
        observed(cgroup),
        running,
        "Exec pressure changed the durable/native inventory"
    );
    sibling.recorded(1);
    let full_status_begin = Instant::now();
    assert_eq!(
        http_status(browser, headers, &sibling_status).await["phase"],
        "running"
    );
    let full_status = full_status_begin.elapsed();

    let stopper = stopped.route(member.id, "/terminate");
    let admitted = waiting.pop().unwrap();
    let control_begin = Instant::now();
    let (state, stop_ack, useful_elapsed, settle) = tokio::join!(
        http_status(browser, headers, &sibling_status),
        http_stop(browser, headers, &stopper),
        step(
            browser.clock,
            CONTROL,
            "complete an already admitted waiting body",
            async {
                let WaitingBody {
                    started,
                    mut stream,
                } = admitted;
                stream.write_all(&RECORD[RECORD.len() - 1..]).await.unwrap();
                completed(stream).await;
                started.elapsed()
            }
        ),
        step(
            browser.clock,
            NATIVE,
            "terminal of terminated pressured guest",
            hold.finish()
        ),
    );
    let concurrent_elapsed = control_begin.elapsed();
    let active_age = oldest.elapsed();
    assert_eq!(state["phase"], "running");
    assert_eq!(state["worker_lost"], false);
    assert!(
        settle.complete,
        "termination did not settle the admitted stream"
    );
    assert!(
        matches!(
            settle
                .terminal
                .as_ref()
                .and_then(|end| end["kind"].as_str()),
            Some("cancelled" | "init_lost")
        ),
        "{settle_terminal:?}",
        settle_terminal = settle.terminal
    );
    assert!(
        matches!(client.call(member.clone(), Operation::Instance { id: sibling.id }, CONTROL).await.unwrap(),
        Call::Response(Outcome::Instance(row)) if row.phase == Phase::Running && row.exec_busy == Some(false))
    );
    sibling.recorded(2);
    wait_phase(browser, headers, member.id, &stopped.name, "terminated").await;
    stopped.removed(cgroup);
    native.sample();

    let WaitingBody {
        started: stalled_since,
        stream: mut stalled,
    } = waiting.remove(0);
    let abandoned = waiting.len();
    drop(waiting);
    let left_at = Instant::now();
    let (stalled_age, resumed) = tokio::join!(
        step(
            browser.clock,
            INCOMPLETE,
            "HTTP stalled body deadline",
            async {
                let mut bytes = Vec::new();
                (&mut stalled)
                    .take(2048)
                    .read_to_end(&mut bytes)
                    .await
                    .unwrap();
                let (head, body) = std::str::from_utf8(&bytes)
                    .unwrap()
                    .split_once("\r\n\r\n")
                    .unwrap();
                assert_eq!(head.split_ascii_whitespace().nth(1), Some("504"), "{head}");
                let body: Value = serde_json::from_str(body).unwrap();
                assert_eq!(body["code"], "deadline");
                assert!(body.get("resolution").is_none());
                stalled_since.elapsed()
            }
        ),
        async {
            let useful = http_record(browser, headers, &work_exec).await;
            assert!(left_at.elapsed() <= RECOVERY);
            useful
        },
    );
    assert!(
        (LEASE_MIN..=INCOMPLETE).contains(&stalled_age),
        "unexpected HTTP body lease age: {stalled_age:?}"
    );
    drop(stalled);
    sibling.recorded(3);
    // Prove full admission capacity was returned, not just the one free slot
    // already used by the successful request above.
    let recovery_started = Instant::now();
    let mut reclaimed = waiting_bodies(browser, headers, &work_exec, HTTP_EXEC).await;
    http_overflow(browser, headers, &work_exec, 1).await;
    let WaitingBody { mut stream, .. } = reclaimed.pop().unwrap();
    drop(reclaimed);
    step(browser.clock, CONTROL, "Exec in reclaimed slot", async {
        stream.write_all(&RECORD[RECORD.len() - 1..]).await.unwrap();
        completed(stream).await;
    })
    .await;
    let slot_recovery = recovery_started.elapsed();
    assert!(
        slot_recovery <= RECOVERY,
        "HTTP slot recovery exceeded {RECOVERY:?}: {slot_recovery:?}"
    );
    sibling.recorded(4);
    println!(
        "P06 HTTP pressure: {} full-request rejections ({first:?}, {second:?}); status at full capacity={full_status:?}; dropped {abandoned} stalled sockets; simultaneous status/stop/guest settlement elapsed={concurrent_elapsed:?}, stop_ack={stop_ack:?}, admitted_useful_age={useful_elapsed:?}; active Exec age={active_age:?}, oldest stalled age={stalled_age:?}; useful_after_drops={resumed:?}, full_slot_reuse_after_expiry={slot_recovery:?}; useful guest completions=4 including pre-route calibration (native marker=xxxx)",
        HTTP_BURST * 2
    );
    terminate(browser, headers, member.id, &sibling.name, cgroup).await;
    sibling.removed(cgroup);
    clean(&before, &observed(cgroup), 2);
    native.recovered(browser.clock, "HTTP").await;
}

struct HeldPeer(Peer);
impl Drop for HeldPeer {
    fn drop(&mut self) {
        self.0.close(0u32.into(), b"P06 fixture released session");
    }
}

fn operation(id: Id, mode: &str) -> Operation {
    Operation::Exec {
        id,
        argv: vec!["/exec-probe".into(), mode.into()],
    }
}

async fn send_request(
    operator: &Endpoint,
    member: &EndpointAddr,
    op: Operation,
) -> (HeldPeer, RecvStream, Key) {
    let peer = HeldPeer(operator.connect(member.clone(), wire::ALPN).await.unwrap());
    assert_eq!(peer.0.remote_id(), member.id);
    let (mut send, recv) = peer.0.open_bi().await.unwrap();
    let key = Key {
        member: *member.id.as_bytes(),
        request: rand::random(),
    };
    wire::write_request(
        &mut send,
        &Request {
            key,
            remaining_ms: CONTROL.as_millis() as u32,
            operation: op,
        },
    )
    .await
    .unwrap();
    send.finish().unwrap();
    (peer, recv, key)
}

async fn service_busy_receipt(operator: &Endpoint, member: &EndpointAddr, id: Id) -> HeldPeer {
    let (peer, mut recv, key) = send_request(operator, member, operation(id, "record")).await;
    let reply = wire::read_response(&mut recv).await.unwrap();
    assert_eq!(reply.key, key);
    assert!(
        matches!(reply.result, Outcome::Error(err) if err.code == Code::Busy),
        "one Exec per instance must reject a sibling command"
    );
    assert_eq!(AsyncReadExt::read(&mut recv, &mut [0]).await.unwrap(), 0);
    peer // The production Exec permit remains live during the receipt close grace.
}

async fn iroh_close(peer: &HeldPeer, code: u64, reason: &[u8]) {
    let close = peer.0.closed().await;
    assert!(
        matches!(&close, ConnectionError::ApplicationClosed(end) if u64::from(end.error_code) == code && end.reason.as_ref() == reason),
        "unexpected Iroh close: {close:?}"
    );
}

async fn iroh_record(
    clock: &Deadlines,
    client: &Client,
    member: &EndpointAddr,
    guest: &Guest,
) -> Duration {
    let begin = Instant::now();
    step(clock, CONTROL, "Iroh useful Exec", async {
        let Call::Exec(mut output) = client
            .call(member.clone(), operation(guest.id, "record"), CONTROL)
            .await
            .unwrap()
        else {
            panic!("missing Iroh Exec");
        };
        assert_eq!(
            output.next().await.unwrap(),
            Some(ExecEvent::Terminal(ExecEnd::Exited(0)))
        );
        assert_eq!(output.next().await.unwrap(), None);
    })
    .await;
    begin.elapsed()
}

async fn iroh_status(client: &Client, member: &EndpointAddr, guest: &Guest) -> Duration {
    let begin = Instant::now();
    let Call::Response(Outcome::Instance(row)) = client
        .call(
            member.clone(),
            Operation::Instance { id: guest.id },
            CONTROL,
        )
        .await
        .unwrap()
    else {
        panic!("missing Iroh status");
    };
    assert_eq!(row.phase, Phase::Running);
    assert_eq!(row.worker_lost, Some(false));
    begin.elapsed()
}

async fn held_status(operator: &Endpoint, member: &EndpointAddr, guest: &Guest) -> HeldPeer {
    let (peer, mut recv, key) =
        send_request(operator, member, Operation::Instance { id: guest.id }).await;
    let reply = wire::read_response(&mut recv).await.unwrap();
    assert_eq!(reply.key, key);
    assert!(
        matches!(reply.result, Outcome::Instance(row) if row.id == guest.id
        && row.phase == Phase::Running && row.exec_busy == Some(true))
    );
    assert_eq!(AsyncReadExt::read(&mut recv, &mut [0]).await.unwrap(), 0);
    peer // Keep the status permit during the production reply-close grace.
}

async fn partial_header(
    operator: &Endpoint,
    member: &EndpointAddr,
) -> (HeldPeer, SendStream, RecvStream, Instant) {
    let begin = Instant::now();
    let peer = HeldPeer(operator.connect(member.clone(), wire::ALPN).await.unwrap());
    assert_eq!(peer.0.remote_id(), member.id);
    let (mut send, recv) = peer.0.open_bi().await.unwrap();
    AsyncWriteExt::write_all(&mut send, &[0]).await.unwrap();
    (peer, send, recv, begin)
}

pub(super) async fn iroh(
    browser: &Browser<'_>,
    client: &Client,
    member: &EndpointAddr,
    operator: &Endpoint,
    cgroup: &Path,
) {
    // Setup/cleanup also use the installed member and the real pinned identity.
    let before = observed(cgroup);
    let session = browser.authorize().await;
    let headers = browser.headers(Some(&session));
    let (stopped, sibling) = tokio::join!(
        Guest::create(browser, &headers, member.id, "p06-iroh-stop"),
        Guest::create(browser, &headers, member.id, "p06-iroh-work"),
    );
    let calibrated_status = iroh_status(client, member, &sibling).await;
    let calibrated_exec = iroh_record(browser.clock, client, member, &sibling).await;
    sibling.recorded(1);
    let running = observed(cgroup);
    let mut native = NativeEvidence::new();
    println!(
        "P06 Iroh healthy calibration: Exec={calibrated_exec:?}, status={calibrated_status:?}; partial-header observation interval={HEADER_OBSERVATION:?}"
    );
    let oldest = Instant::now();
    let Call::Exec(mut hold) = client
        .call(member.clone(), operation(stopped.id, "hold"), CONTROL)
        .await
        .unwrap()
    else {
        panic!("missing active Iroh Exec");
    };
    assert_eq!(
        step(browser.clock, CONTROL, "active Iroh Exec", hold.next())
            .await
            .unwrap(),
        Some(ExecEvent::Stdout(b"in-flight\n".to_vec()))
    );
    let receipts = step(
        browser.clock,
        CONTROL,
        "exact Iroh Exec admission boundary",
        join_all((1..IROH_EXEC).map(|_| service_busy_receipt(operator, member, stopped.id))),
    )
    .await;
    native.sample();
    assert_eq!(observed(cgroup), running);
    assert!(
        !stopped.work("exec-count").exists(),
        "same-instance Busy executed guest work"
    );
    let overflow = Instant::now();
    step(
        browser.clock,
        CONTROL,
        "ninth Iroh Exec is rejected at dispatch",
        async {
            let (peer, mut recv, _) =
                send_request(operator, member, operation(sibling.id, "record")).await;
            assert!(
                wire::read_response(&mut recv).await.is_err(),
                "overflow unexpectedly reached the service"
            );
            iroh_close(&peer, 2, b"machine operation busy").await;
        },
    )
    .await;
    let overflow_elapsed = overflow.elapsed();
    assert!(
        receipts.iter().all(|peer| peer.0.close_reason().is_none()),
        "the close grace expired before measuring peak load"
    );
    sibling.recorded(1);
    let stop = Instant::now();
    let (status, terminated) = tokio::join!(
        iroh_status(client, member, &sibling),
        client.call(
            member.clone(),
            Operation::Terminate { id: stopped.id },
            CONTROL
        )
    );
    let stop_elapsed = stop.elapsed();
    assert!(
        matches!(terminated.unwrap(), Call::Response(Outcome::Terminated { phase: Phase::ShuttingDown, id }) if id == stopped.id)
    );
    assert!(matches!(
        step(
            browser.clock,
            NATIVE,
            "Iroh terminated guest stream settlement",
            hold.next()
        )
        .await
        .unwrap(),
        Some(ExecEvent::Terminal(
            ExecEnd::Cancelled | ExecEnd::InitLost(_)
        ))
    ));
    let exec_age = oldest.elapsed();
    drop(receipts);
    wait_phase(browser, &headers, member.id, &stopped.name, "terminated").await;
    stopped.removed(cgroup);

    let partials = || (0..IROH_HEADERS / 2).map(|_| partial_header(operator, member));
    let mut headers_waiting = step(
        browser.clock,
        CONTROL,
        "first bounded group of partial authenticated Iroh headers",
        join_all(partials()),
    )
    .await;
    let (header_status, useful) = tokio::join!(
        iroh_status(client, member, &sibling),
        iroh_record(browser.clock, client, member, &sibling)
    );
    sibling.recorded(2);
    headers_waiting.extend(
        step(
            browser.clock,
            CONTROL,
            "second bounded group of partial authenticated Iroh headers",
            join_all(partials()),
        )
        .await,
    );
    let _ = browser
        .clock
        .within(HEADER_OBSERVATION, std::future::pending::<()>())
        .await;
    native.sample();
    let over_header = Instant::now();
    step(
        browser.clock,
        CONTROL,
        "seventeenth Iroh header refused normally",
        async {
            let peer = HeldPeer(operator.connect(member.clone(), wire::ALPN).await.unwrap());
            iroh_close(&peer, 2, b"machine headers busy").await;
        },
    )
    .await;
    let header_reject = over_header.elapsed();
    assert!(
        headers_waiting
            .iter()
            .all(|(peer, _, _, _)| peer.0.close_reason().is_none()),
        "header pressure did not fit the lease window"
    );
    let (oldest_header, old_send, old_recv, header_started) = headers_waiting.remove(0);
    drop(headers_waiting);
    let header_recovery = Instant::now();
    let (header_age, recovered_exec) = tokio::join!(
        step(
            browser.clock,
            INCOMPLETE,
            "partial Iroh header expiry",
            async {
                iroh_close(&oldest_header, 0, b"invalid or incomplete machine request").await;
                header_started.elapsed()
            }
        ),
        step(
            browser.clock,
            RECOVERY,
            "release of dropped Iroh headers",
            async {
                // Give the transport a bounded close-propagation interval; then make
                // exactly one new Exec call, not a retried mutation/admission probe.
                let _ = browser
                    .clock
                    .within(HEADER_OBSERVATION, std::future::pending::<()>())
                    .await;
                let useful = iroh_record(browser.clock, client, member, &sibling).await;
                assert!(header_recovery.elapsed() <= RECOVERY);
                useful
            }
        ),
    );
    assert!(
        (LEASE_MIN..=INCOMPLETE).contains(&header_age),
        "unexpected Iroh header lease age: {header_age:?}"
    );
    drop((oldest_header, old_send, old_recv));
    sibling.recorded(3);
    println!(
        "P06 Iroh pressure: held {} per-instance Busy receipts and one active Exec, next authenticated Exec rejected in {overflow_elapsed:?}; status={status:?}, stop_ack={stop_elapsed:?}, oldest Exec age={exec_age:?}; {IROH_HEADERS} one-byte authenticated headers, excess={header_reject:?}, oldest header age={header_age:?}, status/Exec with eight partials={header_status:?}/{useful:?}, one recovery Exec={recovered_exec:?}; useful guest completions=3 including calibration (native marker=xxx). Global service limit is configured but not reached with two guests.",
        IROH_EXEC - 1
    );
    terminate(browser, &headers, member.id, &sibling.name, cgroup).await;
    sibling.removed(cgroup);
    clean(&before, &observed(cgroup), 2);
    native.recovered(browser.clock, "Iroh").await;
}

pub(super) async fn sustained_dispatch(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    client: &Client,
    member: &EndpointAddr,
    operator: &Endpoint,
    cgroup: &Path,
) {
    let node = member.id;
    let resources = path(node, "resources");
    let summary = http_status(browser, headers, &resources).await;
    let topology = http_status(
        browser,
        headers,
        &format!(
            "{resources}?section=topology&at={}",
            text(&summary["snapshot"])
        ),
    )
    .await;
    let cores: Vec<_> = topology["page"]["cores"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["eligible"] == true)
        .take(HTTP_EXEC)
        .map(|row| row["identity"].clone())
        .collect();
    assert_eq!(
        cores.len(),
        HTTP_EXEC,
        "the fixture needs eight independently runnable guests"
    );
    let offer = json!({
        "expected": summary["offer_revision"], "ram": (RAM * HTTP_EXEC as i64).to_string(),
        "workspace": (WORKSPACE * HTTP_EXEC as i64).to_string(), "pool": summary["page"]["capacity"]["pool"], "cores": cores,
    });
    browser
        .request("PUT", &path(node, "offer"), headers, Some(&offer))
        .await
        .expect_status(200);
    let before = observed(cgroup);
    let mut guests = Vec::with_capacity(HTTP_EXEC);
    for token in [
        "p06-live-0",
        "p06-live-1",
        "p06-live-2",
        "p06-live-3",
        "p06-live-4",
        "p06-live-5",
        "p06-live-6",
        "p06-live-7",
    ] {
        guests.push(Guest::create(browser, headers, node, token).await);
    }
    let running = observed(cgroup);
    assert_eq!(
        (
            running.member.1,
            running.backing.len(),
            running.mounts.len(),
            running.leaves.len(),
            running.loops.lines().count()
        ),
        (8, 8, 8, 8, 8)
    );
    let mut native = NativeEvidence::new();
    let oldest = Instant::now();
    let mut held = step(
        browser.clock,
        CONTROL,
        "eight real Exec admissions and guest release barriers",
        join_all(guests.iter().map(|guest| async move {
            let before = guest.pids(cgroup);
            let stream = browser
                .open_request(
                    "POST",
                    &guest.route(node, "/exec"),
                    headers,
                    QUIET,
                    QUIET.len(),
                )
                .await;
            let output = ExecResponse::read(stream).await;
            while !guest.work("quiet-ready").is_file() {
                tick(browser.clock).await;
            }
            assert!(guest.pids(cgroup).iter().any(|pid| !before.contains(pid)));
            output
        })),
    )
    .await;
    let admitted_age = oldest.elapsed();
    let work = &guests[HTTP_EXEC - 2];
    let stop = &guests[HTTP_EXEC - 1];
    let status = work.route(node, "");
    let exec = work.route(node, "/exec");
    for guest in &guests {
        assert_eq!(
            http_status(browser, headers, &guest.route(node, "")).await["exec_busy"],
            true
        );
    }
    println!(
        "P06 sustained dispatch declared: {HTTP_EXEC} real blocked guests, {DISPATCH_ROUNDS} complete submissions per layer every {DISPATCH_PERIOD:?}, window <= {DISPATCH_WINDOW_LIMIT:?}, per-request <= {CONTROL:?}, recovery <= {RECOVERY:?}; separately hold all {IROH_STATUS} status sessions before cancelling under pressure"
    );

    // These are complete, deliberate requests crossing the actual application
    // gates, not waiting headers/bodies or sessions carrying Busy receipts.
    let window = Instant::now();
    let (http_max, iroh_max, status_max) = step(
        browser.clock,
        DISPATCH_WINDOW_LIMIT,
        "sustained complete dispatch above the occupied capacity",
        async {
            let mut maxima = (Duration::ZERO, Duration::ZERO, Duration::ZERO);
            for round in 0..DISPATCH_ROUNDS {
                if let Some(remaining) = (DISPATCH_PERIOD * round).checked_sub(window.elapsed()) {
                    let _ = browser
                        .clock
                        .within(remaining, std::future::pending::<()>())
                        .await;
                }
                let (http, iroh) = tokio::join!(http_overflow(browser, headers, &exec, 1), async {
                    let begin = Instant::now();
                    let reply = step(
                        browser.clock,
                        CONTROL,
                        "sustained Iroh Exec rejection",
                        client.call(member.clone(), operation(work.id, "record"), CONTROL),
                    )
                    .await;
                    assert!(matches!(reply, Err(error) if error.code == Code::Busy));
                    begin.elapsed()
                },);
                maxima.0 = maxima.0.max(http);
                maxima.1 = maxima.1.max(iroh);
                if round % 4 == 0 || round + 1 == DISPATCH_ROUNDS {
                    let begin = Instant::now();
                    let row = http_status(browser, headers, &status).await;
                    assert_eq!(row["phase"], "running");
                    assert_eq!(row["exec_busy"], true);
                    maxima.2 = maxima.2.max(begin.elapsed());
                    native.sample();
                    assert_eq!(
                        observed(cgroup),
                        running,
                        "sustained pressure changed durable/native ownership"
                    );
                    assert!(
                        guests
                            .iter()
                            .all(|guest| !guest.work("exec-count").exists()),
                        "a refused Exec changed a workspace"
                    );
                }
            }
            maxima
        },
    )
    .await;
    let window_age = window.elapsed();
    assert!(window_age >= DISPATCH_PERIOD * (DISPATCH_ROUNDS - 1));
    let oldest_age = oldest.elapsed();
    for guest in &guests {
        assert_eq!(
            http_status(browser, headers, &guest.route(node, "")).await["exec_busy"],
            true
        );
    }

    // Retire one live command through Terminate and another through its slow
    // dependency. Require real terminal output from both and useful work in
    // a reclaimed slot, without replaying any refused operation.
    let status_peers = step(
        browser.clock,
        CONTROL,
        "all authenticated Iroh status permits",
        join_all((0..IROH_STATUS).map(|_| held_status(operator, member, work))),
    )
    .await;
    let rejected_at = Instant::now();
    step(
        browser.clock,
        CONTROL,
        "refuse excess Iroh status while Exec and status are full",
        async {
            let (peer, mut recv, _) =
                send_request(operator, member, Operation::Instance { id: work.id }).await;
            assert!(
                wire::read_response(&mut recv).await.is_err(),
                "overflow unexpectedly reached the service"
            );
            iroh_close(&peer, 2, b"machine operation busy").await;
        },
    )
    .await;
    let status_reject = rejected_at.elapsed();
    native.sample();
    assert!(
        status_peers
            .iter()
            .all(|peer| peer.0.close_reason().is_none())
    );
    let cancelled = held.pop().unwrap();
    let released = held.pop().unwrap();
    let stop_route = stop.route(node, "/terminate");
    let recovery_begin = Instant::now();
    let (stop_ack, cancelled, released) = tokio::join!(
        http_stop(browser, headers, &stop_route),
        step(
            browser.clock,
            NATIVE,
            "sustained-load guest cancellation",
            cancelled.finish()
        ),
        async {
            fs::write(work.work("quiet-release"), b"release").unwrap();
            step(
                browser.clock,
                NATIVE,
                "sustained-load guest completion",
                released.finish(),
            )
            .await
        },
    );
    assert!(
        status_peers
            .iter()
            .all(|peer| peer.0.close_reason().is_none()),
        "status permits were not held through teardown ACK and Exec completions"
    );
    drop(status_peers);
    assert!(cancelled.complete);
    assert!(matches!(
        cancelled
            .terminal
            .as_ref()
            .and_then(|end| end["kind"].as_str()),
        Some("cancelled" | "init_lost")
    ));
    assert!(released.complete);
    assert_eq!(released.terminal, Some(json!({"kind":"exited","code":23})));
    let useful = http_record(browser, headers, &exec).await;
    work.recorded(1);
    let reuse = recovery_begin.elapsed();
    assert!(
        reuse <= RECOVERY,
        "sustained dispatch did not recover within {RECOVERY:?}: {reuse:?}"
    );
    let recovered_status = step(
        browser.clock,
        RECOVERY,
        "released Iroh status sessions",
        async {
            let _ = browser
                .clock
                .within(HEADER_OBSERVATION, std::future::pending::<()>())
                .await;
            iroh_status(client, member, work).await
        },
    )
    .await;
    assert!(recovery_begin.elapsed() <= RECOVERY);
    println!(
        "P06 authenticated status pressure: {IROH_STATUS} retained status replies, ninth rejected in {status_reject:?}; reserved Terminate ACK and both Exec terminals completed while status permits were held; recovered status={recovered_status:?}"
    );
    println!(
        "P06 sustained dispatch observed: active={HTTP_EXEC}, admitted_age={admitted_age:?}, window={window_age:?}, oldest_unsettled={oldest_age:?}; rejected HTTP/Iroh={DISPATCH_ROUNDS}/{DISPATCH_ROUNDS}, max latency={http_max:?}/{iroh_max:?}, max status={status_max:?}; stop_ack={stop_ack:?}, both live terminals settled and one new useful Exec={useful:?}, recovery={reuse:?}; native record count=1"
    );

    drop(held);
    for guest in &guests[..HTTP_EXEC - 1] {
        http_stop(browser, headers, &guest.route(node, "/terminate")).await;
    }
    for guest in &guests {
        wait_phase(browser, headers, node, &guest.name, "terminated").await;
        guest.removed(cgroup);
    }
    clean(&before, &observed(cgroup), HTTP_EXEC as u32);
    native.recovered(browser.clock, "sustained dispatch").await;
}
