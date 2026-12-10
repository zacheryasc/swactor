#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use iroh::endpoint::{ConnectionError, Endpoint, presets};
use iroh::{EndpointAddr, PublicKey, RelayMode, SecretKey};
use rusqlite::{Connection, OpenFlags};
use swactor::runtime::RuntimeParts;
use swactor_engine::{
    ActorCompletion, Engine, EngineHandle, TaskSpawner, TokioBackend, TokioConfig,
};
use swactor_process::command_output;
use switchboard::machine::wire::{
    self, Code, ExecEnd, ExecEvent, ExecFrame, ExecKey, Id, Key, Operation, Outcome, Page, Phase,
    Readiness, Request, Resources, Response, Section,
};
use switchboard::machine::{Call, Client};

#[path = "machine/http.rs"]
mod http;
#[path = "machine/resources_browser.rs"]
mod resources_browser;
#[path = "machine/versions.rs"]
mod versions;

const MEMBER: &str = "switchboard-machine-member.service";
const FIXTURE: &str = "/state/fixture";
const STORE: &str = "/state/fixture/ledger/ledger.sqlite3";
const JOURNAL: &str = "/state/workspace/workspace.sqlite3";
const MEMBER_CONFIG: &str = "/etc/switchboard/machine-transport.json";
const SHELL: &[u8] = b"swactor/shell/1";
const CALL: Duration = Duration::from_secs(5);
const RAM: i64 = 32 * 1024 * 1024;
const WORKSPACE: i64 = 64 * 1024 * 1024;

#[derive(Clone)]
struct FixtureClock(EngineHandle);

impl FixtureClock {
    fn fuse<F: Future>(&self, delay: Duration, operation: F) -> swactor_engine::Timeout<F> {
        self.0.timeout(delay, operation)
    }

    fn pause(&self, delay: Duration) -> swactor_engine::Timer {
        self.0.timer(delay)
    }
}

#[test]
#[ignore = "requires independently supervised isolated systemd VM"]
fn authenticated_machine_member() {
    require_vm("machine-transport");
    let (operator, stranger, enrolled, admitted, substitute) = (key(), key(), key(), key(), key());
    install_member(
        operator.public(),
        enrolled.public(),
        admitted.public(),
        substitute.public(),
    );
    systemctl(&["daemon-reload"]);
    systemctl(&["start", MEMBER]);
    let cgroup = systemctl(&["show", "-p", "ControlGroup", "--value", MEMBER]);
    let cgroup = Path::new("/sys/fs/cgroup").join(cgroup.trim().strip_prefix('/').unwrap());
    let pid: u32 = systemctl(&["show", "-p", "MainPID", "--value", MEMBER])
        .trim()
        .parse()
        .unwrap();
    assert!(pid > 1);
    let parts = RuntimeParts::new(Default::default());
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let clock = FixtureClock(engine.handle());
    let done = ActorCompletion::new();
    let finish = Completion(done.clone());
    let tasks = engine.task_spawner();
    tasks.clone().spawn(async move {
        let destination = member_address(&clock, pid).await;
        contract(
            &clock,
            &tasks,
            destination,
            Peers {
                operator,
                stranger,
                enrolled,
                admitted,
                substitute,
            },
            &cgroup,
        )
        .await;
        finish.succeed();
    });
    assert!(
        done.wait_deadline(Duration::from_secs(120))
            .expect("machine peer contract did not finish"),
        "machine peer contract panicked"
    );
    systemctl(&["stop", MEMBER]);
    println!("SWACTOR_MACHINE_TRANSPORT_OK");
}

struct Completion(ActorCompletion<bool>);

impl Completion {
    fn succeed(&self) {
        let _ = self.0.complete(true);
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        let _ = self.0.complete(false);
    }
}

fn key() -> SecretKey {
    SecretKey::generate()
}

fn require_vm(mode: &str) {
    assert!(rustix::process::geteuid().is_root());
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract")
            .unwrap()
            .trim(),
        mode
    );
    assert_eq!(
        fs::read_to_string("/proc/1/comm").unwrap().trim(),
        "systemd"
    );
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|s| s == "swactor_systemd_fixture=stage19")
    );
    for (disk, name) in [("vda", "systemd-state"), ("vdb", "systemd-pool")] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{disk}/serial"))
                .unwrap()
                .trim(),
            name
        );
    }
}

fn systemctl(args: &[&str]) -> String {
    let out = command_output(Command::new("/bin/systemctl").args(args)).unwrap();
    assert!(out.status.success(), "{args:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}

fn stage_identity(dir: &Path) -> PublicKey {
    // The shipped process owns its key; the controller keeps only its public ID.
    fs::create_dir(dir).unwrap();
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let identity = key();
    let identity_file = dir.join("identity.key");
    fs::write(&identity_file, identity.to_bytes()).unwrap();
    fs::set_permissions(&identity_file, fs::Permissions::from_mode(0o600)).unwrap();
    for path in [dir, identity_file.as_path()] {
        std::os::unix::fs::chown(path, Some(1000), Some(1000)).unwrap();
    }
    identity.public()
}

fn install_member(
    operator: PublicKey,
    enrolled: PublicKey,
    admitted: PublicKey,
    substitute: PublicKey,
) {
    let dir = Path::new(FIXTURE).join("switchboard-member");
    let identity = stage_identity(&dir);
    fs::write(
        Path::new(FIXTURE).join("transport-node"),
        identity.to_string(),
    )
    .unwrap();
    fs::write(
        "/bin/bootstrap.json",
        serde_json::to_vec(&serde_json::json!({
            "version": 2,
            "relay_url": "https://127.0.0.1:1/",
        }))
        .unwrap(),
    )
    .unwrap();
    let access = dir.join("access.json");
    let mut peers = serde_json::Map::new();
    peers.insert(
        operator.to_string(),
        serde_json::json!({
            "label": "fixture-operator",
            "caps": ["shell", "copy", "telemetry", "machine"],
        }),
    );
    peers.insert(
        admitted.to_string(),
        serde_json::json!({
            "label": "fixture-admitted-no-machine",
            "caps": ["shell", "copy"],
        }),
    );
    fs::write(
        &access,
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "node": identity,
            "peers": peers,
            "blocked": [],
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&access, fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::chown(&access, Some(1000), Some(1000)).unwrap();
    let config = serde_json::json!({
        "ledger_directory": "/state/fixture/ledger",
        "store_id": fs::read_to_string(Path::new(FIXTURE).join("store-id")).unwrap(),
        "workspace_pool": { "directory": "/pool", "filesystem_uuid": "12345678-1234-4abc-8def-1234567890ab", "directory_inode": fs::metadata("/pool").unwrap().ino() },
        "workspace_mounts": "/state/mounts", "workspace_socket": "/state/workspace.sock", "launcher": "/state/launcher",
        "bwrap": "/usr/bin/bwrap", "static_init": "/usr/bin/swactor-machine-init", "pid_limit": 48,
        "rootfs": [{ "id": "fixture", "generation": "66666666-6666-6666-6666-666666666666", "directory": "/state/rootfs", "architecture_executable": "bin/busybox" }],
    });
    fs::write(MEMBER_CONFIG, serde_json::to_vec(&config).unwrap()).unwrap();
    fs::set_permissions(MEMBER_CONFIG, fs::Permissions::from_mode(0o644)).unwrap();
    let dropin = Path::new("/run/systemd/system").join(format!("{MEMBER}.d"));
    fs::create_dir_all(&dropin).unwrap();
    fs::write(dropin.join("transport.conf"), format!(
        "[Service]\nExecStart=\nExecStart=/bin/switchboard --state {} --name fixture-member --dashboard-port 0 --machine-config {MEMBER_CONFIG} --peer {enrolled} --peer {substitute}\n",
        dir.display(),
    )).unwrap();
}

async fn member_address(clock: &FixtureClock, pid: u32) -> EndpointAddr {
    let node = fs::read_to_string(Path::new(FIXTURE).join("transport-node"))
        .unwrap()
        .parse()
        .unwrap();
    let end = Instant::now() + CALL;
    loop {
        let sockets: BTreeSet<_> = fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .flatten()
            .filter_map(|entry| fs::read_link(entry.path()).ok())
            .filter_map(|target| {
                target
                    .to_str()?
                    .strip_prefix("socket:[")?
                    .strip_suffix(']')?
                    .parse::<u64>()
                    .ok()
            })
            .collect();
        let udp = fs::read_to_string(format!("/proc/{pid}/net/udp")).unwrap();
        let mut address = EndpointAddr::new(node);
        for row in udp.lines().skip(1) {
            let fields: Vec<_> = row.split_ascii_whitespace().collect();
            if sockets.contains(&fields[9].parse().unwrap()) {
                let port = u16::from_str_radix(fields[1].split_once(':').unwrap().1, 16).unwrap();
                address = address.with_ip_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port).into());
            }
        }
        if address.ip_addrs().next().is_some() {
            return address;
        }
        assert!(
            Instant::now() < end,
            "shipped member did not bind its UDP endpoint"
        );
        tick(clock).await;
    }
}

async fn tick(clock: &FixtureClock) {
    clock.pause(Duration::from_millis(25)).await;
}

async fn endpoint(key: SecretKey, alpns: &[&[u8]]) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .secret_key(key)
        .relay_mode(RelayMode::Disabled)
        .alpns(alpns.iter().map(|value| value.to_vec()).collect())
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .bind()
        .await
        .unwrap()
}

fn address(endpoint: &Endpoint) -> EndpointAddr {
    let socket = endpoint
        .bound_sockets()
        .into_iter()
        .find(|socket| socket.ip() == std::net::IpAddr::V4(Ipv4Addr::LOCALHOST))
        .unwrap();
    EndpointAddr::new(endpoint.id()).with_ip_addr(socket)
}

async fn control(client: &Client, member: &EndpointAddr, op: Operation) -> Outcome {
    match client.call(member.clone(), op, CALL).await.unwrap() {
        Call::Response(result) => result,
        Call::Exec(_) => panic!("unexpected Exec stream"),
    }
}

async fn reject(client: &Client, member: &EndpointAddr, op: Operation, code: Code) {
    match client.call(member.clone(), op, CALL).await {
        Err(error) => assert_eq!(error.code, code, "{error:?}"),
        Ok(_) => panic!("unexpected machine success; expected {code:?}"),
    }
}

fn summary() -> Operation {
    Operation::Resources {
        at: None,
        section: Section::Summary,
    }
}

async fn ready(client: &Client, member: &EndpointAddr, clock: &FixtureClock) -> Resources {
    let end = Instant::now() + CALL;
    loop {
        if let Ok(Call::Response(Outcome::Resources(resources))) =
            client.call(member.clone(), summary(), CALL).await
            && matches!(&resources.page, Page::Summary(row) if row.readiness == Readiness::Ready)
        {
            return resources;
        }
        assert!(
            Instant::now() < end,
            "production member did not become ready over Iroh"
        );
        tick(clock).await;
    }
}

fn create(token: &str) -> Operation {
    Operation::Create {
        token: token.into(),
        rootfs: "fixture".into(),
        cores: 1,
        ram: RAM,
        workspace: WORKSPACE,
    }
}

async fn phase(
    client: &Client,
    member: &EndpointAddr,
    clock: &FixtureClock,
    id: Id,
    expected: Phase,
) {
    let end = Instant::now() + CALL;
    loop {
        let Outcome::Instance(row) = control(client, member, Operation::Instance { id }).await
        else {
            panic!("missing instance");
        };
        if row.phase == expected {
            return;
        }
        assert!(Instant::now() < end, "expected {expected:?}: {row:?}");
        tick(clock).await;
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
    metadata: (i64, i64),
    member: (u32, u32, u32),
    workspace: u32,
    backing: Vec<(String, u64, u64)>,
    mounts: Vec<u64>,
    leaves: Vec<(String, String)>,
    loops: String,
}

fn observed(cgroup: &Path) -> Observed {
    fn db(path: &str) -> Connection {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }
    let ledger = db(STORE);
    let metadata = ledger
        .query_one(
            "SELECT state_revision, offer_revision FROM metadata",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let member = ledger.query_one("SELECT (SELECT count(*) FROM instances), (SELECT count(*) FROM held_cpus), (SELECT count(*) FROM native_operations)", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
    let workspace = db(JOURNAL)
        .query_one("SELECT count(*) FROM instances", [], |row| row.get(0))
        .unwrap();
    let mut backing: Vec<_> = fs::read_dir("/pool")
        .unwrap()
        .map(Result::unwrap)
        .filter(|row| row.file_name() != "lost+found")
        .map(|row| {
            let meta = row.metadata().unwrap();
            (
                row.file_name().into_string().unwrap(),
                meta.ino(),
                meta.blocks(),
            )
        })
        .collect();
    backing.sort_unstable();
    let mounts = fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .filter(|line| line.contains(" /state/mounts/"))
        .map(|line| {
            line.split_ascii_whitespace()
                .next()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect();
    let mut leaves = Vec::new();
    for entry in fs::read_dir(cgroup).unwrap().map(Result::unwrap) {
        if entry.file_type().unwrap().is_dir() && entry.file_name() != "manager" {
            leaves.push((
                entry.file_name().into_string().unwrap(),
                fs::read_to_string(entry.path().join("cpuset.cpus")).unwrap(),
            ));
        }
    }
    leaves.sort_unstable();
    let loops = command_output(Command::new("/bin/losetup").args([
        "--list",
        "--noheadings",
        "--output",
        "MAJ:MIN,BACK-INO,BACK-MAJ:MIN",
    ]))
    .unwrap();
    assert!(loops.status.success(), "{loops:?}");
    Observed {
        metadata,
        member,
        workspace,
        backing,
        mounts,
        leaves,
        loops: String::from_utf8(loops.stdout).unwrap(),
    }
}

async fn declined(
    peer: &Endpoint,
    member: &EndpointAddr,
    operation: Operation,
    version: u8,
    code: u64,
) {
    let connection = peer.connect(member.clone(), wire::ALPN).await.unwrap();
    let request = Request {
        key: Key {
            member: *member.id.as_bytes(),
            request: rand::random(),
        },
        remaining_ms: 1000,
        operation,
    };
    let mut bytes = Vec::new();
    wire::write_request(&mut bytes, &request).await.unwrap();
    bytes[4] = version;
    if let Ok((mut send, _recv)) = connection.open_bi().await {
        let _ = send.write_all(&bytes).await;
        let _ = send.finish();
    }
    let reason = connection.closed().await;
    assert!(
        matches!(&reason, ConnectionError::ApplicationClosed(close) if u64::from(close.error_code) == code),
        "{reason:?}"
    );
}

struct Peers {
    operator: SecretKey,
    stranger: SecretKey,
    enrolled: SecretKey,
    admitted: SecretKey,
    substitute: SecretKey,
}

async fn contract(
    clock: &FixtureClock,
    tasks: &TaskSpawner,
    member: EndpointAddr,
    peers: Peers,
    cgroup: &Path,
) {
    let operator = endpoint(peers.operator, &[]).await;
    let stranger = endpoint(peers.stranger, &[]).await;
    let enrolled = endpoint(peers.enrolled, &[]).await;
    let admitted = endpoint(peers.admitted, &[]).await;
    let substitute = endpoint(peers.substitute, &[]).await;
    let client = Client::new(operator.clone(), clock.0.clone()).unwrap();
    let initial = ready(&client, &member, clock).await;
    let Page::Summary(summary_row) = initial.page else {
        panic!("missing summary");
    };
    let capacity = summary_row.capacity.unwrap();
    assert_eq!(capacity.rootfs, ["fixture"]);
    let sections = |section| Operation::Resources {
        at: Some(initial.revision),
        section,
    };
    let Outcome::Resources(topology) =
        control(&client, &member, sections(Section::Topology { offset: 0 })).await
    else {
        panic!("missing topology");
    };
    let Page::Topology { cores, .. } = topology.page else {
        panic!("missing core list");
    };
    let cores: Vec<_> = cores
        .into_iter()
        .filter(|core| core.eligible)
        .take(2)
        .map(|core| core.identity)
        .collect();
    assert_eq!(cores.len(), 2);
    let offered_ram = (1_i64 << 53) + 1;
    let offer = Operation::Offer {
        expected: initial.offer_revision,
        ram: offered_ram,
        workspace: 2 * WORKSPACE,
        pool: Some(capacity.pool),
        cores,
    };
    let Outcome::Offer { revision } = control(&client, &member, offer.clone()).await else {
        panic!("missing offer ack");
    };
    assert_eq!(revision, initial.offer_revision + 1);
    reject(
        &client,
        &member,
        sections(Section::Offered { offset: 0 }),
        Code::Conflict,
    )
    .await;
    let Outcome::Created {
        id,
        phase: Phase::Pending,
        replay: false,
    } = control(&client, &member, create("transport-original")).await
    else {
        panic!("missing Create receipt");
    };
    phase(&client, &member, clock, id, Phase::Running).await;
    let state = ready(&client, &member, clock).await;
    let Page::Summary(resources) = state.page else {
        panic!("missing summary");
    };
    assert_eq!(resources.offered_ram, offered_ram);
    let Outcome::Resources(held) = control(
        &client,
        &member,
        Operation::Resources {
            at: Some(state.revision),
            section: Section::Held { after: None },
        },
    )
    .await
    else {
        panic!("missing held page");
    };
    assert!(
        matches!(held.page, Page::Held { instance: Some(row), next: None } if row.id == id && row.rootfs_generation == [0x66; 16])
    );
    let before = observed(cgroup);
    assert_eq!(
        (
            before.member,
            before.workspace,
            before.backing.len(),
            before.mounts.len(),
            before.leaves.len(),
            before.loops.lines().count()
        ),
        ((1, 1, 1), 1, 1, 1, 1, 1)
    );
    let argv = || vec!["/exec-probe".into(), "record".into()];
    let denied = [
        summary(),
        Operation::Refresh,
        Operation::Offer {
            expected: revision,
            ram: 0,
            workspace: 0,
            pool: None,
            cores: Vec::new(),
        },
        create("not-authorized"),
        Operation::Instance { id },
        Operation::Terminate { id },
        Operation::Exec { id, argv: argv() },
    ];
    for (peer, code) in [
        (&stranger, 0),
        (&enrolled, 1),
        (&admitted, 1),
        (&substitute, 1),
    ] {
        for op in denied.clone() {
            clock
                .fuse(CALL, declined(peer, &member, op, 1, code))
                .await
                .unwrap();
        }
    }
    clock
        .fuse(CALL, declined(&operator, &member, denied[2].clone(), 2, 3))
        .await
        .unwrap();
    assert_eq!(observed(cgroup), before);
    let mount = Path::new("/state/mounts").join(format!("{:032x}", u128::from_be_bytes(id)));
    assert!(
        !mount.join("data/exec-count").exists(),
        "denied Exec changed the live workspace"
    );
    let Outcome::Resources(after_denials) = control(&client, &member, summary()).await else {
        panic!("missing summary");
    };
    assert_eq!(
        after_denials.revision, state.revision,
        "denied Refresh changed readiness"
    );
    println!(
        "P01: stranger, seeded, admitted shell/copy-only, and substituted identities denied all seven machine operations; ledger, cgroup, journal, loop, mount, backing and guest marker unchanged"
    );

    let old = endpoint(key(), &[SHELL]).await;
    refuses_handshake(
        clock,
        &old,
        reject(
            &client,
            &address(&old),
            create("no-shell-fallback"),
            Code::Unsupported,
        ),
    )
    .await;
    println!(
        "P08: explicit unsupported for shell-only peer and wrong frame version; no fallback or mutation"
    );
    correlation(clock, &client, operator.id(), member.id, id).await;
    assert_eq!(observed(cgroup), before);

    assert_eq!(
        control(&client, &member, Operation::Refresh).await,
        Outcome::Refreshed
    );
    assert!(
        matches!(control(&client, &member, create("transport-original")).await, Outcome::Created { id: replay, replay: true, .. } if replay == id)
    );
    let Call::Exec(mut actual) = client
        .call(
            member.clone(),
            Operation::Exec {
                id,
                argv: vec![
                    "/exec-probe".into(),
                    "binary".into(),
                    "$(not a command); * ' \" \\ \n".into(),
                    "".into(),
                ],
            },
            CALL,
        )
        .await
        .unwrap()
    else {
        panic!("missing Exec stream");
    };
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    loop {
        match actual.next().await.unwrap().unwrap() {
            ExecEvent::Stdout(data) => stdout.extend(data),
            ExecEvent::Stderr(data) => stderr.extend(data),
            ExecEvent::Terminal(end) => {
                assert_eq!(end, ExecEnd::Exited(7));
                break;
            }
        }
    }
    assert!(
        stdout == pattern(10019, 7),
        "stdout bytes differ (got {})",
        stdout.len()
    );
    assert!(
        stderr == pattern(6031, 201),
        "stderr bytes differ (got {})",
        stderr.len()
    );
    assert!(actual.next().await.unwrap().is_none());
    let Call::Exec(mut witness) = client
        .call(member.clone(), Operation::Exec { id, argv: argv() }, CALL)
        .await
        .unwrap()
    else {
        panic!("missing guest witness");
    };
    assert_eq!(
        witness.next().await.unwrap(),
        Some(ExecEvent::Terminal(ExecEnd::Exited(0)))
    );
    assert_eq!(fs::read(mount.join("data/exec-count")).unwrap(), b"x");
    assert!(
        matches!(control(&client, &member, Operation::Terminate { id }).await, Outcome::Terminated { id: replied, phase: Phase::ShuttingDown } if replied == id)
    );
    phase(&client, &member, clock, id, Phase::Terminated).await;
    let settled = observed(cgroup);
    assert!(
        settled.backing.is_empty()
            && settled.mounts.is_empty()
            && settled.leaves.is_empty()
            && settled.loops.is_empty()
    );
    assert_eq!(settled.member.1, 0);
    println!(
        "Pinned operator: readiness, exact offer, held state, Create replay, binary Exec with terminal, and verified workspace-deleting Terminate"
    );
    http::contract(clock, tasks, &operator, &client, &member, &enrolled, cgroup).await;
    versions::contract(clock, &client, cgroup).await;
}

fn pattern(len: usize, seed: usize) -> Vec<u8> {
    // The probe starts each stream with bytes resembling an init control frame.
    let mut prefix = [0; 45];
    for (offset, byte) in [
        (0, 43),
        (2, 1),
        (4, 0x82),
        (5, 0xff),
        (21, 1),
        (29, 1),
        (37, 1),
    ] {
        prefix[offset] = byte;
    }
    prefix
        .into_iter()
        .chain((0..len).map(|i| (seed + i * 29) as u8))
        .collect()
}

async fn refuses_handshake(clock: &FixtureClock, peer: &Endpoint, call: impl Future<Output = ()>) {
    let reject = async {
        while let Some(incoming) = peer.accept().await {
            assert!(incoming.await.is_err(), "unexpected successful handshake");
        }
    };
    tokio::pin!(reject);
    tokio::select! {
        biased;
        () = &mut reject => panic!("fixture peer stopped"),
        () = call => {}
    }
    assert!(
        clock
            .fuse(Duration::from_millis(200), &mut reject)
            .await
            .is_err()
    );
}

async fn correlation(
    clock: &FixtureClock,
    client: &Client,
    operator: PublicKey,
    original: PublicKey,
    instance: Id,
) {
    // This responder is not a configured member peer: production SWIM join
    // attempts must not be mistaken for the solicited machine request.
    let peer = endpoint(key(), &[wire::ALPN]).await;
    let selected = address(&peer);
    let decoy = endpoint(key(), &[wire::ALPN]).await;
    let decoy_address = address(&decoy);
    let substitute =
        EndpointAddr::new(original).with_ip_addr(*decoy_address.ip_addrs().next().unwrap());
    // Use a fresh caller, so no previously authenticated direct path is cached.
    let isolated = endpoint(key(), &[]).await;
    let isolated = Client::new(isolated, clock.0.clone()).unwrap();
    refuses_handshake(
        clock,
        &decoy,
        reject(
            &isolated,
            &substitute,
            Operation::Instance { id: instance },
            Code::Unavailable,
        ),
    )
    .await;
    for case in 0..4 {
        let respond = async {
            let connection = peer.accept().await.unwrap().await.unwrap();
            assert_eq!(connection.remote_id(), operator);
            assert_eq!(connection.alpn(), wire::ALPN);
            let (mut send, mut recv) = connection.accept_bi().await.unwrap();
            let request = wire::read_request(&mut recv).await.unwrap();
            let mut key = request.key;
            let mut id = instance;
            match case {
                0 => key.member = *original.as_bytes(),
                1 => key.request[0] ^= 1,
                2 => id[0] ^= 1,
                _ => {}
            }
            let result = if case == 3 {
                Outcome::Exec {
                    id,
                    epoch: 2,
                    sequence: 1,
                }
            } else {
                Outcome::Terminated {
                    id,
                    phase: Phase::ShuttingDown,
                }
            };
            wire::write_response(&mut send, &Response { key, result })
                .await
                .unwrap();
            if case == 3 {
                wire::write_exec(
                    &mut send,
                    &ExecFrame {
                        key: ExecKey {
                            request: key,
                            id,
                            epoch: 1,
                            sequence: 1,
                        },
                        event: ExecEvent::Terminal(ExecEnd::Exited(0)),
                    },
                )
                .await
                .unwrap();
            }
            let _ = send.finish();
            let _ = connection.closed().await;
        };
        let call = async {
            if case == 3 {
                let Call::Exec(mut stream) = client
                    .call(
                        selected.clone(),
                        Operation::Exec {
                            id: instance,
                            argv: vec!["/unused".into()],
                        },
                        CALL,
                    )
                    .await
                    .unwrap()
                else {
                    panic!("missing Exec ack");
                };
                assert_eq!(stream.next().await.unwrap_err().code, Code::Unknown);
            } else {
                reject(
                    client,
                    &selected,
                    Operation::Terminate { id: instance },
                    Code::Unknown,
                )
                .await;
            }
        };
        clock
            .fuse(CALL, async {
                tokio::join!(respond, call);
            })
            .await
            .unwrap();
    }
    println!(
        "P05: rejects TLS identity substitution, wrong reply member/request/instance, stale resource revision, and stale Exec epoch"
    );
}
