//! Disposable Resources browser fixture: production operator, two native
//! members, a private relay, and a separate fixture control listener.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::TcpListener;
use std::os::fd::OwnedFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::PathBuf;

use iroh_relay::server::{RelayConfig, Server, ServerConfig};
use rusqlite::OptionalExtension;
use rustix::fs::{Mode, OFlags, open, openat};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde_json::{Value, json};
use swactor_engine::{ActorCompletion, TaskSpawner};
use swactor_machine::model::{Bytes, CoreId, CpuId, Offer, StoreId, WorkspacePoolId};
use swactor_machine::store::Ledger;
use tokio::sync::oneshot;

use super::{
    Command, Connection, Duration, Engine, FIXTURE, FixtureClock, Instant, Ipv4Addr, JOURNAL,
    MEMBER, OpenFlags, Path, PublicKey, RAM, RuntimeParts, STORE, TokioBackend, TokioConfig,
    WORKSPACE, command_output, fs, require_vm, stage_identity, systemctl,
};

const MODE: &str = "resources-browser";
const FIRST: &str = "fixture-unready";
const SECOND: &str = "fixture-ready";
const SECOND_UNIT: &str = "switchboard-machine-member-second.service";
const FIRST_WORKSPACE_UNIT: &str = "switchboard-machine-workspace.service";
const SECOND_WORKSPACE_UNIT: &str = "switchboard-machine-workspace-second.service";
const OPERATOR_UNIT: &str = "swactor-fixture-operator.service";
const MISSING: &str = "/state/rootfs/proc";
const REVISION: i64 = (1_i64 << 53) + 1;
const SEED_RAM: i64 = (1_i64 << 53) + 1;
const SECOND_STORE: &str = "/state/fixture/ledger-second/ledger.sqlite3";
const SECOND_JOURNAL: &str = "/state/workspace-second/workspace.sqlite3";
const DROP_CREATE_ARM: &str = "/run/swactor-browser-drop-create";
const LAUNCHER: &str = "/state/launcher";
const SECOND_LAUNCHER: &str = "/state/launcher-second";
const WORKSPACE_PAUSE_LIMIT: Duration = Duration::from_secs(20);
const MARKERS: &[&str] = &[
    "check",
    "exec-count",
    "disconnect-ready",
    "disconnect-written",
    "early-eof-ready",
    "inherited-ready",
    "paced-pipe-ready",
    "quiet-ready",
];

fn json_file(path: impl AsRef<Path>, value: Value) {
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}

fn stage_member(
    name: &str,
    unit: &str,
    suffix: &str,
    pool_uuid: &str,
    rootfs: &str,
    operator: PublicKey,
) -> PublicKey {
    let dir = Path::new(FIXTURE).join(name);
    let node = stage_identity(&dir);
    let access = dir.join("access.json");
    let mut peers = serde_json::Map::new();
    peers.insert(
        operator.to_string(),
        json!({"label": "fixture-operator", "caps": ["shell", "copy", "telemetry", "machine"]}),
    );
    json_file(
        &access,
        json!({"version": 1, "node": node, "peers": peers, "blocked": []}),
    );
    fs::set_permissions(&access, fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::chown(&access, Some(1000), Some(1000)).unwrap();
    let config = format!("/etc/switchboard/{name}.json");
    let pool = format!("/pool{suffix}");
    json_file(
        &config,
        json!({
            "ledger_directory": format!("{FIXTURE}/ledger{suffix}"),
            "store_id": fs::read_to_string(format!("{FIXTURE}/store-id{suffix}")).unwrap(),
            "workspace_pool": { "directory": pool, "filesystem_uuid": pool_uuid, "directory_inode": fs::metadata(&pool).unwrap().ino() },
            "workspace_mounts": format!("/state/mounts{suffix}"),
            "workspace_socket": format!("/state/workspace{suffix}.sock"),
            "launcher": format!("{LAUNCHER}{suffix}"), "bwrap": "/usr/bin/bwrap", "static_init": "/usr/bin/swactor-machine-init", "pid_limit": 48,
            "rootfs": [{ "id": "fixture", "generation": "66666666-6666-6666-6666-666666666666", "directory": rootfs, "architecture_executable": "bin/busybox" }],
        }),
    );
    let dropin = format!("/run/systemd/system/{unit}.d");
    fs::create_dir_all(&dropin).unwrap();
    fs::write(format!("{dropin}/resources.conf"), format!(
        "[Service]\nExecStart=\nExecStart=/bin/switchboard --state {} --name {name} --dashboard-port 0 --machine-config {config}\nRestart=no\nMemoryMax=448M\n",
        dir.display(),
    )).unwrap();
    node
}

#[test]
#[ignore = "requires isolated Resources browser VM as its unprivileged member user"]
fn seed_offer() {
    assert_eq!(rustix::process::geteuid().as_raw(), 1000);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract")
            .unwrap()
            .trim(),
        MODE
    );
    assert_eq!(
        fs::read_to_string("/proc/1/comm").unwrap().trim(),
        "systemd"
    );
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|part| part == "swactor_systemd_fixture=stage19")
    );
    let db = Connection::open(SECOND_STORE).unwrap();
    let id: Vec<u8> = db
        .query_one("SELECT store_uuid FROM metadata", [], |row| row.get(0))
        .unwrap();
    let mut ledger = Ledger::open(
        Path::new(SECOND_STORE).parent().unwrap(),
        StoreId::from_bytes(id.try_into().unwrap()),
    )
    .unwrap();
    // The VM uses one thread per core. Read the actual identities, not CPU
    // indices guessed from the VMM topology arguments.
    let cores = (0..2)
        .map(|cpu| {
            let dir = format!("/sys/devices/system/cpu/cpu{cpu}/topology");
            let read = |name| fs::read_to_string(format!("{dir}/{name}")).unwrap();
            let level = |name| {
                fs::read_to_string(format!("{dir}/{name}"))
                    .ok()
                    .and_then(|value| value.trim().parse().ok())
            };
            assert_eq!(read("thread_siblings_list").trim(), cpu.to_string());
            CoreId::new(
                level("physical_package_id"),
                level("die_id"),
                read("core_id").trim().parse().unwrap(),
                vec![CpuId(cpu)],
            )
            .unwrap()
        })
        .collect();
    let pool = WorkspacePoolId {
        directory: "/pool-second".into(),
        filesystem_uuid: 0x22345678_1234_4abc_8def_1234567890ab_u128.to_be_bytes(),
        directory_inode: fs::metadata("/pool-second").unwrap().ino(),
    };
    let offer = Offer::new(
        cores,
        Bytes::new(SEED_RAM.into()).unwrap(),
        Bytes::new((2 * WORKSPACE).into()).unwrap(),
        pool,
    )
    .unwrap();
    assert_eq!(ledger.put_offer(0, &offer).unwrap(), 1);
    drop(ledger);
    assert_eq!(
        db.execute(
            "UPDATE metadata SET offer_revision = ?1, state_revision = ?2 WHERE singleton=1",
            [REVISION, REVISION + 2]
        )
        .unwrap(),
        1
    );
}

#[test]
#[ignore = "requires independently supervised isolated systemd VM"]
fn two_member_browser_fixture() {
    require_vm(MODE);
    let port: u16 = fs::read_to_string("/etc/swactor-browser-port")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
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
    let tasks = engine.task_spawner();
    let receive = ActorCompletion::new();
    let send = receive.clone();
    tasks.spawn(async move {
        let mut config = ServerConfig::default();
        config.relay = Some(RelayConfig::new((Ipv4Addr::LOCALHOST, 0)));
        let server = Server::spawn(config).await.unwrap();
        let url = server.http_url().unwrap();
        assert!(send.complete((server, url)).is_ok());
    });
    let (_relay, relay_url) = receive.wait_deadline(Duration::from_secs(10)).unwrap();
    let op_dir = Path::new(FIXTURE).join("operator");
    let operator = stage_identity(&op_dir);
    json_file(
        "/bin/bootstrap.json",
        json!({ "version": 2, "relay_url": relay_url, "peers": [] }),
    );
    let rootfs_copy = command_output(Command::new("/bin/busybox").args([
        "cp",
        "-a",
        "/state/rootfs",
        "/state/rootfs-second",
    ]))
    .unwrap();
    assert!(rootfs_copy.status.success(), "{rootfs_copy:?}");
    fs::copy(LAUNCHER, SECOND_LAUNCHER).unwrap();
    fs::remove_dir(MISSING).unwrap();
    let first = stage_member(
        FIRST,
        MEMBER,
        "",
        "12345678-1234-4abc-8def-1234567890ab",
        "/state/rootfs",
        operator,
    );
    let second = stage_member(
        SECOND,
        SECOND_UNIT,
        "-second",
        "22345678-1234-4abc-8def-1234567890ab",
        "/state/rootfs-second",
        operator,
    );
    let seed = command_output(Command::new("/bin/setpriv").args([
        "--reuid=1000",
        "--regid=1000",
        "--clear-groups",
        "/bin/machine-contract",
        "--ignored",
        "--exact",
        "--nocapture",
        "resources_browser::seed_offer",
    ]))
    .unwrap();
    assert!(seed.status.success(), "{seed:?}");
    let mut operator_peers = serde_json::Map::new();
    for node in [first, second] {
        operator_peers.insert(
            node.to_string(),
            json!({"caps": ["shell", "copy", "telemetry", "machine"]}),
        );
    }
    json_file(
        op_dir.join("access.json"),
        json!({"version": 1, "node": operator, "peers": operator_peers, "blocked": []}),
    );
    json_file(
        op_dir.join("names.json"),
        json!({ "version": 1, "node": operator, "names": { (FIRST): first, (SECOND): second } }),
    );
    for path in [op_dir.join("access.json"), op_dir.join("names.json")] {
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::chown(&path, Some(1000), Some(1000)).unwrap();
    }
    fs::write(format!("/run/systemd/system/{OPERATOR_UNIT}"), format!(
        "[Service]\nType=exec\nUser=switchboard\nExecStart=/bin/switchboard --state {} --name fixture-operator --dashboard-port {port}\n",
        op_dir.display(),
    )).unwrap();
    systemctl(&["daemon-reload"]);
    systemctl(&["start", MEMBER, SECOND_UNIT, OPERATOR_UNIT]);
    let op_pid = pid(OPERATOR_UNIT);
    let first_pid = pid(MEMBER);
    let api = FixtureApi::connect(port, &tasks, clock);
    let first_path = member_path(first);
    let second_path = member_path(second);
    let first_summary = api.until("first member unready", || {
        let value = api.request("GET", &format!("{first_path}/resources"));
        (value["page"]["readiness"]["kind"] == "unready").then_some(value)
    });
    assert_eq!(first_summary["offer_revision"], "0");
    assert_eq!(first_summary["page"]["offered_ram"], "0");
    assert_eq!(first_summary["page"]["offered_workspace"], "0");
    let second_summary = api.until("second member ready", || api.ready(&second_path));
    assert_eq!(second_summary["offer_revision"], REVISION.to_string());
    assert_eq!(
        second_summary["revision"]["state"],
        (REVISION + 2).to_string()
    );
    assert_eq!(second_summary["page"]["offered_ram"], SEED_RAM.to_string());
    let members = [
        FixtureMember {
            label: "first",
            path: &first_path,
            unit: MEMBER,
            workspace_unit: FIRST_WORKSPACE_UNIT,
            cgroup: unit_cgroup(MEMBER),
            store: STORE,
            journal: JOURNAL,
            pool: "/pool",
            mounts: "/state/mounts",
            launcher: LAUNCHER,
        },
        FixtureMember {
            label: "second",
            path: &second_path,
            unit: SECOND_UNIT,
            workspace_unit: SECOND_WORKSPACE_UNIT,
            cgroup: unit_cgroup(SECOND_UNIT),
            store: SECOND_STORE,
            journal: SECOND_JOURNAL,
            pool: "/pool-second",
            mounts: "/state/mounts-second",
            launcher: SECOND_LAUNCHER,
        },
    ];
    let mut faults = [Faults::default(), Faults::default()];

    // QEMU forwards the private host control.sock to this guest-only port.
    let control = TcpListener::bind((Ipv4Addr::new(10, 0, 2, 15), 1023)).unwrap();
    println!(
        "RESOURCES_BROWSER_READY first={first} second={second} operator_pid={op_pid} first_pid={first_pid}"
    );
    let first_process = pidfd_open(
        Pid::from_raw(first_pid.try_into().unwrap()).unwrap(),
        PidfdFlags::empty(),
    )
    .unwrap();
    let mut paused = false;
    let mut held: Option<String> = None;
    let mut offline = false;
    let mut line = String::new();
    loop {
        let (peer, _) = control.accept().unwrap();
        line.clear();
        match BufReader::new(&peer).take(1024).read_line(&mut line) {
            Ok(_) if line.ends_with('\n') => {}
            Ok(_) => continue,
            Err(error) => {
                eprintln!("fixture control request: {error}");
                continue;
            }
        }
        let command = line.trim();
        let response = match command {
            "repair" if !Path::new(MISSING).exists() => {
                fs::create_dir(MISSING).unwrap();
                json!({"repaired": MISSING, "operator_pid": pid(OPERATOR_UNIT), "first_pid": pid(MEMBER)})
            }
            "hold" if held.is_none() && Path::new(MISSING).exists() => {
                let instance = api.action(
                    &format!("{first_path}/instances"),
                    &json!({
                        "token": "fixture-held", "rootfs": "fixture", "cores": 1,
                        "ram": RAM.to_string(), "workspace": WORKSPACE.to_string(),
                    }),
                );
                let id = instance["id"]
                    .as_str()
                    .unwrap_or_else(|| panic!("fixture Create failed: {instance}"))
                    .to_owned();
                wait_phase(&api, &first_path, &id, "running");
                held = Some(id.clone());
                json!({"held": id})
            }
            "offline" if !offline => {
                assert!(
                    faults[1].workspace_pause.is_none(),
                    "resume second workspace before stopping its member"
                );
                systemctl(&["stop", SECOND_UNIT]);
                offline = true;
                json!({"offline": SECOND, "second_pid": pid(SECOND_UNIT)})
            }
            "pause" if !paused => {
                pidfd_send_signal(&first_process, Signal::STOP).unwrap();
                api.until("first member stopped", || {
                    fs::read_to_string(format!("/proc/{first_pid}/status"))
                        .ok()?
                        .lines()
                        .any(|line| line.starts_with("State:\tT"))
                        .then_some(())
                });
                paused = true;
                println!("RESOURCES_BROWSER_BARRIER paused first_pid={first_pid}");
                json!({"paused": first_pid})
            }
            "resume" if paused => {
                pidfd_send_signal(&first_process, Signal::CONT).unwrap();
                paused = false;
                println!("RESOURCES_BROWSER_BARRIER resumed first_pid={first_pid}");
                json!({"resumed": first_pid})
            }
            "inspect" if !paused => {
                let value = inspect(&api, &members, offline);
                println!("RESOURCES_BROWSER_INSPECT {value}");
                value
            }
            "finish" => {
                if paused {
                    pidfd_send_signal(&first_process, Signal::CONT).unwrap();
                }
                assert!(
                    !Path::new(DROP_CREATE_ARM).exists(),
                    "armed Create response cut was not consumed"
                );
                for fault in &mut faults {
                    assert!(
                        fault.pins.is_empty(),
                        "release all fixture workspace pins before finish"
                    );
                    assert!(
                        fault.release_rollback.is_none(),
                        "disarm the fixture release rollback before finish"
                    );
                    if let Some(launcher) = fault.launcher.take() {
                        launcher.restore();
                    }
                    if let Some(workspace) = fault.workspace_pause.take() {
                        workspace.resume();
                    }
                }
                let before = inspect(&api, &members, offline);
                for member in &members {
                    let not_terminated = before[member.label]["held"].as_array().unwrap();
                    assert!(
                        not_terminated.iter().all(|row| {
                            member.label == "first" && row["id"].as_str() == held.as_deref()
                        }),
                        "browser left instances unconfirmed on {}: {not_terminated:?}",
                        member.label
                    );
                }
                if let Some(id) = held.take() {
                    api.request("POST", &format!("{first_path}/instances/{id}/terminate"));
                    wait_phase(&api, &first_path, &id, "terminated");
                }
                let after = inspect(&api, &members, offline);
                for member in &members {
                    let ledger = &after[member.label];
                    assert_eq!(ledger["held"], json!([]));
                    assert_eq!(ledger["held_cpu_total"], 0);
                    assert_eq!(ledger["unsettled_operations"], 0);
                    assert_eq!(ledger["unremoved_workspaces"], 0);
                    assert!(
                        fs::read_dir(member.mounts).unwrap().next().is_none(),
                        "native mountpoint directory not empty on {}",
                        member.label
                    );
                }
                assert_eq!(
                    after["native"],
                    json!({"loops": "", "mounts": [], "leaves": [], "backing": []})
                );
                assert_eq!(
                    after["native_second"],
                    json!({"mounts": [], "leaves": [], "backing": []})
                );
                assert_eq!(pid(OPERATOR_UNIT), op_pid);
                assert_eq!(pid(MEMBER), first_pid);
                println!(
                    "RESOURCES_BROWSER_FINISH {}",
                    json!({"before": before, "after": after})
                );
                json!({"finished": true})
            }
            command => lifecycle_command(command, &api, &members, &mut faults, paused, offline),
        };
        let mut output = BufWriter::new(peer);
        let result = writeln!(output, "{response}").and_then(|()| output.flush());
        if command == "finish" {
            result.expect("write fixture finish acknowledgement");
            println!("SWACTOR_RESOURCES_BROWSER_OK");
            return;
        }
        if let Err(error) = result {
            eprintln!("fixture control reply: {error}");
        }
    }
}

fn pid(unit: &str) -> u32 {
    systemctl(&["show", unit, "-p", "MainPID", "--value"])
        .trim()
        .parse()
        .unwrap()
}
fn unit_cgroup(unit: &str) -> PathBuf {
    let cgroup = systemctl(&["show", unit, "-p", "ControlGroup", "--value"]);
    Path::new("/sys/fs/cgroup").join(cgroup.trim().strip_prefix('/').unwrap())
}

struct FixtureMember<'a> {
    label: &'static str,
    path: &'a str,
    unit: &'static str,
    workspace_unit: &'static str,
    cgroup: PathBuf,
    store: &'static str,
    journal: &'static str,
    pool: &'static str,
    mounts: &'static str,
    launcher: &'static str,
}

#[derive(Default)]
struct Faults {
    launcher: Option<DisabledLauncher>,
    workspace_pause: Option<WorkspacePause>,
    pins: BTreeMap<[u8; 16], OwnedFd>,
    release_rollback: Option<ReleaseRollback>,
}

struct ReleaseRollback {
    id: [u8; 16],
    dev: u64,
    inode: u64,
    birth: std::time::SystemTime,
}

struct DisabledLauncher {
    path: &'static str,
    saved: PathBuf,
}

impl DisabledLauncher {
    fn new(path: &'static str) -> Self {
        let saved = PathBuf::from(format!("{path}.fault-disabled"));
        assert!(
            !saved.exists(),
            "fixture launcher backup already exists: {saved:?}"
        );
        fs::rename(path, &saved).unwrap();
        Self { path, saved }
    }

    fn restore(self) {
        assert!(!Path::new(self.path).exists());
        fs::rename(&self.saved, self.path).unwrap();
    }
}

impl Drop for DisabledLauncher {
    fn drop(&mut self) {
        if !Path::new(self.path).exists()
            && let Err(error) = fs::rename(&self.saved, self.path)
        {
            eprintln!("failed to restore fixture launcher {}: {error}", self.path);
        }
    }
}

// A separate timer resumes the workspace owner even if the control client
// disappears. While stopped it cannot handle Prepare, but the member still
// serves Create and Instance, with a larger native startup budget (30s).
struct WorkspacePause {
    pid: u32,
    release: Option<oneshot::Sender<()>>,
    resumed: ActorCompletion<rustix::io::Result<()>>,
}

impl WorkspacePause {
    fn new(api: &FixtureApi<'_>, pid: u32) -> Self {
        assert!(pid > 1);
        let process = pidfd_open(
            Pid::from_raw(pid.try_into().unwrap()).unwrap(),
            PidfdFlags::empty(),
        )
        .unwrap();
        let (release, wait) = oneshot::channel();
        let resumed = ActorCompletion::new();
        let report = resumed.clone();
        let clock = api.clock.clone();
        pidfd_send_signal(&process, Signal::STOP).unwrap();
        api.tasks.spawn(async move {
            let _ = clock.fuse(WORKSPACE_PAUSE_LIMIT, wait).await;
            let _ = report.complete(pidfd_send_signal(&process, Signal::CONT));
        });
        let pause = Self {
            pid,
            release: Some(release),
            resumed,
        };
        api.until("workspace owner stopped", || {
            fs::read_to_string(format!("/proc/{pid}/status"))
                .ok()?
                .lines()
                .any(|line| line.starts_with("State:\tT"))
                .then_some(())
        });
        pause
    }

    fn resume(mut self) {
        self.request_resume().unwrap().unwrap();
    }

    fn request_resume(&mut self) -> Option<rustix::io::Result<()>> {
        let _ = self.release.take()?.send(());
        self.resumed.wait_deadline(Duration::from_secs(2))
    }
}

impl Drop for WorkspacePause {
    fn drop(&mut self) {
        let _ = self.request_resume();
    }
}

fn lifecycle_command(
    command: &str,
    api: &FixtureApi<'_>,
    members: &[FixtureMember<'_>; 2],
    faults: &mut [Faults; 2],
    paused: bool,
    second_offline: bool,
) -> Value {
    let unavailable = || {
        json!({
            "error": "command unavailable",
            "commands": ["inspect", "repair", "hold", "pause", "resume", "offline", "finish",
                "launcher-off <first|second>", "launcher-on <first|second>",
                "pause-workspace <first|second>", "resume-workspace <first|second>",
                "drop-create <first|second>",
                "rollback-release <first|second> <id>", "restore-release <first|second> <id>",
                "instance <first|second> <id>", "token <first|second> <token>",
                "pin <first|second> <id>", "release <first|second> <id>"]
        })
    };
    let mut args = command.split_ascii_whitespace();
    let op = args.next();
    let (index, reachable) = match args.next() {
        Some("first") => (0, !paused),
        Some("second") => (1, !second_offline),
        _ => return unavailable(),
    };
    let arg = args.next();
    if args.next().is_some() {
        return unavailable();
    }
    let member = &members[index];
    let fault = &mut faults[index];
    let label = member.label;
    match (op, arg) {
        (Some("drop-create"), None) if reachable => {
            let node = member.path.rsplit('/').next().unwrap();
            assert!(
                node.len() == 64
                    && node
                        .bytes()
                        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            );
            match fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(DROP_CREATE_ARM)
            {
                Ok(mut arm) => {
                    arm.write_all(node.as_bytes()).unwrap();
                    json!({"drop_create": "armed", "member": label, "node": node})
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    json!({"error": "Create response cut already armed"})
                }
                Err(error) => panic!("failed to arm Create response cut: {error}"),
            }
        }
        (Some("launcher-off"), None)
            if reachable && fault.launcher.is_none() && fault.workspace_pause.is_none() =>
        {
            if api.ready(member.path).is_none() {
                return json!({"error": "member is not ready", "member": label});
            }
            fault.launcher = Some(DisabledLauncher::new(member.launcher));
            json!({"launcher": "disabled", "member": label})
        }
        (Some("launcher-on"), None) if fault.launcher.is_some() => {
            fault.launcher.take().unwrap().restore();
            json!({"launcher": "restored", "member": label})
        }
        (Some("pause-workspace"), None)
            if reachable && fault.workspace_pause.is_none() && fault.launcher.is_none() =>
        {
            if api.ready(member.path).is_none() {
                return json!({"error": "member is not ready", "member": label});
            }
            let pause = WorkspacePause::new(api, pid(member.workspace_unit));
            let pid = pause.pid;
            fault.workspace_pause = Some(pause);
            json!({"paused_workspace": pid, "member": label, "max_pause_seconds": WORKSPACE_PAUSE_LIMIT.as_secs()})
        }
        (Some("resume-workspace"), None) if fault.workspace_pause.is_some() => {
            let pause = fault.workspace_pause.take().unwrap();
            let pid = pause.pid;
            pause.resume();
            json!({"resumed_workspace": pid, "member": label})
        }
        (Some("token"), Some(token)) => {
            let db = read_only(member.store);
            let id = db
                .query_row(
                    "SELECT lower(hex(id)) FROM instances WHERE token=?1",
                    [token],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .unwrap();
            id.map_or_else(
                || json!({"error": "unknown token", "token": token, "member": label}),
                |id| inspect_instance(api, member, &id, instance_id(&id).unwrap(), reachable),
            )
        }
        (
            Some("instance" | "pin" | "release" | "rollback-release" | "restore-release"),
            Some(id),
        ) => {
            let Some(bytes) = instance_id(id) else {
                return json!({"error": "invalid instance ID"});
            };
            match op.unwrap() {
                "instance" => inspect_instance(api, member, id, bytes, reachable),
                "pin" if reachable && !fault.pins.contains_key(&bytes) => {
                    let phase = read_only(member.store)
                        .query_row(
                            "SELECT phase FROM instances WHERE id=?1",
                            [bytes.as_slice()],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()
                        .unwrap();
                    if phase.as_deref() != Some("running")
                        || !mounts(member).iter().any(|(name, _)| name == id)
                    {
                        return json!({"error": "instance has no running workspace", "id": id, "member": label});
                    }
                    let data = open_data(&Path::new(member.mounts).join(id)).unwrap();
                    fault.pins.insert(bytes, data);
                    json!({"pinned": id, "member": label})
                }
                "release" if fault.pins.remove(&bytes).is_some() => {
                    json!({"released": id, "member": label})
                }
                "rollback-release" if reachable && fault.release_rollback.is_none() => {
                    let running = instance_ledger(member.store, &bytes)
                        .is_some_and(|row| row["phase"] == "running");
                    if !running {
                        return json!({"error": "instance is not running", "id": id, "member": label});
                    }
                    let backing =
                        fs::symlink_metadata(Path::new(member.pool).join(format!("{id}.img")))
                            .unwrap();
                    let rollback = ReleaseRollback {
                        id: bytes,
                        dev: backing.dev(),
                        inode: backing.ino(),
                        birth: backing.created().unwrap(),
                    };
                    let db = Connection::open_with_flags(
                        member.store,
                        OpenFlags::SQLITE_OPEN_READ_WRITE,
                    )
                    .unwrap();
                    db.execute_batch(&format!(
                        "CREATE TRIGGER fixture_browser_release_rollback BEFORE DELETE ON held_cpus
                         WHEN OLD.instance_id = X'{id}'
                         BEGIN SELECT RAISE(ABORT, 'fixture release rollback'); END;",
                    ))
                    .unwrap();
                    fault.release_rollback = Some(rollback);
                    json!({"release_rollback": "armed", "id": id, "member": label})
                }
                "restore-release"
                    if reachable
                        && fault
                            .release_rollback
                            .as_ref()
                            .is_some_and(|fault| fault.id == bytes) =>
                {
                    let rollback = fault.release_rollback.as_ref().unwrap();
                    let witness = inspect_instance(api, member, id, bytes, reachable);
                    assert_eq!(witness["ledger"]["phase"], "shutting_down");
                    let teardown = witness["ledger"]["operations"]
                        .as_array()
                        .unwrap()
                        .last()
                        .unwrap();
                    assert_eq!(teardown["kind"], "teardown");
                    assert_eq!(teardown["settled"], false);
                    assert!(
                        !witness["ledger"]["held_cpu_ids"]
                            .as_array()
                            .unwrap()
                            .is_empty()
                    );
                    assert_eq!(witness["journal"]["state"], 4);
                    assert_eq!(witness["native"]["mount_ids"], json!([]));
                    assert_eq!(witness["native"]["mountpoint_exists"], false);
                    assert_eq!(witness["native"]["backing"], Value::Null);
                    assert_eq!(witness["native"]["cgroup"], Value::Null);
                    let loops = backing_loops(rollback.dev, rollback.inode);
                    // An attached loop keeps its backing inode alive. If a
                    // linked image now owns that number with a different birth
                    // time, the loop can only belong to the new image.
                    let reused = !loops.is_empty()
                        && fs::read_dir(member.pool).unwrap().any(|entry| {
                            let meta = entry.unwrap().metadata().unwrap();
                            meta.dev() == rollback.dev
                                && meta.ino() == rollback.inode
                                && meta.created().unwrap() != rollback.birth
                        });
                    assert!(
                        loops.is_empty() || reused,
                        "fixture target still has native loops: {loops:?}"
                    );
                    let db = Connection::open_with_flags(
                        member.store,
                        OpenFlags::SQLITE_OPEN_READ_WRITE,
                    )
                    .unwrap();
                    db.execute_batch("DROP TRIGGER fixture_browser_release_rollback")
                        .unwrap();
                    fault.release_rollback = None;
                    println!("RESOURCES_BROWSER_RELEASE_ROLLBACK {witness}");
                    witness
                }
                _ => unavailable(),
            }
        }
        _ => unavailable(),
    }
}

fn instance_id(id: &str) -> Option<[u8; 16]> {
    if id.len() != 32
        || !id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    Some(u128::from_str_radix(id, 16).ok()?.to_be_bytes())
}

fn member_path(node: PublicKey) -> String {
    format!("/api/switchboard/machine/members/{node}")
}

struct FixtureApi<'a> {
    tasks: &'a TaskSpawner,
    clock: FixtureClock,
    origin: String,
    cookie: String,
    csrf: String,
}

impl<'a> FixtureApi<'a> {
    fn until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
        let end = Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(item) = probe() {
                return item;
            }
            assert!(Instant::now() < end, "fixture deadline waiting for {what}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn connect(port: u16, tasks: &'a TaskSpawner, clock: FixtureClock) -> Self {
        let mut api = Self {
            tasks,
            clock,
            origin: format!("http://127.0.0.1:{port}"),
            cookie: String::new(),
            csrf: String::new(),
        };
        api.until("operator HTTP authorization", || {
            api.curl("GET", "/api/switchboard/authorization", None, false)
                .and_then(|reply| serde_json::from_str::<Value>(&reply).ok())
                .filter(|value| value["available"] == true)
        });
        let response = api
            .curl(
                "POST",
                "/api/switchboard/authorization",
                Some(&json!({})),
                true,
            )
            .unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        api.cookie = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("set-cookie")
                    .then(|| value.trim().split(';').next().unwrap().to_owned())
            })
            .unwrap();
        api.csrf = serde_json::from_str::<Value>(body).unwrap()["csrf_token"]
            .as_str()
            .unwrap()
            .into();
        api
    }

    fn curl(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        authorize: bool,
    ) -> Option<String> {
        let mut cmd = Command::new("/bin/curl");
        cmd.args([
            "-q",
            "--noproxy",
            "*",
            "-sS",
            "--max-time",
            "8",
            "-X",
            method,
            "-H",
            &format!("Origin: {}", self.origin),
        ]);
        if authorize {
            cmd.args(["-i", "-H", "x-switchboard-authorize: 1"]);
        } else if !self.cookie.is_empty() {
            cmd.args([
                "--cookie",
                &self.cookie,
                "-H",
                &format!("x-switchboard-csrf: {}", self.csrf),
            ]);
        }
        if let Some(body) = body {
            cmd.args([
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                &body.to_string(),
            ]);
        }
        let out = command_output(cmd.arg(format!("{}{path}", self.origin))).unwrap();
        out.status
            .success()
            .then(|| String::from_utf8(out.stdout).unwrap())
    }

    fn request(&self, method: &str, path: &str) -> Value {
        if method == "POST" {
            return self.action(path, &json!({}));
        }
        self.curl(method, path, None, false)
            .map_or(Value::Null, |body| serde_json::from_str(&body).unwrap())
    }

    fn action(&self, path: &str, body: &Value) -> Value {
        let response = self
            .curl("POST", path, Some(body), false)
            .unwrap_or_else(|| panic!("fixture POST timed out: {path}"));
        serde_json::from_str(&response).unwrap()
    }

    fn ready(&self, member: &str) -> Option<Value> {
        let value = self.request("GET", &format!("{member}/resources"));
        (value["page"]["readiness"]["kind"] == "ready").then_some(value)
    }
}

fn wait_phase(api: &FixtureApi<'_>, member: &str, id: &str, phase: &str) {
    let path = format!("{member}/instances/{id}");
    api.until(phase, || {
        (api.request("GET", &path)["phase"] == phase).then_some(())
    });
}

fn inspect(api: &FixtureApi<'_>, members: &[FixtureMember<'_>; 2], offline: bool) -> Value {
    let [first, second] = members;
    let first_summary = api.request("GET", &format!("{}/resources", first.path));
    let second_summary = if offline {
        Value::Null
    } else {
        api.request("GET", &format!("{}/resources", second.path))
    };
    let mut native = native_inventory(first);
    native["loops"] = json!(loop_list("MAJ:MIN,BACK-INO,BACK-MAJ:MIN"));
    json!({
        "operator_pid": pid(OPERATOR_UNIT), "first_pid": pid(first.unit), "second_pid": pid(second.unit),
        "missing_prerequisite": (!Path::new(MISSING).exists()).then_some(MISSING),
        "first": ledger(first, first_summary),
        "second": ledger(second, second_summary),
        "native": native, "native_second": native_inventory(second),
    })
}

fn read_only(path: &str) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn ledger(member: &FixtureMember<'_>, summary: Value) -> Value {
    let db = read_only(member.store);
    let tx = db.unchecked_transaction().unwrap();
    let (offer, state, ram, workspace, cores, pool): (i64, i64, i64, i64, String, Option<String>) = tx.query_one(
        "SELECT m.offer_revision, m.state_revision, o.ram_bytes, o.workspace_bytes, lower(hex(o.cores)), CASE WHEN o.pool IS NOT NULL THEN lower(hex(o.pool)) END FROM metadata m, offer o",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
    ).unwrap();
    let mut stmt = tx
        .prepare(
            "SELECT lower(hex(id)), phase, ram_bytes, workspace_bytes,
        (SELECT count(*) FROM held_cpus WHERE instance_id = id), token FROM instances ORDER BY id",
        )
        .unwrap();
    let mut held = Vec::new();
    let mut instances = Vec::new();
    let mut rows = stmt.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let id = row.get::<_, String>(0).unwrap();
        let phase = row.get::<_, String>(1).unwrap();
        if phase != "terminated" {
            held.push(json!({"id": id, "phase": phase, "ram": row.get::<_, i64>(2).unwrap().to_string(),
                "workspace": row.get::<_, i64>(3).unwrap().to_string(), "held_cpus": row.get::<_, u32>(4).unwrap()}));
        }
        instances
            .push(json!({"id": id, "phase": phase, "token": row.get::<_, String>(5).unwrap()}));
    }
    let (held_cpu_total, unsettled_operations): (u32, u32) = tx.query_one(
        "SELECT (SELECT count(*) FROM held_cpus), (SELECT count(*) FROM native_operations WHERE settled=0)",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let unremoved_workspaces = read_only(member.journal)
        .query_one("SELECT count(*) FROM instances WHERE state<>4", [], |row| {
            row.get::<_, u32>(0)
        })
        .unwrap();
    json!({"offer_revision": offer.to_string(), "state_revision": state.to_string(), "ram": ram.to_string(), "workspace": workspace.to_string(),
        "cores_blob": cores, "pool_blob": pool, "held": held, "summary": summary, "instances": instances,
        "held_cpu_total": held_cpu_total, "unsettled_operations": unsettled_operations, "unremoved_workspaces": unremoved_workspaces})
}

fn inspect_instance(
    api: &FixtureApi<'_>,
    member: &FixtureMember<'_>,
    id: &str,
    bytes: [u8; 16],
    reachable: bool,
) -> Value {
    let Some(ledger) = instance_ledger(member.store, &bytes) else {
        return json!({"error": "unknown instance", "id": id, "member": member.label});
    };
    let http = if reachable {
        api.request("GET", &format!("{}/instances/{id}", member.path))
    } else {
        Value::Null
    };
    let journal = read_only(member.journal).query_row(
        "SELECT i.state, i.mount_id, i.loop_major, i.loop_minor, r.failure FROM instances i
         LEFT JOIN remove_progress r ON r.instance=i.instance WHERE i.instance=?1",
        [bytes.as_slice()], |row| Ok(json!({
            "state": row.get::<_, u32>(0)?, "mount_id": row.get::<_, Option<u64>>(1)?,
            "loop_major": row.get::<_, Option<u32>>(2)?, "loop_minor": row.get::<_, Option<u32>>(3)?,
            "remove_failure": row.get::<_, Option<u32>>(4)?,
        })),
    ).optional().unwrap();
    let mount = Path::new(member.mounts).join(id);
    let image = Path::new(member.pool).join(format!("{id}.img"));
    let leaf = member.cgroup.join(id);
    let mount_ids: Vec<_> = mounts(member)
        .into_iter()
        .filter_map(|(name, mount)| (name == id).then_some(mount))
        .collect();
    let markers: serde_json::Map<String, Value> = {
        let data = if mount_ids.is_empty() {
            None
        } else {
            open_data(&mount).ok()
        };
        MARKERS
            .iter()
            .map(|&name| {
                (
                    name.into(),
                    json!(data.as_ref().and_then(|data| read_marker(data, name))),
                )
            })
            .collect()
    };
    let backing = if_found(fs::symlink_metadata(&image));
    let loops = backing
        .as_ref()
        .map_or_else(Vec::new, |meta| backing_loops(meta.dev(), meta.ino()));
    json!({
        "member": member.label, "id": id, "ledger": ledger, "http": http, "journal": journal,
        "native": {
            "mount_ids": mount_ids,
            "mountpoint_exists": if_found(fs::symlink_metadata(&mount)).is_some(),
            "backing": backing.map(|meta| json!({"inode": meta.ino(), "blocks": meta.blocks()})),
            "cgroup": if_found(fs::read_to_string(leaf.join("cpuset.cpus"))).map(|cpus| json!({
                "cpuset_cpus": cpus.trim(), "events": fs::read_to_string(leaf.join("cgroup.events")).unwrap(),
            })),
            "loops": loops, "markers": markers,
        },
    })
}

fn instance_ledger(path: &str, id: &[u8; 16]) -> Option<Value> {
    let db = read_only(path);
    let tx = db.unchecked_transaction().unwrap();
    let mut result = tx.query_row(
        "SELECT i.token, i.phase, i.ram_bytes, i.workspace_bytes, i.rootfs_id, d.startup_error, d.cleanup_error
         FROM instances i LEFT JOIN instance_diagnostics d ON d.instance_id=i.id WHERE i.id=?1",
        [id.as_slice()], |row| Ok(json!({
            "token": row.get::<_, String>(0)?, "phase": row.get::<_, String>(1)?,
            "ram": row.get::<_, i64>(2)?.to_string(), "workspace": row.get::<_, i64>(3)?.to_string(),
            "rootfs": row.get::<_, String>(4)?, "startup_error": row.get::<_, Option<String>>(5)?,
            "cleanup_error": row.get::<_, Option<String>>(6)?,
        })),
    ).optional().unwrap()?;
    let mut cpus = tx
        .prepare("SELECT cpu FROM held_cpus WHERE instance_id=?1 ORDER BY cpu")
        .unwrap();
    result["held_cpu_ids"] = json!(
        cpus.query_map([id.as_slice()], |row| row.get::<_, u32>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    );
    let mut operations = tx.prepare(
        "SELECT n.sequence, n.kind, n.settled, r.outcome, r.error FROM native_operations n LEFT JOIN operation_results r
         ON r.instance_id=n.instance_id AND r.sequence=n.sequence WHERE n.instance_id=?1 ORDER BY n.sequence",
    ).unwrap();
    result["operations"] = json!(
        operations
            .query_map([id.as_slice()], |row| Ok(json!({
                "sequence": row.get::<_, i64>(0)?.to_string(), "kind": row.get::<_, String>(1)?,
                "settled": row.get::<_, bool>(2)?, "outcome": row.get::<_, Option<String>>(3)?,
                "error": row.get::<_, Option<String>>(4)?,
            })))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    );
    Some(result)
}

fn open_data(mount: &Path) -> rustix::io::Result<OwnedFd> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mount = open(mount, flags, Mode::empty())?;
    openat(&mount, "data", flags, Mode::empty())
}

fn read_marker(data: &OwnedFd, name: &str) -> Option<String> {
    let marker = openat(
        data,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .ok()?;
    let marker = fs::File::from(marker);
    if !marker.metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    marker.take(256).read_to_end(&mut bytes).ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

fn mounts(member: &FixtureMember<'_>) -> Vec<(String, u64)> {
    fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_ascii_whitespace();
            let mount = fields.next()?;
            let target = fields
                .nth(3)?
                .strip_prefix(member.mounts)?
                .strip_prefix('/')?;
            Some((target.into(), mount.parse().unwrap()))
        })
        .collect()
}

fn native_inventory(member: &FixtureMember<'_>) -> Value {
    let mut backing: Vec<_> = fs::read_dir(member.pool)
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
    let mut leaves = Vec::new();
    if let Some(entries) = if_found(fs::read_dir(&member.cgroup)) {
        for entry in entries.map(Result::unwrap) {
            if entry.file_type().unwrap().is_dir() && entry.file_name() != "manager" {
                leaves.push((
                    entry.file_name().into_string().unwrap(),
                    fs::read_to_string(entry.path().join("cpuset.cpus")).unwrap(),
                ));
            }
        }
    }
    leaves.sort_unstable();
    let mounts: Vec<_> = mounts(member).into_iter().map(|(_, id)| id).collect();
    json!({"mounts": mounts, "leaves": leaves, "backing": backing})
}

// Loop owners may attach through an fd path. Match kernel backing identity
// rather than the display name or a potentially reused loop slot.
fn backing_loops(dev: u64, inode: u64) -> Vec<String> {
    let dev = format!("{}:{}", rustix::fs::major(dev), rustix::fs::minor(dev));
    loop_list("NAME,BACK-INO,BACK-MAJ:MIN")
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_ascii_whitespace();
            let name = fields.next()?;
            let backing_inode: u64 = fields.next()?.parse().ok()?;
            (backing_inode == inode && fields.next()? == dev).then(|| name.to_owned())
        })
        .collect()
}

fn loop_list(columns: &str) -> String {
    let loops = command_output(Command::new("/bin/losetup").args([
        "--list",
        "--noheadings",
        "--output",
        columns,
    ]))
    .unwrap();
    assert!(loops.status.success(), "{loops:?}");
    String::from_utf8(loops.stdout).unwrap()
}

fn if_found<T>(result: io::Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => panic!("native observation failed: {error}"),
    }
}
