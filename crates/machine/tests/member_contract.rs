#![cfg(target_os = "linux")]
//! Production member composition under the installed systemd unit. All privileged
//! actions require the independently supervised systemd VM and its own disks.

use std::ffi::OsString;
use std::fs::{self, File, Permissions};
use std::future::Future;
use std::os::fd::OwnedFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, RuntimeParts};
use swactor_engine::{
    ActorCompletion, Engine, EngineHandle, TaskSpawner, TokioBackend, TokioConfig,
};
use swactor_machine::linux::host::{Host, RootfsRegistration, Sandbox};
use swactor_machine::linux::member::{Member, MemberConfig, delegated_cgroup};
use swactor_machine::model::{
    Bytes, CreateRequest, CreateToken, InstanceId, Offer, Phase, RootfsId, StoreId, WorkspacePoolId,
};
use swactor_machine::service::{
    Budget, ExecEnd, ExecEvent, ExecStream, ExecTicket, HostReadiness, Recovery, Service,
    ServiceError, Status,
};
use swactor_machine::store::{Ledger, RootfsGeneration, StoreError};
use swactor_process::{child_wait, command_output, command_spawn};
use tokio::sync::Notify;

#[path = "member_contract/admission_race.rs"]
mod admission_race;
#[path = "member_contract/barrier.rs"]
mod barrier;
#[path = "member_contract/create_replay.rs"]
mod create_replay;
#[path = "member_contract/cycles.rs"]
mod cycles;
#[path = "member_contract/d02.rs"]
mod d02;
#[path = "member_contract/launch_recorder.rs"]
mod launch_recorder;

#[path = "member_contract/d02c.rs"]
mod d02c;

#[path = "member_contract/d02d.rs"]
mod d02d;

#[path = "member_contract/d02e.rs"]
mod d02e;
#[path = "member_contract/d03.rs"]
mod d03;
#[path = "member_contract/d03c.rs"]
mod d03c;
#[path = "member_contract/d03d.rs"]
mod d03d;
#[path = "member_contract/d03e.rs"]
mod d03e;
#[path = "member_contract/d03f.rs"]
mod d03f;
#[path = "member_contract/d03i.rs"]
mod d03i;
#[path = "member_contract/d03j.rs"]
mod d03j;
#[path = "member_contract/d05.rs"]
mod d05;
#[path = "member_contract/d06.rs"]
mod d06;
#[path = "member_contract/d09.rs"]
mod d09;
#[path = "member_contract/d10.rs"]
mod d10;
#[path = "member_contract/limits.rs"]
mod limits;
#[cfg(feature = "fixture")]
#[path = "member_contract/m07.rs"]
mod m07;
#[path = "member_contract/m08.rs"]
mod m08;
#[path = "member_contract/m08b.rs"]
mod m08b;
#[path = "member_contract/m09.rs"]
mod m09;
#[cfg(feature = "fixture")]
#[path = "member_contract/m12.rs"]
mod m12;

#[path = "member_contract/m09g.rs"]
mod m09g;

#[path = "member_contract/m08c.rs"]
mod m08c;

#[path = "member_contract/l11_bad.rs"]
mod l11_bad;
#[path = "member_contract/p07_split.rs"]
mod p07_split;

#[path = "member_contract/m08e.rs"]
mod m08e;

#[path = "member_contract/m08d.rs"]
mod m08d;

#[path = "member_contract/m08f.rs"]
mod m08f;

#[path = "member_contract/w05.rs"]
mod w05;

#[path = "member_contract/m09h.rs"]
mod m09h;
#[path = "member_contract/d10/oracle.rs"]
mod native_oracle;
#[path = "member_contract/saturation.rs"]
mod saturation;
#[path = "support/wal_fault.rs"]
mod wal_fault;
#[path = "member_contract/workspace_bounds.rs"]
mod workspace_bounds;
#[path = "member_contract/workspace_identity.rs"]
mod workspace_identity;

const FIXTURE: &str = "/state/fixture";
const LEDGER: &str = "/state/fixture/ledger";
const DB: &str = "/state/fixture/ledger/ledger.sqlite3";
const WORKSPACE: &str = "/state/workspace";
const SOCKET: &str = "/state/workspace.sock";
const MOUNTS: &str = "/state/mounts";
const POOL: &str = "/pool";
const ROOTFS: &str = "/state/rootfs";
const LAUNCHER: &str = "/state/launcher";
const MACHINE: &str = "switchboard-machine-member.service";
const OWNER: &str = "switchboard-machine-workspace.service";
const LIMIT: Duration = Duration::from_secs(12);
const IMAGE: i128 = 64 * 1024 * 1024;
const RAM: i128 = 32 * 1024 * 1024;
const POOL_UUID: u128 = 0x12345678_1234_4abc_8def_1234567890ab;
const PROBE: &str = "/exec-probe";
const BLOCKING_WORKERS: usize = 8;

struct FixtureTick;

impl ActorInterface for FixtureTick {
    type Incoming = Arc<Notify>;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, notice: Arc<Notify>) {
        notice.notify_one();
    }
}

static TICKS: OnceLock<(ExternalSender, ActorAddress)> = OnceLock::new();

async fn tick(clock: &EngineHandle) {
    let (sender, address) = TICKS.get().expect("fixture tick owner");
    let notice = Arc::new(Notify::new());
    let timer = clock.send_after(
        Duration::from_millis(5),
        sender.clone(),
        *address,
        notice.clone(),
    );
    notice.notified().await;
    timer.cancel();
}

fn require_guest(uid: u32) {
    assert_eq!(
        std::env::var("SWACTOR_SYSTEMD_FIXTURE").as_deref(),
        Ok(FIXTURE)
    );
    assert_eq!(rustix::process::geteuid().as_raw(), uid);
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_whitespace()
            .any(|part| part == "swactor_systemd_fixture=stage19")
    );
    assert_eq!(
        fs::read_to_string("/proc/1/comm").unwrap().trim_end(),
        "systemd"
    );
    for (drive, serial, sectors) in [
        ("vda", "systemd-state", "131072"),
        ("vdb", "systemd-pool", "1572864"),
    ] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{drive}/serial"))
                .unwrap()
                .trim(),
            serial
        );
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{drive}/size"))
                .unwrap()
                .trim(),
            sectors
        );
    }
}

fn fixture(name: &str) -> PathBuf {
    Path::new(FIXTURE).join(name)
}
fn mark(name: &str, value: impl AsRef<[u8]>) {
    let temp = fixture(&format!(".{name}.tmp"));
    fs::write(&temp, value).unwrap();
    fs::rename(temp, fixture(name)).unwrap();
}
fn read(name: &str) -> String {
    fs::read_to_string(fixture(name)).unwrap()
}
fn wait<T>(mut check: impl FnMut() -> Option<T>, stage: &str) -> T {
    let deadline = Instant::now() + LIMIT;
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "fixture barrier timed out: {stage}"
        );
        std::thread::yield_now();
    }
}
fn marker(name: &str) -> String {
    wait(|| fs::read_to_string(fixture(name)).ok(), name)
}
fn instance(text: &str) -> InstanceId {
    InstanceId(u128::from_str_radix(text, 16).unwrap().to_be_bytes())
}
fn hex(id: &[u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(*id))
}
fn store() -> StoreId {
    StoreId::from_bytes(instance(&read("store-id")).0)
}
fn rootfs() -> RootfsId {
    RootfsId("fixture".into())
}
fn request(ram: i128) -> CreateRequest {
    CreateRequest::new(rootfs(), 1, ram, IMAGE).unwrap()
}
fn token(text: &str) -> CreateToken {
    CreateToken(text.into())
}
fn budget(clock: &EngineHandle) -> Budget {
    Budget::from_remaining(clock, LIMIT).unwrap()
}

fn run<T: Send + 'static>(
    tasks: &TaskSpawner,
    timeout: Duration,
    task: impl Future<Output = T> + Send + 'static,
) -> T {
    let done = ActorCompletion::new();
    let finish = done.clone();
    tasks.spawn(async move {
        let _ = finish.complete(task.await);
    });
    done.wait_deadline(timeout)
        .expect("production member scenario timed out")
}

#[test]
#[ignore = "requires isolated systemd QEMU gate"]
fn systemd_install() {
    install_ledger(LEDGER, "store-id");
}

#[test]
#[ignore = "requires isolated Resources browser VM"]
fn systemd_install_second() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract")
            .unwrap()
            .trim(),
        "resources-browser"
    );
    install_ledger("/state/fixture/ledger-second", "store-id-second");
}

fn install_ledger(directory: &str, marker: &str) {
    require_guest(1000);
    let ledger = Ledger::install(Path::new(directory)).unwrap();
    mark(marker, hex(ledger.metadata().unwrap().store_id.as_bytes()));
}

#[test]
#[ignore = "runs as the systemd production member fixture"]
fn systemd_member() {
    require_guest(1000);
    let parts = RuntimeParts::new(Default::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            max_blocking_threads: BLOCKING_WORKERS,
            ..TokioConfig::default()
        })
        .unwrap(),
    )
    .unwrap();
    assert!(
        TICKS
            .set((runtime.create_sender(), runtime.spawn(FixtureTick).unwrap()))
            .is_ok()
    );
    let clock = engine.handle();
    let pool = WorkspacePoolId {
        directory: POOL.into(),
        filesystem_uuid: POOL_UUID.to_be_bytes(),
        directory_inode: read("pool-inode").parse().unwrap(),
    };
    let cgroup = delegated_cgroup().unwrap();
    let phase = read("scenario");
    let _wal_fault = (phase == "d05-fault").then(wal_fault::register_vfs);
    let generation = if phase == "d09-recover" {
        d09::RECOVERED_GENERATION
    } else {
        RootfsGeneration([0x66; 16])
    };
    let host = Host {
        delegated_cgroup: cgroup.clone(),
        pid_limit: 48.try_into().unwrap(),
        sandbox: Sandbox::new(
            "/usr/bin/bwrap",
            "/usr/bin/swactor-machine-init",
            vec![RootfsRegistration::new(rootfs(), generation, ROOTFS, "bin/busybox").unwrap()],
        ),
        launcher: LAUNCHER.into(),
        workspace_socket: SOCKET.into(),
        workspace_pool: pool.clone(),
    };
    let tasks = engine.task_spawner();
    match phase.as_str() {
        "d02-cut" => d02::install_barrier(),
        "d03-cut" => d03::install_barrier(),
        "d03c-cut" => d03c::install_barrier(),
        "d03f-cut" => d03f::install_barrier(),
        "d03i-cut" => d03i::install_barrier(),
        "d02d-cut" => d02d::install_barrier(),
        "d02e-cut" => d02e::install_barrier(),
        _ => (),
    }
    let open = Member::open(
        &runtime,
        &clock,
        &tasks,
        MemberConfig {
            host,
            ledger_directory: LEDGER.into(),
            store_id: d06::binding(&phase),
            workspace_mounts: MOUNTS.into(),
        },
    );
    if d06::is_refusal(&phase) {
        d06::refused(&phase, open);
        return;
    }
    let member = open.unwrap();
    mark("unit-cgroup", cgroup.as_os_str().as_encoded_bytes());
    #[cfg(feature = "fixture")]
    if phase == "m07" {
        run(&tasks, Duration::from_secs(65), async move {
            m07::member(member.service(), &clock, pool).await;
        });
        return;
    }
    #[cfg(feature = "fixture")]
    if matches!(phase.as_str(), "m12-cut" | "m12-recover") {
        run(&tasks, Duration::from_secs(65), async move {
            m12::member(member.service(), &clock, pool, phase == "m12-recover").await;
        });
        return;
    }
    let timeout = if phase == "qualification" {
        Duration::from_secs(175)
    } else {
        Duration::from_secs(65)
    };
    run(&tasks, timeout, async move {
        let service = member.service().clone();
        if matches!(phase.as_str(), "d09-cut" | "d09-recover") {
            d09::member(&service, &clock, pool).await;
        } else if phase == "m04" {
            admission_race::member(&service, &clock, pool).await;
        } else if phase == "m05" {
            create_replay::member(&member, &clock, pool).await;
        } else if phase == "launch-recorder" {
            launch_recorder::member(&service, &clock, pool).await;
        } else if phase == "m08" {
            m08::member(&service, &clock, pool).await;
        } else if phase == "m08b" {
            m08b::member(&service, &clock, pool).await;
        } else if matches!(
            phase.as_str(),
            "m09" | "m09c" | "m09d" | "m09e" | "m09f" | "m09i"
        ) {
            m09::member(&service, &clock, pool).await;
        } else if phase == "m09g" {
            m09g::member(&service, &clock, pool).await;
        } else if phase == "m09h" {
            m09h::member(&service, &clock, pool).await;
        } else if phase == "m08c" {
            m08c::member(&service, &clock, pool).await;
        } else if phase == "m08e" {
            m08e::member(&service, &clock, pool).await;
        } else if phase == "l11-bad" {
            l11_bad::member(&member, &clock, pool).await;
        } else if phase == "p07-split" {
            p07_split::member(&member, &clock, pool).await;
        } else if phase == "m08d" {
            m08d::member(&service, &clock, pool).await;
        } else if phase == "m08f" {
            m08f::member(&service, &clock, pool).await;
        } else if phase == "w05" {
            w05::member(&service, &clock, pool).await;
        } else if matches!(phase.as_str(), "d02-cut" | "d02-recover") {
            d02::member(&service, &clock, pool, phase == "d02-recover").await;
        } else if matches!(phase.as_str(), "d02c-cut" | "d02c-recover") {
            d02c::member(&service, &clock, pool, phase == "d02c-recover").await;
        } else if matches!(phase.as_str(), "d02d-cut" | "d02d-recover") {
            d02d::member(&service, &clock, pool, phase == "d02d-recover").await;
        } else if matches!(phase.as_str(), "d02e-cut" | "d02e-recover") {
            d02e::member(&service, &clock, pool, phase == "d02e-recover").await;
        } else if matches!(phase.as_str(), "d03-cut" | "d03-recover") {
            d03::member(&service, &clock, pool, phase == "d03-recover").await;
        } else if matches!(phase.as_str(), "d03c-cut" | "d03c-recover") {
            d03c::member(&service, &clock, pool, phase == "d03c-recover").await;
        } else if matches!(phase.as_str(), "d03d-cut" | "d03d-recover") {
            d03d::member(&service, &clock, pool, phase == "d03d-recover").await;
        } else if matches!(phase.as_str(), "d03e-cut" | "d03e-recover") {
            d03e::member(&service, &clock, pool, phase == "d03e-recover").await;
        } else if matches!(phase.as_str(), "d03f-cut" | "d03f-recover") {
            d03f::member(&service, &clock, pool, phase == "d03f-recover").await;
        } else if matches!(phase.as_str(), "d03g-cut" | "d03g-recover") {
            d03e::member(&service, &clock, pool, phase == "d03g-recover").await;
        } else if matches!(phase.as_str(), "d03h-cut" | "d03h-recover") {
            d03e::member(&service, &clock, pool, phase == "d03h-recover").await;
        } else if matches!(phase.as_str(), "d03i-cut" | "d03i-recover") {
            d03i::member(&service, &clock, pool, phase == "d03i-recover").await;
        } else if matches!(phase.as_str(), "d03j-cut" | "d03j-recover") {
            d03j::member(&service, &clock, pool, phase == "d03j-recover").await;
        } else if matches!(phase.as_str(), "d05-fault" | "d05-recover") {
            d05::member(&service, &clock, pool, phase == "d05-recover").await;
        } else if matches!(phase.as_str(), "d06-create" | "d06-recover") {
            d06::member(&service, &clock, pool, phase == "d06-recover").await;
        } else if phase == "w07" {
            workspace_identity::member(&member, &clock, pool).await;
        } else if let Some(case) = phase.strip_prefix("d10-") {
            d10::member(&service, &clock, pool, case).await;
        } else if phase == "foreign" {
            let mut recovery = service.recovery();
            let state = recovery
                .wait_for(|state| !matches!(state, Recovery::AwaitingFence))
                .await
                .unwrap()
                .clone();
            assert!(matches!(state, Recovery::Failed(reason) if reason.contains("workspace")));
            assert!(matches!(
                service
                    .create(budget(&clock), token("not-admitted"), request(RAM))
                    .unwrap()
                    .receive()
                    .await,
                Err(ServiceError::Recovering)
            ));
            mark("foreign-refused", b"yes");
        } else if phase == "prerequisites" {
            let mut recovery = service.recovery();
            let state = recovery
                .wait_for(|state| !matches!(state, Recovery::AwaitingFence))
                .await
                .unwrap()
                .clone();
            assert!(matches!(state, Recovery::Failed(reason) if reason.contains("workspace")));
            assert!(matches!(
                service
                    .create(budget(&clock), token("prerequisites"), request(RAM))
                    .unwrap()
                    .receive()
                    .await,
                Err(ServiceError::Recovering)
            ));
            mark("fence-failed", b"yes");
            let previously_terminated = instance(&read("smoke-id"));
            wait_async(&service, &clock, previously_terminated, "socket-restored").await;
            let refreshed = member.refresh(budget(&clock)).await.unwrap();
            assert!(
                matches!(refreshed.readiness, HostReadiness::Unready(reason) if reason.contains("/proc mount point"))
            );
            let Recovery::Fenced { owner_epoch } = *recovery.borrow() else {
                panic!("missing refreshed fence");
            };
            assert_eq!(owner_epoch, 5);
            assert!(matches!(
                service
                    .create(budget(&clock), token("prerequisites"), request(RAM))
                    .unwrap()
                    .receive()
                    .await,
                Err(ServiceError::Store(StoreError::Unready))
            ));
            mark("rootfs-unready", b"yes");
            wait_async(&service, &clock, previously_terminated, "proc-restored").await;
            assert!(matches!(
                member.refresh(budget(&clock)).await.unwrap().readiness,
                HostReadiness::Ready(_)
            ));
            let id = create(&service, &clock, "prerequisites").await;
            status(&service, &clock, id, Phase::Running).await;
            assert_eq!(
                execute(&service, &clock, id, &[PROBE, "127"]).await.2,
                ExecEnd::Exited(127)
            );
            terminate(&service, &clock, id).await;
            mark("prerequisites-repaired", hex(&id.0));
            wait_async(&service, &clock, id, "prerequisites-observed").await;
        } else if phase == "qualification" {
            let (_, policy) = ready(&service).await;
            assert_eq!(policy.capacity.ram_ceiling.get(), 448 * 1024 * 1024);
            limits::member(&service, &clock).await;
            workspace_bounds::member(&service, &clock).await;
            let cores: Vec<_> = policy
                .capacity
                .topology
                .cores()
                .iter()
                .filter(|core| core.eligible)
                .map(|core| core.identity.clone())
                .collect();
            assert_eq!(cores.len(), 8);
            let offer = Offer::new(
                cores,
                Bytes::new(RAM * 8).unwrap(),
                Bytes::new(IMAGE * 8).unwrap(),
                pool,
            )
            .unwrap();
            let revision = status(
                &service,
                &clock,
                instance(&read("smoke-id")),
                Phase::Terminated,
            )
            .await
            .revisions
            .offer_revision;
            service
                .put_offer(budget(&clock), revision, offer)
                .unwrap()
                .receive()
                .await
                .unwrap();
            workspace_bounds::contention_member(&service, &clock).await;
            saturation::member(&service, &clock).await;
            cycles::member(&service, &clock).await;
        } else {
            let (epoch, policy) = ready(&service).await;
            if phase == "first" {
                assert_eq!(epoch, 2);
                let cores: Vec<_> = policy
                    .capacity
                    .topology
                    .cores()
                    .iter()
                    .filter(|core| core.eligible)
                    .take(2)
                    .map(|core| core.identity.clone())
                    .collect();
                assert_eq!(cores.len(), 2);
                let offer = |cores| {
                    Offer::new(
                        cores,
                        Bytes::new(RAM * 2).unwrap(),
                        Bytes::new(IMAGE * 2).unwrap(),
                        pool.clone(),
                    )
                    .unwrap()
                };
                let revision = service
                    .put_offer(budget(&clock), 0, offer(cores.clone()))
                    .unwrap()
                    .receive()
                    .await
                    .unwrap();
                let smoke = create(&service, &clock, "smoke").await;
                let before = status(&service, &clock, smoke, Phase::Running).await;
                assert_eq!(
                    execute(
                        &service,
                        &clock,
                        smoke,
                        &[
                            "/bin/sh",
                            "-c",
                            "printf ready > /work/check; printf out; printf err >&2; exit 7"
                        ]
                    )
                    .await,
                    (b"out".to_vec(), b"err".to_vec(), ExecEnd::Exited(7)),
                );
                assert_eq!(
                    execute(&service, &clock, smoke, &["/bin/cat", "/work/check"]).await,
                    (b"ready".to_vec(), vec![], ExecEnd::Exited(0))
                );
                mark("smoke-id", hex(&smoke.0));
                wait_async(&service, &clock, smoke, "smoke-resume").await;
                let after = status(&service, &clock, smoke, Phase::Running).await;
                assert_eq!(
                    before.stored.instance.allocation,
                    after.stored.instance.allocation
                );
                assert_eq!(
                    execute(&service, &clock, smoke, &["/bin/cat", "/work/check"])
                        .await
                        .0,
                    b"ready"
                );
                let other = cores
                    .iter()
                    .filter(|core| !after.stored.instance.allocation.cores().contains(core))
                    .cloned()
                    .collect();
                let revision = service
                    .put_offer(budget(&clock), revision, offer(other))
                    .unwrap()
                    .receive()
                    .await
                    .unwrap();
                let mut exec = start(&service, &clock, smoke, &[PROBE, "hold"]).await;
                let Some(ExecEvent::Output(frame)) = exec.next().await.unwrap() else {
                    panic!("expected running Exec");
                };
                assert_eq!(frame.bytes(), b"in-flight\n");
                mark("freeze-target", b"yes");
                wait_async(&service, &clock, smoke, "kill-unavailable").await;
                assert_eq!(
                    service
                        .terminate(budget(&clock), smoke)
                        .unwrap()
                        .receive()
                        .await
                        .unwrap(),
                    Phase::ShuttingDown
                );
                let deadline = Instant::now() + LIMIT;
                loop {
                    let held = service
                        .describe(budget(&clock), smoke)
                        .unwrap()
                        .receive()
                        .await
                        .unwrap();
                    assert_eq!(held.stored.instance.phase, Phase::ShuttingDown);
                    if held
                        .stored
                        .cleanup_error
                        .as_deref()
                        .is_some_and(|error| error.contains("cgroup.kill"))
                    {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "denied stop did not produce a durable cleanup error"
                    );
                }
                drop(exec);
                mark("cleanup-blocked", b"yes");
                wait_async(&service, &clock, smoke, "kill-restored").await;
                terminate(&service, &clock, smoke).await;
                let idle = create(&service, &clock, "idle-loss").await;
                let idle_status = status(&service, &clock, idle, Phase::Running).await;
                assert_ne!(
                    before.stored.instance.allocation.cores(),
                    idle_status.stored.instance.allocation.cores()
                );
                mark("idle-id", hex(&idle.0));
                let idle = status(&service, &clock, idle, Phase::Terminated).await;
                assert!(
                    idle.stored
                        .startup_error
                        .as_deref()
                        .is_some_and(|reason| reason.contains("idle init closed")),
                    "{:?}",
                    idle.stored.startup_error
                );
                service
                    .put_offer(budget(&clock), revision, offer(cores))
                    .unwrap()
                    .receive()
                    .await
                    .unwrap();
                mark("idle-removed", b"yes");
                wait_async(&service, &clock, smoke, "missing-launcher").await;
                let host = member.refresh(budget(&clock)).await.unwrap();
                assert!(
                    matches!(host.readiness, HostReadiness::Unready(reason) if reason.contains("launcher"))
                );
                assert!(matches!(
                    service
                        .create(budget(&clock), token("dropped"), request(RAM))
                        .unwrap()
                        .receive()
                        .await,
                    Err(ServiceError::Store(StoreError::Unready))
                ));
                mark("unready", b"yes");
                wait_async(&service, &clock, smoke, "launcher-restored").await;
                assert!(matches!(
                    member.refresh(budget(&clock)).await.unwrap().readiness,
                    HostReadiness::Ready(_)
                ));
                let lost_reply = service
                    .create(budget(&clock), token("dropped"), request(RAM))
                    .unwrap();
                mark("d04-create-submitted", b"yes");
                let deadline = Instant::now() + LIMIT;
                let old = loop {
                    if let Ok(id) = fs::read_to_string(fixture("d04-committed-id")) {
                        break instance(&id);
                    }
                    assert!(
                        Instant::now() < deadline,
                        "D04 controller did not observe the accepted Create"
                    );
                    tick(&clock).await;
                };
                status(&service, &clock, old, Phase::Running).await;
                // The controller found the committed binding and the guest is
                // Running. Discard the successful reply without consuming it.
                drop(lost_reply);
                let mut exec = start(&service, &clock, old, &[PROBE, "children"]).await;
                let mut pids = Vec::new();
                while !pids.ends_with(b"\n") {
                    match exec.next().await.unwrap() {
                        Some(ExecEvent::Output(frame)) if frame.stream == ExecStream::Stdout => {
                            pids.extend_from_slice(frame.bytes())
                        }
                        unexpected => panic!("unexpected descendant observation: {unexpected:?}"),
                    }
                }
                mark(
                    "live",
                    format!("{} {}", hex(&old.0), std::str::from_utf8(&pids).unwrap()),
                );
                wait_async(&service, &clock, old, "submit-pending").await;
                drop(
                    service
                        .create(budget(&clock), token("pending"), request(RAM))
                        .unwrap(),
                );
                std::future::pending::<()>().await;
                drop(exec);
            } else {
                assert_eq!(phase, "restart");
                assert_eq!(epoch, 3);
                let old = instance(read("live").split_whitespace().next().unwrap());
                let pending = instance(&read("pending-id"));
                let old_status = status(&service, &clock, old, Phase::ShuttingDown).await;
                assert!(
                    old_status
                        .stored
                        .startup_error
                        .as_deref()
                        .is_some_and(|reason| reason.contains("restarted"))
                );
                assert!(matches!(
                    service
                        .exec(budget(&clock), old, vec![PROBE.into(), "127".into()])
                        .unwrap()
                        .receive()
                        .await,
                    Err(ServiceError::NotRunning)
                ));
                status(&service, &clock, pending, Phase::Terminated).await;
                let deadline = Instant::now() + LIMIT;
                loop {
                    let status = service
                        .describe(budget(&clock), old)
                        .unwrap()
                        .receive()
                        .await
                        .unwrap();
                    if status
                        .stored
                        .cleanup_error
                        .as_deref()
                        .is_some_and(|error| error.contains("Busy"))
                    {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "recovery never reported the busy mount"
                    );
                    tick(&clock).await;
                }
                check_d04_replay(&service, &clock, old, Phase::ShuttingDown, "held").await;
                let new = create(&service, &clock, "after-fence").await;
                let new_allocation = status(&service, &clock, new, Phase::Running)
                    .await
                    .stored
                    .instance
                    .allocation;
                assert_ne!(
                    old_status.stored.instance.allocation.cores(),
                    new_allocation.cores()
                );
                assert_eq!(
                    execute(&service, &clock, new, &[PROBE, "127"]).await.2,
                    ExecEnd::Exited(127)
                );
                assert_eq!(
                    status(&service, &clock, old, Phase::ShuttingDown)
                        .await
                        .stored
                        .instance
                        .allocation,
                    old_status.stored.instance.allocation
                );
                mark("recovered-held", hex(&new.0));
                wait_async(&service, &clock, old, "unpin").await;
                terminate(&service, &clock, old).await;
                terminate(&service, &clock, new).await;
                check_d04_replay(&service, &clock, old, Phase::Terminated, "terminal").await;
                mark("recovered", b"yes");
            }
        }
        member.shutdown().await.unwrap();
    });
}

async fn check_d04_replay(
    service: &Service,
    clock: &EngineHandle,
    id: InstanceId,
    phase: Phase,
    barrier: &str,
) {
    mark(&format!("d04-{barrier}-ready"), b"yes");
    wait_async(service, clock, id, &format!("d04-{barrier}-submit")).await;
    let submit = |request| {
        service
            .create(budget(clock), token("dropped"), request)
            .unwrap()
            .receive()
    };
    let replay = submit(request(RAM)).await.unwrap();
    assert_eq!(
        (replay.instance_id, replay.replay, replay.phase),
        (id, true, phase)
    );
    for (root, cores, ram, workspace) in [
        (RootfsId("missing".into()), 1, RAM, IMAGE),
        (rootfs(), 2, RAM, IMAGE),
        (rootfs(), 1, RAM * 2, IMAGE),
        (rootfs(), 1, RAM, IMAGE + 4096),
    ] {
        let changed = CreateRequest::new(root, cores, ram, workspace).unwrap();
        assert!(matches!(
            submit(changed).await,
            Err(ServiceError::Store(StoreError::TokenConflict))
        ));
    }
    mark(&format!("d04-{barrier}-checked"), hex(&id.0));
    wait_async(service, clock, id, &format!("d04-{barrier}-observed")).await;
}

async fn ready(
    service: &Service,
) -> (
    i64,
    std::sync::Arc<swactor_machine::service::AdmissionPolicy>,
) {
    let mut recovery = service.recovery();
    let state = recovery
        .wait_for(|state| !matches!(state, Recovery::AwaitingFence))
        .await
        .unwrap()
        .clone();
    let Recovery::Fenced { owner_epoch } = state else {
        panic!("{state:?}")
    };
    let mut host = service.host_status();
    let state = host
        .wait_for(|state| state.refresh > 0 && !matches!(state.readiness, HostReadiness::Probing))
        .await
        .unwrap()
        .clone();
    let HostReadiness::Ready(policy) = state.readiness else {
        panic!("{state:?}")
    };
    (owner_epoch, policy)
}

async fn create(service: &Service, clock: &EngineHandle, name: &str) -> InstanceId {
    let created = service
        .create(budget(clock), token(name), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert!(!created.replay);
    assert_eq!(created.phase, Phase::Pending);
    created.instance_id
}
async fn status(service: &Service, clock: &EngineHandle, id: InstanceId, target: Phase) -> Status {
    let now = Instant::now();
    loop {
        let status = service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        if status.stored.instance.phase == target {
            return status;
        }
        assert!(
            Instant::now() - now < LIMIT,
            "{id:?} did not reach {target:?}: {:?} {:?} {:?}",
            status.stored.instance.phase,
            status.stored.startup_error,
            status.stored.cleanup_error
        );
        tick(clock).await;
    }
}
async fn wait_async(service: &Service, clock: &EngineHandle, id: InstanceId, name: &str) {
    let now = Instant::now();
    while !fixture(name).is_file() {
        assert!(
            Instant::now() - now < LIMIT,
            "member barrier timed out: {name}"
        );
        service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        tick(clock).await;
    }
}
async fn terminate(service: &Service, clock: &EngineHandle, id: InstanceId) {
    assert_eq!(
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    status(service, clock, id, Phase::Terminated).await;
}
async fn start(
    service: &Service,
    clock: &EngineHandle,
    id: InstanceId,
    argv: &[&str],
) -> ExecTicket {
    service
        .exec(budget(clock), id, argv.iter().map(OsString::from).collect())
        .unwrap()
        .receive()
        .await
        .unwrap()
}
async fn execute(
    service: &Service,
    clock: &EngineHandle,
    id: InstanceId,
    argv: &[&str],
) -> (Vec<u8>, Vec<u8>, ExecEnd) {
    let mut ticket = start(service, clock, id, argv).await;
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    loop {
        match ticket.next().await.unwrap().unwrap() {
            ExecEvent::Output(frame) => match frame.stream {
                ExecStream::Stdout => stdout.extend_from_slice(frame.bytes()),
                ExecStream::Stderr => stderr.extend_from_slice(frame.bytes()),
            },
            ExecEvent::Terminal(result) => {
                assert!(ticket.next().await.unwrap().is_none());
                return (stdout, stderr, result);
            }
        }
    }
}

fn checked(command: &str, args: &[&str]) -> String {
    let out = command_output(Command::new(command).args(args)).unwrap();
    assert!(out.status.success(), "{command} {args:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}
fn systemctl(args: &[&str]) -> String {
    checked("/bin/systemctl", args)
}
fn pid(unit: &str) -> Pid {
    Pid::from_raw(
        systemctl(&["show", "--property=MainPID", "--value", unit])
            .trim()
            .parse()
            .unwrap(),
    )
    .unwrap()
}
fn pids(leaf: &Path) -> Vec<Pid> {
    fs::read_to_string(leaf.join("cgroup.procs"))
        .unwrap()
        .lines()
        .map(|text| Pid::from_raw(text.parse().unwrap()).unwrap())
        .collect()
}
fn inner_pid(leaf: &Path, namespace_pid: i32) -> Pid {
    pids(leaf)
        .into_iter()
        .find(|pid| {
            let Ok(status) = fs::read_to_string(format!("/proc/{}/status", pid.as_raw_pid()))
            else {
                return false;
            };
            status
                .lines()
                .find_map(|line| line.strip_prefix("NSpid:"))
                .is_some_and(|line| {
                    let mut pids = line.split_whitespace();
                    pids.next();
                    pids.last().and_then(|pid| pid.parse().ok()) == Some(namespace_pid)
                })
        })
        .expect("expected PID inside instance namespace")
}
fn watch_pid(pid: Pid) -> OwnedFd {
    pidfd_open(pid, PidfdFlags::empty()).unwrap()
}
fn exited(fd: &OwnedFd) -> bool {
    poll(
        &mut [PollFd::new(fd, PollFlags::IN)],
        Some(&Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        }),
    )
    .unwrap()
        == 1
}
fn sql() -> Connection {
    Connection::open_with_flags(DB, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}
fn ledger(id: &str) -> (String, u32) {
    let id = instance(id);
    sql().query_one("SELECT phase,(SELECT count(*) FROM held_cpus WHERE instance_id=instances.id) FROM instances WHERE id=?1",
        [id.0.as_slice()], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
}
fn absent(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound,
        "{path:?}"
    );
}
fn assert_removed(unit: &Path, id: &str) {
    absent(&unit.join(id));
    absent(&Path::new(MOUNTS).join(id));
    absent(&Path::new(POOL).join(format!("{id}.img")));
    assert_eq!(ledger(id), ("terminated".into(), 0));
}

fn install_fixture() {
    require_guest(0);
    checked(
        "/bin/setpriv",
        &[
            "--reuid=1000",
            "--regid=1000",
            "--clear-groups",
            "/bin/member_contract",
            "--ignored",
            "--exact",
            "systemd_install",
        ],
    );
    let store = marker("store-id");
    for (dir, mode) in [(WORKSPACE, 0o700), (MOUNTS, 0o755), (ROOTFS, 0o755)] {
        fs::create_dir(dir).unwrap();
        fs::set_permissions(dir, Permissions::from_mode(mode)).unwrap();
    }
    fs::set_permissions(POOL, Permissions::from_mode(0o700)).unwrap();
    mark("pool-inode", fs::metadata(POOL).unwrap().ino().to_string());
    for name in ["bin", "work", "proc", "dev"] {
        fs::create_dir(Path::new(ROOTFS).join(name)).unwrap();
    }
    fs::write(Path::new(ROOTFS).join(".swactor-init"), b"").unwrap();
    fs::copy("/bin/busybox", Path::new(ROOTFS).join("bin/busybox")).unwrap();
    for name in ["sh", "cat"] {
        fs::hard_link(
            Path::new(ROOTFS).join("bin/busybox"),
            Path::new(ROOTFS).join("bin").join(name),
        )
        .unwrap();
    }
    fs::copy(
        "/bin/swactor-exec-probe",
        Path::new(ROOTFS).join("exec-probe"),
    )
    .unwrap();
    for probe in ["limit-probe", "workspace-fill"] {
        fs::copy(
            format!("/bin/swactor-{probe}"),
            Path::new(ROOTFS).join(probe),
        )
        .unwrap();
    }
    fs::copy("/bin/swactor-machine-launch", LAUNCHER).unwrap();
    stage_workspace_env(&store);
    let floor = workspace_bounds::HOST_FLOOR.to_string();
    checked(
        "/bin/swactor-machine-workspace",
        &[
            "install",
            WORKSPACE,
            POOL,
            MOUNTS,
            SOCKET,
            "1000",
            &store,
            &floor,
            "536870912",
        ],
    );
}

fn stage_workspace_env(store: &str) {
    fs::create_dir_all("/etc/switchboard").unwrap();
    let floor = workspace_bounds::HOST_FLOOR.to_string();
    fs::write("/etc/switchboard/workspace.env", format!("STATE_DIR={WORKSPACE}\nPOOL_DIR={POOL}\nMOUNT_DIR={MOUNTS}\nSOCKET={SOCKET}\nMEMBER_UID=1000\nSTORE_HEX={store}\nHOST_FLOOR_BYTES={floor}\nADMINISTRATIVE_LIMIT_BYTES=536870912\n")).unwrap();
}

#[test]
#[ignore = "requires isolated systemd QEMU admission contention gate"]
fn systemd_m04_controller() {
    admission_race::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU token replay gate"]
fn systemd_m05_controller() {
    create_replay::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU launch recorder gate"]
fn systemd_launch_recorder_controller() {
    launch_recorder::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU WAL fault gate"]
fn systemd_d05_controller() {
    install_fixture();
    d05::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU trusted Ready crash gate"]
fn systemd_d02_controller() {
    install_fixture();
    d02::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU create-durable-before-dispatch crash gate"]
fn systemd_d02c_controller() {
    install_fixture();
    d02c::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU pre-Create-COMMIT crash gate"]
fn systemd_d02d_controller() {
    install_fixture();
    d02d::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU post-Create-COMMIT crash gate"]
fn systemd_d02e_controller() {
    install_fixture();
    d02e::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU teardown-intent crash gate"]
fn systemd_d03_controller() {
    install_fixture();
    d03::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU committed teardown-intent crash gate"]
fn systemd_d03c_controller() {
    install_fixture();
    d03c::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU post-empty-cgroup teardown gate"]
fn systemd_d03d_controller() {
    install_fixture();
    d03d::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU loop-settled teardown gate"]
fn systemd_d03e_controller() {
    install_fixture();
    d03e::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU release-commit crash gate"]
fn systemd_d03f_controller() {
    install_fixture();
    d03f::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU unmounted-before-loop-settlement gate"]
fn systemd_d03g_controller() {
    install_fixture();
    d03e::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU unlinked-before-seal gate"]
fn systemd_d03h_controller() {
    install_fixture();
    d03e::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU post-release-COMMIT crash gate"]
fn systemd_d03i_controller() {
    install_fixture();
    d03i::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU retained-loop teardown gate"]
fn systemd_d03j_controller() {
    install_fixture();
    d03j::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU terminate-during-prepare gate"]
fn systemd_m08_controller() {
    install_fixture();
    m08::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU launcher-gated helper-spawn gate"]
fn systemd_m08b_controller() {
    install_fixture();
    m08b::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU busy-remove member failure gate"]
fn systemd_m09_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU cgroup-denial member failure gate"]
fn systemd_m09c_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU retained-loop member failure gate"]
fn systemd_m09d_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU unlink-failure member failure gate"]
fn systemd_m09e_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU empty-leaf cgroup removal gate"]
fn systemd_m09f_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU cgroup emptiness observation failure gate"]
fn systemd_m09i_controller() {
    install_fixture();
    m09::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU failed-setup-plus-cleanup diagnosis gate"]
fn systemd_m09g_controller() {
    install_fixture();
    m09g::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU workspace remove-seal gate"]
fn systemd_m09h_controller() {
    install_fixture();
    m09h::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU pre-spawn launch gate"]
fn systemd_m08c_controller() {
    install_fixture();
    m08c::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU malformed init control gate"]
fn systemd_l11_bad_controller() {
    l11_bad::controller("l11");
}

#[test]
#[ignore = "requires isolated systemd QEMU Exec-gated Ready replay gate"]
fn systemd_l11_gated_controller() {
    l11_bad::controller("l11-exec-gated");
}

#[test]
#[ignore = "requires isolated systemd QEMU split Ready reply gate"]
fn systemd_p07_split_ready_controller() {
    p07_split::controller("p07-split-ready");
}

#[test]
#[ignore = "requires isolated systemd QEMU post-Ready gate"]
fn systemd_m08e_controller() {
    install_fixture();
    m08e::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU init pre-Ready gate"]
fn systemd_m08d_controller() {
    install_fixture();
    m08d::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU pre-dispatch race gate"]
fn systemd_m08f_controller() {
    install_fixture();
    m08f::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU workspace-prepare checkpoint matrix"]
fn systemd_w05_controller() {
    install_fixture();
    w05::controller();
}

#[cfg(feature = "fixture")]
#[test]
#[ignore = "requires isolated systemd QEMU setup failure and evidence-change matrix"]
fn systemd_m07_controller() {
    install_fixture();
    m07::controller();
}

#[cfg(feature = "fixture")]
#[test]
#[ignore = "requires isolated systemd QEMU phase/ownership restart matrix"]
fn systemd_m12_controller() {
    install_fixture();
    m12::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU ledger refusal gate"]
fn systemd_d06_controller() {
    install_fixture();
    d06::controller();
}

#[test]
#[ignore = "isolated D06 VM ledger checkpoint after member death"]
fn systemd_d06_checkpoint() {
    d06::checkpoint();
}

#[test]
#[ignore = "requires isolated systemd QEMU workspace identity gate"]
fn systemd_w07_controller() {
    workspace_identity::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU power-cut gate"]
fn systemd_d09_controller() {
    d09::controller();
}

#[test]
#[ignore = "runs only as the authenticated client inside the D09 guest"]
fn systemd_d09_workspace_probe() {
    d09::workspace_probe();
}

#[test]
#[ignore = "requires isolated systemd QEMU gate"]
fn systemd_d10_controller() {
    install_fixture();
    d10::controller();
}

#[test]
#[ignore = "requires isolated systemd QEMU gate"]
fn systemd_machine_transport_controller() {
    install_fixture();
    print!(
        "{}",
        checked(
            "/bin/machine-contract",
            &[
                "--ignored",
                "--exact",
                "--nocapture",
                "authenticated_machine_member"
            ]
        )
    );
}

#[test]
#[ignore = "requires isolated Resources browser VM"]
fn systemd_resources_browser_controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract")
            .unwrap()
            .trim(),
        "resources-browser"
    );
    install_fixture();
    checked(
        "/bin/setpriv",
        &[
            "--reuid=1000",
            "--regid=1000",
            "--clear-groups",
            "/bin/member_contract",
            "--ignored",
            "--exact",
            "systemd_install_second",
        ],
    );
    for (dir, mode) in [
        ("/state/workspace-second", 0o700),
        ("/state/mounts-second", 0o755),
    ] {
        fs::create_dir(dir).unwrap();
        fs::set_permissions(dir, Permissions::from_mode(mode)).unwrap();
    }
    fs::set_permissions("/pool-second", Permissions::from_mode(0o700)).unwrap();
    let store = marker("store-id-second");
    let floor = workspace_bounds::HOST_FLOOR.to_string();
    let env = format!(
        "STATE_DIR=/state/workspace-second\nPOOL_DIR=/pool-second\nMOUNT_DIR=/state/mounts-second\nSOCKET=/state/workspace-second.sock\nMEMBER_UID=1000\nSTORE_HEX={store}\nHOST_FLOOR_BYTES={floor}\nADMINISTRATIVE_LIMIT_BYTES=402653184\n"
    );
    fs::write("/etc/switchboard/workspace-second.env", env).unwrap();
    checked(
        "/bin/swactor-machine-workspace",
        &[
            "install",
            "/state/workspace-second",
            "/pool-second",
            "/state/mounts-second",
            "/state/workspace-second.sock",
            "1000",
            &store,
            &floor,
            "402653184",
        ],
    );
    // Inherit the shipped workspace and member unit semantics with separate
    // directories, mount backing, sockets and delegations.
    let units = Path::new("/etc/systemd/system");
    for (unit, from, to) in [
        ("workspace", "workspace.env", "workspace-second.env"),
        (
            "member",
            "switchboard-machine-workspace.service",
            "switchboard-machine-workspace-second.service",
        ),
    ] {
        let base = format!("switchboard-machine-{unit}");
        let unit_contents = fs::read_to_string(units.join(format!("{base}.service"))).unwrap();
        assert!(unit_contents.contains(from));
        fs::write(
            units.join(format!("{base}-second.service")),
            unit_contents.replace(from, to),
        )
        .unwrap();
    }
    let status = Command::new("/bin/machine-contract")
        .args([
            "--ignored",
            "--exact",
            "--nocapture",
            "resources_browser::two_member_browser_fixture",
        ])
        .status()
        .unwrap();
    assert!(
        status.success(),
        "Resources browser fixture failed: {status}"
    );
}

#[test]
#[ignore = "requires isolated systemd QEMU gate"]
fn systemd_controller() {
    install_fixture();
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"first");
    systemctl(&["start", MACHINE]);
    for unit in [MACHINE, OWNER] {
        assert_eq!(
            systemctl(&["show", "-p", "KillMode", "--value", unit]).trim(),
            "control-group"
        );
    }
    let owner = pid(OWNER);
    let owner_fd = watch_pid(owner);
    let member_pid = pid(MACHINE);
    let member = watch_pid(member_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let smoke = marker("smoke-id");
    assert_eq!(ledger(&smoke), ("running".into(), 1));
    assert_eq!(
        fs::read(Path::new(MOUNTS).join(&smoke).join("data/check")).unwrap(),
        b"ready"
    );
    mark("smoke-resume", b"yes");
    marker("freeze-target");
    let leaf = group.join(&smoke);
    let kill = leaf.join("cgroup.kill");
    let mode = fs::metadata(&kill).unwrap().mode() & 0o777;
    fs::set_permissions(&kill, Permissions::from_mode(0o0)).unwrap();
    fs::write(leaf.join("cgroup.freeze"), b"1").unwrap();
    wait(
        || {
            fs::read_to_string(leaf.join("cgroup.events"))
                .unwrap()
                .lines()
                .any(|line| line == "frozen 1")
                .then_some(())
        },
        "frozen active Exec",
    );
    mark("kill-unavailable", b"yes");
    marker("cleanup-blocked");
    assert_eq!(ledger(&smoke), ("shutting_down".into(), 1));
    assert!(Path::new(POOL).join(format!("{smoke}.img")).is_file());
    fs::set_permissions(kill, Permissions::from_mode(mode)).unwrap();
    mark("kill-restored", b"yes");
    let idle = marker("idle-id");
    assert_removed(&group, &smoke);
    let init_fd = watch_pid(inner_pid(&group.join(&idle), 1));
    pidfd_send_signal(&init_fd, Signal::KILL).unwrap();
    marker("idle-removed");
    assert_removed(&group, &idle);
    println!(
        "D03/L11 denied cgroup stop durably retained a frozen Exec's allocation; explicit retry cleaned up"
    );
    println!(
        "L01 §1 stdout/stderr/exit, persistent workspace, offer withdrawal and final removal verified; L11 idle init death cleaned up"
    );
    fs::rename(LAUNCHER, "/state/launcher-offline").unwrap();
    mark("missing-launcher", b"yes");
    marker("unready");
    fs::rename("/state/launcher-offline", LAUNCHER).unwrap();
    mark("launcher-restored", b"yes");
    marker("d04-create-submitted");
    let committed = wait(
        || {
            sql()
                .query_row(
                    "SELECT lower(hex(id)) FROM instances WHERE token='dropped'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .ok()
        },
        "D04 independent accepted-token observation",
    );
    mark("d04-committed-id", &committed);
    let live = marker("live");
    let mut live = live.split_whitespace();
    let old = live.next().unwrap();
    assert_eq!(old, committed);
    let leaf = group.join(old);
    let detached = watch_pid(inner_pid(&leaf, live.nth(1).unwrap().parse().unwrap()));
    let old_tree: Vec<_> = pids(&leaf).into_iter().map(watch_pid).collect();
    assert!(!exited(&detached));
    let mut positive = command_spawn(Command::new("/bin/busybox").args(["sleep", "60"])).unwrap();
    // This process has no parent-death relation to the member or launcher;
    // systemd must terminate it as a member-unit process too.
    let positive_fd = watch_pid(Pid::from_raw(positive.id().try_into().unwrap()).unwrap());
    fs::write(
        group.join("manager/cgroup.procs"),
        positive.id().to_string(),
    )
    .unwrap();
    let pin = File::open(Path::new(MOUNTS).join(old).join("data")).unwrap();
    let paused = saturation::pause_workspace();
    mark("submit-pending", b"yes");
    let pending = wait(
        || {
            sql()
                .query_row(
                    "SELECT lower(hex(id)) FROM instances WHERE token='pending'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .ok()
        },
        "pending durable commit",
    );
    assert_eq!(ledger(&pending), ("pending".into(), 1));
    absent(&group.join(&pending));
    absent(&Path::new(POOL).join(format!("{pending}.img")));
    mark("pending-id", &pending);
    let before = native_oracle::d04_snapshot(&group, "before-kill", 3);
    let original = before.token("dropped").unwrap();
    assert_eq!(original.id, old);
    assert_eq!(original.phase, "running");
    assert!(original.leaf && original.image && original.mount && original.loop_attached);
    original.assert_operation("setup", before.member_epoch, Some("ready"));
    println!(
        "D04 discarded successful response token=dropped id={old}; independent SQL found one binding and the workspace and cgroup were live"
    );
    systemctl(&["kill", "--kill-whom=main", "--signal=KILL", MACHINE]);
    wait(
        || {
            (exited(&member)
                && exited(&detached)
                && exited(&positive_fd)
                && old_tree.iter().all(exited))
            .then_some(())
        },
        "old systemd unit process tree dead",
    );
    assert!(!child_wait(&mut positive).unwrap().success());
    assert!(!exited(&owner_fd));
    assert_eq!(ledger(old), ("running".into(), 1));
    let dead = native_oracle::d04_snapshot(&group, "dead-before-restart", 3);
    dead.assert_extends(&before);
    assert_eq!(dead.state_revision, before.state_revision);
    assert_eq!(dead.member_epoch, before.member_epoch);
    assert_eq!(dead.workspace_epoch, before.workspace_epoch);
    let dead_row = dead.row(old);
    assert_eq!(dead_row.phase, original.phase);
    assert!(dead_row.image && dead_row.mount && dead_row.loop_attached);
    dead_row.assert_same_journal_identity(original);
    println!(
        "D04 old member and guest pidfds exited; same workspace owner PID {}",
        owner.as_raw_pid()
    );
    drop(paused);
    mark("scenario", b"restart");
    systemctl(&["start", MACHINE]);
    assert_ne!(pid(MACHINE), member_pid);
    let held = observe_d04_replay(&group, old, "held", "shutting_down", 3, &dead);
    assert_eq!(held.member_epoch, dead.member_epoch + 1);
    assert_eq!(held.workspace_epoch, held.member_epoch);
    assert!(
        held.row(old).image
            && held.row(old).mount
            && held.row(old).loop_attached
            && !held.row(old).leaf
    );
    let next = marker("recovered-held");
    assert_eq!(pid(OWNER), owner);
    assert_eq!(ledger(old), ("shutting_down".into(), 1));
    assert_eq!(ledger(&next), ("running".into(), 1));
    assert_removed(&group, &pending);
    let sibling = native_oracle::d04_snapshot(&group, "sibling-ran-while-held", 4);
    sibling.assert_extends(&held);
    assert_eq!(sibling.row(old).cpus, held.row(old).cpus);
    assert!(sibling.row(&next).leaf && sibling.row(&next).image && sibling.row(&next).mount);
    drop(pin);
    mark("unpin", b"yes");
    let terminal = observe_d04_replay(&group, old, "terminal", "terminated", 4, &sibling);
    assert!(terminal.native_empty());
    marker("recovered");
    systemctl(&["stop", MACHINE]);
    assert_removed(&group, old);
    assert_removed(&group, &next);
    let count: u32 = sql()
        .query_one("SELECT count(*) FROM instances", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 5);
    println!(
        "D02/D04/D08 accepted pending and running records were recovered without replay; old unit tree died, same workspace daemon, busy old storage held while a new instance executed"
    );

    let foreign = Path::new(POOL).join("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee.img");
    fs::write(&foreign, b"fixture unrelated backing").unwrap();
    let inode = fs::metadata(&foreign).unwrap().ino();
    mark("scenario", b"foreign");
    systemctl(&["start", MACHINE]);
    marker("foreign-refused");
    systemctl(&["stop", MACHINE]);
    assert_eq!(fs::read(&foreign).unwrap(), b"fixture unrelated backing");
    assert_eq!(fs::metadata(&foreign).unwrap().ino(), inode);
    let count_after: u32 = sql()
        .query_one("SELECT count(*) FROM instances", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count_after, count);
    fs::remove_file(&foreign).unwrap();

    // Simulate systemd with delegation but no automatic manager placement.
    let dropin = Path::new("/run/systemd/system").join(format!("{MACHINE}.d"));
    fs::create_dir_all(&dropin).unwrap();
    fs::write(
        dropin.join("no-subgroup.conf"),
        "[Service]\nDelegateSubgroup=\n",
    )
    .unwrap();
    systemctl(&["daemon-reload"]);
    assert!(
        systemctl(&["show", "-p", "DelegateSubgroup", "--value", MACHINE])
            .trim()
            .is_empty()
    );
    let socket_mode = fs::metadata(SOCKET).unwrap().mode() & 0o777;
    fs::set_permissions(SOCKET, Permissions::from_mode(0o0)).unwrap();
    let proc = Path::new(ROOTFS).join("proc");
    fs::remove_dir(&proc).unwrap();
    mark("scenario", b"prerequisites");
    systemctl(&["start", MACHINE]);
    let member = pid(MACHINE);
    let member_fd = watch_pid(member);
    let deadline = Instant::now() + Duration::from_secs(55);
    while !fixture("fence-failed").is_file() {
        assert!(
            Instant::now() < deadline,
            "startup did not report failed fencing"
        );
        let interval = Timespec {
            tv_sec: 0,
            tv_nsec: 50_000_000,
        };
        assert_eq!(
            poll(
                &mut [PollFd::new(&member_fd, PollFlags::IN)],
                Some(&interval)
            )
            .unwrap(),
            0,
            "member exited waiting for its failed fence"
        );
    }
    assert_eq!(pid(OWNER), owner);
    assert_eq!(pid(MACHINE), member);
    assert_eq!(pids(&group.join("manager")), [member]);
    assert!(pids(&group).is_empty());
    fs::set_permissions(SOCKET, Permissions::from_mode(socket_mode)).unwrap();
    mark("socket-restored", b"yes");
    marker("rootfs-unready");
    fs::create_dir(&proc).unwrap();
    mark("proc-restored", b"yes");
    let repaired = marker("prerequisites-repaired");
    assert_eq!(pid(MACHINE), member);
    assert_removed(&group, &repaired);
    mark("prerequisites-observed", b"yes");
    systemctl(&["stop", MACHINE]);
    println!(
        "L11/§8.4 same member recovered workspace fencing and rootfs readiness, ran and removed a new instance, and occupied manager without DelegateSubgroup"
    );
    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"qualification");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    limits::controller(&group);
    workspace_bounds::controller(&group);
    workspace_bounds::contention_controller(&group);
    saturation::controller(&group);
    cycles::controller(&group);
    systemctl(&["stop", MACHINE, OWNER]);
    assert_eq!(
        fs::read_dir(POOL)
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().file_name() != "lost+found")
            .count(),
        0
    );
    assert_eq!(fs::read_dir(MOUNTS).unwrap().count(), 0);
    println!("D06 startup inventory blocked new admission and preserved the unbound backing inode");
    println!("SWACTOR_SYSTEMD_MEMBER_OK");
}

fn observe_d04_replay(
    group: &Path,
    id: &str,
    barrier: &str,
    phase: &str,
    launches: usize,
    previous: &native_oracle::Snapshot,
) -> native_oracle::Snapshot {
    marker(&format!("d04-{barrier}-ready"));
    let before = native_oracle::d04_snapshot(group, &format!("{barrier}-before-replay"), launches);
    before.assert_extends(previous);
    assert_eq!(before.token("dropped").unwrap().id, id);
    assert_eq!(before.row(id).phase, phase);
    mark(&format!("d04-{barrier}-submit"), b"yes");
    assert_eq!(marker(&format!("d04-{barrier}-checked")), id);
    let after = native_oracle::d04_snapshot(group, &format!("{barrier}-after-replay"), launches);
    after.assert_extends(&before);
    assert_eq!(
        (after.state_revision, after.len()),
        (before.state_revision, before.len())
    );
    assert_eq!(after.row(id).phase, phase);
    after.row(id).assert_same_journal_identity(before.row(id));
    println!(
        "D04 replay phase={phase} token=dropped id={id} identical=same-instance changed=rootfs,cores,ram,workspace:TokenConflict"
    );
    mark(&format!("d04-{barrier}-observed"), b"yes");
    after
}
