use std::time::Instant;

use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use swactor_machine::linux::host::{RootfsRegistration, Sandbox};
use swactor_machine::model::{Bytes, Offer, RootfsId, WorkspacePoolId};
use swactor_machine::store::RootfsGeneration;

use super::super::{
    BWRAP, DELEGATED, FixtureChild, IMAGE, INIT, MEMORY, PIDS, POOL_UUID, guest_guard,
};
use super::*;
use swactor_process::{child_wait, command_spawn, command_status};

const MEMBER: &str = "exec_flow::p06::p06_member";
const ACTIVE: usize = 16;
const GUESTS: usize = ACTIVE + 1;
const PERIOD: Duration = Duration::from_millis(200);
const ROUNDS: u32 = 11;
const WINDOW: Duration = Duration::from_secs(4);
const RECOVERY: Duration = Duration::from_secs(4);
const NATIVE: Duration = Duration::from_secs(10);
// Above the warmed 17-init baseline; guest subprocesses live in separate leaves.
const MEMBER_DELTA: [usize; 3] = [8, 4, 32 * 1024];

fn guard() {
    guest_guard();
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_workspace_contract=p06")
    );
    assert_eq!(
        fs::read_to_string("/sys/block/vdb/size").unwrap().trim(),
        "3145728"
    );
}

#[test]
#[ignore = "requires the disposable 17-vCPU P06 KVM guest"]
fn p06_vm_direct_service() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    guard();
    assert!(rustix::process::geteuid().is_root());
    assert_eq!(
        fs::read_to_string("/sys/devices/system/cpu/online")
            .unwrap()
            .trim(),
        "0-16"
    );
    directory(HOME, 0o755);
    directory(POOL, 0o700);
    let home = Path::new(HOME);
    for (name, mode) in [
        ("journal", 0o700),
        ("mounts", 0o755),
        ("member", 0o700),
        ("rootfs", 0o755),
    ] {
        directory(home.join(name), mode);
    }
    let rootfs = home.join("rootfs");
    for dir in ["work", "proc", "dev"] {
        directory(rootfs.join(dir), 0o755);
    }
    fs::copy(INIT, rootfs.join("arch")).unwrap();
    fs::copy("/bin/swactor-exec-probe", rootfs.join("exec-probe")).unwrap();
    write(rootfs.join(".swactor-init"), []);
    chown(home.join("member"), Some(UID), Some(UID)).unwrap();
    write(
        "/sys/fs/cgroup/cgroup.subtree_control",
        b"+cpuset +memory +pids",
    );
    let delegated = Path::new(DELEGATED);
    directory(delegated, 0o755);
    write(
        delegated.join("cgroup.subtree_control"),
        b"+cpuset +memory +pids",
    );
    assert_eq!(
        fs::read_to_string(delegated.join("cpuset.cpus.effective"))
            .unwrap()
            .trim(),
        "0-16"
    );
    for cpu in 0..GUESTS {
        let siblings = fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
        ))
        .unwrap();
        assert_eq!(siblings.trim(), cpu.to_string());
    }
    println!(
        "P06 KVM topology: online and effective CPUs 0-16; 17 singleton thread-sibling groups verified in sysfs"
    );
    let manager = delegated.join("manager");
    directory(&manager, 0o755);
    chown(delegated, Some(UID), Some(UID)).unwrap();
    chown(delegated.join("cgroup.procs"), Some(UID), Some(UID)).unwrap();
    let mut cmd = Command::new("/bin/sh");
    cmd.args([
        "-c",
        "echo $$ > \"$1/cgroup.procs\" || exit 1; shift; exec \"$@\"",
        "p06-fixture",
    ])
    .arg(&manager)
    .args([
        "/bin/setpriv",
        "--reuid=1000",
        "--regid=1000",
        "--clear-groups",
        "/bin/linux_contract",
        "--ignored",
        "--exact",
        MEMBER,
        "--nocapture",
    ])
    .env(
        "SWACTOR_LAUNCH_POOL_INODE",
        fs::metadata(POOL).unwrap().ino().to_string(),
    )
    .stdin(Stdio::piped())
    .stdout(Stdio::piped());
    let mut member = FixtureChild(command_spawn(&mut cmd).unwrap());
    let mut input = member.0.stdin.take().unwrap();
    let mut lines = BufReader::new(member.0.stdout.take().unwrap()).lines();
    let store = controller_lines(&mut lines, "p06-store");
    let workspace = |mode| {
        let mut cmd = Command::new("/bin/swactor-machine-workspace");
        cmd.args([
            mode,
            "/state/launch/journal",
            POOL,
            "/state/launch/mounts",
            "/state/launch/serve.sock",
            "1000",
            &store,
            "67108864",
            "2147483648",
        ]);
        cmd
    };
    assert!(command_status(&mut workspace("install")).unwrap().success());
    let mut server =
        FixtureChild(command_spawn(workspace("serve").stdout(Stdio::piped())).unwrap());
    let mut ready = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready.trim(), "workspace inspection ready");
    input.write_all(b"\n").unwrap();

    let names = controller_lines(&mut lines, "p06-held");
    let names: Vec<_> = names.split_ascii_whitespace().collect();
    assert_eq!(names.len(), GUESTS);
    let ledger = rusqlite::Connection::open_with_flags(
        home.join("member/ledger.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let epoch = || {
        ledger
            .query_one("SELECT owner_epoch FROM metadata", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    let owner_epoch = epoch();
    let mut cpus = Vec::new();
    for (index, name) in names.iter().enumerate() {
        let cpu: u32 = ledger
            .query_one(
                "SELECT cpu FROM held_cpus WHERE lower(hex(instance_id)) = ?1",
                [name],
                |r| r.get(0),
            )
            .unwrap();
        cpus.push(cpu);
        assert_phase(name, "running", 1);
        let leaf = delegated.join(name);
        assert_eq!(
            fs::read_to_string(leaf.join("cpuset.cpus.effective"))
                .unwrap()
                .trim(),
            cpu.to_string()
        );
        assert_eq!(
            fs::metadata(Path::new(POOL).join(format!("{name}.img")))
                .unwrap()
                .len(),
            IMAGE as u64
        );
        let commands = fs::read_to_string(leaf.join("cgroup.procs"))
            .unwrap()
            .split_ascii_whitespace()
            .filter(|pid| {
                fs::read_to_string(format!("/proc/{pid}/comm"))
                    .is_ok_and(|name| name.trim() == "exec-probe")
            })
            .count();
        assert_eq!(commands, usize::from(index < ACTIVE), "guest {name}");
    }
    cpus.sort_unstable();
    assert_eq!(cpus, (0..GUESTS as u32).collect::<Vec<_>>());
    println!(
        "P06 independent held cut: 17 Running rows, distinct SQL holds and matching native leaves, 17 funded images, 16 live commands and one idle contender, epoch={owner_epoch}"
    );
    input.write_all(b"\n").unwrap();
    for line in lines {
        println!("{}", line.unwrap());
    }
    assert!(child_wait(&mut member.0).unwrap().success());
    for name in names {
        assert_removed(delegated, name);
    }
    assert_eq!(epoch(), owner_epoch, "the owner epoch changed under load");
    let removed: usize = ledger
        .query_one(
            "SELECT count(*) FROM native_operations WHERE kind='teardown' AND settled=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(removed, GUESTS);
    fs::remove_dir(manager).unwrap();
    fs::remove_dir(delegated).unwrap();
    println!(
        "P06_NATIVE_SERVICE_OK: 17 settled teardowns and no leaves, mounts, backings or held CPUs"
    );
}

#[test]
#[ignore = "unprivileged disposable P06 VM member subprocess"]
fn p06_member() {
    guard();
    assert_eq!(rustix::process::geteuid().as_raw(), UID);
    let home = Path::new(HOME);
    let mut ledger = Ledger::install(&home.join("member")).unwrap();
    let meta = ledger.metadata().unwrap();
    stage(
        "p06-store",
        &format!("{:032x}", u128::from_be_bytes(*meta.store_id.as_bytes())),
    );
    let rootfs = RootfsId("fixture".into());
    let pool = WorkspacePoolId {
        directory: POOL.into(),
        filesystem_uuid: POOL_UUID,
        directory_inode: std::env::var("SWACTOR_LAUNCH_POOL_INODE")
            .unwrap()
            .parse()
            .unwrap(),
    };
    let host = Host {
        delegated_cgroup: DELEGATED.into(),
        launcher: "/bin/swactor-machine-launch".into(),
        pid_limit: PIDS.try_into().unwrap(),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: pool.clone(),
        sandbox: Sandbox::new(
            BWRAP,
            INIT,
            vec![
                RootfsRegistration::new(
                    rootfs.clone(),
                    RootfsGeneration([0x06; 16]),
                    home.join("rootfs"),
                    "arch",
                )
                .unwrap(),
            ],
        ),
    };
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(parts, TokioBackend::new(TokioConfig::default()).unwrap()).unwrap();
    let clock = engine.handle();
    let timers = FixtureTimers::new(&runtime);
    let tasks = engine.task_spawner();
    let launcher = Launcher::new(&runtime, &clock, TIMING).unwrap();
    let native_budget = || Budget::from_remaining(&clock, NATIVE).unwrap();
    let key = Key {
        store: meta.store_id,
        owner_epoch: meta.owner_epoch,
        sequence: 1,
    };
    let policy = host.probe(&clock, native_budget(), key).unwrap();
    let cores: Vec<_> = policy
        .capacity
        .topology
        .cores()
        .iter()
        .filter(|c| c.eligible)
        .map(|c| c.identity.clone())
        .collect();
    assert_eq!(cores.len(), GUESTS);
    assert!(cores.iter().all(|c| c.siblings().len() == 1));
    let offer = Offer::new(
        cores,
        Bytes::new(i128::from(MEMORY) * GUESTS as i128).unwrap(),
        Bytes::new(i128::from(IMAGE) * GUESTS as i128).unwrap(),
        pool,
    )
    .unwrap();
    ledger.put_offer(0, &offer).unwrap();
    let limits = Limits::default();
    assert_eq!(limits.exec, ACTIVE);
    let (service, mut native, owner) =
        Service::start(&clock, &tasks, ledger, Some(policy), limits).unwrap();
    let recovery = service.recovery();
    let (fence, mut native) = run(&tasks, async move {
        (native.fence.recv().await.unwrap(), native)
    });
    let meta = fence.metadata();
    assert_eq!(
        exchange(
            &host.workspace_socket,
            Request {
                key: Key {
                    owner_epoch: meta.owner_epoch,
                    ..key
                },
                operation: RequestOp::Fence
            }
        ),
        ReplyOp::Fence(Ok(()))
    );
    fence.verified(meta.store_id, meta.owner_epoch, Box::new([]));
    run(&tasks, async move {
        let mut recovery = recovery;
        recovery
            .wait_for(|r| !matches!(r, Recovery::AwaitingFence))
            .await
            .unwrap();
        assert_eq!(
            *recovery.borrow(),
            Recovery::Fenced {
                owner_epoch: meta.owner_epoch
            }
        );
    });
    let mut clients = Vec::with_capacity(GUESTS);
    let mut guests = Vec::with_capacity(GUESTS);
    let mut observers = Vec::with_capacity(GUESTS);
    let mounts = home.join("mounts");
    for i in 0..GUESTS {
        let request = CreateRequest::new(rootfs.clone(), 1, MEMORY.into(), IMAGE.into()).unwrap();
        let reply = service
            .create(
                budget(&clock),
                CreateToken(format!("p06-{i}").into()),
                request,
            )
            .unwrap();
        let (mut setup, lanes) = run(&tasks, async move {
            let created = reply.receive().await.unwrap();
            assert_eq!(created.phase, Phase::Pending);
            let setup = native.setup.recv().await.unwrap();
            assert_eq!(setup.instance().id, created.instance_id);
            (setup, native)
        });
        native = lanes;
        let id = setup.instance().id;
        let name = native_name(id);
        let prepared = prepare(
            &host,
            &mounts,
            meta.store_id,
            setup.intent(),
            setup.instance(),
            native_budget(),
        )
        .unwrap();
        let (guest, ready) = run(
            &tasks,
            launcher
                .start(prepared, native_budget())
                .unwrap()
                .wait_ready(),
        )
        .unwrap();
        observers.push(setup.observe_init().unwrap());
        setup.finish(SetupReport::Ready(ready), guest.resources);
        let client = Client {
            service: service.clone(),
            clock: clock.clone(),
            timers: timers.clone(),
            id,
            leaf: host.delegated_cgroup.join(&name),
            data: mounts.join(&name).join("data"),
        };
        clients.push(client);
        guests.push(Some(guest));
    }
    let spawner = tasks.clone();
    let (clients, mut native, guests) = run(&tasks, async move {
        pressure(clients, native, guests, spawner).await
    });
    let mut retirement: Vec<_> = clients.into_iter().zip(guests).zip(observers).collect();
    // Terminate at the saturated cut already enqueued this instance's cleanup.
    retirement.swap(0, ACTIVE - 1);
    for ((client, guest), observer) in retirement {
        let guest = guest.unwrap();
        let mut shutdown = observer.shutdown_requests();
        let (client, lanes, work, intent) = run(&tasks, async move {
            if client.status().await.stored.instance.phase == Phase::Running {
                assert_eq!(client.terminate().await, Phase::ShuttingDown);
            }
            let intent = shutdown.wait_for(Option::is_some).await.unwrap().unwrap();
            let work = native.cleanup.recv().await.unwrap();
            assert_eq!(work.intent(), intent);
            (client, native, work, intent)
        });
        native = lanes;
        teardown::stop(
            &host,
            intent,
            guest.resources.cgroup.unwrap(),
            native_budget(),
        )
        .unwrap();
        drop(guest);
        drop(observer);
        teardown::cleanup(&host, meta.store_id, work, native_budget()).unwrap();
        run(&tasks, async move {
            client
                .wait_phase(Phase::ShuttingDown, Phase::Terminated)
                .await
        });
    }
    run(&tasks, async move { owner.shutdown().await.unwrap() });
}

// FD and thread counts are samples. VmHWM is the kernel's process RSS high-water counter.
fn usage() -> [usize; 3] {
    let status = fs::read_to_string("/proc/self/status").unwrap();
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
    [
        fs::read_dir("/proc/self/fd").unwrap().count(),
        number("Threads:"),
        number("VmHWM:"),
    ]
}

async fn pressure(
    clients: Vec<Client>,
    mut native: NativeWork,
    mut guests: Vec<Option<Guest>>,
    tasks: TaskSpawner,
) -> (Vec<Client>, NativeWork, Vec<Option<Guest>>) {
    for client in &clients {
        client.wait_phase(Phase::Pending, Phase::Running).await;
    }
    let contender = &clients[ACTIVE];
    let healthy = Instant::now();
    assert!(!contender.status().await.exec_busy);
    assert_eq!(
        contender
            .no_output(
                &mut native,
                guests[ACTIVE].as_mut().unwrap(),
                &[PROBE, "127"]
            )
            .await,
        ExecEnd::Exited(127)
    );
    assert!(healthy.elapsed() < CONTROL);
    let base = usage();
    let mut peak = base;
    let mut sample = || {
        let now = usage();
        for i in 0..now.len() {
            peak[i] = peak[i].max(now[i]);
            assert!(
                peak[i] <= base[i] + MEMBER_DELTA[i],
                "base={base:?}, peak={peak:?}, delta={MEMBER_DELTA:?}"
            );
        }
    };
    println!(
        "P06 direct-service budgets declared: default Exec limit {ACTIVE}, {ROUNDS} excess attempts every {PERIOD:?}, window <= {WINDOW:?}, control <= {CONTROL:?}, recovery <= {RECOVERY:?}; warmed calibration {:?}; FD/threads/RSS KiB allowances {MEMBER_DELTA:?}",
        healthy.elapsed()
    );
    let oldest = Instant::now();
    let mut held = Vec::with_capacity(ACTIVE);
    for (client, guest) in clients.iter().zip(&mut guests).take(ACTIVE) {
        let (ticket, work) = client.dispatch(&mut native, &[PROBE, "quiet"]).await;
        let mut guest = guest.take().unwrap();
        let (send, done) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            let result = guest.execute(work).await;
            let _ = send.send((guest, result));
        });
        held.push((ticket, done));
    }
    for client in &clients[..ACTIVE] {
        assert_eq!(client.marker("quiet-ready").await, "!\n");
    }
    stage(
        "p06-held",
        &clients
            .iter()
            .map(|c| native_name(c.id))
            .collect::<Vec<_>>()
            .join(" "),
    );
    let window = Instant::now();
    let mut status_max = Duration::ZERO;
    let mut busy_max = Duration::ZERO;
    for round in 0..ROUNDS {
        if let Some(delay) = (PERIOD * round).checked_sub(window.elapsed()) {
            contender.timers.delay(&contender.clock, delay).await;
        }
        let begin = Instant::now();
        let row = contender.status().await;
        assert_eq!(row.stored.instance.phase, Phase::Running);
        assert!(
            !row.exec_busy && !row.worker_lost,
            "contender is not idle and healthy"
        );
        status_max = status_max.max(begin.elapsed());
        let begin = Instant::now();
        assert!(matches!(
            contender
                .request(budget(&contender.clock), &[PROBE, "record"])
                .receive()
                .await,
            Err(ServiceError::Busy)
        ));
        busy_max = busy_max.max(begin.elapsed());
        assert!(
            native.exec.is_empty(),
            "a denied contender got a native dispatch"
        );
        assert!(!contender.data.join("exec-count").exists());
        sample();
    }
    assert!(window.elapsed() >= PERIOD * (ROUNDS - 1) && window.elapsed() < WINDOW);
    assert!(status_max < CONTROL && busy_max < CONTROL);
    for client in &clients[..ACTIVE] {
        let row = client.status().await;
        assert!(row.exec_busy && !row.worker_lost);
    }
    let oldest_age = oldest.elapsed();
    let recovery = Instant::now();
    // Cancel a live Exec by committed control while at capacity, before any
    // other command is released. Its native completion returns the slot.
    let (cancelled, done) = held.pop().unwrap();
    let stop = Instant::now();
    assert_eq!(clients[ACTIVE - 1].terminate().await, Phase::ShuttingDown);
    let stop_ack = stop.elapsed();
    assert!(stop_ack < CONTROL);
    assert_eq!(
        finish(cancelled, unexpected_output).await,
        ExecEnd::Cancelled
    );
    let (guest, result) = done.await.unwrap();
    result.unwrap();
    guests[ACTIVE - 1] = Some(guest);
    let useful = Instant::now();
    assert_eq!(
        contender
            .no_output(
                &mut native,
                guests[ACTIVE].as_mut().unwrap(),
                &[PROBE, "record"]
            )
            .await,
        ExecEnd::Exited(0)
    );
    assert_eq!(fs::read(contender.data.join("exec-count")).unwrap(), b"x");
    let recovered = recovery.elapsed();
    assert!(recovered < RECOVERY);
    sample();
    // Release each remaining native dependency; require a useful terminal for
    // every admitted command rather than merely counting admissions.
    for client in &clients[..ACTIVE - 1] {
        write(client.data.join("quiet-release"), b"release");
    }
    for (i, (ticket, done)) in held.into_iter().enumerate() {
        assert_eq!(finish(ticket, unexpected_output).await, ExecEnd::Exited(23));
        let (guest, result) = done.await.unwrap();
        result.unwrap();
        guests[i] = Some(guest);
    }
    sample();
    println!(
        "P06 direct-service observed: active={ACTIVE}, idle contender refused {ROUNDS}/{ROUNDS}; status max={status_max:?}, Busy max={busy_max:?}, oldest unsettled={oldest_age:?}, Terminate ACK={stop_ack:?}, recovered Exec={:?}, recovery={recovered:?}; 15 held guests exited 23, one cancelled, one contender append; member FD/threads/RSS HWM KiB base={base:?} peak={peak:?}",
        useful.elapsed()
    );
    (clients, native, guests)
}
