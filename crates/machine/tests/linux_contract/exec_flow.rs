use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt, chown};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{Pid, PidfdFlags, pidfd_open};
use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Runtime};
use swactor_engine::{EngineHandle, TaskSpawner};
use swactor_machine::linux::host::Host;
use swactor_machine::linux::launch::{ExecTiming, Guest, Launcher, prepare};
use swactor_machine::linux::teardown;
use swactor_machine::model::{CreateRequest, CreateToken, Phase};
use swactor_machine::protocol::MAX_DATA_PAYLOAD;
use swactor_machine::protocol::workspace::{FailureCode, Key, PoolId, ReplyOp, Request, RequestOp};
use swactor_machine::service::{
    AdmissionPolicy, Budget, CleanupWork, EXEC_OUTPUT_SLOTS, ExecEnd, ExecEvent, ExecFrame,
    ExecStream, ExecTicket, ExecWork, Limits, NativeWork, Recovery, Reply, Service, ServiceError,
    SetupReport, SetupWork, Status,
};
use swactor_machine::store::{InstanceId, Ledger};
use tokio::sync::Notify;

use super::{
    HOME, POOL, PROBE_PREFIX, UID, controller_lines, directory, exchange, patterned_byte, run,
    stage, until, write,
};

#[path = "p06.rs"]
mod p06;

pub(super) const TIMING: ExecTiming = ExecTiming {
    startup: Duration::from_secs(8),
    cancellation_grace: Duration::from_millis(900),
    post_leader_drain: Duration::from_millis(600),
};

const CONTROL: Duration = Duration::from_millis(700);
const OBSERVE: Duration = Duration::from_secs(3);
const TICK: Duration = Duration::from_millis(5);
const PROBE: &str = "/exec-probe";
const LARGE: usize = 2 * 1024 * 1024;

struct TimerSignal;

impl ActorInterface for TimerSignal {
    type Incoming = Arc<Notify>;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, alert: Arc<Notify>) {
        alert.notify_one();
    }
}

#[derive(Clone)]
struct FixtureTimers {
    sender: ExternalSender,
    address: ActorAddress,
}

impl FixtureTimers {
    fn new(runtime: &Runtime) -> Self {
        Self {
            sender: runtime.create_sender(),
            address: runtime.spawn(TimerSignal).unwrap(),
        }
    }

    async fn delay(&self, clock: &EngineHandle, by: Duration) {
        let alert = Arc::new(Notify::new());
        let timer = clock.send_after(by, self.sender.clone(), self.address, alert.clone());
        alert.notified().await;
        timer.cancel();
    }
}

pub(super) struct FixtureRuntime<'a> {
    pub(super) clock: EngineHandle,
    pub(super) tasks: &'a TaskSpawner,
    pub(super) runtime: &'a Runtime,
}

pub(super) fn member(
    ledger: Ledger,
    policy: AdmissionPolicy,
    host: Host,
    launcher: &Launcher,
    FixtureRuntime {
        clock,
        tasks,
        runtime,
    }: FixtureRuntime<'_>,
    requested: CreateRequest,
) {
    let mounts = Path::new(HOME).join("mounts");
    let (service, mut native, owner) =
        Service::start(runtime, &clock, ledger, Some(policy), Limits::default()).unwrap();

    let (fence, mut native) = run(tasks, async move {
        (native.fence.recv().await.unwrap(), native)
    });
    let meta = fence.metadata();
    let key = Key {
        store: meta.store_id,
        owner_epoch: meta.owner_epoch,
        sequence: 1,
    };
    assert_eq!(
        exchange(
            &host.workspace_socket,
            Request {
                key,
                operation: RequestOp::Fence
            }
        ),
        ReplyOp::Fence(Ok(()))
    );
    // The controller verified and removed every earlier fixture leaf and mount.
    assert_eq!(fs::read_dir(&mounts).unwrap().count(), 0);
    let entries: Vec<_> = fs::read_dir(&host.delegated_cgroup)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.file_name())
        .collect();
    assert_eq!(entries, [std::ffi::OsString::from("manager")]);
    fence.verified(meta.store_id, meta.owner_epoch, Box::new([]));

    let mut recovery = service.recovery();
    let create_service = service.clone();
    let service_clock = clock.clone();
    let (mut setup, native, requested) = run(tasks, async move {
        loop {
            match &*recovery.borrow_and_update() {
                Recovery::Fenced { owner_epoch } => {
                    assert_eq!(*owner_epoch, meta.owner_epoch);
                    break;
                }
                Recovery::Failed(error) => panic!("service fencing failed: {error}"),
                Recovery::AwaitingFence => {}
            }
            recovery.changed().await.unwrap();
        }
        let created = create_service
            .create(
                budget(&service_clock),
                CreateToken("stage17-exec-flow".into()),
                requested.clone(),
            )
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(created.phase, Phase::Pending);
        assert!(!created.replay);
        let setup = native.setup.recv().await.unwrap();
        assert_eq!(setup.intent().instance_id, created.instance_id);
        (setup, native, requested)
    });
    let id = setup.intent().instance_id;
    let name = format!("{:032x}", u128::from_be_bytes(id.0));
    let boot = Budget::from_remaining(&clock, TIMING.startup).unwrap();
    let prepared = prepare(
        &host,
        &mounts,
        meta.store_id,
        setup.intent(),
        setup.instance(),
        boot,
    )
    .unwrap();
    let resources = prepared.resources();
    let starting = launcher.start(prepared, boot).unwrap();
    let (guest, ready) = run(tasks, starting.wait_ready()).unwrap();
    assert_eq!(guest.resources, resources);
    let observer = setup.observe_init().unwrap();
    let fixture = Client {
        service,
        clock,
        timers: FixtureTimers::new(runtime),
        id,
        leaf: host.delegated_cgroup.join(&name),
        data: mounts.join(&name).join("data"),
    };
    let mut shutdown = observer.shutdown_requests();
    let (fixture, mut native, mut guest, detached, sibling_setup) = run(tasks, {
        let request = requested.clone();
        async move {
            let mut guest = guest;
            let mut native = native;
            setup.finish(SetupReport::Ready(ready), resources);
            fixture.wait_phase(Phase::Pending, Phase::Running).await;
            let detached = fixture.exercise(&mut native, &mut guest).await;
            let sibling = fixture
                .admit(&mut native, "teardown-sibling", request)
                .await;
            (fixture, native, guest, detached, sibling)
        }
    });

    let sibling = sibling_setup.intent().instance_id;
    let sibling_name = native_name(sibling);
    let mut sibling_setup = sibling_setup;
    let boot = Budget::from_remaining(&fixture.clock, TIMING.startup).unwrap();
    let sibling_prepared = prepare(
        &host,
        &mounts,
        meta.store_id,
        sibling_setup.intent(),
        sibling_setup.instance(),
        boot,
    )
    .unwrap();
    let (sibling_guest, sibling_ready) = run(
        tasks,
        launcher.start(sibling_prepared, boot).unwrap().wait_ready(),
    )
    .unwrap();
    let sibling_observer = sibling_setup.observe_init().unwrap();
    let mut sibling_stop = sibling_observer.shutdown_requests();
    sibling_setup.finish(SetupReport::Ready(sibling_ready), sibling_guest.resources);
    let sibling_client = fixture.at(
        sibling,
        host.delegated_cgroup.join(&sibling_name),
        mounts.join(&sibling_name).join("data"),
    );

    let mismatch = exchange(
        &host.workspace_socket,
        Request {
            key: Key {
                sequence: 10,
                ..key
            },
            operation: RequestOp::RemoveChecked {
                instance: id,
                expected_pool: PoolId {
                    filesystem_uuid: host.workspace_pool.filesystem_uuid,
                    directory_inode: host.workspace_pool.directory_inode,
                },
                expected_uuid: Some([0xff; 16]),
            },
        },
    );
    assert!(
        matches!(mismatch, ReplyOp::Remove(_, Err(error)) if error.code == FailureCode::OwnershipMismatch)
    );

    let (fixture, native, ticket, exec) = run(tasks, async move {
        let (ticket, exec) = fixture.dispatch(&mut native, &[PROBE, "hold"]).await;
        (fixture, native, ticket, exec)
    });
    let (joined, receipt) = tokio::sync::oneshot::channel();
    tasks.spawn(async move {
        let result = guest.execute(exec).await;
        drop(guest);
        observer.lost("fixture stopped the instance via cgroup.kill".into());
        let _ = joined.send(result);
    });
    let ticket = run(tasks, async move {
        let mut ticket = ticket;
        let Some(ExecEvent::Output(frame)) = ticket.next().await.unwrap() else {
            panic!("no running Exec before Terminate")
        };
        assert_eq!(frame.bytes(), b"in-flight\n");
        ticket
    });
    stage("service-live", &format!("{name} {detached} {sibling_name}"));
    let (fixture, native, intent) = run(tasks, async move {
        assert_eq!(fixture.terminate().await, Phase::ShuttingDown);
        shutdown.changed().await.unwrap();
        let intent = shutdown.borrow_and_update().unwrap();
        assert_eq!(intent.instance_id, id);
        assert!(fixture.status().await.exec_busy);
        assert!(
            native.cleanup.is_empty(),
            "cleanup ran before the Exec stream owner joined"
        );
        (fixture, native, intent)
    });
    let failure = teardown::stop(
        &host,
        intent,
        resources.cgroup.unwrap(),
        budget(&fixture.clock),
    )
    .unwrap_err();
    assert_eq!(failure.component, "cgroup", "{failure}");
    stage("service-stop-blocked", &name);
    let start = fixture.clock.now().to_instant();
    teardown::stop(
        &host,
        intent,
        resources.cgroup.unwrap(),
        budget(&fixture.clock),
    )
    .unwrap();
    let (fixture, native, work) = run(tasks, async move {
        let mut native = native;
        assert!(matches!(
            finish(ticket, unexpected_output).await,
            ExecEnd::InitLost(_)
        ));
        assert!(receipt.await.unwrap().is_err());
        let work = native.cleanup.recv().await.unwrap();
        assert_eq!(work.intent(), intent);
        (fixture, native, work)
    });
    let elapsed = fixture.clock.now().to_instant() - start;
    assert!(
        elapsed < OBSERVE,
        "frozen init stop exceeded the fixture responsiveness budget: {elapsed:?}"
    );
    println!("Stage18 L09 out-of-band stop settled the frozen Exec in {elapsed:?}");
    let failure =
        teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)).unwrap_err();
    assert!(failure.to_string().contains("Busy"), "{failure}");
    let (fixture, sibling_client, native, sibling_guest) = run(tasks, async move {
        let mut native = native;
        let mut sibling_guest = sibling_guest;
        fixture.wait_cleanup_error("Busy").await;
        sibling_client
            .wait_phase(Phase::Pending, Phase::Running)
            .await;
        assert_eq!(
            sibling_client
                .no_output(&mut native, &mut sibling_guest, &[PROBE, "record"])
                .await,
            ExecEnd::Exited(0)
        );
        (fixture, sibling_client, native, sibling_guest)
    });
    stage("service-busy", &name);

    let (fixture, native, work) = retry(tasks, fixture, native);
    let failure =
        teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)).unwrap_err();
    assert_eq!(failure.component, "cgroup", "{failure}");
    let fixture = run(tasks, async move {
        fixture.wait_cleanup_error("cgroup").await;
        fixture
    });
    stage("service-foreign", &name);

    let (fixture, native, work) = retry(tasks, fixture, native);
    teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)).unwrap();
    let (fixture, native, creator) = run(tasks, async move {
        let mut native = native;
        assert!(
            !fixture
                .wait_phase(Phase::ShuttingDown, Phase::Terminated)
                .await
                .exec_busy
        );
        let creator = fixture
            .admit(&mut native, "teardown-during-setup", requested)
            .await;
        (fixture, native, creator)
    });
    stage("service-removed", &name);

    let creator_id = creator.intent().instance_id;
    let creator_name = native_name(creator_id);
    let creator_client = fixture.at(
        creator_id,
        host.delegated_cgroup.join(&creator_name),
        mounts.join(&creator_name).join("data"),
    );
    let prepared = prepare(
        &host,
        &mounts,
        meta.store_id,
        creator.intent(),
        creator.instance(),
        budget(&fixture.clock),
    )
    .unwrap();
    let creator_resources = prepared.resources();
    let cancel = creator.cancellation();
    let (creator_client, mut native) = run(tasks, async move {
        assert_eq!(creator_client.terminate().await, Phase::ShuttingDown);
        assert!(*cancel.borrow());
        assert!(
            native.cleanup.is_empty(),
            "cleanup dispatched while setup still owns effects"
        );
        assert!(creator_client.data.is_dir() && creator_client.leaf.is_dir());
        (creator_client, native)
    });
    stage("service-creator-held", &creator_name);
    drop(prepared);
    creator.finish(SetupReport::Cancelled, creator_resources);
    let (work, native) = run(tasks, async move {
        (native.cleanup.recv().await.unwrap(), native)
    });
    assert_eq!(work.intent().instance_id, creator_id);
    teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)).unwrap();
    run(tasks, async move {
        creator_client
            .wait_phase(Phase::ShuttingDown, Phase::Terminated)
            .await
    });
    stage("service-creator-removed", &creator_name);

    let (sibling_client, native, work, stop) = run(tasks, async move {
        let mut native = native;
        let mut guest = sibling_guest;
        assert_eq!(
            sibling_client
                .no_output(&mut native, &mut guest, &[PROBE, "127"])
                .await,
            ExecEnd::Exited(127)
        );
        assert_eq!(sibling_client.terminate().await, Phase::ShuttingDown);
        sibling_stop.changed().await.unwrap();
        let stop = sibling_stop.borrow_and_update().unwrap();
        let work = native.cleanup.recv().await.unwrap();
        (sibling_client, native, work, (stop, guest))
    });
    teardown::stop(
        &host,
        stop.0,
        stop.1.resources.cgroup.unwrap(),
        budget(&fixture.clock),
    )
    .unwrap();
    drop(stop.1);
    drop(sibling_observer);
    stage("service-before-release", &sibling_name);
    let (mut fixture, mut native, mut work) = (sibling_client, native, work);
    loop {
        match teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)) {
            Ok(()) => break,
            Err(failure) if failure.to_string().contains("Busy") => {
                // A transient mount reference can outlive the guest. Request a
                // fresh attempt instead of attributing the hold to the SQL
                // release fault; native removal must succeed first.
                (fixture, native, work) = retry(tasks, fixture, native);
            }
            Err(failure) => panic!("native removal failed before the release fault: {failure}"),
        }
    }
    stage("service-native-absent", &sibling_name);
    let (fixture, native) = run(tasks, async move {
        let start = fixture.clock.now().to_instant();
        loop {
            let status = fixture.status().await;
            assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
            assert!(
                !status.worker_lost,
                "the native worker delivered its receipt"
            );
            if status.receipt_retryable {
                break;
            }
            assert!(fixture.clock.now().to_instant() - start < OBSERVE);
            fixture.timers.delay(&fixture.clock, TICK).await;
        }
        (fixture, native)
    });
    stage("service-release-held", &sibling_name);
    // Clearing the SQL fault must let an explicit retry settle the durable
    // intent, release the CPU once, and leave no lost-owner signal.
    let (fixture, native, work) = retry(tasks, fixture, native);
    teardown::cleanup(&host, meta.store_id, work, budget(&fixture.clock)).unwrap();
    run(tasks, async move {
        let mut native = native;
        assert!(native.cleanup.try_recv().is_err());
        let status = fixture
            .wait_phase(Phase::ShuttingDown, Phase::Terminated)
            .await;
        assert_eq!(status.stored.instance.phase, Phase::Terminated);
        assert!(!status.worker_lost && !status.receipt_retryable);
        assert_eq!(status.stored.cleanup_error, None);
    });
    run(tasks, async move { owner.shutdown().await.unwrap() });
}

pub(super) fn controller(
    delegated: &Path,
    lines: &mut impl Iterator<Item = io::Result<String>>,
    input: &mut impl Write,
) {
    let live = controller_lines(lines, "service-live");
    let fields: Vec<_> = live.split_ascii_whitespace().collect();
    let &[name, detached, sibling] = fields.as_slice() else {
        panic!("invalid fixture marker: {live}");
    };
    let leaf = delegated.join(name);
    let detached = host_pid(&leaf, detached.parse().unwrap())
        .expect("detached child must still be in its leaf");
    let detached = pidfd_open(detached, PidfdFlags::empty()).unwrap();
    let mut pollfd = [PollFd::new(&detached, PollFlags::IN)];
    let now = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert_eq!(poll(&mut pollfd, Some(&now)).unwrap(), 0);
    let mount = Path::new(HOME).join("mounts").join(name);
    let image = Path::new(POOL).join(format!("{name}.img"));
    let sibling_leaf = delegated.join(sibling);
    let sibling_file = Path::new(HOME)
        .join("mounts")
        .join(sibling)
        .join("data/exec-count");
    let journal = rusqlite::Connection::open_with_flags(
        Path::new(HOME).join("journal/workspace.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let id = u128::from_str_radix(name, 16).unwrap().to_be_bytes();
    let journal_state = |id: &[u8]| {
        journal
            .query_one(
                "SELECT state FROM instances WHERE instance = ?1",
                [id],
                |row| row.get::<_, u8>(0),
            )
            .unwrap()
    };
    assert_eq!(
        journal_state(&id),
        swactor_machine::protocol::workspace::JournalState::Prepared as u8
    );
    let held_mount = fs::File::open(mount.join("data")).unwrap();
    let old_inode = fs::metadata(&leaf).unwrap().ino();
    let kill = leaf.join("cgroup.kill");
    let kill_mode = fs::metadata(&kill).unwrap().mode() & 0o777;
    fs::set_permissions(&kill, fs::Permissions::from_mode(0o0)).unwrap();
    write(leaf.join("cgroup.freeze"), b"1");
    until(|| {
        fs::read_to_string(leaf.join("cgroup.events"))
            .unwrap()
            .lines()
            .any(|line| line == "frozen 1")
            .then_some(())
    });
    input.write_all(b"\n").unwrap();

    assert_eq!(controller_lines(lines, "service-stop-blocked"), name);
    assert_eq!(fs::metadata(&leaf).unwrap().ino(), old_inode);
    assert_eq!(
        journal_state(&id),
        swactor_machine::protocol::workspace::JournalState::Prepared as u8
    );
    assert_phase(name, "shutting_down", 2);
    assert_eq!(poll(&mut pollfd, Some(&now)).unwrap(), 0);
    fs::set_permissions(&kill, fs::Permissions::from_mode(kill_mode)).unwrap();
    input.write_all(b"\n").unwrap();

    assert_eq!(controller_lines(lines, "service-busy"), name);
    assert_absent(&leaf);
    assert!(mount.join("data").is_dir());
    assert!(image.is_file());
    assert_phase(name, "shutting_down", 2);
    assert_phase(sibling, "running", 2);
    assert_eq!(fs::read(&sibling_file).unwrap(), b"x");
    assert!(sibling_leaf.is_dir());
    assert_eq!(poll(&mut pollfd, Some(&now)).unwrap(), 1);
    assert!(pollfd[0].revents().contains(PollFlags::IN));
    println!("Stage17 L07/L09 detached child remained in its leaf and died on cgroup termination");
    println!("Stage18 W06 busy workspace retained allocation while the sibling executed");

    directory(&leaf, 0o700);
    chown(&leaf, Some(UID), Some(UID)).unwrap();
    let foreign_inode = fs::metadata(&leaf).unwrap().ino();
    assert_ne!(foreign_inode, old_inode);
    input.write_all(b"\n").unwrap();
    assert_eq!(controller_lines(lines, "service-foreign"), name);
    assert_eq!(fs::metadata(&leaf).unwrap().ino(), foreign_inode);
    assert_phase(name, "shutting_down", 2);
    assert!(mount.join("data").is_dir() && image.is_file());
    println!("Stage18 M09 replacement leaf blocked removal and preserved backing");
    fs::remove_dir(&leaf).unwrap();
    drop(held_mount);
    input.write_all(b"\n").unwrap();

    assert_eq!(controller_lines(lines, "service-removed"), name);
    assert_removed(delegated, name);
    assert_eq!(
        journal_state(&id),
        swactor_machine::protocol::workspace::JournalState::Removed as u8
    );
    assert_eq!(fs::read(sibling_file).unwrap(), b"x");
    input.write_all(b"\n").unwrap();

    let creator = controller_lines(lines, "service-creator-held");
    assert_phase(&creator, "shutting_down", 2);
    assert!(delegated.join(&creator).is_dir());
    assert!(Path::new(POOL).join(format!("{creator}.img")).is_file());
    println!("Stage18 M08 pending setup retained resources and capacity until its creator settled");
    input.write_all(b"\n").unwrap();
    assert_eq!(controller_lines(lines, "service-creator-removed"), creator);
    assert_removed(delegated, &creator);
    input.write_all(b"\n").unwrap();

    assert_eq!(controller_lines(lines, "service-before-release"), sibling);
    assert_phase(sibling, "shutting_down", 2);
    assert!(sibling_leaf.is_dir());
    assert!(Path::new(POOL).join(format!("{sibling}.img")).is_file());
    let sibling_id = u128::from_str_radix(sibling, 16).unwrap().to_be_bytes();
    let db = rusqlite::Connection::open(Path::new(HOME).join("member/ledger.sqlite3")).unwrap();
    db.execute_batch(&format!(
        "CREATE TRIGGER fixture_reject_release BEFORE DELETE ON held_cpus
         WHEN OLD.instance_id = X'{sibling}'
         BEGIN SELECT RAISE(ABORT, 'fixture release fault'); END;"
    ))
    .unwrap();
    input.write_all(b"\n").unwrap();
    // Native removal is verified before any hold is attributed to the release.
    assert_eq!(controller_lines(lines, "service-native-absent"), sibling);
    assert_native_absence(delegated, sibling);
    assert_eq!(
        journal_state(&sibling_id),
        swactor_machine::protocol::workspace::JournalState::Removed as u8
    );
    assert_phase(sibling, "shutting_down", 2);
    input.write_all(b"\n").unwrap();
    assert_eq!(controller_lines(lines, "service-release-held"), sibling);
    let unsettled: u32 = db.query_one(
        "SELECT count(*) FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown' AND settled = 0",
        [sibling_id.as_slice()], |row| row.get(0),
    ).unwrap();
    assert_eq!(unsettled, 1);
    db.execute_batch("DROP TRIGGER fixture_reject_release")
        .unwrap();
    input.write_all(b"\n").unwrap();
    println!(
        "Stage18 D03 failed release transaction retained allocation after verified native absence"
    );
    println!("Stage18 M10 explicit retry released the held intent exactly once");
    input.write_all(b"\n").unwrap();
}

fn native_name(id: InstanceId) -> String {
    format!("{:032x}", u128::from_be_bytes(id.0))
}

fn assert_phase(name: &str, phase: &str, held: u32) {
    let id = u128::from_str_radix(name, 16).unwrap().to_be_bytes();
    let db = rusqlite::Connection::open_with_flags(
        Path::new(HOME).join("member/ledger.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (actual, count): (String, u32) = db.query_one(
        "SELECT phase, (SELECT count(*) FROM held_cpus WHERE instance_id = instances.id) FROM instances WHERE id = ?1",
        [id.as_slice()], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!((actual.as_str(), count), (phase, held), "{name}");
}

fn assert_absent(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "{path:?}"
    );
}

fn assert_removed(delegated: &Path, name: &str) {
    assert_native_absence(delegated, name);
    assert_phase(name, "terminated", 0);
}

fn assert_native_absence(delegated: &Path, name: &str) {
    assert_absent(&delegated.join(name));
    assert_absent(&Path::new(HOME).join("mounts").join(name));
    assert_absent(&Path::new(POOL).join(format!("{name}.img")));
}

fn retry(
    tasks: &TaskSpawner,
    fixture: Client,
    mut native: NativeWork,
) -> (Client, NativeWork, CleanupWork) {
    run(tasks, async move {
        assert_eq!(fixture.terminate().await, Phase::ShuttingDown);
        let work = native.cleanup.recv().await.unwrap();
        assert_eq!(work.intent().instance_id, fixture.id);
        (fixture, native, work)
    })
}

fn host_pid(leaf: &Path, namespace_pid: u32) -> Option<Pid> {
    fs::read_to_string(leaf.join("cgroup.procs"))
        .unwrap()
        .split_ascii_whitespace()
        .find_map(|pid| {
            let status = match fs::read_to_string(format!("/proc/{pid}/status")) {
                Ok(text) => text,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
                Err(error) => panic!("read cgroup member {pid}: {error}"),
            };
            let pids = status
                .lines()
                .find_map(|line| line.strip_prefix("NSpid:"))?;
            let mut pids = pids.split_ascii_whitespace();
            pids.next()?; // Ignore host-only processes such as the bubblewrap helper.
            (pids.last()?.parse::<u32>().unwrap() == namespace_pid)
                .then(|| Pid::from_raw(pid.parse().unwrap()).unwrap())
        })
}

fn budget(clock: &EngineHandle) -> Budget {
    Budget::from_remaining(clock, CONTROL).unwrap()
}

async fn observe<T>(
    clock: &EngineHandle,
    timers: &FixtureTimers,
    condition: &str,
    mut read: impl FnMut() -> Option<T>,
) -> T {
    let start = clock.now().to_instant();
    loop {
        if let Some(value) = read() {
            return value;
        }
        assert!(
            clock.now().to_instant() - start < OBSERVE,
            "fixture timed out observing {condition}"
        );
        timers.delay(clock, TICK).await;
    }
}

#[derive(Clone)]
struct Client {
    service: Service,
    clock: EngineHandle,
    timers: FixtureTimers,
    id: InstanceId,
    leaf: PathBuf,
    data: PathBuf,
}

impl Client {
    fn at(&self, id: InstanceId, leaf: PathBuf, data: PathBuf) -> Self {
        Self {
            service: self.service.clone(),
            clock: self.clock.clone(),
            timers: self.timers.clone(),
            id,
            leaf,
            data,
        }
    }

    async fn terminate(&self) -> Phase {
        self.service
            .terminate(budget(&self.clock), self.id)
            .unwrap()
            .receive()
            .await
            .unwrap()
    }

    async fn admit(
        &self,
        native: &mut NativeWork,
        token: &str,
        request: CreateRequest,
    ) -> SetupWork {
        let started = self.clock.now().to_instant();
        let created = self
            .service
            .create(budget(&self.clock), CreateToken(token.into()), request)
            .unwrap()
            .receive()
            .await;
        let elapsed = self.clock.now().to_instant() - started;
        let created = created.unwrap_or_else(|error| {
            panic!("Create {token:?} after {elapsed:?} (budget {CONTROL:?}): {error}")
        });
        assert_eq!(created.phase, Phase::Pending);
        println!("Stage17 Create {token:?}: Pending reply after {elapsed:?} (budget {CONTROL:?})");
        let setup = native.setup.recv().await.unwrap();
        assert_eq!(setup.instance().id, created.instance_id);
        setup
    }

    async fn wait_cleanup_error(&self, expected: &str) {
        let start = self.clock.now().to_instant();
        loop {
            let status = self.status().await;
            assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
            if status
                .stored
                .cleanup_error
                .as_deref()
                .is_some_and(|error| error.contains(expected))
            {
                return;
            }
            assert!(
                self.clock.now().to_instant() - start < OBSERVE,
                "cleanup error {expected:?} not persisted"
            );
            self.timers.delay(&self.clock, TICK).await;
        }
    }

    fn request(&self, control: Budget, argv: &[&str]) -> Reply<ExecTicket> {
        self.service
            .exec(
                control,
                self.id,
                argv.iter().copied().map(Into::into).collect(),
            )
            .unwrap()
    }

    async fn work(&self, native: &mut NativeWork, ticket: &ExecTicket) -> ExecWork {
        let work = native.exec.recv().await.unwrap();
        assert_eq!(work.id(), ticket.id());
        work
    }

    async fn dispatch(&self, native: &mut NativeWork, argv: &[&str]) -> (ExecTicket, ExecWork) {
        let ticket = self
            .request(budget(&self.clock), argv)
            .receive()
            .await
            .unwrap();
        let work = self.work(native, &ticket).await;
        (ticket, work)
    }

    async fn status(&self) -> Status {
        self.service
            .describe(budget(&self.clock), self.id)
            .unwrap()
            .receive()
            .await
            .unwrap()
    }

    async fn wait_phase(&self, before: Phase, after: Phase) -> Status {
        let start = self.clock.now().to_instant();
        loop {
            let status = self.status().await;
            if status.stored.instance.phase == after {
                return status;
            }
            assert_eq!(status.stored.instance.phase, before, "{status:?}");
            assert!(
                self.clock.now().to_instant() - start < OBSERVE,
                "instance did not reach {after:?}"
            );
            self.timers.delay(&self.clock, TICK).await;
        }
    }

    async fn busy(&self) {
        let status = self.status().await;
        assert_eq!(status.stored.instance.phase, Phase::Running);
        assert!(status.exec_busy);
        assert!(matches!(
            self.request(budget(&self.clock), &[PROBE, "127"])
                .receive()
                .await,
            Err(ServiceError::Busy)
        ));
    }

    async fn marker(&self, name: &str) -> String {
        let path = self.data.join(name);
        observe(
            &self.clock,
            &self.timers,
            name,
            || match fs::read_to_string(&path) {
                Ok(bytes) => bytes.ends_with('\n').then_some(bytes),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => panic!("read {path:?}: {error}"),
            },
        )
        .await
    }

    async fn exercise(&self, native: &mut NativeWork, guest: &mut Guest) -> String {
        let (ticket, work) = self
            .dispatch(
                native,
                &[PROBE, "binary", "$(not a command); * ' \" \\ \n", ""],
            )
            .await;
        let mut inspect = Patterns::new([(10019, 7), (6031, 201)]);
        let (result, end) = tokio::join!(
            guest.execute(work),
            finish(ticket, |frame| inspect.check(frame))
        );
        result.unwrap();
        assert_eq!(end, ExecEnd::Exited(7));
        inspect.complete();
        for (argv, expected) in [
            (&[PROBE, "127"][..], ExecEnd::Exited(127)),
            (
                &[PROBE, "signal"],
                ExecEnd::Signaled {
                    number: libc::SIGTERM as u8,
                    core_dumped: false,
                },
            ),
            (&[PROBE, "exec-errno"], ExecEnd::Exited(0)),
        ] {
            assert_eq!(self.no_output(native, guest, argv).await, expected);
        }
        for path in ["/missing-exec", "/exec-text"] {
            assert!(matches!(
                self.no_output(native, guest, &[path]).await,
                ExecEnd::Failed(_)
            ));
        }
        println!(
            "Stage17 L06 supervised Exec preserved literal argv and binary streams; exact exits and distinct execution failures"
        );

        self.large(native, guest).await;
        self.no_early_exit(native, guest, "quiet", 23).await;
        self.no_early_exit(native, guest, "early-eof", 24).await;
        println!(
            "Stage17 L08 both quiet and early EOF survived the admission budget until the measured release barrier"
        );
        self.inherited(native, guest, "inherited").await;
        self.inherited(native, guest, "paced-pipe").await;
        self.disconnect(native, guest).await
    }

    async fn no_output(
        &self,
        native: &mut NativeWork,
        guest: &mut Guest,
        argv: &[&str],
    ) -> ExecEnd {
        let (ticket, work) = self.dispatch(native, argv).await;
        let (result, end) = tokio::join!(guest.execute(work), finish(ticket, unexpected_output));
        result.unwrap();
        end
    }

    async fn large(&self, native: &mut NativeWork, guest: &mut Guest) {
        let (mut ticket, work) = self.dispatch(native, &[PROBE, "large"]).await;
        #[cfg(feature = "fixture-output")]
        let measure_ring = guest.output.measure_queue();
        #[cfg(feature = "fixture-output")]
        let check_ring = |cut| {
            let (held, peak) = measure_ring();
            assert!(
                held.0 <= peak.0 && held.1 <= peak.1,
                "{held:?} exceeds {peak:?}"
            );
            assert!(
                (1..=64).contains(&peak.0) && (1..=262_144).contains(&peak.1),
                "process ring peak: {peak:?}"
            );
            println!(
                "L08 process ring {cut}: resident_chunks={}/64 resident_bytes={}/262144 peak_chunks={}/64 peak_bytes={}/262144",
                held.0, held.1, peak.0, peak.1
            );
        };
        let read = async {
            for stream in ["stdout", "stderr"] {
                assert_eq!(self.marker(&format!("large-{stream}-blocked")).await, "!\n");
            }
            let paused = self.clock.now().to_instant();
            self.timers
                .delay(&self.clock, TIMING.post_leader_drain * 2)
                .await;
            let elapsed = self.clock.now().to_instant() - paused;
            assert!(elapsed > TIMING.post_leader_drain);
            assert!(
                !self.data.join("large-written").exists(),
                "output was not backpressured"
            );
            fs::write(self.data.join("large-sample"), []).unwrap();
            let sample = self.marker("large-pipe-sample").await;
            let pipes: Vec<usize> = sample
                .split_ascii_whitespace()
                .map(|n| n.parse().unwrap())
                .collect();
            let &[
                stdout,
                stdout_cap,
                stdout_written,
                stderr,
                stderr_cap,
                stderr_written,
            ] = pipes.as_slice()
            else {
                panic!("invalid pipe occupancy: {sample:?}");
            };
            assert!(stdout_cap > 0 && stderr_cap > 0);
            assert_eq!(
                (stdout, stderr),
                (stdout_cap, stderr_cap),
                "both child pipes must be full"
            );
            self.busy().await;
            #[cfg(feature = "fixture-output")]
            check_ring("before resume");
            let mut inspect = Patterns::new([(LARGE + 19, 3), (LARGE + 31, 193)]);
            // No await in this loop: guest.execute cannot refill the ticket
            // while the test counts the bytes already queued at the cut.
            let mut queued = 0;
            for _ in 0..EXEC_OUTPUT_SLOTS {
                let Some(ExecEvent::Output(frame)) = ticket.try_next().unwrap() else {
                    panic!("guest writer blocked without filling the client output queue");
                };
                queued += frame.bytes().len();
                inspect.check(frame);
            }
            let ticket_cap = EXEC_OUTPUT_SLOTS * MAX_DATA_PAYLOAD;
            assert_eq!(queued, ticket_cap, "ticket did not reach its byte ceiling");
            assert_eq!(ticket.try_next().unwrap(), None);
            // All eight credits are now accounted for in the extracted
            // ticket frames. Payload read beyond them can only be the one
            // uncredited pending read per child pipe, not framed output.
            let written = [stdout_written, stderr_written];
            let pipes = [stdout, stderr];
            let pending = std::array::from_fn::<_, 2, _>(|i| {
                written[i].checked_sub(pipes[i] + inspect.seen[i]).unwrap()
            });
            assert_eq!(
                pending, [MAX_DATA_PAYLOAD; 2],
                "init must stop reading when both pending slots fill"
            );
            println!(
                "Stage17 L08 held bytes: stdout_pipe={stdout}/{stdout_cap} stderr_pipe={stderr}/{stderr_cap} init_pending={pending:?} ticket={queued}/{ticket_cap}"
            );
            assert_eq!(
                finish(ticket, |frame| inspect.check(frame)).await,
                ExecEnd::Exited(7)
            );
            inspect.complete();
            assert_eq!(self.marker("large-written").await, "!\n");
            println!(
                "Stage17 L08 exact separated streams beyond the queues after {elapsed:?} of post-leader backpressure"
            );
        };
        let (result, ()) = tokio::join!(guest.execute(work), read);
        result.unwrap();
        #[cfg(feature = "fixture-output")]
        {
            check_ring("after terminal");
            println!("L08 process ring measured through byte-exact resume and final terminal");
        }
    }

    async fn no_early_exit(
        &self,
        native: &mut NativeWork,
        guest: &mut Guest,
        mode: &str,
        exit: i32,
    ) {
        let control = budget(&self.clock);
        let mut ticket = self
            .request(control, &[PROBE, mode])
            .receive()
            .await
            .unwrap();
        let work = self.work(native, &ticket).await;
        let read = async {
            assert_eq!(self.marker(&format!("{mode}-ready")).await, "!\n");
            self.timers.delay(&self.clock, CONTROL + TICK).await;
            assert!(control.remaining(&self.clock).is_zero());
            assert_eq!(
                ticket.try_next().unwrap(),
                None,
                "{mode} settled before its leader exited"
            );
            self.busy().await;
            fs::write(self.data.join(format!("{mode}-release")), []).unwrap();
            assert_eq!(
                finish(ticket, unexpected_output).await,
                ExecEnd::Exited(exit)
            );
        };
        let (result, ()) = tokio::join!(guest.execute(work), read);
        result.unwrap();
    }

    async fn inherited(&self, native: &mut NativeWork, guest: &mut Guest, mode: &str) {
        let paced = mode == "paced-pipe";
        let started = self.clock.now().to_instant();
        let (ticket, work) = self.dispatch(native, &[PROBE, mode]).await;
        let read = async {
            let ready = self.marker(&format!("{mode}-ready")).await;
            let pid = ready.trim().parse().unwrap();
            let holder = host_pid(&self.leaf, pid).expect("pipe holder was not alive");
            let holder_fd = pidfd_open(holder, PidfdFlags::empty()).unwrap();
            self.busy().await;
            let mut stdout_offset = 0;
            let mut stderr_bytes = 0;
            let end = finish(ticket, |frame| match frame.stream {
                ExecStream::Stdout => {
                    let end = stdout_offset + frame.bytes().len();
                    assert_eq!(
                        ready.as_bytes().get(stdout_offset..end),
                        Some(frame.bytes())
                    );
                    stdout_offset = end;
                }
                ExecStream::Stderr if paced => {
                    assert!(frame.bytes().iter().all(|byte| *byte == 0xd3));
                    stderr_bytes += frame.bytes().len();
                }
                ExecStream::Stderr => unexpected_output(frame),
            })
            .await;
            let mut watched = [PollFd::new(&holder_fd, PollFlags::IN)];
            let now = Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            if poll(&mut watched, Some(&now)).unwrap() == 0 {
                let fd = if paced { 2 } else { 1 };
                let holder = holder.as_raw_pid();
                let pipe = fs::read_link(format!("/proc/{holder}/fd/{fd}"));
                panic!(
                    "{mode}: terminal {end:?} arrived while pipe holder PID {holder} was live, fd {fd}: {pipe:?}"
                );
            }
            assert_eq!(stdout_offset, ready.len());
            if paced {
                assert!(stderr_bytes > 0, "paced orphan never emitted output");
                assert!(!self.data.join("paced-pipe-fallback").exists());
            }
            assert_eq!(
                end,
                ExecEnd::IncompleteOutput {
                    limit: TIMING.post_leader_drain
                }
            );
            assert!(self.clock.now().to_instant() - started >= TIMING.post_leader_drain);
            assert!(
                host_pid(&self.leaf, pid).is_none(),
                "slot released with pipe holder in its cgroup"
            );
            ready
        };
        let (result, holder) = tokio::join!(guest.execute(work), read);
        result.unwrap();
        assert_eq!(
            self.no_output(native, guest, &[PROBE, "check-absent", holder.trim()])
                .await,
            ExecEnd::Exited(0)
        );
        println!(
            "Stage17 L10 {mode} reported incomplete output with the configured limit and reaped its holder before reuse"
        );
    }

    async fn disconnect(&self, native: &mut NativeWork, guest: &mut Guest) -> String {
        let first = self.request(budget(&self.clock), &[PROBE, "disconnect"]);
        let competing = self.request(budget(&self.clock), &[PROBE, "127"]);
        let ticket = first.receive().await.unwrap();
        assert!(matches!(competing.receive().await, Err(ServiceError::Busy)));
        let work = self.work(native, &ticket).await;
        let read = async {
            let ready = self.marker("disconnect-ready").await;
            let (ordinary, detached) = ready.trim().split_once(' ').unwrap();
            let owned_pid = ordinary.parse().unwrap();
            let detached_pid = detached.parse().unwrap();
            assert_eq!(self.marker("disconnect-blocked").await, "!\n");
            assert!(!self.data.join("disconnect-written").exists());
            self.busy().await;
            assert!(host_pid(&self.leaf, owned_pid).is_some());
            assert!(host_pid(&self.leaf, detached_pid).is_some());
            let cancelled = self.clock.now().to_instant();
            drop(ticket);
            assert_eq!(
                self.marker("disconnect-term").await,
                "!\n",
                "TERM did not traverse the saturated stream"
            );
            assert!(
                host_pid(&self.leaf, owned_pid).is_some(),
                "TERM-resistant child did not remain during grace"
            );
            self.busy().await;
            loop {
                let status = self.status().await;
                assert_eq!(status.stored.instance.phase, Phase::Running);
                if !status.exec_busy {
                    break;
                }
                assert!(
                    self.clock.now().to_instant() - cancelled < OBSERVE,
                    "disconnect did not settle within the response budget"
                );
                self.timers.delay(&self.clock, TICK).await;
            }
            let elapsed = self.clock.now().to_instant() - cancelled;
            assert!(
                elapsed >= TIMING.cancellation_grace,
                "lease released before cancellation grace: {elapsed:?}"
            );
            assert!(
                elapsed < OBSERVE,
                "cancellation exceeded the fixture response budget: {elapsed:?}"
            );
            assert!(
                host_pid(&self.leaf, owned_pid).is_none(),
                "slot reopened with an owned child in its cgroup"
            );
            assert!(host_pid(&self.leaf, detached_pid).is_some());
            println!(
                "Stage17 L07/L09 dropped saturated reader; Busy held through TERM/grace/group settlement ({elapsed:?})"
            );
            (ordinary.to_owned(), detached.to_owned())
        };
        let (result, (ordinary, detached)) = tokio::join!(guest.execute(work), read);
        result.unwrap();
        assert_eq!(
            self.no_output(
                native,
                guest,
                &[PROBE, "check-children", &ordinary, &detached]
            )
            .await,
            ExecEnd::Exited(0)
        );
        detached
    }
}

async fn finish(mut ticket: ExecTicket, mut output: impl FnMut(ExecFrame)) -> ExecEnd {
    loop {
        match ticket.next().await.unwrap().expect("missing Exec terminal") {
            ExecEvent::Output(frame) => output(frame),
            ExecEvent::Terminal(end) => {
                assert_eq!(ticket.next().await.unwrap(), None, "terminal was not final");
                return end;
            }
        }
    }
}

fn unexpected_output(frame: ExecFrame) {
    panic!("unexpected output: {frame:?}");
}

// Validate every byte as it arrives, retaining only each stream's offset.
struct Patterns {
    layout: [(usize, u8); 2],
    seen: [usize; 2],
}

impl Patterns {
    fn new(layout: [(usize, u8); 2]) -> Self {
        Self {
            layout,
            seen: [0; 2],
        }
    }

    fn check(&mut self, frame: ExecFrame) {
        let index = match frame.stream {
            ExecStream::Stdout => 0,
            ExecStream::Stderr => 1,
        };
        let seen = &mut self.seen[index];
        let (size, seed) = self.layout[index];
        assert!(!frame.bytes().is_empty());
        assert!(
            *seen + frame.bytes().len() <= size + PROBE_PREFIX.len(),
            "extra {:?} bytes",
            frame.stream
        );
        for (offset, &actual) in (*seen..).zip(frame.bytes()) {
            let expected = PROBE_PREFIX
                .get(offset)
                .copied()
                .unwrap_or_else(|| patterned_byte(offset - PROBE_PREFIX.len(), seed));
            assert_eq!(actual, expected, "{:?} byte {offset}", frame.stream);
        }
        *seen += frame.bytes().len();
    }

    fn complete(&self) {
        assert_eq!(
            self.seen,
            self.layout.map(|(size, _)| size + PROBE_PREFIX.len())
        );
    }
}
