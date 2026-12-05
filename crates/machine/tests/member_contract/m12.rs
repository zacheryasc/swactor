use std::io::Write as _;

use swactor_machine::{
    protocol::init,
    service::{ExecId, ReadyObservation, SetupReport},
    store::{OwnedResources, ResourceId, SetupIntent},
};

use super::*;

const DISPATCH: (&str, &str, &str, &str) = (
    "m08f-dispatch-arm",
    "before-worker",
    "m08f-dispatch-cut",
    "m08f-dispatch-release",
);
const READY: (&str, &str, &str, &str) = (
    "m08e-ready-arm",
    "ready-after",
    "m08e-ready-cut",
    "m08e-ready-release",
);
const REMOVE: &str = "remove-tombstone-after";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Start {
    /// Dispatcher paused before it spawns the setup worker.
    Dispatch,
    /// Workspace journal accepted the Prepare; no image yet.
    Accepted,
    /// Workspace mounted, before the member creates its cgroup leaf.
    Mounted,
    /// Trusted init reached Ready but the member has not persisted it.
    BeforeReady,
    /// Live instance; an Exec may own the leaf.
    Normal,
    /// The real launcher exits 1 after the sealed Prepare.
    FailedLauncher,
}

impl Start {
    fn prepare_gate(self) -> Option<&'static str> {
        match self {
            Self::Accepted => Some("prepare-accepted-after"),
            Self::Mounted => Some("prepare-mounted-after"),
            _ => None,
        }
    }

    fn fails(self) -> bool {
        self == Self::FailedLauncher
    }
    fn launches(self) -> usize {
        usize::from(matches!(
            self,
            Self::BeforeReady | Self::Normal | Self::FailedLauncher
        ))
    }
}

/// `(name, start, phase at cut, settled setup outcome)`. Only legal phase/setup
/// combinations are listed: Pending requires an outstanding setup, Running a
/// settled ready setup, and Terminated a settled setup plus release.
#[derive(Clone, Copy)]
struct Cut {
    name: &'static str,
    start: Start,
    phase: Phase,
    setup: Option<&'static str>,
}

use Start::{Accepted, BeforeReady, Dispatch, FailedLauncher, Mounted, Normal};
const CUTS: &[Cut] = &[
    Cut {
        name: "pending-undispatched",
        start: Dispatch,
        phase: Phase::Pending,
        setup: None,
    },
    Cut {
        name: "pending-accepted",
        start: Accepted,
        phase: Phase::Pending,
        setup: None,
    },
    Cut {
        name: "pending-partial",
        start: Mounted,
        phase: Phase::Pending,
        setup: None,
    },
    Cut {
        name: "pending-trusted-ready",
        start: BeforeReady,
        phase: Phase::Pending,
        setup: None,
    },
    Cut {
        name: "running-active-exec",
        start: Normal,
        phase: Phase::Running,
        setup: Some("ready"),
    },
    Cut {
        name: "stopping-undispatched",
        start: Dispatch,
        phase: Phase::ShuttingDown,
        setup: None,
    },
    Cut {
        name: "stopping-accepted",
        start: Accepted,
        phase: Phase::ShuttingDown,
        setup: None,
    },
    Cut {
        name: "stopping-partial",
        start: Mounted,
        phase: Phase::ShuttingDown,
        setup: None,
    },
    Cut {
        name: "stopping-cancelled-held",
        start: Mounted,
        phase: Phase::ShuttingDown,
        setup: Some("cancelled"),
    },
    Cut {
        name: "stopping-trusted-ready",
        start: BeforeReady,
        phase: Phase::ShuttingDown,
        setup: None,
    },
    Cut {
        name: "stopping-cancelled-absent",
        start: Dispatch,
        phase: Phase::ShuttingDown,
        setup: Some("cancelled"),
    },
    Cut {
        name: "stopping-failed-prepared",
        start: FailedLauncher,
        phase: Phase::ShuttingDown,
        setup: Some("failed"),
    },
    Cut {
        name: "stopping-ready",
        start: Normal,
        phase: Phase::ShuttingDown,
        setup: Some("ready"),
    },
    Cut {
        name: "terminal-cancelled",
        start: Dispatch,
        phase: Phase::Terminated,
        setup: Some("cancelled"),
    },
    Cut {
        name: "terminal-failed",
        start: FailedLauncher,
        phase: Phase::Terminated,
        setup: Some("failed"),
    },
    Cut {
        name: "terminal-ready",
        start: Normal,
        phase: Phase::Terminated,
        setup: Some("ready"),
    },
];

impl Cut {
    fn key(self, marker: &str) -> String {
        format!("m12-{}-{marker}", self.name)
    }
    fn mark(self, marker: &str, value: impl AsRef<[u8]>) {
        mark(&self.key(marker), value);
    }
    fn read_marker(self, marker: &str) -> String {
        let name = self.key(marker);
        crate::marker(&name)
    }
    fn hold(self) -> bool {
        self.phase == Phase::Running
    }
    fn stop_order(self) -> bool {
        matches!(self.phase, Phase::ShuttingDown | Phase::Terminated) && !self.start.fails()
    }
    /// The member committed a teardown intent before the cut.
    fn teardown_outstanding(self) -> bool {
        self.phase == Phase::ShuttingDown && self.setup.is_some()
    }
    fn workspace_cut(self) -> Option<&'static str> {
        if self.teardown_outstanding() {
            Some(REMOVE)
        } else {
            self.start.prepare_gate()
        }
    }
    /// A live, verified init and populated leaf survive to the cut.
    fn live_init(self) -> bool {
        self.start == BeforeReady || (self.start == Normal && self.phase == Phase::Running)
    }
    fn prepare_step(self) -> Option<u8> {
        // Prepare gates stay closed until released, so an accepted or mounted
        // Prepare is at its checkpoint. A cancelled setup that retains its
        // prepared backing was released before the cut and reached the seal.
        match self.start {
            Dispatch => None,
            Accepted => Some(0),
            Mounted if self.teardown_outstanding() => Some(11),
            Mounted => Some(9),
            _ => Some(11),
        }
    }
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recover: bool,
) {
    let name = read("m12-case");
    let cut = *CUTS.iter().find(|cut| cut.name == name).unwrap();
    if recover && cut.workspace_cut().is_some() {
        // The replacement must refuse new work until the old owner releases
        // the gate, while terminal replay stays available.
        let denied = service
            .create(budget(clock), token(&cut.key("pre-fence")), request(RAM))
            .unwrap()
            .receive()
            .await;
        assert!(
            matches!(denied, Err(ServiceError::Recovering)),
            "{}: {denied:?}",
            cut.name
        );
        cut.mark("awaiting-fence", b"yes");
    }
    let (_, policy) = ready(service).await;
    if recover {
        recovered(service, clock, cut).await;
        return;
    }
    if cut.name == CUTS[0].name {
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
        let offer = Offer::new(
            cores,
            Bytes::new(2 * RAM).unwrap(),
            Bytes::new(2 * IMAGE).unwrap(),
            pool,
        )
        .unwrap();
        service
            .put_offer(budget(clock), 0, offer)
            .unwrap()
            .receive()
            .await
            .unwrap();
    }
    cut.mark("start-ready", b"yes");
    let deadline = Instant::now() + LIMIT;
    while !fixture(&cut.key("create")).is_file() {
        assert!(Instant::now() < deadline, "M12 create barrier");
        tick(clock).await;
    }
    let id = create(service, clock, &cut.key("target-token")).await;
    cut.mark("instance", hex(&id.0));
    let lease = if cut.start == Normal {
        status(service, clock, id, Phase::Running).await;
        if cut.hold() {
            let mut ticket = start(service, clock, id, &[PROBE, "hold"]).await;
            let Some(ExecEvent::Output(frame)) = ticket.next().await.unwrap() else {
                panic!("missing active Exec")
            };
            assert_eq!(frame.bytes(), b"in-flight\n");
            cut.mark("exec-seq", ticket.id().sequence.to_string());
            Some(ticket)
        } else {
            None
        }
    } else {
        None
    };
    if cut.stop_order() {
        wait_async(service, clock, id, &cut.key("terminate")).await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        cut.mark("stop-ack", b"yes");
    }
    if cut.start == Dispatch && cut.setup.is_some() {
        // A cancelled or terminal setup only settles once the dispatcher runs;
        // a ShuttingDown teardown is not planned before that. An undispatched
        // setup must stay outstanding for its own crash cut.
        cut.mark("release-dispatch", b"yes");
    }
    if cut.phase == Phase::Terminated {
        status(service, clock, id, Phase::Terminated).await;
        cut.mark("terminal", b"yes");
    }
    let _lease = lease;
    std::future::pending::<()>().await;
}

fn optional_resource(text: &str) -> Option<ResourceId> {
    (text != "-").then(|| ResourceId(instance(text).0))
}

async fn recovered(service: &Service, clock: &EngineHandle, cut: Cut) {
    let id = instance(&read(&cut.key("instance")));
    let phase = if cut.hold() {
        Phase::ShuttingDown
    } else {
        Phase::Terminated
    };
    let deadline = Instant::now() + LIMIT;
    let held = loop {
        let value = status(service, clock, id, phase).await;
        if !cut.hold()
            || value
                .stored
                .cleanup_error
                .as_deref()
                .is_some_and(|error| error.contains("Busy"))
        {
            break value;
        }
        assert!(
            Instant::now() < deadline,
            "M12 pinned workspace never reported its hold"
        );
        tick(clock).await;
    };
    let replay_checked = |phase| async move {
        let reply = service
            .create(budget(clock), token(&cut.key("target-token")), request(RAM))
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(
            (reply.instance_id, reply.phase, reply.replay),
            (id, phase, true)
        );
        assert!(matches!(
            service
                .exec(budget(clock), id, vec![PROBE.into(), "127".into()])
                .unwrap()
                .receive()
                .await,
            Err(ServiceError::NotRunning)
        ));
    };
    replay_checked(phase).await;
    cut.mark("recovered", b"yes");
    wait_async(service, clock, id, &cut.key("deliver")).await;
    let source = read(&cut.key("old-source"));
    let mut fields = source.split_whitespace();
    let old_epoch = fields.next().unwrap().parse().unwrap();
    let resources = OwnedResources {
        cgroup: optional_resource(fields.next().unwrap()),
        workspace: optional_resource(fields.next().unwrap()),
    };
    assert!(fields.next().is_none());
    let instance = &held.stored.instance;
    let report = if cut.live_init() {
        SetupReport::Ready(ReadyObservation {
            enforced: instance.allocation.clone(),
            rootfs_generation: instance.rootfs_generation,
            pid_limit: instance.pid_limit,
            init_instance: id,
            init_version: init::VERSION,
            limits_verified: true,
            workspace_funded: true,
        })
    } else if cut.start.fails() {
        SetupReport::Failed("fixture delayed old failure".into())
    } else {
        SetupReport::Cancelled
    };
    service
        .fixture_deliver_setup(
            SetupIntent {
                instance_id: id,
                owner_epoch: old_epoch,
                sequence: 1,
            },
            report,
            resources,
        )
        .await
        .unwrap();
    if cut.hold() {
        let sequence = read(&cut.key("exec-seq")).parse().unwrap();
        service
            .fixture_deliver_exec(
                ExecId {
                    instance_id: id,
                    owner_epoch: old_epoch,
                    sequence,
                },
                ExecEnd::Exited(0),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        status(service, clock, id, phase).await,
        held,
        "old callbacks changed durable state"
    );
    replay_checked(phase).await;
    cut.mark("delivered", b"yes");
    wait_async(service, clock, id, &cut.key("admit-next")).await;
    let next = create(service, clock, &cut.key("unrelated-token")).await;
    status(service, clock, next, Phase::Running).await;
    assert_eq!(
        execute(service, clock, next, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    cut.mark("next-ran", hex(&next.0));
    wait_async(service, clock, id, &cut.key("finish")).await;
    if cut.hold() {
        terminate(service, clock, id).await;
    }
    terminate(service, clock, next).await;
    replay_checked(Phase::Terminated).await;
    cut.mark("finished", b"yes");
    wait_async(service, clock, id, &cut.key("observed")).await;
}

fn reset_gates() {
    for (arm, _, cut, release) in [DISPATCH, READY] {
        for name in [arm, cut, release] {
            match fs::remove_file(fixture(name)) {
                Ok(()) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => panic!("cannot reset {name}: {error}"),
            }
        }
        checked(
            "/bin/busybox",
            &["mkfifo", "-m", "666", fixture(release).to_str().unwrap()],
        );
    }
    // The D10 release FIFO is created once by install_gate(); only stale
    // arm/cut markers are cleared between cases.
    for name in [d10::ARM, d10::CUT] {
        match fs::remove_file(fixture(name)) {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => panic!("cannot reset {name}: {error}"),
        }
    }
}

fn member_epoch() -> Option<i64> {
    sql()
        .query_one(
            "SELECT owner_epoch FROM metadata WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .ok()
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m12\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    let mut launches = 0;
    for &cut in CUTS {
        campaign(cut, &mut launches);
    }
    systemctl(&["stop", OWNER]);
    d10::reset_gate();
    println!("SWACTOR_M12_OK");
}

fn campaign(cut: Cut, launches: &mut usize) {
    reset_gates();
    let mut dispatcher = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture(DISPATCH.3))
        .unwrap();
    let _ready_writer = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture(READY.3))
        .unwrap();
    mark("scenario", b"m12-cut");
    mark("m12-case", cut.name);
    if fixture("unit-cgroup").exists() {
        fs::remove_file(fixture("unit-cgroup")).unwrap();
    }
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace = pid(OWNER);
    let group = PathBuf::from(marker("unit-cgroup"));
    cut.read_marker("start-ready");
    match cut.start {
        Dispatch => mark(DISPATCH.0, DISPATCH.1),
        BeforeReady => mark(READY.0, READY.1),
        FailedLauncher => mark("m12-fail-launch", b"yes"),
        _ => (),
    }
    if let Some(gate) = cut.start.prepare_gate().or(cut.workspace_cut()) {
        d10::arm(gate);
    }
    cut.mark("create", b"yes");
    let id = cut.read_marker("instance");
    match cut.start {
        Dispatch => {
            marker(DISPATCH.2);
        }
        BeforeReady => {
            marker(READY.2);
        }
        Accepted | Mounted => d10::reached(cut.start.prepare_gate().unwrap()),
        _ => (),
    }
    if cut.stop_order() {
        cut.mark("terminate", b"yes");
        cut.read_marker("stop-ack");
    }
    if cut.start == Dispatch && cut.setup.is_some() {
        cut.read_marker("release-dispatch");
        dispatcher.write_all(b"1").unwrap();
    }
    if cut.teardown_outstanding() {
        if cut.start.prepare_gate().is_some() {
            // Let the gated Prepare finish so the cancelled setup commits its
            // prepared identities, then hold the resulting Remove.
            d10::release(Some(REMOVE));
        }
        d10::reached(REMOVE);
    }
    if cut.hold() {
        cut.read_marker("exec-seq");
    }
    if cut.phase == Phase::Terminated {
        cut.read_marker("terminal");
    }
    *launches += cut.start.launches();
    let before = snapshot(cut, &group, "live-before-kill", *launches);
    let old = before.row(&id);
    assert_eq!(
        old.phase,
        match cut.phase {
            Phase::Pending => "pending",
            Phase::Running => "running",
            Phase::ShuttingDown => "shutting_down",
            Phase::Terminated => "terminated",
        }
    );
    old.assert_operation("setup", before.member_epoch, cut.setup);
    if cut.teardown_outstanding() {
        old.assert_operation("teardown", before.member_epoch, None);
    }
    assert_eq!(
        old.leaf,
        cut.live_init(),
        "{}: cgroup leaf presence",
        cut.name
    );
    assert_eq!(
        old.prepare_step,
        cut.prepare_step(),
        "{}: prepare checkpoint",
        cut.name
    );
    let leaf_path = group.join(&id);
    if cut.live_init() {
        let init = inner_pid(&leaf_path, 1);
        let exe = fs::metadata(format!("/proc/{}/exe", init.as_raw_pid())).unwrap();
        let trusted = fs::metadata("/usr/bin/swactor-machine-init").unwrap();
        assert_eq!((exe.dev(), exe.ino()), (trusted.dev(), trusted.ino()));
    }
    let tree: Vec<_> = if old.leaf {
        pids(&leaf_path).into_iter().map(watch_pid).collect()
    } else {
        Vec::new()
    };
    let pin = cut
        .hold()
        .then(|| File::open(Path::new(MOUNTS).join(&id).join("data")).unwrap());
    let leaf_id = old.leaf.then(|| {
        let metadata = fs::metadata(&leaf_path).unwrap();
        [metadata.dev().to_be_bytes(), metadata.ino().to_be_bytes()]
            .concat()
            .try_into()
            .unwrap()
    });
    type StoredResources = (Option<[u8; 16]>, Option<[u8; 16]>);
    let stored: Option<StoredResources> = sql().query_row(
        "SELECT cgroup, workspace FROM operation_results WHERE instance_id = ?1 AND sequence = 1",
        [instance(&id).0.as_slice()], |row| Ok((row.get(0)?, row.get(1)?)),
    ).ok();
    let (leaf, workspace_id) = stored.unwrap_or((leaf_id, old.workspace_uuid()));
    let text = |id: Option<[u8; 16]>| id.map_or_else(|| "-".into(), |id| hex(&id));
    cut.mark(
        "old-source",
        format!(
            "{} {} {}",
            before.member_epoch,
            text(leaf),
            text(workspace_id)
        ),
    );

    d10::cut_unit(MACHINE, &member, &tree);
    for gate in [DISPATCH, READY] {
        if fixture(gate.2).exists() {
            fs::remove_file(fixture(gate.2)).unwrap();
        }
    }
    let dead = snapshot(cut, &group, "member-dead", *launches);
    let stopped = dead.row(&id);
    dead.assert_extends(&before);
    assert_eq!(
        (dead.member_epoch, dead.workspace_epoch, dead.state_revision),
        (
            before.member_epoch,
            before.workspace_epoch,
            before.state_revision
        ),
    );
    stopped.assert_operation("setup", before.member_epoch, cut.setup);
    stopped.assert_same_journal_identity(old);
    assert_eq!(
        (&stopped.cpus, &stopped.phase, stopped.mount),
        (&old.cpus, &old.phase, old.mount)
    );
    assert!(
        !stopped.leaf,
        "{}: the unit stop must remove its leaf",
        cut.name
    );

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"m12-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    assert_eq!(pid(OWNER), workspace);
    let epoch = before.member_epoch + 1;
    if cut.workspace_cut().is_some() {
        cut.read_marker("awaiting-fence");
        wait(
            || {
                (member_epoch() == Some(epoch) && d10::workspace_epoch() == Some(epoch))
                    .then_some(())
            },
            "replacement epochs committed while the old creator still owned the gate",
        );
        let blocked = snapshot(cut, &group, "fence-waiting-for-old-work", *launches);
        assert_eq!(
            (blocked.member_epoch, blocked.workspace_epoch),
            (epoch, epoch)
        );
        // Reconciliation is part of the fence acknowledgment, so the ledger
        // still shows the pre-death phase and revision while the fence waits.
        blocked.assert_extends(&dead);
        let row = blocked.row(&id);
        assert_eq!((&row.phase, &row.cpus), (&stopped.phase, &stopped.cpus));
        assert_eq!(blocked.state_revision, dead.state_revision);
        assert!(!fixture(&cut.key("recovered")).exists());
        assert!(blocked.token(&cut.key("pre-fence")).is_none());
        d10::release(None);
    }
    cut.read_marker("recovered");
    let recovered = snapshot(cut, &group, "fenced-before-callbacks", *launches);
    recovered.assert_extends(&dead);
    assert_eq!(
        (
            recovered.member_epoch,
            recovered.workspace_epoch,
            recovered.len()
        ),
        (epoch, epoch, dead.len())
    );
    let row = recovered.row(&id);
    row.assert_operation(
        "setup",
        before.member_epoch,
        cut.setup.or(Some("cancelled")),
    );
    if cut.hold() {
        assert_eq!(
            (row.phase.as_str(), &row.cpus),
            ("shutting_down", &old.cpus)
        );
        assert!(
            row.mount && !row.leaf,
            "{}: pinned workspace must survive",
            cut.name
        );
        row.assert_operation("teardown", epoch, Some("failed"));
    } else if cut.phase == Phase::Terminated {
        assert_eq!(recovered.state_revision, dead.state_revision);
        row.assert_operation("teardown", before.member_epoch, Some("removed"));
        assert!(recovered.native_empty());
    } else {
        assert_eq!(row.phase, "terminated");
        row.assert_operation("teardown", epoch, Some("removed"));
        assert!(recovered.native_empty());
    }
    cut.mark("deliver", b"yes");
    cut.read_marker("delivered");
    let callback = snapshot(cut, &group, "old-callbacks-processed", *launches);
    assert_eq!(
        callback.state_revision, recovered.state_revision,
        "{}: stale callbacks changed the ledger",
        cut.name
    );
    callback.row(&id).assert_same_journal_identity(row);
    assert_eq!(
        (&callback.row(&id).phase, &callback.row(&id).cpus),
        (&row.phase, &row.cpus)
    );
    cut.mark("admit-next", b"yes");
    let next = cut.read_marker("next-ran");
    *launches += 1;
    let sibling = snapshot(cut, &group, "unrelated-executed", *launches);
    assert_eq!(
        sibling.row(&next).exec_count.as_deref(),
        Some(b"x".as_slice())
    );
    assert_eq!(
        (&sibling.row(&id).phase, &sibling.row(&id).cpus),
        (&row.phase, &row.cpus)
    );
    drop(pin);
    cut.mark("finish", b"yes");
    cut.read_marker("finished");
    let final_ = snapshot(cut, &group, "all-reclaimed", *launches);
    final_.assert_extends(&sibling);
    assert!(
        final_.rows_all_terminated() && final_.native_empty(),
        "{}: native inventory",
        cut.name
    );
    assert_eq!(final_.len(), before.len() + 1);
    cut.mark("observed", b"yes");
    systemctl(&["stop", MACHINE]);
    println!(
        "M12 PASS case={} epoch={}->{epoch}",
        cut.name, before.member_epoch
    );
}

fn snapshot(cut: Cut, group: &Path, barrier: &str, launches: usize) -> native_oracle::Snapshot {
    native_oracle::m12_snapshot(group, cut.name, barrier, launches)
}
