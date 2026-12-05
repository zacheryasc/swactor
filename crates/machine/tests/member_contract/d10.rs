//! D10: apply the three race families to each real process crash boundary.
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;

use swactor_machine::model::PlacementError;

use super::*;

use super::native_oracle::{Snapshot, snapshot};

pub(super) const ARM: &str = "d10-workspace-arm";
pub(super) const CUT: &str = "d10-workspace-cut";
const RELEASE: &str = "d10-workspace-release";
const PREPARE_ACCEPTED: &str = "prepare-accepted-after";
const PREPARE_SEALED: &str = "prepare-seal-after";
const PREPARE_MOUNTED: &str = "prepare-mounted-after";
const REMOVE_SEALED: &str = "remove-seal-after";
const CLEANUP_ATTEMPTS: usize = 30;
const CLEANUP_RETRY_INTERVAL: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 150_000_000,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Race {
    Admission,
    Setup,
    Exec,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Crash {
    Admission,
    Release,
    Workspace,
}
#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    race: Race,
    crash: Crash,
}

const CASES: [Case; 9] = [
    Case {
        name: "M04-D02",
        race: Race::Admission,
        crash: Crash::Admission,
    },
    Case {
        name: "M04-D03",
        race: Race::Admission,
        crash: Crash::Release,
    },
    Case {
        name: "M04-D07",
        race: Race::Admission,
        crash: Crash::Workspace,
    },
    Case {
        name: "M08-D02",
        race: Race::Setup,
        crash: Crash::Admission,
    },
    Case {
        name: "M08-D03",
        race: Race::Setup,
        crash: Crash::Release,
    },
    Case {
        name: "M08-D07",
        race: Race::Setup,
        crash: Crash::Workspace,
    },
    Case {
        name: "M11-D02",
        race: Race::Exec,
        crash: Crash::Admission,
    },
    Case {
        name: "M11-D03",
        race: Race::Exec,
        crash: Crash::Release,
    },
    Case {
        name: "M11-D07",
        race: Race::Exec,
        crash: Crash::Workspace,
    },
];

impl Case {
    fn key(self, name: &str) -> String {
        format!("d10-{}-{name}", self.name)
    }
    fn put(self, name: &str, value: impl AsRef<[u8]>) {
        mark(&self.key(name), value);
    }
    fn get(self, name: &str) -> String {
        marker(&self.key(name))
    }
    fn id(self, name: &str) -> InstanceId {
        instance(&self.get(name))
    }
    fn row(self, group: &Path, boundary: &str) -> Snapshot {
        snapshot(group, self.name, boundary)
    }

    async fn barrier(
        self,
        service: &Service,
        clock: &EngineHandle,
        witness: InstanceId,
        name: &str,
    ) {
        wait_async(service, clock, witness, &self.key(name)).await;
    }

    async fn create(self, service: &Service, clock: &EngineHandle, name: &str) -> InstanceId {
        create(service, clock, &self.key(name)).await
    }
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    name: &str,
) {
    let (name, side) = name.rsplit_once('-').unwrap();
    let case = *CASES.iter().find(|c| c.name == name).unwrap();
    match side {
        "before" => before(service, clock, pool, case).await,
        "after" => after(service, clock, case).await,
        _ => panic!("unknown D10 side {side}"),
    }
}

async fn before(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId, case: Case) {
    let (epoch, policy) = ready(service).await;
    let cores = if case.race == Race::Admission { 2 } else { 4 };
    let selected: Vec<_> = policy
        .capacity
        .topology
        .cores()
        .iter()
        .filter(|core| core.eligible)
        .take(cores)
        .map(|core| core.identity.clone())
        .collect();
    assert_eq!(selected.len(), cores);
    let offer = Offer::new(
        selected,
        Bytes::new(RAM * cores as i128).unwrap(),
        Bytes::new(IMAGE * cores as i128).unwrap(),
        pool,
    )
    .unwrap();
    let revision = read("d10-offer-revision").parse().unwrap();
    service
        .put_offer(budget(clock), revision, offer)
        .unwrap()
        .receive()
        .await
        .unwrap();
    let sibling = case.create(service, clock, "sibling-token").await;
    status(service, clock, sibling, Phase::Running).await;
    assert_eq!(
        execute(
            service,
            clock,
            sibling,
            &["/bin/sh", "-c", "printf sibling > /work/d10-sentinel"]
        )
        .await
        .2,
        ExecEnd::Exited(0)
    );
    case.put("sibling", hex(&sibling.0));

    let (mut lease, mut target, mut token_name) = (None, None, "target-token");
    if case.race == Race::Exec {
        let id = case.create(service, clock, token_name).await;
        status(service, clock, id, Phase::Running).await;
        let begin = || {
            service
                .exec(
                    budget(clock),
                    id,
                    [
                        "/bin/sh",
                        "-c",
                        "printf x >> /work/exec-count; exec /exec-probe hold",
                    ]
                    .into_iter()
                    .map(OsString::from)
                    .collect(),
                )
                .unwrap()
        };
        let (a, b) = (begin(), begin());
        let (a, b) = tokio::join!(a.receive(), b.receive());
        let mut ticket = match (a, b) {
            (Ok(ticket), Err(ServiceError::Busy)) | (Err(ServiceError::Busy), Ok(ticket)) => ticket,
            _ => panic!("competing Execs must yield one busy response and one lease"),
        };
        let Some(ExecEvent::Output(frame)) = ticket.next().await.unwrap() else {
            panic!("accepted Exec did not run");
        };
        assert_eq!(frame.bytes(), b"in-flight\n");
        println!(
            "D10 {} Exec accepted epoch={} sequence={}; duplicate contender busy",
            case.name,
            ticket.id().owner_epoch,
            ticket.id().sequence
        );
        case.put("target", hex(&id.0));
        target = Some(id);
        lease = Some(ticket);
    }
    case.put("ready", epoch.to_string());
    case.barrier(service, clock, sibling, "fire").await;

    let id = match (case.race, target) {
        (Race::Admission, _) => {
            let request_one = |name| {
                service
                    .create(budget(clock), token(&case.key(name)), request(RAM))
                    .unwrap()
            };
            // Submit both before observing either response; alternate caller order.
            let (left, right) = if case.crash == Crash::Release {
                ("right-token", "left-token")
            } else {
                ("left-token", "right-token")
            };
            let (a, b) = (request_one(left), request_one(right));
            let (a, b) = tokio::join!(a.receive(), b.receive());
            let (winner, won, lost) = match (a, b) {
                (
                    Ok(winner),
                    Err(ServiceError::Store(StoreError::Placement(
                        PlacementError::InsufficientCores,
                    ))),
                ) => (winner, left, right),
                (
                    Err(ServiceError::Store(StoreError::Placement(
                        PlacementError::InsufficientCores,
                    ))),
                    Ok(winner),
                ) => (winner, right, left),
                outcome => panic!("exactly one competing Create must commit: {outcome:?}"),
            };
            assert!(!winner.replay && winner.phase == Phase::Pending);
            token_name = won;
            case.put("loser-token", case.key(lost));
            winner.instance_id
        }
        (Race::Setup, _) => case.create(service, clock, token_name).await,
        (Race::Exec, Some(id)) => id,
        _ => unreachable!(),
    };
    case.put("target-token", case.key(token_name));
    if case.race != Race::Exec {
        case.put("target", hex(&id.0));
    }
    let subject = if case.race == Race::Exec && case.crash != Crash::Release {
        case.create(service, clock, "subject-token").await
    } else {
        id
    };
    case.put("subject", hex(&subject.0));

    if case.race == Race::Setup || case.crash == Crash::Release {
        if case.race != Race::Setup {
            status(service, clock, id, Phase::Running).await;
            case.put("target-running", b"yes");
        }
        case.barrier(service, clock, id, "terminate").await;
        let stopped = service.terminate(budget(clock), id).unwrap();
        drop(lease.take());
        assert_eq!(stopped.receive().await.unwrap(), Phase::ShuttingDown);
        case.put("terminated-intent", b"yes");
    } else if let Some(ticket) = lease.take() {
        case.barrier(service, clock, id, "cancel").await;
        drop(ticket);
        case.put("output-owner-dropped", b"yes");
    }
    // Only the independent systemd controller ends this owner. In particular,
    // no Rust shutdown path may settle outstanding native work before the cut.
    std::future::pending::<()>().await;
}

async fn after(service: &Service, clock: &EngineHandle, case: Case) {
    let sibling = case.id("sibling");
    let target = case.id("target");
    let subject = case.id("subject");
    if case.crash != Crash::Workspace {
        assert!(matches!(
            service
                .create(budget(clock), token(&case.key("fence-probe")), request(RAM))
                .unwrap()
                .receive()
                .await,
            Err(ServiceError::Recovering)
        ));
        case.put("recovering", b"yes");
    }
    let (epoch, _) = ready(service).await;
    case.put("fenced", epoch.to_string());
    let mut accepted = vec![
        (sibling, case.key("sibling-token")),
        (target, case.get("target-token")),
    ];
    if target != subject {
        accepted.push((subject, case.key("subject-token")));
    }
    for (id, accepted) in accepted {
        let replay = service
            .create(budget(clock), token(&accepted), request(RAM))
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(replay.instance_id, id);
        assert!(replay.replay && matches!(replay.phase, Phase::ShuttingDown | Phase::Terminated));
        assert!(matches!(
            service
                .create(budget(clock), token(&accepted), request(RAM * 2))
                .unwrap()
                .receive()
                .await,
            Err(ServiceError::Store(StoreError::TokenConflict))
        ));
    }
    case.barrier(service, clock, sibling, "reconciliation-observed")
        .await;
    cleanup(service, clock, case, "target", target).await;
    if subject != target {
        cleanup(service, clock, case, "subject", subject).await;
    }
    let unrelated = case.create(service, clock, "unrelated-token").await;
    status(service, clock, unrelated, Phase::Running).await;
    assert_eq!(
        execute(service, clock, unrelated, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    case.put("unrelated", hex(&unrelated.0));
    case.barrier(service, clock, unrelated, "unpin").await;
    for (role, id) in [("sibling", sibling), ("unrelated", unrelated)] {
        cleanup(service, clock, case, role, id).await;
    }
    case.put("settled", b"yes");
    case.barrier(service, clock, unrelated, "observed").await;
}

async fn cleanup(service: &Service, clock: &EngineHandle, case: Case, role: &str, id: InstanceId) {
    for attempt in 0..CLEANUP_ATTEMPTS {
        if service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap()
            .stored
            .instance
            .phase
            == Phase::Terminated
        {
            return;
        }
        let point = format!("{role}-cleanup-{attempt}");
        case.barrier(service, clock, id, &point).await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        case.barrier(service, clock, id, &format!("{point}-observed"))
            .await;
    }
    status(service, clock, id, Phase::Terminated).await;
}

pub(super) fn arm(label: &str) {
    assert!(!fixture(ARM).exists() && !fixture(CUT).exists());
    mark(ARM, label);
}

pub(super) fn reached(label: &str) {
    assert_eq!(marker(CUT), label);
    assert!(!fixture(ARM).exists());
}

pub(super) fn release(next: Option<&str>) {
    fs::remove_file(fixture(CUT)).unwrap();
    if let Some(next) = next {
        arm(next);
    }
    fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(fixture(RELEASE))
        .unwrap()
        .write_all(b"1")
        .unwrap();
}

pub(super) fn cut_unit(unit: &str, owner: &OwnedFd, tree: &[OwnedFd]) {
    systemctl(&["kill", "--kill-whom=main", "--signal=KILL", unit]);
    wait(
        || exited(owner).then_some(()),
        "crashed unit main PID exited",
    );
    systemctl(&["stop", unit]);
    wait(
        || tree.iter().all(exited).then_some(()),
        "crashed unit process tree exited",
    );
}

fn visible(root: &str, id: &str) -> PathBuf {
    Path::new(root).join(id).join("data")
}

fn show_cut(case: Case, group: &Path, id: &str, subject: &str, checkpoint: &str) -> Snapshot {
    let state = case.row(group, checkpoint);
    let target = state.row(id);
    if case.race == Race::Admission {
        assert!(state.token(&case.get("loser-token")).is_none());
    }
    if case.race == Race::Exec && case.crash != Crash::Release {
        assert_eq!(target.exec_count.as_deref(), Some(b"x".as_slice()));
    }
    let row = state.row(subject);
    assert!(
        !row.cpus.is_empty() && !row.leaf,
        "old cut owner never released or started a leaf here"
    );
    match checkpoint {
        PREPARE_ACCEPTED => {
            assert_eq!(row.prepare_step, Some(0));
            assert!(!row.image && !row.mount);
        }
        PREPARE_MOUNTED => {
            assert_eq!(row.prepare_step, Some(9));
            assert!(row.image && row.mount);
        }
        PREPARE_SEALED => {
            assert_eq!(row.workspace_state, Some(2));
            assert!(row.image && row.mount);
        }
        REMOVE_SEALED => {
            assert_eq!(row.workspace_state, Some(4));
            assert_eq!(row.remove_step, Some(5));
            assert!(!row.image && !row.mount);
        }
        _ => unreachable!(),
    }
    assert!(row.has_open_operation(if checkpoint == REMOVE_SEALED {
        "teardown"
    } else {
        "setup"
    }));
    let phase = if case.race == Race::Setup || case.crash == Crash::Release {
        "shutting_down"
    } else {
        "pending"
    };
    assert_eq!(row.phase, phase);
    state
}

fn campaign_case(case: Case) {
    println!("D10 {} begin", case.name);
    let revision: i64 = sql()
        .query_one("SELECT offer_revision FROM metadata", [], |row| row.get(0))
        .unwrap();
    mark("d10-offer-revision", revision.to_string());
    if fixture("unit-cgroup").exists() {
        fs::remove_file(fixture("unit-cgroup")).unwrap();
    }
    mark("scenario", case.key("before").as_bytes());
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let old_member = pid(MACHINE);
    let old_member_fd = watch_pid(old_member);
    let old_workspace = pid(OWNER);
    let old_workspace_fd = watch_pid(old_workspace);
    let epoch: i64 = case.get("ready").parse().unwrap();
    let sibling = case.get("sibling");
    let pin = File::open(visible(MOUNTS, &sibling)).unwrap();
    assert_eq!(
        fs::read(visible(MOUNTS, &sibling).join("d10-sentinel")).unwrap(),
        b"sibling"
    );
    let initial = case.row(&group, "race-ready");
    assert_eq!(initial.member_epoch, epoch);
    assert_eq!(initial.workspace_epoch, epoch);
    assert_eq!(initial.row(&sibling).phase, "running");
    let exec_witness = if case.race == Race::Exec {
        let id = case.get("target");
        assert_eq!(
            initial.row(&id).exec_count.as_deref(),
            Some(b"x".as_slice())
        );
        let fd = watch_pid(inner_pid(&group.join(id), 2));
        assert!(!exited(&fd));
        Some(fd)
    } else {
        None
    };
    // This old Prepare has accepted under epoch N but makes no native change
    // until we observe the replacement advancing the workspace epoch to N+1.
    let late_creator = case.race == Race::Setup && case.crash == Crash::Admission;
    let final_cut = match (case.race, case.crash) {
        (Race::Setup, Crash::Admission) => PREPARE_ACCEPTED,
        (_, Crash::Admission) => PREPARE_SEALED,
        (_, Crash::Release) => REMOVE_SEALED,
        (Race::Setup, Crash::Workspace) => PREPARE_ACCEPTED,
        (_, Crash::Workspace) => PREPARE_MOUNTED,
    };
    arm(if case.race == Race::Setup {
        PREPARE_ACCEPTED
    } else {
        final_cut
    });
    case.put("fire", b"yes");
    let id = case.get("target");
    let subject = case.get("subject");

    if case.race == Race::Setup {
        reached(PREPARE_ACCEPTED);
        let pending = case.row(&group, "setup-accepted-before-Terminate");
        let row = pending.row(&id);
        assert_eq!(row.phase, "pending");
        assert_eq!(row.prepare_step, Some(0));
        assert!(!row.cpus.is_empty() && !row.image && !row.leaf && !row.mount);
        case.put("terminate", b"yes");
        case.get("terminated-intent");
        show_cut(case, &group, &id, &subject, PREPARE_ACCEPTED);
        if final_cut != PREPARE_ACCEPTED {
            release(Some(final_cut));
        }
    } else if case.crash == Crash::Release {
        case.get("target-running");
        let live = case.row(&group, "before-Terminate");
        assert_eq!(live.row(&id).phase, "running");
        assert!(live.row(&id).image && live.row(&id).leaf && live.row(&id).mount);
        case.put("terminate", b"yes");
        case.get("terminated-intent");
    }
    reached(final_cut);
    let before = show_cut(case, &group, &id, &subject, final_cut);
    if let Some(witness) = &exec_witness {
        if case.crash == Crash::Release {
            assert!(
                exited(witness),
                "Exec still alive after remove reached its seal"
            );
        } else {
            assert!(!exited(witness));
            case.put("cancel", b"yes");
            case.get("output-owner-dropped");
            wait(
                || exited(witness).then_some(()),
                "old command stopped before process cut",
            );
            let cancelled = show_cut(case, &group, &id, &subject, final_cut);
            assert_eq!(
                cancelled.row(&id).phase,
                "running",
                "dropping Exec must not terminate its instance"
            );
            assert!(cancelled.row(&id).leaf);
        }
    }
    let trees: Vec<_> = [&sibling, &id, &subject]
        .into_iter()
        .flat_map(|id| {
            let leaf = group.join(id);
            if leaf.is_dir() {
                pids(&leaf)
            } else {
                Vec::new()
            }
        })
        .map(watch_pid)
        .collect();
    if case.crash == Crash::Workspace {
        let control_group = systemctl(&["show", "--property=ControlGroup", "--value", OWNER]);
        let owner_group =
            Path::new("/sys/fs/cgroup").join(control_group.trim().strip_prefix('/').unwrap());
        let workers: Vec<_> = pids(&owner_group).into_iter().map(watch_pid).collect();
        cut_unit(OWNER, &old_workspace_fd, &workers);
        assert!(!exited(&old_member_fd));
        let dead_workspace = case.row(&group, "workspace-owner-dead-before-member-stop");
        assert!(!dead_workspace.row(&subject).cpus.is_empty());
        fs::remove_file(fixture(CUT)).unwrap();
    }
    cut_unit(MACHINE, &old_member_fd, &trees);
    assert!(exec_witness.as_ref().is_none_or(exited));
    let dead = case.row(&group, "member-dead");
    assert_eq!(dead.member_epoch, before.member_epoch);
    assert_eq!(dead.row(&subject).cpus, before.row(&subject).cpus);
    assert_eq!(
        (dead.row(&subject).image, dead.row(&subject).mount),
        (before.row(&subject).image, before.row(&subject).mount)
    );
    assert!(!dead.row(&sibling).leaf && dead.row(&sibling).mount);
    assert_eq!(dead.row(&sibling).cpus, initial.row(&sibling).cpus);
    if case.race == Race::Exec && case.crash != Crash::Release {
        assert_eq!(dead.row(&id).exec_count.as_deref(), Some(b"x".as_slice()));
    }

    mark("scenario", case.key("after").as_bytes());
    systemctl(&["start", MACHINE]);
    if case.crash != Crash::Workspace {
        assert_eq!(pid(OWNER), old_workspace);
        case.get("recovering");
        // The workspace epoch commits before its fence can acknowledge; the
        // outstanding old creator/remover lease still owns the cut gate.
        wait(
            || workspace_epoch().filter(|&now| now == epoch + 1),
            "workspace advanced epoch while old receipt owned",
        );
        let blocked = case.row(&group, "new-epoch-fence-still-waits-for-old-worker");
        check_fence_wait(case, epoch, subject.as_str(), &dead, &blocked);
        if late_creator {
            assert!(!blocked.row(&subject).image && !blocked.row(&subject).mount);
            release(Some(PREPARE_SEALED));
            reached(PREPARE_SEALED);
            let completed = show_cut(case, &group, &id, &subject, PREPARE_SEALED);
            check_fence_wait(case, epoch, subject.as_str(), &dead, &completed);
        }
        release(None);
    } else {
        assert_ne!(pid(OWNER), old_workspace);
    }
    assert_eq!(case.get("fenced").parse::<i64>().unwrap(), epoch + 1);
    for id in [&sibling, &id, &subject] {
        wait(
            || {
                let (_, owner, settled, _) = cleanup_attempt(id)?;
                (owner == epoch + 1 && settled).then_some(())
            },
            "replacement reconciliation attempt durably settled",
        );
    }
    let reconciled = case.row(&group, "first-reconciliation-settled");
    reconciled.assert_extends(&before);
    assert_eq!(reconciled.row(&sibling).phase, "shutting_down");
    assert_eq!(reconciled.row(&sibling).cpus, initial.row(&sibling).cpus);
    assert!(!reconciled.row(&sibling).leaf && reconciled.row(&sibling).mount);
    assert!(
        cleanup_attempt(&sibling)
            .unwrap()
            .3
            .unwrap()
            .contains("Busy")
    );
    case.put("reconciliation-observed", b"yes");
    confirm_cleanup(case, &group, "target", &id);
    if subject != id {
        confirm_cleanup(case, &group, "subject", &subject);
    }
    let unrelated = case.get("unrelated");
    let recovered = case.row(&group, "recovered-with-busy-sibling");
    assert_eq!(recovered.workspace_epoch, epoch + 1);
    assert_eq!(recovered.row(&sibling).phase, "shutting_down");
    assert_eq!(recovered.row(&sibling).cpus, initial.row(&sibling).cpus);
    assert!(!recovered.row(&sibling).leaf && recovered.row(&sibling).mount);
    assert_eq!(
        fs::read(visible(MOUNTS, &sibling).join("d10-sentinel")).unwrap(),
        b"sibling"
    );
    assert_eq!(recovered.row(&unrelated).phase, "running");
    assert_eq!(recovered.row(&id).phase, "terminated");
    assert_eq!(recovered.row(&subject).phase, "terminated");
    recovered.assert_extends(&reconciled);
    drop(pin);
    case.put("unpin", b"yes");
    for (role, id) in [("sibling", &sibling), ("unrelated", &unrelated)] {
        confirm_cleanup(case, &group, role, id);
    }
    case.get("settled");
    let last = case.row(&group, "settled-after-explicit-retry");
    last.assert_extends(&recovered);
    for id in [&sibling, &id, &subject, &unrelated] {
        assert_removed(&group, id);
    }
    assert!(last.native_empty());
    if case.race == Race::Admission {
        assert!(last.token(&case.get("loser-token")).is_none());
    }
    case.put("observed", b"yes");
    systemctl(&["stop", MACHINE]);
    println!(
        "D10 PASS {} cut={final_cut} member_epoch={epoch}->{}",
        case.name,
        epoch + 1
    );
}

fn check_fence_wait(case: Case, epoch: i64, subject: &str, dead: &Snapshot, blocked: &Snapshot) {
    assert_eq!(blocked.member_epoch, epoch + 1);
    assert_eq!(blocked.workspace_epoch, epoch + 1);
    assert!(!fixture(&case.key("fenced")).exists());
    assert!(blocked.token(&case.key("fence-probe")).is_none());
    assert_eq!(blocked.row(subject).cpus, dead.row(subject).cpus);
    assert_eq!(blocked.row(subject).phase, dead.row(subject).phase);
    blocked.assert_extends(dead);
}

fn cleanup_attempt(id: &str) -> Option<(i64, i64, bool, Option<String>)> {
    sql()
        .query_row(
            "SELECT n.sequence, n.owner_epoch, n.settled, r.error FROM native_operations n
         LEFT JOIN operation_results r USING(instance_id, sequence)
         WHERE n.instance_id=?1 AND n.kind='teardown' ORDER BY n.sequence DESC LIMIT 1",
            [instance(id).0.as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .ok()
}

fn confirm_cleanup(case: Case, group: &Path, role: &str, id: &str) {
    if ledger(id).0 == "terminated" {
        assert_removed(group, id);
        return;
    }
    for attempt in 0..CLEANUP_ATTEMPTS {
        let previous = cleanup_attempt(id).map_or(0, |(sequence, _, _, _)| sequence);
        let point = format!("{role}-cleanup-{attempt}");
        case.put(&point, b"yes");
        let (_, _, _, error) = wait(
            || {
                cleanup_attempt(id)
                    .filter(|(sequence, _, settled, _)| *sequence > previous && *settled)
            },
            "explicit cleanup attempt settled durably",
        );
        let observation = case.row(group, &point);
        let row = observation.row(id);
        if row.phase == "terminated" {
            assert!(error.is_none());
            assert_removed(group, id);
            case.put(&format!("{point}-observed"), b"yes");
            return;
        }
        assert_eq!(row.phase, "shutting_down");
        assert!(!row.cpus.is_empty());
        assert!(
            error.as_deref().is_some_and(|error| error.contains("Busy")),
            "{point}: {error:?}"
        );
        println!("D10 {point} held after {error:?}; waiting for native references to close");
        assert_eq!(poll(&mut [], Some(&CLEANUP_RETRY_INTERVAL)).unwrap(), 0);
        case.put(&format!("{point}-observed"), b"yes");
    }
    panic!("{role} did not settle after {CLEANUP_ATTEMPTS} explicit requests");
}

pub(super) fn workspace_epoch() -> Option<i64> {
    let db = Connection::open_with_flags(
        Path::new(WORKSPACE).join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .ok()?;
    db.query_one("SELECT owner_epoch FROM binding", [], |row| row.get(0))
        .ok()
}

pub(super) fn reset_gate() {
    for name in [ARM, CUT, RELEASE, ".d10-workspace-cut.tmp"] {
        match fs::remove_file(fixture(name)) {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => panic!("cannot reset workspace gate {name}: {error}"),
        }
    }
}

pub(super) fn install_gate() {
    let dropin = Path::new("/run/systemd/system").join(format!("{OWNER}.d"));
    fs::create_dir_all(&dropin).unwrap();
    fs::write(dropin.join("d10.conf"), concat!(
        "[Service]\nExecStart=\n",
        "ExecStart=/bin/workspace-crash-owner --ignored --exact linux::workspace::crash_fixture::systemd_d10_owner --nocapture --test-threads=1\n",
        "Environment=SWACTOR_SYSTEMD_D10=1 SWACTOR_SYSTEMD_FIXTURE=/state/fixture\nRestart=no\n",
    )).unwrap();
    checked(
        "/bin/busybox",
        &["mkfifo", "-m", "600", fixture(RELEASE).to_str().unwrap()],
    );
    systemctl(&["daemon-reload"]);
}

pub(super) fn controller() {
    install_gate();
    for case in CASES {
        campaign_case(case);
    }
    systemctl(&["stop", OWNER]);
    fs::remove_file(fixture(RELEASE)).unwrap();
    println!("SWACTOR_D10_OK");
}
