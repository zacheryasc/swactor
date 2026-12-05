use std::io::Write as _;

use super::*;

const DISPATCH_ARM: &str = "m08f-dispatch-arm";
const DISPATCH_CUT: &str = "m08f-dispatch-cut";
const DISPATCH_RELEASE: &str = "m08f-dispatch-release";
const LAUNCH_FAIL_ARM: &str = "m07-fail-launch";
const PREPARED: &str = "prepare-seal-after";
const REMOVE: &str = "remove-tombstone-after";
const STARTUP_WATCH: Duration = Duration::from_secs(42);

#[derive(Clone, Copy)]
enum Fault {
    LauncherMissing,
    PoolReplaced,
    RamCeiling,
    EffectiveCpus,
    Handoff,
    LeafDenied,
    LauncherExit,
    InitTimeout,
}

impl Fault {
    const ALL: [Self; 8] = [
        Self::LauncherMissing,
        Self::PoolReplaced,
        Self::RamCeiling,
        Self::EffectiveCpus,
        Self::Handoff,
        Self::LeafDenied,
        Self::LauncherExit,
        Self::InitTimeout,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::LauncherMissing => "launcher-missing",
            Self::PoolReplaced => "pool-replaced",
            Self::RamCeiling => "ram-ceiling",
            Self::EffectiveCpus => "effective-cpus",
            Self::Handoff => "workspace-handoff",
            Self::LeafDenied => "leaf-denied",
            Self::LauncherExit => "launcher-exit",
            Self::InitTimeout => "init-timeout",
        }
    }

    fn diagnostic(self) -> &'static str {
        match self {
            Self::LauncherMissing => "launch: launcher at /state/launcher:",
            Self::PoolReplaced => "workspace: Prepare did not complete: OwnershipMismatch",
            Self::RamCeiling => "cgroup: admitted RAM exceeds the current enforceable ceiling",
            Self::EffectiveCpus => "is no longer eligible",
            Self::Handoff => "workspace: Permission denied",
            Self::LeafDenied => "cgroup: create instance leaf ",
            Self::LauncherExit => "launch: launcher ended before init Ready: Exited",
            Self::InitTimeout => "launch: startup budget elapsed before init Ready",
        }
    }

    fn prepare_step(self) -> Option<u8> {
        match self {
            Self::LauncherMissing => None,
            Self::PoolReplaced => Some(0),
            _ => Some(11),
        }
    }

    fn key(self, barrier: &str) -> String {
        format!("m07-{}-{barrier}", self.label())
    }
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let (_, policy) = ready(service).await;
    let core = policy
        .capacity
        .topology
        .cores()
        .iter()
        .find(|core| core.eligible)
        .expect("one eligible core")
        .identity
        .clone();
    let offer = Offer::new(
        vec![core],
        Bytes::new(RAM).unwrap(),
        Bytes::new(IMAGE).unwrap(),
        pool,
    )
    .unwrap();
    service
        .put_offer(budget(clock), 0, offer)
        .unwrap()
        .receive()
        .await
        .unwrap();
    mark("m07-ready", b"yes");
    for fault in Fault::ALL {
        let deadline = Instant::now() + LIMIT;
        while !fixture(&fault.key("create")).is_file() {
            assert!(
                Instant::now() < deadline,
                "M07 {} create barrier",
                fault.label()
            );
            tick(clock).await;
        }
        let id = create(service, clock, fault.label()).await;
        let initial = service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap()
            .stored;
        assert_eq!(initial.instance.phase, Phase::Pending);
        mark(&fault.key("instance"), hex(&id.0));
        let deadline = Instant::now() + STARTUP_WATCH;
        loop {
            let status = service
                .describe(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap()
                .stored;
            assert_eq!(status.instance.allocation, initial.instance.allocation);
            match status.instance.phase {
                Phase::Pending | Phase::ShuttingDown => {}
                Phase::Running => panic!("{} reached Running", fault.label()),
                Phase::Terminated => {
                    let error = status.startup_error.expect("failed setup diagnosis");
                    assert!(
                        error.contains(fault.diagnostic()),
                        "{}: {error}",
                        fault.label()
                    );
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "{} did not finish teardown",
                fault.label()
            );
            tick(clock).await;
        }
        let replay = service
            .create(budget(clock), token(fault.label()), request(RAM))
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(
            (replay.instance_id, replay.phase, replay.replay),
            (id, Phase::Terminated, true)
        );
        assert!(matches!(
            service
                .exec(budget(clock), id, vec![PROBE.into(), "127".into()])
                .unwrap()
                .receive()
                .await,
            Err(ServiceError::NotRunning)
        ));
        mark(&fault.key("done"), b"yes");
        wait_async(service, clock, id, &fault.key("observed")).await;
    }
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m07\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    mark("scenario", b"m07");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    marker("m07-ready");
    checked(
        "/bin/busybox",
        &[
            "mkfifo",
            "-m",
            "666",
            fixture(DISPATCH_RELEASE).to_str().unwrap(),
        ],
    );
    let mut dispatch = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture(DISPATCH_RELEASE))
        .unwrap();
    let mut launches = 0;
    for fault in Fault::ALL {
        campaign(fault, &group, &mut dispatch, &mut launches);
        assert!(!exited(&workspace));
        assert_eq!(pid(OWNER), workspace_pid);
    }
    systemctl(&["stop", MACHINE, OWNER]);
    d10::reset_gate();
    println!("SWACTOR_M07_OK");
}

fn campaign(fault: Fault, group: &Path, dispatch: &mut File, launches: &mut usize) {
    let label = fault.label();
    let snapshot = |barrier, count| native_oracle::m07_snapshot(group, label, barrier, count);
    mark(DISPATCH_ARM, b"before-worker\n");
    mark(&fault.key("create"), b"yes");
    let id = marker(&fault.key("instance"));
    marker(DISPATCH_CUT);
    fs::remove_file(fixture(DISPATCH_CUT)).unwrap();
    let before = snapshot("committed-before-dispatch", *launches);
    let admitted = before.row(&id);
    assert_eq!(admitted.phase, "pending");
    admitted.assert_operation("setup", before.member_epoch, None);
    admitted.assert_no_operation("teardown");
    assert_eq!(admitted.cpus.len(), 1);
    assert!(before.native_empty());
    assert_eq!(admitted.workspace_state, None);

    let saved_launcher = fixture("m07-saved-launcher");
    let pool = Path::new(POOL);
    let pool_id = fs::metadata(pool).unwrap();
    let replacement = Path::new("/state/m07-pool");
    let mount_parent = Path::new(MOUNTS);
    let original_mode = |path: &Path| fs::metadata(path).unwrap().permissions();
    let ram = group.join("memory.max");
    let cpus = group.join("cpuset.cpus");
    let (mut control, mut permissions) = (None, None);
    let oom = || {
        fs::read_to_string(group.join("memory.events"))
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("oom ") || line.starts_with("oom_kill "))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let mut before_oom = None;
    match fault {
        Fault::LauncherMissing => fs::rename(LAUNCHER, &saved_launcher).unwrap(),
        Fault::PoolReplaced => {
            fs::create_dir(replacement).unwrap();
            fs::write(replacement.join("sentinel"), b"untouched").unwrap();
            checked(
                "/bin/busybox",
                &["mount", "-o", "bind", replacement.to_str().unwrap(), POOL],
            );
            let changed = fs::metadata(pool).unwrap();
            assert_ne!(
                (changed.dev(), changed.ino()),
                (pool_id.dev(), pool_id.ino())
            );
            println!(
                "M07 pool changed after admission: registered ({}, {}), replacement ({}, {})",
                pool_id.dev(),
                pool_id.ino(),
                changed.dev(),
                changed.ino()
            );
        }
        Fault::RamCeiling => {
            let saved = fs::read_to_string(&ram).unwrap();
            let limit = RAM - 1024 * 1024;
            let current: i128 = fs::read_to_string(group.join("memory.current"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert!(
                current < limit / 2,
                "no safe headroom for the member at {limit}: {current}"
            );
            before_oom = Some(oom());
            fs::write(&ram, limit.to_string()).unwrap();
            assert_eq!(fs::read_to_string(&ram).unwrap().trim(), limit.to_string());
            println!(
                "M07 RAM ceiling changed after admission: {} -> {limit} bytes (admitted {RAM}, usage {current})",
                saved.trim()
            );
            control = Some((&ram, saved));
        }
        Fault::EffectiveCpus => {
            let saved = fs::read_to_string(&cpus).unwrap();
            let effective = group.join("cpuset.cpus.effective");
            let original = fs::read_to_string(&effective).unwrap();
            assert_eq!(original.trim(), "0-7", "fixture must have a spare core");
            let other = if admitted.cpus[0] == 0 { "1" } else { "0" };
            fs::write(&cpus, other).unwrap();
            assert_eq!(fs::read_to_string(effective).unwrap().trim(), other);
            println!(
                "M07 effective CPUs changed after admission: {} -> {other}; held {:?}",
                original.trim(),
                admitted.cpus
            );
            control = Some((&cpus, saved));
        }
        Fault::LeafDenied => {
            permissions = Some((group, original_mode(group)));
            fs::set_permissions(group, Permissions::from_mode(0o555)).unwrap();
        }
        Fault::LauncherExit => mark(LAUNCH_FAIL_ARM, b"yes"),
        Fault::Handoff | Fault::InitTimeout => {}
    }

    d10::arm(if matches!(fault, Fault::Handoff) {
        PREPARED
    } else {
        REMOVE
    });
    dispatch.write_all(b"1").unwrap();
    if matches!(fault, Fault::Handoff) {
        d10::reached(PREPARED);
        let prepared = snapshot("sealed-workspace-before-member-handoff", *launches);
        assert_eq!(prepared.state_revision, before.state_revision);
        let row = prepared.row(&id);
        assert_eq!(
            (row.phase.as_str(), row.workspace_state, row.prepare_step),
            ("pending", Some(2), Some(11))
        );
        assert!(row.mount && row.image && row.loop_attached && !row.leaf);
        permissions = Some((mount_parent, original_mode(mount_parent)));
        fs::set_permissions(mount_parent, Permissions::from_mode(0o700)).unwrap();
        d10::release(Some(REMOVE));
    }

    if matches!(fault, Fault::LauncherExit | Fault::InitTimeout) {
        *launches += 1;
    }
    let cgroup_id = if matches!(fault, Fault::InitTimeout) {
        let leaf = group.join(&id);
        let init_marker = Path::new(MOUNTS).join(&id).join("data/m08d-cut");
        wait(
            || {
                fs::read(&init_marker)
                    .ok()
                    .filter(|text| text == b"gated\n")
            },
            "trusted init received Hello",
        );
        let init = inner_pid(&leaf, 1);
        let watch = watch_pid(init);
        let exe = fs::metadata(format!("/proc/{}/exe", init.as_raw_pid())).unwrap();
        let installed = fs::metadata("/usr/bin/swactor-machine-init").unwrap();
        assert_eq!((exe.dev(), exe.ino()), (installed.dev(), installed.ino()));
        let live = snapshot("trusted-init-waiting-before-ready", *launches);
        assert_eq!(live.state_revision, before.state_revision);
        let row = live.row(&id);
        assert_eq!(row.phase, "pending");
        row.assert_operation("setup", live.member_epoch, None);
        row.assert_no_operation("teardown");
        assert_eq!(row.cpus, admitted.cpus);
        assert!(row.leaf && row.image && row.mount && row.loop_attached);
        let meta = fs::metadata(leaf).unwrap();
        let identity: [u8; 16] = [meta.dev().to_be_bytes(), meta.ino().to_be_bytes()]
            .concat()
            .try_into()
            .unwrap();
        let mut fds = [PollFd::new(&watch, PollFlags::IN)];
        let timeout = Timespec {
            tv_sec: STARTUP_WATCH.as_secs() as _,
            tv_nsec: 0,
        };
        assert_eq!(
            poll(&mut fds, Some(&timeout)).unwrap(),
            1,
            "timed-out init was not joined"
        );
        assert!(fds[0].revents().contains(PollFlags::IN));
        Some(identity)
    } else {
        None
    };

    d10::reached(REMOVE);
    if matches!(fault, Fault::PoolReplaced) {
        assert_eq!(ledger(&id), ("shutting_down".into(), 1));
        assert_eq!(fs::read(pool.join("sentinel")).unwrap(), b"untouched");
        assert_eq!(
            fs::read_dir(pool).unwrap().count(),
            1,
            "replacement pool acquired native effects"
        );
        checked("/bin/busybox", &["umount", POOL]);
        let restored = fs::metadata(pool).unwrap();
        assert_eq!(
            (restored.dev(), restored.ino()),
            (pool_id.dev(), pool_id.ino())
        );
    }

    let failed = snapshot("setup-failed-before-removal", *launches);
    failed.assert_extends(&before);
    assert_eq!(
        failed.state_revision,
        before.state_revision + 1,
        "no intervening Running commit"
    );
    let row = failed.row(&id);
    assert_eq!(row.phase, "shutting_down");
    row.assert_operation("setup", failed.member_epoch, Some("failed"));
    row.assert_operation("teardown", failed.member_epoch, None);
    assert_eq!(row.cpus, admitted.cpus);
    assert_eq!(row.prepare_step, fault.prepare_step());
    assert_eq!(row.workspace_state, Some(3));
    let prepared = fault.prepare_step() == Some(11);
    assert_eq!(
        (row.image, row.mount, row.loop_attached, row.leaf),
        (prepared, prepared, prepared, false)
    );
    let (error, cgroup, workspace): (String, Option<[u8; 16]>, Option<[u8; 16]>) = sql().query_one(
        "SELECT error, cgroup, workspace FROM operation_results WHERE instance_id = ?1 AND sequence = 1",
        [instance(&id).0.as_slice()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert!(error.contains(fault.diagnostic()), "{label}: {error}");
    assert_eq!(
        cgroup.is_some(),
        matches!(fault, Fault::LauncherExit | Fault::InitTimeout)
    );
    if cgroup_id.is_some() {
        assert_eq!(cgroup, cgroup_id);
    }
    assert_eq!(workspace, row.workspace_uuid());
    println!(
        "M07 {label} held at Remove: {error}; receipt cgroup={cgroup:?} workspace={workspace:?}"
    );

    if let Some((path, value)) = control {
        fs::write(path, value).unwrap();
    }
    if let Some(events) = before_oom {
        assert_eq!(oom(), events, "RAM ceiling test must not OOM");
    }
    if let Some((path, mode)) = permissions {
        fs::set_permissions(path, mode).unwrap();
    }
    if matches!(fault, Fault::LauncherMissing) {
        fs::rename(&saved_launcher, LAUNCHER).unwrap();
    }
    d10::release(None);
    marker(&fault.key("done"));
    let final_ = snapshot("released-after-verified-removal", *launches);
    final_.assert_extends(&failed);
    assert_eq!(final_.state_revision, failed.state_revision + 1);
    let done = final_.row(&id);
    done.assert_operation("setup", final_.member_epoch, Some("failed"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert_eq!((done.workspace_state, done.remove_step), (Some(4), Some(5)));
    assert!(final_.native_empty());
    assert_removed(group, &id);
    mark(&fault.key("observed"), b"yes");
}
