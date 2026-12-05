use super::*;

const TARGET: &str = "m09-target";
const OTHER: &str = "m09-other";

fn mode() -> String {
    fs::read_to_string("/etc/swactor-systemd-contract")
        .unwrap()
        .trim()
        .to_owned()
}

fn expected(mode: &str) -> &'static str {
    match mode {
        "m09c" => "cgroup.kill",
        "m09e" => "Unavailable",
        "m09f" => "Permission denied",
        "m09i" => "open cgroup.events: Permission denied",
        _ => "Busy",
    }
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let expected = expected(&mode());
    let (_, policy) = ready(service).await;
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
    let target = create(service, clock, TARGET).await;
    status(service, clock, target, Phase::Running).await;
    let other = create(service, clock, OTHER).await;
    status(service, clock, other, Phase::Running).await;
    assert_eq!(
        execute(service, clock, other, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("m09-target", hex(&target.0));
    mark("m09-other", hex(&other.0));
    mark("m09-ready", b"yes");

    wait_async(service, clock, target, "m09-terminate").await;
    assert_eq!(
        service
            .terminate(budget(clock), target)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    // Wait for the first durable removal diagnostic at the forced step.
    let deadline = Instant::now() + LIMIT;
    loop {
        let status = service
            .describe(budget(clock), target)
            .unwrap()
            .receive()
            .await
            .unwrap();
        if status
            .stored
            .cleanup_error
            .as_deref()
            .is_some_and(|error| error.contains(expected))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "first {expected} cleanup never reported"
        );
        tick(clock).await;
    }
    wait_async(service, clock, target, "m09-first-observed").await;
    // Repeated Terminate while the failed removal stands: no release, fresh attempt.
    assert_eq!(
        service
            .terminate(budget(clock), target)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    assert_eq!(
        execute(service, clock, other, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    mark("m09-unrelated-exec", b"yes");

    wait_async(service, clock, target, "m09-unpin").await;
    assert_eq!(
        service
            .terminate(budget(clock), target)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    status(service, clock, target, Phase::Terminated).await;
    terminate(service, clock, other).await;
    let replay = service
        .create(budget(clock), token(TARGET), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!(
        (replay.instance_id, replay.phase, replay.replay),
        (target, Phase::Terminated, true)
    );
    assert!(matches!(
        service
            .exec(budget(clock), target, vec![PROBE.into(), "127".into()])
            .unwrap()
            .receive()
            .await,
        Err(ServiceError::NotRunning)
    ));
    mark("m09-released", b"yes");
    wait_async(service, clock, target, "m09-observed").await;
}

fn target_loop(target: &str) -> File {
    let mountpoint = format!("/state/mounts/{target}");
    let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
    for line in mountinfo.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() > 4 && fields[4] == mountpoint {
            let (major, minor) = fields[2].split_once(':').expect("mount device");
            println!("M09D mount {mountpoint} device={}:{minor}", major);
            assert_eq!(major, "7", "expected a loop device for {mountpoint}");
            return File::open(format!("/dev/loop{minor}")).unwrap();
        }
    }
    let seen: Vec<_> = mountinfo
        .lines()
        .filter(|line| line.contains("/state/mounts"))
        .map(|line| line.split_whitespace().nth(4).unwrap_or_default())
        .collect();
    panic!("no mounted loop for {mountpoint}; mounts {seen:?}");
}

pub(super) fn controller() {
    let mode = mode();
    let tag = match mode.as_str() {
        "m09" => "M09",
        "m09c" => "M09C",
        "m09d" => "M09D",
        "m09e" => "M09E",
        "m09f" => "M09F",
        "m09i" => "M09I",
        other => panic!("unexpected contract mode {other}"),
    };
    let expected = expected(&mode);
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", mode.as_bytes());
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let target = marker("m09-target");
    let other = marker("m09-other");
    marker("m09-ready");
    let target_id = instance(&target).0;
    let snapshot = |barrier: &str| match mode.as_str() {
        "m09" => native_oracle::m09_snapshot(&group, barrier, 2),
        "m09c" => native_oracle::m09c_snapshot(&group, barrier, 2),
        "m09d" => native_oracle::m09d_snapshot(&group, barrier, 2),
        "m09e" => native_oracle::m09e_snapshot(&group, barrier, 2),
        "m09f" => native_oracle::m09f_snapshot(&group, barrier, 2),
        "m09i" => native_oracle::m09i_snapshot(&group, barrier, 2),
        other => panic!("unexpected contract mode {other}"),
    };
    let failed_teardowns = || -> u32 {
        sql().query_row(
            "SELECT count(*) FROM native_operations n JOIN operation_results r USING(instance_id, sequence)
             WHERE n.instance_id = ?1 AND n.kind = 'teardown' AND r.outcome = 'failed'",
            [target_id.as_slice()], |row| row.get(0)).unwrap()
    };

    let leaf = group.join(&target);
    let denied = match mode.as_str() {
        "m09c" => Some(leaf.join("cgroup.kill")),
        "m09i" => {
            let events = leaf.join("cgroup.events");
            assert!(
                fs::read_to_string(&events)
                    .unwrap()
                    .starts_with("populated 1\n")
            );
            Some(events)
        }
        _ => None,
    }
    .map(|control| {
        let original = fs::metadata(&control).unwrap().mode();
        fs::set_permissions(&control, Permissions::from_mode(0o0)).unwrap();
        (control, original)
    });
    let pin =
        (mode == "m09").then(|| File::open(Path::new(MOUNTS).join(&target).join("data")).unwrap());
    let held_loop = (mode == "m09d").then(|| target_loop(&target));
    let readonly_group = (mode == "m09f").then(|| {
        let original = fs::metadata(&group).unwrap().mode();
        fs::set_permissions(&group, Permissions::from_mode(0o555)).unwrap();
        original
    });
    let immutable = (mode == "m09e").then(|| {
        let pool = File::open("/pool").unwrap();
        let original = rustix::fs::ioctl_getflags(&pool).unwrap();
        let mut flags = original;
        flags.insert(rustix::fs::IFlags::IMMUTABLE);
        rustix::fs::ioctl_setflags(&pool, flags).unwrap();
        (pool, original)
    });
    mark("m09-terminate", b"yes");
    wait(
        || (failed_teardowns() >= 1).then_some(()),
        "first failed teardown",
    );
    let first = snapshot("first-remove-failure");
    let first_target = first.row(&target);
    assert_eq!(first_target.phase, "shutting_down");
    first_target.assert_operation("setup", first.member_epoch, Some("ready"));
    assert!(!first_target.has_open_operation("teardown"));
    assert!(
        first_target.image,
        "the image must stay charged after a failed remove"
    );
    match mode.as_str() {
        "m09c" | "m09f" | "m09i" => {
            assert!(first_target.leaf && first_target.mount && first_target.loop_attached);
            assert_eq!(
                (
                    first_target.workspace_state,
                    first_target.prepare_step,
                    first_target.remove_step
                ),
                (Some(2), Some(11), None)
            );
        }
        "m09" => {
            assert!(first_target.mount && first_target.loop_attached);
            assert_eq!(
                (first_target.workspace_state, first_target.remove_step),
                (Some(3), Some(1))
            );
        }
        "m09d" => {
            assert!(!first_target.mount && first_target.mountpoint && first_target.loop_attached);
            assert_eq!(
                (first_target.workspace_state, first_target.remove_step),
                (Some(3), Some(2))
            );
        }
        "m09e" => {
            assert!(!first_target.mount && !first_target.mountpoint && !first_target.loop_attached);
            assert_eq!(
                (first_target.workspace_state, first_target.remove_step),
                (Some(3), Some(4))
            );
        }
        other => panic!("unexpected contract mode {other}"),
    }
    assert_eq!(first_target.cpus.len(), 1);
    let first_error: String = sql()
        .query_row(
            "SELECT cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [target_id.as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        first_error.contains(expected),
        "cleanup error {first_error:?}"
    );
    if mode == "m09i" {
        // cgroup.kill sends signals; task exit and the population update can
        // follow the failed member-side open.
        wait(
            || {
                fs::read_to_string(leaf.join("cgroup.events"))
                    .unwrap()
                    .starts_with("populated 0\n")
                    .then_some(())
            },
            "kernel emptied the target cgroup",
        );
    }
    assert_eq!(first.row(&other).phase, "running");
    assert!(first.row(&other).leaf && first.row(&other).mount);
    println!(
        "{tag} first Remove failed {expected}; allocation and backing held; unrelated running: {first_error}"
    );
    mark("m09-first-observed", b"yes");

    wait(
        || (failed_teardowns() >= 2 && fixture("m09-unrelated-exec").exists()).then_some(()),
        "repeated Terminate and unrelated Exec",
    );
    let repeated = snapshot("repeated-terminate-failure");
    let repeated_target = repeated.row(&target);
    assert_eq!(repeated_target.phase, "shutting_down");
    assert!(!repeated_target.has_open_operation("teardown"));
    match mode.as_str() {
        "m09c" | "m09f" | "m09i" => {
            assert!(repeated_target.leaf && repeated_target.mount && repeated_target.loop_attached)
        }
        "m09" => assert!(repeated_target.mount && repeated_target.loop_attached),
        "m09d" => assert!(!repeated_target.mount && repeated_target.loop_attached),
        "m09e" => assert!(!repeated_target.mount && !repeated_target.loop_attached),
        other => panic!("unexpected contract mode {other}"),
    }
    assert!(repeated_target.image);
    assert_eq!(repeated_target.cpus.len(), 1);
    if mode == "m09i" {
        let matching: u32 = sql().query_row(
            "SELECT count(*) FROM native_operations n JOIN operation_results r USING(instance_id, sequence)
             WHERE n.instance_id = ?1 AND n.kind = 'teardown' AND r.outcome = 'failed' AND r.error = ?2",
            rusqlite::params![target_id.as_slice(), first_error], |row| row.get(0),
        ).unwrap();
        assert_eq!((matching, failed_teardowns()), (2, 2));
    }
    let unrelated = repeated.row(&other);
    assert_eq!(unrelated.phase, "running");
    assert_eq!(unrelated.exec_count.as_deref(), Some(b"x".as_slice()));
    println!(
        "{tag} repeated Terminate issued a fresh {expected} attempt; unrelated still running with its own state"
    );

    if let Some((control, original)) = denied {
        fs::set_permissions(&control, Permissions::from_mode(original)).unwrap();
    }
    if let Some((pool, original)) = immutable {
        rustix::fs::ioctl_setflags(&pool, original).unwrap();
    }
    if let Some(original) = readonly_group {
        fs::set_permissions(&group, Permissions::from_mode(original)).unwrap();
    }
    drop((pin, held_loop));
    mark("m09-unpin", b"yes");
    marker("m09-released");
    let final_ = snapshot("released-after-explicit-retry");
    let done = final_.row(&target);
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("ready"));
    done.assert_outcome("teardown", "removed");
    assert!(done.cpus.is_empty() && !done.image && !done.mount && !done.loop_attached);
    let other_done = final_.row(&other);
    assert_eq!(other_done.phase, "terminated");
    other_done.assert_outcome("teardown", "removed");
    assert!(final_.native_empty());
    assert_removed(&group, &target);
    assert_removed(&group, &other);
    assert!(!exited(&workspace));
    mark("m09-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_{tag}_OK");
}
