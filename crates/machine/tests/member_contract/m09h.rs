use super::*;

const TARGET: &str = "m09h-target";
const OTHER: &str = "m09h-other";

fn wal() -> PathBuf {
    Path::new(WORKSPACE).join("workspace.sqlite3-wal")
}

fn set_wal_flags(flags: rustix::fs::IFlags, immutable: bool) -> rustix::fs::IFlags {
    let file = File::open(wal()).unwrap();
    let mut next = flags;
    if immutable {
        next.insert(rustix::fs::IFlags::IMMUTABLE);
    } else {
        next.remove(rustix::fs::IFlags::IMMUTABLE);
    }
    rustix::fs::ioctl_setflags(&file, next).unwrap();
    flags
}

fn restore_wal(flags: rustix::fs::IFlags) {
    let file = File::open(wal()).unwrap();
    rustix::fs::ioctl_setflags(&file, flags).unwrap();
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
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
    mark("m09h-target", hex(&target.0));
    mark("m09h-other", hex(&other.0));

    wait_async(service, clock, target, "m09h-terminate").await;
    assert_eq!(
        service
            .terminate(budget(clock), target)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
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
            .is_some_and(|error| error.contains("workspace: Remove did not complete"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "workspace seal failure never reported: phase {:?} cleanup {:?}",
            status.stored.instance.phase,
            status.stored.cleanup_error
        );
        tick(clock).await;
    }
    // Repeated Terminate while the seal still cannot commit: fresh attempt, no release.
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
    mark("m09h-unrelated-exec", b"yes");

    wait_async(service, clock, target, "m09h-unpin").await;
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
    mark("m09h-released", b"yes");
    wait_async(service, clock, target, "m09h-observed").await;
}

fn failed_teardowns(id: InstanceId) -> u32 {
    sql().query_row(
        "SELECT count(*) FROM native_operations n JOIN operation_results r USING(instance_id, sequence)
         WHERE n.instance_id = ?1 AND n.kind = 'teardown' AND r.outcome = 'failed'",
        [id.0.as_slice()], |row| row.get(0)).unwrap()
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m09h\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    d10::arm("remove-seal-before");
    mark("scenario", b"m09h");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let target = marker("m09h-target");
    let other = marker("m09h-other");
    let target_id = instance(&target);
    let snapshot = |barrier: &str| native_oracle::m09h_snapshot(&group, barrier, 2);
    mark("m09h-terminate", b"yes");

    // The workspace has completed the native removal and is gated immediately
    // before sealing the remove journal.
    d10::reached("remove-seal-before");
    wait(|| wal().exists().then_some(()), "workspace WAL");
    let wal_flags = set_wal_flags(
        rustix::fs::ioctl_getflags(File::open(wal()).unwrap()).unwrap(),
        true,
    );
    println!("M09H workspace at remove-seal; WAL write denied");
    d10::release(None);

    wait(
        || (failed_teardowns(target_id) >= 1).then_some(()),
        "first failed teardown",
    );
    let first = snapshot("first-seal-failure");
    let row = first.row(&target);
    assert_eq!(row.phase, "shutting_down");
    row.assert_operation("setup", first.member_epoch, Some("ready"));
    assert!(!row.has_open_operation("teardown"));
    assert!(!row.leaf && !row.mount && !row.image && !row.loop_attached);
    assert_eq!((row.workspace_state, row.remove_step), (Some(3), Some(5)));
    assert_eq!(row.cpus.len(), 1);
    let cleanup: String = sql()
        .query_row(
            "SELECT cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [target_id.0.as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        cleanup.contains("workspace: Remove did not complete"),
        "cleanup {cleanup:?}"
    );
    let unrelated = first.row(&other);
    assert_eq!(unrelated.phase, "running");
    assert_eq!(unrelated.exec_count.as_deref(), Some(b"x".as_slice()));
    println!("M09H first seal failure: native absence done, CPU held, cleanup={cleanup:?}");

    wait(
        || {
            (failed_teardowns(target_id) >= 2 && fixture("m09h-unrelated-exec").exists())
                .then_some(())
        },
        "repeated Terminate and unrelated Exec",
    );
    let repeated = snapshot("repeated-seal-failure");
    let repeated_target = repeated.row(&target);
    assert_eq!(repeated_target.phase, "shutting_down");
    repeated_target.assert_operation("setup", repeated.member_epoch, Some("ready"));
    assert!(!repeated_target.has_open_operation("teardown"));
    assert!(
        !repeated_target.leaf
            && !repeated_target.mount
            && !repeated_target.image
            && !repeated_target.loop_attached
    );
    assert_eq!(
        (repeated_target.workspace_state, repeated_target.remove_step),
        (Some(3), Some(5))
    );
    assert_eq!(repeated_target.cpus.len(), 1);
    assert_eq!(
        repeated.row(&other).exec_count.as_deref(),
        Some(b"x".as_slice())
    );
    println!("M09H repeated seal failure kept native absence, the CPU hold and the unrelated Exec");

    restore_wal(wal_flags);
    mark("m09h-unpin", b"yes");
    marker("m09h-released");
    let final_ = snapshot("released-after-retry");
    let done = final_.row(&target);
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("ready"));
    done.assert_outcome("teardown", "removed");
    assert!(done.cpus.is_empty() && !done.image && !done.mount && !done.loop_attached);
    assert_eq!((done.workspace_state, done.remove_step), (Some(4), Some(5)));
    let other_done = final_.row(&other);
    assert_eq!(other_done.phase, "terminated");
    other_done.assert_outcome("teardown", "removed");
    assert!(final_.native_empty());
    assert_removed(&group, &target);
    assert_removed(&group, &other);
    assert!(!exited(&workspace));
    mark("m09h-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M09H_OK");
}
