use super::*;

use swactor_machine::model::PlacementError;

const TARGET: &str = "m09g-target";
const OTHER: &str = "m09g-other";

/// The launcher witness records the call, sleeps while the controller revokes
/// the delegated parent's write permission, then exits before init Ready.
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
    let other = create(service, clock, OTHER).await;
    status(service, clock, other, Phase::Running).await;
    assert_eq!(
        execute(service, clock, other, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("m09g-other", hex(&other.0));

    // The controller writes the fail arm once the unrelated instance is
    // Running, so only the target's launcher fails.
    wait_async(service, clock, other, "m09g-fail-armed").await;
    let target = create(service, clock, TARGET).await;
    mark("m09g-target", hex(&target.0));

    // First teardown fails at the denied empty-leaf removal; both the startup
    // and cleanup diagnoses must be durable.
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
            .is_some_and(|error| error.contains("Permission denied"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "first denied leaf removal never reported: phase {:?} startup {:?} cleanup {:?}",
            status.stored.instance.phase,
            status.stored.startup_error,
            status.stored.cleanup_error
        );
        tick(clock).await;
    }
    // New admission still runs while the target is failing: both cores are
    // held, so a third Create must be refused for capacity, not wedge.
    match service
        .create(budget(clock), token("m09g-third"), request(RAM))
        .unwrap()
        .receive()
        .await
    {
        Err(ServiceError::Store(StoreError::Placement(PlacementError::InsufficientCores))) => (),
        other => panic!("third Create was not refused for capacity: {other:?}"),
    }
    mark("m09g-create-refused", b"yes");
    println!("M09G unrelated Create refused for capacity while the target is failing");

    // Repeated Terminate while the failed removal stands: fresh attempt, no release.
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
    mark("m09g-unrelated-exec", b"yes");

    wait_async(service, clock, target, "m09g-unpin").await;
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
    mark("m09g-released", b"yes");
    wait_async(service, clock, target, "m09g-observed").await;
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
        "m09g\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"m09g");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let other = marker("m09g-other");
    mark("m09g-fail-armed", b"yes");
    let target = marker("m09g-target");
    let target_id = instance(&target);
    let snapshot = |barrier: &str| native_oracle::m09g_snapshot(&group, barrier, 2);
    println!("M09G target={target} other={other}");
    let mounts: Vec<_> = fs::read_dir(MOUNTS)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    println!("M09G mounts before wait: {mounts:?}");

    // The member prepares the mount before spawning the delayed failing
    // launcher. Revoke the parent's write so the teardown's empty-leaf
    // unlinkat fails, while the setup's own leaf creation already happened.
    wait(
        || {
            Path::new(MOUNTS)
                .join(&target)
                .join("data")
                .exists()
                .then_some(())
        },
        "target workspace mounted",
    );
    wait(
        || group.join(&target).exists().then_some(()),
        "target cgroup leaf created",
    );
    let group_mode = fs::metadata(&group).unwrap().mode();
    fs::set_permissions(&group, Permissions::from_mode(0o555)).unwrap();

    println!("M09G target mount present; parent mode revoked");
    let db = sql();
    let (phase, setup, teardowns): (String, Option<String>, i64) = db.query_row(
        "SELECT i.phase, (SELECT r.outcome FROM native_operations n JOIN operation_results r USING(instance_id, sequence)
             WHERE n.instance_id = i.id AND n.sequence = 1),
                (SELECT count(*) FROM native_operations n WHERE n.instance_id = i.id AND n.kind = 'teardown')
         FROM instances i WHERE i.id = ?1",
        [target_id.0.as_slice()], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
    println!("M09G target phase={phase} setup={setup:?} teardowns={teardowns}");
    drop(db);
    wait(
        || (failed_teardowns(target_id) >= 1).then_some(()),
        "first failed teardown",
    );
    let first = snapshot("first-diagnoses");
    let row = first.row(&target);
    assert_eq!(row.phase, "shutting_down");
    row.assert_operation("setup", first.member_epoch, Some("failed"));
    assert!(!row.has_open_operation("teardown"));
    assert!(row.leaf && row.mount && row.image && row.loop_attached);
    assert_eq!(
        (row.workspace_state, row.prepare_step, row.remove_step),
        (Some(2), Some(11), None)
    );
    assert_eq!(row.cpus.len(), 1);
    let (startup, cleanup): (Option<String>, Option<String>) = sql()
        .query_row(
            "SELECT startup_error, cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [target_id.0.as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let startup = startup.expect("startup diagnosis");
    let cleanup = cleanup.expect("cleanup diagnosis");
    assert!(
        startup.contains("launcher ended before init Ready"),
        "startup {startup:?}"
    );
    assert!(cleanup.contains("Permission denied"), "cleanup {cleanup:?}");
    let unrelated = first.row(&other);
    assert_eq!(unrelated.phase, "running");
    assert_eq!(unrelated.exec_count.as_deref(), Some(b"x".as_slice()));
    println!(
        "M09G startup and cleanup diagnoses together: startup={startup:?} cleanup={cleanup:?}"
    );

    wait(
        || {
            (failed_teardowns(target_id) >= 2
                && fixture("m09g-unrelated-exec").exists()
                && fixture("m09g-create-refused").exists())
            .then_some(())
        },
        "repeated Terminate, unrelated Exec and refused Create",
    );
    let repeated = snapshot("repeated-diagnoses");
    let repeated_target = repeated.row(&target);
    assert_eq!(repeated_target.phase, "shutting_down");
    repeated_target.assert_operation("setup", repeated.member_epoch, Some("failed"));
    assert!(!repeated_target.has_open_operation("teardown"));
    assert!(repeated_target.leaf && repeated_target.mount && repeated_target.loop_attached);
    let (startup, cleanup): (Option<String>, Option<String>) = sql()
        .query_row(
            "SELECT startup_error, cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [target_id.0.as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(startup.is_some_and(|error| error.contains("launcher ended before init Ready")));
    assert!(cleanup.is_some_and(|error| error.contains("Permission denied")));
    assert_eq!(
        repeated.row(&other).exec_count.as_deref(),
        Some(b"x".as_slice())
    );
    println!("M09G repeated Terminate kept both diagnoses and the unrelated Exec");

    fs::set_permissions(&group, Permissions::from_mode(group_mode)).unwrap();
    mark("m09g-unpin", b"yes");
    marker("m09g-released");
    let final_ = snapshot("released-after-retry");
    let done = final_.row(&target);
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("failed"));
    done.assert_outcome("teardown", "removed");
    assert!(done.cpus.is_empty() && !done.image && !done.mount && !done.loop_attached);
    let other_done = final_.row(&other);
    assert_eq!(other_done.phase, "terminated");
    other_done.assert_outcome("teardown", "removed");
    assert!(final_.native_empty());
    assert_removed(&group, &target);
    assert_removed(&group, &other);
    assert!(!exited(&workspace));
    mark("m09g-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M09G_OK");
}
