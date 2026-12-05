use super::*;

const TOKEN: &str = "d03f-teardown";

pub(super) fn install_barrier() {
    barrier::install(barrier::RELEASE);
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recover: bool,
) {
    if !recover {
        let (_, policy) = ready(service).await;
        let core = policy
            .capacity
            .topology
            .cores()
            .iter()
            .find(|core| core.eligible)
            .unwrap()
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
        let id = create(service, clock, TOKEN).await;
        status(service, clock, id, Phase::Running).await;
        mark("d03f-instance", hex(&id.0));
        mark("d03f-running", b"yes");
        wait_async(service, clock, id, "d03f-terminate").await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        // Cleanup completes natively; the release transaction then blocks before
        // its COMMIT in the fixture barrier.
        std::future::pending::<()>().await;
        return;
    }

    let id = instance(&read("d03f-instance"));
    status(service, clock, id, Phase::Terminated).await;
    let reply = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!(
        (reply.instance_id, reply.phase, reply.replay),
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
    mark("d03f-released", b"yes");
    wait_async(service, clock, id, "d03f-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d03f\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d03f-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03f-instance");
    marker("d03f-running");

    mark("d03f-terminate", b"yes");
    assert_eq!(marker("d03f-cut"), "release-before-commit");
    let before = native_oracle::d03f_snapshot(&group, "removed-before-release-commit", 1);
    let old = before.token(TOKEN).unwrap();
    assert_eq!(
        (before.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "shutting_down")
    );
    old.assert_operation("setup", before.member_epoch, Some("ready"));
    old.assert_operation("teardown", before.member_epoch, None);
    assert!(!old.leaf && !old.mount && !old.loop_attached && !old.image);
    assert_eq!((old.workspace_state, old.remove_step), (Some(4), Some(5)));
    assert_eq!(old.cpus.len(), 1);
    assert!(before.native_empty());
    println!(
        "D03F native removal verified and the release transaction is at COMMIT; ledger still shutting_down, CPU held"
    );

    d10::cut_unit(MACHINE, &member, &[]);
    assert!(!exited(&workspace));
    let dead = native_oracle::d03f_snapshot(&group, "dead-before-restart", 1);
    let dead_row = dead.row(&id);
    dead.assert_extends(&before);
    assert_eq!(
        (dead.state_revision, dead.member_epoch, dead.workspace_epoch),
        (
            before.state_revision,
            before.member_epoch,
            before.workspace_epoch
        )
    );
    assert_eq!((&dead_row.phase, &dead_row.cpus), (&old.phase, &old.cpus));
    dead_row.assert_operation("setup", dead.member_epoch, Some("ready"));
    dead_row.assert_operation("teardown", dead.member_epoch, None);
    assert!(!dead_row.leaf && !dead_row.mount && !dead_row.loop_attached && !dead_row.image);
    assert_eq!(
        (dead_row.workspace_state, dead_row.remove_step),
        (Some(4), Some(5))
    );
    assert!(dead.native_empty());

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d03f-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03f-released");
    let released = native_oracle::d03f_snapshot(&group, "recovered-released-and-replayed", 1);
    released.assert_extends(&dead);
    assert_eq!(
        (
            released.len(),
            released.member_epoch,
            released.workspace_epoch
        ),
        (1, dead.member_epoch + 1, dead.workspace_epoch + 1)
    );
    let row = released.row(&id);
    assert_eq!(row.phase, "terminated");
    row.assert_operation("setup", dead.member_epoch, Some("ready"));
    row.assert_operation("teardown", dead.member_epoch, Some("failed"));
    row.assert_operation("teardown", released.member_epoch, Some("removed"));
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d03f-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D03F_OK");
}
