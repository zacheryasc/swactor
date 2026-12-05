use super::*;

const TOKEN: &str = "d03i-teardown";

pub(super) fn install_barrier() {
    barrier::install(barrier::RELEASE_COMMITTED);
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
        mark("d03i-instance", hex(&id.0));
        mark("d03i-running", b"yes");
        wait_async(service, clock, id, "d03i-terminate").await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        // Cleanup and the release transaction complete; the fixture then blocks
        // in the WAL hook after the commit and before the reply.
        std::future::pending::<()>().await;
        return;
    }

    // Wait for the initial readiness refresh (and its transient probe cgroup).
    let _ = ready(service).await;
    let id = instance(&read("d03i-instance"));
    status(service, clock, id, Phase::Terminated).await;
    let replay = service
        .create(budget(clock), token(TOKEN), request(RAM))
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
    mark("d03i-released", b"yes");
    wait_async(service, clock, id, "d03i-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d03i\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d03i-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03i-instance");
    marker("d03i-running");

    mark("d03i-terminate", b"yes");
    assert_eq!(marker("d03i-cut"), "release-committed-before-reply");
    let before = native_oracle::d03i_snapshot(&group, "released-before-reply", 1);
    let old = before.token(TOKEN).unwrap();
    assert_eq!(
        (before.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "terminated")
    );
    old.assert_operation("setup", before.member_epoch, Some("ready"));
    old.assert_operation("teardown", before.member_epoch, Some("removed"));
    assert!(!old.leaf && !old.mount && !old.loop_attached && !old.image && old.cpus.is_empty());
    assert_eq!((old.workspace_state, old.remove_step), (Some(4), Some(5)));
    assert!(before.native_empty());
    println!(
        "D03I release committed and the reply is not delivered; instance terminated, no resources held"
    );

    d10::cut_unit(MACHINE, &member, &[]);
    assert!(!exited(&workspace));
    let dead = native_oracle::d03i_snapshot(&group, "dead-before-restart", 1);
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
    assert_eq!(
        (dead_row.phase.as_str(), dead_row.cpus.len()),
        ("terminated", 0)
    );
    dead_row.assert_operation("teardown", dead.member_epoch, Some("removed"));
    assert!(dead.native_empty());

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d03i-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03i-released");
    let released =
        native_oracle::d03i_snapshot(&group, "recovered-replayed-no-duplicate-release", 1);
    released.assert_extends(&dead);
    assert_eq!(
        (
            released.len(),
            released.member_epoch,
            released.workspace_epoch
        ),
        (1, dead.member_epoch + 1, dead.workspace_epoch + 1)
    );
    assert_eq!(released.state_revision, dead.state_revision);
    let row = released.row(&id);
    assert_eq!(row.phase, "terminated");
    row.assert_operation("teardown", dead.member_epoch, Some("removed"));
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d03i-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D03I_OK");
}
