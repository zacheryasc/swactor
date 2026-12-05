use super::*;

const TOKEN: &str = "d03-teardown";

pub(super) fn install_barrier() {
    barrier::install(barrier::TEARDOWN);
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
        mark("d03-instance", hex(&id.0));
        // This request executes the durable teardown intent. The fixture barrier
        // stops just before that COMMIT, so the reply never arrives.
        let _ = service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await;
        std::future::pending::<()>().await;
        return;
    }

    let id = instance(&read("d03-instance"));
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
    mark("d03-released", b"yes");
    wait_async(service, clock, id, "d03-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d03\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d03-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03-instance");
    assert_eq!(marker("d03-cut"), "teardown-before-commit");
    let intent = native_oracle::d03_snapshot(&group, "intent-executed-not-durable", 1);
    let old = intent.token(TOKEN).unwrap();
    assert_eq!(
        (intent.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "running")
    );
    old.assert_operation("setup", intent.member_epoch, Some("ready"));
    old.assert_no_operation("teardown");
    assert!(old.leaf && old.mount && old.image && old.loop_attached);
    let leaf = group.join(&id);
    let init = inner_pid(&leaf, 1);
    let pinned_init = watch_pid(init);
    let tree: Vec<_> = pids(&leaf).into_iter().map(watch_pid).collect();
    assert!(!exited(&pinned_init));
    println!(
        "D03 teardown INSERT executed in epoch {}; ledger still Running at revision {}; init host_pid={} live",
        intent.member_epoch,
        intent.state_revision,
        init.as_raw_pid()
    );

    d10::cut_unit(MACHINE, &member, &tree);
    assert!(exited(&pinned_init) && exited(&member) && !exited(&workspace));
    let dead = native_oracle::d03_snapshot(&group, "dead-before-restart", 1);
    let dead_row = dead.row(&id);
    dead.assert_extends(&intent);
    assert_eq!(
        (dead.state_revision, dead.member_epoch, dead.workspace_epoch),
        (
            intent.state_revision,
            intent.member_epoch,
            intent.workspace_epoch
        )
    );
    assert_eq!((&dead_row.phase, &dead_row.cpus), (&old.phase, &old.cpus));
    dead_row.assert_operation("setup", dead.member_epoch, Some("ready"));
    dead_row.assert_no_operation("teardown");
    assert!(!dead_row.leaf && dead_row.image && dead_row.mount && dead_row.loop_attached);

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d03-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03-released");
    let released = native_oracle::d03_snapshot(&group, "recovered-released-and-replayed", 1);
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
    row.assert_operation("teardown", released.member_epoch, Some("removed"));
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d03-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D03_OK");
}
