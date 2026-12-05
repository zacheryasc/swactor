use super::*;

const TOKEN: &str = "d02d-target";

pub(super) fn install_barrier() {
    barrier::install(barrier::CREATE_PRE);
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recover: bool,
) {
    let (_, policy) = ready(service).await;
    if !recover {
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
        // The Create transaction blocks before its COMMIT; the controller kills
        // the unit, so the token, instance and setup roll back.
        let _ = create(service, clock, TOKEN).await;
        std::future::pending::<()>().await;
        return;
    }

    // The token was never committed: the retry creates a fresh instance.
    let created = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert!(!created.replay);
    assert_eq!(created.phase, Phase::Pending);
    let id = created.instance_id;
    mark("d02d-new", hex(&id.0));
    status(service, clock, id, Phase::Running).await;
    assert_eq!(
        execute(service, clock, id, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("d02d-ran", b"yes");
    wait_async(service, clock, id, "d02d-finish").await;
    terminate(service, clock, id).await;
    mark("d02d-released", b"yes");
    wait_async(service, clock, id, "d02d-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d02d\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d02d-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    marker("d02d-cut");
    let before = native_oracle::d02d_snapshot(&group, "live-before-create-commit", 2, 0);
    assert_eq!(
        before.len(),
        0,
        "an independent reader must not see the uncommitted Create"
    );
    assert!(before.native_empty());
    println!("D02D Create transaction gated before its COMMIT");
    d10::cut_unit(MACHINE, &member, &[]);
    assert!(exited(&member) && !exited(&workspace));

    let dead = native_oracle::d02d_snapshot(&group, "dead-before-create-commit", 2, 0);
    dead.assert_extends(&before);
    assert_eq!(
        (dead.member_epoch, dead.workspace_epoch, dead.state_revision),
        (
            before.member_epoch,
            before.workspace_epoch,
            before.state_revision
        )
    );
    assert_eq!(
        dead.len(),
        0,
        "the rolled-back Create must leave no instance"
    );
    assert!(dead.native_empty());
    println!(
        "D02D killed before the Create COMMIT: no instance, token or native resource survived"
    );

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d02d-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    let id = marker("d02d-new");
    marker("d02d-ran");
    let running = native_oracle::d02d_snapshot(&group, "fresh-create-running", 2, 1);
    running.assert_extends(&dead);
    assert_eq!(running.len(), 1);
    let row = running.row(&id);
    assert_eq!((row.phase.as_str(), &row.cpus.len()), ("running", &1));
    row.assert_operation("setup", running.member_epoch, Some("ready"));
    assert!(row.leaf && row.image && row.mount && row.loop_attached);
    println!("D02D retry created a fresh instance and reached Running with one launcher");

    mark("d02d-finish", b"yes");
    marker("d02d-released");
    let final_ = native_oracle::d02d_snapshot(&group, "terminated-after-retry", 2, 1);
    final_.assert_extends(&running);
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d02d-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D02D_OK");
}
