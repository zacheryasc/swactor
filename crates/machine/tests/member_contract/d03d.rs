use super::*;

const TOKEN: &str = "d03d-teardown";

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
        mark("d03d-instance", hex(&id.0));
        mark("d03d-running", b"yes");
        // The controller pauses the workspace owner first, so cleanup removes
        // the cgroup and then blocks in the workspace exchange.
        wait_async(service, clock, id, "d03d-terminate").await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        std::future::pending::<()>().await;
        return;
    }

    let id = instance(&read("d03d-instance"));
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
    mark("d03d-released", b"yes");
    wait_async(service, clock, id, "d03d-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d03d\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d03d-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03d-instance");
    marker("d03d-running");

    let paused = saturation::pause_workspace();
    mark("d03d-terminate", b"yes");
    let instance_id = instance(&id).0;
    wait(
        || {
            if fs::symlink_metadata(group.join(&id)).is_ok() {
                return None;
            }
            let db = sql();
            let phase: String = db
                .query_row(
                    "SELECT phase FROM instances WHERE id = ?1",
                    [instance_id.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            let open: bool = db.query_row(
            "SELECT EXISTS (SELECT 1 FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown' AND settled = 0)",
            [instance_id.as_slice()], |row| row.get(0)).ok()?;
            (phase == "shutting_down" && open).then_some(())
        },
        "teardown intent with an empty cgroup",
    );
    let blocked = native_oracle::d03d_snapshot(&group, "cgroup-absent-remove-blocked", 1);
    let old = blocked.token(TOKEN).unwrap();
    assert_eq!(
        (blocked.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "shutting_down")
    );
    old.assert_operation("setup", blocked.member_epoch, Some("ready"));
    old.assert_operation("teardown", blocked.member_epoch, None);
    assert!(!old.leaf && old.image && old.mount && old.loop_attached);
    assert_eq!(old.workspace_state, Some(2));
    println!(
        "D03D member removed the cgroup; workspace Remove blocked on the paused daemon; intent epoch={} revision={}",
        blocked.member_epoch, blocked.state_revision
    );

    d10::cut_unit(MACHINE, &member, &[]);
    assert!(!exited(&workspace));
    let dead = native_oracle::d03d_snapshot(&group, "dead-before-restart", 1);
    let dead_row = dead.row(&id);
    dead.assert_extends(&blocked);
    assert_eq!(
        (dead.state_revision, dead.member_epoch, dead.workspace_epoch),
        (
            blocked.state_revision,
            blocked.member_epoch,
            blocked.workspace_epoch
        )
    );
    assert_eq!((&dead_row.phase, &dead_row.cpus), (&old.phase, &old.cpus));
    dead_row.assert_operation("setup", dead.member_epoch, Some("ready"));
    dead_row.assert_operation("teardown", dead.member_epoch, None);
    assert!(!dead_row.leaf && dead_row.image && dead_row.mount && dead_row.loop_attached);

    drop(paused);
    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d03d-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03d-released");
    let released = native_oracle::d03d_snapshot(&group, "recovered-released-and-replayed", 1);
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
    mark("d03d-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D03D_OK");
}
