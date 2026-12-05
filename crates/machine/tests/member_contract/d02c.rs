use super::*;

const TOKEN: &str = "d02c-target";
const NEXT: &str = "d02c-unrelated";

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
        let id = create(service, clock, TOKEN).await;
        mark("d02c-create-ack", hex(&id.0));
        // The dispatcher is gated before it spawns the setup worker. The
        // controller kills the unit with the Create durable and no native work.
        std::future::pending::<()>().await;
        return;
    }

    let old = instance(&read("d02c-create-ack"));
    status(service, clock, old, Phase::Terminated).await;
    replay(service, clock, old, Phase::Terminated).await;
    assert!(matches!(
        service
            .exec(budget(clock), old, vec![PROBE.into(), "127".into()])
            .unwrap()
            .receive()
            .await,
        Err(ServiceError::NotRunning)
    ));
    mark("d02c-terminated", b"yes");
    wait_async(service, clock, old, "d02c-recovery-observed").await;

    let next = create(service, clock, NEXT).await;
    status(service, clock, next, Phase::Running).await;
    assert_eq!(
        execute(service, clock, next, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("d02c-unrelated-ran", hex(&next.0));
    wait_async(service, clock, next, "d02c-finish").await;
    terminate(service, clock, next).await;
    mark("d02c-released", b"yes");
    wait_async(service, clock, next, "d02c-observed").await;
}

async fn replay(service: &Service, clock: &EngineHandle, id: InstanceId, phase: Phase) {
    let reply = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!(
        (reply.instance_id, reply.phase, reply.replay),
        (id, phase, true)
    );
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d02c\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    fs::write(fixture("m08f-dispatch-arm"), b"before-worker\n").unwrap();
    fs::set_permissions(fixture("m08f-dispatch-arm"), Permissions::from_mode(0o644)).unwrap();
    checked(
        "/bin/busybox",
        &[
            "mkfifo",
            "-m",
            "666",
            fixture("m08f-dispatch-release").to_str().unwrap(),
        ],
    );
    mark("scenario", b"d02c-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d02c-create-ack");
    marker("m08f-dispatch-cut");
    let before = native_oracle::d02c_snapshot(&group, "live-before-dispatch", 2, 0);
    assert_pending(&before, &id);
    println!(
        "D02C Create durable with the setup dispatch gated: pending, no native resources, CPU held"
    );

    let tree: Vec<_> = pids(&group).into_iter().map(watch_pid).collect();
    assert!(
        tree.is_empty(),
        "no instance process may exist before dispatch"
    );
    d10::cut_unit(MACHINE, &member, &tree);
    assert!(exited(&member) && !exited(&workspace));
    let killed = native_oracle::d02c_snapshot(&group, "dead-unit", 2, 0);
    killed.assert_extends(&before);
    assert_eq!(
        (
            killed.member_epoch,
            killed.workspace_epoch,
            killed.state_revision
        ),
        (
            before.member_epoch,
            before.workspace_epoch,
            before.state_revision
        )
    );
    assert_pending(&killed, &id);

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d02c-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d02c-terminated");
    let held = native_oracle::d02c_snapshot(&group, "recovered-terminated", 2, 0);
    held.assert_extends(&killed);
    assert_eq!(
        (held.len(), held.member_epoch),
        (1, killed.member_epoch + 1)
    );
    let old = held.row(&id);
    assert_eq!(old.phase, "terminated");
    old.assert_operation("setup", killed.member_epoch, Some("cancelled"));
    old.assert_operation("teardown", held.member_epoch, Some("removed"));
    assert!(old.cpus.is_empty() && !old.leaf && !old.image && !old.mount && !old.loop_attached);
    println!(
        "D02C restart fenced the undispatched setup, removed the phantom instance and released the CPU"
    );
    mark("d02c-recovery-observed", b"yes");

    let next = marker("d02c-unrelated-ran");
    let concurrent = native_oracle::d02c_snapshot(&group, "unrelated-after-recovery", 2, 1);
    concurrent.assert_extends(&held);
    let sibling = concurrent.token(NEXT).unwrap();
    assert_eq!(
        (
            concurrent.len(),
            sibling.id.as_str(),
            sibling.phase.as_str()
        ),
        (2, next.as_str(), "running")
    );
    assert_eq!(sibling.exec_count.as_deref(), Some(b"x".as_slice()));
    println!("D02C unrelated instance admitted and Executing after the recovery");

    mark("d02c-finish", b"yes");
    marker("d02c-released");
    let final_ = native_oracle::d02c_snapshot(&group, "released-after-recovery", 2, 1);
    final_.assert_extends(&concurrent);
    assert_eq!(final_.len(), 2);
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_removed(&group, &next);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d02c-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D02C_OK");
}

fn assert_pending(snapshot: &native_oracle::Snapshot, id: &str) {
    let target = snapshot.token(TOKEN).unwrap();
    assert_eq!(
        (snapshot.len(), target.id.as_str(), target.phase.as_str()),
        (1, id, "pending")
    );
    target.assert_operation("setup", snapshot.member_epoch, None);
    target.assert_no_operation("teardown");
    assert_eq!((target.workspace_state, target.cpus.len()), (None, 1));
    assert!(snapshot.native_empty());
}
