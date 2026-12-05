use super::*;

const TOKEN: &str = "d02-ready";
const NEXT: &str = "d02-unrelated";

pub(super) fn install_barrier() {
    barrier::install(barrier::READY);
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recover: bool,
) {
    let (epoch, policy) = ready(service).await;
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
        mark("d02-create-ack", hex(&id.0));
        std::future::pending::<()>().await;
        return;
    }

    let old = instance(&read("d02-create-ack"));
    let deadline = Instant::now() + LIMIT;
    loop {
        let observed = status(service, clock, old, Phase::ShuttingDown).await;
        if observed
            .stored
            .cleanup_error
            .as_deref()
            .is_some_and(|error| error.contains("Busy"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "D02 recovery did not report the pinned workspace"
        );
        tick(clock).await;
    }
    assert!(matches!(
        service
            .exec(budget(clock), old, vec![PROBE.into(), "127".into()])
            .unwrap()
            .receive()
            .await,
        Err(ServiceError::NotRunning)
    ));
    replay(service, clock, old, Phase::ShuttingDown).await;
    mark("d02-held", epoch.to_string());
    wait_async(service, clock, old, "d02-start-unrelated").await;
    let next = create(service, clock, NEXT).await;
    status(service, clock, next, Phase::Running).await;
    assert_eq!(
        execute(service, clock, next, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("d02-unrelated-ran", hex(&next.0));
    wait_async(service, clock, old, "d02-unpin").await;
    terminate(service, clock, old).await;
    terminate(service, clock, next).await;
    replay(service, clock, old, Phase::Terminated).await;
    mark("d02-released", b"yes");
    wait_async(service, clock, old, "d02-observed").await;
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
        "d02\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d02-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d02-create-ack");
    assert_eq!(marker("d02-cut"), "running-before-commit");
    let before = native_oracle::d02_snapshot(&group, "ready-before-commit", 1);
    let old = before.token(TOKEN).unwrap();
    assert_eq!(
        (before.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "pending")
    );
    old.assert_operation("setup", before.member_epoch, None);
    assert!(old.leaf && old.mount && old.image && old.loop_attached);
    assert_eq!(old.workspace_state, Some(2));
    let leaf = group.join(&id);
    let init = inner_pid(&leaf, 1);
    let pinned_init = watch_pid(init);
    let exe = fs::metadata(format!("/proc/{}/exe", init.as_raw_pid())).unwrap();
    let trusted = fs::metadata("/usr/bin/swactor-machine-init").unwrap();
    assert_eq!((exe.dev(), exe.ino()), (trusted.dev(), trusted.ino()));
    let tree: Vec<_> = pids(&leaf).into_iter().map(watch_pid).collect();
    let pin = File::open(Path::new(MOUNTS).join(&id).join("data")).unwrap();
    assert!(!exited(&pinned_init));
    println!(
        "D02 trusted namespace PID 1 host_pid={} init_dev={} init_inode={} live at Running COMMIT entry",
        init.as_raw_pid(),
        exe.dev(),
        exe.ino()
    );

    d10::cut_unit(MACHINE, &member, &tree);
    assert!(exited(&pinned_init) && exited(&member) && !exited(&workspace));
    let dead = native_oracle::d02_snapshot(&group, "dead-before-restart", 1);
    let dead_row = dead.row(&id);
    dead.assert_extends(&before);
    assert_eq!(
        (
            dead.state_revision,
            dead.member_epoch,
            dead.workspace_epoch,
            dead.len()
        ),
        (
            before.state_revision,
            before.member_epoch,
            before.workspace_epoch,
            before.len()
        )
    );
    assert_eq!((&dead_row.phase, &dead_row.cpus), (&old.phase, &old.cpus));
    dead_row.assert_operation("setup", dead.member_epoch, None);
    assert!(!dead_row.leaf && dead_row.image && dead_row.mount && dead_row.loop_attached);

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d02-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    let epoch: i64 = marker("d02-held").parse().unwrap();
    let held = native_oracle::d02_snapshot(&group, "fenced-cleanup-busy", 1);
    held.assert_extends(&dead);
    let old = held.row(&id);
    assert_eq!(
        (held.len(), held.member_epoch, held.workspace_epoch),
        (1, dead.member_epoch + 1, epoch)
    );
    assert_eq!(held.member_epoch, epoch);
    assert_eq!(
        (old.phase.as_str(), &old.cpus),
        ("shutting_down", &dead_row.cpus)
    );
    old.assert_operation("setup", dead.member_epoch, Some("cancelled"));
    old.assert_operation("teardown", epoch, Some("failed"));
    assert!(!old.leaf && old.mount && old.image && old.loop_attached);

    mark("d02-start-unrelated", b"yes");
    let next = marker("d02-unrelated-ran");
    let concurrent = native_oracle::d02_snapshot(&group, "unrelated-exec-while-held", 2);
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
    assert_eq!(concurrent.row(&id).cpus, old.cpus);
    assert!(concurrent.row(&id).mount);

    drop(pin);
    mark("d02-unpin", b"yes");
    marker("d02-released");
    let released = native_oracle::d02_snapshot(&group, "released-and-replayed", 2);
    released.assert_extends(&concurrent);
    assert_eq!(released.len(), 2);
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_removed(&group, &next);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d02-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D02_OK");
}
