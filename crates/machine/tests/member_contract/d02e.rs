use super::*;

const TOKEN: &str = "d02e-target";
const NEXT: &str = "d02e-unrelated";

pub(super) fn install_barrier() {
    barrier::install(barrier::CREATE_POST);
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
        // The Create commits durably, then the WAL hook blocks before the reply.
        let _ = create(service, clock, TOKEN).await;
        std::future::pending::<()>().await;
        return;
    }

    // The token is bound: the retry must replay the committed instance.
    let reply = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert!(
        reply.replay,
        "post-Create-COMMIT retry must replay the committed token"
    );
    let old = reply.instance_id;
    status(service, clock, old, Phase::Terminated).await;
    let again = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!((again.instance_id, again.replay), (old, true));
    assert_eq!(again.phase, Phase::Terminated);
    assert!(matches!(
        service
            .exec(budget(clock), old, vec![PROBE.into(), "127".into()])
            .unwrap()
            .receive()
            .await,
        Err(ServiceError::NotRunning)
    ));
    mark("d02e-replay", hex(&old.0));
    wait_async(service, clock, old, "d02e-recovery-observed").await;

    let next = create(service, clock, NEXT).await;
    status(service, clock, next, Phase::Running).await;
    assert_eq!(
        execute(service, clock, next, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("d02e-unrelated-ran", hex(&next.0));
    wait_async(service, clock, next, "d02e-finish").await;
    terminate(service, clock, next).await;
    mark("d02e-released", b"yes");
    wait_async(service, clock, next, "d02e-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d02e\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d02e-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    marker("d02e-cut");
    let before = native_oracle::d02e_snapshot(&group, "live-after-create-commit", 2, 0);
    let old_id = assert_pending(&before).id.clone();
    println!("D02E Create committed and gated before its reply");
    d10::cut_unit(MACHINE, &member, &[]);
    assert!(exited(&member) && !exited(&workspace));

    let dead = native_oracle::d02e_snapshot(&group, "dead-before-create-reply", 2, 0);
    dead.assert_extends(&before);
    assert_eq!(
        (dead.member_epoch, dead.workspace_epoch, dead.state_revision),
        (
            before.member_epoch,
            before.workspace_epoch,
            before.state_revision
        )
    );
    assert_eq!(assert_pending(&dead).id, old_id);
    println!(
        "D02E killed after the durable Create COMMIT: instance pending, setup outstanding, CPU held"
    );

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d02e-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    assert_eq!(
        marker("d02e-replay"),
        old_id,
        "terminal replay must identify the committed instance"
    );
    let killed = native_oracle::d02e_snapshot(&group, "terminal-replay-after-recovery", 2, 0);
    killed.assert_extends(&dead);
    assert_eq!(
        (killed.len(), killed.member_epoch),
        (1, dead.member_epoch + 1)
    );
    assert!(killed.native_empty());
    let recovered = killed.row(&old_id);
    assert_eq!(recovered.phase, "terminated");
    recovered.assert_operation("setup", dead.member_epoch, Some("cancelled"));
    recovered.assert_operation("teardown", killed.member_epoch, Some("removed"));
    assert!(recovered.cpus.is_empty());
    println!(
        "D02E recovery fenced the committed setup, removed the instance and replayed Terminated"
    );
    mark("d02e-recovery-observed", b"yes");

    let next = marker("d02e-unrelated-ran");
    let concurrent = native_oracle::d02e_snapshot(&group, "unrelated-after-recovery", 2, 1);
    concurrent.assert_extends(&killed);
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
    println!("D02E unrelated instance admitted and Executing after the recovery");

    mark("d02e-finish", b"yes");
    marker("d02e-released");
    let final_ = native_oracle::d02e_snapshot(&group, "released-after-recovery", 2, 1);
    final_.assert_extends(&concurrent);
    assert!(final_.native_empty());
    assert_removed(&group, &old_id);
    assert_removed(&group, &next);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d02e-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D02E_OK");
}

fn assert_pending(snapshot: &native_oracle::Snapshot) -> &native_oracle::Row {
    let target = snapshot.token(TOKEN).unwrap();
    assert_eq!((snapshot.len(), target.phase.as_str()), (1, "pending"));
    target.assert_operation("setup", snapshot.member_epoch, None);
    target.assert_no_operation("teardown");
    assert_eq!((target.workspace_state, target.cpus.len()), (None, 1));
    assert!(snapshot.native_empty());
    target
}
