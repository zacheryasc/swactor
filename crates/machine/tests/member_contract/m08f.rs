use std::io::Write as _;

use super::*;

const TOKEN: &str = "m08f-target";
const ARM: &str = "m08f-dispatch-arm";
const CUT: &str = "m08f-dispatch-cut";
const RELEASE: &str = "m08f-dispatch-release";

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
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
    mark("m08f-instance", hex(&id.0));

    // The native dispatcher has not handed the setup to a worker.
    wait_async(service, clock, id, "m08f-terminate").await;
    assert_eq!(
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    mark("m08f-terminate-ack", b"yes");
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
    mark("m08f-released", b"yes");
    wait_async(service, clock, id, "m08f-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08f\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    fs::write(fixture(ARM), b"before-worker\n").unwrap();
    fs::set_permissions(fixture(ARM), Permissions::from_mode(0o644)).unwrap();
    checked(
        "/bin/busybox",
        &["mkfifo", "-m", "666", fixture(RELEASE).to_str().unwrap()],
    );
    let mut gate = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture(RELEASE))
        .unwrap();

    mark("scenario", b"m08f");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08f-instance");

    marker(CUT);
    let pre = native_oracle::m08f_snapshot(&group, "gated-before-native-dispatch", 0);
    let row = pre.token(TOKEN).unwrap();
    assert_eq!((pre.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", pre.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(!row.leaf && !row.image && !row.mount && !row.loop_attached);
    assert_eq!(row.workspace_state, None);
    assert_eq!(row.cpus.len(), 1);
    println!("M08F setup gated before the native dispatch: pending, no native resources, CPU held");

    mark("m08f-terminate", b"yes");
    // The response also witnesses publication of cancellation, which comes
    // after the phase commit. SQL alone cannot order the worker against it.
    marker("m08f-terminate-ack");
    let term = native_oracle::m08f_snapshot(&group, "terminate-before-native-dispatch", 0);
    term.assert_extends(&pre);
    let terminated = term.token(TOKEN).unwrap();
    assert_eq!(terminated.phase, "shutting_down");
    terminated.assert_operation("setup", term.member_epoch, None);
    terminated.assert_no_operation("teardown");
    assert!(
        !terminated.leaf && !terminated.image && !terminated.mount && !terminated.loop_attached
    );
    assert!(!terminated.cpus.is_empty());
    println!(
        "M08F Terminate committed before the native dispatch: shutting_down, setup outstanding, no teardown"
    );

    gate.write_all(b"1").unwrap();
    drop(gate);
    marker("m08f-released");
    let final_ = native_oracle::m08f_snapshot(&group, "pre-dispatch-cancellation-settled", 0);
    final_.assert_extends(&term);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert_eq!(
        (done.workspace_state, done.prepare_step),
        (Some(4), None),
        "the Remove tombstone must not have any Prepare history"
    );
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert!(
        !fixture("m08f-launch-count").exists(),
        "cancelled setup must not launch"
    );
    assert!(!exited(&workspace));
    mark("m08f-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08F_OK");
}
