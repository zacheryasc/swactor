use std::io::Write as _;

use super::*;

const TOKEN: &str = "m08b-terminate";
const ARM: &str = "m08b-launch-arm";
const CUT: &str = "m08b-launch-cut";
const RELEASE: &str = "m08b-launch-release";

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
    mark("m08b-instance", hex(&id.0));

    // Terminate while the member-spawned launcher is gated after the sealed
    // Prepare, before it execs the real launcher or any guest exists.
    wait_async(service, clock, id, "m08b-terminate").await;
    assert_eq!(
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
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
    mark("m08b-released", b"yes");
    wait_async(service, clock, id, "m08b-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08b\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    fs::write(fixture(ARM), b"gate\n").unwrap();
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

    mark("scenario", b"m08b");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08b-instance");

    marker(CUT);
    let prepared = native_oracle::m08b_snapshot(&group, "launcher-gated-before-spawn", 1);
    let row = prepared.token(TOKEN).unwrap();
    assert_eq!((prepared.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", prepared.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(
        row.leaf && row.image && row.mount,
        "the sealed Prepare owns an empty leaf, image and mount before the gate"
    );
    assert_eq!((row.workspace_state, row.prepare_step), (Some(2), Some(11)));
    assert_eq!(row.cpus.len(), 1);
    assert_eq!(read("m08b-launch-count"), "launch\n");
    println!(
        "M08B launcher child gated before real-launcher exec; instance pending, setup outstanding, workspace sealed, empty leaf present"
    );

    mark("m08b-terminate", b"yes");
    let instance_id = instance(&id).0;
    wait(
        || {
            let db = sql();
            let phase: String = db
                .query_row(
                    "SELECT phase FROM instances WHERE id = ?1",
                    [instance_id.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            let teardowns: u32 = db.query_row(
            "SELECT count(*) FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown'",
            [instance_id.as_slice()], |row| row.get(0)).ok()?;
            (phase == "shutting_down" && teardowns == 0).then_some(())
        },
        "Terminate commits before the real launcher exec",
    );
    let terminated_early = native_oracle::m08b_snapshot(&group, "terminate-before-spawn", 1);
    let term = terminated_early.token(TOKEN).unwrap();
    assert_eq!(term.phase, "shutting_down");
    term.assert_operation("setup", terminated_early.member_epoch, None);
    term.assert_no_operation("teardown");
    assert!(term.leaf && term.image && term.mount && !term.cpus.is_empty());
    println!(
        "M08B Terminate committed before real-launcher exec: shutting_down, setup outstanding, no teardown intent yet"
    );

    gate.write_all(b"1").unwrap();
    drop(gate);
    marker("m08b-released");
    let final_ = native_oracle::m08b_snapshot(&group, "late-helper-spawn-reclaimed", 1);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_eq!(
        read("m08b-launch-count"),
        "launch\n",
        "one launcher invocation, then the late guest reclaimed"
    );
    assert!(!exited(&workspace));
    mark("m08b-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08B_OK");
}
