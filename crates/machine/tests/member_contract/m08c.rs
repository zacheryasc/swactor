use std::io::Write as _;

use super::*;

const TOKEN: &str = "m08c-target";
const ARM: &str = "m08c-launch-arm";
const CUT: &str = "m08c-launch-cut";
const RELEASE: &str = "m08c-launch-release";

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
    mark("m08c-instance", hex(&id.0));

    // Terminate while the member is gated after the Prepare and before it
    // spawns the launcher child. The late child is then joined and reclaimed.
    wait_async(service, clock, id, "m08c-terminate").await;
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
    mark("m08c-released", b"yes");
    wait_async(service, clock, id, "m08c-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08c\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    fs::write(fixture(ARM), b"launch-before\n").unwrap();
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

    mark("scenario", b"m08c");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08c-instance");

    // The member is blocked inside Launcher::start, before any child exists.
    marker(CUT);
    let pre = native_oracle::m08c_snapshot(&group, "launcher-gated-pre-spawn", 0);
    let row = pre.token(TOKEN).unwrap();
    assert_eq!((pre.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", pre.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(row.leaf && row.image && row.mount);
    assert_eq!((row.workspace_state, row.prepare_step), (Some(2), Some(11)));
    assert_eq!(row.cpus.len(), 1);
    assert!(
        !fixture("m08c-launch-count").exists(),
        "no launcher child exists at the pre-spawn gate"
    );
    println!(
        "M08C member gated before launcher spawn; instance pending, setup outstanding, no child"
    );

    mark("m08c-terminate", b"yes");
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
        "Terminate commits while no launcher child exists",
    );
    let term = native_oracle::m08c_snapshot(&group, "terminate-pre-spawn", 0);
    let terminated = term.token(TOKEN).unwrap();
    assert_eq!(terminated.phase, "shutting_down");
    terminated.assert_operation("setup", term.member_epoch, None);
    terminated.assert_no_operation("teardown");
    assert!(terminated.leaf && terminated.image && terminated.mount && !terminated.cpus.is_empty());
    println!(
        "M08C Terminate committed before the launcher spawn: shutting_down, setup outstanding, zero children"
    );

    gate.write_all(b"1").unwrap();
    drop(gate);
    marker("m08c-released");
    let final_ = native_oracle::m08c_snapshot(&group, "late-helper-spawn-reclaimed", 1);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_eq!(
        read("m08c-launch-count"),
        "launch\n",
        "one late launcher invocation, then reclaimed"
    );
    assert!(!exited(&workspace));
    mark("m08c-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08C_OK");
}
