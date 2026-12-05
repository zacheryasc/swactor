use std::io::Write as _;

use super::*;

const TOKEN: &str = "m08e-target";
const ARM: &str = "m08e-ready-arm";
const CUT: &str = "m08e-ready-cut";
const RELEASE: &str = "m08e-ready-release";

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
    mark("m08e-instance", hex(&id.0));

    // Terminate after the member has trusted the init Ready but before the
    // ready settlement/route. The instance must not resurrect.
    wait_async(service, clock, id, "m08e-terminate").await;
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
    mark("m08e-released", b"yes");
    wait_async(service, clock, id, "m08e-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08e\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    fs::write(fixture(ARM), b"ready-after\n").unwrap();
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

    mark("scenario", b"m08e");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08e-instance");

    marker(CUT);
    let pre = native_oracle::m08e_snapshot(&group, "ready-trusted-before-settlement", 1);
    let row = pre.token(TOKEN).unwrap();
    assert_eq!((pre.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", pre.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(row.leaf && row.image && row.mount);
    assert_eq!((row.workspace_state, row.prepare_step), (Some(2), Some(11)));
    assert_eq!(row.cpus.len(), 1);
    assert_eq!(read("m08e-launch-count"), "launch\n");
    println!(
        "M08E trusted Ready gated before settlement; instance pending, setup outstanding, one launcher"
    );

    mark("m08e-terminate", b"yes");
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
        "Terminate commits after the trusted Ready",
    );
    let term = native_oracle::m08e_snapshot(&group, "terminate-after-trusted-ready", 1);
    let terminated = term.token(TOKEN).unwrap();
    assert_eq!(terminated.phase, "shutting_down");
    terminated.assert_operation("setup", term.member_epoch, None);
    terminated.assert_no_operation("teardown");
    assert!(terminated.leaf && terminated.image && terminated.mount && !terminated.cpus.is_empty());
    println!(
        "M08E Terminate committed after the trusted Ready: shutting_down, setup outstanding, no teardown"
    );

    gate.write_all(b"1").unwrap();
    drop(gate);
    marker("m08e-released");
    let final_ = native_oracle::m08e_snapshot(&group, "ready-settled-then-reclaimed", 1);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("ready"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_eq!(read("m08e-launch-count"), "launch\n");
    assert!(!exited(&workspace));
    mark("m08e-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08E_OK");
}
