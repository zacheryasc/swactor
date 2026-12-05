use std::io::Write as _;

use super::*;

const TOKEN: &str = "m08d-target";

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
    mark("m08d-instance", hex(&id.0));

    // Terminate after the real launcher spawned the init but before the init
    // sends its Ready frame. The init is then released and joined late.
    wait_async(service, clock, id, "m08d-terminate").await;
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
    mark("m08d-released", b"yes");
    wait_async(service, clock, id, "m08d-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08d\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"m08d");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08d-instance");
    let data = Path::new(MOUNTS).join(&id).join("data");

    // The guest init blocks after the launcher exec and before its Ready frame.
    wait(
        || data.join("m08d-cut").exists().then_some(()),
        "init pre-ready gate",
    );
    let pre = native_oracle::m08d_snapshot(&group, "init-gated-pre-ready", 1);
    let row = pre.token(TOKEN).unwrap();
    assert_eq!((pre.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", pre.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(row.leaf && row.image && row.mount);
    assert_eq!((row.workspace_state, row.prepare_step), (Some(2), Some(11)));
    assert_eq!(row.cpus.len(), 1);
    println!(
        "M08D guest init gated before Ready; instance pending, setup outstanding, one launcher"
    );

    mark("m08d-terminate", b"yes");
    let instance_id = instance(&id);
    wait(
        || {
            let db = sql();
            let phase: String = db
                .query_row(
                    "SELECT phase FROM instances WHERE id = ?1",
                    [instance_id.0.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            let teardowns: u32 = db.query_row(
            "SELECT count(*) FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown'",
            [instance_id.0.as_slice()], |row| row.get(0)).ok()?;
            (phase == "shutting_down" && teardowns == 0).then_some(())
        },
        "Terminate commits before the init Ready",
    );
    let term = native_oracle::m08d_snapshot(&group, "terminate-before-init-ready", 1);
    let terminated = term.token(TOKEN).unwrap();
    assert_eq!(terminated.phase, "shutting_down");
    terminated.assert_operation("setup", term.member_epoch, None);
    terminated.assert_no_operation("teardown");
    assert!(terminated.leaf && terminated.image && terminated.mount && !terminated.cpus.is_empty());
    println!("M08D Terminate committed while the init is live and pre-Ready");

    let mut release = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(data.join("m08d-release"))
        .unwrap();
    release.write_all(b"1").unwrap();
    drop(release);
    marker("m08d-released");
    let final_ = native_oracle::m08d_snapshot(&group, "late-ready-joined-reclaimed", 1);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert_eq!(read("m08d-launch-count"), "launch\n");
    assert!(!exited(&workspace));
    mark("m08d-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08D_OK");
}
