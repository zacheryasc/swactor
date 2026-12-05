use super::*;

const TOKEN: &str = "m08-terminate";
const ARM: &str = "prepare-mounted-after";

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
    mark("m08-instance", hex(&id.0));

    // Terminate while the workspace Prepare is gated after mount, before the
    // helper is spawned or the trusted Ready handshake can complete.
    wait_async(service, clock, id, "m08-terminate").await;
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
    mark("m08-released", b"yes");
    wait_async(service, clock, id, "m08-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m08\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    d10::arm(ARM);
    mark("scenario", b"m08");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    let id = marker("m08-instance");

    d10::reached(ARM);
    let prepared = native_oracle::m08_snapshot(&group, "prepare-mounted", 0);
    let row = prepared.token(TOKEN).unwrap();
    assert_eq!((prepared.len(), row.phase.as_str()), (1, "pending"));
    row.assert_operation("setup", prepared.member_epoch, None);
    row.assert_no_operation("teardown");
    assert!(!row.leaf && row.image && row.mount);
    assert_eq!((row.workspace_state, row.prepare_step), (Some(1), Some(9)));
    assert_eq!(row.cpus.len(), 1);
    println!(
        "M08 workspace Prepare gated after mount; instance pending with the setup outstanding and no helper yet"
    );

    mark("m08-terminate", b"yes");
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
        "Terminate commits while setup is outstanding",
    );
    let terminated_early = native_oracle::m08_snapshot(&group, "terminate-during-prepare", 0);
    let term = terminated_early.token(TOKEN).unwrap();
    assert_eq!(term.phase, "shutting_down");
    term.assert_operation("setup", terminated_early.member_epoch, None);
    term.assert_no_operation("teardown");
    assert!(!term.leaf && term.image && term.mount && !term.cpus.is_empty());
    println!(
        "M08 Terminate committed during Prepare: shutting_down, setup outstanding, no teardown intent yet"
    );

    // Release the gate: the Prepare completes, but the setup is already
    // cancelled, so the helper never spawns and the prepared workspace is
    // reclaimed natively before release.
    d10::release(None);
    marker("m08-released");
    let final_ = native_oracle::m08_snapshot(&group, "prepared-workspace-reclaimed", 0);
    let done = final_.token(TOKEN).unwrap();
    assert_eq!(done.phase, "terminated");
    done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
    done.assert_operation("teardown", final_.member_epoch, Some("removed"));
    assert!(done.cpus.is_empty());
    assert!(final_.native_empty());
    assert_removed(&group, &id);
    assert!(
        !fixture("m08-launch-count").exists(),
        "cancelled Prepare must not spawn the helper"
    );
    assert!(!exited(&workspace));
    mark("m08-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M08_OK");
}
