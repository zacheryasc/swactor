use super::*;

const LABELS: [(&str, u8, bool, bool, bool, bool); 11] = [
    ("prepare-file-after", 1, false, false, false, false),
    ("prepare-linked-after", 2, true, false, false, false),
    ("prepare-funded-after", 3, true, false, false, false),
    ("prepare-format-intent-after", 4, true, false, false, false),
    ("prepare-formatted-after", 5, true, false, false, false),
    ("prepare-loop-intent-after", 6, true, false, false, false),
    ("prepare-attached-after", 7, true, true, false, false),
    ("prepare-mount-intent-after", 8, true, true, false, false),
    ("prepare-mountpoint-after", 8, true, true, false, true),
    ("prepare-mounted-after", 9, true, true, true, true),
    ("prepare-handoff-intent-after", 10, true, true, true, true),
];

async fn wait_fixture(clock: &EngineHandle, name: &str) {
    let deadline = Instant::now() + LIMIT;
    while !fixture(name).is_file() {
        assert!(Instant::now() < deadline, "fixture {name}");
        tick(clock).await;
    }
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let (_, policy) = ready(service).await;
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
    let key_of = |index: usize| format!("w05-target-{index}");
    for (index, _) in LABELS.iter().enumerate() {
        wait_fixture(clock, &format!("w05-create-{index}")).await;
        let key = key_of(index);
        let id = create(service, clock, &key).await;
        mark(&format!("w05-instance-{index}"), hex(&id.0));
        wait_fixture(clock, &format!("w05-terminate-{index}")).await;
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
        // The original token must replay the same terminal instance with its
        // immutable allocation, and Exec must stay refused.
        let replay = service
            .create(budget(clock), token(&key), request(RAM))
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
        mark(&format!("w05-done-{index}"), b"yes");
    }
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "w05\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    mark("scenario", b"w05");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));
    for (index, (label, step, image, loop_attached, mount, mountpoint)) in LABELS.iter().enumerate()
    {
        d10::arm(label);
        mark(&format!("w05-create-{index}"), b"yes");
        let id = marker(&format!("w05-instance-{index}"));
        d10::reached(label);
        let cut = native_oracle::w05_snapshot(&group, label, "prepare-gated", 2, 0);
        let row = cut.row(&id);
        assert_eq!(row.phase, "pending");
        row.assert_operation("setup", cut.member_epoch, None);
        row.assert_no_operation("teardown");
        assert_eq!(
            (row.image, row.loop_attached, row.mount, row.mountpoint),
            (*image, *loop_attached, *mount, *mountpoint),
            "{label} resources"
        );
        assert_eq!(row.prepare_step, Some(*step), "{label} prepare step");
        assert_eq!((row.workspace_state, &row.cpus.len()), (Some(1), &1));
        println!(
            "W05 {label}: prepare_step={step} resources image={image} loop={loop_attached} mount={mount} mountpoint={mountpoint}"
        );

        mark(&format!("w05-terminate-{index}"), b"yes");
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
            "Terminate commits during the gated prepare",
        );
        let term = native_oracle::w05_snapshot(&group, label, "terminate-during-prepare", 2, 0);
        let terminated = term.row(&id);
        assert_eq!(terminated.phase, "shutting_down");
        terminated.assert_operation("setup", term.member_epoch, None);
        terminated.assert_no_operation("teardown");
        assert_eq!(terminated.prepare_step, Some(*step));
        assert!(!terminated.cpus.is_empty());

        d10::release(None);
        marker(&format!("w05-done-{index}"));
        let final_ = native_oracle::w05_snapshot(&group, label, "reclaimed-after-retry", 2, 0);
        let done = final_.row(&id);
        assert_eq!(done.phase, "terminated");
        done.assert_operation("setup", final_.member_epoch, Some("cancelled"));
        done.assert_operation("teardown", final_.member_epoch, Some("removed"));
        assert!(done.cpus.is_empty() && !done.image && !done.mount && !done.loop_attached);
        assert_removed(&group, &id);
        println!("W05 {label}: cancelled setup reclaimed and released");
    }
    assert!(!exited(&workspace));
    let empty =
        native_oracle::w05_snapshot(&group, "prepare-matrix", "all-checkpoints-empty", 2, 0);
    assert!(empty.native_empty());
    assert!(empty.rows_all_terminated());
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_W05_OK");
}
