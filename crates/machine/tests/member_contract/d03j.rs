use super::*;

const TOKEN: &str = "d03j-teardown";

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recover: bool,
) {
    if !recover {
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
        status(service, clock, id, Phase::Running).await;
        mark("d03j-instance", hex(&id.0));
        mark("d03j-running", b"yes");
        wait_async(service, clock, id, "d03j-terminate").await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        // The controller pins the backing loop, so the workspace Remove fails
        // Busy at the image lease and the teardown settles as failed.
        std::future::pending::<()>().await;
        return;
    }

    // Wait for the initial readiness refresh (and its transient probe cgroup).
    let _ = ready(service).await;
    let id = instance(&read("d03j-instance"));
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
    mark("d03j-released", b"yes");
    wait_async(service, clock, id, "d03j-observed").await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d03j\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d03j-cut");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03j-instance");
    marker("d03j-running");

    // Hold the backing loop open so it survives the unmount and the workspace
    // owner cannot take its exclusive image lease.
    let image = Path::new(POOL).join(format!("{id}.img"));
    let inode = fs::metadata(&image).unwrap().ino().to_string();
    let listing = checked(
        "/bin/losetup",
        &["--list", "--noheadings", "--output", "NAME,BACK-INO"],
    );
    let name = listing
        .lines()
        .find_map(|line| {
            let mut fields = line.split_ascii_whitespace();
            let name = fields.next()?;
            (fields.next() == Some(inode.as_str())).then_some(name)
        })
        .expect("instance backing loop");
    let loop_pin = File::open(name).unwrap();
    println!("D03J pinned backing loop {name} for inode {inode}");

    mark("d03j-terminate", b"yes");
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
            let outcome: Option<String> = db
                .query_row(
                    "SELECT outcome FROM operation_results WHERE instance_id = ?1 AND sequence = 2",
                    [instance_id.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            (phase == "shutting_down" && outcome.as_deref() == Some("failed")).then_some(())
        },
        "retained-loop removal fails busy",
    );
    let blocked = native_oracle::d03j_snapshot(&group, "retained-loop-remove-busy", 1);
    let old = blocked.token(TOKEN).unwrap();
    assert_eq!(
        (blocked.len(), old.id.as_str(), old.phase.as_str()),
        (1, id.as_str(), "shutting_down")
    );
    old.assert_operation("setup", blocked.member_epoch, Some("ready"));
    old.assert_operation("teardown", blocked.member_epoch, Some("failed"));
    assert!(!old.leaf && !old.mount && old.image && old.loop_attached);
    assert_eq!(old.cpus.len(), 1);
    let error: String = sql()
        .query_row(
            "SELECT cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [instance_id.as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(error.contains("Busy"), "cleanup error {error:?}");
    println!("D03J Remove failed Busy with the loop retained; allocation still held: {error}");

    d10::cut_unit(MACHINE, &member, &[]);
    assert!(!exited(&workspace));
    let dead = native_oracle::d03j_snapshot(&group, "dead-before-restart", 1);
    let dead_row = dead.row(&id);
    dead.assert_extends(&blocked);
    assert_eq!(
        (dead.state_revision, dead.member_epoch, dead.workspace_epoch),
        (
            blocked.state_revision,
            blocked.member_epoch,
            blocked.workspace_epoch
        )
    );
    assert_eq!(
        (dead_row.phase.as_str(), dead_row.cpus.len()),
        ("shutting_down", 1)
    );
    dead_row.assert_operation("teardown", dead.member_epoch, Some("failed"));
    assert!(!dead_row.leaf && !dead_row.mount && dead_row.image && dead_row.loop_attached);
    assert!(loop_pin.metadata().is_ok());

    // Release the pin; the autoclear loop detaches before recovery retries the
    // workspace removal under the new epoch.
    drop(loop_pin);
    wait(
        || {
            checked("/bin/losetup", &["--list", "--noheadings"])
                .trim()
                .is_empty()
                .then_some(())
        },
        "pinned loop detached",
    );

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", b"d03j-recover");
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03j-released");
    let released = native_oracle::d03j_snapshot(&group, "recovered-released-and-replayed", 1);
    released.assert_extends(&dead);
    assert_eq!(
        (
            released.len(),
            released.member_epoch,
            released.workspace_epoch
        ),
        (1, dead.member_epoch + 1, dead.workspace_epoch + 1)
    );
    let row = released.row(&id);
    assert_eq!(row.phase, "terminated");
    row.assert_operation("teardown", dead.member_epoch, Some("failed"));
    row.assert_operation("teardown", released.member_epoch, Some("removed"));
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d03j-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D03J_OK");
}
