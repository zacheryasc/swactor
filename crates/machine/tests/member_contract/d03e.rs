use super::*;

const TOKEN: &str = "d03e-teardown";
const ARM: &str = "remove-loop-settled-after";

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
        mark("d03e-instance", hex(&id.0));
        mark("d03e-running", b"yes");
        wait_async(service, clock, id, "d03e-terminate").await;
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        std::future::pending::<()>().await;
        return;
    }

    // The initial readiness refresh creates a transient sandbox probe cgroup;
    // wait for it so the controller's released snapshot sees a quiet unit.
    let _ = ready(service).await;
    let id = instance(&read("d03e-instance"));
    status(service, clock, id, Phase::Terminated).await;
    let reply = service
        .create(budget(clock), token(TOKEN), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!(
        (reply.instance_id, reply.phase, reply.replay),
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
    mark("d03e-released", b"yes");
    wait_async(service, clock, id, "d03e-observed").await;
}

pub(super) fn controller() {
    let contract = fs::read_to_string("/etc/swactor-systemd-contract").unwrap();
    let mode = contract.trim();
    let (arm, suite) = match mode {
        "d03e" => (ARM, "D03E"),
        "d03g" => ("remove-unmounted-after", "D03G"),
        "d03h" => ("remove-unlinked-after", "D03H"),
        other => panic!("unexpected contract mode {other}"),
    };
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    d10::arm(arm);
    mark("scenario", format!("{mode}-cut"));
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let workspace_pid = pid(OWNER);
    let workspace = watch_pid(workspace_pid);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d03e-instance");
    marker("d03e-running");

    mark("d03e-terminate", b"yes");
    d10::reached(arm);
    let snapshot = |barrier: &str| match mode {
        "d03e" => native_oracle::d03e_snapshot(&group, barrier, 1),
        "d03g" => native_oracle::d03g_snapshot(&group, barrier, 1),
        _ => native_oracle::d03h_snapshot(&group, barrier, 1),
    };
    let instance_id = instance(&id).0;
    if mode != "d03e" {
        // Both post-unmount checkpoints are before the workspace database is
        // sealed, so the full oracle can read it here.
        let blocked = snapshot(if mode == "d03g" {
            "unmounted-before-loop-settlement"
        } else {
            "unlinked-before-seal"
        });
        let row = blocked.token(TOKEN).unwrap();
        assert_eq!((blocked.len(), row.phase.as_str()), (1, "shutting_down"));
        row.assert_operation("setup", blocked.member_epoch, Some("ready"));
        row.assert_operation("teardown", blocked.member_epoch, None);
        if mode == "d03g" {
            assert!(
                !row.leaf && !row.mount && row.image,
                "expected an unmounted workspace with the backing still present"
            );
            assert_eq!((row.workspace_state, row.remove_step), (Some(3), Some(2)));
        } else {
            assert!(!row.leaf && !row.mount && !row.loop_attached && !row.image);
            assert_eq!((row.workspace_state, row.remove_step), (Some(3), Some(5)));
            assert!(blocked.native_empty());
        }
        assert_eq!((row.cpus.len(), row.exec_count.as_deref()), (1, None));
        assert_eq!(read(&format!("{mode}-launch-count")), "launch\n");
        println!(
            "{suite} gated at journal step {}: mount absent, image={}, loop_attached={}, intent unsettled, CPU held",
            row.remove_step.unwrap(),
            row.image,
            row.loop_attached
        );
    } else {
        // The workspace owner holds an image write lease at the loop-settled
        // checkpoint, which blocks another opener, so use kernel and member
        // ledger witnesses directly. The full oracle runs after the release.
        let db = sql();
        let phase: String = db
            .query_row(
                "SELECT phase FROM instances WHERE id = ?1",
                [instance_id.as_slice()],
                |row| row.get(0),
            )
            .unwrap();
        let open: bool = db.query_row(
            "SELECT EXISTS (SELECT 1 FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown' AND settled = 0)",
            [instance_id.as_slice()], |row| row.get(0)).unwrap();
        let held: u32 = db
            .query_row(
                "SELECT count(*) FROM held_cpus WHERE instance_id = ?1",
                [instance_id.as_slice()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((phase.as_str(), open, held), ("shutting_down", true, 1));
        drop(db);
        let image = Path::new(POOL).join(format!("{id}.img"));
        let target = format!("{MOUNTS}/{id}");
        let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
        assert!(
            !mountinfo
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == Some(target.as_str())),
            "workspace still mounted at the loop-settled gate"
        );
        assert!(
            checked("/bin/losetup", &["--list", "--noheadings"])
                .trim()
                .is_empty(),
            "loop still attached at the loop-settled gate"
        );
        assert!(
            image.is_file(),
            "backing image already gone at the loop-settled gate"
        );
        assert!(
            fs::symlink_metadata(group.join(&id)).is_err(),
            "cgroup leaf still present at teardown"
        );
        assert_eq!(read(&format!("{mode}-launch-count")), "launch\n");
        println!(
            "{suite} gated after loop-settled: mount absent, loop detached, image live, cgroup absent, intent unsettled, CPU held"
        );
    }

    d10::cut_unit(MACHINE, &member, &[]);
    assert!(!exited(&workspace));
    d10::release(None);
    // With no member process, the old request finishes and seals the removal.
    wait(
        || {
            let db = Connection::open_with_flags(
                Path::new(WORKSPACE).join("workspace.sqlite3"),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .ok()?;
            let state: u8 = db
                .query_row(
                    "SELECT state FROM instances WHERE instance = ?1",
                    [instance_id.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            let step: u8 = db
                .query_row(
                    "SELECT step FROM remove_progress WHERE instance = ?1",
                    [instance_id.as_slice()],
                    |row| row.get(0),
                )
                .ok()?;
            (state == 4 && step == 5).then_some(())
        },
        "old Remove seals before restart",
    );
    let sealed = snapshot("removed-by-old-request-before-restart");
    let sealed_row = sealed.row(&id);
    assert_eq!(
        (sealed.len(), sealed_row.phase.as_str()),
        (1, "shutting_down")
    );
    sealed_row.assert_operation("setup", sealed.member_epoch, Some("ready"));
    sealed_row.assert_operation("teardown", sealed.member_epoch, None);
    assert!(
        !sealed_row.leaf && !sealed_row.mount && !sealed_row.loop_attached && !sealed_row.image
    );
    assert_eq!(
        (sealed_row.workspace_state, sealed_row.remove_step),
        (Some(4), Some(5))
    );
    assert_eq!(
        (sealed_row.cpus.len(), sealed_row.exec_count.as_deref()),
        (1, None)
    );
    assert!(sealed.native_empty());
    println!(
        "{suite} old request sealed the removal before restart; ledger intent still unsettled, CPU still held"
    );

    fs::remove_file(fixture("unit-cgroup")).unwrap();
    mark("scenario", format!("{mode}-recover"));
    systemctl(&["start", MACHINE]);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    marker("d03e-released");
    let released = snapshot("recovered-released-and-replayed");
    released.assert_extends(&sealed);
    assert_eq!(
        (
            released.len(),
            released.member_epoch,
            released.workspace_epoch
        ),
        (1, sealed.member_epoch + 1, sealed.workspace_epoch + 1)
    );
    let row = released.row(&id);
    assert_eq!(row.phase, "terminated");
    row.assert_operation("setup", sealed.member_epoch, Some("ready"));
    row.assert_operation("teardown", sealed.member_epoch, Some("failed"));
    row.assert_operation("teardown", released.member_epoch, Some("removed"));
    assert!(released.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), workspace_pid);
    assert!(!exited(&workspace));
    mark("d03e-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_{suite}_OK");
}
