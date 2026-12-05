use super::*;

const TOKEN: &str = "d06-retained";
const SAVED: &str = "/state/fixture/d06-ledger.sqlite3";
const V1_COMMAND: [&str; 4] = [
    "--reuid=1000",
    "--regid=1000",
    "--clear-groups",
    "/bin/swactor-machine-ledger-v1",
];

pub(super) fn is_refusal(phase: &str) -> bool {
    phase.starts_with("d06-refuse-")
}

pub(super) fn binding(phase: &str) -> StoreId {
    let bound = store();
    if phase == "d06-refuse-foreign" {
        let mut foreign = *bound.as_bytes();
        foreign[0] ^= 1;
        StoreId::from_bytes(foreign)
    } else {
        bound
    }
}

pub(super) fn refused(
    phase: &str,
    result: Result<Member, swactor_machine::linux::host::Diagnostic>,
) {
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("D06 {phase} unexpectedly returned a live member"),
    };
    let expected = match phase {
        "d06-refuse-missing" => &["ledger or state directory is missing"][..],
        "d06-refuse-corrupt" => &["file is not a database"],
        "d06-refuse-truncated" => &["database disk image is malformed", "file is not a database"],
        "d06-refuse-foreign" => &["ledger application or store UUID does not match"],
        "d06-refuse-future" => &["ledger schema version 4 is unsupported"],
        _ => panic!("unknown D06 refusal {phase}"),
    };
    assert_eq!(error.component, "ledger");
    assert!(
        expected.iter().any(|reason| error.detail.contains(reason)),
        "D06 {phase}: {error}"
    );
    mark("d06-refusal", error.to_string());
}

pub(super) fn checkpoint() {
    require_guest(1000);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d06\n"
    );
    let db = Connection::open_with_flags(DB, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    let result: (i32, i32, i32) = db
        .query_one("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(result, (0, 0, 0));
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recovering: bool,
) {
    let (epoch, policy) = ready(service).await;
    if recovering {
        let id = instance(&read("d06-live"));
        status(service, clock, id, Phase::Terminated).await;
        let replay = service
            .create(budget(clock), token(TOKEN), request(RAM))
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(
            (replay.instance_id, replay.replay, replay.phase),
            (id, true, Phase::Terminated)
        );
        mark("d06-recovered", epoch.to_string());
        wait_async(service, clock, id, "d06-observed").await;
        return;
    }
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
    assert_eq!(
        execute(service, clock, id, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark("d06-live", hex(&id.0));
    // The controller kills the real systemd member; its workspace must survive.
    std::future::pending::<()>().await;
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d06\n"
    );
    let control =
        command_output(Command::new("/bin/setpriv").args(V1_COMMAND).arg("control")).unwrap();
    assert!(control.status.success(), "{control:?}");
    let control = String::from_utf8(control.stdout).unwrap();
    let v1 = Connection::open_with_flags(
        "/state/fixture/ledger-v1-control/ledger.sqlite3",
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let version = v1
        .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
        .unwrap();
    let (uuid, epoch, offer, revision): (String, i64, i64, i64) = v1.query_one(
        "SELECT lower(hex(store_uuid)), owner_epoch, offer_revision, state_revision FROM metadata",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).unwrap();
    assert_eq!((version, epoch, offer, revision), (1, 2, 0, 0));
    assert_eq!(
        control.trim(),
        format!("D06 v1 control: uuid={uuid} epoch=1->2")
    );
    println!("{}", control.trim());
    drop(v1);
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"d06-create");
    systemctl(&["start", MACHINE]);
    let member = watch_pid(pid(MACHINE));
    let owner = pid(OWNER);
    let group = PathBuf::from(marker("unit-cgroup"));
    let id = marker("d06-live");
    let mut current = native_oracle::d06_snapshot(&group, "running");
    let row = current.row(&id);
    assert_eq!(row.phase, "running");
    assert!(row.leaf && row.image && row.mount && row.loop_attached);
    assert_eq!(row.exec_count.as_deref(), Some(b"x".as_slice()));
    assert_eq!(current.len(), 1);
    let tree: Vec<_> = pids(&group.join(&id)).into_iter().map(watch_pid).collect();
    assert!(!tree.is_empty());
    d10::cut_unit(MACHINE, &member, &tree);
    current.assert_d06_storage_retained(&group, &id, "after-member-death");
    assert_eq!(ledger(&id), ("running".into(), 1));
    let db = sql();
    let version = db
        .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
        .unwrap();
    assert_eq!(version, 3);
    let ready: u32 = db.query_one(
        "SELECT count(*) FROM operation_results WHERE instance_id=?1 AND sequence=1 AND outcome='ready'
         AND cgroup IS NOT NULL AND workspace IS NOT NULL",
        [instance(&id).0.as_slice()], |r| r.get(0),
    ).unwrap();
    assert_eq!(
        ready, 1,
        "current member must have generated a real v3 readiness receipt"
    );
    drop(db);

    // Preserve the confirmed ledger inode and checkpoint its WAL as the member UID
    // before offering damaged copies to the replacement. No native effects run here.
    checked(
        "/bin/setpriv",
        &[
            "--reuid=1000",
            "--regid=1000",
            "--clear-groups",
            "/bin/member_contract",
            "--ignored",
            "--exact",
            "systemd_d06_checkpoint",
        ],
    );
    let sidecars = [
        "ledger.sqlite3-wal",
        "ledger.sqlite3-shm",
        "ledger.sqlite3-journal",
    ];
    for name in sidecars {
        absent(&Path::new(LEDGER).join(name));
    }
    let original = fs::read(DB).unwrap();
    let original_inode = fs::metadata(DB).unwrap().ino();

    // Open the original current writer's database, not a copy with a patched
    // header. The earlier reader has no member/launcher integration.
    let refusal = command_output(
        Command::new("/bin/setpriv")
            .args(V1_COMMAND)
            .arg("open-current"),
    )
    .unwrap();
    assert_eq!(refusal.status.code(), Some(1), "{refusal:?}");
    assert!(refusal.stdout.is_empty(), "{refusal:?}");
    let error = String::from_utf8(refusal.stderr).unwrap();
    assert_eq!(error.trim(), "ledger schema version 3 is unsupported");
    assert_eq!(fs::read(DB).unwrap(), original);
    assert_eq!(fs::metadata(DB).unwrap().ino(), original_inode);
    for name in sidecars {
        absent(&Path::new(LEDGER).join(name));
    }
    assert_eq!(pid(OWNER), owner);
    current.assert_d06_storage_retained(&group, &id, "historical-v1-reader-refusal");
    assert_eq!(read("d06-launch-count"), "launch\n");
    println!(
        "D06 PASS historical v1 reader refused production v{version}: {:?}; original inode={original_inode}, bytes and native identities unchanged, launches=1",
        error.trim()
    );

    fs::rename(DB, SAVED).unwrap();
    fs::remove_file(fixture("unit-cgroup")).unwrap();

    for case in ["missing", "corrupt", "truncated", "foreign", "future"] {
        let damaged = match case {
            "missing" => None,
            "corrupt" => Some(&[0xff; 4096][..]),
            "truncated" => Some(&original[..128]),
            _ => Some(original.as_slice()),
        };
        let expected = damaged.map(|contents| {
            fs::write(DB, contents).unwrap();
            fs::set_permissions(DB, Permissions::from_mode(0o600)).unwrap();
            if case == "future" {
                let db =
                    Connection::open_with_flags(DB, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
                db.pragma_update(None, "user_version", 4).unwrap();
            }
            std::os::unix::fs::chown(DB, Some(1000), Some(1000)).unwrap();
            (fs::read(DB).unwrap(), fs::metadata(DB).unwrap().ino())
        });
        mark("scenario", format!("d06-refuse-{case}"));
        systemctl(&["start", MACHINE]);
        let error = marker("d06-refusal");
        systemctl(&["stop", MACHINE]);
        fs::remove_file(fixture("d06-refusal")).unwrap();
        absent(&fixture("unit-cgroup"));
        assert_eq!(pid(OWNER), owner);
        current.assert_d06_storage_retained(&group, &id, case);
        if let Some((bytes, ino)) = expected {
            assert_eq!(fs::read(DB).unwrap(), bytes);
            assert_eq!(fs::metadata(DB).unwrap().ino(), ino);
            fs::remove_file(DB).unwrap();
        } else {
            absent(Path::new(DB));
        }
        for name in sidecars {
            absent(&Path::new(LEDGER).join(name));
        }
        assert_eq!(fs::metadata(SAVED).unwrap().ino(), original_inode);
        assert_eq!(fs::read(SAVED).unwrap(), original);
        assert_eq!(read("d06-launch-count"), "launch\n");
        println!(
            "D06 PASS case={case} error={error:?} original_inode={original_inode} native_identity_unchanged launches=1"
        );
    }

    fs::rename(SAVED, DB).unwrap();
    let restored = native_oracle::d06_snapshot(&group, "restored-before-start");
    restored.assert_extends(&current);
    assert_eq!(
        (restored.member_epoch, restored.state_revision),
        (current.member_epoch, current.state_revision)
    );
    assert_eq!(restored.row(&id).phase, "running");
    mark("scenario", b"d06-recover");
    systemctl(&["start", MACHINE]);
    let epoch: i64 = marker("d06-recovered").parse().unwrap();
    let recovered = native_oracle::d06_snapshot(&group, "recovered");
    recovered.assert_extends(&restored);
    assert_eq!(epoch, restored.member_epoch + 1);
    assert_eq!((recovered.workspace_epoch, recovered.len()), (epoch, 1));
    assert!(recovered.native_empty());
    assert_removed(&group, &id);
    assert_eq!(pid(OWNER), owner);
    assert_eq!(read("d06-launch-count"), "launch\n");
    mark("d06-observed", b"yes");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_D06_OK");
}
