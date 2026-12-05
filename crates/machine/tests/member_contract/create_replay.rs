use swactor_machine::protocol::workspace::JournalState;

use super::{
    workspace_bounds::{assert_loops, image_funded, loop_row},
    *,
};

const TOKEN: &str = "m05-replay";
const PHASES: [(Phase, &str); 4] = [
    (Phase::Pending, "pending"),
    (Phase::Running, "running"),
    (Phase::ShuttingDown, "shutting_down"),
    (Phase::Terminated, "terminated"),
];

fn key(phase: &str, barrier: &str) -> String {
    format!("m05-{phase}-{barrier}")
}

async fn check_phase(
    member: &Member,
    clock: &EngineHandle,
    id: InstanceId,
    (phase, name): (Phase, &str),
) {
    let service = member.service();
    status(service, clock, id, phase).await;
    let submit = |name, create| {
        service
            .create(budget(clock), token(name), create)
            .unwrap()
            .receive()
    };
    let assert_replay = |value: swactor_machine::service::Created| {
        assert_eq!(
            (value.instance_id, value.phase, value.replay),
            (id, phase, true)
        );
    };
    mark(&key(name, "withdrawn"), hex(&id.0));
    wait_async(service, clock, id, &key(name, "check-withdrawn")).await;
    assert!(matches!(
        submit("m05-not-admitted", request(RAM)).await,
        Err(ServiceError::Store(StoreError::Placement(
            swactor_machine::model::PlacementError::InsufficientCores
        )))
    ));
    assert_replay(submit(TOKEN, request(RAM)).await.unwrap());
    mark(&key(name, "withdrawn-checked"), b"replay");
    wait_async(service, clock, id, &key(name, "hide-rootfs")).await;
    let HostReadiness::Unready(reason) = member.refresh(budget(clock)).await.unwrap().readiness
    else {
        panic!("{name}: missing registered rootfs did not make the host unready");
    };
    assert!(reason.contains(ROOTFS), "{name}: {reason}");
    assert!(matches!(
        submit("m05-not-admitted", request(RAM)).await,
        Err(ServiceError::Store(StoreError::Unready))
    ));
    assert_replay(submit(TOKEN, request(RAM)).await.unwrap());
    for (root, cores, ram, workspace) in [
        (RootfsId("missing".into()), 1, RAM, IMAGE),
        (rootfs(), 2, RAM, IMAGE),
        (rootfs(), 1, RAM * 2, IMAGE),
        (rootfs(), 1, RAM, IMAGE + 4096),
    ] {
        let changed = CreateRequest::new(root, cores, ram, workspace).unwrap();
        assert!(matches!(
            submit(TOKEN, changed).await,
            Err(ServiceError::Store(StoreError::TokenConflict))
        ));
    }
    mark(&key(name, "checked"), &reason);
    wait_async(service, clock, id, &key(name, "restored")).await;
    if phase == Phase::Pending {
        // The controller just resumed Prepare. Its funding and loop locks can
        // legitimately make a concurrent readiness probe report Busy.
        status(service, clock, id, Phase::Running).await;
    }
    let restored = member.refresh(budget(clock)).await.unwrap().readiness;
    assert!(
        matches!(restored, HostReadiness::Ready(_)),
        "{name}: readiness after restore: {restored:?}"
    );
}

async fn wait_before_create(clock: &EngineHandle, barrier: &str) {
    let deadline = Instant::now() + LIMIT;
    while !fixture(barrier).is_file() {
        assert!(
            Instant::now() < deadline,
            "M05 barrier timed out: {barrier}"
        );
        tick(clock).await;
    }
}

pub(super) async fn member(member: &Member, clock: &EngineHandle, pool: WorkspacePoolId) {
    let service = member.service();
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
    let revision = service
        .put_offer(budget(clock), 0, offer)
        .unwrap()
        .receive()
        .await
        .unwrap();
    let wrong_root = CreateRequest::new(RootfsId("missing".into()), 1, RAM, IMAGE).unwrap();
    let submit = |request| {
        service
            .create(budget(clock), token(TOKEN), request)
            .unwrap()
    };
    mark("m05-offer-ready", revision.to_string());
    wait_before_create(clock, "m05-submit-refusal").await;
    assert!(matches!(
        submit(wrong_root).receive().await,
        Err(ServiceError::Store(StoreError::UnknownRootfs))
    ));
    mark("m05-initial-refusal", b"unknown-rootfs");
    wait_before_create(clock, "m05-submit-race").await;
    // Workspace is paused, so both response owners observe the same committed Pending row.
    let (a, b) = (submit(request(RAM)), submit(request(RAM)));
    let (a, b) = tokio::join!(a.receive(), b.receive());
    let (a, b) = (a.unwrap(), b.unwrap());
    let id = a.instance_id;
    assert_eq!(
        (a.phase, a.replay, b.phase, b.replay, b.instance_id),
        (Phase::Pending, false, Phase::Pending, true, id)
    );
    mark(
        "m05-race-checked",
        format!("{} accepted=pending replay=pending", hex(&id.0)),
    );
    assert_eq!(
        service
            .put_offer(budget(clock), revision, Offer::empty())
            .unwrap()
            .receive()
            .await
            .unwrap(),
        revision + 1
    );
    check_phase(member, clock, id, PHASES[0]).await;
    assert_eq!(
        execute(service, clock, id, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    check_phase(member, clock, id, PHASES[1]).await;
    assert_eq!(
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
    let deadline = Instant::now() + LIMIT;
    loop {
        let current = service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(current.stored.instance.phase, Phase::ShuttingDown);
        if current
            .stored
            .cleanup_error
            .is_some_and(|error| error.contains("Busy"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "M05 did not observe the pinned workspace cleanup error"
        );
        tick(clock).await;
    }
    check_phase(member, clock, id, PHASES[2]).await;
    terminate(service, clock, id).await;
    check_phase(member, clock, id, PHASES[3]).await;
    mark("m05-member-done", b"yes");
}

pub(super) fn controller() {
    require_guest(0);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m05\n"
    );
    install_fixture();
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"m05");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    assert_eq!(
        group,
        Path::new("/sys/fs/cgroup/system.slice").join(MACHINE)
    );
    assert_eq!(marker("m05-offer-ready"), "1");
    let member = sql();
    let workspace = Connection::open_with_flags(
        Path::new(WORKSPACE).join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let count = |db: &Connection, stmt| db.query_one(stmt, [], |r| r.get::<_, usize>(0)).unwrap();
    let revisions = || {
        member
            .query_one(
                "SELECT offer_revision, state_revision FROM metadata",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap()
    };
    let empty_ledger = || {
        assert_eq!(count(&member, "SELECT count(*) FROM instances"), 0);
        assert_eq!(count(&member, "SELECT count(*) FROM held_cpus"), 0);
        assert_eq!(count(&member, "SELECT count(*) FROM native_operations"), 0);
        assert_eq!(count(&workspace, "SELECT count(*) FROM instances"), 0);
        absent(&fixture("m05-launch-count"));
        assert_loops(&[]);
    };
    let before = revisions();
    empty_ledger();
    mark("m05-submit-refusal", b"yes");
    assert_eq!(marker("m05-initial-refusal"), "unknown-rootfs");
    assert_eq!(revisions(), before);
    empty_ledger();
    println!(
        "M05 initial token={TOKEN} refused=UnknownRootfs unchanged_revisions={before:?} instances=0 held_cpus=0 operations=0 workspace_rows=0 launches=0 loops=0"
    );
    let member_pid = pid(MACHINE);
    let baseline_sockets = super::saturation::socket_count(member_pid);
    let mut paused = Some(super::saturation::pause_workspace());
    let mut pinned = None;
    let mut identity = None;
    let mut backing_id = None;
    let mut winner = None;
    mark("m05-submit-race", b"yes");
    let race = marker("m05-race-checked");
    println!("M05 race token={TOKEN} {race}");
    for (phase, name) in PHASES {
        let id = marker(&key(name, "withdrawn"));
        assert_eq!(&*winner.get_or_insert_with(|| id.clone()), &id);
        assert_eq!(race, format!("{id} accepted=pending replay=pending"));
        let id_bytes = instance(&id).0;
        let immutable = || {
            member.query_one(
            "SELECT token, rootfs_id, lower(hex(rootfs_generation)), core_count, ram_bytes, workspace_bytes,
             lower(hex(cores)), lower(hex(pool)) FROM instances WHERE id = ?1",
            [id_bytes.as_slice()], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?, r.get::<_, i64>(4)?, r.get::<_, i64>(5)?, r.get::<_, String>(6)?, r.get::<_, String>(7)?)),
        ).unwrap()
        };
        let original = identity.get_or_insert_with(immutable);
        assert_eq!(
            (
                original.0.as_str(),
                original.1.as_str(),
                original.3,
                original.4,
                original.5
            ),
            (TOKEN, "fixture", 1, RAM as i64, IMAGE as i64)
        );
        assert_eq!(immutable(), *original);
        let operations = || {
            let mut statement = member.prepare(
                "SELECT kind, owner_epoch, sequence, settled FROM native_operations WHERE instance_id = ?1 ORDER BY sequence"
            ).unwrap();
            statement
                .query_map([id_bytes.as_slice()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, bool>(3)?,
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        let ops = operations();
        let epoch = ops[0].1;
        assert!(epoch > 0);
        let mut expected = vec![("setup".into(), epoch, 1, phase != Phase::Pending)];
        if matches!(phase, Phase::ShuttingDown | Phase::Terminated) {
            expected.push(("teardown".into(), epoch, 2, true));
        }
        if phase == Phase::Terminated {
            expected.push(("teardown".into(), epoch, 3, true));
        }
        assert_eq!(ops, expected);
        let before = revisions();
        assert_eq!(
            count(
                &member,
                "SELECT count(*) FROM offer WHERE length(cores) = 0 AND ram_bytes = 0 AND workspace_bytes = 0"
            ),
            1
        );
        if phase == Phase::Pending {
            // Setup opens the registered rootfs before requesting Prepare. Wait
            // for that pin before hiding the path from the readiness probe.
            wait(
                || {
                    (super::saturation::socket_count(member_pid) == baseline_sockets + 1)
                        .then_some(())
                },
                "M05 paused Prepare socket",
            );
        }
        mark(&key(name, "check-withdrawn"), b"yes");
        assert_eq!(marker(&key(name, "withdrawn-checked")), "replay");
        fs::rename(ROOTFS, "/state/m05-rootfs-away").unwrap();
        mark(&key(name, "hide-rootfs"), b"yes");
        let reason = marker(&key(name, "checked"));
        assert_eq!(revisions(), before);
        assert_eq!(operations(), ops);
        assert_eq!(immutable(), *original);
        let held = u32::from(phase != Phase::Terminated);
        assert_eq!(ledger(&id), (name.into(), held));
        assert_eq!(count(&member, "SELECT count(*) FROM instances"), 1);
        assert_eq!(
            count(&member, "SELECT count(*) FROM native_operations"),
            ops.len()
        );
        assert_eq!(
            count(&member, "SELECT count(*) FROM held_cpus"),
            held as usize
        );
        let prepared = phase != Phase::Pending;
        assert_eq!(
            count(&workspace, "SELECT count(*) FROM instances"),
            usize::from(prepared)
        );
        let image = Path::new(POOL).join(format!("{id}.img"));
        let mut native = None;
        if !prepared {
            absent(&image);
            absent(&fixture("m05-launch-count"));
            absent(&group.join(&id));
            assert_loops(&[]);
        } else {
            assert_eq!(read("m05-launch-count"), "launch\n");
            if phase == Phase::Terminated {
                assert_removed(&group, &id);
                assert_loops(&[]);
            } else {
                let backing = image_funded(&image);
                let observed = (backing.dev(), backing.ino(), backing.len());
                assert_eq!(*backing_id.get_or_insert(observed), observed);
                let binding = loop_row(&id, &backing);
                assert_loops(std::slice::from_ref(&binding));
                let events = if phase == Phase::Running {
                    let events = fs::read_to_string(group.join(&id).join("cgroup.events")).unwrap();
                    assert!(events.lines().any(|line| line == "populated 1"));
                    events
                } else {
                    absent(&group.join(&id));
                    String::new()
                };
                native = Some((observed, binding, events));
            }
            let journal = workspace
                .query_one(
                    "SELECT state, prepare_epoch, prepare_seq, remove_epoch, remove_seq
                 FROM instances WHERE instance = ?1",
                    [id_bytes.as_slice()],
                    |r| {
                        Ok((
                            r.get::<_, u8>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, Option<i64>>(3)?,
                            r.get::<_, Option<i64>>(4)?,
                        ))
                    },
                )
                .unwrap();
            let (state, removal) = match phase {
                Phase::Running => (JournalState::Prepared, (None, None)),
                Phase::ShuttingDown => (JournalState::Tombstoned, (Some(epoch), Some(2))),
                Phase::Terminated => (JournalState::Removed, (Some(epoch), Some(2))),
                Phase::Pending => unreachable!(),
            };
            assert_eq!(journal, (state as u8, epoch, 1, removal.0, removal.1));
            println!(
                "M05 journal phase={name} id={id} state={state:?} prepare_epoch={epoch} prepare_seq=1 remove={removal:?}"
            );
        }
        println!(
            "M05 phase={name} id={id} held={held} revisions={before:?} operations={ops:?} launches={} native={native:?} withdrawn=InsufficientCores replay_withdrawn=true unready=Unready replay_unready=true conflicts=rootfs,cores,ram,workspace readiness={reason:?} unchanged_sql={original:?}",
            usize::from(prepared)
        );
        fs::rename("/state/m05-rootfs-away", ROOTFS).unwrap();
        match phase {
            Phase::Pending => drop(paused.take()),
            Phase::Running => {
                pinned = Some(File::open(Path::new(MOUNTS).join(&id).join("data")).unwrap())
            }
            Phase::ShuttingDown => drop(pinned.take()),
            Phase::Terminated => (),
        }
        mark(&key(name, "restored"), b"yes");
    }
    marker("m05-member-done");
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M05_OK");
}
