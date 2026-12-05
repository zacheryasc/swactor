use swactor_machine::model::PlacementError;
use swactor_machine::protocol::workspace::JournalState;

use super::{
    workspace_bounds::{assert_loops, image_funded, loop_row},
    *,
};

const CASES: [(&str, usize, i128, i128, PlacementError); 3] = [
    (
        "cores",
        1,
        2 * RAM,
        2 * IMAGE,
        PlacementError::InsufficientCores,
    ),
    ("ram", 2, RAM, 2 * IMAGE, PlacementError::InsufficientRam),
    (
        "workspace",
        2,
        2 * RAM,
        IMAGE,
        PlacementError::InsufficientWorkspace,
    ),
];
const ORDERS: [[&str; 2]; 2] = [["left", "right"], ["right", "left"]];
const LAUNCHES: &str = "m04-launch-count";

fn round_key(resource: &str, first: &str) -> String {
    format!("m04-{resource}-{first}-first")
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let (_, policy) = ready(service).await;
    let cores: Vec<_> = policy
        .capacity
        .topology
        .cores()
        .iter()
        .filter(|c| c.eligible)
        .take(2)
        .map(|c| c.identity.clone())
        .collect();
    assert_eq!(cores.len(), 2);
    let mut revision = 0;
    for (resource, count, ram, workspace, expected) in CASES {
        for [first, second] in ORDERS {
            let key = round_key(resource, first);
            let offer = Offer::new(
                cores[..count].to_vec(),
                Bytes::new(ram).unwrap(),
                Bytes::new(workspace).unwrap(),
                pool.clone(),
            )
            .unwrap();
            revision = service
                .put_offer(budget(clock), revision, offer)
                .unwrap()
                .receive()
                .await
                .unwrap();
            let submit = |side| {
                service
                    .create(budget(clock), token(&format!("{key}-{side}")), request(RAM))
                    .unwrap()
            };
            // Retain both response owners and submit the second before observing
            // either result. Reverse the ordered mailbox inputs on the next run.
            let (first_reply, second_reply) = (submit(first), submit(second));
            let (winner, loser) = tokio::join!(first_reply.receive(), second_reply.receive());
            let winner = winner.unwrap();
            assert!(!winner.replay && winner.phase == Phase::Pending);
            assert!(
                matches!(loser, Err(ServiceError::Store(StoreError::Placement(actual))) if actual == expected),
                "{key}: wrong losing decision: {loser:?}"
            );
            let id = winner.instance_id;
            status(service, clock, id, Phase::Running).await;
            assert_eq!(
                execute(service, clock, id, &[PROBE, "127"]).await.2,
                ExecEnd::Exited(127)
            );
            mark(&format!("{key}-running"), hex(&id.0));
            wait_async(service, clock, id, &format!("{key}-terminate")).await;
            terminate(service, clock, id).await;
            mark(&format!("{key}-removed"), b"yes");
            wait_async(service, clock, id, &format!("{key}-observed")).await;
        }
    }
}

pub(super) fn controller() {
    require_guest(0);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "m04\n"
    );
    install_fixture();
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    mark("scenario", b"m04");
    systemctl(&["start", MACHINE]);
    let group = Path::new("/sys/fs/cgroup/system.slice").join(MACHINE);
    assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
    let member = sql();
    let workspace = Connection::open_with_flags(
        Path::new(WORKSPACE).join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let count = |db: &Connection, stmt| db.query_one(stmt, [], |r| r.get::<_, usize>(0)).unwrap();
    let mut rounds = 0;
    for (resource, _, _, _, error) in CASES {
        for [first, second] in ORDERS {
            let key = round_key(resource, first);
            let id = marker(&format!("{key}-running"));
            rounds += 1;
            let want_winner = format!("{key}-{first}");
            let want_loser = format!("{key}-{second}");
            let accepted = member.query_one(
                "SELECT token, phase, ram_bytes, workspace_bytes FROM instances WHERE lower(hex(id)) = ?1",
                [&id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?)),
            ).unwrap();
            assert_eq!(
                accepted,
                (want_winner, "running".into(), RAM as i64, IMAGE as i64)
            );
            let loser_rows = member
                .query_one(
                    "SELECT count(*) FROM instances WHERE token = ?1",
                    [&want_loser],
                    |r| r.get::<_, usize>(0),
                )
                .unwrap();
            assert_eq!(loser_rows, 0);
            assert_eq!(count(&member, "SELECT count(*) FROM instances"), rounds);
            assert_eq!(
                count(
                    &member,
                    "SELECT count(*) FROM native_operations WHERE kind = 'setup'"
                ),
                rounds
            );
            assert_eq!(count(&member, "SELECT count(*) FROM held_cpus"), 1);
            let held = member
                .query_one(
                    "SELECT lower(hex(instance_id)), cpu FROM held_cpus",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
                )
                .unwrap();
            assert_eq!(held, (id.clone(), 0));
            let (epoch, sequence, settled) = member.query_one(
                "SELECT owner_epoch, sequence, settled FROM native_operations WHERE instance_id = ?1 AND kind = 'setup'",
                [instance(&id).0.as_slice()], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, bool>(2)?)),
            ).unwrap();
            assert!(epoch > 0 && sequence == 1 && settled);
            let leaf = group.join(&id);
            let cpuset = fs::read_to_string(leaf.join("cpuset.cpus.effective")).unwrap();
            assert_eq!(cpuset.trim(), "0");
            let events = fs::read_to_string(leaf.join("cgroup.events")).unwrap();
            assert!(events.lines().any(|line| line == "populated 1"));
            assert_eq!(count(&workspace, "SELECT count(*) FROM instances"), rounds);
            let (state, image_bytes, prepare_epoch, prepare_seq, image_inode, filesystem_uuid, mount_id) = workspace.query_one(
                "SELECT state, image_bytes, prepare_epoch, prepare_seq, image_inode, lower(hex(filesystem_uuid)), mount_id
                 FROM instances WHERE lower(hex(instance)) = ?1",
                [&id], |r| Ok((r.get::<_, u8>(0)?, r.get::<_, u64>(1)?, r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?, r.get::<_, u64>(4)?, r.get::<_, String>(5)?, r.get::<_, u64>(6)?)),
            ).unwrap();
            assert_eq!(
                (state, image_bytes, prepare_epoch, prepare_seq),
                (JournalState::Prepared as u8, IMAGE as u64, epoch, sequence)
            );
            let image = Path::new(POOL).join(format!("{id}.img"));
            let pool_images = fs::read_dir(POOL)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.file_name().unwrap() != "lost+found")
                .collect::<Vec<_>>();
            assert_eq!(pool_images.as_slice(), std::slice::from_ref(&image));
            let backing = image_funded(&image);
            assert_eq!((backing.ino(), backing.len()), (image_inode, image_bytes));
            let loop_binding = loop_row(&id, &backing);
            assert_loops(std::slice::from_ref(&loop_binding));
            let launches = read(LAUNCHES);
            assert_eq!(launches, "launch\n".repeat(rounds));
            // The serial log is retained outside QEMU after fixture disks are destroyed.
            println!(
                "M04 snapshot stage=running round={key} id={id} instance_sql={accepted:?} loser_token={want_loser} loser_rows={loser_rows} refusal={error:?} held_sql={held:?} setup_epoch={epoch} setup_seq={sequence} setup_settled={settled} workspace_state={state} prepare_epoch={prepare_epoch} prepare_seq={prepare_seq} backing_dev={} backing_inode={image_inode} backing_bytes={image_bytes} filesystem_uuid={filesystem_uuid} mount_id={mount_id} loop_binding={loop_binding:?} effective_cpus={} events={events:?} cumulative_launches={}",
                backing.dev(),
                cpuset.trim(),
                launches.lines().count()
            );

            mark(&format!("{key}-terminate"), b"yes");
            marker(&format!("{key}-removed"));
            assert_removed(&group, &id);
            assert_loops(&[]);
            assert_eq!(count(&workspace, "SELECT count(*) FROM instances"), rounds);
            assert_eq!(read(LAUNCHES), "launch\n".repeat(rounds));
            let (state, remove_epoch, remove_seq) = workspace.query_one(
                "SELECT state, remove_epoch, remove_seq FROM instances WHERE lower(hex(instance)) = ?1",
                [&id], |r| Ok((r.get::<_, u8>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
            ).unwrap();
            assert_eq!(
                (state, remove_epoch, remove_seq),
                (JournalState::Removed as u8, epoch, sequence + 1)
            );
            println!(
                "M04 snapshot stage=released round={key} id={id} phase=terminated held_cpus=0 workspace_state={state} remove_epoch={remove_epoch} remove_seq={remove_seq} leaf=absent mount=absent backing=absent loops=0 cumulative_launches={rounds}"
            );
            println!(
                "M04 {resource}: {first} won, {second} refused with {error:?}; exactly one setup, image and launch; verified removal"
            );
            mark(&format!("{key}-observed"), b"yes");
        }
    }
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_M04_OK");
}
