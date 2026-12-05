use std::os::fd::AsRawFd;

use swactor_machine::model::PlacementError;
use swactor_machine::protocol::workspace::{FailureCode, JournalState};

use super::{
    workspace_bounds::{assert_loops, image_funded, loop_row},
    *,
};

const CASES: [&str; 3] = ["backing", "mount", "pool"];
const SENTINEL: &[u8] = b"fixture replacement: keep these bytes\n";

fn key(case: &str, barrier: &str) -> String {
    format!("w07-{case}-{barrier}")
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
    service
        .put_offer(budget(clock), 0, offer)
        .unwrap()
        .receive()
        .await
        .unwrap();
    for case in CASES {
        let id = create(service, clock, case).await;
        let original = status(service, clock, id, Phase::Running)
            .await
            .stored
            .instance;
        assert_eq!(
            execute(service, clock, id, &[PROBE, "127"]).await.2,
            ExecEnd::Exited(127)
        );
        mark(&key(case, "running"), hex(&id.0));
        wait_async(service, clock, id, &key(case, "replaced")).await;
        if case == "pool" {
            let HostReadiness::Unready(reason) =
                member.refresh(budget(clock)).await.unwrap().readiness
            else {
                panic!("replacement pool was offered as ready");
            };
            assert!(
                reason.contains("registered pool or workspace mount namespace changed"),
                "{reason}"
            );
            mark("w07-pool-unready", reason);
        }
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
        let failure = loop {
            let held = service
                .describe(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap();
            assert_eq!(held.stored.instance.phase, Phase::ShuttingDown);
            assert_eq!(held.stored.instance.allocation, original.allocation);
            if let Some(error) = held.stored.cleanup_error {
                assert!(error.contains("OwnershipMismatch"), "{case}: {error}");
                break error;
            }
            assert!(
                Instant::now() < deadline,
                "{case}: cleanup did not report the replacement"
            );
            tick(clock).await;
        };
        mark(&key(case, "held"), failure);
        wait_async(service, clock, id, &key(case, "replay")).await;
        let replay = service
            .create(budget(clock), token(case), request(RAM))
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(
            (replay.instance_id, replay.phase, replay.replay),
            (id, Phase::ShuttingDown, true)
        );
        let fresh = service
            .create(budget(clock), token("w07-fresh"), request(RAM))
            .unwrap()
            .receive()
            .await;
        if case == "pool" {
            assert!(matches!(
                fresh,
                Err(ServiceError::Store(StoreError::Unready))
            ));
        } else {
            assert!(matches!(
                fresh,
                Err(ServiceError::Store(StoreError::Placement(
                    PlacementError::InsufficientCores
                )))
            ));
        }
        mark(&key(case, "replayed"), hex(&replay.instance_id.0));
        wait_async(service, clock, id, &key(case, "restored")).await;
        if case == "pool" {
            assert!(matches!(
                member.refresh(budget(clock)).await.unwrap().readiness,
                HostReadiness::Ready(_)
            ));
        }
        terminate(service, clock, id).await;
        mark(&key(case, "removed"), b"yes");
        wait_async(service, clock, id, &key(case, "observed")).await;
    }
}

fn mount_id(path: &Path, flag: rustix::fs::StatxFlags) -> u64 {
    use rustix::fs::{AtFlags, CWD, statx};
    let stat = statx(CWD, path, AtFlags::SYMLINK_NOFOLLOW, flag).unwrap();
    assert_ne!(stat.stx_mask & flag.bits(), 0);
    stat.stx_mnt_id
}

const UNIQUE_MOUNT: rustix::fs::StatxFlags =
    rustix::fs::StatxFlags::from_bits_retain(libc::STATX_MNT_ID_UNIQUE);

// Only unmount the positively identified fixture bind, even on panic.
struct Bind<'a> {
    target: &'a Path,
    id: u64,
}
impl Drop for Bind<'_> {
    fn drop(&mut self) {
        use rustix::fs::{AtFlags, CWD, statx};
        if statx(CWD, self.target, AtFlags::SYMLINK_NOFOLLOW, UNIQUE_MOUNT).is_ok_and(|stat| {
            stat.stx_mask & UNIQUE_MOUNT.bits() != 0 && stat.stx_mnt_id == self.id
        }) {
            let _ = command_output(Command::new("/bin/busybox").arg("umount").arg(self.target));
        }
    }
}

pub(super) fn controller() {
    require_guest(0);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "w07\n"
    );
    install_fixture();
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    let source = Path::new("/state/w07-replacement");
    fs::create_dir(source).unwrap();
    fs::write(source.join("sentinel"), SENTINEL).unwrap();
    let pool = File::open(POOL).unwrap();
    let pinned_pool = PathBuf::from(format!(
        "/proc/{}/fd/{}",
        std::process::id(),
        pool.as_raw_fd()
    ));
    mark("scenario", b"w07");
    systemctl(&["start", MACHINE]);
    let owner = pid(OWNER);
    let member_pid = pid(MACHINE);
    let group = PathBuf::from(marker("unit-cgroup"));
    let member = sql();
    let workspace = Connection::open_with_flags(
        Path::new(WORKSPACE).join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    for (round, case) in CASES.into_iter().enumerate() {
        let id = marker(&key(case, "running"));
        let id_bytes = instance(&id).0;
        let allocation = || {
            member.query_one(
            "SELECT token, rootfs_id, lower(hex(rootfs_generation)), core_count, ram_bytes, workspace_bytes,
                lower(hex(cores)), lower(hex(pool)) FROM instances WHERE id=?1", [id_bytes.as_slice()],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?, r.get::<_, i64>(5)?, r.get::<_, String>(6)?, r.get::<_, String>(7)?)),
        ).unwrap()
        };
        let saved = allocation();
        assert_eq!(
            (saved.0.as_str(), saved.3, saved.4, saved.5),
            (case, 1, RAM as i64, IMAGE as i64)
        );
        let held_cpu = || {
            member
                .query_one(
                    "SELECT cpu FROM held_cpus WHERE instance_id=?1",
                    [id_bytes.as_slice()],
                    |r| r.get::<_, u32>(0),
                )
                .unwrap()
        };
        assert_eq!(ledger(&id), ("running".into(), 1));
        let cpu = held_cpu();
        let image = Path::new(POOL).join(format!("{id}.img"));
        let target = Path::new(MOUNTS).join(&id);
        let backing = image_funded(&image);
        let binding = loop_row(&id, &backing);
        assert_loops(std::slice::from_ref(&binding));
        let guest_mount = mount_id(&target, rustix::fs::StatxFlags::MNT_ID);
        let guest_unique = mount_id(&target, UNIQUE_MOUNT);
        let pool_unique = mount_id(Path::new(POOL), UNIQUE_MOUNT);
        let journal = || {
            workspace.query_one(
            "SELECT state, prepare_epoch, prepare_seq, image_inode, lower(hex(filesystem_uuid)), mount_id,
                remove_epoch, remove_seq, r.failure FROM instances LEFT JOIN remove_progress r USING(instance)
                WHERE instance=?1", [id_bytes.as_slice()],
            |r| Ok((r.get::<_, u8>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?, r.get::<_, u64>(3)?,
                r.get::<_, String>(4)?, r.get::<_, u64>(5)?, r.get::<_, Option<i64>>(6)?, r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<u8>>(8)?)),
        ).unwrap()
        };
        let prepared = journal();
        assert_eq!(
            (prepared.0, prepared.2, prepared.3, prepared.5),
            (JournalState::Prepared as u8, 1, backing.ino(), guest_unique)
        );
        assert_eq!(read("w07-launch-count"), "launch\n".repeat(round + 1));
        println!(
            "W07 running case={case} id={id} cpu={cpu} allocation={saved:?} journal={prepared:?} backing_dev={} loop={binding:?}",
            backing.dev()
        );

        let displaced = image.with_extension("w07-owned");
        let mut bind = None;
        let (sentinel, original_image) = match case {
            "backing" => {
                fs::rename(&image, &displaced).unwrap();
                fs::write(&image, SENTINEL).unwrap();
                fs::set_permissions(&image, Permissions::from_mode(0o600)).unwrap();
                (image.clone(), displaced.clone())
            }
            "mount" | "pool" => {
                let destination = if case == "mount" {
                    &target
                } else {
                    Path::new(POOL)
                };
                checked(
                    "/bin/busybox",
                    &[
                        "mount",
                        "-o",
                        "bind",
                        source.to_str().unwrap(),
                        destination.to_str().unwrap(),
                    ],
                );
                let active = mount_id(destination, UNIQUE_MOUNT);
                assert_ne!(
                    active,
                    if case == "mount" {
                        guest_unique
                    } else {
                        pool_unique
                    }
                );
                bind = Some(Bind {
                    target: destination,
                    id: active,
                });
                (
                    destination.join("sentinel"),
                    pinned_pool.join(image.file_name().unwrap()),
                )
            }
            _ => unreachable!(),
        };
        let witness = || {
            assert_eq!(fs::read(&sentinel).unwrap(), SENTINEL);
            let stat = fs::metadata(&sentinel).unwrap();
            (stat.dev(), stat.ino(), mount_id(&sentinel, UNIQUE_MOUNT))
        };
        let replacement = witness();
        assert_ne!(
            (replacement.0, replacement.1),
            (backing.dev(), backing.ino())
        );
        mark(&key(case, "replaced"), b"yes");
        let failure = marker(&key(case, "held"));
        if case == "pool" {
            println!(
                "W07 pool refresh refused replacement: {}",
                marker("w07-pool-unready")
            );
        }
        let inspect = || {
            assert_eq!(allocation(), saved);
            assert_eq!(ledger(&id), ("shutting_down".into(), 1));
            assert_eq!(held_cpu(), cpu);
            let observed = journal();
            assert_eq!(
                observed,
                (
                    JournalState::Tombstoned as u8,
                    prepared.1,
                    1,
                    backing.ino(),
                    prepared.4.clone(),
                    guest_unique,
                    Some(prepared.1),
                    Some(2),
                    Some(FailureCode::OwnershipMismatch as u8)
                )
            );
            assert_eq!(witness(), replacement);
            let still_owned = image_funded(&original_image);
            assert_eq!(
                (still_owned.dev(), still_owned.ino()),
                (backing.dev(), backing.ino())
            );
            assert!(
                fs::read_to_string("/proc/self/mountinfo")
                    .unwrap()
                    .lines()
                    .any(|line| {
                        let mut fields = line.split_ascii_whitespace();
                        fields.next().and_then(|id| id.parse::<u64>().ok()) == Some(guest_mount)
                            && fields.nth(3) == target.to_str()
                    }),
                "owned mount disappeared behind replacement"
            );
            assert_loops(std::slice::from_ref(&binding));
            absent(&group.join(&id));
            assert_eq!(read("w07-launch-count"), "launch\n".repeat(round + 1));
            let ledger_state = member.query_one(
                "SELECT state_revision,(SELECT count(*) FROM instances),(SELECT count(*) FROM native_operations WHERE instance_id=?1) FROM metadata",
                [id_bytes.as_slice()], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, usize>(1)?, r.get::<_, usize>(2)?)),
            ).unwrap();
            assert_eq!((ledger_state.1, ledger_state.2), (round + 1, 2));
            (observed, ledger_state.0)
        };
        let held = inspect();
        mark(&key(case, "replay"), b"yes");
        assert_eq!(marker(&key(case, "replayed")), id);
        assert_eq!(inspect(), held);
        println!(
            "W07 held case={case} id={id} cpu={cpu} ram={} bytes={} revision={} journal={:?} foreign={replacement:?} owned_mount={guest_mount} loop={binding:?} launches={} replay=same-instance fresh=refused failure={failure:?}",
            saved.4,
            saved.5,
            held.1,
            held.0,
            round + 1
        );

        if case == "backing" {
            fs::remove_file(&sentinel).unwrap();
            fs::rename(&displaced, &image).unwrap();
        } else {
            let fault = bind.take().unwrap();
            checked("/bin/busybox", &["umount", fault.target.to_str().unwrap()]);
            assert_ne!(mount_id(fault.target, UNIQUE_MOUNT), fault.id);
            drop(fault);
            assert_eq!(fs::read(source.join("sentinel")).unwrap(), SENTINEL);
        }
        assert_eq!(mount_id(&target, UNIQUE_MOUNT), guest_unique);
        assert_eq!(mount_id(Path::new(POOL), UNIQUE_MOUNT), pool_unique);
        mark(&key(case, "restored"), b"yes");
        marker(&key(case, "removed"));
        assert_removed(&group, &id);
        assert_loops(&[]);
        assert_eq!(allocation(), saved);
        assert_eq!(journal().0, JournalState::Removed as u8);
        assert_eq!(read("w07-launch-count"), "launch\n".repeat(round + 1));
        assert_eq!((pid(MACHINE), pid(OWNER)), (member_pid, owner));
        println!(
            "W07 released case={case} id={id} held=0 journal={:?} loops=0 launches={}",
            journal(),
            round + 1
        );
        mark(&key(case, "observed"), b"yes");
    }
    systemctl(&["stop", MACHINE, OWNER]);
    println!("SWACTOR_W07_OK");
}
