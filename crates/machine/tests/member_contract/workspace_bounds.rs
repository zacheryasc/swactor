use std::io::Write as _;
use std::os::unix::fs::FileExt as _;

use rustix::fs as rfs;

use super::*;

pub(super) const HOST_FLOOR: u64 = 32 * 1024 * 1024;
const IMAGE_BYTES: u64 = IMAGE as u64;
const MIB: u64 = 1024 * 1024;
const PROBE_PATH: &str = "/workspace-fill";
const HOST_PROBE_PATH: &str = "/bin/swactor-workspace-fill";
const SENTINEL_BYTES: usize = 64 * 1024;

pub(super) async fn member(service: &Service, clock: &EngineHandle) {
    let primary = create(service, clock, "w02-primary").await;
    status(service, clock, primary, Phase::Running).await;
    let sibling = create(service, clock, "w02-sibling").await;
    status(service, clock, sibling, Phase::Running).await;
    mark(
        "w02-live",
        format!("{} {}", hex(&primary.0), hex(&sibling.0)),
    );
    wait_async(service, clock, primary, "w02-fill").await;

    let (out, err, end) = execute(service, clock, primary, &[PROBE_PATH, "fill"]).await;
    assert_eq!(
        end,
        ExecEnd::Exited(0),
        "fill stdout={out:?} stderr={err:?}"
    );
    assert!(err.is_empty(), "fill stderr={err:?}");
    let out = std::str::from_utf8(&out).unwrap();
    filled(out);
    mark("w02-full", out);

    assert_eq!(
        execute(service, clock, sibling, &[PROBE_PATH, "sentinel"]).await,
        (
            format!("sentinel {SENTINEL_BYTES}\n").into_bytes(),
            vec![],
            ExecEnd::Exited(0)
        )
    );
    status(service, clock, primary, Phase::Running).await;
    status(service, clock, sibling, Phase::Running).await;
    mark("w02-sibling-wrote", b"yes");
    wait_async(service, clock, primary, "w01-delete").await;
    assert_eq!(
        execute(service, clock, primary, &[PROBE_PATH, "delete"]).await,
        (b"deleted payload\n".to_vec(), vec![], ExecEnd::Exited(0))
    );
    status(service, clock, primary, Phase::Running).await;
    mark("w01-deleted", b"yes");
    wait_async(service, clock, primary, "w02-release-primary").await;
    terminate(service, clock, primary).await;
    mark("w02-primary-removed", b"yes");

    wait_async(service, clock, sibling, "w02-release-sibling").await;
    terminate(service, clock, sibling).await;
    mark("w02-removed", b"yes");
    wait_async(service, clock, sibling, "w02-observed").await;
}

fn filled(report: &str) -> u64 {
    let fields: Vec<_> = report.split_ascii_whitespace().collect();
    let ["ENOSPC", "write" | "fsync", bytes] = fields.as_slice() else {
        panic!("fill did not report ENOSPC: {report:?}");
    };
    let synced: u64 = bytes.parse().unwrap();
    assert!(
        (IMAGE_BYTES / 2..IMAGE_BYTES).contains(&synced),
        "fill did not approach the fixed image limit: {report}"
    );
    synced
}

fn pool_bytes(pool: &File) -> u64 {
    let space = rfs::fstatvfs(pool).unwrap();
    space.f_bavail.checked_mul(space.f_frsize).unwrap()
}

pub(super) fn image_funded(path: &Path) -> fs::Metadata {
    let output = checked(HOST_PROBE_PATH, &["image", path.to_str().unwrap()]);
    assert_eq!(output, format!("funded {IMAGE_BYTES}\n"));
    fs::metadata(path).unwrap()
}

fn device_id(device: u64) -> String {
    format!("{}:{}", rfs::major(device), rfs::minor(device))
}

pub(super) fn loop_row(id: &str, backing: &fs::Metadata) -> String {
    let target = Path::new(MOUNTS).join(id);
    let mounted = fs::metadata(&target).unwrap().dev();
    assert_eq!(
        rfs::major(mounted),
        7,
        "{target:?} is not mounted on a loop"
    );
    format!(
        "{} {} {}",
        device_id(mounted),
        backing.ino(),
        device_id(backing.dev())
    )
}

pub(super) fn assert_loops(rows: &[String]) {
    let inventory = checked(
        "/bin/losetup",
        &[
            "--list",
            "--noheadings",
            "--output",
            "MAJ:MIN,BACK-INO,BACK-MAJ:MIN",
        ],
    );
    let mut actual: Vec<_> = inventory
        .lines()
        .map(|line| line.split_ascii_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    actual.sort_unstable();
    let mut expected = rows.to_vec();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

fn assert_sibling_data(id: &str) {
    let path = Path::new(MOUNTS).join(id).join("data/sentinel");
    assert_eq!(fs::read(path).unwrap(), [0x5d; SENTINEL_BYTES].as_slice());
}

pub(super) fn controller(group: &Path) {
    let ids = marker("w02-live");
    let (primary, sibling) = ids.split_once(' ').unwrap();
    let ids = [primary, sibling];
    for id in ids {
        assert_eq!(hex(&instance(id).0), id);
        assert_eq!(ledger(id), ("running".into(), 1));
    }
    assert_ne!(primary, sibling);

    let pool_path = Path::new(POOL);
    let pool = File::open(pool_path).unwrap();
    let images = ids.map(|id| pool_path.join(format!("{id}.img")));
    let backing = images.each_ref().map(|image| image_funded(image.as_path()));
    assert_eq!(backing[0].dev(), pool.metadata().unwrap().dev());
    assert_eq!(backing[1].dev(), backing[0].dev());
    let loops = [
        loop_row(primary, &backing[0]),
        loop_row(sibling, &backing[1]),
    ];
    assert_loops(&loops);

    // Leave a small bounded margin above the configured floor during guest
    // writes. The already-funded images are the only backing for those writes.
    let before_pressure = pool_bytes(&pool);
    let reserve_bytes = before_pressure.checked_sub(HOST_FLOOR + 4 * MIB).unwrap();
    assert!(
        reserve_bytes > IMAGE_BYTES,
        "the fixture did not meaningfully constrain the pool"
    );
    let pressure = pool_path.join("w02-reservation");
    let reservation = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&pressure)
        .unwrap();
    rfs::fallocate(&reservation, rfs::FallocateFlags::empty(), 0, reserve_bytes).unwrap();
    reservation.sync_all().unwrap();
    drop(reservation);
    pool.sync_all().unwrap();
    let before_fill = pool_bytes(&pool);
    assert!(
        (HOST_FLOOR + MIB..=HOST_FLOOR + 4 * MIB).contains(&before_fill),
        "unexpected pool space after reservation: {before_fill}"
    );
    mark("w02-fill", b"yes");

    let report = marker("w02-full");
    let synced = filled(&report);
    let payload_path = Path::new(MOUNTS).join(primary).join("data/payload");
    let payload = File::open(&payload_path).unwrap();
    let meta = payload.metadata().unwrap();
    assert_eq!(meta.uid(), 1000);
    assert!(
        (synced..=IMAGE_BYTES).contains(&meta.len()),
        "unexpected full payload length: {meta:?}"
    );
    assert!(meta.blocks() * 512 >= synced);
    let inner = rfs::fstatvfs(&payload).unwrap();
    let guest_available = inner.f_bavail * inner.f_frsize;
    assert!(
        guest_available < MIB,
        "ENOSPC with {guest_available} bytes available inside the image"
    );
    for offset in [0, synced - 1] {
        let mut byte = [0];
        payload.read_exact_at(&mut byte, offset).unwrap();
        assert_eq!(byte, [0xa7]);
    }
    drop(payload);
    assert!(
        pool_bytes(&pool) >= HOST_FLOOR,
        "guest fill consumed the host floor"
    );

    marker("w02-sibling-wrote");
    assert_sibling_data(sibling);
    let sentinel = pool_path.join("w02-host-sentinel");
    let mut host = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&sentinel)
        .unwrap();
    host.write_all(&[0xe3; SENTINEL_BYTES]).unwrap();
    host.sync_all().unwrap();
    drop(host);
    pool.sync_all().unwrap();
    assert_eq!(
        fs::read(&sentinel).unwrap(),
        [0xe3; SENTINEL_BYTES].as_slice()
    );
    for (path, before) in images.iter().zip(&backing) {
        let after = image_funded(path);
        assert_eq!(
            (after.dev(), after.ino(), after.len()),
            (before.dev(), before.ino(), before.len())
        );
    }
    let after_fill = pool_bytes(&pool);
    assert!(
        after_fill >= HOST_FLOOR,
        "guest fill and sentinels consumed the host floor: {after_fill}"
    );
    assert_loops(&loops);

    // The real Exec is gated on the filled-image observations above. Its
    // terminal receipt follows unlink plus directory fsync inside the sandbox.
    mark("w01-delete", b"yes");
    marker("w01-deleted");
    absent(&payload_path);
    let data = File::open(payload_path.parent().unwrap()).unwrap();
    let guest_after_delete = pool_bytes(&data);
    drop(data);
    assert!(
        guest_after_delete >= synced,
        "deletion did not release guest blocks: {guest_after_delete}"
    );
    let after = image_funded(&images[0]);
    assert_eq!(
        (after.dev(), after.ino(), after.len()),
        (backing[0].dev(), backing[0].ino(), IMAGE_BYTES)
    );
    assert_eq!(ledger(primary), ("running".into(), 1));
    assert_loops(&loops);
    let after_delete = pool_bytes(&pool);
    assert!(
        after_delete >= HOST_FLOOR,
        "guest delete consumed the host floor: {after_delete}"
    );
    mark("w02-release-primary", b"yes");
    marker("w02-primary-removed");
    assert_removed(group, primary);
    assert_loops(&loops[1..]);
    assert_sibling_data(sibling);
    assert!(
        pool_bytes(&pool) >= after_delete + IMAGE_BYTES,
        "removing the image did not reclaim its backing"
    );
    println!(
        "W01 launched guest delete: available inside workspace {guest_available} -> {guest_after_delete} bytes; the same {IMAGE_BYTES}-byte image remained fully backed through fill and delete, then its loop, mount and backing were removed"
    );

    mark("w02-release-sibling", b"yes");
    marker("w02-removed");
    assert_removed(group, sibling);
    assert_loops(&[]);
    fs::remove_file(sentinel).unwrap();
    fs::remove_file(pressure).unwrap();
    pool.sync_all().unwrap();
    assert!(
        pool_bytes(&pool) >= before_pressure + 2 * IMAGE_BYTES,
        "storage stayed charged after both removals"
    );
    println!(
        "W02 {}; guest available {guest_available} bytes; pool available {before_fill} -> {after_fill} bytes (floor {HOST_FLOOR}); both sentinels synced and both images reclaimed",
        report.trim_end(),
    );
    mark("w02-observed", b"yes");
}

pub(super) async fn contention_member(service: &Service, clock: &EngineHandle) {
    let funded = create(service, clock, "w03-funded").await;
    status(service, clock, funded, Phase::Running).await;
    mark("w03-funded", hex(&funded.0));
    wait_async(service, clock, funded, "w03-pressure").await;
    let (left, right) = tokio::join!(
        create(service, clock, "w03-left"),
        create(service, clock, "w03-right"),
    );
    mark("w03-pending", format!("{} {}", hex(&left.0), hex(&right.0)));
    wait_async(service, clock, funded, "w03-resumed").await;
    let deadline = Instant::now() + LIMIT;
    let (winner, loser) = loop {
        let (a, b) = tokio::join!(
            service.describe(budget(clock), left).unwrap().receive(),
            service.describe(budget(clock), right).unwrap().receive(),
        );
        let a = a.unwrap().stored;
        let b = b.unwrap().stored;
        let outcome = match (a.instance.phase, b.instance.phase) {
            (Phase::Running, Phase::Terminated) => Some((a, b)),
            (Phase::Terminated, Phase::Running) => Some((b, a)),
            (Phase::Terminated, Phase::Terminated) => {
                panic!("both funded contenders failed: {a:?} {b:?}")
            }
            (Phase::Running, Phase::Running) => panic!("both contenders exceeded the pool floor"),
            _ => None,
        };
        if let Some(result) = outcome {
            break result;
        }
        assert!(
            Instant::now() < deadline,
            "funding contention did not settle"
        );
        tick(clock).await;
    };
    let (winner, loser_id) = (winner.instance.id, loser.instance.id);
    assert!(
        loser
            .startup_error
            .as_deref()
            .is_some_and(|reason| reason.contains("InsufficientSpace")),
        "{loser:?}"
    );
    assert_eq!(
        execute(service, clock, funded, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    mark(
        "w03-settled",
        format!("{} {}", hex(&winner.0), hex(&loser_id.0)),
    );
    wait_async(service, clock, funded, "w03-terminate").await;
    terminate(service, clock, winner).await;
    terminate(service, clock, funded).await;
    mark("w03-removed", b"yes");
    wait_async(service, clock, funded, "w03-observed").await;
}

pub(super) fn contention_controller(group: &Path) {
    let funded = marker("w03-funded");
    assert_eq!(ledger(&funded), ("running".into(), 1));
    let pool = File::open(POOL).unwrap();
    let path = Path::new(POOL).join("w03-host-reservation");
    let reserve = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    let target = HOST_FLOOR + IMAGE_BYTES + IMAGE_BYTES / 2;
    rfs::fallocate(
        &reserve,
        rfs::FallocateFlags::empty(),
        0,
        pool_bytes(&pool) - target,
    )
    .unwrap();
    reserve.sync_all().unwrap();
    drop(reserve);
    pool.sync_all().unwrap();
    let before = pool_bytes(&pool);
    assert!((HOST_FLOOR + IMAGE_BYTES..HOST_FLOOR + 2 * IMAGE_BYTES).contains(&before));

    let owner = super::saturation::pause_workspace();
    mark("w03-pressure", b"yes");
    let pending = marker("w03-pending");
    let contenders: Vec<_> = pending.split_whitespace().collect();
    assert_eq!(contenders.len(), 2);
    for id in &contenders {
        assert_eq!(ledger(id), ("pending".into(), 1));
        absent(&group.join(id));
        absent(&Path::new(POOL).join(format!("{id}.img")));
    }
    assert!(Path::new(POOL).join(format!("{funded}.img")).is_file());
    drop(owner);
    mark("w03-resumed", b"yes");

    let settled = marker("w03-settled");
    let (winner, loser) = settled.split_once(' ').unwrap();
    assert_ne!(winner, loser);
    for id in [winner, loser] {
        assert!(contenders.contains(&id));
    }
    assert_eq!(ledger(winner), ("running".into(), 1));
    assert_removed(group, loser);
    let after = pool_bytes(&pool);
    assert!((HOST_FLOOR..HOST_FLOOR + IMAGE_BYTES).contains(&after));
    let backed = [funded.as_str(), winner].map(|id| {
        let image = Path::new(POOL).join(format!("{id}.img"));
        loop_row(id, &image_funded(&image))
    });
    assert_loops(&backed);
    mark("w03-terminate", b"yes");
    marker("w03-removed");
    assert_removed(group, &funded);
    assert_removed(group, winner);
    assert_loops(&[]);
    fs::remove_file(path).unwrap();
    pool.sync_all().unwrap();
    println!(
        "W03 two durable Pending allocations raced near the host floor with one funded sibling; pool available {before} -> {after}; one funded, one InsufficientSpace and cleaned up; sibling executed"
    );
    mark("w03-observed", b"yes");
}
