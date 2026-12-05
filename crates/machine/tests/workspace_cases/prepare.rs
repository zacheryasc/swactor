use std::os::{fd::AsRawFd, unix::fs::FileExt};
use std::time::UNIX_EPOCH;

use rustix::fs as rfs;
use rustix::ioctl::opcode;
use swactor_machine::protocol::workspace::{LoopId, MountId};

use super::*;

const MIB: u64 = 1024 * 1024;
pub(super) const IMAGE_BYTES: u64 = 64 * MIB;
const EXISTING: InstanceId = InstanceId([0x44; 16]);
const PAYLOAD: [u8; 16 * 1024] = [0xa7; 16 * 1024];
const PAYLOAD_WRITES: usize = 256;

pub(super) fn prepare_request(
    sequence: i64,
    instance: InstanceId,
    pool: PoolId,
    size: u64,
) -> Request {
    request(
        sequence,
        RequestOp::Prepare {
            instance,
            size: Bytes::new(i128::from(size)).unwrap(),
            expected_pool: pool,
        },
    )
}

pub(super) fn prepare_answer(
    reply: ReplyOp,
    instance: InstanceId,
) -> Result<Inventory, Box<Failure>> {
    match reply {
        ReplyOp::Prepare(id, result) if id == instance => result.map_err(Box::new),
        other => panic!("unexpected Prepare reply: {other:?}"),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Progress {
    state: u8,
    image_bytes: u64,
    mutation: Mutation,
    step: u8,
    failure: Option<u8>,
    inode: Option<u64>,
    birth: Option<(i64, u32)>,
    uuid: Option<[u8; 16]>,
    mount: Option<MountId>,
    device: Option<LoopId>,
}

fn progress(db: &Connection, instance: InstanceId) -> Progress {
    db.query_one(
        "SELECT i.state, i.image_bytes, i.prepare_epoch, i.prepare_seq, p.step, p.failure,
                i.image_inode, i.image_birth_seconds, i.image_birth_nanos, i.filesystem_uuid,
                i.mount_namespace, i.mount_id, i.loop_major, i.loop_minor
         FROM instances i JOIN prepare_progress p ON i.instance = p.instance WHERE i.instance = ?1",
        [instance.0.as_slice()],
        |row| {
            Ok(Progress {
                state: row.get(0)?,
                image_bytes: row.get(1)?,
                mutation: Mutation {
                    owner_epoch: row.get(2)?,
                    sequence: row.get(3)?,
                },
                step: row.get(4)?,
                failure: row.get(5)?,
                inode: row.get(6)?,
                birth: row.get::<_, Option<i64>>(7)?.zip(row.get(8)?),
                uuid: row.get(9)?,
                mount: row.get::<_, Option<u64>>(10)?.zip(row.get(11)?).map(
                    |(namespace_inode, mount_id)| MountId {
                        namespace_inode,
                        mount_id,
                    },
                ),
                device: row
                    .get::<_, Option<u32>>(12)?
                    .zip(row.get(13)?)
                    .map(|(major, minor)| LoopId { major, minor }),
            })
        },
    )
    .unwrap()
}

pub(super) fn read_journal(fixture: &Fixture) -> Connection {
    Connection::open_with_flags(
        fixture.state.join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

fn mutation(sequence: i64) -> Mutation {
    Mutation {
        owner_epoch: 1,
        sequence,
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FiemapExtent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved64: [u64; 2],
    flags: u32,
    reserved: [u32; 3],
}

#[repr(C)]
struct FiemapHeader {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    count: u32,
    reserved: u32,
}

#[repr(C)]
struct Fiemap {
    header: FiemapHeader,
    extents: [FiemapExtent; 32],
}

pub(super) fn assert_funded(image: &Path) {
    const REQUEST: rustix::ioctl::Opcode = opcode::read_write::<FiemapHeader>(b'f', 11);
    const SYNC: u32 = 1;
    const LAST: u32 = 1;
    const UNWRITTEN: u32 = 0x800;

    let file = File::open(image).unwrap();
    assert_eq!(file.metadata().unwrap().len(), IMAGE_BYTES);
    let mut covered = 0;
    let mut extents = 0;
    while covered < IMAGE_BYTES {
        let mut map = Fiemap {
            header: FiemapHeader {
                start: covered,
                length: IMAGE_BYTES - covered,
                flags: SYNC,
                mapped: 0,
                count: 32,
                reserved: 0,
            },
            extents: [FiemapExtent::default(); 32],
        };
        // SAFETY: FIEMAP reads the repr(C) header and can write count extents into the inline array.
        let result = unsafe { libc::ioctl(file.as_raw_fd(), REQUEST as _, &raw mut map) };
        assert_eq!(
            result,
            0,
            "FIEMAP {}: {}",
            image.display(),
            io::Error::last_os_error()
        );
        assert!(
            map.header.mapped > 0,
            "FIEMAP hole at {covered} in {image:?}"
        );
        for extent in &map.extents[..map.header.mapped as usize] {
            assert_eq!(extent.logical, covered, "FIEMAP gap in {image:?}");
            assert!(extent.physical > 0 && extent.length > 0);
            assert_eq!(
                extent.flags & !(LAST | UNWRITTEN),
                0,
                "not ordinary allocated extents in {image:?}"
            );
            covered = covered.checked_add(extent.length).unwrap();
            extents += 1;
        }
    }
    println!(
        "{}: FIEMAP backed {IMAGE_BYTES} bytes in {extents} extents",
        image.display()
    );
}

pub(super) fn image_uuid(image: &Path) -> Option<[u8; 16]> {
    let file = File::open(image).unwrap();
    if file.metadata().unwrap().len() < 2048 {
        return None;
    }
    // Primary ext4 superblock at byte 1024; s_magic at 56 and s_uuid at 104.
    let mut superblock = [0; 120];
    file.read_exact_at(&mut superblock, 1024).unwrap();
    (superblock[56..58] == [0x53, 0xef]).then(|| superblock[104..120].try_into().unwrap())
}

pub(super) fn missing(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "{path:?}"
    );
}

pub(super) fn live_mount(path: &Path) -> MountId {
    let file = File::open(path).unwrap();
    let mask = rfs::StatxFlags::from_bits_retain(libc::STATX_MNT_ID_UNIQUE);
    let stat = rfs::statx(&file, c"", rfs::AtFlags::EMPTY_PATH, mask).unwrap();
    assert_eq!(stat.stx_mask & mask.bits(), mask.bits());
    MountId {
        namespace_inode: fs::metadata("/proc/self/ns/mnt").unwrap().ino(),
        mount_id: stat.stx_mnt_id,
    }
}

fn device_number(text: &str) -> LoopId {
    let (major, minor) = text.split_once(':').unwrap();
    LoopId {
        major: major.parse().unwrap(),
        minor: minor.parse().unwrap(),
    }
}

fn dev_number(dev: u64) -> LoopId {
    LoopId {
        major: rfs::major(dev),
        minor: rfs::minor(dev),
    }
}

pub(super) fn matching_loop(image: &Path, meta: &fs::Metadata) -> Option<(LoopId, PathBuf)> {
    let mut mapping = None;
    visit_backing_loops(meta.dev(), meta.ino(), |device, node, read_only| {
        assert!(!read_only, "read-only workspace loop: {node:?}");
        assert!(
            mapping.replace((device, node.to_owned())).is_none(),
            "duplicate loop for {image:?}"
        );
        let sysfs = PathBuf::from(format!("/sys/dev/block/{}:{}", device.major, device.minor));
        let sectors = fs::read_to_string(sysfs.join("size")).unwrap();
        assert_eq!(sectors.trim().parse::<u64>().unwrap() * 512, meta.len());
        assert_eq!(
            fs::read_to_string(sysfs.join("loop/autoclear"))
                .unwrap()
                .trim(),
            "1",
            "{image:?}"
        );
    });
    mapping
}

fn visit_backing_loops(device: u64, inode: u64, mut visit: impl FnMut(LoopId, &Path, bool)) {
    // LOOP_CONFIGURE can retain the anonymous O_TMPFILE dentry even after it
    // is linked. Backing ownership comes from device/inode, not that name.
    let listing = String::from_utf8(loop_table("NAME,MAJ:MIN,BACK-INO,BACK-MAJ:MIN,RO")).unwrap();
    for line in listing.lines() {
        let fields: Vec<_> = line.split_ascii_whitespace().collect();
        let backing_device = device_number(fields[3]);
        if fields[2].parse::<u64>().unwrap() == inode && backing_device == dev_number(device) {
            let node = Path::new(fields[0]);
            let device = device_number(fields[1]);
            let block = fs::metadata(node).unwrap();
            assert!(block.file_type().is_block_device());
            assert_eq!(dev_number(block.rdev()), device);
            visit(device, node, fields[4] == "1");
        }
    }
}

fn matched_backing(image: &Path, record: &Progress) -> fs::Metadata {
    let meta = fs::symlink_metadata(image).unwrap();
    assert!(meta.is_file());
    assert_eq!(
        (meta.uid(), meta.mode() & 0o777, meta.nlink()),
        (0, 0o600, 1)
    );
    assert_eq!(record.inode, Some(meta.ino()));
    let created = meta.created().unwrap().duration_since(UNIX_EPOCH).unwrap();
    assert_eq!(
        record.birth,
        Some((
            i64::try_from(created.as_secs()).unwrap(),
            created.subsec_nanos()
        ))
    );
    meta
}

fn assert_mount(target: &Path, record: &Progress) -> MountId {
    let mount = live_mount(target);
    assert_eq!(record.mount, Some(mount));
    let line = mount_record(target);
    let (before, after) = line.split_once(" - ").unwrap();
    let mut fields = before.split_ascii_whitespace();
    assert_eq!(
        device_number(fields.nth(2).unwrap()),
        record.device.unwrap()
    );
    assert_eq!(fields.next(), Some("/"));
    assert_eq!(fields.next(), target.to_str());
    let options = fields.next().unwrap();
    for required in ["rw", "nodev", "nosuid"] {
        assert!(
            options.split(',').any(|option| option == required),
            "{line}"
        );
    }
    let mut filesystem = after.split_ascii_whitespace();
    assert_eq!(filesystem.next(), Some("ext4"));
    let super_options = filesystem.nth(1).unwrap();
    for option in options.split(',').chain(super_options.split(',')) {
        assert_ne!(option.split('=').next(), Some("discard"), "{line}");
    }
    let root = fs::symlink_metadata(target).unwrap();
    assert!(root.is_dir());
    assert_eq!((root.uid(), root.gid(), root.mode() & 0o777), (0, 0, 0o755));
    assert_eq!(Some(dev_number(root.dev())), record.device);
    let options = fs::read_to_string(format!(
        "/proc/fs/ext4/loop{}/options",
        record.device.unwrap().minor
    ))
    .unwrap();
    assert!(options.lines().any(|line| line == "nodiscard"), "{options}");
    println!("native mount: {line}");
    mount
}

pub(super) fn assert_no_mount(target: &Path) {
    let table = fs::read_to_string("/proc/self/mountinfo").unwrap();
    assert!(
        !table
            .lines()
            .any(|line| line.split_ascii_whitespace().nth(4) == target.to_str()),
        "{table}"
    );
}

fn assert_handoff(target: &Path) {
    let meta = fs::symlink_metadata(target.join("data")).unwrap();
    assert!(meta.is_dir());
    assert_eq!(
        (meta.uid(), meta.gid(), meta.mode() & 0o777),
        (MEMBER, 0, 0o700)
    );
}

pub(super) fn assert_prepared(
    fixture: &Fixture,
    instance: InstanceId,
    sequence: i64,
    inventory: Inventory,
) -> Progress {
    let record = progress(&read_journal(fixture), instance);
    assert_eq!(
        (
            record.state,
            record.image_bytes,
            record.mutation,
            record.step,
            record.failure
        ),
        (
            JournalState::Prepared as u8,
            IMAGE_BYTES,
            mutation(sequence),
            11,
            None
        )
    );
    let image = fixture.image(instance);
    let meta = matched_backing(&image, &record);
    let file_id = FileId {
        filesystem_uuid: POOL_UUID,
        inode: meta.ino(),
    };
    let uuid = image_uuid(&image).unwrap();
    assert_ne!(uuid, [0; 16]);
    assert_eq!(record.uuid, Some(uuid));
    let (device, _) = matching_loop(&image, &meta).unwrap();
    assert_eq!(record.device, Some(device));
    let target = fixture.mount(instance);
    let mount = assert_mount(&target, &record);
    assert_handoff(&target);
    assert_eq!(inventory.journal, O::Present(JournalState::Prepared));
    assert_eq!(inventory.outstanding_prepare, O::Absent);
    assert_eq!(inventory.file, O::Present(file_id));
    assert_eq!(inventory.filesystem_uuid, O::Present(uuid));
    assert_eq!(inventory.mount, O::Present(mount));
    assert_eq!(inventory.loop_device, O::Present(device));
    assert_eq!(inventory.loop_backing, O::Present(file_id));
    assert_funded(&image);
    record
}

// Declare before the daemon and retained handles, so fixture cleanup runs
// after they have closed even when an assertion panics. Only use this guard
// for instances whose native outputs belong to this fixture's Prepare calls.
pub(super) struct Outputs<'a, const N: usize> {
    fixture: &'a Fixture,
    instances: [InstanceId; N],
    observed: [std::cell::Cell<Option<Backing>>; N],
}

#[derive(Clone, Copy)]
struct Backing {
    device: u64,
    inode: u64,
    birth_seconds: i64,
    birth_nanos: u32,
}

impl<'a, const N: usize> Outputs<'a, N> {
    pub(super) fn new(fixture: &'a Fixture, instances: [InstanceId; N]) -> Self {
        Self {
            fixture,
            instances,
            observed: std::array::from_fn(|_| std::cell::Cell::new(None)),
        }
    }

    pub(super) fn record_backing(&self, instance: InstanceId) {
        let i = self
            .instances
            .iter()
            .position(|id| *id == instance)
            .unwrap();
        let backing = recorded_backing(self.fixture, instance).unwrap();
        let meta = fs::symlink_metadata(self.fixture.image(instance)).unwrap();
        assert!(backing.matches(&meta));
        self.observed[i].set(Some(backing));
    }
}

impl Backing {
    fn matches(self, meta: &fs::Metadata) -> bool {
        let birth = meta.created().unwrap().duration_since(UNIX_EPOCH).unwrap();
        meta.is_file()
            && meta.dev() == self.device
            && meta.ino() == self.inode
            && i64::try_from(birth.as_secs()).unwrap() == self.birth_seconds
            && birth.subsec_nanos() == self.birth_nanos
    }
}

fn recorded_backing(fixture: &Fixture, instance: InstanceId) -> Option<Backing> {
    use rusqlite::OptionalExtension as _;

    let device = fs::metadata(&fixture.pool).unwrap().dev();
    read_journal(fixture)
        .query_row(
            "SELECT image_inode, image_birth_seconds, image_birth_nanos
         FROM instances WHERE instance = ?1 AND image_inode IS NOT NULL",
            [instance.0.as_slice()],
            |row| {
                Ok(Backing {
                    device,
                    inode: row.get(0)?,
                    birth_seconds: row.get(1)?,
                    birth_nanos: row.get(2)?,
                })
            },
        )
        .optional()
        .unwrap()
}

impl<const N: usize> Drop for Outputs<'_, N> {
    fn drop(&mut self) {
        let mut failed = false;
        for (instance, observed) in self.instances.into_iter().zip(&self.observed) {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                release_outputs(self.fixture, instance, observed.get());
            }))
            .is_err()
            {
                failed = true;
            }
        }
        assert!(
            !failed || thread::panicking(),
            "workspace fixture cleanup failed"
        );
    }
}

fn release_outputs(fixture: &Fixture, instance: InstanceId, observed: Option<Backing>) {
    let image = fixture.image(instance);
    let target = fixture.mount(instance);
    let native = match fs::symlink_metadata(&image) {
        Ok(meta) => Some(meta),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => panic!("cannot check fixture image {image:?}: {error}"),
    };
    let Some(backing) = observed.or_else(|| recorded_backing(fixture, instance)) else {
        assert!(
            native.is_none(),
            "image without recorded fixture ownership: {image:?}"
        );
        assert_no_mount(&target);
        return;
    };
    if let Some(meta) = &native {
        assert!(
            backing.matches(meta),
            "fixture backing was replaced: {image:?}"
        );
    }
    let matches_target = fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .any(|line| line.split_ascii_whitespace().nth(4) == target.to_str());
    if matches_target {
        let mounted_device = dev_number(fs::metadata(&target).unwrap().dev());
        let mut owned_mount = false;
        visit_backing_loops(backing.device, backing.inode, |device, _, _| {
            owned_mount |= device == mounted_device;
        });
        assert!(owned_mount, "unidentified fixture mount {target:?}");
        let mut umount = Command::new("/bin/umount");
        umount.arg(&target);
        success(umount);
    }
    assert_no_mount(&target);
    // The kernel can already have autocleared this loop on normal unmount.
    visit_backing_loops(backing.device, backing.inode, |_, node, _| {
        let mut detach = Command::new("/bin/losetup");
        detach.arg("-d").arg(node);
        success(detach);
    });
    visit_backing_loops(backing.device, backing.inode, |_, node, _| {
        panic!("fixture loop {node:?} still attached");
    });
    if native.is_some() {
        assert!(backing.matches(&fs::symlink_metadata(&image).unwrap()));
        fs::remove_file(image).unwrap();
        File::open(&fixture.pool).unwrap().sync_all().unwrap();
    }
}

#[test]
#[ignore = "workspace VM's non-privileged file writer, not a standalone case"]
fn member_payload() {
    require_guest();
    assert_eq!(rustix::process::geteuid().as_raw(), MEMBER);
    assert_eq!(rustix::process::getegid().as_raw(), MEMBER);
    let directory = PathBuf::from(std::env::var_os("SWACTOR_VM_PAYLOAD_DIRECTORY").unwrap());
    let payload = directory.join("payload");
    match std::env::var("SWACTOR_VM_PAYLOAD_OP").as_deref() {
        Ok("write") => {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(payload)
                .unwrap();
            for _ in 0..PAYLOAD_WRITES {
                file.write_all(&PAYLOAD).unwrap();
            }
            file.sync_all().unwrap();
        }
        Ok("delete") => fs::remove_file(payload).unwrap(),
        other => panic!("unexpected payload operation {other:?}"),
    }
    File::open(directory).unwrap().sync_all().unwrap();
}

fn member_payload_action(directory: &Path, op: &str) {
    let mut command = member_command("prepare::member_payload");
    command
        .env("SWACTOR_VM_PAYLOAD_DIRECTORY", directory)
        .env("SWACTOR_VM_PAYLOAD_OP", op);
    success(command);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w01_real_prepare_stays_funded_through_guest_write_and_delete() {
    let fixture = Fixture::new("w01");
    let _outputs = Outputs::new(&fixture, [PRIMARY]);
    let daemon = fixture.serve("serve.sock");
    let before_loops = loop_list();
    let before_available = pool_space(&fixture.pool).0;
    let req = prepare_request(23, PRIMARY, fixture.pool_id(), IMAGE_BYTES);
    let inventory = prepare_answer(call(&daemon, req), PRIMARY).unwrap();
    assert_prepared(&fixture, PRIMARY, 23, inventory);
    assert_eq!(inspect(&daemon, 24, PRIMARY).unwrap(), inventory);

    let pinned = File::open(fixture.mount(PRIMARY).join("data")).unwrap();
    assert_eq!(
        call(&daemon, request(26, RequestOp::Fence)),
        ReplyOp::Fence(Ok(()))
    );
    let after = None;
    let native = call(
        &daemon,
        request(
            26,
            RequestOp::Audit {
                expected_pool: fixture.pool_id(),
                mount_namespace: fs::metadata("/proc/thread-self/ns/mnt").unwrap().ino(),
                after,
            },
        ),
    );
    let ReplyOp::Audit {
        after: None,
        result: Ok(page),
    } = native
    else {
        panic!("bound workspace refused by recovery audit: {native:?}");
    };
    let O::Present(uuid) = inventory.filesystem_uuid else {
        panic!("prepared workspace omitted UUID");
    };
    let entries: Vec<_> = page.entries.into_iter().flatten().collect();
    assert_eq!(
        entries,
        [swactor_machine::protocol::workspace::AuditEntry {
            instance: PRIMARY,
            filesystem_uuid: Some(uuid),
        }]
    );
    drop(pinned);

    let image = fixture.image(PRIMARY);
    let target = fixture.mount(PRIMARY);
    // Resolve by the actual mounted device, independent of the Prepare reply
    // and journal. The ext4 nodiscard option alone does not prove this.
    let device = dev_number(fs::metadata(&target).unwrap().dev());
    assert_eq!(device.major, 7, "workspace is not mounted on a loop device");
    let sysfs = PathBuf::from(format!("/sys/dev/block/{}:{}", device.major, device.minor));
    let limit = fs::read_to_string(sysfs.join("queue/discard_max_bytes")).unwrap();
    assert_eq!(
        limit.trim().parse::<u64>().unwrap(),
        0,
        "{sysfs:?} still advertises discard"
    );
    let directory = target.join("data");
    member_payload_action(&directory, "write");
    let path = directory.join("payload");
    let mut payload = File::open(&path).unwrap();
    let meta = payload.metadata().unwrap();
    assert_eq!(
        (meta.uid(), meta.len()),
        (MEMBER, (PAYLOAD.len() * PAYLOAD_WRITES) as u64)
    );
    let mut bytes = [0; PAYLOAD.len()];
    for _ in 0..PAYLOAD_WRITES {
        payload.read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, PAYLOAD);
    }
    drop(payload);
    assert_funded(&image);

    member_payload_action(&directory, "delete");
    missing(&path);
    assert_funded(&image);
    assert_eq!(inspect(&daemon, 25, PRIMARY).unwrap(), inventory);

    let remove = request(
        27,
        RequestOp::RemoveChecked {
            instance: PRIMARY,
            expected_pool: fixture.pool_id(),
            expected_uuid: Some(uuid),
        },
    );
    let ReplyOp::Remove(PRIMARY, Ok(removed)) = call(&daemon, remove) else {
        panic!("checked removal failed for {remove:?}");
    };
    assert_eq!(
        removed,
        Inventory {
            journal: O::Present(JournalState::Removed),
            outstanding_prepare: O::Absent,
            outstanding_remove: O::Absent,
            file: O::Absent,
            filesystem_uuid: O::Absent,
            mount: O::Absent,
            loop_device: O::Absent,
            loop_backing: O::Absent,
            open_image_references: O::Absent,
        }
    );
    assert_eq!(inspect(&daemon, 28, PRIMARY).unwrap(), removed);
    assert_no_mount(&target);
    missing(&target);
    missing(&image);
    assert_eq!(loop_list(), before_loops);
    assert!(
        pool_space(&fixture.pool).0 >= before_available,
        "released image still consumes pool space"
    );
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w01_rejects_real_non_ext4_backend() {
    let fixture = Fixture::directories("w01-unsupported", 0);
    let mut mounted = ForeignResources {
        mounts: Vec::new(),
        mappings: Vec::new(),
    };
    let mut mount = Command::new("/bin/mount");
    mount
        .args(["-t", "tmpfs", "-o", "size=2m,mode=0700", "tmpfs"])
        .arg(&fixture.pool);
    success(mount);
    mounted.mounts.push(fixture.pool.clone());
    assert!(mount_record(&fixture.pool).contains(" - tmpfs "));
    let before_loops = loop_list();
    for op in ["install", "serve"] {
        fixture.rejection(
            op,
            "unsupported.sock",
            MEMBER,
            STORE,
            "workspace requires ext4",
        );
        assert!(entries(&fixture.pool).is_empty());
        assert!(entries(&fixture.state).is_empty());
        assert!(entries(&fixture.mounts).is_empty());
        assert_eq!(loop_list(), before_loops);
    }
    drop(mounted);
    assert_no_mount(&fixture.pool);
}

fn pool_space(pool: &Path) -> (u64, u64) {
    let space = rfs::fstatvfs(File::open(pool).unwrap()).unwrap();
    (
        space.f_bavail * space.f_frsize,
        space.f_bfree * space.f_frsize,
    )
}

fn assert_unfunded(fixture: &Fixture, db: &Connection, instance: InstanceId, sequence: i64) {
    let denied = progress(db, instance);
    assert_eq!(
        (
            denied.state,
            denied.image_bytes,
            denied.mutation,
            denied.step,
            denied.failure
        ),
        (
            JournalState::Preparing as u8,
            IMAGE_BYTES,
            mutation(sequence),
            0,
            Some(FailureCode::InsufficientSpace as u8)
        )
    );
    assert_eq!(
        (denied.inode, denied.uuid, denied.device, denied.mount),
        (None, None, None, None)
    );
    missing(&fixture.image(instance));
    assert_no_mount(&fixture.mount(instance));
}

fn assert_exhausted_pool() {
    let fixture = Fixture::new("w03-exhausted");
    let pressure = fixture.pool.join("controller-reservation");
    let remaining = pool_space(&fixture.pool).0;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pressure)
        .unwrap();
    rfs::fallocate(&file, rfs::FallocateFlags::empty(), 0, remaining - 8 * MIB).unwrap();
    file.sync_all().unwrap();
    assert!(pool_space(&fixture.pool).0 < IMAGE_BYTES);
    let daemon = fixture.serve("serve.sock");
    let before_loops = loop_list();
    let req = prepare_request(1, PRIMARY, fixture.pool_id(), IMAGE_BYTES);
    let failure = prepare_answer(call(&daemon, req), PRIMARY).unwrap_err();
    assert_eq!(failure.code, FailureCode::InsufficientSpace);
    let db = read_journal(&fixture);
    assert_unfunded(&fixture, &db, PRIMARY, 1);
    drop(db);
    remove::remove_and_verify(
        &fixture,
        &daemon,
        request(2, RequestOp::Remove(PRIMARY)),
        &before_loops,
    );
    drop(daemon);
    let current = Entry::at(&pressure);
    let pinned = file.metadata().unwrap();
    assert_eq!(
        (current.device, current.inode),
        (pinned.dev(), pinned.ino())
    );
    fs::remove_file(pressure).unwrap();
    drop(file);
    File::open(&fixture.pool).unwrap().sync_all().unwrap();
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w03_near_floor_admission_and_prepare_replay() {
    require_controller();
    let (available, free) = pool_space(Path::new("/pool"));
    let reserved = free - available;
    assert!(
        reserved >= 4 * MIB,
        "the fixture pool needs ext4 reserved blocks"
    );
    // Seed a funded image. For the succeeding contender, the available blocks
    // clear the floor once, but only privileged free blocks would clear it twice.
    let floor = available.checked_sub(3 * IMAGE_BYTES).unwrap() + reserved / 2;
    let fixture = Fixture::with_host_floor("w03", floor);
    let outputs = Outputs::new(&fixture, [EXISTING, PRIMARY, SECONDARY]);
    let daemon = fixture.serve("serve.sock");
    let before_loops = loop_list();
    let pool = fixture.pool_id();
    let existing = prepare_request(41, EXISTING, pool, IMAGE_BYTES);
    let initial = assert_prepared(
        &fixture,
        EXISTING,
        41,
        prepare_answer(call(&daemon, existing), EXISTING).unwrap(),
    );
    let existing_loops = loop_list();
    let available = pool_space(&fixture.pool).0;
    assert!((floor + IMAGE_BYTES..floor + 2 * IMAGE_BYTES).contains(&available));

    let a = prepare_request(43, PRIMARY, pool, IMAGE_BYTES);
    let b = prepare_request(44, SECONDARY, pool, IMAGE_BYTES);
    let [a_frame, b_frame] = [frame(&a), frame(&b)];
    let [raw_a, raw_b] = member_exchanges(&daemon.socket, [&a_frame, &b_frame]);
    let a_answer = prepare_answer(decode_reply(&raw_a, &a).unwrap().operation, PRIMARY);
    let b_answer = prepare_answer(decode_reply(&raw_b, &b).unwrap().operation, SECONDARY);
    let (winner, original, ready, loser, rejected, failure) = match (a_answer, b_answer) {
        (Ok(ready), Err(failure)) => (PRIMARY, a, ready, SECONDARY, b, failure),
        (Err(failure), Ok(ready)) => (SECONDARY, b, ready, PRIMARY, a, failure),
        other => panic!("exactly one competing Prepare must succeed: {other:?}"),
    };
    assert_eq!(failure.code, FailureCode::InsufficientSpace);
    let db = read_journal(&fixture);
    assert_unfunded(&fixture, &db, loser, rejected.key.sequence);
    let (available, free) = pool_space(&fixture.pool);
    assert!((floor..floor + IMAGE_BYTES).contains(&available));
    assert!(
        free >= floor + IMAGE_BYTES,
        "the denial must depend on excluding reserved blocks"
    );

    let committed = assert_prepared(&fixture, winner, original.key.sequence, ready);
    let images = entries(&fixture.pool);
    assert_eq!(images.len(), 2);
    let mount_table = fs::read_to_string("/proc/self/mountinfo").unwrap();
    let loops = loop_list();
    assert_eq!(
        prepare_answer(call(&daemon, original), winner).unwrap(),
        ready
    );
    let same_allocation = prepare_request(45, winner, pool, IMAGE_BYTES);
    assert_eq!(
        prepare_answer(call(&daemon, same_allocation), winner).unwrap(),
        ready
    );
    for conflict in [
        prepare_request(46, winner, pool, IMAGE_BYTES + 4096),
        prepare_request(
            47,
            winner,
            PoolId {
                directory_inode: pool.directory_inode + 1,
                ..pool
            },
            IMAGE_BYTES,
        ),
    ] {
        assert_eq!(
            prepare_answer(call(&daemon, conflict), winner)
                .unwrap_err()
                .code,
            FailureCode::Conflict
        );
    }
    assert_eq!(progress(&db, winner), committed);
    assert_eq!(progress(&db, EXISTING), initial);
    assert_eq!(entries(&fixture.pool), images);
    assert_eq!(
        fs::read_to_string("/proc/self/mountinfo").unwrap(),
        mount_table
    );
    assert_eq!(loop_list(), loops);
    drop(db);
    remove::remove_and_verify(
        &fixture,
        &daemon,
        request(48, RequestOp::Remove(loser)),
        &loops,
    );
    remove::remove_and_verify(
        &fixture,
        &daemon,
        request(49, RequestOp::Remove(winner)),
        &existing_loops,
    );
    remove::remove_and_verify(
        &fixture,
        &daemon,
        request(50, RequestOp::Remove(EXISTING)),
        &before_loops,
    );
    drop(daemon);
    drop(outputs);

    assert_exhausted_pool();
}

fn pool_backings(pool: &Path) -> Vec<(PathBuf, u64, u64, std::time::SystemTime)> {
    let mut entries: Vec<_> = fs::read_dir(pool)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            assert!(meta.is_file(), "unexpected pool entry: {path:?}");
            (path, meta.dev(), meta.ino(), meta.created().unwrap())
        })
        .collect();
    entries.sort_unstable();
    entries
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w05_checkpoint_faults_preserve_partial_identity_for_verified_remove() {
    for blocked in [2_u8, 3, 4, 6, 8, 9, 10, 11] {
        println!("blocking Prepare checkpoint {blocked}");
        let fixture = Fixture::new(&format!("w05-{blocked}"));
        let outputs = Outputs::new(&fixture, [PRIMARY]);
        let mut daemon = fixture.serve("serve.sock");
        let db = Connection::open_with_flags(
            fixture.state.join("workspace.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .unwrap();
        // Inject a disk-journal write failure after the owning daemon validated
        // the schema. ABORT leaves the previous checkpoint and identity intact.
        // Only the root fixture touches SQLite; production runs unmodified.
        db.execute_batch(&format!(
            "CREATE TRIGGER fixture_checkpoint BEFORE UPDATE OF step ON prepare_progress
             WHEN NEW.step = {blocked} BEGIN SELECT RAISE(ABORT, 'fixture checkpoint fault'); END;",
        ))
        .unwrap();
        let prepare = prepare_request(51, PRIMARY, fixture.pool_id(), IMAGE_BYTES);
        let before_loops = loop_list();
        let failure = prepare_answer(call(&daemon, prepare), PRIMARY).unwrap_err();
        let expected = if blocked == 11 {
            FailureCode::RecoveryPending
        } else {
            FailureCode::Unavailable
        };
        assert_eq!(failure.code, expected, "blocked checkpoint {blocked}");
        let record = progress(&db, PRIMARY);
        assert_eq!(
            (
                record.state,
                record.image_bytes,
                record.mutation,
                record.step
            ),
            (
                JournalState::Preparing as u8,
                IMAGE_BYTES,
                mutation(51),
                blocked - 1
            )
        );
        assert_eq!(
            record.failure,
            (blocked != 11).then_some(FailureCode::Unavailable as u8)
        );
        let image = fixture.image(PRIMARY);
        outputs.record_backing(PRIMARY);
        let meta = matched_backing(&image, &record);
        let file_id = FileId {
            filesystem_uuid: POOL_UUID,
            inode: meta.ino(),
        };
        let target = fixture.mount(PRIMARY);
        if blocked >= 3 {
            assert_funded(&image);
        } else {
            assert_eq!((meta.len(), meta.blocks()), (0, 0));
        }
        let observed_uuid = image_uuid(&image);
        assert_eq!(observed_uuid.is_some(), blocked >= 6);
        assert_eq!(record.uuid, observed_uuid);
        assert_eq!(record.device.is_some(), blocked >= 8);
        let observed_mount = if blocked >= 9 {
            assert_eq!(
                matching_loop(&image, &meta).map(|(device, _)| device),
                record.device
            );
            let observed = live_mount(&target);
            assert_eq!(record.mount, (blocked >= 10).then_some(observed));
            assert_mount(
                &target,
                &Progress {
                    mount: Some(observed),
                    ..record
                },
            );
            Some(observed)
        } else {
            assert_eq!(record.mount, None);
            assert_no_mount(&target);
            // A recorded but unmounted loop auto-clears when the worker closes its FD.
            assert_eq!(loop_list(), before_loops);
            None
        };
        if blocked == 11 {
            assert_handoff(&target);
        } else {
            missing(&target.join("data"));
        }
        let inspected = inspect(&daemon, 52, PRIMARY).unwrap();
        assert_eq!(failure.inventory, inspected);
        assert_eq!(inspected.journal, O::Present(JournalState::Preparing));
        assert_eq!(inspected.file, O::Present(file_id));
        assert_eq!(
            inspected.outstanding_prepare,
            if blocked == 11 {
                O::Present(mutation(51))
            } else {
                O::Absent
            }
        );
        if let Some(mount) = observed_mount {
            assert_eq!(inspected.mount, O::Present(mount));
            assert_eq!(inspected.loop_device, O::Present(record.device.unwrap()));
            assert_eq!(inspected.loop_backing, O::Present(file_id));
        } else {
            assert!(!matches!(inspected.mount, O::Present(_)));
            assert!(!matches!(inspected.loop_device, O::Present(_)));
        }
        let backings = pool_backings(&fixture.pool);
        assert_eq!(backings.len(), 1, "checkpoint {blocked}: {backings:?}");
        assert_eq!(backings[0].0, image, "checkpoint {blocked}");
        let loops = loop_list();
        assert_eq!(
            prepare_answer(call(&daemon, prepare), PRIMARY),
            Err(failure)
        );
        assert_eq!(
            pool_backings(&fixture.pool),
            backings,
            "checkpoint {blocked}: duplicate Prepare changed pool entries"
        );
        assert!(
            loop_list() == loops,
            "checkpoint {blocked}: duplicate Prepare changed loop bindings"
        );
        assert_eq!(progress(&db, PRIMARY), record);
        db.execute_batch("DROP TRIGGER fixture_checkpoint;")
            .unwrap();
        drop(db);
        if blocked == 11 {
            // The worker returned; only its completion commit was lost.
            // Reopen must quarantine the receipt without replaying setup.
            drop(daemon);
            daemon = fixture.serve("reopened.sock");
            let quarantined = inspect(&daemon, 53, PRIMARY).unwrap();
            assert_eq!(
                quarantined,
                Inventory {
                    outstanding_prepare: O::Absent,
                    ..inspected
                }
            );
            assert_eq!(
                prepare_answer(call(&daemon, prepare), PRIMARY)
                    .unwrap_err()
                    .code,
                FailureCode::RecoveryPending
            );
            assert_eq!(
                pool_backings(&fixture.pool),
                backings,
                "reopened replay changed pool entries"
            );
            assert!(
                loop_list() == loops,
                "reopened replay changed loop bindings"
            );
            assert_eq!(
                matching_loop(&image, &meta).map(|(device, _)| device),
                record.device
            );
            assert_mount(&target, &record);
            assert_handoff(&target);
        }
        remove::remove_and_verify(
            &fixture,
            &daemon,
            request(54, RequestOp::Remove(PRIMARY)),
            &before_loops,
        );
        assert!(
            pool_backings(&fixture.pool).is_empty(),
            "checkpoint {blocked}: Remove left a pool entry"
        );
        println!(
            "W05 checkpoint {blocked}: duplicate Prepare preserved backing identities {backings:?} and loop bindings {:?}; Remove cleared the pool",
            String::from_utf8_lossy(&loops).trim()
        );
    }
}
