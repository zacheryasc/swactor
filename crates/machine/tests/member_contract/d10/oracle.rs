use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;

#[derive(Debug, PartialEq, Eq)]
struct CoreIdentity {
    package: Option<u32>,
    die: Option<u32>,
    number: u32,
    siblings: Vec<u32>,
}

#[derive(Debug)]
pub(super) struct Row {
    pub(super) id: String,
    token: String,
    pub(super) phase: String,
    pub(super) cpus: Vec<u32>,
    allocated: Vec<u32>,
    cores: Vec<CoreIdentity>,
    ram: u64,
    workspace: u64,
    operations: Vec<Operation>,
    pub(super) image: bool,
    pub(super) mount: bool,
    pub(super) leaf: bool,
    pub(super) workspace_state: Option<u8>,
    pub(super) loop_attached: bool,
    pub(super) mountpoint: bool,
    pub(super) prepare_step: Option<u8>,
    pub(super) remove_step: Option<u8>,
    pub(super) exec_count: Option<Vec<u8>>,
    journal: Option<Workspace>,
}

impl Row {
    pub(super) fn allocation_text(&self) -> String {
        allocation_text(&self.cores)
    }

    #[cfg(feature = "fixture")]
    pub(super) fn workspace_uuid(&self) -> Option<[u8; 16]> {
        self.journal
            .as_ref()?
            .uuid
            .as_deref()
            .map(|bytes| bytes.try_into().unwrap())
    }

    pub(super) fn has_open_operation(&self, kind: &str) -> bool {
        self.operations
            .iter()
            .any(|op| op.kind == kind && !op.settled)
    }

    pub(super) fn assert_no_operation(&self, kind: &str) {
        assert!(
            self.operations
                .iter()
                .all(|operation| operation.kind != kind),
            "{} has a {kind} operation: {:?}",
            self.id,
            self.operations
        );
    }

    pub(super) fn assert_outcome(&self, kind: &str, outcome: &str) {
        let mut matching = self
            .operations
            .iter()
            .filter(|op| op.kind == kind && op.outcome.as_deref() == Some(outcome));
        assert!(
            matching.next().is_some(),
            "{} missing {kind} {outcome}",
            self.id
        );
        assert!(
            matching.next().is_none(),
            "{} duplicate {kind} {outcome}",
            self.id
        );
    }

    pub(super) fn assert_operation(&self, kind: &str, epoch: i64, outcome: Option<&str>) {
        let mut matching = self
            .operations
            .iter()
            .filter(|op| op.kind == kind && op.epoch == epoch);
        let operation = matching
            .next()
            .unwrap_or_else(|| panic!("{} missing {kind} operation in epoch {epoch}", self.id));
        assert!(
            matching.next().is_none(),
            "{} duplicate {kind} operation in epoch {epoch}",
            self.id
        );
        assert_eq!(
            operation.outcome.as_deref(),
            outcome,
            "{} {kind} outcome in epoch {epoch}",
            self.id
        );
    }

    pub(super) fn assert_same_journal_identity(&self, old: &Self) {
        match (&self.journal, &old.journal) {
            (Some(a), Some(b)) => {
                assert_eq!(
                    (a.bytes, a.prepare, a.remove),
                    (b.bytes, b.prepare, b.remove)
                );
                assert_eq!(
                    (a.backing, &a.uuid, a.mount, a.loop_device, a.mountpoint),
                    (b.backing, &b.uuid, b.mount, b.loop_device, b.mountpoint)
                );
            }
            (None, None) => (),
            _ => panic!("{} workspace record appeared or disappeared", self.id),
        }
    }
}

#[derive(Debug)]
struct Operation {
    epoch: i64,
    sequence: i64,
    kind: String,
    settled: bool,
    outcome: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct Workspace {
    bytes: u64,
    prepare: Option<(i64, i64)>,
    remove: Option<(i64, i64)>,
    prepare_failure: Option<u8>,
    remove_failure: Option<u8>,
    backing: Option<(u64, i64, u32)>,
    uuid: Option<Vec<u8>>,
    mount: Option<(u64, u64)>,
    loop_device: Option<(u32, u32)>,
    mountpoint: Option<(u64, i64, u32)>,
}

pub(super) struct Snapshot {
    pub(super) member_epoch: i64,
    pub(super) workspace_epoch: i64,
    pub(super) state_revision: i64,
    pub(super) store: String,
    rows: BTreeMap<String, Row>,
    native_empty: bool,
}

impl Snapshot {
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }
    pub(super) fn row(&self, id: &str) -> &Row {
        &self.rows[id]
    }
    pub(super) fn token(&self, token: &str) -> Option<&Row> {
        self.rows.values().find(|row| row.token == token)
    }
    pub(super) fn native_empty(&self) -> bool {
        self.native_empty
    }
    pub(super) fn rows_all_terminated(&self) -> bool {
        self.rows.values().all(|row| row.phase == "terminated")
    }

    pub(super) fn assert_d06_storage_retained(&mut self, group: &Path, id: &str, barrier: &str) {
        assert_eq!(self.rows.len(), 1);
        let row = self.rows.get_mut(id).unwrap();
        let expected = row.journal.take().unwrap();
        let exec_count = row.exec_count.take().unwrap();
        row.image = false;
        row.mount = false;
        row.loop_attached = false;
        row.mountpoint = false;
        let db = Connection::open_with_flags(
            Path::new(WORKSPACE).join("workspace.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        db.execute_batch("BEGIN").unwrap();
        let binding: (i64, String, u32, Vec<u8>, u64) = db.query_one(
            "SELECT owner_epoch, lower(hex(store_uuid)), member_uid, pool_uuid, pool_inode FROM binding", [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        ).unwrap();
        assert_eq!(
            (
                binding.0,
                binding.1.as_str(),
                binding.2,
                binding.3.as_slice(),
                binding.4
            ),
            (
                self.workspace_epoch,
                self.store.as_str(),
                1000,
                POOL_UUID.to_be_bytes().as_slice(),
                fs::metadata(POOL).unwrap().ino()
            )
        );
        workspace_rows(&db, &mut self.rows, self.workspace_epoch);
        drop(db);
        println!(
            "D06 storage-only oracle barrier={barrier} id={id} workspace_epoch={}",
            self.workspace_epoch
        );
        assert!(!storage("D06", &mut self.rows));
        let row = self.rows.get_mut(id).unwrap();
        assert_eq!(
            (row.workspace_state, row.prepare_step, row.remove_step),
            (Some(2), Some(11), None)
        );
        assert_eq!(row.journal.as_ref(), Some(&expected));
        assert!(row.image && row.mount && row.loop_attached && row.mountpoint);
        assert_eq!(row.exec_count.as_ref(), Some(&exec_count));
        if let Some(entries) = optional(fs::read_dir(group)) {
            assert!(entries.map(Result::unwrap).all(
                |entry| !entry.file_type().unwrap().is_dir() || entry.file_name() == "manager"
            ));
        }
        row.leaf = false;
    }

    pub(super) fn assert_extends(&self, previous: &Self) {
        assert!(self.member_epoch >= previous.member_epoch);
        assert!(self.workspace_epoch >= previous.workspace_epoch);
        assert!(self.state_revision >= previous.state_revision);
        assert_eq!(self.store, previous.store);
        let phase = |row: &Row| match row.phase.as_str() {
            "pending" => 0,
            "running" => 1,
            "shutting_down" => 2,
            "terminated" => 3,
            other => panic!("unknown phase {other}"),
        };
        for (id, old) in &previous.rows {
            let row = self.row(id);
            assert!(
                phase(row) >= phase(old),
                "{id} phase regressed from {} to {}",
                old.phase,
                row.phase
            );
            assert_eq!(
                (&row.token, &row.cores),
                (&old.token, &old.cores),
                "{id} allocation changed"
            );
            if old.mount && row.mount {
                let old = old.journal.as_ref().unwrap();
                let new = row.journal.as_ref().unwrap();
                assert_eq!(
                    (old.backing, old.mount, old.loop_device),
                    (new.backing, new.mount, new.loop_device)
                );
            }
        }
    }
}

fn query<T>(
    db: &Connection,
    stmt: &str,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Vec<T> {
    db.prepare(stmt)
        .unwrap()
        .query_map([], map)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn optional<T>(result: std::io::Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("fixture inventory I/O: {error}"),
    }
}

fn cpu_list(text: &str) -> Vec<u32> {
    if text.trim().is_empty() {
        return Vec::new();
    }
    text.trim()
        .split(',')
        .flat_map(|part| {
            let (first, last) = part.split_once('-').unwrap_or((part, part));
            first.parse::<u32>().unwrap()..=last.parse::<u32>().unwrap()
        })
        .collect()
}

fn allocation(
    mut cores: &[u8],
    count: usize,
    sibling_cache: &mut BTreeMap<u32, Vec<u32>>,
) -> (Vec<CoreIdentity>, Vec<u32>) {
    let mut identities = Vec::with_capacity(count);
    let label = |bytes: &[u8]| match u64::from_le_bytes(bytes.try_into().unwrap()) {
        u64::MAX => None,
        value => Some(u32::try_from(value).unwrap()),
    };
    let mut cpus = BTreeSet::new();
    for _ in 0..count {
        // Ledger v2 group encoding: package, die, core, count, sibling IDs.
        let package = label(&cores[..8]);
        let die = label(&cores[8..16]);
        let number = u32::from_le_bytes(cores[16..20].try_into().unwrap());
        let len = u32::from_le_bytes(cores[20..24].try_into().unwrap()) as usize;
        assert!(len > 0);
        let (group, rest) = cores[24..].split_at(4 * len);
        cores = rest;
        let siblings: Vec<_> = group
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&cpu| u32::from_le_bytes(cpu))
            .collect();
        for &cpu in &siblings {
            let actual = sibling_cache.entry(cpu).or_insert_with(|| {
                cpu_list(
                    &fs::read_to_string(format!(
                        "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
                    ))
                    .unwrap(),
                )
            });
            assert_eq!(
                actual.as_slice(),
                siblings,
                "CPU {cpu} must hold its full hardware sibling group"
            );
            assert!(cpus.insert(cpu), "duplicate CPU {cpu} in allocation");
        }
        identities.push(CoreIdentity {
            package,
            die,
            number,
            siblings,
        });
    }
    assert!(cores.is_empty());
    (identities, cpus.into_iter().collect())
}

fn allocation_text(cores: &[CoreIdentity]) -> String {
    let mut text = String::new();
    for (index, core) in cores.iter().enumerate() {
        if index != 0 {
            text.push(';');
        }
        for label in [core.package, core.die] {
            match label {
                Some(value) => write!(text, "{value}").unwrap(),
                None => text.push('-'),
            }
            text.push(':');
        }
        write!(text, "{}:", core.number).unwrap();
        for (index, cpu) in core.siblings.iter().enumerate() {
            if index != 0 {
                text.push(',');
            }
            write!(text, "{cpu}").unwrap();
        }
    }
    text
}

#[test]
fn d09_receipt_distinguishes_core_labels_with_unchanged_siblings() {
    let receipt = |package: u64, die: u64, core: u32| {
        let mut blob = package.to_le_bytes().to_vec();
        blob.extend(die.to_le_bytes());
        blob.extend(core.to_le_bytes());
        blob.extend(2_u32.to_le_bytes());
        blob.extend(7_u32.to_le_bytes());
        blob.extend(9_u32.to_le_bytes());
        let mut kernel_siblings = BTreeMap::from([(7, vec![7, 9]), (9, vec![7, 9])]);
        let (identities, cpus) = allocation(&blob, 1, &mut kernel_siblings);
        assert_eq!(cpus, [7, 9]);
        allocation_text(&identities)
    };
    assert_eq!(receipt(1, 2, 3), "1:2:3:7,9");
    assert_eq!(receipt(4, 2, 3), "4:2:3:7,9");
    assert_eq!(receipt(1, 4, 3), "1:4:3:7,9");
    assert_eq!(receipt(1, 2, 4), "1:2:4:7,9");
    assert_eq!(receipt(u64::MAX, u64::MAX, 3), "-:-:3:7,9");
}

fn check_leaf(suite: &str, path: &Path, row: &Row) {
    let populated = fs::read_to_string(path.join("cgroup.events"))
        .unwrap()
        .lines()
        .any(|line| line == "populated 1");
    let read_control = |name: &str| {
        fs::read_to_string(path.join(name))
            .unwrap()
            .trim()
            .to_owned()
    };
    let cpus = cpu_list(&read_control("cpuset.cpus"));
    let mems = read_control("cpuset.mems");
    let partial = !populated
        && !row
            .operations
            .iter()
            .any(|op| op.outcome.as_deref() == Some("ready"));
    if !partial || !cpus.is_empty() {
        assert_eq!(cpus, row.allocated, "{} cpuset", row.id);
        assert_eq!(
            cpu_list(&read_control("cpuset.cpus.effective")),
            row.allocated,
            "{} effective cpuset",
            row.id
        );
    }
    if !partial || !mems.is_empty() {
        assert!(!mems.is_empty());
        assert_eq!(
            read_control("cpuset.mems.effective"),
            mems,
            "{} effective mems",
            row.id
        );
    }
    let limits = [
        ("memory.max", row.ram.to_string(), "max"),
        ("memory.swap.max", "0".to_owned(), "max"),
        ("memory.oom.group", "1".to_owned(), "0"),
        ("pids.max", "48".to_owned(), "max"),
    ];
    for (name, expected, default) in limits {
        let actual = read_control(name);
        assert!(
            actual == expected || (partial && actual == default),
            "{} {name}: {actual}",
            row.id
        );
        println!("{suite} cgroup {} {name}={actual}", row.id);
    }
    println!(
        "{suite} cgroup {} populated={populated} cpus={cpus:?} mems={mems:?}",
        row.id
    );
}

fn device(text: &str) -> (u32, u32) {
    let (major, minor) = text.split_once(':').unwrap();
    (major.parse().unwrap(), minor.parse().unwrap())
}

fn dev_number(dev: u64) -> (u32, u32) {
    (rustix::fs::major(dev), rustix::fs::minor(dev))
}

fn identity(path: &Path) -> (u64, i64, u32) {
    use rustix::fs::{AtFlags, CWD, StatxFlags, statx};
    let mask = StatxFlags::INO | StatxFlags::BTIME;
    let stat = statx(CWD, path, AtFlags::SYMLINK_NOFOLLOW, mask).unwrap();
    assert_eq!(stat.stx_mask & mask.bits(), mask.bits());
    (stat.stx_ino, stat.stx_btime.tv_sec, stat.stx_btime.tv_nsec)
}

fn workspace_rows(db: &Connection, rows: &mut BTreeMap<String, Row>, epoch: i64) {
    let journal = query(db, "SELECT lower(hex(instance)), state, image_bytes, prepare_epoch, prepare_seq,
        remove_epoch, remove_seq, image_inode, image_birth_seconds, image_birth_nanos, filesystem_uuid,
        mount_namespace, mount_id, loop_major, loop_minor, p.step, p.failure, r.step, r.failure,
        m.inode, m.birth_seconds, m.birth_nanos
        FROM instances LEFT JOIN prepare_progress p USING(instance)
        LEFT JOIN remove_progress r USING(instance) LEFT JOIN mountpoints m USING(instance) ORDER BY instance", |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, u8>(1)?, r.get::<_, Option<u8>>(15)?, r.get::<_, Option<u8>>(17)?, Workspace {
            bytes: r.get(2)?,
            prepare: r.get::<_, Option<i64>>(3)?.zip(r.get(4)?),
            remove: r.get::<_, Option<i64>>(5)?.zip(r.get(6)?),
            prepare_failure: r.get(16)?,
            remove_failure: r.get(18)?,
            backing: r.get::<_, Option<u64>>(7)?.zip(r.get(8)?).zip(r.get(9)?).map(|((ino, sec), ns)| (ino, sec, ns)),
            uuid: r.get(10)?,
            mount: r.get::<_, Option<u64>>(11)?.zip(r.get(12)?),
            loop_device: r.get::<_, Option<u32>>(13)?.zip(r.get(14)?),
            mountpoint: r.get::<_, Option<u64>>(19)?.zip(r.get(20)?).zip(r.get(21)?).map(|((ino, sec), ns)| (ino, sec, ns)),
        }))
    });
    for (id, state, prepare_step, remove_step, record) in journal {
        let row = rows
            .get_mut(&id)
            .unwrap_or_else(|| panic!("unbound workspace journal row {id}"));
        for (mutation, kind) in [(record.prepare, "setup"), (record.remove, "teardown")] {
            if let Some((owner, sequence)) = mutation {
                assert!(owner <= epoch);
                assert!(
                    row.operations
                        .iter()
                        .any(|op| op.epoch == owner && op.sequence == sequence && op.kind == kind),
                    "workspace {id} {kind} has no matching member operation ({owner}, {sequence})"
                );
            }
        }
        assert_eq!(
            record.bytes,
            if record.prepare.is_some() {
                row.workspace
            } else {
                0
            },
            "workspace {id} admitted bytes"
        );
        if state == 2 {
            assert_eq!((prepare_step, record.prepare_failure), (Some(11), None));
        }
        if state == 4 {
            assert_eq!((remove_step, record.remove_failure), (Some(5), None));
        }
        if row.phase == "terminated" {
            assert_eq!(state, 4, "{id} released before workspace removal");
        }
        row.workspace_state = Some(state);
        row.prepare_step = prepare_step;
        row.remove_step = remove_step;
        row.journal = Some(record);
    }
}

fn native_row<'a>(rows: &'a mut BTreeMap<String, Row>, id: &str, what: &str) -> &'a mut Row {
    let row = rows
        .get_mut(id)
        .unwrap_or_else(|| panic!("unbound native {what}: {id}"));
    assert_ne!(row.phase, "terminated", "released {id} still owns {what}");
    row
}

fn storage(suite: &str, rows: &mut BTreeMap<String, Row>) -> bool {
    let pool = Path::new(POOL);
    let mount_dir = Path::new(MOUNTS);
    let pool_device = dev_number(fs::metadata(pool).unwrap().dev());
    let mut images = BTreeMap::new();
    let mut targets = BTreeSet::new();
    let mut loops = BTreeMap::new();
    let mut mounted = BTreeSet::new();
    for entry in fs::read_dir(pool).unwrap().map(Result::unwrap) {
        let name = entry.file_name();
        if name == "lost+found" {
            continue;
        }
        let id = name
            .to_str()
            .unwrap()
            .strip_suffix(".img")
            .expect("unexpected pool entry");
        let row = native_row(rows, id, "backing image");
        assert!(entry.file_type().unwrap().is_file());
        let meta = entry.metadata().unwrap();
        let actual = identity(&entry.path());
        let journal = row.journal.as_ref().expect("image has no journal row");
        assert_eq!(journal.backing, Some(actual), "{id} image identity");
        assert_eq!(dev_number(meta.dev()), pool_device);
        assert_eq!(meta.uid(), 0);
        assert_eq!(meta.nlink(), 1);
        if row.prepare_step.unwrap() >= 3 {
            assert_eq!(meta.len(), row.workspace, "{id} funded image bytes");
            assert!(
                meta.blocks() * 512 >= row.workspace,
                "{id} no longer fully funded"
            );
        }
        if row.prepare_step.unwrap() >= 5 {
            // Primary ext4 superblock: magic at 56, filesystem UUID at 104.
            let mut superblock = [0; 120];
            File::open(entry.path())
                .unwrap()
                .read_exact_at(&mut superblock, 1024)
                .unwrap();
            assert_eq!(&superblock[56..58], &[0x53, 0xef]);
            assert_eq!(journal.uuid.as_deref(), Some(&superblock[104..120]));
        }
        println!(
            "{suite} image {id} device={pool_device:?} identity={actual:?} bytes={}",
            meta.len()
        );
        row.image = true;
        assert!(images.insert(meta.ino(), id.to_owned()).is_none());
    }

    // Use kernel backing device/inode, not the presentation path: a linked
    // O_TMPFILE may still be displayed as an anonymous/deleted loop backing.
    let listing = checked(
        "/bin/losetup",
        &[
            "--list",
            "--noheadings",
            "--output",
            "MAJ:MIN,BACK-INO,BACK-MAJ:MIN,RO",
        ],
    );
    for line in listing.lines() {
        let fields: Vec<_> = line.split_ascii_whitespace().collect();
        assert_eq!(fields.len(), 4, "{line}");
        let loop_dev = device(fields[0]);
        let ino = fields[1].parse().unwrap();
        assert_eq!(
            device(fields[2]),
            pool_device,
            "unexpected non-pool loop in disposable VM: {line}"
        );
        let id = images
            .get(&ino)
            .unwrap_or_else(|| panic!("loop {loop_dev:?} has unbound backing inode {ino}"));
        let row = native_row(rows, id, "loop");
        assert_eq!(row.journal.as_ref().unwrap().loop_device, Some(loop_dev));
        assert_eq!(fields[3], "0", "{id} read-only loop");
        let sysfs = PathBuf::from(format!("/sys/dev/block/{}:{}", loop_dev.0, loop_dev.1));
        assert_eq!(
            fs::read_to_string(sysfs.join("loop/autoclear"))
                .unwrap()
                .trim(),
            "1"
        );
        assert_eq!(
            fs::read_to_string(sysfs.join("size"))
                .unwrap()
                .trim()
                .parse::<u64>()
                .unwrap()
                * 512,
            row.workspace
        );
        println!("{suite} loop {id} device={loop_dev:?} backing={pool_device:?}/{ino}");
        assert!(!row.loop_attached, "{id} has multiple loop devices");
        row.loop_attached = true;
        assert!(loops.insert(loop_dev, id.clone()).is_none());
    }
    let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
    let namespace = fs::metadata("/proc/self/ns/mnt").unwrap().ino();
    use rustix::fs::{AtFlags, CWD, StatxFlags, statx};
    let parent = statx(
        CWD,
        mount_dir,
        AtFlags::SYMLINK_NOFOLLOW,
        StatxFlags::MNT_ID,
    )
    .unwrap();
    assert_eq!(
        parent.stx_mask & StatxFlags::MNT_ID.bits(),
        StatxFlags::MNT_ID.bits()
    );
    let prefix = format!("{MOUNTS}/");
    let pool_prefix = format!("{POOL}/");
    for line in mountinfo.lines() {
        let (head, tail) = line.split_once(" - ").unwrap();
        let fields: Vec<_> = head.split_ascii_whitespace().collect();
        let target = fields[4];
        assert!(
            !target.starts_with(&pool_prefix),
            "unexpected mount under pool: {line}"
        );
        let Some(id) = target.strip_prefix(&prefix) else {
            continue;
        };
        let row = native_row(rows, id, "mount");
        assert!(mounted.insert(id), "stacked mount at {target}");
        assert_eq!(
            fields[1].parse::<u64>().unwrap(),
            parent.stx_mnt_id,
            "{id} mount parent"
        );
        let dev = device(fields[2]);
        assert_eq!(
            loops.get(&dev).map(String::as_str),
            Some(id),
            "{id} mount backing loop"
        );
        assert_eq!(fields[3], "/", "{id} filesystem root");
        assert_eq!(tail.split_ascii_whitespace().next(), Some("ext4"));
        let path = Path::new(target);
        let meta = fs::metadata(path).unwrap();
        assert_eq!((dev_number(meta.dev()), meta.ino()), (dev, 2));
        let unique = StatxFlags::from_bits_retain(libc::STATX_MNT_ID_UNIQUE);
        let live = statx(CWD, path, AtFlags::SYMLINK_NOFOLLOW, unique).unwrap();
        assert_eq!(live.stx_mask & unique.bits(), unique.bits());
        let journal = row.journal.as_ref().unwrap();
        // A crash just after mount(2) can leave MountIntent without a receipt.
        if let Some(identity) = journal.mount {
            assert_eq!(identity, (namespace, live.stx_mnt_id));
        } else {
            assert_eq!(row.prepare_step, Some(8));
        }
        println!(
            "{suite} mount {id} ordinary={} unique={} namespace={namespace} device={dev:?}",
            fields[0], live.stx_mnt_id
        );
        row.mount = true;
        row.exec_count = optional(fs::read(path.join("data/exec-count")));
    }

    for entry in fs::read_dir(mount_dir).unwrap().map(Result::unwrap) {
        let name = entry.file_name();
        let id = name.to_str().unwrap();
        let row = native_row(rows, id, "mountpoint");
        assert!(entry.file_type().unwrap().is_dir());
        row.mountpoint = true;
        assert!(targets.insert(id.to_owned()));
        if !row.mount {
            let journal = row.journal.as_ref().expect("mountpoint has no journal row");
            let actual = identity(&entry.path());
            if let Some(expected) = journal.mountpoint {
                assert_eq!(actual, expected, "{id} mountpoint identity");
            } else {
                assert_eq!(row.prepare_step, Some(8));
            }
            println!("{suite} unmounted target {id} identity={actual:?}");
        }
    }
    assert!(mounted.iter().all(|id| targets.contains(*id)));
    images.is_empty() && targets.is_empty() && loops.is_empty()
}

pub(super) fn snapshot(group: &Path, case: &str, barrier: &str) -> Snapshot {
    assert_eq!(group, Path::new(read("unit-cgroup").trim()));
    let slots = if case.starts_with("M04-") { 2 } else { 4 };
    inspect("D10", group, case, barrier, slots)
}

pub(super) fn d09_snapshot(group: &Path, case: &str, barrier: &str) -> Snapshot {
    inspect("D09", group, case, barrier, 1)
}

pub(super) fn d04_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D04", group, "lost-create-response", barrier, 2);
    assert_eq!(
        read("member-launch-count"),
        "launch\n".repeat(launches),
        "D04 {barrier}: launcher invocations"
    );
    println!("D04 launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d02_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D02", group, "trusted-ready-cut", barrier, 2);
    let log = fixture("d02-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D02 {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D02 launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03", group, "teardown-intent", barrier, 1);
    let log = fixture("d03-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03 {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03 launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03c_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03C", group, "teardown-committed", barrier, 1);
    let log = fixture("d03c-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03C {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03C launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03d_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03D", group, "cgroup-empty-remove-blocked", barrier, 1);
    let log = fixture("d03d-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03D {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03D launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03e_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03E", group, "loop-settled", barrier, 1);
    let log = fixture("d03e-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03E {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03E launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03f_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03F", group, "release-commit", barrier, 1);
    let log = fixture("d03f-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03F {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03F launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03g_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect(
        "D03G",
        group,
        "unmounted-before-loop-settlement",
        barrier,
        1,
    );
    let log = fixture("d03g-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03G {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03G launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03h_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03H", group, "unlinked-before-seal", barrier, 1);
    let log = fixture("d03h-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03H {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03H launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03i_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03I", group, "release-committed", barrier, 1);
    let log = fixture("d03i-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03I {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03I launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d03j_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D03J", group, "retained-loop", barrier, 1);
    let log = fixture("d03j-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D03J {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D03J launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08", group, "terminate-during-prepare", barrier, 1);
    let log = fixture("m08-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08 {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08 launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08b_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08B", group, "launcher-gated", barrier, 1);
    let log = fixture("m08b-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08B {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08B launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m09_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M09", group, "busy-remove", barrier, 2);
    let log = fixture("m09-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M09 {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M09 launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m09c_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot("M09C", "cgroup-denied", "m09c", group, barrier, launches)
}

pub(super) fn m09d_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot("M09D", "retained-loop", "m09d", group, barrier, launches)
}

pub(super) fn m09e_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot("M09E", "immutable-unlink", "m09e", group, barrier, launches)
}

pub(super) fn m09f_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot(
        "M09F",
        "empty-leaf-remove",
        "m09f",
        group,
        barrier,
        launches,
    )
}

pub(super) fn m09g_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot(
        "M09G",
        "failed-setup-diagnoses",
        "m09g",
        group,
        barrier,
        launches,
    )
}

pub(super) fn m09h_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot("M09H", "workspace-seal", "m09h", group, barrier, launches)
}

pub(super) fn m09i_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    m09_mode_snapshot(
        "M09I",
        "cgroup-events-denied",
        "m09i",
        group,
        barrier,
        launches,
    )
}

pub(super) fn w05_snapshot(
    group: &Path,
    label: &str,
    barrier: &str,
    slots: u64,
    launches: usize,
) -> Snapshot {
    let observed = inspect("W05", group, label, barrier, slots);
    let log = fixture("w05-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(
            actual, expected,
            "W05 {label} {barrier}: launcher invocations"
        ),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!(
        "W05 launcher witness label={label} barrier={barrier} cumulative_invocations={launches}"
    );
    observed
}

pub(super) fn d02e_snapshot(group: &Path, barrier: &str, slots: u64, launches: usize) -> Snapshot {
    let observed = inspect("D02E", group, "post-create-commit", barrier, slots);
    let log = fixture("d02e-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D02E {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D02E launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d02d_snapshot(group: &Path, barrier: &str, slots: u64, launches: usize) -> Snapshot {
    let observed = inspect("D02D", group, "pre-create-commit", barrier, slots);
    let log = fixture("d02d-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D02D {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D02D launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d02c_snapshot(group: &Path, barrier: &str, slots: u64, launches: usize) -> Snapshot {
    let observed = inspect("D02C", group, "create-before-dispatch", barrier, slots);
    let log = fixture("d02c-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "D02C {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("D02C launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08f_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08F", group, "pre-dispatch", barrier, 1);
    let log = fixture("m08f-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08F {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08F launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08d_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08D", group, "init-pre-ready", barrier, 1);
    let log = fixture("m08d-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08D {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08D launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08e_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08E", group, "ready-race", barrier, 1);
    let log = fixture("m08e-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08E {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08E launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn m08c_snapshot(group: &Path, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M08C", group, "launch-pre-spawn", barrier, 1);
    let log = fixture("m08c-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "M08C {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M08C launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

fn m09_mode_snapshot(
    tag: &str,
    case: &str,
    log_mode: &str,
    group: &Path,
    barrier: &str,
    launches: usize,
) -> Snapshot {
    let observed = inspect(tag, group, case, barrier, 2);
    let log = fixture(&format!("{log_mode}-launch-count"));
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(actual, expected, "{tag} {barrier}: launcher invocations"),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("{tag} launcher witness barrier={barrier} cumulative_invocations={launches}");
    observed
}

pub(super) fn d05_snapshot(group: &Path, case: &str, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("D05", group, case, barrier, 1);
    let log = fixture("d05-launch-count");
    let expected = "launch\n".repeat(launches);
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(
            actual, expected,
            "D05 {case}/{barrier}: launcher invocations"
        ),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!(
        "D05 launcher witness case={case} barrier={barrier} cumulative_invocations={launches}"
    );
    observed
}

#[cfg(feature = "fixture")]
pub(super) fn m07_snapshot(group: &Path, label: &str, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M07", group, label, barrier, 1);
    let log = fixture("m07-launch-count");
    match fs::read_to_string(&log) {
        Ok(actual) => assert_eq!(
            actual,
            "launch\n".repeat(launches),
            "M07 {label}/{barrier}: launcher invocations"
        ),
        Err(error) if launches == 0 && error.kind() == ErrorKind::NotFound => (),
        Err(error) => panic!("read {log:?}: {error}"),
    }
    println!("M07 launcher witness label={label} barrier={barrier} invocations={launches}");
    observed
}

#[cfg(feature = "fixture")]
pub(super) fn m12_snapshot(group: &Path, case: &str, barrier: &str, launches: usize) -> Snapshot {
    let observed = inspect("M12", group, case, barrier, 2);
    assert_eq!(
        fs::read_to_string(fixture("m12-launch-count")).unwrap_or_default(),
        "launch\n".repeat(launches),
        "M12 {case}/{barrier}: launcher invocations"
    );
    println!(
        "M12 launcher witness case={case} barrier={barrier} cumulative_invocations={launches}"
    );
    observed
}

pub(super) fn d06_snapshot(group: &Path, barrier: &str) -> Snapshot {
    inspect("D06", group, "ledger-refusal", barrier, 1)
}

fn inspect(suite: &str, group: &Path, case: &str, barrier: &str, slots: u64) -> Snapshot {
    require_guest(0);
    println!("{suite} snapshot v1 case={case} barrier={barrier}");
    let member = sql();
    let workspace = Connection::open_with_flags(
        Path::new(WORKSPACE).join("workspace.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    member.execute_batch("BEGIN").unwrap();
    workspace.execute_batch("BEGIN").unwrap();
    let store = read("store-id");
    let pool_inode = fs::metadata(POOL).unwrap().ino();
    let (member_epoch, member_store, state_revision): (i64, String, i64) = member.query_one(
        "SELECT owner_epoch, lower(hex(store_uuid)), state_revision FROM metadata WHERE singleton=1", [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    let (workspace_epoch, workspace_store, uid, uuid, inode): (i64, String, u32, Vec<u8>, u64) = workspace.query_one(
        "SELECT owner_epoch, lower(hex(store_uuid)), member_uid, pool_uuid, pool_inode FROM binding WHERE singleton=1",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    ).unwrap();
    assert_eq!(member_store, store.trim());
    assert_eq!(workspace_store, store.trim());
    assert_eq!(
        (uid, uuid.as_slice(), inode),
        (1000, POOL_UUID.to_be_bytes().as_slice(), pool_inode)
    );
    assert!(
        workspace_epoch <= member_epoch,
        "workspace owner ahead of ledger"
    );
    println!(
        "{suite} epochs member={member_epoch} workspace={workspace_epoch} state_revision={state_revision} store={member_store}"
    );

    let mut rows = BTreeMap::new();
    let mut siblings = BTreeMap::new();
    let mut expected_pool = POOL_UUID.to_be_bytes().to_vec();
    expected_pool.extend(pool_inode.to_le_bytes());
    expected_pool.extend(POOL.bytes());
    let (offered_ram, offered_workspace, offered_cores): (u64, u64, Vec<u8>) = member
        .query_one(
            "SELECT ram_bytes, workspace_bytes, cores FROM offer WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        (offered_ram, offered_workspace),
        (RAM as u64 * slots, IMAGE as u64 * slots)
    );
    let (_, offered) = allocation(&offered_cores, slots as usize, &mut siblings);
    for (id, token, phase, ram, bytes, count, cores, pool, pid_limit, rootfs, rootfs_generation) in query(&member,
        "SELECT lower(hex(id)), token, phase, ram_bytes, workspace_bytes, core_count, cores, pool, pid_limit,
                rootfs_id, rootfs_generation FROM instances ORDER BY id",
        |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?, r.get::<_, u64>(3)?, r.get::<_, u64>(4)?,
            r.get::<_, usize>(5)?, r.get::<_, Vec<u8>>(6)?, r.get::<_, Vec<u8>>(7)?, r.get::<_, u32>(8)?,
            r.get::<_, String>(9)?, r.get::<_, [u8; 16]>(10)?)),
    ) {
        assert_eq!((ram, bytes, count, pid_limit), (RAM as u64, IMAGE as u64, 1, 48), "{id} immutable request");
        assert_eq!(pool, expected_pool, "{id} immutable pool");
        assert_eq!((rootfs.as_str(), rootfs_generation), ("fixture", [0x66; 16]));
        let (cores, allocated) = allocation(&cores, count, &mut siblings);
        let row = Row { id: id.clone(), token, phase, cpus: Vec::new(), allocated, cores,
            ram, workspace: bytes, operations: Vec::new(), image: false, mount: false, leaf: false,
            loop_attached: false, mountpoint: false, workspace_state: None, prepare_step: None, remove_step: None,
            exec_count: None, journal: None };
        assert!(rows.insert(id, row).is_none());
    }
    let mut used = BTreeSet::new();
    for (id, cpu) in query(
        &member,
        "SELECT lower(hex(instance_id)), cpu FROM held_cpus ORDER BY cpu",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)),
    ) {
        assert!(used.insert(cpu), "CPU {cpu} is held twice");
        rows.get_mut(&id).unwrap().cpus.push(cpu);
    }
    assert!(used.iter().all(|cpu| offered.binary_search(cpu).is_ok()));
    let (ram, bytes) = rows.values().filter(|r| r.phase != "terminated").fold(
        (0_u64, 0_u64),
        |(ram, bytes), row| {
            (
                ram.checked_add(row.ram).unwrap(),
                bytes.checked_add(row.workspace).unwrap(),
            )
        },
    );
    assert!(ram <= offered_ram && bytes <= offered_workspace);
    println!(
        "{suite} accounting held CPUs={used:?} RAM={ram}/{offered_ram} workspace={bytes}/{offered_workspace}"
    );
    for (id, op) in query(&member, "SELECT lower(hex(n.instance_id)), n.owner_epoch, n.sequence, n.kind, n.settled, r.outcome
        FROM native_operations n LEFT JOIN operation_results r USING(instance_id, sequence) ORDER BY n.instance_id, n.sequence",
        |r| Ok((r.get::<_, String>(0)?, Operation {
            epoch: r.get(1)?, sequence: r.get(2)?, kind: r.get(3)?, settled: r.get(4)?, outcome: r.get(5)?,
        }))) {
        assert!(op.epoch <= member_epoch);
        assert_eq!(op.settled, op.outcome.is_some(), "{id} native operation settlement");
        rows.get_mut(&id).unwrap().operations.push(op);
    }
    workspace_rows(&workspace, &mut rows, workspace_epoch);
    // Pin each database's view only for its SQL reads; never hold read
    // transactions while opening native mounts or collecting kernel inventory.
    drop(workspace);
    drop(member);

    let mut no_leaves = true;
    if let Some(entries) = optional(fs::read_dir(group)) {
        for entry in entries.map(Result::unwrap) {
            if !entry.file_type().unwrap().is_dir() || entry.file_name() == "manager" {
                continue;
            }
            let name = entry.file_name();
            let row = native_row(&mut rows, name.to_str().unwrap(), "cgroup leaf");
            check_leaf(suite, &entry.path(), row);
            row.leaf = true;
            no_leaves = false;
        }
    }
    let storage_empty = storage(suite, &mut rows);
    for row in rows.values() {
        println!("{suite} row {row:?}");
        assert_eq!(
            row.operations
                .iter()
                .filter(|op| op.kind == "setup")
                .count(),
            1,
            "{} duplicated or lost setup",
            row.id
        );
        if row.phase == "terminated" {
            assert!(
                row.cpus.is_empty(),
                "{} released but still holds CPUs",
                row.id
            );
            assert!(
                row.operations.iter().all(|op| op.settled),
                "{} released with unsettled native operations",
                row.id
            );
            assert_eq!(
                row.operations
                    .iter()
                    .filter(|op| op.outcome.as_deref() == Some("removed"))
                    .count(),
                1,
                "{} release must commit exactly once",
                row.id
            );
            assert_eq!(
                row.workspace_state,
                Some(4),
                "{} no workspace tombstone",
                row.id
            );
        } else {
            assert_eq!(
                row.cpus, row.allocated,
                "{} must hold its entire allocation until release",
                row.id
            );
        }
    }
    Snapshot {
        member_epoch,
        workspace_epoch,
        state_revision,
        store: member_store,
        rows,
        native_empty: no_leaves && storage_empty,
    }
}
