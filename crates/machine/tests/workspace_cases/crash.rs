use std::os::unix::process::ExitStatusExt as _;
use std::time::{Duration, Instant, UNIX_EPOCH};

use swactor_machine::protocol::workspace::{LoopId, MountId};

use super::prepare::{
    IMAGE_BYTES, Outputs, assert_funded, image_uuid, live_mount, matching_loop, missing,
    prepare_answer, prepare_request, read_journal,
};
use super::remove::{remove_and_verify, remove_failure};
use super::*;

#[derive(Debug, PartialEq, Eq)]
struct Durable {
    epoch: i64,
    state: u8,
    bytes: u64,
    prepare: (i64, i64, u8, Option<u8>),
    remove: Option<(i64, i64, u8, Option<u8>)>,
    image: Option<(u64, i64, u32)>,
    ext4: Option<[u8; 16]>,
    mount: Option<MountId>,
    loop_device: Option<LoopId>,
    mountpoint: Option<(u64, i64, u32)>,
}

fn durable(f: &Fixture) -> Durable {
    read_journal(f)
        .query_one(
            "SELECT b.owner_epoch, i.state, i.image_bytes, i.prepare_epoch, i.prepare_seq,
                    p.step, p.failure, i.remove_epoch, i.remove_seq, r.step, r.failure,
                    i.image_inode, i.image_birth_seconds, i.image_birth_nanos, i.filesystem_uuid,
                    i.mount_namespace, i.mount_id, i.loop_major, i.loop_minor,
                    m.inode, m.birth_seconds, m.birth_nanos
             FROM instances i JOIN prepare_progress p USING(instance)
             LEFT JOIN remove_progress r USING(instance) LEFT JOIN mountpoints m USING(instance)
             CROSS JOIN binding b WHERE i.instance = ?1",
            [PRIMARY.0.as_slice()],
            |row| {
                let birth = |col| {
                    row.get::<_, Option<u64>>(col)?
                        .map(|ino| {
                            Ok::<_, rusqlite::Error>((ino, row.get(col + 1)?, row.get(col + 2)?))
                        })
                        .transpose()
                };
                Ok(Durable {
                    epoch: row.get(0)?,
                    state: row.get(1)?,
                    bytes: row.get(2)?,
                    prepare: (row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?),
                    remove: row
                        .get::<_, Option<i64>>(7)?
                        .map(|epoch| {
                            Ok::<_, rusqlite::Error>((
                                epoch,
                                row.get(8)?,
                                row.get(9)?,
                                row.get(10)?,
                            ))
                        })
                        .transpose()?,
                    image: birth(11)?,
                    ext4: row.get(14)?,
                    mount: row
                        .get::<_, Option<u64>>(15)?
                        .map(|namespace_inode| {
                            Ok::<_, rusqlite::Error>(MountId {
                                namespace_inode,
                                mount_id: row.get(16)?,
                            })
                        })
                        .transpose()?,
                    loop_device: row
                        .get::<_, Option<u32>>(17)?
                        .map(|major| {
                            Ok::<_, rusqlite::Error>(LoopId {
                                major,
                                minor: row.get(18)?,
                            })
                        })
                        .transpose()?,
                    mountpoint: birth(19)?,
                })
            },
        )
        .unwrap()
}

type ImageIdentity = ((u64, i64, u32), u64, Option<[u8; 16]>);

#[derive(Debug, PartialEq, Eq)]
struct Native {
    image: Option<ImageIdentity>,
    mount: Option<MountId>,
    loop_device: Option<LoopId>,
    directory: Option<(u64, i64, u32)>,
    handoff: bool,
}

fn birth(meta: &fs::Metadata) -> (u64, i64, u32) {
    let stamp = meta.created().unwrap().duration_since(UNIX_EPOCH).unwrap();
    (
        meta.ino(),
        stamp.as_secs().try_into().unwrap(),
        stamp.subsec_nanos(),
    )
}

fn metadata(path: &Path) -> Option<fs::Metadata> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Some(meta),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => panic!("{path:?}: {err}"),
    }
}

fn native(f: &Fixture) -> Native {
    native_snapshot(f, true)
}

fn native_snapshot(f: &Fixture, read_superblock: bool) -> Native {
    let image = f.image(PRIMARY);
    let target = f.mount(PRIMARY);
    let meta = metadata(&image);
    let target_meta = metadata(&target);
    let mounted = target_meta
        .as_ref()
        .is_some_and(|entry| entry.dev() != fs::metadata(&f.mounts).unwrap().dev());
    let mount = mounted.then(|| live_mount(&target));
    let handoff = metadata(&target.join("data")).is_some_and(|data| {
        assert!(data.is_dir());
        assert_eq!(
            (data.uid(), data.gid(), data.mode() & 0o777),
            (MEMBER, 0, 0o700)
        );
        true
    });
    Native {
        image: meta.as_ref().map(|meta| {
            assert!(meta.is_file());
            let uuid = read_superblock.then(|| image_uuid(&image)).flatten();
            (birth(meta), meta.len(), uuid)
        }),
        mount,
        loop_device: meta
            .as_ref()
            .and_then(|meta| matching_loop(&image, meta))
            .map(|(id, _)| id),
        directory: target_meta.as_ref().filter(|_| !mounted).map(birth),
        handoff,
    }
}

fn evidence(cut: &str, point: &str, f: &Fixture) -> (Durable, Native) {
    let durable = durable(f);
    let native = native(f);
    println!("D07 {cut} {point}: {durable:?}; {native:?}");
    (durable, native)
}

struct PendingReply(Option<Child>);

impl PendingReply {
    fn start(owner: &Daemon, request: Request) -> Self {
        let mut cmd = member_exchange_command(&owner.socket, &[&frame(&request)]);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        Self(Some(command_spawn(&mut cmd).unwrap()))
    }

    fn join(mut self) -> Vec<u8> {
        let [reply] = member_replies(
            swactor_process::child_wait_with_output(self.0.take().unwrap()).unwrap(),
        );
        reply
    }
}

impl Drop for PendingReply {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child_kill(child);
            let _ = child_wait(child);
        }
    }
}

fn hard_stop(owner: &mut Daemon) {
    child_kill(&mut owner.child).unwrap();
    assert_eq!(
        child_wait(&mut owner.child).unwrap().signal(),
        Some(libc::SIGKILL)
    );
}

fn at_cut(owner: &mut CutDaemon, cut: &str) {
    let mut marker = String::new();
    assert_ne!(owner.signals.read_line(&mut marker).unwrap(), 0, "{cut}");
    assert_eq!(
        marker.trim_end().strip_prefix("SWACTOR_WORKSPACE_CUT="),
        Some(cut)
    );
}

fn fence(daemon: &Daemon) {
    let req = at_epoch(2, 2, RequestOp::Fence);
    for _ in 0..2 {
        assert_eq!(call(daemon, req), ReplyOp::Fence(Ok(())));
    }
}

fn recovering_inventory(daemon: &Daemon) -> Result<Inventory, Box<Failure>> {
    let ReplyOp::Inspect(PRIMARY, answer) =
        call(daemon, at_epoch(2, 3, RequestOp::Inspect(PRIMARY)))
    else {
        panic!("Inspect reply did not match the requested instance");
    };
    answer.map_err(Box::new)
}

fn remove_primary(f: &Fixture, daemon: &Daemon, loops: &[u8]) {
    remove_and_verify(f, daemon, at_epoch(2, 5, RequestOp::Remove(PRIMARY)), loops);
}

fn prepare(f: &Fixture, instance: InstanceId, epoch: i64, sequence: i64) -> Request {
    let mut req = prepare_request(sequence, instance, f.pool_id(), IMAGE_BYTES);
    req.key.owner_epoch = epoch;
    req
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Effect {
    Empty,
    Linked,
    Funded,
    Formatted,
    Attached,
    Directory,
    Mounted,
    HandedOff,
}

fn check_prepare_cut(cut: &str, step: u8, effect: Effect, row: &Durable, state: &Native) {
    use Effect::*;
    let phase = if step == 11 {
        JournalState::Prepared
    } else {
        JournalState::Preparing
    };
    assert_eq!(
        (row.state, row.bytes, row.prepare, row.remove),
        (phase as u8, IMAGE_BYTES, (1, 1, step, None), None)
    );
    assert_eq!(row.image.is_some(), step >= 1);
    assert_eq!(row.ext4.is_some(), step >= 4);
    assert_eq!(row.loop_device.is_some(), step >= 6);
    assert_eq!(row.mount.is_some(), step >= 9);
    assert_eq!(
        row.mountpoint.is_some(),
        step >= 9
            || (step == 8
                && cut != "prepare-mount-intent-after"
                && cut != "prepare-mountpoint-before")
    );
    assert_eq!(state.image.is_some(), effect >= Linked);
    if let Some((identity, size, uuid)) = state.image {
        assert_eq!(Some(identity), row.image, "{cut}");
        assert_eq!(
            size,
            if effect >= Funded { IMAGE_BYTES } else { 0 },
            "{cut}"
        );
        assert_eq!(
            uuid,
            if effect >= Formatted { row.ext4 } else { None },
            "{cut}"
        );
    }
    assert_eq!(
        state.loop_device,
        if effect >= Attached {
            row.loop_device
        } else {
            None
        }
    );
    assert_eq!(state.mount.is_some(), effect >= Mounted);
    if let Some(mount) = row.mount {
        assert_eq!(state.mount, Some(mount));
    }
    assert_eq!(state.directory.is_some(), effect == Directory);
    if effect == Directory && row.mountpoint.is_some() {
        assert_eq!(state.directory, row.mountpoint);
    }
    assert_eq!(state.handoff, effect >= HandedOff);
}

fn prepare_cut(cut: &str, step: u8, effect: Effect) {
    let f = Fixture::new(cut);
    let _outputs = Outputs::new(&f, [PRIMARY, SECONDARY]);
    let loops = loop_list();
    let sentinel = f.pool.join("sentinel");
    fs::write(&sentinel, SENTINEL).unwrap();
    let mut owner = crash_owner(&f, "old.sock", Some(cut), None);
    let req = prepare(&f, PRIMARY, 1, 1);
    let client = PendingReply::start(&owner.daemon, req);
    at_cut(&mut owner, cut);
    let (mut row, mut state) = evidence(cut, "before death", &f);
    check_prepare_cut(cut, step, effect, &row, &state);
    if effect >= Effect::Funded {
        assert_funded(&f.image(PRIMARY));
    }
    hard_stop(&mut owner.daemon);
    assert!(client.join().is_empty(), "{cut}: killed owner replied");

    // An unmounted AUTOCLEAR mapping is tied to the dead creator's descriptors;
    // a real mount, in contrast, keeps its exact backing and loop alive.
    if state.mount.is_none() && state.loop_device.take().is_some() {
        let deadline = Instant::now() + Duration::from_secs(5);
        while loop_list() != loops {
            assert!(
                Instant::now() < deadline,
                "{cut}: orphan loop stayed attached"
            );
        }
    }
    let daemon = f.serve("old.sock");
    fence(&daemon);
    let (reopened, observed) = evidence(cut, "after Fence", &f);
    row.epoch = 2;
    if step < 11 {
        row.prepare.3 = Some(FailureCode::RecoveryPending as u8);
    }
    assert_eq!((reopened, observed), (row, state));

    let inventory = recovering_inventory(&daemon);
    let unknown_target = cut == "prepare-mountpoint-before";
    let inventory = if unknown_target {
        let err = inventory.unwrap_err();
        assert_eq!(
            (err.code, err.inventory.mount),
            (FailureCode::OwnershipMismatch, O::Error)
        );
        err.inventory
    } else {
        inventory.unwrap()
    };
    let observed = native(&f);
    assert_eq!(inventory.outstanding_prepare, O::Absent);
    if let Some((identity, _, uuid)) = observed.image {
        assert_eq!(
            inventory.file,
            O::Present(FileId {
                filesystem_uuid: POOL_UUID,
                inode: identity.0
            })
        );
        if let Some(uuid) = uuid {
            assert_eq!(inventory.filesystem_uuid, O::Present(uuid));
        }
    }
    if let Some(mount) = observed.mount {
        assert_eq!(inventory.mount, O::Present(mount));
        assert_eq!(
            inventory.loop_device,
            O::Present(observed.loop_device.unwrap())
        );
    }
    if unknown_target {
        let req = at_epoch(2, 4, RequestOp::Remove(PRIMARY));
        assert_eq!(
            remove_failure(&daemon, req).code,
            FailureCode::OwnershipMismatch
        );
        assert_eq!(native(&f), observed);
        assert_eq!(durable(&f).state, JournalState::Tombstoned as u8);
        let sibling = prepare(&f, SECONDARY, 2, 6);
        prepare_answer(call(&daemon, sibling), SECONDARY).unwrap();
        assert_funded(&f.image(SECONDARY));
        remove_and_verify(
            &f,
            &daemon,
            at_epoch(2, 7, RequestOp::Remove(SECONDARY)),
            &loops,
        );
        assert_eq!(native(&f), observed);
        // Only the disposable controller knows that pre-journal mkdir really
        // occurred. It removes its exact observed empty directory, not the daemon.
        fs::remove_dir(f.mount(PRIMARY)).unwrap();
    }
    remove_primary(&f, &daemon, &loops);
    evidence(cut, "after Remove", &f);
    assert_eq!(fs::read(sentinel).unwrap(), SENTINEL);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_d07_prepare_process_crash_matrix() {
    use Effect::*;
    let f = Fixture::new("prepare-accepted-before");
    let _outputs = Outputs::new(&f, [PRIMARY]);
    let before = f.journal(0);
    let loops = loop_list();
    let mut owner = crash_owner(&f, "old.sock", Some("prepare-accepted-before"), None);
    let req = prepare(&f, PRIMARY, 1, 1);
    let client = PendingReply::start(&owner.daemon, req);
    at_cut(&mut owner, "prepare-accepted-before");
    assert_eq!(f.journal(0), before);
    let observed = native(&f);
    assert_eq!(
        observed,
        Native {
            image: None,
            mount: None,
            loop_device: None,
            directory: None,
            handoff: false
        }
    );
    hard_stop(&mut owner.daemon);
    assert!(client.join().is_empty());
    assert_eq!(f.journal(0), before);
    let daemon = f.serve("old.sock");
    fence(&daemon);
    let inv = recovering_inventory(&daemon).unwrap();
    assert_eq!(
        (inv.journal, inv.file, inv.outstanding_prepare),
        (O::Absent, O::Absent, O::Absent)
    );
    assert_eq!(native(&f), observed);
    println!(
        "D07 prepare-accepted-before: no row and no native effects before or after death/Fence: {inv:?}"
    );
    remove_primary(&f, &daemon, &loops);

    prepare_cut("prepare-accepted-after", 0, Empty);
    for (name, prior, next, effect) in [
        ("prepare-file", 0, 1, Empty),
        ("prepare-linked", 1, 2, Linked),
        ("prepare-funded", 2, 3, Funded),
        ("prepare-format-intent", 3, 4, Funded),
        ("prepare-formatted", 4, 5, Formatted),
        ("prepare-loop-intent", 5, 6, Formatted),
        ("prepare-attached", 6, 7, Attached),
        ("prepare-mount-intent", 7, 8, Attached),
        ("prepare-mountpoint", 8, 8, Directory),
        ("prepare-mounted", 8, 9, Mounted),
        ("prepare-handoff-intent", 9, 10, Mounted),
        ("prepare-seal", 10, 11, HandedOff),
    ] {
        for (edge, step) in [("before", prior), ("after", next)] {
            prepare_cut(&format!("{name}-{edge}"), step, effect);
        }
    }
}

fn remove_cut(cut: &str, step: u8, mounted: bool, linked: bool, sealed: bool) {
    let f = Fixture::new(cut);
    let _outputs = Outputs::new(&f, [PRIMARY]);
    let loops = loop_list();
    let sentinel = f.pool.join("sentinel");
    fs::write(&sentinel, SENTINEL).unwrap();
    let mut owner = crash_owner(&f, "old.sock", Some(cut), None);
    let ready = prepare_answer(call(&owner.daemon, prepare(&f, PRIMARY, 1, 1)), PRIMARY).unwrap();
    assert_eq!(ready.journal, O::Present(JournalState::Prepared));
    let original = native(&f);
    let client = PendingReply::start(&owner.daemon, request(9, RequestOp::Remove(PRIMARY)));
    at_cut(&mut owner, cut);
    // Between lease acquisition and unlink the owner holds an exclusive
    // image write lease. Opening the image here would break it and stall.
    let leased = cut.starts_with("remove-loop-settled") || cut.starts_with("remove-unlink-intent");
    let mut row = durable(&f);
    let state = native_snapshot(&f, !leased);
    println!(
        "D07 {cut} before death (superblock observed={}): {row:?}; {state:?}",
        !leased
    );
    let committed = cut != "remove-tombstone-before";
    let expected = if sealed {
        JournalState::Removed
    } else if committed {
        JournalState::Tombstoned
    } else {
        JournalState::Prepared
    };
    let remove = committed.then_some((1, 9, step, None));
    assert_eq!(
        (row.state, row.prepare, row.remove),
        (expected as u8, (1, 1, 11, None), remove)
    );
    let expected_image = original.image.filter(|_| linked);
    assert_eq!(
        state.image,
        expected_image.map(|(id, len, uuid)| (id, len, if leased { None } else { uuid }))
    );
    assert_eq!(state.mount, if mounted { original.mount } else { None });
    assert_eq!(
        state.loop_device,
        if mounted { original.loop_device } else { None }
    );
    assert_eq!(
        state.directory,
        if linked && !mounted {
            row.mountpoint
        } else {
            None
        }
    );
    assert_eq!(state.handoff, mounted);
    hard_stop(&mut owner.daemon);
    assert!(client.join().is_empty());
    let daemon = f.serve("old.sock");
    fence(&daemon);
    let (reopened, observed) = evidence(cut, "after Fence", &f);
    row.epoch = 2;
    if committed && !sealed {
        row.remove.as_mut().unwrap().3 = Some(FailureCode::RecoveryPending as u8);
    }
    assert_eq!(reopened, row);
    assert_eq!(
        observed,
        Native {
            image: expected_image,
            ..state
        }
    );
    let inv = recovering_inventory(&daemon).unwrap();
    assert_eq!(
        (inv.journal, inv.outstanding_remove),
        (O::Present(expected), O::Absent)
    );
    if linked {
        assert_eq!(inv.file, ready.file);
        assert_eq!(inv.filesystem_uuid, ready.filesystem_uuid);
    }
    if mounted {
        assert_eq!(inv.mount, ready.mount);
    }
    remove_primary(&f, &daemon, &loops);
    evidence(cut, "after Remove", &f);
    assert_eq!(fs::read(sentinel).unwrap(), SENTINEL);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_d07_remove_process_crash_matrix() {
    remove_cut("remove-tombstone-before", 0, true, true, false);
    remove_cut("remove-tombstone-after", 0, true, true, false);
    for (name, before, after, mounted, linked) in [
        ("remove-unmount-intent", 0, 1, true, true),
        ("remove-unmounted", 1, 2, false, true),
        ("remove-loop-settled", 2, 3, false, true),
        ("remove-unlink-intent", 3, 4, false, true),
        ("remove-unlinked", 4, 5, false, false),
        ("remove-seal", 5, 5, false, false),
    ] {
        remove_cut(&format!("{name}-before"), before, mounted, linked, false);
        remove_cut(
            &format!("{name}-after"),
            after,
            mounted,
            linked,
            name == "remove-seal",
        );
    }
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w08_delayed_prepare_reply_cannot_override_recovery() {
    let f = Fixture::new("delayed-reply");
    let _outputs = Outputs::new(&f, [PRIMARY, SECONDARY]);
    let loops = loop_list();
    const ENDPOINT: &str = "/run/swactor-w08.sock";
    let mut owner = f.serve(ENDPOINT);
    let sibling = prepare(&f, SECONDARY, 1, 7);
    let sibling_ready = prepare_answer(call(&owner, sibling), SECONDARY).unwrap();
    let sibling_sentinel = f.mount(SECONDARY).join("data/sentinel");
    fs::write(&sibling_sentinel, SENTINEL).unwrap();
    let sibling_loops = loop_list();
    let prior = prepare(&f, PRIMARY, 1, 1);
    let delayed = member(&owner.socket, &frame(&prior));
    let busy = File::open(f.mount(PRIMARY).join("data")).unwrap();
    let remove = request(8, RequestOp::Remove(PRIMARY));
    assert_eq!(remove_failure(&owner, remove).code, FailureCode::Busy);
    assert_eq!(durable(&f).state, JournalState::Tombstoned as u8);
    // Keep the old inode allocated, so the independent observation cannot be
    // confused by an ordinary inode-number reuse in the publication rename.
    let old_socket = File::from(
        rustix::fs::open(
            &owner.socket,
            rustix::fs::OFlags::PATH | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .unwrap(),
    );
    evidence("delayed-reply", "old reply buffered", &f);
    hard_stop(&mut owner);
    assert_eq!(
        Entry::at(&owner.socket).inode,
        old_socket.metadata().unwrap().ino()
    );
    let daemon = f.serve(ENDPOINT);
    assert_ne!(
        Entry::at(&daemon.socket).inode,
        old_socket.metadata().unwrap().ino()
    );
    fence(&daemon);
    let remove = at_epoch(2, 5, RequestOp::Remove(PRIMARY));
    assert_eq!(remove_failure(&daemon, remove).code, FailureCode::Busy);
    assert_eq!(durable(&f).state, JournalState::Tombstoned as u8);
    assert_funded(&f.image(PRIMARY));
    assert_eq!(fs::read(&sibling_sentinel).unwrap(), SENTINEL);
    drop(busy);
    remove_and_verify(&f, &daemon, remove, &sibling_loops);
    let ReplyOp::Inspect(SECONDARY, Ok(after)) =
        call(&daemon, at_epoch(2, 9, RequestOp::Inspect(SECONDARY)))
    else {
        panic!("sibling inventory was lost during same-endpoint recovery");
    };
    assert_eq!(after, sibling_ready);
    assert_eq!(fs::read(&sibling_sentinel).unwrap(), SENTINEL);
    remove_and_verify(
        &f,
        &daemon,
        at_epoch(2, 10, RequestOp::Remove(SECONDARY)),
        &loops,
    );
    println!(
        "W08 replaced owned socket at the same path; busy tombstone and sibling sentinel survived"
    );
    let before = evidence("delayed-reply", "removed in replacement epoch", &f);
    let current = prepare(&f, PRIMARY, 2, 6);
    assert_eq!(decode_reply(&delayed, &current), Err(Error::Identity));
    assert_eq!(
        prepare_answer(decode_reply(&delayed, &prior).unwrap().operation, PRIMARY)
            .unwrap()
            .journal,
        O::Present(JournalState::Prepared)
    );
    for (req, expected) in [
        (prior, FailureCode::StaleEpoch),
        (current, FailureCode::Tombstoned),
    ] {
        assert_eq!(
            prepare_answer(call(&daemon, req), PRIMARY)
                .unwrap_err()
                .code,
            expected
        );
    }
    assert_eq!(evidence("delayed-reply", "old client resolved", &f), before);
    missing(&f.image(PRIMARY));
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_prepare_reply_outlives_header_deadline() {
    let f = Fixture::new("slow-prepare");
    let _outputs = Outputs::new(&f, [PRIMARY, SECONDARY]);
    let loops = loop_list();
    let cut = "prepare-format-intent-after";
    let mut owner = crash_owner(&f, "owner.sock", Some(cut), None);
    let request = prepare(&f, PRIMARY, 1, 1);
    let waiting = PendingReply::start(&owner.daemon, request);
    at_cut(&mut owner, cut);
    // Hold an admitted Prepare beyond the five-second frame-read budget.
    // The unrelated request must still be answered while it is held.
    assert_empty_inventory(inspect(&owner.daemon, 2, SECONDARY).unwrap());
    let mut daemon_signal = [rustix::event::PollFd::new(
        owner.signals.get_ref(),
        rustix::event::PollFlags::IN,
    )];
    let interval = rustix::event::Timespec {
        tv_sec: 6,
        tv_nsec: 0,
    };
    assert_eq!(
        rustix::event::poll(&mut daemon_signal, Some(&interval)).unwrap(),
        0,
        "workspace owner did not stay at the Prepare barrier"
    );
    owner
        .daemon
        .child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"1")
        .unwrap();
    let reply = decode_reply(&waiting.join(), &request).unwrap();
    let inventory = prepare_answer(reply.operation, PRIMARY).unwrap();
    assert_eq!(inventory.journal, O::Present(JournalState::Prepared));
    assert_funded(&f.image(PRIMARY));
    assert!(f.mount(PRIMARY).join("data").is_dir());
    remove_and_verify(
        &f,
        &owner.daemon,
        super::request(3, RequestOp::Remove(PRIMARY)),
        &loops,
    );
    println!(
        "D08/M09 admitted Prepare returned its receipt after the frame-read deadline; sibling observation and final removal verified"
    );
}

struct CreatorTree(PathBuf);

impl CreatorTree {
    fn attach(f: &Fixture, daemon: &Daemon) -> Self {
        let tree = Self(Path::new("/sys/fs/cgroup").join(f.home.file_name().unwrap()));
        fs::create_dir(&tree.0).unwrap();
        fs::write(tree.0.join("cgroup.procs"), daemon.child.id().to_string()).unwrap();
        tree
    }

    fn members(&self) -> Vec<u32> {
        let mut pids = fs::read_to_string(self.0.join("cgroup.procs"))
            .unwrap()
            .split_ascii_whitespace()
            .map(|pid| pid.parse().unwrap())
            .collect::<Vec<_>>();
        pids.sort_unstable();
        pids
    }

    fn empty(&self) {
        until(|| {
            fs::read_to_string(self.0.join("cgroup.events"))
                .unwrap()
                .lines()
                .any(|line| line == "populated 0")
                .then_some(())
        });
        assert!(self.members().is_empty());
    }

    fn kill(&self) {
        fs::write(self.0.join("cgroup.kill"), b"1").unwrap();
        self.empty();
    }
}

impl Drop for CreatorTree {
    fn drop(&mut self) {
        if !thread::panicking() {
            fs::remove_dir(&self.0).unwrap();
        }
        // The independent guest/host watchdogs own emergency tree cleanup.
    }
}

fn until<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "workspace crash barrier timed out"
        );
    }
}

fn published_pid(f: &Fixture, name: &str) -> u32 {
    until(|| match fs::read_to_string(f.home.join(name)) {
        Ok(pid) => Some(pid.parse().unwrap()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => panic!("{name}: {error}"),
    })
}

#[derive(Clone, Copy)]
enum Settlement {
    ParentDeath,
    LateFormat,
    TreeKill,
}

fn crash_formatter(cut: &str, settlement: Settlement) {
    let parent_death = matches!(settlement, Settlement::ParentDeath);
    let f = Fixture::new(cut);
    let _outputs = Outputs::new(&f, [PRIMARY]);
    let loops = loop_list();
    let fifo = f.home.join("formatter.fifo");
    let mut mkfifo = Command::new("/bin/busybox");
    mkfifo.arg("mkfifo").arg(&fifo);
    success(mkfifo);
    let mut owner = crash_owner(
        &f,
        "old.sock",
        None,
        Some(if parent_death {
            "parent-death"
        } else {
            "survivor"
        }),
    );
    let tree = CreatorTree::attach(&f, &owner.daemon);
    let req = prepare(&f, PRIMARY, 1, 1);
    let client = PendingReply::start(&owner.daemon, req);
    let formatter = published_pid(&f, "formatter.pid");
    let mut members = vec![owner.daemon.child.id(), formatter];
    let survivors = if parent_death {
        Vec::new()
    } else {
        let descendant = published_pid(&f, "descendant.pid");
        let utility = published_pid(&f, "mke2fs.pid");
        let pid = rustix::process::Pid::from_raw(descendant.try_into().unwrap()).unwrap();
        assert_eq!(rustix::process::getpgid(Some(pid)).unwrap(), pid);
        let proc = Path::new("/proc").join(utility.to_string());
        assert_eq!(
            fs::read_link(proc.join("exe")).unwrap(),
            Path::new("/usr/sbin/mke2fs")
        );
        assert!(
            fs::read_to_string(proc.join("status"))
                .unwrap()
                .lines()
                .any(|line| line.starts_with("State:\tt (tracing stop)"))
        );
        let mut pids = vec![descendant, utility];
        pids.sort_unstable();
        members.extend_from_slice(&pids);
        pids
    };
    members.sort_unstable();
    assert_eq!(tree.members(), members);
    println!("D07 {cut} old owner/creator/descendant in fixture cgroup: {members:?}");

    let (mut row, mut observed) = evidence(cut, "utility outstanding", &f);
    let effect = if observed.image.as_ref().unwrap().2.is_some() {
        Effect::Formatted
    } else {
        Effect::Funded
    };
    check_prepare_cut(cut, 4, effect, &row, &observed);
    assert_funded(&f.image(PRIMARY));
    let new_fence = at_epoch(2, 2, RequestOp::Fence);
    for _ in 0..2 {
        assert_eq!(
            call(&owner.daemon, new_fence),
            ReplyOp::Fence(Err(FailureCode::RecoveryPending))
        );
    }
    let inv = recovering_inventory(&owner.daemon).unwrap();
    assert_eq!(
        inv.outstanding_prepare,
        O::Present(Mutation {
            owner_epoch: 1,
            sequence: 1
        })
    );
    row.epoch = 2;
    assert_eq!(durable(&f), row);
    hard_stop(&mut owner.daemon);
    assert!(client.join().is_empty());

    if !survivors.is_empty() {
        until(|| (tree.members() == survivors).then_some(()));
        f.rejection(
            "serve",
            "premature.sock",
            MEMBER,
            STORE,
            "owner is already active",
        );
        let (journal, state) = evidence(cut, "replacement refused with surviving creator", &f);
        assert_eq!((&journal, &state), (&row, &observed));
        if matches!(settlement, Settlement::LateFormat) {
            OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&fifo)
                .unwrap()
                .write_all(b"1")
                .unwrap();
            tree.empty();
            let log = fs::read_to_string(f.home.join("descendant.log")).unwrap();
            assert!(log.contains("SWACTOR_MKFS_EXIT=0"), "{log}");
            observed.image.as_mut().unwrap().2 = row.ext4;
        } else {
            tree.kill();
        }
    } else {
        tree.empty();
    }
    let (journal, state) = evidence(cut, "whole tree settled", &f);
    assert_eq!((&journal, &state), (&row, &observed));
    assert_funded(&f.image(PRIMARY));
    let daemon = f.serve("old.sock");
    fence(&daemon);
    row.prepare.3 = Some(FailureCode::RecoveryPending as u8);
    assert_eq!(evidence(cut, "after Fence", &f), (row, observed));
    let recovered = recovering_inventory(&daemon).unwrap();
    let (identity, _, uuid) = native(&f).image.unwrap();
    assert_eq!(
        recovered.file,
        O::Present(FileId {
            filesystem_uuid: POOL_UUID,
            inode: identity.0
        })
    );
    assert_eq!(recovered.outstanding_prepare, O::Absent);
    if let Some(uuid) = uuid {
        assert_eq!(recovered.filesystem_uuid, O::Present(uuid));
    }
    remove_primary(&f, &daemon, &loops);
    let before = evidence(cut, "after Remove", &f);
    for (request, error) in [
        (req, FailureCode::StaleEpoch),
        (prepare(&f, PRIMARY, 2, 6), FailureCode::Tombstoned),
    ] {
        assert_eq!(
            prepare_answer(call(&daemon, request), PRIMARY)
                .unwrap_err()
                .code,
            error
        );
    }
    assert_eq!(evidence(cut, "after delayed Prepare", &f), before);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_d07_formatter_survival_and_whole_tree_shutdown() {
    crash_formatter("formatter-parent-death", Settlement::ParentDeath);
    crash_formatter("formatter-late-write", Settlement::LateFormat);
    crash_formatter("formatter-tree-kill", Settlement::TreeKill);
}
