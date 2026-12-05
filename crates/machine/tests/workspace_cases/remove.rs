use std::time::{Duration, Instant};

use rusqlite::OptionalExtension as _;
use rustix::fs::{FlockOperation, flock};

use super::prepare::{
    IMAGE_BYTES, Outputs, assert_funded, assert_no_mount, assert_prepared, matching_loop, missing,
    prepare_answer, prepare_request, read_journal,
};
use super::*;

fn remove_answer(daemon: &Daemon, req: Request) -> Result<Inventory, Box<Failure>> {
    let RequestOp::Remove(instance) = req.operation else {
        panic!("expected Remove: {req:?}")
    };
    match call(daemon, req) {
        ReplyOp::Remove(id, result) if id == instance => result.map_err(Box::new),
        other => panic!("unexpected Remove reply: {other:?}"),
    }
}

pub(super) fn remove_failure(daemon: &Daemon, req: Request) -> Failure {
    *remove_answer(daemon, req).unwrap_err()
}

fn journal_state(db: &Connection, instance: InstanceId) -> Option<u8> {
    db.query_row(
        "SELECT state FROM instances WHERE instance = ?1",
        [instance.0.as_slice()],
        |row| row.get(0),
    )
    .optional()
    .unwrap()
}

fn assert_state(db: &Connection, instance: InstanceId, expected: JournalState) {
    assert_eq!(journal_state(db, instance), Some(expected as u8));
}

fn assert_native_absence(fixture: &Fixture, instance: InstanceId, expected_loops: &[u8]) {
    assert_no_mount(&fixture.mount(instance));
    missing(&fixture.mount(instance));
    missing(&fixture.image(instance));
    assert_eq!(loop_list(), expected_loops);
}

pub(super) fn remove_and_verify(
    fixture: &Fixture,
    daemon: &Daemon,
    req: Request,
    expected_loops: &[u8],
) {
    let RequestOp::Remove(instance) = req.operation else {
        panic!("expected Remove: {req:?}")
    };
    let inventory = remove_answer(daemon, req).unwrap();
    assert_eq!(inventory.journal, O::Present(JournalState::Removed));
    assert_eq!(inventory.outstanding_prepare, O::Absent);
    assert_eq!(inventory.outstanding_remove, O::Absent);
    assert_eq!(inventory.file, O::Absent);
    assert_eq!(inventory.mount, O::Absent);
    assert_eq!(inventory.filesystem_uuid, O::Absent);
    assert_eq!(inventory.loop_device, O::Absent);
    assert_eq!(inventory.loop_backing, O::Absent);
    assert_eq!(inventory.open_image_references, O::Absent);
    assert_state(&read_journal(fixture), instance, JournalState::Removed);
    assert_native_absence(fixture, instance, expected_loops);
}

fn assert_busy(daemon: &Daemon, db: &Connection, req: Request) {
    let failure = remove_failure(daemon, req);
    assert_eq!(failure.code, FailureCode::Busy, "{failure:?}");
    assert_eq!(
        failure.inventory.journal,
        O::Present(JournalState::Tombstoned)
    );
    let RequestOp::Remove(instance) = req.operation else {
        unreachable!()
    };
    assert_state(db, instance, JournalState::Tombstoned);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w06_busy_mount_loop_and_image_require_explicit_remove_retry() {
    let fixture = Fixture::new("w06");
    let outputs = Outputs::new(&fixture, [PRIMARY, SECONDARY]);
    let daemon = fixture.serve("serve.sock");
    let before = loop_list();
    let db = read_journal(&fixture);
    let pool = fixture.pool_id();

    let sibling = prepare_request(20, SECONDARY, pool, IMAGE_BYTES);
    let sibling_ready = prepare_answer(call(&daemon, sibling), SECONDARY).unwrap();
    outputs.record_backing(SECONDARY);
    assert_prepared(&fixture, SECONDARY, 20, sibling_ready);
    let sibling_mount = mount_record(&fixture.mount(SECONDARY));
    let sibling_file = fixture.mount(SECONDARY).join("data/sentinel");
    fs::write(&sibling_file, SENTINEL).unwrap();
    let sibling_loops = loop_list();

    let setup = prepare_request(21, PRIMARY, pool, IMAGE_BYTES);
    let ready = prepare_answer(call(&daemon, setup), PRIMARY).unwrap();
    outputs.record_backing(PRIMARY);
    assert_prepared(&fixture, PRIMARY, 21, ready);
    let image = fixture.image(PRIMARY);
    let target = fixture.mount(PRIMARY);
    let native = fs::metadata(&image).unwrap();
    let mapping = matching_loop(&image, &native).unwrap();
    let mounted = mount_record(&target);
    let loops = loop_list();
    let check_sibling = || {
        assert_eq!(inspect(&daemon, 22, SECONDARY).unwrap(), sibling_ready);
        assert_eq!(mount_record(&fixture.mount(SECONDARY)), sibling_mount);
        assert_eq!(fs::read(&sibling_file).unwrap(), SENTINEL);
        assert_funded(&fixture.image(SECONDARY));
    };

    // A directory FD pins the exact mount. A lazy unmount would remove it from
    // mountinfo and fail this assertion even while the directory FD still works.
    let held_mount = File::open(target.join("data")).unwrap();
    let remove = request(23, RequestOp::Remove(PRIMARY));
    assert_busy(&daemon, &db, remove);
    assert_eq!(mount_record(&target), mounted);
    assert_eq!(loop_list(), loops);
    assert_funded(&image);
    check_sibling();
    drop(held_mount);

    // Pin the loop separately; ordinary unmount is now possible, but detach
    // cannot complete and the backing is still funded and named.
    let held_loop = File::open(&mapping.1).unwrap();
    let remove = request(24, RequestOp::Remove(PRIMARY));
    assert_busy(&daemon, &db, remove);
    assert_no_mount(&target);
    assert_eq!(matching_loop(&image, &native), Some(mapping));
    assert_funded(&image);
    check_sibling();
    drop(held_loop);
    let deadline = Instant::now() + Duration::from_secs(10);
    while loop_list() != sibling_loops {
        assert!(
            Instant::now() < deadline,
            "the unmounted loop did not autoclear"
        );
    }

    // An ordinary read-only backing FD is independent of a loop or mount.
    let held_image = File::open(&image).unwrap();
    let remove = request(25, RequestOp::Remove(PRIMARY));
    assert_busy(&daemon, &db, remove);
    let named = fs::metadata(&image).unwrap();
    assert_eq!(
        (named.dev(), named.ino(), named.created().unwrap()),
        (native.dev(), native.ino(), native.created().unwrap())
    );
    assert_funded(&image);
    assert_eq!(loop_list(), sibling_loops);
    check_sibling();
    drop(held_image);

    // Metadata-only references can outlive unlink without breaking a lease.
    // The native receipt must stay held until this exact inode is evicted.
    let held_path = File::from(
        rustix::fs::open(
            &image,
            rustix::fs::OFlags::PATH | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .unwrap(),
    );
    assert_busy(&daemon, &db, remove);
    let pinned = held_path.metadata().unwrap();
    assert_eq!((pinned.dev(), pinned.ino()), (native.dev(), native.ino()));
    assert!(pinned.blocks() * 512 >= IMAGE_BYTES);
    println!(
        "busy backing inode {} has {} link(s)",
        pinned.ino(),
        pinned.nlink()
    );
    drop(held_path);

    remove_and_verify(&fixture, &daemon, remove, &sibling_loops);
    remove_and_verify(&fixture, &daemon, remove, &sibling_loops);
    assert_eq!(
        prepare_answer(call(&daemon, setup), PRIMARY)
            .unwrap_err()
            .code,
        FailureCode::Tombstoned
    );
    check_sibling();
    remove_and_verify(
        &fixture,
        &daemon,
        request(26, RequestOp::Remove(SECONDARY)),
        &before,
    );
}

fn await_journal(
    daemon: &Daemon,
    db: &Connection,
    inspect: Request,
    instance: InstanceId,
    expected: JournalState,
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while journal_state(db, instance) != Some(expected as u8) {
        assert!(
            Instant::now() < deadline,
            "waiting for {instance:?} to reach {expected:?}"
        );
        // Drive an actual independent read through the daemon while the other
        // process owns the outstanding request. The SQL row is the barrier.
        assert!(matches!(call(daemon, inspect), ReplyOp::Inspect(id, _) if id == instance));
    }
}

#[derive(Default)]
struct PendingMember(Option<Child>);

impl Drop for PendingMember {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child_kill(child);
            let _ = child_wait(child);
        }
    }
}

fn assert_fence(daemon: &Daemon, req: Request, expected: Result<(), FailureCode>) {
    assert_eq!(call(daemon, req), ReplyOp::Fence(expected));
}

fn assert_epoch(db: &Connection, expected: i64) {
    let epoch: i64 = db
        .query_one("SELECT owner_epoch FROM binding", [], |row| row.get(0))
        .unwrap();
    assert_eq!(epoch, expected);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w08_fence_drains_accepted_prepare_and_tombstones_survive_reopen() {
    let fixture = Fixture::new("w08");
    let _outputs = Outputs::new(&fixture, [PRIMARY]);
    let daemon = fixture.serve("serve.sock");
    let before = loop_list();
    let db = read_journal(&fixture);
    let pool = fixture.pool_id();
    let prepare = prepare_request(30, PRIMARY, pool, IMAGE_BYTES);
    let old_remove = request(31, RequestOp::Remove(PRIMARY));
    let fence = at_epoch(2, 32, RequestOp::Fence);
    let never_created = at_epoch(2, 33, RequestOp::Remove(SECONDARY));
    let mut next_prepare = prepare_request(34, SECONDARY, pool, IMAGE_BYTES);
    next_prepare.key.owner_epoch = 2;
    assert_epoch(&db, 1);

    {
        let mut creator = PendingMember::default();
        // The production allocator blocks on this pool lock only after it has
        // committed acceptance. Drop the lock before reaping the client.
        let barrier = File::open(&fixture.pool).unwrap();
        flock(&barrier, FlockOperation::LockExclusive).unwrap();
        let mut command = member_exchange_command(&daemon.socket, &[&frame(&prepare)]);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        creator.0 = Some(command_spawn(&mut command).unwrap());
        await_journal(
            &daemon,
            &db,
            request(35, RequestOp::Inspect(PRIMARY)),
            PRIMARY,
            JournalState::Preparing,
        );
        let pending = inspect(&daemon, 35, PRIMARY).unwrap();
        assert_eq!(pending.journal, O::Present(JournalState::Preparing));
        assert_eq!(
            pending.outstanding_prepare,
            O::Present(Mutation {
                owner_epoch: 1,
                sequence: 30
            })
        );
        assert!(
            child_try_wait(creator.0.as_mut().unwrap())
                .unwrap()
                .is_none()
        );
        assert_native_absence(&fixture, PRIMARY, &before);
        assert_eq!(remove_failure(&daemon, old_remove).code, FailureCode::Busy);
        assert_state(&db, PRIMARY, JournalState::Tombstoned);
        let tombstoned = inspect(&daemon, 44, PRIMARY).unwrap();
        assert_eq!(tombstoned.journal, O::Present(JournalState::Tombstoned));
        assert_eq!(tombstoned.outstanding_prepare, pending.outstanding_prepare);
        assert_native_absence(&fixture, PRIMARY, &before);

        assert_fence(&daemon, fence, Err(FailureCode::RecoveryPending));
        assert_epoch(&db, 2);
        assert_fence(&daemon, fence, Err(FailureCode::RecoveryPending));
        assert_fence(
            &daemon,
            request(36, RequestOp::Fence),
            Err(FailureCode::StaleEpoch),
        );
        assert_eq!(
            inspect(&daemon, 37, PRIMARY).unwrap_err().code,
            FailureCode::StaleEpoch
        );
        assert_eq!(
            prepare_answer(call(&daemon, prepare), PRIMARY)
                .unwrap_err()
                .code,
            FailureCode::StaleEpoch
        );
        assert_eq!(
            remove_failure(&daemon, old_remove).code,
            FailureCode::StaleEpoch
        );
        assert_eq!(
            prepare_answer(call(&daemon, next_prepare), SECONDARY)
                .unwrap_err()
                .code,
            FailureCode::RecoveryPending
        );
        assert_eq!(
            remove_failure(&daemon, never_created).code,
            FailureCode::RecoveryPending
        );
        assert_eq!(journal_state(&db, SECONDARY), None);
        assert!(
            child_try_wait(creator.0.as_mut().unwrap())
                .unwrap()
                .is_none()
        );
        drop(barrier);
        let [reply] = member_replies(
            swactor_process::child_wait_with_output(creator.0.take().unwrap()).unwrap(),
        );
        if !reply.is_empty() {
            let reply = decode_reply(&reply, &prepare).unwrap().operation;
            assert!(
                prepare_answer(reply, PRIMARY).is_err(),
                "accepted Prepare published readiness after tombstone"
            );
        }
    }

    assert_fence(&daemon, fence, Ok(()));
    assert_epoch(&db, 2);
    assert_state(&db, PRIMARY, JournalState::Tombstoned);
    let retry = at_epoch(2, 39, RequestOp::Remove(PRIMARY));
    {
        // Reject just the final durable acknowledgment, after the worker has
        // returned from normal native cleanup; no live utility is interrupted.
        let fault = Connection::open(fixture.state.join("workspace.sqlite3")).unwrap();
        fault
            .execute_batch(
                "CREATE TRIGGER fixture_remove_completion BEFORE UPDATE OF state ON instances
             WHEN NEW.state = 4 BEGIN SELECT RAISE(ABORT, 'fixture Remove completion fault'); END;",
            )
            .unwrap();
        let failure = remove_failure(&daemon, retry);
        assert_eq!(failure.code, FailureCode::RecoveryPending);
        assert_eq!(
            failure.inventory.journal,
            O::Present(JournalState::Tombstoned)
        );
        assert_eq!(
            failure.inventory.outstanding_remove,
            O::Present(Mutation {
                owner_epoch: 1,
                sequence: 31
            })
        );
        assert_state(&db, PRIMARY, JournalState::Tombstoned);
        assert_native_absence(&fixture, PRIMARY, &before);
        fault
            .execute_batch("DROP TRIGGER fixture_remove_completion;")
            .unwrap();
    }

    // Submit a never-created Remove as the real member but abandon the reply.
    // The independent journal is the barrier proving the operation completed.
    let mut abandon = member_exchange_command(&daemon.socket, &[&frame(&never_created)]);
    abandon.env("SWACTOR_VM_MEMBER_ABANDON", "1");
    success(abandon);
    await_journal(
        &daemon,
        &db,
        at_epoch(2, 45, RequestOp::Inspect(SECONDARY)),
        SECONDARY,
        JournalState::Removed,
    );
    assert_state(&db, PRIMARY, JournalState::Tombstoned);
    drop(daemon);

    let daemon = fixture.serve("reopened.sock");
    assert_epoch(&db, 2);
    assert_fence(&daemon, fence, Ok(()));
    assert_fence(
        &daemon,
        request(38, RequestOp::Fence),
        Err(FailureCode::StaleEpoch),
    );
    assert_state(&db, PRIMARY, JournalState::Tombstoned);
    assert_state(&db, SECONDARY, JournalState::Removed);
    let ReplyOp::Inspect(_, recovered) =
        call(&daemon, at_epoch(2, 43, RequestOp::Inspect(PRIMARY)))
    else {
        panic!("unexpected reply to Inspect after restart");
    };
    let recovered = recovered.unwrap();
    assert_eq!(recovered.journal, O::Present(JournalState::Tombstoned));
    assert_eq!(recovered.outstanding_remove, O::Absent);
    assert_native_absence(&fixture, PRIMARY, &before);
    remove_and_verify(&fixture, &daemon, retry, &before);
    remove_and_verify(&fixture, &daemon, never_created, &before);

    let later_fence = at_epoch(3, 40, RequestOp::Fence);
    assert_fence(&daemon, later_fence, Ok(()));
    assert_fence(&daemon, fence, Err(FailureCode::StaleEpoch));
    assert_epoch(&db, 3);
    for (sequence, instance) in [(41, PRIMARY), (42, SECONDARY)] {
        let mut late = prepare_request(sequence, instance, pool, IMAGE_BYTES);
        late.key.owner_epoch = 3;
        assert_eq!(
            prepare_answer(call(&daemon, late), instance)
                .unwrap_err()
                .code,
            FailureCode::Tombstoned
        );
        assert_state(&db, instance, JournalState::Removed);
        assert_native_absence(&fixture, instance, &before);
    }
}
