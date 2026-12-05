use std::ffi::{CStr, c_char, c_int, c_void};
use std::io::Read;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

use swactor_machine::store::{CreateOutcome, LifecycleAction, OwnedResources, SetupResult};

use super::{
    Fixture, IMAGE, Ledger, PAGE, StoreError, Worker, counts, emit, ffi, lifecycle, metadata,
    minimal, private_tempdir, raw, token, worker_command,
};

use crate::wal_fault;

fn install(path: &Path, fixture: &Fixture) -> Ledger {
    let mut ledger = Ledger::install(path).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores[..1], PAGE, IMAGE))
        .unwrap();
    ledger
}

static STOP_BEFORE_COMMIT: AtomicBool = AtomicBool::new(false);

unsafe extern "C" fn commit_barrier(
    _: *mut c_void,
    op: c_int,
    a: *const c_char,
    _: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    if STOP_BEFORE_COMMIT.load(Ordering::Relaxed) && op == ffi::SQLITE_TRANSACTION && !a.is_null()
        // SAFETY: for SQLITE_TRANSACTION SQLite supplies the operation as a C string.
        && unsafe { CStr::from_ptr(a) } == c"COMMIT"
    {
        emit("cut reached");
        let _ = std::io::stdin().read_exact(&mut [0]);
        return ffi::SQLITE_DENY;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn register_barrier(
    db: *mut ffi::sqlite3,
    _: *mut *mut c_char,
    _: *const ffi::sqlite3_api_routines,
) -> c_int {
    // SAFETY: SQLite passes the live connection for the duration of initialization.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(commit_barrier), ptr::null_mut()) }
}

#[test]
fn d02_d03_sigkill_at_real_create_ready_terminate_and_release_boundaries() {
    const CUTS: [(i64, &str, (i64, i64, i64)); 8] = [
        (1, "absent", (0, 0, 0)),
        (2, "pending", (1, 2, 1)),
        (2, "pending", (1, 2, 1)),
        (3, "running", (1, 2, 1)),
        (3, "running", (1, 2, 1)),
        (4, "shutting_down", (1, 2, 2)),
        (4, "shutting_down", (1, 2, 2)),
        (5, "terminated", (1, 0, 2)),
    ];
    let fixture = Fixture::new();
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        let cut: usize = std::env::var("SWACTOR_SQL_CUT").unwrap().parse().unwrap();
        // SAFETY: the child only registers the connection authorizer, without recursive SQLite calls.
        unsafe { rusqlite::auto_extension::register_auto_extension(register_barrier) }.unwrap();
        let mut ledger = install(Path::new(&path), &fixture);
        let stop_at = |index| {
            if cut == index {
                emit("cut reached");
                let _ = std::io::stdin().read_exact(&mut [0]);
                panic!("controller did not kill the fixture child");
            }
        };
        STOP_BEFORE_COMMIT.store(cut == 0, Ordering::Relaxed);
        let CreateOutcome::Accepted { instance, setup } = ledger
            .create(&token("cut"), &minimal(), fixture.ready())
            .unwrap()
        else {
            panic!("expected fresh token")
        };
        stop_at(1);
        let resources = lifecycle::RESOURCES;
        STOP_BEFORE_COMMIT.store(cut == 2, Ordering::Relaxed);
        assert_eq!(
            ledger
                .setup_finished(
                    instance.id,
                    setup,
                    SetupResult::Ready(lifecycle::ready(&instance)),
                    resources
                )
                .unwrap(),
            LifecycleAction::None
        );
        stop_at(3);
        STOP_BEFORE_COMMIT.store(cut == 4, Ordering::Relaxed);
        let cleanup = lifecycle::cleanup(ledger.terminate(instance.id).unwrap());
        stop_at(5);
        STOP_BEFORE_COMMIT.store(cut == 6, Ordering::Relaxed);
        ledger
            .cleanup_finished(instance.id, cleanup, lifecycle::absent(resources))
            .unwrap();
        stop_at(7);
        panic!("bad cut");
    }

    for (cut, (revision, expected_phase, rows)) in CUTS.into_iter().enumerate() {
        let directory = private_tempdir();
        let mut child = Worker::new(worker_command(
            "admission::persistence::d02_d03_sigkill_at_real_create_ready_terminate_and_release_boundaries", directory.path(),
        ).env("SWACTOR_SQL_CUT", cut.to_string()).spawn().unwrap());
        assert_eq!(child.receive(), "cut reached");
        let db = raw(directory.path());
        let before = metadata(&db);
        assert_eq!(
            (before.state_revision, counts(&db)),
            (revision, rows),
            "cut={cut}"
        );
        let state = |db: &rusqlite::Connection| -> String {
            db.query_row(
                "SELECT coalesce((SELECT phase FROM instances), 'absent')",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(state(&db), expected_phase);
        drop(db);
        child.child.kill().unwrap();
        assert_eq!(child.child.wait().unwrap().signal(), Some(libc::SIGKILL));
        let mut ledger = Ledger::open(directory.path(), before.store_id).unwrap();
        let db = raw(directory.path());
        assert_eq!(
            (metadata(&db).state_revision, counts(&db), state(&db)),
            (revision, rows, expected_phase.into())
        );
        assert_eq!(
            ledger.metadata().unwrap().owner_epoch,
            before.owner_epoch + 1
        );
        if rows.0 == 1 {
            assert!(matches!(
                ledger.create(&token("cut"), &minimal(), None),
                Ok(CreateOutcome::Replay(_))
            ));
            assert_eq!(counts(&db), rows);
        }
    }
}

#[test]
fn d05_wal_faults_never_publish_partial_create_or_release() {
    let fixture = Fixture::new();
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        let injected: i32 = std::env::var("SWACTOR_VFS_FAULT").unwrap().parse().unwrap();
        let release = std::env::var_os("SWACTOR_VFS_RELEASE").is_some();
        let _vfs = wal_fault::register_vfs();
        let mut ledger = install(Path::new(&path), &fixture);
        let cleanup = if release {
            let CreateOutcome::Accepted { instance, setup } = ledger
                .create(&token("target"), &minimal(), fixture.ready())
                .unwrap()
            else {
                panic!("expected fresh token")
            };
            ledger.terminate(instance.id).unwrap();
            Some(lifecycle::cleanup(
                ledger
                    .setup_finished(
                        instance.id,
                        setup,
                        SetupResult::Cancelled,
                        OwnedResources::default(),
                    )
                    .unwrap(),
            ))
        } else {
            None
        };
        emit("before fault");
        std::io::stdin().read_exact(&mut [0]).unwrap();
        wal_fault::arm(injected);
        let result = if let Some(intent) = cleanup {
            ledger
                .cleanup_finished(
                    intent.instance_id,
                    intent,
                    lifecycle::absent(OwnedResources::default()),
                )
                .map(|_| ())
        } else {
            ledger
                .create(&token("target"), &minimal(), fixture.ready())
                .map(|_| ())
        };
        assert!(
            matches!(result, Err(StoreError::CommitUnresolved(error)) if error.sqlite_error().unwrap().extended_code == injected)
        );
        wal_fault::assert_consumed();
        assert!(matches!(
            ledger.create(&token("other"), &minimal(), fixture.ready()),
            Err(StoreError::ReopenRequired)
        ));
        emit("commit failed and owner withheld");
        let _ = std::io::stdin().read_exact(&mut [0]);
        return;
    }

    for fault in [
        ffi::SQLITE_IOERR_WRITE,
        ffi::SQLITE_IOERR_FSYNC,
        ffi::SQLITE_FULL,
    ] {
        for release in [false, true] {
            let directory = private_tempdir();
            let mut command = worker_command(
                "admission::persistence::d05_wal_faults_never_publish_partial_create_or_release",
                directory.path(),
            );
            command
                .env("SWACTOR_VFS_FAULT", fault.to_string())
                .env_remove("SWACTOR_VFS_RELEASE");
            if release {
                command.env("SWACTOR_VFS_RELEASE", "1");
            }
            let mut child = Worker::new(command.spawn().unwrap());
            assert_eq!(child.receive(), "before fault");
            let db = raw(directory.path());
            let before = metadata(&db);
            let old = counts(&db);
            assert_eq!(old, if release { (1, 2, 2) } else { (0, 0, 0) });
            drop(db);
            child.proceed();
            assert_eq!(child.receive(), "commit failed and owner withheld");
            if fault == ffi::SQLITE_FULL {
                let db = raw(directory.path());
                assert_eq!(metadata(&db), before);
                assert_eq!(counts(&db), old, "full WAL published changes before reopen");
            }
            child.child.kill().unwrap();
            assert_eq!(child.child.wait().unwrap().signal(), Some(libc::SIGKILL));
            let ledger = Ledger::open(directory.path(), before.store_id).unwrap();
            let db = raw(directory.path());
            let new = if release { (1, 0, 2) } else { (1, 2, 1) };
            let after = counts(&db);
            assert!(
                after == old || after == new,
                "fault {fault}, release {release}: {after:?}"
            );
            if fault == ffi::SQLITE_FULL {
                assert_eq!(after, old, "full WAL published changes after reopen");
                if release {
                    let unsettled: i64 = db.query_row(
                        "SELECT count(*) FROM native_operations WHERE kind = 'teardown' AND settled = 0",
                        [],
                        |r| r.get(0),
                    ).unwrap();
                    assert_eq!(unsettled, 1);
                }
            }
            assert_eq!(
                ledger.metadata().unwrap().state_revision,
                before.state_revision + i64::from(after == new)
            );
            if after != (0, 0, 0) {
                let row: (i64, i64, String) = db.query_row("SELECT ram_bytes, workspace_bytes, phase FROM instances WHERE token = 'target'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
                let expected = if release {
                    if after == new {
                        "terminated"
                    } else {
                        "shutting_down"
                    }
                } else {
                    "pending"
                };
                assert_eq!(row, (PAGE, IMAGE, expected.into()));
            }
            println!("VFS cut {fault} release={release} old={old:?} reopened={after:?}");
        }
    }
}
