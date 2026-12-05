#![cfg(target_os = "linux")]

use std::ffi::{CStr, c_char, c_int, c_void};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

use rusqlite::{Connection, OpenFlags, ffi};
use swactor_machine::model::Offer;
use swactor_machine::store::{Ledger, Metadata, StoreError, StoreId};

const DATABASE: &str = "ledger.sqlite3";
const CHILD_MARKER: &str = "STORE-CONTRACT: ";

#[path = "store_cases/admission.rs"]
mod admission;
#[path = "support/wal_fault.rs"]
mod wal_fault;

fn raw(directory: &Path) -> Connection {
    Connection::open_with_flags(directory.join(DATABASE), OpenFlags::SQLITE_OPEN_READ_WRITE)
        .unwrap()
}

fn metadata(connection: &Connection) -> Metadata {
    connection
        .query_row(
            "SELECT store_uuid, owner_epoch, offer_revision, state_revision FROM metadata",
            [],
            |row| {
                Ok(Metadata {
                    store_id: StoreId::from_bytes(row.get(0)?),
                    owner_epoch: row.get(1)?,
                    offer_revision: row.get(2)?,
                    state_revision: row.get(3)?,
                })
            },
        )
        .unwrap()
}

fn emit(value: &str) {
    println!("{CHILD_MARKER}{value}");
    std::io::stdout().flush().unwrap();
}

fn worker_command(test: &str, directory: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env("SWACTOR_STORE_CONTRACT_CHILD", directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    command
}

struct Worker {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Worker {
    fn new(mut child: Child) -> Self {
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            input,
            output,
        }
    }

    fn receive(&mut self) -> String {
        let mut line = String::new();
        loop {
            assert!(
                self.output.read_line(&mut line).unwrap() != 0,
                "worker exited before its barrier"
            );
            if let Some((_, message)) = line.trim_end().split_once(CHILD_MARKER) {
                return message.to_owned();
            }
            line.clear();
        }
    }

    fn proceed(&mut self) {
        self.input.write_all(b"g").unwrap();
    }
}

#[test]
fn d01_concurrent_install_and_real_owner_death() {
    if let Some(directory) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        emit("at install barrier");
        std::io::stdin().read_exact(&mut [0]).unwrap();
        match Ledger::install(Path::new(&directory)) {
            Ok(owner) => {
                emit("commit acknowledged; holding owner");
                let _ = std::io::stdin().read_exact(&mut [0]);
                drop(owner);
            }
            Err(StoreError::OwnerActive) => emit("owner active"),
            Err(error) => panic!("install: {error}"),
        }
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("state");
    let start = || {
        Worker::new(
            worker_command("d01_concurrent_install_and_real_owner_death", &directory)
                .spawn()
                .unwrap(),
        )
    };
    let (mut a, mut b) = (start(), start());
    for worker in [&mut a, &mut b] {
        assert_eq!(worker.receive(), "at install barrier");
    }
    a.proceed();
    b.proceed();
    let (mut owner, mut excluded) = match (a.receive().as_str(), b.receive().as_str()) {
        ("commit acknowledged; holding owner", "owner active") => (a, b),
        ("owner active", "commit acknowledged; holding owner") => (b, a),
        observed => panic!("expected exactly one committed install: {observed:?}"),
    };
    assert!(excluded.child.wait().unwrap().success());
    let connection = raw(&directory);
    let before = metadata(&connection);
    assert_eq!(
        (
            before.owner_epoch,
            before.offer_revision,
            before.state_revision
        ),
        (1, 0, 0)
    );
    let bits = before.store_id.as_bytes();
    assert_eq!((bits[6] >> 4, bits[8] >> 6), (4, 2));
    assert_eq!(
        connection
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    drop(connection);
    assert_eq!(
        fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(directory.join(DATABASE))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::OwnerActive)
    ));

    let wal = directory.join("ledger.sqlite3-wal");
    let pending_frames = fs::metadata(&wal).unwrap().len();
    assert!(pending_frames > 32);
    owner.child.kill().unwrap();
    assert_eq!(owner.child.wait().unwrap().signal(), Some(libc::SIGKILL));
    assert_eq!(fs::metadata(wal).unwrap().len(), pending_frames);

    let reopened = Ledger::open(&directory, before.store_id).unwrap();
    let expected = Metadata {
        owner_epoch: 2,
        ..before
    };
    assert_eq!(reopened.metadata().unwrap(), expected);
    assert_eq!(reopened.offer().unwrap(), Offer::empty());
    let connection = raw(&directory);
    assert_eq!(metadata(&connection), expected);
    let budgets: (i64, i64) = connection
        .query_row("SELECT ram_bytes, workspace_bytes FROM offer", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(budgets, (0, 0));
    drop(connection);
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::OwnerActive)
    ));
    drop(reopened);
    assert!(matches!(
        Ledger::install(&directory),
        Err(StoreError::NotEmpty)
    ));
    assert_eq!(metadata(&raw(&directory)), expected);
}

#[test]
fn d01_reopen_preserves_ordered_revisions_and_checks_epoch_exhaustion() {
    let directory = private_tempdir();
    let owner = Ledger::install(directory.path()).unwrap();
    let id = owner.metadata().unwrap().store_id;
    drop(owner);
    let connection = raw(directory.path());
    let revisions = (9_007_199_254_740_993_i64, 9_007_199_254_740_996_i64);
    assert!(
        connection
            .execute(
                "UPDATE metadata SET offer_revision = 3, state_revision = 2",
                []
            )
            .is_err()
    );
    connection
        .execute(
            "UPDATE metadata SET offer_revision = ?1, state_revision = ?2, owner_epoch = ?3",
            [revisions.0, revisions.1, i64::MAX - 1],
        )
        .unwrap();
    drop(connection);

    let last = Ledger::open(directory.path(), id).unwrap();
    let expected = Metadata {
        store_id: id,
        owner_epoch: i64::MAX,
        offer_revision: revisions.0,
        state_revision: revisions.1,
    };
    assert_eq!(last.metadata().unwrap(), expected);
    drop(last);
    assert!(matches!(
        Ledger::open(directory.path(), id),
        Err(StoreError::EpochExhausted)
    ));
    assert_eq!(metadata(&raw(directory.path())), expected);
}

#[test]
fn d06_binding_schema_and_required_rows_fail_closed() {
    let directory = private_tempdir();
    let owner = Ledger::install(directory.path()).unwrap();
    let before = owner.metadata().unwrap();
    drop(owner);
    let path = directory.path().join(DATABASE);
    let mut foreign = *before.store_id.as_bytes();
    foreign[0] ^= 1;
    assert!(matches!(
        Ledger::open(directory.path(), StoreId::from_bytes(foreign)),
        Err(StoreError::ForeignStore)
    ));
    assert_eq!(metadata(&raw(directory.path())), before);

    for (pragma, value) in [
        ("application_id", 0),
        ("user_version", 4),
        ("user_version", 0),
    ] {
        let connection = raw(directory.path());
        connection.pragma_update(None, pragma, value).unwrap();
        drop(connection);
        let old = fs::read(&path).unwrap();
        let error = Ledger::open(directory.path(), before.store_id)
            .err()
            .unwrap();
        match pragma {
            "application_id" => assert!(matches!(error, StoreError::ForeignStore)),
            _ => assert!(matches!(error, StoreError::UnsupportedSchema(found) if found == value)),
        }
        assert_eq!(fs::read(&path).unwrap(), old);
        let original = if pragma == "application_id" {
            0x5357_4d43
        } else {
            3
        };
        raw(directory.path())
            .pragma_update(None, pragma, original)
            .unwrap();
    }

    let valid = fs::read(&path).unwrap();
    raw(directory.path())
        .execute("ALTER TABLE offer ADD COLUMN foreign_data BLOB", [])
        .unwrap();
    let altered = fs::read(&path).unwrap();
    assert!(matches!(
        Ledger::open(directory.path(), before.store_id),
        Err(StoreError::InvalidLedger)
    ));
    assert_eq!(fs::read(&path).unwrap(), altered);
    fs::write(&path, valid).unwrap();
    raw(directory.path())
        .execute("DELETE FROM offer", [])
        .unwrap();
    let incomplete = fs::read(&path).unwrap();
    assert!(matches!(
        Ledger::open(directory.path(), before.store_id),
        Err(StoreError::InvalidLedger)
    ));
    assert_eq!(fs::read(&path).unwrap(), incomplete);
    assert_eq!(metadata(&raw(directory.path())), before);
}

#[test]
fn d06_lost_or_corrupt_ledger_is_not_reinitialized() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("state");
    let owner = Ledger::install(&directory).unwrap();
    let id = owner.metadata().unwrap().store_id;
    drop(owner);
    let database = directory.join(DATABASE);
    let original = fs::read(&database).unwrap();
    for damaged in [&original[..128], &[0xff; 4096][..]] {
        fs::write(&database, damaged).unwrap();
        assert!(Ledger::open(&directory, id).is_err());
        assert_eq!(fs::read(&database).unwrap(), damaged);
    }

    fs::remove_file(&database).unwrap();
    assert!(matches!(
        Ledger::open(&directory, id),
        Err(StoreError::Missing)
    ));
    assert!(!database.exists());
    let unrelated = directory.join("retained-identity");
    fs::write(&unrelated, b"unchanged").unwrap();
    assert!(matches!(
        Ledger::install(&directory),
        Err(StoreError::NotEmpty)
    ));
    assert_eq!(fs::read(unrelated).unwrap(), b"unchanged");
    assert!(!database.exists());

    let missing_dir = root.path().join("never-installed");
    assert!(matches!(
        Ledger::open(&missing_dir, id),
        Err(StoreError::Missing)
    ));
    assert!(!missing_dir.exists());
}

#[test]
fn d06_public_paths_and_foreign_sidecars_are_not_opened() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("state");
    let owner = Ledger::install(&directory).unwrap();
    let before = owner.metadata().unwrap();
    drop(owner);
    let path = directory.join(DATABASE);
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::NotPrivate(_))
    ));
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::NotPrivate(_))
    ));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();

    let sentinel = root.path().join("sentinel");
    fs::write(&sentinel, b"not a sidecar").unwrap();
    let wal = directory.join("ledger.sqlite3-wal");
    symlink(&sentinel, &wal).unwrap();
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::NotPrivate(_))
    ));
    assert_eq!(fs::read(&sentinel).unwrap(), b"not a sidecar");
    fs::remove_file(wal).unwrap();

    let link = root.path().join("linked-db");
    fs::hard_link(path, &link).unwrap();
    assert!(matches!(
        Ledger::open(&directory, before.store_id),
        Err(StoreError::NotPrivate(_))
    ));
    fs::remove_file(link).unwrap();
    assert_eq!(metadata(&raw(&directory)), before);
}

fn private_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

static DENY_COMMIT: AtomicBool = AtomicBool::new(true);

unsafe extern "C" fn deny_commit(
    _: *mut c_void,
    op: c_int,
    action: *const c_char,
    _: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    // SAFETY: SQLite supplies a NUL-terminated operation name for SQLITE_TRANSACTION.
    if DENY_COMMIT.load(Ordering::Relaxed)
        && op == ffi::SQLITE_TRANSACTION
        && !action.is_null()
        && unsafe { CStr::from_ptr(action) } == c"COMMIT"
    {
        ffi::SQLITE_DENY
    } else {
        ffi::SQLITE_OK
    }
}

unsafe extern "C" fn forbid_commit_on_connect(
    db: *mut ffi::sqlite3,
    _: *mut *mut c_char,
    _: *const ffi::sqlite3_api_routines,
) -> c_int {
    // SAFETY: SQLite passes its live connection during auto-extension initialization.
    unsafe { ffi::sqlite3_set_authorizer(db, Some(deny_commit), ptr::null_mut()) }
}

#[test]
fn d06_failed_install_migration_rolls_back_schema_and_identity() {
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        // SAFETY: this child alone installs an authorizer. The initializer does not
        // open or close a database, manipulate extensions, or retain a connection.
        unsafe { rusqlite::auto_extension::register_auto_extension(forbid_commit_on_connect) }
            .unwrap();
        match Ledger::install(Path::new(&path)) {
            Err(StoreError::Sqlite(error)) => {
                assert_eq!(
                    error.sqlite_error().unwrap().extended_code,
                    ffi::SQLITE_AUTH
                );
                emit("migration commit denied");
            }
            Err(error) => panic!("unexpected install failure: {error}"),
            Ok(_) => panic!("migration unexpectedly committed"),
        }
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("failed-install");
    let mut worker = Worker::new(
        worker_command(
            "d06_failed_install_migration_rolls_back_schema_and_identity",
            &directory,
        )
        .spawn()
        .unwrap(),
    );
    assert_eq!(worker.receive(), "migration commit denied");
    assert!(worker.child.wait().unwrap().success());

    // Independently reopen the same SQLite file. No version, table, or UUID was published.
    let connection = raw(&directory);
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    let application: i64 = connection
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .unwrap();
    let objects: i64 = connection
        .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
        .unwrap();
    assert_eq!((version, application, objects), (0, 0, 0));
    drop(connection);
    assert!(Ledger::open(&directory, StoreId::from_bytes([0; 16])).is_err());
    assert!(matches!(
        Ledger::install(&directory),
        Err(StoreError::NotEmpty)
    ));
}
