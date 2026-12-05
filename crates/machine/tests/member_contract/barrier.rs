//! Fixture-only statement barriers for member crash contracts.
//!
//! A process-global SQLite trace callback inspects the prepared statement text
//! on the member's ledger connection. Pre-commit modes block at the COMMIT that
//! carries the requested transition: the statement has executed, but the
//! transaction is not durable. The post-commit mode blocks in the WAL hook,
//! after SQLite has committed and released its write lock but before the commit
//! returns to the caller. The mode is fixed at registration, so a process can
//! only arm its own cut, and the controller must kill the unit to resolve it.

use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use rusqlite::ffi;

use super::*;

pub(super) const READY: u8 = 1;
pub(super) const TEARDOWN: u8 = 2;
pub(super) const TEARDOWN_COMMITTED: u8 = 3;
pub(super) const RELEASE: u8 = 4;
pub(super) const RELEASE_COMMITTED: u8 = 5;
pub(super) const CREATE_PRE: u8 = 6;
pub(super) const CREATE_POST: u8 = 7;

static MODE: AtomicU8 = AtomicU8::new(0);
static ARMED: AtomicBool = AtomicBool::new(false);

unsafe extern "C" fn trace(
    event: c_uint,
    _: *mut c_void,
    stmt: *mut c_void,
    _: *mut c_void,
) -> c_int {
    if event != ffi::SQLITE_TRACE_STMT {
        return 0;
    }
    // SAFETY: SQLITE_TRACE_STMT passes the statement that is about to execute.
    let sql = unsafe { ffi::sqlite3_sql(stmt.cast()) };
    if sql.is_null() {
        return 0;
    }
    // SAFETY: sqlite3_sql borrows a NUL-terminated string from the live statement.
    let text = unsafe { CStr::from_ptr(sql) }.to_bytes().trim_ascii();
    let mode = MODE.load(Ordering::Relaxed);
    if mode == READY && text == b"UPDATE instances SET phase = ?1 WHERE id = ?2" {
        // SAFETY: same live statement; expanded_sql allocates SQLite-owned memory.
        let expanded = unsafe { ffi::sqlite3_expanded_sql(stmt.cast()) };
        if !expanded.is_null() {
            // SAFETY: read the expansion before freeing it with SQLite's allocator.
            let running = unsafe { CStr::from_ptr(expanded) }
                .to_bytes()
                .starts_with(b"UPDATE instances SET phase = 'running' WHERE id = ");
            unsafe { ffi::sqlite3_free(expanded.cast()) };
            ARMED.store(running, Ordering::Relaxed);
        }
    } else if matches!(mode, TEARDOWN | TEARDOWN_COMMITTED)
        && text == b"INSERT INTO native_operations VALUES (?1, ?2, ?3, 'teardown', 0)"
    {
        if mode == TEARDOWN_COMMITTED {
            // A hook installed while opening the connection does not survive the
            // connection pragmas in this build. Install it on the live handle
            // just before the intent commits and the transaction ends.
            // SAFETY: the statement belongs to a live connection; installing a
            // WAL hook on it is permitted from a trace callback.
            let db = unsafe { ffi::sqlite3_db_handle(stmt.cast()) };
            if !db.is_null() {
                unsafe { ffi::sqlite3_wal_hook(db, Some(wal_hook), ptr::null_mut()) };
            }
        }
        ARMED.store(true, Ordering::Relaxed);
    } else if matches!(mode, CREATE_PRE | CREATE_POST)
        && text == b"INSERT INTO native_operations VALUES (?1, ?2, ?3, 'setup', 0)"
    {
        if mode == CREATE_POST {
            // The create's COMMIT is the next one; gate it after SQLite commits.
            // SAFETY: the statement belongs to a live connection.
            let db = unsafe { ffi::sqlite3_db_handle(stmt.cast()) };
            if !db.is_null() {
                unsafe { ffi::sqlite3_wal_hook(db, Some(wal_hook), ptr::null_mut()) };
            }
        }
        ARMED.store(true, Ordering::Relaxed);
    } else if matches!(mode, RELEASE | RELEASE_COMMITTED)
        && text == b"INSERT INTO operation_results VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
    {
        // SAFETY: same live statement; expanded_sql allocates SQLite-owned memory.
        let expanded = unsafe { ffi::sqlite3_expanded_sql(stmt.cast()) };
        if !expanded.is_null() {
            // SAFETY: read the expansion before freeing it with SQLite's allocator.
            let removed = unsafe { CStr::from_ptr(expanded) }
                .to_bytes()
                .windows(9)
                .any(|window| window == b"'removed'");
            unsafe { ffi::sqlite3_free(expanded.cast()) };
            if removed {
                if mode == RELEASE_COMMITTED {
                    // As with the teardown intent, a hook installed at open does
                    // not survive the connection pragmas; install it on the live
                    // handle just before this transaction commits.
                    // SAFETY: the statement belongs to a live connection.
                    let db = unsafe { ffi::sqlite3_db_handle(stmt.cast()) };
                    if !db.is_null() {
                        unsafe { ffi::sqlite3_wal_hook(db, Some(wal_hook), ptr::null_mut()) };
                    }
                }
                ARMED.store(true, Ordering::Relaxed);
            }
        }
    } else if mode != TEARDOWN_COMMITTED
        && mode != RELEASE_COMMITTED
        && mode != CREATE_POST
        && (text == b"COMMIT" || text == b"COMMIT TRANSACTION" || text == b"END")
        && ARMED.swap(false, Ordering::Relaxed)
    {
        let (cut, value) = match mode {
            READY => ("d02-cut", b"running-before-commit".as_slice()),
            CREATE_PRE => ("d02d-cut", b"create-before-commit".as_slice()),
            RELEASE => ("d03f-cut", b"release-before-commit".as_slice()),
            _ => ("d03-cut", b"teardown-before-commit".as_slice()),
        };
        mark(cut, value);
        block();
    }
    0
}

/// Never returns. The pipe's write end stays open, so only a process kill ends
/// this read; an interrupting signal (for example SIGCHLD) only retries it.
/// This is called from the statement trace before a COMMIT executes, or from the
/// WAL hook after one has committed; returning would release the cut.
fn block() {
    let mut ends = [0; 2];
    // SAFETY: pipe2 initializes the two descriptors this frame owns.
    assert_eq!(
        unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC) },
        0
    );
    let mut byte = [0_u8];
    loop {
        // SAFETY: ends[0] is the live read end and the buffer has one byte.
        let result = unsafe { libc::read(ends[0], byte.as_mut_ptr().cast(), 1) };
        if result == -1 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
        {
            continue;
        }
        if result > 0 {
            // A writer appeared and sent a byte; that would let the cut commit.
            std::process::abort();
        }
    }
}

/// SQLite invokes this after the commit and write-lock release, and before the
/// committing call returns. `frames` counts the WAL pages including the commit.
unsafe extern "C" fn wal_hook(
    _: *mut c_void,
    _: *mut ffi::sqlite3,
    _: *const c_char,
    frames: c_int,
) -> c_int {
    let mode = MODE.load(Ordering::Relaxed);
    let (cut, value) = match mode {
        TEARDOWN_COMMITTED => ("d03c-cut", b"teardown-committed-before-reply".as_slice()),
        RELEASE_COMMITTED => ("d03i-cut", b"release-committed-before-reply".as_slice()),
        CREATE_POST => ("d02e-cut", b"create-committed-before-reply".as_slice()),
        _ => return 0,
    };
    if frames > 0 && ARMED.swap(false, Ordering::Relaxed) {
        mark(cut, value);
        block();
    }
    0
}

unsafe extern "C" fn register(
    db: *mut ffi::sqlite3,
    _: *mut *mut c_char,
    _: *const ffi::sqlite3_api_routines,
) -> c_int {
    // SAFETY: SQLite supplies the newly opened connection; the callbacks live for the process.
    unsafe { ffi::sqlite3_trace_v2(db, ffi::SQLITE_TRACE_STMT, Some(trace), ptr::null_mut()) }
}

/// Register before the member opens its ledger. The expected contract file
/// prevents one crash fixture from arming another fixture's cut.
pub(super) fn install(mode: u8) {
    let contract = match mode {
        READY => "d02\n",
        TEARDOWN => "d03\n",
        TEARDOWN_COMMITTED => "d03c\n",
        RELEASE => "d03f\n",
        RELEASE_COMMITTED => "d03i\n",
        CREATE_PRE => "d02d\n",
        CREATE_POST => "d02e\n",
        _ => panic!("unknown barrier mode {mode}"),
    };
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        contract
    );
    MODE.store(mode, Ordering::Relaxed);
    // SAFETY: this is the first SQLite connection registration in the process.
    unsafe { rusqlite::auto_extension::register_auto_extension(register) }.unwrap();
}
