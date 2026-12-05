//! One-shot WAL errors in a disposable fixture process.

use std::ffi::{c_int, c_void};
use std::ptr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI32, Ordering};

use rusqlite::ffi;

// Delegate every operation to the bundled Unix VFS, replacing only WAL write
// and sync for one injected failure on this child process's fixture disk.
static FAULT: AtomicI32 = AtomicI32::new(0);
static UNIX_OPEN: OnceLock<VfsOpen> = OnceLock::new();
static WAL_METHODS: OnceLock<ffi::sqlite3_io_methods> = OnceLock::new();
static HOOK_METHODS: OnceLock<ffi::sqlite3_io_methods> = OnceLock::new();
type VfsOpen = unsafe extern "C" fn(
    *mut ffi::sqlite3_vfs,
    ffi::sqlite3_filename,
    *mut ffi::sqlite3_file,
    c_int,
    *mut c_int,
) -> c_int;

unsafe extern "C" fn fault_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    actual: *mut c_int,
) -> c_int {
    // SAFETY: the VFS has the original Unix layout, storage and callbacks.
    let rc = unsafe { UNIX_OPEN.get().unwrap()(vfs, name, file, flags, actual) };
    if rc == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_WAL != 0 {
        // SAFETY: successful Unix xOpen populated the file and its method table.
        let original = WAL_METHODS.get_or_init(|| unsafe { *(*file).pMethods });
        let hook = HOOK_METHODS.get_or_init(|| ffi::sqlite3_io_methods {
            xWrite: Some(fault_write),
            xSync: Some(fault_sync),
            ..*original
        });
        unsafe { (*file).pMethods = hook };
    }
    rc
}

unsafe extern "C" fn fault_write(
    file: *mut ffi::sqlite3_file,
    data: *const c_void,
    len: c_int,
    offset: i64,
) -> c_int {
    if let Ok(code) = FAULT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |code| {
        matches!(code, ffi::SQLITE_IOERR_WRITE | ffi::SQLITE_FULL).then_some(0)
    }) {
        return code;
    }
    // SAFETY: SQLite passed the original Unix file allocation and live buffer.
    unsafe { WAL_METHODS.get().unwrap().xWrite.unwrap()(file, data, len, offset) }
}

unsafe extern "C" fn fault_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    if FAULT
        .compare_exchange(
            ffi::SQLITE_IOERR_FSYNC,
            0,
            Ordering::Relaxed,
            Ordering::Relaxed,
        )
        .is_ok()
    {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    // SAFETY: SQLite passed the original Unix file allocation.
    unsafe { WAL_METHODS.get().unwrap().xSync.unwrap()(file, flags) }
}

pub(crate) struct FaultVfs(Box<ffi::sqlite3_vfs>);

impl Drop for FaultVfs {
    fn drop(&mut self) {
        // SAFETY: the registered table is still owned here and declared before
        // the fixture connection so the connection has already closed.
        unsafe { ffi::sqlite3_vfs_unregister(&mut *self.0) };
    }
}

pub(crate) fn register_vfs() -> FaultVfs {
    // SAFETY: called once before opening a ledger, only in the fixture child.
    // The returned registration owner outlives all fixture connections.
    unsafe {
        let unix = ffi::sqlite3_vfs_find(c"unix".as_ptr());
        assert!(!unix.is_null());
        UNIX_OPEN.set((*unix).xOpen.unwrap()).unwrap();
        let mut vfs = Box::new(ffi::sqlite3_vfs {
            pNext: ptr::null_mut(),
            zName: c"machine-fault-unix".as_ptr(),
            xOpen: Some(fault_open),
            ..*unix
        });
        assert_eq!(ffi::sqlite3_vfs_register(&mut *vfs, 1), ffi::SQLITE_OK);
        FaultVfs(vfs)
    }
}

pub(crate) fn arm(code: c_int) {
    assert!(matches!(
        code,
        ffi::SQLITE_IOERR_WRITE | ffi::SQLITE_IOERR_FSYNC | ffi::SQLITE_FULL
    ));
    assert_eq!(
        FAULT.swap(code, Ordering::Relaxed),
        0,
        "previous WAL fault not consumed"
    );
}

pub(crate) fn assert_consumed() {
    assert_eq!(
        FAULT.load(Ordering::Relaxed),
        0,
        "VFS hook must actually fail"
    );
}
