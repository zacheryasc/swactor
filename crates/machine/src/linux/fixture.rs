//! Hooks for disposable member contracts. Compiled only
//! with the `fixture` feature, which production binaries do not enable.

use std::fs;
use std::io::{Read as _, Write as _};
use std::path::Path;

const FIXTURE: &str = "/state/fixture";

/// Block inside the member before the launcher child is spawned, when the
/// controller armed `m08c-launch-arm` with `launch-before`.
pub(super) fn launch_gate() {
    let arm = Path::new(FIXTURE).join("m08c-launch-arm");
    let Ok(file) = fs::File::open(&arm) else {
        return;
    };
    let mut label = String::new();
    (&file).take(64).read_to_string(&mut label).unwrap();
    if label.trim_end() != "launch-before" {
        return;
    }
    drop(file);
    fs::remove_file(&arm).unwrap();
    let temporary = Path::new(FIXTURE).join(".m08c-launch-cut.tmp");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .unwrap()
        .write_all(b"gated\n")
        .unwrap();
    fs::rename(&temporary, Path::new(FIXTURE).join("m08c-launch-cut")).unwrap();
    let mut release = fs::OpenOptions::new()
        .read(true)
        .open(Path::new(FIXTURE).join("m08c-launch-release"))
        .unwrap();
    let mut byte = [0_u8];
    release.read_exact(&mut byte).unwrap();
}

/// Block inside the member after the trusted init Ready receipt and before the
/// ready settlement, when the controller armed `m08e-ready-arm`.
pub(super) fn ready_gate() {
    let arm = Path::new(FIXTURE).join("m08e-ready-arm");
    let Ok(file) = fs::File::open(&arm) else {
        return;
    };
    let mut label = String::new();
    (&file).take(64).read_to_string(&mut label).unwrap();
    if label.trim_end() != "ready-after" {
        return;
    }
    drop(file);
    fs::remove_file(&arm).unwrap();
    let temporary = Path::new(FIXTURE).join(".m08e-ready-cut.tmp");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .unwrap()
        .write_all(b"gated\n")
        .unwrap();
    fs::rename(&temporary, Path::new(FIXTURE).join("m08e-ready-cut")).unwrap();
    let mut release = fs::OpenOptions::new()
        .read(true)
        .open(Path::new(FIXTURE).join("m08e-ready-release"))
        .unwrap();
    let mut byte = [0_u8];
    release.read_exact(&mut byte).unwrap();
}

/// Guest-init pre-Ready gate for the m07 and m08d fixtures. Only the init
/// binaries installed for those contracts enable it, so it always gates.
#[cfg(not(test))]
pub(super) fn init_ready_gate() {
    let fifo = "/work/m08d-release";
    let path = std::ffi::CString::new(fifo).unwrap();
    // SAFETY: a fixed NUL-terminated path with no interior NUL.
    let _ = unsafe { libc::mkfifo(path.as_ptr(), 0o600) };
    fs::write("/work/m08d-cut", b"gated\n").unwrap();
    let mut file = fs::File::open(fifo).unwrap();
    let mut byte = [0_u8];
    file.read_exact(&mut byte).unwrap();
}

/// Pause the Linux setup dispatcher before it spawns the worker, when
/// `m08f-dispatch-arm` is armed.
pub(super) fn dispatch_gate() {
    let arm = Path::new(FIXTURE).join("m08f-dispatch-arm");
    let Ok(file) = fs::File::open(&arm) else {
        return;
    };
    let mut label = String::new();
    (&file).take(64).read_to_string(&mut label).unwrap();
    if label.trim_end() != "before-worker" {
        return;
    }
    drop(file);
    fs::remove_file(&arm).unwrap();
    let temporary = Path::new(FIXTURE).join(".m08f-dispatch-cut.tmp");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .unwrap()
        .write_all(b"gated\n")
        .unwrap();
    fs::rename(&temporary, Path::new(FIXTURE).join("m08f-dispatch-cut")).unwrap();
    let mut release = fs::OpenOptions::new()
        .read(true)
        .open(Path::new(FIXTURE).join("m08f-dispatch-release"))
        .unwrap();
    let mut byte = [0_u8];
    release.read_exact(&mut byte).unwrap();
}

/// Capture an actual successful native receipt before handing it to the owner.
/// The controller arms this only for the selected teardown in the WAL fixture.
pub(super) fn capture_cleanup(
    intent: crate::store::CleanupIntent,
    report: &crate::service::CleanupReport,
    attempt: u64,
) {
    use crate::{
        service::CleanupReport,
        store::{Absence, ResourceId},
    };

    let dir = Path::new(FIXTURE);
    match fs::remove_file(dir.join("d05-capture-release")) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => panic!("remove cleanup capture arm: {error}"),
    }
    let CleanupReport::Checked {
        cgroup: Absence::Verified(Some(ResourceId(cgroup))),
        workspace: Absence::Verified(Some(ResourceId(workspace))),
    } = report
    else {
        panic!("expected checked cleanup of a formerly Running instance")
    };
    let temporary = dir.join(".d05-release-receipt.tmp");
    fs::write(
        &temporary,
        format!(
            "{} {} {} {:032x} {:032x} {:032x}\n",
            intent.owner_epoch,
            intent.sequence,
            attempt,
            u128::from_be_bytes(intent.instance_id.0),
            u128::from_be_bytes(*cgroup),
            u128::from_be_bytes(*workspace),
        ),
    )
    .unwrap();
    fs::rename(temporary, dir.join("d05-release-receipt")).unwrap();
}
