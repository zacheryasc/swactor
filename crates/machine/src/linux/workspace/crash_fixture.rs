//! Deterministic process-death barriers, linked into the test ELF only.

use std::fs;
use std::io::{self, Read as _, Write as _};
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::Command;
use std::ptr::null_mut;
use std::sync::{LazyLock, Mutex, OnceLock};

use swactor_process::{child_wait, command_spawn, command_status};

use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts};
use swactor_engine::{Engine, TokioBackend, TokioConfig};

use super::inventory::{Checkpoint, RemoveCheckpoint};
use super::{BLOCKING_WORKERS, Settings};
use crate::model::{Bytes, StoreId};

const SYSTEMD_FIXTURE: &str = "/state/fixture";
static SYSTEMD_D10: OnceLock<Mutex<()>> = OnceLock::new();

pub(super) fn reached(stage: &str, edge: &str) {
    if let Some(gate) = SYSTEMD_D10.get() {
        let _guard = gate.lock().unwrap();
        systemd_d10_cut(stage, edge);
        return;
    }
    static SELECTED: LazyLock<Option<String>> =
        LazyLock::new(|| std::env::var("SWACTOR_WORKSPACE_CRASH_CUT").ok());
    if SELECTED.as_deref().and_then(|cut| cut.strip_prefix(stage)) != Some(edge) {
        return;
    }
    {
        let mut output = io::stdout().lock();
        writeln!(output, "SWACTOR_WORKSPACE_CUT={stage}{edge}").unwrap();
        output.flush().unwrap();
    }
    io::stdin()
        .read_exact(&mut [0])
        .expect("fixture controller closed the cut barrier");
}

fn systemd_d10_cut(stage: &str, edge: &str) {
    let fixture = Path::new(SYSTEMD_FIXTURE);
    let arm_path = fixture.join("d10-workspace-arm");
    let arm = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&arm_path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return,
        Err(error) => panic!("cannot open D10 workspace arm: {error}"),
    };
    let metadata = arm.metadata().unwrap();
    assert!(metadata.is_file() && metadata.uid() == 0 && metadata.mode() & 0o022 == 0);
    let mut label = String::new();
    arm.take(128).read_to_string(&mut label).unwrap();
    let label = label.trim_end_matches('\n');
    if label.strip_prefix(stage) != Some(edge) {
        return;
    }
    fs::remove_file(arm_path).unwrap();

    // Open both ends before announcing the cut. No writer is needed to reach
    // the barrier, and a controller writing after the rename cannot race EOF.
    let mut release = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(fixture.join("d10-workspace-release"))
        .unwrap();
    let metadata = release.metadata().unwrap();
    assert!(
        metadata.file_type().is_fifo() && metadata.uid() == 0 && metadata.mode() & 0o777 == 0o600
    );

    let temporary = fixture.join(".d10-workspace-cut.tmp");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .unwrap()
        .write_all(label.as_bytes())
        .unwrap();
    fs::rename(temporary, fixture.join("d10-workspace-cut")).unwrap();
    let mut ready = libc::pollfd {
        fd: release.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let result = unsafe { libc::poll(&mut ready, 1, 30_000) };
    assert!(
        result == 1 && ready.revents & libc::POLLIN != 0,
        "D10 workspace release not received"
    );
    release.read_exact(&mut [0]).unwrap();
}

pub(super) fn prepare_label(stage: &Checkpoint) -> &'static str {
    match stage {
        Checkpoint::File(_) => "prepare-file",
        Checkpoint::Linked => "prepare-linked",
        Checkpoint::Funded => "prepare-funded",
        Checkpoint::FormatIntent(_) => "prepare-format-intent",
        Checkpoint::Formatted => "prepare-formatted",
        Checkpoint::LoopIntent(_) => "prepare-loop-intent",
        Checkpoint::Attached => "prepare-attached",
        Checkpoint::MountIntent => "prepare-mount-intent",
        Checkpoint::Mountpoint(_) => "prepare-mountpoint",
        Checkpoint::Mounted(_) => "prepare-mounted",
        Checkpoint::HandoffIntent => "prepare-handoff-intent",
    }
}

pub(super) fn remove_label(stage: &RemoveCheckpoint) -> &'static str {
    match stage {
        RemoveCheckpoint::UnmountIntent => "remove-unmount-intent",
        RemoveCheckpoint::Unmounted => "remove-unmounted",
        RemoveCheckpoint::LoopSettled => "remove-loop-settled",
        RemoveCheckpoint::UnlinkIntent => "remove-unlink-intent",
        RemoveCheckpoint::Unlinked => "remove-unlinked",
    }
}

pub(super) fn formatter(command: &mut Command) {
    let Ok(mode) = std::env::var("SWACTOR_WORKSPACE_FORMAT_MODE") else {
        return;
    };
    assert!(matches!(mode.as_str(), "parent-death" | "survivor"));
    // Hold the real production child lifetime across a deterministic cut,
    // with the actual formatter either completed or still able to write.
    let mut wrapper = Command::new("/bin/workspace-crash-owner");
    wrapper
        .args(test_args("linux::workspace::crash_fixture::format_helper"))
        .env_clear()
        .env("LC_ALL", "C")
        .env("SWACTOR_WORKSPACE_FORMAT_MODE", mode)
        .env(
            "SWACTOR_WORKSPACE_FIXTURE_CASE",
            component("SWACTOR_WORKSPACE_FIXTURE_CASE"),
        );
    for (index, arg) in command.get_args().enumerate() {
        wrapper.env(format!("SWACTOR_MKFS_ARG_{index}"), arg);
    }
    *command = wrapper;
}

fn test_args(name: &str) -> [&str; 4] {
    ["--ignored", "--exact", name, "--nocapture"]
}

#[test]
#[ignore = "disposable workspace VM formatter witness, not a standalone test"]
fn format_helper() {
    require_guest();
    let home = fixture_dir("/state");
    let mode = std::env::var("SWACTOR_WORKSPACE_FORMAT_MODE").unwrap();
    let barrier = formatter_barrier(&home);
    if mode == "survivor" {
        // Test a descendant that retains the inherited lock and is outside
        // the direct child's process group, but still in its cgroup.
        let mut witness = Command::new("/bin/workspace-crash-owner");
        witness.args(test_args(
            "linux::workspace::crash_fixture::hold_formatter_lock",
        ));
        witness.process_group(0);
        // The descendant can outlive the owner's output pipe readers.
        let log = fs::File::create(home.join("descendant.log")).unwrap();
        witness.stdout(log.try_clone().unwrap()).stderr(log);
        let mut witness = command_spawn(&mut witness).unwrap();
        publish_pid(&home, "formatter.pid", std::process::id());
        assert!(child_wait(&mut witness).unwrap().success());
    } else {
        let input = std::env::var_os("SWACTOR_MKFS_ARG_10").unwrap();
        assert!(command_status(&mut mkfs_command(&input)).unwrap().success());
        publish_pid(&home, "formatter.pid", std::process::id());
        (&barrier).read_exact(&mut [0]).unwrap();
    }
}

#[test]
#[ignore = "disposable workspace VM descendant witness, not a standalone test"]
fn hold_formatter_lock() {
    require_guest();
    let home = fixture_dir("/state");
    let barrier = formatter_barrier(&home);
    let parent_input = std::env::var_os("SWACTOR_MKFS_ARG_10").unwrap();
    let image = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(parent_input)
        .unwrap();
    let meta = image.metadata().unwrap();
    let input = format!("/proc/{}/fd/{}", std::process::id(), image.as_raw_fd());
    let mut mkfs = mkfs_command(input.as_ref());
    // Trace only this fixture's own newly exec'd utility, never attach to a
    // running process. Stop at a completed write to the exact owned inode.
    unsafe {
        mkfs.pre_exec(|| {
            let null = null_mut::<libc::c_void>();
            if libc::ptrace(libc::PTRACE_TRACEME as _, 0, null, null) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut mkfs = command_spawn(&mut mkfs).unwrap();
    let pid = rustix::process::Pid::from_raw(mkfs.id().try_into().unwrap()).unwrap();
    pause_after_image_write(pid, &meta);
    publish_pid(&home, "descendant.pid", std::process::id());
    publish_pid(&home, "mke2fs.pid", mkfs.id());
    (&barrier).read_exact(&mut [0]).unwrap();
    trace(libc::PTRACE_DETACH as _, pid, 0, null_mut());
    assert!(child_wait(&mut mkfs).unwrap().success());
    println!("SWACTOR_MKFS_EXIT=0");
}

// Linux UAPI struct ptrace_syscall_info: only the common header and the
// entry nr/args or exit rval are used. All trace operations are inside QEMU.
#[repr(C)]
#[derive(Default)]
struct SyscallInfo {
    op: u8,
    rest_of_header: [u8; 23],
    payload: [u64; 7],
}

fn pause_after_image_write(pid: rustix::process::Pid, image: &fs::Metadata) {
    use rustix::process::{WaitOptions, waitpid};
    let stop = || waitpid(Some(pid), WaitOptions::empty()).unwrap().unwrap().1;
    assert_eq!(stop().stopping_signal(), Some(libc::SIGTRAP));
    let options = libc::PTRACE_O_TRACESYSGOOD | libc::PTRACE_O_EXITKILL;
    trace(
        libc::PTRACE_SETOPTIONS as _,
        pid,
        0,
        options as usize as *mut _,
    );
    let mut image_write = false;
    loop {
        trace(libc::PTRACE_SYSCALL as _, pid, 0, null_mut());
        let state = stop();
        assert_eq!(
            state.stopping_signal(),
            Some(libc::SIGTRAP | 0x80),
            "{state:?}"
        );
        let mut info = SyscallInfo::default();
        // PTRACE_GET_SYSCALL_INFO; more types are exposed by libc on GNU than musl.
        let bytes = trace(
            0x420e,
            pid,
            std::mem::size_of::<SyscallInfo>(),
            (&raw mut info).cast(),
        );
        match info.op {
            1 => {
                assert!(bytes >= 40);
                let [nr, fd, ..] = info.payload;
                image_write = [libc::SYS_write, libc::SYS_pwrite64].contains(&(nr as libc::c_long))
                    && fs::metadata(format!("/proc/{pid}/fd/{fd}"))
                        .is_ok_and(|fd| (fd.ino(), fd.dev()) == (image.ino(), image.dev()));
            }
            2 => {
                assert!(bytes >= 32);
                if image_write && (info.payload[0] as i64) > 0 {
                    return;
                }
            }
            op => panic!("unexpected ptrace syscall stop {op}"),
        }
    }
}

fn trace(
    request: u32,
    pid: rustix::process::Pid,
    addr: usize,
    data: *mut libc::c_void,
) -> libc::c_long {
    // SAFETY: pid is the child we spawned to trace itself; each caller passes
    // the documented arguments, and the only writable buffer is SyscallInfo.
    let result = unsafe {
        libc::ptrace(
            request as _,
            pid.as_raw_pid(),
            addr as *mut libc::c_void,
            data,
        )
    };
    assert!(
        result >= 0,
        "ptrace {request:#x}: {}",
        io::Error::last_os_error()
    );
    result
}

fn formatter_barrier(home: &Path) -> fs::File {
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(home.join("formatter.fifo"))
        .unwrap()
}

fn mkfs_command(input: &std::ffi::OsStr) -> Command {
    let mut mkfs = Command::new("/usr/sbin/mke2fs");
    mkfs.args((0..10).map(|i| std::env::var_os(format!("SWACTOR_MKFS_ARG_{i}")).unwrap()));
    mkfs.arg(input);
    mkfs
}

fn publish_pid(home: &Path, name: &str, pid: u32) {
    let stage = home.join(format!(".{name}"));
    fs::write(&stage, pid.to_string()).unwrap();
    fs::rename(stage, home.join(name)).unwrap();
}

fn fixture_dir(base: &str) -> std::path::PathBuf {
    Path::new(base).join(component("SWACTOR_WORKSPACE_FIXTURE_CASE"))
}

fn component(variable: &str) -> String {
    let name = std::env::var(variable).unwrap();
    assert!(!name.is_empty() && name.as_bytes()[0].is_ascii_alphanumeric());
    assert!(
        name.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    );
    name
}

fn require_guest() {
    assert!(rustix::process::geteuid().is_root());
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_workspace_fixture=stage10")
    );
    let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
    for (device, path, serial) in [
        ("vda", "/state", "workspace-state"),
        ("vdb", "/pool", "workspace-pool"),
    ] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{device}/serial"))
                .unwrap()
                .trim(),
            serial
        );
        assert!(
            mounts
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == Some(path)
                    && line.contains(&format!(" - ext4 /dev/{device} ")))
        );
    }
}

#[test]
#[ignore = "disposable workspace VM child, not a standalone test"]
fn serve() {
    require_guest();
    let home = fixture_dir("/state");
    let settings = Settings {
        state_dir: home.join("journal"),
        pool_dir: fixture_dir("/pool"),
        mount_dir: home.join("mounts"),
        socket: home.join(component("SWACTOR_WORKSPACE_FIXTURE_ENDPOINT")),
        member_uid: 1000,
        store: StoreId::from_bytes([0x11; 16]),
        host_floor: Bytes::ZERO,
        administrative_limit: Bytes::new(256 * 1024 * 1024).unwrap(),
    };
    let (engine, runtime) = owner_engine();
    super::serve(&settings, &runtime, engine.handle(), &engine.task_spawner()).unwrap();
}

#[test]
#[ignore = "disposable systemd QEMU D10 workspace owner"]
fn systemd_d10_owner() {
    assert_eq!(std::env::var("SWACTOR_SYSTEMD_D10").as_deref(), Ok("1"));
    assert_eq!(
        std::env::var("SWACTOR_SYSTEMD_FIXTURE").as_deref(),
        Ok(SYSTEMD_FIXTURE)
    );
    assert!(rustix::process::geteuid().is_root());
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_systemd_fixture=stage19")
    );
    assert_eq!(
        fs::read_to_string("/proc/1/comm").unwrap().trim_end(),
        "systemd"
    );
    let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
    for (device, path, serial, sectors) in [
        ("vda", "/state", "systemd-state", "131072"),
        ("vdb", "/pool", "systemd-pool", "1572864"),
    ] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{device}/serial"))
                .unwrap()
                .trim(),
            serial
        );
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{device}/size"))
                .unwrap()
                .trim(),
            sectors
        );
        assert!(
            mounts
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == Some(path)
                    && line.contains(&format!(" - ext4 /dev/{device} ")))
        );
    }

    let store = fs::read_to_string(Path::new(SYSTEMD_FIXTURE).join("store-id")).unwrap();
    let store = store.trim_end();
    assert!(store.len() == 32 && store.bytes().all(|byte| byte.is_ascii_hexdigit()));
    for (name, expected) in [
        ("STATE_DIR", "/state/workspace"),
        ("POOL_DIR", "/pool"),
        ("MOUNT_DIR", "/state/mounts"),
        ("SOCKET", "/state/workspace.sock"),
        ("MEMBER_UID", "1000"),
        ("STORE_HEX", store),
        ("HOST_FLOOR_BYTES", "33554432"),
        ("ADMINISTRATIVE_LIMIT_BYTES", "536870912"),
    ] {
        assert_eq!(std::env::var(name).as_deref(), Ok(expected), "{name}");
    }
    let settings = Settings {
        state_dir: "/state/workspace".into(),
        pool_dir: "/pool".into(),
        mount_dir: "/state/mounts".into(),
        socket: "/state/workspace.sock".into(),
        member_uid: 1000,
        store: StoreId::from_bytes(u128::from_str_radix(store, 16).unwrap().to_be_bytes()),
        host_floor: Bytes::new(33_554_432).unwrap(),
        administrative_limit: Bytes::new(536_870_912).unwrap(),
    };
    SYSTEMD_D10.set(Mutex::new(())).unwrap();
    let (engine, runtime) = owner_engine();
    super::serve(&settings, &runtime, engine.handle(), &engine.task_spawner()).unwrap();
}

fn owner_engine() -> (Engine, Runtime) {
    // This test is an isolated process entrypoint, just like the shipped CLI.
    unsafe { libc::umask(0o077) };
    let parts = RuntimeParts::new(RuntimeConfig {
        max_actors: 8,
        channel_buffer_size: 8,
        ..Default::default()
    });
    let runtime = parts.runtime().clone();
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            max_blocking_threads: BLOCKING_WORKERS,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    (engine, runtime)
}
