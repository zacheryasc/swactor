//! Local administrator-owned rootfs registrations and native sandbox readiness.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use rustix::fs::{self, AtFlags, Mode, OFlags, ResolveFlags, StatxFlags};
use rustix::io::Errno;
use swactor_engine::EngineHandle;

use super::Diagnostic;
use crate::model::RootfsId;
use crate::service::Budget;
use crate::store::RootfsGeneration;

const COMPONENT: &str = "sandbox";
const INIT_NAME: &str = ".swactor-init";
const INIT_PATH: &str = "/.swactor-init";
const READY: &[u8] = b"swactor-sandbox-ready-v1\n";

/// One administrator-approved immutable rootfs generation. Its contents must
/// remain unchanged while registered or held by a nonterminal instance; the
/// pinned directory identity does not make host-side writes impossible.
#[derive(Debug)]
pub struct RootfsRegistration {
    id: RootfsId,
    generation: RootfsGeneration,
    path: PathBuf,
    architecture_executable: PathBuf,
    pin: OnceLock<PinnedRoot>,
}

#[derive(Debug)]
struct PinnedRoot {
    identity: DirectoryIdentity,
    // Keep the inode and mount alive so their numbers cannot be recycled.
    _file: File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DirectoryIdentity {
    device: (u32, u32),
    inode: u64,
    mount: u64,
}

impl DirectoryIdentity {
    fn read(root: &File) -> io::Result<Self> {
        let stat = fs::statx(
            root,
            c"",
            AtFlags::EMPTY_PATH,
            StatxFlags::INO | StatxFlags::MNT_ID,
        )?;
        if !StatxFlags::from_bits_retain(stat.stx_mask)
            .contains(StatxFlags::INO | StatxFlags::MNT_ID)
        {
            return Err(io::Error::other(
                "rootfs inode or mount identity is unavailable",
            ));
        }
        Ok(Self {
            device: (stat.stx_dev_major, stat.stx_dev_minor),
            inode: stat.stx_ino,
            mount: stat.stx_mnt_id,
        })
    }
}

impl RootfsRegistration {
    /// Register an absolute local directory for a nonzero explicit generation.
    /// `architecture_executable` is a native executable path relative to that
    /// directory, used only for ELF validation and never executed.
    pub fn new(
        id: RootfsId,
        generation: RootfsGeneration,
        root: impl AsRef<Path>,
        architecture_executable: impl AsRef<Path>,
    ) -> Result<Self, Diagnostic> {
        let path = root.as_ref();
        let architecture_executable = architecture_executable.as_ref();
        let invalid = |detail| rootfs_error(&id, path, detail);
        if id.0.is_empty() || generation.0 == [0; 16] {
            return Err(invalid(
                "rootfs requires a nonempty ID and nonzero generation",
            ));
        }
        if !path.strip_prefix("/").is_ok_and(clean_relative)
            || !clean_relative(architecture_executable)
        {
            return Err(invalid(
                "expected a clean absolute rootfs path and relative architecture executable",
            ));
        }
        // Pin the directory at registration if present, even if a required
        // mount point or executable is still missing. Probe checks usability.
        let pin = OnceLock::new();
        if let Ok(file) = open_absolute(path, OFlags::PATH | OFlags::DIRECTORY)
            && let Ok(identity) = DirectoryIdentity::read(&file)
        {
            let _ = pin.set(PinnedRoot {
                identity,
                _file: file,
            });
        }
        Ok(Self {
            id,
            generation,
            path: path.to_owned(),
            architecture_executable: architecture_executable.to_owned(),
            pin,
        })
    }

    /// Reopen and validate the original directory for the exact recorded
    /// generation. Use the returned descriptor, not the configured pathname.
    pub fn open(&self, generation: RootfsGeneration) -> Result<File, Diagnostic> {
        let result = (|| {
            if generation != self.generation {
                return Err(io::Error::other(
                    "rootfs generation does not match registration",
                ));
            }
            let root = open_absolute(&self.path, OFlags::PATH | OFlags::DIRECTORY)?;
            let identity = DirectoryIdentity::read(&root)?;
            if self.pin.get().is_none() {
                let _ = self.pin.set(PinnedRoot {
                    identity,
                    _file: root.try_clone()?,
                });
            }
            if self.pin.get().is_none_or(|pin| pin.identity != identity) {
                return Err(io::Error::other(
                    "registered rootfs directory or mount was replaced",
                ));
            }
            validate_rootfs(&root, &self.architecture_executable)?;
            Ok(root)
        })();
        result.map_err(|error| rootfs_error(&self.id, &self.path, error))
    }
}

/// Administrator-supplied sandbox binaries and local rootfs registrations.
#[derive(Debug)]
pub struct Sandbox {
    bwrap: PathBuf,
    helper: PathBuf,
    entries: Vec<RootfsRegistration>,
}

impl Sandbox {
    /// `helper` must be a trusted native static executable implementing the
    /// `/.swactor-init --probe` contract: check PID 1, then emit exactly
    /// `swactor-sandbox-ready-v1\n` and exit successfully.
    pub fn new(
        bwrap: impl AsRef<Path>,
        helper: impl AsRef<Path>,
        mut entries: Vec<RootfsRegistration>,
    ) -> Self {
        entries.sort_unstable_by(|a, b| a.id.0.cmp(&b.id.0));
        Self {
            bwrap: bwrap.as_ref().to_owned(),
            helper: helper.as_ref().to_owned(),
            entries,
        }
    }

    pub(crate) fn launch_binaries(&self) -> Result<(File, File), Diagnostic> {
        let bwrap = trusted_binary(&self.bwrap, false)
            .map_err(|error| binary_error("bubblewrap", &self.bwrap, error))?;
        let init = trusted_binary(&self.helper, true)
            .map_err(|error| binary_error("static machine init", &self.helper, error))?;
        Ok((bwrap, init))
    }

    /// Verify and open the rootfs for an already recorded ID and generation.
    pub fn open_rootfs(
        &self,
        id: &RootfsId,
        generation: RootfsGeneration,
    ) -> Result<File, Diagnostic> {
        self.validate_registry()?;
        let index = self
            .entries
            .binary_search_by(|entry| entry.id.0.cmp(&id.0))
            .map_err(|_| {
                Diagnostic::new(
                    COMPONENT,
                    format_args!("rootfs ID {:?} is not registered", id.0),
                )
            })?;
        self.entries[index].open(generation)
    }

    /// Run only the trusted probe binary in each registered rootfs; success
    /// means the installed bubblewrap actually set up the required sandbox.
    pub fn probe(
        &self,
        engine: &EngineHandle,
        budget: Budget,
    ) -> Result<Vec<(RootfsId, RootfsGeneration)>, Diagnostic> {
        self.validate_registry()?;
        if rustix::process::getuid().is_root() || rustix::process::geteuid().is_root() {
            return Err(Diagnostic::new(
                COMPONENT,
                "run the member as an unprivileged user",
            ));
        }
        let start = engine.now().to_instant();
        let remaining = budget.remaining(engine);
        if remaining.is_zero() {
            return Err(Diagnostic::new(
                COMPONENT,
                "sandbox readiness budget elapsed",
            ));
        }
        let deadline = start + remaining;
        let bwrap = trusted_binary(&self.bwrap, false)
            .map_err(|error| binary_error("bubblewrap", &self.bwrap, error))?;
        let helper = trusted_binary(&self.helper, true)
            .map_err(|error| binary_error("static probe helper", &self.helper, error))?;
        let blocking = engine.blocking_work_sender();
        let mut ready = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            if budget.remaining(engine).is_zero() {
                return Err(Diagnostic::new(
                    COMPONENT,
                    "sandbox readiness budget elapsed",
                ));
            }
            let root = entry.open(entry.generation)?;
            let mut command = probe_command(&bwrap, &root, &helper);
            // The only output producers are the checked host binaries, never a
            // rootfs executable. Owned capture cancels and joins at the common
            // deadline; only a small diagnostic excerpt is carried forward.
            let output = swactor_process::command_output_until(&blocking, &mut command, deadline)
                .map_err(|error| rootfs_error(&entry.id, &entry.path, error))?;
            if !output.status.success() {
                let excerpt = &output.stderr[..output.stderr.len().min(512)];
                return Err(rootfs_error(
                    &entry.id,
                    &entry.path,
                    format_args!(
                        "bubblewrap namespace/mount setup or static probe failed ({}): {:?}",
                        output.status,
                        String::from_utf8_lossy(excerpt).trim(),
                    ),
                ));
            }
            if output.stdout != READY {
                return Err(rootfs_error(
                    &entry.id,
                    &entry.path,
                    "static probe did not return the readiness marker",
                ));
            }
            ready.push((entry.id.clone(), entry.generation));
        }
        Ok(ready)
    }

    fn validate_registry(&self) -> Result<(), Diagnostic> {
        if self.entries.is_empty() {
            return Err(Diagnostic::new(COMPONENT, "no installed root filesystem"));
        }
        for pair in self.entries.windows(2) {
            if pair[0].id == pair[1].id {
                return Err(Diagnostic::new(
                    COMPONENT,
                    format_args!("duplicate rootfs ID {:?}", pair[0].id.0),
                ));
            }
        }
        Ok(())
    }
}

fn rootfs_error(id: &RootfsId, path: &Path, error: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::new(
        COMPONENT,
        format_args!("rootfs {:?} at {}: {error}", id.0, path.display()),
    )
}

fn binary_error(kind: &str, path: &Path, error: io::Error) -> Diagnostic {
    Diagnostic::new(
        COMPONENT,
        format_args!("{kind} at {}: {error}", path.display()),
    )
}

pub(crate) fn open_absolute(path: &Path, flags: OFlags) -> io::Result<File> {
    let relative = path.strip_prefix("/").map_err(io::Error::other)?;
    let slash = fs::open(
        "/",
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    open_beneath(&File::from(slash), relative, flags)
}

fn clean_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path.components().all(|c| matches!(c, Component::Normal(_)))
}

fn open_beneath(parent: &File, path: &Path, flags: OFlags) -> io::Result<File> {
    if !clean_relative(path) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a clean path below the directory",
        ));
    }
    let fd = fs::openat2(
        parent,
        path,
        flags | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
    )?;
    Ok(fd.into())
}

fn validate_rootfs(root: &File, architecture_executable: &Path) -> io::Result<()> {
    for mountpoint in ["work", "proc", "dev"] {
        open_beneath(
            root,
            Path::new(mountpoint),
            OFlags::PATH | OFlags::DIRECTORY,
        )
        .map_err(|error| io::Error::other(format!("invalid /{mountpoint} mount point: {error}")))?;
    }
    let init = open_beneath(root, Path::new(INIT_NAME), OFlags::PATH)
        .map_err(|error| io::Error::other(format!("invalid {INIT_PATH} mount point: {error}")))?;
    let init_metadata = init.metadata()?;
    if !init_metadata.is_file() || init_metadata.len() != 0 {
        return Err(io::Error::other(format!(
            "{INIT_PATH} must be an empty regular file"
        )));
    }
    let check_architecture = || {
        let executable = open_beneath(
            root,
            architecture_executable,
            OFlags::RDONLY | OFlags::NONBLOCK,
        )?;
        let metadata = executable_metadata(&executable)?;
        validate_elf(&executable, metadata.len(), false)
    };
    check_architecture().map_err(|error| {
        io::Error::other(format!(
            "architecture executable {}: {error}",
            architecture_executable.display()
        ))
    })
}

fn executable_metadata(file: &File) -> io::Result<std::fs::Metadata> {
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.mode() & 0o111 == 0 {
        return Err(io::Error::other("expected an executable regular file"));
    }
    Ok(metadata)
}

pub(crate) fn trusted_binary(path: &Path, require_static: bool) -> io::Result<File> {
    let binary = open_absolute(path, OFlags::RDONLY | OFlags::NONBLOCK)?;
    let metadata = executable_metadata(&binary)?;
    if metadata.uid() != 0 || metadata.mode() & 0o6022 != 0 {
        return Err(io::Error::other(
            "expected root ownership, no set-ID bits and no group/other writes",
        ));
    }
    match fs::fgetxattr_query(&binary, c"security.capability") {
        Err(Errno::NODATA | Errno::NOTSUP) => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err(io::Error::other("file capabilities are not allowed")),
    }
    validate_elf(&binary, metadata.len(), require_static)?;
    Ok(binary)
}

fn validate_elf(file: &File, len: u64, require_static: bool) -> io::Result<()> {
    // Verify the native ELF ABI and program header table without consulting a
    // guest executable, a dynamic loader or external format-detection tools.
    const ELF64: bool = cfg!(target_pointer_width = "64");
    let mut header = [0; 64];
    file.read_exact_at(&mut header[..if ELF64 { 64 } else { 52 }], 0)?;
    let data = if cfg!(target_endian = "little") { 1 } else { 2 };
    let class = if ELF64 { 2 } else { 1 };
    let machine = match std::env::consts::ARCH {
        "x86" => 3,
        "x86_64" => 62,
        "arm" => 40,
        "aarch64" => 183,
        "riscv32" | "riscv64" => 243,
        "powerpc" => 20,
        "powerpc64" => 21,
        "s390x" => 22,
        "loongarch64" => 258,
        _ => return Err(io::Error::other("unsupported host ELF architecture")),
    };
    let word = |index: usize| u16::from_ne_bytes([header[index], header[index + 1]]);
    if header[..7] != [0x7f, b'E', b'L', b'F', class, data, 1]
        || !matches!(word(16), 2 | 3)
        || word(18) != machine
        || header[20..24] != 1u32.to_ne_bytes()
    {
        return Err(io::Error::other(
            "expected an executable ELF for the host architecture",
        ));
    }
    let (offset, size, count, header_size, expected_size) = if ELF64 {
        (
            u64::from_ne_bytes(header[32..40].try_into().unwrap()),
            word(54),
            word(56),
            64,
            56,
        )
    } else {
        (
            u64::from(u32::from_ne_bytes(header[28..32].try_into().unwrap())),
            word(42),
            word(44),
            52,
            32,
        )
    };
    let table_end = offset.checked_add(u64::from(size) * u64::from(count));
    if offset < header_size
        || size != expected_size
        || count == 0
        || count == u16::MAX
        || table_end.is_none_or(|end| end > len)
    {
        return Err(io::Error::other("invalid ELF program header table"));
    }
    let mut loadable = false;
    for n in 0..u64::from(count) {
        let mut kind = [0; 4];
        file.read_exact_at(&mut kind, offset + n * u64::from(size))?;
        match u32::from_ne_bytes(kind) {
            1 => loadable = true, // PT_LOAD
            3 if require_static => {
                return Err(io::Error::other("probe helper has a dynamic interpreter"));
            }
            _ => {}
        }
    }
    if !loadable {
        return Err(io::Error::other("ELF has no loadable segments"));
    }
    Ok(())
}

fn probe_command(bwrap: &File, root: &File, helper: &File) -> Command {
    namespace_command(bwrap, root, helper, None, ["--probe"])
}

pub(crate) fn namespace_command(
    bwrap: &File,
    root: &File,
    init: &File,
    workspace: Option<&File>,
    args: impl IntoIterator<Item = impl AsRef<std::ffi::OsStr>>,
) -> Command {
    let mut command = Command::new(format!("/proc/self/fd/{}", bwrap.as_raw_fd()));
    let root = root.as_raw_fd();
    let init = init.as_raw_fd();
    let workspace = workspace.map(AsRawFd::as_raw_fd);
    command
        .arg0("bwrap")
        .env_clear()
        .args([
            "--unshare-user",
            "--unshare-pid",
            "--as-pid-1",
            "--unshare-ipc",
            "--unshare-uts",
            "--unshare-net",
            "--cap-drop",
            "ALL",
            "--die-with-parent",
            "--new-session",
            "--ro-bind-fd",
        ])
        .arg(root.to_string())
        .args(["/", "--ro-bind-fd"])
        .arg(init.to_string())
        .arg(INIT_PATH);
    if let Some(fd) = workspace {
        command.arg("--bind-fd").arg(fd.to_string()).arg("/work");
    } else {
        command.args(["--tmpfs", "/work"]);
    }
    command
        .args([
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--dir",
            "/work/.tmp",
            "--clearenv",
            "--setenv",
            "PATH",
            "/usr/bin:/bin",
            "--setenv",
            "HOME",
            "/work",
            "--setenv",
            "TMPDIR",
            "/work/.tmp",
            "--setenv",
            "LC_ALL",
            "C",
            "--chdir",
            "/work",
            "--",
            INIT_PATH,
        ])
        .args(args);
    // SAFETY: The caller holds all three verified descriptors through process
    // completion. Only async-signal-safe syscalls affect the forked child.
    // Mark unrelated descriptors close-on-exec, including the std spawn error
    // pipe, but preserve the bind inputs until bubblewrap consumes them.
    // The CLOEXEC bubblewrap descriptor can still be used to resolve execve.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                || libc::syscall(
                    libc::SYS_close_range,
                    3u32,
                    u32::MAX,
                    libc::CLOSE_RANGE_CLOEXEC,
                ) != 0
            {
                return Err(io::Error::last_os_error());
            }
            for fd in [Some(root), Some(init), workspace].into_iter().flatten() {
                if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    command
}
