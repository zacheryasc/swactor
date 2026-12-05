use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::{fs::MetadataExt, process::CommandExt};
use std::path::Path;

use rustix::fs::{self, AtFlags, Mode, OFlags, ResolveFlags, StatxFlags};
use swactor_process::ProcessSpec;

use crate::linux::host::{Diagnostic, cgroup, sandbox};
use crate::model::InstanceId;
use crate::protocol::{init::Identity, workspace::MountId};

use super::ExecTiming;

pub(super) struct Pins {
    pub helper: File,
    pub bwrap: File,
    pub init: File,
    pub rootfs: File,
    pub work: File,
    pub leaf: cgroup::Leaf,
}

fn name(id: InstanceId) -> String {
    format!("{:032x}", u128::from_be_bytes(id.0))
}

impl Pins {
    pub(super) fn spec(
        &self,
        identity: Identity,
        timing: ExecTiming,
    ) -> Result<ProcessSpec, Diagnostic> {
        self.make_spec(identity, timing)
            .map_err(|error| Diagnostic::new("launch handoff", error))
    }

    fn make_spec(&self, identity: Identity, timing: ExecTiming) -> io::Result<ProcessSpec> {
        let pid = std::process::id();
        let mut args = Vec::with_capacity(30);
        args.push(pid.to_string());
        for file in [
            self.leaf.file(),
            &self.bwrap,
            &self.init,
            &self.rootfs,
            &self.work,
        ] {
            let id = DescriptorId::read(file)?;
            args.extend([
                file.as_raw_fd().to_string(),
                id.dev.to_string(),
                id.inode.to_string(),
                id.mount.to_string(),
            ]);
        }
        let limits = self.leaf.limits();
        args.extend([
            limits.memory.clone(),
            limits.pids.clone(),
            limits.cpus.clone(),
            limits.mems.clone(),
        ]);
        args.extend([
            name(identity.instance_id),
            identity.owner_epoch.to_string(),
            identity.setup_sequence.to_string(),
        ]);
        args.extend([
            timing.cancellation_grace.as_millis().to_string(),
            timing.post_leader_drain.as_millis().to_string(),
        ]);
        Ok(ProcessSpec {
            command: format!("/proc/{pid}/fd/{}", self.helper.as_raw_fd()),
            args,
            env: HashMap::new(),
            working_dir: Some("/".into()),
            label: Some("swactor-machine-launch".into()),
        })
    }
}

#[derive(PartialEq, Eq)]
struct DescriptorId {
    dev: u64,
    inode: u64,
    mount: u64,
}

impl DescriptorId {
    fn read(file: &File) -> io::Result<Self> {
        let stat = fs::fstat(file)?;
        Ok(Self {
            dev: stat.st_dev,
            inode: stat.st_ino,
            mount: unique_mount(file)?,
        })
    }
}

fn unique_mount(file: &File) -> io::Result<u64> {
    const UNIQUE: StatxFlags = StatxFlags::from_bits_retain(libc::STATX_MNT_ID_UNIQUE);
    let stat = fs::statx(file, c"", AtFlags::EMPTY_PATH, UNIQUE)?;
    if !StatxFlags::from_bits_retain(stat.stx_mask).contains(UNIQUE) || stat.stx_mnt_id == 0 {
        return Err(io::Error::other("unique mount identity is unavailable"));
    }
    Ok(stat.stx_mnt_id)
}

const DIRECTORY: OFlags = OFlags::PATH.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);
const BENEATH: ResolveFlags = ResolveFlags::BENEATH.union(ResolveFlags::NO_SYMLINKS);

pub(super) fn open_workspace(
    root: &Path,
    instance: InstanceId,
    mount: MountId,
) -> io::Result<File> {
    let namespace = std::fs::metadata("/proc/self/ns/mnt")?.ino();
    let root = sandbox::open_absolute(root, DIRECTORY)?;
    let stat = fs::fstat(&root)?;
    if stat.st_uid != 0 || stat.st_mode & 0o022 != 0 {
        return Err(io::Error::other(
            "workspace mount parent is not administrator-owned",
        ));
    }
    let root_mount = unique_mount(&root)?;
    let dir = fs::openat2(
        &root,
        name(instance).as_str(),
        DIRECTORY,
        Mode::empty(),
        BENEATH,
    )?;
    let dir = File::from(dir);
    if mount.namespace_inode != namespace
        || mount.mount_id == root_mount
        || unique_mount(&dir)? != mount.mount_id
        || fs::fstatfs(&dir)?.f_type as u32 != libc::EXT4_SUPER_MAGIC as u32
    {
        return Err(io::Error::other(
            "workspace mount identity changed or is not visible to the launcher",
        ));
    }
    let data = File::from(fs::openat2(
        &dir,
        c"data",
        DIRECTORY,
        Mode::empty(),
        BENEATH | ResolveFlags::NO_XDEV,
    )?);
    let stat = fs::fstat(&data)?;
    if stat.st_uid != rustix::process::geteuid().as_raw()
        || stat.st_gid != 0
        || stat.st_mode & 0o777 != 0o700
    {
        return Err(io::Error::other(
            "workspace data ownership or permissions changed",
        ));
    }
    Ok(data)
}

/// Entrypoint for the local, non-setuid launcher. The supervisor holds each
/// pinned descriptor until this attempt joins or gets an authenticated Ready.
/// The helper only reopens verified descriptors in its own parent's proc table;
/// no external path or command enters this handoff.
pub fn run_helper(mut args: impl Iterator<Item = String>) -> io::Result<()> {
    let uid = rustix::process::geteuid();
    if uid.is_root() || uid != rustix::process::getuid() {
        return Err(io::Error::other(
            "launcher requires the unprivileged member identity",
        ));
    }
    let parent: i32 = number(&mut args)?;
    // SAFETY: getppid does not access pointers or change process state.
    if parent <= 1 || unsafe { libc::getppid() } != parent {
        return Err(io::Error::other("launcher parent changed"));
    }
    let proc_fds = fs::open(format!("/proc/{parent}/fd"), DIRECTORY, Mode::empty())?;
    if fs::fstatfs(&proc_fds)?.f_type as u32 != libc::PROC_SUPER_MAGIC as u32 {
        return Err(io::Error::other("missing procfs descriptor handoff"));
    }
    let leaf = reopen(&proc_fds, &mut args, DIRECTORY)?;
    let binary = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let bwrap = reopen(&proc_fds, &mut args, binary)?;
    let init = reopen(&proc_fds, &mut args, binary)?;
    let rootfs = reopen(&proc_fds, &mut args, DIRECTORY)?;
    let work = reopen(&proc_fds, &mut args, DIRECTORY)?;
    drop(proc_fds);
    let limits = cgroup::Limits {
        memory: next(&mut args)?,
        pids: next(&mut args)?,
        cpus: next(&mut args)?,
        mems: next(&mut args)?,
    };
    let (identity, timing) = super::super::init::parse_launch(args)?;
    cgroup::enter(&leaf, &limits).map_err(io::Error::other)?;
    drop(leaf);
    let argv = [
        name(identity.instance_id),
        identity.owner_epoch.to_string(),
        identity.setup_sequence.to_string(),
        timing.cancellation_grace.as_millis().to_string(),
        timing.post_leader_drain.as_millis().to_string(),
    ];
    Err(sandbox::namespace_command(&bwrap, &rootfs, &init, Some(&work), argv).exec())
}

fn reopen(
    proc_fds: &impl std::os::fd::AsFd,
    args: &mut impl Iterator<Item = String>,
    flags: OFlags,
) -> io::Result<File> {
    let fd: u32 = number(args)?;
    if fd < 3 || fd > i32::MAX as u32 {
        return Err(io::Error::other("invalid handed-off descriptor"));
    }
    let expected = DescriptorId {
        dev: number(args)?,
        inode: number(args)?,
        mount: number(args)?,
    };
    // A proc magic link is intentional, restricted to a decimal descriptor in
    // the parent table. Reopening by inode and unique mount rejects reuse.
    let file = File::from(fs::openat(proc_fds, fd.to_string(), flags, Mode::empty())?);
    if DescriptorId::read(&file)? != expected {
        return Err(io::Error::other("handed-off descriptor identity changed"));
    }
    Ok(file)
}

fn next(args: &mut impl Iterator<Item = String>) -> io::Result<String> {
    args.next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "incomplete launch handoff"))
}

fn number<T: std::str::FromStr>(args: &mut impl Iterator<Item = String>) -> io::Result<T> {
    next(args)?
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid launch handoff number"))
}
