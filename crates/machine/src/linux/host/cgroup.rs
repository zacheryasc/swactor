use std::collections::BTreeSet;
use std::ffi::{OsStr, c_int};
use std::fmt::{Display, Write as _};
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::num::NonZeroU32;
use std::ops::RangeInclusive;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::FileExt as _;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{self, AtFlags, CWD, FileType, Mode, OFlags, ResolveFlags, Stat};
use rustix::io::Errno;

use super::Diagnostic;
use crate::model::{Bytes, CoreId, CpuId, InstanceId, Topology};
use crate::store::{Absence, Instance, ResourceId};

const CPU_SYSFS: &str = "/sys/devices/system/cpu";
const DIR: OFlags = OFlags::PATH.union(OFlags::DIRECTORY);
const SAME_MOUNT: ResolveFlags = ResolveFlags::NO_XDEV.union(ResolveFlags::NO_SYMLINKS);
const BENEATH: ResolveFlags = SAME_MOUNT.union(ResolveFlags::BENEATH);
const MAX_READ: u64 = 1 << 20;
const MAX_IDS: u64 = 1 << 20;
// The first kernfs node is the actual cgroup hierarchy root, not a subtree mount.
const HIERARCHY_INODE: u64 = 1;

pub(super) fn probe(
    root: &Path,
    pids: NonZeroU32,
) -> Result<(Topology, NonZeroU32, Bytes), Diagnostic> {
    let delegated = delegated_root(root)?;
    let page_size = page_size()?;
    let (hierarchy, ram) = hierarchy_and_ram(&delegated, page_size)?;
    let process = self_proc()?;
    verify_membership(&process, &hierarchy, &delegated)?;
    // A later launch needs write access to the common ancestor's cgroup.procs,
    // not just the destination's. Do not move a process to test that access.
    writable(&delegated, "cgroup.procs")?;

    let cpu_sysfs = cpu_sysfs()?;
    let before = Sets::read(&cpu_sysfs, &delegated)?;
    let capacity = read_topology(&cpu_sysfs, &before)?;
    let limits = Limits {
        memory: page_size.to_string(),
        pids: pids.to_string(),
        cpus: before.cpus,
        mems: before.mems,
    };
    check_leaf(&delegated, &limits)?;
    let after = Sets::read(&cpu_sysfs, &delegated)?;
    if before.online != after.online || before.present != after.present {
        return Err(topology("online or present CPUs changed during the probe"));
    }
    if limits.cpus != after.cpus || limits.mems != after.mems {
        return Err(cgroup(
            "delegated effective CPUs or memory nodes changed during the probe",
        ));
    }
    verify_delegation(&delegated)?;
    verify_membership(&process, &hierarchy, &delegated)?;
    Ok((capacity, page_size, ram))
}

#[derive(Debug)]
pub(crate) struct Limits {
    pub(crate) memory: String,
    pub(crate) pids: String,
    pub(crate) cpus: String,
    pub(crate) mems: String,
}

impl Limits {
    fn controls(&self) -> [(&'static str, &str); 6] {
        [
            ("cpuset.mems", &self.mems),
            ("cpuset.cpus", &self.cpus),
            ("memory.max", &self.memory),
            ("memory.swap.max", "0"),
            ("memory.oom.group", "1"),
            ("pids.max", &self.pids),
        ]
    }

    fn verify(&self, leaf: &File) -> Result<(), Diagnostic> {
        for (name, value) in self.controls() {
            expect_control(leaf, name, value)?;
        }
        expect_control(leaf, "cpuset.cpus.effective", &self.cpus)?;
        expect_control(leaf, "cpuset.mems.effective", &self.mems)
    }
}

#[derive(Debug)]
pub(crate) struct Leaf {
    file: File,
    id: ResourceId,
    limits: Limits,
}

impl Leaf {
    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn id(&self) -> ResourceId {
        self.id
    }

    pub(crate) fn limits(&self) -> &Limits {
        &self.limits
    }
}

#[derive(Debug)]
pub(crate) struct PrepareError {
    pub diagnostic: Diagnostic,
    pub leaf_id: Option<ResourceId>,
}

impl From<Diagnostic> for PrepareError {
    fn from(diagnostic: Diagnostic) -> Self {
        Self {
            diagnostic,
            leaf_id: None,
        }
    }
}

pub(crate) fn prepare(root: &Path, instance: &Instance) -> Result<Leaf, PrepareError> {
    let delegated = delegated_root(root)?;
    let page = page_size()?;
    let (hierarchy, ram) = hierarchy_and_ram(&delegated, page)?;
    let requested = instance.allocation.ram();
    if requested > ram {
        return Err(cgroup("admitted RAM exceeds the current enforceable ceiling").into());
    }
    if requested == Bytes::ZERO || requested.get() % i64::from(page.get()) != 0 {
        return Err(cgroup("admitted RAM is not a positive whole number of host pages").into());
    }

    let process = self_proc()?;
    verify_membership(&process, &hierarchy, &delegated)?;
    writable(&delegated, "cgroup.procs")?;

    let cpu_sysfs = cpu_sysfs()?;
    let before = Sets::read(&cpu_sysfs, &delegated)?;
    let capacity = read_topology(&cpu_sysfs, &before)?;
    let groups = capacity.cores();
    for core in instance.allocation.cores() {
        if !groups
            .binary_search_by(|candidate| candidate.identity.cmp(core))
            .is_ok_and(|index| groups[index].eligible)
        {
            return Err(
                topology(format_args!("admitted core {core:?} is no longer eligible")).into(),
            );
        }
    }
    let limits = Limits {
        memory: requested.get().to_string(),
        pids: instance.pid_limit.to_string(),
        cpus: format_cpus(instance.allocation.cores()),
        mems: before.mems,
    };
    let name = instance_name(instance.id);
    let name = Path::new(OsStr::from_bytes(&name));
    fs::mkdirat(&delegated, name, Mode::RWXU).map_err(|err| {
        cgroup(format_args!(
            "create instance leaf {}: {err}",
            name.display()
        ))
    })?;

    // Never open an existing leaf on mkdir failure or unlink one blindly. If
    // pinning fails, the deterministic name is left for teardown to reconcile.
    let (file, stat) = pin_leaf(&delegated, name)?;
    let leaf = Leaf {
        file,
        id: leaf_id(&stat),
        limits,
    };
    let configure = || {
        configure_leaf(&leaf.file, &stat, &leaf.limits)?;
        writable(&leaf.file, "cgroup.kill")?;
        let after = Sets::read(&cpu_sysfs, &delegated)?;
        if before.online != after.online || before.present != after.present {
            return Err(topology(
                "online or present CPUs changed during leaf preparation",
            ));
        }
        if before.cpus != after.cpus || leaf.limits.mems != after.mems {
            return Err(cgroup(
                "delegated effective CPUs or memory nodes changed during leaf preparation",
            ));
        }
        verify_delegation(&delegated)?;
        verify_membership(&process, &hierarchy, &delegated)
    };
    match configure() {
        Ok(()) => Ok(leaf),
        Err(diagnostic) => Err(PrepareError {
            diagnostic,
            leaf_id: Some(leaf.id()),
        }),
    }
}

/// Resolve the actual system service subtree, not a caller-selected sibling.
pub(crate) fn systemd_subtree() -> Result<PathBuf, Diagnostic> {
    let entries = membership_entries(&self_proc()?)?;
    let relative = unified_path(&entries)?.strip_prefix("/").map_err(cgroup)?;
    let invalid = || cgroup("run the machine member in a delegated systemd service");
    if !relative
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(invalid());
    }
    let subtree = if relative.file_name() == Some(OsStr::new("manager")) {
        relative.parent().ok_or_else(invalid)?
    } else {
        relative
    };
    if subtree.extension() != Some(OsStr::new("service")) {
        return Err(invalid());
    }
    Ok(Path::new("/sys/fs/cgroup").join(subtree))
}

/// Require proof that only this member process survived in the unit before any
/// workspace fencing. Residual leaves may exist, but none may contain tasks or
/// children. Any leaf not recognized by the ledger fails the caller's audit.
pub(crate) fn startup_inventory(
    path: &Path,
    deadline: Instant,
) -> Result<Vec<(InstanceId, ResourceId)>, Diagnostic> {
    if systemd_subtree()? != path {
        return Err(cgroup(
            "configured delegation does not match the member's systemd unit",
        ));
    }
    let root = cgroup_subtree(path)?;
    prove_teardown_parent(&root, None, deadline)?;
    let me = rustix::process::getpid().to_string();
    if !read_at(&root, "cgroup.procs", "cgroup")?.trim().is_empty() {
        // Older systemd starts the member at the root of its delegated unit.
        // Migrate only ourselves, never an unidentified surviving process.
        expect_control(&root, "cgroup.procs", &me)?;
        match fs::mkdirat(&root, "manager", Mode::RWXU) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(cgroup(format_args!("create manager subgroup: {error}"))),
        }
        let manager = startup_manager(&root)?;
        expect_control(&manager, "cgroup.procs", "")?;
        write_control(&manager, "cgroup.procs", "0")?;
    }
    expect_control(&root, "cgroup.procs", "")?;
    let manager = startup_manager(&root)?;
    expect_control(&manager, "cgroup.procs", &me)?;
    let mut inventory = Vec::new();
    let root_scan = open_beneath(&root, ".", OFlags::RDONLY | OFlags::DIRECTORY).map_err(cgroup)?;
    for entry in fs::Dir::new(root_scan).map_err(cgroup)? {
        teardown_time(deadline)?;
        let entry = entry.map_err(cgroup)?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b".." | b"manager") || entry.file_type() == FileType::RegularFile {
            continue;
        }
        let invalid = || {
            cgroup(format_args!(
                "unexpected entry in member unit: {:?}",
                entry.file_name()
            ))
        };
        if entry.file_type() != FileType::Directory || name.len() != 32 {
            return Err(invalid());
        }
        let text = std::str::from_utf8(name).map_err(|_| invalid())?;
        let id = InstanceId(
            u128::from_str_radix(text, 16)
                .map_err(|_| invalid())?
                .to_be_bytes(),
        );
        if instance_name(id) != name {
            return Err(invalid());
        }
        let (leaf, stat) = pin_leaf(&root, Path::new(OsStr::from_bytes(name)))?;
        verify_leaf(&leaf, &stat)?;
        expect_empty_leaf(&leaf)?;
        inventory.push((id, leaf_id(&stat)));
    }
    Ok(inventory)
}

fn startup_manager(root: &File) -> Result<File, Diagnostic> {
    let manager = open_beneath(root, "manager", DIR).map_err(cgroup)?;
    if leaf_stat(&manager)?.st_nlink != 2 {
        return Err(cgroup("manager cgroup contains child cgroups"));
    }
    Ok(manager)
}

pub(crate) fn enable_delegation(path: &Path) -> Result<(), Diagnostic> {
    let root = cgroup_subtree(path)?;
    write_control(&root, "cgroup.subtree_control", "+cpuset +memory +pids")?;
    verify_delegation(&root)
}

/// Stop a matching leaf independently of the worker that owns its Exec streams.
pub(crate) fn kill_for_teardown(
    root: &Path,
    instance: InstanceId,
    expected: ResourceId,
    deadline: Instant,
) -> Result<(), Diagnostic> {
    teardown_time(deadline)?;
    let root = cgroup_subtree(root)?;
    let name = instance_name(instance);
    let name = Path::new(OsStr::from_bytes(&name));
    if let Some((leaf, _)) = teardown_leaf(&root, name, Some(expected), deadline)? {
        teardown_time(deadline)?;
        write_control(&leaf, "cgroup.kill", "1")?;
    }
    Ok(())
}

/// The caller has settled setup and fenced all further work for this instance.
pub(crate) fn remove_for_teardown(
    root: &Path,
    instance: InstanceId,
    expected: Option<ResourceId>,
    deadline: Instant,
) -> Result<Absence, Diagnostic> {
    teardown_time(deadline)?;
    let root = cgroup_subtree(root)?;
    let name = instance_name(instance);
    let name = Path::new(OsStr::from_bytes(&name));
    let Some((leaf, pinned)) = teardown_leaf(&root, name, expected, deadline)? else {
        return Ok(Absence::Verified(expected));
    };
    teardown_time(deadline)?;
    write_control(&leaf, "cgroup.kill", "1")?;
    let events = open_beneath(&leaf, "cgroup.events", OFlags::RDONLY)
        .map_err(|err| cgroup(format_args!("open cgroup.events: {err}")))?;
    wait_empty(&events, deadline)?;

    // The delegated parent has one trusted writer for this name. Linux has
    // no compare-and-rmdir API; rmdir itself checks for live tasks/children.
    let (_named, stat) = pin_leaf(&root, name)?;
    if !same_inode(&pinned, &stat) {
        return Err(cgroup("instance leaf was replaced; refusing to remove it"));
    }
    if stat.st_nlink != 2 {
        return Err(cgroup(
            "instance cgroup has descendants; refusing to remove it",
        ));
    }
    teardown_time(deadline)?;
    fs::unlinkat(&root, name, AtFlags::REMOVEDIR)
        .map_err(|err| cgroup(format_args!("remove leaf {}: {err}", name.display())))?;

    // Kernfs can report nlink == 2 even on a removed directory fd. Reading
    // the pinned base control at offset zero must now fail with ENODEV: rmdir
    // deactivates the leaf and its controls before returning.
    match events.read_at(&mut [0], 0) {
        Err(err) if err.raw_os_error() == Some(libc::ENODEV) => (),
        Err(err) => return Err(cgroup(format_args!("verify removed cgroup.events: {err}"))),
        Ok(_) => {
            return Err(cgroup(
                "the removed leaf's pinned cgroup.events is still active",
            ));
        }
    }
    require_vacant(&root, name)?;
    Ok(Absence::Verified(expected))
}

fn teardown_leaf(
    root: &File,
    name: &Path,
    expected: Option<ResourceId>,
    deadline: Instant,
) -> Result<Option<(File, Stat)>, Diagnostic> {
    let leaf = match open_beneath(root, name, DIR) {
        Ok(leaf) => leaf,
        Err(Errno::NOENT) => {
            prove_teardown_parent(root, expected, deadline)?;
            // Unified cgroups have no rename operation (unlike cgroup v1).
            // In this verified parent an absent name cannot conceal a live
            // leaf moved under a different name or into another cgroup.
            teardown_time(deadline)?;
            require_vacant(root, name)?;
            return Ok(None);
        }
        Err(err) => return Err(cgroup(format_args!("pin leaf {}: {err}", name.display()))),
    };
    let stat = leaf_stat(&leaf)?;
    match expected {
        None => return Err(cgroup("instance cgroup exists without a recorded identity")),
        Some(expected) if expected != leaf_id(&stat) => {
            return Err(cgroup(
                "instance cgroup identity does not match the recorded resource",
            ));
        }
        Some(_) => (),
    }
    // A matching direct child proves its parent without relying on manager
    // or enabled controllers. Check that it is still a leaf before recursive kill.
    verify_leaf(&leaf, &stat)?;
    Ok(Some((leaf, stat)))
}

fn require_vacant(root: &File, name: &Path) -> Result<(), Diagnostic> {
    match open_beneath(root, name, DIR) {
        Err(Errno::NOENT) => Ok(()),
        Err(err) => Err(cgroup(format_args!(
            "verify vacant leaf {}: {err}",
            name.display()
        ))),
        Ok(_) => Err(cgroup(format_args!(
            "cgroup path {} is not vacant",
            name.display()
        ))),
    }
}

fn teardown_time(deadline: Instant) -> Result<Duration, Diagnostic> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(cgroup("cgroup teardown deadline elapsed"));
    }
    Ok(remaining)
}

fn wait_empty(events: &File, deadline: Instant) -> Result<(), Diagnostic> {
    // Kernfs reports changes through POLLPRI (with POLLERR); POLLIN would
    // always be ready. Use the same fd and read from offset zero to rearm it.
    let mut fds = [PollFd::new(events, PollFlags::PRI)];
    let mut status = [0; 128];
    loop {
        teardown_time(deadline)?;
        let count = events
            .read_at(&mut status, 0)
            .map_err(|err| cgroup(format_args!("read cgroup.events: {err}")))?;
        let status = &status[..count];
        if status.starts_with(b"populated 0\n") {
            return Ok(());
        }
        if !status.starts_with(b"populated 1\n") {
            return Err(cgroup("invalid populated state in cgroup.events"));
        }
        loop {
            let timeout = Timespec::try_from(teardown_time(deadline)?).map_err(cgroup)?;
            match poll(&mut fds, Some(&timeout)) {
                Ok(0) => return Err(cgroup("instance cgroup did not empty before the deadline")),
                Ok(_) if fds[0].revents().contains(PollFlags::PRI) => break,
                Ok(_) => return Err(cgroup("unexpected cgroup.events readiness")),
                Err(Errno::INTR) => (),
                Err(err) => return Err(cgroup(format_args!("poll cgroup.events: {err}"))),
            }
        }
    }
}

fn instance_name(instance: InstanceId) -> [u8; 32] {
    let mut name = [0; 32];
    write!(
        &mut &mut name[..],
        "{:032x}",
        u128::from_be_bytes(instance.0)
    )
    .expect("fixed instance cgroup name");
    name
}

fn leaf_id(stat: &Stat) -> ResourceId {
    let mut id = [0; 16];
    id[..8].copy_from_slice(&stat.st_dev.to_be_bytes());
    id[8..].copy_from_slice(&stat.st_ino.to_be_bytes());
    ResourceId(id)
}

/// Move only the trusted launch helper, never a PID supplied by a caller.
pub(crate) fn enter(leaf: &File, limits: &Limits) -> Result<(), Diagnostic> {
    let kind =
        fs::fstatfs(leaf).map_err(|err| cgroup(format_args!("inspect leaf filesystem: {err}")))?;
    if kind.f_type as u32 != libc::CGROUP2_SUPER_MAGIC as u32 {
        return Err(cgroup("launch leaf is not on cgroup2"));
    }
    let stat = leaf_stat(leaf)?;
    verify_leaf(leaf, &stat)?;
    let memory = limits
        .memory
        .parse::<i64>()
        .ok()
        .filter(|&bytes| bytes > 0)
        .ok_or_else(|| cgroup("invalid admitted memory.max"))?;
    limits
        .pids
        .parse::<NonZeroU32>()
        .map_err(|err| cgroup(format_args!("invalid admitted pids.max: {err}")))?;
    let page = page_size()?;
    let parent = hierarchy_parent(leaf)?;
    let verify_ram = || {
        let (_, ram) = hierarchy_and_ram(&parent, page)?;
        if memory > ram.get() {
            return Err(cgroup(
                "admitted RAM exceeds the current enforceable ceiling",
            ));
        }
        Ok(())
    };
    expect_empty_leaf(leaf)?;
    limits.verify(leaf)?;
    verify_ram()?;
    write_control(leaf, "cgroup.procs", "0")?;
    expect_control(leaf, "cgroup.procs", &rustix::process::getpid().to_string())?;
    limits.verify(leaf)?;

    // The prepared local memory.max may still read back unchanged after an
    // administrator lowers an ancestor's ceiling between prepare and launch.
    verify_ram()
}

fn format_cpus(cores: &[CoreId]) -> String {
    let mut ids: Vec<_> = cores
        .iter()
        .flat_map(CoreId::siblings)
        .map(|cpu| cpu.0)
        .collect();
    ids.sort_unstable();
    let mut cpus = String::new();
    let mut ids = ids.into_iter().peekable();
    while let Some(first) = ids.next() {
        let mut last = first;
        while ids
            .peek()
            .is_some_and(|&next| last.checked_add(1) == Some(next))
        {
            last = ids.next().expect("peeked CPU");
        }
        if !cpus.is_empty() {
            cpus.push(',');
        }
        if first == last {
            write!(cpus, "{first}").expect("write to String");
        } else {
            write!(cpus, "{first}-{last}").expect("write to String");
        }
    }
    cpus
}

fn cgroup(detail: impl Display) -> Diagnostic {
    Diagnostic::new("cgroup", detail)
}

fn topology(detail: impl Display) -> Diagnostic {
    Diagnostic::new("topology", detail)
}

fn delegated_root(path: &Path) -> Result<File, Diagnostic> {
    let root = cgroup_subtree(path)?;
    verify_delegation(&root)?;
    Ok(root)
}

fn cgroup_subtree(path: &Path) -> Result<File, Diagnostic> {
    let root = open_filesystem(path, libc::CGROUP2_SUPER_MAGIC as u32, "cgroup2", "cgroup")?;
    if is_hierarchy_root(&root)? {
        return Err(cgroup(
            "configure a delegated subtree, not the cgroup2 hierarchy root",
        ));
    }
    Ok(root)
}

fn cpu_sysfs() -> Result<File, Diagnostic> {
    open_filesystem(
        Path::new(CPU_SYSFS),
        libc::SYSFS_MAGIC as u32,
        "sysfs",
        "topology",
    )
}

fn open_filesystem(
    path: &Path,
    magic: u32,
    expected: &str,
    component: &'static str,
) -> Result<File, Diagnostic> {
    if !path.is_absolute() {
        return Err(Diagnostic::new(
            component,
            format_args!("{} must be an absolute path", path.display()),
        ));
    }
    let fail = |err| Diagnostic::new(component, format_args!("{}: {err}", path.display()));
    let fd = fs::openat2(
        CWD,
        path,
        DIR | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )
    .map_err(fail)?;
    if fs::fstatfs(&fd).map_err(fail)?.f_type as u32 != magic {
        return Err(Diagnostic::new(
            component,
            format_args!("{} is not on {expected}", path.display()),
        ));
    }
    Ok(File::from(fd))
}

fn open_beneath(parent: &File, path: impl rustix::path::Arg, flags: OFlags) -> Result<File, Errno> {
    fs::openat2(
        parent,
        path,
        flags | OFlags::CLOEXEC,
        Mode::empty(),
        BENEATH,
    )
    .map(File::from)
}

fn bytes_at(parent: &File, name: &str) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_beneath(parent, name, OFlags::RDONLY)?
        .take(MAX_READ + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_READ {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "read exceeds kernel interface bound",
        ));
    }
    Ok(bytes)
}

fn text_at(parent: &File, name: &str) -> io::Result<String> {
    String::from_utf8(bytes_at(parent, name)?)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_at(parent: &File, name: &str, component: &'static str) -> Result<String, Diagnostic> {
    text_at(parent, name)
        .map_err(|err| Diagnostic::new(component, format_args!("read {name}: {err}")))
}

fn self_proc() -> Result<File, Diagnostic> {
    let proc = open_filesystem(
        Path::new("/proc"),
        libc::PROC_SUPER_MAGIC as u32,
        "procfs",
        "cgroup",
    )?;
    // The process's PID in this procfs mount can differ from getpid() in a nested PID namespace.
    let pid = fs::readlinkat(&proc, "self", Vec::new())
        .map_err(|err| cgroup(format_args!("read /proc/self: {err}")))?;
    if pid.to_bytes().is_empty() || !pid.to_bytes().iter().all(u8::is_ascii_digit) {
        return Err(cgroup("invalid /proc/self PID"));
    }
    open_beneath(&proc, pid.as_c_str(), DIR)
        .map_err(|err| cgroup(format_args!("open /proc/self: {err}")))
}

fn membership_entries(process: &File) -> Result<Vec<u8>, Diagnostic> {
    bytes_at(process, "cgroup").map_err(|err| cgroup(format_args!("read /proc/self/cgroup: {err}")))
}

fn unified_path(bytes: &[u8]) -> Result<&Path, Diagnostic> {
    let mut entries = bytes
        .split(|&byte| byte == b'\n')
        .filter_map(|line| line.strip_prefix(b"0::"));
    let absolute = entries
        .next()
        .filter(|_| entries.next().is_none())
        .ok_or_else(|| cgroup("no unique unified cgroup v2 entry in /proc/self/cgroup"))?;
    Ok(Path::new(OsStr::from_bytes(absolute)))
}

fn verify_membership(process: &File, hierarchy: &File, delegated: &File) -> Result<(), Diagnostic> {
    let bytes = membership_entries(process)?;
    let absolute = unified_path(&bytes)?;
    let mismatch = || {
        cgroup(format_args!(
            "process must be in the configured delegated root's manager subgroup (currently {})",
            absolute.display()
        ))
    };
    let relative = absolute.strip_prefix("/").map_err(|_| mismatch())?;
    if relative.file_name() != Some(OsStr::new("manager"))
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(mismatch());
    }
    let manager = open_beneath(delegated, "manager", DIR)
        .and_then(fs::fstat)
        .map_err(|err| cgroup(format_args!("open configured manager subgroup: {err}")))?;
    let actual = open_beneath(hierarchy, relative, DIR)
        .and_then(fs::fstat)
        .map_err(|err| {
            cgroup(format_args!(
                "resolve /proc/self/cgroup in the cgroup2 hierarchy: {err}"
            ))
        })?;
    if !same_inode(&manager, &actual) {
        return Err(mismatch());
    }
    Ok(())
}

fn prove_teardown_parent(
    root: &File,
    expected: Option<ResourceId>,
    deadline: Instant,
) -> Result<(), Diagnostic> {
    let pinned =
        fs::fstat(root).map_err(|err| cgroup(format_args!("inspect delegated root: {err}")))?;
    if expected.is_some_and(|id| id.0[..8] != pinned.st_dev.to_be_bytes()) {
        return Err(cgroup(
            "delegated root is on a different filesystem from the recorded leaf",
        ));
    }
    let mut hierarchy = hierarchy_parent(root)?;
    while !is_hierarchy_root(&hierarchy)? {
        teardown_time(deadline)?;
        hierarchy = hierarchy_parent(&hierarchy)?;
    }
    let bytes = membership_entries(&self_proc()?)?;
    let absolute = unified_path(&bytes)?;
    let mismatch = || cgroup("cannot prove the configured delegated root from member ancestry");
    let relative = absolute.strip_prefix("/").map_err(|_| mismatch())?;
    if !relative
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(mismatch());
    }
    let actual = open_beneath(&hierarchy, relative, DIR)
        .map_err(|err| cgroup(format_args!("resolve member cgroup during teardown: {err}")))?;
    let stat =
        fs::fstat(&actual).map_err(|err| cgroup(format_args!("inspect member cgroup: {err}")))?;
    // Manager membership and enabled controllers are setup prerequisites.
    // During teardown the member in the pinned root itself is also evidence.
    if same_inode(&pinned, &stat) {
        return Ok(());
    }
    if relative.file_name() == Some(OsStr::new("manager")) {
        let parent = fs::fstat(hierarchy_parent(&actual)?)
            .map_err(|err| cgroup(format_args!("inspect manager's parent: {err}")))?;
        if same_inode(&pinned, &parent) {
            return Ok(());
        }
    }
    Err(mismatch())
}

fn same_inode(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev && left.st_ino == right.st_ino
}

fn verify_delegation(root: &File) -> Result<(), Diagnostic> {
    if read_at(root, "cgroup.type", "cgroup")?.trim() != "domain" {
        return Err(cgroup("the delegated root must be a domain cgroup"));
    }
    let mut processes = open_beneath(root, "cgroup.procs", OFlags::RDONLY)
        .map_err(|err| cgroup(format_args!("open delegated root cgroup.procs: {err}")))?;
    if processes
        .read(&mut [0])
        .map_err(|err| cgroup(format_args!("read delegated root cgroup.procs: {err}")))?
        != 0
    {
        return Err(cgroup(
            "the delegated root contains processes; move them to manager",
        ));
    }
    let enabled = read_at(root, "cgroup.subtree_control", "cgroup")?;
    for controller in ["cpuset", "memory", "pids"] {
        if !enabled
            .split_ascii_whitespace()
            .any(|word| word == controller)
        {
            return Err(cgroup(format_args!(
                "{controller} not delegated (not enabled in cgroup.subtree_control)"
            )));
        }
    }
    Ok(())
}

fn positive_sysconf(name: c_int, label: &str) -> Result<u64, Diagnostic> {
    // SAFETY: sysconf takes a constant selector and no pointers.
    let value = unsafe { libc::sysconf(name) };
    u64::try_from(value)
        .ok()
        .filter(|&value| value != 0)
        .ok_or_else(|| cgroup(format_args!("could not determine {label}")))
}

fn page_size() -> Result<NonZeroU32, Diagnostic> {
    u32::try_from(positive_sysconf(libc::_SC_PAGESIZE, "host page size")?)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(|| cgroup("unsupported host page size"))
}

fn is_hierarchy_root(dir: &File) -> Result<bool, Diagnostic> {
    fs::fstat(dir)
        .map(|stat| stat.st_ino == HIERARCHY_INODE)
        .map_err(|err| cgroup(format_args!("inspect cgroup2 ancestor: {err}")))
}

fn hierarchy_parent(dir: &File) -> Result<File, Diagnostic> {
    fs::openat2(dir, "..", DIR | OFlags::CLOEXEC, Mode::empty(), SAME_MOUNT)
        .map(File::from)
        .map_err(|err| {
            cgroup(format_args!(
                "walk to the full cgroup2 hierarchy root: {err}"
            ))
        })
}

fn hierarchy_and_ram(root: &File, page_size: NonZeroU32) -> Result<(File, Bytes), Diagnostic> {
    let mut ram = positive_sysconf(libc::_SC_PHYS_PAGES, "physical RAM")?
        .checked_mul(u64::from(page_size.get()))
        .ok_or_else(|| cgroup("physical RAM byte count overflow"))?;
    let mut ancestor = None;
    loop {
        let dir = ancestor.as_ref().unwrap_or(root);
        let limit = read_at(dir, "memory.max", "cgroup")?;
        if limit.trim() != "max" {
            ram = ram.min(limit.trim().parse().map_err(|err| {
                cgroup(format_args!("invalid cgroup2 ancestor memory.max: {err}"))
            })?);
        }
        let parent = hierarchy_parent(dir)?;
        if is_hierarchy_root(&parent)? {
            let ram = Bytes::new(i128::from(ram)).map_err(cgroup)?;
            return Ok((parent, ram));
        }
        ancestor = Some(parent);
    }
}

struct Sets {
    online: String,
    present: String,
    cpus: String,
    mems: String,
}

impl Sets {
    fn read(cpu_sysfs: &File, delegated: &File) -> Result<Self, Diagnostic> {
        let list = |dir: &File, name, component| -> Result<String, Diagnostic> {
            let mut value = read_at(dir, name, component)?;
            value.truncate(value.trim_end().len());
            Ok(value)
        };
        Ok(Self {
            online: list(cpu_sysfs, "online", "topology")?,
            present: list(cpu_sysfs, "present", "topology")?,
            cpus: list(delegated, "cpuset.cpus.effective", "cgroup")?,
            mems: list(delegated, "cpuset.mems.effective", "cgroup")?,
        })
    }
}

fn for_ranges(
    value: &str,
    max_id: u32,
    component: &'static str,
    name: &str,
    mut consume: impl FnMut(RangeInclusive<u32>),
) -> Result<(), Diagnostic> {
    let invalid = || Diagnostic::new(component, format_args!("invalid or oversized {name} list"));
    let mut last = None;
    let mut total = 0;
    for item in value.trim().split(',') {
        let (lo, hi) = match item.split_once('-') {
            Some((lo, hi)) => (lo, hi),
            None => (item, item),
        };
        let lo = lo.parse::<u32>().map_err(|_| invalid())?;
        let hi = hi.parse::<u32>().map_err(|_| invalid())?;
        if lo > hi || hi > max_id || last.is_some_and(|last| last >= lo) {
            return Err(invalid());
        }
        total += u64::from(hi) - u64::from(lo) + 1;
        if total > MAX_IDS {
            return Err(invalid());
        }
        last = Some(hi);
        consume(lo..=hi);
    }
    Ok(())
}

fn cpu_set(
    value: &str,
    max: u32,
    component: &'static str,
    name: &str,
) -> Result<BTreeSet<CpuId>, Diagnostic> {
    let mut cpus = BTreeSet::new();
    for_ranges(value, max, component, name, |range| {
        cpus.extend(range.map(CpuId));
    })?;
    Ok(cpus)
}

fn optional_level(dir: &File, name: &str) -> Result<Option<u32>, Diagnostic> {
    match text_at(dir, name) {
        Ok(value) if value.trim() == "-1" => Ok(None),
        Ok(value) => value
            .trim()
            .parse::<u32>()
            .map(Some)
            .map_err(|err| topology(format_args!("invalid {name}: {err}"))),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(topology(format_args!("read {name}: {err}"))),
    }
}

fn read_topology(sysfs: &File, sets: &Sets) -> Result<Topology, Diagnostic> {
    let max_cpu = read_at(sysfs, "kernel_max", "topology")?
        .trim()
        .parse::<u32>()
        .map_err(|err| topology(format_args!("kernel_max: {err}")))?;
    let online = cpu_set(&sets.online, max_cpu, "topology", "online CPUs")?;
    let present = cpu_set(&sets.present, max_cpu, "topology", "present CPUs")?;
    let delegated = cpu_set(&sets.cpus, max_cpu, "cgroup", "effective CPUs")?;
    for_ranges(
        &sets.mems,
        u32::MAX,
        "cgroup",
        "effective memory nodes",
        |_| {},
    )?;
    if !online.is_subset(&present) || !delegated.is_subset(&online) {
        return Err(topology(
            "inconsistent present, online and delegated CPU sets",
        ));
    }

    let mut reports = Vec::with_capacity(online.len());
    let mut reported_offline = BTreeSet::new();
    for &cpu in &online {
        let path = format!("cpu{}/topology", cpu.0);
        let dir = open_beneath(sysfs, path.as_str(), DIR)
            .map_err(|err| topology(format_args!("open {path}: {err}")))?;
        let package = optional_level(&dir, "physical_package_id")?;
        let die = optional_level(&dir, "die_id")?;
        let core = read_at(&dir, "core_id", "topology")?
            .trim()
            .parse::<u32>()
            .map_err(|err| topology(format_args!("invalid {path}/core_id: {err}")))?;
        let list = read_at(&dir, "thread_siblings_list", "topology")?;
        let mut siblings = Vec::new();
        for_ranges(
            &list,
            max_cpu,
            "topology",
            "thread_siblings_list",
            |range| {
                siblings.extend(range.map(CpuId));
            },
        )?;
        reported_offline.extend(siblings.iter().copied().filter(|cpu| !online.contains(cpu)));
        let group = CoreId::new(package, die, core, siblings).map_err(topology)?;
        reports.push((cpu, group));
    }

    // Some kernels remove an offline CPU from all exported sibling masks. If any
    // present CPU is unaccounted for, these masks cannot prove a core is complete.
    let none = BTreeSet::new();
    let eligible = if present
        .difference(&online)
        .all(|cpu| reported_offline.contains(cpu))
    {
        &delegated
    } else {
        &none
    };
    Topology::new(reports, &online, eligible).map_err(topology)
}

fn writable(dir: &File, name: &str) -> Result<File, Diagnostic> {
    open_beneath(dir, name, OFlags::WRONLY)
        .map_err(|err| cgroup(format_args!("open {name} for writing: {err}")))
}

fn write_control(dir: &File, name: &str, value: &str) -> Result<(), Diagnostic> {
    let count = writable(dir, name)?
        .write(value.as_bytes())
        .map_err(|err| cgroup(format_args!("write {name}: {err}")))?;
    if count != value.len() {
        return Err(cgroup(format_args!("short write to {name}")));
    }
    Ok(())
}

fn expect_control(dir: &File, name: &str, value: &str) -> Result<(), Diagnostic> {
    if read_at(dir, name, "cgroup")?.trim() != value {
        return Err(cgroup(format_args!(
            "leaf {name} did not read back the requested value"
        )));
    }
    Ok(())
}

fn expect_empty_leaf(leaf: &File) -> Result<(), Diagnostic> {
    if !read_at(leaf, "cgroup.events", "cgroup")?
        .lines()
        .any(|line| line == "populated 0")
    {
        return Err(cgroup("leaf is populated"));
    }
    Ok(())
}

fn leaf_stat(leaf: &File) -> Result<Stat, Diagnostic> {
    fs::fstat(leaf).map_err(|err| cgroup(format_args!("inspect leaf: {err}")))
}

fn pin_leaf(root: &File, name: &Path) -> Result<(File, Stat), Diagnostic> {
    let file = open_beneath(root, name, DIR)
        .map_err(|err| cgroup(format_args!("pin leaf {}: {err}", name.display())))?;
    let stat = leaf_stat(&file)?;
    Ok((file, stat))
}

fn verify_leaf(leaf: &File, stat: &Stat) -> Result<(), Diagnostic> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory
        || stat.st_uid != rustix::process::geteuid().as_raw()
        || stat.st_mode & 0o077 != 0
        || stat.st_nlink != 2
        || read_at(leaf, "cgroup.type", "cgroup")?.trim() != "domain"
    {
        return Err(cgroup("cgroup is not a private, owned domain leaf"));
    }
    Ok(())
}

fn configure_leaf(leaf: &File, stat: &Stat, limits: &Limits) -> Result<(), Diagnostic> {
    verify_leaf(leaf, stat)?;
    expect_empty_leaf(leaf)?;
    writable(leaf, "cgroup.procs")?;
    for (name, value) in limits.controls() {
        write_control(leaf, name, value)?;
    }
    limits.verify(leaf)?;
    expect_empty_leaf(leaf)
}

fn check_leaf(root: &File, limits: &Limits) -> Result<(), Diagnostic> {
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce)
        .map_err(|err| cgroup(format_args!("name the probe leaf: {err}")))?;
    let name = format!(".swactor-probe-{:032x}", u128::from_ne_bytes(nonce));
    fs::mkdirat(root, name.as_str(), Mode::RWXU)
        .map_err(|err| cgroup(format_args!("create probe leaf in delegated root: {err}")))?;
    let (leaf, pinned) = pin_leaf(root, Path::new(&name))?;
    let result = (|| {
        configure_leaf(&leaf, &pinned, limits)?;
        write_control(&leaf, "cgroup.kill", "1")?;
        expect_empty_leaf(&leaf)
    })();
    let cleanup = (|| {
        let named = fs::statat(root, name.as_str(), AtFlags::SYMLINK_NOFOLLOW).map_err(|err| {
            cgroup(format_args!(
                "check probe leaf {name} before removal: {err}"
            ))
        })?;
        if !same_inode(&pinned, &named) {
            return Err(cgroup(format_args!(
                "probe leaf {name} was replaced; refusing to remove it"
            )));
        }
        fs::unlinkat(root, name.as_str(), AtFlags::REMOVEDIR)
            .map_err(|err| cgroup(format_args!("remove probe leaf {name}: {err}")))
    })();
    match (result, cleanup) {
        (Err(probe), Err(cleanup)) => {
            Err(cgroup(format_args!("{probe}; cleanup failed: {cleanup}")))
        }
        (Err(err), Ok(())) | (Ok(()), Err(err)) => Err(err),
        (Ok(()), Ok(())) => Ok(()),
    }
}
