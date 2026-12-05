//! Native workspace ownership observations from pinned Linux descriptors.

use std::ffi::CStr;
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt as _;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

use rustix::fs::{
    self, AtFlags, Dev, FileType, Mode, OFlags, ResolveFlags, StatVfsMountFlags, Statx,
    StatxAttributes, StatxFlags,
};
use rustix::io::Errno;
use rustix::ioctl::{self, Getter, Opcode, opcode};

use crate::model::{Bytes, InstanceId};
use crate::protocol::workspace::{
    Failure, FailureCode, FileId, Inventory, JournalState, LoopId, MountId, Mutation, Observation,
    PoolId,
};

mod audit;
mod prepare;
mod remove;

pub(super) use audit::AuditName;
pub(super) use prepare::{Checkpoint, FormatContext};
use prepare::{LOOP_AUTOCLEAR, image_uuid, verify_data, verify_funded};
pub(super) use remove::RemoveCheckpoint;

// Unique until reboot, unlike ordinary STATX_MNT_ID, which can be reused on unmount.
const UNIQUE_MOUNT: StatxFlags = StatxFlags::from_bits_retain(libc::STATX_MNT_ID_UNIQUE);
const EXT4_SUPER_MAGIC: u32 = 0xef53;
const EXT4_ROOT_INODE: u64 = 2;
const NSFS_MAGIC: u32 = 0x6e736673;
const LOOP_MAJOR: u32 = 7;
const LOOP_GET_STATUS64: Opcode = 0x4c05;
const FS_IOC_GETFSUUID: Opcode = opcode::read::<FsUuid>(0x15, 0);
const BLKGETSIZE64: Opcode = opcode::read::<usize>(0x12, 114);
const SYSFS_MAGIC: u32 = 0x6265_6572;
const SYSFS_RESOLVE: ResolveFlags = ResolveFlags::NO_XDEV
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::BENEATH);

#[repr(C)]
struct FsUuid {
    len: u8,
    uuid: [u8; 16],
}

#[repr(C)]
struct LoopStatus {
    device: u64,
    inode: u64,
    rdevice: u64,
    offset: u64,
    size_limit: u64,
    number: u32,
    encryption_type: u32,
    encryption_key_size: u32,
    flags: u32,
    file_name: [u8; 64],
    crypt_name: [u8; 64],
    encryption_key: [u8; 32],
    init: [u64; 2],
}

#[derive(PartialEq, Eq)]
pub(super) struct Record {
    pub state: JournalState,
    pub prepare: Option<Mutation>,
    pub remove: Option<Mutation>,
    pub outstanding_prepare: bool,
    pub outstanding_remove: bool,
    pub file: Option<Backing>,
    pub filesystem_uuid: Option<[u8; 16]>,
    pub mount: Option<MountId>,
    pub mountpoint: Option<Backing>,
    pub loop_device: Option<LoopId>,
    pub prepare_step: Option<u8>,
    pub remove_step: Option<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Backing {
    pub inode: u64,
    pub birth_seconds: i64,
    pub birth_nanos: u32,
}

/// Each component is reached relative to a checked parent, including ancestors.
pub(super) fn open_directory(path: &Path, private: bool) -> io::Result<File> {
    let mut components = path.components().peekable();
    if components.next() != Some(Component::RootDir) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut directory = fs::open(c"/", flags, Mode::empty())?;
    loop {
        let stat = fs::fstat(&directory)?;
        let forbidden = if private && components.peek().is_none() {
            0o077
        } else {
            0o022
        };
        if FileType::from_raw_mode(stat.st_mode) != FileType::Directory
            || stat.st_uid != 0
            || stat.st_mode & forbidden != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "workspace path is not a trusted root-owned directory",
            ));
        }
        // O_PATH does not trigger an automount. Do not traverse one either.
        checked_statx(&directory, StatxFlags::empty())?;
        let Some(component) = components.next() else {
            return Ok(fs::openat(
                &directory,
                c".",
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )?
            .into());
        };
        let Component::Normal(name) = component else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        directory = fs::openat(&directory, name, flags, Mode::empty())?;
    }
}

#[derive(PartialEq, Eq)]
struct DirectoryId {
    device: Dev,
    inode: u64,
    mount: u64,
}

impl DirectoryId {
    fn read(file: &File) -> io::Result<Self> {
        let stat = fs::fstat(file)?;
        Ok(Self {
            device: stat.st_dev,
            inode: stat.st_ino,
            mount: unique_mount(file)?,
        })
    }
}

struct Directory {
    path: PathBuf,
    file: File,
    id: DirectoryId,
    private: bool,
}

impl Directory {
    fn open(path: &Path, private: bool) -> io::Result<Self> {
        let file = open_directory(path, private)?;
        let id = DirectoryId::read(&file)?;
        Ok(Self {
            path: path.to_owned(),
            file,
            id,
            private,
        })
    }

    fn verify_path(&self) -> Result<(), FailureCode> {
        let current = open_directory(&self.path, self.private).map_err(|error| {
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory | io::ErrorKind::InvalidData
            ) || error.raw_os_error() == Some(libc::ELOOP)
            {
                FailureCode::OwnershipMismatch
            } else {
                FailureCode::Unavailable
            }
        })?;
        let id = DirectoryId::read(&current).map_err(unavailable)?;
        ownership(id == self.id)
    }
}

pub(super) struct Native {
    pool: Directory,
    mounts: Directory,
    pool_uuid: [u8; 16],
    proc: File,
    namespace: File,
    namespace_inode: u64,
    loop_selection: Mutex<()>,
}

impl Native {
    pub(super) fn open(pool: &Path, mounts: &Path) -> io::Result<Self> {
        let pool = Directory::open(pool, true)?;
        let pool_uuid = ext4_uuid(&pool.file)?;
        let mounts = Directory::open(mounts, false)?;
        let proc = open_directory(Path::new("/proc"), false)?;
        if fs::fstatfs(&proc)?.f_type != fs::PROC_SUPER_MAGIC {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let namespace = current_namespace(&proc)?;
        let namespace_inode = fs::fstat(&namespace)?.st_ino;
        if pool.id.inode == 0 || namespace_inode == 0 {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(Self {
            pool,
            mounts,
            pool_uuid,
            proc,
            namespace,
            namespace_inode,
            loop_selection: Mutex::new(()),
        })
    }

    pub(super) fn pool_id(&self) -> PoolId {
        PoolId {
            filesystem_uuid: self.pool_uuid,
            directory_inode: self.pool.id.inode,
        }
    }

    pub(super) fn inspect(
        &self,
        instance: InstanceId,
        record: Option<&Record>,
    ) -> Result<Inventory, Box<Failure>> {
        self.inspect_inner(instance, record, None)
    }

    pub(super) fn verify_prepared(
        &self,
        instance: InstanceId,
        record: &Record,
        size: Bytes,
        member_uid: u32,
    ) -> Result<Inventory, Box<Failure>> {
        let sealed = record.state == JournalState::Prepared && record.prepare_step == Some(11);
        let inventory =
            self.inspect_inner(instance, Some(record), sealed.then_some((size, member_uid)))?;
        if sealed {
            Ok(inventory)
        } else {
            Err(Box::new(Failure {
                code: FailureCode::RecoveryPending,
                inventory,
            }))
        }
    }

    fn inspect_inner(
        &self,
        instance: InstanceId,
        record: Option<&Record>,
        handoff: Option<(Bytes, u32)>,
    ) -> Result<Inventory, Box<Failure>> {
        let mut inventory = Inventory {
            journal: observation(record.map(|record| record.state)),
            outstanding_prepare: observation(
                record
                    .filter(|r| r.outstanding_prepare)
                    .and_then(|r| r.prepare),
            ),
            outstanding_remove: observation(
                record
                    .filter(|r| r.outstanding_remove)
                    .and_then(|r| r.remove),
            ),
            ..Inventory::default()
        };
        let names = Names::new(instance);
        if let Some(record) = record.filter(|r| r.state == JournalState::Removed) {
            self.verify_removed(&names, record)
                .map_err(|code| Box::new(Failure { code, inventory }))?;
            inventory.file = Observation::Absent;
            inventory.filesystem_uuid = Observation::Absent;
            inventory.mount = Observation::Absent;
            inventory.loop_device = Observation::Absent;
            inventory.loop_backing = Observation::Absent;
            inventory.open_image_references = Observation::Absent;
            return Ok(inventory);
        }
        // A journal row can outlive visible paths while cleanup/recovery is unsettled.
        let empty_paths = record.is_none();
        let file = match self.inspect_file(names.image(), record.and_then(|r| r.file.as_ref())) {
            Ok(Some(verified)) => {
                inventory.file = Observation::Present(verified.1);
                Some(verified)
            }
            Ok(None) => {
                inventory.file = missing(empty_paths);
                None
            }
            Err(code) => {
                inventory.file = Observation::Error;
                return Err(Box::new(Failure { code, inventory }));
            }
        };

        let mut failure = None;
        if let (Some((image, _)), Some(expected)) = (&file, record.and_then(|r| r.filesystem_uuid))
        {
            match image_uuid(image) {
                Ok(Some(uuid)) if uuid == expected => {
                    inventory.filesystem_uuid = Observation::Present(uuid);
                }
                Ok(None) if record.and_then(|r| r.prepare_step) == Some(4) => (),
                Ok(None | Some(_)) => {
                    inventory.filesystem_uuid = Observation::Error;
                    failure = Some(FailureCode::OwnershipMismatch);
                }
                Err(code) => {
                    inventory.filesystem_uuid = Observation::Error;
                    failure = Some(code);
                }
            }
        }

        let mounted = match self.inspect_mount(names.mount(), record) {
            Ok(Some((mount, mounted))) => Some((mount, mounted)),
            Ok(None) => {
                inventory.mount = missing(empty_paths);
                None
            }
            Err(code) => {
                if code != FailureCode::RecoveryPending {
                    inventory.mount = Observation::Error;
                }
                failure.get_or_insert(code);
                None
            }
        };
        if let (Some(loop_id), Some((image, file_id))) = (record.and_then(|r| r.loop_device), &file)
        {
            let loop_status = fs::fstat(image).map_err(unavailable).and_then(|stat| {
                let size =
                    u64::try_from(stat.st_size).map_err(|_| FailureCode::OwnershipMismatch)?;
                self.inspect_loop(loop_id, *file_id, size, mounted.is_some())
            });
            match loop_status {
                Ok(true) => {
                    inventory.loop_device = Observation::Present(loop_id);
                    inventory.loop_backing = Observation::Present(*file_id);
                    if let Some((mount, _)) = &mounted {
                        if matches!(inventory.filesystem_uuid, Observation::Present(_)) {
                            inventory.mount = Observation::Present(*mount);
                        } else {
                            inventory.mount = Observation::Error;
                            failure.get_or_insert(FailureCode::RecoveryPending);
                        }
                    }
                }
                Ok(false) if mounted.is_some() => {
                    inventory.mount = Observation::Error;
                    failure.get_or_insert(FailureCode::RecoveryPending);
                }
                Ok(false) => (),
                Err(code) => {
                    inventory.loop_device = Observation::Error;
                    inventory.loop_backing = Observation::Error;
                    if mounted.is_some() {
                        inventory.mount = Observation::Error;
                    }
                    failure.get_or_insert(code);
                }
            }
        } else if mounted.is_some() {
            inventory.mount = Observation::Error;
            failure.get_or_insert(FailureCode::RecoveryPending);
        }
        if let Some(code) = failure {
            return Err(Box::new(Failure { code, inventory }));
        }

        if let Some((size, member_uid)) = handoff {
            let (Some((mount_id, mounted)), Some((image, _)), Observation::Present(device)) =
                (mounted, file, inventory.loop_device)
            else {
                return Err(Box::new(Failure {
                    code: FailureCode::RecoveryPending,
                    inventory,
                }));
            };
            if inventory.mount != Observation::Present(mount_id)
                || !matches!(inventory.filesystem_uuid, Observation::Present(_))
            {
                return Err(Box::new(Failure {
                    code: FailureCode::RecoveryPending,
                    inventory,
                }));
            }
            // The verified mount pins the same loop whose backing was checked above.
            verify_discard_disabled(device)
                .and_then(|()| verify_funded(&image, size))
                .and_then(|()| verify_data(&mounted, mount_id, member_uid))
                .map_err(|code| Box::new(Failure { code, inventory }))?;
        }
        Ok(inventory)
    }

    fn verify_pool(&self) -> Result<(), FailureCode> {
        self.pool.verify_path()?;
        ownership(ext4_uuid(&self.pool.file).map_err(unavailable)? == self.pool_uuid)
    }

    fn file_identity(&self, image: &File, links: u32) -> Result<Backing, FailureCode> {
        let stat = fs::fstat(image).map_err(unavailable)?;
        let birth = checked_statx(image, UNIQUE_MOUNT | StatxFlags::BTIME | StatxFlags::NLINK)
            .map_err(unavailable)?;
        ownership(
            FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
                && stat.st_uid == 0
                && stat.st_mode & 0o077 == 0
                && stat.st_dev == self.pool.id.device
                && birth.stx_nlink == links
                && stat.st_ino != 0
                && birth.stx_mnt_id == self.pool.id.mount,
        )?;
        Ok(Backing {
            inode: stat.st_ino,
            birth_seconds: birth.stx_btime.tv_sec,
            birth_nanos: birth.stx_btime.tv_nsec,
        })
    }

    fn image_path(
        &self,
        name: &CStr,
        expected: Option<&Backing>,
    ) -> Result<Option<(File, FileId)>, FailureCode> {
        self.verify_pool()?;
        let Some(path) = entry(&self.pool.file, name)? else {
            return Ok(None);
        };
        let backing = self.file_identity(&path, 1)?;
        ownership(Some(&backing) == expected)?;
        Ok(Some((
            path,
            FileId {
                filesystem_uuid: self.pool_uuid,
                inode: backing.inode,
            },
        )))
    }

    fn require_image(&self, name: &CStr, expected: &Backing) -> Result<FileId, FailureCode> {
        self.image_path(name, Some(expected))?
            .map(|(_, id)| id)
            .ok_or(FailureCode::OwnershipMismatch)
    }

    fn inspect_file(
        &self,
        name: &CStr,
        expected: Option<&Backing>,
    ) -> Result<Option<(File, FileId)>, FailureCode> {
        self.image_path(name, expected)?
            .map(|(path, id)| {
                self.reopen(&path, OFlags::RDONLY | OFlags::NONBLOCK)
                    .map(|file| (file, id))
            })
            .transpose()
    }

    fn verify_namespace(&self) -> Result<(), FailureCode> {
        let pinned = fs::fstat(&self.namespace).map_err(unavailable)?;
        let current = current_namespace(&self.proc).map_err(unavailable)?;
        let current = fs::fstat(&current).map_err(unavailable)?;
        ownership(current.st_dev == pinned.st_dev && current.st_ino == self.namespace_inode)
    }

    fn check_mountpoint(&self, path: &File) -> Result<(), FailureCode> {
        let stat = fs::fstat(path).map_err(unavailable)?;
        ownership(
            FileType::from_raw_mode(stat.st_mode) == FileType::Directory
                && stat.st_uid == 0
                && stat.st_mode & 0o022 == 0,
        )
    }

    fn mountpoint_identity(&self, path: &File) -> Result<Backing, FailureCode> {
        self.check_mountpoint(path)?;
        let stat = fs::fstat(path).map_err(unavailable)?;
        let birth = checked_statx(path, UNIQUE_MOUNT | StatxFlags::BTIME).map_err(unavailable)?;
        ownership(
            stat.st_dev == self.mounts.id.device
                && stat.st_ino != 0
                && birth.stx_mnt_id == self.mounts.id.mount,
        )?;
        Ok(Backing {
            inode: stat.st_ino,
            birth_seconds: birth.stx_btime.tv_sec,
            birth_nanos: birth.stx_btime.tv_nsec,
        })
    }

    fn mount_id(&self, path: &File) -> Result<MountId, FailureCode> {
        Ok(MountId {
            namespace_inode: self.namespace_inode,
            mount_id: unique_mount(path).map_err(unavailable)?,
        })
    }

    fn inspect_mount(
        &self,
        name: &CStr,
        record: Option<&Record>,
    ) -> Result<Option<(MountId, File)>, FailureCode> {
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        let Some(path) = entry(&self.mounts.file, name)? else {
            return Ok(None);
        };
        self.check_mountpoint(&path)?;
        let observed = self.mount_id(&path)?;
        if observed.mount_id == self.mounts.id.mount {
            ownership(record.and_then(|r| r.mountpoint) == Some(self.mountpoint_identity(&path)?))?;
            return Ok(None);
        }
        let record = record.ok_or(FailureCode::OwnershipMismatch)?;
        match record.mount {
            Some(recorded) => ownership(recorded == observed)?,
            // MountIntent had durable target identity but mount completion may
            // have been lost. The caller must also match the live loop backing.
            None if record.prepare_step == Some(8) && record.mountpoint.is_some() => (),
            None => return Err(FailureCode::OwnershipMismatch),
        }
        let uuid = record.filesystem_uuid.ok_or(FailureCode::RecoveryPending)?;
        let device = record.loop_device.ok_or(FailureCode::RecoveryPending)?;
        let mounted = self.verified_mount(&path, observed, device, uuid)?;
        Ok(Some((observed, mounted)))
    }

    fn verified_mount(
        &self,
        path: &File,
        mount: MountId,
        device: LoopId,
        uuid: [u8; 16],
    ) -> Result<File, FailureCode> {
        self.check_mountpoint(path)?;
        let mounted: File = fs::openat(
            path,
            c".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(unavailable)?
        .into();
        let stat = fs::fstat(&mounted).map_err(unavailable)?;
        ownership(
            self.mount_id(&mounted)? == mount
                && device.major == LOOP_MAJOR
                && stat.st_ino == EXT4_ROOT_INODE
                && stat.st_dev == fs::makedev(device.major, device.minor),
        )?;
        ownership(ext4_uuid(&mounted).map_err(unavailable)? == uuid)?;
        let flags = fs::fstatvfs(&mounted).map_err(unavailable)?.f_flag;
        ownership(
            flags.contains(StatVfsMountFlags::NODEV | StatVfsMountFlags::NOSUID)
                && !flags.contains(StatVfsMountFlags::RDONLY),
        )?;
        // Ext4's proc options report active superblock flags including
        // defaults omitted from mountinfo. The verified live mount pins the
        // corresponding block device, so its kernel options cannot be reused.
        let options = format!("fs/ext4/loop{}/options", device.minor);
        let mut options: File = fs::openat(
            &self.proc,
            options.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(unavailable)?
        .into();
        let mut bytes = [0; 4096];
        let mut used = 0;
        while used < bytes.len() {
            let n = options.read(&mut bytes[used..]).map_err(unavailable)?;
            if n == 0 {
                break;
            }
            used += n;
        }
        ownership(
            used < bytes.len()
                && bytes[..used]
                    .split(|b| *b == b'\n')
                    .any(|line| line == b"nodiscard"),
        )?;
        Ok(mounted)
    }

    fn inspect_loop(
        &self,
        expected: LoopId,
        file: FileId,
        size: u64,
        mounted: bool,
    ) -> Result<bool, FailureCode> {
        if !mounted {
            // Never open an uninitialized node to discover whether it is a
            // loop: opening a stale /dev node can instantiate a device. Use
            // sysfs only to guard the probe, never as backing identity proof.
            let Some(disk) = loop_sysfs(expected)? else {
                return Ok(false);
            };
            match sysfs_open(&disk, c"loop", OFlags::PATH | OFlags::DIRECTORY) {
                Ok(_) => (),
                Err(Errno::NOENT) => return Ok(false),
                Err(_) => return Err(FailureCode::Unavailable),
            }
        }
        match self.open_loop(expected, OFlags::RDONLY)? {
            Some(loop_fd) => self.verify_loop(&loop_fd, expected, file, size),
            None => Err(FailureCode::Unavailable),
        }
    }

    fn open_loop(&self, expected: LoopId, flags: OFlags) -> Result<Option<File>, FailureCode> {
        ownership(expected.major == LOOP_MAJOR)?;
        let device = fs::makedev(expected.major, expected.minor);
        let dev = open_directory(Path::new("/dev"), false).map_err(unavailable)?;
        let mut name = [0; 32];
        let Some(node) = entry(&dev, numbered_name(&mut name, b"loop", expected.minor))? else {
            return Ok(None);
        };
        let node_stat = fs::fstat(&node).map_err(unavailable)?;
        ownership(
            FileType::from_raw_mode(node_stat.st_mode) == FileType::BlockDevice
                && node_stat.st_uid == 0
                && node_stat.st_rdev == device,
        )?;
        // Reopen the pinned and checked block node, not its /dev pathname.
        let loop_fd = self.reopen(&node, OFlags::NONBLOCK | flags)?;
        let opened = fs::fstat(&loop_fd).map_err(unavailable)?;
        ownership(
            FileType::from_raw_mode(opened.st_mode) == FileType::BlockDevice
                && opened.st_rdev == device
                && opened.st_dev == node_stat.st_dev
                && opened.st_ino == node_stat.st_ino,
        )?;
        Ok(Some(loop_fd))
    }

    fn reopen(&self, file: &File, flags: OFlags) -> Result<File, FailureCode> {
        let mut name = [0; 32];
        fs::openat(
            &self.proc,
            numbered_name(&mut name, b"thread-self/fd/", file.as_raw_fd() as u32),
            flags | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(busy_or_unavailable)
    }

    fn verify_loop(
        &self,
        loop_fd: &File,
        expected: LoopId,
        file: FileId,
        size: u64,
    ) -> Result<bool, FailureCode> {
        // SAFETY: the descriptor is the checked loop block device, and the
        // kernel fully initializes this repr(C) loop_info64 on success.
        let status =
            unsafe { ioctl::ioctl(loop_fd, Getter::<LOOP_GET_STATUS64, LoopStatus>::new()) };
        let status = match status {
            Ok(status) => status,
            Err(Errno::NXIO) => return Ok(false),
            Err(_) => return Err(FailureCode::Unavailable),
        };
        // loop_info64 uses the Linux huge_encode_dev representation.
        let major = u64::from(fs::major(self.pool.id.device));
        let minor = u64::from(fs::minor(self.pool.id.device));
        let device = (minor & 0xff) | (major << 8) | ((minor & !0xff) << 12);
        ownership(
            status.device == device
                && status.inode == file.inode
                && status.rdevice == 0
                && status.offset == 0
                && status.size_limit == size
                && status.number == expected.minor
                && status.encryption_type == 0
                && status.encryption_key_size == 0
                && status.flags == LOOP_AUTOCLEAR,
        )?;
        // SAFETY: BLKGETSIZE64 writes a u64 regardless of the size encoded
        // in its historical opcode; loop_fd is a verified block descriptor.
        let actual = unsafe { ioctl::ioctl(loop_fd, Getter::<BLKGETSIZE64, u64>::new()) }
            .map_err(unavailable)?;
        ownership(actual == size)?;
        Ok(true)
    }
}

fn sysfs_open(parent: &File, name: &CStr, flags: OFlags) -> Result<File, Errno> {
    fs::openat2(
        parent,
        name,
        flags | OFlags::CLOEXEC,
        Mode::empty(),
        SYSFS_RESOLVE,
    )
    .map(File::from)
}

fn loop_sysfs(device: LoopId) -> Result<Option<File>, FailureCode> {
    ownership(device.major == LOOP_MAJOR)?;
    let sys = open_directory(Path::new("/sys"), false).map_err(unavailable)?;
    if fs::fstatfs(&sys).map_err(unavailable)?.f_type as u32 != SYSFS_MAGIC {
        return Err(FailureCode::Unavailable);
    }
    // Walk the real kernel directory, not the /sys/dev/block symlink.
    let mut name = [0; 48];
    let name = numbered_name(&mut name, b"devices/virtual/block/loop", device.minor);
    match sysfs_open(&sys, name, OFlags::PATH | OFlags::DIRECTORY) {
        Ok(disk) => Ok(Some(disk)),
        Err(Errno::NOENT) => Ok(None),
        Err(error) => Err(unavailable(error)),
    }
}

fn open_loop_discard(device: LoopId, flags: OFlags) -> Result<File, FailureCode> {
    let disk = loop_sysfs(device)?.ok_or(FailureCode::Unavailable)?;
    let dev = sysfs_open(&disk, c"dev", OFlags::RDONLY).map_err(unavailable)?;
    let mut actual = [0; 32];
    let used = dev.read_at(&mut actual, 0).map_err(unavailable)?;
    let mut expected = [0; 32];
    let mut rest = &mut expected[..];
    writeln!(rest, "{}:{}", device.major, device.minor).map_err(unavailable)?;
    let remaining = rest.len();
    ownership(actual[..used] == expected[..expected.len() - remaining])?;
    sysfs_open(&disk, c"queue/discard_max_bytes", flags).map_err(unavailable)
}

fn require_zero_discard(limit: &File) -> Result<(), FailureCode> {
    let mut bytes = [0; 3];
    let used = limit.read_at(&mut bytes, 0).map_err(unavailable)?;
    if &bytes[..used] == b"0\n" {
        Ok(())
    } else {
        Err(FailureCode::Unavailable)
    }
}

fn verify_discard_disabled(device: LoopId) -> Result<(), FailureCode> {
    require_zero_discard(&open_loop_discard(device, OFlags::RDONLY)?)
}

fn current_namespace(proc: &File) -> io::Result<File> {
    // This is a trusted procfs magic link for the calling thread, not a
    // configurable path or a link under either resource root.
    let namespace = fs::openat(
        proc,
        c"thread-self/ns/mnt",
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    if fs::fstatfs(&namespace)?.f_type as u32 != NSFS_MAGIC {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(namespace.into())
}

fn ext4_uuid(file: &File) -> io::Result<[u8; 16]> {
    if fs::fstatfs(file)?.f_type as u32 != EXT4_SUPER_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "workspace requires ext4",
        ));
    }
    // SAFETY: FS_IOC_GETFSUUID writes a complete Linux struct fsuuid2 on success.
    let result = unsafe { ioctl::ioctl(file, Getter::<FS_IOC_GETFSUUID, FsUuid>::new()) };
    match result {
        Ok(FsUuid { len: 16, uuid }) if uuid != [0; 16] => Ok(uuid),
        // Linux 7.1 added ext4 support. Neither statfs fsid nor path/device text
        // is an acceptable substitute for the full durable UUID.
        Ok(_) | Err(Errno::NOTTY | Errno::OPNOTSUPP | Errno::NOSYS) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "ext4 FS_IOC_GETFSUUID support and a nonzero 16-byte filesystem UUID are required",
        )),
        Err(error) => Err(error.into()),
    }
}

fn checked_statx(fd: impl std::os::fd::AsFd, flags: StatxFlags) -> io::Result<Statx> {
    let stat = fs::statx(fd, c"", AtFlags::EMPTY_PATH | AtFlags::NO_AUTOMOUNT, flags)?;
    if stat.stx_mask & flags.bits() != flags.bits()
        || stat.stx_attributes.contains(StatxAttributes::AUTOMOUNT)
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(stat)
}

fn unique_mount(file: &File) -> io::Result<u64> {
    let id = checked_statx(file, UNIQUE_MOUNT)?.stx_mnt_id;
    if id == 0 {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(id)
}

fn entry(parent: &File, name: &CStr) -> Result<Option<File>, FailureCode> {
    // Open even a symlink or special file as metadata only. The caller must
    // verify type on that exact descriptor before treating it as a resource.
    match fs::openat(
        parent,
        name,
        OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => Ok(Some(fd.into())),
        Err(Errno::NOENT) => Ok(None),
        Err(_) => Err(FailureCode::Unavailable),
    }
}

struct Names {
    image: [u8; 37],
    mount: [u8; 33],
}

impl Names {
    fn new(instance: InstanceId) -> Self {
        let mut image = [0; 37];
        for (pair, byte) in image[..32].chunks_exact_mut(2).zip(instance.0) {
            pair.copy_from_slice(&hex_byte(byte));
        }
        image[32..36].copy_from_slice(b".img");
        let mut mount = [0; 33];
        mount[..32].copy_from_slice(&image[..32]);
        Self { image, mount }
    }

    fn image(&self) -> &CStr {
        CStr::from_bytes_with_nul(&self.image).expect("fixed image name")
    }

    fn mount(&self) -> &CStr {
        CStr::from_bytes_with_nul(&self.mount).expect("fixed mount name")
    }
}

fn hex_byte(byte: u8) -> [u8; 2] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 0xf)]]
}

fn numbered_name<'a>(buffer: &'a mut [u8], prefix: &[u8], value: u32) -> &'a CStr {
    buffer[..prefix.len()].copy_from_slice(prefix);
    write!(&mut &mut buffer[prefix.len()..], "{value}").expect("fixed decimal name buffer");
    CStr::from_bytes_until_nul(buffer).expect("fixed decimal name")
}

fn observation<T>(value: Option<T>) -> Observation<T> {
    value.map_or(Observation::Absent, Observation::Present)
}

fn missing<T>(empty_paths: bool) -> Observation<T> {
    if empty_paths {
        Observation::Absent
    } else {
        Observation::Unknown
    }
}

fn ownership(matches: bool) -> Result<(), FailureCode> {
    if matches {
        Ok(())
    } else {
        Err(FailureCode::OwnershipMismatch)
    }
}

fn busy_or_unavailable(error: Errno) -> FailureCode {
    if matches!(error, Errno::BUSY | Errno::AGAIN) {
        FailureCode::Busy
    } else {
        FailureCode::Unavailable
    }
}

fn unavailable(_: impl Into<io::Error>) -> FailureCode {
    FailureCode::Unavailable
}
