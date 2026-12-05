//! Native Prepare mutations. Each durable intent is supplied by the journal owner.

use std::io::Write as _;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::os::unix::process::CommandExt as _;
use std::process::Command;
use std::time::Duration;

use rustix::fs::{FallocateFlags, FlockOperation, Mode};
use rustix::process::{Gid, Uid};
use swactor_engine::EngineHandle;

use super::{
    Backing, CStr, DirectoryId, Errno, FailureCode, File, FileType, LOOP_MAJOR, LoopId, LoopStatus,
    MountId, Native, OFlags, Path, entry, fs, io, ioctl, numbered_name, open_directory,
    open_loop_discard, ownership, require_zero_discard, unavailable, unique_mount,
};
use crate::model::{Bytes, InstanceId};

const POOL_OVERHEAD: u64 = 1024 * 1024;
const FORMAT_BUDGET: Duration = Duration::from_secs(30);
const LOOP_CTL_GET_FREE: libc::c_ulong = 0x4c82;
const LOOP_CONFIGURE: libc::c_ulong = 0x4c0a;
pub(super) const LOOP_AUTOCLEAR: u32 = 4;

// Linux <linux/loop.h>. There is no non-atomic attach fallback.
#[repr(C)]
struct LoopConfig {
    fd: u32,
    block_size: u32,
    info: LoopStatus,
    reserved: [u64; 8],
}

/// A checkpoint completes only when the caller has committed it durably.
pub(in crate::linux::workspace) enum Checkpoint {
    File(Backing),
    Linked,
    Funded,
    FormatIntent([u8; 16]),
    Formatted,
    LoopIntent(LoopId),
    Attached,
    MountIntent,
    Mountpoint(Backing),
    Mounted(MountId),
    HandoffIntent,
}

pub(in crate::linux::workspace) struct FormatContext<'a> {
    pub clock: &'a EngineHandle,
    pub creator_guard: &'a File,
}

impl Native {
    pub(in crate::linux::workspace) fn prepare(
        &self,
        instance: InstanceId,
        size: Bytes,
        floor: Bytes,
        member_uid: u32,
        format: FormatContext<'_>,
        mut checkpoint: impl FnMut(Checkpoint) -> Result<(), FailureCode>,
    ) -> Result<(), FailureCode> {
        let names = super::Names::new(instance);
        let image_name = names.image();
        let mount_name = names.mount();
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        ownership(entry(&self.mounts.file, mount_name)?.is_none())?;
        let funding = self.lock_pool(FlockOperation::LockExclusive)?;
        ownership(entry(&funding, image_name)?.is_none())?;
        check_available(&funding, floor.get() as u64, size.get() as u64)?;

        let image: File = fs::openat(
            &funding,
            c".",
            OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(allocation_error)?
        .into();
        fs::fchmod(&image, Mode::RUSR | Mode::WUSR).map_err(allocation_error)?;
        let backing = self.file_identity(&image, 0)?;
        checkpoint(Checkpoint::File(backing))?;
        self.verify_pool()?;
        fs::linkat(&image, c"", &funding, image_name, fs::AtFlags::EMPTY_PATH).map_err(
            |error| {
                if error == Errno::EXIST {
                    FailureCode::OwnershipMismatch
                } else {
                    allocation_error(error)
                }
            },
        )?;
        image.sync_all().map_err(allocation_error)?;
        funding.sync_all().map_err(allocation_error)?;
        checkpoint(Checkpoint::Linked)?;

        self.require_image(image_name, &backing)?;
        // The Linux primitive underlying posix_fallocate, without libc's
        // emulated write fallback on unsupported filesystems.
        fs::fallocate(&image, FallocateFlags::empty(), 0, size.get() as u64)
            .map_err(allocation_error)?;
        image.sync_all().map_err(allocation_error)?;
        verify_funded(&image, size)?;
        check_available(&funding, floor.get() as u64, 0)?;
        checkpoint(Checkpoint::Funded)?;
        drop(funding);

        let mut uuid = [0; 16];
        getrandom::fill(&mut uuid).map_err(|_| FailureCode::Unavailable)?;
        uuid[6] = (uuid[6] & 0x0f) | 0x40;
        uuid[8] = (uuid[8] & 0x3f) | 0x80;
        checkpoint(Checkpoint::FormatIntent(uuid))?;
        self.require_image(image_name, &backing)?;
        format_image(&image, uuid, format)?;
        image.sync_all().map_err(unavailable)?;
        self.require_image(image_name, &backing)?;
        verify_funded(&image, size)?;
        ownership(image_uuid(&image)? == Some(uuid))?;
        checkpoint(Checkpoint::Formatted)?;

        // GET_FREE does not reserve a minor. Serialize selection through
        // configuration locally; the kernel still rejects outside races.
        let selection = self
            .loop_selection
            .lock()
            .map_err(|_| FailureCode::Unavailable)?;
        let (device, loop_fd) = self.free_loop()?;
        checkpoint(Checkpoint::LoopIntent(device))?;
        let file_id = self.require_image(image_name, &backing)?;
        let config = LoopConfig {
            fd: image.as_raw_fd() as u32,
            block_size: 4096,
            info: LoopStatus {
                flags: LOOP_AUTOCLEAR,
                device: 0,
                inode: 0,
                rdevice: 0,
                offset: 0,
                size_limit: size.get() as u64,
                number: 0,
                encryption_type: 0,
                encryption_key_size: 0,
                file_name: [0; 64],
                crypt_name: [0; 64],
                encryption_key: [0; 32],
                init: [0; 2],
            },
            reserved: [0; 8],
        };
        // SAFETY: both file descriptors stay owned, and the C structure is
        // the exact LOOP_CONFIGURE input, with all unused fields zeroed.
        if unsafe { libc::ioctl(loop_fd.as_raw_fd(), LOOP_CONFIGURE as _, &raw const config) } < 0 {
            return Err(match io::Error::last_os_error().raw_os_error() {
                Some(libc::EBUSY | libc::EAGAIN) => FailureCode::Busy,
                _ => FailureCode::Unavailable,
            });
        }
        drop(selection);
        ownership(self.verify_loop(&loop_fd, device, file_id, size.get() as u64)?)?;
        checkpoint(Checkpoint::Attached)?;

        // Ext4 nodiscard stops automatic discard, not explicit trim. Disable
        // the block queue on this verified, still-pinned loop before mounting.
        let mut discard = open_loop_discard(device, OFlags::RDWR)?;
        if discard.write(b"0\n").map_err(unavailable)? != 2 {
            return Err(FailureCode::Unavailable);
        }
        require_zero_discard(&discard)?;

        checkpoint(Checkpoint::MountIntent)?;
        self.require_image(image_name, &backing)?;
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        fs::mkdirat(&self.mounts.file, mount_name, Mode::from_raw_mode(0o755)).map_err(
            |error| {
                if error == Errno::EXIST {
                    FailureCode::OwnershipMismatch
                } else {
                    FailureCode::Unavailable
                }
            },
        )?;
        let target = required_entry(&self.mounts.file, mount_name)?;
        let mountpoint = self.mountpoint_identity(&target)?;
        self.mounts.file.sync_all().map_err(unavailable)?;
        checkpoint(Checkpoint::Mountpoint(mountpoint))?;
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        let current = required_entry(&self.mounts.file, mount_name)?;
        ownership(self.mountpoint_identity(&current)? == mountpoint)?;
        drop(current);
        mount_loop(&loop_fd, &target)?;
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        let path = required_entry(&self.mounts.file, mount_name)?;
        let mount = self.mount_id(&path)?;
        ownership(mount.mount_id != self.mounts.id.mount)?;
        let mounted = self.verified_mount(&path, mount, device, uuid)?;
        checkpoint(Checkpoint::Mounted(mount))?;
        require_zero_discard(&discard)?;
        drop(discard);

        checkpoint(Checkpoint::HandoffIntent)?;
        create_data(&mounted, mount, member_uid)?;
        fs::syncfs(&mounted).map_err(unavailable)?;
        image.sync_all().map_err(unavailable)?;
        self.require_image(image_name, &backing)?;
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        let path = required_entry(&self.mounts.file, mount_name)?;
        let mounted = self.verified_mount(&path, mount, device, uuid)?;
        verify_data(&mounted, mount, member_uid)?;
        // The mount is now responsible for keeping the exact loop alive.
        // Before mounting, closing our FD lets AUTOCLEAR drop our own mapping.
        Ok(())
    }

    pub(in crate::linux::workspace) fn probe(
        &self,
        mount_namespace: u64,
        floor: Bytes,
    ) -> Result<Bytes, FailureCode> {
        self.verify_namespace()?;
        ownership(self.namespace_inode == mount_namespace)?;
        self.mounts.verify_path()?;
        let status = std::fs::read_to_string("/proc/thread-self/status").map_err(unavailable)?;
        let caps = status
            .lines()
            .find_map(|s| s.strip_prefix("CapEff:\t"))
            .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
            .ok_or(FailureCode::Unavailable)?;
        const REQUIRED: u64 = (1 << 21) | (1 << 2); // SYS_ADMIN, DAC_READ_SEARCH
        if caps & REQUIRED != REQUIRED {
            return Err(FailureCode::Unavailable);
        }
        let formatter = std::fs::metadata("/usr/sbin/mke2fs").map_err(unavailable)?;
        use std::os::unix::fs::MetadataExt as _;
        if !formatter.is_file() || formatter.uid() != 0 || formatter.mode() & 0o111 == 0 {
            return Err(FailureCode::Unavailable);
        }
        {
            let _selection = self
                .loop_selection
                .try_lock()
                .map_err(|_| FailureCode::Busy)?;
            let (device, _loop_fd) = self.free_loop()?;
            let _discard = open_loop_discard(device, OFlags::RDWR)?;
        }
        let funding = self.lock_pool(FlockOperation::NonBlockingLockExclusive)?;
        let stats = fs::fstatvfs(&funding).map_err(unavailable)?;
        let capacity = i128::from(stats.f_blocks)
            .checked_mul(i128::from(stats.f_frsize))
            .ok_or(FailureCode::Unavailable)?;
        let ceiling = Bytes::new(capacity).map_err(|_| FailureCode::Unavailable)?;
        if ceiling == Bytes::ZERO {
            return Err(FailureCode::Unavailable);
        }
        // An unnamed bounded extent exercises the actual backing filesystem
        // without creating a workspace or a journal row. Never spend the floor.
        const PROBE_BYTES: u64 = 4096;
        check_available(&funding, floor.get() as u64, PROBE_BYTES)?;
        let image: File = fs::openat(
            &funding,
            c".",
            OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(allocation_error)?
        .into();
        fs::fallocate(&image, FallocateFlags::empty(), 0, PROBE_BYTES).map_err(allocation_error)?;
        verify_funded(&image, Bytes::new(i128::from(PROBE_BYTES)).unwrap())?;
        check_available(&funding, floor.get() as u64, 0)?;
        self.verify_pool()?;
        self.mounts.verify_path()?;
        Ok(ceiling)
    }

    fn lock_pool(&self, operation: FlockOperation) -> Result<File, FailureCode> {
        self.verify_pool()?;
        // A fresh open file description, not dup/try_clone: flock locks are
        // associated with an OFD. All clients opening this pool share the lock.
        let lock: File = fs::openat(
            &self.pool.file,
            c".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(unavailable)?
        .into();
        while let Err(error) = fs::flock(&lock, operation) {
            if error == Errno::WOULDBLOCK {
                return Err(FailureCode::Busy);
            }
            if error != Errno::INTR {
                return Err(unavailable(error));
            }
        }
        self.verify_pool()?;
        ownership(DirectoryId::read(&lock).map_err(unavailable)? == self.pool.id)?;
        Ok(lock)
    }

    fn free_loop(&self) -> Result<(LoopId, File), FailureCode> {
        let dev = open_directory(Path::new("/dev"), false).map_err(unavailable)?;
        let node = required_entry(&dev, c"loop-control")?;
        let stat = fs::fstat(&node).map_err(unavailable)?;
        ownership(
            FileType::from_raw_mode(stat.st_mode) == FileType::CharacterDevice
                && stat.st_uid == 0
                && stat.st_rdev == fs::makedev(10, 237),
        )?;
        let control = self.reopen(&node, OFlags::RDWR | OFlags::NONBLOCK)?;
        // SAFETY: this is the verified loop-control character device and the
        // command has no buffer argument. The return value is the free minor.
        let minor = unsafe { libc::ioctl(control.as_raw_fd(), LOOP_CTL_GET_FREE as _) };
        let device = LoopId {
            major: LOOP_MAJOR,
            minor: u32::try_from(minor).map_err(|_| FailureCode::Unavailable)?,
        };
        let fd = self
            .open_loop(device, OFlags::RDWR)?
            .ok_or(FailureCode::Unavailable)?;
        Ok((device, fd))
    }
}

fn check_available(pool: &File, floor: u64, allocation: u64) -> Result<(), FailureCode> {
    let stats = fs::fstatvfs(pool).map_err(unavailable)?;
    let available = stats
        .f_bavail
        .checked_mul(stats.f_frsize)
        .filter(|_| stats.f_frsize != 0)
        .ok_or(FailureCode::Unavailable)?;
    // After allocation measure the actual remaining space, rather than
    // subtracting the now-funded image a second time.
    let needed = if allocation == 0 {
        Some(floor)
    } else {
        floor
            .checked_add(allocation)
            .and_then(|n| n.checked_add(POOL_OVERHEAD))
    };
    if needed.is_some_and(|n| available >= n) {
        Ok(())
    } else {
        Err(FailureCode::InsufficientSpace)
    }
}

fn allocation_error(error: impl Into<io::Error>) -> FailureCode {
    match error.into().raw_os_error() {
        Some(libc::ENOSPC | libc::EDQUOT | libc::EFBIG) => FailureCode::InsufficientSpace,
        _ => FailureCode::Unavailable,
    }
}

fn format_image(
    image: &File,
    uuid: [u8; 16],
    FormatContext {
        clock,
        creator_guard,
    }: FormatContext<'_>,
) -> Result<(), FailureCode> {
    let mut uuid_text = [0; 36];
    let mut i = 0;
    for (n, byte) in uuid.into_iter().enumerate() {
        if matches!(n, 4 | 6 | 8 | 10) {
            uuid_text[i] = b'-';
            i += 1;
        }
        uuid_text[i..i + 2].copy_from_slice(&super::hex_byte(byte));
        i += 2;
    }
    let uuid_text = std::str::from_utf8(&uuid_text).expect("ASCII UUID");
    // The child opens the parent's pinned image descriptor, not its pathname.
    let input = format!("/proc/{}/fd/{}", std::process::id(), image.as_raw_fd());
    let mut command = Command::new("/usr/sbin/mke2fs");
    command.env_clear().env("LC_ALL", "C").args([
        "-q",
        "-F",
        "-t",
        "ext4",
        "-b",
        "4096",
        "-E",
        "nodiscard,lazy_itable_init=0,lazy_journal_init=0,root_owner=0:0",
        "-U",
        uuid_text,
        &input,
    ]);
    #[cfg(test)]
    crate::linux::workspace::crash_fixture::formatter(&mut command);
    let guard = creator_guard.as_raw_fd();
    // SAFETY: only the forked child's dedicated journal-lock descriptor is
    // made inheritable; fcntl is async-signal-safe. The parent owns `guard`
    // throughout this call. PDeathSig requests termination, but alone cannot
    // prove the formatter has exited when a replacement acquires the lock.
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(guard, libc::F_SETFD, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    // The process owner and its readers use the engine's independently
    // progressing owned I/O threads, not another slot of the mutation pool.
    let output = swactor_process::command_output_until(
        &clock.blocking_work_sender(),
        &mut command,
        clock.now().to_instant() + FORMAT_BUDGET,
    )
    .map_err(|error| {
        eprintln!("workspace mke2fs: {error}");
        FailureCode::Unavailable
    })?;
    if output.status.success() {
        Ok(())
    } else {
        let diagnostic = &output.stderr[..output.stderr.len().min(512)];
        eprintln!(
            "workspace mke2fs {}: {:?}",
            output.status,
            String::from_utf8_lossy(diagnostic)
        );
        Err(FailureCode::Unavailable)
    }
}

pub(super) fn image_uuid(image: &File) -> Result<Option<[u8; 16]>, FailureCode> {
    // ext4's primary superblock is at byte 1024; magic at 0x38, UUID at 0x68.
    let mut superblock = [0; 0x78];
    let size = fs::fstat(image).map_err(unavailable)?.st_size;
    if size < 1024 + superblock.len() as i64 {
        return Ok(None);
    }
    image
        .read_exact_at(&mut superblock, 1024)
        .map_err(unavailable)?;
    let uuid: [u8; 16] = superblock[0x68..0x78].try_into().expect("fixed UUID field");
    Ok((superblock[0x38..0x3a] == [0x53, 0xef] && uuid != [0; 16]).then_some(uuid))
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FiemapExtent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved64: [u64; 2],
    flags: u32,
    reserved: [u32; 3],
}

#[repr(C)]
struct FiemapHeader {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    count: u32,
    reserved: u32,
}

#[repr(C)]
struct Fiemap {
    header: FiemapHeader,
    extents: [FiemapExtent; 32],
}

pub(super) fn verify_funded(image: &File, size: Bytes) -> Result<(), FailureCode> {
    ownership(fs::fstat(image).map_err(unavailable)?.st_size == size.get())?;
    let size = size.get() as u64;
    const SYNC: u32 = 1;
    const LAST: u32 = 1;
    const UNWRITTEN: u32 = 0x0800;
    // _IOWR('f', 11, struct fiemap), whose flexible array is not in the size.
    const IOCTL: ioctl::Opcode = ioctl::opcode::read_write::<FiemapHeader>(b'f', 11);
    let mut map = Fiemap {
        header: FiemapHeader {
            start: 0,
            length: 0,
            flags: SYNC,
            mapped: 0,
            count: 32,
            reserved: 0,
        },
        extents: [FiemapExtent::default(); 32],
    };
    let mut covered = 0;
    while covered < size {
        map.header.start = covered;
        map.header.length = size - covered;
        map.header.flags = SYNC;
        map.header.mapped = 0;
        // SAFETY: FIEMAP accepts a fixed header followed by header.count
        // writable extents; the inline array provides exactly that capacity.
        if unsafe { libc::ioctl(image.as_raw_fd(), IOCTL as _, &raw mut map) } < 0 {
            return Err(allocation_error(io::Error::last_os_error()));
        }
        let mapped = map
            .extents
            .get(..map.header.mapped as usize)
            .filter(|extents| !extents.is_empty())
            .ok_or(FailureCode::InsufficientSpace)?;
        for extent in mapped {
            if extent.logical != covered
                || extent.physical == 0
                || extent.length == 0
                || extent.flags & !(LAST | UNWRITTEN) != 0
            {
                return Err(FailureCode::InsufficientSpace);
            }
            covered = covered
                .checked_add(extent.length)
                .ok_or(FailureCode::Unavailable)?;
            if covered >= size {
                return Ok(());
            }
            if extent.flags & LAST != 0 {
                return Err(FailureCode::InsufficientSpace);
            }
        }
    }
    Ok(())
}

fn mount_loop(loop_fd: &File, target: &File) -> Result<(), FailureCode> {
    let mut source_name = [0; 32];
    let mut target_name = [0; 32];
    let source = numbered_name(
        &mut source_name,
        b"/proc/thread-self/fd/",
        loop_fd.as_raw_fd() as u32,
    );
    let target = numbered_name(
        &mut target_name,
        b"/proc/thread-self/fd/",
        target.as_raw_fd() as u32,
    );
    // SAFETY: all pointers are live NUL-terminated strings. Source and target
    // resolve through kernel procfs FD links to our checked, owned objects.
    if unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            c"ext4".as_ptr(),
            libc::MS_NODEV | libc::MS_NOSUID,
            c"nodiscard".as_ptr().cast(),
        )
    } == 0
    {
        Ok(())
    } else {
        Err(FailureCode::Unavailable)
    }
}

fn create_data(mounted: &File, mount: MountId, member_uid: u32) -> Result<(), FailureCode> {
    fs::mkdirat(mounted, c"data", Mode::from_raw_mode(0o700)).map_err(|error| {
        if error == Errno::EXIST {
            FailureCode::OwnershipMismatch
        } else {
            FailureCode::Unavailable
        }
    })?;
    let path = required_entry(mounted, c"data")?;
    let stat = fs::fstat(&path).map_err(unavailable)?;
    ownership(
        FileType::from_raw_mode(stat.st_mode) == FileType::Directory
            && stat.st_uid == 0
            && unique_mount(&path).map_err(unavailable)? == mount.mount_id,
    )?;
    let data = fs::openat(
        &path,
        c".",
        OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(unavailable)?;
    fs::fchown(&data, Some(Uid::from_raw(member_uid)), Some(Gid::ROOT)).map_err(unavailable)?;
    fs::fchmod(&data, Mode::from_raw_mode(0o700)).map_err(unavailable)?;
    data.sync_all().map_err(unavailable)?;
    mounted.sync_all().map_err(unavailable)
}

pub(super) fn verify_data(
    mounted: &File,
    mount: MountId,
    member_uid: u32,
) -> Result<(), FailureCode> {
    let data = required_entry(mounted, c"data")?;
    let stat = fs::fstat(&data).map_err(unavailable)?;
    ownership(
        FileType::from_raw_mode(stat.st_mode) == FileType::Directory
            && stat.st_uid == member_uid
            && stat.st_gid == 0
            && stat.st_mode & 0o7777 == 0o700
            && unique_mount(&data).map_err(unavailable)? == mount.mount_id,
    )
}

fn required_entry(parent: &File, name: &CStr) -> Result<File, FailureCode> {
    entry(parent, name)?.ok_or(FailureCode::OwnershipMismatch)
}
