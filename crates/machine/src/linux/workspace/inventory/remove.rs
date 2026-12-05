//! Teardown only after the journal serializes the instance and excludes its creator.

use std::io::{BufRead as _, BufReader};
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd as _};

use super::{
    Backing, CStr, DirectoryId, Errno, FailureCode, File, FileId, JournalState, Mode, Names,
    Native, OFlags, Path, Record, StatxFlags, busy_or_unavailable, checked_statx, entry, fs,
    image_uuid, io, numbered_name, open_directory, ownership, unavailable,
};
use crate::model::InstanceId;

/// Acknowledging a checkpoint means the journal made it durable. Retries may replay it.
#[repr(u8)]
pub(in crate::linux::workspace) enum RemoveCheckpoint {
    UnmountIntent = 1,
    Unmounted = 2,
    LoopSettled = 3,
    UnlinkIntent = 4,
    Unlinked = 5,
}

impl Native {
    pub(in crate::linux::workspace) fn remove(
        &self,
        instance: InstanceId,
        record: &Record,
        mut checkpoint: impl FnMut(RemoveCheckpoint) -> Result<(), FailureCode>,
    ) -> Result<(), FailureCode> {
        if record.state != JournalState::Tombstoned || record.outstanding_prepare {
            return Err(FailureCode::RecoveryPending);
        }
        let names = Names::new(instance);
        let image = self
            .image_path(names.image(), record.file.as_ref())?
            .map(|(path, id)| {
                let image = self.reopen(&path, OFlags::RDWR | OFlags::NONBLOCK)?;
                let size = fs::fstat(&image).map_err(unavailable)?.st_size;
                let size = u64::try_from(size).map_err(|_| FailureCode::OwnershipMismatch)?;
                if let Some(uuid) = record.filesystem_uuid {
                    // A stopped formatter may have left no superblock. Once
                    // Formatted committed, a missing UUID is also a mismatch.
                    match image_uuid(&image)? {
                        Some(actual) => ownership(actual == uuid)?,
                        None => ownership(record.prepare_step == Some(4))?,
                    }
                }
                Ok((image, id, size))
            })
            .transpose()?;
        let unlink_started = record.remove_step >= Some(RemoveCheckpoint::UnlinkIntent as u8);
        if image.is_none() {
            self.require_image_evicted(record.file)?;
            if !unlink_started && record.prepare_step >= Some(2) {
                // A durably linked image did not disappear as part of this
                // teardown. Do not treat unexplained disappearance as success.
                return Err(FailureCode::RecoveryPending);
            }
        }

        checkpoint(RemoveCheckpoint::UnmountIntent)?;
        self.unmount(
            names.mount(),
            record,
            image.as_ref().map(|(_, id, size)| (*id, *size)),
        )?;
        self.removable_mountpoint(names.mount(), record, unlink_started)?;
        checkpoint(RemoveCheckpoint::Unmounted)?;

        // Normal unmount and the scope above released our mount/loop FDs. A
        // loop retained by anyone still holds a read/write OFD for its backing
        // inode, so an exclusive write lease detects even mappings at another
        // minor. Never send LOOP_CLR_FD, even at the recorded device number.
        let lease = image
            .map(|(image, _, _)| ImageLease::acquire(image))
            .transpose()?;
        checkpoint(RemoveCheckpoint::LoopSettled)?;
        checkpoint(RemoveCheckpoint::UnlinkIntent)?;
        if let Some(lease) = &lease {
            let backing = record.file.ok_or(FailureCode::OwnershipMismatch)?;
            // Exercise the pool's handle lookup while this inode is known to
            // exist, before a later ESTALE can be used to prove eviction.
            let probe = self
                .open_backing_inode(backing)?
                .ok_or(FailureCode::Unavailable)?;
            ownership(self.file_identity(&probe, 1)? == backing)?;
            lease.require_exclusive()?;
        }
        if let Some(target) = self.removable_mountpoint(names.mount(), record, unlink_started)? {
            fs::unlinkat(&self.mounts.file, names.mount(), fs::AtFlags::REMOVEDIR).map_err(
                |error| match error {
                    Errno::NOTEMPTY | Errno::EXIST => FailureCode::OwnershipMismatch,
                    other => busy_or_unavailable(other),
                },
            )?;
            ownership(fs::fstat(&target).map_err(unavailable)?.st_nlink == 0)?;
        }
        if let Some(lease) = lease {
            let backing = record.file.ok_or(FailureCode::OwnershipMismatch)?;
            self.require_image(names.image(), &backing)?;
            lease.require_exclusive()?;
            fs::unlinkat(&self.pool.file, names.image(), fs::AtFlags::empty())
                .map_err(busy_or_unavailable)?;
            ownership(self.file_identity(&lease.image, 0)? == backing)?;
            // F_GETLEASE reports the target type once a break is pending, not
            // just after the kernel's grace period expires. An exclusive
            // result here rules out a not-yet-excluded racing data open.
            lease.require_exclusive()?;
            drop(lease);
        }
        self.verify_removed_paths(&names, record)?;
        self.mounts.file.sync_all().map_err(unavailable)?;
        self.pool.file.sync_all().map_err(unavailable)?;
        checkpoint(RemoveCheckpoint::Unlinked)
    }

    pub(super) fn verify_removed(&self, names: &Names, record: &Record) -> Result<(), FailureCode> {
        if record.remove_step != Some(RemoveCheckpoint::Unlinked as u8) {
            return Err(FailureCode::RecoveryPending);
        }
        self.verify_removed_paths(names, record)
    }

    fn verify_removed_paths(&self, names: &Names, record: &Record) -> Result<(), FailureCode> {
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        self.verify_pool()?;
        ownership(entry(&self.mounts.file, names.mount())?.is_none())?;
        ownership(entry(&self.pool.file, names.image())?.is_none())?;
        self.require_image_evicted(record.file)
    }

    fn removable_mountpoint(
        &self,
        name: &CStr,
        record: &Record,
        unlink_started: bool,
    ) -> Result<Option<File>, FailureCode> {
        self.verify_namespace()?;
        self.mounts.verify_path()?;
        let path = entry(&self.mounts.file, name)?;
        if let Some(path) = &path {
            ownership(record.mountpoint == Some(self.mountpoint_identity(path)?))?;
        } else if record.mountpoint.is_some() && !unlink_started {
            return Err(FailureCode::RecoveryPending);
        }
        Ok(path)
    }

    fn unmount(
        &self,
        name: &CStr,
        record: &Record,
        image: Option<(FileId, u64)>,
    ) -> Result<(), FailureCode> {
        let Some((mount, mounted)) = self.inspect_mount(name, Some(record))? else {
            return Ok(());
        };
        let (file, size) = image.ok_or(FailureCode::RecoveryPending)?;
        let device = record.loop_device.ok_or(FailureCode::RecoveryPending)?;
        ownership(self.inspect_loop(device, file, size, true)?)?;
        self.check_unmount_topology(&mounted)?;

        // Linux's normal unmount takes a pathname and counts open mount FDs
        // as busy. Use the checked, pinned parent and final-component nofollow;
        // our own target descriptors must be gone before entering umount2.
        // The root-owned path and per-instance serialization exclude untrusted
        // replacements between that final identity check and the syscall.
        let proc = open_directory(Path::new("/proc"), false).map_err(unavailable)?;
        ownership(
            DirectoryId::read(&proc).map_err(unavailable)?
                == DirectoryId::read(&self.proc).map_err(unavailable)?,
        )?;
        let current = entry(&self.mounts.file, name)?.ok_or(FailureCode::OwnershipMismatch)?;
        ownership(self.mount_id(&current)? == mount)?;
        drop(current);
        drop(mounted);

        let mut target = [0; 66];
        let prefix = numbered_name(
            &mut target,
            b"/proc/thread-self/fd/",
            self.mounts.file.as_raw_fd() as u32,
        )
        .to_bytes()
        .len();
        target[prefix] = b'/';
        let name = name.to_bytes_with_nul();
        target[prefix + 1..][..name.len()].copy_from_slice(name);
        let target = CStr::from_bytes_until_nul(&target).expect("fixed mount target buffer");
        // SAFETY: target is NUL-terminated and the checked parent FD remains
        // open. Neither force nor lazy detach is permitted.
        if unsafe { libc::umount2(target.as_ptr(), libc::UMOUNT_NOFOLLOW) } != 0 {
            let error = Errno::from_io_error(&io::Error::last_os_error())
                .ok_or(FailureCode::Unavailable)?;
            return Err(busy_or_unavailable(error));
        }
        Ok(())
    }

    fn check_unmount_topology(&self, mounted: &File) -> Result<(), FailureCode> {
        // mountinfo's ordinary IDs are safe for this snapshot: both mounts
        // are pinned. Reject stacked targets or descendants (normal unmount
        // may prune shrinkable child mounts before reporting EBUSY).
        let id = checked_statx(mounted, StatxFlags::MNT_ID)
            .map_err(unavailable)?
            .stx_mnt_id;
        let parent = checked_statx(&self.mounts.file, StatxFlags::MNT_ID)
            .map_err(unavailable)?
            .stx_mnt_id;
        let info = fs::openat(
            &self.proc,
            c"thread-self/mountinfo",
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(unavailable)?;
        let mut info = BufReader::new(File::from(info));
        let mut line = Vec::new();
        let mut found = false;
        while info.read_until(b'\n', &mut line).map_err(unavailable)? != 0 {
            let mut fields = line.splitn(3, |&byte| byte == b' ');
            let mut id_field = || {
                fields
                    .next()
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or(FailureCode::Unavailable)
            };
            let current_id = id_field()?;
            let current_parent = id_field()?;
            if current_parent == id {
                return Err(FailureCode::Busy);
            }
            if current_id == id {
                ownership(current_parent == parent)?;
                found = true;
            }
            line.clear();
        }
        if found {
            Ok(())
        } else {
            Err(FailureCode::RecoveryPending)
        }
    }

    fn require_image_evicted(&self, backing: Option<Backing>) -> Result<(), FailureCode> {
        let Some(backing) = backing else {
            return Ok(());
        };
        let Some(file) = self.open_backing_inode(backing)? else {
            return Ok(());
        };
        let stat = checked_statx(
            &file,
            StatxFlags::BTIME | StatxFlags::NLINK | StatxFlags::INO,
        )
        .map_err(unavailable)?;
        ownership(stat.stx_ino == backing.inode)?;
        if stat.stx_btime.tv_sec != backing.birth_seconds
            || stat.stx_btime.tv_nsec != backing.birth_nanos
        {
            Ok(())
        } else if stat.stx_nlink == 0 {
            Err(FailureCode::Busy)
        } else {
            Err(FailureCode::OwnershipMismatch)
        }
    }

    pub(super) fn open_backing_inode(&self, backing: Backing) -> Result<Option<File>, FailureCode> {
        // A lease cannot observe O_PATH pins. With ext4's native 32-bit inode
        // handle we can check the exact inode even after unlink, including on
        // retry: a still-pinned zero-link inode is cached and still decodes.
        // A reused inode is distinguished by durable birth time, not the
        // handle's inode number. Do not open the raw device or file contents.
        #[repr(C)]
        struct InodeHandle {
            bytes: libc::c_uint,
            kind: libc::c_int,
            inode: u32,
            generation: u32,
        }
        let handle = InodeHandle {
            bytes: 8,
            kind: 1, // FILEID_INO32_GEN (ext4's export ABI)
            inode: u32::try_from(backing.inode).map_err(|_| FailureCode::Unavailable)?,
            generation: 0, // any generation; compare the recorded birth below
        };
        // SAFETY: the kernel receives the full, initialized file_handle and
        // a live FD for the already-verified ext4 pool mount. O_PATH limits
        // this to metadata, even if the inode number now belongs to a device.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_open_by_handle_at,
                self.pool.file.as_raw_fd(),
                &raw const handle,
                libc::O_PATH | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return match io::Error::last_os_error().raw_os_error() {
                Some(libc::ESTALE) => Ok(None),
                _ => Err(FailureCode::Unavailable),
            };
        }
        // SAFETY: successful open_by_handle_at returns a newly owned fd.
        Ok(Some(unsafe { File::from_raw_fd(fd as libc::c_int) }))
    }
}

struct ImageLease {
    // Close the lease before restoring the mask and draining notifications.
    image: File,
    _signal: LeaseSignal,
}

impl ImageLease {
    fn acquire(image: File) -> Result<Self, FailureCode> {
        let signal = LeaseSignal::block()?;
        const F_SETOWN_EX: libc::c_int = 15;
        const F_OWNER_TID: libc::c_int = 0;
        #[repr(C)]
        struct Owner {
            kind: libc::c_int,
            pid: libc::pid_t,
        }
        // SAFETY: gettid is argument-free, and fcntl reads the initialized
        // owner structure, then takes the integer lease type. Direct lease
        // notifications only to this worker's temporarily blocked SIGIO.
        let result = unsafe {
            let owner = Owner {
                kind: F_OWNER_TID,
                pid: libc::gettid(),
            };
            if libc::fcntl(image.as_raw_fd(), F_SETOWN_EX, &raw const owner) < 0 {
                return Err(FailureCode::Unavailable);
            }
            libc::fcntl(image.as_raw_fd(), libc::F_SETLEASE, libc::F_WRLCK)
        };
        if result < 0 {
            return Err(match io::Error::last_os_error().raw_os_error() {
                Some(libc::EAGAIN | libc::EBUSY) => FailureCode::Busy,
                _ => FailureCode::Unavailable,
            });
        }
        Ok(Self {
            image,
            _signal: signal,
        })
    }

    fn require_exclusive(&self) -> Result<(), FailureCode> {
        // SAFETY: F_GETLEASE takes no buffer and the lease fd is live.
        match unsafe { libc::fcntl(self.image.as_raw_fd(), libc::F_GETLEASE) } {
            libc::F_WRLCK => Ok(()),
            libc::F_RDLCK | libc::F_UNLCK => Err(FailureCode::Busy),
            _ => Err(FailureCode::Unavailable),
        }
    }
}

struct LeaseSignal {
    mask: libc::sigset_t,
    original: libc::sigset_t,
}

impl LeaseSignal {
    fn block() -> Result<Self, FailureCode> {
        // SAFETY: both sigset buffers are initialized; the kernel can write
        // less than libc's full sigset_t ABI size.
        unsafe {
            let mut mask = MaybeUninit::<libc::sigset_t>::zeroed();
            let mut original = MaybeUninit::<libc::sigset_t>::zeroed();
            if libc::sigemptyset(mask.as_mut_ptr()) != 0
                || libc::sigaddset(mask.as_mut_ptr(), libc::SIGIO) != 0
                || libc::pthread_sigmask(libc::SIG_BLOCK, mask.as_ptr(), original.as_mut_ptr()) != 0
            {
                return Err(FailureCode::Unavailable);
            }
            Ok(Self {
                mask: mask.assume_init(),
                original: original.assume_init(),
            })
        }
    }
}

impl Drop for LeaseSignal {
    fn drop(&mut self) {
        let now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: both masks are initialized, sigtimedwait accepts null for
        // siginfo, and a zero timeout only drains pending notifications.
        unsafe {
            loop {
                if libc::sigtimedwait(&raw const self.mask, std::ptr::null_mut(), &raw const now)
                    < 0
                    && io::Error::last_os_error().raw_os_error() != Some(libc::EINTR)
                {
                    break;
                }
            }
            libc::pthread_sigmask(
                libc::SIG_SETMASK,
                &raw const self.original,
                std::ptr::null_mut(),
            );
        }
    }
}
