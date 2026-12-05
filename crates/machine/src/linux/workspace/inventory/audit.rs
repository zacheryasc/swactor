//! Read-only audit of journal bindings and the daemon's private native roots.

use std::io::{BufRead as _, BufReader, Read as _};
use std::os::fd::AsRawFd as _;
use std::time::Instant;

use super::{
    EXT4_ROOT_INODE, Errno, FailureCode, File, FileId, InstanceId, LOOP_MAJOR, LoopId, Mode, Names,
    Native, OFlags, Path, PoolId, Record, SYSFS_MAGIC, StatxFlags, checked_statx, entry, fs,
    image_uuid, numbered_name, open_directory, ownership, sysfs_open, unavailable, unique_mount,
};

pub(in crate::linux::workspace) enum AuditName {
    Instance(InstanceId),
    Backing(u64, LoopId),
}

impl Native {
    pub(in crate::linux::workspace) fn audit_scope(
        &self,
        pool: PoolId,
        mount_namespace: u64,
    ) -> Result<(), FailureCode> {
        ownership(self.pool_id() == pool && self.namespace_inode == mount_namespace)?;
        self.verify_pool()?;
        self.verify_namespace()?;
        self.mounts.verify_path()
    }

    pub(in crate::linux::workspace) fn audit_record(
        &self,
        instance: InstanceId,
        record: &Record,
    ) -> Result<Option<[u8; 16]>, FailureCode> {
        let names = Names::new(instance);
        let image = self.audit_image(&names, record)?;
        let uuid = match &image {
            Some((path, _)) => {
                let file =
                    self.reopen(path, OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOATIME)?;
                let uuid = image_uuid(&file)?;
                ownership(
                    uuid == record.filesystem_uuid
                        || (uuid.is_none() && record.prepare_step == Some(4)),
                )?;
                uuid
            }
            None => None,
        };
        if let Some((_, _mounted)) = self.inspect_mount(names.mount(), Some(record))? {
            let (path, id) = image.as_ref().ok_or(FailureCode::OwnershipMismatch)?;
            let loop_id = record.loop_device.ok_or(FailureCode::OwnershipMismatch)?;
            ownership(uuid.is_some() && self.inspect_loop(loop_id, *id, image_size(path)?, true)?)?;
        }
        Ok(uuid)
    }

    fn audit_image(
        &self,
        names: &Names,
        record: &Record,
    ) -> Result<Option<(File, FileId)>, FailureCode> {
        if let Some(image) = self.image_path(names.image(), record.file.as_ref())? {
            return Ok(Some(image));
        }
        let Some(backing) = record.file else {
            return Ok(None);
        };
        let Some(file) = self.open_backing_inode(backing)? else {
            return Ok(None);
        };
        let stat =
            checked_statx(&file, StatxFlags::BTIME | StatxFlags::INO).map_err(unavailable)?;
        ownership(stat.stx_ino == backing.inode)?;
        if stat.stx_btime.tv_sec != backing.birth_seconds
            || stat.stx_btime.tv_nsec != backing.birth_nanos
        {
            // Reused inode: the old image is absent, not a foreign workspace.
            return Ok(None);
        }
        // A zero-link inode can still be pinned by readers or a loop. It is
        // positively bound, not evidence that cleanup has settled. A linked
        // inode no longer at its derived name is an ownership discrepancy.
        ownership(self.file_identity(&file, 0)? == backing)?;
        Ok(Some((
            file,
            FileId {
                filesystem_uuid: self.pool_uuid,
                inode: backing.inode,
            },
        )))
    }

    pub(in crate::linux::workspace) fn audit_unbound(
        &self,
        deadline: Instant,
        mut record: impl FnMut(AuditName) -> Result<(InstanceId, Record), FailureCode>,
    ) -> Result<(), FailureCode> {
        for (directory, image) in [(&self.pool, true), (&self.mounts, false)] {
            let stream = fs::openat(
                &directory.file,
                c".",
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOATIME,
                Mode::empty(),
            )
            .map_err(unavailable)?;
            for item in fs::Dir::new(stream).map_err(unavailable)? {
                audit_time(deadline)?;
                let item = item.map_err(unavailable)?;
                let name = item.file_name();
                if matches!(name.to_bytes(), b"." | b"..") {
                    continue;
                }
                if image && directory.id.inode == EXT4_ROOT_INODE && name == c"lost+found" {
                    let path =
                        entry(&directory.file, name)?.ok_or(FailureCode::OwnershipMismatch)?;
                    self.check_mountpoint(&path)?;
                    ownership(unique_mount(&path).map_err(unavailable)? == directory.id.mount)?;
                    continue;
                }
                let stem = if image {
                    name.to_bytes()
                        .strip_suffix(b".img")
                        .ok_or(FailureCode::OwnershipMismatch)?
                } else {
                    name.to_bytes()
                };
                let (_, row) = record(AuditName::Instance(instance_name(stem)?))?;
                let path = entry(&directory.file, name)?.ok_or(FailureCode::OwnershipMismatch)?;
                if image {
                    ownership(row.file == Some(self.file_identity(&path, 1)?))?;
                } else if unique_mount(&path).map_err(unavailable)? == directory.id.mount {
                    ownership(row.mountpoint == Some(self.mountpoint_identity(&path)?))?;
                }
            }
        }
        let pool = self.audit_path(&self.pool.file)?;
        let mounts = self.audit_path(&self.mounts.file)?;
        self.audit_mount_table(&pool, &mounts, deadline, &mut record)?;
        self.audit_loops(&pool, deadline, &mut record)
    }

    fn audit_path(&self, directory: &File) -> Result<Vec<u8>, FailureCode> {
        let mut name = [0; 32];
        let path = fs::readlinkat(
            &self.proc,
            numbered_name(&mut name, b"thread-self/fd/", directory.as_raw_fd() as u32),
            Vec::new(),
        )
        .map_err(unavailable)?;
        let mut path = path.into_bytes();
        if !path.ends_with(b"/") {
            path.push(b'/');
        }
        Ok(path)
    }

    fn audit_mount_table(
        &self,
        pool: &[u8],
        mounts: &[u8],
        deadline: Instant,
        record: &mut impl FnMut(AuditName) -> Result<(InstanceId, Record), FailureCode>,
    ) -> Result<(), FailureCode> {
        let pool = mountinfo_path(pool);
        let mounts = mountinfo_path(mounts);
        let base = checked_statx(&self.mounts.file, StatxFlags::MNT_ID)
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
        loop {
            audit_time(deadline)?;
            if (&mut info)
                .take(64 * 1024)
                .read_until(b'\n', &mut line)
                .map_err(unavailable)?
                == 0
            {
                return Ok(());
            }
            if !line.ends_with(b"\n") {
                return Err(FailureCode::Unavailable);
            }
            let mut fields = line.split(|&byte| byte == b' ');
            let id = fields
                .next()
                .and_then(number)
                .ok_or(FailureCode::Unavailable)?;
            let parent = fields
                .next()
                .and_then(number)
                .ok_or(FailureCode::Unavailable)?;
            let target = fields.nth(2).ok_or(FailureCode::Unavailable)?;
            ownership(!target.starts_with(&pool))?;
            if let Some(name) = target.strip_prefix(mounts.as_slice()) {
                // An unexpected nested or stacked mount is not a busy reader.
                let instance = instance_name(name)?;
                let (_, row) = record(AuditName::Instance(instance))?;
                let (_, mounted) = self
                    .inspect_mount(Names::new(instance).mount(), Some(&row))?
                    .ok_or(FailureCode::OwnershipMismatch)?;
                let actual = checked_statx(&mounted, StatxFlags::MNT_ID)
                    .map_err(unavailable)?
                    .stx_mnt_id;
                ownership(parent == base && id == actual)?;
            }
            line.clear();
        }
    }

    fn audit_loops(
        &self,
        pool: &[u8],
        deadline: Instant,
        record: &mut impl FnMut(AuditName) -> Result<(InstanceId, Record), FailureCode>,
    ) -> Result<(), FailureCode> {
        let sys = open_directory(Path::new("/sys"), false).map_err(unavailable)?;
        ownership(fs::fstatfs(&sys).map_err(unavailable)?.f_type as u32 == SYSFS_MAGIC)?;
        let root = match sysfs_open(
            &sys,
            c"devices/virtual/block",
            OFlags::RDONLY | OFlags::DIRECTORY,
        ) {
            Ok(root) => root,
            Err(Errno::NOENT) => return Ok(()),
            Err(err) => return Err(unavailable(err)),
        };
        for item in fs::Dir::read_from(&root).map_err(unavailable)? {
            audit_time(deadline)?;
            let item = item.map_err(unavailable)?;
            let name = item.file_name();
            let Some(minor) = name
                .to_bytes()
                .strip_prefix(b"loop")
                .and_then(number)
                .and_then(|minor| u32::try_from(minor).ok())
            else {
                continue;
            };
            let disk = match sysfs_open(&root, name, OFlags::PATH | OFlags::DIRECTORY) {
                Ok(disk) => disk,
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(unavailable(err)),
            };
            let backing = match sysfs_open(&disk, c"loop/backing_file", OFlags::RDONLY) {
                Ok(backing) => backing,
                Err(Errno::NOENT) => continue,
                Err(err) => return Err(unavailable(err)),
            };
            let mut bytes = [0; 4096];
            let mut used = 0;
            let mut backing = backing;
            while used < bytes.len() {
                let count = backing.read(&mut bytes[used..]).map_err(unavailable)?;
                if count == 0 {
                    break;
                }
                used += count;
            }
            if used == 0 {
                // An unmounted AUTOCLEAR loop can vanish during the walk.
                continue;
            }
            let path = bytes[..used]
                .strip_suffix(b"\n")
                .ok_or(FailureCode::Unavailable)?;
            let Some(path) = path.strip_prefix(pool) else {
                continue;
            };
            let device = LoopId {
                major: LOOP_MAJOR,
                minor,
            };
            let path = path.strip_suffix(b" (deleted)").unwrap_or(path);
            let name = if let Some(inode) = path.strip_prefix(b"#").and_then(number) {
                // The loop can retain the O_TMPFILE dentry after linkat.
                AuditName::Backing(inode, device)
            } else {
                let name = path
                    .strip_suffix(b".img")
                    .ok_or(FailureCode::OwnershipMismatch)?;
                AuditName::Instance(instance_name(name)?)
            };
            // The kernel's presentation name only scopes the search. The
            // actual backing must match the journal and the ioctl identity.
            let (instance, row) = record(name)?;
            ownership(row.loop_device == Some(device))?;
            let (image, id) = self
                .audit_image(&Names::new(instance), &row)?
                .ok_or(FailureCode::OwnershipMismatch)?;
            self.inspect_loop(device, id, image_size(&image)?, false)?;
        }
        Ok(())
    }
}

fn audit_time(deadline: Instant) -> Result<(), FailureCode> {
    if Instant::now() >= deadline {
        return Err(FailureCode::RecoveryPending);
    }
    Ok(())
}

fn image_size(path: &File) -> Result<u64, FailureCode> {
    u64::try_from(fs::fstat(path).map_err(unavailable)?.st_size)
        .map_err(|_| FailureCode::OwnershipMismatch)
}

fn instance_name(name: &[u8]) -> Result<InstanceId, FailureCode> {
    let name: &[u8; 32] = name
        .try_into()
        .map_err(|_| FailureCode::OwnershipMismatch)?;
    let hex = |byte| match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(FailureCode::OwnershipMismatch),
    };
    let mut bytes = [0; 16];
    for (pair, byte) in name.chunks_exact(2).zip(&mut bytes) {
        *byte = (hex(pair[0])? << 4) | hex(pair[1])?;
    }
    ownership(bytes != [0; 16])?;
    Ok(InstanceId(bytes))
}

fn number(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn mountinfo_path(path: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(path.len());
    for &byte in path {
        match byte {
            b' ' => encoded.extend_from_slice(b"\\040"),
            b'\t' => encoded.extend_from_slice(b"\\011"),
            b'\n' => encoded.extend_from_slice(b"\\012"),
            b'\\' => encoded.extend_from_slice(b"\\134"),
            _ => encoded.push(byte),
        }
    }
    encoded
}
