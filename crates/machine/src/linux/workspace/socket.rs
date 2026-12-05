//! Publish and recover the private filesystem socket under the journal owner lock.

use std::ffi::{CStr, OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;

use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, RenameFlags, StatxFlags, XattrFlags};
use rustix::io::Errno;
use rustix::net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType};
use rustix::process::Uid;

use super::Settings;
use super::inventory::open_directory;

// Unlike user.* attributes, the member cannot mint or erase this ownership mark
// on a socket even though it owns the socket inode. The version is in the key.
const OWNER_MARK: &CStr = c"trusted.swactor.workspace.v1";
const MARK_PREFIX: usize = 16 + 4 + 8 + 8 + 4;
const MARK_CAPACITY: usize = MARK_PREFIX + 108; // Linux sockaddr_un.sun_path

pub(super) struct SocketEntry {
    directory: File,
    inode: File,
    name: OsString,
    // Keep the verified owner flock through Drop even if the listener's last
    // Arc<Owner> has already been dropped.
    _lock: File,
}

impl SocketEntry {
    pub(super) fn bind(settings: &Settings, lock: File) -> io::Result<(UnixListener, Self)> {
        let directory = open_directory(
            settings
                .socket
                .parent()
                .ok_or(io::ErrorKind::InvalidInput)?,
            false,
        )?;
        let name = settings
            .socket
            .file_name()
            .ok_or(io::ErrorKind::InvalidInput)?;
        let mut mark = [0; MARK_CAPACITY];
        let mark = owner_mark(settings, &lock, &mut mark)?;
        let stale = stale_socket(&directory, name, mark)?;
        let name = name.to_owned();

        // Bind without listening at a name that is never the configured
        // endpoint. An interruption before publication can only leave a hidden,
        // unreachable staging inode; no cleanup infers ownership from its name.
        let mut entropy = [0; 16];
        getrandom::fill(&mut entropy)?;
        let mut stage = format!(".swactor-workspace-{:032x}", u128::from_ne_bytes(entropy));
        if OsStr::new(&stage) == name {
            stage.push('.');
        }
        let listener = open_socket(SocketType::STREAM)?;
        let stage_path = fd_path(&directory).join(&stage);
        net::bind(&listener, &SocketAddrUnix::new(&stage_path)?)?;
        let inode = pin_entry(&directory, OsStr::new(&stage))?;
        let mut entry = Self {
            directory,
            inode,
            name: stage.into(),
            _lock: lock,
        };
        let pinned_path = fd_path(&entry.inode);
        fs::chmod(&pinned_path, Mode::RUSR | Mode::WUSR)?;
        fs::chown(&pinned_path, Some(Uid::from_raw(settings.member_uid)), None)?;
        fs::setxattr(&pinned_path, OWNER_MARK, mark, XattrFlags::CREATE)?;
        net::listen(&listener, libc::SOMAXCONN)?;

        if let Some(stale) = stale {
            unlink_pinned(&entry.directory, &name, &stale)?;
        }
        // The name only becomes public after its ownership, credentials, mode
        // and listener are in place. Never overwrite an intervening entry.
        fs::renameat_with(
            &entry.directory,
            &entry.name,
            &entry.directory,
            &name,
            RenameFlags::NOREPLACE,
        )?;
        entry.name = name;
        Ok((listener.into(), entry))
    }
}

impl Drop for SocketEntry {
    fn drop(&mut self) {
        let _ = unlink_pinned(&self.directory, &self.name, &self.inode);
    }
}

fn owner_mark<'a>(
    settings: &Settings,
    lock: &File,
    buffer: &'a mut [u8; MARK_CAPACITY],
) -> io::Result<&'a [u8]> {
    // Identify the actual locked journal directory, independent of mutable
    // timestamps or device numbers assigned at boot.
    let flags = StatxFlags::INO | StatxFlags::BTIME;
    let state = fs::statx(
        lock,
        c"",
        AtFlags::EMPTY_PATH | AtFlags::NO_AUTOMOUNT,
        flags,
    )?;
    if state.stx_mask & flags.bits() != flags.bits() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "workspace socket requires a stable journal directory identity",
        ));
    }
    let path = settings.socket.as_os_str().as_bytes();
    if path.len() > MARK_CAPACITY - MARK_PREFIX {
        return Err(Errno::NAMETOOLONG.into());
    }
    let mut remaining = &mut buffer[..];
    for field in [
        settings.store.as_bytes().as_slice(),
        &settings.member_uid.to_le_bytes(),
        &state.stx_ino.to_le_bytes(),
        &state.stx_btime.tv_sec.to_le_bytes(),
        &state.stx_btime.tv_nsec.to_le_bytes(),
        path,
    ] {
        let (head, tail) = remaining.split_at_mut(field.len());
        head.copy_from_slice(field);
        remaining = tail;
    }
    Ok(&buffer[..MARK_PREFIX + path.len()])
}

fn stale_socket(directory: &File, name: &OsStr, mark: &[u8]) -> io::Result<Option<File>> {
    let file = match pin_entry(directory, name) {
        Ok(file) => file,
        Err(Errno::NOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if FileType::from_raw_mode(fs::fstat(&file)?.st_mode) != FileType::Socket {
        return Err(unowned_socket());
    }
    let path = fd_path(&file);
    let mut actual = [0; MARK_CAPACITY];
    match fs::getxattr(&path, OWNER_MARK, &mut actual[..]) {
        Ok(len) if &actual[..len] == mark => (),
        Ok(_) | Err(Errno::NODATA | Errno::RANGE) => return Err(unowned_socket()),
        Err(error) => return Err(error.into()),
    }

    // Linux looks up a pathname socket by its VFS inode before checking its
    // type or listener state. Probe with DGRAM: a live STREAM yields EPROTOTYPE
    // even if it is not listening or its receive side is shut down, and we never
    // enqueue a connection. A STREAM probe alone could falsely see refusal.
    let probe = open_socket(SocketType::DGRAM)?;
    match net::connect(&probe, &SocketAddrUnix::new(&path)?) {
        Err(Errno::CONNREFUSED) => Ok(Some(file)),
        Ok(()) | Err(Errno::PROTOTYPE) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "configured workspace socket is still live",
        )),
        Err(error) => Err(error.into()),
    }
}

fn unowned_socket() -> io::Error {
    io::Error::new(
        io::ErrorKind::AddrInUse,
        "configured workspace socket is occupied by an unowned entry",
    )
}

fn unlink_pinned(directory: &File, name: &OsStr, file: &File) -> io::Result<()> {
    let inode = fs::fstat(file)?;
    let named = fs::statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
    // The live O_PATH pin prevents inode reuse. The parent can only be modified
    // by trusted administrators, and same-journal publishers share the flock.
    if inode.st_dev != named.st_dev || inode.st_ino != named.st_ino {
        return Err(unowned_socket());
    }
    fs::unlinkat(directory, name, AtFlags::empty())?;
    Ok(())
}

fn pin_entry(directory: &File, name: &OsStr) -> rustix::io::Result<File> {
    fs::openat(
        directory,
        name,
        OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
}

fn fd_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn open_socket(kind: SocketType) -> io::Result<OwnedFd> {
    Ok(net::socket_with(
        AddressFamily::UNIX,
        kind,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )?)
}
