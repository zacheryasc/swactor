use std::ffi::OsStr;
use std::fs::{self, Metadata, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, ensure};
use swactor_engine::BlockingWorkSender;
use tempfile::{NamedTempFile, TempPath};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot;

const FILE_BUFFER_BYTES: usize = 128 * 1024;

pub(super) async fn open_source(path: &Path, blocking: &BlockingWorkSender) -> Result<(File, u64)> {
    let path = path.to_owned();
    let (file, len) = run_blocking(blocking, move || {
        open_source_file(&path).with_context(|| format!("open source {}", path.display()))
    })
    .await?;
    Ok((buffered_file(file), len))
}

fn open_source_file(path: &Path) -> Result<(fs::File, u64)> {
    validate_path(path)?;
    ensure!(!directory_intent(path), "source must be a regular file");
    require_regular(&fs::symlink_metadata(path)?, "source")?;

    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // The entry can change after the path check. In particular, opening a
        // FIFO for reading must not wait for another process to open its end.
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    require_regular(&metadata, "source")?;
    Ok((file, metadata.len()))
}

pub(super) fn basename(path: &Path) -> Result<&str> {
    let name = path
        .file_name()
        .and_then(OsStr::to_str)
        .context("source must have a UTF-8 file name")?;
    validate_basename(name)?;
    Ok(name)
}

pub(super) fn validate_basename(name: &str) -> Result<()> {
    let mut components = Path::new(name).components();
    ensure!(
        !name.contains('\0')
            && matches!(components.next(), Some(Component::Normal(part)) if part == OsStr::new(name))
            && components.next().is_none(),
        "invalid file name {name:?}: expected one literal path component"
    );
    #[cfg(windows)]
    validate_windows_component(name)?;
    Ok(())
}

pub(super) fn remote_path(path: &str) -> Result<PathBuf> {
    let path = Path::new(path);
    ensure!(!path.as_os_str().is_empty(), "remote path is empty");
    if path.is_absolute() {
        return Ok(path.to_owned());
    }
    #[cfg(windows)]
    ensure!(
        !matches!(path.components().next(), Some(Component::Prefix(_))),
        "remote path must be absolute or relative to the member's home directory"
    );
    Ok(std::env::home_dir()
        .context("member home directory is unavailable")?
        .join(path))
}

pub(super) struct Destination {
    file: File,
    temporary: TempPath,
    path: PathBuf,
}

impl Destination {
    pub(super) async fn open(
        path: &Path,
        basename: &str,
        blocking: &BlockingWorkSender,
    ) -> Result<Self> {
        validate_basename(basename)?;
        let path = path.to_owned();
        let basename = basename.to_owned();
        let (temporary, path) = run_blocking(blocking, move || {
            prepare_destination(&path, &basename)
                .with_context(|| format!("prepare destination {}", path.display()))
        })
        .await?;
        let (file, temporary) = temporary.into_parts();
        Ok(Self {
            file: buffered_file(file),
            temporary,
            path,
        })
    }

    pub(super) fn writer(&mut self) -> &mut File {
        &mut self.file
    }

    pub(super) async fn publish(mut self, blocking: &BlockingWorkSender) -> Result<()> {
        self.file.flush().await.context("flush destination file")?;
        let Self {
            file,
            temporary,
            path,
        } = self;
        drop(file);
        run_blocking(blocking, move || {
            // Check again after streaming. Persist uses a same-directory rename,
            // so even a concurrent namespace change cannot redirect writes into
            // a link target or an existing file.
            check_destination(&path)
                .and_then(|()| temporary.persist(&path).map_err(|error| error.error.into()))
                .with_context(|| format!("publish destination {}", path.display()))
        })
        .await
    }
}

fn prepare_destination(path: &Path, basename: &str) -> Result<(NamedTempFile, PathBuf)> {
    validate_path(path)?;
    let require_directory = directory_intent(path);
    // Do not let a trailing separator make symlink_metadata follow a final link.
    let entry = if require_directory {
        path.components().as_path()
    } else {
        path
    };
    let metadata = entry_metadata(entry)?;
    if let Some(metadata) = &metadata {
        require_not_link(metadata, "destination")?;
    }
    let directory = metadata.is_some_and(|metadata| metadata.is_dir());
    ensure!(
        !require_directory || directory,
        "destination must be a directory"
    );
    let (parent, name) = if directory {
        (entry, OsStr::new(basename))
    } else {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        (
            parent,
            path.file_name()
                .context("destination must have a file name")?,
        )
    };
    // Anchor both names to the same resolved directory. This also requires the
    // destination parent to exist and yields a fully qualified Windows path.
    let parent = fs::canonicalize(parent).context("resolve destination parent")?;
    let target = parent.join(name);
    check_destination(&target)?;
    let temporary = NamedTempFile::new_in(parent).context("create temporary destination file")?;
    Ok((temporary, target))
}

fn check_destination(path: &Path) -> Result<()> {
    if let Some(metadata) = entry_metadata(path)? {
        require_regular(&metadata, "destination")?;
    }
    Ok(())
}

fn entry_metadata(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn require_regular(metadata: &Metadata, role: &str) -> Result<()> {
    require_not_link(metadata, role)?;
    ensure!(metadata.is_file(), "{role} must be a regular file");
    Ok(())
}

fn require_not_link(metadata: &Metadata, role: &str) -> Result<()> {
    ensure!(!metadata.is_symlink(), "{role} must not be a symlink");
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        ensure!(
            metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
            "{role} must not be a Windows reparse point"
        );
    }
    Ok(())
}

fn directory_intent(path: &Path) -> bool {
    #[cfg(windows)]
    let verbatim = matches!(
        path.components().next(),
        Some(Component::Prefix(prefix)) if prefix.kind().is_verbatim()
    );
    let separator = |byte: u8| {
        #[cfg(windows)]
        if verbatim {
            return byte == b'\\';
        }
        std::path::is_separator(char::from(byte))
    };
    match path.as_os_str().as_encoded_bytes() {
        [.., last] if separator(*last) => true,
        [.., before, b'.'] => separator(*before),
        _ => false,
    }
}

fn validate_path(path: &Path) -> Result<()> {
    let bytes = path.as_os_str().as_encoded_bytes();
    ensure!(
        !bytes.is_empty() && !bytes.contains(&0),
        "invalid file path"
    );
    #[cfg(windows)]
    for component in path.components() {
        use std::path::Prefix;
        match component {
            Component::Prefix(prefix) => match prefix.kind() {
                Prefix::Disk(_) | Prefix::VerbatimDisk(_) => (),
                Prefix::UNC(_, share) | Prefix::VerbatimUNC(_, share) => ensure!(
                    !share.eq_ignore_ascii_case("pipe") && !share.eq_ignore_ascii_case("mailslot"),
                    "file path must not be a Windows device path"
                ),
                _ => anyhow::bail!("file path must not be a Windows device path"),
            },
            Component::Normal(name) => validate_windows_component(&name.to_string_lossy())?,
            _ => (),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn validate_windows_component(name: &str) -> Result<()> {
    // Win32 aliases these characters and names even inside otherwise ordinary
    // paths. In particular, ':' selects a stream instead of a named file.
    let stem = name.split('.').next().unwrap_or(name).trim_end_matches(' ');
    let device = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
        .iter()
        .any(|device| stem.eq_ignore_ascii_case(device))
        || stem.split_at_checked(3).is_some_and(|(prefix, port)| {
            (prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT"))
                && matches!(
                    port,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
        });
    ensure!(
        !device
            && !name.ends_with([' ', '.'])
            && !name.contains(['<', '>', ':', '"', '|', '?', '*'])
            && !name.bytes().any(|byte| byte < 32),
        "invalid Windows file name {name:?}"
    );
    Ok(())
}

fn buffered_file(file: fs::File) -> File {
    let mut file = File::from_std(file);
    file.set_max_buf_size(FILE_BUFFER_BYTES);
    file
}

async fn run_blocking<T, F>(blocking: &BlockingWorkSender, work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    let (done, completion) = oneshot::channel();
    blocking
        .submit_owned((done, work), |(done, work)| {
            let _ = done.send(work());
        })
        .map_err(|_| anyhow::anyhow!("engine stopped before file operation"))?;
    completion
        .await
        .context("file operation did not complete")?
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_file_names_do_not_address_devices_or_streams() {
        for name in [
            "NUL.txt",
            "COM¹.log",
            "file:stream",
            "file.",
            "file ",
            r"a\b",
        ] {
            assert!(validate_basename(name).is_err(), "accepted {name:?}");
        }
        assert!(validate_basename("COM10.txt").is_ok());
        assert!(validate_path(Path::new(r"\\server\pipe\name")).is_err());
        assert!(validate_path(Path::new(r"\\.\PhysicalDrive0")).is_err());
    }
}
