use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use crate::{FileInfo, Listing, MAX_FILES, receive_body, validate_name};
use anyhow::Result;
use swactor_engine::EngineHandle;
use tempfile::NamedTempFile;
use tokio::io::AsyncRead;

use super::Directory;

pub(crate) struct Share {
    from_phone: Directory,
    to_phone: Directory,
}

impl Share {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        Directory::create(path)?;
        let root = Directory::open(path, 0o022)?;
        let from_path = root.path.join("From phone");
        let to_path = root.path.join("To phone");
        Directory::create(&from_path)?;
        Directory::create(&to_path)?;
        Ok(Self {
            from_phone: Directory::open(&from_path, 0o022)?,
            to_phone: Directory::open(&to_path, 0o022)?,
        })
    }

    pub(crate) fn list(&self) -> io::Result<Listing> {
        let mut files = Vec::new();
        let mut more = false;
        for entry in fs::read_dir(&self.to_phone.path)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if validate_name(&name).is_err() {
                continue;
            }
            let metadata = match entry.metadata() {
                Ok(metadata) if metadata.is_file() => metadata,
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if files.len() == MAX_FILES {
                more = true;
                break;
            }
            files.push(FileInfo {
                name,
                size: metadata.len(),
            });
        }
        files.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Listing { files, more })
    }

    pub(crate) fn download(&self, name: &str) -> io::Result<(File, u64)> {
        let path = named_path(&self.to_phone, name)?;
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(io::ErrorKind::NotFound.into());
        }
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::ErrorKind::NotFound.into());
        }
        Ok((file, metadata.len()))
    }

    pub(crate) fn begin_upload(&self, name: &str) -> io::Result<Upload> {
        let destination = named_path(&self.from_phone, name)?;
        match fs::symlink_metadata(&destination) {
            Ok(_) => return Err(io::ErrorKind::AlreadyExists.into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let temporary = NamedTempFile::new_in(&self.from_phone.path)?;
        Ok(Upload {
            temporary,
            destination,
        })
    }
}

fn named_path(directory: &Directory, name: &str) -> io::Result<PathBuf> {
    validate_name(name).map_err(|_| io::ErrorKind::InvalidInput)?;
    Ok(directory.path.join(name))
}

pub(crate) struct Upload {
    temporary: NamedTempFile,
    destination: PathBuf,
}

pub(crate) enum UploadError {
    Incomplete,
    Local(io::Error),
}

impl Upload {
    pub(crate) async fn receive(
        self,
        clock: &EngineHandle,
        input: &mut (impl AsyncRead + Unpin),
        size: u64,
    ) -> std::result::Result<(), UploadError> {
        let (file, path) = self.temporary.into_parts();
        let mut file = tokio::fs::File::from_std(file);
        receive_body(clock, input, &mut file, size, |_, _| {})
            .await
            .map_err(|_| UploadError::Incomplete)?;
        file.sync_all().await.map_err(UploadError::Local)?;
        path.persist_noclobber(&self.destination)
            .map_err(|error| UploadError::Local(error.error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use crate::{file_engine, run_file_task, send_body};
    use anyhow::{Context, bail};

    use super::*;

    /// `tempfile` leaves its directory at `0o777 & !umask`; the host requires
    /// the share root to be private, so pin the mode explicitly.
    fn private_tempdir() -> Result<tempfile::TempDir> {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir()?;
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700))?;
        Ok(temp)
    }

    #[test]
    fn listing_and_download_do_not_follow_symlinks_or_open_fifos() -> Result<()> {
        let temp = private_tempdir()?;
        let share = Share::open(temp.path())?;
        let outgoing = temp.path().join("To phone");
        fs::write(outgoing.join("z.txt"), b"abc")?;
        fs::write(outgoing.join("café"), b"")?;
        fs::write(outgoing.join(".hidden"), b"x")?;
        let outside = temp.path().join("outside");
        fs::write(&outside, b"not shared")?;
        symlink(&outside, outgoing.join("symlink"))?;
        fs::create_dir(outgoing.join("subfolder"))?;
        let fifo = std::ffi::CString::new(outgoing.join("fifo").as_os_str().as_encoded_bytes())?;
        // SAFETY: fifo is a valid NUL-terminated pathname.
        if unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) } != 0 {
            bail!(io::Error::last_os_error());
        }
        let listing = share.list()?;
        assert_eq!(
            listing
                .files
                .iter()
                .map(|file| file.name.as_str())
                .collect::<Vec<_>>(),
            ["café", "z.txt"]
        );
        assert!(!listing.more);
        assert_eq!(share.download("café")?.1, 0);
        for rejected in ["../outside", "symlink", "subfolder", "fifo", ".hidden"] {
            assert!(share.download(rejected).is_err(), "opened {rejected}");
        }
        Ok(())
    }

    #[test]
    fn incomplete_upload_is_removed_and_racing_upload_does_not_overwrite() -> Result<()> {
        let engine = file_engine()?;
        let clock = engine.handle();
        let temp = private_tempdir()?;
        let share = Share::open(temp.path())?;
        let incoming = temp.path().join("From phone");
        run_file_task(&engine.task_spawner(), async move {
            let incomplete = share.begin_upload("incomplete.txt")?;
            assert!(matches!(
                incomplete.receive(&clock, &mut &b"short"[..], 15).await,
                Err(UploadError::Incomplete)
            ));
            assert!(fs::read_dir(&incoming)?.next().is_none());

            let winner = share.begin_upload("é.txt")?;
            let duplicate = share.begin_upload("é.txt")?;
            let mut encoded = Vec::new();
            send_body(&clock, &mut &b""[..], &mut encoded, 0, |_, _| {}).await?;
            assert!(
                winner
                    .receive(&clock, &mut encoded.as_slice(), 0)
                    .await
                    .is_ok()
            );
            encoded.clear();
            send_body(
                &clock,
                &mut &b"replacement"[..],
                &mut encoded,
                11,
                |_, _| {},
            )
            .await?;
            assert!(matches!(
                duplicate.receive(&clock, &mut encoded.as_slice(), 11).await,
                Err(UploadError::Local(error)) if error.kind() == io::ErrorKind::AlreadyExists
            ));
            assert_eq!(
                fs::read(incoming.join("é.txt")).context("read first upload")?,
                b""
            );
            Ok(())
        })
    }
}
