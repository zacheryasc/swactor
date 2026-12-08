//! Linux file host: state, share filesystem, and the QUIC service.
//!
//! This lives in the library so the provider and its tests can share one
//! implementation; the deployed `switchboard-files-host` binary is a thin CLI.

use std::{
    fs::{DirBuilder, File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use iroh::RelayUrl;

use crate::Config;

pub(crate) mod server;
pub(crate) mod share;
pub(crate) mod state;

pub fn provision(state: &Path, relay: RelayUrl) -> Result<Config> {
    state::provision(state, relay)
}

pub fn revoke(state: &Path) -> Result<()> {
    state::revoke(state)
}

pub fn serve_with(
    clock: swactor_engine::EngineHandle,
    tasks: &swactor_engine::TaskSpawner,
    state: &Path,
    share: &Path,
) -> Result<()> {
    server::serve_with(clock, tasks, state, share)
}

/// A directory opened without following a final symlink and pinned by descriptor.
struct Directory {
    file: File,
    path: PathBuf,
}

impl Directory {
    fn create(path: &Path) -> Result<()> {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .with_context(|| format!("create directory {}", path.display()))
    }

    fn open(path: &Path, forbidden_permissions: u32) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path.components().as_path())
            .with_context(|| format!("open directory {}", path.display()))?;
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no arguments or memory-safety preconditions.
        let uid = unsafe { libc::geteuid() };
        ensure!(
            metadata.uid() == uid && metadata.mode() & forbidden_permissions == 0,
            "directory {} must belong to the service user and not grant permissions {forbidden_permissions:03o}",
            path.display()
        );
        // Keep file operations anchored to this directory even if its name is moved.
        let path = Path::new("/proc/self/fd").join(file.as_raw_fd().to_string());
        Ok(Self { file, path })
    }
}
