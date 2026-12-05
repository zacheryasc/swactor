use std::fs::File;
use std::io::BufReader;
use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use rustix::fs::{self, Mode, OFlags};
use rustix::process::geteuid;
use serde::Deserialize;
use swactor::runtime::Runtime;
use swactor_engine::{ActorCompletion, EngineHandle, TaskSpawner};
use swactor_machine::linux::host::{Host, RootfsRegistration, Sandbox};
use swactor_machine::linux::member::{Member, MemberConfig, delegated_cgroup};
use swactor_machine::model::{RootfsId, StoreId, WorkspacePoolId};
use swactor_machine::store::{Ledger, RootfsGeneration};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    ledger_directory: PathBuf,
    store_id: String,
    workspace_pool: Pool,
    workspace_mounts: PathBuf,
    workspace_socket: PathBuf,
    launcher: PathBuf,
    bwrap: PathBuf,
    static_init: PathBuf,
    pid_limit: NonZeroU32,
    rootfs: Vec<Rootfs>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pool {
    directory: PathBuf,
    filesystem_uuid: String,
    directory_inode: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rootfs {
    id: Box<str>,
    generation: String,
    directory: PathBuf,
    architecture_executable: PathBuf,
}

pub(super) fn load(path: &Path) -> Result<MemberConfig> {
    ensure!(
        !geteuid().is_root(),
        "the machine member must not run as root"
    );
    let file = admin_file(path).with_context(|| format!("open {}", path.display()))?;
    let config: Config = serde_json::from_reader(BufReader::new(file))
        .with_context(|| format!("parse {}", path.display()))?;
    for (field, path) in [
        ("ledger_directory", &config.ledger_directory),
        ("workspace_pool.directory", &config.workspace_pool.directory),
        ("workspace_mounts", &config.workspace_mounts),
        ("workspace_socket", &config.workspace_socket),
        ("launcher", &config.launcher),
        ("bwrap", &config.bwrap),
        ("static_init", &config.static_init),
    ] {
        absolute(field, path)?;
    }
    let store_id = StoreId::from_bytes(uuid("store_id", &config.store_id)?);
    let workspace_pool = WorkspacePoolId {
        directory: config.workspace_pool.directory,
        filesystem_uuid: uuid(
            "workspace_pool.filesystem_uuid",
            &config.workspace_pool.filesystem_uuid,
        )?,
        directory_inode: config.workspace_pool.directory_inode,
    };
    ensure!(
        workspace_pool.directory_inode != 0,
        "workspace_pool.directory_inode must be nonzero"
    );
    let mut ids = std::collections::HashSet::with_capacity(config.rootfs.len());
    for entry in &config.rootfs {
        ensure!(
            ids.insert(entry.id.as_ref()),
            "duplicate rootfs ID {:?}",
            entry.id
        );
    }
    let registrations = config
        .rootfs
        .into_iter()
        .map(|entry| {
            absolute("rootfs.directory", &entry.directory)?;
            Ok(RootfsRegistration::new(
                RootfsId(entry.id),
                RootfsGeneration(uuid("rootfs.generation", &entry.generation)?),
                entry.directory,
                entry.architecture_executable,
            )?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(MemberConfig {
        host: Host {
            delegated_cgroup: delegated_cgroup()?,
            pid_limit: config.pid_limit,
            sandbox: Sandbox::new(config.bwrap, config.static_init, registrations),
            launcher: config.launcher,
            workspace_socket: config.workspace_socket,
            workspace_pool,
        },
        ledger_directory: config.ledger_directory,
        store_id,
        workspace_mounts: config.workspace_mounts,
    })
}

fn absolute(field: &str, path: &Path) -> Result<()> {
    ensure!(
        path.is_absolute() && !path.components().any(|part| part == Component::ParentDir),
        "{field} requires an absolute path without parent traversal: {}",
        path.display()
    );
    Ok(())
}

fn admin_file(path: &Path) -> Result<File> {
    absolute("--machine-config", path)?;
    let mut parts = path.components().skip(1).peekable();
    let nofollow = OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory_flags = OFlags::PATH | OFlags::DIRECTORY | nofollow;
    let mut directory = fs::open(c"/", directory_flags, Mode::empty())?;
    loop {
        let stat = fs::fstat(&directory)?;
        ensure!(
            stat.st_uid == 0 && stat.st_mode & 0o022 == 0,
            "machine config ancestors must be root-owned and not group/world-writable"
        );
        let Some(Component::Normal(name)) = parts.next() else {
            bail!("machine config must name a file");
        };
        if parts.peek().is_none() {
            let file = File::from(fs::openat(
                &directory,
                name,
                OFlags::RDONLY | OFlags::NONBLOCK | nofollow,
                Mode::empty(),
            )?);
            let metadata = file.metadata()?;
            ensure!(
                metadata.is_file() && metadata.uid() == 0 && metadata.mode() & 0o022 == 0,
                "machine config must be a root-owned regular file and not group/world-writable"
            );
            return Ok(file);
        }
        directory = fs::openat(&directory, name, directory_flags, Mode::empty())?;
    }
}

fn uuid(field: &str, text: &str) -> Result<[u8; 16]> {
    let bytes = text.as_bytes();
    let dashed = bytes.len() == 36;
    ensure!(dashed || bytes.len() == 32, "{field} must be a UUID");
    let mut value = 0_u128;
    for (i, &byte) in bytes.iter().enumerate() {
        if dashed && matches!(i, 8 | 13 | 18 | 23) {
            ensure!(byte == b'-', "{field} must be a UUID");
            continue;
        }
        let digit = char::from(byte)
            .to_digit(16)
            .with_context(|| format!("{field} must be a UUID"))?;
        value = (value << 4) | u128::from(digit);
    }
    ensure!(value != 0, "{field} must be nonzero");
    Ok(value.to_be_bytes())
}

pub(super) fn install(directory: &Path) -> Result<()> {
    ensure!(
        !geteuid().is_root(),
        "run machine-install as the unprivileged member"
    );
    absolute("machine-install", directory)?;
    let ledger = Ledger::install(directory)
        .with_context(|| format!("install machine ledger at {}", directory.display()))?;
    let store = ledger.metadata()?.store_id;
    println!("{:032x}", u128::from_be_bytes(*store.as_bytes()));
    Ok(())
}

/// The composition root owns this guard after the engine, so a startup error
/// after opening the member still drains it before dropping the engine.
pub(super) struct Running {
    member: Option<Member>,
    tasks: TaskSpawner,
}

impl Running {
    pub(super) fn open(
        runtime: &Runtime,
        clock: &EngineHandle,
        tasks: TaskSpawner,
        config: MemberConfig,
    ) -> Result<Self> {
        let member = Member::open(runtime, clock, &tasks, config)?;
        Ok(Self {
            member: Some(member),
            tasks,
        })
    }

    pub(super) fn control(&self) -> swactor_machine::linux::member::MemberControl {
        self.member
            .as_ref()
            .expect("running machine member")
            .control()
    }

    pub(super) fn shutdown(mut self) -> Result<()> {
        self.stop()
    }

    fn stop(&mut self) -> Result<()> {
        let Some(member) = self.member.take() else {
            return Ok(());
        };
        let receive = ActorCompletion::new();
        let send = receive.clone();
        self.tasks.spawn(async move {
            let _ = send.complete(member.shutdown().await);
        });
        receive
            .wait_deadline(Duration::from_secs(60))
            .context("machine member shutdown did not settle within its budget")?
            .context("shut down machine member")
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            eprintln!("{error:#}");
        }
    }
}
