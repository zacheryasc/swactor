//! Private member ledger. Installation is explicit; opening never creates or rebinds a store.

use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use thiserror::Error;

use crate::model::Offer;
pub use crate::model::{InstanceId, StoreId};

mod admission;
mod lifecycle;

pub use admission::{CreateOutcome, Instance, ReadyHost, RootfsGeneration, SetupIntent};
pub use lifecycle::{
    Absence, CleanupIntent, CleanupResult, InstanceStatus, LifecycleAction, OwnedResources,
    Readiness, ResourceId, SetupResult,
};

const DATABASE: &str = "ledger.sqlite3";
const APPLICATION_ID: i64 = 0x5357_4d43; // SWMC
const SCHEMA_VERSION: i64 = 3;

const METADATA_SCHEMA: &str = "CREATE TABLE metadata (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    store_uuid BLOB NOT NULL CHECK (length(store_uuid) = 16),
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch > 0),
    offer_revision INTEGER NOT NULL CHECK (offer_revision >= 0),
    state_revision INTEGER NOT NULL CHECK (state_revision >= offer_revision)
) STRICT";

const EMPTY_OFFER_V1: &str = "CREATE TABLE offer (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    ram_bytes INTEGER NOT NULL CHECK (ram_bytes = 0),
    workspace_bytes INTEGER NOT NULL CHECK (workspace_bytes = 0)
) STRICT";

const SCHEMA_V1: &[(&str, &str, &str)] = &[
    ("table", "metadata", METADATA_SCHEMA),
    ("table", "offer", EMPTY_OFFER_V1),
];

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("ledger filesystem: {0}")]
    Io(#[from] io::Error),
    #[error("ledger SQLite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("ledger owner is already active")]
    OwnerActive,
    #[error("ledger path is not private and owned by the service user: {0}")]
    NotPrivate(PathBuf),
    #[error("ledger requires a supported local persistent filesystem (ext4, XFS, or Btrfs)")]
    UnsupportedFilesystem,
    #[error("installation requires an empty state directory")]
    NotEmpty,
    #[error("ledger or state directory is missing; restore it or reconcile before reinstalling")]
    Missing,
    #[error("ledger application or store UUID does not match")]
    ForeignStore,
    #[error("ledger schema version {0} is unsupported")]
    UnsupportedSchema(i64),
    #[error("ledger schema, required records, integrity, or journal mode is invalid")]
    InvalidLedger,
    #[error("ledger owner epoch exhausted")]
    EpochExhausted,
    #[error("ledger revision exhausted")]
    RevisionExhausted,
    #[error("resource identity exceeds ledger encoding range")]
    ResourceEncodingOverflow,
    #[error("offer revision conflict; current revision is {current}")]
    OfferConflict { current: i64 },
    #[error("Create token is bound to different parameters")]
    TokenConflict,
    #[error("host is not ready for new admission")]
    Unready,
    #[error("root filesystem is not registered")]
    UnknownRootfs,
    #[error(transparent)]
    Placement(#[from] crate::model::PlacementError),
    #[error("instance not found")]
    InstanceNotFound,
    #[error("native operation sequence exhausted")]
    OperationExhausted,
    #[error("startup inventory contains resources unbound to a nonterminal instance")]
    UnboundResources,
    #[error("commit outcome must be resolved by reopening the ledger: {0}")]
    CommitUnresolved(#[source] rusqlite::Error),
    #[error("reopen the ledger to resolve the previous commit")]
    ReopenRequired,
    #[error("cannot generate ledger identity: {0}")]
    Entropy(#[from] getrandom::Error),
}

fn random_uuid() -> Result<[u8; 16], StoreError> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Metadata {
    pub store_id: StoreId,
    pub owner_epoch: i64,
    pub offer_revision: i64,
    pub state_revision: i64,
}

pub struct Ledger {
    connection: Connection,
    unresolved: bool,
    // Drop SQLite (including its on-close checkpoint) before releasing ownership.
    _directory_lock: File,
}

impl Ledger {
    /// Install onto a new or empty private directory. The administrator binds the generated
    /// store UUID to the workspace service; routine startup requires that binding.
    pub fn install(directory: &Path) -> Result<Self, StoreError> {
        match DirBuilder::new().mode(0o700).create(directory) {
            Ok(()) => (),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
            Err(err) => return Err(err.into()),
        }
        let (lock, directory) = own_directory(directory)?;
        if fs::read_dir(&directory)?.next().transpose()?.is_some() {
            return Err(StoreError::NotEmpty);
        }
        let store_id = StoreId::from_bytes(random_uuid()?);
        let database = directory.join(DATABASE);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&database)?;
        let mut connection = connect(&database)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        require_wal(&connection)?;

        // SQLite DDL, seed rows, application identity and version are all one migration.
        let migration = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        migration.execute_batch(METADATA_SCHEMA)?;
        admission::install_tables(&migration)?;
        lifecycle::install_tables(&migration)?;
        migration.execute(
            "INSERT INTO metadata VALUES (1, ?1, 1, 0, 0)",
            [store_id.as_bytes().as_slice()],
        )?;
        migration.pragma_update(None, "application_id", APPLICATION_ID)?;
        migration.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        migration.commit()?;
        lock.sync_all()?;
        File::open(directory.join(".."))?.sync_all()?;
        Ok(Self {
            connection,
            unresolved: false,
            _directory_lock: lock,
        })
    }

    /// Reopen the configured ledger, verify it, and commit the next owner epoch.
    /// This is not a workspace fence and does not enable native work.
    pub fn open(directory: &Path, expected: StoreId) -> Result<Self, StoreError> {
        let (lock, directory) = own_directory(directory)?;
        let database = directory.join(DATABASE);
        if !private_file(&database)? {
            return Err(StoreError::Missing);
        }
        for name in [
            "ledger.sqlite3-wal",
            "ledger.sqlite3-shm",
            "ledger.sqlite3-journal",
        ] {
            private_file(&directory.join(name))?;
        }
        let mut connection = connect(&database)?;
        let startup = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version = verify_schema(&startup)?;
        let metadata = read_metadata(&startup)?;
        if metadata.store_id != expected {
            return Err(StoreError::ForeignStore);
        }
        if version == 1 {
            verify_empty_offer_v1(&startup)?;
            startup.execute("DROP TABLE offer", [])?;
            admission::install_tables(&startup)?;
        }
        if version < SCHEMA_VERSION {
            lifecycle::install_tables(&startup)?;
        }
        admission::verify_records(&startup, metadata.owner_epoch)?;
        lifecycle::verify_records(&startup)?;

        let next_epoch = metadata
            .owner_epoch
            .checked_add(1)
            .ok_or(StoreError::EpochExhausted)?;

        if version < SCHEMA_VERSION {
            startup.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        let updated = startup.execute(
            "UPDATE metadata SET owner_epoch = ?1 WHERE singleton = 1 AND owner_epoch = ?2",
            [next_epoch, metadata.owner_epoch],
        )?;
        if updated != 1 {
            return Err(StoreError::InvalidLedger);
        }
        startup.commit()?;
        Ok(Self {
            connection,
            unresolved: false,
            _directory_lock: lock,
        })
    }

    pub fn metadata(&self) -> Result<Metadata, StoreError> {
        self.require_resolved()?;
        read_metadata(&self.connection)
    }

    pub fn offer(&self) -> Result<Offer, StoreError> {
        self.require_resolved()?;
        admission::read_offer(&self.connection)
    }

    fn require_resolved(&self) -> Result<(), StoreError> {
        if self.unresolved {
            return Err(StoreError::ReopenRequired);
        }
        Ok(())
    }
}

fn own_directory(path: &Path) -> Result<(File, PathBuf), StoreError> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|err| {
            if err.kind() == io::ErrorKind::NotFound {
                StoreError::Missing
            } else {
                err.into()
            }
        })?;
    let meta = file.metadata()?;
    if !private(&meta) {
        return Err(StoreError::NotPrivate(path.into()));
    }
    let fs_type = rustix::fs::fstatfs(&file).map_err(io::Error::from)?.f_type as u32;
    let local = [
        libc::EXT4_SUPER_MAGIC as u32,
        libc::XFS_SUPER_MAGIC as u32,
        libc::BTRFS_SUPER_MAGIC as u32,
    ];
    if !local.contains(&fs_type) {
        return Err(StoreError::UnsupportedFilesystem);
    }
    // Lock the directory inode itself; there is no independently replaceable lock file.
    match file.try_lock() {
        Ok(()) => (),
        Err(TryLockError::WouldBlock) => return Err(StoreError::OwnerActive),
        Err(TryLockError::Error(err)) => return Err(err.into()),
    }
    // SQLite needs a named path for its database and sidecars. Resolve the held directory,
    // then open the database without following symlinks. Its parent is administrator-owned.
    let directory = fs::canonicalize(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    Ok((file, directory))
}

fn private(meta: &fs::Metadata) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0
}

fn private_file(path: &Path) -> Result<bool, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.nlink() == 1 && private(&meta) => Ok(true),
        Ok(_) => Err(StoreError::NotPrivate(path.into())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn connect(path: &Path) -> Result<Connection, StoreError> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.busy_timeout(Duration::ZERO)?;
    connection.pragma_update(None, "trusted_schema", false)?;
    connection.pragma_update(None, "foreign_keys", true)?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    Ok(connection)
}

fn require_wal(connection: &Connection) -> Result<(), StoreError> {
    if connection.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))? != "wal"
    {
        return Err(StoreError::InvalidLedger);
    }
    Ok(())
}

fn verify_schema(connection: &Connection) -> Result<i64, StoreError> {
    let application_id: i64 =
        connection.pragma_query_value(None, "application_id", |r| r.get(0))?;
    if application_id != APPLICATION_ID {
        return Err(StoreError::ForeignStore);
    }
    let version: i64 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let schema = match version {
        1 => SCHEMA_V1,
        2 | SCHEMA_VERSION => admission::SCHEMA,
        _ => return Err(StoreError::UnsupportedSchema(version)),
    };
    require_wal(connection)?;
    let mut statement =
        connection.prepare("SELECT type, name, sql FROM sqlite_schema ORDER BY name")?;
    let mut rows = statement.query([])?;
    let extra = if version == SCHEMA_VERSION {
        lifecycle::SCHEMA
    } else {
        &[]
    };
    // Both groups are small and sorted. Compare their merged order to SQLite's catalog.
    let mut base = schema.iter().peekable();
    let mut extensions = extra.iter().peekable();
    while base.peek().is_some() || extensions.peek().is_some() {
        let expected = match (base.peek(), extensions.peek()) {
            (Some(left), Some(right)) if left.1 > right.1 => extensions.next(),
            (None, _) => extensions.next(),
            _ => base.next(),
        };
        let &(kind, name, sql) = expected.ok_or(StoreError::InvalidLedger)?;
        let Some(row) = rows.next()? else {
            return Err(StoreError::InvalidLedger);
        };
        let stored_sql = row.get_ref(2)?;
        if row.get_ref(0)?.as_str().ok() != Some(kind)
            || row.get_ref(1)?.as_str().ok() != Some(name)
            || if sql.is_empty() {
                !matches!(stored_sql, rusqlite::types::ValueRef::Null)
            } else {
                stored_sql.as_str().ok() != Some(sql)
            }
        {
            return Err(StoreError::InvalidLedger);
        }
    }
    if rows.next()?.is_some() {
        return Err(StoreError::InvalidLedger);
    }
    let result = connection.query_row("PRAGMA integrity_check(1)", [], |row| {
        row.get::<_, String>(0)
    })?;
    if result != "ok"
        || connection
            .query_row("PRAGMA foreign_key_check", [], |_| Ok(()))
            .optional()?
            .is_some()
    {
        return Err(StoreError::InvalidLedger);
    }
    Ok(version)
}

fn read_metadata(connection: &Connection) -> Result<Metadata, StoreError> {
    connection.query_row(
        "SELECT store_uuid, owner_epoch, offer_revision, state_revision FROM metadata WHERE singleton = 1",
        [],
        |row| Ok(Metadata {
            store_id: StoreId::from_bytes(row.get(0)?),
            owner_epoch: row.get(1)?,
            offer_revision: row.get(2)?,
            state_revision: row.get(3)?,
        }),
    ).optional()?.ok_or(StoreError::InvalidLedger)
}

fn verify_empty_offer_v1(connection: &Connection) -> Result<(), StoreError> {
    let budgets = connection
        .query_row(
            "SELECT ram_bytes, workspace_bytes FROM offer WHERE singleton = 1",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    if budgets != Some((0, 0)) {
        return Err(StoreError::InvalidLedger);
    }
    Ok(())
}
