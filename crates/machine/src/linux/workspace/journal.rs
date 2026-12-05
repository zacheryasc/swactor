//! Workspace-only ownership ledger. Opening an existing binding never recreates it.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior, params};

use super::inventory::{Backing, Record, open_directory};
use super::{Error, Settings};
use crate::model::InstanceId;
use crate::protocol::workspace::{
    AUDIT_PAGE_SIZE, FailureCode, JournalState, LoopId, MountId, Mutation, PoolId,
};

mod prepare;
mod remove;
pub(super) use prepare::PrepareAdmission;
pub(super) use remove::RemoveAdmission;

const DATABASE: &str = "workspace.sqlite3";
const APPLICATION_ID: i64 = 0x5357_5753; // SWWS
const VERSION: i64 = 3;

const BINDING: &str = "CREATE TABLE binding (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    store_uuid BLOB NOT NULL CHECK (length(store_uuid) = 16 AND store_uuid <> zeroblob(16)),
    member_uid INTEGER NOT NULL CHECK (member_uid BETWEEN 1 AND 4294967294),
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch > 0),
    pool_uuid BLOB NOT NULL CHECK (length(pool_uuid) = 16 AND pool_uuid <> zeroblob(16)),
    pool_inode INTEGER NOT NULL CHECK (pool_inode > 0)
) STRICT";

const INSTANCES: &str = "CREATE TABLE instances (
    instance BLOB PRIMARY KEY NOT NULL CHECK (length(instance) = 16 AND instance <> zeroblob(16)),
    state INTEGER NOT NULL CHECK (state BETWEEN 1 AND 4),
    image_bytes INTEGER NOT NULL CHECK (image_bytes = 0 OR (image_bytes >= 67108864 AND image_bytes % 4096 = 0)),
    prepare_epoch INTEGER CHECK (prepare_epoch > 0),
    prepare_seq INTEGER CHECK (prepare_seq > 0),
    remove_epoch INTEGER CHECK (remove_epoch > 0),
    remove_seq INTEGER CHECK (remove_seq > 0),
    image_inode INTEGER CHECK (image_inode > 0),
    image_birth_seconds INTEGER,
    image_birth_nanos INTEGER CHECK (image_birth_nanos BETWEEN 0 AND 999999999),
    filesystem_uuid BLOB CHECK (length(filesystem_uuid) = 16 AND filesystem_uuid <> zeroblob(16)),
    mount_namespace INTEGER CHECK (mount_namespace > 0),
    mount_id INTEGER CHECK (mount_id > 0),
    loop_major INTEGER CHECK (loop_major BETWEEN 1 AND 4294967295),
    loop_minor INTEGER CHECK (loop_minor BETWEEN 0 AND 4294967295),
    CHECK ((prepare_epoch IS NULL) = (prepare_seq IS NULL)),
    CHECK ((remove_epoch IS NULL) = (remove_seq IS NULL)),
    CHECK ((image_inode IS NULL) = (image_birth_seconds IS NULL)),
    CHECK ((image_inode IS NULL) = (image_birth_nanos IS NULL)),
    CHECK ((mount_namespace IS NULL) = (mount_id IS NULL)),
    CHECK ((loop_major IS NULL) = (loop_minor IS NULL))
) STRICT";

const PREPARE_PROGRESS: &str = "CREATE TABLE prepare_progress (
    instance BLOB PRIMARY KEY NOT NULL REFERENCES instances(instance),
    boot_id TEXT NOT NULL CHECK (length(boot_id) = 36),
    step INTEGER NOT NULL CHECK (step BETWEEN 0 AND 11),
    failure INTEGER CHECK (failure IS NULL OR (failure BETWEEN 1 AND 9 AND step < 11))
) STRICT";

const REMOVE_PROGRESS: &str = "CREATE TABLE remove_progress (
    instance BLOB PRIMARY KEY NOT NULL REFERENCES instances(instance),
    step INTEGER NOT NULL CHECK (step BETWEEN 0 AND 5),
    failure INTEGER CHECK (failure BETWEEN 1 AND 9)
) STRICT";

const MOUNTPOINTS: &str = "CREATE TABLE mountpoints (
    instance BLOB PRIMARY KEY NOT NULL REFERENCES instances(instance),
    inode INTEGER NOT NULL CHECK (inode > 0),
    birth_seconds INTEGER NOT NULL,
    birth_nanos INTEGER NOT NULL CHECK (birth_nanos BETWEEN 0 AND 999999999)
) STRICT";

pub(super) struct Journal {
    db: Connection,
    epoch: i64,
    boot_id: String,
    // SQLite closes first. A formatter's duplicate can keep this OFD locked.
    lock: File,
}

impl Journal {
    pub(super) fn install(settings: &Settings, pool: PoolId) -> Result<(), Error> {
        let (lock, path) = lock_directory(&settings.state_dir)?;
        if fs::read_dir(&path)?.next().transpose()?.is_some() {
            return Err(Error::NotEmpty);
        }
        let file = path.join(DATABASE);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&file)?;
        let mut db = connect(&file)?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        require_wal(&db)?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(BINDING)?;
        tx.execute_batch(INSTANCES)?;
        tx.execute_batch(PREPARE_PROGRESS)?;
        tx.execute_batch(REMOVE_PROGRESS)?;
        tx.execute_batch(MOUNTPOINTS)?;
        tx.execute(
            "INSERT INTO binding VALUES (1, ?1, ?2, 1, ?3, ?4)",
            params![
                settings.store.as_bytes().as_slice(),
                settings.member_uid,
                pool.filesystem_uuid.as_slice(),
                i64::try_from(pool.directory_inode).map_err(|_| Error::WrongPool)?,
            ],
        )?;
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
        tx.pragma_update(None, "user_version", VERSION)?;
        tx.commit()?;
        db.close().map_err(|(_, error)| error)?;
        lock.sync_all()?;
        Ok(())
    }

    pub(super) fn open(settings: &Settings, pool: PoolId) -> Result<Self, Error> {
        let (lock, path) = lock_directory(&settings.state_dir)?;
        let database = path.join(DATABASE);
        if !private_file(&database)? {
            return Err(Error::InvalidJournal);
        }
        for sidecar in [
            "workspace.sqlite3-wal",
            "workspace.sqlite3-shm",
            "workspace.sqlite3-journal",
        ] {
            private_file(&path.join(sidecar))?;
        }
        let mut db = connect(&database)?;
        let version = verify_schema(&db)?;
        let (store, uid, epoch, uuid, inode) = db
            .query_row(
                "SELECT store_uuid, member_uid, owner_epoch, pool_uuid, pool_inode FROM binding WHERE singleton = 1",
                [],
                |row| Ok((row.get::<_, [u8; 16]>(0)?, row.get::<_, u32>(1)?, row.get::<_, i64>(2)?, row.get::<_, [u8; 16]>(3)?, row.get::<_, u64>(4)?)),
            )
            .optional()?
            .ok_or(Error::InvalidJournal)?;
        if store != *settings.store.as_bytes() || uid != settings.member_uid {
            return Err(Error::WrongBinding);
        }
        if uuid != pool.filesystem_uuid || inode != pool.directory_inode {
            return Err(Error::WrongPool);
        }
        if version < VERSION {
            let migration = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if version == 1 {
                migration.execute_batch(PREPARE_PROGRESS)?;
            }
            migration.execute_batch(REMOVE_PROGRESS)?;
            migration.execute_batch(MOUNTPOINTS)?;
            verify_records(&migration, epoch)?;
            migration.pragma_update(None, "user_version", VERSION)?;
            migration.commit()?;
        } else {
            verify_records(&db, epoch)?;
        }
        let mut boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        if boot_id.ends_with('\n') {
            boot_id.pop();
        }
        if boot_id.len() != 36 {
            return Err(Error::InvalidJournal);
        }
        Ok(Self {
            db,
            epoch,
            boot_id,
            lock,
        })
    }

    pub(super) fn epoch(&self) -> i64 {
        self.epoch
    }

    pub(super) fn creator_guard(&self) -> io::Result<File> {
        self.lock.try_clone()
    }

    pub(super) fn advance_epoch(&mut self, epoch: i64) -> rusqlite::Result<()> {
        if epoch < self.epoch {
            return Err(rusqlite::Error::InvalidQuery);
        }
        if epoch > self.epoch {
            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_one(tx.execute(
                "UPDATE binding SET owner_epoch = ?1 WHERE singleton = 1 AND owner_epoch = ?2",
                params![epoch, self.epoch],
            )?)?;
            tx.commit()?;
            self.epoch = epoch;
        }
        Ok(())
    }

    /// The caller excludes surviving helpers and all accepted native workers.
    pub(super) fn recover_interrupted(&mut self) -> rusqlite::Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let code = FailureCode::RecoveryPending as u8;
        quarantine_legacy_prepare(&tx, None)?;
        tx.execute(
            "UPDATE prepare_progress SET failure = ?1 WHERE step < 11 AND failure IS NULL",
            [code],
        )?;
        tx.execute(
            "INSERT INTO remove_progress (instance, step, failure)
             SELECT i.instance, 0, ?1 FROM instances i LEFT JOIN remove_progress r USING(instance)
             WHERE i.state = 3 AND i.remove_epoch IS NOT NULL AND r.instance IS NULL",
            [code],
        )?;
        tx.execute(
            "UPDATE remove_progress SET failure = ?1 WHERE failure IS NULL
             AND instance IN (SELECT instance FROM instances WHERE state = 3)",
            [code],
        )?;
        tx.commit()
    }

    pub(super) fn audit_page(
        &self,
        after: Option<InstanceId>,
    ) -> rusqlite::Result<[Option<InstanceId>; AUDIT_PAGE_SIZE]> {
        let mut statement = self.db.prepare_cached(
            "SELECT instance FROM instances WHERE instance > ?1 AND state <> 4
             ORDER BY instance LIMIT ?2",
        )?;
        let mut rows =
            statement.query(params![after.map_or([0; 16], |id| id.0), AUDIT_PAGE_SIZE])?;
        let mut page = [None; AUDIT_PAGE_SIZE];
        for slot in &mut page {
            let Some(row) = rows.next()? else { break };
            *slot = Some(InstanceId(row.get(0)?));
        }
        Ok(page)
    }

    pub(super) fn audit_image_owner(
        &self,
        inode: u64,
        device: LoopId,
    ) -> rusqlite::Result<Option<InstanceId>> {
        let mut statement = self.db.prepare_cached(
            "SELECT i.instance FROM instances i JOIN prepare_progress p USING(instance)
             WHERE i.image_inode = ?1 AND i.loop_major = ?2 AND i.loop_minor = ?3
             AND p.boot_id = ?4 AND i.state <> 4 LIMIT 2",
        )?;
        let mut rows = statement.query(params![inode, device.major, device.minor, self.boot_id])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let owner = InstanceId(row.get(0)?);
        if rows.next()?.is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(Some(owner))
    }

    pub(super) fn record(&self, instance: InstanceId) -> rusqlite::Result<Option<Record>> {
        self.db
            .prepare_cached(
                "SELECT i.state, i.prepare_epoch, i.prepare_seq,
                        i.remove_epoch, i.remove_seq,
                        i.image_inode, i.image_birth_seconds, i.image_birth_nanos, i.filesystem_uuid,
                        CASE WHEN p.boot_id = ?2 THEN i.mount_namespace END,
                        CASE WHEN p.boot_id = ?2 THEN i.mount_id END,
                        CASE WHEN p.boot_id = ?2 THEN i.loop_major END,
                        CASE WHEN p.boot_id = ?2 THEN i.loop_minor END,
                        p.step, r.step, m.inode, m.birth_seconds, m.birth_nanos,
                        i.prepare_epoch IS NOT NULL AND i.state IN (1, 3)
                            AND (p.step IS NULL OR (p.step < 11 AND p.failure IS NULL)),
                        i.remove_epoch IS NOT NULL AND i.state = 3 AND r.failure IS NULL
                 FROM instances i LEFT JOIN prepare_progress p USING(instance)
                 LEFT JOIN remove_progress r USING(instance)
                 LEFT JOIN mountpoints m USING(instance)
                 WHERE i.instance = ?1",
            )?
            .query_row(params![instance.0.as_slice(), self.boot_id], read_record)
            .optional()
    }
}

fn read_record(row: &Row<'_>) -> rusqlite::Result<Record> {
    let state = match row.get::<_, u8>(0)? {
        1 => JournalState::Preparing,
        2 => JournalState::Prepared,
        3 => JournalState::Tombstoned,
        4 => JournalState::Removed,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    let prepare = read_mutation(row, 1)?;
    let remove = read_mutation(row, 3)?;
    let file = read_backing(row, 5)?;
    let mount = row
        .get::<_, Option<u64>>(9)?
        .map(|namespace_inode| {
            Ok::<_, rusqlite::Error>(MountId {
                namespace_inode,
                mount_id: row.get(10)?,
            })
        })
        .transpose()?;
    let loop_device = row
        .get::<_, Option<u32>>(11)?
        .map(|major| {
            Ok::<_, rusqlite::Error>(LoopId {
                major,
                minor: row.get(12)?,
            })
        })
        .transpose()?;
    Ok(Record {
        state,
        prepare,
        remove,
        file,
        mountpoint: read_backing(row, 15)?,
        filesystem_uuid: row.get(8)?,
        mount,
        loop_device,
        prepare_step: row.get(13)?,
        remove_step: row.get(14)?,
        outstanding_prepare: row.get(18)?,
        outstanding_remove: row.get(19)?,
    })
}

fn read_backing(row: &Row<'_>, at: usize) -> rusqlite::Result<Option<Backing>> {
    row.get::<_, Option<u64>>(at)?
        .map(|inode| {
            Ok(Backing {
                inode,
                birth_seconds: row.get(at + 1)?,
                birth_nanos: row.get(at + 2)?,
            })
        })
        .transpose()
}

fn read_mutation(row: &Row<'_>, at: usize) -> rusqlite::Result<Option<Mutation>> {
    row.get::<_, Option<i64>>(at)?
        .map(|owner_epoch| {
            Ok(Mutation {
                owner_epoch,
                sequence: row.get(at + 1)?,
            })
        })
        .transpose()
}

fn require_one(changed: usize) -> rusqlite::Result<()> {
    if changed == 1 {
        Ok(())
    } else {
        Err(rusqlite::Error::InvalidQuery)
    }
}

fn quarantine_legacy_prepare(db: &Connection, id: Option<&[u8]>) -> rusqlite::Result<()> {
    // These rows have no boot scope or exact phase. Use only the lower
    // bound proved by durable identities, and never trust old live IDs.
    db.execute(
        "INSERT INTO prepare_progress (instance, boot_id, step, failure)
         SELECT i.instance, '00000000-0000-0000-0000-000000000000',
                CASE WHEN i.mount_id IS NOT NULL THEN 9
                     WHEN i.loop_major IS NOT NULL THEN 6
                     WHEN i.filesystem_uuid IS NOT NULL THEN 4
                     WHEN i.image_inode IS NOT NULL THEN 1 ELSE 0 END,
                ?1
         FROM (SELECT * FROM instances WHERE ?2 IS NULL
               UNION ALL SELECT * FROM instances WHERE instance = ?2) i
         LEFT JOIN prepare_progress p USING(instance)
         WHERE i.state IN (1, 3) AND i.prepare_epoch IS NOT NULL AND p.instance IS NULL",
        params![FailureCode::RecoveryPending as u8, id],
    )?;
    Ok(())
}

fn lock_directory(path: &Path) -> Result<(File, PathBuf), Error> {
    let file = open_directory(path, true)?;
    let fs_type = rustix::fs::fstatfs(&file).map_err(io::Error::from)?.f_type as u32;
    if ![
        libc::EXT4_SUPER_MAGIC as u32,
        libc::XFS_SUPER_MAGIC as u32,
        libc::BTRFS_SUPER_MAGIC as u32,
    ]
    .contains(&fs_type)
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "workspace journal requires a supported local persistent filesystem",
        )
        .into());
    }
    match file.try_lock() {
        Ok(()) => (),
        Err(TryLockError::WouldBlock) => return Err(Error::OwnerActive),
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }
    // SQLite needs a named directory for WAL and shared-memory sidecars. The
    // held directory and its administrator-owned path are checked before use.
    let path = fs::canonicalize(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    Ok((file, path))
}

fn private_file(path: &Path) -> Result<bool, Error> {
    match fs::symlink_metadata(path) {
        Ok(meta)
            if meta.is_file()
                && meta.uid() == 0
                && meta.mode() & 0o077 == 0
                && meta.nlink() == 1 =>
        {
            Ok(true)
        }
        Ok(_) => Err(Error::InvalidJournal),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn connect(file: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    db.busy_timeout(Duration::ZERO)?;
    db.pragma_update(None, "trusted_schema", false)?;
    db.pragma_update(None, "foreign_keys", true)?;
    db.pragma_update(None, "synchronous", "FULL")?;
    Ok(db)
}

fn require_wal(db: &Connection) -> Result<(), Error> {
    if db.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))? != "wal" {
        return Err(Error::InvalidJournal);
    }
    Ok(())
}

fn verify_schema(db: &Connection) -> Result<i64, Error> {
    let version = db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?;
    if db.pragma_query_value(None, "application_id", |row| row.get::<_, i64>(0))? != APPLICATION_ID
        || !matches!(version, 1 | 2 | VERSION)
        || db.query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))? != "ok"
        || db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'",
            [],
            |row| row.get::<_, i64>(0),
        )? != if version == VERSION { 5 } else { version + 1 }
    {
        return Err(Error::InvalidJournal);
    }
    for (introduced, name, ddl) in [
        (1, "binding", BINDING),
        (1, "instances", INSTANCES),
        (2, "prepare_progress", PREPARE_PROGRESS),
        (3, "remove_progress", REMOVE_PROGRESS),
        (3, "mountpoints", MOUNTPOINTS),
    ] {
        if introduced > version {
            break;
        }
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1 AND sql = ?2)",
            params![name, ddl],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(Error::InvalidJournal);
        }
    }
    require_wal(db)?;
    if db
        .query_row("PRAGMA foreign_key_check", [], |_| Ok(()))
        .optional()?
        .is_some()
    {
        return Err(Error::InvalidJournal);
    }
    Ok(version)
}

fn verify_records(db: &Connection, epoch: i64) -> Result<(), Error> {
    let invalid = db.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM instances i LEFT JOIN prepare_progress p USING(instance)
             LEFT JOIN remove_progress r USING(instance)
             LEFT JOIN mountpoints m USING(instance)
             WHERE i.prepare_epoch > ?1 OR i.remove_epoch > ?1
                OR (i.state IN (1, 2) AND (i.prepare_epoch IS NULL OR i.remove_epoch IS NOT NULL))
                OR ((i.prepare_epoch IS NULL) <> (i.image_bytes = 0))
                OR (i.filesystem_uuid IS NOT NULL AND i.image_inode IS NULL)
                OR (i.loop_major IS NOT NULL AND i.filesystem_uuid IS NULL)
                OR (i.mount_id IS NOT NULL AND i.loop_major IS NULL)
                OR (p.instance IS NOT NULL AND (
                       i.prepare_epoch IS NULL
                       OR (i.state = 1 AND p.step = 11) OR (i.state = 2 AND p.step <> 11)
                       OR ((p.step >= 1) <> (i.image_inode IS NOT NULL))
                       OR ((p.step >= 4) <> (i.filesystem_uuid IS NOT NULL))
                       OR ((p.step >= 6) <> (i.loop_major IS NOT NULL))
                       OR ((p.step >= 9) <> (i.mount_id IS NOT NULL))))
                OR (r.instance IS NOT NULL AND (
                       i.state NOT IN (3, 4) OR i.remove_epoch IS NULL
                       OR (i.state = 4 AND (r.step <> 5 OR r.failure IS NOT NULL))
                       OR (r.step > 0 AND i.prepare_epoch IS NOT NULL
                           AND (p.step IS NULL OR (p.step < 11 AND p.failure IS NULL)))))
                OR (m.instance IS NOT NULL AND (p.step IS NULL OR p.step < 8))
        )",
        [epoch],
        |row| row.get::<_, bool>(0),
    )?;
    if epoch <= 0 || invalid {
        return Err(Error::InvalidJournal);
    }
    Ok(())
}
