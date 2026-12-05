use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::num::NonZeroU32;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rusqlite::{Connection, Row, Transaction, TransactionBehavior, params};

use super::{InstanceId, Ledger, METADATA_SCHEMA, StoreError, random_uuid, read_metadata};
use crate::model::{
    Allocation, Bytes, CoreId, CpuId, CreateRequest, CreateToken, HostCapacity, Offer, Phase,
    Placement, PlacementError, RootfsId, WorkspacePoolId,
};

const OFFER: &str = "CREATE TABLE offer (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    ram_bytes INTEGER NOT NULL CHECK (ram_bytes >= 0),
    workspace_bytes INTEGER NOT NULL CHECK (workspace_bytes >= 0),
    cores BLOB NOT NULL,
    pool BLOB CHECK (length(pool) >= 24),
    CHECK (pool IS NOT NULL OR (ram_bytes = 0 AND workspace_bytes = 0 AND length(cores) = 0))
) STRICT";

const INSTANCES: &str = "CREATE TABLE instances (
    id BLOB PRIMARY KEY CHECK (length(id) = 16),
    token TEXT NOT NULL UNIQUE,
    rootfs_id TEXT NOT NULL,
    rootfs_generation BLOB NOT NULL CHECK (length(rootfs_generation) = 16),
    pid_limit INTEGER NOT NULL CHECK (pid_limit BETWEEN 1 AND 4294967295),
    core_count INTEGER NOT NULL CHECK (core_count > 0),
    ram_bytes INTEGER NOT NULL CHECK (ram_bytes > 0),
    workspace_bytes INTEGER NOT NULL CHECK (workspace_bytes >= 67108864 AND workspace_bytes % 4096 = 0),
    cores BLOB NOT NULL CHECK (length(cores) > 0),
    pool BLOB NOT NULL CHECK (length(pool) >= 24),
    phase TEXT NOT NULL CHECK (phase IN ('pending', 'running', 'shutting_down', 'terminated'))
) STRICT";

const HELD_CPUS: &str = "CREATE TABLE held_cpus (
    cpu INTEGER PRIMARY KEY CHECK (cpu BETWEEN 0 AND 4294967295),
    instance_id BLOB NOT NULL REFERENCES instances(id)
) STRICT";

const HELD_INDEX: &str = "CREATE INDEX held_cpus_by_instance ON held_cpus(instance_id)";

const OPERATIONS: &str = "CREATE TABLE native_operations (
    instance_id BLOB NOT NULL REFERENCES instances(id),
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch > 0),
    kind TEXT NOT NULL CHECK (kind IN ('setup', 'teardown')),
    settled INTEGER NOT NULL CHECK (settled IN (0, 1)),
    PRIMARY KEY (instance_id, sequence)
) STRICT";

pub(super) const SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "held_cpus", HELD_CPUS),
    ("index", "held_cpus_by_instance", HELD_INDEX),
    ("table", "instances", INSTANCES),
    ("table", "metadata", METADATA_SCHEMA),
    ("table", "native_operations", OPERATIONS),
    ("table", "offer", OFFER),
    ("index", "sqlite_autoindex_instances_1", ""),
    ("index", "sqlite_autoindex_instances_2", ""),
    ("index", "sqlite_autoindex_native_operations_1", ""),
];

pub(super) fn install_tables(tx: &Transaction<'_>) -> Result<(), StoreError> {
    for ddl in [OFFER, INSTANCES, HELD_CPUS, HELD_INDEX, OPERATIONS] {
        tx.execute_batch(ddl)?;
    }
    tx.execute("INSERT INTO offer VALUES (1, 0, 0, x'', NULL)", [])?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootfsGeneration(pub [u8; 16]);

/// Authoritative inputs for new admission, owned by the serialized service.
#[derive(Clone, Copy)]
pub struct ReadyHost<'a> {
    pub capacity: &'a HostCapacity,
    pub rootfs: &'a [(RootfsId, RootfsGeneration)],
    pub pid_limit: NonZeroU32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Instance {
    pub id: InstanceId,
    pub request: CreateRequest,
    pub rootfs_generation: RootfsGeneration,
    pub pid_limit: NonZeroU32,
    pub allocation: Allocation,
    pub phase: Phase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetupIntent {
    pub instance_id: InstanceId,
    pub owner_epoch: i64,
    pub sequence: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    Accepted {
        instance: Instance,
        setup: SetupIntent,
    },
    Replay(Instance),
}

impl Ledger {
    /// Resolve accepted tokens even when service admission is saturated.
    pub(crate) fn replay_create(
        &self,
        token: &CreateToken,
        request: &CreateRequest,
    ) -> Result<Option<Instance>, StoreError> {
        self.require_resolved()?;
        accepted_token(&self.connection, token, request)
    }

    /// Replace the entire offer. Allocations and the held CPU index are never edited here.
    pub fn put_offer(&mut self, expected_revision: i64, offer: &Offer) -> Result<i64, StoreError> {
        self.require_resolved()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let meta = read_metadata(&tx)?;
        if expected_revision != meta.offer_revision {
            return Err(StoreError::OfferConflict {
                current: meta.offer_revision,
            });
        }
        let revision = next_revision(meta.offer_revision)?;
        let state_revision = next_revision(meta.state_revision)?;
        let cores = encode_cores(offer.cores())?;
        let pool = offer.pool().map(encode_pool);
        tx.execute(
            "UPDATE offer SET ram_bytes = ?1, workspace_bytes = ?2, cores = ?3, pool = ?4 WHERE singleton = 1",
            params![offer.ram().get(), offer.workspace().get(), cores, pool],
        )?;
        tx.execute(
            "UPDATE metadata SET offer_revision = ?1, state_revision = ?2 WHERE singleton = 1",
            params![revision, state_revision],
        )?;
        commit(tx, &mut self.unresolved)?;
        Ok(revision)
    }

    /// Bind a new token, hold the complete allocation, and commit setup intent together.
    /// Replay returns history, never a dispatch intent. No native work is performed here.
    pub fn create(
        &mut self,
        token: &CreateToken,
        request: &CreateRequest,
        ready: Option<ReadyHost<'_>>,
    ) -> Result<CreateOutcome, StoreError> {
        self.require_resolved()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(instance) = accepted_token(&tx, token, request)? {
            return Ok(CreateOutcome::Replay(instance));
        }
        let ready = ready.ok_or(StoreError::Unready)?;
        let rootfs_generation = ready
            .rootfs
            .iter()
            .find_map(|(id, generation)| (id == request.rootfs()).then_some(*generation))
            .ok_or(StoreError::UnknownRootfs)?;
        let meta = read_metadata(&tx)?;
        let offer = read_offer(&tx)?;
        let allocation = allocate(&tx, ready.capacity, &offer, request)?;
        let revision = next_revision(meta.state_revision)?;
        let id = InstanceId(random_uuid()?);
        let setup = SetupIntent {
            instance_id: id,
            owner_epoch: meta.owner_epoch,
            sequence: 1,
        };
        tx.execute(
            "INSERT INTO instances VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'pending')",
            params![
                id.0.as_slice(),
                token.0.as_ref(),
                request.rootfs().0.as_ref(),
                rootfs_generation.0.as_slice(),
                ready.pid_limit.get(),
                request.cores(),
                request.ram().get(),
                request.workspace().get(),
                encode_cores(allocation.cores())?,
                encode_pool(allocation.pool())
            ],
        )?;
        {
            let mut insert = tx.prepare("INSERT INTO held_cpus VALUES (?1, ?2)")?;
            for cpu in allocation.cores().iter().flat_map(CoreId::siblings) {
                insert.execute(params![cpu.0, id.0.as_slice()])?;
            }
        }
        tx.execute(
            "INSERT INTO native_operations VALUES (?1, ?2, ?3, 'setup', 0)",
            params![id.0.as_slice(), setup.sequence, setup.owner_epoch],
        )?;
        tx.execute(
            "UPDATE metadata SET state_revision = ?1 WHERE singleton = 1",
            [revision],
        )?;
        commit(tx, &mut self.unresolved)?;
        Ok(CreateOutcome::Accepted {
            instance: Instance {
                id,
                request: request.clone(),
                rootfs_generation,
                pid_limit: ready.pid_limit,
                allocation,
                phase: Phase::Pending,
            },
            setup,
        })
    }
}

pub(super) fn next_revision(current: i64) -> Result<i64, StoreError> {
    current.checked_add(1).ok_or(StoreError::RevisionExhausted)
}

pub(super) fn commit(tx: Transaction<'_>, unresolved: &mut bool) -> Result<(), StoreError> {
    if let Err(error) = tx.commit() {
        *unresolved = true;
        return Err(StoreError::CommitUnresolved(error));
    }
    Ok(())
}

pub(super) fn read_offer(db: &Connection) -> Result<Offer, StoreError> {
    let mut query = db
        .prepare("SELECT ram_bytes, workspace_bytes, cores, pool FROM offer WHERE singleton = 1")?;
    let mut rows = query.query([])?;
    let row = rows.next()?.ok_or(StoreError::InvalidLedger)?;
    let ram = bytes(row.get(0)?)?;
    let workspace = bytes(row.get(1)?)?;
    let cores = decode_cores(blob(row, 2)?)?;
    if matches!(row.get_ref(3)?, rusqlite::types::ValueRef::Null) {
        if cores.is_empty() && ram == Bytes::ZERO && workspace == Bytes::ZERO {
            return Ok(Offer::empty());
        }
        return Err(StoreError::InvalidLedger);
    }
    Offer::new(cores, ram, workspace, decode_pool(blob(row, 3)?)?)
        .map_err(|_| StoreError::InvalidLedger)
}

fn allocate(
    db: &Connection,
    host: &HostCapacity,
    offer: &Offer,
    request: &CreateRequest,
) -> Result<Allocation, StoreError> {
    let mut placement = Placement::new(host, offer, request)?;
    let mut amounts = db.prepare(
        "SELECT ram_bytes, workspace_bytes, pool FROM instances WHERE phase <> 'terminated'",
    )?;
    let mut rows = amounts.query([])?;
    while let Some(row) = rows.next()? {
        let (filesystem_uuid, directory_inode, directory) = pool_parts(blob(row, 2)?)?;
        let pool = placement.pool();
        if filesystem_uuid != pool.filesystem_uuid
            || directory_inode != pool.directory_inode
            || directory != pool.directory.as_path()
        {
            return Err(PlacementError::WorkspacePoolMismatch.into());
        }
        placement.charge(bytes(row.get(0)?)?, bytes(row.get(1)?)?)?;
    }
    let mut cpus = db.prepare("SELECT cpu FROM held_cpus")?;
    let mut rows = cpus.query([])?;
    while let Some(row) = rows.next()? {
        placement.hold(CpuId(row.get(0)?))?;
    }
    Ok(placement.finish()?)
}

pub(super) const INSTANCE_FIELDS: &str = "id, rootfs_id, rootfs_generation, pid_limit, core_count, ram_bytes, workspace_bytes, cores, pool, phase";

fn instance_by_token(db: &Connection, token: &CreateToken) -> Result<Option<Instance>, StoreError> {
    let mut query = db.prepare(&format!(
        "SELECT {INSTANCE_FIELDS} FROM instances WHERE token = ?1"
    ))?;
    let mut rows = query.query([token.0.as_ref()])?;
    rows.next()?.map(decode_instance).transpose()
}

fn accepted_token(
    db: &Connection,
    token: &CreateToken,
    request: &CreateRequest,
) -> Result<Option<Instance>, StoreError> {
    let instance = instance_by_token(db, token)?;
    if instance
        .as_ref()
        .is_some_and(|instance| instance.request != *request)
    {
        return Err(StoreError::TokenConflict);
    }
    Ok(instance)
}

pub(super) fn decode_instance(row: &Row<'_>) -> Result<Instance, StoreError> {
    let request = CreateRequest::new(
        RootfsId(row.get::<_, String>(1)?.into_boxed_str()),
        i128::from(row.get::<_, i64>(4)?),
        i128::from(row.get::<_, i64>(5)?),
        i128::from(row.get::<_, i64>(6)?),
    )
    .map_err(|_| StoreError::InvalidLedger)?;
    let cores = decode_cores(blob(row, 7)?)?;
    if usize::try_from(request.cores()).ok() != Some(cores.len()) {
        return Err(StoreError::InvalidLedger);
    }
    let allocation = Allocation::from_ledger(
        cores,
        request.ram(),
        request.workspace(),
        decode_pool(blob(row, 8)?)?,
    )
    .map_err(|_| StoreError::InvalidLedger)?;
    let phase = decode_phase(row.get_ref(9)?)?;
    Ok(Instance {
        id: InstanceId(row.get(0)?),
        rootfs_generation: RootfsGeneration(row.get(2)?),
        pid_limit: NonZeroU32::new(row.get(3)?).ok_or(StoreError::InvalidLedger)?,
        request,
        allocation,
        phase,
    })
}

pub(super) fn decode_phase(value: rusqlite::types::ValueRef<'_>) -> Result<Phase, StoreError> {
    match value.as_str().ok() {
        Some("pending") => Ok(Phase::Pending),
        Some("running") => Ok(Phase::Running),
        Some("shutting_down") => Ok(Phase::ShuttingDown),
        Some("terminated") => Ok(Phase::Terminated),
        _ => Err(StoreError::InvalidLedger),
    }
}

pub(super) fn verify_records(db: &Connection, epoch: i64) -> Result<(), StoreError> {
    read_offer(db)?;
    let future_operation: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM native_operations WHERE owner_epoch > ?1)",
        [epoch],
        |row| row.get(0),
    )?;
    if future_operation {
        return Err(StoreError::InvalidLedger);
    }
    let mut all = db.prepare(&format!("SELECT {INSTANCE_FIELDS}, token FROM instances"))?;
    let mut cpus = db.prepare("SELECT cpu FROM held_cpus WHERE instance_id = ?1 ORDER BY cpu")?;
    let mut operations = db.prepare(
        "SELECT EXISTS (SELECT 1 FROM native_operations WHERE instance_id = ?1
         AND sequence = 1 AND kind = 'setup')
         AND (NOT ?2 OR NOT EXISTS (SELECT 1 FROM native_operations
             WHERE instance_id = ?1 AND settled = 0))",
    )?;
    let mut instances = all.query([])?;
    while let Some(row) = instances.next()? {
        // SQLite's TEXT storage class and integrity check do not imply UTF-8.
        row.get_ref("token")?
            .as_str()
            .map_err(|_| StoreError::InvalidLedger)?;
        let instance = decode_instance(row)?;
        let id = instance.id.0.as_slice();
        let terminal = instance.phase == Phase::Terminated;
        let expected = if terminal {
            BTreeSet::new()
        } else {
            instance
                .allocation
                .cores()
                .iter()
                .flat_map(CoreId::siblings)
                .copied()
                .collect()
        };
        let mut rows = cpus.query([id])?;
        for cpu in expected {
            if rows
                .next()?
                .ok_or(StoreError::InvalidLedger)?
                .get::<_, u32>(0)?
                != cpu.0
            {
                return Err(StoreError::InvalidLedger);
            }
        }
        if rows.next()?.is_some()
            || !operations.query_row(params![id, terminal], |row| row.get::<_, bool>(0))?
        {
            return Err(StoreError::InvalidLedger);
        }
    }
    Ok(())
}

fn blob<'a>(row: &'a Row<'_>, index: usize) -> Result<&'a [u8], StoreError> {
    row.get_ref(index)?
        .as_blob()
        .map_err(|_| StoreError::InvalidLedger)
}

fn bytes(value: i64) -> Result<Bytes, StoreError> {
    Bytes::new(value.into()).map_err(|_| StoreError::InvalidLedger)
}

// Schema v2 uses a concatenation of groups: package u64, die u64 (MAX means absent),
// core u32, sibling count u32, and that many u32 CPUs. All integers are little-endian.
fn encode_cores(cores: &[CoreId]) -> Result<Vec<u8>, StoreError> {
    let len = cores
        .iter()
        .try_fold(0usize, |total, core| {
            total
                .checked_add(24)?
                .checked_add(core.siblings().len().checked_mul(4)?)
        })
        .ok_or(StoreError::ResourceEncodingOverflow)?;
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| StoreError::ResourceEncodingOverflow)?;
    for core in cores {
        let (package, die, number) = core.location();
        out.extend(package.map_or(u64::MAX, u64::from).to_le_bytes());
        out.extend(die.map_or(u64::MAX, u64::from).to_le_bytes());
        out.extend(number.to_le_bytes());
        let count = u32::try_from(core.siblings().len())
            .map_err(|_| StoreError::ResourceEncodingOverflow)?;
        out.extend(count.to_le_bytes());
        for cpu in core.siblings() {
            out.extend(cpu.0.to_le_bytes());
        }
    }
    Ok(out)
}

fn take<const N: usize>(data: &mut &[u8]) -> Result<[u8; N], StoreError> {
    let (value, rest) = data
        .split_first_chunk::<N>()
        .ok_or(StoreError::InvalidLedger)?;
    *data = rest;
    Ok(*value)
}

fn label(value: u64) -> Result<Option<u32>, StoreError> {
    if value == u64::MAX {
        return Ok(None);
    }
    Ok(Some(
        value.try_into().map_err(|_| StoreError::InvalidLedger)?,
    ))
}

fn decode_cores(mut data: &[u8]) -> Result<Vec<CoreId>, StoreError> {
    let mut cores = Vec::new();
    while !data.is_empty() {
        let package = label(u64::from_le_bytes(take(&mut data)?))?;
        let die = label(u64::from_le_bytes(take(&mut data)?))?;
        let number = u32::from_le_bytes(take(&mut data)?);
        let count = u32::from_le_bytes(take(&mut data)?) as usize;
        if count == 0 || count > data.len() / 4 {
            return Err(StoreError::InvalidLedger);
        }
        let (payload, rest) = data.split_at(count * 4);
        data = rest;
        let siblings: Vec<_> = payload
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&cpu| CpuId(u32::from_le_bytes(cpu)))
            .collect();
        if !siblings.is_sorted() {
            return Err(StoreError::InvalidLedger);
        }
        let core =
            CoreId::new(package, die, number, siblings).map_err(|_| StoreError::InvalidLedger)?;
        if cores.last().is_some_and(|last| last >= &core) {
            return Err(StoreError::InvalidLedger);
        }
        cores.push(core);
    }
    Ok(cores)
}

pub(super) fn encode_pool(pool: &WorkspacePoolId) -> Vec<u8> {
    let path = pool.directory.as_os_str().as_encoded_bytes();
    let mut bytes = Vec::with_capacity(24 + path.len());
    bytes.extend(pool.filesystem_uuid);
    bytes.extend(pool.directory_inode.to_le_bytes());
    bytes.extend_from_slice(path);
    bytes
}

fn decode_pool(data: &[u8]) -> Result<WorkspacePoolId, StoreError> {
    let (filesystem_uuid, directory_inode, directory) = pool_parts(data)?;
    Ok(WorkspacePoolId {
        filesystem_uuid,
        directory_inode,
        directory: directory.to_path_buf(),
    })
}

fn pool_parts(mut data: &[u8]) -> Result<([u8; 16], u64, &Path), StoreError> {
    let filesystem_uuid = take(&mut data)?;
    let directory_inode = u64::from_le_bytes(take(&mut data)?);
    Ok((
        filesystem_uuid,
        directory_inode,
        Path::new(OsStr::from_bytes(data)),
    ))
}
