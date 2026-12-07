use std::num::NonZeroU32;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::admission::{INSTANCE_FIELDS, commit, decode_instance, next_revision};
use super::{
    Instance, InstanceId, Ledger, RootfsGeneration, SetupIntent, StoreError, read_metadata,
};
use crate::model::{
    Allocation, Phase,
    lifecycle::{LifecycleEvent, transition_phase},
};
use crate::protocol::init;

/// Reconciliation settles an old operation without a member cleanup report.
/// This reserved receipt never contributes to `cleanup_error`.
const FENCED_CLEANUP: &str = "prior owner fenced; resource absence not established";

const DIAGNOSTICS: &str = "CREATE TABLE instance_diagnostics (
    instance_id BLOB PRIMARY KEY REFERENCES instances(id),
    startup_error TEXT,
    cleanup_error TEXT
) STRICT";
const RESULTS: &str = "CREATE TABLE operation_results (
    instance_id BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('ready', 'failed', 'cancelled', 'removed')),
    cgroup BLOB CHECK (length(cgroup) = 16),
    workspace BLOB CHECK (length(workspace) = 16),
    error TEXT,
    PRIMARY KEY (instance_id, sequence),
    FOREIGN KEY (instance_id, sequence) REFERENCES native_operations(instance_id, sequence)
) STRICT";

pub(super) const SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "instance_diagnostics", DIAGNOSTICS),
    ("table", "operation_results", RESULTS),
    ("index", "sqlite_autoindex_instance_diagnostics_1", ""),
    ("index", "sqlite_autoindex_operation_results_1", ""),
];

pub(super) fn install_tables(tx: &Transaction<'_>) -> Result<(), StoreError> {
    tx.execute_batch(DIAGNOSTICS)?;
    tx.execute_batch(RESULTS)?;
    Ok(())
}

/// Opaque identities reported by the trusted native owners, not paths supplied by clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceId(pub [u8; 16]);

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OwnedResources {
    pub cgroup: Option<ResourceId>,
    pub workspace: Option<ResourceId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Readiness<'a> {
    pub enforced: &'a Allocation,
    pub rootfs_generation: RootfsGeneration,
    pub pid_limit: NonZeroU32,
    pub init_instance: InstanceId,
    pub init_version: u16,
    pub init_alive: bool,
    pub limits_verified: bool,
    pub workspace_funded: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupResult<'a> {
    Ready(Readiness<'a>),
    Failed(&'a str),
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absence {
    Unknown,
    /// The owner verified removal of its resource, or confirmed it never existed.
    Verified(Option<ResourceId>),
}

impl Absence {
    fn proves(self, known: Option<ResourceId>) -> bool {
        match self {
            Self::Unknown => false,
            Self::Verified(observed) => known.is_none() || observed == known,
        }
    }

    fn identity(self) -> Option<ResourceId> {
        match self {
            Self::Unknown => None,
            Self::Verified(id) => id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupResult<'a> {
    Checked { cgroup: Absence, workspace: Absence },
    Failed(&'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CleanupIntent {
    pub instance_id: InstanceId,
    pub owner_epoch: i64,
    pub sequence: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleAction {
    None,
    /// Setup may still create resources; request settlement, not cleanup authorization.
    AwaitSetup(SetupIntent),
    /// New durable cleanup intent. Duplicates do not return this action.
    Cleanup(CleanupIntent),
    /// Not an authoritative completion. Any reported effects need separate ownership
    /// reconciliation; they do not grant release or permission to remove unknown objects.
    Stale,
}

#[derive(Debug, PartialEq, Eq)]
pub struct InstanceStatus {
    pub instance: Instance,
    pub resources: OwnedResources,
    pub startup_error: Option<String>,
    pub cleanup_error: Option<String>,
    /// A new teardown intent is outstanding after the retained cleanup error.
    pub cleanup_retry_pending: bool,
}

impl Ledger {
    pub(crate) fn held_after(
        &self,
        after: Option<InstanceId>,
    ) -> Result<(Option<Instance>, bool), StoreError> {
        self.require_resolved()?;
        // Every nonterminal instance holds CPUs until its allocation is released.
        // Seek on that index so terminal history does not slow down inspection.
        let mut stmt = self.connection.prepare(&format!(
            "SELECT {INSTANCE_FIELDS} FROM instances
             WHERE id IN (
                 SELECT DISTINCT instance_id FROM held_cpus WHERE instance_id > ?1
                 ORDER BY instance_id LIMIT 2
             ) AND phase <> 'terminated' ORDER BY id"
        ))?;
        // The empty blob sorts before every fixed-length instance ID.
        let cursor = after.as_ref().map(|id| id.0.as_slice()).unwrap_or_default();
        let mut rows = stmt.query([cursor])?;
        let Some(row) = rows.next()? else {
            return Ok((None, false));
        };
        let held = decode_instance(row)?;
        Ok((Some(held), rows.next()?.is_some()))
    }

    pub fn describe_instance(&self, id: InstanceId) -> Result<InstanceStatus, StoreError> {
        self.require_resolved()?;
        let instance = load_instance(&self.connection, id)?;
        let (startup_error, cleanup_error): (Option<String>, Option<String>) = self.connection.query_row(
            "SELECT startup_error, cleanup_error FROM instance_diagnostics WHERE instance_id = ?1",
            [id.0.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?.unwrap_or_default();
        let cleanup_retry_pending = instance.phase == Phase::ShuttingDown
            && cleanup_error.is_some()
            && latest_cleanup(&self.connection, id)?.is_some_and(|(_, _, settled)| !settled);
        Ok(InstanceStatus {
            instance,
            startup_error,
            cleanup_error,
            cleanup_retry_pending,
            resources: setup_resources(&self.connection, id)?,
        })
    }

    pub fn terminate(&mut self, id: InstanceId) -> Result<LifecycleAction, StoreError> {
        self.require_resolved()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let phase = load_phase(&tx, id)?.ok_or(StoreError::InstanceNotFound)?;
        if phase == Phase::Terminated {
            return Ok(LifecycleAction::None);
        }
        let meta = read_metadata(&tx)?;
        let next = transition_phase(phase, LifecycleEvent::Stop);
        let action = plan_cleanup(&tx, id, meta.owner_epoch)?;
        if next == phase && !matches!(action, LifecycleAction::Cleanup(_)) {
            return Ok(action);
        }
        finish(tx, &mut self.unresolved, id, next, meta.state_revision)?;
        Ok(action)
    }

    /// The source must be the current init supervisor, not a command's exit status.
    pub fn init_lost(
        &mut self,
        id: InstanceId,
        source: SetupIntent,
        error: &str,
    ) -> Result<LifecycleAction, StoreError> {
        self.require_resolved()?;
        if source.instance_id != id {
            return Ok(LifecycleAction::Stale);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let meta = read_metadata(&tx)?;
        if source.owner_epoch != meta.owner_epoch || setup_state(&tx, source)?.is_none() {
            return Ok(LifecycleAction::Stale);
        }
        let phase = load_phase(&tx, id)?.ok_or(StoreError::InvalidLedger)?;
        let next = transition_phase(phase, LifecycleEvent::Stop);
        if next == phase {
            return Ok(LifecycleAction::None);
        }
        record_startup_error(&tx, id, error)?;
        let action = plan_cleanup(&tx, id, meta.owner_epoch)?;
        finish(tx, &mut self.unresolved, id, next, meta.state_revision)?;
        Ok(action)
    }

    /// A setup result reports both creator settlement and any positively identified effects.
    pub fn setup_finished(
        &mut self,
        id: InstanceId,
        source: SetupIntent,
        result: SetupResult<'_>,
        resources: OwnedResources,
    ) -> Result<LifecycleAction, StoreError> {
        self.setup_finished_observed(id, source, resources, || result)
    }

    /// Evaluate live init evidence at the transaction's ordering point.
    pub(crate) fn setup_finished_observed<'a>(
        &mut self,
        id: InstanceId,
        source: SetupIntent,
        resources: OwnedResources,
        result: impl FnOnce() -> SetupResult<'a>,
    ) -> Result<LifecycleAction, StoreError> {
        self.require_resolved()?;
        if source.instance_id != id {
            return Ok(LifecycleAction::Stale);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let meta = read_metadata(&tx)?;
        if source.owner_epoch != meta.owner_epoch {
            return Ok(LifecycleAction::Stale);
        }
        let Some(settled) = setup_state(&tx, source)? else {
            return Ok(LifecycleAction::Stale);
        };
        if settled {
            return Ok(if setup_resources(&tx, id)? == resources {
                LifecycleAction::None
            } else {
                LifecycleAction::Stale
            });
        }
        let phase = load_phase(&tx, id)?.ok_or(StoreError::InvalidLedger)?;
        let (outcome, error) = match result() {
            SetupResult::Ready(evidence) if verified_readiness(&tx, id, evidence, resources)? => {
                ("ready", None)
            }
            SetupResult::Ready(_) => (
                "failed",
                Some(
                    "setup did not establish verified limits, funded workspace and live matching init",
                ),
            ),
            SetupResult::Failed(error) => ("failed", Some(error)),
            SetupResult::Cancelled => (
                "cancelled",
                (phase == Phase::Pending).then_some("setup cancelled before readiness"),
            ),
        };
        let next = transition_phase(
            phase,
            LifecycleEvent::SetupSettled {
                ready_verified: outcome == "ready",
            },
        );
        settle(&tx, id, source.sequence, outcome, resources, error)?;
        if let Some(error) = error {
            record_startup_error(&tx, id, error)?;
        }
        let action = if next == Phase::ShuttingDown {
            plan_cleanup(&tx, id, meta.owner_epoch)?
        } else {
            LifecycleAction::None
        };
        finish(tx, &mut self.unresolved, id, next, meta.state_revision)?;
        Ok(action)
    }

    pub fn cleanup_finished(
        &mut self,
        id: InstanceId,
        source: CleanupIntent,
        result: CleanupResult<'_>,
    ) -> Result<LifecycleAction, StoreError> {
        self.require_resolved()?;
        if source.instance_id != id {
            return Ok(LifecycleAction::Stale);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let meta = read_metadata(&tx)?;
        let Some((sequence, epoch, settled)) = latest_cleanup(&tx, id)? else {
            return Ok(LifecycleAction::Stale);
        };
        if source.owner_epoch != meta.owner_epoch
            || source.owner_epoch != epoch
            || source.sequence != sequence
        {
            return Ok(LifecycleAction::Stale);
        }
        if settled {
            return Ok(LifecycleAction::None);
        }
        let phase = load_phase(&tx, id)?.ok_or(StoreError::InvalidLedger)?;
        if phase != Phase::ShuttingDown {
            return Err(StoreError::InvalidLedger);
        }
        let other_creator: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM native_operations WHERE instance_id = ?1 AND sequence <> ?2 AND settled = 0)",
            params![id.0.as_slice(), sequence], |r| r.get(0),
        )?;
        let (resources, error) = match result {
            CleanupResult::Failed(FENCED_CLEANUP) => (
                OwnedResources::default(),
                Some("member cleanup: prior owner fenced; resource absence not established"),
            ),
            CleanupResult::Failed(error) => (OwnedResources::default(), Some(error)),
            CleanupResult::Checked { cgroup, workspace } => {
                let known = setup_resources(&tx, id)?;
                let error = if other_creator {
                    Some("native creator is not settled")
                } else if !cgroup.proves(known.cgroup) {
                    Some("cgroup absence not verified for owned identity")
                } else if !workspace.proves(known.workspace) {
                    Some("workspace absence not verified for owned identity")
                } else {
                    None
                };
                (
                    OwnedResources {
                        cgroup: cgroup.identity(),
                        workspace: workspace.identity(),
                    },
                    error,
                )
            }
        };
        let next = transition_phase(
            phase,
            LifecycleEvent::CleanupSettled {
                creators_settled: !other_creator,
                absence_verified: error.is_none(),
            },
        );
        let released = next == Phase::Terminated;
        settle(
            &tx,
            id,
            sequence,
            if released { "removed" } else { "failed" },
            resources,
            error,
        )?;
        if released {
            tx.execute(
                "DELETE FROM held_cpus WHERE instance_id = ?1",
                [id.0.as_slice()],
            )?;
        } else if let Some(error) = error {
            tx.execute(
                "INSERT INTO instance_diagnostics(instance_id, cleanup_error) VALUES (?1, ?2)
                 ON CONFLICT(instance_id) DO UPDATE SET cleanup_error = excluded.cleanup_error",
                params![id.0.as_slice(), error],
            )?;
        }
        finish(tx, &mut self.unresolved, id, next, meta.state_revision)?;
        Ok(LifecycleAction::None)
    }

    /// Snapshot only held rows for the native startup audit; terminal rows
    /// can never legitimize a positive native observation.
    pub(crate) fn recovery_resources(
        &self,
        pool: &crate::model::WorkspacePoolId,
    ) -> Result<std::collections::BTreeMap<[u8; 16], OwnedResources>, StoreError> {
        self.require_resolved()?;
        let pool = super::admission::encode_pool(pool);
        let mut stmt = self.connection.prepare(
            "SELECT i.id, i.pool, r.cgroup, r.workspace FROM instances i
             LEFT JOIN operation_results r ON r.instance_id = i.id AND r.sequence = 1
             WHERE i.phase != 'terminated'",
        )?;
        let mut rows = stmt.query([])?;
        let mut held = std::collections::BTreeMap::new();
        while let Some(row) = rows.next()? {
            if row.get_ref(1)?.as_blob().ok() != Some(pool.as_slice()) {
                return Err(StoreError::UnboundResources);
            }
            held.insert(
                row.get(0)?,
                OwnedResources {
                    cgroup: row.get::<_, Option<[u8; 16]>>(2)?.map(ResourceId),
                    workspace: row.get::<_, Option<[u8; 16]>>(3)?.map(ResourceId),
                },
            );
        }
        Ok(held)
    }

    /// Apply a verified native owner fence. Settlement here means old creators
    /// cannot continue; it is never evidence that their resources are absent.
    pub(crate) fn reconcile_epoch(
        &mut self,
        epoch: i64,
        inventory: &[InstanceId],
    ) -> Result<(), StoreError> {
        self.require_resolved()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let meta = read_metadata(&tx)?;
        if meta.owner_epoch != epoch {
            return Err(StoreError::InvalidLedger);
        }
        for &id in inventory {
            if matches!(load_phase(&tx, id)?, None | Some(Phase::Terminated)) {
                return Err(StoreError::UnboundResources);
            }
        }
        let completed = tx.execute(
            "INSERT INTO operation_results (instance_id, sequence, outcome, error)
             SELECT instance_id, sequence, CASE kind WHEN 'setup' THEN 'cancelled' ELSE 'failed' END,
                    ?2
             FROM native_operations WHERE settled = 0 AND owner_epoch < ?1",
            params![epoch, FENCED_CLEANUP],
        )?;
        if completed > 0 {
            tx.execute(
                "UPDATE native_operations SET settled = 1 WHERE settled = 0 AND owner_epoch < ?1",
                [epoch],
            )?;
        }
        tx.execute(
            "INSERT INTO instance_diagnostics(instance_id, startup_error)
             SELECT id, 'member restarted; awaiting native reconciliation'
             FROM instances WHERE phase IN ('pending', 'running')
             ON CONFLICT(instance_id) DO UPDATE SET startup_error =
                coalesce(startup_error, excluded.startup_error)",
            [],
        )?;
        let changed = tx.execute(
            "UPDATE instances SET phase = 'shutting_down' WHERE phase IN ('pending', 'running')",
            [],
        )?;
        if completed == 0 && changed == 0 {
            return Ok(());
        }
        tx.execute(
            "UPDATE metadata SET state_revision = ?1 WHERE singleton = 1",
            [next_revision(meta.state_revision)?],
        )?;
        commit(tx, &mut self.unresolved)
    }

    /// Only rows from before this epoch with no current operation qualify for
    /// their first reconciliation attempt. Failed attempts require explicit retry.
    pub(crate) fn next_recovery(&self, epoch: i64) -> Result<Option<InstanceId>, StoreError> {
        self.require_resolved()?;
        Ok(self.connection.query_row(
            "SELECT i.id FROM instances i WHERE i.phase = 'shutting_down'
             AND NOT EXISTS (SELECT 1 FROM native_operations n WHERE n.instance_id = i.id AND n.owner_epoch >= ?1)
             ORDER BY i.id LIMIT 1",
            [epoch],
            |r| r.get(0).map(InstanceId),
        ).optional()?)
    }
}

fn load_instance(db: &Connection, id: InstanceId) -> Result<Instance, StoreError> {
    let mut stmt = db.prepare(&format!(
        "SELECT {INSTANCE_FIELDS} FROM instances WHERE id = ?1"
    ))?;
    let mut rows = stmt.query([id.0.as_slice()])?;
    decode_instance(rows.next()?.ok_or(StoreError::InstanceNotFound)?)
}

fn verified_readiness(
    db: &Connection,
    id: InstanceId,
    evidence: Readiness<'_>,
    resources: OwnedResources,
) -> Result<bool, StoreError> {
    if evidence.init_instance != id
        || evidence.init_version != init::VERSION
        || !evidence.init_alive
        || !evidence.limits_verified
        || !evidence.workspace_funded
        || resources.cgroup.is_none()
        || resources.workspace.is_none()
    {
        return Ok(false);
    }
    let instance = load_instance(db, id)?;
    Ok(evidence.enforced == &instance.allocation
        && evidence.rootfs_generation == instance.rootfs_generation
        && evidence.pid_limit == instance.pid_limit)
}

fn load_phase(db: &Connection, id: InstanceId) -> Result<Option<Phase>, StoreError> {
    let mut stmt = db.prepare("SELECT phase FROM instances WHERE id = ?1")?;
    let mut rows = stmt.query([id.0.as_slice()])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    Ok(Some(super::admission::decode_phase(row.get_ref(0)?)?))
}

fn setup_state(db: &Connection, source: SetupIntent) -> Result<Option<bool>, StoreError> {
    Ok(db.query_row(
        "SELECT settled FROM native_operations WHERE instance_id = ?1 AND sequence = ?2 AND owner_epoch = ?3 AND kind = 'setup'",
        params![source.instance_id.0.as_slice(), source.sequence, source.owner_epoch], |r| r.get(0),
    ).optional()?)
}

fn latest_cleanup(db: &Connection, id: InstanceId) -> Result<Option<(i64, i64, bool)>, StoreError> {
    Ok(db.query_row(
        "SELECT sequence, owner_epoch, settled FROM native_operations WHERE instance_id = ?1 AND kind = 'teardown' ORDER BY sequence DESC LIMIT 1",
        [id.0.as_slice()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?)
}

fn setup_resources(db: &Connection, id: InstanceId) -> Result<OwnedResources, StoreError> {
    Ok(db.query_row(
        "SELECT r.cgroup, r.workspace FROM operation_results r JOIN native_operations n USING(instance_id, sequence)
         WHERE r.instance_id = ?1 AND n.kind = 'setup' ORDER BY r.sequence DESC LIMIT 1",
        [id.0.as_slice()], |r| Ok(OwnedResources {
            cgroup: r.get::<_, Option<[u8; 16]>>(0)?.map(ResourceId),
            workspace: r.get::<_, Option<[u8; 16]>>(1)?.map(ResourceId),
        }),
    ).optional()?.unwrap_or_default())
}

fn plan_cleanup(
    tx: &Transaction<'_>,
    id: InstanceId,
    epoch: i64,
) -> Result<LifecycleAction, StoreError> {
    if let Some((owner_epoch, sequence, kind)) = tx.query_row(
        "SELECT owner_epoch, sequence, kind FROM native_operations WHERE instance_id = ?1 AND settled = 0 ORDER BY sequence LIMIT 1",
        [id.0.as_slice()], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get_ref(2)?.as_str().ok() == Some("setup"))),
    ).optional()? {
        return Ok(if owner_epoch == epoch && kind {
            LifecycleAction::AwaitSetup(SetupIntent { instance_id: id, owner_epoch, sequence })
        } else { LifecycleAction::None });
    }
    let previous: i64 = tx.query_row(
        "SELECT max(sequence) FROM native_operations WHERE instance_id = ?1",
        [id.0.as_slice()],
        |r| r.get(0),
    )?;
    let sequence = previous
        .checked_add(1)
        .ok_or(StoreError::OperationExhausted)?;
    tx.execute(
        "INSERT INTO native_operations VALUES (?1, ?2, ?3, 'teardown', 0)",
        params![id.0.as_slice(), sequence, epoch],
    )?;
    Ok(LifecycleAction::Cleanup(CleanupIntent {
        instance_id: id,
        owner_epoch: epoch,
        sequence,
    }))
}

fn settle(
    tx: &Transaction<'_>,
    id: InstanceId,
    sequence: i64,
    outcome: &str,
    resources: OwnedResources,
    error: Option<&str>,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO operation_results VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            id.0.as_slice(),
            sequence,
            outcome,
            resources.cgroup.as_ref().map(|id| id.0.as_slice()),
            resources.workspace.as_ref().map(|id| id.0.as_slice()),
            error
        ],
    )?;
    if tx.execute("UPDATE native_operations SET settled = 1 WHERE instance_id = ?1 AND sequence = ?2 AND settled = 0", params![id.0.as_slice(), sequence])? != 1 {
        return Err(StoreError::InvalidLedger);
    }
    Ok(())
}

fn record_startup_error(
    tx: &Transaction<'_>,
    id: InstanceId,
    error: &str,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO instance_diagnostics(instance_id, startup_error) VALUES (?1, ?2)
         ON CONFLICT(instance_id) DO UPDATE SET startup_error = coalesce(startup_error, excluded.startup_error)",
        params![id.0.as_slice(), error],
    )?;
    Ok(())
}

fn finish(
    tx: Transaction<'_>,
    unresolved: &mut bool,
    id: InstanceId,
    phase: Phase,
    revision: i64,
) -> Result<(), StoreError> {
    let phase = match phase {
        Phase::Pending => "pending",
        Phase::Running => "running",
        Phase::ShuttingDown => "shutting_down",
        Phase::Terminated => "terminated",
    };
    tx.execute(
        "UPDATE instances SET phase = ?1 WHERE id = ?2",
        params![phase, id.0.as_slice()],
    )?;
    tx.execute(
        "UPDATE metadata SET state_revision = ?1 WHERE singleton = 1",
        [next_revision(revision)?],
    )?;
    commit(tx, unresolved)
}

pub(super) fn verify_records(db: &Connection) -> Result<(), StoreError> {
    // Release is the last operation, from an owner no older than any predecessor.
    // Sequence one is the only setup, so it is also the source of known identities.
    // Committing any teardown intent also commits leaving Pending or Running, and
    // settling a setup commits leaving Pending in the same transaction. A teardown
    // waits for setup settlement, and a repeated Terminate joins the outstanding
    // teardown instead of adding another. A successor operation is therefore only
    // inserted with max(sequence)+1 after its predecessor settled, so any
    // outstanding operation is the last one and nothing follows it. Sequences are
    // contiguous from one, and an operation never records an older owner epoch
    // than its predecessor.
    let inconsistent: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM native_operations n LEFT JOIN operation_results r USING(instance_id, sequence)
             WHERE n.settled <> (r.sequence IS NOT NULL)
             OR (n.kind = 'setup') <> (n.sequence = 1)
             OR (n.kind = 'setup' AND r.outcome = 'removed')
             OR (r.outcome = 'ready' AND (r.cgroup IS NULL OR r.workspace IS NULL))
             OR (n.kind = 'teardown' AND r.outcome NOT IN ('failed', 'removed'))
             OR (r.outcome = 'removed' AND (r.error IS NOT NULL
                 OR EXISTS (SELECT 1 FROM native_operations other WHERE other.instance_id = n.instance_id
                     AND (other.sequence > n.sequence OR other.owner_epoch > n.owner_epoch)))))
         OR EXISTS (SELECT 1 FROM instances i WHERE
             (i.phase = 'terminated' AND NOT EXISTS (SELECT 1 FROM operation_results r WHERE r.instance_id = i.id AND r.outcome = 'removed'))
             OR (i.phase <> 'terminated' AND EXISTS (SELECT 1 FROM operation_results r WHERE r.instance_id = i.id AND r.outcome = 'removed'))
             OR (i.phase IN ('pending', 'running') AND EXISTS (SELECT 1 FROM native_operations n WHERE n.instance_id = i.id AND n.kind = 'teardown'))
             OR (i.phase = 'pending' AND EXISTS (SELECT 1 FROM operation_results r WHERE r.instance_id = i.id))
             OR EXISTS (SELECT 1 FROM native_operations u JOIN native_operations later
                 ON later.instance_id = u.instance_id AND later.sequence > u.sequence
                 WHERE u.instance_id = i.id AND u.settled = 0)
             OR (SELECT count(*) FROM native_operations n WHERE n.instance_id = i.id)
                 <> (SELECT coalesce(max(n.sequence), 0) FROM native_operations n WHERE n.instance_id = i.id)
             OR EXISTS (SELECT 1 FROM native_operations earlier JOIN native_operations later
                 ON later.instance_id = earlier.instance_id AND later.sequence > earlier.sequence
                 WHERE earlier.instance_id = i.id AND later.owner_epoch < earlier.owner_epoch)
             OR (i.phase = 'running' AND NOT EXISTS (SELECT 1 FROM operation_results r WHERE r.instance_id = i.id AND r.outcome = 'ready' AND r.cgroup IS NOT NULL AND r.workspace IS NOT NULL)))",
        [], |r| r.get(0),
    )?;
    if inconsistent {
        return Err(StoreError::InvalidLedger);
    }
    // A failed setup always commits its first teardown intent and its startup
    // diagnostic in the same transaction. Deleting either leaves a state this
    // writer cannot produce.
    let failed_setup_diagnosis: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM native_operations n
             JOIN operation_results r USING(instance_id, sequence)
             WHERE n.kind = 'setup' AND r.outcome = 'failed'
               AND (NOT EXISTS (SELECT 1 FROM native_operations t
                        WHERE t.instance_id = n.instance_id AND t.kind = 'teardown')
                 OR NOT EXISTS (SELECT 1 FROM instance_diagnostics d
                        WHERE d.instance_id = n.instance_id AND d.startup_error IS NOT NULL)))",
        [],
        |row| row.get(0),
    )?;
    if failed_setup_diagnosis {
        return Err(StoreError::InvalidLedger);
    }
    let mut releases = db.prepare(
        "SELECT setup.cgroup, setup.workspace, removed.cgroup, removed.workspace
         FROM operation_results removed
         JOIN operation_results setup ON setup.instance_id = removed.instance_id AND setup.sequence = 1
         WHERE removed.outcome = 'removed'",
    )?;
    let mut rows = releases.query([])?;
    while let Some(row) = rows.next()? {
        // A valid 'removed' result records verified absence, including NULL for
        // never-created resources. Apply the same rule as a live completion.
        let proves = |observed: usize, known: usize| -> rusqlite::Result<bool> {
            let observed = row.get::<_, Option<[u8; 16]>>(observed)?.map(ResourceId);
            let known = row.get::<_, Option<[u8; 16]>>(known)?.map(ResourceId);
            Ok(Absence::Verified(observed).proves(known))
        };
        if !proves(2, 0)? || !proves(3, 1)? {
            return Err(StoreError::InvalidLedger);
        }
    }
    let mut diagnostics = db.prepare("SELECT startup_error, cleanup_error FROM instance_diagnostics UNION ALL SELECT error, NULL FROM operation_results")?;
    let mut rows = diagnostics.query([])?;
    while let Some(row) = rows.next()? {
        for column in 0..2 {
            let text = row.get_ref(column)?;
            if !matches!(text, rusqlite::types::ValueRef::Null) && text.as_str().is_err() {
                return Err(StoreError::InvalidLedger);
            }
        }
    }
    // Reconciliation never changes the member diagnostic. Compare it to the
    // latest real cleanup failure, ignoring any number of later fence receipts.
    let inconsistent_cleanup: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM instances i
             LEFT JOIN instance_diagnostics d ON d.instance_id = i.id
             WHERE d.cleanup_error IS NOT (
                 SELECT r.error FROM native_operations n
                 JOIN operation_results r USING(instance_id, sequence)
                 WHERE n.instance_id = i.id AND n.kind = 'teardown' AND r.outcome = 'failed'
                   AND r.error IS NOT ?1
                 ORDER BY n.sequence DESC LIMIT 1))",
        [FENCED_CLEANUP],
        |row| row.get(0),
    )?;
    if inconsistent_cleanup {
        return Err(StoreError::InvalidLedger);
    }
    Ok(())
}
