//! Serial journal decisions, with bounded native work outside the journal lock.

use std::fs::File;
use std::io;
use std::sync::{Mutex, MutexGuard};
use std::time::Instant;

use swactor_engine::EngineHandle;

use super::inventory::{AuditName, FormatContext, Native};
use super::journal::{Journal, PrepareAdmission, RemoveAdmission};
use super::{PREPARES, REMOVALS, RPC_BUDGET, Settings};
use crate::model::{Bytes, InstanceId, StoreId};
use crate::protocol::workspace::{
    AUDIT_PAGE_SIZE, AuditEntry, AuditPage, Failure, FailureCode, Inventory, JournalState,
    Mutation, PoolId, PoolProbe, Reply, ReplyOp, Request, RequestOp,
};

pub(super) struct Owner {
    store: StoreId,
    member: u32,
    floor: Bytes,
    administrative_limit: Bytes,
    creator_guard: File,
    decisions: Mutex<Decisions>,
    native: Native,
}

struct Decisions {
    journal: Journal,
    preparing: [Option<InstanceId>; PREPARES],
    removing: [Option<InstanceId>; REMOVALS],
    draining: bool,
    epoch_uncertain: bool,
    audit_cursor: Option<(Mutation, Option<InstanceId>)>,
}

enum Active {
    Prepare,
    Remove,
}

impl Decisions {
    fn require_epoch(&self, epoch: i64, mutation: bool) -> Result<(), FailureCode> {
        if self.epoch_uncertain {
            Err(FailureCode::RecoveryPending)
        } else if epoch != self.journal.epoch() {
            Err(FailureCode::StaleEpoch)
        } else if mutation && self.draining {
            Err(FailureCode::RecoveryPending)
        } else {
            Ok(())
        }
    }
}

struct Lease<'a> {
    owner: &'a Owner,
    operation: Active,
    slot: usize,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Ok(mut decisions) = self.owner.lock() {
            match self.operation {
                Active::Prepare => decisions.preparing[self.slot] = None,
                Active::Remove => decisions.removing[self.slot] = None,
            }
        }
    }
}

impl Owner {
    pub(super) fn new(settings: &Settings, journal: Journal, native: Native) -> io::Result<Self> {
        let creator_guard = journal.creator_guard()?;
        Ok(Self {
            store: settings.store,
            member: settings.member_uid,
            floor: settings.host_floor,
            administrative_limit: settings.administrative_limit,
            creator_guard,
            decisions: Mutex::new(Decisions {
                journal,
                preparing: [None; PREPARES],
                removing: [None; REMOVALS],
                draining: false,
                epoch_uncertain: false,
                audit_cursor: None,
            }),
            native,
        })
    }

    pub(super) fn request(&self, request: Request, clock: &EngineHandle) -> Reply {
        let mutation = Mutation {
            owner_epoch: request.key.owner_epoch,
            sequence: request.key.sequence,
        };
        let operation = if request.key.store != self.store {
            let mismatch = Err(Failure {
                code: FailureCode::StoreMismatch,
                inventory: Inventory::default(),
            });
            match request.operation {
                RequestOp::Fence => ReplyOp::Fence(Err(FailureCode::StoreMismatch)),
                RequestOp::Inspect(id) => ReplyOp::Inspect(id, mismatch),
                RequestOp::Prepare { instance, .. } => ReplyOp::Prepare(instance, mismatch),
                RequestOp::Remove(id) | RequestOp::RemoveChecked { instance: id, .. } => {
                    ReplyOp::Remove(id, mismatch)
                }
                RequestOp::Probe { .. } => ReplyOp::Probe(Err(FailureCode::StoreMismatch)),
                RequestOp::Audit { after, .. } => ReplyOp::Audit {
                    after,
                    result: Err(FailureCode::StoreMismatch),
                },
            }
        } else {
            match request.operation {
                RequestOp::Fence => ReplyOp::Fence(self.fence(mutation)),
                RequestOp::Inspect(id) => ReplyOp::Inspect(
                    id,
                    self.inspect(id, Some(mutation.owner_epoch))
                        .map_err(|failure| *failure),
                ),
                RequestOp::Prepare {
                    instance,
                    size,
                    expected_pool,
                } => ReplyOp::Prepare(
                    instance,
                    self.prepare(instance, size, expected_pool, mutation, clock)
                        .map_err(|failure| *failure),
                ),
                RequestOp::Remove(id) => ReplyOp::Remove(
                    id,
                    self.remove(id, mutation, None).map_err(|failure| *failure),
                ),
                RequestOp::RemoveChecked {
                    instance,
                    expected_pool,
                    expected_uuid,
                } => ReplyOp::Remove(
                    instance,
                    self.remove(instance, mutation, Some((expected_pool, expected_uuid)))
                        .map_err(|failure| *failure),
                ),
                RequestOp::Probe {
                    expected_pool,
                    mount_namespace,
                } => {
                    ReplyOp::Probe(self.probe(mutation.owner_epoch, expected_pool, mount_namespace))
                }
                RequestOp::Audit {
                    expected_pool,
                    mount_namespace,
                    after,
                } => ReplyOp::Audit {
                    after,
                    result: self.audit(mutation, expected_pool, mount_namespace, after),
                },
            }
        };
        Reply {
            key: request.key,
            operation,
        }
    }

    fn probe(
        &self,
        epoch: i64,
        expected_pool: PoolId,
        mount_namespace: u64,
    ) -> Result<PoolProbe, FailureCode> {
        self.lock()?.require_epoch(epoch, true)?;
        if self.native.pool_id() != expected_pool {
            return Err(FailureCode::OwnershipMismatch);
        }
        let filesystem_ceiling = self.native.probe(mount_namespace, self.floor)?;
        self.lock()?.require_epoch(epoch, true)?;
        Ok(PoolProbe {
            pool: expected_pool,
            mount_namespace,
            administrative_limit: self.administrative_limit,
            filesystem_ceiling,
        })
    }

    fn fence(&self, mutation: Mutation) -> Result<(), FailureCode> {
        let epoch = mutation.owner_epoch;
        let mut decisions = self.lock()?;
        if decisions.epoch_uncertain {
            return Err(FailureCode::RecoveryPending);
        }
        if epoch < decisions.journal.epoch() {
            return Err(FailureCode::StaleEpoch);
        }
        // Close mutation admission in the same decision section as the durable
        // epoch update. Accepted old work keeps its lease until it has joined.
        decisions.draining = true;
        decisions.audit_cursor = None;
        if epoch > decisions.journal.epoch() && decisions.journal.advance_epoch(epoch).is_err() {
            decisions.epoch_uncertain = true;
            return Err(FailureCode::RecoveryPending);
        }
        if decisions
            .preparing
            .iter()
            .chain(&decisions.removing)
            .any(Option::is_some)
        {
            return Err(FailureCode::RecoveryPending);
        }
        decisions
            .journal
            .recover_interrupted()
            .map_err(|_| FailureCode::RecoveryPending)?;
        decisions.draining = false;
        decisions.audit_cursor = Some((mutation, None));
        Ok(())
    }

    fn audit(
        &self,
        mutation: Mutation,
        pool: PoolId,
        mount_namespace: u64,
        after: Option<InstanceId>,
    ) -> Result<AuditPage, FailureCode> {
        let deadline = Instant::now() + RPC_BUDGET;
        // A page sees no accepted native workers. Any intervening Fence,
        // Prepare or Remove invalidates the cursor under the same lock.
        let mut decisions = self.lock()?;
        decisions.require_epoch(mutation.owner_epoch, true)?;
        if decisions.audit_cursor != Some((mutation, after)) {
            return Err(FailureCode::RecoveryPending);
        }
        self.native.audit_scope(pool, mount_namespace)?;
        let mut entries = [None; AUDIT_PAGE_SIZE];
        let page = decisions
            .journal
            .audit_page(after)
            .map_err(|_| FailureCode::RecoveryPending)?;
        let mut last = after;
        for (slot, instance) in entries.iter_mut().zip(page.into_iter().flatten()) {
            if Instant::now() >= deadline {
                return Err(FailureCode::RecoveryPending);
            }
            let record = decisions
                .journal
                .record(instance)
                .map_err(|_| FailureCode::RecoveryPending)?
                .ok_or(FailureCode::RecoveryPending)?;
            let filesystem_uuid = self.native.audit_record(instance, &record)?;
            *slot = Some(AuditEntry {
                instance,
                filesystem_uuid,
            });
            last = Some(instance);
        }
        if entries[AUDIT_PAGE_SIZE - 1].is_some() {
            decisions.audit_cursor = Some((mutation, last));
        } else {
            // The terminal page proves there are no native entries missing
            // from the ordered journal inventory already sent to the member.
            self.native.audit_unbound(deadline, |name| {
                let instance = match name {
                    AuditName::Instance(instance) => instance,
                    AuditName::Backing(inode, device) => decisions
                        .journal
                        .audit_image_owner(inode, device)
                        .map_err(|_| FailureCode::RecoveryPending)?
                        .ok_or(FailureCode::OwnershipMismatch)?,
                };
                let record = decisions
                    .journal
                    .record(instance)
                    .map_err(|_| FailureCode::RecoveryPending)?
                    .filter(|record| record.state != JournalState::Removed)
                    .ok_or(FailureCode::OwnershipMismatch)?;
                Ok((instance, record))
            })?;
            decisions.audit_cursor = None;
        }
        Ok(AuditPage {
            pool,
            mount_namespace,
            entries,
        })
    }

    fn inspect(&self, instance: InstanceId, epoch: Option<i64>) -> Result<Inventory, Box<Failure>> {
        let snapshot = || {
            let decisions = self.lock().map_err(unknown)?;
            if let Some(epoch) = epoch {
                decisions.require_epoch(epoch, false).map_err(unknown)?;
            }
            decisions
                .journal
                .record(instance)
                .map_err(|_| unknown(FailureCode::RecoveryPending))
        };
        let record = snapshot()?;
        let observed = self.native.inspect(instance, record.as_ref());
        // Do not present observations gathered across a journal transition as
        // one snapshot (in particular, absence concurrent with new intent).
        if snapshot()? != record {
            return Err(unknown(FailureCode::RecoveryPending));
        }
        observed
    }

    fn prepare(
        &self,
        instance: InstanceId,
        size: Bytes,
        expected_pool: PoolId,
        mutation: Mutation,
        clock: &EngineHandle,
    ) -> Result<Inventory, Box<Failure>> {
        let (slot, create) = {
            let mut decisions = self.lock().map_err(unknown)?;
            decisions
                .require_epoch(mutation.owner_epoch, true)
                .map_err(unknown)?;
            if self.native.pool_id() != expected_pool {
                return Err(unknown(FailureCode::Conflict));
            }
            if size > self.administrative_limit
                && decisions
                    .journal
                    .record(instance)
                    .map_err(|_| unknown(FailureCode::RecoveryPending))?
                    .is_none()
            {
                return Err(unknown(FailureCode::InsufficientSpace));
            }
            decisions.audit_cursor = None;
            let slot = decisions
                .preparing
                .iter()
                .position(Option::is_none)
                .ok_or_else(|| unknown(FailureCode::Busy))?;
            #[cfg(test)]
            super::crash_fixture::reached("prepare-accepted", "-before");
            let admission = decisions
                .journal
                .begin_prepare(instance, size, mutation)
                .map_err(|_| unknown(FailureCode::RecoveryPending))?;
            let create = match admission {
                PrepareAdmission::New => true,
                PrepareAdmission::Existing => false,
                PrepareAdmission::Rejected(code) => {
                    drop(decisions);
                    return Err(self.failure_with_inventory(instance, code));
                }
            };
            if decisions.preparing.contains(&Some(instance))
                || decisions.removing.contains(&Some(instance))
            {
                return Err(unknown(FailureCode::RecoveryPending));
            }
            decisions.preparing[slot] = Some(instance);
            (slot, create)
        };
        let _lease = Lease {
            owner: self,
            operation: Active::Prepare,
            slot,
        };
        if create {
            #[cfg(test)]
            super::crash_fixture::reached("prepare-accepted", "-after");
            let result = self.native.prepare(
                instance,
                size,
                self.floor,
                self.member,
                FormatContext {
                    clock,
                    creator_guard: &self.creator_guard,
                },
                |step| {
                    #[cfg(test)]
                    let label = super::crash_fixture::prepare_label(&step);
                    #[cfg(test)]
                    super::crash_fixture::reached(label, "-before");
                    self.with_journal(|journal| journal.checkpoint(instance, step))
                        .map_err(|_| FailureCode::Unavailable)?;
                    #[cfg(test)]
                    super::crash_fixture::reached(label, "-after");
                    Ok(())
                },
            );
            #[cfg(test)]
            super::crash_fixture::reached("prepare-seal", "-before");
            if let Err(code) = self.with_journal(|journal| journal.finish_prepare(instance, result))
            {
                eprintln!("workspace {instance:?} Prepare completion not committed: {code:?}");
                return Err(self.failure_with_inventory(instance, FailureCode::RecoveryPending));
            }
            if let Err(code) = result {
                return Err(self.failure_with_inventory(instance, code));
            }
            #[cfg(test)]
            super::crash_fixture::reached("prepare-seal", "-after");
        }
        // Even a committed receipt is not permission to substitute a changed
        // file, loop, mount, or /data directory at its expected pathname.
        let record = self
            .with_journal(|journal| journal.record(instance))
            .map_err(unknown)?
            .ok_or_else(|| unknown(FailureCode::RecoveryPending))?;
        let inventory = self
            .native
            .verify_prepared(instance, &record, size, self.member)?;
        let decisions = self.lock().map_err(unknown)?;
        decisions
            .require_epoch(mutation.owner_epoch, true)
            .map_err(unknown)?;
        let current = decisions
            .journal
            .record(instance)
            .map_err(|_| unknown(FailureCode::RecoveryPending))?;
        if !current.is_some_and(|record| record.state == JournalState::Prepared) {
            return Err(Box::new(Failure {
                code: FailureCode::Tombstoned,
                inventory,
            }));
        }
        Ok(inventory)
    }

    fn remove(
        &self,
        instance: InstanceId,
        mutation: Mutation,
        expected: Option<(PoolId, Option<[u8; 16]>)>,
    ) -> Result<Inventory, Box<Failure>> {
        let (slot, admission) = {
            let mut decisions = self.lock().map_err(unknown)?;
            decisions
                .require_epoch(mutation.owner_epoch, true)
                .map_err(unknown)?;
            // Check the journaled identity before either tombstone path, even
            // when a creator is still active or removal was already sealed.
            if let Some((pool, uuid)) = expected {
                if self.native.pool_id() != pool {
                    return Err(unknown(FailureCode::OwnershipMismatch));
                }
                if let Some(uuid) = uuid
                    && decisions
                        .journal
                        .record(instance)
                        .map_err(|_| unknown(FailureCode::RecoveryPending))?
                        .and_then(|record| record.filesystem_uuid)
                        != Some(uuid)
                {
                    return Err(unknown(FailureCode::OwnershipMismatch));
                }
            }
            decisions.audit_cursor = None;
            if decisions.removing.contains(&Some(instance)) {
                return Err(unknown(FailureCode::Busy));
            }
            if decisions.preparing.contains(&Some(instance)) {
                // Tombstone immediately, but never overlap the old creator.
                decisions
                    .journal
                    .begin_remove(instance, mutation, true)
                    .map_err(|_| unknown(FailureCode::RecoveryPending))?;
                return Err(unknown(FailureCode::Busy));
            }
            let slot = decisions
                .removing
                .iter()
                .position(Option::is_none)
                .ok_or_else(|| unknown(FailureCode::Busy))?;
            #[cfg(test)]
            super::crash_fixture::reached("remove-tombstone", "-before");
            let admission = decisions
                .journal
                .begin_remove(instance, mutation, false)
                .map_err(|_| unknown(FailureCode::RecoveryPending))?;
            decisions.removing[slot] = Some(instance);
            (slot, admission)
        };
        let _lease = Lease {
            owner: self,
            operation: Active::Remove,
            slot,
        };
        if matches!(admission, RemoveAdmission::Work) {
            #[cfg(test)]
            super::crash_fixture::reached("remove-tombstone", "-after");
            let record = self
                .with_journal(|journal| journal.record(instance))
                .map_err(unknown)?
                .ok_or_else(|| unknown(FailureCode::RecoveryPending))?;
            let result = self.native.remove(instance, &record, |stage| {
                #[cfg(test)]
                let label = super::crash_fixture::remove_label(&stage);
                #[cfg(test)]
                super::crash_fixture::reached(label, "-before");
                self.with_journal(|journal| journal.checkpoint_remove(instance, stage))?;
                #[cfg(test)]
                super::crash_fixture::reached(label, "-after");
                Ok(())
            });
            #[cfg(test)]
            super::crash_fixture::reached("remove-seal", "-before");
            if self
                .with_journal(|journal| journal.finish_remove(instance, result))
                .is_err()
            {
                return Err(self.failure_with_inventory(instance, FailureCode::RecoveryPending));
            }
            if let Err(code) = result {
                return Err(self.failure_with_inventory(instance, code));
            }
            #[cfg(test)]
            super::crash_fixture::reached("remove-seal", "-after");
        }
        let inventory = self.inspect(instance, None)?;
        if !inventory.removal_verified() {
            return Err(Box::new(Failure {
                code: FailureCode::RecoveryPending,
                inventory,
            }));
        }
        Ok(inventory)
    }

    fn failure_with_inventory(&self, instance: InstanceId, code: FailureCode) -> Box<Failure> {
        match self.inspect(instance, None) {
            Ok(inventory) => Box::new(Failure { code, inventory }),
            Err(mut failure) => {
                failure.code = code;
                failure
            }
        }
    }

    fn with_journal<T>(
        &self,
        operation: impl FnOnce(&mut Journal) -> rusqlite::Result<T>,
    ) -> Result<T, FailureCode> {
        operation(&mut self.lock()?.journal).map_err(|_| FailureCode::RecoveryPending)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Decisions>, FailureCode> {
        self.decisions
            .lock()
            .map_err(|_| FailureCode::RecoveryPending)
    }
}

fn unknown(code: FailureCode) -> Box<Failure> {
    Box::new(Failure {
        code,
        inventory: Inventory::default(),
    })
}
