use rusqlite::{TransactionBehavior, params};

use super::{Journal, quarantine_legacy_prepare, require_one};
use crate::linux::workspace::inventory::RemoveCheckpoint;
use crate::model::InstanceId;
use crate::protocol::workspace::{FailureCode, Mutation};

pub(in crate::linux::workspace) enum RemoveAdmission {
    Work,
    AlreadyRemoved,
}

impl Journal {
    pub(in crate::linux::workspace) fn begin_remove(
        &mut self,
        instance: InstanceId,
        mutation: Mutation,
        prepare_active: bool,
    ) -> rusqlite::Result<RemoveAdmission> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        if tx.execute(
            "INSERT INTO instances (instance, state, image_bytes, remove_epoch, remove_seq)
             VALUES (?1, 3, 0, ?2, ?3)
             ON CONFLICT(instance) DO UPDATE SET state = 3,
                 remove_epoch = coalesce(instances.remove_epoch, excluded.remove_epoch),
                 remove_seq = coalesce(instances.remove_seq, excluded.remove_seq)
             WHERE instances.state <> 4",
            params![id, mutation.owner_epoch, mutation.sequence],
        )? == 0
        {
            return Ok(RemoveAdmission::AlreadyRemoved);
        }
        if !prepare_active {
            quarantine_legacy_prepare(&tx, Some(id))?;
            tx.execute(
                "UPDATE prepare_progress SET failure = ?2
                 WHERE instance = ?1 AND step < 11 AND failure IS NULL",
                params![id, FailureCode::RecoveryPending as u8],
            )?;
        }
        // Explicit retry reopens the attempt, without changing the accepted
        // request identity or forgetting any completed native boundary.
        tx.execute(
            "INSERT INTO remove_progress (instance, step) VALUES (?1, 0)
             ON CONFLICT(instance) DO UPDATE SET failure = NULL
             WHERE remove_progress.failure IS NOT NULL",
            [id],
        )?;
        tx.commit()?;
        Ok(RemoveAdmission::Work)
    }

    pub(in crate::linux::workspace) fn checkpoint_remove(
        &mut self,
        instance: InstanceId,
        event: RemoveCheckpoint,
    ) -> rusqlite::Result<()> {
        let step: u8 = match event {
            RemoveCheckpoint::UnmountIntent => 1,
            RemoveCheckpoint::Unmounted => 2,
            RemoveCheckpoint::LoopSettled => 3,
            RemoveCheckpoint::UnlinkIntent => 4,
            RemoveCheckpoint::Unlinked => 5,
        };
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        let current = tx.query_row(
            "SELECT r.step FROM remove_progress r JOIN instances i USING(instance)
             LEFT JOIN prepare_progress p USING(instance)
             WHERE r.instance = ?1 AND r.failure IS NULL AND i.state = 3
               AND (i.prepare_epoch IS NULL OR p.step = 11 OR p.failure IS NOT NULL)",
            [id],
            |row| row.get::<_, u8>(0),
        )?;
        if current >= step {
            return Ok(());
        }
        if current + 1 != step {
            return Err(rusqlite::Error::InvalidQuery);
        }
        require_one(tx.execute(
            "UPDATE remove_progress SET step = ?2 WHERE instance = ?1",
            params![id, step],
        )?)?;
        tx.commit()
    }

    pub(in crate::linux::workspace) fn finish_remove(
        &mut self,
        instance: InstanceId,
        result: Result<(), FailureCode>,
    ) -> rusqlite::Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        match result {
            Ok(()) => require_one(tx.execute(
                "UPDATE instances SET state = 4 WHERE instance = ?1 AND state = 3 AND EXISTS (
                     SELECT 1 FROM remove_progress WHERE instance = ?1 AND step = 5 AND failure IS NULL)",
                [id],
            )?)?,
            Err(code) => require_one(tx.execute(
                "UPDATE remove_progress SET failure = ?2 WHERE instance = ?1 AND failure IS NULL
                 AND EXISTS (SELECT 1 FROM instances WHERE instance = ?1 AND state = 3)",
                params![id, code as u8],
            )?)?,
        }
        tx.commit()
    }
}
