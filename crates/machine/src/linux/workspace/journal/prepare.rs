use rusqlite::{OptionalExtension, TransactionBehavior, params};

use super::{Journal, require_one};
use crate::linux::workspace::inventory::Checkpoint;
use crate::model::{Bytes, InstanceId};
use crate::protocol::workspace::{FailureCode, JournalState, Mutation};

pub(in crate::linux::workspace) enum PrepareAdmission {
    New,
    Existing,
    Rejected(FailureCode),
}

impl Journal {
    pub(in crate::linux::workspace) fn begin_prepare(
        &mut self,
        instance: InstanceId,
        size: Bytes,
        mutation: Mutation,
    ) -> rusqlite::Result<PrepareAdmission> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        let existing = tx
            .query_row(
                "SELECT i.state, i.image_bytes, p.step, p.failure, p.boot_id = ?2
                 FROM instances i LEFT JOIN prepare_progress p USING(instance)
                 WHERE i.instance = ?1",
                params![id, self.boot_id],
                |row| {
                    Ok((
                        row.get::<_, u8>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, Option<u8>>(2)?,
                        row.get::<_, Option<u8>>(3)?,
                        row.get::<_, Option<bool>>(4)?,
                    ))
                },
            )
            .optional()?;
        if let Some((state, bytes, step, failure, same_boot)) = existing {
            return Ok(if matches!(state, 3 | 4) {
                PrepareAdmission::Rejected(FailureCode::Tombstoned)
            } else if size.get() != bytes {
                PrepareAdmission::Rejected(FailureCode::Conflict)
            } else if state == JournalState::Prepared as u8
                && step == Some(11)
                && same_boot == Some(true)
            {
                PrepareAdmission::Existing
            } else {
                PrepareAdmission::Rejected(
                    failure
                        .and_then(FailureCode::from_code)
                        .unwrap_or(FailureCode::RecoveryPending),
                )
            });
        }
        tx.execute(
            "INSERT INTO instances (instance, state, image_bytes, prepare_epoch, prepare_seq)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                id,
                JournalState::Preparing as u8,
                size.get(),
                mutation.owner_epoch,
                mutation.sequence,
            ],
        )?;
        tx.execute(
            "INSERT INTO prepare_progress (instance, boot_id, step) VALUES (?1, ?2, 0)",
            params![id, self.boot_id],
        )?;
        tx.commit()?;
        Ok(PrepareAdmission::New)
    }

    pub(in crate::linux::workspace) fn checkpoint(
        &mut self,
        instance: InstanceId,
        event: Checkpoint,
    ) -> rusqlite::Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        let step = match event {
            Checkpoint::File(_) => 1,
            Checkpoint::Linked => 2,
            Checkpoint::Funded => 3,
            Checkpoint::FormatIntent(_) => 4,
            Checkpoint::Formatted => 5,
            Checkpoint::LoopIntent(_) => 6,
            Checkpoint::Attached => 7,
            Checkpoint::MountIntent => 8,
            Checkpoint::Mountpoint(target) => {
                require_one(tx.execute(
                    "INSERT INTO mountpoints (instance, inode, birth_seconds, birth_nanos)
                     SELECT ?1, ?2, ?3, ?4 FROM prepare_progress p JOIN instances i USING(instance)
                     WHERE p.instance = ?1 AND p.step = 8 AND p.failure IS NULL AND i.state IN (1, 3)",
                    params![id, target.inode, target.birth_seconds, target.birth_nanos],
                )?)?;
                return tx.commit();
            }
            Checkpoint::Mounted(_) => 9,
            Checkpoint::HandoffIntent => 10,
        };
        require_one(tx.execute(
            "UPDATE prepare_progress SET step = ?2
             WHERE instance = ?1 AND step = ?2 - 1 AND failure IS NULL
               AND EXISTS (SELECT 1 FROM instances WHERE instance = ?1 AND state IN (1, 3))
               AND (?2 <> 9 OR EXISTS (SELECT 1 FROM mountpoints WHERE instance = ?1))",
            params![id, step],
        )?)?;
        let values_written = match event {
            Checkpoint::File(file) => tx.execute(
                "UPDATE instances SET image_inode = ?2, image_birth_seconds = ?3, image_birth_nanos = ?4 WHERE instance = ?1",
                params![id, file.inode, file.birth_seconds, file.birth_nanos],
            )?,
            Checkpoint::FormatIntent(uuid) => tx.execute(
                "UPDATE instances SET filesystem_uuid = ?2 WHERE instance = ?1",
                params![id, uuid.as_slice()],
            )?,
            Checkpoint::LoopIntent(device) => tx.execute(
                "UPDATE instances SET loop_major = ?2, loop_minor = ?3 WHERE instance = ?1",
                params![id, device.major, device.minor],
            )?,
            Checkpoint::Mounted(mount) => tx.execute(
                "UPDATE instances SET mount_namespace = ?2, mount_id = ?3 WHERE instance = ?1",
                params![id, mount.namespace_inode, mount.mount_id],
            )?,
            _ => 1,
        };
        require_one(values_written)?;
        tx.commit()
    }

    pub(in crate::linux::workspace) fn finish_prepare(
        &mut self,
        instance: InstanceId,
        result: Result<(), FailureCode>,
    ) -> rusqlite::Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = instance.0.as_slice();
        let state = match result {
            Ok(()) => {
                require_one(tx.execute(
                    "UPDATE prepare_progress SET step = 11 WHERE instance = ?1 AND step = 10 AND failure IS NULL",
                    [id],
                )?)?;
                JournalState::Prepared
            }
            Err(code) => {
                require_one(tx.execute(
                    "UPDATE prepare_progress SET failure = ?2 WHERE instance = ?1 AND step < 11 AND failure IS NULL",
                    params![id, code as u8],
                )?)?;
                JournalState::Preparing
            }
        };
        require_one(tx.execute(
            "UPDATE instances SET state = CASE WHEN state = 3 THEN state ELSE ?2 END
             WHERE instance = ?1 AND state IN (1, 3) AND prepare_epoch IS NOT NULL",
            params![id, state as u8],
        )?)?;
        tx.commit()
    }
}
