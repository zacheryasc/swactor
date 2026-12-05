//! Native effects for an already committed teardown. The ledger owner alone
//! releases the allocation after accepting the cleanup receipt.

use super::host::{Diagnostic, Host, cgroup, workspace};
use crate::model::StoreId;
use crate::protocol::workspace::{Key, PoolId, ReplyOp, Request, RequestOp};
use crate::service::{Budget, CleanupReport, CleanupWork};
use crate::store::{Absence, CleanupIntent, ResourceId};

/// Stop the owned leaf without waiting for init, the Exec worker or any output
/// credit. Call on a blocking owner after receiving an InitObserver shutdown
/// request. The stream owner still joins independently; this is not a receipt
/// of absence or permission to remove storage.
pub fn stop(
    host: &Host,
    intent: CleanupIntent,
    leaf: ResourceId,
    budget: Budget,
) -> Result<(), Diagnostic> {
    cgroup::kill_for_teardown(
        &host.delegated_cgroup,
        intent.instance_id,
        leaf,
        budget.deadline(),
    )
}

/// Consume the committed work on a blocking owner. Dispatch means setup has
/// settled or been fenced and Exec has settled or lost its owner. Do not
/// report release from a failed system call, timeout, or ambiguous reply.
pub fn cleanup(
    host: &Host,
    store: StoreId,
    work: CleanupWork,
    budget: Budget,
) -> Result<(), Diagnostic> {
    let intent = work.intent();
    let owned = work.resources();
    let result = (|| {
        let cgroup = cgroup::remove_for_teardown(
            &host.delegated_cgroup,
            intent.instance_id,
            owned.cgroup,
            budget.deadline(),
        )?;
        let pool = work.instance().allocation.pool();
        if pool != &host.workspace_pool {
            return Err(Diagnostic::new(
                "workspace",
                "configured pool differs from the committed allocation",
            ));
        }
        let request = Request {
            key: Key {
                store,
                owner_epoch: intent.owner_epoch,
                sequence: intent.sequence,
            },
            operation: RequestOp::RemoveChecked {
                instance: intent.instance_id,
                expected_pool: PoolId {
                    filesystem_uuid: pool.filesystem_uuid,
                    directory_inode: pool.directory_inode,
                },
                expected_uuid: owned.workspace.map(|id| id.0),
            },
        };
        match workspace::exchange(&host.workspace_socket, budget, &request)? {
            ReplyOp::Remove(_, Ok(inventory)) if inventory.removal_verified() => {
                Ok(CleanupReport::Checked {
                    cgroup,
                    workspace: Absence::Verified(owned.workspace),
                })
            }
            ReplyOp::Remove(_, Ok(_)) => Err(Diagnostic::new(
                "workspace",
                "Remove did not verify tombstone and native absence",
            )),
            ReplyOp::Remove(_, Err(error)) => Err(Diagnostic::new(
                "workspace",
                format_args!("Remove did not complete: {:?}", error.code),
            )),
            _ => unreachable!("workspace codec correlates the reply variant"),
        }
    })();
    match result {
        Ok(report) => {
            #[cfg(feature = "fixture")]
            super::fixture::capture_cleanup(intent, &report, work.attempt());
            work.finish(report);
            Ok(())
        }
        Err(error) => {
            work.finish(CleanupReport::Failed(error.to_string()));
            Err(error)
        }
    }
}
