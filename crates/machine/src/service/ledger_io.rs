//! The decision actor loans the connection to one finite blocking operation.
//! No blocking closure holds the controller, native dispatch ports or leases.

use swactor_engine::{BlockingWorkSender, EngineHandle};
use tokio::sync::oneshot;

use super::{Budget, Ledger, ServiceError, StoreError};

pub(super) struct LedgerIo {
    connection: Option<Ledger>,
    blocking: BlockingWorkSender,
    released: Option<oneshot::Sender<()>>,
    pub(super) first_access: Option<(EngineHandle, Budget)>,
}

impl LedgerIo {
    pub fn new(
        ledger: Ledger,
        blocking: BlockingWorkSender,
        released: oneshot::Sender<()>,
    ) -> Self {
        Self {
            connection: Some(ledger),
            blocking,
            released: Some(released),
            first_access: None,
        }
    }

    pub async fn query<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut Ledger) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, ServiceError> {
        let ledger = self.connection.take().ok_or(ServiceError::Unavailable)?;
        let (reply, result) = oneshot::channel();
        let admission = self.first_access.take();
        if let Err(ledger) = self.blocking.submit_owned(ledger, move |mut ledger| {
            let outcome =
                if admission.is_some_and(|(clock, budget)| budget.remaining(&clock).is_zero()) {
                    Err(ServiceError::Deadline)
                } else {
                    operation(&mut ledger).map_err(ServiceError::Store)
                };
            let _ = reply.send((ledger, outcome));
        }) {
            self.connection = Some(ledger);
            return Err(ServiceError::Unavailable);
        }
        let (ledger, outcome) = result.await.map_err(|_| ServiceError::Unavailable)?;
        self.connection = Some(ledger);
        outcome
    }
}

impl Drop for LedgerIo {
    fn drop(&mut self) {
        if let (Some(ledger), Some(released)) = (self.connection.take(), self.released.take()) {
            let _ = self
                .blocking
                .submit_owned((ledger, released), |(ledger, released)| {
                    drop(ledger);
                    let _ = released.send(());
                });
        }
    }
}
