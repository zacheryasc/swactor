//! The decision owner orders readiness refreshes independently of native completion.

use std::sync::Arc;

use swactor_engine::EngineHandle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

use super::{AdmissionPolicy, Budget, Event, Reply, Response, Route, ServiceError, reserve};
use crate::protocol::workspace::Key;
use crate::store::{Metadata, ReadyHost};

const PROBES: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostReadiness {
    Probing,
    Unready(String),
    Ready(Arc<AdmissionPolicy>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostStatus {
    pub refresh: i64,
    pub revision: u64,
    pub readiness: HostReadiness,
}

impl HostStatus {
    pub(super) fn initial(policy: Option<AdmissionPolicy>) -> Self {
        Self {
            refresh: 0,
            revision: 0,
            readiness: match policy {
                Some(policy) => HostReadiness::Ready(Arc::new(policy)),
                None => HostReadiness::Unready("host readiness has not been checked".into()),
            },
        }
    }

    pub(super) fn policy(&self) -> Option<ReadyHost<'_>> {
        match &self.readiness {
            HostReadiness::Ready(policy) => Some(policy.ready()),
            _ => None,
        }
    }
}

pub(super) struct Completion {
    sequence: i64,
    budget: Budget,
    result: Result<AdmissionPolicy, String>,
    reply: Option<Response<HostStatus>>,
}

/// Linear, source-bound receipt. Its reserved slot is not released on caller timeout.
pub struct RefreshProbe {
    key: Key,
    budget: Budget,
    slot: Option<OwnedSemaphorePermit>,
    route: Route,
}

impl RefreshProbe {
    pub fn key(&self) -> Key {
        self.key
    }

    pub fn finish(mut self, result: Result<AdmissionPolicy, String>) -> Reply<HostStatus> {
        let (send, receive) = oneshot::channel();
        self.complete(result, Some(send));
        Reply(receive)
    }

    fn complete(
        &mut self,
        result: Result<AdmissionPolicy, String>,
        reply: Option<Response<HostStatus>>,
    ) {
        if let Some(slot) = self.slot.take() {
            let _ = self.route.send(
                Event::Refreshed(Completion {
                    sequence: self.key.sequence,
                    budget: self.budget,
                    result,
                    reply,
                }),
                slot,
            );
        }
    }
}

impl Drop for RefreshProbe {
    fn drop(&mut self) {
        if self.slot.is_some() {
            self.complete(Err("host readiness probe owner was lost".into()), None);
        }
    }
}

pub(super) struct Owner {
    status: HostStatus,
    publish: watch::Sender<HostStatus>,
    slots: Arc<Semaphore>,
}

impl Owner {
    pub(super) fn new(publish: watch::Sender<HostStatus>) -> Self {
        let status = publish.borrow().clone();
        Self {
            status,
            publish,
            slots: Arc::new(Semaphore::new(PROBES)),
        }
    }

    pub(super) fn status(&self) -> &HostStatus {
        &self.status
    }

    pub(super) fn begin(
        &mut self,
        budget: Budget,
        meta: Metadata,
        route: &Route,
    ) -> Result<RefreshProbe, ServiceError> {
        let sequence = self
            .status
            .refresh
            .checked_add(1)
            .ok_or(ServiceError::SequenceExhausted)?;
        // Reserve a revision for the resulting readiness (including loss).
        if self.status.revision > u64::MAX - 2 {
            return Err(ServiceError::SequenceExhausted);
        }
        let slot = reserve(&self.slots)?;
        self.status = HostStatus {
            refresh: sequence,
            revision: self.status.revision + 1,
            readiness: HostReadiness::Probing,
        };
        self.publish.send_replace(self.status.clone());
        Ok(RefreshProbe {
            key: Key {
                store: meta.store_id,
                owner_epoch: meta.owner_epoch,
                sequence,
            },
            budget,
            slot: Some(slot),
            route: route.clone(),
        })
    }

    pub(super) fn apply(&mut self, engine: &EngineHandle, completion: Completion) {
        let result = if completion.sequence != self.status.refresh {
            Err(ServiceError::ProbeSuperseded)
        } else {
            let expired = completion.budget.remaining(engine).is_zero();
            self.status.revision += 1;
            self.status.readiness = match (expired, completion.result) {
                (true, _) => HostReadiness::Unready("host readiness probe deadline elapsed".into()),
                (false, Ok(policy)) => HostReadiness::Ready(Arc::new(policy)),
                (false, Err(reason)) => HostReadiness::Unready(reason),
            };
            self.publish.send_replace(self.status.clone());
            if expired {
                Err(ServiceError::Deadline)
            } else {
                Ok(self.status.clone())
            }
        };
        if let Some(reply) = completion.reply {
            let _ = reply.send(result);
        }
    }
}
