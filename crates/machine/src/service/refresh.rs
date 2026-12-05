//! The decision owner orders readiness refreshes independently of native completion.

use std::sync::Arc;

use swactor_engine::EngineHandle;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use super::{AdmissionPolicy, Budget, Reply, Response, ServiceError, channel_error};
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

struct Completion {
    sequence: i64,
    budget: Budget,
    result: Result<AdmissionPolicy, String>,
    reply: Option<Response<HostStatus>>,
}

/// Linear, source-bound receipt. Its reserved slot is not released on caller timeout.
pub struct RefreshProbe {
    key: Key,
    budget: Budget,
    slot: Option<mpsc::OwnedPermit<Completion>>,
    wake: Arc<Notify>,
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
            slot.send(Completion {
                sequence: self.key.sequence,
                budget: self.budget,
                result,
                reply,
            });
            self.wake.notify_one();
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
    submit: mpsc::Sender<Completion>,
    completed: mpsc::Receiver<Completion>,
}

impl Owner {
    pub(super) fn new(publish: watch::Sender<HostStatus>) -> Self {
        let (submit, completed) = mpsc::channel(PROBES);
        let status = publish.borrow().clone();
        Self {
            status,
            publish,
            submit,
            completed,
        }
    }

    pub(super) fn status(&self) -> &HostStatus {
        &self.status
    }

    pub(super) fn begin(
        &mut self,
        budget: Budget,
        meta: Metadata,
        wake: &Arc<Notify>,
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
        let slot = self
            .submit
            .clone()
            .try_reserve_owned()
            .map_err(channel_error)?;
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
            wake: wake.clone(),
        })
    }

    pub(super) fn apply(&mut self, engine: &EngineHandle) -> bool {
        let Ok(completion) = self.completed.try_recv() else {
            return false;
        };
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
        true
    }
}
