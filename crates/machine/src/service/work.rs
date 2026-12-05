use std::ffi::OsString;
use std::num::NonZeroU32;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::{ExecEnd, ExecFrame, ExecId, Limits, ServiceError, channel_error};
use crate::model::Allocation;
use crate::store::{
    CleanupIntent, CleanupResult, Instance, InstanceId, Metadata, OwnedResources, Readiness,
    RootfsGeneration, SetupIntent, SetupResult, StoreId,
};
use tokio::sync::{Notify, mpsc, watch};

/// One native owner per lane. Workers never need to wait for space to report
/// completion; their result slot was acquired before dispatch.
pub struct NativeWork {
    pub fence: mpsc::Receiver<FenceWork>,
    pub setup: mpsc::Receiver<SetupWork>,
    pub cleanup: mpsc::Receiver<CleanupWork>,
    pub exec: mpsc::Receiver<ExecWork>,
}

pub(super) struct Ports {
    pub fence: mpsc::Sender<FenceWork>,
    pub fence_result: mpsc::Sender<FenceResult>,
    pub fenced: mpsc::Receiver<FenceResult>,
    pub setup: mpsc::Sender<SetupWork>,
    pub cleanup: mpsc::Sender<CleanupWork>,
    pub exec: mpsc::Sender<ExecWork>,
    pub completed: mpsc::Sender<Completion>,
    pub results: mpsc::Receiver<Completion>,
    pub init: mpsc::Sender<Completion>,
    pub liveness: mpsc::Receiver<Completion>,
    pub wake: Arc<Notify>,
}

pub(super) fn ports(limits: Limits, wake: &Arc<Notify>) -> (NativeWork, Ports) {
    let (fence, fence_rx) = mpsc::channel(1);
    let (fence_result, fenced) = mpsc::channel(1);
    let (setup, setup_rx) = mpsc::channel(limits.setup);
    let (cleanup, cleanup_rx) = mpsc::channel(limits.cleanup);
    let (exec, exec_rx) = mpsc::channel(limits.exec);
    let (completed, results) = mpsc::channel(limits.setup + limits.cleanup + limits.exec);
    let (init, liveness) = mpsc::channel(limits.instances);
    (
        NativeWork {
            fence: fence_rx,
            setup: setup_rx,
            cleanup: cleanup_rx,
            exec: exec_rx,
        },
        Ports {
            fence,
            fence_result,
            fenced,
            setup,
            cleanup,
            exec,
            completed,
            results,
            init,
            liveness,
            wake: wake.clone(),
        },
    )
}

/// Only the native composition root receives this receipt. Acknowledgment
/// requires old member execution stopped, the workspace owner fenced for this
/// store/epoch, and inventory checked for unbound or foreign objects.
pub struct FenceWork {
    metadata: Metadata,
    permit: Option<mpsc::OwnedPermit<FenceResult>>,
    wake: Arc<Notify>,
}

pub(super) enum FenceResult {
    Verified {
        store_id: StoreId,
        owner_epoch: i64,
        inventory: Box<[InstanceId]>,
    },
    Failed(String),
}

impl FenceWork {
    pub(super) fn new(
        metadata: Metadata,
        permit: mpsc::OwnedPermit<FenceResult>,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            metadata,
            permit: Some(permit),
            wake,
        }
    }

    pub fn metadata(&self) -> Metadata {
        self.metadata
    }

    /// Report the actual acknowledgment identity, not a locally invented epoch.
    /// Each positive inventory entry is bound to an extant ledger instance.
    pub fn verified(mut self, store_id: StoreId, owner_epoch: i64, inventory: Box<[InstanceId]>) {
        self.send(FenceResult::Verified {
            store_id,
            owner_epoch,
            inventory,
        });
    }

    pub fn failed(mut self, reason: String) {
        self.send(FenceResult::Failed(reason));
    }

    fn send(&mut self, result: FenceResult) {
        if let Some(permit) = self.permit.take() {
            permit.send(result);
            self.wake.notify_one();
        }
    }
}

impl Drop for FenceWork {
    fn drop(&mut self) {
        if self.permit.is_some() {
            self.send(FenceResult::Failed(
                "native fence owner lost before acknowledgment".into(),
            ));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    Setup(SetupIntent),
    Cleanup(CleanupIntent, u64),
    Exec(ExecId),
}

pub(super) enum Completion {
    Setup(SetupIntent, SetupReport, OwnedResources),
    Cleanup(CleanupIntent, CleanupReport, u64),
    #[cfg(feature = "fixture")]
    FixtureDelivery(Box<Completion>, tokio::sync::oneshot::Sender<()>),
    Exec(ExecId, ExecEnd),
    InitLost(SetupIntent, String),
    Lost(Source),
}

pub(super) struct Slot {
    permit: Option<mpsc::OwnedPermit<Completion>>,
    wake: Arc<Notify>,
    lost: Option<Completion>,
}

impl Slot {
    pub fn reserve(
        lane: &mpsc::Sender<Completion>,
        wake: &Arc<Notify>,
    ) -> Result<Self, ServiceError> {
        let permit = lane.clone().try_reserve_owned().map_err(channel_error)?;
        Ok(Self {
            permit: Some(permit),
            wake: wake.clone(),
            lost: None,
        })
    }

    fn arm(mut self, lost: Completion) -> Self {
        self.lost = Some(lost);
        self
    }

    fn send(&mut self, result: Completion) {
        if let Some(permit) = self.permit.take() {
            permit.send(result);
            self.wake.notify_one();
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(lost) = self.lost.take() {
            self.send(lost);
        }
    }
}

pub struct ReadyObservation {
    pub enforced: Allocation,
    pub rootfs_generation: RootfsGeneration,
    pub pid_limit: NonZeroU32,
    pub init_instance: InstanceId,
    pub init_version: u16,
    pub limits_verified: bool,
    pub workspace_funded: bool,
}

pub enum SetupReport {
    Ready(ReadyObservation),
    Failed(String),
    Cancelled,
}

impl SetupReport {
    pub(super) fn as_result(&self, init_alive: bool) -> SetupResult<'_> {
        match self {
            Self::Ready(r) => SetupResult::Ready(Readiness {
                enforced: &r.enforced,
                rootfs_generation: r.rootfs_generation,
                pid_limit: r.pid_limit,
                init_instance: r.init_instance,
                init_version: r.init_version,
                init_alive,
                limits_verified: r.limits_verified,
                workspace_funded: r.workspace_funded,
            }),
            Self::Failed(error) => SetupResult::Failed(error),
            Self::Cancelled => SetupResult::Cancelled,
        }
    }
}

pub struct SetupWork {
    intent: SetupIntent,
    instance: Instance,
    cancel: watch::Receiver<bool>,
    shutdown: watch::Receiver<Option<CleanupIntent>>,
    slot: Slot,
    init: Option<Slot>,
    alive: Arc<AtomicBool>,
}

impl SetupWork {
    pub(super) fn new(
        intent: SetupIntent,
        instance: Instance,
        cancel: watch::Receiver<bool>,
        slot: Slot,
        init: Slot,
        alive: Arc<AtomicBool>,
        shutdown: watch::Receiver<Option<CleanupIntent>>,
    ) -> Self {
        Self {
            intent,
            instance,
            cancel,
            shutdown,
            slot: slot.arm(Completion::Lost(Source::Setup(intent))),
            init: Some(init),
            alive,
        }
    }

    pub fn intent(&self) -> SetupIntent {
        self.intent
    }
    pub fn instance(&self) -> &Instance {
        &self.instance
    }
    pub fn cancellation(&self) -> watch::Receiver<bool> {
        self.cancel.clone()
    }

    /// Transfer this once to the authoritative init supervisor after it owns a
    /// live init. A missing or already-lost owner cannot establish readiness.
    pub fn observe_init(&mut self) -> Option<InitObserver> {
        let slot = self.init.take()?;
        self.alive.store(true, Ordering::Release);
        Some(InitObserver {
            source: self.intent,
            slot,
            alive: self.alive.clone(),
            shutdown: self.shutdown.clone(),
        })
    }

    pub fn finish(mut self, report: SetupReport, resources: OwnedResources) {
        self.slot
            .send(Completion::Setup(self.intent, report, resources));
    }
}

pub struct InitObserver {
    source: SetupIntent,
    slot: Slot,
    alive: Arc<AtomicBool>,
    shutdown: watch::Receiver<Option<CleanupIntent>>,
}

impl InitObserver {
    /// The latest committed teardown authorization for this init. Observe it
    /// from a separate owner, not from the potentially stalled Exec stream.
    pub fn shutdown_requests(&self) -> watch::Receiver<Option<CleanupIntent>> {
        self.shutdown.clone()
    }

    pub fn lost(mut self, reason: String) {
        self.alive.store(false, Ordering::Release);
        self.slot.send(Completion::InitLost(self.source, reason));
    }
}

impl Drop for InitObserver {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        if self.slot.permit.is_some() {
            self.slot.send(Completion::InitLost(
                self.source,
                "init observation owner was lost".into(),
            ));
        }
    }
}

pub enum CleanupReport {
    Checked {
        cgroup: crate::store::Absence,
        workspace: crate::store::Absence,
    },
    Failed(String),
}

impl CleanupReport {
    pub(super) fn as_result(&self) -> CleanupResult<'_> {
        match self {
            Self::Checked { cgroup, workspace } => CleanupResult::Checked {
                cgroup: *cgroup,
                workspace: *workspace,
            },
            Self::Failed(error) => CleanupResult::Failed(error),
        }
    }
}

pub struct CleanupWork {
    intent: CleanupIntent,
    instance: Instance,
    resources: OwnedResources,
    slot: Slot,
    attempt: u64,
}

impl CleanupWork {
    pub(super) fn new(
        intent: CleanupIntent,
        instance: Instance,
        resources: OwnedResources,
        slot: Slot,
        attempt: u64,
    ) -> Self {
        Self {
            intent,
            instance,
            resources,
            slot: slot.arm(Completion::Lost(Source::Cleanup(intent, attempt))),
            attempt,
        }
    }

    pub fn intent(&self) -> CleanupIntent {
        self.intent
    }
    pub fn instance(&self) -> &Instance {
        &self.instance
    }
    pub fn resources(&self) -> OwnedResources {
        self.resources
    }
    /// Local dispatch identity: a duplicated receipt from an earlier attempt
    /// of the same durable intent must not settle this one.
    pub fn attempt(&self) -> u64 {
        self.attempt
    }

    pub fn finish(mut self, report: CleanupReport) {
        self.slot
            .send(Completion::Cleanup(self.intent, report, self.attempt));
    }
}

pub struct ExecWork {
    id: ExecId,
    argv: Vec<OsString>,
    cancel: watch::Receiver<bool>,
    output: mpsc::Sender<ExecFrame>,
    slot: Slot,
}

impl ExecWork {
    pub(super) fn new(
        id: ExecId,
        argv: Vec<OsString>,
        cancel: watch::Receiver<bool>,
        output: mpsc::Sender<ExecFrame>,
        slot: Slot,
    ) -> Self {
        Self {
            id,
            argv,
            cancel,
            output,
            slot: slot.arm(Completion::Lost(Source::Exec(id))),
        }
    }

    pub fn id(&self) -> ExecId {
        self.id
    }
    pub fn argv(&self) -> &[OsString] {
        &self.argv
    }
    pub fn cancellation(&self) -> watch::Receiver<bool> {
        self.cancel.clone()
    }

    /// Full output does not consume control or completion capacity. The native
    /// owner retains the rejected frame and observes cancellation separately.
    pub fn try_output(&self, frame: ExecFrame) -> Result<(), mpsc::error::TrySendError<ExecFrame>> {
        self.output.try_send(frame)
    }

    pub(crate) fn output_capacity(&self) -> usize {
        self.output.capacity()
    }

    pub(crate) fn output_closed(&self) -> bool {
        self.output.is_closed()
    }

    /// Used only when all outstanding credit has arrived and the queue is full.
    /// Do not retain a reservation: the returned capacity becomes wire credit.
    pub(crate) async fn wait_output_space(&self) {
        let _ = self.output.reserve().await;
    }

    pub fn finish(mut self, result: ExecEnd) {
        self.slot.send(Completion::Exec(self.id, result));
    }
}
