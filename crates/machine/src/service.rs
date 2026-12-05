//! Engine-owned member decision service. The native owners consume bounded, one-shot
//! work receipts; neither transport reply ownership nor a timer settles native work.

use std::ffi::OsString;
use std::num::NonZeroU32;
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use swactor_engine::{EngineHandle, TaskSpawner};
use thiserror::Error;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::model::{CreateRequest, CreateToken, HostCapacity, Offer, Phase, RootfsId};
use crate::protocol::{MAX_DATA_PAYLOAD, init::validate_argv};
use crate::store::{
    Instance, InstanceId, InstanceStatus, Ledger, Metadata, ReadyHost, RootfsGeneration, StoreError,
};

mod owner;
mod refresh;
mod work;
pub use refresh::{HostReadiness, HostStatus, RefreshProbe};
pub use work::{
    CleanupReport, CleanupWork, ExecWork, FenceWork, InitObserver, NativeWork, ReadyObservation,
    SetupReport, SetupWork,
};

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("machine service admission is full")]
    Busy,
    #[error("machine service or native owner is unavailable")]
    Unavailable,
    #[error("new admission is blocked until native startup fencing completes")]
    Recovering,
    #[error("request budget elapsed; resolve a submitted mutation from authoritative state")]
    Deadline,
    #[error("invalid monotonic request budget")]
    InvalidBudget,
    #[error("invalid machine service limits")]
    InvalidLimits,
    #[error("instance is not accepting Exec")]
    NotRunning,
    #[error("Exec requires bounded, NUL-free UTF-8 argv with an absolute executable")]
    InvalidCommand,
    #[error("machine sequence exhausted")]
    SequenceExhausted,
    #[error("host readiness refresh was superseded by a newer probe")]
    ProbeSuperseded,
}

#[derive(Clone, Copy, Debug)]
pub struct Budget(Instant);

impl Budget {
    pub fn from_remaining(
        engine: &EngineHandle,
        remaining: Duration,
    ) -> Result<Self, ServiceError> {
        engine
            .now()
            .to_instant()
            .checked_add(remaining)
            .map(Self)
            .ok_or(ServiceError::InvalidBudget)
    }

    pub fn remaining(self, engine: &EngineHandle) -> Duration {
        self.0.saturating_duration_since(engine.now().to_instant())
    }

    pub(crate) fn deadline(self) -> Instant {
        self.0
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub requests: usize,
    pub control: usize,
    pub status: usize,
    pub instances: usize,
    pub setup: usize,
    pub cleanup: usize,
    pub exec: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            requests: 32,
            control: 16,
            status: 16,
            instances: 64,
            setup: 4,
            cleanup: 4,
            exec: 16,
        }
    }
}

/// Readiness comes from the current member, not from a request or a dashboard view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionPolicy {
    pub capacity: HostCapacity,
    pub rootfs: Vec<(RootfsId, RootfsGeneration)>,
    pub pid_limit: NonZeroU32,
}

impl AdmissionPolicy {
    fn ready(&self) -> ReadyHost<'_> {
        ReadyHost {
            capacity: &self.capacity,
            rootfs: &self.rootfs,
            pid_limit: self.pid_limit,
        }
    }
}

pub struct Reply<T>(oneshot::Receiver<Result<T, ServiceError>>);

impl<T> Reply<T> {
    /// Dropping a pending control reply never rolls back an accepted mutation.
    /// The caller uses its original budget to bound waiting and any transport hops.
    pub async fn receive(self) -> Result<T, ServiceError> {
        self.0.await.map_err(|_| ServiceError::Unavailable)?
    }

    pub fn try_receive(&mut self) -> Option<Result<T, ServiceError>> {
        match self.0.try_recv() {
            Ok(value) => Some(value),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => Some(Err(ServiceError::Unavailable)),
        }
    }
}

type Response<T> = oneshot::Sender<Result<T, ServiceError>>;

#[derive(Debug, PartialEq, Eq)]
pub struct Created {
    pub instance_id: InstanceId,
    pub phase: Phase,
    pub replay: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Status {
    pub stored: InstanceStatus,
    pub revisions: Metadata,
    pub snapshot_seq: u64,
    pub exec_busy: bool,
    pub worker_lost: bool,
    /// A native owner settled, but its receipt was not recorded. An explicit
    /// Terminate can advance this hold without waiting for the original owner.
    pub receipt_retryable: bool,
}

pub enum ResourceQuery {
    Summary,
    Topology,
    Offered,
    Held(Option<InstanceId>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResourceContent {
    Summary {
        offer: Offer,
        recovery: Recovery,
    },
    Topology,
    Offered(Offer),
    Held {
        instance: Option<Instance>,
        more: bool,
    },
}

/// One resource page and its source revisions, captured at the same ordering point.
#[derive(Debug, PartialEq, Eq)]
pub struct Resources {
    pub revisions: Metadata,
    pub snapshot_seq: u64,
    pub host: HostStatus,
    pub content: ResourceContent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecId {
    pub instance_id: InstanceId,
    pub owner_epoch: i64,
    pub sequence: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ExecEnd {
    Exited(i32),
    Signaled { number: u8, core_dumped: bool },
    Failed(String),
    Cancelled,
    IncompleteOutput { limit: Duration },
    InitLost(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecStream {
    Stdout,
    Stderr,
}

pub const EXEC_OUTPUT_SLOTS: usize = 8;

#[derive(Debug, PartialEq, Eq)]
pub struct ExecFrame {
    pub stream: ExecStream,
    bytes: Box<[u8]>,
}

impl ExecFrame {
    pub fn new(stream: ExecStream, bytes: &[u8]) -> Option<Self> {
        (bytes.len() <= MAX_DATA_PAYLOAD).then(|| Self {
            stream,
            bytes: bytes.into(),
        })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ExecEvent {
    Output(ExecFrame),
    Terminal(ExecEnd),
}

/// One output owner. Losing it requests cancellation independently of output and
/// request admission. Only the worker's settlement clears the lease.
pub struct ExecTicket {
    id: ExecId,
    terminal: oneshot::Receiver<ExecEnd>,
    output: mpsc::Receiver<ExecFrame>,
    cancel: watch::Sender<bool>,
    done: bool,
}

impl ExecTicket {
    pub fn id(&self) -> ExecId {
        self.id
    }

    /// Output admitted before settlement is delivered before the one terminal result.
    pub async fn next(&mut self) -> Result<Option<ExecEvent>, ServiceError> {
        if self.done {
            return Ok(None);
        }
        if let Some(frame) = self.output.recv().await {
            return Ok(Some(ExecEvent::Output(frame)));
        }
        let end = (&mut self.terminal).await;
        self.done = true;
        end.map(|result| Some(ExecEvent::Terminal(result)))
            .map_err(|_| ServiceError::Unavailable)
    }

    pub fn try_next(&mut self) -> Result<Option<ExecEvent>, ServiceError> {
        if self.done {
            return Ok(None);
        }
        match self.output.try_recv() {
            Ok(frame) => return Ok(Some(ExecEvent::Output(frame))),
            Err(mpsc::error::TryRecvError::Empty) => return Ok(None),
            Err(mpsc::error::TryRecvError::Disconnected) => {}
        }
        match self.terminal.try_recv() {
            Ok(end) => {
                self.done = true;
                Ok(Some(ExecEvent::Terminal(end)))
            }
            Err(oneshot::error::TryRecvError::Empty) => Ok(None),
            Err(oneshot::error::TryRecvError::Closed) => {
                self.done = true;
                Err(ServiceError::Unavailable)
            }
        }
    }
}

impl Drop for ExecTicket {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recovery {
    AwaitingFence,
    Fenced { owner_epoch: i64 },
    Failed(String),
}

#[derive(Clone)]
pub struct Service {
    engine: EngineHandle,
    wake: Arc<Notify>,
    requests: mpsc::Sender<(Budget, Request)>,
    control: mpsc::Sender<(Budget, InstanceId, Response<Phase>)>,
    status: mpsc::Sender<(Budget, StatusRequest)>,
    host: watch::Receiver<HostStatus>,
    recovery: watch::Receiver<Recovery>,
    #[cfg(feature = "fixture")]
    fixture_completed: mpsc::Sender<work::Completion>,
}

/// Retain the service's owner at the composition root. Shutdown stops admission,
/// requests cancellation, and drops the ledger on its blocking owner. It does not
/// assert native absence; unfinished effects remain charged in the store.
pub struct ServiceOwner {
    stop: Option<oneshot::Sender<()>>,
    finished: oneshot::Receiver<()>,
}

impl ServiceOwner {
    pub async fn shutdown(mut self) -> Result<(), ServiceError> {
        drop(self.stop.take());
        (&mut self.finished)
            .await
            .map_err(|_| ServiceError::Unavailable)
    }
}

impl Service {
    pub fn start(
        engine: &EngineHandle,
        tasks: &TaskSpawner,
        ledger: Ledger,
        policy: Option<AdmissionPolicy>,
        limits: Limits,
    ) -> Result<(Self, NativeWork, ServiceOwner), ServiceError> {
        if !engine.capabilities().blocking {
            return Err(ServiceError::Unavailable);
        }
        if [
            limits.requests,
            limits.control,
            limits.status,
            limits.instances,
            limits.setup,
            limits.cleanup,
            limits.exec,
        ]
        .into_iter()
        .any(|n| !(1..=4096).contains(&n))
        {
            return Err(ServiceError::InvalidLimits);
        }
        let wake = Arc::new(Notify::new());
        let (requests, request_rx) = mpsc::channel(limits.requests);
        let (control, control_rx) = mpsc::channel(limits.control);
        let (status, status_rx) = mpsc::channel(limits.status);
        let (stop, stop_rx) = oneshot::channel();
        let (done, finished) = oneshot::channel();
        let (recovery_tx, recovery) = watch::channel(Recovery::AwaitingFence);
        let (host_tx, host) = watch::channel(HostStatus::initial(policy));
        let (work, ports) = work::ports(limits, &wake);
        let service = Self {
            engine: engine.clone(),
            wake: wake.clone(),
            requests,
            control,
            status,
            host,
            recovery,
            #[cfg(feature = "fixture")]
            fixture_completed: ports.completed.clone(),
        };
        let refresh = refresh::Owner::new(host_tx);
        let state = owner::Owner::new(
            ledger,
            refresh,
            limits,
            ports,
            owner::Lanes {
                requests: request_rx,
                control: control_rx,
                status: status_rx,
            },
            recovery_tx,
        );
        wake.notify_one(); // Begin fencing even if no client sends a request.
        tasks.spawn(owner::run(engine.clone(), wake, state, stop_rx, done));
        Ok((
            service,
            work,
            ServiceOwner {
                stop: Some(stop),
                finished,
            },
        ))
    }

    /// Replay a captured native completion through the normal result lane in
    /// the disposable fixture. Acknowledgment means the owner handled it.
    #[cfg(feature = "fixture")]
    pub async fn fixture_deliver_cleanup(
        &self,
        intent: crate::store::CleanupIntent,
        report: CleanupReport,
        attempt: u64,
    ) -> Result<(), ServiceError> {
        self.fixture_deliver(work::Completion::Cleanup(intent, report, attempt))
            .await
    }

    /// Queue a fixture completion without waiting for the owner's
    /// acknowledgment; the caller drives the owner through `step()`.
    #[cfg(feature = "fixture")]
    pub fn fixture_send_cleanup(
        &self,
        intent: crate::store::CleanupIntent,
        report: CleanupReport,
        attempt: u64,
    ) -> Result<(), ServiceError> {
        let permit = self
            .fixture_completed
            .try_reserve()
            .map_err(channel_error)?;
        let (done, _acknowledged) = oneshot::channel();
        permit.send(work::Completion::FixtureDelivery(
            Box::new(work::Completion::Cleanup(intent, report, attempt)),
            done,
        ));
        self.wake.notify_one();
        Ok(())
    }

    #[cfg(feature = "fixture")]
    pub async fn fixture_deliver_setup(
        &self,
        intent: crate::store::SetupIntent,
        report: SetupReport,
        resources: crate::store::OwnedResources,
    ) -> Result<(), ServiceError> {
        self.fixture_deliver(work::Completion::Setup(intent, report, resources))
            .await
    }

    #[cfg(feature = "fixture")]
    pub async fn fixture_deliver_exec(&self, id: ExecId, end: ExecEnd) -> Result<(), ServiceError> {
        self.fixture_deliver(work::Completion::Exec(id, end)).await
    }

    #[cfg(feature = "fixture")]
    async fn fixture_deliver(&self, event: work::Completion) -> Result<(), ServiceError> {
        let permit = self
            .fixture_completed
            .try_reserve()
            .map_err(channel_error)?;
        let (done, observed) = oneshot::channel();
        permit.send(work::Completion::FixtureDelivery(Box::new(event), done));
        self.wake.notify_one();
        observed.await.map_err(|_| ServiceError::Unavailable)
    }

    pub fn recovery(&self) -> watch::Receiver<Recovery> {
        self.recovery.clone()
    }

    pub(crate) fn retry_fence(&self, budget: Budget) -> Result<Reply<()>, ServiceError> {
        self.request(budget, Request::RetryFence)
    }

    pub fn host_status(&self) -> watch::Receiver<HostStatus> {
        self.host.clone()
    }

    /// Admit a bounded, source-owned host refresh. Run the probe off the decision owner.
    pub fn begin_refresh(&self, budget: Budget) -> Result<Reply<RefreshProbe>, ServiceError> {
        self.request(budget, Request::Refresh)
    }

    pub fn create(
        &self,
        budget: Budget,
        token: CreateToken,
        request: CreateRequest,
    ) -> Result<Reply<Created>, ServiceError> {
        self.request(budget, |response| Request::Create(token, request, response))
    }

    pub fn put_offer(
        &self,
        budget: Budget,
        revision: i64,
        offer: Offer,
    ) -> Result<Reply<i64>, ServiceError> {
        self.request(budget, |response| Request::Offer(revision, offer, response))
    }

    pub fn exec(
        &self,
        budget: Budget,
        id: InstanceId,
        argv: Vec<OsString>,
    ) -> Result<Reply<ExecTicket>, ServiceError> {
        if validate_argv(argv.iter().map(|arg| arg.as_bytes())).is_err() {
            return Err(ServiceError::InvalidCommand);
        }
        self.request(budget, |response| Request::Exec(id, argv, response))
    }

    pub fn terminate(&self, budget: Budget, id: InstanceId) -> Result<Reply<Phase>, ServiceError> {
        self.enqueue(budget, &self.control, |response| (budget, id, response))
    }

    pub fn describe(&self, budget: Budget, id: InstanceId) -> Result<Reply<Status>, ServiceError> {
        self.enqueue(budget, &self.status, |response| {
            (budget, StatusRequest::Describe(id, response))
        })
    }

    /// Inspect a bounded resource page. Compare source revisions before combining pages.
    pub fn resources(
        &self,
        budget: Budget,
        query: ResourceQuery,
    ) -> Result<Reply<Resources>, ServiceError> {
        self.enqueue(budget, &self.status, |response| {
            (budget, StatusRequest::Resources(query, response))
        })
    }

    fn request<T>(
        &self,
        budget: Budget,
        item: impl FnOnce(Response<T>) -> Request,
    ) -> Result<Reply<T>, ServiceError> {
        self.enqueue(budget, &self.requests, |response| (budget, item(response)))
    }

    fn enqueue<V, T>(
        &self,
        budget: Budget,
        lane: &mpsc::Sender<V>,
        item: impl FnOnce(Response<T>) -> V,
    ) -> Result<Reply<T>, ServiceError> {
        if budget.remaining(&self.engine).is_zero() {
            return Err(ServiceError::Deadline);
        }
        let permit = lane.try_reserve().map_err(channel_error)?;
        let (send, receive) = oneshot::channel();
        permit.send(item(send));
        self.wake.notify_one();
        Ok(Reply(receive))
    }
}

fn channel_error<T>(error: mpsc::error::TrySendError<T>) -> ServiceError {
    match error {
        mpsc::error::TrySendError::Full(_) => ServiceError::Busy,
        mpsc::error::TrySendError::Closed(_) => ServiceError::Unavailable,
    }
}

enum Request {
    Create(CreateToken, CreateRequest, Response<Created>),
    Offer(i64, Offer, Response<i64>),
    Exec(InstanceId, Vec<OsString>, Response<ExecTicket>),
    Refresh(Response<RefreshProbe>),
    RetryFence(Response<()>),
}

enum StatusRequest {
    Describe(InstanceId, Response<Status>),
    Resources(ResourceQuery, Response<Resources>),
}
