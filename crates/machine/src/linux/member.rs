//! Production composition of the serialized ledger and the Linux native owners.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::Runtime;
use swactor_engine::{ActorTimer, EngineHandle, TaskSpawner};
use tokio::sync::{mpsc, oneshot, watch};

use super::host::{Diagnostic, Host, cgroup, workspace};
use super::launch::{self, ExecTiming, Guest, Launcher};
use super::teardown;
use crate::model::{InstanceId, StoreId, WorkspacePoolId};
use crate::protocol::workspace::{FailureCode, Key, ReplyOp, Request, RequestOp};
use crate::service::{
    Budget, ExecWork, FenceWork, HostReadiness, HostStatus, Limits, NativeWork, Recovery, Service,
    ServiceError, ServiceOwner, SetupReport, SetupWork,
};
use crate::store::{Ledger, OwnedResources, ResourceId};

const FENCE_LIMIT: Duration = Duration::from_secs(45);
const FENCE_RETRY: Duration = Duration::from_millis(100);
const CONTROL_LIMIT: Duration = Duration::from_secs(10);
const TIMING: ExecTiming = ExecTiming {
    startup: Duration::from_secs(30),
    cancellation_grace: Duration::from_millis(500),
    post_leader_drain: Duration::from_secs(2),
};

type Routes = Mutex<BTreeMap<[u8; 16], mpsc::Sender<ExecWork>>>;
type Held = BTreeMap<[u8; 16], OwnedResources>;

pub struct MemberConfig {
    pub host: Host,
    pub ledger_directory: PathBuf,
    pub store_id: StoreId,
    pub workspace_mounts: PathBuf,
}

/// Systemd's full-unit stop is the process fence across member lifetimes.
pub fn delegated_cgroup() -> Result<PathBuf, Diagnostic> {
    cgroup::systemd_subtree()
}

pub struct Member {
    control: MemberControl,
    owner: ServiceOwner,
    stop: watch::Sender<bool>,
    joined: oneshot::Receiver<()>,
}

impl Member {
    /// Open the configured ledger, never install it. The service initially
    /// rejects new admission and has no readiness policy; native fencing and
    /// dispatch are owned before the handle is returned.
    pub fn open(
        runtime: &Runtime,
        clock: &EngineHandle,
        tasks: &TaskSpawner,
        config: MemberConfig,
    ) -> Result<Self, Diagnostic> {
        let error = |detail: &dyn std::fmt::Display| Diagnostic::new("member", detail);
        if rustix::process::geteuid().is_root() {
            return Err(error(&"machine member must run unprivileged"));
        }
        if delegated_cgroup()? != config.host.delegated_cgroup {
            return Err(error(
                &"configured cgroup is not the member's delegated systemd unit",
            ));
        }
        let ledger = Ledger::open(&config.ledger_directory, config.store_id)
            .map_err(|failure| Diagnostic::new("ledger", failure))?;
        let held = ledger
            .recovery_resources(&config.host.workspace_pool)
            .map_err(|failure| Diagnostic::new("ledger", failure))?;
        let launcher = Launcher::new(clock, TIMING)?;
        let (service, work, owner) =
            Service::start(runtime, clock, ledger, None, Limits::default())
                .map_err(|failure| error(&failure))?;
        let (stop, stopping) = watch::channel(false);
        let (done, joined) = oneshot::channel();
        let state = Arc::new(Native {
            clock: clock.clone(),
            tasks: tasks.clone(),
            launcher,
            host: Arc::new(config.host),
            store: config.store_id,
            mounts: config.workspace_mounts,
            routes: Routes::default(),
        });
        let native = state.clone();
        let handle = service.clone();
        tasks.spawn(async move {
            native.run(work, handle, stopping, held).await;
            let _ = done.send(());
        });
        Ok(Self {
            control: MemberControl {
                state,
                service,
                runtime: runtime.clone(),
            },
            owner,
            stop,
            joined,
        })
    }

    pub fn service(&self) -> &Service {
        self.control.service()
    }

    pub fn workspace_pool(&self) -> &WorkspacePoolId {
        self.control.workspace_pool()
    }

    pub fn control(&self) -> MemberControl {
        self.control.clone()
    }

    pub async fn refresh(&self, budget: Budget) -> Result<HostStatus, ServiceError> {
        self.control.refresh(budget).await
    }

    pub async fn shutdown(self) -> Result<(), ServiceError> {
        self.stop.send_replace(true);
        let joined = self.joined.await;
        // Keep the state lock until this process joins its native workers. The
        // workspace daemon may still own an accepted operation: the next epoch
        // must fence it even on a normal shutdown.
        self.owner.shutdown().await?;
        joined.map_err(|_| ServiceError::Unavailable)
    }
}

/// A cloneable control handle; the `Member` retains shutdown ownership.
#[derive(Clone)]
pub struct MemberControl {
    state: Arc<Native>,
    service: Service,
    runtime: Runtime,
}

type RefreshResult = Result<HostStatus, ServiceError>;

#[derive(Clone)]
enum RefreshEvent {
    ProbeReturned,
    CallerDeadline,
}

// The actor address identifies this caller, not the native probe. Timing out
// the reply never retracts an admitted probe or settles a workspace fence.
struct RefreshReply {
    probe: oneshot::Receiver<RefreshResult>,
    reply: Option<oneshot::Sender<RefreshResult>>,
}

impl ActorInterface for RefreshReply {
    type Incoming = RefreshEvent;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx<'_>, event: RefreshEvent) {
        if let Some(reply) = self.reply.take() {
            let decision = match event {
                RefreshEvent::ProbeReturned => self
                    .probe
                    .try_recv()
                    .expect("probe deposited before delivery"),
                RefreshEvent::CallerDeadline => Err(ServiceError::Deadline),
            };
            let _ = reply.send(decision);
        }
        ctx.stop_self();
    }
}

struct PendingRefresh<'a> {
    runtime: &'a Runtime,
    actor: ActorAddress,
    deadline: ActorTimer,
}

impl Drop for PendingRefresh<'_> {
    fn drop(&mut self) {
        self.deadline.cancel();
        let _ = self.runtime.stop_actor(self.actor);
    }
}

impl MemberControl {
    pub fn service(&self) -> &Service {
        &self.service
    }

    pub fn workspace_pool(&self) -> &WorkspacePoolId {
        &self.state.host.workspace_pool
    }

    pub async fn refresh(&self, budget: Budget) -> Result<HostStatus, ServiceError> {
        let (returned, probe) = oneshot::channel();
        let (reply, mut decision) = oneshot::channel();
        let actor = self
            .runtime
            .spawn(RefreshReply {
                probe,
                reply: Some(reply),
            })
            .map_err(|_| ServiceError::Unavailable)?;
        let sender = self.runtime.create_sender();
        let _pending = PendingRefresh {
            actor,
            runtime: &self.runtime,
            deadline: self.state.clock.send_after(
                budget.remaining(&self.state.clock),
                sender.clone(),
                actor,
                RefreshEvent::CallerDeadline,
            ),
        };
        let mut recovery = self.service.recovery();
        let refresh = async {
            if !matches!(*recovery.borrow(), Recovery::Fenced { .. }) {
                self.service.retry_fence(budget)?.receive().await?;
                let state = recovery
                    .wait_for(|state| !matches!(state, Recovery::AwaitingFence))
                    .await
                    .map_err(|_| ServiceError::Unavailable)?;
                if !matches!(*state, Recovery::Fenced { .. }) {
                    return Err(ServiceError::Recovering);
                }
            }
            self.state
                .host
                .clone()
                .refresh(&self.service, &self.state.clock, budget)
                .await
        };
        tokio::select! {
            biased;
            result = refresh => {
                let _ = returned.send(result);
                let _ = sender.send_to(actor, RefreshEvent::ProbeReturned);
                decision.await
            }
            result = &mut decision => result,
        }
        .map_err(|_| ServiceError::Unavailable)?
    }
}

struct Native {
    clock: EngineHandle,
    tasks: TaskSpawner,
    launcher: Launcher,
    host: Arc<Host>,
    store: StoreId,
    mounts: PathBuf,
    routes: Routes,
}

impl Native {
    fn budget(&self, limit: Duration) -> Budget {
        Budget::from_remaining(&self.clock, limit).expect("bounded member operation budget")
    }

    async fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, ServiceError> {
        let (send, receive) = oneshot::channel();
        self.clock
            .blocking_work_sender()
            .submit_owned((operation, send), |(operation, send)| {
                let _ = send.send(operation());
            })
            .map_err(|_| ServiceError::Unavailable)?;
        receive.await.map_err(|_| ServiceError::Unavailable)
    }

    async fn run(
        self: Arc<Self>,
        work: NativeWork,
        service: Service,
        mut stopping: watch::Receiver<bool>,
        held: Held,
    ) {
        let NativeWork {
            mut fence,
            mut setup,
            mut cleanup,
            mut exec,
        } = work;
        // Workers each retain a sender until their owned I/O returns. No items
        // are sent: this is a join barrier, not another completion queue.
        let (workers, mut joined) = mpsc::channel::<()>(1);
        let native = self.clone();
        let mut fence_stopping = stopping.clone();
        let running = workers.clone();
        self.tasks.spawn(async move {
            let _worker = running;
            let held = Arc::new(held);
            let mut initial = true;
            loop {
                let work = tokio::select! {
                    _ = stop_requested(&mut fence_stopping) => return,
                    work = fence.recv() => work,
                };
                let Some(work) = work else { return };
                if native
                    .fence(work, &service, held.clone(), &mut fence_stopping)
                    .await
                {
                    if initial {
                        let budget = native.budget(TIMING.startup);
                        match native
                            .host
                            .clone()
                            .refresh(&service, &native.clock, budget)
                            .await
                        {
                            Ok(HostStatus {
                                readiness: HostReadiness::Unready(reason),
                                ..
                            }) => {
                                eprintln!("machine initial readiness: {reason}");
                            }
                            Err(error) => eprintln!("machine initial readiness: {error}"),
                            _ => {}
                        }
                    }
                    return;
                }
                initial = false;
            }
        });
        loop {
            tokio::select! {
                biased;
                _ = stop_requested(&mut stopping) => break,
                work = cleanup.recv() => {
                    let Some(work) = work else { break };
                    let host = self.host.clone();
                    let store = self.store;
                    let budget = self.budget(CONTROL_LIMIT);
                    let worker = workers.clone();
                    let _ = self.clock.blocking_work_sender().submit_owned((work, worker), move |(work, _worker)| {
                        let _ = teardown::cleanup(&host, store, work, budget);
                    });
                }
                work = exec.recv() => {
                    let Some(work) = work else { break };
                    if let Some(route) = self.routes.lock().unwrap().get(&work.id().instance_id.0) {
                        let _ = route.try_send(work);
                    }
                }
                work = setup.recv() => {
                    let Some(work) = work else { break };
                    #[cfg(feature = "fixture")]
                    crate::linux::fixture::dispatch_gate();
                    let native = self.clone();
                    let stopping = stopping.clone();
                    let worker = workers.clone();
                    self.tasks.spawn(async move {
                        let _worker = worker;
                        native.setup(work, stopping).await;
                    });
                }
            }
        }
        drop((setup, cleanup, exec, workers));
        let _ = joined.recv().await;
    }

    async fn fence(
        &self,
        work: FenceWork,
        service: &Service,
        held: Arc<Held>,
        stopping: &mut watch::Receiver<bool>,
    ) -> bool {
        let meta = work.metadata();
        let key = Key {
            store: meta.store_id,
            owner_epoch: meta.owner_epoch,
            sequence: 1,
        };
        match self.fence_native(key, held, stopping).await {
            Ok(ids) => work.verified(key.store, key.owner_epoch, ids),
            Err(error) => {
                eprintln!("machine startup fence: {error}");
                work.failed(error.to_string());
                return false;
            }
        }
        let mut recovery = service.recovery();
        tokio::select! {
            _ = stop_requested(stopping) => false,
            result = recovery.wait_for(|state| !matches!(state, Recovery::AwaitingFence)) => {
                matches!(result.as_deref(), Ok(Recovery::Fenced { .. }))
            }
        }
    }

    async fn fence_native(
        &self,
        key: Key,
        held: Arc<Held>,
        stopping: &mut watch::Receiver<bool>,
    ) -> Result<Box<[InstanceId]>, Diagnostic> {
        let io_error = |error| Diagnostic::new("startup", error);
        let budget = self.budget(FENCE_LIMIT);
        let host = self.host.clone();
        let mut inventory = self
            .blocking(move || cgroup::startup_inventory(&host.delegated_cgroup, budget.deadline()))
            .await
            .map_err(io_error)??;
        for (id, observed) in &inventory {
            if held.get(&id.0).and_then(|binding| binding.cgroup) != Some(*observed) {
                return Err(Diagnostic::new(
                    "cgroup",
                    format_args!("unbound or replaced instance leaf {id:?}"),
                ));
            }
        }
        loop {
            let host = self.host.clone();
            let reply = self
                .blocking(move || {
                    workspace::exchange(
                        &host.workspace_socket,
                        budget,
                        &Request {
                            key,
                            operation: RequestOp::Fence,
                        },
                    )
                })
                .await
                .map_err(io_error)?;
            let retry = match reply {
                Ok(ReplyOp::Fence(Ok(()))) => break,
                Ok(ReplyOp::Fence(Err(FailureCode::RecoveryPending))) => {
                    Diagnostic::new("workspace", "old workspace work has not settled")
                }
                Ok(ReplyOp::Fence(Err(code))) => {
                    return Err(Diagnostic::new(
                        "workspace",
                        format_args!("Fence refused: {code:?}"),
                    ));
                }
                Ok(_) => unreachable!("workspace codec binds the reply variant"),
                Err(
                    error @ workspace::ExchangeError::Protocol(crate::protocol::Error::Version),
                ) => return Err(error.into()),
                Err(error) => error.into(),
            };
            let remaining = budget.remaining(&self.clock);
            if remaining.is_zero() {
                return Err(retry);
            }
            tokio::select! {
                _ = stop_requested(stopping) => return Err(Diagnostic::new("startup", "member is stopping")),
                _ = self.clock.timer(remaining.min(FENCE_RETRY)) => {}
            }
        }
        let host = self.host.clone();
        self.blocking(move || {
            let workspace =
                workspace::audit(&host.workspace_socket, &host.workspace_pool, key, budget)?;
            let mut ids = Vec::with_capacity(inventory.len() + workspace.len());
            ids.extend(inventory.drain(..).map(|(id, _)| id));
            for (id, observed) in workspace {
                let Some(binding) = held.get(&id.0) else {
                    return Err(Diagnostic::new(
                        "workspace",
                        format_args!("unbound workspace {id:?}"),
                    ));
                };
                if let (Some(expected), Some(observed)) = (binding.workspace, observed)
                    && expected != observed
                {
                    return Err(Diagnostic::new(
                        "workspace",
                        format_args!("changed workspace identity for {id:?}"),
                    ));
                }
                ids.push(id);
            }
            ids.sort_unstable_by_key(|id| id.0);
            ids.dedup();
            if let Err(error) = cgroup::enable_delegation(&host.delegated_cgroup) {
                // Missing controllers are readiness failures, not evidence
                // that an old creator survived the audited process fence.
                eprintln!("machine delegation: {error}");
            }
            Ok(ids.into_boxed_slice())
        })
        .await
        .map_err(io_error)?
    }

    async fn setup(self: &Arc<Self>, work: SetupWork, mut stopping: watch::Receiver<bool>) {
        let cancel = work.cancellation();
        if *cancel.borrow() || *stopping.borrow() {
            work.finish(SetupReport::Cancelled, OwnedResources::default());
            return;
        }
        let budget = self.budget(TIMING.startup);
        let native = self.clone();
        let Ok((mut work, prepared)) = self
            .blocking(move || {
                let result = launch::prepare(
                    &native.host,
                    &native.mounts,
                    native.store,
                    work.intent(),
                    work.instance(),
                    budget,
                );
                (work, result)
            })
            .await
        else {
            return;
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return work.finish(SetupReport::Failed(error.to_string()), error.resources);
            }
        };
        let resources = prepared.resources();
        if *cancel.borrow() || *stopping.borrow() {
            drop(prepared);
            return work.finish(SetupReport::Cancelled, resources);
        }
        let starting = match self.launcher.start(prepared, budget) {
            Ok(starting) => starting,
            Err(error) => {
                return work.finish(SetupReport::Failed(error.to_string()), error.resources);
            }
        };
        // Do not abandon startup on cancellation: the helper still owns pins
        // and can enter its leaf until the startup stream is joined.
        let (mut guest, ready) = match starting.wait_ready().await {
            Ok(ready) => ready,
            Err(error) => {
                return work.finish(SetupReport::Failed(error.to_string()), error.resources);
            }
        };
        if *cancel.borrow() || *stopping.borrow() {
            launch::join_process(&self.clock, guest).await;
            return work.finish(SetupReport::Cancelled, resources);
        }
        #[cfg(feature = "fixture")]
        crate::linux::fixture::ready_gate();
        let loss = tokio::select! {
            biased;
            error = guest.idle_loss() => Some(error),
            _ = std::future::ready(()) => None,
        };
        if let Some(error) = loss {
            launch::join_process(&self.clock, guest).await;
            return work.finish(SetupReport::Failed(error.to_string()), resources);
        }
        let id = work.intent().instance_id;
        let observer = work.observe_init().expect("one authoritative init owner");
        let stop = observer.shutdown_requests();
        let (route, receive) = mpsc::channel(1);
        let previous = self.routes.lock().unwrap().insert(id.0, route);
        assert!(previous.is_none(), "duplicate native setup for {id:?}");
        work.finish(SetupReport::Ready(ready), resources);
        let (done, exited) = oneshot::channel();
        let (failed, failure) = oneshot::channel();
        let streams = async {
            let reason = tokio::select! {
                biased;
                reason = stop_failure(failure) => reason,
                reason = supervise(&mut guest, receive, &mut stopping) => reason,
            };
            self.routes.lock().unwrap().remove(&id.0);
            observer.lost(reason);
            launch::join_process(&self.clock, guest).await;
            drop(done);
        };
        let stop = async {
            if let Err(error) = self
                .stop_guest(stop, resources.cgroup.expect("launched leaf"), exited)
                .await
            {
                // An unresponsive stream cannot prevent the normal cleanup
                // worker from recording the failure or accepting a later retry.
                let _ = failed.send(error);
            }
        };
        tokio::join!(streams, stop);
    }

    async fn stop_guest(
        &self,
        mut stop: watch::Receiver<Option<crate::store::CleanupIntent>>,
        leaf: ResourceId,
        mut exited: oneshot::Receiver<()>,
    ) -> Result<(), String> {
        loop {
            let intent = tokio::select! {
                biased;
                _ = &mut exited => return Ok(()),
                changed = stop.changed() => {
                    if changed.is_err() { return Ok(()); }
                    *stop.borrow_and_update()
                }
            };
            let Some(intent) = intent else { continue };
            let host = self.host.clone();
            let budget = self.budget(CONTROL_LIMIT);
            return self
                .blocking(move || teardown::stop(&host, intent, leaf, budget))
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string());
        }
    }
}

async fn stop_requested(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

async fn stop_failure(failure: oneshot::Receiver<String>) -> String {
    match failure.await {
        Ok(reason) => reason,
        Err(_) => std::future::pending().await,
    }
}

async fn supervise(
    guest: &mut Guest,
    mut work: mpsc::Receiver<ExecWork>,
    stop: &mut watch::Receiver<bool>,
) -> String {
    loop {
        let exec = tokio::select! {
            biased;
            _ = stop_requested(stop) => return "member is stopping".into(),
            error = guest.idle_loss() => return error.to_string(),
            exec = work.recv() => match exec {
                Some(exec) => exec,
                None => return "native Exec dispatcher stopped".into(),
            },
        };
        tokio::select! {
            biased;
            _ = stop_requested(stop) => return "member is stopping".into(),
            result = guest.execute(exec) => if let Err(error) = result {
                return error.to_string();
            },
        }
    }
}
