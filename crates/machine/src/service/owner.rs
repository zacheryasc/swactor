use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use swactor_engine::EngineHandle;
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};

use super::controller::{Event, Route};
use super::ledger_io::LedgerIo;
use super::refresh;
use super::work::{Completion, FenceResult, FenceWork, Ports, Slot, Source};
use super::{
    Budget, CleanupWork, Created, EXEC_OUTPUT_SLOTS, ExecEnd, ExecId, ExecTicket, ExecWork, Limits,
    Recovery, Request, ResourceContent, ResourceQuery, Resources, Response, ServiceError,
    SetupReport, SetupWork, Status, StatusRequest, channel_error,
};
use crate::model::{CreateRequest, CreateToken, Phase};
use crate::store::{
    CleanupIntent, CleanupResult, CreateOutcome, Instance, InstanceId, LifecycleAction,
    OwnedResources, SetupIntent,
};

struct Live {
    setup: SetupIntent,
    setup_cancel: Option<watch::Sender<bool>>,
    shutdown: watch::Sender<Option<CleanupIntent>>,
    init_alive: Arc<AtomicBool>,
    last_exec: i64,
    exec: Option<Lease>,
    worker_lost: bool,
}

struct CleanupFlight {
    intent: CleanupIntent,
    /// Local dispatch identity; a receipt from an earlier attempt is stale.
    attempt: u64,
    lost: bool,
    /// The native owner finished but the durable result was not recorded. The
    /// lane is free for an explicit retry and unrelated cleanup; the ledger
    /// still holds the intent and its allocation.
    retryable: bool,
}

struct Lease {
    id: ExecId,
    cancel: watch::Sender<bool>,
    // None marks a lost dispatch owner, not a released lease.
    terminal: Option<oneshot::Sender<ExecEnd>>,
}

impl Lease {
    fn matches_active(&self, id: ExecId) -> bool {
        self.id == id && self.terminal.is_some()
    }
}

pub(super) struct Owner {
    ledger: LedgerIo,
    refresh: refresh::Owner,
    limits: Limits,
    ports: Ports,
    route: Route,
    live: BTreeMap<[u8; 16], Live>,
    pending_cleanup: VecDeque<CleanupIntent>,
    setup_used: usize,
    active_cleanup: BTreeMap<[u8; 16], CleanupFlight>,
    /// A settled setup receipt whose durable result could not be recorded.
    /// The creator is gone; an explicit Terminate retries the same receipt.
    retry_setup: BTreeMap<[u8; 16], (SetupIntent, SetupReport, OwnedResources)>,
    next_attempt: u64,
    exec_used: usize,
    snapshot_seq: u64,
    recovery: watch::Sender<Recovery>,
    fence_established: bool,
    recovery_scan: Option<i64>,
}

impl Owner {
    pub fn new(
        ledger: LedgerIo,
        refresh: refresh::Owner,
        limits: Limits,
        ports: Ports,
        route: Route,
        recovery: watch::Sender<Recovery>,
    ) -> Self {
        Self {
            ledger,
            refresh,
            limits,
            ports,
            route,
            live: BTreeMap::new(),
            pending_cleanup: VecDeque::new(),
            setup_used: 0,
            active_cleanup: BTreeMap::new(),
            retry_setup: BTreeMap::new(),
            next_attempt: 0,
            exec_used: 0,
            snapshot_seq: 0,
            recovery,
            fence_established: false,
            recovery_scan: None,
        }
    }

    pub async fn handle(
        &mut self,
        engine: &EngineHandle,
        event: Event,
        slot: Option<OwnedSemaphorePermit>,
    ) {
        // A request admitted by this actor can still be waiting for a
        // blocking worker. Don't start its transaction after the deadline.
        self.ledger.first_access = match &event {
            Event::Request(b, _) | Event::Status(b, _) | Event::Terminate(b, ..) => {
                Some((engine.clone(), *b))
            }
            _ => None,
        };
        match event {
            Event::Start => {
                if let Err(error) = self.request_fence().await {
                    self.recovery_failed(error.to_string());
                }
            }
            Event::Recover => {}
            Event::Fenced(result) => self.apply_fence(result).await,
            Event::Completed(event) => self.completed(event).await,
            Event::Refreshed(event) => {
                let revision = self.refresh.status().revision;
                self.refresh.apply(engine, event);
                if self.refresh.status().revision != revision {
                    self.changed();
                }
            }
            Event::Status(budget, StatusRequest::Describe(id, reply)) => {
                respond(engine, budget, slot, reply, self.describe(id)).await;
            }
            Event::Status(budget, StatusRequest::Resources(query, reply)) => {
                respond(engine, budget, slot, reply, self.resources(query)).await;
            }
            Event::Terminate(budget, id, reply) => {
                respond(engine, budget, slot, reply, self.terminate(id)).await;
            }
            Event::Request(budget, request) => match request {
                Request::Create(token, request, reply) => {
                    respond(engine, budget, slot, reply, self.create(token, request)).await;
                }
                Request::Offer(rev, offer, reply) => {
                    respond(engine, budget, slot, reply, async {
                        let result = self
                            .ledger
                            .query(move |db| db.put_offer(rev, &offer))
                            .await?;
                        self.changed();
                        Ok(result)
                    })
                    .await
                }
                Request::Exec(id, argv, reply) => {
                    if !reply.is_closed() {
                        respond(engine, budget, slot, reply, self.exec(id, argv)).await;
                    }
                }
                Request::Refresh(reply) => {
                    if !reply.is_closed() {
                        respond(engine, budget, slot, reply, async {
                            let metadata = self.ledger.query(|db| db.metadata()).await?;
                            let probe = self.refresh.begin(budget, metadata, &self.route)?;
                            self.changed();
                            Ok(probe)
                        })
                        .await;
                    }
                }
                Request::RetryFence(reply) => {
                    respond(engine, budget, slot, reply, self.retry_fence()).await
                }
            },
        }
        self.ledger.first_access = None;
    }

    pub async fn maintain(&mut self) -> bool {
        let more = self.recover_one().await;
        self.dispatch_cleanup().await;
        more
    }

    async fn request_fence(&mut self) -> Result<(), ServiceError> {
        let metadata = self.ledger.query(|db| db.metadata()).await?;
        self.ports
            .fence
            .try_send(FenceWork::new(metadata, self.route.clone()))
            .map_err(channel_error)
    }

    async fn retry_fence(&mut self) -> Result<(), ServiceError> {
        if !matches!(*self.recovery.borrow(), Recovery::Failed(_)) {
            // Join work already owned by the current attempt.
            return Ok(());
        }
        if self.fence_established {
            // An error reconciling live service state is not a startup
            // failure: the old startup inventory can no longer be trusted.
            return Err(ServiceError::Recovering);
        }
        self.request_fence().await?;
        self.recovery.send_replace(Recovery::AwaitingFence);
        self.changed();
        Ok(())
    }

    async fn apply_fence(&mut self, result: FenceResult) {
        let (store_id, owner_epoch, inventory) = match result {
            FenceResult::Verified {
                store_id,
                owner_epoch,
                inventory,
            } => (store_id, owner_epoch, inventory),
            FenceResult::Failed(reason) => {
                self.recovery_failed(reason);
                return;
            }
        };
        let reconciled = self
            .ledger
            .query(move |db| {
                let meta = db.metadata()?;
                if meta.store_id != store_id || meta.owner_epoch != owner_epoch {
                    return Err(super::StoreError::ForeignStore);
                }
                db.reconcile_epoch(owner_epoch, &inventory)
            })
            .await;
        match reconciled {
            Ok(()) => {
                self.fence_established = true;
                self.recovery_scan = Some(owner_epoch);
                self.recovery.send_replace(Recovery::Fenced { owner_epoch });
                self.changed();
            }
            Err(error) => self.recovery_failed(error.to_string()),
        }
    }

    fn recovery_failed(&mut self, reason: String) {
        self.recovery_scan = None;
        self.recovery.send_replace(Recovery::Failed(reason));
        self.changed();
    }

    fn is_fenced(&self) -> bool {
        matches!(*self.recovery.borrow(), Recovery::Fenced { .. })
    }

    async fn recover_one(&mut self) -> bool {
        let Some(epoch) = self.recovery_scan else {
            return false;
        };
        if self.cleanup_in_flight() >= self.limits.cleanup
            || self
                .pending_cleanup
                .iter()
                .any(|intent| !self.cleanup_blocked(intent.instance_id))
        {
            return false;
        }
        match self
            .ledger
            .query(move |db| {
                db.next_recovery(epoch)?
                    .map(|id| db.terminate(id))
                    .transpose()
            })
            .await
        {
            Ok(Some(action)) => match action {
                action @ LifecycleAction::Cleanup(_) => {
                    self.schedule(action);
                    self.changed();
                    return true;
                }
                _ => self.recovery_failed("recovery did not produce a cleanup intent".into()),
            },
            Ok(None) => self.recovery_scan = None,
            Err(error) => self.recovery_failed(error.to_string()),
        }
        false
    }

    fn changed(&mut self) {
        // Saturated sequences are never published as reused view identities.
        self.snapshot_seq = self.snapshot_seq.saturating_add(1);
    }

    fn view_sequence(&self) -> Result<u64, ServiceError> {
        if self.snapshot_seq == u64::MAX {
            return Err(ServiceError::SequenceExhausted);
        }
        Ok(self.snapshot_seq)
    }

    async fn describe(&mut self, id: InstanceId) -> Result<Status, ServiceError> {
        let snapshot_seq = self.view_sequence()?;
        let (stored, revisions) = self
            .ledger
            .query(move |db| Ok((db.describe_instance(id)?, db.metadata()?)))
            .await?;
        let live = self.live.get(&id.0);
        Ok(Status {
            stored,
            revisions,
            snapshot_seq,
            exec_busy: live.is_some_and(|live| live.exec.is_some()),
            worker_lost: live.is_some_and(|live| live.worker_lost)
                || self
                    .active_cleanup
                    .get(&id.0)
                    .is_some_and(|flight| flight.lost),
            receipt_retryable: self.retry_setup.contains_key(&id.0)
                || self.active_cleanup.get(&id.0).is_some_and(|flight| {
                    flight.retryable && !self.pending_cleanup.contains(&flight.intent)
                }),
        })
    }

    async fn resources(&mut self, query: ResourceQuery) -> Result<Resources, ServiceError> {
        let snapshot_seq = self.view_sequence()?;
        let recovery = self.recovery.borrow().clone();
        let (revisions, content) = self
            .ledger
            .query(move |db| {
                let revisions = db.metadata()?;
                let content = match query {
                    ResourceQuery::Summary => ResourceContent::Summary {
                        offer: db.offer()?,
                        recovery,
                    },
                    ResourceQuery::Topology => ResourceContent::Topology,
                    ResourceQuery::Offered => ResourceContent::Offered(db.offer()?),
                    ResourceQuery::Held(after) => {
                        let (instance, more) = db.held_after(after)?;
                        ResourceContent::Held { instance, more }
                    }
                };
                Ok((revisions, content))
            })
            .await?;
        Ok(Resources {
            revisions,
            snapshot_seq,
            host: self.refresh.status().clone(),
            content,
        })
    }

    async fn create(
        &mut self,
        token: CreateToken,
        request: CreateRequest,
    ) -> Result<Created, ServiceError> {
        let resources = if self.is_fenced() {
            self.reserve_setup()
        } else {
            Err(ServiceError::Recovering)
        };
        let (worker, slot, init) = match resources {
            Ok(resources) => resources,
            Err(error) => {
                return self
                    .ledger
                    .query(move |db| db.replay_create(&token, &request))
                    .await?
                    .map(|instance| created(&instance, true))
                    .ok_or(error);
            }
        };
        let readiness = self.refresh.status().clone();
        match self
            .ledger
            .query(move |db| db.create(&token, &request, readiness.policy()))
            .await?
        {
            CreateOutcome::Replay(instance) => Ok(created(&instance, true)),
            CreateOutcome::Accepted { instance, setup } => {
                let reply = created(&instance, false);
                let (stop, cancel) = watch::channel(false);
                let (shutdown, shutdown_requests) = watch::channel(None);
                let alive = Arc::new(AtomicBool::new(false));
                self.live.insert(
                    instance.id.0,
                    Live {
                        setup,
                        setup_cancel: Some(stop),
                        shutdown,
                        init_alive: alive.clone(),
                        last_exec: 0,
                        exec: None,
                        worker_lost: false,
                    },
                );
                self.setup_used += 1;
                self.changed();
                worker.send(SetupWork::new(
                    setup,
                    instance,
                    cancel,
                    slot,
                    init,
                    alive,
                    shutdown_requests,
                ));
                Ok(reply)
            }
        }
    }

    fn reserve_setup(&self) -> Result<(mpsc::OwnedPermit<SetupWork>, Slot, Slot), ServiceError> {
        if self.live.len() >= self.limits.instances || self.setup_used >= self.limits.setup {
            return Err(ServiceError::Busy);
        }
        let worker = self
            .ports
            .setup
            .clone()
            .try_reserve_owned()
            .map_err(channel_error)?;
        let slot = Slot::reserve(&self.ports.completed, &self.route)?;
        let init = Slot::reserve(&self.ports.init, &self.route)?;
        Ok((worker, slot, init))
    }

    async fn terminate(&mut self, id: InstanceId) -> Result<Phase, ServiceError> {
        let before = self
            .ledger
            .query(move |db| Ok(db.describe_instance(id)?.instance.phase))
            .await?;
        if before == Phase::Terminated {
            return Ok(before);
        }
        if !self.is_fenced() {
            return Err(ServiceError::Recovering);
        }
        // Old instances have no Live slot. Bound explicit retries independently
        // of the slots reserved by newly admitted instances.
        if !self.live.contains_key(&id.0) && self.pending_cleanup.len() >= self.limits.instances {
            return Err(ServiceError::Busy);
        }
        let action = self.ledger.query(move |db| db.terminate(id)).await?;
        self.cancel_exec(id);
        if before != Phase::ShuttingDown || matches!(action, LifecycleAction::Cleanup(_)) {
            self.changed();
        }
        self.schedule(action);
        // A settled setup whose durable result was rolled back is retried only
        // by an explicit request, without relaunching that creator.
        if let LifecycleAction::AwaitSetup(source) = action
            && let Some((stored, report, resources)) = self.retry_setup.remove(&id.0)
        {
            if stored == source {
                let init_alive = self.live.get(&id.0).map(|live| live.init_alive.clone());
                match self
                    .record_setup(source, report, resources, init_alive)
                    .await
                {
                    Ok(Ok(next)) if next != LifecycleAction::Stale => {
                        self.changed();
                        self.schedule(next);
                    }
                    Ok(Err(report)) => {
                        // Still failing: keep the receipt for the next explicit retry.
                        self.retry_setup.insert(id.0, (stored, report, resources));
                    }
                    _ => self.mark_lost(id),
                }
            } else {
                self.retry_setup.insert(id.0, (stored, report, resources));
            }
        }
        // A receipt lost after native removal leaves the durable intent
        // unsettled. An explicit Terminate is the only retry authority; queue
        // it once, and only while no live attempt owns it.
        if let Some(flight) = self.active_cleanup.get(&id.0)
            && flight.retryable
            && !self.pending_cleanup.contains(&flight.intent)
        {
            self.pending_cleanup.push_back(flight.intent);
            self.changed();
        }
        Ok(Phase::ShuttingDown)
    }

    fn cancel_exec(&self, id: InstanceId) {
        if let Some(lease) = self.live.get(&id.0).and_then(|live| live.exec.as_ref()) {
            lease.cancel.send_replace(true);
        }
    }

    fn schedule(&mut self, action: LifecycleAction) {
        match action {
            LifecycleAction::AwaitSetup(setup) => {
                if let Some(stop) = self
                    .live
                    .get(&setup.instance_id.0)
                    .and_then(|live| live.setup_cancel.as_ref())
                {
                    stop.send_replace(true);
                }
            }
            LifecycleAction::Cleanup(intent) => {
                // The durable intent authorizes the independent leaf stop,
                // including while an Exec still owns the streams.
                if let Some(live) = self.live.get(&intent.instance_id.0) {
                    live.shutdown.send_replace(Some(intent));
                }
                self.pending_cleanup.push_back(intent);
            }
            LifecycleAction::None | LifecycleAction::Stale => {}
        }
    }

    fn cleanup_blocked(&self, id: InstanceId) -> bool {
        self.live
            .get(&id.0)
            .and_then(|live| live.exec.as_ref())
            .is_some_and(|lease| lease.terminal.is_some())
    }

    async fn dispatch_cleanup(&mut self) {
        // Wait for the stream owner to settle after the leaf stop requested
        // by schedule(). A lost owner cannot settle; verified whole-instance
        // removal can. Rotate blocked intents to let unrelated work proceed.
        for _ in 0..self.pending_cleanup.len() {
            if self.cleanup_in_flight() >= self.limits.cleanup {
                break;
            }
            let intent = self
                .pending_cleanup
                .pop_front()
                .expect("bounded cleanup pass");
            let id = intent.instance_id;
            if self.cleanup_blocked(id) {
                self.pending_cleanup.push_back(intent);
                continue;
            }
            let worker = match self.ports.cleanup.clone().try_reserve_owned() {
                Ok(worker) => worker,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.pending_cleanup.push_front(intent);
                    break;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    match self
                        .ledger
                        .query(move |db| {
                            db.cleanup_finished(
                                id,
                                intent,
                                CleanupResult::Failed(
                                    "native cleanup owner unavailable before dispatch",
                                ),
                            )
                        })
                        .await
                    {
                        Ok(_) => {
                            self.active_cleanup.remove(&id.0);
                            self.changed();
                        }
                        Err(_) => self.mark_lost(id),
                    }
                    continue;
                }
            };
            let Ok(slot) = Slot::reserve(&self.ports.completed, &self.route) else {
                self.pending_cleanup.push_front(intent);
                break;
            };
            match self.ledger.query(move |db| db.describe_instance(id)).await {
                Ok(status) => {
                    self.active_cleanup.insert(
                        id.0,
                        CleanupFlight {
                            intent,
                            attempt: self.next_attempt,
                            lost: false,
                            retryable: false,
                        },
                    );
                    let attempt = self.next_attempt;
                    self.next_attempt = self.next_attempt.wrapping_add(1);
                    worker.send(CleanupWork::new(
                        intent,
                        status.instance,
                        status.resources,
                        slot,
                        attempt,
                    ));
                }
                Err(_) => self.mark_lost(id),
            }
        }
    }

    async fn exec(
        &mut self,
        id: InstanceId,
        argv: Vec<OsString>,
    ) -> Result<ExecTicket, ServiceError> {
        if self
            .ledger
            .query(move |db| Ok(db.describe_instance(id)?.instance.phase))
            .await?
            != Phase::Running
        {
            return Err(ServiceError::NotRunning);
        }
        let live = self.live.get_mut(&id.0).ok_or(ServiceError::NotRunning)?;
        if !live.init_alive.load(Ordering::Acquire) {
            return Err(ServiceError::NotRunning);
        }
        if live.exec.is_some() || self.exec_used >= self.limits.exec {
            return Err(ServiceError::Busy);
        }
        let sequence = live
            .last_exec
            .checked_add(1)
            .ok_or(ServiceError::SequenceExhausted)?;
        let worker = self
            .ports
            .exec
            .clone()
            .try_reserve_owned()
            .map_err(channel_error)?;
        let slot = Slot::reserve(&self.ports.completed, &self.route)?;
        let (terminal, receive) = oneshot::channel();
        let (output, frames) = mpsc::channel(EXEC_OUTPUT_SLOTS);
        let (stop, cancel) = watch::channel(false);
        let exec = ExecId {
            instance_id: id,
            owner_epoch: live.setup.owner_epoch,
            sequence,
        };
        live.last_exec = sequence;
        live.exec = Some(Lease {
            id: exec,
            cancel: stop.clone(),
            terminal: Some(terminal),
        });
        self.exec_used += 1;
        self.changed();
        worker.send(ExecWork::new(exec, argv, cancel, output, slot));
        Ok(ExecTicket {
            id: exec,
            terminal: receive,
            output: frames,
            cancel: stop,
            done: false,
        })
    }

    // Preserve ownership of the failed receipt; a retry must not launch a new creator.
    async fn record_setup(
        &mut self,
        source: SetupIntent,
        report: SetupReport,
        resources: OwnedResources,
        init_alive: Option<Arc<AtomicBool>>,
    ) -> Result<Result<LifecycleAction, SetupReport>, ServiceError> {
        self.ledger
            .query(move |db| {
                // The init supervisor can disappear while this write is queued.
                // Its live observation is evidence for this transaction, not
                // a snapshot of when the actor dispatched the receipt.
                let result =
                    db.setup_finished_observed(source.instance_id, source, resources, || {
                        let alive = init_alive.is_some_and(|flag| flag.load(Ordering::Acquire));
                        report.as_result(alive)
                    });
                Ok(result.map_err(|_| report))
            })
            .await
    }

    async fn completed(&mut self, event: Completion) {
        match event {
            Completion::Setup(source, report, resources) => {
                let id = source.instance_id;
                let Some(live) = self
                    .live
                    .get(&id.0)
                    .filter(|live| live.setup == source && live.setup_cancel.is_some())
                else {
                    return;
                };
                let alive = Some(live.init_alive.clone());
                match self.record_setup(source, report, resources, alive).await {
                    Ok(Ok(action)) if action != LifecycleAction::Stale => {
                        self.live
                            .get_mut(&id.0)
                            .expect("tracked setup")
                            .setup_cancel = None;
                        self.setup_used -= 1;
                        self.changed();
                        self.schedule(action);
                    }
                    Ok(Err(report)) => {
                        // The creator has settled but its durable result was
                        // rolled back. Free the setup lane for unrelated work,
                        // keep the allocation charged, and retry the same
                        // receipt only on an explicit request.
                        self.live
                            .get_mut(&id.0)
                            .expect("tracked setup")
                            .setup_cancel = None;
                        self.setup_used -= 1;
                        self.retry_setup.insert(id.0, (source, report, resources));
                        self.changed();
                    }
                    _ => self.mark_lost(id),
                }
            }
            Completion::Cleanup(intent, report, attempt) => {
                let id = intent.instance_id;
                if !self.active_cleanup.get(&id.0).is_some_and(|flight| {
                    flight.intent == intent && flight.attempt == attempt && !flight.retryable
                }) {
                    // A duplicated receipt from a superseded attempt must not
                    // settle the attempt that is still outstanding, nor one
                    // whose retry is merely queued behind another cleanup.
                    return;
                }
                match self
                    .ledger
                    .query(move |db| db.cleanup_finished(id, intent, report.as_result()))
                    .await
                {
                    Ok(action) if action != LifecycleAction::Stale => {
                        self.active_cleanup.remove(&id.0);
                        self.changed();
                        if self.live.contains_key(&id.0)
                            && self
                                .ledger
                                .query(move |db| db.describe_instance(id))
                                .await
                                .is_ok_and(|status| status.instance.phase == Phase::Terminated)
                        {
                            let live = self.live.remove(&id.0).expect("tracked instance");
                            if live.exec.is_some() {
                                self.exec_used -= 1;
                            }
                        }
                    }
                    _ => {
                        // Native settlement freed the lane, but the allocation
                        // still needs a committed result. Retry only on request.
                        self.active_cleanup
                            .get_mut(&id.0)
                            .expect("tracked cleanup")
                            .retryable = true;
                        self.changed();
                    }
                }
            }
            #[cfg(feature = "fixture")]
            Completion::FixtureDelivery(event, done) => {
                Box::pin(self.completed(*event)).await;
                let _ = done.send(());
            }
            Completion::Exec(id, result) => {
                let Some(live) = self.live.get_mut(&id.instance_id.0) else {
                    return;
                };
                if !live
                    .exec
                    .as_ref()
                    .is_some_and(|lease| lease.matches_active(id))
                {
                    return;
                }
                let lease = live.exec.take().expect("matching lease");
                let setup = live.setup;
                self.exec_used -= 1;
                self.changed();
                if let ExecEnd::InitLost(reason) = &result {
                    self.init_lost(setup, reason.clone()).await;
                }
                if let Some(reply) = lease.terminal {
                    let _ = reply.send(result);
                }
            }
            Completion::InitLost(source, reason) => self.init_lost(source, reason).await,
            Completion::Lost(Source::Setup(source)) => {
                self.init_lost(source, "setup owner disappeared without settlement".into())
                    .await;
                self.mark_lost(source.instance_id);
            }
            Completion::Lost(Source::Cleanup(intent, attempt)) => {
                if self
                    .active_cleanup
                    .get(&intent.instance_id.0)
                    .is_some_and(|flight| {
                        flight.intent == intent && flight.attempt == attempt && !flight.retryable
                    })
                {
                    self.mark_lost(intent.instance_id);
                }
            }
            Completion::Lost(Source::Exec(id)) => {
                let Some(live) = self.live.get_mut(&id.instance_id.0) else {
                    return;
                };
                let Some(lease) = live.exec.as_mut().filter(|lease| lease.matches_active(id))
                else {
                    return;
                };
                lease.terminal = None;
                live.worker_lost = true;
                let setup = live.setup;
                self.init_lost(setup, "Exec owner disappeared without settlement".into())
                    .await;
            }
        }
    }

    async fn init_lost(&mut self, source: SetupIntent, reason: String) {
        let id = source.instance_id;
        let Some(live) = self.live.get(&id.0).filter(|live| live.setup == source) else {
            return;
        };
        live.init_alive.store(false, Ordering::Release);
        self.cancel_exec(id);
        match self
            .ledger
            .query(move |db| db.init_lost(id, source, &reason))
            .await
        {
            Ok(action) if action != LifecycleAction::Stale => {
                self.changed();
                self.schedule(action);
            }
            _ => self.mark_lost(id),
        }
    }

    /// Only a live attempt consumes a reserved cleanup slot; a discarded
    /// receipt leaves the durable hold in place but not the lane.
    fn cleanup_in_flight(&self) -> usize {
        self.active_cleanup
            .values()
            .filter(|flight| !flight.retryable)
            .count()
    }

    fn mark_lost(&mut self, id: InstanceId) {
        let mut found = false;
        if let Some(live) = self.live.get_mut(&id.0) {
            live.worker_lost = true;
            found = true;
        }
        if let Some(flight) = self.active_cleanup.get_mut(&id.0) {
            flight.lost = true;
            found = true;
        }
        if found {
            self.changed();
        }
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        for live in self.live.values() {
            if let Some(cancel) = &live.setup_cancel {
                cancel.send_replace(true);
            }
            if let Some(lease) = &live.exec {
                lease.cancel.send_replace(true);
            }
        }
    }
}

fn created(instance: &Instance, replay: bool) -> Created {
    Created {
        instance_id: instance.id,
        phase: instance.phase,
        replay,
    }
}

async fn respond<T>(
    engine: &EngineHandle,
    budget: Budget,
    slot: Option<OwnedSemaphorePermit>,
    reply: Response<T>,
    decision: impl Future<Output = Result<T, ServiceError>>,
) {
    if budget.remaining(engine).is_zero() {
        drop(slot);
        let _ = reply.send(Err(ServiceError::Deadline));
        return;
    }
    let result = decision.await;
    drop(slot);
    if budget.remaining(engine).is_zero() {
        drop(result);
        let _ = reply.send(Err(ServiceError::Deadline));
    } else {
        let _ = reply.send(result);
    }
}
