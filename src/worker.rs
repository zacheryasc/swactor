use crate::Instant;
use std::any::Any;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::Error;
use crate::actor::{
    ActorAddress, AnyActor, ContextInner, Ctx, CtxStats, Environment, ExitValue, SpawnRequest,
    StopReason, StopSignal, StopWithSignal, SystemInfo,
};
use crate::admin::{
    ActorStatus, ActorSummary, AdminCommand, AdminError, AdminResult, InspectActorResponse,
    ListActorsResponse, OperationResult,
};
use crate::channel::Receiver;
use crate::delivery::{AddrBuildHasher, AddrMap, Envelope, TickContext, WorkerId};
use crate::stats::{ActorSnapshot, StatsHook, StatsSnapshotKind, TickTiming, WorkerStats};
use crate::trace::{DropReason, TraceCtx};

use crate::extension::WorkerExtension;
use crate::runtime::RuntimeShared;
const ACTOR_ACTIVITY_INTERVAL: Duration = Duration::from_millis(250);
const ACTOR_CENSUS_INTERVAL: Duration = Duration::from_secs(15);

/// Whether an actor should be skipped during `tick_all`.
pub(crate) fn should_skip_actor(poisoned: bool, stopping: bool, suspended: bool) -> bool {
    poisoned || stopping || suspended
}

/// Whether `on_stop` should fire for an actor being cleaned up.
pub(crate) fn is_on_stop_eligible(stopping: bool, poisoned: bool) -> bool {
    stopping && !poisoned
}

/// Determine the `StopReason` for a dead actor based on its flags.
pub(crate) fn determine_stop_reason(poisoned: bool, has_exit_value: bool) -> StopReason {
    if poisoned {
        StopReason::Panicked
    } else if has_exit_value {
        StopReason::Completed
    } else {
        StopReason::Normal
    }
}

/// Route a runtime-injected message (extension output, death notification) to
/// its destination: same-worker pool first, then the owning worker's transfer
/// queue, then the non-local (inbox/transport) seam.
fn route_runtime_message(
    pool: &mut ActorPool,
    tc: &TickContext,
    dest: ActorAddress,
    msg: Box<dyn Any + Send>,
) {
    if pool.contains(&dest) {
        pool.deliver(tc.trace, &dest, msg);
    } else {
        match tc.worker_of(&dest) {
            Some(w) => tc.transfer_tx(w).send(Envelope::new(dest, msg)),
            None => {
                let _ = tc.route_nonlocal(dest, msg);
            }
        }
    }
}

/// Park ingress by destination. Installing a spawn makes its FIFO runnable;
/// items for uninstalled actors never consume retry budget.
struct DeferredIngress<T> {
    by_actor: AddrMap<VecDeque<T>>,
    ready: VecDeque<ActorAddress>,
    len: usize,
    prefer_ready: bool,
}

impl<T> DeferredIngress<T> {
    fn new() -> Self {
        Self {
            by_actor: HashMap::with_hasher(AddrBuildHasher),
            ready: VecDeque::new(),
            len: 0,
            prefer_ready: false,
        }
    }

    fn on_spawn(&mut self, actor: ActorAddress) {
        if self.by_actor.contains_key(&actor) {
            self.ready.push_back(actor);
        }
    }

    fn dispatch_or_park(
        &mut self,
        pool: &mut ActorPool,
        tc: &TickContext,
        actor: Option<ActorAddress>,
        item: T,
        apply: impl FnOnce(&mut ActorPool, &TickContext, T),
    ) {
        if let Some(actor) = actor
            && (self.by_actor.contains_key(&actor)
                || (!pool.contains(&actor) && tc.worker_of(&actor) == Some(tc.worker_id())))
        {
            // Even after installation, newer items cannot overtake the FIFO.
            self.by_actor.entry(actor).or_default().push_back(item);
            self.len += 1;
        } else {
            apply(pool, tc, item);
        }
    }

    fn drain(
        &mut self,
        pool: &mut ActorPool,
        tc: &TickContext,
        rx: &Receiver<T>,
        target: impl Fn(&T) -> Option<ActorAddress>,
        apply: impl Fn(&mut ActorPool, &TickContext, T),
    ) -> bool {
        let budget = tc.config.worker_ingress_budget;
        let mut count = 0;
        while budget == 0 || count < budget {
            // Alternate fresh and runnable work, including across budget-one passes.
            if (!self.prefer_ready || self.ready.is_empty())
                && let Some(item) = rx.try_recv()
            {
                self.dispatch_or_park(pool, tc, target(&item), item, &apply);
                self.prefer_ready = true;
            } else if let Some(actor) = self.ready.pop_front() {
                let queue = self.by_actor.get_mut(&actor).expect("runnable FIFO");
                let item = queue.pop_front().expect("nonempty FIFO");
                if queue.is_empty() {
                    self.by_actor.remove(&actor);
                } else {
                    self.ready.push_back(actor);
                }
                self.len -= 1;
                apply(pool, tc, item);
                self.prefer_ready = false;
            } else {
                break;
            }
            count += 1;
        }
        count != 0
    }
}

/// A worker owns a disjoint set of actors and processes them via [`Worker::try_tick`].
///
/// Each worker is owned by exactly one execution host (a [`SingleThreadRuntime`]
/// or an engine driver) and requires only `Send`, not `Sync`.
pub struct Worker {
    pub(crate) id: WorkerId,
    pub(crate) shared: Arc<RuntimeShared>,
    pub(crate) pool: ActorPool,
    transfer_rx: Receiver<Envelope>,
    spawn_rx: Receiver<SpawnRequest>,
    admin_rx: Receiver<AdminCommand>,
    pub(crate) stats: Arc<WorkerStats>,
    /// Reusable scratch buffer for building per-actor snapshots.
    snapshot_buf: Vec<ActorSnapshot>,
    /// Last activity snapshot handed to the observer.
    last_activity_snapshot: Option<Instant>,
    /// Last periodic reconciliation census handed to the observer.
    last_census_snapshot: Option<Instant>,
    /// Per-worker extension (e.g., timer wheel). Created by RuntimeExtension factory.
    pub(crate) worker_ext: Option<Box<dyn WorkerExtension>>,
    /// True if the previous tick did work — ensures one full tick follows a productive
    /// tick so pending_local messages delivered to mailboxes get drained.
    has_backlog: bool,
    deferred_transfers: DeferredIngress<Envelope>,
    deferred_admin: DeferredIngress<AdminCommand>,
}

impl Worker {
    pub(crate) fn new(
        id: WorkerId,
        shared: Arc<RuntimeShared>,
        transfer_rx: Receiver<Envelope>,
        spawn_rx: Receiver<SpawnRequest>,
        admin_rx: Receiver<AdminCommand>,
        stats: Arc<WorkerStats>,
    ) -> Self {
        Self {
            id,
            shared,
            pool: ActorPool::new(),
            transfer_rx,
            spawn_rx,
            admin_rx,
            stats,
            snapshot_buf: Vec::new(),
            last_activity_snapshot: None,
            last_census_snapshot: None,
            worker_ext: None,
            has_backlog: false,
            deferred_transfers: DeferredIngress::new(),
            deferred_admin: DeferredIngress::new(),
        }
    }

    pub(crate) fn has_work(&self) -> bool {
        self.has_backlog
            || !self.spawn_rx.is_empty()
            || !self.transfer_rx.is_empty()
            || !self.deferred_transfers.ready.is_empty()
            || !self.admin_rx.is_empty()
            || !self.deferred_admin.ready.is_empty()
            || self
                .worker_ext
                .as_ref()
                .is_some_and(|extension| extension.has_pending_work())
    }

    /// Register the host for ingress and return the next non-ingress deadline.
    /// Call after an idle tick. Register before checking the queues so a send
    /// racing the transition to sleep can never strand work.
    pub fn prepare_park(
        &self,
        waker: &std::task::Waker,
        extension_poll: Duration,
    ) -> Option<Duration> {
        self.transfer_rx.register(waker);
        self.spawn_rx.register(waker);
        self.admin_rx.register(waker);
        if !self.transfer_rx.is_empty() || !self.spawn_rx.is_empty() || !self.admin_rx.is_empty() {
            return Some(Duration::ZERO);
        }
        let census = self
            .last_census_snapshot
            .map(|last| ACTOR_CENSUS_INTERVAL.saturating_sub(last.elapsed()));
        // Extensions can have their own sources of work that do not pass
        // through the queues. Preserve their existing polling guarantee.
        if self.worker_ext.is_some() {
            Some(census.map_or(extension_poll, |time| time.min(extension_poll)))
        } else {
            census
        }
    }

    /// Run one synchronous worker pass. Returns `true` if any work was done.
    ///
    /// This is the only core worker transition. The owning host calls it; the
    /// worker never drives itself.
    pub fn try_tick(&mut self) -> bool {
        let wid = self.id;
        self.stats.count(&self.stats.ticks, 1);
        self.stats.record_queue_depths(
            self.transfer_rx.len() + self.deferred_transfers.len,
            self.transfer_rx.overflow_len(),
            self.spawn_rx.len(),
            self.admin_rx.len() + self.deferred_admin.len,
        );

        // Fast idle path: only the infrequent reconciliation census can be due.
        // Between censuses this adds no actor iteration or allocation.
        if !self.has_work() {
            let stats_started = self.stats.control.start_timing();
            Self::publish_actor_stats(
                self.id,
                self.shared.stats_hook.get().map(Arc::as_ref),
                &mut self.pool,
                &mut self.snapshot_buf,
                (
                    &mut self.last_activity_snapshot,
                    &mut self.last_census_snapshot,
                ),
                false,
            );
            self.stats.record_stats_hook(stats_started);
            return false;
        }

        // Build the routing context from disjoint fields so the mutable
        // per-pass state (pool, queues, extension) can still be borrowed below.
        let shared = &self.shared;
        let tc = TickContext {
            address_map: &shared.address_map,
            spawn_txs: &shared.spawn_txs,
            transfer_txs: &shared.transfer_txs,
            inbox_registry: &shared.inbox_registry,
            config: &shared.config,
            extension: shared.extension.get().map(|a| a.as_ref()),
            process_output_observer: shared.process_output_observer.get(),
            worker_stats: &self.stats,
            trace: TraceCtx::from_shared(shared),
            num_workers: shared.worker_stats.len(),
            worker_id: wid,
            created_at: shared.created_at,
            #[cfg(feature = "transport")]
            remote_sink: shared.remote_sink.get().map(|a| a.as_ref()),
        };

        #[cfg(feature = "tracing")]
        let _span = tracing::trace_span!("worker.tick", worker_id = wid.index()).entered();

        let mut did_work = false;
        let t0 = self.stats.control.start_timing();

        // 1. Drain spawn queue → add actors to pool
        did_work |= Self::drain_spawns(
            &mut self.pool,
            &self.spawn_rx,
            &tc,
            &mut self.deferred_transfers,
            &mut self.deferred_admin,
        );
        let t1 = self.stats.control.start_timing();

        // 2. Deliver transfer ingress, parking items for budget-delayed spawns.
        did_work |= self.deferred_transfers.drain(
            &mut self.pool,
            &tc,
            &self.transfer_rx,
            |envelope| Some(envelope.dest()),
            Self::deliver_transfer,
        );
        let t2 = self.stats.control.start_timing();

        // 3. Drain admin queue → inspect or mutate worker-owned slots before handlers
        did_work |= self.deferred_admin.drain(
            &mut self.pool,
            &tc,
            &self.admin_rx,
            Self::admin_target,
            Self::apply_admin_command,
        );

        // 4. Fire per-worker extension (e.g., timers) → deliver before tick_all
        let ext_msgs: Vec<_> = self
            .worker_ext
            .as_mut()
            .map(|ext| ext.on_tick())
            .unwrap_or_default();
        for (dest, msg) in ext_msgs {
            route_runtime_message(&mut self.pool, &tc, dest, msg);
            did_work = true;
        }

        // 5. Tick all actors with WorkerContext
        let pending_local: RefCell<Vec<(ActorAddress, Box<dyn Any + Send>)>> =
            RefCell::new(Vec::new());
        let stop_requests: RefCell<Vec<ActorAddress>> = RefCell::new(Vec::new());
        let stop_with_values: RefCell<Vec<(ActorAddress, ExitValue)>> = RefCell::new(Vec::new());
        let suspend_requests: RefCell<Vec<ActorAddress>> = RefCell::new(Vec::new());
        let worker_requests: RefCell<Vec<Box<dyn Any + Send>>> = RefCell::new(Vec::new());

        let processed;
        {
            let worker_ctx = WorkerContext {
                tc: &tc,
                pending_local: &pending_local,
                stop_requests: &stop_requests,
                stop_with_values: &stop_with_values,
                suspend_requests: &suspend_requests,
                worker_requests: &worker_requests,
                stats: &self.stats,
            };
            let work = self
                .pool
                .tick_all(&worker_ctx, &self.stats, tc.config.actor_message_budget);
            processed = work.processed;
            self.stats.record_actors(work.visited, work.active);
            if processed > 0 {
                did_work = true;
            }
        }
        let t3 = self.stats.control.start_timing();

        #[cfg(feature = "tracing")]
        if processed > 0 {
            tracing::debug!(
                worker_id = wid.index(),
                messages_processed = processed,
                "worker.tick_all"
            );
        }

        // 6. Drain spawn queue again — actors spawned during step 5
        //    must be in the pool before pending_local delivery.
        did_work |= Self::drain_spawns(
            &mut self.pool,
            &self.spawn_rx,
            &tc,
            &mut self.deferred_transfers,
            &mut self.deferred_admin,
        );
        let t4 = self.stats.control.start_timing();

        // 7. Drain pending_local buffer → deliver to local actors
        let pending = pending_local.into_inner();
        if !pending.is_empty() {
            did_work = true;
        }
        for (addr, msg) in pending {
            self.deferred_transfers.dispatch_or_park(
                &mut self.pool,
                &tc,
                Some(addr),
                Envelope::new(addr, msg),
                Self::deliver_transfer,
            );
        }

        // 7.5. Process worker extension requests from handlers (e.g., timer scheduling)
        if let Some(ext) = &mut self.worker_ext {
            for request in worker_requests.into_inner() {
                ext.handle_request(request);
            }
        }

        let t5 = self.stats.control.start_timing();

        // 8. Publish cheap aggregate stats. Per-actor telemetry is emitted once
        // cleanup has made the worker transition complete.
        if did_work {
            let mailbox_depth = self.pool.total_mailbox_depth();
            self.stats
                .num_actors
                .store(self.pool.len(), Ordering::Relaxed);
            self.stats
                .total_mailbox_depth
                .store(mailbox_depth, Ordering::Relaxed);
            self.stats.record_mailbox_depth(mailbox_depth);
            self.stats
                .count(&self.stats.messages_processed, processed as u64);
        }

        let t6 = self.stats.control.start_timing();
        if did_work {
            self.stats.count(&self.stats.busy_ticks, 1);
        }
        if let [
            Some((generation, t0)),
            Some((g1, t1)),
            Some((g2, t2)),
            Some((g3, t3)),
            Some((g4, t4)),
            Some((g5, t5)),
            Some((g6, t6)),
        ] = [t0, t1, t2, t3, t4, t5, t6]
            && [g1, g2, g3, g4, g5, g6].iter().all(|g| *g == generation)
            && self.stats.control.is_detailed_generation(generation)
        {
            self.stats
                .record_tick_duration(generation, t6.duration_since(t0).as_nanos() as u64);
            self.stats.push_tick_timing(TickTiming {
                generation,
                phase_us: [
                    t1.duration_since(t0).as_micros() as u64,
                    t2.duration_since(t1).as_micros() as u64,
                    t3.duration_since(t2).as_micros() as u64,
                    t4.duration_since(t3).as_micros() as u64,
                    t5.duration_since(t4).as_micros() as u64,
                    t6.duration_since(t5).as_micros() as u64,
                ],
                messages_processed: processed,
                did_work,
            });
        }

        #[cfg(feature = "tracing")]
        if did_work {
            tracing::debug!(
                worker_id = wid.index(),
                num_actors = self.pool.len(),
                mailbox_depth = self.pool.total_mailbox_depth(),
                messages_processed = processed,
                "worker.stats"
            );
        }

        // 9. Clean up poisoned and stopping actors before publishing per-actor
        if self.pool.has_vital_dirty() {
            let stats_started = self.stats.control.start_timing();
            Self::publish_actor_stats(
                self.id,
                shared.stats_hook.get().map(Arc::as_ref),
                &mut self.pool,
                &mut self.snapshot_buf,
                (
                    &mut self.last_activity_snapshot,
                    &mut self.last_census_snapshot,
                ),
                did_work,
            );
            self.stats.record_stats_hook(stats_started);
        }

        // state, so observers see one complete transition.
        let cleaned_dead = Self::cleanup_dead_actors(
            &mut self.pool,
            &mut self.worker_ext,
            &mut self.deferred_transfers,
            &tc,
        );
        if cleaned_dead {
            did_work = true;
            self.stats
                .num_actors
                .store(self.pool.len(), Ordering::Relaxed);
            self.stats
                .total_mailbox_depth
                .store(self.pool.total_mailbox_depth(), Ordering::Relaxed);
        }

        let stats_started = self.stats.control.start_timing();
        Self::publish_actor_stats(
            self.id,
            shared.stats_hook.get().map(Arc::as_ref),
            &mut self.pool,
            &mut self.snapshot_buf,
            (
                &mut self.last_activity_snapshot,
                &mut self.last_census_snapshot,
            ),
            did_work,
        );
        self.stats.record_stats_hook(stats_started);

        self.has_backlog = did_work;
        did_work
    }

    fn publish_actor_stats(
        worker_id: WorkerId,
        hook: Option<&dyn StatsHook>,
        pool: &mut ActorPool,
        snapshot_buf: &mut Vec<ActorSnapshot>,
        deadlines: (&mut Option<Instant>, &mut Option<Instant>),
        activity_possible: bool,
    ) {
        let (last_activity_snapshot, last_census_snapshot) = deadlines;
        let Some(hook) = hook else {
            return;
        };
        // This clock drives observer publication cadence, not metrics timing.
        let now = Instant::now();
        let census = last_census_snapshot
            .is_none_or(|last| now.duration_since(last) >= ACTOR_CENSUS_INTERVAL);
        let activity = activity_possible
            && last_activity_snapshot
                .is_none_or(|last| now.duration_since(last) >= ACTOR_ACTIVITY_INTERVAL);
        let vital = pool.take_vital_dirty();
        if !census && !activity && !vital {
            return;
        }

        pool.actor_snapshots_into(snapshot_buf, activity);
        let kind = match (activity, census) {
            (true, true) => StatsSnapshotKind::ACTIVITY_AND_CENSUS,
            (true, false) => StatsSnapshotKind::ACTIVITY,
            (false, true) => StatsSnapshotKind::CENSUS,
            (false, false) => StatsSnapshotKind::VITAL,
        };
        hook.on_snapshot(worker_id.index(), snapshot_buf, kind);
        if activity {
            *last_activity_snapshot = Some(now);
        }
        if census {
            *last_census_snapshot = Some(now);
        }
    }

    fn drain_spawns(
        pool: &mut ActorPool,
        spawn_rx: &Receiver<SpawnRequest>,
        tc: &TickContext,
        deferred_transfers: &mut DeferredIngress<Envelope>,
        deferred_admin: &mut DeferredIngress<AdminCommand>,
    ) -> bool {
        let mut did_work = false;
        let mut count = 0usize;
        #[cfg(feature = "tracing")]
        let mut spawn_count: usize = 0;
        let budget = tc.config.worker_ingress_budget;
        while let Some(mut req) = spawn_rx.try_recv() {
            if let Some(ext) = tc.extension {
                req.env = ext.on_spawn(
                    req.addr,
                    req.parent,
                    req.env,
                    tc.created_at.elapsed().as_millis() as u64,
                );
            }
            deferred_transfers.on_spawn(req.addr);
            deferred_admin.on_spawn(req.addr);
            pool.insert(req);
            #[cfg(feature = "tracing")]
            {
                spawn_count += 1;
            }
            did_work = true;
            count += 1;
            if budget != 0 && count >= budget {
                break;
            }
        }
        #[cfg(feature = "tracing")]
        if spawn_count > 0 {
            tracing::debug!(
                worker_id = tc.worker_id().index(),
                count = spawn_count,
                "worker.spawns_drained"
            );
        }
        did_work
    }

    fn deliver_transfer(pool: &mut ActorPool, tc: &TickContext, envelope: Envelope) {
        pool.deliver(tc.trace, &envelope.dest(), envelope.into_payload());
    }

    fn admin_target(cmd: &AdminCommand) -> Option<ActorAddress> {
        match cmd {
            AdminCommand::ListActors { .. } => None,
            AdminCommand::InspectActor { actor, .. }
            | AdminCommand::GetActorState { actor, .. }
            | AdminCommand::ReplaceActorState { actor, .. }
            | AdminCommand::StopActor { actor, .. }
            | AdminCommand::SuspendActor { actor, .. }
            | AdminCommand::ResumeActor { actor, .. } => Some(*actor),
        }
    }

    fn send_admin_reply<T: crate::actor::Message>(
        tc: &TickContext,
        reply_to: ActorAddress,
        result: AdminResult<T>,
    ) {
        let _ = tc
            .inbox_registry
            .try_deliver(tc.trace, reply_to, Box::new(result));
    }

    fn apply_admin_command(pool: &mut ActorPool, tc: &TickContext, cmd: AdminCommand) {
        match cmd {
            AdminCommand::ListActors { acc } => {
                let Some(acc) = acc.upgrade() else {
                    return;
                };
                let completed = {
                    let mut state = acc.state.lock();
                    let Some(pending) = state.as_mut() else {
                        return;
                    };
                    pool.actor_summaries_into(&mut pending.summaries, tc.worker_id);
                    pending.remaining -= 1;
                    if pending.remaining == 0 {
                        state.take()
                    } else {
                        None
                    }
                };
                if let Some(completed) = completed {
                    let message = (completed.reply)(ListActorsResponse {
                        actors: completed.summaries,
                    });
                    if let Some(worker) = tc.worker_of(&completed.reply_to) {
                        tc.transfer_tx(worker)
                            .send(Envelope::new(completed.reply_to, message));
                    } else {
                        let _ =
                            tc.inbox_registry
                                .try_deliver(tc.trace, completed.reply_to, message);
                    }
                }
            }
            AdminCommand::InspectActor { actor, reply_to } => {
                let result = pool
                    .actor_summary(actor, tc.worker_id)
                    .map(|summary| InspectActorResponse { summary });
                Self::send_admin_reply(tc, reply_to, result);
            }
            AdminCommand::GetActorState {
                actor,
                reply_to,
                get,
                not_found,
            } => {
                let boxed = match pool.get_actor_erased(actor) {
                    Some(erased) => get(actor, erased, erased.metadata()),
                    None => not_found(actor),
                };
                let _ = tc.inbox_registry.try_deliver(tc.trace, reply_to, boxed);
            }
            AdminCommand::ReplaceActorState {
                actor,
                reply_to,
                replace,
            } => {
                let result = match pool.get_actor_erased_mut(actor) {
                    Some(erased) => {
                        let metadata = erased.metadata();
                        replace(erased, metadata)
                    }
                    None => Err(AdminError::ActorNotFound { actor }),
                };
                Self::send_admin_reply(tc, reply_to, result);
            }
            AdminCommand::StopActor { actor, reply_to } => {
                let result = pool.stop_actor_admin(actor, tc.worker_stats);
                if result.is_ok() {
                    tc.trace.emit_stop(actor, StopReason::Normal);
                }
                Self::send_admin_reply(tc, reply_to, result);
            }
            AdminCommand::SuspendActor { actor, reply_to } => {
                let result = pool.suspend_actor_admin(actor);
                if result.is_ok() {
                    tc.trace.emit_suspend(actor);
                }
                Self::send_admin_reply(tc, reply_to, result);
            }
            AdminCommand::ResumeActor { actor, reply_to } => {
                let result = pool.resume_actor_admin(actor);
                if result.is_ok() {
                    tc.trace.emit_resume(actor);
                }
                Self::send_admin_reply(tc, reply_to, result);
            }
        }
    }

    /// Phase 9: clean up dead actors, deliver death notifications, GC extension state.
    fn cleanup_dead_actors(
        pool: &mut ActorPool,
        worker_ext: &mut Option<Box<dyn WorkerExtension>>,
        deferred_transfers: &mut DeferredIngress<Envelope>,
        tc: &TickContext,
    ) -> bool {
        let cleanup_pending: RefCell<Vec<(ActorAddress, Box<dyn Any + Send>)>> =
            RefCell::new(Vec::new());
        let cleanup_stops: RefCell<Vec<ActorAddress>> = RefCell::new(Vec::new());
        let cleanup_stop_withs: RefCell<Vec<(ActorAddress, ExitValue)>> = RefCell::new(Vec::new());
        let cleanup_suspends: RefCell<Vec<ActorAddress>> = RefCell::new(Vec::new());
        let cleanup_requests: RefCell<Vec<Box<dyn Any + Send>>> = RefCell::new(Vec::new());
        let dead = {
            let cleanup_ctx = WorkerContext {
                tc,
                pending_local: &cleanup_pending,
                stop_requests: &cleanup_stops,
                stop_with_values: &cleanup_stop_withs,
                suspend_requests: &cleanup_suspends,
                worker_requests: &cleanup_requests,
                stats: tc.worker_stats,
            };
            pool.cleanup_dead(&cleanup_ctx, tc.trace)
        };

        let had_dead = !dead.is_empty();
        if had_dead {
            for (addr, reason, _) in &dead {
                tc.trace.emit_cleanup(*addr, *reason);
                tc.address_map.remove(addr);
            }

            if let Some(ext) = tc.extension {
                let notifications = ext.on_actor_death(&dead);
                let dead_addrs: Vec<_> = dead.iter().map(|(a, _, _)| *a).collect();
                ext.cleanup_dead(&dead_addrs);
                for (dest, msg) in notifications {
                    route_runtime_message(pool, tc, dest, msg);
                }
            }

            tc.worker_stats
                .num_actors
                .store(pool.len(), Ordering::Relaxed);
        }

        // Deliver any messages sent during on_stop callbacks.
        for (addr, msg) in cleanup_pending.into_inner() {
            deferred_transfers.dispatch_or_park(
                pool,
                tc,
                Some(addr),
                Envelope::new(addr, msg),
                Self::deliver_transfer,
            );
        }

        // GC per-worker extension state for dead actors
        if let Some(ext) = worker_ext {
            let dead_addrs: Vec<ActorAddress> = dead.iter().map(|(a, _, _)| *a).collect();
            ext.gc_dead(&dead_addrs);
        }

        had_dead
    }
}

/// The `ContextInner` impl for in-worker sends.
///
/// Same-worker sends are staged in `pending_local` (eligible next pass).
/// Cross-worker sends move an `Envelope` into the target worker's transfer
/// queue. Non-actor addresses route to the inbox registry / transport seam.
struct WorkerContext<'a> {
    tc: &'a TickContext<'a>,
    pending_local: &'a RefCell<Vec<(ActorAddress, Box<dyn Any + Send>)>>,
    stop_requests: &'a RefCell<Vec<ActorAddress>>,
    stop_with_values: &'a RefCell<Vec<(ActorAddress, ExitValue)>>,
    suspend_requests: &'a RefCell<Vec<ActorAddress>>,
    worker_requests: &'a RefCell<Vec<Box<dyn Any + Send>>>,
    stats: &'a WorkerStats,
}

impl ContextInner for WorkerContext<'_> {
    fn send_any(&self, addr: ActorAddress, msg: Box<dyn Any + Send>) -> Result<(), Error> {
        match self.tc.worker_of(&addr) {
            Some(w) if w == self.tc.worker_id() => {
                self.stats.count(&self.stats.local_sends, 1);
                self.pending_local.borrow_mut().push((addr, msg));
                Ok(())
            }
            Some(w) => {
                // Cross-worker: move the payload through shared memory.
                self.stats.count(&self.stats.local_sends, 1);
                self.tc.transfer_tx(w).send(Envelope::new(addr, msg));
                Ok(())
            }
            None => {
                self.stats.count(&self.stats.inbox_sends, 1);
                self.tc.route_nonlocal(addr, msg)
            }
        }
    }

    fn spawn_any(&self, request: SpawnRequest) {
        // ctx.spawn pins the child to the current worker.
        self.tc
            .address_map
            .insert(request.addr, self.tc.worker_id());
        self.tc.spawn_tx(self.tc.worker_id()).send(request);
    }

    fn request_stop(&self, addr: ActorAddress) {
        self.stop_requests.borrow_mut().push(addr);
    }

    fn request_stop_with(&self, addr: ActorAddress, value: ExitValue) {
        self.stop_with_values.borrow_mut().push((addr, value));
    }

    fn request_suspend(&self, addr: ActorAddress) {
        self.suspend_requests.borrow_mut().push(addr);
    }

    fn post_worker_request(&self, request: Box<dyn Any + Send>) {
        self.worker_requests.borrow_mut().push(request);
    }

    fn extension(&self) -> Option<&dyn crate::extension::RuntimeExtension> {
        self.tc.extension
    }

    fn process_output_observer(
        &self,
    ) -> Option<std::sync::Arc<dyn crate::process_observer::ProcessOutputObserver>> {
        self.tc.process_output_observer.cloned()
    }

    fn system_info(&self) -> SystemInfo {
        SystemInfo {
            worker_id: self.tc.worker_id().index(),
            num_workers: self.tc.num_workers,
            total_actors: self.tc.address_map.len(),
            uptime_ms: self.tc.created_at.elapsed().as_millis() as u64,
        }
    }
}

struct ActorSlot {
    mailbox: VecDeque<Box<dyn Any + Send>>,
    actor: Box<dyn AnyActor>,
    poisoned: bool,
    /// Graceful stop requested (via StopSignal).
    stopping: bool,
    /// Whether on_start has been called for this actor.
    started: bool,
    /// Actor is suspended — messages queue but are not processed.
    suspended: bool,
    last_msg_type: Option<&'static str>,
    messages_processed: u64,
    /// Highest mailbox depth observed since the previous activity snapshot.
    mailbox_max_depth: usize,
    /// Per-message-type counters (bounded to 32 entries).
    msg_type_counts: HashMap<&'static str, u64>,
    /// Address of the actor that spawned this one, or `None` for externally-spawned actors.
    parent_addr: Option<ActorAddress>,
    /// Inherited environment from parent (or empty for runtime-spawned actors).
    env: Environment,
    /// Typed exit value set by `ctx.stop_with()`.
    exit_value: Option<ExitValue>,
}

/// Work observed by one `tick_all` pass.
struct TickWork {
    processed: usize,
    visited: usize,
    active: usize,
}

/// Per-worker actor storage. Owns per-actor mailboxes.
pub(crate) struct ActorPool {
    actors: AddrMap<ActorSlot>,
    /// Population or poison state changed since the previous observer call.
    vital_dirty: bool,
}

impl ActorPool {
    pub fn new() -> Self {
        Self {
            actors: HashMap::with_hasher(AddrBuildHasher),
            vital_dirty: false,
        }
    }

    pub fn insert(&mut self, req: SpawnRequest) {
        self.actors.insert(
            req.addr,
            ActorSlot {
                mailbox: VecDeque::with_capacity(16),
                actor: req.actor,
                poisoned: false,
                stopping: false,
                started: false,
                suspended: false,
                last_msg_type: None,
                messages_processed: 0,
                mailbox_max_depth: 0,
                msg_type_counts: HashMap::new(),
                parent_addr: req.parent,
                env: req.env,
                exit_value: None,
            },
        );
        self.vital_dirty = true;
    }

    /// Deliver a type-erased message to the actor at `addr`.
    /// Returns `true` if the actor exists (message enqueued; type check deferred to tick).
    pub fn deliver(
        &mut self,
        trace: TraceCtx<'_>,
        addr: &ActorAddress,
        msg: Box<dyn Any + Send>,
    ) -> bool {
        if let Some(slot) = self.actors.get_mut(addr) {
            // Intercept control signals for suspended actors: they skip tick_all
            // so we must handle resume/stop at delivery time.
            if slot.suspended {
                if msg.is::<StopSignal>() {
                    slot.stopping = true;
                    slot.mailbox.clear();
                    trace.emit_stop(*addr, StopReason::Normal);
                    return true;
                }
                if msg.is::<StopWithSignal>() {
                    if let Ok(sig) = msg.downcast::<StopWithSignal>() {
                        slot.exit_value = Some(sig.0);
                    }
                    slot.stopping = true;
                    slot.mailbox.clear();
                    trace.emit_stop(*addr, StopReason::Completed);
                    return true;
                }
            }
            let message_type = if trace.enabled() {
                Some(slot.actor.metadata().message_type_name)
            } else {
                None
            };
            trace.emit_deliver(*addr, message_type);
            slot.mailbox.push_back(msg);
            slot.mailbox_max_depth = slot.mailbox_max_depth.max(slot.mailbox.len());
            true
        } else {
            trace.emit_drop(*addr, None, DropReason::NoSuchActor);
            false
        }
    }

    fn get_actor_erased(&self, addr: ActorAddress) -> Option<&dyn AnyActor> {
        self.actors.get(&addr).map(|slot| slot.actor.as_ref())
    }

    fn get_actor_erased_mut(
        &mut self,
        addr: ActorAddress,
    ) -> Option<&mut (dyn AnyActor + 'static)> {
        self.actors.get_mut(&addr).map(|slot| slot.actor.as_mut())
    }

    fn actor_summary_from_slot(
        address: ActorAddress,
        slot: &ActorSlot,
        worker: WorkerId,
    ) -> ActorSummary {
        let metadata = slot.actor.metadata();
        ActorSummary {
            address,
            actor_type: metadata.actor_type_name,
            message_type: metadata.message_type_name,
            worker_id: worker.index(),
            parent: slot.parent_addr,
            mailbox_depth: slot.mailbox.len(),
            status: ActorStatus {
                started: slot.started,
                suspended: slot.suspended,
                stopping: slot.stopping,
                poisoned: slot.poisoned,
            },
            last_message_type: slot.last_msg_type,
            messages_handled: slot.messages_processed,
        }
    }

    fn actor_summary(&self, addr: ActorAddress, worker: WorkerId) -> AdminResult<ActorSummary> {
        self.actors
            .get(&addr)
            .map(|slot| Self::actor_summary_from_slot(addr, slot, worker))
            .ok_or(AdminError::ActorNotFound { actor: addr })
    }

    fn actor_summaries_into(&self, out: &mut Vec<ActorSummary>, worker: WorkerId) {
        out.extend(
            self.actors
                .iter()
                .map(|(&addr, slot)| Self::actor_summary_from_slot(addr, slot, worker)),
        );
    }

    fn suspend_actor_admin(&mut self, addr: ActorAddress) -> AdminResult<OperationResult> {
        match self.actors.get_mut(&addr) {
            Some(slot) => {
                slot.suspended = true;
                Ok(OperationResult { applied: true })
            }
            None => Err(AdminError::ActorNotFound { actor: addr }),
        }
    }

    fn resume_actor_admin(&mut self, addr: ActorAddress) -> AdminResult<OperationResult> {
        match self.actors.get_mut(&addr) {
            Some(slot) => {
                slot.suspended = false;
                Ok(OperationResult { applied: true })
            }
            None => Err(AdminError::ActorNotFound { actor: addr }),
        }
    }

    fn stop_actor_admin(
        &mut self,
        addr: ActorAddress,
        stats: &WorkerStats,
    ) -> AdminResult<OperationResult> {
        match self.actors.get_mut(&addr) {
            Some(slot) => {
                if !slot.stopping {
                    stats.count(&stats.stops, 1);
                }
                slot.stopping = true;
                slot.mailbox.clear();
                Ok(OperationResult { applied: true })
            }
            None => Err(AdminError::ActorNotFound { actor: addr }),
        }
    }

    /// Tick all actors in the pool. Returns the number of messages processed.
    ///
    /// Each actor processes up to `budget` messages per tick (0 = unlimited).
    /// This prevents a single hot actor from starving others on the same worker.
    fn tick_all(
        &mut self,
        wctx: &WorkerContext<'_>,
        stats: &WorkerStats,
        budget: usize,
    ) -> TickWork {
        let mut count = 0;
        let mut visited = 0;
        let mut active = 0;
        let trace = wctx.tc.trace;
        for (&addr, slot) in self.actors.iter_mut() {
            visited += 1;
            let snap_depth = slot.mailbox.len();
            if snap_depth != 0 {
                active += 1;
            }
            if should_skip_actor(slot.poisoned, slot.stopping, slot.suspended) {
                // Discard all messages for poisoned/stopping actors (not suspended — those queue)
                if slot.poisoned || slot.stopping {
                    slot.mailbox.clear();
                }
                continue;
            }
            // New actors still need on_start even when no message is waiting.
            if slot.started && snap_depth == 0 {
                continue;
            }

            debug_assert!(
                !slot.poisoned && !slot.stopping && !slot.suspended,
                "G4: non-processable actor reached processing"
            );

            #[cfg(feature = "tracing")]
            let _actor_span = tracing::trace_span!("actor.tick", actor_addr = %addr).entered();

            // Snapshot self-stats before creating Ctx
            let snap_processed = slot.messages_processed;
            let mut snap_type_counts: Vec<(&'static str, u64)> =
                slot.msg_type_counts.iter().map(|(&k, &v)| (k, v)).collect();
            snap_type_counts.sort_by_key(|&(_, count)| Reverse(count));

            let ctx = Ctx::new(
                wctx,
                addr,
                slot.parent_addr,
                slot.env.clone(),
                CtxStats {
                    messages_processed: snap_processed,
                    mailbox_depth: snap_depth,
                    msg_type_counts: snap_type_counts,
                },
                trace,
            );

            // Call on_start once, before first message
            if !slot.started {
                trace.emit_start(addr);
                let start_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    slot.actor.on_start(&ctx);
                }));
                slot.started = true;
                if start_result.is_err() {
                    stats.count(&stats.panics, 1);
                    eprintln!("swactor: actor {addr} panicked in on_start — poisoned");
                    #[cfg(feature = "tracing")]
                    tracing::error!(actor_addr = %addr, "actor.on_start_panicked");
                    slot.poisoned = true;
                    self.vital_dirty = true;
                    slot.mailbox.clear();
                    continue;
                }
                // Check if on_start requested stop or stop_with
                {
                    let stops = wctx.stop_requests.borrow();
                    if !stops.is_empty() && stops.contains(&addr) {
                        drop(stops);
                        slot.stopping = true;
                        stats.count(&stats.stops, 1);
                        slot.mailbox.clear();
                        // Check for stop_with value
                        let mut sws = wctx.stop_with_values.borrow_mut();
                        let mut reason = StopReason::Normal;
                        if let Some(pos) = sws.iter().position(|(a, _)| *a == addr) {
                            let (_, val) = sws.swap_remove(pos);
                            slot.exit_value = Some(val);
                            reason = StopReason::Completed;
                        }
                        drop(sws);
                        trace.emit_stop(addr, reason);
                        continue;
                    }
                }
                // Check if on_start requested stop_with (without plain stop)
                {
                    let mut sws = wctx.stop_with_values.borrow_mut();
                    if let Some(pos) = sws.iter().position(|(a, _)| *a == addr) {
                        let (_, val) = sws.swap_remove(pos);
                        slot.exit_value = Some(val);
                        slot.stopping = true;
                        stats.count(&stats.stops, 1);
                        slot.mailbox.clear();
                        trace.emit_stop(addr, StopReason::Completed);
                        continue;
                    }
                }
                // Check if on_start requested suspend
                {
                    let suspends = wctx.suspend_requests.borrow();
                    if !suspends.is_empty() && suspends.contains(&addr) {
                        drop(suspends);
                        slot.suspended = true;
                        trace.emit_suspend(addr);
                        continue;
                    }
                }
            }

            let mut actor_count = 0usize;
            while let Some(msg) = slot.mailbox.pop_front() {
                // Intercept StopSignal (from external runtime.stop_actor)
                if msg.is::<StopSignal>() {
                    slot.stopping = true;
                    stats.count(&stats.stops, 1);
                    slot.mailbox.clear();
                    #[cfg(feature = "tracing")]
                    tracing::info!(actor_addr = %addr, "actor.stop_requested");
                    trace.emit_stop(addr, StopReason::Normal);
                    break;
                }

                // Intercept StopWithSignal (from external runtime)
                if msg.is::<StopWithSignal>() {
                    if let Ok(sig) = msg.downcast::<StopWithSignal>() {
                        slot.exit_value = Some(sig.0);
                    }
                    slot.stopping = true;
                    stats.count(&stats.stops, 1);
                    slot.mailbox.clear();
                    trace.emit_stop(addr, StopReason::Completed);
                    break;
                }

                let handler_type = if trace.enabled() {
                    Some(slot.actor.metadata().message_type_name)
                } else {
                    None
                };
                trace.emit_begin(addr, handler_type);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    slot.actor.handle_any(&ctx, msg)
                }));
                match result {
                    Ok(None) => {
                        stats.count(&stats.type_mismatches, 1);
                        trace.emit_mismatch(addr, handler_type);
                    }
                    Err(_) => {
                        stats.count(&stats.panics, 1);
                        slot.mailbox.clear();
                        eprintln!(
                            "swactor: actor {addr} panicked — poisoned, future messages will be discarded"
                        );
                        #[cfg(feature = "tracing")]
                        tracing::error!(actor_addr = %addr, "actor.panicked");
                        slot.poisoned = true;
                        self.vital_dirty = true;
                        slot.mailbox.clear();
                        trace.emit_end_panic(addr);
                        break;
                    }
                    Ok(Some(type_name)) => {
                        slot.last_msg_type = Some(type_name);
                        slot.messages_processed += 1;
                        // Track per-type counts (bounded to 32 distinct types)
                        if slot.msg_type_counts.len() < 32
                            || slot.msg_type_counts.contains_key(type_name)
                        {
                            *slot.msg_type_counts.entry(type_name).or_insert(0) += 1;
                        }
                        trace.emit_end_ok(addr, Some(type_name));
                    }
                }
                count += 1;
                actor_count += 1;

                // Check if handler requested self-stop or stop_with
                {
                    let stops = wctx.stop_requests.borrow();
                    let has_stop = !stops.is_empty() && stops.contains(&addr);
                    drop(stops);

                    let mut sws = wctx.stop_with_values.borrow_mut();
                    let sw_pos = sws.iter().position(|(a, _)| *a == addr);

                    if has_stop || sw_pos.is_some() {
                        let reason = if sw_pos.is_some() {
                            StopReason::Completed
                        } else {
                            StopReason::Normal
                        };
                        if let Some(pos) = sw_pos {
                            let (_, val) = sws.swap_remove(pos);
                            slot.exit_value = Some(val);
                        }
                        drop(sws);
                        slot.stopping = true;
                        stats.count(&stats.stops, 1);
                        slot.mailbox.clear();
                        trace.emit_stop(addr, reason);
                        break;
                    }
                    drop(sws);
                }

                // Check if handler requested suspend
                {
                    let suspends = wctx.suspend_requests.borrow();
                    if !suspends.is_empty() && suspends.contains(&addr) {
                        drop(suspends);
                        slot.suspended = true;
                        trace.emit_suspend(addr);
                        break; // stop processing this actor's messages this tick
                    }
                }

                if budget > 0 && actor_count >= budget {
                    break;
                }
            }
        }
        TickWork {
            processed: count,
            visited,
            active,
        }
    }

    pub fn len(&self) -> usize {
        self.actors.len()
    }

    pub fn contains(&self, addr: &ActorAddress) -> bool {
        self.actors.contains_key(addr)
    }

    pub fn total_mailbox_depth(&self) -> usize {
        self.actors.values().map(|slot| slot.mailbox.len()).sum()
    }

    /// Remove poisoned and stopping actors, returning their addresses, stop reasons,
    /// and optional exit values.
    /// Called after tick_all so the caller can clean up the address map.
    ///
    /// For stopping actors: calls `on_stop()` before removal (wrapped in catch_unwind).
    /// For poisoned actors: `on_stop()` is NOT called (state may be corrupt).
    pub fn cleanup_dead(
        &mut self,
        inner: &dyn ContextInner,
        trace: TraceCtx<'_>,
    ) -> Vec<(ActorAddress, StopReason, Option<ExitValue>)> {
        let dead_addrs: Vec<ActorAddress> = self
            .actors
            .iter()
            .filter(|(_, slot)| slot.poisoned || slot.stopping)
            .map(|(&addr, _)| addr)
            .collect();
        let mut dead = Vec::with_capacity(dead_addrs.len());
        for addr in dead_addrs {
            if let Some(mut slot) = self.actors.remove(&addr) {
                self.vital_dirty = true;
                let reason = determine_stop_reason(slot.poisoned, slot.exit_value.is_some());
                // Call on_stop for gracefully stopping actors only
                debug_assert!(
                    slot.poisoned || slot.stopping,
                    "G4: non-dead actor reached cleanup_dead"
                );
                if is_on_stop_eligible(slot.stopping, slot.poisoned) {
                    let mut type_counts: Vec<(&'static str, u64)> =
                        slot.msg_type_counts.iter().map(|(&k, &v)| (k, v)).collect();
                    type_counts.sort_by_key(|&(_, count)| Reverse(count));
                    let ctx = Ctx::new(
                        inner,
                        addr,
                        slot.parent_addr,
                        slot.env.clone(),
                        CtxStats {
                            messages_processed: slot.messages_processed,
                            mailbox_depth: slot.mailbox.len(),
                            msg_type_counts: type_counts,
                        },
                        trace,
                    );
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        slot.actor.on_stop(&ctx);
                    }));
                }
                dead.push((addr, reason, slot.exit_value.take()));
                // slot is dropped here — actor resources freed
            }
        }
        dead
    }

    /// Fill `out` with complete per-actor state, reusing its top-level
    /// allocation. Activity snapshots begin a new mailbox-maximum window.
    pub fn actor_snapshots_into(&mut self, out: &mut Vec<ActorSnapshot>, reset_mailbox_max: bool) {
        out.clear();
        out.extend(self.actors.iter_mut().map(|(&addr, slot)| {
            let mut type_counts: Vec<(&'static str, u64)> =
                slot.msg_type_counts.iter().map(|(&k, &v)| (k, v)).collect();
            type_counts.sort_by_key(|&(_, count)| Reverse(count));
            let metadata = slot.actor.metadata();
            let snapshot = ActorSnapshot {
                address: addr,
                mailbox_depth: slot.mailbox.len(),
                mailbox_max_depth: slot.mailbox_max_depth.max(slot.mailbox.len()),
                last_msg_type: slot.last_msg_type,
                actor_type: Some(metadata.actor_type_name),
                message_type: Some(metadata.message_type_name),
                messages_processed: slot.messages_processed,
                poisoned: slot.poisoned,
                message_type_counts: type_counts,
            };
            if reset_mailbox_max {
                slot.mailbox_max_depth = slot.mailbox.len();
            }
            snapshot
        }));
    }

    fn has_vital_dirty(&self) -> bool {
        self.vital_dirty
    }

    fn take_vital_dirty(&mut self) -> bool {
        std::mem::take(&mut self.vital_dirty)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::StopReason;

    #[test]
    fn lifecycle_decision_helpers_cover_all_inputs() {
        let mut skip_combinations = 0;
        for poisoned in [false, true] {
            for stopping in [false, true] {
                for suspended in [false, true] {
                    assert_eq!(
                        should_skip_actor(poisoned, stopping, suspended),
                        poisoned || stopping || suspended
                    );
                    skip_combinations += 1;
                }
            }
        }
        assert_eq!(skip_combinations, 8);

        let mut on_stop_combinations = 0;
        for stopping in [false, true] {
            for poisoned in [false, true] {
                assert_eq!(
                    is_on_stop_eligible(stopping, poisoned),
                    stopping && !poisoned
                );
                on_stop_combinations += 1;
            }
        }
        assert_eq!(on_stop_combinations, 4);

        let mut reason_combinations = 0;
        for poisoned in [false, true] {
            for has_exit_value in [false, true] {
                let expected = if poisoned {
                    StopReason::Panicked
                } else if has_exit_value {
                    StopReason::Completed
                } else {
                    StopReason::Normal
                };
                assert_eq!(determine_stop_reason(poisoned, has_exit_value), expected);
                reason_combinations += 1;
            }
        }
        assert_eq!(reason_combinations, 4);
    }

    #[test]
    fn bounded_lifecycle_model_preserves_callback_invariants() {
        #[derive(Clone, Copy)]
        enum Step {
            Tick,
            RequestStop,
            Poison,
            Suspend,
            Resume,
            Cleanup,
        }

        #[derive(Clone, Copy, Default)]
        struct ActorProbe {
            started: bool,
            stopping: bool,
            poisoned: bool,
            suspended: bool,
            removed: bool,
            on_start_count: u8,
            handle_count: u8,
            on_stop_count: u8,
            handled_after_on_stop: bool,
        }

        impl ActorProbe {
            fn apply(&mut self, step: Step) {
                if self.removed {
                    return;
                }

                match step {
                    Step::Tick => {
                        let eligible =
                            !should_skip_actor(self.poisoned, self.stopping, self.suspended);
                        if !self.started && eligible {
                            self.started = true;
                            self.on_start_count += 1;
                        }
                        if self.started && eligible {
                            if self.on_stop_count > 0 {
                                self.handled_after_on_stop = true;
                            }
                            self.handle_count += 1;
                        }
                    }
                    Step::RequestStop => {
                        self.stopping = true;
                    }
                    Step::Poison => {
                        self.poisoned = true;
                    }
                    Step::Suspend => {
                        self.suspended = true;
                    }
                    Step::Resume => {
                        self.suspended = false;
                    }
                    Step::Cleanup => {
                        if self.stopping || self.poisoned {
                            if is_on_stop_eligible(self.stopping, self.poisoned) {
                                self.on_stop_count += 1;
                            }
                            self.removed = true;
                        }
                    }
                }
            }

            fn assert_invariants(self) {
                assert!(self.on_start_count <= 1, "on_start fired more than once");
                assert!(self.on_stop_count <= 1, "on_stop fired more than once");
                assert!(
                    !self.handled_after_on_stop,
                    "handle fired after on_stop cleanup"
                );
                if self.handle_count > 0 {
                    assert!(self.started, "handle fired before on_start");
                }
                if self.on_stop_count > 0 {
                    assert!(self.removed, "on_stop fired without cleanup");
                    assert!(!self.poisoned, "poisoned actor ran on_stop");
                }
            }
        }

        fn walk(depth: usize, state: ActorProbe, checked: &mut usize) {
            state.assert_invariants();
            *checked += 1;

            if depth == 0 {
                return;
            }

            for step in [
                Step::Tick,
                Step::RequestStop,
                Step::Poison,
                Step::Suspend,
                Step::Resume,
                Step::Cleanup,
            ] {
                let mut next = state;
                next.apply(step);
                walk(depth - 1, next, checked);
            }
        }

        let mut checked = 0;
        walk(6, ActorProbe::default(), &mut checked);
        assert_eq!(checked, 55_987);
    }
}
