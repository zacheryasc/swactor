//! Real-component executor for the `swactor` core component IR.
//!
//! The executor owns real runtimes, workers, actors, inboxes, admin commands
//! and standard extensions. It records observations only; all expectations are
//! reconstructed by the independent model during replay.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use swactor::actor::{ActorAddress, ActorExited, ActorInterface, Ctx, ExitReason};
use swactor::admin::{
    Admin, AdminError, AdminResult, GetActorStateResponse, InspectActorResponse,
    ListActorsResponse, OperationResult,
};
use swactor::config::RuntimeConfig;
use swactor::runtime::{Ask, Inbox, Runtime, RuntimeParts};
use swactor::std::{CtxWatching, RuntimeGroups, RuntimeNaming, StdExtension};
use swactor::worker::Worker;

use super::case::{
    ActorKind, AdminFailure, Bindings, Case, ChildKind, Instruction, ListedActor, NoteKind,
    NoteObservation, Observation, ObservedStep, Op, Outcome,
};

// ─── Fixture probe ──────────────────────────────────────────────────────────

pub(crate) struct ConcurrencyProbe {
    entered: AtomicBool,
    violations: AtomicUsize,
}

impl ConcurrencyProbe {
    fn new() -> Self {
        Self {
            entered: AtomicBool::new(false),
            violations: AtomicUsize::new(0),
        }
    }

    fn enter(&self) -> EnterGuard<'_> {
        if self.entered.swap(true, Ordering::SeqCst) {
            self.violations.fetch_add(1, Ordering::SeqCst);
        }
        EnterGuard { probe: self }
    }
}

struct EnterGuard<'a> {
    probe: &'a ConcurrencyProbe,
}

impl Drop for EnterGuard<'_> {
    fn drop(&mut self) {
        self.probe.entered.store(false, Ordering::SeqCst);
    }
}

pub(crate) struct LifecycleCounters {
    started: AtomicU64,
    stopped: AtomicU64,
}

impl LifecycleCounters {
    fn new() -> Self {
        Self {
            started: AtomicU64::new(0),
            stopped: AtomicU64::new(0),
        }
    }
}

// ─── Fixture messages ───────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub(crate) enum ControlMsg {
    Echo {
        token: u64,
        reply: ActorAddress,
    },
    Add {
        token: u64,
        delta: u64,
        reply: ActorAddress,
    },
    Probe {
        token: u64,
        reply: ActorAddress,
    },
    Forward {
        target: ActorAddress,
        token: u64,
        reply: ActorAddress,
    },
    Panic,
    StopSelf,
    SpawnChild {
        token: u64,
        reply: ActorAddress,
        kind: ChildKind,
    },
    Watch {
        target: ActorAddress,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct Note {
    token: u64,
    kind: NoteKind,
    value: u64,
    from: ActorAddress,
}

impl Note {
    fn observe(self) -> NoteObservation {
        NoteObservation {
            token: self.token,
            kind: self.kind,
            value: self.value,
            from: self.from.0,
        }
    }
}

fn exit_code(reason: &ExitReason) -> u64 {
    match reason {
        ExitReason::Stopped => 1,
        ExitReason::Panicked => 2,
        ExitReason::NodeDown => 3,
        ExitReason::Completed => 1,
    }
}

// ─── Actors ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub(crate) struct Counter {
    pub(crate) count: u64,
    probe: Arc<ConcurrencyProbe>,
    counters: Arc<LifecycleCounters>,
}

impl ActorInterface for Counter {
    type Incoming = ControlMsg;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.started.fetch_add(1, Ordering::SeqCst);
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        if let ControlMsg::Add {
            token,
            delta,
            reply,
        } = msg
        {
            self.count = self.count.wrapping_add(delta);
            let _ = ctx.send(
                reply,
                Note {
                    token,
                    kind: NoteKind::Count,
                    value: self.count,
                    from: ctx.self_addr(),
                },
            );
        }
    }
}

pub(crate) struct Echo {
    probe: Arc<ConcurrencyProbe>,
    counters: Arc<LifecycleCounters>,
}

impl ActorInterface for Echo {
    type Incoming = ControlMsg;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.started.fetch_add(1, Ordering::SeqCst);
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        match msg {
            ControlMsg::Echo { token, reply } => {
                let _ = ctx.send(
                    reply,
                    Note {
                        token,
                        kind: NoteKind::Echo,
                        value: 0,
                        from: ctx.self_addr(),
                    },
                );
            }
            ControlMsg::Forward {
                target,
                token,
                reply,
            } => {
                let _ = ctx.send(target, ControlMsg::Echo { token, reply });
            }
            _ => {}
        }
    }
}

pub(crate) struct Lifecycle {
    probe: Arc<ConcurrencyProbe>,
    counters: Arc<LifecycleCounters>,
}

impl ActorInterface for Lifecycle {
    type Incoming = ControlMsg;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.started.fetch_add(1, Ordering::SeqCst);
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        match msg {
            ControlMsg::Probe { token, reply } => {
                let _ = ctx.send(
                    reply,
                    Note {
                        token,
                        kind: NoteKind::Probe,
                        value: 1,
                        from: ctx.self_addr(),
                    },
                );
            }
            ControlMsg::StopSelf => ctx.stop_self(),
            _ => {}
        }
    }
}

#[derive(Clone)]
pub(crate) struct ParentChild {
    pub(crate) child: Option<ActorAddress>,
    slot: Arc<Mutex<Option<ActorAddress>>>,
    probe: Arc<ConcurrencyProbe>,
    counters: Arc<LifecycleCounters>,
}

impl ActorInterface for ParentChild {
    type Incoming = ControlMsg;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.started.fetch_add(1, Ordering::SeqCst);
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        let _guard = self.probe.enter();
        self.counters.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        if let ControlMsg::SpawnChild { token, reply, kind } = msg {
            if self.child.is_some() {
                return;
            }
            let child_counters = Arc::new(LifecycleCounters::new());
            let child = match kind {
                ChildKind::Echo => ctx.spawn(Echo {
                    probe: Arc::clone(&self.probe),
                    counters: child_counters,
                }),
                ChildKind::Counter => ctx.spawn(Counter {
                    count: 0,
                    probe: Arc::clone(&self.probe),
                    counters: child_counters,
                }),
            };
            if let Ok(child) = child {
                self.child = Some(child);
                if let Ok(mut slot) = self.slot.lock() {
                    *slot = Some(child);
                }
                let _ = ctx.send(
                    reply,
                    Note {
                        token,
                        kind: NoteKind::ChildSpawned,
                        value: 0,
                        from: ctx.self_addr(),
                    },
                );
            }
        }
    }
}

pub(crate) struct PanicProbe {
    probe: Arc<ConcurrencyProbe>,
}

impl ActorInterface for PanicProbe {
    type Incoming = ControlMsg;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        if matches!(msg, ControlMsg::Panic) {
            panic!("intentional core fuzz panic");
        }
    }
}

pub(crate) struct WatchProbe {
    notify: ActorAddress,
    probe: Arc<ConcurrencyProbe>,
}

impl ActorInterface for WatchProbe {
    type Incoming = ControlMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: ControlMsg) {
        let _guard = self.probe.enter();
        if let ControlMsg::Watch { target } = msg {
            ctx.watch(target);
        }
    }

    fn on_actor_exit(&mut self, ctx: &Ctx, exited: ActorExited) {
        let _guard = self.probe.enter();
        let _ = ctx.send(
            self.notify,
            Note {
                token: 0,
                kind: NoteKind::WatchExited,
                value: exit_code(&exited.reason),
                from: exited.addr,
            },
        );
    }
}

// ─── World ──────────────────────────────────────────────────────────────────

struct World {
    runtime: Runtime,
    workers: Vec<Worker>,
}

impl World {
    fn new(case: &Case) -> Self {
        let parts = RuntimeParts::new(RuntimeConfig {
            worker_count: usize::from(case.worker_count),
            actor_message_budget: case.message_budget,
            channel_buffer_size: super::case::MAX_INSTRUCTIONS,
            ..RuntimeConfig::default()
        })
        .with_extension(Arc::new(StdExtension::new()));
        let runtime = parts.runtime().clone();
        let workers = parts.into_workers();
        Self { runtime, workers }
    }

    fn tick_all(&mut self) {
        for worker in &mut self.workers {
            worker.try_tick();
        }
    }

    fn tick_worker(&mut self, worker: u8) {
        if let Some(worker) = self.workers.get_mut(usize::from(worker)) {
            worker.try_tick();
        }
    }

    fn tick(&mut self, worker: Option<u8>, times: u8) {
        for _ in 0..times {
            match worker {
                Some(worker) => self.tick_worker(worker),
                None => self.tick_all(),
            }
        }
    }
}

fn admin_call<T: swactor::actor::Message>(world: &mut World, admin: Admin<T>) -> AdminResult<T> {
    world.tick_all();
    admin.try_recv().unwrap_or(Err(AdminError::Timeout))
}

fn operation_outcome(result: AdminResult<OperationResult>) -> Outcome {
    match result {
        Ok(result) if result.applied => Outcome::AdminApplied,
        Ok(_) => Outcome::AdminRejected {
            reason: AdminFailure::NotFound,
        },
        Err(error) => Outcome::AdminRejected {
            reason: admin_failure(error),
        },
    }
}

fn admin_failure(error: AdminError) -> AdminFailure {
    match error {
        AdminError::ActorNotFound { .. } => AdminFailure::NotFound,
        AdminError::AddressMismatch { .. } => AdminFailure::AddressMismatch,
        AdminError::TypeMismatch { .. } => AdminFailure::TypeMismatch,
        AdminError::Timeout => AdminFailure::Timeout,
    }
}

// ─── Executor ───────────────────────────────────────────────────────────────

pub(crate) struct Executor {
    world: World,
    probe: Arc<ConcurrencyProbe>,
    inboxes: BTreeMap<u8, Inbox<Note>>,
    asks: BTreeMap<u8, Ask<Note>>,
    actors: BTreeMap<u8, ActorAddress>,
    counters: BTreeMap<u8, Arc<LifecycleCounters>>,
    children: BTreeMap<u8, Arc<Mutex<Option<ActorAddress>>>>,
    bindings: Bindings,
    steps: Vec<ObservedStep>,
}

impl Executor {
    pub(crate) fn new(case: &Case) -> Self {
        Self {
            world: World::new(case),
            probe: Arc::new(ConcurrencyProbe::new()),
            inboxes: BTreeMap::new(),
            asks: BTreeMap::new(),
            actors: BTreeMap::new(),
            counters: BTreeMap::new(),
            children: BTreeMap::new(),
            bindings: Bindings::default(),
            steps: Vec::new(),
        }
    }

    pub(crate) fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation {
            steps: self.steps,
            bindings: self.bindings,
        }
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::CreateInbox { inbox } => {
                let Ok(created) = self.world.runtime.new_inbox::<Note>() else {
                    return Outcome::InboxDropped;
                };
                self.bindings.inboxes.push((*inbox, created.addr().0));
                self.inboxes.insert(*inbox, created);
                Outcome::InboxCreated
            }
            Op::Spawn { actor, kind } => self.spawn(*actor, kind.clone()),
            Op::SendEcho {
                actor,
                token,
                reply,
            } => self.send(
                *actor,
                ControlMsg::Echo {
                    token: *token,
                    reply: self.inbox_address(*reply),
                },
            ),
            Op::SendAdd {
                actor,
                token,
                delta,
                reply,
            } => self.send(
                *actor,
                ControlMsg::Add {
                    token: *token,
                    delta: *delta,
                    reply: self.inbox_address(*reply),
                },
            ),
            Op::SendProbe {
                actor,
                token,
                reply,
            } => self.send(
                *actor,
                ControlMsg::Probe {
                    token: *token,
                    reply: self.inbox_address(*reply),
                },
            ),
            Op::SendForward {
                actor,
                target,
                token,
                reply,
            } => {
                let Some(target) = self.actors.get(target).copied() else {
                    return Outcome::MessageRejected;
                };
                self.send(
                    *actor,
                    ControlMsg::Forward {
                        target,
                        token: *token,
                        reply: self.inbox_address(*reply),
                    },
                )
            }
            Op::RaceSendStop {
                actor,
                token,
                reply,
            } => {
                let address = self.inbox_address(*reply);
                let Some(target) = self.actors.get(actor).copied() else {
                    return Outcome::MessageRejected;
                };
                let sent = self.world.runtime.send_to(
                    target,
                    ControlMsg::Echo {
                        token: *token,
                        reply: address,
                    },
                );
                if sent.is_err() {
                    return Outcome::MessageRejected;
                }
                let _ = self.world.runtime.stop_actor(target);
                Outcome::RaceIssued
            }
            Op::TriggerPanic { actor } => self.send(*actor, ControlMsg::Panic),
            Op::SendStopSelf { actor } => self.send(*actor, ControlMsg::StopSelf),
            Op::SpawnChild {
                parent,
                token,
                child,
                reply,
            } => self.send(
                *parent,
                ControlMsg::SpawnChild {
                    token: *token,
                    reply: self.inbox_address(*reply),
                    kind: *child,
                },
            ),
            Op::SendChild {
                parent,
                token,
                reply,
            } => {
                let Some(slot) = self.children.get(parent) else {
                    return Outcome::MessageRejected;
                };
                let child = slot.lock().ok().and_then(|slot| *slot);
                let Some(child) = child else {
                    return Outcome::MessageRejected;
                };
                self.bindings.children.push((*parent, child.0));
                match self.world.runtime.send_to(
                    child,
                    ControlMsg::Echo {
                        token: *token,
                        reply: self.inbox_address(*reply),
                    },
                ) {
                    Ok(()) => Outcome::MessageAccepted,
                    Err(_) => Outcome::MessageRejected,
                }
            }
            Op::Watch { watcher, target } => {
                let Some(target) = self.actors.get(target).copied() else {
                    return Outcome::MessageRejected;
                };
                self.send(*watcher, ControlMsg::Watch { target })
            }
            Op::RuntimeStop { actor } => {
                let Some(target) = self.actors.get(actor).copied() else {
                    return Outcome::MessageRejected;
                };
                match self.world.runtime.stop_actor(target) {
                    Ok(()) => Outcome::MessageAccepted,
                    Err(_) => Outcome::MessageRejected,
                }
            }
            Op::AdminStop { actor } => {
                let Some(target) = self.actors.get(actor).copied() else {
                    return Outcome::AdminRejected {
                        reason: AdminFailure::NotFound,
                    };
                };
                let admin = self.world.runtime.admin().stop_actor(target);
                match admin {
                    Ok(admin) => match admin_call(&mut self.world, admin) {
                        Ok(result) if result.applied => Outcome::AdminStopped,
                        Ok(_) => Outcome::AdminRejected {
                            reason: AdminFailure::NotFound,
                        },
                        Err(error) => Outcome::AdminRejected {
                            reason: admin_failure(error),
                        },
                    },
                    Err(_) => Outcome::AdminRejected {
                        reason: AdminFailure::NotFound,
                    },
                }
            }
            Op::AdminSuspend { actor } => self.admin_operation(*actor, AdminOp::Suspend),
            Op::AdminResume { actor } => self.admin_operation(*actor, AdminOp::Resume),
            Op::ReplaceFrom {
                target,
                source,
                mode,
            } => self.replace(*target, *source, *mode),
            Op::GetStateCounter { actor } => self.get_counter(*actor),
            Op::GetStateParent { parent } => self.get_parent(*parent),
            Op::Inspect { actor } => self.inspect(*actor),
            Op::ListActors => self.list(),
            Op::ObserveLifecycle { actor } => {
                let Some(counters) = self.counters.get(actor) else {
                    return Outcome::LifecycleCounters {
                        started: 0,
                        stopped: 0,
                    };
                };
                Outcome::LifecycleCounters {
                    started: counters.started.load(Ordering::SeqCst),
                    stopped: counters.stopped.load(Ordering::SeqCst),
                }
            }
            Op::ObserveConcurrency => Outcome::ConcurrencyViolations {
                violations: self.probe.violations.load(Ordering::SeqCst) as u64,
            },
            Op::Tick { worker, times } => {
                self.world.tick(*worker, *times);
                Outcome::Ticked { times: *times }
            }
            Op::DrainInbox { inbox } => {
                let mut notes = Vec::new();
                if let Some(inbox) = self.inboxes.get(inbox) {
                    while let Some(note) = inbox.try_recv() {
                        notes.push(note.observe());
                    }
                }
                Outcome::InboxDrained { notes }
            }
            Op::DropInbox { inbox } => {
                self.inboxes.remove(inbox);
                Outcome::InboxDropped
            }
            Op::AskBegin { ask, actor, token } => {
                let Some(target) = self.actors.get(actor).copied() else {
                    return Outcome::AskRejected;
                };
                match self
                    .world
                    .runtime
                    .ask::<ControlMsg, Note>(target, |reply| ControlMsg::Echo {
                        token: *token,
                        reply,
                    }) {
                    Ok(ask_handle) => {
                        self.asks.insert(*ask, ask_handle);
                        Outcome::AskAccepted
                    }
                    Err(_) => Outcome::AskRejected,
                }
            }
            Op::AskPoll { ask } => {
                let note = self.asks.get(ask).and_then(Ask::try_recv);
                Outcome::AskNote {
                    note: note.map(Note::observe),
                }
            }
            Op::AskDrop { ask } => {
                self.asks.remove(ask);
                Outcome::AskDropped
            }
            Op::NameRegister { name, actor } => {
                let Some(address) = self.actors.get(actor).copied() else {
                    return Outcome::NameRejected;
                };
                match self.world.runtime.register_name(name.clone(), address) {
                    Ok(()) => Outcome::NameStored,
                    Err(_) => Outcome::NameRejected,
                }
            }
            Op::NameUnregister { name } => Outcome::NameRemoved {
                address: self.world.runtime.unregister(name).map(|address| address.0),
            },
            Op::NameLookup { name } => Outcome::NameFound {
                address: self.world.runtime.where_is(name).map(|address| address.0),
            },
            Op::GroupJoin { group, actor } => {
                if let Some(address) = self.actors.get(actor).copied() {
                    self.world.runtime.join_group(address, group.clone());
                }
                Outcome::AdminApplied
            }
            Op::GroupLeave { group, actor } => {
                if let Some(address) = self.actors.get(actor).copied() {
                    self.world.runtime.leave_group(address, group);
                }
                Outcome::AdminApplied
            }
            Op::GroupPublish {
                group,
                token,
                reply,
            } => {
                let reply = self.inbox_address(*reply);
                let count = self.world.runtime.publish_to::<ControlMsg>(
                    group,
                    ControlMsg::Echo {
                        token: *token,
                        reply,
                    },
                );
                Outcome::GroupPublished { count }
            }
        }
    }

    fn spawn(&mut self, actor: u8, kind: ActorKind) -> Outcome {
        let probe = Arc::clone(&self.probe);
        let counters = Arc::new(LifecycleCounters::new());
        let runtime = self.world.runtime.clone();
        let mut child_slot = None;
        let spawned = match &kind {
            ActorKind::Echo => runtime.spawn(Echo {
                probe,
                counters: Arc::clone(&counters),
            }),
            ActorKind::Counter => runtime.spawn(Counter {
                count: 0,
                probe,
                counters: Arc::clone(&counters),
            }),
            ActorKind::Lifecycle => runtime.spawn(Lifecycle {
                probe,
                counters: Arc::clone(&counters),
            }),
            ActorKind::ParentChild => {
                let slot = Arc::new(Mutex::new(None));
                child_slot = Some(Arc::clone(&slot));
                runtime.spawn(ParentChild {
                    child: None,
                    slot,
                    probe,
                    counters: Arc::clone(&counters),
                })
            }
            ActorKind::Panic => runtime.spawn(PanicProbe { probe }),
            ActorKind::WatchProbe { inbox } => {
                let Some(notify) = self.inboxes.get(inbox).map(|inbox| *inbox.addr()) else {
                    return Outcome::ActorSpawned { worker: 0 };
                };
                runtime.spawn(WatchProbe { notify, probe })
            }
        };
        let Ok(address) = spawned else {
            return Outcome::ActorSpawned { worker: 0 };
        };
        self.bindings.actors.push((actor, address.0));
        self.actors.insert(actor, address);
        self.counters.insert(actor, counters);
        if let Some(slot) = child_slot {
            self.children.insert(actor, slot);
        }
        let worker = self
            .world
            .runtime
            .stats()
            .actors
            .iter()
            .find_map(|(candidate, worker)| (*candidate == address).then_some(*worker as u8))
            .unwrap_or(0);
        Outcome::ActorSpawned { worker }
    }

    fn inbox_address(&self, inbox: u8) -> ActorAddress {
        self.inboxes
            .get(&inbox)
            .map(|inbox| *inbox.addr())
            .unwrap_or(ActorAddress([0; 32]))
    }

    fn send(&mut self, actor: u8, message: ControlMsg) -> Outcome {
        let Some(address) = self.actors.get(&actor).copied() else {
            return Outcome::MessageRejected;
        };
        match self.world.runtime.send_to(address, message) {
            Ok(()) => Outcome::MessageAccepted,
            Err(_) => Outcome::MessageRejected,
        }
    }

    fn admin_operation(&mut self, actor: u8, operation: AdminOp) -> Outcome {
        let Some(address) = self.actors.get(&actor).copied() else {
            return Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            };
        };
        let admin = match operation {
            AdminOp::Suspend => self.world.runtime.admin().suspend_actor(address),
            AdminOp::Resume => self.world.runtime.admin().resume_actor(address),
        };
        match admin {
            Ok(admin) => operation_outcome(admin_call(&mut self.world, admin)),
            Err(_) => Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            },
        }
    }

    fn replace(&mut self, target: u8, source: u8, mode: super::case::ReplaceMode) -> Outcome {
        use super::case::ReplaceMode;
        let (Some(target_address), Some(source_address)) = (
            self.actors.get(&target).copied(),
            self.actors.get(&source).copied(),
        ) else {
            return Outcome::ReplaceRejected {
                reason: AdminFailure::NotFound,
                source_value: 0,
            };
        };
        let get = self
            .world
            .runtime
            .admin()
            .get_actor_state::<Counter>(source_address);
        let snapshot = match get {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(GetActorStateResponse { state }) => state,
                Err(error) => {
                    return Outcome::ReplaceRejected {
                        reason: admin_failure(error),
                        source_value: 0,
                    };
                }
            },
            Err(_) => {
                return Outcome::ReplaceRejected {
                    reason: AdminFailure::NotFound,
                    source_value: 0,
                };
            }
        };
        let source_value = snapshot.actor_instance.count;
        let admin = match mode {
            ReplaceMode::Valid => {
                let mut snapshot = snapshot;
                snapshot.actor = target_address;
                self.world
                    .runtime
                    .admin()
                    .replace_actor_state::<Counter>(target_address, snapshot)
            }
            ReplaceMode::WrongAddress => {
                let mut snapshot = snapshot;
                snapshot.actor = ActorAddress([0xaa; 32]);
                self.world
                    .runtime
                    .admin()
                    .replace_actor_state::<Counter>(target_address, snapshot)
            }
            ReplaceMode::WrongType => {
                let mut snapshot = snapshot;
                snapshot.actor = target_address;
                self.world
                    .runtime
                    .admin()
                    .replace_actor_state::<Counter>(target_address, snapshot)
            }
        };
        match admin {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(OperationResult { applied: true }) => Outcome::ReplaceApplied { source_value },
                Ok(OperationResult { applied: false }) => Outcome::ReplaceRejected {
                    reason: AdminFailure::AddressMismatch,
                    source_value,
                },
                Err(error) => Outcome::ReplaceRejected {
                    reason: admin_failure(error),
                    source_value,
                },
            },
            Err(_) => Outcome::ReplaceRejected {
                reason: AdminFailure::NotFound,
                source_value,
            },
        }
    }

    fn get_counter(&mut self, actor: u8) -> Outcome {
        let Some(address) = self.actors.get(&actor).copied() else {
            return Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            };
        };
        match self
            .world
            .runtime
            .admin()
            .get_actor_state::<Counter>(address)
        {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(GetActorStateResponse { state }) => Outcome::CounterState {
                    value: state.actor_instance.count,
                },
                Err(error) => Outcome::AdminRejected {
                    reason: admin_failure(error),
                },
            },
            Err(_) => Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            },
        }
    }

    fn get_parent(&mut self, parent: u8) -> Outcome {
        let Some(address) = self.actors.get(&parent).copied() else {
            return Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            };
        };
        match self
            .world
            .runtime
            .admin()
            .get_actor_state::<ParentChild>(address)
        {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(GetActorStateResponse { state }) => {
                    let child = state.actor_instance.child;
                    if let Some(child) = child {
                        if !self.bindings.children.iter().any(|(id, _)| *id == parent) {
                            self.bindings.children.push((parent, child.0));
                        }
                    }
                    Outcome::ParentState {
                        child: child.map(|child| child.0),
                    }
                }
                Err(error) => Outcome::AdminRejected {
                    reason: admin_failure(error),
                },
            },
            Err(_) => Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            },
        }
    }

    fn inspect(&mut self, actor: u8) -> Outcome {
        let Some(address) = self.actors.get(&actor).copied() else {
            return Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            };
        };
        match self.world.runtime.admin().inspect_actor(address) {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(InspectActorResponse { summary }) => Outcome::InspectResult {
                    worker: summary.worker_id as u8,
                    started: summary.status.started,
                    suspended: summary.status.suspended,
                    stopping: summary.status.stopping,
                    poisoned: summary.status.poisoned,
                },
                Err(error) => Outcome::AdminRejected {
                    reason: admin_failure(error),
                },
            },
            Err(_) => Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            },
        }
    }

    fn list(&mut self) -> Outcome {
        match self.world.runtime.admin().list_actors() {
            Ok(admin) => match admin_call(&mut self.world, admin) {
                Ok(ListActorsResponse { actors }) => {
                    let mut listed: Vec<ListedActor> = actors
                        .into_iter()
                        .map(|summary| ListedActor {
                            address: summary.address.0,
                            worker: summary.worker_id as u8,
                            started: summary.status.started,
                            suspended: summary.status.suspended,
                        })
                        .collect();
                    listed.sort_by_key(|actor| actor.address);
                    Outcome::Listed { actors: listed }
                }
                Err(error) => Outcome::AdminRejected {
                    reason: admin_failure(error),
                },
            },
            Err(_) => Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            },
        }
    }
}

enum AdminOp {
    Suspend,
    Resume,
}

pub(crate) fn execute(case: &Case) -> Result<Observation, crate::Failure> {
    Ok(Executor::new(case).run(case))
}
