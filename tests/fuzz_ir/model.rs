//! Independent reference model for the `swactor` core component IR.
//!
//! The model is replayed over a materialized observation. It tracks admitted
//! sends separately from executed handlers, permits only documented ordering,
//! and never asks production APIs to compute its expectations.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::Failure;

use super::case::{
    ActorKind, ActorKind as Kind, AdminFailure, Bindings, Case, ChildKind, Instruction, Language,
    NoteKind, NoteObservation, Observation, Outcome, ReplaceMode,
};

pub(crate) const REQUIRED_INVARIANTS: &[&str] = &[
    "core.serialization",
    "core.destination",
    "core.delivery-accounting",
    "core.lifecycle",
    "core.panic-isolation",
    "core.budget",
    "core.inbox-ownership",
    "core.wakeup",
    "core.admin-atomicity",
    "core.suspension",
    "core.extensions",
];

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct Coverage {
    pub(crate) completed: BTreeSet<String>,
    pub(crate) interactions: BTreeSet<String>,
    pub(crate) failed: BTreeSet<String>,
}

impl Coverage {
    fn mark(&mut self, invariant: &str) {
        self.completed.insert(invariant.to_owned());
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.completed.extend(other.completed.iter().cloned());
        self.interactions.extend(other.interactions.iter().cloned());
        self.failed.extend(other.failed.iter().cloned());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ActorKey {
    Sym(u8),
    Child(u8),
}

impl ActorKey {
    fn sym(self) -> Option<u8> {
        match self {
            Self::Sym(actor) => Some(actor),
            Self::Child(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum QueueReply {
    Inbox(u8),
    Ask(u8),
}

#[derive(Clone, Debug)]
enum Queued {
    Echo {
        token: u64,
        reply: QueueReply,
    },
    Add {
        token: u64,
        delta: u64,
        reply: QueueReply,
    },
    Probe {
        token: u64,
        reply: QueueReply,
    },
    Forward {
        target: ActorKey,
        token: u64,
        reply: QueueReply,
    },
    Panic,
    StopSelf,
    SpawnChild {
        token: u64,
        reply: QueueReply,
        kind: ChildKind,
    },
    Watch {
        target: ActorKey,
    },
    WatchExited {
        target: ActorKey,
        reason: u64,
    },
    Stop,
}

struct ActorModel {
    kind: ActorKind,
    worker: u8,
    alive: bool,
    started: bool,
    suspended: bool,
    stopping: bool,
    poisoned: bool,
    count: u64,
    started_count: u64,
    stopped_count: u64,
    death_code: Option<u64>,
    mailbox: VecDeque<Queued>,
    watches: BTreeSet<ActorKey>,
    child: Option<ActorKey>,
    race_note: Option<NoteObservation>,
    budget_hit: bool,
    suspend_baseline: Option<u64>,
}

impl ActorModel {
    fn new(kind: ActorKind, worker: u8) -> Self {
        Self {
            kind,
            worker,
            alive: true,
            started: false,
            suspended: false,
            stopping: false,
            poisoned: false,
            count: 0,
            started_count: 0,
            stopped_count: 0,
            death_code: None,
            mailbox: VecDeque::new(),
            watches: BTreeSet::new(),
            child: None,
            race_note: None,
            budget_hit: false,
            suspend_baseline: None,
        }
    }
}

struct InboxModel {
    alive: bool,
    notes: Vec<NoteObservation>,
}

struct AskModel {
    alive: bool,
    notes: Vec<NoteObservation>,
    polled_before_tick: bool,
}

struct Model {
    language: Language,
    worker_count: u8,
    message_budget: usize,
    bindings: Bindings,
    actors: BTreeMap<ActorKey, ActorModel>,
    inboxes: BTreeMap<u8, InboxModel>,
    asks: BTreeMap<u8, AskModel>,
    names: BTreeMap<String, u8>,
    groups: BTreeMap<String, BTreeSet<u8>>,
    runtime_spawns: u32,
    transfers: BTreeMap<u8, VecDeque<(ActorKey, Queued)>>,
    coverage: Coverage,
    pending_admin_atomic: Option<(u8, u64)>,
    panic_seen: bool,
    dropped_inbox_pending: bool,
}

pub(crate) fn replay(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    if observation.steps.len() != case.instructions.len() {
        return Err(harness(format!(
            "observation has {} steps for {} instructions",
            observation.steps.len(),
            case.instructions.len()
        )));
    }
    let mut model = Model {
        language: case.language,
        worker_count: case.worker_count,
        message_budget: case.message_budget,
        bindings: observation.bindings.clone(),
        actors: BTreeMap::new(),
        inboxes: BTreeMap::new(),
        asks: BTreeMap::new(),
        names: BTreeMap::new(),
        groups: BTreeMap::new(),
        runtime_spawns: 0,
        transfers: BTreeMap::new(),
        coverage: Coverage::default(),
        pending_admin_atomic: None,
        panic_seen: false,
        dropped_inbox_pending: false,
    };
    for (instruction, step) in case.instructions.iter().zip(&observation.steps) {
        if instruction.id != step.id {
            return Err(harness(format!(
                "observation step id {} does not match instruction id {}",
                step.id, instruction.id
            )));
        }
        model
            .check(instruction, &step.outcome)
            .map_err(|failure| failure.with_operation(format!("instruction {}", instruction.id)))?;
    }
    for interaction in &case.interactions {
        model
            .coverage
            .interactions
            .insert(format!("interaction.{}", interaction.name()));
    }
    Ok(model.coverage)
}

impl Model {
    fn check(&mut self, instruction: &Instruction, actual: &Outcome) -> Result<(), Failure> {
        use super::case::Op::*;
        match &instruction.op {
            CreateInbox { inbox } => {
                expect_eq(
                    actual,
                    &Outcome::InboxCreated,
                    "core.wakeup",
                    "inbox creation",
                )?;
                self.inboxes.insert(
                    *inbox,
                    InboxModel {
                        alive: true,
                        notes: Vec::new(),
                    },
                );
            }
            Spawn { actor, kind } => {
                let worker = (self.runtime_spawns % u32::from(self.worker_count)) as u8;
                self.runtime_spawns += 1;
                match actual {
                    Outcome::ActorSpawned { worker: observed } if *observed == worker => {}
                    _ => {
                        return Err(product(
                            "core.lifecycle",
                            "actor spawn placement did not match the runtime's round-robin policy",
                            format!("expected worker {worker}, observed {actual:?}"),
                        ));
                    }
                }
                if self.bindings.actor(*actor).is_none() {
                    return Err(harness(format!(
                        "spawn of symbolic actor {actor} recorded no address binding"
                    )));
                }
                self.actors
                    .insert(ActorKey::Sym(*actor), ActorModel::new(kind.clone(), worker));
            }
            SendEcho {
                actor,
                token,
                reply,
            } => self.send_message(
                *actor,
                Queued::Echo {
                    token: *token,
                    reply: QueueReply::Inbox(*reply),
                },
                actual,
            )?,
            SendAdd {
                actor,
                token,
                delta,
                reply,
            } => self.send_message(
                *actor,
                Queued::Add {
                    token: *token,
                    delta: *delta,
                    reply: QueueReply::Inbox(*reply),
                },
                actual,
            )?,
            SendForward {
                actor,
                target,
                token,
                reply,
            } => self.send_message(
                *actor,
                Queued::Forward {
                    target: ActorKey::Sym(*target),
                    token: *token,
                    reply: QueueReply::Inbox(*reply),
                },
                actual,
            )?,
            SendProbe {
                actor,
                token,
                reply,
            } => self.send_message(
                *actor,
                Queued::Probe {
                    token: *token,
                    reply: QueueReply::Inbox(*reply),
                },
                actual,
            )?,
            RaceSendStop {
                actor,
                token,
                reply,
            } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                if !alive {
                    expect_eq(
                        actual,
                        &Outcome::MessageRejected,
                        "core.destination",
                        "send/stop race",
                    )?;
                } else {
                    expect_eq(
                        actual,
                        &Outcome::RaceIssued,
                        "core.destination",
                        "send/stop race",
                    )?;
                    let from = self
                        .bindings
                        .actor(*actor)
                        .ok_or_else(|| harness("race actor has no address binding"))?;
                    self.queue(
                        &key,
                        Queued::Echo {
                            token: *token,
                            reply: QueueReply::Inbox(*reply),
                        },
                    )?;
                    self.queue(&key, Queued::Stop)?;
                    if let Some(state) = self.actors.get_mut(&key) {
                        state.race_note = Some(NoteObservation {
                            token: *token,
                            kind: NoteKind::Echo,
                            value: 0,
                            from,
                        });
                    }
                }
            }
            TriggerPanic { actor } => {
                self.send_message(*actor, Queued::Panic, actual)?;
            }
            SendStopSelf { actor } => {
                self.send_message(*actor, Queued::StopSelf, actual)?;
            }
            SpawnChild {
                parent,
                token,
                child,
                reply,
            } => self.send_message(
                *parent,
                Queued::SpawnChild {
                    token: *token,
                    reply: QueueReply::Inbox(*reply),
                    kind: *child,
                },
                actual,
            )?,
            SendChild {
                parent,
                token,
                reply,
            } => {
                let parent_key = ActorKey::Sym(*parent);
                let child = self
                    .actors
                    .get(&parent_key)
                    .and_then(|state| state.child)
                    .ok_or_else(|| {
                        product(
                            "core.lifecycle",
                            "child send occurred before the parent spawned a child",
                            format!("parent {parent}"),
                        )
                    })?;
                if !self.actors.contains_key(&child) {
                    return Err(product(
                        "core.lifecycle",
                        "parent child was not installed in the worker pool",
                        format!("parent {parent}"),
                    ));
                }
                self.send_message_key(
                    child,
                    Queued::Echo {
                        token: *token,
                        reply: QueueReply::Inbox(*reply),
                    },
                    actual,
                )?;
                if self.bindings.child(*parent).is_none() {
                    return Err(harness(format!(
                        "child send for parent {parent} recorded no child address"
                    )));
                }
            }
            Watch { watcher, target } => {
                self.send_message(
                    *watcher,
                    Queued::Watch {
                        target: ActorKey::Sym(*target),
                    },
                    actual,
                )?;
            }
            RuntimeStop { actor } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                if alive {
                    expect_eq(
                        actual,
                        &Outcome::MessageAccepted,
                        "core.lifecycle",
                        "runtime stop",
                    )?;
                    self.queue(&key, Queued::Stop)?;
                } else {
                    expect_eq(
                        actual,
                        &Outcome::MessageRejected,
                        "core.lifecycle",
                        "runtime stop",
                    )?;
                }
            }
            AdminStop { actor } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                if alive {
                    expect_eq(
                        actual,
                        &Outcome::AdminStopped,
                        "core.lifecycle",
                        "admin stop",
                    )?;
                    let state = self.actors.get_mut(&key).expect("alive actor");
                    state.alive = false;
                    state.stopping = true;
                    if tracks_lifecycle(&state.kind) {
                        state.stopped_count += 1;
                    }
                    state.death_code = Some(1);
                    state.mailbox.clear();
                    self.coverage.mark("core.lifecycle");
                } else {
                    expect_eq(
                        actual,
                        &Outcome::AdminRejected {
                            reason: AdminFailure::NotFound,
                        },
                        "core.lifecycle",
                        "admin stop of a dead actor",
                    )?;
                }
                self.tick_all()?;
            }
            AdminSuspend { actor } | AdminResume { actor } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                if alive {
                    expect_eq(
                        actual,
                        &Outcome::AdminApplied,
                        "core.suspension",
                        "admin state",
                    )?;
                    let state = self.actors.get_mut(&key).expect("alive actor");
                    let suspend = matches!(instruction.op, AdminSuspend { .. });
                    state.suspended = suspend;
                } else {
                    expect_eq(
                        actual,
                        &Outcome::AdminRejected {
                            reason: AdminFailure::NotFound,
                        },
                        "core.suspension",
                        "admin state of a dead actor",
                    )?;
                }
                self.tick_all()?;
            }
            ReplaceFrom {
                target,
                source,
                mode,
            } => self.replace(*target, *source, *mode, actual)?,
            GetStateCounter { actor } => self.get_counter(*actor, actual)?,
            GetStateParent { parent } => self.get_parent(*parent, actual)?,
            Inspect { actor } => self.inspect(*actor, actual)?,
            ListActors => self.list(actual)?,
            ObserveLifecycle { actor } => {
                let key = ActorKey::Sym(*actor);
                let Some(state) = self.actors.get(&key) else {
                    return Err(product(
                        "core.lifecycle",
                        "lifecycle observation targeted an unspawned actor",
                        format!("actor {actor}"),
                    ));
                };
                let expected = Outcome::LifecycleCounters {
                    started: state.started_count,
                    stopped: state.stopped_count,
                };
                expect_eq(actual, &expected, "core.lifecycle", "lifecycle counters")?;
                if state.started_count > 0 || state.stopped_count > 0 {
                    self.coverage.mark("core.lifecycle");
                }
            }
            ObserveConcurrency => match actual {
                Outcome::ConcurrencyViolations { violations: 0 } => {
                    self.coverage.mark("core.serialization");
                }
                Outcome::ConcurrencyViolations { violations } => {
                    return Err(product(
                        "core.serialization",
                        "overlapping handler transitions were observed",
                        format!("violations={violations}"),
                    ));
                }
                _ => {
                    return Err(mismatch(
                        "core.serialization",
                        "concurrency probe did not produce a violation count",
                        &format!("{actual:?}"),
                    ));
                }
            },
            Tick { worker, times } => {
                for _ in 0..*times {
                    match worker {
                        Some(worker) => self.tick_worker(*worker)?,
                        None => self.tick_all()?,
                    }
                }
                expect_eq(
                    actual,
                    &Outcome::Ticked { times: *times },
                    "core.serialization",
                    "workers advanced",
                )?;
            }
            DrainInbox { inbox } => self.drain(*inbox, actual)?,
            DropInbox { inbox } => {
                expect_eq(
                    actual,
                    &Outcome::InboxDropped,
                    "core.inbox-ownership",
                    "inbox drop",
                )?;
                if let Some(inbox) = self.inboxes.get_mut(inbox) {
                    inbox.alive = false;
                    inbox.notes.clear();
                }
                self.dropped_inbox_pending = true;
            }
            AskBegin { ask, actor, token } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                if alive {
                    expect_eq(actual, &Outcome::AskAccepted, "core.wakeup", "ask begin")?;
                    self.asks.insert(
                        *ask,
                        AskModel {
                            alive: true,
                            notes: Vec::new(),
                            polled_before_tick: false,
                        },
                    );
                    self.queue(
                        &key,
                        Queued::Echo {
                            token: *token,
                            reply: QueueReply::Ask(*ask),
                        },
                    )?;
                } else {
                    expect_eq(actual, &Outcome::AskRejected, "core.wakeup", "ask begin")?;
                }
            }
            AskPoll { ask } => {
                let expected = {
                    let Some(state) = self.asks.get_mut(ask) else {
                        expect_eq(
                            actual,
                            &Outcome::AskNote { note: None },
                            "core.inbox-ownership",
                            "ask poll after drop",
                        )?;
                        self.coverage.mark("core.inbox-ownership");
                        return Ok(());
                    };
                    if state.alive {
                        let note = state.notes.first().cloned();
                        if note.is_some() {
                            state.notes.remove(0);
                        } else {
                            state.polled_before_tick = true;
                        }
                        Some(note)
                    } else {
                        None
                    }
                };
                let expected = match expected {
                    Some(note) => Outcome::AskNote { note },
                    None => Outcome::AskNote { note: None },
                };
                match actual {
                    Outcome::AskNote { note: Some(_) } => {
                        if self
                            .asks
                            .get(ask)
                            .is_some_and(|state| state.polled_before_tick)
                        {
                            self.coverage.mark("core.wakeup");
                        }
                    }
                    _ => {}
                }
                expect_eq(actual, &expected, "core.wakeup", "ask poll")?;
            }
            AskDrop { ask } => {
                expect_eq(
                    actual,
                    &Outcome::AskDropped,
                    "core.inbox-ownership",
                    "ask drop",
                )?;
                self.asks.remove(ask);
                self.dropped_inbox_pending = true;
            }
            NameRegister { name, actor } => {
                let key = ActorKey::Sym(*actor);
                let alive = self.actors.get(&key).is_some_and(|state| state.alive);
                let accepted = alive && !self.names.contains_key(name);
                if accepted {
                    expect_eq(
                        actual,
                        &Outcome::NameStored,
                        "core.extensions",
                        "name register",
                    )?;
                    self.names.insert(name.clone(), *actor);
                } else {
                    expect_eq(
                        actual,
                        &Outcome::NameRejected,
                        "core.extensions",
                        "name register",
                    )?;
                }
                self.coverage.mark("core.extensions");
            }
            NameUnregister { name } => {
                let removed = self.names.remove(name);
                let expected = Outcome::NameRemoved {
                    address: removed.and_then(|actor| self.bindings.actor(actor)),
                };
                expect_eq(actual, &expected, "core.extensions", "name unregister")?;
                self.coverage.mark("core.extensions");
            }
            NameLookup { name } => {
                let expected = Outcome::NameFound {
                    address: self
                        .names
                        .get(name)
                        .and_then(|actor| self.bindings.actor(*actor)),
                };
                expect_eq(actual, &expected, "core.extensions", "name lookup")?;
                self.coverage.mark("core.extensions");
            }
            GroupJoin { group, actor } => {
                expect_eq(
                    actual,
                    &Outcome::AdminApplied,
                    "core.extensions",
                    "group join",
                )?;
                self.groups.entry(group.clone()).or_default().insert(*actor);
                self.coverage.mark("core.extensions");
            }
            GroupLeave { group, actor } => {
                expect_eq(
                    actual,
                    &Outcome::AdminApplied,
                    "core.extensions",
                    "group leave",
                )?;
                if let Some(members) = self.groups.get_mut(group) {
                    members.remove(actor);
                    if members.is_empty() {
                        self.groups.remove(group);
                    }
                }
                self.coverage.mark("core.extensions");
            }
            GroupPublish {
                group,
                token,
                reply,
            } => {
                let members: Vec<u8> = self
                    .groups
                    .get(group)
                    .into_iter()
                    .flatten()
                    .copied()
                    .filter(|actor| {
                        self.actors
                            .get(&ActorKey::Sym(*actor))
                            .is_some_and(|state| state.alive)
                    })
                    .collect();
                expect_eq(
                    actual,
                    &Outcome::GroupPublished {
                        count: members.len(),
                    },
                    "core.extensions",
                    "group publish",
                )?;
                for actor in members {
                    self.queue(
                        &ActorKey::Sym(actor),
                        Queued::Echo {
                            token: *token,
                            reply: QueueReply::Inbox(*reply),
                        },
                    )?;
                }
                self.coverage.mark("core.extensions");
            }
        }
        let _ = self.language;
        Ok(())
    }

    fn send_message(
        &mut self,
        actor: u8,
        message: Queued,
        actual: &Outcome,
    ) -> Result<(), Failure> {
        self.send_message_key(ActorKey::Sym(actor), message, actual)
    }

    fn send_message_key(
        &mut self,
        key: ActorKey,
        message: Queued,
        actual: &Outcome,
    ) -> Result<(), Failure> {
        let alive = self.actors.get(&key).is_some_and(|state| state.alive);
        if alive {
            expect_eq(
                actual,
                &Outcome::MessageAccepted,
                "core.destination",
                "send",
            )?;
            self.queue(&key, message)
        } else {
            expect_eq(
                actual,
                &Outcome::MessageRejected,
                "core.destination",
                "send",
            )?;
            Ok(())
        }
    }

    fn queue(&mut self, key: &ActorKey, message: Queued) -> Result<(), Failure> {
        let Some(state) = self.actors.get_mut(key) else {
            return Err(product(
                "core.destination",
                "message targeted an actor that was never admitted",
                format!("{key:?}"),
            ));
        };
        if !state.alive {
            return Err(product(
                "core.destination",
                "message was admitted to a terminal actor",
                format!("{key:?}"),
            ));
        }
        state.mailbox.push_back(message);
        Ok(())
    }

    fn tick_all(&mut self) -> Result<(), Failure> {
        for worker in 0..self.worker_count {
            self.tick_worker(worker)?;
        }
        Ok(())
    }

    fn tick_worker(&mut self, worker: u8) -> Result<(), Failure> {
        if let Some(pending) = self.transfers.remove(&worker) {
            for (key, message) in pending {
                if let Some(state) = self.actors.get_mut(&key) {
                    if state.alive {
                        state.mailbox.push_back(message);
                    }
                }
            }
        }
        let keys: Vec<ActorKey> = self
            .actors
            .iter()
            .filter_map(|(key, state)| (state.worker == worker).then_some(*key))
            .collect();
        for key in keys {
            let (alive, started, suspended, suspended_pending) = match self.actors.get(&key) {
                Some(state) => (
                    state.alive,
                    state.started,
                    state.suspended,
                    state.suspended && !state.mailbox.is_empty(),
                ),
                None => continue,
            };
            if !alive {
                continue;
            }
            if !started {
                if let Some(state) = self.actors.get_mut(&key) {
                    state.started = true;
                    if tracks_lifecycle(&state.kind) {
                        state.started_count = 1;
                    }
                }
            }
            if suspended {
                if suspended_pending {
                    if let Some(state) = self.actors.get_mut(&key) {
                        let count = state.count;
                        state.suspend_baseline.get_or_insert(count);
                    }
                }
                continue;
            }
            let budget = self.message_budget;
            let mut processed = 0usize;
            while processed < budget {
                let message = self
                    .actors
                    .get_mut(&key)
                    .and_then(|state| state.mailbox.pop_front());
                let Some(message) = message else {
                    break;
                };
                processed += 1;
                self.handle_message(key, message)?;
                if !self.actors.get(&key).is_some_and(|state| state.alive) {
                    break;
                }
            }
            if let Some(state) = self.actors.get_mut(&key) {
                state.budget_hit = processed == budget && !state.mailbox.is_empty();
            }
        }
        self.cleanup_deaths()?;
        Ok(())
    }

    fn handle_message(&mut self, key: ActorKey, message: Queued) -> Result<(), Failure> {
        let Some(state) = self.actors.get(&key) else {
            return Err(harness(format!(
                "message delivered to missing actor {key:?}"
            )));
        };
        let kind = state.kind.clone();
        match message {
            Queued::Echo { token, reply } if matches!(kind, Kind::Echo) => {
                self.deliver_note(key, token, NoteKind::Echo, 0, reply)?;
            }
            Queued::Add {
                token,
                delta,
                reply,
            } if matches!(kind, Kind::Counter) => {
                let count = {
                    let state = self.actors.get_mut(&key).expect("live counter");
                    state.count = state.count.wrapping_add(delta);
                    state.count
                };
                self.deliver_note(key, token, NoteKind::Count, count, reply)?;
            }
            Queued::Probe { token, reply } if matches!(kind, Kind::Lifecycle) => {
                self.deliver_note(key, token, NoteKind::Probe, 1, reply)?;
            }
            Queued::Forward {
                target,
                token,
                reply,
            } if matches!(kind, Kind::Echo) => {
                if let Some(worker) = self.actors.get(&target).map(|state| state.worker) {
                    self.transfers
                        .entry(worker)
                        .or_default()
                        .push_back((target, Queued::Echo { token, reply }));
                }
            }
            Queued::Panic if matches!(kind, Kind::Panic) => {
                if let Some(state) = self.actors.get_mut(&key) {
                    state.alive = false;
                    state.poisoned = true;
                    state.death_code = Some(2);
                    state.mailbox.clear();
                }
                self.panic_seen = true;
            }
            Queued::StopSelf if matches!(kind, Kind::Lifecycle) => {
                if let Some(state) = self.actors.get_mut(&key) {
                    state.alive = false;
                    state.stopped_count += 1;
                    state.death_code = Some(1);
                    state.mailbox.clear();
                }
            }
            Queued::SpawnChild {
                token,
                reply,
                kind: child_kind,
            } if matches!(kind, Kind::ParentChild) => {
                let already = self
                    .actors
                    .get(&key)
                    .is_some_and(|state| state.child.is_some());
                if !already {
                    let parent = key
                        .sym()
                        .ok_or_else(|| harness("parent actor key is not symbolic".to_owned()))?;
                    let worker = self.actors[&key].worker;
                    let child = ActorKey::Child(parent);
                    self.actors.insert(
                        child,
                        ActorModel::new(
                            match child_kind {
                                ChildKind::Echo => ActorKind::Echo,
                                ChildKind::Counter => ActorKind::Counter,
                            },
                            worker,
                        ),
                    );
                    if let Some(state) = self.actors.get_mut(&key) {
                        state.child = Some(child);
                    }
                    self.deliver_note(key, token, NoteKind::ChildSpawned, 0, reply)?;
                }
            }
            Queued::Watch { target } if matches!(kind, Kind::WatchProbe { .. }) => {
                if let Some(state) = self.actors.get_mut(&key) {
                    state.watches.insert(target);
                }
            }
            Queued::WatchExited { target, reason } if matches!(kind, Kind::WatchProbe { .. }) => {
                let notify = match kind {
                    Kind::WatchProbe { inbox } => inbox,
                    _ => unreachable!("matched above"),
                };
                let from = self.address_for(target)?;
                let note = NoteObservation {
                    token: 0,
                    kind: NoteKind::WatchExited,
                    value: reason,
                    from,
                };
                if let Some(inbox) = self.inboxes.get_mut(&notify) {
                    if inbox.alive {
                        inbox.notes.push(note);
                    }
                }
            }
            Queued::Stop => {
                if let Some(state) = self.actors.get_mut(&key) {
                    state.alive = false;
                    if tracks_lifecycle(&state.kind) {
                        state.stopped_count += 1;
                    }
                    state.death_code = Some(1);
                    state.mailbox.clear();
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn deliver_note(
        &mut self,
        from: ActorKey,
        token: u64,
        kind: NoteKind,
        value: u64,
        reply: QueueReply,
    ) -> Result<(), Failure> {
        let note = NoteObservation {
            token,
            kind,
            value,
            from: self.address_for(from)?,
        };
        match reply {
            QueueReply::Inbox(inbox) => {
                if let Some(inbox) = self.inboxes.get_mut(&inbox) {
                    if inbox.alive {
                        inbox.notes.push(note);
                    }
                }
            }
            QueueReply::Ask(ask) => {
                if let Some(ask) = self.asks.get_mut(&ask) {
                    if ask.alive {
                        ask.notes.push(note);
                    }
                }
            }
        }
        Ok(())
    }

    fn address_for(&self, actor: ActorKey) -> Result<[u8; 32], Failure> {
        match actor {
            ActorKey::Sym(actor) => self.bindings.actor(actor),
            ActorKey::Child(parent) => self.bindings.child(parent),
        }
        .ok_or_else(|| {
            harness(format!(
                "actor {actor:?} produced a notification without an address binding"
            ))
        })
    }

    fn cleanup_deaths(&mut self) -> Result<(), Failure> {
        let dead: Vec<ActorKey> = self
            .actors
            .iter()
            .filter_map(|(key, state)| (!state.alive).then_some(*key))
            .collect();
        if dead.is_empty() {
            return Ok(());
        }
        let dead_set: BTreeSet<ActorKey> = dead.iter().copied().collect();
        let mut notifications: Vec<(ActorKey, Queued)> = Vec::new();
        for key in &dead {
            let reason = self.actors[key].death_code.unwrap_or(1);
            let watchers: Vec<ActorKey> = self
                .actors
                .iter()
                .filter_map(|(watcher, state)| {
                    (state.alive && state.watches.contains(key)).then_some(*watcher)
                })
                .collect();
            for watcher in watchers {
                if !dead_set.contains(&watcher) {
                    notifications.push((
                        watcher,
                        Queued::WatchExited {
                            target: *key,
                            reason,
                        },
                    ));
                }
            }
        }
        for key in &dead {
            if let Some(actor) = key.sym() {
                self.names.retain(|_, bound| *bound != actor);
                for members in self.groups.values_mut() {
                    members.remove(&actor);
                }
                self.groups.retain(|_, members| !members.is_empty());
            }
            for state in self.actors.values_mut() {
                state.watches.remove(key);
            }
        }
        for (watcher, notification) in notifications {
            if let Some(state) = self.actors.get_mut(&watcher) {
                if state.alive {
                    state.mailbox.push_back(notification);
                }
            }
        }
        Ok(())
    }

    fn drain(&mut self, inbox: u8, actual: &Outcome) -> Result<(), Failure> {
        let expected = self
            .inboxes
            .get_mut(&inbox)
            .map(|inbox| {
                let notes = std::mem::take(&mut inbox.notes);
                notes
            })
            .unwrap_or_default();
        let observed = match actual {
            Outcome::InboxDrained { notes } => notes,
            _ => {
                return Err(mismatch(
                    "core.destination",
                    "inbox drain did not produce a note observation",
                    &format!("{actual:?}"),
                ));
            }
        };
        let expected_map = multiset(&expected);
        let observed_map = multiset(observed);
        if expected_map == observed_map {
            self.coverage.mark("core.destination");
            self.coverage.mark("core.delivery-accounting");
            if self.panic_seen && !observed.is_empty() {
                self.coverage.mark("core.panic-isolation");
            }
            if self.dropped_inbox_pending && observed.is_empty() {
                self.coverage.mark("core.inbox-ownership");
                self.dropped_inbox_pending = false;
            }
        } else if let Some(race_note) = self
            .actors
            .values()
            .find_map(|state| state.race_note.clone())
        {
            let mut alternative = expected_map.clone();
            let entry = alternative.entry(race_note).or_default();
            if *entry > 0 {
                *entry -= 1;
            }
            if observed_map == alternative {
                self.coverage.mark("core.destination");
                self.coverage.mark("core.delivery-accounting");
                self.coverage.mark("core.lifecycle");
            } else {
                return Err(product(
                    "core.destination",
                    "inbox notes did not match any permitted send/stop history",
                    format!("expected {expected:?} or race alternative, observed {observed:?}"),
                ));
            }
        } else {
            return Err(product(
                "core.destination",
                "inbox notes did not belong to the intended resource",
                format!("expected {expected:?}, observed {observed:?}"),
            ));
        }
        Ok(())
    }

    fn get_counter(&mut self, actor: u8, actual: &Outcome) -> Result<(), Failure> {
        let key = ActorKey::Sym(actor);
        let (alive, value, budget_hit, baseline) = match self.actors.get(&key) {
            Some(state) => (
                state.alive,
                state.count,
                state.budget_hit,
                state.suspend_baseline,
            ),
            None => (false, 0, false, None),
        };
        if alive {
            expect_eq(
                actual,
                &Outcome::CounterState { value },
                "core.delivery-accounting",
                "counter state",
            )?;
            if budget_hit {
                self.coverage.mark("core.budget");
            }
            if let Some(baseline) = baseline {
                if value > baseline {
                    self.coverage.mark("core.suspension");
                    if let Some(state) = self.actors.get_mut(&key) {
                        state.suspend_baseline = None;
                    }
                }
            }
            if let Some((target, baseline)) = self.pending_admin_atomic {
                if target == actor && value == baseline {
                    self.coverage.mark("core.admin-atomicity");
                    self.pending_admin_atomic = None;
                }
            }
        } else {
            expect_eq(
                actual,
                &Outcome::AdminRejected {
                    reason: AdminFailure::NotFound,
                },
                "core.delivery-accounting",
                "counter state",
            )?;
        }
        self.tick_all()?;
        Ok(())
    }

    fn get_parent(&mut self, parent: u8, actual: &Outcome) -> Result<(), Failure> {
        let key = ActorKey::Sym(parent);
        let child = self.actors.get(&key).and_then(|state| state.child);
        let expected = Outcome::ParentState {
            child: match child {
                Some(child) => Some(self.address_for(child)?),
                None => None,
            },
        };
        expect_eq(actual, &expected, "core.lifecycle", "parent state")?;
        self.tick_all()?;
        Ok(())
    }

    fn inspect(&mut self, actor: u8, actual: &Outcome) -> Result<(), Failure> {
        let key = ActorKey::Sym(actor);
        let Some(state) = self.actors.get(&key) else {
            return Err(harness(format!("inspect of unspawned actor {actor}")));
        };
        let expected = if state.alive {
            Outcome::InspectResult {
                worker: state.worker,
                started: state.started,
                suspended: state.suspended,
                stopping: state.stopping,
                poisoned: state.poisoned,
            }
        } else {
            Outcome::AdminRejected {
                reason: AdminFailure::NotFound,
            }
        };
        expect_eq(actual, &expected, "core.lifecycle", "inspect")?;
        if let Some((target, _)) = self.pending_admin_atomic {
            if target == actor {
                self.coverage.mark("core.admin-atomicity");
                self.pending_admin_atomic = None;
            }
        }
        self.tick_all()?;
        Ok(())
    }

    fn list(&mut self, actual: &Outcome) -> Result<(), Failure> {
        let mut expected: Vec<super::case::ListedActor> = self
            .actors
            .iter()
            .filter_map(|(key, state)| {
                let actor = key.sym()?;
                state.alive.then_some(super::case::ListedActor {
                    address: self.bindings.actor(actor)?,
                    worker: state.worker,
                    started: state.started,
                    suspended: state.suspended,
                })
            })
            .collect();
        expected.sort_by_key(|actor| actor.address);
        match actual {
            Outcome::Listed { actors } if *actors == expected => {}
            _ => {
                return Err(mismatch(
                    "core.lifecycle",
                    "actor census did not match the admitted live set",
                    &format!("expected {expected:?}, observed {actual:?}"),
                ));
            }
        }
        self.tick_all()?;
        Ok(())
    }

    fn replace(
        &mut self,
        target: u8,
        source: u8,
        mode: ReplaceMode,
        actual: &Outcome,
    ) -> Result<(), Failure> {
        let source_key = ActorKey::Sym(source);
        let target_key = ActorKey::Sym(target);
        let source_alive = self
            .actors
            .get(&source_key)
            .is_some_and(|state| state.alive);
        let source_value = self
            .actors
            .get(&source_key)
            .map(|state| state.count)
            .unwrap_or(0);
        if !source_alive {
            expect_replace(actual, source_value, AdminFailure::NotFound)?;
            self.tick_all()?;
            return Ok(());
        }
        // The first admin call reads the source state, then the worker advances.
        self.tick_all()?;
        let target_alive = self
            .actors
            .get(&target_key)
            .is_some_and(|state| state.alive);
        let expected_failure = match mode {
            ReplaceMode::Valid if target_alive => None,
            ReplaceMode::Valid => Some(AdminFailure::NotFound),
            ReplaceMode::WrongAddress => Some(AdminFailure::AddressMismatch),
            ReplaceMode::WrongType => Some(AdminFailure::TypeMismatch),
        };
        match expected_failure {
            None => {
                expect_eq(
                    actual,
                    &Outcome::ReplaceApplied { source_value },
                    "core.admin-atomicity",
                    "valid state replacement",
                )?;
                if let Some(state) = self.actors.get_mut(&target_key) {
                    state.count = source_value;
                }
            }
            Some(failure) => {
                expect_replace(actual, source_value, failure)?;
                let baseline = self
                    .actors
                    .get(&target_key)
                    .map(|state| state.count)
                    .unwrap_or(0);
                self.pending_admin_atomic = Some((target, baseline));
            }
        }
        self.tick_all()?;
        Ok(())
    }
}

fn expect_replace(
    actual: &Outcome,
    source_value: u64,
    failure: AdminFailure,
) -> Result<(), Failure> {
    match actual {
        Outcome::ReplaceRejected {
            reason,
            source_value: observed,
        } if *reason == failure && *observed == source_value => Ok(()),
        _ => Err(mismatch(
            "core.admin-atomicity",
            "state replacement did not follow the independent snapshot contract",
            &format!("expected source {source_value} and {failure:?}, observed {actual:?}"),
        )),
    }
}

fn tracks_lifecycle(kind: &ActorKind) -> bool {
    matches!(
        kind,
        ActorKind::Echo | ActorKind::Counter | ActorKind::Lifecycle | ActorKind::ParentChild
    )
}

fn multiset(notes: &[NoteObservation]) -> BTreeMap<NoteObservation, usize> {
    let mut counts = BTreeMap::new();
    for note in notes {
        *counts.entry(note.clone()).or_insert(0) += 1;
    }
    counts
}

fn expect_eq(
    actual: &Outcome,
    expected: &Outcome,
    invariant: &str,
    detail: &str,
) -> Result<(), Failure> {
    if actual == expected {
        Ok(())
    } else {
        Err(mismatch(
            invariant,
            detail,
            &format!("expected {expected:?}, observed {actual:?}"),
        ))
    }
}

fn mismatch(invariant: &str, detail: &str, evidence: &str) -> Failure {
    Failure::product(
        "swactor",
        "portable",
        invariant,
        detail,
        evidence.to_owned(),
    )
}

fn product(invariant: &str, detail: &str, evidence: String) -> Failure {
    Failure::product("swactor", "portable", invariant, detail, evidence)
}

fn harness(detail: impl Into<String>) -> Failure {
    Failure::harness("swactor", "portable", "core.observation", detail.into())
}
