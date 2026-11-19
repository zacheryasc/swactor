//! Typed program vocabulary for the `swactor` core component IR.
//!
//! Cases contain symbolic actor, inbox, ask and extension names. The executor
//! binds each symbol to a fresh runtime value; the model tracks only symbolic
//! relationships and contract-visible state.

use serde::{Deserialize, Serialize};

pub(crate) const MAX_INSTRUCTIONS: usize = 256;
pub(crate) const MAX_ACTORS: usize = 8;
pub(crate) const MAX_INBOXES: usize = 4;
pub(crate) const MAX_WORKERS: u8 = 4;
pub(crate) const MAX_BUDGET: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Case {
    pub(crate) language: Language,
    pub(crate) worker_count: u8,
    pub(crate) message_budget: usize,
    #[serde(default)]
    pub(crate) interactions: Vec<Interaction>,
    pub(crate) instructions: Vec<Instruction>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Interaction {
    SendBeforeStart,
    SendStopRace,
    PanicSibling,
    WatchExitAndWatcherDestruction,
    ChildSpawnAndParentDecision,
    AskCancelLateReply,
    SuspendAccumulateResume,
    ReplaceWithQueuedMessages,
    CrossWorkerDelayedProgress,
    RepeatedExtensionRegistration,
}

impl Interaction {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::SendBeforeStart => "send-before-start",
            Self::SendStopRace => "send-stop-race",
            Self::PanicSibling => "panic-sibling",
            Self::WatchExitAndWatcherDestruction => "watch-exit-and-watcher-destruction",
            Self::ChildSpawnAndParentDecision => "child-spawn-and-parent-decision",
            Self::AskCancelLateReply => "ask-cancel-late-reply",
            Self::SuspendAccumulateResume => "suspend-accumulate-resume",
            Self::ReplaceWithQueuedMessages => "replace-with-queued-messages",
            Self::CrossWorkerDelayedProgress => "cross-worker-delayed-progress",
            Self::RepeatedExtensionRegistration => "repeated-extension-registration",
        }
    }
}

pub(crate) const REQUIRED_INTERACTIONS: &[Interaction] = &[
    Interaction::SendBeforeStart,
    Interaction::SendStopRace,
    Interaction::PanicSibling,
    Interaction::WatchExitAndWatcherDestruction,
    Interaction::ChildSpawnAndParentDecision,
    Interaction::AskCancelLateReply,
    Interaction::SuspendAccumulateResume,
    Interaction::ReplaceWithQueuedMessages,
    Interaction::CrossWorkerDelayedProgress,
    Interaction::RepeatedExtensionRegistration,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Language {
    Runtime,
    InboxAdmin,
    MultiWorker,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Instruction {
    pub(crate) id: u32,
    pub(crate) op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum ActorKind {
    Echo,
    Counter,
    Lifecycle,
    ParentChild,
    Panic,
    WatchProbe { inbox: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChildKind {
    Echo,
    Counter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReplaceMode {
    Valid,
    WrongAddress,
    WrongType,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Op {
    CreateInbox {
        inbox: u8,
    },
    Spawn {
        actor: u8,
        kind: ActorKind,
    },
    SendEcho {
        actor: u8,
        token: u64,
        reply: u8,
    },
    SendAdd {
        actor: u8,
        token: u64,
        delta: u64,
        reply: u8,
    },
    SendProbe {
        actor: u8,
        token: u64,
        reply: u8,
    },
    SendForward {
        actor: u8,
        target: u8,
        token: u64,
        reply: u8,
    },
    RaceSendStop {
        actor: u8,
        token: u64,
        reply: u8,
    },
    TriggerPanic {
        actor: u8,
    },
    SendStopSelf {
        actor: u8,
    },
    SpawnChild {
        parent: u8,
        token: u64,
        child: ChildKind,
        reply: u8,
    },
    SendChild {
        parent: u8,
        token: u64,
        reply: u8,
    },
    Watch {
        watcher: u8,
        target: u8,
    },
    RuntimeStop {
        actor: u8,
    },
    AdminStop {
        actor: u8,
    },
    AdminSuspend {
        actor: u8,
    },
    AdminResume {
        actor: u8,
    },
    ReplaceFrom {
        target: u8,
        source: u8,
        mode: ReplaceMode,
    },
    GetStateCounter {
        actor: u8,
    },
    GetStateParent {
        parent: u8,
    },
    Inspect {
        actor: u8,
    },
    ListActors,
    ObserveLifecycle {
        actor: u8,
    },
    ObserveConcurrency,
    Tick {
        worker: Option<u8>,
        times: u8,
    },
    DrainInbox {
        inbox: u8,
    },
    DropInbox {
        inbox: u8,
    },
    AskBegin {
        ask: u8,
        actor: u8,
        token: u64,
    },
    AskPoll {
        ask: u8,
    },
    AskDrop {
        ask: u8,
    },
    NameRegister {
        name: String,
        actor: u8,
    },
    NameUnregister {
        name: String,
    },
    NameLookup {
        name: String,
    },
    GroupJoin {
        group: String,
        actor: u8,
    },
    GroupLeave {
        group: String,
        actor: u8,
    },
    GroupPublish {
        group: String,
        token: u64,
        reply: u8,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NoteKind {
    Echo,
    Count,
    Probe,
    ChildSpawned,
    WatchExited,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NoteObservation {
    pub(crate) token: u64,
    pub(crate) kind: NoteKind,
    pub(crate) value: u64,
    pub(crate) from: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AdminFailure {
    NotFound,
    AddressMismatch,
    TypeMismatch,
    Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListedActor {
    pub(crate) address: [u8; 32],
    pub(crate) worker: u8,
    pub(crate) started: bool,
    pub(crate) suspended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Outcome {
    InboxCreated,
    ActorSpawned {
        worker: u8,
    },
    MessageAccepted,
    MessageRejected,
    RaceIssued,
    Ticked {
        times: u8,
    },
    AdminApplied,
    AdminStopped,
    AdminRejected {
        reason: AdminFailure,
    },
    InspectResult {
        worker: u8,
        started: bool,
        suspended: bool,
        stopping: bool,
        poisoned: bool,
    },
    CounterState {
        value: u64,
    },
    ParentState {
        child: Option<[u8; 32]>,
    },
    ReplaceApplied {
        source_value: u64,
    },
    ReplaceRejected {
        reason: AdminFailure,
        source_value: u64,
    },
    LifecycleCounters {
        started: u64,
        stopped: u64,
    },
    ConcurrencyViolations {
        violations: u64,
    },
    InboxDrained {
        notes: Vec<NoteObservation>,
    },
    InboxDropped,
    AskAccepted,
    AskRejected,
    AskNote {
        note: Option<NoteObservation>,
    },
    AskDropped,
    NameStored,
    NameRejected,
    NameRemoved {
        address: Option<[u8; 32]>,
    },
    NameFound {
        address: Option<[u8; 32]>,
    },
    GroupPublished {
        count: usize,
    },
    Listed {
        actors: Vec<ListedActor>,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bindings {
    pub(crate) actors: Vec<(u8, [u8; 32])>,
    pub(crate) inboxes: Vec<(u8, [u8; 32])>,
    pub(crate) children: Vec<(u8, [u8; 32])>,
}

impl Bindings {
    pub(crate) fn actor(&self, actor: u8) -> Option<[u8; 32]> {
        self.actors
            .iter()
            .find_map(|(id, address)| (*id == actor).then_some(*address))
    }

    pub(crate) fn child(&self, parent: u8) -> Option<[u8; 32]> {
        self.children
            .iter()
            .find_map(|(id, address)| (*id == parent).then_some(*address))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservedStep {
    pub(crate) id: u32,
    pub(crate) outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) steps: Vec<ObservedStep>,
    pub(crate) bindings: Bindings,
}

impl Case {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.instructions.len() > MAX_INSTRUCTIONS {
            return Err(format!(
                "instruction count {} exceeds {MAX_INSTRUCTIONS}",
                self.instructions.len()
            ));
        }
        if self.worker_count == 0 || self.worker_count > MAX_WORKERS {
            return Err(format!(
                "worker count {} is outside 1..={MAX_WORKERS}",
                self.worker_count
            ));
        }
        if self.message_budget == 0 || self.message_budget > MAX_BUDGET {
            return Err(format!(
                "message budget {} is outside 1..={MAX_BUDGET}",
                self.message_budget
            ));
        }
        match self.language {
            Language::Runtime | Language::InboxAdmin => {
                if self.worker_count != 1 {
                    return Err(format!(
                        "{} language requires one worker",
                        language_name(self.language)
                    ));
                }
            }
            Language::MultiWorker => {
                if self.worker_count < 2 {
                    return Err("multiworker language requires at least two workers".to_owned());
                }
            }
        }

        let mut ids = std::collections::BTreeSet::new();
        let mut inboxes = std::collections::BTreeSet::new();
        let mut actors = std::collections::BTreeSet::new();
        let mut actor_kinds = std::collections::BTreeMap::new();
        let mut asks = std::collections::BTreeSet::new();
        let mut names = std::collections::BTreeSet::new();
        let mut groups = std::collections::BTreeMap::new();
        let mut watched = std::collections::BTreeSet::new();
        let mut parents_with_child = std::collections::BTreeSet::new();
        let mut ticked_since_child = std::collections::BTreeSet::new();
        let mut concurrency_observed = false;

        for instruction in &self.instructions {
            if !ids.insert(instruction.id) {
                return Err(format!("duplicate instruction id {}", instruction.id));
            }
            match &instruction.op {
                Op::CreateInbox { inbox } => {
                    if !inboxes.insert(*inbox) {
                        return Err(format!("duplicate inbox {inbox}"));
                    }
                    if inboxes.len() > MAX_INBOXES {
                        return Err(format!("inbox count exceeds {MAX_INBOXES}"));
                    }
                }
                Op::Spawn { actor, kind } => {
                    if !actors.insert(*actor) {
                        return Err(format!("duplicate actor {actor}"));
                    }
                    if actors.len() > MAX_ACTORS {
                        return Err(format!("actor count exceeds {MAX_ACTORS}"));
                    }
                    if let ActorKind::WatchProbe { inbox } = kind
                        && !inboxes.contains(inbox)
                    {
                        return Err(format!(
                            "instruction {} spawns a watcher with unknown inbox {inbox}",
                            instruction.id
                        ));
                    }
                    actor_kinds.insert(*actor, kind.clone());
                }
                Op::SendEcho { actor, reply, .. }
                | Op::SendAdd { actor, reply, .. }
                | Op::SendProbe { actor, reply, .. }
                | Op::RaceSendStop { actor, reply, .. } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    require_inbox(&inboxes, *reply, instruction.id)?;
                }
                Op::SendForward {
                    actor,
                    target,
                    reply,
                    ..
                } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    require_actor(&actors, *target, instruction.id)?;
                    require_inbox(&inboxes, *reply, instruction.id)?;
                }
                Op::TriggerPanic { actor } | Op::SendStopSelf { actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                }
                Op::SpawnChild {
                    parent,
                    reply,
                    child,
                    ..
                } => {
                    require_actor(&actors, *parent, instruction.id)?;
                    require_inbox(&inboxes, *reply, instruction.id)?;
                    if actor_kinds.get(parent) != Some(&ActorKind::ParentChild) {
                        return Err(format!(
                            "instruction {} spawns from a non-parent actor",
                            instruction.id
                        ));
                    }
                    parents_with_child.insert(*parent);
                    ticked_since_child.remove(parent);
                    let _ = child;
                }
                Op::SendChild { parent, reply, .. } => {
                    require_actor(&actors, *parent, instruction.id)?;
                    require_inbox(&inboxes, *reply, instruction.id)?;
                    if !parents_with_child.contains(parent) {
                        return Err(format!(
                            "instruction {} sends to a child that was never spawned",
                            instruction.id
                        ));
                    }
                    if !ticked_since_child.contains(parent) {
                        return Err(format!(
                            "instruction {} sends to a child before installation progress",
                            instruction.id
                        ));
                    }
                }
                Op::Watch { watcher, target } => {
                    require_actor(&actors, *watcher, instruction.id)?;
                    require_actor(&actors, *target, instruction.id)?;
                    if !matches!(actor_kinds.get(watcher), Some(ActorKind::WatchProbe { .. })) {
                        return Err(format!(
                            "instruction {} watches from a non-watcher actor",
                            instruction.id
                        ));
                    }
                    watched.insert((*watcher, *target));
                }
                Op::RuntimeStop { actor }
                | Op::AdminStop { actor }
                | Op::AdminSuspend { actor }
                | Op::AdminResume { actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                }
                Op::ReplaceFrom {
                    target,
                    source,
                    mode,
                } => {
                    require_actor(&actors, *target, instruction.id)?;
                    require_actor(&actors, *source, instruction.id)?;
                    if actor_kinds.get(source) != Some(&ActorKind::Counter) {
                        return Err(format!(
                            "instruction {} replaces from a non-counter actor",
                            instruction.id
                        ));
                    }
                    if *mode == ReplaceMode::WrongType
                        && actor_kinds.get(target) == Some(&ActorKind::Counter)
                    {
                        return Err(format!(
                            "instruction {} cannot express a wrong-type replacement",
                            instruction.id
                        ));
                    }
                    if *mode == ReplaceMode::Valid
                        && actor_kinds.get(target) != Some(&ActorKind::Counter)
                    {
                        return Err(format!(
                            "instruction {} replaces a non-counter actor with counter state",
                            instruction.id
                        ));
                    }
                }
                Op::GetStateCounter { actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    if actor_kinds.get(actor) != Some(&ActorKind::Counter) {
                        return Err(format!(
                            "instruction {} reads a non-counter actor",
                            instruction.id
                        ));
                    }
                }
                Op::GetStateParent { parent } => {
                    require_actor(&actors, *parent, instruction.id)?;
                    if actor_kinds.get(parent) != Some(&ActorKind::ParentChild) {
                        return Err(format!(
                            "instruction {} reads a non-parent actor",
                            instruction.id
                        ));
                    }
                }
                Op::Inspect { actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                }
                Op::ListActors => {}
                Op::ObserveLifecycle { actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                }
                Op::ObserveConcurrency => {
                    concurrency_observed = true;
                }
                Op::Tick { worker, times } => {
                    if *times == 0 || *times > 32 {
                        return Err(format!(
                            "instruction {} has invalid tick count {times}",
                            instruction.id
                        ));
                    }
                    if let Some(worker) = worker
                        && *worker >= self.worker_count
                    {
                        return Err(format!(
                            "instruction {} ticks unknown worker {worker}",
                            instruction.id
                        ));
                    }
                    if worker.is_none() {
                        for parent in &parents_with_child {
                            ticked_since_child.insert(*parent);
                        }
                    }
                }
                Op::DrainInbox { inbox } | Op::DropInbox { inbox } => {
                    require_inbox(&inboxes, *inbox, instruction.id)?;
                }
                Op::AskBegin { ask, actor, .. } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    if !asks.insert(*ask) {
                        return Err(format!("duplicate ask {ask}"));
                    }
                }
                Op::AskPoll { ask } | Op::AskDrop { ask } => {
                    if !asks.contains(ask) {
                        return Err(format!(
                            "instruction {} uses unknown ask {ask}",
                            instruction.id
                        ));
                    }
                }
                Op::NameRegister { name, actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    if name.is_empty() || name.len() > 64 {
                        return Err("name must be 1..=64 bytes".to_owned());
                    }
                    names.insert(name.clone());
                }
                Op::NameUnregister { name } | Op::NameLookup { name } => {
                    if name.is_empty() || name.len() > 64 {
                        return Err("name must be 1..=64 bytes".to_owned());
                    }
                }
                Op::GroupJoin { group, actor } | Op::GroupLeave { group, actor } => {
                    require_actor(&actors, *actor, instruction.id)?;
                    validate_group_name(group)?;
                    groups
                        .entry(group.clone())
                        .or_insert_with(std::collections::BTreeSet::new)
                        .insert(*actor);
                }
                Op::GroupPublish { group, reply, .. } => {
                    validate_group_name(group)?;
                    require_inbox(&inboxes, *reply, instruction.id)?;
                }
            }
            let forbidden = match self.language {
                Language::Runtime => matches!(
                    instruction.op,
                    Op::AskBegin { .. }
                        | Op::AskPoll { .. }
                        | Op::AskDrop { .. }
                        | Op::AdminStop { .. }
                        | Op::AdminSuspend { .. }
                        | Op::AdminResume { .. }
                        | Op::ReplaceFrom { .. }
                        | Op::GetStateCounter { .. }
                        | Op::GetStateParent { .. }
                        | Op::Inspect { .. }
                        | Op::ListActors
                ),
                Language::InboxAdmin => matches!(
                    instruction.op,
                    Op::NameRegister { .. }
                        | Op::NameUnregister { .. }
                        | Op::NameLookup { .. }
                        | Op::GroupJoin { .. }
                        | Op::GroupLeave { .. }
                        | Op::GroupPublish { .. }
                        | Op::Watch { .. }
                        | Op::SpawnChild { .. }
                        | Op::SendChild { .. }
                ),
                Language::MultiWorker => matches!(
                    instruction.op,
                    Op::AskBegin { .. }
                        | Op::AskPoll { .. }
                        | Op::AskDrop { .. }
                        | Op::AdminStop { .. }
                        | Op::AdminSuspend { .. }
                        | Op::AdminResume { .. }
                        | Op::ReplaceFrom { .. }
                        | Op::GetStateCounter { .. }
                        | Op::GetStateParent { .. }
                        | Op::Inspect { .. }
                        | Op::ListActors
                ),
            };
            if forbidden {
                return Err(format!(
                    "instruction {} is not admitted by the {} language",
                    instruction.id,
                    language_name(self.language)
                ));
            }
        }

        if matches!(self.language, Language::MultiWorker) && !concurrency_observed {
            return Err("multiworker language requires ObserveConcurrency".to_owned());
        }
        if matches!(self.language, Language::Runtime) {
            let ticked_each = self.instructions.iter().any(|instruction| {
                matches!(
                    instruction.op,
                    Op::Tick {
                        worker: Some(_),
                        ..
                    }
                )
            });
            if ticked_each && self.worker_count < 2 {
                return Err("explicit worker ticks require multiple workers".to_owned());
            }
        }
        let _ = watched;
        Ok(())
    }
}

fn language_name(language: Language) -> &'static str {
    match language {
        Language::Runtime => "runtime",
        Language::InboxAdmin => "inbox/admin",
        Language::MultiWorker => "multiworker",
    }
}

fn require_actor(
    actors: &std::collections::BTreeSet<u8>,
    actor: u8,
    instruction: u32,
) -> Result<(), String> {
    if actors.contains(&actor) {
        Ok(())
    } else {
        Err(format!(
            "instruction {instruction} references unknown actor {actor}"
        ))
    }
}

fn require_inbox(
    inboxes: &std::collections::BTreeSet<u8>,
    inbox: u8,
    instruction: u32,
) -> Result<(), String> {
    if inboxes.contains(&inbox) {
        Ok(())
    } else {
        Err(format!(
            "instruction {instruction} references unknown inbox {inbox}"
        ))
    }
}

fn validate_group_name(group: &str) -> Result<(), String> {
    if group.is_empty() || group.len() > 64 {
        Err("group name must be 1..=64 bytes".to_owned())
    } else {
        Ok(())
    }
}
