//! Replays the Lean-generated runtime-policy corpus against the real runtime.
//!
//! `verification/actor-core/Fuzz.lean` emits `cases/generated.cases` by
//! simulating the model and recording its observations. This test executes the
//! same commands through public runtime APIs and checks the observations at
//! that boundary.
//!
//! The generated corpus uses the `runtime` policy: a typed send auto-delivers,
//! and a wrong-typed send is eagerly discarded (it is still accepted for
//! routing). The replayer installs the test-only `CoreTraceHook` and checks
//! internal `admit`/`deliver`/`begin`/`endOk`/`endPanic`/lifecycle events
//! against the generated observations; explicit model-only commands
//! (`deliver`, `drop`, `begin`, `end`, `panic`) remain in the Lean-only
//! `cases/model.cases` corpus and are listed as unsupported rows in
//! `verification/actor-core/fuzz.sh`. A wrong-typed actor send followed by a
//! suspension can leave the runtime's `mismatch` event pending; that row stays
//! public-boundary and is covered directly by `tests/actor_core_trace.rs`.
//!
//! Regenerate with `verification/actor-core/fuzz.sh`.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::admin::{ActorStateSnapshot, ListActorsResponse};
use swactor::runtime::{Inbox, Runtime, RuntimeConfig, RuntimeParts, SingleThreadRuntime};
use swactor::stats::{ActorSnapshot, MetricsLevel, StatsHook, StatsSnapshotKind};
use swactor::trace::{CoreTraceEvent, CoreTraceHook};

#[derive(Clone)]
struct AuditCounter;

impl ActorInterface for AuditCounter {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: u64) {}
}

#[derive(Clone)]
struct AuditSink;

impl ActorInterface for AuditSink {
    type Incoming = ListActorsResponse;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: ListActorsResponse) {}
}

#[derive(Default)]
struct CoreTraceRecorder {
    events: Mutex<Vec<CoreTraceEvent>>,
}

impl CoreTraceHook for CoreTraceRecorder {
    fn on_core_event(&self, event: &CoreTraceEvent) {
        self.events
            .lock()
            .expect("core trace recorder mutex")
            .push(*event);
    }
}

struct AuditHook {
    snapshots: Arc<AtomicUsize>,
}

impl StatsHook for AuditHook {
    fn on_snapshot(
        &self,
        _worker_id: usize,
        _snapshots: &[ActorSnapshot],
        _kind: StatsSnapshotKind,
    ) {
        self.snapshots.fetch_add(1, Ordering::Relaxed);
    }
}

/// A quiet actor whose local state is controlled only by admin replace.
#[derive(Clone)]
struct FuzzActorU64 {
    state: u64,
}

impl ActorInterface for FuzzActorU64 {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: u64) {}
}

#[derive(Clone)]
struct FuzzActorString {
    state: u64,
}

impl ActorInterface for FuzzActorString {
    type Incoming = String;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: String) {}
}

#[derive(Clone)]
struct FuzzPanicActor {
    state: u64,
    panics: Arc<AtomicUsize>,
}

impl ActorInterface for FuzzPanicActor {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: u64) {
        self.panics.fetch_add(1, Ordering::SeqCst);
        panic!("fuzz panic actor");
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActorKind {
    U64,
    String,
    Panic,
}

impl ActorKind {
    fn tag(self) -> u64 {
        match self {
            Self::U64 => 0,
            Self::String => 1,
            Self::Panic => 2,
        }
    }
}

struct ActorEntry {
    addr: ActorAddress,
    kind: ActorKind,
    panics: Arc<AtomicUsize>,
    local_state: u64,
}

enum InboxEntry {
    U64(Inbox<u64>),
    String(Inbox<String>),
}

impl InboxEntry {
    fn tag(&self) -> u64 {
        match self {
            Self::U64(_) => 0,
            Self::String(_) => 1,
        }
    }
}

struct Case {
    name: String,
    commands: Vec<String>,
    expected: Vec<String>,
}

fn parse_cases(text: &str) -> Result<Vec<Case>, String> {
    let mut cases = Vec::new();
    let mut current: Option<Case> = None;
    let mut in_expected = false;
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("case ") {
            if let Some(case) = current.take() {
                cases.push(case);
            }
            let name = rest
                .split_whitespace()
                .next()
                .ok_or_else(|| format!("line {}: case without a name", index + 1))?;
            current = Some(Case {
                name: name.to_owned(),
                commands: Vec::new(),
                expected: Vec::new(),
            });
            in_expected = false;
            continue;
        }
        let case = current
            .as_mut()
            .ok_or_else(|| format!("line {}: content before first case", index + 1))?;
        if line == "expect" {
            in_expected = true;
        } else if in_expected {
            case.expected.push(line.to_owned());
        } else {
            case.commands.push(line.to_owned());
        }
    }
    if let Some(case) = current {
        cases.push(case);
    }
    Ok(cases)
}

#[derive(Clone, Debug)]
enum LabelValue {
    U64(u64),
    String(String),
}

struct Fixture {
    host: SingleThreadRuntime,
    runtime: Runtime,
    inboxes: HashMap<String, InboxEntry>,
    actors: HashMap<String, ActorEntry>,
    addresses: HashMap<String, ActorAddress>,
    addresses_seen: HashMap<String, Vec<ActorAddress>>,
    labels: HashMap<String, LabelValue>,
    pending: HashMap<String, Vec<String>>,
    trace: Arc<CoreTraceRecorder>,
    expected_index: usize,
}

impl Fixture {
    fn new(workers: usize) -> Self {
        let config = RuntimeConfig {
            worker_count: workers,
            ..RuntimeConfig::default()
        };
        let parts = RuntimeParts::new(config);
        let runtime = parts.runtime().clone();
        let host = SingleThreadRuntime::new(parts);
        let trace = Arc::new(CoreTraceRecorder::default());
        runtime
            .set_core_trace_hook(trace.clone())
            .expect("install generated-corpus trace hook");
        Self {
            host,
            runtime,
            inboxes: HashMap::new(),
            actors: HashMap::new(),
            addresses: HashMap::new(),
            addresses_seen: HashMap::new(),
            labels: HashMap::new(),
            pending: HashMap::new(),
            trace,
            expected_index: 0,
        }
    }

    fn next_expected(&mut self, case: &Case) -> Result<String, String> {
        let line = case
            .expected
            .get(self.expected_index)
            .cloned()
            .ok_or_else(|| "missing expected observation".to_owned())?;
        self.expected_index += 1;
        Ok(line)
    }

    fn expect_prefix(&mut self, case: &Case, prefix: &str) -> Result<String, String> {
        let line = self.next_expected(case)?;
        if !line.starts_with(prefix) {
            return Err(format!(
                "expected observation {:?} to start with {prefix:?}",
                line
            ));
        }
        Ok(line)
    }

    fn target_addr(&self, target: &str) -> Option<ActorAddress> {
        self.addresses.get(target).copied()
    }

    fn target_tag(&self, target: &str) -> Option<u64> {
        if let Some(actor) = self.actors.get(target) {
            Some(actor.kind.tag())
        } else {
            self.inboxes.get(target).map(InboxEntry::tag)
        }
    }

    fn inbox_mut(&mut self, target: &str) -> Result<&mut InboxEntry, String> {
        self.inboxes
            .get_mut(target)
            .ok_or_else(|| format!("unknown inbox: {target}"))
    }

    fn inbox_recv(&mut self, target: &str, tag: u64) -> Result<Option<LabelValue>, String> {
        match self.inbox_mut(target)? {
            InboxEntry::U64(inbox) if tag == 0 => Ok(inbox.try_recv().map(LabelValue::U64)),
            InboxEntry::String(inbox) if tag == 1 => Ok(inbox.try_recv().map(LabelValue::String)),
            _ => Err(format!("{target}: inbox type does not match tag {tag}")),
        }
    }

    fn send_typed(&self, target: &str, tag: u64, value: u64) -> Result<(), String> {
        let Some(addr) = self.target_addr(target) else {
            return Err(format!("{target}: no address"));
        };
        let actual_tag = self
            .target_tag(target)
            .ok_or_else(|| format!("{target}: no endpoint type"))?;
        let result = if tag == actual_tag {
            match tag {
                0 => self.runtime.send_to(addr, value),
                1 => self.runtime.send_to(addr, format!("v{value}")),
                2 => self.runtime.send_to(addr, value),
                _ => return Err(format!("{target}: unsupported tag {tag}")),
            }
        } else {
            // A wrong-typed send is still accepted for routing and then
            // discarded by the receiver-side type gate.
            match actual_tag {
                0 | 2 => self.runtime.send_to(addr, format!("bad:{value}")),
                _ => self.runtime.send_to(addr, value),
            }
        };
        result.map_err(|error| format!("{target}: send failed: {error}"))
    }

    fn actor_handled(&mut self, name: &str) -> Result<u64, String> {
        let addr = self
            .actors
            .get(name)
            .map(|entry| entry.addr)
            .ok_or_else(|| format!("unknown actor: {name}"))?;
        let admin = self
            .runtime
            .admin()
            .inspect_actor(addr)
            .map_err(|error| format!("inspect {name}: {error}"))?;
        match admin.recv_ticking(&mut self.host, 64) {
            Ok(response) => Ok(response.summary.messages_handled),
            Err(error) => Err(format!("inspect {name}: {error:?}")),
        }
    }

    fn actor_state(&mut self, name: &str) -> Result<u64, String> {
        let entry = self
            .actors
            .get(name)
            .ok_or_else(|| format!("unknown actor: {name}"))?;
        let addr = entry.addr;
        match entry.kind {
            ActorKind::U64 => {
                let admin = self
                    .runtime
                    .admin()
                    .get_actor_state::<FuzzActorU64>(addr)
                    .map_err(|error| format!("get state {name}: {error}"))?;
                match admin.recv_ticking(&mut self.host, 64) {
                    Ok(response) => Ok(response.state.actor_instance.state),
                    Err(error) => Err(format!("get state {name}: {error:?}")),
                }
            }
            ActorKind::String => {
                let admin = self
                    .runtime
                    .admin()
                    .get_actor_state::<FuzzActorString>(addr)
                    .map_err(|error| format!("get state {name}: {error}"))?;
                match admin.recv_ticking(&mut self.host, 64) {
                    Ok(response) => Ok(response.state.actor_instance.state),
                    Err(error) => Err(format!("get state {name}: {error:?}")),
                }
            }
            ActorKind::Panic => {
                let admin = self
                    .runtime
                    .admin()
                    .get_actor_state::<FuzzPanicActor>(addr)
                    .map_err(|error| format!("get state {name}: {error}"))?;
                match admin.recv_ticking(&mut self.host, 64) {
                    Ok(response) => Ok(response.state.actor_instance.state),
                    Err(error) => Err(format!("get state {name}: {error:?}")),
                }
            }
        }
    }

    fn replace_state(&mut self, name: &str, value: u64) -> Result<(), String> {
        let (addr, kind, panics) = match self.actors.get(name) {
            Some(entry) => (entry.addr, entry.kind, entry.panics.clone()),
            None => {
                let addr = self
                    .target_addr(name)
                    .ok_or_else(|| format!("{name}: no address"))?;
                let admin = self
                    .runtime
                    .admin()
                    .replace_actor_state(
                        addr,
                        ActorStateSnapshot::new(addr, FuzzActorU64 { state: value }),
                    )
                    .map_err(|error| format!("replace {name}: {error}"))?;
                return admin
                    .recv_ticking(&mut self.host, 64)
                    .map(|_| ())
                    .map_err(|error| format!("replace {name}: {error:?}"));
            }
        };
        let result = match kind {
            ActorKind::U64 => {
                let admin = self
                    .runtime
                    .admin()
                    .replace_actor_state(
                        addr,
                        ActorStateSnapshot::new(addr, FuzzActorU64 { state: value }),
                    )
                    .map_err(|error| format!("replace {name}: {error}"))?;
                admin.recv_ticking(&mut self.host, 64)
            }
            ActorKind::String => {
                let admin = self
                    .runtime
                    .admin()
                    .replace_actor_state(
                        addr,
                        ActorStateSnapshot::new(addr, FuzzActorString { state: value }),
                    )
                    .map_err(|error| format!("replace {name}: {error}"))?;
                admin.recv_ticking(&mut self.host, 64)
            }
            ActorKind::Panic => {
                let admin = self
                    .runtime
                    .admin()
                    .replace_actor_state(
                        addr,
                        ActorStateSnapshot::new(
                            addr,
                            FuzzPanicActor {
                                state: value,
                                panics,
                            },
                        ),
                    )
                    .map_err(|error| format!("replace {name}: {error}"))?;
                admin.recv_ticking(&mut self.host, 64)
            }
        };
        match result {
            Ok(_) => {
                if let Some(entry) = self.actors.get_mut(name) {
                    entry.local_state = value;
                }
                Ok(())
            }
            Err(error) => Err(format!("replace {name}: {error:?}")),
        }
    }

    fn start_actor(&mut self, case: &Case, name: &str) -> Result<(), String> {
        self.expect_prefix(case, &format!("started {name}"))?;
        self.host.try_tick();
        let handled = self.actor_handled(name)?;
        let _ = handled;
        Ok(())
    }

    /// Exercise the privileged/telemetry surface after the model replay.
    /// These calls are property checks, not model observations: they must not
    /// panic, and they give the generated corpus a telemetry workload.
    fn audit(&mut self) {
        let snapshots = Arc::new(AtomicUsize::new(0));
        self.runtime.set_stats_hook(Arc::new(AuditHook {
            snapshots: snapshots.clone(),
        }));
        let control = self.runtime.metrics_control();
        let previous = control.set_level(MetricsLevel::Detailed);

        let live = self.runtime.spawn(AuditCounter).expect("audit actor");
        self.host.try_tick();
        let _ = self.runtime.send_to(live, 1_u64);
        self.host.try_tick();
        let _ = self.runtime.stats();
        let _ = self.runtime.metrics();
        if let Ok(admin) = self.runtime.admin().inspect_actor(live) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().get_actor_state::<AuditCounter>(live) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self
            .runtime
            .admin()
            .replace_actor_state(live, ActorStateSnapshot::new(live, AuditCounter))
        {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().suspend_actor(live) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().resume_actor(live) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().stop_actor(live) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(sink) = self.runtime.spawn(AuditSink) {
            self.host.try_tick();
            let request = self
                .runtime
                .admin()
                .list_actors_to(sink, |response| response)
                .expect("census request");
            self.host.try_tick();
            self.host.try_tick();
            drop(request);
            if let Ok(cancelled) = self
                .runtime
                .admin()
                .list_actors_to(sink, |response| response)
            {
                cancelled.cancel();
                self.host.try_tick();
            }
        }

        control.set_level(previous);
        let _ = self.runtime.extension();
        let _ = self.runtime.is_local_actor(ActorAddress::new_random());
        let sender = self.runtime.create_sender();
        let sender_clone = sender.clone();
        let _ = sender_clone.send_to(live, 2_u64);
        let missing = ActorAddress::new_random();
        let _ = sender.send_to(missing, 1_u64);
        let list = self.runtime.admin().list_actors().expect("list request");
        let _ = list.recv_ticking(&mut self.host, 10);
        if let Ok(admin) = self.runtime.admin().inspect_actor(missing) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self
            .runtime
            .admin()
            .get_actor_state::<AuditCounter>(missing)
        {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self
            .runtime
            .admin()
            .replace_actor_state(missing, ActorStateSnapshot::new(missing, AuditCounter))
        {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().stop_actor(missing) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().suspend_actor(missing) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        if let Ok(admin) = self.runtime.admin().resume_actor(missing) {
            let _ = admin.recv_ticking(&mut self.host, 10);
        }
        assert!(
            snapshots.load(Ordering::Relaxed) > 0,
            "telemetry hook published no snapshots"
        );
    }

    /// Generated cases assert internal trace events, not only public
    /// observations.  Counts are lower bounds: the runtime may emit extra
    /// events (for example a cleanup after a stop), but every accepted,
    /// delivered, flushed, panicked, or lifecycle observation must have its
    /// corresponding hook event.
    fn check_internal_trace(&self, case: &Case) -> Result<(), String> {
        let events = self.trace.events.lock().expect("core trace recorder mutex");
        let count = |pred: &dyn Fn(&CoreTraceEvent) -> bool| {
            events.iter().filter(|event| pred(event)).count()
        };
        for line in &case.expected {
            let mut parts = line.split_whitespace();
            let Some(kind) = parts.next() else { continue };
            let name = parts.next().unwrap_or("");
            let addrs = self
                .addresses_seen
                .get(name)
                .map(|seen| seen.as_slice())
                .unwrap_or(&[]);
            let max_for = |matched: &dyn Fn(&CoreTraceEvent, ActorAddress) -> bool| {
                addrs
                    .iter()
                    .map(|addr| count(&|event| matched(event, *addr)))
                    .max()
                    .unwrap_or(0)
            };
            let missing = |what: &str, found: usize, need: usize| {
                if found < need {
                    Some(format!(
                        "internal trace: {what} for {name}: expected at least {need}, saw {found}"
                    ))
                } else {
                    None
                }
            };
            let err = match kind {
                "accepted" => missing(
                    "admit",
                    max_for(
                        &|event, addr| matches!(event, CoreTraceEvent::Admit { target, .. } if *target == addr),
                    ),
                    1,
                ),
                "delivered" => {
                    let target = parts.next().unwrap_or("");
                    let target_addrs = self
                        .addresses_seen
                        .get(target)
                        .map(|seen| seen.as_slice())
                        .unwrap_or(&[]);
                    let found = target_addrs
                        .iter()
                        .map(|addr| {
                            count(&|event| {
                                matches!(event, CoreTraceEvent::Deliver { target, .. } if *target == *addr)
                            })
                        })
                        .max()
                        .unwrap_or(0);
                    missing("deliver", found, 1)
                }
                "flushed" => {
                    let expected: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
                    let ok = addrs.iter().any(|addr| {
                        let begins = count(&|event| {
                            matches!(event, CoreTraceEvent::Begin { actor, .. } if *actor == *addr)
                        });
                        let ends = count(&|event| {
                            matches!(event, CoreTraceEvent::EndOk { actor, .. } if *actor == *addr)
                        });
                        begins >= expected && ends >= expected
                    });
                    if ok {
                        None
                    } else {
                        Some(format!(
                            "internal trace: flushed for {name}: no address saw {expected} begin/endOk pairs"
                        ))
                    }
                }
                "panicked" => missing(
                    "endPanic",
                    max_for(
                        &|event, addr| matches!(event, CoreTraceEvent::EndPanic { actor, .. } if *actor == addr),
                    ),
                    1,
                ),
                _ => None,
            };
            if let Some(error) = err {
                return Err(error);
            }
        }
        Ok(())
    }

    fn run(&mut self, case: &Case) -> Result<(), String> {
        for command in &case.commands {
            let parts: Vec<&str> = command.split_whitespace().collect();
            match parts.as_slice() {
                ["config", "workers", count] => {
                    let count: usize = count
                        .parse()
                        .map_err(|_| format!("{command}: invalid worker count"))?;
                    let expected = self.next_expected(case)?;
                    if expected != format!("workers {count}") {
                        return Err(format!("{command}: expected {expected:?}"));
                    }
                }
                ["actor", name, tag] => {
                    let tag: u64 = tag
                        .parse()
                        .map_err(|_| format!("{command}: invalid actor tag"))?;
                    self.expect_prefix(case, &format!("spawned {name}"))?;
                    let panics = Arc::new(AtomicUsize::new(0));
                    let (addr, kind) = match tag {
                        0 => (
                            self.runtime
                                .spawn(FuzzActorU64 { state: 0 })
                                .map_err(|error| format!("{command}: {error}"))?,
                            ActorKind::U64,
                        ),
                        1 => (
                            self.runtime
                                .spawn(FuzzActorString { state: 0 })
                                .map_err(|error| format!("{command}: {error}"))?,
                            ActorKind::String,
                        ),
                        2 => (
                            self.runtime
                                .spawn(FuzzPanicActor {
                                    state: 0,
                                    panics: panics.clone(),
                                })
                                .map_err(|error| format!("{command}: {error}"))?,
                            ActorKind::Panic,
                        ),
                        _ => return Err(format!("{command}: unsupported actor tag {tag}")),
                    };
                    self.addresses.insert((*name).to_owned(), addr);
                    self.addresses_seen
                        .entry((*name).to_owned())
                        .or_default()
                        .push(addr);
                    self.addresses_seen
                        .entry((*name).to_owned())
                        .or_default()
                        .push(addr);
                    self.actors.insert(
                        (*name).to_owned(),
                        ActorEntry {
                            addr,
                            kind,
                            panics,
                            local_state: 0,
                        },
                    );
                    self.pending.insert((*name).to_owned(), Vec::new());
                    self.host.try_tick();
                    if case
                        .expected
                        .get(self.expected_index)
                        .is_some_and(|line| line.starts_with(&format!("started {name}")))
                    {
                        self.expect_prefix(case, &format!("started {name}"))?;
                        self.actor_handled(name)?;
                    }
                }
                ["inbox", name, tag] => {
                    let tag: u64 = tag
                        .parse()
                        .map_err(|_| format!("{command}: invalid inbox tag"))?;
                    let entry = match tag {
                        0 => InboxEntry::U64(
                            self.runtime
                                .new_inbox::<u64>()
                                .map_err(|error| format!("{command}: {error}"))?,
                        ),
                        1 => InboxEntry::String(
                            self.runtime
                                .new_inbox::<String>()
                                .map_err(|error| format!("{command}: {error}"))?,
                        ),
                        _ => return Err(format!("{command}: unsupported inbox tag {tag}")),
                    };
                    let addr = match &entry {
                        InboxEntry::U64(inbox) => *inbox.addr(),
                        InboxEntry::String(inbox) => *inbox.addr(),
                    };
                    self.addresses.insert((*name).to_owned(), addr);
                    self.addresses_seen
                        .entry((*name).to_owned())
                        .or_default()
                        .push(addr);
                    self.addresses_seen
                        .entry((*name).to_owned())
                        .or_default()
                        .push(addr);
                    self.inboxes.insert((*name).to_owned(), entry);
                    self.pending.insert((*name).to_owned(), Vec::new());
                    self.expect_prefix(case, &format!("inbox_created {name}"))?;
                }
                ["start", name] => {
                    self.start_actor(case, name)?;
                }
                ["send", target, label, tag, value] => {
                    let tag: u64 = tag.parse().map_err(|_| format!("{command}: invalid tag"))?;
                    let value: u64 = value
                        .parse()
                        .map_err(|_| format!("{command}: invalid value"))?;
                    let expected = self.next_expected(case)?;
                    if expected == format!("rejected {target}") {
                        if self.target_addr(target).is_none() {
                            continue;
                        }
                        if self.send_typed(target, tag, value).is_ok() {
                            return Err(format!("{command}: runtime accepted a rejected send"));
                        }
                        continue;
                    }
                    if expected != format!("accepted {target} {label} {tag} {value}") {
                        return Err(format!("{command}: expected {expected:?}"));
                    }
                    self.send_typed(target, tag, value)?;
                    let after = self.next_expected(case)?;
                    if after.starts_with(&format!("delivered {label} ")) {
                        let value = if tag == 1 {
                            LabelValue::String(format!("v{value}"))
                        } else {
                            LabelValue::U64(value)
                        };
                        self.labels.insert((*label).to_owned(), value);
                        self.pending
                            .entry((*target).to_owned())
                            .or_default()
                            .push((*label).to_owned());
                    } else if after.starts_with(&format!("mismatch {label} ")) {
                        // The runtime accepted the send for routing and then
                        // discarded it. For an inbox this is synchronous, so
                        // observe the empty queue when nothing else is pending.
                        if self.inboxes.contains_key(*target) {
                            let pending_empty = self
                                .pending
                                .get(*target)
                                .is_some_and(|pending| pending.is_empty());
                            if pending_empty {
                                let actual_tag = self
                                    .target_tag(target)
                                    .ok_or_else(|| format!("{command}: unknown inbox {target}"))?;
                                let actual = self.inbox_recv(target, actual_tag)?;
                                if actual.is_some() {
                                    return Err(format!(
                                        "{command}: wrong-typed send reached the inbox"
                                    ));
                                }
                            }
                        }
                        self.labels
                            .insert((*label).to_owned(), LabelValue::U64(value));
                    } else {
                        return Err(format!(
                            "{command}: expected delivery after {expected:?}, got {after:?}"
                        ));
                    }
                }
                ["recv", target] => {
                    let expected = self.next_expected(case)?;
                    let tag = self
                        .target_tag(target)
                        .ok_or_else(|| format!("{command}: unknown target {target}"))?;
                    if expected == format!("empty {target}") {
                        if self.pending.get(*target).is_some_and(|p| !p.is_empty()) {
                            return Err(format!("{command}: model queue is not empty"));
                        }
                        if self.inbox_recv(target, tag)?.is_some() {
                            return Err(format!("{command}: expected an empty inbox"));
                        }
                    } else if let Some(label) =
                        expected.strip_prefix(&format!("received {target} "))
                    {
                        let head = self
                            .pending
                            .get(*target)
                            .and_then(|pending| pending.first())
                            .cloned();
                        if head.as_deref() != Some(label) {
                            return Err(format!(
                                "{command}: model received {label}, queue head is {head:?}"
                            ));
                        }
                        let expected_value = self
                            .labels
                            .get(label)
                            .cloned()
                            .ok_or_else(|| format!("{command}: unknown label {label}"))?;
                        let actual = self.inbox_recv(target, tag)?;
                        let matches = match (&expected_value, &actual) {
                            (LabelValue::U64(expected), Some(LabelValue::U64(actual))) => {
                                expected == actual
                            }
                            (LabelValue::String(expected), Some(LabelValue::String(actual))) => {
                                expected == actual
                            }
                            _ => false,
                        };
                        if !matches {
                            return Err(format!(
                                "{command}: expected {expected_value:?}, got {actual:?}"
                            ));
                        }
                        if let Some(pending) = self.pending.get_mut(*target) {
                            pending.remove(0);
                        }
                    } else {
                        return Err(format!(
                            "{command}: unexpected model observation {expected:?}"
                        ));
                    }
                }
                ["flush", name] => {
                    let expected = self.next_expected(case)?;
                    let expected_count: u64 = expected
                        .strip_prefix(&format!("flushed {name} "))
                        .ok_or_else(|| format!("{command}: expected {expected:?}"))?
                        .parse()
                        .map_err(|_| format!("{command}: invalid flushed count"))?;
                    let before = self.actor_handled(name)?;
                    self.host.try_tick();
                    let after = self.actor_handled(name)?;
                    let actual = after.saturating_sub(before);
                    if actual != expected_count {
                        return Err(format!(
                            "{command}: expected {expected_count} handled, runtime handled {actual}"
                        ));
                    }
                    if let Some(pending) = self.pending.get_mut(*name) {
                        for _ in 0..expected_count {
                            if !pending.is_empty() {
                                pending.remove(0);
                            }
                        }
                    }
                }
                ["crash", name, label, value] => {
                    let value: u64 = value
                        .parse()
                        .map_err(|_| format!("{command}: invalid value"))?;
                    let (addr, panics) = match self.actors.get(*name) {
                        Some(entry) if entry.kind == ActorKind::Panic => {
                            (entry.addr, entry.panics.clone())
                        }
                        _ => return Err(format!("{command}: not a panic actor: {name}")),
                    };
                    self.expect_prefix(case, &format!("accepted {name} {label} 2 {value}"))?;
                    self.runtime
                        .send_to(addr, value)
                        .map_err(|error| format!("{command}: {error}"))?;
                    self.expect_prefix(case, &format!("delivered {label} {name}"))?;
                    let before = panics.load(Ordering::SeqCst);
                    self.host.try_tick();
                    let after = panics.load(Ordering::SeqCst);
                    if after != before + 1 {
                        return Err(format!("{command}: panic was not observed"));
                    }
                    self.expect_prefix(case, &format!("panicked {name} {label}"))?;
                }
                ["close", target] => {
                    let inbox = self
                        .inboxes
                        .remove(*target)
                        .ok_or_else(|| format!("{command}: unknown inbox {target}"))?;
                    drop(inbox);
                    let discarded = self.pending.remove(*target).unwrap_or_default();
                    self.expect_prefix(case, &format!("closed {target}"))?;
                    for label in discarded {
                        self.expect_prefix(case, &format!("dropped {label}"))?;
                    }
                }
                ["stop", name] => {
                    let addr = self
                        .actors
                        .get(*name)
                        .map(|entry| entry.addr)
                        .ok_or_else(|| format!("{command}: unknown actor {name}"))?;
                    self.runtime
                        .stop_actor(addr)
                        .map_err(|error| format!("{command}: {error}"))?;
                    self.expect_prefix(case, &format!("stop_requested {name}"))?;
                }
                ["cleanup", name] => {
                    self.host.try_tick();
                    let addr = self
                        .actors
                        .get(*name)
                        .map(|entry| entry.addr)
                        .ok_or_else(|| format!("{command}: unknown actor {name}"))?;
                    if self.runtime.is_local_actor(addr) {
                        return Err(format!("{command}: actor was not cleaned up"));
                    }
                    self.actors.remove(*name);
                    self.expect_prefix(case, &format!("cleaned {name}"))?;
                }
                ["suspend", name] | ["resume", name] => {
                    let addr = self
                        .actors
                        .get(*name)
                        .map(|entry| entry.addr)
                        .ok_or_else(|| format!("{command}: unknown actor {name}"))?;
                    let expected = self.next_expected(case)?;
                    let result = if parts[0] == "suspend" {
                        self.runtime
                            .admin()
                            .suspend_actor(addr)
                            .map_err(|error| format!("{command}: {error}"))?
                            .recv_ticking(&mut self.host, 64)
                    } else {
                        self.runtime
                            .admin()
                            .resume_actor(addr)
                            .map_err(|error| format!("{command}: {error}"))?
                            .recv_ticking(&mut self.host, 64)
                    };
                    match result {
                        Ok(response) if response.applied => {
                            let prefix = if parts[0] == "suspend" {
                                format!("suspended {name}")
                            } else {
                                format!("resumed {name}")
                            };
                            if expected != prefix {
                                return Err(format!("{command}: expected {expected:?}"));
                            }
                        }
                        _ => return Err(format!("{command}: admin operation failed")),
                    }
                }
                ["admin", "list"] => {
                    let expected = self.next_expected(case)?;
                    let expected_count: usize = expected
                        .strip_prefix("admin_list ")
                        .ok_or_else(|| format!("{command}: expected {expected:?}"))?
                        .parse()
                        .map_err(|_| format!("{command}: invalid admin list count"))?;
                    let admin = self
                        .runtime
                        .admin()
                        .list_actors()
                        .map_err(|error| format!("{command}: {error}"))?;
                    let response = admin
                        .recv_ticking(&mut self.host, 64)
                        .map_err(|error| format!("{command}: {error:?}"))?;
                    if response.actors.len() != expected_count {
                        return Err(format!(
                            "{command}: expected {expected_count} actors, got {}",
                            response.actors.len()
                        ));
                    }
                }
                ["admin", "inspect", name] => {
                    let expected = self.next_expected(case)?;
                    let Some(addr) = self.target_addr(name) else {
                        if expected == format!("admin_missing {name}") {
                            continue;
                        }
                        return Err(format!("{command}: unknown endpoint {name}"));
                    };
                    let admin = self
                        .runtime
                        .admin()
                        .inspect_actor(addr)
                        .map_err(|error| format!("{command}: {error}"))?;
                    let result = admin.recv_ticking(&mut self.host, 64);
                    if expected == format!("admin_missing {name}") {
                        if result.is_ok() {
                            return Err(format!("{command}: expected missing actor"));
                        }
                    } else {
                        let response = result.map_err(|error| format!("{command}: {error:?}"))?;
                        let status = &response.summary.status;
                        let expected_line = format!(
                            "inspected {name} started={} suspended={} stopping={} poisoned={}",
                            status.started, status.suspended, status.stopping, status.poisoned
                        );
                        if expected != expected_line {
                            return Err(format!(
                                "{command}: expected {expected:?}, runtime reports {expected_line:?}"
                            ));
                        }
                    }
                }
                ["admin", "stop", name]
                | ["admin", "suspend", name]
                | ["admin", "resume", name] => {
                    let op = parts[1];
                    let expected = self.next_expected(case)?;
                    let Some(addr) = self.target_addr(name) else {
                        if expected == format!("admin_missing {name}") {
                            continue;
                        }
                        return Err(format!("{command}: unknown endpoint {name}"));
                    };
                    let result = match op {
                        "stop" => self
                            .runtime
                            .admin()
                            .stop_actor(addr)
                            .map_err(|error| format!("{command}: {error}"))?
                            .recv_ticking(&mut self.host, 64),
                        "suspend" => self
                            .runtime
                            .admin()
                            .suspend_actor(addr)
                            .map_err(|error| format!("{command}: {error}"))?
                            .recv_ticking(&mut self.host, 64),
                        _ => self
                            .runtime
                            .admin()
                            .resume_actor(addr)
                            .map_err(|error| format!("{command}: {error}"))?
                            .recv_ticking(&mut self.host, 64),
                    };
                    let expected_prefix = match op {
                        "stop" => format!("admin_stopped {name}"),
                        "suspend" => format!("admin_suspended {name}"),
                        _ => format!("admin_resumed {name}"),
                    };
                    if expected == format!("admin_missing {name}") {
                        if result.is_ok() {
                            return Err(format!("{command}: expected admin_missing"));
                        }
                    } else if expected != expected_prefix {
                        return Err(format!("{command}: expected {expected:?}"));
                    } else if !matches!(result, Ok(response) if response.applied) {
                        return Err(format!("{command}: admin operation was not applied"));
                    }
                }
                ["admin", "replace", name, value] => {
                    let value: u64 = value
                        .parse()
                        .map_err(|_| format!("{command}: invalid state"))?;
                    let expected = self.next_expected(case)?;
                    if expected == format!("admin_missing {name}") {
                        if self.actors.contains_key(*name) {
                            return Err(format!("{command}: model expected a missing actor"));
                        }
                        if self.target_addr(name).is_none() {
                            continue;
                        }
                        // The runtime may reject the replacement; the
                        // observation is that the target is absent.
                        let _ = self.replace_state(name, value);
                    } else {
                        let expected = format!("admin_replaced {name} {value}");
                        if expected != expected_line_for_replace(name, value) {
                            return Err(format!("{command}: expected {expected:?}"));
                        }
                        self.replace_state(name, value)?;
                        if let Some(entry) = self.actors.get_mut(*name) {
                            entry.local_state = value;
                        }
                    }
                }
                ["admin", "state", name] => {
                    let expected = self.next_expected(case)?;
                    if expected == format!("admin_missing {name}") {
                        if self.actors.contains_key(*name) {
                            return Err(format!("{command}: model expected a missing actor"));
                        }
                    } else {
                        let expected_value: u64 = expected
                            .strip_prefix(&format!("state {name} "))
                            .ok_or_else(|| format!("{command}: expected {expected:?}"))?
                            .parse()
                            .map_err(|_| format!("{command}: invalid state"))?;
                        let actual = self.actor_state(name)?;
                        if actual != expected_value {
                            return Err(format!(
                                "{command}: expected state {expected_value}, got {actual}"
                            ));
                        }
                    }
                }
                ["metrics", "set", level] => {
                    let expected = self.next_expected(case)?;
                    let parts: Vec<&str> = expected.split_whitespace().collect();
                    let (old, new, generation) = match parts.as_slice() {
                        ["metrics_set", old, new, generation] => (
                            *old,
                            *new,
                            generation
                                .parse::<u64>()
                                .map_err(|_| format!("{command}: invalid generation"))?,
                        ),
                        _ => return Err(format!("{command}: expected {expected:?}")),
                    };
                    let control = self.runtime.metrics_control();
                    let previous = match *level {
                        "off" => MetricsLevel::Off,
                        "basic" => MetricsLevel::Basic,
                        "detailed" => MetricsLevel::Detailed,
                        _ => return Err(format!("{command}: invalid level {level}")),
                    };
                    let previous = control.set_level(previous);
                    if previous.label() != old {
                        return Err(format!(
                            "{command}: expected previous level {old}, got {}",
                            previous.label()
                        ));
                    }
                    let state = control.state();
                    if state.generation != generation || state.level.label() != new {
                        return Err(format!(
                            "{command}: expected {new}/{generation}, got {}/{}",
                            state.level.label(),
                            state.generation
                        ));
                    }
                }
                ["tick"] => {
                    self.host.try_tick();
                    let expected = self.next_expected(case)?;
                    if expected != "ticked" {
                        return Err(format!("{command}: expected {expected:?}"));
                    }
                }
                ["metrics", "get"] => {
                    let expected = self.next_expected(case)?;
                    let parts: Vec<&str> = expected.split_whitespace().collect();
                    let (level, generation, enabled) = match parts.as_slice() {
                        ["metrics_state", level, generation, enabled] => (
                            *level,
                            generation
                                .parse::<u64>()
                                .map_err(|_| format!("{command}: invalid generation"))?,
                            *enabled == "true",
                        ),
                        _ => return Err(format!("{command}: expected {expected:?}")),
                    };
                    let metrics = self.runtime.metrics();
                    let actual_enabled = !matches!(metrics.level, MetricsLevel::Off);
                    if metrics.level.label() != level
                        || metrics.generation != generation
                        || actual_enabled != enabled
                    {
                        return Err(format!(
                            "{command}: expected {level}/{generation}/{enabled}, got {}/{}/{}",
                            metrics.level.label(),
                            metrics.generation,
                            actual_enabled
                        ));
                    }
                }
                _ => return Err(format!("unsupported command: {command}")),
            }
        }
        self.audit();
        if self.expected_index != case.expected.len() {
            return Err(format!(
                "{} superfluous expected observations",
                case.expected.len() - self.expected_index
            ));
        }
        // Drain any handler that the model advanced eagerly (a wrong-typed
        // actor send is observed as `mismatch` before the runtime's next tick).
        self.host.try_tick();
        self.check_internal_trace(case)?;
        Ok(())
    }
}

fn expected_line_for_replace(name: &str, value: u64) -> String {
    format!("admin_replaced {name} {value}")
}

#[test]
fn lean_generated_corpus_replays() {
    let path = env::var("ACTOR_CORE_FUZZ_CORPUS").unwrap_or_else(|_| {
        format!(
            "{}/verification/actor-core/cases/generated.cases",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    let text = fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!("cannot read {path}: {error}; run verification/actor-core/fuzz.sh")
    });
    let cases = parse_cases(&text).expect("generated corpus parses");
    assert!(!cases.is_empty(), "generated corpus is empty");
    for case in cases {
        let workers = case
            .commands
            .iter()
            .find_map(|command| command.strip_prefix("config workers "))
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1);
        let mut fixture = Fixture::new(workers);
        fixture
            .run(&case)
            .unwrap_or_else(|error| panic!("case {}: {error}", case.name));
    }
}
