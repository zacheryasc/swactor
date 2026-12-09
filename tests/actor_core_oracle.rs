//! Rust-observable conformance harness for the actor core contract.
//!
//! Every scenario drives the real runtime through public APIs and records only
//! observations from the case protocol: send acceptance, receive results,
//! handler replies, and admin outcomes. Internal begin/deliver events are not
//! observed here. The completion matrix checks that every contract id has an
//! explicit row and that every row names scenarios that exist.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use swactor::actor::{ActorAddress, ActorInterface, CapabilitySet, Ctx, EnvironmentBuilder};
use swactor::admin::{ActorStateSnapshot, AdminError};
use swactor::runtime::{Inbox, Runtime, RuntimeConfig, RuntimeParts, SingleThreadRuntime};
use swactor::std::{CtxWatching, StdExtension};

#[path = "actor_core_surface/mod.rs"]
mod surface;

#[derive(Clone)]
struct ReplyMsg {
    reply: ActorAddress,
    value: u64,
}

fn plain_host(config: RuntimeConfig) -> (Runtime, SingleThreadRuntime) {
    let parts = RuntimeParts::new(config);
    let runtime = parts.runtime().clone();
    let host = SingleThreadRuntime::new(parts);
    (runtime, host)
}

fn tick_n(host: &mut SingleThreadRuntime, n: usize) {
    for _ in 0..n {
        host.try_tick();
    }
}

#[derive(Clone)]
struct ReplyActor;

impl ActorInterface for ReplyActor {
    type Incoming = ReplyMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: ReplyMsg) {
        let _ = ctx.send(msg.reply, msg.value);
    }
}

#[derive(Clone)]
struct Counter {
    count: u64,
}

impl ActorInterface for Counter {
    type Incoming = ReplyMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: ReplyMsg) {
        self.count += 1;
        let _ = ctx.send(msg.reply, self.count);
    }
}

struct PanicActor;

impl ActorInterface for PanicActor {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: ()) {
        panic!("intentional panic");
    }
}

struct StopAfterOne;

impl ActorInterface for StopAfterOne {
    type Incoming = ReplyMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: ReplyMsg) {
        let _ = ctx.send(msg.reply, msg.value);
        ctx.stop_self();
    }
}

struct LifecycleActor {
    started: Arc<AtomicUsize>,
    stopped: Arc<AtomicUsize>,
    reply: ActorAddress,
}

impl ActorInterface for LifecycleActor {
    type Incoming = u64;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let _ = ctx.send(self.reply, value);
    }
}

struct PanicLifecycle {
    stopped: Arc<AtomicUsize>,
}

impl ActorInterface for PanicLifecycle {
    type Incoming = ();
    type Response = ();

    fn on_stop(&mut self, _ctx: &Ctx) {
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, _ctx: &Ctx, _msg: ()) {
        panic!("intentional lifecycle panic");
    }
}

struct Reentrancy {
    depth: Arc<AtomicUsize>,
    max_depth: Arc<AtomicUsize>,
    reply: ActorAddress,
    sent_self: bool,
}

impl ActorInterface for Reentrancy {
    type Incoming = ReplyMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: ReplyMsg) {
        let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_depth.fetch_max(depth, Ordering::SeqCst);
        if !self.sent_self {
            self.sent_self = true;
            let _ = ctx.send(
                ctx.self_addr(),
                ReplyMsg {
                    reply: self.reply,
                    value: msg.value + 1,
                },
            );
        }
        let _ = ctx.send(self.reply, depth as u64);
        self.depth.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Watcher {
    exits: Arc<AtomicUsize>,
    reply: ActorAddress,
    target: ActorAddress,
    registered: bool,
}

impl ActorInterface for Watcher {
    type Incoming = ();
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        if !self.registered {
            self.registered = true;
            ctx.watch(self.target);
        }
    }

    fn on_actor_exit(&mut self, ctx: &Ctx, _exited: swactor::actor::ActorExited) {
        self.exits.fetch_add(1, Ordering::SeqCst);
        let _ = ctx.send(self.reply, 99_u64);
    }

    fn handle(&mut self, _ctx: &Ctx, _msg: ()) {}
}

struct Parent {
    reply: ActorAddress,
}

impl ActorInterface for Parent {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let child = ctx.spawn(Child { reply: self.reply }).unwrap();
        let _ = ctx.send(child, value);
    }
}

struct Child {
    reply: ActorAddress,
}

impl ActorInterface for Child {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let _ = ctx.send(self.reply, value * 2);
    }
}

struct SelfSuspend {
    reply: ActorAddress,
    suspended: bool,
}

impl ActorInterface for SelfSuspend {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        if self.suspended {
            let _ = ctx.send(self.reply, value);
        } else {
            self.suspended = true;
            ctx.suspend_self();
        }
    }
}

struct StopWith {
    value: u64,
}

impl ActorInterface for StopWith {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _msg: ()) {
        ctx.stop_with(self.value);
    }
}

struct StartPanic;

impl ActorInterface for StartPanic {
    type Incoming = ();
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx) {
        panic!("intentional start panic");
    }

    fn handle(&mut self, _ctx: &Ctx, _msg: ()) {
        panic!("handler must not run after start panic");
    }
}

struct Restricted {
    target: ActorAddress,
    denied_send: Arc<std::sync::atomic::AtomicBool>,
    denied_spawn: Arc<std::sync::atomic::AtomicBool>,
}

impl ActorInterface for Restricted {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _msg: ()) {
        self.denied_send
            .store(ctx.send(self.target, 1_u64).is_err(), Ordering::SeqCst);
        self.denied_spawn
            .store(ctx.spawn(ReplyActor).is_err(), Ordering::SeqCst);
    }
}

struct ValueWatcher {
    target: ActorAddress,
    exit_value: Arc<AtomicUsize>,
    registered: bool,
}

impl ActorInterface for ValueWatcher {
    type Incoming = ();
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        if !self.registered {
            self.registered = true;
            ctx.watch(self.target);
        }
    }

    fn on_actor_exit(&mut self, _ctx: &Ctx, exited: swactor::actor::ActorExited) {
        let value = exited
            .exit_value
            .and_then(|value| value.downcast_ref::<u64>().copied())
            .unwrap_or(0);
        self.exit_value.store(value as usize, Ordering::SeqCst);
    }

    fn handle(&mut self, _ctx: &Ctx, _msg: ()) {}
}

fn reply_string(prefix: &str, value: Option<u64>) -> String {
    match value {
        Some(value) => format!("{prefix}:{value}"),
        None => format!("{prefix}:none"),
    }
}

fn result_string(prefix: &str, result: Result<(), swactor::Error>) -> String {
    match result {
        Ok(()) => format!("{prefix}:ok"),
        Err(_) => format!("{prefix}:err"),
    }
}

fn inbox_typed() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig::default());
    let inbox = rt.new_inbox::<u64>().unwrap();
    let addr = *inbox.addr();
    let mut out = vec!["created".to_owned()];
    out.push(result_string("send", rt.send_to(addr, 7_u64)));
    out.push(reply_string("recv", inbox.try_recv()));
    out
}

fn inbox_type_mismatch() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig::default());
    let inbox: Inbox<u64> = rt.new_inbox::<u64>().unwrap();
    let addr = *inbox.addr();
    let mut out = vec!["created".to_owned()];
    out.push(result_string("wrong_send", rt.send_to(addr, "wrong")));
    out.push(reply_string("wrong_recv", inbox.try_recv()));
    out.push(result_string("good_send", rt.send_to(addr, 9_u64)));
    out.push(reply_string("good_recv", inbox.try_recv()));
    out
}

fn inbox_closed() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig::default());
    let inbox = rt.new_inbox::<u64>().unwrap();
    let addr = *inbox.addr();
    drop(inbox);
    let mut out = vec!["dropped".to_owned()];
    out.push(result_string("send_after_drop", rt.send_to(addr, 1_u64)));
    out
}

fn actor_continuity() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(Counter { count: 0 }).unwrap();
    host.try_tick();
    for value in [1_u64, 2] {
        rt.send_to(
            actor,
            ReplyMsg {
                reply: *replies.addr(),
                value,
            },
        )
        .unwrap();
    }
    tick_n(&mut host, 3);
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out
}

fn actor_type_mismatch() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    let mut out = Vec::new();
    out.push(match rt.send_to(actor, "wrong-type") {
        Ok(()) => "wrong_send:ok".to_owned(),
        Err(_) => "wrong_send:err".to_owned(),
    });
    tick_n(&mut host, 2);
    out.push(format!(
        "after_wrong:{}",
        if replies.try_recv().is_some() {
            "reply"
        } else {
            "none"
        }
    ));
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 5,
        },
    )
    .unwrap();
    tick_n(&mut host, 2);
    out.push(reply_string("reply", replies.try_recv()));
    out
}

fn panic_isolation() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let panicking = rt.spawn(PanicActor).unwrap();
    let healthy = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    rt.send_to(panicking, ()).unwrap();
    rt.send_to(
        healthy,
        ReplyMsg {
            reply: *replies.addr(),
            value: 11,
        },
    )
    .unwrap();
    tick_n(&mut host, 3);
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("sibling:{value}"));
    }
    out
}

fn stop_after_one() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(StopAfterOne).unwrap();
    host.try_tick();
    for value in 1_u64..=3 {
        rt.send_to(
            actor,
            ReplyMsg {
                reply: *replies.addr(),
                value,
            },
        )
        .unwrap();
    }
    tick_n(&mut host, 3);
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out
}

fn suspend_resume() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    let mut out = Vec::new();
    rt.admin()
        .suspend_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 21,
        },
    )
    .unwrap();
    tick_n(&mut host, 2);
    out.push(format!(
        "suspended:{}",
        if replies.try_recv().is_some() {
            "reply"
        } else {
            "none"
        }
    ));
    rt.admin()
        .resume_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    tick_n(&mut host, 2);
    out.push(reply_string("resumed", replies.try_recv()));
    out
}

fn budget() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig {
        actor_message_budget: 2,
        ..Default::default()
    });
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    for value in 1_u64..=5 {
        rt.send_to(
            actor,
            ReplyMsg {
                reply: *replies.addr(),
                value,
            },
        )
        .unwrap();
    }
    host.try_tick();
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out
}

fn deferred_spawn() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let parent = rt
        .spawn(Parent {
            reply: *replies.addr(),
        })
        .unwrap();
    host.try_tick();
    rt.send_to(parent, 6_u64).unwrap();
    tick_n(&mut host, 8);
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("child:{value}"));
    }
    out
}

fn unknown_target() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig::default());
    let target = ActorAddress::new_random();
    vec![result_string("send", rt.send_to(target, 1_u64))]
}

fn distinct_occurrences() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(Counter { count: 0 }).unwrap();
    host.try_tick();
    for _ in 0..2 {
        rt.send_to(
            actor,
            ReplyMsg {
                reply: *replies.addr(),
                value: 7,
            },
        )
        .unwrap();
    }
    tick_n(&mut host, 4);
    let mut out = Vec::new();
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out
}

fn cleanup_removed() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let actor = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    rt.stop_actor(actor).unwrap();
    tick_n(&mut host, 2);
    let mut out = Vec::new();
    out.push(
        match rt.send_to(
            actor,
            ReplyMsg {
                reply: actor,
                value: 1,
            },
        ) {
            Ok(()) => "send_after_cleanup:ok".to_owned(),
            Err(_) => "send_after_cleanup:err".to_owned(),
        },
    );
    let inspect_err = rt
        .admin()
        .inspect_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .is_err();
    out.push(format!(
        "inspect:{}",
        if inspect_err { "not_found" } else { "found" }
    ));
    out
}

fn lifecycle_callbacks() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let started = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(AtomicUsize::new(0));
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt
        .spawn(LifecycleActor {
            started: started.clone(),
            stopped: stopped.clone(),
            reply: *replies.addr(),
        })
        .unwrap();
    host.try_tick();
    rt.send_to(actor, 1_u64).unwrap();
    tick_n(&mut host, 2);
    rt.stop_actor(actor).unwrap();
    let queued = rt.send_to(actor, 2_u64).is_ok();
    tick_n(&mut host, 3);
    let mut out = vec![
        format!("started:{}", started.load(Ordering::SeqCst)),
        format!("stopped:{}", stopped.load(Ordering::SeqCst)),
    ];
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out.push(format!(
        "send_after_stop:{}",
        if queued { "accepted" } else { "rejected" }
    ));
    out.push(match rt.send_to(actor, 3_u64) {
        Ok(()) => "send_after_cleanup:ok".to_owned(),
        Err(_) => "send_after_cleanup:err".to_owned(),
    });
    out
}

fn panic_cleanup() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let stopped = Arc::new(AtomicUsize::new(0));
    let actor = rt
        .spawn(PanicLifecycle {
            stopped: stopped.clone(),
        })
        .unwrap();
    host.try_tick();
    rt.send_to(actor, ()).unwrap();
    rt.send_to(actor, ()).unwrap();
    tick_n(&mut host, 2);
    vec![
        format!("on_stop:{}", stopped.load(Ordering::SeqCst)),
        match rt.send_to(actor, ()) {
            Ok(()) => "send_after_cleanup:ok".to_owned(),
            Err(_) => "send_after_cleanup:err".to_owned(),
        },
    ]
}

fn no_reentrant_handler() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let depth = Arc::new(AtomicUsize::new(0));
    let max_depth = Arc::new(AtomicUsize::new(0));
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt
        .spawn(Reentrancy {
            depth: depth.clone(),
            max_depth: max_depth.clone(),
            reply: *replies.addr(),
            sent_self: false,
        })
        .unwrap();
    host.try_tick();
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 1,
        },
    )
    .unwrap();
    tick_n(&mut host, 4);
    let mut replies_seen = 0;
    while replies.try_recv().is_some() {
        replies_seen += 1;
    }
    vec![
        format!("max_depth:{}", max_depth.load(Ordering::SeqCst)),
        format!("replies:{replies_seen}"),
    ]
}

fn state_isolation() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let first = rt.spawn(Counter { count: 0 }).unwrap();
    let second = rt.spawn(Counter { count: 0 }).unwrap();
    host.try_tick();
    for _ in 0..2 {
        rt.send_to(
            first,
            ReplyMsg {
                reply: *replies.addr(),
                value: 1,
            },
        )
        .unwrap();
    }
    rt.send_to(
        second,
        ReplyMsg {
            reply: *replies.addr(),
            value: 1,
        },
    )
    .unwrap();
    tick_n(&mut host, 5);
    let first_count = rt
        .admin()
        .get_actor_state::<Counter>(first)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap()
        .state
        .actor_instance
        .count;
    let second_count = rt
        .admin()
        .get_actor_state::<Counter>(second)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap()
        .state
        .actor_instance
        .count;
    vec![
        format!("first:{first_count}"),
        format!("second:{second_count}"),
    ]
}

fn death_notification() -> Vec<String> {
    let parts =
        RuntimeParts::new(RuntimeConfig::default()).with_extension(Arc::new(StdExtension::new()));
    let rt = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let exits = Arc::new(AtomicUsize::new(0));
    let replies = rt.new_inbox::<u64>().unwrap();
    let target = rt.spawn(ReplyActor).unwrap();
    let watcher = rt
        .spawn(Watcher {
            exits: exits.clone(),
            reply: *replies.addr(),
            target,
            registered: false,
        })
        .unwrap();
    tick_n(&mut host, 2);
    let _ = watcher;
    rt.stop_actor(target).unwrap();
    tick_n(&mut host, 4);
    let mut out = vec![format!("exits:{}", exits.load(Ordering::SeqCst))];
    while let Some(value) = replies.try_recv() {
        out.push(format!("reply:{value}"));
    }
    out
}

fn ingress_budget() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig {
        worker_ingress_budget: 1,
        ..Default::default()
    });
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    for value in 1_u64..=3 {
        rt.send_to(
            actor,
            ReplyMsg {
                reply: *replies.addr(),
                value,
            },
        )
        .unwrap();
    }
    host.try_tick();
    let first = replies.try_recv().unwrap_or(0);
    let second = replies.try_recv().unwrap_or(0);
    vec![format!("first:{first}"), format!("second:{second}")]
}

fn inbox_empty() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig::default());
    let inbox = rt.new_inbox::<u64>().unwrap();
    vec![reply_string("empty", inbox.try_recv())]
}

fn inbox_overflow() -> Vec<String> {
    let (rt, _host) = plain_host(RuntimeConfig {
        channel_buffer_size: 1,
        ..Default::default()
    });
    let inbox = rt.new_inbox::<u64>().unwrap();
    let addr = *inbox.addr();
    for value in 1_u64..=5 {
        rt.send_to(addr, value).unwrap();
    }
    let mut values = Vec::new();
    while let Some(value) = inbox.try_recv() {
        values.push(value.to_string());
    }
    vec![format!("values:{}", values.join(","))]
}

fn self_suspend() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt
        .spawn(SelfSuspend {
            reply: *replies.addr(),
            suspended: false,
        })
        .unwrap();
    host.try_tick();
    rt.send_to(actor, 7_u64).unwrap();
    host.try_tick();
    let mut out = vec![format!(
        "first:{}",
        if replies.try_recv().is_some() {
            "reply"
        } else {
            "none"
        }
    )];
    let suspended = rt
        .admin()
        .inspect_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    out.push(format!("suspended:{}", suspended.summary.status.suspended));
    rt.admin()
        .resume_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    rt.send_to(actor, 9_u64).unwrap();
    tick_n(&mut host, 2);
    out.push(reply_string("reply", replies.try_recv()));
    out
}

fn stop_with_exit_value() -> Vec<String> {
    let parts =
        RuntimeParts::new(RuntimeConfig::default()).with_extension(Arc::new(StdExtension::new()));
    let rt = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let exit_value = Arc::new(AtomicUsize::new(0));
    let target = rt.spawn(StopWith { value: 42 }).unwrap();
    let watcher = rt
        .spawn(ValueWatcher {
            target,
            exit_value: exit_value.clone(),
            registered: false,
        })
        .unwrap();
    tick_n(&mut host, 2);
    rt.send_to(target, ()).unwrap();
    tick_n(&mut host, 8);
    let _ = watcher;
    vec![format!("exit:{}", exit_value.load(Ordering::SeqCst))]
}

fn restricted_capabilities() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let denied_send = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let denied_spawn = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let target = rt.spawn(ReplyActor).unwrap();
    host.try_tick();
    let env = EnvironmentBuilder::new().set(CapabilitySet::new()).build();
    let actor = rt
        .spawn_with_env(
            Restricted {
                target,
                denied_send: denied_send.clone(),
                denied_spawn: denied_spawn.clone(),
            },
            env,
        )
        .unwrap();
    host.try_tick();
    rt.send_to(actor, ()).unwrap();
    tick_n(&mut host, 2);
    vec![
        format!("send_denied:{}", denied_send.load(Ordering::SeqCst)),
        format!("spawn_denied:{}", denied_spawn.load(Ordering::SeqCst)),
    ]
}

fn start_panic() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let actor = rt.spawn(StartPanic).unwrap();
    host.try_tick();
    tick_n(&mut host, 2);
    vec![match rt.send_to(actor, ()) {
        Ok(()) => "send_after_cleanup:ok".to_owned(),
        Err(_) => "send_after_cleanup:err".to_owned(),
    }]
}

fn admin_list_inspect() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let first = rt.spawn(Counter { count: 0 }).unwrap();
    let second = rt.spawn(Counter { count: 0 }).unwrap();
    tick_n(&mut host, 2);
    let listed = rt
        .admin()
        .list_actors()
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    let inspected = rt
        .admin()
        .inspect_actor(first)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    let missing = rt.admin().inspect_actor(ActorAddress::new_random());
    let missing_status = match missing {
        Ok(admin) => match admin.recv_ticking(&mut host, 10) {
            Err(AdminError::ActorNotFound { .. }) => "not_found",
            _ => "unexpected",
        },
        Err(_) => "request_error",
    };
    let _ = second;
    vec![
        format!("listed:{}", listed.actors.len()),
        format!("started:{}", inspected.summary.status.started),
        format!("missing:{missing_status}"),
    ]
}

fn admin_replace_state() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(Counter { count: 0 }).unwrap();
    tick_n(&mut host, 1);
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 1,
        },
    )
    .unwrap();
    tick_n(&mut host, 2);
    let _ = replies.try_recv();
    let before = rt
        .admin()
        .get_actor_state::<Counter>(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap()
        .state
        .actor_instance
        .count;
    rt.admin()
        .replace_actor_state(actor, ActorStateSnapshot::new(actor, Counter { count: 50 }))
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    let after = rt
        .admin()
        .get_actor_state::<Counter>(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap()
        .state
        .actor_instance
        .count;
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 1,
        },
    )
    .unwrap();
    tick_n(&mut host, 2);
    let reply = replies.try_recv();
    let mismatch = rt
        .admin()
        .replace_actor_state(
            actor,
            ActorStateSnapshot::new(ActorAddress::new_random(), Counter { count: 0 }),
        )
        .unwrap()
        .recv_ticking(&mut host, 10);
    let address_mismatch = matches!(mismatch, Err(AdminError::AddressMismatch { .. }));
    let type_mismatch = matches!(
        rt.admin()
            .get_actor_state::<ReplyActor>(actor)
            .unwrap()
            .recv_ticking(&mut host, 10),
        Err(AdminError::TypeMismatch { .. })
    );
    vec![
        format!("before:{before}"),
        format!("after:{after}"),
        format!("reply:{reply:?}"),
        format!("address_mismatch:{address_mismatch}"),
        format!("type_mismatch:{type_mismatch}"),
    ]
}

fn admin_stop_suspend() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<u64>().unwrap();
    let actor = rt.spawn(ReplyActor).unwrap();
    tick_n(&mut host, 1);
    rt.admin()
        .suspend_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    rt.send_to(
        actor,
        ReplyMsg {
            reply: *replies.addr(),
            value: 7,
        },
    )
    .unwrap();
    tick_n(&mut host, 2);
    let suspended = rt
        .admin()
        .inspect_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap()
        .summary
        .status
        .suspended;
    let no_reply = replies.try_recv().is_none();
    rt.admin()
        .stop_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
        .unwrap();
    tick_n(&mut host, 3);
    let rejected = rt.send_to(actor, ()).is_err();
    let gone = match rt
        .admin()
        .inspect_actor(actor)
        .unwrap()
        .recv_ticking(&mut host, 10)
    {
        Err(AdminError::ActorNotFound { .. }) => "not_found",
        _ => "unexpected",
    };
    vec![
        format!("suspended:{suspended}"),
        format!("no_reply:{no_reply}"),
        format!("rejected:{rejected}"),
        format!("gone:{gone}"),
    ]
}

struct Scenario {
    name: &'static str,
    contracts: &'static [&'static str],
    run: fn() -> Vec<String>,
    expected: &'static [&'static str],
}

fn check_scenario(name: &str) {
    let scenario = SCENARIOS
        .iter()
        .find(|scenario| scenario.name == name)
        .expect("scenario table contains the test scenario");
    let actual = (scenario.run)();
    let expected: Vec<String> = scenario.expected.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(
        actual, expected,
        "scenario {} produced unexpected observations",
        scenario.name
    );
}

/// Defines the scenario table and one `scenario_tests::<name>` test per row.
///
/// The test name is the scenario name, so `cargo test -- --exact
/// scenario_tests::inbox_typed` runs exactly one scenario. The coverage tool
/// uses that to attribute profiles to scenarios.
macro_rules! scenarios {
    (
        $(
            $name:ident => $run:path {
                contracts: $contracts:expr,
                expected: $expected:expr $(,)?
            } $(,)?
        )*
    ) => {
        const SCENARIOS: &[Scenario] = &[
            $(Scenario {
                name: stringify!($name),
                contracts: $contracts,
                run: $run,
                expected: $expected,
            }),*
        ];

        mod scenario_tests {
            use super::check_scenario;

            $(
                #[test]
                fn $name() {
                    check_scenario(stringify!($name));
                }
            )*
        }
    };
}

scenarios! {
    inbox_typed => inbox_typed {
        contracts: &["CORE-INBOX", "CORE-RECV"],
        expected: &["created", "send:ok", "recv:7"],
    },
    inbox_type_mismatch => inbox_type_mismatch {
        contracts: &["CORE-TYPE", "CORE-RECV"],
        expected: &[
            "created",
            "wrong_send:ok",
            "wrong_recv:none",
            "good_send:ok",
            "good_recv:9",
        ],
    },
    inbox_closed => inbox_closed {
        contracts: &["CORE-INBOX", "CORE-ACCEPT"],
        expected: &["dropped", "send_after_drop:err"],
    },
    actor_continuity => actor_continuity {
        contracts: &["CORE-CONT", "CORE-SINGLE", "CORE-OCC"],
        expected: &["reply:1", "reply:2"],
    },
    actor_type_mismatch => actor_type_mismatch {
        contracts: &["CORE-TYPE"],
        expected: &["wrong_send:ok", "after_wrong:none", "reply:5"],
    },
    panic_isolation => panic_isolation {
        contracts: &["CORE-PANIC"],
        expected: &["sibling:11"],
    },
    stop_after_one => stop_after_one {
        contracts: &["CORE-LIFE"],
        expected: &["reply:1"],
    },
    suspend_resume => suspend_resume {
        contracts: &["CORE-SUSP"],
        expected: &["suspended:none", "resumed:21"],
    },
    budget => budget {
        contracts: &["CORE-SINGLE"],
        expected: &["reply:1", "reply:2"],
    },
    deferred_spawn => deferred_spawn {
        contracts: &["CORE-INGRESS"],
        expected: &["child:12"],
    },
    unknown_target => unknown_target {
        contracts: &["CORE-ACCEPT"],
        expected: &["send:err"],
    },
    distinct_occurrences => distinct_occurrences {
        contracts: &["CORE-OCC", "CORE-SINGLE"],
        expected: &["reply:1", "reply:2"],
    },
    cleanup_removed => cleanup_removed {
        contracts: &["CORE-LIFE"],
        expected: &["send_after_cleanup:err", "inspect:not_found"],
    },
    lifecycle_callbacks => lifecycle_callbacks {
        contracts: &["CORE-LIFE"],
        expected: &[
            "started:1",
            "stopped:1",
            "reply:1",
            "send_after_stop:accepted",
            "send_after_cleanup:err",
        ],
    },
    panic_cleanup => panic_cleanup {
        contracts: &["CORE-PANIC", "CORE-LIFE"],
        expected: &["on_stop:0", "send_after_cleanup:err"],
    },
    no_reentrant_handler => no_reentrant_handler {
        contracts: &["CORE-SER", "CORE-SINGLE"],
        expected: &["max_depth:1", "replies:2"],
    },
    state_isolation => state_isolation {
        contracts: &["CORE-ISO", "CORE-CONT"],
        expected: &["first:2", "second:1"],
    },
    death_notification => death_notification {
        contracts: &["CORE-DEATH"],
        expected: &["exits:1", "reply:99"],
    },
    ingress_budget => ingress_budget {
        contracts: &["CORE-INGRESS"],
        expected: &["first:1", "second:0"],
    },
    inbox_empty => inbox_empty {
        contracts: &["CORE-RECV", "CORE-INBOX"],
        expected: &["empty:none"],
    },
    inbox_overflow => inbox_overflow {
        contracts: &["CORE-INBOX", "CORE-RECV"],
        expected: &["values:1,2,3,4,5"],
    },
    self_suspend => self_suspend {
        contracts: &["CORE-SUSP", "CORE-LIFE"],
        expected: &["first:none", "suspended:true", "reply:9"],
    },
    stop_with_exit_value => stop_with_exit_value {
        contracts: &["CORE-DEATH", "CORE-LIFE"],
        expected: &["exit:42"],
    },
    start_panic => start_panic {
        contracts: &["CORE-PANIC", "CORE-LIFE"],
        expected: &["send_after_cleanup:err"],
    },
    restricted_capabilities => restricted_capabilities {
        contracts: &["CORE-ACCEPT", "CORE-ISO"],
        expected: &["send_denied:true", "spawn_denied:true"],
    },
    admin_list_inspect => admin_list_inspect {
        contracts: &["ADMIN-READ"],
        expected: &["listed:2", "started:true", "missing:not_found"],
    },
    admin_replace_state => admin_replace_state {
        contracts: &["ADMIN-REPLACE"],
        expected: &[
            "before:1",
            "after:50",
            "reply:Some(51)",
            "address_mismatch:true",
            "type_mismatch:true",
        ],
    },
    admin_stop_suspend => admin_stop_suspend {
        contracts: &["ADMIN-CONTROL"],
        expected: &[
            "suspended:true",
            "no_reply:true",
            "rejected:true",
            "gone:not_found",
        ],
    },
    surface_helpers => surface::surface_helpers {
        contracts: &[],
        expected: &[
            "exit_u64:Some(7)",
            "exit_u32:None",
            "exit_eq:false",
            "exit_debug:ExitValue(..)",
            "down_eq:true",
            "down_ne:true",
            "exited_eq:true",
            "exited_ne:true",
            "addr_display:17:true",
            "addr_full:64",
            "runtime_address:17:true",
            "logged:\"svc\":MonitorRef(9):3",
            "binding:true",
            "env_empty:true:0",
            "env_built:2:false:true:Some(11)",
            "env_typeid:true",
            "env_copied:3:Some(true)",
            "env_default:true",
            "caps_debug:CapabilitySet { send_any: 1, send_typed: 1, can_spawn: true, services: 1, monitors: 1 }",
            "caps_checks:true:true:true:true:true:true:true:true:true:true",
            "caps_granted:true:true",
            "addr_hasher:9",
        ],
    },
    ctx_accessors => surface::ctx_accessors {
        contracts: &[],
        expected: &[
            "builder_nocaps:true",
            "child_parent:true",
            "child_send:true:stop:true",
            "env_get:None",
            "probe:parent_none=true:workers=1:total=1:raw_total=1:msgs=0:depth=1:types=0:env_len=0:env_empty=true:ext=false:inner_ext=false:observer=false",
            "stops:1",
        ],
    },
    handler_fallbacks => surface::handler_fallbacks {
        contracts: &["CORE-TYPE", "CORE-DEATH"],
        expected: &[
            "fallback:down=true:exited=true:types=2:msgs=2",
            "mismatches:1",
        ],
    },
    capability_matrix => surface::capability_matrix {
        contracts: &["CORE-ACCEPT", "CORE-ISO"],
        expected: &[
            "cap_probe:self=true:allowed=true:typed=true:denied=true:denied_stop=true:allowed_stop=true:spawn=true:spawn_env=true:spawn_builder=true",
            "cap_self:true",
            "cap_denied_hits:4",
            "cap_stopped:1",
        ],
    },
    telemetry_surface => surface::telemetry_surface {
        contracts: &[],
        expected: &[
            "parts_hook:[\"census\"]",
            "hook_kinds:[\"both\", \"vital\", \"activity\", \"vital\"]",
            "hook_workers:[0, 0, 0, 0]",
            "hook_counts:[1, 2, 2, 1]",
            "hook_processed:2",
            "hook_depth:1",
            "metrics_basic:basic:false:0",
            "label_basic:basic",
            "enabled_basic:true",
            "detailed_basic:None",
            "previous_basic:basic",
            "same_detailed:detailed",
            "is_detailed:true",
            "not_detailed:false",
            "capture_nonzero:true",
            "metrics_detailed:detailed:true:true:64",
            "metrics_p95_positive:true",
            "timings_full:1024",
            "timings_stale:0",
            "off:off:false",
            "off_state:false:true",
            "back:off",
            "hist_empty:None",
            "hist_p0:Some((0, Some(1)))",
            "hist_p50:Some((2, Some(2)))",
            "hist_p100:Some((4611686018427387905, None))",
            "raw_hist:6:10:5",
            "worker_stats:0:0:0",
        ],
    },
    admin_surface => surface::admin_surface {
        contracts: &["ADMIN-READ", "ADMIN-REPLACE", "ADMIN-CONTROL"],
        expected: &[
            "census_reply:[\"census:2\"]",
            "census_nonlocal:true",
            "cancelled:true",
            "list_dropped:true",
            "list_count:2",
            "reply_addr:true",
            "timeout:Err(Timeout)",
            "double_stop:Ok(OperationResult { applied: true }):Ok(OperationResult { applied: true })",
            "stopped_gone:true",
            "replace_wrong_type:true",
            "suspend:Ok(OperationResult { applied: true })",
            "resume:Ok(OperationResult { applied: true })",
            "missing_admin:true",
            "delayed_reply:true",
        ],
    },
    worker_deferred => surface::worker_deferred {
        contracts: &["CORE-INGRESS"],
        expected: &[
            "delivered:18",
            "unlimited:4",
            "external:true:true",
            "worker_isolation:true:true",
            "stop_missing:true",
            "host_work:false",
        ],
    },
    worker_extension => surface::worker_extension {
        contracts: &["CORE-DEATH", "CORE-LIFE"],
        expected: &[
            "has_work:true",
            "spawns:6",
            "deaths:2",
            "cleans:2",
            "gc:2",
            "requests:[\"1:req\"]",
            "same:[\"death-same\", \"from-stop-live\", \"from-stop-live\", \"tick-same\"]",
            "cross:[\"tick-cross\", \"death-cross\"]",
            "nonlocal:[\"death-nonlocal\", \"tick-nonlocal\"]",
            "extension_present:true",
            "null_extension:1",
        ],
    },
    lifecycle_requests => surface::lifecycle_requests {
        contracts: &["CORE-LIFE", "CORE-SUSP"],
        expected: &[
            "stopped:1",
            "stop:true",
            "stop_with:true",
            "both:true",
            "suspended:true",
            "suspended_signal:true",
            "running_stop_with:true",
            "stop_signal:true",
        ],
    },
}

const CONTRACT_IDS: &[&str] = &[
    "CORE-ACCEPT",
    "CORE-OCC",
    "CORE-DELIVERY",
    "CORE-SINGLE",
    "CORE-TYPE",
    "CORE-SER",
    "CORE-CONT",
    "CORE-ISO",
    "CORE-INBOX",
    "CORE-RECV",
    "CORE-LIFE",
    "CORE-PANIC",
    "CORE-SUSP",
    "CORE-DEATH",
    "CORE-INGRESS",
    "ADMIN-READ",
    "ADMIN-REPLACE",
    "ADMIN-CONTROL",
    "ENGINE-NR",
    "ENGINE-WAKE",
    "IMPL-PROGRESS",
];

struct MatrixRow {
    id: &'static str,
    lean: &'static [&'static str],
    rust: &'static [&'static str],
    status: &'static str,
}

const MATRIX: &[MatrixRow] = &[
    MatrixRow {
        id: "CORE-ACCEPT",
        lean: &["admit_unknown", "admit_tracked"],
        rust: &[
            "inbox_closed",
            "unknown_target",
            "restricted_capabilities",
            "capability_matrix",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-OCC",
        lean: &["admit_tracked", "distinct_occurrences"],
        rust: &["actor_continuity", "distinct_occurrences"],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-DELIVERY",
        lean: &["step_terminal", "stop_clears_pending"],
        rust: &["stop_after_one", "inbox_closed"],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-SINGLE",
        lean: &["Trace.terminal_stable", "consumed_stable"],
        rust: &[
            "actor_continuity",
            "budget",
            "distinct_occurrences",
            "no_reentrant_handler",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-TYPE",
        lean: &["begin_type_ok", "recv_type_ok", "endOk_type_ok"],
        rust: &[
            "inbox_type_mismatch",
            "actor_type_mismatch",
            "handler_fallbacks",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-SER",
        lean: &["begin_requires_idle", "begin_inFlight"],
        rust: &["no_reentrant_handler"],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-CONT",
        lean: &[],
        rust: &["actor_continuity", "state_isolation"],
        status: "partial",
    },
    MatrixRow {
        id: "CORE-ISO",
        lean: &[],
        rust: &[
            "state_isolation",
            "restricted_capabilities",
            "capability_matrix",
        ],
        status: "partial",
    },
    MatrixRow {
        id: "CORE-INBOX",
        lean: &["closeInbox_removed"],
        rust: &[
            "inbox_closed",
            "inbox_typed",
            "inbox_empty",
            "inbox_overflow",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-RECV",
        lean: &["recv_type_ok"],
        rust: &[
            "inbox_typed",
            "inbox_type_mismatch",
            "inbox_empty",
            "inbox_overflow",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-LIFE",
        lean: &["stop_clears_pending", "cleanup_removed"],
        rust: &[
            "stop_after_one",
            "lifecycle_callbacks",
            "cleanup_removed",
            "panic_cleanup",
            "self_suspend",
            "stop_with_exit_value",
            "start_panic",
            "worker_extension",
            "lifecycle_requests",
        ],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-PANIC",
        lean: &["endPanic_type_ok"],
        rust: &["panic_isolation", "panic_cleanup", "start_panic"],
        status: "covered",
    },
    MatrixRow {
        id: "CORE-SUSP",
        lean: &[],
        rust: &["suspend_resume", "self_suspend", "lifecycle_requests"],
        status: "partial",
    },
    MatrixRow {
        id: "CORE-DEATH",
        lean: &[],
        rust: &[
            "death_notification",
            "stop_with_exit_value",
            "handler_fallbacks",
            "worker_extension",
        ],
        status: "partial",
    },
    MatrixRow {
        id: "CORE-INGRESS",
        lean: &[],
        rust: &["deferred_spawn", "ingress_budget", "worker_deferred"],
        status: "partial",
    },
    MatrixRow {
        id: "ADMIN-READ",
        lean: &["admin_inspect_eq", "admin_list_eq"],
        rust: &["admin_list_inspect", "admin_surface"],
        status: "covered",
    },
    MatrixRow {
        id: "ADMIN-REPLACE",
        lean: &[
            "admin_replace_local",
            "admin_replace_preserves_tracked",
            "admin_replace_preserves_cursors",
        ],
        rust: &["admin_replace_state", "admin_surface"],
        status: "covered",
    },
    MatrixRow {
        id: "ADMIN-CONTROL",
        lean: &[
            "adminStep_wf",
            "admin_suspend_sets_status",
            "admin_resume_sets_status",
            "admin_missing_stop",
            "admin_missing_suspend",
            "admin_missing_resume",
            "admin_missing_replace",
        ],
        rust: &["admin_stop_suspend", "admin_surface"],
        status: "covered",
    },
    MatrixRow {
        id: "ENGINE-NR",
        lean: &[],
        rust: &[],
        status: "open",
    },
    MatrixRow {
        id: "ENGINE-WAKE",
        lean: &[],
        rust: &[],
        status: "open",
    },
    MatrixRow {
        id: "IMPL-PROGRESS",
        lean: &[],
        rust: &[],
        status: "open",
    },
];

struct ActionAdapter {
    action: &'static str,
    scenario: Option<&'static str>,
    status: &'static str,
}

const ACTION_ADAPTERS: &[ActionAdapter] = &[
    ActionAdapter {
        action: "spawn",
        scenario: Some("actor_continuity"),
        status: "covered",
    },
    ActionAdapter {
        action: "newInbox",
        scenario: Some("inbox_typed"),
        status: "covered",
    },
    ActionAdapter {
        action: "admit",
        scenario: Some("inbox_typed"),
        status: "covered",
    },
    ActionAdapter {
        action: "drop",
        scenario: Some("stop_after_one"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "deliver",
        scenario: Some("inbox_typed"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "start",
        scenario: Some("actor_continuity"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "begin",
        scenario: Some("actor_continuity"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "endOk",
        scenario: Some("actor_continuity"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "endPanic",
        scenario: Some("panic_isolation"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "mismatch",
        scenario: Some("inbox_type_mismatch"),
        status: "witnessed",
    },
    ActionAdapter {
        action: "recv",
        scenario: Some("inbox_typed"),
        status: "covered",
    },
    ActionAdapter {
        action: "closeInbox",
        scenario: Some("inbox_closed"),
        status: "covered",
    },
    ActionAdapter {
        action: "stop",
        scenario: Some("stop_after_one"),
        status: "covered",
    },
    ActionAdapter {
        action: "cleanup",
        scenario: Some("cleanup_removed"),
        status: "covered",
    },
    ActionAdapter {
        action: "suspend",
        scenario: Some("suspend_resume"),
        status: "covered",
    },
    ActionAdapter {
        action: "resume",
        scenario: Some("suspend_resume"),
        status: "covered",
    },
];

#[test]
fn adapter_coverage_is_declared() {
    let mut actions = std::collections::BTreeSet::new();
    for row in ACTION_ADAPTERS {
        assert!(
            actions.insert(row.action),
            "duplicate action {}",
            row.action
        );
        assert!(
            ["covered", "witnessed", "gap"].contains(&row.status),
            "action {} has unknown adapter status {}",
            row.action,
            row.status
        );
        if let Some(scenario) = row.scenario {
            assert!(
                SCENARIOS.iter().any(|entry| entry.name == scenario),
                "action {} names missing scenario {}",
                row.action,
                scenario
            );
        }
        if row.status == "gap" {
            assert!(
                row.scenario.is_none(),
                "gap action {} names an adapter",
                row.action
            );
        } else {
            assert!(
                row.scenario.is_some(),
                "covered action {} lacks an adapter",
                row.action
            );
        }
    }
    assert_eq!(
        actions.len(),
        16,
        "adapter table must list all model actions"
    );
}

#[test]
fn completion_matrix_is_complete() {
    let contract_count = CONTRACT_IDS.len();
    assert_eq!(
        MATRIX.len(),
        contract_count,
        "matrix rows must match contract ids"
    );

    let mut seen = std::collections::BTreeSet::new();
    for id in CONTRACT_IDS {
        assert!(seen.insert(*id), "duplicate contract id {id}");
    }

    for row in MATRIX {
        assert!(
            CONTRACT_IDS.contains(&row.id),
            "matrix row {} is not a contract id",
            row.id
        );
        assert!(
            ["covered", "partial", "model-only", "open"].contains(&row.status),
            "matrix row {} has unknown status {}",
            row.id,
            row.status
        );
        for name in row.lean {
            assert!(
                !name.is_empty(),
                "matrix row {} has an empty Lean evidence name",
                row.id
            );
        }
        for name in row.rust {
            assert!(
                SCENARIOS.iter().any(|scenario| scenario.name == *name),
                "matrix row {} names missing scenario {}",
                row.id,
                name
            );
        }
    }

    let matrix_ids: std::collections::BTreeSet<_> = MATRIX.iter().map(|row| row.id).collect();
    for id in CONTRACT_IDS {
        assert!(
            matrix_ids.contains(id),
            "contract id {id} has no matrix row"
        );
    }

    for scenario in SCENARIOS {
        for contract in scenario.contracts {
            assert!(
                MATRIX.iter().any(|row| row.id == *contract),
                "scenario {} names unknown contract {}",
                scenario.name,
                contract
            );
            assert!(
                MATRIX
                    .iter()
                    .any(|row| row.id == *contract && row.rust.contains(&scenario.name)),
                "scenario {} is not listed under {}",
                scenario.name,
                contract
            );
        }
    }
}
