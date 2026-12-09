//! Deterministic checks that the D1 core trace hook observes the internal
//! transition sequence for admission, delivery, handling, panics, and type
//! mismatches.

use std::sync::{Arc, Mutex};

use swactor::actor::{ActorAddress, ActorInterface, Ctx, StopReason};
use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts, SingleThreadRuntime};
use swactor::trace::{CoreTraceEvent, CoreTraceHook};

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<CoreTraceEvent>>,
}

impl CoreTraceHook for Recorder {
    fn on_core_event(&self, event: &CoreTraceEvent) {
        self.events
            .lock()
            .expect("core trace recorder mutex")
            .push(*event);
    }
}

fn host_with_hook() -> (Runtime, SingleThreadRuntime, Arc<Recorder>) {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let host = SingleThreadRuntime::new(parts);
    let recorder = Arc::new(Recorder::default());
    runtime
        .set_core_trace_hook(recorder.clone())
        .expect("install core trace hook");
    (runtime, host, recorder)
}

fn actor_kinds(events: &[CoreTraceEvent], actor: ActorAddress) -> Vec<&'static str> {
    events
        .iter()
        .filter_map(|event| match event {
            CoreTraceEvent::Admit { target, .. } if *target == actor => Some("admit"),
            CoreTraceEvent::Deliver { target, .. } if *target == actor => Some("deliver"),
            CoreTraceEvent::Begin { actor: who, .. } if *who == actor => Some("begin"),
            CoreTraceEvent::EndOk { actor: who, .. } if *who == actor => Some("endOk"),
            CoreTraceEvent::EndPanic { actor: who, .. } if *who == actor => Some("endPanic"),
            CoreTraceEvent::Mismatch { actor: who, .. } if *who == actor => Some("mismatch"),
            _ => None,
        })
        .collect()
}

#[derive(Clone)]
struct Ping {
    reply_to: ActorAddress,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Reply {
    value: u64,
}

struct Echo;

impl ActorInterface for Echo {
    type Incoming = Ping;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: Ping) {
        let _ = ctx.send(msg.reply_to, Reply { value: 42 });
    }
}

#[test]
fn traces_admission_delivery_begin_and_end_ok() {
    let (runtime, mut host, recorder) = host_with_hook();
    assert!(
        runtime
            .set_core_trace_hook(Arc::new(Recorder::default()))
            .is_err(),
        "the hook is installed once"
    );

    let inbox = runtime.new_inbox::<Reply>().expect("create inbox");
    let inbox_addr = *inbox.addr();
    let actor = runtime.spawn(Echo).expect("spawn actor");

    // First pass runs on_start; the second delivers and handles one message.
    host.try_tick();
    runtime
        .send_to(
            actor,
            Ping {
                reply_to: inbox_addr,
            },
        )
        .expect("admit message");
    host.try_tick();

    assert_eq!(inbox.try_recv(), Some(Reply { value: 42 }));

    let events = recorder
        .events
        .lock()
        .expect("core trace recorder mutex")
        .clone();

    assert_eq!(
        actor_kinds(&events, actor),
        ["admit", "deliver", "begin", "endOk"]
    );
    assert!(events.iter().any(|event| matches!(
        event,
        CoreTraceEvent::Admit { target, message_type: Some(name), .. }
            if *target == actor && name.ends_with("Ping")
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        CoreTraceEvent::Deliver { target, message_type: Some(name), .. }
            if *target == inbox_addr && name.ends_with("Reply")
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        CoreTraceEvent::Recv { inbox, message_type: Some(name), .. }
            if *inbox == inbox_addr && name.ends_with("Reply")
    )));
}

struct Panics;

impl ActorInterface for Panics {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, value: u64) {
        assert!(value != 1, "boom");
    }
}

#[test]
fn traces_panic_end_and_cleanup() {
    let (runtime, mut host, recorder) = host_with_hook();
    let actor = runtime.spawn(Panics).expect("spawn actor");
    host.try_tick();
    runtime.send_to(actor, 1_u64).expect("admit message");
    host.try_tick();

    let events = recorder
        .events
        .lock()
        .expect("core trace recorder mutex")
        .clone();
    let kinds: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            CoreTraceEvent::Begin { actor: who, .. } if *who == actor => Some("begin"),
            CoreTraceEvent::EndPanic { actor: who, .. } if *who == actor => Some("endPanic"),
            CoreTraceEvent::Cleanup {
                actor: who,
                reason: StopReason::Panicked,
            } if *who == actor => Some("cleanup"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["begin", "endPanic", "cleanup"]);
}

struct Typed;

impl ActorInterface for Typed {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

#[test]
fn traces_type_mismatch() {
    let (runtime, mut host, recorder) = host_with_hook();
    let actor = runtime.spawn(Typed).expect("spawn actor");
    host.try_tick();
    runtime
        .send_to(actor, String::from("not a u64"))
        .expect("admit wrong-type message");
    host.try_tick();

    let events = recorder
        .events
        .lock()
        .expect("core trace recorder mutex")
        .clone();
    let kinds: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            CoreTraceEvent::Begin { actor: who, .. } if *who == actor => Some("begin"),
            CoreTraceEvent::Mismatch { actor: who, .. } if *who == actor => Some("mismatch"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["begin", "mismatch"]);
    assert!(events.iter().any(|event| matches!(
        event,
        CoreTraceEvent::Mismatch { actor: who, expected_message_type: Some(name), .. }
            if *who == actor && name.ends_with("u64")
    )));
}
