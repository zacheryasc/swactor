use std::time::Duration;

use swactor::actor::{ActorInterface, Ctx};
use swactor::runtime::ExternalSender;
use swactor_engine::{ActorCompletion, ActorTimer, EngineHandle};
use tokio::sync::mpsc::UnboundedSender;

#[derive(Clone)]
pub struct PeerObservation {
    pub connected: bool,
    pub joining: bool,
}

#[derive(Clone)]
pub enum NodeIn {
    Changed,
    Retry,
    Telemetry,
    Echo,
    Peers(Vec<PeerObservation>),
    Stopped(Result<(), String>),
    /// Test-only mailbox barrier: proves all earlier messages were handled
    /// without changing lifecycle state or scheduling another effect.
    #[cfg(test)]
    Barrier,
}

pub enum Effect {
    Observe,
    Join(usize),
    Telemetry,
    Echo,
    /// Test-only acknowledgment for `NodeIn::Barrier`.
    #[cfg(test)]
    Barrier,
}

pub struct Lifecycle {
    clock: EngineHandle,
    sender: ExternalSender,
    effects: UnboundedSender<Effect>,
    completion: ActorCompletion<Result<(), String>>,
    timer: Option<ActorTimer>,
    telemetry_timer: Option<ActorTimer>,
    echo_timer: Option<ActorTimer>,
    is_operator: bool,
    observing: bool,
    stopped: bool,
}

impl Lifecycle {
    pub fn new(
        clock: EngineHandle,
        sender: ExternalSender,
        effects: UnboundedSender<Effect>,
        completion: ActorCompletion<Result<(), String>>,
        is_operator: bool,
    ) -> Self {
        Self {
            clock,
            sender,
            effects,
            completion,
            is_operator,
            timer: None,
            telemetry_timer: None,
            observing: false,
            echo_timer: None,
            stopped: false,
        }
    }

    fn observe(&mut self) {
        if !self.observing {
            self.observing = self.effects.send(Effect::Observe).is_ok();
        }
    }

    fn emit_telemetry(&mut self, ctx: &Ctx<'_>) {
        let _ = self.effects.send(Effect::Telemetry);
        self.telemetry_timer = Some(self.clock.send_after(
            Duration::from_secs(1),
            self.sender.clone(),
            ctx.self_addr(),
            NodeIn::Telemetry,
        ));
    }

    fn schedule_echo(&mut self, ctx: &Ctx<'_>) {
        self.echo_timer = Some(self.clock.send_after(
            Duration::from_millis(100),
            self.sender.clone(),
            ctx.self_addr(),
            NodeIn::Echo,
        ));
    }

    fn cancel_timers(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.cancel();
        }
        if let Some(timer) = self.telemetry_timer.take() {
            timer.cancel();
        }
        if let Some(timer) = self.echo_timer.take() {
            timer.cancel();
        }
    }
}

impl ActorInterface for Lifecycle {
    type Incoming = NodeIn;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx<'_>) {
        self.observe();
        self.emit_telemetry(ctx);
        if self.is_operator {
            self.schedule_echo(ctx);
        }
    }

    fn handle(&mut self, ctx: &Ctx<'_>, message: NodeIn) {
        #[cfg(test)]
        if matches!(&message, NodeIn::Barrier) {
            // The barrier remains observable after a terminal stop so the IR
            // can prove stale notifications produced no further effects.
            let _ = self.effects.send(Effect::Barrier);
            return;
        }
        if self.stopped {
            return;
        }
        match message {
            NodeIn::Changed if self.timer.is_none() => self.observe(),
            NodeIn::Changed => {}
            NodeIn::Retry => {
                self.timer.take();
                self.observe();
            }
            NodeIn::Telemetry => {
                self.telemetry_timer.take();
                self.emit_telemetry(ctx);
            }
            NodeIn::Echo => {
                self.echo_timer.take();
                let _ = self.effects.send(Effect::Echo);
                self.schedule_echo(ctx);
            }
            NodeIn::Peers(peers) => {
                self.observing = false;
                let mut absent = false;
                for (index, peer) in peers.iter().enumerate() {
                    if !peer.connected {
                        absent = true;
                        if !peer.joining {
                            let _ = self.effects.send(Effect::Join(index));
                        }
                    }
                }
                // Finite transport attempts are retried for as long as a configured
                // peer is absent. Healthy clusters own no periodic retry timer.
                if absent {
                    self.timer = Some(self.clock.send_after(
                        Duration::from_secs(1),
                        self.sender.clone(),
                        ctx.self_addr(),
                        NodeIn::Retry,
                    ));
                }
            }
            NodeIn::Stopped(result) => {
                self.stopped = true;
                self.cancel_timers();
                let _ = self.completion.complete(result);
            }
            #[cfg(test)]
            NodeIn::Barrier => {}
        }
    }

    fn on_stop(&mut self, _ctx: &Ctx<'_>) {
        self.cancel_timers();
        let _ = self
            .completion
            .complete(Err("node lifecycle stopped".to_owned()));
    }
}
