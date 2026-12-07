//! All lifecycle decisions, including continuations after a SQLite operation,
//! run in this mailbox. Only one decision observes the ledger at a time.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};

use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::ExternalSender;
use swactor_engine::EngineHandle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::owner::Owner;
use super::{
    Budget, InstanceId, Phase, Request, Response, ServiceError, StatusRequest, refresh, work,
};

pub(super) enum Event {
    Start,
    Recover,
    Fenced(work::FenceResult),
    Completed(work::Completion),
    Refreshed(refresh::Completion),
    Status(Budget, StatusRequest),
    Terminate(Budget, InstanceId, Response<Phase>),
    Request(Budget, Request),
}

pub(super) fn reserve(lane: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, ServiceError> {
    lane.clone()
        .try_acquire_owned()
        .map_err(|_| ServiceError::Busy)
}

#[derive(Clone)]
pub(super) struct Route {
    pub sender: ExternalSender,
    pub address: ActorAddress,
}

impl Route {
    pub fn send(
        &self,
        event: Event,
        slot: impl Into<Option<OwnedSemaphorePermit>>,
    ) -> Result<(), ServiceError> {
        self.sender
            .send_to(
                self.address,
                Message::Input(Arc::new(Mutex::new(Some((event, slot.into()))))),
            )
            .map_err(|_| ServiceError::Unavailable)
    }

    pub fn stop(&self) {
        let _ = self.sender.send_to(self.address, Message::Stop);
    }
}

impl Wake for Route {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.sender.send_to(self.address, Message::ResumeLedger);
    }
}

type Admitted = (Event, Option<OwnedSemaphorePermit>);

#[derive(Clone)]
pub(super) enum Message {
    // Actor messages may be cloned, but the native receipt or reply is linear.
    Input(Arc<Mutex<Option<Admitted>>>),
    ResumeLedger,
    Next,
    Stop,
}

type Decision = Pin<Box<dyn Future<Output = (Box<Owner>, bool)> + Send>>;

enum State {
    Starting(Box<dyn FnOnce(Route) -> Owner + Send>),
    Idle(Box<Owner>),
    Deciding(Decision),
}

pub(super) struct Controller {
    engine: EngineHandle,
    sender: ExternalSender,
    waker: Option<Waker>,
    state: Option<State>,
    // Only admitted messages can wait here, retaining their original lane slot.
    // Protect termination and status from a full backlog of unrelated writes.
    pending: [VecDeque<Admitted>; 4],
    next_lane: usize,
    scheduled: bool,
    stopping: bool,
}

impl Controller {
    pub fn new(
        engine: EngineHandle,
        sender: ExternalSender,
        start: impl FnOnce(Route) -> Owner + Send + 'static,
    ) -> Self {
        Self {
            engine,
            sender,
            waker: None,
            state: Some(State::Starting(Box::new(start))),
            pending: Default::default(),
            next_lane: 0,
            scheduled: false,
            stopping: false,
        }
    }

    fn decide(&mut self, ctx: &Ctx<'_>, mut owner: Box<Owner>, (event, slot): Admitted) {
        let engine = self.engine.clone();
        self.state = Some(State::Deciding(Box::pin(async move {
            owner.handle(&engine, event, slot).await;
            let more = owner.maintain().await;
            (owner, more)
        })));
        self.resume(ctx);
    }

    fn resume(&mut self, ctx: &Ctx<'_>) {
        let Some(State::Deciding(decision)) = &mut self.state else {
            return;
        };
        let mut cx = Context::from_waker(self.waker.as_ref().expect("started decision actor"));
        if let std::task::Poll::Ready((owner, more)) = decision.as_mut().poll(&mut cx) {
            self.state = Some(State::Idle(owner));
            if self.stopping {
                ctx.stop_self();
            } else if more || self.pending.iter().any(|lane| !lane.is_empty()) {
                // Yield between decisions. New input can also drive recovery.
                self.scheduled = true;
                let _ = ctx.send(ctx.self_addr(), Message::Next);
            }
        }
    }
}

impl ActorInterface for Controller {
    type Incoming = Message;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx<'_>) {
        let Some(State::Starting(start)) = self.state.take() else {
            unreachable!()
        };
        let route = Route {
            sender: self.sender.clone(),
            address: ctx.self_addr(),
        };
        self.waker = Some(Arc::new(route.clone()).into());
        self.decide(ctx, Box::new(start(route)), (Event::Start, None));
    }

    fn handle(&mut self, ctx: &Ctx<'_>, message: Message) {
        match message {
            Message::Stop => {
                self.stopping = true;
                for lane in &mut self.pending {
                    lane.clear();
                }
                if matches!(self.state, Some(State::Idle(_))) {
                    ctx.stop_self();
                }
            }
            Message::Input(input) if !self.stopping => {
                if let Some(item) = input.lock().expect("linear actor input").take() {
                    if !self.scheduled && matches!(self.state, Some(State::Idle(_))) {
                        self.begin(ctx, item);
                    } else {
                        let lane = match &item.0 {
                            Event::Status(..) => 1,
                            Event::Terminate(..) => 2,
                            Event::Request(..) => 3,
                            _ => 0,
                        };
                        self.pending[lane].push_back(item);
                    }
                }
            }
            Message::Input(_) => {}
            Message::ResumeLedger => self.resume(ctx),
            Message::Next if !self.stopping => {
                self.scheduled = false;
                let mut next = None;
                for _ in 0..self.pending.len() {
                    let lane = self.next_lane;
                    self.next_lane = (lane + 1) % self.pending.len();
                    next = self.pending[lane].pop_front();
                    if next.is_some() {
                        break;
                    }
                }
                self.begin(ctx, next.unwrap_or((Event::Recover, None)));
            }
            Message::Next => {}
        }
    }
}

impl Controller {
    fn begin(&mut self, ctx: &Ctx<'_>, item: Admitted) {
        let Some(State::Idle(owner)) = self.state.take() else {
            unreachable!()
        };
        self.decide(ctx, owner, item);
    }
}
