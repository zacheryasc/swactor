//! Session control plane. Only an authenticated admission owner may create an actor;
//! native observations come from the lease backend, never from wire frames.

use iroh::PublicKey;
use swactor::actor::{ActorInterface, Ctx};
use tokio::sync::mpsc::UnboundedSender;

/// A logical lease identity, not a PID or a wire correlation ID. The owner must
/// allocate it before spawning the actor and never reuse it within an epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseId(pub u64);

/// Single-use permission to start the actor. `authenticated_peer` must come
/// from the transport, not the contents of a request.
pub struct Admission(LeaseId);

impl Admission {
    pub fn authorize(
        lease: LeaseId,
        authenticated_peer: PublicKey,
        requested_member: PublicKey,
        local_member: PublicKey,
    ) -> Option<Self> {
        // The caller has already checked this authenticated peer's capability.
        // Admission itself binds the lease to the intended local member.
        let _ = authenticated_peer;
        (requested_member == local_member).then_some(Self(lease))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Observation {
    /// Native confinement and successful exec have been confirmed.
    Started,
    /// Authoritative exit status; also establishes that startup succeeded.
    Exited(i32),
    LaunchFailed,
    Cancel,
    /// The output pump forwarded all bytes to the ordered sink, before exit status.
    OutputDrained,
    /// Launch is fenced and the entire owned boundary is empty.
    SealedEmpty,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Report {
    pub lease: LeaseId,
    pub observation: Observation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Exited(i32),
    Cancelled,
    LaunchFailed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Effect {
    Launch,
    Ready,
    SealAndStop,
    Complete(Outcome),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionEffect {
    pub lease: LeaseId,
    pub effect: Effect,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Phase {
    #[default]
    Pending,
    Starting,
    Running,
    Closing(Outcome),
    Finished,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct State {
    phase: Phase,
    drained: bool,
    sealed: bool,
}

#[derive(Clone, Copy)]
enum Event {
    Begin,
    Report(Report),
}

#[derive(Default)]
struct Actions {
    ready: bool,
    command: Option<Effect>,
    complete: Option<Outcome>,
}

impl Actions {
    fn effects(self) -> impl Iterator<Item = Effect> {
        [
            self.ready.then_some(Effect::Ready),
            self.command,
            self.complete.map(Effect::Complete),
        ]
        .into_iter()
        .flatten()
    }
}

fn transition(mut state: State, lease: LeaseId, event: Event) -> (State, Actions) {
    use Observation as Obs;
    let mut actions = Actions::default();
    let observation = match event {
        Event::Begin if state.phase == Phase::Pending => {
            state.phase = Phase::Starting;
            actions.command = Some(Effect::Launch);
            return (state, actions);
        }
        Event::Report(report) if report.lease == lease => report.observation,
        _ => return (state, actions),
    };
    match (state.phase, observation) {
        (Phase::Starting, Obs::Started) => {
            state.phase = Phase::Running;
            actions.ready = true;
        }
        (phase @ (Phase::Starting | Phase::Running), Obs::Exited(code)) => {
            actions.ready = phase == Phase::Starting;
            actions.command = Some(Effect::SealAndStop);
            state.phase = Phase::Closing(Outcome::Exited(code));
        }
        (Phase::Starting, Obs::LaunchFailed) => {
            actions.command = Some(Effect::SealAndStop);
            state.phase = Phase::Closing(Outcome::LaunchFailed);
        }
        (Phase::Starting | Phase::Running, Obs::Cancel) => {
            actions.command = Some(Effect::SealAndStop);
            state.phase = Phase::Closing(Outcome::Cancelled);
        }
        (Phase::Closing(Outcome::Exited(_)), Obs::Cancel) => {
            state.phase = Phase::Closing(Outcome::Cancelled);
        }
        (Phase::Starting | Phase::Running | Phase::Closing(_), Obs::OutputDrained) => {
            state.drained = true;
        }
        (Phase::Closing(_), Obs::SealedEmpty) => state.sealed = true,
        _ => return (state, actions),
    }
    if let Phase::Closing(outcome) = state.phase
        && state.sealed
        && (!matches!(outcome, Outcome::Exited(_)) || state.drained)
    {
        state.phase = Phase::Finished;
        actions.complete = Some(outcome);
    }
    (state, actions)
}

/// Controls one authenticated remote session. An effect consumer must own the
/// lease independently of the actor and fence launch against shutdown. Dropping
/// the actor or effect channel is not proof that OS resources were released.
pub struct SessionActor {
    lease: LeaseId,
    state: State,
    effects: UnboundedSender<SessionEffect>,
}

impl SessionActor {
    pub fn new(admission: Admission, effects: UnboundedSender<SessionEffect>) -> Self {
        Self {
            lease: admission.0,
            state: State::default(),
            effects,
        }
    }

    fn apply(&mut self, ctx: &Ctx<'_>, event: Event) {
        let (state, actions) = transition(self.state, self.lease, event);
        self.state = state;
        // A session emits at most one launch, ready, seal, and completion.
        for effect in actions.effects() {
            if self
                .effects
                .send(SessionEffect {
                    lease: self.lease,
                    effect,
                })
                .is_err()
            {
                ctx.stop_self();
                return;
            }
        }
        if self.state.phase == Phase::Finished {
            ctx.stop_self();
        }
    }
}

impl ActorInterface for SessionActor {
    type Incoming = Report;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx<'_>) {
        self.apply(ctx, Event::Begin);
    }

    fn handle(&mut self, ctx: &Ctx<'_>, report: Report) {
        self.apply(ctx, Event::Report(report));
    }
}

#[cfg(test)]
mod tests;
