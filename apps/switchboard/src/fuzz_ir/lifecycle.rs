//! `lifecycle`: the real lifecycle actor under the real engine and timers.
//! A test-only mailbox barrier makes effect collection deterministic; it is
//! absent from production builds and cannot alter lifecycle state.

use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use swactor_engine::{ActorCompletion, EngineHandle};
use tokio::sync::mpsc;

use crate::lifecycle::{Effect, Lifecycle, NodeIn, PeerObservation};

use super::Failure;
use super::support::Random;

pub const MAX_OPS: usize = 24;
const TIMER_UNIT: u64 = 10;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Start,
    Peers(Vec<Peer>),
    Changed,
    Retry,
    Telemetry,
    AwaitTimer,
    StopOk,
    StopError(String),
    StopOwner,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Peer {
    pub connected: bool,
    pub joining: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub enum EffectObs {
    Observe,
    Join(usize),
    Telemetry,
    Echo,
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub effects: Vec<EffectObs>,
    pub completion: Option<String>,
    pub timers_after_start: u64,
    pub timers_after_terminal: u64,
    pub after_terminal_effects: usize,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("lifecycle case needs 1..={MAX_OPS} operations"));
        }
        if !matches!(self.ops.first(), Some(Op::Start)) {
            return Err("lifecycle case must start the owner first".into());
        }
        if self.ops.iter().skip(1).any(|op| matches!(op, Op::Start)) {
            return Err("lifecycle owner starts exactly once".into());
        }
        let mut terminal = false;
        let mut stop_owner = false;
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Peers(peers) => {
                    if peers.len() > 4 {
                        return Err("at most four peers".into());
                    }
                }
                Op::AwaitTimer if terminal => {
                    return Err("a timer cannot be awaited after terminal completion".into());
                }
                Op::StopError(text) if text.len() > 64 => {
                    return Err("stop error text exceeds 64 bytes".into());
                }
                Op::StopOk | Op::StopError(_) => terminal = true,
                Op::StopOwner => {
                    if index + 1 != self.ops.len() {
                        return Err("owner stop must be the last operation".into());
                    }
                    terminal = true;
                    stop_owner = true;
                }
                _ => {
                    if stop_owner {
                        return Err("no operation may follow owner stop".into());
                    }
                }
            }
        }
        Ok(())
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        let observation = self.observe()?;
        check(self, &observation)?;
        Ok(observation)
    }

    pub fn observe(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        let (engine, tasks, runtime) = super::support::test_engine(2)
            .map_err(|error| Failure::new("switchboard.lifecycle", error))?;
        let clock = engine.handle();
        let (effects, receiver) = mpsc::unbounded_channel();
        let completion = ActorCompletion::new();
        let owner = runtime
            .spawn(Lifecycle::new(
                clock.clone(),
                runtime.create_sender(),
                effects,
                completion.clone(),
                true,
            ))
            .map_err(|error| {
                Failure::new(
                    "switchboard.lifecycle",
                    format!("spawn lifecycle: {error:?}"),
                )
            })?;
        let slot: Arc<Mutex<Option<Result<Observation, Failure>>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&slot);
        let run_runtime = runtime.clone();
        let run_completion = completion.clone();
        let run_clock = clock.clone();
        let owned = self.clone();
        crate::test_support::run(tasks, async move {
            let result = run(
                &owned,
                &run_runtime,
                owner,
                receiver,
                &run_completion,
                &run_clock,
            )
            .await;
            *sink.lock().unwrap() = Some(result);
        });
        let result = slot
            .lock()
            .unwrap()
            .take()
            .expect("lifecycle observation slot");
        drop(engine);
        result
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.ops.len() > 2 {
            for index in 1..self.ops.len() {
                let mut ops = self.ops.clone();
                ops.remove(index);
                reduced.push(Self { ops });
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Peers(peers) if !peers.is_empty() => {
                    for removed in 0..peers.len() {
                        let mut peers = peers.clone();
                        peers.remove(removed);
                        let mut ops = self.ops.clone();
                        ops[index] = Op::Peers(peers);
                        reduced.push(Self { ops });
                    }
                }
                Op::StopError(text) if !text.is_empty() => {
                    let mut ops = self.ops.clone();
                    ops[index] = Op::StopOk;
                    reduced.push(Self { ops });
                }
                _ => {}
            }
        }
        reduced
    }
}

async fn run(
    case: &Case,
    runtime: &swactor::runtime::Runtime,
    owner: swactor::actor::ActorAddress,
    mut effects: mpsc::UnboundedReceiver<Effect>,
    completion: &ActorCompletion<Result<(), String>>,
    clock: &EngineHandle,
) -> Result<Observation, Failure> {
    let mut observed = Vec::new();
    let mut completion_obs = None;
    let mut timers_after_start = 0;
    let mut terminal = false;
    for op in &case.ops {
        match op {
            Op::Start => {
                sync(runtime, owner, &mut effects, &mut observed).await?;
                timers_after_start = clock.ownership_snapshot().actor_timers;
            }
            Op::Peers(peers) => {
                let peers = peers
                    .iter()
                    .map(|peer| PeerObservation {
                        connected: peer.connected,
                        joining: peer.joining,
                    })
                    .collect();
                runtime
                    .send_to(owner, NodeIn::Peers(peers))
                    .map_err(|error| {
                        Failure::new("switchboard.lifecycle", format!("deliver peers: {error:?}"))
                    })?;
                sync(runtime, owner, &mut effects, &mut observed).await?;
            }
            Op::Changed => {
                runtime.send_to(owner, NodeIn::Changed).map_err(|error| {
                    Failure::new(
                        "switchboard.lifecycle",
                        format!("deliver changed: {error:?}"),
                    )
                })?;
                sync(runtime, owner, &mut effects, &mut observed).await?;
            }
            Op::Retry => {
                runtime.send_to(owner, NodeIn::Retry).map_err(|error| {
                    Failure::new("switchboard.lifecycle", format!("deliver retry: {error:?}"))
                })?;
                sync(runtime, owner, &mut effects, &mut observed).await?;
            }
            Op::Telemetry => {
                runtime.send_to(owner, NodeIn::Telemetry).map_err(|error| {
                    Failure::new(
                        "switchboard.lifecycle",
                        format!("deliver telemetry: {error:?}"),
                    )
                })?;
                sync(runtime, owner, &mut effects, &mut observed).await?;
            }
            Op::AwaitTimer => {
                let effect = effects.recv().await.ok_or_else(|| {
                    Failure::new(
                        "switchboard.lifecycle",
                        "effect channel closed while awaiting a timer",
                    )
                })?;
                observed.push(effect_obs(effect));
            }
            Op::StopOk | Op::StopError(_) => {
                let result = match op {
                    Op::StopOk => Ok(()),
                    Op::StopError(text) => Err(text.clone()),
                    _ => unreachable!(),
                };
                runtime
                    .send_to(owner, NodeIn::Stopped(result))
                    .map_err(|error| {
                        Failure::new("switchboard.lifecycle", format!("deliver stop: {error:?}"))
                    })?;
                sync(runtime, owner, &mut effects, &mut observed).await?;
                completion_obs = Some(match completion.wait() {
                    Ok(()) => "ok".to_owned(),
                    Err(error) => format!("err:{error}"),
                });
                terminal = true;
            }
            Op::StopOwner => {
                runtime.stop_actor(owner).map_err(|error| {
                    Failure::new("switchboard.lifecycle", format!("stop owner: {error:?}"))
                })?;
                completion_obs = Some(match completion.wait() {
                    Ok(()) => "ok".to_owned(),
                    Err(error) => format!("err:{error}"),
                });
                terminal = true;
            }
        }
    }
    let mut after_terminal_effects = 0;
    if terminal {
        // Cancelled timers release their engine ownership. The test-only
        // barrier proves the mailbox is empty; then cooperative yields let the
        // cancelled timer tasks observe cancellation without wall-clock waits.
        for _ in 0..1024 {
            if clock.ownership_snapshot().actor_timers == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        while effects.try_recv().is_ok() {
            after_terminal_effects += 1;
        }
    }
    Ok(Observation {
        effects: observed,
        completion: completion_obs,
        timers_after_start,
        timers_after_terminal: clock.ownership_snapshot().actor_timers,
        after_terminal_effects,
    })
}

async fn sync(
    runtime: &swactor::runtime::Runtime,
    owner: swactor::actor::ActorAddress,
    effects: &mut mpsc::UnboundedReceiver<Effect>,
    observed: &mut Vec<EffectObs>,
) -> Result<(), Failure> {
    runtime.send_to(owner, NodeIn::Barrier).map_err(|error| {
        Failure::new(
            "switchboard.lifecycle",
            format!("deliver barrier: {error:?}"),
        )
    })?;
    loop {
        match effects.recv().await {
            Some(Effect::Barrier) => return Ok(()),
            Some(effect) => observed.push(effect_obs(effect)),
            None => {
                return Err(Failure::new(
                    "switchboard.lifecycle",
                    "effect channel closed before the mailbox barrier",
                ));
            }
        }
    }
}

fn effect_obs(effect: Effect) -> EffectObs {
    match effect {
        Effect::Observe => EffectObs::Observe,
        Effect::Join(index) => EffectObs::Join(index),
        Effect::Telemetry => EffectObs::Telemetry,
        Effect::Echo => EffectObs::Echo,
        #[cfg(test)]
        Effect::Barrier => unreachable!("barrier is consumed by sync"),
    }
}

fn next_expected(
    observation: &Observation,
    cursor: &mut usize,
    effect: EffectObs,
) -> Result<(), Failure> {
    match observation.effects.get(*cursor) {
        Some(actual) if *actual == effect => {
            *cursor += 1;
            Ok(())
        }
        Some(actual) => Err(Failure::new(
            "switchboard.lifecycle",
            format!("observed effect {actual:?} where the contract requires {effect:?}"),
        )),
        None => Err(Failure::new(
            "switchboard.lifecycle",
            format!("missing required effect {effect:?}"),
        )),
    }
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    let mut cursor = 0usize;
    let mut observing = false;
    let mut telemetry: Vec<u64> = Vec::new();
    let mut retry: Vec<u64> = Vec::new();
    let mut echo_pending = false;
    let mut now = 0u64;
    let mut stopped = false;
    let mut completion = None;
    for (index, op) in case.ops.iter().enumerate() {
        let fail = |detail: String| {
            Failure::new("switchboard.lifecycle", format!("step {index}: {detail}"))
        };
        if !stopped {
            now = now.saturating_add(1);
        }
        match op {
            Op::Start => {
                now = 0;
                observing = true;
                next_expected(observation, &mut cursor, EffectObs::Observe)?;
                next_expected(observation, &mut cursor, EffectObs::Telemetry)?;
                telemetry.push(TIMER_UNIT);
                echo_pending = true;
            }
            Op::Peers(peers) => {
                if stopped {
                    continue;
                }
                observing = false;
                let mut absent = false;
                for (peer_index, peer) in peers.iter().enumerate() {
                    if !peer.connected {
                        absent = true;
                        if !peer.joining {
                            next_expected(observation, &mut cursor, EffectObs::Join(peer_index))?;
                        }
                    }
                }
                if absent {
                    retry.push(now + TIMER_UNIT);
                }
            }
            Op::Changed => {
                if stopped {
                    continue;
                }
                if retry.is_empty() && !observing {
                    observing = true;
                    next_expected(observation, &mut cursor, EffectObs::Observe)?;
                }
            }
            Op::Retry => {
                if stopped {
                    continue;
                }
                if !observing {
                    observing = true;
                    next_expected(observation, &mut cursor, EffectObs::Observe)?;
                }
            }
            Op::Telemetry => {
                if stopped {
                    continue;
                }
                next_expected(observation, &mut cursor, EffectObs::Telemetry)?;
                telemetry.push(now + TIMER_UNIT);
            }
            Op::AwaitTimer => {
                if stopped {
                    return Err(fail("timer awaited after terminal completion".into()));
                }
                // Timers scheduled microseconds apart can be delivered in
                // either order. Accept either contract-permitted next effect
                // and advance that timer's model state.
                match observation.effects.get(cursor).copied() {
                    Some(EffectObs::Echo) if echo_pending => {
                        cursor += 1;
                    }
                    Some(EffectObs::Telemetry) if !telemetry.is_empty() => {
                        let at = *telemetry.iter().min().expect("telemetry timer");
                        telemetry.retain(|deadline| *deadline != at);
                        now = at;
                        cursor += 1;
                        telemetry.push(now + TIMER_UNIT);
                    }
                    Some(EffectObs::Observe) if !retry.is_empty() && !observing => {
                        let at = *retry.iter().min().expect("retry timer");
                        retry.retain(|deadline| *deadline != at);
                        now = at;
                        observing = true;
                        cursor += 1;
                    }
                    Some(other) => {
                        return Err(fail(format!(
                            "timer effect {other:?} does not match a pending timer"
                        )));
                    }
                    None => return Err(fail("no lifecycle timer was pending".into())),
                }
            }
            Op::StopOk | Op::StopError(_) => {
                if stopped {
                    continue;
                }
                stopped = true;
                echo_pending = false;
                completion = Some(match op {
                    Op::StopOk => "ok".to_owned(),
                    Op::StopError(text) => format!("err:{text}"),
                    _ => unreachable!(),
                });
                // Only the most recently stored timer handle is cancelled.
                let _ = telemetry.pop();
                let _ = retry.pop();
            }
            Op::StopOwner => {
                if stopped {
                    continue;
                }
                stopped = true;
                echo_pending = false;
                completion = Some("err:node lifecycle stopped".to_owned());
                let _ = telemetry.pop();
                let _ = retry.pop();
            }
        }
    }
    if cursor != observation.effects.len() {
        return Err(Failure::new(
            "switchboard.lifecycle",
            format!("unexpected trailing effects in {:?}", observation.effects),
        ));
    }
    if completion != observation.completion {
        return Err(Failure::new(
            "switchboard.lifecycle",
            "terminal completion differs from the model",
        ));
    }
    let remaining = (telemetry.len() + retry.len()) as u64 + u64::from(echo_pending);
    if stopped {
        if remaining == 0 && observation.timers_after_terminal != 0 {
            return Err(Failure::new(
                "switchboard.lifecycle",
                "terminal stop left a cancelled timer owned",
            ));
        }
        if remaining > 0 && observation.timers_after_terminal > remaining {
            return Err(Failure::new(
                "switchboard.lifecycle",
                "terminal stop left more timers than were scheduled",
            ));
        }
        if observation.after_terminal_effects != 0 {
            return Err(Failure::new(
                "switchboard.lifecycle",
                "a stopped lifecycle emitted another effect",
            ));
        }
    }
    Ok(())
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![
                Op::Start,
                Op::AwaitTimer,
                Op::StopOk,
                Op::Retry,
                Op::Changed,
                Op::Telemetry,
            ],
        },
        Case {
            ops: vec![
                Op::Start,
                Op::Peers(vec![
                    Peer {
                        connected: false,
                        joining: false,
                    },
                    Peer {
                        connected: true,
                        joining: false,
                    },
                ]),
                Op::AwaitTimer,
                Op::AwaitTimer,
                Op::StopOk,
            ],
        },
        Case {
            ops: vec![
                Op::Start,
                Op::Peers(vec![
                    Peer {
                        connected: false,
                        joining: true,
                    },
                    Peer {
                        connected: false,
                        joining: false,
                    },
                ]),
                Op::Changed,
                Op::StopError("transport closed".to_owned()),
                Op::Retry,
                Op::Telemetry,
            ],
        },
        Case {
            ops: vec![Op::Start, Op::StopOwner],
        },
        Case {
            ops: vec![
                Op::Start,
                Op::Peers(vec![Peer {
                    connected: true,
                    joining: false,
                }]),
                Op::Changed,
                Op::StopOk,
                Op::Changed,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed | 1);
    (0..count)
        .map(|_| {
            let mut ops = vec![Op::Start];
            let mut peers_since_wait = false;
            for _ in 0..1 + random.below(8) {
                let (op, terminal) = match random.below(7) {
                    0 if !peers_since_wait => {
                        peers_since_wait = true;
                        (
                            Op::Peers(
                                (0..1 + random.below(3))
                                    .map(|_| Peer {
                                        connected: random.below(3) == 0,
                                        joining: random.below(4) == 0,
                                    })
                                    .collect(),
                            ),
                            false,
                        )
                    }
                    1 => (Op::Changed, false),
                    2 => (Op::Retry, false),
                    3 if !peers_since_wait => (Op::Telemetry, false),
                    4 if peers_since_wait => {
                        peers_since_wait = false;
                        (Op::AwaitTimer, false)
                    }
                    5 => (Op::StopOk, true),
                    _ => (Op::StopError("stopped".to_owned()), true),
                };
                ops.push(op);
                if terminal {
                    break;
                }
            }
            if !ops
                .iter()
                .any(|op| matches!(op, Op::StopOk | Op::StopError(_) | Op::StopOwner))
            {
                ops.push(Op::StopOk);
            }
            Case { ops }
        })
        .collect()
}
