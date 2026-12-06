use std::time::Duration;

use futures_util::FutureExt;
use swactor::runtime::RuntimeParts;
use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};
use tokio::sync::mpsc;

use super::*;

const LEASE: LeaseId = LeaseId(1);
const OTHER: LeaseId = LeaseId(2);

fn key(seed: u8) -> PublicKey {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

#[test]
fn session_admission_rejects_wrong_peer_and_target() {
    let operator = key(1);
    let member = key(2);
    let foreign = key(3);
    assert!(Admission::authorize(LEASE, foreign, operator, member, member).is_none());
    assert!(Admission::authorize(LEASE, operator, operator, foreign, member).is_none());
}

fn parse_event(text: &str) -> Event {
    if text == "begin" {
        return Event::Begin;
    }
    let (lease, text) = text
        .strip_prefix("other:")
        .map_or((LEASE, text), |text| (OTHER, text));
    let observation = match text {
        "started" => Observation::Started,
        "failed" => Observation::LaunchFailed,
        "cancel" => Observation::Cancel,
        "drained" => Observation::OutputDrained,
        "empty" => Observation::SealedEmpty,
        _ => Observation::Exited(text.strip_prefix("exit:").unwrap().parse().unwrap()),
    };
    Event::Report(Report { lease, observation })
}

fn effect_name(effect: Effect) -> String {
    match effect {
        Effect::Launch => "launch".into(),
        Effect::Ready => "ready".into(),
        Effect::SealAndStop => "seal".into(),
        Effect::Complete(Outcome::Cancelled) => "cancelled".into(),
        Effect::Complete(Outcome::LaunchFailed) => "failed".into(),
        Effect::Complete(Outcome::Exited(status)) => format!("exit:{status}"),
    }
}

#[test]
fn session_transition_histories_match_lean_cases() {
    for line in include_str!("../../verification/session-cases.txt").lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut steps = line.split_whitespace();
        let name = steps.next().unwrap();
        let mut state = State::default();
        for step in steps {
            let (input, expected) = step.split_once('=').unwrap();
            let (next, actions) = transition(state, LEASE, parse_event(input));
            let actual = actions.effects().map(effect_name).collect::<Vec<_>>();
            assert_eq!(actual.join(","), expected, "{name}: {input}");
            state = next;
        }
    }
}

#[test]
fn session_actors_isolate_cancel_during_startup() {
    let parts = RuntimeParts::new(Default::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(parts, TokioBackend::new(TokioConfig::default()).unwrap()).unwrap();
    let (effects, mut receive) = mpsc::unbounded_channel();
    let operator = key(1);
    let member = key(2);
    let admit = |lease| Admission::authorize(lease, operator, operator, member, member).unwrap();
    let first = runtime
        .spawn(SessionActor::new(admit(LEASE), effects.clone()))
        .unwrap();
    let second = runtime
        .spawn(SessionActor::new(admit(OTHER), effects))
        .unwrap();
    let completion = ActorCompletion::new();
    let finish = completion.clone();
    engine.task_spawner().spawn(async move {
        let scenario = async move {
            let report = |actor, lease, observation| {
                runtime
                    .send_to(actor, Report { lease, observation })
                    .unwrap();
            };
            let a = receive.recv().await.unwrap();
            let b = receive.recv().await.unwrap();
            assert_eq!((a.effect, b.effect), (Effect::Launch, Effect::Launch));
            assert_ne!(a.lease, b.lease);

            report(first, LEASE, Observation::Cancel);
            assert_eq!(
                receive.recv().await,
                Some(SessionEffect {
                    lease: LEASE,
                    effect: Effect::SealAndStop
                }),
            );
            report(first, LEASE, Observation::Started);
            report(first, OTHER, Observation::SealedEmpty);
            report(second, OTHER, Observation::Started);
            assert_eq!(
                receive.recv().await,
                Some(SessionEffect {
                    lease: OTHER,
                    effect: Effect::Ready
                }),
            );
            report(first, LEASE, Observation::SealedEmpty);
            assert_eq!(
                receive.recv().await,
                Some(SessionEffect {
                    lease: LEASE,
                    effect: Effect::Complete(Outcome::Cancelled)
                }),
            );

            report(second, OTHER, Observation::Exited(23));
            assert_eq!(
                receive.recv().await,
                Some(SessionEffect {
                    lease: OTHER,
                    effect: Effect::SealAndStop
                }),
            );
            report(second, OTHER, Observation::OutputDrained);
            report(second, OTHER, Observation::SealedEmpty);
            assert_eq!(
                receive.recv().await,
                Some(SessionEffect {
                    lease: OTHER,
                    effect: Effect::Complete(Outcome::Exited(23))
                }),
            );
            assert_eq!(receive.recv().await, None);
        };
        let result = std::panic::AssertUnwindSafe(scenario).catch_unwind().await;
        let _ = finish.complete(result);
    });
    if let Err(panic) = completion
        .wait_deadline(Duration::from_secs(5))
        .expect("session actor scenario stalled")
    {
        std::panic::resume_unwind(panic);
    }
}
