pub mod cpu;
pub mod gpu;
pub mod memory;
pub mod net;
pub mod pressure;
pub mod storage;

use std::time::Duration;

use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::sync::watch;

/// Sample on demand. `resume` receives the previous state (if any) and the
/// first actual sequence of this run: discard rate baselines, retain caches.
/// The minimum delay also applies across rapid viewer transitions, but no
/// timer is armed while idle, and a long idle period needs no warmup delay.
pub fn spawn_blocking_sampler<State, Sample>(
    tasks: TaskSpawner,
    engine: EngineHandle,
    period: Duration,
    mut demand: watch::Receiver<bool>,
    resume: impl Fn(Option<State>, u64) -> State + Send + 'static,
    sample: fn(State, u64) -> (State, Sample),
    mut observed: impl FnMut(u64, Sample) + Send + 'static,
) where
    State: Send + 'static,
    Sample: Send + 'static,
{
    tasks.spawn_labeled(swactor_engine::TaskKind::Telemetry, async move {
        let blocking_work = engine.blocking_work_sender();
        let mut seq = 0_u64;
        let mut previous = None;
        let mut next_allowed: Option<swactor_engine::EngineInstant> = None;

        loop {
            if demand.wait_for(|active| *active).await.is_err() {
                return;
            }
            let mut state = resume(previous.take(), seq);
            loop {
                if let Some(deadline) = next_allowed {
                    let remaining = deadline
                        .to_instant()
                        .saturating_duration_since(engine.now().to_instant());
                    // A false→true transition can coalesce during a query.
                    // Even then, reset rate baselines before sampling again.
                    tokio::select! {
                        biased;
                        changed = demand.changed() => {
                            if changed.is_err() { return; }
                            previous = Some(state);
                            break;
                        }
                        _ = engine.timer(remaining) => {}
                    }
                }
                let (sample_tx, sample_rx) = futures_channel::oneshot::channel();
                let work = Box::new(move || {
                    let _ = sample_tx.send(sample(state, seq));
                });
                if blocking_work.submit(work).is_err() {
                    return;
                }
                let Ok((next_state, result)) = sample_rx.await else {
                    return;
                };
                state = next_state;
                observed(seq, result);
                seq = seq.saturating_add(1);
                next_allowed = Some(engine.now() + period);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{TryRecvError, channel};
    use std::time::Duration;

    use swactor::config::RuntimeConfig;
    use swactor::runtime::RuntimeParts;
    use swactor_engine::{Engine, SteppingBackend};

    use super::spawn_blocking_sampler;

    #[test]
    fn pause_does_not_sample_or_advance_sequence_and_resume_resets_baseline() {
        let backend = SteppingBackend::new();
        let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone())
            .expect("engine");
        let period = Duration::from_secs(1);
        let (observed_tx, observed_rx) = channel();
        let (demand, watching) = tokio::sync::watch::channel(false);

        spawn_blocking_sampler(
            engine.task_spawner(),
            engine.handle(),
            period,
            watching,
            |_, epoch| epoch,
            |epoch, _| (epoch, epoch),
            move |seq, epoch| observed_tx.send((seq, epoch)).unwrap(),
        );

        let finish = || {
            backend.join_blocking().unwrap();
            backend.step();
        };
        let advance = || {
            backend.advance_time(period);
            backend.step();
            finish();
        };
        backend.step();
        advance();
        assert_eq!(observed_rx.try_recv(), Err(TryRecvError::Empty));

        demand.send_replace(true);
        backend.step();
        finish();
        assert_eq!(observed_rx.try_recv(), Ok((0, 0)));
        backend.advance_time(period);
        backend.step(); // submit the next query
        demand.send_replace(false);
        finish(); // the in-flight observation still completes
        assert_eq!(observed_rx.try_recv(), Ok((1, 0)));
        advance();
        advance();
        assert_eq!(observed_rx.try_recv(), Err(TryRecvError::Empty));

        demand.send_replace(true);
        backend.step();
        demand.send_replace(false);
        demand.send_replace(true);
        finish();
        assert_eq!(observed_rx.try_recv(), Ok((2, 2)));
        advance();
        assert_eq!(observed_rx.try_recv(), Ok((3, 3)));
    }
}
