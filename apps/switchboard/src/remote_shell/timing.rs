#[cfg(not(test))]
use std::io::Write;
#[cfg(not(test))]
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde::Serialize;

// Inclusive upper bounds; the last bucket has no upper bound.
const BOUNDS_US: [u64; 5] = [100, 1_000, 10_000, 100_000, 1_000_000];

#[cfg(not(test))]
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    Operator,
    Member,
}

#[cfg(not(test))]
#[derive(Serialize)]
pub(crate) struct Timings {
    role: Role,
    session_id: Option<u64>,
    bounds_us: &'static [u64],
    pub dial_us: Option<u64>,
    pub ready_us: Option<u64>,
    pub launch_submit_us: Option<u64>,
    pub launch_confirm_us: Option<u64>,
    pub path_at_dial: Option<&'static str>,
    pub path_at_ready: Option<&'static str>,
    pub path_at_end: Option<&'static str>,
    #[serde(flatten)]
    pub(super) output: Stages<Histogram>,
}

#[cfg(not(test))]
impl Timings {
    pub(super) fn enabled(role: Role, session_id: Option<u64>) -> Option<Self> {
        static ENABLED: LazyLock<bool> = LazyLock::new(|| {
            std::env::var_os("SWITCHBOARD_SHELL_TIMINGS").is_some_and(|value| value == "1")
        });
        (*ENABLED).then(|| Self {
            role,
            session_id,
            bounds_us: &BOUNDS_US,
            dial_us: None,
            ready_us: None,
            launch_submit_us: None,
            launch_confirm_us: None,
            path_at_dial: None,
            path_at_ready: None,
            path_at_end: None,
            output: Stages::default(),
        })
    }
}

#[cfg(not(test))]
impl Drop for Timings {
    fn drop(&mut self) {
        if let Ok(record) = serde_json::to_string(self) {
            let _ = writeln!(
                std::io::stderr().lock(),
                "switchboard_shell_timing {record}"
            );
        }
    }
}

#[cfg(not(test))]
pub(super) fn selected_path(connection: &iroh::endpoint::Connection) -> &'static str {
    let paths = connection.paths();
    for path in &paths {
        if path.is_selected() {
            return match path.remote_addr() {
                iroh::TransportAddr::Ip(_) => "direct",
                iroh::TransportAddr::Relay(_) => "relay",
                _ => "unknown",
            };
        }
    }
    "unknown"
}

#[cfg(not(test))]
pub(super) struct StartupSpan<'a> {
    slot: &'a mut Option<u64>,
    started: Instant,
}

#[cfg(not(test))]
impl<'a> StartupSpan<'a> {
    pub(super) fn start(slot: Option<&'a mut Option<u64>>) -> Option<Self> {
        slot.map(|slot| Self {
            slot,
            started: Instant::now(),
        })
    }
}

#[cfg(not(test))]
impl Drop for StartupSpan<'_> {
    fn drop(&mut self) {
        *self.slot = Some(micros(self.started.elapsed()));
    }
}

// Dispatch once per pump. The disabled instantiation has zero-sized stages
// and spans and does not read the clock or branch on instrumentation per frame.
#[derive(Default, Serialize)]
pub(super) struct Stages<M> {
    pub read: M,
    pub write: M,
    pub watchdog_write: M,
}

pub(super) trait Stage: Send {
    fn start(&mut self) -> impl Span;
}

pub(super) trait Span: Send {
    fn pause(&mut self) {}
    fn resume(&mut self) {}
    fn finish(self)
    where
        Self: Sized,
    {
    }
}

impl Stage for () {
    fn start(&mut self) -> impl Span {}
}

impl Span for () {}

pub(super) async fn measure<F: Future>(stage: &mut impl Stage, future: F) -> F::Output {
    let span = stage.start();
    let result = future.await;
    span.finish();
    result
}

#[derive(Default, Serialize)]
pub(super) struct Histogram {
    count: u64,
    interrupted: u64,
    max_us: u64,
    buckets: [u64; BOUNDS_US.len() + 1],
}

impl Stage for Histogram {
    fn start(&mut self) -> impl Span {
        ActiveSpan {
            stage: self,
            started: Some(Instant::now()),
            elapsed: Duration::ZERO,
            finished: false,
        }
    }
}

struct ActiveSpan<'a> {
    stage: &'a mut Histogram,
    started: Option<Instant>,
    elapsed: Duration,
    finished: bool,
}

impl Span for ActiveSpan<'_> {
    fn pause(&mut self) {
        if let Some(started) = self.started.take() {
            self.elapsed += started.elapsed();
        }
    }

    fn resume(&mut self) {
        self.started = Some(Instant::now());
    }

    fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for ActiveSpan<'_> {
    fn drop(&mut self) {
        self.pause();
        let us = micros(self.elapsed);
        let bucket = BOUNDS_US.partition_point(|&bound| bound < us);
        self.stage.count += 1;
        self.stage.interrupted += u64::from(!self.finished);
        self.stage.max_us = self.stage.max_us.max(us);
        self.stage.buckets[bucket] += 1;
    }
}

fn micros(elapsed: Duration) -> u64 {
    elapsed.as_micros().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::task::{Context, Poll, Waker};

    use super::*;

    #[test]
    fn counts_cancelled_awaits_as_interrupted_stalls() {
        let mut stage = Histogram::default();
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut future = std::pin::pin!(measure(&mut stage, pending::<()>()));
            assert_eq!(future.as_mut().poll(&mut cx), Poll::Pending);
        }
        {
            let mut future = std::pin::pin!(measure(&mut stage, ready(())));
            assert_eq!(future.as_mut().poll(&mut cx), Poll::Ready(()));
        }
        assert_eq!(stage.count, 2);
        assert_eq!(stage.interrupted, 1);
        assert_eq!(stage.buckets.iter().sum::<u64>(), 2);
    }
}
