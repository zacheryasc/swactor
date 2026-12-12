//! Client-side keepalive state machine. See the SSH replacement completion
//! amendment §3.2 (`SSH_REPLACEMENT_SPEC.md` keeps the `B10` capability row).
//!
//! The native session drives this after `Ready`; any inbound frame counts as
//! liveness. The state machine is pure and clock-injected so the lane tests
//! do not sleep.

use std::time::{Duration, Instant};

/// What the session should do after a state-machine step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Nothing to do; the peer is considered alive.
    Idle,
    /// Send `Frame::Keepalive`.
    Send,
    /// The peer missed `count_max` probes; fail the session with 255.
    Failed,
}

/// Keepalive configured from `ServerAliveInterval` / `ServerAliveCountMax`.
pub struct Keepalive {
    interval: Option<Duration>,
    count_max: u32,
    misses: u32,
    waiting: bool,
    failed: bool,
    last_tx: Instant,
    last_rx: Instant,
}

impl Keepalive {
    /// A missing or zero interval disables keepalive. A zero count max is
    /// treated as `1` so the first missed probe fails the session.
    pub fn new(interval: Option<Duration>, count_max: u32, now: Instant) -> Self {
        let interval = interval.filter(|interval| !interval.is_zero());
        Self {
            interval,
            count_max: count_max.max(1),
            misses: 0,
            waiting: false,
            failed: false,
            last_tx: now,
            last_rx: now,
        }
    }

    #[cfg(test)]
    pub fn enabled(&self) -> bool {
        self.interval.is_some()
    }

    /// Any inbound frame proves the peer is alive and resets the budget.
    /// Failure is terminal: a failed session is gone, not revived by traffic.
    pub fn on_rx(&mut self, now: Instant) {
        if self.failed {
            return;
        }
        self.last_rx = now;
        self.waiting = false;
        self.misses = 0;
    }

    #[cfg(test)]
    pub fn on_ack(&mut self, now: Instant) {
        self.on_rx(now);
    }

    /// Time until the next probe is due. `None` when keepalive is disabled.
    /// A zero duration means the deadline has already passed.
    pub fn wait(&self, now: Instant) -> Option<Duration> {
        let interval = self.interval?;
        let since = if self.waiting {
            now.saturating_duration_since(self.last_tx)
        } else {
            now.saturating_duration_since(self.last_rx)
        };
        Some(interval.saturating_sub(since))
    }

    /// Advance the machine. Call after each wakeup or inbound frame batch.
    pub fn poll(&mut self, now: Instant) -> Action {
        if self.failed {
            return Action::Failed;
        }
        let Some(interval) = self.interval else {
            return Action::Idle;
        };
        if !self.waiting {
            if now.saturating_duration_since(self.last_rx) < interval {
                return Action::Idle;
            }
            self.waiting = true;
            self.misses = 0;
            self.last_tx = now;
            return Action::Send;
        }
        if now.saturating_duration_since(self.last_tx) < interval {
            return Action::Idle;
        }
        self.misses = self.misses.saturating_add(1);
        if self.misses >= self.count_max {
            self.failed = true;
            return Action::Failed;
        }
        self.last_tx = now;
        Action::Send
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(10);

    fn started(count_max: u32) -> (Keepalive, Instant) {
        let now = Instant::now();
        (Keepalive::new(Some(INTERVAL), count_max, now), now)
    }

    fn at(now: Instant, millis: u64) -> Instant {
        now + Duration::from_millis(millis)
    }

    #[test]
    fn missing_or_zero_interval_disables_keepalive() {
        let now = Instant::now();
        for interval in [None, Some(Duration::ZERO)] {
            let mut keepalive = Keepalive::new(interval, 3, now);
            assert!(!keepalive.enabled());
            assert_eq!(
                keepalive.poll(now + Duration::from_secs(3600)),
                Action::Idle
            );
            // Traffic while disabled is still harmless.
            keepalive.on_rx(now);
            keepalive.on_ack(now);
            assert_eq!(
                keepalive.poll(now + Duration::from_secs(7200)),
                Action::Idle
            );
        }
    }

    #[test]
    fn idle_sends_the_first_probe_after_one_interval() {
        let (mut keepalive, now) = started(3);
        assert_eq!(keepalive.poll(at(now, 9_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        // A poll immediately after sending must not send twice.
        assert_eq!(keepalive.poll(at(now, 10_001)), Action::Idle);
    }

    #[test]
    fn wait_reports_the_next_deadline() {
        let (mut keepalive, now) = started(3);
        assert_eq!(keepalive.wait(now), Some(INTERVAL));
        assert_eq!(keepalive.wait(at(now, 4_000)), Some(Duration::from_secs(6)));
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        assert_eq!(
            keepalive.wait(at(now, 14_000)),
            Some(Duration::from_secs(6))
        );
        keepalive.on_ack(at(now, 15_000));
        assert_eq!(
            keepalive.wait(at(now, 16_000)),
            Some(Duration::from_secs(9))
        );
        assert_eq!(Keepalive::new(None, 3, now).wait(now), None);
    }

    #[test]
    fn any_rx_in_idle_restarts_the_interval() {
        let (mut keepalive, now) = started(3);
        keepalive.on_rx(at(now, 9_000));
        assert_eq!(keepalive.poll(at(now, 18_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 19_000)), Action::Send);
    }

    #[test]
    fn ack_in_waiting_returns_to_idle_and_restarts_the_interval() {
        let (mut keepalive, now) = started(3);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        keepalive.on_ack(at(now, 12_000));
        assert_eq!(keepalive.poll(at(now, 21_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 22_000)), Action::Send);
    }

    #[test]
    fn non_ack_rx_in_waiting_resets_the_miss_budget() {
        let (mut keepalive, now) = started(3);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 20_000)), Action::Send);
        keepalive.on_rx(at(now, 25_000));

        // Two misses were pending before the frame; they no longer count.
        assert_eq!(keepalive.poll(at(now, 34_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 35_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 45_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 55_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 65_000)), Action::Failed);
    }

    #[test]
    fn missed_intervals_send_probes_until_count_max_then_fail() {
        let (mut keepalive, now) = started(3);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send); // probe 1
        assert_eq!(keepalive.poll(at(now, 20_000)), Action::Send); // miss 1
        assert_eq!(keepalive.poll(at(now, 30_000)), Action::Send); // miss 2
        assert_eq!(keepalive.poll(at(now, 40_000)), Action::Failed); // miss 3
    }

    #[test]
    fn count_max_one_fails_on_the_first_missed_interval() {
        let (mut keepalive, now) = started(1);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 19_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 20_000)), Action::Failed);
    }

    #[test]
    fn count_max_zero_is_treated_as_one() {
        let (mut keepalive, now) = started(0);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 20_000)), Action::Failed);
    }

    #[test]
    fn an_ack_before_the_first_miss_prevents_failure() {
        let (mut keepalive, now) = started(1);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        keepalive.on_ack(at(now, 11_000));
        assert_eq!(keepalive.poll(at(now, 20_999)), Action::Idle);
        assert_eq!(keepalive.poll(at(now, 21_000)), Action::Send);
    }

    #[test]
    fn failure_is_terminal_for_traffic_and_later_polls() {
        let (mut keepalive, now) = started(1);
        assert_eq!(keepalive.poll(at(now, 10_000)), Action::Send);
        assert_eq!(keepalive.poll(at(now, 20_000)), Action::Failed);

        keepalive.on_rx(at(now, 21_000));
        keepalive.on_ack(at(now, 22_000));
        assert_eq!(keepalive.poll(at(now, 30_000)), Action::Failed);
        assert_eq!(keepalive.poll(at(now, 100_000)), Action::Failed);
    }
}
