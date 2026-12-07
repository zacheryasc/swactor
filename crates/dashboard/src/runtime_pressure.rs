//! Read-only, bounded task-kind observations. No task identity registry.
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const KINDS: [&str; 7] = [
    "node",
    "client",
    "shell-session",
    "telemetry",
    "dashboard",
    "transport",
    "other",
];
const COUNTERS: [&str; 4] = ["started", "completed", "cancelled", "polls"];
const COUNT_FIELDS: [&str; 6] = [
    "started",
    "completed",
    "cancelled",
    "polls",
    "active",
    "peak_active",
];
const TIMINGS: [&str; 8] = [
    "wait_ns",
    "run_ns",
    "pending_ns",
    "lifetime_ns",
    "wait_histogram",
    "run_histogram",
    "pending_histogram",
    "lifetime_histogram",
];

#[derive(Default)]
pub(crate) struct RuntimePressure {
    seq: Option<u64>,
    mono: u64,
    epoch: u64,
    level: &'static str,
    seen: Option<Instant>,
    drops: u64,
    groups: [Group; KINDS.len()],
    aggregates: Value,
    consistent: bool,
    error: Option<String>,
    retained_bytes: usize,
}

#[derive(Default)]
struct Group {
    row: Value,
    observed_zero: bool,
    active_since: Option<u64>,
    activity: Option<u64>,
    rates: Option<[f64; 4]>,
    trend: VecDeque<TrendPoint>,
    trend_mono: Option<u64>,
}

#[derive(serde::Serialize)]
struct TrendPoint {
    sample_mono_ns: u64,
    active: Option<u64>,
    churn_per_sec: Option<[f64; 4]>,
}

impl RuntimePressure {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes
            + self
                .groups
                .iter()
                .map(|g| g.trend.len() * 1024)
                .sum::<usize>()
    }
    pub(crate) fn clear_trends(&mut self) {
        for group in &mut self.groups {
            group.trend.clear();
        }
    }
    pub(crate) fn evict(&mut self) {
        self.groups = std::array::from_fn(|_| Group::default());
        self.aggregates = Value::Null;
        self.retained_bytes = 0;
        self.error = Some("runtime detail evicted by 4 MiB retention budget".into());
    }
    pub(crate) fn update(&mut self, value: &Value, now: Instant) {
        let Some(seq) = value["sample_seq"].as_u64() else {
            return;
        };
        if value["schema_version"] != 1 || self.seq.is_some_and(|old| seq <= old) {
            return;
        }
        if let Some(error) = value["error"]
            .as_str()
            .filter(|_| value["available"] == false)
        {
            self.error = Some(error.chars().take(256).collect());
            self.seq = Some(seq);
            self.drops = value["publication_drops"].as_u64().unwrap_or(self.drops);
            return;
        }
        let (Some(mono), Some(epoch), Some(level), Some(rows)) = (
            value["sample_mono_ns"].as_u64(),
            value["timing_epoch"].as_u64(),
            ["off", "basic", "detailed"]
                .into_iter()
                .find(|level| value["metrics_level"] == *level),
            value["tasks"].as_array(),
        ) else {
            return;
        };
        let available = level != "off";
        let consistent = value["snapshot_consistent"].as_bool().unwrap_or(true);
        let detailed = level == "detailed" && consistent;
        let mut incoming = [None; KINDS.len()];
        if available {
            if rows.len() != KINDS.len() {
                return;
            }
            for row in rows {
                let Some(index) = KINDS.iter().position(|kind| row["kind"] == *kind) else {
                    return;
                };
                if incoming[index].replace(row).is_some() {
                    return;
                }
            }
        }
        let compatible = self.seen.is_some()
            && mono > self.mono
            && epoch == self.epoch
            && level == self.level
            && available
            && consistent
            && self.consistent;
        let elapsed = (mono.saturating_sub(self.mono)) as f64 / 1e9;
        for ((kind, group), incoming) in KINDS.into_iter().zip(&mut self.groups).zip(incoming) {
            let mut row = incoming.map_or_else(
                || json!({}),
                |incoming| aggregate(incoming, &COUNT_FIELDS, &TIMINGS, detailed),
            );
            row["kind"] = json!(kind);
            group.rates = incoming
                .filter(|_| compatible)
                .and_then(|incoming| counter_deltas(&group.row, incoming))
                .map(|deltas| {
                    if deltas.iter().any(|&delta| delta > 0) {
                        group.activity = Some(mono);
                    }
                    deltas.map(|delta| delta as f64 / elapsed)
                });
            if group.rates.is_none() {
                group.observed_zero = false;
                group.active_since = None;
                group.activity = None;
                group.trend.clear();
                group.trend_mono = None;
            }
            match row["active"].as_u64() {
                Some(0) => {
                    group.active_since = None;
                    group.observed_zero = true;
                }
                Some(_) if group.observed_zero => {
                    group.active_since.get_or_insert(mono);
                    group.observed_zero = false;
                }
                _ => {}
            }
            if available
                && group
                    .trend_mono
                    .is_none_or(|last| mono.saturating_sub(last) >= 1_000_000_000)
            {
                if group.trend.len() == 60 {
                    group.trend.pop_front();
                }
                group.trend.push_back(TrendPoint {
                    sample_mono_ns: mono,
                    active: row["active"].as_u64(),
                    churn_per_sec: group.rates,
                });
                group.trend_mono = Some(mono);
            }
            group.row = row;
        }
        self.aggregates = json!({"blocking":null,"timer":null,"core":[]});
        if available {
            self.aggregates["blocking"] = aggregate(
                &value["blocking"],
                &[
                    "submitted",
                    "started",
                    "completed",
                    "panicked",
                    "discarded",
                    "active",
                ],
                &["queue_ns", "run_ns", "queue_histogram", "run_histogram"],
                detailed,
            );
            self.aggregates["timer"] = aggregate(
                &value["timer"],
                &["armed", "fired", "cancelled"],
                &["late_ns", "max_late_ns", "lateness_histogram"],
                detailed,
            );
            if let Some(cores) = value["core"].as_array() {
                self.aggregates["core"] = cores
                    .iter()
                    .take(1024)
                    .map(|core| {
                        aggregate(
                            core,
                            &["worker", "polls", "busy_polls", "idle_polls", "parks"],
                            &["park_ns", "park_histogram"],
                            detailed,
                        )
                    })
                    .collect();
                self.aggregates["core_omitted"] = json!(cores.len().saturating_sub(1024));
            }
        }
        self.seq = Some(seq);
        self.mono = mono;
        self.epoch = epoch;
        self.level = level;
        self.seen = Some(now);
        self.drops = value["publication_drops"].as_u64().unwrap_or(0);
        self.consistent = consistent;
        self.error = None;
        self.retained_bytes = serde_json::to_vec(value).map_or(0, |bytes| bytes.len() * 16);
    }

    pub(crate) fn overview(&self, now: Instant) -> Value {
        let (mut result, _) = self.header(now);
        let active = self.groups.iter().filter_map(|g| g.row["active"].as_u64());
        result["active_tasks"] = json!(active.fold(0u64, u64::saturating_add));
        result
    }

    pub(crate) fn snapshot(&self, now: Instant) -> Value {
        let (mut result, stale) = self.header(now);
        result["groups"] = KINDS
            .iter()
            .zip(&self.groups)
            .map(|(kind, group)| self.group_json(kind, group, stale, false))
            .collect();
        result
    }

    fn header(&self, now: Instant) -> (Value, bool) {
        let age = self.seen.map(|seen| now.saturating_duration_since(seen));
        let stale = age.is_some_and(|age| age > Duration::from_secs(8));
        let available = self.seen.is_some() && self.level != "off" && self.error.is_none();
        let result = json!({"available":available, "metrics_level":self.level,
            "timing_available":available && self.level == "detailed" && self.consistent, "timing_epoch":self.epoch,
            "snapshot_consistent":self.consistent,"error":self.error,
            "stale":stale,"sample_age_ms":age.map(|age| age.as_millis() as u64),
            "publication_drops":self.drops,"sample_seq":self.seq,
            "blocking_active":self.aggregates["blocking"]["active"],
            "timer":{"armed":self.aggregates["timer"]["armed"],"fired":self.aggregates["timer"]["fired"],"cancelled":self.aggregates["timer"]["cancelled"]}});
        (result, stale)
    }

    fn group_json(&self, kind: &str, group: &Group, stale: bool, detail: bool) -> Value {
        let counts = if !detail {
            let mut counts = aggregate(&group.row, &COUNT_FIELDS, &[], false);
            counts["kind"] = json!(kind);
            counts
        } else if group.row.is_null() {
            json!({"kind":kind})
        } else {
            group.row.clone()
        };
        let mut result = json!({"kind":kind,
            "churn_per_sec":if stale { None } else { group.rates },
            "sampled_active_age_ms":group.active_since.map(|start| self.mono.saturating_sub(start)/1_000_000),
            "sampled_last_activity_ms_ago":group.activity.map(|at| self.mono.saturating_sub(at)/1_000_000)});
        result["counts"] = counts;
        // Timing distributions and trends are focused-detail only, not fleet series.
        if detail {
            result["trend"] = json!(group.trend);
        }
        result
    }

    pub(crate) fn detail(&self, kind: &str, now: Instant) -> Option<Value> {
        let index = KINDS.iter().position(|candidate| *candidate == kind)?;
        let (mut result, stale) = self.header(now);
        result["group"] = self.group_json(kind, &self.groups[index], stale, true);
        result["aggregates"] = self.aggregates.clone();
        result["semantics"] = json!(
            "Age and activity are sampled group observations, not oldest-task age or exact execution time. Age is unknown until an observed zero-to-active transition. Cancellation includes drop before completion and panic unwind. Timing requires Detailed; histograms are cumulative fixed bucket counts, not exact percentiles."
        );
        Some(result)
    }
}

fn counter_deltas(old: &Value, new: &Value) -> Option<[u64; COUNTERS.len()]> {
    let mut deltas = [0; COUNTERS.len()];
    for (name, delta) in COUNTERS.into_iter().zip(&mut deltas) {
        *delta = new[name].as_u64()?.checked_sub(old[name].as_u64()?)?;
    }
    Some(deltas)
}

fn bounded_timing(value: &Value) -> Value {
    if value.is_u64() {
        return value.clone();
    }
    let Some(buckets) = value["buckets"].as_array() else {
        return Value::Null;
    };
    if buckets.len() != 64 || buckets.iter().any(|b| !b.is_u64()) {
        return Value::Null;
    }
    json!({"count":value["count"].as_u64(),"sum_ns":value["sum_ns"].as_u64(),"buckets":buckets})
}

fn aggregate(value: &Value, counters: &[&str], timings: &[&str], detailed: bool) -> Value {
    let mut result = json!({});
    for name in counters {
        result[*name] = value[*name]
            .as_u64()
            .map(Value::from)
            .unwrap_or(Value::Null);
    }
    if detailed {
        for name in timings {
            result[*name] = bounded_timing(&value[*name]);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample(seq: u64, active: u64, count: u64, level: &str, epoch: u64) -> Value {
        json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":seq*1_000_000_000,
            "metrics_level":level,"timing_epoch":epoch,"tasks":KINDS.iter().map(|kind|
                json!({"kind":kind,"active":active,"started":count,"completed":0,"cancelled":0,"polls":count,"wait_ns":123})).collect::<Vec<_>>()})
    }
    #[test]
    fn group_age_is_observed_transition_and_activity_is_sampled() {
        let now = Instant::now();
        let mut fold = RuntimePressure::default();
        fold.update(&sample(1, 2, 2, "basic", 0), now);
        assert!(fold.snapshot(now)["groups"][0]["sampled_active_age_ms"].is_null());
        fold.update(&sample(2, 0, 2, "basic", 0), now);
        fold.update(&sample(3, 1, 3, "basic", 0), now);
        fold.update(&sample(4, 1, 3, "basic", 0), now);
        let group = &fold.snapshot(now)["groups"][0];
        assert_eq!(group["sampled_active_age_ms"], 1000);
        assert_eq!(group["sampled_last_activity_ms_ago"], 1000);
        assert_eq!(group["churn_per_sec"][0], 0.0);
    }
    #[test]
    fn rejects_reorder_and_resets_rates_on_regression_and_epoch() {
        let now = Instant::now();
        let mut fold = RuntimePressure::default();
        fold.update(&sample(2, 1, 4, "detailed", 0), now);
        fold.update(&sample(1, 0, 0, "off", 1), now);
        assert_eq!(fold.snapshot(now)["metrics_level"], "detailed");
        fold.update(&sample(3, 1, 2, "detailed", 0), now);
        assert!(fold.snapshot(now)["groups"][0]["churn_per_sec"].is_null());
        fold.update(&sample(4, 1, 3, "basic", 1), now);
        let detail = fold.detail("node", now).unwrap();
        assert_eq!(detail["timing_available"], false);
        assert!(detail["group"]["counts"]["wait_ns"].is_null());
        assert!(detail["group"]["churn_per_sec"].is_null());
        let mut off = sample(5, 1, 3, "off", 2);
        off["tasks"] = json!([]);
        fold.update(&off, now);
        assert_eq!(fold.snapshot(now)["available"], false);
        assert!(fold.snapshot(now)["groups"][0]["counts"]["active"].is_null());
    }
    #[test]
    fn family_staleness_and_trend_are_bounded() {
        let now = Instant::now();
        let mut fold = RuntimePressure::default();
        for seq in 1..100 {
            fold.update(&sample(seq, 1, seq, "basic", 0), now);
        }
        assert_eq!(
            fold.detail("node", now).unwrap()["group"]["trend"]
                .as_array()
                .unwrap()
                .len(),
            60
        );
        let stale = fold.snapshot(now + Duration::from_secs(9));
        assert_eq!(stale["stale"], true);
        assert!(stale["groups"][0]["churn_per_sec"].is_null());
    }
    #[test]
    fn inconsistent_capture_and_publisher_failure_preserve_no_current_timing() {
        let now = Instant::now();
        let mut fold = RuntimePressure::default();
        fold.update(&sample(1, 1, 1, "detailed", 0), now);
        let mut inconsistent = sample(2, 1, 2, "detailed", 0);
        inconsistent["snapshot_consistent"] = json!(false);
        inconsistent["blocking"] = json!({"run_ns":99});
        fold.update(&inconsistent, now);
        let detail = fold.detail("node", now).unwrap();
        assert_eq!(detail["timing_available"], false);
        assert!(detail["group"]["counts"]["wait_ns"].is_null());
        assert!(detail["aggregates"]["blocking"]["run_ns"].is_null());
        fold.update(&json!({"schema_version":1,"sample_seq":3,"sample_mono_ns":3_000_000_000u64,"available":false,"error":"snapshot exceeds publication budget"}),now);
        assert_eq!(fold.snapshot(now)["available"], false);
        assert_eq!(fold.snapshot(now)["sample_seq"], 3);
    }
}
