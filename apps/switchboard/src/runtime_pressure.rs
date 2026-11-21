//! Live runtime projection, independent of perf recording and trace artifacts.

use serde_json::{Value, json};
use swactor::stats::{HistogramSnapshot, MetricsLevel};
use swactor_engine::EngineMetricsSnapshot;

fn histogram(value: &HistogramSnapshot) -> Value {
    json!({"count": value.count, "sum_ns": value.sum_ns, "buckets": value.buckets.as_slice()})
}

pub(crate) fn snapshot(sample: &EngineMetricsSnapshot, seq: u64, mono_ns: u64) -> Value {
    let detailed = sample.timing_available;
    let available = sample.level != MetricsLevel::Off;
    let mut result = json!({
        "schema_version": 1,
        "sample_seq": seq,
        "sample_mono_ns": mono_ns,
        "metrics_level": match sample.level {
            MetricsLevel::Off => "off", MetricsLevel::Basic => "basic", MetricsLevel::Detailed => "detailed",
        },
        "timing_epoch": sample.generation,
        "snapshot_consistent": sample.generation == sample.generation_end,
        "capture_start_ns": sample.capture_start_ns,
        "capture_end_ns": sample.capture_end_ns,
        "available": available,
        "timing_available": detailed,
        "capabilities": {"counters": available, "timing": detailed},
        "tasks": [], "blocking": null, "timer": null, "core": [],
    });
    if !available {
        return result;
    }
    result["tasks"] = sample
        .tasks
        .iter()
        .map(|task| {
            let mut row = json!({"kind":task.kind.label(),"started":task.spawned,
            "completed":task.completed,"cancelled":task.cancelled,"active":task.active,
            "peak_active":task.peak_active,"polls":task.polls});
            if detailed {
                row["wait_ns"] = task.wait_ns.into();
                row["run_ns"] = task.run_ns.into();
                row["pending_ns"] = task.pending_ns.into();
                row["lifetime_ns"] = task.lifetime_ns.into();
                row["wait_histogram"] = histogram(&task.wait_histogram);
                row["run_histogram"] = histogram(&task.run_histogram);
                row["pending_histogram"] = histogram(&task.pending_histogram);
                row["lifetime_histogram"] = histogram(&task.lifetime_histogram);
            }
            row
        })
        .collect();
    let blocking = &sample.blocking;
    let mut blocking_json = json!({"submitted":blocking.submitted,"started":blocking.started,
        "completed":blocking.completed,"panicked":blocking.panicked,"discarded":blocking.discarded,
        "active":blocking.active});
    let timer = &sample.timer;
    let mut timer_json =
        json!({"armed":timer.armed,"fired":timer.fired,"cancelled":timer.cancelled});
    if detailed {
        blocking_json["queue_ns"] = blocking.queue_ns.into();
        blocking_json["run_ns"] = blocking.run_ns.into();
        blocking_json["queue_histogram"] = histogram(&blocking.queue_histogram);
        blocking_json["run_histogram"] = histogram(&blocking.run_histogram);
        timer_json["late_ns"] = timer.late_ns.into();
        timer_json["max_late_ns"] = timer.max_late_ns.into();
        timer_json["lateness_histogram"] = histogram(&timer.lateness_histogram);
    }
    result["blocking"] = blocking_json;
    result["timer"] = timer_json;
    result["core"] = sample.core.iter().map(|core| {
        let mut row = json!({"worker":core.worker,"polls":core.polls,"busy_polls":core.busy_polls,
            "idle_polls":core.idle_polls,"parks":core.parks});
        if detailed {
            row["park_ns"] = core.park_ns.into();
            row["park_histogram"] = histogram(&core.park_histogram);
        }
        row
    }).collect();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_and_basic_levels_do_not_expose_timing_as_live_measurements() {
        let engine = swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig {
                worker_threads: 1,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        let basic = snapshot(&engine.metrics().snapshot(), 1, 10);
        assert_eq!(basic["metrics_level"], "basic");
        assert_eq!(basic["timing_available"], false);
        for row in basic["tasks"].as_array().unwrap() {
            assert!(row.get("run_ns").is_none());
            assert!(row.get("run_histogram").is_none());
        }
        engine.metrics_control().set_level(MetricsLevel::Detailed);
        let detailed = snapshot(&engine.metrics().snapshot(), 2, 20);
        assert_eq!(detailed["timing_available"], true);
        assert!(detailed["tasks"][0]["run_histogram"]["buckets"].is_array());
        engine.metrics_control().set_level(MetricsLevel::Off);
        let off = snapshot(&engine.metrics().snapshot(), 3, 30);
        assert_eq!(off["available"], false);
        assert_eq!(off["tasks"], json!([]));
        assert!(off["blocking"].is_null());
        assert_ne!(off["timing_epoch"], detailed["timing_epoch"]);
    }
}
