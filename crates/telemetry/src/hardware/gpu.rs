use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::record::Record;

pub const HOST_GPU_CHANNEL: &str = "host.gpu";
pub const GPU_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

const SCHEMA: &str = "host.gpu.v1";
const ABSENCE_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
const GPU_QUERY_ARGS: &[&str] = &[
    "--query-gpu=index,uuid,name,memory.used,memory.total,utilization.gpu,utilization.memory,temperature.gpu,power.draw",
    "--format=csv,noheader,nounits",
];
const PROCESS_QUERY_ARGS: &[&str] = &[
    "--query-compute-apps=gpu_uuid,pid,process_name,used_memory",
    "--format=csv,noheader,nounits",
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HostGpuSample {
    pub schema: String,
    pub seq: u64,
    pub sample_unix_ms: u64,
    pub query_elapsed_ms: Option<u64>,
    pub gpus: Vec<GpuDeviceSample>,
    pub processes: Vec<GpuProcessSample>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl HostGpuSample {
    pub fn error(seq: u64, error: impl Into<String>) -> Self {
        Self {
            schema: SCHEMA.to_string(),
            seq,
            sample_unix_ms: unix_ms_now(),
            query_elapsed_ms: None,
            gpus: Vec::new(),
            processes: Vec::new(),
            error: Some(error.into()),
        }
    }
}

impl Record for HostGpuSample {
    const CHANNEL: &'static str = HOST_GPU_CHANNEL;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GpuDeviceSample {
    pub index: Option<u32>,
    pub uuid: String,
    pub name: String,
    pub memory_used_mib: Option<u64>,
    pub memory_total_mib: Option<u64>,
    pub utilization_gpu_percent: Option<u64>,
    pub utilization_memory_percent: Option<u64>,
    pub temperature_c: Option<i64>,
    pub power_draw_w: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GpuProcessSample {
    pub gpu_uuid: String,
    pub pid: Option<u32>,
    pub process_name: String,
    pub used_memory_mib: Option<u64>,
}

/// Probe immediately, independently of any periodic sampler's discovery state.
pub fn sample(seq: u64) -> HostGpuSample {
    GpuSampler::default().sample(seq)
}

/// Periodic sampler that rediscovers missing NVIDIA tooling or devices once a minute.
#[derive(Default)]
pub struct GpuSampler {
    // Monotonic recheck deadline and wall-clock time of the actual observation.
    absent_until: Option<(Instant, u64)>,
}

impl GpuSampler {
    pub fn sample(&mut self, seq: u64) -> HostGpuSample {
        self.sample_with(seq, Instant::now(), unix_ms_now, |args| {
            run_nvidia_smi("nvidia-smi", args)
        })
    }

    fn sample_with(
        &mut self,
        seq: u64,
        started: Instant,
        unix_ms: impl FnOnce() -> u64,
        mut query: impl FnMut(&[&str]) -> Result<QueryOutput, NvidiaSmiError>,
    ) -> HostGpuSample {
        if let Some((deadline, observed_ms)) = self.absent_until
            && started < deadline
        {
            return no_gpu_sample(seq, observed_ms, None);
        }
        self.absent_until = None;
        let sample_unix_ms = unix_ms();
        let mut absent = || {
            self.absent_until = Some((started + ABSENCE_RECHECK_INTERVAL, sample_unix_ms));
            no_gpu_sample(seq, sample_unix_ms, Some(elapsed_ms(started)))
        };
        let gpu_output = match query(GPU_QUERY_ARGS) {
            Ok(output) => output,
            Err(NvidiaSmiError::NotFound) => return absent(),
            Err(NvidiaSmiError::Failed(error)) => return HostGpuSample::error(seq, error),
        };

        if !gpu_output.success {
            let message =
                format!("{}\n{}", gpu_output.stdout, gpu_output.stderr).to_ascii_lowercase();
            if matches!(
                message.trim().trim_end_matches('.'),
                "no devices were found" | "no nvidia gpu detected" | "no nvidia gpu found"
            ) {
                return absent();
            }
            // Preserve the empty sample for less specific diagnostics, without
            // mistaking an inaccessible driver/device for confirmed absence.
            if message.contains("communicate with the nvidia driver")
                || message.contains("no nvidia gpu")
                || message.contains("no devices were found")
            {
                return no_gpu_sample(seq, sample_unix_ms, Some(elapsed_ms(started)));
            }
            return HostGpuSample {
                schema: SCHEMA.to_string(),
                seq,
                sample_unix_ms,
                query_elapsed_ms: Some(elapsed_ms(started)),
                gpus: Vec::new(),
                processes: Vec::new(),
                error: Some(format_query_error("gpu", &gpu_output)),
            };
        }

        let rows = gpu_output.stdout.trim();
        let gpus = parse_gpu_rows(rows);
        let mut error = None;
        let processes = match query(PROCESS_QUERY_ARGS) {
            // Require clean results from both successful queries. Malformed
            // output that merely *parses* to an empty vector is not absence.
            Ok(output)
                if output.success
                    && (rows.is_empty() || rows.eq_ignore_ascii_case("no devices were found"))
                    && gpu_output.stderr.is_empty()
                    && output.stdout.trim().is_empty()
                    && output.stderr.is_empty() =>
            {
                return absent();
            }
            Ok(output) if output.success => parse_process_rows(&output.stdout),
            Ok(output) => {
                error = Some(format_query_error("process", &output));
                Vec::new()
            }
            Err(NvidiaSmiError::NotFound) => {
                error = Some("run nvidia-smi: not found".to_owned());
                Vec::new()
            }
            Err(NvidiaSmiError::Failed(err)) => {
                error = Some(err);
                Vec::new()
            }
        };

        HostGpuSample {
            schema: SCHEMA.to_string(),
            seq,
            sample_unix_ms,
            query_elapsed_ms: Some(elapsed_ms(started)),
            gpus,
            processes,
            error,
        }
    }
}

fn no_gpu_sample(seq: u64, sample_unix_ms: u64, query_elapsed_ms: Option<u64>) -> HostGpuSample {
    HostGpuSample {
        schema: SCHEMA.to_string(),
        seq,
        sample_unix_ms,
        query_elapsed_ms,
        gpus: Vec::new(),
        processes: Vec::new(),
        error: None,
    }
}

#[derive(Debug)]
struct QueryOutput {
    success: bool,
    stdout: String,
    stderr: String,
    status: Option<i32>,
}

#[derive(Debug)]
enum NvidiaSmiError {
    NotFound,
    Failed(String),
}

fn run_nvidia_smi(program: &str, args: &[&str]) -> Result<QueryOutput, NvidiaSmiError> {
    let output = Command::new(program).args(args).output().map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            NvidiaSmiError::NotFound
        } else {
            NvidiaSmiError::Failed(format!("run nvidia-smi: {err}"))
        }
    })?;
    Ok(QueryOutput {
        success: output.status.success(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        status: output.status.code(),
    })
}

fn format_query_error(name: &str, output: &QueryOutput) -> String {
    match (&output.stderr, output.status) {
        (stderr, Some(status)) if !stderr.is_empty() => {
            format!("{name} query failed with status {status}: {stderr}")
        }
        (_, Some(status)) => format!("{name} query failed with status {status}"),
        (stderr, None) if !stderr.is_empty() => format!("{name} query terminated: {stderr}"),
        (_, None) => format!("{name} query terminated"),
    }
}

fn parse_gpu_rows(raw: &str) -> Vec<GpuDeviceSample> {
    raw.lines()
        .filter_map(|line| {
            let fields = split_csv_line(line);
            if fields.len() < 9 {
                return None;
            }
            Some(GpuDeviceSample {
                index: parse_u32(&fields[0]),
                uuid: fields[1].to_string(),
                name: fields[2].to_string(),
                memory_used_mib: parse_u64(&fields[3]),
                memory_total_mib: parse_u64(&fields[4]),
                utilization_gpu_percent: parse_u64(&fields[5]),
                utilization_memory_percent: parse_u64(&fields[6]),
                temperature_c: parse_i64(&fields[7]),
                power_draw_w: parse_f64(&fields[8]),
            })
        })
        .collect()
}

fn parse_process_rows(raw: &str) -> Vec<GpuProcessSample> {
    raw.lines()
        .filter_map(|line| {
            let fields = split_csv_line(line);
            if fields.len() < 4 {
                return None;
            }
            Some(GpuProcessSample {
                gpu_uuid: fields[0].to_string(),
                pid: parse_u32(&fields[1]),
                process_name: fields[2].to_string(),
                used_memory_mib: parse_u64(&fields[3]),
            })
        })
        .collect()
}

fn split_csv_line(line: &str) -> Vec<String> {
    line.split(',')
        .map(|field| field.trim().to_string())
        .collect()
}

fn parse_u32(value: &str) -> Option<u32> {
    parse_f64(value).and_then(|parsed| {
        if parsed.is_finite() && parsed >= 0.0 && parsed <= u32::MAX as f64 {
            Some(parsed as u32)
        } else {
            None
        }
    })
}

fn parse_u64(value: &str) -> Option<u64> {
    parse_f64(value).and_then(|parsed| {
        if parsed.is_finite() && parsed >= 0.0 && parsed <= u64::MAX as f64 {
            Some(parsed as u64)
        } else {
            None
        }
    })
}

fn parse_i64(value: &str) -> Option<i64> {
    parse_f64(value).and_then(|parsed| {
        if parsed.is_finite() && parsed >= i64::MIN as f64 && parsed <= i64::MAX as f64 {
            Some(parsed as i64)
        } else {
            None
        }
    })
}

fn parse_f64(value: &str) -> Option<f64> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("N/A")
        || trimmed.eq_ignore_ascii_case("[Not Supported]")
        || trimmed.eq_ignore_ascii_case("Not Supported")
    {
        return None;
    }
    trimmed.parse::<f64>().ok()
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gpu_rows() {
        let rows = parse_gpu_rows("0, GPU-abc, NVIDIA RTX 4090, 8120, 24564, 73, 41, 61, 212.40\n");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].index, Some(0));
        assert_eq!(rows[0].uuid, "GPU-abc");
        assert_eq!(rows[0].name, "NVIDIA RTX 4090");
        assert_eq!(rows[0].memory_used_mib, Some(8120));
        assert_eq!(rows[0].memory_total_mib, Some(24564));
        assert_eq!(rows[0].utilization_gpu_percent, Some(73));
        assert_eq!(rows[0].utilization_memory_percent, Some(41));
        assert_eq!(rows[0].temperature_c, Some(61));
        assert_eq!(rows[0].power_draw_w, Some(212.40));
    }

    #[test]
    fn parses_process_rows() {
        let rows = parse_process_rows("GPU-abc, 1234, python3, 7988\n");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].gpu_uuid, "GPU-abc");
        assert_eq!(rows[0].pid, Some(1234));
        assert_eq!(rows[0].process_name, "python3");
        assert_eq!(rows[0].used_memory_mib, Some(7988));
    }

    #[test]
    fn unsupported_values_parse_to_none() {
        let rows = parse_gpu_rows(
            "0, GPU-abc, NVIDIA Test, N/A, [Not Supported], 0, 0, N/A, [Not Supported]\n",
        );

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].memory_used_mib, None);
        assert_eq!(rows[0].memory_total_mib, None);
        assert_eq!(rows[0].temperature_c, None);
        assert_eq!(rows[0].power_draw_w, None);
    }

    #[test]
    fn sample_error_uses_host_gpu_schema() {
        let sample = HostGpuSample::error(9, "no gpu");

        assert_eq!(HostGpuSample::CHANNEL, "host.gpu");
        assert_eq!(sample.schema, "host.gpu.v1");
        assert_eq!(sample.seq, 9);
        assert_eq!(sample.error, Some("no gpu".to_string()));
    }

    #[test]
    fn successful_sample_omits_error_but_failure_preserves_it() {
        let sample = HostGpuSample {
            schema: SCHEMA.to_owned(),
            seq: 1,
            sample_unix_ms: 2,
            query_elapsed_ms: Some(3),
            gpus: Vec::new(),
            processes: Vec::new(),
            error: None,
        };
        let value = crate::record::decode_record_value(&sample.encode()).expect("decode sample");
        assert!(
            !value
                .as_object()
                .expect("sample object")
                .contains_key("error")
        );

        let failure = HostGpuSample::error(2, "nvidia-smi unavailable");
        let value = crate::record::decode_record_value(&failure.encode()).expect("decode failure");
        assert_eq!(value["error"], "nvidia-smi unavailable");
    }

    fn output(success: bool, stdout: &str, stderr: &str) -> QueryOutput {
        QueryOutput {
            success,
            stdout: stdout.to_owned(),
            stderr: stderr.to_owned(),
            status: Some(if success { 0 } else { 1 }),
        }
    }

    fn active_query(args: &[&str]) -> Result<QueryOutput, NvidiaSmiError> {
        let stdout = if args == GPU_QUERY_ARGS {
            "0,GPU-abc,Test,100,200,50,25,60,110\n"
        } else {
            assert_eq!(args, PROCESS_QUERY_ARGS);
            "GPU-abc,1234,python3,100\n"
        };
        Ok(output(true, stdout, ""))
    }

    #[test]
    fn confirmed_absence_expires_then_active_queries_run_every_tick() {
        for first in [
            run_nvidia_smi("swactor-test-missing-nvidia-smi", GPU_QUERY_ARGS),
            Ok(output(false, "", "No devices were found")),
            Ok(output(false, "no NVIDIA GPU detected", "")),
            Ok(output(true, "", "")),
        ] {
            let mut sampler = GpuSampler::default();
            let start = Instant::now();
            let mut first = Some(first);
            let observed = sampler.sample_with(
                4,
                start,
                || 100,
                |args| {
                    if args == GPU_QUERY_ARGS {
                        first.take().unwrap()
                    } else {
                        assert_eq!(args, PROCESS_QUERY_ARGS);
                        Ok(output(true, "", ""))
                    }
                },
            );
            assert!(observed.gpus.is_empty() && observed.processes.is_empty());
            assert!(observed.error.is_none() && observed.query_elapsed_ms.is_some());

            let deadline = start + ABSENCE_RECHECK_INTERVAL;
            let cached = sampler.sample_with(
                5,
                deadline - GPU_SAMPLE_INTERVAL,
                || 200,
                |_| panic!("repeated a confirmed absence probe"),
            );
            assert_eq!(cached.seq, 5);
            assert_eq!(cached.sample_unix_ms, 100);
            assert_eq!(cached.query_elapsed_ms, None);
            assert!(
                cached.error.is_none() && cached.gpus.is_empty() && cached.processes.is_empty()
            );

            for (seq, at) in [(6, deadline), (7, deadline + GPU_SAMPLE_INTERVAL)] {
                let mut probes = 0;
                let active = sampler.sample_with(
                    seq,
                    at,
                    || seq * 100,
                    |args| {
                        probes += 1;
                        active_query(args)
                    },
                );
                assert_eq!(probes, 2);
                assert_eq!(active.sample_unix_ms, seq * 100);
                assert_eq!(active.gpus[0].uuid, "GPU-abc");
                assert_eq!(active.processes[0].pid, Some(1234));
                assert!(active.error.is_none() && active.query_elapsed_ms.is_some());
            }
        }
    }

    #[test]
    fn driver_and_query_failures_retry_on_next_tick() {
        for (first, expected_error) in [
            (
                Err(NvidiaSmiError::Failed("permission denied".into())),
                true,
            ),
            (Ok(output(false, "", "NVML initialization failed")), true),
            (
                Ok(output(
                    false,
                    "",
                    "couldn't communicate with the NVIDIA driver",
                )),
                false,
            ),
        ] {
            let mut sampler = GpuSampler::default();
            let start = Instant::now();
            let mut first = Some(first);
            let failed = sampler.sample_with(1, start, || 10, |_| first.take().unwrap());
            assert_eq!(failed.error.is_some(), expected_error);
            let active = sampler.sample_with(2, start + GPU_SAMPLE_INTERVAL, || 20, active_query);
            assert_eq!(active.gpus[0].uuid, "GPU-abc");
            assert_eq!(active.processes[0].pid, Some(1234));
            assert!(active.error.is_none());
        }
    }

    #[test]
    fn failed_process_query_does_not_confirm_empty_inventory() {
        let mut sampler = GpuSampler::default();
        let start = Instant::now();
        let failed = sampler.sample_with(
            1,
            start,
            || 10,
            |args| {
                if args == GPU_QUERY_ARGS {
                    Ok(output(true, "", ""))
                } else {
                    Ok(output(false, "", "permission denied"))
                }
            },
        );
        assert!(failed.error.unwrap().contains("permission denied"));
        let active = sampler.sample_with(2, start + GPU_SAMPLE_INTERVAL, || 20, active_query);
        assert_eq!(active.gpus[0].uuid, "GPU-abc");
        assert!(active.error.is_none());
    }
}
