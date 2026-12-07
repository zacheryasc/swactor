//! External Linux counters: no profiler, browser or polling client in the measured window.
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{finish_connect, hold_connect, with_private_fleet};
use crate::evidence::sha256;
use crate::fleet::{Fleet, Result, io_fail};

struct Counters {
    cpu: u64,
    children: u64,
    rss_pages: u64,
    // Only compare threads present at both endpoints. Thread creation or
    // retirement must never turn into a giant unsigned delta.
    threads: BTreeMap<(u32, u64), ThreadSample>,
}

struct ThreadSample {
    name: String,
    running_ns: u64,
    slices: u64,
}

fn stat_field(fields: &[&str], index: usize) -> io::Result<u64> {
    fields
        .get(index)
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| io::Error::other("invalid proc stat field"))
}

impl Counters {
    fn read(pid: u32) -> io::Result<Self> {
        let dir = Path::new("/proc").join(pid.to_string());
        let stat = fs::read_to_string(dir.join("stat"))?;
        let fields: Vec<_> = stat
            .rsplit_once(')')
            .ok_or_else(|| io::Error::other("invalid proc stat"))?
            .1
            .split_whitespace()
            .collect();
        // fields[0] is field 3 (state) in proc_pid_stat(5).
        let mut threads = BTreeMap::new();
        for entry in fs::read_dir(dir.join("task"))? {
            let entry = entry?;
            let tid = entry
                .file_name()
                .to_string_lossy()
                .parse()
                .map_err(io::Error::other)?;
            let sched = match fs::read_to_string(entry.path().join("schedstat")) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                other => other?,
            };
            let thread = match fs::read_to_string(entry.path().join("stat")) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                other => other?,
            };
            let (comm, rest) = thread
                .rsplit_once(')')
                .ok_or_else(|| io::Error::other("invalid thread stat"))?;
            let (_, name) = comm
                .split_once('(')
                .ok_or_else(|| io::Error::other("missing comm"))?;
            let birth = rest
                .split_whitespace()
                .nth(19)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other("missing thread birth"))?;
            let mut counters = sched.split_whitespace();
            let running_ns = counters
                .next()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other("missing running time"))?;
            let slices = counters
                .nth(1)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other("missing timeslices"))?;
            threads.insert(
                (tid, birth),
                ThreadSample {
                    name: name.to_owned(),
                    running_ns,
                    slices,
                },
            );
        }
        Ok(Self {
            cpu: stat_field(&fields, 11)? + stat_field(&fields, 12)?,
            children: stat_field(&fields, 13)? + stat_field(&fields, 14)?,
            rss_pages: stat_field(&fields, 21)?,
            threads,
        })
    }
    fn delta(&self, after: &Self, elapsed: Duration, hz: f64, page_size: u64) -> Value {
        let seconds = elapsed.as_secs_f64();
        let mut by_name = BTreeMap::<&str, (u64, u64)>::new();
        for (key, start) in &self.threads {
            if let Some(end) = after.threads.get(key) {
                let count = by_name.entry(&end.name).or_default();
                count.0 += end.slices - start.slices;
                count.1 += end.running_ns - start.running_ns;
            }
        }
        let slices: u64 = by_name.values().map(|(count, _)| count).sum();
        let groups: BTreeMap<_, _> = by_name.into_iter().map(|(name, (n, ns))| (name,
            json!({"timeslices_per_s": n as f64 / seconds, "cpu_ms_per_s": ns as f64 / 1e6 / seconds})
        )).collect();
        json!({"daemon_cpu_ms_per_s": (after.cpu - self.cpu) as f64 * 1000.0 / (hz * seconds),
               "reaped_child_cpu_ms_per_s": (after.children - self.children) as f64 * 1000.0 / (hz * seconds),
               "surviving_thread_timeslices_per_s": slices as f64 / seconds,
               "surviving_threads_by_comm": groups,
               "rss_bytes_start": self.rss_pages * page_size, "rss_bytes_end": after.rss_pages * page_size})
    }
}

fn window(fleet: &Fleet<'_>, delay: Duration, hz: f64, page_size: u64) -> Result<Value> {
    let snapshot = || -> io::Result<_> {
        let read = |id| {
            Counters::read(
                fleet.processes[&fleet.nodes[&id].process.unwrap()]
                    .child
                    .id(),
            )
        };
        Ok([read(0)?, read(1)?])
    };
    let before = snapshot().map_err(|e| io_fail("proc-start", e))?;
    let start = Instant::now();
    std::thread::sleep(delay);
    let after = snapshot().map_err(|e| io_fail("proc-end", e))?;
    let elapsed = start.elapsed();
    Ok(
        json!({"elapsed_s": elapsed.as_secs_f64(), "operator": before[0].delta(&after[0], elapsed, hz, page_size), "member": before[1].delta(&after[1], elapsed, hz, page_size)}),
    )
}

pub fn run(binary: &str, seconds: u64) -> Result<Value> {
    if !(1..=3600).contains(&seconds) {
        return Err(io_fail(
            "idle-profile",
            "--seconds must be 1..=3600 per window",
        ));
    }
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if hz <= 0 || page_size <= 0 {
        return Err(io_fail("sysconf", "missing clock tick or page size"));
    }
    with_private_fleet(
        binary,
        40 + seconds * 2,
        [(0, "operator"), (1, "member")],
        |mut fleet| {
            let digest = sha256(&fleet.binary)?;
            fleet.start(0)?;
            fleet.start(1)?;
            // Warm the connection and require advancing telemetry from both nodes.
            fleet.ready(1)?;
            fleet.hardware()?;
            let sample = |f: &Fleet<'_>| {
                window(f, Duration::from_secs(seconds), hz as f64, page_size as u64)
            };
            let enrolled = sample(&fleet)?;
            let start = Instant::now();
            let client = hold_connect(&mut fleet, 1)?;
            let connect_ms = start.elapsed().as_secs_f64() * 1000.0;
            let quiet_shell = sample(&fleet)?;
            let start = Instant::now();
            finish_connect(&mut fleet, client)?;
            let resume_ms = start.elapsed().as_secs_f64() * 1000.0;
            fleet.hardware()?;
            // Either node observes the same physical host. Keep probe failures
            // distinct from a successful report of zero NVIDIA devices.
            let snapshot = fleet.snapshot("fleet")?;
            let gpu = snapshot.as_ref().and_then(|v| v["live"].as_array()).
                and_then(|rows| rows.iter().find(|r| r["stream"]["node"] == fleet.nodes[&0].public)).
                map(|row| json!({"devices": row["gpu"]["gpus"].as_array().map(Vec::len), "error": row["gpu"]["error"]}));
            fleet.shutdown()?;
            Ok(
                json!({"schema":1, "binary_sha256":digest, "clock_ticks_per_s":hz, "host_gpu":gpu, "enrolled":enrolled, "quiet_shell":quiet_shell, "post_idle_connect_to_marker_ms":connect_ms, "quiet_shell_command_to_exit_ms":resume_ms}),
            )
        },
    )
}
