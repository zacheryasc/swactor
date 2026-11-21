//! Disposable member daemon for `switchboard trace sweep --knob`.
//!
//! The sweep owns the member it measures: each knob value starts a fresh
//! member with its own identity and state, joins the operator the CLI already
//! talks to, runs the trace cells, and is torn down. The member's recorder is
//! enabled with the knob applied so `/proc` sampling and the normal daemon
//! metrics use the same configuration.

#[cfg(not(test))]
use std::fs;
use std::path::{Path, PathBuf};
#[cfg(not(test))]
use std::process::{Child, Command, Stdio};
#[cfg(not(test))]
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};

use crate::perf;

const KNOBS: [&str; 9] = [
    "workers",
    "threads",
    "idle_poll_us",
    "actor_budget",
    "ingress_budget",
    "channel_buffer",
    "max_blocking_threads",
    "event_interval",
    "global_queue_interval",
];

const SAMPLER_INTERVAL_MS: u64 = 250;

pub(crate) fn validate_knob(name: &str) -> Result<()> {
    ensure!(
        KNOBS.contains(&name),
        "unknown knob {name}; expected one of {}",
        KNOBS.join(", ")
    );
    Ok(())
}

pub(crate) fn validate_value(name: &str, value: u64) -> Result<()> {
    if !matches!(
        name,
        "idle_poll_us" | "actor_budget" | "ingress_budget" | "global_queue_interval"
    ) {
        ensure!(value > 0, "--knob {name} must be positive");
    }
    if name == "global_queue_interval" {
        ensure!(
            u32::try_from(value).is_ok(),
            "--knob global_queue_interval is too large"
        );
    }
    Ok(())
}

/// A running member started only for one knob value.
#[cfg(not(test))]
pub(crate) struct Member {
    child: Option<Child>,
    key: String,
    pid: u32,
    dir: PathBuf,
}

#[cfg(not(test))]
impl Member {
    pub(crate) fn start(knob: &str, value: u64, dir: &Path) -> Result<Self> {
        validate_knob(knob)?;
        validate_value(knob, value)?;
        if dir.exists() {
            fs::remove_dir_all(dir)
                .with_context(|| format!("clear old member fixture {}", dir.display()))?;
        }
        let state = dir.join("state");
        let home = dir.join("home");
        let data = dir.join("data");
        let config_dir = dir.join("config");
        let runtime = dir.join("runtime");
        let tmp = dir.join("tmp");
        for directory in [
            dir,
            state.as_path(),
            home.as_path(),
            data.as_path(),
            config_dir.as_path(),
            runtime.as_path(),
            tmp.as_path(),
        ] {
            fs::create_dir_all(directory)
                .with_context(|| format!("create {}", directory.display()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("restrict {}", directory.display()))?;
            }
        }

        let executable = std::env::current_exe().context("resolve switchboard executable")?;
        let key = identity(&executable, &state, &home, &tmp)?;
        let perf_config = dir.join("perf.json");
        let perf_output = dir.join("perf.jsonl");
        let config = config_json(knob, value, &perf_output)?;
        fs::write(&perf_config, config)
            .with_context(|| format!("write {}", perf_config.display()))?;

        let log = fs::File::create(dir.join("member.log"))
            .with_context(|| format!("create {}/member.log", dir.display()))?;
        let err = log.try_clone().context("clone member log handle")?;
        let path =
            std::env::var_os("PATH").unwrap_or_else(|| "/usr/local/bin:/usr/bin:/bin".into());
        let mut command = Command::new(&executable);
        command
            .env_clear()
            .env("PATH", path)
            .env("HOME", &home)
            .env("XDG_DATA_HOME", &data)
            .env("XDG_CONFIG_HOME", &config_dir)
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("TMPDIR", &tmp)
            .env("SHELL", "/bin/sh")
            .env("LANG", "C")
            .env("SWITCHBOARD_PERF_CONFIG", &perf_config)
            .arg("--state")
            .arg(&state)
            .arg("--name")
            .arg(format!("trace-{knob}-{value}"))
            .arg("--dashboard-port")
            .arg("0")
            .arg("--shell")
            .arg("/bin/sh")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        let child = swactor_process::command_spawn(&mut command)
            .with_context(|| format!("start trace member for {knob}={value}"))?;
        let pid = child.id();
        Ok(Self {
            child: Some(child),
            key,
            pid,
            dir: dir.to_owned(),
        })
    }

    pub(crate) fn key(&self) -> &str {
        &self.key
    }

    pub(crate) fn pid(&self) -> u32 {
        self.pid
    }

    /// Stop the member and delete its disposable state.
    pub(crate) fn finish(mut self) -> Result<()> {
        self.stop();
        fs::remove_dir_all(&self.dir).with_context(|| format!("remove {}", self.dir.display()))?;
        Ok(())
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = swactor_process::child_kill(&mut child);
            let _ = swactor_process::child_wait(&mut child);
        }
    }
}

#[cfg(not(test))]
impl Drop for Member {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(not(test))]
fn identity(executable: &Path, state: &Path, home: &Path, tmp: &Path) -> Result<String> {
    let mut command = Command::new(executable);
    command
        .env_clear()
        .env(
            "PATH",
            std::env::var_os("PATH").unwrap_or_else(|| "/usr/local/bin:/usr/bin:/bin".into()),
        )
        .env("HOME", home)
        .env("TMPDIR", tmp)
        .env("LANG", "C")
        .arg("--state")
        .arg(state)
        .arg("identity");
    let output =
        swactor_process::command_output(&mut command).context("create trace member identity")?;
    ensure!(
        output.status.success(),
        "trace member identity failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let key = String::from_utf8(output.stdout)
        .context("trace member identity is not UTF-8")?
        .trim()
        .to_owned();
    ensure!(!key.is_empty(), "trace member identity is empty");
    Ok(key)
}

fn config_json(knob: &str, value: u64, output: &Path) -> Result<Vec<u8>> {
    let mut config = perf::Config {
        scenario: Some(format!("trace-{knob}-{value}")),
        output: Some(output.to_owned()),
        recording: false,
        interval_ms: Some(SAMPLER_INTERVAL_MS),
        ..perf::Config::default()
    };
    let value_usize = || usize::try_from(value).context("knob value does not fit usize");
    match knob {
        "workers" => config.workers = Some(value_usize()?),
        "threads" => config.threads = Some(value_usize()?),
        "idle_poll_us" => config.idle_poll_us = Some(value),
        "actor_budget" => config.actor_budget = Some(value_usize()?),
        "ingress_budget" => config.ingress_budget = Some(value_usize()?),
        "channel_buffer" => config.channel_buffer = Some(value_usize()?),
        "max_blocking_threads" => config.max_blocking_threads = Some(value_usize()?),
        "event_interval" => {
            config.event_interval =
                Some(u32::try_from(value).context("event_interval is too large")?)
        }
        "global_queue_interval" => {
            config.global_queue_interval =
                Some(u32::try_from(value).context("global_queue_interval is too large")?)
        }
        other => bail!("unknown knob {other}"),
    }
    serde_json::to_vec(&config).context("serialize trace member config")
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Snapshot {
    cpu_ns: u64,
    runqueue_ns: u64,
    rss_bytes: u64,
}

#[cfg(not(test))]
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub(crate) struct CellStats {
    pub(crate) cpu_pct: f64,
    pub(crate) runqueue_ms_per_s: f64,
    pub(crate) rss_bytes: u64,
    pub(crate) elapsed_ms: f64,
}

#[cfg(not(test))]
pub(crate) fn cell_stats(before: Snapshot, after: Snapshot, elapsed: Duration) -> CellStats {
    let elapsed_ns = elapsed.as_nanos().max(1) as f64;
    CellStats {
        cpu_pct: (after.cpu_ns.saturating_sub(before.cpu_ns)) as f64 / elapsed_ns * 100.0,
        runqueue_ms_per_s: (after.runqueue_ns.saturating_sub(before.runqueue_ns)) as f64
            / elapsed_ns
            * 1000.0,
        rss_bytes: after.rss_bytes,
        elapsed_ms: elapsed.as_secs_f64() * 1000.0,
    }
}

#[cfg(all(not(test), target_os = "linux"))]
pub(crate) fn snapshot(pid: u32) -> Option<Snapshot> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    let fields: Vec<&str> = stat[close + 1..].split_whitespace().collect();
    // After `comm`: state is field 3, so utime/stime (14/15) are 11/12.
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    let runqueue_ns = fs::read_dir(format!("/proc/{pid}/task"))
        .ok()?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| fs::read_to_string(entry.path().join("schedstat")).ok())
        .filter_map(|text| {
            text.split_whitespace()
                .nth(1)
                .and_then(|value| value.parse::<u64>().ok())
        })
        .sum();
    let rss_bytes = fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                let value = line.strip_prefix("VmRSS:")?;
                let kib: u64 = value.split_whitespace().next()?.parse().ok()?;
                Some(kib.saturating_mul(1024))
            })
        })
        .unwrap_or(0);
    Some(Snapshot {
        // Linux USER_HZ is 100 in the environments Switchboard targets.
        cpu_ns: utime.saturating_add(stime).saturating_mul(10_000_000),
        runqueue_ns,
        rss_bytes,
    })
}

#[cfg(all(not(test), not(target_os = "linux")))]
pub(crate) fn snapshot(_pid: u32) -> Option<Snapshot> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knob_config_sets_only_the_requested_field() {
        let output = PathBuf::from("/tmp/perf.jsonl");
        let value: serde_json::Value =
            serde_json::from_slice(&config_json("threads", 4, &output).unwrap()).unwrap();
        assert_eq!(value["threads"], 4);
        assert_eq!(value["workers"], serde_json::Value::Null);
        assert_eq!(value["recording"], false);
        assert_eq!(value["output"], "/tmp/perf.jsonl");
    }

    #[test]
    fn knob_validation_rejects_unknown_and_zero() {
        assert!(validate_knob("nope").is_err());
        assert!(validate_value("threads", 0).is_err());
        assert!(validate_value("global_queue_interval", 0).is_ok());
        assert!(validate_value("actor_budget", 0).is_ok());
    }
}
