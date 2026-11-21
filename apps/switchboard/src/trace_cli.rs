//! `switchboard trace`: run the real client, keep a trace, show a report.

use std::fs;
#[cfg(not(test))]
use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::path::{Path, PathBuf};
#[cfg(not(test))]
use std::process::{Child, ChildStdin, Command, Stdio};
#[cfg(not(test))]
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
#[cfg(not(test))]
use serde::Deserialize;
use serde_json::json;

#[cfg(not(test))]
use crate::shell_cli::ProbeConfig;
use crate::trace_member;
#[cfg(not(test))]
use crate::trace_member::CellStats;

const USAGE: &str = "\
usage:
  switchboard trace <computer> [sweep options] [workload options]
  switchboard trace connect <computer> [--out PATH]
  switchboard trace exec <computer> [--out PATH] -- <program> [args...]
  switchboard trace workload <computer> [options]
  switchboard trace sweep <computer> [sweep options] [workload options]
  switchboard trace sweep [sweep options] --knob NAME=V1,V2 [workload options]

options:
  --out PATH                 HTML report path; the trace is PATH with a .jsonl
                             extension (default: <temp>/switchboard-trace.html)

sweep options:
  --mib LIST                 comma-separated MiB sizes (default 16,64,256)
  --repeat N                 repeats per size, interleaved (default 3)
  --knob NAME=V1,V2          restart a disposable local member for each value
                             and group the sweep by it (omit <computer>);
                             NAME is one of workers, threads, idle_poll_us,
                             actor_budget, ingress_budget, channel_buffer,
                             max_blocking_threads, event_interval,
                             global_queue_interval

workload options:
  --mib N                    single workload size in MiB (default 16)
  --direction down|up|both   default down
  --source file|zero|generator|paced   default file (down only)
  --block BYTES --gap-ms MS  paced source (down only)
  --label TEXT               label stored in trace metadata
  --probe                    run a control probe alongside the workload

The default is a size sweep: 16,64,256 MiB, interleaved over 3 repeats.
Choose sizes giving several seconds of transfer, excluding probe sleeps;
sizes are fixed, not adaptive. Rates are MiB/s, not megabits/s.
Use explicit sweep for computers named connect, exec, workload, sweep, or probe.
workload uses POSIX sh, yes, head, wc, sleep, and cat on the remote host.";

const WORKLOAD_MIB: u64 = 16;
// Android has no `/tmp`; Termux and most POSIX environments provide `TMPDIR`.
// Keep this shell-expanded, and always run the reader through `sh`.
const WORKLOAD_PATH: &str = "\"${TMPDIR:-/tmp}/switchboard-trace-workload.txt\"";
const PROBE_PRE_SLEEP_MS: u64 = 3000;
const PROBE_POST_SLEEP_MS: u64 = 5000;
#[cfg(not(test))]
const REPORT_SCRIPT: &str = include_str!("../../../tools/trace-report.py");

#[cfg(not(test))]
#[derive(Deserialize)]
struct Event {
    t_ns: u64,
    dir: String,
    phase: String,
    #[serde(default)]
    bytes: usize,
}

#[cfg(not(test))]
#[derive(Default)]
struct Summary {
    duration_s: f64,
    stdout_bytes: u64,
    stdin_bytes: u64,
    frames: usize,
    input_frames: usize,
}

/// One traced client run. `workload` needs setup and measurement calls.
#[cfg(not(test))]
pub struct RunSpec {
    pub target: String,
    pub exec: Option<(String, Vec<String>)>,
    pub trace_path: Option<PathBuf>,
    pub discard_stdout: bool,
    pub input_bytes: Option<u64>,
    pub info: Option<String>,
    pub probe: Option<ProbeConfig>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Down,
    Up,
    Both,
}

impl Direction {
    #[cfg(not(test))]
    fn as_str(self) -> &'static str {
        match self {
            Self::Down => "down",
            Self::Up => "up",
            Self::Both => "both",
        }
    }

    fn sends(self) -> bool {
        matches!(self, Self::Up | Self::Both)
    }

    fn receives(self) -> bool {
        matches!(self, Self::Down | Self::Both)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    File,
    Zero,
    Generator,
    Paced,
}

impl Source {
    #[cfg(not(test))]
    fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Zero => "zero",
            Self::Generator => "generator",
            Self::Paced => "paced",
        }
    }
}

#[derive(Clone, Debug)]
struct WorkloadOptions {
    mib: u64,
    direction: Direction,
    source: Option<Source>,
    block: Option<u64>,
    gap_ms: Option<u64>,
    label: Option<String>,
    probe: bool,
    out: Option<PathBuf>,
}

impl WorkloadOptions {
    fn parse(args: &[String]) -> Result<Self> {
        let mut options = Self {
            mib: WORKLOAD_MIB,
            direction: Direction::Down,
            source: None,
            block: None,
            gap_ms: None,
            label: None,
            probe: false,
            out: None,
        };
        let mut index = 0;
        while index < args.len() {
            match args[index].as_str() {
                "--mib" => {
                    index += 1;
                    options.mib = args
                        .get(index)
                        .context("--mib needs a value")?
                        .parse()
                        .context("--mib expects a number")?;
                }
                "--direction" => {
                    index += 1;
                    options.direction = match args.get(index).map(String::as_str) {
                        Some("down") => Direction::Down,
                        Some("up") => Direction::Up,
                        Some("both") => Direction::Both,
                        Some(_) => bail!("--direction expects down, up, or both"),
                        None => bail!("--direction needs a value"),
                    };
                }
                "--source" => {
                    index += 1;
                    options.source = Some(match args.get(index).map(String::as_str) {
                        Some("file") => Source::File,
                        Some("zero") => Source::Zero,
                        Some("generator") => Source::Generator,
                        Some("paced") => Source::Paced,
                        Some(_) => bail!("--source expects file, zero, generator, or paced"),
                        None => bail!("--source needs a value"),
                    });
                }
                "--block" => {
                    index += 1;
                    options.block = Some(
                        args.get(index)
                            .context("--block needs a value")?
                            .parse()
                            .context("--block expects a byte count")?,
                    );
                }
                "--gap-ms" => {
                    index += 1;
                    options.gap_ms = Some(
                        args.get(index)
                            .context("--gap-ms needs a value")?
                            .parse()
                            .context("--gap-ms expects a number")?,
                    );
                }
                "--label" => {
                    index += 1;
                    options.label = Some(args.get(index).context("--label needs a value")?.clone());
                }
                "--out" => {
                    index += 1;
                    options.out = Some(PathBuf::from(
                        args.get(index).context("--out needs a value")?,
                    ));
                }
                "--probe" => options.probe = true,
                argument => bail!("unknown workload option {argument}\n\n{USAGE}"),
            }
            index += 1;
        }

        ensure!(options.mib > 0, "workload needs at least 1 MiB");
        if options.direction != Direction::Down {
            ensure!(
                options.source.is_none() && options.block.is_none() && options.gap_ms.is_none(),
                "--source, --block, and --gap-ms are download-only"
            );
        }
        if options.block.is_some() || options.gap_ms.is_some() {
            ensure!(
                options.direction == Direction::Down,
                "pacing is download-only"
            );
            ensure!(
                options.block.is_some() && options.gap_ms.is_some(),
                "pacing needs both --block and --gap-ms"
            );
            ensure!(
                options.source.is_none() || options.source == Some(Source::Paced),
                "pacing cannot be combined with another --source"
            );
            options.source = Some(Source::Paced);
        }
        if options.source == Some(Source::Paced) {
            let block = options.block.context("paced source needs --block")?;
            let gap_ms = options.gap_ms.context("paced source needs --gap-ms")?;
            ensure!(block > 0, "--block must be positive");
            ensure!(gap_ms > 0, "--gap-ms must be positive");
            let bytes = options
                .mib
                .checked_mul(1024 * 1024)
                .context("workload size overflow")?;
            ensure!(
                bytes % block == 0,
                "--mib size must be an exact multiple of --block"
            );
        }
        if options.direction == Direction::Down && options.source.is_none() {
            options.source = Some(Source::File);
        }
        Ok(options)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SweepMeta {
    group: String,
    mib: u64,
    repeat: u64,
    repeats: u64,
    order: u64,
    knob: Option<String>,
    knob_value: Option<u64>,
}

impl SweepMeta {
    fn json(&self) -> serde_json::Value {
        let mut value = json!({
            "group": self.group,
            "mib": self.mib,
            "size_bytes": self.mib.saturating_mul(1024 * 1024),
            "repeat": self.repeat,
            "repeats": self.repeats,
            "order": self.order,
        });
        if let Some(knob) = &self.knob {
            value["knob"] = json!(knob);
        }
        if let Some(knob_value) = self.knob_value {
            value["knob_value"] = json!(knob_value);
        }
        value
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct KnobSweep {
    name: String,
    values: Vec<u64>,
}

impl KnobSweep {
    fn parse(value: &str) -> Result<Self> {
        let (name, values) = value
            .split_once('=')
            .with_context(|| format!("expected --knob NAME=V1,V2, got {value}"))?;
        trace_member::validate_knob(name)?;
        let mut parsed = Vec::new();
        for part in values.split(',') {
            let part = part.trim();
            ensure!(!part.is_empty(), "--knob needs at least one value");
            let value: u64 = part.parse().context("--knob expects numbers")?;
            trace_member::validate_value(name, value)?;
            if !parsed.contains(&value) {
                parsed.push(value);
            }
        }
        ensure!(!parsed.is_empty(), "--knob needs at least one value");
        Ok(Self {
            name: name.to_owned(),
            values: parsed,
        })
    }
}

#[derive(Debug)]
struct SweepOptions {
    target: Option<String>,
    sizes: Vec<u64>,
    repeat: u64,
    workload: WorkloadOptions,
    knob: Option<KnobSweep>,
}

impl SweepOptions {
    fn parse(args: &[String]) -> Result<Self> {
        let (target, args) = match args.first() {
            Some(first) if !first.starts_with('-') => (Some(first.clone()), &args[1..]),
            _ => (None, args),
        };
        let mut sizes = None;
        let mut repeat = 3;
        let mut knob = None;
        let mut workload_args = Vec::new();
        let mut index = 0;
        while index < args.len() {
            match args[index].as_str() {
                "--mib" => {
                    index += 1;
                    let value = args.get(index).context("--mib needs a value")?;
                    sizes = Some(parse_sizes(value)?);
                }
                "--repeat" => {
                    index += 1;
                    repeat = args
                        .get(index)
                        .context("--repeat needs a value")?
                        .parse()
                        .context("--repeat expects a number")?;
                    ensure!(repeat > 0, "--repeat must be positive");
                }
                "--knob" => {
                    index += 1;
                    ensure!(knob.is_none(), "only one --knob axis is supported");
                    let value = args.get(index).context("--knob needs a value")?;
                    knob = Some(KnobSweep::parse(value)?);
                }
                argument => workload_args.push(argument.to_owned()),
            }
            index += 1;
        }
        let mut sizes = sizes.unwrap_or_else(|| vec![16, 64, 256]);
        sizes.sort_unstable();
        sizes.dedup();
        ensure!(!sizes.is_empty(), "sweep needs at least one size");
        // Parse every other workload flag once, with the first size pinned so
        // pacing validation has a concrete payload.
        workload_args.push("--mib".to_owned());
        workload_args.push(sizes[0].to_string());
        let workload = WorkloadOptions::parse(&workload_args)?;
        if let Some(block) = workload.block {
            for size in &sizes {
                let bytes = size
                    .checked_mul(1024 * 1024)
                    .context("workload size overflow")?;
                ensure!(
                    bytes % block == 0,
                    "sweep size {size} MiB must be an exact multiple of --block {block}"
                );
            }
        }
        Ok(Self {
            target,
            sizes,
            repeat,
            workload,
            knob,
        })
    }
}

fn parse_sizes(value: &str) -> Result<Vec<u64>> {
    let mut sizes = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        ensure!(!part.is_empty(), "--mib needs MiB sizes");
        let size: u64 = part.parse().context("--mib expects MiB sizes")?;
        ensure!(size > 0, "--mib sizes must be positive");
        sizes.push(size);
    }
    ensure!(!sizes.is_empty(), "--mib needs at least one size");
    Ok(sizes)
}

struct WorkloadPlan {
    bytes: u64,
    direction: Direction,
    source: Source,
    block: Option<u64>,
    gap_ms: Option<u64>,
    setup: Option<(String, Vec<String>)>,
    run: (String, Vec<String>),
    input_bytes: Option<u64>,
    expected_out: Option<u64>,
    expected_in: Option<u64>,
    pre_sleep_ms: u64,
    post_sleep_ms: u64,
}

#[cfg(not(test))]
pub fn run(args: Vec<String>, mut runner: impl FnMut(RunSpec) -> Result<i32>) -> Result<i32> {
/// Explicit commands stay reserved; any other non-option target starts a sweep.
fn sweep_args(args: &[String]) -> Option<&[String]> {
    match args.first().map(String::as_str) {
        Some("sweep") => Some(&args[1..]),
        Some("connect" | "exec" | "workload" | "probe") | None => None,
        Some(target) if target.starts_with('-') => None,
        Some(_) => Some(args),
    }
}

    if let Some(args) = sweep_args(&args) {
        let mut options = SweepOptions::parse(args)?;
        options.workload.metrics = metrics;
        return sweep(options, &mut runner);
    }
    match args.as_slice() {
        [] => {
            println!("{USAGE}");
            Ok(0)
        }
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{USAGE}");
            Ok(0)
        }
        [command, target, rest @ ..] if command == "probe" => {
            probe_child(target.clone(), rest, &mut runner)
        }
        [command, target, rest @ ..] if command == "connect" => {
            let out = parse_out(rest)?;
            traced(target.clone(), None, "connect", out, &mut runner)
        }
        [command, target, rest @ ..] if command == "exec" => {
            let Some(separator) = rest.iter().position(|argument| argument == "--") else {
                bail!("{USAGE}");
            };
            let out = parse_out(&rest[..separator])?;
            let Some(program) = rest.get(separator + 1) else {
                bail!("{USAGE}");
            };
            traced(
                target.clone(),
                Some((program.clone(), rest[separator + 2..].to_vec())),
                "exec",
                out,
                &mut runner,
            )
        }
        [command, target, rest @ ..] if command == "workload" => {
            let options = WorkloadOptions::parse(rest)?;
            workload(target.clone(), options, &mut runner)
        }
            let options = SweepOptions::parse(rest)?;
        _ => bail!("{USAGE}"),
    }
}

fn parse_out(args: &[String]) -> Result<Option<PathBuf>> {
    match args {
        [] => Ok(None),
        [flag, path] if flag == "--out" => Ok(Some(PathBuf::from(path))),
        _ => bail!("expected --out PATH\n\n{USAGE}"),
    }
}

fn output_paths(out: Option<PathBuf>) -> Result<(PathBuf, PathBuf)> {
    let report = out.unwrap_or_else(|| std::env::temp_dir().join("switchboard-trace.html"));
    let report = match report.extension().and_then(|value| value.to_str()) {
        None => report.with_extension("html"),
        Some("html" | "htm") => report,
        Some(_) => bail!("--out expects an .html path"),
    };
    let trace = report.with_extension("jsonl");
    if let Some(parent) = report.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("create report directory {}", parent.display()))?;
    }
    Ok((trace, report))
}

#[cfg(not(test))]
fn traced(
    target: String,
    exec: Option<(String, Vec<String>)>,
    mode: &str,
    out: Option<PathBuf>,
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
) -> Result<i32> {
    if std::io::stderr().is_terminal() {
        eprintln!("  trace · starting {target} {mode}");
    }
    let (trace, report) = output_paths(out)?;
    let info = session_info(&target, mode).to_string();
    let result = runner(RunSpec {
        target: target.clone(),
        exec,
        trace_path: Some(trace.clone()),
        discard_stdout: false,
        input_bytes: None,
        info: Some(info),
        probe: None,
    });
    if let Err(error) = finish_trace(&trace, &report, &target, mode) {
        eprintln!("switchboard trace: {error:#}");
    }
    result
}

#[cfg(not(test))]
fn probe_child(
    target: String,
    args: &[String],
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
) -> Result<i32> {
    let mut trace = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--trace" => {
                index += 1;
                trace = Some(PathBuf::from(
                    args.get(index).context("--trace needs a value")?,
                ));
            }
            argument => bail!("unknown probe option {argument}"),
        }
        index += 1;
    }
    runner(RunSpec {
        target,
        exec: None,
        trace_path: None,
        discard_stdout: true,
        input_bytes: None,
        info: None,
        probe: Some(ProbeConfig {
            trace_path: trace.context("trace probe needs --trace")?,
        }),
    })
}

fn plan_workload(options: &WorkloadOptions) -> Result<WorkloadPlan> {
    let bytes = options
        .mib
        .checked_mul(1024 * 1024)
        .context("workload size overflow")?;
    let direction = options.direction;
    let source = options.source.unwrap_or(Source::File);
    let pre_sleep_ms = if options.probe && direction == Direction::Down {
        PROBE_PRE_SLEEP_MS
    } else {
        0
    };
    let post_sleep_ms = if options.probe {
        PROBE_POST_SLEEP_MS
    } else {
        0
    };
    let sleep = if post_sleep_ms == 0 {
        String::new()
    } else {
        format!("; sleep {:.3}", post_sleep_ms as f64 / 1000.0)
    };
    let pre_sleep = if pre_sleep_ms == 0 {
        String::new()
    } else {
        format!("sleep {:.3}; ", pre_sleep_ms as f64 / 1000.0)
    };
    let (setup, run) = match direction {
        Direction::Down => match source {
            Source::File => (
                Some((
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!(
                            "yes 'switchboard deterministic workload line' | head -c {bytes} > {WORKLOAD_PATH}"
                        ),
                    ],
                )),
                (
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!("{pre_sleep}cat {WORKLOAD_PATH}{sleep}"),
                    ],
                ),
            ),
            Source::Zero => (
                None,
                (
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!("{pre_sleep}head -c {bytes} /dev/zero{sleep}"),
                    ],
                ),
            ),
            Source::Generator => (
                None,
                (
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!(
                            "{pre_sleep}yes 'switchboard deterministic workload line' | head -c {bytes}{sleep}"
                        ),
                    ],
                ),
            ),
            Source::Paced => {
                let block = options.block.context("paced source needs --block")?;
                let gap_ms = options.gap_ms.context("paced source needs --gap-ms")?;
                let count = bytes / block;
                let gap = gap_ms as f64 / 1000.0;
                (
                    None,
                    (
                        "sh".to_owned(),
                        vec![
                            "-c".to_owned(),
                            format!(
                                "{pre_sleep}i=0; while [ \"$i\" -lt {count} ]; do head -c {block} /dev/zero; sleep {gap:.3}; i=$((i+1)); done{sleep}"
                            ),
                        ],
                    ),
                )
            }
        },
        Direction::Up => (
            None,
            (
                "sh".to_owned(),
                vec![
                    "-c".to_owned(),
                    format!("n=$(wc -c); [ \"$n\" -eq {bytes} ]{sleep}"),
                ],
            ),
        ),
        Direction::Both => (
            None,
            if post_sleep_ms == 0 {
                ("cat".to_owned(), Vec::new())
            } else {
                (
                    "sh".to_owned(),
                    vec!["-c".to_owned(), format!("cat{sleep}")],
                )
            },
        ),
    };
    Ok(WorkloadPlan {
        bytes,
        direction,
        source,
        block: options.block,
        gap_ms: options.gap_ms,
        setup,
        run,
        input_bytes: direction.sends().then_some(bytes),
        expected_out: direction.receives().then_some(bytes),
        expected_in: direction.sends().then_some(bytes),
        pre_sleep_ms,
        post_sleep_ms,
    })
}

#[cfg(not(test))]
fn workload(
    target: String,
    options: WorkloadOptions,
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
) -> Result<i32> {
    let (trace, report) = output_paths(options.out.clone())?;
    run_workload(
        target,
        options,
        runner,
        WorkloadOutput {
            trace: &trace,
            report: Some(&report),
            sweep: None,
            quiet: false,
            meter: None,
        },
    )
    .map(|(code, _)| code)
}

/// Output paths and reporting options for one workload run.
#[cfg(not(test))]
struct WorkloadOutput<'a> {
    trace: &'a Path,
    report: Option<&'a Path>,
    sweep: Option<&'a SweepMeta>,
    quiet: bool,
    meter: Option<u32>,
}

#[cfg(not(test))]
fn run_workload(
    target: String,
    options: WorkloadOptions,
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
    output: WorkloadOutput<'_>,
) -> Result<(i32, Option<CellStats>)> {
    let plan = plan_workload(&options)?;
    if !output.quiet && std::io::stderr().is_terminal() {
        eprintln!(
            "  trace · preparing {} MiB · {} · {}",
            options.mib,
            plan.direction.as_str(),
            plan.source.as_str()
        );
    }
    if let Some((program, args)) = &plan.setup {
        let setup = runner(RunSpec {
            target: target.clone(),
            exec: Some((program.clone(), args.clone())),
            trace_path: None,
            discard_stdout: true,
            input_bytes: None,
            info: None,
            probe: None,
        })
        .context("remote workload setup failed")?;
        ensure!(
            setup == 0,
            "remote workload setup exited with status {setup}"
        );
    }

    let probe_trace = options
        .probe
        .then(|| output.trace.with_extension("probe.jsonl"));
    let probe = if let Some(path) = &probe_trace {
        Some(ProbeChild::start(&target, path)?)
    } else {
        None
    };
    if options.probe && !output.quiet && std::io::stderr().is_terminal() {
        eprintln!(
            "  trace · control ready · pre-roll {} · post-roll {}",
            human_duration(plan.pre_sleep_ms as f64 / 1000.0),
            human_duration(plan.post_sleep_ms as f64 / 1000.0)
        );
    }
    let info = workload_info(
        &target,
        &plan,
        options.label.as_deref(),
        probe_trace.as_deref(),
        output.sweep,
    );
    let before = output.meter.and_then(trace_member::snapshot);
    let started = Instant::now();
    let result = runner(RunSpec {
        target: target.clone(),
        exec: Some(plan.run.clone()),
        trace_path: Some(output.trace.to_path_buf()),
        discard_stdout: true,
        input_bytes: plan.input_bytes,
        info: Some(info),
        probe: None,
    });
    let elapsed = started.elapsed();
    let cell = match (before, output.meter.and_then(trace_member::snapshot)) {
        (Some(before), Some(after)) => Some(trace_member::cell_stats(before, after, elapsed)),
        _ => None,
    };
    if let Some(probe) = probe
        && let Err(error) = probe.stop()
    {
        eprintln!("switchboard trace: control probe stop failed: {error:#}");
    }
    if let Some(report) = output.report
        && let Err(error) = finish_trace(output.trace, report, &target, "workload")
    {
        eprintln!("switchboard trace: {error:#}");
    }
    let code = result?;
    let summary = summarize(output.trace).unwrap_or_default();
    let mut mismatch = false;
    if let Some(expected) = plan.expected_out
        && summary.stdout_bytes != expected
    {
        eprintln!(
            "switchboard trace: expected {expected} bytes out, received {}",
            summary.stdout_bytes
        );
        mismatch = true;
    }
    if let Some(expected) = plan.expected_in
        && summary.stdin_bytes != expected
    {
        eprintln!(
            "switchboard trace: expected {expected} bytes in, sent {}",
            summary.stdin_bytes
        );
        mismatch = true;
    }
    if mismatch {
        return Ok((if code == 0 { 1 } else { code }, cell));
    }
    Ok((code, cell))
}

fn sweep_trace_path(
    report: &Path,
    mib: u64,
    repeat: u64,
    repeats: u64,
    knob: Option<(&str, u64)>,
) -> PathBuf {
    let stem = report
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("switchboard-sweep");
    let tag = knob
        .map(|(name, value)| format!("-{name}-{value}"))
        .unwrap_or_default();
    report.with_file_name(format!("{stem}{tag}-{mib}MiB-r{repeat}of{repeats}.jsonl"))
}

fn sweep_runs(
    report: &Path,
    sizes: &[u64],
    repeats: u64,
    group: &str,
    knob: Option<(&str, u64)>,
) -> Vec<(PathBuf, SweepMeta)> {
    let mut runs = Vec::with_capacity(sizes.len().saturating_mul(repeats as usize));
    let mut order = 0;
    for repeat in 1..=repeats {
        for size in sizes {
            order += 1;
            runs.push((
                sweep_trace_path(report, *size, repeat, repeats, knob),
                SweepMeta {
                    group: group.to_owned(),
                    mib: *size,
                    repeat,
                    repeats,
                    order,
                    knob: knob.map(|(name, _)| name.to_owned()),
                    knob_value: knob.map(|(_, value)| value),
                },
            ));
        }
    }
    runs
}

#[cfg(not(test))]
fn wait_for_member(target: &str, runner: &mut impl FnMut(RunSpec) -> Result<i32>) -> Result<()> {
    let deadline = Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let result = runner(RunSpec {
            target: target.to_owned(),
            exec: Some((
                "/bin/sh".to_owned(),
                vec!["-c".to_owned(), "exit 0".to_owned()],
            )),
            trace_path: None,
            discard_stdout: true,
            input_bytes: None,
            info: None,
            probe: None,
        });
        if matches!(&result, Ok(0)) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let last = match result {
                Ok(code) => format!("exit {code}"),
                Err(error) => format!("{error:#}"),
            };
            bail!("disposable member {target} did not become reachable: {last}");
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}

#[cfg(not(test))]
fn write_cell(trace: &Path, cell: &CellStats) -> Result<()> {
    let path = trace.with_extension("cell.json");
    fs::write(&path, serde_json::to_vec(cell)?).with_context(|| format!("write {}", path.display()))
}

#[cfg(not(test))]
fn sweep(options: SweepOptions, runner: &mut impl FnMut(RunSpec) -> Result<i32>) -> Result<i32> {
    let report = options
        .workload
        .out
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("switchboard-sweep.html"));
    let (_, report) = output_paths(Some(report))?;
    let target = match (&options.knob, options.target.clone()) {
        (Some(_), Some(_)) => {
            bail!("--knob starts a disposable local member; omit <computer>")
        }
        (Some(_), None) => None,
        (None, Some(target)) => Some(target),
        (None, None) => bail!("sweep needs <computer> or --knob NAME=V1,V2"),
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let group = format!("sweep-{now}-{}", std::process::id());
    let mut traces = Vec::new();
    let mut index = 0usize;
    if let Some(knob) = &options.knob {
        let root = report.with_extension("members");
        if root.exists() {
            fs::remove_dir_all(&root)
                .with_context(|| format!("clear old member fixtures {}", root.display()))?;
        }
        fs::create_dir_all(&root).with_context(|| format!("create {}", root.display()))?;
        let total = knob
            .values
            .len()
            .saturating_mul(options.sizes.len())
            .saturating_mul(options.repeat as usize);
        for value in &knob.values {
            let dir = root.join(format!("{}-{value}", knob.name));
            let member = trace_member::Member::start(&knob.name, *value, &dir)?;
            wait_for_member(member.key(), runner)?;
            let runs = sweep_runs(
                &report,
                &options.sizes,
                options.repeat,
                &group,
                Some((&knob.name, *value)),
            );
            for (trace, meta) in runs {
                index += 1;
                let size = meta.mib;
                let repeat = meta.repeat;
                let mut run = options.workload.clone();
                run.mib = size;
                run.label = Some(format!("{}={value} · {size} MiB r{repeat}", knob.name));
                if std::io::stderr().is_terminal() {
                    eprintln!(
                        "  trace · sweep {index}/{total} · {}={value} · {size} MiB · repeat {repeat}/{}",
                        knob.name, options.repeat
                    );
                }
                let (code, cell) = run_workload(
                    member.key().to_owned(),
                    run,
                    runner,
                    WorkloadOutput {
                        trace: &trace,
                        report: None,
                        sweep: Some(&meta),
                        quiet: true,
                        meter: Some(member.pid()),
                    },
                )?;
                ensure!(
                    code == 0,
                    "sweep run {}={value} {size} MiB repeat {repeat} exited with {code}",
                    knob.name
                );
                if let Some(cell) = cell {
                    write_cell(&trace, &cell)?;
                }
                traces.push(trace);
            }
            member.finish()?;
        }
        if let Err(error) = fs::remove_dir_all(&root) {
            eprintln!(
                "switchboard trace: could not remove {}: {error}",
                root.display()
            );
        }
    } else {
        let target = target.expect("target checked above");
        let runs = sweep_runs(&report, &options.sizes, options.repeat, &group, None);
        let total = runs.len();
        for (trace, meta) in runs {
            index += 1;
            let size = meta.mib;
            let repeat = meta.repeat;
            let mut run = options.workload.clone();
            run.mib = size;
            run.label = Some(match &options.workload.label {
                Some(label) => format!("{label} · {size} MiB r{repeat}"),
                None => format!("{size} MiB r{repeat}"),
            });
            if std::io::stderr().is_terminal() {
                eprintln!(
                    "  trace · sweep {index}/{total} · {size} MiB · repeat {repeat}/{}",
                    options.repeat
                );
            }
            let (code, _) = run_workload(
                target.clone(),
                run,
                runner,
                WorkloadOutput {
                    trace: &trace,
                    report: None,
                    sweep: Some(&meta),
                    quiet: true,
                    meter: None,
                },
            )?;
            ensure!(
                code == 0,
                "sweep run {size} MiB repeat {repeat} exited with {code}"
            );
            traces.push(trace);
        }
    }
    let text = generate_report(&traces, &report)?;
    print!("{text}");
    println!("report: {}", report.display());
    Ok(0)
}

#[cfg(not(test))]
fn workload_info(
    target: &str,
    plan: &WorkloadPlan,
    label: Option<&str>,
    control_trace: Option<&Path>,
    sweep: Option<&SweepMeta>,
) -> String {
    let pacing = match (plan.block, plan.gap_ms) {
        (Some(block), Some(gap_ms)) => json!({"block": block, "gap_ms": gap_ms}),
        _ => serde_json::Value::Null,
    };
    let source = match plan.direction {
        Direction::Up => "local",
        Direction::Both => "echo",
        Direction::Down => plan.source.as_str(),
    };
    json!({
        "v": 1,
        "role": "workload",
        "target": target,
        "mode": "workload",
        "client_build": crate::shell_cli::client_build(),
        "direction": plan.direction.as_str(),
        "source": source,
        "pacing": pacing,
        "bytes": plan.bytes,
        "expected_out": plan.expected_out,
        "expected_in": plan.expected_in,
        "label": label,
        "control_trace": control_trace.map(|path| path.to_string_lossy().into_owned()),
        "pre_sleep_ms": plan.pre_sleep_ms,
        "post_sleep_ms": plan.post_sleep_ms,
        "sweep": sweep.map(SweepMeta::json),
    })
    .to_string()
}

#[cfg(not(test))]
fn session_info(target: &str, mode: &str) -> serde_json::Value {
    json!({
        "v": 1,
        "role": "session",
        "target": target,
        "mode": mode,
        "client_build": crate::shell_cli::client_build(),
    })
}

#[cfg(not(test))]
fn finish_trace(trace: &Path, report: &Path, target: &str, mode: &str) -> Result<()> {
    let nonempty = fs::metadata(trace)
        .map(|meta| meta.len() > 0)
        .unwrap_or(false);
    if !nonempty {
        bail!("no trace was written to {}", trace.display());
    }
    let traces = [trace.to_path_buf()];
    match generate_report(&traces, report) {
        Ok(text) => {
            print!("{text}");
            println!("report: {}", report.display());
        }
        Err(error) => {
            let summary = summarize(trace).unwrap_or_default();
            println!(
                "{target} {mode} · {} · {} out · {} in · {} frames",
                human_duration(summary.duration_s),
                human_bytes(summary.stdout_bytes),
                human_bytes(summary.stdin_bytes),
                summary.frames + summary.input_frames
            );
            println!("trace:  {}", trace.display());
            eprintln!("switchboard trace: {error:#}");
        }
    }
    Ok(())
}

#[cfg(not(test))]
fn summarize(path: &Path) -> Result<Summary> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut first = None;
    let mut last = None;
    let mut summary = Summary::default();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let event: Event =
            serde_json::from_str(line).with_context(|| format!("parse {}", path.display()))?;
        first.get_or_insert(event.t_ns);
        last = Some(event.t_ns);
        if event.dir == "in" && event.phase == "sent" && event.bytes > 0 {
            summary.stdin_bytes += event.bytes as u64;
            summary.input_frames += 1;
        } else if event.dir == "out" && event.phase == "recv" && event.bytes > 0 {
            summary.frames += 1;
            summary.stdout_bytes += event.bytes as u64;
        }
    }
    summary.duration_s = first
        .zip(last)
        .map_or(0.0, |(first, last)| (last - first) as f64 / 1e9);
    Ok(summary)
}

#[cfg(not(test))]
fn human_duration(seconds: f64) -> String {
    if seconds < 1.0 {
        format!("{:.0}ms", seconds * 1000.0)
    } else if seconds < 60.0 {
        format!("{seconds:.1}s")
    } else {
        format!("{}m{:.0}s", (seconds / 60.0).floor(), seconds % 60.0)
    }
}

#[cfg(not(test))]
fn human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    let value = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if value < KIB * KIB {
        format!("{:.1} KiB", value / KIB)
    } else if value < KIB * KIB * KIB {
        format!("{:.1} MiB", value / (KIB * KIB))
    } else {
        format!("{:.2} GiB", value / (KIB * KIB * KIB))
    }
}

#[cfg(not(test))]
fn generate_report(traces: &[PathBuf], report: &Path) -> Result<String> {
    let mut last_error = String::new();
    for program in ["python3", "python"] {
        let mut command = Command::new(program);
        command
            .arg("-c")
            .arg(REPORT_SCRIPT)
            .arg("--out")
            .arg(report);
        for trace in traces {
            command.arg(trace);
        }
        match swactor_process::command_output(&mut command) {
            Ok(output) if output.status.success() => {
                return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
            }
            Ok(output) => {
                last_error = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            }
            Err(error) => last_error = error.to_string(),
        }
    }
    bail!("report generator failed: {last_error}");
}

#[cfg(not(test))]
struct ProbeChild {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    stopped: bool,
}

#[cfg(not(test))]
impl ProbeChild {
    fn start(target: &str, trace: &Path) -> Result<Self> {
        let executable = std::env::current_exe().context("resolve switchboard executable")?;
        let mut command = Command::new(executable);
        command
            .arg("trace")
            .arg("probe")
            .arg(target)
            .arg("--trace")
            .arg(trace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child =
            swactor_process::command_spawn(&mut command).context("start control probe")?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().context("control probe stdout")?;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let read = reader.read_line(&mut line).context("read control probe")?;
        if read == 0 || line.trim() != "ready" {
            let _ = swactor_process::child_kill(&mut child);
            let _ = swactor_process::child_wait(&mut child);
            bail!("control probe did not become ready");
        }
        Ok(Self {
            child: Some(child),
            stdin,
            stopped: false,
        })
    }

    fn stop(mut self) -> Result<()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"stop\n");
            let _ = stdin.flush();
        }
        let Some(mut child) = self.child.take() else {
            self.stopped = true;
            return Ok(());
        };
        let status = swactor_process::child_wait(&mut child).context("wait for control probe")?;
        self.stopped = true;
        if !status.success() {
            bail!("control probe exited with {status}");
        }
        Ok(())
    }
}

#[cfg(not(test))]
impl Drop for ProbeChild {
    fn drop(&mut self) {
        if self.stopped {
            return;
        }
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = swactor_process::child_kill(&mut child);
            let _ = swactor_process::child_wait(&mut child);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn size_list_rejects_empty_zero_and_garbage() {
        assert_eq!(parse_sizes(" 1, 4 ,16 ").unwrap(), vec![1, 4, 16]);
        assert!(parse_sizes("").is_err());
        assert!(parse_sizes("1,,4").is_err());
        assert!(parse_sizes("0").is_err());
        assert!(parse_sizes("1,four").is_err());
    }

    #[test]
    fn report_and_trace_paths_share_a_stem() {
        let directory = std::env::temp_dir().join(format!(
            "switchboard-trace-test-{}-paths",
            std::process::id()
        ));
        let (trace, report) = output_paths(Some(directory.join("bench"))).unwrap();
        assert_eq!(report, directory.join("bench.html"));
        assert_eq!(trace, directory.join("bench.jsonl"));
        assert!(directory.exists());
        fs::remove_dir_all(&directory).unwrap();

        let (trace, report) = output_paths(None).unwrap();
        assert_eq!(
            report.file_name().and_then(|value| value.to_str()),
            Some("switchboard-trace.html")
        );
        assert_eq!(
            trace.file_name().and_then(|value| value.to_str()),
            Some("switchboard-trace.jsonl")
        );
    }

    #[test]
    fn output_path_rejects_non_html_and_honors_htm() {
        assert!(output_paths(Some(PathBuf::from("report.txt"))).is_err());
        let report = std::env::temp_dir().join("report.htm");
        let (trace, actual) = output_paths(Some(report.clone())).unwrap();
        assert_eq!(actual, report);
        assert_eq!(trace, report.with_extension("jsonl"));
    }

    #[test]
    fn client_output_flag_is_only_out_path() {
        assert_eq!(parse_out(&[]).unwrap(), None);
        assert_eq!(
            parse_out(&args(&["--out", "report.html"])).unwrap(),
            Some(PathBuf::from("report.html"))
        );
        assert!(parse_out(&args(&["--out"])).is_err());
        assert!(parse_out(&args(&["--other", "x"])).is_err());
    }

    #[test]
    fn sweep_options_sort_and_deduplicate_sizes() {
        let options = SweepOptions::parse(&args(&[
            "operator", "--mib", "16,1,4,4", "--repeat", "2", "--source", "zero",
        ]))
        .unwrap();
        assert_eq!(options.target.as_deref(), Some("operator"));
        assert_eq!(options.sizes, vec![1, 4, 16]);
        assert_eq!(options.repeat, 2);
        assert_eq!(options.workload.mib, 1);
        assert_eq!(options.workload.source, Some(Source::Zero));
    }

    #[test]
    fn sweep_options_default_to_sixteen_sixty_four_two_fifty_six_thrice() {
        let options = SweepOptions::parse(&[]).unwrap();
        assert_eq!(options.target, None);
        assert_eq!(options.sizes, vec![16, 64, 256]);
        assert_eq!(options.repeat, 3);
        assert_eq!(options.workload.mib, 16);
    }

    #[test]
    fn shorthand_and_explicit_sweep_use_the_same_options() {
        let shorthand = args(&[
            "host", "--mib", "64,16", "--repeat", "2", "--direction", "up",
        ]);
        let explicit = args(&[
            "sweep", "host", "--mib", "64,16", "--repeat", "2", "--direction", "up",
        ]);
        assert_eq!(sweep_args(&shorthand), sweep_args(&explicit));
        let options = SweepOptions::parse(sweep_args(&shorthand).unwrap()).unwrap();
        assert_eq!(options.target.as_deref(), Some("host"));
        assert_eq!(options.sizes, vec![16, 64]);
        assert_eq!(options.repeat, 2);
        assert_eq!(options.workload.direction, Direction::Up);
        assert_eq!(options.workload.source, None);
    }

    #[test]
    fn default_target_dispatch_runs_nine_interleaved_transfers() {
        let values = args(&["host"]);
        let options = SweepOptions::parse(sweep_args(&values).unwrap()).unwrap();
        let runs = sweep_runs(
            Path::new("/tmp/sweep.html"),
            &options.sizes,
            options.repeat,
            "g",
        );
        let sizes: Vec<_> = runs
            .iter()
            .map(|(_, meta)| (meta.mib, meta.repeat))
            .collect();
        assert_eq!(
            sizes,
            vec![
                (16, 1), (64, 1), (256, 1),
                (16, 2), (64, 2), (256, 2),
                (16, 3), (64, 3), (256, 3),
            ]
        );
        assert_eq!(WorkloadOptions::parse(&[]).unwrap().mib, 16);
    }

    #[test]
    fn shorthand_preserves_explicit_commands_and_rejects_option_targets() {
        for command in [
            "connect", "exec", "workload", "probe", "--help", "-h", "--bogus",
        ] {
            assert!(sweep_args(&args(&[command])).is_none());
            assert!(sweep_args(&args(&[command, "host"])).is_none());
        }
        assert!(sweep_args(&[]).is_none());
        let values = args(&["sweep", "connect"]);
        let options = SweepOptions::parse(sweep_args(&values).unwrap()).unwrap();
        assert_eq!(options.target.as_deref(), Some("connect"));
    }

    #[test]
    fn sweep_options_validate_repeat_and_pacing() {
        assert!(SweepOptions::parse(&args(&["--repeat", "0"])).is_err());
        let error = SweepOptions::parse(&args(&[
            "--mib", "2,3", "--source", "paced", "--block", "2097152", "--gap-ms", "10",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("exact multiple"), "{error:#}");
    }

    #[test]
    fn sweep_runs_are_repeat_major_and_order_numbered() {
        let runs = sweep_runs(Path::new("/tmp/bench.html"), &[1, 4], 2, "group", None);
        assert_eq!(runs.len(), 4);
        assert_eq!(runs[0].0, PathBuf::from("/tmp/bench-1MiB-r1of2.jsonl"));
        assert_eq!(runs[1].0, PathBuf::from("/tmp/bench-4MiB-r1of2.jsonl"));
        assert_eq!(runs[2].0, PathBuf::from("/tmp/bench-1MiB-r2of2.jsonl"));
        assert_eq!(
            runs[1].1,
            SweepMeta {
                group: "group".to_owned(),
                mib: 4,
                repeat: 1,
                repeats: 2,
                order: 2,
                knob: None,
                knob_value: None,
            }
        );
        assert_eq!(runs[3].1.order, 4);
    }

    #[test]
    fn sweep_metadata_serializes_size_and_repeat() {
        let meta = SweepMeta {
            group: "g".to_owned(),
            mib: 4,
            repeat: 2,
            repeats: 3,
            order: 5,
            knob: None,
            knob_value: None,
        };
        let value = meta.json();
        assert_eq!(value["group"], "g");
        assert_eq!(value["mib"], 4);
        assert_eq!(value["size_bytes"], 4 * 1024 * 1024);
        assert_eq!(value["repeat"], 2);
        assert_eq!(value["repeats"], 3);
        assert_eq!(value["order"], 5);
    }

    #[test]
    fn knob_sweep_parses_values_and_rejects_bad_names() {
        let options = SweepOptions::parse(&args(&["--knob", "threads=1,2,2,4"])).unwrap();
        assert_eq!(
            options.knob,
            Some(KnobSweep {
                name: "threads".to_owned(),
                values: vec![1, 2, 4],
            })
        );
        assert!(SweepOptions::parse(&args(&["--knob", "nope=1"])).is_err());
        assert!(SweepOptions::parse(&args(&["--knob", "threads=0"])).is_err());
        assert!(SweepOptions::parse(&args(&["--knob", "threads="])).is_err());
        assert!(
            SweepOptions::parse(&args(&["--knob", "threads=1", "--knob", "workers=2"])).is_err()
        );
    }

    #[test]
    fn knob_runs_tag_trace_files_and_metadata() {
        let runs = sweep_runs(
            Path::new("/tmp/bench.html"),
            &[4],
            1,
            "group",
            Some(("threads", 2)),
        );
        assert_eq!(
            runs[0].0,
            PathBuf::from("/tmp/bench-threads-2-4MiB-r1of1.jsonl")
        );
        let value = runs[0].1.json();
        assert_eq!(value["knob"], "threads");
        assert_eq!(value["knob_value"], 2);
    }

    #[test]
    fn workload_plan_separates_down_up_and_echo_streams() {
        let down = plan_workload(
            &WorkloadOptions::parse(&args(&["--mib", "2", "--source", "zero"])).unwrap(),
        )
        .unwrap();
        assert_eq!(down.bytes, 2 * 1024 * 1024);
        assert_eq!(down.direction, Direction::Down);
        assert_eq!(down.block, None);
        assert_eq!(down.gap_ms, None);
        assert_eq!(down.expected_out, Some(2 * 1024 * 1024));
        assert_eq!(down.expected_in, None);
        assert_eq!(down.input_bytes, None);
        assert!(down.setup.is_none());
        assert!(down.run.1[1].contains("head -c 2097152 /dev/zero"));

        let up = plan_workload(
            &WorkloadOptions::parse(&args(&["--mib", "2", "--direction", "up"])).unwrap(),
        )
        .unwrap();
        assert_eq!(up.expected_out, None);
        assert_eq!(up.expected_in, Some(2 * 1024 * 1024));
        assert_eq!(up.input_bytes, Some(2 * 1024 * 1024));
        assert!(up.run.1[1].contains("wc -c"));

        let both = plan_workload(
            &WorkloadOptions::parse(&args(&["--mib", "2", "--direction", "both"])).unwrap(),
        )
        .unwrap();
        assert_eq!(both.expected_out, Some(2 * 1024 * 1024));
        assert_eq!(both.expected_in, Some(2 * 1024 * 1024));
        assert_eq!(both.run.0, "cat");
    }

    #[test]
    fn workload_plan_uses_a_generated_file_for_the_file_source() {
        let plan = plan_workload(
            &WorkloadOptions::parse(&args(&["--mib", "2", "--source", "file"])).unwrap(),
        )
        .unwrap();
        let (program, args) = plan.setup.unwrap();
        assert_eq!(program, "sh");
        assert!(args[1].contains("head -c 2097152"));
        assert!(args[1].contains("${TMPDIR:-/tmp}/switchboard-trace-workload.txt"));
        assert_eq!(plan.run.0, "sh");
        assert!(plan.run.1[1].contains("cat \"${TMPDIR:-/tmp}/switchboard-trace-workload.txt\""));
    }

    #[test]
    fn workload_plan_applies_pacing_and_probe_rolls() {
        let paced = plan_workload(
            &WorkloadOptions::parse(&args(&[
                "--mib", "1", "--source", "paced", "--block", "65536", "--gap-ms", "10",
            ]))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(paced.source, Source::Paced);
        assert_eq!(paced.block, Some(65536));
        assert_eq!(paced.gap_ms, Some(10));
        assert!(paced.setup.is_none());
        assert!(paced.run.1[1].contains("sleep 0.010"));

        let probe = plan_workload(
            &WorkloadOptions::parse(&args(&["--mib", "1", "--source", "zero", "--probe"])).unwrap(),
        )
        .unwrap();
        assert_eq!(probe.pre_sleep_ms, 3000);
        assert_eq!(probe.post_sleep_ms, 5000);
        assert!(probe.run.1[1].contains("sleep 3.000"));
        assert!(probe.run.1[1].contains("sleep 5.000"));
    }

    #[test]
    fn workload_and_sweep_reject_incompatible_options() {
        assert!(WorkloadOptions::parse(&args(&["--direction", "up", "--source", "zero"])).is_err());
        assert!(WorkloadOptions::parse(&args(&["--mib", "1", "--block", "65536"])).is_err());
        assert!(WorkloadOptions::parse(&args(&["--mib", "0"])).is_err());
        assert!(WorkloadOptions::parse(&args(&["--source", "paced"])).is_err());
        assert!(WorkloadOptions::parse(&args(&["--bogus"])).is_err());
        assert!(SweepOptions::parse(&args(&["--bogus"])).is_err());
    }
}
