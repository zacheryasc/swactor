//! `switchboard trace`: run the real client, keep a trace, show a report.

use std::fs;
#[cfg(not(test))]
use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(not(test))]
use std::process::{Child, ChildStdin, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use serde_json::json;

#[cfg(not(test))]
use crate::shell_cli::ProbeConfig;

const USAGE: &str = "\
usage:
  switchboard trace <computer> [sweep options] [workload options]
  switchboard trace connect <computer> [--out PATH]
  switchboard trace exec <computer> [--out PATH] -- <program> [args...]
  switchboard trace workload <computer> [options]
  switchboard trace sweep <computer> [sweep options] [workload options]

options:
  --out PATH                 HTML report path; the trace is PATH with a .jsonl
                             extension (default root: target/trace/)
  --metrics off|basic|detailed  instrumentation level (default: detailed)

trace exec preserves redirected stdout and stderr and returns the remote exit code.
On success the report path is shown only if stderr is a terminal; use --out in scripts.

sweep options:
  --mib LIST                 comma-separated MiB sizes (default 16,64,256)
  --repeat N                 repeats per size, interleaved (default 3)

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
fn run_id() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "{:032x}",
        time ^ ((std::process::id() as u128) << 64)
            ^ NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as u128
    )
}

/// Only this directory's files are removed on abort; final paths are never overwritten.
struct Artifacts {
    staging: PathBuf,
    destination: PathBuf,
}

impl Artifacts {
    fn new(path: &Path) -> Result<Self> {
        let destination = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        fs::create_dir_all(&destination)?;
        ensure!(
            !path.exists(),
            "artifact already exists: {}",
            path.display()
        );
        let staging = destination.join(format!(".staging-{}", run_id()));
        fs::create_dir(&staging)?;
        Ok(Self {
            staging,
            destination,
        })
    }

    fn path(&self, final_path: &Path) -> Result<PathBuf> {
        Ok(self.staging.join(
            final_path
                .file_name()
                .context("artifact needs a filename")?,
        ))
    }

    fn publish(self) -> Result<()> {
        let mut paths = fs::read_dir(&self.staging)?
            .map(|entry| entry.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        // Sidecars/probe/report precede the main trace completion marker.
        paths.sort_by_key(|p| {
            (
                p.extension().is_some_and(|e| e == "jsonl")
                    && !p.to_string_lossy().ends_with(".probe.jsonl"),
                p.clone(),
            )
        });
        let mut published = Vec::new();
        for source in paths {
            let destination = self
                .destination
                .join(source.file_name().context("artifact filename")?);
            // Same-filesystem hard linking provides atomic no-clobber publication.
            if let Err(error) = fs::hard_link(&source, &destination) {
                for path in published {
                    let _ = fs::remove_file(path);
                }
                return Err(error).with_context(|| format!("publish {}", destination.display()));
            }
            published.push(destination);
        }
        Ok(())
    }
}

impl Drop for Artifacts {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.staging) {
            eprintln!("remove staging {}: {error}", self.staging.display());
        }
    }
}
const PROBE_PRE_SLEEP_MS: u64 = 3000;
const PROBE_POST_SLEEP_MS: u64 = 5000;
const REPORT_SCRIPT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/trace-report.py.zst"));
const REPORT_SCRIPT_LEN: usize = include_bytes!("../../../tools/trace-report.py").len();

#[cfg(not(test))]
#[derive(Default)]
struct Summary {
    stdout_bytes: u64,
    stdin_bytes: u64,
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
    pub metrics: Option<swactor::stats::MetricsLevel>,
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
    #[cfg(not(test))]
    metrics: Option<swactor::stats::MetricsLevel>,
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
            #[cfg(not(test))]
            metrics: None,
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
}

impl SweepMeta {
    fn json(&self) -> serde_json::Value {
        json!({
            "group": self.group,
            "mib": self.mib,
            "size_bytes": self.mib.saturating_mul(1024 * 1024),
            "repeat": self.repeat,
            "repeats": self.repeats,
            "order": self.order,
        })
    }
}

#[derive(Debug)]
struct SweepOptions {
    target: Option<String>,
    sizes: Vec<u64>,
    repeat: u64,
    workload: WorkloadOptions,
}

impl SweepOptions {
    fn parse(args: &[String]) -> Result<Self> {
        let (target, args) = match args.first() {
            Some(first) if !first.starts_with('-') => (Some(first.clone()), &args[1..]),
            _ => (None, args),
        };
        let mut sizes = None;
        let mut repeat = 3;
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
    #[cfg(not(test))]
    cleanup: Option<String>,
}

#[cfg(not(test))]
pub fn run(mut args: Vec<String>, mut runner: impl FnMut(RunSpec) -> Result<i32>) -> Result<i32> {
    let metrics = extract_metrics(&mut args)?;
    run_inner(args, metrics, |mut spec| {
        spec.metrics = metrics;
        runner(spec)
    })
}

fn extract_metrics(args: &mut Vec<String>) -> Result<Option<swactor::stats::MetricsLevel>> {
    let mut result = None;
    let mut index = 0;
    while index < args.len() && args[index] != "--" {
        if args[index] != "--metrics" {
            index += 1;
            continue;
        }
        ensure!(result.is_none(), "--metrics specified twice");
        result = Some(match args.get(index + 1).map(String::as_str) {
            Some("off") => swactor::stats::MetricsLevel::Off,
            Some("basic") => swactor::stats::MetricsLevel::Basic,
            Some("detailed") => swactor::stats::MetricsLevel::Detailed,
            _ => bail!("--metrics expects off, basic, or detailed"),
        });
        args.drain(index..index + 2);
    }
    Ok(result)
}

/// Explicit commands stay reserved; any other non-option target starts a sweep.
fn sweep_args(args: &[String]) -> Option<&[String]> {
    match args.first().map(String::as_str) {
        Some("sweep") => Some(&args[1..]),
        Some("connect" | "exec" | "workload" | "probe") | None => None,
        Some(target) if target.starts_with('-') => None,
        Some(_) => Some(args),
    }
}

#[cfg(not(test))]
fn run_inner(
    args: Vec<String>,
    metrics: Option<swactor::stats::MetricsLevel>,
    mut runner: impl FnMut(RunSpec) -> Result<i32>,
) -> Result<i32> {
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
            traced(target.clone(), None, out, &mut runner)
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
                out,
                &mut runner,
            )
        }
        [command, target, rest @ ..] if command == "workload" => {
            let mut options = WorkloadOptions::parse(rest)?;
            options.metrics = metrics;
            workload(target.clone(), options, &mut runner)
        }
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
    let report = out.unwrap_or_else(|| {
        std::env::var_os("SWITCHBOARD_TRACE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("target/trace"))
            .join(run_id())
            .join("switchboard-trace.html")
    });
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
    out: Option<PathBuf>,
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
) -> Result<i32> {
    let is_exec = exec.is_some();
    let mode = if is_exec { "exec" } else { "connect" };
    if std::io::stderr().is_terminal() {
        eprintln!("  trace · starting {target} {mode}");
    }
    let (trace, report) = output_paths(out)?;
    let artifacts = Artifacts::new(&trace)?;
    let staged = artifacts.path(&trace)?;
    let info = session_info(&target, mode).to_string();
    let code = runner(RunSpec {
        target,
        exec,
        trace_path: Some(staged.clone()),
        discard_stdout: false,
        input_bytes: None,
        info: Some(info),
        probe: None,
        metrics: None,
    })?;
    if code != 0 {
        return Ok(code);
    }
    summarize(&staged)?;
    let text = generate_report(&[staged], &artifacts.path(&report)?)?;
    artifacts.publish()?;
    if is_exec {
        if std::io::stderr().is_terminal() {
            eprintln!("report: {}", report.display());
        }
    } else {
        print!("{text}");
        println!("report: {}", report.display());
    }
    Ok(code)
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
        metrics: None,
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
    let payload = format!("\"${{TMPDIR:-/tmp}}/switchboard-trace-{}.txt\"", run_id());
    let (setup, run) = match direction {
        Direction::Down => match source {
            Source::File => (
                Some((
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!(
                            "set -C; yes 'switchboard deterministic workload line' | head -c {bytes} > {payload}"
                        ),
                    ],
                )),
                (
                    "sh".to_owned(),
                    vec![
                        "-c".to_owned(),
                        format!(
                            "trap 'rm -f {payload}' EXIT HUP INT TERM; {pre_sleep}cat {payload}{sleep}"
                        ),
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
        #[cfg(not(test))]
        cleanup: (direction == Direction::Down && source == Source::File)
            .then(|| format!("rm -f {payload}")),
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
        },
    )
}

/// Output paths and reporting options for one workload run.
#[cfg(not(test))]
struct WorkloadOutput<'a> {
    trace: &'a Path,
    report: Option<&'a Path>,
    sweep: Option<&'a SweepMeta>,
}

#[cfg(not(test))]
fn run_workload(
    target: String,
    options: WorkloadOptions,
    runner: &mut impl FnMut(RunSpec) -> Result<i32>,
    output: WorkloadOutput<'_>,
) -> Result<i32> {
    let plan = plan_workload(&options)?;
    let artifacts = Artifacts::new(output.trace)?;
    let trace = artifacts.path(output.trace)?;
    let result = (|| -> Result<i32> {
        if let Some((program, args)) = &plan.setup {
            let code = runner(RunSpec {
                target: target.clone(),
                exec: Some((program.clone(), args.clone())),
                trace_path: None,
                discard_stdout: true,
                input_bytes: None,
                info: None,
                probe: None,
                metrics: None,
            })
            .context("remote workload setup failed")?;
            ensure!(code == 0, "remote workload setup exited with status {code}");
        }
        let probe_path = options.probe.then(|| trace.with_extension("probe.jsonl"));
        let probe = probe_path
            .as_ref()
            .map(|path| ProbeChild::start(&target, path, options.metrics))
            .transpose()?;
        let info = workload_info(
            &target,
            &plan,
            options.label.as_deref(),
            probe_path.as_deref(),
            output.sweep,
        );
        let result = runner(RunSpec {
            target: target.clone(),
            exec: Some(plan.run.clone()),
            trace_path: Some(trace.clone()),
            discard_stdout: true,
            input_bytes: plan.input_bytes,
            info: Some(info),
            probe: None,
            metrics: None,
        });
        let stopped = probe.map(ProbeChild::stop).transpose();
        let code = match result {
            Err(error) => {
                if let Err(stop) = stopped {
                    eprintln!("probe cleanup: {stop:#}");
                }
                return Err(error);
            }
            Ok(code) => code,
        };
        if code != 0 {
            if let Err(stop) = stopped {
                eprintln!("probe cleanup: {stop:#}");
            }
            return Ok(code);
        }
        stopped?;
        let summary = summarize(&trace)?;
        if let Some(expected) = plan.expected_out {
            ensure!(
                summary.stdout_bytes == expected,
                "expected {expected} bytes out, received {}",
                summary.stdout_bytes
            );
        }
        if let Some(expected) = plan.expected_in {
            ensure!(
                summary.stdin_bytes == expected,
                "expected {expected} bytes in, sent {}",
                summary.stdin_bytes
            );
        }
        Ok(0)
    })();
    let cleanup = if let Some(command) = plan.cleanup {
        runner(RunSpec {
            target: target.clone(),
            exec: Some(("sh".into(), vec!["-c".into(), command.clone()])),
            trace_path: None,
            discard_stdout: true,
            input_bytes: None,
            info: None,
            probe: None,
            metrics: None,
        })
        .and_then(|code| {
            ensure!(code == 0, "remote cleanup exited {code}: {command}");
            Ok(())
        })
        .with_context(|| format!("remote payload cleanup failed; retry: {command}"))
    } else {
        Ok(())
    };
    let code = match result {
        Err(error) => {
            if let Err(cleanup) = cleanup {
                return Err(error.context(format!("{cleanup:#}")));
            }
            return Err(error);
        }
        Ok(code) if code != 0 => {
            if let Err(cleanup) = cleanup {
                eprintln!("{cleanup:#}");
            }
            return Ok(code);
        }
        Ok(code) => code,
    };
    cleanup?;
    let text = output
        .report
        .map(|report| generate_report(&[trace], &artifacts.path(report)?))
        .transpose()?;
    artifacts.publish()?;
    if let Some(text) = text {
        print!("{text}");
        if let Some(report) = output.report {
            println!("report: {}", report.display());
        }
    }
    Ok(code)
}

fn sweep_trace_path(report: &Path, mib: u64, repeat: u64, repeats: u64) -> PathBuf {
    let stem = report
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("switchboard-sweep");
    report.with_file_name(format!("{stem}-{mib}MiB-r{repeat}of{repeats}.jsonl"))
}

fn sweep_runs(
    report: &Path,
    sizes: &[u64],
    repeats: u64,
    group: &str,
) -> Vec<(PathBuf, SweepMeta)> {
    let mut runs = Vec::with_capacity(sizes.len().saturating_mul(repeats as usize));
    let mut order = 0;
    for repeat in 1..=repeats {
        for size in sizes {
            order += 1;
            runs.push((
                sweep_trace_path(report, *size, repeat, repeats),
                SweepMeta {
                    group: group.to_owned(),
                    mib: *size,
                    repeat,
                    repeats,
                    order,
                },
            ));
        }
    }
    runs
}

#[cfg(not(test))]
fn sweep(options: SweepOptions, runner: &mut impl FnMut(RunSpec) -> Result<i32>) -> Result<i32> {
    let (_, report) = output_paths(options.workload.out.clone())?;
    ensure!(
        !report.exists(),
        "report already exists: {}",
        report.display()
    );
    let target = options.target.context("sweep needs <computer>")?;
    let group = run_id();
    let mut traces = Vec::new();
    for (trace, meta) in sweep_runs(&report, &options.sizes, options.repeat, &group) {
        let mut run = options.workload.clone();
        run.mib = meta.mib;
        run.label = Some(match &options.workload.label {
            Some(label) => format!("{label} · {} MiB r{}", meta.mib, meta.repeat),
            None => format!("{} MiB r{}", meta.mib, meta.repeat),
        });
        let code = run_workload(
            target.clone(),
            run,
            runner,
            WorkloadOutput {
                trace: &trace,
                report: None,
                sweep: Some(&meta),
            },
        )?;
        if code != 0 {
            return Ok(code);
        }
        traces.push(trace);
    }
    let artifacts = Artifacts::new(&report)?;
    let text = generate_report(&traces, &artifacts.path(&report)?)?;
    artifacts.publish()?;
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
        "control_trace": control_trace.and_then(Path::file_name).map(|name| name.to_string_lossy().into_owned()),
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
fn summarize(path: &Path) -> Result<Summary> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let footer: serde_json::Value =
        serde_json::from_str(text.lines().last().context("empty trace")?)?;
    ensure!(
        footer["dir"] == "meta" && footer["phase"] == "finish",
        "trace has no completion footer"
    );
    Ok(Summary {
        stdout_bytes: footer["stdout_bytes"]
            .as_u64()
            .context("missing stdout total")?,
        stdin_bytes: footer["stdin_bytes"]
            .as_u64()
            .context("missing stdin total")?,
    })
}

fn generate_report(traces: &[PathBuf], report: &Path) -> Result<String> {
    // The embedded report exceeds Linux's per-argument limit. Execute a file
    // owned by an abort-only staging directory, also cleaned up on errors.
    let script_name = report.with_file_name(format!("report-worker-{}.py", run_id()));
    let script_artifacts = Artifacts::new(&script_name)?;
    let script = script_artifacts.path(&script_name)?;
    let source = zstd::bulk::decompress(REPORT_SCRIPT, REPORT_SCRIPT_LEN)
        .context("unpack embedded report generator")?;
    fs::write(&script, source).context("stage report generator")?;
    let mut last_error = String::new();
    for program in ["python3", "python"] {
        let mut command = Command::new(program);
        command.arg(&script).arg("--out").arg(report);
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
    fn start(
        target: &str,
        trace: &Path,
        metrics: Option<swactor::stats::MetricsLevel>,
    ) -> Result<Self> {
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
        if let Some(level) = metrics {
            command.arg("--metrics").arg(match level {
                swactor::stats::MetricsLevel::Off => "off",
                swactor::stats::MetricsLevel::Basic => "basic",
                swactor::stats::MetricsLevel::Detailed => "detailed",
            });
        }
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
    fn abort_and_collision_leave_no_partial_run() {
        let root = std::env::temp_dir().join(format!("trace-artifacts-{}", run_id()));
        let trace = root.join("run.jsonl");
        let report = root.join("run.html");
        {
            let artifacts = Artifacts::new(&trace).unwrap();
            fs::write(artifacts.path(&trace).unwrap(), "partial").unwrap();
        }
        assert!(!trace.exists());
        let artifacts = Artifacts::new(&trace).unwrap();
        fs::write(artifacts.path(&trace).unwrap(), "complete").unwrap();
        fs::write(artifacts.path(&report).unwrap(), "report").unwrap();
        // A competing publisher wins after staging: roll back only our files.
        fs::write(&trace, "other run").unwrap();
        assert!(artifacts.publish().is_err());
        assert!(!report.exists());
        assert_eq!(fs::read_to_string(&trace).unwrap(), "other run");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn embedded_report_runs_and_cleans_up_its_script() {
        let root = std::env::temp_dir().join(format!("trace-report-{}", run_id()));
        fs::create_dir(&root).unwrap();
        let trace = root.join("captured-transfer.jsonl");
        let report = root.join("report.html");
        fs::write(&trace, concat!(
            "{\"t_ns\":0,\"wall_ns\":1000000000,\"dir\":\"meta\",\"phase\":\"start\",\"bytes\":0,\"kind\":\"control\",\"info\":\"{\\\"target\\\":\\\"report-launch-regression\\\",\\\"mode\\\":\\\"workload\\\"}\"}\n",
            "{\"t_ns\":1000000,\"dir\":\"out\",\"phase\":\"recv\",\"bytes\":4096,\"kind\":\"stdout\"}\n",
            "{\"t_ns\":2000000,\"dir\":\"out\",\"phase\":\"recv\",\"bytes\":4096,\"kind\":\"stdout\"}\n",
            "{\"t_ns\":3000000,\"dir\":\"out\",\"phase\":\"exit\",\"bytes\":0,\"kind\":\"control\",\"status\":0}\n",
        )).unwrap();
        generate_report(&[trace], &report).unwrap();
        let html = fs::read_to_string(&report).unwrap();
        assert!(html.contains("report-launch-regression"));
        assert!(html.contains("</html>"));
        assert_eq!(fs::read_dir(&root).unwrap().count(), 2);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn metrics_option_does_not_consume_remote_arguments() {
        let mut values = args(&[
            "exec",
            "host",
            "--metrics",
            "off",
            "--",
            "echo",
            "--metrics",
            "basic",
        ]);
        assert_eq!(
            extract_metrics(&mut values).unwrap(),
            Some(swactor::stats::MetricsLevel::Off)
        );
        assert_eq!(
            values,
            args(&["exec", "host", "--", "echo", "--metrics", "basic"])
        );
        assert!(extract_metrics(&mut args(&["--metrics", "unknown"])).is_err());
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
            "host",
            "--mib",
            "64,16",
            "--repeat",
            "2",
            "--direction",
            "up",
        ]);
        let explicit = args(&[
            "sweep",
            "host",
            "--mib",
            "64,16",
            "--repeat",
            "2",
            "--direction",
            "up",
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
                (16, 1),
                (64, 1),
                (256, 1),
                (16, 2),
                (64, 2),
                (256, 2),
                (16, 3),
                (64, 3),
                (256, 3),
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
        let runs = sweep_runs(Path::new("/tmp/bench.html"), &[1, 4], 2, "group");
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
