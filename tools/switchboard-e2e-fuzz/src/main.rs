use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use switchboard_e2e_fuzz::case::*;
use switchboard_e2e_fuzz::evidence::atomic_json;
use switchboard_e2e_fuzz::{generate, read_plan, shrink, supervisor};

fn main() -> ExitCode {
    if let Some(result) = supervisor::internal() {
        return match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(failure) => {
                eprintln!("{failure}");
                ExitCode::FAILURE
            }
        };
    }
    match arguments().and_then(|args| dispatch(&args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

struct Arguments {
    command: String,
    flags: BTreeMap<String, String>,
}
impl Arguments {
    fn value(&self, name: &str) -> Result<&str, String> {
        self.flags
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| format!("missing --{name}"))
    }
    fn optional(&self, name: &str) -> Option<&str> {
        self.flags.get(name).map(String::as_str)
    }
    fn number(&self, name: &str) -> Result<u64, String> {
        self.value(name)?
            .parse()
            .map_err(|_| format!("--{name} requires a nonnegative integer"))
    }
    fn boolean(&self, name: &str) -> bool {
        self.flags.get(name).is_some_and(|value| value == "true")
    }
}

fn arguments() -> Result<Arguments, String> {
    let mut command = None;
    let mut flags = BTreeMap::new();
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        let Some(key) = argument.strip_prefix("--") else {
            if command.replace(argument).is_some() {
                return Err("exactly one operation is required".into());
            }
            continue;
        };
        let (key, value) = match key.split_once('=') {
            Some((key, value)) => (key, value.to_owned()),
            None if key == "allow-cross-build" => (key, "true".to_owned()),
            None => {
                let value = arguments
                    .next()
                    .ok_or_else(|| format!("--{key} requires a value"))?;
                if value.starts_with("--") {
                    return Err(format!("--{key} requires a value"));
                }
                (key, value)
            }
        };
        if key.is_empty() || flags.insert(key.to_owned(), value).is_some() {
            return Err("empty or duplicate flag".into());
        }
    }
    let command = command.ok_or_else(usage)?;
    Ok(Arguments { command, flags })
}

fn usage() -> String {
    "usage: switchboard-e2e-fuzz <plan|run|replay|shrink|idle-profile|cleanup> ...\n\
     plan --profile regression|generated|soak --lane linux|wine|windows --seed N --steps N [--seconds N] --out PLAN\n\
     run --plan PLAN --binary PATH [--windows-binary PATH] [--image ID] [--shell PATH] [--seconds N] --artifacts NEW_DIR\n\
     replay --plan PLAN [--case ID] [--builds BUILDS] [--allow-cross-build] --binary PATH ... --artifacts NEW_DIR\n\
     shrink --plan PLAN --artifacts FAILED_DIR --binary PATH ... [--allow-cross-build] [--attempts N] [--diagnostic-seconds N] --out NEW_DIR\n\
     idle-profile --binary PATH --seconds N   Measure enrolled and quiet-shell Linux daemons\n\
     cleanup --ownership PRIVATE_ROOT".into()
}

fn dispatch(arguments: &Arguments) -> Result<(), String> {
    match arguments.command.as_str() {
        "plan" => plan(arguments),
        "run" => run(arguments),
        "replay" => replay(arguments),
        "shrink" => diagnose(arguments),
        #[cfg(target_os = "linux")]
        "idle-profile" => {
            let report = switchboard_e2e_fuzz::idle_profile(
                arguments.value("binary")?,
                arguments.number("seconds")?,
            )
            .map_err(|e| e.to_string())?;
            println!("{report}");
            Ok(())
        }
        "cleanup" => {
            let cleanup = supervisor::cleanup(Path::new(arguments.value("ownership")?))
                .map_err(|error| error.to_string())?;
            println!(
                "{}",
                serde_json::to_string_pretty(&cleanup).map_err(|error| error.to_string())?
            );
            Ok(())
        }
        other => Err(format!("unknown operation {other:?}\n{}", usage())),
    }
}

fn plan(arguments: &Arguments) -> Result<(), String> {
    let profile = match arguments.value("profile")? {
        "regression" => Profile::Regression,
        "generated" => Profile::Generated,
        "soak" => Profile::Soak,
        other => return Err(format!("unknown profile {other:?}")),
    };
    let lane = match arguments.value("lane")? {
        "linux" => Lane::Linux,
        "wine" => Lane::Wine,
        "windows" => Lane::Windows,
        other => return Err(format!("unknown lane {other:?}")),
    };
    let steps = usize::try_from(arguments.number("steps")?).map_err(|_| "step bound".to_owned())?;
    let mut saved = generate::plan(arguments.number("seed")?, steps, profile, lane)
        .map_err(|error| error.to_string())?;
    override_seconds(&mut saved, arguments)?;
    generate::validate(&saved).map_err(|error| error.to_string())?;
    let output = PathBuf::from(arguments.value("out")?);
    if output.exists() {
        return Err("--out must be a new saved plan path".into());
    }
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    atomic_json(&output, &saved).map_err(|error| error.to_string())?;
    println!("{}", output.display());
    Ok(())
}

fn inputs(arguments: &Arguments) -> Result<Inputs, String> {
    Ok(Inputs {
        binary: PathBuf::from(arguments.value("binary")?),
        windows_binary: arguments.optional("windows-binary").map(PathBuf::from),
        image: arguments.optional("image").map(str::to_owned),
        shell: arguments.optional("shell").map(str::to_owned),
    })
}

fn override_seconds(plan: &mut Plan, arguments: &Arguments) -> Result<(), String> {
    if arguments.optional("seconds").is_some() {
        let seconds = arguments.number("seconds")?;
        if seconds <= plan.limits.cleanup_seconds {
            return Err("--seconds must exceed the cleanup allowance".into());
        }
        plan.limits.campaign_seconds = seconds;
        plan.limits.case_seconds = plan
            .limits
            .case_seconds
            .min(seconds - plan.limits.cleanup_seconds);
    }
    Ok(())
}

fn execute(plan: &Plan, inputs: &Inputs, artifacts: &Path) -> Result<supervisor::Outcome, String> {
    supervisor::run(plan, inputs, artifacts, &[], None).map_err(|error| error.to_string())
}

fn report(outcome: &supervisor::Outcome) -> Result<(), String> {
    println!("artifacts: {}", outcome.artifact.display());
    println!(
        "cleanup: {}",
        serde_json::to_string(&outcome.cleanup).map_err(|error| error.to_string())?
    );
    outcome.result().map_err(|error| error.to_string())
}

fn run(arguments: &Arguments) -> Result<(), String> {
    let mut saved =
        read_plan(Path::new(arguments.value("plan")?)).map_err(|error| error.to_string())?;
    override_seconds(&mut saved, arguments)?;
    generate::validate(&saved).map_err(|error| error.to_string())?;
    let outcome = execute(
        &saved,
        &inputs(arguments)?,
        Path::new(arguments.value("artifacts")?),
    )?;
    report(&outcome)
}

fn replay(arguments: &Arguments) -> Result<(), String> {
    let mut saved =
        read_plan(Path::new(arguments.value("plan")?)).map_err(|error| error.to_string())?;
    if let Some(case) = arguments.optional("case") {
        let id: u32 = case
            .parse()
            .map_err(|_| "--case requires a numeric case ID".to_owned())?;
        saved = saved.select_case(id).map_err(|error| error.to_string())?;
    }
    saved.profile = Profile::Replay;
    override_seconds(&mut saved, arguments)?;
    generate::validate(&saved).map_err(|error| error.to_string())?;
    let inputs = inputs(arguments)?;
    let expected = arguments
        .optional("builds")
        .map(|builds| {
            let file = std::fs::File::open(builds).map_err(|error| error.to_string())?;
            Ok::<_, String>(supervisor::ReplayIdentity {
                builds: serde_json::from_reader(file).map_err(|error| error.to_string())?,
                allow_cross_build: arguments.boolean("allow-cross-build"),
            })
        })
        .transpose()?;
    let artifacts = PathBuf::from(arguments.value("artifacts")?);
    let outcome = supervisor::run(&saved, &inputs, &artifacts, &[], expected.as_ref())
        .map_err(|error| error.to_string())?;
    report(&outcome)
}

fn diagnose(arguments: &Arguments) -> Result<(), String> {
    let source = PathBuf::from(arguments.value("artifacts")?);
    let plan_path = PathBuf::from(arguments.value("plan")?);
    let saved = read_plan(&plan_path).map_err(|error| error.to_string())?;
    let failure = saved_failure(&source)?;
    let inputs = inputs(arguments)?;
    let expected = supervisor::ReplayIdentity {
        builds: serde_json::from_reader(
            std::fs::File::open(source.join("builds.json")).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?,
        allow_cross_build: arguments.boolean("allow-cross-build"),
    };
    let output = PathBuf::from(arguments.value("out")?);
    if output.exists() {
        return Err("--out must be a new diagnostic directory".into());
    }
    std::fs::create_dir_all(&output).map_err(|error| error.to_string())?;
    let attempts = usize::try_from(arguments.number("attempts").unwrap_or(100))
        .map_err(|_| "attempt bound".to_owned())?;
    let diagnostic = Duration::from_secs(arguments.number("diagnostic-seconds").unwrap_or(1800));
    let started = Instant::now();
    let mut next = 0usize;
    let mut last = String::new();
    let report = shrink::shrink(&saved, &failure, attempts, diagnostic, |candidate| {
        let elapsed = started.elapsed();
        let needed = Duration::from_secs(
            candidate
                .limits
                .campaign_seconds
                .saturating_add(candidate.limits.cleanup_seconds),
        );
        let remaining = diagnostic.saturating_sub(elapsed);
        if remaining < needed {
            last = "diagnostic allowance cannot admit another full candidate campaign".into();
            return Err(Failure::new(
                FailureClass::Deadline,
                "diagnostic-budget",
                "shrink",
                last.clone(),
            ));
        }
        next += 1;
        let artifact = output.join(format!("candidate-{next:04}"));
        match supervisor::run(candidate, &inputs, &artifact, &[], Some(&expected)) {
            Ok(outcome) => {
                last = format!("cleanup={:?}", outcome.cleanup);
                outcome.result()
            }
            Err(error) => {
                last = error.to_string();
                Err(error)
            }
        }
    })
    .map_err(|error| format!("{error}; last execution: {last}"))?;
    atomic_json(&output.join("shrink.json"), &report).map_err(|error| error.to_string())?;
    atomic_json(&output.join("best.json"), &report.best).map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|error| error.to_string())?
    );
    if report.reproduced == 0 {
        return Err(format!(
            "minimized failure was not reproduced; original retained in {}",
            source.display()
        ));
    }
    println!("best plan: {}", output.join("best.json").display());
    Ok(())
}

fn saved_failure(source: &Path) -> Result<Failure, String> {
    let outcome = source.join("outcome.json");
    if outcome.exists() {
        let value: supervisor::Outcome = serde_json::from_reader(
            std::fs::File::open(&outcome).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
        return value
            .failure
            .ok_or_else(|| "saved run completed successfully; no failure to diagnose".into());
    }
    let workload = source.join("workload.json");
    let value: Option<Failure> =
        serde_json::from_reader(std::fs::File::open(&workload).map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
    value.ok_or_else(|| "no terminal failure was published by the interrupted/failed run".into())
}
