#![cfg_attr(windows, feature(windows_process_extensions_raw_attribute))]
//! Isolated production-path Switchboard campaigns. No application replacement is linked.
pub mod case;
pub mod evidence;
#[cfg(target_os = "linux")]
mod fleet;
pub mod generate;
#[cfg(target_os = "linux")]
mod native;
#[cfg(any(target_os = "linux", windows))]
mod platform;
#[cfg(target_os = "linux")]
mod session_containment;
pub mod shrink;
pub mod supervisor;
#[cfg(windows)]
mod windows;
#[cfg(target_os = "linux")]
mod wine;

use std::path::{Path, PathBuf};

use case::{Failure, FailureClass, Inputs, Lane, Profile};

#[cfg(target_os = "linux")]
pub use session_containment::idle_profile::run as idle_profile;
#[cfg(target_os = "linux")]
pub use session_containment::{run as session_containment, traced_exec};

pub(crate) fn worker(config: &supervisor::Config) -> Result<(), Failure> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut evidence = evidence::Evidence::new(&config.artifact, &config.plan)?;
        evidence.record("frozen-inputs", &config.builds)?;
        let result = match config.plan.lane {
            #[cfg(target_os = "linux")]
            Lane::Linux => native::execute(&config.plan, &config.inputs, &mut evidence),
            #[cfg(target_os = "linux")]
            Lane::Wine => wine::execute(&config.plan, &config.inputs, &mut evidence),
            #[cfg(windows)]
            Lane::Windows => windows::execute(&config.plan, &config.inputs, &mut evidence),
            #[cfg(not(target_os = "linux"))]
            Lane::Linux | Lane::Wine => Err(Failure::new(
                FailureClass::Unsupported,
                "platform",
                "runtime",
                "Linux host required for this lane",
            )),
            #[cfg(not(windows))]
            Lane::Windows => Err(Failure::new(
                FailureClass::Unsupported,
                "platform",
                "runtime",
                "native Windows host required; Wine is not native console proof",
            )),
        };
        let recorded = if let Err(error) = &result {
            evidence.failure(error)
        } else {
            Ok(())
        };
        evidence.preserve_secondary(result, recorded)
    }));
    let result = result.unwrap_or_else(|panic| {
        let detail = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic");
        Err(Failure::new(
            FailureClass::Harness,
            "panic",
            "worker",
            detail,
        ))
    });
    // A terminal report has its own reserved metadata allowance, even on evidence exhaustion.
    evidence::atomic_json(
        &config.artifact.join("workload.json"),
        &result.as_ref().err(),
    )?;
    result
}

/// Same production scenarios and supervisor as the standalone command.
pub fn integration(binary: &str) {
    if let Some(result) = supervisor::internal() {
        result.unwrap_or_else(|failure| panic!("{failure}"));
        return;
    }
    let seed = std::env::var("SWITCHBOARD_FLEET_SEED")
        .map(|value| value.parse().expect("decimal u64 seed"))
        .unwrap_or(0x5b04_2026);
    let steps = std::env::var("SWITCHBOARD_FLEET_STEPS")
        .map(|value| value.parse().expect("integer campaign length"))
        .unwrap_or(12);
    let profile = match std::env::var("SWITCHBOARD_FLEET_PROFILE").as_deref() {
        Ok("generated") => Profile::Generated,
        Ok("regression") | Err(std::env::VarError::NotPresent) => Profile::Regression,
        _ => panic!("SWITCHBOARD_FLEET_PROFILE must be generated or regression"),
    };
    let mut plan =
        generate::plan(seed, steps, profile, Lane::Linux).expect("admit bounded fleet plan");
    if let Ok(value) = std::env::var("SWITCHBOARD_FLEET_SECONDS") {
        let seconds = value.parse::<u64>().expect("integer campaign deadline");
        assert!(
            seconds > plan.limits.cleanup_seconds,
            "SWITCHBOARD_FLEET_SECONDS must exceed the cleanup allowance"
        );
        plan.limits.campaign_seconds = seconds;
        plan.limits.case_seconds = plan
            .limits
            .case_seconds
            .min(seconds - plan.limits.cleanup_seconds);
        generate::validate(&plan).expect("admit bounded campaign deadline");
    }
    let artifact = std::env::temp_dir().join(format!(
        "switchboard-e2e-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let inputs = Inputs {
        binary: PathBuf::from(binary),
        windows_binary: None,
        image: None,
        shell: None,
    };
    let arguments = vec![
        "--exact".into(),
        "production_fleet_and_seeded_chaos".into(),
        "--nocapture".into(),
    ];
    let outcome = supervisor::run(&plan, &inputs, &artifact, &arguments, None)
        .expect("start independent fleet owner");
    eprintln!("Switchboard E2E artifacts: {}", artifact.display());
    outcome
        .result()
        .unwrap_or_else(|failure| panic!("{failure}; artifacts={}", artifact.display()));
}

pub fn read_plan(path: &Path) -> Result<case::Plan, Failure> {
    let file = std::fs::File::open(path).map_err(evidence::io_failure)?;
    if file.metadata().map_err(evidence::io_failure)?.len() > evidence::PLAN_LIMIT {
        return Err(Failure::new(
            FailureClass::Harness,
            "admission",
            "plan",
            "saved plan exceeds 8 MiB",
        ));
    }
    let plan = serde_json::from_reader(file).map_err(evidence::io_failure)?;
    generate::validate(&plan)?;
    Ok(plan)
}
