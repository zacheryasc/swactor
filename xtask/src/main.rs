#![cfg(not(test))]

use std::process::ExitCode;
use swactor::config::RuntimeConfig;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use xtask::{
    check_telemetry_isolation, demo, print_usage, run_ci, run_lint, run_session_model,
    run_switchboard_bundle, run_tests,
};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("check-telemetry-isolation") => {
            if check_telemetry_isolation() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Some("check-switchboard-session") if args.next().is_none() => run_session_model(),
        Some("switchboard-bundle") => {
            let args = args.collect::<Vec<_>>();
            run_switchboard_bundle(&args)
        }
        Some("lint") if args.next().is_none() => run_lint(),
        Some("test") => match (args.next(), args.next()) {
            (None, None) => run_tests(false),
            (Some(flag), None) if flag == "--heavy" => run_tests(true),
            _ => {
                eprintln!("usage: cargo xtask test [--heavy]");
                ExitCode::from(2)
            }
        },
        Some("ci") => run_ci(&args.collect::<Vec<_>>()),
        Some("demo") => {
            let parts = RuntimeParts::new(RuntimeConfig::default());
            let runtime = parts.runtime().clone();
            let backend = match TokioBackend::new(TokioConfig::default()) {
                Ok(backend) => backend,
                Err(error) => {
                    eprintln!("demo: backend: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let engine = match Engine::new(parts, backend) {
                Ok(engine) => engine,
                Err(error) => {
                    eprintln!("demo: engine: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let tasks = engine.task_spawner();
            demo::run(&args.collect::<Vec<_>>(), runtime, engine, tasks)
        }
        Some("help" | "--help" | "-h") | None => {
            print_usage();
            ExitCode::SUCCESS
        }
        _ => {
            print_usage();
            ExitCode::from(1)
        }
    }
}
