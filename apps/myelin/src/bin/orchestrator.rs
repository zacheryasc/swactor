use std::process::ExitCode;
use swactor_engine::{Engine, TokioBackend, TokioConfig};

fn main() -> ExitCode {
    #[cfg(target_os = "linux")]
    let diagnostic_stderr = {
        use std::os::fd::AsFd;
        match std::io::stderr().as_fd().try_clone_to_owned() {
            Ok(fd) => std::sync::Arc::new(std::fs::File::from(fd)),
            Err(error) => {
                eprintln!("myelin-orchestrator: preserve diagnostic stderr: {error}");
                return ExitCode::from(1);
            }
        }
    };
    #[cfg(target_os = "linux")]
    {
        use std::io::Write;
        let stderr = std::sync::Arc::clone(&diagnostic_stderr);
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            let _ = writeln!(stderr.as_ref(), "{panic}");
            previous(panic);
        }));
    }
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let result = if args.as_slice() == [myelin::ORCHESTRATOR_WORKER_MODE_ARG] {
        if let Some(exit) = myelin::run_worker_helper_from_env() {
            return exit;
        }
        (|| {
            let (parts, run) = myelin::prepare_worker_node()?;
            let engine = Engine::new(
                parts,
                TokioBackend::new(TokioConfig::default()).map_err(|error| error.to_string())?,
            )
            .map_err(|error| format!("create engine: {error}"))?;
            let tasks = engine.task_spawner();
            run(engine, tasks)
        })()
    } else {
        (|| {
            let (parts, run) = myelin::prepare_orchestrator_with_options(args, true, None)?;
            let engine = Engine::new(
                parts,
                TokioBackend::new(TokioConfig::default()).map_err(|error| error.to_string())?,
            )
            .map_err(|error| format!("create engine: {error}"))?;
            let tasks = engine.task_spawner();
            run(engine, tasks)
        })()
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // The running daemon redirects fd 2 into telemetry. Keep fatal
            // errors visible even when that capture has already stopped.
            #[cfg(target_os = "linux")]
            {
                use std::io::Write;
                let _ = writeln!(diagnostic_stderr.as_ref(), "myelin-orchestrator: {error}");
            }
            #[cfg(not(target_os = "linux"))]
            eprintln!("myelin-orchestrator: {error}");
            ExitCode::from(1)
        }
    }
}
