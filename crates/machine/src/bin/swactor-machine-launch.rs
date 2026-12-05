fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    match swactor_machine::linux::launch::run_helper(std::env::args().skip(1)) {
        Ok(()) => return std::process::ExitCode::SUCCESS,
        Err(error) => eprintln!("swactor-machine-launch: {error}"),
    }
    #[cfg(not(target_os = "linux"))]
    eprintln!("swactor-machine-launch is supported only on Linux");
    std::process::ExitCode::FAILURE
}
