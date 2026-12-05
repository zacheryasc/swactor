#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    match start() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("swactor-machine-init: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(target_os = "linux")]
fn start() -> std::io::Result<()> {
    use std::io::{self, Write};
    use swactor_machine::linux::init;

    init::verify_startup()?;
    let mut args = std::env::args_os().skip(1).peekable();
    let mut output = io::stdout().lock();
    if args.peek().is_some_and(|arg| arg == "--probe") {
        let _ = args.next();
        if args.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--probe takes no arguments",
            ));
        }
        output.write_all(b"swactor-sandbox-ready-v1\n")?;
        return output.flush();
    }
    // Invalid UTF-8 cannot match any entry in the launch syntax.
    let (expected, timing) =
        init::parse_launch(args.map(|arg| arg.into_string().unwrap_or_default()))?;
    init::run(io::stdin().lock(), output, expected, timing)
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("swactor-machine-init requires Linux");
    std::process::ExitCode::FAILURE
}
