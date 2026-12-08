use std::{
    env,
    ffi::OsStr,
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

use anyhow::{Context, Result};
use switchboard_files::{Config, host};

const USAGE: &str = "Usage:\n  switchboard-files-host provision STATE RELAY_URL\n  switchboard-files-host serve STATE SHARE\n  switchboard-files-host revoke STATE";

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let result = match args.as_slice() {
        [command] if command == "--help" || command == "-h" || command == "help" => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        [command, state, relay] if command == "provision" => provision(Path::new(state), relay),
        [command, state, share] if command == "serve" => match switchboard_files::file_engine() {
            Ok(engine) => host::serve_with(
                engine.handle(),
                &engine.task_spawner(),
                Path::new(state),
                Path::new(share),
            ),
            Err(error) => Err(error),
        },
        [command, state] if command == "revoke" => host::revoke(Path::new(state)),
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("switchboard-files-host: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn provision(state: &Path, relay: &OsStr) -> Result<()> {
    let relay = relay
        .to_str()
        .context("relay URL must be UTF-8")?
        .parse()
        .context("invalid relay URL")?;
    let config: Config = host::provision(state, relay)?;
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &config).context("write enrollment settings")?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}
