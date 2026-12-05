#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use swactor::runtime::{RuntimeConfig, RuntimeParts};
    use swactor_engine::{Engine, TokioBackend, TokioConfig};
    use swactor_machine::linux::workspace;

    // Set the mask before starting the engine or creating SQLite and socket files.
    unsafe { libc::umask(0o077) };
    let result = match parse() {
        Ok(Command::Install(settings)) => workspace::install(&settings).map_err(Into::into),
        Ok(Command::Serve(settings)) => {
            let backend = TokioBackend::new(TokioConfig {
                worker_threads: 1,
                max_blocking_threads: workspace::BLOCKING_WORKERS,
                ..Default::default()
            });
            let engine = backend.and_then(|backend| {
                let parts = RuntimeParts::new(RuntimeConfig {
                    max_actors: 8,
                    channel_buffer_size: 8,
                    ..Default::default()
                });
                let runtime = parts.runtime().clone();
                Engine::new(parts, backend).map(|engine| (engine, runtime))
            });
            match engine {
                Ok((engine, runtime)) => {
                    workspace::serve(&settings, &runtime, engine.handle(), &engine.task_spawner())
                        .map_err(Into::into)
                }
                Err(error) => Err(error.into()),
            }
        }
        Err(error) => Err(error),
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("swactor-machine-workspace: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(target_os = "linux")]
use swactor_machine::linux::workspace::Settings;

#[cfg(target_os = "linux")]
enum Command {
    Install(Settings),
    Serve(Settings),
}

#[cfg(target_os = "linux")]
fn parse() -> Result<Command, Box<dyn std::error::Error>> {
    use swactor_machine::model::{Bytes, StoreId};

    const USAGE: &str = "expected {install|serve} STATE_DIR POOL_DIR MOUNT_DIR SOCKET MEMBER_UID STORE_HEX HOST_FLOOR_BYTES ADMINISTRATIVE_LIMIT_BYTES";
    let mut args = std::env::args_os().skip(1);
    let mode = args.next().ok_or(USAGE)?;
    let settings = Settings {
        state_dir: args.next().ok_or(USAGE)?.into(),
        pool_dir: args.next().ok_or(USAGE)?.into(),
        mount_dir: args.next().ok_or(USAGE)?.into(),
        socket: args.next().ok_or(USAGE)?.into(),
        member_uid: args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?,
        store: StoreId::from_bytes(store_uuid(&args.next().ok_or(USAGE)?)?),
        host_floor: Bytes::new(args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?)?,
        administrative_limit: Bytes::new(
            args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?,
        )?,
    };
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    match mode.to_str() {
        Some("install") => Ok(Command::Install(settings)),
        Some("serve") => Ok(Command::Serve(settings)),
        _ => Err(USAGE.into()),
    }
}

#[cfg(target_os = "linux")]
fn store_uuid(value: &std::ffi::OsStr) -> Result<[u8; 16], &'static str> {
    const INVALID: &str = "STORE_HEX must be 32 ASCII hexadecimal digits";
    let text = value.to_str().ok_or(INVALID)?;
    if text.len() != 32 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(INVALID);
    }
    let mut id = [0; 16];
    for (i, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).map_err(|_| INVALID)?;
    }
    Ok(id)
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("swactor-machine-workspace is supported only on Linux");
    std::process::ExitCode::FAILURE
}
