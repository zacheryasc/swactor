//! Native `-f` detach. See `SSH_REPLACEMENT_SPEC.md` §4 and the completion
//! amendment §4.
//!
//! Detach belongs to the native tier only. The composition root has already
//! produced a native plan; a fresh child process (never a fork of the engine)
//! performs the connection, binds every requested forward, waits for the
//! shell's `Ready`, and then reports success to the parent over a one-byte
//! pipe. The parent exits `0` only after that report, `255` if the child dies
//! first. The child keeps stdout and stderr and becomes a session leader with
//! stdin on `/dev/null`.
//!
//! Re-executing is deliberate: forking a live Tokio multi-thread runtime
//! leaves the child without its I/O driver and blocking pool. The child is a
//! clean process with its own runtime.
//!
//! Bridge and direct tiers pass `-f` through to OpenSSH unchanged; this module
//! never emulates detach for them. A rejected native request (a terminal or
//! `-W`) is a usage failure, not a silent fallback.

#[cfg(all(not(unix), not(test)))]
use std::io;
#[cfg(all(unix, not(test)))]
use std::io::{self, Write};
#[cfg(all(unix, not(test)))]
use std::process::{Command, Stdio};
#[cfg(all(unix, not(test)))]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(all(unix, not(test)))]
use std::os::fd::FromRawFd;
#[cfg(unix)]
use std::os::fd::RawFd;
#[cfg(all(unix, not(test)))]
use std::os::unix::process::CommandExt;

#[cfg(not(test))]
use super::HARD_FAILURE_EXIT;
use super::{Plan, PlanError, Role, TtyMode};

/// Parent exit when the child did not complete detached setup.
#[cfg(not(test))]
pub const SETUP_FAILURE_EXIT: i32 = HARD_FAILURE_EXIT;

const CHILD_ENV: &str = "SWITCHBOARD_DETACH_CHILD";
const STATUS_ENV: &str = "SWITCHBOARD_DETACH_STATUS_FD";
#[cfg(all(unix, not(test)))]
const SETUP_OK: u8 = 1;

/// Resolve the native `-f` request. Returns `false` when detach was not asked
/// for; errors are usage failures (`255`) and must be reported before any
/// connection is made.
///
/// `-f` with a terminal cannot be detached natively: the child's stdin becomes
/// `/dev/null`, so there is no terminal to keep. `-f` with `-W` would detach
/// away from the process that owns the stdio forwarding channel.
pub fn validate(plan: &Plan) -> Result<bool, PlanError> {
    if is_child() {
        return Ok(false);
    }
    // The argv lane owns `-f` precedence: the dedicated flag beats any `-o
    // ForkAfterAuthentication`, whose first value wins.
    validate_request(plan, super::argv::fork_flag(&plan.parsed))
}

/// [`validate`] with the parsed fork request supplied by the caller. Lane A
/// resolves `-f` (flag-first, then the first `-o` value); this function owns
/// only the native usage boundary and is directly testable.
pub fn validate_request(plan: &Plan, requested: bool) -> Result<bool, PlanError> {
    if !requested {
        return Ok(false);
    }
    if plan.role != Role::Ssh {
        return Err(PlanError::Usage(
            "-f is only valid when invoked as ssh".to_owned(),
        ));
    }
    if effective_tty(plan) == TtyMode::Force {
        return Err(PlanError::Usage(
            "-f cannot be combined with a terminal request".to_owned(),
        ));
    }
    if stdio_forward(plan) {
        return Err(PlanError::Usage("-f cannot be combined with -W".to_owned()));
    }
    Ok(true)
}

fn effective_tty(plan: &Plan) -> TtyMode {
    if plan.parsed.tty != TtyMode::Auto {
        plan.parsed.tty
    } else {
        plan.host.request_tty
    }
}

fn stdio_forward(plan: &Plan) -> bool {
    plan.parsed
        .options
        .iter()
        .any(|(key, _)| key.eq_ignore_ascii_case("stdioforward"))
        || plan.parsed.forwards.iter().any(|spec| spec.bind.is_none())
}

/// True in the re-executed detached child. The child must not spawn again.
#[cfg(unix)]
pub fn is_child() -> bool {
    std::env::var_os(CHILD_ENV).is_some() && status_descriptor().is_some()
}

#[cfg(not(unix))]
pub fn is_child() -> bool {
    false
}

#[cfg(unix)]
fn status_descriptor() -> Option<RawFd> {
    std::env::var(STATUS_ENV)
        .ok()
        .and_then(|value| value.parse::<RawFd>().ok())
        .filter(|fd| *fd > libc::STDERR_FILENO)
}

/// Start the detached child when this native plan requests `-f`.
///
/// The parent blocks until the child reports `Ready` (or exits) and returns
/// `Some(exit_status)`; the caller must exit with it. Returns `None` when this
/// process should keep running: no `-f`, or this is already the child.
#[cfg(all(unix, not(test)))]
pub fn spawn_if_requested(plan: &Plan) -> Result<Option<i32>, PlanError> {
    if is_child() {
        return Ok(None);
    }
    if !validate(plan)? {
        return Ok(None);
    }
    spawn_child(plan)
        .map(Some)
        .map_err(|error| PlanError::Other(format!("-f could not detach: {error}")))
}

#[cfg(all(unix, not(test)))]
fn spawn_child(plan: &Plan) -> io::Result<i32> {
    let mut command = child_command(plan)?;
    spawn_command(&mut command).map(|(status, _)| status)
}

/// Build the re-executed shim. The status descriptor is added by
/// [`spawn_command`], after the pipe exists.
#[cfg(all(unix, not(test)))]
fn child_command(plan: &Plan) -> io::Result<Command> {
    let program = std::env::current_exe()?;
    let mut command = Command::new(program);
    // Keep the role the user invoked; `current_exe()` resolves the link.
    command.arg0(plan.role.program());
    command.args(&plan.argv);
    command.stdin(Stdio::null());
    command.stdout(Stdio::inherit());
    command.stderr(Stdio::inherit());
    command.env(CHILD_ENV, "1");
    // SAFETY: `pre_exec` runs in the freshly forked child before exec; only
    // `setsid`, which is async-signal-safe, is called.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(command)
}

/// Spawn `command` and block until it reports setup. Returns its exit status
/// (`0` or [`SETUP_FAILURE_EXIT`]) and process id.
#[cfg(all(unix, not(test)))]
#[doc(hidden)]
pub fn spawn_command(command: &mut Command) -> io::Result<(i32, i32)> {
    let (mut reader, writer) = super::exec::process::status_pipe()?;
    let status_fd = writer.raw_fd();
    command.env(STATUS_ENV, status_fd.to_string());
    let child = swactor_process::command_spawn(command)?;
    let pid = child.id() as i32;
    // The parent must not hold the write end, or EOF would never arrive.
    drop(writer);
    // No wait: the child is reparented when this process exits. If it dies
    // before reporting, the pipe closes and the read reports failure.
    drop(child);
    let setup_ok = reader.wait_for_setup()?;
    Ok((if setup_ok { 0 } else { SETUP_FAILURE_EXIT }, pid))
}

/// Non-Unix delegate: native detach is a Unix process operation.
#[cfg(all(not(unix), not(test)))]
pub fn spawn_if_requested(plan: &Plan) -> Result<Option<i32>, PlanError> {
    if is_child() {
        return Ok(None);
    }
    if validate(plan)? {
        return Err(PlanError::Usage(
            "native -f requires a Unix process model".to_owned(),
        ));
    }
    Ok(None)
}

/// Report detached setup from the child. Idempotent and a no-op outside the
/// re-executed child.
#[cfg(all(unix, not(test)))]
pub fn report_ready() {
    static REPORTED: AtomicBool = AtomicBool::new(false);
    if REPORTED.swap(true, Ordering::Relaxed) {
        return;
    }
    let Some(fd) = status_descriptor() else {
        return;
    };
    write_status(fd);
}

#[cfg(all(unix, not(test)))]
#[doc(hidden)]
pub fn write_status(fd: RawFd) {
    // SAFETY: the caller passes the open write descriptor from spawn.
    let mut status = unsafe { std::fs::File::from_raw_fd(fd) };
    let _ = status.write_all(&[SETUP_OK]);
}

#[cfg(all(not(unix), not(test)))]
pub fn report_ready() {}
