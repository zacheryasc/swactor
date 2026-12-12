//! Process replacement for delegated tiers. See `SSH_REPLACEMENT_SPEC.md` §1,
//! §3.6, and §8.
//!
//! Delegated calls inherit stdio and the environment, keep the original argv
//! (plus the prefix the bridge requires), print no banner, and return the
//! client's status. On Unix only bridged SFTP needs a waiter,
//! because an interrupted transfer can otherwise report success.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::Command;

use anyhow::Result;

#[cfg(not(test))]
use super::Plan;
use super::{HARD_FAILURE_EXIT, PlanError, openssh};

/// Tier 3: hand the original invocation to the OS OpenSSH client.
#[cfg(not(test))]
pub fn run_direct(plan: &Plan) -> Result<i32> {
    let program = match openssh::discover_for(plan.role) {
        Ok(program) => program,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    if let Some(warning) = plan.explain.iter().find(|line| line.key == "warning") {
        eprintln!("{}: warning: {}", plan.role.program(), warning.value);
    }
    exec_program_as(&program, Some(OsStr::new(plan.role.program())), &plan.argv)
}

/// Replace this process with `program` when the platform allows it. `argv0`
/// restores the role name the user invoked (`ssh`, `scp`, `sftp`) without
/// changing the executable that runs. A missing or unusable binary is the
/// spec's hard failure (255); it never falls back to another tier.
pub fn exec_program_as(program: &Path, argv0: Option<&OsStr>, argv: &[OsString]) -> Result<i32> {
    exec_program_as_with_env(program, argv0, argv, &[], super::Tier::Direct)
}

/// Same replacement contract, with explicit child environment entries layered
/// over the inherited environment (the bridge key path travels this way).
pub fn exec_program_as_with_env(
    program: &Path,
    argv0: Option<&OsStr>,
    argv: &[OsString],
    extra_env: &[(OsString, OsString)],
    tier: super::Tier,
) -> Result<i32> {
    if openssh::is_self_path(program) {
        return Ok(hard_failure(
            role_from_argv0(argv0, program),
            &PlanError::Recursion,
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        let mut command = command(program, argv0, argv, extra_env);
        if tier == super::Tier::Bridged && role_from_argv0(argv0, program) == super::Role::Sftp {
            return Ok(match wait_for_sftp(&mut command) {
                Ok(status) => status,
                Err(error) => {
                    eprintln!("sftp: {error}");
                    HARD_FAILURE_EXIT
                }
            });
        }
        // `exec` only returns when the image could not be replaced; a status
        // observed here is always a local failure, not the SSH client's.
        let error = command.exec();
        // `Command::exec` applies the child SIGPIPE disposition before replacing
        // the image. A failed `execve` leaves that disposition behind, so put the
        // runtime's ignore back before returning to the caller.
        unsafe {
            libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        }
        eprintln!("{}: {error}", role_name(program));
        Ok(HARD_FAILURE_EXIT)
    }
    #[cfg(not(unix))]
    {
        let _ = tier;
        spawn_wait_with_env(program, argv0, argv, extra_env)
    }
}

/// OpenSSH can return zero after SIGINT during `put`. A group interrupt can
/// instead close the SSH transport first, yielding SIGPIPE or a transport
/// error. Report the same transfer failure in all three cases.
#[cfg(unix)]
fn wait_for_sftp(command: &mut Command) -> std::io::Result<i32> {
    use std::os::unix::process::ExitStatusExt;

    use libc::{SIGCHLD, SIGHUP, SIGINT, SIGPIPE, SIGQUIT, SIGTERM};
    use signal_hook::iterator::Signals;

    // Subscribe before spawn so even an immediate interrupt or exit wakes us.
    // Keep the foreground process group and terminal ownership unchanged.
    let mut signals = Signals::new([SIGINT, SIGHUP, SIGTERM, SIGQUIT, SIGCHLD])?;
    let mut child = swactor_process::command_spawn(command)?;
    let mut interrupted = false;
    loop {
        for signal in signals.wait() {
            if signal != SIGCHLD {
                interrupted |= signal == SIGINT;
                // A caller may signal only the shim. Forward to the client,
                // never the caller's process group. The child has not been
                // reaped yet, so its PID cannot have been reused.
                unsafe { libc::kill(child.id() as libc::pid_t, signal) };
            }
        }
        if let Some(status) = swactor_process::child_try_wait(&mut child)? {
            // SIGINT can arrive between draining the wakeup and reaping.
            if interrupted
                || signals.pending().any(|s| s == SIGINT)
                || status.signal() == Some(SIGPIPE)
            {
                return Ok(1);
            }
            return Ok(status_code(status));
        }
    }
}

/// Spawn with inherited stdio and propagate the child's status. Exposed so the
/// non-Unix executor and tests exercise the same status mapping.
#[cfg(any(not(unix), test))]
pub fn spawn_wait(program: &Path, argv0: Option<&OsStr>, argv: &[OsString]) -> Result<i32> {
    spawn_wait_with_env(program, argv0, argv, &[])
}

#[cfg(any(not(unix), test))]
pub fn spawn_wait_with_env(
    program: &Path,
    argv0: Option<&OsStr>,
    argv: &[OsString],
    extra_env: &[(OsString, OsString)],
) -> Result<i32> {
    let mut command = command(program, argv0, argv, extra_env);
    match swactor_process::command_status(&mut command) {
        Ok(status) => Ok(status_code(status)),
        Err(error) => {
            eprintln!("{}: {error}", role_name(program));
            Ok(HARD_FAILURE_EXIT)
        }
    }
}

fn command(
    program: &Path,
    argv0: Option<&OsStr>,
    argv: &[OsString],
    extra_env: &[(OsString, OsString)],
) -> Command {
    let mut command = Command::new(program);
    #[cfg(unix)]
    if let Some(argv0) = argv0 {
        use std::os::unix::process::CommandExt;
        command.arg0(argv0);
    }
    #[cfg(not(unix))]
    let _ = argv0;
    command.args(argv);
    command.envs(extra_env.iter().map(|(key, value)| (key, value)));
    command
}

pub fn status_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    HARD_FAILURE_EXIT
}

fn role_name(program: &Path) -> String {
    program
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| program.display().to_string())
}

fn role_from_argv0(argv0: Option<&OsStr>, program: &Path) -> super::Role {
    argv0
        .and_then(super::Role::from_argv0)
        .or_else(|| program.file_name().and_then(super::Role::from_argv0))
        .unwrap_or(super::Role::Ssh)
}

fn hard_failure(role: super::Role, error: &PlanError) -> i32 {
    eprintln!("{}: {error}", role.program());
    HARD_FAILURE_EXIT
}

/// One-byte setup pipe shared by the `-f` parent and its re-executed child.
/// It never changes the delegated execution contract above: delegation still
/// replaces the image or spawns and waits, and still maps status through
/// [`status_code`].
#[cfg(all(unix, not(test)))]
pub(crate) mod process {

    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    /// Child setup completed: session, forwards, and stdin are in place.
    const SETUP_OK: u8 = 1;

    /// Parent-side read end of the child setup pipe.
    pub(crate) struct StatusReader(Option<OwnedFd>);

    /// Child-side write end of the child setup pipe.
    pub(crate) struct StatusWriter(Option<OwnedFd>);

    /// Create the one-byte pipe a detached child uses to report setup.
    pub(crate) fn status_pipe() -> io::Result<(StatusReader, StatusWriter)> {
        let mut descriptors: [RawFd; 2] = [-1; 2];
        // SAFETY: `descriptors` holds two writable file-descriptor slots.
        if unsafe { libc::pipe(descriptors.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let read = match above_stdio(descriptors[0]) {
            Ok(read) => read,
            Err(error) => {
                // SAFETY: the second pipe end is still open and owned here.
                unsafe { libc::close(descriptors[1]) };
                return Err(error);
            }
        };
        let write = match above_stdio(descriptors[1]) {
            Ok(write) => write,
            Err(error) => {
                drop(read);
                return Err(error);
            }
        };
        Ok((StatusReader(Some(read)), StatusWriter(Some(write))))
    }

    /// Move a private descriptor above the three standard streams. `-f` may
    /// start with stdio closed, and pipe/open must never occupy fd 0-2: the
    /// detached child redirects stdin and leaves stdout/stderr untouched.
    fn above_stdio(descriptor: RawFd) -> io::Result<OwnedFd> {
        if descriptor > libc::STDERR_FILENO {
            // SAFETY: the caller transfers ownership of this descriptor.
            return Ok(unsafe { OwnedFd::from_raw_fd(descriptor) });
        }
        // SAFETY: fcntl duplicates the open descriptor above stdio.
        let duplicate = unsafe { libc::fcntl(descriptor, libc::F_DUPFD, libc::STDERR_FILENO + 1) };
        if duplicate < 0 {
            let error = io::Error::last_os_error();
            // SAFETY: the original descriptor is still open and owned here.
            unsafe { libc::close(descriptor) };
            return Err(error);
        }
        // SAFETY: the duplicate is now the only copy this module needs.
        unsafe { libc::close(descriptor) };
        // SAFETY: fcntl returned a fresh descriptor owned by this function.
        Ok(unsafe { OwnedFd::from_raw_fd(duplicate) })
    }

    impl StatusReader {
        /// Block until the child reports setup. EOF before any report means the
        /// child died during setup, which counts as failure, never success.
        pub(crate) fn wait_for_setup(&mut self) -> io::Result<bool> {
            let Some(descriptor) = self.0.take() else {
                return Ok(false);
            };
            loop {
                let mut byte = 0u8;
                // SAFETY: `byte` is one writable byte and `descriptor` is open.
                let read = unsafe {
                    libc::read(
                        descriptor.as_raw_fd(),
                        &mut byte as *mut u8 as *mut libc::c_void,
                        1,
                    )
                };
                if read == 1 {
                    return Ok(byte == SETUP_OK);
                }
                if read == 0 {
                    return Ok(false);
                }
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
        }
    }

    impl StatusWriter {
        /// The inherited write descriptor passed to the re-executed child.
        pub(crate) fn raw_fd(&self) -> RawFd {
            self.0
                .as_ref()
                .expect("status writer is live before spawn")
                .as_raw_fd()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn child_status_is_propagated() {
        let status = spawn_wait(
            Path::new("/bin/sh"),
            Some(OsStr::new("sh")),
            &[OsString::from("-c"), OsString::from("exit 7")],
        )
        .unwrap();
        assert_eq!(status, 7);
    }

    #[cfg(unix)]
    #[test]
    fn a_signalled_child_is_reported_as_128_plus_signal() {
        let status = spawn_wait(
            Path::new("/bin/sh"),
            Some(OsStr::new("sh")),
            &[OsString::from("-c"), OsString::from("kill -TERM $$")],
        )
        .unwrap();
        assert_eq!(status, 143);
    }

    #[cfg(unix)]
    #[test]
    fn bridged_sftp_reports_interrupted_transfers() {
        use std::os::unix::process::CommandExt;

        // Install process-wide handlers only in an isolated test subprocess.
        const CASE: &str = "SWITCHBOARD_TEST_SFTP_CASE";
        let cases = [
            ("exit 0", 0),
            ("exit 7", 7),
            (r#"trap 'exit 0' INT; kill -INT "$SHIM_PID"; exit 0"#, 1),
            ("trap '' INT; kill -INT 0; exit 255", 1),
            ("trap '' INT; kill -INT 0; kill -PIPE $$", 1),
        ];
        if let Ok(index) = std::env::var(CASE) {
            let script = cases[index.parse::<usize>().unwrap()].0;
            let pid = std::process::id();
            assert_eq!(unsafe { libc::getpgrp() }, pid as libc::pid_t);
            let status = exec_program_as_with_env(
                Path::new("/bin/sh"),
                Some(OsStr::new("sftp")),
                &[OsString::from("-c"), script.into()],
                &[(OsString::from("SHIM_PID"), pid.to_string().into())],
                super::super::Tier::Bridged,
            )
            .unwrap();
            std::process::exit(status);
        }

        for (index, (script, expected)) in cases.into_iter().enumerate() {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .process_group(0)
                .arg("bridged_sftp_reports_interrupted_transfers")
                .env(CASE, index.to_string());
            let status = swactor_process::command_status(&mut command).unwrap();
            assert_eq!(status.code(), Some(expected), "{script}");
        }
    }

    #[test]
    fn a_missing_program_is_a_hard_failure() {
        let status = exec_program_as(
            Path::new("/nonexistent/openssh-client"),
            Some(OsStr::new("ssh")),
            &[OsString::from("-V")],
        )
        .unwrap();
        assert_eq!(status, HARD_FAILURE_EXIT);
    }

    #[test]
    fn never_execs_ourselves() {
        let current_exe = std::env::current_exe().unwrap();
        let status = exec_program_as(
            &current_exe,
            Some(OsStr::new("ssh")),
            &[OsString::from("--version")],
        )
        .unwrap();
        assert_eq!(status, HARD_FAILURE_EXIT);
    }
}
