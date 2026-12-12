//! Process-level fixture for native `-f` detach.
//!
//! The shim lives in the binary, so this test target includes the real
//! `types.rs`, `exec.rs`, and `detach.rs` sources. Only the wire `Family` enum,
//! OpenSSH discovery, and the argv lane's `fork_flag` are stubbed; the last is
//! exercised with an explicit request because its precedence lives in
//! `argv.rs`.
//!
//! Native detach re-executes the shim instead of forking the engine. This
//! fixture drives the same status-pipe and `setsid` machinery with a shell
//! child, then checks that the parent returned after setup, that the child is
//! a session leader with `/dev/null` on stdin, and that the child keeps
//! running after the parent's success.
#![cfg(unix)]
#![allow(dead_code)]

use std::ffi::OsString;
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};

#[path = "../src/sshshim/types.rs"]
mod types;

// `types.rs` only needs the address-family enum from the wire module.
mod protocol {
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum Family {
        #[default]
        Any,
        Inet,
        Inet6,
    }
}

pub use types::*;

// `detach.rs` asks the argv lane for `-f` precedence; this fixture exercises
// the pure usage-boundary check and the process mechanics, not argv parsing.
mod argv {
    use super::ParsedInvocation;

    pub fn fork_flag(_parsed: &ParsedInvocation) -> bool {
        false
    }
}

// `exec.rs` keeps its delegation discovery and self-recursion check; the
// process primitives under test do not use either.
mod openssh {
    use std::path::{Path, PathBuf};

    use super::{PlanError, Role};

    pub fn discover_for(_role: Role) -> Result<PathBuf, PlanError> {
        Err(PlanError::MissingOpenSsh)
    }

    pub fn is_self_path(path: &Path) -> bool {
        std::env::current_exe().is_ok_and(|current| current == path)
    }
}

#[path = "../src/sshshim/detach.rs"]
mod detach;
#[path = "../src/sshshim/exec.rs"]
mod exec;

fn unix_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut descriptors = [-1; 2];
    // SAFETY: the array holds two writable descriptor slots.
    if unsafe { libc::pipe(descriptors.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: pipe returned two fresh descriptors owned by the caller.
    Ok(unsafe {
        (
            OwnedFd::from_raw_fd(descriptors[0]),
            OwnedFd::from_raw_fd(descriptors[1]),
        )
    })
}

fn wait_child(pid: i32) -> i32 {
    loop {
        let mut status = 0;
        // SAFETY: waitpid writes one status for the child pid.
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        if waited == pid {
            return status;
        }
        if waited < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        panic!("waitpid({pid}) failed: {}", std::io::Error::last_os_error());
    }
}

fn spawn_shell(status_script: &str, marker_fd: Option<RawFd>) -> (i32, i32) {
    let mut command = Command::new("/bin/sh");
    command.arg("-c").arg(status_script);
    if let Some(marker_fd) = marker_fd {
        command.env("DTCH_MARKER_FD", marker_fd.to_string());
    }
    command.stdin(Stdio::null());
    command.stdout(Stdio::inherit());
    command.stderr(Stdio::inherit());
    // SAFETY: pre_exec runs after fork; setsid is async-signal-safe.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    detach::spawn_command_for_test(&mut command).expect("spawn detached child")
}

#[test]
fn parent_returns_after_setup_and_the_child_owns_the_session() {
    let parent_stdout = std::fs::read_link("/proc/self/fd/1").expect("parent stdout");
    let parent_stderr = std::fs::read_link("/proc/self/fd/2").expect("parent stderr");
    let (marker_read, marker_write) = unix_pipe().expect("marker pipe");

    let script = r#"
        [ "$(readlink /proc/self/fd/0)" = "/dev/null" ] || exit 11
        printf '\1' > "/proc/self/fd/$SWITCHBOARD_DETACH_STATUS_FD" || exit 12
        printf running > "/proc/self/fd/$DTCH_MARKER_FD" || exit 13
        sleep 30
        exit 7
    "#;
    let (status, pid) = spawn_shell(script, Some(marker_write.as_raw_fd()));
    drop(marker_write);

    assert_eq!(status, 0, "successful child setup must yield parent 0");
    assert_eq!(
        // SAFETY: getsid only reads the target's session id.
        unsafe { libc::getsid(pid) },
        pid,
        "detached child must be a session leader"
    );
    // The child is parked on `sleep`, not finished.
    let mut raw_status = 0;
    assert_eq!(
        // SAFETY: WNOHANG only observes the child.
        unsafe { libc::waitpid(pid, &mut raw_status, libc::WNOHANG) },
        0,
        "parent returned after the child finished"
    );

    let mut marker_read = std::fs::File::from(marker_read);
    let mut marker = [0u8; 7];
    marker_read
        .read_exact(&mut marker)
        .expect("child marker after setup");
    assert_eq!(&marker, b"running");
    assert_eq!(
        std::fs::read_link(format!("/proc/{pid}/fd/0")).expect("child stdin"),
        std::path::PathBuf::from("/dev/null"),
        "stdin must be /dev/null"
    );
    assert_eq!(
        std::fs::read_link(format!("/proc/{pid}/fd/1")).expect("child stdout"),
        parent_stdout,
        "stdout must be inherited"
    );
    assert_eq!(
        std::fs::read_link(format!("/proc/{pid}/fd/2")).expect("child stderr"),
        parent_stderr,
        "stderr must be inherited"
    );

    // SAFETY: SIGTERM is delivered to the child's session process group.
    unsafe { libc::kill(-pid, libc::SIGTERM) };
    let finished = wait_child(pid);
    assert!(libc::WIFSIGNALED(finished), "{finished}");
}

#[test]
fn parent_reports_child_setup_failure() {
    let (status, pid) = spawn_shell("exit 9", None);
    assert_eq!(status, 255, "failed child setup must yield parent 255");
    let finished = wait_child(pid);
    assert!(libc::WIFEXITED(finished));
    assert_eq!(libc::WEXITSTATUS(finished), 9);
}

#[test]
fn ready_report_is_one_byte_and_closes_the_descriptor() {
    let (read, write) = unix_pipe().expect("status pipe");
    // Duplicate because report_ready takes ownership of the descriptor.
    // SAFETY: dup returns a fresh descriptor for the same pipe end.
    let duplicate = unsafe { libc::dup(write.as_raw_fd()) };
    assert!(duplicate >= 0);
    detach::report_ready_for_test(duplicate);
    drop(write);

    let mut read = std::fs::File::from(read);
    let mut byte = 0u8;
    read.read_exact(std::slice::from_mut(&mut byte))
        .expect("status byte");
    assert_eq!(byte, 1);
}

#[test]
fn detach_requires_no_terminal_and_no_stdio_forward() {
    assert!(matches!(
        detach::validate_request(
            &sample_plan(&[], TtyMode::Auto, TtyMode::Auto, Vec::new()),
            true
        ),
        Ok(true)
    ));
    assert!(matches!(
        detach::validate_request(
            &sample_plan(&[], TtyMode::Auto, TtyMode::Auto, Vec::new()),
            false
        ),
        Ok(false)
    ));

    // Explicit `-t`.
    assert!(matches!(
        detach::validate_request(
            &sample_plan(&[], TtyMode::Force, TtyMode::Auto, Vec::new()),
            true
        ),
        Err(PlanError::Usage(_))
    ));

    // Config `RequestTTY force` with an automatic CLI decision.
    assert!(matches!(
        detach::validate_request(
            &sample_plan(&[], TtyMode::Auto, TtyMode::Force, Vec::new()),
            true
        ),
        Err(PlanError::Usage(_))
    ));

    // An explicit `-T` beats the config, so there is no terminal.
    assert!(matches!(
        detach::validate_request(
            &sample_plan(&[], TtyMode::Never, TtyMode::Force, Vec::new()),
            true
        ),
        Ok(true)
    ));

    // `-W` appears as its parsed option and as an unbound forward.
    assert!(matches!(
        detach::validate_request(
            &sample_plan(
                &[("stdioforward", Some("host:22"))],
                TtyMode::Auto,
                TtyMode::Auto,
                Vec::new()
            ),
            true
        ),
        Err(PlanError::Usage(_))
    ));
    assert!(matches!(
        detach::validate_request(
            &sample_plan(
                &[],
                TtyMode::Auto,
                TtyMode::Auto,
                vec![ForwardSpec {
                    bind: None,
                    dial: DialSpec::Tcp {
                        host: "host".to_owned(),
                        port: 22,
                    },
                }]
            ),
            true
        ),
        Err(PlanError::Usage(_))
    ));
}

fn sample_plan(
    options: &[(&str, Option<&str>)],
    tty: TtyMode,
    config_tty: TtyMode,
    forwards: Vec<ForwardSpec>,
) -> Plan {
    let mut parsed = ParsedInvocation::empty(Role::Ssh, vec![OsString::from("host")]);
    parsed.options = options
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.map(str::to_owned)))
        .collect();
    parsed.tty = tty;
    parsed.forwards = forwards;
    Plan {
        role: Role::Ssh,
        tier: Tier::Native,
        argv: parsed.argv.clone(),
        target: Some(Target::Name("host".to_owned())),
        host: EffectiveHost {
            request_tty: config_tty,
            ..EffectiveHost::empty("host")
        },
        required: std::collections::BTreeSet::new(),
        parsed,
        explain: Vec::new(),
    }
}
