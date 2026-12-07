//! Targeted production-binary regression, separate from the fleet campaigns.
use std::ffi::{CStr, OsStr};
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use crate::case::{
    Expected, GENERATOR_VERSION, Inputs, Lane, Limits, Node, Plan, Profile, SCHEMA_VERSION, Stream,
};
use crate::evidence::{Evidence, save_plan};
use crate::fleet::{
    Fleet, REMOTE_ID_COMMAND, Remote, Result, Session, check, fail, io_fail, pid_namespace,
    wire_frame,
};

mod copy_quic;
pub(crate) mod idle_profile;

struct PrivateRoot(PathBuf);

impl PrivateRoot {
    fn new() -> io::Result<Self> {
        let mut template = *b"/tmp/swactor-shell-XXXXXX\0";
        let path = unsafe { libc::mkdtemp(template.as_mut_ptr().cast()) };
        if path.is_null() {
            return Err(io::Error::last_os_error());
        }
        let path = unsafe { CStr::from_ptr(path) };
        Ok(Self(PathBuf::from(OsStr::from_bytes(path.to_bytes()))))
    }
}

impl Drop for PrivateRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn run(binary: &str) {
    with_private_fleet(
        binary,
        40,
        [
            (0, "operator"),
            (1, "member"),
            (2, "untouched"),
            (3, "masked"),
        ],
        exercise,
    )
    .unwrap_or_else(|error| panic!("{error}"));
}

pub fn traced_exec(binary: &str) {
    with_private_fleet(binary, 40, [(0, "operator"), (1, "member")], |mut fleet| {
        fleet.start(0)?;
        fleet.start(1)?;
        fleet.membership(1, true)?;
        for code in [0, 37] {
            let report = fleet.root.join(format!("exec-{code}.html"));
            let mut command = fleet.command(0);
            command
                .args(["trace", "exec", &fleet.nodes[&1].public, "--out"])
                .arg(&report)
                .args([
                    "--",
                    "/bin/sh",
                    "-c",
                    r#"printf 'out\000\377'; printf '\376\000err' >&2; exit "$1""#,
                    "trace-exec",
                ])
                .arg(code.to_string());
            let client = fleet.spawn(command, "trace-exec")?;
            fleet.eof(client);
            fleet.expect(
                client,
                code,
                &Expected::Bytes(b"out\0\xff".to_vec()),
                &Expected::Bytes(b"\xfe\0err".to_vec()),
            )?;
            fleet.discard(client);
            if code == 0 {
                let html = fs::read_to_string(&report).map_err(|e| io_fail("trace-report", e))?;
                check(
                    html.contains("<title>Switchboard trace report</title>"),
                    "html-report",
                    "trace-exec",
                    "expected a Switchboard HTML report",
                )?;
            } else {
                check(
                    !report.exists() && !report.with_extension("jsonl").exists(),
                    "aborted-trace",
                    "trace-exec",
                    "remote failure published a report or trace",
                )?;
            }
        }
        fleet.shutdown()
    })
    .unwrap_or_else(|error| panic!("{error}"));
}

fn with_private_fleet<const N: usize, T>(
    binary: &str,
    case_seconds: u64,
    nodes: [(u32, &str); N],
    exercise: impl FnOnce(Fleet<'_>) -> Result<T>,
) -> Result<T> {
    let root = PrivateRoot::new().map_err(|e| io_fail("private Switchboard fixture", e))?;
    let root = &root.0;
    let limits = Limits {
        operation_seconds: 10,
        case_seconds,
        ..Limits::default()
    };
    let plan = Plan {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        profile: Profile::Regression,
        lane: Lane::Linux,
        limits,
        cases: Vec::new(),
    };
    save_plan(root, &plan)?;
    let mut evidence = Evidence::new(root, &plan)?;
    let nodes = nodes.map(|(id, name)| Node {
        id,
        name: name.into(),
    });
    let inputs = Inputs {
        binary: binary.into(),
        windows_binary: None,
        image: None,
        shell: None,
    };
    let fleet = Fleet::new(&inputs, &nodes, &plan.limits, &mut evidence, root, 0)?;
    exercise(fleet)
}

fn exercise(mut fleet: Fleet<'_>) -> Result<()> {
    fleet.start(1)?;
    copy_quic::member_ingress(&mut fleet)?;
    for node in [0, 2] {
        fleet.start(node)?;
    }
    fleet.membership(1, true)?;
    fleet.membership(2, true)?;
    file_copy(&mut fleet)?;
    copy_quic::operator_relay(&mut fleet)?;

    cancel_under_backpressure(&mut fleet, 1)?;

    let sibling = hold_connect(&mut fleet, 1)?;
    let (client, detached) = detached_exec(&mut fleet, 1, "normal")?;
    fleet.send(client, b"release\n", 4096)?;
    fleet.eof(client);
    fleet.expect(
        client,
        23,
        &Expected::Bytes(b"exec\0stdout\n".to_vec()),
        &Expected::Bytes(b"exec\xffstderr\n".to_vec()),
    )?;
    fleet.gone(&detached)?;
    finish_connect(&mut fleet, sibling)?;

    let unrelated = hold_connect(&mut fleet, 2)?;
    let (client, detached) = detached_exec(&mut fleet, 1, "killed")?;
    // Leave this exec blocked on stdin until after observing the child die.
    // The trigger is SIGKILL to the member itself, not closing the client.
    fleet.stop(1, true)?;
    fleet.gone(&detached)?;
    finish_connect(&mut fleet, unrelated)?;
    fleet.discard(client);

    missing_backend(&mut fleet)?;
    fleet.shutdown()
}

fn file_copy(fleet: &mut Fleet<'_>) -> Result<()> {
    const NAME: &str = "copy [literal].bin";
    let operator = fleet.nodes[&0].home.clone();
    let member = fleet.nodes[&1].home.clone();
    let target = fleet.nodes[&1].public.clone();
    let source = operator.join(NAME);
    let received = member.join(NAME);
    let destination = operator.join("download.bin");
    let bytes: Vec<_> = (0..256 * 1024 + 3).map(|i| (i % 251) as u8).collect();
    fs::write(&source, &bytes).map_err(|e| io_fail("copy-source", e))?;
    fs::write(&received, b"old upload").map_err(|e| io_fail("copy-upload-destination", e))?;
    fs::write(&destination, b"old download")
        .map_err(|e| io_fail("copy-download-destination", e))?;

    let mut denied = Vec::new();
    for field in [target.as_str(), NAME, NAME] {
        denied.extend_from_slice(&(field.len() as u16).to_be_bytes());
        denied.extend_from_slice(field.as_bytes());
    }
    denied.extend_from_slice(&0u64.to_be_bytes());
    fleet.network_attempt(iroh::SecretKey::generate(), wire_frame(27, &denied), true)?;
    check(
        fs::read(&received).map_err(|e| io_fail("copy-denied-destination", e))? == b"old upload",
        "copy-authority",
        "file-copy",
        "an unpinned peer changed the destination",
    )?;

    let mut upload = fleet.command(0);
    upload.arg("cp").arg(&source).arg(format!("{target}:./"));
    let mut download = fleet.command(0);
    download
        .arg("cp")
        .arg(format!("{target}:{NAME}"))
        .arg(&destination);
    for (command, file) in [(upload, received), (download, destination)] {
        let client = fleet.spawn(command, "file-copy")?;
        fleet.eof(client);
        fleet.expect(client, 0, &Expected::Empty, &Expected::Empty)?;
        fleet.discard(client);
        check(
            fs::read(file).map_err(|e| io_fail("copy-content", e))? == bytes,
            "copy-content",
            "file-copy",
            "published content differs from the source",
        )?;
    }
    Ok(())
}

fn cancel_under_backpressure(fleet: &mut Fleet<'_>, node: u32) -> Result<()> {
    const SESSION: u32 = 1;
    const ROLE: &str = "exec-output-pressure";
    let sibling = hold_connect(fleet, node)?;
    let idle = shared_wire(fleet, node, None)?;
    let mut command = exec(fleet, node);
    command.args([
        "/bin/sh",
        "-c",
        &format!(
            "{REMOTE_ID_COMMAND} >&2; IFS= read -r go || exit 91; exec /usr/bin/yes containment"
        ),
    ]);
    let client = fleet.spawn(command, ROLE)?;
    let remote = fleet.observe_remote(client, node, true)?;
    fleet.sessions.insert(
        SESSION,
        Session {
            process: client,
            node,
            remote,
            named: false,
            observed: true,
            done: false,
            cwd_changed: false,
            pressure: false,
            independent: false,
        },
    );
    // Arm the native pipe hold before releasing the real producer.
    fleet.processes.get_mut(&client).unwrap().withheld = Some(Stream::Stdout);
    fleet.send(client, b"go\n", 4096)?;
    fleet.eof(client);
    fleet.backpressure(SESSION, Stream::Stdout)?;
    shared_wire(fleet, node, Some(idle))?;

    let remote = fleet.sessions.remove(&SESSION).unwrap().remote;
    let pidfd = live_pidfd(&remote, ROLE)?;
    let start = Instant::now();
    fleet
        .processes
        .get_mut(&client)
        .unwrap()
        .signal(libc::SIGTERM)?;
    // Do not drain the full stdout pipe to make cancellation succeed.
    recover(fleet, node, client, &pidfd, ROLE, start)?;
    finish_connect(fleet, sibling)
}

// The flood must add bytes to the sibling's same QUIC connection. Otherwise
// surviving cancellation would only show isolation across dedicated connections.
fn shared_wire(fleet: &mut Fleet<'_>, node: u32, before: Option<(u64, u64)>) -> Result<(u64, u64)> {
    let end = fleet.limit();
    let operator = fleet.nodes[&0].public.clone();
    let member = fleet.nodes[&node].public.clone();
    loop {
        if let Some(snapshot) = fleet.snapshot("switchboard/observability")?
            && let Some(producer) = snapshot["producers"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|producer| producer["node"].as_str() == Some(&operator))
        {
            let mut connections = producer["wire"]["rows"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| &row["observation"])
                .filter(|row| {
                    row["peer"].as_str() == Some(&member)
                        && row["service_alpn"] == "swactor/shell/2"
                        && row["connected"] == true
                });
            if let Some(row) = connections.next() {
                check(
                    connections.next().is_none(),
                    "single-shell-connection",
                    ROLE_WIRE,
                    "multiple shared transports for the same member",
                )?;
                if let (Some(generation), Some(bytes)) =
                    (row["generation"].as_u64(), row["rx_bytes"].as_u64())
                    && before.is_none_or(|(previous, received)| {
                        generation == previous && bytes.saturating_sub(received) >= 1024
                    })
                {
                    return Ok((generation, bytes));
                }
            }
        }
        fleet.wait(end, "observe-shared-connection-traffic", ROLE_WIRE)?;
    }
}

const ROLE_WIRE: &str = "shared-shell-transport";

fn live_pidfd(remote: &Remote, role: &str) -> Result<OwnedFd> {
    // Fleet's Remote guards ownership on unwind. Poll a host pidfd directly
    // for the verdict, rather than inferring cleanup from CLI exit or telemetry.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, remote.pid, 0) };
    if fd < 0 {
        return Err(io_fail(role, io::Error::last_os_error()));
    }
    let pidfd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
    check(
        remote.running() && !pidfd_exited(&pidfd, role)?,
        "live-remote-before-fault",
        role,
        "owned remote process exited before the fault",
    )?;
    Ok(pidfd)
}

fn pidfd_exited(pidfd: &OwnedFd, role: &str) -> Result<bool> {
    let mut ready = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    if unsafe { libc::poll(&mut ready, 1, 0) } < 0 {
        return Err(io_fail(role, io::Error::last_os_error()));
    }
    Ok(ready.revents & libc::POLLIN != 0)
}

fn recover(
    fleet: &mut Fleet<'_>,
    node: u32,
    client: u64,
    pidfd: &OwnedFd,
    role: &str,
    start: Instant,
) -> Result<()> {
    let end = fleet.limit();
    let (mut client_exit, mut remote_exit) = (None, None);
    let (client_exit, remote_exit) = loop {
        let elapsed = start.elapsed();
        if client_exit.is_none() && fleet.processes[&client].status.is_some() {
            client_exit = Some(elapsed);
        }
        if remote_exit.is_none() && pidfd_exited(pidfd, role)? {
            remote_exit = Some(elapsed);
        }
        if let (Some(client_exit), Some(remote_exit)) = (client_exit, remote_exit) {
            break (client_exit, remote_exit);
        }
        fleet.wait(end, "client-exit-and-remote-cleanup", role)?;
    };
    fleet.expect(client, 130, &Expected::Any, &Expected::Any)?;
    fleet.discard(client);

    let mut command = exec(fleet, node);
    command.args(["/bin/echo", "fresh-exec"]);
    let fresh = fleet.spawn(command, "fresh-exec")?;
    fleet.eof(fresh);
    fleet.expect(
        fresh,
        0,
        &Expected::Bytes(b"fresh-exec\n".to_vec()),
        &Expected::Empty,
    )?;
    fleet.discard(fresh);
    eprintln!(
        "containment/{role}: client exit {} ms, remote cleanup {} ms, fresh exec {} ms",
        client_exit.as_millis(),
        remote_exit.as_millis(),
        start.elapsed().as_millis(),
    );
    Ok(())
}

fn hold_connect(fleet: &mut Fleet<'_>, node: u32) -> Result<u64> {
    let target = fleet.nodes[&node].public.clone();
    let client = fleet.connect(&target)?;
    fleet.send(
        client,
        b"containment_sibling=survived; printf 'connected\\n'\n",
        4096,
    )?;
    fleet.marker(client, b"connected\n", false)?;
    Ok(client)
}

fn finish_connect(fleet: &mut Fleet<'_>, client: u64) -> Result<()> {
    fleet.send(
        client,
        b"printf '%s\\n' \"${containment_sibling:?}\"; exit 0\n",
        4096,
    )?;
    fleet.eof(client);
    fleet.expect(
        client,
        0,
        &Expected::Bytes(b"connected\nsurvived\n".to_vec()),
        &Expected::Empty,
    )?;
    fleet.discard(client);
    Ok(())
}

fn detached_exec(fleet: &mut Fleet<'_>, node: u32, case: &str) -> Result<(u64, Remote)> {
    // A unique argv-independent tag identifies the real, already exec'd sleep
    // from the host. Its lifetime exceeds both the case and observation fuses.
    let tag = fleet.root.join(case);
    let mut command = exec(fleet, node);
    command.args([
        "/bin/sh",
        "-c",
        "SWITCHBOARD_CONTAINMENT_CHILD=\"$1\" /usr/bin/setsid --fork /bin/sleep 60 </dev/null >/dev/null 2>&1 || exit 90; \
         IFS= read -r release || exit 91; \
         printf 'exec\\000stdout\\n'; printf 'exec\\377stderr\\n' >&2; exit 23",
        "containment-exec",
    ]);
    command.arg(&tag);
    let client = fleet.spawn(command, "exec")?;
    let tag = [
        b"SWITCHBOARD_CONTAINMENT_CHILD=".as_slice(),
        tag.as_os_str().as_bytes(),
    ]
    .concat();
    let end = fleet.limit();
    let detached = loop {
        let process = &fleet.processes[&client];
        if let Some(status) = process.status {
            return Err(fail(
                "detached-child-started",
                "exec",
                format!(
                    "client exited {status}: {}",
                    String::from_utf8_lossy(&process.err)
                ),
            ));
        }
        if let Some(detached) = Remote::find(|pid| {
            let proc = Path::new("/proc").join(pid.to_string());
            fs::read(proc.join("cmdline")).is_ok_and(|argv| argv == b"/bin/sleep\x0060\0")
                && fs::read(proc.join("environ"))
                    .is_ok_and(|vars| vars.split(|&b| b == 0).any(|var| var == tag.as_slice()))
        })? {
            break detached;
        }
        fleet.wait(end, "detached-child-started", "exec")?;
    };
    check(
        unsafe { libc::getsid(detached.pid as i32) } == detached.pid as i32,
        "detached-posix-session",
        "exec",
        "setsid child is not a session leader",
    )?;
    let host = pid_namespace(std::process::id()).map_err(|e| io_fail("host-pid-namespace", e))?;
    let child = pid_namespace(detached.pid).map_err(|e| io_fail("child-pid-namespace", e))?;
    check(
        host != child,
        "private-pid-namespace",
        "exec",
        "child shares the host PID namespace",
    )?;
    Ok((client, detached))
}

fn exec(fleet: &Fleet<'_>, node: u32) -> Command {
    let mut command = fleet.command(0);
    command.args(["exec", &fleet.nodes[&node].public, "--"]);
    command
}

fn missing_backend(fleet: &mut Fleet<'_>) -> Result<()> {
    // Mask the absolute backend path only in this member's mount namespace.
    // Keep a real shell outside the mask so remote execution could create the
    // marker if Switchboard incorrectly fell back to an uncontained launch.
    let shell = fleet.root.join("fixture-sh");
    fs::copy("/bin/sh", &shell).map_err(|e| io_fail("masked-shell", e))?;
    let mut member = fleet.command_with(3, Command::new("/usr/bin/bwrap"));
    member
        .args([
            "--unshare-user",
            "--die-with-parent",
            "--bind",
            "/",
            "/",
            "--tmpfs",
            "/usr/bin",
            "--",
        ])
        .arg(&shell)
        .args([
            "-c",
            "test ! -e /usr/bin/bwrap && exec \"$@\"",
            "masked-member",
        ])
        .arg(&fleet.binary);
    fleet.start_configured(3, member, &shell)?;
    fleet.membership(3, true)?;

    let marker = fleet.root.join("uncontained-marker");
    let mut command = exec(fleet, 3);
    command
        .arg(shell)
        .args(["-c", "printf 'ran\\n' > \"$1\"", "marker"])
        .arg(&marker);
    let client = fleet.spawn(command, "masked-exec")?;
    fleet.eof(client);
    fleet.expect(
        client,
        1,
        &Expected::Empty,
        &Expected::Contains("start Linux shell scope".into()),
    )?;
    check(
        fs::metadata(marker).is_err_and(|error| error.kind() == io::ErrorKind::NotFound),
        "no-uncontained-launch",
        "masked-exec",
        "remote command created the marker without a namespace backend",
    )?;
    fleet.stop(3, true)
}
