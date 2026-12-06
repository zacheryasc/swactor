use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net::UnixStream as LocalStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, anyhow, bail, ensure};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::{Errno, FdFlags, fcntl_setfd};
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde::{Deserialize, Serialize};
use swactor_engine::BlockingWorkSender;
use swactor_process::{
    DetachedProcess, ProcessOutput, ProcessSpawnResources, ProcessSpec, TerminalSize, child_wait,
    command_spawn, spawn_process_stream_with_resources, spawn_terminal_stream_with_resources,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest, unix::AsyncFd};
use tokio::net::UnixStream;

use super::{ShellInput, ShellSession};

const INIT_MODE: &str = "__shell_namespace_init";
const GUARD_MODE: &str = "__shell_namespace_guard";
const CONTROL_FD: RawFd = 3;
const PIDFD: u8 = 1;
const ARMED: u8 = 2;
const GO: u8 = 3;
const STARTED: u8 = 4;
const START_FAILED: u8 = 5;
const SEALED: u8 = 6;

pub(super) struct NativeSession {
    // Keep the lease ahead of the stream: dropping the session cuts it even if
    // joining the output supervisor blocks. Neither descriptor is user stdio.
    startup: Option<Startup>,
    lease: Option<NativeLease>,
    exit: Option<ExitReport>,
    pub(super) shell: ShellSession,
}

struct Startup {
    control: UnixStream,
    helper: String,
    request: Vec<u8>,
}

impl NativeSession {
    pub(super) fn begin(
        blocking: BlockingWorkSender,
        spec: ProcessSpec,
        size: Option<TerminalSize>,
    ) -> Result<Self> {
        let helper = std::env::current_exe()
            .context("locate Switchboard namespace helper")?
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow!("Switchboard helper path must be UTF-8"))?;
        let launch = Launch {
            command: spec.command,
            args: spec.args,
            env: spec.env,
            working_dir: spec.working_dir.map(|dir| dir.into_os_string().into_vec()),
            terminal: size.is_some(),
        };
        // The helpers must not run with the command's environment, nor should
        // secrets in it appear in the Bubblewrap/namespace-init argv.
        let mut request = vec![0; size_of::<u32>()];
        serde_json::to_writer(&mut request, &launch).context("encode Linux shell launch")?;
        let len = u32::try_from(request.len() - size_of::<u32>())?;
        request[..size_of::<u32>()].copy_from_slice(&len.to_be_bytes());
        request.push(GO);

        let (control, init) = local_pair().context("create Linux shell control socket")?;
        let mut resources =
            ProcessSpawnResources::new().with_descriptor(init.into(), CONTROL_FD)?;
        if size.is_some() {
            resources = resources.with_child_managed_terminal();
        }
        let args = [
            "--unshare-user",
            "--unshare-pid",
            "--disable-userns",
            "--die-with-parent",
            "--bind",
            "/",
            "/",
            // The private proc mount changes PID visibility, not device policy.
            "--dev-bind",
            "/dev",
            "/dev",
            "--proc",
            "/proc",
            "--cap-drop",
            "ALL",
            "--",
            &helper,
            INIT_MODE,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let wrapper = ProcessSpec {
            command: "/usr/bin/bwrap".to_owned(),
            args,
            env: HashMap::new(),
            working_dir: None,
            label: spec.label,
        };
        let (events, input) = match size {
            Some(size) => spawn_terminal_stream_with_resources(&blocking, wrapper, size, resources)
                .map(|(events, input)| (events, ShellInput::Terminal(input))),
            None => spawn_process_stream_with_resources(&blocking, wrapper, resources)
                .map(|(events, input)| (events, ShellInput::Pipe(input))),
        }
        .map_err(|error| anyhow!("start Linux shell scope: {error}"))?;
        Ok(Self {
            startup: Some(Startup {
                control,
                helper,
                request,
            }),
            lease: None,
            exit: None,
            shell: ShellSession { input, events },
        })
    }

    pub(super) async fn wait_started(&mut self) -> Result<()> {
        let Startup {
            mut control,
            helper,
            request,
        } = self
            .startup
            .take()
            .context("Linux shell startup already consumed")?;
        match self.shell.events.recv().await {
            Some(ProcessOutput::Started { .. }) => {}
            Some(ProcessOutput::SpawnFailed { error } | ProcessOutput::Error { error }) => {
                bail!("start Linux shell scope: {error}")
            }
            _ => bail!("Linux shell scope ended before starting"),
        }
        let pidfd = control
            .async_io(Interest::READABLE, || receive_pidfd(&control))
            .await
            .context("receive Linux PID namespace identity from Bubblewrap")?;
        self.lease = Some(NativeLease::arm(&helper, pidfd).await?);
        // The lease lives in `self` before any write can deliver GO. If this
        // future is cancelled, seal still has the independent scope identity.
        control
            .write_all(&request)
            .await
            .context("release Linux shell launch")?;
        match control
            .read_u8()
            .await
            .context("receive Linux shell launch status")?
        {
            STARTED => {
                self.exit = Some(ExitReport(control));
                Ok(())
            }
            START_FAILED => bail!("Linux shell command failed to start"),
            _ => bail!("invalid Linux shell launch status"),
        }
    }

    pub(super) fn into_running(self) -> Result<(ShellSession, NativeLease, ExitReport)> {
        let exit = self.exit.context("Linux shell did not finish starting")?;
        let lease = self.lease.context("Linux shell lease is not armed")?;
        Ok((self.shell, lease, exit))
    }

    pub(super) async fn seal(&mut self) -> Result<()> {
        drop(self.startup.take());
        drop(self.exit.take());
        if let Some(lease) = self.lease.as_mut() {
            lease.seal().await?;
            self.lease = None;
        }
        // Without an armed lease, GO could not have been sent, or a previous
        // seal already proved namespace exit.
        Ok(())
    }
}

pub(super) struct NativeLease {
    socket: UnixStream,
    pidfd: AsyncFd<OwnedFd>,
    guard: DetachedProcess,
}

impl NativeLease {
    async fn arm(helper: &str, pidfd: OwnedFd) -> Result<Self> {
        // SAFETY: the owned pidfd remains the same open descriptor while registered.
        // We only poll its exit readiness; no blocking I/O uses this registration.
        let pidfd = unsafe { AsyncFd::register_with_interest(pidfd, Interest::READABLE) }
            .context("register Linux PID namespace pidfd")?;
        let (mut socket, guard) = local_pair().context("create Linux shell guard lease")?;
        let mut command = Command::new(helper);
        command
            .arg(GUARD_MODE)
            .stdin(Stdio::from(OwnedFd::from(guard)))
            .stdout(Stdio::null());
        // SAFETY: the closure calls only async-signal-safe setsid before exec.
        unsafe { command.pre_exec(new_session) };
        // Do not set kill_on_drop or PDEATHSIG: lease EOF, not daemon life,
        // ends the guard. Tokio can reap it if startup is cancelled.
        let guard = DetachedProcess::start(command).context("start Linux shell namespace guard")?;
        socket
            .async_io(Interest::WRITABLE, || send_pidfd(&socket, pidfd.get_ref()))
            .await
            .context("deposit Linux PID namespace identity with guard")?;
        ensure!(
            socket
                .read_u8()
                .await
                .context("arm Linux shell namespace guard")?
                == ARMED,
            "invalid Linux shell guard arm acknowledgement"
        );
        Ok(Self {
            socket,
            pidfd,
            guard,
        })
    }

    pub(super) async fn seal(&mut self) -> Result<()> {
        // Half-close requests teardown without losing the acknowledgement. A
        // daemon crash closes both halves and invokes the same kill barrier.
        let acknowledged = async {
            self.socket.shutdown().await?;
            self.socket.read_u8().await
        }
        .await;
        if matches!(acknowledged, Ok(SEALED)) {
            let _ = self.guard.wait().await;
            return Ok(());
        }

        // If the guard died, retain ownership using the same exact pidfd, not
        // a numeric PID or the Bubblewrap wrapper's termination notification.
        kill_namespace(self.pidfd.get_ref()).context("kill Linux PID namespace without guard")?;
        loop {
            let mut readiness = self.pidfd.readable().await?;
            let now = Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            if namespace_exited(self.pidfd.get_ref(), Some(&now))? {
                return Ok(());
            }
            readiness.clear_ready();
        }
    }
}

pub(super) struct ExitReport(UnixStream);

impl ExitReport {
    pub(super) async fn wait(&mut self) -> Result<i32> {
        self.0
            .read_u8()
            .await
            .map(i32::from)
            .context("receive Linux shell exit status")
    }
}

#[derive(Serialize, Deserialize)]
struct Launch {
    command: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    working_dir: Option<Vec<u8>>,
    terminal: bool,
}

pub(crate) fn run_helper(mode: &str, mut args: impl Iterator<Item = String>) -> Result<()> {
    ensure!(
        args.next().is_none(),
        "unexpected Linux shell helper argument"
    );
    match mode {
        INIT_MODE => namespace_init(),
        GUARD_MODE => namespace_guard(),
        _ => bail!("unknown Linux shell helper mode"),
    }
}

fn namespace_init() -> Result<()> {
    ensure!(
        rustix::process::getpid().as_raw_pid() == 2
            && rustix::process::getppid() == Some(Pid::INIT),
        "Linux shell helper is not Bubblewrap's namespace child"
    );
    // Do not let the same-UID workload ptrace the trusted helper or steal its
    // control descriptor through procfs. Also prohibit privilege gains on exec.
    let zero: libc::c_ulong = 0;
    let one: libc::c_ulong = 1;
    // SAFETY: these prctl operations only set attributes of the current
    // process and take scalar arguments.
    unsafe {
        if libc::prctl(libc::PR_SET_DUMPABLE, zero, zero, zero, zero) < 0 {
            return Err(io::Error::last_os_error())
                .context("protect Linux namespace launch helper");
        }
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, one, zero, zero, zero) < 0 {
            return Err(io::Error::last_os_error()).context("bar privilege gains in Linux shell");
        }
    }
    let mut control = inherited_socket(CONTROL_FD)?;
    let pidfd = pidfd_open(Pid::INIT, PidfdFlags::empty()).context("open Linux namespace PID 1")?;
    send_pidfd(&control, &pidfd).context("return Linux namespace pidfd")?;
    drop(pidfd);

    let mut len = [0; size_of::<u32>()];
    control
        .read_exact(&mut len)
        .context("read Linux shell launch length")?;
    let mut request = vec![0; u32::from_be_bytes(len) as usize];
    control
        .read_exact(&mut request)
        .context("read Linux shell launch spec")?;
    let launch: Launch = serde_json::from_slice(&request).context("decode Linux shell launch")?;
    drop(request);
    let mut go = [0];
    control
        .read_exact(&mut go)
        .context("wait for Linux shell launch permission")?;
    ensure!(go == [GO], "invalid Linux shell launch permission");

    let mut command = Command::new(launch.command);
    command.args(launch.args).envs(launch.env);
    if let Some(dir) = launch.working_dir {
        command.current_dir(OsString::from_vec(dir));
    }
    if launch.terminal {
        // SAFETY: only async-signal-safe terminal syscalls run between fork
        // and exec. The PTY slave is already on fd 0, 1 and 2.
        unsafe { command.pre_exec(acquire_terminal) };
    }
    let mut child = match command_spawn(&mut command) {
        Ok(child) => child,
        Err(error) => {
            let _ = control.write_all(&[START_FAILED]);
            return Err(error).context("spawn Linux shell user command");
        }
    };
    control
        .write_all(&[STARTED])
        .context("report Linux shell launch")?;
    let status = child_wait(&mut child).context("wait for Linux shell command")?;
    let code = status
        .code()
        .or_else(|| status.signal().map(|sig| 128 + sig))
        .unwrap_or(1);
    // Report the real exit before its descendants release their output, and
    // before the host's seal can kill us and Bubblewrap's namespace init.
    control
        .write_all(&[u8::try_from(code).context("encode Linux shell exit status")?])
        .context("report Linux shell exit")?;
    // Keep the wrapper child alive until the guard seals the namespace. If
    // this child exits first, Bubblewrap can exit before reaping PID 1.
    let _ = control.read_exact(&mut [0]);
    std::process::exit(code);
}

fn namespace_guard() -> Result<()> {
    let mut lease = inherited_socket(libc::STDIN_FILENO)?;
    let pidfd = receive_pidfd(&lease).context("receive Linux namespace pidfd in guard")?;
    // Signal 0 checks that this host-side guard is permitted to signal this
    // exact process before it allows the daemon to send GO.
    // SAFETY: this syscall borrows a live pidfd and accepts a null siginfo.
    if unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            0,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    } < 0
    {
        return Err(io::Error::last_os_error()).context("verify Linux namespace signal permission");
    }
    if lease.write_all(&[ARMED]).is_ok() {
        // EOF is the request. Any unexpected data or read failure also seals.
        let _ = lease.read_exact(&mut [0]);
    }
    kill_namespace(&pidfd).context("kill Linux namespace PID 1")?;
    ensure!(
        namespace_exited(&pidfd, None)?,
        "Linux namespace exit was not observed"
    );
    let _ = lease.write_all(&[SEALED]);
    Ok(())
}

fn kill_namespace(pidfd: &OwnedFd) -> Result<(), Errno> {
    match pidfd_send_signal(pidfd, Signal::KILL) {
        Ok(()) | Err(Errno::SRCH) => Ok(()),
        Err(error) => Err(error),
    }
}

fn namespace_exited(pidfd: &OwnedFd, timeout: Option<&Timespec>) -> io::Result<bool> {
    let mut fds = [PollFd::new(pidfd, PollFlags::IN)];
    loop {
        match poll(&mut fds, timeout) {
            Ok(0) => return Ok(false),
            Ok(_) if fds[0].revents().intersects(PollFlags::IN | PollFlags::HUP) => {
                return Ok(true);
            }
            Ok(_) => return Err(io::Error::other("invalid Linux namespace pidfd readiness")),
            Err(Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn local_pair() -> io::Result<(UnixStream, LocalStream)> {
    let (host, helper) = LocalStream::pair()?;
    host.set_nonblocking(true)?;
    Ok((UnixStream::from_std(host)?, helper))
}

fn inherited_socket(fd: RawFd) -> io::Result<LocalStream> {
    // SAFETY: F_GETFD uses a number and reads no pointer, even if it is closed.
    if unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: each helper owns its inherited descriptor and wraps it only once.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
    Ok(fd.into())
}

fn send_pidfd(socket: impl AsFd, pidfd: &OwnedFd) -> io::Result<()> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    let descriptors = [pidfd.as_fd()];
    if !control.push(SendAncillaryMessage::ScmRights(&descriptors)) {
        return Err(io::Error::other("cannot encode Linux namespace pidfd"));
    }
    let iov = [IoSlice::new(&[PIDFD])];
    let sent = loop {
        match sendmsg(&socket, &iov, &mut control, SendFlags::NOSIGNAL) {
            Err(Errno::INTR) => continue,
            result => break result?,
        }
    };
    if sent != 1 {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "send Linux namespace pidfd",
        ));
    }
    Ok(())
}

fn receive_pidfd(socket: impl AsFd) -> io::Result<OwnedFd> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut marker = [0];
    let mut iov = [IoSliceMut::new(&mut marker)];
    let received = loop {
        match recvmsg(&socket, &mut iov, &mut control, RecvFlags::CMSG_CLOEXEC) {
            Err(Errno::INTR) => continue,
            result => break result?,
        }
    };
    if received.bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Linux namespace helper exited without a pidfd",
        ));
    }
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Linux namespace pidfd message",
        )
    };
    if marker != [PIDFD] || received.flags.contains(ReturnFlags::CTRUNC) {
        return Err(invalid());
    }
    let mut messages = control.drain();
    let Some(RecvAncillaryMessage::ScmRights(mut descriptors)) = messages.next() else {
        return Err(invalid());
    };
    let pidfd = descriptors.next().ok_or_else(invalid)?;
    let extra_descriptor = descriptors.next().is_some();
    drop(descriptors);
    if extra_descriptor || messages.next().is_some() {
        return Err(invalid());
    }
    Ok(pidfd)
}

fn new_session() -> io::Result<()> {
    // SAFETY: setsid has no pointer arguments and only changes the caller.
    if unsafe { libc::setsid() } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn acquire_terminal() -> io::Result<()> {
    new_session()?;
    // SAFETY: stdin is the inherited slave; these operations affect its
    // controlling session and pass no userspace pointers.
    if unsafe {
        libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY, 0) < 0
            || libc::tcsetpgrp(libc::STDIN_FILENO, libc::getpid()) < 0
    } {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
