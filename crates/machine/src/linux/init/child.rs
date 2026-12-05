//! Native child ownership for the single-threaded guest PID 1.

use std::cell::RefCell;
use std::ffi::{CStr, OsStr, c_char};
use std::io::{self, Read};
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, ChildStderr, ChildStdout, Command, Stdio};
use std::sync::OnceLock;

use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::io::Errno;
use rustix::process::{self, DumpableBehavior, Pid, Signal, WaitIdOptions, WaitOptions};

use crate::protocol::init::{Argv, Exit};

// PID 1 installs exactly one controller for the rest of its lifetime. Guest
// programs inherit the signal mask from before that controller started.
static ORIGINAL_MASK: OnceLock<libc::sigset_t> = OnceLock::new();
const REAP: WaitOptions =
    WaitOptions::NOHANG.union(WaitOptions::from_bits_retain(libc::__WALL as u32));

pub(super) struct Reaper {
    signal: OwnedFd,
    children: RefCell<String>,
}

impl Reaper {
    pub(super) fn new() -> io::Result<Self> {
        if std::process::id() != 1 || ORIGINAL_MASK.get().is_some() {
            return Err(io::Error::other(
                "child reaper requires a new PID 1 controller",
            ));
        }
        // CLOEXEC protects inherited descriptors; the dumpability check also
        // denies same-UID guest access to PID 1's private /proc descriptors.
        process::set_dumpable_behavior(DumpableBehavior::NotDumpable)?;

        // SAFETY: Zeroed signal structures are valid. The libc calls initialize
        // or consume each structure through a pointer valid for that call.
        let signal = unsafe {
            let mut mask: libc::sigset_t = std::mem::zeroed();
            let mut original: libc::sigset_t = std::mem::zeroed();
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = libc::SIG_DFL;
            action.sa_flags = libc::SA_NOCLDSTOP;
            if libc::sigemptyset(&mut action.sa_mask) == -1
                || libc::sigemptyset(&mut mask) == -1
                || libc::sigaddset(&mut mask, libc::SIGCHLD) == -1
                || libc::sigprocmask(libc::SIG_BLOCK, &mask, &mut original) == -1
                || libc::sigaction(libc::SIGCHLD, &action, std::ptr::null_mut()) == -1
            {
                return Err(io::Error::last_os_error());
            }
            let fd = libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK);
            if fd == -1 {
                return Err(io::Error::last_os_error());
            }
            let signal = OwnedFd::from_raw_fd(fd);
            ORIGINAL_MASK
                .set(original)
                .map_err(|_| io::Error::other("child reaper already installed"))?;
            signal
        };
        Ok(Self {
            signal,
            children: RefCell::new(String::new()),
        })
    }

    pub(super) fn signal(&self) -> &impl AsFd {
        &self.signal
    }

    /// The retained leader is exclusively owned by `CommandChild` until reap.
    pub(super) fn drain(&self, retained: Option<u32>) -> io::Result<()> {
        // SIGCHLD is a coalescing standard signal. Consume its pending record
        // before looking for zombies, leaving any newly pending one to wake poll.
        let mut event = [0; std::mem::size_of::<libc::signalfd_siginfo>()];
        loop {
            match rustix::io::read(&self.signal, &mut event[..]) {
                Ok(len) if len == event.len() => break,
                Err(Errno::AGAIN) => break,
                Err(Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
                Ok(_) => return Err(io::Error::other("short PID 1 signalfd record")),
            }
        }

        let Some(retained) = retained else {
            while reap_ready(|| process::wait(REAP))?.is_some() {}
            return Ok(());
        };
        // Snapshot before waiting: reaping during the /proc walk can change
        // the list and cause a later child to be skipped. Live children that
        // exit during or after this snapshot will post another SIGCHLD.
        let mut children = self.children.borrow_mut();
        children.clear();
        std::fs::File::open("/proc/thread-self/children")?.read_to_string(&mut children)?;
        for child in children.split_ascii_whitespace() {
            let pid = child
                .parse::<libc::pid_t>()
                .ok()
                .filter(|pid| *pid > 0)
                .and_then(Pid::from_raw)
                .ok_or_else(|| io::Error::other("invalid PID in /proc/thread-self/children"))?;
            if pid.as_raw_pid() as u32 != retained {
                reap_ready(|| process::waitpid(Some(pid), REAP))?;
            }
        }
        Ok(())
    }
}

fn reap_ready<T>(mut wait: impl FnMut() -> Result<Option<T>, Errno>) -> io::Result<Option<T>> {
    loop {
        match wait() {
            Ok(result) => return Ok(result),
            Err(Errno::CHILD) => return Ok(None),
            Err(Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

pub(super) struct CommandChild {
    child: Child,
    exit: Option<Exit>,
    pub(super) stdout: Option<ChildStdout>,
    pub(super) stderr: Option<ChildStderr>,
}

impl CommandChild {
    /// Errors here are known not to leave a running command. Once start
    /// succeeds, all ownership or I/O failures are fatal to PID 1 instead.
    pub(super) fn start(argv: Argv<'_>) -> io::Result<Self> {
        let program = OsStr::from_bytes(argv.iter().next().expect("validated argv has a program"));
        let args = ExecArgs::new(argv);
        let original_mask = ORIGINAL_MASK.get().copied();
        // Prepare reader flags before spawning so no post-spawn setup error
        // can masquerade as an exec failure. Writers must stay blocking.
        let (stdout, out_writer) = nonblocking_reader_pipe()?;
        let (stderr, err_writer) = nonblocking_reader_pipe()?;
        let mut command = Command::new(program);
        command
            .current_dir("/work")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(out_writer)
            .stderr(err_writer);
        // SAFETY: The callback only uses prebuilt arguments and async-signal-safe
        // syscalls. It either replaces the image or reports an errno to spawn;
        // it never reaches Command's own execvp/ENOEXEC shell fallback.
        unsafe {
            command.pre_exec(move || {
                if let Some(mask) = original_mask
                    && libc::sigprocmask(libc::SIG_SETMASK, &mask, std::ptr::null_mut()) == -1
                {
                    return Err(io::Error::last_os_error());
                }
                Err(args.exec())
            });
        }
        let child = swactor_process::command_spawn(&mut command)?;
        Ok(Self {
            child,
            exit: None,
            stdout: Some(stdout.into()),
            stderr: Some(stderr.into()),
        })
    }

    pub(super) fn retained_pid(&self) -> Option<u32> {
        self.exit.is_none().then(|| self.child.id())
    }

    pub(super) fn exited(&self) -> io::Result<bool> {
        if self.exit.is_some() {
            return Ok(true);
        }
        loop {
            match process::waitid(
                process::WaitId::Pid(Pid::from_child(&self.child)),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(status) => return Ok(status.is_some()),
                Err(Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Finish signaling before reaping the identity that pins this PID/PGID.
    pub(super) fn signal_group(&self, signal: Signal) -> io::Result<()> {
        debug_assert!(self.exit.is_none());
        let leader = Pid::from_child(&self.child);
        match process::kill_process_group(leader, signal) {
            Ok(()) | Err(Errno::SRCH) => (),
            Err(error) => return Err(error.into()),
        }
        // Also cover a leader that changed groups.
        match process::kill_process(leader, signal) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Nonblocking settlement after the last signal. No more group or leader
    /// signals are safe once the leader PID has been reaped.
    pub(super) fn reap_group(&mut self) -> io::Result<bool> {
        let leader = Pid::from_child(&self.child);
        if self.exit.is_none() {
            let status = loop {
                match swactor_process::child_try_wait(&mut self.child) {
                    Ok(Some(status)) => break status,
                    Ok(None) => return Ok(false),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error),
                }
            };
            self.exit = Some(
                if let Some(code) = status.code().and_then(|code| u8::try_from(code).ok()) {
                    Exit::Code(code)
                } else if let Some(number) =
                    status.signal().and_then(|number| u8::try_from(number).ok())
                {
                    Exit::Signal {
                        number,
                        core_dumped: status.core_dumped(),
                    }
                } else {
                    return Err(io::Error::other("invalid command leader exit status"));
                },
            );
        }
        loop {
            match process::waitpgid(leader, REAP) {
                Ok(Some(_)) | Err(Errno::INTR) => continue,
                Ok(None) => return Ok(false),
                // A group member may not yet be a child of PID 1. ECHILD
                // alone is therefore not a group-settlement barrier.
                Err(Errno::CHILD) => {
                    return match process::test_kill_process_group(leader) {
                        Err(Errno::SRCH) => Ok(true),
                        Ok(()) => Ok(false),
                        Err(error) => Err(error.into()),
                    };
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub(super) fn exit(&self) -> Option<Exit> {
        self.exit
    }
}

fn nonblocking_reader_pipe() -> io::Result<(OwnedFd, io::PipeWriter)> {
    let (reader, writer) = io::pipe()?;
    fcntl_setfl(&reader, fcntl_getfl(&reader)? | OFlags::NONBLOCK)?;
    Ok((reader.into(), writer))
}

struct ExecArgs {
    _storage: Vec<u8>,
    pointers: Vec<*const c_char>,
}

// SAFETY: Every non-null pointer refers to immutable bytes in the owned heap
// allocation. Moving ExecArgs never moves the bytes, and exec only reads them.
unsafe impl Send for ExecArgs {}
// SAFETY: Sharing ExecArgs only permits reads of its immutable allocations.
unsafe impl Sync for ExecArgs {}

impl ExecArgs {
    fn new(argv: Argv<'_>) -> Self {
        let mut storage = Vec::with_capacity(argv.iter().map(|arg| arg.len() + 1).sum());
        for arg in argv.iter() {
            storage.extend_from_slice(arg);
            storage.push(0);
        }
        let mut pointers = Vec::with_capacity(argv.iter().len() + 1);
        let mut offset = 0;
        for arg in argv.iter() {
            pointers.push(storage.as_ptr().wrapping_add(offset).cast());
            offset += arg.len() + 1;
        }
        pointers.push(std::ptr::null());
        Self {
            _storage: storage,
            pointers,
        }
    }

    fn exec(&self) -> io::Error {
        const ENV: [&CStr; 5] = [
            c"PATH=/usr/bin:/bin",
            c"HOME=/work",
            c"TMPDIR=/work/.tmp",
            c"LC_ALL=C",
            c"PWD=/work",
        ];
        let [path, home, tmp, locale, cwd] = ENV.map(CStr::as_ptr);
        let env = [path, home, tmp, locale, cwd, std::ptr::null()];
        // SAFETY: Validated argv and fixed environment each contain valid C
        // strings, are null-terminated arrays, and live through the syscall.
        unsafe { libc::execve(self.pointers[0], self.pointers.as_ptr(), env.as_ptr()) };
        io::Error::last_os_error()
    }
}
