use super::schema::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

pub const CONFIG_ENV: &str = "SWACTOR_PROCESS_IR_FIXTURE";
pub const VALUE_ENV: &str = "SWACTOR_PROCESS_IR_VALUE";
#[derive(Serialize, Deserialize)]
pub struct Config {
    pub fixture: Fixture,
    pub control: std::path::PathBuf,
    pub identities: std::path::PathBuf,
    pub descriptors: Vec<i32>,
}

// Run the fixture before libtest writes its own banner to the child's stdout.
// This hook is Linux/test-only; it does not run in a production library. The
// executable and fixture recipe are fixed, never generated shell source.
#[used]
#[unsafe(link_section = ".init_array")]
static FIXTURE_ENTRY: extern "C" fn() = {
    extern "C" fn entry() {
        if let Some(path) = std::env::var_os(CONFIG_ENV) {
            let result = std::panic::catch_unwind(|| run(std::path::Path::new(&path)));
            if result.is_err() {
                unsafe { libc::_exit(122) }
            }
        }
    }
    entry
};

pub fn birth(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // comm may contain spaces or parentheses; field 22 is offset 19 after ')'.
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(19)
        .map(str::to_owned)
}
pub struct Identity(pub OwnedFd);
impl Identity {
    pub fn open(pid: u32) -> io::Result<Self> {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(unsafe { OwnedFd::from_raw_fd(fd as i32) }))
        }
    }
    pub fn exited(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        unsafe { libc::poll(&mut fd, 1, 0) > 0 }
    }
    pub fn kill(&self) {
        use std::os::fd::AsRawFd;
        unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.0.as_raw_fd(),
                libc::SIGKILL,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            );
        }
    }
}

fn report(control: &mut UnixStream, value: &Report) {
    serde_json::to_writer(&mut *control, value).unwrap();
    control.write_all(b"\n").unwrap();
}
fn terminal_size() -> Size {
    let mut size: libc::winsize = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::ioctl(0, libc::TIOCGWINSZ, &mut size) }, 0);
    Size {
        rows: size.ws_row,
        cols: size.ws_col,
    }
}
struct RawTerminal(libc::termios);
impl RawTerminal {
    fn enter() -> Self {
        let mut original: libc::termios = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::tcgetattr(0, &mut original) }, 0);
        let mut raw = original;
        unsafe {
            libc::cfmakeraw(&mut raw);
        }
        assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &raw) }, 0);
        Self(original)
    }
    fn restore(&self) {
        assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &self.0) }, 0);
        let mut actual: libc::termios = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::tcgetattr(0, &mut actual) }, 0);
        assert_eq!(
            (
                actual.c_iflag,
                actual.c_oflag,
                actual.c_cflag,
                actual.c_lflag,
                actual.c_cc
            ),
            (
                self.0.c_iflag,
                self.0.c_oflag,
                self.0.c_cflag,
                self.0.c_lflag,
                self.0.c_cc
            )
        );
    }
}
fn next_gate(control: &mut UnixStream, signal: &AtomicBool, behavior: Option<Termination>) -> Gate {
    let deadline = Instant::now() + Duration::from_secs(9);
    let mut stopped = false;
    loop {
        if signal.load(Ordering::SeqCst) && !stopped {
            stopped = true;
            report(control, &Report::StopSeen);
            if behavior == Some(Termination::Respond) {
                std::process::exit(31);
            }
        }
        let mut byte = [0];
        match control.read(&mut byte) {
            Ok(1) => {
                return match byte[0] {
                    b'I' => Gate::Input,
                    b'E' => Gate::Exit,
                    b'P' => Gate::Probe,
                    _ => panic!("invalid fixture gate"),
                };
            }
            Ok(0) => std::process::exit(121),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            result => panic!("fixture control read: {result:?}"),
        }
        assert!(Instant::now() < deadline, "fixture gate deadline");
    }
}
fn output(bytes: &[u8], terminal: bool) {
    io::stdout().write_all(bytes).unwrap();
    io::stdout().flush().unwrap();
    // Separate descriptors are checked separately. Native terminals merge them.
    if terminal {
        io::stderr().write_all(b"terminal-stderr\0\xff").unwrap();
    } else {
        io::stderr().write_all(bytes).unwrap();
    }
    io::stderr().flush().unwrap();
}
fn bounded_input() -> Vec<u8> {
    let mut bytes = Vec::new();
    io::stdin()
        .take((2 * 1024 * 1024 + 1) as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 2 * 1024 * 1024);
    bytes
}
fn run(path: &std::path::Path) -> ! {
    let config: Config = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let pid = std::process::id();
    let mut registry = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&config.identities)
        .unwrap();
    registry
        .write_all(format!("{pid} {}\n", birth(pid).unwrap()).as_bytes())
        .unwrap();
    // Final backstop for a crashed worker, not evidence of product cleanup.
    unsafe {
        libc::alarm(11);
    }
    let mut control = UnixStream::connect(&config.control).unwrap();
    control
        .set_read_timeout(Some(Duration::from_millis(5)))
        .unwrap();
    control
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let signal = Arc::new(AtomicBool::new(false));
    let behavior = match config.fixture {
        Fixture::Termination { behavior } => Some(behavior),
        _ => None,
    };
    if matches!(behavior, Some(Termination::Ignore | Termination::Respond)) {
        signal_hook::flag::register(libc::SIGTERM, Arc::clone(&signal)).unwrap();
    }
    let raw = if unsafe { libc::isatty(0) } == 1 {
        Some(RawTerminal::enter())
    } else {
        None
    };
    let terminal = if unsafe { libc::isatty(0) } == 1 {
        Some(terminal_size())
    } else {
        None
    };
    let capacity = if matches!(config.fixture, Fixture::GatedInput | Fixture::Burst { .. })
        && terminal.is_none()
        && unsafe { libc::fcntl(0, libc::F_GETPIPE_SZ) } > 0
    {
        assert!(unsafe { libc::fcntl(0, libc::F_SETPIPE_SZ, 4096) } > 0);
        let capacity = unsafe { libc::fcntl(0, libc::F_GETPIPE_SZ) };
        assert!(capacity > 0);
        capacity as usize
    } else {
        0
    };
    let mut descriptors = BTreeMap::new();
    // Enumerate the actual inherited endpoint files, including accidental source
    // copies at undeclared numbers; don't ask only about the expected targets.
    let endpoint_root = config.identities.parent().unwrap();
    let inherited: Vec<i32> = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let target = std::fs::read_link(entry.path()).ok()?;
            (target.parent() == Some(endpoint_root)
                && target
                    .file_name()?
                    .to_string_lossy()
                    .starts_with("endpoint-"))
            .then(|| entry.file_name().to_string_lossy().parse().ok())
            .flatten()
        })
        .collect();
    assert!(config.descriptors.iter().all(|fd| inherited.contains(fd)));
    for fd in &inherited {
        let duplicate = unsafe { libc::fcntl(*fd, libc::F_DUPFD_CLOEXEC, 128) };
        assert!(duplicate >= 0, "missing inherited descriptor {fd}");
        let mut file = unsafe { std::fs::File::from_raw_fd(duplicate) };
        let mut bytes = Vec::new();
        Read::by_ref(&mut file)
            .take((MAX_WRITE + 1) as u64)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(bytes.len() <= MAX_WRITE);
        descriptors.insert(*fd, bytes);
    }
    report(
        &mut control,
        &Report::Ready {
            pid,
            capacity,
            environment: std::env::var(VALUE_ENV).unwrap(),
            cwd: std::env::current_dir()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            descriptors: descriptors.into_iter().collect(),
            terminal,
            tty: unsafe { libc::isatty(0) == 1 && libc::isatty(1) == 1 && libc::isatty(2) == 1 },
        },
    );
    match config.fixture {
        Fixture::InteractiveEcho => {
            let mut bytes = Vec::new();
            let mut chunk = [0; 4096];
            loop {
                let count = io::stdin().read(&mut chunk).unwrap();
                if count == 0 {
                    break;
                }
                assert!(bytes.len() + count <= 2 * 1024 * 1024);
                bytes.extend_from_slice(&chunk[..count]);
                output(&chunk[..count], false);
            }
            report(&mut control, &Report::Input { bytes });
        }
        Fixture::Echo => {
            let bytes = bounded_input();
            report(
                &mut control,
                &Report::Input {
                    bytes: bytes.clone(),
                },
            );
            output(&bytes, false);
        }
        Fixture::GatedInput => {
            assert_eq!(next_gate(&mut control, &signal, behavior), Gate::Input);
            let bytes = bounded_input();
            report(
                &mut control,
                &Report::Input {
                    bytes: bytes.clone(),
                },
            );
            output(&bytes, false);
            assert_eq!(next_gate(&mut control, &signal, behavior), Gate::Exit);
        }
        Fixture::Burst { payload } => {
            let bytes = payload.bytes();
            io::stdout().write_all(&bytes).unwrap();
            io::stdout().flush().unwrap();
            io::stderr().write_all(b"burst-end").unwrap();
            assert_eq!(next_gate(&mut control, &signal, behavior), Gate::Exit);
        }
        Fixture::Exit | Fixture::Termination { .. } => {
            assert_eq!(next_gate(&mut control, &signal, behavior), Gate::Exit);
        }
        Fixture::Report => {
            let mut byte = [0];
            assert_eq!(
                io::stdin().read(&mut byte).unwrap(),
                0,
                "null stdin must be EOF"
            );
            io::stdout().write_all(b"report-stdout\0").unwrap();
            io::stderr().write_all(b"report-stderr\xff").unwrap();
            assert_eq!(next_gate(&mut control, &signal, behavior), Gate::Exit);
        }
        Fixture::Terminal { bytes } => {
            loop {
                match next_gate(&mut control, &signal, behavior) {
                    Gate::Probe => report(
                        &mut control,
                        &Report::Size {
                            size: terminal_size(),
                        },
                    ),
                    Gate::Input => break,
                    Gate::Exit => panic!("terminal fixture has no exit gate"),
                }
            }
            let mut input = vec![0; bytes];
            io::stdin().read_exact(&mut input).unwrap();
            report(
                &mut control,
                &Report::Input {
                    bytes: input.clone(),
                },
            );
            output(&input, true);
        }
    }
    if let Some(raw) = raw {
        raw.restore();
        report(&mut control, &Report::Restored);
    }
    std::process::exit(23)
}
