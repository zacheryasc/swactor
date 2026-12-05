//! Trusted PID 1 startup, supervisor protocol, and command ownership.

use std::ffi::OsStr;
use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::io::Errno;
use rustix::process::Signal;

use crate::model::InstanceId;
use crate::protocol::{
    self, MAX_DATA_PAYLOAD,
    init::{self, CommandId, Disposition, ExecFailure, Identity, InitFrame, SupervisorFrame},
};

mod child;

use child::{CommandChild, Reaper};

pub(crate) const KILL_SETTLEMENT_LIMIT: Duration = Duration::from_secs(1);
const REAP_RECHECK: Duration = Duration::from_millis(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandTiming {
    pub cancellation_grace: Duration,
    pub post_leader_drain: Duration,
}

/// Parse the guest arguments after argv[0]. The instance is a nonzero 16-byte
/// hex ID; the other four arguments are canonical positive decimal integers.
pub fn parse_launch(
    args: impl IntoIterator<Item = String>,
) -> io::Result<(Identity, CommandTiming)> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected INSTANCE_HEX OWNER_EPOCH SETUP_SEQUENCE CANCEL_GRACE_MS POST_LEADER_DRAIN_MS",
        )
    };
    let mut args = args.into_iter();
    let instance = args.next().ok_or_else(invalid)?;
    let owner_epoch = args
        .next()
        .and_then(|arg| parse_positive(&arg))
        .ok_or_else(invalid)?;
    let setup_sequence = args
        .next()
        .and_then(|arg| parse_positive(&arg))
        .ok_or_else(invalid)?;
    let grace: u32 = args
        .next()
        .and_then(|arg| parse_positive(&arg))
        .ok_or_else(invalid)?;
    let drain: u32 = args
        .next()
        .and_then(|arg| parse_positive(&arg))
        .ok_or_else(invalid)?;
    if args.next().is_some()
        || instance.len() != 32
        || !instance.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid());
    }
    let mut instance_id = [0; 16];
    for (i, byte) in instance_id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&instance[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
    }
    if instance_id == [0; 16] {
        return Err(invalid());
    }
    Ok((
        Identity {
            instance_id: InstanceId(instance_id),
            owner_epoch,
            setup_sequence,
        },
        CommandTiming {
            cancellation_grace: Duration::from_millis(u64::from(grace)),
            post_leader_drain: Duration::from_millis(u64::from(drain)),
        },
    ))
}

fn parse_positive<T: std::str::FromStr>(arg: &str) -> Option<T> {
    if arg.starts_with('0') || !arg.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    arg.parse().ok()
}

/// Check the context supplied by the trusted launcher, before any response on stdout.
pub fn verify_startup() -> io::Result<()> {
    if std::process::id() != 1 {
        return Err(io::Error::other("init must be PID 1"));
    }
    // SAFETY: PR_GET_NO_NEW_PRIVS takes no pointer arguments and does not mutate process state.
    match unsafe { libc::prctl(libc::PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) } {
        1 => (),
        -1 => return Err(io::Error::last_os_error()),
        _ => return Err(io::Error::other("no-new-privileges is not set")),
    }
    if std::env::current_dir()? != std::path::Path::new("/work") {
        return Err(io::Error::other("init cwd must be /work"));
    }
    const ENV: [(&str, &str); 5] = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", "/work"),
        ("TMPDIR", "/work/.tmp"),
        ("LC_ALL", "C"),
        // Bubblewrap sets PWD when it changes to the guest working directory.
        ("PWD", "/work"),
    ];
    let mut seen = 0u8;
    for (key, value) in std::env::vars_os() {
        let Some(index) = ENV
            .iter()
            .position(|&(name, expected)| key == OsStr::new(name) && value == OsStr::new(expected))
        else {
            return Err(io::Error::other("unexpected init environment"));
        };
        if seen & (1 << index) != 0 {
            return Err(io::Error::other("duplicate init environment entry"));
        }
        seen |= 1 << index;
    }
    if seen != (1 << ENV.len()) - 1 {
        return Err(io::Error::other("incomplete init environment"));
    }

    // PID 1 is single-threaded here, before opening any other files. /proc/self/fd
    // lists the three standard descriptors and the directory opened to enumerate it.
    let mut standard = 0u8;
    let mut extra = 0;
    for entry in std::fs::read_dir("/proc/self/fd")? {
        match entry?.file_name().as_encoded_bytes() {
            b"0" => standard |= 1,
            b"1" => standard |= 2,
            b"2" => standard |= 4,
            _ => extra += 1,
        }
    }
    if standard != 7 || extra != 1 {
        return Err(io::Error::other("unexpected init descriptors"));
    }
    Ok(())
}

/// Serve the bounded v1 stream in the verified PID namespace. Exiting PID 1
/// tears down the namespace. Lost control never produces a command terminal.
pub fn run(
    input: impl AsFd,
    output: impl AsFd,
    expected: Identity,
    timing: CommandTiming,
) -> io::Result<()> {
    let (input, output) = (input.as_fd(), output.as_fd());
    for fd in [input, output] {
        fcntl_setfl(fd, fcntl_getfl(fd)? | OFlags::NONBLOCK)?;
    }
    let mut decoder = init::StreamDecoder::new();
    let mut engine = Engine {
        session: init::Session::new(expected).map_err(protocol_error)?,
        reaper: None,
        active: None,
        staging: Staging::default(),
        payload: [[0; MAX_DATA_PAYLOAD]; 2],
        timing,
    };
    let mut input_buf = [0; 4096];
    loop {
        let events = engine.wait(Some(input), output)?;
        if events.input {
            let len = match rustix::io::read(input, &mut input_buf[..]) {
                Ok(0) => {
                    engine.session.close();
                    return decoder.finish().map_err(protocol_error);
                }
                Ok(len) => len,
                Err(Errno::AGAIN | Errno::INTR) => 0,
                Err(error) => return Err(error.into()),
            };
            let mut chunk = &input_buf[..len];
            while !chunk.is_empty() {
                let Some(frame) = decoder.push(&mut chunk).map_err(protocol_error)? else {
                    break;
                };
                engine.receive(frame, output)?;
            }
        }
        // In particular, accept Cancel before writing a not-yet-started data
        // frame if input and output both became ready in this poll.
        engine.advance(events, output)?;
        engine.stage_terminal()?;
    }
}

struct Engine {
    session: init::Session,
    reaper: Option<Reaper>,
    active: Option<Active>,
    staging: Staging,
    payload: [[u8; MAX_DATA_PAYLOAD]; 2],
    timing: CommandTiming,
}

impl Engine {
    fn receive(&mut self, raw: &[u8], output: BorrowedFd<'_>) -> io::Result<()> {
        let (frame, disposition) = self
            .session
            .receive_supervisor(raw)
            .map_err(protocol_error)?;
        let response = match (frame, disposition) {
            (SupervisorFrame::Hello(identity), Disposition::Accepted) => {
                #[cfg(all(feature = "fixture", not(test)))]
                crate::linux::fixture::init_ready_gate();
                InitFrame::Ready(identity)
            }
            (SupervisorFrame::Exec { command, .. }, Disposition::RejectReplay) => {
                InitFrame::RequestRejected(command)
            }
            (SupervisorFrame::Exec { command, argv }, Disposition::Accepted) => {
                if self.reaper.is_none() {
                    self.reaper = Some(Reaper::new()?);
                }
                match CommandChild::start(argv) {
                    Ok(child) => {
                        self.active = Some(Active::new(command, child));
                        InitFrame::ExecStarted(command)
                    }
                    Err(_) => InitFrame::ExecError {
                        command,
                        failure: ExecFailure::ExecutionFailed,
                    },
                }
            }
            (SupervisorFrame::OutputCredit { through, .. }, Disposition::Accepted) => {
                self.active.as_mut().expect("current command").credit = through;
                return Ok(());
            }
            (SupervisorFrame::Cancel(_), Disposition::Accepted) => {
                self.active
                    .as_mut()
                    .expect("current command")
                    .cancel(self.timing.cancellation_grace)?;
                self.staging.data.discard_unwritten();
                return Ok(());
            }
            (
                SupervisorFrame::OutputCredit { .. } | SupervisorFrame::Cancel(_),
                Disposition::Ignored,
            ) => return Ok(()),
            _ => return Err(protocol_error(protocol::Error::Sequence)),
        };
        // Credit and Cancel need no response storage. If replay requests
        // saturate the one control slot, advance pipes and cleanup while
        // keeping this response pending and the later input unread.
        while self.staging.control.occupied() {
            let events = self.wait(None, output)?;
            self.advance(events, output)?;
        }
        self.staging.control.stage(&mut self.session, response)?;
        if !self.staging.data.started() {
            self.staging.control.write(output)?;
        }
        Ok(())
    }

    fn wait(&self, input: Option<BorrowedFd<'_>>, output: BorrowedFd<'_>) -> io::Result<Events> {
        let [stdout, stderr] = self
            .active
            .as_ref()
            .map_or([None; 2], Active::readable_pipes);
        wait_events(
            output,
            self.staging.control.occupied() || self.staging.data.occupied(),
            [
                input,
                self.reaper.as_ref().map(|reaper| reaper.signal().as_fd()),
                stdout,
                stderr,
            ],
            self.active
                .as_ref()
                .and_then(|command| command.phase.deadline()),
        )
    }

    fn advance(&mut self, events: Events, output: BorrowedFd<'_>) -> io::Result<()> {
        if events.signal {
            let retained = self
                .active
                .as_ref()
                .and_then(|command| command.child.retained_pid());
            self.reaper
                .as_ref()
                .expect("polled child signal")
                .drain(retained)?;
            if let Some(command) = &mut self.active {
                command.observe_leader(self.timing.post_leader_drain)?;
            }
        }
        let mut output_blocked = self.staging.flush(output)?;
        if let Some(command) = &mut self.active {
            if events.stdout && command.pending[0] == 0 {
                read_pipe(
                    &mut command.child.stdout,
                    &mut self.payload[0],
                    &mut command.pending[0],
                )?;
            }
            if events.stderr && command.pending[1] == 0 {
                read_pipe(
                    &mut command.child.stderr,
                    &mut self.payload[1],
                    &mut command.pending[1],
                )?;
            }
            while !output_blocked {
                command.stage_data(&self.payload, &mut self.session, &mut self.staging.data)?;
                if !self.staging.data.occupied() {
                    break;
                }
                output_blocked = self.staging.flush(output)?;
            }
            command.advance(
                self.staging.data.occupied(),
                output_blocked,
                events.signal,
                self.timing,
            )?;
        }
        Ok(())
    }

    fn stage_terminal(&mut self) -> io::Result<()> {
        if !self.staging.control.occupied()
            && !self.staging.data.occupied()
            && let Some(command) = &self.active
            && let Some(terminal) = command.terminal()?
        {
            self.staging.control.stage(&mut self.session, terminal)?;
            self.active = None;
        }
        Ok(())
    }
}

struct Active {
    id: CommandId,
    child: CommandChild,
    phase: Phase,
    credit: u64,
    emitted: u64,
    pending: [usize; 2],
    first: usize,
}

impl Active {
    fn new(id: CommandId, child: CommandChild) -> Self {
        Self {
            id,
            child,
            phase: Phase::Live,
            credit: 0,
            emitted: 0,
            pending: [0; 2],
            first: 0,
        }
    }

    fn readable_pipes(&self) -> [Option<BorrowedFd<'_>>; 2] {
        [
            self.child
                .stdout
                .as_ref()
                .filter(|_| self.pending[0] == 0)
                .map(AsFd::as_fd),
            self.child
                .stderr
                .as_ref()
                .filter(|_| self.pending[1] == 0)
                .map(AsFd::as_fd),
        ]
    }

    fn stage_data(
        &mut self,
        payload: &[[u8; MAX_DATA_PAYLOAD]; 2],
        session: &mut init::Session,
        slot: &mut FrameSlot<{ init::MAX_DATA_FRAME }>,
    ) -> io::Result<()> {
        if slot.occupied() || self.emitted == self.credit {
            return Ok(());
        }
        // One pending read per pipe; alternate preference if both are ready.
        for index in [self.first, 1 - self.first] {
            let len = std::mem::take(&mut self.pending[index]);
            if len == 0 {
                continue;
            }
            self.emitted += 1;
            let (command, chunk, bytes) = (self.id, self.emitted, &payload[index][..len]);
            let frame = if index == 0 {
                InitFrame::Stdout {
                    command,
                    chunk,
                    bytes,
                }
            } else {
                InitFrame::Stderr {
                    command,
                    chunk,
                    bytes,
                }
            };
            slot.stage(session, frame)?;
            self.first = 1 - index;
            break;
        }
        Ok(())
    }

    fn observe_leader(&mut self, drain: Duration) -> io::Result<()> {
        if matches!(self.phase, Phase::Live) && self.child.exited()? {
            self.phase = Phase::Draining(DrainClock {
                remaining: drain,
                since: Some(Instant::now()),
            });
        }
        Ok(())
    }

    fn cancel(&mut self, grace: Duration) -> io::Result<()> {
        match &mut self.phase {
            Phase::Live | Phase::Draining(_) => self.terminate(ExecFailure::Cancelled, grace)?,
            Phase::Grace { failure, .. } => *failure = ExecFailure::Cancelled,
            Phase::Reaping { failure, .. } | Phase::Settled(failure) => {
                *failure = Some(ExecFailure::Cancelled)
            }
        }
        Ok(())
    }

    fn terminate(&mut self, failure: ExecFailure, grace: Duration) -> io::Result<()> {
        self.child.signal_group(Signal::TERM)?;
        self.child.stdout = None;
        self.child.stderr = None;
        self.pending = [0; 2];
        self.phase = Phase::Grace {
            failure,
            until: Instant::now() + grace,
        };
        Ok(())
    }

    fn kill(&mut self, failure: Option<ExecFailure>) -> io::Result<()> {
        self.child.signal_group(Signal::KILL)?;
        let now = Instant::now();
        self.phase = Phase::Reaping {
            failure,
            until: now + KILL_SETTLEMENT_LIMIT,
            next_check: now,
        };
        Ok(())
    }

    fn advance(
        &mut self,
        data_waiting: bool,
        output_blocked: bool,
        child_signal: bool,
        timing: CommandTiming,
    ) -> io::Result<()> {
        if matches!(self.phase, Phase::Live | Phase::Settled(_)) {
            return Ok(());
        }
        let now = Instant::now();
        match &mut self.phase {
            Phase::Draining(clock) => {
                let buffered = data_waiting || self.pending != [0; 2];
                if !buffered && self.child.stdout.is_none() && self.child.stderr.is_none() {
                    self.kill(None)?;
                } else if clock.update(now, !output_blocked && self.emitted < self.credit) {
                    self.terminate(ExecFailure::IncompleteOutput, timing.cancellation_grace)?;
                }
            }
            Phase::Grace { failure, until } if now >= *until => {
                let failure = *failure;
                self.kill(Some(failure))?;
            }
            _ => (),
        }
        if let Phase::Reaping {
            failure,
            until,
            next_check,
        } = &mut self.phase
            && (child_signal || Instant::now() >= *next_check)
        {
            if self.child.reap_group()? {
                self.phase = Phase::Settled(*failure);
            } else {
                let now = Instant::now();
                if now >= *until {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "could not settle command group after SIGKILL",
                    ));
                }
                *next_check = (now + REAP_RECHECK).min(*until);
            }
        }
        Ok(())
    }

    fn terminal(&self) -> io::Result<Option<InitFrame<'static>>> {
        let Phase::Settled(failure) = self.phase else {
            return Ok(None);
        };
        let command = self.id;
        Ok(Some(match failure {
            Some(failure) => InitFrame::ExecError { command, failure },
            None => {
                let exit = self
                    .child
                    .exit()
                    .ok_or_else(|| io::Error::other("command leader exit was lost"))?;
                InitFrame::ExecFinished { command, exit }
            }
        }))
    }
}

enum Phase {
    Live,
    Draining(DrainClock),
    Grace {
        failure: ExecFailure,
        until: Instant,
    },
    Reaping {
        failure: Option<ExecFailure>,
        until: Instant,
        next_check: Instant,
    },
    Settled(Option<ExecFailure>),
}

impl Phase {
    fn deadline(&self) -> Option<Instant> {
        match self {
            Self::Live | Self::Settled(_) => None,
            Self::Draining(clock) => clock.since.map(|since| since + clock.remaining),
            Self::Grace { until, .. } => Some(*until),
            Self::Reaping { next_check, .. } => Some(*next_check),
        }
    }
}

struct DrainClock {
    remaining: Duration,
    since: Option<Instant>,
}

impl DrainClock {
    fn update(&mut self, now: Instant, can_drain: bool) -> bool {
        if let Some(since) = self.since {
            self.remaining = self
                .remaining
                .saturating_sub(now.saturating_duration_since(since));
        }
        self.since = can_drain.then_some(now);
        can_drain && self.remaining.is_zero()
    }
}

#[derive(Default)]
struct Staging {
    // The largest v1 control response is the 48-byte signal terminal.
    control: FrameSlot<64>,
    data: FrameSlot<{ init::MAX_DATA_FRAME }>,
}

impl Staging {
    fn flush(&mut self, output: BorrowedFd<'_>) -> io::Result<bool> {
        while self.control.occupied() || self.data.occupied() {
            if self.write(output)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Try the next whole frame. True means the kernel output pipe is full.
    fn write(&mut self, output: BorrowedFd<'_>) -> io::Result<bool> {
        if self.data.started() || !self.control.occupied() {
            self.data.write(output)
        } else {
            self.control.write(output)
        }
    }
}

struct FrameSlot<const N: usize> {
    bytes: [u8; N],
    written: usize,
    len: usize,
}

impl<const N: usize> Default for FrameSlot<N> {
    fn default() -> Self {
        Self {
            bytes: [0; N],
            written: 0,
            len: 0,
        }
    }
}

impl<const N: usize> FrameSlot<N> {
    fn occupied(&self) -> bool {
        self.len != 0
    }

    fn started(&self) -> bool {
        self.written != 0
    }

    fn discard_unwritten(&mut self) {
        if !self.started() {
            // Cancel ends this command's data stream; its reserved chunk
            // number never needs to be reused in the session.
            self.len = 0;
        }
    }

    fn stage(&mut self, session: &mut init::Session, frame: InitFrame<'_>) -> io::Result<()> {
        debug_assert!(!self.occupied());
        self.len = session
            .send_init(&mut self.bytes, frame)
            .map_err(protocol_error)?
            .0
            .len();
        Ok(())
    }

    fn write(&mut self, output: BorrowedFd<'_>) -> io::Result<bool> {
        while self.written != self.len {
            match rustix::io::write(output, &self.bytes[self.written..self.len]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "init stdout made no progress",
                    ));
                }
                Ok(len) => self.written += len,
                Err(Errno::AGAIN) => return Ok(true),
                Err(Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        self.written = 0;
        self.len = 0;
        Ok(false)
    }
}

fn read_pipe<P: AsFd>(
    pipe: &mut Option<P>,
    payload: &mut [u8],
    pending: &mut usize,
) -> io::Result<()> {
    if let Some(fd) = pipe {
        match rustix::io::read(fd, payload) {
            Ok(0) => *pipe = None,
            Ok(len) => *pending = len,
            Err(Errno::AGAIN | Errno::INTR) => (),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

struct Events {
    input: bool,
    signal: bool,
    stdout: bool,
    stderr: bool,
}

fn wait_events(
    output: BorrowedFd<'_>,
    writing: bool,
    optional: [Option<BorrowedFd<'_>>; 4],
    deadline: Option<Instant>,
) -> io::Result<Events> {
    let interest = if writing {
        PollFlags::OUT
    } else {
        PollFlags::empty()
    };
    let mut fds: [PollFd<'_>; 5] =
        std::array::from_fn(|_| PollFd::from_borrowed_fd(output, interest));
    let mut slots = [0; 5];
    let mut count = 1;
    for (index, fd) in optional.into_iter().enumerate() {
        if let Some(fd) = fd {
            slots[count] = index + 1;
            fds[count] = PollFd::from_borrowed_fd(fd, PollFlags::IN);
            count += 1;
        }
    }
    loop {
        let timeout = deadline.map(|until| {
            Timespec::try_from(until.saturating_duration_since(Instant::now()))
                .expect("init poll timeout fits in a timespec")
        });
        match poll(&mut fds[..count], timeout.as_ref()) {
            Err(Errno::INTR) => continue,
            result => {
                result?;
                break;
            }
        }
    }
    let mut ready = [false; 5];
    for (fd, index) in fds[..count].iter().zip(slots) {
        if fd.revents().intersects(PollFlags::NVAL | PollFlags::ERR)
            || (index == 0 && fd.revents().contains(PollFlags::HUP))
        {
            return Err(io::Error::other("init poll descriptor failed"));
        }
        ready[index] = !fd.revents().is_empty();
    }
    let [_, input, signal, stdout, stderr] = ready;
    Ok(Events {
        input,
        signal,
        stdout,
        stderr,
    })
}

fn protocol_error(error: crate::protocol::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    const INSTANCE: &str = "0102030405060708090a0b0c0d0e0f10";

    fn parse<const N: usize>(args: [&str; N]) -> io::Result<(Identity, CommandTiming)> {
        parse_launch(args.map(str::to_owned))
    }

    #[test]
    fn launch_arguments_have_strict_syntax() {
        let (identity, timing) = parse([INSTANCE, "13", "42", "1", "4294967295"]).unwrap();
        assert_eq!(
            identity.instance_id,
            InstanceId(std::array::from_fn(|i| (i + 1) as u8))
        );
        assert_eq!((identity.owner_epoch, identity.setup_sequence), (13, 42));
        assert_eq!(timing.cancellation_grace, Duration::from_millis(1));
        assert_eq!(
            timing.post_leader_drain,
            Duration::from_millis(u64::from(u32::MAX))
        );
        for argv in [
            ["00000000000000000000000000000000", "1", "2", "3", "4"],
            ["0102030405060708090a0b0c0d0e0f1ß", "1", "2", "3", "4"],
            [INSTANCE, "9223372036854775808", "2", "3", "4"],
            [INSTANCE, "0", "2", "3", "4"],
            [INSTANCE, "1", "", "3", "4"],
            [INSTANCE, "1", "+2", "3", "4"],
            [INSTANCE, "1", "02", "3", "4"],
            [INSTANCE, "1", " 2", "3", "4"],
            [INSTANCE, "1", "2", "0", "4"],
            [INSTANCE, "1", "2", "3", "0"],
            [INSTANCE, "1", "2", "4294967296", "4"],
            [INSTANCE, "1", "2", "3", "4294967296"],
            [INSTANCE, "1", "2", "3", "04"],
        ] {
            assert_eq!(parse(argv).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
        assert!(parse([INSTANCE, "1", "2", "3"]).is_err());
        assert!(parse([INSTANCE, "1", "2", "3", "4", "extra"]).is_err());
    }

    #[test]
    fn ready_requires_matching_hello_and_lifetime_is_bound_to_input() {
        let (expected, timing) = parse([INSTANCE, "1", "2", "3", "4"]).unwrap();
        let mut wire = [0; 64];
        let hello = init::encode_supervisor(&mut wire, SupervisorFrame::Hello(expected)).unwrap();
        let run = |bytes: &[u8], output: &mut Vec<u8>, identity| {
            let (reader, mut writer) = UnixStream::pair().unwrap();
            writer.write_all(bytes).unwrap();
            drop(writer);
            let (mut reply, sink) = UnixStream::pair().unwrap();
            let result = super::run(reader, sink, identity, timing);
            reply.read_to_end(output).unwrap();
            result
        };
        let mut output = Vec::new();
        run(hello, &mut output, expected).unwrap();
        assert_eq!(
            init::decode_init(&output).unwrap(),
            InitFrame::Ready(expected)
        );

        output.clear();
        let wrong = Identity {
            setup_sequence: 3,
            ..expected
        };
        assert!(run(hello, &mut output, wrong).is_err());
        assert!(output.is_empty());
        assert!(run(&hello[..hello.len() - 1], &mut output, expected).is_err());
        assert!(output.is_empty());
        assert!(run(&[0xff, 0xff][..], &mut output, expected).is_err());
        assert!(output.is_empty());
        run(&[], &mut output, expected).unwrap();
        assert!(output.is_empty());

        let duplicate = [hello, hello].concat();
        assert!(run(duplicate.as_slice(), &mut output, expected).is_err());
        assert_eq!(
            init::decode_init(&output).unwrap(),
            InitFrame::Ready(expected)
        );

        let command = init::CommandId {
            setup: expected,
            sequence: 1,
        };
        let mut cancel_wire = [0; 64];
        let cancel =
            init::encode_supervisor(&mut cancel_wire, SupervisorFrame::Cancel(command)).unwrap();
        output.clear();
        assert!(run(cancel, &mut output, expected).is_err());
        assert!(output.is_empty());
    }

    #[test]
    fn staging_prioritizes_control_only_at_frame_boundaries() {
        let (identity, _) = parse([INSTANCE, "1", "2", "3", "4"]).unwrap();
        let command = CommandId {
            setup: identity,
            sequence: 1,
        };
        let mut session = init::Session::new(identity).unwrap();
        let mut wire = [0; 64];
        let hello = init::encode_supervisor(&mut wire, SupervisorFrame::Hello(identity)).unwrap();
        session.receive_supervisor(hello).unwrap();
        session
            .send_init(&mut wire, InitFrame::Ready(identity))
            .unwrap();
        let argv = init::Argv::new(&["/bin/true"]).unwrap();
        let exec =
            init::encode_supervisor(&mut wire, SupervisorFrame::Exec { command, argv }).unwrap();
        session.receive_supervisor(exec).unwrap();
        session
            .send_init(&mut wire, InitFrame::ExecStarted(command))
            .unwrap();
        let credit = init::encode_supervisor(
            &mut wire,
            SupervisorFrame::OutputCredit {
                command,
                through: 3,
            },
        )
        .unwrap();
        session.receive_supervisor(credit).unwrap();

        let mut staging = Staging::default();
        let (mut reader, mut writer) = io::pipe().unwrap();
        // SAFETY: libc reads the kernel page-size setting without pointer arguments.
        let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
        if page == MAX_DATA_PAYLOAD {
            // SAFETY: writer is the live pipe created above and the argument is an integer.
            let capacity =
                unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETPIPE_SZ, page as libc::c_int) };
            assert_eq!(capacity, page as libc::c_int);
            fcntl_setfl(&writer, fcntl_getfl(&writer).unwrap() | OFlags::NONBLOCK).unwrap();
        }
        let payload = b"\0data\xff";
        let first = InitFrame::Stdout {
            command,
            chunk: 1,
            bytes: payload,
        };
        let large = [0xd3; MAX_DATA_PAYLOAD];
        let second = InitFrame::Stderr {
            command,
            chunk: 2,
            bytes: &large,
        };
        let rejected = InitFrame::RequestRejected(command);
        staging.data.stage(&mut session, first).unwrap();
        staging.control.stage(&mut session, rejected).unwrap();
        let mut frames = vec![0; staging.data.len + staging.control.len];
        assert!(!staging.write(writer.as_fd()).unwrap());
        assert!(!staging.control.occupied());
        assert!(staging.data.occupied() && !staging.data.started());
        assert!(!staging.write(writer.as_fd()).unwrap());
        reader.read_exact(&mut frames).unwrap();

        staging.data.stage(&mut session, second).unwrap();
        assert_eq!(staging.data.len, init::MAX_DATA_FRAME);
        if page == MAX_DATA_PAYLOAD {
            assert!(
                staging.write(writer.as_fd()).unwrap(),
                "the full kernel pipe must block the staged frame"
            );
            assert_eq!(staging.data.written, page);
            println!(
                "L08 frame cut: staged={} wire_pipe={page}/{page} staged_unwritten={}",
                staging.data.len,
                staging.data.len - page
            );
        } else {
            // A maximum frame fits in a larger page; retain the frame-order
            // check by writing just the first byte before queueing control.
            writer.write_all(&staging.data.bytes[..1]).unwrap();
            staging.data.written = 1;
        }
        let start = frames.len();
        let split = start + staging.data.written;
        frames.resize(split, 0);
        reader.read_exact(&mut frames[start..]).unwrap();
        staging.control.stage(&mut session, rejected).unwrap();
        staging.data.discard_unwritten();
        staging.write(writer.as_fd()).unwrap();
        assert!(!staging.data.occupied() && staging.control.occupied());
        staging.write(writer.as_fd()).unwrap();

        staging
            .data
            .stage(
                &mut session,
                InitFrame::Stdout {
                    command,
                    chunk: 3,
                    bytes: payload,
                },
            )
            .unwrap();
        staging.data.discard_unwritten();
        staging.write(writer.as_fd()).unwrap();
        drop(writer);
        reader.read_to_end(&mut frames).unwrap();
        let (mut prefix, mut remainder) = frames.split_at(split);
        let mut decoder = protocol::Decoder::<{ init::MAX_DATA_FRAME }>::new();
        for frame in [rejected, first] {
            assert_eq!(
                init::decode_init(decoder.push(&mut prefix).unwrap().unwrap()).unwrap(),
                frame
            );
        }
        assert!(decoder.push(&mut prefix).unwrap().is_none());
        assert!(prefix.is_empty());
        for frame in [second, rejected] {
            assert_eq!(
                init::decode_init(decoder.push(&mut remainder).unwrap().unwrap()).unwrap(),
                frame
            );
        }
        assert!(remainder.is_empty());
        decoder.finish().unwrap();
    }

    #[test]
    fn post_leader_drain_clock_counts_only_unblocked_intervals() {
        let start = Instant::now();
        let mut clock = DrainClock {
            remaining: Duration::from_millis(100),
            since: Some(start),
        };
        assert!(!clock.update(start + Duration::from_millis(40), false));
        assert_eq!(clock.remaining, Duration::from_millis(60));
        let resumed = start + Duration::from_secs(1);
        assert!(!clock.update(resumed, true));
        assert!(!clock.update(resumed + Duration::from_millis(59), true));
        assert!(clock.update(resumed + Duration::from_millis(60), true));
    }
}
