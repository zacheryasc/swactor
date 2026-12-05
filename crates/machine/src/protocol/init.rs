//! Versioned private protocol between an instance supervisor and its trusted init.

use super::{
    Error, HEADER_BYTES, MAX_CONTROL_FRAME, MAX_DATA_PAYLOAD, MAX_OUTPUT_CREDIT, Reader, Writer,
    decode, encode,
};
use crate::model::InstanceId;

pub const VERSION: u16 = 1;

const HELLO: u8 = 1;
const EXEC: u8 = 2;
const OUTPUT_CREDIT: u8 = 3;
const CANCEL: u8 = 4;
const READY: u8 = 0x81;
const EXEC_STARTED: u8 = 0x82;
const STDOUT: u8 = 0x83;
const STDERR: u8 = 0x84;
const EXEC_FINISHED: u8 = 0x85;
const EXEC_ERROR: u8 = 0x86;
const REQUEST_REJECTED: u8 = 0x87;

const IDENTITY_BYTES: usize = 16 + 8 + 8;
const COMMAND_BYTES: usize = IDENTITY_BYTES + 8;
const EXEC_FIXED_BYTES: usize = HEADER_BYTES + COMMAND_BYTES + 2;
pub const MAX_DATA_FRAME: usize = HEADER_BYTES + COMMAND_BYTES + 8 + MAX_DATA_PAYLOAD;

pub type StreamDecoder = super::Decoder<MAX_CONTROL_FRAME>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    pub instance_id: InstanceId,
    pub owner_epoch: i64,
    pub setup_sequence: i64,
}

impl Identity {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            instance_id: InstanceId(reader.id()?),
            owner_epoch: reader.positive()?,
            setup_sequence: reader.positive()?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        writer.id(self.instance_id.0)?;
        writer.positive(self.owner_epoch)?;
        writer.positive(self.setup_sequence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandId {
    pub setup: Identity,
    pub sequence: i64,
}

impl CommandId {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            setup: Identity::read(reader)?,
            sequence: reader.positive()?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        self.setup.write(writer)?;
        writer.positive(self.sequence)
    }
}

/// Arguments with validated syntax and size. Decoding borrows the encoded entries.
#[derive(Debug, Clone, Copy)]
pub struct Argv<'a>(Arguments<'a>);

#[derive(Debug, Clone, Copy)]
enum Arguments<'a> {
    Text(&'a [&'a str]),
    #[cfg(target_os = "linux")]
    Os(&'a [std::ffi::OsString]),
    Wire {
        bytes: &'a [u8],
        count: u16,
    },
}

impl<'a> Argv<'a> {
    pub fn new(args: &'a [&'a str]) -> Result<Self, Error> {
        validate_argv(args.iter().map(|arg| arg.as_bytes()))?;
        Ok(Self(Arguments::Text(args)))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn from_os(args: &'a [std::ffi::OsString]) -> Result<Self, Error> {
        let args = Self(Arguments::Os(args));
        validate_argv(args.iter())?;
        Ok(args)
    }

    /// The program followed by its arguments, as validated UTF-8 byte slices.
    pub fn iter(self) -> impl ExactSizeIterator<Item = &'a [u8]> {
        self.0
    }

    fn read(reader: &mut Reader<'a>) -> Result<Self, Error> {
        let count = reader.u16()?;
        if count == 0 {
            return Err(Error::Argv);
        }
        let bytes = reader.rest();
        let mut cursor = bytes;
        for i in 0..count {
            validate_argument(read_argument(&mut cursor)?, i == 0)?;
        }
        if !cursor.is_empty() {
            return Err(Error::Trailing);
        }
        Ok(Self(Arguments::Wire { bytes, count }))
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        match self.0 {
            Arguments::Wire { bytes, count } => {
                writer.u16(count)?;
                writer.put(bytes)
            }
            _ => {
                // The full frame limit is smaller than u16::MAX, bounding both casts.
                let args = self.iter();
                writer.u16(args.len() as u16)?;
                for arg in args {
                    writer.u16(arg.len() as u16)?;
                    writer.put(arg)?;
                }
                Ok(())
            }
        }
    }
}

impl PartialEq for Argv<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for Argv<'_> {}

impl<'a> Iterator for Arguments<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Text(args) => {
                let (head, tail) = args.split_first()?;
                *args = tail;
                Some(head.as_bytes())
            }
            #[cfg(target_os = "linux")]
            Self::Os(args) => {
                let (head, tail) = args.split_first()?;
                *args = tail;
                Some(head.as_encoded_bytes())
            }
            Self::Wire { bytes, count } => {
                if *count == 0 {
                    return None;
                }
                *count -= 1;
                Some(read_argument(bytes).expect("validated init argv"))
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = match self {
            Self::Text(args) => args.len(),
            #[cfg(target_os = "linux")]
            Self::Os(args) => args.len(),
            Self::Wire { count, .. } => usize::from(*count),
        };
        (len, Some(len))
    }
}

impl ExactSizeIterator for Arguments<'_> {}

fn read_argument<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let (len, rest) = cursor.split_first_chunk::<2>().ok_or(Error::Truncated)?;
    let len = usize::from(u16::from_le_bytes(*len));
    let (arg, rest) = rest.split_at_checked(len).ok_or(Error::Truncated)?;
    *cursor = rest;
    Ok(arg)
}

fn validate_argument(bytes: &[u8], program: bool) -> Result<(), Error> {
    std::str::from_utf8(bytes).map_err(|_| Error::Utf8)?;
    if bytes.contains(&0) || (program && !bytes.starts_with(b"/")) {
        return Err(Error::Argv);
    }
    Ok(())
}

/// Check the complete on-wire Exec budget, including identity, framing and entry lengths.
pub(crate) fn validate_argv<'a>(argv: impl IntoIterator<Item = &'a [u8]>) -> Result<(), Error> {
    let mut size = EXEC_FIXED_BYTES;
    for arg in argv {
        let room = MAX_CONTROL_FRAME - size;
        if room < 2 || arg.len() > room - 2 {
            return Err(Error::Length);
        }
        validate_argument(arg, size == EXEC_FIXED_BYTES)?;
        size += 2 + arg.len();
    }
    if size == EXEC_FIXED_BYTES {
        return Err(Error::Argv);
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorFrame<'a> {
    Hello(Identity),
    Exec {
        command: CommandId,
        argv: Argv<'a>,
    },
    /// Absolute chunk grant, across both streams, scoped to this command.
    OutputCredit {
        command: CommandId,
        through: u64,
    },
    Cancel(CommandId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Code(u8),
    Signal { number: u8, core_dumped: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecFailure {
    ExecutionFailed,
    Cancelled,
    IncompleteOutput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitFrame<'a> {
    Ready(Identity),
    ExecStarted(CommandId),
    /// The one-based chunk number is shared across stdout and stderr.
    Stdout {
        command: CommandId,
        chunk: u64,
        bytes: &'a [u8],
    },
    Stderr {
        command: CommandId,
        chunk: u64,
        bytes: &'a [u8],
    },
    ExecFinished {
        command: CommandId,
        exit: Exit,
    },
    ExecError {
        command: CommandId,
        failure: ExecFailure,
    },
    /// Nonterminal acknowledgment of a duplicate or older Exec request.
    RequestRejected(CommandId),
}

pub fn encode_supervisor<'a>(
    out: &'a mut [u8],
    frame: SupervisorFrame<'_>,
) -> Result<&'a [u8], Error> {
    let tag = match frame {
        SupervisorFrame::Hello(_) => HELLO,
        SupervisorFrame::Exec { .. } => EXEC,
        SupervisorFrame::OutputCredit { .. } => OUTPUT_CREDIT,
        SupervisorFrame::Cancel(_) => CANCEL,
    };
    encode(out, VERSION, tag, MAX_CONTROL_FRAME, |writer| match frame {
        SupervisorFrame::Hello(identity) => identity.write(writer),
        SupervisorFrame::Exec { command, argv } => {
            command.write(writer)?;
            argv.write(writer)
        }
        SupervisorFrame::OutputCredit { command, through } => {
            command.write(writer)?;
            writer.u64(nonzero(through)?)
        }
        SupervisorFrame::Cancel(command) => command.write(writer),
    })
}

pub fn decode_supervisor(frame: &[u8]) -> Result<SupervisorFrame<'_>, Error> {
    let (tag, mut reader) = decode(frame, VERSION, MAX_CONTROL_FRAME)?;
    let message = match tag {
        HELLO => SupervisorFrame::Hello(Identity::read(&mut reader)?),
        EXEC => SupervisorFrame::Exec {
            command: CommandId::read(&mut reader)?,
            argv: Argv::read(&mut reader)?,
        },
        OUTPUT_CREDIT => SupervisorFrame::OutputCredit {
            command: CommandId::read(&mut reader)?,
            through: nonzero(reader.u64()?)?,
        },
        CANCEL => SupervisorFrame::Cancel(CommandId::read(&mut reader)?),
        _ => return Err(Error::Tag),
    };
    reader.end()?;
    Ok(message)
}

pub fn encode_init<'a>(out: &'a mut [u8], frame: InitFrame<'_>) -> Result<&'a [u8], Error> {
    let (tag, max) = match frame {
        InitFrame::Ready(_) => (READY, MAX_CONTROL_FRAME),
        InitFrame::ExecStarted(_) => (EXEC_STARTED, MAX_CONTROL_FRAME),
        InitFrame::Stdout { .. } => (STDOUT, MAX_DATA_FRAME),
        InitFrame::Stderr { .. } => (STDERR, MAX_DATA_FRAME),
        InitFrame::ExecFinished { .. } => (EXEC_FINISHED, MAX_CONTROL_FRAME),
        InitFrame::ExecError { .. } => (EXEC_ERROR, MAX_CONTROL_FRAME),
        InitFrame::RequestRejected(_) => (REQUEST_REJECTED, MAX_CONTROL_FRAME),
    };
    encode(out, VERSION, tag, max, |writer| match frame {
        InitFrame::Ready(identity) => identity.write(writer),
        InitFrame::ExecStarted(command) | InitFrame::RequestRejected(command) => {
            command.write(writer)
        }
        InitFrame::Stdout {
            command,
            chunk,
            bytes,
        }
        | InitFrame::Stderr {
            command,
            chunk,
            bytes,
        } => {
            if bytes.len() > MAX_DATA_PAYLOAD {
                return Err(Error::Length);
            }
            command.write(writer)?;
            writer.u64(nonzero(chunk)?)?;
            writer.put(bytes)
        }
        InitFrame::ExecFinished { command, exit } => {
            command.write(writer)?;
            match exit {
                Exit::Code(code) => {
                    writer.u8(1)?;
                    writer.u8(code)
                }
                Exit::Signal {
                    number,
                    core_dumped,
                } => {
                    writer.u8(2)?;
                    writer.u8(nonzero(u64::from(number))? as u8)?;
                    writer.u8(u8::from(core_dumped))
                }
            }
        }
        InitFrame::ExecError { command, failure } => {
            command.write(writer)?;
            writer.u8(match failure {
                ExecFailure::ExecutionFailed => 1,
                ExecFailure::Cancelled => 2,
                ExecFailure::IncompleteOutput => 3,
            })
        }
    })
}

pub fn decode_init(frame: &[u8]) -> Result<InitFrame<'_>, Error> {
    let (tag, mut reader) = decode(frame, VERSION, MAX_CONTROL_FRAME)?;
    let message = match tag {
        READY => InitFrame::Ready(Identity::read(&mut reader)?),
        EXEC_STARTED => InitFrame::ExecStarted(CommandId::read(&mut reader)?),
        STDOUT | STDERR => {
            if frame.len() > MAX_DATA_FRAME {
                return Err(Error::Length);
            }
            let command = CommandId::read(&mut reader)?;
            let chunk = nonzero(reader.u64()?)?;
            let bytes = reader.rest();
            if tag == STDOUT {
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
            }
        }
        EXEC_FINISHED => InitFrame::ExecFinished {
            command: CommandId::read(&mut reader)?,
            exit: match reader.u8()? {
                1 => Exit::Code(reader.u8()?),
                2 => Exit::Signal {
                    number: nonzero(u64::from(reader.u8()?))? as u8,
                    core_dumped: match reader.u8()? {
                        0 => false,
                        1 => true,
                        _ => return Err(Error::Value),
                    },
                },
                _ => return Err(Error::Tag),
            },
        },
        EXEC_ERROR => InitFrame::ExecError {
            command: CommandId::read(&mut reader)?,
            failure: match reader.u8()? {
                1 => ExecFailure::ExecutionFailed,
                2 => ExecFailure::Cancelled,
                3 => ExecFailure::IncompleteOutput,
                _ => return Err(Error::Tag),
            },
        },
        REQUEST_REJECTED => InitFrame::RequestRejected(CommandId::read(&mut reader)?),
        _ => return Err(Error::Tag),
    };
    reader.end()?;
    Ok(message)
}

fn nonzero(value: u64) -> Result<u64, Error> {
    if value == 0 {
        return Err(Error::Value);
    }
    Ok(value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    /// First valid observation. The caller may apply the frame's effect once.
    Accepted,
    /// An old or duplicate frame. Do not apply any effect.
    Ignored,
    /// Reply with RequestRejected for the received Exec ID, without starting a child.
    RejectReplay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handshake {
    AwaitHello,
    AwaitReady,
    Ready,
    Closed,
}

#[derive(Debug, Default)]
struct Active {
    started: bool,
    cancelled: bool,
    credited: u64,
    emitted: u64,
}

/// One endpoint's protocol state, bound to its expected instance/setup identity.
/// Observe both incoming and outgoing frames in stream order. This validates admission,
/// not native effects or when data have been forwarded to a caller.
#[derive(Debug)]
pub struct Session {
    identity: Identity,
    handshake: Handshake,
    highest: i64,
    active: Option<Active>,
}

impl Session {
    pub fn new(identity: Identity) -> Result<Self, Error> {
        if identity.instance_id.0 == [0; 16]
            || identity.owner_epoch <= 0
            || identity.setup_sequence <= 0
        {
            return Err(Error::Identity);
        }
        Ok(Self {
            identity,
            handshake: Handshake::AwaitHello,
            highest: 0,
            active: None,
        })
    }

    pub fn send_supervisor<'a>(
        &mut self,
        out: &'a mut [u8],
        frame: SupervisorFrame<'_>,
    ) -> Result<(&'a [u8], Disposition), Error> {
        self.ensure_open()?;
        let bytes = encode_supervisor(out, frame)?;
        let disposition = self.observe_supervisor(frame);
        Ok((bytes, self.fail_closed(disposition)?))
    }

    pub fn receive_supervisor<'a>(
        &mut self,
        bytes: &'a [u8],
    ) -> Result<(SupervisorFrame<'a>, Disposition), Error> {
        self.ensure_open()?;
        let result = decode_supervisor(bytes)
            .and_then(|frame| self.observe_supervisor(frame).map(|d| (frame, d)));
        self.fail_closed(result)
    }

    pub fn send_init<'a>(
        &mut self,
        out: &'a mut [u8],
        frame: InitFrame<'_>,
    ) -> Result<(&'a [u8], Disposition), Error> {
        self.ensure_open()?;
        let bytes = encode_init(out, frame)?;
        let disposition = self.observe_init(frame, true);
        Ok((bytes, self.fail_closed(disposition)?))
    }

    pub fn receive_init<'a>(
        &mut self,
        bytes: &'a [u8],
    ) -> Result<(InitFrame<'a>, Disposition), Error> {
        self.ensure_open()?;
        let result = decode_init(bytes)
            .and_then(|frame| self.observe_init(frame, false).map(|d| (frame, d)));
        self.fail_closed(result)
    }

    /// Report an active command as unknown on EOF or transport failure, never as a terminal result.
    pub fn close(&mut self) -> Option<CommandId> {
        self.handshake = Handshake::Closed;
        self.active.take().map(|_| CommandId {
            setup: self.identity,
            sequence: self.highest,
        })
    }

    fn ensure_open(&self) -> Result<(), Error> {
        if self.handshake == Handshake::Closed {
            return Err(Error::Closed);
        }
        Ok(())
    }

    fn fail_closed<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        if result.is_err() {
            self.handshake = Handshake::Closed;
        }
        result
    }

    fn check_identity(&self, identity: Identity) -> Result<(), Error> {
        if self.identity != identity {
            return Err(Error::Identity);
        }
        Ok(())
    }

    fn check_command(&self, command: CommandId) -> Result<(), Error> {
        self.check_identity(command.setup)?;
        if self.handshake != Handshake::Ready {
            return Err(Error::Sequence);
        }
        Ok(())
    }

    fn current(&mut self, command: CommandId) -> Result<Option<&mut Active>, Error> {
        self.check_command(command)?;
        if command.sequence > self.highest {
            return Err(Error::Sequence);
        }
        if command.sequence < self.highest {
            return Ok(None);
        }
        Ok(self.active.as_mut())
    }

    fn observe_supervisor(&mut self, frame: SupervisorFrame<'_>) -> Result<Disposition, Error> {
        use Disposition::{Accepted, Ignored, RejectReplay};
        match frame {
            SupervisorFrame::Hello(identity) => {
                self.check_identity(identity)?;
                if self.handshake != Handshake::AwaitHello {
                    return Ok(Ignored);
                }
                self.handshake = Handshake::AwaitReady;
            }
            SupervisorFrame::Exec { command, .. } => {
                self.check_command(command)?;
                if command.sequence <= self.highest {
                    return Ok(RejectReplay);
                }
                if self.active.is_some() {
                    return Err(Error::Sequence);
                }
                self.highest = command.sequence;
                self.active = Some(Active::default());
            }
            SupervisorFrame::OutputCredit { command, through } => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                if through <= active.credited {
                    return Ok(Ignored);
                }
                if through - active.emitted > u64::from(MAX_OUTPUT_CREDIT) {
                    return Err(Error::Sequence);
                }
                active.credited = through;
            }
            SupervisorFrame::Cancel(command) => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                if active.cancelled {
                    return Ok(Ignored);
                }
                active.cancelled = true;
            }
        }
        Ok(Accepted)
    }

    fn observe_init(
        &mut self,
        frame: InitFrame<'_>,
        originating: bool,
    ) -> Result<Disposition, Error> {
        use Disposition::{Accepted, Ignored};
        match frame {
            InitFrame::Ready(identity) => {
                self.check_identity(identity)?;
                match self.handshake {
                    Handshake::AwaitReady => self.handshake = Handshake::Ready,
                    Handshake::Ready => return Ok(Ignored),
                    _ => return Err(Error::Sequence),
                }
            }
            InitFrame::ExecStarted(command) => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                if active.started {
                    return Ok(Ignored);
                }
                active.started = true;
            }
            InitFrame::Stdout { command, chunk, .. } | InitFrame::Stderr { command, chunk, .. } => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                if chunk <= active.emitted {
                    return Ok(Ignored);
                }
                if !active.started || chunk - active.emitted != 1 || chunk > active.credited {
                    return Err(Error::Sequence);
                }
                active.emitted = chunk;
            }
            InitFrame::ExecFinished { command, .. } => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                // Only init knows the order of its terminal and receipt of Cancel.
                // At the supervisor, a terminal may have crossed the outgoing Cancel.
                if !active.started || (originating && active.cancelled) {
                    return Err(Error::Sequence);
                }
                self.active = None;
            }
            InitFrame::ExecError { command, failure } => {
                let Some(active) = self.current(command)? else {
                    return Ok(Ignored);
                };
                match failure {
                    ExecFailure::ExecutionFailed if active.started => return Err(Error::Sequence),
                    ExecFailure::IncompleteOutput if !active.started => {
                        return Err(Error::Sequence);
                    }
                    _ => {}
                }
                self.active = None;
            }
            InitFrame::RequestRejected(command) => {
                self.check_command(command)?;
                if command.sequence > self.highest {
                    return Err(Error::Sequence);
                }
                return Ok(Ignored);
            }
        }
        Ok(Accepted)
    }
}
