use std::future::Future;
use std::io::{ErrorKind, IoSlice};

use anyhow::{Result, bail, ensure};
use swactor_process::TerminalSize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_DATA: usize = 16 * 1024;
pub const MAX_MEASUREMENT_CHUNK: usize = 8 * 1024;

/// Address family requested for a native connection. `Any` lets the dialer
/// pick; `Inet` and `Inet6` are hard filters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Family {
    #[default]
    Any,
    Inet,
    Inet6,
}

impl Family {
    pub const fn wire(self) -> u8 {
        match self {
            Self::Any => 0,
            Self::Inet => 1,
            Self::Inet6 => 2,
        }
    }

    pub fn from_wire(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Any),
            1 => Ok(Self::Inet),
            2 => Ok(Self::Inet6),
            _ => bail!("invalid address family {byte}"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    Open {
        target: String,
    },
    OpenTerminal {
        target: String,
        size: TerminalSize,
    },
    Exec {
        target: String,
        program: String,
        args: Vec<String>,
    },
    /// One `ssh` native session. The command vector is joined with one ASCII
    /// space on the wire; the daemon runs that string through the account
    /// shell. Decoding therefore yields at most one joined element.
    ShellOpen {
        target: String,
        command: Option<Vec<String>>,
        pty: bool,
        size: Option<TerminalSize>,
        env: Vec<(String, String)>,
        cwd: Option<String>,
    },
    /// Capability query sent before a `ShellOpenV2`.
    Features,
    /// Local-control proxy: ask the daemon to query the named peer. The peer
    /// receives [`Frame::Features`] on a fresh shell stream; the daemon relays
    /// the answer. A pre-v2 peer closes that stream and the daemon answers
    /// with an empty feature set.
    FeatureQuery {
        target: String,
    },
    /// Local only. The daemon owns the node's single authenticated endpoint.
    BridgeOpen {
        peer: [u8; 32],
        probe: bool,
    },
    FeaturesReply {
        protocol: u16,
        features: u64,
    },
    /// Versioned native shell open. `terminal.is_some()` is the PTY flag.
    ShellOpenV2 {
        target: String,
        command: Option<String>,
        terminal: Option<TerminalSize>,
        env: Vec<(String, String)>,
        cwd: Option<String>,
        connect_timeout_ms: u32,
        connection_attempts: u16,
        family: Family,
    },
    /// Liveness probe; any inbound frame resets the shim's timer.
    Keepalive,
    KeepaliveAck,
    Resize(TerminalSize),
    Describe,
    Name(String),
    Ready,
    Stdin(Vec<u8>),
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Exit(i32),
    Error(String),
    StdinClosed,
    Ping,
    ForgetName {
        name: String,
    },
    Echo(u64),
    EchoReply(u64),
    Sample {
        kind: u8,
        bytes: u32,
        duration_ms: u32,
    },
    SampleDone(u32),
    SessionId(u64),
    Version(String),
    MeasureBegin {
        run_id: [u8; 16],
        level: u8,
    },
    MeasureSnapshotChunk {
        phase: u8,
        index: u32,
        final_chunk: bool,
        bytes: Vec<u8>,
    },
    MeasureEnd {
        run_id: [u8; 16],
    },
    MeasureReleased {
        run_id: [u8; 16],
    },
    CopyPut {
        target: String,
        path: String,
        name: String,
        bytes: u64,
    },
    CopyGet {
        target: String,
        path: String,
    },
    CopyData {
        name: String,
        bytes: u64,
    },
    CopyDone,
    Admin(Vec<u8>),
    AdminResult(Vec<u8>),
}

/// Read ahead only after shell admission, never across the switch from
/// framed requests to raw file data. One read can supply header and payload.
pub fn session_reader<R: AsyncRead>(reader: R) -> tokio::io::BufReader<R> {
    tokio::io::BufReader::with_capacity(MAX_DATA + 5, reader)
}

pub enum SessionKind {
    Stdin,
    Stdout,
    Stderr,
    Control(Frame),
}

pub struct SessionPacket<'a> {
    pub kind: SessionKind,
    wire: &'a [u8],
}

impl SessionPacket<'_> {
    pub fn payload(&self) -> &[u8] {
        &self.wire[5..]
    }

    pub async fn forward(&self, writer: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        writer.write_all(self.wire).await?;
        writer.flush().await?;
        Ok(())
    }
}

/// Only for admitted, framed sessions. Borrow complete packets in place;
/// readahead must never consume raw file data following the opening request.
pub struct SessionReader<R> {
    inner: R,
    buf: Vec<u8>,
    start: usize,
}

impl<R: AsyncRead + Unpin> SessionReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(MAX_DATA + 5),
            start: 0,
        }
    }

    async fn fill(&mut self, need: usize) -> std::io::Result<bool> {
        if self.buf.len() - self.start < need {
            if self.buf.capacity() - self.start < need || self.start == self.buf.len() {
                self.buf.copy_within(self.start.., 0);
                self.buf.truncate(self.buf.len() - self.start);
                self.start = 0;
            }
            while self.buf.len() - self.start < need {
                if self.inner.read_buf(&mut self.buf).await? == 0 {
                    if self.buf.len() == self.start {
                        return Ok(false);
                    }
                    return Err(ErrorKind::UnexpectedEof.into());
                }
            }
        }
        Ok(true)
    }

    pub async fn next(&mut self) -> Result<Option<SessionPacket<'_>>> {
        if !self.fill(5).await? {
            return Ok(None);
        }
        let header = self.buf[self.start..][..5].try_into().unwrap();
        let (tag, len) = parse_header(header)?;
        self.fill(5 + len).await?;
        let wire = &self.buf[self.start..self.start + 5 + len];
        let kind = match tag {
            4 => SessionKind::Stdin,
            5 => SessionKind::Stdout,
            6 => SessionKind::Stderr,
            _ => SessionKind::Control(decode_control(tag, &wire[5..])?),
        };
        self.start += wire.len();
        Ok(Some(SessionPacket { kind, wire }))
    }
}

pub trait ShellWire: AsyncWrite + Unpin + Send {
    // Public traits that expose `async fn` hide the future's auto-trait
    // bounds; state them explicitly so the fuzz library can call these.
    #[cfg(target_os = "linux")]
    fn write_packet(&mut self, packet: &mut Vec<u8>) -> impl Future<Output = Result<()>> + Send {
        async move {
            self.write_all(packet).await?;
            self.flush().await?;
            Ok(())
        }
    }

    fn write_chunks(
        &mut self,
        header: [u8; 5],
        data: [Vec<u8>; 4],
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            self.write_all(&header).await?;
            for chunk in data {
                self.write_all(&chunk).await?;
            }
            self.flush().await?;
            Ok(())
        }
    }
}

impl ShellWire for iroh::endpoint::SendStream {
    #[cfg(target_os = "linux")]
    async fn write_packet(&mut self, packet: &mut Vec<u8>) -> Result<()> {
        // Do not pin a whole pipe buffer in the retransmit queue for an echo.
        // A half-full or larger packet can hand off its allocation directly.
        if packet.len() - 5 >= MAX_DATA / 2 {
            self.write_chunk(std::mem::take(packet).into()).await?;
        } else {
            self.write_all(packet).await?;
        }
        Ok(())
    }

    async fn write_chunks(&mut self, header: [u8; 5], data: [Vec<u8>; 4]) -> Result<()> {
        let used = data.iter().rposition(|chunk| !chunk.is_empty()).unwrap() + 1;
        let [a, b, c, d] = data;
        let mut chunks = [
            header.to_vec().into(),
            a.into(),
            b.into(),
            c.into(),
            d.into(),
        ];
        self.write_all_chunks(&mut chunks[..=used])
            .await
            .map_err(std::io::Error::from)?;
        Ok(())
    }
}

#[cfg(test)]
impl ShellWire for Vec<u8> {}
#[cfg(test)]
impl ShellWire for tokio::io::DuplexStream {}

pub async fn write_wire(
    writer: &mut impl ShellWire,
    frame: Frame,
    extra: [Vec<u8>; 3],
) -> Result<()> {
    let (tag, first) = match frame {
        Frame::Stdin(data) => (4, data),
        Frame::Stdout(data) => (5, data),
        Frame::Stderr(data) => (6, data),
        _ => return write_frame(writer, &frame).await,
    };
    let [b, c, d] = extra;
    let data = [first, b, c, d];
    let len = data.iter().map(Vec::len).sum();
    let header = make_header(tag, len)?;
    if len <= 64 {
        // Send a keystroke and its envelope as one QUIC write.
        let mut inline = [0; 5 + 64];
        inline[..5].copy_from_slice(&header);
        let mut end = 5;
        for chunk in data {
            inline[end..end + chunk.len()].copy_from_slice(&chunk);
            end += chunk.len();
        }
        writer.write_all(&inline[..end]).await?;
        writer.flush().await?;
    } else {
        // Transfer the original allocations to QUIC's retransmit buffer.
        writer.write_chunks(header, data).await?;
    }
    Ok(())
}

pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> Result<Option<Frame>> {
    read_frame_reusing(reader, &mut Vec::new()).await
}

/// Read one frame, taking the supplied storage only for a byte payload.
pub(crate) async fn read_frame_reusing(
    reader: &mut (impl AsyncRead + Unpin),
    storage: &mut Vec<u8>,
) -> Result<Option<Frame>> {
    let mut header = [0; 5];
    let read = reader.read(&mut header).await?;
    if read == 0 {
        return Ok(None);
    }
    if read < header.len() {
        reader.read_exact(&mut header[read..]).await?;
    }
    let (tag, len) = parse_header(header)?;
    if (4..=6).contains(&tag) {
        // The relay hands large stdin allocations to QUIC. Fill spare capacity
        // directly instead of zeroing each new payload before overwriting it.
        storage.clear();
        storage.reserve(len);
        let mut payload = reader.take(len as u64);
        while payload.limit() != 0 {
            if payload.read_buf(storage).await? == 0 {
                return Err(std::io::Error::from(ErrorKind::UnexpectedEof).into());
            }
        }
        let data = std::mem::take(storage);
        return Ok(Some(match tag {
            4 => Frame::Stdin(data),
            5 => Frame::Stdout(data),
            _ => Frame::Stderr(data),
        }));
    }
    // Decode the bounded control payload once, independent of the transport.
    // Most controls fit inline (including session correlation and measurements).
    let mut inline = [0; 17];
    let mut heap;
    let body = if len <= inline.len() {
        &mut inline[..len]
    } else {
        heap = vec![0; len];
        &mut heap[..]
    };
    reader.read_exact(body).await?;
    Ok(Some(decode_control(tag, body)?))
}

fn parse_header([tag, a, b, c, d]: [u8; 5]) -> Result<(u8, usize)> {
    let len = u32::from_be_bytes([a, b, c, d]) as usize;
    validate_header(tag, len)?;
    Ok((tag, len))
}

fn validate_header(tag: u8, len: usize) -> Result<()> {
    ensure!(len <= MAX_DATA, "shell frame exceeds {MAX_DATA} bytes");
    let valid = match tag {
        0 | 13 | 15 => (1..=256).contains(&len),
        1 | 3 | 9 | 10 | 30 => len == 0,
        2 => len <= 256,
        4..=6 | 14 | 27..=29 => true,
        7 | 12 | 19 => len == 4,
        8 => len <= 4096,
        11 => (5..=260).contains(&len),
        16 | 17 | 22 => len == 8,
        18 => len == 9,
        23 => len == 17,
        24 => (7..=MAX_MEASUREMENT_CHUNK + 6).contains(&len),
        25 | 26 => len == 16,
        31 | 32 => len != 0,
        33 => true,
        34 | 37 | 38 => len == 0,
        39 => (1..=256).contains(&len),
        40 => len == 33,
        35 => len == 10,
        36 => true,
        20 | 21 => bail!("reserved shell frame tag {tag}"),
        _ => bail!("unknown shell frame {tag}"),
    };
    ensure!(valid, "invalid payload length for shell frame {tag}");
    Ok(())
}

fn take<'a>(body: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    body.split_off(..len)
        .ok_or_else(|| std::io::Error::from(ErrorKind::UnexpectedEof).into())
}

fn field<const N: usize>(body: &mut &[u8]) -> Result<[u8; N]> {
    let (field, rest) = body
        .split_first_chunk()
        .ok_or_else(|| std::io::Error::from(ErrorKind::UnexpectedEof))?;
    *body = rest;
    Ok(*field)
}

fn text(body: &[u8]) -> Result<String> {
    Ok(std::str::from_utf8(body)?.to_owned())
}

fn read_exec_text(body: &mut &[u8]) -> Result<String> {
    let len = u16::from_be_bytes(field(body)?) as usize;
    text(take(body, len)?)
}

fn read_copy_text(body: &mut &[u8], max: usize) -> Result<String> {
    let len = u16::from_be_bytes(field(body)?) as usize;
    ensure!((1..=max).contains(&len), "invalid copy header field length");
    let bytes = take(body, len)?;
    ensure!(!bytes.contains(&0), "copy header field contains NUL");
    text(bytes)
}

fn decode_control(tag: u8, mut body: &[u8]) -> Result<Frame> {
    Ok(match tag {
        0 => Frame::Open {
            target: text(body)?,
        },
        1 => Frame::Describe,
        2 => Frame::Name(text(body)?),
        3 => Frame::Ready,
        7 => Frame::Exit(i32::from_be_bytes(field(&mut body)?)),
        8 => Frame::Error(text(body)?),
        9 => Frame::StdinClosed,
        10 => Frame::Ping,
        11 | 12 => {
            let size = TerminalSize {
                rows: u16::from_be_bytes(field(&mut body)?),
                cols: u16::from_be_bytes(field(&mut body)?),
            };
            ensure!(
                size.rows != 0 && size.cols != 0,
                "terminal dimensions must be nonzero"
            );
            if tag == 11 {
                Frame::OpenTerminal {
                    size,
                    target: text(body)?,
                }
            } else {
                Frame::Resize(size)
            }
        }
        13 => Frame::ForgetName { name: text(body)? },
        14 => {
            let target = read_exec_text(&mut body)?;
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            let program = read_exec_text(&mut body)?;
            ensure!(
                !program.is_empty() && !program.contains('\0'),
                "invalid executable"
            );
            let count = u16::from_be_bytes(field(&mut body)?) as usize;
            ensure!(count <= body.len() / 2, "invalid exec argument count");
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                let arg = read_exec_text(&mut body)?;
                ensure!(!arg.contains('\0'), "exec argument contains NUL");
                args.push(arg);
            }
            ensure!(body.is_empty(), "trailing exec payload");
            Frame::Exec {
                target,
                program,
                args,
            }
        }
        33 => decode_shell_open(&mut body)?,
        16 | 17 | 22 => {
            let token = u64::from_be_bytes(field(&mut body)?);
            match tag {
                16 => Frame::Echo(token),
                17 => Frame::EchoReply(token),
                _ => Frame::SessionId(token),
            }
        }
        18 => {
            let [kind] = field(&mut body)?;
            let bytes = u32::from_be_bytes(field(&mut body)?);
            let duration_ms = u32::from_be_bytes(field(&mut body)?);
            ensure!(
                valid_sample(kind, bytes, duration_ms),
                "sample exceeds limits"
            );
            Frame::Sample {
                kind,
                bytes,
                duration_ms,
            }
        }
        19 => Frame::SampleDone(u32::from_be_bytes(field(&mut body)?)),
        15 => Frame::Version(text(body)?),
        23 => {
            let run_id = field(&mut body)?;
            let [level] = field(&mut body)?;
            ensure!(level <= 2, "invalid measurement level");
            Frame::MeasureBegin { run_id, level }
        }
        24 => {
            let [phase] = field(&mut body)?;
            let index = u32::from_be_bytes(field(&mut body)?);
            let [final_chunk] = field(&mut body)?;
            ensure!(
                phase <= 1 && final_chunk <= 1,
                "invalid measurement chunk flags"
            );
            Frame::MeasureSnapshotChunk {
                phase,
                index,
                final_chunk: final_chunk != 0,
                bytes: body.to_vec(),
            }
        }
        25 | 26 => {
            let run_id = field(&mut body)?;
            if tag == 25 {
                Frame::MeasureEnd { run_id }
            } else {
                Frame::MeasureReleased { run_id }
            }
        }
        27..=29 => {
            let frame = match tag {
                27 => Frame::CopyPut {
                    target: read_copy_text(&mut body, 256)?,
                    path: read_copy_text(&mut body, 4096)?,
                    name: read_copy_text(&mut body, 4096)?,
                    bytes: u64::from_be_bytes(field(&mut body)?),
                },
                28 => Frame::CopyGet {
                    target: read_copy_text(&mut body, 256)?,
                    path: read_copy_text(&mut body, 4096)?,
                },
                _ => Frame::CopyData {
                    name: read_copy_text(&mut body, 4096)?,
                    bytes: u64::from_be_bytes(field(&mut body)?),
                },
            };
            ensure!(body.is_empty(), "trailing copy header data");
            frame
        }
        30 => Frame::CopyDone,
        34 => {
            ensure!(body.is_empty(), "trailing features payload");
            Frame::Features
        }
        39 => {
            let target = text(body)?;
            ensure!(
                !target.is_empty() && target.len() <= 256 && !target.contains('\0'),
                "invalid feature query target"
            );
            Frame::FeatureQuery { target }
        }
        40 => Frame::BridgeOpen {
            peer: field(&mut body)?,
            probe: match body[0] {
                0 => false,
                1 => true,
                _ => bail!("invalid bridge operation"),
            },
        },
        35 => {
            let protocol = u16::from_be_bytes(field(&mut body)?);
            let features = u64::from_be_bytes(field(&mut body)?);
            ensure!(body.is_empty(), "trailing features reply payload");
            Frame::FeaturesReply { protocol, features }
        }
        36 => decode_shell_open_v2(&mut body)?,
        37 => {
            ensure!(body.is_empty(), "trailing keepalive payload");
            Frame::Keepalive
        }
        38 => {
            ensure!(body.is_empty(), "trailing keepalive ack payload");
            Frame::KeepaliveAck
        }
        31 | 32 => {
            ensure!(!body.is_empty(), "empty admin frame");
            if tag == 31 {
                Frame::Admin(body.to_vec())
            } else {
                Frame::AdminResult(body.to_vec())
            }
        }
        _ => unreachable!("control tag validated before reading the payload"),
    })
}

fn valid_sample(kind: u8, bytes: u32, duration_ms: u32) -> bool {
    kind <= 2 && bytes <= 1024 * 1024 && (1..=5000).contains(&duration_ms)
}

fn copy_text_len(text: &str, max: usize) -> Result<usize> {
    ensure!(
        !text.is_empty() && text.len() <= max && !text.contains('\0'),
        "invalid copy header field"
    );
    Ok(2 + text.len())
}

const SHELL_OPEN_COMMAND: u8 = 1;
const SHELL_OPEN_PTY: u8 = 2;
const SHELL_OPEN_CWD: u8 = 4;

fn decode_shell_open(body: &mut &[u8]) -> Result<Frame> {
    let target = read_exec_text(body)?;
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    let [flags] = field(body)?;
    ensure!(flags & !7 == 0, "unknown shell open flags");
    let pty = flags & SHELL_OPEN_PTY != 0;
    let size = if pty {
        let size = TerminalSize {
            rows: u16::from_be_bytes(field(body)?),
            cols: u16::from_be_bytes(field(body)?),
        };
        ensure!(
            size.rows != 0 && size.cols != 0,
            "terminal dimensions must be nonzero"
        );
        Some(size)
    } else {
        None
    };
    let command = if flags & SHELL_OPEN_COMMAND != 0 {
        let command = read_exec_text(body)?;
        ensure!(!command.contains('\0'), "shell command contains NUL");
        Some(vec![command])
    } else {
        None
    };
    let count = u16::from_be_bytes(field(body)?) as usize;
    ensure!(count <= body.len() / 4, "invalid shell environment count");
    let mut env = Vec::with_capacity(count);
    for _ in 0..count {
        let name = read_exec_text(body)?;
        let value = read_exec_text(body)?;
        ensure!(
            !name.is_empty() && !name.contains('=') && !name.contains('\0'),
            "invalid shell environment name"
        );
        ensure!(
            !value.contains('\0'),
            "shell environment value contains NUL"
        );
        env.push((name, value));
    }
    let cwd = if flags & SHELL_OPEN_CWD != 0 {
        let cwd = read_exec_text(body)?;
        ensure!(
            !cwd.is_empty() && cwd.len() <= 4096 && !cwd.contains('\0'),
            "invalid working directory"
        );
        Some(cwd)
    } else {
        None
    };
    ensure!(body.is_empty(), "trailing shell open payload");
    Ok(Frame::ShellOpen {
        target,
        command,
        pty,
        size,
        env,
        cwd,
    })
}

fn shell_open_len(
    target: &str,
    command: Option<&[String]>,
    pty: bool,
    size: Option<TerminalSize>,
    env: &[(String, String)],
    cwd: Option<&str>,
) -> Result<usize> {
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    ensure!(
        pty == size.is_some(),
        "shell open terminal size must match its PTY flag"
    );
    let mut len = 2 + target.len() + 1;
    if let Some(size) = size {
        ensure!(
            size.rows != 0 && size.cols != 0,
            "terminal dimensions must be nonzero"
        );
        len += 4;
    }
    if let Some(command) = command {
        let command = command.join(" ");
        ensure!(
            command.len() <= u16::MAX as usize && !command.contains('\0'),
            "shell command too long"
        );
        len += 2 + command.len();
    }
    ensure!(
        env.len() <= u16::MAX as usize && env.len() <= MAX_DATA / 4,
        "shell environment too large"
    );
    len += 2;
    for (name, value) in env {
        ensure!(
            !name.is_empty() && !name.contains('=') && !name.contains('\0'),
            "invalid shell environment name"
        );
        ensure!(
            !value.contains('\0'),
            "shell environment value contains NUL"
        );
        ensure!(
            name.len() <= u16::MAX as usize && value.len() <= u16::MAX as usize,
            "shell environment entry too long"
        );
        len += 4 + name.len() + value.len();
        ensure!(len <= MAX_DATA, "shell open request too large");
    }
    if let Some(cwd) = cwd {
        ensure!(
            !cwd.is_empty() && cwd.len() <= 4096 && !cwd.contains('\0'),
            "invalid working directory"
        );
        len += 2 + cwd.len();
    }
    ensure!(len <= MAX_DATA, "shell open request too large");
    Ok(len)
}

fn write_shell_text(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(&(text.len() as u16).to_be_bytes());
    body.extend_from_slice(text.as_bytes());
}

const SHELL_OPEN_V2_COMMAND: u8 = 1;
const SHELL_OPEN_V2_TERMINAL: u8 = 2;
const SHELL_OPEN_V2_CWD: u8 = 4;

fn shell_open_v2_len(
    target: &str,
    command: Option<&str>,
    terminal: Option<TerminalSize>,
    env: &[(String, String)],
    cwd: Option<&str>,
) -> Result<usize> {
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    let mut len = 2 + target.len() + 1;
    if let Some(command) = command {
        ensure!(
            command.len() <= u16::MAX as usize && !command.contains('\0'),
            "shell command too long"
        );
        len += 2 + command.len();
    }
    if let Some(size) = terminal {
        ensure!(
            size.rows != 0 && size.cols != 0,
            "terminal dimensions must be nonzero"
        );
        len += 4;
    }
    ensure!(
        env.len() <= u16::MAX as usize,
        "too many shell environment entries"
    );
    len += 2;
    for (name, value) in env {
        ensure!(
            !name.is_empty() && !name.contains('=') && !name.contains('\0'),
            "invalid shell environment name"
        );
        ensure!(
            !value.contains('\0'),
            "shell environment value contains NUL"
        );
        ensure!(
            name.len() <= u16::MAX as usize && value.len() <= u16::MAX as usize,
            "shell environment entry too long"
        );
        len += 4 + name.len() + value.len();
    }
    if let Some(cwd) = cwd {
        ensure!(
            !cwd.is_empty() && cwd.len() <= 4096 && !cwd.contains('\0'),
            "invalid working directory"
        );
        len += 2 + cwd.len();
    }
    len += 4 + 2 + 1;
    ensure!(len <= MAX_DATA, "shell open v2 request too large");
    Ok(len)
}

fn decode_shell_open_v2(body: &mut &[u8]) -> Result<Frame> {
    let target = read_exec_text(body)?;
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    let [flags] = field(body)?;
    ensure!(
        flags & !(SHELL_OPEN_V2_COMMAND | SHELL_OPEN_V2_TERMINAL | SHELL_OPEN_V2_CWD) == 0,
        "unknown shell open v2 flags"
    );
    let terminal = if flags & SHELL_OPEN_V2_TERMINAL != 0 {
        let size = TerminalSize {
            rows: u16::from_be_bytes(field(body)?),
            cols: u16::from_be_bytes(field(body)?),
        };
        ensure!(
            size.rows != 0 && size.cols != 0,
            "terminal dimensions must be nonzero"
        );
        Some(size)
    } else {
        None
    };
    let command = if flags & SHELL_OPEN_V2_COMMAND != 0 {
        let command = read_exec_text(body)?;
        ensure!(!command.contains('\0'), "shell command contains NUL");
        Some(command)
    } else {
        None
    };
    let count = u16::from_be_bytes(field(body)?) as usize;
    ensure!(count <= body.len() / 4, "invalid shell environment count");
    let mut env = Vec::with_capacity(count);
    for _ in 0..count {
        let name = read_exec_text(body)?;
        let value = read_exec_text(body)?;
        ensure!(
            !name.is_empty() && !name.contains('=') && !name.contains('\0'),
            "invalid shell environment name"
        );
        ensure!(
            !value.contains('\0'),
            "shell environment value contains NUL"
        );
        env.push((name, value));
    }
    let cwd = if flags & SHELL_OPEN_V2_CWD != 0 {
        let cwd = read_exec_text(body)?;
        ensure!(
            !cwd.is_empty() && cwd.len() <= 4096 && !cwd.contains('\0'),
            "invalid working directory"
        );
        Some(cwd)
    } else {
        None
    };
    let connect_timeout_ms = u32::from_be_bytes(field(body)?);
    let connection_attempts = u16::from_be_bytes(field(body)?);
    let [family] = field(body)?;
    let family = Family::from_wire(family)?;
    ensure!(body.is_empty(), "trailing shell open v2 payload");
    Ok(Frame::ShellOpenV2 {
        target,
        command,
        terminal,
        env,
        cwd,
        connect_timeout_ms,
        connection_attempts,
        family,
    })
}

fn exec_len(target: &str, program: &str, args: &[String]) -> Result<usize> {
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    ensure!(
        !program.is_empty() && !program.contains('\0'),
        "invalid executable"
    );
    ensure!(
        program.len() <= MAX_DATA && args.len() <= MAX_DATA / 2,
        "exec request too large"
    );
    let mut len = 6 + target.len() + program.len();
    ensure!(len <= MAX_DATA, "exec request too large");
    for arg in args {
        ensure!(!arg.contains('\0'), "exec argument contains NUL");
        ensure!(arg.len() <= MAX_DATA, "exec argument too large");
        len += 2 + arg.len();
        ensure!(len <= MAX_DATA, "exec request too large");
    }
    Ok(len)
}

fn write_exec_text(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(&(text.len() as u16).to_be_bytes());
    body.extend_from_slice(text.as_bytes());
}

fn frame_header(frame: &Frame) -> Result<[u8; 5]> {
    let (tag, len) = match frame {
        Frame::Open { target } => {
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            (0, target.len())
        }
        Frame::OpenTerminal { target, size } => {
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            ensure!(
                size.rows != 0 && size.cols != 0,
                "terminal dimensions must be nonzero"
            );
            (11, target.len() + 4)
        }
        Frame::Exec {
            target,
            program,
            args,
        } => (14, exec_len(target, program, args)?),
        Frame::ShellOpen {
            target,
            command,
            pty,
            size,
            env,
            cwd,
        } => (
            33,
            shell_open_len(target, command.as_deref(), *pty, *size, env, cwd.as_deref())?,
        ),
        Frame::Features => (34, 0),
        Frame::FeatureQuery { target } => {
            ensure!(
                !target.is_empty() && target.len() <= 256 && !target.contains('\0'),
                "invalid feature query target"
            );
            (39, target.len())
        }
        Frame::BridgeOpen { .. } => (40, 33),
        Frame::FeaturesReply { .. } => (35, 10),
        Frame::ShellOpenV2 {
            target,
            command,
            terminal,
            env,
            cwd,
            connect_timeout_ms: _,
            connection_attempts: _,
            family: _,
        } => (
            36,
            shell_open_v2_len(target, command.as_deref(), *terminal, env, cwd.as_deref())?,
        ),
        Frame::Keepalive => (37, 0),
        Frame::KeepaliveAck => (38, 0),
        Frame::Resize(size) => {
            ensure!(
                size.rows != 0 && size.cols != 0,
                "terminal dimensions must be nonzero"
            );
            (12, 4)
        }
        Frame::Describe => (1, 0),
        Frame::Name(name) => {
            ensure!(name.len() <= 256, "node name too long");
            (2, name.len())
        }
        Frame::Ready => (3, 0),
        Frame::Stdin(data) => (4, data.len()),
        Frame::Stdout(data) => (5, data.len()),
        Frame::Stderr(data) => (6, data.len()),
        Frame::Exit(_) => (7, 4),
        Frame::Error(error) => {
            ensure!(error.len() <= 4096, "shell error too long");
            (8, error.len())
        }
        Frame::StdinClosed => (9, 0),
        Frame::Ping => (10, 0),
        Frame::ForgetName { name } => {
            ensure!(
                !name.is_empty() && name.len() <= 256,
                "invalid forgotten name"
            );
            (13, name.len())
        }
        Frame::Echo(_) => (16, 8),
        Frame::EchoReply(_) => (17, 8),
        Frame::Sample {
            kind,
            bytes,
            duration_ms,
        } => {
            ensure!(
                valid_sample(*kind, *bytes, *duration_ms),
                "sample exceeds limits"
            );
            (18, 9)
        }
        Frame::SampleDone(_) => (19, 4),
        Frame::SessionId(_) => (22, 8),
        Frame::Version(version) => {
            ensure!(
                !version.is_empty() && version.len() <= 256,
                "invalid daemon version"
            );
            (15, version.len())
        }
        Frame::MeasureBegin { level, .. } => {
            ensure!(*level <= 2, "invalid measurement level");
            (23, 17)
        }
        Frame::MeasureSnapshotChunk { phase, bytes, .. } => {
            ensure!(
                *phase <= 1 && !bytes.is_empty() && bytes.len() <= MAX_MEASUREMENT_CHUNK,
                "invalid measurement chunk"
            );
            (24, bytes.len() + 6)
        }
        Frame::MeasureEnd { .. } => (25, 16),
        Frame::MeasureReleased { .. } => (26, 16),
        Frame::CopyPut {
            target, path, name, ..
        } => (
            27,
            copy_text_len(target, 256)?
                + copy_text_len(path, 4096)?
                + copy_text_len(name, 4096)?
                + 8,
        ),
        Frame::CopyGet { target, path } => {
            (28, copy_text_len(target, 256)? + copy_text_len(path, 4096)?)
        }
        Frame::CopyData { name, .. } => (29, copy_text_len(name, 4096)? + 8),
        Frame::CopyDone => (30, 0),
        Frame::Admin(bytes) => {
            ensure!(
                !bytes.is_empty() && bytes.len() <= MAX_DATA,
                "invalid admin frame"
            );
            (31, bytes.len())
        }
        Frame::AdminResult(bytes) => {
            ensure!(
                !bytes.is_empty() && bytes.len() <= MAX_DATA,
                "invalid admin result"
            );
            (32, bytes.len())
        }
    };
    make_header(tag, len)
}

fn make_header(tag: u8, len: usize) -> Result<[u8; 5]> {
    ensure!(len <= MAX_DATA, "shell frame exceeds {MAX_DATA} bytes");
    let [a, b, c, d] = (len as u32).to_be_bytes();
    Ok([tag, a, b, c, d])
}

/// A pipe read already supplied the payload behind five bytes of headroom.
/// Submit one contiguous frame without allocating a standalone header/chunk.
#[cfg(target_os = "linux")]
pub async fn write_output_buffer(
    writer: &mut impl ShellWire,
    stderr: bool,
    frame: &mut Vec<u8>,
) -> Result<()> {
    let (header, payload) = frame.split_at_mut(5);
    header.copy_from_slice(&make_header(if stderr { 6 } else { 5 }, payload.len())?);
    writer.write_packet(frame).await
}

pub async fn write_frame(writer: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> Result<()> {
    let header = frame_header(frame)?;
    if let Frame::Stdin(data) | Frame::Stdout(data) | Frame::Stderr(data) = frame {
        write_data(writer, &header, data).await?;
    } else if header[1..] == [0; 4] {
        writer.write_all(&header).await?;
    } else {
        let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        let mut buffer = Vec::with_capacity(5 + len);
        buffer.extend_from_slice(&header);
        encode_control(&mut buffer, frame);
        debug_assert_eq!(
            buffer.len(),
            5 + len,
            "shell frame {} header/payload length mismatch",
            header[0]
        );
        writer.write_all(&buffer).await?;
    }
    writer.flush().await?;
    Ok(())
}

async fn write_data(
    writer: &mut (impl AsyncWrite + Unpin),
    header: &[u8; 5],
    data: &[u8],
) -> Result<()> {
    if writer.is_write_vectored() {
        // Local sockets can send the header and borrowed payload together.
        // Complete short writes in order without gathering into a new buffer.
        let written = writer
            .write_vectored(&[IoSlice::new(header), IoSlice::new(data)])
            .await?;
        if written == 0 {
            return Err(std::io::Error::from(ErrorKind::WriteZero).into());
        }
        if written < header.len() {
            writer.write_all(&header[written..]).await?;
        }
        writer
            .write_all(&data[written.saturating_sub(header.len())..])
            .await?;
    } else {
        writer.write_all(header).await?;
        writer.write_all(data).await?;
    }
    Ok(())
}

fn encode_control(body: &mut Vec<u8>, frame: &Frame) {
    match frame {
        Frame::Open { target } | Frame::ForgetName { name: target } => {
            body.extend_from_slice(target.as_bytes());
        }
        Frame::OpenTerminal { target, size } => {
            body.extend_from_slice(&size.rows.to_be_bytes());
            body.extend_from_slice(&size.cols.to_be_bytes());
            body.extend_from_slice(target.as_bytes());
        }
        Frame::Exec {
            target,
            program,
            args,
        } => {
            write_exec_text(body, target);
            write_exec_text(body, program);
            body.extend_from_slice(&(args.len() as u16).to_be_bytes());
            for arg in args {
                write_exec_text(body, arg);
            }
        }
        Frame::Features | Frame::Keepalive | Frame::KeepaliveAck => {}
        Frame::FeatureQuery { target } => body.extend_from_slice(target.as_bytes()),
        Frame::BridgeOpen { peer, probe } => {
            body.extend_from_slice(peer);
            body.push(u8::from(*probe));
        }
        Frame::FeaturesReply { protocol, features } => {
            body.extend_from_slice(&protocol.to_be_bytes());
            body.extend_from_slice(&features.to_be_bytes());
        }
        Frame::ShellOpenV2 {
            target,
            command,
            terminal,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => {
            write_shell_text(body, target);
            let mut flags = 0u8;
            if command.is_some() {
                flags |= SHELL_OPEN_V2_COMMAND;
            }
            if terminal.is_some() {
                flags |= SHELL_OPEN_V2_TERMINAL;
            }
            if cwd.is_some() {
                flags |= SHELL_OPEN_V2_CWD;
            }
            body.push(flags);
            if let Some(size) = terminal {
                body.extend_from_slice(&size.rows.to_be_bytes());
                body.extend_from_slice(&size.cols.to_be_bytes());
            }
            if let Some(command) = command {
                write_shell_text(body, command);
            }
            body.extend_from_slice(&(env.len() as u16).to_be_bytes());
            for (name, value) in env {
                write_shell_text(body, name);
                write_shell_text(body, value);
            }
            if let Some(cwd) = cwd {
                write_shell_text(body, cwd);
            }
            body.extend_from_slice(&connect_timeout_ms.to_be_bytes());
            body.extend_from_slice(&connection_attempts.to_be_bytes());
            body.push(family.wire());
        }
        Frame::ShellOpen {
            target,
            command,
            pty,
            size,
            env,
            cwd,
        } => {
            write_shell_text(body, target);
            let mut flags = 0u8;
            if command.is_some() {
                flags |= SHELL_OPEN_COMMAND;
            }
            if *pty {
                flags |= SHELL_OPEN_PTY;
            }
            if cwd.is_some() {
                flags |= SHELL_OPEN_CWD;
            }
            body.push(flags);
            if let Some(size) = size {
                debug_assert!(*pty);
                body.extend_from_slice(&size.rows.to_be_bytes());
                body.extend_from_slice(&size.cols.to_be_bytes());
            }
            if let Some(command) = command {
                write_shell_text(body, &command.join(" "));
            }
            body.extend_from_slice(&(env.len() as u16).to_be_bytes());
            for (name, value) in env {
                write_shell_text(body, name);
                write_shell_text(body, value);
            }
            if let Some(cwd) = cwd {
                write_shell_text(body, cwd);
            }
        }
        Frame::Resize(size) => {
            body.extend_from_slice(&size.rows.to_be_bytes());
            body.extend_from_slice(&size.cols.to_be_bytes());
        }
        Frame::Echo(token) | Frame::EchoReply(token) | Frame::SessionId(token) => {
            body.extend_from_slice(&token.to_be_bytes());
        }
        Frame::Sample {
            kind,
            bytes,
            duration_ms,
        } => {
            body.push(*kind);
            body.extend_from_slice(&bytes.to_be_bytes());
            body.extend_from_slice(&duration_ms.to_be_bytes());
        }
        Frame::SampleDone(bytes) => body.extend_from_slice(&bytes.to_be_bytes()),
        Frame::Name(text) | Frame::Error(text) | Frame::Version(text) => {
            body.extend_from_slice(text.as_bytes());
        }
        Frame::Stdin(_) | Frame::Stdout(_) | Frame::Stderr(_) => {
            unreachable!("borrowed data payload")
        }
        Frame::Exit(code) => body.extend_from_slice(&code.to_be_bytes()),
        Frame::MeasureBegin { run_id, level } => {
            body.extend_from_slice(run_id);
            body.push(*level);
        }
        Frame::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        } => {
            body.push(*phase);
            body.extend_from_slice(&index.to_be_bytes());
            body.push(u8::from(*final_chunk));
            body.extend_from_slice(bytes);
        }
        Frame::MeasureEnd { run_id } | Frame::MeasureReleased { run_id } => {
            body.extend_from_slice(run_id);
        }
        Frame::CopyPut {
            target,
            path,
            name,
            bytes,
        } => {
            write_exec_text(body, target);
            write_exec_text(body, path);
            write_exec_text(body, name);
            body.extend_from_slice(&bytes.to_be_bytes());
        }
        Frame::CopyGet { target, path } => {
            write_exec_text(body, target);
            write_exec_text(body, path);
        }
        Frame::CopyData { name, bytes } => {
            write_exec_text(body, name);
            body.extend_from_slice(&bytes.to_be_bytes());
        }
        Frame::Admin(bytes) | Frame::AdminResult(bytes) => body.extend_from_slice(bytes),
        Frame::Describe | Frame::Ready | Frame::StdinClosed | Frame::Ping | Frame::CopyDone => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_frames_preserve_tags_bytes_and_signed_status() {
        engine_test!({
            let (mut writer, mut reader) = tokio::io::duplex(1);
            let frames = vec![
                Frame::Open {
                    target: "computer".to_owned(),
                },
                Frame::Describe,
                Frame::Name("node".to_owned()),
                Frame::Ready,
                Frame::Stdin(vec![0, 255, 10]),
                Frame::Stdout(vec![7; MAX_DATA]),
                Frame::Stderr(vec![0, 254]),
                Frame::Exit(-23),
                Frame::Error("é".to_owned()),
                Frame::StdinClosed,
                Frame::Ping,
                Frame::OpenTerminal {
                    target: "terminal".to_owned(),
                    size: TerminalSize { rows: 24, cols: 80 },
                },
                Frame::Resize(TerminalSize {
                    rows: 45,
                    cols: 132,
                }),
                Frame::ForgetName {
                    name: "old-computer".to_owned(),
                },
                Frame::Exec {
                    target: "member".to_owned(),
                    program: "printf".to_owned(),
                    args: vec!["%s".to_owned(), String::new(), "'$HOME; é".to_owned()],
                },
                Frame::ShellOpen {
                    target: "member".to_owned(),
                    command: Some(vec!["printf '%s' \"$HOME; é\"".to_owned()]),
                    pty: true,
                    size: Some(TerminalSize {
                        rows: 40,
                        cols: 100,
                    }),
                    env: vec![
                        ("LANG".to_owned(), "C".to_owned()),
                        ("EMPTY".to_owned(), String::new()),
                    ],
                    cwd: Some("/tmp/one file".to_owned()),
                },
                Frame::Version("6b7e71a0-dirty".to_owned()),
                Frame::MeasureBegin {
                    run_id: [7; 16],
                    level: 2,
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 17,
                    final_chunk: true,
                    bytes: vec![9; MAX_MEASUREMENT_CHUNK],
                },
                Frame::MeasureEnd { run_id: [7; 16] },
                Frame::MeasureReleased { run_id: [7; 16] },
                Frame::CopyPut {
                    target: "member".to_owned(),
                    path: "/tmp/one file".to_owned(),
                    name: "one:file".to_owned(),
                    bytes: u64::MAX,
                },
                Frame::CopyGet {
                    target: "member".to_owned(),
                    path: "literal[*]".to_owned(),
                },
                Frame::CopyData {
                    name: "one:file".to_owned(),
                    bytes: 0,
                },
                Frame::CopyDone,
                Frame::Admin(br#"{"version":1,"op":"status"}"#.to_vec()),
                Frame::AdminResult(br#"{"node":"x"}"#.to_vec()),
            ];
            let send = async {
                for frame in &frames {
                    write_frame(&mut writer, frame).await.unwrap();
                }
                writer.shutdown().await.unwrap();
            };
            let receive = async {
                for expected in &frames {
                    assert_eq!(
                        read_frame(&mut reader).await.unwrap().as_ref(),
                        Some(expected)
                    );
                }
                assert_eq!(read_frame(&mut reader).await.unwrap(), None);
            };
            tokio::join!(send, receive);
        });
    }

    #[test]
    fn v2_shell_open_rejects_invalid_fields_before_writing() {
        engine_test!({
            let long = "x".repeat(65536);
            let mut output = Vec::new();
            let frames = [
                Frame::ShellOpenV2 {
                    target: String::new(),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "m".repeat(257),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: Some("bad\0command".to_owned()),
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: Some(long.clone()),
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: Some(TerminalSize { rows: 0, cols: 80 }),
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: Some(TerminalSize { rows: 24, cols: 0 }),
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![(String::new(), "value".to_owned())],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("NA=ME".to_owned(), "value".to_owned())],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("NAME\0".to_owned(), "value".to_owned())],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("NAME".to_owned(), "val\0ue".to_owned())],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: Some(String::new()),
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: Some("bad\0cwd".to_owned()),
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: Some("c".repeat(4097)),
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("A".to_owned(), "B".to_owned()); MAX_DATA / 4],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("A".repeat(65536), "B".to_owned())],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: vec![("A".to_owned(), "B".repeat(65536))],
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
            ];
            for frame in frames {
                assert!(
                    write_frame(&mut output, &frame).await.is_err(),
                    "accepted {frame:?}"
                );
                assert!(output.is_empty(), "invalid v2 frame wrote a partial header");
            }
        });
    }

    #[test]
    fn v2_frames_reject_malformed_wire() {
        engine_test!({
            fn v2(target: &str, flags: u8, tail: &[u8]) -> Vec<u8> {
                let mut body = Vec::new();
                body.extend_from_slice(&(target.len() as u16).to_be_bytes());
                body.extend_from_slice(target.as_bytes());
                body.push(flags);
                body.extend_from_slice(tail);
                let mut wire = vec![36];
                wire.extend_from_slice(&(body.len() as u32).to_be_bytes());
                wire.extend_from_slice(&body);
                wire
            }
            let terminal = |rows: u16, cols: u16, tail: &[u8]| {
                let mut bytes = rows.to_be_bytes().to_vec();
                bytes.extend_from_slice(&cols.to_be_bytes());
                bytes.extend_from_slice(tail);
                bytes
            };
            let fields = |count: u16, env: &[u8], cwd: &[u8], tail: &[u8]| {
                let mut bytes = count.to_be_bytes().to_vec();
                bytes.extend_from_slice(env);
                bytes.extend_from_slice(cwd);
                bytes.extend_from_slice(tail);
                bytes
            };
            let v2_tail = |timeout: u32, attempts: u16, family: u8| {
                let mut bytes = timeout.to_be_bytes().to_vec();
                bytes.extend_from_slice(&attempts.to_be_bytes());
                bytes.push(family);
                bytes
            };
            let text = |value: &str| {
                let mut bytes = (value.len() as u16).to_be_bytes().to_vec();
                bytes.extend_from_slice(value.as_bytes());
                bytes
            };
            let mut empty_env = Vec::new();
            empty_env.extend_from_slice(&0u16.to_be_bytes());
            let mut invalid_env = 1u16.to_be_bytes().to_vec();
            invalid_env.extend_from_slice(&text("NA=ME"));
            invalid_env.extend_from_slice(&text("value"));
            let mut good_tail = empty_env.clone();
            good_tail.extend_from_slice(&v2_tail(0, 0, 0));
            let mut cwd_tail = empty_env.clone();
            cwd_tail.extend_from_slice(&text("/"));
            cwd_tail.extend_from_slice(&v2_tail(0, 0, 0));
            let mut trailing = good_tail.clone();
            trailing.push(0);

            let cases = vec![
                vec![34, 0, 0, 0, 1, 0],
                vec![35, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                vec![35, 0, 0, 0, 11, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                vec![37, 0, 0, 0, 1, 0],
                vec![38, 0, 0, 0, 1, 0],
                vec![20, 0, 0, 0, 0],
                vec![21, 0, 0, 0, 0],
                vec![39, 0, 0, 0, 0],
                v2("member", 0, &[]),
                v2("member", 8, &[0, 0]),
                v2("member", 2, &terminal(0, 80, &good_tail)),
                v2(
                    "member",
                    0,
                    &fields(1, &[0, 0, 0, 0], &[], &v2_tail(0, 0, 0)),
                ),
                v2("member", 0, &fields(0, &[], &[], &v2_tail(0, 0, 3))),
                v2("member", 0, &fields(0, &[], &[], &trailing)),
                v2("member", 4, &fields(0, &[], &[], &v2_tail(0, 0, 0))),
                v2("member", 4, &fields(0, &[], &[0, 0], &v2_tail(0, 0, 0))),
                v2("member", 0, &[0xff, 0xff]),
                v2("", 0, &good_tail),
                v2("member", 2, &terminal(0, 0, &good_tail)),
                v2(
                    "member",
                    0,
                    &fields(1, &invalid_env[2..], &[], &v2_tail(0, 0, 0)),
                ),
            ];
            for bytes in cases {
                assert!(
                    read_frame(&mut bytes.as_slice()).await.is_err(),
                    "accepted {bytes:?}"
                );
            }
            // The same payload is accepted once the malformed field is fixed.
            let accepted = v2("member", 2 | 4, &terminal(24, 80, &cwd_tail));
            assert_eq!(
                read_frame(&mut accepted.as_slice()).await.unwrap(),
                Some(Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: Some(TerminalSize { rows: 24, cols: 80 }),
                    env: Vec::new(),
                    cwd: Some("/".to_owned()),
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                })
            );
        });
    }

    #[test]
    fn v2_frames_round_trip() {
        engine_test!({
            let (mut writer, mut reader) = tokio::io::duplex(1);
            let frames = vec![
                Frame::Features,
                Frame::FeatureQuery {
                    target: "member".to_owned(),
                },
                Frame::BridgeOpen {
                    peer: [17; 32],
                    probe: true,
                },
                Frame::BridgeOpen {
                    peer: [31; 32],
                    probe: false,
                },
                Frame::FeaturesReply {
                    protocol: 2,
                    features: 0b1111,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: Some("printf '%s' \"$HOME; é\"".to_owned()),
                    terminal: Some(TerminalSize {
                        rows: 40,
                        cols: 100,
                    }),
                    env: vec![
                        ("LANG".to_owned(), "C".to_owned()),
                        ("EMPTY".to_owned(), String::new()),
                    ],
                    cwd: Some("/tmp/one file".to_owned()),
                    connect_timeout_ms: 7_000,
                    connection_attempts: 3,
                    family: Family::Inet6,
                },
                Frame::ShellOpenV2 {
                    target: "member".to_owned(),
                    command: None,
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
                Frame::Keepalive,
                Frame::KeepaliveAck,
            ];
            let send = async {
                for frame in &frames {
                    write_frame(&mut writer, frame).await.unwrap();
                }
                writer.shutdown().await.unwrap();
            };
            let receive = async {
                for expected in &frames {
                    assert_eq!(
                        read_frame(&mut reader).await.unwrap().as_ref(),
                        Some(expected)
                    );
                }
                assert_eq!(read_frame(&mut reader).await.unwrap(), None);
            };
            tokio::join!(send, receive);
        });
    }

    #[test]
    fn short_vectored_writes_preserve_data_frame_and_following_status() {
        use std::pin::Pin;
        use std::task::{Context, Poll};

        struct ShortWriter {
            bytes: Vec<u8>,
            first: usize,
        }

        impl AsyncWrite for ShortWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                bytes: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                self.bytes.extend_from_slice(bytes);
                Poll::Ready(Ok(bytes.len()))
            }

            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                slices: &[IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                let mut left = self.first;
                for slice in slices {
                    let count = left.min(slice.len());
                    self.bytes.extend_from_slice(&slice[..count]);
                    left -= count;
                }
                Poll::Ready(Ok(self.first - left))
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        engine_test!({
            for first in [2, 5, 7, 8] {
                let mut writer = ShortWriter {
                    bytes: Vec::new(),
                    first,
                };
                let data = Frame::Stderr(vec![255, 0, 128]);
                write_frame(&mut writer, &data).await.unwrap();
                write_frame(&mut writer, &Frame::Exit(-7)).await.unwrap();
                let mut wire = writer.bytes.as_slice();
                assert_eq!(read_frame(&mut wire).await.unwrap(), Some(data));
                assert_eq!(read_frame(&mut wire).await.unwrap(), Some(Frame::Exit(-7)));
                assert!(wire.is_empty());
            }
        });
    }

    #[test]
    fn malformed_and_truncated_frames_are_rejected() {
        engine_test!({
            let mut cases = vec![
                vec![14, 0, 0, 0, 0],
                vec![0, 0, 0, 0, 0],
                vec![0, 0, 0, 1, 1],
                vec![2, 0, 0, 1, 1],
                vec![1, 0, 0, 0, 1],
                vec![3, 0, 0, 0, 1],
                vec![7, 0, 0, 0, 3],
                vec![8, 0, 0, 16, 1],
                vec![9, 0, 0, 0, 1],
                vec![10, 0, 0, 0, 1],
                vec![4, 0, 0, 64, 1],
                vec![5, 0, 0, 0, 2, 1],
                vec![0, 0, 0, 0, 1, 255],
                vec![2, 0, 0, 0, 1, 255],
                vec![8, 0, 0, 0, 1, 255],
                vec![11, 0, 0, 0, 4, 0, 24, 0, 80],
                vec![11, 0, 0, 0, 5, 0, 0, 0, 80, b'x'],
                vec![12, 0, 0, 0, 3],
                vec![12, 0, 0, 0, 4, 0, 24, 0, 0],
                vec![15, 0, 0, 0, 0],
                vec![15, 0, 0, 1, 0],
                vec![23, 0, 0, 0, 16],
                vec![24, 0, 0, 0, 6],
                vec![24, 0, 0, 0, 7, 2, 0, 0, 0, 0, 1, 0],
                vec![24, 0, 0, 0, 7, 0, 0, 0, 0, 0, 2, 0],
                vec![25, 0, 0, 0, 15],
                vec![26, 0, 0, 0, 17],
                vec![33, 0, 0, 0, 0],
                vec![33, 0, 0, 0, 3, 0, 1, b'x'],
                vec![33, 0, 0, 0, 4, 0, 1, b'x', 8],
                vec![33, 0, 0, 0, 6, 0, 1, b'x', 2, 0, 0, 0, 0],
                vec![33, 0, 0, 0, 6, 0, 1, b'x', 0, 0],
                vec![33, 0, 0, 0, 7, 0, 1, b'x', 0, 0, 0],
            ];
            for len in 1..5 {
                cases.push(vec![0; len]);
            }
            for bytes in cases {
                assert!(
                    read_frame(&mut bytes.as_slice()).await.is_err(),
                    "accepted {bytes:?}"
                );
            }
            let mut output = Vec::new();
            assert!(
                write_frame(&mut output, &Frame::Stdin(vec![0; MAX_DATA + 1]))
                    .await
                    .is_err()
            );
            assert!(output.is_empty(), "invalid frame wrote a partial header");
            assert!(
                write_frame(
                    &mut output,
                    &Frame::Resize(TerminalSize { rows: 0, cols: 80 })
                )
                .await
                .is_err()
            );
            assert!(output.is_empty());
            assert!(
                write_frame(&mut output, &Frame::Version(String::new()))
                    .await
                    .is_err()
            );
            assert!(
                write_frame(&mut output, &Frame::Version("x".repeat(257)))
                    .await
                    .is_err()
            );
            assert!(output.is_empty());
            for frame in [
                Frame::ShellOpen {
                    target: "member".to_owned(),
                    command: None,
                    pty: true,
                    size: None,
                    env: Vec::new(),
                    cwd: None,
                },
                Frame::ShellOpen {
                    target: "member".to_owned(),
                    command: None,
                    pty: false,
                    size: Some(TerminalSize { rows: 24, cols: 80 }),
                    env: Vec::new(),
                    cwd: None,
                },
                Frame::ShellOpen {
                    target: "member".to_owned(),
                    command: None,
                    pty: false,
                    size: None,
                    env: vec![("A=B".to_owned(), "x".to_owned())],
                    cwd: None,
                },
            ] {
                assert!(write_frame(&mut output, &frame).await.is_err());
                assert!(output.is_empty());
            }
            for frame in [
                Frame::MeasureBegin {
                    run_id: [0; 16],
                    level: 3,
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 0,
                    final_chunk: true,
                    bytes: vec![0; MAX_MEASUREMENT_CHUNK + 1],
                },
                Frame::MeasureSnapshotChunk {
                    phase: 2,
                    index: 0,
                    final_chunk: true,
                    bytes: vec![0],
                },
            ] {
                assert!(write_frame(&mut output, &frame).await.is_err());
                assert!(
                    output.is_empty(),
                    "invalid measurement wrote a partial header"
                );
            }
        });
    }
}

#[cfg(test)]
mod fuzz_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn fragmented_output_keeps_payload_boundaries_and_exit_status(
            payload in proptest::collection::vec(any::<u8>(), 0..=4096),
            status in any::<i32>(),
            capacity in 1usize..65,
            chunk in 1usize..129,
        ) {
            engine_test!({
                let frames = [Frame::Stdout(payload), Frame::Exit(status)];
                let mut encoded = Vec::new();
                for frame in &frames {
                    write_frame(&mut encoded, frame).await.unwrap();
                }
                let (mut send, mut receive) = tokio::io::duplex(capacity);
                let writer = async {
                    for part in encoded.chunks(chunk) {
                        send.write_all(part).await.unwrap();
                    }
                    send.shutdown().await.unwrap();
                };
                let reader = async {
                    for expected in frames {
                        assert_eq!(read_frame(&mut receive).await.unwrap(), Some(expected));
                    }
                    assert_eq!(read_frame(&mut receive).await.unwrap(), None);
                };
                tokio::join!(writer, reader);
            });
        }

        #[test]
        fn incomplete_payload_never_becomes_successful_output(
            payload in proptest::collection::vec(any::<u8>(), 0..4096),
            missing in 1u32..257,
            tag in 4u8..7,
        ) {
            engine_test!({
                let declared = payload.len() as u32 + missing;
                let mut encoded = Vec::with_capacity(5 + payload.len());
                encoded.push(tag);
                encoded.extend_from_slice(&declared.to_be_bytes());
                encoded.extend_from_slice(&payload);
                assert!(read_frame(&mut encoded.as_slice()).await.is_err());
            });
        }

        #[test]
        fn unknown_frame_tags_are_never_interpreted_as_commands(
            tag in prop_oneof![20u8..=21, 41u8..=255],
            payload in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            engine_test!({
                let mut encoded = Vec::with_capacity(5 + payload.len());
                encoded.push(tag);
                encoded.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                encoded.extend_from_slice(&payload);
                assert!(read_frame(&mut encoded.as_slice()).await.is_err());
            });
        }
    }
}
