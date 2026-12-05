//! Version 1 of the authenticated member protocol. Authentication and matching
//! correlation keys against the active session belong to the transport owner.
//!
//! Frames are a big-endian u32 body length, version, kind, and kind-specific
//! fields. Correlation fields are fixed-width binary. Control payloads are JSON;
//! stdout/stderr payloads are opaque bytes, not JSON or UTF-8.

use std::io::{self, Write};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const ALPN: &[u8] = b"swactor/machine/1";
pub type Id = [u8; 16];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Key {
    pub member: [u8; 32],
    pub request: Id,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub key: Key,
    pub remaining_ms: u32,
    pub operation: Operation,
}

// Keep the operation tag and its payload schema together. Decode only the
// selected schema (rather than parsing a second, potentially conflicting tag).
macro_rules! operations {
    ($( $tag:tt / $max:ident => $variant:ident $( { $( $field:ident : $ty:ty ),+ $(,)? } )? ),+ $(,)?) => {
        #[derive(Clone, Debug, Eq, PartialEq)]
        pub enum Operation {
            $( $variant $( { $( $field: $ty ),+ } )? ),+
        }

        impl Operation {
            fn tag(&self) -> u8 {
                match self {
                    $( Self::$variant $( { $( $field: _ ),+ } )? => $tag ),+
                }
            }

            fn encode(&self, frame: &mut Frame) -> io::Result<()> {
                match self {
                    $( Self::$variant $( { $( $field ),+ } )? =>
                        frame.json(&($( $( $field, )+ )?)) ),+
                }
            }

            fn decode(tag: u8, bytes: &[u8]) -> io::Result<Self> {
                match tag {
                    $( $tag => {
                        let ($( $( $field, )+ )?) = parse(bytes)?;
                        Ok(Self::$variant $( { $( $field ),+ } )?)
                    } ),+
                    _ => Err(invalid("unknown request operation")),
                }
            }
        }

        fn request_limit(tag: u8) -> io::Result<usize> {
            match tag {
                $( $tag => Ok($max), )+
                _ => Err(invalid("unknown request operation")),
            }
        }
    };
}

const EXEC_OPERATION: u8 = 7;

operations! {
    1 / CONTROL_MAX => Resources { at: Option<Revision>, section: Section },
    2 / CONTROL_MAX => Refresh,
    3 / CONTROL_MAX => Offer { expected: i64, ram: i64, workspace: i64, pool: Option<Pool>, cores: Vec<Core> },
    4 / CONTROL_MAX => Create { token: String, rootfs: String, cores: i64, ram: i64, workspace: i64 },
    5 / CONTROL_MAX => Instance { id: Id },
    6 / CONTROL_MAX => Terminate { id: Id },
    EXEC_OPERATION / EXEC_MAX => Exec { id: Id, argv: Vec<String> },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pool {
    pub uuid: Id,
    pub inode: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Core {
    pub package: Option<u32>,
    pub die: Option<u32>,
    pub core: u32,
    pub siblings: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Revision {
    pub store: Id,
    pub epoch: i64,
    pub state: i64,
    pub host: u64,
    pub snapshot_seq: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Section {
    Summary,
    Topology { offset: u32 },
    Offered { offset: u32 },
    Held { after: Option<Id> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Response {
    pub key: Key,
    pub result: Outcome,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Outcome {
    Resources(Resources),
    Refreshed,
    Offer { revision: i64 },
    Created { id: Id, phase: Phase, replay: bool },
    Instance(Instance),
    Terminated { id: Id, phase: Phase },
    Exec { id: Id, epoch: i64, sequence: i64 },
    Error(Failure),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub revision: Revision,
    pub offer_revision: i64,
    pub section: Section,
    pub page: Page,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Page {
    Summary(Summary),
    Topology {
        cores: Vec<PhysicalCore>,
        next: Option<u32>,
    },
    Offered {
        cores: Vec<Core>,
        next: Option<u32>,
    },
    Held {
        instance: Option<Instance>,
        next: Option<Id>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Summary {
    pub readiness: Readiness,
    pub recovery: Recovery,
    pub capacity: Option<Capacity>,
    pub offered_ram: i64,
    pub offered_workspace: i64,
    pub offered_pool: Option<Pool>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Recovery {
    AwaitingFence,
    Fenced,
    Failed(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Readiness {
    Probing,
    Ready,
    Unready(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub page_size: u32,
    pub ram: i64,
    pub workspace_limit: i64,
    pub workspace_ceiling: i64,
    pub pool: Pool,
    pub rootfs: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalCore {
    pub identity: Core,
    pub eligible: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instance {
    pub id: Id,
    pub rootfs: String,
    pub rootfs_generation: Id,
    pub phase: Phase,
    pub pid_limit: u32,
    pub cores: Vec<Core>,
    pub ram: i64,
    pub workspace: i64,
    pub pool: Pool,
    pub startup_error: Option<String>,
    pub cleanup_error: Option<String>,
    pub exec_busy: Option<bool>,
    pub worker_lost: Option<bool>,
    pub revision: Option<Revision>,
    pub snapshot_seq: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Phase {
    Pending,
    Running,
    ShuttingDown,
    Terminated,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub code: Code,
    pub detail: String,
    pub revision: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Code {
    Unsupported,
    Unauthorized,
    Invalid,
    Conflict,
    NotFound,
    Busy,
    Insufficient,
    Unready,
    Unavailable,
    Deadline,
    Unknown,
    TooLarge,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecKey {
    pub request: Key,
    pub id: Id,
    pub epoch: i64,
    pub sequence: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecFrame {
    pub key: ExecKey,
    pub event: ExecEvent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecEvent {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Terminal(ExecEnd),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ExecEnd {
    Exited(i32),
    Signaled { number: u8, core_dumped: bool },
    Failed(String),
    Cancelled,
    IncompleteOutput { limit_ms: u64 },
    InitLost(String),
}

const VERSION: u8 = 1;
// A kind is unique across all three frame families. Request operations have a
// separate tag after the kind; replies and terminal payloads use enum tags.
const REQUEST: u8 = 1;
const RESPONSE: u8 = 2;
const STDOUT: u8 = 3;
const STDERR: u8 = 4;
const TERMINAL: u8 = 5;
const PREFIX: usize = 4;
const HEADER: usize = PREFIX + 2;
const KEY_SIZE: usize = 32 + 16;
const REQUEST_HEADER: usize = HEADER + 1 + KEY_SIZE + 4;
const RESPONSE_HEADER: usize = HEADER + KEY_SIZE;
const EXEC_HEADER: usize = HEADER + KEY_SIZE + 16 + 8 + 8;
const CONTROL_MAX: usize = 64 * 1024;
pub(crate) const EXEC_MAX: usize = 16 * 1024;
const DATA_MAX: usize = 4096;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "machine frame exceeds its size limit",
    )
}

struct Frame {
    bytes: Vec<u8>,
    max: usize,
}

impl Frame {
    fn new(kind: u8, max: usize) -> Self {
        let mut bytes = Vec::with_capacity(128);
        bytes.extend_from_slice(&[0, 0, 0, 0, VERSION, kind]);
        Self { bytes, max }
    }

    fn key(&mut self, key: &Key) -> io::Result<()> {
        self.write_all(&key.member)?;
        self.write_all(&key.request)
    }

    fn json(&mut self, value: &impl Serialize) -> io::Result<()> {
        serde_json::to_writer(self, value).map_err(|err| {
            let kind = err.io_error_kind().unwrap_or(io::ErrorKind::InvalidData);
            io::Error::new(kind, err)
        })
    }

    async fn send(mut self, stream: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let len = (self.bytes.len() - PREFIX) as u32;
        self.bytes[..PREFIX].copy_from_slice(&len.to_be_bytes());
        stream.write_all(&self.bytes).await
    }
}

impl Write for Frame {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max - self.bytes.len() {
            return Err(too_large());
        }
        if bytes.len() > self.bytes.capacity() - self.bytes.len() {
            let capacity = (self.bytes.capacity() * 2).max(self.bytes.len() + bytes.len());
            self.bytes
                .reserve_exact(capacity.min(self.max) - self.bytes.len());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn fixed<const N: usize>(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn header(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<(usize, u8)> {
    let body = u32::from_be_bytes(fixed(stream).await?);
    if !(2..=(CONTROL_MAX - PREFIX) as u32).contains(&body) {
        return Err(invalid("invalid machine frame size"));
    }
    let [version, kind] = fixed(stream).await?;
    if version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported machine frame version",
        ));
    }
    Ok((body as usize + PREFIX, kind))
}

fn payload_size(total: usize, header_len: usize, max: usize) -> io::Result<usize> {
    if !(header_len..=max).contains(&total) {
        return Err(invalid("invalid machine frame size for its kind"));
    }
    Ok(total - header_len)
}

async fn key(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Key> {
    Ok(Key {
        member: fixed(stream).await?,
        request: fixed(stream).await?,
    })
}

async fn payload(stream: &mut (impl AsyncRead + Unpin), len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    // `from_slice` accepts trailing whitespace. The encoder never emits it;
    // reject it along with other trailing data inside a declared frame.
    if bytes.last().is_some_and(u8::is_ascii_whitespace) {
        return Err(invalid("trailing data in machine frame"));
    }
    serde_json::from_slice(bytes).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

pub async fn read_request(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Request> {
    let (total, kind) = header(stream).await?;
    if kind != REQUEST || total < REQUEST_HEADER {
        return Err(invalid("expected machine request"));
    }
    let [tag] = fixed(stream).await?;
    let len = payload_size(total, REQUEST_HEADER, request_limit(tag)?)?;
    let key = key(stream).await?;
    let remaining_ms = u32::from_be_bytes(fixed(stream).await?);
    let operation = Operation::decode(tag, &payload(stream, len).await?)?;
    Ok(Request {
        key,
        remaining_ms,
        operation,
    })
}

pub async fn write_request(
    stream: &mut (impl AsyncWrite + Unpin),
    request: &Request,
) -> io::Result<()> {
    let tag = request.operation.tag();
    let mut frame = Frame::new(REQUEST, request_limit(tag)?);
    frame.write_all(&[tag])?;
    frame.key(&request.key)?;
    frame.write_all(&request.remaining_ms.to_be_bytes())?;
    request.operation.encode(&mut frame)?;
    frame.send(stream).await
}

pub async fn read_response(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Response> {
    let (total, kind) = header(stream).await?;
    if kind != RESPONSE {
        return Err(invalid("expected machine response"));
    }
    let len = payload_size(total, RESPONSE_HEADER, CONTROL_MAX)?;
    let key = key(stream).await?;
    let result = parse(&payload(stream, len).await?)?;
    Ok(Response { key, result })
}

pub async fn write_response(
    stream: &mut (impl AsyncWrite + Unpin),
    response: &Response,
) -> io::Result<()> {
    let mut frame = Frame::new(RESPONSE, CONTROL_MAX);
    frame.key(&response.key)?;
    frame.json(&response.result)?;
    frame.send(stream).await
}

pub async fn read_exec(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<ExecFrame> {
    let (total, kind) = header(stream).await?;
    let max = match kind {
        STDOUT | STDERR => EXEC_HEADER + DATA_MAX,
        TERMINAL => EXEC_MAX,
        _ => return Err(invalid("expected machine exec frame")),
    };
    let len = payload_size(total, EXEC_HEADER, max)?;
    let key = ExecKey {
        request: key(stream).await?,
        id: fixed(stream).await?,
        epoch: i64::from_be_bytes(fixed(stream).await?),
        sequence: i64::from_be_bytes(fixed(stream).await?),
    };
    let bytes = payload(stream, len).await?;
    let event = match kind {
        STDOUT => ExecEvent::Stdout(bytes),
        STDERR => ExecEvent::Stderr(bytes),
        _ => ExecEvent::Terminal(parse(&bytes)?),
    };
    Ok(ExecFrame { key, event })
}

pub async fn write_exec(
    stream: &mut (impl AsyncWrite + Unpin),
    exec: &ExecFrame,
) -> io::Result<()> {
    match &exec.event {
        ExecEvent::Stdout(bytes) => write_exec_data(stream, &exec.key, false, bytes).await,
        ExecEvent::Stderr(bytes) => write_exec_data(stream, &exec.key, true, bytes).await,
        ExecEvent::Terminal(terminal) => write_exec_end(stream, &exec.key, terminal).await,
    }
}

impl ExecKey {
    fn fields(&self, epoch: &[u8; 8], sequence: &[u8; 8], mut write: impl Write) -> io::Result<()> {
        write.write_all(&self.request.member)?;
        write.write_all(&self.request.request)?;
        write.write_all(&self.id)?;
        write.write_all(epoch)?;
        write.write_all(sequence)
    }
}

pub(super) async fn write_exec_data(
    stream: &mut (impl AsyncWrite + Unpin),
    key: &ExecKey,
    stderr: bool,
    bytes: &[u8],
) -> io::Result<()> {
    if bytes.len() > DATA_MAX {
        return Err(too_large());
    }
    let len = (EXEC_HEADER + bytes.len() - PREFIX) as u32;
    let mut header = [0; EXEC_HEADER];
    let mut cursor = header.as_mut_slice();
    Write::write_all(&mut cursor, &len.to_be_bytes())?;
    Write::write_all(
        &mut cursor,
        &[VERSION, if stderr { STDERR } else { STDOUT }],
    )?;
    key.fields(
        &key.epoch.to_be_bytes(),
        &key.sequence.to_be_bytes(),
        cursor,
    )?;
    stream.write_all(&header).await?;
    stream.write_all(bytes).await
}

pub(super) async fn write_exec_end(
    stream: &mut (impl AsyncWrite + Unpin),
    key: &ExecKey,
    terminal: &ExecEnd,
) -> io::Result<()> {
    let mut frame = Frame::new(TERMINAL, EXEC_MAX);
    key.fields(
        &key.epoch.to_be_bytes(),
        &key.sequence.to_be_bytes(),
        &mut frame,
    )?;
    frame.json(terminal)?;
    frame.send(stream).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Waker};

    fn memory_io(future: impl Future<Output = ()>) {
        // Slice reads and Vec writes never require an executor or a wakeup.
        assert!(
            pin!(future)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    }

    const KEY: Key = Key {
        member: [0x9f; 32],
        request: [0x81; 16],
    };
    const EXEC_KEY: ExecKey = ExecKey {
        request: KEY,
        id: [0xfe; 16],
        epoch: 42,
        sequence: 77,
    };

    #[test]
    fn validates_version_kind_and_fixed_width_correlation() {
        memory_io(async {
            let request = Request {
                key: KEY,
                remaining_ms: 10,
                operation: Operation::Refresh,
            };
            let mut bytes = Vec::new();
            write_request(&mut bytes, &request).await.unwrap();
            assert_eq!(read_request(&mut bytes.as_slice()).await.unwrap(), request);
            assert_eq!(
                read_response(&mut bytes.as_slice())
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let mut bad = bytes.clone();
            bad[PREFIX] = VERSION + 1;
            assert_eq!(
                read_request(&mut bad.as_slice()).await.unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
            bad[PREFIX] = VERSION;
            bad[HEADER] = 255;
            assert_eq!(
                read_request(&mut bad.as_slice()).await.unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(
                read_request(&mut &bytes[..HEADER + 1 + KEY_SIZE - 1])
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::UnexpectedEof
            );

            let mut trailing = bytes;
            let len = (trailing.len() + 1 - PREFIX) as u32;
            trailing[..PREFIX].copy_from_slice(&len.to_be_bytes());
            trailing.push(b' ');
            assert_eq!(
                read_request(&mut trailing.as_slice())
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        });
    }

    #[test]
    fn enforces_framing_inclusive_limits_before_body_read_or_write() {
        memory_io(async {
            for (kind, max, tag) in [
                (REQUEST, EXEC_MAX, Some(EXEC_OPERATION)),
                (RESPONSE, CONTROL_MAX, None),
                (STDOUT, EXEC_HEADER + DATA_MAX, None),
            ] {
                let mut bytes = ((max + 1 - PREFIX) as u32).to_be_bytes().to_vec();
                bytes.extend([VERSION, kind]);
                bytes.extend(tag);
                let err = match kind {
                    REQUEST => read_request(&mut bytes.as_slice()).await.unwrap_err(),
                    RESPONSE => read_response(&mut bytes.as_slice()).await.unwrap_err(),
                    _ => read_exec(&mut bytes.as_slice()).await.unwrap_err(),
                };
                assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            }

            let mut request = Request {
                key: KEY,
                remaining_ms: 1,
                operation: Operation::Exec {
                    id: [0; 16],
                    argv: vec![String::new()],
                },
            };
            let mut bytes = Vec::new();
            write_request(&mut bytes, &request).await.unwrap();
            let available = EXEC_MAX - bytes.len();
            if let Operation::Exec { argv, .. } = &mut request.operation {
                argv[0] = "a".repeat(available);
            }
            bytes.clear();
            write_request(&mut bytes, &request).await.unwrap();
            assert_eq!(bytes.len(), EXEC_MAX);
            assert_eq!(read_request(&mut bytes.as_slice()).await.unwrap(), request);
            if let Operation::Exec { argv, .. } = &mut request.operation {
                argv[0].push('a');
            }
            bytes.clear();
            assert_eq!(
                write_request(&mut bytes, &request)
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            let response = Response {
                key: KEY,
                result: Outcome::Error(Failure {
                    code: Code::Invalid,
                    detail: "a".repeat(CONTROL_MAX),
                    revision: None,
                }),
            };
            assert_eq!(
                write_response(&mut bytes, &response)
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            let output = ExecFrame {
                key: EXEC_KEY,
                event: ExecEvent::Stdout(vec![0; DATA_MAX + 1]),
            };
            assert_eq!(
                write_exec(&mut bytes, &output).await.unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert!(bytes.is_empty());
        });
    }

    #[test]
    fn preserves_binary_frames_and_exec_correlation_without_consuming_following_frame() {
        memory_io(async {
            let binary: Vec<u8> = (0..DATA_MAX).map(|i| i as u8).collect();
            let frames = [
                ExecFrame {
                    key: EXEC_KEY,
                    event: ExecEvent::Stdout(binary.clone()),
                },
                ExecFrame {
                    key: EXEC_KEY,
                    event: ExecEvent::Stderr(binary),
                },
                ExecFrame {
                    key: EXEC_KEY,
                    event: ExecEvent::Terminal(ExecEnd::Exited(0)),
                },
            ];
            let mut bytes = Vec::new();
            for frame in &frames {
                write_exec(&mut bytes, frame).await.unwrap();
            }
            assert_eq!(
                &bytes[EXEC_HEADER..EXEC_HEADER + DATA_MAX],
                match &frames[0].event {
                    ExecEvent::Stdout(data) => data.as_slice(),
                    _ => unreachable!(),
                }
            );
            let mut input = bytes.as_slice();
            for frame in frames {
                assert_eq!(read_exec(&mut input).await.unwrap(), frame);
            }
            assert_eq!(
                read_exec(&mut input).await.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
        });
    }
}
