//! Forwarding wire contract (§6). One bidirectional QUIC stream is the control
//! stream; every forwarded connection gets its own bidirectional stream whose
//! first frame is [`StreamOpen`]. Bytes after that first frame are raw payload.
//!
//! Frames are `tag u8 | length u32 be | body`. The contract is deliberately
//! self-contained so it can live on a dedicated ALPN and never needs a shell
//! frame tag.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail, ensure};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Exact ALPN negotiated by the forwarding service.
pub const ALPN: &[u8] = b"swactor/forward/1";

/// Largest control/stream-head frame. Payload streams are not framed here.
pub const MAX_FRAME: usize = 64 * 1024;
/// A single payload read never exceeds the shell's transport chunk.
pub const MAX_DATA: usize = 16 * 1024;

const TAG_OPEN: u8 = 1;
const TAG_READY: u8 = 2;
const TAG_ACCEPT: u8 = 3;
const TAG_ERROR: u8 = 4;
const TAG_RESET: u8 = 5;
const TAG_STREAM_OPEN: u8 = 6;

/// Remote listeners hand out stream ids from the top of the space so the two
/// peers can allocate without a lease round trip.
pub const REMOTE_STREAM_BIT: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Local,
    Remote,
    Stdio,
}

impl Direction {
    fn tag(self) -> u8 {
        match self {
            Self::Local => 0,
            Self::Remote => 1,
            Self::Stdio => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Self::Local),
            1 => Ok(Self::Remote),
            2 => Ok(Self::Stdio),
            _ => bail!("invalid forwarding direction"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    Any,
    V4,
    V6,
}

impl Family {
    fn tag(self) -> u8 {
        match self {
            Self::Any => 0,
            Self::V4 => 4,
            Self::V6 => 6,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Self::Any),
            4 => Ok(Self::V4),
            6 => Ok(Self::V6),
            _ => bail!("invalid address family"),
        }
    }

    pub fn matches(self, address: &SocketAddr) -> bool {
        match self {
            Self::Any => true,
            Self::V4 => address.is_ipv4(),
            Self::V6 => address.is_ipv6(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listener {
    Tcp { host: Option<String>, port: u16 },
    Unix(PathBuf),
    None,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dial {
    Tcp { host: String, port: u16 },
    Unix(PathBuf),
    Socks5,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardOpen {
    pub id: u64,
    pub direction: Direction,
    pub listener: Listener,
    pub dial: Dial,
    pub family: Family,
}

impl ForwardOpen {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.id != 0, "forward id must be nonzero");
        match self.direction {
            Direction::Local => {
                ensure!(
                    matches!(self.listener, Listener::None),
                    "a local forward is listened on by the client"
                );
            }
            Direction::Remote => ensure!(
                !matches!(self.listener, Listener::None),
                "a remote forward needs a peer listener"
            ),
            Direction::Stdio => {
                ensure!(
                    matches!(self.listener, Listener::None),
                    "stdio forwarding has no listener"
                );
                ensure!(
                    !matches!(self.dial, Dial::Socks5),
                    "stdio forwarding needs one target"
                );
            }
        }
        self.listener.validate()?;
        self.dial.validate()?;
        Ok(())
    }
}

impl Listener {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Tcp { host, .. } => {
                if let Some(host) = host {
                    validate_host(host)?;
                    ensure!(!is_wildcard(host), "wildcard binds are not native");
                }
            }
            Self::Unix(path) => validate_path(path)?,
            Self::None => {}
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn tcp_port(&self) -> Option<u16> {
        match self {
            Self::Tcp { port, .. } => Some(*port),
            _ => None,
        }
    }
}

impl Dial {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Tcp { host, port: _ } => validate_host(host)?,
            Self::Unix(path) => validate_path(path)?,
            Self::Socks5 => {}
        }
        Ok(())
    }

    pub fn label(&self) -> String {
        match self {
            Self::Tcp { host, port } => format!("{host}:{port}"),
            Self::Unix(path) => path.display().to_string(),
            Self::Socks5 => "socks5".to_owned(),
        }
    }
}

fn validate_host(host: &str) -> Result<()> {
    ensure!(
        !host.is_empty() && host.len() <= 255 && !host.contains('\0'),
        "invalid forwarding host"
    );
    Ok(())
}

fn validate_path(path: &Path) -> Result<()> {
    ensure!(
        !path.as_os_str().is_empty() && path_bytes(path).len() <= 4096,
        "invalid forwarding socket path"
    );
    Ok(())
}

pub fn is_wildcard(host: &str) -> bool {
    matches!(host, "*" | "0.0.0.0" | "::" | "[::]")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    Invalid = 1,
    Capacity = 2,
    Dial = 3,
    Target = 4,
    Closed = 5,
    Denied = 6,
    Bind = 7,
}

impl ErrorCode {
    fn from_u8(value: u8) -> Result<Self> {
        Ok(match value {
            1 => Self::Invalid,
            2 => Self::Capacity,
            3 => Self::Dial,
            4 => Self::Target,
            5 => Self::Closed,
            6 => Self::Denied,
            7 => Self::Bind,
            _ => bail!("invalid forwarding error code"),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Control {
    Open(ForwardOpen),
    Ready {
        id: u64,
        bound: Option<SocketAddr>,
    },
    Accept {
        id: u64,
        stream_id: u64,
    },
    Error {
        id: u64,
        stream_id: Option<u64>,
        code: ErrorCode,
    },
    Reset {
        id: u64,
        stream_id: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamOpen {
    pub open_id: u64,
    pub stream_id: u64,
    /// Present only for a dynamic (`-D`) stream; the session dial is otherwise
    /// authoritative and the peer rejects a per-stream override.
    pub dial: Option<Dial>,
}

pub async fn write_control<W: AsyncWrite + Unpin>(writer: &mut W, frame: &Control) -> Result<()> {
    let mut body = Vec::with_capacity(64);
    let tag = match frame {
        Control::Open(open) => {
            open.validate()?;
            open.encode(&mut body)?;
            TAG_OPEN
        }
        Control::Ready { id, bound } => {
            ensure!(*id != 0, "forward id must be nonzero");
            body.extend_from_slice(&id.to_be_bytes());
            encode_bound(&mut body, *bound);
            TAG_READY
        }
        Control::Accept { id, stream_id } => {
            ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity");
            body.extend_from_slice(&id.to_be_bytes());
            body.extend_from_slice(&stream_id.to_be_bytes());
            TAG_ACCEPT
        }
        Control::Error {
            id,
            stream_id,
            code,
        } => {
            body.extend_from_slice(&id.to_be_bytes());
            body.extend_from_slice(&stream_id.unwrap_or(0).to_be_bytes());
            body.push(*code as u8);
            TAG_ERROR
        }
        Control::Reset { id, stream_id } => {
            ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity");
            body.extend_from_slice(&id.to_be_bytes());
            body.extend_from_slice(&stream_id.to_be_bytes());
            TAG_RESET
        }
    };
    write_frame(writer, tag, &body).await
}

pub async fn read_control<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Control>> {
    let Some((tag, body)) = read_frame(reader).await? else {
        return Ok(None);
    };
    let mut body = body.as_slice();
    let frame = match tag {
        TAG_OPEN => Control::Open(ForwardOpen::decode(&mut body)?),
        TAG_READY => {
            let id = take_u64(&mut body)?;
            let bound = decode_bound(&mut body)?;
            ensure!(id != 0, "forward id must be nonzero");
            Control::Ready { id, bound }
        }
        TAG_ACCEPT => {
            let id = take_u64(&mut body)?;
            let stream_id = take_u64(&mut body)?;
            ensure!(id != 0 && stream_id != 0, "invalid forwarding identity");
            Control::Accept { id, stream_id }
        }
        TAG_ERROR => {
            let id = take_u64(&mut body)?;
            let stream_id = match take_u64(&mut body)? {
                0 => None,
                value => Some(value),
            };
            let code = ErrorCode::from_u8(take_u8(&mut body)?)?;
            Control::Error {
                id,
                stream_id,
                code,
            }
        }
        TAG_RESET => {
            let id = take_u64(&mut body)?;
            let stream_id = take_u64(&mut body)?;
            ensure!(id != 0 && stream_id != 0, "invalid forwarding identity");
            Control::Reset { id, stream_id }
        }
        TAG_STREAM_OPEN => bail!("stream opening frame on the control stream"),
        _ => bail!("unknown forwarding control frame"),
    };
    ensure!(body.is_empty(), "trailing forwarding control payload");
    Ok(Some(frame))
}

pub async fn write_stream_open<W: AsyncWrite + Unpin>(
    writer: &mut W,
    head: &StreamOpen,
) -> Result<()> {
    ensure!(
        head.open_id != 0 && head.stream_id != 0,
        "invalid forwarding identity"
    );
    let mut body = Vec::with_capacity(32);
    body.extend_from_slice(&head.open_id.to_be_bytes());
    body.extend_from_slice(&head.stream_id.to_be_bytes());
    match &head.dial {
        None => body.push(0),
        Some(dial) => {
            dial.validate()?;
            body.push(1);
            encode_dial(&mut body, dial)?;
        }
    }
    write_frame(writer, TAG_STREAM_OPEN, &body).await
}

pub async fn read_stream_open<R: AsyncRead + Unpin>(reader: &mut R) -> Result<StreamOpen> {
    let (tag, body) = read_frame(reader)
        .await?
        .ok_or_else(|| anyhow::anyhow!("forwarding data stream closed before opening"))?;
    ensure!(
        tag == TAG_STREAM_OPEN,
        "expected a forwarding stream opening"
    );
    let mut body = body.as_slice();
    let open_id = take_u64(&mut body)?;
    let stream_id = take_u64(&mut body)?;
    let dial = match take_u8(&mut body)? {
        0 => None,
        1 => Some(decode_dial(&mut body)?),
        _ => bail!("invalid dynamic forwarding flag"),
    };
    ensure!(body.is_empty(), "trailing forwarding stream header");
    ensure!(
        open_id != 0 && stream_id != 0,
        "invalid forwarding identity"
    );
    Ok(StreamOpen {
        open_id,
        stream_id,
        dial,
    })
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, tag: u8, body: &[u8]) -> Result<()> {
    ensure!(body.len() <= MAX_FRAME, "forwarding frame too large");
    let len = u32::try_from(body.len())?;
    let mut header = [0u8; 5];
    header[0] = tag;
    header[1..].copy_from_slice(&len.to_be_bytes());
    writer.write_all(&header).await?;
    writer.write_all(body).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 5];
    let read = reader.read(&mut header).await?;
    if read == 0 {
        return Ok(None);
    }
    if read < header.len() {
        reader.read_exact(&mut header[read..]).await?;
    }
    let tag = header[0];
    let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
    ensure!(len <= MAX_FRAME, "forwarding frame too large");
    let mut body = vec![0; len];
    reader.read_exact(&mut body).await?;
    Ok(Some((tag, body)))
}

impl ForwardOpen {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        self.validate()?;
        out.extend_from_slice(&self.id.to_be_bytes());
        out.push(self.direction.tag());
        out.push(self.family.tag());
        encode_listener(out, &self.listener)?;
        encode_dial(out, &self.dial)?;
        Ok(())
    }

    pub(crate) fn decode(body: &mut &[u8]) -> Result<Self> {
        let id = take_u64(body)?;
        let direction = Direction::from_tag(take_u8(body)?)?;
        let family = Family::from_tag(take_u8(body)?)?;
        let listener = decode_listener(body)?;
        let dial = decode_dial(body)?;
        let open = Self {
            id,
            direction,
            listener,
            dial,
            family,
        };
        open.validate()?;
        Ok(open)
    }
}

fn encode_listener(out: &mut Vec<u8>, listener: &Listener) -> Result<()> {
    match listener {
        Listener::None => out.push(0),
        Listener::Tcp { host, port } => {
            out.push(1);
            match host {
                None => out.push(0),
                Some(host) => {
                    validate_host(host)?;
                    out.push(1);
                    put_bytes(out, host.as_bytes(), u16::MAX)?;
                }
            }
            out.extend_from_slice(&port.to_be_bytes());
        }
        Listener::Unix(path) => {
            out.push(2);
            put_path(out, path)?;
        }
    }
    Ok(())
}

fn decode_listener(body: &mut &[u8]) -> Result<Listener> {
    Ok(match take_u8(body)? {
        0 => Listener::None,
        1 => {
            let host = match take_u8(body)? {
                0 => None,
                1 => Some(take_string(body)?),
                _ => bail!("invalid listener host flag"),
            };
            Listener::Tcp {
                host,
                port: take_u16(body)?,
            }
        }
        2 => Listener::Unix(take_path(body)?),
        _ => bail!("invalid listener kind"),
    })
}

pub fn encode_dial(out: &mut Vec<u8>, dial: &Dial) -> Result<()> {
    match dial {
        Dial::Tcp { host, port } => {
            validate_host(host)?;
            out.push(1);
            put_bytes(out, host.as_bytes(), u16::MAX)?;
            out.extend_from_slice(&port.to_be_bytes());
        }
        Dial::Unix(path) => {
            out.push(2);
            put_path(out, path)?;
        }
        Dial::Socks5 => out.push(3),
    }
    Ok(())
}

pub fn decode_dial(body: &mut &[u8]) -> Result<Dial> {
    Ok(match take_u8(body)? {
        1 => Dial::Tcp {
            host: take_string(body)?,
            port: take_u16(body)?,
        },
        2 => Dial::Unix(take_path(body)?),
        3 => Dial::Socks5,
        _ => bail!("invalid forwarding dial kind"),
    })
}

pub(crate) fn encode_bound(out: &mut Vec<u8>, bound: Option<SocketAddr>) {
    match bound {
        None => out.push(0),
        Some(SocketAddr::V4(address)) => {
            out.push(4);
            out.extend_from_slice(&address.ip().octets());
            out.extend_from_slice(&address.port().to_be_bytes());
        }
        Some(SocketAddr::V6(address)) => {
            out.push(6);
            out.extend_from_slice(&address.ip().octets());
            out.extend_from_slice(&address.port().to_be_bytes());
        }
    }
}

pub(crate) fn decode_bound(body: &mut &[u8]) -> Result<Option<SocketAddr>> {
    Ok(match take_u8(body)? {
        0 => None,
        4 => {
            let ip = Ipv4Addr::from(take_array::<4>(body)?);
            Some(SocketAddr::new(ip.into(), take_u16(body)?))
        }
        6 => {
            let ip = Ipv6Addr::from(take_array::<16>(body)?);
            Some(SocketAddr::new(ip.into(), take_u16(body)?))
        }
        _ => bail!("invalid bound address family"),
    })
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8], max: u16) -> Result<()> {
    ensure!(bytes.len() <= max as usize, "forwarding field too long");
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn take_string(body: &mut &[u8]) -> Result<String> {
    let len = take_u16(body)? as usize;
    let bytes = take(body, len)?;
    Ok(std::str::from_utf8(bytes)?.to_owned())
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt as _;
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> Vec<u8> {
    path.to_string_lossy().into_owned().into_bytes()
}

fn put_path(out: &mut Vec<u8>, path: &Path) -> Result<()> {
    let bytes = path_bytes(path);
    ensure!(
        !bytes.is_empty() && bytes.len() <= 4096,
        "invalid socket path"
    );
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(&bytes);
    Ok(())
}

fn take_path(body: &mut &[u8]) -> Result<PathBuf> {
    let len = take_u16(body)? as usize;
    ensure!(len > 0, "empty socket path");
    let bytes = take(body, len)?;
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt as _;
        Ok(PathBuf::from(std::ffi::OsString::from_vec(bytes.to_vec())))
    }
    #[cfg(not(unix))]
    {
        Ok(PathBuf::from(std::str::from_utf8(bytes)?))
    }
}

pub(crate) fn take_u8(body: &mut &[u8]) -> Result<u8> {
    Ok(take(body, 1)?[0])
}

pub(crate) fn take_u16(body: &mut &[u8]) -> Result<u16> {
    Ok(u16::from_be_bytes(take_array::<2>(body)?))
}

pub(crate) fn take_u64(body: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(take_array::<8>(body)?))
}

fn take_array<const N: usize>(body: &mut &[u8]) -> Result<[u8; N]> {
    let bytes = take(body, N)?;
    Ok(bytes.try_into().unwrap())
}

fn take<'a>(body: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if body.len() < len {
        bail!("truncated forwarding frame");
    }
    let (head, tail) = body.split_at(len);
    *body = tail;
    Ok(head)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
                return value;
            }
        }
    }

    fn open_local() -> ForwardOpen {
        ForwardOpen {
            id: 7,
            direction: Direction::Local,
            listener: Listener::None,
            dial: Dial::Tcp {
                host: "db".to_owned(),
                port: 5432,
            },
            family: Family::Any,
        }
    }

    #[test]
    fn every_control_frame_round_trips() {
        let frames = [
            Control::Open(open_local()),
            Control::Open(ForwardOpen {
                id: 1,
                direction: Direction::Remote,
                listener: Listener::Tcp {
                    host: Some("127.0.0.1".to_owned()),
                    port: 0,
                },
                dial: Dial::Tcp {
                    host: "target.example".to_owned(),
                    port: 80,
                },
                family: Family::V4,
            }),
            Control::Open(ForwardOpen {
                id: 2,
                direction: Direction::Remote,
                listener: Listener::Unix(PathBuf::from("/tmp/bind.sock")),
                dial: Dial::Unix(PathBuf::from("/tmp/target.sock")),
                family: Family::V6,
            }),
            Control::Ready {
                id: 9,
                bound: Some("127.0.0.1:49152".parse().unwrap()),
            },
            Control::Ready {
                id: 9,
                bound: Some("[::1]:49152".parse().unwrap()),
            },
            Control::Ready { id: 9, bound: None },
            Control::Accept {
                id: 4,
                stream_id: REMOTE_STREAM_BIT | 3,
            },
            Control::Error {
                id: 4,
                stream_id: Some(8),
                code: ErrorCode::Dial,
            },
            Control::Error {
                id: 4,
                stream_id: None,
                code: ErrorCode::Capacity,
            },
            Control::Reset {
                id: 4,
                stream_id: 8,
            },
        ];
        for frame in frames {
            let mut encoded = Vec::new();
            block_on(write_control(&mut encoded, &frame)).unwrap();
            let decoded = block_on(read_control(&mut encoded.as_slice())).unwrap();
            assert_eq!(decoded, Some(frame));
        }
    }

    #[test]
    fn stream_opening_round_trips_and_rejects_the_control_tag() {
        let head = StreamOpen {
            open_id: 3,
            stream_id: 11,
            dial: Some(Dial::Unix(PathBuf::from("/tmp/dynamic.sock"))),
        };
        let mut encoded = Vec::new();
        block_on(write_stream_open(&mut encoded, &head)).unwrap();
        assert_eq!(
            block_on(read_stream_open(&mut encoded.as_slice())).unwrap(),
            head
        );

        let mut control = Vec::new();
        block_on(write_control(
            &mut control,
            &Control::Ready { id: 1, bound: None },
        ))
        .unwrap();
        assert!(block_on(read_stream_open(&mut control.as_slice())).is_err());
    }

    #[test]
    fn malformed_frames_are_rejected() {
        // Truncated header, oversized length, unknown tag, trailing bytes.
        for bytes in [
            vec![TAG_OPEN],
            vec![TAG_OPEN, 0, 0, 0, 1],
            vec![99, 0, 0, 0, 0],
            vec![
                TAG_ACCEPT, 0, 0, 0, 17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9,
            ],
        ] {
            assert!(
                block_on(read_control(&mut bytes.as_slice())).is_err(),
                "{bytes:?}"
            );
        }
        // Oversized length.
        let mut bytes = vec![TAG_READY];
        bytes.extend_from_slice(&((MAX_FRAME + 1) as u32).to_be_bytes());
        assert!(block_on(read_control(&mut bytes.as_slice())).is_err());
    }

    #[test]
    fn wildcards_and_empty_targets_are_not_native() {
        assert!(is_wildcard("*"));
        assert!(is_wildcard("0.0.0.0"));
        assert!(
            Listener::Tcp {
                host: Some("*".to_owned()),
                port: 80
            }
            .validate()
            .is_err()
        );
        assert!(
            Dial::Tcp {
                host: String::new(),
                port: 80
            }
            .validate()
            .is_err()
        );
        assert!(
            Dial::Tcp {
                host: "db.internal".to_owned(),
                port: 80
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn family_tags_are_stable() {
        for family in [Family::Any, Family::V4, Family::V6] {
            assert_eq!(Family::from_tag(family.tag()).unwrap(), family);
        }
        assert!(!Family::V4.matches(&"[::1]:1".parse().unwrap()));
        assert!(Family::V6.matches(&"[::1]:1".parse().unwrap()));
        assert!(Family::Any.matches(&"127.0.0.1:1".parse().unwrap()));
    }

    #[test]
    fn remote_stream_ids_never_collide_with_client_ids() {
        assert_ne!(1u64 | REMOTE_STREAM_BIT, 1u64);
        assert_ne!(REMOTE_STREAM_BIT | 3, u64::MAX);
    }
}
