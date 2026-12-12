//! Self-contained bridge handshake wire.
//!
//! The bridge deliberately does not reuse the shell frame stream: the payload
//! after [`BridgeReply::Ready`] is opaque SSH protocol traffic. A dedicated
//! ALPN (`swactor/bridge/1`) carries exactly one [`BridgeHello`] and one
//! [`BridgeReply`] before raw bytes take over.
//!
//! Frames are length-prefixed (`u32` big-endian) and bounded. Versioning lives
//! inside the Hello so an old peer can answer `Unavailable` instead of
//! interpreting a newer payload. A peer that predates the ALPN cannot answer
//! at all; the client treats a failed ALPN open as unavailable (tier 3, unless
//! strict).

use std::fmt;
use std::path::PathBuf;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Current bridge protocol version.
pub const PROTOCOL_VERSION: u16 = 1;
/// Oldest version this build can serve.
pub const MIN_PROTOCOL_VERSION: u16 = 1;

/// Largest handshake frame. Handshake messages are paths and account names;
/// SSH bytes never use this envelope.
pub const MAX_FRAME: usize = 16 * 1024;

const MAX_TEXT: usize = 4096;
/// Largest advertised account list. `INFO_ALPN`/`Ready` and the generated
/// `AllowUsers` line share this bound; a larger peer list is unavailable.
pub const MAX_ACCOUNTS: usize = 256;

const KIND_HELLO: u8 = 1;
const KIND_READY: u8 = 2;
const KIND_DENIED: u8 = 3;
const KIND_UNAVAILABLE: u8 = 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeHello {
    pub version: u16,
    /// Raw 32-byte Ed25519 public half of the per-session SSH key.
    pub client_pubkey: [u8; 32],
    pub requested_user: Option<String>,
}

impl BridgeHello {
    pub fn new(client_pubkey: [u8; 32], requested_user: Option<String>) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            client_pubkey,
            requested_user,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut body = Vec::with_capacity(2 + 32 + 1 + 32);
        body.push(KIND_HELLO);
        write_u16(&mut body, self.version);
        body.extend_from_slice(&self.client_pubkey);
        write_option_text(&mut body, self.requested_user.as_deref())?;
        Ok(body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(body);
        reader.expect_kind(KIND_HELLO)?;
        let version = reader.u16()?;
        let client_pubkey = reader.array::<32>()?;
        let requested_user = reader.option_text()?;
        reader.finish()?;
        Ok(Self {
            version,
            client_pubkey,
            requested_user,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeReply {
    Ready {
        sshd_version: String,
        authorized_keys: PathBuf,
        accounts: Vec<String>,
    },
    Denied {
        reason: String,
    },
    Unavailable {
        reason: String,
    },
}

impl BridgeReply {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut body = Vec::new();
        match self {
            Self::Ready {
                sshd_version,
                authorized_keys,
                accounts,
            } => {
                body.push(KIND_READY);
                let path = authorized_keys
                    .to_str()
                    .ok_or(WireError::Protocol)?
                    .to_owned();
                write_text(&mut body, sshd_version)?;
                write_text(&mut body, &path)?;
                if accounts.len() > MAX_ACCOUNTS {
                    return Err(WireError::Protocol);
                }
                write_u16(&mut body, accounts.len() as u16);
                for account in accounts {
                    write_text(&mut body, account)?;
                }
            }
            Self::Denied { reason } => {
                body.push(KIND_DENIED);
                write_text(&mut body, reason)?;
            }
            Self::Unavailable { reason } => {
                body.push(KIND_UNAVAILABLE);
                write_text(&mut body, reason)?;
            }
        }
        Ok(body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(body);
        let kind = reader.u8()?;
        let reply = match kind {
            KIND_READY => {
                let sshd_version = reader.text()?;
                let authorized_keys = PathBuf::from(reader.text()?);
                let count = reader.u16()? as usize;
                if count > MAX_ACCOUNTS {
                    return Err(WireError::Protocol);
                }
                let mut accounts = Vec::with_capacity(count);
                for _ in 0..count {
                    accounts.push(reader.text()?);
                }
                Self::Ready {
                    sshd_version,
                    authorized_keys,
                    accounts,
                }
            }
            KIND_DENIED => Self::Denied {
                reason: reader.text()?,
            },
            KIND_UNAVAILABLE => Self::Unavailable {
                reason: reader.text()?,
            },
            _ => return Err(WireError::Protocol),
        };
        reader.finish()?;
        Ok(reply)
    }
}

/// Enablement/preflight probe on [`super::INFO_ALPN`]. It reuses the bridge
/// version rule and authority gate but never spawns a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InfoRequest {
    pub version: u16,
}

impl InfoRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(3);
        body.push(KIND_HELLO);
        write_u16(&mut body, self.version);
        body
    }

    pub fn decode(body: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(body);
        reader.expect_kind(KIND_HELLO)?;
        let version = reader.u16()?;
        reader.finish()?;
        Ok(Self { version })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InfoReply {
    Ready {
        version: u16,
        sshd_version: String,
        accounts: Vec<String>,
        /// OpenSSH public key line (`ssh-ed25519 <base64>`), never the private key.
        host_key: String,
    },
    Denied {
        reason: String,
    },
    Unavailable {
        reason: String,
    },
}

impl InfoReply {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut body = Vec::new();
        match self {
            Self::Ready {
                version,
                sshd_version,
                accounts,
                host_key,
            } => {
                body.push(KIND_READY);
                write_u16(&mut body, *version);
                write_text(&mut body, sshd_version)?;
                if accounts.len() > MAX_ACCOUNTS {
                    return Err(WireError::Protocol);
                }
                write_u16(&mut body, accounts.len() as u16);
                for account in accounts {
                    write_text(&mut body, account)?;
                }
                write_text(&mut body, host_key)?;
            }
            Self::Denied { reason } => {
                body.push(KIND_DENIED);
                write_text(&mut body, reason)?;
            }
            Self::Unavailable { reason } => {
                body.push(KIND_UNAVAILABLE);
                write_text(&mut body, reason)?;
            }
        }
        Ok(body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader::new(body);
        let kind = reader.u8()?;
        let reply = match kind {
            KIND_READY => {
                let version = reader.u16()?;
                let sshd_version = reader.text()?;
                let count = reader.u16()? as usize;
                if count > MAX_ACCOUNTS {
                    return Err(WireError::Protocol);
                }
                let mut accounts = Vec::with_capacity(count);
                for _ in 0..count {
                    accounts.push(reader.text()?);
                }
                let host_key = reader.text()?;
                Self::Ready {
                    version,
                    sshd_version,
                    accounts,
                    host_key,
                }
            }
            KIND_DENIED => Self::Denied {
                reason: reader.text()?,
            },
            KIND_UNAVAILABLE => Self::Unavailable {
                reason: reader.text()?,
            },
            _ => return Err(WireError::Protocol),
        };
        reader.finish()?;
        Ok(reply)
    }
}

#[derive(Debug)]
pub enum WireError {
    /// Peer closed cleanly before or between handshake frames.
    Closed,
    Io(std::io::Error),
    /// Malformed, truncated, over-long, or trailing bytes.
    Protocol,
    /// Protocol version outside [`MIN_PROTOCOL_VERSION`]..=[`PROTOCOL_VERSION`].
    UnsupportedVersion(u16),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("bridge peer closed"),
            Self::Io(error) => write!(f, "bridge transport error: {error}"),
            Self::Protocol => f.write_str("malformed bridge handshake"),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported bridge version {version}")
            }
        }
    }
}

impl std::error::Error for WireError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for WireError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// Whether a peer version is inside this build's supported range.
pub fn version_supported(version: u16) -> bool {
    (MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&version)
}

/// Read a bridge Hello. A clean EOF before any bytes is [`WireError::Closed`];
/// a partial frame is a protocol error.
pub async fn read_hello(reader: &mut (impl AsyncRead + Unpin)) -> Result<BridgeHello, WireError> {
    let body = read_frame(reader).await?;
    BridgeHello::decode(&body)
}

pub async fn write_hello(
    writer: &mut (impl AsyncWrite + Unpin),
    hello: &BridgeHello,
) -> Result<(), WireError> {
    write_frame(writer, &hello.encode()?).await
}

pub async fn read_reply(reader: &mut (impl AsyncRead + Unpin)) -> Result<BridgeReply, WireError> {
    let body = read_frame(reader).await?;
    BridgeReply::decode(&body)
}

pub async fn write_reply(
    writer: &mut (impl AsyncWrite + Unpin),
    reply: &BridgeReply,
) -> Result<(), WireError> {
    write_frame(writer, &reply.encode()?).await
}

pub async fn read_info_request(
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<InfoRequest, WireError> {
    let body = read_frame(reader).await?;
    InfoRequest::decode(&body)
}

pub async fn write_info_request(
    writer: &mut (impl AsyncWrite + Unpin),
    request: &InfoRequest,
) -> Result<(), WireError> {
    write_frame(writer, &request.encode()).await
}

pub async fn read_info_reply(
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<InfoReply, WireError> {
    let body = read_frame(reader).await?;
    InfoReply::decode(&body)
}

pub async fn write_info_reply(
    writer: &mut (impl AsyncWrite + Unpin),
    reply: &InfoReply,
) -> Result<(), WireError> {
    write_frame(writer, &reply.encode()?).await
}

pub(crate) async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<Vec<u8>, WireError> {
    let mut header = [0u8; 4];
    let read = reader.read(&mut header).await?;
    if read == 0 {
        return Err(WireError::Closed);
    }
    if read < header.len() {
        reader
            .read_exact(&mut header[read..])
            .await
            .map_err(truncated)?;
    }
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(WireError::Protocol);
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await.map_err(truncated)?;
    Ok(body)
}

fn truncated(error: std::io::Error) -> WireError {
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        WireError::Protocol
    } else {
        WireError::Io(error)
    }
}

pub(crate) async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    body: &[u8],
) -> Result<(), WireError> {
    if body.is_empty() || body.len() > MAX_FRAME {
        return Err(WireError::Protocol);
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(body);
    writer.write_all(&frame).await?;
    writer.flush().await?;
    Ok(())
}

fn write_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn write_text(out: &mut Vec<u8>, text: &str) -> Result<(), WireError> {
    if text.len() > MAX_TEXT {
        return Err(WireError::Protocol);
    }
    write_u16(out, text.len() as u16);
    out.extend_from_slice(text.as_bytes());
    Ok(())
}

fn write_option_text(out: &mut Vec<u8>, text: Option<&str>) -> Result<(), WireError> {
    match text {
        None => out.push(0),
        Some(text) => {
            out.push(1);
            write_text(out, text)?;
        }
    }
    Ok(())
}

struct Reader<'a> {
    body: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(body: &'a [u8]) -> Self {
        Self { body }
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        let (value, rest) = self.body.split_first().ok_or(WireError::Protocol)?;
        self.body = rest;
        Ok(*value)
    }

    fn u16(&mut self) -> Result<u16, WireError> {
        let bytes = self.array::<2>()?;
        Ok(u16::from_be_bytes(bytes))
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let (bytes, rest) = self
            .body
            .split_first_chunk::<N>()
            .ok_or(WireError::Protocol)?;
        self.body = rest;
        Ok(*bytes)
    }

    fn expect_kind(&mut self, expected: u8) -> Result<(), WireError> {
        if self.u8()? == expected {
            Ok(())
        } else {
            Err(WireError::Protocol)
        }
    }

    fn text(&mut self) -> Result<String, WireError> {
        let len = self.u16()? as usize;
        if len > MAX_TEXT || len > self.body.len() {
            return Err(WireError::Protocol);
        }
        let (bytes, rest) = self.body.split_at(len);
        self.body = rest;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| WireError::Protocol)
    }

    fn option_text(&mut self) -> Result<Option<String>, WireError> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.text().map(Some),
            _ => Err(WireError::Protocol),
        }
    }

    fn finish(self) -> Result<(), WireError> {
        if self.body.is_empty() {
            Ok(())
        } else {
            Err(WireError::Protocol)
        }
    }
}
