//! The local control channel between a foreground shim and the user's node
//! daemon. It is intentionally separate from the shell wire: forwarding is
//! self-contained and needs no `protocol.rs` frame tag, and the daemon can
//! bridge it to the forwarding ALPN without touching the shell service.
//!
//! One Unix stream carries a hello, forward opens, readiness, accepted remote
//! streams, and multiplexed payload per stream.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;

use anyhow::{Result, bail, ensure};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use super::wire::{self, Dial, ErrorCode, ForwardOpen, MAX_DATA, MAX_FRAME};

const TAG_HELLO: u8 = 1;
const TAG_OPEN: u8 = 2;
const TAG_READY: u8 = 3;
const TAG_ACCEPT: u8 = 4;
const TAG_ERROR: u8 = 5;
const TAG_CONNECT: u8 = 6;
const TAG_DATA: u8 = 7;
const TAG_FIN: u8 = 8;
const TAG_RESET: u8 = 9;
const TAG_CLOSE: u8 = 10;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MuxFrame {
    Hello {
        target: String,
    },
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
    Connect {
        id: u64,
        stream_id: u64,
        dial: Option<Dial>,
    },
    Data {
        id: u64,
        stream_id: u64,
        bytes: Vec<u8>,
    },
    Fin {
        id: u64,
        stream_id: u64,
    },
    Reset {
        id: u64,
        stream_id: u64,
    },
    Close,
}

impl MuxFrame {
    fn tag(&self) -> u8 {
        match self {
            Self::Hello { .. } => TAG_HELLO,
            Self::Open(_) => TAG_OPEN,
            Self::Ready { .. } => TAG_READY,
            Self::Accept { .. } => TAG_ACCEPT,
            Self::Error { .. } => TAG_ERROR,
            Self::Connect { .. } => TAG_CONNECT,
            Self::Data { .. } => TAG_DATA,
            Self::Fin { .. } => TAG_FIN,
            Self::Reset { .. } => TAG_RESET,
            Self::Close => TAG_CLOSE,
        }
    }

    fn encode(&self, body: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Hello { target } => wire::put_bytes(body, target.as_bytes(), u16::MAX)?,
            Self::Open(open) => open.encode(body)?,
            Self::Ready { id, bound } => {
                ensure!(*id != 0, "invalid forward id");
                body.extend_from_slice(&id.to_be_bytes());
                wire::encode_bound(body, *bound);
            }
            Self::Accept { id, stream_id }
            | Self::Fin { id, stream_id }
            | Self::Reset { id, stream_id } => {
                ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity");
                body.extend_from_slice(&id.to_be_bytes());
                body.extend_from_slice(&stream_id.to_be_bytes());
            }
            Self::Error {
                id,
                stream_id,
                code,
            } => {
                body.extend_from_slice(&id.to_be_bytes());
                body.extend_from_slice(&stream_id.unwrap_or(0).to_be_bytes());
                body.push(*code as u8);
            }
            Self::Connect {
                id,
                stream_id,
                dial,
            } => {
                ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity");
                body.extend_from_slice(&id.to_be_bytes());
                body.extend_from_slice(&stream_id.to_be_bytes());
                match dial {
                    None => body.push(0),
                    Some(dial) => {
                        dial.validate()?;
                        body.push(1);
                        wire::encode_dial(body, dial)?;
                    }
                }
            }
            Self::Data {
                id,
                stream_id,
                bytes,
            } => {
                ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity");
                ensure!(
                    !bytes.is_empty() && bytes.len() <= MAX_DATA,
                    "invalid forwarding chunk"
                );
                body.extend_from_slice(&id.to_be_bytes());
                body.extend_from_slice(&stream_id.to_be_bytes());
                body.extend_from_slice(bytes);
            }
            Self::Close => {}
        }
        Ok(())
    }

    fn decode(tag: u8, body: &[u8]) -> Result<Self> {
        let mut body = body;
        let frame = match tag {
            TAG_HELLO => Self::Hello {
                target: wire::take_string(&mut body)?,
            },
            TAG_OPEN => Self::Open(ForwardOpen::decode(&mut body)?),
            TAG_READY => {
                let id = wire::take_u64(&mut body)?;
                Self::Ready {
                    id,
                    bound: wire::decode_bound(&mut body)?,
                }
            }
            TAG_ACCEPT | TAG_FIN | TAG_RESET => {
                let id = wire::take_u64(&mut body)?;
                let stream_id = wire::take_u64(&mut body)?;
                match tag {
                    TAG_ACCEPT => Self::Accept { id, stream_id },
                    TAG_FIN => Self::Fin { id, stream_id },
                    _ => Self::Reset { id, stream_id },
                }
            }
            TAG_ERROR => {
                let id = wire::take_u64(&mut body)?;
                let stream_id = match wire::take_u64(&mut body)? {
                    0 => None,
                    value => Some(value),
                };
                Self::Error {
                    id,
                    stream_id,
                    code: ErrorCode::try_from(wire::take_u8(&mut body)?)?,
                }
            }
            TAG_CONNECT => {
                let id = wire::take_u64(&mut body)?;
                let stream_id = wire::take_u64(&mut body)?;
                let dial = match wire::take_u8(&mut body)? {
                    0 => None,
                    1 => Some(wire::decode_dial(&mut body)?),
                    _ => bail!("invalid local dial flag"),
                };
                Self::Connect {
                    id,
                    stream_id,
                    dial,
                }
            }
            TAG_DATA => {
                let id = wire::take_u64(&mut body)?;
                let stream_id = wire::take_u64(&mut body)?;
                let bytes = body.to_vec();
                body = &[];
                Self::Data {
                    id,
                    stream_id,
                    bytes,
                }
            }
            TAG_CLOSE => Self::Close,
            _ => bail!("unknown local forwarding frame"),
        };
        ensure!(body.is_empty(), "trailing local forwarding payload");
        match &frame {
            Self::Open(open) => open.validate()?,
            Self::Hello { target } => ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid forwarding target"
            ),
            Self::Ready { id, .. } => ensure!(*id != 0, "invalid forward id"),
            Self::Accept { id, stream_id }
            | Self::Fin { id, stream_id }
            | Self::Reset { id, stream_id } => {
                ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity")
            }
            Self::Connect { id, stream_id, .. } => {
                ensure!(*id != 0 && *stream_id != 0, "invalid forwarding identity")
            }
            Self::Data {
                id,
                stream_id,
                bytes,
            } => {
                ensure!(
                    *id != 0 && *stream_id != 0 && !bytes.is_empty() && bytes.len() <= MAX_DATA,
                    "invalid forwarding chunk"
                )
            }
            Self::Error { .. } | Self::Close => {}
        }
        Ok(frame)
    }
}

pub(crate) async fn write<W: AsyncWrite + Unpin>(writer: &mut W, frame: &MuxFrame) -> Result<()> {
    let mut body = Vec::with_capacity(64);
    frame.encode(&mut body)?;
    ensure!(body.len() <= MAX_FRAME, "local forwarding frame too large");
    let mut header = [0u8; 5];
    header[0] = frame.tag();
    header[1..].copy_from_slice(&(body.len() as u32).to_be_bytes());
    writer.write_all(&header).await?;
    writer.write_all(&body).await?;
    writer.flush().await?;
    Ok(())
}

pub(crate) async fn read<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<MuxFrame>> {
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
    ensure!(len <= MAX_FRAME, "local forwarding frame too large");
    let mut body = vec![0; len];
    reader.read_exact(&mut body).await?;
    MuxFrame::decode(tag, &body).map(Some)
}

impl TryFrom<u8> for ErrorCode {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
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

#[derive(Debug)]
pub(crate) enum StreamEvent {
    Data(Vec<u8>),
    Fin,
    Reset,
}

pub(crate) type StreamSender = mpsc::UnboundedSender<StreamEvent>;
pub(crate) type StreamReceiver = mpsc::UnboundedReceiver<StreamEvent>;

/// Stream registry shared by a mux reader and the tasks that splice each
/// logical stream. Registering before `Connect` closes the accept race.
#[derive(Default)]
pub(crate) struct Streams {
    map: Mutex<HashMap<u64, StreamSender>>,
}

impl Streams {
    pub(crate) fn register(&self, stream_id: u64) -> StreamReceiver {
        let (tx, rx) = mpsc::unbounded_channel();
        let previous = self.map.lock().unwrap().insert(stream_id, tx);
        debug_assert!(previous.is_none());
        rx
    }

    /// Deliver one event. Returns whether a live stream owned the id, so a
    /// `Reset` for an accepted-but-never-connected remote stream can be
    /// forwarded to the peer as a control reset.
    pub(crate) fn dispatch(&self, stream_id: u64, event: StreamEvent) -> bool {
        let mut map = self.map.lock().unwrap();
        let closes = !matches!(event, StreamEvent::Data(_));
        let Some(tx) = map.get(&stream_id) else {
            return false;
        };
        let _ = tx.send(event);
        if closes {
            map.remove(&stream_id);
        }
        true
    }

    pub(crate) fn remove(&self, stream_id: u64) {
        self.map.lock().unwrap().remove(&stream_id);
    }

    pub(crate) fn reset_all(&self) {
        for (_, tx) in self.map.lock().unwrap().drain() {
            let _ = tx.send(StreamEvent::Reset);
        }
    }
}

/// The local rendezvous file. The daemon owns it; the shim connects to it.
#[cfg(all(not(test), unix))]
pub(crate) fn default_path() -> Result<std::path::PathBuf> {
    Ok(crate::local_control::socket_path()?.with_file_name("forward.sock"))
}

#[cfg(test)]
pub(crate) fn test_path(directory: &std::path::Path) -> std::path::PathBuf {
    directory.join("forward.sock")
}

#[cfg(unix)]
pub(crate) mod local {
    use std::fs;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{
        DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
    };
    use std::path::{Path, PathBuf};

    use anyhow::{Context, Result, ensure};
    use tokio::net::{UnixListener, UnixStream};

    /// Path-private local relay listener. Mirrors the shell control socket's
    /// ownership and permission checks without sharing its module internals.
    pub(crate) struct Listener {
        listener: UnixListener,
        path: PathBuf,
        device: u64,
        inode: u64,
        _lock: fs::File,
    }

    impl Listener {
        pub(crate) fn bind(path: &Path) -> Result<Self> {
            let directory = path
                .parent()
                .context("forwarding control socket has no parent directory")?;
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(directory)
                .with_context(|| {
                    format!(
                        "create forwarding control directory {}",
                        directory.display()
                    )
                })?;
            let metadata = fs::symlink_metadata(directory)?;
            ensure!(
                metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && metadata.uid() == user_id()
                    && metadata.mode() & 0o077 == 0,
                "forwarding control directory {} must be a private user directory",
                directory.display()
            );
            let lock_path = path.with_extension("lock");
            let lock = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .mode(0o600)
                .open(&lock_path)
                .with_context(|| format!("open forwarding control lock {}", lock_path.display()))?;
            // SAFETY: flock has no failure mode that would invalidate the fd.
            ensure!(
                unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
                "another Switchboard daemon owns the forwarding control socket"
            );
            if let Ok(metadata) = fs::symlink_metadata(path) {
                ensure!(
                    metadata.file_type().is_socket() && metadata.uid() == user_id(),
                    "refusing foreign forwarding control endpoint {}",
                    path.display()
                );
                let _ = fs::remove_file(path);
            }
            let listener = UnixListener::bind(path)
                .with_context(|| format!("bind forwarding control socket {}", path.display()))?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            let metadata = fs::symlink_metadata(path)?;
            Ok(Self {
                listener,
                path: path.to_owned(),
                device: metadata.dev(),
                inode: metadata.ino(),
                _lock: lock,
            })
        }

        pub(crate) async fn accept(&self) -> Result<UnixStream> {
            let (stream, _) = self.listener.accept().await?;
            check_peer(&stream)?;
            Ok(stream)
        }
    }

    impl Drop for Listener {
        fn drop(&mut self) {
            if let Ok(metadata) = fs::symlink_metadata(&self.path)
                && metadata.dev() == self.device
                && metadata.ino() == self.inode
            {
                let _ = fs::remove_file(&self.path);
            }
        }
    }

    pub(crate) async fn connect(path: &Path) -> Result<UnixStream> {
        let metadata = fs::symlink_metadata(path).with_context(|| {
            format!(
                "no Switchboard daemon forwarding socket at {}",
                path.display()
            )
        })?;
        ensure!(
            metadata.file_type().is_socket() && metadata.uid() == user_id(),
            "refusing foreign forwarding control endpoint {}",
            path.display()
        );
        ensure!(
            metadata.mode() & 0o077 == 0,
            "forwarding control socket {} is not private",
            path.display()
        );
        let stream = UnixStream::connect(path)
            .await
            .with_context(|| format!("connect to forwarding control socket {}", path.display()))?;
        check_peer(&stream)?;
        Ok(stream)
    }

    fn user_id() -> u32 {
        // SAFETY: geteuid has no arguments or failure mode.
        unsafe { libc::geteuid() }
    }

    fn check_peer(stream: &UnixStream) -> Result<()> {
        ensure!(
            stream.peer_cred()?.uid() == user_id(),
            "local forwarding peer is not the current user"
        );
        Ok(())
    }
}

#[cfg(not(unix))]
pub(crate) mod local {
    use std::path::Path;

    use anyhow::{Result, bail};

    pub(crate) struct Listener;

    impl Listener {
        pub(crate) fn bind(_path: &Path) -> Result<Self> {
            bail!("native forwarding requires a Unix local control channel")
        }

        pub(crate) async fn accept(&self) -> Result<tokio::io::DuplexStream> {
            bail!("native forwarding requires a Unix local control channel")
        }
    }

    pub(crate) async fn connect(_path: &Path) -> Result<tokio::io::DuplexStream> {
        bail!("native forwarding requires a Unix local control channel")
    }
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

    #[test]
    fn every_local_frame_round_trips() {
        let frames = [
            MuxFrame::Hello {
                target: "abcdef".to_owned(),
            },
            MuxFrame::Open(ForwardOpen {
                id: 1,
                direction: wire::Direction::Local,
                listener: wire::Listener::None,
                dial: Dial::Tcp {
                    host: "db".to_owned(),
                    port: 5432,
                },
                family: wire::Family::Any,
            }),
            MuxFrame::Ready {
                id: 1,
                bound: Some("[::1]:1".parse().unwrap()),
            },
            MuxFrame::Accept {
                id: 2,
                stream_id: wire::REMOTE_STREAM_BIT | 9,
            },
            MuxFrame::Error {
                id: 2,
                stream_id: Some(9),
                code: ErrorCode::Dial,
            },
            MuxFrame::Connect {
                id: 2,
                stream_id: 9,
                dial: Some(Dial::Unix("/tmp/x.sock".into())),
            },
            MuxFrame::Data {
                id: 2,
                stream_id: 9,
                bytes: b"payload".to_vec(),
            },
            MuxFrame::Fin {
                id: 2,
                stream_id: 9,
            },
            MuxFrame::Reset {
                id: 2,
                stream_id: 9,
            },
            MuxFrame::Close,
        ];
        for frame in frames {
            let mut wire = Vec::new();
            block_on(write(&mut wire, &frame)).unwrap();
            assert_eq!(
                block_on(read(&mut wire.as_slice())).unwrap(),
                Some(frame.clone())
            );
        }
    }

    #[test]
    fn truncated_and_oversized_frames_are_rejected() {
        assert!(block_on(read(&mut [TAG_HELLO].as_slice())).is_err());
        assert!(block_on(read(&mut [TAG_HELLO, 0, 0, 0, 3, b'a'].as_slice())).is_err());
        let mut bytes = vec![TAG_DATA];
        bytes.extend_from_slice(&((MAX_FRAME + 1) as u32).to_be_bytes());
        assert!(block_on(read(&mut bytes.as_slice())).is_err());
        // Empty data never encodes.
        let mut output = Vec::new();
        assert!(
            block_on(write(
                &mut output,
                &MuxFrame::Data {
                    id: 1,
                    stream_id: 1,
                    bytes: Vec::new()
                }
            ))
            .is_err()
        );
    }
}
