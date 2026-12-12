//! Byte streams and target dialing shared by both forwarding ends.

use anyhow::{Context as _, Result, bail, ensure};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{
    TcpStream, UnixStream, tcp::OwnedReadHalf as TcpRead, tcp::OwnedWriteHalf as TcpWrite,
};

use super::bind::Accepted;
use super::wire::{Dial, Family, is_wildcard};

pub(crate) enum NetStream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

pub(crate) struct NetRead {
    inner: ReadInner,
}

enum ReadInner {
    Tcp(TcpRead),
    #[cfg(unix)]
    Unix(tokio::net::unix::OwnedReadHalf),
}

pub(crate) struct NetWrite {
    inner: WriteInner,
}

enum WriteInner {
    Tcp(TcpWrite),
    #[cfg(unix)]
    Unix(tokio::net::unix::OwnedWriteHalf),
}

impl NetStream {
    pub(crate) fn from_accepted(accepted: Accepted) -> Self {
        match accepted {
            Accepted::Tcp(stream) => Self::Tcp(stream),
            #[cfg(unix)]
            Accepted::Unix(stream) => Self::Unix(stream),
        }
    }

    pub(crate) fn split(self) -> (NetRead, NetWrite) {
        match self {
            Self::Tcp(stream) => {
                let _ = stream.set_nodelay(true);
                let (read, write) = stream.into_split();
                (
                    NetRead {
                        inner: ReadInner::Tcp(read),
                    },
                    NetWrite {
                        inner: WriteInner::Tcp(write),
                    },
                )
            }
            #[cfg(unix)]
            Self::Unix(stream) => {
                let (read, write) = stream.into_split();
                (
                    NetRead {
                        inner: ReadInner::Unix(read),
                    },
                    NetWrite {
                        inner: WriteInner::Unix(write),
                    },
                )
            }
        }
    }
}

impl AsyncRead for NetRead {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            ReadInner::Tcp(read) => Pin::new(read).poll_read(context, buffer),
            #[cfg(unix)]
            ReadInner::Unix(read) => Pin::new(read).poll_read(context, buffer),
        }
    }
}

impl AsyncWrite for NetWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().inner {
            WriteInner::Tcp(write) => Pin::new(write).poll_write(context, bytes),
            #[cfg(unix)]
            WriteInner::Unix(write) => Pin::new(write).poll_write(context, bytes),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            WriteInner::Tcp(write) => Pin::new(write).poll_flush(context),
            #[cfg(unix)]
            WriteInner::Unix(write) => Pin::new(write).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            WriteInner::Tcp(write) => Pin::new(write).poll_shutdown(context),
            #[cfg(unix)]
            WriteInner::Unix(write) => Pin::new(write).poll_shutdown(context),
        }
    }
}

/// Dial exactly what a forward names: TCP through the address family, or a
/// Unix socket. A wildcard target is not a connectable target.
pub(crate) async fn dial(target: &Dial, family: Family) -> Result<NetStream> {
    dial_inner(target, family).await
}

async fn dial_inner(target: &Dial, family: Family) -> Result<NetStream> {
    {
        match target {
            Dial::Tcp { host, port } => {
                ensure!(
                    !host.is_empty() && !host.contains('\0'),
                    "invalid dial host"
                );
                ensure!(!is_wildcard(host), "wildcard targets are not connectable");
                let mut addresses: Vec<_> = tokio::net::lookup_host((host.as_str(), *port))
                    .await
                    .with_context(|| format!("resolve forwarding target {host:?}"))?
                    .filter(|address| family.matches(address))
                    .collect();
                if family == Family::Any {
                    addresses.sort_by_key(|address| !address.is_ipv4());
                }
                ensure!(
                    !addresses.is_empty(),
                    "forwarding target has no address in the requested family"
                );
                let mut last = None;
                for address in addresses {
                    match TcpStream::connect(address).await {
                        Ok(stream) => {
                            let _ = stream.set_nodelay(true);
                            return Ok(NetStream::Tcp(stream));
                        }
                        Err(error) => last = Some(error),
                    }
                }
                Err(last.expect("nonempty target addresses")).context("dial forwarding target")
            }
            Dial::Unix(path) => dial_unix(path).await,
            Dial::Socks5 => bail!("a dynamic stream needs its per-connection target"),
        }
    }
}

#[cfg(unix)]
async fn dial_unix(path: &std::path::Path) -> Result<NetStream> {
    Ok(NetStream::Unix(
        UnixStream::connect(path)
            .await
            .with_context(|| format!("dial forwarding socket {}", path.display()))?,
    ))
}

#[cfg(not(unix))]
async fn dial_unix(_path: &std::path::Path) -> Result<NetStream> {
    bail!("a Unix forwarding target needs a Unix host")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_dial_and_split_round_trip_bytes() {
        engine_test!({
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let accept = async { listener.accept().await.unwrap().0 };
            let target = Dial::Tcp {
                host: address.ip().to_string(),
                port: address.port(),
            };
            let connect = dial(&target, Family::V4);
            let (stream, peer) = tokio::join!(connect, accept);
            let (mut read, mut write) = stream.unwrap().split();
            let (mut peer_read, mut peer_write) = peer.into_split();
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            write.write_all(b"ping").await.unwrap();
            let mut bytes = [0; 4];
            peer_read.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"ping");
            peer_write.write_all(b"pong").await.unwrap();
            read.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"pong");
        });
    }

    #[test]
    fn family_selection_rejects_mismatch() {
        engine_test!({
            let result = dial(
                &Dial::Tcp {
                    host: "127.0.0.1".to_owned(),
                    port: 1,
                },
                Family::V6,
            )
            .await;
            assert!(result.is_err());
        });
    }
}
