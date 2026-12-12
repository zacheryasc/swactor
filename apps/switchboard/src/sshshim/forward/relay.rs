//! Daemon-side bridge between a foreground shim's local mux and the peer
//! forwarding ALPN. The shim never holds the node identity; the daemon owns
//! every iroh connection.
//!
//! Everything runs in the relay's foreground future. No task is spawned, so
//! dropping the local socket drops every bridge, stream, and listener at once.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use iroh::PublicKey;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::Mutex;

use super::mux::{self, MuxFrame, StreamEvent, Streams};
use super::service::Service;
use super::wire::{self, Control, MAX_DATA};

type BoxTask = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Relay {
    write: Mutex<OwnedWriteHalf>,
    control: Mutex<SendStream>,
    streams: Arc<Streams>,
}

impl Relay {
    async fn send(&self, frame: MuxFrame) -> bool {
        let mut write = self.write.lock().await;
        mux::write(&mut *write, &frame).await.is_ok()
    }

    async fn control(&self, frame: Control) -> Result<()> {
        let mut send = self.control.lock().await;
        wire::write_control(&mut *send, &frame)
            .await
            .context("forwarding control to peer")
    }

    async fn control_bytes(&self, bytes: &[u8]) -> Result<()> {
        let mut send = self.control.lock().await;
        send.write_all(bytes).await?;
        Ok(())
    }

    async fn finish_control(&self) {
        let mut send = self.control.lock().await;
        let _ = send.finish();
    }

    async fn reset_control(&self) {
        let mut send = self.control.lock().await;
        let _ = send.reset(1u32.into());
    }
}

pub(super) async fn serve(service: Arc<Service>, stream: tokio::net::UnixStream) -> Result<()> {
    let (mut read, write) = stream.into_split();
    session(service, &mut read, write).await
}

async fn session(
    service: Arc<Service>,
    read: &mut OwnedReadHalf,
    write: OwnedWriteHalf,
) -> Result<()> {
    let hello = mux::read(read)
        .await?
        .context("forwarding relay client vanished")?;
    let MuxFrame::Hello { target } = hello else {
        bail!("forwarding relay expected a hello");
    };
    let peer: PublicKey = target.parse().context("invalid forwarding target key")?;
    let connection = service.connect(peer).await?;
    let (control_send, mut control_recv) = connection.open_bi().await?;
    let relay = Arc::new(Relay {
        write: Mutex::new(write),
        control: Mutex::new(control_send),
        streams: Arc::new(Streams::default()),
    });
    let first = mux::read(read).await?;
    match first {
        Some(MuxFrame::Open(open)) if open.direction == wire::Direction::Stdio => {
            serve_stdio(&relay, read, &mut control_recv, open).await
        }
        Some(first) => serve_tunnel(&relay, read, &connection, &mut control_recv, first).await,
        None => Ok(()),
    }
}

async fn serve_tunnel(
    relay: &Arc<Relay>,
    read: &mut OwnedReadHalf,
    connection: &Connection,
    control_recv: &mut RecvStream,
    first: MuxFrame,
) -> Result<()> {
    let mut bridges: FuturesUnordered<BoxTask> = FuturesUnordered::new();
    let mut current = Some(first);
    loop {
        enum Event {
            Local(Option<MuxFrame>),
            Peer(Option<Control>),
        }
        let event = match current.take() {
            Some(frame) => Event::Local(Some(frame)),
            None => tokio::select! {
                frame = mux::read(read) => Event::Local(frame?),
                frame = wire::read_control(control_recv) => Event::Peer(frame?),
                _ = bridges.next(), if !bridges.is_empty() => continue,
            },
        };
        match event {
            Event::Peer(Some(Control::Ready { id, bound })) => {
                if !relay.send(MuxFrame::Ready { id, bound }).await {
                    break;
                }
            }
            Event::Peer(Some(Control::Accept { id, stream_id })) => {
                if !relay.send(MuxFrame::Accept { id, stream_id }).await {
                    break;
                }
            }
            Event::Peer(Some(Control::Error {
                id,
                stream_id,
                code,
            })) => {
                if !relay
                    .send(MuxFrame::Error {
                        id,
                        stream_id,
                        code,
                    })
                    .await
                {
                    break;
                }
            }
            Event::Peer(Some(Control::Reset { id, stream_id })) => {
                if !relay.send(MuxFrame::Reset { id, stream_id }).await {
                    break;
                }
            }
            Event::Peer(Some(Control::Open(_))) => break,
            Event::Peer(None) => {
                let _ = relay.send(MuxFrame::Close).await;
                break;
            }
            Event::Local(None) => break,
            Event::Local(Some(frame)) => match frame {
                MuxFrame::Open(open) => {
                    if open.direction == wire::Direction::Stdio {
                        bail!("stdio forwarding must own its relay session");
                    }
                    relay.control(Control::Open(open)).await?;
                }
                MuxFrame::Connect {
                    id,
                    stream_id,
                    dial,
                } => {
                    let receiver = relay.streams.register(stream_id);
                    let connection = connection.clone();
                    let relay = relay.clone();
                    bridges.push(Box::pin(async move {
                        if let Err(error) =
                            bridge(connection, relay, id, stream_id, dial, receiver).await
                        {
                            eprintln!("Forwarding relay stream {stream_id}: {error:#}");
                        }
                    }));
                }
                MuxFrame::Data {
                    id: _,
                    stream_id,
                    bytes,
                } => {
                    relay.streams.dispatch(stream_id, StreamEvent::Data(bytes));
                }
                MuxFrame::Fin { stream_id, .. } => {
                    relay.streams.dispatch(stream_id, StreamEvent::Fin);
                }
                MuxFrame::Reset { id, stream_id } => {
                    if !relay.streams.dispatch(stream_id, StreamEvent::Reset) {
                        relay.control(Control::Reset { id, stream_id }).await?;
                    }
                }
                MuxFrame::Close => break,
                MuxFrame::Hello { .. } => bail!("forwarding relay hello repeated"),
                MuxFrame::Ready { .. } | MuxFrame::Accept { .. } | MuxFrame::Error { .. } => {
                    bail!("forwarding relay received a client-only response frame")
                }
            },
        }
    }
    drop(bridges);
    connection.close(0u32.into(), b"forwarding session ended");
    Ok(())
}

async fn bridge(
    connection: Connection,
    relay: Arc<Relay>,
    id: u64,
    stream_id: u64,
    dial: Option<wire::Dial>,
    mut events: tokio::sync::mpsc::UnboundedReceiver<StreamEvent>,
) -> Result<()> {
    let (mut send, mut recv) = connection.open_bi().await?;
    let head = wire::StreamOpen {
        open_id: id,
        stream_id,
        dial,
    };
    if let Err(error) = wire::write_stream_open(&mut send, &head).await {
        let _ = relay.send(MuxFrame::Reset { id, stream_id }).await;
        return Err(error);
    }
    let mut local_done = false;
    let mut peer_done = false;
    let mut buffer = vec![0; MAX_DATA];
    loop {
        if local_done && peer_done {
            return Ok(());
        }
        tokio::select! {
            event = events.recv(), if !local_done => {
                match event {
                    Some(StreamEvent::Data(bytes)) => {
                        if send.write_all(&bytes).await.is_err() {
                            let _ = relay.send(MuxFrame::Reset { id, stream_id }).await;
                            return Ok(());
                        }
                    }
                    Some(StreamEvent::Fin) => {
                        let _ = send.finish();
                        local_done = true;
                    }
                    Some(StreamEvent::Reset) | None => {
                        let _ = send.reset(1u32.into());
                        return Ok(());
                    }
                }
            }
            read = recv.read(&mut buffer), if !peer_done => {
                match read {
                    Ok(None) | Ok(Some(0)) => {
                        let _ = relay.send(MuxFrame::Fin { id, stream_id }).await;
                        peer_done = true;
                    }
                    Ok(Some(count)) => {
                        if !relay.send(MuxFrame::Data {
                            id,
                            stream_id,
                            bytes: buffer[..count].to_vec(),
                        }).await {
                            let _ = send.reset(1u32.into());
                            return Ok(());
                        }
                    }
                    Err(_) => {
                        let _ = relay.send(MuxFrame::Reset { id, stream_id }).await;
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn serve_stdio(
    relay: &Relay,
    read: &mut OwnedReadHalf,
    recv: &mut RecvStream,
    open: wire::ForwardOpen,
) -> Result<()> {
    relay.control(Control::Open(open.clone())).await?;
    let ready = wire::read_control(recv)
        .await?
        .context("stdio forwarding peer closed before ready")?;
    match ready {
        Control::Ready { id, .. } if id == open.id => {
            if !relay.send(MuxFrame::Ready { id, bound: None }).await {
                return Ok(());
            }
        }
        Control::Error { id, code, .. } => {
            let _ = relay
                .send(MuxFrame::Error {
                    id,
                    stream_id: None,
                    code,
                })
                .await;
            return Ok(());
        }
        _ => bail!("unexpected stdio forwarding readiness"),
    }
    let mut buffer = vec![0; MAX_DATA];
    let mut local_done = false;
    let mut peer_done = false;
    loop {
        if local_done && peer_done {
            return Ok(());
        }
        tokio::select! {
            frame = mux::read(read), if !local_done => {
                match frame? {
                    Some(MuxFrame::Data { bytes, .. }) => {
                        relay.control_bytes(&bytes).await?;
                    }
                    Some(MuxFrame::Fin { .. }) => {
                        relay.finish_control().await;
                        local_done = true;
                    }
                    Some(MuxFrame::Reset { .. }) => {
                        relay.reset_control().await;
                        return Ok(());
                    }
                    Some(MuxFrame::Close) | None => {
                        relay.finish_control().await;
                        local_done = true;
                    }
                    Some(other) => bail!("unexpected stdio forwarding frame: {other:?}"),
                }
            }
            read = recv.read(&mut buffer), if !peer_done => {
                match read {
                    Ok(None) | Ok(Some(0)) => {
                        let _ = relay
                            .send(MuxFrame::Fin {
                                id: open.id,
                                stream_id: 1,
                            })
                            .await;
                        peer_done = true;
                    }
                    Ok(Some(count)) => {
                        if !relay.send(MuxFrame::Data {
                            id: open.id,
                            stream_id: 1,
                            bytes: buffer[..count].to_vec(),
                        }).await {
                            return Ok(());
                        }
                    }
                    Err(_) => {
                        let _ = relay
                            .send(MuxFrame::Reset {
                                id: open.id,
                                stream_id: 1,
                            })
                            .await;
                        return Ok(());
                    }
                }
            }
        }
    }
}
