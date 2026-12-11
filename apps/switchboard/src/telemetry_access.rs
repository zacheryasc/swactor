//! Switchboard's operator/member policy; generic telemetry carries claims, not authority.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail, ensure};
use dashboard::{DashboardHandle, FrameEvent, SamplingDemand, StreamEvent};
use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr};
use iroh_driver::TELEMETRY_ALPN;
use iroh_driver::telemetry_transport::{
    TelemetryQuicHeader, read_next_events, read_pull_request, read_stream_header,
    write_pull_request, write_subscription_until_closed,
};
use swactor_engine::{EngineHandle, TaskSpawner};
use telemetry::frame::TelemetryEvent;
use telemetry::{
    ChannelDescriptor, ChannelId, Position, StreamDescriptor, StreamId, StreamOrigin,
    SubscriptionRequest, TelemetryEndpoint,
};
use tokio::sync::{Semaphore, watch};

use switchboard::access::Capability;
use switchboard::authority::Authority;

#[cfg(not(test))]
pub const MAX_COLLECTORS: usize = 32;
pub const MAX_PULL_SESSIONS: usize = 4;
const MAX_CHANNELS: usize = 256;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// Legacy members echo the request token unchanged. A distinct reply is a
// positive acknowledgement, so we never send controls to a legacy reader.
const DEMAND_OFFER: &[u8] = b"switchboard:sampling/1?";
const DEMAND_ACK: &[u8] = b"switchboard:sampling/1!";

pub struct MemberPulls {
    slots: Arc<Semaphore>,
    sampling: SamplingDemand,
}

impl MemberPulls {
    pub fn new(limit: usize, sampling: SamplingDemand) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(limit)),
            sampling,
        }
    }
}

pub fn serve(
    tasks: &TaskSpawner,
    engine: &EngineHandle,
    connection: Connection,
    endpoint: Arc<TelemetryEndpoint>,
    authority: std::sync::Arc<Authority>,
    pulls: &MemberPulls,
    observability: crate::observability::Observability,
) {
    // Every node serves telemetry; the authenticated peer must hold the local
    // `telemetry` capability. Admission alone is not enough.
    let Some(authorization) =
        authority.authorize_connection(&connection.remote_id(), Some(Capability::Telemetry))
    else {
        connection.close(1u32.into(), b"telemetry access required");
        return;
    };
    authorization.spawn(tasks, connection.clone());
    let Ok(permit) = pulls.slots.clone().try_acquire_owned() else {
        connection.close(1u32.into(), b"telemetry session limit");
        return;
    };
    let engine = engine.clone();
    let sampling = pulls.sampling.clone();
    let registration = observability.register_connection(&connection);
    observability.serve_auxiliary(connection.clone());
    tasks.spawn(async move {
        let _permit = permit;
        let _registration = registration;
        let result: Result<()> = async {
            let mut recv = engine
                .timeout(REQUEST_TIMEOUT, connection.accept_uni())
                .await
                .map_err(|_| anyhow!("telemetry request stream timed out"))??;
            let (flow, mut token, request) = engine
                .timeout(REQUEST_TIMEOUT, read_pull_request(&mut recv))
                .await
                .map_err(|_| anyhow!("telemetry request timed out"))?
                .map_err(|error| anyhow!("{error}"))?;
            let controls = token == DEMAND_OFFER;
            if controls {
                token.clear();
                token.extend_from_slice(DEMAND_ACK);
            }
            let _legacy_viewer = (!controls).then(|| sampling.acquire());
            let subscription = endpoint.subscribe_retained("switchboard-operator", request);
            let header = TelemetryQuicHeader::from_snapshot(flow, token, subscription.snapshot())
                .map_err(|error| anyhow!("{error}"))?;
            let send = engine
                .timeout(REQUEST_TIMEOUT, connection.open_uni())
                .await
                .map_err(|_| anyhow!("telemetry answer stream timed out"))??;
            tokio::select! {
                _ = connection.closed() => {},
                result = receive_demand(&engine, &connection, &sampling), if controls => result?,
                result = write_subscription_until_closed(send, header, subscription) => {
                    result.map_err(|error| anyhow!("{error}"))?;
                }
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            eprintln!("Switchboard telemetry request: {error:#}");
        }
        connection.close(0u32.into(), b"telemetry subscription ended");
    });
}

// The guard belongs to this authenticated pull, never to a node ID shared
// across reconnects. FIN, invalid data, telemetry failure and cancellation
// all revoke just this pull's vote by dropping this future.
async fn receive_demand(
    engine: &EngineHandle,
    connection: &Connection,
    sampling: &SamplingDemand,
) -> Result<()> {
    let mut state = [0];
    let mut recv = engine
        .timeout(REQUEST_TIMEOUT, async {
            let mut recv = connection.accept_uni().await?;
            recv.read_exact(&mut state).await?;
            Ok::<_, anyhow::Error>(recv)
        })
        .await
        .map_err(|_| anyhow!("telemetry demand handshake timed out"))??;
    let mut viewer = None;
    loop {
        match state[0] {
            0 => viewer = None,
            1 => {
                viewer.get_or_insert_with(|| sampling.acquire());
            }
            _ => bail!("invalid telemetry sampling demand"),
        }
        recv.read_exact(&mut state).await?;
    }
}

async fn send_demand(
    engine: &EngineHandle,
    connection: &Connection,
    mut demand: watch::Receiver<bool>,
) -> Result<()> {
    let mut send = engine
        .timeout(REQUEST_TIMEOUT, connection.open_uni())
        .await
        .map_err(|_| anyhow!("telemetry demand stream timed out"))??;
    loop {
        let active = u8::from(*demand.borrow_and_update());
        engine
            .timeout(REQUEST_TIMEOUT, send.write_all(&[active]))
            .await
            .map_err(|_| anyhow!("telemetry demand write timed out"))??;
        demand.changed().await?;
    }
}

pub struct Collector {
    cancel: watch::Sender<()>,
    retry: watch::Sender<()>,
}

impl Collector {
    pub fn retry(&self) {
        self.retry.send_replace(());
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.cancel.send_replace(());
    }
}

pub fn collect(
    tasks: &TaskSpawner,
    engine: &EngineHandle,
    endpoint: Endpoint,
    peer: EndpointAddr,
    dashboard: DashboardHandle,
    observability: crate::observability::Observability,
) -> Collector {
    let (cancel, mut cancelled) = watch::channel(());
    let (retry, mut retries) = watch::channel(());
    retry.send_replace(());
    let engine = engine.clone();
    tasks.spawn(async move {
        let expected = peer.id.to_string();
        let mut cursor = None;
        // Retry authorization comes from Switchboard's existing typed lifecycle
        // tick, not an independent policy timer hidden in the network task.
        loop {
            tokio::select! {
                _ = cancelled.changed() => return,
                _ = retries.changed() => {},
            }
            let connected = tokio::select! {
                _ = cancelled.changed() => return,
                result = engine.timeout(REQUEST_TIMEOUT, endpoint.connect(peer.clone(), TELEMETRY_ALPN)) => result,
            };
            let result = match connected {
                Ok(Ok(connection)) => {
                    let _registration = observability.register_connection(&connection);
                    let result = tokio::select! {
                        _ = cancelled.changed() => {
                            connection.close(0u32.into(), b"telemetry collection cancelled");
                            return;
                        }
                        result = pull(&engine, &connection, &expected, &dashboard, &mut cursor) => result,
                    };
                    connection.close(0u32.into(), b"telemetry collection ended");
                    result
                }
                Ok(Err(error)) => Err(anyhow!("{error}")),
                Err(_) => Err(anyhow!("telemetry connection timed out")),
            };
            if let Err(error) = result {
                eprintln!("Switchboard telemetry from {expected}: {error:#}");
            } else {
                return;
            }
        }
    });
    Collector { cancel, retry }
}

async fn pull(
    engine: &EngineHandle,
    connection: &Connection,
    expected: &str,
    dashboard: &DashboardHandle,
    cursor: &mut Option<(StreamId, Position)>,
) -> Result<()> {
    let (mut recv, header) = engine
        .timeout(REQUEST_TIMEOUT, async {
            let mut send = connection.open_uni().await?;
            write_pull_request(
                &mut send,
                [0; 16],
                DEMAND_OFFER,
                &SubscriptionRequest::all(),
            )
            .await?;
            let mut recv = connection.accept_uni().await?;
            let header = read_stream_header(&mut recv).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((recv, header))
        })
        .await
        .map_err(|_| anyhow!("telemetry answer header timed out"))?
        .map_err(|error| anyhow!("{error}"))?;
    let controls = header.token == DEMAND_ACK;
    let mut stream = VerifiedStream::new(expected, header)?;
    if cursor
        .as_ref()
        .is_some_and(|(previous, _)| previous != &stream.descriptor.stream)
    {
        *cursor = None;
    }
    let events = receive_events(engine, &mut recv, &mut stream, dashboard, cursor);
    if !controls {
        return events.await;
    }
    // Keep each decoder read intact when viewers join or leave mid-frame.
    tokio::select! {
        result = send_demand(engine, connection, dashboard.sampling_demand().subscribe()) => result,
        result = events => result,
    }
}

async fn receive_events(
    engine: &EngineHandle,
    recv: &mut iroh::endpoint::RecvStream,
    stream: &mut VerifiedStream,
    dashboard: &DashboardHandle,
    cursor: &mut Option<(StreamId, Position)>,
) -> Result<()> {
    loop {
        let events = engine
            .timeout(
                Duration::from_secs(35),
                read_next_events(recv, &stream.descriptor),
            )
            .await
            .map_err(|_| anyhow!("telemetry event timed out"))?
            .map_err(|error| anyhow!("{error}"))?
            .ok_or_else(|| anyhow!("telemetry stream closed"))?;
        for event in events {
            if stream.publish(event, cursor, dashboard)? {
                return Ok(());
            }
        }
    }
}

struct VerifiedStream {
    descriptor: StreamDescriptor,
    channels: BTreeMap<ChannelId, ChannelDescriptor>,
}

impl VerifiedStream {
    fn new(expected: &str, header: TelemetryQuicHeader) -> Result<Self> {
        ensure!(
            header.stream.stream.node.as_str() == expected,
            "telemetry source does not match authenticated member"
        );
        ensure!(
            header.stream.origin == StreamOrigin::RemoteNode,
            "invalid member telemetry origin"
        );
        ensure!(
            header.channels.len() <= MAX_CHANNELS,
            "telemetry channel limit"
        );
        let mut stream = Self {
            descriptor: header.stream,
            channels: BTreeMap::new(),
        };
        for channel in header.channels {
            stream.declare(channel)?;
        }
        Ok(stream)
    }

    fn declare(&mut self, channel: ChannelDescriptor) -> Result<()> {
        ensure!(
            channel.stream == self.descriptor.stream,
            "telemetry channel belongs to another stream"
        );
        let room = self.channels.len() < MAX_CHANNELS;
        match self.channels.entry(channel.id) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.insert(channel);
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                ensure!(room, "telemetry channel limit");
                entry.insert(channel);
            }
        }
        Ok(())
    }

    fn publish(
        &mut self,
        event: TelemetryEvent,
        cursor: &mut Option<(StreamId, Position)>,
        dashboard: &DashboardHandle,
    ) -> Result<bool> {
        match event {
            TelemetryEvent::ChannelDeclared(channel) => self.declare(channel)?,
            TelemetryEvent::Frame(frame) => {
                ensure!(
                    frame.channel.stream == self.descriptor.stream,
                    "telemetry frame belongs to another stream"
                );
                if cursor
                    .as_ref()
                    .is_some_and(|(_, position)| frame.position <= *position)
                {
                    return Ok(false);
                }
                let channel = self
                    .channels
                    .get(&frame.channel.channel)
                    .ok_or_else(|| anyhow!("undeclared telemetry channel"))?;
                dashboard.publish(FrameEvent {
                    stream: StreamEvent {
                        node: self.descriptor.stream.node.to_string(),
                        life: self.descriptor.stream.life.0,
                        origin: Some("remote-node".to_owned()),
                        label: self.descriptor.label.clone(),
                    },
                    channel: channel.name.clone(),
                    position: frame.position.0,
                    payload: frame.payload,
                    content: channel.content.clone(),
                });
                *cursor = Some((frame.channel.stream, frame.position));
            }
            TelemetryEvent::StreamEnded(stream) => {
                ensure!(
                    stream == self.descriptor.stream,
                    "invalid telemetry stream end"
                );
                return Ok(true);
            }
            TelemetryEvent::StreamDeclared(_) => bail!("unexpected telemetry stream declaration"),
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
