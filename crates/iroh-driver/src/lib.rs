//! `iroh-driver` — iroh-backed transport driver for the actorized distribution stack.
//!
//! This crate owns the concrete iroh endpoint/QUIC/relay machinery. The
//! distribution crate owns cluster dynamics, protocol actors, routing claims, and
//! wire message definitions.

// Engine boundary enforcement: disallowed scheduling/time/core-driving methods
// are hard errors in this crate (ENGINE_SPEC.md §2). All engine-hosted
// work goes through explicitly supplied `TaskSpawner` capabilities.
#![deny(clippy::disallowed_methods)]

#[cfg(feature = "data-plane")]
pub mod blob_transfer;
#[cfg(feature = "data-plane")]
pub mod edge_transport;
pub mod endpoint_advertisement;
pub mod iroh_driver;
#[cfg(feature = "data-plane")]
pub mod stream_transport;
pub mod telemetry_transport;
pub mod transport_observation;

#[cfg(feature = "data-plane")]
pub use blob_transfer::{IrohBlobTransferReceiver, IrohBlobTransferSender};
pub use endpoint_advertisement::{
    EndpointAddrMask, MVP_IROH_ENDPOINT_ADDR_MASK_ENV, advertised_endpoint,
};
pub use iroh_driver::{
    ActorBridgeConfig, ActorRegistrar, ConnType, ConnectionObserver, ConnectionWatch, IrohDriver,
    IrohDriverConfig, JoinPhase, JoinStatus, PeerConnector, TelemetryPublishHandle, conn_type_of,
    discover_lan_ips,
};
#[cfg(feature = "data-plane")]
pub use iroh_driver::{EdgeConnector, IrohEdgePort};

#[cfg(feature = "data-plane")]
pub use edge_transport::{EDGE_ALPN, EdgeSendHandle};
#[cfg(feature = "data-plane")]
pub use stream_transport::{IrohStreamResourceProbe, IrohStreamTransport, STREAM_ALPN};

pub use telemetry_transport::{
    PullCollectorConfig, PullCollectorHandle, TELEMETRY_ALPN, TelemetryQuicHeader,
    TelemetryQuicRead, TelemetryQuicWriteStats, decode_event_records, encode_event_batch,
    encode_event_record, read_events_from_stream, read_next_events, read_next_uni_from_connection,
    read_pull_request, read_stream_header, read_stream_into_fanout, spawn_connection_reader,
    spawn_pull_collector, spawn_pull_collector_to_actor, spawn_pull_server,
    spawn_subscription_writer, write_available_subscription, write_event, write_pull_request,
    write_subscription_until_closed,
};

pub use transport_observation::{
    ConnectionRegistration, TransportAvailability, TransportCounters, TransportObserver,
    TransportPathKind, TransportPathSnapshot, TransportSnapshot,
};

#[cfg(test)]
mod fuzz_ir;
