//! Read-only, connection-scoped transport observations from iroh 1.4/noq 1.4.
//!
//! No tasks, network probes, serialization, or UI policy live here. Applications
//! retain a registration while they own a shell/telemetry connection; membership
//! connections are registered by the driver. Sampling never opens a connection.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use distribution::types::NodeId;
use iroh::TransportAddr;
use iroh::endpoint::{Connection, LocalTransportAddr, PathId};
use parking_lot::Mutex;

/// Availability of selected-path gauges. Unsupported is reserved for transport
/// implementations that cannot expose a documented typed observation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportAvailability {
    Available,
    NoSelectedPath,
    ConnectionClosed,
    Unsupported,
}

/// The selected application-data path, not the peer's advertised/home relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportPathKind {
    Direct,
    Relay,
    Unknown,
}

/// Connection-lifetime cumulative counters, including paths already closed.
/// Bytes count UDP payload at the QUIC transport boundary, including QUIC
/// overhead, not UDP/IP headers or relay framing and not application payload.
/// Sent/lost count acknowledgement-tracked QUIC packets, including MTU probes;
/// off-path probes are excluded. Loss is declaration of loss, not proven loss.
/// Never divide lost QUIC packets by UDP datagrams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransportCounters {
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub sent_packets: u64,
    pub lost_packets: u64,
}

/// One currently open network path. Open does not imply selected for traffic.
/// Counters are path-lifetime totals; closed paths disappear from this roster.
#[derive(Clone, Debug)]
pub struct TransportPathSnapshot {
    pub id: PathId,
    pub selected: bool,
    pub remote_addr: TransportAddr,
    pub local_addr: LocalTransportAddr,
    /// Transport's RTT estimate (which may initially be its initial estimate).
    pub rtt: Duration,
    /// Largest supported UDP payload, not a link-layer MTU.
    pub mtu: u16,
    pub congestion_window_bytes: u64,
    pub counters: TransportCounters,
}

/// A complete row for one distinct local QUIC connection. The producer lifetime,
/// generation, peer, and negotiated ALPN identify its counter baseline. A new
/// registration after all guards were dropped starts a new generation even if
/// the application still holds the same underlying connection.
#[derive(Clone, Debug)]
pub struct TransportSnapshot {
    pub generation: u64,
    pub peer: NodeId,
    pub service_alpn: Vec<u8>,
    pub connected: bool,
    pub counters: TransportCounters,
    pub paths: Vec<TransportPathSnapshot>,
    pub selected_path: Option<PathId>,
    pub path_kind: TransportPathKind,
    /// Sampled selection epoch, starting at one. Changes when the selected
    /// path/address changes between observations, including loss of selection.
    /// A change away and back between samples cannot be detected by polling.
    pub path_epoch: u64,
    pub path_availability: TransportAvailability,
    pub path_rtt: Option<Duration>,
    pub mtu: Option<u16>,
    pub congestion_window_bytes: Option<u64>,
}

#[derive(Default)]
struct Registry {
    next_generation: u64,
    by_connection: HashMap<usize, u64>,
    connections: BTreeMap<u64, RegisteredConnection>,
}

struct RegisteredConnection {
    connection: Connection,
    registrations: usize,
    selection: SelectionEpoch,
}

#[derive(Default)]
struct SelectionEpoch {
    epoch: u64,
    selected: Option<(PathId, TransportAddr, LocalTransportAddr)>,
}

impl SelectionEpoch {
    fn observe(&mut self, selected: Option<(PathId, &TransportAddr, &LocalTransportAddr)>) -> u64 {
        let previous = self
            .selected
            .as_ref()
            .map(|(id, remote, local)| (*id, remote, local));
        if self.epoch == 0 || previous != selected {
            self.epoch = self.epoch.checked_add(1).expect("path epoch exhausted");
            self.selected = selected.map(|(id, remote, local)| (id, remote.clone(), local.clone()));
        }
        self.epoch
    }
}

/// Cloneable synchronous observation and registration capability. No task or
/// endpoint authority is retained. Rows are deduplicated by iroh connection
/// identity even when several owners register the same connection.
#[derive(Clone, Default)]
pub struct TransportObserver {
    registry: Arc<Mutex<Registry>>,
}

/// Retain for the application's connection lifetime. The last guard removes the
/// row and releases the observer's connection clone; dropping a guard does not
/// explicitly close the application's connection. Closed connections remain as
/// disconnected rows until their owning registrations are dropped.
#[must_use = "retain the registration for the observed connection's lifetime"]
pub struct ConnectionRegistration {
    registry: Arc<Mutex<Registry>>,
    generation: u64,
}

impl ConnectionRegistration {
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl Drop for ConnectionRegistration {
    fn drop(&mut self) {
        let mut registry = self.registry.lock();
        let Some(entry) = registry.connections.get_mut(&self.generation) else {
            return;
        };
        entry.registrations -= 1;
        if entry.registrations == 0 {
            let stable_id = entry.connection.stable_id();
            registry.connections.remove(&self.generation);
            registry.by_connection.remove(&stable_id);
        }
    }
}

impl TransportObserver {
    /// Register an authenticated, established connection. Peer and service are
    /// obtained from the handshake, never from caller-provided labels.
    pub fn register(&self, connection: &Connection) -> ConnectionRegistration {
        let mut registry = self.registry.lock();
        let stable_id = connection.stable_id();
        let generation = if let Some(&generation) = registry.by_connection.get(&stable_id) {
            registry
                .connections
                .get_mut(&generation)
                .expect("registered connection")
                .registrations += 1;
            generation
        } else {
            registry.next_generation = registry
                .next_generation
                .checked_add(1)
                .expect("transport connection generation exhausted");
            let generation = registry.next_generation;
            registry.by_connection.insert(stable_id, generation);
            registry.connections.insert(
                generation,
                RegisteredConnection {
                    connection: connection.clone(),
                    registrations: 1,
                    selection: SelectionEpoch::default(),
                },
            );
            generation
        };
        ConnectionRegistration {
            registry: Arc::clone(&self.registry),
            generation,
        }
    }

    /// Obtain the exact live connection for an application-owned daemon echo.
    /// Never reconnects or falls back to another connection for the same peer.
    /// Closure can race the returned handle, as with any transport operation.
    pub fn connection(&self, generation: u64) -> Option<Connection> {
        self.registry
            .lock()
            .connections
            .get(&generation)
            .filter(|entry| entry.connection.close_reason().is_none())
            .map(|entry| entry.connection.clone())
    }

    /// Complete registered roster ordered by generation. Individual iroh stats
    /// and path reads are concurrent observations, not an atomic QUIC transaction.
    /// There is no per-packet accounting or connection work on this path.
    pub fn snapshot(&self) -> Vec<TransportSnapshot> {
        let mut registry = self.registry.lock();
        registry
            .connections
            .iter_mut()
            .map(|(&generation, entry)| {
                let connection = &entry.connection;
                let connected = connection.close_reason().is_none();
                let stats = connection.stats();
                let path_list = connection.paths();
                let mut paths = Vec::with_capacity(path_list.len());
                let mut selected_index = None;
                for path in &path_list {
                    let stats = path.stats();
                    let selected = connected && path.is_selected();
                    if selected {
                        selected_index = Some(paths.len());
                    }
                    paths.push(TransportPathSnapshot {
                        id: path.id(),
                        selected,
                        remote_addr: path.remote_addr().clone(),
                        local_addr: path.local_addr().clone(),
                        rtt: stats.rtt,
                        mtu: stats.current_mtu,
                        congestion_window_bytes: stats.cwnd,
                        counters: TransportCounters {
                            rx_bytes: stats.udp_rx.bytes,
                            tx_bytes: stats.udp_tx.bytes,
                            sent_packets: stats.sent_packets,
                            lost_packets: stats.lost_packets,
                        },
                    });
                }
                let selected = selected_index.map(|index| &paths[index]);
                let path_epoch = entry
                    .selection
                    .observe(selected.map(|path| (path.id, &path.remote_addr, &path.local_addr)));
                let path_kind = match selected.map(|path| &path.remote_addr) {
                    Some(TransportAddr::Ip(_)) => TransportPathKind::Direct,
                    Some(TransportAddr::Relay(_)) => TransportPathKind::Relay,
                    _ => TransportPathKind::Unknown,
                };
                TransportSnapshot {
                    generation,
                    peer: NodeId(*connection.remote_id().as_bytes()),
                    service_alpn: connection.alpn().to_vec(),
                    connected,
                    counters: TransportCounters {
                        rx_bytes: stats.udp_rx.bytes,
                        tx_bytes: stats.udp_tx.bytes,
                        sent_packets: stats.sent_packets,
                        lost_packets: stats.lost_packets,
                    },
                    selected_path: selected.map(|path| path.id),
                    path_kind,
                    path_epoch,
                    path_availability: if !connected {
                        TransportAvailability::ConnectionClosed
                    } else if selected.is_some() {
                        TransportAvailability::Available
                    } else {
                        TransportAvailability::NoSelectedPath
                    },
                    path_rtt: selected.map(|path| path.rtt),
                    mtu: selected.map(|path| path.mtu),
                    congestion_window_bytes: selected.map(|path| path.congestion_window_bytes),
                    paths,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_epoch_tracks_address_changes_and_unavailable_transitions() {
        let mut epoch = SelectionEpoch::default();
        assert_eq!(epoch.observe(None), 1);
        assert_eq!(epoch.observe(None), 1);
        let addr: std::net::SocketAddr = "127.0.0.1:1234".parse().unwrap();
        let remote = TransportAddr::Ip(addr);
        let local = LocalTransportAddr::Ip(Some(addr.ip()));
        let selected = Some((PathId::ZERO, &remote, &local));
        assert_eq!(epoch.observe(selected), 2);
        assert_eq!(epoch.observe(selected), 2);
        let changed_remote = TransportAddr::Ip("127.0.0.1:5678".parse().unwrap());
        assert_eq!(
            epoch.observe(Some((PathId::ZERO, &changed_remote, &local))),
            3
        );
        let changed_local = LocalTransportAddr::Ip(Some("127.0.0.2".parse().unwrap()));
        let migrated = Some((PathId::ZERO, &changed_remote, &changed_local));
        assert_eq!(epoch.observe(migrated), 4);
        assert_eq!(epoch.observe(migrated), 4);
        assert_eq!(epoch.observe(None), 5);
        assert_eq!(epoch.observe(selected), 6);
    }

    #[test]
    fn empty_observer_does_not_invent_connections() {
        let observer = TransportObserver::default();
        assert!(observer.snapshot().is_empty());
        assert!(observer.connection(1).is_none());
    }
}
