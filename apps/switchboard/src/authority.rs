//! Peering authority seams and conformance state.
//!
//! The ACL remains the only source of authority. This module holds the
//! connection/stream/session decisions that the shell, telemetry, machine and
//! copy services share, so the Lean oracle and the runtime exercise the same
//! predicates. The lifecycle table is deliberately local: production services
//! call the gate functions; the conformance harness drives the table.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::Result;
use distribution::peer_record::PeerRecordStore;
use iroh::PublicKey;
use parking_lot::Mutex;

use crate::access::{Access, Capability};
use crate::names::NameBindings;

/// One connection gate decision: admission plus an optional accept-time
/// capability. This is the same predicate used by [`Access::authorize_connection`].
pub fn connection_allowed(access: &Access, peer: &PublicKey, gate: Option<Capability>) -> bool {
    access.snapshot().authorized_for(peer, gate)
}

/// One stream/session start decision: the target must be this node and the ACL
/// must contain the exact capability.
pub fn stream_allowed(
    access: &Access,
    peer: &PublicKey,
    cap: Capability,
    target_matches: bool,
) -> bool {
    target_matches && access.allows(peer, cap)
}

pub fn session_allowed(
    access: &Access,
    peer: &PublicKey,
    cap: Capability,
    target_matches: bool,
) -> bool {
    target_matches && access.allows(peer, cap)
}

/// A live effect is gated by the evidence captured when the stream started,
/// not by the connection's later transport state.
pub fn effect_allowed(granted: bool, phase: StreamPhase, target_matches: bool) -> bool {
    granted && phase == StreamPhase::Active && target_matches
}

/// A live session can be controlled or carry an effect only while its start
/// grant is still present.
pub fn control_allowed(granted: bool, phase: SessionPhase) -> bool {
    granted && phase == SessionPhase::Live
}

/// Revocation-watcher predicate. `baseline_caps` and `baseline_revocation`
/// are the values observed when the connection was accepted.
pub fn revocation_decision(
    baseline_caps: &BTreeSet<Capability>,
    baseline_revocation: u64,
    current: &crate::access::State,
    peer: &PublicKey,
) -> bool {
    baseline_revocation != current.revocation_count(peer)
        || baseline_caps.iter().any(|cap| !current.allows(peer, *cap))
        || !current.is_admitted(peer)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamPhase {
    Open,
    Active,
    Cancelled,
    Done,
}

impl StreamPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Active => "active",
            Self::Cancelled => "cancelled",
            Self::Done => "done",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionPhase {
    Fresh,
    Live,
    Closing,
    Released,
    Cancelled,
}

impl SessionPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Live => "live",
            Self::Closing => "closing",
            Self::Released => "released",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Debug)]
struct Conn {
    peer: PublicKey,
    gate: Option<Capability>,
    /// Capabilities and revoke generation observed at accept. The watcher
    /// decision uses the same baseline as `Access::authorize_connection`.
    baseline_caps: BTreeSet<Capability>,
    baseline_revocation: u64,
    open: bool,
}

#[derive(Clone, Debug)]
struct Stream {
    conn: u32,
    peer: PublicKey,
    cap: Capability,
    target: u32,
    phase: StreamPhase,
    granted: bool,
}

#[derive(Clone, Debug)]
struct Session {
    peer: PublicKey,
    cap: Capability,
    target: u32,
    phase: SessionPhase,
    granted: bool,
    sealed: bool,
    boundary: u32,
}

#[derive(Default)]
struct Inner {
    conns: BTreeMap<u32, Conn>,
    streams: BTreeMap<u32, Stream>,
    sessions: BTreeMap<u32, Session>,
    rate: BTreeMap<u32, u64>,
}

/// Stable key-to-model-ID table. Production traces replay against the same
/// numeric IDs; conformance tests register the deterministic corpus keys.
#[derive(Default)]
struct KeyIds {
    ids: BTreeMap<[u8; 32], u32>,
    next: u32,
}

impl KeyIds {
    fn with_self(node: &PublicKey) -> Self {
        let mut ids = BTreeMap::new();
        ids.insert(*node.as_bytes(), 9);
        Self { ids, next: 1 }
    }

    fn id_for(&mut self, bytes: &[u8; 32]) -> u32 {
        if let Some(id) = self.ids.get(bytes) {
            return *id;
        }
        while self.ids.values().any(|id| *id == self.next) || self.next == 9 {
            self.next += 1;
        }
        let id = self.next;
        self.next += 1;
        self.ids.insert(*bytes, id);
        id
    }
}

/// Runtime authority state. ACL mutations go through [`Access`]; connection and
/// stream/session transitions use the same gates the services call.
pub struct Authority {
    access: Access,
    directory: PathBuf,
    node: PublicKey,
    inner: Mutex<Inner>,
    ids: Mutex<KeyIds>,
}

impl Authority {
    pub fn new(directory: &Path, node: PublicKey, seeds: BTreeSet<PublicKey>) -> Result<Self> {
        let access = Access::load(directory, node, seeds)?;
        Ok(Self {
            access,
            directory: directory.to_owned(),
            node,
            inner: Mutex::new(Inner::default()),
            ids: Mutex::new(KeyIds::with_self(&node)),
        })
    }

    pub fn access(&self) -> &Access {
        &self.access
    }

    /// Register the deterministic conformance key for a model node.
    pub fn register_key(&self, key: PublicKey, id: u32) {
        let mut ids = self.ids.lock();
        ids.ids.insert(*key.as_bytes(), id);
        ids.next = ids.next.max(id.saturating_add(1));
    }

    pub fn node_id(&self) -> u32 {
        self.key_id(&self.node)
    }

    fn key_id(&self, key: &PublicKey) -> u32 {
        self.ids.lock().id_for(key.as_bytes())
    }

    fn bytes_id(&self, bytes: &[u8; 32]) -> u32 {
        self.ids.lock().id_for(bytes)
    }

    pub fn grant(
        &self,
        peer: PublicKey,
        caps: Option<BTreeSet<Capability>>,
        label: Option<String>,
    ) -> Result<bool> {
        if peer == self.node {
            return Ok(false);
        }
        self.access.grant(peer, caps, label)?;
        self.acl_change();
        Ok(true)
    }

    pub fn revoke(&self, peer: PublicKey, caps: Option<BTreeSet<Capability>>) -> Result<bool> {
        self.access.revoke(peer, caps)?;
        self.close_peer(&peer);
        Ok(true)
    }

    pub fn drop_peer(&self, peer: PublicKey) -> Result<bool> {
        if peer == self.node {
            return Ok(false);
        }
        self.access.drop_peer(peer)?;
        self.close_peer(&peer);
        Ok(true)
    }

    pub fn restart(&mut self) -> Result<()> {
        let seeds = self.access.snapshot().seeds().clone();
        self.access = Access::load(&self.directory, self.node, seeds)?;
        let mut inner = self.inner.lock();
        inner.conns.clear();
        inner.streams.clear();
        inner.sessions.clear();
        Ok(())
    }

    pub fn connect(&self, slot: u32, peer: PublicKey, gate: Option<Capability>) -> bool {
        let mut inner = self.inner.lock();
        if inner.conns.contains_key(&slot) {
            return false;
        }
        let baseline = self.access.snapshot();
        if !baseline.authorized_for(&peer, gate) {
            return false;
        }
        let baseline_caps = baseline.caps_owned(&peer);
        let baseline_revocation = baseline.revocation_count(&peer);
        inner.conns.insert(
            slot,
            Conn {
                peer,
                gate,
                baseline_caps,
                baseline_revocation,
                open: true,
            },
        );
        true
    }

    pub fn disconnect(&self, slot: u32) -> bool {
        let peer = {
            let inner = self.inner.lock();
            let Some(conn) = inner.conns.get(&slot) else {
                return false;
            };
            conn.peer
        };
        self.close_peer(&peer);
        true
    }

    pub fn open_stream(&self, slot: u32, conn: u32, cap: Capability, target: u32) -> bool {
        if !matches!(cap, Capability::Shell | Capability::Copy) {
            return false;
        }
        let mut inner = self.inner.lock();
        if inner.streams.contains_key(&slot) {
            return false;
        }
        let Some(state) = inner.conns.get(&conn) else {
            return false;
        };
        if !state.open
            || !stream_allowed(&self.access, &state.peer, cap, target == self.node_id())
            || !self.access.is_admitted(&state.peer)
        {
            return false;
        }
        let peer = state.peer;
        inner.streams.insert(
            slot,
            Stream {
                conn,
                peer,
                cap,
                target,
                phase: StreamPhase::Open,
                granted: false,
            },
        );
        true
    }

    pub fn start_stream(&self, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(stream) = inner.streams.get(&slot) else {
            return false;
        };
        if stream.phase != StreamPhase::Open {
            return false;
        }
        if !stream_allowed(
            &self.access,
            &stream.peer,
            stream.cap,
            stream.target == self.node_id(),
        ) {
            return false;
        }
        if let Some(stream) = inner.streams.get_mut(&slot) {
            stream.phase = StreamPhase::Active;
            stream.granted = true;
        }
        true
    }

    pub fn effect_stream(&self, slot: u32) -> bool {
        let inner = self.inner.lock();
        inner.streams.get(&slot).is_some_and(|stream| {
            effect_allowed(
                stream.granted,
                stream.phase,
                stream.target == self.node_id(),
            )
        })
    }

    pub fn start_session(&self, slot: u32, peer: PublicKey, cap: Capability, target: u32) -> bool {
        if cap != Capability::Shell {
            return false;
        }
        let mut inner = self.inner.lock();
        if inner.sessions.contains_key(&slot) {
            return false;
        }
        if !session_allowed(&self.access, &peer, cap, target == self.node_id()) {
            return false;
        }
        inner.sessions.insert(
            slot,
            Session {
                peer,
                cap,
                target,
                phase: SessionPhase::Live,
                granted: true,
                sealed: false,
                boundary: slot,
            },
        );
        true
    }

    pub fn effect_session(&self, slot: u32) -> bool {
        let inner = self.inner.lock();
        inner.sessions.get(&slot).is_some_and(|session| {
            control_allowed(session.granted, session.phase) && session.target == self.node_id()
        })
    }

    pub fn control_session(&self, slot: u32) -> bool {
        let inner = self.inner.lock();
        inner
            .sessions
            .get(&slot)
            .is_some_and(|session| control_allowed(session.granted, session.phase))
    }

    pub fn cancel_session(&self, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(session) = inner.sessions.get_mut(&slot) else {
            return false;
        };
        if !matches!(session.phase, SessionPhase::Fresh | SessionPhase::Live) {
            return false;
        }
        session.phase = SessionPhase::Cancelled;
        true
    }

    pub fn release_session(&self, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(session) = inner.sessions.get_mut(&slot) else {
            return false;
        };
        if session.phase != SessionPhase::Closing || !session.sealed {
            return false;
        }
        session.phase = SessionPhase::Released;
        true
    }

    /// Re-evaluate live connections with the same decision the production
    /// revocation watcher uses. No ACL predicate is reimplemented here.
    pub fn acl_change(&self) {
        let current = self.access.snapshot();
        let mut inner = self.inner.lock();
        for conn in inner.conns.values_mut() {
            if !conn.open {
                continue;
            }
            if revocation_decision(
                &conn.baseline_caps,
                conn.baseline_revocation,
                &current,
                &conn.peer,
            ) {
                conn.open = false;
            } else {
                // The watcher accepts the new generation and rebases the
                // connection's baseline; a later removal of a capability added
                // by this update is then a baseline loss.
                conn.baseline_caps = current.caps_owned(&conn.peer);
                conn.baseline_revocation = current.revocation_count(&conn.peer);
            }
        }
        let open_by_conn: BTreeMap<u32, bool> = inner
            .conns
            .iter()
            .map(|(slot, conn)| (*slot, conn.open))
            .collect();
        for stream in inner.streams.values_mut() {
            if !open_by_conn.get(&stream.conn).copied().unwrap_or(false) {
                stream.phase = StreamPhase::Cancelled;
            }
        }
    }

    fn close_peer(&self, peer: &PublicKey) {
        let mut inner = self.inner.lock();
        for conn in inner.conns.values_mut() {
            if conn.peer == *peer {
                conn.open = false;
            }
        }
        for stream in inner.streams.values_mut() {
            if stream.peer == *peer && stream.phase == StreamPhase::Open {
                stream.phase = StreamPhase::Cancelled;
            }
        }
    }

    pub fn describe(&self, peer: &PublicKey) -> bool {
        self.access.is_admitted(peer)
    }

    pub fn bump_rate(&self, peer: u32, records: u64) {
        *self.inner.lock().rate.entry(peer).or_default() += records;
    }

    pub fn tick(&self, peer: u32) {
        self.inner.lock().rate.insert(peer, 0);
    }

    pub fn rate(&self, peer: u32) -> u64 {
        self.inner.lock().rate.get(&peer).copied().unwrap_or(0)
    }
}

impl Authority {
    /// Full canonical authority state for the oracle. Peer-map payloads are
    /// hints; record entries participate by node, revision, and validity only.
    /// The dedicated peer-map differential compares the full signature tie.
    pub fn canonical(&self, records: &PeerRecordStore, names: &NameBindings) -> String {
        let access = self.access.snapshot();
        let disk = self
            .access
            .disk_snapshot()
            .map(|disk| format!("acl({})", self.acl_text(&disk)))
            .unwrap_or_else(|| "none".to_owned());
        let mut admission = access
            .admitted()
            .into_iter()
            .map(|key| self.key_id(&key))
            .collect::<Vec<_>>();
        admission.sort_unstable();
        let inner = self.inner.lock();

        let conns = inner
            .conns
            .iter()
            .map(|(slot, conn)| {
                format!(
                    "{slot}:{}:{}:{}",
                    self.key_id(&conn.peer),
                    conn.gate.map(cap_name).unwrap_or("-"),
                    conn.open
                )
            })
            .collect::<Vec<_>>();
        let streams = inner
            .streams
            .iter()
            .map(|(slot, stream)| {
                format!(
                    "{slot}:{}:{}:{}:{}:{}:{}",
                    stream.conn,
                    self.key_id(&stream.peer),
                    cap_name(stream.cap),
                    stream.target,
                    stream.phase.as_str(),
                    stream.granted
                )
            })
            .collect::<Vec<_>>();
        let sessions = inner
            .sessions
            .iter()
            .map(|(slot, session)| {
                format!(
                    "{slot}:{}:{}:{}:{}:{}:{}:{}",
                    self.key_id(&session.peer),
                    cap_name(session.cap),
                    session.target,
                    session.phase.as_str(),
                    session.granted,
                    session.sealed,
                    session.boundary
                )
            })
            .collect::<Vec<_>>();
        let rate = inner
            .rate
            .iter()
            .filter(|(_, value)| **value != 0)
            .map(|(peer, value)| format!("{peer}:{value}"))
            .collect::<Vec<_>>();
        let mut records: Vec<(u32, String)> = records
            .records()
            .values()
            .map(|record| {
                let id = self.bytes_id(&record.node.0);
                (id, format!("{id}:{}:{}", record.revision, record.verify()))
            })
            .collect();
        records.sort_by_key(|(id, _)| *id);
        let records = records
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>();
        let names = names
            .entries()
            .into_iter()
            .map(|(name, key)| format!("{}:{}", escape(&name), self.key_id(&key)))
            .collect::<Vec<_>>();

        format!(
            "node={};disk={};peers={};blocked={};seeds={};admission=[{}];conns=[{}];streams=[{}];sessions=[{}];records=[{}];rate=[{}];names=[{}]",
            self.key_id(&self.node),
            disk,
            self.peers_text(&access),
            self.list_ids(access.blocked().iter()),
            self.list_ids(access.seeds().iter()),
            admission
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(","),
            conns.join(","),
            streams.join(","),
            sessions.join(","),
            records.join(","),
            rate.join(","),
            names.join(",")
        )
    }

    fn acl_text(&self, state: &crate::access::State) -> String {
        format!(
            "{}:{}:{}:{}",
            self.key_id(&state.node()),
            self.peers_text(state),
            self.list_ids(state.blocked().iter()),
            self.list_ids(state.seeds().iter())
        )
    }

    fn peers_text(&self, state: &crate::access::State) -> String {
        let mut peers: Vec<(u32, String)> = state
            .grants()
            .iter()
            .map(|(key, grant)| {
                let id = self.key_id(key);
                (
                    id,
                    format!(
                        "{id}:{}:{}",
                        caps_text(&grant.caps),
                        escape(grant.label.as_deref().unwrap_or("-"))
                    ),
                )
            })
            .collect();
        peers.sort_by_key(|(id, _)| *id);
        peers
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join(",")
    }

    fn list_ids<'a>(&self, keys: impl Iterator<Item = &'a PublicKey>) -> String {
        let mut ids = keys.map(|key| self.key_id(key)).collect::<Vec<_>>();
        ids.sort_unstable();
        ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
    }
}

fn caps_text(caps: &BTreeSet<Capability>) -> String {
    caps.iter()
        .map(|cap| cap_name(*cap))
        .collect::<Vec<_>>()
        .join(",")
}

fn cap_name(cap: Capability) -> &'static str {
    match cap {
        Capability::Shell => "shell",
        Capability::Copy => "copy",
        Capability::Telemetry => "telemetry",
        Capability::Machine => "machine",
    }
}

fn escape(value: &str) -> String {
    let mut text = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_ascii_alphanumeric() || character == '_' || character == '-' {
            text.push(character);
        } else {
            text.push('%');
            text.push_str(&format!("{:x}", u32::from(character)));
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effect_requires_grant_active_phase_and_target() {
        assert!(effect_allowed(true, StreamPhase::Active, true));
        assert!(!effect_allowed(true, StreamPhase::Open, true));
        assert!(!effect_allowed(true, StreamPhase::Active, false));
        assert!(!effect_allowed(false, StreamPhase::Active, true));
    }

    #[test]
    fn control_requires_live_phase_and_grant() {
        assert!(control_allowed(true, SessionPhase::Live));
        assert!(!control_allowed(false, SessionPhase::Live));
        assert!(!control_allowed(true, SessionPhase::Closing));
        assert!(!control_allowed(true, SessionPhase::Released));
    }

    #[test]
    fn revocation_decision_sees_generation_only_change() {
        let server = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let access = Access::in_memory(server, [(peer, BTreeSet::from([Capability::Shell]))]);
        let baseline = access.snapshot();
        let generation = baseline.revocation_count(&peer);
        let caps = baseline.grants().get(&peer).expect("grant").caps.clone();
        access.revoke(peer, None).expect("revoke");
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .expect("restore");
        let current = access.snapshot();
        assert!(current.allows(&peer, Capability::Shell));
        assert!(revocation_decision(&caps, generation, &current, &peer));
    }

    #[test]
    fn revocation_decision_sees_capability_loss() {
        let server = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let access = Access::in_memory(server, [(peer, BTreeSet::new())]);
        let current = access.snapshot();
        let baseline = BTreeSet::from([Capability::Shell]);
        assert!(revocation_decision(&baseline, 0, &current, &peer));
    }

    #[test]
    fn revocation_decision_sees_admission_loss() {
        let server = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let access = Access::in_memory(server, []);
        let current = access.snapshot();
        assert!(revocation_decision(&BTreeSet::new(), 0, &current, &peer));
    }
}
