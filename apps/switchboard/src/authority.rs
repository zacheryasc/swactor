//! Peering authority seams: the ACL plus the connection/stream/session
//! lifecycle table shared by production services and the Lean conformance
//! harness.
//!
//! The ACL remains the only source of authority. [`Authority`] owns the real
//! [`Access`] store and a [`Lifecycle`]; the shell, telemetry, machine and copy
//! services call the same methods the oracle harness calls. Canonical-state
//! formatting and model key numbering live in the test adapter, not here.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Result, bail};
use iroh::PublicKey;
use parking_lot::Mutex;

use crate::access::{Access, Capability, ConnectionAuthorization};
use crate::authority_trace::{AuthorityEvent, AuthorityTrace};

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

impl Conn {
    // A watcher may not have processed a revoke/regrant yet. Never start
    // work on evidence from an earlier authorization generation.
    fn still_authorized(&self, access: &Access) -> bool {
        self.open
            && !revocation_decision(
                &self.baseline_caps,
                self.baseline_revocation,
                &access.snapshot(),
                &self.peer,
            )
    }
}

#[derive(Clone, Debug)]
struct Stream {
    conn: u32,
    peer: PublicKey,
    cap: Capability,
    target: PublicKey,
    phase: StreamPhase,
    granted: bool,
}

#[derive(Clone, Debug)]
struct Session {
    peer: PublicKey,
    cap: Capability,
    target: PublicKey,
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
    next_conn: u32,
    next_stream: u32,
    next_session: u32,
}

impl Inner {
    fn alloc_conn(&mut self) -> u32 {
        loop {
            self.next_conn = self.next_conn.wrapping_add(1);
            let slot = self.next_conn;
            if slot != 0
                && !self.conns.contains_key(&slot)
                && !self.streams.contains_key(&slot)
                && !self.sessions.contains_key(&slot)
            {
                return slot;
            }
        }
    }

    fn alloc_stream(&mut self) -> u32 {
        loop {
            self.next_stream = self.next_stream.wrapping_add(1);
            let slot = self.next_stream;
            if slot != 0
                && !self.conns.contains_key(&slot)
                && !self.streams.contains_key(&slot)
                && !self.sessions.contains_key(&slot)
            {
                return slot;
            }
        }
    }

    fn alloc_session(&mut self) -> u32 {
        loop {
            self.next_session = self.next_session.wrapping_add(1);
            let slot = self.next_session;
            if slot != 0
                && !self.conns.contains_key(&slot)
                && !self.streams.contains_key(&slot)
                && !self.sessions.contains_key(&slot)
            {
                return slot;
            }
        }
    }
}

/// One connection in the lifecycle table, as the conformance adapter sees it.
#[derive(Clone, Debug)]
pub struct ConnView {
    pub slot: u32,
    pub peer: PublicKey,
    pub gate: Option<Capability>,
    pub open: bool,
}

#[derive(Clone, Debug)]
pub struct StreamView {
    pub slot: u32,
    pub conn: u32,
    pub peer: PublicKey,
    pub cap: Capability,
    pub target: PublicKey,
    pub phase: StreamPhase,
    pub granted: bool,
}

#[derive(Clone, Debug)]
pub struct SessionView {
    pub slot: u32,
    pub peer: PublicKey,
    pub cap: Capability,
    pub target: PublicKey,
    pub phase: SessionPhase,
    pub granted: bool,
    pub sealed: bool,
    pub boundary: u32,
}

/// Connection/stream/session transitions. Pure state: every method takes a
/// short lock, no I/O and no `.await`.
pub struct Lifecycle {
    node: PublicKey,
    inner: Mutex<Inner>,
}

impl Lifecycle {
    pub fn new(node: PublicKey) -> Self {
        Self {
            node,
            inner: Mutex::new(Inner::default()),
        }
    }

    pub fn node(&self) -> PublicKey {
        self.node
    }

    /// Allocate a free connection slot and accept `peer`.
    pub fn open_connection(
        &self,
        access: &Access,
        peer: PublicKey,
        gate: Option<Capability>,
    ) -> Option<u32> {
        let mut inner = self.inner.lock();
        let slot = inner.alloc_conn();
        let baseline = access.snapshot();
        if !baseline.authorized_for(&peer, gate) {
            return None;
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
        Some(slot)
    }

    pub fn connect(
        &self,
        access: &Access,
        slot: u32,
        peer: PublicKey,
        gate: Option<Capability>,
    ) -> bool {
        let mut inner = self.inner.lock();
        if inner.conns.contains_key(&slot) {
            return false;
        }
        let baseline = access.snapshot();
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

    /// Explicit peer-wide disconnect from the peering model. Closing one
    /// production transport instead retires just its `ConnectionLease`.
    pub fn disconnect(&self, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(peer) = inner.conns.get(&slot).map(|conn| conn.peer) else {
            return false;
        };
        let inner = &mut *inner;
        close_peer(inner, &peer);
        true
    }

    pub fn open_stream(
        &self,
        access: &Access,
        slot: u32,
        conn: u32,
        cap: Capability,
        target: &PublicKey,
    ) -> bool {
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
        if !state.still_authorized(access)
            || !stream_allowed(access, &state.peer, cap, *target == self.node)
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
                target: *target,
                phase: StreamPhase::Open,
                granted: false,
            },
        );
        true
    }

    /// Allocate a free stream slot and open it.
    /// Allocate a stream slot and open it. The slot is returned even when the
    /// gate denies, so the caller can trace the denied transition.
    pub fn begin_stream(
        &self,
        access: &Access,
        conn: u32,
        cap: Capability,
        target: &PublicKey,
    ) -> (u32, bool) {
        let mut inner = self.inner.lock();
        let slot = inner.alloc_stream();
        drop(inner);
        let accepted = self.open_stream(access, slot, conn, cap, target);
        (slot, accepted)
    }

    pub fn start_stream(&self, access: &Access, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(stream) = inner.streams.get(&slot) else {
            return false;
        };
        if stream.phase != StreamPhase::Open {
            return false;
        }
        let Some(conn) = inner.conns.get(&stream.conn) else {
            return false;
        };
        if !conn.still_authorized(access)
            || !stream_allowed(access, &stream.peer, stream.cap, stream.target == self.node)
        {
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
            effect_allowed(stream.granted, stream.phase, stream.target == self.node)
        })
    }

    pub fn cancel_stream(&self, slot: u32) -> bool {
        let mut inner = self.inner.lock();
        let Some(stream) = inner.streams.get_mut(&slot) else {
            return false;
        };
        if !matches!(stream.phase, StreamPhase::Open | StreamPhase::Active) {
            return false;
        }
        stream.phase = StreamPhase::Cancelled;
        true
    }

    pub fn start_session(
        &self,
        access: &Access,
        slot: u32,
        peer: PublicKey,
        cap: Capability,
        target: &PublicKey,
    ) -> bool {
        if cap != Capability::Shell {
            return false;
        }
        let mut inner = self.inner.lock();
        if inner.sessions.contains_key(&slot) {
            return false;
        }
        if !session_allowed(access, &peer, cap, *target == self.node) {
            return false;
        }
        inner.sessions.insert(
            slot,
            Session {
                peer,
                cap,
                target: *target,
                phase: SessionPhase::Live,
                granted: true,
                sealed: false,
                boundary: slot,
            },
        );
        true
    }

    /// Allocate a session slot and start it. The slot is returned even when
    /// the gate denies, so the caller can trace the denied transition.
    pub fn begin_session(
        &self,
        access: &Access,
        peer: PublicKey,
        cap: Capability,
        target: &PublicKey,
    ) -> (u32, bool) {
        let mut inner = self.inner.lock();
        let slot = inner.alloc_session();
        drop(inner);
        let accepted = self.start_session(access, slot, peer, cap, target);
        (slot, accepted)
    }

    pub fn effect_session(&self, slot: u32) -> bool {
        let inner = self.inner.lock();
        inner.sessions.get(&slot).is_some_and(|session| {
            control_allowed(session.granted, session.phase) && session.target == self.node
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
    pub fn acl_change(&self, access: &Access) {
        let current = access.snapshot();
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

    pub fn close_peer(&self, peer: &PublicKey) {
        close_peer(&mut self.inner.lock(), peer);
    }

    pub fn connection(&self, slot: u32) -> Option<ConnView> {
        self.inner.lock().conns.get(&slot).map(|conn| ConnView {
            slot,
            peer: conn.peer,
            gate: conn.gate,
            open: conn.open,
        })
    }

    pub fn connections(&self) -> Vec<ConnView> {
        self.inner
            .lock()
            .conns
            .iter()
            .map(|(slot, conn)| ConnView {
                slot: *slot,
                peer: conn.peer,
                gate: conn.gate,
                open: conn.open,
            })
            .collect()
    }

    pub fn streams(&self) -> Vec<StreamView> {
        self.inner
            .lock()
            .streams
            .iter()
            .map(|(slot, stream)| StreamView {
                slot: *slot,
                conn: stream.conn,
                peer: stream.peer,
                cap: stream.cap,
                target: stream.target,
                phase: stream.phase,
                granted: stream.granted,
            })
            .collect()
    }

    pub fn sessions(&self) -> Vec<SessionView> {
        self.inner
            .lock()
            .sessions
            .iter()
            .map(|(slot, session)| SessionView {
                slot: *slot,
                peer: session.peer,
                cap: session.cap,
                target: session.target,
                phase: session.phase,
                granted: session.granted,
                sealed: session.sealed,
                boundary: session.boundary,
            })
            .collect()
    }

    pub fn rate_entries(&self) -> Vec<(u32, u64)> {
        self.inner
            .lock()
            .rate
            .iter()
            .filter(|(_, value)| **value != 0)
            .map(|(peer, value)| (*peer, *value))
            .collect()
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

fn close_peer(inner: &mut Inner, peer: &PublicKey) {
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

/// Runtime authority state. ACL mutations go through [`Access`]; connection and
/// stream/session transitions go through [`Lifecycle`]. Production services
/// hold `Arc<Authority>` and drive this object directly.
pub struct Authority {
    access: Access,
    directory: Option<PathBuf>,
    node: PublicKey,
    lifecycle: Lifecycle,
}

impl Authority {
    pub fn new(directory: &Path, node: PublicKey, seeds: BTreeSet<PublicKey>) -> Result<Self> {
        let access = Access::load(directory, node, seeds)?;
        Ok(Self {
            directory: Some(directory.to_owned()),
            node,
            lifecycle: Lifecycle::new(node),
            access,
        })
    }

    /// Wrap an existing ACL handle. Used by embedders and tests whose ACL may
    /// be in-memory; `restart` is unavailable without a backing directory.
    pub fn from_access(access: Access) -> Self {
        let node = access.snapshot().node();
        Self {
            access,
            directory: None,
            node,
            lifecycle: Lifecycle::new(node),
        }
    }

    pub fn access(&self) -> &Access {
        &self.access
    }

    pub fn lifecycle(&self) -> &Lifecycle {
        &self.lifecycle
    }

    pub fn node(&self) -> PublicKey {
        self.node
    }

    fn trace(&self) -> AuthorityTrace {
        self.access.authority_trace()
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
        let Some(directory) = self.directory.as_deref() else {
            bail!("authority has no backing directory");
        };
        let seeds = self.access.snapshot().seeds().clone();
        self.access = Access::load(directory, self.node, seeds)?;
        let mut inner = self.lifecycle.inner.lock();
        inner.conns.clear();
        inner.streams.clear();
        inner.sessions.clear();
        // The model preserves `rate` across restart; only the ACL and live
        // lifecycle state are reloaded.
        Ok(())
    }

    pub fn connect(&self, slot: u32, peer: PublicKey, gate: Option<Capability>) -> bool {
        let accepted = self.lifecycle.connect(&self.access, slot, peer, gate);
        self.trace().record(AuthorityEvent::Connect {
            slot,
            peer: *peer.as_bytes(),
            gate,
            accepted,
        });
        accepted
    }

    /// Accept a connection with a fresh lifecycle slot and return the watcher
    /// guard. Services spawn the guard on the transport connection.
    pub fn authorize_connection(
        self: &Arc<Self>,
        peer: &PublicKey,
        gate: Option<Capability>,
    ) -> Option<AuthorizedConnection> {
        let access = self.access.authorize_connection(peer, gate)?;
        let slot = self.lifecycle.open_connection(&self.access, *peer, gate)?;
        self.trace().record(AuthorityEvent::Connect {
            slot,
            peer: *peer.as_bytes(),
            gate,
            accepted: true,
        });
        Some(AuthorizedConnection {
            lease: ConnectionLease {
                authority: Arc::clone(self),
                slot,
            },
            access,
        })
    }

    pub fn disconnect(&self, slot: u32) -> bool {
        let accepted = self.lifecycle.disconnect(slot);
        if accepted {
            self.trace().record(AuthorityEvent::Disconnect { slot });
        }
        accepted
    }

    pub fn open_stream(&self, slot: u32, conn: u32, cap: Capability, target: &PublicKey) -> bool {
        let accepted = self
            .lifecycle
            .open_stream(&self.access, slot, conn, cap, target);
        self.trace().record(AuthorityEvent::OpenStream {
            slot,
            conn,
            cap,
            target: *target.as_bytes(),
            accepted,
        });
        accepted
    }

    /// Allocate and open a stream; the returned lease cancels it on drop.
    pub fn begin_stream(
        self: &Arc<Self>,
        conn: u32,
        cap: Capability,
        target: &PublicKey,
    ) -> Option<StreamLease> {
        let (slot, accepted) = self.lifecycle.begin_stream(&self.access, conn, cap, target);
        self.trace().record(AuthorityEvent::OpenStream {
            slot,
            conn,
            cap,
            target: *target.as_bytes(),
            accepted,
        });
        accepted.then(|| StreamLease {
            authority: Arc::clone(self),
            slot,
        })
    }

    pub fn start_stream(&self, slot: u32) -> bool {
        let accepted = self.lifecycle.start_stream(&self.access, slot);
        self.trace()
            .record(AuthorityEvent::StartStream { slot, accepted });
        accepted
    }

    pub fn effect_stream(&self, slot: u32) -> bool {
        let allowed = self.lifecycle.effect_stream(slot);
        self.trace()
            .record(AuthorityEvent::EffectStream { slot, allowed });
        allowed
    }

    /// End-of-stream cleanup. The model has no cancellation event: reached
    /// cancelled streams only through disconnect/revoke/aclChange, so this
    /// transition is a declared abstraction and is not traced; authorization
    /// evidence is the open/start/effect sequence.
    pub fn cancel_stream(&self, slot: u32) -> bool {
        self.lifecycle.cancel_stream(slot)
    }

    pub fn start_session(
        &self,
        slot: u32,
        peer: PublicKey,
        cap: Capability,
        target: &PublicKey,
    ) -> bool {
        let accepted = self
            .lifecycle
            .start_session(&self.access, slot, peer, cap, target);
        self.trace().record(AuthorityEvent::StartSession {
            slot,
            peer: *peer.as_bytes(),
            cap,
            target: *target.as_bytes(),
            accepted,
        });
        accepted
    }

    /// Allocate and start a session; the returned lease cancels it on drop.
    pub fn begin_session(
        self: &Arc<Self>,
        peer: PublicKey,
        cap: Capability,
        target: &PublicKey,
    ) -> Option<SessionLease> {
        let (slot, accepted) = self
            .lifecycle
            .begin_session(&self.access, peer, cap, target);
        self.trace().record(AuthorityEvent::StartSession {
            slot,
            peer: *peer.as_bytes(),
            cap,
            target: *target.as_bytes(),
            accepted,
        });
        accepted.then(|| SessionLease {
            authority: Arc::clone(self),
            slot,
        })
    }

    pub fn effect_session(&self, slot: u32) -> bool {
        let allowed = self.lifecycle.effect_session(slot);
        self.trace()
            .record(AuthorityEvent::EffectSession { slot, allowed });
        allowed
    }

    pub fn control_session(&self, slot: u32) -> bool {
        let allowed = self.lifecycle.control_session(slot);
        self.trace()
            .record(AuthorityEvent::ControlSession { slot, allowed });
        allowed
    }

    pub fn cancel_session(&self, slot: u32) -> bool {
        let accepted = self.lifecycle.cancel_session(slot);
        if accepted {
            self.trace().record(AuthorityEvent::CancelSession { slot });
        }
        accepted
    }

    pub fn release_session(&self, slot: u32) -> bool {
        let accepted = self.lifecycle.release_session(slot);
        if accepted {
            self.trace().record(AuthorityEvent::ReleaseSession { slot });
        }
        accepted
    }

    pub fn acl_change(&self) {
        self.lifecycle.acl_change(&self.access);
    }

    pub fn close_peer(&self, peer: &PublicKey) {
        self.lifecycle.close_peer(peer);
    }

    pub fn describe(&self, peer: &PublicKey) -> bool {
        self.access.is_admitted(peer)
    }

    pub fn bump_rate(&self, peer: u32, records: u64) {
        self.lifecycle.bump_rate(peer, records);
    }

    pub fn tick(&self, peer: u32) {
        self.lifecycle.tick(peer);
    }

    pub fn rate(&self, peer: u32) -> u64 {
        self.lifecycle.rate(peer)
    }
}

/// Owned by the accepted connection, then by its watcher. Cancellation of
/// either before completion must also release the transport's slot.
struct ConnectionLease {
    authority: Arc<Authority>,
    slot: u32,
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        let mut inner = self.authority.lifecycle.inner.lock();
        let Some(conn) = inner.conns.remove(&self.slot) else {
            return;
        };
        for stream in inner.streams.values_mut() {
            if stream.conn == self.slot && stream.phase == StreamPhase::Open {
                stream.phase = StreamPhase::Cancelled;
            }
        }
        // The model's disconnect is peer-wide. Only the last transport's
        // departure represents that event; siblings retain their own watchers.
        if !inner.conns.values().any(|other| other.peer == conn.peer) {
            self.authority
                .trace()
                .record(AuthorityEvent::Disconnect { slot: self.slot });
        }
    }
}

/// A production connection guard: the real ACL watcher plus the lifecycle
/// slot it was accepted under.
pub struct AuthorizedConnection {
    lease: ConnectionLease,
    access: ConnectionAuthorization,
}

impl AuthorizedConnection {
    pub fn connection_id(&self) -> u32 {
        self.lease.slot
    }

    pub fn peer(&self) -> PublicKey {
        self.lease
            .authority
            .lifecycle
            .connection(self.lease.slot)
            .map_or(self.lease.authority.node, |conn| conn.peer)
    }

    /// Spawn the revocation watcher and close the lifecycle slot when the
    /// transport or authorization ends.
    pub fn spawn(
        self,
        tasks: &swactor_engine::TaskSpawner,
        connection: iroh::endpoint::Connection,
    ) {
        let lease = self.lease;
        self.access
            .spawn_with(tasks, connection, move || drop(lease));
    }
}

/// A stream's lifecycle slot. Dropping the lease cancels an open/active stream.
pub struct StreamLease {
    authority: Arc<Authority>,
    slot: u32,
}

impl StreamLease {
    pub fn stream_id(&self) -> u32 {
        self.slot
    }

    pub fn start(&self) -> bool {
        self.authority.start_stream(self.slot)
    }

    pub fn effect(&self) -> bool {
        self.authority.effect_stream(self.slot)
    }
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        self.authority
            .lifecycle
            .inner
            .lock()
            .streams
            .remove(&self.slot);
    }
}

/// A session's lifecycle slot. Dropping the lease cancels a live session.
pub struct SessionLease {
    authority: Arc<Authority>,
    slot: u32,
}

impl SessionLease {
    pub fn session_id(&self) -> u32 {
        self.slot
    }

    pub fn effect(&self) -> bool {
        self.authority.effect_session(self.slot)
    }

    pub fn control(&self) -> bool {
        self.authority.control_session(self.slot)
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        let mut inner = self.authority.lifecycle.inner.lock();
        if inner.sessions.remove(&self.slot).is_some_and(|session| {
            matches!(session.phase, SessionPhase::Fresh | SessionPhase::Live)
        }) {
            self.authority
                .trace()
                .record(AuthorityEvent::CancelSession { slot: self.slot });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_churn_preserves_sibling_streams_and_releases_leases() {
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let authority = Arc::new(Authority::from_access(Access::in_memory(
            node,
            [(peer, BTreeSet::from([Capability::Shell]))],
        )));
        let connection = authority.authorize_connection(&peer, None).unwrap();
        let slot = connection.connection_id();
        let mut active = Vec::new();
        for _ in 0..256 {
            let sibling = authority.authorize_connection(&peer, None).unwrap();
            let pending = authority
                .begin_stream(sibling.connection_id(), Capability::Shell, &node)
                .unwrap();
            let stream = authority
                .begin_stream(slot, Capability::Shell, &node)
                .unwrap();
            drop(sibling);
            assert!(!pending.start());
            assert!(stream.start());
            active.push(stream);
            assert!(
                authority
                    .begin_stream(slot, Capability::Copy, &node)
                    .is_none()
            );
            let session = authority
                .begin_session(peer, Capability::Shell, &node)
                .unwrap();
            assert!(session.control());
        }
        assert!(active.iter().all(StreamLease::effect));
        drop(active);
        drop(connection);
        assert!(authority.lifecycle().connections().is_empty());
        assert!(authority.lifecycle().streams().is_empty());
        assert!(authority.lifecycle().sessions().is_empty());
    }

    #[test]
    fn delayed_watcher_cannot_reauthorize_a_revoked_connection() {
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let caps = BTreeSet::from([Capability::Shell]);
        let authority = Arc::new(Authority::from_access(Access::in_memory(
            node,
            [(peer, caps.clone())],
        )));
        let old = authority.authorize_connection(&peer, None).unwrap();
        let pending = authority
            .begin_stream(old.connection_id(), Capability::Shell, &node)
            .unwrap();
        authority.access().revoke(peer, None).unwrap();
        authority.access().grant(peer, Some(caps), None).unwrap();
        let fresh = authority.authorize_connection(&peer, None).unwrap();
        assert!(!pending.start());
        assert!(
            authority
                .begin_stream(old.connection_id(), Capability::Shell, &node)
                .is_none()
        );
        drop(old);
        assert!(
            authority
                .begin_stream(fresh.connection_id(), Capability::Shell, &node)
                .unwrap()
                .start()
        );
    }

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
