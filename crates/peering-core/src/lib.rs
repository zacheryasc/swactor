//! Pure transition core for the finite peering authority abstraction.
//!
//! This crate is the Rust half of the bounded core-equivalence evidence. It is
//! a direct, I/O-free transcription of `AbsState.step` in
//! `apps/switchboard/verification/peering/Abstract.lean`; it owns no keys, no
//! locks, no filesystem, and no async runtime. `switchboard::authority` keeps
//! the production seam, and the BFS/corpus harnesses drive this core and the
//! production adapter against the same Lean-generated transition table.
//!
//! [`Lifecycle`] here is the finite `AbsState` of the Lean model, not
//! `switchboard::authority::Lifecycle` (the locked production seam over real
//! keys and `Access`). Core equivalence does not claim that the two are the
//! same object; it proves this pure transcription against the model's total
//! bounded table.
//!
//! Declared domain: peer slots are in `0..MAX_PEERS` and capability indices are
//! in `0..MAX_CAPS`. The Lean model uses unbounded `Nat` bitmasks; the table
//! generator refuses a bound outside this domain, and events that would need a
//! wider mask are rejected rather than silently truncated.
//!
//! Equivalence is bounded: the Lean generator enumerates every reachable state
//! of the declared finite abstraction and every event in its alphabet. Proving
//! every `(state, event)` row through this core is core equivalence over that
//! bounded abstraction, not production refinement; I/O, key custody, async
//! scheduling, and the production `Access` store remain outside it.

#![forbid(unsafe_code)]

/// Maximum number of peer slots representable by the `u64` admission masks.
pub const MAX_PEERS: u32 = 64;
/// Maximum number of capability indices representable by the `u32` cap masks.
pub const MAX_CAPS: u32 = 32;

pub const STREAM_OPEN: u32 = 0;
pub const STREAM_ACTIVE: u32 = 1;
pub const STREAM_CANCELLED: u32 = 2;
pub const STREAM_DONE: u32 = 3;

pub const SESSION_FRESH: u32 = 0;
pub const SESSION_LIVE: u32 = 1;
pub const SESSION_CLOSING: u32 = 2;
pub const SESSION_RELEASED: u32 = 3;
pub const SESSION_CANCELLED: u32 = 4;

/// One abstract connection slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Conn {
    pub peer: u32,
    /// `0` shell (ungated at accept), `1` telemetry, `2` machine.
    pub gate: u32,
    /// Capability mask observed when the connection was accepted.
    pub baseline: u32,
    pub is_open: bool,
}

/// One abstract stream slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stream {
    pub conn: u32,
    pub cap: u32,
    pub target_ok: bool,
    pub phase: u32,
    pub granted: bool,
}

/// One abstract session slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    pub peer: u32,
    pub cap: u32,
    pub phase: u32,
    pub granted: bool,
    pub sealed: bool,
    pub drained: bool,
}

/// The finite authority state. Index 0 is the local node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lifecycle {
    /// Per-peer capability bitmask; index 0 is the local node.
    pub peer_caps: Vec<u32>,
    /// Present (granted) peers.
    pub peer_present: u64,
    pub blocked: u64,
    pub seeds: u64,
    pub conns: Vec<Option<Conn>>,
    pub streams: Vec<Option<Stream>>,
    pub sessions: Vec<Option<Session>>,
}

/// One event in the bounded abstraction's alphabet. Field order matches the
/// Lean constructor so a parser can share one spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Grant(u32, u32),
    Revoke(u32, u32),
    Drop(u32),
    Restart,
    Connect(u32, u32, u32),
    Disconnect(u32),
    OpenStream(u32, u32, u32, bool),
    StartStream(u32),
    EffectStream(u32),
    StartSession(u32, u32, u32, bool),
    EffectSession(u32),
    ControlSession(u32),
    CancelSession(u32),
    ReleaseSession(u32),
    AclChange,
}

fn peer_bit(peer: u32) -> Option<u64> {
    (peer < MAX_PEERS).then(|| 1u64 << peer)
}

fn cap_bit(cap: u32) -> Option<u32> {
    (cap < MAX_CAPS).then(|| 1u32 << cap)
}

fn has_bit(mask: u64, bit: u64) -> bool {
    mask & bit != 0
}

impl Lifecycle {
    /// Empty state with the declared slot counts. Lean's `AbsState.empty`
    /// uses the same `sessions` bound for stream and session slots; callers
    /// that mirror it pass equal values.
    pub fn empty(peers: usize, conns: usize, streams: usize, sessions: usize) -> Self {
        Self {
            peer_caps: vec![0; peers],
            peer_present: 0,
            blocked: 0,
            seeds: 0,
            conns: vec![None; conns],
            streams: vec![None; streams],
            sessions: vec![None; sessions],
        }
    }

    pub fn caps_at(&self, peer: u32) -> u32 {
        self.peer_caps.get(peer as usize).copied().unwrap_or(0)
    }

    /// `Acl.allows` / `AbsState.allows`: local node denied, presence required,
    /// blocked wins, exact capability bit required.
    pub fn allows(&self, peer: u32, cap: u32) -> bool {
        let (Some(peer_bit), Some(cap_bit)) = (peer_bit(peer), cap_bit(cap)) else {
            return false;
        };
        peer != 0
            && has_bit(self.peer_present, peer_bit)
            && !has_bit(self.blocked, peer_bit)
            && self.caps_at(peer) & cap_bit != 0
    }

    /// `AbsState.admitted`: transport/`Describe` admission only.
    pub fn admitted(&self, peer: u32) -> bool {
        let Some(peer_bit) = peer_bit(peer) else {
            return false;
        };
        peer != 0
            && !has_bit(self.blocked, peer_bit)
            && (has_bit(self.peer_present, peer_bit) || has_bit(self.seeds, peer_bit))
    }

    fn gate_allows(&self, conn: &Conn) -> bool {
        match conn.gate {
            0 => true,
            1 => self.allows(conn.peer, 2),
            2 => self.allows(conn.peer, 3),
            _ => false,
        }
    }

    fn baseline_allowed(&self, conn: &Conn) -> bool {
        conn.baseline & self.caps_at(conn.peer) == conn.baseline
    }

    /// `AbsState.refreshConns`: admission, accept gate, and every baseline
    /// capability must still be allowed; a survivor rebases its baseline.
    fn refresh_conns(&mut self) {
        let updates: Vec<Option<(bool, u32)>> = self
            .conns
            .iter()
            .map(|entry| {
                entry.map(|conn| {
                    let alive = conn.is_open
                        && self.admitted(conn.peer)
                        && self.gate_allows(&conn)
                        && self.baseline_allowed(&conn);
                    (
                        alive,
                        if alive {
                            self.caps_at(conn.peer)
                        } else {
                            conn.baseline
                        },
                    )
                })
            })
            .collect();
        for (entry, update) in self.conns.iter_mut().zip(updates) {
            if let Some(conn) = entry {
                let (alive, baseline) = update.expect("update for occupied connection slot");
                conn.is_open = alive;
                conn.baseline = baseline;
            }
        }
    }

    /// `AbsState.cancelOpenStreams`: any stream whose owning connection is
    /// absent or closed is cancelled, regardless of its phase.
    fn cancel_open_streams(&mut self) {
        let conns = &self.conns;
        for stream in self.streams.iter_mut().flatten() {
            let open = conns
                .get(stream.conn as usize)
                .and_then(Option::as_ref)
                .is_some_and(|conn| conn.is_open);
            if !open {
                stream.phase = STREAM_CANCELLED;
            }
        }
    }

    /// `AbsState.revokePeer`: close the peer's connections and cancel only
    /// still-open streams; an active effect may finish.
    fn revoke_peer(&mut self, peer: u32) {
        let owners: Vec<Option<u32>> = self
            .conns
            .iter()
            .map(|entry| entry.map(|conn| conn.peer))
            .collect();
        for conn in self.conns.iter_mut().flatten() {
            if conn.peer == peer {
                conn.is_open = false;
            }
        }
        for stream in self.streams.iter_mut().flatten() {
            if stream.phase == STREAM_OPEN
                && owners.get(stream.conn as usize).copied().flatten() == Some(peer)
            {
                stream.phase = STREAM_CANCELLED;
            }
        }
    }

    /// The executable transition. `None` is denied or illegal, matching
    /// `AbsState.step`.
    pub fn step(&self, event: Event) -> Option<Self> {
        match event {
            Event::Grant(peer, mask) => {
                peer_bit(peer)?;
                if peer == 0 || peer as usize >= self.peer_caps.len() {
                    return None;
                }
                let bit = peer_bit(peer)?;
                let mut next = self.clone();
                next.peer_caps[peer as usize] = mask;
                next.peer_present |= bit;
                next.blocked &= !bit;
                next.refresh_conns();
                next.cancel_open_streams();
                Some(next)
            }
            Event::Revoke(peer, cap) => {
                peer_bit(peer)?;
                cap_bit(cap)?;
                if peer == 0 || peer as usize >= self.peer_caps.len() {
                    return None;
                }
                let mut next = self.clone();
                next.peer_caps[peer as usize] &= !cap_bit(cap)?;
                next.revoke_peer(peer);
                Some(next)
            }
            Event::Drop(peer) => {
                peer_bit(peer)?;
                if peer == 0 || peer as usize >= self.peer_caps.len() {
                    return None;
                }
                let bit = peer_bit(peer)?;
                let mut next = self.clone();
                next.peer_caps[peer as usize] = 0;
                next.peer_present &= !bit;
                next.blocked |= bit;
                next.revoke_peer(peer);
                Some(next)
            }
            Event::Restart => {
                let mut next = self.clone();
                next.conns.iter_mut().for_each(|entry| *entry = None);
                next.streams.iter_mut().for_each(|entry| *entry = None);
                next.sessions.iter_mut().for_each(|entry| *entry = None);
                Some(next)
            }
            Event::Connect(slot, peer, gate) => {
                peer_bit(peer)?;
                let slot = slot as usize;
                if slot >= self.conns.len() || self.conns[slot].is_some() {
                    return None;
                }
                if !self.admitted(peer) {
                    return None;
                }
                if gate == 1 && !self.allows(peer, 2) {
                    return None;
                }
                if gate == 2 && !self.allows(peer, 3) {
                    return None;
                }
                let mut next = self.clone();
                next.conns[slot] = Some(Conn {
                    peer,
                    gate,
                    baseline: self.caps_at(peer),
                    is_open: true,
                });
                Some(next)
            }
            Event::Disconnect(slot) => {
                let slot = slot as usize;
                let conn = self.conns.get(slot).copied().flatten()?;
                let mut next = self.clone();
                if let Some(entry) = next.conns[slot].as_mut() {
                    entry.is_open = false;
                }
                next.revoke_peer(conn.peer);
                Some(next)
            }
            Event::OpenStream(slot, conn_slot, cap, target_ok) => {
                let slot = slot as usize;
                if slot >= self.streams.len() || self.streams[slot].is_some() || cap >= 2 {
                    return None;
                }
                let conn = self
                    .conns
                    .get(conn_slot as usize)
                    .and_then(Option::as_ref)?;
                if !conn.is_open
                    || !target_ok
                    || !self.allows(conn.peer, cap)
                    || !self.admitted(conn.peer)
                {
                    return None;
                }
                let mut next = self.clone();
                next.streams[slot] = Some(Stream {
                    conn: conn_slot,
                    cap,
                    target_ok,
                    phase: STREAM_OPEN,
                    granted: false,
                });
                Some(next)
            }
            Event::StartStream(slot) => {
                let slot = slot as usize;
                let stream = self.streams.get(slot).copied().flatten()?;
                let conn = self
                    .conns
                    .get(stream.conn as usize)
                    .and_then(Option::as_ref)?;
                if stream.phase != STREAM_OPEN
                    || !stream.target_ok
                    || !conn.is_open
                    || !self.allows(conn.peer, stream.cap)
                {
                    return None;
                }
                let mut next = self.clone();
                if let Some(entry) = next.streams[slot].as_mut() {
                    entry.phase = STREAM_ACTIVE;
                    entry.granted = true;
                }
                Some(next)
            }
            Event::EffectStream(slot) => self
                .streams
                .get(slot as usize)
                .copied()
                .flatten()
                .filter(|stream| {
                    stream.phase == STREAM_ACTIVE && stream.granted && stream.target_ok
                })
                .map(|_| self.clone()),
            Event::StartSession(slot, peer, cap, target_ok) => {
                let slot = slot as usize;
                if slot >= self.sessions.len() || self.sessions[slot].is_some() {
                    return None;
                }
                if !target_ok || cap != 0 || !self.allows(peer, cap) {
                    return None;
                }
                let mut next = self.clone();
                next.sessions[slot] = Some(Session {
                    peer,
                    cap,
                    phase: SESSION_LIVE,
                    granted: true,
                    sealed: false,
                    drained: false,
                });
                Some(next)
            }
            Event::EffectSession(slot) => self
                .sessions
                .get(slot as usize)
                .copied()
                .flatten()
                .filter(|session| session.phase == SESSION_LIVE && session.granted)
                .map(|_| self.clone()),
            Event::ControlSession(slot) => self
                .sessions
                .get(slot as usize)
                .copied()
                .flatten()
                .filter(|session| session.phase == SESSION_LIVE && session.granted)
                .map(|_| self.clone()),
            Event::CancelSession(slot) => {
                let slot = slot as usize;
                let session = self.sessions.get(slot).copied().flatten()?;
                if session.phase != SESSION_FRESH && session.phase != SESSION_LIVE {
                    return None;
                }
                let mut next = self.clone();
                if let Some(entry) = next.sessions[slot].as_mut() {
                    entry.phase = SESSION_CANCELLED;
                }
                Some(next)
            }
            Event::ReleaseSession(slot) => {
                let slot = slot as usize;
                let session = self.sessions.get(slot).copied().flatten()?;
                if session.phase != SESSION_CLOSING || !session.sealed {
                    return None;
                }
                let mut next = self.clone();
                if let Some(entry) = next.sessions[slot].as_mut() {
                    entry.phase = SESSION_RELEASED;
                }
                Some(next)
            }
            Event::AclChange => {
                let mut next = self.clone();
                next.refresh_conns();
                next.cancel_open_streams();
                Some(next)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn granted(mask: u32) -> Lifecycle {
        Lifecycle::empty(2, 1, 1, 1)
            .step(Event::Grant(1, mask))
            .expect("grant")
    }

    #[test]
    fn effect_requires_a_started_stream() {
        let base = granted(1);
        let opened = base
            .step(Event::Connect(0, 1, 0))
            .and_then(|state| state.step(Event::OpenStream(0, 0, 0, true)))
            .expect("open stream");
        assert!(opened.step(Event::EffectStream(0)).is_none());
        let started = opened.step(Event::StartStream(0)).expect("start stream");
        assert!(started.step(Event::EffectStream(0)).is_some());
    }

    #[test]
    fn acl_change_closes_and_keeps_the_old_baseline() {
        let base = granted(5);
        let connected = base.step(Event::Connect(0, 1, 1)).expect("telemetry gate");
        let narrowed = connected.step(Event::Grant(1, 1)).expect("grant");
        assert!(!narrowed.conns[0].expect("connection").is_open);
        assert_eq!(
            narrowed.conns[0].expect("connection").baseline,
            5,
            "a closed connection keeps its old baseline"
        );
    }

    #[test]
    fn revoke_closes_the_peer_and_cancels_only_open_streams() {
        let base = granted(1);
        let connected = base.step(Event::Connect(0, 1, 0)).expect("connect");
        let opened = connected
            .step(Event::OpenStream(0, 0, 0, true))
            .expect("open");
        let active = opened.step(Event::StartStream(0)).expect("start");
        let revoked = active.step(Event::Revoke(1, 0)).expect("revoke");
        assert!(!revoked.conns[0].expect("connection").is_open);
        assert_eq!(
            revoked.streams[0].expect("stream").phase,
            STREAM_ACTIVE,
            "an in-flight effect survives revocation"
        );
        let refreshed = revoked.step(Event::AclChange).expect("aclChange");
        assert_eq!(
            refreshed.streams[0].expect("stream").phase,
            STREAM_CANCELLED,
            "the watcher cancels a stream on a closed connection"
        );
    }

    #[test]
    fn release_requires_a_closing_sealed_session() {
        let session = granted(1)
            .step(Event::StartSession(0, 1, 0, true))
            .expect("session");
        assert!(session.step(Event::ReleaseSession(0)).is_none());
        let cancelled = session.step(Event::CancelSession(0)).expect("cancel");
        assert!(cancelled.step(Event::ReleaseSession(0)).is_none());
        let mut closing = session.clone();
        closing.sessions[0].as_mut().expect("session").phase = SESSION_CLOSING;
        assert!(closing.step(Event::ReleaseSession(0)).is_none());
        closing.sessions[0].as_mut().expect("session").sealed = true;
        let released = closing.step(Event::ReleaseSession(0)).expect("release");
        assert_eq!(
            released.sessions[0].expect("session").phase,
            SESSION_RELEASED
        );
    }

    #[test]
    fn self_and_out_of_domain_events_are_denied() {
        let base = Lifecycle::empty(2, 1, 1, 1);
        assert!(base.step(Event::Grant(0, 1)).is_none());
        assert!(base.step(Event::Grant(MAX_PEERS, 1)).is_none());
        assert!(base.step(Event::Revoke(1, MAX_CAPS)).is_none());
        assert!(!base.allows(0, 0));
        assert!(!base.admitted(0));
    }
}
