//! Signed peer-record dissemination. Snapshots are sent on peer establishment;
//! winning local or merged records are announced immediately. Records are hints:
//! they never authorize operations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use swactor::actor::ActorInterface;
use swactor::runtime::Ctx;

use crate::messages::PeerRecordGossip;
use crate::peer_record::{MAX_RECORDS, PeerRecord, PeerRecordStore};
use crate::swim::actor::{MembershipChanged, PeerDirectory};
use crate::types::{MemberState, NodeId};

pub type PeerMapView = Arc<RwLock<BTreeMap<NodeId, PeerRecord>>>;
pub type PeerMapNotify = Arc<dyn Fn() + Send + Sync>;
/// Re-sign this node's current local fields at the requested revision. Used
/// when a peer replays a higher-revision self record after local state loss.
pub type PeerMapResign = Arc<dyn Fn(u64) -> Option<PeerRecord> + Send + Sync>;

const BATCH: usize = 16;
const MAX_GOSSIP_RECORDS: usize = 64;
const PEER_RECORD_RATE: u32 = 64;
const MAX_SNAPSHOT_BYTES: usize = 64 * 1024;

/// Self-revision evidence is taken only from signature-verified records.
fn observed_self_revision(records: &[PeerRecord], self_id: NodeId) -> Option<u64> {
    records
        .iter()
        .filter(|record| record.node == self_id && record.verify())
        .map(|record| record.revision)
        .max()
}

/// A snapshot must fit the decoded record and byte ceilings before any merge.
fn snapshot_fits(records: &[PeerRecord]) -> bool {
    records.len() <= MAX_RECORDS
        && serde_json::to_vec(records).is_ok_and(|bytes| bytes.len() <= MAX_SNAPSHOT_BYTES)
}

#[derive(Clone)]
pub enum PeerRecordIn {
    /// Connection-driven membership observation. Only Alive/Dead matter.
    Membership(MembershipChanged),
    /// Local control: install this node's freshly signed record.
    SetLocal(PeerRecord),
    /// Network: a snapshot or announcement from `from`.
    Gossip(PeerRecordGossip),
    /// Local control: send the full map to a newly established peer.
    SyncTo { peer: NodeId },
}

pub struct PeerRecordActor {
    self_id: NodeId,
    store: PeerRecordStore,
    view: PeerMapView,
    notify: PeerMapNotify,
    resign: PeerMapResign,
    peers: Arc<dyn PeerDirectory>,
    alive: BTreeSet<NodeId>,
    rate: BTreeMap<NodeId, (Instant, u32)>,
    snapshots: BTreeMap<NodeId, Instant>,
    global: (Instant, u32),
}

impl PeerRecordActor {
    pub fn new(
        self_id: NodeId,
        self_record: PeerRecord,
        records: impl IntoIterator<Item = PeerRecord>,
        view: PeerMapView,
        notify: PeerMapNotify,
        resign: PeerMapResign,
        peers: Arc<dyn PeerDirectory>,
    ) -> Self {
        let mut store = PeerRecordStore::new(self_id, records);
        store.insert_local(self_record);
        Self {
            self_id,
            store,
            view,
            notify,
            resign,
            peers,
            alive: BTreeSet::new(),
            rate: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            global: (Instant::now(), 0),
        }
    }

    fn publish(&self) {
        let mut view = self.view.write();
        view.clear();
        view.extend(
            self.store
                .records()
                .iter()
                .map(|(node, record)| (*node, record.clone())),
        );
        drop(view);
        (self.notify)();
    }

    fn send(&self, ctx: &Ctx<'_>, peer: NodeId, records: Vec<PeerRecord>, snapshot: bool) {
        if records.is_empty() {
            return;
        }
        let Some(address) = self.peers.resolve(&peer) else {
            return;
        };
        let _ = ctx.send(
            address,
            PeerRecordIn::Gossip(PeerRecordGossip {
                from: self.self_id,
                records,
                snapshot,
            }),
        );
    }

    fn announce(&self, ctx: &Ctx<'_>, winners: Vec<PeerRecord>, except: Option<NodeId>) {
        if winners.is_empty() {
            return;
        }
        for peer in self.alive.iter().copied() {
            if peer == self.self_id || Some(peer) == except {
                continue;
            }
            for batch in winners.chunks(BATCH) {
                self.send(ctx, peer, batch.to_vec(), false);
            }
        }
    }

    fn sync_to(&self, ctx: &Ctx<'_>, peer: NodeId) {
        if !self.alive.contains(&peer) || peer == self.self_id {
            return;
        }
        let records: Vec<_> = self.store.records().values().cloned().collect();
        for batch in records.chunks(BATCH) {
            self.send(ctx, peer, batch.to_vec(), true);
        }
    }

    /// Per-sender budget for announcements. The caller must also pass the
    /// actor-wide budget, which a spoofed `from` cannot reset.
    fn global_limited(&mut self, count: usize) -> bool {
        let now = Instant::now();
        if now.duration_since(self.global.0) >= Duration::from_secs(1) {
            self.global = (now, 0);
        }
        self.global.1 = self.global.1.saturating_add(count as u32);
        self.global.1 <= PEER_RECORD_RATE
    }

    /// At most one snapshot per second per claimed sender, independent of the
    /// announcement budget. A snapshot is also bounded by record count and
    /// encoded size below.
    fn snapshot_limited(&mut self, from: NodeId) -> bool {
        let now = Instant::now();
        match self.snapshots.get(&from) {
            Some(previous) if now.duration_since(*previous) < Duration::from_secs(1) => false,
            _ => {
                self.snapshots.insert(from, now);
                true
            }
        }
    }

    fn limited(&mut self, from: NodeId, count: usize) -> bool {
        if count > MAX_GOSSIP_RECORDS {
            return false;
        }
        let now = Instant::now();
        let entry = self.rate.entry(from).or_insert((now, 0));
        if now.duration_since(entry.0) >= Duration::from_secs(1) {
            *entry = (now, 0);
        }
        entry.1 = entry.1.saturating_add(count as u32);
        entry.1 <= PEER_RECORD_RATE
    }
}

impl ActorInterface for PeerRecordActor {
    type Incoming = PeerRecordIn;
    type Response = ();

    fn on_start(&mut self, _ctx: &Ctx<'_>) {
        self.publish();
    }

    fn handle(&mut self, ctx: &Ctx<'_>, message: PeerRecordIn) {
        match message {
            PeerRecordIn::Membership(change) => match change.state {
                MemberState::Alive => {
                    if change.node_id != self.self_id && self.alive.insert(change.node_id) {
                        self.sync_to(ctx, change.node_id);
                    }
                }
                MemberState::Dead => {
                    self.alive.remove(&change.node_id);
                }
                MemberState::Suspect => {}
            },
            PeerRecordIn::SetLocal(record) => {
                if record.node != self.self_id || !record.verify() {
                    return;
                }
                if self.store.insert_local(record.clone()) {
                    self.publish();
                    self.announce(ctx, vec![record], None);
                }
            }
            PeerRecordIn::Gossip(gossip) => {
                if gossip.from == self.self_id {
                    return;
                }
                if gossip.snapshot {
                    if !snapshot_fits(&gossip.records) || !self.snapshot_limited(gossip.from) {
                        return;
                    }
                } else if !self.limited(gossip.from, gossip.records.len())
                    || !self.global_limited(gossip.records.len())
                {
                    return;
                }
                let observed_self = observed_self_revision(&gossip.records, self.self_id);
                if observed_self.is_some_and(|revision| {
                    self.store
                        .self_revision()
                        .is_none_or(|current| revision >= current)
                }) && let Some(revision) = observed_self
                    && let Some(refreshed) = (self.resign)(revision.saturating_add(1))
                    && self.store.insert_local(refreshed.clone())
                {
                    self.publish();
                    self.announce(ctx, vec![refreshed], None);
                }
                let records = gossip
                    .records
                    .into_iter()
                    .filter(|record| record.node != self.self_id)
                    .collect();
                let winners = self.store.merge_batch(records);
                if !winners.is_empty() {
                    self.publish();
                    self.announce(ctx, winners, Some(gossip.from));
                }
            }
            PeerRecordIn::SyncTo { peer } => self.sync_to(ctx, peer),
        }
    }
}

/// Read-only access to the converged map for the application.
#[derive(Clone, Default)]
pub struct PeerMap {
    view: PeerMapView,
}

impl PeerMap {
    pub fn new(view: PeerMapView) -> Self {
        Self { view }
    }

    pub fn records(&self) -> BTreeMap<NodeId, PeerRecord> {
        self.view.read().clone()
    }

    pub fn get(&self, node: &NodeId) -> Option<PeerRecord> {
        self.view.read().get(node).cloned()
    }

    pub fn len(&self) -> usize {
        self.view.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn cap_ok(&self) -> bool {
        self.len() <= MAX_RECORDS
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::Keypair;
    use std::net::{Ipv4Addr, SocketAddr};

    #[test]
    fn invalid_self_records_do_not_drive_resigning() {
        let self_key = Keypair::generate();
        let peer_key = Keypair::generate();
        let own = PeerRecord::signed(&self_key, 3, None, vec![], None, 1);
        let mut forged = PeerRecord::signed(&peer_key, 1, None, vec![], None, 1);
        forged.node = self_key.node_id();
        forged.revision = 10_000;
        assert!(!forged.verify());
        assert_eq!(
            observed_self_revision(&[forged, own.clone()], self_key.node_id()),
            Some(3)
        );
    }

    #[test]
    fn snapshot_byte_and_record_ceilings_are_enforced() {
        let key = Keypair::generate();
        let record = PeerRecord::signed(
            &key,
            1,
            None,
            vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 4433))],
            Some("x".repeat(128)),
            1,
        );
        assert!(snapshot_fits(&vec![record.clone(); MAX_RECORDS / 8]));
        let oversized = vec![record; MAX_RECORDS * 2];
        assert!(!snapshot_fits(&oversized));
    }

    struct NoPeers;

    impl PeerDirectory for NoPeers {
        fn resolve(&self, _: &NodeId) -> Option<swactor::actor::ActorAddress> {
            None
        }
    }

    fn budget_actor() -> PeerRecordActor {
        let key = Keypair::generate();
        PeerRecordActor::new(
            key.node_id(),
            PeerRecord::signed(&key, 1, None, vec![], None, 1),
            [],
            Arc::new(RwLock::new(BTreeMap::new())),
            Arc::new(|| {}),
            Arc::new(|_| None),
            Arc::new(NoPeers),
        )
    }

    #[test]
    fn spoofed_senders_share_one_actor_wide_gossip_budget() {
        let mut actor = budget_actor();
        // Reset the window so both calls are compared inside one second.
        actor.global = (Instant::now(), 0);
        assert!(actor.global_limited(40));
        assert!(
            !actor.global_limited(40),
            "a second claimed sender must not reset the actor-wide budget"
        );
        assert!(!actor.global_limited(1));
    }

    #[test]
    fn per_sender_and_batch_ceilings_are_enforced() {
        let mut actor = budget_actor();
        let sender = NodeId([7; 32]);
        assert!(!actor.limited(sender, MAX_GOSSIP_RECORDS + 1));
        assert!(actor.limited(sender, MAX_GOSSIP_RECORDS));
        assert!(!actor.limited(sender, 1));
    }
}
