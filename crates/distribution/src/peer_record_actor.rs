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
                    if gossip.records.len() > MAX_RECORDS {
                        return;
                    }
                } else if !self.limited(gossip.from, gossip.records.len()) {
                    return;
                }
                let observed_self = gossip
                    .records
                    .iter()
                    .filter(|record| record.node == self.self_id)
                    .map(|record| record.revision)
                    .max();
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
