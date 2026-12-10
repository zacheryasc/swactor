//! Self-signed, revisioned node advertisements. Records are hints: they never
//! authorize operations and never substitute for the local ACL.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

use crate::crypto::{Keypair, Signature, verify};
use crate::types::NodeId;

pub const RECORD_VERSION: u8 = 1;
pub const MAX_RECORDS: usize = 256;
pub const MAX_RECORD_BYTES: usize = 4096;
pub const MAX_LABEL: usize = 128;
pub const MAX_RELAY: usize = 256;
pub const MAX_ADDRS: usize = 8;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PeerRecord {
    pub version: u8,
    pub node: NodeId,
    pub revision: u64,
    pub relay_url: Option<String>,
    pub direct_addrs: Vec<SocketAddr>,
    pub label: Option<String>,
    pub issued_at_unix_ms: u64,
    pub signature: Signature,
}

#[derive(Serialize)]
struct Payload<'a> {
    version: u8,
    node: NodeId,
    revision: u64,
    relay_url: &'a Option<String>,
    direct_addrs: &'a [SocketAddr],
    label: &'a Option<String>,
    issued_at_unix_ms: u64,
}

impl PeerRecord {
    pub fn signed(
        keypair: &Keypair,
        revision: u64,
        relay_url: Option<String>,
        direct_addrs: Vec<SocketAddr>,
        label: Option<String>,
        issued_at_unix_ms: u64,
    ) -> Self {
        let payload = Payload {
            version: RECORD_VERSION,
            node: keypair.node_id(),
            revision,
            relay_url: &relay_url,
            direct_addrs: &direct_addrs,
            label: &label,
            issued_at_unix_ms,
        };
        let bytes = serde_json::to_vec(&payload).expect("peer record payload serializes");
        Self {
            version: RECORD_VERSION,
            node: keypair.node_id(),
            revision,
            relay_url,
            direct_addrs,
            label,
            issued_at_unix_ms,
            signature: keypair.sign(&bytes),
        }
    }

    pub fn verify(&self) -> bool {
        if self.version != RECORD_VERSION
            || self.revision == 0
            || self.direct_addrs.len() > MAX_ADDRS
            || self
                .label
                .as_deref()
                .is_some_and(|label| label.len() > MAX_LABEL)
            || self
                .relay_url
                .as_deref()
                .is_some_and(|relay| relay.len() > MAX_RELAY)
            || serde_json::to_vec(self).map_or(true, |bytes| bytes.len() > MAX_RECORD_BYTES)
        {
            return false;
        }
        let payload = Payload {
            version: self.version,
            node: self.node,
            revision: self.revision,
            relay_url: &self.relay_url,
            direct_addrs: &self.direct_addrs,
            label: &self.label,
            issued_at_unix_ms: self.issued_at_unix_ms,
        };
        let Ok(bytes) = serde_json::to_vec(&payload) else {
            return false;
        };
        verify(&self.node, &bytes, &self.signature)
    }

    fn wins_over(&self, current: &Self) -> bool {
        self.revision > current.revision
            || (self.revision == current.revision && self.signature.0 < current.signature.0)
    }
}

#[derive(Clone, Debug)]
pub struct PeerRecordStore {
    self_id: NodeId,
    records: BTreeMap<NodeId, PeerRecord>,
}

impl PeerRecordStore {
    pub fn new(self_id: NodeId, records: impl IntoIterator<Item = PeerRecord>) -> Self {
        let mut store = Self {
            self_id,
            records: BTreeMap::new(),
        };
        for record in records {
            store.merge(record);
        }
        store
    }

    pub fn records(&self) -> &BTreeMap<NodeId, PeerRecord> {
        &self.records
    }

    pub fn get(&self, node: &NodeId) -> Option<&PeerRecord> {
        self.records.get(node)
    }

    /// Merge one record. Invalid records never enter the store. Returns true
    /// only when the record became the new winner.
    pub fn merge(&mut self, record: PeerRecord) -> bool {
        if !record.verify() {
            return false;
        }
        match self.records.get(&record.node) {
            Some(current) if !record.wins_over(current) => false,
            _ => {
                self.records.insert(record.node, record);
                true
            }
        }
    }

    pub fn merge_batch(&mut self, records: Vec<PeerRecord>) -> Vec<PeerRecord> {
        let mut winners = Vec::new();
        for record in records {
            if self.merge(record.clone()) {
                winners.push(record);
            }
        }
        winners
    }

    pub fn self_record(&self) -> Option<&PeerRecord> {
        self.records.get(&self.self_id)
    }

    pub fn self_revision(&self) -> Option<u64> {
        self.self_record().map(|record| record.revision)
    }

    pub fn insert_local(&mut self, record: PeerRecord) -> bool {
        if record.node != self.self_id || !record.verify() {
            return false;
        }
        self.records.insert(self.self_id, record);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddr};

    #[test]
    fn signature_roundtrip_and_tamper_rejection() {
        let key = Keypair::generate();
        let record = PeerRecord::signed(
            &key,
            1,
            Some("https://relay.example/".to_owned()),
            vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 4433))],
            Some("laptop".to_owned()),
            1,
        );
        assert!(record.verify());
        let mut tampered = record.clone();
        tampered.revision = 2;
        assert!(!tampered.verify());
        let mut tampered = record;
        tampered.label = Some("other".to_owned());
        assert!(!tampered.verify());
    }

    #[test]
    fn higher_revision_wins_and_equal_revision_is_stable() {
        let a = Keypair::generate();
        let b = Keypair::generate();
        let peer = a.node_id();
        let first = PeerRecord::signed(&a, 1, None, vec![], Some("a".to_owned()), 1);
        let second = PeerRecord::signed(&a, 2, None, vec![], Some("b".to_owned()), 2);
        let mut store = PeerRecordStore::new(b.node_id(), [first.clone()]);
        assert!(store.merge(second.clone()));
        assert!(!store.merge(first));
        assert_eq!(store.get(&peer).unwrap().revision, 2);
        let tie = PeerRecord::signed(&a, 2, None, vec![], Some("c".to_owned()), 3);
        let winner = tie.signature.0 < second.signature.0;
        let changed = store.merge(tie);
        assert_eq!(changed, winner);
        assert_eq!(store.get(&peer).unwrap().revision, 2);
    }

    #[test]
    fn invalid_and_self_merges_are_rejected_for_local_insert() {
        let a = Keypair::generate();
        let b = Keypair::generate();
        let foreign = PeerRecord::signed(&a, 1, None, vec![], None, 1);
        let mut store = PeerRecordStore::new(b.node_id(), []);
        assert!(!store.insert_local(foreign.clone()));
        assert!(store.merge(foreign));
        let own = PeerRecord::signed(&b, 1, None, vec![], None, 1);
        assert!(store.insert_local(own));
    }
}
