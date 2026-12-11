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

    /// Signature bytes as a decimal integer. This is the model's full
    /// equal-revision tie-break key.
    pub fn tie_decimal(&self) -> String {
        let mut digits: Vec<u8> = vec![0];
        for byte in self.signature.0 {
            let mut carry = u32::from(byte);
            for digit in digits.iter_mut() {
                let value = u32::from(*digit) * 256 + carry;
                *digit = (value % 10) as u8;
                carry = value / 10;
            }
            while carry > 0 {
                digits.push((carry % 10) as u8);
                carry /= 10;
            }
        }
        if digits.iter().all(|digit| *digit == 0) {
            return "0".to_owned();
        }
        digits
            .iter()
            .rev()
            .map(|digit| char::from(b'0' + *digit))
            .collect()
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
        if !self.records.contains_key(&record.node) && self.records.len() >= MAX_RECORDS {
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

    /// Install the local record only when it advances the revision. A local
    /// restart or a stale `SetLocal` cannot regress the self revision.
    pub fn insert_local(&mut self, record: PeerRecord) -> bool {
        if record.node != self.self_id || !record.verify() {
            return false;
        }
        match self.records.get(&self.self_id) {
            Some(current) if record.revision <= current.revision => false,
            _ => {
                if !self.records.contains_key(&self.self_id)
                    && self.records.len() >= MAX_RECORDS
                    && let Some(victim) = self.records.keys().next().copied()
                {
                    // Reserve the self record deterministically by evicting the
                    // lowest node ID; the map ceiling still holds.
                    self.records.remove(&victim);
                }
                self.records.insert(self.self_id, record);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::net::{Ipv4Addr, SocketAddr};

    #[test]
    fn tie_decimal_spells_the_512_bit_signature() {
        let key = Keypair::generate();
        let mut record = PeerRecord::signed(&key, 1, None, Vec::new(), None, 1);
        record.signature = Signature([0; 64]);
        assert_eq!(record.tie_decimal(), "0");
        record.signature.0[63] = 1;
        assert_eq!(record.tie_decimal(), "1");
        record.signature = Signature([0xFF; 64]);
        assert_eq!(
            record.tie_decimal(),
            "13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095"
        );
    }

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

    fn signed_unchecked(
        key: &Keypair,
        version: u8,
        revision: u64,
        relay_url: Option<String>,
        direct_addrs: Vec<SocketAddr>,
        label: Option<String>,
    ) -> PeerRecord {
        let payload = Payload {
            version,
            node: key.node_id(),
            revision,
            relay_url: &relay_url,
            direct_addrs: &direct_addrs,
            label: &label,
            issued_at_unix_ms: 1,
        };
        let bytes = serde_json::to_vec(&payload).expect("payload serializes");
        PeerRecord {
            version,
            node: key.node_id(),
            revision,
            relay_url,
            direct_addrs,
            label,
            issued_at_unix_ms: 1,
            signature: key.sign(&bytes),
        }
    }

    #[test]
    fn verify_rejects_each_bound_even_with_a_matching_signature() {
        let key = Keypair::generate();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 4433));
        let at_limit = [
            signed_unchecked(
                &key,
                RECORD_VERSION,
                1,
                None,
                vec![address; MAX_ADDRS],
                Some("l".repeat(MAX_LABEL)),
            ),
            signed_unchecked(
                &key,
                RECORD_VERSION,
                1,
                Some("r".repeat(MAX_RELAY)),
                vec![],
                None,
            ),
        ];
        for record in at_limit {
            assert!(record.verify());
        }
        let cases = [
            signed_unchecked(&key, RECORD_VERSION + 1, 1, None, vec![], None),
            signed_unchecked(&key, RECORD_VERSION, 0, None, vec![], None),
            signed_unchecked(
                &key,
                RECORD_VERSION,
                1,
                None,
                vec![address; MAX_ADDRS + 1],
                None,
            ),
            signed_unchecked(
                &key,
                RECORD_VERSION,
                1,
                None,
                vec![],
                Some("l".repeat(MAX_LABEL + 1)),
            ),
            signed_unchecked(
                &key,
                RECORD_VERSION,
                1,
                Some("r".repeat(MAX_RELAY + 1)),
                vec![],
                None,
            ),
        ];
        for record in cases {
            assert!(!record.verify());
        }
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
    fn equal_revision_with_a_larger_tie_loses() {
        let key = Keypair::generate();
        let peer = key.node_id();
        let current = PeerRecord::signed(&key, 2, None, vec![], Some("current".to_owned()), 2);
        let mut incoming = None;
        for index in 0..512 {
            let candidate =
                PeerRecord::signed(&key, 2, None, vec![], Some(format!("later-{index}")), 2);
            if candidate.signature.0 > current.signature.0 {
                incoming = Some(candidate);
                break;
            }
        }
        let incoming = incoming.expect("a larger equal-revision signature exists");
        let mut store = PeerRecordStore::new(key.node_id(), [current]);
        assert!(!store.merge(incoming));
        assert_eq!(
            store.get(&peer).expect("current record").label.as_deref(),
            Some("current")
        );
        let duplicate = store.get(&peer).expect("current record").clone();
        assert!(!store.merge(duplicate));
    }

    #[test]
    fn revision_dominates_the_tie_break_in_both_orders() {
        let key = Keypair::generate();
        let mut pair = None;
        for index in 0..512 {
            let lower =
                PeerRecord::signed(&key, 1, None, vec![], Some(format!("lower-{index}")), 1);
            let higher =
                PeerRecord::signed(&key, 2, None, vec![], Some(format!("higher-{index}")), 2);
            if lower.signature.0 < higher.signature.0 {
                pair = Some((lower, higher));
                break;
            }
        }
        let (lower, higher) = pair.expect("a lower-signature pair exists");
        let mut high_store = PeerRecordStore::new(key.node_id(), [higher.clone()]);
        assert!(!high_store.merge(lower.clone()));
        let mut low_store = PeerRecordStore::new(key.node_id(), [lower]);
        assert!(low_store.merge(higher));
    }

    #[test]
    fn store_caps_new_records_and_self_insert_is_monotone() {
        let self_key = Keypair::generate();
        let peer_key = Keypair::generate();
        let mut store = PeerRecordStore::new(self_key.node_id(), []);
        let own = PeerRecord::signed(&self_key, 2, None, vec![], None, 1);
        assert!(store.insert_local(own.clone()));
        let stale = PeerRecord::signed(&self_key, 1, None, vec![], None, 2);
        assert!(!store.insert_local(stale));
        assert_eq!(store.self_revision(), Some(2));
        for index in 0..MAX_RECORDS {
            let key = Keypair::from_bytes(&[(index as u8).wrapping_add(1); 32]);
            let record = PeerRecord::signed(&key, 1, None, vec![], None, 1);
            store.merge(record);
        }
        assert_eq!(store.records().len(), MAX_RECORDS);
        let extra = PeerRecord::signed(&peer_key, 1, None, vec![], None, 1);
        assert!(!store.merge(extra));
        assert_eq!(store.records().len(), MAX_RECORDS);

        // A full map still reserves the local self record.
        let mut full = PeerRecordStore::new(self_key.node_id(), []);
        for index in 0..MAX_RECORDS {
            let key = Keypair::from_bytes(&[(index as u8).wrapping_add(20); 32]);
            full.merge(PeerRecord::signed(&key, 1, None, vec![], None, 1));
        }
        assert_eq!(full.records().len(), MAX_RECORDS);
        assert!(full.insert_local(PeerRecord::signed(&self_key, 1, None, vec![], None, 1)));
        assert_eq!(full.records().len(), MAX_RECORDS);
        assert!(full.self_record().is_some());
    }

    proptest! {
        #[test]
        fn merge_order_is_revision_deterministic(first in 1u64..32, second in 1u64..32) {
            let key = Keypair::generate();
            let peer = key.node_id();
            let self_key = Keypair::generate();
            let left = PeerRecord::signed(&key, first, None, vec![], Some("left".into()), first);
            let right = PeerRecord::signed(&key, second, None, vec![], Some("right".into()), second);
            let mut a = PeerRecordStore::new(self_key.node_id(), []);
            let mut b = PeerRecordStore::new(self_key.node_id(), []);
            a.merge(left.clone());
            a.merge(right.clone());
            b.merge(right);
            b.merge(left);
            prop_assert_eq!(a.get(&peer).map(|record| record.revision), b.get(&peer).map(|record| record.revision));
            prop_assert_eq!(a.get(&peer).map(|record| record.revision), Some(first.max(second)));
        }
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
