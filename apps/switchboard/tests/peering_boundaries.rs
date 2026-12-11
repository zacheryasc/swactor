//! Ceiling and ceiling+1 cases from the peering boundary matrix.

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr};

use distribution::crypto::Keypair;
use distribution::peer_record::{
    MAX_ADDRS, MAX_LABEL as MAX_RECORD_LABEL, MAX_RECORD_BYTES, MAX_RECORDS, MAX_RELAY, PeerRecord,
    PeerRecordStore,
};
use distribution::types::NodeId;
use iroh::{PublicKey, SecretKey};
use switchboard::access::{Access, Capability, MAX_BLOCKED, MAX_LABEL, MAX_PEERS};

fn self_key() -> PublicKey {
    SecretKey::from_bytes(&[9u8; 32]).public()
}

fn key(index: u32) -> PublicKey {
    let mut bytes = [0u8; 32];
    bytes[..4].copy_from_slice(&index.to_le_bytes());
    bytes[31] = 0xbd;
    SecretKey::from_bytes(&bytes).public()
}

fn node(index: u32) -> NodeId {
    NodeId(*key(index).as_bytes())
}

fn keypair(index: u32) -> Keypair {
    let mut bytes = [0u8; 32];
    bytes[..4].copy_from_slice(&index.to_le_bytes());
    bytes[31] = 0xbd;
    Keypair::from_bytes(&bytes)
}

fn record(index: u32, revision: u64, label: Option<String>) -> PeerRecord {
    PeerRecord::signed(&keypair(index), revision, None, Vec::new(), label, revision)
}

fn caps(caps: &[Capability]) -> BTreeSet<Capability> {
    caps.iter().copied().collect()
}

#[test]
fn peer_ceiling_is_256() {
    let access = Access::in_memory(self_key(), []);
    for index in 1..=MAX_PEERS as u32 {
        access
            .grant(key(index), Some(caps(&[Capability::Shell])), None)
            .unwrap_or_else(|error| panic!("grant {index}: {error:#}"));
    }
    assert_eq!(access.snapshot().grants().len(), MAX_PEERS);
    assert!(
        access
            .grant(
                key(MAX_PEERS as u32 + 1),
                Some(caps(&[Capability::Shell])),
                None
            )
            .is_err(),
        "peer ceiling + 1 must be rejected"
    );
    assert!(
        access
            .grant(self_key(), Some(caps(&[Capability::Shell])), None)
            .is_err(),
        "self grant must be rejected"
    );
    access
        .grant(key(1), Some(caps(&[Capability::Copy])), None)
        .expect("replacing an existing peer does not consume the ceiling");
}

#[test]
fn blocked_ceiling_is_256() {
    let access = Access::in_memory(self_key(), []);
    for index in 1..=MAX_BLOCKED as u32 {
        access
            .drop_peer(key(index))
            .unwrap_or_else(|error| panic!("drop {index}: {error:#}"));
    }
    assert_eq!(access.snapshot().blocked().len(), MAX_BLOCKED);
    assert!(
        access.drop_peer(key(MAX_BLOCKED as u32 + 1)).is_err(),
        "blocked ceiling + 1 must be rejected"
    );
    assert!(
        access.drop_peer(self_key()).is_err(),
        "self drop must be rejected"
    );

    access
        .grant(key(1), Some(caps(&[Capability::Shell])), None)
        .expect("grant unblocks");
    assert!(!access.snapshot().blocked().contains(&key(1)));
}

#[test]
fn label_ceiling_is_128_and_rejects_control_bytes() {
    let access = Access::in_memory(self_key(), []);
    access
        .grant(
            key(1),
            Some(caps(&[Capability::Shell])),
            Some("x".repeat(MAX_LABEL)),
        )
        .expect("exact label ceiling");
    assert!(
        access
            .grant(
                key(1),
                Some(caps(&[Capability::Shell])),
                Some(String::new())
            )
            .is_err(),
        "empty label must be rejected"
    );
    assert!(
        access
            .grant(
                key(1),
                Some(caps(&[Capability::Shell])),
                Some("x".repeat(MAX_LABEL + 1))
            )
            .is_err(),
        "label ceiling + 1 must be rejected"
    );
    assert!(
        access
            .grant(
                key(1),
                Some(caps(&[Capability::Shell])),
                Some("bad\u{7}label".to_owned())
            )
            .is_err(),
        "control bytes must be rejected"
    );
}

#[test]
fn record_ceiling_is_256() {
    let mut store = PeerRecordStore::new(node(0), []);
    for index in 1..=MAX_RECORDS as u32 {
        assert!(store.merge(record(index, 1, None)), "merge {index}");
    }
    assert_eq!(store.records().len(), MAX_RECORDS);
    assert!(
        !store.merge(record(MAX_RECORDS as u32 + 1, 1, None)),
        "record ceiling + 1 must be rejected"
    );
    assert!(
        store.merge(record(1, 2, None)),
        "updating an existing node does not consume the ceiling"
    );
    assert_eq!(store.records().len(), MAX_RECORDS);
}

#[test]
fn record_field_ceilings_and_byte_bound() {
    let label = "x".repeat(MAX_RECORD_LABEL);
    let relay = "r".repeat(MAX_RELAY);
    let addrs: Vec<SocketAddr> = (0..MAX_ADDRS)
        .map(|index| SocketAddr::from((Ipv4Addr::LOCALHOST, 3000 + index as u16)))
        .collect();
    let maximal = PeerRecord::signed(&keypair(1), 1, Some(relay), addrs, Some(label), 1);
    assert!(maximal.verify(), "maximal field values are valid");
    let bytes = serde_json::to_vec(&maximal).expect("record serializes");
    assert!(
        bytes.len() <= MAX_RECORD_BYTES,
        "maximal field values stay within the byte ceiling"
    );

    let too_long_label = PeerRecord::signed(
        &keypair(2),
        1,
        None,
        Vec::new(),
        Some("x".repeat(MAX_RECORD_LABEL + 1)),
        1,
    );
    assert!(!too_long_label.verify(), "record label ceiling + 1");

    let too_long_relay = PeerRecord::signed(
        &keypair(3),
        1,
        Some("r".repeat(MAX_RELAY + 1)),
        Vec::new(),
        None,
        1,
    );
    assert!(!too_long_relay.verify(), "relay ceiling + 1");

    let mut too_many_addrs = PeerRecord::signed(&keypair(4), 1, None, Vec::new(), None, 1);
    too_many_addrs.direct_addrs = (0..=MAX_ADDRS)
        .map(|index| SocketAddr::from((Ipv4Addr::LOCALHOST, 4000 + index as u16)))
        .collect();
    assert!(!too_many_addrs.verify(), "address ceiling + 1");
}
