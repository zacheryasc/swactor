//! Byte-oriented fuzz drivers for the switchboard wire and state parsers.
//!
//! `admin` and `protocol` are binary modules, not library modules. They are
//! included here by path so the fuzz lane exercises the exact production
//! source without moving them into the library.

#![allow(dead_code)]

#[path = "../../src/admin.rs"]
pub mod admin;
#[path = "../../src/protocol.rs"]
pub mod protocol;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use distribution::peer_record::{PeerRecord, PeerRecordStore};
use distribution::peer_record_actor::PeerMap;
use distribution::types::NodeId;
use iroh::SecretKey;
use parking_lot::RwLock;
use switchboard::access::Access;
use switchboard::authority::Authority;

fn node() -> iroh::PublicKey {
    SecretKey::from_bytes(&[9; 32]).public()
}

/// Drive both admin entry points: the JSON protocol and the CLI argument
/// parser. Mutations are durable, so every input gets a fresh state directory.
pub fn admin_request(data: &[u8]) {
    let Ok(directory) = tempfile::tempdir() else {
        return;
    };
    let Ok(access) = Access::load(directory.path(), node(), BTreeSet::new()) else {
        return;
    };
    let map = PeerMap::new(Arc::new(RwLock::new(BTreeMap::new())));
    let authority = Authority::from_access(access);
    let _ = admin::handle(&authority, &map, "fuzz", data);
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let mut parts = text.split_whitespace().map(str::to_owned);
    let Some(command) = parts.next() else {
        return;
    };
    if let Ok(request) = admin::parse_args(&command, parts)
        && let Ok(encoded) = serde_json::to_vec(&request)
    {
        let _ = admin::handle(&authority, &map, "fuzz", &encoded);
    }
}

/// Decode, verify, merge twice, and re-encode one record. Merge-once and
/// merge-twice exercise the winner and no-op paths.
pub fn peer_record(data: &[u8]) {
    let Ok(record) = serde_json::from_slice::<PeerRecord>(data) else {
        return;
    };
    let _ = record.verify();
    let mut store = PeerRecordStore::new(NodeId([0; 32]), []);
    let _ = store.merge(record.clone());
    let _ = store.merge(record.clone());
    let _ = store.records();
    let _ = serde_json::to_vec(&record);
}

/// Decode one frame and round-trip it through the encoder. The future only
/// touches in-memory slices, so a no-op waker (`pollster`) is sufficient.
pub fn frame(data: &[u8]) {
    pollster::block_on(async {
        let mut reader = data;
        let Ok(Some(frame)) = protocol::read_frame(&mut reader).await else {
            return;
        };
        let mut encoded = Vec::new();
        if protocol::write_frame(&mut encoded, &frame).await.is_err() {
            return;
        }
        let mut round = encoded.as_slice();
        if let Ok(Some(again)) = protocol::read_frame(&mut round).await {
            assert_eq!(frame, again, "frame round-trip changed the frame");
        }
    });
}
