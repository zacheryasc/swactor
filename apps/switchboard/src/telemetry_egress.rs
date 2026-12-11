//! Network telemetry egress policy.
//!
//! The ACL, its blocked list, and `names.json` bindings are local authority.
//! They never cross the telemetry gate: [`node_status`] projects transport and
//! peer-map observations only, and every JSON record passes [`encode_json`] or
//! [`reject`] before it reaches the producer.
//!
//! This is an explicit policy, not a redaction of a previously built payload:
//! the projection has no ACL input, so a new ACL-derived status field cannot be
//! published without first adding it here.

use serde_json::{Value, json};

/// Local-authority field names that must not appear in a network payload.
const FORBIDDEN_KEYS: &[&str] = &["acl", "admitted", "blocked", "caps", "names", "seeds"];

/// One observed peer in the node status projection.
///
/// Every field is transport, membership, or peer-map observation. The local
/// ACL is deliberately absent: admission and capabilities stay node-local.
pub(crate) struct PeerStatus {
    pub node_id: String,
    pub known: bool,
    pub label: Option<String>,
    pub revision: Option<u64>,
    pub relay_url: Option<String>,
    pub connected: bool,
    pub membership_alive: bool,
    pub join_phase: String,
}

/// The network-facing `switchboard.node` payload.
pub(crate) struct NodeStatus {
    pub name: String,
    pub version: &'static str,
    pub git_commit: &'static str,
    pub git_dirty: bool,
    pub node_id: String,
    pub relay_url: Option<String>,
    pub uptime_secs: u64,
    pub directory_routes: usize,
    pub peers: Vec<PeerStatus>,
}

pub(crate) fn node_status(status: &NodeStatus) -> Value {
    let peers: Vec<_> = status
        .peers
        .iter()
        .map(|peer| {
            json!({
                "node_id": peer.node_id,
                "known": peer.known,
                "label": peer.label,
                "revision": peer.revision,
                "relay_url": peer.relay_url,
                "connected": peer.connected,
                "membership": if peer.membership_alive { "alive" } else { "offline" },
                "join_phase": peer.join_phase,
            })
        })
        .collect();
    json!({
        "name": status.name,
        "version": status.version,
        "git_commit": status.git_commit,
        "git_dirty": status.git_dirty,
        "node_id": status.node_id,
        "relay_url": status.relay_url,
        "uptime_secs": status.uptime_secs,
        "directory_routes": status.directory_routes,
        "peers": peers,
    })
}

/// The first object key anywhere in `value` that names local authority state.
///
/// Values are never judged: a peer-record label or an operator's own text may
/// legitimately contain these words.
pub(crate) fn leaked_key(value: &Value) -> Option<&'static str> {
    match value {
        Value::Object(fields) => {
            if let Some(key) = fields.keys().find_map(|key| {
                FORBIDDEN_KEYS
                    .iter()
                    .copied()
                    .find(|forbidden| *forbidden == key)
            }) {
                return Some(key);
            }
            fields.values().find_map(leaked_key)
        }
        Value::Array(items) => items.iter().find_map(leaked_key),
        _ => None,
    }
}

/// Fail closed: log and withhold a payload that names local authority state.
pub(crate) fn reject(value: &Value) -> bool {
    match leaked_key(value) {
        Some(key) => {
            eprintln!("Switchboard telemetry: withheld payload with local authority field {key:?}");
            true
        }
        None => false,
    }
}

/// Serialize a network payload only when [`reject`] accepts it.
pub(crate) fn encode_json(value: &Value) -> Option<Vec<u8>> {
    (!reject(value)).then(|| serde_json::to_vec(value).expect("telemetry JSON is serializable"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status() -> Value {
        node_status(&NodeStatus {
            name: "member".to_owned(),
            version: "test",
            git_commit: "commit",
            git_dirty: false,
            node_id: "listen".to_owned(),
            relay_url: None,
            uptime_secs: 1,
            directory_routes: 2,
            peers: vec![PeerStatus {
                node_id: "peer".to_owned(),
                known: true,
                label: Some("gossip-label".to_owned()),
                revision: Some(7),
                relay_url: None,
                connected: true,
                membership_alive: true,
                join_phase: "Sent".to_owned(),
            }],
        })
    }

    #[test]
    fn node_status_has_no_authority_fields() {
        let value = status();
        assert_eq!(leaked_key(&value), None);
        let bytes = encode_json(&value).expect("status is network-safe");
        let text = std::str::from_utf8(&bytes).unwrap();
        for field in FORBIDDEN_KEYS {
            assert!(!text.contains(&format!("\"{field}\"")), "{field} leaked");
        }
        assert!(text.contains("\"gossip-label\""), "map label is allowed");
        assert!(text.contains("\"membership\":\"alive\""));
    }

    fn object(key: &str, value: Value) -> Value {
        let mut fields = serde_json::Map::new();
        fields.insert(key.to_owned(), value);
        Value::Object(fields)
    }

    #[test]
    fn authority_fields_are_rejected_at_any_depth() {
        for key in FORBIDDEN_KEYS {
            for value in [
                object(key, json!(true)),
                object("peers", json!([object(key, json!([]))])),
                json!([object("outer", json!([object(key, json!("x"))]))]),
            ] {
                assert_eq!(leaked_key(&value), Some(*key), "{value}");
                assert!(encode_json(&value).is_none(), "{value}");
            }
        }
        let nested_name_key = object("rows", json!([object("names", json!(0))]));
        assert_eq!(leaked_key(&nested_name_key), Some("names"));
        let exempt = json!({"label": "blocked", "note": "caps are local"});
        assert_eq!(leaked_key(&exempt), None);
        assert!(encode_json(&exempt).is_some());
    }
}
