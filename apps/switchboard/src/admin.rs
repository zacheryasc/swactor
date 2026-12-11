//! Local same-user admin protocol. Never reachable over the network.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail, ensure};
use iroh::PublicKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use distribution::peer_record_actor::PeerMap;
use switchboard::access::{Access, Capability};
use switchboard::authority::Authority;

pub const VERSION: u32 = 1;
pub(crate) const MAX_LIST: usize = 64;
pub(crate) const MAX_RECORDS: usize = 32;

#[derive(Debug, Deserialize, Serialize)]
pub struct Request {
    pub version: u32,
    #[serde(flatten)]
    pub op: Op,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
pub enum Op {
    Status,
    Peers,
    Grant {
        key: PublicKey,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caps: Option<BTreeSet<Capability>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    Revoke {
        key: PublicKey,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caps: Option<BTreeSet<Capability>>,
    },
    Drop {
        key: PublicKey,
    },
}

/// Strict top-level envelope. `serde_json` otherwise accepts duplicate keys,
/// and the flattened [`Op`] cannot reject fields that belong to neither
/// struct, so an admin request could smuggle unknown fields past validation.
struct Envelope(BTreeMap<String, Value>);

impl<'de> Deserialize<'de> for Envelope {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = BTreeMap<String, Value>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an admin request object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    if fields.insert(key.clone(), value).is_some() {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate admin request field `{key}`"
                        )));
                    }
                }
                Ok(fields)
            }
        }
        deserializer.deserialize_map(Visitor).map(Envelope)
    }
}

pub fn handle(authority: &Authority, map: &PeerMap, name: &str, bytes: &[u8]) -> Result<Vec<u8>> {
    let Envelope(mut fields) = serde_json::from_slice(bytes)?;
    let version = fields
        .remove("version")
        .context("admin request is missing `version`")?;
    let version: u32 = serde_json::from_value(version)?;
    ensure!(
        version == VERSION,
        "unsupported admin protocol version {version}"
    );
    let op_name = fields
        .get("op")
        .and_then(Value::as_str)
        .context("admin request is missing `op`")?
        .to_owned();
    let allowed: &[&str] = match op_name.as_str() {
        "status" | "peers" => &[],
        "grant" => &["key", "caps", "label"],
        "revoke" => &["key", "caps"],
        "drop" => &["key"],
        _ => bail!("unknown admin operation `{op_name}`"),
    };
    for field in fields.keys() {
        ensure!(
            field == "op" || allowed.contains(&field.as_str()),
            "unknown admin request field `{field}`"
        );
    }
    let op: Op = serde_json::from_value(Value::Object(fields.into_iter().collect()))?;
    let response = match op {
        Op::Status => {
            let state = authority.access().snapshot();
            json!({
                "ok": true,
                "version": VERSION,
                "node": state.node().to_string(),
                "name": name,
                "revision": state.revision(),
                "admitted": state.admitted().len(),
                "grants": state.grants().len(),
                "blocked": state.blocked().len(),
                "seeds": state.seeds().len(),
                "known": map.len(),
            })
        }
        Op::Peers => peers(authority.access(), map),
        Op::Grant { key, caps, label } => {
            if !authority.grant(key, caps, label)? {
                bail!("a node cannot grant itself access");
            }
            let state = authority.access().snapshot();
            json!({"ok": true, "key": key.to_string(), "revision": state.revision()})
        }
        Op::Revoke { key, caps } => {
            authority.revoke(key, caps)?;
            let state = authority.access().snapshot();
            json!({"ok": true, "key": key.to_string(), "revision": state.revision()})
        }
        Op::Drop { key } => {
            if !authority.drop_peer(key)? {
                bail!("a node cannot drop itself");
            }
            let state = authority.access().snapshot();
            json!({"ok": true, "key": key.to_string(), "revision": state.revision()})
        }
    };
    let encoded = serde_json::to_vec(&response)?;
    ensure!(
        encoded.len() <= crate::protocol::MAX_DATA,
        "admin response too large"
    );
    Ok(encoded)
}

fn peers(access: &Access, map: &PeerMap) -> Value {
    let state = access.snapshot();
    let mut entries = Vec::new();
    let mut omitted = 0_usize;
    for (key, grant) in state.grants() {
        if entries.len() == MAX_LIST {
            omitted += 1;
            continue;
        }
        entries.push(json!({
            "key": key.to_string(),
            "label": grant.label,
            "caps": grant.caps,
            "admitted": state.is_admitted(key),
            "blocked": state.blocked().contains(key),
        }));
    }
    for key in state.seeds() {
        if state.grants().contains_key(key) || state.blocked().contains(key) {
            continue;
        }
        if entries.len() == MAX_LIST {
            omitted += 1;
            continue;
        }
        entries.push(json!({
            "key": key.to_string(),
            "label": null,
            "caps": [],
            "admitted": true,
            "blocked": false,
            "seed": true,
        }));
    }
    for key in state.blocked() {
        if entries.len() == MAX_LIST {
            omitted += 1;
            continue;
        }
        entries.push(json!({
            "key": key.to_string(),
            "label": null,
            "caps": [],
            "admitted": false,
            "blocked": true,
        }));
    }
    let known = map.records();
    let records: Vec<_> = known
        .values()
        .take(MAX_RECORDS)
        .map(|record| {
            json!({
                "node": iroh::PublicKey::from_bytes(&record.node.0)
                    .map(|key| key.to_string())
                    .unwrap_or_default(),
                "revision": record.revision,
                "relay_url": record.relay_url,
                "direct_addrs": record.direct_addrs,
                "label": record.label,
                "issued_at_unix_ms": record.issued_at_unix_ms,
            })
        })
        .collect();
    json!({
        "ok": true,
        "version": VERSION,
        "revision": state.revision(),
        "peers": entries,
        "omitted": omitted,
        "known": known.len(),
        "records": records,
        "records_omitted": known.len().saturating_sub(records.len()),
    })
}

pub fn parse_args(command: &str, mut args: impl Iterator<Item = String>) -> Result<Request> {
    let op = match command {
        "status" | "peers" => {
            if args.next().is_some() {
                bail!("{command} takes no arguments");
            }
            if command == "status" {
                Op::Status
            } else {
                Op::Peers
            }
        }
        "grant" => {
            let key = args
                .next()
                .ok_or_else(|| {
                    anyhow::anyhow!("usage: switchboard grant NODE [--caps C,...] [--label L]")
                })?
                .parse()?;
            let mut caps = None;
            let mut label = None;
            while let Some(flag) = args.next() {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("missing value for {flag}"))?;
                match flag.as_str() {
                    "--caps" => caps = Some(Capability::parse_list(&value)?),
                    "--label" => label = Some(value),
                    _ => bail!("unknown grant option {flag}"),
                }
            }
            Op::Grant { key, caps, label }
        }
        "revoke" => {
            let key = args
                .next()
                .ok_or_else(|| anyhow::anyhow!("usage: switchboard revoke NODE [--caps C,...]"))?
                .parse()?;
            let mut caps = None;
            while let Some(flag) = args.next() {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("missing value for {flag}"))?;
                match flag.as_str() {
                    "--caps" => caps = Some(Capability::parse_list(&value)?),
                    _ => bail!("unknown revoke option {flag}"),
                }
            }
            Op::Revoke { key, caps }
        }
        "drop" => {
            let key = args
                .next()
                .ok_or_else(|| anyhow::anyhow!("usage: switchboard drop NODE"))?
                .parse()?;
            if args.next().is_some() {
                bail!("drop takes exactly one node ID");
            }
            Op::Drop { key }
        }
        other => bail!("unknown admin command {other}"),
    };
    Ok(Request {
        version: VERSION,
        op,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::RwLock;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn fixture() -> (tempfile::TempDir, Authority, PeerMap) {
        let directory = tempfile::tempdir().unwrap();
        let node = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let authority = Authority::new(directory.path(), node, BTreeSet::new()).unwrap();
        let view = Arc::new(RwLock::new(BTreeMap::new()));
        (directory, authority, PeerMap::new(view))
    }

    #[test]
    fn protocol_version_self_mutation_and_response_bounds() {
        let (_directory, authority, map) = fixture();
        let status = handle(&authority, &map, "node", br#"{"version":1,"op":"status"}"#).unwrap();
        assert!(!status.is_empty());

        assert!(handle(&authority, &map, "node", br#"{"version":2,"op":"status"}"#).is_err());
        assert!(handle(&authority, &map, "node", br#"{"version":1,"op":"unknown"}"#).is_err());
        assert!(
            handle(
                &authority,
                &map,
                "node",
                br#"{"version":1,"op":"status","extra":true}"#
            )
            .is_err()
        );
        assert!(
            handle(
                &authority,
                &map,
                "node",
                br#"{"version":1,"version":1,"op":"status"}"#
            )
            .is_err()
        );
        let key = authority.access().snapshot().node();
        let self_grant = format!(r#"{{"version":1,"op":"grant","key":"{key}","caps":["shell"]}}"#);
        assert!(handle(&authority, &map, "node", self_grant.as_bytes()).is_err());
    }

    #[test]
    fn malformed_envelopes_and_oversized_responses_are_rejected() {
        let (_directory, authority, map) = fixture();
        for request in [
            &br#"{"version":"1","op":"status"}"#[..],
            &br#"{"version":1}"#[..],
            &br#"{"op":"status"}"#[..],
            &br#"[]"#[..],
        ] {
            assert!(
                handle(&authority, &map, "node", request).is_err(),
                "accepted {}",
                String::from_utf8_lossy(request)
            );
        }
        let name = "n".repeat(crate::protocol::MAX_DATA);
        assert!(
            handle(&authority, &map, &name, br#"{"version":1,"op":"status"}"#).is_err(),
            "oversized status response was accepted"
        );
    }

    #[test]
    fn peers_skip_seed_duplicates_and_report_list_omissions() {
        let directory = tempfile::tempdir().unwrap();
        let node = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let granted_seed = iroh::SecretKey::from_bytes(&[5; 32]).public();
        let blocked_seed = iroh::SecretKey::from_bytes(&[6; 32]).public();
        let access = Access::load(
            directory.path(),
            node,
            [granted_seed, blocked_seed].into_iter().collect(),
        )
        .unwrap();
        access
            .grant(granted_seed, None, Some("seed".to_owned()))
            .unwrap();
        access.drop_peer(blocked_seed).unwrap();
        for byte in 10..=72 {
            let peer = iroh::SecretKey::from_bytes(&[byte; 32]).public();
            access.grant(peer, None, None).unwrap();
        }
        let authority = Authority::from_access(access);
        let map = PeerMap::new(Arc::new(RwLock::new(BTreeMap::new())));
        let response = handle(&authority, &map, "node", br#"{"version":1,"op":"peers"}"#).unwrap();
        let response: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(response["peers"].as_array().unwrap().len(), MAX_LIST);
        assert_eq!(response["omitted"], json!(1));
        let listed: Vec<_> = response["peers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["key"].clone())
            .collect();
        let granted = json!(granted_seed.to_string());
        let blocked = json!(blocked_seed.to_string());
        assert_eq!(
            listed.iter().filter(|key| **key == granted).count(),
            1,
            "a granted seed must be listed once"
        );
        assert!(
            !listed.contains(&blocked),
            "a blocked seed beyond the list cap must be omitted"
        );
    }

    #[test]
    fn grant_and_peers_are_reported_without_self_authority() {
        let (_directory, authority, map) = fixture();
        let peer = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let grant = format!(
            r#"{{"version":1,"op":"grant","key":"{peer}","caps":["telemetry"],"label":"edge"}}"#
        );
        let response = handle(&authority, &map, "node", grant.as_bytes()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&response).unwrap()["ok"],
            json!(true)
        );
        let peers = handle(&authority, &map, "node", br#"{"version":1,"op":"peers"}"#).unwrap();
        let peers: Value = serde_json::from_slice(&peers).unwrap();
        assert_eq!(peers["peers"][0]["label"], json!("edge"));
        assert_eq!(peers["peers"][0]["admitted"], json!(true));
    }
}
