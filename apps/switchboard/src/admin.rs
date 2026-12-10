//! Local same-user admin protocol. Never reachable over the network.

use std::collections::BTreeSet;

use anyhow::{Result, bail, ensure};
use iroh::PublicKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use distribution::peer_record_actor::PeerMap;
use switchboard::access::{Access, Capability};

pub const VERSION: u32 = 1;
const MAX_LIST: usize = 64;
const MAX_RECORDS: usize = 32;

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

pub fn handle(access: &Access, map: &PeerMap, name: &str, bytes: &[u8]) -> Result<Vec<u8>> {
    let request: Request = serde_json::from_slice(bytes)?;
    ensure!(
        request.version == VERSION,
        "unsupported admin protocol version {}",
        request.version
    );
    let response = match request.op {
        Op::Status => {
            let state = access.snapshot();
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
        Op::Peers => peers(access, map),
        Op::Grant { key, caps, label } => {
            let state = access.grant(key, caps, label)?;
            json!({"ok": true, "key": key.to_string(), "revision": state.revision()})
        }
        Op::Revoke { key, caps } => {
            let state = access.revoke(key, caps)?;
            json!({"ok": true, "key": key.to_string(), "revision": state.revision()})
        }
        Op::Drop { key } => {
            let state = access.drop_peer(key)?;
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
