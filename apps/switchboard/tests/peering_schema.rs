//! The Rust event vocabulary is generated from the Lean `Spec.Event` inductive
//! type. These tests fail when the generated schema, the generated Rust enum,
//! or the handler trait falls out of sync.

use std::collections::BTreeSet;
use std::path::Path;

use switchboard::peering_schema::{self, EventHandler, EventKind};

struct Coverage {
    seen: BTreeSet<&'static str>,
}

macro_rules! handlers {
    ($($method:ident => $kind:expr),* $(,)?) => {
        impl EventHandler for Coverage {
            $(fn $method(&mut self) -> Result<(), String> {
                self.seen.insert($kind);
                Ok(())
            })*
        }
    };
}

handlers! {
    grant => "grant",
    revoke => "revoke",
    drop => "drop",
    restart => "restart",
    load_corrupt => "loadCorrupt",
    connect => "connect",
    disconnect => "disconnect",
    open_stream => "openStream",
    start_stream => "startStream",
    effect_stream => "effectStream",
    start_session => "startSession",
    effect_session => "effectSession",
    control_session => "controlSession",
    cancel_session => "cancelSession",
    release_session => "releaseSession",
    gossip => "gossip",
    snapshot => "snapshot",
    announce => "announce",
    resign => "resign",
    tick => "tick",
    acl_change => "aclChange",
    name_remember => "nameRemember",
    name_forget => "nameForget",
    describe => "describe",
}

#[test]
fn schema_and_generated_rust_agree() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(root.join("verification/peering/cases/schema.json"))
        .expect("generated schema is missing; run Schema.lean");
    let schema: serde_json::Value = serde_json::from_str(&text).expect("schema is valid JSON");
    let constructors = schema["constructors"]
        .as_array()
        .expect("constructors array");
    let names: Vec<&str> = constructors
        .iter()
        .map(|constructor| constructor["name"].as_str().expect("constructor name"))
        .collect();
    assert_eq!(names, peering_schema::EVENT_KINDS);
    assert_eq!(constructors.len(), peering_schema::EVENT_FIELDS.len());
    for (constructor, fields) in constructors.iter().zip(peering_schema::EVENT_FIELDS) {
        let schema_fields: Vec<&str> = constructor["fields"]
            .as_array()
            .expect("fields array")
            .iter()
            .map(|field| field.as_str().expect("field type"))
            .collect();
        assert_eq!(schema_fields, fields);
    }
}

#[test]
fn generated_dispatch_covers_every_event() {
    let mut coverage = Coverage {
        seen: BTreeSet::new(),
    };
    for kind in EventKind::ALL {
        peering_schema::dispatch(&mut coverage, kind).expect("handler");
    }
    let expected: BTreeSet<&str> = EventKind::ALL.iter().map(|kind| kind.name()).collect();
    assert_eq!(coverage.seen, expected);
}
