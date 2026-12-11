//! Full peer-map differential: real signatures and the Lean record-map model
//! consume the same command history, then their complete maps are compared.
//!
//! The corpus is generated from real `PeerRecord`s (including equal-revision
//! pairs with distinct signatures). Lean prints `Replay.recordMapText`; Rust
//! projects `PeerRecordStore` through the same node/revision/tie/valid schema.

#[path = "peering/support.rs"]
mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

use distribution::peer_record::{PeerRecord, PeerRecordStore};

fn record(p: u32, revision: u64, label: &str, issued_at: u64) -> PeerRecord {
    PeerRecord::signed(
        &support::signing_key(p),
        revision,
        None,
        Vec::new(),
        Some(label.to_owned()),
        issued_at,
    )
}

#[test]
fn full_record_map_matches_lean_including_equal_revision_ties() {
    let peer = 1;
    let first = record(peer, 2, "a", 1);
    let second = record(peer, 2, "b", 2);
    assert_eq!(first.revision, second.revision);
    assert_ne!(first.signature, second.signature);

    let mut records = vec![
        record(peer, 1, "low", 1),
        first.clone(),
        second.clone(),
        record(2, 5, "high", 1),
        support::signed_record(3, 1, false),
        record(4, 7, "x", 1),
    ];
    // Make the final insertion an equal-revision loser for node 4.
    records.push(record(4, 7, "y", 2));

    let mut commands = Vec::new();
    for record in &records {
        let p = if record.node == support::signing_key(0).node_id() {
            0
        } else {
            u32::from(record.node.0[0])
        };
        // Map the real public key back to the deterministic corpus node by
        // matching the signing keys we constructed.
        let p = (0..=8)
            .find(|candidate| support::peer_node(*candidate) == record.node)
            .unwrap_or(p);
        commands.push(format!(
            "case record_map\nrecord {p} {} {} {}",
            record.revision,
            support::record_tie(record),
            record.verify()
        ));
    }
    let case_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering/cases/record-diff.cases");
    // One case, one command per line.
    let text = format!(
        "case record_map\n{}\n",
        commands
            .iter()
            .map(|line| line.strip_prefix("case record_map\n").unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n")
    );
    fs::write(&case_path, text).expect("write record diff corpus");

    let store = PeerRecordStore::new(support::peer_node(0), records.clone());
    let mut entries: BTreeMap<u32, &PeerRecord> = BTreeMap::new();
    for p in 0..=8 {
        if let Some(record) = store.get(&support::peer_node(p)) {
            entries.insert(p, record);
        }
    }
    let rust = support::record_map_text(&entries);
    assert!(
        rust.contains("1:2:"),
        "equal-revision winner missing: {rust}"
    );
    let winner = store.get(&support::peer_node(peer)).expect("peer record");
    let expected = if first.signature.0 < second.signature.0 {
        &first
    } else {
        &second
    };
    assert_eq!(winner.signature, expected.signature);
    assert_eq!(
        entries.get(&peer).expect("projected winner").signature,
        expected.signature
    );

    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering");
    let output = Command::new("lean")
        .args(["--run", "MapDiffMain.lean"])
        .current_dir(&dir)
        .env("LEAN_PATH", ".")
        .env("PEERING_DIFF_CASES", &case_path)
        .output()
        .expect("Lean is required for the full peer-map differential");
    assert!(
        output.status.success(),
        "Lean record-map replay failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("Lean output is UTF-8");
    let lean = stdout
        .lines()
        .find_map(|line| line.split_once('\t').map(|(_, map)| map.trim()))
        .expect("Lean emitted the record map");
    assert_eq!(lean, rust, "Lean and Rust full record maps diverged");
    let report = dir.join("coverage/peer-map-report.json");
    fs::create_dir_all(report.parent().expect("report parent")).expect("create report dir");
    fs::write(report, "{\"mismatches\":0}\n").expect("write peer-map report");
}
