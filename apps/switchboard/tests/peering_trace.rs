//! Production authority-trace replay. Drives the real `Access` API, captures
//! every ACL mutation and allow/admit/authorize decision, renders the trace as
//! the shared Lean case language, and requires `ReplayMain.lean` to accept it.

#[path = "peering/support.rs"]
mod support;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;

use switchboard::access::{Access, Capability};
use switchboard::authority_trace::AuthorityEvent;

fn caps(items: &[Capability]) -> BTreeSet<Capability> {
    items.iter().copied().collect()
}

fn node_number(key: &iroh::PublicKey) -> u32 {
    if *key == support::peer_key(9) {
        9
    } else {
        (1..=8)
            .find(|p| support::peer_key(*p) == *key)
            .expect("trace key is a registered corpus key")
    }
}

fn cap_name(cap: Capability) -> &'static str {
    match cap {
        Capability::Shell => "shell",
        Capability::Copy => "copy",
        Capability::Telemetry => "telemetry",
        Capability::Machine => "machine",
    }
}

fn caps_text(caps: &BTreeSet<Capability>) -> String {
    if caps.is_empty() {
        "-".to_owned()
    } else {
        caps.iter()
            .map(|cap| cap_name(*cap))
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[test]
fn production_authority_trace_replays_through_lean() {
    let directory = tempfile::tempdir().expect("trace tempdir");
    let access = Access::load(directory.path(), support::peer_key(9), BTreeSet::new())
        .expect("load production ACL");
    let trace = access.authority_trace();
    trace.begin();

    let mut acl_states = Vec::new();
    let mut capture = |access: &Access| acl_states.push(support::acl_text(&access.snapshot()));

    let shell = caps(&[Capability::Shell]);
    let telemetry = caps(&[Capability::Telemetry]);
    let copy = caps(&[Capability::Copy]);

    access
        .grant(
            support::peer_key(1),
            Some(shell.clone()),
            Some("alpha".into()),
        )
        .expect("grant 1");
    capture(&access);
    assert!(access.allows(&support::peer_key(1), Capability::Shell));
    capture(&access);
    assert!(!access.allows(&support::peer_key(1), Capability::Copy));
    capture(&access);

    access
        .grant(support::peer_key(2), Some(telemetry.clone()), None)
        .expect("grant 2");
    capture(&access);
    assert!(
        access
            .authorize_connection(&support::peer_key(2), Some(Capability::Telemetry))
            .is_some()
    );
    capture(&access);
    assert!(
        access
            .authorize_connection(&support::peer_key(1), Some(Capability::Telemetry))
            .is_none()
    );
    capture(&access);

    access
        .revoke(support::peer_key(1), Some(shell.clone()))
        .expect("revoke 1 shell");
    capture(&access);
    assert!(!access.allows(&support::peer_key(1), Capability::Shell));
    capture(&access);

    access
        .grant(support::peer_key(1), Some(copy.clone()), None)
        .expect("grant 1 copy");
    capture(&access);
    access.drop_peer(support::peer_key(2)).expect("drop 2");
    capture(&access);
    assert!(!access.is_admitted(&support::peer_key(2)));
    capture(&access);

    assert!(
        access
            .grant(support::peer_key(9), Some(shell.clone()), None)
            .is_err(),
        "self grant must be rejected"
    );
    capture(&access);
    assert!(
        access.drop_peer(support::peer_key(9)).is_err(),
        "self drop must be rejected"
    );
    capture(&access);

    access
        .revoke(support::peer_key(2), None)
        .expect("revoke all 2");
    capture(&access);
    access
        .grant(support::peer_key(3), None, Some("label".into()))
        .expect("label 3");
    capture(&access);

    trace.finish();
    let events = trace.events();
    assert!(!events.is_empty(), "trace captured no authority decisions");
    assert_eq!(
        events.len(),
        acl_states.len(),
        "event/state capture mismatch"
    );

    let mut commands = Vec::new();
    for (event, acl) in events.iter().zip(&acl_states) {
        match event {
            AuthorityEvent::Grant {
                peer,
                caps,
                label,
                accepted,
            } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                match (caps, label, accepted) {
                    (Some(caps), Some(label), true) => {
                        commands.push(format!("grantLabel {p} {} {label}", caps_text(caps)));
                    }
                    (Some(caps), None, true) => {
                        commands.push(format!("grant {p} {}", caps_text(caps)));
                    }
                    (None, Some(label), true) => {
                        commands.push(format!("label {p} {label}"));
                    }
                    (None, None, true) => commands.push(format!("grantKeep {p}")),
                    (Some(caps), Some(label), false) => {
                        commands.push(format!("denyGrantLabel {p} {} {label}", caps_text(caps)));
                    }
                    (Some(caps), None, false) => {
                        commands.push(format!("denyGrant {p} {}", caps_text(caps)));
                    }
                    (None, Some(_), false) | (None, None, false) => {
                        commands.push(format!("denyGrantKeep {p}"));
                    }
                }
            }
            AuthorityEvent::Revoke {
                peer,
                caps,
                accepted,
            } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                match (caps, accepted) {
                    (Some(caps), true) => {
                        commands.push(format!("revoke {p} {}", caps_text(caps)));
                    }
                    (None, true) => commands.push(format!("revokeAll {p}")),
                    (Some(caps), false) => {
                        commands.push(format!("denyRevoke {p} {}", caps_text(caps)));
                    }
                    (None, false) => commands.push(format!("denyRevokeAll {p}")),
                }
            }
            AuthorityEvent::Drop { peer, accepted } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                commands.push(if *accepted {
                    format!("drop {p}")
                } else {
                    format!("denyDrop {p}")
                });
            }
            AuthorityEvent::Allow { peer, cap, allowed } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                commands.push(format!("expect allow {p} {} {allowed}", cap_name(*cap)));
            }
            AuthorityEvent::Admit { peer, admitted } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                commands.push(format!("expect admitted {p} {admitted}"));
            }
            AuthorityEvent::Authorize {
                peer,
                gate,
                allowed,
            } => {
                let p = node_number(&iroh::PublicKey::from_bytes(peer).expect("trace key"));
                let gate = gate.map(cap_name).unwrap_or("-");
                commands.push(format!("expect authorize {p} {gate} {allowed}"));
            }
        }
        commands.push(format!("expect acl {acl}"));
    }

    let case_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("verification/peering/cases/production-trace.cases");
    let mut text = String::from("case production_authority\n");
    for command in &commands {
        text.push_str(command);
        text.push('\n');
    }
    fs::write(&case_path, text).expect("write production trace corpus");

    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering");
    let output = Command::new("lean")
        .args(["--run", "ReplayMain.lean"])
        .current_dir(&dir)
        .env("LEAN_PATH", ".")
        .env("PEERING_CASES", &case_path)
        .output()
        .expect("Lean is required for production authority trace replay");
    assert!(
        output.status.success(),
        "production authority trace diverged from Lean:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report = dir.join("coverage/trace-report.json");
    fs::create_dir_all(report.parent().expect("report parent")).expect("create report dir");
    fs::write(report, "{\"mismatches\":0}\n").expect("write trace report");
}
