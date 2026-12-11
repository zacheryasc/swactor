//! Production authority-trace replay.
//!
//! Two traces are gated:
//! - real `Access` ACL mutations and allow/admit/authorize decisions;
//! - the shared `Authority` lifecycle table (connections, streams, sessions).
//!
//! Each trace is rendered as the shared Lean case language. `ReplayMain.lean`
//! emits the expected canonical state after every command, and the adapter must
//! reproduce it from the same production object.

#[path = "peering/support.rs"]
mod support;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use distribution::peer_record::PeerRecordStore;
use iroh::PublicKey;
use switchboard::access::{Access, Capability};
use switchboard::authority::Authority;
use switchboard::authority_trace::AuthorityEvent;
use switchboard::names::NameBindings;

fn caps(items: &[Capability]) -> BTreeSet<Capability> {
    items.iter().copied().collect()
}

fn node_number(key: &PublicKey) -> u32 {
    if *key == support::peer_key(9) {
        9
    } else if let Some(p) = (1..=999).find(|p| support::peer_key(*p) == *key) {
        p
    } else {
        panic!("trace key is not a registered corpus key")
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

fn key_text(bytes: &[u8; 32]) -> u32 {
    node_number(&PublicKey::from_bytes(bytes).expect("trace key"))
}

fn target_text(bytes: &[u8; 32], node: &PublicKey) -> &'static str {
    let key = PublicKey::from_bytes(bytes).expect("trace key");
    if key == *node { "node" } else { "wrong" }
}

/// Render one production event as the shared case-language command. `None`
/// means the event has no gated model transition (declared abstraction).
fn render(event: &AuthorityEvent, node: &PublicKey) -> Option<String> {
    Some(match event {
        AuthorityEvent::Grant {
            peer,
            caps,
            label,
            accepted,
        } => {
            let p = key_text(peer);
            match (caps, label, accepted) {
                (Some(caps), Some(label), true) => {
                    format!("grantLabel {p} {} {label}", caps_text(caps))
                }
                (Some(caps), None, true) => format!("grant {p} {}", caps_text(caps)),
                (None, Some(label), true) => format!("label {p} {label}"),
                (None, None, true) => format!("grantKeep {p}"),
                (Some(caps), Some(label), false) => {
                    format!("denyGrantLabel {p} {} {label}", caps_text(caps))
                }
                (Some(caps), None, false) => format!("denyGrant {p} {}", caps_text(caps)),
                (None, Some(_), false) | (None, None, false) => {
                    format!("denyGrantKeep {p}")
                }
            }
        }
        AuthorityEvent::Revoke {
            peer,
            caps,
            accepted,
        } => {
            let p = key_text(peer);
            match (caps, accepted) {
                (Some(caps), true) => format!("revoke {p} {}", caps_text(caps)),
                (None, true) => format!("revokeAll {p}"),
                (Some(caps), false) => format!("denyRevoke {p} {}", caps_text(caps)),
                (None, false) => format!("denyRevokeAll {p}"),
            }
        }
        AuthorityEvent::Drop { peer, accepted } => {
            let p = key_text(peer);
            if *accepted {
                format!("drop {p}")
            } else {
                format!("denyDrop {p}")
            }
        }
        AuthorityEvent::Allow { peer, cap, allowed } => format!(
            "expect allow {} {} {allowed}",
            key_text(peer),
            cap_name(*cap)
        ),
        AuthorityEvent::Admit { peer, admitted } => {
            format!("expect admitted {} {admitted}", key_text(peer))
        }
        AuthorityEvent::Authorize {
            peer,
            gate,
            allowed,
        } => format!(
            "expect authorize {} {} {allowed}",
            key_text(peer),
            gate.map(cap_name).unwrap_or("-")
        ),
        AuthorityEvent::Connect {
            slot,
            peer,
            gate,
            accepted,
        } => {
            let command = if *accepted { "connect" } else { "denyConnect" };
            format!(
                "{command} {slot} {} {}",
                key_text(peer),
                gate.map(cap_name).unwrap_or("none")
            )
        }
        AuthorityEvent::Disconnect { slot } => format!("disconnect {slot}"),
        AuthorityEvent::OpenStream {
            slot,
            conn,
            cap,
            target,
            accepted,
        } => {
            let command = if *accepted { "open" } else { "denyOpen" };
            format!(
                "{command} {slot} {conn} {} {}",
                cap_name(*cap),
                target_text(target, node)
            )
        }
        AuthorityEvent::StartStream { slot, accepted } => {
            let command = if *accepted { "start" } else { "denyStart" };
            format!("{command} {slot}")
        }
        AuthorityEvent::EffectStream { slot, allowed } => {
            let command = if *allowed { "effect" } else { "denyEffect" };
            format!("{command} {slot}")
        }
        AuthorityEvent::StartSession {
            slot,
            peer,
            cap,
            target,
            accepted,
        } => {
            let command = if *accepted {
                "startSession"
            } else {
                "denyStartSession"
            };
            format!(
                "{command} {slot} {} {} {}",
                key_text(peer),
                cap_name(*cap),
                target_text(target, node)
            )
        }
        AuthorityEvent::EffectSession { slot, allowed } => {
            let command = if *allowed {
                "effectSession"
            } else {
                "denyEffectSession"
            };
            format!("{command} {slot}")
        }
        AuthorityEvent::ControlSession { slot, allowed } => {
            let command = if *allowed {
                "controlSession"
            } else {
                "denyControlSession"
            };
            format!("{command} {slot}")
        }
        AuthorityEvent::CancelSession { slot } => format!("cancelSession {slot}"),
        AuthorityEvent::ReleaseSession { slot } => format!("releaseSession {slot}"),
    })
}

fn write_report(lifecycle: bool) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering");
    let report = dir.join("coverage/trace-report.json");
    fs::create_dir_all(report.parent().expect("report parent")).expect("create report dir");
    let body = if lifecycle {
        "{\"mismatches\":0,\"lifecycle_mismatches\":0}\n"
    } else {
        "{\"mismatches\":0}\n"
    };
    fs::write(report, body).expect("write trace report");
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

    let node = support::peer_key(9);
    let mut commands = Vec::new();
    for (event, acl) in events.iter().zip(&acl_states) {
        commands.push(render(event, &node).expect("ACL event renders"));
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
        .env("PEERING_TRACE", case_path.with_extension("trace"))
        .output()
        .expect("Lean is required for production trace replay");
    assert!(
        output.status.success(),
        "production authority trace diverged from Lean:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    write_report(false);
}

#[test]
fn production_lifecycle_trace_replays_through_lean() {
    let directory = tempfile::tempdir().expect("trace tempdir");
    let authority = Arc::new(
        Authority::new(directory.path(), support::peer_key(9), BTreeSet::new()).expect("authority"),
    );
    let records = PeerRecordStore::new(support::peer_node(0), []);
    let names = NameBindings::load(directory.path(), support::peer_key(9)).expect("names");
    let node = authority.node();
    let trace = authority.access().authority_trace();
    trace.begin();

    let p1 = support::peer_key(1);
    let p2 = support::peer_key(2);
    let p3 = support::peer_key(3);
    let wrong = support::peer_key(999);
    let shell = caps(&[Capability::Shell]);
    let telemetry = caps(&[Capability::Telemetry]);
    let copy = caps(&[Capability::Copy]);

    let mut states = Vec::new();
    let mut events = Vec::new();
    macro_rules! step {
        ($action:expr) => {{
            let start = trace.events().len();
            let _ = $action;
            let mut transition = trace.events()[start..]
                .iter()
                .filter(|event| {
                    !matches!(
                        event,
                        AuthorityEvent::Allow { .. }
                            | AuthorityEvent::Admit { .. }
                            | AuthorityEvent::Authorize { .. }
                    )
                })
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(
                transition.len(),
                1,
                "one lifecycle transition per action, got {transition:?}"
            );
            events.push(transition.pop().expect("transition"));
            states.push(support::canonical_state(&authority, &records, &names));
        }};
    }

    step!(authority.grant(p1, Some(shell.clone()), Some("alpha".into())));
    step!(authority.grant(p2, Some(telemetry.clone()), None));
    step!(authority.grant(p3, Some(copy.clone()), None));
    step!(authority.connect(0, p1, None));
    step!(authority.connect(1, p2, Some(Capability::Telemetry)));
    step!(authority.connect(2, p3, None));
    step!(authority.connect(3, p3, None)); // denied: slot taken
    step!(authority.open_stream(0, 0, Capability::Shell, &node));
    step!(authority.start_stream(0));
    step!(authority.effect_stream(0));
    step!(authority.open_stream(1, 0, Capability::Copy, &node)); // denied: p1 has no copy
    step!(authority.open_stream(2, 2, Capability::Copy, &node));
    step!(authority.start_stream(2));
    step!(authority.effect_stream(2));
    step!(authority.open_stream(3, 1, Capability::Shell, &node)); // denied: p2 has no shell
    step!(authority.begin_stream(1, Capability::Shell, &node)); // denied: no free stream and no shell
    step!(authority.begin_session(p2, Capability::Shell, &node)); // denied: p2 has no shell
    step!(authority.open_stream(4, 0, Capability::Shell, &wrong)); // denied: wrong target
    step!(authority.start_session(0, p1, Capability::Shell, &node));
    step!(authority.effect_session(0));
    step!(authority.control_session(0));
    step!(authority.cancel_session(0));
    step!(authority.start_session(1, p2, Capability::Shell, &node)); // denied
    step!(authority.effect_session(1)); // denied: no session
    step!(authority.revoke(p1, Some(shell.clone())));
    step!(authority.disconnect(2));
    step!(authority.drop_peer(p3));
    step!(authority.connect(4, p3, None)); // denied: blocked

    trace.finish();
    assert!(!events.is_empty(), "trace captured no lifecycle events");
    assert_eq!(events.len(), states.len(), "event/state capture mismatch");

    let mut commands = Vec::new();
    for event in &events {
        commands.push(render(event, &node).expect("lifecycle event renders"));
    }

    let case_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("verification/peering/cases/production-lifecycle.cases");
    let mut text = String::from("case production_lifecycle\n");
    for command in &commands {
        text.push_str(command);
        text.push('\n');
    }
    fs::write(&case_path, text).expect("write lifecycle trace corpus");
    let trace_path = case_path.with_extension("trace");

    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering");
    let output = Command::new("lean")
        .args(["--run", "ReplayMain.lean"])
        .current_dir(&dir)
        .env("LEAN_PATH", ".")
        .env("PEERING_CASES", &case_path)
        .env("PEERING_TRACE", &trace_path)
        .output()
        .expect("Lean is required for production trace replay");
    assert!(
        output.status.success(),
        "production lifecycle trace diverged from Lean:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    support::run_case("production_lifecycle", &commands, &trace_path)
        .expect("production lifecycle state must match the Lean trace");
    write_report(true);
}
