//! Trace-conformance gate: every `Spec.Event` constructor in the Lean model is
//! replayed through the real ACL, peer-record store, name bindings, and
//! stream/session gate predicates.

#[path = "peering/support.rs"]
mod support;

use std::collections::BTreeSet;
use std::path::Path;

use iroh::{PublicKey, SecretKey};
use switchboard::access::{Access, Capability};
use switchboard::authority::revocation_decision;

fn key(byte: u8) -> PublicKey {
    SecretKey::from_bytes(&[byte; 32]).public()
}

/// The ACL closure cases run on the real store and the same decision the
/// production watcher calls; `Authority` is not the oracle.
#[test]
fn revocation_closure_cases_run_against_real_access() {
    let directory = tempfile::tempdir().expect("tempdir");
    let node = key(7);
    let peer = key(8);
    let access = Access::load(directory.path(), node, BTreeSet::new()).expect("load");
    access
        .grant(
            peer,
            Some(BTreeSet::from([Capability::Shell, Capability::Telemetry])),
            None,
        )
        .expect("grant");
    let baseline = access.snapshot();
    let baseline_caps = baseline.caps_owned(&peer);
    let baseline_revocation = baseline.revocation_count(&peer);
    assert!(!revocation_decision(
        &baseline_caps,
        baseline_revocation,
        &access.snapshot(),
        &peer
    ));

    access
        .grant(peer, Some(BTreeSet::from([Capability::Telemetry])), None)
        .expect("narrowing grant");
    assert!(revocation_decision(
        &baseline_caps,
        baseline_revocation,
        &access.snapshot(),
        &peer
    ));

    access
        .grant(
            peer,
            Some(BTreeSet::from([Capability::Shell, Capability::Telemetry])),
            None,
        )
        .expect("restore grant");
    let baseline = access.snapshot();
    access
        .grant(
            peer,
            Some(BTreeSet::from([
                Capability::Shell,
                Capability::Telemetry,
                Capability::Copy,
            ])),
            None,
        )
        .expect("widening grant");
    assert!(!revocation_decision(
        &baseline.caps_owned(&peer),
        baseline.revocation_count(&peer),
        &access.snapshot(),
        &peer
    ));
}

#[test]
fn every_event_constructor_replays() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let path = root.join("verification/peering/cases/conformance.cases");
    let (cases, kinds) = support::run_conformance(&path).unwrap_or_else(|error| panic!("{error}"));
    let expected: BTreeSet<String> = switchboard::peering_schema::EVENT_KINDS
        .iter()
        .map(|kind| (*kind).to_owned())
        .collect();
    assert_eq!(
        kinds, expected,
        "the conformance corpus must cover every Event constructor"
    );
    assert_eq!(cases, expected.len(), "one case per Event constructor");
}
