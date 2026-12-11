//! Shared Lean oracle cases replayed through the real ACL, admin predicates,
//! stream gate adapter, and peer-record store.

#[path = "peering/support.rs"]
mod support;

use std::path::Path;

#[test]
fn peering_oracle_cases_replay() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let count = support::run_cases(root).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(count, 23, "all shared peering cases must be replayed");
    let generated = root.join("verification/peering/cases/generated.cases");
    if generated.exists() {
        support::run_generated(&generated).unwrap_or_else(|error| panic!("{error}"));
    }
}
