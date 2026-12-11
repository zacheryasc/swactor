//! Generated peering histories produced by `verification/peering/Fuzz.lean`.

#[path = "peering/support.rs"]
mod support;

use std::path::Path;

#[test]
fn peering_generated_corpus_replays() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    support::run_cases(root).unwrap_or_else(|error| panic!("{error}"));
    let Some(path) = std::env::var_os("SWITCHBOARD_PEERING_CORPUS") else {
        eprintln!("peering generated corpus not requested");
        return;
    };
    let count = support::run_generated(Path::new(&path)).unwrap_or_else(|error| panic!("{error}"));
    assert!(count > 0, "generated corpus was empty");
}
