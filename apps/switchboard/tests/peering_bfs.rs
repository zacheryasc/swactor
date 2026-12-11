//! Every transition admitted by the finite BFS abstraction must replay through
//! the production-backed Rust adapter with an exact canonical state.

#[path = "peering/bfs.rs"]
mod bfs;

use std::path::PathBuf;

use switchboard_peering_support::table;

#[test]
fn bfs_transitions_replay_with_exact_state() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let path = std::env::var_os("PEERING_BFS_CORPUS")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("verification/peering/cases/bfs-transitions-small.txt"));
    let count = bfs::run(&path).unwrap_or_else(|error| panic!("{error}"));
    assert!(count > 0, "BFS transition corpus was empty");
}
