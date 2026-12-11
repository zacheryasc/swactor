//! Single-case replay used by `shrink.sh`.
//!
//! The shrinker regenerates the Lean trace for every candidate and runs this
//! test with `SWITCHBOARD_SHRINK_CASE`/`SWITCHBOARD_SHRINK_TRACE`. A non-zero
//! exit means the candidate still reproduces the mismatch.

#[path = "peering/support.rs"]
mod support;

use std::fs;
use std::path::PathBuf;

#[test]
fn shrink_candidate_replays() {
    // The shrinker supplies both paths per candidate; the ordinary suite has
    // nothing to replay.
    let (Some(case), Some(trace)) = (
        std::env::var_os("SWITCHBOARD_SHRINK_CASE"),
        std::env::var_os("SWITCHBOARD_SHRINK_TRACE"),
    ) else {
        return;
    };
    let case_path = PathBuf::from(case);
    let trace_path = PathBuf::from(trace);
    let text = fs::read_to_string(&case_path).expect("read shrink case");
    let mut cases = support::parse_cases(&case_path).expect("parse shrink case");
    assert_eq!(cases.len(), 1, "shrinker expects exactly one case");
    assert!(!text.trim().is_empty());
    let (name, commands) = cases.pop().expect("case");
    support::run_case(&name, &commands, &trace_path).expect("candidate must replay exactly");
}
