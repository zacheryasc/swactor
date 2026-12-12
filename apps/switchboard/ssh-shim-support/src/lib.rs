//! Shared-source harness for the shim's process-level integration tests.
//!
//! The shim lives in the `switchboard` binary, so an integration test cannot
//! import its modules. These are the same `types.rs`, `exec.rs`, and
//! `detach.rs` sources compiled into a library: public items stay reachable
//! and the tests drive the production process machinery directly.

pub mod protocol {
    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    pub enum Family {
        #[default]
        Any,
        Inet,
        Inet6,
    }
}

/// `detach.rs` asks the argv lane for `-f` precedence; the process tests
/// supply the request explicitly.
mod argv {
    use super::ParsedInvocation;

    pub fn fork_flag(_parsed: &ParsedInvocation) -> bool {
        false
    }
}

#[path = "../../src/sshshim/types.rs"]
pub mod types;
pub use types::*;

#[path = "../../src/sshshim/detach.rs"]
pub mod detach;
#[path = "../../src/sshshim/exec.rs"]
pub mod exec;
#[path = "../../src/sshshim/openssh.rs"]
pub mod openssh;
