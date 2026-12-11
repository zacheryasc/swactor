//! Test-only support shared by the peering conformance binaries.
//!
//! Each integration test uses a different subset of these helpers. Compiling
//! them once as a library keeps every test crate from re-defining (and hence
//! dead-code-flagging) the helpers it does not touch.

pub mod support;
pub mod table;
