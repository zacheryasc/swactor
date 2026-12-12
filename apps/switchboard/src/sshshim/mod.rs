//! `ssh`/`scp`/`sftp` compatibility layer.
//!
//! Lanes own disjoint files; module roots and `types.rs` are integration-owned.
// Scaffolding only: lanes remove this once the implementation is live.
#![allow(dead_code)]

pub mod argv;
pub mod bridge;
pub mod capability;
pub mod config;
pub mod delegate;
pub mod detach;
pub mod dispatch;
pub mod exec;
pub mod explain;
pub mod features;
pub mod forward;
pub mod install;
pub mod keepalive;
pub mod log;
pub mod native;
pub mod openssh;
pub mod plan;
pub mod types;

pub use types::*;
