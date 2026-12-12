//! Native forwarding over the iroh connection. Lane E owns this directory.
//! `-L`, `-R`, `-D`, `-W`, config forwards, lifecycle, and limits live here.
//!
//! The data plane is a dedicated ALPN (`ALPN`). A quota stream carries the §6
//! `ForwardOpen` / `ForwardReady` / `ForwardAccept` control frames; every
//! forwarded connection is its own bidirectional QUIC stream. The foreground
//! shim has no node identity, so it talks to the local daemon over a private
//! mux socket (`control/forward.sock`) and the daemon is the iroh endpoint for
//! both directions.

use anyhow::Result;

use super::Plan;

mod bind;
pub mod client;
mod limits;
mod mux;
mod net;
mod relay;
mod service;
mod socks;
mod wire;

#[cfg(not(test))]
pub use client::attach;
#[cfg(not(test))]
pub use limits::{Counters, Limits};
#[cfg(not(test))]
pub use service::{ALPN, Service};

/// Run forwarding-only invocations (`-N`, `-W`). The composition root awaits
/// this beside the native shell; it resolves the daemon mux path itself.
pub async fn run_plan(plan: &Plan) -> Result<i32> {
    client::run_plan(plan).await
}
