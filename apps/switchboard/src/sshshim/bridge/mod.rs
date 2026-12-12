#![allow(unused_imports)]

//! OpenSSH-over-Switchboard bridge. Lane F owns this directory.
//!
//! Peer side: per-session `sshd -i`, generated config, host key, session
//! `authorized_keys`. Client side: `proxy --target` and managed known_hosts.
//!
//! The handshake lives on its own ALPNs so the shared shell frame protocol and
//! `Describe` stay untouched:
//! * [`ALPN`] — `BridgeHello`/`BridgeReply`, then opaque SSH bytes.
//! * [`INFO_ALPN`] — enablement probe returning the peer host key and accounts.
//!
//! Both require the existing `shell` capability; the bridge never exposes any
//! other authority.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

mod config;
mod key;
mod peer;
mod proxy;
mod wire;

pub use config::{
    PeerConfig, discover_sshd, from_environment, local_accounts, quote_config_path,
    render_sshd_config, sshd_command,
};
#[cfg(unix)]
pub use key::file_mode;
pub use key::{
    HostKey, KeyError, KnownHostsError, SessionKey, base64_decode, base64_encode,
    blob_from_public_line, create_session_key, ensure_host_key, existing_host_key,
    known_hosts_line, parse_private_key, pin_host_key, pinned_host_key, public_blob, public_line,
    remove_session_key, session_public,
};
pub use peer::{BridgeInfo, ServeError, describe_info, serve_info, serve_session};
pub use proxy::{
    Failure, ProxyError, ProxyOptions, classify_reply, parse_args as parse_proxy_args, pump,
};
pub use wire::{
    BridgeHello, BridgeReply, InfoReply, InfoRequest, MAX_ACCOUNTS, MAX_FRAME,
    MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, WireError, version_supported,
};

/// Environment variable carrying the per-session identity key to the proxy.
pub const SESSION_KEY_ENV: &str = "SWITCHBOARD_BRIDGE_KEY";

/// Session ALPN: one handshake, then raw SSH protocol bytes.
pub const ALPN: &[u8] = b"swactor/bridge/1";
/// Enablement probe ALPN: host key + advertised accounts, no session.
pub const INFO_ALPN: &[u8] = b"swactor/bridge-info/1";

/// §6 bridge limits. One peer daemon enforces these across every connection.
pub const MAX_SESSIONS_PER_PEER: usize = 4;
pub const MAX_SESSIONS: usize = 16;
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
pub const SESSION_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Enforceable bridge session limits. The static wire bounds
/// ([`MAX_FRAME`] and [`MAX_ACCOUNTS`]) are deliberately not configurable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Concurrent bridge sessions served to one peer.
    pub sessions_per_peer: usize,
    /// Concurrent bridge sessions served to every peer.
    pub sessions_total: usize,
    /// Time from accepted stream to `Ready`.
    pub handshake: Duration,
    /// Silence on the SSH byte stream before teardown.
    pub idle: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            sessions_per_peer: MAX_SESSIONS_PER_PEER,
            sessions_total: MAX_SESSIONS,
            handshake: HANDSHAKE_TIMEOUT,
            idle: SESSION_IDLE_TIMEOUT,
        }
    }
}

impl Limits {
    /// Small budgets for tests and constrained embedders.
    pub fn tiny() -> Self {
        Self {
            sessions_per_peer: 2,
            sessions_total: 3,
            handshake: Duration::from_secs(1),
            idle: Duration::from_millis(100),
        }
    }
}

/// Which §6 capacity bound refused a session. Preflight and session-level
/// refusals share this classification and are always `Unavailable`; strict
/// mode maps that tier outcome to the existing hard failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capacity {
    PerPeer,
    Total,
}

impl Capacity {
    pub fn reason(self) -> &'static str {
        match self {
            Self::PerPeer => "bridge session limit reached for peer",
            Self::Total => "bridge session limit reached",
        }
    }

    /// The only refusal shape capacity may produce.
    pub fn reply(self) -> BridgeReply {
        BridgeReply::Unavailable {
            reason: self.reason().to_owned(),
        }
    }
}

impl std::fmt::Display for Capacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason())
    }
}

/// Point-in-time admission state for diagnostics and tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionSnapshot {
    pub active: usize,
    pub admitted: u64,
    pub refused: u64,
}

#[derive(Debug, Default)]
struct Admission {
    active: usize,
    per_peer: HashMap<[u8; 32], usize>,
}

#[derive(Debug, Default)]
struct Inner {
    admission: Mutex<Admission>,
    admitted: AtomicU64,
    refused: AtomicU64,
}

/// Shared bridge admission state. Clone it into every connection task; all
/// clones enforce the same per-peer and total bounds. The guard returned by
/// [`Sessions::begin`] releases its slot on drop, including on task abort.
#[derive(Clone, Debug, Default)]
pub struct Sessions {
    limits: Limits,
    inner: Arc<Inner>,
}

impl Sessions {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            inner: Arc::new(Inner::default()),
        }
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    fn admission(&self) -> MutexGuard<'_, Admission> {
        self.inner
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether a new session from `peer` could start right now. This is the
    /// `INFO_ALPN` preflight check; it reserves nothing, so the session-level
    /// [`Sessions::begin`] remains authoritative.
    pub fn available(&self, peer: &[u8; 32]) -> Result<(), Capacity> {
        let admission = self.admission();
        let count = admission.per_peer.get(peer).copied().unwrap_or(0);
        if count >= self.limits.sessions_per_peer {
            return Err(Capacity::PerPeer);
        }
        if admission.active >= self.limits.sessions_total {
            return Err(Capacity::Total);
        }
        Ok(())
    }

    /// Reserve one session slot. Refusals are counted; successful permits are
    /// released by `Drop`.
    pub fn begin(&self, peer: &[u8; 32]) -> Result<SessionPermit, Capacity> {
        let mut admission = self.admission();
        let refusal = if admission.per_peer.get(peer).copied().unwrap_or(0)
            >= self.limits.sessions_per_peer
        {
            Capacity::PerPeer
        } else if admission.active >= self.limits.sessions_total {
            Capacity::Total
        } else {
            admission.active += 1;
            *admission.per_peer.entry(*peer).or_insert(0) += 1;
            self.inner.admitted.fetch_add(1, Ordering::Relaxed);
            return Ok(SessionPermit {
                peer: *peer,
                inner: Arc::clone(&self.inner),
            });
        };
        self.inner.refused.fetch_add(1, Ordering::Relaxed);
        Err(refusal)
    }

    pub fn snapshot(&self) -> SessionSnapshot {
        let admission = self.admission();
        SessionSnapshot {
            active: admission.active,
            admitted: self.inner.admitted.load(Ordering::Relaxed),
            refused: self.inner.refused.load(Ordering::Relaxed),
        }
    }
}

/// One admitted bridge session. Dropping it releases the peer and total slot.
pub struct SessionPermit {
    peer: [u8; 32],
    inner: Arc<Inner>,
}

impl Drop for SessionPermit {
    fn drop(&mut self) {
        let mut admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        admission.active = admission.active.saturating_sub(1);
        let remove = match admission.per_peer.get_mut(&self.peer) {
            Some(count) => {
                *count = count.saturating_sub(1);
                *count == 0
            }
            None => false,
        };
        if remove {
            admission.per_peer.remove(&self.peer);
        }
    }
}

/// `<state>/ssh/known_hosts.managed`.
pub fn managed_known_hosts_at(state: &Path) -> PathBuf {
    key::managed_known_hosts_at(state)
}

/// The managed known_hosts path in the operator's application-data directory.
#[cfg(not(test))]
pub fn managed_known_hosts() -> anyhow::Result<PathBuf> {
    Ok(managed_known_hosts_at(&crate::default_state()?))
}

/// The exact `ProxyCommand=` value for a tier-2 invocation.
pub fn proxy_command(shim: &Path, target: &str) -> String {
    proxy::command(shim, target)
}

/// Resolve the target from a plan into a `ProxyCommand` value. Key-shaped
/// targets are node keys; named targets are resolved by the proxy through the
/// node's pinned `names.json`.
pub fn proxy_command_for(shim: &Path, plan: &super::Plan) -> Result<String, super::PlanError> {
    use super::Target;
    match plan.target.as_ref() {
        Some(Target::Key(key)) => Ok(proxy_command(shim, &key.to_string())),
        Some(Target::Name(name)) => Ok(proxy_command(shim, name)),
        None => Err(super::PlanError::Other(
            "bridge proxy needs a target".to_owned(),
        )),
    }
}

/// Create the ephemeral SSH identity for one tier-2 invocation. The caller
/// passes `-i <key.path>` to OpenSSH and sets [`SESSION_KEY_ENV`] for the proxy;
/// the proxy removes the file when the connection ends.
pub fn prepare_session_key(state: &Path) -> Result<SessionKey, KeyError> {
    key::create_session_key(state)
}

/// Invocation shape allowed on tier 2, independent of peer advertisement.
/// The planner must still check `Describe.bridge` and `Describe.accounts`.
pub fn preflight(host: &super::EffectiveHost, parsed: &super::ParsedInvocation) -> bool {
    if parsed.local_only {
        return false;
    }
    if host.port.is_some_and(|port| port != 22) {
        return false;
    }
    if host.proxy_jump.is_some() || host.proxy_command.is_some() {
        return false;
    }
    // The generated config sets `PermitRootLogin no`.
    if host.user.as_deref() == Some("root") {
        return false;
    }
    true
}

/// Peer-side static availability for `Describe.bridge`.
pub fn peer_available(config: &PeerConfig) -> bool {
    config.available()
}

/// Run the hidden `proxy` role. `args` excludes `proxy` when main passes the
/// tail; [`parse_args`] also accepts a leading `proxy` for direct testing.
#[cfg(not(test))]
pub async fn run_proxy(args: Vec<OsString>) -> anyhow::Result<i32> {
    proxy::run(args).await
}

#[cfg(not(test))]
pub use peer::{serve_probe_stream, serve_stream};
#[cfg(not(test))]
pub use proxy::{fetch_and_pin, fetch_info};

#[cfg(test)]
mod tests;
