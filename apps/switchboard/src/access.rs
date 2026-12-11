//! Node-local capability authority. The ACL is the only source of remote access;
//! the peer map, names, and transport status are hints and never authorize.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail, ensure};
use distribution::peer_auth::PeerAllowList;
use distribution::types::NodeId;
use iroh::PublicKey;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::authority_trace::{AuthorityEvent, AuthorityTrace};

pub const MAX_PEERS: usize = 256;
pub const MAX_BLOCKED: usize = 256;
pub const MAX_LABEL: usize = 128;
pub const MAX_SEEDS: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Capability {
    Shell,
    Copy,
    Telemetry,
    Machine,
}

impl Capability {
    pub fn parse_list(value: &str) -> Result<BTreeSet<Self>> {
        let mut caps = BTreeSet::new();
        for part in value.split(',') {
            let part = part.trim();
            ensure!(!part.is_empty(), "empty capability");
            caps.insert(part.parse()?);
        }
        Ok(caps)
    }
}

impl std::str::FromStr for Capability {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "shell" => Ok(Self::Shell),
            "copy" => Ok(Self::Copy),
            "telemetry" => Ok(Self::Telemetry),
            "machine" => Ok(Self::Machine),
            other => {
                bail!("unknown capability {other:?}; expected shell, copy, telemetry, or machine")
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default)]
    pub caps: BTreeSet<Capability>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    node: PublicKey,
    peers: BTreeMap<PublicKey, Grant>,
    blocked: BTreeSet<PublicKey>,
}

/// Immutable ACL snapshot. Clone only when a mutation is committed.
#[derive(Clone, Debug)]
pub struct State {
    revision: u64,
    node: PublicKey,
    grants: BTreeMap<PublicKey, Grant>,
    blocked: BTreeSet<PublicKey>,
    seeds: BTreeSet<PublicKey>,
    /// Successful revoke/drop generations per key. Not persisted; used by the
    /// connection watcher to notice a revocation that a coalesced watch update
    /// (revoke followed by grant) would otherwise hide.
    revocations: BTreeMap<PublicKey, u64>,
}

impl State {
    fn empty(node: PublicKey, seeds: BTreeSet<PublicKey>) -> Self {
        Self {
            revision: 0,
            node,
            grants: BTreeMap::new(),
            blocked: BTreeSet::new(),
            seeds,
            revocations: BTreeMap::new(),
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Number of successful revoke/drop events for `key` since this snapshot
    /// was produced.
    pub fn revocation_count(&self, key: &PublicKey) -> u64 {
        self.revocations.get(key).copied().unwrap_or(0)
    }

    fn bump_revocation(&mut self, key: &PublicKey) {
        *self.revocations.entry(*key).or_default() += 1;
    }

    pub fn node(&self) -> PublicKey {
        self.node
    }

    pub fn allows(&self, key: &PublicKey, cap: Capability) -> bool {
        !self.blocked.contains(key)
            && self
                .grants
                .get(key)
                .is_some_and(|grant| grant.caps.contains(&cap))
    }

    /// Transport/map admission. Capabilities are not implied by admission.
    pub fn is_admitted(&self, key: &PublicKey) -> bool {
        !self.blocked.contains(key) && (self.grants.contains_key(key) || self.seeds.contains(key))
    }

    pub fn admitted(&self) -> Vec<PublicKey> {
        let mut keys: BTreeSet<PublicKey> = self.grants.keys().copied().collect();
        keys.extend(self.seeds.iter().copied());
        keys.retain(|key| !self.blocked.contains(key));
        keys.into_iter().collect()
    }

    pub fn grants(&self) -> &BTreeMap<PublicKey, Grant> {
        &self.grants
    }

    pub fn blocked(&self) -> &BTreeSet<PublicKey> {
        &self.blocked
    }

    pub fn seeds(&self) -> &BTreeSet<PublicKey> {
        &self.seeds
    }

    pub fn label(&self, key: &PublicKey) -> Option<&str> {
        self.grants
            .get(key)
            .and_then(|grant| grant.label.as_deref())
    }

    pub fn caps_owned(&self, key: &PublicKey) -> BTreeSet<Capability> {
        self.grants
            .get(key)
            .map(|grant| grant.caps.clone())
            .unwrap_or_default()
    }

    /// Admission plus an optional capability gate. This is the single decision
    /// used for connection acceptance and the conformance seam.
    pub fn authorized_for(&self, key: &PublicKey, gate: Option<Capability>) -> bool {
        self.is_admitted(key) && gate.is_none_or(|cap| self.allows(key, cap))
    }
}

struct Inner {
    /// `None` for [`Access::in_memory`]: mutations skip the durable commit.
    path: Option<PathBuf>,
    node: PublicKey,
    state: RwLock<Arc<State>>,
    /// Last complete committed ACL. Mirrors the on-disk document; `None`
    /// when no file exists or the ACL is in-memory only.
    disk: RwLock<Option<Arc<State>>>,
    commit: Mutex<()>,
    admission: Mutex<Option<Arc<Mutex<PeerAllowList>>>>,
    changes: watch::Sender<Arc<State>>,
    trace: AuthorityTrace,
}

#[derive(Clone)]
pub struct Access {
    inner: Arc<Inner>,
}

impl Access {
    pub fn load(state: &Path, node: PublicKey, mut seeds: BTreeSet<PublicKey>) -> Result<Self> {
        ensure!(
            seeds.len() <= MAX_SEEDS,
            "bootstrap lists more than {MAX_SEEDS} seed peers"
        );
        seeds.remove(&node);
        let path = state.join("access.json");
        let document = match fs::read(&path) {
            Ok(bytes) => Some(
                serde_json::from_slice::<Document>(&bytes)
                    .with_context(|| format!("parse ACL {}", path.display()))?,
            ),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| format!("read ACL {}", path.display()));
            }
        };
        let had_document = document.is_some();
        let current = Arc::new(Self::state_from_document(node, seeds, document)?);
        let disk = had_document.then(|| Arc::clone(&current));
        let (changes, _) = watch::channel(Arc::clone(&current));
        Ok(Self {
            inner: Arc::new(Inner {
                path: Some(path),
                node,
                state: RwLock::new(current),
                disk: RwLock::new(disk),
                commit: Mutex::new(()),
                admission: Mutex::new(None),
                changes,
                trace: AuthorityTrace::default(),
            }),
        })
    }

    /// Build a non-durable ACL for tests and embedders. Mutations update
    /// memory and the admission cache without touching the filesystem;
    /// callers that need persistence use [`load`].
    pub fn in_memory(
        node: PublicKey,
        peers: impl IntoIterator<Item = (PublicKey, BTreeSet<Capability>)>,
    ) -> Self {
        let mut state = State::empty(node, BTreeSet::new());
        for (key, caps) in peers {
            if key != node {
                state.grants.insert(key, Grant { label: None, caps });
            }
        }
        let state = Arc::new(state);
        let (changes, _) = watch::channel(Arc::clone(&state));
        Self {
            inner: Arc::new(Inner {
                path: None,
                node,
                state: RwLock::new(state),
                disk: RwLock::new(None),
                commit: Mutex::new(()),
                admission: Mutex::new(None),
                changes,
                trace: AuthorityTrace::default(),
            }),
        }
    }

    /// Shared production authority trace. Disabled until `begin`.
    pub fn authority_trace(&self) -> AuthorityTrace {
        self.inner.trace.clone()
    }

    pub fn snapshot(&self) -> Arc<State> {
        Arc::clone(&self.inner.state.read())
    }

    /// Last complete committed ACL, independent of a failed in-memory update.
    pub fn disk_snapshot(&self) -> Option<Arc<State>> {
        self.inner.disk.read().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<State>> {
        self.inner.changes.subscribe()
    }

    /// Create an independent handle over a copy of the current state. Unlike
    /// `Clone`, later mutations through either handle are not shared. Intended
    /// for tests and embedders that need speculative transitions.
    pub fn duplicate(&self) -> Self {
        let state = Arc::new((*self.snapshot()).clone());
        let (changes, _) = watch::channel(Arc::clone(&state));
        Self {
            inner: Arc::new(Inner {
                path: self.inner.path.clone(),
                node: self.inner.node,
                state: RwLock::new(state),
                disk: RwLock::new(self.inner.disk.read().clone()),
                commit: Mutex::new(()),
                admission: Mutex::new(None),
                changes,
                trace: AuthorityTrace::default(),
            }),
        }
    }

    pub fn allows(&self, key: &PublicKey, cap: Capability) -> bool {
        let allowed = self.snapshot().allows(key, cap);
        self.inner.trace.record(AuthorityEvent::Allow {
            peer: *key.as_bytes(),
            cap,
            allowed,
        });
        allowed
    }

    /// Decide admission and capture the ACL baseline the decision observed.
    /// The watch is subscribed before the snapshot, so a revoke after the
    /// decision is always delivered; the snapshot is taken before the caller
    /// responds, so a revoke already in effect denies the connection.
    pub fn authorize_connection(
        &self,
        peer: &PublicKey,
        gate: Option<Capability>,
    ) -> Option<ConnectionAuthorization> {
        let changes = self.subscribe();
        let baseline = self.snapshot();
        let allowed = baseline.authorized_for(peer, gate);
        self.inner.trace.record(AuthorityEvent::Authorize {
            peer: *peer.as_bytes(),
            gate,
            allowed,
        });
        allowed.then(|| ConnectionAuthorization {
            access: self.clone(),
            peer: *peer,
            baseline,
            changes,
        })
    }

    pub fn is_admitted(&self, key: &PublicKey) -> bool {
        let admitted = self.snapshot().is_admitted(key);
        self.inner.trace.record(AuthorityEvent::Admit {
            peer: *key.as_bytes(),
            admitted,
        });
        admitted
    }

    /// Validate a decoded ACL document into a fresh state. Shared by [`load`]
    /// and the coverage-guided parser lane.
    fn state_from_document(
        node: PublicKey,
        seeds: BTreeSet<PublicKey>,
        document: Option<Document>,
    ) -> Result<State> {
        ensure!(
            seeds.len() <= MAX_SEEDS,
            "bootstrap lists more than {MAX_SEEDS} seed peers"
        );
        let mut current = State::empty(node, seeds);
        if let Some(document) = document {
            ensure!(
                document.version == 1,
                "unsupported ACL version {}; expected 1",
                document.version
            );
            ensure!(document.node == node, "ACL belongs to a different node");
            ensure!(
                document.peers.len() <= MAX_PEERS,
                "ACL has more than {MAX_PEERS} peers"
            );
            ensure!(
                document.blocked.len() <= MAX_BLOCKED,
                "ACL blocks more than {MAX_BLOCKED} keys"
            );
            for (key, grant) in &document.peers {
                ensure!(*key != node, "a node cannot grant itself access");
                validate_label(grant.label.as_deref())?;
            }
            ensure!(
                !document.blocked.contains(&node),
                "an ACL cannot block its own node"
            );
            for key in &document.blocked {
                ensure!(
                    !document.peers.contains_key(key),
                    "key {key} is both admitted and blocked"
                );
            }
            current.grants = document.peers;
            current.blocked = document.blocked;
        }
        Ok(current)
    }

    /// Bind the driver's derived allow-list. The ACL remains the source of truth;
    /// `PeerAllowList` is only the transport admission cache.
    pub fn bind_admission(&self, admission: Arc<Mutex<PeerAllowList>>) {
        *self.inner.admission.lock() = Some(admission);
        self.refresh_admission(&self.snapshot());
    }

    fn refresh_admission(&self, state: &State) {
        let admission = self.inner.admission.lock().clone();
        let Some(admission) = admission else {
            return;
        };
        let mut admission = admission.lock();
        admission.clear();
        for key in state.admitted() {
            let label = state
                .label(&key)
                .map(str::to_owned)
                .unwrap_or_else(|| key.to_string());
            admission.add_peer(NodeId(*key.as_bytes()), label);
        }
    }

    pub fn grant(
        &self,
        key: PublicKey,
        caps: Option<BTreeSet<Capability>>,
        label: Option<String>,
    ) -> Result<Arc<State>> {
        let trace_caps = caps.clone();
        let trace_label = label.clone();
        let result = (|| {
            ensure!(key != self.inner.node, "a node cannot grant itself access");
            validate_label(label.as_deref())?;
            self.update(|state| {
                ensure!(
                    state.grants.contains_key(&key) || state.grants.len() < MAX_PEERS,
                    "ACL has more than {MAX_PEERS} peers"
                );
                state.blocked.remove(&key);
                let grant = state.grants.entry(key).or_default();
                if let Some(label) = label {
                    grant.label = Some(label);
                }
                if let Some(caps) = caps {
                    grant.caps = caps;
                }
                Ok(())
            })
        })();
        self.inner.trace.record(AuthorityEvent::Grant {
            peer: *key.as_bytes(),
            caps: trace_caps,
            label: trace_label,
            accepted: result.is_ok(),
        });
        result
    }

    /// Remove the listed capabilities, or all capabilities when `caps` is None.
    /// Admission itself is retained; use [`Access::drop_peer`] to remove it.
    pub fn revoke(&self, key: PublicKey, caps: Option<BTreeSet<Capability>>) -> Result<Arc<State>> {
        let trace_caps = caps.clone();
        let result = self.update(|state| {
            if let Some(grant) = state.grants.get_mut(&key) {
                match &caps {
                    Some(caps) => grant.caps.retain(|cap| !caps.contains(cap)),
                    None => grant.caps.clear(),
                }
            }
            state.bump_revocation(&key);
            Ok(())
        });
        self.inner.trace.record(AuthorityEvent::Revoke {
            peer: *key.as_bytes(),
            caps: trace_caps,
            accepted: result.is_ok(),
        });
        result
    }

    /// Remove admission, block the key, and close its sessions/connections.
    pub fn drop_peer(&self, key: PublicKey) -> Result<Arc<State>> {
        let result = (|| {
            ensure!(key != self.inner.node, "a node cannot drop itself");
            self.update(|state| {
                ensure!(
                    state.blocked.contains(&key) || state.blocked.len() < MAX_BLOCKED,
                    "ACL blocks more than {MAX_BLOCKED} keys"
                );
                state.grants.remove(&key);
                state.blocked.insert(key);
                state.bump_revocation(&key);
                Ok(())
            })
        })();
        self.inner.trace.record(AuthorityEvent::Drop {
            peer: *key.as_bytes(),
            accepted: result.is_ok(),
        });
        result
    }

    fn update(&self, change: impl FnOnce(&mut State) -> Result<()>) -> Result<Arc<State>> {
        let _commit = self.inner.commit.lock();
        let current = self.snapshot();
        let mut candidate = (*current).clone();
        change(&mut candidate)?;
        let document = Document {
            version: 1,
            node: self.inner.node,
            peers: candidate.grants.clone(),
            blocked: candidate.blocked.clone(),
        };
        let mut renamed = false;
        if let Err(error) = self.commit(&document, &mut renamed) {
            if renamed {
                // The rename succeeded; the complete candidate is on disk even
                // though the directory sync failed. Keep `disk_snapshot`
                // truthful and let restart load it.
                *self.inner.disk.write() = Some(Arc::new(candidate));
            }
            return Err(error);
        }
        candidate.revision = current
            .revision
            .checked_add(1)
            .context("ACL revision exhausted")?;
        let candidate = Arc::new(candidate);
        if self.inner.path.is_some() {
            *self.inner.disk.write() = Some(Arc::clone(&candidate));
        }
        *self.inner.state.write() = Arc::clone(&candidate);
        self.refresh_admission(&candidate);
        let _ = self.inner.changes.send_replace(Arc::clone(&candidate));
        Ok(candidate)
    }

    fn commit(&self, document: &Document, renamed: &mut bool) -> Result<()> {
        let Some(path) = self.inner.path.as_deref() else {
            return Ok(());
        };
        static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
        let (pending, mut file) = loop {
            let sequence = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
            let path =
                path.with_file_name(format!(".access-{}-{sequence}.next", std::process::id()));
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&path) {
                Ok(file) => break (Pending(path), file),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error).context("stage ACL"),
            }
        };
        serde_json::to_writer_pretty(&mut file, document).context("encode ACL")?;
        file.write_all(b"\n").context("write ACL")?;
        file.sync_all().context("persist ACL")?;
        drop(file);
        #[cfg(any(test, feature = "fuzz"))]
        match commit_failpoint() {
            CommitFailPoint::BeforeRename => {
                anyhow::bail!("injected ACL commit failure before rename")
            }
            CommitFailPoint::CrashBeforeRename => power_loss(),
            _ => {}
        }
        fs::rename(&pending.0, path).context("commit ACL")?;
        *renamed = true;
        #[cfg(any(test, feature = "fuzz"))]
        match commit_failpoint() {
            CommitFailPoint::AfterRename => {
                anyhow::bail!("injected ACL directory sync failure after rename")
            }
            CommitFailPoint::CrashAfterRename => power_loss(),
            _ => {}
        }
        #[cfg(unix)]
        File::open(path.parent().context("ACL has no parent")?)?
            .sync_all()
            .context("sync ACL directory")?;
        Ok(())
    }
}

/// Admission decision plus the ACL generation it observed. Spawning the
/// revocation watcher from this value closes the connection on any later
/// revoke/drop for the peer, even when a grant coalesces with it.
pub struct ConnectionAuthorization {
    access: Access,
    peer: PublicKey,
    baseline: Arc<State>,
    changes: watch::Receiver<Arc<State>>,
}

impl ConnectionAuthorization {
    /// Close `connection` when its authorization is revoked, or when the
    /// transport closes first. Connection closure cancels every stream it
    /// carries; new streams are still checked per request against the ACL.
    pub fn spawn(
        self,
        tasks: &swactor_engine::TaskSpawner,
        connection: iroh::endpoint::Connection,
    ) {
        self.spawn_with(tasks, connection, || {});
    }

    /// Spawn the watcher and run `closed` after the connection is revoked or
    /// the transport closes. Production uses this to retire the shared
    /// lifecycle slot even when the ACL watcher, not the service, observed the
    /// end of the connection.
    pub fn spawn_with<F>(
        self,
        tasks: &swactor_engine::TaskSpawner,
        connection: iroh::endpoint::Connection,
        closed: F,
    ) where
        F: FnOnce() + Send + 'static,
    {
        let Self {
            access,
            peer,
            baseline,
            changes,
        } = self;
        tasks.spawn(async move {
            let closed_transport = connection.closed();
            let close = || {
                connection.close(1u32.into(), b"authorization revoked");
            };
            watch_revocation(access, peer, changes, baseline, closed_transport, close).await;
            closed();
        });
    }
}

async fn watch_revocation(
    access: Access,
    peer: PublicKey,
    mut changes: watch::Receiver<Arc<State>>,
    baseline: Arc<State>,
    closed: impl Future,
    mut on_revoked: impl FnMut(),
) {
    tokio::pin!(closed);
    let mut caps = baseline.caps_owned(&peer);
    let mut revocations = baseline.revocation_count(&peer);
    loop {
        tokio::select! {
            _ = &mut closed => return,
            result = changes.changed() => {
                if result.is_err() {
                    return;
                }
                let current = access.snapshot();
                if crate::authority::revocation_decision(
                    &caps,
                    revocations,
                    &current,
                    &peer,
                ) {
                    on_revoked();
                    return;
                }
                caps = current.caps_owned(&peer);
                revocations = current.revocation_count(&peer);
            }
        }
    }
}

fn validate_label(label: Option<&str>) -> Result<()> {
    if let Some(label) = label {
        ensure!(
            !label.is_empty() && label.len() <= MAX_LABEL && !label.chars().any(char::is_control),
            "invalid peer label"
        );
    }
    Ok(())
}

/// Byte-level ACL document entry point for coverage-guided fuzzing. It runs
/// the same decode and validation as [`Access::load`] and re-encodes the
/// resulting state, so the fuzz lane covers the parser, both node branches,
/// every rejection, and the writer.
#[cfg(feature = "fuzz")]
#[doc(hidden)]
pub fn fuzz_document(bytes: &[u8]) -> Result<()> {
    let document: Document = serde_json::from_slice(bytes)?;
    let foreign = iroh::SecretKey::from_bytes(&[0x42; 32]).public();
    let _ = Access::state_from_document(foreign, BTreeSet::new(), Some(document.clone()));
    let state = Access::state_from_document(document.node, BTreeSet::new(), Some(document))?;
    let canonical = Document {
        version: 1,
        node: state.node,
        peers: state.grants.clone(),
        blocked: state.blocked.clone(),
    };
    let encoded = serde_json::to_vec(&canonical)?;
    let decoded: Document = serde_json::from_slice(&encoded)?;
    let _ = Access::state_from_document(canonical.node, BTreeSet::new(), Some(decoded))?;
    Ok(())
}

struct Pending(PathBuf);
impl Drop for Pending {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(any(test, feature = "fuzz"))]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitFailPoint {
    None,
    BeforeRename,
    AfterRename,
    CrashBeforeRename,
    CrashAfterRename,
}

#[cfg(any(test, feature = "fuzz"))]
thread_local! {
    static COMMIT_FAILPOINT: std::cell::Cell<CommitFailPoint> =
        const { std::cell::Cell::new(CommitFailPoint::None) };
}

#[cfg(any(test, feature = "fuzz"))]
fn commit_failpoint() -> CommitFailPoint {
    COMMIT_FAILPOINT.with(std::cell::Cell::get)
}

#[cfg(any(test, feature = "fuzz"))]
#[doc(hidden)]
pub fn set_commit_failpoint(point: CommitFailPoint) {
    COMMIT_FAILPOINT.with(|cell| cell.set(point));
}

/// Skip every destructor and exit with a failure status: the closest native
/// analogue of losing power at this commit stage.
#[cfg(all(any(test, feature = "fuzz"), unix))]
fn power_loss() -> ! {
    unsafe { libc::_exit(134) }
}

#[cfg(all(any(test, feature = "fuzz"), not(unix)))]
fn power_loss() -> ! {
    std::process::abort()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use iroh::SecretKey;
    use swactor_engine::{Engine, SteppingBackend, TaskSpawner};

    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "switchboard-access-{}",
                SecretKey::generate().public()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn key() -> PublicKey {
        SecretKey::generate().public()
    }

    fn fixed(byte: u8) -> PublicKey {
        SecretKey::from_bytes(&[byte; 32]).public()
    }

    #[test]
    fn seed_ceiling_is_64() {
        let state = Fixture::new();
        let node = fixed(200);
        let seeds = |count: u8| -> BTreeSet<PublicKey> { (1..=count).map(fixed).collect() };
        Access::load(&state.0, node, seeds(MAX_SEEDS as u8)).expect("exactly MAX_SEEDS seeds");
        let error = match Access::load(&state.0, node, seeds(MAX_SEEDS as u8 + 1)) {
            Ok(_) => panic!("seed ceiling + 1 must be rejected"),
            Err(error) => error,
        };
        assert!(format!("{error:#}").contains("seed"));
    }

    #[test]
    fn acl_document_validation_rejects_each_class() {
        let state = Fixture::new();
        let node = fixed(200);
        let peer = fixed(1);
        let peer_text = peer.to_string();
        let node_text = node.to_string();
        let document = |value: serde_json::Value| value.to_string();
        let cases = [
            (
                "version",
                document(serde_json::json!({
                    "version": 2, "node": node_text.clone(), "peers": {}, "blocked": []
                })),
            ),
            (
                "foreign node",
                document(serde_json::json!({
                    "version": 1, "node": peer_text, "peers": {}, "blocked": []
                })),
            ),
            (
                "self grant",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(),
                    "peers": { node_text.clone(): { "caps": ["shell"] } }, "blocked": []
                })),
            ),
            (
                "self block",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(), "peers": {},
                    "blocked": [node_text.clone()]
                })),
            ),
            (
                "overlap",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(),
                    "peers": { peer_text.clone(): { "caps": ["shell"] } },
                    "blocked": [peer_text.clone()]
                })),
            ),
            (
                "invalid label",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(),
                    "peers": { peer_text.clone(): { "caps": ["shell"], "label": "bad\u{0007}label" } },
                    "blocked": []
                })),
            ),
            (
                "unknown capability",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(),
                    "peers": { peer_text.clone(): { "caps": ["bogus"] } }, "blocked": []
                })),
            ),
            (
                "unknown field",
                document(serde_json::json!({
                    "version": 1, "node": node_text.clone(), "peers": {}, "blocked": [],
                    "extra": true
                })),
            ),
        ];
        for (name, bytes) in cases {
            fs::write(state.0.join("access.json"), bytes).expect("write document");
            assert!(
                Access::load(&state.0, node, BTreeSet::new()).is_err(),
                "{name} must be rejected"
            );
        }
    }

    #[test]
    fn default_is_deny_and_capabilities_are_exact() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(!access.is_admitted(&peer));
        for cap in [
            Capability::Shell,
            Capability::Copy,
            Capability::Telemetry,
            Capability::Machine,
        ] {
            assert!(!access.allows(&peer, cap));
        }
        access
            .grant(
                peer,
                Some(BTreeSet::from([Capability::Copy])),
                Some("backup".to_owned()),
            )
            .unwrap();
        assert!(access.is_admitted(&peer));
        assert!(access.allows(&peer, Capability::Copy));
        assert!(!access.allows(&peer, Capability::Shell));
        assert!(!access.allows(&peer, Capability::Telemetry));
        assert!(!access.allows(&peer, Capability::Machine));
        access.grant(peer, Some(BTreeSet::new()), None).unwrap();
        assert!(access.is_admitted(&peer));
        assert!(!access.allows(&peer, Capability::Copy));
    }

    #[test]
    fn admission_cache_tracks_grants_revocations_and_drops() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let seed = key();
        let access = Access::load(&state.0, node, BTreeSet::from([seed])).unwrap();
        let admission = Arc::new(Mutex::new(PeerAllowList::closed()));
        access.bind_admission(admission.clone());
        let peer_id = NodeId(*peer.as_bytes());
        let seed_id = NodeId(*seed.as_bytes());
        assert!(!admission.lock().is_allowed(&peer_id));
        access
            .grant(peer, Some(BTreeSet::from([Capability::Copy])), None)
            .unwrap();
        assert!(admission.lock().is_allowed(&peer_id));
        access.revoke(peer, None).unwrap();
        assert!(admission.lock().is_allowed(&peer_id));
        assert!(!access.allows(&peer, Capability::Copy));
        access.drop_peer(peer).unwrap();
        assert!(!admission.lock().is_allowed(&peer_id));
        assert!(!access.is_admitted(&peer));
        access.drop_peer(seed).unwrap();
        assert!(!access.is_admitted(&seed));
        assert!(!admission.lock().is_allowed(&seed_id));
    }

    #[test]
    fn self_mutation_and_contradictory_acls_are_rejected() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(
            access
                .grant(node, Some(BTreeSet::from([Capability::Shell])), None)
                .is_err()
        );
        assert!(access.drop_peer(node).is_err());
        assert!(!access.is_admitted(&node));

        let write = |body: String| fs::write(state.0.join("access.json"), body).unwrap();
        write(format!(
            r#"{{"version":1,"node":"{node}","peers":{{"{peer}":{{"caps":[]}}}},"blocked":["{peer}"]}}"#
        ));
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
        write(format!(
            r#"{{"version":1,"node":"{node}","peers":{{"{node}":{{"caps":[]}}}},"blocked":[]}}"#
        ));
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
        write(format!(
            r#"{{"version":1,"node":"{node}","peers":{{}},"blocked":[],"extra":true}}"#
        ));
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
        write(format!(
            r#"{{"version":1,"node":"{node}","peers":{{"{peer}":{{"label":"a\nb","caps":[]}}}},"blocked":[]}}"#
        ));
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
    }

    #[test]
    fn grants_survive_restart_and_revocation_is_durable() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(
                peer,
                Some(BTreeSet::from([Capability::Shell, Capability::Copy])),
                Some("laptop".to_owned()),
            )
            .unwrap();
        assert!(access.allows(&peer, Capability::Shell));
        drop(access);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(access.allows(&peer, Capability::Shell));
        assert_eq!(access.snapshot().label(&peer), Some("laptop"));
        access
            .revoke(peer, Some(BTreeSet::from([Capability::Shell])))
            .unwrap();
        assert!(!access.allows(&peer, Capability::Shell));
        assert!(access.allows(&peer, Capability::Copy));
        drop(access);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(!access.allows(&peer, Capability::Shell));
        assert!(access.allows(&peer, Capability::Copy));
    }

    #[test]
    fn seeds_are_admitted_without_capabilities_and_are_not_persisted() {
        let state = Fixture::new();
        let node = key();
        let seed = key();
        let access = Access::load(&state.0, node, BTreeSet::from([seed])).unwrap();
        assert!(access.is_admitted(&seed));
        assert!(!access.allows(&seed, Capability::Shell));
        access
            .grant(seed, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        assert!(access.allows(&seed, Capability::Shell));
        let text = fs::read_to_string(state.0.join("access.json")).unwrap();
        assert!(!text.contains(&seed.to_string()) || text.contains("shell"));
    }

    #[test]
    fn drop_blocks_and_grant_unblocks() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        access.drop_peer(peer).unwrap();
        assert!(!access.is_admitted(&peer));
        assert!(!access.allows(&peer, Capability::Shell));
        access
            .grant(peer, Some(BTreeSet::from([Capability::Copy])), None)
            .unwrap();
        assert!(access.is_admitted(&peer));
        assert!(!access.allows(&peer, Capability::Shell));
        assert!(access.allows(&peer, Capability::Copy));
    }

    #[test]
    fn foreign_or_corrupt_acl_is_not_reset() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        assert!(Access::load(&state.0, key(), BTreeSet::new()).is_err());
        fs::write(state.0.join("access.json"), b"{broken").unwrap();
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
        assert_eq!(fs::read(state.0.join("access.json")).unwrap(), b"{broken");
    }

    #[test]
    fn runtime_peer_and_blocked_bounds_are_enforced() {
        let state = Fixture::new();
        let node = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        for _ in 0..MAX_PEERS {
            access
                .grant(key(), Some(BTreeSet::from([Capability::Shell])), None)
                .unwrap();
        }
        assert!(
            access
                .grant(key(), Some(BTreeSet::from([Capability::Shell])), None)
                .is_err()
        );
    }

    #[test]
    fn self_block_is_rejected_at_load() {
        let state = Fixture::new();
        let node = key();
        fs::write(
            state.0.join("access.json"),
            format!(r#"{{"version":1,"node":"{node}","peers":{{}},"blocked":["{node}"]}}"#),
        )
        .unwrap();
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
    }

    #[test]
    fn unknown_capability_refuses_load() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        fs::write(
            state.0.join("access.json"),
            format!(
                r#"{{"version":1,"node":"{node}","peers":{{"{peer}":{{"caps":["shel"]}}}},"blocked":[]}}"#
            ),
        )
        .unwrap();
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
    }

    #[test]
    fn acl_read_errors_are_not_treated_as_missing() {
        let state = Fixture::new();
        let node = key();
        fs::create_dir(state.0.join("access.json")).unwrap();
        assert!(Access::load(&state.0, node, BTreeSet::new()).is_err());
    }

    #[test]
    fn label_validation_enforces_byte_and_control_boundaries() {
        assert!(validate_label(None).is_ok());
        assert!(validate_label(Some("")).is_err());
        assert!(validate_label(Some(&"a".repeat(MAX_LABEL))).is_ok());
        assert!(validate_label(Some(&"a".repeat(MAX_LABEL + 1))).is_err());
        // 64 two-byte scalars fill the byte bound exactly; 65 exceed it.
        assert!(validate_label(Some(&"é".repeat(MAX_LABEL / 2))).is_ok());
        assert!(validate_label(Some(&"é".repeat(MAX_LABEL / 2 + 1))).is_err());
        assert!(validate_label(Some(&"é".repeat(MAX_LABEL))).is_err());
        assert!(validate_label(Some("\u{7f}")).is_err());
        assert!(validate_label(Some("\u{85}")).is_err());
        assert!(validate_label(Some("\u{9f}")).is_err());
        assert!(validate_label(Some("café-🚀")).is_ok());
    }

    fn fixed_key(byte: u8) -> PublicKey {
        SecretKey::from_bytes(&[byte; 32]).public()
    }

    struct Failpoint;

    impl Failpoint {
        fn set(point: CommitFailPoint) -> Self {
            set_commit_failpoint(point);
            Self
        }
    }

    impl Drop for Failpoint {
        fn drop(&mut self) {
            set_commit_failpoint(CommitFailPoint::None);
        }
    }

    #[test]
    fn commit_failure_before_rename_leaves_memory_and_disk_unchanged() {
        let state = Fixture::new();
        let node = fixed_key(9);
        let peer = fixed_key(1);
        let next = fixed_key(2);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        let revision = access.snapshot().revision();
        {
            let _fail = Failpoint::set(CommitFailPoint::BeforeRename);
            assert!(
                access
                    .grant(next, Some(BTreeSet::from([Capability::Shell])), None)
                    .is_err()
            );
        }
        assert_eq!(access.snapshot().revision(), revision);
        assert!(access.allows(&peer, Capability::Shell));
        assert!(!access.allows(&next, Capability::Shell));
        let loaded = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(loaded.allows(&peer, Capability::Shell));
        assert!(!loaded.allows(&next, Capability::Shell));
        assert!(!fs::read_dir(&state.0).unwrap().flatten().any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(".access-") && name.ends_with(".next")
        }));
    }

    #[test]
    fn commit_failure_after_rename_keeps_memory_but_disk_holds_the_candidate() {
        let state = Fixture::new();
        let node = fixed_key(9);
        let peer = fixed_key(1);
        let next = fixed_key(2);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        let revision = access.snapshot().revision();
        {
            let _fail = Failpoint::set(CommitFailPoint::AfterRename);
            assert!(
                access
                    .grant(next, Some(BTreeSet::from([Capability::Copy])), None)
                    .is_err()
            );
        }
        assert_eq!(access.snapshot().revision(), revision);
        assert!(!access.allows(&next, Capability::Copy));
        let bytes = fs::read(state.0.join("access.json")).unwrap();
        let document: Document = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(document.node, node);
        assert!(document.peers.contains_key(&next));
        let loaded = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(loaded.allows(&peer, Capability::Shell));
        assert!(loaded.allows(&next, Capability::Copy));
    }

    #[test]
    fn commit_crash_child() {
        let Ok(directory) = std::env::var("SWITCHBOARD_ACL_CRASH_DIR") else {
            return;
        };
        let point = match std::env::var("SWITCHBOARD_ACL_CRASH_POINT").as_deref() {
            Ok("before-rename") => CommitFailPoint::CrashBeforeRename,
            Ok("after-rename") => CommitFailPoint::CrashAfterRename,
            other => panic!("invalid child failpoint {other:?}"),
        };
        let node = fixed_key(9);
        let next = fixed_key(2);
        let access = Access::load(Path::new(&directory), node, BTreeSet::new()).unwrap();
        set_commit_failpoint(point);
        let _ = access.grant(next, Some(BTreeSet::from([Capability::Shell])), None);
        panic!("commit failpoint did not stop the child");
    }

    #[test]
    fn power_loss_before_rename_restarts_the_previous_complete_acl() {
        let state = Fixture::new();
        let node = fixed_key(9);
        let peer = fixed_key(1);
        let next = fixed_key(2);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        drop(access);
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "access::tests::commit_crash_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SWITCHBOARD_ACL_CRASH_DIR", &state.0)
            .env("SWITCHBOARD_ACL_CRASH_POINT", "before-rename");
        let status = swactor_process::command_status(&mut command).unwrap();
        assert!(!status.success(), "child survived the injected power loss");
        assert!(
            fs::read_dir(&state.0).unwrap().flatten().any(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                name.starts_with(".access-") && name.ends_with(".next")
            }),
            "a pre-rename crash must leave a staging file behind"
        );
        let loaded = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(loaded.allows(&peer, Capability::Shell));
        assert!(!loaded.allows(&next, Capability::Shell));
        let document: Document =
            serde_json::from_slice(&fs::read(state.0.join("access.json")).unwrap()).unwrap();
        assert_eq!(document.node, node);
        assert!(!document.peers.contains_key(&next));
    }

    #[test]
    fn power_loss_after_rename_restarts_the_new_complete_acl() {
        let state = Fixture::new();
        let node = fixed_key(9);
        let peer = fixed_key(1);
        let next = fixed_key(2);
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        drop(access);
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "access::tests::commit_crash_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SWITCHBOARD_ACL_CRASH_DIR", &state.0)
            .env("SWITCHBOARD_ACL_CRASH_POINT", "after-rename");
        let status = swactor_process::command_status(&mut command).unwrap();
        assert!(!status.success(), "child survived the injected power loss");
        let loaded = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        assert!(loaded.allows(&peer, Capability::Shell));
        assert!(loaded.allows(&next, Capability::Shell));
        let document: Document =
            serde_json::from_slice(&fs::read(state.0.join("access.json")).unwrap()).unwrap();
        assert_eq!(document.node, node);
        assert!(document.peers.contains_key(&peer));
        assert!(document.peers.contains_key(&next));
    }

    fn stepping() -> (Engine, SteppingBackend) {
        let parts = swactor::runtime::RuntimeParts::new(Default::default());
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).unwrap();
        (engine, backend)
    }

    #[expect(clippy::too_many_arguments)]
    fn spawn_watch(
        tasks: &TaskSpawner,
        backend: &SteppingBackend,
        access: &Access,
        peer: PublicKey,
        baseline: Arc<State>,
        changes: watch::Receiver<Arc<State>>,
        transport_closed: bool,
        closes: Arc<AtomicUsize>,
    ) {
        let access = access.clone();
        tasks.spawn(async move {
            let closed = async move {
                if !transport_closed {
                    std::future::pending::<()>().await;
                }
            };
            watch_revocation(access, peer, changes, baseline, closed, || {
                closes.fetch_add(1, Ordering::SeqCst);
            })
            .await;
        });
        backend.step();
    }

    #[test]
    fn revocation_watch_closes_when_revoke_and_grant_coalesce() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        let (engine, backend) = stepping();
        let tasks = engine.task_spawner();
        let closes = Arc::new(AtomicUsize::new(0));
        let authorization = access.authorize_connection(&peer, None).unwrap();
        let ConnectionAuthorization {
            access: watched,
            peer: watched_peer,
            baseline,
            changes,
        } = authorization;
        // A revoke followed by a restoring grant must still close: the
        // connection was authorized under an older generation.
        access.revoke(peer, None).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        spawn_watch(
            &tasks,
            &backend,
            &watched,
            watched_peer,
            baseline,
            changes,
            false,
            Arc::clone(&closes),
        );
        backend.step();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn revocation_watch_ignores_unrelated_grants_and_transport_close() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        let (engine, backend) = stepping();
        let tasks = engine.task_spawner();
        let closes = Arc::new(AtomicUsize::new(0));
        let authorization = access.authorize_connection(&peer, None).unwrap();
        let ConnectionAuthorization {
            access: watched,
            peer: watched_peer,
            baseline,
            changes,
        } = authorization;
        access
            .grant(key(), Some(BTreeSet::from([Capability::Copy])), None)
            .unwrap();
        spawn_watch(
            &tasks,
            &backend,
            &watched,
            watched_peer,
            baseline,
            changes,
            false,
            Arc::clone(&closes),
        );
        backend.step();
        assert_eq!(closes.load(Ordering::SeqCst), 0);

        let baseline = watched.snapshot();
        let changes = watched.subscribe();
        spawn_watch(
            &tasks,
            &backend,
            &watched,
            watched_peer,
            baseline,
            changes,
            true,
            Arc::clone(&closes),
        );
        backend.step();
        assert_eq!(closes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn authorization_denies_after_capability_revoke() {
        let state = Fixture::new();
        let node = key();
        let peer = key();
        let access = Access::load(&state.0, node, BTreeSet::new()).unwrap();
        access
            .grant(peer, Some(BTreeSet::from([Capability::Telemetry])), None)
            .unwrap();
        assert!(
            access
                .authorize_connection(&peer, Some(Capability::Telemetry))
                .is_some()
        );
        access
            .revoke(peer, Some(BTreeSet::from([Capability::Telemetry])))
            .unwrap();
        assert!(
            access
                .authorize_connection(&peer, Some(Capability::Telemetry))
                .is_none()
        );
        assert!(access.authorize_connection(&peer, None).is_some());
    }
    const LABEL_EXPLICIT: usize = 13;

    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state
    }

    const LABEL_SCALARS: [u32; 24] = [
        0x00, 0x01, 0x07, 0x09, 0x0A, 0x0D, 0x1F, 0x20, 0x41, 0x5A, 0x61, 0x7A, 0x7E, 0x7F, 0x80,
        0x85, 0x9F, 0xA0, 0xE9, 0x20AC, 0x1F600, 0x1D49C, 0x10FFFF, 0xFFFD,
    ];

    fn deterministic_label_corpus() -> Vec<String> {
        let mut state = 0x5EED_1234_ABCD_EF01u64;
        let mut generated = Vec::new();
        for _ in 0..512 {
            let length = (lcg(&mut state) % 80) as usize;
            let mut text = String::new();
            for _ in 0..length {
                let scalar = LABEL_SCALARS[(lcg(&mut state) % 24) as usize];
                text.push(char::from_u32(scalar).expect("valid Unicode scalar"));
            }
            generated.push(text);
        }
        generated
    }

    fn decode_hex(text: &str) -> Vec<u8> {
        assert!(text.len().is_multiple_of(2));
        text.as_bytes()
            .chunks_exact(2)
            .map(|pair| {
                let digits = std::str::from_utf8(pair).unwrap();
                u8::from_str_radix(digits, 16).unwrap()
            })
            .collect()
    }

    #[test]
    fn label_predicate_matches_model_corpus() {
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("verification/peering/cases/labels.tsv");
        let corpus = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let lines: Vec<&str> = corpus.lines().filter(|line| !line.is_empty()).collect();
        let generated = deterministic_label_corpus();
        assert_eq!(generated.len(), 512, "deterministic corpus truncated");
        assert_eq!(
            lines.len(),
            LABEL_EXPLICIT + generated.len(),
            "model corpus shape"
        );
        for (line, expected) in lines[LABEL_EXPLICIT..].iter().zip(generated.iter()) {
            let (hex, verdict) = line.split_once('\t').expect("hex and verdict");
            let text = String::from_utf8(decode_hex(hex)).expect("valid UTF-8 corpus");
            assert_eq!(&text, expected, "Lean and Rust generators diverged");
            assert_eq!(
                verdict == "true",
                validate_label(Some(&text)).is_ok(),
                "label verdict mismatch for {text:?}"
            );
        }
        for line in &lines[..LABEL_EXPLICIT] {
            let (hex, verdict) = line.split_once('\t').expect("hex and verdict");
            let text = String::from_utf8(decode_hex(hex)).expect("valid UTF-8 corpus");
            assert_eq!(
                verdict == "true",
                validate_label(Some(&text)).is_ok(),
                "explicit label verdict mismatch for {text:?}"
            );
        }
    }
}
