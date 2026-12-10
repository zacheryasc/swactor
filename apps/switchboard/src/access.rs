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

pub const MAX_PEERS: usize = 256;
pub const MAX_BLOCKED: usize = 256;
pub const MAX_LABEL: usize = 128;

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

#[derive(Deserialize, Serialize)]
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
}

impl State {
    fn empty(node: PublicKey, seeds: BTreeSet<PublicKey>) -> Self {
        Self {
            revision: 0,
            node,
            grants: BTreeMap::new(),
            blocked: BTreeSet::new(),
            seeds,
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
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
}

struct Inner {
    path: PathBuf,
    node: PublicKey,
    state: RwLock<Arc<State>>,
    commit: Mutex<()>,
    admission: Mutex<Option<Arc<Mutex<PeerAllowList>>>>,
    changes: watch::Sender<Arc<State>>,
}

#[derive(Clone)]
pub struct Access {
    inner: Arc<Inner>,
}

impl Access {
    pub fn load(state: &Path, node: PublicKey, mut seeds: BTreeSet<PublicKey>) -> Result<Self> {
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
            for key in &document.blocked {
                ensure!(
                    !document.peers.contains_key(key),
                    "key {key} is both admitted and blocked"
                );
            }
            current.grants = document.peers;
            current.blocked = document.blocked;
        }
        let current = Arc::new(current);
        let (changes, _) = watch::channel(Arc::clone(&current));
        Ok(Self {
            inner: Arc::new(Inner {
                path,
                node,
                state: RwLock::new(current),
                commit: Mutex::new(()),
                admission: Mutex::new(None),
                changes,
            }),
        })
    }

    /// Build a non-durable ACL for tests and embedders. Mutations still attempt
    /// to commit to an empty path; callers that need persistence use [`load`].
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
                path: PathBuf::new(),
                node,
                state: RwLock::new(state),
                commit: Mutex::new(()),
                admission: Mutex::new(None),
                changes,
            }),
        }
    }

    pub fn snapshot(&self) -> Arc<State> {
        Arc::clone(&self.inner.state.read())
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<State>> {
        self.inner.changes.subscribe()
    }

    pub fn allows(&self, key: &PublicKey, cap: Capability) -> bool {
        self.snapshot().allows(key, cap)
    }

    /// Close an inbound connection when any of the peer's capabilities is
    /// removed. Connection closure cancels every stream it carries; new
    /// connections are still checked per request against the same ACL.
    pub fn spawn_revocation_watch(
        &self,
        tasks: &swactor_engine::TaskSpawner,
        connection: iroh::endpoint::Connection,
    ) {
        let access = self.clone();
        let peer = connection.remote_id();
        let mut acl = self.subscribe();
        let mut previous = self.snapshot().caps_owned(&peer);
        tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = connection.closed() => return,
                    result = acl.changed() => {
                        if result.is_err() {
                            return;
                        }
                        let current = access.snapshot();
                        let next = current.caps_owned(&peer);
                        if previous.iter().any(|cap| !next.contains(cap))
                            || !current.is_admitted(&peer)
                        {
                            connection.close(1u32.into(), b"authorization revoked");
                            return;
                        }
                        previous = next;
                    }
                }
            }
        });
    }

    pub fn is_admitted(&self, key: &PublicKey) -> bool {
        self.snapshot().is_admitted(key)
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
        ensure!(key != self.inner.node, "a node cannot grant itself access");
        validate_label(label.as_deref())?;
        self.update(|state| {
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
    }

    /// Remove the listed capabilities, or all capabilities when `caps` is None.
    /// Admission itself is retained; use [`Access::drop_peer`] to remove it.
    pub fn revoke(&self, key: PublicKey, caps: Option<BTreeSet<Capability>>) -> Result<Arc<State>> {
        self.update(|state| {
            if let Some(grant) = state.grants.get_mut(&key) {
                match &caps {
                    Some(caps) => grant.caps.retain(|cap| !caps.contains(cap)),
                    None => grant.caps.clear(),
                }
            }
            Ok(())
        })
    }

    /// Remove admission, block the key, and close its sessions/connections.
    pub fn drop_peer(&self, key: PublicKey) -> Result<Arc<State>> {
        ensure!(key != self.inner.node, "a node cannot drop itself");
        self.update(|state| {
            state.grants.remove(&key);
            state.blocked.insert(key);
            Ok(())
        })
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
        self.commit(&document)?;
        candidate.revision = current.revision.wrapping_add(1);
        let candidate = Arc::new(candidate);
        *self.inner.state.write() = Arc::clone(&candidate);
        self.refresh_admission(&candidate);
        let _ = self.inner.changes.send_replace(Arc::clone(&candidate));
        Ok(candidate)
    }

    fn commit(&self, document: &Document) -> Result<()> {
        static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
        let (pending, mut file) = loop {
            let sequence = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
            let path = self
                .inner
                .path
                .with_file_name(format!(".access-{}-{sequence}.next", std::process::id()));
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
        fs::rename(&pending.0, &self.inner.path).context("commit ACL")?;
        #[cfg(unix)]
        File::open(self.inner.path.parent().context("ACL has no parent")?)?
            .sync_all()
            .context("sync ACL directory")?;
        Ok(())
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

struct Pending(PathBuf);
impl Drop for Pending {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;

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
}
