//! Node-local aliases. Discovery supplies a first-use candidate, never a replacement.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::fs::File;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, ensure};
use iroh::PublicKey;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    node: PublicKey,
    names: BTreeMap<String, PublicKey>,
}

pub struct NameBindings {
    path: PathBuf,
    document: Mutex<Document>,
}

impl NameBindings {
    pub fn load(state: &Path, node: PublicKey) -> Result<Self> {
        let path = state.join("names.json");
        let document: Document = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("read node name bindings")?,
            Err(error) if error.kind() == ErrorKind::NotFound => Document {
                version: 1,
                node,
                names: BTreeMap::new(),
            },
            Err(error) => return Err(error).context("read node name bindings"),
        };
        ensure!(
            document.version == 1,
            "unsupported node name bindings version"
        );
        ensure!(
            document.node == node,
            "name bindings belong to a different node"
        );
        for name in document.names.keys() {
            validate_name(name)?;
        }
        Ok(Self {
            path,
            document: Mutex::new(document),
        })
    }

    pub fn lookup(&self, name: &str) -> Option<PublicKey> {
        self.document.lock().names.get(name).copied()
    }

    /// All persisted aliases, sorted for canonical state projection.
    pub fn entries(&self) -> Vec<(String, PublicKey)> {
        self.document
            .lock()
            .names
            .iter()
            .map(|(name, key)| (name.clone(), *key))
            .collect()
    }

    /// Snapshot persisted bindings, including offline identities. Discovery labels
    /// are not included and cannot change these keys.
    #[cfg(all(not(test), feature = "machine"))]
    pub fn pinned(&self) -> Vec<(String, PublicKey)> {
        self.document
            .lock()
            .names
            .iter()
            .map(|(name, &peer)| (name.clone(), peer))
            .collect()
    }

    /// Called on engine-owned blocking work, never on an actor or async worker.
    pub fn remember(&self, name: String, peer: PublicKey) -> Result<PublicKey> {
        validate_name(&name)?;
        let mut document = self.document.lock();
        if let Some(existing) = document.names.get(&name) {
            ensure!(
                *existing == peer,
                "{name:?} is already bound to {existing}; use its public ID or explicitly forget the name"
            );
            return Ok(*existing);
        }
        document.names.insert(name.clone(), peer);
        if let Err(error) = self.commit(&document) {
            document.names.remove(&name);
            return Err(error);
        }
        // After rename, memory must agree with the committed file even if the
        // directory durability check fails. Never silently reassign that alias.
        self.sync_directory()?;
        Ok(peer)
    }

    /// Forgetting an alias does not revoke a node or affect existing sessions.
    pub fn forget(&self, name: &str) -> Result<()> {
        let mut document = self.document.lock();
        let Some(previous) = document.names.remove(name) else {
            return Ok(());
        };
        if let Err(error) = self.commit(&document) {
            document.names.insert(name.to_owned(), previous);
            return Err(error);
        }
        self.sync_directory()
    }

    fn commit(&self, document: &Document) -> Result<()> {
        static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
        let (pending, mut file) = loop {
            let sequence = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
            let path = self
                .path
                .with_file_name(format!(".names-{}-{sequence}.next", std::process::id(),));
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
                Err(error) => return Err(error).context("stage node name bindings"),
            }
        };
        serde_json::to_writer(&mut file, document).context("encode node name bindings")?;
        file.write_all(b"\n").context("write node name bindings")?;
        file.sync_all().context("persist node name bindings")?;
        drop(file);
        fs::rename(&pending.0, &self.path).context("commit node name bindings")?;
        Ok(())
    }

    fn sync_directory(&self) -> Result<()> {
        #[cfg(unix)]
        File::open(self.path.parent().expect("name binding file has a parent"))?
            .sync_all()
            .context("sync node state directory")?;
        Ok(())
    }
}

fn validate_name(name: &str) -> Result<()> {
    ensure!(!name.is_empty() && name.len() <= 256, "invalid device name");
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
                "switchboard-names-{}",
                SecretKey::generate().public(),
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

    #[test]
    fn aliases_survive_restart_and_never_accept_substitute_keys() {
        let state = Fixture::new();
        let node = SecretKey::generate().public();
        let original = SecretKey::generate().public();
        let substitute = SecretKey::generate().public();
        let names = NameBindings::load(&state.0, node).unwrap();
        assert_eq!(
            names.remember("desktop".to_owned(), original).unwrap(),
            original
        );
        drop(names);
        let names = NameBindings::load(&state.0, node).unwrap();
        assert_eq!(names.lookup("desktop"), Some(original));
        assert!(names.remember("desktop".to_owned(), substitute).is_err());
        assert_eq!(
            NameBindings::load(&state.0, node)
                .unwrap()
                .lookup("desktop"),
            Some(original)
        );
        names.forget("desktop").unwrap();
        assert_eq!(
            NameBindings::load(&state.0, node)
                .unwrap()
                .lookup("desktop"),
            None
        );
        names.remember("desktop".to_owned(), substitute).unwrap();
        assert_eq!(
            NameBindings::load(&state.0, node)
                .unwrap()
                .lookup("desktop"),
            Some(substitute)
        );
    }

    #[test]
    fn invalid_or_foreign_state_is_not_reset() {
        let state = Fixture::new();
        let node = SecretKey::generate().public();
        let names = NameBindings::load(&state.0, node).unwrap();
        names
            .remember("desktop".to_owned(), SecretKey::generate().public())
            .unwrap();
        assert!(NameBindings::load(&state.0, SecretKey::generate().public()).is_err());
        fs::write(state.0.join("names.json"), b"{broken").unwrap();
        assert!(NameBindings::load(&state.0, node).is_err());
        assert_eq!(fs::read(state.0.join("names.json")).unwrap(), b"{broken");
    }

    #[test]
    fn failed_commit_does_not_admit_an_unpersisted_alias() {
        let state = Fixture::new();
        let node = SecretKey::generate().public();
        let names = NameBindings::load(&state.0, node).unwrap();
        fs::create_dir(state.0.join("names.json")).unwrap();
        assert!(
            names
                .remember("desktop".to_owned(), SecretKey::generate().public())
                .is_err()
        );
        assert_eq!(names.lookup("desktop"), None);
        assert_eq!(fs::read_dir(&state.0).unwrap().count(), 1);
    }
}
