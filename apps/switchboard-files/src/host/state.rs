use std::{
    fs::{OpenOptions, TryLockError},
    io::{self, BufReader},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Mutex,
};

use crate::{Config, grant_bytes};
use anyhow::{Context, Result, anyhow, bail, ensure};
use iroh::{EndpointId, RelayUrl, SecretKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tempfile::NamedTempFile;

use super::Directory;

const STATE_FILE: &str = "state.json";

#[derive(Clone, Deserialize, Serialize)]
struct Stored {
    key: [u8; 32],
    relay: RelayUrl,
    allowed: Option<EndpointId>,
    pending: Option<[u8; 32]>,
}

struct Store(Directory);

impl Store {
    fn open(path: &Path) -> Result<Self> {
        let directory = Directory::open(path, 0o077)?;
        // The directory inode is the lifetime lock. Nothing unlinks or replaces it.
        match directory.file.try_lock() {
            Ok(()) => Ok(Self(directory)),
            Err(TryLockError::WouldBlock) => {
                bail!("host state is in use; stop the running host service first")
            }
            Err(TryLockError::Error(error)) => Err(error).context("lock host state"),
        }
    }

    fn load(&self) -> Result<Option<Stored>> {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.0.path.join(STATE_FILE))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("open host state"),
        };
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file()
                && metadata.uid() == self.0.file.metadata()?.uid()
                && metadata.mode() & 0o077 == 0
                && metadata.nlink() == 1,
            "host state must be a private regular file owned by the service user"
        );
        serde_json::from_reader(BufReader::new(file))
            .context("read host state")
            .map(Some)
    }

    fn load_required(&self) -> Result<Stored> {
        self.load()?
            .context("host state is not provisioned; run switchboard-files-host provision first")
    }

    fn replace(&self, record: &Stored) -> Result<()> {
        (|| {
            let mut tmp = NamedTempFile::new_in(&self.0.path)?;
            serde_json::to_writer(&mut tmp, record)?;
            tmp.as_file().sync_all()?;
            tmp.persist(self.0.path.join(STATE_FILE))?;
            Ok::<_, anyhow::Error>(())
        })()
        .context("replace host state")
    }

    fn sync(&self) -> Result<()> {
        self.0.file.sync_all().context("sync host state directory")
    }
}

pub(crate) fn provision(path: &Path, relay: RelayUrl) -> Result<Config> {
    Directory::create(path)?;
    let store = Store::open(path)?;
    let (key, allowed) = match store.load()? {
        Some(record) => (record.key, record.allowed),
        None => (SecretKey::generate().to_bytes(), None),
    };
    let bytes = SecretKey::generate().to_bytes();
    let record = Stored {
        key,
        relay,
        allowed,
        pending: Some(grant_hash(&bytes)),
    };
    store.replace(&record)?;
    store.sync()?;
    let mut grant = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        grant.push(char::from(HEX[usize::from(byte >> 4)]));
        grant.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    Ok(Config {
        host: SecretKey::from_bytes(&record.key).public(),
        relay: record.relay,
        grant,
    })
}

pub(crate) fn revoke(path: &Path) -> Result<()> {
    let store = Store::open(path)?;
    let mut record = store.load_required()?;
    if record.allowed.is_some() || record.pending.is_some() {
        record.allowed = None;
        record.pending = None;
        store.replace(&record)?;
        store.sync()?;
    }
    Ok(())
}

fn grant_hash(grant: &[u8; 32]) -> [u8; 32] {
    Sha256::digest(grant).into()
}

pub(crate) struct Authorization {
    store: Store,
    current: Mutex<Stored>,
}

impl Authorization {
    pub(crate) fn open(path: &Path) -> Result<(Self, SecretKey, RelayUrl)> {
        let store = Store::open(path)?;
        let record = store.load_required()?;
        let key = SecretKey::from_bytes(&record.key);
        let relay = record.relay.clone();
        let auth = Self {
            store,
            current: Mutex::new(record),
        };
        Ok((auth, key, relay))
    }

    pub(crate) fn allows(&self, peer: EndpointId, grant: Option<&str>) -> Result<bool> {
        let mut current = self
            .current
            .lock()
            .map_err(|_| anyhow!("pairing state is unavailable"))?;
        if let (Some(expected), Some(grant)) = (current.pending.as_ref(), grant)
            && let Ok(bytes) = grant_bytes(grant)
            && bool::from(expected.ct_eq(&grant_hash(&bytes)))
        {
            let mut claimed = current.clone();
            claimed.allowed = Some(peer);
            claimed.pending = None;
            self.store.replace(&claimed)?;
            // Once the rename succeeds, never allow another identity to claim this grant.
            *current = claimed;
            self.store.sync()?;
            return Ok(true);
        }
        Ok(current.allowed == Some(peer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_survives_restart_and_next_claim_replaces_identity() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("state");
        let relay: RelayUrl = "https://relay.example".parse()?;
        let first = provision(&path, relay.clone())?;
        let abandoned = provision(&path, relay.clone())?;
        let second = provision(&path, relay.clone())?;
        assert_eq!(first.host, second.host);
        let phone = SecretKey::generate().public();
        let impostor = SecretKey::generate().public();
        let (auth, _, _) = Authorization::open(&path)?;
        assert!(!auth.allows(phone, Some(&first.grant))?);
        assert!(!auth.allows(phone, Some(&abandoned.grant))?);
        assert!(auth.allows(phone, Some(&second.grant))?);
        assert!(!auth.allows(impostor, Some(&second.grant))?);
        assert!(provision(&path, relay.clone()).is_err());
        assert!(revoke(&path).is_err());
        drop(auth);

        let replacement = provision(&path, relay.clone())?;
        assert_eq!(first.host, replacement.host);
        let (auth, key, stored_relay) = Authorization::open(&path)?;
        assert_eq!(first.host, key.public());
        assert_eq!(relay, stored_relay);
        assert!(auth.allows(phone, None)?);
        assert!(!auth.allows(impostor, Some(&second.grant))?);
        assert!(auth.allows(impostor, Some(&replacement.grant))?);
        assert!(!auth.allows(phone, None)?);
        drop(auth);

        let unclaimed = provision(&path, relay)?;
        revoke(&path)?;
        let (auth, key, _) = Authorization::open(&path)?;
        assert_eq!(first.host, key.public());
        assert!(!auth.allows(impostor, None)?);
        assert!(!auth.allows(phone, Some(&unclaimed.grant))?);
        Ok(())
    }
}
