//! Local cache for the distributed peer map. This file is a validated cache,
//! never authority: corrupt state starts empty and never affects the ACL.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use distribution::crypto::Keypair;
use distribution::peer_record::{MAX_RECORDS, PeerRecord};
use distribution::peer_record_actor::{PeerMapNotify, PeerMapView};
use iroh::PublicKey;
use serde::{Deserialize, Serialize};
use swactor_engine::TaskSpawner;
use tokio::sync::mpsc;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    node: PublicKey,
    self_revision: u64,
    records: Vec<PeerRecord>,
}

pub struct LoadedPeerMap {
    pub self_revision: u64,
    pub records: Vec<PeerRecord>,
}

pub fn load(state: &Path, node: PublicKey) -> LoadedPeerMap {
    let path = state.join("peer-records.json");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return LoadedPeerMap {
                self_revision: 0,
                records: Vec::new(),
            };
        }
        Err(error) => {
            eprintln!(
                "Peer map {} unreadable ({error}); starting empty",
                path.display()
            );
            return LoadedPeerMap {
                self_revision: 0,
                records: Vec::new(),
            };
        }
    };
    let document: Document = match serde_json::from_slice(&bytes) {
        Ok(document) => document,
        Err(error) => {
            eprintln!(
                "Peer map {} invalid ({error}); starting empty",
                path.display()
            );
            return LoadedPeerMap {
                self_revision: 0,
                records: Vec::new(),
            };
        }
    };
    if document.version != 1 || document.node != node {
        eprintln!(
            "Peer map {} is foreign or unsupported; starting empty",
            path.display()
        );
        return LoadedPeerMap {
            self_revision: 0,
            records: Vec::new(),
        };
    }
    let mut records = BTreeMap::new();
    for record in document.records {
        if record.verify() {
            records.insert(record.node, record);
        }
    }
    let mut selected: Vec<_> = records.into_iter().collect();
    if selected.len() > MAX_RECORDS {
        // Deterministic excess drop: keep the self record first, then the
        // highest revisions, then the lowest node IDs.
        selected.sort_by(|(a, left), (b, right)| {
            let left_self = left.node.0 != *node.as_bytes();
            let right_self = right.node.0 != *node.as_bytes();
            left_self
                .cmp(&right_self)
                .then_with(|| right.revision.cmp(&left.revision))
                .then_with(|| a.0.cmp(&b.0))
        });
        selected.truncate(MAX_RECORDS);
    }
    let records: Vec<_> = selected.into_iter().map(|(_, record)| record).collect();
    let self_revision = records
        .iter()
        .find(|record| record.node.0 == *node.as_bytes())
        .map_or(document.self_revision, |record| {
            record.revision.max(document.self_revision)
        });
    LoadedPeerMap {
        self_revision,
        records,
    }
}

pub fn record_at(
    keypair: &Keypair,
    revision: u64,
    relay_url: Option<String>,
    name: &str,
) -> PeerRecord {
    let issued_at_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64);
    PeerRecord::signed(
        keypair,
        revision.max(1),
        relay_url,
        Vec::new(),
        Some(name.to_owned()),
        issued_at_unix_ms,
    )
}

pub fn self_record(
    keypair: &Keypair,
    revision: u64,
    driver: &iroh_driver::IrohDriver,
    name: &str,
) -> PeerRecord {
    record_at(
        keypair,
        revision,
        driver.home_relay_url().map(|url| url.to_string()),
        name,
    )
}

pub fn spawn_persistence(
    tasks: &TaskSpawner,
    state: PathBuf,
    node: PublicKey,
    view: PeerMapView,
) -> PeerMapNotify {
    spawn_persistence_inner(tasks, state, node, view, None)
}

/// Test-only variant that reports each committed write on `written`, so the
/// store language can await persistence without timing primitives.
#[cfg(test)]
pub fn spawn_observed_persistence(
    tasks: &TaskSpawner,
    state: PathBuf,
    node: PublicKey,
    view: PeerMapView,
    written: mpsc::UnboundedSender<()>,
) -> PeerMapNotify {
    spawn_persistence_inner(tasks, state, node, view, Some(written))
}

fn spawn_persistence_inner(
    tasks: &TaskSpawner,
    state: PathBuf,
    node: PublicKey,
    view: PeerMapView,
    written: Option<mpsc::UnboundedSender<()>>,
) -> PeerMapNotify {
    let (notify, mut notifications) = mpsc::unbounded_channel::<()>();
    tasks.spawn(async move {
        while notifications.recv().await.is_some() {
            // Coalesce a burst of merge notifications into one durable write.
            while notifications.try_recv().is_ok() {}
            let records: Vec<_> = view.read().values().cloned().collect();
            let self_revision = records
                .iter()
                .find(|record| record.node.0 == *node.as_bytes())
                .map_or(0, |record| record.revision);
            let document = Document {
                version: 1,
                node,
                self_revision,
                records,
            };
            if let Err(error) = commit(&state.join("peer-records.json"), &document) {
                eprintln!("Peer map cache not persisted: {error:#}");
            }
            if let Some(written) = &written {
                let _ = written.send(());
            }
        }
    });
    Arc::new(move || {
        let _ = notify.send(());
    })
}

fn commit(path: &Path, document: &Document) -> Result<()> {
    static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
    let pending = path.with_file_name(format!(
        ".peer-records-{}-{sequence}.next",
        std::process::id()
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&pending).context("stage peer map cache")?;
    serde_json::to_writer_pretty(&mut file, document).context("encode peer map cache")?;
    file.write_all(b"\n").context("write peer map cache")?;
    file.sync_all().context("persist peer map cache")?;
    drop(file);
    fs::rename(&pending, path).context("commit peer map cache")?;
    #[cfg(unix)]
    File::open(path.parent().context("peer map cache has no parent")?)?
        .sync_all()
        .context("sync peer map cache directory")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupt_foreign_and_unsupported_caches_start_empty() {
        let directory = tempfile::tempdir().unwrap();
        let key = distribution::crypto::Keypair::from_bytes(&[9; 32]);
        let node = iroh::PublicKey::from_bytes(&key.node_id().0).unwrap();
        let path = directory.path().join("peer-records.json");

        fs::write(&path, b"{not json").unwrap();
        assert!(load(directory.path(), node).records.is_empty());

        let foreign = iroh::PublicKey::from_bytes(
            &distribution::crypto::Keypair::from_bytes(&[8; 32])
                .node_id()
                .0,
        )
        .unwrap();
        let document = Document {
            version: 1,
            node: foreign,
            self_revision: 0,
            records: Vec::new(),
        };
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        assert!(load(directory.path(), node).records.is_empty());

        let document = Document {
            version: 2,
            node,
            self_revision: 0,
            records: Vec::new(),
        };
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        assert!(load(directory.path(), node).records.is_empty());
    }

    #[test]
    fn unreadable_cache_starts_empty() {
        let directory = tempfile::tempdir().unwrap();
        let key = distribution::crypto::Keypair::from_bytes(&[9; 32]);
        let node = iroh::PublicKey::from_bytes(&key.node_id().0).unwrap();
        fs::create_dir(directory.path().join("peer-records.json")).unwrap();
        assert!(load(directory.path(), node).records.is_empty());
    }

    #[test]
    fn invalid_records_are_skipped_and_revision_falls_back() {
        let directory = tempfile::tempdir().unwrap();
        let self_key = distribution::crypto::Keypair::from_bytes(&[9; 32]);
        let node = iroh::PublicKey::from_bytes(&self_key.node_id().0).unwrap();
        let mut bad = record_at(
            &distribution::crypto::Keypair::from_bytes(&[8; 32]),
            2,
            None,
            "bad",
        );
        bad.revision += 1;
        let document = Document {
            version: 1,
            node,
            self_revision: 7,
            records: vec![record_at(&self_key, 1, None, "self"), bad],
        };
        let path = directory.path().join("peer-records.json");
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        let loaded = load(directory.path(), node);
        assert_eq!(loaded.records.len(), 1);
        assert_eq!(loaded.self_revision, 7);
    }

    #[test]
    fn excess_cache_records_are_dropped_deterministically_and_keep_self() {
        let directory = tempfile::tempdir().unwrap();
        let self_key = distribution::crypto::Keypair::from_bytes(&[9; 32]);
        let node = iroh::PublicKey::from_bytes(&self_key.node_id().0).unwrap();
        let mut records = Vec::new();
        let own = record_at(&self_key, 5, None, "self");
        records.push(own.clone());
        for index in 0u8..=255 {
            if index == 9 {
                continue;
            }
            let key = distribution::crypto::Keypair::from_bytes(&[index; 32]);
            records.push(record_at(&key, u64::from(index), None, "peer"));
        }
        let document = Document {
            version: 1,
            node,
            self_revision: 5,
            records,
        };
        let path = directory.path().join("peer-records.json");
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        let loaded = load(directory.path(), node);
        assert_eq!(loaded.records.len(), MAX_RECORDS);
        assert!(
            loaded
                .records
                .iter()
                .any(|record| record.node.0 == *node.as_bytes())
        );
        let loaded_again = load(directory.path(), node);
        assert_eq!(
            loaded
                .records
                .iter()
                .map(|record| record.node.0)
                .collect::<Vec<_>>(),
            loaded_again
                .records
                .iter()
                .map(|record| record.node.0)
                .collect::<Vec<_>>()
        );
    }
}
