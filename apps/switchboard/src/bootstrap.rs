use std::collections::BTreeSet;
#[cfg(test)]
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use iroh::{PublicKey, RelayUrl};
use serde::Deserialize;

use switchboard::access::MAX_SEEDS;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bootstrap {
    pub version: u32,
    pub relay_url: Option<RelayUrl>,
    #[serde(default)]
    pub dashboard: DashboardSettings,
    #[serde(default)]
    pub peers: Vec<PublicKey>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DashboardSettings {
    pub bind: SocketAddr,
}

impl Default for DashboardSettings {
    fn default() -> Self {
        Self {
            bind: (Ipv4Addr::LOCALHOST, 9091).into(),
        }
    }
}

impl Bootstrap {
    pub fn load(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).with_context(|| {
            format!(
                "read bootstrap config {}; bootstrap.json must be beside the executable",
                path.display()
            )
        })?;
        let config: Self = serde_json::from_slice(&bytes).with_context(|| {
            format!(
                "parse bootstrap config {}; version 2 is required and operator_public_key is not accepted",
                path.display()
            )
        })?;
        ensure!(
            config.version == 2,
            "unsupported bootstrap version {}; expected 2",
            config.version
        );
        ensure!(
            config.peers.len() <= MAX_SEEDS,
            "bootstrap lists more than {MAX_SEEDS} seed peers"
        );
        let mut unique = BTreeSet::new();
        for peer in &config.peers {
            ensure!(unique.insert(*peer), "duplicate bootstrap seed peer {peer}");
        }
        ensure!(
            config.peers.windows(2).all(|window| window[0] < window[1]),
            "bootstrap seed peers must be sorted"
        );
        Ok(config)
    }

    pub fn default_path() -> Result<PathBuf> {
        let executable =
            std::env::current_exe().context("locate executable for bootstrap config")?;
        Ok(executable
            .parent()
            .context("executable has no parent directory")?
            .join("bootstrap.json"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;

    fn key(byte: u8) -> PublicKey {
        SecretKey::from_bytes(&[byte; 32]).public()
    }

    #[test]
    fn seed_ceiling_is_64() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bootstrap.json");
        let write = |peers: &[PublicKey]| {
            let peers: Vec<String> = peers.iter().map(|peer| format!("\"{peer}\"")).collect();
            fs::write(
                &path,
                format!(r#"{{"version":2,"peers":[{}]}}"#, peers.join(",")),
            )
            .unwrap();
        };
        let mut seeds: Vec<PublicKey> = (1..=65).map(key).collect();
        seeds.sort();
        write(&seeds);
        assert!(Bootstrap::load(&path).is_err(), "65 seeds must be refused");
        seeds.truncate(MAX_SEEDS);
        write(&seeds);
        if let Err(error) = Bootstrap::load(&path) {
            panic!("64 seeds rejected: {error:#}");
        }
    }

    #[test]
    fn seeds_must_be_unique_and_sorted() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bootstrap.json");
        let write = |peers: &[PublicKey]| {
            let peers: Vec<String> = peers.iter().map(|peer| format!("\"{peer}\"")).collect();
            fs::write(
                &path,
                format!(r#"{{"version":2,"peers":[{}]}}"#, peers.join(",")),
            )
            .unwrap();
        };
        let mut sorted = vec![key(1), key(2)];
        sorted.sort();
        let mut unsorted = sorted.clone();
        unsorted.reverse();
        write(&unsorted);
        assert!(Bootstrap::load(&path).is_err());
        write(&sorted);
        if let Err(error) = Bootstrap::load(&path) {
            panic!("sorted bootstrap rejected: {error:#}");
        }
    }
}
