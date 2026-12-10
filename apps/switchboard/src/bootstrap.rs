use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use iroh::{PublicKey, RelayUrl};
use serde::Deserialize;

pub const MAX_SEEDS: usize = 64;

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
