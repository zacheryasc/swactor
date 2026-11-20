//! Durable telemetry producer generation.
//!
//! A restarted producer must not reuse positions from its previous stream.
//! Like the identity key, this state belongs to exactly one running node.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result};

pub fn advance(state: &Path) -> Result<u64> {
    let path = state.join("telemetry-generation");
    let previous = match fs::read_to_string(&path) {
        Ok(value) => value
            .trim()
            .parse::<u64>()
            .context("invalid telemetry generation")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error).context("read telemetry generation"),
    };
    let generation = previous
        .checked_add(1)
        .context("telemetry generation exhausted")?;
    let pending = state.join("telemetry-generation.next");
    let mut file = File::create(&pending).context("create telemetry generation")?;
    writeln!(file, "{generation}").context("write telemetry generation")?;
    file.sync_all().context("persist telemetry generation")?;
    drop(file);
    fs::rename(pending, path).context("commit telemetry generation")?;
    #[cfg(unix)]
    File::open(state)?
        .sync_all()
        .context("sync telemetry directory")?;
    Ok(generation)
}
