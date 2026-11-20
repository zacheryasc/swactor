//! Bounded fixture ownership and the deterministic generator's one PRNG.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::Failure;
use std::sync::OnceLock;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TaskSpawner, TokioBackend, TokioConfig};

/// The task-capability policy permits `Engine::task_spawner` only in a test
/// function body. Each engine-using test installs this closure from its own
/// body; language helpers then request fresh engines without minting.
type Mint = fn(&Engine) -> TaskSpawner;
static MINT: OnceLock<Mint> = OnceLock::new();

pub fn install_mint(mint: Mint) {
    let _ = MINT.set(mint);
}

pub fn test_engine(
    worker_threads: usize,
) -> Result<(Engine, TaskSpawner, swactor::runtime::Runtime), String> {
    let mint = *MINT
        .get()
        .expect("fuzz_ir test composition root must install the task mint");
    let parts = RuntimeParts::new(Default::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig {
            worker_threads,
            ..Default::default()
        })
        .map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    let tasks = mint(&engine);
    Ok((engine, tasks, runtime))
}

pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0
    }

    pub fn below(&mut self, bound: usize) -> usize {
        assert!(bound > 0, "random bound must be positive");
        (self.next() % bound as u64) as usize
    }
}

/// An owned scratch directory. Short component names keep Unix socket paths
/// under the platform limit regardless of the artifact directory.
pub struct Directory(PathBuf);

impl Directory {
    pub fn new(tag: &str) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "sbir-{tag}-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap_or_else(|error| panic!("create {}: {error}", path.display()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o700));
        }
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
        }
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn run_directory(root: PathBuf, prefix: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let directory = root.join(format!("{prefix}-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&directory)
        .unwrap_or_else(|error| panic!("creating {}: {error}", directory.display()));
    directory
}

pub fn save(path: &Path, value: &impl serde::Serialize) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .map_err(|error| format!("creating {}: {error}", path.display()))?;
    serde_json::to_writer_pretty(&mut file, value)
        .map_err(|error| format!("encoding {}: {error}", path.display()))?;
    file.write_all(b"\n")
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("syncing {}: {error}", path.display()))
}

/// Reduce a language-local program while retaining the original semantic
/// failure identity. `reductions` must preserve dependency closure; the
/// predicate returns `None` when a candidate no longer exhibits the failure.
pub fn minimize_case<T: Clone>(
    original: &T,
    failure: &Failure,
    mut reductions: impl FnMut(&T) -> Vec<T>,
    mut predicate: impl FnMut(&T) -> Option<Failure>,
) -> (T, usize) {
    const MAX_ATTEMPTS: usize = 48;
    let mut best = original.clone();
    let mut attempts = 0;
    'search: loop {
        for candidate in reductions(&best) {
            if attempts >= MAX_ATTEMPTS {
                break 'search;
            }
            attempts += 1;
            if let Some(next) = predicate(&candidate)
                && failure.same_violation(&next)
            {
                best = candidate;
                continue 'search;
            }
        }
        break;
    }
    (best, attempts)
}
