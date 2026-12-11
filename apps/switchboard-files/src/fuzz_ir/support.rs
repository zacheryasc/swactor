use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use iroh::{RelayUrl, SecretKey};
use swactor_engine::{Engine, TaskSpawner};

/// The task-capability policy permits `Engine::task_spawner` only in a test
/// function body. Each engine-using test installs this closure from its own
/// body; language helpers then request tasks without minting.
type Mint = fn(&Engine) -> TaskSpawner;
static MINT: OnceLock<Mint> = OnceLock::new();

pub fn install_mint(mint: Mint) {
    let _ = MINT.set(mint);
}

pub fn tasks(engine: &Engine) -> TaskSpawner {
    (*MINT
        .get()
        .expect("fuzz_ir test composition root must install the task mint"))(engine)
}

#[derive(Clone, Copy)]
pub struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    pub fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }

    pub fn bool(&mut self) -> bool {
        self.next() & 1 == 1
    }

    pub fn bytes(&mut self, limit: usize) -> Vec<u8> {
        let length = self.below(limit as u64 + 1) as usize;
        (0..length).map(|_| self.next() as u8).collect()
    }

    pub fn name(&mut self) -> String {
        let length = 1 + self.below(20) as usize;
        let mut name = String::with_capacity(length);
        for _ in 0..length {
            let alphabet = b"abcdefghijklmnopqrstuvwxyz0123456789-_ ";
            name.push(char::from(
                alphabet[self.below(alphabet.len() as u64) as usize],
            ));
        }
        name
    }

    pub fn unicode_name(&mut self) -> String {
        format!("{}-αβγ.txt", self.name())
    }
}

pub fn peer(seed: u64) -> SecretKey {
    let mut random = Random::new(seed);
    let mut bytes = [0; 32];
    for chunk in bytes.chunks_mut(8) {
        chunk.copy_from_slice(&random.next().to_le_bytes());
    }
    SecretKey::from_bytes(&bytes)
}

pub fn relay(index: u8) -> RelayUrl {
    format!("https://relay-{index}.example/")
        .parse()
        .expect("valid relay URL")
}

pub fn tempdir(prefix: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .expect("create fuzz temporary directory")
}

/// Create the share tree with the ownership and mode invariant `Share::open`
/// enforces, independently of the process umask.
pub fn share_fixture(root: &Path) -> std::io::Result<PathBuf> {
    use std::os::unix::fs::DirBuilderExt;
    let outgoing = root.join("share").join("To phone");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&outgoing)?;
    Ok(outgoing)
}
