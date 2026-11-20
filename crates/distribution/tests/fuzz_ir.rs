//! Crate-local behavioral programs. See the README's component fuzz IR section.

#[path = "fuzz_ir/admission.rs"]
mod admission;
#[path = "fuzz_ir/event.rs"]
mod event;
#[path = "fuzz_ir/swim.rs"]
mod swim;
#[path = "fuzz_ir/wire.rs"]
mod wire;

use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SCHEMA_VERSION: u32 = 1;
const GENERATOR_VERSION: u32 = 1;
const MAX_CASE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SHRINK_ATTEMPTS: usize = 128;

#[derive(Clone, Debug, Serialize)]
pub struct Failure {
    pub invariant: String,
    pub detail: String,
    pub observation: Option<serde_json::Value>,
}

impl Failure {
    pub fn new(invariant: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            invariant: invariant.into(),
            detail: detail.into(),
            observation: None,
        }
    }

    pub fn with_observation(mut self, observation: &impl Serialize) -> Self {
        match serde_json::to_value(observation) {
            Ok(value) => self.observation = Some(value),
            Err(error) => self
                .detail
                .push_str(&format!("; encoding failure evidence: {error}")),
        }
        self
    }

    fn same_violation(&self, other: &Self) -> bool {
        self.invariant == other.invariant
            && (self.invariant != "execution_panic" || self.detail == other.detail)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedCase {
    schema_version: u32,
    generator_version: u32,
    seed: u64,
    program: Program,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "case", rename_all = "snake_case")]
enum Program {
    Admission(admission::Case),
    Event(event::Case),
    Swim(swim::Case),
    Wire(wire::Case),
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", content = "observation", rename_all = "snake_case")]
enum Observation {
    Admission(admission::Observation),
    Event(event::Observation),
    Swim(swim::Observation),
    Wire(wire::Observation),
}

impl SavedCase {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!("unsupported case schema {}", self.schema_version));
        }
        // Generator versions describe provenance, not replay behavior. Replay
        // consumes the stored program instead of regenerating it from its seed.
        match &self.program {
            Program::Admission(case) => case.validate(),
            Program::Event(case) => case.validate(),
            Program::Swim(case) => case.validate(),
            Program::Wire(case) => case.validate(),
        }
    }

    fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &self.program {
            Program::Admission(case) => case.execute().map(Observation::Admission),
            Program::Event(case) => case.execute().map(Observation::Event),
            Program::Swim(case) => case.execute().map(Observation::Swim),
            Program::Wire(case) => case.execute().map(Observation::Wire),
        })) {
            Ok(result) => result,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string execution panic");
                Err(Failure::new("execution_panic", message))
            }
        }
    }

    fn reductions(&self) -> Vec<Self> {
        let wrap = |program| Self {
            schema_version: self.schema_version,
            generator_version: self.generator_version,
            seed: self.seed,
            program,
        };
        match &self.program {
            Program::Admission(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Admission(case)))
                .collect(),
            Program::Event(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Event(case)))
                .collect(),
            Program::Swim(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Swim(case)))
                .collect(),
            Program::Wire(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Wire(case)))
                .collect(),
        }
    }
}

/// Retain the original failure identity; an invalid candidate or a different
/// failure is not progress. The callback also permits oracle regression tests
/// to reduce a deliberately inconsistent observed history without altering SUTs.
fn minimize(
    original: &SavedCase,
    failure: &Failure,
    mut execute: impl FnMut(&SavedCase) -> Result<(), Failure>,
) -> SavedCase {
    let mut best = original.clone();
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut attempts = 0;
    'search: loop {
        for candidate in best.reductions() {
            if attempts >= MAX_SHRINK_ATTEMPTS || Instant::now() >= deadline {
                break 'search;
            }
            attempts += 1;
            if candidate.validate().is_err() {
                continue;
            }
            if let Err(next) = execute(&candidate)
                && failure.same_violation(&next)
            {
                best = candidate;
                continue 'search;
            }
        }
        break;
    }
    best
}

fn number(name: &str, default: u64, maximum: u64) -> u64 {
    let value = match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .unwrap_or_else(|_| panic!("{name} must be a decimal u64")),
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => panic!("{name}: {error}"),
    };
    assert!(value <= maximum, "{name} exceeds {maximum}");
    value
}

fn load_case(path: &Path) -> SavedCase {
    let file =
        File::open(path).unwrap_or_else(|error| panic!("opening {}: {error}", path.display()));
    let mut bytes = Vec::new();
    file.take(MAX_CASE_BYTES + 1)
        .read_to_end(&mut bytes)
        .expect("read replay case");
    assert!(
        bytes.len() as u64 <= MAX_CASE_BYTES,
        "replay case exceeds {MAX_CASE_BYTES} bytes"
    );
    let case: SavedCase = serde_json::from_slice(&bytes).expect("decode distribution replay case");
    case.validate().expect("validate distribution replay case");
    case
}

fn run_directory(root: PathBuf) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let directory = root.join(format!("distribution-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&directory)
        .unwrap_or_else(|error| panic!("creating {}: {error}", directory.display()));
    directory
}

fn save(path: &Path, value: &impl Serialize) -> Result<(), String> {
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

fn build_metadata() -> serde_json::Value {
    let revision = std::env::var("GIT_REVISION").ok();
    serde_json::json!({
        "package": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "target": std::env::consts::ARCH,
        "os": std::env::consts::OS,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "features": ["default"],
        "git_revision": revision,
        "schema_version": SCHEMA_VERSION,
        "generator_version": GENERATOR_VERSION,
        "replay": "materialized JSON program; OS scheduling is not replayed",
    })
}

fn failed_case(case: &SavedCase, failure: &Failure) -> ! {
    let root = std::env::var_os("DISTRIBUTION_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("swactor-fuzz-failures"));
    let directory = run_directory(root);
    save(&directory.join("original.json"), case).expect("persist original failing program");
    save(&directory.join("failure.json"), failure).expect("persist failure evidence");
    save(&directory.join("revisions.json"), &build_metadata()).expect("persist build evidence");
    eprintln!(
        "distribution fuzz violation={} seed={} evidence={}",
        failure.invariant,
        case.seed,
        directory.display()
    );
    let reduced = minimize(case, failure, |candidate| candidate.execute().map(|_| ()));
    save(&directory.join("minimal.json"), &reduced).expect("persist reduced failing program");
    // Preserve the actual evidence for the reduced program too. A flaky native
    // or scheduler-dependent failure is never relabeled as a proven minimum.
    let replay = reduced.execute();
    match &replay {
        Err(reduced_failure) if failure.same_violation(reduced_failure) => {
            save(&directory.join("minimal-failure.json"), reduced_failure)
                .expect("persist reduced evidence");
        }
        _ => {
            save(
                &directory.join("minimal-replay.json"),
                &format!("{replay:?}"),
            )
            .expect("persist non-reproducing reduction evidence");
        }
    }
    panic!(
        "{}: {}; replay with DISTRIBUTION_FUZZ_REPLAY={}",
        failure.invariant,
        failure.detail,
        directory.join("original.json").display()
    );
}

#[test]
fn programs() {
    let seed = number("DISTRIBUTION_FUZZ_SEED", 0xd157_2026, u64::MAX);
    let count = number("DISTRIBUTION_FUZZ_CASES", 8, 256) as usize;
    assert!(count > 0, "DISTRIBUTION_FUZZ_CASES must be positive");
    let cases = if let Some(path) = std::env::var_os("DISTRIBUTION_FUZZ_REPLAY") {
        vec![load_case(Path::new(&path))]
    } else {
        admission::generate(seed, count)
            .into_iter()
            .map(Program::Admission)
            .chain(event::generate(seed, count).into_iter().map(Program::Event))
            .chain(swim::generate(seed, count).into_iter().map(Program::Swim))
            .chain(wire::generate(seed, count).into_iter().map(Program::Wire))
            .map(|program| SavedCase {
                schema_version: SCHEMA_VERSION,
                generator_version: GENERATOR_VERSION,
                seed,
                program,
            })
            .collect::<Vec<_>>()
    };
    assert!(
        !cases.is_empty(),
        "campaign must contain behavioral programs"
    );
    let corpus = std::env::var_os("DISTRIBUTION_FUZZ_CORPUS_DIR")
        .map(|path| run_directory(PathBuf::from(path)));
    if let Some(directory) = &corpus {
        save(&directory.join("revisions.json"), &build_metadata()).expect("save build evidence");
        eprintln!("distribution fuzz corpus={}", directory.display());
    }
    for (index, case) in cases.iter().enumerate() {
        case.validate()
            .unwrap_or_else(|error| panic!("invalid generated case {index}: {error}"));
        if let Some(directory) = &corpus {
            save(&directory.join(format!("{index:04}-case.json")), case)
                .expect("save campaign case");
        }
        match case.execute() {
            Ok(observation) => {
                if let Some(directory) = &corpus {
                    save(
                        &directory.join(format!("{index:04}-observation.json")),
                        &observation,
                    )
                    .expect("save observed behavior");
                }
            }
            Err(failure) => failed_case(case, &failure),
        }
    }
    eprintln!(
        "distribution fuzz passed {} programs; seed={seed}",
        cases.len()
    );
}
