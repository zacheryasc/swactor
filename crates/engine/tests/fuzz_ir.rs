#![cfg(feature = "tokio")]
//! Crate-local behavioral programs for `swactor-engine`.
//!
//! Deterministic stepped programs, ownership/completion programs, a real Tokio
//! native-progress companion, and a queued-work cancellation seam. The
//! independent model is replayed over the observation. See
//! `docs/specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_SPEC.md` §7.

#[path = "fuzz_ir/case.rs"]
mod case;
#[path = "fuzz_ir/generate.rs"]
mod generate;
#[path = "fuzz_ir/model.rs"]
mod model;
#[path = "fuzz_ir/runner.rs"]
mod runner;

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use case::{Case, Observation, Outcome};
use swactor_engine::{Engine, TaskSpawner};

const SCHEMA_VERSION: u32 = 1;
// Manifest v2 separates compiled provenance from launch environment; cases stay v1.
const MANIFEST_SCHEMA_VERSION: u32 = 2;
const GENERATOR_VERSION: u32 = 1;
const MAX_CASE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SHRINK_ATTEMPTS: usize = 128;

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Failure(Box<FailureFields>);

#[derive(Clone, Debug, Serialize)]
pub(crate) struct FailureFields {
    pub(crate) crate_name: &'static str,
    pub(crate) language: String,
    pub(crate) platform: &'static str,
    pub(crate) invariant: String,
    pub(crate) failure_class: String,
    pub(crate) causal_role: String,
    pub(crate) operation_class: String,
    pub(crate) detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) operation: Option<String>,
}

impl std::ops::Deref for Failure {
    type Target = FailureFields;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Failure {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Failure {
    pub(crate) fn product(
        crate_name: &'static str,
        platform: &'static str,
        invariant: &str,
        detail: &str,
        evidence: String,
    ) -> Self {
        Self(Box::new(FailureFields {
            crate_name,
            language: "portable".to_owned(),
            platform,
            invariant: invariant.to_owned(),
            failure_class: "product_invariant".to_owned(),
            causal_role: invariant.to_owned(),
            operation_class: "engine_operation".to_owned(),
            detail: format!("{detail}; evidence: {evidence}"),
            operation: None,
        }))
    }

    pub(crate) fn harness(
        crate_name: &'static str,
        platform: &'static str,
        invariant: &str,
        detail: String,
    ) -> Self {
        Self(Box::new(FailureFields {
            crate_name,
            language: "portable".to_owned(),
            platform,
            invariant: invariant.to_owned(),
            failure_class: "harness_evidence".to_owned(),
            causal_role: invariant.to_owned(),
            operation_class: "harness".to_owned(),
            detail,
            operation: None,
        }))
    }

    pub(crate) fn invalid(detail: String) -> Self {
        Self(Box::new(FailureFields {
            crate_name: "swactor-engine",
            language: "portable".to_owned(),
            platform: "portable",
            invariant: "engine.admission".to_owned(),
            failure_class: "invalid_case".to_owned(),
            causal_role: "admission".to_owned(),
            operation_class: "validation".to_owned(),
            detail,
            operation: None,
        }))
    }

    pub(crate) fn panic(detail: String) -> Self {
        Self(Box::new(FailureFields {
            crate_name: "swactor-engine",
            language: "portable".to_owned(),
            platform: "portable",
            invariant: "engine.execution-panic".to_owned(),
            failure_class: "product_panic".to_owned(),
            causal_role: "execution".to_owned(),
            operation_class: "engine_operation".to_owned(),
            detail,
            operation: None,
        }))
    }

    pub(crate) fn with_operation(mut self, operation: String) -> Self {
        self.operation = Some(operation);
        self
    }

    fn same_signature(&self, other: &Self) -> bool {
        self.crate_name == other.crate_name
            && self.language == other.language
            && self.platform == other.platform
            && self.invariant == other.invariant
            && self.failure_class == other.failure_class
            && self.causal_role == other.causal_role
            && self.operation_class == other.operation_class
    }
}

#[derive(Debug, Serialize)]
struct BuildMetadata {
    rustc_verbose: &'static str,
    target: &'static str,
    host: &'static str,
    cargo_profile: &'static str,
    opt_level: &'static str,
    debug: &'static str,
    encoded_rustflags: &'static str,
}

include!(concat!(env!("OUT_DIR"), "/fuzz_build_metadata.rs"));

#[derive(Debug, Serialize)]
struct RunManifest {
    schema_version: u32,
    generator_version: u32,
    crate_name: &'static str,
    package_version: &'static str,
    target_os: &'static str,
    target_arch: &'static str,
    debug_assertions: bool,
    profile: String,
    features: &'static [&'static str],
    build: BuildMetadata,
    launch_rustup_toolchain: Option<String>,
}

fn run_manifest(profile: String) -> RunManifest {
    RunManifest {
        schema_version: MANIFEST_SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        crate_name: env!("CARGO_PKG_NAME"),
        package_version: env!("CARGO_PKG_VERSION"),
        target_os: std::env::consts::OS,
        target_arch: std::env::consts::ARCH,
        debug_assertions: cfg!(debug_assertions),
        profile,
        features: &[
            #[cfg(feature = "default")]
            "default",
            #[cfg(feature = "tokio")]
            "tokio",
        ],
        build: BUILD_METADATA,
        launch_rustup_toolchain: std::env::var("RUSTUP_TOOLCHAIN").ok(),
    }
}

#[derive(Debug, Serialize)]
struct CampaignCoverage {
    planned: Vec<String>,
    reached: Vec<String>,
    completed: Vec<String>,
    failed: Vec<String>,
    unsupported: Vec<String>,
    not_reached: Vec<String>,
}

fn campaign_coverage(coverage: &model::Coverage) -> CampaignCoverage {
    let planned: Vec<String> = model::REQUIRED_INVARIANTS
        .iter()
        .map(|invariant| (*invariant).to_owned())
        .collect();
    let completed = coverage.completed.clone();
    let failed = coverage.failed.clone();
    let reached: std::collections::BTreeSet<String> = completed.union(&failed).cloned().collect();
    let not_reached = model::REQUIRED_INVARIANTS
        .iter()
        .filter(|invariant| !reached.contains(**invariant))
        .map(|invariant| (*invariant).to_owned())
        .collect();
    CampaignCoverage {
        planned,
        reached: reached.into_iter().collect(),
        completed: completed.into_iter().collect(),
        failed: failed.into_iter().collect(),
        unsupported: Vec::new(),
        not_reached,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedCase {
    schema_version: u32,
    generator_version: u32,
    seed: u64,
    program: Case,
}

impl SavedCase {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!("unsupported case schema {}", self.schema_version));
        }
        self.program.validate()
    }
}

fn execute_case_with(
    case: &Case,
    mint: &dyn Fn(&Engine) -> TaskSpawner,
) -> Result<(Observation, model::Coverage), Failure> {
    case.validate().map_err(Failure::invalid)?;
    let observation =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runner::execute(case, mint)))
            .map_err(|payload| {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    payload
                        .downcast_ref::<&str>()
                        .map(|text| (*text).to_owned())
                })
                .unwrap_or_else(|| "non-string execution panic".to_owned());
            Failure::panic(message)
        })??;
    let coverage = model::replay(case, &observation)?;
    Ok((observation, coverage))
}

macro_rules! execute_case {
    ($case:expr) => {
        execute_case_with($case, &|engine: &Engine| engine.task_spawner())
    };
}

fn minimize(
    original: &Case,
    failure: &Failure,
    mint: &dyn Fn(&Engine) -> TaskSpawner,
    mut execute: impl FnMut(&Case) -> Result<(), Failure>,
) -> Case {
    let mut best = original.clone();
    let _ = mint;
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut attempts = 0;
    'search: loop {
        for candidate in reductions(&best) {
            if attempts >= MAX_SHRINK_ATTEMPTS || Instant::now() >= deadline {
                break 'search;
            }
            attempts += 1;
            if candidate.validate().is_err() {
                continue;
            }
            if let Err(next) = execute(&candidate)
                && failure.same_signature(&next)
            {
                best = candidate;
                continue 'search;
            }
        }
        break;
    }
    best
}

fn reductions(case: &Case) -> Vec<Case> {
    let mut candidates = Vec::new();
    for index in 0..case.instructions.len() {
        let mut reduced = case.clone();
        reduced.instructions.remove(index);
        candidates.push(reduced);
    }
    for index in 0..case.instructions.len() {
        let mut reduced = case.clone();
        let instruction = &mut reduced.instructions[index];
        let simplified = match &mut instruction.op {
            case::Op::AdvanceTime { millis } if *millis > 1 => {
                *millis = 1;
                true
            }
            case::Op::StartTimer { delay_ms, .. }
            | case::Op::StartTimeout { delay_ms, .. }
            | case::Op::ScheduleOnce { delay_ms, .. }
            | case::Op::ScheduleEvery {
                period_ms: delay_ms,
                ..
            }
            | case::Op::StartInterval {
                period_ms: delay_ms,
                ..
            } if *delay_ms > 1 => {
                *delay_ms = 1;
                true
            }
            case::Op::Step { times, .. } if *times > 1 => {
                *times = 1;
                true
            }
            _ => false,
        };
        if simplified {
            candidates.push(reduced);
        }
    }
    candidates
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
    let case: SavedCase = serde_json::from_slice(&bytes).expect("decode engine replay case");
    case.validate().expect("validate engine replay case");
    case
}

fn run_directory(root: PathBuf) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let directory = root.join(format!("engine-{}-{stamp}", std::process::id()));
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

fn failed_case(case: &Case, failure: &Failure, mint: &dyn Fn(&Engine) -> TaskSpawner) -> ! {
    let root = std::env::var_os("ENGINE_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("swactor-fuzz-failures"));
    let directory = run_directory(root);
    let saved = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: case.clone(),
    };
    save(&directory.join("original.json"), &saved).expect("persist original failing program");
    save(&directory.join("failure.json"), failure).expect("persist failure evidence");
    save(
        &directory.join("run-manifest.json"),
        &run_manifest(format!(
            "{:?}/worker_threads={}",
            case.language, case.worker_threads
        )),
    )
    .expect("persist build manifest");
    eprintln!(
        "engine fuzz violation={} evidence={}",
        failure.invariant,
        directory.display()
    );
    let reduced = minimize(case, failure, mint, |candidate| {
        execute_case_with(candidate, mint).map(|_| ())
    });
    save(
        &directory.join("minimal.json"),
        &SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program: reduced.clone(),
        },
    )
    .expect("persist reduced failing program");
    match execute_case_with(&reduced, mint) {
        Err(reduced_failure) if failure.same_signature(&reduced_failure) => {
            save(&directory.join("minimal-failure.json"), &reduced_failure)
                .expect("persist reduced evidence");
        }
        other => {
            save(
                &directory.join("minimal-replay.json"),
                &format!("{other:?}"),
            )
            .expect("persist non-reproducing reduction evidence");
        }
    }
    panic!(
        "{}: {}; replay with ENGINE_FUZZ_REPLAY={}",
        failure.invariant,
        failure.detail,
        directory.join("original.json").display()
    );
}

#[test]
fn programs() {
    let seed = number("ENGINE_FUZZ_SEED", 0xe061_2026, u64::MAX);
    let count = number("ENGINE_FUZZ_CASES", 8, 64) as usize;
    assert!(count > 0, "ENGINE_FUZZ_CASES must be positive");
    let replay_mode = std::env::var_os("ENGINE_FUZZ_REPLAY");
    let cases: Vec<SavedCase> = if let Some(path) = replay_mode.as_ref() {
        vec![load_case(Path::new(&path))]
    } else {
        generate::stable_cases()
            .into_iter()
            .map(|program| SavedCase {
                schema_version: SCHEMA_VERSION,
                generator_version: GENERATOR_VERSION,
                seed: 0,
                program,
            })
            .chain(
                generate::generate(seed, count)
                    .into_iter()
                    .map(|program| SavedCase {
                        schema_version: SCHEMA_VERSION,
                        generator_version: GENERATOR_VERSION,
                        seed,
                        program,
                    }),
            )
            .collect()
    };
    assert!(
        !cases.is_empty(),
        "campaign must contain behavioral programs"
    );
    let corpus =
        std::env::var_os("ENGINE_FUZZ_CORPUS_DIR").map(|path| run_directory(PathBuf::from(path)));
    if let Some(directory) = &corpus {
        eprintln!("engine fuzz corpus={}", directory.display());
        save(
            &directory.join("run-manifest.json"),
            &run_manifest(if cases.len() == 1 {
                format!("replay/{:?}", cases[0].program.language)
            } else {
                "portable/stable+generated".to_owned()
            }),
        )
        .expect("save build manifest");
    }
    let mint = |engine: &Engine| engine.task_spawner();
    let mut coverage = model::Coverage::default();
    for (index, case) in cases.iter().enumerate() {
        case.validate()
            .unwrap_or_else(|error| panic!("invalid generated case {index}: {error}"));
        if let Some(directory) = &corpus {
            save(&directory.join(format!("{index:04}-case.json")), case)
                .expect("save campaign case");
        }
        match execute_case_with(&case.program, &mint) {
            Ok((observation, case_coverage)) => {
                coverage.merge(&case_coverage);
                if let Some(directory) = &corpus {
                    save(
                        &directory.join(format!("{index:04}-observation.json")),
                        &observation,
                    )
                    .expect("save observed behavior");
                }
            }
            Err(failure) => {
                coverage.failed.insert(failure.invariant.clone());
                if let Some(directory) = &corpus {
                    save(
                        &directory.join("coverage.json"),
                        &campaign_coverage(&coverage),
                    )
                    .expect("save failure coverage ledger");
                }
                failed_case(&case.program, &failure, &mint)
            }
        }
    }
    if replay_mode.is_none() {
        let missing: Vec<_> = model::REQUIRED_INVARIANTS
            .iter()
            .filter(|invariant| !coverage.completed.contains(**invariant))
            .copied()
            .collect();
        assert!(
            missing.is_empty(),
            "coverage ledger is missing required completed obligations: {missing:?}; completed={:?}",
            coverage.completed
        );
    }
    let ledger = campaign_coverage(&coverage);
    if let Some(directory) = &corpus {
        save(&directory.join("coverage.json"), &ledger).expect("save coverage ledger");
    }
    eprintln!(
        "engine fuzz passed {} programs; seed={seed}; completed={:?}; not_reached={:?}",
        cases.len(),
        ledger.completed,
        ledger.not_reached
    );
}

fn canonical_observation(observation: &Observation) -> Vec<String> {
    observation
        .steps
        .iter()
        .map(|step| match &step.outcome {
            Outcome::DropElapsed { millis } => {
                format!("{}:drop-elapsed:{}", step.id, *millis < 1_000)
            }
            Outcome::Finished { .. } => format!("{}:finished:any", step.id),
            Outcome::Ownership { blocking, .. } => {
                format!("{}:ownership:blocking={blocking}", step.id)
            }
            other => format!("{}:{other:?}", step.id),
        })
        .collect()
}

#[test]
fn replaying_a_saved_program_reproduces_the_logical_observation() {
    for program in generate::stable_cases() {
        let saved = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program: program.clone(),
        };
        let encoded = serde_json::to_vec(&saved).expect("encode saved case");
        let decoded: SavedCase = serde_json::from_slice(&encoded).expect("decode saved case");
        decoded.validate().expect("validate saved case");
        let (first, first_coverage) = execute_case!(&decoded.program).expect("execute saved case");
        let (second, second_coverage) = execute_case!(&program).expect("execute direct case");
        assert_eq!(
            canonical_observation(&first),
            canonical_observation(&second),
            "replay must not reinterpret the materialized program"
        );
        assert_eq!(first_coverage.completed, second_coverage.completed);
    }
}

#[test]
fn oracle_rejects_corrupted_time_and_ownership_observations() {
    let stepped = generate::stable_cases()
        .into_iter()
        .find(|case| case.language == case::Language::Stepped)
        .expect("stable stepped case");
    let (observation, _) = execute_case!(&stepped).expect("stable stepped execution");
    let mut corrupted = observation.clone();
    let counter = corrupted
        .steps
        .iter_mut()
        .find_map(|step| match &mut step.outcome {
            Outcome::Counter { counter: 1, value } => Some(value),
            _ => None,
        })
        .expect("stable program observes the timer counter");
    *counter = counter.wrapping_add(1);
    let failure = model::replay(&stepped, &corrupted).expect_err("oracle must reject corruption");
    assert_eq!(failure.invariant, "engine.timer");

    let mut corrupted = observation.clone();
    let ownership = corrupted
        .steps
        .iter_mut()
        .find_map(|step| match &mut step.outcome {
            Outcome::Ownership { blocking, .. } => Some(blocking),
            _ => None,
        })
        .expect("stable program observes ownership");
    *ownership = ownership.wrapping_add(1);
    let failure = model::replay(&stepped, &corrupted).expect_err("oracle must reject corruption");
    assert_eq!(failure.invariant, "engine.weak-lifetime");

    let ownership_case = generate::stable_cases()
        .into_iter()
        .find(|case| case.language == case::Language::Ownership)
        .expect("stable ownership case");
    let (observation, _) = execute_case!(&ownership_case).expect("stable ownership execution");
    let mut corrupted = observation;
    let completion = corrupted
        .steps
        .iter_mut()
        .find_map(|step| match &mut step.outcome {
            Outcome::CompletionDeadline { value } => Some(value),
            _ => None,
        })
        .expect("stable program observes completion");
    *completion = None;
    let failure =
        model::replay(&ownership_case, &corrupted).expect_err("oracle must reject corruption");
    assert_eq!(failure.invariant, "engine.completion");
}

#[test]
fn oracle_rejects_corrupted_progress_and_shutdown_observations() {
    let native = generate::stable_cases()
        .into_iter()
        .find(|case| case.language == case::Language::Native)
        .expect("stable native case");
    let (observation, _) = execute_case!(&native).expect("stable native execution");
    let mut corrupted = observation.clone();
    let wait = corrupted
        .steps
        .iter_mut()
        .find_map(|step| match &mut step.outcome {
            Outcome::WaitActorResult { met } => Some(met),
            _ => None,
        })
        .expect("stable program observes actor progress");
    *wait = false;
    let failure = model::replay(&native, &corrupted).expect_err("oracle must reject corruption");
    assert_eq!(failure.invariant, "engine.progress-independence");

    let mut corrupted = observation;
    let elapsed = corrupted
        .steps
        .iter_mut()
        .find_map(|step| match &mut step.outcome {
            Outcome::DropElapsed { millis } => Some(millis),
            _ => None,
        })
        .expect("stable program observes engine drop elapsed");
    *elapsed = 5_000;
    let failure = model::replay(&native, &corrupted).expect_err("oracle must reject corruption");
    assert_eq!(failure.invariant, "engine.shutdown-boundary");
}

#[test]
fn reducer_preserves_semantic_signature_and_prerequisites() {
    let program = generate::stable_cases()
        .into_iter()
        .find(|case| case.language == case::Language::Stepped)
        .expect("stable stepped case");
    let keep = Failure::product(
        "swactor-engine",
        "portable",
        "synthetic.marker",
        "marker operation failed",
        "test".to_owned(),
    );
    let wrong = Failure::product(
        "swactor-engine",
        "portable",
        "synthetic.other",
        "a different failure",
        "test".to_owned(),
    );
    let predicate = |candidate: &Case| {
        let marker = candidate
            .instructions
            .iter()
            .any(|instruction| matches!(instruction.op, case::Op::ScheduleOnce { .. }));
        if marker {
            Err(keep.clone())
        } else {
            Err(wrong.clone())
        }
    };
    let reduced = minimize(
        &program,
        &keep,
        &|engine: &Engine| engine.task_spawner(),
        predicate,
    );
    assert!(
        reduced
            .instructions
            .iter()
            .any(|instruction| matches!(instruction.op, case::Op::ScheduleOnce { .. })),
        "reduction must keep the operation that carries the failure"
    );
    assert!(
        reduced.instructions.len() < program.instructions.len(),
        "reduction must remove unrelated instructions"
    );
}

#[test]
fn replay_admission_rejects_an_impossible_program() {
    let program = Case {
        language: case::Language::Native,
        worker_threads: 1,
        instructions: vec![case::Instruction {
            id: 0,
            op: case::Op::Step { times: 1 },
        }],
    };
    let failure = execute_case!(&program).expect_err("impossible program must be rejected");
    assert_eq!(failure.failure_class, "invalid_case");
    assert_eq!(failure.invariant, "engine.admission");
}
