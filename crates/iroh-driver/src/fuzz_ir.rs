//! Crate-local behavioral programs for `iroh-driver`.
//!
//! Five bounded sublanguages exercise the real driver endpoint/bridge/pump
//! seams, real QUIC telemetry streams, and the deterministic wire/advertisement
//! transformations:
//!
//! - `lifecycle`: real endpoints, allow lists, join/admission, generations,
//!   reconnect, restart with the same identity, replacement identity, close.
//! - `carrier`: real actor bridge and encoded message delivery, actor-only
//!   traffic, withheld pending work + terminal dial failure, and
//!   authenticated-carrier verification.
//! - `wire`: deterministic `DSQ2` event-record framing, independent exact
//!   layout/field expectations, and malformed/truncated record handling.
//! - `wire_native`: real QUIC `DSQR` pull request and `DSQ2` header/event
//!   streams, malformed wire bytes, collector reconnect and cancellation.
//! - `advertisement`: deterministic full/relay-only endpoint masking.
//!
//! Controls:
//! - `IROH_DRIVER_FUZZ_SEED` (u64)
//! - `IROH_DRIVER_FUZZ_CASES` (additional programs after stable seeds, max 64)
//! - `IROH_DRIVER_FUZZ_REPLAY` (path to one saved case)
//! - `IROH_DRIVER_FUZZ_CORPUS_DIR` (fresh run directory for cases/observations)
//! - `IROH_DRIVER_FUZZ_ARTIFACT_DIR` (failure directory root)
//!
//! Replay consumes the stored program; it never regenerates from the seed.
//! Reduction rejects invalid candidates and any candidate whose semantic
//! failure signature differs from the original.
//! Saved observations distinguish requested, reached and completed obligations.
//! Impossible requirements fail admission. Reductions retain the original
//! requirements and must still admit; final replay records its actual outcome
//! separately from the original failure and the reduction predicate.

#[path = "fuzz_ir/advertisement.rs"]
mod advertisement;
#[path = "fuzz_ir/carrier.rs"]
mod carrier;
#[path = "fuzz_ir/lifecycle.rs"]
mod lifecycle;
#[path = "fuzz_ir/support.rs"]
mod support;
#[path = "fuzz_ir/wire.rs"]
mod wire;
#[path = "fuzz_ir/wire_native.rs"]
mod wire_native;
#[path = "fuzz_ir/world.rs"]
mod world;

use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SCHEMA_VERSION: u32 = 1;
const GENERATOR_VERSION: u32 = 1;
const MAX_CASE_BYTES: u64 = 8 * 1024 * 1024;
const MAX_SHRINK_ATTEMPTS: usize = 40;
const SHRINK_BUDGET: Duration = Duration::from_secs(20);
const MAX_CASES: u64 = 64;

/// Normalized semantic failure identity. Detail and evidence stay separate.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Failure(Box<FailureFields>);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FailureFields {
    pub invariant: String,
    pub failure_class: String,
    pub causal_role: String,
    pub detail: String,
    pub observation: Option<serde_json::Value>,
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
    fn fields(
        invariant: impl Into<String>,
        failure_class: impl Into<String>,
        causal_role: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self(Box::new(FailureFields {
            invariant: invariant.into(),
            failure_class: failure_class.into(),
            causal_role: causal_role.into(),
            detail: detail.into(),
            observation: None,
        }))
    }

    pub fn model(
        invariant: impl Into<String>,
        causal_role: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self::fields(invariant, "model_violation", causal_role, detail)
    }

    pub fn setup(detail: impl Into<String>) -> Self {
        Self::fields("driver.setup", "fixture_setup", "fixture", detail)
    }

    pub fn invalid(detail: impl Into<String>) -> Self {
        Self::fields("invalid_case", "invalid_case", "admission", detail)
    }

    pub fn deadline(detail: impl Into<String>) -> Self {
        Self::fields("driver.timeout", "deadline_exhaustion", "barrier", detail)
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

    pub fn same_violation(&self, other: &Self) -> bool {
        self.invariant == other.invariant
            && self.failure_class == other.failure_class
            && self.causal_role == other.causal_role
            && (self.failure_class != "product_panic" || self.detail == other.detail)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedCase {
    schema_version: u32,
    generator_version: u32,
    seed: u64,
    required_coverage: Vec<String>,
    program: Program,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "case", rename_all = "snake_case")]
enum Program {
    Lifecycle(lifecycle::Case),
    Carrier(carrier::Case),
    Wire(wire::Case),
    WireNative(wire_native::Case),
    Advertisement(advertisement::Case),
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", content = "observation", rename_all = "snake_case")]
enum Observation {
    Lifecycle(lifecycle::Observation),
    Carrier(carrier::Observation),
    Wire(wire::Observation),
    WireNative(wire_native::Observation),
    Advertisement(advertisement::Observation),
}

/// Requested coverage is input, never evidence. Completion is credited only
/// after the observed history passes its oracle; a failed history receives no
/// completion credit, even if some earlier checks may have passed.
#[derive(Debug, Default, Serialize)]
struct Coverage {
    requested: Vec<String>,
    reached: Vec<String>,
    completed: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Execution {
    #[serde(flatten)]
    observation: Observation,
    coverage: Coverage,
}

impl Program {
    fn validate(&self) -> Result<(), String> {
        match self {
            Self::Lifecycle(case) => case.validate(),
            Self::Carrier(case) => case.validate(),
            Self::Wire(case) => case.validate(),
            Self::WireNative(case) => case.validate(),
            Self::Advertisement(case) => case.validate(),
        }
    }

    fn run(&self) -> Result<Observation, Failure> {
        match self {
            Self::Lifecycle(case) => case.run().map(Observation::Lifecycle),
            Self::Carrier(case) => case.run().map(Observation::Carrier),
            Self::Wire(case) => case.run().map(Observation::Wire),
            Self::WireNative(case) => case.run().map(Observation::WireNative),
            Self::Advertisement(case) => case.run().map(Observation::Advertisement),
        }
    }

    fn check(&self, observation: &Observation) -> Result<(), Failure> {
        match (self, observation) {
            (Self::Lifecycle(case), Observation::Lifecycle(observed)) => case.check(observed),
            (Self::Carrier(case), Observation::Carrier(observed)) => case.check(observed),
            (Self::Wire(case), Observation::Wire(observed)) => case.check(observed),
            (Self::WireNative(case), Observation::WireNative(observed)) => case.check(observed),
            (Self::Advertisement(case), Observation::Advertisement(observed)) => {
                case.check(observed)
            }
            _ => Err(Failure::invalid("program/observation kind mismatch")),
        }
    }

    fn reached_coverage(&self, observation: &Observation) -> Vec<String> {
        match (self, observation) {
            (Self::Lifecycle(case), Observation::Lifecycle(observed)) => {
                case.coverage_for_steps(|id| observed.steps.iter().any(|step| step.id == id))
            }
            (Self::Carrier(case), Observation::Carrier(observed)) => {
                case.coverage_for_steps(|id| observed.steps.iter().any(|step| step.id == id))
            }
            (Self::Wire(_), Observation::Wire(observed)) => {
                if observed.tags.is_empty() && observed.mutations.is_empty() {
                    Vec::new()
                } else {
                    vec!["driver.telemetry-frame".to_owned()]
                }
            }
            (Self::WireNative(case), Observation::WireNative(observed)) => {
                let mut reached = Vec::new();
                if !observed.ops.is_empty()
                    || observed
                        .collector
                        .as_ref()
                        .is_some_and(|collector| !collector.headers.is_empty())
                {
                    reached.push("driver.telemetry-frame".to_owned());
                }
                if case
                    .collector
                    .as_ref()
                    .is_some_and(|collector| collector.cancel)
                    && observed.collector.is_some()
                {
                    reached.push("driver.collector-cancel".to_owned());
                }
                reached.sort();
                reached
            }
            (Self::Advertisement(_), Observation::Advertisement(observed)) => {
                if observed.ops.is_empty() {
                    Vec::new()
                } else {
                    vec!["driver.advertisement".to_owned()]
                }
            }
            _ => Vec::new(),
        }
    }

    fn reductions(&self) -> Vec<Self> {
        match self {
            Self::Lifecycle(case) => case.reductions().into_iter().map(Self::Lifecycle).collect(),
            Self::Carrier(case) => case.reductions().into_iter().map(Self::Carrier).collect(),
            Self::Wire(case) => case.reductions().into_iter().map(Self::Wire).collect(),
            Self::WireNative(case) => case
                .reductions()
                .into_iter()
                .map(Self::WireNative)
                .collect(),
            Self::Advertisement(case) => case
                .reductions()
                .into_iter()
                .map(Self::Advertisement)
                .collect(),
        }
    }

    fn coverage_requirements(&self) -> Vec<String> {
        match self {
            Self::Lifecycle(case) => case.coverage_requirements(),
            Self::Carrier(case) => case.coverage_requirements(),
            Self::Wire(case) => case.coverage_requirements(),
            Self::WireNative(case) => case.coverage_requirements(),
            Self::Advertisement(case) => case.coverage_requirements(),
        }
    }
}

impl SavedCase {
    fn new(seed: u64, program: Program) -> Self {
        let mut required_coverage = program.coverage_requirements();
        required_coverage.sort();
        required_coverage.dedup();
        Self {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed,
            required_coverage,
            program,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!("unsupported case schema {}", self.schema_version));
        }
        if self.required_coverage.is_empty() {
            return Err("case declares no required coverage".to_owned());
        }
        if self.required_coverage.len() > 32 {
            return Err("case declares more than 32 coverage obligations".to_owned());
        }
        self.program.validate()?;
        let possible = self.program.coverage_requirements();
        for obligation in &self.required_coverage {
            if obligation.is_empty() || obligation.len() > 96 {
                return Err("coverage obligation has invalid length".to_owned());
            }
            if !possible.contains(obligation) {
                return Err(format!(
                    "program cannot complete required obligation {obligation}"
                ));
            }
        }
        Ok(())
    }

    fn execute(&self) -> Result<Execution, Failure> {
        self.validate()
            .map_err(|detail| self.with_unobserved_coverage(Failure::invalid(detail)))?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let observation = self
                .program
                .run()
                .map_err(|failure| self.with_unobserved_coverage(failure))?;
            self.check_execution(observation)
        })) {
            Ok(result) => result,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string execution panic");
                let mut failure = Failure(Box::new(FailureFields {
                    invariant: "execution_panic".to_owned(),
                    failure_class: "product_panic".to_owned(),
                    causal_role: "panic".to_owned(),
                    detail: message.to_owned(),
                    observation: None,
                }));
                failure.observation = Some(serde_json::json!({ "message": message }));
                Err(self.with_unobserved_coverage(failure))
            }
        }
    }

    fn with_unobserved_coverage(&self, mut failure: Failure) -> Failure {
        failure.observation = Some(serde_json::json!({
            "coverage": Coverage {
                requested: self.required_coverage.clone(),
                ..Coverage::default()
            },
            "evidence": failure.observation,
        }));
        failure
    }

    fn check_execution(&self, observation: Observation) -> Result<Execution, Failure> {
        let mut execution = Execution {
            coverage: Coverage {
                requested: self.required_coverage.clone(),
                reached: self.program.reached_coverage(&observation),
                completed: Vec::new(),
            },
            observation,
        };
        self.program
            .check(&execution.observation)
            .map_err(|failure| failure.with_observation(&execution))?;
        execution.coverage.completed = execution.coverage.reached.clone();
        for obligation in &self.required_coverage {
            if !execution.coverage.completed.contains(obligation) {
                return Err(Failure::model(
                    "driver.coverage",
                    "required-obligation",
                    format!("required obligation {obligation} was not completed"),
                )
                .with_observation(&execution));
            }
        }
        Ok(execution)
    }

    fn reductions(&self) -> Vec<Self> {
        self.program
            .reductions()
            .into_iter()
            .map(|program| Self {
                schema_version: self.schema_version,
                generator_version: self.generator_version,
                seed: self.seed,
                required_coverage: self.required_coverage.clone(),
                program,
            })
            .collect()
    }
}

/// Bounded dependency-preserving reduction. A candidate must validate before
/// execution and must reproduce the same normalized failure signature.
fn minimize(
    original: &SavedCase,
    failure: &Failure,
    mut execute: impl FnMut(&SavedCase) -> Result<(), Failure>,
) -> SavedCase {
    let mut best = original.clone();
    let deadline = Instant::now() + SHRINK_BUDGET;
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
    let case: SavedCase = serde_json::from_slice(&bytes).expect("decode iroh-driver replay case");
    case.validate().expect("validate iroh-driver replay case");
    case
}

fn run_directory(root: PathBuf) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let directory = root.join(format!("iroh-driver-{}-{stamp}", std::process::id()));
    fs::create_dir_all(&directory)
        .unwrap_or_else(|error| panic!("creating {}: {error}", directory.display()));
    directory
}

/// Commit a JSON artifact atomically: serialize into a sibling temporary file,
/// sync it, then rename over the final name.
fn save(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let directory = path
        .parent()
        .ok_or_else(|| format!("{} has no parent", path.display()))?;
    fs::create_dir_all(directory)
        .map_err(|error| format!("creating {}: {error}", directory.display()))?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or_default();
    let temporary = directory.join(format!(
        ".{}-{}-{stamp}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("artifact"),
        std::process::id()
    ));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| format!("creating {}: {error}", temporary.display()))?;
    let result = serde_json::to_writer_pretty(&mut file, value)
        .map_err(|error| format!("encoding {}: {error}", temporary.display()))
        .and_then(|()| {
            file.write_all(b"\n")
                .map_err(|error| format!("writing {}: {error}", temporary.display()))
        })
        .and_then(|()| {
            file.sync_all()
                .map_err(|error| format!("syncing {}: {error}", temporary.display()))
        });
    drop(file);
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    fs::rename(&temporary, path).map_err(|error| {
        let _ = fs::remove_file(&temporary);
        format!("renaming {}: {error}", path.display())
    })
}

fn failed_case(case: &SavedCase, failure: &Failure) -> ! {
    let root = std::env::var_os("IROH_DRIVER_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("swactor-fuzz-failures"));
    let directory = run_directory(root);
    save(&directory.join("original.json"), case).expect("persist original failing program");
    save(&directory.join("failure.json"), failure).expect("persist failure evidence");
    eprintln!(
        "iroh-driver fuzz violation={} class={} seed={} evidence={}",
        failure.invariant,
        failure.failure_class,
        case.seed,
        directory.display()
    );
    let reduced = minimize(case, failure, |candidate| candidate.execute().map(|_| ()));
    save(&directory.join("minimal.json"), &reduced).expect("persist reduced failing program");
    save_final_replay(&directory, failure, reduced.execute())
        .expect("persist final reduced replay outcome");
    panic!(
        "{}: {}; replay with IROH_DRIVER_FUZZ_REPLAY={}",
        failure.invariant,
        failure.detail,
        directory.join("original.json").display()
    );
}

fn save_final_replay(
    directory: &Path,
    original: &Failure,
    outcome: Result<Execution, Failure>,
) -> Result<(), String> {
    let reproduced = outcome
        .as_ref()
        .err()
        .is_some_and(|failure| original.same_violation(failure));
    if reproduced {
        save(
            &directory.join("minimal-failure.json"),
            outcome.as_ref().unwrap_err(),
        )?;
    }
    save(
        &directory.join("minimal-replay.json"),
        &serde_json::json!({
            "reproduced": reproduced,
            "original_signature": {
                "invariant": original.invariant,
                "failure_class": original.failure_class,
                "causal_role": original.causal_role,
            },
            "outcome": outcome,
        }),
    )
}

fn generated(seed: u64, count: usize) -> Vec<SavedCase> {
    let mut cases = Vec::new();
    for (index, case) in lifecycle::generate(seed, count).into_iter().enumerate() {
        cases.push(SavedCase::new(
            support::mix(seed, 0x11, index as u64),
            Program::Lifecycle(case),
        ));
    }
    for (index, case) in carrier::generate(seed, count).into_iter().enumerate() {
        cases.push(SavedCase::new(
            support::mix(seed, 0x22, index as u64),
            Program::Carrier(case),
        ));
    }
    for (index, case) in wire::generate(seed, count).into_iter().enumerate() {
        cases.push(SavedCase::new(
            support::mix(seed, 0x33, index as u64),
            Program::Wire(case),
        ));
    }
    for (index, case) in wire_native::generate(seed, count).into_iter().enumerate() {
        cases.push(SavedCase::new(
            support::mix(seed, 0x44, index as u64),
            Program::WireNative(case),
        ));
    }
    for (index, case) in advertisement::generate(seed, count).into_iter().enumerate() {
        cases.push(SavedCase::new(
            support::mix(seed, 0x55, index as u64),
            Program::Advertisement(case),
        ));
    }
    cases
}

#[test]
fn programs() {
    support::install_factory(|| {
        let parts = swactor::runtime::RuntimeParts::new(swactor::runtime::RuntimeConfig::default())
            .with_extension(std::sync::Arc::new(swactor::std::StdExtension::new()));
        let runtime = parts.runtime().clone();
        let engine = swactor_engine::Engine::new(
            parts,
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default())
                .expect("native fixture backend"),
        )
        .expect("native fixture engine");
        let tasks = engine.task_spawner();
        (engine, tasks, runtime)
    });
    let seed = number("IROH_DRIVER_FUZZ_SEED", 0x10d1_2026, u64::MAX);
    let count = number("IROH_DRIVER_FUZZ_CASES", 2, MAX_CASES) as usize;
    let cases = if let Some(path) = std::env::var_os("IROH_DRIVER_FUZZ_REPLAY") {
        vec![load_case(Path::new(&path))]
    } else {
        generated(seed, count)
    };
    assert!(!cases.is_empty(), "campaign must contain programs");
    let corpus = std::env::var_os("IROH_DRIVER_FUZZ_CORPUS_DIR")
        .map(|path| run_directory(PathBuf::from(path)));
    if let Some(directory) = &corpus {
        eprintln!("iroh-driver fuzz corpus={}", directory.display());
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
                eprintln!(
                    "iroh-driver fuzz case={index} requested={:?} reached={:?} completed={:?}",
                    observation.coverage.requested,
                    observation.coverage.reached,
                    observation.coverage.completed,
                );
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
        "iroh-driver fuzz passed {} programs; seed={seed}",
        cases.len()
    );
}

#[test]
fn generated_programs_have_executable_obligations() {
    for (index, case) in generated(0x10d1_2026, 2).iter().enumerate() {
        case.validate()
            .unwrap_or_else(|error| panic!("case {index}: {error}"));
    }
}

#[test]
fn coverage_requires_observed_carrier_verification() {
    let mut case = carrier_obligation_case();
    let original = case.clone();
    let Program::Carrier(carrier) = &mut case.program else {
        unreachable!()
    };
    carrier.steps.clear();
    let mut failure = case.execute().unwrap_err();
    assert_eq!(failure.failure_class, "invalid_case");
    let evidence = failure.observation.take().unwrap();
    assert_eq!(
        evidence["coverage"]["requested"],
        serde_json::json!(["driver.carrier-binding"])
    );
    assert_eq!(evidence["coverage"]["reached"], serde_json::json!([]));
    assert_eq!(evidence["coverage"]["completed"], serde_json::json!([]));

    // Even an otherwise valid, nonempty carrier program cannot claim binding
    // merely because it belongs to the carrier language.
    let Program::Carrier(carrier) = &mut case.program else {
        unreachable!()
    };
    carrier.steps.push(carrier::Step {
        id: 2,
        op: carrier::Op::Shutdown { node: 0 },
    });
    carrier.validate().unwrap();
    assert_eq!(case.execute().unwrap_err().failure_class, "invalid_case");

    let execution = original.execute().unwrap();
    assert_eq!(execution.coverage.requested, ["driver.carrier-binding"]);
    assert_eq!(execution.coverage.reached, execution.coverage.requested);
    assert_eq!(execution.coverage.completed, execution.coverage.requested);

    // A reached check is not a completed obligation when its evidence fails.
    let mut observed = original.program.run().unwrap();
    let Observation::Carrier(carrier) = &mut observed else {
        unreachable!()
    };
    carrier.carrier_checks[1] = true;
    let mut failure = original.check_execution(observed).unwrap_err();
    assert_eq!(failure.invariant, "driver.carrier-binding");
    let evidence = failure.observation.take().unwrap();
    assert_eq!(
        evidence["coverage"]["reached"],
        serde_json::json!(["driver.carrier-binding"])
    );
    assert_eq!(evidence["coverage"]["completed"], serde_json::json!([]));

    // The post-execution gate independently rejects an unchecked obligation.
    let Program::Carrier(carrier) = &mut case.program else {
        unreachable!()
    };
    carrier.steps.clear();
    let observed = case.program.run().unwrap();
    let failure = case.check_execution(observed).unwrap_err();
    assert_eq!(failure.invariant, "driver.coverage");
}

#[test]
fn reductions_preserve_requested_and_actual_obligations() {
    let case = carrier_obligation_case();
    let mut observed = case.program.run().unwrap();
    let Observation::Carrier(carrier) = &mut observed else {
        unreachable!()
    };
    carrier.carrier_checks[1] = true;
    let failure = case.check_execution(observed).unwrap_err();
    let reduced = minimize(&case, &failure, |_| {
        panic!("removing the only required check must fail admission before execution")
    });
    assert_eq!(
        serde_json::to_value(&reduced).unwrap(),
        serde_json::to_value(&case).unwrap(),
    );
    let replayed = reduced.execute().unwrap();
    assert_eq!(replayed.coverage.completed, ["driver.carrier-binding"]);
    assert_eq!(replayed.coverage.reached, replayed.coverage.completed);
}

#[test]
fn final_replay_preserves_matching_alternate_and_success_outcomes() {
    let case = carrier_obligation_case();
    let mut observed = case.program.run().unwrap();
    let Observation::Carrier(carrier) = &mut observed else {
        unreachable!()
    };
    carrier.carrier_checks[1] = true;
    let original = case.check_execution(observed).unwrap_err();
    let root = run_directory(std::env::temp_dir().join("iroh-driver-final-replay"));
    let mut outcomes = vec![
        ("matching", Err(original.clone()), true),
        (
            "setup",
            Err(Failure::setup("fixture unavailable on final replay")),
            false,
        ),
        ("success", case.execute(), false),
    ];
    for (name, field) in [("invariant", 0), ("class", 1), ("role", 2)] {
        let mut alternate = original.clone();
        match field {
            0 => alternate.invariant = "driver.peer-auth".to_owned(),
            1 => alternate.failure_class = "deadline_exhaustion".to_owned(),
            _ => alternate.causal_role = "observation-order".to_owned(),
        }
        outcomes.push((name, Err(alternate), false));
    }
    for (name, outcome, reproduced) in outcomes {
        let directory = root.join(name);
        fs::create_dir(&directory).unwrap();
        save(&directory.join("original.json"), &case).unwrap();
        save(&directory.join("failure.json"), &original).unwrap();
        let original_program = fs::read(directory.join("original.json")).unwrap();
        let original_evidence = fs::read(directory.join("failure.json")).unwrap();
        let expected_outcome = serde_json::to_value(&outcome).unwrap();
        save_final_replay(&directory, &original, outcome).unwrap();
        let replay: serde_json::Value =
            serde_json::from_slice(&fs::read(directory.join("minimal-replay.json")).unwrap())
                .unwrap();
        assert_eq!(replay["reproduced"], reproduced);
        assert_eq!(replay["outcome"], expected_outcome);
        assert_eq!(directory.join("minimal-failure.json").exists(), reproduced);
        assert_eq!(
            fs::read(directory.join("original.json")).unwrap(),
            original_program
        );
        assert_eq!(
            fs::read(directory.join("failure.json")).unwrap(),
            original_evidence
        );
    }
    eprintln!(
        "iroh-driver final replay regression evidence={}",
        root.display()
    );
}

fn carrier_obligation_case() -> SavedCase {
    SavedCase::new(
        4,
        Program::Carrier(carrier::Case {
            seed: 4,
            principals: vec![world::PrincipalSpec::open(1), world::PrincipalSpec::open(2)],
            paused: Vec::new(),
            steps: vec![carrier::Step {
                id: 1,
                op: carrier::Op::RouteOfferCarrier {
                    owner: 0,
                    other: 1,
                    actor: 3,
                    generation: 4,
                },
            }],
        }),
    )
}
