//! Switchboard Files behavioral programs.
//!
//! Five crate-local languages execute the real product seams:
//!
//! - `auth`: durable host enrollment, one-time grant claim, persistence,
//!   revocation, lock ownership, and corrupt state.
//! - `share`: the real share directories, visible-file filtering, bounded
//!   listings, no-clobber publishes, and interrupted-upload cleanup.
//! - `wire`: real record framing and body transfer over in-memory streams,
//!   including malformed records, truncation, completion markers, FIN, and
//!   trailing data.
//! - `exchange`: a real host endpoint and the real phone client over local
//!   QUIC, covering claim, list, download, upload, duplicate, invalid names,
//!   incomplete bodies, restart, and revocation.
//! - `app`: the Android UI/service contract as a deterministic state machine:
//!   refresh, picker/share consent, one active transfer, progress, success,
//!   failure, cancellation, backgrounding, and process death.
//!
//! Controls:
//! - `SWITCHBOARD_FILES_FUZZ_SEED` (u64)
//! - `SWITCHBOARD_FILES_FUZZ_CASES` (additional programs per language, except
//!   exchange; default 2, maximum 8)
//! - `SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES` (additional exchange programs;
//!   default 1, maximum 4)
//! - `SWITCHBOARD_FILES_FUZZ_REPLAY` (path to one saved case)
//! - `SWITCHBOARD_FILES_FUZZ_CORPUS_DIR` (fresh run directory)
//! - `SWITCHBOARD_FILES_FUZZ_ARTIFACT_DIR` (failure directory root)
//!
//! Replay executes the stored program; it never regenerates from the seed.
//! Reduction keeps the original failure identity and rejects candidates whose
//! semantic failure differs.

#[path = "fuzz_ir/app.rs"]
mod app;
#[path = "fuzz_ir/auth.rs"]
mod auth;
#[path = "fuzz_ir/exchange.rs"]
mod exchange;
#[path = "fuzz_ir/share.rs"]
mod share;
#[path = "fuzz_ir/support.rs"]
mod support;
#[path = "fuzz_ir/wire.rs"]
mod wire;

use std::{
    env, fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

const SCHEMA_VERSION: u32 = 1;
const GENERATOR_VERSION: u32 = 1;
const MAX_ADDITIONAL: u64 = 8;
const MAX_EXCHANGE_ADDITIONAL: u64 = 4;
const MAX_SHRINK_ATTEMPTS: usize = 24;

#[derive(Clone, Debug, Serialize)]
pub struct Failure {
    invariant: String,
    failure_class: String,
    detail: String,
}

impl Failure {
    pub fn model(invariant: &str, detail: String) -> Self {
        Self {
            invariant: invariant.to_owned(),
            failure_class: "model_violation".to_owned(),
            detail,
        }
    }

    pub fn fixture(invariant: &str, detail: String) -> Self {
        Self {
            invariant: invariant.to_owned(),
            failure_class: "fixture_failure".to_owned(),
            detail,
        }
    }

    fn same_identity(&self, other: &Self) -> bool {
        self.invariant == other.invariant && self.failure_class == other.failure_class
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
    App(app::Case),
    Auth(auth::Case),
    Exchange(exchange::Case),
    Share(share::Case),
    Wire(wire::Case),
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", content = "observation", rename_all = "snake_case")]
enum Observation {
    App(app::Observation),
    Auth(auth::Observation),
    Exchange(exchange::Observation),
    Share(share::Observation),
    Wire(wire::Observation),
}

impl SavedCase {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!(
                "unsupported schema version {}",
                self.schema_version
            ));
        }
        if self.generator_version != GENERATOR_VERSION {
            return Err(format!(
                "unsupported generator version {}",
                self.generator_version
            ));
        }
        match &self.program {
            Program::App(case) => case.validate(),
            Program::Auth(case) => case.validate(),
            Program::Exchange(case) => case.validate(),
            Program::Share(case) => case.validate(),
            Program::Wire(case) => case.validate(),
        }
    }

    fn execute(&self) -> Result<Observation, Failure> {
        match &self.program {
            Program::App(case) => case.execute().map(Observation::App),
            Program::Auth(case) => case.execute().map(Observation::Auth),
            Program::Exchange(case) => case.execute().map(Observation::Exchange),
            Program::Share(case) => case.execute().map(Observation::Share),
            Program::Wire(case) => case.execute().map(Observation::Wire),
        }
    }

    fn shrink(&self) -> Vec<Self> {
        let cases: Vec<Program> = match &self.program {
            Program::App(case) => case.shrink().into_iter().map(Program::App).collect(),
            Program::Auth(case) => case.shrink().into_iter().map(Program::Auth).collect(),
            Program::Exchange(case) => case.shrink().into_iter().map(Program::Exchange).collect(),
            Program::Share(case) => case.shrink().into_iter().map(Program::Share).collect(),
            Program::Wire(case) => case.shrink().into_iter().map(Program::Wire).collect(),
        };
        cases
            .into_iter()
            .map(|program| Self {
                schema_version: self.schema_version,
                generator_version: self.generator_version,
                seed: self.seed,
                program,
            })
            .collect()
    }
}

fn number(name: &str, default: u64, maximum: u64) -> u64 {
    let value = env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default);
    assert!(
        (1..=maximum).contains(&value),
        "{name} must be between 1 and {maximum}"
    );
    value
}

fn build_cases(seed: u64, additional: u64, exchange_additional: u64) -> Vec<SavedCase> {
    let mut programs = Vec::new();
    for case in app::seeds() {
        programs.push(Program::App(case));
    }
    for case in app::generate(seed ^ 0x6170_7001, additional as usize) {
        programs.push(Program::App(case));
    }
    for case in auth::seeds() {
        programs.push(Program::Auth(case));
    }
    for case in auth::generate(seed ^ 0x6175_7468, additional as usize) {
        programs.push(Program::Auth(case));
    }
    for case in exchange::seeds() {
        programs.push(Program::Exchange(case));
    }
    for case in exchange::generate(seed ^ 0x6578_6368, exchange_additional as usize) {
        programs.push(Program::Exchange(case));
    }
    for case in share::seeds() {
        programs.push(Program::Share(case));
    }
    for case in share::generate(seed ^ 0x7368_6172, additional as usize) {
        programs.push(Program::Share(case));
    }
    for case in wire::seeds() {
        programs.push(Program::Wire(case));
    }
    for case in wire::generate(seed ^ 0x7769_7265, additional as usize) {
        programs.push(Program::Wire(case));
    }
    programs
        .into_iter()
        .map(|program| SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed,
            program,
        })
        .collect()
}

fn minimize(
    original: &SavedCase,
    failure: &Failure,
    mut execute: impl FnMut(&SavedCase) -> Result<(), Failure>,
) -> SavedCase {
    let mut best = original.clone();
    for _ in 0..MAX_SHRINK_ATTEMPTS {
        let mut improved = false;
        for candidate in best.shrink() {
            if candidate.validate().is_err() {
                continue;
            }
            if let Err(candidate_failure) = execute(&candidate)
                && candidate_failure.same_identity(failure)
            {
                best = candidate;
                improved = true;
                break;
            }
        }
        if !improved {
            break;
        }
    }
    best
}

fn artifact_directory() -> PathBuf {
    env::var_os("SWITCHBOARD_FILES_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let stamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|value| value.as_nanos())
                .unwrap_or_default();
            std::env::temp_dir().join(format!(
                "switchboard-files-fuzz-artifact-{}-{stamp}",
                std::process::id()
            ))
        })
}

fn save(path: &Path, value: &impl Serialize) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create fuzz artifact directory");
    }
    let bytes = serde_json::to_vec_pretty(value).expect("serialize fuzz artifact");
    fs::write(path, bytes).expect("write fuzz artifact");
}

fn failed_case(case: &SavedCase, failure: &Failure) -> ! {
    let minimized = minimize(case, failure, |candidate| candidate.execute().map(|_| ()));
    let directory = artifact_directory();
    save(&directory.join("case.json"), &minimized);
    save(&directory.join("failure.json"), failure);
    panic!(
        "{}: {} (saved to {})",
        failure.invariant,
        failure.detail,
        directory.display()
    );
}

fn load_case(path: &Path) -> SavedCase {
    let bytes = fs::read(path).expect("read saved fuzz case");
    serde_json::from_slice(&bytes).expect("parse saved fuzz case")
}

#[derive(Debug, Default, Serialize)]
struct Counts {
    attempted: usize,
    completed: usize,
}

impl Counts {
    fn record(&mut self, result: &Result<Observation, Failure>) {
        self.attempted += 1;
        self.completed += usize::from(result.is_ok());
    }
}

#[derive(Serialize)]
struct Summary<'a> {
    #[serde(flatten)]
    total: &'a Counts,
    app: &'a Counts,
    auth: &'a Counts,
    exchange: &'a Counts,
    share: &'a Counts,
    wire: &'a Counts,
    generated: u64,
    exchange_generated: u64,
}

#[test]
fn programs() {
    support::install_mint(|engine| engine.task_spawner());
    let seed = number("SWITCHBOARD_FILES_FUZZ_SEED", 0x1465_2026, u64::MAX);
    let additional = number("SWITCHBOARD_FILES_FUZZ_CASES", 2, MAX_ADDITIONAL);
    let exchange_additional = number(
        "SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES",
        1,
        MAX_EXCHANGE_ADDITIONAL,
    );
    let replay = env::var_os("SWITCHBOARD_FILES_FUZZ_REPLAY");
    let cases = if let Some(path) = &replay {
        vec![load_case(Path::new(path))]
    } else {
        build_cases(seed, additional, exchange_additional)
    };
    assert!(!cases.is_empty(), "campaign must contain programs");
    let corpus = env::var_os("SWITCHBOARD_FILES_FUZZ_CORPUS_DIR").map(PathBuf::from);
    if let Some(directory) = &corpus {
        eprintln!("switchboard files fuzz corpus={}", directory.display());
    }
    let mut total = Counts::default();
    let mut app = Counts::default();
    let mut auth = Counts::default();
    let mut exchange = Counts::default();
    let mut share = Counts::default();
    let mut wire = Counts::default();
    for (index, case) in cases.iter().enumerate() {
        case.validate()
            .unwrap_or_else(|error| panic!("invalid generated case {index}: {error}"));
        if let Some(directory) = &corpus {
            save(&directory.join(format!("{index:04}-case.json")), case);
        }
        let result = case.execute();
        total.record(&result);
        match &case.program {
            Program::App(_) => app.record(&result),
            Program::Auth(_) => auth.record(&result),
            Program::Exchange(_) => exchange.record(&result),
            Program::Share(_) => share.record(&result),
            Program::Wire(_) => wire.record(&result),
        }
        match result {
            Ok(observation) => {
                if let Some(directory) = &corpus {
                    save(
                        &directory.join(format!("{index:04}-observation.json")),
                        &observation,
                    );
                }
            }
            Err(failure) => failed_case(case, &failure),
        }
    }
    eprintln!(
        "switchboard files fuzz attempted={}, completed={}; app={}/{} auth={}/{} exchange={}/{} share={}/{} wire={}/{}; seed={seed}",
        total.attempted,
        total.completed,
        app.completed,
        app.attempted,
        auth.completed,
        auth.attempted,
        exchange.completed,
        exchange.attempted,
        share.completed,
        share.attempted,
        wire.completed,
        wire.attempted,
    );
    if let Some(directory) = &corpus {
        save(
            &directory.join("summary.json"),
            &Summary {
                total: &total,
                app: &app,
                auth: &auth,
                exchange: &exchange,
                share: &share,
                wire: &wire,
                generated: if replay.is_some() { 0 } else { additional },
                exchange_generated: if replay.is_some() {
                    0
                } else {
                    exchange_additional
                },
            },
        );
    }
}

#[test]
fn validator_rejects_empty_or_unversioned_programs() {
    for program in [
        Program::App(app::Case { ops: Vec::new() }),
        Program::Auth(auth::Case { ops: Vec::new() }),
        Program::Exchange(exchange::Case { ops: Vec::new() }),
        Program::Share(share::Case { ops: Vec::new() }),
        Program::Wire(wire::Case { ops: Vec::new() }),
    ] {
        let case = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program,
        };
        assert!(case.validate().is_err());
    }
    let future = SavedCase {
        schema_version: SCHEMA_VERSION + 1,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: Program::App(app::Case {
            ops: vec![app::Op::Open],
        }),
    };
    assert!(future.validate().is_err());
}

#[test]
fn oracles_reject_corrupted_observations() {
    support::install_mint(|engine| engine.task_spawner());
    let cases = [
        ("app", Program::App(app::seeds().remove(0))),
        ("auth", Program::Auth(auth::seeds().remove(0))),
        ("share", Program::Share(share::seeds().remove(0))),
        ("wire", Program::Wire(wire::seeds().remove(0))),
        ("exchange", Program::Exchange(exchange::seeds().remove(0))),
    ];
    for (name, program) in cases {
        let case = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program,
        };
        let observation = case.execute().expect("seed executes");
        let mut corrupted = observation;
        match (&case.program, &mut corrupted) {
            (Program::App(case), Observation::App(observation)) => app::corrupt(case, observation),
            (Program::Auth(case), Observation::Auth(observation)) => {
                auth::corrupt(case, observation)
            }
            (Program::Exchange(case), Observation::Exchange(observation)) => {
                exchange::corrupt(case, observation)
            }
            (Program::Share(case), Observation::Share(observation)) => {
                share::corrupt(case, observation)
            }
            (Program::Wire(case), Observation::Wire(observation)) => {
                wire::corrupt(case, observation)
            }
            _ => unreachable!(),
        }
        let rejected = match (&case.program, &corrupted) {
            (Program::App(case), Observation::App(observation)) => case.check(observation),
            (Program::Auth(case), Observation::Auth(observation)) => case.check(observation),
            (Program::Exchange(case), Observation::Exchange(observation)) => {
                case.check(observation)
            }
            (Program::Share(case), Observation::Share(observation)) => case.check(observation),
            (Program::Wire(case), Observation::Wire(observation)) => case.check(observation),
            _ => unreachable!(),
        };
        assert!(
            rejected.is_err(),
            "{name} oracle accepted a corrupted history"
        );
    }
}
