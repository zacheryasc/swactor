//! Switchboard local behavioral programs (spec §14).
//!
//! Six crate-local languages execute the real component: `frames` (wire
//! interpretation), `names` (durable pins, identity, bootstrap, telemetry
//! generation), `session` (real shell pumps and children), `ipc` (private Unix
//! endpoints), `lifecycle` (actor transitions and engine timers), and `copy`
//! (streamed file receipt and destination publication). Each
//! language has an independent model, replay, reduction and an oracle-negative
//! test on a corrupted copy of a real history.
//!
//! Controls:
//! - `SWITCHBOARD_COMPONENT_FUZZ_SEED` (u64)
//! - `SWITCHBOARD_COMPONENT_FUZZ_CASES` (additional programs per non-copy language, maximum 16)
//! - `SWITCHBOARD_COPY_FUZZ_CASES` (additional copy programs, default and maximum 16)
//! - `SWITCHBOARD_COMPONENT_FUZZ_REPLAY` (one saved case)
//! - `SWITCHBOARD_COMPONENT_FUZZ_CORPUS_DIR` (fresh run directory)
//! - `SWITCHBOARD_COMPONENT_FUZZ_ARTIFACT_DIR` (failure directory root)
//! - `SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED` (0/1; require every selected
//!   program's coverage to complete, rather than allow optional unsupported lanes)
//!
//! E2E authorization, TOFU name resolution, autonomous recovery and production
//! telemetry identity remain handoffs to the companion fleet runner. Native
//! Windows console/ConPTY is unsupported by this unit target.

#[path = "fuzz_ir/access.rs"]
mod access;
#[path = "fuzz_ir/admin.rs"]
mod admin_language;
#[path = "fuzz_ir/concurrency.rs"]
mod concurrency;
#[path = "fuzz_ir/copy.rs"]
mod copy;
#[cfg(unix)]
#[path = "fuzz_ir/dispatch.rs"]
mod dispatch;
#[path = "fuzz_ir/frames.rs"]
mod frames;
#[cfg(unix)]
#[path = "fuzz_ir/ipc.rs"]
mod ipc;
#[path = "fuzz_ir/lifecycle.rs"]
mod lifecycle;
#[path = "fuzz_ir/mutation.rs"]
mod mutation;
#[path = "fuzz_ir/names.rs"]
mod names;
#[path = "fuzz_ir/records.rs"]
mod records;
#[path = "fuzz_ir/records_actor.rs"]
mod records_actor;
#[cfg(unix)]
#[path = "fuzz_ir/session.rs"]
mod session;
#[path = "fuzz_ir/store.rs"]
mod store;
#[path = "fuzz_ir/support.rs"]
mod support;

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

const SCHEMA_VERSION: u32 = 1;
const GENERATOR_VERSION: u32 = 4;
const MAX_CASE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SHRINK_ATTEMPTS: usize = 40;
const MAX_ADDITIONAL_CASES: u64 = 16;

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
    Frames(frames::Case),
    Names(names::Case),
    Lifecycle(lifecycle::Case),
    Copy(copy::Case),
    Access(access::Case),
    Records(records::Case),
    RecordsActor(records_actor::Case),
    Admin(admin_language::Case),
    Store(store::Case),
    #[cfg(unix)]
    Dispatch(dispatch::Case),
    #[cfg(unix)]
    Session(session::Case),
    #[cfg(unix)]
    Ipc(ipc::Case),
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", content = "observation", rename_all = "snake_case")]
enum Observation {
    Frames(frames::Observation),
    Names(names::Observation),
    Lifecycle(lifecycle::Observation),
    Copy(copy::Observation),
    Access(Vec<String>),
    Records(Vec<String>),
    RecordsActor(Vec<String>),
    Admin(Vec<String>),
    Store(Vec<String>),
    #[cfg(unix)]
    Dispatch(Vec<String>),
    #[cfg(unix)]
    Session(session::Observation),
    #[cfg(unix)]
    Ipc(ipc::Observation),
}

impl SavedCase {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!("unsupported case schema {}", self.schema_version));
        }
        match &self.program {
            Program::Frames(case) => case.validate(),
            Program::Names(case) => case.validate(),
            Program::Lifecycle(case) => case.validate(),
            Program::Copy(case) => case.validate(),
            Program::Access(case) => case.validate(),
            Program::Records(case) => case.validate(),
            Program::RecordsActor(case) => case.validate(),
            Program::Admin(case) => case.validate(),
            Program::Store(case) => case.validate(),
            #[cfg(unix)]
            Program::Dispatch(case) => case.validate(),
            #[cfg(unix)]
            Program::Session(case) => case.validate(),
            #[cfg(unix)]
            Program::Ipc(case) => case.validate(),
        }
    }

    fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        // Each language runs the real SUT, then its independent oracle.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &self.program {
            Program::Frames(case) => case.run().map(Observation::Frames),
            Program::Names(case) => case.run().map(Observation::Names),
            Program::Lifecycle(case) => case.run().map(Observation::Lifecycle),
            Program::Copy(case) => case.run().map(Observation::Copy),
            Program::Access(case) => access::run(case)
                .map(Observation::Access)
                .map_err(|detail| Failure::new("switchboard.access", detail)),
            Program::Records(case) => records::run(case)
                .map(Observation::Records)
                .map_err(|detail| Failure::new("switchboard.records", detail)),
            Program::RecordsActor(case) => records_actor::run(case)
                .map(Observation::RecordsActor)
                .map_err(|detail| Failure::new("switchboard.records-actor", detail)),
            Program::Admin(case) => admin_language::run(case)
                .map(Observation::Admin)
                .map_err(|detail| Failure::new("switchboard.admin", detail)),
            Program::Store(case) => store::run(case)
                .map(Observation::Store)
                .map_err(|detail| Failure::new("switchboard.store", detail)),
            #[cfg(unix)]
            Program::Dispatch(case) => dispatch::run(case).map(Observation::Dispatch),
            #[cfg(unix)]
            Program::Session(case) => case.run().map(Observation::Session),
            #[cfg(unix)]
            Program::Ipc(case) => case.run().map(Observation::Ipc),
        }))
        .unwrap_or_else(|payload| {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string execution panic");
            Err(Failure::new("execution_panic", message))
        })
    }

    fn reductions(&self) -> Vec<Self> {
        let wrap = |program| Self {
            schema_version: self.schema_version,
            generator_version: self.generator_version,
            seed: self.seed,
            program,
        };
        match &self.program {
            Program::Frames(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Frames(case)))
                .collect(),
            Program::Names(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Names(case)))
                .collect(),
            Program::Lifecycle(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Lifecycle(case)))
                .collect(),
            Program::Copy(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Copy(case)))
                .collect(),
            Program::Access(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Access(case)))
                .collect(),
            Program::Records(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Records(case)))
                .collect(),
            Program::RecordsActor(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::RecordsActor(case)))
                .collect(),
            Program::Admin(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Admin(case)))
                .collect(),
            Program::Store(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Store(case)))
                .collect(),
            #[cfg(unix)]
            Program::Dispatch(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Dispatch(case)))
                .collect(),
            #[cfg(unix)]
            Program::Session(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Session(case)))
                .collect(),
            #[cfg(unix)]
            Program::Ipc(case) => case
                .reductions()
                .into_iter()
                .map(|case| wrap(Program::Ipc(case)))
                .collect(),
        }
    }
}

/// Retain the original failure identity; an invalid candidate or a different
/// failure is not progress.
fn minimize(
    original: &SavedCase,
    failure: &Failure,
    mut execute: impl FnMut(&SavedCase) -> Result<(), Failure>,
) -> SavedCase {
    let mut best = original.clone();
    let deadline = Instant::now() + Duration::from_secs(20);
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
    let case: SavedCase = serde_json::from_slice(&bytes).expect("decode switchboard replay case");
    case.validate().expect("validate switchboard replay case");
    case
}

fn failed_case(case: &SavedCase, failure: &Failure) -> ! {
    let root = std::env::var_os("SWITCHBOARD_COMPONENT_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("switchboard-component-fuzz-failures"));
    let directory = support::run_directory(root, "switchboard-component");
    support::save(&directory.join("original.json"), case)
        .expect("persist original failing program");
    support::save(&directory.join("failure.json"), failure).expect("persist failure evidence");
    eprintln!(
        "switchboard component fuzz violation={} seed={} evidence={}",
        failure.invariant,
        case.seed,
        directory.display()
    );
    let reduced = minimize(case, failure, |candidate| candidate.execute().map(|_| ()));
    support::save(&directory.join("minimal.json"), &reduced)
        .expect("persist reduced failing program");
    match reduced.execute() {
        Err(reduced_failure) if failure.same_violation(&reduced_failure) => {
            support::save(&directory.join("minimal-failure.json"), &reduced_failure)
                .expect("persist reduced evidence");
        }
        other => support::save(
            &directory.join("minimal-replay.json"),
            &format!("{other:?}"),
        )
        .expect("persist non-reproducing reduction evidence"),
    }
    panic!(
        "{}: {}; replay with SWITCHBOARD_COMPONENT_FUZZ_REPLAY={}",
        failure.invariant,
        failure.detail,
        directory.join("original.json").display()
    );
}

fn build_cases(seed: u64, additional: u64, copy_additional: u64) -> Vec<SavedCase> {
    let mut programs = Vec::new();
    for case in frames::seeds() {
        programs.push(Program::Frames(case));
    }
    for case in frames::generate(seed ^ 0x6672_616d_6573, additional as usize) {
        programs.push(Program::Frames(case));
    }
    for case in names::seeds() {
        programs.push(Program::Names(case));
    }
    for case in names::generate(seed ^ 0x6e61_6d65_7301, additional as usize) {
        programs.push(Program::Names(case));
    }
    for case in lifecycle::seeds() {
        programs.push(Program::Lifecycle(case));
    }
    for case in lifecycle::generate(seed ^ 0x6c69_6665_6379, additional as usize) {
        programs.push(Program::Lifecycle(case));
    }
    for case in copy::seeds() {
        programs.push(Program::Copy(case));
    }
    for case in copy::generate(seed ^ 0x636f_7079_0001, copy_additional as usize) {
        programs.push(Program::Copy(case));
    }
    for case in access::seeds() {
        programs.push(Program::Access(case));
    }
    for case in access::generate(seed ^ 0x6163_6365_7373, additional as usize) {
        programs.push(Program::Access(case));
    }
    for case in records::seeds() {
        programs.push(Program::Records(case));
    }
    for case in records::generate(seed ^ 0x7265_636f_7264, additional as usize) {
        programs.push(Program::Records(case));
    }
    for case in records_actor::seeds() {
        programs.push(Program::RecordsActor(case));
    }
    for case in records_actor::generate(seed ^ 0x7265_6361_6374, additional as usize) {
        programs.push(Program::RecordsActor(case));
    }
    for case in admin_language::generate(seed ^ 0x6164_6d69_6e01, additional as usize) {
        programs.push(Program::Admin(case));
    }
    for case in store::generate(seed ^ 0x7374_6f72_6501, additional as usize) {
        programs.push(Program::Store(case));
    }
    #[cfg(unix)]
    {
        for case in dispatch::seeds() {
            programs.push(Program::Dispatch(case));
        }
        for case in dispatch::generate(seed ^ 0x6469_7370_6174, additional as usize) {
            programs.push(Program::Dispatch(case));
        }
    }
    #[cfg(unix)]
    {
        for case in session::seeds() {
            programs.push(Program::Session(case));
        }
        for case in session::generate(seed ^ 0x7365_7373_696f, additional as usize) {
            programs.push(Program::Session(case));
        }
        for case in ipc::seeds() {
            programs.push(Program::Ipc(case));
        }
        for case in ipc::generate(seed ^ 0x6970_6300_0001, additional as usize) {
            programs.push(Program::Ipc(case));
        }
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

#[derive(Debug, Default, Serialize)]
struct CampaignCounts {
    attempted: usize,
    completed: usize,
    unsupported: usize,
}

#[derive(Serialize)]
struct CampaignSummary<'a> {
    #[serde(flatten)]
    total: &'a CampaignCounts,
    copy: &'a CampaignCounts,
    generated_per_non_copy_language: u64,
    generated_copy: u64,
}

impl CampaignCounts {
    fn record(&mut self, result: &Result<Observation, Failure>) {
        self.attempted += 1;
        match result {
            Ok(_) => self.completed += 1,
            Err(failure) if failure.invariant == "unsupported_capability" => self.unsupported += 1,
            Err(_) => {}
        }
    }

    fn qualification(&self, explicit_replay: bool, require_supported: bool) -> Result<(), Failure> {
        if self.unsupported > 0 && (explicit_replay || require_supported || self.completed == 0) {
            return Err(Failure::new(
                "unsupported_capability",
                format!(
                    "qualification incomplete: attempted={}, completed={}, unsupported={}; explicit_replay={explicit_replay}, require_supported={require_supported}",
                    self.attempted, self.completed, self.unsupported,
                ),
            ));
        }
        Ok(())
    }
}

#[test]
fn peering_languages() {
    for case in access::seeds() {
        access::run(&case).unwrap_or_else(|error| panic!("access seed {}: {error}", case.seed));
    }
    for case in access::generate(7, 4) {
        access::run(&case)
            .unwrap_or_else(|error| panic!("access generated {}: {error}", case.seed));
    }
    for case in records::seeds() {
        records::run(&case).unwrap_or_else(|error| panic!("records seed {}: {error}", case.seed));
    }
    for case in records::generate(7, 4) {
        records::run(&case)
            .unwrap_or_else(|error| panic!("records generated {}: {error}", case.seed));
    }
}

#[test]
fn admin_language_campaign() {
    for case in admin_language::seeds() {
        admin_language::run(&case)
            .unwrap_or_else(|error| panic!("admin seed {}: {error}", case.seed));
    }
    for case in admin_language::generate(7, 4) {
        admin_language::run(&case)
            .unwrap_or_else(|error| panic!("admin generated {}: {error}", case.seed));
    }
}

#[test]
fn store_language_campaign() {
    for case in store::seeds() {
        store::run(&case).unwrap_or_else(|error| panic!("store seed {}: {error}", case.seed));
    }
    for case in store::generate(7, 4) {
        store::run(&case).unwrap_or_else(|error| panic!("store generated {}: {error}", case.seed));
    }
}

#[test]
fn store_persistence_language() {
    support::install_mint(|engine| engine.task_spawner());
    store::persistence().unwrap_or_else(|error| panic!("store persistence: {error}"));
}

#[test]
fn programs() {
    support::install_mint(|engine| engine.task_spawner());
    let seed = number("SWITCHBOARD_COMPONENT_FUZZ_SEED", 0x1465_2026, u64::MAX);
    let additional = number("SWITCHBOARD_COMPONENT_FUZZ_CASES", 1, MAX_ADDITIONAL_CASES);
    let copy_additional = number(
        "SWITCHBOARD_COPY_FUZZ_CASES",
        MAX_ADDITIONAL_CASES,
        MAX_ADDITIONAL_CASES,
    );
    assert!(
        copy_additional > 0,
        "SWITCHBOARD_COPY_FUZZ_CASES must be positive"
    );
    assert!(
        additional > 0,
        "SWITCHBOARD_COMPONENT_FUZZ_CASES must be positive"
    );
    let replay = std::env::var_os("SWITCHBOARD_COMPONENT_FUZZ_REPLAY");
    let require_supported = number("SWITCHBOARD_COMPONENT_FUZZ_REQUIRE_SUPPORTED", 0, 1) == 1;
    let cases = if let Some(path) = &replay {
        vec![load_case(Path::new(path))]
    } else {
        build_cases(seed, additional, copy_additional)
    };
    assert!(
        !cases.is_empty(),
        "campaign must contain behavioral programs"
    );
    let corpus = std::env::var_os("SWITCHBOARD_COMPONENT_FUZZ_CORPUS_DIR")
        .map(|path| support::run_directory(PathBuf::from(path), "switchboard-component"));
    if let Some(directory) = &corpus {
        eprintln!("switchboard component fuzz corpus={}", directory.display());
    }
    let mut counts = CampaignCounts::default();
    let mut copy_counts = CampaignCounts::default();
    for (index, case) in cases.iter().enumerate() {
        case.validate()
            .unwrap_or_else(|error| panic!("invalid generated case {index}: {error}"));
        if let Some(directory) = &corpus {
            support::save(&directory.join(format!("{index:04}-case.json")), case)
                .expect("save campaign case");
        }
        let result = case.execute();
        counts.record(&result);
        if matches!(&case.program, Program::Copy(_)) {
            copy_counts.record(&result);
        }
        match result {
            Ok(observation) => {
                if let Some(directory) = &corpus {
                    support::save(
                        &directory.join(format!("{index:04}-observation.json")),
                        &observation,
                    )
                    .expect("save observed behavior");
                }
            }
            Err(failure) if failure.invariant == "unsupported_capability" => {
                if let Some(directory) = &corpus {
                    support::save(
                        &directory.join(format!("{index:04}-unsupported.json")),
                        &failure,
                    )
                    .expect("save unsupported capability evidence");
                }
                eprintln!(
                    "switchboard component unsupported: {} ({})",
                    failure.detail, case.seed
                );
            }
            Err(failure) => failed_case(case, &failure),
        }
    }
    let (generated_per_non_copy_language, generated_copy) = if replay.is_some() {
        (0, 0)
    } else {
        (additional, copy_additional)
    };
    eprintln!(
        "switchboard component fuzz attempted={}, completed={}, unsupported={}; copy attempted={}, completed={}, unsupported={} ({generated_per_non_copy_language} generated per non-copy language, {generated_copy} generated copy); seed={seed}",
        counts.attempted,
        counts.completed,
        counts.unsupported,
        copy_counts.attempted,
        copy_counts.completed,
        copy_counts.unsupported,
    );
    if let Some(directory) = &corpus {
        let summary = CampaignSummary {
            total: &counts,
            copy: &copy_counts,
            generated_per_non_copy_language,
            generated_copy,
        };
        support::save(&directory.join("summary.json"), &summary).expect("save campaign counts");
    }
    // Capability gaps are not product findings: do not minimize or relabel them.
    counts
        .qualification(replay.is_some(), require_supported)
        .unwrap_or_else(|failure| panic!("{}: {}", failure.invariant, failure.detail));
}

#[test]
fn validator_rejects_broken_programs() {
    let frame = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: Program::Frames(frames::Case { ops: Vec::new() }),
    };
    assert!(frame.validate().is_err());

    let lifecycle = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: Program::Lifecycle(lifecycle::Case {
            ops: vec![lifecycle::Op::StopOk],
        }),
    };
    assert!(lifecycle.validate().is_err());

    let version = SavedCase {
        schema_version: SCHEMA_VERSION + 1,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: Program::Frames(frames::Case {
            ops: vec![frames::Op::Decode {
                bytes: Vec::new(),
                chunk: 1,
            }],
        }),
    };
    assert!(version.validate().is_err());

    #[cfg(unix)]
    {
        let session = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program: Program::Session(session::Case {
                steps: vec![session::Step::Startup {
                    parts: vec![vec![3, 0, 0]],
                }],
            }),
        };
        assert!(session.validate().is_err());
        let ipc = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program: Program::Ipc(ipc::Case {
                ops: vec![ipc::Op::CheckDirectory {
                    private: true,
                    mode: 0o777,
                }],
            }),
        };
        assert!(ipc.validate().is_ok());
        let invalid = SavedCase {
            schema_version: SCHEMA_VERSION,
            generator_version: GENERATOR_VERSION,
            seed: 0,
            program: Program::Ipc(ipc::Case {
                ops: vec![ipc::Op::CheckDirectory {
                    private: true,
                    mode: 0o123,
                }],
            }),
        };
        assert!(invalid.validate().is_err());
    }
}

#[test]
fn fuzz_ir_saved_replay_does_not_use_the_generator() {
    let case = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 7,
        program: Program::Names(names::Case {
            ops: vec![
                names::Op::Load { operator: 0 },
                names::Op::Remember {
                    name: names::NameSpec::Literal("desk".into()),
                    peer: 0,
                },
                names::Op::Inspect,
            ],
        }),
    };
    let encoded = serde_json::to_vec(&case).unwrap();
    let decoded: SavedCase = serde_json::from_slice(&encoded).unwrap();
    decoded.validate().unwrap();
    assert!(matches!(decoded.execute(), Ok(Observation::Names(_))));
    let frame_case = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 8,
        program: Program::Frames(frames::Case {
            ops: vec![frames::Op::Decode {
                bytes: vec![14, 0, 0, 0, 0],
                chunk: 1,
            }],
        }),
    };
    let decoded: SavedCase =
        serde_json::from_slice(&serde_json::to_vec(&frame_case).unwrap()).unwrap();
    assert!(matches!(decoded.execute(), Ok(Observation::Frames(_))));
    support::install_mint(|engine| engine.task_spawner());
    let copy_case = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 9,
        program: Program::Copy(copy::seeds().remove(0)),
    };
    let decoded: SavedCase =
        serde_json::from_slice(&serde_json::to_vec(&copy_case).unwrap()).unwrap();
    assert!(matches!(decoded.execute(), Ok(Observation::Copy(_))));
}

#[test]
fn fuzz_ir_unsupported_outcomes_do_not_complete_required_coverage() {
    let supported = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program: Program::Frames(frames::Case {
            ops: vec![frames::Op::Decode {
                bytes: Vec::new(),
                chunk: 1,
            }],
        }),
    };
    let mut counts = CampaignCounts::default();
    counts.record(&supported.execute());
    // An executor's capability refusal is an outcome, not an oracle pass.
    counts.record(&Err(Failure::new(
        "unsupported_capability",
        "platform capability unavailable",
    )));
    assert_eq!(
        (counts.attempted, counts.completed, counts.unsupported),
        (2, 1, 1)
    );
    counts.qualification(false, false).unwrap();
    assert_eq!(
        counts.qualification(false, true).unwrap_err().invariant,
        "unsupported_capability"
    );
    assert_eq!(
        counts.qualification(true, false).unwrap_err().invariant,
        "unsupported_capability"
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn fuzz_ir_materialized_unsupported_replay_is_not_successful() {
    support::install_mint(|engine| engine.task_spawner());
    #[cfg(unix)]
    let program = Program::Session(session::Case {
        steps: vec![session::Step::TerminalEof],
    });
    #[cfg(not(unix))]
    let program = Program::Names(names::Case {
        ops: vec![names::Op::Load { operator: 0 }, names::Op::SetMode(0o777)],
    });
    let case = SavedCase {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed: 0,
        program,
    };
    let saved = serde_json::to_vec(&case).unwrap();
    let replay: SavedCase = serde_json::from_slice(&saved).unwrap();
    let result = replay.execute();
    assert_eq!(
        result.as_ref().unwrap_err().invariant,
        "unsupported_capability"
    );
    let mut counts = CampaignCounts::default();
    counts.record(&result);
    assert_eq!(
        (counts.attempted, counts.completed, counts.unsupported),
        (1, 0, 1)
    );
    assert_eq!(
        counts.qualification(true, false).unwrap_err().invariant,
        "unsupported_capability"
    );
    assert_eq!(
        counts.qualification(false, true).unwrap_err().invariant,
        "unsupported_capability"
    );
    assert_eq!(
        counts.qualification(false, false).unwrap_err().invariant,
        "unsupported_capability"
    );
}

#[test]
fn dispatch_and_actor_languages() {
    support::install_mint(|engine| engine.task_spawner());
    for case in records_actor::seeds() {
        records_actor::run(&case)
            .unwrap_or_else(|error| panic!("records-actor seed {}: {error}", case.seed));
    }
    for case in records_actor::generate(13, 4) {
        records_actor::run(&case)
            .unwrap_or_else(|error| panic!("records-actor generated {}: {error}", case.seed));
    }
    #[cfg(unix)]
    for case in dispatch::seeds() {
        dispatch::run(&case)
            .unwrap_or_else(|error| panic!("dispatch seed {}: {error:?}", case.seed));
    }
    #[cfg(unix)]
    for case in dispatch::generate(17, 4) {
        dispatch::run(&case)
            .unwrap_or_else(|error| panic!("dispatch generated {}: {error:?}", case.seed));
    }
}
