//! Linux managed-session programs. Replay preserves controlled partial order,
//! not native scheduler decisions. Actor notifications remain unordered. Fixtures
//! have no grandchildren: this does not claim Linux hard-crash tree containment.

#[path = "fuzz_ir/corpus.rs"]
mod corpus;
#[path = "fuzz_ir/fixture.rs"]
mod fixture;
#[path = "fuzz_ir/runner.rs"]
mod runner;
#[path = "fuzz_ir/schema.rs"]
mod schema;

use schema::*;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const WORKER_ENV: &str = "SWACTOR_PROCESS_IR_WORKER";
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        // Short socket paths irrespective of the user-selected artifact path.
        let path = std::env::temp_dir().join(format!(
            "pir-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_case(path: &Path) -> Result<Case, String> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|error| error.to_string())?
        .take(2 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    if bytes.len() > 2 * 1024 * 1024 {
        return Err("case JSON exceeds 2 MiB before deserialization".into());
    }
    let case: Case = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    case.validate()?;
    Ok(case)
}
fn json(path: &Path, value: &impl serde::Serialize) {
    std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}
fn revisions() -> serde_json::Value {
    let revision = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned());
    // Fingerprint the compiled source, not a potentially different checkout at
    // replay time. FNV-1a is an identity hint, explicitly not a security digest.
    let files = [
        ("output.rs", include_str!("output.rs")),
        ("stdin.rs", include_str!("stdin.rs")),
        ("supervisor.rs", include_str!("supervisor.rs")),
        ("actor.rs", include_str!("actor.rs")),
        ("terminal_unix.rs", include_str!("terminal_unix.rs")),
        ("resources.rs", include_str!("resources.rs")),
        ("fuzz_ir.rs", include_str!("fuzz_ir.rs")),
        ("fuzz_ir/schema.rs", include_str!("fuzz_ir/schema.rs")),
        ("fuzz_ir/runner.rs", include_str!("fuzz_ir/runner.rs")),
        ("fuzz_ir/fixture.rs", include_str!("fuzz_ir/fixture.rs")),
        ("fuzz_ir/corpus.rs", include_str!("fuzz_ir/corpus.rs")),
    ];
    let fingerprints: BTreeMap<_, _> = files
        .into_iter()
        .map(|(name, text)| {
            let hash = text.bytes().fold(0xcbf29ce484222325u64, |hash, byte| {
                (hash ^ byte as u64).wrapping_mul(0x100000001b3)
            });
            (name, format!("{hash:016x}"))
        })
        .collect();
    serde_json::json!({ "git_revision": revision, "compiled_source_fnv1a64": fingerprints,
        "platform": "linux", "schema": VERSION, "replay": "controlled partial order; OS scheduling is not replayed",
        "containment": "direct bounded fixture children; no hard-crash grandchild guarantee" })
}
struct Worker {
    child: std::process::Child,
    identities: BTreeMap<(u32, String), fixture::Identity>,
}
impl Worker {
    fn track(&mut self, directory: &Path) {
        if let Ok(registry) = std::fs::read_to_string(directory.join("identities")) {
            for line in registry.lines() {
                let Some((pid, birth)) = line.split_once(' ') else {
                    continue;
                };
                let Ok(pid) = pid.parse::<u32>() else {
                    continue;
                };
                let key = (pid, birth.to_owned());
                if self.identities.contains_key(&key)
                    || fixture::birth(pid).as_deref() != Some(birth)
                {
                    continue;
                }
                if let Ok(identity) = fixture::Identity::open(pid)
                    && fixture::birth(pid).as_deref() == Some(birth)
                {
                    self.identities.insert(key, identity);
                }
            }
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        for identity in self.identities.values() {
            if !identity.exited() {
                identity.kill();
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        while self.identities.values().any(|identity| !identity.exited())
            && Instant::now() < deadline
        {
            std::thread::yield_now();
        }
    }
}
fn isolated(case: &Case) -> RunResult {
    if let Err(error) = case.validate() {
        return RunResult {
            failure: Some(Failure::new(Invariant::InvalidCase, 0, error)),
            observations: Vec::new(),
        };
    }
    let directory = Directory::new();
    json(&directory.0.join("case.json"), case);
    let log = std::fs::File::create(directory.0.join("worker.log")).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "output::fuzz_ir::isolated_worker", "--nocapture"])
        .env(WORKER_ENV, &directory.0)
        .env_remove(fixture::CONFIG_ENV)
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut worker = Worker {
        child,
        identities: BTreeMap::new(),
    };
    let deadline = Instant::now() + Duration::from_millis(case.limits.wall_ms + 2000);
    let mut failure = None;
    loop {
        worker.track(&directory.0);
        if let Some(status) = worker.child.try_wait().unwrap() {
            if !status.success() {
                let log =
                    std::fs::read_to_string(directory.0.join("worker.log")).unwrap_or_default();
                failure = Some(Failure::new(
                    Invariant::WorkerCrash,
                    0,
                    format!("worker {status}: {log}"),
                ));
            }
            break;
        }
        if Instant::now() >= deadline {
            failure = Some(Failure::new(
                Invariant::Deadline,
                0,
                "external watchdog terminated the isolated worker",
            ));
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    worker.track(&directory.0);
    let evidence = std::fs::read(directory.0.join("result.json"))
        .map_err(|error| error.to_string())
        .and_then(|bytes| {
            serde_json::from_slice::<RunResult>(&bytes).map_err(|error| error.to_string())
        });
    let mut result = match evidence {
        Ok(result) => result,
        Err(error) => RunResult {
            failure: Some(failure.take().unwrap_or_else(|| {
                Failure::new(
                    Invariant::WorkerCrash,
                    0,
                    format!("isolated worker did not produce a valid result: {error}"),
                )
            })),
            observations: std::fs::read(directory.0.join("observations.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or_default(),
        },
    };
    if result.failure.is_none() {
        result.failure = failure;
    }
    if result.failure.is_none()
        && worker
            .identities
            .values()
            .any(|identity| !identity.exited())
    {
        result.failure = Some(Failure::new(
            Invariant::OwnerJoined,
            case.steps.len(),
            "isolated worker left a retained native identity alive",
        ));
    }
    // Cleanup is ownership of the parent watchdog, never a pass criterion.
    drop(worker);
    result
}

#[test]
fn isolated_worker() {
    let Some(directory) = std::env::var_os(WORKER_ENV) else {
        return;
    };
    let directory = PathBuf::from(directory);
    let case = read_case(&directory.join("case.json")).unwrap();
    let result = runner::run(&case, &directory);
    json(&directory.join("result.json"), &result);
}

fn persist_failure(case: &Case, result: &RunResult, metadata: &serde_json::Value) -> PathBuf {
    let root = std::env::var_os("PROCESS_FUZZ_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("swactor-process-fuzz-artifacts"));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "case-{}-{}-{}",
        case.seed,
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    json(&path.join("original.json"), case);
    json(&path.join("observations.json"), &result.observations);
    json(&path.join("failure.json"), &result.failure);
    json(&path.join("revisions.json"), metadata);
    let signature = case.failure_signature(result.failure.as_ref().unwrap());
    let (minimal, attempts) =
        corpus::shrink(case, &signature, |candidate| isolated(candidate).failure);
    json(&path.join("minimal.json"), &minimal);
    let replay = isolated(&minimal);
    json(&path.join("minimal-result.json"), &replay);
    json(
        &path.join("shrink.json"),
        &serde_json::json!({
            "attempts": attempts, "original_signature": signature,
            "final_signature": replay.failure.as_ref().map(|failure| minimal.failure_signature(failure)),
            "reproduced": signature.reproduced(&minimal, &replay),
        }),
    );
    path
}

#[test]
fn managed_session_programs() {
    let metadata = revisions();
    let corpus_directory = std::env::var_os("PROCESS_FUZZ_CORPUS_DIR").map(PathBuf::from);
    if let Some(directory) = &corpus_directory {
        std::fs::create_dir_all(directory).unwrap();
        json(&directory.join("revisions.json"), &metadata);
    }
    let cases = if let Some(path) = std::env::var_os("PROCESS_FUZZ_REPLAY") {
        vec![
            read_case(Path::new(&path))
                .unwrap_or_else(|error| panic!("invalid PROCESS_FUZZ_REPLAY: {error}")),
        ]
    } else {
        let seed = std::env::var("PROCESS_FUZZ_SEED")
            .map(|value| value.parse::<u64>().expect("decimal PROCESS_FUZZ_SEED"))
            .unwrap_or(0x0070_726f_6365_7373);
        let count = std::env::var("PROCESS_FUZZ_CASES")
            .map(|value| value.parse::<usize>().expect("PROCESS_FUZZ_CASES"))
            .unwrap_or(4);
        assert!(count <= 64, "at most 64 additional generated cases per run");
        let mut random = corpus::Random(seed | 1);
        let mut cases = corpus::seeds();
        for _ in 0..count {
            cases.push(corpus::generated(random.next()));
        }
        cases
    };
    for (index, case) in cases.iter().enumerate() {
        case.validate().unwrap();
        let result = isolated(case);
        if let Some(failure) = &result.failure {
            let path = persist_failure(case, &result, &metadata);
            panic!(
                "process IR {:?} at step {}: {}; replay PROCESS_FUZZ_REPLAY={}",
                failure.invariant,
                failure.step,
                failure.detail,
                path.join("original.json").display()
            );
        }
        if let Some(directory) = &corpus_directory {
            json(
                &directory.join(format!("case-{index}-{}.json", case.seed)),
                case,
            );
        }
    }
}

fn duplicate_observed_terminal(case: &Case) -> Option<Failure> {
    let result = isolated(case);
    if result.failure.is_some() {
        return None;
    }
    let mode = case.steps.iter().find_map(|step| match step {
        Step::Spawn {
            session: SessionId(0),
            mode,
            ..
        } => Some(mode),
        _ => None,
    })?;
    let mut history: Vec<_> = result
        .observations
        .into_iter()
        .filter_map(|observation| match observation {
            Observation::Output {
                session: SessionId(0),
                event,
                ..
            } => Some(event),
            _ => None,
        })
        .collect();
    let index = history
        .iter()
        .position(|event| matches!(event, Event::Exited { .. }))?;
    history.insert(index + 1, history[index].clone());
    runner::check_history(mode, false, &history)
        .err()
        .map(|(invariant, detail)| Failure::new(invariant, index, detail))
}

#[test]
fn oracle_negative_and_same_invariant_shrink() {
    // The SUT is always real. Only after execution, duplicate an actually observed
    // terminal fact to prove the oracle and dependency-preserving shrink driver.
    // This is intentionally not a product defect injection or a fake process.
    let case = corpus::generate(0x7368_7269_6e6b, 17);
    case.validate().unwrap();
    let failure = duplicate_observed_terminal(&case).expect("known-bad observed history must fail");
    assert_eq!(failure.invariant, Invariant::Lifecycle);
    let signature = case.failure_signature(&failure);
    let (minimal, attempts) = corpus::shrink(&case, &signature, duplicate_observed_terminal);
    minimal.validate().unwrap();
    assert!(
        attempts > 0 && minimal.steps.len() < case.steps.len(),
        "structural shrink must remove irrelevant instructions"
    );
    assert_eq!(
        duplicate_observed_terminal(&minimal).unwrap().invariant,
        failure.invariant
    );
    // Different violations must never satisfy the shrink predicate.
    let different = minimal.failure_signature(&Failure::new(
        Invariant::OutputBytes,
        failure.step,
        "different oracle",
    ));
    let (unchanged, _) = corpus::shrink(&minimal, &different, duplicate_observed_terminal);
    assert_eq!(
        serde_json::to_value(unchanged).unwrap(),
        serde_json::to_value(&minimal).unwrap()
    );
    // Keep both input operations in the predicate so payload reduction, rather
    // than deleting their producer, has to make progress on an actual history.
    let payload_case = Case {
        version: VERSION,
        seed: 71,
        limits: Limits::default(),
        steps: vec![
            Step::Spawn {
                session: SessionId(0),
                mode: Mode::StreamPipe,
                spec: Spec {
                    fixture: Fixture::Echo,
                    environment: "payload proof".into(),
                    cwd: true,
                    missing_executable: false,
                },
            },
            Step::Observe {
                session: SessionId(0),
                check: Check::Ready,
            },
            Step::BeginWrite {
                session: SessionId(0),
                bytes: Payload::Pattern { seed: 1, len: 128 },
                future: FutureId(0),
            },
            Step::Observe {
                session: SessionId(0),
                check: Check::FutureReady {
                    future: FutureId(0),
                },
            },
            Step::BeginWrite {
                session: SessionId(0),
                bytes: Payload::Pattern { seed: 2, len: 64 },
                future: FutureId(0),
            },
            Step::Observe {
                session: SessionId(0),
                check: Check::FutureReady {
                    future: FutureId(0),
                },
            },
            Step::DropInput {
                session: SessionId(0),
            },
            Step::Observe {
                session: SessionId(0),
                check: Check::Complete,
            },
        ],
    };
    let payload_failure = |candidate: &Case| {
        if candidate
            .steps
            .iter()
            .filter(|step| matches!(step, Step::BeginWrite { .. }))
            .count()
            != 2
        {
            return None;
        }
        duplicate_observed_terminal(candidate)
    };
    let (payload_minimal, payload_attempts) =
        corpus::shrink(&payload_case, &signature, payload_failure);
    let lengths: Vec<_> = payload_minimal
        .steps
        .iter()
        .filter_map(|step| {
            if let Step::BeginWrite { bytes, .. } = step {
                Some(bytes.len())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(lengths.len(), 2);
    assert!(
        lengths[0] < 128 || lengths[1] < 64,
        "payload reducer must be exercised"
    );
    assert_eq!(
        payload_failure(&payload_minimal).unwrap().invariant,
        failure.invariant
    );
    eprintln!(
        "process oracle-negative proof: {} -> {} steps ({attempts} attempts), payload [128, 64] -> {lengths:?} ({payload_attempts} attempts)",
        case.steps.len(),
        minimal.steps.len()
    );
}

#[test]
fn validator_rejects_broken_programs() {
    let mut case = corpus::generate(17, 0);
    case.steps.insert(
        0,
        Step::Cancel {
            session: SessionId(3),
        },
    );
    assert!(case.validate().is_err());
    let mut case = corpus::generate(17, 0);
    case.limits.sessions = 1000;
    assert!(case.validate().is_err());
    let mut case = corpus::generate(17, 0);
    case.steps.insert(
        0,
        Step::Poll {
            future: FutureId(9),
        },
    );
    assert!(case.validate().is_err());
    let mut case = corpus::generate(17, 6);
    case.steps.push(Step::BeginClosePipe {
        session: SessionId(0),
        future: FutureId(8),
    });
    assert!(case.validate().is_err());
}

#[test]
fn stop_makes_gated_input_completion_obligatory() {
    let session = SessionId(0);
    let case = Case {
        version: VERSION,
        seed: 73,
        limits: Limits::default(),
        steps: vec![
            Step::Spawn {
                session,
                mode: Mode::StreamPipe,
                spec: Spec {
                    fixture: Fixture::GatedInput,
                    environment: String::new(),
                    cwd: false,
                    missing_executable: false,
                },
            },
            Step::Observe {
                session,
                check: Check::Ready,
            },
            Step::Stop {
                session,
                grace_ms: None,
            },
            Step::Observe {
                session,
                check: Check::Finished,
            },
            Step::Observe {
                session,
                check: Check::Complete,
            },
            Step::Observe {
                session,
                check: Check::Joined,
            },
        ],
    };
    case.validate().unwrap();
    let result = isolated(&case);
    assert!(result.failure.is_none(), "{:?}", result.failure);
    assert!(result.observations.iter().any(|observation| matches!(
        observation,
        Observation::Output {
            event: Event::Exited {
                status: Status::Signal(libc::SIGTERM)
            },
            ..
        }
    )));
}
