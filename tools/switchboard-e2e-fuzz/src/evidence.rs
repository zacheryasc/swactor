use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::case::{Action, Case, Coverage, Failure, FailureClass, Lane, Plan, Step};

const RECORD_LIMIT: usize = 1024 * 1024;
pub(crate) const PLAN_LIMIT: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlanReference {
    pub file: String,
    pub sha256: String,
    pub bytes: u64,
    pub evidence_bytes: u64,
}

struct PlanDigest {
    hash: Sha256,
    bytes: u64,
}

impl Write for PlanDigest {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.hash.update(bytes);
        self.bytes += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn plan_reference(plan: &Plan) -> Result<PlanReference, Failure> {
    let mut digest = PlanDigest {
        hash: Sha256::new(),
        bytes: 0,
    };
    serde_json::to_writer(&mut digest, plan).map_err(io_failure)?;
    Ok(PlanReference {
        file: "plan.json".into(),
        sha256: format!("{:x}", digest.hash.finalize()),
        bytes: digest.bytes,
        evidence_bytes: plan.limits.evidence_bytes,
    })
}

pub(crate) fn save_plan(root: &Path, plan: &Plan) -> Result<(), Failure> {
    let path = root.join("plan.json");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(io_failure)?;
    let mut output = std::io::BufWriter::new(file);
    serde_json::to_writer(&mut output, plan).map_err(io_failure)?;
    output.flush().map_err(io_failure)?;
    output.get_ref().sync_all().map_err(io_failure)?;
    let mut permissions = output
        .get_ref()
        .metadata()
        .map_err(io_failure)?
        .permissions();
    permissions.set_readonly(true);
    fs::set_permissions(path, permissions).map_err(io_failure)
}

pub(crate) fn io_failure(error: impl std::fmt::Display) -> Failure {
    Failure::new(
        FailureClass::Harness,
        "evidence",
        "journal",
        error.to_string(),
    )
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CoverageState {
    pub planned: bool,
    pub reached: bool,
    pub completed: bool,
    pub failed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CaseLedger {
    pub case: u32,
    pub lane: Lane,
    pub coverage: BTreeMap<Coverage, CoverageState>,
    pub completed_steps: BTreeSet<u32>,
    pub complete: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    sequence: u64,
    elapsed_micros: u128,
    kind: String,
    value: serde_json::Value,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Recovery {
    pub records: u64,
    pub interrupted_tail: bool,
    pub pending: BTreeSet<(u32, u32)>,
    pub plan: Option<PlanReference>,
}

/// One writer owns the journal. The independent supervisor writes separate files.
pub struct Evidence {
    root: PathBuf,
    journal: File,
    started: Instant,
    sequence: u64,
    bytes: u64,
    limit: u64,
    stream_limit: usize,
    streams: BTreeMap<String, usize>,
    ledger: BTreeMap<u32, CaseLedger>,
    secondary_errors: Vec<Failure>,
}

impl Evidence {
    pub fn new(root: &Path, plan: &Plan) -> Result<Self, Failure> {
        fs::create_dir_all(root).map_err(io_failure)?;
        let reference = plan_reference(plan)?;
        let saved = root.join(&reference.file);
        if reference.bytes > PLAN_LIMIT
            || fs::metadata(&saved).map_err(io_failure)?.len() != reference.bytes
            || sha256(&saved)? != reference.sha256
        {
            return Err(io_failure(
                "saved plan does not match admitted immutable plan",
            ));
        }
        let journal = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(root.join("journal.jsonl"))
            .map_err(io_failure)?;
        let ledger = plan
            .cases
            .iter()
            .map(|case| {
                (
                    case.id,
                    CaseLedger {
                        case: case.id,
                        lane: plan.lane,
                        coverage: case
                            .required
                            .iter()
                            .map(|coverage| {
                                (
                                    *coverage,
                                    CoverageState {
                                        planned: true,
                                        ..Default::default()
                                    },
                                )
                            })
                            .collect(),
                        completed_steps: BTreeSet::new(),
                        complete: false,
                    },
                )
            })
            .collect();
        let mut evidence = Self {
            root: root.to_owned(),
            journal,
            started: Instant::now(),
            sequence: 0,
            bytes: reference.bytes,
            limit: plan.limits.evidence_bytes,
            stream_limit: plan.limits.stream_bytes,
            streams: BTreeMap::new(),
            secondary_errors: Vec::new(),
            ledger,
        };
        evidence.record("plan-reference", reference)?;
        evidence.snapshot()?;
        Ok(evidence)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn admit(&self, bytes: usize) -> Result<(), Failure> {
        if self.bytes.saturating_add(bytes as u64) > self.limit {
            return Err(Failure::new(
                FailureClass::Harness,
                "evidence-budget",
                "journal",
                format!(
                    "{} bytes retained; next {bytes} exceeds {} byte budget",
                    self.bytes, self.limit
                ),
            ));
        }
        Ok(())
    }

    pub fn record(&mut self, kind: &str, value: impl Serialize) -> Result<(), Failure> {
        let record = Record {
            sequence: self.sequence,
            elapsed_micros: self.started.elapsed().as_micros(),
            kind: kind.to_owned(),
            value: serde_json::to_value(value).map_err(io_failure)?,
        };
        let mut encoded = serde_json::to_vec(&record).map_err(io_failure)?;
        if encoded.len() >= RECORD_LIMIT {
            return Err(io_failure("journal record exceeds 1 MiB"));
        }
        encoded.push(b'\n');
        self.admit(encoded.len())?;
        self.journal.write_all(&encoded).map_err(io_failure)?;
        self.journal.sync_data().map_err(io_failure)?;
        self.bytes += encoded.len() as u64;
        self.sequence += 1;
        Ok(())
    }

    pub fn bytes(&mut self, name: &str, bytes: &[u8]) -> Result<(), Failure> {
        if name.is_empty()
            || name.len() > 160
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            || name == "."
            || name == ".."
        {
            return Err(io_failure("raw evidence requires a safe leaf filename"));
        }
        let previous = self.streams.get(name).copied().unwrap_or(0);
        if previous.saturating_add(bytes.len()) > self.stream_limit {
            return Err(Failure::new(
                FailureClass::Harness,
                "evidence-budget",
                name,
                "raw stream byte limit exhausted",
            ));
        }
        if self.streams.len() >= 16384 && !self.streams.contains_key(name) {
            return Err(io_failure("raw evidence file-count bound exhausted"));
        }
        self.admit(bytes.len())?;
        let path = self.root.join(format!("raw-{name}"));
        let mut options = OpenOptions::new();
        options.append(true);
        if self.streams.contains_key(name) {
            options.create(false);
        } else {
            options.create_new(true);
        }
        let mut output = options.open(path).map_err(io_failure)?;
        output.write_all(bytes).map_err(io_failure)?;
        output.sync_data().map_err(io_failure)?;
        self.streams.insert(name.to_owned(), previous + bytes.len());
        self.bytes += bytes.len() as u64;
        Ok(())
    }

    pub fn intent(&mut self, case: &Case, step: &Step) -> Result<(), Failure> {
        // Action bytes and prerequisites live in the hash-bound immutable plan.
        self.record(
            "intent",
            serde_json::json!({"case":case.id,"step":step.id,"role":action_role(&step.action)}),
        )
    }

    pub fn reached(&mut self, case: &Case, step: &Step) -> Result<(), Failure> {
        self.record(
            "reached",
            serde_json::json!({"case":case.id,"step":step.id}),
        )?;
        Ok(())
    }

    pub fn complete(
        &mut self,
        case: &Case,
        step: &Step,
        coverage: &[Coverage],
    ) -> Result<(), Failure> {
        let membership = matches!(step.action, Action::Membership { alive: true, .. });
        self.record(
            "complete",
            serde_json::json!({"case":case.id,"step":step.id,"coverage":coverage,"membership_startup":membership}),
        )?;
        let ledger = self
            .ledger
            .get_mut(&case.id)
            .ok_or_else(|| io_failure("unknown case ledger"))?;
        ledger.completed_steps.insert(step.id);
        for key in coverage
            .iter()
            .copied()
            .chain(membership.then_some(Coverage::Startup))
        {
            let state = ledger.coverage.entry(key).or_default();
            state.reached = true;
            state.completed = true;
        }
        self.snapshot()
    }

    /// Terminal evidence errors have a reserved, bounded metadata report. They
    /// must never replace the product finding whose bytes we were retaining.
    pub(crate) fn preserve_secondary(
        &mut self,
        workload: Result<(), Failure>,
        secondary: Result<(), Failure>,
    ) -> Result<(), Failure> {
        if let Err(error) = &secondary {
            if self.secondary_errors.len() < 16 {
                self.secondary_errors.push(error.clone());
            }
            if let Err(report) = atomic_json(
                &self.root.join("evidence-errors.json"),
                &serde_json::json!({
                    "workload_failure":workload.as_ref().err(),
                    "evidence_failures":self.secondary_errors,
                }),
            ) {
                let mut original = workload.err().unwrap_or_else(|| error.clone());
                original.detail.push_str(&format!(
                    "; secondary evidence failure: {error}; report failure: {report}"
                ));
                return Err(original);
            }
        }
        workload.and(secondary)
    }

    pub fn case_complete(&mut self, case: &Case) -> Result<(), Failure> {
        let ledger = self
            .ledger
            .get_mut(&case.id)
            .ok_or_else(|| io_failure("unknown case ledger"))?;
        let missing: Vec<_> = ledger
            .coverage
            .iter()
            .filter(|(_, state)| state.planned && !state.completed)
            .map(|(key, _)| key)
            .collect();
        if !missing.is_empty() {
            return Err(Failure::new(
                FailureClass::Harness,
                "coverage",
                "case",
                format!("missing completed coverage: {missing:?}"),
            )
            .at(case.id, 0));
        }
        if case
            .steps
            .iter()
            .any(|step| !ledger.completed_steps.contains(&step.id))
        {
            return Err(Failure::new(
                FailureClass::Harness,
                "coverage",
                "case",
                "case has incomplete actions",
            )
            .at(case.id, 0));
        }
        ledger.complete = true;
        self.record("case-complete", serde_json::json!({"case":case.id}))?;
        self.snapshot()
    }

    pub fn failure(&mut self, failure: &Failure) -> Result<(), Failure> {
        self.record("failure", failure)?;
        if let Some(ledger) = failure.case.and_then(|case| self.ledger.get_mut(&case)) {
            for state in ledger
                .coverage
                .values_mut()
                .filter(|state| !state.completed)
            {
                state.failed = true;
            }
        }
        self.snapshot()
    }

    pub fn ledger(&self) -> &BTreeMap<u32, CaseLedger> {
        &self.ledger
    }

    fn snapshot(&mut self) -> Result<(), Failure> {
        let bytes = serde_json::to_vec_pretty(&self.ledger).map_err(io_failure)?;
        let path = self.root.join("coverage.json");
        let old = fs::metadata(&path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        self.admit(bytes.len().saturating_sub(old as usize))?;
        atomic_bytes(&path, &bytes)?;
        self.bytes = self.bytes.saturating_sub(old) + bytes.len() as u64;
        Ok(())
    }
}

pub fn atomic_json(path: &Path, value: &impl Serialize) -> Result<(), Failure> {
    atomic_bytes(path, &serde_json::to_vec_pretty(value).map_err(io_failure)?)
}

pub fn atomic_bytes(path: &Path, bytes: &[u8]) -> Result<(), Failure> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| io_failure("missing artifact filename"))?;
    let temporary = path.with_file_name(format!(".{name}.pending"));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(io_failure)?;
    file.write_all(bytes).map_err(io_failure)?;
    file.sync_all().map_err(io_failure)?;
    drop(file);
    #[cfg(windows)]
    if path.exists() {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
        };
        let source: Vec<_> = temporary.as_os_str().encode_wide().chain(Some(0)).collect();
        let target: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        if unsafe {
            MoveFileExW(
                source.as_ptr(),
                target.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        } == 0
        {
            return Err(io_failure(std::io::Error::last_os_error()));
        }
    } else {
        fs::rename(&temporary, path).map_err(io_failure)?;
    }
    #[cfg(not(windows))]
    fs::rename(&temporary, path).map_err(io_failure)?;
    #[cfg(unix)]
    File::open(path.parent().unwrap_or_else(|| Path::new(".")))
        .and_then(|directory| directory.sync_all())
        .map_err(io_failure)?;
    Ok(())
}

pub fn sha256(path: &Path) -> Result<String, Failure> {
    let mut input = File::open(path).map_err(io_failure)?;
    let mut hash = Sha256::new();
    let mut bytes = [0; 65536];
    loop {
        let count = input.read(&mut bytes).map_err(io_failure)?;
        if count == 0 {
            break;
        }
        hash.update(&bytes[..count]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// An incomplete final line is retained as interrupted, never replayed in place.
pub fn recover(path: &Path) -> Result<Recovery, Failure> {
    let mut reader = BufReader::new(File::open(path).map_err(io_failure)?);
    let mut result = Recovery::default();
    let mut line = Vec::new();
    loop {
        line.clear();
        let count = reader
            .by_ref()
            .take((RECORD_LIMIT + 1) as u64)
            .read_until(b'\n', &mut line)
            .map_err(io_failure)?;
        if count == 0 {
            break;
        }
        if count > RECORD_LIMIT {
            return Err(io_failure("journal record bound exceeded during recovery"));
        }
        if line.last() != Some(&b'\n') {
            result.interrupted_tail = true;
            break;
        }
        let record: Record = serde_json::from_slice(&line).map_err(io_failure)?;
        if record.sequence != result.records {
            return Err(io_failure("journal sequence gap or duplicate"));
        }
        if record.kind == "plan-reference" {
            if result.records != 0 || result.plan.is_some() {
                return Err(io_failure(
                    "plan reference must be the initial journal record",
                ));
            }
            let reference: PlanReference =
                serde_json::from_value(record.value.clone()).map_err(io_failure)?;
            let root = path
                .parent()
                .ok_or_else(|| io_failure("journal has no parent"))?;
            let saved = root.join("plan.json");
            if reference.file != "plan.json"
                || reference.bytes > PLAN_LIMIT
                || fs::metadata(&saved).map_err(io_failure)?.len() != reference.bytes
                || sha256(&saved)? != reference.sha256
            {
                return Err(io_failure("journal plan identity mismatch"));
            }
            if crate::read_plan(&saved)?.limits.evidence_bytes != reference.evidence_bytes {
                return Err(io_failure("journal budget differs from saved plan"));
            }
            let mut retained = fs::metadata(path).map_err(io_failure)?.len() + reference.bytes;
            for entry in fs::read_dir(root).map_err(io_failure)? {
                let entry = entry.map_err(io_failure)?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name == "coverage.json" || name.starts_with("raw-") {
                    retained = retained.saturating_add(entry.metadata().map_err(io_failure)?.len());
                }
            }
            if retained > reference.evidence_bytes {
                return Err(io_failure("recovered evidence exceeds total budget"));
            }
            result.plan = Some(reference);
        }
        result.records += 1;
        if matches!(record.kind.as_str(), "intent" | "complete") {
            let case = record.value["case"]
                .as_u64()
                .and_then(|id| u32::try_from(id).ok())
                .ok_or_else(|| io_failure("invalid case ID"))?;
            let step = record.value["step"]
                .as_u64()
                .and_then(|id| u32::try_from(id).ok())
                .ok_or_else(|| io_failure("invalid step ID"))?;
            if record.kind == "intent" {
                if !result.pending.insert((case, step)) {
                    return Err(io_failure("duplicate pending action"));
                }
            } else if !result.pending.remove(&(case, step)) {
                return Err(io_failure("completion without durable intent"));
            }
        }
    }
    Ok(result)
}

pub fn action_role(action: &Action) -> String {
    match action {
        Action::Start { node }
        | Action::Stop { node, .. }
        | Action::Pause { node }
        | Action::Resume { node }
        | Action::Membership { node, .. }
        | Action::Rename { node, .. }
        | Action::ReplaceIdentity { node } => format!("node-{node}"),
        Action::Open { session, .. }
        | Action::Send { session, .. }
        | Action::Observe { session, .. }
        | Action::Eof { session }
        | Action::Expect { session, .. }
        | Action::Cancel { session, .. }
        | Action::RemoteGone { session }
        | Action::Backpressure { session, .. } => format!("session-{session}"),
        Action::Forget { name } => format!("name-{name}"),
        Action::Fixed { scenario } => format!("{scenario:?}"),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    pub(crate) fn temporary() -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "sbe-evidence-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&path).unwrap();
        path
    }

    fn remove_plan(root: &Path) {
        let path = root.join("plan.json");
        #[cfg(windows)]
        {
            let mut permissions = fs::metadata(&path).unwrap().permissions();
            permissions.set_readonly(false);
            fs::set_permissions(&path, permissions).unwrap();
        }
        fs::remove_file(path).unwrap();
    }

    fn cleanup(root: PathBuf) {
        remove_plan(&root);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn large_oracle_plan_has_bounded_hash_bound_journal_and_budgeted_recovery() {
        use crate::case::{Expected, Lane, Profile, Recipe};
        let mut plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        let length = 300_001;
        let mut binary_session = None;
        for step in &mut plan.cases[0].steps {
            if let Action::Send {
                session,
                recipe:
                    Recipe::Binary {
                        length: size,
                        offset,
                        ..
                    },
                ..
            } = &mut step.action
            {
                *size = length;
                binary_session = Some((*session, *offset));
            }
            if let Action::Expect {
                session,
                stdout,
                stderr,
                ..
            } = &mut step.action
                && binary_session.is_some_and(|(id, _)| *session == id)
            {
                let offset = binary_session.unwrap().1;
                *stdout = Expected::Bytes(
                    (0..length)
                        .map(|index| (index as u8).wrapping_add(offset))
                        .collect(),
                );
                *stderr = Expected::Bytes(
                    (0..length)
                        .rev()
                        .map(|index| (index as u8).wrapping_add(offset))
                        .collect(),
                );
            }
        }
        crate::generate::validate(&plan).unwrap();
        assert!(serde_json::to_vec(&plan).unwrap().len() > RECORD_LIMIT);
        let mut too_small = plan.clone();
        too_small.limits.evidence_bytes = 1024 * 1024;
        assert_eq!(
            crate::generate::validate(&too_small).unwrap_err().invariant,
            "plan-admission"
        );
        let root = temporary();
        let rejected_artifact = root.join("inadmissible");
        let inputs = crate::case::Inputs {
            binary: root.join("absent-binary"),
            windows_binary: None,
            image: None,
            shell: None,
        };
        assert_eq!(
            crate::supervisor::run(&too_small, &inputs, &rejected_artifact, &[], None)
                .unwrap_err()
                .invariant,
            "plan-admission",
        );
        assert!(!rejected_artifact.exists());
        save_plan(&root, &plan).unwrap();
        let mut evidence = Evidence::new(&root, &plan).unwrap();
        for step in &plan.cases[0].steps {
            evidence.intent(&plan.cases[0], step).unwrap();
            evidence.complete(&plan.cases[0], step, &[]).unwrap();
        }
        assert!(
            evidence
                .record("oversized", "x".repeat(RECORD_LIMIT))
                .is_err()
        );
        drop(evidence);
        let journal = root.join("journal.jsonl");
        assert!(
            fs::read(&journal)
                .unwrap()
                .split(|byte| *byte == b'\n')
                .all(|line| line.len() < RECORD_LIMIT)
        );
        let recovered = recover(&journal).unwrap();
        assert!(recovered.pending.is_empty());
        assert_eq!(
            recovered.plan.unwrap().sha256,
            sha256(&root.join("plan.json")).unwrap()
        );
        OpenOptions::new()
            .append(true)
            .open(&journal)
            .unwrap()
            .write_all(b"{\"sequence\":")
            .unwrap();
        let interrupted = recover(&journal).unwrap();
        assert!(interrupted.interrupted_tail);
        assert!(interrupted.plan.is_some());
        let oversized = File::create(root.join("raw-budget")).unwrap();
        oversized.set_len(plan.limits.evidence_bytes).unwrap();
        assert!(recover(&journal).is_err());
        drop(oversized);
        fs::remove_file(root.join("raw-budget")).unwrap();
        // Replace our owned immutable fixture, not a user input.
        remove_plan(&root);
        plan.seed += 1;
        save_plan(&root, &plan).unwrap();
        assert!(recover(&journal).is_err());
        cleanup(root);
    }

    #[test]
    fn raw_and_record_writes_enforce_the_combined_total_budget() {
        use crate::case::{Lane, Profile};
        let mut plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        plan.limits.evidence_bytes = 1024 * 1024;
        crate::generate::validate(&plan).unwrap();
        let root = temporary();
        save_plan(&root, &plan).unwrap();
        let mut evidence = Evidence::new(&root, &plan).unwrap();
        let remaining = evidence.limit - evidence.bytes;
        evidence
            .bytes("stdout", &vec![0; remaining as usize])
            .unwrap();
        assert_eq!(
            evidence.bytes("stdout", &[1]).unwrap_err().invariant,
            "evidence-budget"
        );
        assert_eq!(
            evidence.record("next", ()).unwrap_err().invariant,
            "evidence-budget"
        );
        drop(evidence);
        recover(&root.join("journal.jsonl")).unwrap();
        cleanup(root);
    }

    #[test]
    fn membership_startup_is_credited_only_after_successful_completion() {
        use crate::case::{Lane, Profile};
        for lane in [Lane::Wine, Lane::Windows] {
            for succeeded in [false, true] {
                let mut plan = crate::generate::plan(1, 1, Profile::Generated, lane).unwrap();
                let case = &mut plan.cases[0];
                case.nodes.truncate(2);
                case.steps = vec![
                    Step {
                        id: 1,
                        requires: vec![],
                        action: Action::Start { node: 0 },
                    },
                    Step {
                        id: 2,
                        requires: vec![1],
                        action: Action::Start { node: 1 },
                    },
                    Step {
                        id: 3,
                        requires: vec![2],
                        action: Action::Membership {
                            node: 1,
                            alive: true,
                        },
                    },
                ];
                case.required = BTreeSet::from([Coverage::Startup]);
                case.baseline_nodes = BTreeSet::from([0, 1]);
                crate::generate::validate(&plan).unwrap();
                let root = temporary();
                save_plan(&root, &plan).unwrap();
                let mut evidence = Evidence::new(&root, &plan).unwrap();
                let case = &plan.cases[0];
                for step in &case.steps {
                    evidence.intent(case, step).unwrap();
                    evidence.reached(case, step).unwrap();
                    if step.id != 3 || succeeded {
                        evidence.complete(case, step, &[]).unwrap();
                    } else {
                        evidence
                            .failure(
                                &Failure::new(
                                    FailureClass::Product,
                                    "membership-freshness",
                                    "member",
                                    "stale observation",
                                )
                                .at(case.id, step.id),
                            )
                            .unwrap();
                    }
                }
                assert_eq!(
                    evidence.ledger()[&case.id].coverage[&Coverage::Startup].completed,
                    succeeded
                );
                assert_eq!(evidence.case_complete(case).is_ok(), succeeded);
                drop(evidence);
                cleanup(root);
            }
        }
    }
    #[test]
    fn interrupted_intent_remains_unknown_and_sequence_corruption_fails() {
        let directory = temporary();
        let path = directory.join("journal");
        let mut file = File::create(&path).unwrap();
        writeln!(
            file,
            "{}",
            serde_json::to_string(&Record {
                sequence: 0,
                elapsed_micros: 0,
                kind: "intent".into(),
                value: serde_json::json!({"case":3,"step":7})
            })
            .unwrap()
        )
        .unwrap();
        file.write_all(b"{\"sequence\":1").unwrap();
        let recovered = recover(&path).unwrap();
        assert!(recovered.interrupted_tail);
        assert_eq!(recovered.pending, BTreeSet::from([(3, 7)]));
        fs::write(
            &path,
            serde_json::to_string(&Record {
                sequence: 9,
                elapsed_micros: 0,
                kind: "complete".into(),
                value: serde_json::json!({"case":3,"step":7}),
            })
            .unwrap()
                + "\n",
        )
        .unwrap();
        assert!(recover(&path).is_err());
        fs::remove_dir_all(directory).unwrap();
    }
}
