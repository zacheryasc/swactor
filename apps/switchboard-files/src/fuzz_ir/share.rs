//! `share`: real share directories, visible-file filtering, bounded listings,
//! no-clobber publishing, and interrupted-upload cleanup.

use std::{collections::BTreeMap, fs, io::Read, os::unix::fs::symlink, path::Path};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use swactor_engine::EngineHandle;

use super::{Failure, support::Random};
use crate::{MAX_FILES, file_engine, host::share::Share, run_file_task, send_body, validate_name};

const MAX_OPS: usize = 48;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Write {
        name: String,
        bytes: Vec<u8>,
        location: Location,
    },
    Dir {
        name: String,
    },
    Symlink {
        name: String,
        target: Vec<u8>,
    },
    Fifo {
        name: String,
    },
    Fill {
        count: u16,
    },
    Delete {
        name: String,
    },
    List,
    Download {
        name: String,
    },
    Upload {
        name: String,
        bytes: Vec<u8>,
        mode: UploadMode,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Location {
    ToPhone,
    FromPhone,
    Outside,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadMode {
    Complete,
    Short,
    NoMarker,
    Trailing,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Debug, Serialize)]
pub struct StepObs {
    pub outcome: Outcome,
    pub to_phone: Vec<String>,
    pub from_phone: Vec<String>,
    pub temps: usize,
}

#[derive(Debug, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    Mutation {
        ok: bool,
    },
    List {
        names: Vec<String>,
        more: bool,
    },
    Download {
        bytes: Option<Vec<u8>>,
        failed: bool,
    },
    Upload {
        published: bool,
        failed: bool,
    },
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("share ops must be 1..={MAX_OPS}"));
        }
        for op in &self.ops {
            let (name, bytes) = match op {
                Op::Write { name, bytes, .. } => (Some(name), bytes.len()),
                Op::Dir { name }
                | Op::Symlink { name, .. }
                | Op::Fifo { name }
                | Op::Delete { name }
                | Op::Download { name } => (Some(name), 0),
                Op::Upload { name, bytes, .. } => (Some(name), bytes.len()),
                Op::Fill { count } => {
                    if *count > 160 {
                        return Err("share fill exceeds 160 files".to_owned());
                    }
                    (None, 0)
                }
                Op::List => (None, 0),
            };
            if let Some(name) = name
                && (name.len() > 300 || name.contains('\0'))
            {
                return Err("share name is too long or contains NUL".to_owned());
            }
            if bytes > 512 {
                return Err("share payload exceeds 512 bytes".to_owned());
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        let engine = file_engine().map_err(|error| {
            Failure::fixture("share.fixture", format!("create engine: {error:#}"))
        })?;
        let clock = engine.handle();
        let tasks = super::support::tasks(&engine);
        let ops = self.ops.clone();
        run_file_task(&tasks, async move { Self::execute_ops(&ops, &clock).await })
            .map_err(|error| Failure::fixture("share.fixture", format!("run share: {error:#}")))
    }

    async fn execute_ops(ops: &[Op], clock: &EngineHandle) -> anyhow::Result<Observation> {
        let temp = super::support::tempdir("switchboard-files-share-");
        let root = temp.path().join("share");
        let outside = temp.path().join("outside");
        fs::create_dir(&outside).context("create outside directory")?;
        let share = Share::open(&root).context("open share")?;
        let mut steps = Vec::with_capacity(ops.len());
        for op in ops {
            let outcome = match op {
                Op::Write {
                    name,
                    bytes,
                    location,
                } => {
                    let path = match location {
                        Location::ToPhone => root.join("To phone").join(name),
                        Location::FromPhone => root.join("From phone").join(name),
                        Location::Outside => outside.join(name),
                    };
                    match fs::write(path, bytes) {
                        Ok(()) => Outcome::Mutation { ok: true },
                        Err(_) => Outcome::Mutation { ok: false },
                    }
                }
                Op::Dir { name } => {
                    let path = root.join("To phone").join(name);
                    match fs::create_dir(&path) {
                        Ok(()) => Outcome::Mutation { ok: true },
                        Err(_) => Outcome::Mutation { ok: false },
                    }
                }
                Op::Symlink { name, target } => {
                    let target = outside.join(String::from_utf8_lossy(target).as_ref());
                    let _ = fs::write(&target, b"outside");
                    let path = root.join("To phone").join(name);
                    match symlink(&target, &path) {
                        Ok(()) => Outcome::Mutation { ok: true },
                        Err(_) => Outcome::Mutation { ok: false },
                    }
                }
                Op::Fifo { name } => {
                    let path = root.join("To phone").join(name);
                    let path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())
                        .expect("fifo name has no NUL");
                    // SAFETY: path is a valid NUL-terminated pathname.
                    let result = unsafe { libc::mkfifo(path.as_ptr(), 0o600) };
                    Outcome::Mutation { ok: result == 0 }
                }
                Op::Fill { count } => {
                    let mut ok = true;
                    for index in 0..*count {
                        let name = format!("fill-{index:03}.dat");
                        let path = root.join("To phone").join(name);
                        if fs::write(path, [index as u8]).is_err() {
                            ok = false;
                        }
                    }
                    Outcome::Mutation { ok }
                }
                Op::Delete { name } => {
                    let mut ok = true;
                    for directory in ["To phone", "From phone"] {
                        match fs::remove_file(root.join(directory).join(name)) {
                            Ok(()) => {}
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                            Err(_) => ok = false,
                        }
                    }
                    Outcome::Mutation { ok }
                }
                Op::List => match share.list() {
                    Ok(listing) => Outcome::List {
                        names: listing.files.into_iter().map(|file| file.name).collect(),
                        more: listing.more,
                    },
                    Err(_) => Outcome::List {
                        names: Vec::new(),
                        more: false,
                    },
                },
                Op::Download { name } => match share.download(name) {
                    Ok((mut file, _)) => {
                        let mut bytes = Vec::new();
                        match file.read_to_end(&mut bytes) {
                            Ok(_) => Outcome::Download {
                                bytes: Some(bytes),
                                failed: false,
                            },
                            Err(_) => Outcome::Download {
                                bytes: None,
                                failed: true,
                            },
                        }
                    }
                    Err(_) => Outcome::Download {
                        bytes: None,
                        failed: true,
                    },
                },
                Op::Upload { name, bytes, mode } => {
                    let published = upload(&share, clock, name, bytes, *mode).await;
                    Outcome::Upload {
                        published,
                        failed: !published,
                    }
                }
            };
            steps.push(StepObs {
                outcome,
                to_phone: visible(&root.join("To phone")),
                from_phone: published_names(&root.join("From phone")),
                temps: temporary_names(&root.join("From phone")),
            });
        }
        Ok(Observation { steps })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::model(
                "share.steps",
                format!(
                    "observed {} steps for {} operations",
                    observation.steps.len(),
                    self.ops.len()
                ),
            ));
        }
        let mut model = Model::default();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            let expected = model.step(op);
            if !same_outcome(&expected, &step.outcome) {
                return Err(Failure::model(
                    "share.transition",
                    format!(
                        "step {index} {op:?}: expected {expected:?}, observed {:?}",
                        step.outcome
                    ),
                ));
            }
            if step.to_phone != model.to_phone_names() {
                return Err(Failure::model(
                    "share.to_phone",
                    format!(
                        "step {index}: expected To phone {:?}, observed {:?}",
                        model.to_phone_names(),
                        step.to_phone
                    ),
                ));
            }
            if step.from_phone != model.incoming_names() {
                return Err(Failure::model(
                    "share.from_phone",
                    format!(
                        "step {index}: expected From phone {:?}, observed {:?}",
                        model.incoming_names(),
                        step.from_phone
                    ),
                ));
            }
            if step.temps != 0 {
                return Err(Failure::model(
                    "share.temporary_leak",
                    format!("step {index}: {} temporary files remain", step.temps),
                ));
            }
        }
        Ok(())
    }

    pub fn shrink(&self) -> Vec<Self> {
        let mut variants = Vec::new();
        for index in 0..self.ops.len() {
            let mut ops = self.ops.clone();
            ops.remove(index);
            if !ops.is_empty() {
                variants.push(Self { ops });
            }
        }
        variants
    }
}

async fn upload(
    share: &Share,
    clock: &EngineHandle,
    name: &str,
    bytes: &[u8],
    mode: UploadMode,
) -> bool {
    let Ok(pending) = share.begin_upload(name) else {
        return false;
    };
    let size = bytes.len() as u64;
    let mut wire = Vec::new();
    match mode {
        UploadMode::Complete => {
            if send_body(clock, &mut &bytes[..], &mut wire, size, |_, _| {})
                .await
                .is_err()
            {
                return false;
            }
        }
        UploadMode::Short | UploadMode::NoMarker => {
            if bytes.is_empty() {
                wire.push(1);
            } else {
                wire.extend_from_slice(&bytes[..bytes.len() - 1]);
            }
        }
        UploadMode::Trailing => {
            if send_body(clock, &mut &bytes[..], &mut wire, size, |_, _| {})
                .await
                .is_err()
            {
                return false;
            }
            wire.push(0);
        }
    }
    let actual_size = bytes.len() as u64;
    pending
        .receive(clock, &mut wire.as_slice(), actual_size)
        .await
        .is_ok()
}

fn same_outcome(expected: &Outcome, observed: &Outcome) -> bool {
    match (expected, observed) {
        (Outcome::Mutation { ok: a }, Outcome::Mutation { ok: b }) => a == b,
        (Outcome::List { names: a, more: am }, Outcome::List { names: b, more: bm }) => {
            a == b && am == bm
        }
        (
            Outcome::Download {
                bytes: a,
                failed: af,
            },
            Outcome::Download {
                bytes: b,
                failed: bf,
            },
        ) => a == b && af == bf,
        (
            Outcome::Upload {
                published: ap,
                failed: af,
            },
            Outcome::Upload {
                published: bp,
                failed: bf,
            },
        ) => ap == bp && af == bf,
        _ => false,
    }
}

fn visible(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            if validate_name(&name).is_err() {
                return None;
            }
            let metadata = entry.metadata().ok()?;
            metadata.is_file().then_some(name)
        })
        .collect();
    names.sort_unstable();
    names
}

fn published_names(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            (!name.starts_with(".tmp")).then_some(name)
        })
        .collect();
    names.sort_unstable();
    names
}

fn temporary_names(directory: &Path) -> usize {
    fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(".tmp"))
        })
        .count()
}

#[derive(Default)]
struct Model {
    to_phone: BTreeMap<String, Vec<u8>>,
    from_phone: BTreeMap<String, Vec<u8>>,
    occupied: std::collections::BTreeSet<String>,
    non_files: std::collections::BTreeSet<String>,
}

impl Model {
    fn step(&mut self, op: &Op) -> Outcome {
        match op {
            Op::Write {
                name,
                bytes,
                location,
            } => {
                let ok = !(name.contains('\0')
                    || matches!(location, Location::ToPhone) && self.non_files.contains(name));
                if ok {
                    match location {
                        Location::ToPhone => {
                            self.occupied.insert(name.clone());
                            if validate_name(name).is_ok() {
                                self.to_phone.insert(name.clone(), bytes.clone());
                            }
                        }
                        Location::FromPhone => {
                            self.from_phone.insert(name.clone(), bytes.clone());
                        }
                        Location::Outside => {}
                    }
                }
                Outcome::Mutation { ok }
            }
            Op::Dir { name } | Op::Symlink { name, .. } | Op::Fifo { name } => {
                let ok = !self.occupied.contains(name);
                if ok {
                    self.occupied.insert(name.clone());
                    self.non_files.insert(name.clone());
                }
                Outcome::Mutation { ok }
            }
            Op::Fill { count } => {
                let mut ok = true;
                for index in 0..*count {
                    let name = format!("fill-{index:03}.dat");
                    if self.non_files.contains(&name) {
                        ok = false;
                    } else {
                        self.occupied.insert(name.clone());
                        self.to_phone.insert(name, vec![index as u8]);
                    }
                }
                Outcome::Mutation { ok }
            }
            Op::Delete { name } => {
                self.to_phone.remove(name);
                self.from_phone.remove(name);
                self.occupied.remove(name);
                self.non_files.remove(name);
                Outcome::Mutation { ok: true }
            }
            Op::List => {
                let mut names: Vec<_> = self.to_phone.keys().cloned().collect();
                names.sort_unstable();
                let more = names.len() > MAX_FILES;
                names.truncate(MAX_FILES);
                Outcome::List { names, more }
            }
            Op::Download { name } => match self.to_phone.get(name) {
                Some(bytes) => Outcome::Download {
                    bytes: Some(bytes.clone()),
                    failed: false,
                },
                None => Outcome::Download {
                    bytes: None,
                    failed: true,
                },
            },
            Op::Upload { name, bytes, mode } => {
                let valid = validate_name(name).is_ok();
                let duplicate = self.from_phone.contains_key(name);
                if valid && !duplicate && matches!(mode, UploadMode::Complete) {
                    self.from_phone.insert(name.clone(), bytes.clone());
                    Outcome::Upload {
                        published: true,
                        failed: false,
                    }
                } else {
                    Outcome::Upload {
                        published: false,
                        failed: true,
                    }
                }
            }
        }
    }

    fn to_phone_names(&self) -> Vec<String> {
        self.to_phone.keys().cloned().collect()
    }

    fn incoming_names(&self) -> Vec<String> {
        self.from_phone.keys().cloned().collect()
    }
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![
                Op::Write {
                    name: "z.txt".to_owned(),
                    bytes: b"abc".to_vec(),
                    location: Location::ToPhone,
                },
                Op::Write {
                    name: "café".to_owned(),
                    bytes: Vec::new(),
                    location: Location::ToPhone,
                },
                Op::Write {
                    name: ".hidden".to_owned(),
                    bytes: b"x".to_vec(),
                    location: Location::ToPhone,
                },
                Op::Dir {
                    name: "subfolder".to_owned(),
                },
                Op::Symlink {
                    name: "symlink".to_owned(),
                    target: b"target".to_vec(),
                },
                Op::Fifo {
                    name: "fifo".to_owned(),
                },
                Op::List,
                Op::Download {
                    name: "café".to_owned(),
                },
                Op::Download {
                    name: "symlink".to_owned(),
                },
                Op::Download {
                    name: "../outside".to_owned(),
                },
            ],
        },
        Case {
            ops: vec![
                Op::Upload {
                    name: "é.txt".to_owned(),
                    bytes: Vec::new(),
                    mode: UploadMode::Complete,
                },
                Op::Upload {
                    name: "é.txt".to_owned(),
                    bytes: b"replacement".to_vec(),
                    mode: UploadMode::Complete,
                },
                Op::Upload {
                    name: "short.txt".to_owned(),
                    bytes: b"short".to_vec(),
                    mode: UploadMode::Short,
                },
                Op::Upload {
                    name: "marker.txt".to_owned(),
                    bytes: b"marker".to_vec(),
                    mode: UploadMode::NoMarker,
                },
                Op::Upload {
                    name: "trailing.txt".to_owned(),
                    bytes: b"trailing".to_vec(),
                    mode: UploadMode::Trailing,
                },
                Op::Upload {
                    name: "..".to_owned(),
                    bytes: Vec::new(),
                    mode: UploadMode::Complete,
                },
            ],
        },
        Case {
            ops: {
                let mut ops = vec![Op::Fill {
                    count: (MAX_FILES + 4) as u16,
                }];
                ops.push(Op::List);
                ops
            },
        },
        Case {
            ops: vec![
                Op::Write {
                    name: "direct.txt".to_owned(),
                    bytes: b"direct".to_vec(),
                    location: Location::FromPhone,
                },
                Op::Upload {
                    name: "direct.txt".to_owned(),
                    bytes: b"blocked".to_vec(),
                    mode: UploadMode::Complete,
                },
                Op::Delete {
                    name: "direct.txt".to_owned(),
                },
                Op::Upload {
                    name: "direct.txt".to_owned(),
                    bytes: b"allowed".to_vec(),
                    mode: UploadMode::Complete,
                },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random::new(seed);
    (0..count)
        .map(|_| {
            let length = 4 + random.below(20) as usize;
            let ops = (0..length)
                .map(|_| match random.below(8) {
                    0 => Op::Write {
                        name: random.name(),
                        bytes: random.bytes(32),
                        location: match random.below(3) {
                            0 => Location::ToPhone,
                            1 => Location::FromPhone,
                            _ => Location::Outside,
                        },
                    },
                    1 => Op::Upload {
                        name: random.name(),
                        bytes: random.bytes(32),
                        mode: match random.below(4) {
                            0 => UploadMode::Complete,
                            1 => UploadMode::Short,
                            2 => UploadMode::NoMarker,
                            _ => UploadMode::Trailing,
                        },
                    },
                    2 => Op::Download {
                        name: if random.bool() {
                            random.name()
                        } else {
                            random.unicode_name()
                        },
                    },
                    3 => Op::List,
                    4 => Op::Dir {
                        name: random.name(),
                    },
                    5 => Op::Symlink {
                        name: random.name(),
                        target: random.name().into_bytes(),
                    },
                    6 => Op::Fifo {
                        name: random.name(),
                    },
                    _ => Op::Delete {
                        name: random.name(),
                    },
                })
                .collect();
            Case { ops }
        })
        .collect()
}

pub(super) fn corrupt(_case: &Case, observation: &mut Observation) {
    if let Some(step) = observation.steps.first_mut() {
        step.temps = 1;
    }
}

#[test]
fn seeds_traverse_share_states() {
    super::support::install_mint(|engine| engine.task_spawner());
    let mut listing = [false; 2];
    let mut download = [false; 2];
    let mut upload = [false; 2];
    for case in seeds() {
        let observation = case.execute().expect("share seed executes");
        for step in observation.steps {
            match step.outcome {
                Outcome::List { more, .. } => listing[usize::from(more)] = true,
                Outcome::Download { bytes, .. } => download[usize::from(bytes.is_some())] = true,
                Outcome::Upload { published, .. } => upload[usize::from(published)] = true,
                Outcome::Mutation { .. } => {}
            }
        }
    }
    assert!(
        listing.into_iter().all(|seen| seen),
        "both listing bounds are exercised"
    );
    assert!(
        download.into_iter().all(|seen| seen),
        "both download outcomes are exercised"
    );
    assert!(
        upload.into_iter().all(|seen| seen),
        "both upload outcomes are exercised"
    );
}
