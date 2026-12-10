//! `names`: real operator name bindings, identity key length, bootstrap
//! parsing/location, and telemetry producer generation. Filesystems faults act
//! only on an owned temporary directory; production memory is never edited.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use iroh::{PublicKey, SecretKey};
use serde::{Deserialize, Serialize};

use crate::bootstrap::Bootstrap;
use crate::fuzz_ir::Failure;
use crate::fuzz_ir::support::{Directory, Random};
use crate::names::NameBindings;

pub const MAX_OPS: usize = 48;
const MAX_NAME_BYTES: usize = 257;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum NameSpec {
    Literal(String),
    TooLong,
}

impl NameSpec {
    fn text(&self) -> String {
        match self {
            Self::Literal(name) => name.clone(),
            Self::TooLong => "x".repeat(MAX_NAME_BYTES),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CorruptKind {
    Malformed,
    ForeignVersion,
    ForeignNode,
    UnknownField,
    InvalidName,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum BootstrapKind {
    Valid,
    ValidDefaultDashboard,
    UnknownField,
    MissingRelay,
    BadOperator,
    BadRelay,
    LegacyOperator,
    MissingFile,
    DefaultLocation,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum IdentityKind {
    Load,
    WriteLength(u8),
    WriteDirectory,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum GenerationKind {
    Advance,
    Write(String),
    Clear,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Load { operator: u8 },
    Remember { name: NameSpec, peer: u8 },
    Forget(NameSpec),
    Inspect,
    InspectFile,
    SetMode(u32),
    Corrupt(CorruptKind),
    ClearState,
    Bootstrap(BootstrapKind),
    Identity(IdentityKind),
    Generation(GenerationKind),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum StepObs {
    Load {
        ok: bool,
        pins: Option<Vec<(String, usize)>>,
    },
    Remember {
        ok: bool,
        returned: Option<usize>,
        pins: Option<Vec<(String, usize)>>,
    },
    Forget {
        ok: bool,
        pins: Option<Vec<(String, usize)>>,
    },
    Inspect {
        pins: Option<Vec<(String, usize)>>,
    },
    File {
        exists: bool,
        pins: Option<Vec<(String, usize)>>,
        parse_error: bool,
    },
    #[cfg(unix)]
    Mode {
        applied: bool,
    },
    Corrupt {
        written: bool,
    },
    Clear,
    Bootstrap {
        ok: bool,
        bind: Option<String>,
    },
    BootstrapLocation {
        beside_executable: bool,
    },
    Identity {
        ok: bool,
        key: Option<String>,
        file_len: Option<usize>,
    },
    Generation {
        value: Option<u64>,
    },
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("names case needs 1..={MAX_OPS} operations"));
        }
        let mut restricted = false;
        for op in &self.ops {
            match op {
                Op::Load { operator } if *operator < 2 => {}
                Op::Remember { name, peer } => {
                    validate_name(name)?;
                    if *peer >= 3 {
                        return Err("peer reference out of range".into());
                    }
                }
                Op::Forget(name) => validate_name(name)?,
                Op::SetMode(mode) => {
                    if !matches!(mode, 0o700 | 0o500 | 0o300 | 0o777) {
                        return Err(format!("unsupported directory mode {mode:o}"));
                    }
                    restricted = *mode != 0o700;
                }
                Op::Inspect
                | Op::InspectFile
                | Op::Corrupt(_)
                | Op::ClearState
                | Op::Bootstrap(_)
                | Op::Identity(_)
                | Op::Generation(_) => {
                    if restricted {
                        return Err(
                            "a restricted state directory permits only remember/forget".into()
                        );
                    }
                }
                Op::Load { operator } => {
                    return Err(format!("operator reference {operator} out of range"));
                }
            }
        }
        Ok(())
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        let observation = self.observe()?;
        check(self, &observation)?;
        Ok(observation)
    }

    pub fn observe(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        let directory = Directory::new("names");
        let state = directory.path();
        let operators: Vec<PublicKey> = (0..2).map(|_| SecretKey::generate().public()).collect();
        let peers: Vec<PublicKey> = (0..3).map(|_| SecretKey::generate().public()).collect();
        let probes = probe_names(self);
        let peer_indexes: BTreeMap<String, usize> = peers
            .iter()
            .enumerate()
            .map(|(index, key)| (key.to_string(), index))
            .collect();
        let mut bindings: Option<NameBindings> = None;
        let mut steps = Vec::with_capacity(self.ops.len());
        for op in &self.ops {
            let step = match op {
                Op::Load { operator } => {
                    let loaded = NameBindings::load(state, operators[*operator as usize]);
                    let ok = loaded.is_ok();
                    bindings = loaded.ok();
                    StepObs::Load {
                        ok,
                        pins: pins(bindings.as_ref(), &probes, &peer_indexes),
                    }
                }
                Op::Remember { name, peer } => {
                    let result = bindings
                        .as_ref()
                        .map(|names| names.remember(name.text(), peers[*peer as usize]));
                    let ok = matches!(result, Some(Ok(_)));
                    let returned = match result {
                        Some(Ok(returned)) => peer_indexes.get(&returned.to_string()).copied(),
                        _ => None,
                    };
                    StepObs::Remember {
                        ok,
                        returned,
                        pins: pins(bindings.as_ref(), &probes, &peer_indexes),
                    }
                }
                Op::Forget(name) => {
                    let ok = bindings
                        .as_ref()
                        .is_some_and(|names| names.forget(&name.text()).is_ok());
                    StepObs::Forget {
                        ok,
                        pins: pins(bindings.as_ref(), &probes, &peer_indexes),
                    }
                }
                Op::Inspect => StepObs::Inspect {
                    pins: pins(bindings.as_ref(), &probes, &peer_indexes),
                },
                Op::InspectFile => {
                    let (exists, file_pins, parse_error) = read_file(state, &peer_indexes);
                    StepObs::File {
                        exists,
                        pins: file_pins,
                        parse_error,
                    }
                }
                Op::SetMode(mode) => {
                    #[cfg(unix)]
                    {
                        let result = fs::set_permissions(
                            state,
                            std::os::unix::fs::PermissionsExt::from_mode(*mode),
                        );
                        if result.is_err() {
                            return Err(Failure::new(
                                "switchboard.name-state",
                                format!("set state directory mode {mode:o}"),
                            ));
                        }
                        StepObs::Mode { applied: true }
                    }
                    #[cfg(not(unix))]
                    {
                        let _ = mode;
                        return Err(Failure::new(
                            "unsupported_capability",
                            "directory mode faults require Unix permissions",
                        ));
                    }
                }
                Op::Corrupt(kind) => {
                    let bytes = corrupt_bytes(kind, operators[0], operators[1], peers[0]);
                    fs::write(state.join("names.json"), bytes).map_err(|error| {
                        Failure::new(
                            "switchboard.name-state",
                            format!("write corrupted state: {error}"),
                        )
                    })?;
                    StepObs::Corrupt { written: true }
                }
                Op::ClearState => {
                    let _ = fs::remove_file(state.join("names.json"));
                    StepObs::Clear
                }
                Op::Bootstrap(kind) => observe_bootstrap(state, kind, &operators[0])?,
                Op::Identity(kind) => observe_identity(state, *kind),
                Op::Generation(kind) => observe_generation(state, kind),
            };
            steps.push(step);
        }
        Ok(Observation { steps })
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.ops.len() > 1 {
            for index in 0..self.ops.len() {
                let mut ops = self.ops.clone();
                ops.remove(index);
                reduced.push(Self { ops });
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            for replacement in reduce_op(op) {
                let mut ops = self.ops.clone();
                ops[index] = replacement;
                reduced.push(Self { ops });
            }
        }
        reduced
    }
}

fn validate_name(name: &NameSpec) -> Result<(), String> {
    if let NameSpec::Literal(name) = name
        && name.len() > MAX_NAME_BYTES
    {
        return Err("literal name exceeds the modelled boundary".into());
    }
    Ok(())
}

fn probe_names(case: &Case) -> Vec<String> {
    let mut names = std::collections::BTreeSet::new();
    for op in &case.ops {
        match op {
            Op::Remember { name, .. } | Op::Forget(name) => {
                names.insert(name.text());
            }
            _ => {}
        }
    }
    names.into_iter().collect()
}

fn pins(
    bindings: Option<&NameBindings>,
    probes: &[String],
    peer_indexes: &BTreeMap<String, usize>,
) -> Option<Vec<(String, usize)>> {
    let bindings = bindings?;
    Some(
        probes
            .iter()
            .filter_map(|name| {
                let peer = bindings.lookup(name)?;
                let index = peer_indexes
                    .get(&peer.to_string())
                    .copied()
                    .unwrap_or(usize::MAX);
                Some((name.clone(), index))
            })
            .collect(),
    )
}

fn read_file(
    state: &Path,
    peer_indexes: &BTreeMap<String, usize>,
) -> (bool, Option<Vec<(String, usize)>>, bool) {
    let path = state.join("names.json");
    let Ok(bytes) = fs::read(&path) else {
        return (false, None, false);
    };
    let parsed: Result<serde_json::Value, _> = serde_json::from_slice(&bytes);
    match parsed {
        Ok(value) => {
            let mut pins = Vec::new();
            if let Some(names) = value.get("names").and_then(|names| names.as_object()) {
                for (name, key) in names {
                    let index = key
                        .as_str()
                        .and_then(|key| peer_indexes.get(key).copied())
                        .unwrap_or(usize::MAX);
                    pins.push((name.clone(), index));
                }
            }
            pins.sort();
            (true, Some(pins), false)
        }
        Err(_) => (true, None, true),
    }
}

fn corrupt_bytes(
    kind: &CorruptKind,
    operator: PublicKey,
    other: PublicKey,
    peer: PublicKey,
) -> Vec<u8> {
    match kind {
        CorruptKind::Malformed => b"{broken".to_vec(),
        CorruptKind::ForeignVersion => {
            format!(r#"{{"version":2,"node":"{operator}","names":{{}}}}"#,).into_bytes()
        }
        CorruptKind::ForeignNode => {
            format!(r#"{{"version":1,"node":"{other}","names":{{}}}}"#,).into_bytes()
        }
        CorruptKind::UnknownField => {
            format!(r#"{{"version":1,"node":"{operator}","names":{{}},"extra":true}}"#,)
                .into_bytes()
        }
        CorruptKind::InvalidName => {
            format!(r#"{{"version":1,"node":"{operator}","names":{{"":"{peer}"}}}}"#,).into_bytes()
        }
    }
}

fn observe_bootstrap(
    state: &Path,
    kind: &BootstrapKind,
    operator: &PublicKey,
) -> Result<StepObs, Failure> {
    let path = state.join("bootstrap.json");
    if matches!(kind, BootstrapKind::DefaultLocation) {
        let default = Bootstrap::default_path()
            .map_err(|error| Failure::new("switchboard.bootstrap", error.to_string()))?;
        let beside = std::env::current_exe()
            .ok()
            .and_then(|executable| {
                executable
                    .parent()
                    .map(|parent| parent.join("bootstrap.json") == default)
            })
            .unwrap_or(false);
        return Ok(StepObs::BootstrapLocation {
            beside_executable: beside,
        });
    }
    let body = match kind {
        BootstrapKind::Valid => format!(
            r#"{{"version":2,"relay_url":"https://relay.example.com/","peers":["{operator}"],"dashboard":{{"bind":"127.0.0.1:19091"}}}}"#,
        ),
        BootstrapKind::ValidDefaultDashboard => {
            r#"{"version":2,"relay_url":"https://relay.example.com/","peers":[]}"#.to_owned()
        }
        BootstrapKind::UnknownField => {
            r#"{"version":2,"relay_url":"https://relay.example.com/","peers":[],"unknown":1}"#
                .to_owned()
        }
        BootstrapKind::MissingRelay => r#"{"version":2,"peers":[]}"#.to_owned(),
        BootstrapKind::BadOperator => {
            r#"{"version":2,"relay_url":"https://relay.example.com/","peers":["not-a-key"]}"#
                .to_owned()
        }
        BootstrapKind::BadRelay => {
            r#"{"version":2,"relay_url":"not a relay","peers":[]}"#.to_owned()
        }
        BootstrapKind::LegacyOperator => {
            format!(
                r#"{{"relay_url":"https://relay.example.com/","operator_public_key":"{operator}"}}"#,
            )
        }
        BootstrapKind::MissingFile => {
            let _ = fs::remove_file(&path);
            return Ok(StepObs::Bootstrap {
                ok: false,
                bind: None,
            });
        }
        BootstrapKind::DefaultLocation => unreachable!(),
    };
    fs::write(&path, body)
        .map_err(|error| Failure::new("switchboard.bootstrap", error.to_string()))?;
    match Bootstrap::load(&path) {
        Ok(config) => {
            // Read every accepted field so the test build exercises the real
            // deserializer surface rather than a partial fixture.
            let _ = (config.version, config.relay_url, config.peers);
            Ok(StepObs::Bootstrap {
                ok: true,
                bind: Some(config.dashboard.bind.to_string()),
            })
        }
        Err(_) => Ok(StepObs::Bootstrap {
            ok: false,
            bind: None,
        }),
    }
}

fn observe_identity(state: &Path, kind: IdentityKind) -> StepObs {
    let directory = state.join("identity");
    match kind {
        IdentityKind::Load => match crate::load_identity(&directory) {
            Ok(key) => StepObs::Identity {
                ok: true,
                key: Some(key.public().to_string()),
                file_len: fs::metadata(directory.join("identity.key"))
                    .ok()
                    .map(|metadata| metadata.len() as usize),
            },
            Err(_) => StepObs::Identity {
                ok: false,
                key: None,
                file_len: None,
            },
        },
        IdentityKind::WriteLength(length) => {
            let _ = fs::create_dir_all(&directory);
            let _ = fs::remove_dir_all(directory.join("identity.key"));
            if fs::write(directory.join("identity.key"), vec![7u8; length as usize]).is_err() {
                return StepObs::Identity {
                    ok: false,
                    key: None,
                    file_len: None,
                };
            }
            StepObs::Identity {
                ok: true,
                key: None,
                file_len: Some(length as usize),
            }
        }
        IdentityKind::WriteDirectory => {
            let _ = fs::create_dir_all(&directory);
            let _ = fs::remove_file(directory.join("identity.key"));
            let _ = fs::create_dir_all(directory.join("identity.key"));
            StepObs::Identity {
                ok: true,
                key: None,
                file_len: None,
            }
        }
    }
}

fn observe_generation(state: &Path, kind: &GenerationKind) -> StepObs {
    match kind {
        GenerationKind::Advance => match crate::generation::advance(state) {
            Ok(value) => StepObs::Generation { value: Some(value) },
            Err(_) => StepObs::Generation { value: None },
        },
        GenerationKind::Write(text) => {
            let _ = fs::write(state.join("telemetry-generation"), text);
            StepObs::Generation { value: None }
        }
        GenerationKind::Clear => {
            let _ = fs::remove_file(state.join("telemetry-generation"));
            StepObs::Generation { value: None }
        }
    }
}

fn reduce_op(op: &Op) -> Vec<Op> {
    match op {
        Op::Remember { name, peer } => {
            let mut reduced = Vec::new();
            if let NameSpec::Literal(text) = name
                && text.len() > 1
            {
                reduced.push(Op::Remember {
                    name: NameSpec::Literal(text[..text.len() / 2].to_owned()),
                    peer: *peer,
                });
            }
            if *peer > 0 {
                reduced.push(Op::Remember {
                    name: name.clone(),
                    peer: 0,
                });
            }
            reduced
        }
        Op::Forget(name) => match name {
            NameSpec::Literal(text) if text.len() > 1 => vec![Op::Forget(NameSpec::Literal(
                text[..text.len() / 2].to_owned(),
            ))],
            _ => Vec::new(),
        },
        Op::Bootstrap(BootstrapKind::Valid) => {
            vec![Op::Bootstrap(BootstrapKind::ValidDefaultDashboard)]
        }
        Op::Identity(IdentityKind::WriteLength(length)) if *length != 31 => {
            vec![Op::Identity(IdentityKind::WriteLength(31))]
        }
        Op::Generation(GenerationKind::Write(text)) if text.len() > 1 => {
            vec![Op::Generation(GenerationKind::Write(
                text[..text.len() / 2].to_owned(),
            ))]
        }
        Op::SetMode(mode) if *mode != 0o700 => vec![Op::SetMode(0o700)],
        _ => Vec::new(),
    }
}

#[derive(Clone, Debug, Default)]
struct Model {
    loaded: bool,
    pins: BTreeMap<String, usize>,
    file_exists: bool,
    file_operator: Option<u8>,
    memory_operator: Option<u8>,
    file_pins: BTreeMap<String, usize>,
    corrupt: bool,
    fault: Fault,
    identity: IdentityModel,
    generation: GenerationModel,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fault {
    #[default]
    None,
    PreCommit,
    PostCommit,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum IdentityModel {
    #[default]
    Absent,
    Valid,
    Invalid,
    Directory,
}

#[derive(Clone, Debug, Default)]
enum GenerationModel {
    #[default]
    Absent,
    Value(u64),
    Invalid,
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    if observation.steps.len() != case.ops.len() {
        return Err(Failure::new(
            "switchboard.name-state",
            "observation count does not match the program",
        ));
    }
    let mut model = Model::default();
    let mut first_identity: Option<String> = None;
    let probes = probe_names(case);
    for (index, (op, observed)) in case.ops.iter().zip(&observation.steps).enumerate() {
        let fail = |invariant: &str, detail: String| {
            Failure::new(invariant, format!("step {index}: {detail}"))
        };
        match (op, observed) {
            (Op::Load { operator }, StepObs::Load { ok, pins }) => {
                let expected_ok = !model.corrupt
                    && (!model.file_exists || model.file_operator == Some(*operator));
                if *ok != expected_ok {
                    return Err(fail(
                        "switchboard.name-state",
                        "state load outcome differs from the durable model".into(),
                    ));
                }
                if expected_ok {
                    model.loaded = true;
                    model.pins = model.file_pins.clone();
                    model.memory_operator = Some(*operator);
                    if !model.file_exists {
                        model.file_operator = Some(*operator);
                    }
                    expect_pins(&model, &probes, pins.as_ref(), &fail)?;
                } else {
                    model.loaded = false;
                    model.pins.clear();
                }
            }
            (Op::Remember { name, peer }, StepObs::Remember { ok, returned, pins }) => {
                let text = name.text();
                let valid = !text.is_empty() && text.len() <= 256;
                let existing = model.pins.get(&text).copied();
                let peer_index = *peer as usize;
                let (expected_ok, expected_returned) = if !model.loaded || !valid {
                    (false, None)
                } else if let Some(existing) = existing {
                    (
                        existing == peer_index,
                        (existing == peer_index).then_some(existing),
                    )
                } else {
                    match model.fault {
                        Fault::PreCommit => (false, None),
                        Fault::PostCommit => (false, None),
                        Fault::None => (true, Some(peer_index)),
                    }
                };
                if *ok != expected_ok || *returned != expected_returned {
                    return Err(fail(
                        "switchboard.name-commit",
                        "remember outcome differs from the commit-phase model".into(),
                    ));
                }
                if model.loaded
                    && valid
                    && existing.is_none()
                    && matches!(model.fault, Fault::None | Fault::PostCommit)
                {
                    model.pins.insert(text.clone(), peer_index);
                    model.file_pins.insert(text.clone(), peer_index);
                    model.file_exists = true;
                    model.file_operator = model.memory_operator;
                }
                expect_pins(&model, &probes, pins.as_ref(), &fail)?;
            }
            (Op::Forget(name), StepObs::Forget { ok, pins }) => {
                let text = name.text();
                let present = model.pins.contains_key(&text);
                let expected_ok = model.loaded && (!present || model.fault == Fault::None);
                if *ok != expected_ok {
                    return Err(fail(
                        "switchboard.name-commit",
                        "forget outcome differs from the commit-phase model".into(),
                    ));
                }
                if present && matches!(model.fault, Fault::None | Fault::PostCommit) {
                    model.pins.remove(&text);
                    model.file_pins.remove(&text);
                    model.file_exists = true;
                }
                expect_pins(&model, &probes, pins.as_ref(), &fail)?;
            }
            (Op::Inspect, StepObs::Inspect { pins }) => {
                expect_pins(&model, &probes, pins.as_ref(), &fail)?;
            }
            (
                Op::InspectFile,
                StepObs::File {
                    exists,
                    pins,
                    parse_error,
                },
            ) => {
                let expected_exists = if model.corrupt {
                    true
                } else {
                    model.file_exists
                };
                if *exists != expected_exists || *parse_error != model.corrupt {
                    return Err(fail(
                        "switchboard.name-state",
                        "committed file existence/parse state differs from the model".into(),
                    ));
                }
                if *exists && !*parse_error && !model.corrupt {
                    let expected: Vec<_> = model
                        .file_pins
                        .iter()
                        .map(|(name, peer)| (name.clone(), *peer))
                        .collect();
                    if pins.as_ref() != Some(&expected) {
                        return Err(fail(
                            "switchboard.name-commit",
                            "committed file pins differ from the model".into(),
                        ));
                    }
                }
            }
            (Op::SetMode(mode), observed) => {
                #[cfg(unix)]
                let applied = matches!(observed, StepObs::Mode { applied: true });
                #[cfg(not(unix))]
                let applied = {
                    let _ = observed;
                    false
                };
                if !applied {
                    return Err(fail(
                        "switchboard.name-state",
                        "directory mode was not applied".into(),
                    ));
                }
                model.fault = match mode {
                    0o500 => Fault::PreCommit,
                    0o300 => Fault::PostCommit,
                    _ => Fault::None,
                };
            }
            (Op::Corrupt(_), StepObs::Corrupt { written }) => {
                if !*written {
                    return Err(fail(
                        "switchboard.name-state",
                        "corrupted state was not written".into(),
                    ));
                }
                model.corrupt = true;
                model.file_exists = true;
            }
            (Op::ClearState, StepObs::Clear) => {
                model.file_exists = false;
                model.file_pins.clear();
                model.file_operator = None;
                model.corrupt = false;
            }
            (Op::Bootstrap(kind), StepObs::Bootstrap { ok, bind }) => {
                let expected = match kind {
                    BootstrapKind::Valid => Some("127.0.0.1:19091"),
                    BootstrapKind::ValidDefaultDashboard | BootstrapKind::MissingRelay => {
                        Some("127.0.0.1:9091")
                    }
                    _ => None,
                };
                if *ok != expected.is_some() || bind.as_deref() != expected {
                    return Err(fail(
                        "switchboard.bootstrap",
                        "bootstrap parser/location outcome differs from the model".into(),
                    ));
                }
            }
            (
                Op::Bootstrap(BootstrapKind::DefaultLocation),
                StepObs::BootstrapLocation { beside_executable },
            ) => {
                if !*beside_executable {
                    return Err(fail(
                        "switchboard.bootstrap",
                        "bootstrap.json is not beside the executable".into(),
                    ));
                }
            }
            (Op::Identity(kind), StepObs::Identity { ok, key, file_len }) => match kind {
                IdentityKind::Load => {
                    let expected_ok =
                        matches!(model.identity, IdentityModel::Absent | IdentityModel::Valid);
                    if *ok != expected_ok {
                        return Err(fail(
                            "switchboard.identity",
                            "identity load did not follow the retained-key model".into(),
                        ));
                    }
                    if expected_ok {
                        let key = key.as_deref().ok_or_else(|| {
                            fail("switchboard.identity", "missing public identity".into())
                        })?;
                        match &first_identity {
                            Some(first) if first != key => {
                                return Err(fail(
                                    "switchboard.identity",
                                    "a retained identity changed across load".into(),
                                ));
                            }
                            Some(_) => {}
                            None => first_identity = Some(key.to_owned()),
                        }
                        if file_len != &Some(32) {
                            return Err(fail(
                                "switchboard.identity",
                                "identity key file is not 32 bytes".into(),
                            ));
                        }
                        model.identity = IdentityModel::Valid;
                    }
                }
                IdentityKind::WriteLength(length) => {
                    if !*ok || file_len != &Some(*length as usize) {
                        return Err(fail(
                            "switchboard.identity",
                            "identity probe was not written".into(),
                        ));
                    }
                    model.identity = if *length == 32 {
                        IdentityModel::Valid
                    } else {
                        IdentityModel::Invalid
                    };
                }
                IdentityKind::WriteDirectory => {
                    if !*ok {
                        return Err(fail(
                            "switchboard.identity",
                            "identity directory probe was not written".into(),
                        ));
                    }
                    model.identity = IdentityModel::Directory;
                }
            },
            (Op::Generation(kind), StepObs::Generation { value }) => match kind {
                GenerationKind::Advance => match model.generation {
                    GenerationModel::Absent => {
                        if value != &Some(1) {
                            return Err(fail(
                                "switchboard.telemetry-generation",
                                "generation did not start at 1".into(),
                            ));
                        }
                        model.generation = GenerationModel::Value(1);
                    }
                    GenerationModel::Value(previous) => {
                        if previous == u64::MAX {
                            if value.is_some() {
                                return Err(fail(
                                    "switchboard.telemetry-generation",
                                    "exhausted generation was silently reset".into(),
                                ));
                            }
                        } else {
                            if value != &Some(previous + 1) {
                                return Err(fail(
                                    "switchboard.telemetry-generation",
                                    "generation did not advance across restart".into(),
                                ));
                            }
                            model.generation = GenerationModel::Value(previous + 1);
                        }
                    }
                    GenerationModel::Invalid => {
                        if value.is_some() {
                            return Err(fail(
                                "switchboard.telemetry-generation",
                                "invalid generation was silently replaced".into(),
                            ));
                        }
                    }
                },
                GenerationKind::Write(text) => {
                    model.generation = text
                        .trim()
                        .parse::<u64>()
                        .map(GenerationModel::Value)
                        .unwrap_or(GenerationModel::Invalid);
                }
                GenerationKind::Clear => model.generation = GenerationModel::Absent,
            },
            _ => {
                return Err(fail(
                    "switchboard.name-state",
                    "observation kind mismatch".into(),
                ));
            }
        }
    }
    Ok(())
}

fn expect_pins(
    model: &Model,
    probes: &[String],
    observed: Option<&Vec<(String, usize)>>,
    fail: &impl Fn(&str, String) -> Failure,
) -> Result<(), Failure> {
    if !model.loaded {
        if observed.is_some() {
            return Err(fail(
                "switchboard.name-state",
                "bindings were observable after a failed load".into(),
            ));
        }
        return Ok(());
    }
    let observed = observed.ok_or_else(|| {
        fail(
            "switchboard.name-state",
            "no loaded bindings to inspect".into(),
        )
    })?;
    let expected: Vec<_> = probes
        .iter()
        .filter_map(|name| model.pins.get(name).map(|peer| (name.clone(), *peer)))
        .collect();
    if observed != &expected {
        return Err(fail(
            "switchboard.name-pin",
            "observed durable pin differs from the model (substitute or loss)".into(),
        ));
    }
    Ok(())
}

pub fn seeds() -> Vec<Case> {
    let desk = || NameSpec::Literal("desk".to_owned());
    vec![
        Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::Remember {
                    name: desk(),
                    peer: 0,
                },
                Op::Inspect,
                Op::Remember {
                    name: desk(),
                    peer: 0,
                },
                Op::Remember {
                    name: desk(),
                    peer: 1,
                },
                Op::Load { operator: 0 },
                Op::Inspect,
                Op::InspectFile,
            ],
        },
        Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::Remember {
                    name: desk(),
                    peer: 0,
                },
                Op::Forget(desk()),
                Op::Forget(desk()),
                Op::Remember {
                    name: desk(),
                    peer: 1,
                },
                Op::InspectFile,
            ],
        },
        Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::SetMode(0o500),
                Op::Remember {
                    name: desk(),
                    peer: 0,
                },
                Op::SetMode(0o700),
                Op::Inspect,
                Op::InspectFile,
            ],
        },
        #[cfg(unix)]
        Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::Remember {
                    name: desk(),
                    peer: 0,
                },
                Op::SetMode(0o300),
                Op::Remember {
                    name: NameSpec::Literal("laptop".to_owned()),
                    peer: 1,
                },
                Op::SetMode(0o700),
                Op::Inspect,
                Op::InspectFile,
                Op::Load { operator: 0 },
                Op::Inspect,
            ],
        },
        Case {
            ops: vec![
                Op::Corrupt(CorruptKind::Malformed),
                Op::Load { operator: 0 },
                Op::Corrupt(CorruptKind::ForeignNode),
                Op::Load { operator: 0 },
                Op::ClearState,
                Op::Load { operator: 0 },
                Op::Remember {
                    name: desk(),
                    peer: 2,
                },
            ],
        },
        Case {
            ops: vec![
                Op::Bootstrap(BootstrapKind::Valid),
                Op::Bootstrap(BootstrapKind::ValidDefaultDashboard),
                Op::Bootstrap(BootstrapKind::UnknownField),
                Op::Bootstrap(BootstrapKind::MissingRelay),
                Op::Bootstrap(BootstrapKind::BadOperator),
                Op::Bootstrap(BootstrapKind::BadRelay),
                Op::Bootstrap(BootstrapKind::LegacyOperator),
                Op::Bootstrap(BootstrapKind::MissingFile),
                Op::Bootstrap(BootstrapKind::DefaultLocation),
            ],
        },
        Case {
            ops: vec![
                Op::Identity(IdentityKind::Load),
                Op::Identity(IdentityKind::Load),
                Op::Identity(IdentityKind::WriteLength(31)),
                Op::Identity(IdentityKind::Load),
                Op::Identity(IdentityKind::WriteLength(33)),
                Op::Identity(IdentityKind::Load),
                Op::Identity(IdentityKind::WriteDirectory),
                Op::Identity(IdentityKind::Load),
            ],
        },
        Case {
            ops: vec![
                Op::Generation(GenerationKind::Advance),
                Op::Generation(GenerationKind::Advance),
                Op::Generation(GenerationKind::Write("not-a-number".to_owned())),
                Op::Generation(GenerationKind::Advance),
                Op::Generation(GenerationKind::Write(u64::MAX.to_string())),
                Op::Generation(GenerationKind::Advance),
                Op::Generation(GenerationKind::Clear),
                Op::Generation(GenerationKind::Advance),
            ],
        },
        Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::Remember {
                    name: NameSpec::TooLong,
                    peer: 0,
                },
                Op::Remember {
                    name: NameSpec::Literal(String::new()),
                    peer: 0,
                },
                Op::Inspect,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed | 1);
    let names = ["desk", "laptop", "phone", "tablet", "lab", "home"];
    (0..count)
        .map(|_| {
            let mut ops = vec![Op::Load { operator: 0 }];
            for _ in 0..1 + random.below(8) {
                ops.push(match random.below(6) {
                    0 => Op::Remember {
                        name: NameSpec::Literal(names[random.below(names.len())].to_owned()),
                        peer: random.below(3) as u8,
                    },
                    1 => Op::Forget(NameSpec::Literal(
                        names[random.below(names.len())].to_owned(),
                    )),
                    2 => Op::Load {
                        operator: random.below(2) as u8,
                    },
                    3 => Op::Inspect,
                    4 => Op::InspectFile,
                    _ => Op::Remember {
                        name: NameSpec::Literal(names[random.below(names.len())].to_owned()),
                        peer: random.below(3) as u8,
                    },
                });
            }
            Case { ops }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzz_ir_names_substitute_is_rejected_at_the_pin() {
        let case = Case {
            ops: vec![
                Op::Load { operator: 0 },
                Op::Remember {
                    name: NameSpec::Literal("desk".into()),
                    peer: 0,
                },
                Op::Load { operator: 0 },
                Op::Remember {
                    name: NameSpec::Literal("desk".into()),
                    peer: 1,
                },
                Op::Inspect,
            ],
        };
        case.validate().unwrap();
        let observation = case.observe().unwrap();
        check(&case, &observation).unwrap();
        let mut corrupted = observation.clone();
        let mut changed = false;
        if let Some(StepObs::Inspect { pins: Some(pins) }) = corrupted.steps.last_mut() {
            for (name, peer) in pins {
                if name == "desk" {
                    *peer = 1;
                    changed = true;
                }
            }
        }
        assert!(changed);
        let failure =
            check(&case, &corrupted).expect_err("a substitute destination must be rejected");
        assert_eq!(failure.invariant, "switchboard.name-pin");
        let predicate = |candidate: &Case| {
            let observation = candidate.observe().ok()?;
            let mut corrupted = observation;
            let mut changed = false;
            if let Some(StepObs::Inspect { pins: Some(pins) }) = corrupted.steps.last_mut() {
                for (name, peer) in pins {
                    if name == "desk" {
                        *peer = 1;
                        changed = true;
                    }
                }
            }
            if !changed {
                return None;
            }
            check(candidate, &corrupted).err()
        };
        let (minimal, attempts) = crate::fuzz_ir::support::minimize_case(
            &case,
            &failure,
            |candidate: &Case| candidate.reductions(),
            predicate,
        );
        assert!(attempts > 0);
        assert_eq!(
            predicate(&minimal).unwrap().invariant,
            "switchboard.name-pin"
        );
        let wrong = Failure::new("switchboard.name-commit", "wrong failure");
        let (unchanged, wrong_attempts) = crate::fuzz_ir::support::minimize_case(
            &minimal,
            &wrong,
            |candidate: &Case| candidate.reductions(),
            predicate,
        );
        assert!(wrong_attempts > 0);
        assert_eq!(
            serde_json::to_value(&unchanged).unwrap(),
            serde_json::to_value(&minimal).unwrap()
        );
        // A program without a pinned candidate cannot satisfy the pin oracle.
        let no_pin = Case {
            ops: vec![Op::Load { operator: 0 }, Op::Inspect],
        };
        assert!(predicate(&no_pin).is_none());
        eprintln!(
            "names oracle-negative: pinned destination substituted; reduced to {} operation(s)",
            minimal.ops.len()
        );
    }
}
