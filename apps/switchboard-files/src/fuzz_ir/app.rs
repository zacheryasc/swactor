//! `app`: the Android UI/service contract as a deterministic state machine.
//!
//! This language models the visible and transfer-owning states of the Android
//! app: refresh outcomes, picker and share consent, one active transfer,
//! progress, publication, failure, cancellation, backgrounding, and process
//! death. It is a contract model; the native protocol and host behavior are
//! executed by the other languages and by the live Android qualification.

use serde::{Deserialize, Serialize};

use super::{Failure, support::Random};

const MAX_OPS: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Open,
    RefreshStart,
    RefreshOk { files: Vec<String> },
    RefreshOffline,
    RefreshUnauthorized,
    Pick,
    ShareIntent,
    DismissShare,
    SendShared,
    UploadStart { name: String },
    UploadProgress,
    UploadSaved,
    UploadFailed,
    UploadUnknown,
    DownloadStart { name: String },
    DownloadProgress,
    DownloadSaved { name: String },
    DownloadFailed,
    Cancel,
    Background,
    Foreground,
    ProcessDeath,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Checking,
    Online,
    Offline,
    Unauthorized,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Listing,
    Idle,
    Sending,
    Downloading,
    Sent,
    Downloaded,
    Error,
    Unauthorized,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transfer {
    Upload,
    Download,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub availability: Availability,
    pub status: Status,
    pub active: Option<Transfer>,
    pub listing: Vec<String>,
    pub saved: Option<String>,
    pub share: bool,
}

impl Default for State {
    fn default() -> Self {
        Self {
            availability: Availability::Checking,
            status: Status::Listing,
            active: None,
            listing: Vec::new(),
            saved: None,
            share: false,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub states: Vec<State>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("app ops must be 1..={MAX_OPS}"));
        }
        for op in &self.ops {
            match op {
                Op::RefreshOk { files } => {
                    if files.len() > 256 || files.iter().any(|name| name.len() > 255) {
                        return Err("app listing is too large".to_owned());
                    }
                }
                Op::UploadStart { name }
                | Op::DownloadStart { name }
                | Op::DownloadSaved { name } => {
                    if name.len() > 255 {
                        return Err("app file name exceeds 255 bytes".to_owned());
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        let mut state = State::default();
        let mut states = Vec::with_capacity(self.ops.len());
        for op in &self.ops {
            apply(&mut state, op);
            states.push(state.clone());
        }
        Ok(Observation { states })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.states.len() != self.ops.len() {
            return Err(Failure::model(
                "app.steps",
                format!(
                    "observed {} states for {} operations",
                    observation.states.len(),
                    self.ops.len()
                ),
            ));
        }
        let mut expected = State::default();
        for (index, (op, observed)) in self.ops.iter().zip(&observation.states).enumerate() {
            apply(&mut expected, op);
            if observed != &expected {
                return Err(Failure::model(
                    "app.transition",
                    format!("step {index} {op:?}: expected {expected:?}, observed {observed:?}"),
                ));
            }
            if observed.active.is_some()
                && observed.status != Status::Sending
                && observed.status != Status::Downloading
            {
                return Err(Failure::model(
                    "app.active_status",
                    format!(
                        "step {index}: transfer {:?} has status {:?}",
                        observed.active, observed.status
                    ),
                ));
            }
            match observed.status {
                Status::Sending if observed.active != Some(Transfer::Upload) => {
                    return Err(Failure::model(
                        "app.upload_status",
                        format!("step {index}: Sending without an upload"),
                    ));
                }
                Status::Downloading if observed.active != Some(Transfer::Download) => {
                    return Err(Failure::model(
                        "app.download_status",
                        format!("step {index}: Downloading without a download"),
                    ));
                }
                _ => {}
            }
            if observed.availability == Availability::Unauthorized && !observed.listing.is_empty() {
                return Err(Failure::model(
                    "app.unauthorized_listing",
                    format!("step {index}: unauthorized app retained a file listing"),
                ));
            }
            if !observed.listing.windows(2).all(|pair| pair[0] < pair[1]) {
                return Err(Failure::model(
                    "app.listing_order",
                    format!(
                        "step {index}: listing is not strictly sorted: {:?}",
                        observed.listing
                    ),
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

fn apply(state: &mut State, op: &Op) {
    match op {
        Op::Open => {
            if state.active.is_none() {
                state.availability = Availability::Checking;
                state.status = Status::Listing;
            }
        }
        Op::RefreshStart => {
            if state.active.is_none() {
                state.status = Status::Listing;
            }
        }
        Op::RefreshOk { files } => {
            state.availability = Availability::Online;
            let mut listing = files.clone();
            listing.sort_unstable();
            listing.dedup();
            state.listing = listing;
            if state.active.is_none() && state.status == Status::Listing {
                state.status = Status::Idle;
            }
        }
        Op::RefreshOffline => {
            state.availability = Availability::Offline;
            if state.active.is_none() && state.status == Status::Listing {
                state.status = Status::Error;
            }
        }
        Op::RefreshUnauthorized => {
            state.availability = Availability::Unauthorized;
            state.listing.clear();
            if state.active.is_none() {
                state.status = Status::Unauthorized;
            }
        }
        Op::Pick | Op::Background | Op::Foreground | Op::UploadProgress | Op::DownloadProgress => {}
        Op::ShareIntent => state.share = true,
        Op::DismissShare => state.share = false,
        Op::SendShared => {
            if state.share {
                state.share = false;
                if state.active.is_none() && state.availability == Availability::Online {
                    state.active = Some(Transfer::Upload);
                    state.status = Status::Sending;
                }
            }
        }
        Op::UploadStart { .. } => {
            if state.active.is_none() && state.availability == Availability::Online {
                state.active = Some(Transfer::Upload);
                state.status = Status::Sending;
            }
        }
        Op::UploadSaved => {
            if state.active == Some(Transfer::Upload) {
                state.active = None;
                state.status = Status::Sent;
            }
        }
        Op::UploadFailed | Op::UploadUnknown => {
            if state.active == Some(Transfer::Upload) {
                state.active = None;
                state.status = Status::Error;
            }
        }
        Op::DownloadStart { name } => {
            if state.active.is_none()
                && state.availability == Availability::Online
                && state.listing.binary_search(name).is_ok()
            {
                state.active = Some(Transfer::Download);
                state.status = Status::Downloading;
            }
        }
        Op::DownloadSaved { name } => {
            if state.active == Some(Transfer::Download) {
                state.active = None;
                state.saved = Some(name.clone());
                state.status = Status::Downloaded;
            }
        }
        Op::DownloadFailed => {
            if state.active == Some(Transfer::Download) {
                state.active = None;
                state.status = Status::Error;
            }
        }
        Op::Cancel => {
            if state.active.take().is_some() {
                state.status = Status::Idle;
            }
        }
        Op::ProcessDeath => {
            state.active = None;
            state.status = Status::Idle;
            state.availability = Availability::Checking;
            state.listing.clear();
            state.saved = None;
            state.share = false;
        }
    }
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![
                Op::Open,
                Op::RefreshOk {
                    files: vec!["report.txt".to_owned(), "photo.png".to_owned()],
                },
                Op::DownloadStart {
                    name: "report.txt".to_owned(),
                },
                Op::DownloadProgress,
                Op::DownloadSaved {
                    name: "report.txt".to_owned(),
                },
                Op::Background,
                Op::Open,
                Op::ProcessDeath,
                Op::Open,
                Op::RefreshOffline,
            ],
        },
        Case {
            ops: vec![
                Op::Open,
                Op::RefreshOk {
                    files: vec!["a".to_owned()],
                },
                Op::Pick,
                Op::UploadStart {
                    name: "pick.txt".to_owned(),
                },
                Op::UploadProgress,
                Op::Background,
                Op::Foreground,
                Op::UploadFailed,
            ],
        },
        Case {
            ops: vec![
                Op::Open,
                Op::RefreshOk { files: Vec::new() },
                Op::ShareIntent,
                Op::DismissShare,
                Op::ShareIntent,
                Op::SendShared,
                Op::UploadSaved,
                Op::RefreshUnauthorized,
                Op::Open,
            ],
        },
        Case {
            ops: vec![
                Op::Open,
                Op::RefreshOk {
                    files: vec!["large.bin".to_owned()],
                },
                Op::DownloadStart {
                    name: "large.bin".to_owned(),
                },
                Op::Cancel,
                Op::DownloadStart {
                    name: "large.bin".to_owned(),
                },
                Op::ProcessDeath,
                Op::DownloadSaved {
                    name: "large.bin".to_owned(),
                },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random::new(seed);
    (0..count)
        .map(|_| {
            let length = 6 + random.below(26) as usize;
            let mut ops = vec![Op::Open];
            for _ in 1..length {
                ops.push(match random.below(17) {
                    0 => Op::RefreshStart,
                    1 => Op::RefreshOk {
                        files: (0..random.below(5))
                            .map(|_| format!("{}.dat", random.name()))
                            .collect(),
                    },
                    2 => Op::RefreshOffline,
                    3 => Op::RefreshUnauthorized,
                    4 => Op::Pick,
                    5 => Op::ShareIntent,
                    6 => Op::DismissShare,
                    7 => Op::SendShared,
                    8 => Op::UploadStart {
                        name: random.name(),
                    },
                    9 => Op::UploadProgress,
                    10 => Op::UploadSaved,
                    11 => Op::UploadFailed,
                    12 => Op::DownloadStart {
                        name: random.name(),
                    },
                    13 => Op::DownloadProgress,
                    14 => Op::DownloadFailed,
                    15 => Op::Cancel,
                    _ => Op::ProcessDeath,
                });
            }
            Case { ops }
        })
        .collect()
}

pub(super) fn corrupt(_case: &Case, observation: &mut Observation) {
    if let Some(state) = observation.states.first_mut() {
        state.active = Some(Transfer::Upload);
    }
}

#[test]
fn seeds_traverse_the_app_contract_states() {
    let mut availability = [false; 4];
    let mut status = [false; 8];
    let mut upload = false;
    let mut download = false;
    for case in seeds() {
        let observation = case.execute().expect("app seed executes");
        for state in observation.states {
            availability[state.availability as usize] = true;
            status[state.status as usize] = true;
            match state.active {
                Some(Transfer::Upload) => upload = true,
                Some(Transfer::Download) => download = true,
                None => {}
            }
        }
    }
    assert!(
        availability.into_iter().all(|seen| seen),
        "every availability state is exercised"
    );
    assert!(
        status.into_iter().all(|seen| seen),
        "every status state is exercised"
    );
    assert!(upload && download, "both transfer directions are exercised");
}
