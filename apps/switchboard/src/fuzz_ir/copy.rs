//! `copy`: ordered fragments, clean ends, and read failures on independent file receipts.

use std::fs;
use std::future::poll_fn;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use serde::{Deserialize, Serialize};
use swactor_engine::BlockingWorkSender;
use tokio::io::{AsyncRead, ReadBuf};

use super::Failure;
use super::support::{Directory, Random};

// Wire spec, deliberately independent of the production encoder and decoder.
const DONE: &[u8] = &[30, 0, 0, 0, 0];
const PREVIOUS: &[u8] = b"previous contents\0";
const MAX_LANES: usize = 2;
const MAX_PAYLOAD: usize = 256;
const MAX_WIRE: usize = MAX_PAYLOAD + 2 * DONE.len();
const MAX_OPS: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    transfers: Vec<Transfer>,
    ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    length: usize,
    require_fin: bool,
    replace: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Op {
    Fragment { lane: usize, data: Vec<u8> },
    Finish { lane: usize },
    Reset { lane: usize },
}

impl Op {
    fn lane(&self) -> usize {
        match self {
            Self::Fragment { lane, .. } | Self::Finish { lane } | Self::Reset { lane } => *lane,
        }
    }

    fn set_lane(&mut self, new_lane: usize) {
        match self {
            Self::Fragment { lane, .. } | Self::Finish { lane } | Self::Reset { lane } => {
                *lane = new_lane;
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Observation {
    destinations: Vec<Vec<Option<Vec<u8>>>>,
    receipts: Vec<Receipt>,
    temporary_entries: usize,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Receipt {
    Published,
    Rejected(String),
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=MAX_LANES).contains(&self.transfers.len()) || self.ops.len() > MAX_OPS {
            return Err("copy lane or operation count out of bounds".into());
        }
        if self.transfers.iter().any(|t| t.length > MAX_PAYLOAD) {
            return Err("advertised copy length out of bounds".into());
        }
        let mut ended = [false; MAX_LANES];
        let mut received = [0; MAX_LANES];
        for op in &self.ops {
            let lane = op.lane();
            if lane >= self.transfers.len() || ended[lane] {
                return Err("copy event for unknown or ended lane".into());
            }
            match op {
                Op::Fragment { data, .. } => {
                    if data.is_empty() || data.len() > MAX_WIRE - received[lane] {
                        return Err("copy fragment empty or lane wire budget exceeded".into());
                    }
                    received[lane] += data.len();
                }
                Op::Finish { .. } | Op::Reset { .. } => ended[lane] = true,
            }
        }
        if !ended[..self.transfers.len()].iter().all(|end| *end) {
            return Err("copy lane is missing a terminal event".into());
        }
        Ok(())
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        let observation = self.observe()?;
        check(self, &observation)?;
        Ok(observation)
    }

    fn observe(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        let (engine, tasks, _runtime) = super::support::test_engine(1)
            .map_err(|error| Failure::new("switchboard.startup", error))?;
        let blocking = engine.handle().blocking_work_sender();
        let slot: Arc<Mutex<Option<Result<Observation, Failure>>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&slot);
        let owned = self.clone();
        crate::test_support::run(tasks, async move {
            *sink.lock().unwrap() = Some(run(&owned, &blocking).await);
        });
        let result = slot.lock().unwrap().take().expect("copy observation slot");
        drop(engine);
        result
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.transfers.len() > 1 {
            for lane in 0..self.transfers.len() {
                let mut candidate = self.clone();
                candidate.transfers.remove(lane);
                candidate.ops.retain_mut(|op| {
                    let old = op.lane();
                    if old > lane {
                        op.set_lane(old - 1);
                    }
                    old != lane
                });
                reduced.push(candidate);
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            if let Op::Fragment { data, .. } = op {
                let mut candidate = self.clone();
                candidate.ops.remove(index);
                reduced.push(candidate);
                if data.len() > 1 {
                    let mut candidate = self.clone();
                    if let Op::Fragment { data, .. } = &mut candidate.ops[index] {
                        data.truncate(data.len() / 2);
                    }
                    reduced.push(candidate);
                }
            }
        }
        for (lane, transfer) in self.transfers.iter().enumerate() {
            if transfer.length != 0 {
                let mut candidate = self.clone();
                candidate.transfers[lane].length /= 2;
                reduced.push(candidate);
            }
        }
        reduced
    }
}

#[derive(Clone, Copy, Default)]
enum End {
    #[default]
    Open,
    Fin,
    Reset,
}

#[derive(Default)]
struct Feed<'a> {
    fragment: &'a [u8],
    end: End,
    waiting: bool,
}

struct Reader<'feed, 'wire>(&'feed Mutex<Feed<'wire>>);

impl AsyncRead for Reader<'_, '_> {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut feed = self.0.lock().unwrap();
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if !feed.fragment.is_empty() {
            let (read, rest) = feed
                .fragment
                .split_at(feed.fragment.len().min(buffer.remaining()));
            buffer.put_slice(read);
            feed.fragment = rest;
            return Poll::Ready(Ok(()));
        }
        match feed.end {
            End::Open => {
                feed.waiting = true;
                Poll::Pending
            }
            End::Fin => Poll::Ready(Ok(())),
            End::Reset => Poll::Ready(Err(io::ErrorKind::ConnectionReset.into())),
        }
    }
}

fn filesystem(error: io::Error) -> Failure {
    Failure::new("copy.fixture_io", error.to_string())
}

fn snapshot(paths: &[PathBuf]) -> Result<Vec<Option<Vec<u8>>>, Failure> {
    paths
        .iter()
        .map(|path| match fs::read(path) {
            Ok(contents) => Ok(Some(contents)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(filesystem(error)),
        })
        .collect()
}

async fn receive(
    path: &Path,
    transfer: &Transfer,
    feed: &Mutex<Feed<'_>>,
    blocking: &BlockingWorkSender,
) -> Receipt {
    let mut input = Reader(feed);
    match crate::file_copy::test_receive(
        path,
        &mut input,
        transfer.length as u64,
        transfer.require_fin,
        blocking,
    )
    .await
    {
        Ok(()) => Receipt::Published,
        Err(error) => Receipt::Rejected(format!("{error:#}")),
    }
}

async fn run(case: &Case, blocking: &BlockingWorkSender) -> Result<Observation, Failure> {
    let directory = Directory::new("cp");
    let paths: Vec<_> = (0..case.transfers.len())
        .map(|lane| directory.path().join(format!("lane-{lane}")))
        .collect();
    for (transfer, path) in case.transfers.iter().zip(&paths) {
        if transfer.replace {
            fs::write(path, PREVIOUS).map_err(filesystem)?;
        }
    }
    let feeds: Vec<_> = (0..case.transfers.len())
        .map(|_| Mutex::new(Feed::default()))
        .collect();
    let mut futures: Vec<_> = case
        .transfers
        .iter()
        .zip(&paths)
        .zip(&feeds)
        .map(|((transfer, path), feed)| Box::pin(receive(path, transfer, feed, blocking)))
        .collect();
    let mut receipts: Vec<_> = (0..case.transfers.len()).map(|_| None).collect();
    let mut destinations = Vec::with_capacity(case.ops.len());
    for op in &case.ops {
        let lane = op.lane();
        if receipts[lane].is_none() {
            let feed = &feeds[lane];
            {
                let mut feed = feed.lock().unwrap();
                feed.waiting = false;
                match op {
                    Op::Fragment { data, .. } => feed.fragment = data,
                    Op::Finish { .. } => feed.end = End::Fin,
                    Op::Reset { .. } => feed.end = End::Reset,
                }
            }
            // Yield to the script only at a read boundary or real receipt completion,
            // never on a file-open/flush/publish future's unrelated Pending.
            // The script explicitly repolls this reader after supplying its next event.
            receipts[lane] = poll_fn(|cx| match futures[lane].as_mut().poll(cx) {
                Poll::Ready(receipt) => Poll::Ready(Some(receipt)),
                Poll::Pending if feed.lock().unwrap().waiting => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            })
            .await;
        }
        destinations.push(snapshot(&paths)?);
    }
    let receipts = receipts
        .into_iter()
        .map(|receipt| receipt.ok_or_else(|| Failure::new("copy.stalled", "no terminal receipt")))
        .collect::<Result<_, _>>()?;
    let mut temporary_entries = 0;
    for entry in directory.path().read_dir().map_err(filesystem)? {
        if !paths.contains(&entry.map_err(filesystem)?.path()) {
            temporary_entries += 1;
        }
    }
    Ok(Observation {
        destinations,
        receipts,
        temporary_entries,
    })
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    if observation.destinations.len() != case.ops.len()
        || observation.receipts.len() != case.transfers.len()
        || observation
            .destinations
            .iter()
            .any(|snapshot| snapshot.len() != case.transfers.len())
    {
        return Err(Failure::new("copy.history", "incomplete copy observation"));
    }
    let mut wire = vec![Vec::new(); case.transfers.len()];
    let mut end = vec![End::Open; case.transfers.len()];
    let mut published = vec![false; case.transfers.len()];
    for (step, (op, actual)) in case.ops.iter().zip(&observation.destinations).enumerate() {
        let lane = op.lane();
        match op {
            Op::Fragment { data, .. } => wire[lane].extend_from_slice(data),
            Op::Finish { .. } => end[lane] = End::Fin,
            Op::Reset { .. } => end[lane] = End::Reset,
        }
        let transfer = &case.transfers[lane];
        let suffix = wire[lane].get(transfer.length..);
        published[lane] |= if transfer.require_fin {
            matches!(end[lane], End::Fin) && suffix == Some(DONE)
        } else {
            suffix.is_some_and(|suffix| suffix.starts_with(DONE))
        };
        for (index, transfer) in case.transfers.iter().enumerate() {
            let expected = if published[index] {
                Some(&wire[index][..transfer.length])
            } else {
                transfer.replace.then_some(PREVIOUS)
            };
            if actual[index].as_deref() != expected {
                return Err(Failure::new(
                    "copy.destination",
                    format!(
                        "event {step}, lane {index}: expected {expected:?}, got {:?}",
                        actual[index]
                    ),
                ));
            }
        }
    }
    for (lane, (expected, actual)) in published.iter().zip(&observation.receipts).enumerate() {
        if *expected != matches!(actual, Receipt::Published) {
            return Err(Failure::new(
                "copy.receipt",
                format!("lane {lane}: expected publication={expected}, got {actual:?}"),
            ));
        }
    }
    if observation.temporary_entries != 0 {
        return Err(Failure::new(
            "copy.cleanup",
            format!("{} temporary entries remain", observation.temporary_entries),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Scenario {
    Complete,
    Short,
    NoMarker,
    PartialMarker,
    WrongMarker,
    Overflow,
    AfterMarker,
    ResetPayload,
    ResetMarker,
    ResetAfterMarker,
}

impl Scenario {
    const FAULTS: [Self; 9] = [
        Self::Short,
        Self::NoMarker,
        Self::PartialMarker,
        Self::WrongMarker,
        Self::Overflow,
        Self::AfterMarker,
        Self::ResetPayload,
        Self::ResetMarker,
        Self::ResetAfterMarker,
    ];
}

fn script(lane: usize, length: usize, scenario: Scenario, random: &mut Random) -> Vec<Op> {
    let payload_len = match scenario {
        Scenario::Short | Scenario::ResetPayload => length.saturating_sub(1),
        Scenario::Overflow => length + 1,
        _ => length,
    };
    let mut ops = Vec::new();
    let mut remaining = payload_len;
    while remaining != 0 {
        // Large programs stay bounded while still forcing more than one read.
        let count = (1 + random.below(16) + usize::from(payload_len > 16) * 16).min(remaining);
        let data = (0..count).map(|_| (random.next() >> 32) as u8).collect();
        ops.push(Op::Fragment { lane, data });
        remaining -= count;
    }
    let mut marker = DONE.to_vec();
    match scenario {
        Scenario::Short | Scenario::NoMarker | Scenario::ResetPayload => marker.clear(),
        Scenario::PartialMarker | Scenario::ResetMarker => marker.truncate(3),
        Scenario::WrongMarker => marker[0] = 14,
        _ => {}
    }
    if !marker.is_empty() {
        let rest = marker.split_off(1 + random.below(marker.len() - 1));
        ops.push(Op::Fragment { lane, data: marker });
        ops.push(Op::Fragment { lane, data: rest });
    }
    if matches!(scenario, Scenario::AfterMarker) {
        ops.push(Op::Fragment {
            lane,
            data: vec![0xff],
        });
    }
    ops.push(match scenario {
        Scenario::ResetPayload | Scenario::ResetMarker | Scenario::ResetAfterMarker => {
            Op::Reset { lane }
        }
        _ => Op::Finish { lane },
    });
    ops
}

fn paired(specs: [(usize, bool, bool, Scenario); MAX_LANES], random: &mut Random) -> Case {
    let transfers: Vec<_> = specs
        .iter()
        .map(|&(length, require_fin, replace, _)| Transfer {
            length,
            require_fin,
            replace,
        })
        .collect();
    let mut lanes = specs
        .into_iter()
        .enumerate()
        .map(|(lane, (length, _, _, scenario))| script(lane, length, scenario, random).into_iter())
        .collect::<Vec<_>>();
    let mut ops = Vec::new();
    loop {
        let start = ops.len();
        for lane in &mut lanes {
            ops.extend(lane.next());
        }
        if ops.len() == start {
            break;
        }
    }
    Case { transfers, ops }
}

pub fn seeds() -> Vec<Case> {
    let mut random = Random(0x636f_7079);
    let mut cases = vec![
        paired(
            [
                (0, true, true, Scenario::Complete),
                (0, false, false, Scenario::Complete),
            ],
            &mut random,
        ),
        paired(
            [
                (MAX_PAYLOAD, true, false, Scenario::Complete),
                (MAX_PAYLOAD - 1, false, true, Scenario::Complete),
            ],
            &mut random,
        ),
    ];
    for (index, fault) in Scenario::FAULTS.into_iter().enumerate() {
        for require_fin in [true, false] {
            cases.push(paired(
                [
                    (5, require_fin, index % 2 == 0, fault),
                    (3, !require_fin, index % 2 != 0, Scenario::Complete),
                ],
                &mut random,
            ));
        }
    }
    cases
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed);
    let lengths = [0, 1, 2, 31, 255, MAX_PAYLOAD];
    (0..count)
        .map(|_| {
            let bits = random.next() >> 32;
            let length = lengths[bits as usize % lengths.len()];
            let sibling_length = lengths[(bits >> 8) as usize % lengths.len()];
            let quic = bits & (1 << 16) != 0;
            let replace = bits & (1 << 17) != 0;
            let scenario = Scenario::FAULTS[(bits >> 24) as usize % Scenario::FAULTS.len()];
            paired(
                [
                    (length, quic, replace, scenario),
                    (sibling_length, !quic, !replace, Scenario::Complete),
                ],
                &mut random,
            )
        })
        .collect()
}

#[test]
fn copy_oracle_rejects_premature_publication_and_leaked_temporary() {
    super::support::install_mint(|engine| engine.task_spawner());
    let case = seeds().remove(0);
    let mut observation = case.observe().expect("real copy history");
    check(&case, &observation).expect("uncorrupted copy history");
    observation.temporary_entries = 1;
    assert_eq!(
        check(&case, &observation).unwrap_err().invariant,
        "copy.cleanup"
    );
    observation.temporary_entries = 0;
    observation.destinations[0][0] = Some(Vec::new());
    assert_eq!(
        check(&case, &observation).unwrap_err().invariant,
        "copy.destination"
    );
}
