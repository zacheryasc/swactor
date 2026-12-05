//! Seeded machine history against the real service and a separate reference ledger.
use std::collections::BTreeSet;

use swactor_machine::model::Phase;

#[path = "history_driver.rs"]
mod driver;
#[path = "history_reference.rs"]
mod history_reference;
use history_reference::Reference;

const KEYS: usize = 8;
const CORES: [&[u32]; 2] = [&[2, 12], &[889]];
const RAM_UNIT: i64 = super::PAGE;
const WORKSPACE_UNIT: i64 = super::IMAGE;

type Key = u8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Request {
    Small,
    ExtraRam,
    ExtraDisk,
    TwoCores,
    MissingRoot,
    Invalid,
}

impl Request {
    fn units(self) -> (i64, i64, i64) {
        match self {
            Self::ExtraRam => (1, 2, 1),
            Self::ExtraDisk => (1, 1, 2),
            Self::TwoCores => (2, 1, 1),
            Self::Invalid => (0, 1, 1),
            _ => (1, 1, 1),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Quota {
    cores: u8, // indices into CORES, not a Linux CPU bitmask
    ram: i64,
    disk: i64,
}

const FULL: Quota = Quota {
    cores: 3,
    ram: 2,
    disk: 2,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Reply,
    Lost,
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setup {
    Good,
    BadLimits,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cleanup {
    Removed,
    Partial,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Offer(Quota, bool), // true: stale compare-and-set revision
    Create(Key, Request, Delivery),
    Burst(Key, Key, Key), // two ordered submissions + probe full admission queue
    Effect(Key, bool),    // storage only (false), or storage and init (true)
    AcceptWorkspace(Key), // native workspace actor took ownership, no effect yet
    OldWorkspaceEffect(Key),
    Setup(Key, Setup),
    Stop(Key, Delivery),
    Cleanup(Key, Cleanup),
    Exec(Key, Delivery),
    FinishExec(Key, bool), // false: exited, true: failed
    DropOutput(Key),
    LoseInit(Key),
    Inspect(Key),
    Restart,
    Fence,
    Late,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Ok,
    Skipped,
    Lost,
    Deadline,
    Invalid,
    Conflict,
    Busy,
    Recovering,
    Missing,
    NoRoot,
    NoCores,
    NoRam,
    NoDisk,
    NotRunning,
    Created(Key, Phase, bool),
    Phase(Phase),
    Offered(i64),
    Exec(i64),
    Status(Phase, bool, bool, bool), // exec busy, startup error, cleanup error
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Lane {
    Setup,
    Cleanup,
    Exec,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Job {
    lane: Lane,
    key: Key,
    epoch: i64,
    seq: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Native {
    storage: bool,
    leaf: bool,
    init: bool,
    exec: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Row {
    phase: Phase,
    cores: u8,
    ram: i64,
    disk: i64,
    generation: u8,
    held: u8,
    startup_error: bool,
    cleanup_error: bool,
    known: u8, // from initial setup result: 1 cgroup, 2 workspace
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    Pending,
    Ready,
    SetupFailed,
    Cancelled,
    Removed,
    CleanupFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Operation {
    job: Job,
    outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
    replies: Vec<Reply>,
    jobs: Vec<Job>,
    rows: [Option<Row>; KEYS],
    operations: Vec<Operation>,
    inventory: [Native; KEYS],
    accepted_workspace: [Option<Job>; KEYS],
    cancel: [u8; KEYS], // 1 setup cancellation, 2 Exec cancellation while holding lease
    epoch: i64,
    state_rev: i64,
    offer_rev: i64,
    fenced: bool,
}

const STEPS: usize = 128;
const HISTORIES: u64 = 1_000;
const SEED: u64 = 0x5017_b4ad_2608_1103;

// SplitMix64: record the input seed; no entropy or hash iteration chooses actions.
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (x ^ (x >> 31)) % n
    }
}

fn prefix(keys: [Key; KEYS], limit: u64, faulted: bool) -> Vec<Action> {
    use Action::*;
    use Delivery::*;
    let [a, b, c, d, e, f, g, h] = keys;
    let scarce = [
        Quota { cores: 1, ..FULL },
        Quota { ram: 1, ..FULL },
        Quota { disk: 1, ..FULL },
    ][limit as usize];
    let mut actions = vec![
        Create(h, Request::Small, Reply),
        Fence,
        Create(h, Request::Small, Reply),
        Create(h, Request::Invalid, Reply),
        Create(h, Request::MissingRoot, Reply),
        Offer(scarce, false),
        Offer(FULL, true),
        Burst(a, b, c),
        Create(a, Request::ExtraRam, Reply),
        Effect(a, true),
        Setup(a, super::history::Setup::Good),
        Exec(a, Reply),
        Exec(a, Reply),
        Inspect(a),
        Offer(Quota::default(), false),
        Create(a, Request::Small, Reply),
    ];
    if faulted {
        actions.extend([
            DropOutput(a),
            Stop(a, Lost),
            Inspect(a),
            FinishExec(a, true),
            Cleanup(a, super::history::Cleanup::Partial),
            Inspect(a),
            Stop(a, Reply),
            Cleanup(a, super::history::Cleanup::Removed),
            Offer(FULL, false),
            Create(b, Request::Small, Lost),
            Create(b, Request::Small, Reply),
            Stop(b, Lost),
            Effect(b, true),
            Setup(b, super::history::Setup::Good),
            Create(c, Request::Small, Reply),
            Effect(c, false),
            Inspect(c),
            Restart,
            Create(d, Request::Small, Reply),
            Create(b, Request::Small, Reply),
            Fence,
            Late,
            Cleanup(c, super::history::Cleanup::Removed),
            Create(d, Request::Small, Reply),
            Effect(d, true),
            Setup(d, super::history::Setup::BadLimits),
            Cleanup(b, super::history::Cleanup::Failed),
            Stop(b, Reply),
            Cleanup(b, super::history::Cleanup::Removed),
            Cleanup(d, super::history::Cleanup::Removed),
            Create(e, Request::Small, Expired),
            Create(e, Request::Small, Reply),
            Effect(e, true),
            Setup(e, super::history::Setup::Good),
            Exec(e, Lost),
            Exec(e, Reply),
        ]);
        if limit == 0 {
            actions.extend([
                Create(h, Request::Small, Reply),
                AcceptWorkspace(h),
                Restart,
                Inspect(e),
                OldWorkspaceEffect(h),
                Fence,
                Late,
                Cleanup(h, super::history::Cleanup::Removed),
            ]);
        } else {
            actions.extend([LoseInit(e), FinishExec(e, true)]);
        }
        actions.extend([
            Cleanup(e, super::history::Cleanup::Removed),
            Create(f, Request::Small, Reply),
            Effect(f, false),
            Setup(f, super::history::Setup::Failed),
            Cleanup(f, super::history::Cleanup::Removed),
            Create(g, Request::Small, Reply),
            Setup(g, super::history::Setup::Cancelled),
            Cleanup(g, super::history::Cleanup::Removed),
        ]);
    } else {
        actions.extend([
            FinishExec(a, false),
            Exec(a, Reply),
            Stop(a, Reply),
            FinishExec(a, false),
            Cleanup(a, super::history::Cleanup::Removed),
            Create(a, Request::Small, Reply),
            Offer(FULL, false),
            Burst(b, c, d),
            Effect(b, true),
            Setup(b, super::history::Setup::Good),
            Stop(c, Reply),
            Effect(c, true),
            Setup(c, super::history::Setup::Good),
            Cleanup(c, super::history::Cleanup::Removed),
        ]);
    }
    actions
}

fn random_action(random: &mut Random, model: &Reference, faulted: bool, unbiased: bool) -> Action {
    let any = random.below(KEYS as u64) as Key;
    let held = (0..KEYS as Key)
        .filter(|k| model.view.rows[usize::from(*k)].is_some_and(|row| row.held != 0));
    let among_held = held.clone().count();
    let key = if unbiased || among_held == 0 || random.below(4) == 0 {
        any
    } else {
        held.clone()
            .nth(random.below(among_held as u64) as usize)
            .unwrap()
    };
    let delivery = if faulted {
        match random.below(6) {
            0 => Delivery::Lost,
            1 => Delivery::Expired,
            _ => Delivery::Reply,
        }
    } else {
        Delivery::Reply
    };
    let code = random.below(if faulted { 32 } else { 24 });
    match code {
        0 => Action::Offer(
            Quota {
                cores: random.below(4) as u8,
                ram: random.below(3) as i64,
                disk: random.below(3) as i64,
            },
            random.below(5) == 0,
        ),
        1 => Action::Offer(FULL, false),
        2..=6 => {
            let kind = match random.below(10) {
                0 => Request::ExtraRam,
                1 => Request::ExtraDisk,
                2 => Request::TwoCores,
                3 => Request::MissingRoot,
                4 => Request::Invalid,
                _ => Request::Small,
            };
            Action::Create(if code <= 3 { any } else { key }, kind, delivery)
        }
        7 => Action::Burst(any, random.below(KEYS as u64) as Key, key),
        8 | 9 => Action::Effect(key, !faulted || random.below(3) != 0),
        10 | 11 if !faulted && !model.view.inventory[usize::from(key)].init => {
            Action::Effect(key, true)
        }
        10 | 11 => Action::Setup(key, Setup::Good),
        12..=14 => Action::Stop(key, delivery),
        15 | 16 => Action::Cleanup(key, Cleanup::Removed),
        17 | 18 => Action::Exec(key, delivery),
        19 | 20 => Action::FinishExec(key, faulted && random.below(2) == 0),
        21..=23 => Action::Inspect(key),
        24 => Action::DropOutput(key),
        25 => Action::LoseInit(key),
        26 => Action::Setup(key, Setup::Cancelled),
        27 => Action::Cleanup(key, Cleanup::Partial),
        28 => Action::Cleanup(key, Cleanup::Failed),
        29 => {
            if model.view.fenced && model.view.epoch < 3 {
                Action::Restart
            } else {
                Action::Fence
            }
        }
        30 => Action::Late,
        _ => Action::Setup(
            key,
            if random.below(2) == 0 {
                Setup::BadLimits
            } else {
                Setup::Failed
            },
        ),
    }
}

fn settle_one(model: &Reference) -> Action {
    if !model.view.fenced {
        return Action::Fence;
    }
    for k in 0..KEYS as Key {
        let i = usize::from(k);
        let Some(row) = model.view.rows[i] else {
            continue;
        };
        match row.phase {
            Phase::Terminated => {}
            Phase::Pending | Phase::Running => return Action::Stop(k, Delivery::Reply),
            Phase::ShuttingDown if model.view.inventory[i].exec => {
                return Action::FinishExec(k, false);
            }
            Phase::ShuttingDown => {
                let outstanding = model
                    .view
                    .operations
                    .iter()
                    .find(|op| op.job.key == k && op.outcome == Outcome::Pending);
                return match outstanding.map(|op| op.job.lane) {
                    Some(Lane::Setup) => Action::Setup(k, Setup::Cancelled),
                    Some(Lane::Cleanup) => Action::Cleanup(k, Cleanup::Removed),
                    Some(Lane::Exec) => unreachable!("an Exec lease isn't durable"),
                    None => Action::Stop(k, Delivery::Reply),
                };
            }
        }
    }
    Action::Inspect(0)
}

fn observe_coverage(
    before: &Observation,
    action: Action,
    after: &Observation,
    seen: &mut BTreeSet<&'static str>,
) {
    for reply in &after.replies {
        let witness = match reply {
            Reply::Created(_, _, false) => "admit",
            Reply::Created(_, _, true) => "token replay",
            Reply::Conflict if matches!(action, Action::Offer(..)) => "offer CAS conflict",
            Reply::Conflict => "token conflict",
            Reply::NoCores => "no cores",
            Reply::NoRam => "no RAM",
            Reply::NoDisk => "no disk",
            Reply::NoRoot => "catalog rejection",
            Reply::Invalid => "invalid request",
            Reply::Busy if matches!(action, Action::Burst(..)) => "queue full",
            Reply::Busy if matches!(action, Action::Exec(..)) => "exec busy",
            Reply::Exec(2..) => "next exec sequence",
            Reply::Deadline => "expired request",
            Reply::Recovering => "unfenced admission rejection",
            _ => continue,
        };
        seen.insert(witness);
    }
    for i in 0..KEYS {
        let (old, new) = (before.rows[i], after.rows[i]);
        let k = i as Key;
        match (old.map(|r| r.phase), new.map(|r| r.phase)) {
            (None, Some(Phase::Pending)) if after.replies.contains(&Reply::Lost) => {
                seen.insert("lost Create committed");
            }
            (Some(Phase::Pending), Some(Phase::Running)) => {
                seen.insert("verified Ready");
            }
            (Some(Phase::Pending), Some(Phase::ShuttingDown)) => {
                seen.insert("pending to stopping");
            }
            (Some(Phase::Running), Some(Phase::ShuttingDown)) => {
                seen.insert("running to stopping");
            }
            (Some(Phase::ShuttingDown), Some(Phase::Terminated)) => {
                seen.insert("verified release");
            }
            _ => {}
        };
        if matches!(action, Action::Effect(..))
            && !before.inventory[i].storage
            && after.inventory[i].storage
            && after.operations.iter().any(|op| {
                op.job.key == k && op.job.lane == Lane::Setup && op.outcome == Outcome::Pending
            })
        {
            seen.insert("effect before result");
        }
        if action == Action::OldWorkspaceEffect(k)
            && !before.fenced
            && !after.fenced
            && before.epoch == after.epoch
            && before.accepted_workspace[i].is_some_and(|job| {
                job.epoch < after.epoch
                    && before.operations.contains(&Operation {
                        job,
                        outcome: Outcome::Pending,
                    })
            })
            && after.accepted_workspace[i].is_none()
            && before.inventory[i] == Native::default()
            && after.inventory[i]
                == (Native {
                    storage: true,
                    ..Native::default()
                })
            && after.replies == [Reply::Ok]
            && after.jobs.is_empty()
            && before.state_rev == after.state_rev
            && before.operations == after.operations
            && old == new
            && new.is_some_and(|row| row.held != 0 && row.phase == Phase::Pending)
        {
            seen.insert("accepted old workspace effect before replacement fence");
        }
        if matches!(action, Action::Setup(key, Setup::Good) if key == k)
            && after.replies == [Reply::Ok]
            && old.is_some_and(|row| row.phase == Phase::ShuttingDown)
            && new.is_some_and(|row| row.phase == Phase::ShuttingDown)
        {
            seen.insert("late Ready cannot resurrect");
        }
        if old.zip(new).is_some_and(|(old, new)| {
            !old.cleanup_error && new.cleanup_error && old.held == new.held && new.held != 0
        }) {
            seen.insert("failed cleanup retains hold");
        }
        if old.is_some_and(|row| row.cleanup_error)
            && matches!(action, Action::Stop(..))
            && after
                .jobs
                .iter()
                .any(|job| job.key == k && job.lane == Lane::Cleanup && job.seq > 2)
        {
            seen.insert("explicit cleanup retry");
        }
        if before.cancel[i] != after.cancel[i] && after.cancel[i] == 2 && after.inventory[i].exec {
            seen.insert("cancelled exec remains owned");
        }
        if old
            .zip(new)
            .is_some_and(|(old, new)| !old.startup_error && new.startup_error)
            && matches!(action, Action::Setup(_, Setup::BadLimits))
        {
            seen.insert("bad enforcement refused");
        }
        if matches!(action, Action::Fence)
            && before.epoch > 1
            && before.inventory[i].storage
            && after.inventory[i].storage
            && after
                .jobs
                .iter()
                .any(|job| job.key == k && job.epoch == after.epoch && job.lane == Lane::Cleanup)
        {
            seen.insert("restart reclaims old effects without replay");
        }
        if action == Action::Fence
            && before.inventory[i].exec
            && !after.inventory[i].exec
            && old.is_some_and(|row| row.phase == Phase::Running)
            && after.jobs.iter().all(|job| job.lane == Lane::Cleanup)
        {
            seen.insert("running command fenced, never replayed");
        }
    }
    if action == Action::Late
        && after.replies == [Reply::Ok]
        && before.operations == after.operations
    {
        seen.insert("stale receipt after restart");
    }
}

fn campaign(faulted: bool, engine: &driver::EngineFactory) {
    use driver::Driver;
    let histories = match std::env::var("SWACTOR_MACHINE_HISTORY_CASES") {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|count| (3..=HISTORIES).contains(count))
            .expect("SWACTOR_MACHINE_HISTORY_CASES must cover all three prefixes (3–1000)"),
        Err(std::env::VarError::NotPresent) => HISTORIES,
        Err(error) => panic!("SWACTOR_MACHINE_HISTORY_CASES: {error}"),
    };
    let mut covered = BTreeSet::new();
    let mut replayed = 0;
    let mut effect_count = 0;
    for history in 0..histories {
        let seed = SEED ^ history ^ if faulted { 1 << 63 } else { 0 };
        let mut random = Random(seed);
        let start = random.below(KEYS as u64) as usize;
        let stride = (random.below(4) as usize) * 2 + 1;
        let keys = std::array::from_fn(|i| ((start + stride * i) % KEYS) as Key);
        let scripted = prefix(keys, history % 3, faulted);
        let no_bias = history % 8 == 0;
        let mut driver = Driver::new(engine);
        let mut oracle = Reference::new();
        let mut previous = driver.snapshot();
        assert_eq!(previous, oracle.view);
        let mut trace = Vec::with_capacity(STEPS);
        let mut samples = if history % 31 == 0 {
            Vec::with_capacity(STEPS)
        } else {
            Vec::new()
        };
        for step in 0..STEPS {
            let action = if step >= STEPS - 12 {
                settle_one(&oracle)
            } else {
                scripted
                    .get(step)
                    .copied()
                    .unwrap_or_else(|| random_action(&mut random, &oracle, faulted, no_bias))
            };
            trace.push(action);
            // Coverage comes from consecutive fixture/production snapshots;
            // the independent oracle must also agree at both barriers.
            let actual = driver.apply(action);
            let expected = oracle.apply(action);
            assert_eq!(
                &actual, expected,
                "faulted={faulted} seed={seed:#018x} step={step} first divergent prefix={trace:#?}"
            );
            observe_coverage(&previous, action, &actual, &mut covered);
            effect_count += actual.jobs.len();
            if history % 31 == 0 {
                samples.push(actual.clone());
            }
            previous = actual;
        }
        assert!(
            oracle.view.rows.iter().flatten().all(|row| row.held == 0),
            "healthy disposal stranded a hold: seed={seed:#018x} trace={trace:#?}"
        );
        drop(driver);
        if !samples.is_empty() {
            let mut replay = Driver::new(engine);
            for (step, (action, recorded)) in trace.iter().copied().zip(samples).enumerate() {
                assert_eq!(
                    replay.apply(action),
                    recorded,
                    "semantic replay divergence: seed={seed:#018x} step={step} trace={trace:#?}"
                );
            }
            replayed += 1;
        }
    }
    for needed in [
        "admit",
        "token replay",
        "token conflict",
        "offer CAS conflict",
        "no cores",
        "no RAM",
        "no disk",
        "catalog rejection",
        "invalid request",
        "queue full",
        "exec busy",
        "verified Ready",
        "pending to stopping",
        "running to stopping",
        "verified release",
        "effect before result",
        "late Ready cannot resurrect",
    ] {
        assert!(
            covered.contains(needed),
            "missing coverage {needed}; {covered:?}"
        );
    }
    if faulted {
        for needed in [
            "expired request",
            "unfenced admission rejection",
            "lost Create committed",
            "failed cleanup retains hold",
            "explicit cleanup retry",
            "cancelled exec remains owned",
            "bad enforcement refused",
            "accepted old workspace effect before replacement fence",
            "restart reclaims old effects without replay",
            "running command fenced, never replayed",
            "stale receipt after restart",
        ] {
            assert!(
                covered.contains(needed),
                "missing coverage {needed}; {covered:?}"
            );
        }
    } else {
        assert!(covered.contains("next exec sequence"));
    }
    println!(
        "conformance faulted={faulted} base={SEED:#018x} histories={histories} steps={STEPS} replays={replayed} native jobs={effect_count} witnessed={covered:?}"
    );
}

#[test]
fn m01_m15_seeded_strict_service_histories() {
    campaign(false, &|| {
        let (engine, clock) = driver::stepping_engine();
        let tasks = engine.task_spawner();
        (engine, clock, tasks)
    });
}

#[test]
fn m01_m15_seeded_faulted_service_histories() {
    campaign(true, &|| {
        let (engine, clock) = driver::stepping_engine();
        let tasks = engine.task_spawner();
        (engine, clock, tasks)
    });
}
