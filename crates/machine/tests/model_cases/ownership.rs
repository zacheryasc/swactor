//! Independent finite model; no production types, transition rules, or I/O.
use std::collections::HashMap;

const CORES: [u8; 2] = [0b0101, 0b1010];
const BACKING: u8 = 1;
const FUNDED: u8 = 2;
const LEAF: u8 = 4;
const INIT: u8 = 8;
const LAUNCH_RESOURCES: u8 = BACKING | FUNDED | LEAF;
const READY: u8 = LAUNCH_RESOURCES | INIT;
const LAST_EPOCH: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Faults {
    Prepare,
    Exec,
    Remove,
    Commit,
}

#[derive(Clone, Copy, Debug)]
struct Config {
    faults: Faults,
    ram: u8,
    workspace: u8,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Phase {
    #[default]
    Unbound,
    Pending,
    Running,
    Stopping,
    Terminal,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Setup {
    #[default]
    Intent,
    Prepare,
    Backing,
    Funded,
    Leaf,
    Handshake,
    Settled,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Cleanup {
    #[default]
    Idle,
    Intent,
    Leaf,
    Storage,
    Removed,
    Retry,
    Proof,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Exec {
    #[default]
    Idle,
    Intent,
    Child,
    Result,
    Cancel,
}

// One durable setup intent per row, two possible cleanup attempts per epoch,
// and two Exec sequences in the admitted init's session. IDs are never recycled.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
struct Row {
    phase: Phase,
    token: u8,
    cpus: u8,
    setup_epoch: u8,
    root_generation: u8,
    setup: Setup,
    inventory: u8,
    startup_failed: bool,
    cleanup: Cleanup,
    cleanup_epoch: u8,
    attempt: u8,
    exec: Exec,
    seq: u8,
}

impl Row {
    fn held(self) -> bool {
        matches!(
            self.phase,
            Phase::Pending | Phase::Running | Phase::Stopping
        )
    }

    fn workspace_mutating(self) -> bool {
        matches!(self.setup, Setup::Prepare | Setup::Backing) || self.cleanup == Cleanup::Storage
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Daemon {
    Original,
    Recovering,
    Replacement,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct State {
    rows: [Row; 2],
    epoch: u8,
    fenced: bool,
    daemon: Daemon,
    withdrawn: bool,
    commit_fault: bool,
    unresolved: bool,
}

fn initial() -> State {
    State {
        rows: [Row::default(); 2],
        epoch: 0,
        fenced: true,
        daemon: Daemon::Original,
        withdrawn: false,
        commit_fault: false,
        unresolved: false,
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Event {
    Create,
    Replay,
    Conflict,
    Reject,
    CapacityRejected,
    Unavailable,
    Withdraw,
    StartSetup,
    ReserveBacking,
    FundBacking,
    CreateLeaf,
    LaunchInit,
    PreReadyInitDied,
    RecordInitDeath,
    Ready,
    RejectSetup,
    LoseReady,
    Stop,
    RepeatStop,
    InitDied,
    CancelSetup,
    AdmitExec,
    StartExec,
    ExecExited,
    CancelExec,
    ReapExec,
    DeliverExec,
    LoseExecResult,
    RetryCleanup,
    CleanupIntent,
    StartCleanup,
    RemoveLeaf,
    RemoveStorage,
    RemoveError,
    LoseCleanupResult,
    ObserveAbsence,
    Release,
    CommitRolledBack,
    CommitReplyLost,
    MemberRestart,
    Reopen,
    DaemonRestart,
    DaemonRecovered,
    Fence,
    OldWorkspaceEffect,
    DuplicateDispatch,
    OldReply,
    LateReady,
    WrongInstanceReply,
    Stalled,
}

#[derive(Clone, Copy)]
struct Source {
    row: usize,
    epoch: u8,
    sequence: u8,
}

impl Row {
    fn source(self, row: usize, action: Event) -> Source {
        let (epoch, sequence) = match action {
            Event::StartSetup | Event::Ready => (self.setup_epoch, 1),
            Event::StartExec | Event::DeliverExec => (self.setup_epoch, self.seq),
            Event::StartCleanup | Event::ObserveAbsence => (self.cleanup_epoch, self.attempt),
            _ => unreachable!(),
        };
        Source {
            row,
            epoch,
            sequence,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Step {
    event: Event,
    row_or_token: u8,
    healthy: bool,
}

struct Moves<F> {
    state: State,
    config: Config,
    emit: F,
}

impl<F: FnMut(Step, State)> Moves<F> {
    fn send(&mut self, event: Event, index: usize, healthy: bool, next: State) {
        (self.emit)(
            Step {
                event,
                row_or_token: index.try_into().unwrap(),
                healthy,
            },
            next,
        );
    }

    fn row(&mut self, event: Event, i: usize, healthy: bool, row: Row) {
        let mut next = self.state;
        next.rows[i] = row;
        self.send(event, i, healthy, next);
    }

    fn commit(&mut self, event: Event, i: usize, healthy: bool, next: State) {
        self.send(event, i, healthy, next);
        let s = self.state;
        if self.config.faults == Faults::Commit && !s.commit_fault && s.epoch < LAST_EPOCH {
            self.send(
                Event::CommitRolledBack,
                i,
                false,
                State {
                    commit_fault: true,
                    unresolved: true,
                    ..s
                },
            );
            self.send(
                Event::CommitReplyLost,
                i,
                false,
                State {
                    commit_fault: true,
                    unresolved: true,
                    ..next
                },
            );
        }
    }

    fn commit_row(&mut self, event: Event, i: usize, healthy: bool, row: Row) {
        let mut next = self.state;
        next.rows[i] = row;
        self.commit(event, i, healthy, next);
    }

    fn creates(&mut self) {
        let s = self.state;
        if s.unresolved {
            self.send(Event::Unavailable, 0, false, s);
            return;
        }
        let held = s.rows.iter().filter(|r| r.held());
        let used_cpus = held.clone().fold(0, |mask, row| mask | row.cpus);
        let used_units = held.count();
        let eligible = if s.withdrawn { &CORES[1..] } else { &CORES[..] };
        let core = eligible.iter().copied().find(|core| core & used_cpus == 0);
        let room = used_units < usize::from(self.config.ram - u8::from(s.withdrawn))
            && used_units < usize::from(self.config.workspace);
        let vacancy = s.rows.iter().position(|r| r.phase == Phase::Unbound);
        for token in 0..3 {
            if s.rows
                .iter()
                .any(|r| r.phase != Phase::Unbound && r.token == token)
            {
                self.send(Event::Replay, usize::from(token), false, s);
                self.send(Event::Conflict, usize::from(token), false, s);
            } else {
                // A second request profile exceeds both budgets. It never binds
                // an unused token; the same token can later submit the small profile.
                self.send(Event::Reject, usize::from(token), false, s);
                if let (true, Some(cpus), Some(i)) = (s.fenced && room, core, vacancy) {
                    self.commit_row(
                        Event::Create,
                        i,
                        false,
                        Row {
                            phase: Phase::Pending,
                            token,
                            cpus,
                            setup_epoch: s.epoch,
                            root_generation: u8::from(s.withdrawn),
                            ..Row::default()
                        },
                    );
                } else {
                    self.send(Event::CapacityRejected, usize::from(token), false, s);
                }
            }
        }
    }

    // Fresh delivery and injected late/duplicate delivery use the same receiver.
    fn receive(&mut self, i: usize, action: Event, source: Source, rejected_as: Event) {
        let s = self.state;
        let r = s.rows[i];
        let expected = r.source(i, action);
        let next = if s.fenced
            && !s.unresolved
            && source.row == expected.row
            && source.epoch == s.epoch
            && source.epoch == expected.epoch
            && source.sequence == expected.sequence
        {
            match action {
                Event::StartSetup
                    if r.phase == Phase::Pending
                        && r.setup == Setup::Intent
                        && s.daemon != Daemon::Recovering =>
                {
                    Some(Row {
                        setup: Setup::Prepare,
                        ..r
                    })
                }
                Event::Ready
                    if r.phase == Phase::Pending
                        && r.setup == Setup::Handshake
                        && r.inventory == READY =>
                {
                    Some(Row {
                        setup: Setup::Settled,
                        phase: Phase::Running,
                        ..r
                    })
                }
                Event::StartExec if r.exec == Exec::Intent && r.inventory & INIT != 0 => {
                    Some(Row {
                        exec: Exec::Child,
                        ..r
                    })
                }
                Event::DeliverExec if r.exec == Exec::Result => Some(Row {
                    exec: Exec::Idle,
                    ..r
                }),
                Event::StartCleanup if r.cleanup == Cleanup::Intent => Some(Row {
                    cleanup: Cleanup::Leaf,
                    ..r
                }),
                Event::ObserveAbsence if r.cleanup == Cleanup::Removed => Some(Row {
                    cleanup: Cleanup::Proof,
                    ..r
                }),
                _ => None,
            }
        } else {
            None
        };
        match next {
            Some(next) if action == Event::Ready => {
                self.commit_row(rejected_as, i, rejected_as == action, next)
            }
            Some(next) => self.row(rejected_as, i, rejected_as == action, next),
            None => self.send(rejected_as, i, false, s),
        }
    }

    fn deliver(&mut self, i: usize, action: Event) {
        self.receive(i, action, self.state.rows[i].source(i, action), action);
    }

    fn setup(&mut self, i: usize, r: Row) {
        let s = self.state;
        let local = s.fenced && !s.unresolved && r.setup_epoch == s.epoch;
        // A workspace mutation that already passed its epoch check can finish
        // across either owner's restart. A new creator cannot pass that check.
        match r.setup {
            Setup::Prepare => self.row(
                if local {
                    Event::ReserveBacking
                } else {
                    Event::OldWorkspaceEffect
                },
                i,
                !s.unresolved,
                Row {
                    setup: Setup::Backing,
                    inventory: r.inventory | BACKING,
                    ..r
                },
            ),
            Setup::Backing => self.row(
                if local {
                    Event::FundBacking
                } else {
                    Event::OldWorkspaceEffect
                },
                i,
                !s.unresolved,
                Row {
                    setup: Setup::Funded,
                    inventory: r.inventory | FUNDED,
                    ..r
                },
            ),
            // The supervisor can see death before the owner records a failure.
            // Only init is gone; the leaf, funded backing and allocation remain.
            Setup::Handshake if r.phase == Phase::Pending && r.inventory & INIT != 0 => self.row(
                Event::PreReadyInitDied,
                i,
                false,
                Row {
                    inventory: r.inventory & !INIT,
                    ..r
                },
            ),
            _ => {}
        }
        if !local || r.setup == Setup::Settled {
            return;
        }
        if r.phase == Phase::Stopping {
            self.row(
                Event::CancelSetup,
                i,
                true,
                Row {
                    setup: Setup::Settled,
                    ..r
                },
            );
        }
        match r.setup {
            Setup::Intent if r.phase == Phase::Pending && s.daemon != Daemon::Recovering => {
                self.deliver(i, Event::StartSetup)
            }
            Setup::Funded => self.row(
                Event::CreateLeaf,
                i,
                true,
                Row {
                    setup: Setup::Leaf,
                    inventory: r.inventory | LEAF,
                    ..r
                },
            ),
            Setup::Leaf => self.row(
                Event::LaunchInit,
                i,
                true,
                Row {
                    setup: Setup::Handshake,
                    inventory: r.inventory | INIT,
                    ..r
                },
            ),
            Setup::Handshake if r.phase == Phase::Pending => {
                if r.inventory & INIT != 0 {
                    self.deliver(i, Event::Ready);
                } else {
                    self.commit_row(
                        Event::RecordInitDeath,
                        i,
                        true,
                        Row {
                            phase: Phase::Stopping,
                            startup_failed: true,
                            ..r
                        },
                    );
                }
            }
            _ => {}
        }
        if i == 0 && self.config.faults == Faults::Prepare && r.phase == Phase::Pending {
            let event = if r.setup == Setup::Handshake {
                Event::LoseReady
            } else {
                Event::RejectSetup
            };
            self.commit_row(
                event,
                i,
                false,
                Row {
                    setup: Setup::Settled,
                    phase: Phase::Stopping,
                    startup_failed: true,
                    ..r
                },
            );
        }
    }

    fn exec(&mut self, i: usize, r: Row) {
        if self.config.faults != Faults::Exec || i != 0 {
            return;
        }
        match r.exec {
            Exec::Idle if r.phase == Phase::Running && r.seq < 2 => self.row(
                Event::AdmitExec,
                i,
                false,
                Row {
                    exec: Exec::Intent,
                    seq: r.seq + 1,
                    ..r
                },
            ),
            Exec::Intent if r.inventory & INIT != 0 => self.deliver(i, Event::StartExec),
            Exec::Child => self.row(
                Event::ExecExited,
                i,
                true,
                Row {
                    exec: Exec::Result,
                    ..r
                },
            ),
            Exec::Cancel => self.row(
                Event::ReapExec,
                i,
                true,
                Row {
                    exec: Exec::Idle,
                    ..r
                },
            ),
            Exec::Result => {
                self.deliver(i, Event::DeliverExec);
                self.row(
                    Event::LoseExecResult,
                    i,
                    false,
                    Row {
                        exec: Exec::Idle,
                        ..r
                    },
                );
            }
            _ => {}
        }
        if matches!(r.exec, Exec::Child | Exec::Intent | Exec::Result) {
            self.row(
                Event::CancelExec,
                i,
                r.phase == Phase::Stopping,
                Row {
                    exec: Exec::Cancel,
                    ..r
                },
            );
        }
        if r.phase == Phase::Running {
            self.commit_row(
                Event::InitDied,
                i,
                false,
                Row {
                    phase: Phase::Stopping,
                    inventory: r.inventory & !INIT,
                    startup_failed: true,
                    ..r
                },
            );
        }
    }

    fn cleanup(&mut self, i: usize, r: Row) {
        let s = self.state;
        let local = s.fenced && !s.unresolved;
        // Like Prepare, accepted storage removal can outlive the member.
        if r.cleanup == Cleanup::Storage {
            self.row(
                if local {
                    Event::RemoveStorage
                } else {
                    Event::OldWorkspaceEffect
                },
                i,
                !s.unresolved,
                Row {
                    cleanup: Cleanup::Removed,
                    inventory: r.inventory & !(BACKING | FUNDED),
                    ..r
                },
            );
        }
        if !local || r.phase != Phase::Stopping || r.setup != Setup::Settled || r.exec != Exec::Idle
        {
            return;
        }
        match r.cleanup {
            Cleanup::Idle | Cleanup::Retry => {
                let event = if r.cleanup == Cleanup::Idle {
                    Event::CleanupIntent
                } else {
                    Event::RetryCleanup
                };
                let attempt = if r.cleanup_epoch == s.epoch {
                    r.attempt + 1
                } else {
                    1
                };
                self.commit_row(
                    event,
                    i,
                    true,
                    Row {
                        cleanup: Cleanup::Intent,
                        cleanup_epoch: s.epoch,
                        attempt,
                        ..r
                    },
                );
            }
            Cleanup::Intent => self.deliver(i, Event::StartCleanup),
            Cleanup::Leaf if s.daemon != Daemon::Recovering => self.row(
                Event::RemoveLeaf,
                i,
                true,
                Row {
                    cleanup: Cleanup::Storage,
                    inventory: r.inventory & !(LEAF | INIT),
                    ..r
                },
            ),
            Cleanup::Removed => self.deliver(i, Event::ObserveAbsence),
            Cleanup::Proof => self.commit_row(
                Event::Release,
                i,
                true,
                Row {
                    phase: Phase::Terminal,
                    ..r
                },
            ),
            Cleanup::Storage | Cleanup::Leaf => {}
        }
        if self.config.faults == Faults::Remove && i == 0 && r.attempt == 1 {
            let event = match r.cleanup {
                Cleanup::Leaf | Cleanup::Storage => Event::RemoveError,
                Cleanup::Removed => Event::LoseCleanupResult,
                _ => return,
            };
            self.commit_row(
                event,
                i,
                false,
                Row {
                    cleanup: Cleanup::Retry,
                    ..r
                },
            );
        }
    }

    fn epoch(&mut self) {
        let s = self.state;
        if s.epoch < LAST_EPOCH {
            let event = if s.unresolved {
                Event::Reopen
            } else {
                Event::MemberRestart
            };
            self.send(
                event,
                0,
                s.unresolved,
                State {
                    epoch: s.epoch + 1,
                    fenced: false,
                    unresolved: false,
                    ..s
                },
            );
        }
        if !s.fenced
            && !s.unresolved
            && s.daemon != Daemon::Recovering
            && !s.rows.iter().any(|r| r.workspace_mutating())
        {
            let mut next = State { fenced: true, ..s };
            for row in &mut next.rows {
                if row.held() {
                    row.startup_failed |= matches!(row.phase, Phase::Pending | Phase::Running);
                    row.phase = Phase::Stopping;
                    row.setup = Setup::Settled;
                    row.exec = Exec::Idle;
                    row.inventory &= !INIT;
                    row.cleanup = Cleanup::Idle;
                }
            }
            self.send(Event::Fence, 0, true, next);
        }
        if self.config.faults == Faults::Prepare
            && s.daemon == Daemon::Original
            && s.rows.iter().any(|r| r.workspace_mutating())
        {
            self.send(
                Event::DaemonRestart,
                0,
                false,
                State {
                    daemon: Daemon::Recovering,
                    ..s
                },
            );
        }
        if s.daemon == Daemon::Recovering && !s.rows.iter().any(|r| r.workspace_mutating()) {
            self.send(
                Event::DaemonRecovered,
                0,
                true,
                State {
                    daemon: Daemon::Replacement,
                    ..s
                },
            );
        }
    }

    fn all(mut self) {
        let s = self.state;
        let local = s.fenced && !s.unresolved;
        self.creates();
        self.epoch();
        if self.config.faults == Faults::Commit && local && !s.withdrawn {
            self.commit(
                Event::Withdraw,
                0,
                false,
                State {
                    withdrawn: true,
                    ..s
                },
            );
        }
        for (i, row) in s
            .rows
            .into_iter()
            .enumerate()
            .filter(|(_, r)| r.phase != Phase::Unbound)
        {
            self.setup(i, row);
            self.cleanup(i, row);
            if local && row.held() {
                self.exec(i, row);
                if row.phase != Phase::Stopping {
                    self.commit_row(
                        Event::Stop,
                        i,
                        false,
                        Row {
                            phase: Phase::Stopping,
                            ..row
                        },
                    );
                }
            }
            if matches!(row.phase, Phase::Stopping | Phase::Terminal) {
                self.send(Event::RepeatStop, i, false, s);
            }
            if row.held() {
                self.send(Event::Stalled, i, false, s);
            }
            self.noisy_delivery(i, row);
        }
    }

    fn noisy_delivery(&mut self, i: usize, r: Row) {
        let s = self.state;
        // Inject against the real receipt handler even after a slot is reused.
        for (started, action) in [
            (r.setup != Setup::Intent, Event::StartSetup),
            (r.seq > 0 && r.exec != Exec::Intent, Event::StartExec),
            (
                r.attempt > 0 && r.cleanup != Cleanup::Intent,
                Event::StartCleanup,
            ),
        ] {
            if started {
                self.receive(i, action, r.source(i, action), Event::DuplicateDispatch);
            }
        }
        if r.setup_epoch < s.epoch {
            self.receive(i, Event::Ready, r.source(i, Event::Ready), Event::OldReply);
        }
        if r.setup == Setup::Handshake
            && r.setup_epoch == s.epoch
            && (r.phase == Phase::Stopping || r.inventory & INIT == 0)
        {
            self.receive(i, Event::Ready, r.source(i, Event::Ready), Event::LateReady);
        }
        for (superseded, action) in [
            (r.seq == 2, Event::DeliverExec),
            (r.attempt == 2, Event::ObserveAbsence),
        ] {
            if superseded {
                let source = r.source(i, action);
                self.receive(
                    i,
                    action,
                    Source {
                        sequence: source.sequence - 1,
                        ..source
                    },
                    Event::OldReply,
                );
            }
        }
        if s.rows[1 - i].phase != Phase::Unbound {
            self.receive(
                i,
                Event::Ready,
                s.rows[1 - i].source(1 - i, Event::Ready),
                Event::WrongInstanceReply,
            );
        }
    }
}

impl Step {
    fn is_observation(self) -> bool {
        matches!(
            self.event,
            Event::Replay
                | Event::Conflict
                | Event::Reject
                | Event::CapacityRejected
                | Event::Unavailable
                | Event::RepeatStop
                | Event::DuplicateDispatch
                | Event::OldReply
                | Event::WrongInstanceReply
                | Event::LateReady
                | Event::Stalled
        )
    }
}

fn check(config: Config, from: State, step: Step, to: State) -> Result<(), &'static str> {
    if step.is_observation() {
        if from != to {
            return Err("I3/I5/I6: observation changed ownership");
        }
        if matches!(step.event, Event::Replay | Event::Conflict)
            && (from.unresolved
                || !from
                    .rows
                    .iter()
                    .any(|row| row.phase != Phase::Unbound && row.token == step.row_or_token))
        {
            return Err("I3: absent authoritative token binding");
        }
        // The predecessor's ownership has already been checked on entry.
        return Ok(());
    }
    if matches!(step.event, Event::PreReadyInitDied | Event::RecordInitDeath) {
        let i = usize::from(step.row_or_token);
        let old = from.rows[i];
        if old.phase != Phase::Pending || old.setup != Setup::Handshake {
            return Err("I4: pre-Ready death outside the launch/Ready interval");
        }
        let mut expected = from;
        let expected_row = &mut expected.rows[i];
        if step.event == Event::PreReadyInitDied {
            expected_row.inventory = LAUNCH_RESOURCES;
            if old.inventory != READY || to != expected {
                return Err("I5: init death lost ownership beyond the exited init");
            }
        } else {
            expected_row.phase = Phase::Stopping;
            expected_row.startup_failed = true;
            if old.inventory != LAUNCH_RESOURCES || to != expected {
                return Err(
                    "I4/I5: recording init death must order teardown without removing effects",
                );
            }
        }
    }
    let mut cpus = 0;
    let mut tokens = 0;
    for (old, new) in from.rows.into_iter().zip(to.rows) {
        if new.phase == Phase::Unbound {
            if old.phase != Phase::Unbound {
                return Err("I3: lost accepted token");
            }
            continue;
        }
        let token = 1 << new.token;
        if tokens & token != 0 {
            return Err("I3: duplicate token binding");
        }
        tokens |= token;
        if old.phase == Phase::Unbound {
            let users = from.rows.iter().filter(|row| row.held()).count() + 1;
            let reduction = usize::from(from.withdrawn);
            if !CORES.contains(&new.cpus) || (from.withdrawn && new.cpus != CORES[1]) {
                return Err("I1: granted partial or withdrawn physical core");
            }
            if users + reduction > usize::from(config.ram) || users > usize::from(config.workspace)
            {
                return Err("I2: overcommitted ordered offer");
            }
            if !from.fenced
                || from.unresolved
                || new.setup_epoch != to.epoch
                || new.setup != Setup::Intent
                || new.inventory != 0
            {
                return Err(
                    "I6: granted capacity without fence or created an effect before intent",
                );
            }
        } else if (old.token, old.cpus, old.setup_epoch, old.root_generation)
            != (new.token, new.cpus, new.setup_epoch, new.root_generation)
        {
            return Err("I2/I3: changed accepted request or allocation");
        }
        if new.held() {
            if cpus & new.cpus != 0 {
                return Err("I1: overlapping sibling allocation");
            }
            cpus |= new.cpus;
        }
        if new.phase == Phase::Running
            && (new.inventory != READY
                || old.inventory != READY
                || new.setup != Setup::Settled
                || old.phase == Phase::Stopping)
        {
            return Err("I4: unverified readiness or resurrection");
        }
        if new.phase == Phase::Terminal
            && (new.inventory != 0
                || new.exec != Exec::Idle
                || new.setup != Setup::Settled
                || new.cleanup != Cleanup::Proof)
        {
            return Err("I5: released with a resource or creator outstanding");
        }
        if old.phase == Phase::Terminal && old != new {
            return Err("I3/I5: changed terminal history");
        }
        if old.held()
            && !new.held()
            && (!from.fenced
                || from.unresolved
                || old.cleanup != Cleanup::Proof
                || old.cleanup_epoch != from.epoch)
        {
            return Err("I5/I6: released without a current absence proof");
        }
        let added = new.inventory & !old.inventory;
        if added & INIT != 0
            && (step.event != Event::LaunchInit
                || old.setup != Setup::Leaf
                || new.setup != Setup::Handshake
                || !from.fenced
                || from.unresolved
                || old.setup_epoch != from.epoch)
        {
            return Err("dispatch uniqueness/I6: init launched without a current unspent setup");
        }
        if added != 0
            && new.setup_epoch != from.epoch
            && (from.fenced || added & (LEAF | INIT) != 0 || !old.workspace_mutating())
        {
            return Err("I6: stale creator added an effect outside the pre-fence barrier");
        }
        if new.exec == Exec::Child
            && old.exec != Exec::Child
            && (old.exec != Exec::Intent
                || !from.fenced
                || from.unresolved
                || old.setup_epoch != from.epoch
                || old.seq != new.seq)
        {
            return Err("I6: started stale or unaccepted Exec");
        }
        if new.attempt > 2
            || new.seq < old.seq
            || new.seq > 2
            || (new.exec == Exec::Intent
                && old.exec != Exec::Intent
                && (old.exec != Exec::Idle
                    || old.phase != Phase::Running
                    || new.seq != old.seq + 1))
            || (new.seq > old.seq && new.exec != Exec::Intent)
        {
            return Err("dispatch uniqueness: regressed sequence or reused a live lease");
        }
        if (new.setup == Setup::Intent && old.phase != Phase::Unbound && old.setup != Setup::Intent)
            || (new.setup == Setup::Prepare && !matches!(old.setup, Setup::Prepare | Setup::Intent))
            || (old.setup == Setup::Settled && new.setup != Setup::Settled)
        {
            return Err("dispatch uniqueness: repeated setup dispatch");
        }
        if new.cleanup == Cleanup::Intent
            && old.cleanup != Cleanup::Intent
            && (!matches!(old.cleanup, Cleanup::Idle | Cleanup::Retry)
                || new.cleanup_epoch != from.epoch
                || (old.cleanup_epoch == new.cleanup_epoch && new.attempt != old.attempt + 1)
                || (old.cleanup_epoch != new.cleanup_epoch && new.attempt != 1))
        {
            return Err("dispatch uniqueness: cleanup identity reused");
        }
    }
    if step.event == Event::Fence
        && (from.rows.iter().any(|r| r.workspace_mutating())
            || to
                .rows
                .iter()
                .any(|r| matches!(r.phase, Phase::Pending | Phase::Running)))
    {
        return Err("I6: fence acknowledged before old mutation settled or left setup replayable");
    }
    Ok(())
}

fn quiescent(s: State) -> bool {
    s.fenced
        && !s.unresolved
        && s.daemon != Daemon::Recovering
        && s.rows
            .iter()
            .all(|r| !matches!(r.phase, Phase::Pending | Phase::Stopping) && r.exec == Exec::Idle)
}

#[derive(Clone, Copy)]
struct Node {
    state: State,
    parent: Option<(usize, Step)>,
}

fn trace(nodes: &[Node], mut i: usize) -> Vec<(Step, State)> {
    let mut steps = Vec::new();
    while let Some((parent, step)) = nodes[i].parent {
        steps.push((step, nodes[i].state));
        i = parent;
    }
    steps.reverse();
    steps
}

fn explore(config: Config) {
    let initial = initial();
    let mut ids = HashMap::from([(initial, 0)]);
    let mut nodes = vec![Node {
        state: initial,
        parent: None,
    }];
    let mut coverage = [None::<(Event, u64)>; Event::Stalled as usize + 1];
    let mut pair = false;
    let mut replacement = false;
    let mut busy_fence = false;
    let mut pending_dead_ready = 0;
    let mut stopping_dead_ready = 0;
    let mut stale_dead_ready = 0;
    let mut late_exec = false;
    let mut ambiguous_release = false;
    let mut wait_after_fault = false;
    let mut epoch_effects = 0;
    let mut i = 0;
    while i < nodes.len() {
        let state = nodes[i].state;
        let potential = rank(state);
        pair |= state.rows.iter().all(|r| r.held());
        replacement |= state.epoch == LAST_EPOCH && state.fenced;
        busy_fence |= !state.fenced && state.rows.iter().any(|r| r.workspace_mutating());
        let mut healthy = 0;
        Moves {
            state,
            config,
            emit: |step: Step, next| {
                if let Err(invariant) = check(config, state, step, next) {
                    panic!(
                        "{config:?} {invariant}; {:?}; {state:?} --{step:?}--> {next:?}",
                        trace(&nodes, i)
                    );
                }
                // Every healthy edge decreases a natural-valued potential; every
                // non-quiescent state must have one. This rules out even unfair
                // cycles of changing healthy actions after the last external fault.
                if step.healthy {
                    healthy += 1;
                    assert!(
                        rank(next) < potential,
                        "{config:?} {:?}; {state:?} --{step:?}--> {next:?}",
                        trace(&nodes, i)
                    );
                }
                coverage[step.event as usize]
                    .get_or_insert((step.event, 0))
                    .1 += 1;
                let row = state.rows[usize::from(step.row_or_token.min(1))];
                if row.setup == Setup::Handshake && row.inventory == LAUNCH_RESOURCES {
                    if step.event == Event::LateReady && state.fenced && !state.unresolved {
                        pending_dead_ready += u64::from(row.phase == Phase::Pending);
                        stopping_dead_ready +=
                            u64::from(row.phase == Phase::Stopping && row.startup_failed);
                    }
                    if step.event == Event::OldReply && row.phase == Phase::Pending {
                        stale_dead_ready += u64::from(row.setup_epoch < state.epoch);
                    }
                }
                late_exec |=
                    step.event == Event::OldReply && row.seq == 2 && row.exec == Exec::Result;
                ambiguous_release |= step.event == Event::CommitReplyLost
                    && state
                        .rows
                        .into_iter()
                        .zip(next.rows)
                        .any(|(a, b)| a.held() && b.phase == Phase::Terminal);
                wait_after_fault |= step.event == Event::Stalled && row.phase == Phase::Stopping;
                epoch_effects += u64::from(
                    step.event == Event::OldWorkspaceEffect && state.epoch > row.setup_epoch,
                );
                if state == next {
                    return;
                }
                let id = nodes.len();
                if *ids.entry(next).or_insert(id) == id {
                    nodes.push(Node {
                        state: next,
                        parent: Some((i, step)),
                    });
                }
            },
        }
        .all();
        assert!(
            healthy > 0 || quiescent(state),
            "{config:?}: healthy work stranded at {state:?}; {:?}",
            trace(&nodes, i)
        );
        i += 1;
    }
    assert!(replacement && busy_fence && wait_after_fault && epoch_effects > 0);
    assert_eq!(pair, config.ram.min(config.workspace) == 2);
    assert!(
        pending_dead_ready > 0 && stopping_dead_ready > 0 && stale_dead_ready > 0,
        "{config:?}: missing Ready rejection after init death: pending {pending_dead_ready}, \
         stopping {stopping_dead_ready}, old epoch {stale_dead_ready}"
    );
    let saw = |kind: Event| coverage[kind as usize].is_some();
    for kind in [
        Event::Replay,
        Event::Conflict,
        Event::Reject,
        Event::CapacityRejected,
        Event::Fence,
        Event::OldReply,
        Event::WrongInstanceReply,
        Event::DuplicateDispatch,
        Event::LateReady,
        Event::PreReadyInitDied,
        Event::RecordInitDeath,
        Event::Release,
    ] {
        assert!(saw(kind), "{config:?} did not reach {kind:?}");
    }
    match config.faults {
        Faults::Prepare => assert!(
            saw(Event::LoseReady)
                && saw(Event::RejectSetup)
                && saw(Event::DaemonRestart)
                && saw(Event::DaemonRecovered)
        ),
        Faults::Exec => assert!(late_exec && saw(Event::LoseExecResult) && saw(Event::ReapExec)),
        Faults::Remove => assert!(
            saw(Event::RemoveError) && saw(Event::LoseCleanupResult) && saw(Event::RetryCleanup)
        ),
        Faults::Commit => assert!(
            ambiguous_release
                && saw(Event::CommitRolledBack)
                && saw(Event::Reopen)
                && saw(Event::Withdraw)
                && saw(Event::Unavailable)
        ),
    }
    let edges = coverage.iter().flatten().map(|(_, n)| n).sum::<u64>();
    println!(
        "{config:?} COMPLETE: {} states, {edges} edges, {epoch_effects} old-owner effects; {:?}\n\
         Ready rejected after init death: pending {pending_dead_ready}, \
         stopping {stopping_dead_ready}, old epoch {stale_dead_ready}",
        nodes.len(),
        coverage.into_iter().flatten().collect::<Vec<_>>()
    );
}

// Lexicographic potential: resolve the store, drain old workspace mutators,
// acknowledge the fence, then finish existing lifecycle and Exec work. Idle
// time, repeated observations and fresh demand are not progress steps.
fn rank(s: State) -> (bool, u8, bool, bool, u16) {
    let mut old_workspace = 0;
    let mut local = 0;
    for r in s.rows {
        let setup = match r.setup {
            Setup::Intent => 6,
            Setup::Prepare => 5,
            Setup::Backing => 4,
            Setup::Funded => 3,
            Setup::Leaf => 2,
            Setup::Handshake => 1,
            Setup::Settled => 0,
        };
        let exec = match r.exec {
            Exec::Intent => 4,
            Exec::Child => 3,
            Exec::Result => 2,
            Exec::Cancel => 1,
            Exec::Idle => 0,
        };
        let cleanup = match r.cleanup {
            Cleanup::Idle | Cleanup::Retry => 6,
            Cleanup::Intent => 5,
            Cleanup::Leaf => 4,
            Cleanup::Storage => 3,
            Cleanup::Removed => 2,
            Cleanup::Proof => 1,
        };
        if !s.fenced || s.daemon == Daemon::Recovering {
            old_workspace += match r.setup {
                Setup::Prepare => 2,
                Setup::Backing => 1,
                _ => 0,
            } + u8::from(r.cleanup == Cleanup::Storage);
        }
        local += match r.phase {
            Phase::Pending => 16 + setup,
            Phase::Stopping => setup + exec + cleanup,
            Phase::Running => exec,
            _ => 0,
        };
    }
    (
        s.unresolved,
        old_workspace,
        s.daemon == Daemon::Recovering,
        !s.fenced,
        local,
    )
}

#[test]
fn m15_ownership_reachable_states_and_conditional_progress() {
    for config in [
        Config {
            faults: Faults::Prepare,
            ram: 2,
            workspace: 2,
        },
        Config {
            faults: Faults::Exec,
            ram: 2,
            workspace: 2,
        },
        Config {
            faults: Faults::Remove,
            ram: 1,
            workspace: 2,
        },
        Config {
            faults: Faults::Commit,
            ram: 2,
            workspace: 1,
        },
    ] {
        explore(config);
    }
}
