use super::*;

#[derive(Clone, Copy, Default)]
struct Live {
    setup: bool,
    init: bool,
    cleanup: bool,
    exec: bool,
    output: bool,
    next_exec: i64,
}

pub(super) struct Reference {
    pub(super) view: Observation,
    live: [Live; KEYS],
    requests: [Option<Request>; KEYS],
    quota: Quota,
    stale_receipts: bool,
}

impl Reference {
    pub(super) fn new() -> Self {
        Self {
            view: Observation {
                replies: Vec::new(),
                jobs: Vec::new(),
                rows: [None; KEYS],
                operations: Vec::new(),
                inventory: [Native::default(); KEYS],
                accepted_workspace: [None; KEYS],
                cancel: [0; KEYS],
                epoch: 1,
                state_rev: 0,
                offer_rev: 0,
                fenced: false,
            },
            live: [Live::default(); KEYS],
            requests: [None; KEYS],
            quota: Quota::default(),
            stale_receipts: false,
        }
    }

    fn commit(&mut self) {
        self.view.state_rev += 1;
    }

    fn ops(&self, k: Key) -> impl Iterator<Item = &Operation> {
        self.view
            .operations
            .iter()
            .filter(move |op| op.job.key == k)
    }

    fn pending(&self, k: Key) -> Option<Job> {
        self.ops(k)
            .find(|op| op.outcome == Outcome::Pending)
            .map(|op| op.job)
    }

    fn intent(&mut self, k: Key, lane: Lane, seq: i64) -> Job {
        let job = Job {
            lane,
            key: k,
            epoch: self.view.epoch,
            seq,
        };
        self.view.operations.push(Operation {
            job,
            outcome: Outcome::Pending,
        });
        job
    }

    fn cleanup_intent(&mut self, k: Key) {
        if self.pending(k).is_none() {
            let seq = self.ops(k).map(|op| op.job.seq).max().unwrap() + 1;
            self.intent(k, Lane::Cleanup, seq);
        }
    }

    fn settle(&mut self, k: Key, outcome: Outcome) {
        let op = self
            .view
            .operations
            .iter_mut()
            .find(|op| op.job.key == k && op.outcome == Outcome::Pending)
            .unwrap();
        op.outcome = outcome;
    }

    fn create(&mut self, k: Key, request: Request) -> Reply {
        let i = usize::from(k);
        if let Some(prior) = self.requests[i] {
            return if request == prior {
                Reply::Created(k, self.view.rows[i].unwrap().phase, true)
            } else {
                Reply::Conflict
            };
        }
        if !self.view.fenced {
            return Reply::Recovering;
        }
        if request == Request::MissingRoot {
            return Reply::NoRoot;
        }
        let (n, ram, disk) = request.units();
        let mut free = self.quota.cores;
        let mut remaining_ram = self.quota.ram;
        let mut remaining_disk = self.quota.disk;
        for row in self
            .view
            .rows
            .iter()
            .flatten()
            .filter(|row| row.phase != Phase::Terminated)
        {
            free &= !row.held;
            remaining_ram -= row.ram / RAM_UNIT;
            remaining_disk -= row.disk / WORKSPACE_UNIT;
        }
        let chosen = (0..CORES.len())
            .map(|j| 1 << j)
            .filter(|group| free & group != 0)
            .take(n as usize)
            .fold(0u8, |mask, group| mask | group);
        if i64::from(chosen.count_ones()) < n {
            return Reply::NoCores;
        }
        if ram > remaining_ram {
            return Reply::NoRam;
        }
        if disk > remaining_disk {
            return Reply::NoDisk;
        }
        self.requests[i] = Some(request);
        self.view.rows[i] = Some(Row {
            phase: Phase::Pending,
            cores: chosen,
            held: chosen,
            ram: ram * RAM_UNIT,
            disk: disk * WORKSPACE_UNIT,
            generation: self.view.epoch as u8,
            startup_error: false,
            cleanup_error: false,
            known: 0,
        });
        let job = self.intent(k, Lane::Setup, 1);
        self.view.jobs.push(job);
        self.live[i].setup = true;
        self.commit();
        Reply::Created(k, Phase::Pending, false)
    }

    fn stop(&mut self, k: Key) -> Reply {
        let i = usize::from(k);
        let Some(row) = self.view.rows[i].as_mut() else {
            return Reply::Missing;
        };
        if row.phase == Phase::Terminated {
            return Reply::Phase(Phase::Terminated);
        }
        if !self.view.fenced {
            return Reply::Recovering;
        }
        let transition = row.phase != Phase::ShuttingDown;
        row.phase = Phase::ShuttingDown;
        if self.live[i].setup {
            self.view.cancel[i] |= 1;
        }
        if self.live[i].exec {
            self.view.cancel[i] |= 2;
        }
        let retry = self.pending(k).is_none();
        if retry {
            self.cleanup_intent(k);
        }
        if transition || retry {
            self.commit();
        }
        Reply::Phase(Phase::ShuttingDown)
    }

    fn setup(&mut self, k: Key, report: Setup) -> Reply {
        let i = usize::from(k);
        if !self.live[i].setup {
            return Reply::Skipped;
        }
        self.live[i].setup = false;
        self.view.cancel[i] &= !1;
        self.view.accepted_workspace[i] = None;
        let native = self.view.inventory[i];
        let pending = self.view.rows[i].unwrap().phase == Phase::Pending;
        let (outcome, error) = match report {
            Setup::Good if native.storage && native.leaf && native.init => (Outcome::Ready, false),
            Setup::Cancelled => (Outcome::Cancelled, pending),
            _ => (Outcome::SetupFailed, true),
        };
        self.live[i].init = outcome == Outcome::Ready;
        let row = self.view.rows[i].as_mut().unwrap();
        row.known = u8::from(native.leaf) | (u8::from(native.storage) << 1);
        row.startup_error |= error;
        row.phase = if pending && outcome == Outcome::Ready {
            Phase::Running
        } else {
            Phase::ShuttingDown
        };
        let stopping = row.phase == Phase::ShuttingDown;
        self.settle(k, outcome);
        if stopping {
            self.cleanup_intent(k);
        }
        self.commit();
        Reply::Ok
    }

    fn cleanup(&mut self, k: Key, report: Cleanup) -> Reply {
        let i = usize::from(k);
        if !self.live[i].cleanup {
            return Reply::Skipped;
        }
        self.live[i].cleanup = false;
        let row = self.view.rows[i].as_mut().unwrap();
        let gone = report == Cleanup::Removed;
        if report != Cleanup::Failed {
            self.live[i].init = false;
            self.view.inventory[i].init = false;
            self.view.inventory[i].leaf = false;
        }
        if gone {
            self.view.inventory[i] = Native::default();
            row.phase = Phase::Terminated;
            row.held = 0;
        } else {
            row.cleanup_error = true;
        }
        self.settle(
            k,
            if gone {
                Outcome::Removed
            } else {
                Outcome::CleanupFailed
            },
        );
        self.commit();
        Reply::Ok
    }

    fn exec(&mut self, k: Key) -> Reply {
        let i = usize::from(k);
        let Some(row) = self.view.rows[i] else {
            return Reply::Missing;
        };
        let live = &mut self.live[i];
        if row.phase != Phase::Running || !live.init {
            return Reply::NotRunning;
        }
        if live.exec {
            return Reply::Busy;
        }
        live.exec = true;
        live.output = true;
        live.next_exec += 1;
        self.view.inventory[i].exec = true;
        self.view.jobs.push(Job {
            lane: Lane::Exec,
            key: k,
            epoch: self.view.epoch,
            seq: live.next_exec,
        });
        Reply::Exec(live.next_exec)
    }

    fn lose_init(&mut self, k: Key) -> Reply {
        let i = usize::from(k);
        if !self.live[i].init {
            return Reply::Skipped;
        }
        self.live[i].init = false;
        self.view.inventory[i].init = false;
        if self.view.rows[i].unwrap().phase == Phase::Running {
            self.view.rows[i].as_mut().unwrap().startup_error = true;
            self.stop(k);
        }
        Reply::Ok
    }

    fn restart(&mut self) -> Reply {
        self.stale_receipts |= self
            .live
            .iter()
            .any(|r| r.setup || r.init || r.cleanup || r.exec);
        self.live.fill(Live::default());
        self.view.cancel.fill(0);
        self.view.epoch += 1;
        self.view.fenced = false;
        Reply::Ok
    }

    fn fence(&mut self) -> Reply {
        if self.view.fenced {
            return Reply::Skipped;
        }
        self.view.fenced = true;
        self.view.accepted_workspace.fill(None);
        let mut reconciled = false;
        for op in &mut self.view.operations {
            if op.outcome == Outcome::Pending {
                op.outcome = if op.job.lane == Lane::Setup {
                    Outcome::Cancelled
                } else {
                    Outcome::CleanupFailed
                };
                reconciled = true;
            }
        }
        for (key, (row, resources)) in self
            .view
            .rows
            .iter_mut()
            .zip(&mut self.view.inventory)
            .enumerate()
        {
            resources.init = false;
            resources.exec = false;
            let Some(row) = row else {
                continue;
            };
            if matches!(row.phase, Phase::Pending | Phase::Running) {
                reconciled = true;
                row.phase = Phase::ShuttingDown;
                row.startup_error = true;
            }
            if row.phase == Phase::ShuttingDown {
                let k = key as Key;
                let seq = self
                    .view
                    .operations
                    .iter()
                    .filter(|op| op.job.key == k)
                    .map(|op| op.job.seq)
                    .max()
                    .unwrap()
                    + 1;
                self.view.operations.push(Operation {
                    job: Job {
                        lane: Lane::Cleanup,
                        key: k,
                        epoch: self.view.epoch,
                        seq,
                    },
                    outcome: Outcome::Pending,
                });
                self.view.state_rev += 1;
            }
        }
        if reconciled {
            self.commit();
        }
        Reply::Ok
    }

    pub(super) fn apply(&mut self, action: Action) -> &Observation {
        self.view.jobs.clear();
        self.view.replies.clear();
        let reply = match action {
            Action::Offer(_, true) => Reply::Conflict,
            Action::Offer(quota, false) => {
                self.quota = quota;
                self.view.offer_rev += 1;
                self.commit();
                Reply::Offered(self.view.offer_rev)
            }
            Action::Create(_, Request::Invalid, _) => Reply::Invalid,
            Action::Create(_, _, Delivery::Expired)
            | Action::Stop(_, Delivery::Expired)
            | Action::Exec(_, Delivery::Expired) => Reply::Deadline,
            Action::Create(k, request, delivery) => {
                let reply = self.create(k, request);
                if delivery == Delivery::Lost {
                    Reply::Lost
                } else {
                    reply
                }
            }
            Action::Burst(a, b, _) => {
                let a = self.create(a, Request::Small);
                let b = self.create(b, Request::Small);
                self.view.replies.extend([a, b]);
                Reply::Busy
            }
            Action::Effect(key, complete) if self.live[usize::from(key)].setup => {
                let i = usize::from(key);
                self.view.accepted_workspace[i] = None;
                let native = &mut self.view.inventory[i];
                native.storage = true;
                native.leaf |= complete;
                native.init |= complete;
                Reply::Ok
            }
            Action::Effect(..) => Reply::Skipped,
            Action::AcceptWorkspace(k) => {
                let i = usize::from(k);
                if self.live[i].setup
                    && !self.view.inventory[i].storage
                    && self.view.accepted_workspace[i].is_none()
                {
                    let job = self
                        .pending(k)
                        .expect("live setup must have a pending intent");
                    self.view.accepted_workspace[i] = Some(job);
                    Reply::Ok
                } else {
                    Reply::Skipped
                }
            }
            Action::OldWorkspaceEffect(k) => {
                let i = usize::from(k);
                if !self.view.fenced
                    && self.view.accepted_workspace[i]
                        .is_some_and(|job| job.epoch < self.view.epoch)
                {
                    self.view.accepted_workspace[i] = None;
                    self.view.inventory[i].storage = true;
                    Reply::Ok
                } else {
                    Reply::Skipped
                }
            }
            Action::Setup(k, report) => self.setup(k, report),
            Action::Stop(k, delivery) => {
                let reply = self.stop(k);
                if delivery == Delivery::Lost {
                    Reply::Lost
                } else {
                    reply
                }
            }
            Action::Cleanup(k, report) => self.cleanup(k, report),
            Action::Exec(_, Delivery::Lost) => Reply::Lost,
            Action::Exec(k, Delivery::Reply) => self.exec(k),
            Action::FinishExec(k, _) if self.live[usize::from(k)].exec => {
                let i = usize::from(k);
                self.live[i].exec = false;
                self.live[i].output = false;
                self.view.inventory[i].exec = false;
                self.view.cancel[i] &= !2;
                Reply::Ok
            }
            Action::FinishExec(..) => Reply::Skipped,
            Action::DropOutput(k) if self.live[usize::from(k)].output => {
                let i = usize::from(k);
                self.live[i].output = false;
                self.view.cancel[i] |= 2;
                Reply::Ok
            }
            Action::DropOutput(_) => Reply::Skipped,
            Action::LoseInit(k) => self.lose_init(k),
            Action::Inspect(k) => {
                let i = usize::from(k);
                self.view.rows[i].map_or(Reply::Missing, |row| {
                    Reply::Status(
                        row.phase,
                        self.live[i].exec,
                        row.startup_error,
                        row.cleanup_error,
                    )
                })
            }
            Action::Restart => self.restart(),
            Action::Fence => self.fence(),
            Action::Late if std::mem::take(&mut self.stale_receipts) => Reply::Ok,
            Action::Late => Reply::Skipped,
        };
        self.view.replies.push(reply);
        if self.view.fenced {
            for k in 0..KEYS as Key {
                let slot = self.live[usize::from(k)];
                if !slot.cleanup
                    && !slot.exec
                    && let Some(job) = self.pending(k)
                    && job.lane == Lane::Cleanup
                    && job.epoch == self.view.epoch
                {
                    self.live[usize::from(k)].cleanup = true;
                    self.view.jobs.push(job);
                }
            }
        }
        self.view.jobs.sort_unstable();
        self.view.operations.sort_unstable();
        &self.view
    }
}
