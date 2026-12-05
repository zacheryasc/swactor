use std::time::Duration;

use rusqlite::Connection;
use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor_engine::{Engine, SteppingBackend};
use swactor_machine::model::{CreateRequest, PlacementError, RootfsId};
use swactor_machine::protocol::init;
use swactor_machine::service::{
    CleanupReport, CleanupWork, Created, ExecEnd, ExecEvent, ExecTicket, ExecWork, FenceWork,
    InitObserver, Limits, ReadyObservation, Recovery, Reply as ServiceReply, ServiceError,
    SetupReport, SetupWork,
};
use swactor_machine::store::{
    Absence, InstanceId, Ledger, Metadata, OwnedResources, ResourceId, RootfsGeneration,
    StoreError, StoreId,
};

use super::super::super::{Fixture, metadata, private_tempdir, raw, token};
use super::super::{Harness, setup_ready, start_unfenced};
use super::{
    Action, CORES, Cleanup, Delivery, Job, KEYS, Key, Lane, Native, Observation, Operation,
    Outcome, Phase, Quota, RAM_UNIT, Reply, Request, Row, Setup, WORKSPACE_UNIT,
};

const ABSENT: InstanceId = InstanceId([0; 16]);

#[derive(Default)]
struct Workers {
    setup: Option<SetupWork>,
    cleanup: Option<CleanupWork>,
    exec: Option<ExecWork>,
    init: Option<InitObserver>,
    output: Option<ExecTicket>,
}

impl Workers {
    fn outstanding(&self) -> bool {
        self.setup.is_some() || self.cleanup.is_some() || self.exec.is_some() || self.init.is_some()
    }

    fn late(self) {
        if let Some(work) = self.setup {
            work.finish(SetupReport::Cancelled, OwnedResources::default());
        }
        if let Some(work) = self.cleanup {
            let resources = work.resources();
            work.finish(CleanupReport::Checked {
                cgroup: Absence::Verified(resources.cgroup),
                workspace: Absence::Verified(resources.workspace),
            });
        }
        if let Some(work) = self.exec {
            work.finish(ExecEnd::Exited(0));
        }
        if let Some(observer) = self.init {
            observer.lost("old init observer".into());
        }
    }
}

pub(super) type EngineFactory = dyn Fn() -> (Engine, SteppingBackend, swactor_engine::TaskSpawner);

pub(super) struct Driver<'a> {
    // Close the owner and the snapshot connection before deleting the directory.
    actor: Option<Harness>,
    engine: &'a EngineFactory,
    db: Connection,
    directory: tempfile::TempDir,
    fixture: Fixture,
    store: StoreId,
    epoch: i64,
    offer_rev: i64,
    ids: [Option<InstanceId>; KEYS],
    inventory: [Native; KEYS],
    accepted_workspace: [Option<Job>; KEYS],
    workers: [Workers; KEYS],
    old: Vec<Workers>,
    fence: Option<FenceWork>,
}

impl<'a> Driver<'a> {
    pub(super) fn new(engine: &'a EngineFactory) -> Self {
        let directory = private_tempdir();
        let ledger = Ledger::install(directory.path()).unwrap();
        let db = raw(directory.path());
        let meta = metadata(&db);
        assert_eq!(
            (meta.owner_epoch, meta.state_revision, meta.offer_revision),
            (1, 0, 0)
        );
        let empty: bool = db.query_row(
            "SELECT ram_bytes = 0 AND workspace_bytes = 0 AND cores = x'' AND pool IS NULL FROM offer",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(empty);
        let actor = start(engine, ledger, meta.owner_epoch);
        assert_eq!(*actor.service.recovery().borrow(), Recovery::AwaitingFence);
        let mut driver = Self {
            actor: Some(actor),
            engine,
            db,
            directory,
            fixture: Fixture::new(),
            store: meta.store_id,
            epoch: meta.owner_epoch,
            offer_rev: meta.offer_revision,
            ids: [None; KEYS],
            inventory: [Native::default(); KEYS],
            accepted_workspace: [None; KEYS],
            workers: std::array::from_fn(|_| Workers::default()),
            old: Vec::new(),
            fence: None,
        };
        driver.collect_fence();
        assert!(driver.fence.is_some(), "initial owner must request a fence");
        driver
    }

    fn actor(&self) -> &Harness {
        self.actor.as_ref().unwrap()
    }

    fn collect_fence(&mut self) {
        let actor = self.actor.as_mut().unwrap();
        if let Ok(work) = actor.work.fence.try_recv() {
            assert_eq!(*actor.service.recovery().borrow(), Recovery::AwaitingFence);
            assert_eq!(work.metadata().store_id, self.store);
            assert_eq!(work.metadata().owner_epoch, self.epoch);
            assert!(self.fence.replace(work).is_none());
            assert!(actor.work.fence.try_recv().is_err(), "duplicate fence work");
        }
    }

    fn id(&self, key: Key) -> InstanceId {
        self.ids[usize::from(key)].unwrap_or(ABSENT)
    }

    fn enqueue_create(&self, key: Key, request: Request) -> Result<ServiceReply<Created>, Reply> {
        let (cores, ram, disk) = request.units();
        let root = if request == Request::MissingRoot {
            "missing"
        } else {
            "test"
        };
        let request = CreateRequest::new(
            RootfsId(root.into()),
            cores.into(),
            (ram * RAM_UNIT).into(),
            (disk * WORKSPACE_UNIT).into(),
        )
        .map_err(placement_error)?;
        let actor = self.actor();
        actor
            .service
            .create(actor.budget(), token(&key.to_string()), request)
            .map_err(service_error)
    }

    /// Exercise actual transport behavior, including mutations whose reply owner
    /// has already gone away when the service drains the lane.
    fn deliver<T>(
        &self,
        reply: Result<ServiceReply<T>, Reply>,
        delivery: Delivery,
    ) -> Result<T, Reply> {
        let reply = reply?;
        let actor = self.actor();
        match delivery {
            Delivery::Reply => actor.reply(reply).map_err(service_error),
            Delivery::Lost => {
                drop(reply);
                actor.step();
                Err(Reply::Lost)
            }
            Delivery::Expired => {
                actor.clock.advance_time(Duration::from_secs(2));
                let result = actor.reply(reply);
                assert!(matches!(result, Err(ServiceError::Deadline)));
                Err(Reply::Deadline)
            }
        }
    }

    pub(super) fn apply(&mut self, action: Action) -> Observation {
        let mut created = Vec::new();
        let mut replies = Vec::new();
        let mut settle = false;
        let mut terminal = None;
        match action {
            Action::Offer(quota, stale) => {
                let actor = self.actor();
                let command = actor.service.put_offer(
                    actor.budget(),
                    self.offer_rev + i64::from(stale),
                    make_offer(&self.fixture, quota),
                );
                replies.push(normalize(
                    self.deliver(command.map_err(service_error), Delivery::Reply),
                    Reply::Offered,
                ));
            }
            Action::Create(key, request, delivery) => {
                let result = self.deliver(self.enqueue_create(key, request), delivery);
                replies.push(created_reply(&mut created, key, result));
            }
            Action::Burst(first, second, third) => {
                let a = self.enqueue_create(first, Request::Small);
                let b = self.enqueue_create(second, Request::Small);
                let c = self.enqueue_create(third, Request::Small);
                let (mut a, mut b) = (a.unwrap(), b.unwrap());
                assert!(
                    matches!(c, Err(Reply::Busy)),
                    "third request must be refused before stepping"
                );
                self.actor().step();
                for (key, reply) in [(first, &mut a), (second, &mut b)] {
                    let result = reply
                        .try_receive()
                        .expect("burst decision at barrier")
                        .map_err(service_error);
                    replies.push(created_reply(&mut created, key, result));
                }
                replies.push(Reply::Busy);
            }
            Action::Stop(key, delivery) => {
                let actor = self.actor();
                let command = actor.service.terminate(actor.budget(), self.id(key));
                replies.push(normalize(
                    self.deliver(command.map_err(service_error), delivery),
                    Reply::Phase,
                ));
            }
            Action::Inspect(key) => {
                let actor = self.actor();
                let id = self.id(key);
                let command = actor.service.describe(actor.budget(), id);
                replies.push(normalize(
                    self.deliver(command.map_err(service_error), Delivery::Reply),
                    |status| {
                        assert_eq!(status.stored.instance.id, id);
                        Reply::Status(
                            status.stored.instance.phase,
                            status.exec_busy,
                            status.stored.startup_error.is_some(),
                            status.stored.cleanup_error.is_some(),
                        )
                    },
                ));
            }
            Action::Exec(key, delivery) => {
                let actor = self.actor();
                let id = self.id(key);
                let command = actor
                    .service
                    .exec(actor.budget(), id, vec!["/bin/true".into()]);
                let result = self.deliver(command.map_err(service_error), delivery);
                let epoch = self.epoch;
                replies.push(normalize(result, |ticket| {
                    let exec = ticket.id();
                    assert_eq!((exec.instance_id, exec.owner_epoch), (id, epoch));
                    assert!(
                        self.workers[usize::from(key)]
                            .output
                            .replace(ticket)
                            .is_none()
                    );
                    Reply::Exec(exec.sequence)
                }));
            }
            Action::Effect(key, init) => {
                let i = usize::from(key);
                let applies = self.workers[i].setup.is_some();
                if applies {
                    let native = &mut self.inventory[i];
                    self.accepted_workspace[i] = None;
                    native.storage = true;
                    if init {
                        native.leaf = true;
                        native.init = true;
                    }
                }
                replies.push(applied(applies));
            }
            Action::AcceptWorkspace(key) => replies.push(applied(self.accept_workspace(key))),
            Action::OldWorkspaceEffect(key) => {
                let i = usize::from(key);
                let applies = self.fence.is_some()
                    && self.accepted_workspace[i].is_some_and(|job| job.epoch < self.epoch);
                if applies {
                    self.accepted_workspace[i] = None;
                    self.inventory[i].storage = true;
                }
                replies.push(applied(applies));
            }
            Action::Setup(key, result) => {
                settle = self.setup(key, result);
                replies.push(applied(settle));
            }
            Action::Cleanup(key, result) => {
                settle = self.cleanup(key, result);
                replies.push(applied(settle));
            }
            Action::FinishExec(key, failed) => {
                let i = usize::from(key);
                if let Some(work) = self.workers[i].exec.take() {
                    assert!(self.inventory[i].exec);
                    self.inventory[i].exec = false;
                    work.finish(exec_end(failed));
                    terminal = self.workers[i].output.take().map(|ticket| (ticket, failed));
                    settle = true;
                }
                replies.push(applied(settle));
            }
            Action::DropOutput(key) => {
                let output = self.workers[usize::from(key)].output.take();
                replies.push(applied(output.is_some()));
                drop(output);
            }
            Action::LoseInit(key) => {
                let i = usize::from(key);
                if let Some(observer) = self.workers[i].init.take() {
                    assert!(self.inventory[i].init);
                    self.inventory[i].init = false;
                    observer.lost("fixture init lost".into());
                    settle = true;
                }
                replies.push(applied(settle));
            }
            Action::Restart => {
                self.restart();
                replies.push(Reply::Ok);
            }
            Action::Fence => {
                self.collect_fence();
                if let Some(work) = self.fence.take() {
                    // The replacement proof stops old workspace actors but
                    // cannot undo an effect they already performed.
                    self.accepted_workspace.fill(None);
                    let mut positive = Vec::new();
                    for (i, native) in self.inventory.iter_mut().enumerate() {
                        native.init = false;
                        native.exec = false;
                        if native.leaf || native.storage {
                            positive.push(self.ids[i].expect("unbound native inventory"));
                        }
                    }
                    work.verified(self.store, self.epoch, positive.into_boxed_slice());
                    settle = true;
                }
                replies.push(applied(settle));
            }
            Action::Late => {
                settle = !self.old.is_empty();
                replies.push(applied(settle));
                for workers in self.old.drain(..) {
                    workers.late();
                }
            }
        }
        if settle {
            self.actor().step();
        }
        if let Some((mut ticket, failed)) = terminal {
            assert_eq!(
                ticket.try_next().unwrap(),
                Some(ExecEvent::Terminal(exec_end(failed)))
            );
            assert_eq!(ticket.try_next().unwrap(), None);
        }
        let mut snapshot = self.snapshot();
        for (key, id) in created {
            assert_eq!(
                self.id(key),
                id,
                "Create reply disagrees with persisted token binding"
            );
        }
        snapshot.jobs = self.collect_jobs(&snapshot.operations, &snapshot.rows);
        snapshot.inventory = self.inventory;
        snapshot.cancel = std::array::from_fn(|i| {
            let worker = &self.workers[i];
            let setup = worker
                .setup
                .as_ref()
                .is_some_and(|work| *work.cancellation().borrow());
            let exec = worker
                .exec
                .as_ref()
                .is_some_and(|work| *work.cancellation().borrow());
            u8::from(setup) | (u8::from(exec) << 1)
        });
        snapshot.replies = replies;
        snapshot
    }

    fn accept_workspace(&mut self, key: Key) -> bool {
        let i = usize::from(key);
        let Some(work) = &self.workers[i].setup else {
            return false;
        };
        if self.inventory[i].storage || self.accepted_workspace[i].is_some() {
            return false;
        }
        let intent = work.intent();
        assert_eq!(
            (intent.instance_id, intent.owner_epoch),
            (self.id(key), self.epoch)
        );
        self.accepted_workspace[i] = Some(Job {
            lane: Lane::Setup,
            key,
            epoch: intent.owner_epoch,
            seq: intent.sequence,
        });
        true
    }

    fn setup(&mut self, key: Key, result: Setup) -> bool {
        let i = usize::from(key);
        let Some(mut work) = self.workers[i].setup.take() else {
            return false;
        };
        self.accepted_workspace[i] = None;
        let effects = self.inventory[i];
        let resources = bindings(key, effects);
        match result {
            Setup::Good if effects.leaf && effects.init && effects.storage => {
                let observer = setup_ready(work, resources);
                assert!(self.workers[i].init.replace(observer).is_none());
            }
            Setup::Good | Setup::BadLimits => {
                let observer = effects
                    .init
                    .then(|| work.observe_init().expect("new observer"));
                let instance = work.instance();
                let evidence = ReadyObservation {
                    enforced: instance.allocation.clone(),
                    rootfs_generation: instance.rootfs_generation,
                    pid_limit: instance.pid_limit,
                    init_instance: instance.id,
                    init_version: init::VERSION,
                    limits_verified: false,
                    workspace_funded: effects.storage,
                };
                work.finish(SetupReport::Ready(evidence), resources);
                if let Some(observer) = observer {
                    // Drain setup first: dropping a live supervisor before the
                    // settlement would inject a different, earlier failure.
                    // Losing the observer says nothing about physical absence.
                    self.actor().step();
                    drop(observer);
                }
            }
            Setup::Failed => work.finish(
                SetupReport::Failed("fixture setup failed".into()),
                resources,
            ),
            Setup::Cancelled => work.finish(SetupReport::Cancelled, resources),
        }
        true
    }

    fn cleanup(&mut self, key: Key, result: Cleanup) -> bool {
        let i = usize::from(key);
        let Some(work) = self.workers[i].cleanup.take() else {
            return false;
        };
        let effects = self.inventory[i];
        assert!(
            !effects.exec,
            "cleanup dispatched while native exec is active"
        );
        let fake = bindings(key, effects);
        let known = work.resources();
        let proof = |known: Option<ResourceId>, fake: Option<ResourceId>| {
            if known.is_some() && fake.is_some() {
                assert_eq!(known, fake);
            }
            Absence::Verified(known.or(fake))
        };
        let report = match result {
            Cleanup::Removed | Cleanup::Partial => {
                let removed = result == Cleanup::Removed;
                self.inventory[i].leaf = false;
                self.inventory[i].init = false;
                self.inventory[i].storage &= !removed;
                drop(self.workers[i].init.take());
                CleanupReport::Checked {
                    cgroup: proof(known.cgroup, fake.cgroup),
                    workspace: if removed {
                        proof(known.workspace, fake.workspace)
                    } else {
                        Absence::Unknown
                    },
                }
            }
            Cleanup::Failed => CleanupReport::Failed("fixture cleanup failed".into()),
        };
        work.finish(report);
        true
    }

    fn restart(&mut self) {
        self.actor.take().unwrap().shutdown();
        drop(self.fence.take());
        for worker in &mut self.workers {
            drop(worker.output.take());
            if worker.outstanding() {
                self.old.push(std::mem::take(worker));
            }
        }
        // An already accepted workspace operation belongs to the external
        // actor, not the closing service or the retained reply handles.
        let ledger = Ledger::open(self.directory.path(), self.store).unwrap();
        self.epoch += 1;
        self.actor = Some(start(self.engine, ledger, self.epoch));
        self.collect_fence();
        assert!(self.fence.is_some(), "restart must request a new fence");
    }

    fn collect_jobs(&mut self, operations: &[Operation], rows: &[Option<Row>; KEYS]) -> Vec<Job> {
        self.collect_fence();
        let actor = self.actor.as_mut().unwrap();
        let ids = &self.ids;
        let epoch = self.epoch;
        let mut jobs = Vec::new();
        let mut record = |lane, id, owner_epoch, seq| {
            assert_eq!(owner_epoch, epoch, "stale native dispatch");
            let key = key_for(ids, id);
            let job = Job {
                lane,
                key,
                epoch: owner_epoch,
                seq,
            };
            if lane != Lane::Exec {
                assert!(
                    operations.contains(&Operation {
                        job,
                        outcome: Outcome::Pending
                    }),
                    "no matching pending durable intent for {job:?}"
                );
            }
            jobs.push(job);
            usize::from(key)
        };
        while let Ok(work) = actor.work.setup.try_recv() {
            let intent = work.intent();
            assert_eq!(work.instance().id, intent.instance_id);
            let i = record(
                Lane::Setup,
                intent.instance_id,
                intent.owner_epoch,
                intent.sequence,
            );
            assert!(
                self.workers[i].setup.replace(work).is_none(),
                "duplicate setup receipt"
            );
        }
        while let Ok(work) = actor.work.cleanup.try_recv() {
            let intent = work.intent();
            assert_eq!(work.instance().id, intent.instance_id);
            let i = record(
                Lane::Cleanup,
                intent.instance_id,
                intent.owner_epoch,
                intent.sequence,
            );
            let known = rows[i].unwrap().known;
            let expected = OwnedResources {
                cgroup: (known & 1 != 0).then(|| cgroup(i as Key)),
                workspace: (known & 2 != 0).then(|| workspace(i as Key)),
            };
            assert_eq!(
                work.resources(),
                expected,
                "cleanup lost retained identity bindings"
            );
            assert!(
                self.workers[i].cleanup.replace(work).is_none(),
                "duplicate cleanup receipt"
            );
        }
        while let Ok(work) = actor.work.exec.try_recv() {
            let id = work.id();
            let i = record(Lane::Exec, id.instance_id, id.owner_epoch, id.sequence);
            let ticket = self.workers[i]
                .output
                .as_ref()
                .expect("exec dispatched without reply owner");
            assert_eq!(ticket.id(), id);
            assert_eq!(work.argv(), ["/bin/true"]);
            assert!(!self.inventory[i].exec);
            self.inventory[i].exec = true;
            assert!(
                self.workers[i].exec.replace(work).is_none(),
                "duplicate exec receipt"
            );
        }
        for worker in &self.workers {
            if let Some(output) = &worker.output {
                assert_eq!(worker.exec.as_ref().map(ExecWork::id), Some(output.id()));
            }
        }
        // Recovery scans UUID order. Canonicalize only the dispatch list, not
        // the request replies or the dispatch sequence numbers.
        jobs.sort_unstable();
        jobs
    }

    pub(super) fn snapshot(&mut self) -> Observation {
        let Metadata {
            store_id,
            owner_epoch,
            offer_revision,
            state_revision,
        } = self
            .db
            .prepare_cached(
                "SELECT store_uuid, owner_epoch, offer_revision, state_revision FROM metadata",
            )
            .unwrap()
            .query_row([], |row| {
                Ok(Metadata {
                    store_id: StoreId::from_bytes(row.get(0)?),
                    owner_epoch: row.get(1)?,
                    offer_revision: row.get(2)?,
                    state_revision: row.get(3)?,
                })
            })
            .unwrap();
        assert_eq!((store_id, owner_epoch), (self.store, self.epoch));
        self.offer_rev = offer_revision;
        let fenced = match &*self.actor().service.recovery().borrow() {
            Recovery::AwaitingFence => false,
            Recovery::Fenced { owner_epoch: epoch } => {
                assert_eq!(*epoch, owner_epoch);
                true
            }
            Recovery::Failed(reason) => panic!("history recovery failed: {reason}"),
        };
        let mut rows = [None; KEYS];
        let mut ids = [None; KEYS];
        let mut statement = self.db.prepare_cached(
            "SELECT i.id, i.token, i.phase, i.cores, i.core_count, i.ram_bytes, i.workspace_bytes,
                    i.rootfs_generation, d.startup_error IS NOT NULL, d.cleanup_error IS NOT NULL,
                    i.rootfs_id, i.pid_limit, i.pool
             FROM instances i LEFT JOIN instance_diagnostics d ON i.id = d.instance_id",
        ).unwrap();
        let mut instances = statement.query([]).unwrap();
        while let Some(row) = instances.next().unwrap() {
            let &[digit] = text(row, 1).as_bytes() else {
                panic!("noncanonical history token");
            };
            let key = digit.checked_sub(b'0').expect("non-numeric history token");
            let i = usize::from(key);
            assert!(i < KEYS);
            let id = InstanceId(row.get(0).unwrap());
            assert_ne!(id, ABSENT);
            assert!(ids[i].replace(id).is_none());
            let cores = core_mask(blob(row, 3));
            assert!(cores != 0);
            assert_eq!(row.get::<_, u32>(4).unwrap(), cores.count_ones());
            let generation: [u8; 16] = row.get(7).unwrap();
            assert_eq!(generation, [generation[0]; 16]);
            assert_eq!(text(row, 10), "test");
            assert_eq!(row.get::<_, u32>(11).unwrap(), 67);
            let pool = blob(row, 12);
            assert_eq!(pool.get(..16), Some([23; 16].as_slice()));
            assert_eq!(pool.get(16..24), Some([255; 8].as_slice()));
            assert_eq!(pool.get(24..), Some(b"/fixture/pool".as_slice()));
            rows[i] = Some(Row {
                phase: phase(text(row, 2)),
                cores,
                ram: row.get(5).unwrap(),
                disk: row.get(6).unwrap(),
                generation: generation[0],
                held: 0,
                startup_error: row.get(8).unwrap(),
                cleanup_error: row.get(9).unwrap(),
                known: 0,
            });
        }
        for (old, new) in self.ids.iter().zip(ids) {
            if old.is_some() {
                assert_eq!(*old, new, "persisted Create binding changed or disappeared");
            }
        }
        self.ids = ids;
        self.read_holds(&mut rows);
        let operations = self.read_operations(&mut rows);
        Observation {
            replies: Vec::new(),
            jobs: Vec::new(),
            rows,
            operations,
            inventory: self.inventory,
            accepted_workspace: self.accepted_workspace,
            cancel: [0; KEYS],
            epoch: owner_epoch,
            state_rev: state_revision,
            offer_rev: offer_revision,
            fenced,
        }
    }

    fn read_holds(&self, rows: &mut [Option<Row>; KEYS]) {
        let mut cpus = [0u8; KEYS];
        let mut statement = self
            .db
            .prepare_cached("SELECT cpu, instance_id FROM held_cpus")
            .unwrap();
        let mut held = statement.query([]).unwrap();
        while let Some(row) = held.next().unwrap() {
            let i = usize::from(key_for(&self.ids, InstanceId(row.get(1).unwrap())));
            let cpu: u32 = row.get(0).unwrap();
            let bit = 1
                << match cpu {
                    2 => 0,
                    12 => 1,
                    889 => 2,
                    _ => panic!("unexpected held CPU {cpu}"),
                };
            assert_eq!(cpus[i] & bit, 0, "duplicate held CPU");
            cpus[i] |= bit;
        }
        for (row, cpus) in rows.iter_mut().zip(cpus) {
            if let Some(row) = row {
                assert!(matches!(cpus & 3, 0 | 3), "split held CPU family");
                row.held = u8::from(cpus & 3 == 3) | ((cpus >> 2) << 1);
            } else {
                assert_eq!(cpus, 0);
            }
        }
    }

    fn read_operations(&self, rows: &mut [Option<Row>; KEYS]) -> Vec<Operation> {
        let mut operations = Vec::new();
        let mut closed = [false; KEYS];
        let mut statement = self
            .db
            .prepare_cached(
                "SELECT n.instance_id, n.kind, n.owner_epoch, n.sequence, n.settled,
                    r.outcome, r.cgroup, r.workspace, r.error IS NOT NULL
             FROM native_operations n LEFT JOIN operation_results r USING(instance_id, sequence)",
            )
            .unwrap();
        let mut records = statement.query([]).unwrap();
        while let Some(record) = records.next().unwrap() {
            let key = key_for(&self.ids, InstanceId(record.get(0).unwrap()));
            let i = usize::from(key);
            let lane = match text(record, 1) {
                "setup" => Lane::Setup,
                "teardown" => Lane::Cleanup,
                other => panic!("unexpected durable lane {other}"),
            };
            let job = Job {
                key,
                lane,
                epoch: record.get(2).unwrap(),
                seq: record.get(3).unwrap(),
            };
            let settled: bool = record.get(4).unwrap();
            let outcome = match (lane, record.get_ref(5).unwrap().as_str_or_null().unwrap()) {
                (_, None) => Outcome::Pending,
                (Lane::Setup, Some("ready")) => Outcome::Ready,
                (Lane::Setup, Some("failed")) => Outcome::SetupFailed,
                (Lane::Setup, Some("cancelled")) => Outcome::Cancelled,
                (Lane::Cleanup, Some("removed")) => Outcome::Removed,
                (Lane::Cleanup, Some("failed")) => Outcome::CleanupFailed,
                (_, unexpected) => panic!("unexpected durable result {unexpected:?} for {job:?}"),
            };
            assert_eq!(settled, outcome != Outcome::Pending);
            let cgroup_id = record
                .get::<_, Option<[u8; 16]>>(6)
                .unwrap()
                .map(ResourceId);
            let workspace_id = record
                .get::<_, Option<[u8; 16]>>(7)
                .unwrap()
                .map(ResourceId);
            assert!(
                cgroup_id.is_none_or(|id| id == cgroup(key)),
                "unexpected cgroup identity"
            );
            assert!(
                workspace_id.is_none_or(|id| id == workspace(key)),
                "unexpected workspace identity"
            );
            let error: bool = record.get(8).unwrap();
            if outcome != Outcome::Cancelled {
                assert_eq!(
                    error,
                    matches!(outcome, Outcome::SetupFailed | Outcome::CleanupFailed)
                );
            }
            if lane == Lane::Setup {
                rows[i].as_mut().unwrap().known =
                    u8::from(cgroup_id.is_some()) | (u8::from(workspace_id.is_some()) << 1);
            }
            if outcome == Outcome::Removed {
                assert!(!closed[i], "duplicate successful removals");
                closed[i] = true;
            }
            operations.push(Operation { job, outcome });
        }
        for (row, closed) in rows.iter().zip(closed) {
            assert_eq!(
                row.is_some_and(|row| row.phase == Phase::Terminated),
                closed
            );
        }
        operations.sort_unstable();
        operations
    }
}

impl Drop for Driver<'_> {
    fn drop(&mut self) {
        if let Some(actor) = self.actor.take() {
            actor.shutdown();
        }
    }
}

pub(super) fn stepping_engine() -> (Engine, SteppingBackend) {
    let clock = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
    (engine, clock)
}

fn start(factory: &EngineFactory, ledger: Ledger, epoch: i64) -> Harness {
    let (engine, clock, tasks) = factory();
    let mut fixture = Fixture::new();
    fixture.roots[0].1 = RootfsGeneration([epoch as u8; 16]);
    let actor = start_unfenced(
        engine,
        clock,
        &tasks,
        ledger,
        fixture,
        Limits {
            requests: 2,
            control: 1,
            status: 1,
            instances: KEYS,
            setup: KEYS,
            cleanup: KEYS,
            exec: KEYS,
        },
    );
    actor.step();
    actor
}

fn make_offer(fixture: &Fixture, quota: Quota) -> swactor_machine::model::Offer {
    assert_eq!(quota.cores & !3, 0);
    let cores: Vec<_> = fixture.cores[..CORES.len()]
        .iter()
        .enumerate()
        .filter(|(i, _)| quota.cores & (1 << i) != 0)
        .map(|(_, core)| core.clone())
        .collect();
    fixture.offer(&cores, quota.ram * RAM_UNIT, quota.disk * WORKSPACE_UNIT)
}

fn key_for(ids: &[Option<InstanceId>; KEYS], id: InstanceId) -> Key {
    ids.iter()
        .position(|bound| *bound == Some(id))
        .expect("receipt or SQL row references an unbound instance") as Key
}

fn normalize<T>(result: Result<T, Reply>, ok: impl FnOnce(T) -> Reply) -> Reply {
    result.map_or_else(|error| error, ok)
}

fn created_reply(
    created: &mut Vec<(Key, InstanceId)>,
    key: Key,
    result: Result<Created, Reply>,
) -> Reply {
    normalize(result, |reply| {
        created.push((key, reply.instance_id));
        Reply::Created(key, reply.phase, reply.replay)
    })
}

fn applied(applies: bool) -> Reply {
    if applies { Reply::Ok } else { Reply::Skipped }
}

fn exec_end(failed: bool) -> ExecEnd {
    if failed {
        ExecEnd::Failed("fixture exec failed".into())
    } else {
        ExecEnd::Exited(0)
    }
}

fn service_error(error: ServiceError) -> Reply {
    match error {
        ServiceError::Busy => Reply::Busy,
        ServiceError::Recovering => Reply::Recovering,
        ServiceError::Deadline => Reply::Deadline,
        ServiceError::NotRunning => Reply::NotRunning,
        ServiceError::Store(StoreError::OfferConflict { .. } | StoreError::TokenConflict) => {
            Reply::Conflict
        }
        ServiceError::Store(StoreError::InstanceNotFound) => Reply::Missing,
        ServiceError::Store(StoreError::UnknownRootfs) => Reply::NoRoot,
        ServiceError::Store(StoreError::Placement(error)) => placement_error(error),
        other => panic!("unexpected history service error: {other:?}"),
    }
}

fn placement_error(error: PlacementError) -> Reply {
    match error {
        PlacementError::InvalidCoreCount => Reply::Invalid,
        PlacementError::InsufficientCores => Reply::NoCores,
        PlacementError::InsufficientRam => Reply::NoRam,
        PlacementError::InsufficientWorkspace => Reply::NoDisk,
        other => panic!("unexpected history placement error: {other:?}"),
    }
}

fn phase(value: &str) -> Phase {
    match value {
        "pending" => Phase::Pending,
        "running" => Phase::Running,
        "shutting_down" => Phase::ShuttingDown,
        "terminated" => Phase::Terminated,
        other => panic!("unexpected durable phase {other}"),
    }
}

fn cgroup(key: Key) -> ResourceId {
    ResourceId([key + 1; 16])
}

fn workspace(key: Key) -> ResourceId {
    ResourceId([key + 1 + KEYS as u8; 16])
}

fn bindings(key: Key, native: Native) -> OwnedResources {
    OwnedResources {
        cgroup: native.leaf.then(|| cgroup(key)),
        workspace: native.storage.then(|| workspace(key)),
    }
}

fn text<'a>(row: &'a rusqlite::Row<'_>, column: usize) -> &'a str {
    row.get_ref(column).unwrap().as_str().unwrap()
}

fn blob<'a>(row: &'a rusqlite::Row<'_>, column: usize) -> &'a [u8] {
    row.get_ref(column).unwrap().as_blob().unwrap()
}

// Independently recognize the exact two fixture families in the v2 core BLOB.
fn core_mask(mut blob: &[u8]) -> u8 {
    let mut mask = 0;
    while !blob.is_empty() {
        let package = u64::from_le_bytes(blob[..8].try_into().unwrap());
        let die = u64::from_le_bytes(blob[8..16].try_into().unwrap());
        let core = u32::from_le_bytes(blob[16..20].try_into().unwrap());
        let count = u32::from_le_bytes(blob[20..24].try_into().unwrap()) as usize;
        let i = match (package, die, core) {
            (u64::MAX, u64::MAX, 0) => 0,
            (5, u64::MAX, 0) => 1,
            other => panic!("unexpected core label {other:?}"),
        };
        assert_eq!(count, CORES[i].len());
        assert_eq!(mask >> i, 0, "repeated or unordered durable core");
        mask |= 1 << i;
        let (siblings, rest) = blob[24..].split_at(count * 4);
        for (cpu, expected) in siblings.chunks_exact(4).zip(CORES[i]) {
            assert_eq!(u32::from_le_bytes(cpu.try_into().unwrap()), *expected);
        }
        blob = rest;
    }
    mask
}
