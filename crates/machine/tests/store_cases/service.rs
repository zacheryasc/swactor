use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::time::Duration;

use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts};
use swactor_engine::{Engine, SteppingBackend};
use swactor_machine::model::{CreateRequest, PlacementError, RootfsId};
use swactor_machine::protocol::init;
use swactor_machine::service::{
    AdmissionPolicy, Budget, CleanupReport, EXEC_OUTPUT_SLOTS, ExecEnd, ExecEvent, ExecFrame,
    ExecStream, InitObserver, Limits, NativeWork, ReadyObservation, Reply, Service, ServiceError,
    ServiceOwner, SetupReport, SetupWork,
};
use swactor_machine::store::{Absence, InstanceId, OwnedResources, ResourceId, StoreError};

#[path = "history.rs"]
mod history;
#[path = "ordered_history.rs"]
mod ordered_history;
#[path = "recovery.rs"]
mod recovery;

use super::{
    Fixture, IMAGE, Ledger, PAGE, Phase, counts, metadata, minimal, private_tempdir, raw, token,
};

struct Harness {
    _engine: Engine,
    clock: SteppingBackend,
    runtime: Runtime,
    service: Service,
    work: NativeWork,
    owner: ServiceOwner,
}

impl Harness {
    fn step(&self) {
        drain(&self.clock, &self.runtime);
    }

    fn budget(&self) -> Budget {
        Budget::from_remaining(&self._engine.handle(), Duration::from_secs(1)).unwrap()
    }

    fn reply<T>(&self, mut reply: Reply<T>) -> Result<T, ServiceError> {
        self.step();
        reply.try_receive().expect("reply at decision barrier")
    }

    fn admit(&mut self, key: &str) -> SetupWork {
        let reply = self
            .service
            .create(self.budget(), token(key), minimal())
            .unwrap();
        let accepted = self.reply(reply).unwrap();
        assert!(!accepted.replay);
        assert_eq!(accepted.phase, Phase::Pending);
        let work = self.work.setup.try_recv().unwrap();
        assert_eq!(accepted.instance_id, work.intent().instance_id);
        work
    }

    fn shutdown(self) {
        drop(self.owner);
        drain(&self.clock, &self.runtime);
    }
}

// A joined ledger operation can produce another actor transition. Stop on an
// actual idle turn after all previously submitted blocking I/O has returned.
fn drain(clock: &SteppingBackend, runtime: &Runtime) {
    let busy_ticks = || {
        runtime
            .metrics()
            .workers
            .iter()
            .map(|w| w.busy_ticks)
            .sum::<u64>()
    };
    let mut previous = busy_ticks();
    for _ in 0..1024 {
        clock.step();
        clock.join_blocking().unwrap();
        let now = busy_ticks();
        if now == previous {
            return;
        }
        previous = now;
    }
    panic!("service did not reach an idle turn");
}

fn start(ledger: Ledger, fixture: Fixture, limits: Limits) -> Harness {
    let mut harness = start_unfenced(ledger, fixture, limits);
    harness.step();
    let fence = harness.work.fence.try_recv().unwrap();
    let meta = fence.metadata();
    fence.verified(meta.store_id, meta.owner_epoch, Box::new([]));
    harness.step();
    harness
}

fn start_unfenced(ledger: Ledger, fixture: Fixture, limits: Limits) -> Harness {
    let clock = SteppingBackend::new();
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(parts, clock.clone()).unwrap();
    let policy = AdmissionPolicy {
        capacity: fixture.host,
        rootfs: fixture.roots.into(),
        pid_limit: 67.try_into().unwrap(),
    };
    let (service, work, owner) =
        Service::start(&runtime, &engine.handle(), ledger, Some(policy), limits).unwrap();
    Harness {
        _engine: engine,
        clock,
        runtime,
        service,
        work,
        owner,
    }
}

const RESOURCES: OwnedResources = OwnedResources {
    cgroup: Some(ResourceId([13; 16])),
    workspace: Some(ResourceId([21; 16])),
};

fn setup_ready(mut work: SetupWork, resources: OwnedResources) -> InitObserver {
    let observer = work.observe_init().unwrap();
    assert!(
        work.observe_init().is_none(),
        "only one init observer for a setup identity"
    );
    let instance = work.instance();
    let evidence = ReadyObservation {
        enforced: instance.allocation.clone(),
        rootfs_generation: instance.rootfs_generation,
        pid_limit: instance.pid_limit,
        init_instance: instance.id,
        init_version: init::VERSION,
        limits_verified: true,
        workspace_funded: true,
    };
    work.finish(SetupReport::Ready(evidence), resources);
    observer
}

#[test]
fn m01_create_boundaries_preserve_ledger_and_dispatch() {
    use PlacementError::{InsufficientCores, InvalidCoreCount, InvalidRam, InvalidWorkspace};

    let page = i128::from(PAGE);
    let image = i128::from(IMAGE);
    let max = i128::from(i64::MAX);
    for (ram, workspace) in [(PAGE, IMAGE), (i64::MAX & !(PAGE - 1), i64::MAX & !4095)] {
        let directory = private_tempdir();
        let fixture = Fixture::new();
        let offer = fixture.offer(&fixture.cores[..1], ram, workspace);
        let ledger = Ledger::install(directory.path()).unwrap();
        let mut actor = start(ledger, fixture, Limits::default());
        let db = raw(directory.path());
        let assert_clean = |actor: &mut Harness, before| {
            assert_eq!(metadata(&db), before);
            assert_eq!(
                counts(&db),
                (0, 0, 0),
                "instance/token, held CPUs or operation persisted"
            );
            assert!(
                matches!(
                    actor.work.setup.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ),
                "rejected Create dispatched setup or lost its worker"
            );
        };
        let key = "boundary-create";
        let before = metadata(&db);
        let reply = actor
            .service
            .create(actor.budget(), token(key), minimal())
            .unwrap();
        assert!(matches!(
            actor.reply(reply),
            Err(ServiceError::Store(StoreError::Placement(
                InsufficientCores
            )))
        ));
        assert_clean(&mut actor, before);

        let reply = actor
            .service
            .put_offer(actor.budget(), before.offer_revision, offer)
            .unwrap();
        assert_eq!(actor.reply(reply).unwrap(), before.offer_revision + 1);
        let before = metadata(&db);
        for (cores, bytes, disk, expected, typed) in [
            (0, page, image, InvalidCoreCount, false),
            (-1, page, image, InvalidCoreCount, false),
            (max + 1, page, image, InvalidCoreCount, false),
            (1, 0, image, InvalidRam, false),
            (1, -page, image, InvalidRam, false),
            (1, max + 1, image, InvalidRam, false),
            (1, page, 0, InvalidWorkspace, false),
            (1, page, -4096, InvalidWorkspace, false),
            (1, page, max + 1, InvalidWorkspace, false),
            (1, page, image - 4096, InvalidWorkspace, false),
            (1, page, image + 1, InvalidWorkspace, false),
            (1, page, max, InvalidWorkspace, false),
            (1, page + 1, image, InvalidRam, true),
            (1, max, image, InvalidRam, true),
            (max, page, image, InsufficientCores, true),
        ] {
            let request = CreateRequest::new(RootfsId("test".into()), cores, bytes, disk);
            if typed {
                let reply = actor
                    .service
                    .create(actor.budget(), token(key), request.unwrap())
                    .unwrap();
                assert!(
                    matches!(
                        actor.reply(reply),
                        Err(ServiceError::Store(StoreError::Placement(actual))) if actual == expected
                    ),
                    "{cores} {bytes} {disk}: expected {expected:?}"
                );
            } else {
                assert_eq!(request, Err(expected), "{cores} {bytes} {disk}");
                actor.step();
            }
            assert_clean(&mut actor, before);
        }

        let valid = super::request("test", 1, ram, workspace);
        let reply = actor
            .service
            .create(actor.budget(), token(key), valid)
            .unwrap();
        let created = actor.reply(reply).unwrap();
        assert_eq!(created.phase, Phase::Pending);
        assert!(!created.replay, "a rejected Create consumed the token");
        let work = actor.work.setup.try_recv().unwrap();
        assert_eq!(work.intent().instance_id, created.instance_id);
        assert_eq!(counts(&db), (1, 2, 1));
        let durable = db.query_row(
            "SELECT token, phase, core_count, ram_bytes, workspace_bytes FROM instances WHERE id = ?1",
            [created.instance_id.0.as_slice()],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?, r.get::<_, i64>(4)?)),
        ).unwrap();
        assert_eq!(durable, (key.into(), "pending".into(), 1, ram, workspace));
        assert_eq!(work.instance().allocation.ram().get(), ram);
        assert_eq!(work.instance().allocation.workspace().get(), workspace);
        assert_eq!(metadata(&db).offer_revision, before.offer_revision);
        assert_eq!(metadata(&db).state_revision, before.state_revision + 1);
        assert!(matches!(
            actor.work.setup.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        println!(
            "M01: 16 rejections preserved metadata, token, held CPUs and dispatch; exact fit RAM={ram} workspace={workspace} committed one setup"
        );
        actor.shutdown();
    }
}

#[test]
fn m03_exact_fit_and_overage_with_pending_and_failed_cleanup() {
    use PlacementError::{InsufficientCores, InsufficientRam, InsufficientWorkspace};

    for (profile, ram_offer, ram_ceiling, disk_offer, disk_admin, disk_fs) in [
        ("offer clamps", 5, 9, 4, 9, 9),
        ("host RAM and workspace administration", 9, 5, 9, 4, 9),
        ("host RAM and workspace filesystem", 9, 5, 9, 9, 4),
    ] {
        let directory = private_tempdir();
        let mut fixture = Fixture::new();
        fixture.host.ram_ceiling = super::bytes(ram_ceiling * PAGE);
        fixture.host.workspace.administrative_limit = super::bytes(disk_admin * IMAGE);
        fixture.host.workspace.filesystem_ceiling = super::bytes(disk_fs * IMAGE);
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(
                0,
                &fixture.offer(&fixture.cores, ram_offer * PAGE, disk_offer * IMAGE),
            )
            .unwrap();
        let mut actor = start(ledger, fixture, Limits::default());
        let submit = |actor: &Harness, key, cores, ram, disk| {
            let request = super::request("test", cores, ram, disk);
            actor.reply(
                actor
                    .service
                    .create(actor.budget(), token(key), request)
                    .unwrap(),
            )
        };
        let pending = actor.admit("pending");
        let failed = submit(&actor, "failed", 1, 2 * PAGE, 2 * IMAGE).unwrap();
        let setup = actor.work.setup.try_recv().unwrap();
        assert_eq!(setup.intent().instance_id, failed.instance_id);
        setup.finish(SetupReport::Failed("partial setup".into()), RESOURCES);
        actor.step();
        let cleanup = actor.work.cleanup.try_recv().unwrap();
        assert_eq!(cleanup.intent().instance_id, failed.instance_id);
        assert_eq!(cleanup.resources(), RESOURCES);
        const CLEANUP_ERROR: &str = "fixture cleanup failed";
        cleanup.finish(CleanupReport::Failed(CLEANUP_ERROR.into()));
        actor.step();

        let db = raw(directory.path());
        let hold =
            |id: InstanceId| {
                db.prepare(
                "SELECT i.token, i.phase, i.ram_bytes, i.workspace_bytes, d.cleanup_error, h.cpu
                 FROM instances i JOIN held_cpus h ON h.instance_id = i.id
                 LEFT JOIN instance_diagnostics d ON d.instance_id = i.id
                 WHERE i.id = ?1 ORDER BY h.cpu",
            )
            .unwrap()
            .query_map([id.0.as_slice()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, u32>(5)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            };
        let assert_original_holds = || {
            assert_eq!(
                hold(pending.intent().instance_id),
                [2, 12].map(|cpu| ("pending".into(), "pending".into(), PAGE, IMAGE, None, cpu)),
                "{profile}"
            );
            assert_eq!(
                hold(failed.instance_id),
                [(
                    "failed".into(),
                    "shutting_down".into(),
                    2 * PAGE,
                    2 * IMAGE,
                    Some(CLEANUP_ERROR.into()),
                    889
                )],
                "{profile}"
            );
        };
        let before = metadata(&db);
        for (cores, ram, disk, expected) in [
            (2, 2 * PAGE, IMAGE, InsufficientCores),
            (1, 3 * PAGE, IMAGE, InsufficientRam),
            (1, 2 * PAGE, IMAGE + 4096, InsufficientWorkspace),
        ] {
            assert!(
                matches!(
                    submit(&actor, "fit", cores, ram, disk),
                    Err(ServiceError::Store(StoreError::Placement(actual))) if actual == expected
                ),
                "{profile}: expected {expected:?}"
            );
            assert_eq!(metadata(&db), before, "{profile}");
            assert_eq!(counts(&db), (2, 3, 3), "{profile}");
            assert_original_holds();
            assert!(
                matches!(
                    actor.work.setup.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ),
                "{profile}: rejected placement dispatched setup or lost the receiver"
            );
        }

        let exact = submit(&actor, "fit", 1, 2 * PAGE, IMAGE).unwrap();
        assert!(!exact.replay, "{profile}: rejection bound the token");
        let setup = actor.work.setup.try_recv().unwrap();
        assert_eq!(setup.intent().instance_id, exact.instance_id, "{profile}");
        assert_eq!(
            hold(exact.instance_id),
            [41, u32::MAX].map(|cpu| ("fit".into(), "pending".into(), 2 * PAGE, IMAGE, None, cpu)),
            "{profile}"
        );
        assert_original_holds();
        assert_eq!(counts(&db), (3, 5, 4), "{profile}");
        assert_eq!(
            metadata(&db).state_revision,
            before.state_revision + 1,
            "{profile}"
        );
        assert!(
            matches!(
                actor.work.setup.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "{profile}: exact fit dispatched more than once or lost the receiver"
        );
        println!(
            "M03 {profile}: three distinct overages rejected without durable or dispatch changes; exact fit charged one whole core, {} RAM bytes, {IMAGE} workspace bytes",
            2 * PAGE
        );
        actor.shutdown();
    }
}

#[test]
fn m13_all_reserved_capacity_held_refuses_admission_without_a_row_and_keeps_control() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 4 * PAGE, 4 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            requests: 2,
            control: 1,
            status: 1,
            instances: 4,
            setup: 1,
            cleanup: 1,
            exec: 1,
        },
    );
    let service = actor.service.clone();
    let db = raw(directory.path());

    // Two Running instances, then occupy the Exec and cleanup lanes.
    let exec_work = actor.admit("lane-exec");
    let exec_id = exec_work.intent().instance_id;
    let _exec_init = setup_ready(exec_work, RESOURCES);
    actor.step();
    let cleanup_work = actor.admit("lane-cleanup");
    let cleanup_id = cleanup_work.intent().instance_id;
    let _cleanup_init = setup_ready(cleanup_work, RESOURCES);
    actor.step();
    let ticket = actor
        .reply(
            service
                .exec(actor.budget(), exec_id, vec![OsString::from("/bin/true")])
                .unwrap(),
        )
        .unwrap();
    let running_exec = actor.work.exec.try_recv().unwrap();
    assert_eq!(running_exec.id().instance_id, exec_id);
    // The output owner is lost before settlement: the lease and its reserved
    // completion slot stay charged until the worker reports.
    drop(ticket);
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), cleanup_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    let held_cleanup = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(held_cleanup.intent().instance_id, cleanup_id);

    // Fill the remaining setup slot; all reserved completion capacity is now
    // held by setup, cleanup and Exec work that has not settled.
    let setup_one = actor.admit("lane-setup-one");
    let one_id = setup_one.intent().instance_id;
    let before = metadata(&db);
    let held_before = counts(&db);
    assert_eq!(held_before.0, 3);

    // Admission is refused for reserved capacity, not for placement, and the
    // refusal writes nothing.
    assert!(
        matches!(
            actor.reply(
                service
                    .create(actor.budget(), token("refused"), minimal())
                    .unwrap()
            ),
            Err(ServiceError::Busy)
        ),
        "all reserved lanes held must refuse new admission"
    );
    assert!(matches!(
        actor.reply(
            service
                .create(actor.budget(), token("refused-too"), minimal())
                .unwrap()
        ),
        Err(ServiceError::Busy)
    ));
    assert_eq!(metadata(&db), before);
    assert_eq!(counts(&db), held_before);
    let tokens: i64 = db
        .query_row(
            "SELECT count(*) FROM instances WHERE token IN ('refused', 'refused-too')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tokens, 0, "a refused Create bound its token");

    // Control and status remain usable: Terminate commits against the held
    // instance, a repeated Terminate joins it without a second intent, and the
    // Exec lane reports busy rather than wedged.
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), one_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), one_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    assert!(
        actor.work.cleanup.try_recv().is_err(),
        "repeated Terminate multiplied cleanup"
    );
    let status = actor
        .reply(service.describe(actor.budget(), exec_id).unwrap())
        .unwrap();
    assert!(
        status.exec_busy,
        "the lost output owner must keep the lease charged"
    );
    assert!(matches!(
        actor.reply(
            service
                .exec(actor.budget(), exec_id, vec![OsString::from("/bin/true")])
                .unwrap()
        ),
        Err(ServiceError::Busy)
    ));

    // A wall-clock jump is only a large monotonic advance here; it must not
    // release held work, reset a decision, or invent absence.
    let before_jump = metadata(&db);
    actor.clock.advance_time(Duration::from_secs(6 * 60 * 60));
    actor.step();
    assert_eq!(metadata(&db), before_jump);
    assert_eq!(counts(&db), held_before);
    assert_eq!(
        actor
            .reply(service.describe(actor.budget(), cleanup_id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::ShuttingDown
    );
    assert!(actor.work.cleanup.try_recv().is_err());
    assert!(matches!(
        actor.reply(
            service
                .create(actor.budget(), token("refused-late"), minimal())
                .unwrap()
        ),
        Err(ServiceError::Busy)
    ));

    // Coalesced completion wakeups: the owner's previous wake was consumed by
    // an empty drain; the completion's own notify must admit the next lease
    // without disturbing the other holds.
    let idle = actor
        .reply(service.describe(actor.budget(), exec_id).unwrap())
        .unwrap();
    assert!(idle.exec_busy);
    running_exec.finish(ExecEnd::Cancelled);
    actor.step();
    let settled = actor
        .reply(service.describe(actor.budget(), exec_id).unwrap())
        .unwrap();
    assert!(!settled.exec_busy);
    let retry = actor
        .reply(
            service
                .exec(actor.budget(), exec_id, vec![OsString::from("/bin/true")])
                .unwrap(),
        )
        .unwrap();
    let retry_work = actor.work.exec.try_recv().unwrap();
    assert_eq!(retry_work.id(), retry.id());
    retry_work.finish(ExecEnd::Exited(0));
    actor.step();

    // Settlement restores capacity one lane at a time; nothing is released
    // before its own verified result.
    held_cleanup.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    actor.step();
    assert!(
        actor
            .reply(
                service
                    .create(actor.budget(), token("after-cleanup"), minimal())
                    .unwrap()
            )
            .is_err(),
        "setup lanes still exhaust capacity"
    );

    setup_one.finish(SetupReport::Cancelled, OwnedResources::default());
    actor.step();
    let first_cleanup = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(first_cleanup.intent().instance_id, one_id);
    first_cleanup.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(None),
        workspace: Absence::Verified(None),
    });
    actor.step();

    let admitted = actor.admit("after-settlement");
    let admitted_id = admitted.intent().instance_id;
    setup_ready(admitted, RESOURCES);
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), exec_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), admitted_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    actor.step();
    for _ in 0..2 {
        let work = actor.work.cleanup.try_recv().unwrap();
        work.finish(CleanupReport::Checked {
            cgroup: Absence::Verified(RESOURCES.cgroup),
            workspace: Absence::Verified(RESOURCES.workspace),
        });
        actor.step();
    }
    println!(
        "M13 reserved lanes: refusal without a row, control/status live, 6h jump kept work held, coalesced completion woke the owner; final counts {:?}",
        counts(&db)
    );
    actor.shutdown();
    assert_eq!(counts(&raw(directory.path())), (4, 0, 8));
}

#[test]
fn m10_rejected_release_receipt_frees_the_lane_and_allows_explicit_retry() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            cleanup: 1,
            ..Limits::default()
        },
    );
    let service = actor.service.clone();
    let db = raw(directory.path());
    let target = actor.admit("release-target");
    let target_id = target.intent().instance_id;
    let _target_init = setup_ready(target, RESOURCES);
    actor.step();
    let sibling = actor.admit("release-sibling");
    let sibling_id = sibling.intent().instance_id;
    let _sibling_init = setup_ready(sibling, RESOURCES);
    actor.step();
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), target_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    let first = actor.work.cleanup.try_recv().unwrap();
    let durable = first.intent();
    let first_attempt = first.attempt();
    assert_eq!(durable.instance_id, target_id);
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), sibling_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    assert!(
        actor.work.cleanup.try_recv().is_err(),
        "one cleanup slot must be fully occupied"
    );

    // Reject only the target's release DELETE. The receipt itself is discarded
    // and the whole transaction rolls back, so the CPU stays charged.
    db.execute_batch(&format!(
        "CREATE TRIGGER fixture_reject_release BEFORE DELETE ON held_cpus
         WHEN OLD.instance_id = X'{:032x}'
         BEGIN SELECT RAISE(ABORT, 'fixture release fault'); END;",
        u128::from_be_bytes(target_id.0),
    ))
    .unwrap();
    let before = metadata(&db);
    let charged = counts(&db).1;
    assert!(charged >= 2);
    first.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    actor.step();
    assert_eq!(
        metadata(&db),
        before,
        "a rejected receipt must not change durable state"
    );
    assert_eq!(
        counts(&db).1,
        charged,
        "the rejected release must keep both allocations charged"
    );
    let held = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert_eq!(held.stored.instance.phase, Phase::ShuttingDown);
    assert!(
        held.receipt_retryable && !held.worker_lost,
        "settled work is retryable, not lost"
    );
    assert_eq!(held.stored.cleanup_error, None);

    // The single lane is free again, so the sibling's pending cleanup runs
    // without another request; the target is not retried automatically. The
    // sibling keeps the lane occupied for the queued-retry schedule.
    let second = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(second.intent().instance_id, sibling_id);
    assert!(actor.work.cleanup.try_recv().is_err());

    // A queued retry must also reject a duplicated receipt from the rejected
    // attempt: nothing may settle while the retry waits for a free lane.
    for _ in 0..3 {
        assert_eq!(
            actor
                .reply(service.terminate(actor.budget(), target_id).unwrap())
                .unwrap(),
            Phase::ShuttingDown
        );
    }
    let queued = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert!(!queued.receipt_retryable, "a queued retry owns the intent");
    assert!(
        matches!(
            actor.work.cleanup.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the queued retry must wait for the occupied lane"
    );
    #[cfg(feature = "fixture")]
    {
        let queued = metadata(&db);
        service
            .fixture_send_cleanup(
                durable,
                CleanupReport::Checked {
                    cgroup: Absence::Verified(RESOURCES.cgroup),
                    workspace: Absence::Verified(RESOURCES.workspace),
                },
                first_attempt,
            )
            .unwrap();
        actor.step();
        assert_eq!(
            metadata(&db),
            queued,
            "a queued-retry duplicate must not rewrite the ledger"
        );
        assert_eq!(
            counts(&db).1,
            charged,
            "a queued-retry duplicate must not release the CPU"
        );
        let held = actor
            .reply(service.describe(actor.budget(), target_id).unwrap())
            .unwrap();
        assert_eq!(held.stored.instance.phase, Phase::ShuttingDown);
        // The original token must still replay the nonterminal instance.
        let replay = actor
            .reply(
                service
                    .create(actor.budget(), token("release-target"), minimal())
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(
            (replay.instance_id, replay.phase, replay.replay),
            (target_id, Phase::ShuttingDown, true)
        );
        assert!(
            matches!(
                actor.work.cleanup.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "no lease may be dispatched for a queued retry"
        );
    }

    // Releasing the sibling frees the lane; the queued retry dispatches once.
    second.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    actor.step();
    let after_sibling = counts(&db).1;
    assert!(
        after_sibling < charged && after_sibling > 0,
        "the sibling released its own allocation"
    );
    let dispatched = metadata(&db);
    let retry = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(
        retry.intent(),
        durable,
        "the retry must reuse the durable intent"
    );
    assert_ne!(
        retry.attempt(),
        first_attempt,
        "a retry must be a distinct dispatch"
    );
    let active = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert!(!active.receipt_retryable, "an active retry owns the intent");
    assert!(
        matches!(
            actor.work.cleanup.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the queued retry must dispatch once"
    );
    assert_eq!(
        metadata(&db),
        dispatched,
        "a re-dispatch must not bump the revision"
    );

    // A duplicated receipt from the superseded attempt must not settle the
    // active retry worker, free its permit, or admit a third attempt.
    #[cfg(feature = "fixture")]
    {
        service
            .fixture_send_cleanup(
                durable,
                CleanupReport::Checked {
                    cgroup: Absence::Verified(RESOURCES.cgroup),
                    workspace: Absence::Verified(RESOURCES.workspace),
                },
                first_attempt,
            )
            .unwrap();
        actor.step();
        assert_eq!(
            metadata(&db),
            dispatched,
            "a stale receipt must not rewrite the ledger"
        );
        assert_eq!(
            counts(&db).1,
            after_sibling,
            "a stale receipt must not release the CPU"
        );
        let still = actor
            .reply(service.describe(actor.budget(), target_id).unwrap())
            .unwrap();
        assert_eq!(still.stored.instance.phase, Phase::ShuttingDown);
        assert_eq!(
            actor
                .reply(service.terminate(actor.budget(), target_id).unwrap())
                .unwrap(),
            Phase::ShuttingDown
        );
        assert!(
            matches!(
                actor.work.cleanup.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "the retry flight must still own the lane"
        );
    }

    // A second rejected receipt frees the lane again.
    retry.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    actor.step();
    assert_eq!(counts(&db).1, after_sibling);
    assert_eq!(
        actor
            .reply(service.describe(actor.budget(), target_id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::ShuttingDown
    );

    // Clearing the fault lets an explicit retry release exactly once.
    db.execute_batch("DROP TRIGGER fixture_reject_release")
        .unwrap();
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), target_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    let released = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(released.intent(), durable);
    released.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    actor.step();
    let done = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert_eq!(done.stored.instance.phase, Phase::Terminated);
    assert!(!done.worker_lost && !done.receipt_retryable);
    assert_eq!(counts(&db), (2, 0, 4));
    let tokens: i64 = db
        .query_row(
            "SELECT count(*) FROM operation_results WHERE instance_id = ?1 AND outcome = 'removed'",
            [target_id.0.as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tokens, 1, "release must commit exactly once");
    println!(
        "M10 rejected release receipt: lane freed, sibling progressed, explicit retry released once"
    );
    actor.shutdown();
}

#[test]
fn m14_settled_setup_rollback_frees_the_lane_and_retries_without_relaunch() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            setup: 1,
            cleanup: 1,
            ..Limits::default()
        },
    );
    let service = actor.service.clone();
    let db = raw(directory.path());
    let target = actor.admit("setup-rollback");
    let target_id = target.intent().instance_id;
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), target_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    assert!(*target.cancellation().borrow());
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_setup_receipt BEFORE INSERT ON operation_results
         WHEN NEW.instance_id = X'{:032x}' AND NEW.sequence = 1
         BEGIN SELECT RAISE(ABORT,'injected setup receipt rollback'); END;",
        u128::from_be_bytes(target_id.0),
    ))
    .unwrap();
    let before = metadata(&db);
    target.finish(SetupReport::Cancelled, OwnedResources::default());
    actor.step();
    // The settled receipt was rolled back: hold and outstanding setup remain,
    // no teardown was planned, and the creator is not relaunched.
    assert_eq!(metadata(&db), before);
    assert_eq!(counts(&db), (1, 2, 1));
    let open: (i64, i64) = db
        .query_row(
            "SELECT (SELECT count(*) FROM native_operations WHERE kind='setup' AND settled=0), \
                (SELECT count(*) FROM native_operations WHERE kind='teardown')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(open, (1, 0));
    let held = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert_eq!(held.stored.instance.phase, Phase::ShuttingDown);
    assert!(held.receipt_retryable && !held.worker_lost);
    assert_eq!(
        actor
            .reply(service.terminate(actor.budget(), target_id).unwrap())
            .unwrap(),
        Phase::ShuttingDown,
    );
    assert_eq!(
        metadata(&db),
        before,
        "a failed explicit retry must preserve the hold"
    );
    let still = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert!(
        still.receipt_retryable,
        "a failed retry must retain the settled receipt"
    );
    assert!(actor.work.cleanup.try_recv().is_err());
    assert!(
        matches!(
            actor.work.setup.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the settled creator must not be relaunched"
    );
    // The setup lane is free, so unrelated admission progresses on spare
    // capacity instead of Busy.
    let sibling = actor.admit("setup-rollback-sibling");
    let sibling_id = sibling.intent().instance_id;
    let _sibling_init = setup_ready(sibling, RESOURCES);
    actor.step();
    let running = actor
        .reply(service.describe(actor.budget(), sibling_id).unwrap())
        .unwrap();
    assert_eq!(running.stored.instance.phase, Phase::Running);
    db.execute_batch("DROP TRIGGER reject_setup_receipt")
        .unwrap();
    // An explicit Terminate retries the same settled receipt; the fault has
    // cleared, so cleanup is planned and dispatched exactly once.
    for _ in 0..3 {
        assert_eq!(
            actor
                .reply(service.terminate(actor.budget(), target_id).unwrap())
                .unwrap(),
            Phase::ShuttingDown
        );
    }
    let retried = actor
        .work
        .cleanup
        .try_recv()
        .expect("explicit retry settles the receipt");
    assert_eq!(retried.intent().instance_id, target_id);
    assert!(
        matches!(
            actor.work.cleanup.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the retried teardown must dispatch once"
    );
    let outstanding = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert_eq!(outstanding.stored.instance.phase, Phase::ShuttingDown);
    assert!(!outstanding.receipt_retryable);
    retried.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(None),
        workspace: Absence::Verified(None),
    });
    actor.step();
    let done = actor
        .reply(service.describe(actor.budget(), target_id).unwrap())
        .unwrap();
    assert_eq!(done.stored.instance.phase, Phase::Terminated);
    assert!(!done.worker_lost && !done.receipt_retryable);
    assert_eq!(counts(&db), (2, 1, 3));
    let replay = actor
        .reply(
            service
                .create(actor.budget(), token("setup-rollback"), minimal())
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        (replay.instance_id, replay.phase, replay.replay),
        (target_id, Phase::Terminated, true)
    );
    println!(
        "M14 settled setup receipt rollback: lane freed, sibling admitted, explicit retry settled once"
    );
    actor.shutdown();
}

#[test]
fn m13_new_work_saturation_does_not_lose_completion_control_or_status() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            requests: 1,
            control: 1,
            status: 1,
            instances: 3,
            setup: 1,
            cleanup: 1,
            exec: 1,
        },
    );
    let service = actor.service.clone();
    let budget = actor.budget();
    drop(
        service
            .create(budget, token("lost-reply"), minimal())
            .unwrap(),
    );
    assert!(matches!(
        service.create(budget, token("overload"), minimal()),
        Err(ServiceError::Busy)
    ));
    actor.step();
    let first = actor.work.setup.try_recv().unwrap();
    let id = first.intent().instance_id;
    let stop = first.cancellation();
    assert_eq!(counts(&raw(directory.path())), (1, 2, 1));
    let replay = actor
        .reply(
            service
                .create(budget, token("lost-reply"), minimal())
                .unwrap(),
        )
        .unwrap();
    assert_eq!(replay.instance_id, id);
    assert!(replay.replay);
    assert!(actor.work.setup.try_recv().is_err());

    let queued = service.create(budget, token("another"), minimal()).unwrap();
    drop(service.terminate(budget, id).unwrap());
    assert!(matches!(
        service.terminate(budget, id),
        Err(ServiceError::Busy)
    ));
    let inspect = service.describe(budget, id).unwrap();
    assert!(matches!(
        service.describe(budget, id),
        Err(ServiceError::Busy)
    ));
    assert_eq!(actor.reply(inspect).unwrap().stored.instance.id, id);
    assert!(matches!(actor.reply(queued), Err(ServiceError::Busy)));
    assert!(*stop.borrow());
    assert_eq!(
        actor
            .reply(service.describe(budget, id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::ShuttingDown
    );
    assert!(
        actor.work.cleanup.try_recv().is_err(),
        "timeout or cancellation is not setup settlement"
    );

    first.finish(SetupReport::Cancelled, OwnedResources::default());
    actor.step();
    let cleanup = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(cleanup.intent().instance_id, id);
    let second = actor.admit("another");
    assert_ne!(second.intent().instance_id, id);
    let stop_second = second.cancellation();
    let queued = service.create(budget, token("third"), minimal()).unwrap();
    cleanup.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(None),
        workspace: Absence::Verified(None),
    });
    assert!(matches!(actor.reply(queued), Err(ServiceError::Busy)));
    assert_eq!(
        actor
            .reply(service.describe(budget, id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::Terminated
    );
    assert_eq!(counts(&raw(directory.path())), (2, 1, 3));
    actor.shutdown();
    assert!(*stop_second.borrow());
}

#[test]
fn m11_exec_one_lease_and_output_credit_never_blocks_termination() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
        .unwrap();
    let mut actor = start(ledger, fixture, Limits::default());
    let service = actor.service.clone();
    let work = actor.admit("target");
    let id = work.intent().instance_id;
    let init = setup_ready(work, RESOURCES);
    actor.step();
    let budget = actor.budget();
    // Syntax rejection precedes lease admission, including argv that fits the
    // old argument-only limit but not a complete init frame.
    for argv in [
        vec![],
        vec!["relative".into()],
        vec!["/bad\0program".into()],
        vec!["/bin/echo".into(), OsString::from_vec(vec![0xff])],
        vec!["/bin/echo".into(), "x".repeat(16 * 1024 - 32).into()],
    ] {
        assert!(matches!(
            service.exec(budget, id, argv),
            Err(ServiceError::InvalidCommand)
        ));
    }
    actor.step();
    assert!(actor.work.exec.try_recv().is_err());
    let exec = || {
        service
            .exec(budget, id, vec!["/bin/echo".into(), ";literal".into()])
            .unwrap()
    };
    let first = exec();
    let competing = exec();
    let mut ticket = actor.reply(first).unwrap();
    assert!(matches!(actor.reply(competing), Err(ServiceError::Busy)));
    let running = actor.work.exec.try_recv().unwrap();
    assert!(actor.work.exec.try_recv().is_err());
    assert_eq!(running.id(), ticket.id());
    assert_eq!(running.argv()[1], ";literal");
    let stream = |i| {
        if i % 2 == 0 {
            ExecStream::Stdout
        } else {
            ExecStream::Stderr
        }
    };
    for i in 0..EXEC_OUTPUT_SLOTS {
        running
            .try_output(ExecFrame::new(stream(i), &[0, i as u8, 255]).unwrap())
            .unwrap();
    }
    assert!(matches!(
        running.try_output(ExecFrame::new(ExecStream::Stdout, b"overflow").unwrap()),
        Err(tokio::sync::mpsc::error::TrySendError::Full(_))
    ));
    running.finish(ExecEnd::Exited(7));
    actor.step();
    for i in 0..EXEC_OUTPUT_SLOTS {
        let Some(ExecEvent::Output(frame)) = ticket.try_next().unwrap() else {
            panic!("terminal before admitted output")
        };
        assert_eq!(frame.stream, stream(i));
        assert_eq!(frame.bytes(), [0, i as u8, 255]);
    }
    assert_eq!(
        ticket.try_next().unwrap(),
        Some(ExecEvent::Terminal(ExecEnd::Exited(7)))
    );
    assert_eq!(ticket.try_next().unwrap(), None);
    assert_eq!(
        actor
            .reply(service.describe(budget, id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::Running
    );

    let next = actor.reply(exec()).unwrap();
    let running = actor.work.exec.try_recv().unwrap();
    assert_eq!(running.id().sequence, ticket.id().sequence + 1);
    let cancel = running.cancellation();
    drop(ticket); // An old completed output owner cannot cancel a new lease.
    assert!(!*cancel.borrow());
    for _ in 0..EXEC_OUTPUT_SLOTS {
        running
            .try_output(ExecFrame::new(ExecStream::Stdout, b"blocked").unwrap())
            .unwrap();
    }
    drop(next);
    assert!(*cancel.borrow());
    assert!(
        actor
            .reply(service.describe(budget, id).unwrap())
            .unwrap()
            .exec_busy
    );
    assert!(matches!(actor.reply(exec()), Err(ServiceError::Busy)));
    assert_eq!(
        actor.reply(service.terminate(budget, id).unwrap()).unwrap(),
        Phase::ShuttingDown
    );
    assert!(matches!(actor.reply(exec()), Err(ServiceError::NotRunning)));
    assert!(actor.work.cleanup.try_recv().is_err());
    running.finish(ExecEnd::Cancelled);
    actor.step();
    let teardown = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(teardown.resources(), RESOURCES);
    assert!(actor.work.cleanup.try_recv().is_err());
    teardown.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    drop(init);
    assert_eq!(
        actor
            .reply(service.describe(budget, id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::Terminated
    );
    actor.shutdown();
}

#[test]
fn m11_exec_owner_loss_releases_only_after_verified_teardown() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            exec: 2,
            ..Limits::default()
        },
    );
    let service = actor.service.clone();
    let budget = actor.budget();
    let exec = |id| {
        service
            .exec(budget, id, vec!["/bin/echo".into(), "admitted".into()])
            .unwrap()
    };
    let describe = |id| service.describe(budget, id).unwrap();
    let work = actor.admit("lost-exec");
    let id = work.intent().instance_id;
    let _init = setup_ready(work, RESOURCES);
    actor.step();
    let db = raw(directory.path());
    let held = counts(&db).1;
    let mut ticket = actor.reply(exec(id)).unwrap();
    let work = actor.work.exec.try_recv().unwrap();
    assert_eq!(work.id(), ticket.id());
    let cancel = work.cancellation();
    work.try_output(ExecFrame::new(ExecStream::Stdout, b"admitted").unwrap())
        .unwrap();
    drop(work); // The receipt is lost, but init's independent observer remains live.

    let lost = actor.reply(describe(id)).unwrap();
    assert_eq!(lost.stored.instance.phase, Phase::ShuttingDown);
    assert!(lost.exec_busy && lost.worker_lost);
    let diagnosis = Some("Exec owner disappeared without settlement");
    assert_eq!(lost.stored.startup_error.as_deref(), diagnosis);
    assert!(*cancel.borrow());
    assert!(matches!(
        actor.reply(exec(id)),
        Err(ServiceError::NotRunning)
    ));
    let Some(ExecEvent::Output(frame)) = ticket.try_next().unwrap() else {
        panic!("owner loss discarded admitted output")
    };
    assert_eq!(frame.stream, ExecStream::Stdout);
    assert_eq!(frame.bytes(), b"admitted");
    assert!(matches!(ticket.try_next(), Err(ServiceError::Unavailable)));
    assert_eq!(ticket.try_next().unwrap(), None);

    // Cleanup is dispatched by owner loss itself, before any Terminate request.
    let cleanup = actor.work.cleanup.try_recv().unwrap();
    let first = cleanup.intent();
    assert_eq!(first.instance_id, id);
    assert_eq!(first.owner_epoch, ticket.id().owner_epoch);
    assert_eq!(cleanup.resources(), RESOURCES);
    assert_eq!(
        actor.reply(service.terminate(budget, id).unwrap()).unwrap(),
        Phase::ShuttingDown
    );
    assert!(actor.work.cleanup.try_recv().is_err());
    cleanup.finish(CleanupReport::Failed(
        "cleanup did not verify absence".into(),
    ));
    let failed = actor.reply(describe(id)).unwrap();
    assert_eq!(failed.stored.instance.phase, Phase::ShuttingDown);
    assert!(failed.exec_busy && failed.worker_lost);
    assert_eq!(failed.stored.startup_error.as_deref(), diagnosis);
    assert_eq!(
        failed.stored.cleanup_error.as_deref(),
        Some("cleanup did not verify absence")
    );
    assert_eq!(counts(&db).1, held);
    assert!(actor.work.cleanup.try_recv().is_err());

    // Healthy instances can be admitted and run, but only one of the two
    // service-wide Exec permits is available while the lost lease is held.
    let [(healthy, _healthy_init), (other, _other_init)] =
        [("healthy", 31), ("other", 41)].map(|(name, tag)| {
            let work = actor.admit(name);
            let id = work.intent().instance_id;
            let init = setup_ready(
                work,
                OwnedResources {
                    cgroup: Some(ResourceId([tag; 16])),
                    workspace: Some(ResourceId([tag + 1; 16])),
                },
            );
            actor.step();
            (id, init)
        });
    let mut healthy_ticket = actor.reply(exec(healthy)).unwrap();
    let healthy_work = actor.work.exec.try_recv().unwrap();
    assert_eq!(healthy_work.id(), healthy_ticket.id());
    assert!(matches!(actor.reply(exec(other)), Err(ServiceError::Busy)));
    assert!(actor.work.exec.try_recv().is_err());
    healthy_work.finish(ExecEnd::Exited(0));
    let other_ticket = actor.reply(exec(other)).unwrap();
    let other_work = actor.work.exec.try_recv().unwrap();
    assert_eq!(other_work.id(), other_ticket.id());
    assert_eq!(
        healthy_ticket.try_next().unwrap(),
        Some(ExecEvent::Terminal(ExecEnd::Exited(0)))
    );

    assert_eq!(
        actor.reply(service.terminate(budget, id).unwrap()).unwrap(),
        Phase::ShuttingDown
    );
    let retry = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(retry.intent().instance_id, id);
    assert_eq!(retry.intent().sequence, first.sequence + 1);
    assert_eq!(retry.resources(), RESOURCES);
    assert!(matches!(
        actor.reply(exec(healthy)),
        Err(ServiceError::Busy)
    ));
    let held_before_release = counts(&db).1;
    retry.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(RESOURCES.cgroup),
        workspace: Absence::Verified(RESOURCES.workspace),
    });
    let released = actor.reply(describe(id)).unwrap();
    assert_eq!(released.stored.instance.phase, Phase::Terminated);
    assert!(!released.exec_busy && !released.worker_lost);
    assert_eq!(released.stored.startup_error.as_deref(), diagnosis);
    assert_eq!(counts(&db).1, held_before_release - held);

    let next = actor.reply(exec(healthy)).unwrap();
    let next_work = actor.work.exec.try_recv().unwrap();
    assert_eq!(next_work.id(), next.id());
    next_work.finish(ExecEnd::Exited(0));
    other_work.finish(ExecEnd::Exited(0));
    actor.step();
    actor.shutdown();
}

#[test]
fn m13_elapsed_budget_or_missing_native_owner_never_proves_absence() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let mut actor = start(
        ledger,
        fixture,
        Limits {
            setup: 1,
            ..Limits::default()
        },
    );
    let service = actor.service.clone();
    let expired = actor.budget();
    let response = service
        .create(expired, token("expires-in-queue"), minimal())
        .unwrap();
    actor.clock.advance_time(Duration::from_millis(950));
    assert_eq!(
        expired.remaining(&actor._engine.handle()),
        Duration::from_millis(50)
    );
    actor.clock.advance_time(Duration::from_millis(50));
    assert!(matches!(actor.reply(response), Err(ServiceError::Deadline)));
    assert_eq!(metadata(&raw(directory.path())).state_revision, 1);
    assert!(actor.work.setup.try_recv().is_err());

    let work = actor.admit("owner-lost");
    let id = work.intent().instance_id;
    let stale_budget = actor.budget();
    let terminate = service.terminate(stale_budget, id).unwrap();
    actor.clock.advance_time(Duration::from_secs(3600));
    assert!(matches!(
        actor.reply(terminate),
        Err(ServiceError::Deadline)
    ));
    drop(work); // No affirmative settlement. The reserved slot reports a lost owner.
    let budget = actor.budget();
    let status = actor.reply(service.describe(budget, id).unwrap()).unwrap();
    assert!(status.worker_lost);
    assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
    assert!(actor.work.cleanup.try_recv().is_err());
    assert!(matches!(
        actor.reply(
            service
                .create(budget, token("cannot-reuse-worker"), minimal())
                .unwrap()
        ),
        Err(ServiceError::Busy)
    ));
    assert_eq!(counts(&raw(directory.path())), (1, 2, 1));
    actor.shutdown();
}

#[test]
fn init_lost_while_ready_write_is_queued_cannot_establish_readiness() {
    use swactor_engine::{ActorCompletion, TokioBackend, TokioConfig};
    use tokio::sync::oneshot;

    const LIMIT: Duration = Duration::from_secs(5);

    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let policy = AdmissionPolicy {
        capacity: fixture.host,
        rootfs: fixture.roots.into(),
        pid_limit: 67.try_into().unwrap(),
    };
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let backend = TokioBackend::new(TokioConfig {
        max_blocking_threads: 1,
        ..Default::default()
    })
    .unwrap();
    let engine = Engine::new(parts, backend).unwrap();
    let clock = engine.handle();
    let (service, mut native, owner) =
        Service::start(&runtime, &clock, ledger, Some(policy), Limits::default()).unwrap();
    let prepared = ActorCompletion::new();
    let result = ActorCompletion::new();
    let (inspect, inspect_rx) = oneshot::channel();
    let (send_setup, send_status, handle) = (prepared.clone(), result.clone(), clock.clone());
    engine.task_spawner().spawn(async move {
        let fence = native.fence.recv().await.unwrap();
        let meta = fence.metadata();
        fence.verified(meta.store_id, meta.owner_epoch, Box::new([]));
        service
            .recovery()
            .wait_for(|r| matches!(r, swactor_machine::service::Recovery::Fenced { .. }))
            .await
            .unwrap();
        let budget = || Budget::from_remaining(&handle, LIMIT).unwrap();
        let id = service
            .create(budget(), token("lost-before-write"), minimal())
            .unwrap()
            .receive()
            .await
            .unwrap()
            .instance_id;
        assert!(
            send_setup
                .complete(native.setup.recv().await.unwrap())
                .is_ok()
        );
        inspect_rx.await.unwrap();
        let status = service
            .describe(budget(), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        owner.shutdown().await.unwrap();
        assert!(send_status.complete(status).is_ok());
    });
    let work = prepared.wait_deadline(LIMIT).expect("setup dispatched");
    // Occupy the only blocking worker before delivering the native receipt.
    let entered = ActorCompletion::new();
    let worker_entered = entered.clone();
    let (release, hold) = oneshot::channel::<()>();
    let blocker = clock
        .blocking_work_sender()
        .submit_joinable(move || {
            worker_entered.complete(()).unwrap();
            let _ = hold.blocking_recv();
        })
        .unwrap();
    entered
        .wait_deadline(LIMIT)
        .expect("blocking worker occupied");
    let init = setup_ready(work, RESOURCES);
    let limit = Budget::from_remaining(&clock, LIMIT).unwrap();
    while clock.ownership_snapshot().blocking != 2 {
        assert!(
            !limit.remaining(&clock).is_zero(),
            "setup receipt never submitted its write"
        );
        std::thread::yield_now();
    }
    // The actor has submitted the write, but SQLite cannot have started it.
    drop(init);
    release.send(()).unwrap();
    blocker.join().unwrap();
    inspect.send(()).unwrap();
    let status = result
        .wait_deadline(LIMIT)
        .expect("settled readiness receipt");
    assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
    assert_eq!(
        status.stored.startup_error.as_deref(),
        Some("setup did not establish verified limits, funded workspace and live matching init"),
        "the setup itself must fail readiness, not briefly commit Running before a later init-loss event"
    );
}

#[test]
fn m11_init_loss_without_a_command_enters_teardown() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let mut actor = start(ledger, fixture, Limits::default());
    let work = actor.admit("init-lost");
    let id: InstanceId = work.intent().instance_id;
    let init = setup_ready(work, RESOURCES);
    actor.step();
    init.lost("init disappeared".into());
    let status = actor
        .reply(actor.service.describe(actor.budget(), id).unwrap())
        .unwrap();
    assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
    assert_eq!(
        status.stored.startup_error.as_deref(),
        Some("init disappeared")
    );
    assert_eq!(
        actor.work.cleanup.try_recv().unwrap().intent().instance_id,
        id
    );
    assert_eq!(counts(&raw(directory.path())), (1, 2, 2));
    actor.shutdown();
}

#[test]
fn m07_l11_refresh_orders_probes_without_changing_held_allocations() {
    use swactor_machine::service::HostReadiness;
    use swactor_machine::store::{RootfsGeneration, StoreError};

    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
        .unwrap();
    let original = AdmissionPolicy {
        capacity: fixture.host.clone(),
        rootfs: fixture.roots.clone().into(),
        pid_limit: 67.try_into().unwrap(),
    };
    let mut actor = start(ledger, fixture, Limits::default());
    let held = actor.admit("already-held");
    let id = held.instance().id;
    let allocation = held.instance().allocation.clone();
    let recorded = metadata(&raw(directory.path()));
    let counts_before = counts(&raw(directory.path()));
    let service = actor.service.clone();
    let status = service.host_status();
    let start = |actor: &Harness| actor.reply(service.begin_refresh(actor.budget()).unwrap());
    let create = |actor: &Harness, key| {
        actor.reply(
            service
                .create(actor.budget(), token(key), minimal())
                .unwrap(),
        )
    };
    let old = start(&actor).unwrap();
    let latest = start(&actor).unwrap();
    assert!(matches!(start(&actor), Err(ServiceError::Busy)));
    assert!(matches!(
        create(&actor, "retry-after-fix"),
        Err(ServiceError::Store(StoreError::Unready))
    ));
    let bad = actor
        .reply(latest.finish(Err("cpuset not delegated".into())))
        .unwrap();
    assert_eq!(
        bad.readiness,
        HostReadiness::Unready("cpuset not delegated".into())
    );
    assert!(matches!(
        actor.reply(old.finish(Ok(original.clone()))),
        Err(ServiceError::ProbeSuperseded)
    ));
    assert_eq!(*status.borrow(), bad);
    assert_eq!(create(&actor, "already-held").unwrap().instance_id, id);
    assert!(actor.work.setup.try_recv().is_err());
    assert_eq!(metadata(&raw(directory.path())), recorded);
    assert_eq!(counts(&raw(directory.path())), counts_before);

    let mut changed = original.clone();
    changed.rootfs[0].1 = RootfsGeneration([0x21; 16]);
    changed.capacity.workspace.pool.directory_inode -= 1;
    let recovery = actor
        .reply(start(&actor).unwrap().finish(Ok(changed.clone())))
        .unwrap();
    assert!(recovery.revision > bad.revision);
    assert!(matches!(
        create(&actor, "retry-after-fix"),
        Err(ServiceError::Store(StoreError::Placement(
            swactor_machine::model::PlacementError::WorkspacePoolMismatch
        )))
    ));

    changed.capacity.workspace.pool = original.capacity.workspace.pool.clone();
    actor
        .reply(start(&actor).unwrap().finish(Ok(changed)))
        .unwrap();
    let accepted = create(&actor, "retry-after-fix").unwrap();
    let setup = actor.work.setup.try_recv().unwrap();
    assert_eq!(setup.instance().id, accepted.instance_id);
    assert_eq!(
        setup.instance().rootfs_generation,
        RootfsGeneration([0x21; 16])
    );
    assert_ne!(setup.instance().allocation.cores(), allocation.cores());
    let historical = actor
        .reply(service.describe(actor.budget(), id).unwrap())
        .unwrap()
        .stored
        .instance;
    assert_eq!(historical.allocation, allocation);
    assert_eq!(historical.rootfs_generation, original.rootfs[0].1);
    assert_eq!(
        metadata(&raw(directory.path())).offer_revision,
        recorded.offer_revision
    );
    actor.shutdown();
}
