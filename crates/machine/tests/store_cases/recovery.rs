use std::time::Duration;

use swactor_machine::service::Recovery;
use swactor_machine::store::{CleanupResult, CreateOutcome, LifecycleAction, SetupResult, StoreId};

use super::super::lifecycle as store_lifecycle;
use super::*;

#[test]
fn m12_fence_before_admission_then_reconcile_all_held_phases_without_replay() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let fresh = |ledger: &mut Ledger, key: &str| {
        let CreateOutcome::Accepted { instance, setup } = ledger
            .create(&token(key), &minimal(), fixture.ready())
            .unwrap()
        else {
            panic!("expected fresh token")
        };
        (instance, setup)
    };
    let (terminal, terminal_setup) = fresh(&mut ledger, "terminal");
    ledger.terminate(terminal.id).unwrap();
    let terminal_cleanup = store_lifecycle::cleanup(
        ledger
            .setup_finished(
                terminal.id,
                terminal_setup,
                SetupResult::Cancelled,
                OwnedResources::default(),
            )
            .unwrap(),
    );
    ledger
        .cleanup_finished(
            terminal.id,
            terminal_cleanup,
            store_lifecycle::absent(OwnedResources::default()),
        )
        .unwrap();
    let (pending, old_setup) = fresh(&mut ledger, "pending");
    let (running, running_setup) = fresh(&mut ledger, "running");
    ledger
        .setup_finished(
            running.id,
            running_setup,
            SetupResult::Ready(store_lifecycle::ready(&running)),
            RESOURCES,
        )
        .unwrap();
    let (stopping, stopping_setup) = fresh(&mut ledger, "stopping");
    let old_cleanup = store_lifecycle::cleanup(
        ledger
            .setup_finished(
                stopping.id,
                stopping_setup,
                SetupResult::Failed("partially prepared"),
                RESOURCES,
            )
            .unwrap(),
    );
    let before = ledger.metadata().unwrap();
    drop(ledger);
    let mut reopened = Ledger::open(directory.path(), before.store_id).unwrap();
    assert_eq!(
        reopened
            .setup_finished(pending.id, old_setup, SetupResult::Cancelled, RESOURCES)
            .unwrap(),
        LifecycleAction::Stale
    );
    assert_eq!(
        reopened
            .cleanup_finished(stopping.id, old_cleanup, CleanupResult::Failed("old owner"))
            .unwrap(),
        LifecycleAction::Stale
    );

    let clock = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
    let tasks = engine.task_spawner();
    let mut actor = start_unfenced(
        engine,
        clock,
        &tasks,
        reopened,
        fixture,
        Limits {
            instances: 1,
            cleanup: 1,
            ..Limits::default()
        },
    );
    let service = actor.service.clone();
    let budget = actor.budget();
    actor.step();
    let fence = actor.work.fence.try_recv().unwrap();
    let epoch = before.owner_epoch + 1;
    assert_eq!(fence.metadata().owner_epoch, epoch);
    assert_eq!(*service.recovery().borrow(), Recovery::AwaitingFence);
    assert!(matches!(
        actor.reply(service.create(budget, token("early"), minimal()).unwrap()),
        Err(ServiceError::Recovering)
    ));
    assert!(
        actor
            .reply(
                service
                    .create(budget, token("terminal"), minimal())
                    .unwrap()
            )
            .unwrap()
            .replay
    );
    assert!(actor.work.cleanup.try_recv().is_err());
    assert!(actor.work.setup.try_recv().is_err());
    let old_holds = counts(&raw(directory.path())).1;
    assert_eq!(old_holds, 5);

    fence.verified(before.store_id, epoch, Box::new([running.id, stopping.id]));
    actor.step();
    assert_eq!(
        *service.recovery().borrow(),
        Recovery::Fenced { owner_epoch: epoch }
    );
    assert_eq!(counts(&raw(directory.path())).1, old_holds);
    for instance in [&pending, &running, &stopping] {
        let status = actor
            .reply(service.describe(budget, instance.id).unwrap())
            .unwrap();
        assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
        assert_eq!(status.stored.instance.allocation, instance.allocation);
        assert!(status.stored.startup_error.is_some());
    }
    assert!(actor.work.setup.try_recv().is_err());
    assert!(actor.work.exec.try_recv().is_err());

    let mut saw = Vec::new();
    for _ in 0..3 {
        let cleanup = actor.work.cleanup.try_recv().unwrap();
        assert!(actor.work.cleanup.try_recv().is_err());
        let id = cleanup.intent().instance_id;
        saw.push(id);
        assert_eq!(cleanup.intent().owner_epoch, epoch);
        assert_eq!(
            cleanup.intent().sequence,
            if id == stopping.id { 3 } else { 2 }
        );
        if id == pending.id {
            cleanup.finish(CleanupReport::Checked {
                cgroup: Absence::Unknown,
                workspace: Absence::Unknown,
            });
        } else {
            assert_eq!(cleanup.resources(), RESOURCES);
            cleanup.finish(CleanupReport::Checked {
                cgroup: Absence::Verified(RESOURCES.cgroup),
                workspace: Absence::Verified(RESOURCES.workspace),
            });
        }
        actor.step();
    }
    assert_eq!(saw.len(), 3);
    assert!(
        [pending.id, running.id, stopping.id]
            .iter()
            .all(|id| saw.contains(id))
    );
    assert!(
        actor.work.cleanup.try_recv().is_err(),
        "a failed cleanup is not retried automatically"
    );
    let status = actor
        .reply(service.describe(budget, pending.id).unwrap())
        .unwrap();
    assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
    assert!(status.stored.cleanup_error.is_some());
    let admitted = actor.admit("unrelated after fence");
    assert_eq!(
        admitted.instance().allocation.cores(),
        running.allocation.cores()
    );
    actor.clock.advance_time(Duration::from_secs(86400));
    actor.step();
    assert!(actor.work.cleanup.try_recv().is_err());
    let budget = actor.budget();
    assert_eq!(
        actor
            .reply(service.terminate(budget, pending.id).unwrap())
            .unwrap(),
        Phase::ShuttingDown
    );
    let retry = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(retry.intent().instance_id, pending.id);
    assert_eq!(retry.intent().sequence, 3);
    retry.finish(CleanupReport::Checked {
        cgroup: Absence::Verified(None),
        workspace: Absence::Verified(None),
    });
    assert_eq!(
        actor
            .reply(service.describe(budget, pending.id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::Terminated
    );
    assert_eq!(counts(&raw(directory.path())).1, 1);
    actor.shutdown();
}

#[test]
fn d06_fence_receipt_is_not_a_member_cleanup_diagnostic() {
    const FENCE_RECEIPT: &str = "prior owner fenced; resource absence not established";
    for member_error in [None, Some("fixture busy"), Some(FENCE_RECEIPT)] {
        let directory = private_tempdir();
        let fixture = Fixture::new();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let CreateOutcome::Accepted { instance, setup } = ledger
            .create(&token("fenced-cleanup"), &minimal(), fixture.ready())
            .unwrap()
        else {
            panic!("expected fresh instance")
        };
        let cleanup = store_lifecycle::cleanup(
            ledger
                .setup_finished(
                    instance.id,
                    setup,
                    SetupResult::Failed("fixture setup failed"),
                    RESOURCES,
                )
                .unwrap(),
        );
        if let Some(error) = member_error {
            ledger
                .cleanup_finished(instance.id, cleanup, CleanupResult::Failed(error))
                .unwrap();
            store_lifecycle::cleanup(ledger.terminate(instance.id).unwrap());
        }
        let store = ledger.metadata().unwrap().store_id;
        drop(ledger);

        let clock = SteppingBackend::new();
        let engine =
            Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
        let tasks = engine.task_spawner();
        let ledger = Ledger::open(directory.path(), store).unwrap();
        let actor = start(engine, clock, &tasks, ledger, fixture, Limits::default());
        actor.shutdown();

        let reopened = Ledger::open(directory.path(), store).unwrap();
        let status = reopened.describe_instance(instance.id).unwrap();
        assert_eq!(status.instance.phase, Phase::ShuttingDown);
        match member_error {
            Some(FENCE_RECEIPT) => assert!(
                status
                    .cleanup_error
                    .as_deref()
                    .is_some_and(|error| error != FENCE_RECEIPT && error.ends_with(FENCE_RECEIPT))
            ),
            other => assert_eq!(status.cleanup_error.as_deref(), other),
        }
        let before = reopened.metadata().unwrap();
        drop(reopened);

        let db = raw(directory.path());
        let result: String = db.query_row(
            "SELECT error FROM operation_results WHERE instance_id = ?1 ORDER BY sequence DESC LIMIT 1",
            [instance.id.0.as_slice()], |row| row.get(0),
        ).unwrap();
        assert_eq!(
            result, FENCE_RECEIPT,
            "the actual recovery path must have fenced the old cleanup"
        );
        let before_counts = counts(&db);
        assert_eq!(
            db.execute(
                "UPDATE instance_diagnostics SET cleanup_error = ?2 WHERE instance_id = ?1",
                rusqlite::params![instance.id.0.as_slice(), FENCE_RECEIPT],
            )
            .unwrap(),
            1
        );
        drop(db);
        assert!(
            matches!(
                Ledger::open(directory.path(), store),
                Err(StoreError::InvalidLedger)
            ),
            "accepted a fence as the member diagnostic: {member_error:?}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), before_counts);
    }
}

#[test]
fn d06_missing_wrong_or_unbound_fence_never_grants_capacity() {
    for fault in 0..4 {
        let directory = private_tempdir();
        let fixture = Fixture::new();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let before = ledger.metadata().unwrap();
        let clock = SteppingBackend::new();
        let engine =
            Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
        let tasks = engine.task_spawner();
        let mut actor = start_unfenced(engine, clock, &tasks, ledger, fixture, Limits::default());
        actor.step();
        let fence = actor.work.fence.try_recv().unwrap();
        match fault {
            0 => drop(fence),
            1 => fence.verified(before.store_id, before.owner_epoch + 1, Box::new([])),
            2 => fence.verified(
                StoreId::from_bytes([0; 16]),
                before.owner_epoch,
                Box::new([]),
            ),
            _ => fence.verified(
                before.store_id,
                before.owner_epoch,
                Box::new([InstanceId([1; 16])]),
            ),
        }
        actor.step();
        let recovery = actor.service.recovery();
        assert!(matches!(&*recovery.borrow(), Recovery::Failed(reason) if !reason.is_empty()));
        assert!(matches!(
            actor.reply(
                actor
                    .service
                    .create(actor.budget(), token("unsafe"), minimal())
                    .unwrap()
            ),
            Err(ServiceError::Recovering)
        ));
        assert!(actor.work.cleanup.try_recv().is_err());
        assert!(actor.work.setup.try_recv().is_err());
        assert_eq!(metadata(&raw(directory.path())), before);
        actor.shutdown();
    }
}

#[test]
fn m14_permanently_unsettled_cleanup_does_not_timeout_or_block_unrelated_setup() {
    let directory = private_tempdir();
    let fixture = Fixture::new();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
        .unwrap();
    let CreateOutcome::Accepted { instance, .. } = ledger
        .create(&token("old"), &minimal(), fixture.ready())
        .unwrap()
    else {
        panic!("expected fresh admission");
    };
    let store = ledger.metadata().unwrap().store_id;
    drop(ledger);
    let ledger = Ledger::open(directory.path(), store).unwrap();
    let clock = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
    let tasks = engine.task_spawner();
    let mut actor = start(engine, clock, &tasks, ledger, fixture, Limits::default());
    let held_cleanup = actor.work.cleanup.try_recv().unwrap();
    assert_eq!(held_cleanup.intent().instance_id, instance.id);
    let unrelated = actor.admit("healthy while old cleanup is parked");
    let id = unrelated.intent().instance_id;
    let init = setup_ready(unrelated, RESOURCES);
    actor.step();
    let before = metadata(&raw(directory.path()));
    for elapsed in [3600, 86400, 7 * 86400] {
        actor.clock.advance_time(Duration::from_secs(elapsed));
        assert_eq!(
            actor
                .reply(
                    actor
                        .service
                        .terminate(actor.budget(), instance.id)
                        .unwrap()
                )
                .unwrap(),
            Phase::ShuttingDown
        );
        assert!(actor.work.cleanup.try_recv().is_err());
        assert_eq!(metadata(&raw(directory.path())), before);
        assert_eq!(counts(&raw(directory.path())), (2, 3, 3));
    }
    assert_eq!(
        actor
            .reply(actor.service.describe(actor.budget(), id).unwrap())
            .unwrap()
            .stored
            .instance
            .phase,
        Phase::Running
    );
    drop(held_cleanup);
    let status = actor
        .reply(actor.service.describe(actor.budget(), instance.id).unwrap())
        .unwrap();
    assert!(status.worker_lost);
    assert!(
        !status.receipt_retryable,
        "a missing worker is not a settled receipt"
    );
    assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
    assert_eq!(counts(&raw(directory.path())), (2, 3, 3));
    actor.shutdown();
    drop(init);
}
