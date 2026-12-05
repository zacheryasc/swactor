use std::ffi::{c_char, c_int, c_void};
use std::io::Read;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};

use swactor_machine::protocol::init;
use swactor_machine::store::{
    Absence, CleanupIntent, CleanupResult, InstanceId, LifecycleAction, OwnedResources, Readiness,
    ResourceId, SetupIntent, SetupResult,
};

use super::{
    Connection, CreateOutcome, DENY_COMMIT, Fixture, IMAGE, Instance, Ledger, PAGE, Phase,
    PlacementError, RootfsGeneration, StoreError, Worker, counts, emit, ffi,
    forbid_commit_on_connect, metadata, minimal, private_tempdir, raw, token, worker_command,
};

pub(super) const RESOURCES: OwnedResources = OwnedResources {
    cgroup: Some(ResourceId([8; 16])),
    workspace: Some(ResourceId([19; 16])),
};

pub(super) fn ready(instance: &Instance) -> Readiness<'_> {
    Readiness {
        enforced: &instance.allocation,
        rootfs_generation: instance.rootfs_generation,
        pid_limit: instance.pid_limit,
        init_instance: instance.id,
        init_version: init::VERSION,
        init_alive: true,
        limits_verified: true,
        workspace_funded: true,
    }
}

pub(super) fn cleanup(action: LifecycleAction) -> CleanupIntent {
    match action {
        LifecycleAction::Cleanup(intent) => intent,
        other => panic!("expected committed cleanup intent; got {other:?}"),
    }
}

pub(super) fn absent(resources: OwnedResources) -> CleanupResult<'static> {
    CleanupResult::Checked {
        cgroup: Absence::Verified(resources.cgroup),
        workspace: Absence::Verified(resources.workspace),
    }
}

fn admit(ledger: &mut Ledger, fixture: &Fixture, key: &str) -> (Instance, SetupIntent) {
    match ledger
        .create(&token(key), &minimal(), fixture.ready())
        .unwrap()
    {
        CreateOutcome::Accepted { instance, setup } => (instance, setup),
        CreateOutcome::Replay(_) => panic!("expected new instance"),
    }
}

fn phase(ledger: &Ledger, id: InstanceId) -> Phase {
    ledger.describe_instance(id).unwrap().instance.phase
}

fn held(db: &Connection, id: InstanceId) -> Vec<u32> {
    db.prepare("SELECT cpu FROM held_cpus WHERE instance_id = ?1 ORDER BY cpu")
        .unwrap()
        .query_map([id.0.as_slice()], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn m07_setup_requires_matching_live_init_limits_and_funded_workspace() {
    let fixture = Fixture::new();
    for fault in 0..9 {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
            .unwrap();
        let (instance, source) = admit(&mut ledger, &fixture, "testing");
        let (other, _) = admit(&mut ledger, &fixture, "other allocation");
        let mut evidence = ready(&instance);
        let mut owned = RESOURCES;
        let result = match fault {
            0 => {
                evidence.init_instance = other.id;
                SetupResult::Ready(evidence)
            }
            1 => {
                evidence.init_version += 1;
                SetupResult::Ready(evidence)
            }
            2 => {
                evidence.init_alive = false;
                SetupResult::Ready(evidence)
            }
            3 => {
                evidence.limits_verified = false;
                SetupResult::Ready(evidence)
            }
            4 => {
                evidence.workspace_funded = false;
                SetupResult::Ready(evidence)
            }
            5 => {
                evidence.enforced = &other.allocation;
                SetupResult::Ready(evidence)
            }
            6 => {
                evidence.rootfs_generation = RootfsGeneration([7; 16]);
                SetupResult::Ready(evidence)
            }
            7 => {
                evidence.pid_limit = 68.try_into().unwrap();
                SetupResult::Ready(evidence)
            }
            _ => {
                owned.cgroup = None;
                SetupResult::Failed("leaf limit readback failed after workspace preparation")
            }
        };
        let intent = cleanup(
            ledger
                .setup_finished(instance.id, source, result, owned)
                .unwrap(),
        );
        assert_eq!(intent.sequence, 2);
        let status = ledger.describe_instance(instance.id).unwrap();
        assert_eq!(status.instance.phase, Phase::ShuttingDown);
        assert_eq!(status.instance.allocation, instance.allocation);
        assert_eq!(status.resources, owned);
        assert!(status.startup_error.is_some());
        let db = raw(directory.path());
        assert_eq!(held(&db, instance.id), [2, 12]);
        assert_eq!(held(&db, other.id), [889]);
        let row: (String, Option<[u8; 16]>, Option<[u8; 16]>) = db.query_row(
            "SELECT outcome, cgroup, workspace FROM operation_results WHERE instance_id = ?1 AND sequence = 1",
            [instance.id.0.as_slice()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(
            row,
            (
                "failed".into(),
                owned.cgroup.map(|id| id.0),
                owned.workspace.map(|id| id.0)
            )
        );
    }
}

#[test]
fn m08_ready_terminate_and_setup_settlement_are_ordered() {
    let fixture = Fixture::new();
    for ready_first in [false, true] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
            .unwrap();
        let (instance, source) = admit(&mut ledger, &fixture, "target");
        let (other, other_source) = admit(&mut ledger, &fixture, "unrelated");
        let id = instance.id;
        let evidence = SetupResult::Ready(ready(&instance));
        let before = ledger.metadata().unwrap();
        for wrong in [
            other_source,
            SetupIntent {
                sequence: source.sequence + 1,
                ..source
            },
            SetupIntent {
                owner_epoch: source.owner_epoch + 1,
                ..source
            },
        ] {
            assert_eq!(
                ledger
                    .setup_finished(id, wrong, evidence, RESOURCES)
                    .unwrap(),
                LifecycleAction::Stale
            );
        }
        assert_eq!(ledger.metadata().unwrap(), before);
        let intent = if ready_first {
            assert_eq!(
                ledger
                    .setup_finished(id, source, evidence, RESOURCES)
                    .unwrap(),
                LifecycleAction::None
            );
            assert_eq!(phase(&ledger, id), Phase::Running);
            cleanup(ledger.terminate(id).unwrap())
        } else {
            assert_eq!(
                ledger.terminate(id).unwrap(),
                LifecycleAction::AwaitSetup(source)
            );
            assert_eq!(
                ledger.terminate(id).unwrap(),
                LifecycleAction::AwaitSetup(source)
            );
            let invented = CleanupIntent {
                instance_id: id,
                sequence: 2,
                owner_epoch: source.owner_epoch,
            };
            assert_eq!(
                ledger
                    .cleanup_finished(id, invented, absent(RESOURCES))
                    .unwrap(),
                LifecycleAction::Stale
            );
            assert_eq!(held(&raw(directory.path()), id), [2, 12]);
            cleanup(
                ledger
                    .setup_finished(id, source, evidence, RESOURCES)
                    .unwrap(),
            )
        };
        assert_eq!(phase(&ledger, id), Phase::ShuttingDown);
        assert_eq!(ledger.describe_instance(id).unwrap().resources, RESOURCES);
        assert_eq!(ledger.terminate(id).unwrap(), LifecycleAction::None);
        assert_eq!(
            ledger
                .setup_finished(id, source, evidence, RESOURCES)
                .unwrap(),
            LifecycleAction::None
        );
        assert_eq!(
            ledger
                .cleanup_finished(other.id, intent, absent(RESOURCES))
                .unwrap(),
            LifecycleAction::Stale
        );
        assert_eq!(phase(&ledger, other.id), Phase::Pending);
        ledger
            .cleanup_finished(id, intent, absent(RESOURCES))
            .unwrap();
        let released = ledger.metadata().unwrap();
        assert_eq!(phase(&ledger, id), Phase::Terminated);
        assert_eq!(
            ledger
                .cleanup_finished(id, intent, absent(RESOURCES))
                .unwrap(),
            LifecycleAction::None
        );
        assert_eq!(
            ledger
                .setup_finished(id, source, evidence, RESOURCES)
                .unwrap(),
            LifecycleAction::None
        );
        assert_eq!(ledger.metadata().unwrap(), released);
        let db = raw(directory.path());
        assert!(held(&db, id).is_empty());
        assert_eq!(held(&db, other.id), [889]);
        let (fresh, _) = admit(&mut ledger, &fixture, "post-release");
        assert_eq!(fresh.allocation.cores(), instance.allocation.cores());
    }
}

#[test]
fn m08_cancel_before_effect_and_init_loss_before_ready_do_not_resurrect() {
    let fixture = Fixture::new();
    for init_lost in [false, true] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, source) = admit(&mut ledger, &fixture, "target");
        let id = instance.id;
        let action = if init_lost {
            ledger
                .init_lost(id, source, "supervisor observed init exit")
                .unwrap()
        } else {
            ledger.terminate(id).unwrap()
        };
        assert_eq!(action, LifecycleAction::AwaitSetup(source));
        let owned = if init_lost {
            RESOURCES
        } else {
            OwnedResources::default()
        };
        let outcome = if init_lost {
            SetupResult::Ready(ready(&instance))
        } else {
            SetupResult::Cancelled
        };
        let intent = cleanup(ledger.setup_finished(id, source, outcome, owned).unwrap());
        assert_eq!(phase(&ledger, id), Phase::ShuttingDown);
        assert_eq!(held(&raw(directory.path()), id), [2, 12]);
        ledger.cleanup_finished(id, intent, absent(owned)).unwrap();
        assert_eq!(phase(&ledger, id), Phase::Terminated);
        assert_eq!(
            ledger
                .describe_instance(id)
                .unwrap()
                .startup_error
                .as_deref(),
            init_lost.then_some("supervisor observed init exit")
        );
    }
}

#[test]
fn m09_cleanup_errors_and_partial_proofs_preserve_holds_until_explicit_retry() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    let (instance, source) = admit(&mut ledger, &fixture, "failed-start");
    let id = instance.id;
    let mut intent = cleanup(
        ledger
            .setup_finished(id, source, SetupResult::Failed("init failed"), RESOURCES)
            .unwrap(),
    );
    let (healthy, healthy_source) = admit(&mut ledger, &fixture, "healthy");
    let unrelated_resources = OwnedResources {
        cgroup: Some(ResourceId([31; 16])),
        workspace: Some(ResourceId([33; 16])),
    };
    ledger
        .setup_finished(
            healthy.id,
            healthy_source,
            SetupResult::Ready(ready(&healthy)),
            unrelated_resources,
        )
        .unwrap();
    for rejected in [
        CleanupResult::Failed("cgroup kill failed"),
        CleanupResult::Failed("mount busy"),
        CleanupResult::Failed("loop detach failed"),
        CleanupResult::Failed("backing removal not durable"),
        CleanupResult::Checked {
            cgroup: Absence::Unknown,
            workspace: Absence::Verified(RESOURCES.workspace),
        },
        CleanupResult::Checked {
            cgroup: Absence::Verified(RESOURCES.cgroup),
            workspace: Absence::Unknown,
        },
        absent(unrelated_resources),
        absent(OwnedResources::default()),
    ] {
        assert_eq!(ledger.terminate(id).unwrap(), LifecycleAction::None);
        ledger.cleanup_finished(id, intent, rejected).unwrap();
        let status = ledger.describe_instance(id).unwrap();
        assert_eq!(status.instance.phase, Phase::ShuttingDown);
        assert_eq!(status.startup_error.as_deref(), Some("init failed"));
        let error = status.cleanup_error.as_deref().unwrap();
        if let CleanupResult::Failed(expected) = rejected {
            assert_eq!(error, expected);
        }
        let db = raw(directory.path());
        assert_eq!(held(&db, id), [2, 12]);
        assert_eq!(held(&db, healthy.id), [889]);
        assert_eq!(phase(&ledger, healthy.id), Phase::Running);
        let previous = intent;
        intent = cleanup(ledger.terminate(id).unwrap());
        assert_eq!(intent.sequence, previous.sequence + 1);
        assert_eq!(
            ledger
                .cleanup_finished(id, previous, absent(RESOURCES))
                .unwrap(),
            LifecycleAction::Stale
        );
    }
    let (other, _) = admit(&mut ledger, &fixture, "third");
    assert_eq!(other.allocation.cores(), &fixture.cores[2..]);
    ledger
        .cleanup_finished(id, intent, absent(RESOURCES))
        .unwrap();
    assert_eq!(phase(&ledger, id), Phase::Terminated);
    assert_eq!(phase(&ledger, healthy.id), Phase::Running);
    let status = ledger.describe_instance(id).unwrap();
    assert_eq!(status.startup_error.as_deref(), Some("init failed"));
    let store = ledger.metadata().unwrap().store_id;
    drop(ledger);
    let reopened = Ledger::open(directory.path(), store).unwrap();
    assert_eq!(reopened.describe_instance(id).unwrap(), status);
}

static LEDGER_CONNECTION: AtomicPtr<ffi::sqlite3> = AtomicPtr::new(ptr::null_mut());

unsafe extern "C" fn after_wal_commit(
    _: *mut c_void,
    _: *mut ffi::sqlite3,
    _: *const c_char,
    _: c_int,
) -> c_int {
    ffi::SQLITE_IOERR
}

unsafe extern "C" fn capture_connection(
    db: *mut ffi::sqlite3,
    _: *mut *mut c_char,
    _: *const ffi::sqlite3_api_routines,
) -> c_int {
    LEDGER_CONNECTION.store(db, Ordering::Relaxed);
    ffi::SQLITE_OK
}

#[test]
fn m10_release_commit_error_never_grants_capacity_before_reopen() {
    let fixture = Fixture::new();
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        let ambiguity = std::env::var_os("SWACTOR_RELEASE_AMBIGUOUS").is_some();
        DENY_COMMIT.store(false, Ordering::Relaxed);
        // SAFETY: neither initializer opens or closes a database. Hooks are child-local.
        unsafe {
            rusqlite::auto_extension::register_auto_extension(if ambiguity {
                capture_connection
            } else {
                forbid_commit_on_connect
            })
        }
        .unwrap();
        let mut ledger = Ledger::install(Path::new(&path)).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "stopping");
        let id = instance.id;
        ledger.terminate(id).unwrap();
        let intent = cleanup(
            ledger
                .setup_finished(id, setup, SetupResult::Cancelled, OwnedResources::default())
                .unwrap(),
        );
        emit("before release");
        std::io::stdin().read_exact(&mut [0]).unwrap();
        if ambiguity {
            let db = LEDGER_CONNECTION.swap(ptr::null_mut(), Ordering::Relaxed);
            assert!(!db.is_null());
            // SAFETY: the captured connection is this child's only SQLite handle,
            // owned by the live ledger above. Install after SQLite's auto-checkpoint hook.
            unsafe { ffi::sqlite3_wal_hook(db, Some(after_wal_commit), ptr::null_mut()) };
        }
        DENY_COMMIT.store(!ambiguity, Ordering::Relaxed);
        let release = ledger.cleanup_finished(id, intent, absent(OwnedResources::default()));
        assert!(
            matches!(release, Err(StoreError::CommitUnresolved(_))),
            "{release:?}"
        );
        assert!(matches!(
            ledger.create(&token("reuse"), &minimal(), fixture.ready()),
            Err(StoreError::ReopenRequired)
        ));
        assert!(matches!(
            ledger.describe_instance(id),
            Err(StoreError::ReopenRequired)
        ));
        emit("release outcome unresolved");
        return;
    }
    for ambiguity in [false, true] {
        let dir = private_tempdir();
        let mut command = worker_command(
            "admission::lifecycle::m10_release_commit_error_never_grants_capacity_before_reopen",
            dir.path(),
        );
        if ambiguity {
            command.env("SWACTOR_RELEASE_AMBIGUOUS", "1");
        } else {
            command.env_remove("SWACTOR_RELEASE_AMBIGUOUS");
        }
        let mut child = Worker::new(command.spawn().unwrap());
        assert_eq!(child.receive(), "before release");
        let db = raw(dir.path());
        let before = metadata(&db);
        let id = InstanceId(
            db.query_row("SELECT id FROM instances", [], |r| r.get(0))
                .unwrap(),
        );
        assert_eq!(held(&db, id), [2, 12]);
        assert_eq!(counts(&db), (1, 2, 2));
        drop(db);
        child.proceed();
        assert_eq!(child.receive(), "release outcome unresolved");
        assert!(child.child.wait().unwrap().success());
        let mut ledger = Ledger::open(dir.path(), before.store_id).unwrap();
        let db = raw(dir.path());
        let expected_phase = if ambiguity {
            Phase::Terminated
        } else {
            Phase::ShuttingDown
        };
        assert_eq!(phase(&ledger, id), expected_phase);
        assert_eq!(
            metadata(&db).state_revision,
            before.state_revision + i64::from(ambiguity)
        );
        assert_eq!(counts(&db), (1, if ambiguity { 0 } else { 2 }, 2));
        let operation: (i64, Option<String>) = db.query_row(
            "SELECT n.settled, r.outcome FROM native_operations n LEFT JOIN operation_results r USING(instance_id, sequence) WHERE n.kind = 'teardown'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(
            operation,
            (i64::from(ambiguity), ambiguity.then(|| "removed".into()))
        );
        match ledger.create(&token("stopping"), &minimal(), None).unwrap() {
            CreateOutcome::Replay(instance) => {
                assert_eq!(instance.id, id);
                assert_eq!(instance.phase, expected_phase);
                assert_eq!(instance.allocation.cores(), &fixture.cores[..1]);
            }
            CreateOutcome::Accepted { .. } => panic!("replay dispatched setup"),
        }
        let old_completion = CleanupIntent {
            instance_id: id,
            owner_epoch: before.owner_epoch,
            sequence: 2,
        };
        assert_eq!(
            ledger
                .cleanup_finished(id, old_completion, absent(OwnedResources::default()))
                .unwrap(),
            LifecycleAction::Stale
        );
        if ambiguity {
            admit(&mut ledger, &fixture, "reuse");
        } else {
            let result = ledger.create(&token("reuse"), &minimal(), fixture.ready());
            assert!(matches!(
                result,
                Err(StoreError::Placement(PlacementError::InsufficientRam))
            ));
        }
    }
}

#[test]
fn m06_release_does_not_reoffer_a_withdrawn_core() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores[..2], 2 * PAGE, 2 * IMAGE))
        .unwrap();
    let (first, source) = admit(&mut ledger, &fixture, "first");
    let (other, _) = admit(&mut ledger, &fixture, "other");
    ledger
        .put_offer(1, &fixture.offer(&fixture.cores[1..2], 2 * PAGE, 2 * IMAGE))
        .unwrap();
    ledger.terminate(first.id).unwrap();
    let intent = cleanup(
        ledger
            .setup_finished(
                first.id,
                source,
                SetupResult::Cancelled,
                OwnedResources::default(),
            )
            .unwrap(),
    );
    ledger
        .cleanup_finished(first.id, intent, absent(OwnedResources::default()))
        .unwrap();
    assert!(matches!(
        ledger.create(&token("next"), &minimal(), fixture.ready()),
        Err(StoreError::Placement(PlacementError::InsufficientCores))
    ));
    ledger
        .put_offer(2, &fixture.offer(&fixture.cores[..2], 2 * PAGE, 2 * IMAGE))
        .unwrap();
    let (fresh, _) = admit(&mut ledger, &fixture, "next");
    assert_eq!(fresh.allocation.cores(), first.allocation.cores());
    let db = raw(directory.path());
    assert!(held(&db, first.id).is_empty());
    assert_eq!(held(&db, fresh.id), [2, 12]);
    assert_eq!(held(&db, other.id), [889]);
}

#[test]
fn d06_v2_migration_preserves_pending_effects_without_replaying_them() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let (instance, source) = admit(&mut ledger, &fixture, "v2-held");
    let before = ledger.metadata().unwrap();
    drop(ledger);
    raw(directory.path()).execute_batch(
        "DROP TABLE operation_results; DROP TABLE instance_diagnostics; PRAGMA user_version = 2;"
    ).unwrap();
    let mut reopened = Ledger::open(directory.path(), before.store_id).unwrap();
    assert_eq!(
        reopened.describe_instance(instance.id).unwrap().instance,
        instance
    );
    assert_eq!(
        reopened
            .setup_finished(
                instance.id,
                source,
                SetupResult::Ready(ready(&instance)),
                RESOURCES
            )
            .unwrap(),
        LifecycleAction::Stale
    );
    assert!(matches!(
        reopened.create(&token("fresh"), &minimal(), fixture.ready()),
        Err(StoreError::Placement(PlacementError::InsufficientRam))
    ));
    let db = raw(directory.path());
    assert_eq!(metadata(&db).state_revision, before.state_revision);
    assert_eq!(counts(&db), (1, 2, 1));
}

#[test]
fn d06_future_epoch_operations_fail_before_epoch_or_capacity_changes() {
    let fixture = Fixture::new();
    for (version, kind) in [(3, "setup"), (3, "teardown"), (2, "setup")] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, source) = admit(&mut ledger, &fixture, "held");
        if kind == "teardown" {
            cleanup(
                ledger
                    .setup_finished(instance.id, source, SetupResult::Cancelled, RESOURCES)
                    .unwrap(),
            );
        }
        let before = ledger.metadata().unwrap();
        drop(ledger);

        let db = raw(directory.path());
        if version == 2 {
            db.execute_batch(
                "DROP TABLE operation_results; DROP TABLE instance_diagnostics; PRAGMA user_version = 2;",
            )
            .unwrap();
        }
        assert_eq!(
            db.execute(
                "UPDATE native_operations SET owner_epoch = ?1 WHERE kind = ?2",
                rusqlite::params![before.owner_epoch + 1, kind],
            )
            .unwrap(),
            1
        );
        let counts_before = counts(&db);
        drop(db);

        assert!(
            matches!(
                Ledger::open(directory.path(), before.store_id),
                Err(StoreError::InvalidLedger)
            ),
            "v{version} with future {kind}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), counts_before);
        assert_eq!(held(&db, instance.id), [2, 12]);
        assert_eq!(
            db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            version
        );
    }
}

#[test]
fn d06_live_phases_reject_existing_teardown_before_epoch_change() {
    let fixture = Fixture::new();
    for settled in [false, true] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "teardown-issued");
        ledger
            .setup_finished(
                instance.id,
                setup,
                SetupResult::Ready(ready(&instance)),
                RESOURCES,
            )
            .unwrap();
        assert_eq!(phase(&ledger, instance.id), Phase::Running);
        let teardown = cleanup(ledger.terminate(instance.id).unwrap());
        if settled {
            ledger
                .cleanup_finished(instance.id, teardown, CleanupResult::Failed("fixture busy"))
                .unwrap();
        }
        let old = ledger.metadata().unwrap();
        drop(ledger);

        let reopened = Ledger::open(directory.path(), old.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
        let before = reopened.metadata().unwrap();
        assert_eq!(before.owner_epoch, old.owner_epoch + 1);
        drop(reopened);

        for phase in ["running", "pending"] {
            let id = instance.id.0.as_slice();
            let db = raw(directory.path());
            assert_eq!(
                db.execute(
                    "UPDATE instances SET phase = ?1 WHERE id = ?2",
                    rusqlite::params![phase, id]
                )
                .unwrap(),
                1
            );
            drop(db);
            assert!(
                matches!(
                    Ledger::open(directory.path(), old.store_id),
                    Err(StoreError::InvalidLedger)
                ),
                "accepted {phase} with teardown settled={settled}"
            );
            let db = raw(directory.path());
            assert_eq!(metadata(&db), before);
            assert_eq!(counts(&db), (1, 2, 2));
            assert_eq!(held(&db, instance.id), [2, 12]);
            let row: (String, i64, i64, bool) = db.query_row(
                "SELECT i.phase, n.owner_epoch, n.sequence, n.settled FROM instances i
                 JOIN native_operations n ON n.instance_id = i.id WHERE i.id = ?1 AND n.kind = 'teardown'",
                [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            ).unwrap();
            assert_eq!(
                row,
                (
                    phase.into(),
                    teardown.owner_epoch,
                    teardown.sequence,
                    settled
                )
            );
            println!(
                "D06 rejected phase={phase} teardown_settled={settled} owner_epoch={} held=[2, 12]",
                before.owner_epoch
            );
        }
    }
}

#[test]
fn d06_pending_with_settled_setup_fails_before_epoch_change() {
    let fixture = Fixture::new();
    // Positive control: an outstanding setup keeps Pending valid across reopen.
    // Do this in its own ledger because every reopen advances the owner epoch and
    // would make the original setup intent stale.
    let pending_dir = private_tempdir();
    let mut ledger = Ledger::install(pending_dir.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let (pending, _) = admit(&mut ledger, &fixture, "pending-control");
    let store_id = ledger.metadata().unwrap().store_id;
    drop(ledger);
    let reopened = Ledger::open(pending_dir.path(), store_id).unwrap();
    assert_eq!(phase(&reopened, pending.id), Phase::Pending);
    assert_eq!(held(&raw(pending_dir.path()), pending.id), [2, 12]);
    drop(reopened);

    for outcome in ["ready", "cancelled"] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "pending-contradiction");
        assert_eq!(
            ledger
                .setup_finished(
                    instance.id,
                    setup,
                    SetupResult::Ready(ready(&instance)),
                    RESOURCES
                )
                .unwrap(),
            LifecycleAction::None
        );
        assert_eq!(phase(&ledger, instance.id), Phase::Running);
        let created = ledger.metadata().unwrap();
        drop(ledger);

        // Valid Running control; then separate only the phase.
        let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), Phase::Running);
        let before = reopened.metadata().unwrap();
        assert_eq!(before.owner_epoch, created.owner_epoch + 1);
        drop(reopened);

        let id = instance.id.0.as_slice();
        let db = raw(directory.path());
        assert_eq!(
            db.execute("UPDATE instances SET phase = 'pending' WHERE id = ?1", [id])
                .unwrap(),
            1
        );
        if outcome == "cancelled" {
            assert_eq!(db.execute(
                "UPDATE operation_results SET outcome = 'cancelled' WHERE instance_id = ?1 AND sequence = 1",
                [id],
            ).unwrap(), 1);
        }
        drop(db);
        assert!(
            matches!(
                Ledger::open(directory.path(), created.store_id),
                Err(StoreError::InvalidLedger)
            ),
            "accepted pending with settled {outcome}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), (1, 2, 1));
        assert_eq!(held(&db, instance.id), [2, 12]);
        let row: (String, i64, i64, i64) = db.query_row(
            "SELECT i.phase, (SELECT count(*) FROM operation_results WHERE instance_id = i.id),
                    (SELECT settled FROM native_operations WHERE instance_id = i.id AND sequence = 1),
                    (SELECT count(*) FROM held_cpus WHERE instance_id = i.id)
             FROM instances i WHERE i.id = ?1",
            [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        assert_eq!(row, ("pending".into(), 1, 1, 2));
        println!(
            "D06 rejected pending with settled setup outcome={outcome} owner_epoch={} held=[2, 12]",
            before.owner_epoch
        );

        // Restore the consistent tuple; the same rewrite must then be accepted.
        let db = raw(directory.path());
        assert_eq!(
            db.execute("UPDATE instances SET phase = 'running' WHERE id = ?1", [id])
                .unwrap(),
            1
        );
        assert_eq!(db.execute(
            "UPDATE operation_results SET outcome = 'ready' WHERE instance_id = ?1 AND sequence = 1",
            [id],
        ).unwrap(), 1);
        drop(db);
        let ledger = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&ledger, instance.id), Phase::Running);
        assert_eq!(held(&raw(directory.path()), instance.id), [2, 12]);
    }
}

#[test]
fn d06_settled_retry_before_outstanding_predecessor_fails_before_epoch_change() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let (instance, setup) = admit(&mut ledger, &fixture, "retry-order");
    ledger
        .setup_finished(
            instance.id,
            setup,
            SetupResult::Ready(ready(&instance)),
            RESOURCES,
        )
        .unwrap();
    let first = cleanup(ledger.terminate(instance.id).unwrap());
    assert_eq!(first.sequence, 2);
    ledger
        .cleanup_finished(instance.id, first, CleanupResult::Failed("fixture busy"))
        .unwrap();
    let retry = cleanup(ledger.terminate(instance.id).unwrap());
    assert_eq!(retry.sequence, 3);
    assert_eq!(phase(&ledger, instance.id), Phase::ShuttingDown);
    let created = ledger.metadata().unwrap();
    drop(ledger);

    // Positive control: the writer's order, failed predecessor and outstanding retry.
    let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
    assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
    let before = reopened.metadata().unwrap();
    drop(reopened);

    // Forge the writer-impossible order: the retry carries the failure receipt
    // while its predecessor is outstanding again.
    let id = instance.id.0.as_slice();
    let db = raw(directory.path());
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        db.execute(
            "UPDATE operation_results SET sequence = 3 WHERE instance_id = ?1 AND sequence = 2",
            [id]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute(
            "UPDATE native_operations SET settled = 1 WHERE instance_id = ?1 AND sequence = 3",
            [id]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute(
            "UPDATE native_operations SET settled = 0 WHERE instance_id = ?1 AND sequence = 2",
            [id]
        )
        .unwrap(),
        1
    );
    db.execute_batch("COMMIT").unwrap();
    drop(db);
    assert!(
        matches!(
            Ledger::open(directory.path(), created.store_id),
            Err(StoreError::InvalidLedger)
        ),
        "accepted a settled retry before its outstanding predecessor"
    );
    let db = raw(directory.path());
    assert_eq!(metadata(&db), before);
    assert_eq!(counts(&db), (1, 2, 3));
    assert_eq!(held(&db, instance.id), [2, 12]);

    // Restoring the writer order makes the same ledger acceptable again.
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        db.execute(
            "UPDATE operation_results SET sequence = 2 WHERE instance_id = ?1 AND sequence = 3",
            [id]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute(
            "UPDATE native_operations SET settled = 0 WHERE instance_id = ?1 AND sequence = 3",
            [id]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.execute(
            "UPDATE native_operations SET settled = 1 WHERE instance_id = ?1 AND sequence = 2",
            [id]
        )
        .unwrap(),
        1
    );
    db.execute_batch("COMMIT").unwrap();
    drop(db);
    let ledger = Ledger::open(directory.path(), created.store_id).unwrap();
    assert_eq!(phase(&ledger, instance.id), Phase::ShuttingDown);
    assert_eq!(held(&raw(directory.path()), instance.id), [2, 12]);
    println!(
        "D06 rejected a settled successor before an outstanding predecessor owner_epoch={}",
        before.owner_epoch
    );
}

#[test]
fn d06_noncontiguous_or_regressing_operation_history_fails_before_epoch_change() {
    let fixture = Fixture::new();
    for damage in ["gap", "older-epoch", "max-sequence"] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "operation-history");
        ledger
            .setup_finished(
                instance.id,
                setup,
                SetupResult::Ready(ready(&instance)),
                RESOURCES,
            )
            .unwrap();
        let first = cleanup(ledger.terminate(instance.id).unwrap());
        assert_eq!((first.sequence, first.owner_epoch), (2, 1));
        ledger
            .cleanup_finished(instance.id, first, CleanupResult::Failed("fixture busy"))
            .unwrap();
        // The writer's retry runs under the next owner epoch: 1@1, 2@1, 3@2.
        let id = instance.id.0.as_slice();
        let opened = ledger.metadata().unwrap();
        drop(ledger);
        let mut ledger = Ledger::open(directory.path(), opened.store_id).unwrap();
        let retry = cleanup(ledger.terminate(instance.id).unwrap());
        assert_eq!((retry.sequence, retry.owner_epoch), (3, 2));
        ledger
            .cleanup_finished(instance.id, retry, CleanupResult::Failed("fixture busy"))
            .unwrap();
        let created = ledger.metadata().unwrap();
        drop(ledger);

        // Positive control: the writer's history reopens.
        let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
        let before = reopened.metadata().unwrap();
        drop(reopened);

        let db = raw(directory.path());
        match damage {
            "gap" => {
                assert_eq!(
                    db.execute(
                        "DELETE FROM operation_results WHERE instance_id = ?1 AND sequence = 2",
                        [id]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(
                    db.execute(
                        "DELETE FROM native_operations WHERE instance_id = ?1 AND sequence = 2",
                        [id]
                    )
                    .unwrap(),
                    1
                );
            }
            "older-epoch" => {
                // Predecessors at epoch 2, then an older successor at epoch 1.
                assert_eq!(db.execute(
                    "UPDATE native_operations SET owner_epoch = 2 WHERE instance_id = ?1 AND sequence IN (1, 2)",
                    [id]).unwrap(), 2);
                assert_eq!(db.execute(
                    "UPDATE native_operations SET owner_epoch = 1 WHERE instance_id = ?1 AND sequence = 3",
                    [id]).unwrap(), 1);
            }
            "max-sequence" => {
                // Move the operation and its receipt together; disable the
                // immediate parent/child check for the intermediate state.
                db.pragma_update(None, "foreign_keys", false).unwrap();
                assert_eq!(db.execute(
                    "UPDATE native_operations SET sequence = ?2 WHERE instance_id = ?1 AND sequence = 3",
                    rusqlite::params![id, i64::MAX]).unwrap(), 1);
                assert_eq!(db.execute(
                    "UPDATE operation_results SET sequence = ?2 WHERE instance_id = ?1 AND sequence = 3",
                    rusqlite::params![id, i64::MAX]).unwrap(), 1);
                let violations: i64 = db
                    .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                assert_eq!(violations, 0, "forged pair must still satisfy foreign keys");
            }
            _ => unreachable!(),
        }
        drop(db);
        assert!(
            matches!(
                Ledger::open(directory.path(), created.store_id),
                Err(StoreError::InvalidLedger)
            ),
            "accepted an impossible operation history: {damage}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), (1, 2, if damage == "gap" { 2 } else { 3 }));
        assert_eq!(held(&db, instance.id), [2, 12]);
        println!(
            "D06 rejected an impossible operation history damage={damage} owner_epoch={}",
            before.owner_epoch
        );
    }
}

#[test]
fn d06_failed_setup_without_committed_teardown_intent_fails_before_epoch_change() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let (instance, setup) = admit(&mut ledger, &fixture, "failed-setup-intent");
    let intent = cleanup(
        ledger
            .setup_finished(
                instance.id,
                setup,
                SetupResult::Failed("fixture setup failed"),
                RESOURCES,
            )
            .unwrap(),
    );
    assert_eq!((intent.sequence, intent.owner_epoch), (2, 1));
    let created = ledger.metadata().unwrap();
    drop(ledger);

    // Positive control: the failed setup and its committed teardown intent reopen.
    let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
    assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
    let before = reopened.metadata().unwrap();
    drop(reopened);

    // This writer cannot commit the failed setup without the teardown intent.
    let id = instance.id.0.as_slice();
    let db = raw(directory.path());
    assert_eq!(
        db.execute(
            "DELETE FROM native_operations WHERE instance_id = ?1 AND sequence = 2",
            [id]
        )
        .unwrap(),
        1
    );
    drop(db);
    assert!(
        matches!(
            Ledger::open(directory.path(), created.store_id),
            Err(StoreError::InvalidLedger)
        ),
        "accepted a failed setup whose committed teardown intent was deleted"
    );
    let db = raw(directory.path());
    assert_eq!(metadata(&db), before);
    assert_eq!(counts(&db), (1, 2, 1));
    assert_eq!(held(&db, instance.id), [2, 12]);
    println!(
        "D06 rejected a failed setup without its teardown intent owner_epoch={}",
        before.owner_epoch
    );
}

#[test]
fn d06_missing_or_stale_failure_diagnostics_fail_before_epoch_change() {
    let fixture = Fixture::new();
    for damage in ["missing", "stale"] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "failure-diagnostics");
        let first = cleanup(
            ledger
                .setup_finished(
                    instance.id,
                    setup,
                    SetupResult::Failed("fixture setup failed"),
                    RESOURCES,
                )
                .unwrap(),
        );
        ledger
            .cleanup_finished(instance.id, first, CleanupResult::Failed("fixture busy"))
            .unwrap();
        let opened = ledger.metadata().unwrap();
        drop(ledger);
        let mut ledger = Ledger::open(directory.path(), opened.store_id).unwrap();
        let retry = cleanup(ledger.terminate(instance.id).unwrap());
        assert_eq!((retry.sequence, retry.owner_epoch), (3, 2));
        ledger
            .cleanup_finished(
                instance.id,
                retry,
                CleanupResult::Failed("fixture still busy"),
            )
            .unwrap();
        let created = ledger.metadata().unwrap();
        drop(ledger);

        // Positive control: both member failures match the durable diagnostics.
        let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
        let before = reopened.metadata().unwrap();
        drop(reopened);

        let id = instance.id.0.as_slice();
        let db = raw(directory.path());
        match damage {
            "missing" => assert_eq!(db.execute(
                "DELETE FROM instance_diagnostics WHERE instance_id = ?1", [id]).unwrap(), 1),
            "stale" => assert_eq!(db.execute(
                "UPDATE instance_diagnostics SET cleanup_error = 'fixture busy' WHERE instance_id = ?1",
                [id]).unwrap(), 1),
            _ => unreachable!(),
        }
        drop(db);
        assert!(
            matches!(
                Ledger::open(directory.path(), created.store_id),
                Err(StoreError::InvalidLedger)
            ),
            "accepted {damage} failure diagnostics"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), (1, 2, 3));
        assert_eq!(held(&db, instance.id), [2, 12]);
        println!(
            "D06 rejected {damage} failure diagnostics owner_epoch={}",
            before.owner_epoch
        );
    }
}

#[test]
fn d06_ready_without_both_identities_fails_before_epoch_change() {
    let fixture = Fixture::new();
    for terminal in [false, true] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "ready-identities");
        ledger
            .setup_finished(
                instance.id,
                setup,
                SetupResult::Ready(ready(&instance)),
                RESOURCES,
            )
            .unwrap();
        let teardown = cleanup(ledger.terminate(instance.id).unwrap());
        let expected = if terminal {
            ledger
                .cleanup_finished(instance.id, teardown, absent(RESOURCES))
                .unwrap();
            Phase::Terminated
        } else {
            Phase::ShuttingDown
        };
        assert_eq!(phase(&ledger, instance.id), expected);
        let created = ledger.metadata().unwrap();
        drop(ledger);

        // Positive control: the undamaged ledger reopens at the expected phase.
        let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), expected);
        let before = reopened.metadata().unwrap();
        drop(reopened);

        let id = instance.id.0.as_slice();
        let original: (Option<Vec<u8>>, Option<Vec<u8>>) = raw(directory.path()).query_row(
            "SELECT cgroup, workspace FROM operation_results WHERE instance_id = ?1 AND sequence = 1",
            [id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert!(original.0.is_some() && original.1.is_some());
        for (column, value) in [
            ("cgroup", original.0.as_deref()),
            ("workspace", original.1.as_deref()),
        ] {
            let db = raw(directory.path());
            assert_eq!(db.execute(
                &format!("UPDATE operation_results SET {column} = NULL WHERE instance_id = ?1 AND sequence = 1"),
                [id],
            ).unwrap(), 1);
            drop(db);
            assert!(
                matches!(
                    Ledger::open(directory.path(), created.store_id),
                    Err(StoreError::InvalidLedger)
                ),
                "accepted ready {column}=NULL for {expected:?}"
            );
            let db = raw(directory.path());
            assert_eq!(metadata(&db), before);
            assert_eq!(counts(&db), (1, if terminal { 0 } else { 2 }, 2));
            assert_eq!(
                held(&db, instance.id),
                if terminal { vec![] } else { vec![2, 12] }
            );
            let damaged: Option<Vec<u8>> = db.query_row(
                &format!("SELECT {column} FROM operation_results WHERE instance_id = ?1 AND sequence = 1"),
                [id], |row| row.get(0),
            ).unwrap();
            assert!(damaged.is_none());
            assert_eq!(db.execute(
                &format!("UPDATE operation_results SET {column} = ?2 WHERE instance_id = ?1 AND sequence = 1"),
                rusqlite::params![id, value],
            ).unwrap(), 1);
            drop(db);
        }

        // Restoring the receipt must make the same rewrite acceptable again.
        let ledger = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&ledger, instance.id), expected);
        assert_eq!(
            held(&raw(directory.path()), instance.id),
            if terminal { vec![] } else { vec![2, 12] }
        );
        println!(
            "D06 rejected ready identity=null phase={expected:?} owner_epoch={}",
            before.owner_epoch
        );
    }
}

#[test]
fn d06_overlapping_unsettled_operations_fail_before_epoch_change() {
    let fixture = Fixture::new();
    for setup_open in [true, false] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        let (instance, setup) = admit(&mut ledger, &fixture, "overlapping");
        if setup_open {
            // Terminate during setup: ShuttingDown awaiting settlement, no teardown.
            assert!(matches!(
                ledger.terminate(instance.id).unwrap(),
                LifecycleAction::AwaitSetup(_)
            ));
        } else {
            ledger
                .setup_finished(
                    instance.id,
                    setup,
                    SetupResult::Ready(ready(&instance)),
                    RESOURCES,
                )
                .unwrap();
            assert!(matches!(
                ledger.terminate(instance.id).unwrap(),
                LifecycleAction::Cleanup(_)
            ));
        }
        assert_eq!(phase(&ledger, instance.id), Phase::ShuttingDown);
        let created = ledger.metadata().unwrap();
        drop(ledger);

        let reopened = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&reopened, instance.id), Phase::ShuttingDown);
        let before = reopened.metadata().unwrap();
        drop(reopened);

        // Forge the history a correct writer cannot produce: a second outstanding
        // operation, either a teardown beside an unsettled setup or a second teardown.
        let id = instance.id.0.as_slice();
        let sequence = if setup_open { 2 } else { 3 };
        let db = raw(directory.path());
        assert_eq!(
            db.execute(
                "INSERT INTO native_operations VALUES (?1, ?2, ?3, 'teardown', 0)",
                rusqlite::params![id, sequence, before.owner_epoch],
            )
            .unwrap(),
            1
        );
        drop(db);
        assert!(
            matches!(
                Ledger::open(directory.path(), created.store_id),
                Err(StoreError::InvalidLedger)
            ),
            "accepted an extra unsettled teardown with setup_open={setup_open}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), (1, 2, if setup_open { 2 } else { 3 }));
        assert_eq!(held(&db, instance.id), [2, 12]);
        assert_eq!(
            db.execute(
                "DELETE FROM native_operations WHERE instance_id = ?1 AND sequence = ?2",
                rusqlite::params![id, sequence],
            )
            .unwrap(),
            1
        );
        drop(db);

        // Removing the forged row makes the same ledger acceptable again.
        let ledger = Ledger::open(directory.path(), created.store_id).unwrap();
        assert_eq!(phase(&ledger, instance.id), Phase::ShuttingDown);
        assert_eq!(held(&raw(directory.path()), instance.id), [2, 12]);
        println!(
            "D06 rejected a second unsettled operation setup_open={setup_open} owner_epoch={}",
            before.owner_epoch
        );
    }
}

#[test]
fn d06_contradictory_release_records_fail_before_epoch_or_capacity_changes() {
    let fixture = Fixture::new();
    for damage in [
        "UPDATE operation_results SET workspace = zeroblob(16) WHERE outcome = 'removed'",
        "UPDATE operation_results SET cgroup = NULL WHERE outcome = 'removed'",
        "UPDATE native_operations SET owner_epoch = 1 WHERE sequence = 2",
        "UPDATE native_operations SET owner_epoch = owner_epoch + 1 WHERE sequence = 2",
        "INSERT INTO native_operations
         SELECT instance_id, sequence + 1, owner_epoch, 'teardown', 1
         FROM native_operations WHERE sequence = 2;
         INSERT INTO operation_results (instance_id, sequence, outcome)
         SELECT instance_id, sequence, 'failed' FROM native_operations WHERE sequence = 3;",
    ] {
        let directory = private_tempdir();
        let ledger = Ledger::install(directory.path()).unwrap();
        let store = ledger.metadata().unwrap().store_id;
        drop(ledger);
        let mut ledger = Ledger::open(directory.path(), store).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
            .unwrap();
        let (instance, source) = admit(&mut ledger, &fixture, "terminal");
        let (other, _) = admit(&mut ledger, &fixture, "still-held");
        let intent = cleanup(
            ledger
                .setup_finished(instance.id, source, SetupResult::Cancelled, RESOURCES)
                .unwrap(),
        );
        ledger
            .cleanup_finished(instance.id, intent, absent(RESOURCES))
            .unwrap();
        let before = ledger.metadata().unwrap();
        drop(ledger);

        let db = raw(directory.path());
        db.execute_batch(damage).unwrap();
        let counts_before = counts(&db);
        let sqlite_integrity: String = db
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(sqlite_integrity, "ok");
        drop(db);

        assert!(
            matches!(
                Ledger::open(directory.path(), store),
                Err(StoreError::InvalidLedger)
            ),
            "accepted damaged release: {damage}"
        );
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(counts(&db), counts_before);
        assert!(held(&db, instance.id).is_empty());
        assert_eq!(held(&db, other.id), [889]);
    }
}

#[test]
fn d06_verified_absence_of_unknown_setup_resources_survives_reopen() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
        .unwrap();
    let (instance, source) = admit(&mut ledger, &fixture, "unknown");
    let intent = cleanup(
        ledger
            .setup_finished(
                instance.id,
                source,
                SetupResult::Cancelled,
                OwnedResources::default(),
            )
            .unwrap(),
    );
    // No setup identity was known for either resource. The cleanup owner
    // confirmed nothing was created for one and verified removal of the other.
    let proof = OwnedResources {
        cgroup: None,
        workspace: RESOURCES.workspace,
    };
    ledger
        .cleanup_finished(instance.id, intent, absent(proof))
        .unwrap();
    let store = ledger.metadata().unwrap().store_id;
    drop(ledger);
    let ledger = Ledger::open(directory.path(), store).unwrap();
    assert_eq!(phase(&ledger, instance.id), Phase::Terminated);
    assert!(held(&raw(directory.path()), instance.id).is_empty());
}
