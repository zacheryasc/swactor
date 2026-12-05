use rusqlite::ffi;

use super::native_oracle::Snapshot;
use super::*;

#[cfg(feature = "fixture")]
use swactor_machine::{
    model::PlacementError,
    service::CleanupReport,
    store::{Absence, CleanupIntent, ResourceId},
};

const REMOVE_SEALED: &str = "remove-seal-after";
const CASES: [(&str, i32, bool); 6] = [
    ("write-create", ffi::SQLITE_IOERR_WRITE, false),
    ("write-release", ffi::SQLITE_IOERR_WRITE, true),
    ("sync-create", ffi::SQLITE_IOERR_FSYNC, false),
    ("sync-release", ffi::SQLITE_IOERR_FSYNC, true),
    ("full-create", ffi::SQLITE_FULL, false),
    ("full-release", ffi::SQLITE_FULL, true),
];

fn key(case: &str, step: &str) -> String {
    format!("d05-{case}-{step}")
}

async fn barrier(clock: &EngineHandle, case: &str, step: &str) {
    let path = fixture(&key(case, step));
    let deadline = Instant::now() + LIMIT;
    while !path.is_file() {
        assert!(Instant::now() < deadline, "D05 barrier {path:?}");
        tick(clock).await;
    }
}

#[cfg(feature = "fixture")]
fn receipt(text: &str) -> (CleanupIntent, u64, ResourceId, ResourceId) {
    let parts: Vec<_> = text.split_whitespace().collect();
    let [epoch, sequence, attempt, id, leaf, workspace] = parts.as_slice() else {
        panic!("bad native receipt: {text:?}");
    };
    let source = CleanupIntent {
        owner_epoch: epoch.parse().unwrap(),
        sequence: sequence.parse().unwrap(),
        instance_id: instance(id),
    };
    (
        source,
        attempt.parse().unwrap(),
        ResourceId(instance(leaf).0),
        ResourceId(instance(workspace).0),
    )
}

#[cfg(feature = "fixture")]
fn assert_receipt(text: &str, id: &str, epoch: i64, sequence: i64, committed: bool) {
    let (source, _attempt, leaf, workspace) = receipt(text);
    assert_eq!(
        (source.instance_id, source.owner_epoch, source.sequence),
        (instance(id), epoch, sequence)
    );
    let db = sql();
    let held: ([u8; 16], [u8; 16]) = db
        .query_one(
            "SELECT cgroup, workspace FROM operation_results
         WHERE instance_id = ?1 AND sequence = 1 AND outcome = 'ready'",
            [source.instance_id.0.as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((leaf.0, workspace.0), held);
    if committed {
        let removed: ([u8; 16], [u8; 16]) = db
            .query_one(
                "SELECT cgroup, workspace FROM operation_results
             WHERE instance_id = ?1 AND sequence = ?2 AND outcome = 'removed'",
                rusqlite::params![source.instance_id.0.as_slice(), sequence],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(removed, held);
    }
}

#[cfg(feature = "fixture")]
async fn duplicate_completion(
    service: &Service,
    clock: &EngineHandle,
    case: &str,
    old: InstanceId,
    next: InstanceId,
) {
    let old_before = status(service, clock, old, Phase::Terminated).await;
    let next_before = status(service, clock, next, Phase::Running).await;
    assert_eq!(
        old_before.stored.instance.allocation,
        next_before.stored.instance.allocation
    );
    mark(&key(case, "reuse-running"), hex(&next.0));
    barrier(clock, case, "deliver-duplicate").await;
    let original = read(&key(case, "original-receipt"));
    let retried = fixture("d05-release-receipt")
        .is_file()
        .then(|| read("d05-release-receipt"));
    for text in std::iter::once(original).chain(retried) {
        let (intent, attempt, leaf, workspace) = receipt(&text);
        assert_eq!(intent.instance_id, old);
        service
            .fixture_deliver_cleanup(
                intent,
                CleanupReport::Checked {
                    cgroup: Absence::Verified(Some(leaf)),
                    workspace: Absence::Verified(Some(workspace)),
                },
                attempt,
            )
            .await
            .unwrap();
        println!("M10 delivered captured native receipt case={case} {text:?}");
    }
    let old_after = status(service, clock, old, Phase::Terminated).await;
    let next_after = status(service, clock, next, Phase::Running).await;
    assert_eq!(old_after, old_before);
    assert_eq!(next_after, next_before);
    let replay = service
        .create(budget(clock), token(case), request(RAM))
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert_eq!(
        (replay.instance_id, replay.phase, replay.replay),
        (old, Phase::Terminated, true)
    );
    let extra = service
        .create(budget(clock), token(&key(case, "extra")), request(RAM))
        .unwrap()
        .receive()
        .await;
    assert!(matches!(
        extra,
        Err(ServiceError::Store(StoreError::Placement(
            PlacementError::InsufficientCores
        )))
    ));
    assert_eq!(
        execute(service, clock, next, &[PROBE, "record"]).await.2,
        ExecEnd::Exited(0)
    );
    mark(&key(case, "duplicate-processed"), b"yes");
    barrier(clock, case, "duplicate-observed").await;
}

pub(super) async fn member(
    service: &Service,
    clock: &EngineHandle,
    pool: WorkspacePoolId,
    recovery: bool,
) {
    let selected = read("d05-case");
    let (case, code, release) = CASES
        .into_iter()
        .find(|(name, _, _)| *name == selected)
        .unwrap();
    let (epoch, policy) = ready(service).await;
    if recovery {
        let original = read(&key(case, "replay-id"));
        if !original.is_empty() {
            let id = instance(&original);
            status(service, clock, id, Phase::Terminated).await;
            let reply = service
                .create(budget(clock), token(case), request(RAM))
                .unwrap()
                .receive()
                .await
                .unwrap();
            assert_eq!(
                (reply.instance_id, reply.phase, reply.replay),
                (id, Phase::Terminated, true)
            );
        }
        mark(&key(case, "recovered"), epoch.to_string());
        barrier(clock, case, "reuse").await;
        let next = create(service, clock, &key(case, "successor")).await;
        status(service, clock, next, Phase::Running).await;
        #[cfg(feature = "fixture")]
        if release {
            duplicate_completion(service, clock, case, instance(&original), next).await;
        }
        assert_eq!(
            execute(service, clock, next, &[PROBE, "127"]).await.2,
            ExecEnd::Exited(127)
        );
        terminate(service, clock, next).await;
        mark(&key(case, "reused"), hex(&next.0));
        barrier(clock, case, "observed").await;
        return;
    }

    if case == CASES[0].0 {
        let core = policy
            .capacity
            .topology
            .cores()
            .iter()
            .find(|core| core.eligible)
            .unwrap()
            .identity
            .clone();
        let offer = Offer::new(
            vec![core],
            Bytes::new(RAM).unwrap(),
            Bytes::new(IMAGE).unwrap(),
            pool,
        )
        .unwrap();
        service
            .put_offer(budget(clock), 0, offer)
            .unwrap()
            .receive()
            .await
            .unwrap();
    }
    let id = if release {
        let id = create(service, clock, case).await;
        status(service, clock, id, Phase::Running).await;
        assert_eq!(
            execute(service, clock, id, &[PROBE, "record"]).await.2,
            ExecEnd::Exited(0)
        );
        Some(id)
    } else {
        None
    };
    mark(
        &key(case, "ready"),
        id.map_or_else(String::new, |id| hex(&id.0)),
    );
    barrier(clock, case, "go").await;
    if let Some(id) = id {
        assert_eq!(
            service
                .terminate(budget(clock), id)
                .unwrap()
                .receive()
                .await
                .unwrap(),
            Phase::ShuttingDown
        );
        barrier(clock, case, "arm").await;
        wal_fault::arm(code);
        mark(&key(case, "armed"), b"yes");
        let deadline = Instant::now() + LIMIT;
        loop {
            let reply = service.describe(budget(clock), id).unwrap().receive().await;
            match reply {
                Err(ServiceError::Store(StoreError::ReopenRequired)) => break,
                Ok(status) => assert_eq!(status.stored.instance.phase, Phase::ShuttingDown),
                other => panic!("D05 release status {other:?}"),
            }
            assert!(
                Instant::now() < deadline,
                "D05 release fault never reached the ledger"
            );
            tick(clock).await;
        }
    } else {
        wal_fault::arm(code);
        let result = service
            .create(budget(clock), token(case), request(RAM))
            .unwrap()
            .receive()
            .await;
        assert!(
            matches!(&result, Err(ServiceError::Store(StoreError::CommitUnresolved(error)))
            if error.sqlite_error().unwrap().extended_code == code),
            "D05 Create {result:?}"
        );
    }
    wal_fault::assert_consumed();
    let refused = service
        .create(budget(clock), token(&key(case, "unresolved")), request(RAM))
        .unwrap()
        .receive()
        .await;
    assert!(
        matches!(
            refused,
            Err(ServiceError::Store(StoreError::ReopenRequired))
        ),
        "D05 unresolved {refused:?}"
    );
    mark(&key(case, "failed"), code.to_string());
    // The controller kills this exact member before any graceful close/checkpoint.
    std::future::pending::<()>().await;
}

fn assert_fault_state(
    case: &str,
    release: bool,
    code: i32,
    before: &Snapshot,
    after: &Snapshot,
) -> bool {
    after.assert_extends(before);
    assert_eq!(
        (after.member_epoch, after.workspace_epoch),
        (before.member_epoch, before.workspace_epoch)
    );
    assert!(after.native_empty());
    assert!(after.token(&key(case, "unresolved")).is_none());
    let row = after.token(case);
    let committed = if release {
        let row = row.unwrap();
        assert_eq!(row.workspace_state, Some(4));
        assert_eq!(row.remove_step, Some(5));
        assert_eq!(after.len(), before.len());
        match row.phase.as_str() {
            "shutting_down" => {
                assert_eq!(row.cpus, before.row(&row.id).cpus);
                assert!(row.has_open_operation("teardown"));
                false
            }
            "terminated" => {
                row.assert_operation("teardown", after.member_epoch, Some("removed"));
                true
            }
            phase => panic!("D05 release observed {phase}"),
        }
    } else {
        assert_eq!(after.len(), before.len() + usize::from(row.is_some()));
        if let Some(row) = row {
            assert_eq!(row.phase, "pending");
            assert!(row.has_open_operation("setup"));
            assert_eq!(row.workspace_state, None);
        }
        row.is_some()
    };
    assert_eq!(
        after.state_revision,
        before.state_revision + i64::from(committed)
    );
    if code != ffi::SQLITE_IOERR_FSYNC {
        assert!(!committed, "D05 xWrite fault published a commit");
    }
    committed
}

pub(super) fn controller() {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d05\n"
    );
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    d10::install_gate();
    let mut launches = 0;
    #[cfg(feature = "fixture")]
    let mut duplicate_outcomes = [false; 2];
    for (case, code, release) in CASES {
        mark("d05-case", case);
        mark("scenario", b"d05-fault");
        if fixture("unit-cgroup").exists() {
            fs::remove_file(fixture("unit-cgroup")).unwrap();
        }
        systemctl(&["start", MACHINE]);
        let member = watch_pid(pid(MACHINE));
        let workspace = pid(OWNER);
        let group = PathBuf::from(marker("unit-cgroup"));
        let id = marker(&key(case, "ready"));
        if release {
            launches += 1;
        }
        let running = native_oracle::d05_snapshot(&group, case, "before-request", launches);
        let init = if release {
            let row = running.row(&id);
            assert_eq!(row.phase, "running");
            assert!(row.leaf && row.image && row.mount && row.loop_attached);
            assert_eq!(row.exec_count.as_deref(), Some(b"x".as_slice()));
            let init = watch_pid(inner_pid(&group.join(&id), 1));
            assert!(!exited(&init));
            d10::arm(REMOVE_SEALED);
            Some(init)
        } else {
            assert!(id.is_empty() && running.native_empty() && running.token(case).is_none());
            None
        };
        mark(&key(case, "go"), b"yes");
        let before = if let Some(init) = init {
            d10::reached(REMOVE_SEALED);
            assert!(exited(&init));
            let sealed =
                native_oracle::d05_snapshot(&group, case, "removed-before-reply", launches);
            sealed.assert_extends(&running);
            assert_eq!(sealed.state_revision, running.state_revision + 1);
            assert!(!assert_fault_state(case, true, code, &sealed, &sealed));
            mark(&key(case, "arm"), b"yes");
            marker(&key(case, "armed"));
            #[cfg(feature = "fixture")]
            mark("d05-capture-release", b"yes");
            d10::release(None);
            sealed
        } else {
            running
        };
        assert_eq!(marker(&key(case, "failed")), code.to_string());
        let unresolved = native_oracle::d05_snapshot(&group, case, "unresolved", launches);
        assert_fault_state(case, release, code, &before, &unresolved);
        d10::cut_unit(MACHINE, &member, &[]);
        let dead = native_oracle::d05_snapshot(&group, case, "dead-before-restart", launches);
        let committed = assert_fault_state(case, release, code, &before, &dead);
        let original = dead.token(case);
        mark(
            &key(case, "replay-id"),
            original.map_or("", |row| row.id.as_str()),
        );
        println!("D05 outcome case={case} sqlite={code} committed_after_kill={committed}");
        #[cfg(feature = "fixture")]
        if release {
            let captured = marker("d05-release-receipt");
            assert_receipt(&captured, &id, dead.member_epoch, 2, committed);
            mark(&key(case, "original-receipt"), captured);
            fs::remove_file(fixture("d05-release-receipt")).unwrap();
            if !committed {
                // Capture the fresh native retry too, even though the original
                // workspace removal already sealed before the release fault.
                mark("d05-capture-release", b"yes");
            }
        }

        fs::remove_file(fixture("unit-cgroup")).unwrap();
        mark("scenario", b"d05-recover");
        systemctl(&["start", MACHINE]);
        let epoch: i64 = marker(&key(case, "recovered")).parse().unwrap();
        assert_eq!(epoch, dead.member_epoch + 1);
        assert_eq!(pid(OWNER), workspace);
        assert_eq!(marker("unit-cgroup"), group.to_str().unwrap());
        let recovered =
            native_oracle::d05_snapshot(&group, case, "recovered-before-reuse", launches);
        recovered.assert_extends(&dead);
        assert_eq!(
            (
                recovered.member_epoch,
                recovered.workspace_epoch,
                recovered.len()
            ),
            (epoch, epoch, dead.len())
        );
        assert!(recovered.native_empty());
        if let Some(row) = original {
            assert_removed(&group, &row.id);
            if release && committed {
                assert_eq!(recovered.state_revision, dead.state_revision);
            }
        } else {
            assert!(recovered.token(case).is_none());
        }
        mark(&key(case, "reuse"), b"yes");
        #[cfg(feature = "fixture")]
        if release {
            let next = marker(&key(case, "reuse-running"));
            let held = native_oracle::d05_snapshot(&group, case, "before-duplicate", launches + 1);
            held.assert_extends(&recovered);
            assert_eq!(held.len(), recovered.len() + 1);
            assert_eq!(held.row(&id).phase, "terminated");
            let successor = held.row(&next);
            assert_eq!(
                (successor.phase.as_str(), successor.allocation_text()),
                ("running", held.row(&id).allocation_text())
            );
            assert!(
                successor.leaf && successor.image && successor.mount && successor.loop_attached
            );
            if !committed {
                assert_receipt(&marker("d05-release-receipt"), &id, epoch, 3, true);
            }
            mark(&key(case, "deliver-duplicate"), b"yes");
            marker(&key(case, "duplicate-processed"));
            let after = native_oracle::d05_snapshot(&group, case, "after-duplicate", launches + 1);
            after.assert_extends(&held);
            assert_eq!(
                (after.state_revision, after.len()),
                (held.state_revision, held.len())
            );
            assert_eq!(after.row(&id).phase, "terminated");
            after.row(&id).assert_same_journal_identity(held.row(&id));
            let successor = after.row(&next);
            assert_eq!(successor.phase, "running");
            assert_eq!(successor.cpus, held.row(&next).cpus);
            assert_eq!(successor.exec_count.as_deref(), Some(b"x".as_slice()));
            assert!(after.token(&key(case, "extra")).is_none());
            if !committed {
                fs::remove_file(fixture("d05-release-receipt")).unwrap();
            }
            mark(&key(case, "duplicate-observed"), b"yes");
            duplicate_outcomes[usize::from(committed)] = true;
            println!("M10 PASS case={case} release_committed={committed} epoch={epoch}");
        }
        let next = marker(&key(case, "reused"));
        launches += 1;
        let reused = native_oracle::d05_snapshot(&group, case, "successor-removed", launches);
        reused.assert_extends(&recovered);
        assert_eq!(reused.len(), recovered.len() + 1);
        assert!(reused.native_empty());
        assert_removed(&group, &next);
        if let Some(row) = original {
            assert_eq!(reused.row(&next).allocation_text(), row.allocation_text());
        }
        mark(&key(case, "observed"), b"yes");
        systemctl(&["stop", MACHINE]);
        println!(
            "D05 PASS case={case} sqlite={code} epoch={}->{epoch} launches={launches}",
            dead.member_epoch
        );
    }
    #[cfg(feature = "fixture")]
    assert_eq!(
        duplicate_outcomes,
        [true, true],
        "M10 must replay both rolled-back and committed releases"
    );
    systemctl(&["stop", OWNER]);
    d10::reset_gate();
    println!("SWACTOR_D05_OK");
}
