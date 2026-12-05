use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::sync::atomic::Ordering;

use rusqlite::{Connection, ffi};
use swactor_machine::model::{
    Bytes, CoreId, CpuId, CreateRequest, CreateToken, HostCapacity, Offer, Phase, PlacementError,
    RootfsId, Topology, WorkspaceCapacity, WorkspacePoolId,
};
use swactor_machine::store::{
    CreateOutcome, Instance, Ledger, ReadyHost, RootfsGeneration, StoreError, StoreId,
};

use super::{
    DENY_COMMIT, Worker, emit, forbid_commit_on_connect, metadata, private_tempdir, raw,
    worker_command,
};

#[path = "lifecycle.rs"]
mod lifecycle;
#[path = "persistence.rs"]
mod persistence;
#[path = "service.rs"]
mod service;

const PAGE: i64 = 4096;
const IMAGE: i64 = 64 * 1024 * 1024;

struct Fixture {
    host: HostCapacity,
    cores: Vec<CoreId>,
    roots: [(RootfsId, RootfsGeneration); 1],
}

impl Fixture {
    fn new() -> Self {
        let cores = vec![
            CoreId::new(None, None, 0, vec![CpuId(12), CpuId(2)]).unwrap(),
            CoreId::new(Some(5), None, 0, vec![CpuId(889)]).unwrap(),
            CoreId::new(Some(5), Some(3), 5, vec![CpuId(41), CpuId(u32::MAX)]).unwrap(),
        ];
        let reports = cores
            .iter()
            .rev()
            .flat_map(|core| core.siblings().iter().rev().map(|&cpu| (cpu, core.clone())));
        let all = cores.iter().flat_map(CoreId::siblings).copied().collect();
        let host = HostCapacity {
            topology: Topology::new(reports, &all, &all).unwrap(),
            page_size: 4096.try_into().unwrap(),
            ram_ceiling: bytes(i64::MAX),
            workspace: WorkspaceCapacity {
                pool: WorkspacePoolId {
                    directory: "/fixture/pool".into(),
                    filesystem_uuid: [23; 16],
                    directory_inode: u64::MAX,
                },
                administrative_limit: bytes(i64::MAX),
                filesystem_ceiling: bytes(i64::MAX),
            },
        };
        Self {
            host,
            cores,
            roots: [(RootfsId("test".into()), RootfsGeneration([3; 16]))],
        }
    }

    fn ready(&self) -> Option<ReadyHost<'_>> {
        Some(ReadyHost {
            capacity: &self.host,
            rootfs: &self.roots,
            pid_limit: 67.try_into().unwrap(),
        })
    }

    fn offer(&self, cores: &[CoreId], ram: i64, workspace: i64) -> Offer {
        Offer::new(
            cores.to_vec(),
            bytes(ram),
            bytes(workspace),
            self.host.workspace.pool.clone(),
        )
        .unwrap()
    }
}

fn bytes(n: i64) -> Bytes {
    Bytes::new(n.into()).unwrap()
}

fn request(root: &str, cores: i64, ram: i64, workspace: i64) -> CreateRequest {
    CreateRequest::new(
        RootfsId(root.into()),
        cores.into(),
        ram.into(),
        workspace.into(),
    )
    .unwrap()
}

fn minimal() -> CreateRequest {
    request("test", 1, PAGE, IMAGE)
}

fn token(value: &str) -> CreateToken {
    CreateToken(value.into())
}

fn accepted(result: CreateOutcome) -> Instance {
    match result {
        CreateOutcome::Accepted { instance, setup } => {
            assert_eq!(setup.instance_id, instance.id);
            assert_eq!(setup.sequence, 1);
            assert_eq!(instance.phase, Phase::Pending);
            instance
        }
        CreateOutcome::Replay(_) => panic!("new admission returned replay"),
    }
}

fn counts(db: &Connection) -> (i64, i64, i64) {
    db.query_row("SELECT (SELECT count(*) FROM instances), (SELECT count(*) FROM held_cpus), (SELECT count(*) FROM native_operations)", [], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    }).unwrap()
}

#[test]
fn m04_both_commit_orders_contend_for_each_last_resource() {
    let fixture = Fixture::new();
    for (cores, ram, workspace, rejected) in [
        (1, 2 * PAGE, 2 * IMAGE, PlacementError::InsufficientCores),
        (3, PAGE, 2 * IMAGE, PlacementError::InsufficientRam),
        (3, 2 * PAGE, IMAGE, PlacementError::InsufficientWorkspace),
    ] {
        for [winner, loser] in [["left", "right"], ["right", "left"]] {
            let directory = private_tempdir();
            let mut ledger = Ledger::install(directory.path()).unwrap();
            let tokens = [token(winner), token(loser)];
            let request = minimal();
            assert_eq!(
                ledger
                    .put_offer(0, &fixture.offer(&fixture.cores[..cores], ram, workspace))
                    .unwrap(),
                1
            );
            let instance = accepted(
                ledger
                    .create(&tokens[0], &request, fixture.ready())
                    .unwrap(),
            );
            let result = ledger.create(&tokens[1], &request, fixture.ready());
            assert!(matches!(result, Err(StoreError::Placement(error)) if error == rejected));
            let db = raw(directory.path());
            let row = db
                .query_row(
                    "SELECT token, phase, ram_bytes, workspace_bytes FROM instances",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(row, (winner.into(), "pending".into(), PAGE, IMAGE));
            let ids: Vec<u32> = db
                .prepare("SELECT cpu FROM held_cpus WHERE instance_id = ?1 ORDER BY cpu")
                .unwrap()
                .query_map([instance.id.0.as_slice()], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(ids, [2, 12]);
            assert_eq!(counts(&db), (1, 2, 1));
            assert_eq!(metadata(&db).state_revision, 2);
        }
    }
}

#[test]
fn m05_replay_precedes_policy_and_only_a_commit_binds_the_token() {
    let fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    let key = token("retry");
    let request = minimal();
    assert!(matches!(
        ledger.create(&key, &request, fixture.ready()),
        Err(StoreError::Placement(PlacementError::InsufficientCores))
    ));
    assert_eq!(ledger.metadata().unwrap().state_revision, 0);
    assert_eq!(counts(&raw(directory.path())), (0, 0, 0));
    ledger
        .put_offer(0, &fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE))
        .unwrap();
    assert!(matches!(
        ledger.create(
            &key,
            &self::request("missing", 1, PAGE, IMAGE),
            fixture.ready()
        ),
        Err(StoreError::UnknownRootfs)
    ));
    let CreateOutcome::Accepted {
        instance: mut saved,
        setup,
    } = ledger.create(&key, &request, fixture.ready()).unwrap()
    else {
        panic!("expected new admission");
    };
    assert_eq!(
        ledger.create(&key, &request, fixture.ready()).unwrap(),
        CreateOutcome::Replay(Instance {
            request: saved.request.clone(),
            allocation: saved.allocation.clone(),
            ..saved
        })
    );
    assert_eq!(counts(&raw(directory.path())), (1, 2, 1));
    ledger.put_offer(1, &Offer::empty()).unwrap();
    let mut changed = fixture;
    changed.roots[0].1 = RootfsGeneration([4; 16]);
    let no_registry = ReadyHost {
        rootfs: &[],
        ..changed.ready().unwrap()
    };

    use swactor_machine::store::{LifecycleAction, SetupResult};
    let mut cleanup_intent = None;
    for (value, revision, operations) in [
        (Phase::Pending, 3, 1),
        (Phase::Running, 4, 1),
        (Phase::ShuttingDown, 5, 2),
        (Phase::Terminated, 6, 2),
    ] {
        match value {
            Phase::Pending => {}
            Phase::Running => assert_eq!(
                ledger
                    .setup_finished(
                        saved.id,
                        setup,
                        SetupResult::Ready(lifecycle::ready(&saved)),
                        lifecycle::RESOURCES
                    )
                    .unwrap(),
                LifecycleAction::None,
            ),
            Phase::ShuttingDown => {
                cleanup_intent = Some(lifecycle::cleanup(ledger.terminate(saved.id).unwrap()));
            }
            Phase::Terminated => {
                ledger
                    .cleanup_finished(
                        saved.id,
                        cleanup_intent.unwrap(),
                        lifecycle::absent(lifecycle::RESOURCES),
                    )
                    .unwrap();
                let store = ledger.metadata().unwrap().store_id;
                drop(ledger);
                ledger = Ledger::open(directory.path(), store).unwrap();
            }
        }
        saved.phase = value;
        for readiness in [None, Some(no_registry), changed.ready()] {
            match ledger.create(&key, &request, readiness).unwrap() {
                CreateOutcome::Replay(instance) => assert_eq!(instance, saved),
                CreateOutcome::Accepted { .. } => panic!("replay emitted setup"),
            }
        }
        for different in [
            self::request("missing", 1, PAGE, IMAGE),
            self::request("test", 2, PAGE, IMAGE),
            self::request("test", 1, 2 * PAGE, IMAGE),
            self::request("test", 1, PAGE, IMAGE + PAGE),
        ] {
            assert!(matches!(
                ledger.create(&key, &different, None),
                Err(StoreError::TokenConflict)
            ));
        }
        assert_eq!(ledger.metadata().unwrap().state_revision, revision);
        assert_eq!(
            counts(&raw(directory.path())),
            (
                1,
                if value == Phase::Terminated { 0 } else { 2 },
                operations
            )
        );
    }
}

#[test]
fn m06_offer_cas_and_create_observe_a_whole_committed_policy() {
    let fixture = Fixture::new();
    for create_first in [false, true] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        let old = fixture.offer(&fixture.cores[..1], PAGE, IMAGE);
        let replacement = fixture.offer(&fixture.cores[2..], 2 * PAGE, 2 * IMAGE);
        let initial = if create_first { &old } else { &replacement };
        let competing = if create_first { &replacement } else { &old };
        assert_eq!(ledger.put_offer(0, initial).unwrap(), 1);
        assert!(matches!(
            ledger.put_offer(0, competing),
            Err(StoreError::OfferConflict { current: 1 })
        ));
        assert_eq!(ledger.offer().unwrap(), *initial);
        let request = request("test", 1, PAGE, IMAGE + PAGE);
        let key = token("boundary");
        if create_first {
            let before = ledger.create(&key, &request, fixture.ready());
            assert!(matches!(
                before,
                Err(StoreError::Placement(PlacementError::InsufficientWorkspace))
            ));
            assert_eq!(counts(&raw(directory.path())), (0, 0, 0));
            ledger.put_offer(1, &replacement).unwrap();
        }
        let saved = accepted(ledger.create(&key, &request, fixture.ready()).unwrap());
        assert_eq!(saved.allocation.cores(), &fixture.cores[2..]);
        let revision = if create_first { 2 } else { 1 };
        let withdrawn = fixture.offer(&fixture.cores[..1], PAGE - 1, IMAGE);
        ledger.put_offer(revision, &withdrawn).unwrap();
        assert_eq!(ledger.offer().unwrap(), withdrawn);
        assert!(matches!(
            ledger.create(&token("unrelated"), &minimal(), fixture.ready()),
            Err(StoreError::Placement(PlacementError::InsufficientRam))
        ));
        let db = raw(directory.path());
        assert_eq!(counts(&db), (1, 2, 1));
        assert_eq!(metadata(&db).offer_revision, revision + 1);
        let hold: Vec<u32> = db
            .prepare("SELECT cpu FROM held_cpus ORDER BY cpu")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(hold, [41, u32::MAX]);
        assert_eq!(
            ledger.create(&key, &request, None).unwrap(),
            CreateOutcome::Replay(saved)
        );
    }
}

#[test]
fn m06_held_accounting_uses_typed_pool_identity() {
    let mut fixture = Fixture::new();
    let directory = private_tempdir();
    let mut ledger = Ledger::install(directory.path()).unwrap();
    let offer = fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE);
    ledger.put_offer(0, &offer).unwrap();
    let first = accepted(
        ledger
            .create(&token("first"), &minimal(), fixture.ready())
            .unwrap(),
    );

    fixture.host.workspace.pool.directory = "/fixture/pool/./".into();
    let alias = fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE);
    assert_eq!(alias, offer);
    assert_ne!(
        alias.pool().unwrap().directory.as_os_str(),
        offer.pool().unwrap().directory.as_os_str(),
    );
    assert_eq!(ledger.put_offer(1, &alias).unwrap(), 2);
    let second = accepted(
        ledger
            .create(&token("second"), &minimal(), fixture.ready())
            .unwrap(),
    );
    assert_eq!(first.allocation.cores(), &fixture.cores[..1]);
    assert_eq!(second.allocation.cores(), &fixture.cores[1..2]);
    assert_eq!(second.allocation.ram().get(), PAGE);
    assert_eq!(second.allocation.workspace().get(), IMAGE);

    // Even when the host and offer agree on a replacement, existing holds still
    // refer to the original pool. Path equivalence must not erase its identity.
    fixture.host.workspace.pool.directory_inode -= 1;
    let replacement = fixture.offer(&fixture.cores, 3 * PAGE, 3 * IMAGE);
    assert_eq!(ledger.put_offer(2, &replacement).unwrap(), 3);
    assert!(matches!(
        ledger.create(&token("third"), &minimal(), fixture.ready()),
        Err(StoreError::Placement(PlacementError::WorkspacePoolMismatch))
    ));
    let db = raw(directory.path());
    assert_eq!(counts(&db), (2, 3, 2));
    assert_eq!(metadata(&db).state_revision, 5);
}

fn setup_record(db: &Connection) -> ([u8; 16], i64, i64, String, i64) {
    db.query_row(
        "SELECT instance_id, owner_epoch, sequence, kind, settled FROM native_operations",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .unwrap()
}

#[test]
fn d04_committed_token_survives_lost_reply_and_owner_death() {
    let fixture = Fixture::new();
    let key = token("reply-lost");
    let ram = (1_i64 << 53) + PAGE;
    let request = request("test", 2, ram, IMAGE);
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        let mut ledger = Ledger::install(Path::new(&path)).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, ram + 1, IMAGE))
            .unwrap();
        let _lost_reply = accepted(ledger.create(&key, &request, fixture.ready()).unwrap());
        emit("Create committed; response withheld");
        let _ = std::io::stdin().read_exact(&mut [0]);
        return;
    }
    let dir = private_tempdir();
    let mut child = Worker::new(
        worker_command(
            "admission::d04_committed_token_survives_lost_reply_and_owner_death",
            dir.path(),
        )
        .spawn()
        .unwrap(),
    );
    assert_eq!(child.receive(), "Create committed; response withheld");
    let db = raw(dir.path());
    let before = metadata(&db);
    let id: [u8; 16] = db
        .query_row(
            "SELECT id FROM instances WHERE token = 'reply-lost'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let setup = setup_record(&db);
    assert_eq!(setup, (id, before.owner_epoch, 1, "setup".into(), 0));
    let budgets: (i64, i64) = db
        .query_row(
            "SELECT ram_bytes, workspace_bytes FROM instances WHERE id = ?1",
            [id.as_slice()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(budgets, (ram, IMAGE));
    assert_eq!(counts(&db), (1, 3, 1));
    drop(db);
    child.child.kill().unwrap();
    assert_eq!(child.child.wait().unwrap().signal(), Some(libc::SIGKILL));
    let mut ledger = Ledger::open(dir.path(), before.store_id).unwrap();
    assert_eq!(
        ledger.metadata().unwrap().owner_epoch,
        before.owner_epoch + 1
    );
    assert_eq!(
        ledger.metadata().unwrap().offer_revision,
        before.offer_revision
    );
    assert_eq!(ledger.offer().unwrap().ram().get(), ram + 1);
    let CreateOutcome::Replay(instance) = ledger.create(&key, &request, None).unwrap() else {
        panic!("reissued setup")
    };
    assert_eq!(instance.id.0, id);
    assert_eq!(instance.request, request);
    assert_eq!(instance.allocation.cores(), &fixture.cores[..2]);
    assert_eq!(instance.allocation.ram().get(), ram);
    assert_eq!(instance.allocation.pool(), &fixture.host.workspace.pool);
    assert_eq!(instance.rootfs_generation, fixture.roots[0].1);
    assert_eq!(instance.pid_limit.get(), 67);
    assert!(matches!(
        ledger.create(&key, &minimal(), None),
        Err(StoreError::TokenConflict)
    ));
    let db = raw(dir.path());
    assert_eq!(counts(&db), (1, 3, 1));
    assert_eq!(metadata(&db).state_revision, before.state_revision);
    assert_eq!(setup_record(&db), setup);
}

#[test]
fn d06_migration_preserves_the_bound_v1_store_and_rolls_back_on_error() {
    let id = StoreId::from_bytes([57; 16]);
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        // SAFETY: process-local authorizer; no recursive SQLite connection use.
        unsafe { rusqlite::auto_extension::register_auto_extension(forbid_commit_on_connect) }
            .unwrap();
        assert!(
            matches!(Ledger::open(Path::new(&path), id), Err(StoreError::Sqlite(error)) if error.sqlite_error().unwrap().extended_code == ffi::SQLITE_AUTH)
        );
        emit("migration rolled back");
        return;
    }
    let dir = private_tempdir();
    let path = dir.path().join(super::DATABASE);
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode = WAL;
CREATE TABLE metadata (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    store_uuid BLOB NOT NULL CHECK (length(store_uuid) = 16),
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch > 0),
    offer_revision INTEGER NOT NULL CHECK (offer_revision >= 0),
    state_revision INTEGER NOT NULL CHECK (state_revision >= offer_revision)
) STRICT;
CREATE TABLE offer (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    ram_bytes INTEGER NOT NULL CHECK (ram_bytes = 0),
    workspace_bytes INTEGER NOT NULL CHECK (workspace_bytes = 0)
) STRICT;
INSERT INTO offer VALUES (1, 0, 0);
PRAGMA application_id = 1398230339;
PRAGMA user_version = 1;",
    )
    .unwrap();
    db.execute(
        "INSERT INTO metadata VALUES (1, ?1, 7, 18, 19)",
        [id.as_bytes().as_slice()],
    )
    .unwrap();
    let before = metadata(&db);
    drop(db);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let old = std::fs::read(&path).unwrap();
    let mut child = Worker::new(
        worker_command(
            "admission::d06_migration_preserves_the_bound_v1_store_and_rolls_back_on_error",
            dir.path(),
        )
        .spawn()
        .unwrap(),
    );
    assert_eq!(child.receive(), "migration rolled back");
    assert!(child.child.wait().unwrap().success());
    assert_eq!(std::fs::read(path).unwrap(), old);
    let mut ledger = Ledger::open(dir.path(), id).unwrap();
    assert_eq!(
        ledger.metadata().unwrap(),
        super::Metadata {
            owner_epoch: 8,
            ..before
        }
    );
    assert_eq!(ledger.offer().unwrap(), Offer::empty());
    assert_eq!(ledger.put_offer(18, &Offer::empty()).unwrap(), 19);
}

#[test]
fn rejected_create_commit_returns_no_intent_and_requires_reopen() {
    if let Some(path) = std::env::var_os("SWACTOR_STORE_CONTRACT_CHILD") {
        DENY_COMMIT.store(false, Ordering::Relaxed);
        // SAFETY: process-local authorizer; no recursive SQLite connection use.
        unsafe { rusqlite::auto_extension::register_auto_extension(forbid_commit_on_connect) }
            .unwrap();
        let fixture = Fixture::new();
        let mut ledger = Ledger::install(Path::new(&path)).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        DENY_COMMIT.store(true, Ordering::Relaxed);
        assert!(matches!(
            ledger.create(&token("undelivered"), &minimal(), fixture.ready()),
            Err(StoreError::CommitUnresolved(_))
        ));
        assert!(matches!(
            ledger.create(&token("undelivered"), &minimal(), fixture.ready()),
            Err(StoreError::ReopenRequired)
        ));
        assert!(matches!(ledger.offer(), Err(StoreError::ReopenRequired)));
        emit("Create commit denied");
        return;
    }
    let dir = private_tempdir();
    let mut child = Worker::new(
        worker_command(
            "admission::rejected_create_commit_returns_no_intent_and_requires_reopen",
            dir.path(),
        )
        .spawn()
        .unwrap(),
    );
    assert_eq!(child.receive(), "Create commit denied");
    assert!(child.child.wait().unwrap().success());
    let db = raw(dir.path());
    assert_eq!(counts(&db), (0, 0, 0));
    let before = metadata(&db);
    assert_eq!(before.state_revision, 1);
    drop(db);
    let mut ledger = Ledger::open(dir.path(), before.store_id).unwrap();
    accepted(
        ledger
            .create(&token("undelivered"), &minimal(), Fixture::new().ready())
            .unwrap(),
    );
    assert_eq!(counts(&raw(dir.path())), (1, 2, 1));
}

#[test]
fn d06_missing_held_sibling_or_setup_intent_is_not_free_capacity() {
    let fixture = Fixture::new();
    for damage in [
        "DELETE FROM held_cpus WHERE cpu = 12",
        "DELETE FROM native_operations",
    ] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, PAGE, IMAGE))
            .unwrap();
        accepted(
            ledger
                .create(&token("damaged"), &minimal(), fixture.ready())
                .unwrap(),
        );
        let before = ledger.metadata().unwrap();
        drop(ledger);
        raw(directory.path()).execute(damage, []).unwrap();
        assert!(matches!(
            Ledger::open(directory.path(), before.store_id),
            Err(StoreError::InvalidLedger)
        ));
        assert_eq!(metadata(&raw(directory.path())), before);
    }
}

#[test]
fn d06_unsettled_terminal_or_unreadable_token_fails_before_epoch_change() {
    let fixture = Fixture::new();
    for damage in [
        "UPDATE instances SET phase = 'terminated'; DELETE FROM held_cpus;",
        "UPDATE instances SET token = CAST(x'ff' AS TEXT);",
    ] {
        let directory = private_tempdir();
        let mut ledger = Ledger::install(directory.path()).unwrap();
        ledger
            .put_offer(0, &fixture.offer(&fixture.cores, 2 * PAGE, 2 * IMAGE))
            .unwrap();
        accepted(
            ledger
                .create(&token("first"), &minimal(), fixture.ready())
                .unwrap(),
        );
        let before = ledger.metadata().unwrap();
        drop(ledger);
        let db = raw(directory.path());
        db.execute_batch(damage).unwrap();
        let sqlite_integrity: String = db
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sqlite_integrity, "ok");
        drop(db);

        assert!(matches!(
            Ledger::open(directory.path(), before.store_id),
            Err(StoreError::InvalidLedger)
        ));
        let db = raw(directory.path());
        assert_eq!(metadata(&db), before);
        assert_eq!(setup_record(&db).4, 0);
    }
}
