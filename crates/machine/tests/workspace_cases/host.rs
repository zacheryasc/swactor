use std::sync::Arc;
use std::time::Duration;

use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};
use swactor_machine::linux::host::{Host, RootfsRegistration, Sandbox};
use swactor_machine::model::{CreateRequest, CreateToken, Offer, Phase, RootfsId, WorkspacePoolId};
use swactor_machine::protocol::workspace::AUDIT_PAGE_SIZE;
use swactor_machine::service::{Budget, HostReadiness, Limits, Service, ServiceError};
use swactor_machine::store::{Ledger, RootfsGeneration, StoreError};

use super::*;

const CASE: &str = "host-readiness";
const ROOT: &str = "/sys/fs/cgroup";
const CAP_BYTES: u64 = 192 * 1024 * 1024;
const ADMIN_BYTES: u64 = 256 * 1024 * 1024;
const GENERATION: RootfsGeneration = RootfsGeneration([0x63; 16]);
const PROBE_EXEC: &str = "/bin/sandbox-ready";
const LAUNCHER: &str = "swactor-machine-launch";
const TOKEN: &str = "retry-after-launcher-install";
const REQUEST_BYTES: i128 = 64 * 1024 * 1024;

fn fixture_rootfs(path: &Path) {
    mkdir(path, 0o755);
    for name in ["work", "proc", "dev"] {
        mkdir(&path.join(name), 0o755);
    }
    fs::copy(PROBE_EXEC, path.join("arch")).unwrap();
    fs::write(path.join(".swactor-init"), []).unwrap();
}

fn barrier(next: &str) {
    println!("SWACTOR_HOST_STAGE={next}");
    io::stdout().flush().unwrap();
    assert_ne!(io::stdin().read_line(&mut String::new()).unwrap(), 0);
}

#[test]
#[ignore = "fixture-only unprivileged readiness process"]
fn host_refresh_member() {
    require_guest();
    assert_eq!(rustix::process::geteuid().as_raw(), MEMBER);
    let home = Path::new("/state").join(CASE);
    let id = RootfsId("fixture".into());
    let registration =
        RootfsRegistration::new(id.clone(), GENERATION, home.join("rootfs"), "arch").unwrap();
    let host = Arc::new(Host {
        delegated_cgroup: Path::new(ROOT).join(CASE).join("delegated"),
        pid_limit: 47.try_into().unwrap(),
        sandbox: Sandbox::new("/bin/bwrap", PROBE_EXEC, vec![registration]),
        launcher: home.join(LAUNCHER),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: WorkspacePoolId {
            directory: Path::new("/pool").join(CASE),
            filesystem_uuid: POOL_UUID,
            directory_inode: std::env::var("SWACTOR_VM_POOL_INODE")
                .unwrap()
                .parse()
                .unwrap(),
        },
    });
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let backend = TokioBackend::new(TokioConfig::default()).unwrap();
    let engine = Engine::new(parts, backend).unwrap();
    let ledger = Ledger::install(&home.join("member")).unwrap();
    let metadata = ledger.metadata().unwrap();
    println!("SWACTOR_HOST_STORE={}", hex(metadata.store_id.as_bytes()));
    barrier("store-created");
    let handle = engine.handle();
    let tasks = engine.task_spawner();
    let (service, work, _owner) =
        Service::start(&runtime, &handle, ledger, None, Limits::default()).unwrap();
    let mut fence_inbox = work.fence;
    tasks.spawn(async move {
        // The controller releases the installation barrier only after the
        // real workspace daemon returned the matching startup Fence.
        let fence = fence_inbox.recv().await.unwrap();
        assert_eq!(fence.metadata(), metadata);
        fence.verified(metadata.store_id, metadata.owner_epoch, Box::new([]));
    });
    let status = service.host_status();
    let budget = || Budget::from_remaining(&handle, Duration::from_secs(5)).unwrap();
    let probe = |sequence| {
        let budget = budget();
        let (host, service, handle) = (host.clone(), service.clone(), handle.clone());
        let completion = ActorCompletion::new();
        let send = completion.clone();
        tasks.spawn(async move {
            let _ = send.complete(host.refresh(&service, &handle, budget).await);
        });
        let snapshot = completion
            .wait_deadline(Duration::from_secs(6))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.refresh, sequence);
        assert_eq!(snapshot, *status.borrow());
        match snapshot.readiness {
            HostReadiness::Ready(policy) => Ok(policy),
            HostReadiness::Unready(reason) => Err(reason),
            HostReadiness::Probing => panic!("refresh returned without a settled result"),
        }
    };
    let create = || {
        let request = CreateRequest::new(id.clone(), 1, REQUEST_BYTES, REQUEST_BYTES).unwrap();
        let reply = service
            .create(budget(), CreateToken(TOKEN.into()), request)
            .unwrap();
        let completion = ActorCompletion::new();
        let send = completion.clone();
        tasks.spawn(async move {
            let _ = send.complete(reply.receive().await);
        });
        completion.wait_deadline(Duration::from_secs(6)).unwrap()
    };
    let missing = probe(1).unwrap_err();
    assert!(
        missing.starts_with("cgroup: cpuset not delegated"),
        "{missing}"
    );
    println!("L11 missing prerequisite: {missing}");
    barrier("missing-cpuset");

    let ready = probe(2).unwrap();
    assert_eq!(ready.rootfs, [(id.clone(), GENERATION)]);
    assert_eq!(ready.pid_limit.get(), 47);
    let cores = ready.capacity.topology.cores();
    assert!(!cores.is_empty() && cores.iter().all(|core| core.eligible));
    let siblings = cores
        .iter()
        .flat_map(|core| core.identity.siblings())
        .map(|id| id.0)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(siblings, [0, 1, 2, 3].into_iter().collect());
    for core in cores {
        // Compare the exact group with the kernel's original sibling file,
        // not with the mask used by the placement model.
        let actual = core
            .identity
            .siblings()
            .iter()
            .map(|cpu| cpu.0)
            .collect::<Vec<_>>();
        for cpu in &actual {
            let source = fs::read_to_string(format!(
                "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
            ))
            .unwrap();
            let mut expected = Vec::new();
            for item in source.trim().split(',') {
                if let Some((first, last)) = item.split_once('-') {
                    expected.extend(first.parse::<u32>().unwrap()..=last.parse::<u32>().unwrap());
                } else {
                    expected.push(item.parse::<u32>().unwrap());
                }
            }
            assert_eq!(actual, expected);
        }
    }
    assert_eq!(ready.capacity.ram_ceiling.get() as u64, CAP_BYTES);
    assert_eq!(
        ready.capacity.workspace.administrative_limit.get() as u64,
        ADMIN_BYTES
    );
    let filesystem = rustix::fs::statvfs("/pool").unwrap();
    assert_eq!(
        ready.capacity.workspace.filesystem_ceiling.get() as u64,
        filesystem.f_blocks * filesystem.f_frsize
    );
    println!(
        "L11 recovered in member {}: {:?}",
        std::process::id(),
        ready.capacity
    );
    let offer = Offer::new(
        cores.iter().map(|core| core.identity.clone()).collect(),
        Bytes::new(REQUEST_BYTES).unwrap(),
        Bytes::new(REQUEST_BYTES).unwrap(),
        host.workspace_pool.clone(),
    )
    .unwrap();
    let reply = service
        .put_offer(budget(), metadata.offer_revision, offer)
        .unwrap();
    let completion = ActorCompletion::new();
    let send = completion.clone();
    tasks.spawn(async move {
        let _ = send.complete(reply.receive().await);
    });
    assert_eq!(
        completion
            .wait_deadline(Duration::from_secs(6))
            .unwrap()
            .unwrap(),
        metadata.offer_revision + 1
    );
    barrier("ready");

    let missing = probe(3).unwrap_err();
    let missing_launcher = format!("launch: launcher at {}: ", host.launcher.display());
    assert!(
        missing.starts_with(&missing_launcher) && missing.ends_with("(os error 2)"),
        "{missing}"
    );
    assert!(matches!(
        create(),
        Err(ServiceError::Store(StoreError::Unready))
    ));
    println!("L11 missing launcher: {missing}");
    barrier("missing-launcher");

    assert_eq!(probe(4).unwrap(), ready);
    let accepted = create().unwrap();
    assert!(!accepted.replay);
    assert_eq!(accepted.phase, Phase::Pending);
    // No native setup is run in this admission-only check. Keep the work
    // inbox alive until the controller has inspected the committed intent.
    barrier("launcher-reinstalled");
    drop(work.setup);

    let restricted = probe(5).unwrap();
    let topology = restricted.capacity.topology.cores();
    assert_eq!(topology.len(), cores.len());
    for (before, after) in cores.iter().zip(topology) {
        assert_eq!(before.identity, after.identity);
        assert_eq!(
            after.eligible,
            after.identity.siblings().iter().all(|cpu| cpu.0 <= 1)
        );
    }
    assert!(
        host.sandbox
            .open_rootfs(&id, RootfsGeneration([0x64; 16]))
            .is_err()
    );
    println!(
        "M07 restricted topology: {:?}",
        restricted.capacity.topology
    );
    barrier("restricted");

    let changed = probe(6).unwrap_err();
    assert!(
        changed.starts_with("sandbox: ") && changed.contains("replaced"),
        "{changed}"
    );
    println!("W07 rootfs refusal: {changed}");
    barrier("rootfs-rejected");

    let changed = probe(7).unwrap_err();
    assert!(
        changed.starts_with("workspace: registered pool"),
        "{changed}"
    );
    println!("W07 pool refusal: {changed}");
    barrier("pool-rejected");
    assert_eq!(probe(8).unwrap(), restricted);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_m07_l11_w07_refresh_real_host_without_restarting_member() {
    let fixture = Fixture::directories(CASE, 0);
    let member_state = fixture.home.join("member");
    mkdir(&member_state, 0o700);
    std::os::unix::fs::chown(&member_state, Some(MEMBER), Some(MEMBER)).unwrap();
    let rootfs = fixture.home.join("rootfs");
    let old_rootfs = fixture.home.join("rootfs-registered");
    fixture_rootfs(&rootfs);
    let launcher = fixture.home.join(LAUNCHER);
    let install_launcher = || {
        fs::copy("/bin/swactor-machine-launch", &launcher).unwrap();
    };
    install_launcher();
    let native_loops = loop_list();
    fs::write(
        Path::new(ROOT).join("cgroup.subtree_control"),
        "+cpuset +memory +pids",
    )
    .unwrap();
    let ancestor = Path::new(ROOT).join(CASE);
    let delegated = ancestor.join("delegated");
    let manager = delegated.join("manager");
    fs::create_dir(&ancestor).unwrap();
    fs::write(ancestor.join("memory.max"), CAP_BYTES.to_string()).unwrap();
    fs::write(
        ancestor.join("cgroup.subtree_control"),
        "+cpuset +memory +pids",
    )
    .unwrap();
    fs::create_dir(&delegated).unwrap();
    fs::write(delegated.join("cgroup.subtree_control"), "+memory +pids").unwrap();
    fs::create_dir(&manager).unwrap();
    for path in [&delegated, &delegated.join("cgroup.procs")] {
        std::os::unix::fs::chown(path, Some(MEMBER), Some(MEMBER)).unwrap();
    }
    assert_eq!(
        fs::read_to_string(delegated.join("memory.max"))
            .unwrap()
            .trim(),
        "max"
    );
    let member = member_command("host::host_refresh_member");
    let mut shell = Command::new("/bin/sh");
    shell
        .args([
            "-c",
            "echo $$ > \"$1/cgroup.procs\" || exit 1; shift; exec \"$@\"",
            "readiness-member",
        ])
        .arg(&manager)
        .arg(member.get_program())
        .args(member.get_args())
        .env(
            "SWACTOR_VM_POOL_INODE",
            fixture.pool_id().directory_inode.to_string(),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut member = command_spawn(&mut shell).unwrap();
    let mut input = member.stdin.take().unwrap();
    let mut lines = BufReader::new(member.stdout.take().unwrap()).lines();
    let store = loop {
        let line = lines
            .next()
            .expect("member did not install its ledger")
            .unwrap();
        if let Some(store) = line.strip_prefix("SWACTOR_HOST_STORE=") {
            break store.to_owned();
        }
    };
    let key = Key {
        store: StoreId::from_bytes(unhex(&store).try_into().unwrap()),
        ..request(1, RequestOp::Fence).key
    };
    success(fixture.command("install", "serve.sock", MEMBER, &store));
    let daemon = fixture.serve_for("serve.sock", &store);
    assert_eq!(
        call(
            &daemon,
            Request {
                key,
                operation: RequestOp::Fence
            }
        ),
        ReplyOp::Fence(Ok(()))
    );
    let mut reached = |expected: &str, action: &mut dyn FnMut()| {
        loop {
            let line = lines
                .next()
                .expect("member exited before readiness barrier")
                .unwrap();
            println!("{line}");
            if let Some(stage) = line.trim().strip_prefix("SWACTOR_HOST_STAGE=") {
                assert_eq!(stage, expected);
                break;
            }
        }
        action();
        input.write_all(b"\n").unwrap();
    };
    reached("store-created", &mut || {});
    reached("missing-cpuset", &mut || {
        fs::write(delegated.join("cgroup.subtree_control"), "+cpuset").unwrap();
    });
    reached("ready", &mut || {
        fs::remove_file(&launcher).unwrap();
    });
    let member_database = || {
        Connection::open_with_flags(
            member_state.join("ledger.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    };
    reached("missing-launcher", &mut || {
        let db = member_database();
        assert_eq!(
            db.query_row(
                "SELECT (SELECT count(*) FROM instances), (SELECT count(*) FROM held_cpus), \
             (SELECT count(*) FROM native_operations)",
                [],
                |row| Ok((
                    row.get::<_, u64>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, u64>(2)?
                )),
            )
            .unwrap(),
            (0, 0, 0)
        );
        install_launcher();
    });
    reached("launcher-reinstalled", &mut || {
        let db = member_database();
        assert_eq!(db.query_row(
            "SELECT phase, ram_bytes, workspace_bytes, \
             EXISTS(SELECT 1 FROM held_cpus WHERE instance_id = i.id), \
             (SELECT count(*) FROM native_operations WHERE instance_id = i.id AND kind = 'setup' AND settled = 0) \
             FROM instances i WHERE token = ?1",
            [TOKEN], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?,
                row.get::<_, bool>(3)?, row.get::<_, u64>(4)?)),
        ).unwrap(), ("pending".into(), REQUEST_BYTES as i64, REQUEST_BYTES as i64, true, 1));
        fs::write(delegated.join("cpuset.cpus"), "0-1").unwrap();
    });
    reached("restricted", &mut || {
        fs::rename(&rootfs, &old_rootfs).unwrap();
        fixture_rootfs(&rootfs);
    });
    let old_pool = fixture.pool.with_extension("registered");
    reached("rootfs-rejected", &mut || {
        fs::remove_dir_all(&rootfs).unwrap();
        fs::rename(&old_rootfs, &rootfs).unwrap();
        fs::rename(&fixture.pool, &old_pool).unwrap();
        mkdir(&fixture.pool, 0o700);
        fs::write(fixture.pool.join("sentinel"), SENTINEL).unwrap();
    });
    reached("pool-rejected", &mut || {
        let sentinel = fixture.pool.join("sentinel");
        assert_eq!(fs::read(&sentinel).unwrap(), SENTINEL);
        fs::remove_file(sentinel).unwrap();
        fs::remove_dir(&fixture.pool).unwrap();
        fs::rename(&old_pool, &fixture.pool).unwrap();
    });
    for line in lines {
        println!("{}", line.unwrap());
    }
    assert!(child_wait(&mut member).unwrap().success());
    let wrong_namespace = Request {
        key: Key { sequence: 9, ..key },
        operation: RequestOp::Probe {
            expected_pool: fixture.pool_id(),
            mount_namespace: fs::metadata("/proc/self/ns/mnt").unwrap().ino() + 1,
        },
    };
    assert_eq!(
        call(&daemon, wrong_namespace),
        ReplyOp::Probe(Err(FailureCode::OwnershipMismatch))
    );
    let journal = prepare::read_journal(&fixture);
    assert_eq!(
        journal
            .query_one(
                "SELECT store_uuid, owner_epoch, (SELECT count(*) FROM instances) FROM binding",
                [],
                |row| Ok((
                    row.get::<_, [u8; 16]>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, u64>(2)?
                )),
            )
            .unwrap(),
        (*key.store.as_bytes(), key.owner_epoch, 0)
    );
    assert!(entries(&fixture.pool).is_empty());
    assert!(entries(&fixture.mounts).is_empty());
    assert_eq!(loop_list(), native_loops);
    for path in [manager, delegated, ancestor] {
        fs::remove_dir(path).unwrap();
    }
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_recovery_audit_pages_partial_journal_and_refuses_unbound_entries() {
    let fixture = Fixture::new("workspace-audit");
    // Seed recoverable intent-only rows, without claiming any native effect.
    let db = Connection::open(fixture.state.join("workspace.sqlite3")).unwrap();
    let instances = [1, 2, 4, 5, 6, 7].map(|byte| InstanceId([byte; 16]));
    for id in instances {
        db.execute(
            "INSERT INTO instances (instance, state, image_bytes, prepare_epoch, prepare_seq)
             VALUES (?1, 1, ?2, 1, 1)",
            params![id.0, prepare::IMAGE_BYTES],
        )
        .unwrap();
    }
    db.close().unwrap();
    let daemon = fixture.serve("serve.sock");
    let removed = InstanceId([3; 16]);
    assert!(matches!(
        call(&daemon, request(9, RequestOp::Remove(removed))),
        ReplyOp::Remove(id, Ok(_)) if id == removed
    ));
    let pool = fixture.pool_id();
    let namespace = fs::metadata("/proc/thread-self/ns/mnt").unwrap().ino();
    let audit = |expected_pool, mount_namespace, after| {
        let operation = RequestOp::Audit {
            expected_pool,
            mount_namespace,
            after,
        };
        let ReplyOp::Audit { result, .. } = call(&daemon, request(1, operation)) else {
            unreachable!("audit request is correlated");
        };
        result
    };
    let fence = || {
        assert_eq!(
            call(&daemon, request(1, RequestOp::Fence)),
            ReplyOp::Fence(Ok(()))
        )
    };

    assert_eq!(
        audit(pool, namespace, None),
        Err(FailureCode::RecoveryPending)
    );
    fence();
    assert_eq!(
        audit(pool, namespace + 1, None),
        Err(FailureCode::OwnershipMismatch)
    );
    let wrong_pool = PoolId {
        directory_inode: pool.directory_inode + 1,
        ..pool
    };
    assert_eq!(
        audit(wrong_pool, namespace, None),
        Err(FailureCode::OwnershipMismatch)
    );
    assert_eq!(
        audit(pool, namespace, Some(instances[0])),
        Err(FailureCode::RecoveryPending)
    );
    let page = audit(pool, namespace, None).unwrap();
    let first: Vec<_> = page
        .entries
        .into_iter()
        .flatten()
        .map(|entry| {
            assert_eq!(entry.filesystem_uuid, None);
            entry.instance
        })
        .collect();
    assert_eq!(first, instances[..AUDIT_PAGE_SIZE]);
    assert_eq!(
        audit(pool, namespace, None),
        Err(FailureCode::RecoveryPending)
    );
    let after = first.last().copied();
    let terminal = audit(pool, namespace, after).unwrap();
    let rest: Vec<_> = terminal
        .entries
        .into_iter()
        .flatten()
        .map(|entry| entry.instance)
        .collect();
    assert_eq!(rest, instances[AUDIT_PAGE_SIZE..]);

    for orphan in [fixture.image(SECONDARY), fixture.mount(SECONDARY)] {
        let image = orphan.extension().is_some();
        if image {
            fs::write(&orphan, SENTINEL).unwrap();
        } else {
            mkdir(&orphan, 0o755);
        }
        fence();
        audit(pool, namespace, None).unwrap();
        assert_eq!(
            audit(pool, namespace, after),
            Err(FailureCode::OwnershipMismatch)
        );
        if image {
            assert_eq!(fs::read(&orphan).unwrap(), SENTINEL);
            fs::remove_file(&orphan).unwrap();
        } else {
            assert!(orphan.is_dir());
            fs::remove_dir(&orphan).unwrap();
        }
    }
}
