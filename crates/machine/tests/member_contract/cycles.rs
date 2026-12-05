use super::*;

const CYCLES: usize = 100;
const RETRY_CYCLE: usize = 50;

fn barrier(index: usize, point: &str) -> String {
    format!("cycle-{index:03}-{point}")
}

pub(super) async fn member(service: &Service, clock: &EngineHandle) {
    let known = instance(&read("smoke-id"));
    wait_async(service, clock, known, "cycles-begin").await;
    let failed = create(service, clock, "cycle-failed-setup").await;
    let failure = status(service, clock, failed, Phase::Terminated).await;
    assert!(
        failure
            .stored
            .startup_error
            .as_deref()
            .is_some_and(|reason| reason.contains("launcher"))
    );
    assert!(!failure.exec_busy && !failure.worker_lost);
    mark("cycles-failed-removed", hex(&failed.0));
    wait_async(service, clock, failed, "cycles-launcher-back").await;

    for index in 0..CYCLES {
        let id = create(service, clock, &barrier(index, "token")).await;
        status(service, clock, id, Phase::Running).await;
        let mut exec = start(service, clock, id, &[PROBE, "hold"]).await;
        let Some(ExecEvent::Output(frame)) = exec.next().await.unwrap() else {
            panic!("missing Exec witness");
        };
        assert_eq!(frame.bytes(), b"in-flight\n");
        mark(&barrier(index, "started"), hex(&id.0));
        wait_async(service, clock, id, &barrier(index, "cancel")).await;
        drop(exec);
        let deadline = Instant::now() + LIMIT;
        while service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap()
            .exec_busy
        {
            assert!(
                Instant::now() < deadline,
                "cycle {index} cancellation never settled"
            );
        }
        assert_eq!(
            execute(service, clock, id, &[PROBE, "127"]).await,
            (vec![], vec![], ExecEnd::Exited(127))
        );
        mark(&barrier(index, "cancelled"), b"yes");
        wait_async(service, clock, id, &barrier(index, "terminate")).await;
        if index == RETRY_CYCLE {
            assert_eq!(
                service
                    .terminate(budget(clock), id)
                    .unwrap()
                    .receive()
                    .await
                    .unwrap(),
                Phase::ShuttingDown
            );
            let deadline = Instant::now() + LIMIT;
            loop {
                let status = service
                    .describe(budget(clock), id)
                    .unwrap()
                    .receive()
                    .await
                    .unwrap();
                assert_eq!(status.stored.instance.phase, Phase::ShuttingDown);
                if status
                    .stored
                    .cleanup_error
                    .as_deref()
                    .is_some_and(|error| error.contains("Busy"))
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "busy image did not produce a diagnostic"
                );
            }
            mark("cycle-busy", b"yes");
            wait_async(service, clock, id, "cycle-unpinned").await;
        }
        terminate(service, clock, id).await;
        let after = status(service, clock, id, Phase::Terminated).await;
        assert!(!after.exec_busy && !after.worker_lost);
        mark(&barrier(index, "removed"), b"yes");
        wait_async(service, clock, id, &barrier(index, "observed")).await;
    }
}

fn fd_targets(process: Pid) -> Option<Vec<PathBuf>> {
    let mut targets = Vec::new();
    for entry in fs::read_dir(format!("/proc/{}/fd", process.as_raw_pid())).unwrap() {
        // A transient descriptor may close during the enumeration.
        targets.push(fs::read_link(entry.unwrap().path()).ok()?);
    }
    targets.sort_unstable();
    Some(targets)
}

fn loops() -> String {
    checked(
        "/bin/losetup",
        &["--list", "--noheadings", "--output", "NAME,BACK-FILE"],
    )
}

fn assert_quiescent(group: &Path, member: Pid, owner: Pid, baseline: (&[PathBuf], &[PathBuf])) {
    let dirs: Vec<_> = fs::read_dir(group)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.file_name())
        .collect();
    assert_eq!(dirs, [OsString::from("manager")]);
    assert_eq!(pids(&group.join("manager")), [member]);
    assert_eq!(fs::read_dir(MOUNTS).unwrap().count(), 0);
    assert!(
        !fs::read_to_string("/proc/self/mountinfo")
            .unwrap()
            .lines()
            .any(|line| {
                line.split_whitespace()
                    .nth(4)
                    .is_some_and(|target| target.starts_with("/state/mounts/"))
            })
    );
    assert!(loops().is_empty());
    assert!(
        fs::read_dir(POOL)
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == "lost+found")
    );
    let unresolved: (u64, u64) = sql().query_one(
        "SELECT (SELECT count(*) FROM native_operations WHERE settled=0), (SELECT count(*) FROM held_cpus)",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(unresolved, (0, 0));
    let deadline = Instant::now() + LIMIT;
    loop {
        let state = (fd_targets(member), fd_targets(owner));
        if (state.0.as_deref(), state.1.as_deref()) == (Some(baseline.0), Some(baseline.1)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "quiescent descriptors changed: {state:?}; baseline {baseline:?}"
        );
        std::thread::yield_now();
    }
}

pub(super) fn controller(group: &Path) {
    marker("sat-clean");
    let start = Instant::now();
    let member = pid(MACHINE);
    let owner = pid(OWNER);
    let baseline = wait(
        || Some((fd_targets(member)?, fd_targets(owner)?)),
        "descriptor baseline",
    );
    assert_quiescent(group, member, owner, (&baseline.0, &baseline.1));
    let displaced = Path::new("/state/launcher-cycle-offline");
    fs::rename(LAUNCHER, displaced).unwrap();
    mark("cycles-begin", b"yes");
    let failed = marker("cycles-failed-removed");
    assert_removed(group, &failed);
    assert_quiescent(group, member, owner, (&baseline.0, &baseline.1));
    fs::rename(displaced, LAUNCHER).unwrap();
    mark("cycles-launcher-back", b"yes");

    for index in 0..CYCLES {
        let id = marker(&barrier(index, "started"));
        let leaf = group.join(&id);
        let init = watch_pid(inner_pid(&leaf, 1));
        let command = watch_pid(inner_pid(&leaf, 2));
        let tree: Vec<_> = pids(&leaf).into_iter().map(watch_pid).collect();
        assert!(!exited(&init) && !exited(&command));
        assert_eq!(ledger(&id), ("running".into(), 1));
        assert!(Path::new(POOL).join(format!("{id}.img")).is_file());
        let workspace = Path::new(MOUNTS).join(&id).join("data");
        let pin = (index == RETRY_CYCLE).then(|| File::open(workspace).unwrap());
        mark(&barrier(index, "cancel"), b"yes");
        marker(&barrier(index, "cancelled"));
        assert!(exited(&command) && !exited(&init));
        mark(&barrier(index, "terminate"), b"yes");
        if let Some(pin) = pin {
            marker("cycle-busy");
            assert!(exited(&init));
            assert_eq!(ledger(&id), ("shutting_down".into(), 1));
            assert!(Path::new(POOL).join(format!("{id}.img")).is_file());
            drop(pin);
            mark("cycle-unpinned", b"yes");
        }
        marker(&barrier(index, "removed"));
        assert!(tree.iter().all(exited));
        assert_removed(group, &id);
        assert_quiescent(group, member, owner, (&baseline.0, &baseline.1));
        println!("L12 cycle {index:03} {id}: command and init exited; native and ledger quiescent");
        mark(&barrier(index, "observed"), b"yes");
    }
    println!(
        "L12 {CYCLES} create/Exec/cancel/Terminate cycles, failed setup and busy cleanup retry; per-cycle fd baselines {}/{} ({:?})",
        baseline.0.len(),
        baseline.1.len(),
        start.elapsed()
    );
}
