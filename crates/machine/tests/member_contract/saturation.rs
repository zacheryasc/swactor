use super::*;
use swactor_machine::service::Limits;

const RESPONSE_LIMIT: Duration = Duration::from_secs(3);

async fn active(service: &Service, clock: &EngineHandle, name: &str) -> InstanceId {
    let id = create(service, clock, name).await;
    status(service, clock, id, Phase::Running).await;
    id
}

pub(super) async fn member(service: &Service, clock: &EngineHandle) {
    let cancel = active(service, clock, "saturation-cancel").await;
    let stop = active(service, clock, "saturation-stop").await;
    let healthy = active(service, clock, "saturation-sibling").await;
    let output = start(service, clock, cancel, &[PROBE, "disconnect"]).await;
    let mut frozen = start(service, clock, stop, &[PROBE, "hold"]).await;
    let Some(ExecEvent::Output(frame)) = frozen.next().await.unwrap() else {
        panic!("missing stop witness");
    };
    assert_eq!(frame.bytes(), b"in-flight\n");
    mark(
        "sat-active",
        format!("{} {} {}", hex(&cancel.0), hex(&stop.0), hex(&healthy.0)),
    );
    wait_async(service, clock, healthy, "sat-prepares-paused").await;
    let limits = Limits::default();
    let mut pending = Vec::with_capacity(limits.setup);
    for n in 0..limits.setup {
        pending.push(create(service, clock, &format!("saturation-pending-{n}")).await);
    }
    assert!(
        matches!(
            service
                .create(budget(clock), token("saturation-denied"), request(RAM))
                .unwrap()
                .receive()
                .await,
            Err(ServiceError::Busy)
        ),
        "setup reserve was not saturated with an unused core"
    );
    mark(
        "sat-pending",
        pending
            .iter()
            .map(|id| hex(&id.0))
            .collect::<Vec<_>>()
            .join(" "),
    );
    wait_async(service, clock, healthy, "sat-prepare-workers").await;

    // All setup workers still own their paused workspace sockets. Briefly
    // hold the remaining blocking workers so the mailbox cannot drain while
    // we observe its precise admission boundary.
    let mut release = Vec::with_capacity(BLOCKING_WORKERS - limits.setup);
    for _ in limits.setup..BLOCKING_WORKERS {
        let (ready, entered) = tokio::sync::oneshot::channel();
        let gate = ActorCompletion::new();
        assert!(
            clock
                .blocking_work_sender()
                .submit_owned((gate.clone(), ready), |(gate, ready)| {
                    let _ = ready.send(());
                    assert_eq!(
                        gate.wait_deadline(RESPONSE_LIMIT),
                        Some(()),
                        "blocking fixture owner abandoned"
                    );
                })
                .is_ok()
        );
        release.push(gate);
        entered.await.unwrap();
    }
    let cas = || service.put_offer(budget(clock), -1, Offer::empty());
    let flood: Vec<_> = (0..limits.requests).map(|_| cas().unwrap()).collect();
    assert!(matches!(cas(), Err(ServiceError::Busy)));
    // The controller has witnessed the blocked producer. Do not consume
    // its output or return any credit before cancelling.
    drop(output);
    let stop_reply = service
        .terminate(budget(clock), stop)
        .expect("Terminate needs independent admission");
    let seen = service
        .describe(budget(clock), healthy)
        .expect("status needs independent admission");
    mark("sat-reserved", b"yes");
    let deadline = Instant::now() + RESPONSE_LIMIT;
    while !fixture("sat-release").is_file() {
        assert!(
            Instant::now() < deadline,
            "controller did not release admission barrier"
        );
        tick(clock).await;
    }
    for gate in release {
        gate.complete(()).unwrap();
    }
    assert_eq!(stop_reply.receive().await.unwrap(), Phase::ShuttingDown);
    assert_eq!(
        seen.receive().await.unwrap().stored.instance.phase,
        Phase::Running
    );
    for reply in flood {
        let result = reply.receive().await;
        assert!(
            matches!(
                result,
                Err(ServiceError::Store(StoreError::OfferConflict { .. }))
            ),
            "{result:?}"
        );
    }
    let elapsed = Instant::now();
    while service
        .describe(budget(clock), cancel)
        .unwrap()
        .receive()
        .await
        .unwrap()
        .exec_busy
    {
        assert!(
            elapsed.elapsed() < RESPONSE_LIMIT,
            "cancellation did not settle while Prepare was paused"
        );
    }
    assert_eq!(
        execute(service, clock, cancel, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    assert_eq!(
        execute(service, clock, healthy, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    mark("sat-progress", b"yes");
    wait_async(service, clock, healthy, "sat-workspace-resumed").await;
    status(service, clock, stop, Phase::Terminated).await;
    for id in pending {
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        status(service, clock, id, Phase::Terminated).await;
    }
    terminate(service, clock, cancel).await;
    terminate(service, clock, healthy).await;
    mark("sat-clean", b"yes");
}

// Resume even when an assertion fails, so the outer fixture can join the owner.
pub(super) struct Paused(OwnedFd);
impl Drop for Paused {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(&self.0, Signal::CONT);
    }
}

pub(super) fn pause_workspace() -> Paused {
    let pid = pid(OWNER);
    let owner = Paused(watch_pid(pid));
    pidfd_send_signal(&owner.0, Signal::STOP).unwrap();
    let status = format!("/proc/{}/status", pid.as_raw_pid());
    wait(
        || {
            fs::read_to_string(&status)
                .unwrap()
                .lines()
                .any(|line| line.starts_with("State:\tT"))
                .then_some(())
        },
        "workspace owner stopped",
    );
    owner
}

pub(super) fn socket_count(pid: Pid) -> usize {
    fs::read_dir(format!("/proc/{}/fd", pid.as_raw_pid()))
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
        .filter(|target| {
            target
                .as_os_str()
                .as_encoded_bytes()
                .starts_with(b"socket:[")
        })
        .count()
}

pub(super) fn controller(group: &Path) {
    let active = marker("sat-active");
    let [cancel, stop, healthy]: [&str; 3] = active
        .split_whitespace()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let cancel_data = Path::new(MOUNTS).join(cancel).join("data");
    let blocked = wait(
        || {
            fs::read(cancel_data.join("disconnect-blocked"))
                .ok()
                .filter(|b| b == b"!\n")
        },
        "saturated guest pipe",
    );
    assert_eq!(blocked, b"!\n");
    absent(&cancel_data.join("disconnect-written"));
    let children = fs::read_to_string(cancel_data.join("disconnect-ready")).unwrap();
    let (ordinary, _) = children.trim().split_once(' ').unwrap();
    let ordinary = watch_pid(inner_pid(&group.join(cancel), ordinary.parse().unwrap()));
    let healthy_init = watch_pid(inner_pid(&group.join(healthy), 1));
    let leaf = group.join(stop);
    let stopped: Vec<_> = pids(&leaf).into_iter().map(watch_pid).collect();
    assert!(stopped.len() >= 2);
    fs::write(leaf.join("cgroup.freeze"), b"1").unwrap();
    wait(
        || {
            fs::read_to_string(leaf.join("cgroup.events"))
                .unwrap()
                .lines()
                .any(|line| line == "frozen 1")
                .then_some(())
        },
        "frozen saturation guest",
    );
    let member = pid(MACHINE);
    let baseline_sockets = socket_count(member);
    let owner = pause_workspace();
    mark("sat-prepares-paused", b"yes");
    let pending = marker("sat-pending");
    assert_eq!(pending.split_whitespace().count(), Limits::default().setup);
    for id in pending.split_whitespace() {
        assert_eq!(ledger(id), ("pending".into(), 1));
        absent(&group.join(id));
    }
    wait(
        || (socket_count(member) == baseline_sockets + Limits::default().setup).then_some(()),
        "all paused Prepare sockets owned",
    );
    mark("sat-prepare-workers", b"yes");
    marker("sat-reserved");
    let begin = Instant::now();
    mark("sat-release", b"yes");
    while !(stopped.iter().all(exited) && exited(&ordinary) && fixture("sat-progress").is_file()) {
        assert!(
            begin.elapsed() < RESPONSE_LIMIT,
            "reserved stop/cancel/sibling progress exceeded {RESPONSE_LIMIT:?}"
        );
        std::thread::yield_now();
    }
    assert!(!exited(&healthy_init));
    assert_eq!(ledger(stop), ("shutting_down".into(), 1));
    assert!(Path::new(POOL).join(format!("{stop}.img")).is_file());
    for id in pending.split_whitespace() {
        assert_eq!(ledger(id), ("pending".into(), 1));
    }
    println!(
        "L09 ordinary mailbox and {} setup slots full, guest writer blocked; stop, cancellation, status and sibling/reused Exec progressed in {:?} (limit {RESPONSE_LIMIT:?})",
        Limits::default().setup,
        begin.elapsed()
    );
    drop(owner);
    mark("sat-workspace-resumed", b"yes");
    marker("sat-clean");
    for id in pending.split_whitespace().chain([cancel, stop, healthy]) {
        assert_removed(group, id);
    }
    let denied: u64 = sql()
        .query_one(
            "SELECT count(*) FROM instances WHERE token='saturation-denied'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(denied, 0);
}
