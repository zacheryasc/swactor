use super::*;

const TOKEN: &str = "l11-bad";
const RECOVER: &str = "l11-recover";

/// The fixture init answers Ready and then, on the first Exec, replaces its
/// ExecStarted response with control that cannot be framed. The member must
/// classify this as a lost init, keep the allocation until teardown, and never
/// turn it into an exit status or a re-dispatch.
pub(super) async fn member(member: &Member, clock: &EngineHandle, pool: WorkspacePoolId) {
    let service = member.service();
    let (_, policy) = ready(service).await;
    let cores: Vec<_> = policy
        .capacity
        .topology
        .cores()
        .iter()
        .filter(|core| core.eligible)
        .take(2)
        .map(|core| core.identity.clone())
        .collect();
    assert_eq!(cores.len(), 2);
    let offer = Offer::new(
        cores,
        Bytes::new(RAM * 2).unwrap(),
        Bytes::new(IMAGE * 2).unwrap(),
        pool,
    )
    .unwrap();
    service
        .put_offer(budget(clock), 0, offer)
        .unwrap()
        .receive()
        .await
        .unwrap();

    let id = create(service, clock, TOKEN).await;
    mark("l11-bad-instance", hex(&id.0));
    let running = status(service, clock, id, Phase::Running).await;
    let allocation = running.stored.instance.allocation.clone();
    // Independent of the ledger record, read the live durable hold while the
    // instance is actually running.
    assert_eq!(ledger(&hex(&id.0)), ("running".into(), 1));

    let (out, err, end) = execute(service, clock, id, &[PROBE, "127"]).await;
    let ExecEnd::InitLost(reason) = end else {
        panic!(
            "malformed init control was not a lost init: stdout={out:?} stderr={err:?} end={end:?}"
        );
    };
    assert!(reason.contains("machine frame"), "{reason}");
    // The hold must still be present at this point in the loss, not merely
    // absent from a later history.
    let during = ledger(&hex(&id.0));
    assert!(
        during == ("shutting_down".into(), 1) || during == ("terminated".into(), 0),
        "{during:?}"
    );

    let finished = status(service, clock, id, Phase::Terminated).await;
    assert!(
        finished
            .stored
            .startup_error
            .as_deref()
            .is_some_and(|why| why.contains("machine frame")),
        "{:?}",
        finished.stored.startup_error,
    );
    assert_eq!(finished.stored.instance.allocation, allocation);
    assert_eq!(ledger(&hex(&id.0)), ("terminated".into(), 0));
    mark("l11-bad-cleaned", hex(&id.0));

    // The controller restores the real trusted init in place. The same member
    // process must refresh and then serve a genuine guest command.
    wait_async(service, clock, id, "l11-bad-init-restored").await;
    assert!(matches!(
        member.refresh(budget(clock)).await.unwrap().readiness,
        HostReadiness::Ready(_)
    ));
    let recovered = create(service, clock, RECOVER).await;
    status(service, clock, recovered, Phase::Running).await;
    assert_eq!(
        execute(service, clock, recovered, &[PROBE, "127"]).await.2,
        ExecEnd::Exited(127)
    );
    terminate(service, clock, recovered).await;
    mark("l11-bad-recovered", hex(&recovered.0));
}

pub(super) fn controller(contract: &str) {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        format!("{contract}\n")
    );
    install_fixture();
    mark("scenario", b"l11-bad");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));

    let id = marker("l11-bad-instance");
    marker("l11-bad-cleaned");
    fs::copy(
        "/bin/swactor-machine-init-real",
        "/bin/swactor-machine-init",
    )
    .unwrap();
    mark("l11-bad-init-restored", b"yes");
    assert_removed(&group, &id);
    let recovered = marker("l11-bad-recovered");
    assert_removed(&group, &recovered);
    assert_eq!(ledger(&id), ("terminated".into(), 0));
    assert!(!exited(&workspace));
    systemctl(&["stop", MACHINE, OWNER]);
    println!(
        "L11 malformed init control: InitLost diagnosed, native teardown completed, and a fresh token ran in the same member"
    );
    println!("SWACTOR_L11_OK");
}
