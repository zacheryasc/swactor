use super::*;

const TOKEN: &str = "p07-split";

/// The fixture init withholds the duplicate Ready's last two bytes until Exec.
/// The completed replay must be ignored with framing preserved, and the valid
/// command response must surface as the exact terminal result.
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
    mark("p07-split-instance", hex(&id.0));
    status(service, clock, id, Phase::Running).await;
    let (out, err, end) = execute(service, clock, id, &[PROBE, "127"]).await;
    assert!(
        out.is_empty() && err.is_empty(),
        "unexpected streams: {out:?} {err:?}"
    );
    assert_eq!(end, ExecEnd::Exited(7));
    terminate(service, clock, id).await;
    mark("p07-split-terminal", b"exit-7");
}

pub(super) fn controller(contract: &str) {
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        format!("{contract}\n")
    );
    install_fixture();
    mark("scenario", b"p07-split");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let workspace = watch_pid(pid(OWNER));

    let id = marker("p07-split-instance");
    marker("p07-split-terminal");
    assert_removed(&group, &id);
    assert!(!exited(&workspace));
    systemctl(&["stop", MACHINE, OWNER]);
    println!(
        "P07 split Ready: suffix gated on Exec, completed replay ignored, exact exit 7, verified cleanup"
    );
    println!("SWACTOR_P07_OK");
}
