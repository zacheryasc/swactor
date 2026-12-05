use super::{workspace_bounds::assert_loops, *};

const LOG_DIR: &str = "/state/launch-recorder";
const LOG: &str = "/state/launch-recorder/starts";

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let (_, policy) = ready(service).await;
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

    let blocked = create(service, clock, "recorder-blocked").await;
    let failed = status(service, clock, blocked, Phase::Terminated).await;
    let error = failed.stored.startup_error.unwrap();
    assert!(error.contains("launch recorder: open start log"), "{error}");
    println!("launch recorder failure: {error}");
    mark("recorder-blocked", hex(&blocked.0));
    wait_async(service, clock, blocked, "recorder-log-ready").await;

    let id = create(service, clock, "recorder-control").await;
    status(service, clock, id, Phase::Running).await;
    assert_eq!(
        execute(
            service,
            clock,
            id,
            &["/bin/sh", "-c", "printf 'A\\000B'; printf err >&2; exit 7"]
        )
        .await,
        (b"A\0B".to_vec(), b"err".to_vec(), ExecEnd::Exited(7))
    );
    println!("launch recorder control: Running; stdout=410042 stderr=657272 exit=7");
    terminate(service, clock, id).await;
    mark("recorder-done", hex(&id.0));
}

pub(super) fn controller() {
    require_guest(0);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "launch-recorder\n"
    );
    install_fixture();
    fs::copy("/bin/launch-recorder", LAUNCHER).unwrap();
    fs::create_dir(LOG_DIR).unwrap();
    fs::set_permissions(LOG_DIR, Permissions::from_mode(0o755)).unwrap();
    mark("scenario", b"launch-recorder");
    systemctl(&["start", MACHINE]);
    let group = PathBuf::from(marker("unit-cgroup"));
    let blocked = marker("recorder-blocked");
    absent(Path::new(LOG));
    assert_removed(&group, &blocked);
    assert_loops(&[]);

    File::create_new(LOG).unwrap();
    std::os::unix::fs::chown(LOG, Some(1000), Some(1000)).unwrap();
    fs::set_permissions(LOG, Permissions::from_mode(0o600)).unwrap();
    let before = fs::metadata(LOG).unwrap();
    mark("recorder-log-ready", b"yes");
    let control = marker("recorder-done");
    systemctl(&["stop", MACHINE, OWNER]);
    let after = fs::metadata(LOG).unwrap();
    assert_eq!((before.dev(), before.ino()), (after.dev(), after.ino()));
    assert_eq!(fs::read(LOG).unwrap(), b"launch\n");
    assert_removed(&group, &control);
    assert_loops(&[]);
    println!(
        "launch recorder evidence: blocked={blocked} control={control} dev={} inode={} records=1",
        after.dev(),
        after.ino()
    );
    println!("SWACTOR_LAUNCH_RECORDER_OK");
}
