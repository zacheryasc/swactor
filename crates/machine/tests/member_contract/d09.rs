//! D09: report a real commit boundary, then let the host kill the entire VM.
use std::io::{Read as _, Write as _};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;

use swactor_machine::protocol::workspace::{
    FailureCode, JournalState, Key, MAX_FRAME, Observation, PoolId, ReplyOp, Request, RequestOp,
    decode_reply, encode_request,
};

use super::native_oracle::{Row, Snapshot, d09_snapshot};
use super::*;

pub(super) const RECOVERED_GENERATION: RootfsGeneration = RootfsGeneration([0x77; 16]);

const TOKEN: &str = "d09-original-token";
const ADMISSION_READY: &str = "d09-admission-ready";
const ADMIT: &str = "d09-submit-create";
const CREATE_ACK: &str = "d09-create-ack";
const RUNNING: &str = "d09-running-exec";
const TERMINATE: &str = "d09-submit-terminate";
const TERMINATE_ACK: &str = "d09-terminate-ack";
const RELEASED: &str = "d09-confirmed-release";
const REPLAYED: &str = "d09-replayed";
const OBSERVED: &str = "d09-observed";
const LAUNCHES: &str = "d09-launch-count";
const PREPARE_BEFORE: &str = "prepare-accepted-before";
const REMOVE_BEFORE: &str = "remove-tombstone-before";
const REMOVE_SEALED: &str = "remove-seal-after";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Admission,
    Termination,
    PrepareAccepted,
    PrepareMounted,
    PrepareSeal,
    RemoveTombstone,
    RemoveUnlinked,
    RemoveSeal,
    Release,
}

impl Case {
    fn parse(name: &str) -> Self {
        match name {
            "admission" => Self::Admission,
            "termination" => Self::Termination,
            "prepare-accepted" => Self::PrepareAccepted,
            "prepare-mounted" => Self::PrepareMounted,
            "prepare-seal" => Self::PrepareSeal,
            "remove-tombstone" => Self::RemoveTombstone,
            "remove-unlinked" => Self::RemoveUnlinked,
            "remove-seal" => Self::RemoveSeal,
            "release" => Self::Release,
            _ => panic!("unknown D09 case {name}"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Admission => "admission",
            Self::Termination => "termination",
            Self::PrepareAccepted => "prepare-accepted",
            Self::PrepareMounted => "prepare-mounted",
            Self::PrepareSeal => "prepare-seal",
            Self::RemoveTombstone => "remove-tombstone",
            Self::RemoveUnlinked => "remove-unlinked",
            Self::RemoveSeal => "remove-seal",
            Self::Release => "release",
        }
    }

    fn gate(self) -> &'static str {
        match self {
            Self::Admission | Self::Release => PREPARE_BEFORE,
            Self::Termination => REMOVE_BEFORE,
            Self::PrepareAccepted => "prepare-accepted-after",
            Self::PrepareMounted => "prepare-mounted-after",
            Self::PrepareSeal => "prepare-seal-after",
            Self::RemoveTombstone => "remove-tombstone-after",
            Self::RemoveUnlinked => "remove-unlinked-after",
            Self::RemoveSeal => REMOVE_SEALED,
        }
    }

    fn starts_running(self) -> bool {
        matches!(
            self,
            Self::Termination
                | Self::RemoveTombstone
                | Self::RemoveUnlinked
                | Self::RemoveSeal
                | Self::Release
        )
    }

    fn observe(self, group: &Path, stage: &str, id: &str) -> Snapshot {
        let observed = d09_snapshot(group, self.name(), stage);
        assert_eq!(observed.len(), 1, "D09 must not admit a second instance");
        assert_eq!(observed.token(TOKEN).unwrap().id, id);
        let launches = read(LAUNCHES);
        assert_eq!(
            launches,
            if self.starts_running() {
                "launch\n"
            } else {
                ""
            },
            "native launch count"
        );
        println!(
            "D09 launch witness case={} stage={stage} invocations={}",
            self.name(),
            launches.lines().count()
        );
        observed
    }

    fn assert_cut(self, state: &Snapshot, id: &str, live_kernel: bool) {
        let row = state.row(id);
        let (phase, journal, prepare, remove, linked) = match self {
            Self::Admission => ("pending", None, None, None, false),
            Self::Termination => ("shutting_down", Some(2), Some(11), None, true),
            Self::PrepareAccepted => ("pending", Some(1), Some(0), None, false),
            Self::PrepareMounted => ("pending", Some(1), Some(9), None, true),
            Self::PrepareSeal => ("pending", Some(2), Some(11), None, true),
            Self::RemoveTombstone => ("shutting_down", Some(3), Some(11), Some(0), true),
            Self::RemoveUnlinked => ("shutting_down", Some(3), Some(11), Some(5), false),
            Self::RemoveSeal => ("shutting_down", Some(4), Some(11), Some(5), false),
            Self::Release => ("terminated", Some(4), Some(11), Some(5), false),
        };
        assert_eq!(row.phase, phase);
        assert_eq!(
            (row.workspace_state, row.prepare_step, row.remove_step),
            (journal, prepare, remove)
        );
        assert_eq!(
            (
                row.image,
                row.mountpoint,
                row.mount,
                row.loop_attached,
                row.leaf
            ),
            (
                linked,
                linked,
                linked && live_kernel,
                linked && live_kernel,
                false
            )
        );
        row.assert_operation(
            "setup",
            state.member_epoch,
            self.starts_running().then_some("ready"),
        );
        if self.starts_running() {
            row.assert_operation(
                "teardown",
                state.member_epoch,
                (self == Self::Release).then_some("removed"),
            );
            if linked && live_kernel {
                assert_eq!(row.exec_count.as_deref(), Some(b"x".as_slice()));
            }
        }
        assert_eq!(state.native_empty(), !linked);
    }
}

struct Receipt {
    id: String,
    store: String,
    member_epoch: i64,
    state_revision: i64,
    workspace_epoch: i64,
    allocation: String,
}

impl Receipt {
    fn assert_reopened(&self, reopened: &Snapshot) {
        assert_eq!(reopened.store, self.store);
        assert_eq!(reopened.member_epoch, self.member_epoch);
        assert_eq!(reopened.state_revision, self.state_revision);
        assert_eq!(reopened.workspace_epoch, self.workspace_epoch);
        assert_eq!(
            reopened.row(&self.id).allocation_text(),
            self.allocation,
            "D09 reopened core allocation differs from cut receipt"
        );
    }

    fn assert_fenced(&self, recovered: &Snapshot) {
        assert_eq!(recovered.member_epoch, self.member_epoch + 1);
        assert_eq!(recovered.workspace_epoch, self.workspace_epoch + 1);
    }
}

enum Boot {
    Cut,
    Recover(Receipt),
}

fn hex_text(text: &str) -> bool {
    text.bytes()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn boot_id() -> String {
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap()
        .trim_end()
        .into()
}

fn guest(uid: u32) -> (Case, Boot) {
    require_guest(uid);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d09\n"
    );
    let cmdline = fs::read_to_string("/proc/cmdline").unwrap();
    let parameter = |name: &str| {
        let mut values = cmdline.split_ascii_whitespace().filter_map(|part| {
            let (key, value) = part.split_once('=')?;
            (key == name).then_some(value)
        });
        let value = values
            .next()
            .unwrap_or_else(|| panic!("missing kernel parameter {name}"));
        assert!(
            values.next().is_none(),
            "duplicated kernel parameter {name}"
        );
        value
    };
    let case = Case::parse(parameter("swactor_d09_case"));
    let boot = match parameter("swactor_d09_phase") {
        "cut" => Boot::Cut,
        "recover" => {
            let id = parameter("swactor_d09_id");
            let store = parameter("swactor_d09_store");
            let previous_boot = parameter("swactor_d09_boot");
            let fields = previous_boot.split('-').map(|part| {
                assert!(hex_text(part));
                part.len()
            });
            assert!(fields.eq([8, 4, 4, 4, 12]));
            assert_ne!(
                boot_id(),
                previous_boot,
                "recovery must be a new kernel boot"
            );
            assert!(id.len() == 32 && hex_text(id));
            assert!(store.len() == 32 && hex_text(store));
            let positive = |key| {
                let value = parameter(key).parse::<i64>().unwrap();
                assert!(value > 0);
                value
            };
            let receipt = Receipt {
                id: id.into(),
                store: store.into(),
                member_epoch: positive("swactor_d09_epoch"),
                state_revision: positive("swactor_d09_state"),
                workspace_epoch: positive("swactor_d09_ws_epoch"),
                allocation: parameter("swactor_d09_allocation").into(),
            };
            assert_eq!(receipt.member_epoch, receipt.workspace_epoch);
            Boot::Recover(receipt)
        }
        other => panic!("unknown D09 phase {other}"),
    };
    (case, boot)
}

pub(super) async fn member(service: &Service, clock: &EngineHandle, pool: WorkspacePoolId) {
    let (case, boot) = guest(1000);
    let (epoch, policy) = ready(service).await;
    match boot {
        Boot::Cut => {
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
            mark(ADMISSION_READY, epoch.to_string());
            let deadline = Instant::now() + LIMIT;
            while !fixture(ADMIT).is_file() {
                assert!(
                    Instant::now() < deadline,
                    "D09 admission fixture was not staged"
                );
                tick(clock).await;
            }
            let id = create(service, clock, TOKEN).await;
            mark(CREATE_ACK, hex(&id.0));
            if case.starts_running() {
                status(service, clock, id, Phase::Running).await;
                let result = execute(
                    service,
                    clock,
                    id,
                    &[
                        "/bin/sh",
                        "-c",
                        "printf x >> /work/exec-count; printf 'd09-guest-exec\\n'",
                    ],
                )
                .await;
                assert_eq!(
                    result,
                    (b"d09-guest-exec\n".to_vec(), Vec::new(), ExecEnd::Exited(0))
                );
                mark(RUNNING, b"d09-guest-exec");
                wait_async(service, clock, id, TERMINATE).await;
                assert_eq!(
                    service
                        .terminate(budget(clock), id)
                        .unwrap()
                        .receive()
                        .await
                        .unwrap(),
                    Phase::ShuttingDown
                );
                mark(TERMINATE_ACK, b"shutting_down");
                if case == Case::Release {
                    status(service, clock, id, Phase::Terminated).await;
                    mark(RELEASED, b"terminated");
                }
            }
            // A return would run member shutdown. The host removes this kernel.
            std::future::pending::<()>().await;
        }
        Boot::Recover(receipt) => {
            assert_eq!(epoch, receipt.member_epoch + 1);
            assert!(policy.rootfs.contains(&(rootfs(), RECOVERED_GENERATION)));
            let id = instance(&receipt.id);
            status(service, clock, id, Phase::Terminated).await;
            let replay = service
                .create(budget(clock), token(TOKEN), request(RAM))
                .unwrap()
                .receive()
                .await
                .unwrap();
            assert_eq!(replay.instance_id, id);
            assert!(replay.replay && replay.phase == Phase::Terminated);
            assert!(matches!(
                service
                    .create(budget(clock), token(TOKEN), request(RAM * 2))
                    .unwrap()
                    .receive()
                    .await,
                Err(ServiceError::Store(StoreError::TokenConflict))
            ));
            assert!(matches!(
                service
                    .exec(budget(clock), id, vec![PROBE.into()])
                    .unwrap()
                    .receive()
                    .await,
                Err(ServiceError::NotRunning)
            ));
            mark(REPLAYED, &receipt.id);
            wait_async(service, clock, id, OBSERVED).await;
        }
    }
}

pub(super) fn controller() {
    let (case, boot) = guest(0);
    let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
    for (dev, mount) in [("vda", "/state"), ("vdb", POOL)] {
        assert!(
            mounts
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == Some(mount)
                    && line.contains(&format!(" - ext4 /dev/{dev} ")))
        );
    }
    for unit in [MACHINE, OWNER] {
        assert_eq!(
            systemctl(&["show", "-p", "MainPID", "--value", unit]).trim(),
            "0"
        );
    }
    let group = Path::new("/sys/fs/cgroup/system.slice").join(MACHINE);
    match boot {
        Boot::Cut => cut(case, &group),
        Boot::Recover(receipt) => recover(case, &group, &receipt),
    }
}

fn start_member(group: &Path) {
    systemctl(&["start", MACHINE]);
    assert_eq!(Path::new(&marker("unit-cgroup")), group);
}

fn probe_command() -> Command {
    let mut command = Command::new("/bin/setpriv");
    command.args([
        "--reuid=1000",
        "--regid=1000",
        "--clear-groups",
        "/bin/member_contract",
        "--ignored",
        "--exact",
        "--nocapture",
        "systemd_d09_workspace_probe",
    ]);
    command
}

fn cut(case: Case, group: &Path) -> ! {
    install_fixture();
    fs::copy("/bin/launch-witness", LAUNCHER).unwrap();
    checked(
        "/bin/setpriv",
        &[
            "--reuid=1000",
            "--regid=1000",
            "--clear-groups",
            "/bin/busybox",
            "touch",
            fixture(LAUNCHES).to_str().unwrap(),
        ],
    );
    fs::set_permissions(fixture(LAUNCHES), Permissions::from_mode(0o600)).unwrap();
    mark("scenario", b"d09-cut");
    d10::install_gate();
    if !case.starts_running() {
        d10::arm(case.gate());
    }
    start_member(group);
    let staged_epoch: i64 = marker(ADMISSION_READY).parse().unwrap();
    // Qualify native commits, not whether an unsynced test installation survived.
    // Flush only this baseline, before the member can accept a Create.
    for disk in ["/state", POOL] {
        rustix::fs::syncfs(File::open(disk).unwrap()).unwrap();
    }

    mark(ADMIT, b"yes");
    let id = marker(CREATE_ACK);
    println!(
        "D09 Create acknowledged case={} id={id} phase=pending",
        case.name()
    );
    let mut release_client = None;
    let running = if case.starts_running() {
        assert_eq!(marker(RUNNING), "d09-guest-exec");
        let live = case.observe(group, "before-terminate", &id);
        let row = live.row(&id);
        assert_eq!(row.phase, "running");
        assert!(row.image && row.mount && row.loop_attached && row.leaf);
        assert_eq!(row.exec_count.as_deref(), Some(b"x".as_slice()));
        assert_eq!(row.workspace_state, Some(2));
        row.assert_operation("setup", live.member_epoch, Some("ready"));
        let init = watch_pid(inner_pid(&group.join(&id), 1));
        assert!(!exited(&init));
        if case != Case::Release {
            d10::arm(case.gate());
        }
        mark(TERMINATE, b"yes");
        assert_eq!(marker(TERMINATE_ACK), "shutting_down");
        println!(
            "D09 Terminate acknowledged case={} id={id} phase=shutting_down",
            case.name()
        );
        if case == Case::Release {
            assert_eq!(marker(RELEASED), "terminated");
            // Confirmed release has no pending Remove to park. Use the existing
            // gate before a redundant Prepare of this same removed ID; it
            // cannot reach even the journal's tombstone check before power-off.
            d10::arm(case.gate());
            release_client = Some(command_spawn(&mut probe_command()).unwrap());
        }
        Some((init, live))
    } else {
        None
    };
    d10::reached(case.gate());
    let observed = case.observe(group, case.gate(), &id);
    case.assert_cut(&observed, &id, true);
    if let Some((init, live)) = running {
        assert!(exited(&init), "old init survived termination");
        observed.assert_extends(&live);
    }
    assert_eq!(observed.member_epoch, staged_epoch);
    assert_eq!(observed.member_epoch, observed.workspace_epoch);
    assert!(
        systemctl(&["is-active", MACHINE, OWNER])
            .lines()
            .all(|state| state == "active")
    );
    let _parked_client = release_client;
    let mut out = std::io::stdout().lock();
    let allocation = observed.row(&id).allocation_text();
    writeln!(
        out,
        "SWACTOR_D09_CUT {} {id} {} {} {} {} {} {allocation}",
        case.name(),
        observed.store,
        observed.member_epoch,
        observed.state_revision,
        observed.workspace_epoch,
        boot_id()
    )
    .unwrap();
    out.flush().unwrap();
    drop(out);
    // Do not release the workspace gate, sync the disks or stop either unit.
    let never = ActorCompletion::<()>::new();
    let _ = never.wait_deadline(LIMIT);
    panic!("host did not remove the guest at the acknowledged boundary");
}

fn assert_held(case: Case, receipt: &Receipt, held: &Snapshot) {
    receipt.assert_fenced(held);
    let row = held.row(&receipt.id);
    assert_eq!(row.phase, "shutting_down");
    assert!(!row.cpus.is_empty() && !row.leaf && !row.mount && !row.loop_attached);
    row.assert_operation(
        "setup",
        receipt.member_epoch,
        Some(if case.starts_running() {
            "ready"
        } else {
            "cancelled"
        }),
    );
    if case.starts_running() {
        row.assert_operation("teardown", receipt.member_epoch, Some("failed"));
    }
    row.assert_operation("teardown", held.member_epoch, None);
}

fn assert_same_storage(old: &Row, new: &Row) {
    assert_eq!(
        (
            new.image,
            new.mountpoint,
            new.workspace_state,
            new.prepare_step,
            new.remove_step
        ),
        (
            old.image,
            old.mountpoint,
            old.workspace_state,
            old.prepare_step,
            old.remove_step
        )
    );
    new.assert_same_journal_identity(old);
}

fn recover(case: Case, group: &Path, receipt: &Receipt) {
    // Independently reopen the journals and inventory before either service has
    // an opportunity to repair a record. The host tuple, not a guest file, is
    // the authority for which acknowledgment must have survived.
    let id = &receipt.id;
    let reopened = case.observe(group, "before-services-open", id);
    receipt.assert_reopened(&reopened);
    case.assert_cut(&reopened, id, false);
    println!(
        "SWACTOR_D09_REOPENED {} {}",
        case.name(),
        reopened.row(id).allocation_text()
    );
    stage_workspace_env(&receipt.store);
    d10::reset_gate();
    d10::install_gate();
    for name in [REPLAYED, OBSERVED, "unit-cgroup"] {
        if fixture(name).exists() {
            fs::remove_file(fixture(name)).unwrap();
        }
    }
    mark("scenario", b"d09-recover");
    if case != Case::Release {
        d10::arm(REMOVE_BEFORE);
    }
    start_member(group);

    if case != Case::Release {
        d10::reached(REMOVE_BEFORE);
        let held = case.observe(group, "fenced-but-before-removal", id);
        held.assert_extends(&reopened);
        assert_held(case, receipt, &held);
        assert_same_storage(reopened.row(id), held.row(id));
        // A preexisting Remove seal takes the verified, no-work reply path.
        // In every other case stop after the new seal, before the member has
        // received its authoritative absence/settlement receipt.
        if case == Case::RemoveSeal {
            d10::release(None);
        } else {
            d10::release(Some(REMOVE_SEALED));
            d10::reached(REMOVE_SEALED);
            let sealed = case.observe(group, "removed-but-no-member-receipt", id);
            sealed.assert_extends(&held);
            assert_held(case, receipt, &sealed);
            assert_eq!(
                (sealed.row(id).workspace_state, sealed.row(id).remove_step),
                (Some(4), Some(5))
            );
            assert!(
                sealed.native_empty(),
                "workspace sealed with surviving kernel/backing effects"
            );
            d10::release(None);
        }
    }

    assert_eq!(marker(REPLAYED), *id);
    let settled = case.observe(group, "terminated-and-create-replayed", id);
    settled.assert_extends(&reopened);
    receipt.assert_fenced(&settled);
    let cleanup_epoch = if case == Case::Release {
        receipt.member_epoch
    } else {
        settled.member_epoch
    };
    settled
        .row(id)
        .assert_operation("teardown", cleanup_epoch, Some("removed"));
    assert!(settled.native_empty());
    assert_removed(group, id);
    if case == Case::Release {
        assert_eq!(
            settled.state_revision, receipt.state_revision,
            "confirmed release applied twice"
        );
    }
    let proof = command_output(&mut probe_command()).unwrap();
    assert!(
        proof.status.success(),
        "workspace exclusion probe failed: {proof:?}"
    );
    print!("{}", String::from_utf8(proof.stdout).unwrap());
    let after_probe = case.observe(group, "after-stale-and-tombstone-probes", id);
    after_probe.assert_extends(&settled);
    assert_same_storage(settled.row(id), after_probe.row(id));
    assert_eq!(after_probe.state_revision, settled.state_revision);
    assert!(after_probe.native_empty());
    assert_removed(group, id);
    mark(OBSERVED, b"yes");
    println!("SWACTOR_D09_RECOVERED {}", case.name());
    std::io::stdout().flush().unwrap();
}

pub(super) fn workspace_probe() {
    let (case, boot) = guest(1000);
    let (id, epoch) = match &boot {
        Boot::Cut => {
            assert!(case == Case::Release);
            assert_eq!(read(RELEASED), "terminated");
            let epoch = sql()
                .query_one("SELECT owner_epoch FROM metadata", [], |row| row.get(0))
                .unwrap();
            (instance(&read(CREATE_ACK)), epoch)
        }
        Boot::Recover(receipt) => (instance(&receipt.id), receipt.member_epoch),
    };
    let sequence = sql().query_one("SELECT sequence FROM native_operations WHERE instance_id=?1 AND kind='setup' AND owner_epoch=?2",
        rusqlite::params![id.0.as_slice(), epoch], |row| row.get(0)).unwrap();
    let prepare = RequestOp::Prepare {
        instance: id,
        size: Bytes::new(IMAGE).unwrap(),
        expected_pool: PoolId {
            filesystem_uuid: POOL_UUID.to_be_bytes(),
            directory_inode: read("pool-inode").parse().unwrap(),
        },
    };
    let store = store();
    let request = |owner_epoch, sequence, operation| {
        exchange(Request {
            key: Key {
                store,
                owner_epoch,
                sequence,
            },
            operation,
        })
    };
    if matches!(boot, Boot::Cut) {
        let reply = request(epoch, sequence, prepare);
        panic!("release witness escaped the workspace gate before power-off: {reply:?}");
    }
    for (owner_epoch, expected) in [
        (epoch, FailureCode::StaleEpoch),
        (epoch + 1, FailureCode::Tombstoned),
    ] {
        let ReplyOp::Prepare(subject, Err(error)) = request(owner_epoch, sequence, prepare) else {
            panic!("Prepare unexpectedly admitted");
        };
        assert_eq!(subject, id);
        assert_eq!(error.code, expected);
        println!(
            "D09 Prepare exclusion epoch={owner_epoch} id={}: {expected:?}",
            hex(&id.0)
        );
    }
    let ReplyOp::Inspect(subject, Ok(inventory)) =
        request(epoch + 1, sequence, RequestOp::Inspect(id))
    else {
        panic!("removed ID not inspectable");
    };
    assert_eq!(subject, id);
    assert_eq!(
        inventory.journal,
        Observation::Present(JournalState::Removed)
    );
    assert_eq!(inventory.file, Observation::Absent);
    assert_eq!(inventory.mount, Observation::Absent);
    assert_eq!(inventory.filesystem_uuid, Observation::Absent);
    assert_eq!(inventory.loop_device, Observation::Absent);
    assert_eq!(inventory.loop_backing, Observation::Absent);
    assert_eq!(inventory.open_image_references, Observation::Absent);
    assert_eq!(inventory.outstanding_prepare, Observation::Absent);
    assert_eq!(inventory.outstanding_remove, Observation::Absent);
}

fn exchange(request: Request) -> ReplyOp {
    let mut stream = UnixStream::connect(SOCKET).unwrap();
    assert!(
        rustix::net::sockopt::socket_peercred(&stream)
            .unwrap()
            .uid
            .is_root()
    );
    stream
        .write_all(encode_request(&mut [0; MAX_FRAME], &request).unwrap())
        .unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut reply = Vec::new();
    stream
        .take((MAX_FRAME + 1) as u64)
        .read_to_end(&mut reply)
        .unwrap();
    decode_reply(&reply, &request).unwrap().operation
}
