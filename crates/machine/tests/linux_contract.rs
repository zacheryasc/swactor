#![cfg(target_os = "linux")]

//! Actual launcher, static init, swactor-process and workspace daemon in the
//! disposable workspace VM. This lane never operates on a live member.

use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt, chown};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor_engine::{ActorCompletion, Engine, TaskSpawner, TokioBackend, TokioConfig};
use swactor_machine::linux::host::{Host, RootfsRegistration, Sandbox};
use swactor_machine::linux::launch::{Guest, Launcher, prepare};
use swactor_machine::model::{Bytes, CreateRequest, CreateToken, Offer, RootfsId, WorkspacePoolId};
use swactor_machine::protocol::init::{
    Argv, CommandId, Disposition, ExecFailure, Exit, Identity, InitFrame, StreamDecoder,
    SupervisorFrame,
};
use swactor_machine::protocol::workspace::{self, Key, ReplyOp, Request, RequestOp};
use swactor_machine::protocol::{MAX_CONTROL_FRAME, MAX_OUTPUT_CREDIT};
use swactor_machine::service::Budget;
use swactor_machine::store::{
    Absence, CleanupResult, CreateOutcome, Ledger, LifecycleAction, OwnedResources, ReadyHost,
    RootfsGeneration, SetupResult,
};
use swactor_process::{
    ExitStatus, ProcessOutput, child_kill, child_try_wait, child_wait, command_output,
    command_spawn, command_status,
};

#[path = "linux_contract/exec_flow.rs"]
mod exec_flow;

const HOME: &str = "/state/launch";
const POOL: &str = "/pool/launch";
const DELEGATED: &str = "/sys/fs/cgroup/launch-fixture";
const SENTINEL: &str = "/home/swactor-launch-fixture/host-sentinel";
const MEMORY: i64 = 64 * 1024 * 1024;
const IMAGE: i64 = 64 * 1024 * 1024;
const PIDS: u32 = 41;
const UID: u32 = 1000;
const POOL_UUID: [u8; 16] = 0x12345678_1234_4abc_8def_1234567890ab_u128.to_be_bytes();
const INIT: &str = "/bin/swactor-machine-init";
const BWRAP: &str = "/bin/bwrap";
const OBSERVER: &str = "/bin/swactor-machine-observe-init";

fn guest_guard() {
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_workspace_fixture=stage10")
    );
    let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
    for (disk, dir, serial) in [
        ("vda", "/state", "workspace-state"),
        ("vdb", "/pool", "workspace-pool"),
    ] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{disk}/serial"))
                .unwrap()
                .trim(),
            serial
        );
        assert!(
            mounts
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == Some(dir)
                    && line.contains(&format!(" - ext4 /dev/{disk} ")))
        );
    }
}

fn run<F: Future + Send + 'static>(tasks: &TaskSpawner, future: F) -> F::Output
where
    F::Output: Send + 'static,
{
    let completed = ActorCompletion::new();
    let send = completed.clone();
    tasks.spawn(async move {
        let _ = send.complete(future.await);
    });
    completed
        .wait_deadline(Duration::from_secs(12))
        .expect("fixture task missed its deadline")
}

fn stage(stage: &str, value: &str) {
    println!("SWACTOR_LAUNCH={stage} {value}");
    io::stdout().flush().unwrap();
    assert_ne!(io::stdin().read_line(&mut String::new()).unwrap(), 0);
}

#[test]
#[ignore = "unprivileged VM fixture subprocess"]
fn launch_fixture_member() {
    guest_guard();
    assert_eq!(rustix::process::geteuid().as_raw(), UID);
    let home = Path::new(HOME);
    let pool = WorkspacePoolId {
        directory: POOL.into(),
        filesystem_uuid: POOL_UUID,
        directory_inode: std::env::var("SWACTOR_LAUNCH_POOL_INODE")
            .unwrap()
            .parse()
            .unwrap(),
    };
    let mut ledger = Ledger::install(&home.join("member")).unwrap();
    let meta = ledger.metadata().unwrap();
    stage(
        "store",
        &format!("{:032x}", u128::from_be_bytes(*meta.store_id.as_bytes())),
    );
    let rootfs = RootfsId("fixture".into());
    let generation = RootfsGeneration([0x29; 16]);
    let host = |init| Host {
        delegated_cgroup: DELEGATED.into(),
        launcher: "/bin/swactor-machine-launch".into(),
        pid_limit: PIDS.try_into().unwrap(),
        sandbox: Sandbox::new(
            BWRAP,
            init,
            vec![
                RootfsRegistration::new(rootfs.clone(), generation, home.join("rootfs"), "arch")
                    .unwrap(),
            ],
        ),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: pool.clone(),
    };
    let mounts = home.join("mounts");
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(parts, TokioBackend::new(TokioConfig::default()).unwrap()).unwrap();
    let clock = engine.handle();
    let tasks = engine.task_spawner();
    let launcher = Launcher::new(&runtime, &clock, exec_flow::TIMING).unwrap();
    let budget = || Budget::from_remaining(&clock, Duration::from_secs(10)).unwrap();
    let key = Key {
        store: meta.store_id,
        owner_epoch: meta.owner_epoch,
        sequence: 1,
    };
    let ready = host(INIT).probe(&clock, budget(), key).unwrap();
    let capacity = &ready.capacity;
    let mut allowed: Vec<_> = capacity
        .topology
        .cores()
        .iter()
        .filter(|core| core.eligible)
        .map(|core| core.identity.clone())
        .collect();
    assert_eq!(allowed.len(), 2);
    allowed.reverse();
    let offer = Offer::new(
        allowed,
        Bytes::new(i128::from(2 * MEMORY)).unwrap(),
        Bytes::new(i128::from(2 * IMAGE)).unwrap(),
        pool.clone(),
    )
    .unwrap();
    ledger.put_offer(0, &offer).unwrap();
    let requested = CreateRequest::new(rootfs.clone(), 1, MEMORY.into(), IMAGE.into()).unwrap();
    let observation_host = host(OBSERVER);
    let admission = ReadyHost {
        capacity,
        rootfs: &ready.rootfs,
        pid_limit: ready.pid_limit,
    };

    let CreateOutcome::Accepted { instance, setup } = ledger
        .create(
            &CreateToken("partial-prepare".into()),
            &requested,
            Some(admission),
        )
        .unwrap()
    else {
        panic!("expected a committed partial-Prepare fixture")
    };
    let id = format!("{:032x}", u128::from_be_bytes(instance.id.0));
    stage("partial-intent", &id);
    let Err(error) = prepare(
        &observation_host,
        &mounts,
        meta.store_id,
        setup,
        &instance,
        budget(),
    ) else {
        panic!("incomplete Prepare allowed launch");
    };
    assert_eq!(error.diagnostic.component, "workspace");
    assert!(error.diagnostic.detail.contains("Unavailable"), "{error}");
    assert_eq!(error.resources.cgroup, None);
    let workspace = error
        .resources
        .workspace
        .expect("verified formatted backing was lost from Prepare error");
    let LifecycleAction::Cleanup(cleanup) = ledger
        .setup_finished(
            instance.id,
            setup,
            SetupResult::Failed(&error.to_string()),
            error.resources,
        )
        .unwrap()
    else {
        panic!("failed Prepare must plan cleanup")
    };
    let status = ledger.describe_instance(instance.id).unwrap();
    assert_eq!(
        status.instance.phase,
        swactor_machine::model::Phase::ShuttingDown
    );
    assert_eq!(status.resources.workspace, Some(workspace));
    assert_eq!(status.instance.allocation, instance.allocation);
    stage(
        "partial-failed",
        &format!("{:032x}", u128::from_be_bytes(workspace.0)),
    );
    let reply = exchange(
        &observation_host.workspace_socket,
        Request {
            key: Key {
                owner_epoch: cleanup.owner_epoch,
                sequence: cleanup.sequence,
                ..key
            },
            operation: RequestOp::Remove(instance.id),
        },
    );
    let ReplyOp::Remove(_, Ok(absent)) = reply else {
        panic!("failed workspace cleanup: {reply:?}")
    };
    assert_eq!(
        absent.journal,
        workspace::Observation::Present(workspace::JournalState::Removed)
    );
    assert_eq!(absent.file, workspace::Observation::Absent);
    assert_eq!(absent.mount, workspace::Observation::Absent);
    assert_eq!(absent.loop_device, workspace::Observation::Absent);
    stage("partial-removed", &id);
    ledger
        .cleanup_finished(
            instance.id,
            cleanup,
            CleanupResult::Checked {
                cgroup: Absence::Verified(None),
                workspace: Absence::Verified(Some(workspace)),
            },
        )
        .unwrap();
    assert_eq!(
        ledger
            .describe_instance(instance.id)
            .unwrap()
            .instance
            .phase,
        swactor_machine::model::Phase::Terminated
    );

    // Preserve both held cores until the raw fixture has observed each one.
    let mut settled = Vec::with_capacity(2);
    for (label, fail) in [("healthy", false), ("changed-limit", true)] {
        let made = ledger
            .create(&CreateToken(label.into()), &requested, Some(admission))
            .unwrap();
        let CreateOutcome::Accepted { instance, setup } = made else {
            panic!("expected a new admitted instance")
        };
        let id = format!("{:032x}", u128::from_be_bytes(instance.id.0));
        let boot = budget();
        let launch = prepare(
            &observation_host,
            &mounts,
            meta.store_id,
            setup,
            &instance,
            boot,
        )
        .unwrap();
        let resources = launch.resources();
        assert!(resources.cgroup.is_some() && resources.workspace.is_some());
        stage("prepared", &id);
        let starting = launcher.start(launch, boot).unwrap();
        let (starting, helper) = run(&tasks, async move {
            let mut starting = starting;
            let helper = starting.helper_started().await.unwrap();
            (starting, helper)
        });
        assert!(helper > 1);
        let cleanup;
        if fail {
            match run(&tasks, starting.wait_ready()) {
                Err(error) => {
                    assert_eq!(error.resources, resources);
                    assert!(error.to_string().contains("memory.swap.max"), "{error}");
                    println!("L02 rejected changed swap limit before Ready: {error}");
                    let LifecycleAction::Cleanup(intent) = ledger
                        .setup_finished(
                            instance.id,
                            setup,
                            SetupResult::Failed(&error.to_string()),
                            error.resources,
                        )
                        .unwrap()
                    else {
                        panic!("failed launch did not plan cleanup")
                    };
                    cleanup = intent;
                }
                Ok(_) => panic!("changed enforcement produced Ready"),
            }
        } else {
            // No Hello was sent by the Started call. The controller observes
            // the guest's entry and kernel state before letting us send it.
            stage("helper-started", &helper.to_string());
            let (guest, ready) = run(&tasks, starting.wait_ready()).unwrap();
            assert_eq!(guest.resources, resources);
            assert_eq!(ready.init_instance, instance.id);
            assert_eq!(ready.enforced, instance.allocation);
            assert_eq!(ready.pid_limit.get(), PIDS);
            assert_eq!(
                ledger
                    .setup_finished(
                        instance.id,
                        setup,
                        SetupResult::Ready(swactor_machine::store::Readiness {
                            enforced: &ready.enforced,
                            rootfs_generation: ready.rootfs_generation,
                            pid_limit: ready.pid_limit,
                            init_instance: ready.init_instance,
                            init_version: ready.init_version,
                            init_alive: true,
                            limits_verified: ready.limits_verified,
                            workspace_funded: ready.workspace_funded,
                        }),
                        resources
                    )
                    .unwrap(),
                LifecycleAction::None
            );
            println!("L02 authenticated init Ready for {id}");
            let identity = Identity {
                instance_id: instance.id,
                owner_epoch: setup.owner_epoch,
                setup_sequence: setup.sequence,
            };
            let wire = run(&tasks, async move {
                let mut wire = ExecWire {
                    guest,
                    decoder: StreamDecoder::new(),
                    batch: Vec::new(),
                    offset: 0,
                };
                let command = CommandId {
                    setup: identity,
                    sequence: 1,
                };
                wire.exec(command, &["/exec-probe", "affinity"]).await;
                wire.expect(InitFrame::ExecStarted(command)).await;
                wire
            });
            stage("affinity-started", &id);
            let exec_count = mounts.join(&id).join("data/exec-count");
            let (mut wire, command) = run(&tasks, async move {
                exercise_exec(wire, identity, &exec_count).await
            });
            stage("exec-in-flight", &id);
            run(&tasks, async move {
                assert_eq!(
                    wire.next(|frame| panic!(
                        "unexpected command frame after init death: {frame:?}"
                    ))
                    .await,
                    None::<()>
                );
                assert_eq!(wire.guest.protocol.close(), Some(command));
            });
            println!("L11 lost init left in-flight Exec unknown");
            let LifecycleAction::Cleanup(intent) = ledger
                .init_lost(instance.id, setup, "fixture killed in-flight init")
                .unwrap()
            else {
                panic!("lost init did not plan cleanup")
            };
            cleanup = intent;
        }
        stage("stopped", &id);
        remove_workspace(&observation_host.workspace_socket, meta.store_id, cleanup);
        settled.push((instance.id, cleanup, resources));
        stage("removed", &id);
    }
    for (id, cleanup, resources) in settled {
        assert_eq!(
            ledger
                .cleanup_finished(
                    id,
                    cleanup,
                    CleanupResult::Checked {
                        cgroup: Absence::Verified(resources.cgroup),
                        workspace: Absence::Verified(resources.workspace),
                    }
                )
                .unwrap(),
            LifecycleAction::None
        );
    }

    // M07: evidence changed between admission and launch must be refused before
    // any native effect, and the setup must still release cleanly.
    let CreateOutcome::Accepted {
        instance: m07,
        setup: m07_setup,
    } = ledger
        .create(
            &CreateToken("m07-evidence".into()),
            &requested,
            Some(admission),
        )
        .unwrap()
    else {
        panic!("expected admission for the evidence-change fixture")
    };
    let m07_id = format!("{:032x}", u128::from_be_bytes(m07.id.0));
    stage("m07-intent", &m07_id);
    let generation_host = Host {
        delegated_cgroup: DELEGATED.into(),
        launcher: "/bin/swactor-machine-launch".into(),
        pid_limit: PIDS.try_into().unwrap(),
        sandbox: Sandbox::new(
            BWRAP,
            OBSERVER,
            vec![
                RootfsRegistration::new(
                    rootfs.clone(),
                    RootfsGeneration([0x2b; 16]),
                    home.join("rootfs"),
                    "arch",
                )
                .unwrap(),
            ],
        ),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: pool.clone(),
    };
    let limit_host = Host {
        delegated_cgroup: DELEGATED.into(),
        launcher: "/bin/swactor-machine-launch".into(),
        pid_limit: (PIDS + 1).try_into().unwrap(),
        sandbox: Sandbox::new(
            BWRAP,
            OBSERVER,
            vec![
                RootfsRegistration::new(rootfs.clone(), generation, home.join("rootfs"), "arch")
                    .unwrap(),
            ],
        ),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: pool.clone(),
    };
    let pool_host = Host {
        delegated_cgroup: DELEGATED.into(),
        launcher: "/bin/swactor-machine-launch".into(),
        pid_limit: PIDS.try_into().unwrap(),
        sandbox: Sandbox::new(
            BWRAP,
            OBSERVER,
            vec![
                RootfsRegistration::new(rootfs.clone(), generation, home.join("rootfs"), "arch")
                    .unwrap(),
            ],
        ),
        workspace_socket: home.join("serve.sock"),
        workspace_pool: WorkspacePoolId {
            directory_inode: pool.directory_inode + 1,
            ..pool.clone()
        },
    };
    for (name, changed, expected) in [
        ("m07-rootfs-refused", &generation_host, "rootfs"),
        ("m07-limit-refused", &limit_host, "PID limit"),
        ("m07-pool-refused", &pool_host, "workspace pool"),
    ] {
        let Err(error) = prepare(changed, &mounts, meta.store_id, m07_setup, &m07, budget()) else {
            panic!("{name} change was not refused");
        };
        assert!(
            error.diagnostic.detail.contains(expected),
            "{name}: {error}"
        );
        assert_eq!(
            error.resources,
            OwnedResources::default(),
            "{name} created native effects"
        );
        stage(name, &m07_id);
    }
    let LifecycleAction::Cleanup(m07_cleanup) = ledger
        .setup_finished(
            m07.id,
            m07_setup,
            SetupResult::Cancelled,
            OwnedResources::default(),
        )
        .unwrap()
    else {
        panic!("cancelled evidence-change setup must plan cleanup")
    };
    remove_workspace(
        &observation_host.workspace_socket,
        meta.store_id,
        m07_cleanup,
    );
    ledger
        .cleanup_finished(
            m07.id,
            m07_cleanup,
            CleanupResult::Checked {
                cgroup: Absence::Verified(None),
                workspace: Absence::Verified(None),
            },
        )
        .unwrap();
    assert_eq!(
        ledger.describe_instance(m07.id).unwrap().instance.phase,
        swactor_machine::model::Phase::Terminated
    );
    println!(
        "M07 admission-to-launch evidence changes refused without effects: rootfs generation, PID limit, workspace pool"
    );

    exec_flow::member(
        ledger,
        ready,
        host(INIT),
        &launcher,
        exec_flow::FixtureRuntime {
            clock,
            tasks: &tasks,
            runtime: &runtime,
        },
        requested,
    );
}

// Guest's process events may split or coalesce frames arbitrarily. Preserve
// the unconsumed suffix, and validate every command observation with the session.
struct ExecWire {
    guest: Guest,
    decoder: StreamDecoder,
    batch: Vec<u8>,
    offset: usize,
}

impl ExecWire {
    async fn send(&mut self, frame: SupervisorFrame<'_>, expected: Disposition) {
        let mut bytes = [0; MAX_CONTROL_FRAME];
        let (bytes, disposition) = self
            .guest
            .protocol
            .send_supervisor(&mut bytes, frame)
            .unwrap();
        assert_eq!(disposition, expected);
        self.guest.input.write_all(bytes.into()).await.unwrap();
    }

    async fn next<T>(&mut self, observe: impl FnOnce(InitFrame<'_>) -> T) -> Option<T> {
        self.next_observation(|frame, disposition| {
            let expected = if matches!(frame, InitFrame::RequestRejected(_)) {
                Disposition::Ignored
            } else {
                Disposition::Accepted
            };
            assert_eq!(disposition, expected, "{frame:?}");
            observe(frame)
        })
        .await
    }

    async fn next_observation<T>(
        &mut self,
        observe: impl FnOnce(InitFrame<'_>, Disposition) -> T,
    ) -> Option<T> {
        loop {
            let mut input = &self.batch[self.offset..];
            let frame = self.decoder.push(&mut input).unwrap();
            self.offset = self.batch.len() - input.len();
            if let Some(bytes) = frame {
                let (frame, disposition) = self.guest.protocol.receive_init(bytes).unwrap();
                return Some(observe(frame, disposition));
            }
            match self.guest.output.recv().await {
                Some(ProcessOutput::Stdout(bytes)) => {
                    self.batch = bytes;
                    self.offset = 0;
                }
                Some(ProcessOutput::Stderr(bytes)) => {
                    eprintln!("init: {}", String::from_utf8_lossy(&bytes))
                }
                Some(ProcessOutput::Exited { status }) => {
                    assert_ne!(
                        status,
                        ExitStatus::Code(0),
                        "killed init reported clean exit"
                    );
                    self.decoder.finish().unwrap();
                    assert!(self.guest.output.recv().await.is_none());
                    return None;
                }
                event => panic!("unexpected launch process event: {event:?}"),
            }
        }
    }

    async fn expect(&mut self, expected: InitFrame<'_>) {
        self.next(|frame| assert_eq!(frame, expected))
            .await
            .expect("init went away");
    }

    async fn exec(&mut self, command: CommandId, argv: &[&str]) {
        self.send(
            SupervisorFrame::Exec {
                command,
                argv: Argv::new(argv).unwrap(),
            },
            Disposition::Accepted,
        )
        .await;
    }

    async fn credit(&mut self, command: CommandId, through: u64) {
        self.send(
            SupervisorFrame::OutputCredit { command, through },
            Disposition::Accepted,
        )
        .await;
    }

    async fn exit(&mut self, command: CommandId, argv: &[&str], exit: Exit) {
        self.exec(command, argv).await;
        self.expect(InitFrame::ExecStarted(command)).await;
        self.expect(InitFrame::ExecFinished { command, exit }).await;
    }

    async fn replay(&mut self, command: CommandId, exec_count: &Path) {
        let argv = Argv::new(&["/exec-probe", "record"]).unwrap();
        self.send(
            SupervisorFrame::Exec { command, argv },
            Disposition::RejectReplay,
        )
        .await;
        let repeated = self
            .next_observation(|frame, disposition| {
                assert_eq!(disposition, Disposition::Ignored, "{frame:?}");
                if frame == InitFrame::ExecStarted(command) {
                    return true;
                }
                assert_eq!(frame, InitFrame::RequestRejected(command));
                false
            })
            .await
            .expect("init went away");
        if repeated {
            // Let the recorder finish so the failure includes the native
            // side effect, not only a stale control frame.
            self.next_observation(|frame, disposition| {
                assert_eq!(
                    (frame, disposition),
                    (
                        InitFrame::ExecFinished {
                            command,
                            exit: Exit::Code(0)
                        },
                        Disposition::Ignored
                    )
                );
            })
            .await
            .expect("init went away after repeated ExecStarted");
            panic!(
                "Exec sequence {} ran again: workspace recorder bytes {:?}",
                command.sequence,
                fs::read(exec_count).unwrap()
            );
        }
    }

    async fn first_stdout(&mut self, command: CommandId, argv: &[&str]) -> Vec<u8> {
        self.exec(command, argv).await;
        self.credit(command, 1).await;
        self.expect(InitFrame::ExecStarted(command)).await;
        self.next(|frame| match frame {
            InitFrame::Stdout {
                command: actual,
                chunk: 1,
                bytes,
            } if actual == command => bytes.to_vec(),
            unexpected => panic!("expected ready byte(s) from {command:?}, got {unexpected:?}"),
        })
        .await
        .expect("init went away")
    }
}

const PROBE_PREFIX: [u8; 45] = {
    let mut bytes = [0; 45];
    bytes[0] = 43;
    bytes[2] = 1;
    bytes[4] = 0x82;
    bytes[5] = 0xff;
    bytes[21] = 1;
    bytes[29] = 1;
    bytes[37] = 1;
    bytes
};

fn patterned_byte(offset: usize, seed: u8) -> u8 {
    (offset as u8).wrapping_mul(29).wrapping_add(seed)
}

fn probe_pattern(size: usize, seed: u8) -> Vec<u8> {
    PROBE_PREFIX
        .into_iter()
        .chain((0..size).map(|i| patterned_byte(i, seed)))
        .collect()
}

async fn exercise_exec(
    mut wire: ExecWire,
    setup: Identity,
    exec_count: &Path,
) -> (ExecWire, CommandId) {
    let affinity = CommandId { setup, sequence: 1 };
    wire.expect(InitFrame::ExecFinished {
        command: affinity,
        exit: Exit::Code(0),
    })
    .await;
    let command = |offset: i64| CommandId {
        setup,
        sequence: offset + 1,
    };
    let record = command(1);
    wire.exit(record, &["/exec-probe", "record"], Exit::Code(0))
        .await;

    let binary = command(2);
    wire.exec(
        binary,
        &[
            "/exec-probe",
            "binary",
            "$(not a command); * ' \" \\ \n",
            "",
        ],
    )
    .await;
    wire.credit(binary, u64::from(MAX_OUTPUT_CREDIT)).await;
    wire.expect(InitFrame::ExecStarted(binary)).await;
    let (mut out, mut err) = (Vec::new(), Vec::new());
    while !wire
        .next(|frame| {
            match frame {
                InitFrame::Stdout { command, bytes, .. } if command == binary => {
                    out.extend_from_slice(bytes)
                }
                InitFrame::Stderr { command, bytes, .. } if command == binary => {
                    err.extend_from_slice(bytes)
                }
                InitFrame::ExecFinished {
                    command,
                    exit: Exit::Code(7),
                } if command == binary => return true,
                unexpected => panic!("unexpected binary probe observation: {unexpected:?}"),
            }
            false
        })
        .await
        .expect("init went away")
    {}
    assert!(
        out == probe_pattern(10019, 7),
        "stdout mismatch ({} bytes)",
        out.len()
    );
    assert!(
        err == probe_pattern(6031, 201),
        "stderr mismatch ({} bytes)",
        err.len()
    );
    wire.replay(record, exec_count).await;

    wire.exit(command(3), &["/exec-probe", "127"], Exit::Code(127))
        .await;
    wire.exit(
        command(4),
        &["/exec-probe", "signal"],
        Exit::Signal {
            number: Signal::TERM.as_raw() as u8,
            core_dumped: false,
        },
    )
    .await;
    for (sequence, path) in [(5, "/missing-exec"), (6, "/exec-text")] {
        let command = command(sequence);
        wire.exec(command, &[path]).await;
        wire.expect(InitFrame::ExecError {
            command,
            failure: ExecFailure::ExecutionFailed,
        })
        .await;
    }
    wire.replay(command(6), exec_count).await;
    wire.exit(command(7), &["/exec-probe", "exec-errno"], Exit::Code(0))
        .await;
    println!(
        "L06 native Exec preserved argv/null stdin/binary output and distinguished 127, signal, ENOENT and ENOEXEC"
    );

    let children = command(8);
    let bytes = wire
        .first_stdout(children, &["/exec-probe", "children"])
        .await;
    let pids = std::str::from_utf8(&bytes)
        .unwrap()
        .strip_suffix('\n')
        .unwrap();
    let (ordinary, detached) = pids.split_once(' ').unwrap();
    wire.replay(record, exec_count).await;
    wire.send(SupervisorFrame::Cancel(children), Disposition::Accepted)
        .await;
    wire.expect(InitFrame::ExecError {
        command: children,
        failure: ExecFailure::Cancelled,
    })
    .await;
    wire.exit(
        command(9),
        &["/exec-probe", "check-children", ordinary, detached],
        Exit::Code(0),
    )
    .await;
    println!(
        "M11/L07 old Exec rejected after reuse and during an active command; cancellation reaped the group and preserved a detached child"
    );

    let in_flight = command(10);
    assert_eq!(
        wire.first_stdout(in_flight, &["/exec-probe", "hold"]).await,
        b"in-flight\n"
    );
    (wire, in_flight)
}

fn exchange(endpoint: &Path, request: Request) -> ReplyOp {
    let mut stream = UnixStream::connect(endpoint).unwrap();
    // The production socket and independent guest watchdog bound this exchange.
    stream
        .write_all(workspace::encode_request(&mut [0; workspace::MAX_FRAME], &request).unwrap())
        .unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut reply = Vec::new();
    stream
        .take((workspace::MAX_FRAME + 1) as u64)
        .read_to_end(&mut reply)
        .unwrap();
    workspace::decode_reply(&reply, &request).unwrap().operation
}

fn remove_workspace(
    endpoint: &Path,
    store: swactor_machine::store::StoreId,
    intent: swactor_machine::store::CleanupIntent,
) {
    let reply = exchange(
        endpoint,
        Request {
            key: Key {
                store,
                owner_epoch: intent.owner_epoch,
                sequence: intent.sequence,
            },
            operation: RequestOp::Remove(intent.instance_id),
        },
    );
    let ReplyOp::Remove(_, Ok(absent)) = reply else {
        panic!("failed workspace cleanup: {reply:?}")
    };
    assert_eq!(
        absent.journal,
        workspace::Observation::Present(workspace::JournalState::Removed)
    );
    assert_eq!(absent.file, workspace::Observation::Absent);
    assert_eq!(absent.mount, workspace::Observation::Absent);
    assert_eq!(absent.loop_device, workspace::Observation::Absent);
}

struct FixtureChild(Child);

impl Drop for FixtureChild {
    fn drop(&mut self) {
        if matches!(child_try_wait(&mut self.0), Ok(None)) {
            let _ = child_kill(&mut self.0);
            let _ = child_wait(&mut self.0);
        }
    }
}

fn until<T>(mut read: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(value) = read() {
            return value;
        }
        assert!(Instant::now() < deadline, "fixture observation timed out");
    }
}

fn controller_lines(
    lines: &mut impl Iterator<Item = io::Result<String>>,
    expected: &str,
) -> String {
    loop {
        let line = lines
            .next()
            .expect("member exited before controller barrier")
            .unwrap();
        println!("{line}");
        if let Some(marker) = line.trim().strip_prefix("SWACTOR_LAUNCH=") {
            let (stage, value) = marker.split_once(' ').unwrap();
            assert_eq!(stage, expected);
            return value.to_owned();
        }
    }
}

fn write(path: impl AsRef<Path>, bytes: impl AsRef<[u8]>) {
    fs::write(path, bytes).unwrap();
}

fn directory(path: impl AsRef<Path>, mode: u32) {
    fs::create_dir(&path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn fixture_workspace_command(mode: &str, store: &str) -> Command {
    let mut cmd = Command::new("/bin/swactor-machine-workspace");
    cmd.args([
        mode,
        "/state/launch/journal",
        POOL,
        "/state/launch/mounts",
        "/state/launch/serve.sock",
        "1000",
        store,
        "0",
        "268435456",
    ]);
    cmd
}

fn verify_limits(leaf: &Path, cpus: &str) {
    let mems = fs::read_to_string(Path::new(DELEGATED).join("cpuset.mems.effective")).unwrap();
    for (file, expected) in [
        ("cpuset.cpus", cpus),
        ("cpuset.cpus.effective", cpus),
        ("cpuset.mems", mems.trim()),
        ("cpuset.mems.effective", mems.trim()),
        ("memory.max", &MEMORY.to_string()),
        ("memory.swap.max", "0"),
        ("memory.oom.group", "1"),
        ("pids.max", &PIDS.to_string()),
    ] {
        let actual = fs::read_to_string(leaf.join(file)).unwrap();
        assert_eq!(actual.trim(), expected, "{file}");
        if matches!(file, "cpuset.cpus" | "cpuset.cpus.effective") {
            println!(
                "M02 leaf={} {file}={}",
                leaf.file_name().unwrap().to_string_lossy(),
                actual.trim()
            );
        }
    }
}

fn assert_empty(leaf: &Path) {
    assert!(
        fs::read_to_string(leaf.join("cgroup.procs"))
            .unwrap()
            .is_empty()
    );
    assert!(
        fs::read_to_string(leaf.join("cgroup.events"))
            .unwrap()
            .lines()
            .any(|line| line == "populated 0")
    );
}

fn assert_first_entry(leaf: &Path, marker: &Path, cpus: &str) -> Pid {
    let report = until(|| {
        fs::read_to_string(marker)
            .ok()
            .filter(|text| text.contains("report-complete"))
    });
    let values: std::collections::BTreeMap<_, _> = report
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect();
    for (key, expected) in [
        ("pid", "1"),
        ("cpus", cpus),
        ("cwd", "/work"),
        ("fds", "0,1,2"),
        (
            "env",
            "HOME=/work;LC_ALL=C;PATH=/usr/bin:/bin;PWD=/work;TMPDIR=/work/.tmp",
        ),
        ("root_read_only", "true"),
        ("root_write_denied", "true"),
        ("proc_self", "true"),
        ("dev_null", "true"),
        ("sys_absent", "true"),
        ("host_sentinel_absent", "true"),
        ("host_pid_hidden", "true"),
        ("unix_socket", "absent"),
    ] {
        assert_eq!(values[key], expected, "{report}");
    }
    assert!(
        matches!(values["tcp"], "refused" | "unreachable"),
        "{report}"
    );

    // Positive controls: the witness PID, the service socket and the listening
    // endpoint all exist here, outside the sandbox, while the guest cannot use them.
    let rootfs = Path::new(HOME).join("rootfs");
    assert!(!rootfs.join("root-write-probe/sentinel").exists());
    let host_pid: u32 = fs::read_to_string(rootfs.join("host-pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        fs::symlink_metadata(format!("/proc/{host_pid}")).is_ok(),
        "host control: witness PID must exist"
    );
    let socket = fs::read_to_string(rootfs.join("unix-socket")).unwrap();
    assert!(
        fs::symlink_metadata(socket.trim()).is_ok(),
        "host control: service socket must exist"
    );
    let port: u16 = fs::read_to_string(rootfs.join("tcp-port"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_secs(1),
    )
    .expect("host control: fixture listener must be reachable");
    let guest_pids: u32 = values["guest_pids"].parse().unwrap();
    assert!(
        guest_pids <= 3,
        "guest PID namespace exposed too many processes: {report}"
    );

    // Full mount inventory: every mount is sandbox-owned, the root tree and the
    // init bind are read-only, and `/work` is the only writable filesystem.
    let mounts: Vec<(&str, bool, &str)> = values["mounts"]
        .split(';')
        .map(|row| {
            let fields: Vec<&str> = row.split('|').collect();
            (fields[0], fields[1] == "1", fields[2])
        })
        .collect();
    // Compare the complete sorted tuple list, including multiplicity and
    // filesystem type: a missing, duplicated or retyped mount must fail.
    let expected = [
        ("/", false, "ext4"),
        ("/.swactor-init", false, "rootfs"),
        ("/dev", true, "tmpfs"),
        ("/dev/full", true, "devtmpfs"),
        ("/dev/null", true, "devtmpfs"),
        ("/dev/pts", true, "devpts"),
        ("/dev/random", true, "devtmpfs"),
        ("/dev/tty", true, "devtmpfs"),
        ("/dev/urandom", true, "devtmpfs"),
        ("/dev/zero", true, "devtmpfs"),
        ("/proc", true, "proc"),
        ("/work", true, "ext4"),
    ];
    let mut actual = mounts.clone();
    actual.sort();
    assert_eq!(actual, expected, "sandbox mount inventory: {report}");
    let pids = fs::read_to_string(leaf.join("cgroup.procs")).unwrap();
    let init = pids
        .split_ascii_whitespace()
        .find(|pid| {
            let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
            status
                .lines()
                .find(|line| line.starts_with("NSpid:"))
                .is_some_and(|line| line.split_ascii_whitespace().last() == Some("1"))
        })
        .expect("trusted init is a leaf member and PID 1");
    for (key, ns) in [
        ("mnt", "mnt"),
        ("user", "user"),
        ("pid_ns", "pid"),
        ("ipc", "ipc"),
        ("uts", "uts"),
        ("net", "net"),
    ] {
        let host = fs::metadata(format!("/proc/self/ns/{ns}")).unwrap().ino();
        let guest = fs::metadata(format!("/proc/{init}/ns/{ns}")).unwrap().ino();
        assert_ne!(guest, host, "{ns}");
        assert_eq!(values[key].parse::<u64>().unwrap(), guest, "{ns}");
    }
    verify_limits(leaf, cpus);
    println!("L02/L05 first entry before Hello: host PID {init}; leaf {leaf:?}; {report:?}");
    Pid::from_raw(init.parse().unwrap()).unwrap()
}

#[test]
#[ignore = "requires the disposable launch VM"]
fn launch_vm_l02_l05_enforced_entry_and_failed_readback() {
    guest_guard();
    assert!(rustix::process::geteuid().is_root());
    directory(HOME, 0o755);
    directory(POOL, 0o700);
    for (name, mode) in [
        ("journal", 0o700),
        ("mounts", 0o755),
        ("member", 0o700),
        ("rootfs", 0o755),
    ] {
        directory(Path::new(HOME).join(name), mode);
    }
    let rootfs = Path::new(HOME).join("rootfs");
    for path in ["work", "proc", "dev"] {
        directory(rootfs.join(path), 0o755);
    }
    // Make the denial depend on the read-only mount, not Unix mode bits.
    directory(rootfs.join("root-write-probe"), 0o777);
    fs::copy(INIT, rootfs.join("arch")).unwrap();
    fs::copy("/bin/swactor-exec-probe", rootfs.join("exec-probe")).unwrap();
    // Make an attempted /bin/sh fallback observable as a successful exec even
    // though this fixture does not need a shell or its dynamic dependencies.
    directory(rootfs.join("bin"), 0o755);
    fs::hard_link(rootfs.join("exec-probe"), rootfs.join("bin/sh")).unwrap();
    let text = rootfs.join("exec-text");
    write(&text, b"exit 99\n");
    fs::set_permissions(&text, fs::Permissions::from_mode(0o755)).unwrap();
    write(rootfs.join(".swactor-init"), []);
    let sentinel = Path::new(SENTINEL).parent().unwrap();
    fs::create_dir_all(sentinel).unwrap();
    fs::set_permissions(sentinel, fs::Permissions::from_mode(0o755)).unwrap();
    write(SENTINEL, b"fixture-host-sentinel");
    assert_eq!(fs::read(SENTINEL).unwrap(), b"fixture-host-sentinel");
    assert_eq!(
        fs::metadata("/proc/self/ns/pid").unwrap().ino(),
        fs::metadata("/proc/1/ns/pid").unwrap().ino()
    );
    chown(Path::new(HOME).join("member"), Some(UID), Some(UID)).unwrap();
    write(
        "/sys/fs/cgroup/cgroup.subtree_control",
        b"+cpuset +memory +pids",
    );
    let delegated = Path::new(DELEGATED);
    let manager = delegated.join("manager");
    fs::create_dir(delegated).unwrap();
    write(
        delegated.join("cgroup.subtree_control"),
        b"+cpuset +memory +pids",
    );
    let nodes = Path::new("/sys/devices/system/node");
    assert_eq!(
        fs::read_to_string(nodes.join("online")).unwrap().trim(),
        "0-1"
    );
    assert_eq!(
        fs::read_to_string(delegated.join("cpuset.mems.effective"))
            .unwrap()
            .trim(),
        "0-1"
    );
    let groups = [("0-1", [0_u32, 1]), ("2-3", [2, 3])];
    for (node, (siblings, cpus)) in groups.iter().enumerate() {
        let cpulist = fs::read_to_string(nodes.join(format!("node{node}/cpulist"))).unwrap();
        assert_eq!(cpulist.trim(), *siblings);
        println!("M02 sysfs node={node} cpus={}", cpulist.trim());
        for cpu in cpus {
            let file = format!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
            let online = fs::read_to_string(file).unwrap();
            assert_eq!(online.trim(), *siblings);
            println!("M02 sysfs cpu={cpu} thread_siblings={}", online.trim());
        }
    }
    fs::create_dir(&manager).unwrap();
    chown(delegated, Some(UID), Some(UID)).unwrap();
    chown(delegated.join("cgroup.procs"), Some(UID), Some(UID)).unwrap();
    let mut member = Command::new("/bin/sh");
    member
        .args([
            "-c",
            "echo $$ > \"$1/cgroup.procs\" || exit 1; shift; exec \"$@\"",
            "launch-fixture",
        ])
        .arg(&manager)
        .args([
            "/bin/setpriv",
            "--reuid=1000",
            "--regid=1000",
            "--clear-groups",
            "/bin/linux_contract",
            "--ignored",
            "--exact",
            "launch_fixture_member",
            "--nocapture",
        ])
        .env(
            "SWACTOR_LAUNCH_POOL_INODE",
            fs::metadata(POOL).unwrap().ino().to_string(),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut member = FixtureChild(command_spawn(&mut member).unwrap());
    let mut input = member.0.stdin.take().unwrap();
    let mut lines = BufReader::new(member.0.stdout.take().unwrap()).lines();
    let store = controller_lines(&mut lines, "store");
    assert!(
        command_status(&mut fixture_workspace_command("install", &store))
            .unwrap()
            .success()
    );
    let mut server = fixture_workspace_command("serve", &store);
    server.stdout(Stdio::piped());
    let mut server = FixtureChild(command_spawn(&mut server).unwrap());
    let mut text = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut text)
        .unwrap();
    assert_eq!(text.trim(), "workspace inspection ready");
    // L05 witnesses: a PID, a Unix service socket and a listening endpoint that
    // are all present in this fixture but must be invisible inside the sandbox.
    write(rootfs.join("host-pid"), std::process::id().to_string());
    write(rootfs.join("unix-socket"), format!("{HOME}/serve.sock"));
    // The disposable VM starts with `lo` down; the positive control needs it.
    let loopback = Command::new("/bin/busybox")
        .args(["ip", "link", "set", "lo", "up"])
        .status()
        .unwrap();
    assert!(loopback.success(), "fixture loopback could not be enabled");
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    write(rootfs.join("tcp-port"), port.to_string());
    println!(
        "L05 fixture witnesses: host_pid={} socket={HOME}/serve.sock tcp=127.0.0.1:{port}",
        std::process::id()
    );
    input.write_all(b"\n").unwrap();

    let partial = controller_lines(&mut lines, "partial-intent");
    let partial_instance = u128::from_str_radix(&partial, 16).unwrap().to_be_bytes();
    let journal =
        rusqlite::Connection::open(Path::new(HOME).join("journal/workspace.sqlite3")).unwrap();
    // Reject the durable loop-intent checkpoint after mkfs, before attach.
    journal
        .execute_batch(
            "CREATE TRIGGER fixture_partial BEFORE UPDATE OF step ON prepare_progress
        WHEN NEW.step = 6 BEGIN SELECT RAISE(ABORT, 'fixture checkpoint'); END;",
        )
        .unwrap();
    input.write_all(b"\n").unwrap();
    let reported = controller_lines(&mut lines, "partial-failed");
    let reported = u128::from_str_radix(&reported, 16).unwrap().to_be_bytes();
    let image_path = Path::new(POOL).join(format!("{partial}.img"));
    let image = fs::File::open(&image_path).unwrap();
    let (inode, uuid, step): (u64, [u8; 16], u8) = journal.query_one(
        "SELECT image_inode, filesystem_uuid, step FROM instances JOIN prepare_progress USING(instance) WHERE instance = ?1",
        [partial_instance.as_slice()], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    let metadata = image.metadata().unwrap();
    assert_eq!(
        (metadata.ino(), metadata.len(), step),
        (inode, IMAGE as u64, 5)
    );
    let mut superblock = [0; 120];
    image.read_exact_at(&mut superblock, 1024).unwrap();
    assert_eq!(superblock[56..58], [0x53, 0xef]);
    assert_eq!(superblock[104..120], uuid);
    assert_eq!(reported, uuid);
    drop(image);
    let missing = |path: &Path| {
        assert_eq!(
            fs::symlink_metadata(path).unwrap_err().kind(),
            io::ErrorKind::NotFound
        )
    };
    missing(&delegated.join(&partial));
    missing(&Path::new(HOME).join("mounts").join(&partial));
    let ledger = rusqlite::Connection::open_with_flags(
        Path::new(HOME).join("member/ledger.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let persisted: (String, [u8; 16], u64) = ledger
        .query_one(
            "SELECT phase, workspace, (SELECT count(*) FROM held_cpus WHERE instance_id = ?1)
         FROM instances JOIN operation_results ON operation_results.instance_id = instances.id
         WHERE instances.id = ?1 AND sequence = 1",
            [partial_instance.as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(persisted, ("shutting_down".into(), uuid, 2));
    println!(
        "M07/W05 partial Prepare retained verified ext4 identity {uuid:02x?}, inode {inode}, and the admitted core before removal"
    );
    journal
        .execute_batch("DROP TRIGGER fixture_partial")
        .unwrap();
    input.write_all(b"\n").unwrap();
    assert_eq!(controller_lines(&mut lines, "partial-removed"), partial);
    missing(&image_path);
    input.write_all(b"\n").unwrap();

    let mut held = Vec::new();
    for ((cpus, siblings), fail) in groups.into_iter().zip([false, true]) {
        let id = controller_lines(&mut lines, "prepared");
        held.extend(siblings.map(|cpu| (id.clone(), cpu)));
        let observed = ledger
            .prepare("SELECT lower(hex(instance_id)), cpu FROM held_cpus ORDER BY cpu")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            observed, held,
            "placement must retain the complete earlier sibling group"
        );
        println!("M02 admission id={id} held_sql={observed:?}");
        let leaf = delegated.join(&id);
        let mount = Path::new(HOME).join("mounts").join(&id);
        let marker = mount.join("data/first-entry");
        assert_empty(&leaf);
        verify_limits(&leaf, cpus);
        assert!(fs::symlink_metadata(&marker).is_err());
        if fail {
            write(leaf.join("memory.swap.max"), b"32768");
        }
        input.write_all(b"\n").unwrap();
        if !fail {
            let helper = controller_lines(&mut lines, "helper-started");
            let init = assert_first_entry(&leaf, &marker, cpus);
            let init = pidfd_open(init, PidfdFlags::empty()).unwrap();
            println!("L05 process Started referred to helper PID {helper}, not the init handshake");
            input.write_all(b"\n").unwrap();
            assert_eq!(controller_lines(&mut lines, "affinity-started"), id);
            let data = mount.join("data");
            for name in ["leader", "thread", "child"] {
                let marker = data.join(format!("affinity-{name}"));
                let observed = until(|| {
                    fs::read_to_string(&marker)
                        .ok()
                        .filter(|value| value.ends_with('\n'))
                });
                assert_eq!(observed, "0,1\n", "{name}");
            }
            let mut groups = std::collections::BTreeMap::<u32, usize>::new();
            let threads = fs::read_to_string(leaf.join("cgroup.threads")).unwrap();
            for tid in threads.split_whitespace() {
                let observed = fs::read_to_string(format!("/proc/{tid}/status")).unwrap();
                let field = |name| {
                    observed
                        .lines()
                        .find_map(|line| line.strip_prefix(name))
                        .unwrap()
                        .trim()
                };
                assert_eq!(field("Cpus_allowed_list:"), cpus);
                if field("NSpid:").split_whitespace().count() > 1 {
                    *groups.entry(field("Tgid:").parse().unwrap()).or_default() += 1;
                }
            }
            let mut counts: Vec<_> = groups.into_values().collect();
            counts.sort_unstable();
            assert_eq!(
                counts,
                [1, 1, 2],
                "expected PID 1, two-thread Exec, and descendant in the allocated leaf"
            );
            println!(
                "L02 first entry, Exec thread and descendant shared exact SMT siblings {cpus}; host leaf TIDs {}",
                threads.trim().replace('\n', " ")
            );
            write(data.join("affinity-release"), b"yes");
            input.write_all(b"\n").unwrap();
            assert_eq!(controller_lines(&mut lines, "exec-in-flight"), id);
            pidfd_send_signal(&init, Signal::KILL).unwrap();
            input.write_all(b"\n").unwrap();
        }
        assert_eq!(controller_lines(&mut lines, "stopped"), id);
        assert_empty(&leaf);
        if !fail {
            assert_eq!(fs::read(mount.join("data/exec-count")).unwrap(), b"x");
            println!(
                "M11/P07 independent workspace read: one recorder append after idle and active Exec replays"
            );
        }
        if fail {
            assert_eq!(
                fs::symlink_metadata(&marker).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            assert_eq!(
                fs::read_to_string(leaf.join("memory.swap.max"))
                    .unwrap()
                    .trim(),
                "32768"
            );
            println!("L02 failed enforcement left workspace with no first-entry marker");
        }
        fs::remove_dir(leaf).unwrap();
        input.write_all(b"\n").unwrap();
        assert_eq!(controller_lines(&mut lines, "removed"), id);
        for path in [mount, Path::new(POOL).join(format!("{id}.img"))] {
            assert_eq!(
                fs::symlink_metadata(path).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }
        input.write_all(b"\n").unwrap();
    }
    println!(
        "M02 selected disjoint whole cores across both effective NUMA nodes: node0 0-1, node1 2-3; both SQL holds and native leaf CPU sets matched kernel topology"
    );
    let m07 = controller_lines(&mut lines, "m07-intent");
    let m07_instance = u128::from_str_radix(&m07, 16).unwrap().to_be_bytes();
    let m07_leaf = delegated.join(&m07);
    let m07_mount = Path::new(HOME).join("mounts").join(&m07);
    let loop_bindings = || {
        let output = command_output(Command::new("/bin/losetup").args([
            "--list",
            "--noheadings",
            "--output",
            "NAME,MAJ:MIN,BACK-INO,BACK-MAJ:MIN,BACK-FILE",
        ]))
        .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let before_loops = loop_bindings();
    input.write_all(b"\n").unwrap();
    for barrier in [
        "m07-rootfs-refused",
        "m07-limit-refused",
        "m07-pool-refused",
    ] {
        assert_eq!(controller_lines(&mut lines, barrier), m07);
        missing(&m07_leaf);
        missing(&m07_mount);
        assert!(
            fs::read_dir(POOL).unwrap().next().is_none(),
            "{barrier}: pool contains an entry"
        );
        let mountinfo = fs::read_to_string("/proc/self/mountinfo").unwrap();
        assert!(
            !mountinfo
                .lines()
                .any(|line| line.split_ascii_whitespace().nth(4) == m07_mount.to_str()),
            "{barrier}: workspace is mounted"
        );
        assert_eq!(
            loop_bindings(),
            before_loops,
            "{barrier}: loop bindings changed"
        );
        let rows: u32 = journal
            .query_one(
                "SELECT (SELECT count(*) FROM instances WHERE instance = ?1)
                  + (SELECT count(*) FROM prepare_progress WHERE instance = ?1)",
                [m07_instance.as_slice()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 0, "{barrier}: workspace journal changed");
        println!(
            "M07 controller before cleanup {barrier} id={m07}: no cgroup, workspace journal rows, image or mount; loop bindings unchanged"
        );
        input.write_all(b"\n").unwrap();
    }
    exec_flow::controller(delegated, &mut lines, &mut input);
    for line in lines {
        println!("{}", line.unwrap());
    }
    assert!(child_wait(&mut member.0).unwrap().success());
    assert_eq!(fs::read(SENTINEL).unwrap(), b"fixture-host-sentinel");
    fs::remove_dir(manager).unwrap();
    fs::remove_dir(delegated).unwrap();
}
