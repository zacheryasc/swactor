//! Typed launch from committed instance/setup records. No guest instruction runs
//! until the trusted launcher has entered the exact, verified cgroup leaf.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Runtime};
use swactor_engine::{ActorTimer, EngineHandle};
use swactor_process::{ProcessOutput, ProcessOutputStream, ProcessStdin, spawn_process_stream};
use tokio::sync::{Notify, oneshot};

use super::host::{Diagnostic, Host, cgroup, workspace};
use crate::model::StoreId;
use crate::protocol::{self, init, workspace as wire};
use crate::service::{Budget, ReadyObservation};
use crate::store::{Instance, OwnedResources, SetupIntent};

mod execute;
mod handoff;

#[doc(hidden)]
pub use handoff::run_helper;

#[derive(Debug, thiserror::Error)]
#[error("{diagnostic}")]
pub struct PrepareError {
    pub diagnostic: Diagnostic,
    /// Only observed positive identities. A missing identity is not proof of absence.
    pub resources: OwnedResources,
}

pub struct Prepared {
    pins: handoff::Pins,
    identity: init::Identity,
    observation: ReadyObservation,
    resources: OwnedResources,
}

impl Prepared {
    pub fn resources(&self) -> OwnedResources {
        self.resources
    }
}

/// Call on a blocking owner. The caller retains its committed setup intent on
/// all errors and reconciles uncertain effects; this function never releases them.
pub fn prepare(
    host: &Host,
    workspace_mounts: &Path,
    store: StoreId,
    intent: SetupIntent,
    instance: &Instance,
    budget: Budget,
) -> Result<Prepared, PrepareError> {
    let mut resources = OwnedResources::default();
    (|| {
        let identity = init::Identity {
            instance_id: intent.instance_id,
            owner_epoch: intent.owner_epoch,
            setup_sequence: intent.sequence,
        };
        init::Session::new(identity).map_err(launch_error)?;
        if instance.id != intent.instance_id || instance.phase != crate::model::Phase::Pending {
            return Err(launch_error(
                "setup intent does not match a pending instance",
            ));
        }
        if host.pid_limit != instance.pid_limit
            || &host.workspace_pool != instance.allocation.pool()
        {
            return Err(launch_error(
                "configured PID limit or registered workspace pool changed after admission",
            ));
        }
        let helper = host.open_launcher()?;
        let (bwrap, init) = host.sandbox.launch_binaries()?;
        let rootfs = host
            .sandbox
            .open_rootfs(instance.request.rootfs(), instance.rootfs_generation)?;
        let work = prepare_workspace(
            host,
            workspace_mounts,
            store,
            intent,
            instance,
            budget,
            &mut resources,
        )?;
        let leaf = match cgroup::prepare(&host.delegated_cgroup, instance) {
            Ok(leaf) => leaf,
            Err(error) => {
                resources.cgroup = error.leaf_id;
                return Err(error.diagnostic);
            }
        };
        resources.cgroup = Some(leaf.id());
        Ok(Prepared {
            pins: handoff::Pins {
                helper,
                bwrap,
                init,
                rootfs,
                work,
                leaf,
            },
            identity,
            observation: ReadyObservation {
                enforced: instance.allocation.clone(),
                rootfs_generation: instance.rootfs_generation,
                pid_limit: instance.pid_limit,
                init_instance: instance.id,
                init_version: init::VERSION,
                limits_verified: true,
                workspace_funded: true,
            },
            resources,
        })
    })()
    .map_err(|diagnostic| PrepareError {
        diagnostic,
        resources,
    })
}

fn prepare_workspace(
    host: &Host,
    mounts: &Path,
    store: StoreId,
    intent: SetupIntent,
    instance: &Instance,
    budget: Budget,
    resources: &mut OwnedResources,
) -> Result<File, Diagnostic> {
    let pool = instance.allocation.pool();
    let request = wire::Request {
        key: wire::Key {
            store,
            owner_epoch: intent.owner_epoch,
            sequence: intent.sequence,
        },
        operation: wire::RequestOp::Prepare {
            instance: instance.id,
            size: instance.allocation.workspace(),
            expected_pool: wire::PoolId {
                filesystem_uuid: pool.filesystem_uuid,
                directory_inode: pool.directory_inode,
            },
        },
    };
    let (inv, failure) = match workspace::exchange(&host.workspace_socket, budget, &request)? {
        wire::ReplyOp::Prepare(_, Ok(inv)) => (inv, None),
        wire::ReplyOp::Prepare(_, Err(failure)) => (failure.inventory, Some(failure.code)),
        _ => unreachable!("workspace codec binds the result to the request"),
    };
    use wire::Observation::{Absent, Present};
    // Inspect can confirm the journal-owned backing and its ext4 identity
    // before a workspace is mountable. Preserve that evidence independently
    // of the Prepare outcome; it authorizes neither launch nor release.
    if let (Present(file), Present(uuid)) = (inv.file, inv.filesystem_uuid)
        && file.filesystem_uuid == pool.filesystem_uuid
    {
        resources.workspace = Some(crate::store::ResourceId(uuid));
    }
    if let Some(code) = failure {
        return Err(Diagnostic::new(
            "workspace",
            format_args!("Prepare did not complete: {code:?}"),
        ));
    }
    let (Present(file), Present(mount), Present(_)) = (inv.file, inv.mount, inv.loop_device) else {
        return Err(Diagnostic::new(
            "workspace",
            "Prepare reply is missing funded resource identities",
        ));
    };
    if resources.workspace.is_none()
        || inv.loop_backing != Present(file)
        || inv.journal != Present(wire::JournalState::Prepared)
        || inv.outstanding_prepare != Absent
        || inv.outstanding_remove != Absent
    {
        return Err(Diagnostic::new(
            "workspace",
            "Prepare inventory does not match the committed allocation",
        ));
    }
    handoff::open_workspace(mounts, instance.id, mount)
        .map_err(|error| Diagnostic::new("workspace", error))
}

struct DeadlineSignals;

impl ActorInterface for DeadlineSignals {
    type Incoming = Arc<Notify>;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, expiry: Arc<Notify>) {
        expiry.notify_one();
    }
}

/// Installation timing. Only startup, cancellation and post-leader drainage
/// are timed; there is no command runtime deadline.
#[derive(Clone, Copy, Debug)]
pub struct ExecTiming {
    pub startup: Duration,
    pub cancellation_grace: Duration,
    pub post_leader_drain: Duration,
}

/// Create once per supervised member. Uses the same engine for the monotonic
/// budget and the owned process stream; helper spawn is not a Ready receipt.
#[derive(Clone)]
pub struct Launcher {
    clock: EngineHandle,
    expiry: ActorAddress,
    sender: ExternalSender,
    timing: ExecTiming,
}

impl Launcher {
    pub fn new(
        runtime: &Runtime,
        clock: &EngineHandle,
        timing: ExecTiming,
    ) -> Result<Self, Diagnostic> {
        if [
            timing.startup,
            timing.cancellation_grace,
            timing.post_leader_drain,
        ]
        .into_iter()
        .any(|limit| {
            limit.is_zero()
                || limit.as_millis() > u128::from(u32::MAX)
                || limit.subsec_nanos() % 1_000_000 != 0
        }) {
            return Err(launch_error(
                "startup, cancellation grace and drain limits must be positive u32 milliseconds",
            ));
        }
        let expiry = runtime
            .spawn(DeadlineSignals)
            .map_err(|error| launch_error(format_args!("start launch timer actor: {error:?}")))?;
        Ok(Self {
            clock: clock.clone(),
            expiry,
            sender: runtime.create_sender(),
            timing,
        })
    }

    pub fn start(&self, prepared: Prepared, budget: Budget) -> Result<Starting, PrepareError> {
        let resources = prepared.resources;
        (|| {
            let startup =
                Budget::from_remaining(&self.clock, self.timing.startup).map_err(launch_error)?;
            let budget = if startup.deadline() < budget.deadline() {
                startup
            } else {
                budget
            };
            if budget.remaining(&self.clock).is_zero() {
                return Err(launch_error("startup budget elapsed"));
            }
            let spec = prepared.pins.spec(prepared.identity, self.timing)?;
            let session = init::Session::new(prepared.identity).map_err(launch_error)?;
            let deadline = self.deadline(budget);
            #[cfg(feature = "fixture")]
            crate::linux::fixture::launch_gate();
            let (output, input) = spawn_process_stream(&self.clock.blocking_work_sender(), spec)
                .map_err(launch_error)?;
            Ok(Starting {
                output,
                input,
                session,
                prepared,
                deadline,
                launcher: self.clone(),
                helper_pid: None,
                diagnostic: Vec::new(),
            })
        })()
        .map_err(|diagnostic| PrepareError {
            diagnostic,
            resources,
        })
    }

    pub(super) async fn pause(&self, duration: Duration) {
        let budget = Budget::from_remaining(&self.clock, duration).expect("bounded launch pause");
        let deadline = self.deadline(budget);
        deadline.expiry.notified().await;
    }

    fn deadline(&self, budget: Budget) -> StartDeadline {
        let expiry = Arc::new(Notify::new());
        let timer = self.clock.send_after(
            budget.remaining(&self.clock),
            self.sender.clone(),
            self.expiry,
            expiry.clone(),
        );
        StartDeadline {
            clock: self.clock.clone(),
            budget,
            expiry,
            timer,
        }
    }
}

struct StartDeadline {
    clock: EngineHandle,
    budget: Budget,
    expiry: Arc<Notify>,
    timer: ActorTimer,
}

impl StartDeadline {
    fn check(&self) -> Result<(), Diagnostic> {
        if self.budget.remaining(&self.clock).is_zero() {
            return Err(launch_error("startup budget elapsed before init Ready"));
        }
        Ok(())
    }
}

impl Drop for StartDeadline {
    fn drop(&mut self) {
        self.timer.cancel();
    }
}

pub struct Starting {
    // Drop joins the process owner before releasing the pins used by the helper.
    output: ProcessOutputStream,
    input: ProcessStdin,
    session: init::Session,
    prepared: Prepared,
    deadline: StartDeadline,
    launcher: Launcher,
    helper_pid: Option<u32>,
    diagnostic: Vec<u8>,
}

impl Starting {
    /// A transport/native observation only: does not imply cgroup entry, init,
    /// or protocol readiness. Can be observed without sending Hello.
    pub async fn helper_started(&mut self) -> Result<u32, Diagnostic> {
        if let Some(pid) = self.helper_pid {
            return Ok(pid);
        }
        match self.next().await? {
            ProcessOutput::Started { pid } => {
                self.helper_pid = Some(pid);
                Ok(pid)
            }
            event => Err(self.unexpected(event)),
        }
    }

    /// Consumes the unready state. A Ready session requires a complete and
    /// correlated frame from the verified static PID 1 binary, not process spawn.
    pub async fn wait_ready(mut self) -> Result<(Guest, ReadyObservation), PrepareError> {
        let resources = self.prepared.resources;
        let trailing = match self.handshake().await {
            Ok(trailing) => trailing,
            Err(diagnostic) => {
                let clock = self.launcher.clock.clone();
                join_process(&clock, self).await;
                return Err(PrepareError {
                    diagnostic,
                    resources,
                });
            }
        };
        Ok((
            Guest {
                output: self.output,
                input: self.input,
                protocol: self.session,
                resources,
                identity: self.prepared.identity,
                launcher: self.launcher,
                read: execute::ReadState::with_trailing(trailing),
                unsettled: false,
            },
            self.prepared.observation,
        ))
    }

    async fn handshake(&mut self) -> Result<Vec<u8>, Diagnostic> {
        self.helper_started().await?;
        let mut hello = [0; 64];
        let (frame, _) = self
            .session
            .send_supervisor(
                &mut hello,
                init::SupervisorFrame::Hello(self.prepared.identity),
            )
            .map_err(launch_error)?;
        self.deadline.check()?;
        let hello_write = tokio::select! {
            biased;
            _ = self.deadline.expiry.notified() => return Err(launch_error("startup budget elapsed writing init Hello")),
            write = self.input.write_all(frame.into()) => write,
        };
        // Startup accepts one Ready. The accepted frame completes the handshake
        // even when a duplicate Ready is still incomplete in the same read: the
        // trailing bytes are handed to the Exec reader, which ignores a valid
        // replay and diagnoses malformed control or premature EOF. Anything
        // other than a replay before the first Ready still fails.
        let mut decoder = protocol::Decoder::<64>::new();
        loop {
            match self.next().await? {
                ProcessOutput::Stdout(bytes) => {
                    let mut input = bytes.as_slice();
                    while let Some(frame) = decoder.push(&mut input).map_err(launch_error)? {
                        match self.session.receive_init(frame).map_err(launch_error)? {
                            (init::InitFrame::Ready(_), init::Disposition::Accepted) => {
                                return hello_write.map_err(launch_error).map(|()| input.to_vec());
                            }
                            (init::InitFrame::Ready(_), init::Disposition::Ignored) => (),
                            _ => return Err(launch_error("unexpected output after init Ready")),
                        }
                    }
                }
                ProcessOutput::Stderr(bytes) => {
                    self.diagnostic
                        .extend_from_slice(&bytes[..bytes.len().min(512 - self.diagnostic.len())]);
                }
                event => return Err(self.unexpected(event)),
            }
        }
    }

    async fn next(&mut self) -> Result<ProcessOutput, Diagnostic> {
        self.deadline.check()?;
        let result = tokio::select! {
            biased;
            _ = self.deadline.expiry.notified() => return Err(launch_error("startup budget elapsed before init Ready")),
            event = self.output.recv() => event,
        };
        self.deadline.check()?;
        result.ok_or_else(|| launch_error("launcher closed before init Ready"))
    }

    fn unexpected(&self, event: ProcessOutput) -> Diagnostic {
        launch_error(format_args!(
            "launcher ended before init Ready: {event:?}; {}",
            String::from_utf8_lossy(&self.diagnostic)
        ))
    }
}

/// The owned process stream's destructor is a blocking cancellation/join.
pub(super) async fn join_process(clock: &EngineHandle, process: impl Send + 'static) {
    let (send, receive) = oneshot::channel();
    if clock
        .blocking_work_sender()
        .submit_owned((process, send), |(process, send)| {
            drop(process);
            let _ = send.send(());
        })
        .is_ok()
    {
        let _ = receive.await;
    }
}

/// Sole owner of the joined process stream. The resource identities still
/// require separate native teardown.
pub struct Guest {
    pub output: ProcessOutputStream,
    pub input: ProcessStdin,
    pub protocol: init::Session,
    pub resources: OwnedResources,
    identity: init::Identity,
    launcher: Launcher,
    read: execute::ReadState,
    unsettled: bool,
}

fn launch_error(detail: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::new("launch", detail)
}
