use std::ffi::OsString;

use swactor_machine::linux::member::MemberControl;
use swactor_machine::model::{
    Bytes, CoreId, CpuId, CreateRequest, CreateToken, InstanceId, Offer, Phase, PlacementError,
    RootfsId, WorkspacePoolId,
};
use swactor_machine::service::{
    Budget, ExecEnd, ExecEvent, ExecStream, ExecTicket, HostReadiness, Recovery, ResourceContent,
    ResourceQuery, ServiceError, Status,
};
use swactor_machine::store::{Instance, Metadata, StoreError};

use super::super::wire::{
    self, Capacity, ExecKey, Id, Page, PhysicalCore, Readiness, Resources, Revision, Section,
    Summary,
};
use super::*;

const MAX_CORES_PER_PAGE: usize = 16;

impl Server {
    pub(super) async fn serve_member(
        &self,
        member: &MemberControl,
        request: Request,
        remaining: Duration,
        send: &mut SendStream,
    ) -> io::Result<()> {
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let deadline = self.clock.now().to_instant() + remaining;
        let budget = Budget::from_remaining(&self.clock, remaining);
        // Only the initial QUIC reply is leased. An acknowledged Exec keeps
        // streaming until the guest exits or this peer disconnects.
        let stream = self
            .clock
            .timeout(remaining, async {
                let key = request.key;
                let (outcome, stream) = match request.operation {
                    Operation::Exec { id, argv } => {
                        match start_exec(member, budget, id, argv).await {
                            Ok(ticket) => {
                                let exec = ticket.id();
                                let identity = ExecKey {
                                    request: key,
                                    id: exec.instance_id.0,
                                    epoch: exec.owner_epoch,
                                    sequence: exec.sequence,
                                };
                                let ack = Outcome::Exec {
                                    id: identity.id,
                                    epoch: identity.epoch,
                                    sequence: identity.sequence,
                                };
                                (Ok(ack), Some((ticket, identity)))
                            }
                            Err(error) => (Err(error), None),
                        }
                    }
                    op => (dispatch_control(member, budget, op).await, None),
                };
                if self.clock.now().to_instant() >= deadline {
                    return Err(io::Error::from(io::ErrorKind::TimedOut));
                }
                self.reply(send, key, outcome).await?;
                Ok(stream)
            })
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        let Some((mut ticket, identity)) = stream else {
            return Ok(());
        };
        loop {
            match ticket.next().await.map_err(io::Error::other)? {
                Some(ExecEvent::Output(frame)) => {
                    wire::write_exec_data(
                        send,
                        &identity,
                        frame.stream == ExecStream::Stderr,
                        frame.bytes(),
                    )
                    .await?;
                }
                Some(ExecEvent::Terminal(end)) => {
                    return wire::write_exec_end(send, &identity, &exec_end(end)).await;
                }
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "machine Exec lost its terminal result",
                    ));
                }
            }
        }
    }
}

async fn start_exec(
    member: &MemberControl,
    budget: Result<Budget, ServiceError>,
    id: Id,
    argv: Vec<String>,
) -> Result<ExecTicket, Failure> {
    let budget = budget.map_err(service_error)?;
    member
        .service()
        .exec(
            budget,
            InstanceId(id),
            argv.into_iter().map(OsString::from).collect(),
        )
        .map_err(service_error)?
        .receive()
        .await
        .map_err(mutation_reply_error)
}

async fn dispatch_control(
    member: &MemberControl,
    budget: Result<Budget, ServiceError>,
    operation: Operation,
) -> Result<Outcome, Failure> {
    let budget = budget.map_err(service_error)?;
    let service = member.service();
    Ok(match operation {
        Operation::Resources { at, section } => {
            if at.is_none() && section != Section::Summary {
                return Err(failure(
                    Code::Invalid,
                    "resource pages require a summary revision",
                ));
            }
            let query = match section {
                Section::Summary => ResourceQuery::Summary,
                Section::Topology { .. } => ResourceQuery::Topology,
                Section::Offered { .. } => ResourceQuery::Offered,
                Section::Held { after } => ResourceQuery::Held(after.map(InstanceId)),
            };
            let data = service
                .resources(budget, query)
                .map_err(service_error)?
                .receive()
                .await
                .map_err(service_error)?;
            let revision = revision(data.revisions, data.host.revision, data.snapshot_seq);
            if at.is_some_and(|at| at != revision) {
                return Err(failure(
                    Code::Conflict,
                    "resource snapshot changed; reread its summary",
                ));
            }
            let page = match (section, data.content) {
                (Section::Summary, ResourceContent::Summary { offer, recovery }) => {
                    let recovery = match recovery {
                        Recovery::AwaitingFence => wire::Recovery::AwaitingFence,
                        Recovery::Fenced { .. } => wire::Recovery::Fenced,
                        Recovery::Failed(detail) => wire::Recovery::Failed(detail),
                    };
                    let (readiness, capacity) = match data.host.readiness {
                        HostReadiness::Probing => (Readiness::Probing, None),
                        HostReadiness::Unready(detail) => (Readiness::Unready(detail), None),
                        HostReadiness::Ready(policy) => {
                            let host = &policy.capacity;
                            (
                                Readiness::Ready,
                                Some(Capacity {
                                    page_size: host.page_size.get(),
                                    ram: host.ram_ceiling.get(),
                                    workspace_limit: host.workspace.administrative_limit.get(),
                                    workspace_ceiling: host.workspace.filesystem_ceiling.get(),
                                    pool: pool(&host.workspace.pool),
                                    rootfs: policy
                                        .rootfs
                                        .iter()
                                        .map(|(id, _)| id.0.to_string())
                                        .collect(),
                                }),
                            )
                        }
                    };
                    Page::Summary(Summary {
                        readiness,
                        recovery,
                        capacity,
                        offered_ram: offer.ram().get(),
                        offered_workspace: offer.workspace().get(),
                        offered_pool: offer.pool().map(pool),
                    })
                }
                (Section::Topology { offset }, ResourceContent::Topology) => {
                    let HostReadiness::Ready(policy) = data.host.readiness else {
                        return Err(failure(Code::Unready, "current topology not verified"));
                    };
                    let (rows, next) = page_slice(policy.capacity.topology.cores(), offset)?;
                    Page::Topology {
                        cores: rows
                            .iter()
                            .map(|row| PhysicalCore {
                                identity: core(&row.identity),
                                eligible: row.eligible,
                            })
                            .collect(),
                        next,
                    }
                }
                (Section::Offered { offset }, ResourceContent::Offered(offer)) => {
                    let (rows, next) = page_slice(offer.cores(), offset)?;
                    Page::Offered {
                        cores: rows.iter().map(core).collect(),
                        next,
                    }
                }
                (
                    Section::Held { .. },
                    ResourceContent::Held {
                        instance: held,
                        more,
                    },
                ) => {
                    let instance = held.map(instance);
                    let next = if more {
                        instance.as_ref().map(|row| row.id)
                    } else {
                        None
                    };
                    Page::Held { instance, next }
                }
                _ => unreachable!("decision owner returned another resource section"),
            };
            Outcome::Resources(Resources {
                revision,
                section,
                page,
                offer_revision: data.revisions.offer_revision,
            })
        }
        Operation::Refresh => {
            member.refresh(budget).await.map_err(service_error)?;
            Outcome::Refreshed
        }
        Operation::Offer {
            expected,
            ram,
            workspace,
            pool: selected,
            cores,
        } => {
            if expected < 0 {
                return Err(failure(Code::Invalid, "negative offer revision"));
            }
            let offer = match selected {
                None if cores.is_empty() && ram == 0 && workspace == 0 => Offer::empty(),
                Some(selected) if selected == pool(member.workspace_pool()) => {
                    let cores = cores
                        .into_iter()
                        .map(|row| {
                            CoreId::new(
                                row.package,
                                row.die,
                                row.core,
                                row.siblings.into_iter().map(CpuId).collect(),
                            )
                        })
                        .collect::<Result<_, _>>()
                        .map_err(placement_error)?;
                    Offer::new(
                        cores,
                        Bytes::new(ram.into()).map_err(placement_error)?,
                        Bytes::new(workspace.into()).map_err(placement_error)?,
                        member.workspace_pool().clone(),
                    )
                    .map_err(placement_error)?
                }
                _ => {
                    return Err(failure(
                        Code::Invalid,
                        "offer requires the registered workspace pool or must be empty",
                    ));
                }
            };
            let revision = service
                .put_offer(budget, expected, offer)
                .map_err(service_error)?
                .receive()
                .await
                .map_err(mutation_reply_error)?;
            Outcome::Offer { revision }
        }
        Operation::Create {
            token,
            rootfs,
            cores,
            ram,
            workspace,
        } => {
            if token.is_empty()
                || token.len() > 256
                || token.contains('\0')
                || rootfs.is_empty()
                || rootfs.contains('\0')
            {
                return Err(failure(Code::Invalid, "invalid Create token or rootfs ID"));
            }
            let request = CreateRequest::new(
                RootfsId(rootfs.into_boxed_str()),
                cores.into(),
                ram.into(),
                workspace.into(),
            )
            .map_err(placement_error)?;
            let created = service
                .create(budget, CreateToken(token.into_boxed_str()), request)
                .map_err(service_error)?
                .receive()
                .await
                .map_err(mutation_reply_error)?;
            Outcome::Created {
                id: created.instance_id.0,
                phase: phase(created.phase),
                replay: created.replay,
            }
        }
        Operation::Instance { id } => {
            let Status {
                stored,
                revisions,
                snapshot_seq,
                exec_busy,
                worker_lost,
                receipt_retryable,
            } = service
                .describe(budget, InstanceId(id))
                .map_err(service_error)?
                .receive()
                .await
                .map_err(service_error)?;
            Outcome::Instance(wire::Instance {
                startup_error: stored.startup_error,
                // A settled receipt that did not persist is actionable even
                // though there is no durable cleanup error. Hide old failures
                // while a queued or running retry owns the outstanding work.
                cleanup_error: if receipt_retryable {
                    Some("native completion was not recorded".into())
                } else if stored.cleanup_retry_pending {
                    None
                } else {
                    stored.cleanup_error
                },
                exec_busy: Some(exec_busy),
                worker_lost: Some(worker_lost),
                revision: Some(revision(revisions, 0, snapshot_seq)),
                snapshot_seq: Some(snapshot_seq),
                ..instance(stored.instance)
            })
        }
        Operation::Terminate { id } => {
            let observed = service
                .terminate(budget, InstanceId(id))
                .map_err(service_error)?
                .receive()
                .await
                .map_err(mutation_reply_error)?;
            Outcome::Terminated {
                id,
                phase: phase(observed),
            }
        }
        Operation::Exec { .. } => unreachable!("Exec is dispatched separately"),
    })
}

fn page_slice<T>(rows: &[T], offset: u32) -> Result<(&[T], Option<u32>), Failure> {
    let start = offset as usize;
    if start > rows.len() {
        return Err(failure(Code::Invalid, "resource page cursor out of range"));
    }
    let end = (start + MAX_CORES_PER_PAGE).min(rows.len());
    Ok((&rows[start..end], (end < rows.len()).then_some(end as u32)))
}

fn revision(meta: Metadata, host: u64, snapshot_seq: u64) -> Revision {
    Revision {
        store: *meta.store_id.as_bytes(),
        epoch: meta.owner_epoch,
        state: meta.state_revision,
        host,
        snapshot_seq,
    }
}

fn pool(pool: &WorkspacePoolId) -> wire::Pool {
    wire::Pool {
        uuid: pool.filesystem_uuid,
        inode: pool.directory_inode,
    }
}

fn core(core: &CoreId) -> wire::Core {
    let (package, die, label) = core.location();
    wire::Core {
        package,
        die,
        core: label,
        siblings: core.siblings().iter().map(|cpu| cpu.0).collect(),
    }
}

fn phase(phase: Phase) -> wire::Phase {
    match phase {
        Phase::Pending => wire::Phase::Pending,
        Phase::Running => wire::Phase::Running,
        Phase::ShuttingDown => wire::Phase::ShuttingDown,
        Phase::Terminated => wire::Phase::Terminated,
    }
}

fn instance(instance: Instance) -> wire::Instance {
    let allocation = instance.allocation;
    wire::Instance {
        id: instance.id.0,
        rootfs: instance.request.rootfs().0.to_string(),
        rootfs_generation: instance.rootfs_generation.0,
        phase: phase(instance.phase),
        pid_limit: instance.pid_limit.get(),
        cores: allocation.cores().iter().map(core).collect(),
        ram: allocation.ram().get(),
        workspace: allocation.workspace().get(),
        pool: pool(allocation.pool()),
        startup_error: None,
        cleanup_error: None,
        exec_busy: None,
        worker_lost: None,
        revision: None,
        snapshot_seq: None,
    }
}

fn exec_end(end: ExecEnd) -> wire::ExecEnd {
    match end {
        ExecEnd::Exited(code) => wire::ExecEnd::Exited(code),
        ExecEnd::Signaled {
            number,
            core_dumped,
        } => wire::ExecEnd::Signaled {
            number,
            core_dumped,
        },
        ExecEnd::Failed(detail) => wire::ExecEnd::Failed(detail),
        ExecEnd::Cancelled => wire::ExecEnd::Cancelled,
        ExecEnd::IncompleteOutput { limit } => wire::ExecEnd::IncompleteOutput {
            limit_ms: limit.as_millis() as u64,
        },
        ExecEnd::InitLost(detail) => wire::ExecEnd::InitLost(detail),
    }
}

fn mutation_reply_error(error: ServiceError) -> Failure {
    if matches!(error, ServiceError::Unavailable) {
        return failure(Code::Unknown, "machine decision reply was lost");
    }
    service_error(error)
}

fn service_error(error: ServiceError) -> Failure {
    let code = match error {
        ServiceError::Busy => Code::Busy,
        ServiceError::NotRunning
        | ServiceError::ProbeSuperseded
        | ServiceError::Store(StoreError::TokenConflict) => Code::Conflict,
        ServiceError::Deadline => Code::Deadline,
        ServiceError::InvalidBudget
        | ServiceError::InvalidCommand
        | ServiceError::Store(StoreError::UnknownRootfs) => Code::Invalid,
        ServiceError::Recovering | ServiceError::Store(StoreError::Unready) => Code::Unready,
        ServiceError::Store(StoreError::InstanceNotFound) => Code::NotFound,
        ServiceError::Store(StoreError::OfferConflict { current }) => {
            return Failure {
                code: Code::Conflict,
                detail: error.to_string(),
                revision: Some(current),
            };
        }
        ServiceError::Store(StoreError::Placement(error)) => return placement_error(error),
        ServiceError::Store(StoreError::CommitUnresolved(_) | StoreError::ReopenRequired) => {
            Code::Unknown
        }
        _ => Code::Unavailable,
    };
    failure(code, error.to_string())
}

fn placement_error(error: PlacementError) -> Failure {
    let code = match error {
        PlacementError::InsufficientCores
        | PlacementError::InsufficientRam
        | PlacementError::InsufficientWorkspace => Code::Insufficient,
        PlacementError::WorkspacePoolMismatch => Code::Unready,
        PlacementError::OverlappingHeldCpus | PlacementError::HeldBytesOverflow => {
            Code::Unavailable
        }
        _ => Code::Invalid,
    };
    failure(code, error.to_string())
}
