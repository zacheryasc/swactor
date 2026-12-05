//! Linux host capacity and readiness. Observations do not modify the offer or held rows.

use std::fmt;
use std::fs::File;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;

use swactor_engine::EngineHandle;
use tokio::sync::oneshot;

use crate::model::{HostCapacity, WorkspacePoolId};
use crate::protocol::workspace::Key;
use crate::service::{AdmissionPolicy, Budget, HostStatus, Service, ServiceError};

pub(crate) mod cgroup;
pub(crate) mod sandbox;
pub(crate) mod workspace;

pub use sandbox::{RootfsRegistration, Sandbox};

#[derive(Debug, thiserror::Error)]
#[error("{component}: {detail}")]
pub struct Diagnostic {
    pub component: &'static str,
    pub detail: String,
}

impl Diagnostic {
    pub(crate) fn new(component: &'static str, detail: impl fmt::Display) -> Self {
        Self {
            component,
            detail: detail.to_string(),
        }
    }
}

/// Administrator-owned local configuration, never populated from a Create request.
pub struct Host {
    pub delegated_cgroup: PathBuf,
    pub pid_limit: NonZeroU32,
    pub sandbox: Sandbox,
    pub launcher: PathBuf,
    pub workspace_socket: PathBuf,
    pub workspace_pool: WorkspacePoolId,
}

impl Host {
    pub(crate) fn open_launcher(&self) -> Result<File, Diagnostic> {
        let open = || {
            use rustix::fs::{Access, AtFlags, CWD, accessat};
            use std::os::fd::AsRawFd as _;
            let launcher = sandbox::trusted_binary(&self.launcher, false)?;
            let pinned = format!("/proc/self/fd/{}", launcher.as_raw_fd());
            accessat(CWD, pinned, Access::EXEC_OK, AtFlags::EACCESS)?;
            Ok::<_, std::io::Error>(launcher)
        };
        open().map_err(|error| {
            Diagnostic::new(
                "launch",
                format_args!("launcher at {}: {error}", self.launcher.display()),
            )
        })
    }

    /// Run native checks on the engine blocking owner, not the ledger owner.
    /// Dropping the wait does not discard or reorder an accepted refresh.
    pub async fn refresh(
        self: Arc<Self>,
        service: &Service,
        engine: &EngineHandle,
        budget: Budget,
    ) -> Result<HostStatus, ServiceError> {
        let probe = service.begin_refresh(budget)?.receive().await?;
        let (send, receive) = oneshot::channel();
        engine
            .blocking_work_sender()
            .submit_owned(
                (self, engine.clone(), probe, send),
                move |(host, engine, probe, send)| {
                    let result = host
                        .probe(&engine, budget, probe.key())
                        .map_err(|failure| failure.to_string());
                    let _ = send.send(probe.finish(result));
                },
            )
            .map_err(|_| ServiceError::Unavailable)?;
        receive
            .await
            .map_err(|_| ServiceError::Unavailable)?
            .receive()
            .await
    }

    /// Check a point-in-time host snapshot in the unprivileged member process.
    pub fn probe(
        &self,
        engine: &EngineHandle,
        budget: Budget,
        key: Key,
    ) -> Result<AdmissionPolicy, Diagnostic> {
        if rustix::process::geteuid().is_root() {
            return Err(Diagnostic::new(
                "member",
                "readiness must run as the unprivileged member",
            ));
        }
        self.open_launcher()?;
        let rootfs = self.sandbox.probe(engine, budget)?;
        let workspace =
            workspace::probe(&self.workspace_socket, &self.workspace_pool, budget, key)?;
        // Sample topology and ancestor ceilings last, just before publication.
        let (topology, page_size, ram_ceiling) =
            cgroup::probe(&self.delegated_cgroup, self.pid_limit)?;
        for (id, generation) in &rootfs {
            self.sandbox.open_rootfs(id, *generation)?;
        }
        if budget.remaining(engine).is_zero() {
            return Err(Diagnostic::new("readiness", "probe deadline elapsed"));
        }
        Ok(AdmissionPolicy {
            capacity: HostCapacity {
                topology,
                page_size,
                ram_ceiling,
                workspace,
            },
            rootfs,
            pid_limit: self.pid_limit,
        })
    }
}
