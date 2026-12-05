use std::fs;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::{fs::MetadataExt, net::UnixStream};
use std::path::Path;
use std::time::Instant;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};

use super::Diagnostic;
use crate::model::{InstanceId, WorkspaceCapacity, WorkspacePoolId};
use crate::protocol::Error as ProtocolError;
use crate::protocol::workspace::{
    AUDIT_PAGE_SIZE, FailureCode, Key, MAX_FRAME, PoolId, ReplyOp, Request, RequestOp,
    decode_reply, encode_request,
};
use crate::service::Budget;
use crate::store::ResourceId;

pub(super) fn probe(
    endpoint: &Path,
    pool: &WorkspacePoolId,
    budget: Budget,
    key: Key,
) -> Result<WorkspaceCapacity, Diagnostic> {
    let namespace = fs::metadata("/proc/self/ns/mnt")
        .map_err(unavailable)?
        .ino();
    let request = Request {
        key,
        operation: RequestOp::Probe {
            expected_pool: PoolId {
                filesystem_uuid: pool.filesystem_uuid,
                directory_inode: pool.directory_inode,
            },
            mount_namespace: namespace,
        },
    };
    match exchange(endpoint, budget, &request)? {
        ReplyOp::Probe(Ok(info)) => Ok(WorkspaceCapacity {
            pool: pool.clone(),
            administrative_limit: info.administrative_limit,
            filesystem_ceiling: info.filesystem_ceiling,
        }),
        ReplyOp::Probe(Err(code)) => Err(Diagnostic::new(
            "workspace",
            match code {
                FailureCode::OwnershipMismatch => {
                    "registered pool or workspace mount namespace changed"
                }
                FailureCode::StoreMismatch => "workspace service is bound to a different store",
                FailureCode::StaleEpoch | FailureCode::RecoveryPending => {
                    "workspace epoch has not been fenced"
                }
                FailureCode::InsufficientSpace => {
                    "workspace pool has insufficient backing above its configured floor"
                }
                FailureCode::Busy => {
                    "workspace pool is busy; refresh again when current allocations settle"
                }
                _ => "workspace service could not verify loop, formatter or backing capability",
            },
        )),
        _ => unreachable!("workspace decoder correlates the reply variant"),
    }
}

pub(crate) fn audit(
    endpoint: &Path,
    pool: &WorkspacePoolId,
    key: Key,
    budget: Budget,
) -> Result<Vec<(InstanceId, Option<ResourceId>)>, Diagnostic> {
    let mount_namespace = fs::metadata("/proc/thread-self/ns/mnt")
        .map_err(unavailable)?
        .ino();
    let expected_pool = PoolId {
        filesystem_uuid: pool.filesystem_uuid,
        directory_inode: pool.directory_inode,
    };
    let mut inventory = Vec::new();
    let mut after = None;
    loop {
        let request = Request {
            key,
            operation: RequestOp::Audit {
                expected_pool,
                mount_namespace,
                after,
            },
        };
        let ReplyOp::Audit { result, .. } = exchange(endpoint, budget, &request)? else {
            unreachable!("workspace decoder correlates the reply variant");
        };
        let page = result.map_err(|code| {
            Diagnostic::new(
                "workspace",
                format_args!("recovery audit rejected: {code:?}"),
            )
        })?;
        for entry in page.entries.into_iter().flatten() {
            inventory.push((entry.instance, entry.filesystem_uuid.map(ResourceId)));
            after = Some(entry.instance);
        }
        if page.entries[AUDIT_PAGE_SIZE - 1].is_none() {
            return Ok(inventory);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ExchangeError {
    #[error(transparent)]
    Transport(#[from] io::Error),
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

impl From<ExchangeError> for Diagnostic {
    fn from(error: ExchangeError) -> Self {
        unavailable(error)
    }
}

pub(crate) fn exchange(
    endpoint: &Path,
    budget: Budget,
    request: &Request,
) -> Result<ReplyOp, ExchangeError> {
    let mut buffer = [0; MAX_FRAME + 1];
    let frame = encode_request(&mut buffer, request)?;
    let deadline = budget.deadline();
    let stream = connect_root(endpoint, deadline)?;
    let mut pending = frame;
    while !pending.is_empty() {
        let size = with_io(&stream, PollFlags::OUT, deadline, |mut fd| {
            fd.write(pending)
        })?;
        if size == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero).into());
        }
        pending = &pending[size..];
    }
    stream.shutdown(Shutdown::Write)?;
    let mut size = 0;
    while size < buffer.len() {
        let count = with_io(&stream, PollFlags::IN, deadline, |mut fd| {
            fd.read(&mut buffer[size..])
        })?;
        if count == 0 {
            break;
        }
        size += count;
    }
    Ok(decode_reply(&buffer[..size], request)?.operation)
}

fn unavailable(reason: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::new(
        "workspace",
        format_args!("workspace service unavailable: {reason}"),
    )
}

fn connect_root(endpoint: &Path, deadline: Instant) -> io::Result<UnixStream> {
    check_time(deadline)?;
    let address = SocketAddrUnix::new(endpoint)?;
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )?;
    match connect(&fd, &address) {
        Ok(()) => (),
        Err(Errno::INPROGRESS) => {
            let stream = UnixStream::from(fd);
            wait(&stream, PollFlags::OUT, deadline)?;
            sockopt::socket_error(&stream)??;
            return authenticate(stream);
        }
        Err(error) => return Err(error.into()),
    }
    authenticate(fd.into())
}

fn authenticate(stream: UnixStream) -> io::Result<UnixStream> {
    if !sockopt::socket_peercred(&stream)?.uid.is_root() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace peer is not root",
        ));
    }
    Ok(stream)
}

fn check_time(deadline: Instant) -> io::Result<Timespec> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Timespec::try_from(remaining)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

fn wait(stream: &UnixStream, events: PollFlags, deadline: Instant) -> io::Result<()> {
    let mut fds = [PollFd::new(stream, events)];
    loop {
        match poll(&mut fds, Some(&check_time(deadline)?)) {
            Ok(0) => return Err(io::ErrorKind::TimedOut.into()),
            Ok(_) => return Ok(()),
            Err(Errno::INTR) => (),
            Err(error) => return Err(error.into()),
        }
    }
}

fn with_io<T>(
    stream: &UnixStream,
    event: PollFlags,
    deadline: Instant,
    mut op: impl FnMut(&UnixStream) -> io::Result<T>,
) -> io::Result<T> {
    loop {
        check_time(deadline)?;
        match op(stream) {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => wait(stream, event, deadline)?,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => (),
            result => return result,
        }
    }
}
