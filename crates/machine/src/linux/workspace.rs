//! Root-owned workspace service: authenticated, journaled native mutations.

use std::io;
use std::os::unix::net::UnixListener as BoundListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Runtime};
use swactor_engine::{ActorCompletion, ActorTimer, EngineHandle, TaskSpawner};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, Semaphore, oneshot};

use crate::model::{Bytes, StoreId};
use crate::protocol::workspace::{MAX_FRAME, Request, decode_request, encode_reply};

#[cfg(test)]
mod crash_fixture;
mod inventory;
mod journal;
mod owner;
mod socket;

use inventory::Native;
use journal::Journal;
use owner::Owner;
use socket::SocketEntry;

const RPC_BUDGET: Duration = Duration::from_secs(5);
const PEERS: u32 = 12;
const PREPARES: usize = 2;
const REMOVALS: usize = 2;
pub const BLOCKING_WORKERS: usize = PREPARES + REMOVALS + 2;

/// Trusted local administrator configuration; none of these paths come from a packet.
pub struct Settings {
    pub state_dir: PathBuf,
    pub pool_dir: PathBuf,
    pub mount_dir: PathBuf,
    pub socket: PathBuf,
    pub member_uid: u32,
    pub store: StoreId,
    pub host_floor: Bytes,
    pub administrative_limit: Bytes,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("workspace OS: {0}")]
    Io(#[from] io::Error),
    #[error("workspace SQLite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("workspace service requires root, a non-root member UID and a nonzero store identity")]
    InvalidAuthority,
    #[error("workspace journal owner is already active")]
    OwnerActive,
    #[error("workspace installation requires an empty state directory")]
    NotEmpty,
    #[error("workspace journal is absent, corrupt, or unsupported")]
    InvalidJournal,
    #[error("workspace journal store or member UID does not match the installation binding")]
    WrongBinding,
    #[error("workspace pool directory or filesystem identity changed")]
    WrongPool,
}

impl Settings {
    fn require_authority(&self) -> Result<(), Error> {
        if !rustix::process::geteuid().is_root()
            || self.member_uid == 0
            || self.member_uid == u32::MAX
            || *self.store.as_bytes() == [0; 16]
        {
            return Err(Error::InvalidAuthority);
        }
        Ok(())
    }
}

pub fn install(settings: &Settings) -> Result<(), Error> {
    settings.require_authority()?;
    let native = Native::open(&settings.pool_dir, &settings.mount_dir)?;
    Journal::install(settings, native.pool_id())
}

/// Run in the supervised foreground. The lifetime journal lock remains held even
/// when no member is connected, including during endpoint recovery.
pub fn serve(
    settings: &Settings,
    runtime: &Runtime,
    clock: EngineHandle,
    tasks: &TaskSpawner,
) -> Result<(), Error> {
    settings.require_authority()?;
    let native = Native::open(&settings.pool_dir, &settings.mount_dir)?;
    let mut journal = Journal::open(settings, native.pool_id())?;
    // Both the daemon and every trusted formatter retain the owner flock.
    // Acquiring it precedes any interrupted-operation settlement or socket bind.
    journal.recover_interrupted()?;
    let socket_lock = journal.creator_guard()?;
    let owner = Arc::new(Owner::new(settings, journal, native)?);
    let (listener, entry) = SocketEntry::bind(settings, socket_lock)?;
    let member = settings.member_uid;
    let peers = tasks.clone();
    let done = ActorCompletion::new();
    let exit = ListenerExit {
        address: runtime
            .spawn(BoundarySignals(done.clone()))
            .map_err(|error| {
                io::Error::other(format!("start workspace boundary actor: {error:?}"))
            })?,
        sender: runtime.create_sender(),
        result: Err("workspace listener owner stopped".into()),
    };
    tasks.spawn(async move {
        let _entry = entry;
        let mut exit = exit;
        exit.result = serve_connections(listener, member, owner, clock, peers, &exit)
            .await
            .map_err(|error| error.to_string());
    });
    done.wait().map_err(|error| io::Error::other(error).into())
}

#[derive(Clone)]
enum BoundarySignal {
    Expired(Arc<Notify>),
    Stopped(Result<(), String>),
}

struct BoundarySignals(ActorCompletion<Result<(), String>>);

impl ActorInterface for BoundarySignals {
    type Incoming = BoundarySignal;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, signal: Self::Incoming) {
        match signal {
            BoundarySignal::Expired(notice) => notice.notify_one(),
            BoundarySignal::Stopped(result) => {
                let _ = self.0.complete(result);
            }
        }
    }
}

struct ListenerExit {
    sender: ExternalSender,
    address: ActorAddress,
    result: Result<(), String>,
}

impl Drop for ListenerExit {
    fn drop(&mut self) {
        let _ = self.sender.send_to(
            self.address,
            BoundarySignal::Stopped(std::mem::replace(&mut self.result, Ok(()))),
        );
    }
}

struct RequestDeadline {
    notice: Arc<Notify>,
    timer: ActorTimer,
}

impl RequestDeadline {
    fn start(clock: &EngineHandle, sender: &ExternalSender, address: ActorAddress) -> Self {
        let notice = Arc::new(Notify::new());
        let timer = clock.send_after(
            RPC_BUDGET,
            sender.clone(),
            address,
            BoundarySignal::Expired(notice.clone()),
        );
        Self { notice, timer }
    }
}

impl Drop for RequestDeadline {
    fn drop(&mut self) {
        self.timer.cancel();
    }
}

async fn serve_connections(
    listener: BoundListener,
    member: u32,
    owner: Arc<Owner>,
    clock: EngineHandle,
    tasks: TaskSpawner,
    exit: &ListenerExit,
) -> io::Result<()> {
    let listener = UnixListener::from_std(listener)?;
    println!("workspace inspection ready");
    let peer_slots = Arc::new(Semaphore::new(PEERS as usize));
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(connection) => connection,
            Err(error) => {
                // No more admissions. Join all already accepted peers, including
                // any owned formatter and its journal completion, before exit.
                let _ = peer_slots.acquire_many(PEERS).await;
                return Err(error);
            }
        };
        if !stream.peer_cred().is_ok_and(|peer| peer.uid() == member) {
            continue;
        }
        let Ok(permit) = peer_slots.clone().try_acquire_owned() else {
            continue;
        };
        let deadline = clock.now().to_instant() + RPC_BUDGET;
        let sender = exit.sender.clone();
        let address = exit.address;
        let owner = owner.clone();
        let clock = clock.clone();
        tasks.spawn(async move {
            let _permit = permit;
            let _ = serve_peer(stream, owner, clock, sender, address, deadline).await;
        });
    }
}

async fn serve_peer(
    mut stream: UnixStream,
    owner: Arc<Owner>,
    clock: EngineHandle,
    sender: ExternalSender,
    address: ActorAddress,
    deadline: std::time::Instant,
) -> io::Result<()> {
    let expiry = RequestDeadline::start(&clock, &sender, address);
    let received = tokio::select! {
        biased;
        _ = expiry.notice.notified() => return Ok(()),
        received = read_request(&mut stream) => received,
    };
    drop(expiry);
    let Some(request) = received? else {
        return Ok(());
    };
    if clock.now().to_instant() >= deadline {
        return Ok(());
    }
    // Expiring the socket may abandon a reply, not the accepted native work.
    let work = clock.blocking_work_sender();
    let worker_clock = clock.clone();
    let (done, receipt) = oneshot::channel();
    work.submit_owned(owner, move |owner| {
        let reply = owner.request(request, &worker_clock);
        let _ = done.send(reply);
    })
    .map_err(|_| io::Error::other("workspace worker unavailable"))?;
    let reply = receipt
        .await
        .map_err(|_| io::Error::other("workspace operation owner stopped"))?;
    // The header budget bounds idle peers, not journaled native work (which
    // includes a formatter with its own deadline). Give a completed reply its
    // own bounded write window; a disconnected caller cannot undo that work.
    let expiry = RequestDeadline::start(&clock, &sender, address);
    let mut bytes = [0; MAX_FRAME];
    let frame = encode_reply(&mut bytes, &reply).map_err(io::Error::other)?;
    tokio::select! {
        biased;
        _ = expiry.notice.notified() => (),
        _ = stream.write_all(frame) => (),
    }
    Ok(())
}

async fn read_request(stream: &mut UnixStream) -> io::Result<Option<Request>> {
    // One request per connection, terminated by write half-close. Do not dispatch
    // a valid prefix of a malformed request or an unexpected second frame.
    let mut bytes = [0; MAX_FRAME + 1];
    let mut size = 0;
    while size < bytes.len() {
        let count = stream.read(&mut bytes[size..]).await?;
        if count == 0 {
            break;
        }
        size += count;
    }
    Ok(decode_request(&bytes[..size]).ok())
}
