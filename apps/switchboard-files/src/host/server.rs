use std::{io, path::Path, sync::Arc, time::Duration};

use crate::{
    Operation, Request, Response, endpoint, expect_fin, read_record, run_file_task, send_body,
    write_record,
};
use anyhow::{Context, Result, anyhow};
use iroh::{
    Endpoint,
    endpoint::{Incoming, RecvStream, SendStream},
};
use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{Semaphore, oneshot},
};

use super::{
    share::{Share, UploadError},
    state::Authorization,
};

const MAX_CONNECTIONS: u32 = 16;
const OPEN_TIMEOUT: Duration = Duration::from_secs(15);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_GRACE: Duration = Duration::from_secs(5);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

pub(crate) fn serve_with(
    clock: EngineHandle,
    tasks: &TaskSpawner,
    state: &Path,
    share: &Path,
) -> Result<()> {
    let handler_tasks = tasks.clone();
    let state = state.to_owned();
    let share = share.to_owned();
    run_file_task(tasks, async move {
        serve_on_engine(&clock, &handler_tasks, &state, &share).await
    })
}

async fn serve_on_engine(
    clock: &EngineHandle,
    tasks: &TaskSpawner,
    state: &Path,
    share: &Path,
) -> Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let (auth, key, relay) = Authorization::open(state)?;
    let auth = Arc::new(auth);
    let share = Arc::new(Share::open(share)?);
    let endpoint = endpoint(key, relay, true)
        .await
        .context("start file endpoint")?;
    let stop = async {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    };
    serve_loop(clock, tasks, endpoint, auth, share, stop).await
}

/// Test entry point with an already bound endpoint; closing it stops the loop.
#[cfg(test)]
pub(crate) async fn serve_endpoint(
    clock: &EngineHandle,
    tasks: &TaskSpawner,
    endpoint: Endpoint,
    auth: Arc<Authorization>,
    share: Arc<Share>,
) -> Result<()> {
    serve_loop(clock, tasks, endpoint, auth, share, std::future::pending()).await
}

async fn serve_loop(
    clock: &EngineHandle,
    tasks: &TaskSpawner,
    endpoint: Endpoint,
    auth: Arc<Authorization>,
    share: Arc<Share>,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS as usize));
    tokio::pin!(stop);

    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                let auth = Arc::clone(&auth);
                let share = Arc::clone(&share);
                let clock = clock.clone();
                let closed = endpoint.closed();
                tasks.spawn(async move {
                    let _slot = slot;
                    let _ = closed
                        .run_until(serve_connection(&clock, incoming, &auth, share))
                        .await;
                });
            }
        }
    }

    let drained = clock
        .timeout(SHUTDOWN_GRACE, slots.acquire_many(MAX_CONNECTIONS))
        .await;
    endpoint.close().await;
    // Closing cancels any remaining handlers. Wait for them to drop their temporary files.
    let _drained = match drained {
        Ok(permits) => permits?,
        Err(_) => slots.acquire_many(MAX_CONNECTIONS).await?,
    };
    Ok(())
}

async fn serve_connection(
    clock: &EngineHandle,
    incoming: Incoming,
    auth: &Authorization,
    share: Arc<Share>,
) -> Result<()> {
    let connection = clock
        .timeout(OPEN_TIMEOUT, incoming.into_future())
        .await
        .map_err(|_| anyhow!("accept file connection timed out"))??;
    let (mut send, mut recv) = clock
        .timeout(OPEN_TIMEOUT, connection.accept_bi())
        .await
        .map_err(|_| anyhow!("accept file stream timed out"))??;
    let result = serve_stream(
        clock,
        &mut send,
        &mut recv,
        auth,
        connection.remote_id(),
        share,
    )
    .await;
    if result.is_err() {
        // In particular, a changed download must never end with a successful FIN.
        let _ = send.reset(1u32.into());
        return result;
    }
    send.finish()?;
    if let Ok(Ok(None)) = clock.timeout(DELIVERY_TIMEOUT, send.stopped()).await {
        // A transport ACK is not application receipt. Give the client time to read FIN and close.
        let _ = clock.timeout(CLOSE_GRACE, connection.closed()).await;
    }
    Ok(())
}

async fn serve_stream(
    clock: &EngineHandle,
    send: &mut SendStream,
    recv: &mut RecvStream,
    auth: &Authorization,
    peer: iroh::EndpointId,
    share: Arc<Share>,
) -> Result<()> {
    let Ok(Request { grant, operation }) = read_record(clock, recv).await else {
        return write_error(
            clock,
            send,
            "Invalid request; use a compatible Swactor Files app.",
        )
        .await;
    };
    if !matches!(&operation, Operation::Upload { .. }) && expect_fin(clock, recv).await.is_err() {
        return write_error(clock, send, "Request did not end; try again.").await;
    }
    match auth.allows(peer, grant.as_deref()) {
        Ok(true) => {}
        Ok(false) => return write_record(clock, send, &Response::Denied).await,
        Err(error) => {
            eprintln!("file pairing: {error:#}");
            return write_error(
                clock,
                send,
                "Could not save pairing; check the computer's host state.",
            )
            .await;
        }
    }
    match operation {
        Operation::List => {
            let (reply, listing) = oneshot::channel();
            clock
                .blocking_work_sender()
                .submit_owned(share, move |share| {
                    let _ = reply.send(share.list());
                })
                .map_err(|_| anyhow!("file engine stopped"))?;
            match listing.await.context("file listing worker stopped")? {
                Ok(listing) => write_record(clock, send, &Response::Files { listing }).await,
                Err(error) => {
                    eprintln!("list To phone: {error}");
                    write_error(
                        clock,
                        send,
                        "Could not list files; check the computer's To phone folder.",
                    )
                    .await
                }
            }
        }
        Operation::Download { name } => download(clock, send, &share, &name).await,
        Operation::Upload { name, size } => upload(clock, send, recv, &share, &name, size).await,
    }
}

async fn download(
    clock: &EngineHandle,
    send: &mut SendStream,
    share: &Share,
    name: &str,
) -> Result<()> {
    let (file, size) = match share.download(name) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
            return invalid_name(clock, send).await;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return write_error(clock, send, "File is not available; refresh the file list.").await;
        }
        Err(error) => {
            eprintln!("open download: {error}");
            return write_error(
                clock,
                send,
                "Could not open the file; check it on the computer.",
            )
            .await;
        }
    };
    let mut file = tokio::fs::File::from_std(file);
    write_record(clock, send, &Response::File { size }).await?;
    send_body(clock, &mut file, send, size, |_, _| {}).await
}

async fn upload(
    clock: &EngineHandle,
    send: &mut SendStream,
    recv: &mut RecvStream,
    share: &Share,
    name: &str,
    size: u64,
) -> Result<()> {
    let pending = match share.begin_upload(name) {
        Ok(upload) => upload,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
            return invalid_name(clock, send).await;
        }
        Err(error) => return upload_error(clock, send, error).await,
    };
    write_record(clock, send, &Response::Ready).await?;
    let result = tokio::select! {
        biased;
        _ = send.stopped() => return Ok(()),
        result = pending.receive(clock, recv, size) => result,
    };
    match result {
        Ok(()) => write_record(clock, send, &Response::Published).await,
        Err(UploadError::Incomplete) => {
            write_error(
                clock,
                send,
                "Upload did not complete; retry and check the computer's free space.",
            )
            .await
        }
        Err(UploadError::Local(error)) => upload_error(clock, send, error).await,
    }
}

async fn invalid_name(clock: &EngineHandle, send: &mut SendStream) -> Result<()> {
    write_error(
        clock,
        send,
        "Choose a visible file name with no folders or control characters.",
    )
    .await
}

async fn upload_error(clock: &EngineHandle, send: &mut SendStream, error: io::Error) -> Result<()> {
    if error.kind() == io::ErrorKind::AlreadyExists {
        return write_error(
            clock,
            send,
            "That name already exists in From phone; rename the file.",
        )
        .await;
    }
    eprintln!("save upload: {error}");
    write_error(
        clock,
        send,
        "Could not save the file; check the From phone folder and available space.",
    )
    .await
}

async fn write_error(clock: &EngineHandle, send: &mut SendStream, message: &str) -> Result<()> {
    write_record(
        clock,
        send,
        &Response::Error {
            message: message.to_owned(),
        },
    )
    .await
}
