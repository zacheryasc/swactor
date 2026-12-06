use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use iroh::PublicKey;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh_driver::ConnectionRegistration;
use parking_lot::Mutex;

use super::{ConnectionGuard, REUSABLE_ALPN, Service};

const MAX_RETAINED_PEERS: usize = 16;

#[derive(Default)]
pub(crate) struct Connections(Mutex<VecDeque<Arc<ShellConnection>>>);

pub(super) struct ShellConnection {
    transport: ConnectionGuard,
    _registration: ConnectionRegistration,
}

impl ShellConnection {
    pub(super) fn transport(&self) -> &Connection {
        &self.transport.0
    }
}

fn take_live(
    entries: &mut VecDeque<Arc<ShellConnection>>,
    peer: PublicKey,
) -> Option<Arc<ShellConnection>> {
    let index = entries
        .iter()
        .position(|entry| entry.transport().remote_id() == peer)?;
    let entry = entries.remove(index).expect("position is in bounds");
    entry.transport().close_reason().is_none().then_some(entry)
}

impl Connections {
    fn get(&self, peer: PublicKey) -> Option<Arc<ShellConnection>> {
        let mut entries = self.0.lock();
        let entry = take_live(&mut entries, peer)?;
        entries.push_back(Arc::clone(&entry));
        Some(entry)
    }

    pub(super) fn forget(&self, entry: &Arc<ShellConnection>) {
        self.0.lock().retain(|current| !Arc::ptr_eq(current, entry));
    }

    fn retain(&self, entry: Arc<ShellConnection>) -> Arc<ShellConnection> {
        if entry.transport().alpn() != REUSABLE_ALPN {
            return entry;
        }
        let mut entries = self.0.lock();
        // Two cold requests may dial in parallel, but publish only one transport.
        let entry = take_live(&mut entries, entry.transport().remote_id()).unwrap_or(entry);
        let evicted = if entries.len() == MAX_RETAINED_PEERS {
            entries.pop_front()
        } else {
            None
        };
        entries.push_back(Arc::clone(&entry));
        drop(entries);
        // Eviction drops only the cache reference, never an active session's lease.
        drop(evicted);
        entry
    }
}

pub(super) struct ShellStream {
    pub(super) send: SendStream,
    pub(super) recv: RecvStream,
}

impl Drop for ShellStream {
    fn drop(&mut self) {
        // Stop the member output even if stdin is half-closed or blocked.
        // The member observes STOP_SENDING independently of either byte pump.
        let _ = self.recv.stop(0u32.into());
        let _ = self.send.reset(0u32.into());
    }
}

impl Service {
    pub(super) async fn open_session(
        &self,
        peer: PublicKey,
    ) -> Result<(Arc<ShellConnection>, ShellStream)> {
        if let Some(entry) = self.connections.get(peer) {
            match self.open_shell_stream(entry.transport()).await {
                Ok(stream) => return Ok((entry, stream)),
                Err(error) if entry.transport().close_reason().is_none() => return Err(error),
                // No request was sent. It is safe to dial a replacement.
                Err(_) => {}
            }
        }
        let transport = self.dial(peer, true).await?;
        let registration = self.driver.transport_observer().register(&transport);
        let entry = self.connections.retain(Arc::new(ShellConnection {
            transport: ConnectionGuard(transport),
            _registration: registration,
        }));
        let stream = self.open_shell_stream(entry.transport()).await?;
        Ok((entry, stream))
    }

    async fn open_shell_stream(&self, connection: &Connection) -> Result<ShellStream> {
        let (send, recv) = self
            .clock
            .timeout(Duration::from_secs(10), connection.open_bi())
            .await
            .map_err(|_| anyhow::anyhow!("shell stream capacity timed out"))??;
        Ok(ShellStream { send, recv })
    }
}
