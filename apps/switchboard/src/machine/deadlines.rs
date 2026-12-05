use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use anyhow::{Result, anyhow};
use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Runtime};
use swactor_engine::{ActorTimer, EngineHandle};
use tokio::sync::Notify;

struct Expirations;

impl ActorInterface for Expirations {
    type Incoming = Arc<Notify>;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, signal: Arc<Notify>) {
        signal.notify_one();
    }
}

/// Monotonic leases for machine I/O, driven by one typed actor per endpoint.
#[derive(Clone)]
pub struct Deadlines {
    clock: EngineHandle,
    sender: ExternalSender,
    actor: ActorAddress,
}

#[derive(Clone, Copy, Debug)]
pub struct Expired;

impl Deadlines {
    pub fn new(runtime: &Runtime, clock: EngineHandle) -> Result<Self> {
        let actor = runtime
            .spawn(Expirations)
            .map_err(|error| anyhow!("start machine deadline actor: {error:?}"))?;
        Ok(Self {
            clock,
            sender: runtime.create_sender(),
            actor,
        })
    }

    pub fn clock(&self) -> &EngineHandle {
        &self.clock
    }

    pub async fn within<F: Future>(
        &self,
        delay: Duration,
        operation: F,
    ) -> Result<F::Output, Expired> {
        if delay.is_zero() {
            return Err(Expired);
        }
        let until = self
            .clock
            .now()
            .to_instant()
            .checked_add(delay)
            .ok_or(Expired)?;
        tokio::pin!(operation);
        if let Poll::Ready(result) = poll_fn(|cx| Poll::Ready(operation.as_mut().poll(cx))).await {
            return Ok(result);
        }
        let delay = until.saturating_duration_since(self.clock.now().to_instant());
        if delay.is_zero() {
            return Err(Expired);
        }
        let expire = Arc::new(Notify::new());
        let _timer = CancelOnDrop(self.clock.send_after(
            delay,
            self.sender.clone(),
            self.actor,
            expire.clone(),
        ));
        tokio::select! {
            biased;
            _ = expire.notified() => Err(Expired),
            done = operation => Ok(done),
        }
    }
}

struct CancelOnDrop(ActorTimer);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
