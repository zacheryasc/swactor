use std::io;
use std::sync::Arc;
use std::time::Duration;

use iroh::endpoint::{Connection, SendStream};
use iroh_driver::IrohDriver;
use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::access::Capability;
use crate::authority::Authority;

use super::wire::{self, Code, Failure, Operation, Outcome, Request, Response};
use super::{
    BUSY, CLOSE_TIMEOUT, DENIED, HEADER_TIMEOUT, MAX_BUDGET, UNSUPPORTED, expect_fin, failure,
};

#[cfg(target_os = "linux")]
mod linux;

/// A dedicated protocol on the member's existing authenticated Iroh endpoint.
/// Each connection carries one request; no connection or request is replayed.
pub struct Server {
    clock: EngineHandle,
    tasks: TaskSpawner,
    driver: Arc<IrohDriver>,
    authority: std::sync::Arc<Authority>,
    headers: Arc<Semaphore>,
    status: Semaphore,
    teardown: Semaphore,
    control: Semaphore,
    exec: Semaphore,
    #[cfg(target_os = "linux")]
    member: Option<swactor_machine::linux::member::MemberControl>,
}

impl Server {
    pub fn new(
        driver: Arc<IrohDriver>,
        authority: std::sync::Arc<Authority>,
        clock: EngineHandle,
        tasks: TaskSpawner,
    ) -> Self {
        Self {
            driver,
            authority,
            clock,
            tasks,
            headers: Arc::new(Semaphore::new(16)),
            status: Semaphore::new(8),
            teardown: Semaphore::new(8),
            control: Semaphore::new(16),
            exec: Semaphore::new(8),
            #[cfg(target_os = "linux")]
            member: None,
        }
    }

    #[cfg(target_os = "linux")]
    pub fn with_member(mut self, member: swactor_machine::linux::member::MemberControl) -> Self {
        self.member = Some(member);
        self
    }

    pub async fn run(self: Arc<Self>) {
        let mut ingress = self.driver.ingress_changed();
        loop {
            for (_, connection) in self.driver.drain_accepted_for_alpn(wire::ALPN) {
                // TLS identity, not enrollment or the request's claimed key.
                let Some(authorization) = self
                    .authority
                    .authorize_connection(&connection.remote_id(), Some(Capability::Machine))
                else {
                    connection.close(DENIED.into(), b"machine access required");
                    continue;
                };
                authorization.spawn(&self.tasks, connection.clone());
                let Ok(permit) = self.headers.clone().try_acquire_owned() else {
                    connection.close(BUSY.into(), b"machine headers busy");
                    continue;
                };
                let server = self.clone();
                self.tasks.spawn(async move {
                    server.receive(connection, permit).await;
                });
            }
            if ingress.changed().await.is_err() {
                return;
            }
        }
    }

    async fn receive(&self, connection: Connection, header_permit: OwnedSemaphorePermit) {
        let header = self
            .clock
            .timeout(HEADER_TIMEOUT, async {
                let (send, mut recv) = connection.accept_bi().await.map_err(io::Error::other)?;
                let received = self.clock.now().to_instant();
                let request = wire::read_request(&mut recv).await?;
                expect_fin(&mut recv).await?;
                Ok::<_, io::Error>((send, request, received))
            })
            .await;
        drop(header_permit);
        let (mut send, request, received) = match header {
            Ok(Ok(value)) => value,
            Ok(Err(error)) if error.kind() == io::ErrorKind::Unsupported => {
                connection.close(UNSUPPORTED.into(), b"unsupported machine version");
                return;
            }
            _ => {
                connection.close(0u32.into(), b"invalid or incomplete machine request");
                return;
            }
        };
        if request.key.member != self.driver.node_id().0 {
            connection.close(0u32.into(), b"wrong machine member");
            return;
        }
        let elapsed = self
            .clock
            .now()
            .to_instant()
            .saturating_duration_since(received);
        let remaining = Duration::from_millis(u64::from(request.remaining_ms))
            .min(MAX_BUDGET)
            .saturating_sub(elapsed);
        let lane = match &request.operation {
            Operation::Resources { .. } | Operation::Instance { .. } => &self.status,
            Operation::Terminate { .. } => &self.teardown,
            Operation::Exec { .. } => &self.exec,
            _ => &self.control,
        };
        let Ok(_permit) = lane.try_acquire() else {
            connection.close(BUSY.into(), b"machine operation busy");
            return;
        };
        // STOP_SENDING and connection loss both cancel pending/active Exec;
        // the service, not stream lifetime, decides what durable work settles.
        let stopped = send.stopped();
        let result = tokio::select! {
            biased;
            _ = stopped => return,
            _ = connection.closed() => return,
            result = self.dispatch(request, remaining, &mut send) => result,
        };
        if result.is_ok() && send.finish().is_ok() {
            // Let the client observe FIN before closing the dedicated session.
            let _ = self.clock.timeout(CLOSE_TIMEOUT, connection.closed()).await;
        } else {
            let _ = send.reset(0u32.into());
        }
        connection.close(0u32.into(), b"machine request ended");
    }

    async fn dispatch(
        &self,
        request: Request,
        remaining: Duration,
        send: &mut SendStream,
    ) -> io::Result<()> {
        let key = request.key;
        #[cfg(target_os = "linux")]
        if let Some(member) = &self.member {
            return self.serve_member(member, request, remaining, send).await;
        }
        let _ = remaining;
        self.reply(
            send,
            key,
            Err(failure(
                Code::Unsupported,
                "machine backend not configured on this member",
            )),
        )
        .await
    }
    async fn reply(
        &self,
        send: &mut SendStream,
        key: wire::Key,
        result: Result<Outcome, Failure>,
    ) -> io::Result<()> {
        let response = Response {
            key,
            result: result.unwrap_or_else(Outcome::Error),
        };
        match wire::write_response(send, &response).await {
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                let response = Response {
                    key,
                    result: Outcome::Error(failure(
                        Code::TooLarge,
                        "machine response exceeds its frame limit",
                    )),
                };
                wire::write_response(send, &response).await
            }
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    use iroh::endpoint::presets;
    use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, SecretKey};
    use iroh_driver::{IrohDriver, IrohDriverConfig};
    use swactor_engine::{Engine, TokioBackend, TokioConfig};

    use super::*;
    use crate::access::{Access, Capability};
    use crate::authority::Authority;
    use crate::machine::wire::{self, Code, Key, Operation, Outcome, Request};
    use crate::machine::{Call, Client};

    fn address(endpoint: &Endpoint) -> EndpointAddr {
        let mut address = EndpointAddr::new(endpoint.id());
        for mut socket in endpoint.bound_sockets() {
            if socket.ip().is_unspecified() {
                socket.set_ip(if socket.is_ipv4() {
                    Ipv4Addr::LOCALHOST.into()
                } else {
                    Ipv6Addr::LOCALHOST.into()
                });
            }
            address = address.with_ip_addr(socket);
        }
        address
    }

    fn run<F: Future<Output = ()> + Send + 'static>(tasks: TaskSpawner, test: F) {
        use futures_util::FutureExt as _;
        let (done, wait) = mpsc::channel();
        tasks.spawn(async move {
            let result = std::panic::AssertUnwindSafe(test).catch_unwind().await;
            let _ = done.send(result);
        });
        // The engine's worker threads drive the test; this thread only waits for
        // completion. Poll instead of blocking on a timer so the actor control
        // flow lint stays satisfied.
        loop {
            match wait.try_recv() {
                Ok(Ok(())) => return,
                Ok(Err(payload)) => std::panic::resume_unwind(payload),
                Err(mpsc::TryRecvError::Empty) => std::thread::yield_now(),
                Err(mpsc::TryRecvError::Disconnected) => panic!("machine test task vanished"),
            }
        }
    }

    #[test]
    fn machine_gate_and_dispatch_use_the_live_acl() {
        let engine = Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig {
                worker_threads: 2,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        let tasks = engine.task_spawner();
        let clock = engine.handle();
        let driver = Arc::new(
            IrohDriver::with_engine(
                tasks.clone(),
                clock.clone(),
                IrohDriverConfig {
                    secret_key: None,
                    relay_mode: RelayMode::Disabled,
                    bind_port: None,
                    node: Default::default(),
                    peer_auth: None,
                    additional_alpns: vec![wire::ALPN.to_vec()],
                },
            )
            .unwrap(),
        );
        let member = PublicKey::from_bytes(&driver.node_id().0).unwrap();
        let state = tempfile::tempdir().unwrap();
        let access = crate::access::Access::load(state.path(), member, BTreeSet::new()).unwrap();
        let authority = Arc::new(Authority::from_access(access.clone()));
        let server = Arc::new(Server::new(
            driver.clone(),
            authority,
            clock.clone(),
            tasks.clone(),
        ));
        let target = address(&driver.endpoint());
        let client_key = SecretKey::generate();
        let client_id = client_key.public();
        run(tasks.clone(), async move {
            let server = Arc::clone(&server);
            let tasks = tasks.clone();
            tasks.spawn(async move { server.run().await });
            let client = Endpoint::builder(presets::Minimal)
                .secret_key(client_key)
                .relay_mode(RelayMode::Disabled)
                .alpns(vec![wire::ALPN.to_vec()])
                .bind()
                .await
                .unwrap();
            let api = Client::new(client.clone(), clock.clone()).unwrap();
            let denied = api
                .call(target.clone(), Operation::Refresh, Duration::from_secs(2))
                .await;
            assert!(
                matches!(
                    denied,
                    Err(Failure {
                        code: Code::Unauthorized,
                        ..
                    })
                ),
                "ungranted machine call was not denied"
            );
            access
                .grant(client_id, Some(BTreeSet::from([Capability::Machine])), None)
                .unwrap();
            let allowed = api
                .call(target.clone(), Operation::Refresh, Duration::from_secs(2))
                .await;
            assert!(
                matches!(
                    allowed,
                    Err(Failure {
                        code: Code::Unsupported,
                        ..
                    }) | Ok(Call::Response(Outcome::Error(Failure {
                        code: Code::Unsupported,
                        ..
                    })))
                ),
                "unconfigured machine backend did not report unsupported"
            );
            access.revoke(client_id, None).unwrap();
            let revoked = api
                .call(target.clone(), Operation::Refresh, Duration::from_secs(2))
                .await;
            assert!(
                matches!(
                    revoked,
                    Err(Failure {
                        code: Code::Unauthorized,
                        ..
                    })
                ),
                "revoked machine call was not denied"
            );
            access
                .grant(client_id, Some(BTreeSet::from([Capability::Machine])), None)
                .unwrap();
            // Malformed bytes reach the server's request reader and close the
            // dedicated connection without dispatch.
            let malformed = client.connect(target.clone(), wire::ALPN).await.unwrap();
            let (mut send, _recv) = malformed.open_bi().await.unwrap();
            send.write_all(b"not a machine frame").await.unwrap();
            send.finish().unwrap();
            let closed = malformed.closed().await;
            assert!(
                matches!(
                    &closed,
                    iroh::endpoint::ConnectionError::ApplicationClosed(close)
                        if u64::from(close.error_code) == 0
                ),
                "malformed machine request did not close cleanly: {closed}"
            );
            // A well-formed request for another member is rejected before any
            // operation is dispatched.
            let wrong = client.connect(target.clone(), wire::ALPN).await.unwrap();
            let (mut send, _recv) = wrong.open_bi().await.unwrap();
            let request = Request {
                key: Key {
                    member: [0; 32],
                    request: [1; 16],
                },
                remaining_ms: 1_000,
                operation: Operation::Refresh,
            };
            wire::write_request(&mut send, &request).await.unwrap();
            send.finish().unwrap();
            let closed = wrong.closed().await;
            assert!(
                matches!(
                    &closed,
                    iroh::endpoint::ConnectionError::ApplicationClosed(close)
                        if u64::from(close.error_code) == 0
                ),
                "wrong-member request did not close cleanly: {closed}"
            );
            client.close().await;
            driver.close().await;
        });
        drop(engine);
    }
    #[test]
    fn machine_gate_requires_the_machine_capability_and_admission() {
        let node = SecretKey::from_bytes(&[7; 32]).public();
        let peer = SecretKey::from_bytes(&[9; 32]).public();
        let stranger = SecretKey::from_bytes(&[10; 32]).public();
        let access = Access::in_memory(node, [(peer, BTreeSet::from([Capability::Machine]))]);
        let authority = Arc::new(Authority::from_access(access));
        assert!(
            authority
                .authorize_connection(&peer, Some(Capability::Machine))
                .is_some()
        );
        for wrong in [Capability::Shell, Capability::Copy, Capability::Telemetry] {
            assert!(authority.authorize_connection(&peer, Some(wrong)).is_none());
        }
        assert!(
            authority
                .authorize_connection(&stranger, Some(Capability::Machine))
                .is_none()
        );
        authority.drop_peer(peer).unwrap();
        assert!(
            authority
                .authorize_connection(&peer, Some(Capability::Machine))
                .is_none()
        );
    }
}
