use std::sync::atomic::Ordering;

use swactor::actor::ActorAddress;
use swactor::runtime::Runtime;
use switchboard::session::{
    Admission, Effect, LeaseId, Observation, Outcome, Report, SessionActor,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::linux::NativeSession;
use super::*;

impl Service {
    pub(super) async fn serve_contained(
        &self,
        connection: &Connection,
        target: PublicKey,
        (recv, send): (&mut RecvStream, &mut SendStream),
        spec: ProcessSpec,
        size: Option<TerminalSize>,
        mut timings: Option<&mut Timings>,
    ) -> Result<()> {
        let lease = LeaseId(
            self.next_lease
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .map_err(|_| anyhow::anyhow!("shell lease identities exhausted"))?,
        );
        let admission = Admission::authorize(
            lease,
            connection.remote_id(),
            target,
            self.driver.endpoint().id(),
        )
        .context("shell admission requires the local member")?;
        let mut owner = SessionControl::new(&self.runtime, lease, admission)?;
        let stopped = send.stopped();
        let stopped = async move {
            let _ = stopped.await;
        };
        tokio::pin!(stopped);
        owner.expect(Effect::Launch).await?;
        let launch = {
            let _submit = StartupSpan::start(
                timings
                    .as_deref_mut()
                    .map(|timings| &mut timings.launch_submit_us),
            );
            NativeSession::begin(self.clock.blocking_work_sender(), spec, size)
        };
        let mut native = match launch {
            Ok(native) => native,
            Err(error) => {
                owner.finish(Observation::LaunchFailed, None).await?;
                return Err(error);
            }
        };
        let startup = {
            let _confirm = StartupSpan::start(
                timings
                    .as_deref_mut()
                    .map(|timings| &mut timings.launch_confirm_us),
            );
            tokio::select! {
                biased;
                () = &mut stopped => None,
                started = self.clock.timeout(Duration::from_secs(10), native.wait_started()) => {
                    Some(started.map_err(|_| anyhow::anyhow!("contained process startup timed out"))
                        .and_then(|result| result))
                }
            }
        };
        match startup {
            Some(Ok(())) => {
                owner.report(Observation::Started)?;
                owner.expect(Effect::Ready).await?;
            }
            Some(Err(error)) => {
                owner
                    .finish(Observation::LaunchFailed, Some(&mut native))
                    .await?;
                return Err(error);
            }
            None => {
                owner.finish(Observation::Cancel, Some(&mut native)).await?;
                return Ok(());
            }
        }

        if let Some(timings) = timings {
            timings.path_at_ready = Some(selected_path(connection));
            return owner
                .run(stopped, (recv, send), native, &mut timings.output)
                .await;
        }
        owner
            .run(stopped, (recv, send), native, &mut Stages::<()>::default())
            .await
    }
}

async fn pump(
    send: &mut impl ShellWire,
    recv: &mut (impl AsyncRead + Unpin),
    shell: &mut ShellSession,
    stages: &mut Stages<impl Stage>,
) -> Result<StreamOutcome> {
    write_frame(send, &Frame::Ready).await?;
    // The output pump owns the writer, so keepalive acknowledgements are
    // queued by the input side and serialized with process output here.
    let (ack_sender, mut ack_receiver) = unbounded_channel();
    tokio::select! {
        result = receive_input_acked(recv, &mut shell.input, &ack_sender) => result.map(|()| StreamOutcome::Cancelled),
        result = drain_output_acked(send, &mut shell.events, &mut ack_receiver, stages) => result.map(|_| StreamOutcome::Drained),
    }
}

enum StreamOutcome {
    Drained,
    Cancelled,
}

struct SessionControl<'a> {
    runtime: &'a Runtime,
    address: ActorAddress,
    lease: LeaseId,
    effects: UnboundedReceiver<switchboard::session::SessionEffect>,
}

impl<'a> SessionControl<'a> {
    fn new(runtime: &'a Runtime, lease: LeaseId, admission: Admission) -> Result<Self> {
        let (effects, receive) = unbounded_channel();
        let address = runtime
            .spawn(SessionActor::new(admission, effects))
            .map_err(|error| anyhow::anyhow!("start shell lifecycle: {error:?}"))?;
        Ok(Self {
            runtime,
            address,
            lease,
            effects: receive,
        })
    }

    fn report(&self, observation: Observation) -> Result<()> {
        self.runtime
            .send_to(
                self.address,
                Report {
                    lease: self.lease,
                    observation,
                },
            )
            .map_err(|error| anyhow::anyhow!("report shell lifecycle: {error:?}"))
    }

    async fn next(&mut self) -> Result<Effect> {
        Ok(self
            .effects
            .recv()
            .await
            .context("shell lifecycle stopped")?
            .effect)
    }

    async fn expect(&mut self, expected: Effect) -> Result<()> {
        let actual = self.next().await?;
        ensure!(
            actual == expected,
            "unexpected shell lifecycle effect: {actual:?}"
        );
        Ok(())
    }

    async fn run(
        &mut self,
        stopped: std::pin::Pin<&mut impl Future<Output = ()>>,
        (recv, send): (&mut (impl AsyncRead + Unpin), &mut impl ShellWire),
        native: NativeSession,
        stages: &mut Stages<impl Stage>,
    ) -> Result<()> {
        let (mut shell, mut lease, mut exit) = native.into_running()?;
        let mut stopped = stopped;
        let mut cancelled = false;
        let mut failure = None;
        let outcome = {
            let io = pump(send, recv, &mut shell, stages);
            let exit = exit.wait();
            let seal = lease.seal();
            tokio::pin!(io, exit, seal);
            let (mut io_pending, mut exit_pending, mut sealing) = (true, true, false);
            loop {
                tokio::select! {
                    biased;
                    () = &mut stopped, if !cancelled => {
                        cancelled = true;
                        self.report(Observation::Cancel)?;
                    }
                    status = &mut exit, if exit_pending && !cancelled => {
                        exit_pending = false;
                        match status {
                            Ok(code) => self.report(Observation::Exited(code))?,
                            Err(error) => {
                                failure = Some(error);
                                cancelled = true;
                                self.report(Observation::Cancel)?;
                            }
                        }
                    }
                    result = &mut io, if io_pending && !cancelled => {
                        io_pending = false;
                        match result {
                            Ok(StreamOutcome::Drained) => self.report(Observation::OutputDrained)?,
                            stopped => {
                                failure = stopped.err();
                                cancelled = true;
                                self.report(Observation::Cancel)?;
                            }
                        }
                    }
                    result = &mut seal, if sealing => {
                        result.context("seal and release shell namespace")?;
                        sealing = false;
                        self.report(Observation::SealedEmpty)?;
                    }
                    effect = self.next() => match effect? {
                        Effect::SealAndStop => sealing = true,
                        Effect::Complete(outcome) => break outcome,
                        effect => bail!("unexpected running shell effect: {effect:?}"),
                    }
                }
            }
        };
        match (outcome, failure) {
            (Outcome::Exited(code), None) if !cancelled => {
                measure(&mut stages.write, write_frame(send, &Frame::Exit(code))).await
            }
            (_, Some(error)) => Err(error),
            _ => Ok(()),
        }
    }

    async fn finish(
        &mut self,
        observation: Observation,
        native: Option<&mut NativeSession>,
    ) -> Result<()> {
        let outcome = match observation {
            Observation::LaunchFailed => Outcome::LaunchFailed,
            Observation::Cancel => Outcome::Cancelled,
            _ => unreachable!("finish requires a termination observation"),
        };
        self.report(observation)?;
        self.expect(Effect::SealAndStop).await?;
        if let Some(native) = native {
            native
                .seal()
                .await
                .context("seal and release shell namespace")?;
        }
        self.report(Observation::SealedEmpty)?;
        self.expect(Effect::Complete(outcome)).await
    }
}

impl Drop for SessionControl<'_> {
    fn drop(&mut self) {
        let _ = self.runtime.stop_actor(self.address);
    }
}
