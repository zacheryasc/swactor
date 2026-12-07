//! Match one service lease to the init command and return credit only for free slots.

use std::future::{Future, pending};
use std::io;
use std::time::Duration;

use swactor_engine::{EngineHandle, Timer};
use swactor_process::{ProcessOutput, ProcessOutputStream, ProcessStdin};
use tokio::sync::{mpsc, watch};

use super::{Guest, Launcher};
use crate::linux::{host::Diagnostic, init::KILL_SETTLEMENT_LIMIT};
use crate::protocol::{
    Decoder, MAX_CONTROL_FRAME,
    init::{self, Argv, CommandId, Disposition, ExecFailure, InitFrame, SupervisorFrame},
};
use crate::service::{Budget, ExecEnd, ExecFrame, ExecStream, ExecWork};

fn failure(detail: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::new("exec", detail)
}

impl Guest {
    /// Drive one admitted Exec lease, including cancellation and group settlement.
    /// An error (or a dropped future) forbids reuse; the instance owner must tear
    /// down the native resources. It does not authorize resource release.
    pub async fn execute(&mut self, work: ExecWork) -> Result<(), Diagnostic> {
        let id = work.id();
        let command = CommandId {
            setup: self.identity,
            sequence: id.sequence,
        };
        let result = if id.instance_id != self.identity.instance_id
            || id.owner_epoch != self.identity.owner_epoch
        {
            Err(failure("Exec lease does not match this guest"))
        } else if self.unsettled {
            Err(failure("previous guest command did not settle"))
        } else {
            let cancel = work.cancellation();
            let cancelled = *cancel.borrow();
            if cancelled {
                // No wire dispatch occurred and the init accepts increasing IDs.
                Ok(ExecEnd::Cancelled)
            } else {
                self.unsettled = true;
                let mut reader = Reader {
                    output: &mut self.output,
                    session: &mut self.protocol,
                    state: &mut self.read,
                    drain_limit: self.launcher.timing.post_leader_drain,
                };
                reader.state.diagnostic.clear();
                run(
                    &self.launcher,
                    &mut self.input,
                    &mut reader,
                    &work,
                    command,
                    cancel,
                )
                .await
            }
        };
        match result {
            Ok(end) => {
                self.unsettled = false;
                work.finish(end);
                Ok(())
            }
            Err(error) => {
                self.unsettled = true;
                self.protocol.close();
                work.finish(ExecEnd::InitLost(error.to_string()));
                Err(error)
            }
        }
    }

    /// Drive the process owner even when there is no Exec to observe it. Valid
    /// stale acknowledgments can trail a command terminal; new observations
    /// while idle or a closed control stream retire the instance.
    pub(in crate::linux) async fn idle_loss(&mut self) -> Diagnostic {
        loop {
            match self.read.next_accepted(&mut self.protocol, |_| Ok(())) {
                Ok(None) => (),
                Ok(Some(())) => return failure("unexpected idle init frame"),
                Err(error) => return error,
            }
            match self.output.recv().await {
                Some(ProcessOutput::Stdout(bytes)) => {
                    self.read.batch = bytes;
                    self.read.offset = 0;
                }
                Some(ProcessOutput::Stderr(bytes)) => {
                    let diag = &mut self.read.diagnostic;
                    diag.extend_from_slice(&bytes[..bytes.len().min(512 - diag.len())]);
                }
                event => {
                    return failure(format_args!(
                        "idle init closed ({event:?}): {}",
                        String::from_utf8_lossy(&self.read.diagnostic),
                    ));
                }
            }
        }
    }
}

async fn run(
    launcher: &Launcher,
    input: &mut ProcessStdin,
    reader: &mut Reader<'_>,
    work: &ExecWork,
    command: CommandId,
    cancel: watch::Receiver<bool>,
) -> Result<ExecEnd, Diagnostic> {
    let limit = launcher.timing.startup;
    let budget = Budget::from_remaining(&launcher.clock, limit).map_err(failure)?;
    let mut state = Command {
        deadline: Some(Deadline {
            budget,
            timer: launcher.clock.timer(budget.remaining(&launcher.clock)),
            limit,
            stage: "waiting for Exec start",
        }),
        cancel,
        cancelling: false,
        cancel_sent: false,
        received: 0,
        granted: 0,
    };
    let bytes = {
        let argv = Argv::from_os(work.argv()).map_err(failure)?;
        encode(
            reader.session,
            &mut [0; MAX_CONTROL_FRAME],
            SupervisorFrame::Exec { command, argv },
        )?
    };
    // Await delivery under the startup budget. There are no frames for this
    // command before these bytes arrive, and the write owns an ordered slot.
    tokio::select! {
        biased;
        error = expired(&launcher.clock, state.deadline.as_mut()) => return Err(error),
        written = input.write_all(bytes) => written.map_err(failure)?,
    }

    loop {
        let control = if state.cancelling {
            if state.cancel_sent {
                None
            } else {
                state.cancel_sent = true;
                Some(SupervisorFrame::Cancel(command))
            }
        } else {
            // Slots free now, less the credit already outstanding on the wire.
            let through = state
                .received
                .checked_add(work.output_capacity() as u64)
                .ok_or_else(|| failure("Exec output sequence exhausted"))?;
            if through > state.granted {
                state.granted = through;
                Some(SupervisorFrame::OutputCredit { command, through })
            } else {
                None
            }
        };
        if let Some(control) = control {
            let bytes = encode(reader.session, &mut [0; 64], control)?;
            let write = input.write_all(bytes);
            tokio::pin!(write);
            loop {
                // Keep draining process observations while its stdin writer is
                // in progress. Do not restart a possibly accepted write.
                let event = state
                    .next(&launcher.clock, reader, work, write.as_mut(), false)
                    .await?;
                if matches!(event, Event::Written) {
                    break;
                }
                if let Some(end) = state.observe(launcher, event)? {
                    return Ok(end);
                }
            }
        } else {
            let event = state
                .next(&launcher.clock, reader, work, pending(), true)
                .await?;
            if let Some(end) = state.observe(launcher, event)? {
                return Ok(end);
            }
        }
    }
}

fn encode(
    session: &mut init::Session,
    buffer: &mut [u8],
    frame: SupervisorFrame<'_>,
) -> Result<Vec<u8>, Diagnostic> {
    let (bytes, disposition) = session.send_supervisor(buffer, frame).map_err(failure)?;
    if disposition != Disposition::Accepted {
        return Err(failure("local command control rejected by session"));
    }
    Ok(bytes.into())
}

// Only command startup and explicit cancellation have acknowledgment deadlines.
// A running command can be silent indefinitely.
struct Deadline {
    budget: Budget,
    timer: Timer,
    limit: Duration,
    stage: &'static str,
}

async fn expired(clock: &EngineHandle, deadline: Option<&mut Deadline>) -> Diagnostic {
    let Some(deadline) = deadline else {
        return pending().await;
    };
    if !deadline.budget.remaining(clock).is_zero() {
        (&mut deadline.timer).await;
    }
    too_late(deadline)
}

fn too_late(Deadline { limit, stage, .. }: &Deadline) -> Diagnostic {
    failure(format_args!(
        "{stage}: {} ms deadline elapsed without guest settlement",
        limit.as_millis()
    ))
}

struct Command {
    deadline: Option<Deadline>,
    cancel: watch::Receiver<bool>,
    cancelling: bool,
    cancel_sent: bool,
    received: u64,
    granted: u64,
}

enum Event {
    Written,
    Cancel,
    Space,
    Started,
    Payload(u64),
    End(ExecEnd),
}

impl Command {
    async fn next(
        &mut self,
        clock: &EngineHandle,
        reader: &mut Reader<'_>,
        work: &ExecWork,
        write: impl Future<Output = io::Result<()>>,
        idle_writer: bool,
    ) -> Result<Event, Diagnostic> {
        tokio::select! {
            biased;
            error = expired(clock, self.deadline.as_mut()) => Err(error),
            changed = self.cancel.changed(), if !self.cancelling => {
                if changed.is_err() || *self.cancel.borrow_and_update() {
                    Ok(Event::Cancel)
                } else {
                    Ok(Event::Space)
                }
            }
            written = write => written.map(|()| Event::Written).map_err(failure),
            () = work.wait_output_space(), if idle_writer && !self.cancelling && self.granted == self.received => Ok(Event::Space),
            observation = reader.next(work, self.cancel_sent) => observation,
        }
    }

    fn observe(
        &mut self,
        launcher: &Launcher,
        event: Event,
    ) -> Result<Option<ExecEnd>, Diagnostic> {
        if let Some(deadline) = &self.deadline
            && deadline.budget.remaining(&launcher.clock).is_zero()
        {
            return Err(too_late(deadline));
        }
        match event {
            Event::Started if !self.cancelling => self.deadline = None,
            Event::Cancel => {
                self.cancelling = true;
                let limit = launcher.timing.cancellation_grace
                    + KILL_SETTLEMENT_LIMIT
                    + launcher.timing.startup;
                let budget = Budget::from_remaining(&launcher.clock, limit).map_err(failure)?;
                self.deadline = Some(Deadline {
                    budget,
                    timer: launcher.clock.timer(budget.remaining(&launcher.clock)),
                    limit,
                    stage: "waiting for Exec cancellation cleanup",
                });
            }
            Event::Payload(chunk) => self.received = chunk,
            Event::End(end) => return Ok(Some(end)),
            Event::Written | Event::Space | Event::Started => (),
        }
        Ok(None)
    }
}

pub(super) struct ReadState {
    decoder: Decoder<{ init::MAX_DATA_FRAME }>,
    batch: Vec<u8>,
    offset: usize,
    diagnostic: Vec<u8>,
}

impl ReadState {
    /// Start from bytes that followed the accepted Ready. They may complete a
    /// duplicate Ready (ignored by the session) or malformed control (failed).
    pub(super) fn with_trailing(trailing: Vec<u8>) -> Self {
        Self {
            decoder: Decoder::new(),
            batch: trailing,
            offset: 0,
            diagnostic: Vec::new(),
        }
    }

    fn next_accepted<T>(
        &mut self,
        session: &mut init::Session,
        observe: impl FnOnce(InitFrame<'_>) -> Result<T, Diagnostic>,
    ) -> Result<Option<T>, Diagnostic> {
        let mut bytes = &self.batch[self.offset..];
        while !bytes.is_empty() {
            let decoded = self.decoder.push(&mut bytes).map_err(failure)?;
            self.offset = self.batch.len() - bytes.len();
            let Some(frame) = decoded else { break };
            let (frame, disposition) = session.receive_init(frame).map_err(failure)?;
            // RequestRejected acknowledges a replay, including one of the
            // active ID. It does not settle or invalidate the original lease.
            if disposition == Disposition::Accepted {
                return observe(frame).map(Some);
            }
        }
        Ok(None)
    }
}

struct Reader<'a> {
    output: &'a mut ProcessOutputStream,
    session: &'a mut init::Session,
    state: &'a mut ReadState,
    drain_limit: Duration,
}

impl Reader<'_> {
    async fn next(&mut self, work: &ExecWork, cancel_sent: bool) -> Result<Event, Diagnostic> {
        let drain_limit = self.drain_limit;
        loop {
            if let Some(event) = self
                .state
                .next_accepted(self.session, |frame| match frame {
                    InitFrame::ExecStarted(_) => Ok(Event::Started),
                    InitFrame::Stdout { chunk, bytes, .. } => {
                        payload(work, ExecStream::Stdout, chunk, bytes)
                    }
                    InitFrame::Stderr { chunk, bytes, .. } => {
                        payload(work, ExecStream::Stderr, chunk, bytes)
                    }
                    InitFrame::ExecFinished { exit, .. } => Ok(Event::End(match exit {
                        init::Exit::Code(code) => ExecEnd::Exited(i32::from(code)),
                        init::Exit::Signal {
                            number,
                            core_dumped,
                        } => ExecEnd::Signaled {
                            number,
                            core_dumped,
                        },
                    })),
                    InitFrame::ExecError {
                        failure: ExecFailure::Cancelled,
                        ..
                    } if !cancel_sent => Err(failure("init reported unsolicited cancellation")),
                    InitFrame::ExecError { failure, .. } => Ok(Event::End(match failure {
                        ExecFailure::ExecutionFailed => {
                            ExecEnd::Failed("guest could not execute the program".into())
                        }
                        ExecFailure::Cancelled => ExecEnd::Cancelled,
                        ExecFailure::IncompleteOutput => {
                            ExecEnd::IncompleteOutput { limit: drain_limit }
                        }
                    })),
                    _ => Err(failure("unexpected init observation during Exec")),
                })?
            {
                return Ok(event);
            }
            match self.output.recv().await {
                Some(ProcessOutput::Stdout(bytes)) => {
                    self.state.batch = bytes;
                    self.state.offset = 0;
                }
                Some(ProcessOutput::Stderr(bytes)) => {
                    let diag = &mut self.state.diagnostic;
                    diag.extend_from_slice(&bytes[..bytes.len().min(512 - diag.len())]);
                }
                event => {
                    self.state.decoder.finish().map_err(failure)?;
                    return Err(failure(format_args!(
                        "init closed before Exec terminal ({event:?}): {}",
                        String::from_utf8_lossy(&self.state.diagnostic)
                    )));
                }
            }
        }
    }
}

fn payload(
    work: &ExecWork,
    stream: ExecStream,
    chunk: u64,
    bytes: &[u8],
) -> Result<Event, Diagnostic> {
    // A connected caller receives every in-flight frame, including frames
    // crossing a Cancel or a terminal that already won at init.
    if !work.output_closed() {
        let frame = ExecFrame::new(stream, bytes).expect("decoder enforces output size");
        match work.try_output(frame) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => (),
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err(failure("init output exceeded reserved forwarding credit"));
            }
        }
    }
    Ok(Event::Payload(chunk))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::InstanceId;

    #[test]
    fn p07_active_replay_does_not_preempt_original_terminal() {
        let setup = init::Identity {
            instance_id: InstanceId([7; 16]),
            owner_epoch: 1,
            setup_sequence: 1,
        };
        let command = CommandId { setup, sequence: 1 };
        let mut supervisor = init::Session::new(setup).unwrap();
        let mut guest = init::Session::new(setup).unwrap();
        let mut wire = [0; 128];
        let (hello, _) = supervisor
            .send_supervisor(&mut wire, SupervisorFrame::Hello(setup))
            .unwrap();
        guest.receive_supervisor(hello).unwrap();
        let (ready, _) = guest.send_init(&mut wire, InitFrame::Ready(setup)).unwrap();
        supervisor.receive_init(ready).unwrap();
        let exec = SupervisorFrame::Exec {
            command,
            argv: Argv::new(&["/bin/fixture", "quiet"]).unwrap(),
        };
        let (exec_bytes, _) = supervisor.send_supervisor(&mut wire, exec).unwrap();
        assert_eq!(
            guest.receive_supervisor(exec_bytes).unwrap().1,
            Disposition::Accepted
        );
        assert_eq!(
            guest.receive_supervisor(exec_bytes).unwrap().1,
            Disposition::RejectReplay
        );

        let mut read = ReadState::with_trailing(Vec::new());
        let (bytes, _) = guest
            .send_init(&mut wire, InitFrame::ExecStarted(command))
            .unwrap();
        read.batch.extend_from_slice(bytes);
        let (bytes, _) = guest
            .send_init(&mut wire, InitFrame::RequestRejected(command))
            .unwrap();
        read.batch.extend_from_slice(bytes);
        let start = read
            .next_accepted(&mut supervisor, |frame| {
                assert_eq!(frame, InitFrame::ExecStarted(command));
                Ok(command)
            })
            .unwrap();
        assert_eq!(start, Some(command));
        assert_eq!(
            read.next_accepted(&mut supervisor, |frame| {
                panic!("replay produced an observation before the original terminal: {frame:?}");
            })
            .unwrap(),
            None::<()>
        );

        let finished = InitFrame::ExecFinished {
            command,
            exit: init::Exit::Code(23),
        };
        let (bytes, _) = guest.send_init(&mut wire, finished).unwrap();
        read.batch.extend_from_slice(bytes);
        assert_eq!(
            read.next_accepted(&mut supervisor, |frame| match frame {
                InitFrame::ExecFinished {
                    command: received,
                    exit: init::Exit::Code(code),
                } if received == command => Ok(code),
                _ => panic!("unexpected terminal observation: {frame:?}"),
            })
            .unwrap(),
            Some(23)
        );
    }
}
