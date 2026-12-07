//! Ordered output owned by a session, never transported through actor mailboxes.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use swactor_engine::BlockingWorkSender;
use tokio::sync::Notify;

use crate::message::ProcessOutput;
#[cfg(unix)]
use crate::resources::ProcessSpawnResources;
use crate::stdin::{ProcessInput, ProcessStdin, process_input_channel, terminal_input_channel};
use crate::supervisor::{ProcessSupervisorThread, ProcessThreadHandle};
use crate::supervisor_common::{ThreadEvent, ThreadEventSink};
use crate::terminal::{TerminalInput, TerminalSize};
use crate::types::ProcessSpec;

pub(crate) const OUTPUT_CHUNK_BYTES: usize = 4096;
const OUTPUT_CHUNKS: usize = 64;

#[derive(Default)]
struct State {
    chunks: VecDeque<ProcessOutput>,
    #[cfg(feature = "fixture")]
    queued_bytes: usize,
    #[cfg(feature = "fixture")]
    queue_peak: (usize, usize),
    started: Option<ProcessOutput>,
    terminal: Option<ProcessOutput>,
    finished: bool,
    cancelled: bool,
}

pub(crate) struct OutputBuffer {
    state: Mutex<State>,
    space: Condvar,
    changed: Notify,
}

impl OutputBuffer {
    fn new(queue_capacity: usize) -> Self {
        Self {
            state: Mutex::new(State {
                chunks: VecDeque::with_capacity(queue_capacity),
                ..State::default()
            }),
            space: Condvar::new(),
            changed: Notify::new(),
        }
    }

    pub(crate) fn output(&self, stderr: bool, bytes: Vec<u8>) -> bool {
        debug_assert!(bytes.len() <= OUTPUT_CHUNK_BYTES);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        while state.chunks.len() == OUTPUT_CHUNKS && !state.cancelled {
            state = self
                .space
                .wait(state)
                .unwrap_or_else(|error| error.into_inner());
        }
        if state.cancelled {
            return false;
        }
        #[cfg(feature = "fixture")]
        {
            state.queued_bytes += bytes.len();
            state.queue_peak.0 = state.queue_peak.0.max(state.chunks.len() + 1);
            state.queue_peak.1 = state.queue_peak.1.max(state.queued_bytes);
        }
        state.chunks.push_back(if stderr {
            ProcessOutput::Stderr(bytes)
        } else {
            ProcessOutput::Stdout(bytes)
        });
        drop(state);
        self.changed.notify_one();
        true
    }

    pub(crate) fn event(&self, event: ThreadEvent) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        match event {
            ThreadEvent::Started { pid } => state.started = Some(ProcessOutput::Started { pid }),
            ThreadEvent::SpawnFailed { error } => {
                state.terminal = Some(ProcessOutput::SpawnFailed { error })
            }
            ThreadEvent::Exited { status } if state.terminal.is_none() => {
                state.terminal = Some(ProcessOutput::Exited { status });
            }
            ThreadEvent::Error { error } if state.terminal.is_none() => {
                state.terminal = Some(ProcessOutput::Error { error });
            }
            ThreadEvent::ThreadFinished => {
                state.finished = true;
                if state.terminal.is_none() {
                    state.terminal = Some(ProcessOutput::Error {
                        error: "process supervisor ended without a terminal status".to_owned(),
                    });
                }
            }
            ThreadEvent::Output { .. } => unreachable!("output uses bounded admission"),
            _ => {}
        }
        drop(state);
        self.changed.notify_one();
    }

    pub(crate) fn cancel(&self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancelled = true;
        self.space.notify_all();
    }

    async fn recv(&self, extra: &mut [Vec<u8>], limit: usize) -> Option<ProcessOutput> {
        loop {
            // Notify's retained permit covers a producer racing the state check.
            // Only this non-cloneable receiver waits, and wake count is irrelevant.
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
                if let Some(started) = state.started.take() {
                    return Some(started);
                }
                if let Some(chunk) = state.chunks.pop_front() {
                    let mut total = match &chunk {
                        ProcessOutput::Stdout(bytes) | ProcessOutput::Stderr(bytes) => bytes.len(),
                        _ => unreachable!("only data is admitted to the output ring"),
                    };
                    let mut batched = false;
                    for slot in extra {
                        let size = match (&chunk, state.chunks.front()) {
                            (ProcessOutput::Stdout(_), Some(ProcessOutput::Stdout(bytes)))
                            | (ProcessOutput::Stderr(_), Some(ProcessOutput::Stderr(bytes))) => {
                                bytes.len()
                            }
                            _ => break,
                        };
                        if size > limit.saturating_sub(total) {
                            break;
                        }
                        let Some(ProcessOutput::Stdout(bytes) | ProcessOutput::Stderr(bytes)) =
                            state.chunks.pop_front()
                        else {
                            unreachable!()
                        };
                        *slot = bytes;
                        total += size;
                        batched = true;
                    }
                    #[cfg(feature = "fixture")]
                    {
                        state.queued_bytes -= total;
                    }
                    if batched {
                        self.space.notify_all();
                    } else {
                        self.space.notify_one();
                    }
                    return Some(chunk);
                }
                if state.finished {
                    return state.terminal.take();
                }
            }
            changed.await;
        }
    }
}

/// The unique owner of a managed process and its ordered output.
///
/// `Started` precedes bytes; one terminal status follows all drained bytes. Pipes
/// preserve each descriptor's byte order, not a fictitious stdout/stderr global
/// write order. A terminal has one merged stream. Native readers backpressure at
/// 64 chunks of at most 4096 bytes, plus one pending chunk per reader and OS buffers.
/// No actor delivery or executor task is needed for process supervision.
///
/// Dropping this owner cancels and joins the process and native I/O, independently
/// of retained input handles or output consumption. Do not drop it in an actor
/// callback: native teardown is a synchronous ownership barrier.
pub struct ProcessOutputStream {
    buffer: Arc<OutputBuffer>,
    supervisor: ProcessThreadHandle,
}

impl ProcessOutputStream {
    /// Cancellation-safe ordered receive. `None` follows the terminal event.
    pub async fn recv(&mut self) -> Option<ProcessOutput> {
        self.buffer.recv(&mut [], 0).await
    }

    /// As `recv`, also taking up to N already queued chunks from the same
    /// descriptor, stopping at `limit` total bytes. Never delays the first
    /// chunk to fill a batch. Unused slots are empty; `recv` remains unchanged.
    pub async fn recv_batch<const N: usize>(
        &mut self,
        limit: usize,
    ) -> (Option<ProcessOutput>, [Vec<u8>; N]) {
        let mut extra = [const { Vec::new() }; N];
        let event = self.buffer.recv(&mut extra, limit).await;
        (event, extra)
    }

    /// Reset the ring high-water marks and observe it without borrowing the receiver.
    /// Returns ((resident chunks, bytes), (peak chunks, bytes)) since this call.
    #[cfg(feature = "fixture")]
    pub fn measure_queue(&self) -> impl Fn() -> ((usize, usize), (usize, usize)) + use<> {
        {
            let mut state = self
                .buffer
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.queue_peak = (state.chunks.len(), state.queued_bytes);
        }
        let buffer = Arc::downgrade(&self.buffer);
        move || {
            let buffer = buffer.upgrade().expect("measure a live process stream");
            let state = buffer
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            ((state.chunks.len(), state.queued_bytes), state.queue_peak)
        }
    }

    /// Immediately release blocked output producers and cancel the process tree.
    /// Already admitted chunks remain readable; unconsumed native output may be
    /// truncated by this explicit cancellation. Does not wait for stdin/output.
    pub fn cancel(&self) -> Result<(), String> {
        self.supervisor.shutdown_now()
    }

    /// Request graceful termination, preserving output backpressure and draining.
    /// Use `cancel` for teardown that must not depend on consumer progress.
    pub fn stop(&self, kill_after: Option<Duration>) -> Result<(), String> {
        self.supervisor.stop(kill_after)
    }
}

/// Start an owned pipe session with bounded ordered output and independent stdin.
/// Success admits the supervisor; OS startup is reported by `recv`.
pub fn spawn_process_stream(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
) -> Result<(ProcessOutputStream, ProcessStdin), swactor::Error> {
    spawn_pipe_stream(
        blocking,
        spec,
        #[cfg(unix)]
        ProcessSpawnResources::new(),
    )
}

/// Start an owned pipe session with additional child descriptors.
#[cfg(unix)]
pub fn spawn_process_stream_with_resources(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    resources: ProcessSpawnResources,
) -> Result<(ProcessOutputStream, ProcessStdin), swactor::Error> {
    spawn_pipe_stream(blocking, spec, resources)
}

/// Run a supervised process on the caller's stdin, stdout and stderr.
/// The stream owns cancellation and reports lifecycle events only. Its exit
/// status is not an EOF barrier for the caller's output descriptors.
#[cfg(unix)]
pub fn spawn_process_with_stdio(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    mut resources: ProcessSpawnResources,
    stdio: [std::os::fd::OwnedFd; 3],
) -> Result<ProcessOutputStream, swactor::Error> {
    resources.stdio = Some(stdio);
    spawn_stream(blocking, spec, None, resources)
}

fn spawn_pipe_stream(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    #[cfg(unix)] resources: ProcessSpawnResources,
) -> Result<(ProcessOutputStream, ProcessStdin), swactor::Error> {
    let (stdin, input) = process_input_channel();
    let stream = spawn_stream(
        blocking,
        spec,
        Some(input),
        #[cfg(unix)]
        resources,
    )?;
    Ok((stream, stdin))
}

/// Start an owned native terminal session with bounded merged output.
pub fn spawn_terminal_stream(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    size: TerminalSize,
) -> Result<(ProcessOutputStream, TerminalInput), swactor::Error> {
    spawn_pty_stream(
        blocking,
        spec,
        size,
        #[cfg(unix)]
        ProcessSpawnResources::new(),
    )
}

/// Start an owned terminal session with additional child descriptors.
#[cfg(unix)]
pub fn spawn_terminal_stream_with_resources(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    size: TerminalSize,
    resources: ProcessSpawnResources,
) -> Result<(ProcessOutputStream, TerminalInput), swactor::Error> {
    spawn_pty_stream(blocking, spec, size, resources)
}

fn spawn_pty_stream(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    size: TerminalSize,
    #[cfg(unix)] resources: ProcessSpawnResources,
) -> Result<(ProcessOutputStream, TerminalInput), swactor::Error> {
    size.validate()
        .map_err(|error| swactor::Error::from(error.to_string()))?;
    let (terminal, input) = terminal_input_channel(size);
    let stream = spawn_stream(
        blocking,
        spec,
        Some(input),
        #[cfg(unix)]
        resources,
    )?;
    Ok((stream, terminal))
}

fn spawn_stream(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    input: Option<ProcessInput>,
    #[cfg(unix)] resources: ProcessSpawnResources,
) -> Result<ProcessOutputStream, swactor::Error> {
    #[cfg(unix)]
    let capacity = if resources.stdio.is_some() {
        0
    } else {
        OUTPUT_CHUNKS
    };
    #[cfg(not(unix))]
    let capacity = OUTPUT_CHUNKS;
    let buffer = Arc::new(OutputBuffer::new(capacity));
    let supervisor = ProcessSupervisorThread::start(
        blocking,
        spec,
        #[cfg(unix)]
        resources,
        input,
        ThreadEventSink::stream(Arc::clone(&buffer)),
    )?;
    Ok(ProcessOutputStream { buffer, supervisor })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ExitStatus;

    #[test]
    fn ready_batch_respects_byte_limit_and_descriptor_boundaries() {
        let buffer = OutputBuffer::new(OUTPUT_CHUNKS);
        for (stderr, bytes) in [
            (false, &b"ab"[..]),
            (false, b"cd"),
            (false, b"e"),
            (true, b"err"),
            (false, b"last"),
        ] {
            assert!(buffer.output(stderr, bytes.to_vec()));
        }
        buffer.event(ThreadEvent::Exited {
            status: ExitStatus::Code(7),
        });
        buffer.event(ThreadEvent::ThreadFinished);
        let receive = |limit| {
            let mut extra = [Vec::new(), Vec::new()];
            let result = {
                let mut future = std::pin::pin!(buffer.recv(&mut extra, limit));
                future
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            };
            let std::task::Poll::Ready(first) = result else {
                panic!("batch waited for more data")
            };
            (first, extra.concat())
        };
        assert_eq!(
            receive(4),
            (Some(ProcessOutput::Stdout(b"ab".to_vec())), b"cd".to_vec())
        );
        for expected in [
            ProcessOutput::Stdout(b"e".to_vec()),
            ProcessOutput::Stderr(b"err".to_vec()),
            ProcessOutput::Stdout(b"last".to_vec()),
            ProcessOutput::Exited {
                status: ExitStatus::Code(7),
            },
        ] {
            assert_eq!(receive(32), (Some(expected), Vec::new()));
        }
        assert_eq!(receive(32), (None, Vec::new()));
    }

    #[test]
    fn coalesced_notifications_cannot_reorder_bytes_or_terminal_state() {
        let buffer = OutputBuffer::new(OUTPUT_CHUNKS);
        buffer.event(ThreadEvent::Started { pid: 42 });
        for index in 0..OUTPUT_CHUNKS {
            assert!(buffer.output(false, vec![index as u8]));
        }
        buffer.event(ThreadEvent::Exited {
            status: ExitStatus::Code(23),
        });
        buffer.event(ThreadEvent::ThreadFinished);
        // One retained notification for all events. Extra stale wakeups carry no
        // data or state, just as unordered/coalesced actor notifications must not.
        buffer.changed.notify_one();
        let receive = |expected| {
            let mut future = std::pin::pin!(buffer.recv(&mut [], 0));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert_eq!(
                future.as_mut().poll(&mut context),
                std::task::Poll::Ready(expected)
            );
        };
        receive(Some(ProcessOutput::Started { pid: 42 }));
        for index in 0..OUTPUT_CHUNKS {
            receive(Some(ProcessOutput::Stdout(vec![index as u8])));
        }
        receive(Some(ProcessOutput::Exited {
            status: ExitStatus::Code(23),
        }));
        receive(None);
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
#[path = "output_tests.rs"]
mod process_tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "fuzz_ir.rs"]
mod fuzz_ir;
