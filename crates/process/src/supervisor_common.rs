use std::io::{self, Read};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use crossbeam_queue::SegQueue;
use swactor_engine::{BlockingWorkSender, OwnedIoThread};

use crate::output::{OUTPUT_CHUNK_BYTES, OutputBuffer};
use crate::types::ExitStatus;

#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(windows)]
use std::os::windows::io::AsRawHandle;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ThreadCommand {
    Stop { kill_after: Option<Duration> },
    ShutdownNow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ThreadEvent {
    Started { pid: u32 },
    SpawnFailed { error: String },
    Exited { status: ExitStatus },
    Output { stderr: bool, bytes: Vec<u8> },
    Error { error: String },
    ThreadFinished,
}

#[derive(Clone)]
enum EventTarget {
    Actor {
        queue: Arc<SegQueue<ThreadEvent>>,
        pending: Arc<AtomicBool>,
        wake: Arc<dyn Fn() + Send + Sync>,
    },
    Stream(Arc<OutputBuffer>),
}

#[derive(Clone)]
pub(crate) struct ThreadEventSink {
    target: EventTarget,
    cancelled: Arc<AtomicBool>,
    output_failure: Option<Arc<dyn Fn() + Send + Sync>>,
}

pub(crate) struct ThreadEventReceiver {
    queue: Arc<SegQueue<ThreadEvent>>,
    pending: Arc<AtomicBool>,
}

pub(crate) fn thread_event_channel(
    wake: impl Fn() + Send + Sync + 'static,
) -> (ThreadEventSink, ThreadEventReceiver) {
    let queue = Arc::new(SegQueue::new());
    let pending = Arc::new(AtomicBool::new(false));
    (
        ThreadEventSink {
            target: EventTarget::Actor {
                queue: queue.clone(),
                pending: pending.clone(),
                wake: Arc::new(wake),
            },
            cancelled: Arc::new(AtomicBool::new(false)),
            output_failure: None,
        },
        ThreadEventReceiver { queue, pending },
    )
}

impl ThreadEventSink {
    pub(crate) fn stream(buffer: Arc<OutputBuffer>) -> Self {
        Self {
            target: EventTarget::Stream(buffer),
            cancelled: Arc::new(AtomicBool::new(false)),
            output_failure: None,
        }
    }

    pub(crate) fn with_output_failure(mut self, wake: impl Fn() + Send + Sync + 'static) -> Self {
        self.output_failure = Some(Arc::new(wake));
        self
    }

    fn read_failed(&self, error: io::Error) {
        self.cancel_output();
        self.push(ThreadEvent::Error {
            error: format!("read process output: {error}"),
        });
        // A failed reader cannot keep draining the child's pipe. Native cleanup
        // must not depend on an actor or the output consumer observing the error.
        if let Some(wake) = &self.output_failure {
            wake();
        }
    }

    pub(crate) fn cancel_output(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let EventTarget::Stream(buffer) = &self.target {
            buffer.cancel();
        }
    }

    pub(crate) fn push(&self, event: ThreadEvent) {
        match &self.target {
            EventTarget::Actor {
                queue,
                pending,
                wake,
            } => {
                queue.push(event);
                if !pending.swap(true, Ordering::AcqRel) {
                    struct WakeGuard<'a>(&'a AtomicBool);
                    impl Drop for WakeGuard<'_> {
                        fn drop(&mut self) {
                            if std::thread::panicking() {
                                self.0.store(false, Ordering::Release);
                            }
                        }
                    }
                    let _guard = WakeGuard(pending);
                    wake();
                }
            }
            EventTarget::Stream(buffer) => buffer.event(event),
        }
    }

    fn output(&self, stderr: bool, bytes: Vec<u8>) -> bool {
        if self.cancelled.load(Ordering::Acquire) {
            return false;
        }
        match &self.target {
            EventTarget::Actor { .. } => {
                self.push(ThreadEvent::Output { stderr, bytes });
                true
            }
            EventTarget::Stream(buffer) => buffer.output(stderr, bytes),
        }
    }
}

impl ThreadEventReceiver {
    pub(crate) fn drain(&self) -> Vec<ThreadEvent> {
        // Clear before draining: a racing producer either joins this drain or
        // installs another wake. Wake order/count never carries lifecycle state.
        self.pending.store(false, Ordering::Release);
        let mut events = Vec::new();
        while let Some(event) = self.queue.pop() {
            events.push(event);
        }
        events
    }
}

#[cfg(unix)]
pub(crate) trait NativeReader: Read + AsRawFd + Send {}
#[cfg(unix)]
impl<T: Read + AsRawFd + Send> NativeReader for T {}
#[cfg(windows)]
pub(crate) trait NativeReader: Read + AsRawHandle + Send {}
#[cfg(windows)]
impl<T: Read + AsRawHandle + Send> NativeReader for T {}

// Native waits are bounded so cancellation also releases idle readers after a
// failed kill or a descendant escaping the owned process group. No kernel read
// starts before readiness; each endpoint has exactly one reader.
fn readable(reader: &impl NativeReader, cancelled: &AtomicBool) -> io::Result<bool> {
    while !cancelled.load(Ordering::Acquire) {
        #[cfg(unix)]
        {
            let mut fd = libc::pollfd {
                fd: reader.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let result = unsafe { libc::poll(&mut fd, 1, 25) };
            if result > 0 {
                return Ok(true);
            }
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
        #[cfg(windows)]
        {
            let mut available = 0;
            let result = unsafe {
                windows_sys::Win32::System::Pipes::PeekNamedPipe(
                    reader.as_raw_handle(),
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null_mut(),
                    &mut available,
                    std::ptr::null_mut(),
                )
            };
            if result == 0 {
                let error = io::Error::last_os_error();
                if matches!(error.raw_os_error(), Some(109 | 233)) {
                    return Ok(false);
                }
                return Err(error);
            }
            if available > 0 {
                return Ok(true);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    Ok(false)
}

pub(crate) fn spawn_output_reader(
    blocking: &BlockingWorkSender,
    mut reader: impl NativeReader + 'static,
    events: ThreadEventSink,
    stderr: bool,
) -> io::Result<OwnedIoThread<()>> {
    blocking.spawn_owned_thread("process-output-reader", move || {
        let mut buffer = [0_u8; OUTPUT_CHUNK_BYTES];
        loop {
            match readable(&reader, &events.cancelled) {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    events.read_failed(error);
                    break;
                }
            }
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    if !events.output(stderr, buffer[..read].to_vec()) {
                        break;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    events.read_failed(error);
                    break;
                }
            }
        }
    })
}

pub(crate) fn join_output_readers(
    readers: &mut Vec<OwnedIoThread<()>>,
    events: &ThreadEventSink,
) -> Result<(), String> {
    let mut result = Ok(());
    for reader in readers.drain(..) {
        if reader.join().is_err() {
            events.cancel_output();
            result = Err("process output reader panicked".to_owned());
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn duplicate_and_reversed_wakes_only_drain_shared_state() {
        let wakes = Arc::new(AtomicUsize::new(0));
        let observed = wakes.clone();
        let (sink, receiver) = thread_event_channel(move || {
            observed.fetch_add(1, Ordering::Relaxed);
        });
        sink.push(ThreadEvent::Started { pid: 7 });
        for byte in 0..64 {
            assert!(sink.output(false, vec![byte]));
        }
        sink.push(ThreadEvent::Exited {
            status: ExitStatus::Code(23),
        });
        sink.push(ThreadEvent::ThreadFinished);
        assert_eq!(wakes.load(Ordering::Relaxed), 1, "wakeups coalesce");
        let events = receiver.drain();
        assert!(matches!(
            events.first(),
            Some(ThreadEvent::Started { pid: 7 })
        ));
        for (byte, event) in events[1..65].iter().enumerate() {
            assert_eq!(
                event,
                &ThreadEvent::Output {
                    stderr: false,
                    bytes: vec![byte as u8]
                }
            );
        }
        assert!(matches!(events.last(), Some(ThreadEvent::ThreadFinished)));
        // Deliver arbitrary older/duplicate mailbox wake notifications after the
        // newest one. They contain no bytes or lifecycle transitions to replay.
        for _wake in [8, 3, 8, 0, 2] {
            assert!(receiver.drain().is_empty());
        }
    }
}
