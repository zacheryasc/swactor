#![cfg(windows)]

use std::collections::HashMap;
use std::io::Write;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::process::Command;
use std::time::{Duration, Instant};

use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor_engine::{BlockingWorkSender, Engine, SteppingBackend};
use swactor_process::{
    ExitStatus, ProcessOutput, ProcessOutputStream, ProcessSpec, ProcessStdin, command_spawn,
    spawn_process_stream,
};
use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
use windows_sys::Win32::System::Threading::{
    OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
};

const ROLE: &str = "SWACTOR_WINDOWS_PROCESS_TEST_ROLE";

// Ordering assertions belong to the explicit stream, not actor arrival order.

struct Harness {
    output: ProcessOutputStream,
    _input: ProcessStdin,
    events: Vec<ProcessOutput>,
}

impl Harness {
    fn spawn(blocking: BlockingWorkSender, spec: ProcessSpec) -> Self {
        let (output, input) = spawn_process_stream(&blocking, spec).unwrap();
        Self {
            output,
            _input: input,
            events: Vec::new(),
        }
    }

    fn wait_for(&mut self, ready: impl Fn(&[ProcessOutput]) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            loop {
                let mut receive = std::pin::pin!(self.output.recv());
                let event = match receive
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                {
                    std::task::Poll::Ready(Some(event)) => event,
                    _ => break,
                };
                assert!(
                    !matches!(
                        event,
                        ProcessOutput::Error { .. } | ProcessOutput::SpawnFailed { .. }
                    ),
                    "{event:?}"
                );
                self.events.push(event);
            }
            if ready(&self.events) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "process condition timed out: {:?}",
                self.events
            );
            std::thread::yield_now();
        }
    }
}

fn child_spec(test: &str, role: &str) -> ProcessSpec {
    ProcessSpec {
        command: std::env::current_exe()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
        args: vec![
            "--exact".to_owned(),
            test.to_owned(),
            "--nocapture".to_owned(),
        ],
        env: HashMap::from([(ROLE.to_owned(), role.to_owned())]),
        working_dir: None,
        label: None,
    }
}

fn stdout(events: &[ProcessOutput]) -> Vec<u8> {
    events
        .iter()
        .filter_map(|event| match event {
            ProcessOutput::Stdout(bytes) => Some(bytes.as_slice()),
            _ => None,
        })
        .flatten()
        .copied()
        .collect()
}

#[test]
fn binary_output_is_complete_before_nonzero_exit() {
    if std::env::var(ROLE).as_deref() == Ok("output") {
        assert_eq!(
            std::env::var("SWACTOR_WINDOWS_VALUE").unwrap(),
            "value with spaces"
        );
        let payload: Vec<u8> = (0..65_537).map(|n| n as u8).collect();
        let mut output = std::io::stdout().lock();
        output.write_all(b"payload=").unwrap();
        output.write_all(&payload).unwrap();
        output.flush().unwrap();
        std::io::stderr().write_all(b"\0\xffstderr").unwrap();
        std::process::exit(23);
    }
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig::default()),
        SteppingBackend::new(),
    )
    .unwrap();
    let mut spec = child_spec("binary_output_is_complete_before_nonzero_exit", "output");
    spec.env.insert(
        "SWACTOR_WINDOWS_VALUE".to_owned(),
        "value with spaces".to_owned(),
    );
    let mut harness = Harness::spawn(engine.handle().blocking_work_sender(), spec);
    harness.wait_for(|events| {
        events
            .iter()
            .any(|event| matches!(event, ProcessOutput::Exited { .. }))
    });
    assert!(matches!(
        harness.events.last(),
        Some(ProcessOutput::Exited {
            status: ExitStatus::Code(23)
        })
    ));
    let output = stdout(&harness.events);
    let start = output
        .windows(8)
        .position(|bytes| bytes == b"payload=")
        .expect("payload marker")
        + 8;
    assert_eq!(
        &output[start..],
        &(0..65_537).map(|n| n as u8).collect::<Vec<_>>()
    );
    let error: Vec<u8> = harness
        .events
        .iter()
        .filter_map(|event| match event {
            ProcessOutput::Stderr(bytes) => Some(bytes.as_slice()),
            _ => None,
        })
        .flatten()
        .copied()
        .collect();
    assert_eq!(error, b"\0\xffstderr");
}

#[test]
fn cancellation_terminates_descendants() {
    match std::env::var(ROLE).as_deref() {
        Ok("leader") => {
            let spec = child_spec("cancellation_terminates_descendants", "descendant");
            let mut command = Command::new(spec.command);
            command.args(spec.args).envs(spec.env);
            let _child = command_spawn(&mut command).unwrap();
            loop {
                std::thread::park();
            }
        }
        Ok("descendant") => {
            println!("descendant:{}", std::process::id());
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::park();
            }
        }
        _ => {}
    }
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig::default()),
        SteppingBackend::new(),
    )
    .unwrap();
    let mut harness = Harness::spawn(
        engine.handle().blocking_work_sender(),
        child_spec("cancellation_terminates_descendants", "leader"),
    );
    harness.wait_for(|events| String::from_utf8_lossy(&stdout(events)).contains("descendant:"));
    let bytes = stdout(&harness.events);
    let text = String::from_utf8_lossy(&bytes);
    let pid: u32 = text
        .split("descendant:")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    // Retain the exact descendant process identity before cancellation.
    let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    assert!(
        !handle.is_null(),
        "open live descendant: {}",
        std::io::Error::last_os_error()
    );
    let descendant = unsafe { OwnedHandle::from_raw_handle(handle) };
    harness.output.cancel().unwrap();
    harness.wait_for(|events| {
        events
            .iter()
            .any(|event| matches!(event, ProcessOutput::Exited { .. }))
    });
    assert_eq!(
        unsafe { WaitForSingleObject(descendant.as_raw_handle(), 5_000) },
        WAIT_OBJECT_0,
        "descendant survived managed cancellation"
    );
}
