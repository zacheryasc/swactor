//! `session`: real shell pumps and real child sessions. Synthetic duplexes
//! exercise watchdog/partial-read boundaries; pipe and terminal steps use
//! actual `/bin/sh` children. Native exec steps enter through `Service::request`
//! and the CLI input pump, with independent argv, byte-stream, and exit models.

use std::sync::{Arc, Mutex};

use iroh_driver::{IrohDriver, IrohDriverConfig};
use serde::{Deserialize, Serialize};
use swactor_engine::{BlockingWorkSender, Engine};
use swactor_process::{ProcessOutput, ProcessSpec, TerminalSize};
use tokio::io::AsyncWriteExt;

use crate::protocol::{Frame, read_frame};
use crate::remote_shell::{
    Service, ShellSession, receive_input, session_output, shell_spec, start_session,
};
use crate::shell_cli::{await_ready, forward_input, forward_output};

use super::Failure;
use super::frames::{Value, decode_model, encode_model, fragmented};
use super::support::Random;

pub const MAX_STEPS: usize = 8;
const MAX_PARTS: usize = 4;
const MAX_PART_BYTES: usize = 256;
const MAX_INPUT_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Size {
    pub rows: u16,
    pub cols: u16,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Step {
    Startup {
        parts: Vec<Vec<u8>>,
    },
    OutputPump {
        parts: Vec<Vec<u8>>,
    },
    DuplicateReady {
        parts: Vec<Vec<u8>>,
    },
    ClientEof {
        script: Vec<u8>,
    },
    ClientOutput {
        frames: Vec<Value>,
        chunk: usize,
    },
    PipeEcho {
        input: Vec<u8>,
    },
    PipeExit,
    PipeSignal,
    PipeQuiet,
    Terminal {
        size: Size,
        resize: Option<Size>,
    },
    TerminalEof,
    RealStartup,
    OpenOrder,
    Concurrent {
        first: Vec<u8>,
        second: Vec<u8>,
    },
    Exec {
        args: Vec<String>,
        input: Vec<u8>,
        status: u8,
    },
    ExecCancel,
    ExecMissing,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum StepObs {
    Startup {
        ok: bool,
        pings: u8,
        error: bool,
    },
    OutputPump {
        frames: Vec<Value>,
        pings: u8,
        ok: bool,
    },
    DuplicateReady {
        startup_ok: bool,
        duplicate_rejected: bool,
    },
    ClientEof {
        stdin: Vec<u8>,
        closed: bool,
        completed: bool,
    },
    ClientOutput {
        ready: bool,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        status: Option<i32>,
        error: bool,
    },
    Pipe {
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        exit: Option<i32>,
        started: bool,
    },
    PipeExit {
        exit: Option<i32>,
        broken_stdin: bool,
        started: bool,
    },
    Concurrent {
        first: PipeObs,
        second: PipeObs,
    },
    Terminal {
        started: bool,
        merged: Vec<u8>,
        stderr: Vec<u8>,
        exit: Option<i32>,
        initial_size_seen: bool,
        resized_seen: bool,
    },
    #[cfg(target_os = "linux")]
    TerminalEof {
        closed_input: bool,
        exited: bool,
    },
    RealStartup {
        ready: bool,
        stdout: Vec<u8>,
        exit: Option<i32>,
        error: Option<String>,
    },
    OpenOrder {
        rejected: bool,
        ready_sent: bool,
    },
    Exec {
        ready: bool,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        exit: Option<i32>,
        output_failed: bool,
        request_failed: bool,
    },
    ExecCancel {
        ready: bool,
        request_failed: bool,
        exited: bool,
        descendants: usize,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct PipeObs {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit: Option<i32>,
    pub started: bool,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.steps.is_empty() || self.steps.len() > MAX_STEPS {
            return Err(format!("session case needs 1..={MAX_STEPS} steps"));
        }
        for step in &self.steps {
            match step {
                Step::Startup { parts } | Step::DuplicateReady { parts } => {
                    validate_parts(parts)?;
                    let bytes = flatten(parts);
                    let (frames, complete) = decode_sequence(&bytes);
                    if !complete {
                        return Err("startup watchdog program must end at a frame boundary".into());
                    }
                    if matches!(step, Step::Startup { .. }) && frames.len() != 1 {
                        return Err("startup program must contain exactly one frame".into());
                    }
                    if matches!(step, Step::DuplicateReady { .. })
                        && !(frames.len() == 2
                            && frames.iter().all(|frame| matches!(frame, Value::Ready)))
                    {
                        return Err("duplicate-ready program must contain two Ready frames".into());
                    }
                }
                Step::OutputPump { parts } => {
                    validate_parts(parts)?;
                    let (frames, complete) = decode_sequence(&flatten(parts));
                    if !complete || frames.is_empty() {
                        return Err("output pump program must contain complete frames".into());
                    }
                    if frames.iter().any(|frame| {
                        !matches!(
                            frame,
                            Value::Stdout(_)
                                | Value::Stderr(_)
                                | Value::Exit(_)
                                | Value::Error(_)
                                | Value::Ping
                        )
                    }) {
                        return Err("output pump program contains a non-output frame".into());
                    }
                    if !matches!(frames.last(), Some(Value::Exit(_) | Value::Error(_))) {
                        return Err("output pump program must end in a terminal frame".into());
                    }
                }
                Step::ClientEof { script } => {
                    if script.len() > MAX_INPUT_BYTES {
                        return Err("client EOF script exceeds 4096 bytes".into());
                    }
                }
                Step::ClientOutput { frames, chunk } => {
                    if frames.is_empty() || frames.len() > 8 || *chunk == 0 {
                        return Err("client output needs 1..=8 frames and a positive chunk".into());
                    }
                    let mut total = 0;
                    for frame in frames {
                        total += encode_model(frame)
                            .map_err(|()| "client output frame is not encodable".to_owned())?
                            .len();
                    }
                    if total > MAX_INPUT_BYTES {
                        return Err("client output program exceeds 4096 bytes".into());
                    }
                }
                Step::PipeEcho { input } => {
                    if input.len() > MAX_INPUT_BYTES {
                        return Err("pipe input exceeds 4096 bytes".into());
                    }
                }
                Step::Exec { args, input, .. } => {
                    if args.len() > 16
                        || args.iter().any(|arg| arg.len() > 256 || arg.contains('\0'))
                    {
                        return Err(
                            "exec needs at most 16 NUL-free arguments of at most 256 bytes".into(),
                        );
                    }
                    if input.len() > MAX_INPUT_BYTES {
                        return Err("exec input exceeds 4096 bytes".into());
                    }
                }
                Step::Concurrent { first, second } => {
                    if first.len() > MAX_INPUT_BYTES || second.len() > MAX_INPUT_BYTES {
                        return Err("pipe input exceeds 4096 bytes".into());
                    }
                }
                Step::Terminal { size, resize } => {
                    if size.rows == 0 || size.cols == 0 {
                        return Err("terminal dimensions must be nonzero".into());
                    }
                    if let Some(size) = resize
                        && (size.rows == 0 || size.cols == 0)
                    {
                        return Err("resize dimensions must be nonzero".into());
                    }
                }
                Step::PipeExit
                | Step::PipeSignal
                | Step::PipeQuiet
                | Step::TerminalEof
                | Step::RealStartup
                | Step::OpenOrder
                | Step::ExecCancel
                | Step::ExecMissing => {}
            }
        }
        Ok(())
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        let observation = self.observe()?;
        check(self, &observation)?;
        Ok(observation)
    }

    pub fn observe(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|detail| Failure::new("invalid_case", detail))?;
        let (engine, tasks, _runtime) = super::support::test_engine(2)
            .map_err(|error| Failure::new("switchboard.startup", error))?;
        let clock = engine.handle();
        let blocking = clock.blocking_work_sender();
        let needs_service = self.steps.iter().any(|step| {
            matches!(
                step,
                Step::Startup { .. }
                    | Step::OutputPump { .. }
                    | Step::DuplicateReady { .. }
                    | Step::RealStartup
                    | Step::OpenOrder
                    | Step::Exec { .. }
                    | Step::ExecCancel
                    | Step::ExecMissing
            )
        });
        let service = if needs_service {
            Some(test_service(&engine, tasks.clone())?)
        } else {
            None
        };
        let slot: Arc<Mutex<Option<Result<Observation, Failure>>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&slot);
        let owned = self.clone();
        crate::test_support::run(tasks, async move {
            let result = run(&owned, &blocking, service.as_deref()).await;
            if let Some(service) = &service {
                service.driver.close().await;
            }
            *sink.lock().unwrap() = Some(result);
        });
        let result = slot
            .lock()
            .unwrap()
            .take()
            .expect("session observation slot");
        drop(engine);
        result
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.steps.len() > 1 {
            for index in 0..self.steps.len() {
                let mut steps = self.steps.clone();
                steps.remove(index);
                reduced.push(Self { steps });
            }
        }
        for (index, step) in self.steps.iter().enumerate() {
            for replacement in reduce_step(step) {
                let mut steps = self.steps.clone();
                steps[index] = replacement;
                reduced.push(Self { steps });
            }
        }
        reduced
    }
}

fn validate_parts(parts: &[Vec<u8>]) -> Result<(), String> {
    if parts.is_empty() || parts.len() > MAX_PARTS {
        return Err(format!("1..={MAX_PARTS} parts are required"));
    }
    if parts.iter().any(|part| part.len() > MAX_PART_BYTES) {
        return Err("part exceeds 256 bytes".into());
    }
    let mut prefix = Vec::new();
    for part in &parts[..parts.len() - 1] {
        prefix.extend_from_slice(part);
        if decode_model(&prefix).is_ok() {
            return Err("a non-final part must not complete a frame".into());
        }
    }
    Ok(())
}

fn flatten(parts: &[Vec<u8>]) -> Vec<u8> {
    parts.iter().flatten().copied().collect()
}

fn decode_sequence(bytes: &[u8]) -> (Vec<Value>, bool) {
    let mut frames = Vec::new();
    let mut position = 0;
    while position < bytes.len() {
        match decode_model(&bytes[position..]) {
            Ok((Some(frame), consumed)) => {
                frames.push(frame);
                position += consumed;
            }
            Ok((None, _)) => return (frames, true),
            Err(()) => return (frames, false),
        }
    }
    (frames, true)
}

pub(super) const CALLER: [u8; 32] = [7; 32];

pub(super) fn caller() -> iroh::PublicKey {
    iroh::SecretKey::from_bytes(&CALLER).public()
}

pub(super) fn fixture_service(
    engine: &Engine,
    tasks: swactor_engine::TaskSpawner,
    access: impl FnOnce(iroh::PublicKey) -> switchboard::access::Access,
) -> Result<Arc<Service>, Failure> {
    let driver = Arc::new(
        IrohDriver::with_engine(
            tasks.clone(),
            engine.handle(),
            IrohDriverConfig {
                secret_key: None,
                relay_mode: iroh::RelayMode::Disabled,
                bind_port: None,
                node: Default::default(),
                peer_auth: None,
                additional_alpns: Vec::new(),
            },
        )
        .map_err(|error| Failure::new("switchboard.startup", error.to_string()))?,
    );
    let operator =
        iroh::PublicKey::from_bytes(&driver.node_id().0).expect("fixture driver identity");
    let access = access(operator);
    let observability = crate::observability::Observability::new(
        driver.clone(),
        engine.handle(),
        tasks,
        access.clone(),
    );
    Ok(Arc::new(Service {
        clock: engine.handle(),
        driver,
        access,
        authority: None,
        name: "switchboard-fuzz-ir".to_owned(),
        shell: "/bin/sh".to_owned(),
        observability,
    }))
}

fn test_service(
    engine: &Engine,
    tasks: swactor_engine::TaskSpawner,
) -> Result<Arc<Service>, Failure> {
    fixture_service(engine, tasks, |operator| {
        switchboard::access::Access::in_memory(
            operator,
            [(
                caller(),
                std::collections::BTreeSet::from([switchboard::access::Capability::Shell]),
            )],
        )
    })
}

async fn run(
    case: &Case,
    blocking: &BlockingWorkSender,
    service: Option<&Service>,
) -> Result<Observation, Failure> {
    let mut steps = Vec::with_capacity(case.steps.len());
    for step in &case.steps {
        steps.push(match step {
            Step::Startup { parts } => observe_startup(service, parts).await?,
            Step::OutputPump { parts } => observe_output(service, parts).await?,
            Step::DuplicateReady { parts } => observe_duplicate_ready(service, parts).await?,
            Step::ClientEof { script } => observe_client_eof(script).await?,
            Step::ClientOutput { frames, chunk } => observe_client_output(frames, *chunk).await?,
            Step::PipeEcho { input } => {
                let script = "printf 'OUT_LIVE\\n'; printf 'ERR_LIVE\\n' >&2; cat; exit 23";
                observe_pipe(blocking, script, input).await?
            }
            Step::PipeExit => observe_pipe_exit(blocking).await?,
            Step::PipeSignal => observe_pipe(blocking, "kill -TERM $$", &[]).await?,
            Step::PipeQuiet => observe_pipe(blocking, "printf quiet", &[]).await?,
            Step::Terminal { size, resize } => observe_terminal(blocking, *size, *resize).await?,
            Step::TerminalEof => observe_terminal_eof(blocking).await?,
            Step::RealStartup => observe_real_startup(service).await?,
            Step::OpenOrder => observe_open_order(service).await?,
            Step::Exec { args, input, status } => {
                // Only this fixed script is interpreted. Generated values are
                // separate argv entries, never executable shell source.
                let mut command_args = vec![
                    "-c".to_owned(),
                    "code=$1; shift; printf 'EXEC_OUT\\000'; for arg do printf '%s\\000' \"$arg\"; done; printf 'EXEC_ERR\\000' >&2; /bin/cat; exit \"$code\"".to_owned(),
                    "switchboard-fuzz-exec".to_owned(),
                    status.to_string(),
                ];
                command_args.extend(args.iter().cloned());
                observe_exec(service, "/bin/sh", command_args, input).await?
            }
            Step::ExecMissing => observe_exec(service, "/dev/null/switchboard-fuzz-exec", Vec::new(), &[]).await?,
            Step::ExecCancel => observe_exec_cancel(service).await?,
            Step::Concurrent { first, second } => {
                let (first, second) = tokio::join!(
                    pipe_echo(blocking, first),
                    pipe_echo(blocking, second),
                );
                StepObs::Concurrent { first: first?, second: second? }
            }
        });
    }
    Ok(Observation { steps })
}

async fn observe_startup(service: Option<&Service>, parts: &[Vec<u8>]) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.startup", "missing shell service fixture"))?;
    let (mut remote_writer, mut remote_reader) = tokio::io::duplex(256);
    let (mut local_reader, mut local_writer) = tokio::io::duplex(256);
    let handshake = service.await_startup(&mut remote_reader, &mut local_writer);
    let peer = async {
        let last = parts.len() - 1;
        for part in &parts[..last] {
            remote_writer
                .write_all(part)
                .await
                .map_err(|error| error.to_string())?;
            match read_frame(&mut local_reader)
                .await
                .map_err(|error| error.to_string())?
            {
                Some(Frame::Ping) => {}
                _ => return Err("startup watchdog sent an unexpected local frame".to_owned()),
            }
        }
        remote_writer
            .write_all(&parts[last])
            .await
            .map_err(|error| error.to_string())?;
        Ok::<u8, String>(last as u8)
    };
    let (result, pings) = tokio::join!(handshake, peer);
    let pings = pings.map_err(|detail| Failure::new("switchboard.partial-read", detail))?;
    Ok(StepObs::Startup {
        ok: result.is_ok(),
        pings,
        error: result.is_err(),
    })
}

async fn observe_output(service: Option<&Service>, parts: &[Vec<u8>]) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.startup", "missing shell service fixture"))?;
    let (mut remote_writer, mut remote_reader) = tokio::io::duplex(256);
    let (mut local_reader, local_writer) = tokio::io::duplex(1024);
    let pump = async move {
        let mut local_writer = local_writer;
        let result = service
            .forward_output(&mut remote_reader, &mut local_writer, None)
            .await;
        drop(local_writer);
        result
    };
    let peer = async {
        let last = parts.len() - 1;
        let mut pings = 0u8;
        for part in &parts[..last] {
            remote_writer
                .write_all(part)
                .await
                .map_err(|error| error.to_string())?;
            match read_frame(&mut local_reader)
                .await
                .map_err(|error| error.to_string())?
            {
                Some(Frame::Ping) => pings += 1,
                _ => {
                    return Err(
                        "output watchdog emitted a frame before a partial read completed"
                            .to_owned(),
                    );
                }
            }
        }
        remote_writer
            .write_all(&parts[last])
            .await
            .map_err(|error| error.to_string())?;
        let mut frames = Vec::new();
        while let Some(frame) = read_frame(&mut local_reader)
            .await
            .map_err(|error| error.to_string())?
        {
            frames.push(frame_value(frame));
        }
        Ok::<(u8, Vec<Value>), String>((pings, frames))
    };
    let (result, peer) = tokio::join!(pump, peer);
    let (pings, frames) =
        peer.map_err(|detail| Failure::new("switchboard.partial-read", detail))?;
    Ok(StepObs::OutputPump {
        frames,
        pings,
        ok: result.is_ok(),
    })
}

async fn observe_duplicate_ready(
    service: Option<&Service>,
    parts: &[Vec<u8>],
) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.startup", "missing shell service fixture"))?;
    let (mut remote_writer, mut remote_reader) = tokio::io::duplex(256);
    let (_local_reader, mut local_writer) = tokio::io::duplex(256);
    let handshake = service.await_startup(&mut remote_reader, &mut local_writer);
    let peer = async {
        remote_writer
            .write_all(&flatten(parts))
            .await
            .map_err(|error| error.to_string())?;
        drop(remote_writer);
        Ok::<(), String>(())
    };
    let (startup, peer) = tokio::join!(handshake, peer);
    peer.map_err(|detail| Failure::new("switchboard.startup", detail))?;
    let duplicate_rejected = service
        .forward_output(&mut remote_reader, &mut local_writer, None)
        .await
        .is_err();
    Ok(StepObs::DuplicateReady {
        startup_ok: startup.is_ok(),
        duplicate_rejected,
    })
}

async fn observe_client_eof(script: &[u8]) -> Result<StepObs, Failure> {
    let (mut writer, mut reader) = tokio::io::duplex(256);
    let mut input = script;
    let receive = async {
        let mut stdin = Vec::new();
        let mut closed = false;
        loop {
            match read_frame(&mut reader).await {
                Ok(Some(Frame::Stdin(bytes))) => stdin.extend(bytes),
                Ok(Some(Frame::StdinClosed)) => {
                    closed = true;
                    break;
                }
                _ => break,
            }
        }
        (stdin, closed)
    };
    let send = forward_input(&mut input, &mut writer, true, None);
    let (completed, (stdin, closed)) = tokio::select! {
        result = send => (true, { let _ = result; (Vec::new(), false) }),
        output = receive => (false, output),
    };
    Ok(StepObs::ClientEof {
        stdin,
        closed,
        completed,
    })
}

async fn observe_client_output(frames: &[Value], chunk: usize) -> Result<StepObs, Failure> {
    let mut bytes = Vec::new();
    for frame in frames {
        bytes.extend(
            encode_model(frame)
                .map_err(|()| Failure::new("invalid_case", "client output frame"))?,
        );
    }
    let mut reader = fragmented(bytes, chunk);
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut ready = false;
    let mut error = false;
    let mut status = None;
    if await_ready(&mut reader, None).await.is_err() {
        error = true;
    } else {
        ready = true;
        match forward_output(&mut reader, &mut stdout, &mut stderr, None).await {
            Ok(code) => status = Some(code),
            Err(_) => error = true,
        }
    }
    Ok(StepObs::ClientOutput {
        ready,
        stdout,
        stderr,
        status,
        error,
    })
}

fn sh(script: &str) -> ProcessSpec {
    ProcessSpec {
        command: "/bin/sh".to_owned(),
        args: vec!["-c".to_owned(), script.to_owned()],
        env: Default::default(),
        working_dir: None,
        label: Some("switchboard-fuzz-child".to_owned()),
    }
}

async fn observe_pipe(
    blocking: &BlockingWorkSender,
    script: &str,
    input: &[u8],
) -> Result<StepObs, Failure> {
    let output = pipe_echo_script(blocking, script, input).await?;
    Ok(StepObs::Pipe {
        stdout: output.stdout,
        stderr: output.stderr,
        exit: output.exit,
        started: output.started,
    })
}

async fn pipe_echo(blocking: &BlockingWorkSender, input: &[u8]) -> Result<PipeObs, Failure> {
    pipe_echo_script(
        blocking,
        "printf 'OUT_LIVE\\n'; printf 'ERR_LIVE\\n' >&2; cat; exit 23",
        input,
    )
    .await
}

async fn pipe_echo_script(
    blocking: &BlockingWorkSender,
    script: &str,
    input: &[u8],
) -> Result<PipeObs, Failure> {
    let mut session = start_session(blocking.clone(), sh(script), None)
        .map_err(|error| Failure::new("switchboard.startup", error.to_string()))?;
    let started = matches!(
        session.events.process.recv().await,
        Some(ProcessOutput::Started { .. })
    );
    if !started {
        return Ok(PipeObs {
            stdout: Vec::new(),
            stderr: Vec::new(),
            exit: None,
            started: false,
        });
    }
    let ShellSession {
        input: mut shell_input,
        mut events,
    } = session;
    let (mut source_writer, mut source_reader) = tokio::io::duplex(256);
    let mut encoded = encode_model(&Value::Stdin(input.to_vec()))
        .map_err(|()| Failure::new("invalid_case", "pipe input frame"))?;
    encoded.extend(
        encode_model(&Value::StdinClosed)
            .map_err(|()| Failure::new("invalid_case", "stdin close frame"))?,
    );
    // Poll the bounded feeder with both real pumps. Keep its write half alive
    // after StdinClosed: wire EOF would cancel the session before Exit drains.
    let feeder = async {
        source_writer
            .write_all(&encoded)
            .await
            .map_err(|error| Failure::new("switchboard.pipe-eof", error.to_string()))?;
        std::future::pending::<Result<(), Failure>>().await
    };
    let mut output = Vec::new();
    let input_pump = receive_input(&mut source_reader, &mut shell_input);
    let output_pump = session_output(&mut output, &mut events);
    tokio::select! {
        result = feeder => result?,
        result = output_pump => result.map_err(|error| Failure::new("switchboard.status", error.to_string()))?,
        result = input_pump => {
            return Err(Failure::new("switchboard.pipe-eof", format!("input pump preempted authoritative exit: {result:?}")));
        }
    }
    drop(source_writer);
    drop(shell_input);
    if events.process.recv().await.is_some() {
        return Err(Failure::new(
            "switchboard.status",
            "process events continued after terminal status",
        ));
    }
    // Dropping the output owner synchronously joins the native supervisor/I/O.
    drop(events);
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut exit = None;
    for frame in decode_output(&output)? {
        match frame {
            Value::Stdout(bytes) => stdout.extend(bytes),
            Value::Stderr(bytes) => stderr.extend(bytes),
            Value::Exit(code) => exit = Some(code),
            other => {
                return Err(Failure::new(
                    "switchboard.stream-separation",
                    format!("unexpected pipe frame {other:?}"),
                ));
            }
        }
    }
    Ok(PipeObs {
        stdout,
        stderr,
        exit,
        started,
    })
}

async fn observe_pipe_exit(blocking: &BlockingWorkSender) -> Result<StepObs, Failure> {
    let mut session = start_session(blocking.clone(), sh("exit 23"), None)
        .map_err(|error| Failure::new("switchboard.startup", error.to_string()))?;
    let started = matches!(
        session.events.process.recv().await,
        Some(ProcessOutput::Started { .. })
    );
    if !started {
        return Ok(StepObs::PipeExit {
            exit: None,
            broken_stdin: false,
            started: false,
        });
    }
    let ShellSession {
        mut input,
        mut events,
    } = session;
    let mut output = Vec::new();
    session_output(&mut output, &mut events)
        .await
        .map_err(|error| Failure::new("switchboard.status", error.to_string()))?;
    let exit = decode_output(&output)?
        .into_iter()
        .find_map(|frame| match frame {
            Value::Exit(code) => Some(code),
            _ => None,
        });
    let broken_stdin = input.write_chunk(&mut b"late".to_vec()).await.is_err();
    Ok(StepObs::PipeExit {
        exit,
        broken_stdin,
        started,
    })
}

async fn observe_terminal(
    blocking: &BlockingWorkSender,
    size: Size,
    resize: Option<Size>,
) -> Result<StepObs, Failure> {
    let terminal_size = TerminalSize {
        rows: size.rows,
        cols: size.cols,
    };
    let mut session = start_session(
        blocking.clone(),
        shell_spec("/bin/sh", true),
        Some(terminal_size),
    )
    .map_err(|error| Failure::new("switchboard.startup", error.to_string()))?;
    let started = matches!(
        session.events.process.recv().await,
        Some(ProcessOutput::Started { .. })
    );
    if !started {
        return Ok(StepObs::Terminal {
            started: false,
            merged: Vec::new(),
            stderr: Vec::new(),
            exit: None,
            initial_size_seen: false,
            resized_seen: false,
        });
    }
    let ShellSession {
        mut input,
        mut events,
    } = session;
    let (mut wire, mut frames) = tokio::io::duplex(4096);
    let output = session_output(&mut wire, &mut events);
    let interact = async {
        let mut first = b"value=41\nstty size\nprintf '%s\\n' \"$((value + 1))\"\n".to_vec();
        input
            .write_chunk(&mut first)
            .await
            .map_err(|error| error.to_string())?;
        let initial_marker = format!("{} {}", size.rows, size.cols);
        let resized_marker = resize.map(|size| format!("{} {}", size.rows, size.cols));
        let mut merged = Vec::new();
        let mut stderr = Vec::new();
        let mut exit = None;
        let mut initial_size_seen = false;
        let mut resized_seen = resize.is_none();
        let mut resized = false;
        loop {
            match read_frame(&mut frames)
                .await
                .map_err(|error| error.to_string())?
            {
                Some(Frame::Stdout(bytes)) => {
                    merged.extend(&bytes);
                    if !initial_size_seen && contains(&merged, initial_marker.as_bytes()) {
                        initial_size_seen = true;
                        if let Some(size) = resize {
                            input
                                .resize(TerminalSize {
                                    rows: size.rows,
                                    cols: size.cols,
                                })
                                .await
                                .map_err(|error| error.to_string())?;
                            input
                                .write_chunk(
                                    &mut b"stty size\nprintf '%s\\n' \"$((value + 2))\" >&2\nexit 23\n"
                                        .to_vec(),
                                )
                                .await
                                .map_err(|error| error.to_string())?;
                        } else {
                            input
                                .write_chunk(
                                    &mut b"printf '%s\\n' \"$((value + 2))\" >&2\nexit 23\n"
                                        .to_vec(),
                                )
                                .await
                                .map_err(|error| error.to_string())?;
                        }
                        resized = true;
                    }
                    if resized
                        && !resized_seen
                        && let Some(marker) = &resized_marker
                        && contains(&merged, marker.as_bytes())
                    {
                        resized_seen = true;
                    }
                }
                Some(Frame::Stderr(bytes)) => stderr.extend(bytes),
                Some(Frame::Exit(code)) => {
                    exit = Some(code);
                    break;
                }
                Some(Frame::Ping) => {}
                Some(_) => return Err("unexpected terminal frame".to_owned()),
                None => break,
            }
        }
        Ok::<(Vec<u8>, Vec<u8>, Option<i32>, bool, bool), String>((
            merged,
            stderr,
            exit,
            initial_size_seen,
            resized_seen,
        ))
    };
    let (output, interact) = tokio::join!(output, interact);
    output.map_err(|error| Failure::new("switchboard.terminal-eof", error.to_string()))?;
    let (merged, stderr, exit, initial_size_seen, resized_seen) =
        interact.map_err(|detail| Failure::new("switchboard.terminal-eof", detail))?;
    Ok(StepObs::Terminal {
        started,
        merged,
        stderr,
        exit,
        initial_size_seen,
        resized_seen,
    })
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

async fn observe_real_startup(service: Option<&Service>) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.startup", "missing shell service fixture"))?;
    let target = service.driver.listen_addr();
    let open = encode_model(&Value::Open { target })
        .map_err(|()| Failure::new("invalid_case", "open frame"))?;
    let (mut request_writer, mut request_reader) = tokio::io::duplex(256);
    let (mut response_reader, response_writer) = tokio::io::duplex(2048);
    let request = async move {
        let mut response_writer = response_writer;
        let result = service
            .request(&mut request_reader, &mut response_writer, 0, &caller())
            .await;
        drop(response_writer);
        result
    };
    let client = async {
        request_writer
            .write_all(&open)
            .await
            .map_err(|error| error.to_string())?;
        let ready = matches!(
            read_frame(&mut response_reader).await,
            Ok(Some(Frame::Ready))
        );
        let mut input = encode_model(&Value::Stdin(b"printf 'READY_OK\\n'\nexit 23\n".to_vec()))
            .map_err(|()| "command frame".to_owned())?;
        input.extend(
            encode_model(&Value::StdinClosed).map_err(|()| "stdin close frame".to_owned())?,
        );
        request_writer
            .write_all(&input)
            .await
            .map_err(|error| error.to_string())?;
        let mut stdout = Vec::new();
        let mut exit = None;
        let mut error = None;
        loop {
            match read_frame(&mut response_reader).await {
                Ok(Some(Frame::Stdout(bytes))) => stdout.extend(bytes),
                Ok(Some(Frame::Stderr(_))) => {}
                Ok(Some(Frame::Exit(code))) => exit = Some(code),
                Ok(Some(Frame::Error(text))) => {
                    error = Some(text);
                    break;
                }
                Ok(Some(Frame::Ping)) => {}
                Ok(Some(other)) => {
                    error = Some(format!("unexpected frame {other:?}"));
                    break;
                }
                Ok(None) => break,
                Err(read_error) => {
                    error = Some(read_error.to_string());
                    break;
                }
            }
        }
        Ok::<(bool, Vec<u8>, Option<i32>, Option<String>), String>((ready, stdout, exit, error))
    };
    let (request, client) = tokio::join!(request, client);
    let (ready, stdout, exit, mut error) =
        client.map_err(|detail| Failure::new("switchboard.startup", detail))?;
    if let Err(request) = request {
        error.get_or_insert(request.to_string());
    }
    Ok(StepObs::RealStartup {
        ready,
        stdout,
        exit,
        error,
    })
}

async fn observe_exec(
    service: Option<&Service>,
    program: &str,
    args: Vec<String>,
    input: &[u8],
) -> Result<StepObs, Failure> {
    let service =
        service.ok_or_else(|| Failure::new("switchboard.exec", "missing shell service fixture"))?;
    let opening = encode_model(&Value::Exec {
        target: service.driver.listen_addr(),
        program: program.to_owned(),
        args,
    })
    .map_err(|()| Failure::new("invalid_case", "exec frame"))?;
    let (mut request_writer, mut request_reader) = tokio::io::duplex(256);
    let (mut response_reader, mut response_writer) = tokio::io::duplex(256);
    let request = async move {
        let result = service
            .request(&mut request_reader, &mut response_writer, 0, &caller())
            .await;
        drop(response_writer);
        result
    };
    let client = async move {
        request_writer
            .write_all(&opening)
            .await
            .map_err(|error| Failure::new("switchboard.exec", error.to_string()))?;
        let ready = await_ready(&mut response_reader, None).await.is_ok();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit = None;
        let mut output_failed = !ready;
        if ready {
            let mut input = input;
            tokio::select! {
                result = forward_input(&mut input, &mut request_writer, false, None) => {
                    return Err(Failure::new("switchboard.exec-eof", format!("stdin pump preempted remote exit: {result:?}")));
                }
                result = forward_output(&mut response_reader, &mut stdout, &mut stderr, None) => {
                    match result {
                        Ok(code) => exit = Some(code),
                        Err(_) => output_failed = true,
                    }
                }
            }
        }
        Ok(StepObs::Exec {
            ready,
            stdout,
            stderr,
            exit,
            output_failed,
            request_failed: false,
        })
    };
    let (request, client) = tokio::join!(request, client);
    let mut observation = client?;
    if let StepObs::Exec { request_failed, .. } = &mut observation {
        *request_failed = request.is_err();
    }
    Ok(observation)
}

#[cfg(not(target_os = "linux"))]
async fn observe_exec_cancel(_service: Option<&Service>) -> Result<StepObs, Failure> {
    Err(Failure::new(
        "unsupported_capability",
        "exec cancellation identity checks require Linux pidfds",
    ))
}

#[cfg(target_os = "linux")]
async fn observe_exec_cancel(service: Option<&Service>) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.exec-cancel", "missing shell service fixture"))?;
    // The owned shell and its ordinary process-group descendant both remain
    // live until cancellation. The sleep also bounds a broken cleanup path.
    let opening = encode_model(&Value::Exec {
        target: service.driver.listen_addr(),
        program: "/bin/sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "/bin/sleep 10 & child=$!; printf '%s %s\\n' \"$$\" \"$child\"; wait \"$child\""
                .to_owned(),
        ],
    })
    .map_err(|()| Failure::new("invalid_case", "exec cancellation frame"))?;
    let (mut request_writer, mut request_reader) = tokio::io::duplex(256);
    let (mut response_reader, mut response_writer) = tokio::io::duplex(256);
    let request = async move {
        let result = service
            .request(&mut request_reader, &mut response_writer, 0, &caller())
            .await;
        drop(response_writer);
        result
    };
    let client = async move {
        request_writer
            .write_all(&opening)
            .await
            .map_err(|error| Failure::new("switchboard.exec-cancel", error.to_string()))?;
        let ready = await_ready(&mut response_reader, None).await.is_ok();
        let mut identities = Vec::new();
        if ready {
            let mut bytes = Vec::new();
            while !bytes.contains(&b'\n') {
                match read_frame(&mut response_reader).await {
                    Ok(Some(Frame::Stdout(part))) if bytes.len() + part.len() <= 64 => {
                        bytes.extend(part)
                    }
                    _ => {
                        return Err(Failure::new(
                            "switchboard.exec-cancel",
                            "missing bounded process identity line",
                        ));
                    }
                }
            }
            let text = std::str::from_utf8(&bytes)
                .map_err(|error| Failure::new("switchboard.exec-cancel", error.to_string()))?;
            let pids = text
                .split_whitespace()
                .map(str::parse::<u32>)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| Failure::new("switchboard.exec-cancel", error.to_string()))?;
            if pids.len() != 2 || pids.contains(&0) || pids[0] == pids[1] {
                return Err(Failure::new(
                    "switchboard.exec-cancel",
                    "expected distinct leader and descendant identities",
                ));
            }
            identities.extend(pids.into_iter().map(Identity::open));
        }
        // Unlike ordered stdin EOF, transport EOF cancels the whole request.
        let cancelled_at = std::time::Instant::now();
        drop(request_writer);
        Ok::<_, Failure>((ready, identities, cancelled_at))
    };
    let (request, client) = tokio::join!(request, client);
    let (ready, identities, cancelled_at) = client?;
    let descendants = identities.len().saturating_sub(1);
    // Natural expiry of the bounded fixture must not masquerade as cancellation.
    let exited = identities.len() == 2
        && identities.iter().all(Identity::exited)
        && cancelled_at.elapsed() < std::time::Duration::from_secs(5);
    Ok(StepObs::ExecCancel {
        ready,
        request_failed: request.is_err(),
        exited,
        descendants,
    })
}

async fn observe_open_order(service: Option<&Service>) -> Result<StepObs, Failure> {
    let service = service
        .ok_or_else(|| Failure::new("switchboard.open-order", "missing shell service fixture"))?;
    let mut rejected = true;
    let mut ready_sent = false;
    for value in [
        Value::Stdin(b"bad".to_vec()),
        Value::Open {
            target: "wrong-node".to_owned(),
        },
        Value::Ping,
    ] {
        let bytes =
            encode_model(&value).map_err(|()| Failure::new("invalid_case", "open-order frame"))?;
        let mut output = Vec::new();
        if service
            .request(&mut bytes.as_slice(), &mut output, 0, &caller())
            .await
            .is_ok()
        {
            rejected = false;
        }
        let mut position = 0;
        while position < output.len() {
            match decode_model(&output[position..]) {
                Ok((Some(Value::Ready), consumed)) => {
                    ready_sent = true;
                    position += consumed;
                }
                Ok((Some(_), consumed)) => position += consumed,
                _ => break,
            }
        }
    }
    Ok(StepObs::OpenOrder {
        rejected,
        ready_sent,
    })
}

#[cfg(not(target_os = "linux"))]
async fn observe_terminal_eof(_blocking: &BlockingWorkSender) -> Result<StepObs, Failure> {
    Err(Failure::new(
        "unsupported_capability",
        "terminal EOF child reaping requires a Linux pidfd in the unit target",
    ))
}

#[cfg(target_os = "linux")]
async fn observe_terminal_eof(blocking: &BlockingWorkSender) -> Result<StepObs, Failure> {
    let mut session = start_session(
        blocking.clone(),
        shell_spec("/bin/sh", true),
        Some(TerminalSize { rows: 24, cols: 80 }),
    )
    .map_err(|error| Failure::new("switchboard.startup", error.to_string()))?;
    let pid = match session.events.process.recv().await {
        Some(ProcessOutput::Started { pid }) => pid,
        _ => {
            return Ok(StepObs::TerminalEof {
                closed_input: false,
                exited: false,
            });
        }
    };
    let identity = Identity::open(pid);
    let ShellSession { mut input, events } = session;
    let bytes = encode_model(&Value::StdinClosed)
        .map_err(|()| Failure::new("invalid_case", "stdin close frame"))?;
    let mut reader = fragmented(bytes, 1);
    let closed_input = receive_input(&mut reader, &mut input).await.is_ok();
    drop(input);
    drop(events);
    let exited = {
        identity.wait();
        true
    };
    Ok(StepObs::TerminalEof {
        closed_input,
        exited,
    })
}

fn decode_output(bytes: &[u8]) -> Result<Vec<Value>, Failure> {
    let (frames, complete) = decode_sequence(bytes);
    if !complete {
        return Err(Failure::new(
            "switchboard.frame-fields",
            "session output ended inside a frame",
        ));
    }
    Ok(frames)
}

fn frame_value(frame: Frame) -> Value {
    super::frames::from_protocol(frame)
}

fn reduce_step(step: &Step) -> Vec<Step> {
    let mut reduced = Vec::new();
    match step {
        Step::Startup { parts } | Step::OutputPump { parts } | Step::DuplicateReady { parts } => {
            if parts.len() > 2 {
                for index in 0..parts.len() {
                    let mut parts = parts.clone();
                    parts.remove(index);
                    let candidate = match step {
                        Step::Startup { .. } => Step::Startup { parts },
                        Step::OutputPump { .. } => Step::OutputPump { parts },
                        _ => Step::DuplicateReady { parts },
                    };
                    reduced.push(candidate);
                }
            }
            if let Some(last) = parts.last()
                && last.len() > 1
            {
                let mut parts = parts.clone();
                parts.last_mut().unwrap().pop();
                reduced.push(match step {
                    Step::Startup { .. } => Step::Startup { parts },
                    Step::OutputPump { .. } => Step::OutputPump { parts },
                    _ => Step::DuplicateReady { parts },
                });
            }
        }
        Step::ClientEof { script } if script.len() > 1 => reduced.push(Step::ClientEof {
            script: script[..script.len() / 2].to_vec(),
        }),
        Step::ClientOutput { frames, chunk } => {
            if frames.len() > 1 {
                for index in 0..frames.len() {
                    let mut frames = frames.clone();
                    frames.remove(index);
                    reduced.push(Step::ClientOutput {
                        frames,
                        chunk: *chunk,
                    });
                }
            }
            if *chunk > 1 {
                reduced.push(Step::ClientOutput {
                    frames: frames.clone(),
                    chunk: 1,
                });
            }
        }
        Step::Exec {
            args,
            input,
            status,
        } => {
            for index in 0..args.len() {
                let mut shorter = args.clone();
                shorter.remove(index);
                reduced.push(Step::Exec {
                    args: shorter,
                    input: input.clone(),
                    status: *status,
                });
                if !args[index].is_empty() {
                    let mut shorter = args.clone();
                    shorter[index] = args[index]
                        .chars()
                        .take(args[index].chars().count() / 2)
                        .collect();
                    reduced.push(Step::Exec {
                        args: shorter,
                        input: input.clone(),
                        status: *status,
                    });
                }
            }
            if !input.is_empty() {
                reduced.push(Step::Exec {
                    args: args.clone(),
                    input: input[..input.len() / 2].to_vec(),
                    status: *status,
                });
            }
            if *status != 0 {
                reduced.push(Step::Exec {
                    args: args.clone(),
                    input: input.clone(),
                    status: 0,
                });
            }
        }
        Step::PipeEcho { input } if input.len() > 1 => {
            reduced.push(Step::PipeEcho {
                input: input[..input.len() / 2].to_vec(),
            });
        }
        Step::Concurrent { first, second } => {
            if first.len() > 1 {
                reduced.push(Step::Concurrent {
                    first: first[..first.len() / 2].to_vec(),
                    second: second.clone(),
                });
            }
            if second.len() > 1 {
                reduced.push(Step::Concurrent {
                    first: first.clone(),
                    second: second[..second.len() / 2].to_vec(),
                });
            }
        }
        Step::Terminal {
            size,
            resize: Some(_),
        } => reduced.push(Step::Terminal {
            size: *size,
            resize: None,
        }),
        _ => {}
    }
    reduced
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    if observation.steps.len() != case.steps.len() {
        return Err(Failure::new(
            "switchboard.startup",
            "observation count does not match the program",
        ));
    }
    for (index, (step, observed)) in case.steps.iter().zip(&observation.steps).enumerate() {
        let fail = |invariant: &str, detail: String| {
            Failure::new(invariant, format!("step {index}: {detail}"))
        };
        match (step, observed) {
            (Step::Startup { parts }, StepObs::Startup { ok, pings, error }) => {
                let (frames, complete) = decode_sequence(&flatten(parts));
                let expected_ok =
                    complete && frames.len() == 1 && matches!(frames[0], Value::Ready);
                if *pings as usize != parts.len().saturating_sub(1) {
                    return Err(fail(
                        "switchboard.partial-read",
                        "watchdog tick count differs from fragmented boundaries".into(),
                    ));
                }
                if *ok != expected_ok || *error == expected_ok {
                    return Err(fail(
                        "switchboard.startup",
                        "startup outcome differs from the frame/admission model".into(),
                    ));
                }
            }
            (Step::OutputPump { parts }, StepObs::OutputPump { frames, pings, ok }) => {
                let (expected, complete) = decode_sequence(&flatten(parts));
                let allowed = expected.iter().all(|frame| {
                    matches!(
                        frame,
                        Value::Stdout(_)
                            | Value::Stderr(_)
                            | Value::Exit(_)
                            | Value::Error(_)
                            | Value::Ping
                    )
                });
                let terminal = matches!(expected.last(), Some(Value::Exit(_) | Value::Error(_)));
                let expected_ok = complete && allowed && terminal;
                if *pings as usize != parts.len().saturating_sub(1) {
                    return Err(fail(
                        "switchboard.partial-read",
                        "output watchdog tick count differs from fragmented boundaries".into(),
                    ));
                }
                if frames != &expected || *ok != expected_ok {
                    return Err(fail(
                        "switchboard.stream-separation",
                        "output frames/status differ from the independent stream model".into(),
                    ));
                }
            }
            (
                Step::DuplicateReady { parts },
                StepObs::DuplicateReady {
                    startup_ok,
                    duplicate_rejected,
                },
            ) => {
                let (frames, complete) = decode_sequence(&flatten(parts));
                let expected_startup = complete
                    && frames.len() == 2
                    && frames.iter().all(|frame| matches!(frame, Value::Ready));
                if *startup_ok != expected_startup || !*duplicate_rejected {
                    return Err(fail(
                        "switchboard.startup",
                        "a duplicate Ready was accepted as startup/output".into(),
                    ));
                }
            }
            (
                Step::ClientEof { script },
                StepObs::ClientEof {
                    stdin,
                    closed,
                    completed,
                },
            ) => {
                let mut expected = script.clone();
                if !expected.is_empty() && !expected.ends_with(b"\n") {
                    expected.push(b'\n');
                }
                if *completed || !*closed || stdin != &expected {
                    return Err(fail(
                        "switchboard.final-newline",
                        "client stdin EOF/newline behavior differs from the model".into(),
                    ));
                }
            }
            (
                Step::ClientOutput { frames, .. },
                StepObs::ClientOutput {
                    ready,
                    stdout,
                    stderr,
                    status,
                    error,
                },
            ) => {
                let mut expected_ready = false;
                let mut expected_stdout: Vec<u8> = Vec::new();
                let mut expected_stderr: Vec<u8> = Vec::new();
                let mut expected_status = None;
                let mut expected_error = false;
                let mut output_phase = false;
                for frame in frames {
                    if !output_phase {
                        match frame {
                            Value::Ping => {}
                            Value::Ready => {
                                expected_ready = true;
                                output_phase = true;
                            }
                            Value::Error(_) => {
                                expected_error = true;
                                break;
                            }
                            _ => {
                                expected_error = true;
                                break;
                            }
                        }
                    } else {
                        match frame {
                            Value::Ping => {}
                            Value::Stdout(bytes) => expected_stdout.extend(bytes),
                            Value::Stderr(bytes) => expected_stderr.extend(bytes),
                            Value::Exit(code) => {
                                expected_status = Some(*code);
                                break;
                            }
                            Value::Error(_) => {
                                expected_error = true;
                                break;
                            }
                            _ => {
                                expected_error = true;
                                break;
                            }
                        }
                    }
                }
                if expected_status.is_none() && !expected_error {
                    expected_error = true; // EOF before Ready or Exit is not successful completion.
                }
                if ready != &expected_ready
                    || stdout != &expected_stdout
                    || stderr != &expected_stderr
                    || status != &expected_status
                    || error != &expected_error
                {
                    return Err(fail(
                        "switchboard.status",
                        "client output/status differs from the independent model".into(),
                    ));
                }
            }
            (
                Step::Exec {
                    args,
                    input,
                    status,
                },
                StepObs::Exec {
                    ready,
                    stdout,
                    stderr,
                    exit,
                    output_failed,
                    request_failed,
                },
            ) => {
                // Independently model argv boundaries as NUL-terminated byte
                // strings, followed by the exact binary stdin (without LF).
                let mut expected = b"EXEC_OUT\0".to_vec();
                for arg in args {
                    expected.extend_from_slice(arg.as_bytes());
                    expected.push(0);
                }
                expected.extend_from_slice(input);
                if !*ready
                    || *output_failed
                    || *request_failed
                    || *exit != Some(i32::from(*status))
                    || stdout != &expected
                    || stderr != b"EXEC_ERR\0"
                {
                    return Err(fail("switchboard.exec", "literal argv, binary EOF, separate streams, or exit differed from the model".into()));
                }
            }
            (
                Step::ExecMissing,
                StepObs::Exec {
                    ready,
                    stdout,
                    stderr,
                    exit,
                    output_failed,
                    request_failed,
                },
            ) => {
                if *ready
                    || !stdout.is_empty()
                    || !stderr.is_empty()
                    || exit.is_some()
                    || !*output_failed
                    || !*request_failed
                {
                    return Err(fail(
                        "switchboard.exec-startup",
                        "failed executable was admitted or reported successful completion".into(),
                    ));
                }
            }
            (
                Step::ExecCancel,
                StepObs::ExecCancel {
                    ready,
                    request_failed,
                    exited,
                    descendants,
                },
            ) => {
                if !*ready || !*request_failed || !*exited || *descendants != 1 {
                    return Err(fail(
                        "switchboard.exec-cancel",
                        "transport cancellation did not terminate the exec leader and descendant"
                            .into(),
                    ));
                }
            }
            (
                Step::PipeEcho { input },
                StepObs::Pipe {
                    stdout,
                    stderr,
                    exit,
                    started,
                },
            ) => {
                let expected = PipeObs {
                    stdout: [b"OUT_LIVE\n".as_slice(), input].concat(),
                    stderr: b"ERR_LIVE\n".to_vec(),
                    exit: Some(23),
                    started: true,
                };
                expect_pipe(&expected, stdout, stderr, exit, started, &fail)?;
            }
            (
                Step::PipeExit,
                StepObs::PipeExit {
                    exit,
                    broken_stdin,
                    started,
                },
            ) => {
                if !*started || *exit != Some(23) || !*broken_stdin {
                    return Err(fail(
                        "switchboard.status",
                        "broken stdin replaced or masked the real nonzero exit".into(),
                    ));
                }
            }
            (Step::PipeSignal, StepObs::Pipe { exit, started, .. }) => {
                if !*started || *exit != Some(143) {
                    return Err(fail(
                        "switchboard.status",
                        "real signal status was not mapped to 128+signal".into(),
                    ));
                }
            }
            (
                Step::PipeQuiet,
                StepObs::Pipe {
                    stdout,
                    stderr,
                    exit,
                    started,
                },
            ) => {
                if !*started || *exit != Some(0) || stdout != b"quiet" || !stderr.is_empty() {
                    return Err(fail(
                        "switchboard.quiet",
                        "lack of shell output was treated as a command failure".into(),
                    ));
                }
            }
            (
                Step::Concurrent { first, second },
                StepObs::Concurrent {
                    first: one,
                    second: two,
                },
            ) => {
                expect_echo(first, one, &fail)?;
                expect_echo(second, two, &fail)?;
            }
            (
                Step::Terminal { size, resize },
                StepObs::Terminal {
                    started,
                    merged,
                    stderr,
                    exit,
                    initial_size_seen,
                    resized_seen,
                },
            ) => {
                let initial = format!("{} {}", size.rows, size.cols);
                let resized = resize.map(|size| format!("{} {}", size.rows, size.cols));
                if !*started
                    || *exit != Some(23)
                    || !*initial_size_seen
                    || !contains(merged, initial.as_bytes())
                    || !contains(merged, b"42")
                {
                    return Err(fail(
                        "switchboard.startup",
                        "terminal session did not reach its real exit with initial size".into(),
                    ));
                }
                if let Some(marker) = resized
                    && (!*resized_seen
                        || !contains(merged, marker.as_bytes())
                        || !contains(merged, b"43"))
                {
                    return Err(fail(
                        "switchboard.status",
                        "terminal resize was not observed by the real shell".into(),
                    ));
                }
                if !stderr.is_empty() {
                    return Err(fail(
                        "switchboard.stream-separation",
                        "native terminal output was split into stderr".into(),
                    ));
                }
            }
            (
                Step::RealStartup,
                StepObs::RealStartup {
                    ready,
                    stdout,
                    exit,
                    error,
                },
            ) => {
                if !*ready || *exit != Some(23) || !contains(stdout, b"READY_OK") || error.is_some()
                {
                    return Err(fail(
                        "switchboard.startup",
                        "Ready did not follow actual child startup and exit".into(),
                    ));
                }
            }
            (
                Step::OpenOrder,
                StepObs::OpenOrder {
                    rejected,
                    ready_sent,
                },
            ) => {
                if !*rejected || *ready_sent {
                    return Err(fail(
                        "switchboard.open-order",
                        "an invalid opening frame started a shell or sent Ready".into(),
                    ));
                }
            }
            #[cfg(target_os = "linux")]
            (
                Step::TerminalEof,
                StepObs::TerminalEof {
                    closed_input,
                    exited,
                },
            ) => {
                if !*closed_input || !*exited {
                    return Err(fail(
                        "switchboard.terminal-eof",
                        "terminal EOF did not cancel and reap the owned child".into(),
                    ));
                }
            }
            _ => {
                return Err(fail(
                    "switchboard.startup",
                    "observation kind mismatch".into(),
                ));
            }
        }
    }
    Ok(())
}

fn expect_pipe(
    expected: &PipeObs,
    stdout: &[u8],
    stderr: &[u8],
    exit: &Option<i32>,
    started: &bool,
    fail: &impl Fn(&str, String) -> Failure,
) -> Result<(), Failure> {
    if started != &expected.started
        || exit != &expected.exit
        || stdout != expected.stdout.as_slice()
        || stderr != expected.stderr.as_slice()
    {
        return Err(fail(
            "switchboard.stream-separation",
            "pipe bytes/status differ from the independent model".into(),
        ));
    }
    Ok(())
}

fn expect_echo(
    input: &[u8],
    observed: &PipeObs,
    fail: &impl Fn(&str, String) -> Failure,
) -> Result<(), Failure> {
    let expected = PipeObs {
        stdout: [b"OUT_LIVE\n".as_slice(), input].concat(),
        stderr: b"ERR_LIVE\n".to_vec(),
        exit: Some(23),
        started: true,
    };
    expect_pipe(
        &expected,
        &observed.stdout,
        &observed.stderr,
        &observed.exit,
        &observed.started,
        fail,
    )
}

pub fn seeds() -> Vec<Case> {
    let ready = encode_model(&Value::Ready).unwrap();
    let error = encode_model(&Value::Error("denied".to_owned())).unwrap();
    let stdout = encode_model(&Value::Stdout(b"OUT\n".to_vec())).unwrap();
    let exit = encode_model(&Value::Exit(23)).unwrap();
    let mut two_ready = ready.clone();
    two_ready.extend_from_slice(&ready);
    let mut output = stdout;
    output.extend_from_slice(&exit);
    vec![
        Case {
            steps: vec![Step::Startup {
                parts: split(&ready, &[2, 4]),
            }],
        },
        Case {
            steps: vec![Step::Startup {
                parts: vec![ready.clone()],
            }],
        },
        Case {
            steps: vec![Step::Startup { parts: vec![error] }],
        },
        Case {
            steps: vec![Step::DuplicateReady {
                parts: vec![two_ready],
            }],
        },
        Case {
            steps: vec![Step::OutputPump {
                parts: split(&output, &[1, 6, 8]),
            }],
        },
        Case {
            steps: vec![Step::ClientEof {
                script: b"last".to_vec(),
            }],
        },
        Case {
            steps: vec![Step::ClientEof {
                script: b"last\n".to_vec(),
            }],
        },
        Case {
            steps: vec![Step::ClientOutput {
                frames: vec![
                    Value::Ping,
                    Value::Ready,
                    Value::Stdout(vec![0, 255]),
                    Value::Stderr(b"error".to_vec()),
                    Value::Ping,
                    Value::Exit(23),
                ],
                chunk: 1,
            }],
        },
        Case {
            steps: vec![Step::PipeEcho {
                input: b"after eof".to_vec(),
            }],
        },
        Case {
            steps: vec![Step::PipeExit],
        },
        Case {
            steps: vec![Step::PipeSignal],
        },
        Case {
            steps: vec![Step::PipeQuiet],
        },
        Case {
            steps: vec![Step::Terminal {
                size: Size { rows: 24, cols: 80 },
                resize: Some(Size {
                    rows: 50,
                    cols: 132,
                }),
            }],
        },
        Case {
            steps: vec![Step::TerminalEof],
        },
        Case {
            steps: vec![Step::RealStartup],
        },
        Case {
            steps: vec![Step::OpenOrder],
        },
        Case {
            steps: vec![Step::Concurrent {
                first: b"one".to_vec(),
                second: b"two".to_vec(),
            }],
        },
        Case {
            steps: vec![Step::Exec {
                args: vec![
                    "",
                    "two words",
                    "'single' \"double\"",
                    "; | & < > * ? $HOME $(printf injected) `printf injected`",
                    "雪λ字",
                    "line\nbreak",
                    "--flag",
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                input: vec![0, 255, 128, b'\r', b'\n', b'x'],
                status: 23,
            }],
        },
        Case {
            steps: vec![Step::Exec {
                args: Vec::new(),
                input: Vec::new(),
                status: 0,
            }],
        },
        Case {
            steps: vec![Step::Exec {
                args: vec!["".to_owned()],
                input: vec![0; MAX_INPUT_BYTES],
                status: 255,
            }],
        },
        Case {
            steps: vec![Step::ExecMissing],
        },
        Case {
            steps: vec![Step::ExecCancel],
        },
    ]
}

fn split(bytes: &[u8], boundaries: &[usize]) -> Vec<Vec<u8>> {
    let mut parts = Vec::new();
    let mut start = 0;
    for boundary in boundaries {
        if *boundary > start && *boundary < bytes.len() {
            parts.push(bytes[start..*boundary].to_vec());
            start = *boundary;
        }
    }
    parts.push(bytes[start..].to_vec());
    parts
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed | 1);
    (0..count)
        .map(|_| {
            let mut steps = Vec::new();
            for _ in 0..1 + random.below(3) {
                steps.push(match random.below(12) {
                    0 => {
                        let ready = encode_model(&Value::Ready).unwrap();
                        Step::Startup {
                            parts: split(&ready, &[1 + random.below(3), 3 + random.below(2)]),
                        }
                    }
                    1 => {
                        let mut bytes = encode_model(&Value::Stdout(
                            (0..1 + random.below(16))
                                .map(|_| random.below(256) as u8)
                                .collect(),
                        ))
                        .unwrap();
                        bytes.extend(encode_model(&Value::Exit(random.below(40) as i32)).unwrap());
                        let cut = 1 + random.below(4);
                        Step::OutputPump {
                            parts: split(&bytes, &[cut]),
                        }
                    }
                    2 => Step::ClientEof {
                        script: (0..random.below(32))
                            .map(|_| b'a' + random.below(26) as u8)
                            .collect(),
                    },
                    3 => Step::PipeEcho {
                        input: (0..random.below(24))
                            .map(|_| b'a' + random.below(26) as u8)
                            .collect(),
                    },
                    4 => Step::PipeQuiet,
                    5 => Step::PipeExit,
                    6 => Step::Terminal {
                        size: Size { rows: 24, cols: 80 },
                        resize: Some(Size {
                            rows: 40,
                            cols: 100,
                        }),
                    },
                    7 if random.below(2) == 0 => Step::RealStartup,
                    8 | 9 => {
                        let literals = [
                            "",
                            "a b",
                            "'\"",
                            ";|&<>",
                            "*?[x]",
                            "$HOME",
                            "$(printf injected)",
                            "`printf injected`",
                            "雪λ",
                            "a\nb",
                            "\\",
                            "--",
                        ];
                        Step::Exec {
                            args: (0..random.below(9))
                                .map(|_| literals[random.below(literals.len())].to_owned())
                                .collect(),
                            input: (0..random.below(513))
                                .map(|_| random.below(256) as u8)
                                .collect(),
                            status: random.below(256) as u8,
                        }
                    }
                    10 => Step::ExecMissing,
                    11 => Step::ExecCancel,
                    _ => Step::Concurrent {
                        first: b"first".to_vec(),
                        second: b"second".to_vec(),
                    },
                });
            }
            Case { steps }
        })
        .collect()
}

#[cfg(target_os = "linux")]
struct Identity(std::os::fd::OwnedFd);

#[cfg(target_os = "linux")]
impl Identity {
    fn open(pid: u32) -> Self {
        use std::os::fd::FromRawFd;
        // SAFETY: pidfd_open retains this exact live process identity.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as i32;
        assert!(fd >= 0, "pidfd_open: {}", std::io::Error::last_os_error());
        Self(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
    }

    fn exited(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd retained until poll completes.
        let result = unsafe { libc::poll(&mut fd, 1, 5_000) };
        result == 1 && fd.revents & libc::POLLIN != 0
    }

    fn wait(&self) {
        assert!(self.exited(), "terminal child survived session cleanup");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzz_ir_pipe_feeder_crosses_bounded_buffer_and_joins_children() {
        super::super::support::install_mint(|engine| engine.task_spawner());
        for len in [246, 247, 4096] {
            let input: Vec<u8> = (0..len).map(|index| (index % 256) as u8).collect();
            let second: Vec<u8> = input.iter().rev().copied().collect();
            let case = Case {
                steps: vec![
                    Step::PipeEcho {
                        input: input.clone(),
                    },
                    Step::Concurrent {
                        first: input,
                        second,
                    },
                ],
            };
            // Materialized replay, not regeneration; run checks exact stdout,
            // stderr, Exit(23), and returns only after all process owners join.
            let saved = serde_json::to_vec(&case).unwrap();
            let replay: Case = serde_json::from_slice(&saved).unwrap();
            replay.run().unwrap();
        }
    }

    #[test]
    fn fuzz_ir_client_eof_distinguishes_startup_output_and_remote_status() {
        super::super::support::install_mint(|engine| engine.task_spawner());
        for (frames, ready, status, error) in [
            (vec![Value::Ping], false, None, true),
            (vec![Value::Ping, Value::Ping], false, None, true),
            (vec![Value::Ready], true, None, true),
            (
                vec![Value::Ready, Value::Stdout(b"partial".to_vec())],
                true,
                None,
                true,
            ),
            (
                vec![
                    Value::Ping,
                    Value::Ready,
                    Value::Stdout(b"out".to_vec()),
                    Value::Stderr(b"err".to_vec()),
                    Value::Exit(23),
                ],
                true,
                Some(23),
                false,
            ),
        ] {
            let case = Case {
                steps: vec![Step::ClientOutput { frames, chunk: 1 }],
            };
            let observation = case.run().unwrap();
            let StepObs::ClientOutput {
                ready: actual_ready,
                status: actual_status,
                error: actual_error,
                ..
            } = &observation.steps[0]
            else {
                unreachable!()
            };
            assert_eq!(
                (*actual_ready, *actual_status, *actual_error),
                (ready, status, error)
            );
            let mut corrupted = observation.clone();
            let StepObs::ClientOutput { error, .. } = &mut corrupted.steps[0] else {
                unreachable!()
            };
            *error = !*error;
            assert_eq!(
                check(&case, &corrupted).unwrap_err().invariant,
                "switchboard.status"
            );
        }
    }

    #[test]
    fn fuzz_ir_exec_replay_checks_literal_arguments_binary_eof_and_oracle() {
        super::super::support::install_mint(|engine| engine.task_spawner());
        for (len, status) in [(0, 0), (1, 1), (246, 23), (247, 127), (4096, 255)] {
            let case = Case {
                steps: vec![Step::Exec {
                    args: vec![
                        "",
                        "two words",
                        "'single' \"double\"",
                        ";|&<>*?",
                        "$HOME",
                        "$(printf injected)",
                        "`printf injected`",
                        "雪λ",
                        "a\nb",
                    ]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                    input: (0..len).map(|index| (index % 256) as u8).collect(),
                    status,
                }],
            };
            let saved = serde_json::to_vec(&case).unwrap();
            let replay: Case = serde_json::from_slice(&saved).unwrap();
            let observation = replay.run().unwrap();
            for field in 0..6 {
                let mut corrupted = observation.clone();
                let StepObs::Exec {
                    ready,
                    stdout,
                    stderr,
                    exit,
                    output_failed,
                    request_failed,
                } = &mut corrupted.steps[0]
                else {
                    unreachable!()
                };
                match field {
                    0 => *ready = false,
                    1 => stdout.push(b'\n'),
                    2 => stderr.clear(),
                    3 => *exit = Some((i32::from(status) + 1) % 256),
                    4 => *output_failed = true,
                    _ => *request_failed = true,
                }
                assert_eq!(
                    check(&replay, &corrupted).unwrap_err().invariant,
                    "switchboard.exec"
                );
            }
            for reduction in replay.reductions() {
                reduction.validate().unwrap();
            }
        }
    }

    #[test]
    fn fuzz_ir_exec_failed_spawn_and_cancellation_have_independent_oracles() {
        super::super::support::install_mint(|engine| engine.task_spawner());
        let missing = Case {
            steps: vec![Step::ExecMissing],
        };
        let observation = missing.run().unwrap();
        for field in 0..6 {
            let mut corrupted = observation.clone();
            let StepObs::Exec {
                ready,
                stdout,
                stderr,
                exit,
                output_failed,
                request_failed,
            } = &mut corrupted.steps[0]
            else {
                unreachable!()
            };
            match field {
                0 => *ready = true,
                1 => stdout.push(0),
                2 => stderr.push(0),
                3 => *exit = Some(0),
                4 => *output_failed = false,
                _ => *request_failed = false,
            }
            assert_eq!(
                check(&missing, &corrupted).unwrap_err().invariant,
                "switchboard.exec-startup"
            );
        }
        #[cfg(target_os = "linux")]
        {
            let cancel = Case {
                steps: vec![Step::ExecCancel],
            };
            let observation = cancel.run().unwrap();
            for field in 0..4 {
                let mut corrupted = observation.clone();
                let StepObs::ExecCancel {
                    ready,
                    request_failed,
                    exited,
                    descendants,
                } = &mut corrupted.steps[0]
                else {
                    unreachable!()
                };
                match field {
                    0 => *ready = false,
                    1 => *request_failed = false,
                    2 => *exited = false,
                    _ => *descendants = 0,
                }
                assert_eq!(
                    check(&cancel, &corrupted).unwrap_err().invariant,
                    "switchboard.exec-cancel"
                );
            }
        }
    }

    #[test]
    fn fuzz_ir_exec_validation_bounds_generated_data() {
        for (args, input) in [
            (vec!["nul\0argument".to_owned()], Vec::new()),
            (vec!["x".repeat(257)], Vec::new()),
            (vec![String::new(); 17], Vec::new()),
            (Vec::new(), vec![0; MAX_INPUT_BYTES + 1]),
        ] {
            assert!(
                Case {
                    steps: vec![Step::Exec {
                        args,
                        input,
                        status: 0
                    }]
                }
                .validate()
                .is_err()
            );
        }
        Case {
            steps: vec![Step::Exec {
                args: vec!["雪".repeat(85); 16],
                input: vec![0; MAX_INPUT_BYTES],
                status: 255,
            }],
        }
        .validate()
        .unwrap();
    }
}
