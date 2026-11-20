//! `ipc`: real private Unix endpoints in an owned directory. Live, stale,
//! unsafe and drop cleanup are exercised through the production helpers.
//! Same-user peer authentication is not reachable from the unit target; that
//! obligation is reported as unsupported.

use std::fs;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener as StdListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use swactor_process::TerminalSize;
use tokio::net::UnixStream;

use crate::cli_terminal::{Event, EventSink, send_event, send_resize};
use crate::local_control::{Listener, bind_at, check_directory};

use super::Failure;
use super::support::{Directory, Random};

pub const MAX_OPS: usize = 24;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PathFault {
    File,
    Symlink,
    SocketMode0644,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Fill {
    Resize,
    Input,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum TerminalNext {
    Disconnect,
    Ordinary,
    CtrlC,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    CheckDirectory {
        private: bool,
        mode: u32,
    },
    Bind,
    Connect,
    Inspect,
    Drop,
    Stale,
    Prepare(PathFault),
    TerminalInput {
        fill: Option<Fill>,
        next: TerminalNext,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
    pub cleanup_removed_directory: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum StepObs {
    Directory {
        ok: bool,
    },
    Bind {
        ok: bool,
        inode: Option<u64>,
        mode: Option<u32>,
    },
    Connect {
        ok: bool,
    },
    Inspect {
        exists: bool,
        socket: bool,
        mode: Option<u32>,
        inode: Option<u64>,
    },
    Drop {
        exists: bool,
        lock_exists: bool,
        valuable_exists: bool,
    },
    Stale {
        created: bool,
    },
    Prepare {
        applied: bool,
        preserved: bool,
    },
    TerminalInput {
        error: Option<String>,
        completed: Option<String>,
        retained: Option<String>,
    },
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("ipc case needs 1..={MAX_OPS} operations"));
        }
        for op in &self.ops {
            if let Op::CheckDirectory { mode, .. } = op
                && !matches!(mode, 0o700 | 0o755 | 0o770 | 0o777 | 0o500)
            {
                return Err(format!("unsupported directory mode {mode:o}"));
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
        let (engine, tasks, _runtime) = super::support::test_engine(1)
            .map_err(|error| Failure::new("switchboard.ipc-ownership", error))?;
        let slot: Arc<Mutex<Option<Result<Observation, Failure>>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&slot);
        let owned = self.clone();
        crate::test_support::run(tasks, async move {
            *sink.lock().unwrap() = Some(observe_async(&owned).await);
        });
        let result = slot.lock().unwrap().take().expect("ipc observation slot");
        drop(engine);
        result
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.ops.len() > 1 {
            for index in 0..self.ops.len() {
                let mut ops = self.ops.clone();
                ops.remove(index);
                reduced.push(Self { ops });
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::CheckDirectory { private, mode } if *mode != 0o700 => {
                    let mut ops = self.ops.clone();
                    ops[index] = Op::CheckDirectory {
                        private: *private,
                        mode: 0o700,
                    };
                    reduced.push(Self { ops });
                }
                Op::Prepare(_) => {}
                _ => {}
            }
        }
        reduced
    }
}

struct Paths {
    root: PathBuf,
    socket: PathBuf,
    lock: PathBuf,
    valuable: PathBuf,
}

impl Paths {
    fn new(root: PathBuf) -> Self {
        Self {
            socket: root.join("terminal.sock"),
            lock: root.join("terminal.lock"),
            valuable: root.join("valuable"),
            root,
        }
    }
}

fn error_kind(error: &std::io::Error) -> String {
    match error.kind() {
        std::io::ErrorKind::BrokenPipe => "broken_pipe".to_owned(),
        std::io::ErrorKind::WouldBlock => "would_block".to_owned(),
        other => format!("{other:?}"),
    }
}

fn observe_terminal_input(fill: Option<Fill>, next: TerminalNext) -> StepObs {
    let (mut sink, mut events, mut completion) = EventSink::test_channel(1);
    let mut size = TerminalSize { rows: 24, cols: 80 };
    match fill {
        Some(Fill::Resize) => send_resize(
            &mut sink,
            &mut size,
            TerminalSize {
                rows: 30,
                cols: 100,
            },
        )
        .expect("fill resize event"),
        Some(Fill::Input) => {
            send_event(&mut sink, Event::Input(b"accepted".to_vec())).expect("fill input event")
        }
        None => {}
    }
    let result = match next {
        TerminalNext::Disconnect => send_event(&mut sink, Event::Input(b"prefix\x1d".to_vec())),
        TerminalNext::Ordinary => send_event(&mut sink, Event::Input(b"next".to_vec())),
        TerminalNext::CtrlC => send_event(&mut sink, Event::Input(b"\x03".to_vec())),
    };
    let error = result.as_ref().err().map(error_kind);
    if result.is_err() {
        sink.finish_for_test(result);
    }
    let completed = match completion.try_recv() {
        Ok(Ok(())) => Some("ok".to_owned()),
        Ok(Err(error)) => Some(error_kind(&error)),
        Err(_) => None,
    };
    let retained = match events.try_recv() {
        Ok(Event::Input(bytes)) if bytes == b"accepted" => Some("accepted".to_owned()),
        Ok(Event::Input(bytes)) if bytes == b"\x03" => Some("ctrl-c".to_owned()),
        Ok(Event::Input(bytes)) => Some(format!("input:{bytes:?}")),
        Ok(Event::Resize(_)) => Some("resize".to_owned()),
        Err(_) => None,
    };
    StepObs::TerminalInput {
        error,
        completed,
        retained,
    }
}

async fn observe_async(case: &Case) -> Result<Observation, Failure> {
    let directory = Directory::new("ipc");
    let paths = Paths::new(directory.path().to_owned());
    let mut listener: Option<Listener> = None;
    let mut steps = Vec::with_capacity(case.ops.len());
    for op in &case.ops {
        let step = match op {
            Op::CheckDirectory { private, mode } => {
                fs::set_permissions(&paths.root, fs::Permissions::from_mode(*mode)).map_err(
                    |error| Failure::new("switchboard.ipc-ownership", error.to_string()),
                )?;
                let ok = check_directory(&paths.root, *private).is_ok();
                // Restore the owned root for subsequent endpoint operations.
                fs::set_permissions(&paths.root, fs::Permissions::from_mode(0o700)).map_err(
                    |error| Failure::new("switchboard.ipc-ownership", error.to_string()),
                )?;
                StepObs::Directory { ok }
            }
            Op::Bind => match bind_at(paths.socket.clone()).await {
                Ok(bound) => {
                    let metadata = fs::symlink_metadata(&paths.socket).map_err(|error| {
                        Failure::new("switchboard.ipc-ownership", error.to_string())
                    })?;
                    listener = Some(bound);
                    StepObs::Bind {
                        ok: true,
                        inode: Some(metadata.ino()),
                        mode: Some(metadata.permissions().mode() & 0o777),
                    }
                }
                Err(_) => StepObs::Bind {
                    ok: false,
                    inode: None,
                    mode: None,
                },
            },
            Op::Connect => StepObs::Connect {
                ok: UnixStream::connect(&paths.socket).await.is_ok(),
            },
            Op::Inspect => {
                let metadata = fs::symlink_metadata(&paths.socket).ok();
                StepObs::Inspect {
                    exists: metadata.is_some(),
                    socket: metadata
                        .as_ref()
                        .is_some_and(|metadata| metadata.file_type().is_socket()),
                    mode: metadata
                        .as_ref()
                        .map(|metadata| metadata.permissions().mode() & 0o777),
                    inode: metadata.as_ref().map(MetadataExt::ino),
                }
            }
            Op::Drop => {
                drop(listener.take());
                StepObs::Drop {
                    exists: fs::symlink_metadata(&paths.socket).is_ok(),
                    lock_exists: paths.lock.exists(),
                    valuable_exists: paths.valuable.exists(),
                }
            }
            Op::Stale => {
                let created = if listener.is_none() && fs::symlink_metadata(&paths.socket).is_err()
                {
                    match StdListener::bind(&paths.socket) {
                        Ok(bound) => {
                            drop(bound);
                            fs::set_permissions(&paths.socket, fs::Permissions::from_mode(0o600))
                                .is_ok()
                        }
                        Err(_) => false,
                    }
                } else {
                    false
                };
                StepObs::Stale { created }
            }
            Op::Prepare(fault) => {
                let applied = if listener.is_none() {
                    let _ = fs::remove_file(&paths.socket);
                    let _ = fs::remove_file(&paths.valuable);
                    match fault {
                        PathFault::File => fs::write(&paths.socket, b"keep").is_ok(),
                        PathFault::Symlink => {
                            fs::write(&paths.valuable, b"valuable").is_ok()
                                && std::os::unix::fs::symlink(&paths.valuable, &paths.socket)
                                    .is_ok()
                        }
                        PathFault::SocketMode0644 => {
                            StdListener::bind(&paths.socket).is_ok() && {
                                fs::set_permissions(
                                    &paths.socket,
                                    fs::Permissions::from_mode(0o644),
                                )
                                .is_ok()
                            }
                        }
                    }
                } else {
                    false
                };
                let preserved = if applied {
                    match fault {
                        PathFault::File => {
                            fs::read(&paths.socket).is_ok_and(|bytes| bytes == b"keep")
                        }
                        PathFault::Symlink => {
                            fs::read(&paths.valuable).is_ok_and(|bytes| bytes == b"valuable")
                                && fs::symlink_metadata(&paths.socket)
                                    .is_ok_and(|metadata| metadata.file_type().is_symlink())
                        }
                        PathFault::SocketMode0644 => {
                            fs::symlink_metadata(&paths.socket).is_ok_and(|metadata| {
                                metadata.file_type().is_socket()
                                    && metadata.permissions().mode() & 0o777 == 0o644
                            })
                        }
                    }
                } else {
                    true
                };
                StepObs::Prepare { applied, preserved }
            }
            Op::TerminalInput { fill, next } => observe_terminal_input(*fill, *next),
        };
        steps.push(step);
    }
    drop(listener);
    let root = paths.root.clone();
    drop(directory);
    Ok(Observation {
        steps,
        cleanup_removed_directory: !root.exists(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PathState {
    Absent,
    Stale,
    Live,
    Fault,
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    if observation.steps.len() != case.ops.len() {
        return Err(Failure::new(
            "switchboard.ipc-ownership",
            "observation count does not match the program",
        ));
    }
    if !observation.cleanup_removed_directory {
        return Err(Failure::new(
            "switchboard.ipc-ownership",
            "owned endpoint directory was not removed",
        ));
    }
    let mut state = PathState::Absent;
    let mut fault_kind = None;
    let mut owned_inode = None;
    let mut lock_seen = false;
    for (index, (op, observed)) in case.ops.iter().zip(&observation.steps).enumerate() {
        let fail = |detail: &str| {
            Failure::new(
                "switchboard.ipc-ownership",
                format!("step {index}: {detail}"),
            )
        };
        match (op, observed) {
            (Op::CheckDirectory { private, mode }, StepObs::Directory { ok }) => {
                let expected = mode & 0o700 == 0o700
                    && if *private {
                        mode & 0o077 == 0
                    } else {
                        mode & 0o022 == 0
                    };
                if *ok != expected {
                    return Err(fail(
                        "directory ownership/permission decision differs from the model",
                    ));
                }
            }
            (Op::Bind, StepObs::Bind { ok, inode, mode }) => {
                lock_seen = true;
                let expected = matches!(state, PathState::Absent | PathState::Stale);
                if *ok != expected {
                    return Err(fail(
                        "bind decision differs from the verified endpoint model",
                    ));
                }
                if expected {
                    if mode != &Some(0o600) {
                        return Err(fail("owned socket is not private 0600"));
                    }
                    owned_inode = *inode;
                    state = PathState::Live;
                }
            }
            (Op::Connect, StepObs::Connect { ok }) => {
                if *ok != (state == PathState::Live) {
                    return Err(fail(
                        "connect decision differs from the verified endpoint model",
                    ));
                }
            }
            (
                Op::Inspect,
                StepObs::Inspect {
                    exists,
                    socket,
                    mode,
                    inode,
                },
            ) => {
                let expected_exists = state != PathState::Absent;
                let expected_socket = matches!(state, PathState::Stale | PathState::Live)
                    || matches!(fault_kind, Some(PathFault::SocketMode0644))
                        && state == PathState::Fault;
                if *exists != expected_exists || *socket != expected_socket {
                    return Err(fail(
                        "endpoint presence/type differs from the verified endpoint model",
                    ));
                }
                if state == PathState::Live && (mode != &Some(0o600) || inode != &owned_inode) {
                    return Err(fail("owned live endpoint inode/mode changed"));
                }
            }
            (
                Op::Drop,
                StepObs::Drop {
                    exists,
                    lock_exists,
                    valuable_exists,
                },
            ) => {
                let expected_exists = matches!(state, PathState::Stale | PathState::Fault);
                if *exists != expected_exists {
                    return Err(fail("listener drop changed an endpoint it did not own"));
                }
                if *lock_exists != lock_seen {
                    return Err(fail("lock file retention differs from the endpoint model"));
                }
                if matches!(state, PathState::Fault)
                    && !*valuable_exists
                    && case
                        .ops
                        .iter()
                        .any(|op| matches!(op, Op::Prepare(PathFault::Symlink)))
                {
                    return Err(fail("drop removed a foreign symlink target"));
                }
                if state == PathState::Live {
                    state = PathState::Absent;
                    owned_inode = None;
                }
            }
            (Op::Stale, StepObs::Stale { created }) => {
                let expected = state == PathState::Absent;
                if *created != expected {
                    return Err(fail("stale endpoint preparation differs from the model"));
                }
                if expected {
                    state = PathState::Stale;
                }
            }
            (
                Op::TerminalInput { fill, next },
                StepObs::TerminalInput {
                    error,
                    completed,
                    retained,
                },
            ) => {
                let expected_error = match (next, fill.is_some()) {
                    (TerminalNext::Disconnect, _) => Some("broken_pipe".to_owned()),
                    (_, true) => Some("would_block".to_owned()),
                    (TerminalNext::CtrlC | TerminalNext::Ordinary, false) => None,
                };
                let expected_completed = match (next, fill.is_some()) {
                    (TerminalNext::Disconnect, _) => Some("ok".to_owned()),
                    (_, true) => Some("would_block".to_owned()),
                    (_, false) => None,
                };
                let expected_retained = match (fill, next) {
                    (Some(Fill::Resize), _) => Some("resize".to_owned()),
                    (Some(Fill::Input), _) => Some("accepted".to_owned()),
                    (None, TerminalNext::CtrlC) => Some("ctrl-c".to_owned()),
                    (None, TerminalNext::Ordinary) => Some("input:[110, 101, 120, 116]".to_owned()),
                    (None, TerminalNext::Disconnect) => None,
                };
                if error != &expected_error
                    || completed != &expected_completed
                    || retained != &expected_retained
                {
                    return Err(Failure::new(
                        "switchboard.input-overflow",
                        format!(
                            "step {index}: bounded input admission/disconnect decision differs from the model"
                        ),
                    ));
                }
            }
            (Op::Prepare(_), StepObs::Prepare { applied, preserved }) => {
                let expected = state != PathState::Live;
                if *applied != expected || !*preserved {
                    return Err(fail("unsafe endpoint probe was not refused/preserved"));
                }
                if expected {
                    state = PathState::Fault;
                    fault_kind = Some(match op {
                        Op::Prepare(kind) => kind.clone(),
                        _ => unreachable!(),
                    });
                }
            }
            _ => return Err(fail("observation kind mismatch")),
        }
    }
    Ok(())
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![
                Op::Bind,
                Op::Inspect,
                Op::Connect,
                Op::Bind,
                Op::Drop,
                Op::Connect,
                Op::Inspect,
                Op::Bind,
                Op::Drop,
            ],
        },
        Case {
            ops: vec![Op::Stale, Op::Connect, Op::Bind, Op::Connect, Op::Drop],
        },
        Case {
            ops: vec![
                Op::Prepare(PathFault::File),
                Op::Bind,
                Op::Connect,
                Op::Inspect,
                Op::Drop,
            ],
        },
        Case {
            ops: vec![Op::Prepare(PathFault::Symlink), Op::Bind, Op::Inspect],
        },
        Case {
            ops: vec![
                Op::Prepare(PathFault::SocketMode0644),
                Op::Bind,
                Op::Inspect,
            ],
        },
        Case {
            ops: vec![
                Op::CheckDirectory {
                    private: true,
                    mode: 0o700,
                },
                Op::CheckDirectory {
                    private: false,
                    mode: 0o755,
                },
                Op::CheckDirectory {
                    private: true,
                    mode: 0o770,
                },
                Op::CheckDirectory {
                    private: true,
                    mode: 0o777,
                },
                Op::CheckDirectory {
                    private: true,
                    mode: 0o500,
                },
            ],
        },
        Case {
            ops: vec![Op::TerminalInput {
                fill: Some(Fill::Resize),
                next: TerminalNext::Disconnect,
            }],
        },
        Case {
            ops: vec![Op::TerminalInput {
                fill: None,
                next: TerminalNext::Disconnect,
            }],
        },
        Case {
            ops: vec![Op::TerminalInput {
                fill: Some(Fill::Input),
                next: TerminalNext::Ordinary,
            }],
        },
        Case {
            ops: vec![Op::TerminalInput {
                fill: None,
                next: TerminalNext::CtrlC,
            }],
        },
        Case {
            ops: vec![Op::TerminalInput {
                fill: Some(Fill::Input),
                next: TerminalNext::CtrlC,
            }],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed | 1);
    (0..count)
        .map(|_| {
            let mut ops = Vec::new();
            for _ in 0..1 + random.below(8) {
                ops.push(match random.below(7) {
                    0 => Op::Bind,
                    1 => Op::Connect,
                    2 => Op::Inspect,
                    3 => Op::Drop,
                    4 => Op::Stale,
                    5 => Op::Prepare(match random.below(3) {
                        0 => PathFault::File,
                        1 => PathFault::Symlink,
                        _ => PathFault::SocketMode0644,
                    }),
                    _ => Op::TerminalInput {
                        fill: if random.below(3) == 0 {
                            None
                        } else {
                            Some(if random.below(2) == 0 {
                                Fill::Resize
                            } else {
                                Fill::Input
                            })
                        },
                        next: match random.below(3) {
                            0 => TerminalNext::Disconnect,
                            1 => TerminalNext::Ordinary,
                            _ => TerminalNext::CtrlC,
                        },
                    },
                });
            }
            Case { ops }
        })
        .collect()
}
