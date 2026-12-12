//! `frames`: exact tag/length/field interpretation, independent of
//! `protocol.rs`. The model computes expected bytes and outcomes; the SUT is
//! the real `write_frame`/`read_frame` implementation.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, ReadBuf};

use crate::protocol::{self, Family as WireFamily, Frame, MAX_DATA};

use super::Failure;
use super::support::Random;

pub const MAX_OPS: usize = 64;
const MODEL_MAX_DATA: usize = 16 * 1024;
const MAX_WIRE_BYTES: usize = 64 * 1024;
const MAX_AGGREGATE_BYTES: usize = 256 * 1024;
const MAX_ROUND_TRIP: usize = 16;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "frame", content = "value", rename_all = "snake_case")]
pub enum Value {
    Open {
        target: String,
    },
    OpenTerminal {
        target: String,
        rows: u16,
        cols: u16,
    },
    Exec {
        target: String,
        program: String,
        args: Vec<String>,
    },
    ShellOpen {
        target: String,
        command: Option<Vec<String>>,
        pty: bool,
        rows: u16,
        cols: u16,
        env: Vec<(String, String)>,
        cwd: Option<String>,
    },
    Features,
    FeaturesReply {
        protocol: u16,
        features: u64,
    },
    ShellOpenV2 {
        target: String,
        command: Option<String>,
        terminal: bool,
        rows: u16,
        cols: u16,
        env: Vec<(String, String)>,
        cwd: Option<String>,
        connect_timeout_ms: u32,
        connection_attempts: u16,
        family: ModelFamily,
    },
    Keepalive,
    KeepaliveAck,
    Resize {
        rows: u16,
        cols: u16,
    },
    Describe,
    Name(String),
    Ready,
    Stdin(Vec<u8>),
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Exit(i32),
    Error(String),
    StdinClosed,
    Ping,
    ForgetName {
        name: String,
    },
    Echo(u64),
    EchoReply(u64),
    Sample {
        kind: u8,
        bytes: u32,
        duration_ms: u32,
    },
    SampleDone(u32),
    SessionId(u64),
    Version(String),
    MeasureBegin {
        run_id: [u8; 16],
        level: u8,
    },
    MeasureSnapshotChunk {
        phase: u8,
        index: u32,
        final_chunk: bool,
        bytes: Vec<u8>,
    },
    MeasureEnd {
        run_id: [u8; 16],
    },
    MeasureReleased {
        run_id: [u8; 16],
    },
    CopyPut {
        target: String,
        path: String,
        name: String,
        bytes: u64,
    },
    CopyGet {
        target: String,
        path: String,
    },
    CopyData {
        name: String,
        bytes: u64,
    },
    CopyDone,
}

/// The model keeps its own family enum so an unknown wire byte is a decode
/// error rather than an unrepresentable `Frame` value.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelFamily {
    Any,
    Inet,
    Inet6,
}

impl ModelFamily {
    fn wire(self) -> u8 {
        match self {
            Self::Any => 0,
            Self::Inet => 1,
            Self::Inet6 => 2,
        }
    }

    fn from_wire(byte: u8) -> Result<Self, ()> {
        match byte {
            0 => Ok(Self::Any),
            1 => Ok(Self::Inet),
            2 => Ok(Self::Inet6),
            _ => Err(()),
        }
    }
}

impl From<WireFamily> for ModelFamily {
    fn from(family: WireFamily) -> Self {
        match family {
            WireFamily::Any => Self::Any,
            WireFamily::Inet => Self::Inet,
            WireFamily::Inet6 => Self::Inet6,
        }
    }
}

impl From<ModelFamily> for WireFamily {
    fn from(family: ModelFamily) -> Self {
        match family {
            ModelFamily::Any => Self::Any,
            ModelFamily::Inet => Self::Inet,
            ModelFamily::Inet6 => Self::Inet6,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Encode(Value),
    Decode { bytes: Vec<u8>, chunk: usize },
    DecodeAll { bytes: Vec<u8>, chunk: usize },
    RoundTrip { frames: Vec<Value>, chunk: usize },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum StepObs {
    Encode {
        bytes: Vec<u8>,
        error: bool,
    },
    Decode {
        frames: Vec<Value>,
        eof: bool,
        error: bool,
    },
    DecodeAll {
        frames: Vec<Value>,
        eof: bool,
        error: bool,
    },
    RoundTrip {
        frames: Vec<Value>,
        eof: bool,
        error: bool,
    },
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("frame case needs 1..={MAX_OPS} operations"));
        }
        let mut aggregate = 0usize;
        for op in &self.ops {
            match op {
                Op::Encode(value) => validate_value(value, true)?,
                Op::Decode { bytes, chunk } | Op::DecodeAll { bytes, chunk } => {
                    if bytes.len() > MAX_WIRE_BYTES {
                        return Err("wire probe exceeds 64 KiB".into());
                    }
                    if *chunk == 0 {
                        return Err("decode chunk must be positive".into());
                    }
                    aggregate = aggregate.saturating_add(bytes.len());
                }
                Op::RoundTrip { frames, chunk } => {
                    if frames.is_empty() || frames.len() > MAX_ROUND_TRIP {
                        return Err(format!("round trip needs 1..={MAX_ROUND_TRIP} frames"));
                    }
                    if *chunk == 0 {
                        return Err("round trip chunk must be positive".into());
                    }
                    let bytes = model_encode_all(frames)?;
                    aggregate = aggregate.saturating_add(bytes.len());
                }
            }
        }
        if aggregate > MAX_AGGREGATE_BYTES {
            return Err("aggregate frame program exceeds 256 KiB".into());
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
        let mut steps = Vec::with_capacity(self.ops.len());
        for op in &self.ops {
            steps.push(observe_op(op));
        }
        Ok(Observation { steps })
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
            for replacement in reduce_op(op) {
                let mut ops = self.ops.clone();
                ops[index] = replacement;
                reduced.push(Self { ops });
            }
        }
        // A malformed-tail failure depends on successfully decoded prefix
        // frames. Do not reduce it into an unrelated first-frame error or EOF.
        if self.ops.iter().any(has_damaged_tail) {
            reduced.retain(|case| case.ops.iter().any(has_damaged_tail));
        }
        reduced
    }
}

fn validate_value(value: &Value, allow_invalid: bool) -> Result<(), String> {
    let check_text = |text: &str, max: usize, path: &str| {
        if text.len() > max {
            Err(format!("{path} exceeds {max} bytes"))
        } else {
            Ok(())
        }
    };
    match value {
        Value::Exec {
            target,
            program,
            args,
        } => {
            let size = args
                .iter()
                .try_fold(6 + target.len() + program.len(), |size, arg| {
                    size.checked_add(2)?.checked_add(arg.len())
                })
                .ok_or("exec size overflow")?;
            if size > MODEL_MAX_DATA + 1 {
                return Err("exec payload exceeds modelled boundary".into());
            }
            if !allow_invalid && encode_model(value).is_err() {
                return Err("invalid exec".into());
            }
            Ok(())
        }
        Value::ShellOpen { .. } => {
            if !allow_invalid && encode_model(value).is_err() {
                return Err("invalid shell open".into());
            }
            Ok(())
        }
        Value::ShellOpenV2 { .. } => {
            if !allow_invalid && encode_model(value).is_err() {
                return Err("invalid shell open v2".into());
            }
            Ok(())
        }
        Value::Features | Value::Keepalive | Value::KeepaliveAck => Ok(()),
        Value::FeaturesReply { .. } => Ok(()),
        Value::Open { target }
        | Value::OpenTerminal { target, .. }
        | Value::ForgetName { name: target } => {
            if !allow_invalid && (target.is_empty() || target.len() > 256) {
                return Err("invalid node selector".into());
            }
            check_text(target, 257, "selector")
        }
        Value::Name(name) => check_text(name, 257, "name"),
        Value::Error(text) => check_text(text, 4097, "error"),
        Value::Version(text) => {
            if !allow_invalid && (text.is_empty() || text.len() > 256) {
                return Err("invalid daemon version".into());
            }
            check_text(text, 256, "version")
        }
        Value::Sample { .. } => {
            if !allow_invalid && encode_model(value).is_err() {
                return Err("invalid sample".into());
            }
            Ok(())
        }
        Value::Echo(_) | Value::EchoReply(_) | Value::SampleDone(_) | Value::SessionId(_) => Ok(()),
        Value::Stdin(bytes) | Value::Stdout(bytes) | Value::Stderr(bytes) => {
            if bytes.len() > MODEL_MAX_DATA + 1 {
                Err("data payload exceeds modelled boundary".into())
            } else {
                Ok(())
            }
        }
        Value::MeasureBegin { .. }
        | Value::MeasureSnapshotChunk { .. }
        | Value::MeasureEnd { .. }
        | Value::MeasureReleased { .. } => {
            if let Value::MeasureSnapshotChunk { bytes, .. } = value
                && bytes.len() > MODEL_MAX_DATA + 1
            {
                return Err("measurement exceeds modelled boundary".into());
            }
            if !allow_invalid && encode_model(value).is_err() {
                return Err("invalid measurement frame".into());
            }
            Ok(())
        }
        Value::CopyPut {
            target, path, name, ..
        } => {
            check_text(target, 257, "selector")?;
            check_text(path, 4097, "path")?;
            check_text(name, 4097, "name")
        }
        Value::CopyGet { target, path } => {
            check_text(target, 257, "selector")?;
            check_text(path, 4097, "path")
        }
        Value::CopyData { name, .. } => check_text(name, 4097, "name"),
        Value::CopyDone => Ok(()),
        Value::Resize { .. } => Ok(()),
        Value::Describe | Value::Ready | Value::Exit(_) | Value::StdinClosed | Value::Ping => {
            Ok(())
        }
    }
}

fn model_encode_all(frames: &[Value]) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    for frame in frames {
        bytes.extend(
            encode_model(frame).map_err(|()| "round trip frame is not encodable".to_owned())?,
        );
    }
    Ok(bytes)
}

/// Independent encoder. It duplicates only the wire contract, never
/// `protocol.rs` decisions.
pub fn encode_model(value: &Value) -> Result<Vec<u8>, ()> {
    let (tag, len) = match value {
        Value::Exec {
            target,
            program,
            args,
        } => {
            if target.is_empty()
                || target.len() > 256
                || program.is_empty()
                || program.contains('\0')
                || args.len() > u16::MAX as usize
                || args.iter().any(|arg| arg.contains('\0'))
            {
                return Err(());
            }
            let len = args
                .iter()
                .try_fold(6 + target.len() + program.len(), |len, arg| {
                    len.checked_add(2)?.checked_add(arg.len())
                })
                .ok_or(())?;
            (14u8, len)
        }
        Value::ShellOpen {
            target,
            command,
            pty,
            rows,
            cols,
            env,
            cwd,
        } => {
            if target.is_empty()
                || target.len() > 256
                || (*pty && (*rows == 0 || *cols == 0))
                || (!*pty && (*rows != 0 || *cols != 0))
            {
                return Err(());
            }
            let joined = command.as_ref().map(|command| command.join(" "));
            if joined
                .as_ref()
                .is_some_and(|command| command.len() > u16::MAX as usize || command.contains('\0'))
                || env.len() > u16::MAX as usize
            {
                return Err(());
            }
            let mut len = 2 + target.len() + 1;
            if *pty {
                len += 4;
            }
            if let Some(command) = &joined {
                len += 2 + command.len();
            }
            len += 2;
            for (name, value) in env {
                if name.is_empty()
                    || name.contains(['=', '\0'])
                    || value.contains('\0')
                    || name.len() > u16::MAX as usize
                    || value.len() > u16::MAX as usize
                {
                    return Err(());
                }
                len += 4 + name.len() + value.len();
            }
            if let Some(cwd) = cwd {
                if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                    return Err(());
                }
                len += 2 + cwd.len();
            }
            if len > MODEL_MAX_DATA {
                return Err(());
            }
            (33u8, len)
        }
        Value::Features => (34u8, 0),
        Value::FeaturesReply { .. } => (35u8, 10),
        Value::ShellOpenV2 {
            target,
            command,
            terminal,
            rows,
            cols,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => {
            if target.is_empty() || target.len() > 256 {
                return Err(());
            }
            if *terminal {
                if *rows == 0 || *cols == 0 {
                    return Err(());
                }
            } else if *rows != 0 || *cols != 0 {
                return Err(());
            }
            let mut len = 2 + target.len() + 1;
            if *terminal {
                len += 4;
            }
            if let Some(command) = command {
                if command.len() > u16::MAX as usize || command.contains('\0') {
                    return Err(());
                }
                len += 2 + command.len();
            }
            if env.len() > u16::MAX as usize {
                return Err(());
            }
            len += 2;
            for (name, value) in env {
                if name.is_empty()
                    || name.contains(['=', '\0'])
                    || value.contains('\0')
                    || name.len() > u16::MAX as usize
                    || value.len() > u16::MAX as usize
                {
                    return Err(());
                }
                len += 4 + name.len() + value.len();
            }
            if let Some(cwd) = cwd {
                if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                    return Err(());
                }
                len += 2 + cwd.len();
            }
            let _ = (connect_timeout_ms, connection_attempts, family);
            len += 4 + 2 + 1;
            if len > MODEL_MAX_DATA {
                return Err(());
            }
            (36u8, len)
        }
        Value::Keepalive => (37u8, 0),
        Value::KeepaliveAck => (38u8, 0),
        Value::Open { target } => {
            if target.is_empty() || target.len() > 256 {
                return Err(());
            }
            (0u8, target.len())
        }
        Value::OpenTerminal { target, rows, cols } => {
            if target.is_empty() || target.len() > 256 || *rows == 0 || *cols == 0 {
                return Err(());
            }
            (11u8, target.len() + 4)
        }
        Value::Resize { rows, cols } => {
            if *rows == 0 || *cols == 0 {
                return Err(());
            }
            (12u8, 4)
        }
        Value::Describe => (1u8, 0),
        Value::Name(name) => {
            if name.len() > 256 {
                return Err(());
            }
            (2u8, name.len())
        }
        Value::Ready => (3u8, 0),
        Value::Stdin(bytes) => (4u8, bytes.len()),
        Value::Stdout(bytes) => (5u8, bytes.len()),
        Value::Stderr(bytes) => (6u8, bytes.len()),
        Value::Exit(_) => (7u8, 4),
        Value::Error(text) => {
            if text.len() > 4096 {
                return Err(());
            }
            (8u8, text.len())
        }
        Value::StdinClosed => (9u8, 0),
        Value::Ping => (10u8, 0),
        Value::ForgetName { name } => {
            if name.is_empty() || name.len() > 256 {
                return Err(());
            }
            (13u8, name.len())
        }
        Value::Echo(_) => (16, 8),
        Value::EchoReply(_) => (17, 8),
        Value::Sample {
            kind,
            bytes,
            duration_ms,
        } => {
            if *kind > 2 || *bytes > 1024 * 1024 || !(1..=5000).contains(duration_ms) {
                return Err(());
            }
            (18, 9)
        }
        Value::SampleDone(_) => (19, 4),
        Value::SessionId(_) => (22, 8),
        Value::Version(text) => {
            if text.is_empty() || text.len() > 256 {
                return Err(());
            }
            (15u8, text.len())
        }
        Value::MeasureBegin { level, .. } => {
            if *level > 2 {
                return Err(());
            }
            (23, 17)
        }
        Value::MeasureSnapshotChunk { phase, bytes, .. } => {
            if *phase > 1 || bytes.is_empty() || bytes.len() > 8192 {
                return Err(());
            }
            (24, bytes.len() + 6)
        }
        Value::MeasureEnd { .. } => (25, 16),
        Value::MeasureReleased { .. } => (26, 16),
        Value::CopyPut {
            target, path, name, ..
        } => (
            27,
            model_copy_size(&[(target, 256), (path, 4096), (name, 4096)])? + 8,
        ),
        Value::CopyGet { target, path } => (28, model_copy_size(&[(target, 256), (path, 4096)])?),
        Value::CopyData { name, .. } => (29, model_copy_size(&[(name, 4096)])? + 8),
        Value::CopyDone => (30, 0),
    };
    if len > MODEL_MAX_DATA {
        return Err(());
    }
    let mut bytes = Vec::with_capacity(5 + len);
    bytes.push(tag);
    bytes.extend_from_slice(&(len as u32).to_be_bytes());
    match value {
        Value::Exec {
            target,
            program,
            args,
        } => {
            for text in [target, program] {
                bytes.extend_from_slice(&(text.len() as u16).to_be_bytes());
                bytes.extend_from_slice(text.as_bytes());
            }
            bytes.extend_from_slice(&(args.len() as u16).to_be_bytes());
            for arg in args {
                bytes.extend_from_slice(&(arg.len() as u16).to_be_bytes());
                bytes.extend_from_slice(arg.as_bytes());
            }
        }
        Value::ShellOpen {
            target,
            command,
            pty,
            rows,
            cols,
            env,
            cwd,
        } => {
            bytes.extend_from_slice(&(target.len() as u16).to_be_bytes());
            bytes.extend_from_slice(target.as_bytes());
            let mut flags = 0u8;
            if command.is_some() {
                flags |= 1;
            }
            if *pty {
                flags |= 2;
            }
            if cwd.is_some() {
                flags |= 4;
            }
            bytes.push(flags);
            if *pty {
                bytes.extend_from_slice(&rows.to_be_bytes());
                bytes.extend_from_slice(&cols.to_be_bytes());
            }
            if let Some(command) = command {
                let command = command.join(" ");
                bytes.extend_from_slice(&(command.len() as u16).to_be_bytes());
                bytes.extend_from_slice(command.as_bytes());
            }
            bytes.extend_from_slice(&(env.len() as u16).to_be_bytes());
            for (name, value) in env {
                bytes.extend_from_slice(&(name.len() as u16).to_be_bytes());
                bytes.extend_from_slice(name.as_bytes());
                bytes.extend_from_slice(&(value.len() as u16).to_be_bytes());
                bytes.extend_from_slice(value.as_bytes());
            }
            if let Some(cwd) = cwd {
                bytes.extend_from_slice(&(cwd.len() as u16).to_be_bytes());
                bytes.extend_from_slice(cwd.as_bytes());
            }
        }
        Value::Features | Value::Keepalive | Value::KeepaliveAck => {}
        Value::FeaturesReply { protocol, features } => {
            bytes.extend_from_slice(&protocol.to_be_bytes());
            bytes.extend_from_slice(&features.to_be_bytes());
        }
        Value::ShellOpenV2 {
            target,
            command,
            terminal,
            rows,
            cols,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => {
            bytes.extend_from_slice(&(target.len() as u16).to_be_bytes());
            bytes.extend_from_slice(target.as_bytes());
            let mut flags = 0u8;
            if command.is_some() {
                flags |= 1;
            }
            if *terminal {
                flags |= 2;
            }
            if cwd.is_some() {
                flags |= 4;
            }
            bytes.push(flags);
            if *terminal {
                bytes.extend_from_slice(&rows.to_be_bytes());
                bytes.extend_from_slice(&cols.to_be_bytes());
            }
            if let Some(command) = command {
                bytes.extend_from_slice(&(command.len() as u16).to_be_bytes());
                bytes.extend_from_slice(command.as_bytes());
            }
            bytes.extend_from_slice(&(env.len() as u16).to_be_bytes());
            for (name, value) in env {
                bytes.extend_from_slice(&(name.len() as u16).to_be_bytes());
                bytes.extend_from_slice(name.as_bytes());
                bytes.extend_from_slice(&(value.len() as u16).to_be_bytes());
                bytes.extend_from_slice(value.as_bytes());
            }
            if let Some(cwd) = cwd {
                bytes.extend_from_slice(&(cwd.len() as u16).to_be_bytes());
                bytes.extend_from_slice(cwd.as_bytes());
            }
            bytes.extend_from_slice(&connect_timeout_ms.to_be_bytes());
            bytes.extend_from_slice(&connection_attempts.to_be_bytes());
            bytes.push(family.wire());
        }
        Value::Open { target } | Value::ForgetName { name: target } => {
            bytes.extend_from_slice(target.as_bytes())
        }
        Value::OpenTerminal { target, rows, cols } => {
            bytes.extend_from_slice(&rows.to_be_bytes());
            bytes.extend_from_slice(&cols.to_be_bytes());
            bytes.extend_from_slice(target.as_bytes());
        }
        Value::Resize { rows, cols } => {
            bytes.extend_from_slice(&rows.to_be_bytes());
            bytes.extend_from_slice(&cols.to_be_bytes());
        }
        Value::Echo(token) | Value::EchoReply(token) | Value::SessionId(token) => {
            bytes.extend_from_slice(&token.to_be_bytes())
        }
        Value::Sample {
            kind,
            bytes: size,
            duration_ms,
        } => {
            bytes.push(*kind);
            bytes.extend_from_slice(&size.to_be_bytes());
            bytes.extend_from_slice(&duration_ms.to_be_bytes());
        }
        Value::SampleDone(size) => bytes.extend_from_slice(&size.to_be_bytes()),
        Value::Name(text) | Value::Error(text) | Value::Version(text) => {
            bytes.extend_from_slice(text.as_bytes())
        }
        Value::Stdin(data) | Value::Stdout(data) | Value::Stderr(data) => {
            bytes.extend_from_slice(data)
        }
        Value::Exit(code) => bytes.extend_from_slice(&code.to_be_bytes()),
        Value::MeasureBegin { run_id, level } => {
            bytes.extend_from_slice(run_id);
            bytes.push(*level);
        }
        Value::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes: data,
        } => {
            bytes.push(*phase);
            bytes.extend_from_slice(&index.to_be_bytes());
            bytes.push(u8::from(*final_chunk));
            bytes.extend_from_slice(data);
        }
        Value::MeasureEnd { run_id } | Value::MeasureReleased { run_id } => {
            bytes.extend_from_slice(run_id)
        }
        Value::CopyPut {
            target,
            path,
            name,
            bytes: size,
        } => {
            append_copy_fields(&mut bytes, &[target, path, name]);
            bytes.extend_from_slice(&size.to_be_bytes());
        }
        Value::CopyGet { target, path } => append_copy_fields(&mut bytes, &[target, path]),
        Value::CopyData { name, bytes: size } => {
            append_copy_fields(&mut bytes, &[name]);
            bytes.extend_from_slice(&size.to_be_bytes());
        }
        Value::Describe | Value::Ready | Value::StdinClosed | Value::Ping | Value::CopyDone => {}
    }
    Ok(bytes)
}

fn model_copy_size(fields: &[(&str, usize)]) -> Result<usize, ()> {
    if fields
        .iter()
        .any(|(text, limit)| text.is_empty() || text.len() > *limit || text.contains('\0'))
    {
        return Err(());
    }
    Ok(fields.iter().map(|(text, _)| 2 + text.len()).sum())
}

fn append_copy_fields(out: &mut Vec<u8>, fields: &[&str]) {
    for text in fields {
        out.extend_from_slice(&(text.len() as u16).to_be_bytes());
        out.extend_from_slice(text.as_bytes());
    }
}

/// Independent single-frame decoder over an already materialized buffer.
pub fn decode_model(bytes: &[u8]) -> Result<(Option<Value>, usize), ()> {
    if bytes.is_empty() {
        return Ok((None, 0));
    }
    if bytes.len() < 5 {
        return Err(());
    }
    let tag = bytes[0];
    let declared = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
    if declared > MODEL_MAX_DATA {
        return Err(());
    }
    let payload = &bytes[5..];
    let take = |count: usize| payload.get(..count).ok_or(());
    let text = |count: usize| -> Result<String, ()> {
        let data = take(count)?;
        String::from_utf8(data.to_vec()).map_err(|_| ())
    };
    let frame = match tag {
        0 => {
            if !(1..=256).contains(&declared) {
                return Err(());
            }
            Value::Open {
                target: text(declared)?,
            }
        }
        1 => {
            if declared != 0 {
                return Err(());
            }
            Value::Describe
        }
        2 => {
            if declared > 256 {
                return Err(());
            }
            Value::Name(text(declared)?)
        }
        3 => {
            if declared != 0 {
                return Err(());
            }
            Value::Ready
        }
        4..=6 => {
            let data = take(declared)?.to_vec();
            match tag {
                4 => Value::Stdin(data),
                5 => Value::Stdout(data),
                _ => Value::Stderr(data),
            }
        }
        7 => {
            if declared != 4 {
                return Err(());
            }
            let data = take(4)?;
            Value::Exit(i32::from_be_bytes([data[0], data[1], data[2], data[3]]))
        }
        8 => {
            if declared > 4096 {
                return Err(());
            }
            Value::Error(text(declared)?)
        }
        9 => {
            if declared != 0 {
                return Err(());
            }
            Value::StdinClosed
        }
        10 => {
            if declared != 0 {
                return Err(());
            }
            Value::Ping
        }
        11 => {
            if !(5..=260).contains(&declared) {
                return Err(());
            }
            let size = take(4)?;
            let rows = u16::from_be_bytes([size[0], size[1]]);
            let cols = u16::from_be_bytes([size[2], size[3]]);
            if rows == 0 || cols == 0 {
                return Err(());
            }
            let target = payload.get(4..declared).ok_or(())?;
            let target = String::from_utf8(target.to_vec()).map_err(|_| ())?;
            Value::OpenTerminal { target, rows, cols }
        }
        12 => {
            if declared != 4 {
                return Err(());
            }
            let size = take(4)?;
            let rows = u16::from_be_bytes([size[0], size[1]]);
            let cols = u16::from_be_bytes([size[2], size[3]]);
            if rows == 0 || cols == 0 {
                return Err(());
            }
            Value::Resize { rows, cols }
        }
        13 => {
            if !(1..=256).contains(&declared) {
                return Err(());
            }
            Value::ForgetName {
                name: text(declared)?,
            }
        }
        14 => {
            let mut fields = take(declared)?;
            let target = exec_text(&mut fields)?;
            let program = exec_text(&mut fields)?;
            if target.is_empty()
                || target.len() > 256
                || program.is_empty()
                || program.contains('\0')
            {
                return Err(());
            }
            let argc = exec_u16(&mut fields)?;
            // Each argument requires at least its length word.
            if argc > fields.len() / 2 {
                return Err(());
            }
            let mut args = Vec::with_capacity(argc);
            for _ in 0..argc {
                let arg = exec_text(&mut fields)?;
                if arg.contains('\0') {
                    return Err(());
                }
                args.push(arg);
            }
            if !fields.is_empty() {
                return Err(());
            }
            Value::Exec {
                target,
                program,
                args,
            }
        }
        33 => {
            let mut fields = take(declared)?;
            let target = exec_text(&mut fields)?;
            if target.is_empty() || target.len() > 256 {
                return Err(());
            }
            let flags = *fields.first().ok_or(())?;
            fields = &fields[1..];
            if flags & !7 != 0 {
                return Err(());
            }
            let pty = flags & 2 != 0;
            let (rows, cols) = if pty {
                let rows = exec_u16(&mut fields)? as u16;
                let cols = exec_u16(&mut fields)? as u16;
                if rows == 0 || cols == 0 {
                    return Err(());
                }
                (rows, cols)
            } else {
                (0, 0)
            };
            let command = if flags & 1 != 0 {
                let command = exec_text(&mut fields)?;
                if command.contains('\0') {
                    return Err(());
                }
                Some(vec![command])
            } else {
                None
            };
            let count = exec_u16(&mut fields)?;
            if count > fields.len() / 4 {
                return Err(());
            }
            let mut env = Vec::with_capacity(count);
            for _ in 0..count {
                let name = exec_text(&mut fields)?;
                let value = exec_text(&mut fields)?;
                if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
                    return Err(());
                }
                env.push((name, value));
            }
            let cwd = if flags & 4 != 0 {
                let cwd = exec_text(&mut fields)?;
                if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                    return Err(());
                }
                Some(cwd)
            } else {
                None
            };
            if !fields.is_empty() {
                return Err(());
            }
            Value::ShellOpen {
                target,
                command,
                pty,
                rows,
                cols,
                env,
                cwd,
            }
        }
        34 => {
            if declared != 0 {
                return Err(());
            }
            Value::Features
        }
        35 => {
            if declared != 10 {
                return Err(());
            }
            let data = take(10)?;
            Value::FeaturesReply {
                protocol: u16::from_be_bytes([data[0], data[1]]),
                features: u64::from_be_bytes(data[2..10].try_into().map_err(|_| ())?),
            }
        }
        36 => {
            let mut fields = take(declared)?;
            let target = exec_text(&mut fields)?;
            if target.is_empty() || target.len() > 256 {
                return Err(());
            }
            let flags = *fields.first().ok_or(())?;
            fields = &fields[1..];
            if flags & !7 != 0 {
                return Err(());
            }
            let terminal = flags & 2 != 0;
            let (rows, cols) = if terminal {
                let rows = exec_u16(&mut fields)? as u16;
                let cols = exec_u16(&mut fields)? as u16;
                if rows == 0 || cols == 0 {
                    return Err(());
                }
                (rows, cols)
            } else {
                (0, 0)
            };
            let command = if flags & 1 != 0 {
                let command = exec_text(&mut fields)?;
                if command.contains('\0') {
                    return Err(());
                }
                Some(command)
            } else {
                None
            };
            let count = exec_u16(&mut fields)?;
            if count > fields.len() / 4 {
                return Err(());
            }
            let mut env = Vec::with_capacity(count);
            for _ in 0..count {
                let name = exec_text(&mut fields)?;
                let value = exec_text(&mut fields)?;
                if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
                    return Err(());
                }
                env.push((name, value));
            }
            let cwd = if flags & 4 != 0 {
                let cwd = exec_text(&mut fields)?;
                if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                    return Err(());
                }
                Some(cwd)
            } else {
                None
            };
            let timeout = fields.get(..4).ok_or(())?;
            let connect_timeout_ms =
                u32::from_be_bytes([timeout[0], timeout[1], timeout[2], timeout[3]]);
            fields = &fields[4..];
            let connection_attempts = exec_u16(&mut fields)? as u16;
            let family = ModelFamily::from_wire(*fields.first().ok_or(())?)?;
            fields = &fields[1..];
            if !fields.is_empty() {
                return Err(());
            }
            Value::ShellOpenV2 {
                target,
                command,
                terminal,
                rows,
                cols,
                env,
                cwd,
                connect_timeout_ms,
                connection_attempts,
                family,
            }
        }
        37 => {
            if declared != 0 {
                return Err(());
            }
            Value::Keepalive
        }
        38 => {
            if declared != 0 {
                return Err(());
            }
            Value::KeepaliveAck
        }
        16 | 17 | 22 => {
            if declared != 8 {
                return Err(());
            }
            let token = u64::from_be_bytes(take(8)?.try_into().map_err(|_| ())?);
            match tag {
                16 => Value::Echo(token),
                17 => Value::EchoReply(token),
                _ => Value::SessionId(token),
            }
        }
        18 => {
            if declared != 9 {
                return Err(());
            }
            let data = take(9)?;
            let kind = data[0];
            let bytes = u32::from_be_bytes(data[1..5].try_into().map_err(|_| ())?);
            let duration_ms = u32::from_be_bytes(data[5..9].try_into().map_err(|_| ())?);
            if kind > 2 || bytes > 1024 * 1024 || !(1..=5000).contains(&duration_ms) {
                return Err(());
            }
            Value::Sample {
                kind,
                bytes,
                duration_ms,
            }
        }
        19 => {
            if declared != 4 {
                return Err(());
            }
            Value::SampleDone(u32::from_be_bytes(take(4)?.try_into().map_err(|_| ())?))
        }
        20 | 21 => return Err(()),
        15 => {
            if !(1..=256).contains(&declared) {
                return Err(());
            }
            Value::Version(text(declared)?)
        }
        23 => {
            if declared != 17 {
                return Err(());
            }
            let data = take(17)?;
            if data[16] > 2 {
                return Err(());
            }
            Value::MeasureBegin {
                run_id: data[..16].try_into().map_err(|_| ())?,
                level: data[16],
            }
        }
        24 => {
            if !(7..=8198).contains(&declared) {
                return Err(());
            }
            let data = take(declared)?;
            if data[0] > 1 || data[5] > 1 {
                return Err(());
            }
            Value::MeasureSnapshotChunk {
                phase: data[0],
                index: u32::from_be_bytes(data[1..5].try_into().map_err(|_| ())?),
                final_chunk: data[5] != 0,
                bytes: data[6..].to_vec(),
            }
        }
        25 | 26 => {
            if declared != 16 {
                return Err(());
            }
            let run_id = take(16)?.try_into().map_err(|_| ())?;
            if tag == 25 {
                Value::MeasureEnd { run_id }
            } else {
                Value::MeasureReleased { run_id }
            }
        }
        27 | 28 => {
            let mut fields = take(declared)?;
            let target = model_copy_text(&mut fields, 256)?;
            let path = model_copy_text(&mut fields, 4096)?;
            if tag == 27 {
                let name = model_copy_text(&mut fields, 4096)?;
                let bytes = u64::from_be_bytes(fields.try_into().map_err(|_| ())?);
                Value::CopyPut {
                    target,
                    path,
                    name,
                    bytes,
                }
            } else {
                if !fields.is_empty() {
                    return Err(());
                }
                Value::CopyGet { target, path }
            }
        }
        29 => {
            let mut fields = take(declared)?;
            let name = model_copy_text(&mut fields, 4096)?;
            let bytes = u64::from_be_bytes(fields.try_into().map_err(|_| ())?);
            Value::CopyData { name, bytes }
        }
        30 if declared == 0 => Value::CopyDone,
        _ => return Err(()),
    };
    Ok((Some(frame), 5 + declared))
}

fn model_copy_text(fields: &mut &[u8], limit: usize) -> Result<String, ()> {
    let text = exec_text(fields)?;
    model_copy_size(&[(&text, limit)])?;
    Ok(text)
}

fn exec_u16(fields: &mut &[u8]) -> Result<usize, ()> {
    let word = fields.get(..2).ok_or(())?;
    let value = u16::from_be_bytes([word[0], word[1]]) as usize;
    *fields = &fields[2..];
    Ok(value)
}

fn exec_text(fields: &mut &[u8]) -> Result<String, ()> {
    let len = exec_u16(fields)?;
    let text = std::str::from_utf8(fields.get(..len).ok_or(())?)
        .map_err(|_| ())?
        .to_owned();
    *fields = &fields[len..];
    Ok(text)
}

fn decode_all_model(bytes: &[u8], frames: &mut Vec<Value>) -> Result<bool, ()> {
    let mut remaining = bytes;
    loop {
        let (frame, consumed) = decode_model(remaining)?;
        match frame {
            Some(frame) => {
                frames.push(frame);
                remaining = &remaining[consumed..];
                if remaining.is_empty() {
                    return Ok(true);
                }
            }
            None => return Ok(true),
        }
    }
}

pub(super) fn from_protocol(frame: Frame) -> Value {
    match frame {
        Frame::Exec {
            target,
            program,
            args,
        } => Value::Exec {
            target,
            program,
            args,
        },
        Frame::ShellOpen {
            target,
            command,
            pty,
            size,
            env,
            cwd,
        } => Value::ShellOpen {
            target,
            command,
            pty,
            rows: size.map_or(0, |size| size.rows),
            cols: size.map_or(0, |size| size.cols),
            env,
            cwd,
        },
        Frame::Open { target } => Value::Open { target },
        Frame::OpenTerminal { target, size } => Value::OpenTerminal {
            target,
            rows: size.rows,
            cols: size.cols,
        },
        Frame::Resize(size) => Value::Resize {
            rows: size.rows,
            cols: size.cols,
        },
        Frame::Describe => Value::Describe,
        Frame::Name(name) => Value::Name(name),
        Frame::Ready => Value::Ready,
        Frame::Stdin(bytes) => Value::Stdin(bytes),
        Frame::Stdout(bytes) => Value::Stdout(bytes),
        Frame::Stderr(bytes) => Value::Stderr(bytes),
        Frame::Exit(code) => Value::Exit(code),
        Frame::Error(text) => Value::Error(text),
        Frame::StdinClosed => Value::StdinClosed,
        Frame::Ping => Value::Ping,
        Frame::ForgetName { name } => Value::ForgetName { name },
        Frame::Echo(token) => Value::Echo(token),
        Frame::EchoReply(token) => Value::EchoReply(token),
        Frame::Sample {
            kind,
            bytes,
            duration_ms,
        } => Value::Sample {
            kind,
            bytes,
            duration_ms,
        },
        Frame::SampleDone(bytes) => Value::SampleDone(bytes),
        Frame::SessionId(id) => Value::SessionId(id),
        Frame::Version(version) => Value::Version(version),
        Frame::MeasureBegin { run_id, level } => Value::MeasureBegin { run_id, level },
        Frame::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        } => Value::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        },
        Frame::MeasureEnd { run_id } => Value::MeasureEnd { run_id },
        Frame::MeasureReleased { run_id } => Value::MeasureReleased { run_id },
        Frame::CopyPut {
            target,
            path,
            name,
            bytes,
        } => Value::CopyPut {
            target,
            path,
            name,
            bytes,
        },
        Frame::CopyGet { target, path } => Value::CopyGet { target, path },
        Frame::CopyData { name, bytes } => Value::CopyData { name, bytes },
        Frame::CopyDone => Value::CopyDone,
        // Admin frames are same-user local control and are not part of the
        // network shell model.
        Frame::Admin(_) | Frame::AdminResult(_) => Value::Error("local admin frame".to_owned()),
        Frame::FeatureQuery { .. } => Value::Error("local feature query".to_owned()),
        Frame::BridgeOpen { .. } => Value::Error("local bridge open".to_owned()),
        Frame::Features => Value::Features,
        Frame::FeaturesReply { protocol, features } => Value::FeaturesReply { protocol, features },
        Frame::ShellOpenV2 {
            target,
            command,
            terminal,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => Value::ShellOpenV2 {
            target,
            command,
            terminal: terminal.is_some(),
            rows: terminal.map_or(0, |size| size.rows),
            cols: terminal.map_or(0, |size| size.cols),
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family: family.into(),
        },
        Frame::Keepalive => Value::Keepalive,
        Frame::KeepaliveAck => Value::KeepaliveAck,
    }
}

pub(super) struct Fragmented {
    bytes: Vec<u8>,
    position: usize,
    chunk: usize,
}

impl AsyncRead for Fragmented {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let remaining = &self.bytes[self.position..];
        let count = remaining.len().min(self.chunk).min(buf.remaining());
        buf.put_slice(&remaining[..count]);
        self.position += count;
        Poll::Ready(Ok(()))
    }
}

pub(super) fn fragmented(bytes: Vec<u8>, chunk: usize) -> Fragmented {
    Fragmented {
        bytes,
        position: 0,
        chunk,
    }
}

fn observe_op(op: &Op) -> StepObs {
    match op {
        Op::Encode(value) => {
            let mut bytes = Vec::new();
            match block_on_codec(protocol::write_frame(&mut bytes, &to_protocol(value))) {
                Ok(()) => StepObs::Encode {
                    bytes,
                    error: false,
                },
                Err(_) => StepObs::Encode {
                    bytes: Vec::new(),
                    error: true,
                },
            }
        }
        Op::Decode { bytes, chunk } => {
            let mut reader = fragmented(bytes.clone(), *chunk);
            match block_on_codec(protocol::read_frame(&mut reader)) {
                Ok(Some(frame)) => StepObs::Decode {
                    frames: vec![from_protocol(frame)],
                    eof: false,
                    error: false,
                },
                Ok(None) => StepObs::Decode {
                    frames: Vec::new(),
                    eof: true,
                    error: false,
                },
                Err(_) => StepObs::Decode {
                    frames: Vec::new(),
                    eof: false,
                    error: true,
                },
            }
        }
        Op::DecodeAll { bytes, chunk } => {
            let mut reader = fragmented(bytes.clone(), *chunk);
            let mut frames = Vec::new();
            loop {
                match block_on_codec(protocol::read_frame(&mut reader)) {
                    Ok(Some(frame)) => frames.push(from_protocol(frame)),
                    Ok(None) => {
                        return StepObs::DecodeAll {
                            frames,
                            eof: true,
                            error: false,
                        };
                    }
                    Err(_) => {
                        return StepObs::DecodeAll {
                            frames,
                            eof: false,
                            error: true,
                        };
                    }
                }
            }
        }
        Op::RoundTrip { frames, chunk } => {
            let mut bytes = Vec::new();
            let mut write_error = false;
            for frame in frames {
                if block_on_codec(protocol::write_frame(&mut bytes, &to_protocol(frame))).is_err() {
                    write_error = true;
                    break;
                }
            }
            if write_error {
                return StepObs::RoundTrip {
                    frames: Vec::new(),
                    eof: false,
                    error: true,
                };
            }
            let mut reader = fragmented(bytes, *chunk);
            let mut decoded = Vec::new();
            loop {
                match block_on_codec(protocol::read_frame(&mut reader)) {
                    Ok(Some(frame)) => decoded.push(from_protocol(frame)),
                    Ok(None) => {
                        return StepObs::RoundTrip {
                            frames: decoded,
                            eof: true,
                            error: false,
                        };
                    }
                    Err(_) => {
                        return StepObs::RoundTrip {
                            frames: decoded,
                            eof: false,
                            error: true,
                        };
                    }
                }
            }
        }
    }
}

fn to_protocol(value: &Value) -> Frame {
    match value {
        Value::Exec {
            target,
            program,
            args,
        } => Frame::Exec {
            target: target.clone(),
            program: program.clone(),
            args: args.clone(),
        },
        Value::ShellOpen {
            target,
            command,
            pty,
            rows,
            cols,
            env,
            cwd,
        } => Frame::ShellOpen {
            target: target.clone(),
            command: command.clone(),
            pty: *pty,
            size: pty.then_some(swactor_process::TerminalSize {
                rows: *rows,
                cols: *cols,
            }),
            env: env.clone(),
            cwd: cwd.clone(),
        },
        Value::Features => Frame::Features,
        Value::FeaturesReply { protocol, features } => Frame::FeaturesReply {
            protocol: *protocol,
            features: *features,
        },
        Value::ShellOpenV2 {
            target,
            command,
            terminal,
            rows,
            cols,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => Frame::ShellOpenV2 {
            target: target.clone(),
            command: command.clone(),
            terminal: terminal.then_some(swactor_process::TerminalSize {
                rows: *rows,
                cols: *cols,
            }),
            env: env.clone(),
            cwd: cwd.clone(),
            connect_timeout_ms: *connect_timeout_ms,
            connection_attempts: *connection_attempts,
            family: (*family).into(),
        },
        Value::Keepalive => Frame::Keepalive,
        Value::KeepaliveAck => Frame::KeepaliveAck,
        Value::Open { target } => Frame::Open {
            target: target.clone(),
        },
        Value::OpenTerminal { target, rows, cols } => Frame::OpenTerminal {
            target: target.clone(),
            size: swactor_process::TerminalSize {
                rows: *rows,
                cols: *cols,
            },
        },
        Value::Resize { rows, cols } => Frame::Resize(swactor_process::TerminalSize {
            rows: *rows,
            cols: *cols,
        }),
        Value::Describe => Frame::Describe,
        Value::Name(name) => Frame::Name(name.clone()),
        Value::Ready => Frame::Ready,
        Value::Stdin(bytes) => Frame::Stdin(bytes.clone()),
        Value::Stdout(bytes) => Frame::Stdout(bytes.clone()),
        Value::Stderr(bytes) => Frame::Stderr(bytes.clone()),
        Value::Exit(code) => Frame::Exit(*code),
        Value::Error(text) => Frame::Error(text.clone()),
        Value::StdinClosed => Frame::StdinClosed,
        Value::Ping => Frame::Ping,
        Value::ForgetName { name } => Frame::ForgetName { name: name.clone() },
        Value::Echo(token) => Frame::Echo(*token),
        Value::EchoReply(token) => Frame::EchoReply(*token),
        Value::Sample {
            kind,
            bytes,
            duration_ms,
        } => Frame::Sample {
            kind: *kind,
            bytes: *bytes,
            duration_ms: *duration_ms,
        },
        Value::SampleDone(bytes) => Frame::SampleDone(*bytes),
        Value::SessionId(id) => Frame::SessionId(*id),
        Value::Version(version) => Frame::Version(version.clone()),
        Value::MeasureBegin { run_id, level } => Frame::MeasureBegin {
            run_id: *run_id,
            level: *level,
        },
        Value::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        } => Frame::MeasureSnapshotChunk {
            phase: *phase,
            index: *index,
            final_chunk: *final_chunk,
            bytes: bytes.clone(),
        },
        Value::MeasureEnd { run_id } => Frame::MeasureEnd { run_id: *run_id },
        Value::MeasureReleased { run_id } => Frame::MeasureReleased { run_id: *run_id },
        Value::CopyPut {
            target,
            path,
            name,
            bytes,
        } => Frame::CopyPut {
            target: target.clone(),
            path: path.clone(),
            name: name.clone(),
            bytes: *bytes,
        },
        Value::CopyGet { target, path } => Frame::CopyGet {
            target: target.clone(),
            path: path.clone(),
        },
        Value::CopyData { name, bytes } => Frame::CopyData {
            name: name.clone(),
            bytes: *bytes,
        },
        Value::CopyDone => Frame::CopyDone,
    }
}

/// The executor is synchronous; the engine test macro supplies no runtime to
/// these pure codec cases, so drive the immediately-ready futures directly.
fn block_on_codec<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = std::task::Waker::noop();
    let mut context = Context::from_waker(waker);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

fn check(case: &Case, observation: &Observation) -> Result<(), Failure> {
    if observation.steps.len() != case.ops.len() {
        return Err(Failure::new(
            "switchboard.frame-fields",
            "observation count does not match the program",
        ));
    }
    for (index, (op, observed)) in case.ops.iter().zip(&observation.steps).enumerate() {
        match (op, observed) {
            (Op::Encode(value), StepObs::Encode { bytes, error }) => match encode_model(value) {
                Ok(expected) => {
                    if *error || bytes != &expected {
                        return Err(Failure::new(
                            "switchboard.frame-fields",
                            format!(
                                "step {index}: encoded bytes differ from the independent wire model"
                            ),
                        ));
                    }
                }
                Err(()) => {
                    if !*error || !bytes.is_empty() {
                        return Err(Failure::new(
                            "switchboard.frame-fields",
                            format!("step {index}: invalid frame was not rejected before writing"),
                        ));
                    }
                }
            },
            (Op::Decode { bytes, .. }, StepObs::Decode { frames, eof, error }) => {
                match decode_model(bytes) {
                    Ok((Some(frame), _)) => {
                        if *error || *eof || frames != &[frame] {
                            return Err(Failure::new(
                                "switchboard.frame-fields",
                                format!(
                                    "step {index}: decoded frame differs from the independent wire model"
                                ),
                            ));
                        }
                    }
                    Ok((None, _)) => {
                        if *error || !*eof || !frames.is_empty() {
                            return Err(Failure::new(
                                "switchboard.frame-fields",
                                format!("step {index}: unexpected empty read result"),
                            ));
                        }
                    }
                    Err(()) => {
                        if !*error || !frames.is_empty() {
                            return Err(Failure::new(
                                "switchboard.frame-fields",
                                format!(
                                    "step {index}: malformed/truncated frame was not rejected boundedly"
                                ),
                            ));
                        }
                    }
                }
            }
            (Op::DecodeAll { bytes, .. }, StepObs::DecodeAll { frames, eof, error }) => {
                let mut expected = Vec::new();
                match decode_all_model(bytes, &mut expected) {
                    Ok(expected_eof) => {
                        if *error || *eof != expected_eof || frames != &expected {
                            return Err(Failure::new(
                                "switchboard.partial-read",
                                format!(
                                    "step {index}: fragmented multi-frame read differs from the wire model"
                                ),
                            ));
                        }
                    }
                    Err(()) => {
                        if !*error || *eof || frames != &expected {
                            return Err(Failure::new(
                                "switchboard.partial-read",
                                format!(
                                    "step {index}: malformed tail did not preserve the decoded prefix and error"
                                ),
                            ));
                        }
                    }
                }
            }
            (
                Op::RoundTrip { frames, .. },
                StepObs::RoundTrip {
                    frames: observed,
                    eof,
                    error,
                },
            ) => {
                let mut expected_bytes = Vec::new();
                let mut encodable = true;
                for frame in frames {
                    match encode_model(frame) {
                        Ok(bytes) => expected_bytes.extend(bytes),
                        Err(()) => encodable = false,
                    }
                }
                if !encodable {
                    if !*error {
                        return Err(Failure::new(
                            "switchboard.frame-fields",
                            format!("step {index}: unencodable round trip was accepted"),
                        ));
                    }
                    continue;
                }
                let mut expected = Vec::new();
                let expected_eof =
                    decode_all_model(&expected_bytes, &mut expected).unwrap_or(false);
                if *error || *eof != expected_eof || observed != &expected {
                    return Err(Failure::new(
                        "switchboard.frame-fields",
                        format!(
                            "step {index}: round trip did not preserve frame order and bytes; observed {observed:?}, expected {expected:?}, eof {eof}/{expected_eof}, error {error}"
                        ),
                    ));
                }
            }
            _ => {
                return Err(Failure::new(
                    "switchboard.frame-fields",
                    format!("step {index}: observation kind mismatch"),
                ));
            }
        }
    }
    Ok(())
}

fn has_damaged_tail(op: &Op) -> bool {
    let Op::DecodeAll { bytes, .. } = op else {
        return false;
    };
    let mut prefix = Vec::new();
    decode_all_model(bytes, &mut prefix).is_err() && !prefix.is_empty()
}

fn reduce_op(op: &Op) -> Vec<Op> {
    let mut reduced = Vec::new();
    match op {
        Op::Encode(value) => {
            for value in reduce_value(value) {
                reduced.push(Op::Encode(value));
            }
        }
        Op::Decode { bytes, chunk } => {
            for bytes in reduce_bytes(bytes) {
                reduced.push(Op::Decode {
                    bytes,
                    chunk: (*chunk).min(1),
                });
            }
            if bytes.len() > 1 && *chunk > 1 {
                reduced.push(Op::Decode {
                    bytes: bytes.clone(),
                    chunk: 1,
                });
            }
        }
        Op::DecodeAll { bytes, chunk } => {
            for bytes in reduce_bytes(bytes) {
                reduced.push(Op::DecodeAll {
                    bytes,
                    chunk: (*chunk).min(1),
                });
            }
            if bytes.len() > 1 && *chunk >= bytes.len() {
                reduced.push(Op::DecodeAll {
                    bytes: bytes.clone(),
                    chunk: bytes.len() - 1,
                });
            }
        }
        Op::RoundTrip { frames, chunk } => {
            if frames.len() > 1 {
                for index in 0..frames.len() {
                    let mut frames = frames.clone();
                    frames.remove(index);
                    reduced.push(Op::RoundTrip {
                        frames,
                        chunk: *chunk,
                    });
                }
            }
            for (index, frame) in frames.iter().enumerate() {
                for value in reduce_value(frame) {
                    let mut frames = frames.clone();
                    frames[index] = value;
                    reduced.push(Op::RoundTrip {
                        frames,
                        chunk: *chunk,
                    });
                }
            }
            if *chunk > 1 {
                reduced.push(Op::RoundTrip {
                    frames: frames.clone(),
                    chunk: 1,
                });
            }
        }
    }
    reduced
}

fn reduce_bytes(bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut reduced = Vec::new();
    if bytes.len() > 1 {
        let shorter = bytes.len() - 1;
        reduced.push(bytes[..shorter].to_vec());
        let half = shorter / 2;
        if half > 0 {
            reduced.push(bytes[..half].to_vec());
        }
    }
    reduced
}

fn truncate_text(text: &str, limit: usize) -> String {
    let mut end = limit.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

fn reduce_value(value: &Value) -> Vec<Value> {
    let mut reduced = Vec::new();
    let shrink_data = |data: &[u8]| {
        let mut candidates = Vec::new();
        if !data.is_empty() {
            candidates.push(data[..data.len() - 1].to_vec());
            candidates.push(data[..data.len() / 2].to_vec());
        }
        candidates
    };
    match value {
        Value::Exec {
            target,
            program,
            args,
        } => {
            if !target.is_empty() {
                reduced.push(Value::Exec {
                    target: truncate_text(target, target.len() / 2),
                    program: program.clone(),
                    args: args.clone(),
                });
            }
            if !program.is_empty() {
                reduced.push(Value::Exec {
                    target: target.clone(),
                    program: truncate_text(program, program.len() / 2),
                    args: args.clone(),
                });
            }
            if !args.is_empty() {
                reduced.push(Value::Exec {
                    target: target.clone(),
                    program: program.clone(),
                    args: Vec::new(),
                });
            }
            // Bound reducer work even for thousands of empty arguments.
            for index in (0..args.len())
                .take(4)
                .chain(args.len().checked_sub(1))
                .collect::<std::collections::BTreeSet<_>>()
            {
                let arg = &args[index];
                let mut shorter = args.clone();
                shorter.remove(index);
                reduced.push(Value::Exec {
                    target: target.clone(),
                    program: program.clone(),
                    args: shorter,
                });
                if !arg.is_empty() {
                    let mut shorter = args.clone();
                    shorter[index] = truncate_text(arg, arg.len() / 2);
                    reduced.push(Value::Exec {
                        target: target.clone(),
                        program: program.clone(),
                        args: shorter,
                    });
                }
            }
        }
        Value::Open { target } | Value::Name(target) | Value::Error(target) => {
            if !target.is_empty() {
                reduced.push(match value {
                    Value::Open { .. } => Value::Open {
                        target: truncate_text(target, target.len() / 2),
                    },
                    Value::Name(_) => Value::Name(truncate_text(target, target.len() / 2)),
                    _ => Value::Error(truncate_text(target, target.len() / 2)),
                });
            }
        }
        Value::ForgetName { name } => {
            if name.len() > 1 {
                reduced.push(Value::ForgetName {
                    name: truncate_text(name, name.len() / 2),
                });
            }
        }
        Value::Version(version) => {
            if version.len() > 1 {
                reduced.push(Value::Version(truncate_text(version, version.len() / 2)));
            }
        }
        Value::OpenTerminal { target, rows, cols } => {
            reduced.push(Value::OpenTerminal {
                target: target.clone(),
                rows: 1,
                cols: 1,
            });
            let _ = (rows, cols);
        }
        Value::ShellOpen {
            target,
            command,
            pty,
            rows,
            cols,
            env,
            cwd,
        } => {
            if !target.is_empty() {
                reduced.push(Value::ShellOpen {
                    target: truncate_text(target, target.len() / 2),
                    command: command.clone(),
                    pty: *pty,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: cwd.clone(),
                });
            }
            if command.is_some() {
                reduced.push(Value::ShellOpen {
                    target: target.clone(),
                    command: None,
                    pty: *pty,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: cwd.clone(),
                });
            }
            if !env.is_empty() {
                reduced.push(Value::ShellOpen {
                    target: target.clone(),
                    command: command.clone(),
                    pty: *pty,
                    rows: *rows,
                    cols: *cols,
                    env: Vec::new(),
                    cwd: cwd.clone(),
                });
            }
            if cwd.is_some() {
                reduced.push(Value::ShellOpen {
                    target: target.clone(),
                    command: command.clone(),
                    pty: *pty,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: None,
                });
            }
        }
        Value::ShellOpenV2 {
            target,
            command,
            terminal,
            rows,
            cols,
            env,
            cwd,
            connect_timeout_ms,
            connection_attempts,
            family,
        } => {
            if !target.is_empty() {
                reduced.push(Value::ShellOpenV2 {
                    target: truncate_text(target, target.len() / 2),
                    command: command.clone(),
                    terminal: *terminal,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: cwd.clone(),
                    connect_timeout_ms: *connect_timeout_ms,
                    connection_attempts: *connection_attempts,
                    family: *family,
                });
            }
            if command.is_some() {
                reduced.push(Value::ShellOpenV2 {
                    target: target.clone(),
                    command: None,
                    terminal: *terminal,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: cwd.clone(),
                    connect_timeout_ms: *connect_timeout_ms,
                    connection_attempts: *connection_attempts,
                    family: *family,
                });
            }
            if !env.is_empty() {
                reduced.push(Value::ShellOpenV2 {
                    target: target.clone(),
                    command: command.clone(),
                    terminal: *terminal,
                    rows: *rows,
                    cols: *cols,
                    env: Vec::new(),
                    cwd: cwd.clone(),
                    connect_timeout_ms: *connect_timeout_ms,
                    connection_attempts: *connection_attempts,
                    family: *family,
                });
            }
            if cwd.is_some() {
                reduced.push(Value::ShellOpenV2 {
                    target: target.clone(),
                    command: command.clone(),
                    terminal: *terminal,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: None,
                    connect_timeout_ms: *connect_timeout_ms,
                    connection_attempts: *connection_attempts,
                    family: *family,
                });
            }
            if *terminal {
                reduced.push(Value::ShellOpenV2 {
                    target: target.clone(),
                    command: command.clone(),
                    terminal: false,
                    rows: 0,
                    cols: 0,
                    env: env.clone(),
                    cwd: cwd.clone(),
                    connect_timeout_ms: *connect_timeout_ms,
                    connection_attempts: *connection_attempts,
                    family: *family,
                });
            }
            if *connect_timeout_ms != 0 || *connection_attempts != 0 {
                reduced.push(Value::ShellOpenV2 {
                    target: target.clone(),
                    command: command.clone(),
                    terminal: *terminal,
                    rows: *rows,
                    cols: *cols,
                    env: env.clone(),
                    cwd: cwd.clone(),
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: *family,
                });
            }
        }
        Value::Resize { .. } => reduced.push(Value::Resize { rows: 1, cols: 1 }),
        Value::Stdin(data) => {
            for data in shrink_data(data) {
                reduced.push(Value::Stdin(data));
            }
        }
        Value::Stdout(data) => {
            for data in shrink_data(data) {
                reduced.push(Value::Stdout(data));
            }
        }
        Value::Stderr(data) => {
            for data in shrink_data(data) {
                reduced.push(Value::Stderr(data));
            }
        }
        Value::Echo(token) if *token != 0 => reduced.push(Value::Echo(0)),
        Value::EchoReply(token) if *token != 0 => reduced.push(Value::EchoReply(0)),
        Value::SessionId(token) if *token != 0 => reduced.push(Value::SessionId(0)),
        Value::SampleDone(bytes) if *bytes != 0 => reduced.push(Value::SampleDone(0)),
        Value::Sample {
            kind,
            bytes,
            duration_ms,
        } if *bytes != 0 || *duration_ms != 1 => reduced.push(Value::Sample {
            kind: *kind,
            bytes: 0,
            duration_ms: 1,
        }),
        Value::Echo(_)
        | Value::EchoReply(_)
        | Value::SessionId(_)
        | Value::SampleDone(_)
        | Value::Sample { .. } => {}
        Value::Exit(code) => {
            if *code != 0 {
                reduced.push(Value::Exit(0));
            }
        }
        Value::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        } => {
            for bytes in shrink_data(bytes) {
                reduced.push(Value::MeasureSnapshotChunk {
                    phase: *phase,
                    index: *index,
                    final_chunk: *final_chunk,
                    bytes,
                });
            }
        }
        Value::MeasureBegin { run_id, level } => {
            if *level != 0 {
                reduced.push(Value::MeasureBegin {
                    run_id: *run_id,
                    level: 0,
                });
            }
        }
        Value::MeasureEnd { .. } | Value::MeasureReleased { .. } => {}
        Value::CopyPut { .. }
        | Value::CopyGet { .. }
        | Value::CopyData { .. }
        | Value::CopyDone => {}
        Value::Features
        | Value::FeaturesReply { .. }
        | Value::Keepalive
        | Value::KeepaliveAck
        | Value::Describe
        | Value::Ready
        | Value::StdinClosed
        | Value::Ping => {}
    }
    reduced
}

fn v2_probe(target: &str, flags: u8, tail: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(target.len() as u16).to_be_bytes());
    body.extend_from_slice(target.as_bytes());
    body.push(flags);
    body.extend_from_slice(tail);
    let mut wire = vec![36];
    wire.extend_from_slice(&(body.len() as u32).to_be_bytes());
    wire.extend_from_slice(&body);
    wire
}

pub fn seeds() -> Vec<Case> {
    let mut malformed = Vec::new();
    for bytes in [
        vec![15, 0, 0, 0, 0],
        vec![0, 0, 0, 0, 0],
        vec![2, 0, 0, 1, 1],
        vec![7, 0, 0, 0, 3],
        vec![8, 0, 0, 16, 1],
        vec![9, 0, 0, 0, 1],
        vec![11, 0, 0, 0, 4, 0, 24, 0, 80],
        vec![12, 0, 0, 0, 4, 0, 24, 0, 0],
        vec![0, 0, 0, 0, 1, 0xff],
        vec![5, 0, 0, 0, 8, 1, 2],
        vec![23, 0, 0, 0, 16],
        vec![24, 0, 0, 0, 6],
        vec![24, 0, 0, 0, 7, 0, 0, 0, 0, 0, 2, 0],
        vec![25, 0, 0, 0, 15],
        vec![26, 0, 0, 0, 17],
        vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        vec![5, 0, 0, 0x40, 1],
        vec![0],
        vec![0, 0, 0],
        vec![34, 0, 0, 0, 1, 0],
        vec![35, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        vec![37, 0, 0, 0, 1, 0],
        vec![38, 0, 0, 0, 1, 0],
        v2_probe("m", 0, &[]),
        v2_probe("m", 8, &[0, 0]),
        v2_probe("m", 2, &[0, 0, 0, 80, 0, 0, 0, 0, 0, 0, 0, 0]),
        v2_probe("m", 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]),
        v2_probe("m", 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9]),
        v2_probe(
            "m",
            0,
            &[
                0, 1, 0, 3, b'N', b'A', b'=', 0, 1, b'v', 0, 0, 0, 0, 0, 0, 0,
            ],
        ),
    ] {
        malformed.push(Op::Decode { bytes, chunk: 1 });
    }
    let fragment = encode_model(&Value::Stdout(b"ab".to_vec())).unwrap();
    let exit = encode_model(&Value::Exit(23)).unwrap();
    let mut partial = fragment;
    partial.extend_from_slice(&exit);
    let values = vec![
        Value::Open {
            target: "computer".into(),
        },
        Value::Describe,
        Value::Name("node".into()),
        Value::Ready,
        Value::Stdin(vec![0, 255, 10]),
        Value::Stdout(vec![7; 64]),
        Value::Stderr(vec![0, 254]),
        Value::Exit(-23),
        Value::Error("é".into()),
        Value::StdinClosed,
        Value::Ping,
        Value::OpenTerminal {
            target: "terminal".into(),
            rows: 24,
            cols: 80,
        },
        Value::Resize {
            rows: 45,
            cols: 132,
        },
        Value::ForgetName {
            name: "old-computer".into(),
        },
        Value::Exec {
            target: "node".into(),
            program: "/bin/echo".into(),
            args: vec!["".into(), "$HOME; * ' \"\n".into(), "雪é".into()],
        },
        Value::ShellOpen {
            target: "node".into(),
            command: Some(vec!["printf %s \"$HOME; é\"".into()]),
            pty: true,
            rows: 40,
            cols: 100,
            env: vec![("LANG".into(), "C".into()), ("EMPTY".into(), String::new())],
            cwd: Some("/tmp/one file".into()),
        },
        Value::Version("6b7e71a0-dirty".into()),
        Value::Features,
        Value::FeaturesReply {
            protocol: 2,
            features: 0b1111,
        },
        Value::ShellOpenV2 {
            target: "node".into(),
            command: Some("printf '%s' \"$HOME; é\"".into()),
            terminal: true,
            rows: 40,
            cols: 100,
            env: vec![("LANG".into(), "C".into()), ("EMPTY".into(), String::new())],
            cwd: Some("/tmp/one file".into()),
            connect_timeout_ms: 7_000,
            connection_attempts: 3,
            family: ModelFamily::Inet6,
        },
        Value::ShellOpenV2 {
            target: "node".into(),
            command: None,
            terminal: false,
            rows: 0,
            cols: 0,
            env: Vec::new(),
            cwd: None,
            connect_timeout_ms: 0,
            connection_attempts: 0,
            family: ModelFamily::Any,
        },
        Value::Keepalive,
        Value::KeepaliveAck,
    ];
    let mut cases = vec![
        Case { ops: malformed },
        Case {
            ops: vec![Op::DecodeAll {
                bytes: partial,
                chunk: 1,
            }],
        },
        Case {
            ops: values.iter().cloned().map(Op::Encode).collect(),
        },
        Case {
            ops: vec![Op::RoundTrip {
                frames: values[..8].to_vec(),
                chunk: 1,
            }],
        },
        Case {
            ops: vec![Op::RoundTrip {
                frames: values[8..].to_vec(),
                chunk: 1,
            }],
        },
        Case {
            ops: vec![Op::Decode {
                bytes: Vec::new(),
                chunk: 1,
            }],
        },
        Case {
            ops: vec![
                Op::Encode(Value::Stdin(vec![0; MAX_DATA + 1])),
                Op::Encode(Value::Error("x".repeat(4097))),
                Op::Encode(Value::Open {
                    target: String::new(),
                }),
                Op::Encode(Value::OpenTerminal {
                    target: "terminal".into(),
                    rows: 0,
                    cols: 80,
                }),
                Op::Encode(Value::ForgetName {
                    name: String::new(),
                }),
            ],
        },
    ];
    cases.extend(exec_seeds());
    cases
}

fn exec_value(variant: usize) -> Value {
    let mut target = "n".to_owned();
    let mut program = "p".to_owned();
    let mut args = Vec::new();
    match variant {
        0 => args = vec!["".into(), "$HOME; * ' \"\n".into(), "雪é".into()],
        1 => {
            target = "雪".repeat(85);
            program = "/路径/程序".into();
        }
        2 => args.push("x".repeat(MODEL_MAX_DATA - 10)),
        3 => args.push("x".repeat(MODEL_MAX_DATA - 9)),
        4 => program.clear(),
        5 => program = "p\0q".into(),
        6 => args.push("a\0b".into()),
        7 => target.clear(),
        8 => target = "n".repeat(257),
        9 => args = vec![String::new(); (MODEL_MAX_DATA - 8) / 2],
        10 => {
            target = "n".repeat(256);
            args.push(String::new());
        }
        _ => {}
    }
    Value::Exec {
        target,
        program,
        args,
    }
}

// Literal baseline keeps malformed probes independent of encoder validation.
fn exec_probe(variant: usize) -> Vec<u8> {
    let mut payload = vec![0, 1, b'n', 0, 1, b'p', 0, 1, 0, 1, b'a'];
    match variant {
        0 => payload[2] = 0xff,
        1 => payload[5] = 0xff,
        2 => payload[10] = 0xff,
        3 => payload[5] = 0,
        4 => payload[10] = 0,
        5 => payload[7] = 0,
        6 => payload[7] = 2,
        7 => {
            payload[6] = 0xff;
            payload[7] = 0xff;
        }
        8 => payload.push(0),
        9 => payload[9] = 2,
        10 => payload[1] = 255,
        11 => payload[4] = 255,
        12 => payload.truncate(7),
        13 => payload.truncate(9),
        14 => payload.clear(),
        15 => return vec![14, 0, 0, 0x40, 1],
        16 => {
            let mut wire = encode_model(&exec_value(0)).unwrap();
            wire.pop();
            return wire;
        }
        18 => payload = vec![0, 0, 0, 1, b'p', 0, 0],
        19 => payload = vec![0, 1, b'n', 0, 0, 0, 0],
        20 => {
            payload = vec![1, 1];
            payload.extend(std::iter::repeat_n(b'n', 257));
            payload.extend_from_slice(&[0, 1, b'p', 0, 0]);
        }
        _ => return encode_model(&exec_value(0)).unwrap(),
    }
    let mut wire = vec![14];
    wire.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    wire.extend(payload);
    wire
}

fn exec_seeds() -> Vec<Case> {
    let mut cases = Vec::new();
    for variant in 0..12 {
        let value = exec_value(variant);
        let mut ops = vec![Op::Encode(value.clone())];
        if let Ok(bytes) = encode_model(&value) {
            ops.push(Op::Decode { bytes, chunk: 1 });
            ops.push(Op::RoundTrip {
                frames: vec![value, Value::StdinClosed, Value::Exit(0)],
                chunk: 3,
            });
        }
        cases.push(Case { ops });
    }
    for variant in 0..21 {
        let bytes = exec_probe(variant);
        let mut prefixed = encode_model(&exec_value(11)).unwrap();
        prefixed.extend_from_slice(&bytes);
        cases.push(Case {
            ops: vec![
                Op::Decode { bytes, chunk: 1 },
                Op::DecodeAll {
                    bytes: prefixed,
                    chunk: 2,
                },
            ],
        });
    }
    let wire = exec_probe(17);
    cases.push(Case {
        ops: (1..wire.len())
            .map(|end| Op::Decode {
                bytes: wire[..end].to_vec(),
                chunk: 1,
            })
            .collect(),
    });
    cases
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed | 1);
    (0..count)
        .map(|_| {
            let ops = (0..1 + random.below(5))
                .map(|_| match random.below(5) {
                    0 => Op::Encode(random_value(&mut random)),
                    1 => {
                        let bytes = random_wire(&mut random);
                        let chunk = 1 + random.below(bytes.len().max(1));
                        Op::Decode { bytes, chunk }
                    }
                    2 => {
                        let bytes = random_wire(&mut random);
                        let chunk = 1 + random.below(bytes.len().max(1));
                        Op::DecodeAll { bytes, chunk }
                    }
                    3 => {
                        let mut bytes = Vec::new();
                        for _ in 0..1 + random.below(3) {
                            bytes.extend(
                                encode_model(&random_value(&mut random)).unwrap_or_default(),
                            );
                        }
                        let chunk = 1 + random.below(bytes.len().max(1));
                        Op::DecodeAll { bytes, chunk }
                    }
                    _ => {
                        let mut frames = Vec::new();
                        for _ in 0..1 + random.below(3) {
                            let value = random_value(&mut random);
                            if encode_model(&value).is_ok() {
                                frames.push(value);
                            }
                        }
                        if frames.is_empty() {
                            frames.push(Value::Ready);
                        }
                        Op::RoundTrip {
                            frames,
                            chunk: 1 + random.below(9),
                        }
                    }
                })
                .collect();
            Case { ops }
        })
        .collect()
}

fn random_wire(random: &mut Random) -> Vec<u8> {
    match random.below(5) {
        0 => encode_model(&random_value(random)).unwrap_or_else(|()| vec![0]),
        4 => exec_probe(random.below(21)),
        1 => {
            let value = random_value(random);
            let mut bytes = encode_model(&value).unwrap_or_default();
            if !bytes.is_empty() {
                bytes.truncate(bytes.len().saturating_sub(1 + random.below(3)));
            }
            bytes
        }
        2 => {
            let declared = random.below(17 * 1024) as u32;
            let mut bytes = vec![random.below(16) as u8];
            bytes.extend_from_slice(&declared.to_be_bytes());
            bytes.extend(std::iter::repeat_n(0x41, random.below(8)));
            bytes
        }
        _ => (0..random.below(12))
            .map(|_| random.below(256) as u8)
            .collect(),
    }
}

fn random_value(random: &mut Random) -> Value {
    let text = |random: &mut Random, max: usize| {
        let len = random.below(max + 1);
        (0..len)
            .map(|_| (b'a' + random.below(26) as u8) as char)
            .collect::<String>()
    };
    match random.below(35) {
        0 => Value::Open {
            target: text(random, 12),
        },
        1 => Value::OpenTerminal {
            target: text(random, 8),
            rows: 1 + random.below(64) as u16,
            cols: 1 + random.below(64) as u16,
        },
        2 => Value::Resize {
            rows: 1 + random.below(64) as u16,
            cols: 1 + random.below(64) as u16,
        },
        3 => Value::Describe,
        4 => Value::Name(text(random, 16)),
        5 => Value::Ready,
        6 => Value::Stdin(
            (0..random.below(24))
                .map(|_| random.below(256) as u8)
                .collect(),
        ),
        7 => Value::Stdout(
            (0..random.below(24))
                .map(|_| random.below(256) as u8)
                .collect(),
        ),
        8 => Value::Stderr(
            (0..random.below(24))
                .map(|_| random.below(256) as u8)
                .collect(),
        ),
        9 => Value::Exit(random.next() as i32),
        10 => Value::Error(text(random, 24)),
        11 => Value::StdinClosed,
        12 => Value::Ping,
        13 | 14 => exec_value(random.below(12)),
        17 => Value::Echo(random.next()),
        18 => Value::EchoReply(random.next()),
        19 => Value::Sample {
            kind: random.below(3) as u8,
            bytes: random.below(1024 * 1024 + 1) as u32,
            duration_ms: 1 + random.below(5000) as u32,
        },
        20 => Value::SampleDone(random.below(1024 * 1024 + 1) as u32),
        21 => Value::SessionId(random.next()),
        15 => Value::Version(text(random, 16)),
        22 => Value::MeasureBegin {
            run_id: [random.below(256) as u8; 16],
            level: random.below(3) as u8,
        },
        23 => Value::MeasureSnapshotChunk {
            phase: random.below(2) as u8,
            index: random.next() as u32,
            final_chunk: random.below(2) != 0,
            bytes: vec![random.below(256) as u8; 1 + random.below(24)],
        },
        24 => Value::MeasureEnd {
            run_id: [random.below(256) as u8; 16],
        },
        25 => Value::MeasureReleased {
            run_id: [random.below(256) as u8; 16],
        },
        26 => Value::CopyPut {
            target: text(random, 8),
            path: text(random, 24),
            name: text(random, 8),
            bytes: random.next(),
        },
        27 => Value::CopyGet {
            target: text(random, 8),
            path: text(random, 24),
        },
        28 => Value::CopyData {
            name: text(random, 8),
            bytes: random.next(),
        },
        29 => Value::CopyDone,
        30 => Value::Features,
        31 => Value::FeaturesReply {
            protocol: random.below(65536) as u16,
            features: random.next(),
        },
        32 => {
            let terminal = random.below(2) != 0;
            let (rows, cols) = if terminal {
                (1 + random.below(64) as u16, 1 + random.below(64) as u16)
            } else {
                (0, 0)
            };
            let command = (random.below(2) != 0).then(|| text(random, 12));
            let mut env = Vec::new();
            for _ in 0..random.below(3) {
                let name = text(random, 8);
                let value = text(random, 8);
                env.push((name, value));
            }
            let cwd = (random.below(2) != 0).then(|| text(random, 16));
            let family = match random.below(3) {
                0 => ModelFamily::Any,
                1 => ModelFamily::Inet,
                _ => ModelFamily::Inet6,
            };
            Value::ShellOpenV2 {
                target: text(random, 12),
                command,
                terminal,
                rows,
                cols,
                env,
                cwd,
                connect_timeout_ms: random.next() as u32,
                connection_attempts: random.next() as u16,
                family,
            }
        }
        33 => Value::Keepalive,
        34 => Value::KeepaliveAck,
        _ => {
            let len = 1 + random.below(12);
            Value::ForgetName {
                name: "n".repeat(len),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fuzz_ir_exec_literal_arguments_negative_oracle_and_replay() {
        let case = Case {
            ops: vec![Op::RoundTrip {
                frames: vec![exec_value(0)],
                chunk: 1,
            }],
        };
        let serialized = serde_json::to_vec(&case).unwrap();
        let replay: Case = serde_json::from_slice(&serialized).unwrap();
        let mut observed = replay.run().unwrap();
        let StepObs::RoundTrip { frames, .. } = &mut observed.steps[0] else {
            unreachable!()
        };
        let Value::Exec { args, .. } = &mut frames[0] else {
            unreachable!()
        };
        args.remove(0);
        assert_eq!(
            check(&replay, &observed).unwrap_err().invariant,
            "switchboard.frame-fields"
        );
        assert!(!replay.reductions().is_empty());
        assert_eq!(
            encode_model(&exec_value(2)).unwrap().len(),
            MODEL_MAX_DATA + 5
        );
        assert!(encode_model(&exec_value(3)).is_err());
        for variant in 0..21 {
            if variant != 17 {
                assert!(
                    decode_model(&exec_probe(variant)).is_err(),
                    "probe {variant}"
                );
            }
        }
        for seed in exec_seeds() {
            seed.validate().unwrap();
        }
    }

    #[test]
    fn fuzz_ir_frame_partial_read_is_never_counted_twice() {
        let case = Case {
            ops: vec![Op::DecodeAll {
                bytes: {
                    let mut bytes = encode_model(&Value::Stdout(b"one".to_vec())).unwrap();
                    bytes.extend(encode_model(&Value::Exit(0)).unwrap());
                    bytes
                },
                chunk: 1,
            }],
        };
        case.validate().unwrap();
        let observation = case.observe().unwrap();
        check(&case, &observation).unwrap();
        // Corrupt a copy of a real history: duplicate the first decoded frame
        // across the same fragmented read.
        let mut corrupted = observation.clone();
        if let StepObs::DecodeAll { frames, .. } = &mut corrupted.steps[0] {
            frames.insert(1, frames[0].clone());
        }
        let failure =
            check(&case, &corrupted).expect_err("duplicated partial-read history must be rejected");
        assert_eq!(failure.invariant, "switchboard.partial-read");
        // Reduction must retain the fragmented read boundary; deleting it must
        // not satisfy the predicate with a different (or absent) failure.
        let predicate = |candidate: &Case| {
            let observation = candidate.observe().ok()?;
            let mut corrupted = observation.clone();
            let fragmented = candidate.ops.iter().any(|op| {
                matches!(op,
                    Op::DecodeAll { bytes, chunk } if *chunk < bytes.len().max(2)
                )
            });
            if !fragmented {
                return None;
            }
            if let Some(StepObs::DecodeAll { frames, .. }) = corrupted.steps.first_mut() {
                if frames.is_empty() {
                    return None;
                }
                frames.insert(1, frames[0].clone());
            }
            check(candidate, &corrupted).err()
        };
        let (minimal, _) = super::super::support::minimize_case(
            &case,
            &failure,
            |candidate: &Case| candidate.reductions(),
            predicate,
        );
        assert_ne!(
            serde_json::to_value(&minimal).unwrap(),
            serde_json::to_value(&case).unwrap()
        );
        assert_eq!(
            predicate(&minimal).unwrap().invariant,
            "switchboard.partial-read"
        );
        // A different required invariant must not accept the same reduction.
        let wrong = Failure::new("switchboard.status", "wrong failure");
        let (unchanged, _) = super::super::support::minimize_case(
            &case,
            &wrong,
            |candidate: &Case| candidate.reductions(),
            predicate,
        );
        assert_eq!(
            serde_json::to_value(&unchanged).unwrap(),
            serde_json::to_value(&case).unwrap()
        );
        // Removing the fragmented read leaves no prerequisite for the failure.
        let unfragmented = Case {
            ops: vec![Op::Decode {
                bytes: encode_model(&Value::Exit(0)).unwrap(),
                chunk: 1,
            }],
        };
        assert!(predicate(&unfragmented).is_none());
        eprintln!(
            "frame oracle-negative: one fragmented read duplicated; reduced to {} operation(s)",
            minimal.ops.len()
        );
    }

    #[test]
    fn fuzz_ir_malformed_tail_preserves_prefix_and_reduction_prerequisites() {
        for tail in [vec![255, 0, 0, 0, 0], vec![5, 0, 0, 0, 4, b'x']] {
            let mut bytes = model_encode_all(&[
                Value::Stdout(b"prefix".to_vec()),
                Value::Stderr(b"second".to_vec()),
            ])
            .unwrap();
            bytes.extend(tail);
            let case = Case {
                ops: vec![
                    Op::DecodeAll { bytes, chunk: 1 },
                    Op::DecodeAll {
                        bytes: vec![255, 0, 0, 0, 0],
                        chunk: 1,
                    },
                ],
            };
            let observation = case.run().unwrap();
            for mutation in 0..3 {
                let mut corrupted = observation.clone();
                let StepObs::DecodeAll { frames, error, eof } = &mut corrupted.steps[0] else {
                    unreachable!()
                };
                assert!(*error && !*eof);
                match mutation {
                    0 => {
                        frames.remove(0);
                    }
                    1 => frames.insert(0, frames[0].clone()),
                    _ => frames[0] = Value::Ping,
                }
                assert_eq!(
                    check(&case, &corrupted).unwrap_err().invariant,
                    "switchboard.partial-read"
                );
            }
            let failure = Failure::new("switchboard.partial-read", "missing prefix");
            let predicate = |candidate: &Case| {
                let mut observed = candidate.observe().ok()?;
                for step in &mut observed.steps {
                    if let StepObs::DecodeAll { frames, .. } = step
                        && !frames.is_empty()
                    {
                        frames.remove(0);
                    }
                }
                check(candidate, &observed).err()
            };
            let (minimal, attempts) = super::super::support::minimize_case(
                &case,
                &failure,
                |candidate: &Case| candidate.reductions(),
                predicate,
            );
            assert!(attempts > 0);
            assert!(minimal.ops.iter().any(has_damaged_tail));
            assert_eq!(predicate(&minimal).unwrap().invariant, failure.invariant);
            assert!(
                minimal
                    .reductions()
                    .iter()
                    .all(|candidate| candidate.ops.iter().any(has_damaged_tail))
            );
            let prefix_only = Case {
                ops: vec![Op::DecodeAll {
                    bytes: encode_model(&Value::Ping).unwrap(),
                    chunk: 1,
                }],
            };
            assert!(!prefix_only.ops.iter().any(has_damaged_tail));
        }
    }

    #[test]
    fn fuzz_ir_frame_model_rejects_oversized_and_truncated_wire() {
        let mut bytes = vec![5, 0, 0, 0, 4];
        bytes.extend_from_slice(b"abc");
        assert!(decode_model(&bytes).is_err());
        let oversized = [5, 0, 0, 0x40, 0x01];
        assert!(decode_model(&oversized).is_err());
        assert!(encode_model(&Value::Stdin(vec![0; MAX_DATA + 1])).is_err());
    }

    #[test]
    fn fuzz_ir_v2_frames_round_trip_and_reject_malformed_fields() {
        let values = vec![
            Value::Features,
            Value::FeaturesReply {
                protocol: 0,
                features: u64::MAX,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: Some("printf %s \"$HOME; é\"".into()),
                terminal: true,
                rows: 40,
                cols: 100,
                env: vec![("LANG".into(), "C".into()), ("EMPTY".into(), String::new())],
                cwd: Some("/tmp/one file".into()),
                connect_timeout_ms: u32::MAX,
                connection_attempts: u16::MAX,
                family: ModelFamily::Inet6,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: None,
                terminal: false,
                rows: 0,
                cols: 0,
                env: Vec::new(),
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: Some(String::new()),
                terminal: false,
                rows: 0,
                cols: 0,
                env: Vec::new(),
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 1,
                family: ModelFamily::Inet,
            },
            Value::Keepalive,
            Value::KeepaliveAck,
        ];
        for value in &values {
            let bytes = encode_model(value).unwrap();
            assert_eq!(
                decode_model(&bytes).unwrap(),
                (Some(value.clone()), bytes.len())
            );
        }
        let case = Case {
            ops: vec![Op::RoundTrip {
                frames: values,
                chunk: 1,
            }],
        };
        case.run().unwrap();

        let malformed = [
            v2_probe("m", 0, &[]),
            v2_probe("m", 8, &[0, 0]),
            v2_probe("m", 2, &[0, 0, 0, 80, 0, 0, 0, 0, 0, 0, 0, 0]),
            v2_probe("m", 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]),
            v2_probe("m", 0, &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9]),
            v2_probe(
                "m",
                0,
                &[
                    0, 1, 0, 3, b'N', b'A', b'=', 0, 1, b'v', 0, 0, 0, 0, 0, 0, 0,
                ],
            ),
            vec![34, 0, 0, 0, 1, 0],
            vec![35, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            vec![37, 0, 0, 0, 1, 0],
            vec![38, 0, 0, 0, 1, 0],
        ];
        for bytes in malformed {
            assert!(decode_model(&bytes).is_err(), "accepted {bytes:?}");
        }

        let invalid = [
            Value::ShellOpenV2 {
                target: String::new(),
                command: None,
                terminal: false,
                rows: 0,
                cols: 0,
                env: Vec::new(),
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: None,
                terminal: true,
                rows: 0,
                cols: 80,
                env: Vec::new(),
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: Some("bad\0command".into()),
                terminal: false,
                rows: 0,
                cols: 0,
                env: Vec::new(),
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: None,
                terminal: false,
                rows: 0,
                cols: 0,
                env: vec![("A=B".into(), "v".into())],
                cwd: None,
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
            Value::ShellOpenV2 {
                target: "member".into(),
                command: None,
                terminal: false,
                rows: 0,
                cols: 0,
                env: Vec::new(),
                cwd: Some(String::new()),
                connect_timeout_ms: 0,
                connection_attempts: 0,
                family: ModelFamily::Any,
            },
        ];
        for value in invalid {
            assert!(encode_model(&value).is_err(), "accepted {value:?}");
        }
        for seed in seeds() {
            seed.validate().unwrap();
        }
    }
}
