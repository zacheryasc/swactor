use std::io;

use axum::body::{Body, Bytes};
use futures_util::stream::unfold;

use super::{
    Api, Arc, Call, HttpResult, Lane, Path, Request, State, StatusCode, dto, header, unexpected,
};
use axum::response::IntoResponse as _;
use serde::Serialize;

use crate::machine::wire::{EXEC_MAX, ExecEnd, ExecEvent};

const CONTENT_TYPE: &str = "application/vnd.swactor.machine-exec.v1";

pub(super) async fn run(
    State(api): State<Arc<Api>>,
    Path((node, id)): Path<(String, String)>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Exec)?;
    let id = call.validate(dto::instance_id(&id))?;
    let body: dto::ExecRequest = call.bounded_body(request, EXEC_MAX).await?;
    let operation = call.validate(body.operation(id))?;
    let Call::Exec(exec) = call.exchange(operation).await? else {
        return Err(unexpected(call.node));
    };

    // The body owns both the member session and its HTTP admission slot. There
    // is no producer task, unbounded queue, or output read ahead of body demand.
    let stream = unfold(
        (Some(exec), None, call.permit),
        |(mut exec, pending, permit)| async move {
            if let Some(bytes) = pending {
                return Some((Ok(bytes), (exec, None, permit)));
            }
            let (tag, bytes) = match exec.as_mut()?.next().await {
                Ok(Some(ExecEvent::Stdout(bytes))) => (1, Bytes::from(bytes)),
                Ok(Some(ExecEvent::Stderr(bytes))) => (2, Bytes::from(bytes)),
                Ok(Some(ExecEvent::Terminal(end))) => {
                    exec = None;
                    match serde_json::to_vec(&Terminal::from(end)) {
                        Ok(bytes) => (3, Bytes::from(bytes)),
                        Err(error) => {
                            return Some((Err(io::Error::other(error)), (exec, None, permit)));
                        }
                    }
                }
                _ => {
                    // A missing or unconfirmed terminal aborts the HTTP body. It
                    // cannot look like a normal guest exit or a normal body EOF.
                    let error = io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "incomplete machine Exec stream",
                    );
                    return Some((Err(error), (None, None, permit)));
                }
            };
            // u32 BE body length (including tag), u8 tag, opaque bytes. Keep the
            // payload in its receive allocation; HTTP chunks are not frame boundaries.
            let mut prefix = [0; 5];
            prefix[..4].copy_from_slice(&(bytes.len() as u32 + 1).to_be_bytes());
            prefix[4] = tag;
            let pending = (!bytes.is_empty()).then_some(bytes);
            Some((Ok(Bytes::from_owner(prefix)), (exec, pending, permit)))
        },
    );
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, CONTENT_TYPE),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Terminal {
    Exited { code: i32 },
    Signaled { number: u8, core_dumped: bool },
    Failed,
    Cancelled,
    IncompleteOutput { limit_ms: String },
    InitLost,
}

impl From<ExecEnd> for Terminal {
    fn from(result: ExecEnd) -> Self {
        match result {
            ExecEnd::Exited(code) => Self::Exited { code },
            ExecEnd::Signaled {
                number,
                core_dumped,
            } => Self::Signaled {
                number,
                core_dumped,
            },
            ExecEnd::Failed(_) => Self::Failed,
            ExecEnd::Cancelled => Self::Cancelled,
            ExecEnd::IncompleteOutput { limit_ms } => Self::IncompleteOutput {
                limit_ms: limit_ms.to_string(),
            },
            ExecEnd::InitLost(_) => Self::InitLost,
        }
    }
}
