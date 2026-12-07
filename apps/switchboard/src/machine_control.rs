//! Operator dashboard control. The local session and the member's authenticated
//! operator check are independent authorities.

use std::error::Error as _;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::to_bytes;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use dashboard::{DashboardPlugin, PluginPage};
use iroh::{EndpointAddr, PublicKey, RelayUrl};
use serde::{Deserialize, Serialize};
use swactor_engine::EngineHandle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::browser_auth::BrowserAuth;
use crate::machine::wire::{Code, Failure, Operation, Outcome};
use crate::machine::{Call, Client};

mod dto;
mod exec;

const CONTROL_BYTES: usize = 64 * 1024;
const CALL_BUDGET: Duration = Duration::from_secs(5);

type HttpResult<T = Response> = Result<T, HttpError>;

pub fn routes(
    auth: BrowserAuth,
    client: Option<Client>,
    clock: EngineHandle,
    relay: Option<RelayUrl>,
) -> Router {
    Router::new()
        .route(
            "/api/switchboard/machine/members/{node}/resources",
            get(resources).post(refresh),
        )
        .route("/api/switchboard/machine/members/{node}/offer", put(offer))
        .route(
            "/api/switchboard/machine/members/{node}/instances",
            post(create),
        )
        .route(
            "/api/switchboard/machine/members/{node}/instances/{id}",
            get(instance),
        )
        .route(
            "/api/switchboard/machine/members/{node}/instances/{id}/terminate",
            post(terminate),
        )
        .route(
            "/api/switchboard/machine/members/{node}/instances/{id}/exec",
            post(exec::run),
        )
        .with_state(Arc::new(Api {
            auth,
            client,
            clock,
            relay,
            inspect: Arc::new(Semaphore::new(8)),
            mutate: Arc::new(Semaphore::new(8)),
            cleanup: Arc::new(Semaphore::new(4)),
            exec: Arc::new(Semaphore::new(8)),
        }))
}

/// Register the operator's Resources page with the same session as machine control.
pub fn resources_plugin(
    auth: BrowserAuth,
    members: impl Fn() -> Vec<(Option<String>, PublicKey)> + Send + Sync + 'static,
) -> DashboardPlugin {
    let routes = Router::new()
        .route(
            "/switchboard/resources.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("resources_page.js"),
                )
            }),
        )
        .route(
            "/switchboard/resources-exec.mjs",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("resources_exec.mjs"),
                )
            }),
        )
        .route("/api/switchboard/machine/members", get(pinned_members::<_>))
        .with_state((auth, Arc::new(members)));
    DashboardPlugin::new(routes).with_page(PluginPage::new(
        "switchboard-resources",
        "Resources",
        "/view/switchboard/resources",
        include_str!("resources_page.html"),
    ))
}

async fn pinned_members<F>(
    State((auth, members)): State<(BrowserAuth, Arc<F>)>,
    headers: HeaderMap,
) -> HttpResult
where
    F: Fn() -> Vec<(Option<String>, PublicKey)> + Send + Sync + 'static,
{
    auth.authorize_request(&headers, false)
        .map_err(auth_error)?;
    #[derive(Serialize)]
    struct Member {
        node: dto::NodeText,
        name: Option<String>,
    }
    #[derive(Serialize)]
    struct Inventory {
        members: Vec<Member>,
    }
    json(
        StatusCode::OK,
        Inventory {
            members: members()
                .into_iter()
                .map(|(name, node)| Member {
                    node: dto::NodeText(node),
                    name,
                })
                .collect(),
        },
    )
}

fn auth_error((status, detail): (StatusCode, &'static str)) -> HttpError {
    HttpError::new(
        status,
        if status == StatusCode::UNAUTHORIZED {
            "unauthorized"
        } else {
            "forbidden"
        },
        detail,
    )
}

struct Api {
    auth: BrowserAuth,
    client: Option<Client>,
    clock: EngineHandle,
    relay: Option<RelayUrl>,
    inspect: Arc<Semaphore>,
    mutate: Arc<Semaphore>,
    cleanup: Arc<Semaphore>,
    exec: Arc<Semaphore>,
}

#[derive(Clone, Copy)]
enum Lane {
    Inspect,
    Mutate,
    Cleanup,
    Exec,
}

struct Invocation<'a> {
    api: &'a Api,
    client: &'a Client,
    node: PublicKey,
    deadline: Instant,
    permit: OwnedSemaphorePermit,
}

impl Api {
    fn admit(&self, headers: &HeaderMap, node: &str, lane: Lane) -> HttpResult<Invocation<'_>> {
        self.auth
            .authorize_request(headers, !matches!(lane, Lane::Inspect))
            .map_err(auth_error)?;
        let node = dto::node(node)?;
        let client = self.client.as_ref().ok_or(HttpError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "operator dashboard required",
        ))?;
        let slots = match lane {
            Lane::Inspect => &self.inspect,
            Lane::Mutate => &self.mutate,
            Lane::Cleanup => &self.cleanup,
            Lane::Exec => &self.exec,
        };
        let permit = Arc::clone(slots).try_acquire_owned().map_err(|_| {
            HttpError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "busy",
                "operator control lane is full",
            )
            .at(node)
        })?;
        Ok(Invocation {
            api: self,
            client,
            node,
            deadline: self.clock.now().to_instant() + CALL_BUDGET,
            permit,
        })
    }
}

impl Invocation<'_> {
    fn remaining(&self) -> Duration {
        self.deadline
            .saturating_duration_since(self.api.clock.now().to_instant())
    }

    fn validate<T>(&self, parsed: Result<T, &'static str>) -> HttpResult<T> {
        parsed.map_err(|detail| HttpError::invalid(detail).at(self.node))
    }

    async fn body<T: for<'de> Deserialize<'de>>(&self, request: Request) -> HttpResult<T> {
        self.bounded_body(request, CONTROL_BYTES).await
    }

    async fn bounded_body<T: for<'de> Deserialize<'de>>(
        &self,
        request: Request,
        limit: usize,
    ) -> HttpResult<T> {
        let all_types = request.headers().get_all(header::CONTENT_TYPE);
        let mut types = all_types.iter();
        let media = types
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next());
        if !media.is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
            || types.next().is_some()
        {
            return Err(HttpError::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "content_type",
                "application/json required",
            )
            .at(self.node));
        }
        if request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|len| len > limit as u64)
        {
            return Err(HttpError::too_large().at(self.node));
        }
        let remaining = self.remaining();
        if remaining.is_zero() {
            return Err(HttpError::deadline().at(self.node));
        }
        let bytes = self
            .api
            .clock
            .timeout(remaining, to_bytes(request.into_body(), limit))
            .await
            .map_err(|_| HttpError::deadline().at(self.node))?
            .map_err(|error| {
                if error
                    .source()
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
                {
                    HttpError::too_large().at(self.node)
                } else {
                    HttpError::invalid("cannot read JSON request body").at(self.node)
                }
            })?;
        serde_json::from_slice(&bytes)
            .map_err(|_| HttpError::invalid("invalid JSON request fields").at(self.node))
    }

    async fn call(&self, operation: Operation) -> HttpResult<Outcome> {
        match self.exchange(operation).await? {
            Call::Response(outcome) => Ok(outcome),
            Call::Exec(_) => Err(unexpected(self.node)),
        }
    }

    async fn exchange(&self, operation: Operation) -> HttpResult<Call> {
        let mut target = EndpointAddr::new(self.node);
        if let Some(relay) = &self.api.relay {
            target = target.with_relay_url(relay.clone());
        }
        self.client
            .call(target, operation, self.remaining())
            .await
            .map_err(|error| HttpError::remote(error).at(self.node))
    }
}

async fn resources(
    State(api): State<Arc<Api>>,
    Path(node): Path<String>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Inspect)?;
    let Query(query) = Query::<dto::ResourcesQuery>::try_from_uri(request.uri())
        .map_err(|_| HttpError::invalid("invalid resource query").at(call.node))?;
    let operation = call.validate(query.operation(call.node))?;
    let Outcome::Resources(data) = call.call(operation).await? else {
        return Err(unexpected(call.node));
    };
    json(StatusCode::OK, dto::resources(call.node, data))
}

async fn refresh(
    State(api): State<Arc<Api>>,
    Path(node): Path<String>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Mutate)?;
    let _: dto::Empty = call.body(request).await?;
    let Outcome::Refreshed = call.call(Operation::Refresh).await? else {
        return Err(unexpected(call.node));
    };
    #[derive(Serialize)]
    struct Refreshed {
        node: String,
        refreshed: bool,
    }
    json(
        StatusCode::OK,
        Refreshed {
            node,
            refreshed: true,
        },
    )
}

async fn offer(
    State(api): State<Arc<Api>>,
    Path(node): Path<String>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Mutate)?;
    let body: dto::OfferRequest = call.body(request).await?;
    let Outcome::Offer { revision } = call.call(call.validate(body.operation())?).await? else {
        return Err(unexpected(call.node));
    };
    #[derive(Serialize)]
    struct Replaced {
        node: String,
        revision: String,
    }
    json(
        StatusCode::OK,
        Replaced {
            node,
            revision: revision.to_string(),
        },
    )
}

async fn create(
    State(api): State<Arc<Api>>,
    Path(node): Path<String>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Mutate)?;
    let body: dto::CreateRequest = call.body(request).await?;
    let operation = call.validate(body.operation())?;
    let Operation::Create { token, .. } = &operation else {
        unreachable!("Create body operation")
    };
    let token = token.clone();
    let outcome = match call.call(operation).await {
        Ok(outcome) => outcome,
        Err(mut error) => {
            if error.code == "outcome_unknown" {
                error.resolution = Some(Box::new(Resolution { node, token }));
            }
            return Err(error);
        }
    };
    let Outcome::Created { id, phase, replay } = outcome else {
        return Err(unexpected(call.node));
    };
    #[derive(Serialize)]
    struct Created<T> {
        node: String,
        id: T,
        phase: &'static str,
        replay: bool,
        token: String,
    }
    json(
        if replay {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        },
        Created {
            node,
            id: dto::id_text(id),
            phase: dto::phase(phase),
            replay,
            token,
        },
    )
}

async fn instance(
    State(api): State<Arc<Api>>,
    Path((node, id)): Path<(String, String)>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Inspect)?;
    let id = call.validate(dto::instance_id(&id))?;
    let Outcome::Instance(data) = call.call(Operation::Instance { id }).await? else {
        return Err(unexpected(call.node));
    };
    json(StatusCode::OK, dto::instance(call.node, data))
}

async fn terminate(
    State(api): State<Arc<Api>>,
    Path((node, id)): Path<(String, String)>,
    request: Request,
) -> HttpResult {
    let call = api.admit(request.headers(), &node, Lane::Cleanup)?;
    let id = call.validate(dto::instance_id(&id))?;
    let _: dto::Empty = call.body(request).await?;
    let Outcome::Terminated { phase, .. } = call.call(Operation::Terminate { id }).await? else {
        return Err(unexpected(call.node));
    };
    #[derive(Serialize)]
    struct Terminated<T> {
        node: String,
        id: T,
        phase: &'static str,
    }
    json(
        StatusCode::ACCEPTED,
        Terminated {
            node,
            id: dto::id_text(id),
            phase: dto::phase(phase),
        },
    )
}

#[derive(Serialize)]
struct HttpError {
    #[serde(skip)]
    status: StatusCode,
    code: &'static str,
    detail: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolution: Option<Box<Resolution>>,
}

#[derive(Serialize)]
struct Resolution {
    node: String,
    token: String,
}

impl HttpError {
    fn new(status: StatusCode, code: &'static str, detail: &'static str) -> Self {
        Self {
            status,
            code,
            detail,
            node: None,
            revision: None,
            resolution: None,
        }
    }

    fn at(mut self, node: PublicKey) -> Self {
        self.node = Some(node.to_string());
        self
    }

    fn invalid(detail: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid", detail)
    }
    fn deadline() -> Self {
        Self::new(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "operator request budget elapsed before submission",
        )
    }
    fn too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            "machine control message exceeds its size limit",
        )
    }

    fn remote(error: Failure) -> Self {
        use StatusCode as S;
        let (status, code, detail) = match error.code {
            Code::Unsupported => (
                S::NOT_IMPLEMENTED,
                "unsupported",
                "member does not support the machine operation",
            ),
            Code::Unauthorized => (
                S::FORBIDDEN,
                "member_unauthorized",
                "member denied the operator identity",
            ),
            Code::Invalid => (
                S::BAD_REQUEST,
                "invalid",
                "member rejected the operation parameters",
            ),
            Code::Conflict => (
                S::CONFLICT,
                "conflict",
                "operation conflicts with current member state",
            ),
            Code::NotFound => (
                S::NOT_FOUND,
                "not_found",
                "instance not found on the selected member",
            ),
            Code::Busy => (S::TOO_MANY_REQUESTS, "busy", "member machine lane is busy"),
            Code::Insufficient => (
                S::UNPROCESSABLE_ENTITY,
                "insufficient",
                "member has insufficient offered capacity",
            ),
            Code::Unready => (
                S::SERVICE_UNAVAILABLE,
                "unready",
                "member is not ready for this operation",
            ),
            Code::Unavailable => (
                S::SERVICE_UNAVAILABLE,
                "unavailable",
                "member could not complete the operation",
            ),
            Code::Deadline => return Self::deadline(),
            Code::Unknown => (
                S::GATEWAY_TIMEOUT,
                "outcome_unknown",
                "result was not confirmed by the selected member",
            ),
            Code::TooLarge => return Self::too_large(),
        };
        let mut response = Self::new(status, code, detail);
        response.revision = error.revision.map(|revision| revision.to_string());
        response
    }
}

impl From<&'static str> for HttpError {
    fn from(detail: &'static str) -> Self {
        Self::invalid(detail)
    }
}

fn unexpected(node: PublicKey) -> HttpError {
    HttpError::new(
        StatusCode::BAD_GATEWAY,
        "unavailable",
        "invalid member response",
    )
    .at(node)
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let status = self.status;
        (
            status,
            [(header::CACHE_CONTROL, "no-store")],
            axum::Json(self),
        )
            .into_response()
    }
}

fn json(status: StatusCode, value: impl Serialize) -> HttpResult {
    let mut bytes = Bounded(Vec::new());
    serde_json::to_writer(&mut bytes, &value).map_err(|error| {
        if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) {
            HttpError::too_large()
        } else {
            HttpError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "unavailable",
                "cannot encode machine response",
            )
        }
    })?;
    Ok((
        status,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        bytes.0,
    )
        .into_response())
}

struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > CONTROL_BYTES - self.0.len() {
            return Err(io::Error::from(io::ErrorKind::FileTooLarge));
        }
        let required = self.0.len() + buf.len();
        if required > self.0.capacity() {
            let capacity = (self.0.capacity() * 2).max(required).min(CONTROL_BYTES);
            self.0.reserve_exact(capacity - self.0.len());
        }
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
