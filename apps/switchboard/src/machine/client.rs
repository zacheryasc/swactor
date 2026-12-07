use std::time::{Duration, Instant};

use iroh::endpoint::{
    ConnectError, ConnectingError, Connection, ConnectionError, Endpoint, RecvStream, SendStream,
};
use iroh::{EndpointAddr, PublicKey};
use swactor_engine::EngineHandle;

use super::wire::{
    self, Code, ExecEvent, ExecKey, Failure, Key, Operation, Outcome, Page, Section,
};
use super::{BUSY, CLOSE_TIMEOUT, DENIED, MAX_BUDGET, UNSUPPORTED, expect_fin, failure};

/// The endpoint must possess the operator identity. The caller supplies the
/// selected full node ID (and optional address hints), not a display name.
#[derive(Clone)]
pub struct Client {
    endpoint: Endpoint,
    clock: EngineHandle,
}

pub enum Call {
    Response(Outcome),
    Exec(Exec),
}

impl Client {
    pub fn new(
        endpoint: Endpoint,
        operator: PublicKey,
        clock: EngineHandle,
    ) -> Result<Self, Failure> {
        if endpoint.id() != operator {
            return Err(failure(
                Code::Unauthorized,
                "pinned operator endpoint required",
            ));
        }
        Ok(Self { endpoint, clock })
    }

    pub async fn call(
        &self,
        target: EndpointAddr,
        operation: Operation,
        budget: Duration,
    ) -> Result<Call, Failure> {
        let budget = budget.min(MAX_BUDGET);
        if budget.is_zero() {
            return Err(deadline_failure(false));
        }
        let started = self.clock.now().to_instant();
        let peer = target.id;
        let key = Key {
            member: *peer.as_bytes(),
            request: rand::random(),
        };
        let mut submitted = false;
        let result = self
            .clock
            .timeout(
                budget,
                self.exchange(target, key, operation, started + budget, &mut submitted),
            )
            .await;
        result.unwrap_or_else(|_| Err(deadline_failure(submitted)))
    }

    async fn exchange(
        &self,
        target: EndpointAddr,
        key: Key,
        operation: Operation,
        deadline: Instant,
        submitted: &mut bool,
    ) -> Result<Call, Failure> {
        let peer = target.id;
        let connection = self
            .endpoint
            .connect(target, wire::ALPN)
            .await
            .map_err(connect_error)?;
        let connection = Session(connection);
        if connection.0.remote_id() != peer || connection.0.alpn() != wire::ALPN {
            return Err(failure(
                Code::Unavailable,
                "machine transport peer mismatch",
            ));
        }
        let (send, mut recv) = connection
            .0
            .open_bi()
            .await
            .map_err(|error| connection_failure(&error))?;
        let mut send = RequestStream {
            stream: send,
            finished: false,
        };
        let remaining = deadline.saturating_duration_since(self.clock.now().to_instant());
        let remaining_ms = remaining.as_millis() as u32;
        if remaining_ms == 0 {
            return Err(deadline_failure(false));
        }
        let expectation = Expect::from(&operation);
        let request = wire::Request {
            key,
            remaining_ms,
            operation,
        };
        // The member requires request FIN before it dispatches. Until we ask
        // QUIC to send FIN, the operation cannot have reached the service.
        wire::write_request(&mut send.stream, &request)
            .await
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::InvalidInput {
                    failure(Code::TooLarge, error.to_string())
                } else {
                    stream_failure(&connection.0, false, error)
                }
            })?;
        *submitted = expectation.mutates();
        send.stream
            .finish()
            .map_err(|error| stream_failure(&connection.0, *submitted, error))?;
        send.finished = true;
        drop(send);
        let response = wire::read_response(&mut recv)
            .await
            .map_err(|error| stream_failure(&connection.0, *submitted, error))?;
        if response.key != key || !expectation.matches(&response.result) {
            return Err(lost(
                *submitted,
                "machine reply does not match the selected peer or request",
            ));
        }
        if let Outcome::Exec {
            id,
            epoch,
            sequence,
        } = response.result
        {
            return Ok(Call::Exec(Exec {
                connection,
                recv,
                key: ExecKey {
                    request: key,
                    id,
                    epoch,
                    sequence,
                },
                clock: self.clock.clone(),
                done: false,
            }));
        }
        expect_fin(&mut recv)
            .await
            .map_err(|error| stream_failure(&connection.0, *submitted, error))?;
        match response.result {
            Outcome::Error(error) => Err(error),
            result => Ok(Call::Response(result)),
        }
    }
}

#[derive(Clone, Copy)]
enum Expect {
    Resources(Option<wire::Revision>, Section),
    Refresh,
    Offer,
    Create,
    Instance(wire::Id),
    Terminate(wire::Id),
    Exec(wire::Id),
}

impl From<&Operation> for Expect {
    fn from(op: &Operation) -> Self {
        match *op {
            Operation::Resources { at, section } => Self::Resources(at, section),
            Operation::Refresh => Self::Refresh,
            Operation::Offer { .. } => Self::Offer,
            Operation::Create { .. } => Self::Create,
            Operation::Instance { id } => Self::Instance(id),
            Operation::Terminate { id } => Self::Terminate(id),
            Operation::Exec { id, .. } => Self::Exec(id),
        }
    }
}

impl Expect {
    fn mutates(self) -> bool {
        !matches!(self, Self::Resources(..) | Self::Instance(_))
    }

    fn matches(self, result: &Outcome) -> bool {
        match (self, result) {
            (_, Outcome::Error(_)) => true,
            (Self::Resources(at, section), Outcome::Resources(page)) => {
                page.section == section
                    && at.is_none_or(|at| at == page.revision)
                    && page_matches(section, &page.page)
            }
            (Self::Refresh, Outcome::Refreshed)
            | (Self::Offer, Outcome::Offer { .. })
            | (Self::Create, Outcome::Created { .. }) => true,
            (Self::Instance(id), Outcome::Instance(instance)) => {
                instance.id == id
                    && instance.revision.is_some_and(|revision| {
                        instance.snapshot_seq == Some(revision.snapshot_seq)
                    })
            }
            (
                Self::Terminate(id),
                Outcome::Terminated {
                    id: observed,
                    phase,
                },
            ) => {
                id == *observed
                    && matches!(phase, wire::Phase::ShuttingDown | wire::Phase::Terminated)
            }
            (
                Self::Exec(id),
                Outcome::Exec {
                    id: observed,
                    epoch,
                    sequence,
                },
            ) => id == *observed && *epoch > 0 && *sequence > 0,
            _ => false,
        }
    }
}

fn page_matches(section: Section, page: &Page) -> bool {
    fn advances(offset: u32, len: usize, next: Option<u32>) -> bool {
        next.is_none_or(|next| {
            len != 0
                && u32::try_from(len)
                    .ok()
                    .and_then(|len| offset.checked_add(len))
                    == Some(next)
        })
    }
    match (section, page) {
        (Section::Summary, Page::Summary(_)) => true,
        (Section::Topology { offset }, Page::Topology { cores, next }) => {
            advances(offset, cores.len(), *next)
        }
        (Section::Offered { offset }, Page::Offered { cores, next }) => {
            advances(offset, cores.len(), *next)
        }
        (Section::Held { after }, Page::Held { instance, next }) => {
            instance.as_ref().is_none_or(|row| {
                after.is_none_or(|after| row.id > after) && row.phase != wire::Phase::Terminated
            }) && next.is_none_or(|next| instance.as_ref().is_some_and(|row| next == row.id))
        }
        _ => false,
    }
}

/// A single accepted Exec. Dropping it closes only its dedicated connection.
/// A terminal event is exposed only after the peer's stream FIN is observed.
pub struct Exec {
    connection: Session,
    recv: RecvStream,
    key: ExecKey,
    clock: EngineHandle,
    done: bool,
}

impl Exec {
    pub fn key(&self) -> ExecKey {
        self.key
    }

    pub async fn next(&mut self) -> Result<Option<ExecEvent>, Failure> {
        if self.done {
            return Ok(None);
        }
        let result = self.read().await;
        if !matches!(result, Ok(ExecEvent::Stdout(_) | ExecEvent::Stderr(_))) {
            self.done = true;
            self.connection.0.close(0u32.into(), b"machine Exec ended");
        }
        result.map(Some)
    }

    async fn read(&mut self) -> Result<ExecEvent, Failure> {
        let frame = wire::read_exec(&mut self.recv)
            .await
            .map_err(|error| lost(true, error.to_string()))?;
        if frame.key != self.key {
            return Err(lost(true, "machine Exec stream identity mismatch"));
        }
        if matches!(&frame.event, ExecEvent::Terminal(_)) {
            self.clock
                .timeout(CLOSE_TIMEOUT, expect_fin(&mut self.recv))
                .await
                .map_err(|_| lost(true, "machine Exec ended without FIN"))?
                .map_err(|error| lost(true, error.to_string()))?;
        }
        Ok(frame.event)
    }
}

struct Session(Connection);

impl Drop for Session {
    fn drop(&mut self) {
        self.0.close(0u32.into(), b"machine call ended");
    }
}

struct RequestStream {
    stream: SendStream,
    finished: bool,
}

impl Drop for RequestStream {
    fn drop(&mut self) {
        // The underlying stream would otherwise finish implicitly on drop.
        if !self.finished {
            let _ = self.stream.reset(0u32.into());
        }
    }
}

fn deadline_failure(submitted: bool) -> Failure {
    failure(
        if submitted {
            Code::Unknown
        } else {
            Code::Deadline
        },
        "machine request deadline elapsed",
    )
}

fn lost(submitted: bool, detail: impl Into<String>) -> Failure {
    failure(
        if submitted {
            Code::Unknown
        } else {
            Code::Unavailable
        },
        detail,
    )
}

fn explicit_close(error: &ConnectionError) -> Option<Failure> {
    match error {
        ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == u64::from(DENIED) =>
        {
            Some(failure(
                Code::Unauthorized,
                "pinned operator endpoint required",
            ))
        }
        // The shared driver rejects an unknown operator before machine dispatch.
        ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == 0 && close.reason.as_ref() == b"unauthorized" =>
        {
            Some(failure(
                Code::Unauthorized,
                "member transport denied the operator identity",
            ))
        }
        ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == u64::from(BUSY) =>
        {
            Some(failure(Code::Busy, "machine transport admission full"))
        }
        ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == u64::from(UNSUPPORTED) =>
        {
            Some(failure(
                Code::Unsupported,
                "peer does not support the machine protocol version",
            ))
        }
        _ => None,
    }
}

fn stream_failure(
    connection: &Connection,
    submitted: bool,
    error: impl std::fmt::Display,
) -> Failure {
    connection
        .close_reason()
        .as_ref()
        .and_then(explicit_close)
        .unwrap_or_else(|| lost(submitted, error.to_string()))
}

fn connection_failure(error: &ConnectionError) -> Failure {
    // TLS fatal alert no_application_protocol (120), in QUIC's CRYPTO_ERROR space.
    const NO_APPLICATION_PROTOCOL: u64 = 0x100 + 120;
    let transport_code = match error {
        ConnectionError::TransportError(error) => Some(u64::from(error.code)),
        ConnectionError::ConnectionClosed(close) => Some(u64::from(close.error_code)),
        _ => None,
    };
    if transport_code == Some(NO_APPLICATION_PROTOCOL) {
        return failure(
            Code::Unsupported,
            "peer does not support the machine protocol",
        );
    }
    explicit_close(error).unwrap_or_else(|| lost(false, error.to_string()))
}

fn connect_error(error: ConnectError) -> Failure {
    match &error {
        ConnectError::Connection { source, .. }
        | ConnectError::Connecting {
            source: ConnectingError::ConnectionError { source, .. },
            ..
        } => connection_failure(source),
        _ => lost(false, error.to_string()),
    }
}
