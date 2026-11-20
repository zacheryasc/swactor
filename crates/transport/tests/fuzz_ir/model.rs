//! Independent reference model for the transport component IR.
//!
//! The model is replayed over a materialized observation. It never consults
//! production registries, routers, or codecs to derive an expectation.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::Failure;

use super::case::{
    Case, DuplicateKind, FixtureType, Language, MessageId, Observation, Outcome, SendFailure,
    SignatureSource, Target, Value, WireSummary, remote_address,
};

pub(crate) const REQUIRED_INVARIANTS: &[&str] = &[
    "transport.registration-atomic",
    "transport.codec-value",
    "transport.error-isolation",
    "transport.route-selection",
    "transport.local-bypass",
    "transport.receiver-lifetime",
    "transport.signature-binding",
];

pub(crate) const RFC8032_NODE_ID: [u8; 32] = [
    0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64, 0x07, 0x3a,
    0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68, 0xf7, 0x07, 0x51, 0x1a,
];

pub(crate) const RFC8032_SIGNATURE: [u8; 64] = [
    0xe5, 0x56, 0x43, 0x00, 0xc3, 0x60, 0xac, 0x72, 0x90, 0x86, 0xe2, 0xcc, 0x80, 0x6e, 0x82, 0x8a,
    0x84, 0x87, 0x7f, 0x1e, 0xb8, 0xe5, 0xd9, 0x74, 0xd8, 0x73, 0xe0, 0x65, 0x22, 0x49, 0x01, 0x55,
    0x5f, 0xb8, 0x82, 0x15, 0x90, 0xa3, 0x3b, 0xac, 0xc6, 0x1e, 0x39, 0x70, 0x1c, 0xf9, 0xb4, 0x6b,
    0xd2, 0x5b, 0xf5, 0xf0, 0x59, 0x5b, 0xbe, 0x24, 0x65, 0x51, 0x41, 0x43, 0x8e, 0x7a, 0x10, 0x0b,
];

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct Coverage {
    pub(crate) completed: BTreeSet<String>,
    pub(crate) failed: BTreeSet<String>,
}

impl Coverage {
    pub(crate) fn mark(&mut self, invariant: &str) {
        self.completed.insert(invariant.to_owned());
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.completed.extend(other.completed.iter().cloned());
        self.failed.extend(other.failed.iter().cloned());
    }
}

#[derive(Default)]
struct RegistryModel {
    encoders: BTreeSet<FixtureType>,
    decoders: BTreeMap<String, FixtureType>,
}

#[derive(Default)]
struct RoutingModel {
    transports: BTreeSet<u8>,
    receivers: BTreeSet<u8>,
    routes: BTreeMap<Target, u8>,
    local_actors: BTreeSet<u8>,
    local_pending: BTreeMap<u8, usize>,
    local_processed: BTreeMap<u8, usize>,
    queues: BTreeMap<u8, VecDeque<WireSummary>>,
    local_bypass_transport: Option<u8>,
}

#[derive(Default)]
struct CryptoModel {
    node_ids: BTreeMap<u8, [u8; 32]>,
    signed: BTreeSet<(u8, MessageId)>,
}

struct ReplayState<'a> {
    registry: &'a mut RegistryModel,
    routing: &'a mut RoutingModel,
    crypto: &'a mut CryptoModel,
    composed: &'a mut bool,
    pending_registration_atomic: &'a mut bool,
    pending_error_isolation: &'a mut bool,
    coverage: &'a mut Coverage,
}

pub(crate) fn replay(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    if observation.steps.len() != case.instructions.len() {
        return Err(harness_failure(format!(
            "observation has {} steps for {} instructions",
            observation.steps.len(),
            case.instructions.len()
        )));
    }
    let mut registry = RegistryModel::default();
    let mut routing = RoutingModel::default();
    let mut crypto = CryptoModel::default();
    let mut coverage = Coverage::default();
    let mut pending_registration_atomic = false;
    let mut pending_error_isolation = false;
    let mut composed = false;

    let mut state = ReplayState {
        registry: &mut registry,
        routing: &mut routing,
        crypto: &mut crypto,
        composed: &mut composed,
        pending_registration_atomic: &mut pending_registration_atomic,
        pending_error_isolation: &mut pending_error_isolation,
        coverage: &mut coverage,
    };

    for (instruction, step) in case.instructions.iter().zip(&observation.steps) {
        if instruction.id != step.id {
            return Err(harness_failure(format!(
                "observation step id {} does not match instruction id {}",
                step.id, instruction.id
            )));
        }
        check_step(
            case.language,
            instruction,
            &step.outcome,
            observation,
            &mut state,
        )
        .map_err(|failure| failure.with_operation(format!("instruction {}", instruction.id)))?;
    }

    if case.language == Language::Routing && !composed {
        return Err(harness_failure(
            "routing program never observed a successful component composition".to_owned(),
        ));
    }
    Ok(coverage)
}

fn check_step(
    language: Language,
    instruction: &super::case::Instruction,
    actual: &Outcome,
    observation: &Observation,
    state: &mut ReplayState<'_>,
) -> Result<(), Failure> {
    let registry = &mut *state.registry;
    let routing = &mut *state.routing;
    let crypto = &mut *state.crypto;
    let composed = &mut *state.composed;
    let pending_registration_atomic = &mut *state.pending_registration_atomic;
    let pending_error_isolation = &mut *state.pending_error_isolation;
    let coverage = &mut *state.coverage;
    use super::case::Op::*;

    match &instruction.op {
        RegisterSymmetric { fixture } => {
            let expected = if registry.encoders.contains(fixture) {
                Some(DuplicateKind::Encoder)
            } else {
                match fixture.canonical_tag() {
                    Some(tag) if registry.decoders.contains_key(tag) => {
                        Some(DuplicateKind::Decoder)
                    }
                    _ => None,
                }
            };
            match (expected.clone(), actual) {
                (
                    Some(duplicate),
                    Outcome::RegistrationRejected {
                        duplicate: observed,
                    },
                ) if duplicate == *observed => {
                    *pending_registration_atomic = true;
                    *pending_error_isolation = true;
                }
                (None, Outcome::Registered) => {
                    registry.encoders.insert(*fixture);
                    if let Some(tag) = fixture.canonical_tag() {
                        registry.decoders.insert(tag.to_owned(), *fixture);
                    }
                }
                _ => {
                    return Err(mismatch(
                        "transport.registration-atomic",
                        "failed registration did not preserve both registry maps",
                        format!("expected duplicate {expected:?}, observed {actual:?}"),
                    ));
                }
            }
        }
        RegisterEncoder { fixture } => {
            let duplicate = registry.encoders.contains(fixture);
            match (duplicate, actual) {
                (
                    true,
                    Outcome::RegistrationRejected {
                        duplicate: DuplicateKind::Encoder,
                    },
                ) => {
                    *pending_registration_atomic = true;
                    *pending_error_isolation = true;
                }
                (false, Outcome::Registered) => {
                    registry.encoders.insert(*fixture);
                }
                _ => {
                    return Err(mismatch(
                        "transport.registration-atomic",
                        "encoder registration did not match the model",
                        format!("duplicate={duplicate}, observed {actual:?}"),
                    ));
                }
            }
        }
        RegisterDecoder { tag, fixture } => {
            let duplicate = registry.decoders.contains_key(tag.as_str());
            match (duplicate, actual) {
                (
                    true,
                    Outcome::RegistrationRejected {
                        duplicate: DuplicateKind::Decoder,
                    },
                ) => {
                    *pending_registration_atomic = true;
                    *pending_error_isolation = true;
                }
                (false, Outcome::Registered) => {
                    registry.decoders.insert(tag.as_str().to_owned(), *fixture);
                }
                _ => {
                    return Err(mismatch(
                        "transport.registration-atomic",
                        "decoder registration did not match the model",
                        format!("duplicate={duplicate}, observed {actual:?}"),
                    ));
                }
            }
        }
        Encode { value } => {
            let expected = expected_encode(registry, value);
            match (expected.clone(), actual) {
                (
                    Some((tag, bytes)),
                    Outcome::Encoded {
                        type_tag,
                        bytes: observed,
                    },
                ) if tag == *type_tag && bytes == *observed => {
                    coverage.mark("transport.codec-value");
                    mark_after_existing_success(
                        pending_registration_atomic,
                        pending_error_isolation,
                        coverage,
                    );
                }
                (None, Outcome::EncodeRejected) => {
                    *pending_error_isolation = true;
                }
                _ => {
                    return Err(mismatch(
                        "transport.codec-value",
                        "encoded wire value did not match the independent fixture format",
                        format!("expected {expected:?}, observed {actual:?}"),
                    ));
                }
            }
        }
        EncodeWrongBox { declared, value } => {
            let expected = if declared == &value.fixture_type() {
                expected_encode(registry, value)
            } else {
                None
            };
            match (expected.clone(), actual) {
                (
                    Some((tag, bytes)),
                    Outcome::Encoded {
                        type_tag,
                        bytes: observed,
                    },
                ) if tag == *type_tag && bytes == *observed => {
                    *pending_error_isolation = false;
                }
                (None, Outcome::EncodeRejected) => {
                    *pending_error_isolation = true;
                }
                _ => {
                    return Err(mismatch(
                        "transport.error-isolation",
                        "wrong boxed type did not reject at the dynamic encode boundary",
                        format!("expected {expected:?}, observed {actual:?}"),
                    ));
                }
            }
        }
        Decode { tag, bytes } => {
            let expected = registry
                .decoders
                .get(tag.as_str())
                .and_then(|fixture| parse(*fixture, bytes));
            let known = registry.decoders.contains_key(tag.as_str());
            match (expected.clone(), known, actual) {
                (Some(value), _, Outcome::Decoded { value: observed }) if value == *observed => {
                    coverage.mark("transport.codec-value");
                    mark_after_existing_success(
                        pending_registration_atomic,
                        pending_error_isolation,
                        coverage,
                    );
                }
                (None, _, Outcome::DecodeRejected) => {
                    *pending_error_isolation = true;
                }
                _ => {
                    return Err(mismatch(
                        "transport.codec-value",
                        "decoded value did not match the independent fixture format",
                        format!("expected {expected:?} (known tag {known}), observed {actual:?}"),
                    ));
                }
            }
        }
        Compose => {
            if *composed || !matches!(actual, Outcome::Composed) {
                return Err(mismatch(
                    "transport.registration-atomic",
                    "routing composition did not follow the materialized program",
                    format!("composed={composed}, observed {actual:?}"),
                ));
            }
            *composed = true;
        }
        CreateTransport { transport } => {
            if routing.transports.contains(transport)
                || !matches!(actual, Outcome::TransportCreated)
            {
                return Err(mismatch(
                    "transport.receiver-lifetime",
                    "transport creation did not follow the materialized program",
                    format!("transport={transport}, observed {actual:?}"),
                ));
            }
            routing.transports.insert(*transport);
            routing.receivers.insert(*transport);
            routing.queues.insert(*transport, VecDeque::new());
        }
        SpawnLocal { actor } => {
            if routing.local_actors.contains(actor) || !matches!(actual, Outcome::LocalActorSpawned)
            {
                return Err(mismatch(
                    "transport.local-bypass",
                    "local actor was not created for the materialized program",
                    format!("actor={actor}, observed {actual:?}"),
                ));
            }
            routing.local_actors.insert(*actor);
            routing.local_pending.insert(*actor, 0);
            routing.local_processed.insert(*actor, 0);
        }
        BindRoute { target, transport } => {
            if !routing.transports.contains(transport) || !matches!(actual, Outcome::RouteChanged) {
                return Err(mismatch(
                    "transport.route-selection",
                    "route binding did not follow the materialized program",
                    format!("target={target:?} transport={transport}, observed {actual:?}"),
                ));
            }
            routing.routes.insert(*target, *transport);
        }
        RemoveRoute { target } => {
            if !matches!(actual, Outcome::RouteChanged) {
                return Err(mismatch(
                    "transport.route-selection",
                    "route removal did not follow the materialized program",
                    format!("target={target:?}, observed {actual:?}"),
                ));
            }
            routing.routes.remove(target);
        }
        SendRemote { target, value } => {
            let route = routing.routes.get(&Target::Remote(*target)).copied();
            let encoded = expected_encode(registry, value);
            let expected =
                match route {
                    None => Err(SendFailure::MissingRoute),
                    Some(transport) => match encoded {
                        None => Err(SendFailure::EncodeFailed),
                        Some((tag, payload)) => {
                            if routing.receivers.contains(&transport) {
                                routing.queues.entry(transport).or_default().push_back(
                                    WireSummary {
                                        dest: remote_address(*target),
                                        type_tag: tag,
                                        payload,
                                    },
                                );
                                Ok(())
                            } else {
                                Err(SendFailure::TransportClosed)
                            }
                        }
                    },
                };
            match (expected.clone(), actual) {
                (Ok(()), Outcome::SendAccepted) => {
                    coverage.mark("transport.route-selection");
                    mark_after_existing_success(
                        pending_registration_atomic,
                        pending_error_isolation,
                        coverage,
                    );
                }
                (Err(reason), Outcome::SendRejected { reason: observed })
                    if reason == *observed =>
                {
                    if reason == SendFailure::TransportClosed {
                        coverage.mark("transport.receiver-lifetime");
                    }
                    *pending_error_isolation = true;
                }
                _ => {
                    return Err(mismatch(
                        "transport.route-selection",
                        "remote send did not select the independent current route",
                        format!("expected {expected:?}, observed {actual:?}"),
                    ));
                }
            }
        }
        SendLocal { actor } => {
            if !routing.local_actors.contains(actor) || !matches!(actual, Outcome::SendAccepted) {
                return Err(mismatch(
                    "transport.local-bypass",
                    "local send was not accepted by the composed runtime",
                    format!("actor={actor}, observed {actual:?}"),
                ));
            }
            *routing.local_pending.entry(*actor).or_default() += 1;
            if let Some(transport) = routing.routes.get(&Target::Local(*actor)) {
                routing.local_bypass_transport = Some(*transport);
            }
        }
        DriveLocal => {
            if !matches!(actual, Outcome::Driven) {
                return Err(mismatch(
                    "transport.local-bypass",
                    "local drive did not follow the materialized program",
                    format!("observed {actual:?}"),
                ));
            }
            for actor in routing.local_actors.clone() {
                let pending = routing.local_pending.entry(actor).or_default();
                let processed = routing.local_processed.entry(actor).or_default();
                *processed += *pending;
                *pending = 0;
            }
        }
        ObserveLocal { actor } => {
            let expected = routing
                .local_processed
                .get(actor)
                .copied()
                .unwrap_or_default();
            match actual {
                Outcome::LocalHandled {
                    actor: observed_actor,
                    handled,
                } if observed_actor == actor && *handled == expected => {
                    if routing.local_bypass_transport.is_some() {
                        coverage.mark("transport.local-bypass");
                    }
                }
                _ => {
                    return Err(mismatch(
                        "transport.local-bypass",
                        "local actor did not process exactly the accepted local sends",
                        format!("actor={actor} expected={expected}, observed {actual:?}"),
                    ));
                }
            }
        }
        Drain { transport } => {
            let expected = routing
                .queues
                .get_mut(transport)
                .and_then(VecDeque::pop_front);
            let expected = match expected {
                Some(envelope) => Outcome::Received {
                    envelope: Some(envelope),
                },
                None => Outcome::Received { envelope: None },
            };
            if &expected != actual {
                return Err(mismatch(
                    "transport.route-selection",
                    "received envelope did not match the independent routed payload",
                    format!("transport={transport} expected {expected:?}, observed {actual:?}"),
                ));
            }
            if routing.local_bypass_transport == Some(*transport) {
                coverage.mark("transport.local-bypass");
            }
            mark_after_existing_success(
                pending_registration_atomic,
                pending_error_isolation,
                coverage,
            );
        }
        DropReceiver { transport } => {
            if !routing.transports.contains(transport)
                || !matches!(actual, Outcome::ReceiverDropped)
            {
                return Err(mismatch(
                    "transport.receiver-lifetime",
                    "receiver drop did not follow the materialized program",
                    format!("transport={transport}, observed {actual:?}"),
                ));
            }
            routing.receivers.remove(transport);
            if let Some(queue) = routing.queues.get_mut(transport) {
                queue.clear();
            }
        }
        DeriveKey { key } => {
            let expected_known = (*key == 0).then_some(RFC8032_NODE_ID);
            match actual {
                Outcome::KeyDerived { node_id } => {
                    if let Some(expected) = expected_known
                        && node_id != &expected
                    {
                        return Err(mismatch(
                            "transport.signature-binding",
                            "RFC 8032 known-answer identity did not match",
                            format!("expected {expected:?}, observed {node_id:?}"),
                        ));
                    }
                    if let Some(previous) = crypto.node_ids.get(key)
                        && previous != node_id
                    {
                        return Err(mismatch(
                            "transport.signature-binding",
                            "deriving the same fixture seed produced a different identity",
                            format!("key={key} previous={previous:?} observed={node_id:?}"),
                        ));
                    }
                    crypto.node_ids.insert(*key, *node_id);
                }
                _ => {
                    return Err(mismatch(
                        "transport.signature-binding",
                        "key derivation did not produce a node identity",
                        format!("key={key}, observed {actual:?}"),
                    ));
                }
            }
        }
        Sign { key, message } => {
            let expected_known = if *key == 0 && *message == MessageId::Empty {
                Some(RFC8032_SIGNATURE.to_vec())
            } else {
                None
            };
            match actual {
                Outcome::SignAccepted { signature } => {
                    if let Some(expected) = expected_known {
                        if signature != &expected {
                            return Err(mismatch(
                                "transport.signature-binding",
                                "RFC 8032 known-answer signature did not match",
                                format!("expected {expected:?}, observed {signature:?}"),
                            ));
                        }
                    } else if signature.len() != 64 {
                        return Err(mismatch(
                            "transport.signature-binding",
                            "Ed25519 signature was not 64 bytes",
                            format!("key={key} message={message:?} len={}", signature.len()),
                        ));
                    }
                    crypto.signed.insert((*key, *message));
                }
                _ => {
                    return Err(mismatch(
                        "transport.signature-binding",
                        "signing did not produce a signature",
                        format!("key={key} message={message:?}, observed {actual:?}"),
                    ));
                }
            }
        }
        Verify {
            verifier,
            message,
            source,
        } => {
            let expected = expected_verification(observation, crypto, *verifier, *message, source);
            match expected {
                Some(expected) => match actual {
                    Outcome::VerifyResult { valid } if *valid == expected => {
                        coverage.mark("transport.signature-binding");
                    }
                    _ => {
                        return Err(mismatch(
                            "transport.signature-binding",
                            "signature verification did not bind the exact message and key",
                            format!("expected valid={expected}, observed {actual:?}"),
                        ));
                    }
                },
                None => {
                    return Err(harness_failure(format!(
                        "no signature binding is available for {source:?}"
                    )));
                }
            }
        }
    }
    let _ = language;
    Ok(())
}

fn expected_verification(
    observation: &Observation,
    crypto: &CryptoModel,
    verifier: u8,
    message: MessageId,
    source: &SignatureSource,
) -> Option<bool> {
    match source {
        SignatureSource::Same {
            signer,
            message: signed,
        } => {
            if verifier != *signer {
                return Some(false);
            }
            crypto
                .signed
                .contains(&(*signer, *signed))
                .then(|| observation.bindings.signature(*signer, *signed).is_some())
        }
        SignatureSource::WrongMessage {
            signer,
            signed,
            message: verified,
        } => crypto.signed.contains(&(*signer, *signed)).then(|| {
            observation.bindings.signature(*signer, *signed).is_some() && signed == verified
        }),
        SignatureSource::WrongKey {
            signer,
            verifier: expected_verifier,
            message,
        } => crypto.signed.contains(&(*signer, *message)).then(|| {
            observation.bindings.signature(*signer, *message).is_some()
                && signer == expected_verifier
        }),
        SignatureSource::Mutated { signer, message } => crypto
            .signed
            .contains(&(*signer, *message))
            .then_some(false),
        SignatureSource::KnownAnswer => {
            let node_id = observation.bindings.node_id(verifier)?;
            let matches_known_key = node_id == RFC8032_NODE_ID && message == MessageId::Empty;
            Some(matches_known_key && crypto.node_ids.contains_key(&verifier))
        }
    }
}

fn expected_encode(registry: &RegistryModel, value: &Value) -> Option<(String, Vec<u8>)> {
    let fixture = value.fixture_type();
    if !registry.encoders.contains(&fixture) {
        return None;
    }
    match value {
        Value::Number(number) => {
            Some(("fixture::Number".to_owned(), number.to_be_bytes().to_vec()))
        }
        Value::Blob(bytes) if bytes.len() <= usize::from(u16::MAX) => {
            let mut payload = Vec::with_capacity(bytes.len() + 2);
            payload.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            payload.extend_from_slice(bytes);
            Some(("fixture::Blob".to_owned(), payload))
        }
        Value::Blob(_) => None,
        Value::Rejecting(_) => None,
        Value::Variant(value) if *value <= 1 => {
            Some((format!("fixture::Variant{value}"), vec![*value]))
        }
        Value::Variant(_) => None,
        Value::Absent => None,
    }
}

fn parse(fixture: FixtureType, bytes: &[u8]) -> Option<Value> {
    match fixture {
        FixtureType::Number => {
            let raw: [u8; 8] = bytes.try_into().ok()?;
            Some(Value::Number(i64::from_be_bytes(raw)))
        }
        FixtureType::Blob => {
            if bytes.len() < 2 {
                return None;
            }
            let declared = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
            if bytes.len() != declared + 2 {
                return None;
            }
            Some(Value::Blob(bytes[2..].to_vec()))
        }
        FixtureType::Rejecting => None,
        FixtureType::Variant => match bytes {
            [value @ 0..=1] => Some(Value::Variant(*value)),
            _ => None,
        },
        FixtureType::Absent => None,
    }
}

fn mark_after_existing_success(
    pending_registration_atomic: &mut bool,
    pending_error_isolation: &mut bool,
    coverage: &mut Coverage,
) {
    if *pending_registration_atomic {
        coverage.mark("transport.registration-atomic");
        *pending_registration_atomic = false;
    }
    if *pending_error_isolation {
        coverage.mark("transport.error-isolation");
        *pending_error_isolation = false;
    }
}

fn mismatch(invariant: &str, detail: &str, evidence: String) -> Failure {
    Failure::product("transport", "portable", invariant, detail, evidence)
}

fn harness_failure(detail: String) -> Failure {
    Failure::harness("transport", "portable", "transport.observation", detail)
}
