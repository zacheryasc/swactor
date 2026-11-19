//! Real-component executor for the transport component IR.
//!
//! Every operation calls the production `swactor-transport` API or the real
//! `swactor` runtime composition seam. No second fake component is used.

use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::Arc;

use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, Runtime, RuntimeConfig, RuntimeParts, SingleThreadRuntime};
use swactor_transport::crypto::{verify, Keypair, Signature};
use swactor_transport::{
    Codec, CodecRegistry, CodecRemoteSink, InMemoryTransport, NetworkMessage, TransportRouter,
    WireEnvelope,
};

use super::case::{
    remote_address, Bindings, Case, DecoderTag, FixtureType, Instruction, MessageId, Observation,
    ObservedStep, Op, Outcome, SendFailure, SignatureSource, Target, Value, WireSummary,
};

// ─── Independent fixture codecs ─────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Number(pub(crate) i64);

impl NetworkMessage for Number {
    fn type_tag() -> &'static str {
        "fixture::Number"
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Blob(pub(crate) Vec<u8>);

impl NetworkMessage for Blob {
    fn type_tag() -> &'static str {
        "fixture::Blob"
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejecting(pub(crate) u8);

impl NetworkMessage for Rejecting {
    fn type_tag() -> &'static str {
        "fixture::Rejecting"
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Variant(pub(crate) u8);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AbsentMessage;

pub(crate) struct NumberCodec;
pub(crate) struct BlobCodec;
pub(crate) struct RejectingCodec;

impl Codec<Number> for NumberCodec {
    fn encode(&self, msg: &Number) -> Result<Vec<u8>, swactor::Error> {
        Ok(msg.0.to_be_bytes().to_vec())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Number, swactor::Error> {
        let raw: [u8; 8] = bytes
            .try_into()
            .map_err(|_| swactor::Error::from("fixture::Number requires exactly 8 bytes"))?;
        Ok(Number(i64::from_be_bytes(raw)))
    }
}

impl Codec<Blob> for BlobCodec {
    fn encode(&self, msg: &Blob) -> Result<Vec<u8>, swactor::Error> {
        let len = u16::try_from(msg.0.len())
            .map_err(|_| swactor::Error::from("fixture::Blob exceeds u16 length"))?;
        let mut bytes = Vec::with_capacity(msg.0.len() + 2);
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(&msg.0);
        Ok(bytes)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Blob, swactor::Error> {
        if bytes.len() < 2 {
            return Err(swactor::Error::from("fixture::Blob missing length"));
        }
        let declared = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        if bytes.len() != declared + 2 {
            return Err(swactor::Error::from(
                "fixture::Blob length does not match payload",
            ));
        }
        Ok(Blob(bytes[2..].to_vec()))
    }
}

impl Codec<Rejecting> for RejectingCodec {
    fn encode(&self, _msg: &Rejecting) -> Result<Vec<u8>, swactor::Error> {
        Err(swactor::Error::from("fixture::Rejecting rejected by codec"))
    }

    fn decode(&self, _bytes: &[u8]) -> Result<Rejecting, swactor::Error> {
        Err(swactor::Error::from("fixture::Rejecting rejected by codec"))
    }
}

pub(crate) fn decode_number(bytes: &[u8]) -> Result<Number, swactor::Error> {
    NumberCodec.decode(bytes)
}

pub(crate) fn decode_blob(bytes: &[u8]) -> Result<Blob, swactor::Error> {
    BlobCodec.decode(bytes)
}

pub(crate) fn decode_variant(bytes: &[u8]) -> Result<Variant, swactor::Error> {
    match bytes {
        [value @ 0..=1] => Ok(Variant(*value)),
        _ => Err(swactor::Error::from(
            "fixture::Variant requires exactly one byte in 0..=1",
        )),
    }
}

fn encode_variant(msg: &Variant) -> Result<(String, Vec<u8>), swactor::Error> {
    match msg.0 {
        0 => Ok(("fixture::Variant0".to_owned(), vec![0])),
        1 => Ok(("fixture::Variant1".to_owned(), vec![1])),
        _ => Err(swactor::Error::from(
            "fixture::Variant has no remote encoding for this value",
        )),
    }
}

pub(crate) fn type_id(fixture: FixtureType) -> TypeId {
    match fixture {
        FixtureType::Number => TypeId::of::<Number>(),
        FixtureType::Blob => TypeId::of::<Blob>(),
        FixtureType::Rejecting => TypeId::of::<Rejecting>(),
        FixtureType::Variant => TypeId::of::<Variant>(),
        FixtureType::Absent => TypeId::of::<AbsentMessage>(),
    }
}

fn boxed(value: Value) -> Box<dyn Any + Send> {
    match value {
        Value::Number(number) => Box::new(Number(number)),
        Value::Blob(bytes) => Box::new(Blob(bytes)),
        Value::Rejecting(value) => Box::new(Rejecting(value)),
        Value::Variant(value) => Box::new(Variant(value)),
        Value::Absent => Box::new(AbsentMessage),
    }
}

// ─── Local runtime actor ────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub(crate) struct Beat;

pub(crate) struct LocalProbe {
    pub(crate) handled: Arc<AtomicUsize>,
}

impl ActorInterface for LocalProbe {
    type Incoming = Beat;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: Beat) {
        self.handled.fetch_add(1, Ordering::SeqCst);
    }
}

// ─── Executor ───────────────────────────────────────────────────────────────

struct TransportSlot {
    transport: Arc<InMemoryTransport>,
    receiver: Option<Receiver<WireEnvelope>>,
}

struct LocalSlot {
    address: ActorAddress,
    handled: Arc<AtomicUsize>,
}

pub(crate) struct Executor {
    registry: Option<CodecRegistry>,
    router: Option<Arc<TransportRouter>>,
    runtime: Option<Runtime>,
    host: Option<SingleThreadRuntime>,
    transports: BTreeMap<u8, TransportSlot>,
    locals: BTreeMap<u8, LocalSlot>,
    keys: BTreeMap<u8, Keypair>,
    signatures: BTreeMap<(u8, MessageId), Signature>,
    bindings: Bindings,
    steps: Vec<ObservedStep>,
}

impl Executor {
    pub(crate) fn new() -> Self {
        Self {
            registry: Some(CodecRegistry::new()),
            router: None,
            runtime: None,
            host: None,
            transports: BTreeMap::new(),
            locals: BTreeMap::new(),
            keys: BTreeMap::new(),
            signatures: BTreeMap::new(),
            bindings: Bindings::default(),
            steps: Vec::new(),
        }
    }

    fn registry(&mut self) -> Result<&mut CodecRegistry, swactor::Error> {
        self.registry
            .as_mut()
            .ok_or_else(|| swactor::Error::from("registry already composed"))
    }

    fn runtime(&self) -> Result<&Runtime, swactor::Error> {
        self.runtime
            .as_ref()
            .ok_or_else(|| swactor::Error::from("routing runtime not composed"))
    }

    pub(crate) fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation {
            steps: self.steps,
            bindings: self.bindings,
        }
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::RegisterSymmetric { fixture } => {
                let result = self.register_symmetric(*fixture);
                registration_outcome(result)
            }
            Op::RegisterEncoder { fixture } => {
                let result = self.register_encoder(*fixture);
                registration_outcome(result)
            }
            Op::RegisterDecoder { tag, fixture } => {
                let result = self.register_decoder(*tag, *fixture);
                registration_outcome(result)
            }
            Op::Encode { value } => self.encode(value.clone()),
            Op::EncodeWrongBox { declared, value } => {
                let Ok(registry) = self.registry() else {
                    return Outcome::EncodeRejected;
                };
                match registry.encode(type_id(*declared), boxed(value.clone())) {
                    Ok((type_tag, bytes)) => Outcome::Encoded { type_tag, bytes },
                    Err(_) => Outcome::EncodeRejected,
                }
            }
            Op::Decode { tag, bytes } => {
                let Ok(registry) = self.registry() else {
                    return Outcome::DecodeRejected;
                };
                match registry.decode(tag.as_str(), bytes) {
                    Ok(value) => decoded_value(value),
                    Err(_) => Outcome::DecodeRejected,
                }
            }
            Op::Compose => self.compose(),
            Op::CreateTransport { transport } => {
                if self.transports.contains_key(transport) {
                    return Outcome::TransportCreated;
                }
                let (created, receiver) = InMemoryTransport::pair();
                self.transports.insert(
                    *transport,
                    TransportSlot {
                        transport: created,
                        receiver: Some(receiver),
                    },
                );
                Outcome::TransportCreated
            }
            Op::SpawnLocal { actor } => {
                let Ok(runtime) = self.runtime() else {
                    return Outcome::LocalActorSpawned;
                };
                let handled = Arc::new(AtomicUsize::new(0));
                let Ok(address) = runtime.spawn(LocalProbe {
                    handled: Arc::clone(&handled),
                }) else {
                    return Outcome::LocalActorSpawned;
                };
                self.locals.insert(*actor, LocalSlot { address, handled });
                self.bindings.local_addresses.push((*actor, address.0));
                if let Some(host) = self.host.as_mut() {
                    host.try_tick();
                }
                Outcome::LocalActorSpawned
            }
            Op::BindRoute { target, transport } => {
                let Some(router) = self.router.as_ref() else {
                    return Outcome::RouteChanged;
                };
                let Some(slot) = self.transports.get(transport) else {
                    return Outcome::RouteChanged;
                };
                let address = match target {
                    Target::Remote(id) => ActorAddress(remote_address(*id)),
                    Target::Local(actor) => {
                        let Some(local) = self.locals.get(actor) else {
                            return Outcome::RouteChanged;
                        };
                        local.address
                    }
                };
                router.add_route(address, slot.transport.clone());
                Outcome::RouteChanged
            }
            Op::RemoveRoute { target } => {
                let Some(router) = self.router.as_ref() else {
                    return Outcome::RouteChanged;
                };
                let address = match target {
                    Target::Remote(id) => ActorAddress(remote_address(*id)),
                    Target::Local(actor) => {
                        let Some(local) = self.locals.get(actor) else {
                            return Outcome::RouteChanged;
                        };
                        local.address
                    }
                };
                router.remove_route(&address);
                Outcome::RouteChanged
            }
            Op::SendRemote { target, value } => {
                let runtime = match self.runtime.as_ref() {
                    Some(runtime) => runtime,
                    None => {
                        return Outcome::SendRejected {
                            reason: SendFailure::MissingRoute,
                        };
                    }
                };
                let address = ActorAddress(remote_address(*target));
                let result = match value {
                    Value::Number(number) => runtime.send_to(address, Number(*number)),
                    Value::Blob(bytes) => runtime.send_to(address, Blob(bytes.clone())),
                    Value::Rejecting(value) => runtime.send_to(address, Rejecting(*value)),
                    Value::Variant(value) => runtime.send_to(address, Variant(*value)),
                    Value::Absent => runtime.send_to(address, AbsentMessage),
                };
                match result {
                    Ok(()) => Outcome::SendAccepted,
                    Err(error) => Outcome::SendRejected {
                        reason: classify_send_error(&error.to_string()),
                    },
                }
            }
            Op::SendLocal { actor } => {
                let Ok(runtime) = self.runtime() else {
                    return Outcome::SendRejected {
                        reason: SendFailure::MissingRoute,
                    };
                };
                let Some(local) = self.locals.get(actor) else {
                    return Outcome::SendRejected {
                        reason: SendFailure::MissingRoute,
                    };
                };
                match runtime.send_to(local.address, Beat) {
                    Ok(()) => Outcome::SendAccepted,
                    Err(error) => Outcome::SendRejected {
                        reason: classify_send_error(&error.to_string()),
                    },
                }
            }
            Op::DriveLocal => {
                if let Some(host) = self.host.as_mut() {
                    for _ in 0..4 {
                        if !host.try_tick() {
                            break;
                        }
                    }
                }
                Outcome::Driven
            }
            Op::ObserveLocal { actor } => {
                let Some(local) = self.locals.get(actor) else {
                    return Outcome::LocalHandled {
                        actor: *actor,
                        handled: 0,
                    };
                };
                Outcome::LocalHandled {
                    actor: *actor,
                    handled: local.handled.load(Ordering::SeqCst),
                }
            }
            Op::Drain { transport } => {
                let envelope = self
                    .transports
                    .get_mut(transport)
                    .and_then(|slot| slot.receiver.as_mut())
                    .and_then(|receiver| receiver.try_recv().ok())
                    .map(|envelope| WireSummary {
                        dest: envelope.dest.0,
                        type_tag: envelope.type_tag,
                        payload: envelope.payload,
                    });
                Outcome::Received { envelope }
            }
            Op::DropReceiver { transport } => {
                if let Some(slot) = self.transports.get_mut(transport) {
                    slot.receiver = None;
                }
                Outcome::ReceiverDropped
            }
            Op::DeriveKey { key } => {
                let keypair = Keypair::from_bytes(&fixture_seed(*key));
                let node_id = keypair.node_id().0;
                self.bindings.node_ids.push((*key, node_id));
                self.keys.insert(*key, keypair);
                Outcome::KeyDerived { node_id }
            }
            Op::Sign { key, message } => {
                let Some(keypair) = self.keys.get(key) else {
                    return Outcome::SignAccepted {
                        signature: Vec::new(),
                    };
                };
                let signature = keypair.sign(message.bytes());
                self.signatures.insert((*key, *message), signature);
                self.bindings
                    .signatures
                    .push((*key, *message, signature.0.to_vec()));
                Outcome::SignAccepted {
                    signature: signature.0.to_vec(),
                }
            }
            Op::Verify {
                verifier,
                message,
                source,
            } => {
                let Some(keypair) = self.keys.get(verifier) else {
                    return Outcome::VerifyResult { valid: false };
                };
                let Some(signature) = signature_for(source, &self.signatures) else {
                    return Outcome::VerifyResult { valid: false };
                };
                let valid = verify(&keypair.node_id(), message.bytes(), &signature);
                Outcome::VerifyResult { valid }
            }
        }
    }

    fn register_symmetric(
        &mut self,
        fixture: FixtureType,
    ) -> Result<(), swactor_transport::CodecRegistrationError> {
        let Ok(registry) = self.registry() else {
            return Err(
                swactor_transport::CodecRegistrationError::EncoderAlreadyRegistered {
                    message_type: "composed registry",
                },
            );
        };
        match fixture {
            FixtureType::Number => registry.register::<Number, _>(NumberCodec),
            FixtureType::Blob => registry.register::<Blob, _>(BlobCodec),
            FixtureType::Rejecting => registry.register::<Rejecting, _>(RejectingCodec),
            FixtureType::Variant | FixtureType::Absent => Err(
                swactor_transport::CodecRegistrationError::EncoderAlreadyRegistered {
                    message_type: "fixture type has no symmetric codec",
                },
            ),
        }
    }

    fn register_encoder(
        &mut self,
        fixture: FixtureType,
    ) -> Result<(), swactor_transport::CodecRegistrationError> {
        let Ok(registry) = self.registry() else {
            return Err(
                swactor_transport::CodecRegistrationError::EncoderAlreadyRegistered {
                    message_type: "composed registry",
                },
            );
        };
        match fixture {
            FixtureType::Number => registry.register_encoder::<Number>(|msg| {
                Ok(("fixture::Number".to_owned(), msg.0.to_be_bytes().to_vec()))
            }),
            FixtureType::Blob => registry.register_encoder::<Blob>(|msg| {
                let len = u16::try_from(msg.0.len())
                    .map_err(|_| swactor::Error::from("fixture::Blob exceeds u16 length"))?;
                let mut bytes = Vec::with_capacity(msg.0.len() + 2);
                bytes.extend_from_slice(&len.to_be_bytes());
                bytes.extend_from_slice(&msg.0);
                Ok(("fixture::Blob".to_owned(), bytes))
            }),
            FixtureType::Rejecting => registry.register_encoder::<Rejecting>(|_msg| {
                Err(swactor::Error::from("fixture::Rejecting rejected by codec"))
            }),
            FixtureType::Variant => registry.register_encoder::<Variant>(encode_variant),
            FixtureType::Absent => Err(
                swactor_transport::CodecRegistrationError::EncoderAlreadyRegistered {
                    message_type: "absent fixture type",
                },
            ),
        }
    }

    fn register_decoder(
        &mut self,
        tag: DecoderTag,
        fixture: FixtureType,
    ) -> Result<(), swactor_transport::CodecRegistrationError> {
        let Ok(registry) = self.registry() else {
            return Err(
                swactor_transport::CodecRegistrationError::DecoderAlreadyRegistered {
                    type_tag: tag.as_str().to_owned(),
                },
            );
        };
        match fixture {
            FixtureType::Number => registry.register_decoder::<Number>(tag.as_str(), decode_number),
            FixtureType::Blob => registry.register_decoder::<Blob>(tag.as_str(), decode_blob),
            FixtureType::Rejecting => registry
                .register_decoder::<Rejecting>(tag.as_str(), |_bytes| {
                    Err(swactor::Error::from("fixture::Rejecting rejected by codec"))
                }),
            FixtureType::Variant => {
                registry.register_decoder::<Variant>(tag.as_str(), decode_variant)
            }
            FixtureType::Absent => Err(
                swactor_transport::CodecRegistrationError::DecoderAlreadyRegistered {
                    type_tag: tag.as_str().to_owned(),
                },
            ),
        }
    }

    fn encode(&mut self, value: Value) -> Outcome {
        let Ok(registry) = self.registry() else {
            return Outcome::EncodeRejected;
        };
        let fixture = value.fixture_type();
        let result = registry.encode(type_id(fixture), boxed(value));
        match result {
            Ok((type_tag, bytes)) => Outcome::Encoded { type_tag, bytes },
            Err(_) => Outcome::EncodeRejected,
        }
    }

    fn compose(&mut self) -> Outcome {
        if self.router.is_some() {
            return Outcome::Composed;
        }
        let Some(registry) = self.registry.take() else {
            return Outcome::Composed;
        };
        let registry = Arc::new(registry);
        let router = Arc::new(TransportRouter::new());
        let parts = RuntimeParts::new(RuntimeConfig {
            worker_count: 1,
            actor_message_budget: super::case::MAX_INSTRUCTIONS,
            channel_buffer_size: super::case::MAX_INSTRUCTIONS,
            ..RuntimeConfig::default()
        });
        let runtime = parts.runtime().clone();
        runtime.set_remote_sink(Arc::new(CodecRemoteSink::new(
            Arc::clone(&registry),
            Arc::clone(&router),
        )));
        self.router = Some(router);
        self.runtime = Some(runtime);
        self.host = Some(SingleThreadRuntime::new(parts));
        Outcome::Composed
    }
}

fn registration_outcome(result: Result<(), swactor_transport::CodecRegistrationError>) -> Outcome {
    match result {
        Ok(()) => Outcome::Registered,
        Err(swactor_transport::CodecRegistrationError::EncoderAlreadyRegistered { .. }) => {
            Outcome::RegistrationRejected {
                duplicate: super::case::DuplicateKind::Encoder,
            }
        }
        Err(swactor_transport::CodecRegistrationError::DecoderAlreadyRegistered { .. }) => {
            Outcome::RegistrationRejected {
                duplicate: super::case::DuplicateKind::Decoder,
            }
        }
    }
}

fn decoded_value(value: Box<dyn Any + Send>) -> Outcome {
    let value = match value.downcast::<Number>() {
        Ok(value) => {
            return Outcome::Decoded {
                value: Value::Number(value.0),
            };
        }
        Err(value) => value,
    };
    let value = match value.downcast::<Blob>() {
        Ok(value) => {
            return Outcome::Decoded {
                value: Value::Blob(value.0),
            };
        }
        Err(value) => value,
    };
    let value = match value.downcast::<Rejecting>() {
        Ok(value) => {
            return Outcome::Decoded {
                value: Value::Rejecting(value.0),
            };
        }
        Err(value) => value,
    };
    let value = match value.downcast::<Variant>() {
        Ok(value) => {
            return Outcome::Decoded {
                value: Value::Variant(value.0),
            };
        }
        Err(value) => value,
    };
    let _ = value;
    Outcome::DecodeUnexpectedType
}

fn classify_send_error(error: &str) -> SendFailure {
    if error.contains("Address not found") {
        SendFailure::MissingRoute
    } else if error.contains("receiver dropped") {
        SendFailure::TransportClosed
    } else {
        SendFailure::EncodeFailed
    }
}

fn fixture_seed(key: u8) -> [u8; 32] {
    if key == 0 {
        [
            0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec,
            0x2c, 0xc4, 0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03,
            0x1c, 0xae, 0x7f, 0x60,
        ]
    } else {
        [key.wrapping_add(0x40); 32]
    }
}

fn signature_for(
    source: &SignatureSource,
    signatures: &BTreeMap<(u8, MessageId), Signature>,
) -> Option<Signature> {
    match source {
        SignatureSource::Same { signer, message }
        | SignatureSource::WrongKey {
            signer,
            verifier: _,
            message,
        } => signatures.get(&(*signer, *message)).copied(),
        SignatureSource::WrongMessage { signer, signed, .. } => {
            signatures.get(&(*signer, *signed)).copied()
        }
        SignatureSource::Mutated { signer, message } => {
            let mut signature = signatures.get(&(*signer, *message)).copied()?;
            signature.0[0] ^= 0x01;
            Some(signature)
        }
        SignatureSource::KnownAnswer => {
            let mut bytes = [0u8; 64];
            bytes.copy_from_slice(&super::model::RFC8032_SIGNATURE);
            Some(Signature(bytes))
        }
    }
}

pub(crate) fn execute(case: &Case) -> Result<Observation, crate::Failure> {
    let executor = Executor::new();
    Ok(executor.run(case))
}
