//! Typed program vocabulary for the transport component IR.
//!
//! The case is materialized before execution. It contains symbolic fixture
//! identities only; the executor binds them to fresh runtime values.

use serde::{Deserialize, Serialize};

pub(crate) const MAX_INSTRUCTIONS: usize = 256;
pub(crate) const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Case {
    pub(crate) language: Language,
    pub(crate) instructions: Vec<Instruction>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Language {
    Codec,
    Routing,
    Crypto,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Instruction {
    pub(crate) id: u32,
    pub(crate) op: Op,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FixtureType {
    Number,
    Blob,
    Rejecting,
    Variant,
    /// A fixture type deliberately left unregistered so encode/decode paths
    /// can exercise the "unknown type" boundary without a second registry.
    Absent,
}

impl FixtureType {
    pub(crate) fn canonical_tag(self) -> Option<&'static str> {
        match self {
            Self::Number => Some("fixture::Number"),
            Self::Blob => Some("fixture::Blob"),
            Self::Rejecting => Some("fixture::Rejecting"),
            Self::Variant => None,
            Self::Absent => Some("fixture::Absent"),
        }
    }

    pub(crate) fn is_registerable(self) -> bool {
        self != Self::Absent
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DecoderTag {
    Number,
    Blob,
    Rejecting,
    Variant0,
    Variant1,
    Absent,
}

impl DecoderTag {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Number => "fixture::Number",
            Self::Blob => "fixture::Blob",
            Self::Rejecting => "fixture::Rejecting",
            Self::Variant0 => "fixture::Variant0",
            Self::Variant1 => "fixture::Variant1",
            Self::Absent => "fixture::Absent",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Value {
    Number(i64),
    Blob(Vec<u8>),
    Rejecting(u8),
    Variant(u8),
    Absent,
}

impl Value {
    pub(crate) fn fixture_type(&self) -> FixtureType {
        match self {
            Self::Number(_) => FixtureType::Number,
            Self::Blob(_) => FixtureType::Blob,
            Self::Rejecting(_) => FixtureType::Rejecting,
            Self::Variant(_) => FixtureType::Variant,
            Self::Absent => FixtureType::Absent,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Target {
    Remote(u8),
    Local(u8),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MessageId {
    Empty,
    Hello,
    Binary,
}

impl MessageId {
    pub(crate) fn bytes(self) -> &'static [u8] {
        match self {
            Self::Empty => b"",
            Self::Hello => b"switchboard transport fixture",
            Self::Binary => &[0x00, 0xff, 0x80, 0x7f, 0x01],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SignatureSource {
    /// Verify the signature most recently produced for this key and message.
    Same { signer: u8, message: MessageId },
    /// Verify a signature for another message under the same key.
    WrongMessage {
        signer: u8,
        signed: MessageId,
        message: MessageId,
    },
    /// Verify a signature produced by a different key.
    WrongKey {
        signer: u8,
        verifier: u8,
        message: MessageId,
    },
    /// Flip one bit in an otherwise valid signature.
    Mutated { signer: u8, message: MessageId },
    /// The published RFC 8032 Ed25519 empty-message known answer.
    KnownAnswer,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Op {
    RegisterSymmetric {
        fixture: FixtureType,
    },
    RegisterEncoder {
        fixture: FixtureType,
    },
    RegisterDecoder {
        tag: DecoderTag,
        fixture: FixtureType,
    },
    Encode {
        value: Value,
    },
    EncodeWrongBox {
        declared: FixtureType,
        value: Value,
    },
    Decode {
        tag: DecoderTag,
        bytes: Vec<u8>,
    },
    Compose,
    CreateTransport {
        transport: u8,
    },
    SpawnLocal {
        actor: u8,
    },
    BindRoute {
        target: Target,
        transport: u8,
    },
    RemoveRoute {
        target: Target,
    },
    SendRemote {
        target: u8,
        value: Value,
    },
    SendLocal {
        actor: u8,
    },
    DriveLocal,
    ObserveLocal {
        actor: u8,
    },
    Drain {
        transport: u8,
    },
    DropReceiver {
        transport: u8,
    },
    DeriveKey {
        key: u8,
    },
    Sign {
        key: u8,
        message: MessageId,
    },
    Verify {
        verifier: u8,
        message: MessageId,
        source: SignatureSource,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum DuplicateKind {
    Encoder,
    Decoder,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum SendFailure {
    MissingRoute,
    TransportClosed,
    EncodeFailed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WireSummary {
    pub(crate) dest: [u8; 32],
    pub(crate) type_tag: String,
    pub(crate) payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Outcome {
    Registered,
    RegistrationRejected {
        duplicate: DuplicateKind,
    },
    Encoded {
        type_tag: String,
        bytes: Vec<u8>,
    },
    EncodeRejected,
    Decoded {
        value: Value,
    },
    DecodeRejected,
    #[serde(rename = "decoded_unexpected_type")]
    DecodeUnexpectedType,
    Composed,
    TransportCreated,
    LocalActorSpawned,
    RouteChanged,
    Driven,
    SendAccepted,
    SendRejected {
        reason: SendFailure,
    },
    Received {
        envelope: Option<WireSummary>,
    },
    ReceiverDropped,
    LocalHandled {
        actor: u8,
        handled: usize,
    },
    SignAccepted {
        signature: Vec<u8>,
    },
    KeyDerived {
        node_id: [u8; 32],
    },
    VerifyResult {
        valid: bool,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bindings {
    pub(crate) local_addresses: Vec<(u8, [u8; 32])>,
    pub(crate) node_ids: Vec<(u8, [u8; 32])>,
    pub(crate) signatures: Vec<(u8, MessageId, Vec<u8>)>,
}

impl Bindings {
    pub(crate) fn node_id(&self, key: u8) -> Option<[u8; 32]> {
        self.node_ids
            .iter()
            .find_map(|(id, node)| (*id == key).then_some(*node))
    }

    pub(crate) fn signature(&self, key: u8, message: MessageId) -> Option<&[u8]> {
        self.signatures.iter().find_map(|(id, msg, signature)| {
            (*id == key && *msg == message).then_some(signature.as_slice())
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservedStep {
    pub(crate) id: u32,
    pub(crate) outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) steps: Vec<ObservedStep>,
    pub(crate) bindings: Bindings,
}

pub(crate) fn remote_address(id: u8) -> [u8; 32] {
    [id.wrapping_add(1); 32]
}

impl Case {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.instructions.len() > MAX_INSTRUCTIONS {
            return Err(format!(
                "instruction count {} exceeds {MAX_INSTRUCTIONS}",
                self.instructions.len()
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut payload_bytes = 0usize;
        let mut registrations = 0usize;
        let mut composed = false;
        let mut transports = std::collections::BTreeSet::new();
        let mut local_actors = std::collections::BTreeSet::new();
        let mut keys = std::collections::BTreeSet::new();
        let mut signed = std::collections::BTreeSet::new();
        let mut seen_non_registration = false;

        for instruction in &self.instructions {
            if !ids.insert(instruction.id) {
                return Err(format!("duplicate instruction id {}", instruction.id));
            }
            let codec_op = matches!(
                instruction.op,
                Op::RegisterSymmetric { .. }
                    | Op::RegisterEncoder { .. }
                    | Op::RegisterDecoder { .. }
                    | Op::Encode { .. }
                    | Op::EncodeWrongBox { .. }
                    | Op::Decode { .. }
            );
            let routing_op = matches!(
                instruction.op,
                Op::Compose
                    | Op::CreateTransport { .. }
                    | Op::SpawnLocal { .. }
                    | Op::BindRoute { .. }
                    | Op::RemoveRoute { .. }
                    | Op::SendRemote { .. }
                    | Op::SendLocal { .. }
                    | Op::DriveLocal
                    | Op::ObserveLocal { .. }
                    | Op::Drain { .. }
                    | Op::DropReceiver { .. }
            );
            let crypto_op = matches!(
                instruction.op,
                Op::DeriveKey { .. } | Op::Sign { .. } | Op::Verify { .. }
            );
            match self.language {
                Language::Codec => {
                    if !codec_op {
                        return Err(format!(
                            "instruction {} is not a codec operation",
                            instruction.id
                        ));
                    }
                }
                Language::Routing => {
                    if crypto_op {
                        return Err(format!(
                            "instruction {} is not a routing operation",
                            instruction.id
                        ));
                    }
                    let registration = matches!(
                        instruction.op,
                        Op::RegisterSymmetric { .. }
                            | Op::RegisterEncoder { .. }
                            | Op::RegisterDecoder { .. }
                    );
                    if registration {
                        if composed || seen_non_registration {
                            return Err(format!(
                                "instruction {} registers after routing composition",
                                instruction.id
                            ));
                        }
                        registrations += 1;
                    } else {
                        seen_non_registration = true;
                        if !routing_op {
                            return Err(format!(
                                "instruction {} is not a routing operation",
                                instruction.id
                            ));
                        }
                    }
                }
                Language::Crypto => {
                    if !crypto_op {
                        return Err(format!(
                            "instruction {} is not a crypto operation",
                            instruction.id
                        ));
                    }
                }
            }
            match &instruction.op {
                Op::RegisterSymmetric { fixture } => {
                    if !fixture.is_registerable() || *fixture == FixtureType::Variant {
                        return Err(format!(
                            "instruction {} has no symmetric fixture codec",
                            instruction.id
                        ));
                    }
                }
                Op::RegisterEncoder { fixture } => {
                    if !fixture.is_registerable() {
                        return Err(format!(
                            "instruction {} tries to register the absent fixture",
                            instruction.id
                        ));
                    }
                }
                Op::RegisterDecoder { tag, fixture } => {
                    if !fixture.is_registerable()
                        || (*fixture == FixtureType::Variant
                            && !matches!(tag, DecoderTag::Variant0 | DecoderTag::Variant1))
                    {
                        return Err(format!(
                            "instruction {} has no decoder for this fixture/tag pair",
                            instruction.id
                        ));
                    }
                }
                Op::Encode { value } | Op::EncodeWrongBox { value, .. } => {
                    if let Value::Blob(bytes) = value {
                        payload_bytes = payload_bytes.saturating_add(bytes.len());
                    }
                }
                Op::Decode { bytes, .. } => {
                    payload_bytes = payload_bytes.saturating_add(bytes.len());
                }
                Op::Compose => {
                    if composed {
                        return Err("case composes more than one routing runtime".to_owned());
                    }
                    composed = true;
                }
                Op::CreateTransport { transport } => {
                    if !transports.insert(*transport) {
                        return Err(format!("duplicate transport {transport}"));
                    }
                }
                Op::SpawnLocal { actor } => {
                    if !local_actors.insert(*actor) {
                        return Err(format!("duplicate local actor {actor}"));
                    }
                }
                Op::BindRoute { target, transport } => {
                    if !transports.contains(transport) {
                        return Err(format!(
                            "instruction {} binds an unknown transport {transport}",
                            instruction.id
                        ));
                    }
                    if let Target::Local(actor) = target {
                        if !local_actors.contains(actor) {
                            return Err(format!(
                                "instruction {} binds unknown local actor {actor}",
                                instruction.id
                            ));
                        }
                    }
                }
                Op::SendRemote { target, value } => {
                    if let Value::Blob(bytes) = value {
                        payload_bytes = payload_bytes.saturating_add(bytes.len());
                    }
                    let _ = target;
                    if !composed {
                        return Err("remote send before routing composition".to_owned());
                    }
                }
                Op::SendLocal { actor } => {
                    if !composed {
                        return Err("local send before routing composition".to_owned());
                    }
                    if !local_actors.contains(actor) {
                        return Err(format!(
                            "instruction {} sends to unknown local actor {actor}",
                            instruction.id
                        ));
                    }
                }
                Op::DriveLocal => {
                    if !composed {
                        return Err("driving before routing composition".to_owned());
                    }
                }
                Op::ObserveLocal { actor } => {
                    if !local_actors.contains(actor) {
                        return Err(format!(
                            "instruction {} observes unknown local actor {actor}",
                            instruction.id
                        ));
                    }
                }
                Op::Drain { transport } | Op::DropReceiver { transport } => {
                    if !transports.contains(transport) {
                        return Err(format!(
                            "instruction {} uses unknown transport {transport}",
                            instruction.id
                        ));
                    }
                }
                Op::DeriveKey { key } => {
                    keys.insert(*key);
                }
                Op::Sign { key, message } => {
                    if !keys.contains(key) {
                        return Err(format!(
                            "instruction {} signs with underived key {key}",
                            instruction.id
                        ));
                    }
                    signed.insert((*key, *message));
                }
                Op::Verify {
                    verifier,
                    message,
                    source,
                } => {
                    if !keys.contains(verifier) {
                        return Err(format!(
                            "instruction {} verifies with underived key {verifier}",
                            instruction.id
                        ));
                    }
                    match source {
                        SignatureSource::Same { signer, message } => {
                            if !signed.contains(&(*signer, *message)) {
                                return Err(format!(
                                    "instruction {} verifies a signature that was never produced",
                                    instruction.id
                                ));
                            }
                        }
                        SignatureSource::WrongMessage {
                            signer,
                            signed: signed_message,
                            message,
                        } => {
                            if signed_message == message {
                                return Err(format!(
                                    "instruction {} uses the same message for wrong-message verification",
                                    instruction.id
                                ));
                            }
                            if !signed.contains(&(*signer, *signed_message)) {
                                return Err(format!(
                                    "instruction {} verifies a signature that was never produced",
                                    instruction.id
                                ));
                            }
                        }
                        SignatureSource::WrongKey {
                            signer,
                            verifier,
                            message,
                        } => {
                            if signer == verifier {
                                return Err(format!(
                                    "instruction {} uses the signing key as its wrong key",
                                    instruction.id
                                ));
                            }
                            if !signed.contains(&(*signer, *message)) {
                                return Err(format!(
                                    "instruction {} verifies a signature that was never produced",
                                    instruction.id
                                ));
                            }
                        }
                        SignatureSource::Mutated { signer, message } => {
                            if !signed.contains(&(*signer, *message)) {
                                return Err(format!(
                                    "instruction {} mutates a signature that was never produced",
                                    instruction.id
                                ));
                            }
                        }
                        SignatureSource::KnownAnswer => {}
                    }
                    let _ = message;
                }
                _ => {}
            }
        }
        if payload_bytes > MAX_PAYLOAD_BYTES {
            return Err(format!(
                "materialized payload bytes {payload_bytes} exceed {MAX_PAYLOAD_BYTES}"
            ));
        }
        match self.language {
            Language::Codec => {
                if composed {
                    return Err("codec language cannot compose a runtime".to_owned());
                }
            }
            Language::Routing => {
                if !composed {
                    return Err("routing language never composes a runtime".to_owned());
                }
                if registrations == 0 {
                    return Err("routing language has no codec registrations".to_owned());
                }
            }
            Language::Crypto => {
                if keys.is_empty() {
                    return Err("crypto language derives no keys".to_owned());
                }
            }
        }
        Ok(())
    }
}
