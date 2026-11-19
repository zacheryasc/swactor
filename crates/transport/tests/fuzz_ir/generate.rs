//! Stable seed corpus and bounded state-aware generation for the transport IR.

use super::case::{
    Case, DecoderTag, FixtureType, Instruction, Language, MessageId, Op, SignatureSource, Target,
    Value,
};

pub(crate) fn stable_cases() -> Vec<Case> {
    vec![codec_stable(), routing_stable(), crypto_stable()]
}

pub(crate) fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::with_capacity(count * 3);
    for index in 0..count {
        let base = seed
            .wrapping_add((index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .wrapping_add(1);
        cases.push(generate_codec(base ^ 0x0c0d_ec));
        cases.push(generate_routing(base ^ 0x7007_1a6));
        cases.push(generate_crypto(base ^ 0xc17f_70));
    }
    cases
}

fn codec_stable() -> Case {
    let instructions = vec![
        ins(
            0,
            Op::RegisterEncoder {
                fixture: FixtureType::Number,
            },
        ),
        ins(
            1,
            Op::RegisterSymmetric {
                fixture: FixtureType::Number,
            },
        ),
        ins(
            2,
            Op::Decode {
                tag: DecoderTag::Number,
                bytes: vec![0; 8],
            },
        ),
        ins(
            3,
            Op::RegisterDecoder {
                tag: DecoderTag::Number,
                fixture: FixtureType::Number,
            },
        ),
        ins(
            4,
            Op::Encode {
                value: Value::Number(7),
            },
        ),
        ins(
            5,
            Op::Decode {
                tag: DecoderTag::Number,
                bytes: 7_i64.to_be_bytes().to_vec(),
            },
        ),
        ins(
            6,
            Op::RegisterSymmetric {
                fixture: FixtureType::Blob,
            },
        ),
        ins(
            7,
            Op::Encode {
                value: Value::Blob(vec![1, 2, 3]),
            },
        ),
        ins(
            8,
            Op::Decode {
                tag: DecoderTag::Blob,
                bytes: vec![0, 3, 1, 2, 3],
            },
        ),
        ins(
            9,
            Op::Decode {
                tag: DecoderTag::Blob,
                bytes: vec![0, 4, 1, 2, 3],
            },
        ),
        ins(
            10,
            Op::RegisterSymmetric {
                fixture: FixtureType::Rejecting,
            },
        ),
        ins(
            11,
            Op::Encode {
                value: Value::Rejecting(1),
            },
        ),
        ins(
            12,
            Op::Decode {
                tag: DecoderTag::Rejecting,
                bytes: vec![0],
            },
        ),
        ins(
            13,
            Op::RegisterEncoder {
                fixture: FixtureType::Variant,
            },
        ),
        ins(
            14,
            Op::RegisterDecoder {
                tag: DecoderTag::Variant0,
                fixture: FixtureType::Variant,
            },
        ),
        ins(
            15,
            Op::RegisterDecoder {
                tag: DecoderTag::Variant1,
                fixture: FixtureType::Variant,
            },
        ),
        ins(
            16,
            Op::Encode {
                value: Value::Variant(0),
            },
        ),
        ins(
            17,
            Op::Encode {
                value: Value::Variant(1),
            },
        ),
        ins(
            18,
            Op::Encode {
                value: Value::Variant(2),
            },
        ),
        ins(
            19,
            Op::Decode {
                tag: DecoderTag::Variant0,
                bytes: vec![0],
            },
        ),
        ins(
            20,
            Op::Decode {
                tag: DecoderTag::Variant1,
                bytes: vec![1],
            },
        ),
        ins(
            21,
            Op::Decode {
                tag: DecoderTag::Variant0,
                bytes: vec![2],
            },
        ),
        ins(
            22,
            Op::Encode {
                value: Value::Absent,
            },
        ),
        ins(
            23,
            Op::Decode {
                tag: DecoderTag::Absent,
                bytes: vec![0],
            },
        ),
        ins(
            24,
            Op::EncodeWrongBox {
                declared: FixtureType::Number,
                value: Value::Blob(vec![9]),
            },
        ),
        ins(
            25,
            Op::EncodeWrongBox {
                declared: FixtureType::Blob,
                value: Value::Variant(0),
            },
        ),
        ins(
            26,
            Op::RegisterSymmetric {
                fixture: FixtureType::Number,
            },
        ),
        ins(
            27,
            Op::Encode {
                value: Value::Number(11),
            },
        ),
        ins(
            28,
            Op::RegisterDecoder {
                tag: DecoderTag::Blob,
                fixture: FixtureType::Blob,
            },
        ),
        ins(
            29,
            Op::Decode {
                tag: DecoderTag::Blob,
                bytes: vec![0, 3, 1, 2, 3],
            },
        ),
        ins(
            30,
            Op::Decode {
                tag: DecoderTag::Number,
                bytes: vec![0; 7],
            },
        ),
    ];
    Case {
        language: Language::Codec,
        instructions,
    }
}

fn routing_stable() -> Case {
    let instructions = vec![
        ins(
            0,
            Op::RegisterEncoder {
                fixture: FixtureType::Number,
            },
        ),
        ins(
            1,
            Op::RegisterDecoder {
                tag: DecoderTag::Number,
                fixture: FixtureType::Number,
            },
        ),
        ins(
            2,
            Op::RegisterSymmetric {
                fixture: FixtureType::Blob,
            },
        ),
        ins(3, Op::Compose),
        ins(4, Op::CreateTransport { transport: 0 }),
        ins(5, Op::CreateTransport { transport: 1 }),
        ins(6, Op::SpawnLocal { actor: 0 }),
        ins(
            7,
            Op::BindRoute {
                target: Target::Remote(0),
                transport: 0,
            },
        ),
        ins(
            8,
            Op::BindRoute {
                target: Target::Remote(0),
                transport: 1,
            },
        ),
        ins(
            9,
            Op::SendRemote {
                target: 0,
                value: Value::Number(7),
            },
        ),
        ins(10, Op::Drain { transport: 0 }),
        ins(11, Op::Drain { transport: 1 }),
        ins(
            12,
            Op::RemoveRoute {
                target: Target::Remote(0),
            },
        ),
        ins(
            13,
            Op::SendRemote {
                target: 0,
                value: Value::Number(8),
            },
        ),
        ins(
            14,
            Op::BindRoute {
                target: Target::Remote(1),
                transport: 0,
            },
        ),
        ins(
            15,
            Op::BindRoute {
                target: Target::Remote(2),
                transport: 0,
            },
        ),
        ins(
            16,
            Op::SendRemote {
                target: 1,
                value: Value::Blob(vec![1, 2, 3]),
            },
        ),
        ins(
            17,
            Op::SendRemote {
                target: 2,
                value: Value::Number(9),
            },
        ),
        ins(18, Op::Drain { transport: 0 }),
        ins(19, Op::Drain { transport: 0 }),
        ins(20, Op::DropReceiver { transport: 0 }),
        ins(
            21,
            Op::SendRemote {
                target: 1,
                value: Value::Number(10),
            },
        ),
        ins(
            22,
            Op::BindRoute {
                target: Target::Local(0),
                transport: 1,
            },
        ),
        ins(23, Op::SendLocal { actor: 0 }),
        ins(24, Op::DriveLocal),
        ins(25, Op::ObserveLocal { actor: 0 }),
        ins(26, Op::Drain { transport: 1 }),
        ins(27, Op::Drain { transport: 0 }),
    ];
    Case {
        language: Language::Routing,
        instructions,
    }
}

fn crypto_stable() -> Case {
    let instructions = vec![
        ins(0, Op::DeriveKey { key: 0 }),
        ins(
            1,
            Op::Sign {
                key: 0,
                message: MessageId::Empty,
            },
        ),
        ins(
            2,
            Op::Verify {
                verifier: 0,
                message: MessageId::Empty,
                source: SignatureSource::Same {
                    signer: 0,
                    message: MessageId::Empty,
                },
            },
        ),
        ins(
            3,
            Op::Verify {
                verifier: 0,
                message: MessageId::Empty,
                source: SignatureSource::KnownAnswer,
            },
        ),
        ins(
            4,
            Op::Verify {
                verifier: 0,
                message: MessageId::Empty,
                source: SignatureSource::Mutated {
                    signer: 0,
                    message: MessageId::Empty,
                },
            },
        ),
        ins(5, Op::DeriveKey { key: 1 }),
        ins(
            6,
            Op::Sign {
                key: 1,
                message: MessageId::Hello,
            },
        ),
        ins(
            7,
            Op::Verify {
                verifier: 1,
                message: MessageId::Hello,
                source: SignatureSource::Same {
                    signer: 1,
                    message: MessageId::Hello,
                },
            },
        ),
        ins(
            8,
            Op::Verify {
                verifier: 0,
                message: MessageId::Hello,
                source: SignatureSource::WrongKey {
                    signer: 1,
                    verifier: 0,
                    message: MessageId::Hello,
                },
            },
        ),
        ins(
            9,
            Op::Verify {
                verifier: 1,
                message: MessageId::Binary,
                source: SignatureSource::WrongMessage {
                    signer: 1,
                    signed: MessageId::Hello,
                    message: MessageId::Binary,
                },
            },
        ),
        ins(10, Op::DeriveKey { key: 0 }),
        ins(
            11,
            Op::Sign {
                key: 0,
                message: MessageId::Hello,
            },
        ),
        ins(
            12,
            Op::Verify {
                verifier: 0,
                message: MessageId::Hello,
                source: SignatureSource::Same {
                    signer: 0,
                    message: MessageId::Hello,
                },
            },
        ),
    ];
    Case {
        language: Language::Crypto,
        instructions,
    }
}

fn generate_codec(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut instructions = Vec::new();
    let mut next = 0u32;
    match rng.below(4) {
        0 => push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterSymmetric {
                fixture: FixtureType::Number,
            },
        ),
        1 => push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterEncoder {
                fixture: FixtureType::Number,
            },
        ),
        _ => {
            push_ins(
                &mut instructions,
                &mut next,
                Op::RegisterEncoder {
                    fixture: FixtureType::Number,
                },
            );
            push_ins(
                &mut instructions,
                &mut next,
                Op::RegisterDecoder {
                    tag: DecoderTag::Number,
                    fixture: FixtureType::Number,
                },
            );
        }
    }
    if rng.below(2) == 0 {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterSymmetric {
                fixture: FixtureType::Blob,
            },
        );
    } else {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterEncoder {
                fixture: FixtureType::Blob,
            },
        );
    }
    if rng.below(2) == 0 {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterSymmetric {
                fixture: FixtureType::Rejecting,
            },
        );
    }
    if rng.below(2) == 0 {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterEncoder {
                fixture: FixtureType::Variant,
            },
        );
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterDecoder {
                tag: DecoderTag::Variant0,
                fixture: FixtureType::Variant,
            },
        );
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterDecoder {
                tag: DecoderTag::Variant1,
                fixture: FixtureType::Variant,
            },
        );
    }
    if rng.below(4) == 0 {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterSymmetric {
                fixture: FixtureType::Number,
            },
        );
    }
    if rng.below(4) == 0 {
        push_ins(
            &mut instructions,
            &mut next,
            Op::RegisterDecoder {
                tag: DecoderTag::Blob,
                fixture: FixtureType::Blob,
            },
        );
    }
    for _ in 0..12 {
        let op = match rng.below(4) {
            0 | 3 => Op::Encode {
                value: random_value(&mut rng),
            },
            1 => Op::EncodeWrongBox {
                declared: random_fixture(&mut rng),
                value: random_value(&mut rng),
            },
            _ => Op::Decode {
                tag: random_tag(&mut rng),
                bytes: random_payload(&mut rng),
            },
        };
        push_ins(&mut instructions, &mut next, op);
    }
    Case {
        language: Language::Codec,
        instructions,
    }
}

fn push_ins(instructions: &mut Vec<Instruction>, next: &mut u32, op: Op) {
    instructions.push(ins(*next, op));
    *next += 1;
}

fn generate_routing(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut instructions = vec![
        ins(
            0,
            Op::RegisterEncoder {
                fixture: FixtureType::Number,
            },
        ),
        ins(
            1,
            Op::RegisterDecoder {
                tag: DecoderTag::Number,
                fixture: FixtureType::Number,
            },
        ),
        ins(
            2,
            Op::RegisterSymmetric {
                fixture: FixtureType::Blob,
            },
        ),
        ins(3, Op::Compose),
        ins(4, Op::CreateTransport { transport: 0 }),
        ins(5, Op::CreateTransport { transport: 1 }),
        ins(6, Op::SpawnLocal { actor: 0 }),
    ];
    let mut next = 7u32;
    for _ in 0..20 {
        let op = match rng.below(10) {
            0..=2 => Op::BindRoute {
                target: random_target(&mut rng),
                transport: rng.below(2) as u8,
            },
            3..=5 => Op::SendRemote {
                target: rng.below(3) as u8,
                value: random_value(&mut rng),
            },
            6 => Op::SendLocal { actor: 0 },
            7 => {
                if rng.below(2) == 0 {
                    Op::DriveLocal
                } else {
                    Op::ObserveLocal { actor: 0 }
                }
            }
            8 => Op::Drain {
                transport: rng.below(2) as u8,
            },
            _ => {
                if rng.below(2) == 0 {
                    Op::DropReceiver {
                        transport: rng.below(2) as u8,
                    }
                } else {
                    Op::RemoveRoute {
                        target: random_target(&mut rng),
                    }
                }
            }
        };
        instructions.push(ins(next, op));
        next += 1;
    }
    Case {
        language: Language::Routing,
        instructions,
    }
}

fn generate_crypto(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut instructions = vec![
        ins(0, Op::DeriveKey { key: 0 }),
        ins(1, Op::DeriveKey { key: 1 }),
    ];
    let mut next = 2u32;
    let mut signed: Vec<(u8, MessageId)> = Vec::new();
    for _ in 0..16 {
        match rng.below(4) {
            0 => {
                let key = rng.below(2) as u8;
                let message = random_message(&mut rng);
                instructions.push(ins(next, Op::Sign { key, message }));
                next += 1;
                signed.push((key, message));
            }
            1 if !signed.is_empty() => {
                let index = rng.below(signed.len() as u64) as usize;
                let (signer, message) = signed[index];
                let verifier = if rng.below(2) == 0 {
                    signer
                } else {
                    1 - signer
                };
                instructions.push(ins(
                    next,
                    Op::Verify {
                        verifier,
                        message,
                        source: SignatureSource::Same { signer, message },
                    },
                ));
                next += 1;
            }
            2 if !signed.is_empty() => {
                let index = rng.below(signed.len() as u64) as usize;
                let (signer, message) = signed[index];
                let verifier = 1 - signer;
                instructions.push(ins(
                    next,
                    Op::Verify {
                        verifier,
                        message,
                        source: SignatureSource::WrongKey {
                            signer,
                            verifier,
                            message,
                        },
                    },
                ));
                next += 1;
            }
            3 if !signed.is_empty() => {
                let index = rng.below(signed.len() as u64) as usize;
                let (signer, message) = signed[index];
                instructions.push(ins(
                    next,
                    Op::Verify {
                        verifier: signer,
                        message,
                        source: SignatureSource::Mutated { signer, message },
                    },
                ));
                next += 1;
            }
            _ => {
                let key = rng.below(2) as u8;
                let message = random_message(&mut rng);
                instructions.push(ins(next, Op::Sign { key, message }));
                next += 1;
                signed.push((key, message));
            }
        }
    }
    Case {
        language: Language::Crypto,
        instructions,
    }
}

fn ins(id: u32, op: Op) -> Instruction {
    Instruction { id, op }
}

fn random_fixture(rng: &mut Rng) -> FixtureType {
    match rng.below(5) {
        0 => FixtureType::Number,
        1 => FixtureType::Blob,
        2 => FixtureType::Rejecting,
        3 => FixtureType::Variant,
        _ => FixtureType::Absent,
    }
}

fn random_value(rng: &mut Rng) -> Value {
    match rng.below(5) {
        0 => Value::Number(rng.next() as i64),
        1 => {
            let len = rng.below(9) as usize;
            Value::Blob(
                (0..len)
                    .map(|index| (index as u8).wrapping_add(1))
                    .collect(),
            )
        }
        2 => Value::Rejecting(rng.below(256) as u8),
        3 => Value::Variant(rng.below(3) as u8),
        _ => Value::Absent,
    }
}

fn random_tag(rng: &mut Rng) -> DecoderTag {
    match rng.below(6) {
        0 => DecoderTag::Number,
        1 => DecoderTag::Blob,
        2 => DecoderTag::Rejecting,
        3 => DecoderTag::Variant0,
        4 => DecoderTag::Variant1,
        _ => DecoderTag::Absent,
    }
}

fn random_payload(rng: &mut Rng) -> Vec<u8> {
    let len = rng.below(12) as usize;
    (0..len).map(|_| rng.below(256) as u8).collect()
}

fn random_target(rng: &mut Rng) -> Target {
    if rng.below(4) == 0 {
        Target::Local(0)
    } else {
        Target::Remote(rng.below(3) as u8)
    }
}

fn random_message(rng: &mut Rng) -> MessageId {
    match rng.below(3) {
        0 => MessageId::Empty,
        1 => MessageId::Hello,
        _ => MessageId::Binary,
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next() % bound
        }
    }
}
