//! Deterministic endpoint advertisement masking programs.
//!
//! The model derives the expected surviving relay/direct addresses from the
//! mask contract; the executor calls the real `advertised_endpoint` and
//! `EndpointAddrMask::parse`.

use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddr};

use super::{Failure, support};

const MAX_OPS: usize = 24;
const MAX_RELAYS: usize = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub seed: u64,
    #[serde(default)]
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Mask {
        key: u8,
        relays: u8,
        direct: u8,
        mask: MaskSpec,
    },
    Parse {
        text: String,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MaskSpec {
    Full,
    RelayOnly,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MaskObservation {
    pub mask: String,
    pub relay_urls: Vec<String>,
    pub direct_addrs: Vec<String>,
    pub rejection: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ParseObservation {
    pub text: String,
    pub parsed: Option<String>,
    pub rejection: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub ops: Vec<OpObservation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OpObservation {
    Mask(MaskObservation),
    Parse(ParseObservation),
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("advertisement case exceeds {MAX_OPS} operations"));
        }
        for op in &self.ops {
            match op {
                Op::Mask { relays, direct, .. } => {
                    if *relays as usize > MAX_RELAYS {
                        return Err("advertisement relays exceed limit".to_owned());
                    }
                    if *direct > 4 {
                        return Err("advertisement direct addresses exceed limit".to_owned());
                    }
                }
                Op::Parse { text } => {
                    if text.len() > 64 {
                        return Err("advertisement parse text exceeds 64 bytes".to_owned());
                    }
                }
            }
        }
        Ok(())
    }

    pub fn coverage_requirements(&self) -> Vec<String> {
        if self.ops.is_empty() {
            Vec::new()
        } else {
            vec!["driver.advertisement".to_owned()]
        }
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        self.validate().map_err(Failure::invalid)?;
        let ops = self
            .ops
            .iter()
            .map(|op| match op {
                Op::Mask {
                    key,
                    relays,
                    direct,
                    mask,
                } => {
                    let endpoint = endpoint(*key, *relays, *direct);
                    let masked = crate::endpoint_advertisement::advertised_endpoint(
                        endpoint,
                        match mask {
                            MaskSpec::Full => crate::EndpointAddrMask::Full,
                            MaskSpec::RelayOnly => crate::EndpointAddrMask::RelayOnly,
                        },
                    );
                    let observation = match masked {
                        Ok(addr) => MaskObservation {
                            mask: mask_name(*mask).to_owned(),
                            relay_urls: addr
                                .relay_urls()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>(),
                            direct_addrs: addr.ip_addrs().map(ToString::to_string).collect(),
                            rejection: None,
                        },
                        Err(error) => MaskObservation {
                            mask: mask_name(*mask).to_owned(),
                            relay_urls: Vec::new(),
                            direct_addrs: Vec::new(),
                            rejection: Some(normalize(&error)),
                        },
                    };
                    OpObservation::Mask(observation)
                }
                Op::Parse { text } => {
                    let parsed = crate::EndpointAddrMask::parse(text);
                    OpObservation::Parse(ParseObservation {
                        text: text.clone(),
                        parsed: parsed.as_ref().ok().map(|mask| mask.as_str().to_owned()),
                        rejection: parsed.err().map(|error| normalize(&error)),
                    })
                }
            })
            .collect();
        Ok(Observation { ops })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.ops.len() != self.ops.len() {
            return Err(Failure::model(
                "driver.advertisement",
                "observation-arity",
                format!(
                    "expected {} observations, got {}",
                    self.ops.len(),
                    observation.ops.len()
                ),
            ));
        }
        for (index, (op, observed)) in self.ops.iter().zip(&observation.ops).enumerate() {
            match (op, observed) {
                (
                    Op::Mask {
                        key,
                        relays,
                        direct,
                        mask,
                    },
                    OpObservation::Mask(observed),
                ) => {
                    let endpoint = endpoint(*key, *relays, *direct);
                    let expected_relays = endpoint
                        .relay_urls()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>();
                    let expected_direct = endpoint
                        .ip_addrs()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>();
                    match mask {
                        MaskSpec::Full => {
                            if observed.rejection.is_some()
                                || observed.relay_urls != expected_relays
                                || observed.direct_addrs != expected_direct
                            {
                                return Err(Failure::model(
                                    "driver.advertisement",
                                    "full-mask-preserves",
                                    format!(
                                        "op {index}: full mask changed endpoint: {observed:?}"
                                    ),
                                ));
                            }
                        }
                        MaskSpec::RelayOnly => {
                            if expected_relays.is_empty() {
                                if observed.rejection.is_none() {
                                    return Err(Failure::model(
                                        "driver.advertisement",
                                        "missing-relay-rejected",
                                        format!(
                                            "op {index}: relay-only without relay was accepted"
                                        ),
                                    ));
                                }
                            } else if observed.rejection.is_some()
                                || observed.direct_addrs.len() != 0
                                || observed.relay_urls != expected_relays
                            {
                                return Err(Failure::model(
                                    "driver.advertisement",
                                    "relay-only-mask",
                                    format!(
                                        "op {index}: relay-only must drop direct addresses and preserve relays: {observed:?}"
                                    ),
                                ));
                            }
                        }
                    }
                }
                (Op::Parse { text }, OpObservation::Parse(observed)) => {
                    let parsed = crate::EndpointAddrMask::parse(text);
                    match parsed {
                        Ok(mask) => {
                            if observed.parsed.as_deref() != Some(mask.as_str())
                                || observed.rejection.is_some()
                            {
                                return Err(Failure::model(
                                    "driver.advertisement",
                                    "mask-parse",
                                    format!("op {index}: {text:?} parsed unexpectedly: {observed:?}"),
                                ));
                            }
                        }
                        Err(_) => {
                            if observed.parsed.is_some() || observed.rejection.is_none() {
                                return Err(Failure::model(
                                    "driver.advertisement",
                                    "mask-parse-rejection",
                                    format!("op {index}: {text:?} was accepted: {observed:?}"),
                                ));
                            }
                        }
                    }
                }
                _ => return Err(Failure::invalid("advertisement observation kind mismatch")),
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Case> {
        let mut cases = Vec::new();
        for index in 0..self.ops.len() {
            let mut ops = self.ops.clone();
            ops.remove(index);
            cases.push(Case {
                seed: self.seed,
                ops,
            });
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Mask {
                    key,
                    relays,
                    direct,
                    mask,
                } => {
                    if *relays > 0 {
                        let mut ops = self.ops.clone();
                        ops[index] = Op::Mask {
                            key: *key,
                            relays: relays - 1,
                            direct: *direct,
                            mask: *mask,
                        };
                        cases.push(Case {
                            seed: self.seed,
                            ops,
                        });
                    }
                    if *direct > 0 {
                        let mut ops = self.ops.clone();
                        ops[index] = Op::Mask {
                            key: *key,
                            relays: *relays,
                            direct: direct - 1,
                            mask: *mask,
                        };
                        cases.push(Case {
                            seed: self.seed,
                            ops,
                        });
                    }
                }
                Op::Parse { text } if !text.is_empty() => {
                    let mut ops = self.ops.clone();
                    ops[index] = Op::Parse {
                        text: text[..text.len().saturating_sub(1)].to_owned(),
                    };
                    cases.push(Case {
                        seed: self.seed,
                        ops,
                    });
                }
                Op::Parse { .. } => {}
            }
        }
        cases
    }
}

fn mask_name(mask: MaskSpec) -> &'static str {
    match mask {
        MaskSpec::Full => "full",
        MaskSpec::RelayOnly => "relay-only",
    }
}

fn endpoint(key: u8, relays: u8, direct: u8) -> iroh::EndpointAddr {
    let mut endpoint = iroh::EndpointAddr::new(
        iroh::SecretKey::from_bytes(&[key; 32]).public(),
    );
    for index in 0..relays.min(MAX_RELAYS as u8) {
        let url = format!("http://relay-{}-{index}.example.com", key % 7)
            .parse::<iroh::RelayUrl>()
            .expect("deterministic advertisement relay URL");
        endpoint = endpoint.with_relay_url(url);
    }
    for index in 0..direct.min(4) {
        let port = 7000 + u16::from(key) * 4 + u16::from(index);
        endpoint = endpoint.with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
    }
    endpoint
}

fn normalize(error: &str) -> String {
    if error.contains("requires an endpoint relay URL") {
        "missing-relay".to_owned()
    } else if error.contains("unsupported") {
        "unsupported-value".to_owned()
    } else {
        error.chars().take(96).collect()
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    let stable = [
        vec![
            Op::Mask {
                key: 9,
                relays: 1,
                direct: 2,
                mask: MaskSpec::Full,
            },
            Op::Mask {
                key: 9,
                relays: 1,
                direct: 2,
                mask: MaskSpec::RelayOnly,
            },
        ],
        vec![
            Op::Mask {
                key: 7,
                relays: 0,
                direct: 1,
                mask: MaskSpec::RelayOnly,
            },
            Op::Mask {
                key: 7,
                relays: 0,
                direct: 1,
                mask: MaskSpec::Full,
            },
        ],
        vec![
            Op::Parse {
                text: "full".to_owned(),
            },
            Op::Parse {
                text: "".to_owned(),
            },
            Op::Parse {
                text: "relay-only".to_owned(),
            },
            Op::Parse {
                text: "RELAY".to_owned(),
            },
            Op::Parse {
                text: "bogus".to_owned(),
            },
        ],
        vec![
            Op::Mask {
                key: 3,
                relays: 2,
                direct: 0,
                mask: MaskSpec::RelayOnly,
            },
            Op::Mask {
                key: 3,
                relays: 2,
                direct: 0,
                mask: MaskSpec::Full,
            },
        ],
    ];
    for (index, ops) in stable.into_iter().enumerate() {
        cases.push(Case {
            seed: support::mix(seed, 0x55, index as u64),
            ops,
        });
    }
    let mut random = support::Random(support::mix(seed, 0x56, 0));
    for generated in 0..count {
        let mut ops = Vec::new();
        for _ in 0..1 + random.pick(4) {
            if random.boolean() {
                ops.push(Op::Mask {
                    key: random.byte(),
                    relays: (random.byte() % 3) as u8,
                    direct: (random.byte() % 3) as u8,
                    mask: if random.boolean() {
                        MaskSpec::Full
                    } else {
                        MaskSpec::RelayOnly
                    },
                });
            } else {
                let text = ["", "full", "relay", "relay_only", "none", "bogus"][random.pick(6)];
                ops.push(Op::Parse {
                    text: text.to_owned(),
                });
            }
        }
        cases.push(Case {
            seed: support::mix(seed, 0x57, generated as u64),
            ops,
        });
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupted_relay_mask_history_is_rejected_and_minimized() {
        crate::fuzz_ir::support::install_factory(|| {
            let parts = swactor::runtime::RuntimeParts::new(
                swactor::runtime::RuntimeConfig::default(),
            )
            .with_extension(std::sync::Arc::new(swactor::std::StdExtension::new()));
            let runtime = parts.runtime().clone();
            let engine = swactor_engine::Engine::new(
                parts,
                swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default())
                    .expect("fixture backend"),
            )
            .expect("fixture engine");
            let tasks = engine.task_spawner();
            (engine, tasks, runtime)
        });
        let case = Case {
            seed: 5,
            ops: vec![
                Op::Mask {
                    key: 9,
                    relays: 1,
                    direct: 2,
                    mask: MaskSpec::RelayOnly,
                },
                Op::Mask {
                    key: 9,
                    relays: 1,
                    direct: 2,
                    mask: MaskSpec::Full,
                },
            ],
        };
        let corrupt = |case: &Case| -> Result<(), Failure> {
            let mut observation = case.run()?;
            let mut corrupted = false;
            for op in &mut observation.ops {
                if let OpObservation::Mask(mask) = op
                    && mask.mask == "relay-only"
                    && mask.rejection.is_none()
                {
                    mask.direct_addrs.push("127.0.0.1:1".to_owned());
                    corrupted = true;
                    break;
                }
            }
            if !corrupted {
                return Ok(());
            }
            case.check(&observation)
        };
        let failure = corrupt(&case).expect_err("dropping observed direct addresses passes");
        let saved = crate::fuzz_ir::SavedCase::new(1, crate::fuzz_ir::Program::Advertisement(case.clone()));
        let reduced = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Advertisement(case) = &candidate.program else {
                panic!("shrink changed language")
            };
            corrupt(case)
        });
        let crate::fuzz_ir::Program::Advertisement(reduced_case) = reduced.program else {
            panic!("shrink changed language")
        };
        reduced_case.validate().unwrap();
        assert!(reduced_case.ops.len() < case.ops.len());
        assert_eq!(
            corrupt(&reduced_case).unwrap_err().invariant,
            "driver.advertisement"
        );
        let mut without_mask = case.clone();
        without_mask.ops.remove(0);
        assert!(corrupt(&without_mask).is_ok());
    }
}
