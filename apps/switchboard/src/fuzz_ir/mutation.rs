//! Mutation and splice campaigns over saved behavioral cases.
//!
//! These lanes are deliberately weaker than the generators: they do not claim
//! oracle success for mutated histories, only that no panic, hang, or torn
//! state surfaces. That is the property a byte-level fuzzer would check.

use super::access;
use super::records;
use super::support::{self, Random};
use super::{SavedCase, build_cases, failed_case, number};

#[test]
fn mutation_campaign() {
    support::install_mint(|engine| engine.task_spawner());
    let iterations = number("SWITCHBOARD_COMPONENT_FUZZ_MUTATIONS", 64, 65_536) as usize;
    let seed = number(
        "SWITCHBOARD_COMPONENT_FUZZ_MUTATION_SEED",
        0x6d75_7461,
        u64::MAX,
    );
    let kinds: Option<std::collections::BTreeSet<String>> =
        std::env::var("SWITCHBOARD_COMPONENT_FUZZ_MUTATION_KINDS")
            .ok()
            .map(|value| value.split(',').map(str::to_owned).collect());
    let mut random = Random(seed | 1);
    let seeds = build_cases(seed, 2, 2);
    let values: Vec<serde_json::Value> = seeds
        .iter()
        .filter_map(|case| serde_json::to_value(case).ok())
        .filter(|value| {
            kinds.as_ref().is_none_or(|kinds| {
                value
                    .get("program")
                    .and_then(|program| program.get("kind"))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|kind| kinds.contains(kind))
            })
        })
        .collect();
    assert!(!values.is_empty(), "mutation seeds were empty");
    let mut signatures = std::collections::BTreeSet::new();
    let mut attempted = 0usize;
    let mut completed = 0usize;
    let mut rejected = 0usize;
    for _ in 0..iterations {
        let mut value = values[random.below(values.len())].clone();
        let mut changed = mutate_saved(&mut value, &mut random);
        if !changed || random.below(4) == 0 {
            let other = values[random.below(values.len())].clone();
            changed |= splice_saved(&mut value, &other, &mut random);
        }
        if !changed {
            continue;
        }
        let Ok(case) = serde_json::from_value::<SavedCase>(value) else {
            continue;
        };
        if case.validate().is_err() {
            continue;
        }
        attempted += 1;
        match case.execute() {
            Ok(observation) => {
                completed += 1;
                signatures.insert(format!("{observation:?}"));
            }
            Err(failure) if failure.invariant == "unsupported_capability" => {}
            Err(failure) if failure.invariant == "execution_panic" => failed_case(&case, &failure),
            // A mutation can realize a history the language rejects
            // semantically; only a panic (or an oracle claim) is a finding.
            Err(_) => rejected += 1,
        }
    }
    eprintln!(
        "switchboard mutation: attempted={attempted}, completed={completed}, rejected={rejected}, novel_observations={}",
        signatures.len(),
    );
    assert!(
        attempted > 0,
        "mutation campaign produced no executable cases"
    );
}

#[test]
fn peering_language_mutations_do_not_panic() {
    let iterations = number("SWITCHBOARD_PEERING_MUTATIONS", 64, 65_536) as usize;
    let mut random = Random(0x7065_6572_6d75 | 1);
    // Directed flood seeds are covered by the deterministic languages; running
    // them for every mutant would turn this lane into an fsync benchmark.
    let access_seeds: Vec<_> = access::seeds()
        .into_iter()
        .filter(|case| {
            !case.ops.iter().any(|op| {
                matches!(
                    op,
                    access::Op::FloodPeers { .. } | access::Op::FloodBlocked { .. }
                )
            })
        })
        .collect();
    let records_seeds = records::seeds();
    assert!(!access_seeds.is_empty() && !records_seeds.is_empty());
    for _ in 0..iterations {
        let mut access_case = access_seeds[random.below(access_seeds.len())].clone();
        mutate_access_case(&mut access_case, &mut random);
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| access::run(&access_case)))
            .is_err()
        {
            panic!("access mutation panicked: {access_case:?}");
        }

        let mut records_case = records_seeds[random.below(records_seeds.len())].clone();
        mutate_records_case(&mut records_case, &mut random);
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| records::run(&records_case)))
            .is_err()
        {
            panic!("records mutation panicked: {records_case:?}");
        }
    }
}

fn ops_array(value: &serde_json::Value) -> Option<&Vec<serde_json::Value>> {
    let case = value.get("program")?.get("case")?;
    case.get("ops").or_else(|| case.get("steps"))?.as_array()
}

fn ops_array_mut(value: &mut serde_json::Value) -> Option<&mut Vec<serde_json::Value>> {
    let case = value.get_mut("program")?.get_mut("case")?;
    let entries = case.as_object_mut()?;
    let key = if entries.contains_key("ops") {
        "ops"
    } else {
        "steps"
    };
    entries.get_mut(key)?.as_array_mut()
}

fn mutate_saved(value: &mut serde_json::Value, random: &mut Random) -> bool {
    match random.below(8) {
        0..=3 => mutate_ops(value, random),
        4..=5 => mutate_scalar(value, random),
        _ => mutate_bytes(value, random),
    }
}

fn mutate_ops(value: &mut serde_json::Value, random: &mut Random) -> bool {
    let Some(ops) = ops_array_mut(value) else {
        return false;
    };
    if ops.is_empty() {
        return false;
    }
    match random.below(4) {
        0 => {
            let index = random.below(ops.len());
            ops.remove(index);
        }
        1 => {
            let index = random.below(ops.len());
            let copy = ops[index].clone();
            ops.insert(index, copy);
        }
        2 => {
            if ops.len() < 2 {
                return false;
            }
            let a = random.below(ops.len());
            let b = random.below(ops.len());
            ops.swap(a, b);
        }
        _ => {
            let cut = random.below(ops.len()).max(1);
            ops.truncate(cut);
        }
    }
    true
}

fn mutate_scalar(value: &mut serde_json::Value, random: &mut Random) -> bool {
    const NUMBERS: [u64; 18] = [
        0, 1, 2, 3, 4, 8, 16, 17, 32, 33, 64, 127, 128, 129, 255, 256, 257, 1024,
    ];
    const STRINGS: [&str; 12] = [
        "",
        "admin",
        "grant",
        "revoke",
        "drop",
        "shell",
        "copy",
        "telemetry",
        "machine",
        "node",
        "-",
        "desk",
    ];
    match value {
        serde_json::Value::Number(_) if random.below(3) == 0 => {
            *value = serde_json::Value::from(NUMBERS[random.below(NUMBERS.len())]);
            true
        }
        serde_json::Value::String(_) if random.below(3) == 0 => {
            let text = if random.below(8) == 0 {
                "x".repeat(129)
            } else {
                STRINGS[random.below(STRINGS.len())].to_owned()
            };
            *value = serde_json::Value::from(text);
            true
        }
        serde_json::Value::Array(items) if !items.is_empty() => {
            let index = random.below(items.len());
            mutate_scalar(&mut items[index], random)
        }
        serde_json::Value::Object(entries) if !entries.is_empty() => {
            let index = random.below(entries.len());
            mutate_scalar(entries.values_mut().nth(index).expect("index"), random)
        }
        _ => false,
    }
}

fn mutate_bytes(value: &mut serde_json::Value, random: &mut Random) -> bool {
    match value {
        serde_json::Value::Array(items)
            if !items.is_empty() && items.iter().all(|v| v.as_u64().is_some_and(|n| n <= 255)) =>
        {
            match random.below(3) {
                0 => {
                    let index = random.below(items.len());
                    items[index] = serde_json::Value::from(random.below(256) as u64);
                }
                1 => {
                    items.pop();
                }
                _ => items.push(serde_json::Value::from(random.below(256) as u64)),
            }
            true
        }
        serde_json::Value::Array(items) => items.iter_mut().any(|v| mutate_bytes(v, random)),
        serde_json::Value::Object(entries) => entries.values_mut().any(|v| mutate_bytes(v, random)),
        _ => false,
    }
}

fn splice_saved(
    value: &mut serde_json::Value,
    other: &serde_json::Value,
    random: &mut Random,
) -> bool {
    if value.get("program").and_then(|p| p.get("kind"))
        != other.get("program").and_then(|p| p.get("kind"))
    {
        return false;
    }
    let Some(right) = ops_array(other) else {
        return false;
    };
    if right.len() < 2 {
        return false;
    }
    let Some(left) = ops_array_mut(value) else {
        return false;
    };
    if left.len() < 2 {
        return false;
    }
    let cut = random.below(left.len()).max(1);
    let start = random.below(right.len());
    left.truncate(cut);
    left.extend(right[start..].iter().cloned());
    true
}

fn mutate_access_case(case: &mut access::Case, random: &mut Random) {
    if case.ops.is_empty() {
        case.ops.push(access::Op::Load);
    }
    let index = random.below(case.ops.len());
    case.ops[index] = match random.below(10) {
        0 => access::Op::Load,
        1 => access::Op::Grant {
            peer: 1 + random.below(8) as u8,
            caps: random.below(16) as u8,
            label: random.below(6) as u8,
        },
        2 => access::Op::Revoke {
            peer: 1 + random.below(8) as u8,
            caps: random.below(16) as u8,
        },
        3 => access::Op::Drop {
            peer: 1 + random.below(8) as u8,
        },
        4 => access::Op::Corrupt,
        5 => access::Op::Unreadable,
        6 => access::Op::Restart,
        7 => access::Op::Inspect,
        8 => access::Op::ParseCaps {
            text: random.below(8) as u8,
        },
        _ => access::Op::ReadOnly {
            enabled: random.below(2) == 0,
        },
    };
}

fn mutate_records_case(case: &mut records::Case, random: &mut Random) {
    if case.ops.is_empty() {
        case.ops.push(records::Op::Inspect);
    }
    let index = random.below(case.ops.len());
    case.ops[index] = match random.below(5) {
        0 => records::Op::Record {
            peer: 1 + random.below(4) as u8,
            revision: random.below(20) as u64,
            tamper: random.below(7) as u8,
        },
        1 => records::Op::Resign {
            revision: random.below(20) as u64,
            verified: random.below(2) == 0,
        },
        2 => records::Op::SelfLocal {
            revision: random.below(20) as u64,
            valid: random.below(2) == 0,
        },
        3 => records::Op::Batch {
            count: random.below(4) as u16,
            tamper: random.below(7) as u8,
        },
        _ => records::Op::Inspect,
    };
}
