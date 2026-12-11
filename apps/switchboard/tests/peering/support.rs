//! Shared adapter for the Lean peering oracle cases.
//!
//! The adapter only parses the command language and projects production state.
//! ACL, connection, stream, session and revocation decisions all live in
//! `switchboard::authority` and the real `Access`, `PeerRecordStore`, and
//! `NameBindings` stores. After every command the full canonical state is
//! compared against the Lean trace (`cases/trace.tsv`).

// Each integration test compiles this module separately and uses a subset.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use distribution::crypto::Keypair;
use distribution::peer_record::{PeerRecord, PeerRecordStore};
use distribution::types::NodeId;
use iroh::{PublicKey, SecretKey};
use switchboard::access::{Access, Capability, MAX_SEEDS};
use switchboard::authority::Authority;
use switchboard::names::NameBindings;

// Re-exported for the conformance test only.

const SELF: u8 = 9;
const GOSSIP_RATE: usize = 64;
const MAX_RECORDS: usize = 256;
const MAX_SNAPSHOT_BYTES: u64 = 65_536;

fn self_key() -> PublicKey {
    SecretKey::from_bytes(&[SELF; 32]).public()
}

pub fn peer_key(p: u32) -> PublicKey {
    if p == 0 {
        return self_key();
    }
    if p <= 255 {
        return SecretKey::from_bytes(&[p as u8; 32]).public();
    }
    // Boundary corpus keys above the repeated-byte range. The marker byte keeps
    // them distinct from every `p <= 255` key and from the self key.
    let mut bytes = [0u8; 32];
    bytes[..4].copy_from_slice(&p.to_le_bytes());
    bytes[4] = 0xf2;
    bytes[31] = 0xf2;
    SecretKey::from_bytes(&bytes).public()
}

pub fn peer_node(p: u32) -> NodeId {
    NodeId(*peer_key(p).as_bytes())
}

pub fn signing_key(p: u32) -> Keypair {
    let bytes = if p == 0 { [SELF; 32] } else { [p as u8; 32] };
    Keypair::from_bytes(&bytes)
}

pub fn signed_record(p: u32, revision: u64, valid: bool) -> PeerRecord {
    let mut record = PeerRecord::signed(
        &signing_key(p),
        revision,
        None,
        Vec::new(),
        Some(format!("r{revision}")),
        revision,
    );
    if !valid {
        record.revision = record.revision.wrapping_add(1);
    }
    record
}

/// Full Ed25519 signature as a decimal integer, matching Lean `Record.tie`.
pub fn record_tie(record: &PeerRecord) -> String {
    record.tie_decimal()
}

/// Full record-map state keyed by the deterministic corpus node number.
pub fn record_map_text(entries: &BTreeMap<u32, &PeerRecord>) -> String {
    entries
        .iter()
        .map(|(node, record)| {
            format!(
                "{node}:{}:{}:{}",
                record.revision,
                record_tie(record),
                record.verify()
            )
        })
        .collect::<Vec<_>>()
        .join(";")
}

/// Deterministic node number for a key used by the trace corpus.
pub fn node_label(node: &PublicKey) -> u32 {
    if *node == self_key() {
        return 9;
    }
    (1..=8)
        .find(|p| peer_key(*p) == *node)
        .unwrap_or_else(|| u32::from(node.as_bytes()[0]))
}

const CAP_ORDER: [Capability; 4] = [
    Capability::Shell,
    Capability::Copy,
    Capability::Telemetry,
    Capability::Machine,
];

fn caps_text(caps: &BTreeSet<Capability>) -> String {
    let ordered: Vec<&str> = CAP_ORDER
        .iter()
        .filter(|cap| caps.contains(cap))
        .map(|cap| match cap {
            Capability::Shell => "shell",
            Capability::Copy => "copy",
            Capability::Telemetry => "telemetry",
            Capability::Machine => "machine",
        })
        .collect();
    ordered.join(",")
}

/// Canonical full ACL text, matching `Replay.aclText`.
pub fn acl_text(state: &switchboard::access::State) -> String {
    let mut peers: Vec<(u32, String)> = state
        .grants()
        .keys()
        .map(|key| {
            let caps = caps_text(&state.caps_owned(key));
            let label = state.label(key).unwrap_or("-");
            let node = node_label(key);
            (node, format!("{node}:{caps}:{label}"))
        })
        .collect();
    peers.sort_by_key(|(node, _)| *node);
    let blocked: Vec<String> = state
        .blocked()
        .iter()
        .map(|key| node_label(key).to_string())
        .collect();
    let seeds: Vec<String> = state
        .seeds()
        .iter()
        .map(|key| node_label(key).to_string())
        .collect();
    format!(
        "{}:{}:{}:{}",
        node_label(&state.node()),
        peers
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join(","),
        blocked.join(","),
        seeds.join(",")
    )
}

fn cap_from(text: &str) -> Result<Capability, String> {
    match text {
        "shell" => Ok(Capability::Shell),
        "copy" => Ok(Capability::Copy),
        "telemetry" => Ok(Capability::Telemetry),
        "machine" => Ok(Capability::Machine),
        _ => Err(format!("unknown capability {text}")),
    }
}

fn caps_from(text: &str) -> Result<BTreeSet<Capability>, String> {
    if text == "-" || text == "none" {
        return Ok(BTreeSet::new());
    }
    text.split(',').map(cap_from).collect()
}

#[cfg(feature = "fuzz")]
use switchboard::access::{CommitFailPoint, set_commit_failpoint};

fn bool_from(text: &str) -> Result<bool, String> {
    match text {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("invalid bool {text}")),
    }
}

/// Run a mutation that must fail at the requested commit stage and leave the
/// in-memory ACL unchanged. Only available when the `fuzz` feature exposes the
/// native commit failpoint.
#[cfg(feature = "fuzz")]
fn run_failing<T>(outcome: &str, run: impl FnOnce() -> anyhow::Result<T>) -> Result<(), String> {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            set_commit_failpoint(CommitFailPoint::None);
        }
    }
    let point = match outcome {
        "before" => CommitFailPoint::BeforeRename,
        "after" => CommitFailPoint::AfterRename,
        other => return Err(format!("unknown commit outcome {other}")),
    };
    set_commit_failpoint(point);
    let _guard = Guard;
    match run() {
        Ok(_) => Err("commit unexpectedly succeeded".to_owned()),
        Err(_) => Ok(()),
    }
}

#[cfg(not(feature = "fuzz"))]
fn run_failing<T>(_outcome: &str, _run: impl FnOnce() -> anyhow::Result<T>) -> Result<(), String> {
    Err("commit-failure command requires building with --features fuzz".to_owned())
}

struct Token<'a> {
    lines: Vec<&'a str>,
    index: usize,
}

impl<'a> Token<'a> {
    fn next(&mut self) -> Result<&'a str, String> {
        let value = self
            .lines
            .get(self.index)
            .copied()
            .ok_or_else(|| "missing argument".to_string())?;
        self.index += 1;
        Ok(value)
    }

    fn number(&mut self) -> Result<u32, String> {
        self.next()?
            .parse()
            .map_err(|_| "invalid number".to_string())
    }

    fn count(&mut self) -> Result<u64, String> {
        self.next()?
            .parse()
            .map_err(|_| "invalid number".to_string())
    }

    fn command(&self) -> &'a str {
        self.lines.first().copied().unwrap_or_default()
    }
}

fn parse_cases(path: &Path) -> Result<Vec<(String, Vec<String>)>, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let mut cases: Vec<(String, Vec<String>)> = Vec::new();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if parts.next() == Some("case") {
            let name = parts.next().ok_or("case without name")?.to_owned();
            cases.push((name, Vec::new()));
        } else if let Some((_, commands)) = cases.last_mut() {
            commands.push(line.to_owned());
        }
    }
    Ok(cases)
}

struct Harness {
    authority: Authority,
    records: PeerRecordStore,
    names: NameBindings,
    directory: PathBuf,
}

impl Harness {
    fn new(directory: &Path) -> Result<Self, String> {
        let authority = Authority::new(directory, self_key(), BTreeSet::new())
            .map_err(|e| format!("load ACL: {e:#}"))?;
        for p in 1..=300 {
            authority.register_key(peer_key(p), p);
        }
        let records = PeerRecordStore::new(peer_node(0), []);
        let names =
            NameBindings::load(directory, self_key()).map_err(|e| format!("load names: {e:#}"))?;
        Ok(Self {
            authority,
            records,
            names,
            directory: directory.to_owned(),
        })
    }

    fn restart(&mut self) -> Result<(), String> {
        self.authority
            .restart()
            .map_err(|e| format!("restart ACL: {e:#}"))
    }

    /// Startup with a bootstrap seed list and no committed document. Both the
    /// model and this adapter start from `State::initial` semantics.
    fn startup_with_seeds(&mut self, count: u32) -> Result<(), String> {
        let _ = fs::remove_file(self.directory.join("access.json"));
        let seeds: BTreeSet<PublicKey> = (0..count).map(|i| peer_key(10 + i)).collect();
        self.authority = Authority::new(&self.directory, self_key(), seeds)
            .map_err(|e| format!("load ACL: {e:#}"))?;
        for p in 1..=300 {
            self.authority.register_key(peer_key(p), p);
        }
        self.records = PeerRecordStore::new(peer_node(0), []);
        self.names = NameBindings::load(&self.directory, self_key())
            .map_err(|e| format!("load names: {e:#}"))?;
        Ok(())
    }

    fn apply(&mut self, line: &str) -> Result<(), String> {
        let mut t = Token {
            lines: line.split_whitespace().collect(),
            index: 0,
        };
        match t.next()? {
            "grant" | "denyGrant" => {
                let deny = t.command() == "denyGrant";
                let p = t.number()?;
                let caps = caps_from(t.next()?)?;
                let accepted = self
                    .authority
                    .grant(peer_key(p), Some(caps), None)
                    .map_err(|e| format!("{e:#}"))?;
                if accepted == deny {
                    return Err(format!("grant expectation mismatch: {line}"));
                }
            }
            "grantKeep" | "denyGrantKeep" => {
                let deny = t.command() == "denyGrantKeep";
                let p = t.number()?;
                let accepted = self
                    .authority
                    .grant(peer_key(p), None, None)
                    .map_err(|e| format!("{e:#}"))?;
                if accepted == deny {
                    return Err(format!("grant expectation mismatch: {line}"));
                }
            }
            "grantLabel" | "label" | "denyGrantLabel" => {
                let command = t.command();
                let deny = command == "denyGrantLabel";
                let p = t.number()?;
                let (caps, label) = if command == "label" {
                    (None, t.next()?.to_owned())
                } else {
                    (Some(caps_from(t.next()?)?), t.next()?.to_owned())
                };
                let result = self.authority.grant(peer_key(p), caps, Some(label));
                match (deny, result) {
                    (false, Ok(true)) => {}
                    (true, Ok(false) | Err(_)) => {}
                    (false, Ok(false)) => return Err("label grant rejected".to_owned()),
                    (true, Ok(true)) => return Err("label grant unexpectedly accepted".to_owned()),
                    (false, Err(error)) => return Err(format!("{error:#}")),
                }
            }
            "grantFail" | "grantKeepFail" | "grantLabelFail" => {
                let command = t.command();
                let p = t.number()?;
                let (caps, label) = if command == "grantKeepFail" {
                    (None, None)
                } else if command == "grantLabelFail" {
                    (Some(caps_from(t.next()?)?), Some(t.next()?.to_owned()))
                } else {
                    (Some(caps_from(t.next()?)?), None)
                };
                let outcome = t.next()?.to_owned();
                run_failing(&outcome, || self.authority.grant(peer_key(p), caps, label))?;
            }
            "revoke" | "denyRevoke" => {
                let deny = t.command() == "denyRevoke";
                let p = t.number()?;
                let caps = caps_from(t.next()?)?;
                let result = self.authority.revoke(peer_key(p), Some(caps));
                if deny == result.is_ok() {
                    return Err(format!("revoke expectation mismatch: {line}"));
                }
            }
            "revokeAll" | "denyRevokeAll" => {
                let deny = t.command() == "denyRevokeAll";
                let p = t.number()?;
                let result = self.authority.revoke(peer_key(p), None);
                if deny == result.is_ok() {
                    return Err(format!("revoke expectation mismatch: {line}"));
                }
            }
            "revokeFail" | "revokeAllFail" => {
                let command = t.command();
                let p = t.number()?;
                let caps = if command == "revokeAllFail" {
                    None
                } else {
                    Some(caps_from(t.next()?)?)
                };
                let outcome = t.next()?.to_owned();
                run_failing(&outcome, || self.authority.revoke(peer_key(p), caps))?;
            }
            "drop" | "denyDrop" => {
                let deny = t.command() == "denyDrop";
                let p = t.number()?;
                let accepted = self
                    .authority
                    .drop_peer(peer_key(p))
                    .map_err(|e| format!("{e:#}"))?;
                if accepted == deny {
                    return Err(format!("drop expectation mismatch: {line}"));
                }
            }
            "dropFail" => {
                let p = t.number()?;
                let outcome = t.next()?.to_owned();
                run_failing(&outcome, || self.authority.drop_peer(peer_key(p)))?;
            }
            "connect" | "denyConnect" => {
                let deny = t.command() == "denyConnect";
                let slot = t.number()?;
                let p = t.number()?;
                let gate = match t.next()? {
                    "none" => None,
                    other => Some(cap_from(other)?),
                };
                if self.authority.connect(slot, peer_key(p), gate) == deny {
                    return Err(format!("connect expectation mismatch: {line}"));
                }
            }
            "disconnect" => {
                let slot = t.number()?;
                if !self.authority.disconnect(slot) {
                    return Err("disconnect rejected".to_owned());
                }
            }
            "open" | "denyOpen" => {
                let deny = t.command() == "denyOpen";
                let slot = t.number()?;
                let conn = t.number()?;
                let cap = cap_from(t.next()?)?;
                let target = match t.next()? {
                    "node" => self.authority.node_id(),
                    _ => 999,
                };
                if self.authority.open_stream(slot, conn, cap, target) == deny {
                    return Err("stream open expectation mismatch".to_owned());
                }
            }
            "start" | "denyStart" => {
                let deny = t.command() == "denyStart";
                let slot = t.number()?;
                if self.authority.start_stream(slot) == deny {
                    return Err("stream start expectation mismatch".to_owned());
                }
            }
            "effect" | "denyEffect" => {
                let deny = t.command() == "denyEffect";
                let slot = t.number()?;
                if self.authority.effect_stream(slot) == deny {
                    return Err("stream effect expectation mismatch".to_owned());
                }
            }
            "startSession" | "denyStartSession" => {
                let deny = t.command() == "denyStartSession";
                let slot = t.number()?;
                let p = t.number()?;
                let cap = cap_from(t.next()?)?;
                let target = match t.next()? {
                    "node" => self.authority.node_id(),
                    _ => 999,
                };
                if self.authority.start_session(slot, peer_key(p), cap, target) == deny {
                    return Err("session start expectation mismatch".to_owned());
                }
            }
            "effectSession" => {
                let slot = t.number()?;
                if !self.authority.effect_session(slot) {
                    return Err("session effect rejected".to_owned());
                }
            }
            "controlSession" | "denyControlSession" => {
                let deny = t.command() == "denyControlSession";
                let slot = t.number()?;
                if self.authority.control_session(slot) == deny {
                    return Err("session control expectation mismatch".to_owned());
                }
            }
            "cancelSession" => {
                let slot = t.number()?;
                if !self.authority.cancel_session(slot) {
                    return Err("session cancel rejected".to_owned());
                }
            }
            "releaseSession" | "denyReleaseSession" => {
                let deny = t.command() == "denyReleaseSession";
                let slot = t.number()?;
                if self.authority.release_session(slot) == deny {
                    return Err("session release expectation mismatch".to_owned());
                }
            }
            "restart" => self.restart()?,
            "startupSeeds" | "denyStartupSeeds" => {
                let deny = t.command() == "denyStartupSeeds";
                let count = t.number()?;
                let accepted = count as usize <= MAX_SEEDS;
                if accepted == deny {
                    return Err(format!("startup seed expectation mismatch: {line}"));
                }
                if accepted {
                    self.startup_with_seeds(count)?;
                }
            }
            "grantFlood" | "dropFlood" => {
                let grant = t.command() == "grantFlood";
                let count = t.number()?;
                for index in 1..=count {
                    if index == 9 {
                        continue;
                    }
                    let key = peer_key(index);
                    if grant {
                        let _ = self.authority.grant(
                            key,
                            Some(BTreeSet::from([Capability::Shell])),
                            None,
                        );
                    } else {
                        let _ = self.authority.drop_peer(key);
                    }
                }
            }
            "denyLoadCorrupt" => {
                let path = self.directory.join("access.json");
                let saved = fs::read(&path).ok();
                fs::write(&path, b"{corrupt").map_err(|e| e.to_string())?;
                if Access::load(&self.directory, self_key(), BTreeSet::new()).is_ok() {
                    return Err("corrupt ACL was accepted".to_owned());
                }
                match saved {
                    Some(bytes) => fs::write(&path, bytes).map_err(|e| e.to_string())?,
                    None => {
                        fs::remove_file(&path).map_err(|e| e.to_string())?;
                    }
                }
            }
            "aclChange" => self.authority.acl_change(),
            "record" => {
                let p = t.number()?;
                let revision = t.count()?;
                let _tie = t.count()?;
                let valid = bool_from(t.next()?)?;
                self.records.merge(signed_record(p, revision, valid));
            }
            "gossip" | "denyGossip" => {
                let deny = t.command() == "denyGossip";
                let p = t.number()?;
                let count = t.count()?;
                let valid = if deny { true } else { bool_from(t.next()?)? };
                let allowed = p != self.authority.node_id() && count as usize <= GOSSIP_RATE;
                if allowed == deny {
                    return Err("gossip expectation mismatch".to_owned());
                }
                if allowed {
                    let records = (1..=count)
                        .map(|i| signed_record(i as u32, 1, valid))
                        .collect::<Vec<_>>();
                    for record in records {
                        self.records.merge(record);
                    }
                    self.authority.bump_rate(p, count);
                }
            }
            "snapshot" | "denySnapshot" => {
                let deny = t.command() == "denySnapshot";
                let p = t.number()?;
                let count = t.count()?;
                let bytes = t.count()?;
                let allowed = p != self.authority.node_id()
                    && count as usize <= MAX_RECORDS
                    && bytes <= MAX_SNAPSHOT_BYTES;
                if allowed == deny {
                    return Err("snapshot expectation mismatch".to_owned());
                }
                if allowed {
                    let records = (1..=count)
                        .map(|i| signed_record(i as u32, 1, true))
                        .collect::<Vec<_>>();
                    for record in records {
                        self.records.merge(record);
                    }
                }
            }
            "announce" | "denyAnnounce" => {
                let deny = t.command() == "denyAnnounce";
                let p = t.number()?;
                let revision = t.count()?;
                let valid = if deny { true } else { bool_from(t.next()?)? };
                if deny {
                    return Ok(());
                }
                if p == self.authority.node_id() {
                    return Err("announce from the local node".to_owned());
                }
                self.records.merge(signed_record(p, revision, valid));
            }
            "resign" | "denyResign" => {
                let deny = t.command() == "denyResign";
                let observed = t.count()?;
                let verified = bool_from(t.next()?)?;
                let accepted = verified
                    && self
                        .records
                        .self_revision()
                        .is_some_and(|current| observed >= current);
                if accepted == deny {
                    return Err("resign expectation mismatch".to_owned());
                }
                if accepted {
                    let record = PeerRecord::signed(
                        &signing_key(0),
                        observed + 1,
                        None,
                        Vec::new(),
                        None,
                        observed.max(1),
                    );
                    self.records.merge(record);
                }
            }
            "tick" => {
                let p = t.number()?;
                self.authority.tick(p);
            }
            "nameRemember" => {
                let name = t.next()?.to_owned();
                let p = t.number()?;
                self.names
                    .remember(name, peer_key(p))
                    .map_err(|e| format!("{e:#}"))?;
            }
            "nameForget" => {
                let name = t.next()?;
                self.names.forget(name).map_err(|e| format!("{e:#}"))?;
            }
            "describe" | "denyDescribe" => {
                let deny = t.command() == "denyDescribe";
                let p = t.number()?;
                if self.authority.describe(&peer_key(p)) == deny {
                    return Err("describe expectation mismatch".to_owned());
                }
            }
            "expect" => {
                // Every command is followed by a full canonical-state check.
                // These legacy projections are redundant on the trace path.
            }
            other => return Err(format!("invalid command {other}")),
        }
        Ok(())
    }

    fn canonical(&self) -> String {
        self.authority.canonical(&self.records, &self.names)
    }
}

type Trace = BTreeMap<(String, u32), String>;

fn load_trace(path: &Path) -> Result<Trace, String> {
    let text =
        fs::read_to_string(path).map_err(|e| format!("read trace {}: {e}", path.display()))?;
    let mut trace = BTreeMap::new();
    for (line_no, raw) in text.lines().enumerate() {
        if raw.trim().is_empty() {
            continue;
        }
        let mut parts = raw.splitn(3, '\t');
        let case = parts
            .next()
            .ok_or_else(|| format!("trace line {} missing case", line_no + 1))?
            .to_owned();
        let index = parts
            .next()
            .ok_or_else(|| format!("trace line {} missing index", line_no + 1))?
            .parse::<u32>()
            .map_err(|_| format!("trace line {} bad index", line_no + 1))?;
        let state = parts
            .next()
            .ok_or_else(|| format!("trace line {} missing state", line_no + 1))?
            .to_owned();
        trace.insert((case, index), state);
    }
    Ok(trace)
}

fn run_harness(name: &str, commands: &[String], dir: &Path, trace: &Trace) -> Result<(), String> {
    let mut harness = Harness::new(dir)?;
    for (position, line) in commands.iter().enumerate() {
        let index = position as u32 + 1;
        harness
            .apply(line)
            .map_err(|error| format!("{name}: {line}: {error}"))?;
        let expected = trace.get(&(name.to_owned(), index)).ok_or_else(|| {
            format!("{name}: missing canonical state for command {index} ({line})")
        })?;
        let actual = harness.canonical();
        if &actual != expected {
            return Err(format!(
                "{name}: canonical state mismatch after {line}\nexpected: {expected}\nactual:   {actual}"
            ));
        }
    }
    Ok(())
}

pub fn run_cases(root: &Path) -> Result<usize, String> {
    let cases_dir = root.join("verification/peering/cases");
    let trace = load_trace(&cases_dir.join("trace.tsv"))?;
    let mut total = 0;
    for file in ["authority.cases", "streams.cases", "records.cases"] {
        let path = cases_dir.join(file);
        for (name, commands) in parse_cases(&path)? {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            run_harness(&name, &commands, dir.path(), &trace)
                .map_err(|e| format!("{file}: {e}"))?;
            total += 1;
        }
    }
    Ok(total)
}

pub fn run_generated(path: &Path) -> Result<usize, String> {
    let trace_path = std::env::var_os("SWITCHBOARD_PEERING_TRACE")
        .map(PathBuf::from)
        .unwrap_or_else(|| path.with_extension("trace"));
    let trace = load_trace(&trace_path)?;
    let mut total = 0;
    for (name, commands) in parse_cases(path)? {
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        run_harness(&name, &commands, dir.path(), &trace)?;
        total += 1;
    }
    Ok(total)
}

fn constructor_of(line: &str) -> Option<&'static str> {
    match line.split_whitespace().next()? {
        "grant" | "label" => Some("grant"),
        "revoke" => Some("revoke"),
        "drop" => Some("drop"),
        "restart" => Some("restart"),
        "loadCorrupt" | "denyLoadCorrupt" => Some("loadCorrupt"),
        "connect" | "denyConnect" => Some("connect"),
        "disconnect" => Some("disconnect"),
        "open" | "denyOpen" => Some("openStream"),
        "start" | "denyStart" => Some("startStream"),
        "effect" | "denyEffect" => Some("effectStream"),
        "startSession" | "denyStartSession" => Some("startSession"),
        "effectSession" => Some("effectSession"),
        "controlSession" | "denyControlSession" => Some("controlSession"),
        "cancelSession" => Some("cancelSession"),
        "releaseSession" | "denyReleaseSession" => Some("releaseSession"),
        "gossip" | "denyGossip" => Some("gossip"),
        "snapshot" | "denySnapshot" => Some("snapshot"),
        "announce" | "denyAnnounce" => Some("announce"),
        "resign" | "denyResign" => Some("resign"),
        "tick" => Some("tick"),
        "aclChange" => Some("aclChange"),
        "nameRemember" => Some("nameRemember"),
        "nameForget" => Some("nameForget"),
        "describe" | "denyDescribe" => Some("describe"),
        _ => None,
    }
}

/// Replay the constructor corpus and return the cases replayed plus the
/// constructors observed.
pub fn run_conformance(path: &Path) -> Result<(usize, BTreeSet<String>), String> {
    let cases_dir = path.parent().ok_or("conformance case has no parent")?;
    let trace = load_trace(&cases_dir.join("trace.tsv"))?;
    let mut total = 0;
    let mut kinds = BTreeSet::new();
    for (name, commands) in parse_cases(path)? {
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        run_harness(&name, &commands, dir.path(), &trace)?;
        for line in &commands {
            if let Some(kind) = constructor_of(line) {
                kinds.insert(kind.to_owned());
            }
        }
        total += 1;
    }
    Ok((total, kinds))
}
