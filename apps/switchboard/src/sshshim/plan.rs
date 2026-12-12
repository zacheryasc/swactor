//! Plan assembly and the tier ladder. Lane B owns this file until the
//! integration owner takes it for phase-3 preflight.
//!
//! `build` is the only entry point. It parses argv, loads the effective host,
//! resolves the destination against pinned names or a bracketed node key,
//! scans required capabilities, then decides a tier. `decide_with` is pure
//! apart from the injected [`Probes`], which keeps the §2.2 matrix testable.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use iroh::PublicKey;
use serde_json::Value;

use super::capability::{self, ScanContext};
use super::config;
use super::features::{self, FeatureSet};
use super::{
    CapabilityId, EffectiveHost, ExplainLine, Family, ParsedInvocation, Plan, PlanError, Role,
    Target, Tier,
};

/// Pinned aliases from the operator's state file. The file is read without
/// the daemon's identity: only the `names` mapping matters for routing.
#[derive(Clone, Debug, Default)]
pub struct Names {
    entries: BTreeMap<String, PublicKey>,
}

impl Names {
    pub fn load_default() -> Result<Self, PlanError> {
        let mut names = Self::default();
        for path in names_paths() {
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(PlanError::Other(format!(
                        "read name bindings {}: {error}",
                        path.display()
                    )));
                }
            };
            names.merge(Self::from_json(&bytes, &path)?)?;
        }
        Ok(names)
    }

    pub fn from_json(bytes: &[u8], source: &Path) -> Result<Self, PlanError> {
        let value: Value = serde_json::from_slice(bytes).map_err(|error| {
            PlanError::Other(format!("parse name bindings {}: {error}", source.display()))
        })?;
        let Value::Object(mut document) = value else {
            return Err(PlanError::Other(format!(
                "name bindings {} are not a JSON object",
                source.display()
            )));
        };
        let mut names = Self::default();
        match document.remove("names") {
            Some(Value::Object(entries)) => {
                for (name, value) in entries {
                    names.insert_json(name, value, source)?;
                }
            }
            Some(_) => {
                return Err(PlanError::Other(format!(
                    "name bindings {} have a non-object `names` field",
                    source.display()
                )));
            }
            None => {
                for (name, value) in document {
                    if matches!(
                        name.as_str(),
                        "version" | "node" | "operator" | "peers" | "blocked" | "generation"
                    ) {
                        continue;
                    }
                    if value.is_string() {
                        names.insert_json(name, value, source)?;
                    }
                }
            }
        }
        Ok(names)
    }

    fn insert_json(&mut self, name: String, value: Value, source: &Path) -> Result<(), PlanError> {
        let Some(text) = value.as_str() else {
            return Err(PlanError::Other(format!(
                "name binding {name:?} in {} is not a string",
                source.display()
            )));
        };
        let key = text.parse::<PublicKey>().map_err(|error| {
            PlanError::Other(format!(
                "name binding {name:?} in {} is not a public key: {error}",
                source.display()
            ))
        })?;
        if name.is_empty() || name.len() > 256 {
            return Err(PlanError::Other(format!(
                "invalid device name in {}",
                source.display()
            )));
        }
        self.entries.insert(name, key);
        Ok(())
    }

    fn merge(&mut self, other: Self) -> Result<(), PlanError> {
        for (name, key) in other.entries {
            if let Some(existing) = self.entries.get(&name) {
                if *existing != key {
                    return Err(PlanError::Other(format!(
                        "name {name:?} is pinned to two different nodes"
                    )));
                }
            } else {
                self.entries.insert(name, key);
            }
        }
        Ok(())
    }

    pub fn lookup(&self, name: &str) -> Option<(&str, PublicKey)> {
        self.entries
            .get_key_value(name)
            .map(|(name, key)| (name.as_str(), *key))
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }
}

fn data_home() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("LOCALAPPDATA")
            .or_else(|| std::env::var_os("APPDATA"))
            .map(PathBuf::from)
    }
    #[cfg(target_os = "macos")]
    {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|home| home.join("Library/Application Support"))
    }
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share"))
            })
    }
}

fn names_paths() -> Vec<PathBuf> {
    if let Some(path) =
        std::env::var_os("SWITCHBOARD_SSH_NAMES_FILE").filter(|path| !path.is_empty())
    {
        return vec![PathBuf::from(path)];
    }
    let Some(data) = data_home() else {
        return Vec::new();
    };
    // The operator's state is authoritative. Only when it has never been
    // created do we consult the daemon's default state for pinned aliases.
    let operator = data.join("switchboard-operator").join("names.json");
    if operator.exists() {
        vec![operator]
    } else {
        vec![data.join("switchboard").join("names.json")]
    }
}

pub fn lookup_target_with(
    host: &EffectiveHost,
    parsed: &ParsedInvocation,
    names: &Names,
) -> Result<Option<Target>, PlanError> {
    let Some(destination) = destination_text(parsed) else {
        return Ok(None);
    };
    if let Some(inner) = destination.strip_prefix('[') {
        let inner = inner.strip_suffix(']').ok_or_else(|| {
            PlanError::Usage(format!("invalid bracketed node key {destination:?}"))
        })?;
        let key = inner.parse::<PublicKey>().map_err(|error| {
            PlanError::Usage(format!(
                "invalid bracketed node key {destination:?}: {error}"
            ))
        })?;
        return Ok(Some(Target::Key(key)));
    }
    if let Ok(key) = destination.parse::<PublicKey>() {
        return Ok(Some(Target::Key(key)));
    }
    for candidate in [&destination, &host.hostname, &host.alias] {
        if let Some((name, key)) = names.lookup(candidate) {
            let _ = key;
            return Ok(Some(Target::Name(name.to_owned())));
        }
    }
    Ok(None)
}

fn destination_text(parsed: &ParsedInvocation) -> Option<String> {
    parsed.destination.clone().or_else(|| {
        parsed
            .transfer
            .as_ref()?
            .operands
            .iter()
            .find_map(|operand| operand.host.clone())
    })
}

/// Peer-side bridge availability from the §2.1 preflight matrix. `Usable`
/// carries the accounts `Describe` advertises; every other value is a
/// documented reason not to select tier two.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeStatus {
    Usable {
        accounts: Vec<String>,
    },
    #[cfg(test)]
    PredatesDescribe,
    Disabled,
    NoSshd,
    Unreachable,
    Denied,
    HostKeyMismatch,
    VersionUnsupported,
    ProtocolError,
}

impl BridgeStatus {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Usable { .. } => "usable",
            #[cfg(test)]
            Self::PredatesDescribe => "peer predates describe",
            Self::Disabled => "bridge disabled",
            Self::NoSshd => "no sshd",
            Self::Unreachable => "peer unreachable",
            Self::Denied => "denied",
            Self::HostKeyMismatch => "managed host key mismatch",
            Self::VersionUnsupported => "bridge version unsupported",
            Self::ProtocolError => "describe protocol error",
        }
    }
}

/// Side effects the tier ladder needs. `select` uses the real probes; tests
/// and `decide_with` callers inject a static implementation.
pub trait Probes {
    fn daemon_running(&self) -> bool;
    fn bridge_status(
        &self,
        host: &EffectiveHost,
        parsed: &ParsedInvocation,
        target: &Target,
    ) -> BridgeStatus;
    fn strict(&self) -> bool;
    fn no_direct(&self) -> bool;

    /// Feature bits the peer advertised, or `None` when the query was not
    /// performed (sync planning and tests without a peer round trip).
    fn native_features(
        &self,
        _host: &EffectiveHost,
        _parsed: &ParsedInvocation,
        _target: &Target,
    ) -> Option<FeatureSet> {
        None
    }
}

pub struct RealProbes;

impl Probes for RealProbes {
    fn daemon_running(&self) -> bool {
        daemon_running()
    }

    fn bridge_status(
        &self,
        host: &EffectiveHost,
        parsed: &ParsedInvocation,
        _target: &Target,
    ) -> BridgeStatus {
        if !super::bridge::preflight(host, parsed) {
            return BridgeStatus::Disabled;
        }
        // The peer query is async (it runs on the caller's engine task); sync
        // planning has no runtime to drive it. Dispatch installs the fetched
        // status through `build_with`; without one, §2.1 classifies this as a
        // Describe protocol error rather than pretending the bridge is usable.
        BridgeStatus::ProtocolError
    }

    fn strict(&self) -> bool {
        env_truthy("SWITCHBOARD_SSH_STRICT")
    }

    fn no_direct(&self) -> bool {
        env_truthy("SWITCHBOARD_SSH_NO_DIRECT")
    }
}

fn target_key(target: &Target) -> Option<PublicKey> {
    match target {
        Target::Key(key) => Some(*key),
        Target::Name(name) => Names::load_default()
            .ok()
            .and_then(|names| names.lookup(name).map(|(_, key)| key)),
    }
}

/// The resolved peer identity for a target, when the name store knows it.
/// Feature support is cached by this identity so one peer queried under two
/// aliases pays for the negotiation once.
pub fn resolved_peer_key(target: &Target) -> Option<PublicKey> {
    target_key(target)
}

/// Feature bits requested by the native capability rows alone.
pub fn required_capability_features(
    required: &BTreeSet<CapabilityId>,
    native: impl Fn(CapabilityId) -> bool,
) -> u64 {
    required
        .iter()
        .filter(|id| native(id))
        .filter_map(|id| features::required_feature(id))
        .fold(0, |bits, feature| bits | feature)
}

/// Feature bits the effective session options need beyond `ShellOpen` v1.
/// This is independent of whether the registry already calls the matching row
/// native: an option that needs a wire feature never silently loses it.
pub fn effective_option_features(parsed: &ParsedInvocation, host: &EffectiveHost) -> u64 {
    let mut bits = 0;
    let family = capability::option_value(parsed, "addressfamily")
        .flatten()
        .map(|value| value.trim().to_ascii_lowercase());
    if host.connect_timeout.is_some()
        || host.connection_attempts.is_some()
        || capability::option_present(parsed, "connecttimeout")
        || capability::option_present(parsed, "connectionattempts")
        || host.address_family != Family::Any
        || matches!(family.as_deref(), Some("inet") | Some("inet6"))
    {
        bits |= features::SHELL_OPEN_V2;
    }
    if host.server_alive.is_some()
        || host.server_alive_count_max.is_some()
        || capability::option_present(parsed, "serveraliveinterval")
        || capability::option_present(parsed, "serveralivecountmax")
    {
        bits |= features::KEEPALIVE;
    }
    bits
}

/// Every native feature the plan needs. Zero means a v1 `ShellOpen` session
/// without a capability query.
pub fn feature_requirements(
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    required: &BTreeSet<CapabilityId>,
) -> u64 {
    // `-N`/`-W` never open `ShellOpenV2`; forwarding has its own wire family
    // and is never gated on shell-session features.
    if parsed.forwarding_only() {
        return 0;
    }
    required_capability_features(required, capability::is_native)
        | effective_option_features(parsed, host)
}

/// Peer values the composition root must prefetch before planning. Both are
/// keyed by the same resolved target; a target may need either, both, or
/// neither.
#[derive(Clone, Debug, Default)]
pub struct PreflightTargets {
    /// Bridge status needed because a required capability is not native.
    pub bridge: Option<Target>,
    /// Feature query target, when the native tier needs a wire feature.
    pub features: Option<Target>,
    /// Bits the feature answer must contain for the native tier.
    pub required_features: u64,
}

impl PreflightTargets {
    /// True when planning needs no peer round trip.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.bridge.is_none() && self.features.is_none()
    }

    /// Bridge target to query after the feature answer is known. A native plan
    /// needs tier two only when the peer lacks a required wire feature, so the
    /// fallback probe is skipped when the answer is sufficient.
    pub fn bridge_after_features(&self, features: Option<FeatureSet>) -> Option<&Target> {
        if let Some(bridge) = &self.bridge {
            return Some(bridge);
        }
        let features = features?;
        (!features.supports(self.required_features)).then_some(self.features.as_ref())?
    }
}

/// Keep the authenticated offer intact until tier selection. Neither a dry
/// run nor a fallback should enroll a key.
#[cfg(not(test))]
pub async fn peer_bridge_status(target: &Target) -> Result<super::bridge::Offer, BridgeStatus> {
    let key = target_key(target).ok_or(BridgeStatus::ProtocolError)?;
    classify_bridge_info(key, super::bridge::fetch_info(key).await)
}

pub fn classify_bridge_info(
    peer: PublicKey,
    reply: Result<super::bridge::InfoReply, super::bridge::Failure>,
) -> Result<super::bridge::Offer, BridgeStatus> {
    use super::bridge::{Failure, InfoReply, Offer, version_supported};
    Err(match reply {
        Ok(InfoReply::Ready {
            version,
            accounts,
            host_key,
            ..
        }) => {
            if version_supported(version) {
                return Ok(Offer {
                    peer,
                    accounts,
                    host_key,
                });
            }
            BridgeStatus::VersionUnsupported
        }
        Ok(InfoReply::Denied { .. }) => BridgeStatus::Denied,
        Ok(InfoReply::Unavailable { reason }) => {
            let reason = reason.to_ascii_lowercase();
            if reason.contains("version") {
                BridgeStatus::VersionUnsupported
            } else if reason.contains("sshd") {
                BridgeStatus::NoSshd
            } else {
                BridgeStatus::Disabled
            }
        }
        Err(Failure::Denied(_)) => BridgeStatus::Denied,
        Err(Failure::Unavailable(reason)) => {
            let reason = reason.to_ascii_lowercase();
            if reason.contains("version") {
                BridgeStatus::VersionUnsupported
            } else if reason.contains("sshd") {
                BridgeStatus::NoSshd
            } else {
                BridgeStatus::Unreachable
            }
        }
        Err(Failure::Protocol(_)) => BridgeStatus::ProtocolError,
        Err(Failure::HostKeyMismatch) => BridgeStatus::HostKeyMismatch,
        Err(Failure::Io(_)) => BridgeStatus::Unreachable,
    })
}

fn env_truthy(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

#[cfg(unix)]
fn daemon_running() -> bool {
    let Some(path) = control_socket_path() else {
        return false;
    };
    match std::os::unix::net::UnixStream::connect(&path) {
        Ok(stream) => {
            drop(stream);
            true
        }
        Err(_) => false,
    }
}

#[cfg(windows)]
fn daemon_running() -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{FindFirstFileW, WIN32_FIND_DATAW};

    let mut pattern: Vec<u16> = std::ffi::OsStr::new(r"\\.\pipe\switchboard-*")
        .encode_wide()
        .collect();
    pattern.push(0);
    let mut data: WIN32_FIND_DATAW = unsafe { std::mem::zeroed() };
    let handle = unsafe { FindFirstFileW(pattern.as_ptr(), &mut data) };
    if handle == INVALID_HANDLE_VALUE {
        return false;
    }
    unsafe {
        CloseHandle(handle);
    }
    true
}

#[cfg(not(any(unix, windows)))]
fn daemon_running() -> bool {
    false
}

fn control_socket_path() -> Option<PathBuf> {
    if let Some(path) =
        std::env::var_os("SWITCHBOARD_SSH_CONTROL_SOCKET").filter(|path| !path.is_empty())
    {
        return Some(PathBuf::from(path));
    }
    Some(
        data_home()?
            .join("switchboard")
            .join("control")
            .join("terminal.sock"),
    )
}

/// Why the ladder picked a tier. Kept beside the plan so `--explain` prints
/// the decisive input rather than prose reconstructed after the fact.
#[derive(Clone, Debug)]
pub struct Decision {
    pub tier: Tier,
    pub reason: &'static str,
    pub bridge: Option<BridgeStatus>,
    pub warning: Option<String>,
}

#[cfg(test)]
pub fn build(role: Role, argv: Vec<OsString>) -> Result<Plan, PlanError> {
    build_with(role, argv, &RealProbes)
}

/// `build` with an injected preflight. Dispatch prefetches the async peer
/// status with [`peer_bridge_status`] and passes a probe that returns it.
pub fn build_with(role: Role, argv: Vec<OsString>, probes: &dyn Probes) -> Result<Plan, PlanError> {
    let parsed = super::argv::parse(role, argv)?;
    if parsed.local_only {
        let decision = Decision {
            tier: Tier::Direct,
            reason: "local-only",
            bridge: None,
            warning: None,
        };
        return Ok(finished(
            parsed,
            EffectiveHost::empty(""),
            None,
            BTreeSet::new(),
            decision,
        ));
    }
    let (host, target, context) = resolve(&parsed)?;
    let required = capability::scan_with(&parsed, &host, &context);
    let decision = decide_with(&parsed, &host, target.as_ref(), &required, probes)?;
    Ok(finished(parsed, host, target, required, decision))
}

/// One config/name/target resolution for planning and prefetch.
fn resolve(
    parsed: &ParsedInvocation,
) -> Result<(EffectiveHost, Option<Target>, ScanContext), PlanError> {
    let (host, report) = config::load_report(parsed)?;
    let names = Names::load_default()?;
    let target = lookup_target_with(&host, parsed, &names)?;
    let mut context = ScanContext::from_environment();
    context.apply_report(&report);
    context.unknown_config = !report.is_empty();
    context.pinned = names.keys().map(str::to_owned).collect();
    match &target {
        Some(Target::Key(_)) => context.target_is_key = true,
        Some(Target::Name(name)) => {
            context.target_is_name = true;
            context.pinned.insert(name.clone());
        }
        None => {}
    }
    Ok((host, target, context))
}

/// Resolve exactly as `build_with` does and report the peer values that can
/// change the tier. Composition roots prefetch [`peer_bridge_status`] and
/// [`super::native::peer_features`] for these targets and pass both to
/// `build_with` through dispatch.
#[cfg(not(test))]
pub fn preflight_targets(role: Role, argv: &[OsString]) -> Result<PreflightTargets, PlanError> {
    preflight_targets_with(role, argv, &RealProbes)
}

/// Same resolution with an injected daemon probe. The key-shaped daemon-down
/// refusal must win over every client discovery probe, so no preflight target
/// is reported there and planning reaches `KeyNeedsDaemon` without looking
/// for OpenSSH.
#[cfg(not(test))]
pub fn preflight_targets_with(
    role: Role,
    argv: &[OsString],
    probes: &dyn Probes,
) -> Result<PreflightTargets, PlanError> {
    let parsed = super::argv::parse(role, argv.to_vec())?;
    if parsed.local_only {
        return Ok(PreflightTargets::default());
    }
    let (host, target, context) = resolve(&parsed)?;
    let required = capability::scan_with(&parsed, &host, &context);
    Ok(preflight_for(
        target,
        &parsed,
        &host,
        &required,
        probes.daemon_running(),
    ))
}

/// Pure half of [`preflight_targets_with`].
pub fn preflight_for(
    target: Option<Target>,
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    required: &BTreeSet<CapabilityId>,
    daemon_running: bool,
) -> PreflightTargets {
    let Some(target) = target else {
        return PreflightTargets::default();
    };
    if !daemon_running || explicit_transport(parsed, host).is_some() {
        return PreflightTargets::default();
    }
    let all_native = required.iter().all(|id| capability::is_native(id));
    let needed = feature_requirements(parsed, host, required);
    let bridge = (!all_native).then(|| target.clone());
    let features = (all_native && needed != 0).then(|| target.clone());
    PreflightTargets {
        bridge,
        features,
        required_features: if all_native { needed } else { 0 },
    }
}

/// The §2 ladder without process effects. This is the function the §2.2
/// matrix and preflight tests drive with synthetic state.
pub fn decide_with(
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    target: Option<&Target>,
    required: &BTreeSet<CapabilityId>,
    probes: &dyn Probes,
) -> Result<Decision, PlanError> {
    if parsed.local_only {
        return Ok(Decision {
            tier: Tier::Direct,
            reason: "local-only",
            bridge: None,
            warning: None,
        });
    }
    if recursion_configured(parsed, host) {
        return Err(PlanError::Recursion);
    }
    let Some(target) = target else {
        return Ok(Decision {
            tier: Tier::Direct,
            reason: "not-enrolled",
            bridge: None,
            warning: None,
        });
    };
    let key_shaped = matches!(target, Target::Key(_));

    let daemon_running = probes.daemon_running();
    if key_shaped && !daemon_running {
        return Err(PlanError::KeyNeedsDaemon);
    }
    if let Some(transport) = explicit_transport(parsed, host) {
        if key_shaped {
            return Err(PlanError::UnsupportedTransportForKey);
        }
        // A proxy or transfer program explicitly selects the transport. A
        // non-default port alone does not imply consent to silent fallback.
        let warning = (transport == "port")
            .then(|| "non-default port; falling back to direct transport".to_owned());
        return fallback(probes, "explicit-transport", warning);
    }
    if !daemon_running {
        return fallback(
            probes,
            "daemon-down",
            Some("daemon down; falling back to direct transport".to_owned()),
        );
    }

    let mut native_features_missing = None;
    if required.iter().all(|id| capability::is_native(id)) {
        let needed = feature_requirements(parsed, host, required);
        if needed == 0 {
            return Ok(Decision {
                tier: Tier::Native,
                reason: "all-required-capabilities-native",
                bridge: None,
                warning: None,
            });
        }
        if probes
            .native_features(host, parsed, target)
            .is_some_and(|features| features.supports(needed))
        {
            return Ok(Decision {
                tier: Tier::Native,
                reason: "all-required-capabilities-native",
                bridge: None,
                warning: None,
            });
        }
        native_features_missing = Some(needed);
    }

    let status = probes.bridge_status(host, parsed, target);
    match &status {
        BridgeStatus::Usable { accounts } => {
            let account_allowed = host
                .user
                .as_ref()
                .is_none_or(|user| accounts.iter().any(|account| account == user));
            if account_allowed {
                return Ok(Decision {
                    tier: Tier::Bridged,
                    reason: "bridge-usable",
                    bridge: Some(status),
                    warning: None,
                });
            }
            if key_shaped {
                return Err(PlanError::BridgeUnavailableForKey);
            }
            fallback(
                probes,
                "bridge-account-unavailable",
                Some(format!(
                    "bridge does not serve user {:?}",
                    host.user.as_deref().unwrap_or("")
                )),
            )
        }
        BridgeStatus::Denied => Err(PlanError::Other(
            "remote peer denied the bridge session".to_owned(),
        )),
        BridgeStatus::HostKeyMismatch => Err(PlanError::Other(status.reason().to_owned())),
        _ if key_shaped => Err(PlanError::BridgeUnavailableForKey),
        _ => match native_features_missing {
            Some(bits) => fallback(
                probes,
                "native-features-unsupported",
                Some(format!("peer lacks required native features 0x{bits:x}")),
            ),
            None => fallback(
                probes,
                "bridge-unavailable",
                Some(format!("bridge unavailable: {}", status.reason())),
            ),
        },
    }
}

fn fallback(
    probes: &dyn Probes,
    reason: &'static str,
    warning: Option<String>,
) -> Result<Decision, PlanError> {
    if probes.strict() || probes.no_direct() {
        return Err(PlanError::StrictDirect);
    }
    Ok(Decision {
        tier: Tier::Direct,
        reason,
        bridge: None,
        warning,
    })
}

fn explicit_transport(parsed: &ParsedInvocation, host: &EffectiveHost) -> Option<&'static str> {
    if parsed.proxy_jump.is_some()
        || host.proxy_jump.is_some()
        || host.proxy_command.is_some()
        || capability::option_present(parsed, "proxyjump")
        || capability::option_present(parsed, "proxycommand")
    {
        return Some("proxy");
    }
    if parsed
        .transfer
        .as_ref()
        .and_then(|transfer| transfer.server_program.as_deref())
        .is_some()
    {
        return Some("server-program");
    }
    parsed
        .port
        .or(host.port)
        .filter(|port| *port != 22)
        .map(|_| "port")
}

fn recursion_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    if parsed
        .transfer
        .as_ref()
        .and_then(|transfer| transfer.server_program.as_deref())
        .is_some_and(capability::invokes_shim)
    {
        return true;
    }
    let command = host
        .proxy_command
        .as_deref()
        .or_else(|| capability::option_value(parsed, "proxycommand").flatten());
    command.is_some_and(capability::invokes_shim)
}

fn finished(
    parsed: ParsedInvocation,
    host: EffectiveHost,
    target: Option<Target>,
    required: BTreeSet<CapabilityId>,
    decision: Decision,
) -> Plan {
    let explain = explain_lines(&parsed, &host, target.as_ref(), &required, &decision);
    Plan {
        role: parsed.role,
        tier: decision.tier,
        argv: parsed.argv.clone(),
        target,
        host,
        required,
        parsed,
        explain,
    }
}

fn explain_lines(
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    target: Option<&Target>,
    required: &BTreeSet<CapabilityId>,
    decision: &Decision,
) -> Vec<ExplainLine> {
    let (target_kind, target_value) = match target {
        Some(Target::Name(name)) => ("name", name.clone()),
        Some(Target::Key(key)) => ("key", key.to_string()),
        None => ("none", "-".to_owned()),
    };
    let host_value = if host.alias.is_empty() {
        if host.hostname.is_empty() {
            "-".to_owned()
        } else {
            host.hostname.clone()
        }
    } else if host.hostname.is_empty() || host.alias == host.hostname {
        host.alias.clone()
    } else {
        format!("{} ({})", host.alias, host.hostname)
    };
    let required_value = if required.is_empty() {
        "-".to_owned()
    } else {
        required.iter().copied().collect::<Vec<_>>().join(",")
    };
    let mut lines = vec![
        ExplainLine {
            key: "target-kind",
            value: target_kind.to_owned(),
        },
        ExplainLine {
            key: "target",
            value: target_value,
        },
        ExplainLine {
            key: "host",
            value: host_value,
        },
        ExplainLine {
            key: "user",
            value: host.user.clone().unwrap_or_else(|| "-".to_owned()),
        },
        ExplainLine {
            key: "port",
            value: host.port.unwrap_or(22).to_string(),
        },
        ExplainLine {
            key: "required",
            value: required_value,
        },
    ];
    let features = feature_requirements(parsed, host, required);
    if features != 0 {
        lines.push(ExplainLine {
            key: "required-features",
            value: format!("0x{features:x}"),
        });
    }
    lines.push(ExplainLine {
        key: "tier-reason",
        value: decision.reason.to_owned(),
    });
    if let Some(bridge) = &decision.bridge {
        lines.push(ExplainLine {
            key: "bridge",
            value: bridge.reason().to_owned(),
        });
    }
    if let Some(warning) = &decision.warning {
        lines.push(ExplainLine {
            key: "warning",
            value: warning.clone(),
        });
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sshshim::explain;
    use iroh::SecretKey;
    use std::cell::Cell;

    struct FakeProbes {
        daemon: bool,
        status: BridgeStatus,
        strict: bool,
        no_direct: bool,
        features: Option<FeatureSet>,
        bridge_calls: Cell<usize>,
        feature_calls: Cell<usize>,
    }

    impl FakeProbes {
        fn new(daemon: bool, status: BridgeStatus) -> Self {
            Self {
                daemon,
                status,
                strict: false,
                no_direct: false,
                features: None,
                bridge_calls: Cell::new(0),
                feature_calls: Cell::new(0),
            }
        }

        fn features(mut self, features: FeatureSet) -> Self {
            self.features = Some(features);
            self
        }

        fn strict(mut self) -> Self {
            self.strict = true;
            self
        }

        fn no_direct(mut self) -> Self {
            self.no_direct = true;
            self
        }
    }

    impl Probes for FakeProbes {
        fn daemon_running(&self) -> bool {
            self.daemon
        }

        fn bridge_status(
            &self,
            _host: &EffectiveHost,
            _parsed: &ParsedInvocation,
            _target: &Target,
        ) -> BridgeStatus {
            self.bridge_calls.set(self.bridge_calls.get() + 1);
            self.status.clone()
        }

        fn strict(&self) -> bool {
            self.strict
        }

        fn no_direct(&self) -> bool {
            self.no_direct
        }

        fn native_features(
            &self,
            _host: &EffectiveHost,
            _parsed: &ParsedInvocation,
            _target: &Target,
        ) -> Option<FeatureSet> {
            self.feature_calls.set(self.feature_calls.get() + 1);
            self.features
        }
    }

    fn parsed_ssh(destination: &str) -> ParsedInvocation {
        let mut parsed = ParsedInvocation::empty(Role::Ssh, vec![OsString::from(destination)]);
        parsed.destination = Some(destination.to_owned());
        parsed
    }

    fn host_for(destination: &str) -> EffectiveHost {
        EffectiveHost::empty(destination)
    }

    fn required(ids: &[CapabilityId]) -> BTreeSet<CapabilityId> {
        ids.iter().copied().collect()
    }

    fn name_target() -> Target {
        Target::Name("laptop".to_owned())
    }

    fn key_target() -> Target {
        Target::Key(SecretKey::generate().public())
    }

    fn error_kind(error: PlanError) -> &'static str {
        match error {
            PlanError::Usage(_) => "usage",
            PlanError::KeyNeedsDaemon => "key-needs-daemon",
            PlanError::UnsupportedTransportForKey => "key-transport",
            PlanError::BridgeUnavailableForKey => "key-bridge",
            PlanError::StrictDirect => "strict",
            PlanError::Recursion => "recursion",
            PlanError::MissingOpenSsh => "missing-openssh",
            PlanError::Oracle(_) => "oracle",
            PlanError::Other(_) => "other",
        }
    }

    #[test]
    fn resolved_ssh_routing_examples_with_and_without_bridge() {
        let home = tempfile::tempdir().unwrap();
        let env = config::ConfigEnvironment::new(home.path(), "tester");
        let key = SecretKey::from_bytes(&[7; 32]).public();
        let mut names = Names::default();
        names.entries.insert("laptop".to_owned(), key);

        let route_for = |role, args: &[&str], probes: &FakeProbes| {
            let parsed =
                crate::sshshim::argv::parse(role, args.iter().map(OsString::from).collect())
                    .unwrap();
            let (host, report) =
                config::load_report_with(&parsed, &env, Path::new("/nonexistent-oracle")).unwrap();
            let target = lookup_target_with(&host, &parsed, &names).unwrap();
            let mut context = ScanContext {
                local_account: Some(env.user.clone()),
                pinned: names.keys().map(str::to_owned).collect(),
                target_is_key: matches!(target, Some(Target::Key(_))),
                target_is_name: matches!(target, Some(Target::Name(_))),
                unknown_config: !report.is_empty(),
                ..ScanContext::default()
            };
            context.apply_report(&report);
            let required = capability::scan_with(&parsed, &host, &context);
            decide_with(&parsed, &host, target.as_ref(), &required, probes)
        };
        let route = |args: &[&str], probes: &FakeProbes| route_for(Role::Ssh, args, probes);

        let local_bridge = FakeProbes::new(
            true,
            BridgeStatus::Usable {
                accounts: vec![env.user.clone()],
            },
        )
        .no_direct();
        for directive in [
            "MACs hmac-sha2-256",
            "SetEnv LANG=C OTHER=1",
            "SendEnv LC_* OTHER",
        ] {
            let file = tempfile::NamedTempFile::new_in(home.path()).unwrap();
            std::fs::write(file.path(), format!("Host laptop\n  {directive}\n")).unwrap();
            let args = ["-F", file.path().to_str().unwrap(), "laptop"];
            let decision = route(&args, &local_bridge).unwrap();
            assert_eq!(decision.tier, Tier::Bridged, "{directive}");
        }

        let strict = FakeProbes::new(
            true,
            BridgeStatus::Usable {
                accounts: vec!["bob".to_owned()],
            },
        )
        .no_direct();
        let automation = [
            "-o",
            "ControlMaster=no",
            "-o",
            "BatchMode=yes",
            "-o",
            "PasswordAuthentication=no",
            "-o",
            r#"User="bob""#,
            "-o",
            "ConnectTimeout=10",
            "laptop",
            "id -un",
        ];
        assert_eq!(route(&automation, &strict).unwrap().tier, Tier::Bridged);
        assert!(matches!(
            route(&["-o", r#"User="other""#, "laptop"], &strict),
            Err(PlanError::StrictDirect)
        ));

        for status in [
            BridgeStatus::Usable {
                accounts: vec![env.user.clone()],
            },
            BridgeStatus::Disabled,
        ] {
            let (delegated, warns) = match status {
                BridgeStatus::Usable { .. } => (Tier::Bridged, false),
                _ => (Tier::Direct, true),
            };
            let cases: &[(&[&str], Tier, bool)] = &[
                (&["laptop"], Tier::Native, false),
                (&["laptop", "make", "test"], Tier::Native, false),
                (&["-L", "8080:db:5432", "laptop"], Tier::Native, false),
                (&["-i", "key", "laptop"], Tier::Native, false),
                (&["-o", "SendEnv=LANG LC_*", "laptop"], Tier::Native, false),
                (
                    &["-o", "SendEnv=GIT_PROTOCOL", "laptop"],
                    Tier::Native,
                    false,
                ),
                (&["-o", "SendEnv=GIT_*", "laptop"], delegated, warns),
                (&["-o", "SetEnv TZ=UTC", "laptop"], Tier::Native, false),
                (&["-o", "SetEnv OTHER=1", "laptop"], delegated, warns),
                (&["-o", "SendEnv=L*", "laptop"], delegated, warns),
                (&["-A", "laptop"], delegated, warns),
                (&["-S", "/tmp/control", "laptop"], delegated, warns),
                (
                    &["-S", "/tmp/control", "-O", "check", "laptop"],
                    delegated,
                    warns,
                ),
                (
                    &["-o", "StrictHostKeyChecking=ask", "laptop"],
                    delegated,
                    warns,
                ),
                (&["-p", "2222", "laptop"], Tier::Direct, true),
                (&["-J", "bastion", "laptop"], Tier::Direct, false),
                (&["git@github.com"], Tier::Direct, false),
            ];
            for (args, tier, warning) in cases {
                let probes = FakeProbes::new(true, status.clone());
                let decision = route(args, &probes).unwrap();
                assert_eq!(&decision.tier, tier, "{args:?}, {status:?}");
                assert_eq!(decision.warning.is_some(), *warning, "{args:?}, {status:?}");
            }

            for (role, args) in [
                (
                    Role::Scp,
                    &["-S", "/usr/bin/ssh", "laptop:file", "here"][..],
                ),
                (Role::Sftp, &["-S", "/usr/bin/ssh", "laptop"]),
            ] {
                let probes = FakeProbes::new(true, status.clone());
                let decision = route_for(role, args, &probes).unwrap();
                assert_eq!(decision.tier, Tier::Direct);
                assert!(decision.warning.is_none());
                assert_eq!(probes.bridge_calls.get(), 0);
            }

            let down = FakeProbes::new(false, status);
            let proxy = route(&["-J", "bastion", "laptop"], &down).unwrap();
            assert_eq!(proxy.tier, Tier::Direct);
            assert!(proxy.warning.is_none());
            assert!(matches!(
                route(&[&key.to_string()], &down),
                Err(PlanError::KeyNeedsDaemon)
            ));
        }
    }

    #[test]
    fn all_native_selects_native_without_probing_the_bridge() {
        let parsed = parsed_ssh("laptop");
        let target = name_target();
        let probes = FakeProbes::new(true, BridgeStatus::Denied);
        let decision = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&target),
            &required(&["A1", "B1"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Native);
        assert_eq!(decision.reason, "all-required-capabilities-native");
        assert_eq!(probes.bridge_calls.get(), 0);
        assert_eq!(probes.feature_calls.get(), 0);
    }

    #[test]
    fn advertised_features_select_native_and_unknown_bits_are_ignored() {
        let parsed = parsed_ssh("laptop");
        let target = name_target();
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let probes = FakeProbes::new(true, BridgeStatus::Disabled)
            .features(FeatureSet::new(features::SHELL_OPEN_V2 | (1 << 40)));
        let decision = decide_with(&parsed, &host, Some(&target), &required(&[]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Native);
        assert_eq!(probes.feature_calls.get(), 1);
        assert_eq!(probes.bridge_calls.get(), 0);
    }

    #[test]
    fn missing_advertised_features_fall_back_to_bridge() {
        let parsed = parsed_ssh("laptop");
        let target = name_target();
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let probes = FakeProbes::new(true, BridgeStatus::Usable { accounts: vec![] })
            .features(FeatureSet::EMPTY);
        let decision = decide_with(&parsed, &host, Some(&target), &required(&[]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Bridged);
        assert_eq!(decision.reason, "bridge-usable");
        assert_eq!(probes.feature_calls.get(), 1);
    }

    #[test]
    fn missing_features_without_a_bridge_warn_and_fall_back_to_direct() {
        let parsed = parsed_ssh("laptop");
        let target = name_target();
        let mut host = host_for("laptop");
        host.server_alive = Some(std::time::Duration::from_secs(15));
        let probes = FakeProbes::new(true, BridgeStatus::Disabled)
            .features(FeatureSet::new(features::SHELL_OPEN_V2));
        let decision = decide_with(&parsed, &host, Some(&target), &required(&[]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "native-features-unsupported");
        assert!(
            decision
                .warning
                .as_deref()
                .is_some_and(|warning| warning.contains("0x4"))
        );
    }

    #[test]
    fn missing_features_strict_and_key_shaped_refuse_with_255() {
        let parsed = parsed_ssh("laptop");
        let name = name_target();
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let strict = FakeProbes::new(true, BridgeStatus::Disabled)
            .strict()
            .features(FeatureSet::EMPTY);
        let error = decide_with(&parsed, &host, Some(&name), &required(&[]), &strict)
            .err()
            .unwrap();
        assert_eq!(error.exit_code(), 255);
        assert_eq!(error_kind(error), "strict");

        let key = key_target();
        let probes = FakeProbes::new(true, BridgeStatus::Disabled).features(FeatureSet::EMPTY);
        let error = decide_with(&parsed, &host, Some(&key), &required(&[]), &probes)
            .err()
            .unwrap();
        assert_eq!(error.exit_code(), 255);
        assert_eq!(error_kind(error), "key-bridge");
    }

    #[test]
    fn an_unperformed_feature_query_never_selects_native_for_v2_options() {
        let parsed = parsed_ssh("laptop");
        let target = name_target();
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let probes = FakeProbes::new(true, BridgeStatus::Usable { accounts: vec![] });
        let decision = decide_with(&parsed, &host, Some(&target), &required(&[]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Bridged);
        assert_eq!(probes.feature_calls.get(), 1);
    }

    #[test]
    fn daemon_down_fallback_and_key_refusal() {
        let parsed = parsed_ssh("laptop");
        let name = name_target();
        let probes = FakeProbes::new(false, BridgeStatus::Usable { accounts: vec![] });
        let decision = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["A1"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "daemon-down");
        assert!(decision.warning.is_some());

        let key = key_target();
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&key),
            &required(&["A1"]),
            &probes,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "key-needs-daemon");
        assert_eq!(probes.bridge_calls.get(), 0);
    }

    #[test]
    fn key_target_reaches_only_native_or_bridged() {
        let parsed = parsed_ssh("laptop");
        let key = key_target();
        let probes = FakeProbes::new(
            true,
            BridgeStatus::Usable {
                accounts: vec!["aaron".to_owned()],
            },
        );
        let mut host = host_for("laptop");
        host.user = Some("aaron".to_owned());
        let decision =
            decide_with(&parsed, &host, Some(&key), &required(&["C8"]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Bridged);

        for status in [
            BridgeStatus::PredatesDescribe,
            BridgeStatus::Disabled,
            BridgeStatus::NoSshd,
            BridgeStatus::Unreachable,
            BridgeStatus::VersionUnsupported,
            BridgeStatus::ProtocolError,
        ] {
            let probes = FakeProbes::new(true, status);
            let error = decide_with(
                &parsed,
                &host_for("laptop"),
                Some(&key),
                &required(&["C8"]),
                &probes,
            )
            .err()
            .unwrap();
            assert_eq!(error_kind(error), "key-bridge");
        }

        let denied = FakeProbes::new(true, BridgeStatus::Denied);
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&key),
            &required(&["C8"]),
            &denied,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "other");
    }

    #[test]
    fn key_transport_and_port_are_refused_before_capability_checks() {
        let mut parsed = parsed_ssh("laptop");
        parsed.port = Some(2222);
        let key = key_target();
        let probes = FakeProbes::new(true, BridgeStatus::Usable { accounts: vec![] });
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&key),
            &required(&["A1"]),
            &probes,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "key-transport");

        let mut parsed = parsed_ssh("laptop");
        parsed.proxy_jump = Some("bastion".to_owned());
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&key),
            &required(&["A1"]),
            &probes,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "key-transport");
    }

    #[test]
    fn bridged_requires_a_usable_bridge_and_a_served_account() {
        let parsed = parsed_ssh("laptop");
        let name = name_target();
        let probes = FakeProbes::new(
            true,
            BridgeStatus::Usable {
                accounts: vec!["aaron".to_owned()],
            },
        );
        let mut host = host_for("laptop");
        host.user = Some("aaron".to_owned());
        let decision =
            decide_with(&parsed, &host, Some(&name), &required(&["C8"]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Bridged);
        assert_eq!(decision.reason, "bridge-usable");

        let mut wrong_user = host_for("laptop");
        wrong_user.user = Some("git".to_owned());
        let decision = decide_with(
            &parsed,
            &wrong_user,
            Some(&name),
            &required(&["C8"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "bridge-account-unavailable");
        assert!(decision.warning.is_some());

        let no_user = host_for("laptop");
        let decision =
            decide_with(&parsed, &no_user, Some(&name), &required(&["C8"]), &probes).unwrap();
        assert_eq!(decision.tier, Tier::Bridged);
    }

    #[test]
    fn preflight_matrix_falls_back_with_a_warning() {
        let parsed = parsed_ssh("laptop");
        let name = name_target();
        for status in [
            BridgeStatus::PredatesDescribe,
            BridgeStatus::Disabled,
            BridgeStatus::NoSshd,
            BridgeStatus::Unreachable,
            BridgeStatus::VersionUnsupported,
            BridgeStatus::ProtocolError,
        ] {
            let probes = FakeProbes::new(true, status);
            let decision = decide_with(
                &parsed,
                &host_for("laptop"),
                Some(&name),
                &required(&["C8"]),
                &probes,
            )
            .unwrap();
            assert_eq!(decision.tier, Tier::Direct);
            assert_eq!(decision.reason, "bridge-unavailable");
            assert!(decision.warning.is_some());
        }

        for status in [BridgeStatus::Denied, BridgeStatus::HostKeyMismatch] {
            let probes = FakeProbes::new(true, status);
            let error = decide_with(
                &parsed,
                &host_for("laptop"),
                Some(&name),
                &required(&["C8"]),
                &probes,
            )
            .unwrap_err();
            assert_eq!(error.exit_code(), 255);
            assert_eq!(error_kind(error), "other");
        }
    }

    #[test]
    fn nonstandard_port_warns_unless_policy_forbids_direct() {
        let mut parsed = parsed_ssh("laptop");
        parsed.port = Some(2222);
        let name = name_target();
        let probes = FakeProbes::new(true, BridgeStatus::Disabled);
        let decision = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["A11"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "explicit-transport");
        assert!(decision.warning.is_some());
        assert_eq!(probes.bridge_calls.get(), 0);

        let strict = FakeProbes::new(true, BridgeStatus::Disabled).strict();
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["A11"]),
            &strict,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "strict");

        let no_direct = FakeProbes::new(true, BridgeStatus::Disabled).no_direct();
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["A11"]),
            &no_direct,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "strict");
    }

    #[test]
    fn strict_refuses_enrolled_fallback_but_allows_public_hosts() {
        let parsed = parsed_ssh("github.com");
        let name = name_target();
        let probes = FakeProbes::new(true, BridgeStatus::Disabled).strict();
        let error = decide_with(
            &parsed,
            &host_for("github.com"),
            Some(&name),
            &required(&["C8"]),
            &probes,
        )
        .err()
        .unwrap();
        assert_eq!(error.exit_code(), 255);
        assert_eq!(error_kind(error), "strict");

        let decision = decide_with(
            &parsed,
            &host_for("github.com"),
            None,
            &required(&["A1"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "not-enrolled");
    }

    #[test]
    fn recursion_and_local_only_are_final() {
        let parsed = parsed_ssh("laptop");
        let mut proxy_host = host_for("laptop");
        proxy_host.proxy_command = Some("switchboard proxy --target node".to_owned());
        let probes = FakeProbes::new(true, BridgeStatus::Disabled);
        let error = decide_with(&parsed, &proxy_host, None, &required(&[]), &probes)
            .err()
            .unwrap();
        assert_eq!(error_kind(error), "recursion");

        let mut local = parsed_ssh("laptop");
        local.local_only = true;
        let key = key_target();
        let down = FakeProbes::new(false, BridgeStatus::Disabled);
        let decision = decide_with(
            &local,
            &host_for("laptop"),
            Some(&key),
            &required(&[]),
            &down,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "local-only");
        assert_eq!(down.bridge_calls.get(), 0);
    }

    #[test]
    fn explain_prints_the_decisive_inputs() {
        let plan = finished(
            parsed_ssh("laptop"),
            host_for("laptop"),
            Some(name_target()),
            required(&["A1", "B1"]),
            Decision {
                tier: Tier::Native,
                reason: "all-required-capabilities-native",
                bridge: None,
                warning: None,
            },
        );
        let mut out = Vec::new();
        explain::emit_to(&plan, &mut out).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "role: ssh\n\
             tier: native\n\
             target-kind: name\n\
             target: laptop\n\
             host: laptop\n\
             user: -\n\
             port: 22\n\
             required: A1,B1\n\
             tier-reason: all-required-capabilities-native\n"
        );

        let plan = finished(
            parsed_ssh("laptop"),
            host_for("laptop"),
            Some(Target::Key(SecretKey::generate().public())),
            required(&["C8"]),
            Decision {
                tier: Tier::Direct,
                reason: "daemon-down",
                bridge: None,
                warning: Some("daemon down; falling back to direct transport".to_owned()),
            },
        );
        let mut out = Vec::new();
        explain::emit_to(&plan, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("tier: direct\n"));
        assert!(text.contains("target-kind: key\n"));
        assert!(text.contains("required: C8\n"));
        assert!(text.contains("tier-reason: daemon-down\n"));
        assert!(text.contains("warning: daemon down"));
    }

    #[test]
    fn daemon_down_reports_no_preflight_targets() {
        let parsed = parsed_ssh("laptop");
        let key = key_target();
        let required = required(&["C8"]);
        let probes = FakeProbes::new(false, BridgeStatus::Usable { accounts: vec![] });
        let targets = preflight_for(
            Some(key.clone()),
            &parsed,
            &host_for("laptop"),
            &required,
            probes.daemon_running(),
        );
        assert!(targets.is_empty());

        // The same required set is bridged when the daemon is up.
        let targets = preflight_for(Some(key), &parsed, &host_for("laptop"), &required, true);
        assert!(targets.bridge.is_some());

        // Named destinations also need no peer probe when the daemon is down.
        let targets = preflight_for(
            Some(name_target()),
            &parsed,
            &host_for("laptop"),
            &required,
            false,
        );
        assert!(targets.is_empty());
    }

    #[test]
    fn forwarding_only_never_requires_shell_features() {
        let parsed = crate::sshshim::argv::parse(
            Role::Ssh,
            ["-N", "-L", "8080:db:5432", "-4", "laptop"]
                .map(std::ffi::OsString::from)
                .to_vec(),
        )
        .unwrap();
        let mut host = host_for("laptop");
        host.address_family = Family::Inet;
        let required = required(&["B13", "C1"]);
        assert_eq!(feature_requirements(&parsed, &host, &required), 0);
        let targets = preflight_for(Some(name_target()), &parsed, &host, &required, true);
        assert!(targets.features.is_none());
        assert!(targets.bridge.is_none());
    }

    #[test]
    fn native_feature_fallback_queries_the_bridge_only_after_a_short_answer() {
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let targets = preflight_for(
            Some(name_target()),
            &parsed_ssh("laptop"),
            &host,
            &required(&["B9"]),
            true,
        );
        assert!(targets.features.is_some());
        assert!(
            targets.bridge.is_none(),
            "a native plan must not probe the bridge before the feature answer"
        );
        assert!(
            targets
                .bridge_after_features(Some(FeatureSet::EMPTY))
                .is_some(),
            "an unsupported native feature must be able to select tier two"
        );
        assert!(
            targets
                .bridge_after_features(Some(FeatureSet::new(features::SHELL_OPEN_V2)))
                .is_none(),
            "a sufficient feature answer must not trigger a bridge probe"
        );
    }

    #[test]
    fn explain_reports_required_native_features() {
        let mut host = host_for("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        let plan = finished(
            parsed_ssh("laptop"),
            host,
            Some(name_target()),
            required(&[]),
            Decision {
                tier: Tier::Native,
                reason: "all-required-capabilities-native",
                bridge: None,
                warning: None,
            },
        );
        let mut out = Vec::new();
        explain::emit_to(&plan, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("required-features: 0x2\n"), "{text}");
    }

    #[test]
    fn server_program_is_caller_transport_and_self_is_recursion() {
        let mut parsed = ParsedInvocation::empty(Role::Scp, Vec::new());
        parsed.transfer = Some(crate::sshshim::TransferInvocation {
            operands: vec![crate::sshshim::TransferOperand {
                raw: "laptop:file".into(),
                user: None,
                host: Some("laptop".to_owned()),
                path: "file".to_owned(),
            }],
            server_program: Some("/usr/bin/scp".to_owned()),
            ..Default::default()
        });
        let name = name_target();
        let probes = FakeProbes::new(true, BridgeStatus::Usable { accounts: vec![] });
        let decision = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["D3"]),
            &probes,
        )
        .unwrap();
        assert_eq!(decision.tier, Tier::Direct);
        assert_eq!(decision.reason, "explicit-transport");
        assert_eq!(probes.bridge_calls.get(), 0);

        parsed.transfer.as_mut().unwrap().server_program = Some("switchboard".to_owned());
        let error = decide_with(
            &parsed,
            &host_for("laptop"),
            Some(&name),
            &required(&["D3"]),
            &probes,
        )
        .err()
        .unwrap();
        assert_eq!(error_kind(error), "recursion");
    }

    #[test]
    fn build_serves_local_only_without_config_or_names() {
        let plan = build(Role::Ssh, vec![OsString::from("-V")]).unwrap();
        assert_eq!(plan.tier, Tier::Direct);
        assert!(plan.target.is_none());
        assert!(plan.required.is_empty());
        assert!(plan.host.alias.is_empty());
    }

    #[test]
    fn names_resolve_aliases_and_reject_malformed_brackets() {
        let key = SecretKey::generate().public();
        let operator = SecretKey::generate().public();
        let document =
            format!(r#"{{"version":1,"operator":"{operator}","names":{{"laptop":"{key}"}}}}"#);
        let names = Names::from_json(document.as_bytes(), Path::new("test")).unwrap();
        assert_eq!(names.lookup("laptop"), Some(("laptop", key)));

        let mut parsed = parsed_ssh("laptop");
        let target = lookup_target_with(&host_for("laptop"), &parsed, &names)
            .unwrap()
            .unwrap();
        assert!(matches!(target, Target::Name(name) if name == "laptop"));

        // A config alias resolves through HostName too.
        parsed.destination = Some("laptop-alias".to_owned());
        let mut configured = host_for("laptop-alias");
        configured.hostname = "laptop".to_owned();
        let target = lookup_target_with(&configured, &parsed, &names)
            .unwrap()
            .unwrap();
        assert!(matches!(target, Target::Name(name) if name == "laptop"));

        parsed.destination = Some(format!("[{key}]"));
        let target = lookup_target_with(&host_for("laptop"), &parsed, &names)
            .unwrap()
            .unwrap();
        assert!(matches!(target, Target::Key(found) if found == key));

        parsed.destination = Some(key.to_string());
        let target = lookup_target_with(&host_for("laptop"), &parsed, &names)
            .unwrap()
            .unwrap();
        assert!(matches!(target, Target::Key(found) if found == key));

        parsed.destination = Some("[not-a-node-key]".to_owned());
        let error = lookup_target_with(&host_for("laptop"), &parsed, &names)
            .err()
            .unwrap();
        assert_eq!(error_kind(error), "usage");

        parsed.destination = Some("github.com".to_owned());
        assert!(
            lookup_target_with(&host_for("github.com"), &parsed, &names)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn names_json_rejects_non_key_bindings_and_conflicts() {
        let bad = br#"{"version":1,"names":{"laptop":"not-a-key"}}"#;
        assert!(Names::from_json(bad, Path::new("bad")).is_err());

        let first = SecretKey::generate().public();
        let second = SecretKey::generate().public();
        let one = Names::from_json(
            format!(r#"{{"names":{{"laptop":"{first}"}}}}"#).as_bytes(),
            Path::new("one"),
        )
        .unwrap();
        let mut two = Names::from_json(
            format!(r#"{{"names":{{"laptop":"{second}"}}}}"#).as_bytes(),
            Path::new("two"),
        )
        .unwrap();
        assert!(two.merge(one).is_err());
    }

    #[test]
    fn config_file_directives_change_the_plan() {
        for (directive, expected) in [
            ("StrictHostKeyChecking ask", &["A8", "E8"][..]),
            ("UserKnownHostsFile none", &["A8", "E8"][..]),
            ("PasswordAuthentication yes", &["A12"][..]),
            ("ForwardAgent yes", &["C8", "E9"][..]),
            ("ForwardX11 yes", &["C9", "E9"][..]),
            ("ControlMaster auto", &["E10"][..]),
        ] {
            let root = tempfile::tempdir().unwrap();
            let home = root.path().join("home");
            std::fs::create_dir_all(home.join(".ssh")).unwrap();
            std::fs::write(
                home.join(".ssh/config"),
                format!("Host laptop\n  {directive}\n"),
            )
            .unwrap();
            let parsed = parsed_ssh("laptop");
            let env = config::ConfigEnvironment::new(&home, "tester");
            let (host, report) =
                config::load_report_with(&parsed, &env, Path::new("/nonexistent-oracle")).unwrap();
            let mut context = ScanContext::from_environment();
            context.local_account = Some("tester".to_owned());
            context.apply_report(&report);
            let required = capability::scan_with(&parsed, &host, &context);
            for id in expected {
                assert!(required.contains(id), "{directive}: missing {id}");
            }
            assert!(!required.contains("delegate.unknown"), "{directive}");
            let probes = FakeProbes::new(true, BridgeStatus::Disabled);
            let decision = decide_with(
                &parsed,
                &host,
                Some(&Target::Name("laptop".to_owned())),
                &required,
                &probes,
            )
            .unwrap();
            assert_eq!(decision.tier, Tier::Direct, "{directive}");
            assert!(decision.warning.is_some(), "{directive}");
        }

        let mut parsed = parsed_ssh("laptop");
        for (key, value) in [
            ("passwordauthentication", "yes"),
            ("userknownhostsfile", "none"),
            ("forwardagent", "yes"),
            ("forwardx11", "yes"),
            ("controlmaster", "auto"),
        ] {
            parsed
                .options
                .push((key.to_owned(), Some(value.to_owned())));
        }
        let required = capability::scan(&parsed, &host_for("laptop"));
        for id in ["A8", "A12", "C8", "C9", "E8", "E9", "E10"] {
            assert!(required.contains(id), "CLI: missing {id}");
        }
    }
}
