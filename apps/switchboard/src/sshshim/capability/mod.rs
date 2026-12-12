//! Capability registry and required-set scan. Lane B owns this module.
//!
//! The registry is data: one row per `SSH_REPLACEMENT_SPEC.md` §3 entry plus
//! the `delegate.unknown` catch-all. `scan_with` maps an invocation and its
//! effective host onto the exact rows the executor must support.

use std::collections::BTreeSet;
use std::path::Path;
use std::str::FromStr;

use iroh::PublicKey;

#[cfg(test)]
use super::Surface;
use super::{
    BindSpec, Capability, CapabilityId, DialSpec, EffectiveHost, Family, ForwardSpec, NativeImpl,
    ParsedInvocation, Phase, Role, TtyMode,
};

/// The delivery phase of this build. Phase four (`Copy.Open`, native copy,
/// `-f`) is optional and not part of this build, so its rows are non-native.
pub const BUILD_PHASE: Phase = Phase::Three;

const UNKNOWN: CapabilityId = "delegate.unknown";

macro_rules! row {
    ($id:literal, [$($surface:ident),+], $native:ident, $phase:ident, $notes:literal) => {
        Capability {
            id: $id,
            #[cfg(test)]
            surfaces: &[$(Surface::$surface),+],
            native: NativeImpl::$native,
            phase: Phase::$phase,
            #[cfg(test)]
            notes: $notes,
        }
    };
}

/// Every capability row, sorted by ID for deterministic tests.
pub fn registry() -> &'static [Capability] {
    &[
        row!(
            "A1",
            [Destination, Session],
            Shell,
            One,
            "interactive ssh target"
        ),
        row!(
            "A2",
            [Destination],
            Shell,
            One,
            "pinned name from names.json"
        ),
        row!(
            "A3",
            [Destination],
            Shell,
            One,
            "node key; never tier three"
        ),
        row!(
            "A4",
            [Destination, Config],
            Shell,
            One,
            "config alias to enrolled host"
        ),
        row!(
            "A5",
            [Destination],
            Shell,
            One,
            "-l equals the native account"
        ),
        row!(
            "A6",
            [Destination],
            None,
            Never,
            "other User; bridge or tier three"
        ),
        row!(
            "A7",
            [Destination],
            Shell,
            One,
            "identity files, certs, agent keys ignored"
        ),
        row!(
            "A8",
            [Destination],
            Shell,
            One,
            "host-key directives ignored; pinned node key wins"
        ),
        row!(
            "A9",
            [Destination],
            None,
            Never,
            "ProxyJump/ProxyCommand; tier three"
        ),
        row!(
            "A10",
            [Destination, Failure],
            None,
            Never,
            "config proxy invokes the shim; recursion"
        ),
        row!(
            "A11",
            [Destination],
            None,
            Never,
            "port other than 22; tier three"
        ),
        row!(
            "A12",
            [Destination],
            None,
            Never,
            "password/kbd-interactive auth; tier three"
        ),
        row!("A13", [Session], Shell, One, "RequestTTY/RemoteCommand"),
        row!("A14", [Config], Shell, One, "-F alternate config parsed"),
        row!(
            "A15",
            [Destination, Failure],
            None,
            Never,
            "no routable destination; usage failure"
        ),
        row!(
            "B1",
            [Session],
            Shell,
            One,
            "login shell with automatic PTY"
        ),
        row!(
            "B2",
            [Session],
            Shell,
            One,
            "remote command joined with spaces"
        ),
        row!("B3", [Session], Shell, One, "forced or suppressed TTY"),
        row!(
            "B4",
            [Session],
            Shell,
            One,
            "binary stdio on separate streams"
        ),
        row!("B5", [Session], Shell, One, "exit status and signal match"),
        row!("B6", [Session], Shell, One, "resize and Ctrl-C"),
        row!("B7", [Session], Shell, One, "LANG/LC_*/TERM/TZ allowlist"),
        row!(
            "B8",
            [Session, Config],
            Shell,
            One,
            "SendEnv/SetEnv; GIT_PROTOCOL by explicit request; unlisted variables delegate"
        ),
        row!(
            "B9",
            [Session],
            Shell,
            One,
            "ConnectionAttempts/ConnectTimeout enforced by the native dial deadline"
        ),
        row!(
            "B10",
            [Session],
            Shell,
            Two,
            "ServerAliveInterval/ServerAliveCountMax enforced by native keepalive"
        ),
        row!("B11", [Session], Shell, One, "BatchMode: no prompt"),
        row!("B12", [Session], Shell, One, "-C compression is a no-op"),
        row!(
            "B13",
            [Session],
            Shell,
            One,
            "-4/-6 and AddressFamily filter the native dial"
        ),
        row!(
            "B14",
            [Session],
            None,
            Never,
            "-e/-m/-s or unknown -o delegate"
        ),
        row!(
            "B15",
            [Session],
            Shell,
            Three,
            "-f forks the native session after Ready and bound forwards"
        ),
        row!(
            "B16",
            [Session, Config],
            Shell,
            Two,
            "LogLevel and -v/-q are enforced by shim-local logging"
        ),
        row!("C1", [Forwarding], Forward, Two, "-L TCP forwarding"),
        row!("C2", [Forwarding], Forward, Two, "-L local Unix endpoint"),
        row!("C3", [Forwarding], Forward, Two, "-L target Unix endpoint"),
        row!(
            "C4",
            [Forwarding],
            ForwardReverse,
            Two,
            "-R remote forwarding"
        ),
        row!(
            "C5",
            [Forwarding],
            Forward,
            Two,
            "-D SOCKS5 no-auth CONNECT"
        ),
        row!("C6", [Forwarding], Forward, Two, "-W stdio forwarding"),
        row!(
            "C7",
            [Forwarding, Config],
            Forward,
            Two,
            "config forwards use the same frames"
        ),
        row!(
            "C8",
            [Forwarding],
            None,
            Never,
            "-A agent forwarding; bridge only"
        ),
        row!(
            "C9",
            [Forwarding],
            None,
            Never,
            "-X/-Y X11 forwarding; bridge only"
        ),
        row!(
            "C10",
            [Forwarding],
            None,
            Never,
            "GatewayPorts and wildcard binds; bridge/direct"
        ),
        row!(
            "C11",
            [Forwarding],
            Forward,
            Two,
            "-N with forwards: no session"
        ),
        row!(
            "C12",
            [Forwarding],
            Forward,
            Two,
            "ExitOnForwardFailure: bind before success"
        ),
        row!(
            "C13",
            [Forwarding],
            Forward,
            Two,
            "ClearAllForwardings: no forwards"
        ),
        row!(
            "C14",
            [Forwarding],
            None,
            Never,
            "-o Tunnel and -w delegate"
        ),
        row!("C15", [Forwarding], None, Never, "LocalCommand delegates"),
        row!(
            "D1",
            [Transfer],
            Copy,
            Four,
            "scp upload/download delegated until phase four"
        ),
        row!(
            "D2",
            [Transfer],
            Copy,
            Four,
            "scp -r/-p/-l/-C delegated until phase four"
        ),
        row!(
            "D3",
            [Transfer],
            None,
            Never,
            "scp -S other transport; tier three"
        ),
        row!(
            "D4",
            [Transfer],
            Copy,
            Four,
            "sftp delegated until phase four"
        ),
        row!(
            "D5",
            [Transfer],
            Copy,
            Four,
            "sftp -b/-r/-P/-i delegated until phase four"
        ),
        row!(
            "D6",
            [Transfer],
            None,
            Never,
            "sftp -S other transport; tier three"
        ),
        row!(
            "D7",
            [Transfer],
            None,
            Never,
            "local-to-local transfer; tier three"
        ),
        row!(
            "D8",
            [Transfer],
            Copy,
            Four,
            "native copy only when the peer has no sshd"
        ),
        row!(
            "E1",
            [Config],
            Shell,
            One,
            "Host/HostName/Include/! routing; first match wins"
        ),
        row!(
            "E2",
            [Config],
            Shell,
            One,
            "Match/CanonicalizeHostname via the ssh -G oracle"
        ),
        row!(
            "E3",
            [Config, Destination],
            None,
            Never,
            "Port other than 22; tier three"
        ),
        row!(
            "E4",
            [Config, Destination],
            None,
            Never,
            "ProxyJump/ProxyCommand is caller transport"
        ),
        row!(
            "E5",
            [Config, Forwarding],
            Forward,
            Two,
            "config forwards use native frames"
        ),
        row!(
            "E6",
            [Config, Session],
            Shell,
            One,
            "RequestTTY/RemoteCommand/env are native"
        ),
        row!(
            "E7",
            [Config, Session],
            None,
            One,
            "TCPKeepAlive still delegates; timeouts and keepalive are native"
        ),
        row!(
            "E8",
            [Config],
            None,
            Never,
            "host-key directives are OpenSSH's; trust is pinned"
        ),
        row!(
            "E9",
            [Config, Forwarding],
            None,
            Never,
            "agent/X11 forwarding forces delegation"
        ),
        row!(
            "E10",
            [Config],
            None,
            Never,
            "control master forces delegation"
        ),
        row!(
            "E11",
            [Config],
            None,
            Never,
            "unknown directive adds delegate.unknown"
        ),
        row!("E12", [Config], None, Never, "-M/-S/-O force delegation"),
        row!(
            "E13",
            [Config],
            None,
            Never,
            "-G/-Q/-V/-h are local-only and bypass planning"
        ),
        row!(
            "E14",
            [Config],
            Shell,
            One,
            "-v/-q shim log; -E delegates to OpenSSH"
        ),
        row!(
            "E15",
            [Config, Destination],
            None,
            Two,
            "non-default User needs tier two or three"
        ),
        Capability {
            id: UNKNOWN,
            #[cfg(test)]
            surfaces: &[
                Surface::Destination,
                Surface::Session,
                Surface::Forwarding,
                Surface::Transfer,
                Surface::Config,
            ],
            native: NativeImpl::None,
            phase: Phase::Never,
            #[cfg(test)]
            notes: "unknown or unparsed form; never native",
        },
    ]
}

pub fn get(id: CapabilityId) -> Option<&'static Capability> {
    registry().iter().find(|capability| capability.id == id)
}

fn phase_rank(phase: Phase) -> u8 {
    match phase {
        Phase::One => 1,
        Phase::Two => 2,
        Phase::Three => 3,
        Phase::Four => 4,
        Phase::Never => u8::MAX,
    }
}

/// A phase later than the running build is non-native in that build.
#[cfg(test)]
pub fn phase_enabled(phase: Phase) -> bool {
    phase_enabled_at(phase, BUILD_PHASE)
}

pub fn phase_enabled_at(phase: Phase, build: Phase) -> bool {
    phase_rank(phase) <= phase_rank(build)
}

pub fn is_native(id: CapabilityId) -> bool {
    is_native_at(id, BUILD_PHASE)
}

pub fn is_native_at(id: CapabilityId, build: Phase) -> bool {
    get(id).is_some_and(|capability| {
        !matches!(capability.native, NativeImpl::None) && phase_enabled_at(capability.phase, build)
    })
}

/// Extra resolution state `scan` cannot derive from argv/config alone. The
/// planner fills it after the target lookup; tests use it directly.
#[derive(Clone, Debug, Default)]
pub struct ScanContext {
    pub local_account: Option<String>,
    /// Every alias currently bound in `names.json`.
    pub pinned: BTreeSet<String>,
    pub target_is_key: bool,
    pub target_is_name: bool,
    /// The peer has no `sshd`, so native copy (phase four) would be required.
    pub copy_without_sshd: bool,
    /// The effective config contains a directive this build does not know.
    pub unknown_config: bool,
    /// Effective config-file/CLI facts that have no `EffectiveHost` field.
    pub host_key_configured: bool,
    pub password_authentication: bool,
    pub kbd_interactive: bool,
    pub challenge_response: bool,
    pub forward_agent: bool,
    pub forward_x11: bool,
    pub forward_x11_trusted: bool,
    pub control_master: bool,
}

impl ScanContext {
    pub fn from_environment() -> Self {
        Self {
            local_account: local_account(),
            ..Self::default()
        }
    }

    /// Apply the resolver's effective (first-value-wins, CLI-overridden)
    /// facts. For boolean switches `None` and explicit `no` are both off.
    pub fn apply_report(&mut self, report: &super::config::Report) {
        self.host_key_configured = report.host_key_configured;
        self.password_authentication = report.password_authentication == Some(true);
        self.kbd_interactive = report.kbd_interactive == Some(true);
        self.challenge_response = report.challenge_response == Some(true);
        self.forward_agent = report.forward_agent == Some(true);
        self.forward_x11 = report.forward_x11 == Some(true);
        self.forward_x11_trusted = report.forward_x11_trusted == Some(true);
        self.control_master = report.control_master == Some(true);
    }
}

/// Required capabilities for this invocation. Unknown or unparsed forms add
/// `delegate.unknown`, which is never native.
#[cfg(test)]
pub fn scan(parsed: &ParsedInvocation, host: &EffectiveHost) -> BTreeSet<CapabilityId> {
    let mut context = ScanContext::from_environment();
    // Without the name store, every non-key destination may be a pinned name.
    // The row is native; resolution decides whether the target exists.
    context.target_is_name = target_text(parsed).is_some_and(|text| !looks_key_shaped(&text));
    scan_with(parsed, host, &context)
}

/// The required set, given resolution facts the planner already knows.
pub fn scan_with(
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    context: &ScanContext,
) -> BTreeSet<CapabilityId> {
    let mut required = BTreeSet::new();
    let destination = target_text(parsed);
    let role = parsed.role;

    if parsed.local_only {
        required.insert("E13");
        if unknown_form(parsed) {
            required.insert(UNKNOWN);
        }
        return required;
    }

    // A. Destination and identity.
    if destination.is_some() {
        let key_shaped =
            context.target_is_key || destination.as_deref().is_some_and(looks_key_shaped);
        if role == Role::Ssh {
            required.insert("A1");
        }
        if context.target_is_name
            || destination
                .as_deref()
                .is_some_and(|name| context.pinned.contains(name))
            || pinned_effective_name(host, context)
        {
            required.insert("A2");
        }
        if key_shaped {
            required.insert("A3");
        }
        if !host.alias.is_empty() && !host.hostname.is_empty() && host.alias != host.hostname {
            required.insert("A4");
        }
    } else if role == Role::Ssh {
        required.insert("A15");
    }
    if let Some(user) = &host.user {
        match &context.local_account {
            Some(local) if local == user => {
                required.insert("A5");
            }
            _ => {
                required.insert("A6");
            }
        }
    }
    if identity_configured(parsed, host) {
        required.insert("A7");
    }
    if context.host_key_configured || host_key_option(parsed) {
        required.insert("A8");
        required.insert("E8");
    }
    let proxy = proxy_configured(parsed, host);
    if proxy {
        required.insert("A9");
        if recursion_configured(parsed, host) {
            required.insert("A10");
        }
    }
    if port_configured(parsed, host).is_some() {
        required.insert("A11");
    }
    if password_auth_configured(parsed, context) {
        required.insert("A12");
    }
    if tty_or_command_configured(parsed, host) {
        required.insert("A13");
    }
    if parsed.config_file.is_some() {
        required.insert("A14");
    }

    // B. Session.
    if role == Role::Ssh && destination.is_some() {
        let session = !parsed.no_command;
        if session {
            required.insert("B1");
            required.insert("B4");
            required.insert("B5");
            required.insert("B7");
            if parsed.tty != TtyMode::Never {
                required.insert("B6");
            }
            if remote_command(parsed, host) {
                required.insert("B2");
            }
            if parsed.tty != TtyMode::Auto || option_present(parsed, "requesttty") {
                required.insert("B3");
            }
            if send_env_configured(parsed, host) {
                required.insert("B8");
                // A SendEnv pattern must be confined to the allowlist even
                // when no matching variable exists in the current process.
                if host
                    .send_env
                    .iter()
                    .chain(host.set_env.iter().map(|(name, _)| name))
                    .any(|name| name != "GIT_PROTOCOL" && !super::native::allowlisted(name))
                {
                    required.insert(UNKNOWN);
                }
            }
        }
        if timeout_configured(parsed, host) {
            required.insert("B9");
        }
        if keepalive_configured(parsed, host) {
            required.insert("B10");
        }
        if option_yes(parsed, "batchmode") {
            required.insert("B11");
        }
        if option_yes(parsed, "compression") {
            required.insert("B12");
        }
        if address_family_configured(parsed) || host.address_family != Family::Any {
            required.insert("B13");
        }
        if unknown_form(parsed) || delegated_session_option(parsed) {
            required.insert("B14");
        }
        if super::argv::fork_flag(parsed) {
            required.insert("B15");
        }
        if option_present(parsed, "loglevel") || host.log_level.is_some() {
            required.insert("B16");
        }
        // `-N` and `-W` run no shell session, so the forwarding lane never
        // consumes B9/B10/B16. Delegate those invocations instead of
        // silently dropping the requested option.
        if parsed.forwarding_only()
            && (timeout_configured(parsed, host)
                || keepalive_configured(parsed, host)
                || option_present(parsed, "loglevel")
                || host.log_level.is_some()
                || short_flag(parsed, 'v')
                || short_flag(parsed, 'q'))
        {
            required.insert(UNKNOWN);
        }
    } else if option_present(parsed, "loglevel") || host.log_level.is_some() {
        required.insert("B16");
    }

    // C. Forwarding.
    if role == Role::Ssh {
        scan_forwards(parsed, host, context, &mut required);
    }

    // D. Transfer.
    match role {
        Role::Scp => scan_scp(parsed, context, &mut required),
        Role::Sftp => scan_sftp(parsed, context, &mut required),
        Role::Ssh => {}
    }

    // E. Config and client state.
    if destination.is_some() && (!host.alias.is_empty() || !host.hostname.is_empty()) {
        required.insert("E1");
    }
    if host.source != super::ConfigSource::Parsed
        || option_present(parsed, "canonicalizehostname")
        || option_present(parsed, "match")
    {
        required.insert("E2");
    }
    if port_configured(parsed, host).is_some() {
        required.insert("E3");
    }
    if proxy {
        required.insert("E4");
    }
    if !host.local_forwards.is_empty()
        || !host.remote_forwards.is_empty()
        || !host.dynamic_forwards.is_empty()
    {
        required.insert("E5");
    }
    if tty_or_command_configured(parsed, host) || send_env_configured(parsed, host) {
        required.insert("E6");
    }
    if option_present(parsed, "tcpkeepalive") {
        // ConnectTimeout/ConnectionAttempts and ServerAlive* are native
        // (B9/B10); only TCPKeepAlive still needs the delegated client.
        required.insert("E7");
    }
    if agent_or_x11(parsed, context) {
        required.insert("E9");
    }
    if control_master_configured(parsed, context) {
        required.insert("E10");
    }
    if unknown_form(parsed) || context.unknown_config {
        required.insert("E11");
    }
    if control_shortcut_configured(parsed) {
        required.insert("E12");
    }
    if short_flag(parsed, 'v') || short_flag(parsed, 'q') {
        required.insert("E14");
    }
    if option_present(parsed, "logfile") {
        // `-E` writes OpenSSH's own debug log; the shim has no file sink.
        // Delegate rather than accept and ignore the directive.
        required.insert(UNKNOWN);
    }
    if host.user.is_some() && !a5_applies(host, context) {
        required.insert("E15");
    }

    if unknown_form(parsed) || context.unknown_config {
        required.insert(UNKNOWN);
    }

    required
}

fn target_text(parsed: &ParsedInvocation) -> Option<String> {
    parsed.destination.clone().or_else(|| {
        parsed
            .transfer
            .as_ref()?
            .operands
            .iter()
            .find_map(|operand| operand.host.clone())
    })
}

fn looks_key_shaped(destination: &str) -> bool {
    key_text(destination).is_some()
}

/// `[<public key>]` or a bare Iroh public key. A bracketed text is always
/// treated as a key attempt, never as a hostname.
fn key_text(destination: &str) -> Option<&str> {
    if let Some(inner) = destination.strip_prefix('[') {
        return inner.strip_suffix(']');
    }
    if PublicKey::from_str(destination).is_ok() {
        Some(destination)
    } else {
        None
    }
}

fn pinned_effective_name(host: &EffectiveHost, context: &ScanContext) -> bool {
    (context.target_is_name
        && (context.pinned.contains(&host.hostname) || context.pinned.contains(&host.alias)))
        || context.pinned.contains(&host.hostname)
        || context.pinned.contains(&host.alias)
}

fn option_matches(key: &str, wanted: &str) -> bool {
    key.trim_start_matches('-').eq_ignore_ascii_case(wanted)
}

pub fn option_present(parsed: &ParsedInvocation, wanted: &str) -> bool {
    parsed
        .options
        .iter()
        .any(|(key, _)| option_matches(key, wanted))
}

pub fn option_value<'a>(parsed: &'a ParsedInvocation, wanted: &str) -> Option<Option<&'a str>> {
    parsed
        .options
        .iter()
        .find(|(key, _)| option_matches(key, wanted))
        .map(|(_, value)| value.as_deref())
}

fn value_is_yes(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(value) => matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "yes" | "true" | "on" | "1" | "clientspecified" | "force" | "always"
        ),
    }
}

pub fn option_yes(parsed: &ParsedInvocation, wanted: &str) -> bool {
    option_present(parsed, wanted) && value_is_yes(option_value(parsed, wanted).flatten())
}

fn any_option(parsed: &ParsedInvocation, names: &[&str]) -> bool {
    names.iter().any(|name| option_present(parsed, name))
}

fn identity_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    !parsed.identity_files.is_empty()
        || !host.identity_files.is_empty()
        || any_option(
            parsed,
            &[
                "identityfile",
                "certificatefile",
                "identityagent",
                "pkcs11provider",
            ],
        )
}

fn host_key_option(parsed: &ParsedInvocation) -> bool {
    any_option(
        parsed,
        &[
            "stricthostkeychecking",
            "userknownhostsfile",
            "globalknownhostsfile",
            "hostkeyalgorithms",
            "checkhostip",
            "hostkeyalias",
            "updatehostkeys",
            "verifyhostkeydns",
        ],
    )
}

fn proxy_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    parsed.proxy_jump.is_some()
        || host.proxy_jump.is_some()
        || host.proxy_command.is_some()
        || option_present(parsed, "proxyjump")
        || option_present(parsed, "proxycommand")
}

fn proxy_command_text<'a>(
    parsed: &'a ParsedInvocation,
    host: &'a EffectiveHost,
) -> Option<&'a str> {
    host.proxy_command
        .as_deref()
        .or_else(|| option_value(parsed, "proxycommand").flatten())
}

fn recursion_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    proxy_command_text(parsed, host).is_some_and(invokes_shim)
}

pub fn invokes_shim(command: &str) -> bool {
    let current = std::env::current_exe()
        .ok()
        .and_then(|path| path.canonicalize().ok());
    for token in command.split_whitespace() {
        let token = token.trim_matches('"').trim_matches('\'');
        let path = Path::new(token);
        if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
            if name.eq_ignore_ascii_case("switchboard")
                || name.eq_ignore_ascii_case("switchboard.exe")
            {
                return true;
            }
            if matches!(
                name,
                "ssh" | "scp" | "sftp" | "ssh.exe" | "scp.exe" | "sftp.exe"
            ) && let Some(current) = &current
                && path.is_absolute()
                && path.canonicalize().ok().as_ref() == Some(current)
            {
                return true;
            }
        }
    }
    // Quoted paths with spaces still expose the shim's proxy role.
    command.contains("switchboard proxy") || command.contains("switchboard.exe proxy")
}

fn port_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> Option<u16> {
    parsed
        .port
        .filter(|port| *port != 22)
        .or_else(|| host.port.filter(|port| *port != 22))
}

fn password_auth_configured(parsed: &ParsedInvocation, context: &ScanContext) -> bool {
    if context.password_authentication
        || context.kbd_interactive
        || context.challenge_response
        || option_yes(parsed, "passwordauthentication")
        || option_yes(parsed, "kbdinteractiveauthentication")
        || option_yes(parsed, "challengeresponseauthentication")
    {
        return true;
    }
    option_value(parsed, "preferredauthentications")
        .flatten()
        .is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            value.contains("password") || value.contains("keyboard-interactive")
        })
        || option_value(parsed, "pubkeyauthentication")
            .flatten()
            .is_some_and(|value| {
                matches!(value.trim().to_ascii_lowercase().as_str(), "no" | "false")
            })
}

fn remote_command(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    !parsed.remote_command.is_empty()
        || host.remote_command.is_some()
        || option_present(parsed, "remotecommand")
}

fn tty_or_command_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    parsed.tty != TtyMode::Auto
        || remote_command(parsed, host)
        || option_present(parsed, "requesttty")
}

fn send_env_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    !host.send_env.is_empty()
        || !host.set_env.is_empty()
        || option_present(parsed, "sendenv")
        || option_present(parsed, "setenv")
}

fn timeout_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    host.connect_timeout.is_some()
        || option_present(parsed, "connecttimeout")
        || option_present(parsed, "connectionattempts")
}

fn keepalive_configured(parsed: &ParsedInvocation, host: &EffectiveHost) -> bool {
    host.server_alive.is_some()
        || option_present(parsed, "serveraliveinterval")
        || option_present(parsed, "serveralivecountmax")
        || option_present(parsed, "tcpkeepalive")
}

fn address_family_configured(parsed: &ParsedInvocation) -> bool {
    matches!(
        option_value(parsed, "addressfamily")
            .flatten()
            .map(|value| value.trim().to_ascii_lowercase()),
        Some(value) if value == "inet" || value == "inet6"
    )
}

fn delegated_session_option(parsed: &ParsedInvocation) -> bool {
    any_option(parsed, &["escapechar", "macs", "subsystem"])
}

fn agent_or_x11(parsed: &ParsedInvocation, context: &ScanContext) -> bool {
    context.forward_agent
        || context.forward_x11
        || context.forward_x11_trusted
        || option_yes(parsed, "forwardagent")
        || option_yes(parsed, "forwardx11")
        || option_yes(parsed, "forwardx11trusted")
}

fn control_master_configured(parsed: &ParsedInvocation, context: &ScanContext) -> bool {
    context.control_master
        || option_present(parsed, "controlmaster")
        || option_present(parsed, "controlpath")
        || option_present(parsed, "controlpersist")
}

fn control_shortcut_configured(parsed: &ParsedInvocation) -> bool {
    option_present(parsed, "controlmaster")
        || option_present(parsed, "controlpath")
        || option_present(parsed, "controlpersist")
        || option_present(parsed, "controlcommand")
}

fn scan_forwards(
    parsed: &ParsedInvocation,
    host: &EffectiveHost,
    context: &ScanContext,
    required: &mut BTreeSet<CapabilityId>,
) {
    let remote_requested = option_present(parsed, "remoteforward");
    let local_requested = option_present(parsed, "localforward");
    // `parsed.forwards` holds both -L and -R. When only -R was requested the
    // specs are remote; otherwise classify local rows from them.
    let parsed_local: &[ForwardSpec] = if remote_requested && !local_requested {
        &[]
    } else {
        &parsed.forwards
    };
    let mut any_forward = !parsed_local.is_empty() || !host.local_forwards.is_empty();

    for spec in parsed_local.iter().chain(host.local_forwards.iter()) {
        classify_local_forward(spec, required);
    }
    if remote_requested || !host.remote_forwards.is_empty() {
        required.insert("C4");
        any_forward = true;
        for spec in &host.remote_forwards {
            if wildcard_bind(spec.bind.as_ref()) {
                required.insert("C10");
            }
        }
    }
    if !parsed.dynamic_forwards.is_empty() || !host.dynamic_forwards.is_empty() {
        required.insert("C5");
        any_forward = true;
    }
    for bind in parsed
        .dynamic_forwards
        .iter()
        .chain(host.dynamic_forwards.iter())
    {
        if wildcard_bind(Some(bind)) {
            required.insert("C10");
        }
    }
    if option_present(parsed, "stdioforward") {
        required.insert("C6");
        any_forward = true;
    }
    if !host.local_forwards.is_empty()
        || !host.remote_forwards.is_empty()
        || !host.dynamic_forwards.is_empty()
    {
        required.insert("C7");
    }
    if context.forward_agent || option_yes(parsed, "forwardagent") {
        required.insert("C8");
    }
    if context.forward_x11
        || context.forward_x11_trusted
        || option_yes(parsed, "forwardx11")
        || option_yes(parsed, "forwardx11trusted")
    {
        required.insert("C9");
    }
    if option_yes(parsed, "gatewayports") {
        required.insert("C10");
    }
    if parsed.no_command && any_forward {
        required.insert("C11");
    }
    if option_yes(parsed, "exitonforwardfailure") {
        required.insert("C12");
    }
    if option_yes(parsed, "clearallforwardings") {
        required.insert("C13");
    }
    if tunnel_configured(parsed) {
        required.insert("C14");
    }
    if option_present(parsed, "localcommand") {
        required.insert("C15");
    }
}

fn classify_local_forward(spec: &ForwardSpec, required: &mut BTreeSet<CapabilityId>) {
    if matches!(spec.bind, Some(BindSpec::Unix(_))) {
        required.insert("C2");
    }
    match &spec.dial {
        DialSpec::Unix(_) => {
            required.insert("C3");
        }
        DialSpec::Tcp { .. } => {
            required.insert("C1");
        }
    }
    if wildcard_bind(spec.bind.as_ref()) {
        required.insert("C10");
    }
}

fn wildcard_bind(bind: Option<&BindSpec>) -> bool {
    match bind {
        Some(BindSpec::Tcp {
            host: Some(host), ..
        }) => {
            matches!(host.as_str(), "*" | "0.0.0.0" | "::" | "[::]" | "")
        }
        _ => false,
    }
}

fn tunnel_configured(parsed: &ParsedInvocation) -> bool {
    match option_value(parsed, "tunnel").flatten() {
        Some(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "no" | "none" | "false"
        ),
        None => option_present(parsed, "tunnel") || option_present(parsed, "tunneldevice"),
    }
}

fn scan_scp(
    parsed: &ParsedInvocation,
    context: &ScanContext,
    required: &mut BTreeSet<CapabilityId>,
) {
    let Some(transfer) = parsed.transfer.as_ref() else {
        required.insert(UNKNOWN);
        return;
    };
    let remote = transfer
        .operands
        .iter()
        .any(|operand| operand.host.is_some());
    let all_local = !transfer.operands.is_empty()
        && transfer
            .operands
            .iter()
            .all(|operand| operand.host.is_none());
    if remote {
        required.insert("D1");
        if context.copy_without_sshd {
            required.insert("D8");
        }
    }
    if all_local {
        required.insert("D7");
    }
    if transfer.recursive || transfer.preserve || any_option(parsed, &["limit", "compression"]) {
        required.insert("D2");
    }
    if transfer.server_program.is_some() {
        required.insert("D3");
    }
}

fn scan_sftp(
    parsed: &ParsedInvocation,
    context: &ScanContext,
    required: &mut BTreeSet<CapabilityId>,
) {
    let Some(transfer) = parsed.transfer.as_ref() else {
        required.insert(UNKNOWN);
        return;
    };
    let remote = transfer
        .operands
        .iter()
        .any(|operand| operand.host.is_some());
    let all_local = !transfer.operands.is_empty()
        && transfer
            .operands
            .iter()
            .all(|operand| operand.host.is_none());
    if remote {
        required.insert("D4");
        if context.copy_without_sshd {
            required.insert("D8");
        }
    }
    if all_local {
        required.insert("D7");
    }
    if transfer.batch_file.is_some()
        || transfer.recursive
        || parsed.port.is_some()
        || !parsed.identity_files.is_empty()
        || any_option(parsed, &["batchfile", "numrequests", "buffer"])
    {
        required.insert("D5");
    }
    if transfer.server_program.is_some() {
        required.insert("D6");
    }
}

fn a5_applies(host: &EffectiveHost, context: &ScanContext) -> bool {
    match (&host.user, &context.local_account) {
        (Some(user), Some(local)) => user == local,
        _ => true,
    }
}

fn local_account() -> Option<String> {
    ["USER", "LOGNAME", "USERNAME"]
        .into_iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
}

/// Unknown argv tokens and unknown `-o` directive names. Known directives are
/// parsed by argv; an unrecognized directive can never be dropped silently.
fn unknown_form(parsed: &ParsedInvocation) -> bool {
    parsed.unknown.iter().any(|token| !logging_flag(token))
        || parsed.options.iter().any(|(key, _)| !known_option(key))
}

fn logging_flag(token: &str) -> bool {
    token == "-v"
        || token == "-q"
        || token == "-E"
        || token.starts_with("-E")
        || (token.starts_with('-')
            && !token.starts_with("--")
            && token[1..]
                .chars()
                .all(|character| matches!(character, 'v' | 'q')))
}

fn known_option(key: &str) -> bool {
    const KNOWN: &[&str] = &[
        "addressfamily",
        "agentforward",
        "batchfile",
        "batchmode",
        "bindaddress",
        "bindinterface",
        "configfile",
        "legacyprotocol",
        "noreadahead",
        "nostrictfilenames",
        "preserve",
        "query",
        "recursive",
        "remotetoremote",
        "servermode",
        "sftpoption",
        "throughlocal",
        "buffer",
        "canonicalizehostname",
        "casignaturealgorithms",
        "certificatefile",
        "challengeresponseauthentication",
        "channeltype",
        "checkhostip",
        "ciphers",
        "clearallforwardings",
        "compression",
        "connecttimeout",
        "connectionattempts",
        "controlcommand",
        "controlmaster",
        "controlpath",
        "controlpersist",
        "dynamicforward",
        "enablesshkeysign",
        "escapechar",
        "exitonforwardfailure",
        "fingerprinthash",
        "forkafterauthentication",
        "forwardagent",
        "forwardx11",
        "forwardx11trusted",
        "gatewayports",
        "globalknownhostsfile",
        "gssapiauthentication",
        "gssapidelegatecredentials",
        "hashknownhosts",
        "host",
        "hostbasedacceptedalgorithms",
        "hostbasedauthentication",
        "hostkeyalias",
        "hostkeyalgorithms",
        "hostname",
        "identityagent",
        "identityfile",
        "include",
        "ipqos",
        "kbdinteractiveauthentication",
        "limit",
        "localcommand",
        "localforward",
        "logfile",
        "loglevel",
        "macs",
        "match",
        "no",
        "numrequests",
        "permitremoteopen",
        "pkcs11provider",
        "port",
        "preferredauthentications",
        "proxycommand",
        "proxyjump",
        "proxyusefdpass",
        "pubkeyacceptedalgorithms",
        "pubkeyauthentication",
        "refuseconnection",
        "rekeylimit",
        "remoteforward",
        "remotecommand",
        "requesttty",
        "requiredrsasize",
        "securitykeyprovider",
        "sendenv",
        "serveralivecountmax",
        "serveraliveinterval",
        "serverprogram",
        "sessiontype",
        "setenv",
        "stdioforward",
        "stricthostkeychecking",
        "subsystem",
        "tag",
        "tcpkeepalive",
        "tunnel",
        "tunneldevice",
        "updatehostkeys",
        "user",
        "userknownhostsfile",
        "verifyhostkeydns",
        "visualhostkey",
        "warnweakcrypto",
    ];
    let key = key.trim_start_matches('-');
    KNOWN.iter().any(|known| key.eq_ignore_ascii_case(known))
}

/// Raw boolean short-option cluster (`-Avq`). The argv parser canonicalizes
/// recognized flags; this covers `-v`/`-q`, which are logging-only.
fn short_flag(parsed: &ParsedInvocation, letter: char) -> bool {
    let destination = parsed.destination.as_deref();
    for value in &parsed.argv {
        let Some(text) = value.to_str() else {
            continue;
        };
        if destination == Some(text) {
            break;
        }
        let Some(cluster) = text.strip_prefix('-') else {
            continue;
        };
        if cluster.is_empty() || cluster.starts_with('-') {
            continue;
        }
        for character in cluster.chars() {
            if character == letter {
                return true;
            }
            if matches!(
                character,
                'o' | 'p'
                    | 'P'
                    | 'i'
                    | 'l'
                    | 'L'
                    | 'R'
                    | 'D'
                    | 'W'
                    | 'w'
                    | 'J'
                    | 'b'
                    | 'c'
                    | 'F'
                    | 'e'
                    | 'm'
                    | 'S'
                    | 'B'
                    | 'E'
                    | 'I'
                    | 'O'
                    | 'Q'
                    | 's'
            ) {
                break;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sshshim::{ConfigSource, ForwardSpec, TransferInvocation, TransferOperand};
    use iroh::SecretKey;
    use std::ffi::OsString;

    fn parsed_ssh(destination: &str) -> ParsedInvocation {
        let mut parsed = ParsedInvocation::empty(Role::Ssh, vec![OsString::from(destination)]);
        parsed.destination = Some(destination.to_owned());
        parsed
    }

    fn host(destination: &str) -> EffectiveHost {
        EffectiveHost::empty(destination)
    }

    fn context() -> ScanContext {
        ScanContext {
            local_account: Some("aaron".to_owned()),
            ..ScanContext::default()
        }
    }

    fn ids(set: &BTreeSet<CapabilityId>) -> Vec<&'static str> {
        set.iter().copied().collect()
    }

    #[test]
    fn registry_has_every_row_and_phase() {
        let expected = [
            "A1",
            "A2",
            "A3",
            "A4",
            "A5",
            "A6",
            "A7",
            "A8",
            "A9",
            "A10",
            "A11",
            "A12",
            "A13",
            "A14",
            "A15",
            "B1",
            "B2",
            "B3",
            "B4",
            "B5",
            "B6",
            "B7",
            "B8",
            "B9",
            "B10",
            "B11",
            "B12",
            "B13",
            "B14",
            "B15",
            "B16",
            "C1",
            "C2",
            "C3",
            "C4",
            "C5",
            "C6",
            "C7",
            "C8",
            "C9",
            "C10",
            "C11",
            "C12",
            "C13",
            "C14",
            "C15",
            "D1",
            "D2",
            "D3",
            "D4",
            "D5",
            "D6",
            "D7",
            "D8",
            "E1",
            "E2",
            "E3",
            "E4",
            "E5",
            "E6",
            "E7",
            "E8",
            "E9",
            "E10",
            "E11",
            "E12",
            "E13",
            "E14",
            "E15",
            "delegate.unknown",
        ];
        let actual: Vec<_> = registry().iter().map(|row| row.id).collect();
        assert_eq!(actual, expected);
        for row in registry() {
            assert!(!row.surfaces.is_empty(), "{} has no surface", row.id);
            assert!(!row.notes.is_empty(), "{} has no notes", row.id);
            assert!(get(row.id).is_some());
        }
        for phase in [Phase::One, Phase::Two, Phase::Three] {
            assert!(phase_enabled(phase), "{phase:?}");
        }
        // This build stops at phase three; phase four and never are non-native.
        assert!(!phase_enabled(Phase::Four));
        assert!(!phase_enabled(Phase::Never));
        assert!(phase_enabled_at(Phase::Four, Phase::Four));
        assert!(is_native("C1"));
        assert!(!is_native("C8"));
        assert!(!is_native("D1"));
        assert!(is_native_at("D1", Phase::Four));
        assert!(!is_native("delegate.unknown"));
    }

    #[test]
    fn plain_session_required_set() {
        let mut parsed = parsed_ssh("laptop");
        parsed
            .options
            .push(("user".to_owned(), Some("aaron".to_owned())));
        let mut host = host("laptop");
        host.user = Some("aaron".to_owned());
        let context = ScanContext {
            pinned: BTreeSet::from(["laptop".to_owned()]),
            ..context()
        };
        let required = scan_with(&parsed, &host, &context);
        assert_eq!(
            ids(&required),
            ["A1", "A2", "A5", "B1", "B4", "B5", "B6", "B7", "E1"]
        );
        assert!(required.iter().all(|id| is_native(id)));
    }

    #[test]
    fn remote_command_and_forwards_are_native() {
        let mut parsed = parsed_ssh("laptop");
        parsed.remote_command = vec![OsString::from("make"), OsString::from("test")];
        parsed.forwards.push(ForwardSpec {
            bind: Some(BindSpec::Tcp {
                host: Some("127.0.0.1".to_owned()),
                port: 8080,
            }),
            dial: DialSpec::Tcp {
                host: "db".to_owned(),
                port: 5432,
            },
        });
        let required = scan(&parsed, &host("laptop"));
        for id in ["A1", "A13", "B1", "B2", "C1", "E6"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!required.contains("C4"));
        assert!(required.iter().all(|id| is_native(id)));
    }

    #[test]
    fn reverse_forward_is_not_a_local_forward() {
        let mut parsed = parsed_ssh("laptop");
        parsed.forwards.push(ForwardSpec {
            bind: Some(BindSpec::Tcp {
                host: None,
                port: 9000,
            }),
            dial: DialSpec::Tcp {
                host: "localhost".to_owned(),
                port: 3000,
            },
        });
        parsed.options.push((
            "remoteforward".to_owned(),
            Some("9000:localhost:3000".to_owned()),
        ));
        let required = scan(&parsed, &host("laptop"));
        assert!(required.contains("C4"));
        assert!(!required.contains("C1"));
    }

    #[test]
    fn unix_forward_target_is_c3_and_forwarding_flags_are_scanned() {
        let mut parsed = parsed_ssh("laptop");
        parsed.forwards.push(ForwardSpec {
            bind: Some(BindSpec::Tcp {
                host: None,
                port: 8080,
            }),
            dial: DialSpec::Unix("/run/db.sock".into()),
        });
        parsed
            .options
            .push(("forwardagent".to_owned(), Some("yes".to_owned())));
        parsed
            .options
            .push(("dynamicforward".to_owned(), Some("1080".to_owned())));
        parsed.dynamic_forwards.push(BindSpec::Tcp {
            host: None,
            port: 1080,
        });
        parsed
            .options
            .push(("exitonforwardfailure".to_owned(), Some("yes".to_owned())));
        let required = scan(&parsed, &host("laptop"));
        for id in ["C3", "C5", "C8", "C12", "E9"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!required.contains("C1"));
        assert!(!is_native("C8"));
    }

    #[test]
    fn key_destination_requires_key_resolution() {
        let key = SecretKey::generate().public();
        let destination = format!("[{key}]");
        let mut parsed = parsed_ssh(&destination);
        parsed.destination = Some(destination);
        let context = ScanContext {
            target_is_key: true,
            ..context()
        };
        let required = scan_with(&parsed, &host(""), &context);
        assert!(required.contains("A3"));
        assert!(!required.contains("A2"));
        assert!(required.contains("A1"));
    }

    #[test]
    fn log_file_redirection_is_never_dropped_natively() {
        let parsed = crate::sshshim::argv::parse(
            Role::Ssh,
            ["-E", "/tmp/ssh.log", "laptop"]
                .map(OsString::from)
                .to_vec(),
        )
        .unwrap();
        let required = scan(&parsed, &host("laptop"));
        assert!(
            required.contains("delegate.unknown"),
            "missing delegation: {:?}",
            ids(&required)
        );
        assert!(!required.iter().all(|id| is_native(id)));
    }

    #[test]
    fn unknown_forms_are_never_native() {
        let mut parsed = parsed_ssh("laptop");
        parsed.unknown.push("-Z".to_owned());
        parsed.options.push(("madeup".to_owned(), None));
        let required = scan(&parsed, &host("laptop"));
        for id in ["delegate.unknown", "B14", "E11"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!is_native("delegate.unknown"));
    }

    #[test]
    fn public_scan_covers_name_routing_but_not_keys() {
        let parsed = parsed_ssh("laptop");
        assert!(scan(&parsed, &host("laptop")).contains("A2"));
        let key = format!("[{}]", iroh::SecretKey::generate().public());
        let parsed = parsed_ssh(&key);
        assert!(!scan(&parsed, &host("")).contains("A2"));
    }

    #[test]
    fn unknown_config_directive_is_never_dropped() {
        let parsed = parsed_ssh("laptop");
        let context = ScanContext {
            unknown_config: true,
            ..context()
        };
        let required = scan_with(&parsed, &host("laptop"), &context);
        assert!(required.contains("E11"));
        assert!(required.contains("delegate.unknown"));
        assert!(!is_native("E11"));
    }

    #[test]
    fn local_only_bypasses_planning() {
        let mut parsed = parsed_ssh("laptop");
        parsed.local_only = true;
        assert_eq!(ids(&scan(&parsed, &host("laptop"))), ["E13"]);
    }

    #[test]
    fn transfer_rows_follow_operands_and_phase() {
        let mut parsed = ParsedInvocation::empty(Role::Scp, Vec::new());
        parsed.transfer = Some(TransferInvocation {
            operands: vec![TransferOperand {
                raw: "laptop:file".into(),
                user: None,
                host: Some("laptop".to_owned()),
                path: "file".to_owned(),
            }],
            recursive: true,
            preserve: true,
            ..TransferInvocation::default()
        });
        let required = scan(&parsed, &host("laptop"));
        for id in ["D1", "D2"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!required.contains("D7"));
        assert!(!is_native("D1"));
        let context = ScanContext {
            copy_without_sshd: true,
            ..context()
        };
        assert!(scan_with(&parsed, &host("laptop"), &context).contains("D8"));

        parsed.transfer.as_mut().unwrap().server_program = Some("other".to_owned());
        assert!(scan(&parsed, &host("laptop")).contains("D3"));

        let mut sftp = ParsedInvocation::empty(Role::Sftp, Vec::new());
        sftp.transfer = Some(TransferInvocation {
            operands: vec![TransferOperand {
                raw: "-".into(),
                user: None,
                host: None,
                path: "file".to_owned(),
            }],
            ..TransferInvocation::default()
        });
        let required = scan(&sftp, &host(""));
        assert!(required.contains("D7"));
        assert!(!required.contains("D4"));
    }

    #[test]
    fn user_and_auth_rows_follow_host_and_options() {
        let mut parsed = parsed_ssh("laptop");
        parsed
            .options
            .push(("passwordauthentication".to_owned(), Some("yes".to_owned())));
        let mut host = host("laptop");
        host.user = Some("git".to_owned());
        host.port = Some(2222);
        host.source = ConfigSource::Oracle;
        let required = scan(&parsed, &host);
        for id in ["A6", "A11", "A12", "E2", "E3", "E15"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!required.contains("A5"));
    }

    #[test]
    fn missing_destination_adds_the_unroutable_row() {
        let parsed = ParsedInvocation::empty(Role::Ssh, Vec::new());
        let required = scan(&parsed, &host(""));
        assert!(required.contains("A15"));
        assert!(!is_native("A15"));
    }

    #[test]
    fn amendment_rows_are_native() {
        for id in ["B9", "B10", "B13", "B15", "B16"] {
            assert!(is_native(id), "{id}");
        }
        assert!(!is_native("B14"));
        assert!(!is_native("E7"));
    }

    #[test]
    fn dial_keepalive_family_detach_and_logging_do_not_delegate() {
        let mut parsed = parsed_ssh("laptop");
        parsed
            .options
            .push(("connecttimeout".to_owned(), Some("5".to_owned())));
        parsed
            .options
            .push(("connectionattempts".to_owned(), Some("3".to_owned())));
        parsed
            .options
            .push(("serveraliveinterval".to_owned(), Some("15".to_owned())));
        parsed
            .options
            .push(("serveralivecountmax".to_owned(), Some("4".to_owned())));
        parsed
            .options
            .push(("addressfamily".to_owned(), Some("inet6".to_owned())));
        parsed
            .options
            .push(("loglevel".to_owned(), Some("DEBUG2".to_owned())));
        parsed
            .options
            .push(("forkafterauthentication".to_owned(), Some("yes".to_owned())));
        parsed.argv.insert(0, OsString::from("-f"));
        let mut host = host("laptop");
        host.connect_timeout = Some(std::time::Duration::from_secs(5));
        host.connection_attempts = Some(3);
        host.server_alive = Some(std::time::Duration::from_secs(15));
        host.server_alive_count_max = Some(4);
        host.address_family = crate::protocol::Family::Inet6;
        host.log_level = Some(crate::sshshim::LogLevel::Trace);
        let required = scan(&parsed, &host);
        for id in ["B9", "B10", "B13", "B15", "B16"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        for id in ["B14", "delegate.unknown", "E7"] {
            assert!(
                !required.contains(id),
                "unexpected {id}: {:?}",
                ids(&required)
            );
        }
        assert!(required.iter().all(|id| is_native(id)));
    }

    #[test]
    fn config_derived_family_and_logging_are_required_but_native() {
        let parsed = parsed_ssh("laptop");
        let mut host = host("laptop");
        host.address_family = Family::Inet6;
        host.log_level = Some(crate::sshshim::LogLevel::Verbose);
        let required = scan(&parsed, &host);
        for id in ["B13", "B16"] {
            assert!(required.contains(id), "missing {id}: {:?}", ids(&required));
        }
        assert!(!required.contains("B14"));
        assert!(!required.contains("delegate.unknown"));
        assert!(required.iter().all(|id| is_native(id)));
    }

    #[test]
    fn forwarding_only_transport_options_delegate_instead_of_dropping() {
        for argv in [
            vec![
                "-N",
                "-L",
                "8080:db:5432",
                "-o",
                "ConnectTimeout=1",
                "laptop",
            ],
            vec!["-W", "db:22", "-o", "ServerAliveInterval=5", "laptop"],
            vec!["-N", "-L", "8080:db:5432", "-v", "laptop"],
        ] {
            let parsed = crate::sshshim::argv::parse(
                Role::Ssh,
                argv.iter().map(|arg| OsString::from(*arg)).collect(),
            )
            .unwrap();
            let required = scan(&parsed, &host("laptop"));
            assert!(
                required.contains("delegate.unknown"),
                "{argv:?}: missing delegation: {:?}",
                ids(&required)
            );
        }
    }

    #[test]
    fn forwarding_only_address_family_stays_native() {
        let parsed = crate::sshshim::argv::parse(
            Role::Ssh,
            ["-N", "-L", "8080:db:5432", "-4", "laptop"]
                .map(OsString::from)
                .to_vec(),
        )
        .unwrap();
        let required = scan(&parsed, &host("laptop"));
        assert!(required.contains("B13"));
        assert!(
            required.iter().all(|id| is_native(id)),
            "forwarding honors the bind family: {:?}",
            ids(&required)
        );
    }

    #[test]
    fn tcpkeepalive_still_requires_the_delegated_client() {
        let mut parsed = parsed_ssh("laptop");
        parsed
            .options
            .push(("tcpkeepalive".to_owned(), Some("yes".to_owned())));
        let required = scan(&parsed, &host("laptop"));
        assert!(required.contains("E7"));
        assert!(!is_native("E7"));
    }

    #[test]
    fn family_and_logging_flags_do_not_delegate() {
        let mut parsed = parsed_ssh("laptop");
        parsed.argv = vec![
            OsString::from("-4"),
            OsString::from("-v"),
            OsString::from("laptop"),
        ];
        parsed.destination = Some("laptop".to_owned());
        parsed
            .options
            .push(("addressfamily".to_owned(), Some("inet".to_owned())));
        let mut host = host("laptop");
        host.address_family = crate::protocol::Family::Inet;
        host.log_level = Some(crate::sshshim::LogLevel::Verbose);
        let required = scan(&parsed, &host);
        assert!(required.contains("B13"));
        assert!(!required.contains("B14"));
        assert!(!required.contains("delegate.unknown"));
        assert!(required.iter().all(|id| is_native(id)));
    }
}
