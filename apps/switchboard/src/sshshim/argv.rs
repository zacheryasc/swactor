//! argv grammar for `ssh`, `scp`, and `sftp`. Lane A owns this file.
//!
//! The parser never normalizes the invocation: [`ParsedInvocation::argv`] is
//! the exact input, byte for byte. OpenSSH's grammar is reproduced only far
//! enough to find the destination, the remote command, and the options that
//! affect routing. Everything else becomes a delegate marker.

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

use super::{
    BindSpec, DialSpec, Family, ForwardSpec, LogLevel, ParsedInvocation, PlanError, Role,
    TransferInvocation, TransferOperand, TtyMode,
};

/// One command-line option as the grammar understands it.
#[derive(Clone, Debug)]
struct Entry {
    /// Canonical, lowercased ssh_config keyword or a shim-internal marker.
    key: String,
    /// Value as a string, for consumers that only have `String` slots.
    value: Option<String>,
    /// Value as the original OS string, for paths.
    value_os: Option<OsString>,
    /// The short option that produced this entry, when it came from one.
    flag: Option<char>,
    /// The exact argument after `-o`, when this entry came from `-o`.
    raw_o: Option<OsString>,
}

impl Entry {
    fn push(key: &str, value: Option<String>) -> Self {
        Self {
            key: key.to_owned(),
            value_os: value.as_ref().map(OsString::from),
            value,
            flag: None,
            raw_o: None,
        }
    }

    fn flag(flag: char, key: &str, value: Option<String>) -> Self {
        Self {
            key: key.to_owned(),
            value_os: value.as_ref().map(OsString::from),
            value,
            flag: Some(flag),
            raw_o: None,
        }
    }

    fn option(raw: OsString) -> Option<Self> {
        let (key, value) = split_o(&raw)?;
        Some(Self {
            key,
            value_os: value.as_ref().map(OsString::from),
            value,
            flag: None,
            raw_o: Some(raw),
        })
    }
}

/// The invocation with option syntax removed, shared by `parse` and the
/// oracle argument builder.
#[derive(Default)]
struct Scanned {
    destination: Option<OsString>,
    remote_command: Vec<OsString>,
    operands: Vec<OsString>,
    entries: Vec<Entry>,
    unknown: Vec<String>,
    explain: bool,
}

/// Parse the full invocation. `argv` excludes `argv[0]`.
pub fn parse(role: Role, argv: Vec<OsString>) -> Result<ParsedInvocation, PlanError> {
    let scanned = scan(role, &argv)?;
    let mut parsed = ParsedInvocation::empty(role, argv);
    parsed.explain = scanned.explain;
    parsed.unknown = scanned.unknown;
    parsed.remote_command = scanned.remote_command;
    parsed.destination = scanned
        .destination
        .as_deref()
        .map(|destination| destination.to_string_lossy().into_owned());
    for entry in &scanned.entries {
        apply(entry, &mut parsed);
    }
    if role == Role::Ssh {
        parsed.transfer = None;
    } else {
        parsed.destination = transfer_destination(role, &scanned.operands);
        let mut ambiguous = Vec::new();
        let transfer =
            transfer_invocation(role, &scanned.operands, &scanned.entries, &mut ambiguous);
        parsed.unknown.extend(ambiguous);
        parsed.transfer = Some(transfer);
    }
    for (key, _) in &parsed.options {
        if super::config::option_delegates(key) {
            note_delegate_unknown(&mut parsed.unknown);
        }
    }
    parsed.unknown.dedup();
    Ok(parsed)
}

pub(crate) const DELEGATE_UNKNOWN: &str = "delegate.unknown";

fn note_delegate_unknown(unknown: &mut Vec<String>) {
    if !unknown.iter().any(|entry| entry == DELEGATE_UNKNOWN) {
        unknown.push(DELEGATE_UNKNOWN.to_owned());
    }
}

/// The `-o` arguments OpenSSH should receive for a `ssh -G` oracle.
///
/// Real `-o` arguments are passed through verbatim. Short options with a
/// config-keyword equivalent are rendered as `-o keyword=value`. Shim-only
/// client options are omitted because OpenSSH would reject them.
pub fn oracle_o_arguments(parsed: &ParsedInvocation) -> Vec<OsString> {
    let Ok(scanned) = scan(parsed.role, &parsed.argv) else {
        return Vec::new();
    };
    let mut arguments = Vec::new();
    for entry in scanned.entries {
        // Fork is shim-local and has no effect on host/config resolution;
        // passing it to `ssh -G` makes OpenSSH reject the query because the
        // synthetic invocation has no command.
        if entry.key == "forkafterauthentication" {
            continue;
        }
        // Keep dedicated `-4`/`-6` as flags: OpenSSH applies them before every
        // `-o`, which is the precedence the native merge reproduces.
        match entry.flag {
            Some('4') => {
                arguments.push(OsString::from("-4"));
                continue;
            }
            Some('6') => {
                arguments.push(OsString::from("-6"));
                continue;
            }
            _ => {}
        }
        if let Some(raw) = entry.raw_o {
            arguments.push(OsString::from("-o"));
            arguments.push(raw);
        } else if let Some(keyword) = oracle_keyword(&entry.key) {
            let mut argument = OsString::from("-o");
            argument.push(keyword);
            if let Some(value) = &entry.value {
                argument.push("=");
                argument.push(value);
            }
            arguments.push(argument);
        }
    }
    arguments
}
fn scan(role: Role, argv: &[OsString]) -> Result<Scanned, PlanError> {
    let mut scanned = Scanned::default();
    let mut index = 0;
    let mut options_done = false;
    while index < argv.len() {
        let argument = &argv[index];
        if !options_done {
            if argument == "-" {
                // A lone dash is an operand, never an option.
            } else if argument == "--" {
                options_done = true;
                index += 1;
                continue;
            } else if argument == "--explain" {
                scanned.explain = true;
                index += 1;
                continue;
            } else if let Some(text) = argument.to_str() {
                if text.starts_with("--") {
                    note_delegate_unknown(&mut scanned.unknown);
                    index += 1;
                    continue;
                }
                if text.len() > 1
                    && text.starts_with('-')
                    && let Some(next) = scan_cluster(role, text, argv, index, &mut scanned)?
                {
                    index = next;
                    continue;
                }
            } else if starts_with_dash(argument) {
                note_delegate_unknown(&mut scanned.unknown);
                index += 1;
                continue;
            }
        }
        if role == Role::Ssh {
            scanned.destination = Some(argument.clone());
            scanned.remote_command = argv[index + 1..].to_vec();
        } else {
            scanned.operands.extend_from_slice(&argv[index..]);
        }
        break;
    }
    if role == Role::Ssh && scanned.destination.is_none() && scanned.operands.is_empty() {
        // No destination is a usage error, but an invocation that is only
        // local-only flags is still delegated so OpenSSH reports it.
        if !(scanned.explain || local_only(&scanned.entries)) {
            return Err(PlanError::Usage("no destination".to_owned()));
        }
    }
    Ok(scanned)
}

fn starts_with_dash(argument: &OsStr) -> bool {
    argument.to_string_lossy().starts_with('-')
}

/// Consume a `-abc` cluster. Returns the index of the next argument.
fn scan_cluster(
    role: Role,
    text: &str,
    argv: &[OsString],
    index: usize,
    scanned: &mut Scanned,
) -> Result<Option<usize>, PlanError> {
    let cluster = &text[1..];
    let chars = cluster.char_indices();
    for (offset, flag) in chars {
        if !flag.is_ascii() {
            note_delegate_unknown(&mut scanned.unknown);
            return Ok(Some(index + 1));
        }
        let mut consumed_next = false;
        let value = if takes_value(role, flag) {
            let suffix = &cluster[offset + flag.len_utf8()..];
            if suffix.is_empty() {
                let next = index + 1;
                if next >= argv.len() {
                    return Err(PlanError::Usage(format!("option -{flag} requires a value")));
                }
                consumed_next = true;
                Some(argv[next].clone())
            } else {
                Some(OsString::from(suffix))
            }
        } else {
            None
        };
        let handled = if takes_value(role, flag) {
            value_entry(
                role,
                flag,
                value.expect("value option has a value"),
                scanned,
            )
        } else {
            flag_entry(role, flag, scanned)
        };
        if !handled {
            note_delegate_unknown(&mut scanned.unknown);
        }
        if takes_value(role, flag) {
            return Ok(Some(index + 1 + usize::from(consumed_next)));
        }
    }
    Ok(Some(index + 1))
}

fn value_entry(role: Role, flag: char, value: OsString, scanned: &mut Scanned) -> bool {
    let text = value.to_string_lossy().into_owned();
    let mut entry = match (role, flag) {
        (Role::Ssh, 'B') => Entry::flag(flag, "bindinterface", Some(text)),
        (Role::Ssh, 'b') => Entry::flag(flag, "bindaddress", Some(text)),
        (Role::Ssh, 'c') => Entry::flag(flag, "ciphers", Some(text)),
        (Role::Ssh, 'D') => Entry::flag(flag, "dynamicforward", Some(text)),
        (Role::Ssh, 'E') => Entry::flag(flag, "logfile", Some(text)),
        (Role::Ssh, 'e') => Entry::flag(flag, "escapechar", Some(text)),
        (Role::Ssh, 'F') => Entry::flag(flag, "configfile", Some(text)),
        (Role::Ssh, 'I') => Entry::flag(flag, "pkcs11provider", Some(text)),
        (Role::Ssh, 'i') => Entry::flag(flag, "identityfile", Some(text)),
        (Role::Ssh, 'J') => Entry::flag(flag, "proxyjump", Some(text)),
        (Role::Ssh, 'L') => Entry::flag(flag, "localforward", Some(text)),
        (Role::Ssh, 'l') => Entry::flag(flag, "user", Some(text)),
        (Role::Ssh, 'm') => Entry::flag(flag, "macs", Some(text)),
        (Role::Ssh, 'O') => Entry::flag(flag, "controlcommand", Some(text)),
        (Role::Ssh, 'P') => Entry::flag(flag, "tag", Some(text)),
        (Role::Ssh, 'p') => Entry::flag(flag, "port", Some(text)),
        (Role::Ssh, 'Q') => Entry::flag(flag, "query", Some(text)),
        (Role::Ssh, 'R') => Entry::flag(flag, "remoteforward", Some(text)),
        (Role::Ssh, 'S') => Entry::flag(flag, "controlpath", Some(text)),
        (Role::Ssh, 'W') => Entry::flag(flag, "stdioforward", Some(text)),
        (Role::Ssh, 'w') => Entry::flag(flag, "tunneldevice", Some(text)),
        (Role::Ssh, 'o') => match Entry::option(value.clone()) {
            Some(entry) => entry,
            None => return false,
        },
        (Role::Scp | Role::Sftp, 'c') => Entry::flag(flag, "ciphers", Some(text)),
        (Role::Scp | Role::Sftp, 'D') => Entry::flag(flag, "serverprogram", Some(text)),
        (Role::Scp | Role::Sftp, 'F') => Entry::flag(flag, "configfile", Some(text)),
        (Role::Scp | Role::Sftp, 'i') => Entry::flag(flag, "identityfile", Some(text)),
        (Role::Scp | Role::Sftp, 'J') => Entry::flag(flag, "proxyjump", Some(text)),
        (Role::Scp | Role::Sftp, 'l') => Entry::flag(flag, "limit", Some(text)),
        (Role::Scp | Role::Sftp, 'o') => match Entry::option(value.clone()) {
            Some(entry) => entry,
            None => return false,
        },
        (Role::Scp | Role::Sftp, 'P') => Entry::flag(flag, "port", Some(text)),
        (Role::Scp | Role::Sftp, 'S') => Entry::flag(flag, "serverprogram", Some(text)),
        (Role::Scp | Role::Sftp, 'X') => Entry::flag(flag, "sftpoption", Some(text)),
        (Role::Sftp, 'B') => Entry::flag(flag, "buffer", Some(text)),
        (Role::Sftp, 'b') => Entry::flag(flag, "batchfile", Some(text)),
        (Role::Sftp, 'R') => Entry::flag(flag, "numrequests", Some(text)),
        (Role::Sftp, 's') => Entry::flag(flag, "subsystem", Some(text)),
        _ => return false,
    };
    if entry.raw_o.is_none() {
        entry.value_os = Some(value);
    }
    scanned.entries.push(entry);
    true
}

fn flag_entry(role: Role, flag: char, scanned: &mut Scanned) -> bool {
    let (key, value) = match (role, flag) {
        (Role::Ssh, '4') => ("addressfamily", Some("inet")),
        (Role::Ssh, '6') => ("addressfamily", Some("inet6")),
        (Role::Ssh, 'A') => ("forwardagent", Some("yes")),
        (Role::Ssh, 'a') => ("forwardagent", Some("no")),
        (Role::Ssh, 'C') => ("compression", Some("yes")),
        (Role::Ssh, 'f') => ("forkafterauthentication", Some("yes")),
        (Role::Ssh, 'G') => ("localonly", None),
        (Role::Ssh, 'g') => ("gatewayports", Some("yes")),
        (Role::Ssh, 'K') => ("gssapiauthentication", Some("yes")),
        (Role::Ssh, 'k') => ("gssapiauthentication", Some("no")),
        (Role::Ssh, 'M') => ("controlmaster", Some("yes")),
        (Role::Ssh, 'N') => ("sessiontype", Some("none")),
        (Role::Ssh, 'n') => ("stdinnull", Some("yes")),
        (Role::Ssh, 'T') => ("requesttty", Some("no")),
        (Role::Ssh, 't') => ("requesttty", Some("force")),
        (Role::Ssh, 'V' | 'h') => ("localonly", None),
        (Role::Ssh, 'q' | 'v') => ("passthrough", None),
        (Role::Ssh, 'X') => ("forwardx11", Some("yes")),
        (Role::Ssh, 'x') => ("forwardx11", Some("no")),
        (Role::Ssh, 'Y') => ("forwardx11trusted", Some("yes")),
        (Role::Ssh, 'y') => ("forwardx11trusted", Some("no")),
        (Role::Ssh, 's') => ("subsystem", None),
        (Role::Scp, '3') => ("throughlocal", None),
        (Role::Scp, '4') => ("addressfamily", Some("inet")),
        (Role::Scp, '6') => ("addressfamily", Some("inet6")),
        (Role::Scp, 'A') => ("agentforward", None),
        (Role::Scp, 'B') => ("batchmode", Some("yes")),
        (Role::Scp, 'C') => ("compression", Some("yes")),
        (Role::Scp, 'O') => ("legacyprotocol", None),
        (Role::Scp, 'R') => ("remotetoremote", None),
        (Role::Scp, 'T') => ("nostrictfilenames", None),
        (Role::Scp, 'p') => ("preserve", None),
        (Role::Scp, 'G' | 'Q' | 'V' | 'h') => ("localonly", None),
        (Role::Scp, 'q' | 'v') => ("passthrough", None),
        (Role::Scp, 'r') => ("recursive", None),
        (Role::Sftp, '4') => ("addressfamily", Some("inet")),
        (Role::Sftp, '6') => ("addressfamily", Some("inet6")),
        (Role::Sftp, 'A') => ("forwardagent", Some("yes")),
        (Role::Sftp, 'a') => ("forwardagent", Some("no")),
        (Role::Sftp, 'C') => ("compression", Some("yes")),
        (Role::Sftp, 'f') => ("servermode", None),
        (Role::Sftp, 'N') => ("noreadahead", None),
        (Role::Sftp, 'p') => ("preserve", None),
        (Role::Sftp, 'G' | 'Q' | 'V' | 'h') => ("localonly", None),
        (Role::Sftp, 'q' | 'v') => ("passthrough", None),
        (Role::Sftp, 'r') => ("recursive", None),
        _ => return false,
    };
    scanned
        .entries
        .push(Entry::flag(flag, key, value.map(str::to_owned)));
    true
}

fn takes_value(role: Role, flag: char) -> bool {
    match role {
        Role::Ssh => matches!(
            flag,
            'B' | 'b'
                | 'c'
                | 'D'
                | 'E'
                | 'e'
                | 'F'
                | 'I'
                | 'i'
                | 'J'
                | 'L'
                | 'l'
                | 'm'
                | 'O'
                | 'P'
                | 'p'
                | 'Q'
                | 'R'
                | 'S'
                | 'W'
                | 'w'
                | 'o'
        ),
        Role::Scp => matches!(
            flag,
            'c' | 'D' | 'F' | 'i' | 'J' | 'l' | 'o' | 'P' | 'S' | 'X'
        ),
        Role::Sftp => matches!(
            flag,
            'B' | 'b' | 'c' | 'D' | 'F' | 'i' | 'J' | 'l' | 'o' | 'P' | 'R' | 'S' | 's' | 'X'
        ),
    }
}
fn local_only(entries: &[Entry]) -> bool {
    entries.iter().any(|entry| {
        (entry.key == "localonly" && matches!(entry.flag, Some('G' | 'Q' | 'V' | 'h')))
            || (entry.key == "query" && entry.flag == Some('Q'))
    })
}

fn apply(entry: &Entry, parsed: &mut ParsedInvocation) {
    if entry.key == "localonly" {
        if matches!(entry.flag, Some('G' | 'Q' | 'V' | 'h')) {
            parsed.local_only = true;
        }
        return;
    }
    if entry.key == "query" && entry.flag == Some('Q') {
        parsed.local_only = true;
    }
    if matches!(entry.key.as_str(), "passthrough") {
        return;
    }
    parsed
        .options
        .push((entry.key.clone(), entry.value.clone()));
    match entry.key.as_str() {
        "port" => {
            if parsed.port.is_none() {
                parsed.port = entry
                    .value
                    .as_deref()
                    .and_then(|value| value.parse::<u16>().ok())
                    .filter(|port| *port != 0);
            }
        }
        "identityfile" => {
            if let Some(value) = &entry.value_os {
                parsed.identity_files.push(PathBuf::from(value));
            }
        }
        "proxyjump" => {
            if parsed.proxy_jump.is_none() {
                parsed.proxy_jump = entry
                    .value
                    .clone()
                    .filter(|value| !value.eq_ignore_ascii_case("none"));
            }
        }
        "configfile" if entry.flag == Some('F') => {
            if let Some(value) = &entry.value_os {
                parsed.config_file = Some(PathBuf::from(value));
            }
        }
        "localforward" | "remoteforward" => {
            if let Some(spec) = entry.value.as_deref().and_then(parse_forward) {
                parsed.forwards.push(spec);
            } else {
                note_delegate_unknown(&mut parsed.unknown);
            }
        }
        "dynamicforward" => {
            if let Some(bind) = entry.value.as_deref().and_then(parse_dynamic_forward) {
                parsed.dynamic_forwards.push(bind);
            } else {
                note_delegate_unknown(&mut parsed.unknown);
            }
        }
        "stdioforward" if entry.flag.is_some() => {
            if let Some(spec) = entry.value.as_deref().and_then(parse_stdio_forward) {
                parsed.forwards.push(spec);
            } else {
                note_delegate_unknown(&mut parsed.unknown);
            }
        }
        "requesttty" => match entry.flag {
            Some('T') => parsed.tty = TtyMode::Never,
            Some('t') => parsed.tty = TtyMode::Force,
            _ => {
                let first = parsed
                    .options
                    .iter()
                    .filter(|(key, _)| key == "requesttty")
                    .count()
                    == 1;
                if first {
                    parsed.tty = entry
                        .value
                        .as_deref()
                        .and_then(parse_tty_option)
                        .unwrap_or(parsed.tty);
                }
            }
        },
        "sessiontype" if entry.flag == Some('N') => parsed.no_command = true,
        _ => {}
    }
}

fn transfer_invocation(
    role: Role,
    operands: &[OsString],
    entries: &[Entry],
    ambiguous: &mut Vec<String>,
) -> TransferInvocation {
    let mut transfer = TransferInvocation::default();
    for (index, raw) in operands.iter().enumerate() {
        let sftp_destination = role == Role::Sftp && index + 1 == operands.len();
        let (operand, unclear) = transfer_operand(raw, sftp_destination);
        if unclear {
            note_delegate_unknown(ambiguous);
        }
        transfer.operands.push(operand);
    }
    for entry in entries {
        match entry.key.as_str() {
            "recursive" if entry.flag == Some('r') => transfer.recursive = true,
            "preserve" if entry.flag == Some('p') => transfer.preserve = true,
            "batchfile" => {
                if let Some(value) = &entry.value_os {
                    transfer.batch_file = Some(PathBuf::from(value));
                }
            }
            "serverprogram" => {
                if let Some(value) = &entry.value {
                    transfer.server_program = Some(value.clone());
                }
            }
            _ => {}
        }
    }
    transfer
}

fn transfer_destination(role: Role, operands: &[OsString]) -> Option<String> {
    for (index, raw) in operands.iter().enumerate() {
        let sftp_destination = role == Role::Sftp && index + 1 == operands.len();
        let (operand, unclear) = transfer_operand(raw, sftp_destination);
        if !unclear && let Some(host) = operand.host {
            return Some(host);
        }
    }
    None
}

fn transfer_operand(raw: &OsStr, sftp_destination: bool) -> (TransferOperand, bool) {
    let mut operand = TransferOperand {
        raw: raw.to_owned(),
        ..TransferOperand::default()
    };
    let text = raw.to_string_lossy().into_owned();
    if text.is_empty() {
        return (operand, true);
    }
    let first_colon = text.find(':');
    let local_marker = text.find(['/', '\\']);
    if let Some(colon) = first_colon {
        if let Some(marker) = local_marker
            && marker < colon
        {
            return (operand, false);
        }
    } else if !sftp_destination {
        return (operand, false);
    }
    let (user, host_part) = match text.rsplit_once('@') {
        Some((user, host)) if !user.is_empty() && !host.is_empty() => {
            (Some(user.to_owned()), host.to_owned())
        }
        Some(_) => return (operand, true),
        None => (None, text.clone()),
    };
    if host_part.starts_with('[') {
        let Some(close) = host_part.find(']') else {
            return (operand, true);
        };
        if host_part.as_bytes().get(close + 1) != Some(&b':') {
            return (operand, true);
        }
        let host = &host_part[1..close];
        let address = host.split_once('%').map_or(host, |(address, _)| address);
        if address.parse::<std::net::Ipv6Addr>().is_err() {
            return (operand, true);
        }
        operand.user = user;
        operand.host = Some(host.to_owned());
        operand.path = host_part[close + 2..].to_owned();
        return (operand, false);
    }
    let Some((host, path)) = host_part.split_once(':') else {
        if sftp_destination && !host_part.is_empty() {
            if host_part.contains(['/', '\\']) {
                return (operand, true);
            }
            operand.user = user;
            operand.host = Some(host_part);
            return (operand, false);
        }
        return (operand, false);
    };
    if host.is_empty() || host.contains(':') || host.contains('[') || host.contains(']') {
        return (operand, true);
    }
    if cfg!(windows) && host.len() == 1 && host.as_bytes()[0].is_ascii_alphabetic() {
        return (operand, false);
    }
    operand.user = user;
    operand.host = Some(host.to_owned());
    operand.path = path.to_owned();
    (operand, false)
}

fn split_o(raw: &OsStr) -> Option<(String, Option<String>)> {
    let text = raw.to_str()?.trim();
    if text.is_empty() {
        return None;
    }
    if let Some((key, value)) = text.split_once('=') {
        let key = key.trim();
        if key.is_empty() {
            return None;
        }
        return Some((
            key.to_ascii_lowercase(),
            Some(value.trim_start().to_owned()),
        ));
    }
    if let Some(index) = text.find(char::is_whitespace) {
        let key = &text[..index];
        let value = text[index..].trim();
        if key.is_empty() {
            return None;
        }
        let value = if value.is_empty() {
            None
        } else {
            Some(value.to_owned())
        };
        return Some((key.to_ascii_lowercase(), value));
    }
    Some((text.to_ascii_lowercase(), None))
}

fn oracle_keyword(key: &str) -> Option<&'static str> {
    Some(match key {
        "addressfamily" => "AddressFamily",
        "batchmode" => "BatchMode",
        "bindaddress" => "BindAddress",
        "bindinterface" => "BindInterface",
        "ciphers" => "Ciphers",
        "compression" => "Compression",
        "connecttimeout" => "ConnectTimeout",
        "controlmaster" => "ControlMaster",
        "controlpath" => "ControlPath",
        "dynamicforward" => "DynamicForward",
        "escapechar" => "EscapeChar",
        "forkafterauthentication" => "ForkAfterAuthentication",
        "forwardagent" => "ForwardAgent",
        "forwardx11" => "ForwardX11",
        "forwardx11trusted" => "ForwardX11Trusted",
        "gatewayports" => "GatewayPorts",
        "gssapiauthentication" => "GSSAPIAuthentication",
        "hostname" => "HostName",
        "identityfile" => "IdentityFile",
        "localforward" => "LocalForward",
        "loglevel" => "LogLevel",
        "macs" => "MACs",
        "pkcs11provider" => "PKCS11Provider",
        "port" => "Port",
        "proxycommand" => "ProxyCommand",
        "proxyjump" => "ProxyJump",
        "remoteforward" => "RemoteForward",
        "remotecommand" => "RemoteCommand",
        "requesttty" => "RequestTTY",
        "serveraliveinterval" => "ServerAliveInterval",
        "sendenv" => "SendEnv",
        "sessiontype" => "SessionType",
        "setenv" => "SetEnv",
        "stdinnull" => "StdinNull",
        "stricthostkeychecking" => "StrictHostKeyChecking",
        "tunneldevice" => "TunnelDevice",
        "user" => "User",
        "userknownhostsfile" => "UserKnownHostsFile",
        _ => return None,
    })
}

/// `-L` / `LocalForward` grammar: `[bind:]port:host:hostport`, local sockets,
/// and target sockets are all accepted.
pub fn parse_forward(value: &str) -> Option<ForwardSpec> {
    let (head, last) = split_last_unbracketed(value, ':')?;
    if last.starts_with('/') {
        let bind = parse_bind(head)?;
        return Some(ForwardSpec {
            bind: Some(bind),
            dial: DialSpec::Unix(PathBuf::from(last)),
        });
    }
    let port = parse_port(last)?;
    let (bind, host) = if head.ends_with(']') {
        let open = head.rfind('[')?;
        let bind = head[..open].strip_suffix(':')?;
        (bind, &head[open..])
    } else {
        split_last_unbracketed(head, ':')?
    };
    let bind = parse_bind(bind)?;
    let dial = DialSpec::Tcp {
        host: unbracket(host).to_owned(),
        port,
    };
    Some(ForwardSpec {
        bind: Some(bind),
        dial,
    })
}

/// `-D` / `DynamicForward` grammar: `[bind:]port` or a Unix socket path.
pub fn parse_dynamic_forward(value: &str) -> Option<BindSpec> {
    if value.starts_with('/') {
        return Some(BindSpec::Unix(PathBuf::from(value)));
    }
    if let Some((host, port)) = split_last_unbracketed(value, ':') {
        let host = unbracket(host);
        if host.is_empty() {
            return Some(BindSpec::Tcp {
                host: None,
                port: parse_port(port)?,
            });
        }
        return Some(BindSpec::Tcp {
            host: Some(host.to_owned()),
            port: parse_port(port)?,
        });
    }
    Some(BindSpec::Tcp {
        host: None,
        port: parse_port(value)?,
    })
}

/// `-W` grammar: a host and port reached through the session's stdio.
pub fn parse_stdio_forward(value: &str) -> Option<ForwardSpec> {
    let (host, port) = split_host_port(value)?;
    Some(ForwardSpec {
        bind: None,
        dial: DialSpec::Tcp { host, port },
    })
}

fn parse_bind(value: &str) -> Option<BindSpec> {
    if value.starts_with('/') {
        return Some(BindSpec::Unix(PathBuf::from(value)));
    }
    if let Ok(port) = value.parse::<u16>() {
        return Some(BindSpec::Tcp { host: None, port });
    }
    let (host, port) = split_last_unbracketed(value, ':')?;
    let host = unbracket(host);
    Some(BindSpec::Tcp {
        host: (!host.is_empty()).then(|| host.to_owned()),
        port: parse_port(port)?,
    })
}

fn parse_dial(value: &str) -> Option<DialSpec> {
    if value.starts_with('/') {
        return Some(DialSpec::Unix(PathBuf::from(value)));
    }
    let (host, port) = split_host_port(value)?;
    Some(DialSpec::Tcp { host, port })
}

fn split_host_port(value: &str) -> Option<(String, u16)> {
    if value.starts_with('[') {
        let close = value.find(']')?;
        if value.as_bytes().get(close + 1) != Some(&b':') {
            return None;
        }
        let host = &value[1..close];
        if host.is_empty() {
            return None;
        }
        let port = parse_port(&value[close + 2..])?;
        return Some((host.to_owned(), port));
    }
    let (host, port) = split_last_unbracketed(value, ':')?;
    if host.is_empty() || host.contains('[') || host.contains(']') {
        return None;
    }
    Some((host.to_owned(), parse_port(port)?))
}

fn parse_port(value: &str) -> Option<u16> {
    let port = value.parse::<u16>().ok()?;
    (port != 0).then_some(port)
}

/// The last `-4`/`-6` on the command line. OpenSSH applies the dedicated
/// address-family flags before every `-o` and the config file, so they win
/// over `AddressFamily` regardless of argument order.
pub(crate) fn address_family_flag(parsed: &ParsedInvocation) -> Option<Family> {
    let scanned = scan(parsed.role, &parsed.argv).ok()?;
    let mut family = None;
    for entry in &scanned.entries {
        match (entry.key.as_str(), entry.flag) {
            ("addressfamily", Some('4')) => family = Some(Family::Inet),
            ("addressfamily", Some('6')) => family = Some(Family::Inet6),
            _ => {}
        }
    }
    family
}

/// Effective `-f` request. The dedicated flag wins over `-o` regardless of
/// order, mirroring OpenSSH's getopt-before-readconf handling.
pub(crate) fn fork_flag(parsed: &ParsedInvocation) -> bool {
    let flag = scan(parsed.role, &parsed.argv).ok().is_some_and(|scanned| {
        scanned
            .entries
            .iter()
            .any(|entry| entry.key == "forkafterauthentication" && entry.flag == Some('f'))
    });
    if flag {
        return true;
    }
    parsed
        .options
        .iter()
        .find(|(key, _)| key == "forkafterauthentication")
        .is_some_and(|(_, value)| {
            value.as_deref().is_none_or(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "yes" | "true" | "on" | "1"
                )
            })
        })
}

/// Log level selected by `-q`/`-v` flags, if any. `-q` resets to quiet and
/// each `-v` either selects DEBUG (first) or raises the OpenSSH syslog level,
/// so interleaved flags match OpenSSH. The outer option distinguishes "no
/// flags" from flags that resolve to the informational default.
pub(crate) fn log_level_flag(parsed: &ParsedInvocation) -> Option<Option<LogLevel>> {
    let scanned = scan(parsed.role, &parsed.argv).ok()?;
    let mut seen = false;
    let mut debug_flag = false;
    let mut level = 0u8;
    for entry in &scanned.entries {
        if entry.key != "passthrough" {
            continue;
        }
        match entry.flag {
            Some('v') => {
                seen = true;
                if !debug_flag {
                    debug_flag = true;
                    level = 5;
                } else if level < 7 {
                    level += 1;
                }
            }
            Some('q') => {
                seen = true;
                level = 0;
            }
            _ => {}
        }
    }
    if !seen {
        return None;
    }
    Some(match level {
        0 => Some(LogLevel::Quiet),
        1 | 2 => Some(LogLevel::Errors),
        3 => None,
        4 | 5 => Some(LogLevel::Verbose),
        6 => Some(LogLevel::Debug),
        _ => Some(LogLevel::Trace),
    })
}

/// The last `-t`/`-T` on the command line. OpenSSH's dedicated tty flags
/// override `RequestTTY` from `-o` and configuration.
pub(crate) fn tty_flag(parsed: &ParsedInvocation) -> Option<TtyMode> {
    if parsed.role != Role::Ssh {
        return None;
    }
    let scanned = scan(parsed.role, &parsed.argv).ok()?;
    scanned
        .entries
        .iter()
        .rev()
        .find_map(|entry| match (entry.key.as_str(), entry.flag) {
            ("requesttty", Some('T')) => Some(TtyMode::Never),
            ("requesttty", Some('t')) => Some(TtyMode::Force),
            _ => None,
        })
}

fn parse_tty_option(value: &str) -> Option<TtyMode> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "auto" => Some(TtyMode::Auto),
        "force" => Some(TtyMode::Force),
        "no" | "false" => Some(TtyMode::Never),
        _ => None,
    }
}

fn unbracket(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host)
}

fn find_unbracketed(value: &str, needle: char) -> Option<usize> {
    let mut depth = 0usize;
    for (index, character) in value.char_indices() {
        match character {
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            _ if character == needle && depth == 0 => return Some(index),
            _ => {}
        }
    }
    None
}

fn split_last_unbracketed(value: &str, needle: char) -> Option<(&str, &str)> {
    let mut depth = 0usize;
    let mut found = None;
    for (index, character) in value.char_indices() {
        match character {
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            _ if character == needle && depth == 0 => found = Some(index),
            _ => {}
        }
    }
    let index = found?;
    Some((&value[..index], &value[index + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    fn has_option(parsed: &ParsedInvocation, key: &str, value: Option<&str>) -> bool {
        parsed
            .options
            .iter()
            .any(|(name, actual)| name == key && actual.as_deref() == value)
    }

    #[test]
    fn ssh_grammar_preserves_argv_and_populates_fields() {
        let input = argv(&[
            "-v",
            "-p",
            "2222",
            "-oUser=cli",
            "-o",
            "Compression=no",
            "-L",
            "8080:db:5432",
            "-D1080",
            "-t",
            "user@host",
            "echo",
            "hi",
        ]);
        let parsed = parse(Role::Ssh, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        assert_eq!(parsed.destination.as_deref(), Some("user@host"));
        assert_eq!(
            parsed.remote_command,
            vec![OsString::from("echo"), OsString::from("hi")]
        );
        assert_eq!(parsed.port, Some(2222));
        assert_eq!(parsed.tty, TtyMode::Force);
        assert_eq!(parsed.forwards.len(), 1);
        assert_eq!(
            parsed.dynamic_forwards,
            vec![BindSpec::Tcp {
                host: None,
                port: 1080
            }]
        );
        assert!(has_option(&parsed, "user", Some("cli")));
        assert!(has_option(&parsed, "compression", Some("no")));
        assert!(has_option(&parsed, "port", Some("2222")));
        assert!(has_option(&parsed, "requesttty", Some("force")));
        assert!(parsed.unknown.is_empty());
    }

    #[test]
    fn double_dash_and_combined_flags() {
        let input = argv(&["-4Tv", "--", "-host", "cmd", "-x"]);
        let parsed = parse(Role::Ssh, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        assert_eq!(parsed.destination.as_deref(), Some("-host"));
        assert_eq!(
            parsed.remote_command,
            vec![OsString::from("cmd"), OsString::from("-x")]
        );
        assert_eq!(parsed.tty, TtyMode::Never);
        assert!(has_option(&parsed, "addressfamily", Some("inet")));
        assert!(has_option(&parsed, "requesttty", Some("no")));
        assert!(!parsed.local_only);
    }

    #[test]
    fn unknown_options_are_delegate_markers_only() {
        let input = argv(&["-Zfoo", "--bogus", "-p22", "host", "-Z"]);
        let parsed = parse(Role::Ssh, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        assert_eq!(parsed.destination.as_deref(), Some("host"));
        assert_eq!(parsed.unknown, vec![DELEGATE_UNKNOWN.to_owned()]);
        assert_eq!(parsed.remote_command, vec![OsString::from("-Z")]);
        assert_eq!(parsed.port, Some(22));
    }

    #[test]
    fn local_only_flags_bypass_planning() {
        for flags in [&["-G"][..], &["-V"][..], &["-h"][..], &["-Q", "cipher"][..]] {
            let input = argv(&[flags, &["host"]].concat());
            let parsed = parse(Role::Ssh, input).unwrap();
            assert!(parsed.local_only, "flags {flags:?}");
        }
        let input = argv(&["-V", "source", "dest"]);
        let parsed = parse(Role::Scp, input).unwrap();
        assert!(parsed.local_only);
    }

    #[test]
    fn repeated_o_entries_are_kept_in_order() {
        let input = argv(&["-o", "User=a", "-oUser=b", "host"]);
        let parsed = parse(Role::Ssh, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        let users: Vec<_> = parsed
            .options
            .iter()
            .filter(|(key, _)| key == "user")
            .collect();
        assert_eq!(users.len(), 2);
        assert_eq!(users[0].1.as_deref(), Some("a"));
        assert_eq!(users[1].1.as_deref(), Some("b"));
    }

    #[test]
    fn repeated_scalar_options_use_the_first_value() {
        let parsed = parse(
            Role::Ssh,
            argv(&["-p", "2200", "-p2222", "-J", "first", "-Jsecond", "host"]),
        )
        .unwrap();
        assert_eq!(parsed.port, Some(2200));
        assert_eq!(parsed.proxy_jump.as_deref(), Some("first"));
    }

    #[test]
    fn tty_flags_are_last_wins_and_override_requests() {
        let parsed = parse(Role::Ssh, argv(&["-t", "-T", "host"])).unwrap();
        assert_eq!(parsed.tty, TtyMode::Never);
        assert_eq!(tty_flag(&parsed), Some(TtyMode::Never));

        let parsed = parse(Role::Ssh, argv(&["-T", "-t", "host"])).unwrap();
        assert_eq!(parsed.tty, TtyMode::Force);
        assert_eq!(tty_flag(&parsed), Some(TtyMode::Force));

        let parsed = parse(
            Role::Ssh,
            argv(&["-oRequestTTY=force", "-oRequestTTY=no", "host"]),
        )
        .unwrap();
        assert_eq!(parsed.tty, TtyMode::Force);
        assert_eq!(tty_flag(&parsed), None);
    }

    #[test]
    fn config_options_populate_routing_fields() {
        let parsed = parse(
            Role::Ssh,
            argv(&[
                "-oPort=2200",
                "-oProxyJump=jump.example",
                "-oIdentityFile=/tmp/id",
                "-oLocalForward=8080:db:5432",
                "-oDynamicForward=1080",
                "-oRequestTTY=no",
                "host",
            ]),
        )
        .unwrap();
        assert_eq!(parsed.port, Some(2200));
        assert_eq!(parsed.proxy_jump.as_deref(), Some("jump.example"));
        assert_eq!(parsed.identity_files, vec![PathBuf::from("/tmp/id")]);
        assert_eq!(parsed.forwards.len(), 1);
        assert_eq!(parsed.dynamic_forwards.len(), 1);
        assert_eq!(parsed.tty, TtyMode::Never);
        assert_eq!(parsed.destination.as_deref(), Some("host"));
    }

    #[test]
    fn scp_parses_only_the_host_boundary() {
        let input = argv(&["-r", "-p", "user@host:/a:b", "./local:name"]);
        let parsed = parse(Role::Scp, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        assert_eq!(parsed.destination.as_deref(), Some("host"));
        let transfer = parsed.transfer.as_ref().unwrap();
        assert!(transfer.recursive && transfer.preserve);
        assert_eq!(transfer.operands[0].user.as_deref(), Some("user"));
        assert_eq!(transfer.operands[0].host.as_deref(), Some("host"));
        assert_eq!(transfer.operands[0].path, "/a:b");
        assert_eq!(transfer.operands[1].host, None);

        let parsed = parse(Role::Scp, argv(&["[2001:db8::1]:/tmp/x", "out"])).unwrap();
        let operand = &parsed.transfer.as_ref().unwrap().operands[0];
        assert_eq!(operand.host.as_deref(), Some("2001:db8::1"));
        assert_eq!(operand.path, "/tmp/x");
        assert_eq!(parsed.destination.as_deref(), Some("2001:db8::1"));

        let parsed = parse(Role::Scp, argv(&["[fe80::1%eth0]:/tmp/x", "out"])).unwrap();
        assert_eq!(
            parsed.transfer.as_ref().unwrap().operands[0]
                .host
                .as_deref(),
            Some("fe80::1%eth0")
        );
        assert!(parsed.unknown.is_empty());
    }

    #[test]
    fn ambiguous_operands_delegate() {
        for operand in ["[not-an-ipv6]:path", "::1:path", ":path", "@host:path"] {
            let parsed = parse(Role::Scp, argv(&[operand, "out"])).unwrap();
            assert!(!parsed.unknown.is_empty(), "operand {operand:?}");
            assert_eq!(parsed.destination, None);
        }
    }

    #[test]
    fn sftp_destination_and_server_program() {
        let input = argv(&[
            "-P2222",
            "-b",
            "batch",
            "-S",
            "/bin/other",
            "-D",
            "/usr/lib/sftp-server",
            "user@host:/path",
        ]);
        let parsed = parse(Role::Sftp, input.clone()).unwrap();
        assert_eq!(parsed.argv, input);
        assert_eq!(parsed.port, Some(2222));
        assert_eq!(parsed.destination.as_deref(), Some("host"));
        let transfer = parsed.transfer.as_ref().unwrap();
        assert_eq!(
            transfer.batch_file.as_deref(),
            Some(std::path::Path::new("batch"))
        );
        assert_eq!(
            transfer.server_program.as_deref(),
            Some("/usr/lib/sftp-server")
        );
        assert!(parsed.dynamic_forwards.is_empty());

        let parsed = parse(Role::Sftp, argv(&["-D", "/usr/lib/sftp-server"])).unwrap();
        assert_eq!(
            parsed.transfer.unwrap().server_program.as_deref(),
            Some("/usr/lib/sftp-server")
        );
        let parsed = parse(Role::Sftp, argv(&["host"])).unwrap();
        assert_eq!(parsed.destination.as_deref(), Some("host"));
    }

    #[test]
    fn forward_grammar() {
        assert_eq!(
            parse_forward("8080:db:5432"),
            Some(ForwardSpec {
                bind: Some(BindSpec::Tcp {
                    host: None,
                    port: 8080
                }),
                dial: DialSpec::Tcp {
                    host: "db".to_owned(),
                    port: 5432
                },
            })
        );
        assert_eq!(
            parse_forward("[::1]:8080:/tmp/socket"),
            Some(ForwardSpec {
                bind: Some(BindSpec::Tcp {
                    host: Some("::1".to_owned()),
                    port: 8080
                }),
                dial: DialSpec::Unix(PathBuf::from("/tmp/socket")),
            })
        );
        assert_eq!(
            parse_forward("[::1]:8080:[::2]:5432"),
            Some(ForwardSpec {
                bind: Some(BindSpec::Tcp {
                    host: Some("::1".to_owned()),
                    port: 8080
                }),
                dial: DialSpec::Tcp {
                    host: "::2".to_owned(),
                    port: 5432
                },
            })
        );
        assert_eq!(
            parse_dynamic_forward("[::1]:1080"),
            Some(BindSpec::Tcp {
                host: Some("::1".to_owned()),
                port: 1080
            })
        );
        assert_eq!(
            parse_stdio_forward("db:5432"),
            Some(ForwardSpec {
                bind: None,
                dial: DialSpec::Tcp {
                    host: "db".to_owned(),
                    port: 5432
                },
            })
        );
        assert_eq!(parse_forward("not-a-forward"), None);
    }

    #[test]
    fn missing_values_and_explain() {
        assert!(parse(Role::Ssh, argv(&["host", "-o"])).is_ok());
        assert!(parse(Role::Ssh, argv(&["-o"])).is_err());
        let parsed = parse(Role::Ssh, argv(&["--explain", "host"])).unwrap();
        assert!(parsed.explain);
        assert_eq!(parsed.destination.as_deref(), Some("host"));
    }

    #[test]
    fn family_flags_are_recorded_and_last_flag_wins() {
        let parsed = parse(Role::Ssh, argv(&["-4", "host"])).unwrap();
        assert_eq!(address_family_flag(&parsed), Some(Family::Inet));
        assert!(has_option(&parsed, "addressfamily", Some("inet")));

        let parsed = parse(Role::Ssh, argv(&["-6", "-4", "host"])).unwrap();
        assert_eq!(address_family_flag(&parsed), Some(Family::Inet));

        let parsed = parse(Role::Ssh, argv(&["-46", "host"])).unwrap();
        assert_eq!(address_family_flag(&parsed), Some(Family::Inet6));

        let parsed = parse(
            Role::Ssh,
            argv(&["-4", "-o", "AddressFamily=inet6", "host"]),
        )
        .unwrap();
        assert_eq!(address_family_flag(&parsed), Some(Family::Inet));
        let parsed = parse(Role::Ssh, argv(&["host"])).unwrap();
        assert_eq!(address_family_flag(&parsed), None);
    }

    #[test]
    fn log_flags_follow_openssh_precedence() {
        for (flags, expected) in [
            (vec!["-q"], Some(LogLevel::Quiet)),
            (vec!["-v"], Some(LogLevel::Verbose)),
            (vec!["-vv"], Some(LogLevel::Debug)),
            (vec!["-vvv"], Some(LogLevel::Trace)),
            (vec!["-v", "-q"], Some(LogLevel::Quiet)),
            (vec!["-q", "-v"], Some(LogLevel::Verbose)),
            (vec!["-v", "-q", "-v"], Some(LogLevel::Errors)),
            (vec!["-qvv"], Some(LogLevel::Debug)),
        ] {
            let mut arguments = flags.clone();
            arguments.push("host");
            let parsed = parse(Role::Ssh, argv(&arguments)).unwrap();
            assert_eq!(log_level_flag(&parsed), Some(expected), "{flags:?}");
        }
        let parsed = parse(Role::Ssh, argv(&["host"])).unwrap();
        assert_eq!(log_level_flag(&parsed), None);
        let parsed = parse(Role::Ssh, argv(&["-v", "host", "remote", "-v"])).unwrap();
        assert_eq!(log_level_flag(&parsed), Some(Some(LogLevel::Verbose)));
    }

    #[test]
    fn oracle_arguments_keep_family_flags_and_drop_fork() {
        let parsed = parse(
            Role::Ssh,
            argv(&["-o", "AddressFamily=inet6", "-4", "-f", "host"]),
        )
        .unwrap();
        let arguments = oracle_o_arguments(&parsed);
        assert!(arguments.contains(&OsString::from("-4")));
        assert!(
            !arguments
                .iter()
                .any(|argument| argument.to_string_lossy().contains("ForkAfter"))
        );
    }

    #[test]
    fn fork_flag_wins_over_o_and_is_recorded() {
        let parsed = parse(Role::Ssh, argv(&["-f", "host", "cmd"])).unwrap();
        assert!(fork_flag(&parsed));
        assert!(has_option(&parsed, "forkafterauthentication", Some("yes")));

        let parsed = parse(
            Role::Ssh,
            argv(&["-o", "ForkAfterAuthentication=no", "-f", "host", "cmd"]),
        )
        .unwrap();
        assert!(fork_flag(&parsed));

        let parsed = parse(
            Role::Ssh,
            argv(&["-o", "ForkAfterAuthentication=yes", "host", "cmd"]),
        )
        .unwrap();
        assert!(fork_flag(&parsed));

        let parsed = parse(Role::Ssh, argv(&["-W", "db:22", "host"])).unwrap();
        assert!(!fork_flag(&parsed));
        let parsed = parse(Role::Ssh, argv(&["-f", "-W", "db:22", "host"])).unwrap();
        assert!(fork_flag(&parsed));
        let parsed = parse(Role::Ssh, argv(&["-f", "-t", "host", "cmd"])).unwrap();
        assert!(fork_flag(&parsed));
    }
}
