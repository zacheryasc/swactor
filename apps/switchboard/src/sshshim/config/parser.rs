//! Native `ssh_config` parsing: lexical structure, `Host` matching, `Include`,
//! token expansion, and the first-value-wins directive table.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use super::super::{Family, LogLevel, ParsedInvocation, PlanError, TtyMode};
use super::ConfigEnvironment;

/// OpenSSH allows sixteen nested `Include` levels.
const MAX_INCLUDE_DEPTH: usize = 16;

/// Raw effective values collected from config and command line, before path
/// and token expansion and before defaults.
#[derive(Clone, Debug, Default)]
pub(crate) struct Values {
    pub hostname: Option<String>,
    pub user: Option<String>,
    pub port: Option<u16>,
    pub identity_files: Vec<String>,
    pub proxy_jump: Option<String>,
    pub proxy_command: Option<String>,
    pub proxy_jump_seen: bool,
    pub proxy_command_seen: bool,
    pub local_forwards: Vec<String>,
    pub remote_forwards: Vec<String>,
    pub dynamic_forwards: Vec<String>,
    pub request_tty: Option<TtyMode>,
    pub remote_command: Option<String>,
    pub remote_command_seen: bool,
    pub send_env: Vec<String>,
    pub set_env: Vec<(String, String)>,
    pub server_alive: Option<u64>,
    pub server_alive_count_max: Option<u32>,
    pub connect_timeout: Option<u64>,
    pub connection_attempts: Option<u16>,
    pub address_family: Option<Family>,
    pub log_level: Option<LogLevel>,
    pub log_level_seen: bool,
    pub fork_after_authentication: Option<bool>,
    pub known_hosts: Vec<String>,
    pub known_hosts_seen: bool,
    pub strict_host_key: Option<String>,
    pub clear_all_forwardings: Option<bool>,
    pub password_authentication: Option<bool>,
    pub kbd_interactive: Option<bool>,
    pub challenge_response: Option<bool>,
    pub forward_agent: Option<bool>,
    pub forward_x11: Option<bool>,
    pub forward_x11_trusted: Option<bool>,
    pub control_master: Option<bool>,
}

/// Result of reading configuration files. `needs_oracle` means the native
/// parser met `Match`, canonicalization, an unsupported token, or a directive
/// it must not guess about.
#[derive(Clone, Debug, Default)]
pub(crate) struct ConfigParse {
    pub values: Values,
    pub needs_oracle: bool,
    pub observed: Vec<String>,
    pub unknown_directives: Vec<String>,
    pub files: Vec<PathBuf>,
}

pub(crate) struct Parser<'a> {
    env: &'a ConfigEnvironment,
    alias: &'a str,
    values: Values,
    needs_oracle: bool,
    observed: Vec<String>,
    unknown_directives: Vec<String>,
    files: Vec<PathBuf>,
    stack: Vec<PathBuf>,
}

impl<'a> Parser<'a> {
    pub fn new(env: &'a ConfigEnvironment, alias: &'a str) -> Self {
        Self {
            env,
            alias,
            values: Values::default(),
            needs_oracle: false,
            observed: Vec::new(),
            unknown_directives: Vec::new(),
            files: Vec::new(),
            stack: Vec::new(),
        }
    }

    pub fn run(mut self, path: &Path) -> Result<ConfigParse, PlanError> {
        self.parse_file(path, true, 0)?;
        let mut unique = Vec::new();
        for directive in self.unknown_directives.drain(..) {
            if !unique.contains(&directive) {
                unique.push(directive);
            }
        }
        self.unknown_directives = unique;
        Ok(ConfigParse {
            values: self.values,
            needs_oracle: self.needs_oracle,
            observed: self.observed,
            unknown_directives: self.unknown_directives,
            files: self.files,
        })
    }

    fn parse_file(
        &mut self,
        path: &Path,
        active_outer: bool,
        depth: usize,
    ) -> Result<(), PlanError> {
        if depth > MAX_INCLUDE_DEPTH {
            return Err(PlanError::Other(
                "too many recursive configuration includes".to_owned(),
            ));
        }
        let canonical = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        if self.stack.contains(&canonical) {
            return Err(PlanError::Other(format!(
                "configuration include cycle at {}",
                path.display()
            )));
        }
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                return Err(PlanError::Other(format!(
                    "read {}: {error}",
                    path.display()
                )));
            }
        };
        self.files.push(path.to_path_buf());
        let text = String::from_utf8_lossy(&bytes);
        self.stack.push(canonical);
        let result = self.parse_text(&text, active_outer, depth);
        self.stack.pop();
        result
    }

    fn parse_text(
        &mut self,
        text: &str,
        active_outer: bool,
        depth: usize,
    ) -> Result<(), PlanError> {
        let mut active = active_outer;
        for line in text.lines() {
            let line = if command_keyword(line) {
                line.to_owned()
            } else {
                strip_comment(line)
            };
            let Some((keyword, arguments)) = split_line(&line) else {
                continue;
            };
            match keyword.as_str() {
                "host" => active = host_matches(&arguments, self.alias),
                "include" => {
                    if active {
                        self.include(&arguments, active, depth)?;
                    }
                }
                "match" | "canonicalizehostname" => {
                    self.needs_oracle = true;
                    return Ok(());
                }
                _ => {
                    self.observed.push(keyword.clone());
                    let known = known_keyword(&keyword);
                    if !known {
                        self.unknown_directives.push(keyword.clone());
                    }
                    if active {
                        if !self.directive(&keyword, &arguments)? {
                            self.needs_oracle = true;
                        }
                    } else if !known {
                        // OpenSSH rejects unknown keywords even in an inactive
                        // block, so let the real client produce the failure.
                        self.needs_oracle = true;
                    } else {
                        // OpenSSH validates arguments in inactive blocks too;
                        // malformed values must not be dropped silently.
                        validate_inactive(&keyword, &arguments)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn include(
        &mut self,
        arguments: &[String],
        active: bool,
        depth: usize,
    ) -> Result<(), PlanError> {
        if arguments.is_empty() {
            self.needs_oracle = true;
            return Ok(());
        }
        for pattern in arguments {
            let paths = self.include_paths(pattern)?;
            for path in paths {
                if path.is_file() {
                    self.parse_file(&path, active, depth + 1)?;
                    if self.needs_oracle {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }

    fn include_paths(&mut self, pattern: &str) -> Result<Vec<PathBuf>, PlanError> {
        let context = ExpandContext {
            alias: self.alias,
            hostname: self.alias,
            port: 22,
            user: Some(&self.env.user),
            local_user: &self.env.user,
            home: &self.env.home,
        };
        let pattern = match expand_tokens(pattern, &context) {
            Ok(pattern) => pattern,
            Err(()) => {
                self.needs_oracle = true;
                return Ok(Vec::new());
            }
        };
        let pattern = match expand_tilde_string(&pattern, &self.env.home) {
            Ok(pattern) => pattern,
            Err(()) => {
                self.needs_oracle = true;
                return Ok(Vec::new());
            }
        };
        let absolute = pattern.starts_with('/');
        let mut bases = vec![if absolute {
            PathBuf::from("/")
        } else {
            self.env.home.join(".ssh")
        }];
        let components: Vec<&str> = pattern.split('/').filter(|part| !part.is_empty()).collect();
        for component in components {
            let mut next = Vec::new();
            for base in bases {
                if has_glob_meta(component) {
                    next.extend(glob_component(&base, component));
                } else {
                    next.push(base.join(component));
                }
            }
            next.sort();
            bases = next;
        }
        Ok(bases)
    }

    /// Apply one supported directive. `Ok(false)` means OpenSSH must resolve
    /// the whole file because the value is not safely reproducible here.
    fn directive(&mut self, keyword: &str, arguments: &[String]) -> Result<bool, PlanError> {
        let first = || arguments.first().cloned();
        let joined = || arguments.join(" ");
        let checked = |value: &str| token_supported(value);
        match keyword {
            "hostname" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                if !checked(&value) {
                    return Ok(false);
                }
                set_once(&mut self.values.hostname, value);
            }
            "user" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                if !checked(&value) {
                    return Ok(false);
                }
                set_once(&mut self.values.user, value);
            }
            "port" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Ok(port) = value.parse::<u16>() else {
                    return Ok(false);
                };
                if port == 0 {
                    return Ok(false);
                }
                set_once(&mut self.values.port, port);
            }
            "identityfile" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                if !checked(&value) {
                    return Ok(false);
                }
                self.values.identity_files.push(value);
            }
            "proxyjump" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                if !checked(&value) {
                    return Ok(false);
                }
                if !self.values.proxy_jump_seen {
                    self.values.proxy_jump_seen = true;
                    self.values.proxy_jump = (!value.eq_ignore_ascii_case("none")).then_some(value);
                }
            }
            "proxycommand" => {
                if first().is_none() {
                    return Ok(false);
                }
                let value = joined();
                if !checked(&value) {
                    return Ok(false);
                }
                if !self.values.proxy_command_seen {
                    self.values.proxy_command_seen = true;
                    self.values.proxy_command =
                        (!value.eq_ignore_ascii_case("none")).then_some(value);
                }
            }
            "localforward" | "remoteforward" => {
                let Some(spec) = forward_arguments(arguments) else {
                    return Ok(false);
                };
                if !checked(&spec) {
                    return Ok(false);
                }
                if keyword == "localforward" {
                    self.values.local_forwards.push(spec);
                } else {
                    self.values.remote_forwards.push(spec);
                }
            }
            "dynamicforward" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                if !checked(&value) {
                    return Ok(false);
                }
                self.values.dynamic_forwards.push(value);
            }
            "requesttty" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(mode) = parse_tty(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.request_tty, mode);
            }
            "remotecommand" => {
                if first().is_none() {
                    return Ok(false);
                }
                let value = joined();
                if !checked(&value) {
                    return Ok(false);
                }
                if !self.values.remote_command_seen {
                    self.values.remote_command_seen = true;
                    self.values.remote_command =
                        (!value.eq_ignore_ascii_case("none")).then_some(value);
                }
            }
            "sendenv" => {
                for value in arguments {
                    if !checked(value) {
                        return Ok(false);
                    }
                    self.values.send_env.push(value.clone());
                }
            }
            "setenv" => {
                for value in arguments {
                    if !checked(value) {
                        return Ok(false);
                    }
                    self.values.set_env.push(split_setenv(value));
                }
            }
            "serveraliveinterval" | "connecttimeout" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage(format!("{keyword} requires a time value")));
                };
                let Some(seconds) = parse_seconds(&value) else {
                    return Err(PlanError::Usage(format!(
                        "invalid time value for {keyword}: {value}"
                    )));
                };
                let seconds = seconds.unwrap_or(0);
                if keyword == "serveraliveinterval" {
                    set_once(&mut self.values.server_alive, seconds);
                } else {
                    set_once(&mut self.values.connect_timeout, seconds);
                }
            }
            "serveralivecountmax" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage(
                        "ServerAliveCountMax requires an integer".to_owned(),
                    ));
                };
                let Some(count) = parse_count_max(&value) else {
                    return Err(PlanError::Usage(format!(
                        "invalid ServerAliveCountMax: {value}"
                    )));
                };
                set_once(&mut self.values.server_alive_count_max, count);
            }
            "connectionattempts" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage(
                        "ConnectionAttempts requires an integer".to_owned(),
                    ));
                };
                let Some(attempts) = parse_connection_attempts(&value) else {
                    return Err(PlanError::Usage(format!(
                        "invalid ConnectionAttempts: {value}"
                    )));
                };
                set_once(&mut self.values.connection_attempts, attempts);
            }
            "addressfamily" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage(
                        "AddressFamily requires any, inet, or inet6".to_owned(),
                    ));
                };
                let Some(family) = parse_address_family(&value) else {
                    return Err(PlanError::Usage(format!(
                        "unsupported AddressFamily: {value}"
                    )));
                };
                set_once(&mut self.values.address_family, family);
            }
            "loglevel" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage("LogLevel requires a level".to_owned()));
                };
                let Some(level) = parse_log_level(&value) else {
                    return Err(PlanError::Usage(format!("unsupported log level: {value}")));
                };
                if !self.values.log_level_seen {
                    self.values.log_level_seen = true;
                    self.values.log_level = level;
                }
            }
            "forkafterauthentication" => {
                let Some(value) = first() else {
                    return Err(PlanError::Usage(
                        "ForkAfterAuthentication requires yes or no".to_owned(),
                    ));
                };
                let Some(flag) = parse_bool(&value) else {
                    return Err(PlanError::Usage(format!("unsupported option: {value}")));
                };
                if self.values.fork_after_authentication.is_none() {
                    self.values.fork_after_authentication = Some(flag);
                    // The native path can only observe `-f` on the command
                    // line. A configured `ForkAfterAuthentication yes` has no
                    // frozen field to carry it, so keep delegating rather
                    // than silently dropping it.
                    if flag {
                        self.unknown_directives
                            .push("forkafterauthentication".to_owned());
                    }
                }
            }
            "userknownhostsfile" => {
                if arguments.is_empty() {
                    return Ok(false);
                }
                self.values.known_hosts_seen = true;
                if arguments.len() == 1 && arguments[0].eq_ignore_ascii_case("none") {
                    self.values.known_hosts.clear();
                } else {
                    self.values.known_hosts.extend(arguments.iter().cloned());
                }
            }
            "stricthostkeychecking" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = normalize_strict(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.strict_host_key, value.to_owned());
            }
            "clearallforwardings" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.clear_all_forwardings, value);
            }
            "passwordauthentication" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.password_authentication, value);
            }
            "kbdinteractiveauthentication" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.kbd_interactive, value);
            }
            "challengeresponseauthentication" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.challenge_response, value);
            }
            "forwardagent" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.forward_agent, value);
            }
            "forwardx11" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.forward_x11, value);
            }
            "forwardx11trusted" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_bool(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.forward_x11_trusted, value);
            }
            "controlmaster" => {
                let Some(value) = first() else {
                    return Ok(false);
                };
                let Some(value) = parse_control_master(&value) else {
                    return Ok(false);
                };
                set_once(&mut self.values.control_master, value);
            }
            _ if known_keyword(keyword) => {
                if delegate_directive(keyword, arguments) {
                    self.unknown_directives.push(keyword.to_owned());
                }
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}

/// Known directives whose behavior the native path cannot reproduce. They are
/// reported as unparsed so planning delegates instead of silently dropping
/// them (agent/X11 forwarding, control masters, tunnels, LocalCommand, ...).
fn delegate_directive(keyword: &str, arguments: &[String]) -> bool {
    let value = arguments.first().map(String::as_str).unwrap_or("");
    let truthy = || parse_bool(value).unwrap_or(true);
    match keyword {
        "stdinnull" | "exitonforwardfailure" | "gatewayports" | "tunnel" => truthy(),
        "controlpath"
        | "controlpersist"
        | "localcommand"
        | "permitremoteopen"
        | "streamlocalbindmask"
        | "streamlocalbindunlink"
        | "tunneldevice"
        | "escapechar"
        | "sessiontype" => true,
        _ => false,
    }
}

fn set_once<T>(slot: &mut Option<T>, value: T) {
    if slot.is_none() {
        *slot = Some(value);
    }
}

/// Argument validation for directives whose values the native path must
/// never hand to the oracle: a malformed value is a usage failure even when
/// the enclosing `Host` block is inactive.
fn validate_inactive(keyword: &str, arguments: &[String]) -> Result<(), PlanError> {
    let Some(value) = arguments.first() else {
        return match keyword {
            "serveraliveinterval"
            | "connecttimeout"
            | "serveralivecountmax"
            | "connectionattempts"
            | "addressfamily"
            | "loglevel"
            | "forkafterauthentication" => {
                Err(PlanError::Usage(format!("{keyword} requires a value")))
            }
            _ => Ok(()),
        };
    };
    let valid = match keyword {
        "serveraliveinterval" | "connecttimeout" => parse_seconds(value).is_some(),
        "serveralivecountmax" => parse_count_max(value).is_some(),
        "connectionattempts" => parse_connection_attempts(value).is_some(),
        "addressfamily" => parse_address_family(value).is_some(),
        "loglevel" => parse_log_level(value).is_some(),
        "forkafterauthentication" => parse_bool(value).is_some(),
        _ => return Ok(()),
    };
    if valid {
        Ok(())
    } else {
        Err(PlanError::Usage(format!(
            "invalid value for {keyword}: {value}"
        )))
    }
}

/// Command directives consume the rest of the line verbatim, including a
/// literal `#`; OpenSSH does not treat trailing text as a comment there.
fn command_keyword(line: &str) -> bool {
    let trimmed = line.trim_start_matches([' ', '\t']);
    let keyword = trimmed
        .split(|character: char| character == '=' || character.is_whitespace())
        .next()
        .unwrap_or("");
    matches!(
        keyword.to_ascii_lowercase().as_str(),
        "proxycommand" | "remotecommand" | "localcommand"
    )
}

fn strip_comment(line: &str) -> String {
    let mut result = String::with_capacity(line.len());
    let mut quoted = false;
    let mut escaped = false;
    let mut whitespace = true;
    for character in line.chars() {
        if escaped {
            result.push(character);
            escaped = false;
            whitespace = false;
            continue;
        }
        match character {
            '\\' => escaped = true,
            '"' => quoted = !quoted,
            '#' if !quoted && whitespace => break,
            _ => {}
        }
        result.push(character);
        whitespace = character.is_whitespace();
    }
    result
}

fn split_line(line: &str) -> Option<(String, Vec<String>)> {
    let trimmed = line.trim_start_matches([' ', '\t']);
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let mut chars = trimmed.char_indices().peekable();
    let mut keyword = String::new();
    let mut separator = false;
    while let Some((_, character)) = chars.peek().copied() {
        if character == '=' {
            separator = true;
            chars.next();
            break;
        }
        if character == ' ' || character == '\t' {
            break;
        }
        keyword.push(character);
        chars.next();
    }
    if keyword.is_empty() {
        return None;
    }
    while let Some((_, character)) = chars.peek().copied() {
        if character == ' ' || character == '\t' {
            chars.next();
        } else {
            break;
        }
    }
    if !separator && chars.peek().map(|(_, character)| *character) == Some('=') {
        chars.next();
        while let Some((_, character)) = chars.peek().copied() {
            if character == ' ' || character == '\t' {
                chars.next();
            } else {
                break;
            }
        }
    }
    let mut arguments = Vec::new();
    while let Some((_, character)) = chars.peek().copied() {
        if character == ' ' || character == '\t' {
            chars.next();
            continue;
        }
        let mut argument = String::new();
        while let Some((_, character)) = chars.peek().copied() {
            match character {
                ' ' | '\t' => break,
                '"' => {
                    chars.next();
                    while let Some((_, character)) = chars.peek().copied() {
                        chars.next();
                        if character == '"' {
                            break;
                        }
                        if character == '\\' {
                            if let Some((_, escaped)) = chars.peek().copied() {
                                chars.next();
                                argument.push(escaped);
                            }
                        } else {
                            argument.push(character);
                        }
                    }
                }
                '\\' => {
                    chars.next();
                    if let Some((_, escaped)) = chars.peek().copied() {
                        chars.next();
                        argument.push(escaped);
                    }
                }
                _ => {
                    chars.next();
                    argument.push(character);
                }
            }
        }
        arguments.push(argument);
    }
    Some((keyword.to_ascii_lowercase(), arguments))
}

fn host_matches(patterns: &[String], host: &str) -> bool {
    let mut positive = false;
    for pattern in patterns {
        let (negated, pattern) = match pattern.strip_prefix('!') {
            Some(pattern) => (true, pattern),
            None => (false, pattern.as_str()),
        };
        if wildcard(pattern, host) {
            if negated {
                return false;
            }
            positive = true;
        }
    }
    positive
}

fn wildcard(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some((p, t));
            p += 1;
        } else if let Some((star_p, star_t)) = star {
            p = star_p + 1;
            t = star_t + 1;
            star = Some((star_p, star_t + 1));
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

fn has_glob_meta(value: &str) -> bool {
    value.contains(['*', '?', '['])
}

fn glob_component(base: &Path, pattern: &str) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(base) else {
        return Vec::new();
    };
    let hidden_pattern = pattern.starts_with('.');
    let mut matches = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.starts_with('.') && !hidden_pattern {
            continue;
        }
        if glob_match(pattern, name) {
            matches.push(entry.path());
        }
    }
    matches
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    glob_chars(&pattern, &text)
}

fn glob_chars(pattern: &[char], text: &[char]) -> bool {
    if pattern.is_empty() {
        return text.is_empty();
    }
    match pattern[0] {
        '*' => {
            for skip in 0..=text.len() {
                if glob_chars(&pattern[1..], &text[skip..]) {
                    return true;
                }
            }
            false
        }
        '?' => !text.is_empty() && glob_chars(&pattern[1..], &text[1..]),
        '[' => {
            let Some(close) = pattern.iter().position(|character| *character == ']') else {
                return !text.is_empty() && text[0] == '[' && glob_chars(&pattern[1..], &text[1..]);
            };
            if text.is_empty() {
                return false;
            }
            let class = &pattern[1..close];
            let mut matched = false;
            let (negated, class) = match class.first() {
                Some('!') => (true, &class[1..]),
                _ => (false, class),
            };
            let mut index = 0;
            while index < class.len() {
                if index + 2 < class.len() && class[index + 1] == '-' {
                    if class[index] <= text[0] && text[0] <= class[index + 2] {
                        matched = true;
                    }
                    index += 3;
                } else {
                    if class[index] == text[0] {
                        matched = true;
                    }
                    index += 1;
                }
            }
            if matched != negated {
                glob_chars(&pattern[close + 1..], &text[1..])
            } else {
                false
            }
        }
        character => {
            !text.is_empty() && text[0] == character && glob_chars(&pattern[1..], &text[1..])
        }
    }
}

pub(crate) fn cli_key_supported(keyword: &str) -> bool {
    known_keyword(keyword) || pseudo_key(keyword)
}

fn known_keyword(keyword: &str) -> bool {
    matches!(
        keyword,
        "hostname"
            | "user"
            | "port"
            | "identityfile"
            | "proxyjump"
            | "proxycommand"
            | "localforward"
            | "remoteforward"
            | "dynamicforward"
            | "requesttty"
            | "remotecommand"
            | "sendenv"
            | "setenv"
            | "serveraliveinterval"
            | "connecttimeout"
            | "userknownhostsfile"
            | "stricthostkeychecking"
            | "clearallforwardings"
            | "addressfamily"
            | "batchmode"
            | "bindaddress"
            | "bindinterface"
            | "canonicaldomains"
            | "canonicalizefallbacklocal"
            | "canonicalizemaxdots"
            | "canonicalizepermittedcnames"
            | "casignaturealgorithms"
            | "certificatefile"
            | "challengeresponseauthentication"
            | "channeltimeout"
            | "checkhostip"
            | "ciphers"
            | "compression"
            | "connectionattempts"
            | "controlmaster"
            | "controlpath"
            | "controlpersist"
            | "enablesshkeysign"
            | "escapechar"
            | "exitonforwardfailure"
            | "fingerprinthash"
            | "forkafterauthentication"
            | "forwardagent"
            | "forwardx11"
            | "forwardx11timeout"
            | "forwardx11trusted"
            | "gatewayports"
            | "globalknownhostsfile"
            | "gssapiauthentication"
            | "gssapidelegatecredentials"
            | "hashknownhosts"
            | "hostbasedacceptedalgorithms"
            | "hostbasedauthentication"
            | "hostkeyalgorithms"
            | "hostkeyalias"
            | "identitiesonly"
            | "identityagent"
            | "ignoreunknown"
            | "ipqos"
            | "kbdinteractiveauthentication"
            | "kexalgorithms"
            | "localcommand"
            | "loglevel"
            | "logverbose"
            | "macs"
            | "nohostauthenticationforlocalhost"
            | "numberofpasswordprompts"
            | "passwordauthentication"
            | "permitlocalcommand"
            | "permitremoteopen"
            | "pkcs11provider"
            | "preferredauthentications"
            | "proxyusefdpass"
            | "pubkeyacceptedalgorithms"
            | "pubkeyauthentication"
            | "rekeylimit"
            | "requiredrsasize"
            | "revokedhostkeys"
            | "securitykeyprovider"
            | "serveralivecountmax"
            | "sessiontype"
            | "stdinnull"
            | "streamlocalbindmask"
            | "streamlocalbindunlink"
            | "syslogfacility"
            | "tcpkeepalive"
            | "tunnel"
            | "tunneldevice"
            | "updatehostkeys"
            | "verifyhostkeydns"
            | "visualhostkey"
            | "warnweakcrypto"
            | "xauthlocation"
    ) || matches!(
        keyword,
        "host" | "include" | "match" | "canonicalizehostname"
    )
}

fn forward_arguments(arguments: &[String]) -> Option<String> {
    match arguments {
        [single] => Some(single.clone()),
        [first, second] => Some(format!("{first}:{second}")),
        _ => None,
    }
}

pub(crate) fn token_supported(value: &str) -> bool {
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        if character == '%' {
            match chars.next() {
                Some('h' | 'n' | 'p' | 'r' | 'u' | 'd' | '%') => {}
                _ => return false,
            }
        }
    }
    true
}

pub(crate) struct ExpandContext<'a> {
    pub alias: &'a str,
    pub hostname: &'a str,
    pub port: u16,
    pub user: Option<&'a str>,
    pub local_user: &'a str,
    pub home: &'a Path,
}

pub(crate) fn expand_tokens(value: &str, context: &ExpandContext<'_>) -> Result<String, ()> {
    let mut expanded = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        if character != '%' {
            expanded.push(character);
            continue;
        }
        match chars.next().ok_or(())? {
            '%' => expanded.push('%'),
            'h' => expanded.push_str(context.hostname),
            'n' => expanded.push_str(context.alias),
            'p' => expanded.push_str(&context.port.to_string()),
            'r' => expanded.push_str(context.user.ok_or(())?),
            'u' => expanded.push_str(context.local_user),
            'd' => expanded.push_str(&context.home.to_string_lossy()),
            _ => return Err(()),
        }
    }
    Ok(expanded)
}

pub(crate) fn expand_path(value: &str, context: &ExpandContext<'_>) -> Result<PathBuf, ()> {
    let value = expand_tokens(value, context)?;
    Ok(PathBuf::from(expand_tilde_string(&value, context.home)?))
}

/// Path expansion for oracle output: OpenSSH already expanded tokens it
/// supports, so only `~` remains. A literal token is left alone.
pub(crate) fn expand_path_plain(value: &str, home: &Path) -> Result<PathBuf, ()> {
    Ok(PathBuf::from(expand_tilde_string(value, home)?))
}

fn expand_tilde_string(value: &str, home: &Path) -> Result<String, ()> {
    if value == "~" {
        return Ok(home.to_string_lossy().into_owned());
    }
    if let Some(rest) = value.strip_prefix("~/") {
        return Ok(home.join(rest).to_string_lossy().into_owned());
    }
    if value.starts_with('~') {
        return Err(());
    }
    Ok(value.to_owned())
}

fn parse_tty(value: &str) -> Option<TtyMode> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "auto" => Some(TtyMode::Auto),
        "force" => Some(TtyMode::Force),
        "no" | "false" => Some(TtyMode::Never),
        _ => None,
    }
}

/// OpenSSH `convtime`: a non-negative number with an optional fraction and
/// an optional `s`/`m`/`h`/`d`/`w` suffix, capped at `INT_MAX` seconds.
fn parse_seconds(value: &str) -> Option<Option<u64>> {
    if value.eq_ignore_ascii_case("none") {
        return Some(None);
    }
    let (number, multiplier) = match value.chars().last() {
        Some('s' | 'S') => (&value[..value.len() - 1], 1),
        Some('m' | 'M') => (&value[..value.len() - 1], 60),
        Some('h' | 'H') => (&value[..value.len() - 1], 3_600),
        Some('d' | 'D') => (&value[..value.len() - 1], 86_400),
        Some('w' | 'W') => (&value[..value.len() - 1], 604_800),
        _ => (value, 1),
    };
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (number, None),
    };
    if whole.is_empty() || !whole.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if fraction.is_some_and(|fraction| {
        fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    }) {
        return None;
    }
    // `convtime` truncates the fraction and the final value must fit in an
    // OpenSSH `int`.
    let seconds = whole.parse::<u64>().ok()?.checked_mul(multiplier)?;
    Some(cap_int(seconds).filter(|seconds| *seconds != 0))
}

fn cap_int(seconds: u64) -> Option<u64> {
    (seconds <= i32::MAX as u64).then_some(seconds)
}

/// `ConnectionAttempts` is an OpenSSH `int`; the shell frame carries a `u16`
/// where `0` means one attempt. Values that would need capping are usage
/// errors, as are negatives and non-integers.
pub(crate) fn parse_connection_attempts(value: &str) -> Option<u16> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if value.bytes().all(|byte| byte == b'0') {
        return Some(1);
    }
    let attempts = value.parse::<u32>().ok()?;
    let attempts = u16::try_from(attempts).ok()?;
    Some(attempts.max(1))
}

pub(crate) fn parse_count_max(value: &str) -> Option<u32> {
    let value = value.trim();
    let count = value.parse::<u32>().ok()?;
    (count <= i32::MAX as u32).then_some(count)
}

pub(crate) fn parse_address_family(value: &str) -> Option<Family> {
    match value.trim().to_ascii_lowercase().as_str() {
        "any" => Some(Family::Any),
        "inet" => Some(Family::Inet),
        "inet6" => Some(Family::Inet6),
        _ => None,
    }
}

pub(crate) fn parse_log_level(value: &str) -> Option<Option<LogLevel>> {
    match value.trim().to_ascii_uppercase().as_str() {
        "QUIET" | "SILENT" => Some(Some(LogLevel::Quiet)),
        "FATAL" | "ERROR" => Some(Some(LogLevel::Errors)),
        "INFO" => Some(None),
        "VERBOSE" => Some(Some(LogLevel::Verbose)),
        "DEBUG" | "DEBUG1" => Some(Some(LogLevel::Debug)),
        "DEBUG2" | "DEBUG3" => Some(Some(LogLevel::Trace)),
        _ => None,
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "on" => Some(true),
        "no" | "false" | "off" => Some(false),
        _ => None,
    }
}

fn parse_control_master(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "on" | "ask" | "auto" | "autoask" => Some(true),
        "no" | "false" | "off" | "none" => Some(false),
        _ => None,
    }
}

fn normalize_strict(value: &str) -> Option<&'static str> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "on" => Some("true"),
        "no" | "false" | "off" => Some("false"),
        "ask" => Some("ask"),
        "accept-new" => Some("accept-new"),
        _ => None,
    }
}

pub(crate) fn split_setenv(value: &str) -> (String, String) {
    match value.split_once('=') {
        Some((key, value)) => (key.to_owned(), value.to_owned()),
        None => (value.to_owned(), String::new()),
    }
}

/// Collect command-line directives in argv order. Scalars use first-wins;
/// list directives accumulate.
pub(crate) fn values_from_cli(parsed: &ParsedInvocation) -> Result<(Values, bool), PlanError> {
    let mut values = Values::default();
    let mut seen = HashSet::new();
    let mut needs_oracle = false;
    // Dedicated `-4`/`-6` flags are applied before every `-o` and before the
    // config file, and the last one wins; OpenSSH does the same in getopt.
    if let Some(family) = super::super::argv::address_family_flag(parsed) {
        values.address_family = Some(family);
        seen.insert("addressfamily".to_owned());
    }
    for (key, value) in &parsed.options {
        let known = known_keyword(key) || pseudo_key(key);
        if !known {
            needs_oracle = true;
            continue;
        }
        let text = value.as_deref();
        match key.as_str() {
            "hostname" | "user" | "proxyjump" | "proxycommand" | "remotecommand" => {
                let Some(text) = text else {
                    needs_oracle = true;
                    continue;
                };
                if !token_supported(text) {
                    needs_oracle = true;
                    continue;
                }
                if !seen.insert(key.clone()) {
                    continue;
                }
                let cleared = text.eq_ignore_ascii_case("none");
                let text = text.to_owned();
                match key.as_str() {
                    "hostname" => values.hostname = Some(text),
                    "user" => values.user = Some(text),
                    "proxyjump" => {
                        values.proxy_jump_seen = true;
                        values.proxy_jump = if cleared { None } else { Some(text) };
                    }
                    "proxycommand" => {
                        values.proxy_command_seen = true;
                        values.proxy_command = if cleared { None } else { Some(text) };
                    }
                    _ => {
                        values.remote_command_seen = true;
                        values.remote_command = if cleared { None } else { Some(text) };
                    }
                }
            }
            "port" => {
                let Some(text) = text else {
                    needs_oracle = true;
                    continue;
                };
                let Ok(port) = text.parse::<u16>() else {
                    needs_oracle = true;
                    continue;
                };
                if port == 0 {
                    needs_oracle = true;
                    continue;
                }
                if seen.insert(key.clone()) {
                    values.port = Some(port);
                }
            }
            "identityfile" => {
                if let Some(text) = text {
                    values.identity_files.push(text.to_owned());
                } else {
                    needs_oracle = true;
                }
            }
            "localforward" | "remoteforward" | "dynamicforward" => {
                if let Some(text) = text {
                    match key.as_str() {
                        "localforward" => values.local_forwards.push(text.to_owned()),
                        "remoteforward" => values.remote_forwards.push(text.to_owned()),
                        _ => values.dynamic_forwards.push(text.to_owned()),
                    }
                } else {
                    needs_oracle = true;
                }
            }
            "requesttty" => {
                let Some(text) = text.and_then(parse_tty) else {
                    needs_oracle = true;
                    continue;
                };
                if seen.insert(key.clone()) {
                    values.request_tty = Some(text);
                }
            }
            "sendenv" => {
                let Some(text) = text else {
                    needs_oracle = true;
                    continue;
                };
                for name in text.split_whitespace() {
                    values.send_env.push(name.to_owned());
                }
            }
            "setenv" => {
                let Some(text) = text else {
                    needs_oracle = true;
                    continue;
                };
                for pair in text.split_whitespace() {
                    values.set_env.push(split_setenv(pair));
                }
            }
            "serveraliveinterval" | "connecttimeout" => {
                let Some(text) = text else {
                    return Err(PlanError::Usage(format!("{key} requires a time value")));
                };
                let Some(seconds) = parse_seconds(text) else {
                    return Err(PlanError::Usage(format!(
                        "invalid time value for {key}: {text}"
                    )));
                };
                if !seen.insert(key.clone()) {
                    continue;
                }
                if key == "serveraliveinterval" {
                    values.server_alive = Some(seconds.unwrap_or(0));
                } else {
                    values.connect_timeout = Some(seconds.unwrap_or(0));
                }
            }
            "serveralivecountmax" => {
                let Some(count) = text.and_then(parse_count_max) else {
                    return Err(PlanError::Usage(match text {
                        Some(value) => format!("invalid ServerAliveCountMax: {value}"),
                        None => "ServerAliveCountMax requires an integer".to_owned(),
                    }));
                };
                if seen.insert(key.clone()) {
                    values.server_alive_count_max = Some(count);
                }
            }
            "connectionattempts" => {
                let Some(attempts) = text.and_then(parse_connection_attempts) else {
                    return Err(PlanError::Usage(match text {
                        Some(value) => format!("invalid ConnectionAttempts: {value}"),
                        None => "ConnectionAttempts requires an integer".to_owned(),
                    }));
                };
                if seen.insert(key.clone()) {
                    values.connection_attempts = Some(attempts);
                }
            }
            "addressfamily" => {
                let Some(family) = text.and_then(parse_address_family) else {
                    return Err(PlanError::Usage(match text {
                        Some(value) => format!("unsupported AddressFamily: {value}"),
                        None => "AddressFamily requires any, inet, or inet6".to_owned(),
                    }));
                };
                if seen.insert(key.clone()) {
                    values.address_family = Some(family);
                }
            }
            "loglevel" => {
                let Some(level) = text.and_then(parse_log_level) else {
                    return Err(PlanError::Usage(match text {
                        Some(value) => format!("unsupported log level: {value}"),
                        None => "LogLevel requires a level".to_owned(),
                    }));
                };
                if seen.insert(key.clone()) {
                    values.log_level_seen = true;
                    values.log_level = level;
                }
            }
            "forkafterauthentication" => {
                let Some(flag) = text.and_then(parse_bool) else {
                    return Err(PlanError::Usage(match text {
                        Some(value) => format!("unsupported option: {value}"),
                        None => "ForkAfterAuthentication requires yes or no".to_owned(),
                    }));
                };
                if seen.insert(key.clone()) {
                    values.fork_after_authentication = Some(flag);
                }
            }
            "userknownhostsfile" => {
                let Some(text) = text else {
                    needs_oracle = true;
                    continue;
                };
                if !seen.insert(key.clone()) {
                    continue;
                }
                values.known_hosts_seen = true;
                values.known_hosts.clear();
                if !text.eq_ignore_ascii_case("none") {
                    values
                        .known_hosts
                        .extend(text.split_whitespace().map(str::to_owned));
                }
            }
            "stricthostkeychecking" => {
                let Some(normalized) = text.and_then(normalize_strict) else {
                    needs_oracle = true;
                    continue;
                };
                if seen.insert(key.clone()) {
                    values.strict_host_key = Some(normalized.to_owned());
                }
            }
            "clearallforwardings" => {
                let Some(flag) = text.and_then(parse_bool) else {
                    needs_oracle = true;
                    continue;
                };
                if seen.insert(key.clone()) {
                    values.clear_all_forwardings = Some(flag);
                }
            }
            "passwordauthentication"
            | "kbdinteractiveauthentication"
            | "challengeresponseauthentication"
            | "forwardagent"
            | "forwardx11"
            | "forwardx11trusted" => {
                let Some(flag) = text.and_then(parse_bool) else {
                    needs_oracle = true;
                    continue;
                };
                if seen.insert(key.clone()) {
                    match key.as_str() {
                        "passwordauthentication" => values.password_authentication = Some(flag),
                        "kbdinteractiveauthentication" => values.kbd_interactive = Some(flag),
                        "challengeresponseauthentication" => {
                            values.challenge_response = Some(flag);
                        }
                        "forwardagent" => values.forward_agent = Some(flag),
                        "forwardx11" => values.forward_x11 = Some(flag),
                        _ => values.forward_x11_trusted = Some(flag),
                    }
                }
            }
            "controlmaster" => {
                let Some(flag) = text.and_then(parse_control_master) else {
                    needs_oracle = true;
                    continue;
                };
                if seen.insert(key.clone()) {
                    values.control_master = Some(flag);
                }
            }
            "canonicalizehostname" | "match" => needs_oracle = true,
            _ => {}
        }
    }
    Ok((values, needs_oracle))
}

fn pseudo_key(key: &str) -> bool {
    matches!(
        key,
        "logfile"
            | "query"
            | "tag"
            | "controlcommand"
            | "stdioforward"
            | "subsystem"
            | "configfile"
            | "serverprogram"
            | "sftpoption"
            | "buffer"
            | "batchfile"
            | "numrequests"
            | "limit"
            | "servermode"
            | "noreadahead"
            | "throughlocal"
            | "legacyprotocol"
            | "remotetoremote"
            | "nostrictfilenames"
            | "preserve"
            | "recursive"
            | "agentforward"
    )
}

pub(crate) enum FinishError {
    Oracle,
    Fatal(PlanError),
}

pub(crate) fn destination_parts(parsed: &ParsedInvocation) -> (String, Option<String>) {
    let Some(destination) = &parsed.destination else {
        return (String::new(), None);
    };
    if let Some((user, host)) = destination.rsplit_once('@')
        && !user.is_empty()
        && !host.is_empty()
    {
        return (host.to_owned(), Some(user.to_owned()));
    }
    if let Some(transfer) = &parsed.transfer
        && let Some(user) = transfer
            .operands
            .iter()
            .find(|operand| operand.host.as_deref() == Some(destination.as_str()))
            .and_then(|operand| operand.user.clone())
    {
        return (destination.clone(), Some(user));
    }
    (destination.clone(), None)
}

pub(crate) fn merge(
    config: &Values,
    cli: &Values,
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
    source: super::super::ConfigSource,
) -> Result<super::super::EffectiveHost, FinishError> {
    let (alias, destination_user) = destination_parts(parsed);
    if alias.is_empty() {
        return Err(FinishError::Fatal(PlanError::Usage(
            "no destination".to_owned(),
        )));
    }
    let oracle = matches!(source, super::super::ConfigSource::Oracle);
    let raw_hostname = cli
        .hostname
        .clone()
        .or_else(|| config.hostname.clone())
        .unwrap_or_else(|| alias.clone());
    let raw_user = if oracle {
        config.user.clone().unwrap_or_else(|| env.user.clone())
    } else {
        cli.user
            .clone()
            .or(destination_user)
            .or_else(|| config.user.clone())
            .unwrap_or_else(|| env.user.clone())
    };
    let port = cli.port.or(config.port).unwrap_or(22);
    let base = ExpandContext {
        alias: &alias,
        hostname: &alias,
        port,
        user: None,
        local_user: &env.user,
        home: &env.home,
    };
    let user_for_host = if oracle {
        raw_user.clone()
    } else {
        expand_tokens(&raw_user, &base).map_err(|()| FinishError::Oracle)?
    };
    let hostname = if oracle {
        raw_hostname.to_ascii_lowercase()
    } else {
        let context = ExpandContext {
            user: Some(&user_for_host),
            ..base
        };
        let expanded = expand_tokens(&raw_hostname, &context).map_err(|()| FinishError::Oracle)?;
        expanded.to_ascii_lowercase()
    };
    let context = ExpandContext {
        alias: &alias,
        hostname: &hostname,
        port,
        user: None,
        local_user: &env.user,
        home: &env.home,
    };
    let user = if oracle {
        raw_user
    } else {
        expand_tokens(&raw_user, &context).map_err(|()| FinishError::Oracle)?
    };
    let context = ExpandContext {
        user: Some(&user),
        ..context
    };
    let positional_command = !parsed.remote_command.is_empty();
    let mut remote_command = if positional_command {
        Some(join_command(&parsed.remote_command))
    } else if cli.remote_command_seen {
        cli.remote_command.clone()
    } else {
        config.remote_command.clone()
    };
    if parsed.no_command {
        remote_command = None;
    }
    let remote_command = if positional_command || oracle {
        remote_command
    } else {
        match remote_command {
            Some(command) => {
                Some(expand_tokens(&command, &context).map_err(|()| FinishError::Oracle)?)
            }
            None => None,
        }
    };
    let proxy_jump = if cli.proxy_jump_seen {
        cli.proxy_jump.clone()
    } else {
        config.proxy_jump.clone()
    };
    let proxy_jump = match proxy_jump {
        Some(value) if !oracle => {
            Some(expand_tokens(&value, &context).map_err(|()| FinishError::Oracle)?)
        }
        Some(value) => Some(value),
        None => None,
    };
    let proxy_command = if cli.proxy_command_seen {
        cli.proxy_command.clone()
    } else {
        config.proxy_command.clone()
    };
    let proxy_command = match proxy_command {
        Some(value) if !oracle => {
            Some(expand_tokens(&value, &context).map_err(|()| FinishError::Oracle)?)
        }
        Some(value) => Some(value),
        None => None,
    };
    let mut send_env = Vec::new();
    for name in cli.send_env.iter().chain(config.send_env.iter()) {
        for name in name.split_whitespace() {
            send_env.push(if oracle {
                name.to_owned()
            } else {
                expand_tokens(name, &context).map_err(|()| FinishError::Oracle)?
            });
        }
    }
    let mut set_env: Vec<(String, String)> = Vec::new();
    for (key, value) in &cli.set_env {
        if set_env.iter().any(|(existing, _)| existing == key) {
            continue;
        }
        let value = if oracle {
            value.clone()
        } else {
            expand_tokens(value, &context).map_err(|()| FinishError::Oracle)?
        };
        set_env.push((key.clone(), value));
    }
    for (key, value) in &config.set_env {
        if set_env.iter().any(|(existing, _)| existing == key) {
            continue;
        }
        let value = if oracle {
            value.clone()
        } else {
            expand_tokens(value, &context).map_err(|()| FinishError::Oracle)?
        };
        set_env.push((key.clone(), value));
    }
    let mut identity_files = Vec::new();
    for path in cli
        .identity_files
        .iter()
        .chain(config.identity_files.iter())
    {
        identity_files.push(if oracle {
            expand_path_plain(path, &env.home).map_err(|()| FinishError::Oracle)?
        } else {
            expand_path(path, &context).map_err(|()| FinishError::Oracle)?
        });
    }
    if identity_files.is_empty() {
        identity_files = default_identities(&env.home);
    }
    let mut local_forwards = Vec::new();
    let mut remote_forwards = Vec::new();
    let mut dynamic_forwards = Vec::new();
    for spec in cli
        .local_forwards
        .iter()
        .chain(config.local_forwards.iter())
    {
        let spec = if oracle {
            spec.clone()
        } else {
            expand_tokens(spec, &context).map_err(|()| FinishError::Oracle)?
        };
        local_forwards.push(super::super::argv::parse_forward(&spec).ok_or(FinishError::Oracle)?);
    }
    for spec in cli
        .remote_forwards
        .iter()
        .chain(config.remote_forwards.iter())
    {
        let spec = if oracle {
            spec.clone()
        } else {
            expand_tokens(spec, &context).map_err(|()| FinishError::Oracle)?
        };
        remote_forwards.push(super::super::argv::parse_forward(&spec).ok_or(FinishError::Oracle)?);
    }
    for spec in cli
        .dynamic_forwards
        .iter()
        .chain(config.dynamic_forwards.iter())
    {
        let spec = if oracle {
            spec.clone()
        } else {
            expand_tokens(spec, &context).map_err(|()| FinishError::Oracle)?
        };
        dynamic_forwards
            .push(super::super::argv::parse_dynamic_forward(&spec).ok_or(FinishError::Oracle)?);
    }
    if parsed.role != super::super::Role::Ssh
        || cli
            .clear_all_forwardings
            .or(config.clear_all_forwardings)
            .unwrap_or(false)
    {
        local_forwards.clear();
        remote_forwards.clear();
        dynamic_forwards.clear();
    }
    let known_hosts = if cli.known_hosts_seen {
        Some(cli.known_hosts.as_slice())
    } else if config.known_hosts_seen {
        Some(config.known_hosts.as_slice())
    } else {
        None
    };
    let mut known_hosts_files = Vec::new();
    match known_hosts {
        Some(paths) => {
            for path in paths {
                if path.eq_ignore_ascii_case("none") {
                    continue;
                }
                known_hosts_files.push(if oracle {
                    expand_path_plain(path, &env.home).map_err(|()| FinishError::Oracle)?
                } else {
                    expand_path(path, &context).map_err(|()| FinishError::Oracle)?
                });
            }
        }
        None => known_hosts_files = default_known_hosts(&env.home),
    }
    let server_alive = seconds_duration(cli.server_alive.or(config.server_alive));
    // OpenSSH defaults ServerAliveCountMax to 3 once an interval is active.
    let server_alive_count_max = match (
        cli.server_alive_count_max.or(config.server_alive_count_max),
        server_alive,
    ) {
        (Some(count), _) => Some(count),
        (None, Some(_)) => Some(3),
        (None, None) => None,
    };
    // Dedicated `-v`/`-q` flags override `LogLevel` from `-o` and config;
    // `-o LogLevel` overrides the config file.
    let log_level = match super::super::argv::log_level_flag(parsed) {
        Some(level) => level,
        None if cli.log_level_seen => cli.log_level,
        None => config.log_level,
    };
    Ok(super::super::EffectiveHost {
        alias,
        hostname,
        user: Some(user),
        port: Some(port),
        identity_files,
        proxy_jump,
        proxy_command,
        local_forwards,
        remote_forwards,
        dynamic_forwards,
        request_tty: super::super::argv::tty_flag(parsed)
            .or(cli.request_tty)
            .or(config.request_tty)
            .unwrap_or(TtyMode::Auto),
        remote_command,
        send_env,
        set_env,
        server_alive,
        server_alive_count_max,
        connect_timeout: seconds_duration(cli.connect_timeout.or(config.connect_timeout)),
        connection_attempts: cli.connection_attempts.or(config.connection_attempts),
        address_family: cli
            .address_family
            .or(config.address_family)
            .unwrap_or(super::super::Family::Any),
        log_level,
        known_hosts_files,
        strict_host_key: Some(
            cli.strict_host_key
                .clone()
                .or_else(|| config.strict_host_key.clone())
                .unwrap_or_else(|| "ask".to_owned()),
        ),
        source,
    })
}

fn join_command(command: &[std::ffi::OsString]) -> String {
    command
        .iter()
        .map(|argument| argument.to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ")
}

fn seconds_duration(seconds: Option<u64>) -> Option<std::time::Duration> {
    seconds
        .filter(|seconds| *seconds > 0)
        .map(std::time::Duration::from_secs)
}

fn default_identities(home: &Path) -> Vec<PathBuf> {
    [
        "id_rsa",
        "id_ecdsa",
        "id_ecdsa_sk",
        "id_ed25519",
        "id_ed25519_sk",
        "id_mldsa44_ed25519",
    ]
    .into_iter()
    .map(|name| home.join(".ssh").join(name))
    .collect()
}

fn default_known_hosts(home: &Path) -> Vec<PathBuf> {
    ["known_hosts", "known_hosts2"]
        .into_iter()
        .map(|name| home.join(".ssh").join(name))
        .collect()
}
