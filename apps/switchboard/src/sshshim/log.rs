//! Shim-local stderr logging. See `SSH_REPLACEMENT_SPEC.md` §3.3 and the
//! completion amendment §3.3.
//!
//! Logging is local: nothing is sent to the peer, stdout is never touched, and
//! messages are filtered against the effective `LogLevel`. Values that look
//! like credentials or environment assignments are redacted before they reach
//! stderr; call sites additionally never pass environment values, key
//! material, or passwords.

use std::fmt;

use super::{LogLevel, Plan, Role};

/// A level-filtered stderr sink. `Copy` so session helpers can hold one
/// without borrowing the plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Logger {
    level: LogLevel,
}

impl Logger {
    pub const fn new(level: LogLevel) -> Self {
        Self { level }
    }

    /// The effective level: `LogLevel` collapses OpenSSH's levels; without a
    /// directive OpenSSH prints errors and warnings, which is `Errors` here.
    pub fn for_plan(plan: &Plan) -> Self {
        Self::new(plan.host.log_level.unwrap_or(LogLevel::Errors))
    }

    pub const fn level(&self) -> LogLevel {
        self.level
    }

    /// `Quiet` disables everything. Otherwise a message is emitted when its
    /// level is at or below the configured one (`verbose` includes errors,
    /// `debug` includes verbose, and so on).
    pub fn enabled(&self, level: LogLevel) -> bool {
        self.level != LogLevel::Quiet && level <= self.level
    }

    /// Rendered line for a message, or `None` when filtered. Exposed for
    /// tests and for callers that need to route the same line elsewhere.
    pub fn line(&self, level: LogLevel, role: Role, message: &str) -> Option<String> {
        self.enabled(level)
            .then(|| format!("{}: {}", role.program(), redact(message)))
    }

    pub fn log(&self, level: LogLevel, role: Role, message: impl fmt::Display) {
        if self.enabled(level) {
            eprintln!("{}: {}", role.program(), redact(&message.to_string()));
        }
    }

    pub fn errors(&self, role: Role, message: impl fmt::Display) {
        self.log(LogLevel::Errors, role, message);
    }

    pub fn verbose(&self, role: Role, message: impl fmt::Display) {
        self.log(LogLevel::Verbose, role, message);
    }

    pub fn debug(&self, role: Role, message: impl fmt::Display) {
        self.log(LogLevel::Debug, role, message);
    }

    pub fn trace(&self, role: Role, message: impl fmt::Display) {
        self.log(LogLevel::Trace, role, message);
    }
}

/// Replace credential-looking values with `[redacted]`.
///
/// This is a safety net, not an invitation to log secrets: call sites only
/// pass already-safe diagnostics. It catches `name=value` and `name: value`
/// forms whose name is a credential (`password`, `token`, `identityfile`,
/// `*_key`, ...) and the argument of `SetEnv`/`SendEnv`/`env`.
pub fn redact(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            let start = index;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric()
                    || bytes[index] == b'_'
                    || bytes[index] == b'-')
            {
                index += 1;
            }
            let word = &input[start..index];
            let lower = word.to_ascii_lowercase();
            if sensitive(&lower) {
                let mut separator = index;
                while separator < bytes.len() && bytes[separator] == b' ' {
                    separator += 1;
                }
                if separator < bytes.len() && (bytes[separator] == b'=' || bytes[separator] == b':')
                {
                    output.push_str(&input[start..=separator]);
                    let mut value = separator + 1;
                    while value < bytes.len() && bytes[value] == b' ' {
                        value += 1;
                    }
                    output.push_str(&input[separator + 1..value]);
                    let end = value_end(bytes, value);
                    if end > value {
                        output.push_str("[redacted]");
                    }
                    index = placeholder_end(input, bytes, value, end);
                    continue;
                }
                if matches!(lower.as_str(), "env" | "setenv" | "sendenv") {
                    let mut value = index;
                    while value < bytes.len() && bytes[value] == b' ' {
                        value += 1;
                    }
                    output.push_str(&input[start..value]);
                    let end = value_end(bytes, value);
                    if end > value {
                        output.push_str("[redacted]");
                    }
                    index = placeholder_end(input, bytes, value, end);
                    continue;
                }
            }
            output.push_str(word);
            continue;
        }
        let character = input[index..]
            .chars()
            .next()
            .expect("index is on a character boundary");
        output.push(character);
        index += character.len_utf8();
    }
    output
}

fn sensitive(lower: &str) -> bool {
    matches!(
        lower,
        "password"
            | "passwd"
            | "passphrase"
            | "secret"
            | "token"
            | "key"
            | "privatekey"
            | "private-key"
            | "identityfile"
            | "setenv"
            | "sendenv"
            | "env"
    ) || lower.ends_with("_key")
        || lower.ends_with("password")
        || lower.ends_with("passphrase")
        || lower.ends_with("secret")
        || lower.ends_with("token")
}

/// Skip the closing bracket of an already-redacted placeholder so repeated
/// formatting does not accumulate delimiters.
fn placeholder_end(input: &str, bytes: &[u8], value: usize, end: usize) -> usize {
    if &input[value..end] == "[redacted" && bytes.get(end) == Some(&b']') {
        end + 1
    } else {
        end
    }
}

fn value_end(bytes: &[u8], mut index: usize) -> usize {
    while index < bytes.len()
        && !matches!(
            bytes[index],
            b' ' | b'\t' | b'\n' | b'\r' | b',' | b';' | b']' | b'}' | b')' | b'"' | b'\''
        )
    {
        index += 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    fn logger(level: LogLevel) -> Logger {
        Logger::new(level)
    }

    #[test]
    fn levels_filter_in_order() {
        let quiet = logger(LogLevel::Quiet);
        for level in [
            LogLevel::Quiet,
            LogLevel::Errors,
            LogLevel::Verbose,
            LogLevel::Debug,
            LogLevel::Trace,
        ] {
            assert!(quiet.line(level, Role::Ssh, "message").is_none());
        }

        let errors = logger(LogLevel::Errors);
        assert!(errors.enabled(LogLevel::Errors));
        assert!(!errors.enabled(LogLevel::Verbose));
        assert!(!errors.enabled(LogLevel::Debug));
        assert!(!errors.enabled(LogLevel::Trace));

        let verbose = logger(LogLevel::Verbose);
        assert!(verbose.enabled(LogLevel::Errors));
        assert!(verbose.enabled(LogLevel::Verbose));
        assert!(!verbose.enabled(LogLevel::Debug));
        assert!(!verbose.enabled(LogLevel::Trace));

        let debug = logger(LogLevel::Debug);
        assert!(debug.enabled(LogLevel::Verbose));
        assert!(debug.enabled(LogLevel::Debug));
        assert!(!debug.enabled(LogLevel::Trace));

        let trace = logger(LogLevel::Trace);
        assert!(trace.enabled(LogLevel::Trace));
        assert!(trace.enabled(LogLevel::Quiet));
    }

    #[test]
    fn stderr_lines_carry_the_role_prefix_and_report_only() {
        let logger = logger(LogLevel::Verbose);
        assert_eq!(
            logger.line(LogLevel::Errors, Role::Scp, "copy failed"),
            Some("scp: copy failed".to_owned())
        );
        assert_eq!(logger.line(LogLevel::Debug, Role::Ssh, "hidden"), None);
        assert_eq!(
            logger.line(LogLevel::Verbose, Role::Sftp, "connected"),
            Some("sftp: connected".to_owned())
        );
    }

    #[test]
    fn credential_values_are_redacted() {
        assert_eq!(
            redact("connect password=hunter2 to laptop"),
            "connect password=[redacted] to laptop"
        );
        assert_eq!(
            redact("IdentityFile=/home/aaron/.ssh/id_ed25519"),
            "IdentityFile=[redacted]"
        );
        assert_eq!(redact("setenv FOO=bar"), "setenv [redacted]");
        assert_eq!(
            redact("using SWITCHBOARD_SSH_KEY=/tmp/session.key"),
            "using SWITCHBOARD_SSH_KEY=[redacted]"
        );
        assert_eq!(
            redact("token: abc123, mode=quick"),
            "token: [redacted], mode=quick"
        );
        assert_eq!(redact("features 0x3"), "features 0x3");
    }

    #[test]
    fn redaction_is_idempotent() {
        let once = redact("password=secret token=one");
        assert_eq!(once, "password=[redacted] token=[redacted]");
        assert_eq!(redact(&once), once);
    }
}
