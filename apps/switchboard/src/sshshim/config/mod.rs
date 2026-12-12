//! `ssh_config` resolution. Lane A owns this module.
//!
//! Native resolution covers `Host`, `Include`, first-value-wins directives,
//! command-line precedence, and the tokens listed in the spec. Anything else
//! (`Match`, canonicalization, unsupported tokens or directives) is resolved
//! by `ssh -G`, because partial emulation would be worse than delegating.
//! `~/.ssh` is only ever read.

mod oracle;
mod parser;

#[cfg(test)]
mod tests;

/// True when an `-o` keyword is not understood natively and the invocation
/// must delegate as unknown.
pub(crate) fn option_delegates(key: &str) -> bool {
    !parser::cli_key_supported(key)
}

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use parking_lot::Mutex;

use super::{ConfigSource, EffectiveHost, ParsedInvocation, PlanError};

/// Process inputs that affect resolution but are not part of the invocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigEnvironment {
    pub home: PathBuf,
    pub user: String,
}

impl ConfigEnvironment {
    pub fn new(home: impl Into<PathBuf>, user: impl Into<String>) -> Self {
        Self {
            home: home.into(),
            user: user.into(),
        }
    }

    pub fn from_process() -> Self {
        let home = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_default();
        let user = std::env::var("USER")
            .or_else(|_| std::env::var("USERNAME"))
            .unwrap_or_else(|_| "unknown".to_owned());
        Self { home, user }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CacheKey {
    role: u8,
    destination: Option<String>,
    config: Option<PathBuf>,
    metadata: Option<(u128, u64)>,
    options: Vec<(String, Option<String>)>,
    tty: u8,
    no_command: bool,
    remote_command: Vec<String>,
    forwards: Vec<String>,
    dynamic_forwards: Vec<String>,
    transfer_user: Option<String>,
    log_level: u8,
    home: PathBuf,
    user: String,
    oracle: Option<PathBuf>,
}

/// Non-host facts discovered while resolving configuration. An unknown
/// directive is never dropped: it makes the invocation delegate.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub unknown_directives: Vec<String>,
    pub password_authentication: Option<bool>,
    pub kbd_interactive: Option<bool>,
    pub challenge_response: Option<bool>,
    pub forward_agent: Option<bool>,
    pub forward_x11: Option<bool>,
    pub forward_x11_trusted: Option<bool>,
    pub control_master: Option<bool>,
}

impl Report {
    /// True only for directives this build cannot resolve natively. Fact
    /// fields are ordinary configured behavior, not delegation.
    pub fn is_empty(&self) -> bool {
        self.unknown_directives.is_empty()
    }

    fn set_facts(&mut self, config: &parser::Values, cli: &parser::Values) {
        self.password_authentication = cli
            .password_authentication
            .or(config.password_authentication);
        self.kbd_interactive = cli.kbd_interactive.or(config.kbd_interactive);
        self.challenge_response = cli.challenge_response.or(config.challenge_response);
        self.forward_agent = cli.forward_agent.or(config.forward_agent);
        self.forward_x11 = cli.forward_x11.or(config.forward_x11);
        self.forward_x11_trusted = cli.forward_x11_trusted.or(config.forward_x11_trusted);
        self.control_master = cli.control_master.or(config.control_master);
    }
}

#[derive(Clone)]
struct Cached {
    host: EffectiveHost,
    report: Report,
}

static CACHE: LazyLock<Mutex<HashMap<CacheKey, Cached>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn cache() -> &'static Mutex<HashMap<CacheKey, Cached>> {
    &CACHE
}

/// Drop process-lifetime resolutions. Tests use this after rewriting a config.
pub fn clear_cache() {
    cache().lock().clear();
}

enum OracleSource<'a> {
    Discover,
    Path(&'a Path),
}

/// Resolve the effective host for `parsed.destination`, applying CLI
/// overrides, `Include`, first-match `Host`, and the `ssh -G` oracle.
pub fn load(parsed: &ParsedInvocation) -> Result<EffectiveHost, PlanError> {
    load_report(parsed).map(|(host, _)| host)
}

/// Resolve the effective host together with non-host observations.
pub fn load_report(parsed: &ParsedInvocation) -> Result<(EffectiveHost, Report), PlanError> {
    resolve(
        parsed,
        &ConfigEnvironment::from_process(),
        OracleSource::Discover,
    )
}

/// Resolve with caller-supplied environment and oracle executable. Tests use
/// this to keep `~/.ssh` and the real OpenSSH client out of the way.
pub fn load_with(
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
    ssh: &Path,
) -> Result<EffectiveHost, PlanError> {
    load_report_with(parsed, env, ssh).map(|(host, _)| host)
}

pub fn load_report_with(
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
    ssh: &Path,
) -> Result<(EffectiveHost, Report), PlanError> {
    resolve(parsed, env, OracleSource::Path(ssh))
}

fn resolve(
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
    oracle_source: OracleSource<'_>,
) -> Result<(EffectiveHost, Report), PlanError> {
    let Some(destination) = &parsed.destination else {
        return Ok((EffectiveHost::empty(""), Report::default()));
    };
    if destination.is_empty() {
        return Ok((EffectiveHost::empty(""), Report::default()));
    }
    let (alias, _) = parser::destination_parts(parsed);
    let config = config_path(parsed, env)?;
    let key = CacheKey {
        role: match parsed.role {
            super::Role::Ssh => 0,
            super::Role::Scp => 1,
            super::Role::Sftp => 2,
        },
        destination: Some(destination.clone()),
        config: config.as_ref().map(|config| config.path.clone()),
        metadata: config.as_ref().and_then(|config| metadata(&config.path)),
        options: parsed.options.clone(),
        tty: match parsed.tty {
            super::TtyMode::Auto => 0,
            super::TtyMode::Force => 1,
            super::TtyMode::Never => 2,
        },
        no_command: parsed.no_command,
        remote_command: parsed
            .remote_command
            .iter()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect(),
        forwards: parsed
            .forwards
            .iter()
            .map(|forward| format!("{forward:?}"))
            .collect(),
        dynamic_forwards: parsed
            .dynamic_forwards
            .iter()
            .map(|forward| format!("{forward:?}"))
            .collect(),
        log_level: match super::argv::log_level_flag(parsed) {
            None => 0,
            Some(None) => 1,
            Some(Some(super::LogLevel::Quiet)) => 2,
            Some(Some(super::LogLevel::Errors)) => 3,
            Some(Some(super::LogLevel::Verbose)) => 4,
            Some(Some(super::LogLevel::Debug)) => 5,
            Some(Some(super::LogLevel::Trace)) => 6,
        },
        transfer_user: parsed.transfer.as_ref().and_then(|transfer| {
            transfer
                .operands
                .iter()
                .find(|operand| operand.host.as_deref() == Some(destination.as_str()))
                .and_then(|operand| operand.user.clone())
        }),
        home: env.home.clone(),
        user: env.user.clone(),
        oracle: match &oracle_source {
            OracleSource::Discover => None,
            OracleSource::Path(path) => Some((*path).to_path_buf()),
        },
    };
    if let Some(cached) = cache().lock().get(&key) {
        return Ok((cached.host.clone(), cached.report.clone()));
    }
    let (host, report) = resolve_uncached(parsed, env, oracle_source, alias, config.as_ref())?;
    cache().lock().insert(
        key,
        Cached {
            host: host.clone(),
            report: report.clone(),
        },
    );
    Ok((host, report))
}

struct ConfigPath {
    path: PathBuf,
    /// The file handed to the oracle (`/dev/null` covers the no-config case).
    oracle_path: PathBuf,
}

fn config_path(
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
) -> Result<Option<ConfigPath>, PlanError> {
    if let Some(path) = &parsed.config_file {
        let text = path.to_string_lossy();
        if text.is_empty() || text.eq_ignore_ascii_case("none") {
            return Ok(None);
        }
        let path = expand_config_path(path, env);
        if !path.is_file() {
            return Err(PlanError::Other(format!(
                "cannot open user config file {}",
                path.display()
            )));
        }
        Ok(Some(ConfigPath {
            oracle_path: path.clone(),
            path,
        }))
    } else {
        let path = env.home.join(".ssh").join("config");
        let oracle_path = if path.is_file() {
            path.clone()
        } else {
            null_device()
        };
        Ok(Some(ConfigPath { path, oracle_path }))
    }
}

fn expand_config_path(path: &Path, env: &ConfigEnvironment) -> PathBuf {
    let text = path.to_string_lossy();
    if text == "~" {
        return env.home.clone();
    }
    if let Some(rest) = text.strip_prefix("~/") {
        return env.home.join(rest);
    }
    path.to_path_buf()
}

fn null_device() -> PathBuf {
    if cfg!(windows) {
        PathBuf::from("NUL")
    } else {
        PathBuf::from("/dev/null")
    }
}

fn metadata(path: &Path) -> Option<(u128, u64)> {
    let metadata = std::fs::metadata(path).ok()?;
    let modified = metadata.modified().ok()?;
    let stamp = modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some((stamp, metadata.len()))
}

fn resolve_uncached(
    parsed: &ParsedInvocation,
    env: &ConfigEnvironment,
    oracle_source: OracleSource<'_>,
    alias: String,
    config: Option<&ConfigPath>,
) -> Result<(EffectiveHost, Report), PlanError> {
    let (cli, cli_needs_oracle) = parser::values_from_cli(parsed)?;
    let mut native_needs_oracle = cli_needs_oracle;
    let mut config_values = parser::Values::default();
    let mut report = Report::default();
    if let Some(config) = config {
        let parsed_config = parser::Parser::new(env, &alias).run(&config.path)?;
        report.unknown_directives = parsed_config.unknown_directives;
        if parsed_config.needs_oracle {
            native_needs_oracle = true;
        } else {
            config_values = parsed_config.values;
        }
    }
    if !native_needs_oracle {
        match parser::merge(&config_values, &cli, parsed, env, ConfigSource::Parsed) {
            Ok(host) => {
                report.set_facts(&config_values, &cli);
                return Ok((host, report));
            }
            Err(parser::FinishError::Oracle) => {}
            Err(parser::FinishError::Fatal(error)) => return Err(error),
        }
    }
    let ssh = match oracle_source {
        OracleSource::Discover => super::openssh::discover()?,
        OracleSource::Path(path) => path.to_path_buf(),
    };
    let oracle_config = config
        .map(|config| config.oracle_path.clone())
        .unwrap_or_else(null_device);
    let values = oracle::dump(&ssh, parsed, &oracle_config)?;
    match parser::merge(
        &values,
        &parser::Values::default(),
        parsed,
        env,
        ConfigSource::Oracle,
    ) {
        Ok(host) => {
            report.set_facts(&values, &parser::Values::default());
            Ok((host, report))
        }
        Err(parser::FinishError::Oracle) => Err(PlanError::Oracle(
            "oracle output contains an unresolvable value".to_owned(),
        )),
        Err(parser::FinishError::Fatal(error)) => Err(error),
    }
}
