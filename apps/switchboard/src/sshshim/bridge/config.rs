//! Peer bridge configuration: `sshd` discovery, the generated per-session
//! config, and invocation shape.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use super::wire::MAX_ACCOUNTS;

/// Peer-side bridge configuration. `accounts` is the peer's served-account
/// list, advertised authoritatively only through `INFO_ALPN`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerConfig {
    pub state: PathBuf,
    pub accounts: Vec<String>,
    /// Discovered `sshd`; `None` makes the bridge statically unavailable.
    pub sshd: Option<PathBuf>,
    pub sshd_version: String,
}

impl PeerConfig {
    pub fn new(state: PathBuf, accounts: Vec<String>, sshd: Option<PathBuf>) -> Self {
        // `sshd` has no portable non-interactive version query in inetd mode;
        // the discovery layer reports "OpenSSH" and deployments may override.
        Self::with_version(state, accounts, sshd, "OpenSSH")
    }

    /// Construct with an explicit version string, avoiding a process probe in
    /// unit tests and in callers that already know the peer's `sshd`.
    pub fn with_version(
        state: PathBuf,
        accounts: Vec<String>,
        sshd: Option<PathBuf>,
        sshd_version: impl Into<String>,
    ) -> Self {
        Self {
            state,
            accounts: normalize_accounts(accounts),
            sshd,
            sshd_version: sshd_version.into(),
        }
    }

    pub fn available(&self) -> bool {
        self.sshd.is_some() && !self.accounts.is_empty() && self.accounts.len() <= MAX_ACCOUNTS
    }

    pub fn serves(&self, user: Option<&str>) -> bool {
        match user {
            Some(user) => self.accounts.iter().any(|account| account == user),
            None => !self.accounts.is_empty(),
        }
    }
}

/// Peer bridge configuration from the deployment switch. The bridge ships
/// dark: `SWITCHBOARD_SSH_BRIDGE` must be set to a value other than `0`, and
/// the host must pass `sshd`/account discovery.
#[cfg(not(test))]
pub fn from_environment(state: &Path) -> Option<PeerConfig> {
    let enabled = std::env::var_os("SWITCHBOARD_SSH_BRIDGE")
        .is_some_and(|value| !value.is_empty() && value != "0");
    if !enabled {
        return None;
    }
    Some(PeerConfig::new(
        state.to_path_buf(),
        local_accounts(),
        discover_sshd(),
    ))
}

fn normalize_accounts(accounts: Vec<String>) -> Vec<String> {
    let mut accounts = accounts;
    accounts.retain(|account| {
        !account.is_empty()
            && !account
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte == b'@' || byte == b',')
    });
    accounts.sort();
    accounts.dedup();
    accounts
}

/// Environment-provided login account for this process. Peer deployments pass
/// their explicit served-account list; this is the conservative default.
#[cfg(not(test))]
pub fn local_accounts() -> Vec<String> {
    let mut accounts = Vec::new();
    for key in ["USER", "LOGNAME"] {
        if let Some(value) = std::env::var_os(key) {
            let value = value.to_string_lossy().trim().to_owned();
            if !value.is_empty() {
                accounts.push(value);
            }
        }
    }
    normalize_accounts(accounts)
}

/// `sshd` discovery: explicit environment override, the platform default,
/// then the bundled server. No PATH search and no listener.
pub fn discover_sshd() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("SWITCHBOARD_SSHD") {
        let path = PathBuf::from(path);
        return path.is_file().then_some(path);
    }
    #[cfg(unix)]
    {
        let system = PathBuf::from("/usr/sbin/sshd");
        if system.is_file() {
            return Some(system);
        }
    }
    crate::sshshim::openssh::bundled_sshd(&std::env::current_exe().ok()?)
}

/// Quote one path for `sshd_config`. OpenSSH accepts double-quoted values and
/// backslash escapes; plain paths (the common case) stay unquoted.
pub fn quote_config_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let needs_quotes = text.is_empty()
        || text
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte == b'"' || byte == b'\\');
    if !needs_quotes {
        return text.into_owned();
    }
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('"');
    for character in text.chars() {
        if matches!(character, '"' | '\\') {
            quoted.push('\\');
        }
        quoted.push(character);
    }
    quoted.push('"');
    quoted
}

/// The §7 generated config, exactly once per session, plus one deliberate
/// deviation: `Subsystem sftp internal-sftp`. `-f` replaces the system config,
/// so without a subsystem bridged `sftp` and SFTP-mode `scp` fail; the
/// built-in subsystem needs no external `sftp-server` path.
/// `AuthorizedKeysFile` is absolute, so it never depends on the target
/// account's home directory and stays `0600` under state. No
/// `Port`/`ListenAddress`: `sshd -i` uses stdio.
pub fn render_sshd_config(host_key: &Path, authorized_keys: &Path, accounts: &[String]) -> String {
    let mut config = String::new();
    config.push_str(&format!("HostKey {}\n", quote_config_path(host_key)));
    config.push_str(&format!(
        "AuthorizedKeysFile {}\n",
        quote_config_path(authorized_keys)
    ));
    config.push_str("PasswordAuthentication no\n");
    config.push_str("KbdInteractiveAuthentication no\n");
    config.push_str("PubkeyAuthentication yes\n");
    config.push_str("PermitRootLogin no\n");
    config.push_str("UsePAM no\n");
    config.push_str("PidFile none\n");
    if !accounts.is_empty() {
        config.push_str("AllowUsers");
        for account in accounts {
            config.push(' ');
            config.push_str(account);
        }
        config.push('\n');
    }
    config.push_str("AllowTcpForwarding yes\n");
    config.push_str("AllowAgentForwarding yes\n");
    config.push_str("X11Forwarding yes\n");
    config.push_str("Subsystem sftp internal-sftp\n");
    config
}

/// `sshd -i -e -f <config>`: inetd mode, diagnostics on stderr, no listener.
pub fn sshd_command(sshd: &Path, config: &Path) -> (PathBuf, Vec<OsString>) {
    let mut args = vec![
        OsString::from("-i"),
        OsString::from("-e"),
        OsString::from("-f"),
        config.as_os_str().to_os_string(),
    ];
    // Split sshd builds default to absolute paths on the build host. Resolve
    // only bundled helpers after relocation; older daemons reject unknown -o's.
    if sshd.is_absolute() && sshd.ends_with("libexec/openssh/sshd") {
        for (name, option) in [
            ("sshd-session", "SshdSessionPath"),
            ("sshd-auth", "SshdAuthPath"),
        ] {
            let helper = sshd.with_file_name(name);
            if helper.is_file() {
                args.push(OsString::from("-o"));
                args.push(format!("{option}={}", quote_config_path(&helper)).into());
            }
        }
    }
    (sshd.to_path_buf(), args)
}

#[cfg(all(test, unix))]
#[test]
fn relocated_daemon_uses_only_its_bundled_split_helpers() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("portable bundle/libexec/openssh");
    std::fs::create_dir_all(&dir).unwrap();
    let daemon = dir.join("sshd");
    let args = || sshd_command(&daemon, Path::new("config")).1;
    let mut expected = args();
    assert!(!expected.iter().any(|arg| arg == "-o"));
    for (name, option) in [
        ("sshd-session", "SshdSessionPath"),
        ("sshd-auth", "SshdAuthPath"),
    ] {
        let path = dir.join(name);
        std::fs::write(&path, b"helper").unwrap();
        expected.push("-o".into());
        expected.push(format!("{option}=\"{}\"", path.display()).into());
        assert_eq!(args(), expected);
    }
}
