//! OpenSSH client discovery and the §7 bridge version floor.
//!
//! Order: env override, PATH skipping the shim directory, platform defaults,
//! bundled client, then hard failure. Discovery returns the chosen executable;
//! the caller execs it with the original invocation.
//!
//! [`bridge_support`] probes the discovered client with `ssh -V`, caches the
//! answer per executable path + mtime + size, and falls back to a bundled
//! client at or above 7.3. It is an explicit preflight call, not a startup or
//! planning side effect: native sessions never probe, and a key-shaped
//! destination whose plan selects native never starts a client. Tier 2 is
//! disabled on Windows until `sshd -i` is qualified; native and direct tiers
//! remain available.

#[cfg(not(test))]
use std::collections::HashMap;
use std::ffi::OsStr;
use std::fmt;
use std::path::{Path, PathBuf};
#[cfg(not(test))]
use std::sync::{LazyLock, Mutex};
#[cfg(not(test))]
use std::time::SystemTime;

use super::{PlanError, Role};

/// Environment override for the delegated OpenSSH client. Either an executable
/// path or a directory containing the role programs (`ssh`, `scp`, `sftp`).
pub const OPENSSH_ENV: &str = "SWITCHBOARD_SSH_OPENSSH";

/// Oldest OpenSSH client that can carry the bridge proxy invocation.
pub const MIN_BRIDGE_VERSION: OpenSshVersion = OpenSshVersion { major: 7, minor: 3 };

/// `sshd -i` has not passed the Windows qualification matrix. Until it does,
/// tier 2 is disabled on Windows; native and direct tiers remain available.
/// See `SSH_REPLACEMENT_SPEC.md` §7 and §10.
pub const WINDOWS_BRIDGE_QUALIFIED: bool = false;

/// A parsed OpenSSH version. Patch releases and vendor suffixes are irrelevant
/// to the bridge floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OpenSshVersion {
    pub major: u16,
    pub minor: u16,
}

impl OpenSshVersion {
    /// Parse `major.minor` from an `ssh -V` banner. Handles the common forms:
    ///
    /// * `OpenSSH_9.6p1 Ubuntu-3ubuntu13.5, OpenSSL 3.0.13`
    /// * `OpenSSH_7.2p2, OpenSSL 1.0.2g`
    /// * `OpenSSH_for_Windows_8.6p1, LibreSSL 3.4.3`
    /// * `SSH-2.0-OpenSSH_9.9`
    /// * `OpenSSH_6.6.1p1`
    ///
    /// Anything that does not carry `OpenSSH` followed by a dotted
    /// `major.minor` is unparsable.
    pub fn parse(banner: &str) -> Option<Self> {
        let mut offset = 0;
        while let Some(index) = banner[offset..].find("OpenSSH") {
            let start = offset + index + "OpenSSH".len();
            if let Some(version) = parse_after_prefix(&banner[start..]) {
                return Some(version);
            }
            offset = start;
        }
        None
    }

    pub const fn supports_bridge(self) -> bool {
        self.major > MIN_BRIDGE_VERSION.major
            || (self.major == MIN_BRIDGE_VERSION.major && self.minor >= MIN_BRIDGE_VERSION.minor)
    }
}

impl fmt::Display for OpenSshVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.major, self.minor)
    }
}

fn parse_after_prefix(text: &str) -> Option<OpenSshVersion> {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() && !bytes[index].is_ascii_digit() {
        index += 1;
    }
    let major = parse_component(bytes, &mut index)?;
    if index >= bytes.len() || bytes[index] != b'.' {
        return None;
    }
    index += 1;
    let minor = parse_component(bytes, &mut index)?;
    Some(OpenSshVersion {
        major: u16::try_from(major).ok()?,
        minor: u16::try_from(minor).ok()?,
    })
}

fn parse_component(bytes: &[u8], index: &mut usize) -> Option<u32> {
    let start = *index;
    let mut value: u32 = 0;
    while *index < bytes.len() && bytes[*index].is_ascii_digit() {
        value = value
            .checked_mul(10)?
            .checked_add(u32::from(bytes[*index] - b'0'))?;
        *index += 1;
    }
    (*index > start).then_some(value)
}

/// Result of one cached `ssh -V` probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    #[cfg(not(test))]
    Version(OpenSshVersion),
    Unparsable,
}

impl Probe {
    #[cfg(test)]
    pub const fn supports_bridge(self) -> bool {
        match self {
            #[cfg(not(test))]
            Self::Version(version) => version.supports_bridge(),
            Self::Unparsable => false,
        }
    }
}

/// Why tier 2 is unavailable even though discovery may have found a client.
#[cfg(not(test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BridgeUnavailable {
    /// `sshd -i` is not qualified on this platform (Windows).
    Platform,
    /// No client exists on the discovery path.
    NoClient,
    /// The best client is older than [`MIN_BRIDGE_VERSION`].
    TooOld(OpenSshVersion),
    /// The best client's version banner could not be parsed.
    Unparsable,
}

#[cfg(not(test))]
impl BridgeUnavailable {
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Platform => "bridge disabled on this platform",
            Self::NoClient => "no OpenSSH client",
            Self::TooOld(_) => "OpenSSH client older than 7.3",
            Self::Unparsable => "OpenSSH version unparsable",
        }
    }
}

/// The §7 bridge decision. `Ready` names the exact executable the bridged
/// invocation must use; the bundled client wins when the system client is too
/// old or unparsable.
#[cfg(not(test))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeSupport {
    Ready {
        /// Role executable to invoke for tier 2.
        client: PathBuf,
        /// Version reported by the matching `ssh -V`.
        version: OpenSshVersion,
        /// `true` when `client` came from the bundled directory.
        bundled: bool,
    },
    Unavailable(BridgeUnavailable),
}

#[cfg(not(test))]
impl BridgeSupport {
    #[cfg(test)]
    pub fn client(&self) -> Option<&Path> {
        match self {
            Self::Ready { client, .. } => Some(client),
            Self::Unavailable(_) => None,
        }
    }

    #[cfg(test)]
    pub const fn version(&self) -> Option<OpenSshVersion> {
        match self {
            Self::Ready { version, .. } => Some(*version),
            Self::Unavailable(_) => None,
        }
    }

    #[cfg(test)]
    pub const fn is_usable(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    #[cfg(test)]
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::Ready { .. } => "usable",
            Self::Unavailable(reason) => reason.reason(),
        }
    }
}

/// The platform gate for tier 2. `BridgePlatform::CURRENT` is what production
/// uses; tests pass `Windows` on any host to exercise the qualification gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BridgePlatform {
    Unix,
    Windows,
}

impl BridgePlatform {
    pub const CURRENT: Self = if cfg!(windows) {
        Self::Windows
    } else {
        Self::Unix
    };

    pub const fn bridge_allowed(self) -> bool {
        match self {
            Self::Unix => true,
            Self::Windows => WINDOWS_BRIDGE_QUALIFIED,
        }
    }
}

/// Current platform's bridge gate without constructing a probe.
pub const fn bridge_platform_supported() -> bool {
    BridgePlatform::CURRENT.bridge_allowed()
}

/// Probe `path -V`, caching the answer by executable path, mtime, and size.
///
/// The cache is process-wide. A changed executable is probed again. Failed
/// spawns are cached as unparsable; a missing file is not cached.
#[cfg(not(test))]
pub fn probe(path: &Path) -> Probe {
    let metadata = std::fs::metadata(path).ok();
    let modified = metadata
        .as_ref()
        .and_then(|metadata| metadata.modified().ok());
    let size = metadata.as_ref().map_or(0, |metadata| metadata.len());
    {
        let cache = CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
        if let Some(entry) = cache.get(path)
            && entry.modified == modified
            && entry.size == size
        {
            return entry.probe;
        }
    }
    let result = run_probe(path);
    if metadata.is_some() {
        let mut cache = CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
        cache.insert(
            path.to_path_buf(),
            CachedProbe {
                modified,
                size,
                probe: result,
            },
        );
    }
    result
}

#[cfg(not(test))]
fn run_probe(path: &Path) -> Probe {
    // Process creation stays behind the workspace substrate boundary.
    let output = match swactor_process::command_output_args(path, ["-V"]) {
        Ok(output) => output,
        Err(_) => return Probe::Unparsable,
    };
    parse_probe_output(&output.stderr)
        .or_else(|| parse_probe_output(&output.stdout))
        .unwrap_or(Probe::Unparsable)
}

#[cfg(not(test))]
fn parse_probe_output(output: &[u8]) -> Option<Probe> {
    let text = std::str::from_utf8(output).ok()?;
    OpenSshVersion::parse(text).map(Probe::Version)
}

#[cfg(not(test))]
#[derive(Clone, Copy)]
struct CachedProbe {
    modified: Option<SystemTime>,
    size: u64,
    probe: Probe,
}

#[cfg(not(test))]
static CACHE: LazyLock<Mutex<HashMap<PathBuf, CachedProbe>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Discover the `ssh` client. Tier 3 and the config oracle both use this.
pub fn discover() -> Result<PathBuf, PlanError> {
    discover_for(Role::Ssh)
}

pub fn discover_for(role: Role) -> Result<PathBuf, PlanError> {
    let environment = Environment::capture(role)?;
    find(&environment.search(role))
}

/// Environment inputs captured once for discovery and the bridge probe.
struct Environment {
    current_exe: PathBuf,
    override_value: Option<std::ffi::OsString>,
    path: Option<std::ffi::OsString>,
    defaults: Vec<PathBuf>,
    bundled_dir: PathBuf,
}

impl Environment {
    fn capture(role: Role) -> Result<Self, PlanError> {
        let current_exe = std::env::current_exe().map_err(|_| PlanError::MissingOpenSsh)?;
        let bundled_dir = bundled_dir(&current_exe);
        Ok(Self {
            current_exe,
            override_value: std::env::var_os(OPENSSH_ENV),
            path: std::env::var_os("PATH"),
            defaults: platform_defaults(role),
            bundled_dir,
        })
    }

    fn search(&self, role: Role) -> Search<'_> {
        Search {
            role,
            override_value: self.override_value.as_deref(),
            path: self.path.as_deref(),
            current_exe: &self.current_exe,
            defaults: &self.defaults,
            bundled_dir: &self.bundled_dir,
        }
    }
}

/// One search, with every external input explicit so tests never mutate the
/// process environment.
pub struct Search<'a> {
    pub role: Role,
    pub override_value: Option<&'a OsStr>,
    pub path: Option<&'a OsStr>,
    pub current_exe: &'a Path,
    pub defaults: &'a [PathBuf],
    pub bundled_dir: &'a Path,
}

pub fn find(search: &Search<'_>) -> Result<PathBuf, PlanError> {
    find_client(search).map(|found| found.path)
}

/// Which search step supplied the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientOrigin {
    Override,
    Path,
    Default,
    Bundled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FoundClient {
    path: PathBuf,
    origin: ClientOrigin,
}

fn find_client(search: &Search<'_>) -> Result<FoundClient, PlanError> {
    if let Some(value) = search.override_value.filter(|value| !value.is_empty()) {
        let value = Path::new(value);
        let candidate = if value.is_dir() {
            value.join(binary_name(search.role))
        } else {
            value.to_path_buf()
        };
        if is_self_in(&candidate, search.current_exe) {
            return Err(PlanError::Recursion);
        }
        if candidate.is_file() {
            return Ok(FoundClient {
                path: candidate,
                origin: ClientOrigin::Override,
            });
        }
        // An explicit override that does not resolve is a hard failure, never a
        // quiet fall-through to a different client.
        return Err(PlanError::MissingOpenSsh);
    }

    if let Some(path) = search.path {
        let shim_dir = search.current_exe.parent();
        for directory in std::env::split_paths(path) {
            if shim_dir.is_some_and(|shim_dir| paths_equal(&directory, shim_dir)) {
                continue;
            }
            for name in candidate_names(search.role) {
                let candidate = directory.join(name);
                if candidate.is_file() && !is_self_in(&candidate, search.current_exe) {
                    return Ok(FoundClient {
                        path: candidate,
                        origin: ClientOrigin::Path,
                    });
                }
            }
        }
    }

    for candidate in search.defaults {
        if candidate.is_file() && !is_self_in(candidate, search.current_exe) {
            return Ok(FoundClient {
                path: candidate.clone(),
                origin: ClientOrigin::Default,
            });
        }
    }

    for name in candidate_names(search.role) {
        let candidate = search.bundled_dir.join(name);
        if candidate.is_file() && !is_self_in(&candidate, search.current_exe) {
            return Ok(FoundClient {
                path: candidate,
                origin: ClientOrigin::Bundled,
            });
        }
    }

    Err(PlanError::MissingOpenSsh)
}

/// Resolve the §7 bridge decision for this process under
/// [`BridgePlatform::CURRENT`].
///
/// The parent must call this only after planning has established that a
/// delegated client is required. Native sessions and key-shaped destinations
/// that cannot use a client never reach the probe.
#[cfg(not(test))]
pub fn bridge_support_current(role: Role) -> Result<BridgeSupport, PlanError> {
    let environment = Environment::capture(role)?;
    bridge_support(&environment.search(role))
}

/// The exact role executable a tier-2 invocation must use. The bundled client
/// may win over the discovered one; callers must not fall back to
/// [`discover_for`] after this returns.
#[cfg(not(test))]
pub fn bridge_client(role: Role) -> Result<PathBuf, PlanError> {
    match bridge_support_current(role)? {
        BridgeSupport::Ready { client, .. } => Ok(client),
        BridgeSupport::Unavailable(reason) => Err(PlanError::Other(format!(
            "bridge unavailable: {}",
            reason.reason()
        ))),
    }
}

/// Resolve the §7 bridge decision for one explicit search. Callers that do not
/// already have a [`Search`] should use [`bridge_support_current`].
///
/// An explicitly invalid [`OPENSSH_ENV`] override is a hard failure (never a
/// bundled fallback). A missing client with no override is simply unavailable.
#[cfg(not(test))]
pub fn bridge_support(search: &Search<'_>) -> Result<BridgeSupport, PlanError> {
    bridge_support_on(search, BridgePlatform::CURRENT)
}

/// Same decision with an explicit platform gate. Tests pass
/// [`BridgePlatform::Windows`] to exercise the Windows qualification gate on
/// any host.
#[cfg(not(test))]
pub fn bridge_support_on(
    search: &Search<'_>,
    platform: BridgePlatform,
) -> Result<BridgeSupport, PlanError> {
    if !platform.bridge_allowed() {
        return Ok(BridgeSupport::Unavailable(BridgeUnavailable::Platform));
    }
    let has_override = search.override_value.is_some_and(|value| !value.is_empty());
    let found = match find_client(search) {
        Ok(found) => found,
        Err(PlanError::MissingOpenSsh) if !has_override => {
            return Ok(BridgeSupport::Unavailable(BridgeUnavailable::NoClient));
        }
        Err(error) => return Err(error),
    };
    let system = found.origin != ClientOrigin::Bundled;
    match support_for(search, &found.path, !system) {
        Ok(support) => Ok(support),
        Err(failure) if system => {
            let Some(bundled) = bundled_client(search, &found.path) else {
                return Ok(BridgeSupport::Unavailable(failure));
            };
            match support_for(search, &bundled, true) {
                Ok(support) => Ok(support),
                // The system client is the primary choice; report its floor.
                Err(_) => Ok(BridgeSupport::Unavailable(failure)),
            }
        }
        Err(failure) => Ok(BridgeSupport::Unavailable(failure)),
    }
}

#[cfg(not(test))]
fn support_for(
    search: &Search<'_>,
    client: &Path,
    bundled: bool,
) -> Result<BridgeSupport, BridgeUnavailable> {
    match probe_for_client(search, client) {
        Probe::Version(version) if version.supports_bridge() => Ok(BridgeSupport::Ready {
            client: client.to_path_buf(),
            version,
            bundled,
        }),
        Probe::Version(version) => Err(BridgeUnavailable::TooOld(version)),
        Probe::Unparsable => Err(BridgeUnavailable::Unparsable),
    }
}

/// The probe is `ssh -V` even for `scp`/`sftp`, so use the `ssh` beside the
/// discovered role executable. An `ssh` executable is probed directly.
#[cfg(not(test))]
fn probe_for_client(search: &Search<'_>, client: &Path) -> Probe {
    if search.role == Role::Ssh {
        return probe(client);
    }
    let sibling = client.with_file_name(binary_name(Role::Ssh));
    if sibling != client && sibling.is_file() && !is_self_in(&sibling, search.current_exe) {
        probe(&sibling)
    } else {
        probe(client)
    }
}

/// A usable bundled client, excluding the one discovery already selected.
#[cfg(not(test))]
fn bundled_client(search: &Search<'_>, found: &Path) -> Option<PathBuf> {
    for name in candidate_names(search.role) {
        let candidate = search.bundled_dir.join(name);
        if !candidate.is_file()
            || is_self_in(&candidate, search.current_exe)
            || paths_equal(&candidate, found)
        {
            continue;
        }
        return Some(candidate);
    }
    None
}

/// Refuse to exec ourselves. Used by discovery and by the exec recursion guard.
pub fn is_self_path(path: &Path) -> bool {
    match std::env::current_exe() {
        Ok(current_exe) => is_self_in(path, &current_exe),
        Err(_) => false,
    }
}

fn is_self_in(path: &Path, current_exe: &Path) -> bool {
    if path == current_exe {
        return true;
    }
    let (Ok(candidate), Ok(current)) = (path.metadata(), current_exe.metadata()) else {
        return false;
    };
    if !candidate.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let same = |other: &std::fs::Metadata| {
            candidate.dev() == other.dev() && candidate.ino() == other.ino()
        };
        // A system symlink can lead to another installation's role hardlink,
        // even when that installation is a different build.
        if same(&current)
            || path
                .canonicalize()
                .and_then(|role| role.with_file_name("switchboard").metadata())
                .is_ok_and(|binary| same(&binary))
        {
            return true;
        }
    }
    // Standalone copies have neither a common inode nor a sibling binary.
    candidate.len() == current.len() && identical_programs(path, current_exe).unwrap_or(false)
}

fn identical_programs(left: &Path, right: &Path) -> std::io::Result<bool> {
    use std::io::Read;

    let mut left = std::fs::File::open(left)?;
    let mut right = std::fs::File::open(right)?;
    let (mut a, mut b) = ([0; 8192], [0; 8192]);
    loop {
        let n = left.read(&mut a)?;
        if n == 0 {
            return Ok(right.read(&mut b)? == 0);
        }
        right.read_exact(&mut b[..n])?;
        if a[..n] != b[..n] {
            return Ok(false);
        }
    }
}

fn paths_equal(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

fn binary_name(role: Role) -> String {
    #[cfg(windows)]
    {
        format!("{}.exe", role.program())
    }
    #[cfg(not(windows))]
    {
        role.program().to_owned()
    }
}

fn candidate_names(role: Role) -> Vec<String> {
    #[cfg(windows)]
    {
        vec![format!("{}.exe", role.program()), role.program().to_owned()]
    }
    #[cfg(not(windows))]
    {
        vec![role.program().to_owned()]
    }
}

/// `bin/switchboard` with `../libexec/openssh/` beside `bin/`.
pub fn bundled_dir(current_exe: &Path) -> PathBuf {
    let parent = current_exe.parent().unwrap_or_else(|| Path::new("."));
    parent
        .parent()
        .unwrap_or(parent)
        .join("libexec")
        .join("openssh")
}

/// The server shares the client bundle, not the shim's `bin` directory.
pub fn bundled_sshd(current_exe: &Path) -> Option<PathBuf> {
    let path = bundled_dir(current_exe).join("sshd");
    path.is_file().then_some(path)
}

/// Platform client locations, in preference order. Missing entries are skipped.
pub fn platform_defaults(role: Role) -> Vec<PathBuf> {
    let mut defaults = Vec::new();
    #[cfg(unix)]
    {
        for directory in [
            "/usr/bin",
            "/bin",
            "/usr/local/bin",
            "/opt/homebrew/bin",
            "/usr/local/opt/openssh/bin",
        ] {
            defaults.extend(
                candidate_names(role)
                    .into_iter()
                    .map(|name| Path::new(directory).join(name)),
            );
        }
    }
    #[cfg(windows)]
    {
        if let Some(root) = std::env::var_os("SystemRoot") {
            defaults.extend(
                candidate_names(role)
                    .into_iter()
                    .map(|name| Path::new(&root).join("System32").join("OpenSSH").join(name)),
            );
        }
        for variable in ["ProgramFiles", "ProgramFiles(x86)"] {
            if let Some(root) = std::env::var_os(variable) {
                defaults.extend(
                    candidate_names(role)
                        .into_iter()
                        .map(|name| Path::new(&root).join("OpenSSH").join(name)),
                );
            }
        }
    }
    defaults
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    struct Fixture {
        root: TempDir,
        current_exe: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let root = TempDir::new().unwrap();
            let bin = root.path().join("bin");
            fs::create_dir_all(&bin).unwrap();
            let current_exe = bin.join("switchboard");
            fs::write(&current_exe, b"shim").unwrap();
            Self { root, current_exe }
        }

        fn directory(&self, name: &str) -> PathBuf {
            let path = self.root.path().join(name);
            fs::create_dir_all(&path).unwrap();
            path
        }

        fn program(&self, directory: &Path, name: &str) -> PathBuf {
            let path = directory.join(name);
            fs::write(&path, b"#!/bin/sh\n").unwrap();
            path
        }

        fn search<'a>(
            &'a self,
            override_value: Option<&'a OsStr>,
            path: Option<&'a OsStr>,
            defaults: &'a [PathBuf],
            bundled_dir: &'a Path,
        ) -> Search<'a> {
            Search {
                role: Role::Ssh,
                override_value,
                path,
                current_exe: &self.current_exe,
                defaults,
                bundled_dir,
            }
        }
    }

    #[test]
    fn override_wins_over_path_and_defaults() {
        let fixture = Fixture::new();
        let override_dir = fixture.directory("override");
        let expected = fixture.program(&override_dir, "ssh");
        let path_dir = fixture.directory("path");
        fixture.program(&path_dir, "ssh");
        let path = path_dir.into_os_string();
        assert_eq!(
            find(&fixture.search(
                Some(override_dir.as_os_str()),
                Some(path.as_os_str()),
                &[],
                &fixture.root.path().join("missing"),
            ))
            .unwrap(),
            expected
        );
    }

    #[test]
    fn override_file_is_used_exactly() {
        let fixture = Fixture::new();
        let directory = fixture.directory("override");
        let expected = fixture.program(&directory, "ssh");
        assert_eq!(
            find(&fixture.search(
                Some(expected.as_os_str()),
                None,
                &[],
                &fixture.root.path().join("missing"),
            ))
            .unwrap(),
            expected
        );
    }

    #[test]
    fn broken_override_fails_instead_of_falling_through() {
        let fixture = Fixture::new();
        let path_dir = fixture.directory("path");
        fixture.program(&path_dir, "ssh");
        let path = path_dir.into_os_string();
        assert!(matches!(
            find(&fixture.search(
                Some(OsStr::new("/nonexistent/openssh/ssh")),
                Some(path.as_os_str()),
                &[],
                &fixture.root.path().join("missing"),
            )),
            Err(PlanError::MissingOpenSsh)
        ));
    }

    #[test]
    fn path_skips_the_shim_directory_and_its_hardlink() {
        let fixture = Fixture::new();
        let shim_dir = fixture.current_exe.parent().unwrap().to_path_buf();
        fixture.program(&shim_dir, "ssh");
        let real_dir = fixture.directory("real");
        let expected = fixture.program(&real_dir, "ssh");
        let path = std::env::join_paths([&shim_dir, &real_dir]).unwrap();
        assert_eq!(
            find(&fixture.search(
                None,
                Some(path.as_os_str()),
                &[],
                &fixture.root.path().join("missing"),
            ))
            .unwrap(),
            expected
        );
    }

    #[cfg(unix)]
    #[test]
    fn other_install_and_standalone_copy_cannot_form_a_delegation_cycle() {
        let fixture = Fixture::new();
        let other = fixture.directory("system/bin");
        let binary = other.join("switchboard");
        fs::write(&binary, b"older switchboard build").unwrap();
        fs::hard_link(&binary, other.join("ssh")).unwrap();
        let links = fixture.directory("links");
        std::os::unix::fs::symlink(other.join("ssh"), links.join("ssh")).unwrap();
        let copy = fixture.directory("copy");
        fs::copy(&fixture.current_exe, copy.join("ssh")).unwrap();
        let real = fixture.directory("real");
        let stock = real.join("ssh");
        fs::write(&stock, b"real").unwrap();
        let path = std::env::join_paths([&links, &copy]).unwrap();
        let missing = fixture.root.path().join("missing");
        let search = fixture.search(None, Some(&path), &[], &missing);
        assert!(matches!(find(&search), Err(PlanError::MissingOpenSsh)));
        assert_eq!(
            find(&Search {
                defaults: std::slice::from_ref(&stock),
                ..search
            })
            .unwrap(),
            stock
        );
        for directory in [links, copy] {
            assert!(matches!(
                find(&fixture.search(Some(directory.as_os_str()), None, &[], &missing)),
                Err(PlanError::Recursion)
            ));
        }
    }

    #[test]
    fn path_precedes_defaults_and_defaults_precede_bundle() {
        let fixture = Fixture::new();
        let path_dir = fixture.directory("path");
        let path_program = fixture.program(&path_dir, "ssh");
        let defaults_dir = fixture.directory("defaults");
        let defaults_program = fixture.program(&defaults_dir, "ssh");
        let bundled = fixture.directory("bundle/libexec/openssh");
        fixture.program(&bundled, "ssh");
        let path = path_dir.into_os_string();
        assert_eq!(
            find(&fixture.search(
                None,
                Some(path.as_os_str()),
                std::slice::from_ref(&defaults_program),
                &bundled,
            ))
            .unwrap(),
            path_program
        );
        assert_eq!(
            find(&fixture.search(
                None,
                Some(OsStr::new("")),
                std::slice::from_ref(&defaults_program),
                &bundled,
            ))
            .unwrap(),
            defaults_program
        );
        assert_eq!(
            find(&fixture.search(None, None, &[], &bundled)).unwrap(),
            bundled.join("ssh")
        );
    }

    #[test]
    fn missing_everywhere_is_a_hard_failure() {
        let fixture = Fixture::new();
        assert!(matches!(
            find(&fixture.search(None, None, &[], &fixture.root.path().join("missing"))),
            Err(PlanError::MissingOpenSsh)
        ));
    }

    #[test]
    fn an_override_that_is_ourselves_is_recursion() {
        let fixture = Fixture::new();
        assert!(matches!(
            find(&fixture.search(
                Some(fixture.current_exe.as_os_str()),
                None,
                &[],
                &fixture.root.path().join("missing"),
            )),
            Err(PlanError::Recursion)
        ));
        let os = std::env::current_exe().unwrap();
        assert!(is_self_path(&os));
    }

    #[test]
    fn parses_the_common_banner_forms() {
        let cases = [
            (
                "OpenSSH_9.6p1 Ubuntu-3ubuntu13.5, OpenSSL 3.0.13 30 Jan 2024",
                OpenSshVersion { major: 9, minor: 6 },
            ),
            (
                "OpenSSH_7.2p2, OpenSSL 1.0.2g  1 Mar 2016",
                OpenSshVersion { major: 7, minor: 2 },
            ),
            ("OpenSSH_7.3", OpenSshVersion { major: 7, minor: 3 }),
            (
                "OpenSSH_6.6.1p1, OpenSSL 1.0.1f",
                OpenSshVersion { major: 6, minor: 6 },
            ),
            (
                "OpenSSH_for_Windows_8.6p1, LibreSSL 3.4.3",
                OpenSshVersion { major: 8, minor: 6 },
            ),
            ("SSH-2.0-OpenSSH_9.9", OpenSshVersion { major: 9, minor: 9 }),
            (
                "OpenSSH_10.0p1, OpenSSL 3.5.0",
                OpenSshVersion {
                    major: 10,
                    minor: 0,
                },
            ),
            (
                "note: OpenSSH_4.4 then OpenSSH_9.1",
                OpenSshVersion { major: 4, minor: 4 },
            ),
        ];
        for (banner, expected) in cases {
            assert_eq!(OpenSshVersion::parse(banner), Some(expected), "{banner}");
        }
    }

    #[test]
    fn rejects_banners_without_a_dotted_version() {
        for banner in [
            "",
            "not an openssh banner",
            "OpenSSH_",
            "OpenSSH_9",
            "OpenSSH_9.p1",
            "OpenSSH_.6",
            "OpenSSH_99999.1",
            "OpenSSH_1.99999",
            "missing OpenSSH client",
        ] {
            assert_eq!(OpenSshVersion::parse(banner), None, "{banner}");
        }
    }

    #[test]
    fn bridge_floor_is_7_3() {
        assert!(!OpenSshVersion { major: 7, minor: 2 }.supports_bridge());
        assert!(OpenSshVersion { major: 7, minor: 3 }.supports_bridge());
        assert!(OpenSshVersion { major: 7, minor: 4 }.supports_bridge());
        assert!(OpenSshVersion { major: 8, minor: 0 }.supports_bridge());
        assert!(
            OpenSshVersion {
                major: 10,
                minor: 0
            }
            .supports_bridge()
        );
        assert!(!Probe::Unparsable.supports_bridge());
    }

    #[test]
    fn windows_gate_is_off_until_qualified() {
        assert!(!BridgePlatform::Windows.bridge_allowed());
        const { assert!(!WINDOWS_BRIDGE_QUALIFIED) };
        assert!(BridgePlatform::Unix.bridge_allowed());
    }
}
