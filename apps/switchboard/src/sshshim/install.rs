//! Bundle install/uninstall helpers. Lane G owns this file and `xtask`.
//!
//! A release bundle is a directory:
//!
//! ```text
//! switchboard/
//!   bin/{switchboard,ssh,scp,sftp}       # role hardlinks
//!   libexec/openssh/...                  # optional
//!   share/{sshd_config.template,known_hosts.managed}
//!   licenses/OpenSSH-LICENSE
//!   BUILD-INFO.json
//! ```
//!
//! `User` installs that tree under `~/.local/share/switchboard/client`, `System`
//! installs it under `/usr/local/libexec/switchboard/client` and puts symlinks in
//! `/usr/local/bin`, and `Portable` leaves an extracted bundle in place. None of
//! them touch `~/.ssh`, user configuration, keys, known hosts, or `/usr/bin`.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

/// The role names served by the shim binary.
pub const ROLE_NAMES: &[&str] = &["ssh", "scp", "sftp"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallMode {
    User,
    System,
    Portable,
}

impl InstallMode {
    pub fn flag(self) -> &'static str {
        match self {
            Self::User => "--user",
            Self::System => "--system",
            Self::Portable => "--portable",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::System => "system",
            Self::Portable => "portable",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallAction {
    Install,
    Uninstall,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallRequest {
    pub action: InstallAction,
    pub mode: InstallMode,
    /// Overrides the install root. For `Portable` this is the extracted bundle.
    pub prefix: Option<PathBuf>,
    /// Bundle or executable to install from. Defaults to the running executable.
    pub source: Option<PathBuf>,
}

/// Features this build has qualified on the current platform. These are
/// release gates, not user options: the installer reports them and must not
/// enable anything else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Qualification {
    /// Tier 2 (`sshd -i`). Windows remains off until qualified.
    pub bridge: bool,
    /// Native copy. Closed as a no-go for this release.
    pub native_copy: bool,
}

impl Qualification {
    pub const CURRENT: Self = Self {
        bridge: super::openssh::bridge_platform_supported(),
        native_copy: false,
    };
}

#[derive(Clone, Debug)]
pub struct InstallReport {
    pub mode: InstallMode,
    pub root: PathBuf,
    pub link_dir: Option<PathBuf>,
    pub instructions: String,
    pub qualification: Qualification,
}

fn install_report(
    mode: InstallMode,
    root: PathBuf,
    link_dir: Option<PathBuf>,
    instructions: String,
) -> InstallReport {
    install_report_with(Qualification::CURRENT, mode, root, link_dir, instructions)
}

fn install_report_with(
    qualification: Qualification,
    mode: InstallMode,
    root: PathBuf,
    link_dir: Option<PathBuf>,
    mut instructions: String,
) -> InstallReport {
    if !qualification.bridge {
        instructions.push_str(
            "\nBridge (sshd -i) is disabled on this platform until it is qualified; native sessions and direct OpenSSH remain available.",
        );
    }
    InstallReport {
        mode,
        root,
        link_dir,
        instructions,
        qualification,
    }
}

const USAGE: &str = "\
usage: switchboard install MODE [--prefix DIR] [--from DIR]
       switchboard uninstall MODE [--prefix DIR]
MODE is --user, --system, or --portable.
  --prefix DIR   override the install root (portable: the extracted bundle)
  --from DIR     install from a bundle instead of the running executable";

fn executable_name(name: &str) -> OsString {
    #[cfg(windows)]
    {
        let mut name = OsString::from(name);
        name.push(".exe");
        name
    }
    #[cfg(not(windows))]
    {
        OsString::from(name)
    }
}

/// Parse `switchboard install|uninstall` arguments (without the subcommand).
pub fn parse_args(action: InstallAction, args: &[OsString]) -> Result<InstallRequest> {
    let mut mode = None;
    let mut prefix = None;
    let mut source = None;
    let mut iter = args.iter();
    while let Some(argument) = iter.next() {
        let text = argument
            .to_str()
            .with_context(|| format!("install option is not valid UTF-8: {argument:?}"))?;
        match text {
            "--user" => set_mode(&mut mode, InstallMode::User)?,
            "--system" => set_mode(&mut mode, InstallMode::System)?,
            "--portable" => set_mode(&mut mode, InstallMode::Portable)?,
            "-h" | "--help" => bail!("{USAGE}"),
            "--prefix" => {
                let value = iter.next().context("--prefix requires a directory")?;
                prefix = Some(PathBuf::from(value));
            }
            "--from" => {
                if action == InstallAction::Uninstall {
                    bail!("uninstall does not accept --from");
                }
                let value = iter.next().context("--from requires a directory")?;
                source = Some(PathBuf::from(value));
            }
            _ => {
                if let Some(value) = text.strip_prefix("--prefix=") {
                    if value.is_empty() {
                        bail!("--prefix requires a directory");
                    }
                    prefix = Some(PathBuf::from(value));
                } else if let Some(value) = text.strip_prefix("--from=") {
                    if action == InstallAction::Uninstall {
                        bail!("uninstall does not accept --from");
                    }
                    if value.is_empty() {
                        bail!("--from requires a directory");
                    }
                    source = Some(PathBuf::from(value));
                } else {
                    bail!("unknown install option `{text}`\n{USAGE}");
                }
            }
        }
    }
    let mode = mode.context("install mode is required\n".to_string() + USAGE)?;
    Ok(InstallRequest {
        action,
        mode,
        prefix,
        source,
    })
}

fn set_mode(slot: &mut Option<InstallMode>, mode: InstallMode) -> Result<()> {
    match slot {
        Some(previous) if *previous != mode => {
            bail!(
                "choose exactly one install mode, not --{0} and --{1}",
                previous.label(),
                mode.label()
            )
        }
        Some(_) => bail!("install mode given twice"),
        None => *slot = Some(mode),
    }
    Ok(())
}

/// Entry point integration can call from `main` before starting the daemon.
///
/// Returns `None` when the first argument is not `install`/`uninstall`.
pub fn try_cli(argv: &[OsString]) -> Option<Result<i32>> {
    let action = match argv.first().and_then(|argument| argument.to_str()) {
        Some("install") => InstallAction::Install,
        Some("uninstall") => InstallAction::Uninstall,
        _ => return None,
    };
    Some(run_cli(action, &argv[1..]))
}

fn run_cli(action: InstallAction, args: &[OsString]) -> Result<i32> {
    let request = match parse_args(action, args) {
        Ok(request) => request,
        Err(error) => {
            eprintln!("switchboard install: {error}");
            return Ok(2);
        }
    };
    let report = match execute(&request) {
        Ok(report) => report,
        Err(error) => {
            eprintln!("switchboard install: {error:#}");
            return Ok(1);
        }
    };
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{}", report.instructions)?;
    Ok(0)
}

/// Execute a parsed request, returning the resolved layout.
pub fn execute(request: &InstallRequest) -> Result<InstallReport> {
    match request.action {
        InstallAction::Install => install_from(
            request.source.as_deref().unwrap_or_else(|| Path::new("")),
            request.mode,
            request.prefix.as_deref(),
        ),
        InstallAction::Uninstall => uninstall_at(
            request.mode,
            request.prefix.as_deref(),
            default_link_dir(request.mode).as_deref(),
        ),
    }
}

/// Install the bundle that contains the running executable.
pub fn install(mode: InstallMode, prefix: Option<&Path>) -> Result<()> {
    let report = install_from(Path::new(""), mode, prefix)?;
    println!("{}", report.instructions);
    Ok(())
}

/// Remove only the files this installer created.
pub fn uninstall(mode: InstallMode, prefix: Option<&Path>) -> Result<()> {
    let report = uninstall_at(mode, prefix, default_link_dir(mode).as_deref())?;
    println!("{}", report.instructions);
    Ok(())
}

/// Install `source` (a bundle root or an executable in one) according to `mode`.
///
/// `prefix` is the install root. `source` is empty to use the running
/// executable's bundle; `Portable` uses `prefix` as the extracted bundle.
pub fn install_from(
    source: &Path,
    mode: InstallMode,
    prefix: Option<&Path>,
) -> Result<InstallReport> {
    let link_dir = default_link_dir(mode);
    install_into(source, mode, prefix, link_dir.as_deref())
}

fn install_into(
    source: &Path,
    mode: InstallMode,
    prefix: Option<&Path>,
    link_dir: Option<&Path>,
) -> Result<InstallReport> {
    if mode == InstallMode::Portable {
        return install_portable(source, prefix);
    }
    let source = resolve_source(source)?;
    let root = install_root(mode, prefix)?;
    guard_root(&root)?;
    guard_install_destination(&root)?;
    if same_path(&root, &source) {
        bail!(
            "install source and destination are the same directory: {}",
            root.display()
        );
    }
    copy_bundle(&source, &root)?;
    let links = match mode {
        InstallMode::System => {
            let link_dir = link_dir.context("system install needs a link directory")?;
            Some(create_links(&root, link_dir)?)
        }
        _ => None,
    };
    let mut instructions = format!(
        "Installed Switchboard ssh/scp/sftp bundle in {}.",
        root.display()
    );
    match mode {
        InstallMode::User => {
            instructions.push_str(&format!(
                "\nAdd its bin directory first in PATH (not edited for you):\n  export PATH=\"{}:$PATH\"",
                root.join("bin").display()
            ));
        }
        InstallMode::System => {
            instructions.push_str(&format!(
                "\nShim links were created in {}; /usr/bin/ssh was not touched.\n\
                 Ensure that directory comes before any other ssh in PATH.",
                links.as_deref().unwrap_or_else(|| Path::new("")).display()
            ));
        }
        InstallMode::Portable => unreachable!("portable handled above"),
    }
    Ok(install_report(mode, root, links, instructions))
}

fn install_portable(source: &Path, prefix: Option<&Path>) -> Result<InstallReport> {
    let from = if source.as_os_str().is_empty() {
        bundle_root_for_executable()?
    } else {
        resolve_source(source)?
    };
    let root = match prefix {
        Some(prefix) => {
            if !same_path(prefix, &from) && !prefix.join("bin").is_dir() {
                bail!(
                    "portable prefix {} is not an extracted bundle",
                    prefix.display()
                );
            }
            prefix.to_path_buf()
        }
        None => from,
    };
    guard_root(&root)?;
    let bin = root.join("bin");
    let target = bin.join(executable_name("switchboard"));
    if !target.is_file() {
        bail!(
            "portable bundle {} has no {}",
            root.display(),
            target.display()
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755))
            .with_context(|| format!("make {} executable", target.display()))?;
    }
    repair_role_links(&bin, &target)?;
    let instructions = format!(
        "Portable bundle is ready in {}.\nRun {}/bin/ssh directly, or put {} first in PATH.",
        root.display(),
        root.display(),
        bin.display()
    );
    Ok(install_report(
        InstallMode::Portable,
        root,
        None,
        instructions,
    ))
}

fn resolve_source(source: &Path) -> Result<PathBuf> {
    if source.as_os_str().is_empty() {
        return bundle_root_for_executable();
    }
    if !source.exists() {
        bail!("install source {} does not exist", source.display());
    }
    if source.is_dir() {
        if is_bundle_bin(source) {
            return Ok(source
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| source.to_path_buf()));
        }
        return Ok(source.to_path_buf());
    }
    let parent = source
        .parent()
        .map(Path::to_path_buf)
        .with_context(|| format!("{} has no parent directory", source.display()))?;
    if is_bundle_bin(&parent) {
        return Ok(parent.parent().map(Path::to_path_buf).unwrap_or(parent));
    }
    Ok(parent)
}

fn is_bundle_bin(directory: &Path) -> bool {
    directory.file_name() == Some(OsStr::new("bin"))
        && directory.join(executable_name("switchboard")).is_file()
}

fn bundle_root_for_executable() -> Result<PathBuf> {
    let executable = env::current_exe().context("locate the running switchboard executable")?;
    let directory = executable
        .parent()
        .with_context(|| format!("{} has no parent directory", executable.display()))?;
    if directory.file_name() == Some(OsStr::new("bin")) {
        Ok(directory
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| directory.to_path_buf()))
    } else {
        Ok(directory.to_path_buf())
    }
}

fn install_root(mode: InstallMode, prefix: Option<&Path>) -> Result<PathBuf> {
    match mode {
        InstallMode::User => match prefix {
            Some(prefix) => Ok(prefix.to_path_buf()),
            None => Ok(user_base()?),
        },
        InstallMode::System => match prefix {
            Some(prefix) => Ok(prefix.to_path_buf()),
            None => Ok(system_base()),
        },
        InstallMode::Portable => bail!("portable install does not copy files"),
    }
}

#[cfg(unix)]
fn user_base() -> Result<PathBuf> {
    let home = env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .context("HOME is not set; pass --prefix")?;
    Ok(PathBuf::from(home)
        .join(".local")
        .join("share")
        .join("switchboard")
        .join("client"))
}

#[cfg(windows)]
fn user_base() -> Result<PathBuf> {
    let home = env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .filter(|value| !value.is_empty())
        .context("USERPROFILE is not set; pass --prefix")?;
    Ok(PathBuf::from(home)
        .join(".local")
        .join("share")
        .join("switchboard")
        .join("client"))
}

#[cfg(unix)]
fn system_base() -> PathBuf {
    PathBuf::from("/usr/local/libexec/switchboard/client")
}

#[cfg(windows)]
fn system_base() -> PathBuf {
    program_data().join("switchboard").join("client")
}

#[cfg(windows)]
fn program_data() -> PathBuf {
    env::var_os("ProgramData")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\ProgramData"))
}

fn default_link_dir(mode: InstallMode) -> Option<PathBuf> {
    match mode {
        InstallMode::System => Some(system_link_dir()),
        _ => None,
    }
}

#[cfg(unix)]
fn system_link_dir() -> PathBuf {
    PathBuf::from("/usr/local/bin")
}

#[cfg(windows)]
fn system_link_dir() -> PathBuf {
    program_data().join("switchboard").join("bin")
}

/// Refuse roots we cannot safely install into or clean, notably filesystem roots.
fn guard_root(root: &Path) -> Result<()> {
    if root.as_os_str().is_empty() {
        bail!("install root is empty");
    }
    if root.file_name().is_none() {
        bail!(
            "refusing to install into filesystem root or current directory {}",
            root.display()
        );
    }
    Ok(())
}

fn guard_install_destination(root: &Path) -> Result<()> {
    let mut entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).with_context(|| format!("inspect {}", root.display())),
    };
    if entries.next().is_none() {
        return Ok(());
    }
    if root.join("BUILD-INFO.json").is_file()
        || root
            .join("bin")
            .join(executable_name("switchboard"))
            .is_file()
    {
        return Ok(());
    }
    bail!(
        "{} is not empty and is not a Switchboard install; choose a dedicated directory",
        root.display()
    )
}

fn same_path(left: &Path, right: &Path) -> bool {
    match (left.canonicalize(), right.canonicalize()) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

fn copy_bundle(source: &Path, root: &Path) -> Result<()> {
    let source_binary = bundle_binary(source)?;
    fs::create_dir_all(root.join("bin"))
        .with_context(|| format!("create {}", root.join("bin").display()))?;
    clean_managed(root)?;

    let destination = root.join("bin").join(executable_name("switchboard"));
    copy_file(&source_binary, &destination)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&destination, fs::Permissions::from_mode(0o755))
            .with_context(|| format!("make {} executable", destination.display()))?;
    }
    repair_role_links(&root.join("bin"), &destination)?;

    for directory in ["share", "licenses", "libexec"] {
        let from = source.join(directory);
        if from.is_dir() {
            copy_tree(&from, &root.join(directory))?;
        }
    }
    let build_info = source.join("BUILD-INFO.json");
    if build_info.is_file() {
        copy_file(&build_info, &root.join("BUILD-INFO.json"))?;
    }
    Ok(())
}

fn bundle_binary(source: &Path) -> Result<PathBuf> {
    if source.is_file() {
        return Ok(source.to_path_buf());
    }
    let candidates = [
        source.join("bin").join(executable_name("switchboard")),
        source.join(executable_name("switchboard")),
    ];
    for candidate in candidates {
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    bail!(
        "{} is not a Switchboard bundle: no bin/switchboard",
        source.display()
    );
}

fn repair_role_links(bin: &Path, target: &Path) -> Result<()> {
    for role in ROLE_NAMES {
        let link = bin.join(executable_name(role));
        match fs::symlink_metadata(&link) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !same_file(&link, target) {
                    remove_entry(&link)?;
                    fs::hard_link(target, &link)
                        .with_context(|| format!("create role hardlink {}", link.display()))?;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::hard_link(target, &link)
                    .with_context(|| format!("create role hardlink {}", link.display()))?;
            }
            Err(error) => {
                return Err(error).with_context(|| format!("inspect {}", link.display()));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn same_file(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (fs::metadata(left), fs::metadata(right)) {
        (Ok(left), Ok(right)) => left.dev() == right.dev() && left.ino() == right.ino(),
        _ => false,
    }
}

#[cfg(windows)]
fn same_file(left: &Path, right: &Path) -> bool {
    match (fs::canonicalize(left), fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

fn copy_file(source: &Path, destination: &Path) -> Result<()> {
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    fs::copy(source, destination)
        .with_context(|| format!("copy {} to {}", source.display(), destination.display()))?;
    Ok(())
}

fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir_all(destination).with_context(|| format!("create {}", destination.display()))?;
    let mut entries: Vec<_> = fs::read_dir(source)
        .with_context(|| format!("read {}", source.display()))?
        .collect::<std::result::Result<_, _>>()
        .with_context(|| format!("read {}", source.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let from = entry.path();
        let to = destination.join(entry.file_name());
        let metadata =
            fs::symlink_metadata(&from).with_context(|| format!("inspect {}", from.display()))?;
        if metadata.file_type().is_symlink() {
            copy_symlink(&from, &to)?;
        } else if metadata.is_dir() {
            copy_tree(&from, &to)?;
        } else {
            copy_file(&from, &to)?;
        }
    }
    Ok(())
}

#[cfg(unix)]
fn copy_symlink(source: &Path, destination: &Path) -> Result<()> {
    use std::os::unix::fs::symlink;
    if fs::symlink_metadata(destination).is_ok() {
        remove_entry(destination)?;
    }
    let target =
        fs::read_link(source).with_context(|| format!("read link {}", source.display()))?;
    symlink(target, destination)
        .with_context(|| format!("create symlink {}", destination.display()))?;
    Ok(())
}

#[cfg(windows)]
fn copy_symlink(source: &Path, destination: &Path) -> Result<()> {
    copy_file(source, destination)
}

fn create_links(root: &Path, link_dir: &Path) -> Result<PathBuf> {
    guard_link_dir(link_dir)?;
    fs::create_dir_all(link_dir).with_context(|| format!("create {}", link_dir.display()))?;
    let mut names = Vec::with_capacity(ROLE_NAMES.len() + 1);
    names.push("switchboard");
    names.extend(ROLE_NAMES.iter().copied());
    for name in names {
        let executable = executable_name(name);
        let target = root.join("bin").join(&executable);
        let link = link_dir.join(&executable);
        match fs::symlink_metadata(&link) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let existing = fs::read_link(&link)
                    .with_context(|| format!("read link {}", link.display()))?;
                let existing = if existing.is_absolute() {
                    existing
                } else {
                    link_dir.join(existing)
                };
                if same_path(&existing, &target) {
                    remove_entry(&link)?;
                } else {
                    bail!(
                        "refusing to overwrite {}: it points to {}",
                        link.display(),
                        existing.display()
                    );
                }
            }
            Ok(_) => bail!(
                "refusing to overwrite existing {}; move it or remove it first",
                link.display()
            ),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).with_context(|| format!("inspect {}", link.display())),
        }
        make_symlink(&target, &link)?;
    }
    Ok(link_dir.to_path_buf())
}

#[cfg(unix)]
fn make_symlink(target: &Path, link: &Path) -> Result<()> {
    std::os::unix::fs::symlink(target, link).with_context(|| format!("link {}", link.display()))
}

#[cfg(windows)]
fn make_symlink(target: &Path, link: &Path) -> Result<()> {
    std::os::windows::fs::symlink_file(target, link)
        .with_context(|| format!("link {}", link.display()))
}

fn guard_link_dir(link_dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        if link_dir == Path::new("/usr/bin") || link_dir == Path::new("/bin") {
            bail!("refusing to install shim links into {}", link_dir.display());
        }
        if link_dir.join("ssh") == Path::new("/usr/bin/ssh") {
            bail!("refusing to overwrite /usr/bin/ssh");
        }
    }
    guard_root(link_dir)
}

fn uninstall_at(
    mode: InstallMode,
    prefix: Option<&Path>,
    link_dir: Option<&Path>,
) -> Result<InstallReport> {
    let root = match mode {
        InstallMode::Portable => match prefix {
            Some(prefix) => prefix.to_path_buf(),
            None => bundle_root_for_executable()?,
        },
        _ => install_root(mode, prefix)?,
    };
    guard_root(&root)?;
    let removed = if mode != InstallMode::Portable || root.join("BUILD-INFO.json").is_file() {
        remove_managed(&root)?
    } else {
        bail!(
            "{} is not a Switchboard bundle; refusing to remove it",
            root.display()
        );
    };
    let mut links = None;
    if mode == InstallMode::System {
        let link_dir = link_dir.context("system uninstall needs a link directory")?;
        remove_links(&root, link_dir)?;
        links = Some(link_dir.to_path_buf());
    }
    let instructions = if removed.is_empty() {
        format!("No Switchboard bundle files found in {}.", root.display())
    } else {
        format!(
            "Removed {} Switchboard bundle file(s) from {}; user configuration, keys, known_hosts, and system SSH were not touched.",
            removed.len(),
            root.display()
        )
    };
    Ok(InstallReport {
        mode,
        root,
        link_dir: links,
        instructions,
        qualification: Qualification::CURRENT,
    })
}

fn remove_links(root: &Path, link_dir: &Path) -> Result<()> {
    guard_link_dir(link_dir)?;
    let mut names = Vec::with_capacity(ROLE_NAMES.len() + 1);
    names.push("switchboard");
    names.extend(ROLE_NAMES.iter().copied());
    for name in names {
        let executable = executable_name(name);
        let link = link_dir.join(&executable);
        let Ok(metadata) = fs::symlink_metadata(&link) else {
            continue;
        };
        if !metadata.file_type().is_symlink() {
            continue;
        }
        let target =
            fs::read_link(&link).with_context(|| format!("read link {}", link.display()))?;
        let target = if target.is_absolute() {
            target
        } else {
            link_dir.join(target)
        };
        if same_path(&target, &root.join("bin").join(&executable)) {
            remove_entry(&link)?;
        }
    }
    Ok(())
}

fn clean_managed(root: &Path) -> Result<()> {
    let mut paths = vec![
        root.join("BUILD-INFO.json"),
        root.join("share"),
        root.join("licenses"),
        root.join("libexec"),
        root.join("bin").join(executable_name("switchboard")),
    ];
    for role in ROLE_NAMES {
        paths.push(root.join("bin").join(executable_name(role)));
    }
    for path in paths {
        if fs::symlink_metadata(&path).is_ok() {
            remove_entry(&path)?;
        }
    }
    Ok(())
}

fn remove_managed(root: &Path) -> Result<Vec<PathBuf>> {
    let mut removed = Vec::new();
    let paths = {
        let mut paths = vec![
            root.join("BUILD-INFO.json"),
            root.join("share"),
            root.join("licenses"),
            root.join("libexec"),
            root.join("bin").join(executable_name("switchboard")),
        ];
        for role in ROLE_NAMES {
            paths.push(root.join("bin").join(executable_name(role)));
        }
        paths
    };
    for path in paths {
        if fs::symlink_metadata(&path).is_ok() {
            remove_entry(&path)?;
            removed.push(path);
        }
    }
    let bin = root.join("bin");
    if bin.is_dir() && fs::read_dir(&bin)?.next().is_none() {
        fs::remove_dir(&bin).ok();
    }
    if root.is_dir() && fs::read_dir(root)?.next().is_none() {
        fs::remove_dir(root).ok();
    }
    Ok(removed)
}

fn remove_entry(path: &Path) -> Result<()> {
    let metadata =
        fs::symlink_metadata(path).with_context(|| format!("inspect {}", path.display()))?;
    if metadata.is_dir() && !metadata.file_type().is_symlink() {
        fs::remove_dir_all(path).with_context(|| format!("remove {}", path.display()))?;
    } else {
        fs::remove_file(path).with_context(|| format!("remove {}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    struct Temp(PathBuf);

    impl Temp {
        fn new(label: &str) -> Self {
            let path = env::temp_dir().join(format!(
                "switchboard-install-{label}-{}-{}",
                std::process::id(),
                unique()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn unique() -> u128 {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        nanos.wrapping_add(u128::from(NEXT.fetch_add(1, Ordering::Relaxed)))
    }

    fn fixture_bundle(root: &Path) -> PathBuf {
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let binary = bin.join(executable_name("switchboard"));
        fs::write(&binary, b"switchboard-test-binary").unwrap();
        fs::create_dir_all(root.join("share")).unwrap();
        fs::write(root.join("share").join("known_hosts.managed"), b"").unwrap();
        fs::create_dir_all(root.join("licenses")).unwrap();
        fs::write(root.join("licenses").join("OpenSSH-LICENSE"), b"license").unwrap();
        fs::write(root.join("BUILD-INFO.json"), br#"{"schema":1}"#).unwrap();
        root.to_path_buf()
    }

    #[cfg(unix)]
    #[test]
    fn user_install_creates_role_hardlinks_and_uninstall_preserves_user_files() {
        use std::os::unix::fs::MetadataExt;
        let temp = Temp::new("user");
        let source = fixture_bundle(&temp.path().join("bundle"));
        let root = temp.path().join("install");
        let report = install_into(&source, InstallMode::User, Some(&root), None).unwrap();
        assert!(
            report
                .instructions
                .contains(&root.join("bin").display().to_string())
        );
        let binary = root.join("bin").join(executable_name("switchboard"));
        let binary_meta = fs::metadata(&binary).unwrap();
        for role in ROLE_NAMES {
            let link = root.join("bin").join(executable_name(role));
            let link_meta = fs::metadata(&link).unwrap();
            assert_eq!(
                binary_meta.ino(),
                link_meta.ino(),
                "{role} must be a hardlink"
            );
        }
        assert!(root.join("share").join("known_hosts.managed").is_file());
        let sentinel = root.join("user-note");
        fs::write(&sentinel, b"keep").unwrap();
        let report = uninstall_at(InstallMode::User, Some(&root), None).unwrap();
        assert!(!binary.exists());
        assert!(!root.join("share").exists());
        assert!(sentinel.is_file(), "uninstall removed a user file");
        assert!(report.instructions.contains("user configuration"));
    }

    #[cfg(unix)]
    #[test]
    fn system_install_refuses_foreign_links_and_uninstall_checks_targets() {
        let temp = Temp::new("system");
        let source = fixture_bundle(&temp.path().join("bundle"));
        let root = temp.path().join("client");
        let links = temp.path().join("bin");
        fs::create_dir_all(&links).unwrap();
        let foreign = links.join(executable_name("ssh"));
        fs::write(&foreign, b"not ours").unwrap();
        let error = install_into(&source, InstallMode::System, Some(&root), Some(&links))
            .unwrap_err()
            .to_string();
        assert!(error.contains("refusing to overwrite"));
        assert_eq!(fs::read(&foreign).unwrap(), b"not ours");
        assert!(guard_link_dir(Path::new("/usr/bin")).is_err());
        assert!(guard_link_dir(Path::new("/usr/local/bin")).is_ok());

        fs::remove_file(&foreign).unwrap();
        install_into(&source, InstallMode::System, Some(&root), Some(&links)).unwrap();
        let link = links.join(executable_name("ssh"));
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        uninstall_at(InstallMode::System, Some(&root), Some(&links)).unwrap();
        assert!(fs::symlink_metadata(&link).is_err());
        assert!(!foreign.exists());
    }

    #[cfg(unix)]
    #[test]
    fn portable_install_repairs_role_links_without_copying() {
        let temp = Temp::new("portable");
        let root = fixture_bundle(&temp.path().join("bundle"));
        let report = install_into(&root, InstallMode::Portable, Some(&root), None).unwrap();
        assert!(report.instructions.contains("Portable bundle"));
        let binary = fs::metadata(root.join("bin").join(executable_name("switchboard"))).unwrap();
        use std::os::unix::fs::MetadataExt;
        for role in ROLE_NAMES {
            let link = fs::metadata(root.join("bin").join(executable_name(role))).unwrap();
            assert_eq!(binary.ino(), link.ino());
        }
        uninstall_at(InstallMode::Portable, Some(&root), None).unwrap();
        assert!(!root.join("bin").exists());
        assert!(!root.join("BUILD-INFO.json").exists());
    }

    #[test]
    fn refuses_to_clean_a_foreign_destination() {
        let temp = Temp::new("foreign-dest");
        let source = fixture_bundle(&temp.path().join("bundle"));
        let root = temp.path().join("foreign");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("user-data"), b"keep").unwrap();
        let error = install_into(&source, InstallMode::User, Some(&root), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("not a Switchboard install"), "{error}");
        assert_eq!(fs::read(root.join("user-data")).unwrap(), b"keep");
    }

    #[test]
    fn parse_rejects_ambiguous_and_unknown_modes() {
        let error = parse_args(
            InstallAction::Install,
            &[OsString::from("--user"), OsString::from("--system")],
        )
        .unwrap_err();
        assert!(error.to_string().contains("exactly one install mode"));
        let error = parse_args(InstallAction::Install, &[OsString::from("--bogus")]).unwrap_err();
        assert!(error.to_string().contains("unknown install option"));
        let request = parse_args(
            InstallAction::Install,
            &[
                OsString::from("--portable"),
                OsString::from("--prefix"),
                OsString::from("/tmp/x"),
            ],
        )
        .unwrap();
        assert_eq!(request.mode, InstallMode::Portable);
        assert_eq!(request.prefix, Some(PathBuf::from("/tmp/x")));
    }

    #[test]
    fn qualification_flags_gate_bridge_and_native_copy() {
        const { assert!(!Qualification::CURRENT.native_copy) };
        assert_eq!(Qualification::CURRENT.bridge, !cfg!(windows));

        let report = install_report_with(
            Qualification {
                bridge: false,
                native_copy: false,
            },
            InstallMode::Portable,
            PathBuf::from("/tmp/switchboard-bundle"),
            None,
            String::from("Portable bundle is ready."),
        );
        assert!(!report.qualification.bridge);
        assert!(report.instructions.contains("sshd -i) is disabled"));
        assert!(
            report
                .instructions
                .contains("native sessions and direct OpenSSH")
        );
    }

    #[test]
    fn try_cli_ignores_unrelated_commands() {
        assert!(try_cli(&[OsString::from("status")]).is_none());
        match try_cli(&[OsString::from("install")]) {
            Some(Ok(2)) => {}
            Some(Ok(code)) => panic!("unexpected install exit code {code}"),
            Some(Err(error)) => panic!("unexpected install error: {error}"),
            None => panic!("install must be recognized"),
        }
    }
}
