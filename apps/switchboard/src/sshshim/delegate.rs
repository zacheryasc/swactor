//! Tier 2 delegation: OpenSSH over the bridge. See `SSH_REPLACEMENT_SPEC.md`
//! §7 and §8.
//!
//! The original invocation is preserved byte for byte. Bridge selections are
//! prepended as `-o` options before the destination (and therefore before
//! scp/sftp operands), and the process is replaced exactly as tier 3.
//! Transfer `-S` and `ProxyCommand` are caller transports, never wrappers.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use anyhow::Result;

use super::{HARD_FAILURE_EXIT, Plan, PlanError, Role, bridge, exec, openssh};

pub fn run_bridged(plan: &mut Plan, offer: bridge::Offer) -> Result<i32> {
    let ssh = match openssh::bridge_client(plan.role) {
        Ok(ssh) => ssh,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    let shim = match proxy_shim() {
        Ok(shim) => shim,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    let managed = match managed_known_hosts() {
        Ok(path) => path,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    offer.enable(plan, &managed)?;
    let identity = match prepare_session_key() {
        Ok(key) => key,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    let argv = match rewrite_argv_with_identity(
        plan,
        &ssh,
        &shim,
        &managed,
        identity.as_ref().map(|key| key.path.as_path()),
    ) {
        Ok(argv) => argv,
        Err(error) => {
            if let Some(key) = &identity {
                let _ = std::fs::remove_file(&key.path);
            }
            return Ok(hard_failure(plan.role, &error));
        }
    };
    let env: Vec<(OsString, OsString)> = identity
        .as_ref()
        .map(|key| {
            (
                OsString::from(bridge::SESSION_KEY_ENV),
                key.path.as_os_str().to_owned(),
            )
        })
        .into_iter()
        .collect();
    exec::exec_program_as_with_env(
        &ssh,
        Some(OsStr::new(plan.role.program())),
        &argv[1..],
        &env,
    )
}

#[cfg(not(test))]
fn prepare_session_key() -> Result<Option<bridge::SessionKey>, PlanError> {
    let state = crate::default_state()
        .map_err(|error| PlanError::Other(format!("state directory: {error:#}")))?;
    bridge::prepare_session_key(&state)
        .map(Some)
        .map_err(|error| PlanError::Other(format!("session key: {error}")))
}

#[cfg(test)]
fn prepare_session_key() -> Result<Option<bridge::SessionKey>, PlanError> {
    // Tests exercise `rewrite_argv_with*`; the real entrypoint creates the key
    // next to the daemon state.
    Ok(None)
}

/// Exact original invocation with bridge overrides prepended where OpenSSH
/// expects them. Never reorders operands or the remote command.
#[cfg(test)]
pub fn rewrite_argv(plan: &Plan, ssh: &Path) -> Result<Vec<OsString>, PlanError> {
    let shim = proxy_shim()?;
    let managed = managed_known_hosts()?;
    rewrite_argv_with(plan, ssh, &shim, &managed)
}

/// `proxy` is a `switchboard` subcommand. Role links (`bin/ssh`) are hardlinks
/// to the same image but dispatch by `argv[0]`, so the proxy command must name
/// the sibling `switchboard` image rather than the role link that invoked us.
fn proxy_shim() -> Result<PathBuf, PlanError> {
    let current = std::env::current_exe().map_err(|_| PlanError::Recursion)?;
    proxy_shim_from(&current)
}

/// Pure half of [`proxy_shim`]. A standalone role image has no way to reach the
/// hidden `proxy` subcommand: invoking itself would parse `proxy` as a remote
/// destination and recurse.
fn proxy_shim_from(current: &Path) -> Result<PathBuf, PlanError> {
    if current.file_name() == Some(OsStr::new(&role_program("switchboard"))) {
        return Ok(current.to_path_buf());
    }
    let sibling = current.with_file_name(role_program("switchboard"));
    if sibling.is_file() {
        return Ok(sibling);
    }
    Err(PlanError::Recursion)
}

fn role_program(name: &str) -> String {
    #[cfg(windows)]
    {
        format!("{name}.exe")
    }
    #[cfg(not(windows))]
    {
        name.to_owned()
    }
}

/// The pure half: all path inputs explicit, no process replacement and no
/// writes. Tests and the real executor share this exact construction.
#[cfg(test)]
pub fn rewrite_argv_with(
    plan: &Plan,
    ssh: &Path,
    shim: &Path,
    managed_known_hosts: &Path,
) -> Result<Vec<OsString>, PlanError> {
    rewrite_argv_with_identity(plan, ssh, shim, managed_known_hosts, None)
}

/// Same construction plus the ephemeral client identity the bridge's sshd
/// authorizes. The key is one `-i` argument before the destination.
pub fn rewrite_argv_with_identity(
    plan: &Plan,
    ssh: &Path,
    shim: &Path,
    managed_known_hosts: &Path,
    identity: Option<&Path>,
) -> Result<Vec<OsString>, PlanError> {
    check_caller_transport(plan)?;
    let proxy = bridge::proxy_command_for(shim, plan)?;
    let proxy = match plan.host.user.as_deref() {
        Some(user) => format!("ProxyCommand={proxy} --user {}", quote_word(user)),
        None => format!("ProxyCommand={proxy}"),
    };
    let known_hosts = user_known_hosts(plan);
    let known_hosts = known_hosts_value(managed_known_hosts, &known_hosts);

    let mut argv = Vec::with_capacity(plan.argv.len() + 7);
    argv.push(ssh.as_os_str().to_owned());
    argv.push(OsString::from("-o"));
    argv.push(OsString::from(proxy));
    argv.push(OsString::from("-o"));
    argv.push(OsString::from(known_hosts));
    if let Some(identity) = identity {
        argv.push(OsString::from("-i"));
        argv.push(identity.as_os_str().to_owned());
    }
    argv.extend(plan.argv.iter().cloned());
    Ok(argv)
}

#[cfg(not(test))]
fn managed_known_hosts() -> Result<PathBuf, PlanError> {
    bridge::managed_known_hosts()
        .map_err(|error| PlanError::Other(format!("managed known hosts: {error:#}")))
}

#[cfg(test)]
fn managed_known_hosts() -> Result<PathBuf, PlanError> {
    // Tests call `rewrite_argv_with` with explicit paths; this keeps the
    // production wrapper type-checked without touching application data.
    Ok(PathBuf::from("/managed/ssh/known_hosts.managed"))
}

/// Quote one ProxyCommand word for the shell OpenSSH uses to run it.
fn quote_word(value: &str) -> String {
    #[cfg(windows)]
    {
        let mut quoted = String::from("\"");
        for character in value.chars() {
            if character == '"' {
                quoted.push('\\');
            }
            quoted.push(character);
        }
        quoted.push('"');
        quoted
    }
    #[cfg(not(windows))]
    {
        if !value.is_empty()
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-./@".contains(&byte))
        {
            return value.to_owned();
        }
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

/// `UserKnownHostsFile` is one argument holding a space-separated list; the
/// managed file pins the peer key and user files keep their existing trust.
fn known_hosts_value(managed: &Path, user: &[PathBuf]) -> String {
    let mut value = String::from("UserKnownHostsFile=");
    value.push_str(&managed.to_string_lossy());
    for path in user {
        value.push(' ');
        value.push_str(&path.to_string_lossy());
    }
    value
}

fn user_known_hosts(plan: &Plan) -> Vec<PathBuf> {
    if !plan.host.known_hosts_files.is_empty() {
        return plan.host.known_hosts_files.clone();
    }
    default_known_hosts().into_iter().collect()
}

fn default_known_hosts() -> Option<PathBuf> {
    #[cfg(windows)]
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)?;
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    Some(home.join(".ssh").join("known_hosts"))
}

/// `ssh -S` names a control socket. Only transfers use `-S` for a transport.
fn check_caller_transport(plan: &Plan) -> Result<(), PlanError> {
    if matches!(plan.role, Role::Scp | Role::Sftp)
        && let Some(program) = option_value(plan.role, &plan.argv, "S")
    {
        if resolves_to_self(&program.to_string_lossy()) {
            return Err(PlanError::Recursion);
        }
        return Err(PlanError::Other(format!(
            "{} -S selects the caller's transport; it cannot be bridged",
            plan.role.program()
        )));
    }
    if let Some(command) = proxy_command_value(plan.role, &plan.argv) {
        if command_invokes_self(&command) {
            return Err(PlanError::Recursion);
        }
        return Err(PlanError::Other(
            "a configured ProxyCommand selects the caller's transport".to_owned(),
        ));
    }
    Ok(())
}

/// Walk leading options once. The visitor receives the option letter (without
/// the dash) and its value when it takes one. `--`, a lone `-`, a non-UTF-8
/// argument, or the destination stops the walk: everything after the
/// destination is the remote command and is never reinterpreted.
fn visit_options(
    role: Role,
    argv: &[OsString],
    mut visit: impl FnMut(&str, Option<&OsStr>) -> bool,
) {
    let mut index = 0;
    'arguments: while index < argv.len() {
        let Some(argument) = argv[index].to_str() else {
            break;
        };
        if argument == "--" || argument == "-" || !argument.starts_with('-') {
            break;
        }
        if argument.starts_with("--") {
            index += 1;
            continue;
        }
        let short = &argument[1..];
        let mut offset = 0;
        while offset < short.len() {
            let flag = short[offset..].chars().next().expect("in bounds");
            let after = offset + flag.len_utf8();
            let rest = &short[after..];
            let name = flag.to_string();
            if flag == 'o' || option_takes_value(role, flag) {
                let value = if rest.is_empty() {
                    argv.get(index + 1).map(OsString::as_os_str)
                } else {
                    Some(OsStr::new(rest))
                };
                if visit(&name, value) {
                    return;
                }
                index += if rest.is_empty() { 2 } else { 1 };
                continue 'arguments;
            }
            if visit(&name, None) {
                return;
            }
            offset = after;
        }
        index += 1;
    }
}

fn option_takes_value(role: Role, flag: char) -> bool {
    let value_options: &str = match role {
        Role::Ssh => "bBcDEeFIJiLlmOopQRSWw",
        Role::Scp | Role::Sftp => "bcDFiJloPSX",
    };
    value_options.contains(flag)
}

/// Find a short option that takes a value, honoring `--` and the first
/// non-option operand.
fn option_value(role: Role, argv: &[OsString], wanted: &str) -> Option<OsString> {
    let mut found = None;
    visit_options(role, argv, |name, value| {
        if name == wanted {
            found = value.map(OsString::from);
            return true;
        }
        false
    });
    found
}

fn proxy_command_value(role: Role, argv: &[OsString]) -> Option<String> {
    let mut found = None;
    visit_options(role, argv, |name, value| {
        if name != "o" {
            return false;
        }
        let Some(value) = value else {
            return false;
        };
        let value = value.to_string_lossy();
        let Some((key, command)) = value.split_once('=') else {
            return false;
        };
        if key.eq_ignore_ascii_case("ProxyCommand") {
            found = Some(command.trim().to_owned());
            return true;
        }
        false
    });
    found
}

fn resolves_to_self(program: &str) -> bool {
    let program = program.trim().trim_matches(['"', '\'']);
    if program.is_empty() {
        return false;
    }
    let path = Path::new(program);
    if path.components().count() > 1 || path.is_absolute() {
        return openssh::is_self_path(path);
    }
    if let Some(paths) = std::env::var_os("PATH") {
        for directory in std::env::split_paths(&paths) {
            let candidate = directory.join(program);
            if candidate.is_file() {
                // The first PATH match is what the shell/OpenSSH would run.
                return openssh::is_self_path(&candidate);
            }
        }
    }
    let Some(current) = std::env::current_exe().ok().and_then(|path| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
    }) else {
        return false;
    };
    program == current
}

fn command_invokes_self(command: &str) -> bool {
    let command = command.trim();
    let program = command
        .split_once(char::is_whitespace)
        .map(|(program, _)| program)
        .unwrap_or(command);
    resolves_to_self(program)
}

fn hard_failure(role: Role, error: &PlanError) -> i32 {
    eprintln!("{}: {error}", role.program());
    HARD_FAILURE_EXIT
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::sshshim::{EffectiveHost, ParsedInvocation, Target, Tier};

    fn plan(role: Role, argv: &[&str], target: Target, known_hosts: &[&str]) -> Plan {
        let argv: Vec<OsString> = argv.iter().map(OsString::from).collect();
        let mut host = EffectiveHost::empty("laptop");
        host.known_hosts_files = known_hosts.iter().map(PathBuf::from).collect();
        let mut parsed = ParsedInvocation::empty(role, argv.clone());
        parsed.destination = Some("laptop".to_owned());
        Plan {
            role,
            tier: Tier::Bridged,
            argv,
            target: Some(target),
            host,
            required: BTreeSet::new(),
            parsed,
            explain: Vec::new(),
        }
    }

    fn rewritten(plan: &Plan) -> Vec<String> {
        rewrite_argv_with(
            plan,
            Path::new("/opt/openssh/bin/ssh"),
            Path::new("/home/u/.local/share/switchboard/bin/ssh"),
            Path::new("/home/u/.local/share/switchboard/ssh/known_hosts.managed"),
        )
        .unwrap()
        .into_iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect()
    }

    #[test]
    fn standalone_role_link_without_a_switchboard_sibling_is_recursion() {
        let directory = tempfile::TempDir::new().unwrap();
        let switchboard = directory.path().join(role_program("switchboard"));
        let role = directory.path().join(role_program("ssh"));
        std::fs::write(&role, b"same image").unwrap();
        assert!(matches!(proxy_shim_from(&role), Err(PlanError::Recursion)));

        std::fs::write(&switchboard, b"same image").unwrap();
        assert_eq!(proxy_shim_from(&role).unwrap(), switchboard);
        assert_eq!(proxy_shim_from(&switchboard).unwrap(), switchboard);
    }

    #[test]
    fn ssh_options_and_remote_command_are_preserved() {
        let plan = plan(
            Role::Ssh,
            &["-v", "--", "laptop", "make", "test", "--flag"],
            Target::Name("laptop".to_owned()),
            &["/home/u/.ssh/known_hosts"],
        );
        assert_eq!(
            rewritten(&plan),
            [
                "/opt/openssh/bin/ssh",
                "-o",
                "ProxyCommand=/home/u/.local/share/switchboard/bin/ssh proxy --target laptop",
                "-o",
                "UserKnownHostsFile=/home/u/.local/share/switchboard/ssh/known_hosts.managed /home/u/.ssh/known_hosts",
                "-v",
                "--",
                "laptop",
                "make",
                "test",
                "--flag",
            ]
        );
    }

    #[test]
    fn scp_operands_and_ipv6_are_preserved_with_options_first() {
        let plan = plan(
            Role::Scp,
            &["-r", "local", "user@[2001:db8::1]:/tmp/dir"],
            Target::Name("laptop".to_owned()),
            &["/home/u/.ssh/known_hosts"],
        );
        let argv = rewritten(&plan);
        assert_eq!(
            &argv[..5],
            &[
                "/opt/openssh/bin/ssh",
                "-o",
                "ProxyCommand=/home/u/.local/share/switchboard/bin/ssh proxy --target laptop",
                "-o",
                "UserKnownHostsFile=/home/u/.local/share/switchboard/ssh/known_hosts.managed /home/u/.ssh/known_hosts",
            ]
        );
        assert_eq!(&argv[5..], ["-r", "local", "user@[2001:db8::1]:/tmp/dir"]);
    }

    #[test]
    fn session_identity_is_one_dash_i_before_the_destination() {
        let plan = plan(
            Role::Ssh,
            &["laptop", "make"],
            Target::Name("laptop".to_owned()),
            &["/home/u/.ssh/known_hosts"],
        );
        let argv: Vec<String> = rewrite_argv_with_identity(
            &plan,
            Path::new("/opt/openssh/bin/ssh"),
            Path::new("/shim/switchboard"),
            Path::new("/managed"),
            Some(Path::new("/state/ssh/session/abc")),
        )
        .unwrap()
        .into_iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
        assert_eq!(&argv[5..7], ["-i", "/state/ssh/session/abc"]);
        assert_eq!(&argv[7..], ["laptop", "make"]);
    }

    #[test]
    fn sftp_options_batch_file_and_ipv6_operand_are_preserved() {
        let plan = plan(
            Role::Sftp,
            &["-b", "batch.txt", "-P", "2222", "user@[2001:db8::1]:/in"],
            Target::Name("laptop".to_owned()),
            &[],
        );
        let argv = rewritten(&plan);
        assert_eq!(
            &argv[5..],
            ["-b", "batch.txt", "-P", "2222", "user@[2001:db8::1]:/in"]
        );
    }

    #[test]
    fn a_key_destination_is_passed_to_the_proxy_as_a_key() {
        let key = iroh::SecretKey::generate().public();
        let plan = plan(Role::Ssh, &["laptop", "true"], Target::Key(key), &[]);
        let argv = rewritten(&plan);
        assert_eq!(
            argv[2],
            format!("ProxyCommand=/home/u/.local/share/switchboard/bin/ssh proxy --target {key}")
        );
    }

    #[test]
    fn ssh_control_socket_and_command_survive_bridge_rewrite() {
        for args in [
            &["-S", "/tmp/control", "laptop"][..],
            &["-S", "/tmp/control", "-O", "check", "laptop"],
            &["-S/tmp/control", "laptop"],
        ] {
            let plan = plan(Role::Ssh, args, Target::Name("laptop".to_owned()), &[]);
            let argv = rewritten(&plan);
            assert!(argv[2].starts_with("ProxyCommand="));
            assert_eq!(&argv[argv.len() - args.len()..], args);
        }
    }

    #[test]
    fn caller_transport_is_never_wrapped() {
        for (role, args) in [
            (
                Role::Scp,
                &["-S", "/usr/bin/ssh", "laptop:/tmp/a", "/tmp/b"][..],
            ),
            (Role::Sftp, &["-S", "/usr/bin/ssh", "laptop"]),
        ] {
            let plan = plan(role, args, Target::Name("laptop".to_owned()), &[]);
            assert!(matches!(
                rewrite_argv_with(
                    &plan,
                    Path::new(role.program()),
                    Path::new("/shim/switchboard"),
                    Path::new("/managed"),
                ),
                Err(PlanError::Other(_))
            ));
        }
    }

    #[test]
    fn ourselves_as_transport_is_recursion() {
        let current_exe = std::env::current_exe()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let plan = plan(
            Role::Scp,
            &["-S", &current_exe, "laptop:/tmp/a", "/tmp/b"],
            Target::Name("laptop".to_owned()),
            &[],
        );
        assert!(matches!(
            rewrite_argv_with(
                &plan,
                Path::new("/opt/openssh/bin/scp"),
                Path::new("/shim/scp"),
                Path::new("/managed"),
            ),
            Err(PlanError::Recursion)
        ));
    }

    #[test]
    fn a_proxy_command_that_invokes_the_shim_is_recursion() {
        let current_exe = std::env::current_exe()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let proxy = format!("ProxyCommand={current_exe} proxy --target laptop");
        let plan = plan(
            Role::Ssh,
            &["-o", &proxy, "laptop", "true"],
            Target::Name("laptop".to_owned()),
            &[],
        );
        assert!(matches!(
            rewrite_argv_with(
                &plan,
                Path::new("/opt/openssh/bin/ssh"),
                Path::new("/shim/ssh"),
                Path::new("/managed"),
            ),
            Err(PlanError::Recursion)
        ));
    }
}
