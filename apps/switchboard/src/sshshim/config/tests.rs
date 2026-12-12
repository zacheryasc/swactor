use std::fs;
use std::path::{Path, PathBuf};

use super::super::{ConfigSource, EffectiveHost, Family, LogLevel, PlanError, Role, TtyMode, argv};
use super::*;

fn environment(home: &Path) -> ConfigEnvironment {
    ConfigEnvironment::new(home, "tester")
}

fn ssh(arguments: &[&str]) -> ParsedInvocation {
    argv::parse(
        Role::Ssh,
        arguments.iter().map(std::ffi::OsString::from).collect(),
    )
    .unwrap()
}

fn write(path: impl AsRef<Path>, contents: &str) {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, contents).unwrap();
}

fn load_native(parsed: &ParsedInvocation, home: &Path) -> EffectiveHost {
    let env = environment(home);
    load_with(parsed, &env, Path::new("/nonexistent-oracle")).unwrap()
}

#[test]
fn cli_overrides_first_host_block_and_defaults_fill_the_rest() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  HostName config.example\n  User cfg-user\n  Port 2200\n  IdentityFile ~/.ssh/id_cfg\n  ProxyJump jump.example\n  SendEnv LANG\n  SetEnv A=1\n  RequestTTY force\n  RemoteCommand config-cmd\n  ServerAliveInterval 15\n  ConnectTimeout 7\n  UserKnownHostsFile ~/.ssh/kh\n  StrictHostKeyChecking yes\nHost *\n  User other\n  Port 2222\n",
    );
    let parsed = ssh(&[
        "-l",
        "cli",
        "-p",
        "2222",
        "-i",
        "/tmp/id",
        "-o",
        "SendEnv=EXTRA",
        "-o",
        "SetEnv=A=2",
        "laptop",
    ]);
    let host = load_native(&parsed, &home);
    assert_eq!(host.alias, "laptop");
    assert_eq!(host.hostname, "config.example");
    assert_eq!(host.user.as_deref(), Some("cli"));
    assert_eq!(host.port, Some(2222));
    assert_eq!(
        host.identity_files.first().unwrap(),
        &PathBuf::from("/tmp/id")
    );
    assert_eq!(
        host.identity_files.get(1).unwrap(),
        &home.join(".ssh/id_cfg")
    );
    assert_eq!(host.proxy_jump.as_deref(), Some("jump.example"));
    assert_eq!(host.send_env, vec!["EXTRA", "LANG"]);
    assert_eq!(host.set_env, vec![("A".to_owned(), "2".to_owned())]);
    assert_eq!(host.request_tty, TtyMode::Force);
    assert_eq!(host.remote_command.as_deref(), Some("config-cmd"));
    assert_eq!(host.server_alive, Some(std::time::Duration::from_secs(15)));
    assert_eq!(
        host.connect_timeout,
        Some(std::time::Duration::from_secs(7))
    );
    assert_eq!(host.known_hosts_files, vec![home.join(".ssh/kh")]);
    assert_eq!(host.strict_host_key.as_deref(), Some("true"));
    assert_eq!(host.source, ConfigSource::Parsed);
}

#[test]
fn absent_config_yields_documented_defaults() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    fs::create_dir_all(home.join(".ssh")).unwrap();
    let host = load_native(&ssh(&["somehost"]), &home);
    assert_eq!(host.alias, "somehost");
    assert_eq!(host.hostname, "somehost");
    assert_eq!(host.user.as_deref(), Some("tester"));
    assert_eq!(host.port, Some(22));
    assert_eq!(host.request_tty, TtyMode::Auto);
    assert_eq!(host.strict_host_key.as_deref(), Some("ask"));
    assert_eq!(host.identity_files.len(), 6);
    assert_eq!(
        host.known_hosts_files,
        vec![
            home.join(".ssh/known_hosts"),
            home.join(".ssh/known_hosts2")
        ]
    );
    assert!(host.remote_command.is_none());
    assert_eq!(host.source, ConfigSource::Parsed);
}

#[test]
fn spaced_equals_and_command_comments_match_openssh() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host a\n  User = spaced\n  ProxyCommand echo hi # literal\n  RemoteCommand echo there # literal\n  Port = 2200 # comment\n",
    );
    let host = load_native(&ssh(&["a"]), &home);
    assert_eq!(host.user.as_deref(), Some("spaced"));
    assert_eq!(host.proxy_command.as_deref(), Some("echo hi # literal"));
    assert_eq!(host.remote_command.as_deref(), Some("echo there # literal"));
    assert_eq!(host.port, Some(2200));
}

#[test]
fn config_none_values_keep_first_occurrence() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host a\n  ProxyJump none\n  ProxyJump later\n  RemoteCommand none\n  RemoteCommand later\n",
    );
    let host = load_native(&ssh(&["a"]), &home);
    assert!(host.proxy_jump.is_none());
    assert!(host.remote_command.is_none());
}

#[test]
fn tty_precedence_matches_openssh() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(home.join(".ssh/config"), "Host a\n  RequestTTY no\n");
    assert_eq!(
        load_native(&ssh(&["-t", "a"]), &home).request_tty,
        TtyMode::Force
    );
    assert_eq!(
        load_native(&ssh(&["-oRequestTTY=force", "a"]), &home).request_tty,
        TtyMode::Force
    );

    write(home.join(".ssh/config"), "Host a\n  RequestTTY force\n");
    clear_cache();
    assert_eq!(
        load_native(&ssh(&["-T", "a"]), &home).request_tty,
        TtyMode::Never
    );
    assert_eq!(
        load_native(&ssh(&["-oRequestTTY=auto", "a"]), &home).request_tty,
        TtyMode::Auto
    );
    clear_cache();
}

#[test]
fn delegating_config_directives_are_reported_without_oracle() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host a\n  ForwardAgent yes\n  ControlMaster auto\n  LocalCommand echo x\n  ForwardX11 no\n",
    );
    let (host, report) = load_report_with(
        &ssh(&["a"]),
        &environment(&home),
        Path::new("/nonexistent-oracle"),
    )
    .unwrap();
    assert_eq!(host.source, ConfigSource::Parsed);
    assert_eq!(report.unknown_directives, vec!["localcommand".to_owned()]);
    assert_eq!(report.forward_agent, Some(true));
    assert_eq!(report.forward_x11, Some(false));
    assert_eq!(report.control_master, Some(true));
}

#[test]
fn include_is_insertion_ordered_and_conditional() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  Include extra.conf\n  User after\n",
    );
    write(
        home.join(".ssh/extra.conf"),
        "Host laptop\n  User included\n  Port 2200\nHost other\n  Port 9999\n",
    );
    let host = load_native(&ssh(&["laptop"]), &home);
    assert_eq!(host.user.as_deref(), Some("included"));
    assert_eq!(host.port, Some(2200));

    let other = load_native(&ssh(&["desktop"]), &home);
    assert_eq!(other.user.as_deref(), Some("tester"));
    assert_eq!(other.port, Some(22));
}

#[test]
fn include_cycle_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(home.join(".ssh/config"), "Host a\n  Include b.conf\n");
    write(home.join(".ssh/b.conf"), "Host a\n  Include config\n");
    assert!(load_with(&ssh(&["a"]), &environment(&home), Path::new("oracle")).is_err());
}

#[test]
fn repeated_values_keep_the_first_config_occurrence() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host a\n  User first\n  User second\n  Port 1111\n  Port 2222\n",
    );
    let host = load_native(&ssh(&["a"]), &home);
    assert_eq!(host.user.as_deref(), Some("first"));
    assert_eq!(host.port, Some(1111));
}

#[test]
fn clear_all_forwardings_removes_configured_and_cli_forwards() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host a\n  LocalForward 8080 db:5432\n  ClearAllForwardings yes\n  RemoteForward 9090 localhost:22\n  DynamicForward 1080\n",
    );
    let parsed = ssh(&["-L", "7070:other:80", "a"]);
    let host = load_native(&parsed, &home);
    assert!(host.local_forwards.is_empty());
    assert!(host.remote_forwards.is_empty());
    assert!(host.dynamic_forwards.is_empty());
}

#[test]
fn cache_uses_path_mtime_and_size() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(home.join(".ssh/config"), "Host a\n  Port 1111\n");
    let parsed = ssh(&["a"]);
    assert_eq!(load_native(&parsed, &home).port, Some(1111));
    write(home.join(".ssh/config"), "Host a\n  Port 2222\n# longer\n");
    assert_eq!(load_native(&parsed, &home).port, Some(2222));
    clear_cache();
}

#[test]
fn dial_keepalive_family_and_logging_populate_frozen_fields() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ConnectTimeout 7\n  ConnectionAttempts 4\n  ServerAliveInterval 15\n  AddressFamily inet6\n  LogLevel DEBUG2\n  SendEnv LANG\n  SetEnv A=1\n",
    );
    let host = load_native(&ssh(&["laptop"]), &home);
    assert_eq!(
        host.connect_timeout,
        Some(std::time::Duration::from_secs(7))
    );
    assert_eq!(host.connection_attempts, Some(4));
    assert_eq!(host.server_alive, Some(std::time::Duration::from_secs(15)));
    assert_eq!(host.server_alive_count_max, Some(3));
    assert_eq!(host.address_family, Family::Inet6);
    assert_eq!(host.log_level, Some(LogLevel::Trace));
    assert_eq!(host.send_env, vec!["LANG"]);
    assert_eq!(host.set_env, vec![("A".to_owned(), "1".to_owned())]);
}

#[test]
fn cli_overrides_config_dial_keepalive_family_and_logging() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ConnectTimeout 7\n  ConnectionAttempts 2\n  ServerAliveInterval 15\n  ServerAliveCountMax 5\n  AddressFamily inet6\n  LogLevel DEBUG2\n",
    );
    let parsed = ssh(&[
        "-o",
        "ConnectTimeout=3",
        "-o",
        "ConnectionAttempts=7",
        "-o",
        "ServerAliveInterval=2",
        "-o",
        "ServerAliveCountMax=4",
        "-o",
        "AddressFamily=inet",
        "-o",
        "LogLevel=ERROR",
        "laptop",
    ]);
    let host = load_native(&parsed, &home);
    assert_eq!(
        host.connect_timeout,
        Some(std::time::Duration::from_secs(3))
    );
    assert_eq!(host.connection_attempts, Some(7));
    assert_eq!(host.server_alive, Some(std::time::Duration::from_secs(2)));
    assert_eq!(host.server_alive_count_max, Some(4));
    assert_eq!(host.address_family, Family::Inet);
    assert_eq!(host.log_level, Some(LogLevel::Errors));
}

#[test]
fn zero_and_none_disable_deadlines_and_keepalive() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ConnectTimeout none\n  ServerAliveInterval 0\n",
    );
    let host = load_native(&ssh(&["laptop"]), &home);
    assert!(host.connect_timeout.is_none());
    assert!(host.server_alive.is_none());
    assert!(host.server_alive_count_max.is_none());

    let parsed = ssh(&[
        "-o",
        "ConnectTimeout=0",
        "-o",
        "ServerAliveInterval=1.5",
        "laptop",
    ]);
    let host = load_native(&parsed, &home);
    assert!(host.connect_timeout.is_none());
    assert_eq!(host.server_alive, Some(std::time::Duration::from_secs(1)));
}

#[test]
fn connection_attempts_zero_means_one() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ConnectionAttempts 0\n",
    );
    assert_eq!(
        load_native(&ssh(&["laptop"]), &home).connection_attempts,
        Some(1)
    );
    let parsed = ssh(&["-o", "ConnectionAttempts=0", "laptop"]);
    assert_eq!(load_native(&parsed, &home).connection_attempts, Some(1));
}

#[test]
fn family_flags_override_addressfamily_config_and_o() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  AddressFamily inet6\n",
    );
    let host = load_native(&ssh(&["-4", "laptop"]), &home);
    assert_eq!(host.address_family, Family::Inet);
    let host = load_native(&ssh(&["-o", "AddressFamily=inet6", "-4", "laptop"]), &home);
    assert_eq!(host.address_family, Family::Inet);
    let host = load_native(&ssh(&["-4", "-o", "AddressFamily=any", "laptop"]), &home);
    assert_eq!(host.address_family, Family::Inet);
    let host = load_native(&ssh(&["-4", "-6", "laptop"]), &home);
    assert_eq!(host.address_family, Family::Inet6);
    let host = load_native(&ssh(&["-6", "-4", "laptop"]), &home);
    assert_eq!(host.address_family, Family::Inet);
}

#[test]
fn log_level_names_map_to_shim_levels_and_flags_override() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    for (value, expected) in [
        ("QUIET", Some(LogLevel::Quiet)),
        ("SILENT", Some(LogLevel::Quiet)),
        ("FATAL", Some(LogLevel::Errors)),
        ("ERROR", Some(LogLevel::Errors)),
        ("INFO", None),
        ("VERBOSE", Some(LogLevel::Verbose)),
        ("DEBUG", Some(LogLevel::Debug)),
        ("DEBUG1", Some(LogLevel::Debug)),
        ("DEBUG2", Some(LogLevel::Trace)),
        ("DEBUG3", Some(LogLevel::Trace)),
    ] {
        clear_cache();
        let parsed = ssh(&["-o", &format!("LogLevel={value}"), "laptop"]);
        assert_eq!(load_native(&parsed, &home).log_level, expected, "{value}");
    }

    write(home.join(".ssh/config"), "Host laptop\n  LogLevel DEBUG2\n");
    clear_cache();
    for (flags, expected) in [
        (vec!["-q"], Some(LogLevel::Quiet)),
        (vec!["-v"], Some(LogLevel::Verbose)),
        (vec!["-vv"], Some(LogLevel::Debug)),
        (vec!["-vvv"], Some(LogLevel::Trace)),
        (vec!["-v", "-q"], Some(LogLevel::Quiet)),
        (vec!["-q", "-v"], Some(LogLevel::Verbose)),
    ] {
        let mut arguments = flags.clone();
        arguments.push("-o");
        arguments.push("LogLevel=ERROR");
        arguments.push("laptop");
        assert_eq!(
            load_native(&ssh(&arguments), &home).log_level,
            expected,
            "{flags:?}"
        );
    }
}

#[test]
fn malformed_option_values_are_usage_errors_from_config() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    for directive in [
        "ConnectTimeout bogus",
        "ConnectTimeout -1",
        "ConnectionAttempts -1",
        "ConnectionAttempts 65536",
        "ConnectionAttempts abc",
        "ServerAliveInterval bogus",
        "ServerAliveCountMax -1",
        "ServerAliveCountMax 2147483648",
        "AddressFamily bogus",
        "AddressFamily 4",
        "LogLevel bogus",
        "ForkAfterAuthentication bogus",
    ] {
        clear_cache();
        write(
            home.join(".ssh/config"),
            &format!("Host laptop\n  {directive}\n"),
        );
        let error = load_with(
            &ssh(&["laptop"]),
            &environment(&home),
            Path::new("/nonexistent-oracle"),
        )
        .unwrap_err();
        assert!(
            matches!(&error, PlanError::Usage(_)),
            "{directive}: {error:?}"
        );
    }
}

#[test]
fn malformed_option_values_are_usage_errors_from_argv() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    for option in [
        "ConnectTimeout=-1",
        "ConnectTimeout=bogus",
        "ConnectionAttempts=-1",
        "ConnectionAttempts=65536",
        "ConnectionAttempts=abc",
        "ServerAliveInterval=-1",
        "ServerAliveCountMax=-1",
        "AddressFamily=bogus",
        "LogLevel=bogus",
        "ForkAfterAuthentication=bogus",
    ] {
        clear_cache();
        let parsed = ssh(&["-o", option, "laptop"]);
        let error = load_with(
            &parsed,
            &environment(&home),
            Path::new("/nonexistent-oracle"),
        )
        .unwrap_err();
        assert!(matches!(&error, PlanError::Usage(_)), "{option}: {error:?}");
    }
}

#[test]
fn malformed_inactive_directives_are_still_usage_errors() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host other\n  ConnectTimeout bogus\nHost laptop\n  Port 22\n",
    );
    let error = load_with(
        &ssh(&["laptop"]),
        &environment(&home),
        Path::new("/nonexistent-oracle"),
    )
    .unwrap_err();
    assert!(matches!(&error, PlanError::Usage(_)), "{error:?}");
}

#[test]
fn configured_fork_after_authentication_is_not_silently_dropped() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ForkAfterAuthentication yes\n",
    );
    let (_, report) = load_report_with(
        &ssh(&["laptop"]),
        &environment(&home),
        Path::new("/nonexistent-oracle"),
    )
    .unwrap();
    assert_eq!(
        report.unknown_directives,
        vec!["forkafterauthentication".to_owned()]
    );
    assert!(!report.is_empty());

    clear_cache();
    write(
        home.join(".ssh/config"),
        "Host laptop\n  ForkAfterAuthentication no\n",
    );
    let (_, report) = load_report_with(
        &ssh(&["laptop"]),
        &environment(&home),
        Path::new("/nonexistent-oracle"),
    )
    .unwrap();
    assert!(report.is_empty());
}

#[cfg(unix)]
fn fake_oracle(root: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = root.join("fake-ssh");
    write(
        &path,
        &format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$(dirname \"$0\")/args\"\n{body}\n"),
    );
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&path, permissions).unwrap();
    path
}

#[cfg(unix)]
const ORACLE_OUTPUT: &str = "host laptop\nuser oracle-user\nhostname oracle.example\nport 2201\nrequesttty auto\nstricthostkeychecking ask\nserveraliveinterval 0\nconnecttimeout none\nuserknownhostsfile /tmp/oracle-kh\nidentityfile /tmp/oracle-id\nlocalforward 8080 [db]:5432\nremotecommand echo hi\nsendenv ORACLE\nsetenv K=V\npasswordauthentication yes\nkbdinteractiveauthentication no\nchallengeresponseauthentication no\nforwardagent yes\nforwardx11 no\nforwardx11trusted no\ncontrolmaster auto\n";

#[cfg(unix)]
#[test]
fn match_resolves_through_the_oracle_and_passes_the_contract() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let config = home.join(".ssh/config");
    write(
        &config,
        "Host laptop\n  User native\nMatch all\n  User oracle\n",
    );
    let oracle = fake_oracle(root.path(), &format!("cat <<'EOF'\n{ORACLE_OUTPUT}EOF"));
    let parsed = ssh(&["-oUser=cli", "laptop"]);
    let (host, report) = load_report_with(&parsed, &environment(&home), &oracle).unwrap();
    assert_eq!(host.source, ConfigSource::Oracle);
    assert_eq!(report.password_authentication, Some(true));
    assert_eq!(report.kbd_interactive, Some(false));
    assert_eq!(report.forward_agent, Some(true));
    assert_eq!(report.forward_x11, Some(false));
    assert_eq!(report.control_master, Some(true));
    assert_eq!(host.hostname, "oracle.example");
    assert_eq!(host.user.as_deref(), Some("oracle-user"));
    assert_eq!(host.port, Some(2201));
    assert_eq!(host.remote_command.as_deref(), Some("echo hi"));
    assert_eq!(host.send_env, vec!["ORACLE"]);
    assert_eq!(host.set_env, vec![("K".to_owned(), "V".to_owned())]);
    assert_eq!(host.local_forwards.len(), 1);
    assert_eq!(
        host.known_hosts_files,
        vec![PathBuf::from("/tmp/oracle-kh")]
    );
    let arguments: Vec<String> = fs::read_to_string(root.path().join("args"))
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        arguments[0..4],
        [
            "-G".to_owned(),
            "-F".to_owned(),
            config.display().to_string(),
            "-o".to_owned()
        ]
    );
    assert!(arguments.contains(&"User=cli".to_owned()));
    assert_eq!(arguments.last().unwrap(), "laptop");
}

#[cfg(unix)]
#[test]
fn unsupported_token_uses_the_oracle() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  IdentityFile /tmp/%C\n",
    );
    let oracle = fake_oracle(
        root.path(),
        "cat <<'EOF'\nhost laptop\nhostname oracle.example\nport 22\nrequesttty auto\nstricthostkeychecking ask\nserveraliveinterval 0\nconnecttimeout none\nuserknownhostsfile /tmp/kh\nidentityfile /tmp/from-oracle\nEOF",
    );
    let host = load_with(&ssh(&["laptop"]), &environment(&home), &oracle).unwrap();
    assert_eq!(host.source, ConfigSource::Oracle);
    assert_eq!(host.identity_files, vec![PathBuf::from("/tmp/from-oracle")]);
}

#[cfg(unix)]
#[test]
fn canonicalize_hostname_uses_the_oracle() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  CanonicalizeHostname yes\n",
    );
    let oracle = fake_oracle(
        root.path(),
        "cat <<'EOF'\nhost laptop\nhostname canonical.example\nport 22\nrequesttty auto\nstricthostkeychecking ask\nserveraliveinterval 0\nconnecttimeout none\nuserknownhostsfile /tmp/kh\nEOF",
    );
    let host = load_with(&ssh(&["laptop"]), &environment(&home), &oracle).unwrap();
    assert_eq!(host.source, ConfigSource::Oracle);
    assert_eq!(host.hostname, "canonical.example");
}

#[cfg(unix)]
#[test]
fn unknown_config_directive_is_reported() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  BogusDirective yes\n  AnotherOne no\n",
    );
    let oracle = fake_oracle(
        root.path(),
        "cat <<'EOF'\nhost laptop\nhostname oracle.example\nport 22\nrequesttty auto\nstricthostkeychecking ask\nserveraliveinterval 0\nconnecttimeout none\nuserknownhostsfile /tmp/kh\nEOF",
    );
    let (host, report) = load_report_with(&ssh(&["laptop"]), &environment(&home), &oracle).unwrap();
    assert_eq!(host.source, ConfigSource::Oracle);
    assert_eq!(
        report.unknown_directives,
        vec!["bogusdirective".to_owned(), "anotherone".to_owned()]
    );
    assert!(!report.is_empty());
}

#[cfg(unix)]
#[test]
fn oracle_failure_is_fatal() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(home.join(".ssh/config"), "Match all\n  User oracle\n");
    let oracle = fake_oracle(root.path(), "echo 'Bad configuration option' >&2\nexit 1");
    assert!(load_with(&ssh(&["laptop"]), &environment(&home), &oracle).is_err());
}

#[cfg(unix)]
#[test]
fn effective_host_matches_real_ssh_g_when_available() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let config = root.path().join("compare.conf");
    write(
        &config,
        "Host compare\n  HostName Compare.Example\n  User remote\n  Port 2200\n  ProxyJump jump.example\n  RequestTTY force\n  RemoteCommand echo hi\n  SendEnv LANG\n  SetEnv A=1\n  ServerAliveInterval 15\n  ConnectTimeout 7\n  LocalForward 8080 db:5432\n  UserKnownHostsFile /tmp/kh\n  StrictHostKeyChecking yes\n",
    );
    let output = std::process::Command::new("ssh")
        .args(["-G", "-F", config.to_str().unwrap(), "compare"])
        .env("HOME", &home)
        .env("USER", "tester")
        .output();
    let Ok(output) = output else {
        return;
    };
    if !output.status.success() {
        return;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let parsed = ssh(&["-F", config.to_str().unwrap(), "compare"]);
    let host = load_native(&parsed, &home);
    let value = |key: &str| {
        text.lines()
            .find_map(|line| {
                line.strip_prefix(key)
                    .and_then(|rest| rest.strip_prefix(' '))
            })
            .map(str::to_owned)
    };
    assert_eq!(host.hostname, value("hostname").unwrap());
    assert_eq!(host.user, value("user"));
    assert_eq!(host.port, value("port").map(|port| port.parse().unwrap()));
    assert_eq!(host.proxy_jump, value("proxyjump"));
    assert_eq!(host.remote_command, value("remotecommand"));
    assert_eq!(host.request_tty, TtyMode::Force);
    assert_eq!(host.server_alive, Some(std::time::Duration::from_secs(15)));
    assert_eq!(
        host.connect_timeout,
        Some(std::time::Duration::from_secs(7))
    );
    assert_eq!(host.strict_host_key.as_deref(), Some("true"));
    assert_eq!(host.send_env, vec!["LANG"]);
    assert_eq!(host.set_env, vec![("A".to_owned(), "1".to_owned())]);
    assert_eq!(host.local_forwards.len(), 1);
    assert_eq!(host.known_hosts_files, vec![PathBuf::from("/tmp/kh")]);
}

#[test]
fn report_records_effective_auth_forwarding_and_control_master() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    write(
        home.join(".ssh/config"),
        "Host laptop\n  PasswordAuthentication yes\n  KbdInteractiveAuthentication yes\n  ChallengeResponseAuthentication no\n  ForwardAgent yes\n  ForwardX11 yes\n  ForwardX11Trusted no\n  ControlMaster auto\nHost other\n  PasswordAuthentication no\n  ForwardAgent no\n  ForwardX11 no\n  ControlMaster no\n",
    );
    let env = environment(&home);
    let (_, report) =
        load_report_with(&ssh(&["laptop"]), &env, Path::new("/nonexistent-oracle")).unwrap();
    assert_eq!(report.password_authentication, Some(true));
    assert_eq!(report.kbd_interactive, Some(true));
    assert_eq!(report.challenge_response, Some(false));
    assert_eq!(report.forward_agent, Some(true));
    assert_eq!(report.forward_x11, Some(true));
    assert_eq!(report.forward_x11_trusted, Some(false));
    assert_eq!(report.control_master, Some(true));
    assert!(report.is_empty());

    let overridden = ssh(&[
        "-o",
        "PasswordAuthentication=no",
        "-o",
        "ForwardAgent=no",
        "-o",
        "ForwardX11=no",
        "-o",
        "ControlMaster=no",
        "laptop",
    ]);
    let (_, report) =
        load_report_with(&overridden, &env, Path::new("/nonexistent-oracle")).unwrap();
    assert_eq!(report.password_authentication, Some(false));
    assert_eq!(report.forward_agent, Some(false));
    assert_eq!(report.forward_x11, Some(false));
    assert_eq!(report.control_master, Some(false));
}
