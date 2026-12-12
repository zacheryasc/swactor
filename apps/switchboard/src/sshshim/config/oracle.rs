//! The `<ssh> -G -F <config> [options] <destination>` oracle. OpenSSH is the
//! only resolver for `Match`, canonicalization, and directives the native
//! parser will not guess about.

use std::ffi::OsString;
use std::path::Path;

use super::super::{ParsedInvocation, PlanError, Role, TtyMode};
use super::parser::{
    Values, parse_address_family, parse_connection_attempts, parse_count_max, parse_log_level,
    split_setenv,
};

pub(crate) fn destination(parsed: &ParsedInvocation) -> Option<String> {
    let destination = parsed.destination.as_ref()?;
    if parsed.role == Role::Ssh {
        return Some(destination.clone());
    }
    if let Some(transfer) = &parsed.transfer
        && let Some(operand) = transfer
            .operands
            .iter()
            .find(|operand| operand.host.as_deref() == Some(destination.as_str()))
        && let Some(user) = &operand.user
    {
        return Some(format!("{user}@{destination}"));
    }
    Some(destination.clone())
}

pub(crate) fn dump(
    ssh: &Path,
    parsed: &ParsedInvocation,
    config: &Path,
) -> Result<Values, PlanError> {
    let Some(destination) = destination(parsed) else {
        return Err(PlanError::Usage("no destination".to_owned()));
    };
    let mut arguments: Vec<OsString> = vec![
        OsString::from("-G"),
        OsString::from("-F"),
        config.as_os_str().to_owned(),
    ];
    arguments.extend(super::super::argv::oracle_o_arguments(parsed));
    arguments.push(OsString::from(destination));
    let output = swactor_process::command_output_args(ssh, arguments)
        .map_err(|error| PlanError::Oracle(format!("run {}: {error}", ssh.display())))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let message = stderr
            .lines()
            .find(|line| !line.trim().is_empty())
            .unwrap_or("oracle failed");
        return Err(PlanError::Oracle(message.trim().to_owned()));
    }
    Ok(parse_output(&String::from_utf8_lossy(&output.stdout)))
}

fn parse_output(text: &str) -> Values {
    let mut values = Values::default();
    let mut set = |slot: &mut Option<String>, value: &str| {
        if slot.is_none() {
            *slot = Some(value.to_owned());
        }
    };
    for line in text.lines() {
        let line = line.trim_end();
        if let Some((keyword, value)) = line.split_once(char::is_whitespace) {
            keyword_value(&mut values, keyword, value.trim_start(), &mut set);
        }
    }
    values
}

fn keyword_value(
    values: &mut Values,
    keyword: &str,
    value: &str,
    set: &mut impl FnMut(&mut Option<String>, &str),
) {
    match keyword {
        "host" => {
            let _ = value;
        }
        "hostname" => set(&mut values.hostname, value),
        "user" => set(&mut values.user, value),
        "port" => {
            if values.port.is_none() {
                values.port = value.parse::<u16>().ok().filter(|port| *port != 0);
            }
        }
        "identityfile" => values.identity_files.push(value.to_owned()),
        "proxyjump" => {
            values.proxy_jump_seen = true;
            values.proxy_jump = (!value.eq_ignore_ascii_case("none")).then(|| value.to_owned());
        }
        "proxycommand" => {
            values.proxy_command_seen = true;
            values.proxy_command = (!value.eq_ignore_ascii_case("none")).then(|| value.to_owned());
        }
        "localforward" => {
            if let Some(spec) = oracle_forward(value) {
                values.local_forwards.push(spec);
            }
        }
        "remoteforward" => {
            if let Some(spec) = oracle_forward(value) {
                values.remote_forwards.push(spec);
            }
        }
        "dynamicforward" => values.dynamic_forwards.push(value.to_owned()),
        "requesttty" => {
            if values.request_tty.is_none() {
                values.request_tty = match value {
                    "true" | "yes" | "auto" => Some(TtyMode::Auto),
                    "force" => Some(TtyMode::Force),
                    "false" | "no" => Some(TtyMode::Never),
                    _ => None,
                };
            }
        }
        "remotecommand" => {
            values.remote_command_seen = true;
            values.remote_command = (!value.eq_ignore_ascii_case("none")).then(|| value.to_owned());
        }
        "sendenv" => values.send_env.push(value.to_owned()),
        "setenv" => values.set_env.push(split_setenv(value)),
        "serveraliveinterval" => {
            if values.server_alive.is_none() {
                values.server_alive = value.parse::<u64>().ok();
            }
        }
        "connecttimeout" => {
            if values.connect_timeout.is_none() {
                values.connect_timeout = match value {
                    "none" => Some(0),
                    _ => value.parse::<u64>().ok(),
                };
            }
        }
        "connectionattempts" => {
            if values.connection_attempts.is_none() {
                values.connection_attempts = parse_connection_attempts(value);
            }
        }
        "serveralivecountmax" => {
            if values.server_alive_count_max.is_none() {
                values.server_alive_count_max = parse_count_max(value);
            }
        }
        "addressfamily" => {
            if values.address_family.is_none() {
                values.address_family = parse_address_family(value);
            }
        }
        "loglevel" => {
            if !values.log_level_seen
                && let Some(level) = parse_log_level(value)
            {
                values.log_level_seen = true;
                values.log_level = level;
            }
        }
        "forkafterauthentication" => {
            if values.fork_after_authentication.is_none() {
                values.fork_after_authentication = oracle_bool(value);
            }
        }
        "userknownhostsfile" => {
            values.known_hosts_seen = true;
            values
                .known_hosts
                .extend(value.split_whitespace().map(str::to_owned));
        }
        "stricthostkeychecking" => set(&mut values.strict_host_key, value),
        "passwordauthentication" => {
            if values.password_authentication.is_none() {
                values.password_authentication = oracle_bool(value);
            }
        }
        "kbdinteractiveauthentication" => {
            if values.kbd_interactive.is_none() {
                values.kbd_interactive = oracle_bool(value);
            }
        }
        "challengeresponseauthentication" => {
            if values.challenge_response.is_none() {
                values.challenge_response = oracle_bool(value);
            }
        }
        "forwardagent" => {
            if values.forward_agent.is_none() {
                values.forward_agent = oracle_bool(value);
            }
        }
        "forwardx11" => {
            if values.forward_x11.is_none() {
                values.forward_x11 = oracle_bool(value);
            }
        }
        "forwardx11trusted" => {
            if values.forward_x11_trusted.is_none() {
                values.forward_x11_trusted = oracle_bool(value);
            }
        }
        "controlmaster" => {
            if values.control_master.is_none() {
                values.control_master = oracle_control_master(value);
            }
        }
        _ => {}
    }
}

fn oracle_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "on" => Some(true),
        "no" | "false" | "off" => Some(false),
        _ => None,
    }
}

fn oracle_control_master(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "on" | "ask" | "auto" | "autoask" => Some(true),
        "no" | "false" | "off" | "none" => Some(false),
        _ => None,
    }
}

fn oracle_forward(value: &str) -> Option<String> {
    match value.split_once(' ') {
        Some((bind, target)) => Some(format!("{bind}:{target}")),
        None => Some(value.to_owned()),
    }
}
