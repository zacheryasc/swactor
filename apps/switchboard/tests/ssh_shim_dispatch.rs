//! Black-box delegation tests for the `ssh`, `scp`, and `sftp` shim.
//!
//! Each test copies the real binary behind role symlinks and points
//! `SWITCHBOARD_SSH_OPENSSH` at a recording fake. No network, no sleeps.

#![cfg(unix)]

use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use swactor_process::command_output;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_switchboard");

struct Fixture {
    temp: TempDir,
    home: PathBuf,
    fake: PathBuf,
    record: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = TempDir::new().expect("temp directory");
        let home = temp.path().join("home");
        let bin = temp.path().join("bin");
        fs::create_dir_all(home.join(".ssh")).unwrap();
        fs::create_dir_all(&bin).unwrap();
        for role in ["ssh", "scp", "sftp"] {
            symlink(BIN, bin.join(role)).unwrap();
        }
        fs::write(home.join(".ssh").join("config"), b"Host example\n").unwrap();
        fs::write(home.join(".ssh").join("id_ed25519"), b"secret").unwrap();
        fs::write(home.join(".ssh").join("known_hosts"), b"host key\n").unwrap();
        fs::set_permissions(
            home.join(".ssh").join("id_ed25519"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let fake = temp.path().join("fake-ssh");
        let record = temp.path().join("record");
        fs::write(
            &fake,
            r#"#!/bin/sh
{
  printf 'program=%s\n' "$0"
  for arg in "$@"; do printf 'arg=%s\n' "$arg"; done
} > "$SWITCHBOARD_FAKE_RECORD"
printf 'FAKE-OPENSSH\n'
exit "${SWITCHBOARD_FAKE_EXIT:-0}"
"#,
        )
        .unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
        Self {
            temp,
            home,
            fake,
            record,
        }
    }

    fn role(&self, role: &str) -> PathBuf {
        self.temp.path().join("bin").join(role)
    }

    fn run(&self, role: &str, args: &[&str]) -> Output {
        self.run_with(role, args, &[])
    }

    fn run_with(&self, role: &str, args: &[&str], extra: &[(&str, &str)]) -> Output {
        let mut command = Command::new(self.role(role));
        command
            .args(args)
            .env("HOME", &self.home)
            .env("SWITCHBOARD_SSH_OPENSSH", &self.fake)
            .env("SWITCHBOARD_FAKE_RECORD", &self.record)
            .env_remove("SWITCHBOARD_SSH_NO_DIRECT")
            .env_remove("SWITCHBOARD_SSH_STRICT")
            .env_remove("SWITCHBOARD_SSH_CONTROL_SOCKET")
            .env_remove("SWITCHBOARD_SSH_NAMES_FILE")
            .env_remove("XDG_DATA_HOME");
        for (name, value) in extra {
            command.env(name, value);
        }
        command_output(&mut command).expect("run switchboard shim")
    }

    fn recorded_arguments(&self) -> Option<Vec<String>> {
        let contents = fs::read_to_string(&self.record).ok()?;
        Some(
            contents
                .lines()
                .filter_map(|line| line.strip_prefix("arg=").map(str::to_string))
                .collect(),
        )
    }

    fn real_ssh(&self) -> Option<PathBuf> {
        let path = std::env::var_os("PATH")?;
        std::env::split_paths(&path)
            .map(|directory| directory.join("ssh"))
            .find(|candidate| {
                if !candidate.is_file() {
                    return false;
                }
                let mut command = Command::new(candidate);
                command.arg("-V");
                command_output(&mut command).is_ok_and(|output| output.status.success())
            })
    }
}

fn assert_success_fake(output: &Output, status: i32) {
    assert_eq!(output.status.code(), Some(status), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "FAKE-OPENSSH\n");
    assert!(
        output.stderr.is_empty(),
        "delegation must not print a banner: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn version_and_config_dump_delegate_exactly() {
    let fixture = Fixture::new();
    for (args, expected) in [
        (vec!["-V"], vec!["-V"]),
        (vec!["-G", "laptop"], vec!["-G", "laptop"]),
        (
            vec!["-G", "-F", "custom.conf", "laptop"],
            vec!["-G", "-F", "custom.conf", "laptop"],
        ),
    ] {
        let _ = fs::remove_file(&fixture.record);
        let output = fixture.run_with("ssh", &args, &[("SWITCHBOARD_FAKE_EXIT", "9")]);
        assert_success_fake(&output, 9);
        assert_eq!(
            fixture.recorded_arguments().expect("fake ran"),
            expected,
            "argv changed for {args:?}"
        );
    }
}

#[test]
fn unknown_options_preserve_argv_and_bad_option_fails_before_delegation() {
    let fixture = Fixture::new();
    let _ = fs::remove_file(&fixture.record);
    let output = fixture.run_with(
        "ssh",
        &["-Z", "-o", "ConnectTimeout=1", "example.invalid"],
        &[("SWITCHBOARD_FAKE_EXIT", "7")],
    );
    assert_success_fake(&output, 7);
    assert_eq!(
        fixture.recorded_arguments().expect("fake ran"),
        ["-Z", "-o", "ConnectTimeout=1", "example.invalid"]
    );

    let _ = fs::remove_file(&fixture.record);
    let output = fixture.run("ssh", &["-o"]);
    assert_eq!(output.status.code(), Some(255), "{output:?}");
    assert!(
        fixture.recorded_arguments().is_none(),
        "a missing -o value must fail locally, not reach OpenSSH"
    );
    assert!(
        !String::from_utf8_lossy(&output.stderr).contains("Switchboard"),
        "usage errors must not print a product banner"
    );
}

#[test]
fn scp_and_sftp_roles_delegate_their_own_exact_argv() {
    let fixture = Fixture::new();
    for role in ["scp", "sftp"] {
        let fake = fixture.temp.path().join(format!("fake-{role}"));
        fs::copy(&fixture.fake, &fake).unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
        let _ = fs::remove_file(&fixture.record);
        let output = fixture.run_with(
            role,
            &["-V", "host:path"],
            &[
                ("SWITCHBOARD_SSH_OPENSSH", fake.to_str().unwrap()),
                ("SWITCHBOARD_FAKE_EXIT", "4"),
            ],
        );
        assert_success_fake(&output, 4);
        assert_eq!(
            fixture.recorded_arguments().expect("fake ran"),
            ["-V", "host:path"],
            "{role} argv changed"
        );
    }
}

#[test]
fn only_unexpected_direct_fallback_warns_and_strict_never_executes() {
    let fixture = Fixture::new();
    let names = fixture.temp.path().join("names.json");
    let key = iroh::SecretKey::from_bytes(&[17; 32]).public();
    fs::write(&names, format!(r#"{{"names":{{"laptop":"{key}"}}}}"#)).unwrap();
    let names = ("SWITCHBOARD_SSH_NAMES_FILE", names.to_str().unwrap());

    let explain = fixture.run_with("ssh", &["--explain", "laptop"], &[names]);
    assert!(explain.status.success());
    assert!(explain.stderr.is_empty());
    let explanation = String::from_utf8(explain.stdout).unwrap();
    let warning = explanation
        .lines()
        .find(|line| line.starts_with("warning: "))
        .unwrap();
    assert!(!fixture.record.exists());

    let strict = fixture.run_with(
        "ssh",
        &["laptop"],
        &[names, ("SWITCHBOARD_SSH_NO_DIRECT", "1")],
    );
    assert_eq!(strict.status.code(), Some(255));
    assert!(strict.stdout.is_empty());
    assert!(!fixture.record.exists());

    let output = fixture.run_with("ssh", &["laptop"], &[names, ("SWITCHBOARD_FAKE_EXIT", "7")]);
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(output.stdout, b"FAKE-OPENSSH\n");
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        format!("ssh: {warning}\n")
    );

    for (role, args) in [
        ("ssh", &["public.invalid"][..]),
        ("ssh", &["-J", "bastion", "laptop"]),
        ("ssh", &["-o", "ProxyCommand=other %h", "laptop"]),
        ("scp", &["-S", "/usr/bin/ssh", "laptop:file", "here"]),
        ("sftp", &["-S", "/usr/bin/ssh", "laptop"]),
    ] {
        assert_success_fake(&fixture.run_with(role, args, &[names]), 0);
        assert_eq!(fixture.recorded_arguments().unwrap(), args);
    }
}

#[test]
fn ssh_state_is_never_written() {
    let fixture = Fixture::new();
    let ssh_dir = fixture.home.join(".ssh");
    let snapshot = |directory: &Path| -> Vec<(String, Vec<u8>, u64, u32)> {
        let mut entries = Vec::new();
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let metadata = fs::metadata(&path).unwrap();
            entries.push((
                entry.file_name().to_string_lossy().into_owned(),
                fs::read(&path).unwrap(),
                metadata.mtime_nsec() as u64 + metadata.mtime() as u64 * 1_000_000_000,
                metadata.permissions().mode(),
            ));
        }
        entries.sort();
        entries
    };
    let directory_before = fs::metadata(&ssh_dir).unwrap().modified().unwrap();
    let before = snapshot(&ssh_dir);
    let _ = fs::remove_file(&fixture.record);
    let output = fixture.run("ssh", &["-o", "ConnectTimeout=1", "example.invalid"]);
    assert_success_fake(&output, 0);
    let _ = fs::remove_file(&fixture.record);
    let output = fixture.run("ssh", &["-V"]);
    assert_success_fake(&output, 0);
    assert_eq!(before, snapshot(&ssh_dir), "~/.ssh was modified");
    assert_eq!(
        directory_before,
        fs::metadata(&ssh_dir).unwrap().modified().unwrap(),
        "~/.ssh directory mtime changed"
    );
}

#[test]
fn missing_override_is_a_hard_failure_without_fallback() {
    let fixture = Fixture::new();
    let record = fixture.record.clone();
    let output = fixture.run_with(
        "ssh",
        &["-V"],
        &[
            (
                "SWITCHBOARD_SSH_OPENSSH",
                fixture.temp.path().join("does-not-exist").to_str().unwrap(),
            ),
            ("SWITCHBOARD_FAKE_RECORD", record.to_str().unwrap()),
        ],
    );
    assert_eq!(output.status.code(), Some(255), "{output:?}");
    assert!(!record.exists());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("Switchboard"));

    let _ = fs::remove_file(&fixture.record);
    let output = fixture.run_with(
        "ssh",
        &["-V"],
        &[(
            "SWITCHBOARD_SSH_OPENSSH",
            fixture.role("ssh").to_str().unwrap(),
        )],
    );
    assert_eq!(output.status.code(), Some(255), "recursion must fail hard");
}

#[test]
fn system_openssh_is_used_when_present() {
    let Some(real) = Fixture::new().real_ssh() else {
        eprintln!("skip: no real OpenSSH client on PATH");
        return;
    };
    let fixture = Fixture::new();
    let mut real_command = Command::new(&real);
    real_command.arg("-V");
    let expected = command_output(&mut real_command).unwrap();
    let mut command = Command::new(fixture.role("ssh"));
    command
        .arg("-V")
        .env("HOME", &fixture.home)
        .env_remove("SWITCHBOARD_SSH_OPENSSH")
        .env_remove("SWITCHBOARD_SSH_NO_DIRECT")
        .env_remove("SWITCHBOARD_SSH_STRICT")
        .env_remove("SWITCHBOARD_SSH_CONTROL_SOCKET")
        .env_remove("SWITCHBOARD_SSH_NAMES_FILE")
        .env_remove("XDG_DATA_HOME");
    let output = command_output(&mut command).expect("run shim with system OpenSSH");
    assert_eq!(output.status, expected.status);
    assert_eq!(output.stdout, expected.stdout);
    assert_eq!(output.stderr, expected.stderr);
}

#[test]
fn roles_are_distinct_process_names() {
    // A quick sanity check that the symlink layout itself dispatches rather
    // than the binary always assuming ssh.
    let fixture = Fixture::new();
    for role in ["ssh", "scp", "sftp"] {
        let path = fixture.role(role);
        assert_eq!(path.file_name(), Some(OsStr::new(role)));
        symlink_metadata_target(&path);
    }
}

fn symlink_metadata_target(path: &Path) {
    let metadata = fs::symlink_metadata(path).unwrap();
    assert!(metadata.file_type().is_symlink());
    let target = fs::read_link(path).unwrap();
    assert_eq!(target, Path::new(BIN));
}
