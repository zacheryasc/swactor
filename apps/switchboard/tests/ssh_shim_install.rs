//! Black-box install/uninstall and bundle-layout tests.
//!
//! The installer only touches its own bundle files: these tests put sentinel
//! user data beside the bundle and in `~/.ssh`, then compare it before/after.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use swactor_process::command_output;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_switchboard");

struct Home {
    temp: TempDir,
    home: PathBuf,
}

impl Home {
    fn new() -> Self {
        let temp = TempDir::new().expect("temp directory");
        let home = temp.path().join("home");
        fs::create_dir_all(home.join(".ssh")).unwrap();
        fs::write(home.join(".ssh").join("config"), b"Host home\n").unwrap();
        fs::write(home.join(".ssh").join("known_hosts"), b"key\n").unwrap();
        fs::write(home.join(".ssh").join("id_ed25519"), b"private").unwrap();
        fs::set_permissions(
            home.join(".ssh").join("id_ed25519"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        Self { temp, home }
    }

    fn root(&self) -> PathBuf {
        self.temp.path().to_path_buf()
    }

    fn switchboard(&self, args: &[&str]) -> Output {
        let mut command = Command::new(BIN);
        command.args(args).env("HOME", &self.home);
        command_output(&mut command).expect("run switchboard")
    }
}

fn fixture_bundle(root: &Path, binary: Option<&Path>) -> PathBuf {
    let bundle = root.join("bundle");
    fs::create_dir_all(bundle.join("bin")).unwrap();
    let destination = bundle.join("bin").join("switchboard");
    match binary {
        Some(binary) => {
            if fs::hard_link(binary, &destination).is_err() {
                fs::copy(binary, &destination).unwrap();
            }
        }
        None => {
            fs::write(&destination, b"fake-switchboard").unwrap();
            fs::set_permissions(&destination, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    fs::create_dir_all(bundle.join("share")).unwrap();
    fs::write(bundle.join("share/sshd_config.template"), b"template\n").unwrap();
    fs::write(bundle.join("share/known_hosts.managed"), b"").unwrap();
    fs::create_dir_all(bundle.join("licenses")).unwrap();
    fs::write(bundle.join("licenses/OpenSSH-LICENSE"), b"license\n").unwrap();
    fs::write(
        bundle.join("BUILD-INFO.json"),
        b"{\"schema\":1,\"components\":[]}\n",
    )
    .unwrap();
    bundle
}

fn ssh_snapshot(directory: &Path) -> Vec<(String, Vec<u8>, i64, u32)> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let metadata = fs::metadata(&path).unwrap();
        entries.push((
            entry.file_name().to_string_lossy().into_owned(),
            fs::read(&path).unwrap(),
            metadata.mtime() * 1_000_000_000 + metadata.mtime_nsec(),
            metadata.permissions().mode(),
        ));
    }
    entries.sort();
    entries
}

fn inode(path: &Path) -> u64 {
    fs::metadata(path).unwrap().ino()
}

#[test]
fn user_install_round_trip_keeps_ssh_state_and_foreign_files() {
    let environment = Home::new();
    let source = fixture_bundle(&environment.root(), Some(Path::new(BIN)));
    let helpers = ["sshd-session", "sshd-auth"];
    fs::create_dir_all(source.join("libexec/openssh")).unwrap();
    for name in helpers {
        let path = source.join("libexec/openssh").join(name);
        fs::write(&path, name).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let ssh_dir = environment.home.join(".ssh");
    let ssh_directory_before = fs::metadata(&ssh_dir).unwrap().modified().unwrap();
    let ssh_before = ssh_snapshot(&ssh_dir);
    let output = environment.switchboard(&[
        "install",
        "--user",
        "--from",
        source.join("bin/switchboard").to_str().unwrap(),
    ]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let root = environment.home.join(".local/share/switchboard/client");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!(
            "export PATH=\"{}:$PATH\"",
            root.join("bin").display()
        )),
        "{stdout}"
    );
    assert!(root.join("share/sshd_config.template").is_file());
    for name in helpers {
        let path = root.join("libexec/openssh").join(name);
        assert_eq!(fs::read_to_string(&path).unwrap(), name);
        assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o755);
    }
    assert!(root.join("licenses/OpenSSH-LICENSE").is_file());
    assert!(root.join("BUILD-INFO.json").is_file());
    let binary = root.join("bin/switchboard");
    for role in ["ssh", "scp", "sftp"] {
        let link = root.join("bin").join(role);
        assert!(link.is_file(), "{role} missing");
        assert_eq!(inode(&binary), inode(&link), "{role} is not a hardlink");
    }

    let fake = environment.root().join("fake-ssh");
    let record = environment.root().join("record");
    fs::write(
        &fake,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SWITCHBOARD_FAKE_RECORD\"\nexit 3\n",
    )
    .unwrap();
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
    let installed_ssh = root.join("bin/ssh");
    let mut command = Command::new(&installed_ssh);
    command
        .arg("-V")
        .env("SWITCHBOARD_SSH_OPENSSH", &fake)
        .env("SWITCHBOARD_FAKE_RECORD", &record);
    let output = command_output(&mut command).unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(fs::read_to_string(&record).unwrap(), "-V\n");

    let sentinel = root.join("operator-note");
    fs::write(&sentinel, b"keep me").unwrap();
    let mut command = Command::new(root.join("bin/switchboard"));
    command
        .args(["uninstall", "--user"])
        .env("HOME", &environment.home);
    let output = command_output(&mut command).unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(!binary.exists());
    assert!(!root.join("share").exists());
    assert!(!root.join("BUILD-INFO.json").exists());
    assert!(sentinel.is_file(), "uninstall deleted a foreign file");
    assert_eq!(ssh_before, ssh_snapshot(&ssh_dir));
    assert_eq!(
        ssh_directory_before,
        fs::metadata(&ssh_dir).unwrap().modified().unwrap(),
        "~/.ssh directory mtime changed"
    );
}

#[test]
fn portable_install_repairs_links_and_uninstall_removes_only_bundle_files() {
    let environment = Home::new();
    let bundle = fixture_bundle(&environment.root(), None);
    let output = environment.switchboard(&[
        "install",
        "--portable",
        "--prefix",
        bundle.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Portable bundle is ready"), "{stdout}");
    let binary = bundle.join("bin/switchboard");
    assert_eq!(inode(&binary), inode(&bundle.join("bin/ssh")));
    let foreign = bundle.join("README.local");
    fs::write(&foreign, b"not ours").unwrap();
    let output = environment.switchboard(&[
        "uninstall",
        "--portable",
        "--prefix",
        bundle.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(!binary.exists());
    assert!(!bundle.join("share").exists());
    assert!(
        foreign.is_file(),
        "portable uninstall deleted a foreign file"
    );

    let not_a_bundle = environment.root().join("plain");
    fs::create_dir_all(&not_a_bundle).unwrap();
    fs::write(not_a_bundle.join("keep"), b"keep").unwrap();
    let output = environment.switchboard(&[
        "uninstall",
        "--portable",
        "--prefix",
        not_a_bundle.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(not_a_bundle.join("keep").is_file());
}

#[test]
fn install_usage_errors_exit_two_without_touching_disk() {
    let environment = Home::new();
    for args in [
        vec!["install"],
        vec!["install", "--bogus"],
        vec!["install", "--user", "--system"],
        vec!["uninstall", "--from", "/tmp"],
    ] {
        let output = environment.switchboard(&args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}: {output:?}");
        assert!(
            !environment.home.join(".local").exists(),
            "usage error created an install"
        );
    }
}

// System layout (bundle under libexec, links in a separate shim-only bin) is
// exercised with temporary directories in `sshshim::install` unit tests; a
// black-box run would write /usr/local and must never be part of the suite.
