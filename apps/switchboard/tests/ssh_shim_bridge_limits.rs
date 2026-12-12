//! Black-box bridge teardown checks that do not need a live peer.
//!
//! Session admission and deadlines are covered by the in-process
//! `sshshim::bridge` fixture, which has no listener and no network. This file
//! drives the real binary's hidden `proxy` role far enough to prove that a
//! failed bridge preflight is a hard failure and removes its session key.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use swactor_process::command_output;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_switchboard");

#[test]
fn failed_bridge_preflight_is_hard_and_removes_the_session_key() {
    let temp = TempDir::new().expect("temp directory");
    let key = temp.path().join("session.key");
    fs::write(&key, b"not a private key").unwrap();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();

    let mut command = Command::new(BIN);
    command
        .env("HOME", temp.path())
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .arg("proxy")
        .arg("--target")
        .arg("not-a-node-key")
        .arg("--key")
        .arg(&key);
    let output = command_output(&mut command).expect("run switchboard proxy");

    assert_eq!(output.status.code(), Some(255));
    assert!(
        !key.exists(),
        "failed bridge preflight leaked its session key"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("switchboard bridge:"),
        "unexpected stderr: {stderr}"
    );
}
