//! §7 OpenSSH version-floor matrix: probe, bundled fallback, override failure,
//! cache invalidation, and the Windows bridge gate.
//!
//! The shim module is private to the binary crate. This black-box suite drives
//! the real probe source through a tiny stand-in for the two shared contracts it
//! needs (`Role`, `PlanError`); every executable it runs is a fixture under the
//! test's temporary directory. No system `ssh` is ever invoked.

#![cfg(unix)]
#![allow(dead_code)]

use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use tempfile::TempDir;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Ssh,
    Scp,
    Sftp,
}

impl Role {
    fn program(self) -> &'static str {
        match self {
            Self::Ssh => "ssh",
            Self::Scp => "scp",
            Self::Sftp => "sftp",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PlanError {
    MissingOpenSsh,
    Recursion,
    Other(String),
}

#[path = "../src/sshshim/openssh.rs"]
mod openssh;

use openssh::{
    BridgePlatform, BridgeSupport, BridgeUnavailable, OpenSshVersion, Probe, Search,
    bridge_support, bridge_support_on, probe,
};

/// A `fork` from another test can inherit a fixture's write descriptor
/// between `fs::write` and the probe's `execve`, which fails with `ETXTBSY`.
/// Fixture tests therefore hold this gate for the whole test body.
static SERIAL: Mutex<()> = Mutex::new(());

struct Fixture {
    temp: TempDir,
    current_exe: PathBuf,
    _serial: MutexGuard<'static, ()>,
}

impl Fixture {
    fn new() -> Self {
        let serial = SERIAL.lock().unwrap_or_else(|poison| poison.into_inner());
        let temp = TempDir::new().expect("temp directory");
        let bin = temp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        let current_exe = bin.join("switchboard");
        fs::write(&current_exe, b"shim").unwrap();
        Self {
            temp,
            current_exe,
            _serial: serial,
        }
    }

    fn root(&self) -> &Path {
        self.temp.path()
    }

    fn bundled(&self) -> PathBuf {
        self.root().join("bundle/libexec/openssh")
    }

    fn script(&self, name: &str, banner: &str) -> PathBuf {
        self.script_with_counter(name, banner, None)
    }

    fn script_with_counter(&self, name: &str, banner: &str, counter: Option<&Path>) -> PathBuf {
        let path = self.root().join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut body = String::from("#!/bin/sh\n");
        body.push_str(&format!("printf '%s\\n' '{banner}' >&2\n"));
        if let Some(counter) = counter {
            body.push_str(&format!(
                "printf 'hit\\n' >> '{}'\n",
                counter.to_string_lossy()
            ));
        }
        body.push_str("exit 0\n");
        fs::write(&path, body).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn search<'a>(
        &'a self,
        override_value: Option<&'a OsStr>,
        defaults: &'a [PathBuf],
        bundled_dir: &'a Path,
    ) -> Search<'a> {
        Search {
            role: Role::Ssh,
            override_value,
            path: None,
            current_exe: &self.current_exe,
            defaults,
            bundled_dir,
        }
    }
}

fn hits(counter: &Path) -> usize {
    fs::read_to_string(counter)
        .map(|text| text.lines().count())
        .unwrap_or(0)
}

#[test]
fn system_client_at_floor_allows_bridge() {
    let fixture = Fixture::new();
    let system = fixture.script(
        "system/ssh",
        "OpenSSH_9.6p1 Ubuntu-3ubuntu13.5, OpenSSL 3.0.13",
    );
    let defaults = [system.clone()];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Ready {
            client: system,
            version: OpenSshVersion::new(9, 6),
            bundled: false,
        }
    );
}

#[test]
fn exact_7_3_is_the_floor() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_7.3p1, OpenSSL 1.0.2k");
    let defaults = [system.clone()];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Ready {
            client: system,
            version: OpenSshVersion::new(7, 3),
            bundled: false,
        }
    );
}

#[test]
fn a_usable_system_client_wins_over_the_bundle() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_10.0p1, OpenSSL 3.5.0");
    fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_9.9");
    let defaults = [system.clone()];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Ready {
            client: system,
            version: OpenSshVersion::new(10, 0),
            bundled: false,
        }
    );
}

#[test]
fn old_system_client_uses_the_bundled_client() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_7.2p2, OpenSSL 1.0.2g");
    let bundled_client = fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_8.9p1");
    let defaults = [system];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Ready {
            client: bundled_client,
            version: OpenSshVersion::new(8, 9),
            bundled: true,
        }
    );
}

#[test]
fn old_system_client_without_bundle_is_unavailable() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_7.2p2, OpenSSL 1.0.2g");
    let defaults = [system];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Unavailable(BridgeUnavailable::TooOld(OpenSshVersion::new(7, 2)))
    );
}

#[test]
fn unparsable_system_client_uses_the_bundled_client() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "not a version banner");
    let bundled_client = fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_9.9");
    let defaults = [system];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Ready {
            client: bundled_client,
            version: OpenSshVersion::new(9, 9),
            bundled: true,
        }
    );
}

#[test]
fn unparsable_system_client_without_bundle_is_unavailable() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "not a version banner");
    let defaults = [system];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Unavailable(BridgeUnavailable::Unparsable)
    );
}

#[test]
fn no_client_is_unavailable_not_a_hard_failure() {
    let fixture = Fixture::new();
    let bundled = fixture.bundled();
    let support = bridge_support(&fixture.search(None, &[], &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Unavailable(BridgeUnavailable::NoClient)
    );
}

#[test]
fn old_bundled_client_does_not_rescue_an_old_system_client() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_7.2p2");
    fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_7.1p2");
    let defaults = [system];
    let bundled = fixture.bundled();
    let support =
        bridge_support(&fixture.search(None, &defaults, &bundled)).expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Unavailable(BridgeUnavailable::TooOld(OpenSshVersion::new(7, 2)))
    );
}

#[test]
fn invalid_override_is_a_hard_failure_never_a_bundled_fallback() {
    let fixture = Fixture::new();
    let system = fixture.script("system/ssh", "OpenSSH_9.6p1");
    fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_9.6p1");
    let defaults = [system];
    let bundled = fixture.bundled();
    let missing = fixture.root().join("missing/ssh");
    let result = bridge_support(&fixture.search(Some(missing.as_os_str()), &defaults, &bundled));
    assert!(matches!(result, Err(PlanError::MissingOpenSsh)));
}

#[test]
fn self_override_is_recursion_even_with_a_bundled_client() {
    let fixture = Fixture::new();
    fixture.script("bundle/libexec/openssh/ssh", "OpenSSH_9.6p1");
    let defaults = [];
    let bundled = fixture.bundled();
    let result =
        bridge_support(&fixture.search(Some(fixture.current_exe.as_os_str()), &defaults, &bundled));
    assert!(matches!(result, Err(PlanError::Recursion)));
}

#[test]
fn windows_gate_disables_bridge_before_any_probe() {
    let fixture = Fixture::new();
    let counter = fixture.root().join("hits");
    let system = fixture.script_with_counter(
        "system/ssh",
        "OpenSSH_9.6p1, OpenSSL 3.0.13",
        Some(&counter),
    );
    let defaults = [system];
    let bundled = fixture.bundled();
    let support = bridge_support_on(
        &fixture.search(None, &defaults, &bundled),
        BridgePlatform::Windows,
    )
    .expect("probe decision");
    assert_eq!(
        support,
        BridgeSupport::Unavailable(BridgeUnavailable::Platform)
    );
    assert_eq!(hits(&counter), 0, "the Windows gate ran the client");
}

#[test]
fn probe_is_cached_and_invalidated_by_mtime_and_size() {
    let fixture = Fixture::new();
    let counter = fixture.root().join("hits");
    let ssh = fixture.script_with_counter(
        "system/ssh",
        "OpenSSH_9.6p1, OpenSSL 3.0.13",
        Some(&counter),
    );
    let expected = Probe::Version(OpenSshVersion::new(9, 6));
    assert_eq!(probe(&ssh), expected);
    assert_eq!(hits(&counter), 1, "first probe must execute the client");
    assert_eq!(probe(&ssh), expected);
    assert_eq!(hits(&counter), 1, "cache hit executed the client again");

    let file = fs::OpenOptions::new().write(true).open(&ssh).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(SystemTime::now() + Duration::from_secs(60)))
        .unwrap();
    drop(file);
    assert_eq!(probe(&ssh), expected);
    assert_eq!(hits(&counter), 2, "mtime change must miss the cache");

    fixture.script_with_counter("system/ssh", "OpenSSH_7.2p2", Some(&counter));
    assert_eq!(probe(&ssh), Probe::Version(OpenSshVersion::new(7, 2)));
    assert_eq!(hits(&counter), 3, "size change must miss the cache");
}
