//! Black-box reproducibility tests for `cargo xtask switchboard-bundle`.
//!
//! The test builds the xtask binary once and then runs it directly, so parallel
//! tests do not queue on Cargo's artifact lock.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::LazyLock;

use swactor_process::command_output;
use switchboard_ssh_shim_support::openssh::bundled_sshd;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_switchboard");
const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn cargo() -> std::ffi::OsString {
    std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into())
}

fn target_directory() -> PathBuf {
    match std::env::var_os("CARGO_TARGET_DIR") {
        Some(directory) => {
            let directory = PathBuf::from(directory);
            if directory.is_absolute() {
                directory
            } else {
                Path::new(WORKSPACE).join(directory)
            }
        }
        None => Path::new(WORKSPACE).join("target"),
    }
}

fn xtask() -> &'static Path {
    static XTASK: LazyLock<PathBuf> = LazyLock::new(|| {
        let binary = target_directory().join("debug").join("xtask");
        if binary.is_file() && binary_is_current(&binary) {
            return binary;
        }
        let mut command = Command::new(cargo());
        command
            .current_dir(WORKSPACE)
            .args(["build", "--quiet", "--locked", "-p", "xtask"]);
        let output = command_output(&mut command).expect("build xtask");
        assert!(
            output.status.success(),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(binary.is_file(), "{} missing", binary.display());
        binary
    });
    XTASK.as_path()
}

fn binary_is_current(binary: &Path) -> bool {
    let Ok(modified) = fs::metadata(binary).and_then(|metadata| metadata.modified()) else {
        return false;
    };
    newest_source_mtime(Path::new(WORKSPACE).join("xtask").as_path())
        .is_none_or(|source| modified >= source)
}

fn newest_source_mtime(directory: &Path) -> Option<std::time::SystemTime> {
    let mut newest: Option<std::time::SystemTime> = None;
    for entry in fs::read_dir(directory).ok()? {
        let entry = entry.ok()?;
        let path = entry.path();
        let metadata = fs::metadata(&path).ok()?;
        let candidate = if metadata.is_dir() {
            newest_source_mtime(&path)
        } else {
            metadata.modified().ok()
        };
        if let Some(candidate) = candidate {
            newest = Some(newest.map_or(candidate, |newest| newest.max(candidate)));
        }
    }
    newest
}

fn bundle_at(
    out: &Path,
    with_openssh: Option<&Path>,
    binary: &Path,
    source_date_epoch: Option<&str>,
) -> Output {
    let mut command = Command::new(xtask());
    command
        .current_dir(WORKSPACE)
        .env_remove("SOURCE_DATE_EPOCH")
        .env_remove("SWITCHBOARD_BUNDLE_BINARY")
        .args(["switchboard-bundle", "--target", "test-triple", "--out"])
        .arg(out)
        .arg("--binary")
        .arg(binary);
    if let Some(directory) = with_openssh {
        command.arg("--with-openssh").arg(directory);
    }
    if let Some(epoch) = source_date_epoch {
        command.env("SOURCE_DATE_EPOCH", epoch);
    }
    command_output(&mut command).expect("run xtask switchboard-bundle")
}

fn snapshot(root: &Path) -> Vec<(String, Vec<u8>, i64, u32)> {
    fn walk(root: &Path, directory: &Path, entries: &mut Vec<(String, Vec<u8>, i64, u32)>) {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let modified = metadata.mtime() * 1_000_000_000 + metadata.mtime_nsec();
            let mode = metadata.permissions().mode();
            if metadata.is_dir() {
                entries.push((format!("{relative}/"), Vec::new(), modified, mode));
                walk(root, &path, entries);
            } else {
                entries.push((relative, fs::read(&path).unwrap(), modified, mode));
            }
        }
    }
    let mut entries = Vec::new();
    walk(root, root, &mut entries);
    entries.sort();
    entries
}

#[test]
fn two_bundles_are_identical_and_layout_is_complete() {
    let temp = TempDir::new().unwrap();
    let first = temp.path().join("bundle-1");
    let second = temp.path().join("bundle-2");
    for out in [&first, &second] {
        let output = bundle_at(out, None, Path::new(BIN), None);
        assert!(
            output.status.success(),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(snapshot(&first), snapshot(&second), "bundles differ");
    for path in [
        "bin/switchboard",
        "share/sshd_config.template",
        "share/known_hosts.managed",
        "licenses/OpenSSH-LICENSE",
        "BUILD-INFO.json",
    ] {
        assert!(first.join(path).is_file(), "missing {path}");
    }
    for role in ["ssh", "scp", "sftp"] {
        let link = first.join("bin").join(role);
        assert!(link.is_file());
        assert_eq!(
            fs::metadata(first.join("bin/switchboard")).unwrap().ino(),
            fs::metadata(link).unwrap().ino(),
            "{role} must be a hardlink"
        );
    }
    assert!(!first.join("libexec").exists(), "OpenSSH was not requested");
    assert_eq!(bundled_sshd(&first.join("bin/switchboard")), None);
    let info: serde_json::Value =
        serde_json::from_slice(&fs::read(first.join("BUILD-INFO.json")).unwrap()).unwrap();
    assert_eq!(info["target"], "test-triple");
    assert_eq!(info["source_date_epoch"], 0);
    let components = info["components"].as_array().unwrap();
    assert!(components.len() >= 7, "{components:?}");
    let mut paths: Vec<_> = components
        .iter()
        .map(|component| {
            let path = component["path"].as_str().unwrap();
            assert!(
                first.join(path).is_file(),
                "hashed component {path} missing"
            );
            let hash = component["sha256"].as_str().unwrap();
            assert_eq!(hash.len(), 64, "bad hash for {path}");
            assert!(hash.bytes().all(|byte| byte.is_ascii_hexdigit()));
            path
        })
        .collect();
    let sorted = {
        let mut sorted = paths.clone();
        sorted.sort();
        sorted
    };
    assert_eq!(paths, sorted, "component list must be sorted");
    paths.dedup();
    assert!(paths.contains(&"bin/switchboard"));
    assert!(paths.contains(&"share/sshd_config.template"));
    assert!(!paths.contains(&"BUILD-INFO.json"));
}

#[test]
fn bundled_openssh_is_optional_but_complete_when_supplied() {
    let temp = TempDir::new().unwrap();
    let openssh = temp.path().join("openssh");
    fs::create_dir_all(&openssh).unwrap();
    for name in ["ssh", "scp", "sftp", "sshd", "sftp-server"] {
        fs::write(openssh.join(name), format!("openssh-{name}")).unwrap();
        fs::set_permissions(openssh.join(name), fs::Permissions::from_mode(0o755)).unwrap();
    }
    fs::create_dir(openssh.join("libexec")).unwrap();
    fs::write(openssh.join("libexec/sshd-session"), b"session").unwrap();
    fs::write(openssh.join("sshd-auth"), b"auth").unwrap();
    fs::write(openssh.join("LICENSE"), "OpenSSH license").unwrap();
    let out = temp.path().join("with-openssh");
    let output = bundle_at(&out, Some(&openssh), Path::new(BIN), None);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        bundled_sshd(&out.join("bin/switchboard")),
        Some(out.join("libexec/openssh/sshd"))
    );
    for name in ["ssh", "scp", "sftp", "sshd", "sftp-server"] {
        assert_eq!(
            fs::read_to_string(out.join("libexec/openssh").join(name)).unwrap(),
            format!("openssh-{name}")
        );
    }
    assert_eq!(
        fs::read_to_string(out.join("licenses/OpenSSH-LICENSE")).unwrap(),
        "OpenSSH license"
    );

    let info: serde_json::Value =
        serde_json::from_slice(&fs::read(out.join("BUILD-INFO.json")).unwrap()).unwrap();
    for (name, content) in [("sshd-session", "session"), ("sshd-auth", "auth")] {
        let relative = format!("libexec/openssh/{name}");
        let path = out.join(&relative);
        assert_eq!(fs::read_to_string(&path).unwrap(), content);
        let metadata = fs::metadata(path).unwrap();
        assert_eq!(metadata.mode() & 0o777, 0o755);
        assert_eq!(metadata.mtime(), 0);
        assert!(
            info["components"]
                .as_array()
                .unwrap()
                .iter()
                .any(|component| component["path"] == relative)
        );
    }

    let incomplete = temp.path().join("incomplete-openssh");
    fs::create_dir_all(&incomplete).unwrap();
    fs::write(incomplete.join("ssh"), "ssh").unwrap();
    let out = temp.path().join("missing-parts");
    let output = bundle_at(&out, Some(&incomplete), Path::new(BIN), None);
    assert!(!output.status.success(), "partial OpenSSH must fail");
    assert!(!out.join("BUILD-INFO.json").exists());

    let missing_binary = temp.path().join("missing-binary");
    let output = bundle_at(
        &temp.path().join("missing-binary-out"),
        None,
        &missing_binary,
        None,
    );
    assert!(
        !output.status.success(),
        "missing switchboard binary must fail"
    );
}

#[test]
fn source_date_epoch_normalizes_mtimes() {
    let temp = TempDir::new().unwrap();
    let out = temp.path().join("bundle");
    let output = bundle_at(&out, None, Path::new(BIN), Some("1700000000"));
    assert!(output.status.success(), "{output:?}");
    let mtimes: Vec<i64> = snapshot(&out)
        .into_iter()
        .map(|(_, _, modified, _)| modified / 1_000_000_000)
        .collect();
    assert!(!mtimes.is_empty());
    assert!(
        mtimes.iter().all(|second| *second == 1_700_000_000),
        "{mtimes:?}"
    );
}
