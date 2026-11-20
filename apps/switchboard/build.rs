use std::env;
use std::path::PathBuf;
use std::process::Command;

fn git(args: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(env::var_os("CARGO_MANIFEST_DIR").expect("Cargo manifest directory"))
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .output()
        .expect("Switchboard version requires Git at build time");
    assert!(
        output.status.success(),
        "cannot determine Switchboard source version: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("Git output must be UTF-8")
}

fn main() {
    // A deliberately absent input makes Cargo refresh Git state on every build,
    // including commits, worktree switches, and edits outside this package.
    let check = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo output directory"))
        .join("always-check-git-version");
    println!("cargo::rerun-if-changed={}", check.display());
    assert_eq!(
        git(&["rev-parse", "--show-object-format"]).trim(),
        "sha256",
        "Switchboard version requires a native SHA-256 Git repository"
    );
    let commit = git(&["rev-parse", "--verify", "HEAD^{commit}"]);
    let commit = commit.trim();
    assert!(
        commit.len() == 64 && commit.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "expected a full SHA-256 Git commit ID"
    );
    let dirty = !git(&["status", "--porcelain=v1", "--untracked-files=normal"]).is_empty();
    println!("cargo::rustc-env=SWITCHBOARD_GIT_COMMIT={commit}");
    println!("cargo::rustc-env=SWITCHBOARD_GIT_DIRTY={}", u8::from(dirty));
    println!(
        "cargo::rustc-env=SWITCHBOARD_VERSION={commit}{}",
        if dirty { "-dirty" } else { "" }
    );
}
