use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const CI_STAMP_SCHEMA: u32 = 1;

/// Default gate: one generated program per fuzz language, and a short
/// production-fleet regression. Heavy fuzzing remains available via `--heavy`.
const SANITY_TEST_ENV: &[(&str, &str)] = &[
    ("SWACTOR_FUZZ_CASES", "1"),
    ("DISTRIBUTION_FUZZ_CASES", "1"),
    ("DATA_PLANE_FUZZ_CASES", "1"),
    ("ENGINE_FUZZ_CASES", "1"),
    ("TELEMETRY_FUZZ_CASES", "1"),
    ("TRANSPORT_FUZZ_CASES", "1"),
    ("DASHBOARD_FUZZ_CASES", "1"),
    ("IROH_DRIVER_FUZZ_CASES", "1"),
    ("SWITCHBOARD_COMPONENT_FUZZ_CASES", "1"),
    ("SWITCHBOARD_COPY_FUZZ_CASES", "1"),
    ("SWITCHBOARD_FILES_FUZZ_CASES", "1"),
    ("SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES", "1"),
    ("PROCESS_FUZZ_CASES", "1"),
    ("SWACTOR_MACHINE_HISTORY_CASES", "8"),
    ("SWITCHBOARD_FLEET_PROFILE", "generated"),
    ("SWITCHBOARD_FLEET_STEPS", "1"),
    ("SWITCHBOARD_FLEET_SECONDS", "90"),
];

struct TestStep {
    label: &'static str,
    args: &'static [&'static str],
}

const TEST_STEPS: &[TestStep] = &[
    TestStep {
        label: "native Rust tests (180s per-test timeout)",
        args: &[
            "nextest",
            "run",
            "--locked",
            "--workspace",
            "--all-features",
            "--exclude",
            "python",
        ],
    },
    TestStep {
        label: "all Rust doctests",
        args: &[
            "test",
            "--locked",
            "--workspace",
            "--all-features",
            "--doc",
            "--exclude",
            "python",
            "--exclude",
            "wasm-runtime",
        ],
    },
];

fn cargo_bin() -> String {
    option_env!("CARGO")
        .map(str::to_string)
        .unwrap_or_else(|| "cargo".to_string())
}

fn remove_inherited_build_context(command: &mut Command) {
    for (name, _) in std::env::vars_os() {
        let name_text = name.to_string_lossy();
        let package_scoped = name_text.starts_with("CARGO_PKG_")
            || name_text.starts_with("CARGO_FEATURE_")
            || name_text.starts_with("CARGO_CFG_")
            || name_text.starts_with("DEP_");
        let build_scoped = matches!(
            name_text.as_ref(),
            "CARGO_BIN_NAME"
                | "CARGO_CRATE_NAME"
                | "CARGO_MANIFEST_DIR"
                | "CARGO_MANIFEST_PATH"
                | "CARGO_PRIMARY_PACKAGE"
                | "DEBUG"
                | "HOST"
                | "NUM_JOBS"
                | "OPT_LEVEL"
                | "OUT_DIR"
                | "PROFILE"
                | "PYO3_ENVIRONMENT_SIGNATURE"
                | "TARGET"
        );
        if package_scoped || build_scoped {
            command.env_remove(name);
        }
    }
}

fn cargo_command() -> Command {
    let mut command = Command::new(cargo_bin());
    remove_inherited_build_context(&mut command);
    // Build the retained extension against its supported local interpreter,
    // rather than a system Python newer than the bundled pyo3 supports.
    let python = workspace_root().join("crates/bindings/python/.venv/bin/python");
    if python.is_file() {
        command.env("PYO3_PYTHON", python);
    }
    command
}

pub fn print_usage() {
    println!(
        "\
USAGE: cargo xtask <command>

COMMANDS:
  demo [--port n] [--nodes n] [--docker]
                      Run the visual provisioning-reconciler demo.
  check-telemetry-isolation
                      Verify no frame types appear in control-plane modules.
  check-switchboard-session
                      Check the Lean shell and file copy proofs and shared histories.
  lint                Run compiler contracts, Python timeout policy, and Clippy.
  test [--heavy]      Run native Rust tests/doctests, compiler contracts, embedded
                      Python tests, and extension actor tests using the Python .venv.
                      Default: one fuzz case per language, fleet campaign <= 300s.
                      --heavy: normal fuzz counts and the full fleet deadline.
                      Run `cargo lint` separately for strict Clippy checks.
  ci [--allow-dirty] [--heavy]
                      Run format, Lean Switchboard verification, lint, and test; write
                      target/ci/<commit>.json. --allow-dirty records a stamp the
                      pre-push hook will reject. --heavy records the full fuzz run.
  ci --install-hook   Install the pre-push hook that verifies a clean, green
                      ci stamp exists for every pushed commit.
  ci --verify <sha>   Check the ci stamp for one commit (used by the hook).
  switchboard-bundle --target TRIPLE --out DIR [--with-openssh DIR] [--binary PATH]
                      Build a reproducible ssh/scp/sftp client bundle."
    );
}

fn run_step(step: &TestStep, sanity: bool) -> bool {
    let mut args = step.args.to_vec();
    if sanity && step.args.first() == Some(&"nextest") {
        args.insert(2, "--profile");
        args.insert(3, "sanity");
    }
    println!("\n=== {} ===", step.label);
    println!("    cargo {}", args.join(" "));
    println!();

    let mut command = cargo_command();
    command.args(&args);
    if sanity && step.args.first() == Some(&"nextest") {
        command.envs(SANITY_TEST_ENV.iter().copied());
        println!(
            "    sanity budget: one fuzz case per language, eight Machine histories per campaign, one generated fleet case (<= 90s)"
        );
    }
    match swactor_process::command_status(&mut command) {
        Ok(status) => status.success(),
        Err(error) => {
            eprintln!("Failed to execute cargo: {error}");
            false
        }
    }
}

pub fn run_tests(heavy: bool) -> ExitCode {
    exit_code(tests_ok(!heavy))
}

fn tests_ok(sanity: bool) -> bool {
    let start = Instant::now();
    let Some(python) = PythonTestTools::discover() else {
        return false;
    };
    if !nextest_available() {
        return false;
    }
    if !check_telemetry_isolation() || !check_python_timing_policy() {
        return false;
    }
    for (index, step) in TEST_STEPS.iter().enumerate() {
        if !run_step(step, sanity) {
            eprintln!(
                "\n--- FAILED after {:.1}s ({index} passed, 1 failed) ---",
                start.elapsed().as_secs_f64()
            );
            return false;
        }
    }
    if !python.run_embedded() {
        eprintln!(
            "\n--- FAILED after {:.1}s (embedded Python tests failed) ---",
            start.elapsed().as_secs_f64()
        );
        return false;
    }
    if !python.run() {
        eprintln!(
            "\n--- FAILED after {:.1}s (Python actor tests failed) ---",
            start.elapsed().as_secs_f64()
        );
        return false;
    }

    println!(
        "\n--- All {} step(s) passed in {:.1}s ---",
        TEST_STEPS.len() + 2,
        start.elapsed().as_secs_f64()
    );
    true
}

fn run_compiler_contracts(root: &Path) -> Result<(), String> {
    println!("\n=== compiler policy contracts ===");
    let status = swactor_process::command_status(cargo_command().current_dir(root).args([
        "test",
        "--locked",
        "-p",
        "actor-control-flow-lint-tests",
        "--test",
        "contracts",
    ]))
    .map_err(|error| format!("Failed to execute compiler policy contracts: {error}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("Compiler policy contracts failed: {status}"))
    }
}

fn check_python_timing_policy() -> bool {
    let policy = workspace_root().join("tools/timeout-policy.py");
    swactor_process::command_status(Command::new("python3").arg(policy))
        .is_ok_and(|status| status.success())
}

pub fn run_session_model() -> ExitCode {
    exit_code(check_session_model())
}

fn check_session_model() -> bool {
    ["SessionAuthority.lean", "FileCopy.lean"]
        .into_iter()
        .all(|model| {
            let mut lean = Command::new("lean");
            lean.current_dir(workspace_root().join("apps/switchboard/verification"))
                .args(["-DwarningAsError=true", "--run", model]);
            match swactor_process::command_status(&mut lean) {
                Ok(status) => status.success(),
                Err(error) => {
                    eprintln!(
                        "Switchboard model {model}: install Lean via elan, then retry: {error}"
                    );
                    false
                }
            }
        })
}

pub fn run_lint() -> ExitCode {
    exit_code(lint_ok())
}

fn lint_ok() -> bool {
    if let Err(error) = run_compiler_contracts(&workspace_root()) {
        eprintln!("{error}");
        return false;
    }
    if !check_python_timing_policy() {
        return false;
    }

    let root = workspace_root();
    // Clippy installs its own RUSTC_WORKSPACE_WRAPPER; it cannot run the
    // actor driver. Check the real workspace with each driver independently.
    for driver in ["check", "clippy"] {
        let mut command = cargo_command();
        command.current_dir(&root).args([
            driver,
            "--locked",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--keep-going",
        ]);
        if driver == "check" {
            command.env(
                "RUSTC_WORKSPACE_WRAPPER",
                root.join("tools/actor-control-flow-lint/workspace-rustc.py"),
            );
        }
        println!("\n=== workspace {driver} ===");
        match swactor_process::command_status(&mut command) {
            Ok(status) if status.success() => (),
            Ok(_) => return false,
            Err(error) => {
                eprintln!("Failed to execute cargo {driver}: {error}");
                return false;
            }
        }
    }
    true
}

fn exit_code(ok: bool) -> ExitCode {
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

pub fn run_ci(args: &[String]) -> ExitCode {
    let args = args.iter().map(String::as_str).collect::<Vec<_>>();
    match args.as_slice() {
        [] => run_ci_gate(false, false),
        ["--allow-dirty"] => run_ci_gate(true, false),
        ["--heavy"] => run_ci_gate(false, true),
        ["--allow-dirty", "--heavy"] | ["--heavy", "--allow-dirty"] => run_ci_gate(true, true),
        ["--install-hook"] => install_pre_push_hook(),
        ["--verify", commit] => verify_ci_stamp(commit),
        _ => {
            eprintln!(
                "usage: cargo xtask ci [--allow-dirty] [--heavy] | --install-hook | --verify <commit>"
            );
            ExitCode::from(2)
        }
    }
}

fn run_ci_gate(allow_dirty: bool, heavy: bool) -> ExitCode {
    let root = workspace_root();
    let commit = match git_output(&root, &["rev-parse", "HEAD"]) {
        Ok(commit) => commit,
        Err(error) => {
            eprintln!("cargo xtask ci: {error}");
            return ExitCode::FAILURE;
        }
    };
    let dirty = match git_output(&root, &["status", "--porcelain"]) {
        Ok(status) => !status.is_empty(),
        Err(error) => {
            eprintln!("cargo xtask ci: {error}");
            return ExitCode::FAILURE;
        }
    };
    if dirty && !allow_dirty {
        eprintln!(
            "cargo xtask ci: working tree is dirty; commit first, or pass --allow-dirty to \
             record a stamp the pre-push hook will reject"
        );
        return ExitCode::from(1);
    }
    if dirty {
        eprintln!(
            "cargo xtask ci: WARNING: dirty tree; this stamp will not pass the pre-push hook"
        );
    }

    let started = Instant::now();
    let started_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or_default();
    let mut steps = Vec::new();

    let format_ok = ci_step("format", &mut steps, || {
        swactor_process::command_status(cargo_command().args(["fmt", "--all", "--", "--check"]))
            .is_ok_and(|status| status.success())
    });
    let model_ok = format_ok && ci_step("switchboard-session", &mut steps, check_session_model);
    let lint_ok = model_ok && ci_step("lint", &mut steps, lint_ok);
    let test_ok = lint_ok && ci_step("test", &mut steps, || tests_ok(!heavy));
    let ok = format_ok && model_ok && lint_ok && test_ok;

    let stamp = serde_json::json!({
        "schema": CI_STAMP_SCHEMA,
        "commit": commit,
        "clean": !dirty,
        "ok": ok,
        "started_unix": started_unix,
        "seconds": started.elapsed().as_secs_f64(),
        "profile": if heavy { "heavy" } else { "sanity" },
        "steps": steps,
    });
    let path = ci_stamp_path(&root, &commit);
    if let Some(parent) = path.parent()
        && let Err(error) = fs::create_dir_all(parent)
    {
        eprintln!("cargo xtask ci: create {}: {error}", parent.display());
        return ExitCode::FAILURE;
    }
    let rendered = match serde_json::to_string_pretty(&stamp) {
        Ok(rendered) => rendered,
        Err(error) => {
            eprintln!("cargo xtask ci: encode stamp: {error}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = fs::write(&path, format!("{rendered}\n")) {
        eprintln!("cargo xtask ci: write {}: {error}", path.display());
        return ExitCode::FAILURE;
    }

    println!(
        "\n=== ci: {} after {:.1}s; stamp {} ===",
        if ok { "PASS" } else { "FAILED" },
        started.elapsed().as_secs_f64(),
        path.display()
    );
    exit_code(ok)
}

fn ci_step(name: &str, steps: &mut Vec<serde_json::Value>, run: impl FnOnce() -> bool) -> bool {
    println!("\n=== ci: {name} ===");
    let start = Instant::now();
    let ok = run();
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "=== ci: {name}: {} after {seconds:.1}s ===",
        if ok { "ok" } else { "FAILED" }
    );
    steps.push(serde_json::json!({"name": name, "ok": ok, "seconds": seconds}));
    ok
}

fn ci_stamp_path(root: &Path, commit: &str) -> PathBuf {
    root.join("target")
        .join("ci")
        .join(format!("{commit}.json"))
}

fn verify_ci_stamp(commit: &str) -> ExitCode {
    let root = workspace_root();
    let path = ci_stamp_path(&root, commit);
    let raw = match fs::read(&path) {
        Ok(raw) => raw,
        Err(error) => {
            eprintln!(
                "cargo xtask ci: no stamp for {commit} at {}: {error}\n\
                 run `cargo xtask ci` on that commit first",
                path.display()
            );
            return ExitCode::from(1);
        }
    };
    let stamp: serde_json::Value = match serde_json::from_slice(&raw) {
        Ok(stamp) => stamp,
        Err(error) => {
            eprintln!("cargo xtask ci: invalid stamp {}: {error}", path.display());
            return ExitCode::from(1);
        }
    };
    let schema = stamp.get("schema").and_then(serde_json::Value::as_u64);
    let stamped_commit = stamp.get("commit").and_then(serde_json::Value::as_str);
    let clean = stamp.get("clean").and_then(serde_json::Value::as_bool) == Some(true);
    let ok = stamp.get("ok").and_then(serde_json::Value::as_bool) == Some(true);

    let mut problems = Vec::new();
    if schema != Some(u64::from(CI_STAMP_SCHEMA)) {
        problems.push("unknown stamp schema");
    }
    if stamped_commit != Some(commit) {
        problems.push("stamp commit does not match");
    }
    if !clean {
        problems.push("stamp was recorded on a dirty tree");
    }
    if !ok {
        problems.push("stamp records a failed gate");
    }
    if problems.is_empty() {
        println!("ci: {commit} has a clean, green stamp");
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "cargo xtask ci: stamp for {commit} is not valid: {}; run `cargo xtask ci` on a clean commit",
            problems.join(", ")
        );
        ExitCode::from(1)
    }
}

fn install_pre_push_hook() -> ExitCode {
    let root = workspace_root();
    let source = root.join("tools/ci/pre-push");
    let content = match fs::read(&source) {
        Ok(content) => content,
        Err(error) => {
            eprintln!("cargo xtask ci: read {}: {error}", source.display());
            return ExitCode::FAILURE;
        }
    };
    let hooks = match git_output(&root, &["rev-parse", "--git-path", "hooks"]) {
        Ok(hooks) => {
            let hooks = PathBuf::from(hooks);
            if hooks.is_absolute() {
                hooks
            } else {
                root.join(hooks)
            }
        }
        Err(error) => {
            eprintln!("cargo xtask ci: {error}");
            return ExitCode::FAILURE;
        }
    };
    let target = hooks.join("pre-push");
    if target.exists() {
        if fs::read(&target).is_ok_and(|existing| existing == content) {
            println!("pre-push hook already installed at {}", target.display());
            return ExitCode::SUCCESS;
        }
        eprintln!(
            "cargo xtask ci: refusing to overwrite existing hook at {}",
            target.display()
        );
        return ExitCode::from(1);
    }
    if let Err(error) = fs::create_dir_all(&hooks) {
        eprintln!("cargo xtask ci: create {}: {error}", hooks.display());
        return ExitCode::FAILURE;
    }
    if let Err(error) = fs::write(&target, &content) {
        eprintln!("cargo xtask ci: write {}: {error}", target.display());
        return ExitCode::FAILURE;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(error) = fs::set_permissions(&target, fs::Permissions::from_mode(0o755)) {
            eprintln!(
                "cargo xtask ci: make {} executable: {error}",
                target.display()
            );
            return ExitCode::FAILURE;
        }
    }
    println!("installed pre-push hook at {}", target.display());
    ExitCode::SUCCESS
}

fn git_output(root: &Path, args: &[&str]) -> Result<String, String> {
    let mut command = Command::new("git");
    command.current_dir(root).args(args);
    let output = swactor_process::command_output(&mut command)
        .map_err(|error| format!("run git {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn nextest_available() -> bool {
    let available = swactor_process::command_status(
        cargo_command()
            .args(["nextest", "--version"])
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .is_ok_and(|status| status.success());
    if !available {
        eprintln!("cargo-nextest is required; install it from https://nexte.st/docs/installation/");
    }
    available
}

struct PythonTestTools {
    directory: PathBuf,
    maturin: PathBuf,
    python: PathBuf,
}

impl PythonTestTools {
    fn discover() -> Option<Self> {
        let directory = workspace_root().join("crates/bindings/python");
        let tools = Self {
            maturin: directory.join(".venv/bin/maturin"),
            python: directory.join(".venv/bin/python"),
            directory,
        };
        if tools.maturin.is_file() && tools.python.is_file() {
            Some(tools)
        } else {
            eprintln!(
                "Python test environment is missing; run `uv sync --project {}` first",
                tools.directory.display()
            );
            None
        }
    }

    fn run_embedded(&self) -> bool {
        println!("\n=== embedded Python tests (180s per-test timeout) ===");
        let mut command = cargo_command();
        command.current_dir(workspace_root()).args([
            "nextest",
            "run",
            "--locked",
            "-p",
            "python",
            "--no-default-features",
            "--features",
            "launcher",
        ]);
        command.env("PYO3_PYTHON", &self.python);
        #[cfg(target_os = "linux")]
        {
            let output = match swactor_process::command_output(Command::new(&self.python).args([
                "-c",
                "import sysconfig; print(sysconfig.get_config_var('LIBDIR') or '')",
            ])) {
                Ok(output) if output.status.success() => output,
                Ok(output) => {
                    eprintln!(
                        "Failed to query Python LIBDIR: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    return false;
                }
                Err(error) => {
                    eprintln!("Failed to query Python LIBDIR: {error}");
                    return false;
                }
            };
            let libdir = match std::str::from_utf8(&output.stdout) {
                Ok(libdir) if !libdir.trim().is_empty() => libdir.trim(),
                _ => {
                    eprintln!("Python sysconfig did not return a valid LIBDIR");
                    return false;
                }
            };
            let inherited = std::env::var_os("LD_LIBRARY_PATH");
            let paths = std::iter::once(PathBuf::from(libdir)).chain(
                inherited
                    .iter()
                    .flat_map(|paths| std::env::split_paths(paths)),
            );
            let library_path = match std::env::join_paths(paths) {
                Ok(paths) => paths,
                Err(error) => {
                    eprintln!("Failed to construct Python LD_LIBRARY_PATH: {error}");
                    return false;
                }
            };
            command.env("LD_LIBRARY_PATH", library_path);
        }
        match swactor_process::command_status(&mut command) {
            Ok(status) => status.success(),
            Err(error) => {
                eprintln!("Failed to execute embedded Python tests: {error}");
                false
            }
        }
    }

    fn run(&self) -> bool {
        println!("\n=== Python actor simulator tests ===");
        let mut build_command = Command::new(&self.maturin);
        remove_inherited_build_context(&mut build_command);
        let built = swactor_process::command_status(
            build_command
                .current_dir(&self.directory)
                .env("PYO3_PYTHON", &self.python)
                .env("VIRTUAL_ENV", self.directory.join(".venv"))
                .args(["develop", "--locked"]),
        )
        .is_ok_and(|status| status.success());
        if !built {
            return false;
        }
        swactor_process::command_status(
            Command::new(&self.python)
                .current_dir(&self.directory)
                .args([
                    "-m",
                    "pytest",
                    "-q",
                    "--timeout=60",
                    "../../../tests/test_python.py",
                ]),
        )
        .is_ok_and(|status| status.success())
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask must live directly under the workspace root")
        .to_path_buf()
}

/// Verify that control-plane modules never import telemetry frame/read-side
/// types. They may emit through the producer API only.
pub fn check_telemetry_isolation() -> bool {
    const CONTROL_DIRS: &[&str] = &[
        "apps/myelin/src/orchestration",
        "crates/distribution/src",
        "crates/data-plane/src",
        "crates/provisioning/src",
    ];
    const FORBIDDEN: &[&str] = &[
        "telemetry::frame::",
        "telemetry::store::",
        "telemetry::ingest::",
        "telemetry::views::",
        "telemetry::transport::",
        "CollectedTelemetryFrame",
    ];

    let mut files = Vec::new();
    for dir in CONTROL_DIRS {
        collect_rs_files(dir, &mut files);
    }

    let mut found = false;
    for file in &files {
        let Ok(src) = std::fs::read_to_string(file) else {
            continue;
        };
        for (lineno, line) in src.lines().enumerate() {
            for pattern in FORBIDDEN {
                if line.contains(pattern) {
                    eprintln!(
                        "telemetry-isolation violation: {file}:{}: {}",
                        lineno + 1,
                        line.trim()
                    );
                    found = true;
                }
            }
        }
    }

    if found {
        eprintln!(
            "\ntelemetry-isolation: control-plane code must not import frame types \
             or read-side modules. Use the telemetry producer API for emission."
        );
        false
    } else {
        println!("telemetry-isolation: OK — no frame types in control-plane modules.");
        true
    }
}

fn collect_rs_files(dir: &str, out: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(path) = path.to_str() {
                collect_rs_files(path, out);
            }
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && let Some(path) = path.to_str()
        {
            out.push(path.to_owned());
        }
    }
}

/// Bundle roles are hardlinks so one binary serves all four names.
const SWITCHBOARD_BUNDLE_ROLES: &[&str] = &["ssh", "scp", "sftp"];

/// OpenSSH programs copied when `--with-openssh` is supplied.
const SWITCHBOARD_BUNDLE_OPENSSH: &[&str] = &["ssh", "scp", "sftp", "sshd", "sftp-server"];

/// Shipped as `share/sshd_config.template`; bridge code fills the placeholders.
const SSHD_CONFIG_TEMPLATE: &str = "\
# Switchboard per-session sshd configuration template.
# {{state}} and {{session}} are replaced at bridge startup; {{accounts}} is a
# space-separated AllowUsers list.
HostKey {{state}}/ssh/host_ed25519
AuthorizedKeysFile {{state}}/ssh/session/{{session}}.authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication no
PubkeyAuthentication yes
PermitRootLogin no
UsePAM no
PidFile none
AllowUsers {{accounts}}
AllowTcpForwarding yes
AllowAgentForwarding yes
X11Forwarding yes
";

const KNOWN_HOSTS_MANAGED: &str = "\
# Managed by Switchboard. Host keys are pinned here when bridge access is enabled.
# Do not edit while a bridge session is active.
";

const OPENSSH_LICENSE_NOTICE: &str = "\
This Switchboard bundle does not include OpenSSH binaries. OpenSSH is
distributed under its own license; when OpenSSH is bundled, its license text is
included here. See https://www.openssh.com/ for source and license details.
";

struct SwitchboardBundleOptions {
    target: String,
    out: PathBuf,
    openssh: Option<PathBuf>,
    binary: Option<PathBuf>,
    source_date_epoch: u64,
}

/// `cargo xtask switchboard-bundle ...` entry point.
pub fn run_switchboard_bundle(args: &[String]) -> ExitCode {
    if args
        .iter()
        .any(|argument| argument == "--help" || argument == "-h")
    {
        println!("{}", switchboard_bundle_usage());
        return ExitCode::SUCCESS;
    }
    match build_switchboard_bundle(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("switchboard-bundle: {error}");
            ExitCode::from(2)
        }
    }
}

/// Build a reproducible Switchboard ssh/scp/sftp bundle from command arguments.
pub fn build_switchboard_bundle(args: &[String]) -> Result<(), String> {
    let options = parse_switchboard_bundle_options(args)?;
    if args
        .iter()
        .any(|argument| argument == "--help" || argument == "-h")
    {
        return Err(switchboard_bundle_usage());
    }
    let binary = match options.binary.clone() {
        Some(binary) => binary,
        None => build_switchboard_binary(&options.target)?,
    };
    bundle_switchboard(
        &binary,
        &options.target,
        options.openssh.as_deref(),
        &options.out,
        options.source_date_epoch,
    )
}

fn switchboard_bundle_usage() -> String {
    "\
usage: cargo xtask switchboard-bundle --target TRIPLE --out DIR [--with-openssh DIR] [--binary PATH]
  --target TRIPLE       target triple recorded in BUILD-INFO.json
  --out DIR             empty or absent bundle directory
  --with-openssh DIR    copy ssh, scp, sftp, sshd, sftp-server and a license
                        plus sshd-session and sshd-auth when supplied
  --binary PATH         use an already-built switchboard binary
  SOURCE_DATE_EPOCH     normalized file timestamp (default 0)"
        .to_string()
}

fn parse_switchboard_bundle_options(args: &[String]) -> Result<SwitchboardBundleOptions, String> {
    if args
        .iter()
        .any(|argument| argument == "--help" || argument == "-h")
    {
        return Err(switchboard_bundle_usage());
    }
    let mut target = None;
    let mut out = None;
    let mut openssh = None;
    let mut binary = std::env::var_os("SWITCHBOARD_BUNDLE_BINARY").map(PathBuf::from);
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        let take = |name: &str, index: &mut usize| -> Result<String, String> {
            *index += 1;
            args.get(*index)
                .cloned()
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("{name} requires a value\n{}", switchboard_bundle_usage()))
        };
        match argument.as_str() {
            "--target" => target = Some(take("--target", &mut index)?),
            "--out" => out = Some(PathBuf::from(take("--out", &mut index)?)),
            "--with-openssh" => openssh = Some(PathBuf::from(take("--with-openssh", &mut index)?)),
            "--binary" => binary = Some(PathBuf::from(take("--binary", &mut index)?)),
            other => {
                if let Some(value) = other.strip_prefix("--target=") {
                    target = Some(value.to_string());
                } else if let Some(value) = other.strip_prefix("--out=") {
                    out = Some(PathBuf::from(value));
                } else if let Some(value) = other.strip_prefix("--with-openssh=") {
                    openssh = Some(PathBuf::from(value));
                } else if let Some(value) = other.strip_prefix("--binary=") {
                    binary = Some(PathBuf::from(value));
                } else {
                    return Err(format!(
                        "unknown switchboard-bundle argument `{other}`\n{}",
                        switchboard_bundle_usage()
                    ));
                }
            }
        }
        index += 1;
    }
    let target = target.ok_or_else(switchboard_bundle_usage)?;
    if target.trim().is_empty() {
        return Err("--target must not be empty".to_string());
    }
    let out = out.ok_or_else(switchboard_bundle_usage)?;
    if out.as_os_str().is_empty() {
        return Err("--out must not be empty".to_string());
    }
    let source_date_epoch = match std::env::var("SOURCE_DATE_EPOCH") {
        Ok(value) => value
            .parse::<u64>()
            .map_err(|_| format!("SOURCE_DATE_EPOCH is not a nonnegative integer: {value}"))?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => return Err(format!("SOURCE_DATE_EPOCH: {error}")),
    };
    Ok(SwitchboardBundleOptions {
        target,
        out,
        openssh,
        binary,
        source_date_epoch,
    })
}

fn build_switchboard_binary(target: &str) -> Result<PathBuf, String> {
    let root = workspace_root();
    let mut command = cargo_command();
    command.current_dir(&root).args([
        "build",
        "--locked",
        "--release",
        "-p",
        "switchboard",
        "--bin",
        "switchboard",
        "--target",
        target,
    ]);
    eprintln!(
        "switchboard-bundle: cargo build --locked --release -p switchboard --bin switchboard --target {target}"
    );
    let status = swactor_process::command_status(&mut command)
        .map_err(|error| format!("run cargo build: {error}"))?;
    if !status.success() {
        return Err(format!("cargo build failed: {status}"));
    }
    let target_directory = match std::env::var_os("CARGO_TARGET_DIR") {
        Some(directory) => {
            let directory = PathBuf::from(directory);
            if directory.is_absolute() {
                directory
            } else {
                root.join(directory)
            }
        }
        None => root.join("target"),
    };
    let suffix = if target.contains("windows") {
        ".exe"
    } else {
        ""
    };
    let binary = target_directory
        .join(target)
        .join("release")
        .join(format!("switchboard{suffix}"));
    if !binary.is_file() {
        return Err(format!(
            "cargo build succeeded but {} is missing",
            binary.display()
        ));
    }
    Ok(binary)
}

/// Assemble a bundle at `out`. Exposed for focused tests and release tooling.
pub fn bundle_switchboard(
    binary: &Path,
    target: &str,
    openssh: Option<&Path>,
    out: &Path,
    source_date_epoch: u64,
) -> Result<(), String> {
    if !binary.is_file() {
        return Err(format!(
            "switchboard binary {} is missing",
            binary.display()
        ));
    }
    let openssh_files = match openssh {
        Some(directory) => Some(validate_openssh(directory)?),
        None => None,
    };
    prepare_bundle_directory(out)?;

    let bin = out.join("bin");
    fs::create_dir_all(&bin).map_err(|error| format!("create {}: {error}", bin.display()))?;
    let bundled_binary = bin.join(switchboard_executable_name());
    fs::copy(binary, &bundled_binary)
        .map_err(|error| format!("copy {}: {error}", binary.display()))?;
    for role in SWITCHBOARD_BUNDLE_ROLES {
        let link = bin.join(role_executable_name(role));
        fs::hard_link(&bundled_binary, &link).map_err(|error| {
            format!(
                "hardlink {} to {}: {error}",
                link.display(),
                bundled_binary.display()
            )
        })?;
    }

    if let (Some(directory), Some(files)) = (openssh, &openssh_files) {
        let destination = out.join("libexec").join("openssh");
        fs::create_dir_all(&destination)
            .map_err(|error| format!("create {}: {error}", destination.display()))?;
        for source in files {
            let target = destination.join(source.file_name().expect("OpenSSH component name"));
            fs::copy(source, &target).map_err(|error| {
                format!("copy {} to {}: {error}", source.display(), target.display())
            })?;
        }
        let license = find_openssh_license(directory)?;
        let destination = out.join("licenses").join("OpenSSH-LICENSE");
        fs::create_dir_all(destination.parent().expect("license parent"))
            .map_err(|error| format!("create license directory: {error}"))?;
        fs::copy(&license, &destination).map_err(|error| {
            format!(
                "copy {} to {}: {error}",
                license.display(),
                destination.display()
            )
        })?;
    } else {
        let destination = out.join("licenses").join("OpenSSH-LICENSE");
        fs::create_dir_all(destination.parent().expect("license parent"))
            .map_err(|error| format!("create license directory: {error}"))?;
        fs::write(&destination, OPENSSH_LICENSE_NOTICE)
            .map_err(|error| format!("write {}: {error}", destination.display()))?;
    }

    let share = out.join("share");
    fs::create_dir_all(&share).map_err(|error| format!("create {}: {error}", share.display()))?;
    fs::write(share.join("sshd_config.template"), SSHD_CONFIG_TEMPLATE)
        .map_err(|error| format!("write sshd_config.template: {error}"))?;
    fs::write(share.join("known_hosts.managed"), KNOWN_HOSTS_MANAGED)
        .map_err(|error| format!("write known_hosts.managed: {error}"))?;

    let components = bundle_components(out)?;
    let build_info = serde_json::json!({
        "schema": 1,
        "target": target,
        "source_date_epoch": source_date_epoch,
        "components": components
            .iter()
            .map(|(path, sha256)| serde_json::json!({"path": path, "sha256": sha256}))
            .collect::<Vec<_>>(),
    });
    let mut bytes = serde_json::to_vec_pretty(&build_info)
        .map_err(|error| format!("serialize BUILD-INFO.json: {error}"))?;
    bytes.push(b'\n');
    fs::write(out.join("BUILD-INFO.json"), bytes)
        .map_err(|error| format!("write BUILD-INFO.json: {error}"))?;

    normalize_bundle_tree(out, source_date_epoch)?;
    Ok(())
}

fn prepare_bundle_directory(out: &Path) -> Result<(), String> {
    match fs::read_dir(out) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(format!(
                    "bundle output {} is not empty; choose a new directory",
                    out.display()
                ));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(out)
                .map_err(|error| format!("create {}: {error}", out.display()))?;
        }
        Err(error) => return Err(format!("inspect {}: {error}", out.display())),
    }
    Ok(())
}

fn switchboard_executable_name() -> &'static str {
    if cfg!(windows) {
        "switchboard.exe"
    } else {
        "switchboard"
    }
}

fn role_executable_name(role: &str) -> String {
    if cfg!(windows) {
        format!("{role}.exe")
    } else {
        role.to_string()
    }
}

fn openssh_candidate(directory: &Path, name: &str) -> PathBuf {
    let direct = directory.join(name);
    if direct.is_file() {
        return direct;
    }
    directory.join("libexec").join(name)
}

fn validate_openssh(directory: &Path) -> Result<Vec<PathBuf>, String> {
    if !directory.is_dir() {
        return Err(format!(
            "--with-openssh {} is not a directory",
            directory.display()
        ));
    }
    let mut files = Vec::new();
    for name in SWITCHBOARD_BUNDLE_OPENSSH {
        let candidate = openssh_candidate(directory, name);
        if !candidate.is_file() {
            return Err(format!(
                "--with-openssh is missing {}/{name}",
                directory.display()
            ));
        }
        files.push(candidate);
    }
    // OpenSSH 9.8 split out the session helper; 10.0 split authentication
    // out of that helper. Never execute a potentially cross-target daemon.
    let session = openssh_candidate(directory, "sshd-session");
    let auth = openssh_candidate(directory, "sshd-auth");
    if session.is_file() {
        files.push(session);
        if auth.is_file() {
            files.push(auth);
        }
    } else if auth.is_file() {
        return Err("--with-openssh supplied sshd-auth without sshd-session".to_string());
    }
    Ok(files)
}

fn find_openssh_license(directory: &Path) -> Result<PathBuf, String> {
    for name in [
        "OpenSSH-LICENSE",
        "LICENSE",
        "LICENCE",
        "COPYING",
        "LICENSE.txt",
    ] {
        let candidate = directory.join(name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(format!(
        "--with-openssh {} has no OpenSSH license file",
        directory.display()
    ))
}

fn bundle_components(root: &Path) -> Result<Vec<(String, String)>, String> {
    let mut files = Vec::new();
    collect_bundle_files(root, root, &mut files)?;
    files.sort();
    let mut components = Vec::with_capacity(files.len());
    for path in files {
        if path == "BUILD-INFO.json" {
            continue;
        }
        let bytes = fs::read(root.join(&path))
            .map_err(|error| format!("read component {path}: {error}"))?;
        let digest = data_plane::blob::ContentDigest::sha256(&bytes);
        components.push((path, swactor_transport::hex_encode(digest.bytes())));
    }
    Ok(components)
}

fn collect_bundle_files(
    root: &Path,
    directory: &Path,
    out: &mut Vec<String>,
) -> Result<(), String> {
    let mut entries = fs::read_dir(directory)
        .map_err(|error| format!("read {}: {error}", directory.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| format!("read {}: {error}", directory.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("inspect {}: {error}", path.display()))?;
        if metadata.is_dir() {
            collect_bundle_files(root, &path, out)?;
        } else {
            let relative = path
                .strip_prefix(root)
                .map_err(|error| format!("relative path {}: {error}", path.display()))?;
            out.push(relative.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

fn normalize_bundle_tree(root: &Path, source_date_epoch: u64) -> Result<(), String> {
    let timestamp = std::time::UNIX_EPOCH + std::time::Duration::from_secs(source_date_epoch);
    normalize_bundle_directory(root, root, &timestamp)
}

fn normalize_bundle_directory(
    root: &Path,
    directory: &Path,
    timestamp: &SystemTime,
) -> Result<(), String> {
    let mut entries = fs::read_dir(directory)
        .map_err(|error| format!("read {}: {error}", directory.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| format!("read {}: {error}", directory.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("inspect {}: {error}", path.display()))?;
        if metadata.is_dir() {
            normalize_bundle_directory(root, &path, timestamp)?;
        }
        let relative = path
            .strip_prefix(root)
            .map_err(|error| format!("relative path {}: {error}", path.display()))?;
        let executable = relative.starts_with("bin")
            || relative.starts_with(Path::new("libexec"))
                && relative
                    .strip_prefix(Path::new("libexec"))
                    .is_ok_and(|rest| rest.starts_with("openssh"));
        set_bundle_permissions(&path, executable)?;
        set_normalized_mtime(&path, timestamp)?;
    }
    set_bundle_permissions(directory, true)?;
    set_normalized_mtime(directory, timestamp)
}

fn set_bundle_permissions(path: &Path, executable: bool) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if path.is_dir() || executable {
            0o755
        } else {
            0o644
        };
        fs::set_permissions(path, fs::Permissions::from_mode(mode))
            .map_err(|error| format!("chmod {}: {error}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        let _ = (path, executable);
    }
    Ok(())
}

fn set_normalized_mtime(path: &Path, timestamp: &SystemTime) -> Result<(), String> {
    #[cfg(windows)]
    if path.is_dir() {
        // std cannot open a directory for `set_modified` on Windows.
        return Ok(());
    }
    let file = if path.is_dir() {
        fs::File::open(path)
    } else {
        fs::OpenOptions::new().write(true).open(path)
    };
    let file = file.map_err(|error| format!("open {} for mtime: {error}", path.display()))?;
    file.set_modified(*timestamp)
        .map_err(|error| format!("set mtime {}: {error}", path.display()))
}

#[cfg(test)]
mod switchboard_bundle_tests {
    use super::*;

    fn fixture(root: &std::path::Path) -> std::path::PathBuf {
        fs::create_dir_all(root.join("openssh")).unwrap();
        for name in SWITCHBOARD_BUNDLE_OPENSSH {
            fs::write(root.join("openssh").join(name), name).unwrap();
        }
        fs::write(root.join("openssh").join("LICENSE"), "license").unwrap();
        let binary = root.join("switchboard");
        fs::write(&binary, b"binary").unwrap();
        binary
    }

    fn snapshot(root: &std::path::Path) -> Vec<(String, Vec<u8>, u64, u32)> {
        fn walk(
            root: &std::path::Path,
            directory: &std::path::Path,
            entries: &mut Vec<(String, Vec<u8>, u64, u32)>,
        ) {
            for entry in fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let metadata = fs::metadata(&path).unwrap();
                let relative = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                let modified = metadata
                    .modified()
                    .unwrap()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                let mode = {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        metadata.permissions().mode()
                    }
                    #[cfg(not(unix))]
                    {
                        0
                    }
                };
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
    fn two_bundles_are_byte_identical() {
        let root = std::env::temp_dir().join(format!(
            "switchboard-bundle-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let binary = fixture(&root);
        let first = root.join("out-1");
        let second = root.join("out-2");
        bundle_switchboard(
            &binary,
            "x86_64-test",
            Some(&root.join("openssh")),
            &first,
            1_700_000_000,
        )
        .unwrap();
        bundle_switchboard(
            &binary,
            "x86_64-test",
            Some(&root.join("openssh")),
            &second,
            1_700_000_000,
        )
        .unwrap();
        assert_eq!(snapshot(&first), snapshot(&second));
        let build_info: serde_json::Value =
            serde_json::from_slice(&fs::read(first.join("BUILD-INFO.json")).unwrap()).unwrap();
        assert_eq!(build_info["target"], "x86_64-test");
        assert_eq!(build_info["source_date_epoch"], 1_700_000_000u64);
        assert!(build_info["components"].as_array().unwrap().len() >= 10);
        assert!(
            first
                .join("bin")
                .join(role_executable_name("ssh"))
                .is_file()
        );
        assert!(first.join("libexec/openssh/sshd").is_file());
        assert!(first.join("licenses/OpenSSH-LICENSE").is_file());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn missing_required_inputs_fail() {
        let root = std::env::temp_dir().join(format!(
            "switchboard-bundle-missing-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let out = root.join("out");
        let error = bundle_switchboard(&root.join("absent"), "triple", None, &out, 0).unwrap_err();
        assert!(error.contains("missing"), "{error}");
        let binary = root.join("switchboard");
        fs::write(&binary, b"binary").unwrap();
        bundle_switchboard(&binary, "triple", None, &out, 0).unwrap();
        assert!(out.join("licenses/OpenSSH-LICENSE").is_file());
        assert!(!out.join("libexec").exists());
        fs::write(&binary, b"different").unwrap();
        let error = bundle_switchboard(&binary, "triple", None, &out, 0).unwrap_err();
        assert!(error.contains("not empty"), "{error}");
        fs::remove_dir_all(root).unwrap();
    }
}

pub mod demo;
