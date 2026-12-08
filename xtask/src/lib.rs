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
  ci --verify <sha>   Check the ci stamp for one commit (used by the hook)."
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

pub mod demo;
