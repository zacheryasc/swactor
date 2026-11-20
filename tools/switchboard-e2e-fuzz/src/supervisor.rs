use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::case::{Failure, FailureClass, Inputs, Plan};
use crate::evidence::{atomic_json, io_failure, sha256};

#[cfg(target_os = "linux")]
#[path = "supervisor_linux.rs"]
mod platform;
#[cfg(windows)]
#[path = "supervisor_windows.rs"]
mod platform;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Identity {
    pub pid: u32,
    pub birth: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FrozenInput {
    pub role: String,
    pub sha256: String,
}

pub struct ReplayIdentity {
    pub builds: Vec<FrozenInput>,
    pub allow_cross_build: bool,
}

impl ReplayIdentity {
    fn compare(&self, frozen: &[FrozenInput]) -> Result<bool, Failure> {
        let changed = frozen.len() != self.builds.len()
            || frozen.iter().any(|actual| {
                !self.builds.iter().any(|expected| {
                    expected.role == actual.role && expected.sha256 == actual.sha256
                })
            });
        if changed && !self.allow_cross_build {
            return Err(Failure::new(
                FailureClass::Setup,
                "replay-build",
                "frozen-input",
                "frozen executables differ from saved builds; pass --allow-cross-build for candidate verification",
            ));
        }
        Ok(changed)
    }

    fn admit(&self, frozen: &[FrozenInput], artifact: &Path, plan: &Plan) -> Result<bool, Failure> {
        let cross_build = self.compare(frozen)?;
        atomic_json(
            &artifact.join("replay.json"),
            &serde_json::json!({
                "cross_build":cross_build,
                "expected_builds":self.builds,
                "builds":frozen,
                "cases":plan.cases.iter().map(|case| case.id).collect::<Vec<_>>(),
            }),
        )?;
        Ok(cross_build)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub root: PathBuf,
    pub nonce: String,
    pub artifact: PathBuf,
    pub owner: Identity,
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub plan: Plan,
    pub inputs: Inputs,
    pub builds: Vec<FrozenInput>,
    #[serde(default)]
    pub cross_build: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Cleanup {
    pub complete: bool,
    pub processes_killed: usize,
    pub containers_removed: usize,
    pub errors: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Outcome {
    pub failure: Option<Failure>,
    pub cleanup: Cleanup,
    pub artifact: PathBuf,
}

impl Outcome {
    pub fn result(&self) -> Result<(), Failure> {
        if !self.cleanup.complete {
            return Err(Failure::new(
                FailureClass::Harness,
                "cleanup.incomplete",
                "cleanup",
                self.cleanup.errors.join("; "),
            ));
        }
        self.failure.clone().map_or(Ok(()), Err)
    }
}

fn private_dir(path: &Path) -> Result<(), Failure> {
    #[cfg(unix)]
    let mut builder = fs::DirBuilder::new();
    #[cfg(not(unix))]
    let builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path).map_err(io_failure)
}

fn freeze(
    source: &Path,
    destination: &Path,
    role: &str,
    builds: &mut Vec<FrozenInput>,
) -> Result<PathBuf, Failure> {
    let original = sha256(source)?;
    fs::copy(source, destination).map_err(io_failure)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(destination, fs::Permissions::from_mode(0o500)).map_err(io_failure)?;
    }
    let copied = sha256(destination)?;
    if copied != original || sha256(source)? != original {
        return Err(Failure::new(
            FailureClass::Setup,
            "frozen-input",
            role,
            "executable changed while freezing",
        ));
    }
    builds.push(FrozenInput {
        role: role.to_owned(),
        sha256: copied,
    });
    Ok(destination.to_owned())
}

/// Called by both CLI and the thin Cargo test entrypoint, before any fixture resource.
pub fn run(
    plan: &Plan,
    inputs: &Inputs,
    artifact: &Path,
    arguments: &[String],
    replay: Option<&ReplayIdentity>,
) -> Result<Outcome, Failure> {
    crate::generate::validate(plan)?;
    if artifact.exists() {
        return Err(Failure::new(
            FailureClass::Setup,
            "artifact-directory",
            "runner",
            "artifact directory already exists; use a fresh path",
        ));
    }
    if let Some(parent) = artifact.parent() {
        fs::create_dir_all(parent).map_err(io_failure)?;
    }
    private_dir(artifact)?;
    let artifact = fs::canonicalize(artifact).map_err(io_failure)?;
    let nonce = format!(
        "{:x}{:x}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io_failure)?
            .as_nanos()
    );
    let root = std::env::temp_dir().join(format!("sbe-{nonce}"));
    private_dir(&root)?;
    let root = fs::canonicalize(root).map_err(io_failure)?;
    private_dir(&root.join("private"))?;
    let setup = (|| {
        let mut builds = Vec::new();
        let binary = freeze(
            &inputs.binary,
            &root.join("private/input-switchboard"),
            "switchboard",
            &mut builds,
        )?;
        let windows_binary = inputs
            .windows_binary
            .as_ref()
            .map(|path| {
                freeze(
                    path,
                    &root.join("private/input-switchboard.exe"),
                    "windows-switchboard",
                    &mut builds,
                )
            })
            .transpose()?;
        atomic_json(&artifact.join("builds.json"), &builds)?;
        let cross_build = replay
            .map(|expected| expected.admit(&builds, &artifact, plan))
            .transpose()?
            .unwrap_or(false);
        let config = Config {
            root: root.clone(),
            nonce,
            artifact: artifact.clone(),
            owner: platform::identity(std::process::id())?,
            executable: std::env::current_exe().map_err(io_failure)?,
            arguments: arguments.to_vec(),
            plan: plan.clone(),
            inputs: Inputs {
                binary,
                windows_binary,
                image: inputs.image.clone(),
                shell: inputs.shell.clone(),
            },
            builds,
            cross_build,
        };
        crate::evidence::save_plan(&artifact, plan)?;
        atomic_json(
            &artifact.join("ownership-location.json"),
            &serde_json::json!({"private_root":root}),
        )?;
        atomic_json(&root.join("owner.json"), &config)?;
        let stdout = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(artifact.join("supervisor.stdout"))
            .map_err(io_failure)?;
        let stderr = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(artifact.join("supervisor.stderr"))
            .map_err(io_failure)?;
        let mut child = command(&config, "supervisor")
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .map_err(io_failure)?;
        let status = child.wait().map_err(io_failure)?;
        let outcome: Outcome = match File::open(artifact.join("outcome.json")) {
            Ok(file) => serde_json::from_reader(file).map_err(io_failure)?,
            Err(error) => {
                return Err(Failure::new(
                    FailureClass::Interrupted,
                    "supervisor-result",
                    "supervisor",
                    format!(
                        "status={status}; {error}; cleanup --ownership {}",
                        root.display()
                    ),
                ));
            }
        };
        Ok(outcome)
    })();
    if setup.is_err() && !root.join("supervisor.json").exists() {
        let _ = fs::remove_dir_all(&root);
    }
    setup
}

pub(crate) fn command(config: &Config, role: &str) -> Command {
    let mut command = Command::new(&config.executable);
    command
        .args(&config.arguments)
        .env("SWITCHBOARD_E2E_ROLE", role)
        .env("SWITCHBOARD_E2E_ROOT", &config.root)
        .env("SWITCHBOARD_E2E_NONCE", &config.nonce);
    command
}

pub fn internal() -> Option<Result<(), Failure>> {
    let role = std::env::var("SWITCHBOARD_E2E_ROLE").ok()?;
    Some((|| {
        let root = PathBuf::from(
            std::env::var_os("SWITCHBOARD_E2E_ROOT")
                .ok_or_else(|| io_failure("missing private root"))?,
        );
        let config: Config =
            serde_json::from_reader(File::open(root.join("owner.json")).map_err(io_failure)?)
                .map_err(io_failure)?;
        if root != config.root
            || std::env::var("SWITCHBOARD_E2E_NONCE").ok().as_deref() != Some(config.nonce.as_str())
        {
            return Err(io_failure("worker ownership tag mismatch"));
        }
        match role.as_str() {
            "supervisor" => platform::supervise(&config),
            "worker" => {
                platform::worker_gate(&config)?;
                crate::worker(&config)
            }
            _ => Err(io_failure("unknown internal role")),
        }
    })())
}

pub fn cleanup(root: &Path) -> Result<Cleanup, Failure> {
    platform::cleanup(root)
}

pub(crate) fn publish(
    config: &Config,
    mut failure: Option<Failure>,
    cleanup: Cleanup,
) -> Result<(), Failure> {
    if failure.is_none() && cleanup.processes_killed > 0 {
        failure = Some(Failure::new(
            FailureClass::Product,
            "ownership",
            "fixture",
            "successful workload left processes for containment cleanup",
        ));
    }
    let coverage: serde_json::Value = File::open(config.artifact.join("coverage.json"))
        .ok()
        .and_then(|file| serde_json::from_reader(file).ok())
        .unwrap_or(serde_json::json!({}));
    let outcome = Outcome {
        failure,
        cleanup,
        artifact: config.artifact.clone(),
    };
    atomic_json(&config.artifact.join("outcome.json"), &outcome)?;
    atomic_json(
        &config.artifact.join("summary.json"),
        &serde_json::json!({
            "schema_version":1,"profile":config.plan.profile,"lane":config.plan.lane,
            "builds":config.builds,"cross_build":config.cross_build,"coverage":coverage,"outcome":outcome,
            "passed":outcome.failure.is_none() && outcome.cleanup.complete,
        }),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::{Lane, Profile};

    #[test]
    fn replaced_selection_is_checked_against_frozen_build_before_workload() {
        let root = crate::evidence::tests::temporary();
        let source = root.join("selected");
        fs::write(&source, b"original-owned-fixture").unwrap();
        let mut expected = ReplayIdentity {
            builds: vec![FrozenInput {
                role: "switchboard".into(),
                sha256: sha256(&source).unwrap(),
            }],
            allow_cross_build: false,
        };
        let inputs = Inputs {
            binary: source.clone(),
            windows_binary: None,
            image: None,
            shell: None,
        };
        let plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        // Selection is complete; an atomic replacement happens before freeze.
        let replacement = root.join("replacement");
        fs::write(&replacement, b"replacement-owned-fixture").unwrap();
        fs::rename(&replacement, &source).unwrap();
        let artifact = root.join("exact");
        let error = run(&plan, &inputs, &artifact, &[], Some(&expected)).unwrap_err();
        assert_eq!(error.invariant, "replay-build");
        assert!(!artifact.join("supervisor.stdout").exists());
        assert!(!artifact.join("journal.jsonl").exists());
        let actual: Vec<FrozenInput> =
            serde_json::from_reader(File::open(artifact.join("builds.json")).unwrap()).unwrap();
        assert_eq!(actual[0].sha256, sha256(&source).unwrap());
        assert_ne!(actual[0].sha256, expected.builds[0].sha256);

        let candidate = root.join("candidate");
        fs::create_dir(&candidate).unwrap();
        let mut frozen = Vec::new();
        freeze(&source, &root.join("frozen"), "switchboard", &mut frozen).unwrap();
        expected.allow_cross_build = true;
        assert!(expected.admit(&frozen, &candidate, &plan).unwrap());
        let note: serde_json::Value =
            serde_json::from_reader(File::open(candidate.join("replay.json")).unwrap()).unwrap();
        assert_eq!(note["cross_build"], true);
        assert_eq!(note["builds"][0]["sha256"], actual[0].sha256);
        expected.builds = frozen;
        expected.allow_cross_build = false;
        assert!(!expected.admit(&actual, &candidate, &plan).unwrap());
        fs::remove_dir_all(root).unwrap();
    }
}
