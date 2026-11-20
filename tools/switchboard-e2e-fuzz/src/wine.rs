//! Linux CLI/operator to real Windows PowerShell under an owned Wine container.
use crate::case::{Failure, FailureClass, Inputs, Plan};
use crate::evidence::Evidence;

#[cfg(not(target_os = "linux"))]
pub fn execute(_plan: &Plan, _inputs: &Inputs, _evidence: &mut Evidence) -> Result<(), Failure> {
    Err(Failure::new(
        FailureClass::Unsupported,
        "wine-host",
        "wine",
        "Wine lane requires a Linux Docker host",
    ))
}

#[cfg(target_os = "linux")]
pub fn execute(plan: &Plan, inputs: &Inputs, evidence: &mut Evidence) -> Result<(), Failure> {
    linux::execute(plan, inputs, evidence)
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use crate::case::{Action, Coverage, Selector};
    use crate::platform::{Relay, matches, powershell};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs::{self, File, OpenOptions};
    use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
    use std::net::Ipv4Addr;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    fn failure(class: FailureClass, invariant: &str, detail: impl ToString) -> Failure {
        Failure::new(class, invariant, "wine", detail.to_string())
    }
    fn io(error: std::io::Error) -> Failure {
        failure(FailureClass::Harness, "platform-io", error)
    }
    fn docker_missing(error: &Failure) -> bool {
        let text = error.to_string();
        text.contains("No such") || text.contains("no such")
    }
    fn docker_active(error: &Failure) -> bool {
        error.to_string().contains("active endpoints")
    }
    fn docker(args: &[&str]) -> Result<String, Failure> {
        let output = Command::new("timeout")
            .args(["--foreground", "30", "docker"])
            .args(args)
            .stdin(Stdio::null())
            .output()
            .map_err(io)?;
        if !output.status.success() {
            return Err(failure(
                FailureClass::Setup,
                "docker-command",
                format!(
                    "docker {} failed ({}): {}",
                    args.join(" "),
                    output.status,
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    }
    fn ownership(root: &Path, kind: &str, id: &str, nonce: &str) -> Result<(), Failure> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("private/docker-ownership.jsonl"))
            .map_err(io)?;
        writeln!(
            file,
            "{}",
            json!({"kind":kind,"id":id,"label_key":"swactor.e2e","nonce":nonce})
        )
        .map_err(io)?;
        file.sync_all().map_err(io)
    }
    struct Network {
        id: String,
        nonce: String,
    }
    impl Network {
        fn cleanup(&self) -> Result<(), Failure> {
            let actual = match docker(&[
                "network",
                "inspect",
                "--format",
                "{{.Id}} {{index .Labels \"swactor.e2e\"}}",
                &self.id,
            ]) {
                Ok(value) => value,
                Err(error) if docker_missing(&error) => return Ok(()),
                Err(error) => return Err(error),
            };
            if actual != format!("{} {}", self.id, self.nonce) {
                return Err(failure(
                    FailureClass::Harness,
                    "container-ownership",
                    "network ID/label changed",
                ));
            }
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                match docker(&["network", "rm", &self.id]) {
                    Ok(_) => return Ok(()),
                    Err(error) if docker_active(&error) && Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(100))
                    }
                    Err(error) if docker_missing(&error) => return Ok(()),
                    Err(error) => return Err(error),
                }
            }
        }
    }
    struct Driver(Child);
    impl Drop for Driver {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
            }
            let _ = self.0.wait();
        }
    }

    #[derive(serde::Deserialize)]
    struct HelperOutcome {
        workload_status: i32,
        cleanup_ok: bool,
    }

    fn helper_outcome(
        work: &Path,
        workload: Result<(), Failure>,
        workload_started: bool,
        exit_code: Option<i32>,
        evidence: &mut Evidence,
    ) -> Result<(), Failure> {
        let outcome = fs::read(work.join("helper-outcome.json"))
            .map_err(io)
            .and_then(|bytes| {
                serde_json::from_slice::<HelperOutcome>(&bytes)
                    .map_err(|error| failure(FailureClass::Harness, "helper-outcome", error))
            });
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => return evidence.preserve_secondary(workload, Err(error)),
        };
        let helper_workload = if outcome.workload_status == 0 {
            Ok(())
        } else {
            Err(failure(
                if workload_started {
                    FailureClass::Product
                } else {
                    FailureClass::Setup
                },
                if workload_started {
                    "powershell-workload"
                } else {
                    "wine-fixture"
                },
                format!(
                    "helper workload exited {}; see driver.err",
                    outcome.workload_status
                ),
            ))
        };
        let workload = evidence.preserve_secondary(workload, helper_workload);
        let cleanup = if outcome.cleanup_ok {
            Ok(())
        } else {
            Err(failure(
                FailureClass::Harness,
                "wine-helper-cleanup",
                "owned Docker resources not proven absent within saved operation budget",
            ))
        };
        let result = evidence.preserve_secondary(workload, cleanup);
        let expected_exit = if outcome.workload_status != 0 {
            outcome.workload_status
        } else {
            i32::from(!outcome.cleanup_ok)
        };
        if exit_code != Some(expected_exit) {
            return evidence.preserve_secondary(
                result,
                Err(failure(
                    FailureClass::Harness,
                    "wine-helper-exit",
                    format!("helper exited {exit_code:?}, outcome requires {expected_exit}"),
                )),
            );
        }
        result
    }

    fn freeze(
        source: &Path,
        target: &Path,
        evidence: &mut Evidence,
        role: &str,
    ) -> Result<(), Failure> {
        fs::copy(source, target).map_err(io)?;
        fs::set_permissions(target, fs::Permissions::from_mode(0o500)).map_err(io)?;
        let mut input = File::open(target).map_err(io)?;
        let mut digest = Sha256::new();
        let mut buffer = [0; 65536];
        loop {
            let count = input.read(&mut buffer).map_err(io)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
        }
        evidence.record(
            "binary-identity",
            json!({"role":role,"sha256":format!("{:x}",digest.finalize())}),
        )
    }

    fn retain_snapshot(
        name: &str,
        prefix: &str,
        actual: &[u8],
        offsets: &mut BTreeMap<String, u64>,
        evidence: &mut Evidence,
    ) -> Result<(), Failure> {
        let offset = offsets.entry(name.to_owned()).or_default();
        if *offset > actual.len() as u64 {
            return Err(failure(FailureClass::Harness, "capture-truncated", name));
        }
        if *offset < actual.len() as u64 {
            evidence.bytes(&format!("{prefix}-{name}"), &actual[*offset as usize..])?;
            *offset = actual.len() as u64;
        }
        Ok(())
    }

    fn assert_stream(
        work: &Path,
        name: &str,
        prefix: &str,
        expected: &crate::case::Expected,
        offsets: &mut BTreeMap<String, u64>,
        plan: &Plan,
        evidence: &mut Evidence,
    ) -> Result<(), Failure> {
        let mut actual = Vec::new();
        File::open(work.join(name))
            .map_err(io)?
            .take(plan.limits.stream_bytes as u64 + 1)
            .read_to_end(&mut actual)
            .map_err(io)?;
        let workload = if actual.len() > plan.limits.stream_bytes {
            Err(failure(FailureClass::Harness, "stream-budget", name))
        } else if !matches(expected, &actual) {
            Err(failure(
                FailureClass::Product,
                "exact-streams",
                format!("{name} mismatch ({} bytes)", actual.len()),
            ))
        } else {
            Ok(())
        };
        // Retain the exact snapshot used by the oracle, not a later re-read.
        let retained = retain_snapshot(
            name,
            prefix,
            &actual[..actual.len().min(plan.limits.stream_bytes)],
            offsets,
            evidence,
        );
        evidence.preserve_secondary(workload, retained)
    }

    fn capture(
        work: &Path,
        prefix: &str,
        offsets: &mut BTreeMap<String, u64>,
        plan: &Plan,
        evidence: &mut Evidence,
    ) -> Result<(), Failure> {
        let mut result = Ok(());
        for entry in fs::read_dir(work).map_err(io)? {
            let entry = entry.map_err(io)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            // Never publish identities, private ownership files, bootstrap, or
            // shell source. These are exclusively bounded runtime observations.
            if !(name.ends_with(".out")
                || name.ends_with(".err")
                || name.ends_with(".trace")
                || name.ends_with(".log")
                || name.starts_with("telemetry-")
                || name == "image.json"
                || name == "member-isolation.json"
                || name == "helper-outcome.json"
                || name.ends_with("-final.json"))
            {
                continue;
            }
            if name == "member.log" || name == "member-create.log" || name == "volume-create.log" {
                continue;
            }
            if !entry.file_type().map_err(io)?.is_file() {
                continue;
            }
            let captured = (|| {
                let size = entry.metadata().map_err(io)?.len();
                let bounded = size.min(plan.limits.stream_bytes as u64);
                let offset = offsets.entry(name.clone()).or_default();
                if size < *offset {
                    return Err(failure(FailureClass::Harness, "capture-truncated", &name));
                }
                let mut input = File::open(entry.path()).map_err(io)?;
                input.seek(SeekFrom::Start(*offset)).map_err(io)?;
                let mut buffer = [0; 65536];
                while *offset < bounded {
                    let remaining = ((bounded - *offset) as usize).min(buffer.len());
                    let count = input.read(&mut buffer[..remaining]).map_err(io)?;
                    if count == 0 {
                        return Err(failure(FailureClass::Harness, "capture-truncated", &name));
                    }
                    evidence.bytes(&format!("{prefix}-{name}"), &buffer[..count])?;
                    *offset += count as u64;
                }
                if size > plan.limits.stream_bytes as u64 {
                    return Err(failure(
                        FailureClass::Harness,
                        "stream-budget",
                        format!("{name} exceeded {} bytes", plan.limits.stream_bytes),
                    ));
                }
                Ok(())
            })();
            if result.is_ok() {
                result = captured;
            }
        }
        result
    }

    fn finish_capture(
        workload: Result<(), Failure>,
        work: &Path,
        prefix: &str,
        offsets: &mut BTreeMap<String, u64>,
        plan: &Plan,
        evidence: &mut Evidence,
    ) -> Result<(), Failure> {
        let captured = capture(work, prefix, offsets, plan, evidence);
        evidence.preserve_secondary(workload, captured)
    }

    pub fn execute(plan: &Plan, inputs: &Inputs, evidence: &mut Evidence) -> Result<(), Failure> {
        let windows = inputs.windows_binary.as_ref().ok_or_else(|| {
            failure(
                FailureClass::Setup,
                "windows-binary",
                "--windows-binary is required",
            )
        })?;
        let root = PathBuf::from(std::env::var_os("SWITCHBOARD_E2E_ROOT").ok_or_else(|| {
            failure(
                FailureClass::Harness,
                "supervisor-root",
                "worker has no owner root",
            )
        })?);
        let nonce = std::env::var("SWITCHBOARD_E2E_NONCE")
            .map_err(|e| failure(FailureClass::Harness, "supervisor-nonce", e))?;
        if !nonce
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(failure(
                FailureClass::Harness,
                "supervisor-nonce",
                "unsafe nonce",
            ));
        }
        fs::create_dir_all(root.join("private")).map_err(io)?;
        let image = docker(&[
            "image",
            "inspect",
            "--format",
            "{{.Id}}",
            inputs
                .image
                .as_deref()
                .unwrap_or("switchboard-terminal-wine:local"),
        ])?;
        if !image.starts_with("sha256:") || image.len() != 71 {
            return Err(failure(
                FailureClass::Setup,
                "image-identity",
                "Docker did not return an immutable image ID",
            ));
        }
        let shell = inputs
            .shell
            .as_deref()
            .unwrap_or(r"Z:\opt\powershell\pwsh.exe");
        evidence.record(
            "wine-image",
            json!({"id":image,"shell":shell,"lane":"wine-pipes","native_windows_console":false}),
        )?;
        let name = format!("swactor-e2e-{nonce}");
        ownership(&root, "network", &name, &nonce)?;
        let network = Network {
            id: docker(&[
                "network",
                "create",
                "--label",
                &format!("swactor.e2e={nonce}"),
                &name,
            ])?,
            nonce: nonce.clone(),
        };
        ownership(&root, "network", &network.id, &nonce)?;
        let gateway = docker(&[
            "network",
            "inspect",
            "--format",
            "{{(index .IPAM.Config 0).Gateway}}",
            &network.id,
        ])?;
        let gateway: Ipv4Addr = gateway
            .parse()
            .map_err(|e| failure(FailureClass::Setup, "relay-gateway", e))?;
        let relay = Relay::start(gateway)?;
        evidence.record(
            "local-relay",
            json!({"url":relay.url,"network_id":network.id}),
        )?;
        let groups: Vec<&[crate::case::Case]> = if plan.retains_fixture() {
            vec![&plan.cases]
        } else {
            plan.cases.chunks(1).collect()
        };
        let mut result = Ok(());
        for (group, cases) in groups.into_iter().enumerate() {
            let group_nonce = format!("{nonce}-{group}");
            // Resource labels always use the supervisor nonce; names also carry
            // the fixture ordinal so fresh cases cannot inherit old Wine state.
            let work = root.join("private").join(format!("wine-{group}"));
            fs::create_dir_all(work.join("bin")).map_err(io)?;
            freeze(
                &inputs.binary,
                &work.join("bin/switchboard"),
                evidence,
                "linux-cli-operator",
            )?;
            freeze(
                windows,
                &work.join("bin/switchboard.exe"),
                evidence,
                "windows-member",
            )?;
            fs::write(work.join("driver.sh"), include_bytes!("powershell.sh")).map_err(io)?;
            let mut program = plan.clone();
            program.cases = cases.to_vec();
            fs::write(
                work.join("program.json"),
                serde_json::to_vec(&program)
                    .map_err(|e| failure(FailureClass::Harness, "program-encoding", e))?,
            )
            .map_err(io)?;
            for case in cases {
                for step in &case.steps {
                    if let Action::Send { recipe, .. } = &step.action {
                        fs::write(
                            work.join(format!("recipe-{}-{}.ps1", case.id, step.id)),
                            powershell(recipe),
                        )
                        .map_err(io)?;
                    }
                }
            }
            let mut command = Command::new("bash");
            command
                .arg(work.join("driver.sh"))
                .env_clear()
                .env("PATH", "/usr/local/bin:/usr/bin:/bin")
                .env("LANG", "C.UTF-8")
                .env("SWITCHBOARD_E2E_ROOT", &root)
                .env("SWITCHBOARD_E2E_NONCE", &nonce)
                .env("SWITCHBOARD_E2E_FIXTURE", &group_nonce)
                .env("SWITCHBOARD_E2E_WORK", &work)
                // Normal fixture teardown is a workload operation. The supervisor's
                // cleanup budget remains independently reserved if this helper fails.
                .env(
                    "SWITCHBOARD_E2E_TEARDOWN_SECONDS",
                    plan.limits.operation_seconds.to_string(),
                )
                .env(
                    "SWITCHBOARD_E2E_FILE_KIB",
                    plan.limits.stream_bytes.div_ceil(1024).to_string(),
                )
                .env("SWITCHBOARD_E2E_RELAY", &relay.url)
                .env("SWITCHBOARD_E2E_IMAGE", &image)
                .env("SWITCHBOARD_E2E_SHELL", shell)
                .env("SWITCHBOARD_E2E_NETWORK", &network.id)
                .env(
                    "SWITCHBOARD_E2E_SOURCE_ROOT",
                    std::env::current_dir().map_err(io)?,
                )
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::from(
                    File::create(work.join("driver.err")).map_err(io)?,
                ));
            let mut driver = Driver(command.spawn().map_err(io)?);
            let mut input = driver
                .0
                .stdin
                .take()
                .ok_or_else(|| failure(FailureClass::Harness, "driver-stdin", "missing"))?;
            let output = driver
                .0
                .stdout
                .take()
                .ok_or_else(|| failure(FailureClass::Harness, "driver-stdout", "missing"))?;
            let (sender, receiver) = mpsc::sync_channel(4);
            std::thread::spawn(move || {
                for line in BufReader::new(output).lines() {
                    if sender.send(line).is_err() {
                        break;
                    }
                }
            });
            let deadline = Instant::now()
                + Duration::from_secs(plan.limits.case_seconds.saturating_mul(cases.len() as u64));
            let mut action_deadline: Option<(Instant, u32, u32)> = None;
            let mut offsets = BTreeMap::new();
            let mut observed = BTreeSet::new();
            let mut named = BTreeSet::new();
            let mut restarted = BTreeSet::new();
            let mut recovered = BTreeSet::new();
            let mut session_nodes = BTreeMap::new();
            let mut workload_started = false;
            let prefix = format!("wine-{group}");
            let mut helper_status = None;
            let workload = (|| {
                loop {
                    capture(&work, &prefix, &mut offsets, plan, evidence)?;
                    if Instant::now() >= deadline {
                        return Err(failure(
                            FailureClass::Deadline,
                            "wine-case-deadline",
                            "pending driver action",
                        ));
                    }
                    if let Some((end, case, step)) = action_deadline
                        && Instant::now() >= end
                    {
                        return Err(failure(
                            FailureClass::Deadline,
                            "wine-action-deadline",
                            "pending driver predicate",
                        )
                        .at(case, step));
                    }
                    match receiver.recv_timeout(Duration::from_millis(20)) {
                        Ok(line) => {
                            let line = line.map_err(io)?;
                            let event: Value = serde_json::from_str(&line).map_err(|e| {
                                failure(
                                    FailureClass::Harness,
                                    "driver-protocol",
                                    format!("{e}: {line}"),
                                )
                            })?;
                            let case = cases
                                .iter()
                                .find(|case| Some(u64::from(case.id)) == event["case"].as_u64())
                                .ok_or_else(|| {
                                    failure(FailureClass::Harness, "driver-case", "unknown case")
                                })?;
                            let step = case
                                .steps
                                .iter()
                                .find(|step| Some(u64::from(step.id)) == event["step"].as_u64())
                                .ok_or_else(|| {
                                    failure(FailureClass::Harness, "driver-step", "unknown step")
                                })?;
                            match event["event"].as_str() {
                                Some("intent") => {
                                    workload_started = true;
                                    evidence.intent(case, step)?;
                                    let seconds = if matches!(step.action, Action::Fixed { .. }) {
                                        plan.limits.case_seconds
                                    } else {
                                        plan.limits.operation_seconds
                                    };
                                    action_deadline = Some((
                                        Instant::now() + Duration::from_secs(seconds),
                                        case.id,
                                        step.id,
                                    ));
                                }
                                Some("authority") => {
                                    relay.unauthorized(
                                        event["operator"].as_str().unwrap_or_default(),
                                    )?;
                                    evidence.record(
                                        "authority-rejection",
                                        json!({"case":case.id,"step":step.id,"application_code":1}),
                                    )?;
                                }
                                Some("expect") => {
                                    if let Action::Expect { stdout, stderr, .. } = &step.action {
                                        let serial =
                                            event["session"].as_u64().ok_or_else(|| {
                                                failure(
                                                    FailureClass::Harness,
                                                    "driver-session",
                                                    "missing",
                                                )
                                            })?;
                                        for (suffix, expected) in [("out", stdout), ("err", stderr)]
                                        {
                                            assert_stream(
                                                &work,
                                                &format!("session-{serial}.{suffix}"),
                                                &prefix,
                                                expected,
                                                &mut offsets,
                                                plan,
                                                evidence,
                                            )
                                            .map_err(|error| error.at(case.id, step.id))?;
                                        }
                                    } else {
                                        return Err(failure(
                                            FailureClass::Harness,
                                            "driver-expect",
                                            "not an Expect action",
                                        ));
                                    }
                                }
                                Some("complete") => {
                                    action_deadline = None;
                                    evidence.reached(case, step)?;
                                    let mut coverage = Vec::new();
                                    match &step.action {
                                        Action::Fixed { .. } => coverage.extend([
                                            Coverage::Startup,
                                            Coverage::Recovery,
                                            Coverage::Authority,
                                            Coverage::Names,
                                            Coverage::Pipes,
                                            Coverage::SessionState,
                                            Coverage::Backpressure,
                                            Coverage::FailureIsolation,
                                            Coverage::Ownership,
                                        ]),
                                        Action::Open {
                                            session,
                                            node,
                                            selector,
                                        } => {
                                            session_nodes.insert(*session, *node);
                                            if matches!(selector, Selector::Name(_)) {
                                                named.insert(*session);
                                            }
                                        }
                                        Action::Observe { session, .. } => {
                                            observed.insert(*session);
                                            if observed.len() >= 2 {
                                                coverage.push(Coverage::Concurrency);
                                            }
                                        }
                                        Action::Stop { node, .. } => {
                                            restarted.insert(*node);
                                        }
                                        Action::Membership { node, alive: true } => {
                                            if restarted.contains(node) || restarted.contains(&0) {
                                                recovered.insert(*node);
                                            }
                                        }
                                        Action::Expect { session, .. } => {
                                            coverage.push(Coverage::Pipes);
                                            if named.remove(session) {
                                                coverage.push(Coverage::Names);
                                            }
                                            if session_nodes
                                                .remove(session)
                                                .is_some_and(|node| recovered.contains(&node))
                                            {
                                                coverage.push(Coverage::Recovery);
                                            }
                                            observed.remove(session);
                                        }
                                        Action::Cancel { session, .. } => {
                                            observed.remove(session);
                                        }
                                        _ => {}
                                    }
                                    evidence.complete(case, step, &coverage)?;
                                }
                                Some("case-complete") => evidence.case_complete(case)?,
                                _ => {
                                    return Err(failure(
                                        FailureClass::Harness,
                                        "driver-event",
                                        "unknown event",
                                    ));
                                }
                            }
                            input.write_all(b"committed\n").map_err(io)?;
                            input.flush().map_err(io)?;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                // The helper reports workload and cleanup independently. A
                // nonzero exit alone cannot identify a product failure.
                helper_status = Some(driver.0.wait().map_err(io)?);
                Ok(())
            })();
            drop(input);
            drop(driver);
            // An oracle/deadline abort kills the blocked helper; it cannot write
            // a final receipt. Only natural completion requires that receipt.
            let workload = match helper_status {
                Some(status) => {
                    helper_outcome(&work, workload, workload_started, status.code(), evidence)
                }
                None => workload,
            };
            // Stop the driver on every exit, then capture before private cleanup.
            let workload = finish_capture(workload, &work, &prefix, &mut offsets, plan, evidence);
            if let Err(error) = workload {
                result = Err(error);
                break;
            }
        }
        // Every case's helper discharges containers and volumes. On interruption
        // the independent supervisor reads the journal, even if this code dies.
        drop(relay);
        let cleanup = network.cleanup();
        let recorded = evidence.record(
            "wine-cleanup",
            json!({"ok":cleanup.is_ok(),"error":cleanup.as_ref().err().map(ToString::to_string)}),
        );
        let result = evidence.preserve_secondary(result, cleanup);
        evidence.preserve_secondary(result, recorded)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::case::{Expected, Lane, Profile};
        use crate::evidence::{save_plan, tests::temporary};

        #[test]
        fn failing_assertion_retains_its_last_exact_bytes_before_private_cleanup() {
            let root = temporary();
            let work = root.join("private");
            fs::create_dir(&work).unwrap();
            let plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Wine).unwrap();
            save_plan(&root, &plan).unwrap();
            let mut evidence = Evidence::new(&root, &plan).unwrap();
            let mut offsets = BTreeMap::new();
            fs::write(work.join("session-1.out"), b"prefix").unwrap();
            capture(&work, "wine-0", &mut offsets, &plan, &mut evidence).unwrap();
            fs::write(work.join("session-1.out"), b"prefix\x00wrong\xff").unwrap();
            let workload = assert_stream(
                &work,
                "session-1.out",
                "wine-0",
                &Expected::Bytes(b"prefix-correct".to_vec()),
                &mut offsets,
                &plan,
                &mut evidence,
            );
            assert_eq!(workload.as_ref().unwrap_err().invariant, "exact-streams");
            // A driver diagnostic written after the last periodic capture also survives.
            fs::write(work.join("driver.err"), b"final diagnostic").unwrap();
            fs::write(work.join("identity-secret"), b"never publish").unwrap();
            let error = finish_capture(
                workload,
                &work,
                "wine-0",
                &mut offsets,
                &plan,
                &mut evidence,
            )
            .unwrap_err();
            assert_eq!(error.class, FailureClass::Product);
            fs::remove_dir_all(&work).unwrap();
            assert_eq!(
                fs::read(root.join("raw-wine-0-session-1.out")).unwrap(),
                b"prefix\x00wrong\xff"
            );
            assert_eq!(
                fs::read(root.join("raw-wine-0-driver.err")).unwrap(),
                b"final diagnostic"
            );
            assert!(!root.join("raw-wine-0-identity-secret").exists());
            drop(evidence);
            fs::remove_dir_all(root).unwrap();
        }

        #[test]
        fn early_failure_and_capture_failure_remain_separate_and_capture_is_bounded() {
            let root = temporary();
            let work = root.join("private");
            fs::create_dir(&work).unwrap();
            let mut plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Wine).unwrap();
            plan.limits.stream_bytes = 32768;
            crate::generate::validate(&plan).unwrap();
            save_plan(&root, &plan).unwrap();
            let mut evidence = Evidence::new(&root, &plan).unwrap();
            let mut offsets = BTreeMap::new();
            fs::write(work.join("session-1.out"), b"mismatch").unwrap();
            // An owned public-path collision makes snapshot retention fail.
            fs::write(root.join("raw-wine-0-session-1.out"), b"collision").unwrap();
            let workload = assert_stream(
                &work,
                "session-1.out",
                "wine-0",
                &Expected::Bytes(b"expected".to_vec()),
                &mut offsets,
                &plan,
                &mut evidence,
            );
            assert_eq!(workload.as_ref().unwrap_err().class, FailureClass::Product);
            fs::write(
                work.join("driver.err"),
                vec![b'x'; plan.limits.stream_bytes + 1],
            )
            .unwrap();
            let error = finish_capture(
                workload,
                &work,
                "wine-0",
                &mut offsets,
                &plan,
                &mut evidence,
            )
            .unwrap_err();
            assert_eq!(error.invariant, "exact-streams");
            let report: Value =
                serde_json::from_slice(&fs::read(root.join("evidence-errors.json")).unwrap())
                    .unwrap();
            assert_eq!(report["workload_failure"]["invariant"], "exact-streams");
            assert_eq!(report["evidence_failures"].as_array().unwrap().len(), 2);
            assert_eq!(
                fs::metadata(root.join("raw-wine-0-driver.err"))
                    .unwrap()
                    .len(),
                plan.limits.stream_bytes as u64
            );
            fs::remove_dir_all(&work).unwrap();
            drop(evidence);
            fs::remove_dir_all(root).unwrap();
        }

        #[test]
        fn helper_cleanup_is_not_a_product_failure_and_preserves_workload_failure() {
            let root = temporary();
            let work = root.join("private");
            fs::create_dir(&work).unwrap();
            let plan = crate::generate::plan(1, 1, Profile::Generated, Lane::Wine).unwrap();
            save_plan(&root, &plan).unwrap();
            let mut evidence = Evidence::new(&root, &plan).unwrap();
            fs::write(
                work.join("helper-outcome.json"),
                br#"{"workload_status":0,"cleanup_ok":false}"#,
            )
            .unwrap();
            let error = helper_outcome(&work, Ok(()), true, Some(1), &mut evidence).unwrap_err();
            assert_eq!(error.class, FailureClass::Harness);
            assert_eq!(error.invariant, "wine-helper-cleanup");
            let original = failure(FailureClass::Product, "exact-streams", "final chunk");
            let error =
                helper_outcome(&work, Err(original), true, Some(1), &mut evidence).unwrap_err();
            assert_eq!(error.invariant, "exact-streams");
            let report: Value =
                serde_json::from_slice(&fs::read(root.join("evidence-errors.json")).unwrap())
                    .unwrap();
            assert_eq!(report["workload_failure"]["invariant"], "exact-streams");
            assert!(
                report["evidence_failures"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|error| error["invariant"] == "wine-helper-cleanup")
            );
            fs::write(
                work.join("helper-outcome.json"),
                br#"{"workload_status":0,"cleanup_ok":true}"#,
            )
            .unwrap();
            for exit_code in [Some(1), None] {
                let error =
                    helper_outcome(&work, Ok(()), true, exit_code, &mut evidence).unwrap_err();
                assert_eq!(
                    error.invariant, "wine-helper-exit",
                    "a receipt must not hide a later failed or signaled helper exit"
                );
            }
            drop(evidence);
            fs::remove_dir_all(root).unwrap();
        }

        #[test]
        fn helper_reconciles_timed_out_removal_but_rejects_unknown_or_remaining_resources() {
            let source = include_str!("powershell.sh");
            let cleanup = source
                .split("cleanup_docker() {")
                .nth(1)
                .unwrap()
                .split("trap cleanup EXIT")
                .next()
                .unwrap();
            for mode in [
                "removed",
                "listing-failed",
                "still-present",
                "label-changed",
            ] {
                let root = temporary();
                let script = format!(
                    r#"
set -Eeuo pipefail
work=$1
mode=$2
nonce=test
label=swactor.e2e=test
finished=1
SWITCHBOARD_E2E_TEARDOWN_SECONDS=1
declare -A owned=()
declare -a writers=()
close_writers() {{ :; }}
run() {{ "$@"; }}
cleanup_docker() {{{cleanup}
cleanup_docker() {{
    case "$1 $2" in
        "ps -aq")
            [[ $mode != listing-failed ]] || return 1
            if [[ ! -e $work/removed || $mode == still-present ]]; then echo container; fi
            return 0 ;;
        "inspect -f")
            if [[ $mode == label-changed ]]; then echo 'container other'; else echo 'container test'; fi ;;
        "rm -f") touch "$work/removed"; return 124 ;;
        "volume ls") [[ -e $work/volume-removed ]] || echo volume; return 0 ;;
        "volume inspect") echo 'volume test' ;;
        "volume rm") touch "$work/volume-removed" ;;
        *) return 0 ;;
    esac
}}
trap cleanup EXIT
exit 0
"#
                );
                let status = Command::new("bash")
                    .args(["-c", &script, "contract"])
                    .arg(&root)
                    .arg(mode)
                    .status()
                    .unwrap();
                assert_eq!(status.success(), mode == "removed", "{mode}");
                let outcome: HelperOutcome =
                    serde_json::from_slice(&fs::read(root.join("helper-outcome.json")).unwrap())
                        .unwrap();
                assert_eq!(outcome.workload_status, 0, "{mode}");
                assert_eq!(outcome.cleanup_ok, mode == "removed", "{mode}");
                fs::remove_dir_all(root).unwrap();
            }
        }
    }
}
