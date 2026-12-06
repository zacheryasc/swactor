use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use super::{Cleanup, Config, Identity};
use crate::case::{Failure, FailureClass};
use crate::evidence::{atomic_json, io_failure};

fn stat(pid: u32) -> Option<(String, char)> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = text.rsplit_once(") ")?.1.split_whitespace();
    let state = fields.next()?.chars().next()?;
    let birth = fields.nth(18)?.to_owned();
    Some((birth, state))
}

pub(super) fn identity(pid: u32) -> Result<Identity, Failure> {
    let (birth, _) =
        stat(pid).ok_or_else(|| io_failure("cannot inspect process birth identity"))?;
    Ok(Identity { pid, birth })
}

struct Owned {
    identity: Identity,
    fd: OwnedFd,
}
impl Owned {
    fn open(identity: Identity) -> Option<Self> {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, identity.pid, 0) };
        if fd < 0 {
            return None;
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
        if stat(identity.pid).is_none_or(|(birth, state)| birth != identity.birth || state == 'Z') {
            return None;
        }
        Some(Self { identity, fd })
    }
    fn alive(&self) -> bool {
        stat(self.identity.pid)
            .is_some_and(|(birth, state)| birth == self.identity.birth && state != 'Z')
    }
    fn signal(&self, signal: i32) -> Result<(), String> {
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.fd.as_raw_fd(),
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        };
        if result == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(error.to_string())
        }
    }
}

fn for_each_child(pid: u32, mut visit: impl FnMut(u32)) {
    let Ok(tasks) = fs::read_dir(format!("/proc/{pid}/task")) else {
        return;
    };
    for task in tasks.flatten() {
        if let Ok(children) = fs::read_to_string(task.path().join("children")) {
            for child in children
                .split_whitespace()
                .filter_map(|value| value.parse().ok())
            {
                visit(child);
            }
        }
    }
}

fn reap_adopted(worker: u32) {
    for_each_child(std::process::id(), |pid| {
        if pid != worker {
            // The worker keeps its own Child handle. Other direct children of
            // the subreaper are adopted fixture processes.
            unsafe { libc::waitpid(pid as libc::pid_t, std::ptr::null_mut(), libc::WNOHANG) };
        }
    });
}

fn descendants() -> Vec<u32> {
    let mut queue = vec![std::process::id()];
    let mut seen = BTreeSet::new();
    let mut index = 0;
    while index < queue.len() {
        let pid = queue[index];
        index += 1;
        for_each_child(pid, |child| {
            if seen.insert(child) {
                queue.push(child);
            }
        });
    }
    queue.into_iter().skip(1).collect()
}

fn discover(owned: &mut BTreeMap<u32, Owned>) -> bool {
    let mut changed = false;
    owned.retain(|_, process| process.alive());
    for pid in descendants() {
        if let std::collections::btree_map::Entry::Vacant(entry) = owned.entry(pid)
            && let Ok(id) = identity(pid)
            && let Some(process) = Owned::open(id)
        {
            entry.insert(process);
            changed = true;
        }
    }
    changed
}

fn persist(config: &Config, owned: &BTreeMap<u32, Owned>) -> Result<(), Failure> {
    let identities: Vec<_> = owned.values().map(|process| &process.identity).collect();
    atomic_json(&config.root.join("processes.json"), &identities)
}

fn nonblocking(reader: &impl AsRawFd) -> Result<(), Failure> {
    let flags = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(io_failure(std::io::Error::last_os_error()));
    }
    Ok(())
}

fn capture(reader: &mut impl Read, file: &mut File, total: &mut usize) -> Result<(), Failure> {
    let mut buffer = [0; 8192];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(count) => {
                *total += count;
                if *total > 4 * 1024 * 1024 {
                    return Err(io_failure("worker diagnostic stream exceeded 4 MiB"));
                }
                file.write_all(&buffer[..count]).map_err(io_failure)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(io_failure(error)),
        }
    }
}

pub(super) fn worker_gate(_config: &Config) -> Result<(), Failure> {
    Ok(())
}

pub(super) fn supervise(config: &Config) -> Result<(), Failure> {
    // This process is independent of the workload's runtime and adopts escaped groups.
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(io_failure(std::io::Error::last_os_error()));
    }
    atomic_json(
        &config.root.join("supervisor.json"),
        &identity(std::process::id())?,
    )?;
    let caller = Owned::open(config.owner.clone())
        .ok_or_else(|| io_failure("caller disappeared before supervisor startup"))?;
    let mut worker = super::command(config, "worker")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(io_failure)?;
    nonblocking(worker.stdout.as_ref().unwrap())?;
    nonblocking(worker.stderr.as_ref().unwrap())?;
    let mut stdout = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(config.artifact.join("worker.stdout"))
        .map_err(io_failure)?;
    let mut stderr = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(config.artifact.join("worker.stderr"))
        .map_err(io_failure)?;
    let mut captured = 0;
    let mut owned = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(config.plan.limits.campaign_seconds);
    let mut worker_exited = false;
    let mut failure: Option<Failure> = loop {
        reap_adopted(worker.id());
        if discover(&mut owned)
            && let Err(error) = persist(config, &owned)
        {
            break Some(error);
        }
        if owned.len() > config.plan.limits.max_processes {
            break Some(Failure::new(
                FailureClass::Harness,
                "process-budget",
                "supervisor",
                "owned descendant count exceeded admitted bound",
            ));
        }
        if let Err(error) = capture(worker.stdout.as_mut().unwrap(), &mut stdout, &mut captured)
            .and_then(|()| capture(worker.stderr.as_mut().unwrap(), &mut stderr, &mut captured))
        {
            break Some(error);
        }
        match worker.try_wait() {
            Ok(Some(status)) => {
                worker_exited = true;
                let result = match File::open(config.artifact.join("workload.json")) {
                    Ok(file) => match serde_json::from_reader::<_, Option<Failure>>(file) {
                        Ok(value) => value,
                        Err(error) => Some(io_failure(error)),
                    },
                    Err(error) => Some(Failure::new(
                        FailureClass::Interrupted,
                        "worker-result",
                        "worker",
                        format!("worker exited {status} without terminal result: {error}"),
                    )),
                };
                break if !status.success() && result.is_none() {
                    Some(Failure::new(
                        FailureClass::Interrupted,
                        "worker-status",
                        "worker",
                        status.to_string(),
                    ))
                } else {
                    result
                };
            }
            Ok(None) => {}
            Err(error) => break Some(io_failure(error)),
        }
        if !caller.alive() {
            break Some(Failure::new(
                FailureClass::Interrupted,
                "owner-death",
                "runner",
                "controller died while workload was active",
            ));
        }
        if Instant::now() >= deadline {
            break Some(Failure::new(
                FailureClass::Deadline,
                "campaign-deadline",
                "runner",
                "monotonic workload deadline exhausted; see journal pending predicates",
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let cleanup_deadline = Instant::now() + Duration::from_secs(config.plan.limits.cleanup_seconds);
    let mut result = Cleanup::default();
    let mut killed = BTreeSet::new();
    loop {
        discover(&mut owned);
        for process in owned.values().filter(|process| process.alive()) {
            let _ = process.signal(libc::SIGCONT);
            if let Err(error) = process.signal(libc::SIGKILL) {
                result.errors.push(error);
            }
            killed.insert((process.identity.pid, process.identity.birth.clone()));
        }
        if !worker_exited {
            worker_exited = worker.try_wait().ok().flatten().is_some();
        }
        if worker_exited {
            loop {
                let reaped = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
                if reaped <= 0 {
                    break;
                }
            }
        }
        if descendants().is_empty() {
            break;
        }
        if Instant::now() >= cleanup_deadline {
            result
                .errors
                .push("descendants survived cleanup deadline".into());
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    result.processes_killed = killed.len();
    if let Err(error) = capture(worker.stdout.as_mut().unwrap(), &mut stdout, &mut captured)
        .and_then(|()| capture(worker.stderr.as_mut().unwrap(), &mut stderr, &mut captured))
        && failure.is_none()
    {
        failure = Some(error);
    }
    let _ = stdout.sync_all();
    let _ = stderr.sync_all();
    docker_cleanup(config, cleanup_deadline, &mut result);
    result.complete = result.errors.is_empty();
    if result.complete
        && let Err(error) = fs::remove_dir_all(&config.root)
    {
        result.complete = false;
        result.errors.push(error.to_string());
    }
    super::publish(config, failure, result)
}

fn tagged(identity: &Identity, config: &Config) -> bool {
    let metadata = fs::metadata(format!("/proc/{}", identity.pid));
    if metadata.is_err() || metadata.unwrap().uid() != unsafe { libc::geteuid() } {
        return false;
    }
    if stat(identity.pid).is_none_or(|(birth, _)| birth != identity.birth) {
        return false;
    }
    let Ok(environment) = fs::read(format!("/proc/{}/environ", identity.pid)) else {
        return false;
    };
    let nonce = format!("SWITCHBOARD_E2E_NONCE={}", config.nonce);
    let root = format!("SWITCHBOARD_E2E_ROOT={}", config.root.display());
    environment
        .split(|byte| *byte == 0)
        .any(|entry| entry == nonce.as_bytes())
        && environment
            .split(|byte| *byte == 0)
            .any(|entry| entry == root.as_bytes())
}

fn verified_config(root: &Path) -> Result<Config, Failure> {
    let metadata = fs::symlink_metadata(root).map_err(io_failure)?;
    if !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(Failure::new(
            FailureClass::Harness,
            "cleanup.ownership",
            "cleanup",
            "ownership root must be a private same-user directory, not a symlink",
        ));
    }
    let canonical = fs::canonicalize(root).map_err(io_failure)?;
    let metadata = fs::symlink_metadata(canonical.join("owner.json")).map_err(io_failure)?;
    if !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.nlink() != 1
        || metadata.len() > 8 * 1024 * 1024
    {
        return Err(io_failure("invalid private ownership record"));
    }
    let config: Config =
        serde_json::from_reader(File::open(canonical.join("owner.json")).map_err(io_failure)?)
            .map_err(io_failure)?;
    if config.root != canonical
        || config.nonce.len() < 16
        || !config.nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
        || canonical.file_name().and_then(|name| name.to_str())
            != Some(format!("sbe-{}", config.nonce).as_str())
    {
        return Err(Failure::new(
            FailureClass::Harness,
            "cleanup.ownership",
            "cleanup",
            "root/nonce relationship does not identify a harness run",
        ));
    }
    Ok(config)
}

pub(super) fn cleanup(root: &Path) -> Result<Cleanup, Failure> {
    let config = verified_config(root)?;
    let deadline = Instant::now() + Duration::from_secs(config.plan.limits.cleanup_seconds.min(60));
    let mut result = Cleanup::default();
    let mut recorded: Vec<Identity> = File::open(root.join("processes.json"))
        .ok()
        .map(|file| serde_json::from_reader(file).map_err(io_failure))
        .transpose()?
        .unwrap_or_default();
    if let Ok(file) = File::open(root.join("supervisor.json")) {
        recorded.push(serde_json::from_reader(file).map_err(io_failure)?);
    }
    // Birth records are necessary but not sufficient: untrusted files cannot nominate arbitrary PIDs.
    for id in &recorded {
        if stat(id.pid).is_some_and(|(birth, state)| birth == id.birth && state != 'Z')
            && !tagged(id, &config)
        {
            return Err(Failure::new(
                FailureClass::Harness,
                "cleanup.ownership",
                "cleanup",
                format!("PID {} lacks the run's verified environment tags", id.pid),
            ));
        }
    }
    let mut owned: Vec<_> = recorded
        .into_iter()
        .filter(|id| tagged(id, &config))
        .filter_map(Owned::open)
        .collect();
    // Catch children born between the last journal commit and interrupted supervisor death.
    for entry in fs::read_dir("/proc").map_err(io_failure)?.flatten() {
        if let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|pid| pid.parse::<u32>().ok())
            .and_then(|pid| identity(pid).ok())
            && tagged(&id, &config)
            && !owned.iter().any(|process| process.identity.pid == id.pid)
            && let Some(process) = Owned::open(id)
        {
            owned.push(process);
        }
    }
    for process in &owned {
        let _ = process.signal(libc::SIGCONT);
        process.signal(libc::SIGKILL).map_err(io_failure)?;
    }
    result.processes_killed = owned.len();
    while owned.iter().any(Owned::alive) {
        if Instant::now() >= deadline {
            result.errors.push("owned process cleanup deadline".into());
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    docker_cleanup(&config, deadline, &mut result);
    result.complete = result.errors.is_empty();
    if result.complete {
        fs::remove_dir_all(root).map_err(io_failure)?;
    }
    atomic_json(&config.artifact.join("recovery-cleanup.json"), &result)?;
    Ok(result)
}

fn docker(args: &[&str], deadline: Instant) -> Result<String, String> {
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .as_secs()
        .min(30);
    if remaining == 0 {
        return Err("container cleanup budget exhausted".into());
    }
    let output = Command::new("timeout")
        .args(["--foreground", &remaining.to_string(), "docker"])
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(format!(
            "docker {} failed ({}): {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    if output.stdout.len() > 1024 * 1024 {
        return Err("container ownership observation exceeds bound".into());
    }
    String::from_utf8(output.stdout).map_err(|error| error.to_string())
}

fn docker_cleanup(config: &Config, deadline: Instant, result: &mut Cleanup) {
    if !config.root.join("private/docker-ownership.jsonl").exists() {
        return;
    }
    let label = format!("label=swactor.e2e={}", config.nonce);
    // Docker completes removals asynchronously. Retry only ownership-validated
    // resources until they disappear; a permanent ownership mismatch is reported.
    loop {
        let mut remaining = false;
        for kind in ["container", "network", "volume"] {
            let args = if kind == "container" {
                vec!["container", "ls", "-aq", "--no-trunc", "--filter", &label]
            } else {
                vec![kind, "ls", "-q", "--filter", &label]
            };
            let ids = match docker(&args, deadline) {
                Ok(ids) => ids,
                Err(error) => {
                    if !result.errors.contains(&error) {
                        result.errors.push(error);
                    }
                    remaining = true;
                    continue;
                }
            };
            for id in ids.lines().filter(|id| !id.is_empty()) {
                remaining = true;
                if !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
                {
                    result.errors.push("invalid owned Docker ID".into());
                    continue;
                }
                let template = match kind {
                    "container" => "{{.Id}} {{index .Config.Labels \"swactor.e2e\"}}",
                    "network" => "{{.Id}} {{index .Labels \"swactor.e2e\"}}",
                    _ => "{{.Name}} {{index .Labels \"swactor.e2e\"}}",
                };
                let inspected = match docker(&[kind, "inspect", "--format", template, id], deadline)
                {
                    Ok(value) => value,
                    Err(error) => {
                        // The resource may have vanished between list and inspect.
                        if !error.contains("No such")
                            && !error.contains("no such")
                            && !result.errors.contains(&error)
                        {
                            result.errors.push(error);
                        }
                        continue;
                    }
                };
                let parts: Vec<_> = inspected.split_whitespace().collect();
                if parts.len() != 2
                    || parts[1] != config.nonce
                    || !(parts[0] == id || kind == "network" && parts[0].starts_with(id))
                {
                    result.errors.push("Docker ownership mismatch".into());
                    continue;
                }
                let args = if kind == "container" {
                    vec![kind, "rm", "-f", parts[0]]
                } else {
                    vec![kind, "rm", parts[0]]
                };
                match docker(&args, deadline) {
                    Ok(_) => result.containers_removed += 1,
                    Err(error) => {
                        // "already in progress", "active endpoints" and "volume is
                        // in use" are transient ordering; another pass observes the
                        // exact resource again before any mutation.
                        let transient = error.contains("already in progress")
                            || error.contains("active endpoints")
                            || error.contains("volume is in use");
                        if !transient && !result.errors.contains(&error) {
                            result.errors.push(error);
                        }
                    }
                }
            }
        }
        if !remaining {
            break;
        }
        if Instant::now() >= deadline {
            result
                .errors
                .push("Docker cleanup deadline exhausted".into());
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cleanup_rejects_unowned_directory_before_signalling() {
        let root = std::env::temp_dir().join(format!("not-a-run-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        assert_eq!(cleanup(&root).unwrap_err().class, FailureClass::Harness);
        fs::remove_dir(root).unwrap();
    }
}
