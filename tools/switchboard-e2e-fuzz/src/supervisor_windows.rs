use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{FILETIME, HANDLE, WAIT_TIMEOUT};
use windows_sys::Win32::System::JobObjects::*;
use windows_sys::Win32::System::Threading::*;

use super::{Cleanup, Config, Identity};
use crate::case::{Failure, FailureClass};
use crate::evidence::{atomic_json, io_failure};

fn handle(raw: HANDLE) -> Result<OwnedHandle, Failure> {
    if raw.is_null() {
        Err(io_failure(std::io::Error::last_os_error()))
    } else {
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }
}
fn birth(process: &OwnedHandle) -> Result<String, Failure> {
    let mut created = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    if unsafe {
        GetProcessTimes(
            process.as_raw_handle(),
            &mut created,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io_failure(std::io::Error::last_os_error()));
    }
    Ok(((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime)).to_string())
}
pub(super) fn identity(pid: u32) -> Result<Identity, Failure> {
    let process = handle(unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    })?;
    Ok(Identity {
        pid,
        birth: birth(&process)?,
    })
}
fn job_name(config: &Config) -> Vec<u16> {
    format!("Local\\switchboard-e2e-{}\0", config.nonce)
        .encode_utf16()
        .collect()
}
fn active(job: &OwnedHandle) -> Result<u32, Failure> {
    let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    if unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(),
            JobObjectBasicAccountingInformation,
            (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
            std::mem::size_of_val(&accounting) as u32,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io_failure(std::io::Error::last_os_error()));
    }
    Ok(accounting.ActiveProcesses)
}

pub(super) fn worker_gate(config: &Config) -> Result<(), Failure> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !config.root.join("worker-assigned").exists() {
        if Instant::now() >= deadline {
            return Err(io_failure("independent Job assignment gate timed out"));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

fn capture(
    mut reader: impl Read + Send + 'static,
    path: &Path,
) -> std::thread::JoinHandle<Result<(), Failure>> {
    let path = path.to_owned();
    // Reader owns only a diagnostic pipe. Supervisor never waits for it before killing the Job.
    std::thread::spawn(move || {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(io_failure)?;
        let mut total = 0;
        let mut buffer = [0; 8192];
        loop {
            let count = reader.read(&mut buffer).map_err(io_failure)?;
            if count == 0 {
                break;
            }
            total += count;
            if total > 4 * 1024 * 1024 {
                return Err(io_failure("worker diagnostic stream exceeded 4 MiB"));
            }
            file.write_all(&buffer[..count]).map_err(io_failure)?;
        }
        file.sync_all().map_err(io_failure)
    })
}

pub(super) fn supervise(config: &Config) -> Result<(), Failure> {
    let caller = handle(unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            config.owner.pid,
        )
    })?;
    if birth(&caller)? != config.owner.birth {
        return Err(io_failure("caller birth identity changed"));
    }
    atomic_json(
        &config.root.join("supervisor.json"),
        &identity(std::process::id())?,
    )?;
    let job = handle(unsafe { CreateJobObjectW(std::ptr::null(), job_name(config).as_ptr()) })?;
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags =
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
    limits.BasicLimitInformation.ActiveProcessLimit = config.plan.limits.max_processes as u32;
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            std::mem::size_of_val(&limits) as u32,
        )
    } == 0
    {
        return Err(io_failure(std::io::Error::last_os_error()));
    }
    let mut worker = super::command(config, "worker")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(io_failure)?;
    if unsafe { AssignProcessToJobObject(job.as_raw_handle(), worker.as_raw_handle()) } == 0 {
        let error = std::io::Error::last_os_error();
        let _ = worker.kill();
        let _ = worker.wait();
        return Err(io_failure(error));
    }
    atomic_json(&config.root.join("worker.json"), &identity(worker.id())?)?;
    File::create(config.root.join("worker-assigned"))
        .and_then(|file| file.sync_all())
        .map_err(io_failure)?;
    let stdout = capture(
        worker.stdout.take().unwrap(),
        &config.artifact.join("worker.stdout"),
    );
    let stderr = capture(
        worker.stderr.take().unwrap(),
        &config.artifact.join("worker.stderr"),
    );
    let deadline = Instant::now() + Duration::from_secs(config.plan.limits.campaign_seconds);
    let mut failure = loop {
        if let Some(status) = worker.try_wait().map_err(io_failure)? {
            let result = File::open(config.artifact.join("workload.json"))
                .map_err(io_failure)
                .and_then(|file| {
                    serde_json::from_reader::<_, Option<Failure>>(file).map_err(io_failure)
                });
            break match result {
                Ok(value) if status.success() || value.is_some() => value,
                Ok(_) => Some(Failure::new(
                    FailureClass::Interrupted,
                    "worker-status",
                    "worker",
                    status.to_string(),
                )),
                Err(error) => Some(error),
            };
        }
        if unsafe { WaitForSingleObject(caller.as_raw_handle(), 0) } != WAIT_TIMEOUT {
            break Some(Failure::new(
                FailureClass::Interrupted,
                "owner-death",
                "runner",
                "controller exited",
            ));
        }
        if Instant::now() >= deadline {
            break Some(Failure::new(
                FailureClass::Deadline,
                "campaign-deadline",
                "runner",
                "workload deadline exhausted",
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut cleanup = Cleanup {
        processes_killed: active(&job)? as usize,
        ..Default::default()
    };
    if unsafe { TerminateJobObject(job.as_raw_handle(), 137) } == 0 {
        cleanup
            .errors
            .push(std::io::Error::last_os_error().to_string());
    }
    let cleanup_deadline = Instant::now() + Duration::from_secs(config.plan.limits.cleanup_seconds);
    while active(&job)? != 0 {
        if Instant::now() >= cleanup_deadline {
            cleanup.errors.push("Job still has active processes".into());
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = worker.wait();
    for thread in [stdout, stderr] {
        match thread.join() {
            Ok(Err(error)) => {
                if failure.is_none() {
                    failure = Some(error);
                }
            }
            Err(_) => cleanup.errors.push("diagnostic reader panicked".into()),
            Ok(Ok(())) => {}
        }
    }
    cleanup.complete = cleanup.errors.is_empty();
    if cleanup.complete {
        if let Err(error) = fs::remove_dir_all(&config.root) {
            cleanup.complete = false;
            cleanup.errors.push(error.to_string());
        }
    }
    super::publish(config, failure, cleanup)
}

pub(super) fn cleanup(root: &Path) -> Result<Cleanup, Failure> {
    use std::os::windows::fs::MetadataExt;
    let metadata = fs::symlink_metadata(root).map_err(io_failure)?;
    if !metadata.is_dir() || metadata.file_attributes() & 0x400 != 0 {
        return Err(io_failure("ownership root is not a normal directory"));
    }
    let config: Config =
        serde_json::from_reader(File::open(root.join("owner.json")).map_err(io_failure)?)
            .map_err(io_failure)?;
    if fs::canonicalize(root).map_err(io_failure)? != config.root
        || root.file_name().and_then(|name| name.to_str())
            != Some(format!("sbe-{}", config.nonce).as_str())
        || config.nonce.len() < 16
        || !config.nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(Failure::new(
            FailureClass::Harness,
            "cleanup.ownership",
            "cleanup",
            "root/nonce mismatch",
        ));
    }
    // Only the named run Job may be terminated. A PID in an artifact never authorizes a kill.
    let raw = unsafe { OpenJobObjectW(0x0004 | 0x0008, 0, job_name(&config).as_ptr()) };
    let mut result = Cleanup::default();
    if !raw.is_null() {
        let job = handle(raw)?;
        let id: Identity =
            serde_json::from_reader(File::open(root.join("worker.json")).map_err(io_failure)?)
                .map_err(io_failure)?;
        let process = handle(unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, id.pid) })?;
        let mut member = 0;
        if birth(&process)? != id.birth
            || unsafe { IsProcessInJob(process.as_raw_handle(), job.as_raw_handle(), &mut member) }
                == 0
            || member == 0
        {
            return Err(Failure::new(
                FailureClass::Harness,
                "cleanup.ownership",
                "cleanup",
                "worker birth/Job ownership mismatch",
            ));
        }
        result.processes_killed = active(&job)? as usize;
        if unsafe { TerminateJobObject(job.as_raw_handle(), 137) } == 0 {
            return Err(io_failure(std::io::Error::last_os_error()));
        }
        let deadline =
            Instant::now() + Duration::from_secs(config.plan.limits.cleanup_seconds.min(60));
        while active(&job)? > 0 {
            if Instant::now() >= deadline {
                return Err(io_failure("owned Job cleanup deadline"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    result.complete = true;
    fs::remove_dir_all(root).map_err(io_failure)?;
    atomic_json(&config.artifact.join("recovery-cleanup.json"), &result)?;
    Ok(result)
}
