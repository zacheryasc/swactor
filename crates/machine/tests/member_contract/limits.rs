use super::*;
use std::collections::BTreeSet;
use swactor_machine::model::{Allocation, PlacementError};

const LIMIT_PROBE: &str = "/limit-probe";
const MIB: u64 = 1024 * 1024;
const OOM_DEMAND: u64 = 48 * MIB;
const PID_LIMIT: u64 = 48;
const REUSE: &str = "limits-reuse";

async fn line(ticket: &mut ExecTicket) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\n") {
        match ticket.next().await.unwrap() {
            Some(ExecEvent::Output(frame)) if frame.stream == ExecStream::Stdout => {
                bytes.extend_from_slice(frame.bytes());
                assert!(bytes.len() <= 64, "oversized probe report: {bytes:?}");
            }
            unexpected => panic!("unexpected limit probe report: {unexpected:?}"),
        }
    }
    String::from_utf8(bytes).unwrap()
}

async fn ready_pid(ticket: &mut ExecTicket) -> i32 {
    line(ticket)
        .await
        .strip_prefix("ready ")
        .unwrap()
        .trim_end()
        .parse()
        .unwrap()
}

async fn terminal(ticket: &mut ExecTicket) -> ExecEnd {
    let Some(ExecEvent::Terminal(end)) = ticket.next().await.unwrap() else {
        panic!("unexpected limit probe output before terminal");
    };
    assert!(ticket.next().await.unwrap().is_none());
    end
}

async fn failed_cleanup(
    service: &Service,
    clock: &EngineHandle,
    id: InstanceId,
    reason: &str,
) -> Status {
    let deadline = Instant::now() + LIMIT;
    loop {
        let current = service
            .describe(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(
            current.stored.instance.phase,
            Phase::ShuttingDown,
            "{current:?}"
        );
        if current
            .stored
            .cleanup_error
            .as_deref()
            .is_some_and(|error| error.contains(reason))
        {
            return current;
        }
        assert!(
            Instant::now() < deadline,
            "no cleanup error containing {reason:?}: {current:?}"
        );
    }
}

async fn retry_cleanup(service: &Service, clock: &EngineHandle, id: InstanceId) {
    assert_eq!(
        service
            .terminate(budget(clock), id)
            .unwrap()
            .receive()
            .await
            .unwrap(),
        Phase::ShuttingDown
    );
}

async fn ping(service: &Service, clock: &EngineHandle, id: InstanceId) {
    assert_eq!(
        execute(service, clock, id, &[LIMIT_PROBE, "ping"]).await,
        (b"alive\n".to_vec(), Vec::new(), ExecEnd::Exited(0))
    );
}

fn allocated_cpus(allocation: &Allocation) -> String {
    allocation
        .cores()
        .iter()
        .flat_map(|core| core.siblings())
        .map(|cpu| cpu.0.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

async fn pid_pressure(
    service: &Service,
    clock: &EngineHandle,
    id: InstanceId,
    allocation: &Allocation,
    mode: &str,
) -> ExecTicket {
    let mut ticket = start(service, clock, id, &[LIMIT_PROBE, mode]).await;
    let leader = ready_pid(&mut ticket).await;
    mark(
        &format!("limit-{mode}-ready"),
        format!("{} {leader} {}", hex(&id.0), allocated_cpus(allocation)),
    );
    let report = line(&mut ticket).await;
    let report = report
        .strip_prefix("eagain ")
        .expect("EAGAIN from fork in the probe's child");
    mark(&format!("limit-{mode}-full"), report);
    wait_async(service, clock, id, &format!("limit-{mode}-proceed")).await;
    ticket
}

pub(super) async fn member(service: &Service, clock: &EngineHandle) {
    let sibling = create(service, clock, "limits-sibling").await;
    status(service, clock, sibling, Phase::Running).await;
    let mut sentinel = start(service, clock, sibling, &[LIMIT_PROBE, "sentinel"]).await;
    let sibling_pid = ready_pid(&mut sentinel).await;
    mark(
        "limit-sibling",
        format!("{} {sibling_pid}", hex(&sibling.0)),
    );

    let oom = create(service, clock, "limits-oom").await;
    let allocation = status(service, clock, oom, Phase::Running)
        .await
        .stored
        .instance
        .allocation;
    let mut pressure = start(service, clock, oom, &[LIMIT_PROBE, "oom"]).await;
    let pressure_pid = ready_pid(&mut pressure).await;
    mark("limit-oom-ready", format!("{} {pressure_pid}", hex(&oom.0)));
    assert!(matches!(
        terminal(&mut pressure).await,
        ExecEnd::InitLost(_)
    ));
    let loss = failed_cleanup(service, clock, oom, "cgroup.kill").await;
    assert!(
        loss.stored.startup_error.is_some(),
        "init loss must have initiated teardown: {loss:?}"
    );
    assert_eq!(loss.stored.instance.allocation, allocation);
    mark("limit-oom-lost", b"yes");
    wait_async(service, clock, oom, "limit-oom-unblock-cgroup").await;

    retry_cleanup(service, clock, oom).await;
    let held = failed_cleanup(service, clock, oom, "Busy").await;
    assert_eq!(held.stored.instance.allocation, allocation);
    let denied = service
        .create(budget(clock), token(REUSE), request(RAM))
        .unwrap()
        .receive()
        .await;
    assert!(
        matches!(
            denied,
            Err(ServiceError::Store(StoreError::Placement(
                PlacementError::InsufficientCores
            )))
        ),
        "{denied:?}"
    );
    mark("limit-oom-held", b"yes");
    assert_eq!(line(&mut sentinel).await, "alive\n");
    wait_async(service, clock, oom, "limit-oom-unpin").await;
    terminate(service, clock, oom).await;
    mark("limit-oom-removed", b"yes");

    let pid_target = create(service, clock, REUSE).await;
    let reused = status(service, clock, pid_target, Phase::Running)
        .await
        .stored
        .instance
        .allocation;
    assert_eq!(
        reused, allocation,
        "the confirmed release must make the allocation reusable"
    );
    let saturated = pid_pressure(service, clock, pid_target, &reused, "pids-cancel").await;
    drop(saturated); // Losing the output owner requests cancellation; there is no guest helper Exec.
    let deadline = Instant::now() + LIMIT;
    loop {
        let current = service
            .describe(budget(clock), pid_target)
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(current.stored.instance.phase, Phase::Running, "{current:?}");
        if !current.exec_busy {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the saturated Exec lease did not settle"
        );
    }
    ping(service, clock, pid_target).await;
    mark("limit-pids-cancelled", b"yes");
    assert_eq!(line(&mut sentinel).await, "alive\n");

    let mut saturated = pid_pressure(service, clock, pid_target, &reused, "pids-stop").await;
    terminate(service, clock, pid_target).await;
    let end = terminal(&mut saturated).await;
    assert!(
        matches!(end, ExecEnd::Cancelled | ExecEnd::InitLost(_)),
        "{end:?}"
    );
    mark("limit-pids-removed", b"yes");
    assert_eq!(line(&mut sentinel).await, "alive\n");
    assert_eq!(terminal(&mut sentinel).await, ExecEnd::Exited(0));
    ping(service, clock, sibling).await;
    terminate(service, clock, sibling).await;
    mark("limit-sibling-removed", b"yes");
}

fn control(leaf: &Path, name: &str) -> String {
    fs::read_to_string(leaf.join(name)).unwrap_or_else(|error| panic!("{leaf:?}/{name}: {error}"))
}

fn number(leaf: &Path, name: &str) -> u64 {
    control(leaf, name).trim().parse().unwrap()
}

fn event(text: &str, name: &str) -> u64 {
    text.lines()
        .find_map(|row| {
            let (key, value) = row.split_once(' ')?;
            (key == name).then(|| value.parse().unwrap())
        })
        .unwrap_or_else(|| panic!("missing {name} from kernel events: {text:?}"))
}

fn proc_field(status: &str, key: &str) -> String {
    status
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .unwrap()
        .trim()
        .into()
}

fn workdir(id: &str) -> PathBuf {
    Path::new(MOUNTS).join(id).join("data")
}

fn release(id: &str, barrier: &str) {
    fs::write(workdir(id).join(barrier), b"yes").unwrap();
}

fn probe_id(marker_name: &str) -> (String, i32) {
    let report = marker(marker_name);
    let (id, pid) = report.split_once(' ').unwrap();
    (id.into(), pid.parse().unwrap())
}

fn cgroup_path(pid: &str) -> PathBuf {
    let text = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    PathBuf::from(text.trim_end().strip_prefix("0::").unwrap())
}

fn caps(leaf: &Path) {
    assert_eq!(number(leaf, "memory.max"), u64::try_from(RAM).unwrap());
    assert_eq!(number(leaf, "memory.oom.group"), 1);
    assert_eq!(number(leaf, "memory.swap.max"), 0);
    assert_eq!(number(leaf, "memory.swap.current"), 0);
    assert_eq!(number(leaf, "pids.max"), PID_LIMIT);
}

fn vm_headroom(group: &Path) -> (u64, u64, u64) {
    let memory = fs::read_to_string("/proc/meminfo").unwrap();
    let ki_b = |key| {
        proc_field(&memory, key)
            .strip_suffix(" kB")
            .unwrap()
            .parse::<u64>()
            .unwrap()
            * 1024
    };
    let total = ki_b("MemTotal:");
    let available = ki_b("MemAvailable:");
    let cap = number(group, "memory.max");
    assert!(
        total >= 480 * MIB && available >= 128 * MIB,
        "VM lacks headroom: total={total}, available={available}"
    );
    assert!(
        cap <= total - 128 * MIB && number(group, "memory.current") + OOM_DEMAND < cap,
        "member parent's ceiling must bound the fixture without causing this OOM: max={cap}"
    );
    (total, available, cap)
}

struct Witness {
    fd: OwnedFd,
    init: OwnedFd,
    leaf: PathBuf,
    memory: String,
    pids: String,
}

impl Witness {
    fn new(leaf: PathBuf, pid: i32) -> Self {
        caps(&leaf);
        let fd = watch_pid(inner_pid(&leaf, pid));
        let init = watch_pid(inner_pid(&leaf, 1));
        let memory = control(&leaf, "memory.events");
        let pids = control(&leaf, "pids.events");
        Self {
            fd,
            init,
            leaf,
            memory,
            pids,
        }
    }

    fn alive(&self) {
        assert!(
            !exited(&self.fd) && !exited(&self.init),
            "sibling sentinel or init died"
        );
        assert_eq!(control(&self.leaf, "memory.events"), self.memory);
        assert_eq!(control(&self.leaf, "pids.events"), self.pids);
        caps(&self.leaf);
    }
}

fn assert_held(id: &str) {
    let (phase, cpus) = ledger(id);
    assert_eq!(phase, "shutting_down");
    assert!(
        cpus > 0,
        "the unconfirmed allocation's CPUs must remain held"
    );
    assert!(Path::new(POOL).join(format!("{id}.img")).is_file());
    assert!(workdir(id).is_dir());
    let charged: (i128, i128) = sql()
        .query_one(
            "SELECT sum(ram_bytes),sum(workspace_bytes) FROM instances WHERE phase <> 'terminated'",
            [],
            |row| {
                Ok((
                    i128::from(row.get::<_, i64>(0)?),
                    i128::from(row.get::<_, i64>(1)?),
                ))
            },
        )
        .unwrap();
    assert_eq!(charged, (2 * RAM, 2 * IMAGE));
}

fn observe_oom(group: &Path, sibling: &str, witness: &Witness, host: &OwnedFd) {
    let (id, probe) = probe_id("limit-oom-ready");
    let leaf = group.join(&id);
    caps(&leaf);
    let init = watch_pid(inner_pid(&leaf, 1));
    let allocator = watch_pid(inner_pid(&leaf, probe));
    assert!(!exited(&init) && !exited(&allocator));
    assert!(
        number(&leaf, "memory.current") >= 8 * MIB,
        "the probe has faulted in its pre-pressure pages"
    );
    let (total, available, cap) = vm_headroom(group);
    let ancestor_events = control(group, "memory.events.local");
    let before = control(&leaf, "memory.events");
    let pin = File::open(workdir(&id)).unwrap();
    let kill = leaf.join("cgroup.kill");
    let permissions = fs::metadata(&kill).unwrap().permissions();
    // Retain an observable empty cgroup until the root observer samples its
    // live counters. The production OOM settings and kill signal are untouched.
    fs::set_permissions(&kill, Permissions::from_mode(0o0)).unwrap();
    release(&id, "limit-oom");
    marker("limit-oom-lost");
    let after = control(&leaf, "memory.events");
    for key in ["max", "oom", "oom_kill", "oom_group_kill"] {
        assert!(
            event(&after, key) > event(&before, key),
            "leaf {key}: {before:?} -> {after:?}"
        );
    }
    wait(
        || (exited(&init) && exited(&allocator)).then_some(()),
        "OOM killed the original init and allocator",
    );
    assert_eq!(
        control(group, "memory.events.local"),
        ancestor_events,
        "the member parent must not hit an OOM or its limit"
    );
    caps(&leaf);
    witness.alive();
    assert!(!exited(host));
    assert_held(&id);
    fs::set_permissions(&kill, permissions).unwrap();
    mark("limit-oom-unblock-cgroup", b"yes");
    marker("limit-oom-held");
    absent(&leaf);
    assert_held(&id);
    release(sibling, "limit-oom-survived");
    drop(pin);
    mark("limit-oom-unpin", b"yes");
    marker("limit-oom-removed");
    assert_removed(group, &id);
    println!(
        "L03 48 MiB demand on 32 MiB: leaf memory.events {before:?} -> {after:?}; swap.max/current=0; original init+allocator died, sibling and outside sentinel survived; VM total/available={total}/{available}, parent max={cap}, parent local events unchanged; allocation held across cgroup and pinned workspace failures, then released"
    );
}

fn cpu_list(text: &str) -> BTreeSet<u32> {
    text.trim()
        .split(',')
        .flat_map(|item| {
            let (first, last) = item.split_once('-').unwrap_or((item, item));
            first.parse::<u32>().unwrap()..=last.parse::<u32>().unwrap()
        })
        .collect()
}

struct Saturated {
    id: String,
    idle: u64,
    events: u64,
    descendants: u32,
    processes: Vec<(Pid, OwnedFd)>,
}

fn observe_pid_pressure(group: &Path, mode: &str) -> Saturated {
    let ready = marker(&format!("limit-{mode}-ready"));
    let mut ready = ready.split_whitespace();
    let id = ready.next().unwrap().to_owned();
    let leaf = group.join(&id);
    let leader = inner_pid(&leaf, ready.next().unwrap().parse().unwrap());
    let assigned = cpu_list(ready.next().unwrap());
    assert!(ready.next().is_none());
    caps(&leaf);
    assert_eq!(cpu_list(&control(&leaf, "cpuset.cpus")), assigned);
    assert_eq!(cpu_list(&control(&leaf, "cpuset.cpus.effective")), assigned);
    let base = number(&leaf, "pids.current");
    let before = event(&control(&leaf, "pids.events"), "max");
    assert!(
        (4..PID_LIMIT).contains(&base),
        "baseline must include init, branch, and two leader threads: {base}"
    );
    release(&id, &format!("limit-{mode}"));

    let full = marker(&format!("limit-{mode}-full"));
    let mut full = full.split_whitespace();
    let branch = inner_pid(&leaf, full.next().unwrap().parse().unwrap());
    let descendants: u32 = full.next().unwrap().parse().unwrap();
    assert!(full.next().is_none());
    assert_eq!(base + u64::from(descendants), PID_LIMIT);
    assert_eq!(number(&leaf, "pids.current"), PID_LIMIT);
    let events = event(&control(&leaf, "pids.events"), "max");
    assert_eq!(
        events,
        before + 1,
        "exactly one failed fork reported EAGAIN"
    );

    let path = leaf.strip_prefix("/sys/fs/cgroup").unwrap();
    let mut seen_tids = BTreeSet::new();
    let mut seen_grandchildren = 0;
    let processes = pids(&leaf)
        .into_iter()
        .map(|pid| {
            let proc = Path::new("/proc").join(pid.as_raw_pid().to_string());
            let tasks = fs::read_dir(proc.join("task"))
                .unwrap()
                .map(|task| task.unwrap().path());
            let mut threads = 0;
            for task in tasks {
                let tid = task.file_name().unwrap().to_str().unwrap();
                let status = fs::read_to_string(task.join("status")).unwrap();
                assert_eq!(
                    cpu_list(&proc_field(&status, "Cpus_allowed_list:")),
                    assigned,
                    "affinity of host TID {tid}"
                );
                assert_eq!(
                    cgroup_path(tid).strip_prefix("/").unwrap(),
                    path,
                    "leaf of host TID {tid}"
                );
                let parent: i32 = proc_field(&status, "PPid:").parse().unwrap();
                if pid == branch {
                    assert_eq!(parent, leader.as_raw_pid());
                } else if parent == branch.as_raw_pid() {
                    seen_grandchildren += 1;
                }
                assert!(seen_tids.insert(tid.parse::<i32>().unwrap()));
                threads += 1;
            }
            assert_eq!(
                threads,
                if pid == leader { 2 } else { 1 },
                "host PID {pid:?}"
            );
            let fd = watch_pid(pid);
            assert!(!exited(&fd));
            (pid, fd)
        })
        .collect();
    let kernel_tids: BTreeSet<_> = control(&leaf, "cgroup.threads")
        .lines()
        .map(|tid| tid.parse::<i32>().unwrap())
        .collect();
    assert_eq!(seen_tids, kernel_tids);
    assert_eq!(u64::try_from(seen_tids.len()).unwrap(), PID_LIMIT);
    assert_eq!(seen_grandchildren, descendants);
    println!(
        "L02/L04 {mode}: all {PID_LIMIT} tasks (including leader pthread and {descendants} grandchildren) in {leaf:?} with complete assigned CPU set {assigned:?}; pids.current={PID_LIMIT}, pids.events max {before}->{events}, guest branch reported EAGAIN"
    );
    mark(&format!("limit-{mode}-proceed"), b"yes");
    Saturated {
        id,
        idle: base - 3,
        events,
        descendants,
        processes,
    }
}

fn observe_pids(group: &Path, sibling: &str, witness: &Witness, host: &OwnedFd) {
    let cancelled = observe_pid_pressure(group, "pids-cancel");
    let leaf = group.join(&cancelled.id);
    let idle: BTreeSet<_> = pids(&leaf).into_iter().map(Pid::as_raw_pid).collect();
    marker("limit-pids-cancelled");
    assert_eq!(number(&leaf, "pids.current"), cancelled.idle);
    assert_eq!(
        event(&control(&leaf, "pids.events"), "max"),
        cancelled.events
    );
    let retained: BTreeSet<_> = pids(&leaf).into_iter().map(Pid::as_raw_pid).collect();
    assert!(
        retained.is_subset(&idle),
        "cancel must not replace the idle native process tree"
    );
    assert_eq!(retained.len() as u64, cancelled.idle);
    assert_eq!(
        cancelled.processes.len() - retained.len(),
        cancelled.descendants as usize + 2
    );
    for (pid, fd) in &cancelled.processes {
        assert_eq!(
            exited(fd),
            !retained.contains(&pid.as_raw_pid()),
            "PID {pid:?} lifetime after cancellation"
        );
    }
    witness.alive();
    assert!(!exited(host));
    release(sibling, "limit-pids-cancel-survived");

    let stopped = observe_pid_pressure(group, "pids-stop");
    assert_eq!(stopped.id, cancelled.id);
    marker("limit-pids-removed");
    wait(
        || {
            stopped
                .processes
                .iter()
                .all(|(_, fd)| exited(fd))
                .then_some(())
        },
        "all saturated leaf pidfds ready after teardown",
    );
    assert_removed(group, &stopped.id);
    witness.alive();
    assert!(!exited(host));
    release(sibling, "limit-pids-stop-survived");
    release(sibling, "limit-finish");
    println!(
        "L04 saturated Exec cancellation reaped the entire command tree without another PID-limit event and a fresh Exec worked; termination while saturated removed all tasks and backing, sibling and outside sentinel remained live"
    );
}

pub(super) fn controller(group: &Path) {
    let (sibling, sentinel) = probe_id("limit-sibling");
    let witness = Witness::new(group.join(&sibling), sentinel);
    let mut host = command_spawn(Command::new("/bin/busybox").args(["sleep", "75"])).unwrap();
    let host_fd = watch_pid(Pid::from_raw(host.id().try_into().unwrap()).unwrap());
    let host_group = cgroup_path(&host.id().to_string());
    assert_eq!(host_group, cgroup_path("self"));
    assert!(
        !Path::new("/sys/fs/cgroup")
            .join(host_group.strip_prefix("/").unwrap())
            .starts_with(group)
    );
    observe_oom(group, &sibling, &witness, &host_fd);
    observe_pids(group, &sibling, &witness, &host_fd);
    marker("limit-sibling-removed");
    assert_removed(group, &sibling);
    assert!(!exited(&host_fd));
    pidfd_send_signal(&host_fd, Signal::TERM).unwrap();
    assert!(!child_wait(&mut host).unwrap().success());
}
