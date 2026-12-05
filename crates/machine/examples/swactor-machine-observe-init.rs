//! Guest-side observer for the Linux launch contract. Build as a static executable.

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    use std::fs::{self, File, OpenOptions};
    use std::io::{self, Read, Write};
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use swactor_machine::linux::init;

    // Capture the inherited descriptors before opening any observation files. The
    // enumeration FD itself closes at the end of the loop and is not inherited.
    let mut fds = Vec::new();
    for entry in fs::read_dir("/proc/self/fd")? {
        let entry = entry?;
        let fd = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<i32>().ok())
            .ok_or_else(|| io::Error::other("invalid descriptor name"))?;
        fds.push(fd);
    }
    // SAFETY: F_GETFD only inspects the descriptor number and takes no third argument.
    fds.retain(|&fd| unsafe { libc::fcntl(fd, libc::F_GETFD) } >= 0);
    fds.sort_unstable();
    let fds = fds.iter().map(i32::to_string).collect::<Vec<_>>().join(",");

    init::verify_startup()?;
    let (expected, timing) = init::parse_launch(
        std::env::args_os()
            .skip(1)
            .map(|arg| arg.into_string().unwrap_or_default()),
    )?;
    let pid = std::process::id();
    let cwd = std::env::current_dir()?;
    let status = fs::read_to_string("/proc/self/status")?;
    let proc_self = status.lines().any(|line| line == "Pid:\t1");
    let cpus = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .ok_or_else(|| io::Error::other("missing CPU affinity in proc status"))?
        .trim();
    let dev_null = {
        let mut file = File::open("/dev/null")?;
        file.metadata()?.file_type().is_char_device() && file.read(&mut [0])? == 0
    };
    let sys_absent = absent("/sys")?;
    let host_sentinel_absent = absent("/home/swactor-launch-fixture/host-sentinel")?;
    let root_read_only = rustix::fs::statvfs("/")?
        .f_flag
        .contains(rustix::fs::StatVfsMountFlags::RDONLY);
    // The environment is fixed by the trusted namespace command. Report the
    // exact set rather than a bare boolean.
    let environment = {
        let raw = fs::read("/proc/self/environ")?;
        let mut vars: Vec<String> = raw
            .split(|byte| *byte == 0)
            .filter(|entry| !entry.is_empty())
            .map(|entry| String::from_utf8_lossy(entry).into_owned())
            .collect();
        vars.sort();
        vars.join(";")
    };
    // A PID that provably exists outside must not be resolvable here.
    let host_pid: u32 = fs::read_to_string("/host-pid")?
        .trim()
        .parse()
        .map_err(|_| io::Error::other("invalid host PID witness"))?;
    let host_pid_hidden = absent(&format!("/proc/{host_pid}"))?;
    let guest_pids = fs::read_dir("/proc")?
        .filter_map(Result::ok)
        .filter(|entry| {
            entry.file_name().to_str().is_some_and(|name| {
                !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_digit())
            })
        })
        .count();
    let mounts = {
        let text = fs::read_to_string("/proc/self/mountinfo")?;
        let mut rows = Vec::new();
        for line in text.lines() {
            let fields: Vec<&str> = line.split_ascii_whitespace().collect();
            let separator = fields
                .iter()
                .position(|field| *field == "-")
                .ok_or_else(|| io::Error::other("malformed mountinfo"))?;
            let writable = fields[5].split(',').any(|option| option == "rw") as u8;
            rows.push(format!(
                "{}|{writable}|{}",
                fields[4],
                fields[separator + 1]
            ));
        }
        rows.sort();
        rows.join(";")
    };
    let unix_socket = {
        let path = fs::read_to_string("/unix-socket")?;
        let path = path.trim();
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => "reachable",
            Err(error) => match error.raw_os_error() {
                Some(libc::ENOENT) => "absent",
                Some(libc::ECONNREFUSED) => "refused",
                _ => "error",
            },
        }
    };
    let tcp = {
        let port: u16 = fs::read_to_string("/tcp-port")?
            .trim()
            .parse()
            .map_err(|_| io::Error::other("invalid TCP witness port"))?;
        let target = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        match std::net::TcpStream::connect_timeout(&target, std::time::Duration::from_millis(500)) {
            Ok(_) => "reachable",
            Err(error) => match error.raw_os_error() {
                Some(libc::ECONNREFUSED) => "refused",
                Some(libc::ENETUNREACH) | Some(libc::EHOSTUNREACH) => "unreachable",
                _ => "timeout-or-error",
            },
        }
    };

    {
        let mut report = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open("/work/first-entry")?;
        // §9.5: the workload writes `/work` but cannot write the rootfs.
        let root_write_denied = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open("/root-write-probe/sentinel")
        {
            Err(error) => error.raw_os_error() == Some(libc::EROFS),
            Ok(_) => false,
        };
        writeln!(report, "pid={pid}")?;
        for (name, namespace) in [
            ("mnt", "mnt"),
            ("user", "user"),
            ("pid_ns", "pid"),
            ("ipc", "ipc"),
            ("uts", "uts"),
            ("net", "net"),
        ] {
            let inode = fs::metadata(format!("/proc/self/ns/{namespace}"))?.ino();
            writeln!(report, "{name}={inode}")?;
        }
        writeln!(
            report,
            "cpus={cpus}\ncwd={}\nenv={environment}\nfds={fds}\nroot_read_only={root_read_only}\nroot_write_denied={root_write_denied}\nproc_self={proc_self}\ndev_null={dev_null}\nsys_absent={sys_absent}\nhost_sentinel_absent={host_sentinel_absent}\nhost_pid_hidden={host_pid_hidden}\nguest_pids={guest_pids}\nmounts={mounts}\nunix_socket={unix_socket}\ntcp={tcp}",
            cwd.display()
        )?;
        report.flush()?;
        writeln!(report, "report-complete")?;
        report.flush()?;
    }
    init::run(io::stdin().lock(), io::stdout().lock(), expected, timing)
}

#[cfg(target_os = "linux")]
fn absent(path: &str) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error),
    }
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("swactor-machine-observe-init requires Linux");
    std::process::exit(1);
}
