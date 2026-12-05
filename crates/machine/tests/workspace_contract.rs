#![cfg(target_os = "linux")]

//! Native workspace gate: `bash tools/swactor-machine/workspace-vm.sh`.
//! Even `cargo test -- --ignored` cannot perform privileged fixture operations
//! without the isolated guest's command line and two dedicated virtio disks.

use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt, symlink};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;

use rusqlite::{Connection, OpenFlags, params};
use swactor_machine::model::{Bytes, InstanceId, StoreId};
use swactor_machine::protocol::workspace::{
    Failure, FailureCode, FileId, Inventory, JournalState, Key, MAX_FRAME, Mutation,
    Observation as O, PoolId, ReplyOp, Request, RequestOp, decode_reply, decode_request,
    encode_request,
};
use swactor_machine::protocol::{Error, HEADER_BYTES};
use swactor_process::{child_kill, child_try_wait, child_wait, command_output, command_spawn};

#[path = "workspace_cases/crash.rs"]
mod crash;
#[path = "workspace_cases/host.rs"]
mod host;
#[path = "workspace_cases/prepare.rs"]
mod prepare;
#[path = "workspace_cases/remove.rs"]
mod remove;

const MEMBER: u32 = 1000;
const STORE: &str = "11111111111111111111111111111111";
const WRONG_STORE: &str = "22222222222222222222222222222222";
const POOL_UUID: [u8; 16] = 0x12345678_1234_4abc_8def_1234567890ab_u128.to_be_bytes();
const PRIMARY: InstanceId = InstanceId([0x22; 16]);
const SECONDARY: InstanceId = InstanceId([0x33; 16]);
const SENTINEL: &[u8] = b"workspace Stage 10 fixture sentinel\n";

fn require_guest() {
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_workspace_fixture=stage10"),
        "not the disposable workspace VM: run tools/swactor-machine/workspace-vm.sh"
    );
    for (disk, mount, serial) in [
        ("vda", "/state", "workspace-state"),
        ("vdb", "/pool", "workspace-pool"),
    ] {
        assert_eq!(
            fs::read_to_string(format!("/sys/block/{disk}/serial"))
                .unwrap()
                .trim(),
            serial
        );
        let record = mount_record(Path::new(mount));
        assert!(
            record.contains(&format!(" - ext4 /dev/{disk} ")),
            "{record}"
        );
    }
    assert_ne!(
        fs::metadata("/state").unwrap().dev(),
        fs::metadata("/pool").unwrap().dev(),
        "state and pool must be separate disposable filesystems"
    );
}

fn require_controller() {
    require_guest();
    assert!(rustix::process::geteuid().is_root());
}

fn mount_record(path: &Path) -> String {
    let table = fs::read_to_string("/proc/self/mountinfo").unwrap();
    table
        .lines()
        .find(|line| line.split_ascii_whitespace().nth(4) == path.to_str())
        .unwrap_or_else(|| panic!("no separate mount for {} in:\n{table}", path.display()))
        .to_owned()
}

fn mkdir(path: &Path, mode: u32) {
    fs::create_dir(path).unwrap();
    fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
}

struct Fixture {
    home: PathBuf,
    state: PathBuf,
    pool: PathBuf,
    mounts: PathBuf,
    host_floor_bytes: u64,
}

impl Fixture {
    fn new(case: &str) -> Self {
        Self::with_host_floor(case, 0)
    }

    fn with_host_floor(case: &str, host_floor_bytes: u64) -> Self {
        let fixture = Self::directories(case, host_floor_bytes);
        success(fixture.command("install", "serve.sock", MEMBER, STORE));
        fixture
    }

    fn directories(case: &str, host_floor_bytes: u64) -> Self {
        require_controller();
        let home = Path::new("/state").join(case);
        let state = home.join("journal");
        let pool = Path::new("/pool").join(case);
        let mounts = home.join("mounts");
        mkdir(&home, 0o755);
        mkdir(&state, 0o700);
        mkdir(&pool, 0o700);
        mkdir(&mounts, 0o755);
        Self {
            home,
            state,
            pool,
            mounts,
            host_floor_bytes,
        }
    }

    fn command(&self, op: &str, endpoint: &str, uid: u32, store: &str) -> Command {
        let mut command = Command::new("/bin/swactor-machine-workspace");
        command
            .arg(op)
            .arg(&self.state)
            .arg(&self.pool)
            .arg(&self.mounts)
            .arg(self.home.join(endpoint))
            .arg(uid.to_string())
            .arg(store)
            .arg(self.host_floor_bytes.to_string())
            .arg((256 * 1024 * 1024).to_string());
        command
    }

    fn serve(&self, endpoint: &str) -> Daemon {
        self.serve_for(endpoint, STORE)
    }

    fn serve_for(&self, endpoint: &str, store: &str) -> Daemon {
        let mut command = self.command("serve", endpoint, MEMBER, store);
        command.stdout(Stdio::piped());
        let mut daemon = Daemon {
            child: command_spawn(&mut command).unwrap(),
            socket: self.home.join(endpoint),
        };
        // The service publishes this event only after binding and registering
        // its socket. Guest and host watchdogs bound every controller wait.
        let mut ready = String::new();
        BufReader::new(daemon.child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready.trim_end(), "workspace inspection ready");
        let metadata = fs::symlink_metadata(&daemon.socket).unwrap();
        assert!(metadata.file_type().is_socket());
        assert_eq!((metadata.uid(), metadata.mode() & 0o777), (MEMBER, 0o600));
        daemon
    }

    fn rejection(&self, op: &str, endpoint: &str, uid: u32, store: &str, diagnostic: &str) {
        let output = run(self.command(op, endpoint, uid, store));
        assert!(
            output.status.code().is_some_and(|code| code != 0),
            "{output:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(diagnostic),
            "expected {diagnostic:?}; got {stderr:?}"
        );
        assert!(
            !self.home.join(endpoint).exists(),
            "rejected owner published a socket"
        );
    }

    fn image(&self, instance: InstanceId) -> PathBuf {
        self.pool.join(format!("{}.img", hex(&instance.0)))
    }

    fn mount(&self, instance: InstanceId) -> PathBuf {
        self.mounts.join(hex(&instance.0))
    }

    fn pool_id(&self) -> PoolId {
        PoolId {
            filesystem_uuid: POOL_UUID,
            directory_inode: fs::metadata(&self.pool).unwrap().ino(),
        }
    }

    fn journal(&self, expected_instances: i64) -> JournalSnapshot {
        let path = self.state.join("workspace.sqlite3");
        let meta = fs::symlink_metadata(&path).unwrap();
        assert!(meta.is_file());
        assert_eq!((meta.uid(), meta.mode() & 0o077), (0, 0));
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let binding = db
            .query_one(
                "SELECT store_uuid, member_uid, owner_epoch, pool_uuid FROM binding",
                [],
                |row| {
                    Ok((
                        row.get::<_, [u8; 16]>(0)?,
                        row.get::<_, u32>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, [u8; 16]>(3)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(binding, ([0x11; 16], MEMBER, 1, POOL_UUID));
        let instances: i64 = db
            .query_one("SELECT count(*) FROM instances", [], |row| row.get(0))
            .unwrap();
        assert_eq!(instances, expected_instances);
        JournalSnapshot {
            identity: Entry::at(&path),
            contents: fs::read(path).unwrap(),
        }
    }
}

struct Daemon {
    child: Child,
    socket: PathBuf,
}

struct CutDaemon {
    daemon: Daemon,
    signals: BufReader<std::process::ChildStdout>,
}

fn crash_owner(
    fixture: &Fixture,
    endpoint: &str,
    cut: Option<&str>,
    formatter: Option<&str>,
) -> CutDaemon {
    let mut command = Command::new("/bin/workspace-crash-owner");
    command
        .args([
            "--ignored",
            "--exact",
            "linux::workspace::crash_fixture::serve",
            "--nocapture",
            "--color",
            "never",
        ])
        .env(
            "SWACTOR_WORKSPACE_FIXTURE_CASE",
            fixture.home.file_name().unwrap(),
        )
        .env("SWACTOR_WORKSPACE_FIXTURE_ENDPOINT", endpoint)
        .env_remove("SWACTOR_WORKSPACE_CRASH_CUT")
        .env_remove("SWACTOR_WORKSPACE_FORMAT_MODE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    if let Some(cut) = cut {
        command.env("SWACTOR_WORKSPACE_CRASH_CUT", cut);
    }
    if let Some(formatter) = formatter {
        command.env("SWACTOR_WORKSPACE_FORMAT_MODE", formatter);
    }
    let mut daemon = Daemon {
        child: command_spawn(&mut command).unwrap(),
        socket: fixture.home.join(endpoint),
    };
    let mut signals = BufReader::new(daemon.child.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(
            signals.read_line(&mut line).unwrap(),
            0,
            "crash owner did not start"
        );
        if line.trim_end().ends_with("workspace inspection ready") {
            break;
        }
    }
    let metadata = fs::symlink_metadata(&daemon.socket).unwrap();
    assert!(metadata.file_type().is_socket());
    assert_eq!((metadata.uid(), metadata.mode() & 0o777), (MEMBER, 0o600));
    CutDaemon { daemon, signals }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "daemon {} endpoint before cleanup: {:?}",
                self.child.id(),
                fs::symlink_metadata(&self.socket)
            );
        }
        if matches!(child_try_wait(&mut self.child), Ok(None)) {
            let _ = child_kill(&mut self.child);
            let _ = child_wait(&mut self.child);
        }
        // The fixture preserves the crashed socket for same-path recovery checks.
    }
}

fn run(mut command: Command) -> Output {
    command_output(&mut command).unwrap()
}

fn success(command: Command) -> Output {
    let output = run(command);
    assert!(output.status.success(), "{output:?}");
    output
}

#[derive(Debug, PartialEq, Eq)]
struct Entry {
    device: u64,
    inode: u64,
    mode: u32,
    uid: u32,
    gid: u32,
    links: u64,
    len: u64,
    blocks: u64,
}

impl Entry {
    fn at(path: &Path) -> Self {
        let meta = fs::symlink_metadata(path).unwrap();
        Self {
            device: meta.dev(),
            inode: meta.ino(),
            mode: meta.mode(),
            uid: meta.uid(),
            gid: meta.gid(),
            links: meta.nlink(),
            len: meta.len(),
            blocks: meta.blocks(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct JournalSnapshot {
    identity: Entry,
    contents: Vec<u8>,
}

fn entries(path: &Path) -> Vec<(PathBuf, Entry)> {
    let mut rows = fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (PathBuf::from(entry.file_name()), Entry::at(&entry.path()))
        })
        .collect::<Vec<_>>();
    rows.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    rows
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

fn unhex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    text.as_bytes()
        .chunks_exact(2)
        .map(|digits| u8::from_str_radix(std::str::from_utf8(digits).unwrap(), 16).unwrap())
        .collect()
}

fn is_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected
    )
}

fn send_request(mut stream: &UnixStream, request: &[u8]) {
    // The unauthorized peer can be closed before either write or half-close.
    for result in [stream.write_all(request), stream.shutdown(Shutdown::Write)] {
        if let Err(error) = result {
            assert!(is_closed(&error), "request I/O failed: {error}");
        }
    }
}

fn read_response(stream: UnixStream) -> Vec<u8> {
    let mut reply = Vec::new();
    if let Err(error) = stream.take((MAX_FRAME + 1) as u64).read_to_end(&mut reply) {
        assert!(
            is_closed(&error) && reply.is_empty(),
            "response I/O failed: {error}"
        );
    }
    assert!(reply.len() <= MAX_FRAME, "unbounded response");
    reply
}

fn exchange(socket: &Path, request: &[u8]) -> Vec<u8> {
    let stream = UnixStream::connect(socket).unwrap();
    send_request(&stream, request);
    read_response(stream)
}

// Execute the connector in another process, never by changing the test
// harness's effective UID. setpriv clears supplementary groups before exec.
#[test]
#[ignore = "workspace VM's non-privileged socket client, not a standalone case"]
fn member_exchange() {
    require_guest();
    assert_eq!(rustix::process::geteuid().as_raw(), MEMBER);
    assert_eq!(rustix::process::getegid().as_raw(), MEMBER);
    let socket = std::env::var_os("SWACTOR_VM_MEMBER_SOCKET").unwrap();
    let first = std::env::var("SWACTOR_VM_MEMBER_FRAME").unwrap();
    let second = std::env::var("SWACTOR_VM_MEMBER_SECOND_FRAME").ok();
    // Connect and submit both requests before observing either reply.
    let exchanges: Vec<_> = [Some(first), second]
        .into_iter()
        .flatten()
        .map(|encoded| {
            let request = unhex(&encoded);
            assert!(request.len() <= MAX_FRAME + 1);
            (UnixStream::connect(&socket).unwrap(), request)
        })
        .collect();
    for (stream, request) in &exchanges {
        send_request(stream, request);
    }
    if std::env::var_os("SWACTOR_VM_MEMBER_ABANDON").is_some() {
        return;
    }
    for (stream, _) in exchanges {
        println!("SWACTOR_VM_REPLY={}", hex(&read_response(stream)));
    }
}

fn member_command(case: &str) -> Command {
    let mut command = Command::new("/bin/setpriv");
    command.args([
        "--reuid=1000",
        "--regid=1000",
        "--clear-groups",
        "/bin/workspace_contract",
        "--ignored",
        "--exact",
        case,
        "--nocapture",
    ]);
    command
}

fn member(socket: &Path, frame: &[u8]) -> Vec<u8> {
    let [reply] = member_exchanges(socket, [frame]);
    reply
}

fn member_exchange_command(socket: &Path, frames: &[&[u8]]) -> Command {
    assert!((1..=2).contains(&frames.len()));
    let mut command = member_command("member_exchange");
    command
        .env("SWACTOR_VM_MEMBER_SOCKET", socket)
        .env("SWACTOR_VM_MEMBER_FRAME", hex(frames[0]))
        .env_remove("SWACTOR_VM_MEMBER_SECOND_FRAME")
        .env_remove("SWACTOR_VM_MEMBER_ABANDON");
    if let Some(second) = frames.get(1) {
        command.env("SWACTOR_VM_MEMBER_SECOND_FRAME", hex(second));
    }
    command
}

fn member_exchanges<const N: usize>(socket: &Path, frames: [&[u8]; N]) -> [Vec<u8>; N] {
    member_replies(success(member_exchange_command(socket, &frames)))
}

fn member_replies<const N: usize>(output: Output) -> [Vec<u8>; N] {
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let mut replies = stdout
        .split_ascii_whitespace()
        .filter_map(|word| word.strip_prefix("SWACTOR_VM_REPLY="));
    let observed = std::array::from_fn(|_| {
        unhex(
            replies
                .next()
                .unwrap_or_else(|| panic!("missing client result: {stdout}")),
        )
    });
    assert_eq!(replies.next(), None, "extra client result");
    observed
}

fn request(sequence: i64, operation: RequestOp) -> Request {
    at_epoch(1, sequence, operation)
}

fn at_epoch(owner_epoch: i64, sequence: i64, operation: RequestOp) -> Request {
    Request {
        key: Key {
            store: StoreId::from_bytes([0x11; 16]),
            owner_epoch,
            sequence,
        },
        operation,
    }
}

fn frame(request: &Request) -> Vec<u8> {
    encode_request(&mut [0; MAX_FRAME], request)
        .unwrap()
        .to_vec()
}

fn call(daemon: &Daemon, request: Request) -> ReplyOp {
    let reply = member(&daemon.socket, &frame(&request));
    decode_reply(&reply, &request)
        .unwrap_or_else(|error| panic!("reply for {request:?}: {error}; raw bytes {reply:?}"))
        .operation
}

fn inspect(
    daemon: &Daemon,
    sequence: i64,
    instance: InstanceId,
) -> Result<Inventory, Box<Failure>> {
    match call(daemon, request(sequence, RequestOp::Inspect(instance))) {
        ReplyOp::Inspect(_, answer) => answer.map_err(Box::new),
        other => panic!("unexpected Inspect reply: {other:?}"),
    }
}

fn assert_empty_inventory(inventory: Inventory) {
    assert_eq!(inventory.journal, O::Absent);
    assert_eq!(inventory.file, O::Absent);
    assert_eq!(inventory.mount, O::Absent);
    assert_conservative(inventory);
}

fn assert_conservative(inventory: Inventory) {
    assert_eq!(inventory.loop_device, O::Unknown);
    assert_eq!(inventory.loop_backing, O::Unknown);
    assert_eq!(inventory.open_image_references, O::Unknown);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w04_authentication_and_malformed_frames_have_no_effects() {
    let fixture = Fixture::new("w04");
    let sentinel = fixture.pool.join("foreign-sentinel");
    fs::write(&sentinel, SENTINEL).unwrap();
    let daemon = fixture.serve("serve.sock");
    let journal = fixture.journal(0);
    let pool = entries(&fixture.pool);
    let mounts = entries(&fixture.mounts);
    let mount_table = fs::read_to_string("/proc/self/mountinfo").unwrap();
    let loops = loop_list();

    assert_empty_inventory(inspect(&daemon, 1, PRIMARY).unwrap());
    let inspect_request = request(2, RequestOp::Inspect(PRIMARY));
    let valid = frame(&inspect_request);
    assert!(
        exchange(&daemon.socket, &valid).is_empty(),
        "root is not the bound OS peer"
    );

    let prepare = RequestOp::Prepare {
        instance: PRIMARY,
        size: Bytes::new(64 * 1024 * 1024).unwrap(),
        expected_pool: fixture.pool_id(),
    };
    assert!(
        exchange(&daemon.socket, &frame(&request(3, prepare))).is_empty(),
        "root must not be admitted to Prepare",
    );
    for (sequence, op) in [(3, prepare), (4, RequestOp::Remove(PRIMARY))] {
        let bound = request(sequence, op);
        let mut wrong = bound;
        wrong.key.store = StoreId::from_bytes([0x22; 16]);
        let mut later = bound;
        later.key.owner_epoch = 2;
        for (request, code) in [
            (wrong, FailureCode::StoreMismatch),
            (later, FailureCode::StaleEpoch),
        ] {
            match call(&daemon, request) {
                ReplyOp::Prepare(_, Err(failure)) | ReplyOp::Remove(_, Err(failure)) => {
                    assert_eq!(
                        failure,
                        Failure {
                            code,
                            inventory: Inventory::default()
                        }
                    );
                }
                other => panic!("unexpected mutation response: {other:?}"),
            }
        }
    }
    for (sequence, operation) in [(4, RequestOp::Remove(PRIMARY)), (5, RequestOp::Fence)] {
        assert!(exchange(&daemon.socket, &frame(&request(sequence, operation))).is_empty());
    }
    let mut wrong_fence = at_epoch(2, 5, RequestOp::Fence);
    wrong_fence.key.store = StoreId::from_bytes([0x22; 16]);
    assert_eq!(
        call(&daemon, wrong_fence),
        ReplyOp::Fence(Err(FailureCode::StoreMismatch))
    );
    let mut wrong_inspect = inspect_request;
    wrong_inspect.key.store = StoreId::from_bytes([0x22; 16]);
    let mut future_inspect = inspect_request;
    future_inspect.key.owner_epoch = 2;
    for (req, code) in [
        (wrong_inspect, FailureCode::StoreMismatch),
        (future_inspect, FailureCode::StaleEpoch),
    ] {
        assert_eq!(
            call(&daemon, req),
            ReplyOp::Inspect(
                PRIMARY,
                Err(Failure {
                    code,
                    inventory: Inventory::default()
                })
            )
        );
    }
    assert_eq!(
        call(&daemon, request(5, RequestOp::Fence)),
        ReplyOp::Fence(Ok(()))
    );

    // Start with production codec frames, varying just the ordinary field or
    // boundary under test; the encoder intentionally cannot emit these inputs.
    let instance_field = HEADER_BYTES + 16 + 8 + 8;
    let mut missing_id = valid.clone();
    missing_id[instance_field..].fill(0);
    let prepare_frame = frame(&request(6, prepare));
    let size_field = instance_field + 16;
    let mut overflow = prepare_frame.clone();
    overflow[size_field..size_field + 8].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut unaligned = prepare_frame;
    unaligned[size_field..size_field + 8]
        .copy_from_slice(&(64 * 1024 * 1024 + 1_u64).to_le_bytes());
    let mut extra_field = valid.clone();
    extra_field.extend_from_slice(b"fixture-option");
    let length = (extra_field.len() - 2) as u16;
    extra_field[..2].copy_from_slice(&length.to_le_bytes());
    let mut extra_frame = valid.clone();
    extra_frame.extend_from_slice(&valid);
    for (name, invalid, expected) in [
        ("truncated ID", &valid[..valid.len() - 1], Error::Truncated),
        ("zero ID", &missing_id[..], Error::Identity),
        ("unsupported aligned range", &overflow[..], Error::Value),
        ("unsupported alignment", &unaligned[..], Error::Value),
        ("extra request field", &extra_field[..], Error::Trailing),
        ("second request", &extra_frame[..], Error::Trailing),
    ] {
        assert_eq!(decode_request(invalid), Err(expected), "{name}");
        assert!(
            member(&daemon.socket, invalid).is_empty(),
            "daemon replied to {name}"
        );
    }
    assert_empty_inventory(inspect(&daemon, 7, PRIMARY).unwrap());

    assert_eq!(fixture.journal(0), journal);
    assert_eq!(entries(&fixture.pool), pool);
    assert_eq!(entries(&fixture.mounts), mounts);
    assert_eq!(
        fs::read_to_string("/proc/self/mountinfo").unwrap(),
        mount_table
    );
    assert_eq!(loop_list(), loops);
    assert_eq!(fs::read(sentinel).unwrap(), SENTINEL);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w07_symlinks_and_replaced_pool_are_not_absence() {
    let fixture = Fixture::new("w07");
    let daemon = fixture.serve("serve.sock");
    let journal = fixture.journal(0);
    let original_pool = fixture.pool_id();
    assert_empty_inventory(inspect(&daemon, 1, PRIMARY).unwrap());

    let target = fixture.pool.join("fixture-target");
    fs::write(&target, SENTINEL).unwrap();
    let image_link = fixture.image(PRIMARY);
    symlink("fixture-target", &image_link).unwrap();
    let mount_target = fixture.mounts.join("fixture-target-dir");
    mkdir(&mount_target, 0o755);
    let mount_sentinel = mount_target.join("sentinel");
    fs::write(&mount_sentinel, SENTINEL).unwrap();
    let mount_link = fixture.mount(SECONDARY);
    symlink("fixture-target-dir", &mount_link).unwrap();
    let original_entries = entries(&fixture.pool);
    let mount_entries = entries(&fixture.mounts);

    let image_reply = inspect(&daemon, 2, PRIMARY).unwrap_err();
    assert_eq!(image_reply.code, FailureCode::OwnershipMismatch);
    assert_eq!(image_reply.inventory.file, O::Error);
    assert_conservative(image_reply.inventory);
    let mount_reply = inspect(&daemon, 3, SECONDARY).unwrap_err();
    assert_eq!(mount_reply.code, FailureCode::OwnershipMismatch);
    assert_eq!(mount_reply.inventory.mount, O::Error);
    assert_conservative(mount_reply.inventory);

    assert_eq!(fixture.journal(0), journal);
    for (sequence, instance) in [(3, PRIMARY), (4, SECONDARY)] {
        assert_eq!(
            remove::remove_failure(&daemon, request(sequence, RequestOp::Remove(instance))).code,
            FailureCode::OwnershipMismatch
        );
    }
    let moved = fixture.pool.with_extension("original");
    fs::rename(&fixture.pool, &moved).unwrap();
    mkdir(&fixture.pool, 0o700);
    let replacement_pool = fixture.pool_id();
    assert_ne!(
        replacement_pool.directory_inode,
        original_pool.directory_inode
    );
    let replacement_sentinel = fixture.pool.join("replacement");
    fs::write(&replacement_sentinel, SENTINEL).unwrap();
    let replacement_entries = entries(&fixture.pool);
    let reply = inspect(&daemon, 4, PRIMARY).unwrap_err();
    assert_eq!(reply.code, FailureCode::OwnershipMismatch);
    assert_eq!(reply.inventory.file, O::Error);
    assert_conservative(reply.inventory);
    assert_eq!(
        remove::remove_failure(&daemon, request(5, RequestOp::Remove(PRIMARY))).code,
        FailureCode::OwnershipMismatch
    );
    drop(daemon);
    fixture.rejection(
        "serve",
        "changed-pool.sock",
        MEMBER,
        STORE,
        "pool directory or filesystem identity changed",
    );

    assert_eq!(entries(&moved), original_entries);
    assert_eq!(
        fs::read_link(moved.join(image_link.file_name().unwrap())).unwrap(),
        Path::new("fixture-target")
    );
    assert_eq!(fs::read(moved.join("fixture-target")).unwrap(), SENTINEL);
    assert_eq!(entries(&fixture.pool), replacement_entries);
    assert_eq!(fs::read(replacement_sentinel).unwrap(), SENTINEL);
    assert_eq!(entries(&fixture.mounts), mount_entries);
    assert_eq!(
        fs::read_link(mount_link).unwrap(),
        Path::new("fixture-target-dir")
    );
    assert_eq!(fs::read(mount_sentinel).unwrap(), SENTINEL);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w07_recorded_partial_image_requires_a_native_identity_match() {
    use std::time::UNIX_EPOCH;

    const IMAGE_BYTES: u64 = 64 * 1024 * 1024;
    const REPLACEMENT: &[u8] = b"unrecorded fixture replacement\n";
    let fixture = Fixture::new("partial");
    let image = fixture.image(PRIMARY);
    let create = |path: &Path, marker: &[u8]| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .unwrap();
        file.set_len(IMAGE_BYTES).unwrap();
        file.write_all(marker).unwrap();
        file.sync_all().unwrap();
    };
    create(&image, SENTINEL);
    let native = fs::metadata(&image).unwrap();
    let birth = native
        .created()
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap();

    // Seed one partial record before any daemon owns this fresh journal. This
    // makes a native identity control, not a successful Prepare or funding test.
    let db = Connection::open(fixture.state.join("workspace.sqlite3")).unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO instances (
                instance, state, image_bytes, prepare_epoch, prepare_seq,
                image_inode, image_birth_seconds, image_birth_nanos
             ) VALUES (?1, 1, ?2, 1, 7, ?3, ?4, ?5)",
            params![
                PRIMARY.0.as_slice(),
                IMAGE_BYTES,
                native.ino(),
                birth.as_secs(),
                birth.subsec_nanos()
            ],
        )
        .unwrap(),
        1,
    );
    db.close().unwrap();

    let daemon = fixture.serve("serve.sock");
    let journal = fixture.journal(1);
    let matched = inspect(&daemon, 1, PRIMARY).unwrap();
    assert_eq!(matched.journal, O::Present(JournalState::Preparing));
    assert_eq!(matched.outstanding_prepare, O::Absent);
    assert_eq!(
        matched.file,
        O::Present(FileId {
            filesystem_uuid: POOL_UUID,
            inode: native.ino()
        })
    );
    assert_conservative(matched);

    let original = fixture.pool.join("original-partial.img");
    fs::rename(&image, &original).unwrap();
    create(&image, REPLACEMENT);
    assert_ne!(fs::metadata(&image).unwrap().ino(), native.ino());
    let pool = entries(&fixture.pool);
    let failure = inspect(&daemon, 2, PRIMARY).unwrap_err();
    assert_eq!(failure.code, FailureCode::OwnershipMismatch);
    assert_eq!(failure.inventory.file, O::Error);
    assert_eq!(failure.inventory.journal, matched.journal);
    assert_eq!(
        failure.inventory.outstanding_prepare,
        matched.outstanding_prepare
    );
    assert_conservative(failure.inventory);
    assert_eq!(fixture.journal(1), journal);
    let failure = remove::remove_failure(&daemon, request(3, RequestOp::Remove(PRIMARY)));
    assert_eq!(failure.code, FailureCode::OwnershipMismatch);
    assert_eq!(
        failure.inventory.journal,
        O::Present(JournalState::Tombstoned)
    );

    assert_eq!(entries(&fixture.pool), pool);
    assert_eq!(fs::metadata(&original).unwrap().ino(), native.ino());
    let assert_prefix = |path: &Path, marker: &[u8]| {
        let mut read = vec![0; marker.len()];
        File::open(path).unwrap().read_exact(&mut read).unwrap();
        assert_eq!(read, marker);
    };
    assert_prefix(&original, SENTINEL);
    assert_prefix(&image, REPLACEMENT);
}

fn loop_list() -> Vec<u8> {
    loop_table("NAME,MAJ:MIN,BACK-INO,BACK-MAJ:MIN,BACK-FILE,RO")
}

fn loop_table(columns: &str) -> Vec<u8> {
    let mut command = Command::new("/bin/losetup");
    command.args(["--list", "--noheadings", "--output", columns]);
    success(command).stdout
}

struct ForeignResources {
    mounts: Vec<PathBuf>,
    mappings: Vec<PathBuf>,
}

impl Drop for ForeignResources {
    fn drop(&mut self) {
        let mut failed = false;
        for target in self.mounts.iter().rev() {
            let mut command = Command::new("/bin/umount");
            command.arg(target);
            let output = run(command);
            if !output.status.success() {
                eprintln!("failed to release foreign fixture mount {target:?}: {output:?}");
                failed = true;
            }
        }
        for mapping in &self.mappings {
            let mut command = Command::new("/bin/losetup");
            command.arg("-d").arg(mapping);
            let output = run(command);
            if !output.status.success() {
                eprintln!("failed to release foreign fixture loop {mapping:?}: {output:?}");
                failed = true;
            }
        }
        assert!(
            !failed || thread::panicking(),
            "foreign fixture cleanup failed"
        );
    }
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_w09_foreign_image_mount_and_loop_survive_removal() {
    let fixture = Fixture::new("w09");
    let owned = InstanceId([0x44; 16]);
    let outputs = prepare::Outputs::new(&fixture, [owned]);
    let mut foreign = ForeignResources {
        mounts: Vec::new(),
        mappings: Vec::new(),
    };
    let daemon = fixture.serve("serve.sock");
    let journal = fixture.journal(0);
    let image = fixture.image(PRIMARY);
    fs::write(&image, SENTINEL).unwrap();
    let backing = fixture.pool.join("sibling-loop.img");
    let reused_backing = fixture.pool.join("reused-loop.img");
    let make_backing = |path: &Path, marker: &[u8]| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap();
        file.set_len(128 * 1024).unwrap();
        file.write_all(marker).unwrap();
        file.sync_all().unwrap();
    };
    make_backing(&backing, SENTINEL);
    let reused_marker = b"foreign backing on the former workspace loop\n";
    make_backing(&reused_backing, reused_marker);

    let mut losetup = Command::new("/bin/losetup");
    losetup
        .args(["--find", "--show", "--read-only"])
        .arg(&backing);
    let mapping = PathBuf::from(String::from_utf8(success(losetup).stdout).unwrap().trim());
    foreign.mappings.push(mapping.clone());
    let mapped_device = fs::metadata(&mapping).unwrap();
    assert!(mapped_device.file_type().is_block_device());
    let source = fixture.home.join("foreign-mount-source");
    mkdir(&source, 0o755);
    fs::write(source.join("sentinel"), SENTINEL).unwrap();
    let target = fixture.mount(SECONDARY);
    let sibling = fixture.home.join("sibling-mount");
    for mount in [&target, &sibling] {
        mkdir(mount, 0o755);
        let mut bind = Command::new("/bin/mount");
        bind.args(["-o", "bind"]).arg(&source).arg(mount);
        success(bind);
        foreign.mounts.push(mount.clone());
        assert_eq!(fs::read(mount.join("sentinel")).unwrap(), SENTINEL);
        assert_eq!(
            Entry::at(&mount.join("sentinel")),
            Entry::at(&source.join("sentinel"))
        );
    }

    let pool = entries(&fixture.pool);
    let mounted = mount_record(&target);
    let sibling_mount = mount_record(&sibling);
    let loops = loop_list();
    let loop_text = String::from_utf8_lossy(&loops);
    assert!(
        loop_text.contains(backing.to_str().unwrap()),
        "loop not mapped: {loop_text}"
    );
    println!(
        "foreign native mount: {mounted}\nsibling native mount: {sibling_mount}\nforeign loop: {loop_text}"
    );
    let verify_loop_contents = |node: &Path, marker: &[u8]| {
        let mut bytes = vec![0; marker.len()];
        File::open(node).unwrap().read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, marker);
    };
    verify_loop_contents(&mapping, SENTINEL);

    let file = inspect(&daemon, 1, PRIMARY).unwrap_err();
    assert_eq!(file.code, FailureCode::OwnershipMismatch);
    assert_eq!(file.inventory.file, O::Error);
    assert_conservative(file.inventory);
    let mount = inspect(&daemon, 2, SECONDARY).unwrap_err();
    assert_eq!(mount.code, FailureCode::OwnershipMismatch);
    assert_eq!(mount.inventory.mount, O::Error);
    assert_conservative(mount.inventory);
    assert_empty_inventory(inspect(&daemon, 3, InstanceId([0x44; 16])).unwrap());
    assert_eq!(fixture.journal(0), journal);
    for (sequence, instance) in [(4, PRIMARY), (5, SECONDARY)] {
        assert_eq!(
            remove::remove_failure(&daemon, request(sequence, RequestOp::Remove(instance))).code,
            FailureCode::OwnershipMismatch
        );
    }
    let req = prepare::prepare_request(6, owned, fixture.pool_id(), prepare::IMAGE_BYTES);
    let prepared = prepare::prepare_answer(call(&daemon, req), owned).unwrap();
    outputs.record_backing(owned);
    prepare::assert_prepared(&fixture, owned, 6, prepared);
    let owned_image = fixture.image(owned);
    let (_, released_node) =
        prepare::matching_loop(&owned_image, &fs::metadata(&owned_image).unwrap()).unwrap();
    let removal = request(7, RequestOp::Remove(owned));
    remove::remove_and_verify(&fixture, &daemon, removal, &loops);

    // Reuse the exact device number with wholly unrelated backing; a
    // replay must not detach the new mapping based on its minor alone.
    let mut attach = Command::new("/bin/losetup");
    attach
        .arg("--read-only")
        .arg(&released_node)
        .arg(&reused_backing);
    success(attach);
    foreign.mappings.push(released_node.clone());
    let reused_loops = loop_list();
    assert_ne!(reused_loops, loops);
    verify_loop_contents(&released_node, reused_marker);
    remove::remove_and_verify(&fixture, &daemon, removal, &reused_loops);

    assert_eq!(entries(&fixture.pool), pool);
    assert_eq!(fs::read(image).unwrap(), SENTINEL);
    assert_eq!(mount_record(&target), mounted);
    assert_eq!(mount_record(&sibling), sibling_mount);
    assert_eq!(fs::read(target.join("sentinel")).unwrap(), SENTINEL);
    assert_eq!(fs::read(sibling.join("sentinel")).unwrap(), SENTINEL);
    assert_eq!(loop_list(), reused_loops);
    assert_eq!(fs::metadata(&mapping).unwrap().rdev(), mapped_device.rdev());
    verify_loop_contents(&mapping, SENTINEL);
    verify_loop_contents(&released_node, reused_marker);
}

#[test]
#[ignore = "requires the isolated workspace QEMU gate"]
fn workspace_vm_journal_owner_is_exclusive_and_binding_survives_reopen() {
    let fixture = Fixture::new("owner");
    let incumbent = fixture.serve("original.sock");
    let origin = Entry::at(&incumbent.socket);
    let journal = fixture.journal(0);
    assert_empty_inventory(inspect(&incumbent, 1, PRIMARY).unwrap());
    // A free, different socket distinguishes the owner lock from EADDRINUSE.
    fixture.rejection(
        "serve",
        "duplicate.sock",
        MEMBER,
        STORE,
        "owner is already active",
    );
    assert_eq!(Entry::at(&incumbent.socket), origin);
    assert_empty_inventory(inspect(&incumbent, 2, PRIMARY).unwrap());
    assert_eq!(fixture.journal(0), journal);
    drop(incumbent);

    // Matching metadata and a refused connect do not establish ownership.
    // An unrelated live listener and its stale endpoint must both survive.
    let foreign = fixture.home.join("foreign.sock");
    let listener = std::os::unix::net::UnixListener::bind(&foreign).unwrap();
    fs::set_permissions(&foreign, Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::chown(&foreign, Some(MEMBER), None).unwrap();
    let original = Entry::at(&foreign);
    let refused = || {
        let out = run(fixture.command("serve", "foreign.sock", MEMBER, STORE));
        assert!(!out.status.success(), "foreign socket was replaced");
        assert_eq!(Entry::at(&foreign), original);
    };
    refused();
    let client = UnixStream::connect(&foreign).unwrap();
    let (peer, _) = listener.accept().unwrap();
    drop((client, peer, listener));
    refused();
    fs::remove_file(foreign).unwrap();

    fixture.rejection(
        "serve",
        "wrong-store.sock",
        MEMBER,
        WRONG_STORE,
        "does not match the installation binding",
    );
    fixture.rejection(
        "serve",
        "wrong-uid.sock",
        MEMBER + 1,
        STORE,
        "does not match the installation binding",
    );
    fixture.rejection(
        "install",
        "reinstall.sock",
        MEMBER,
        WRONG_STORE,
        "requires an empty state directory",
    );
    assert_eq!(fixture.journal(0), journal);
    let reopened = fixture.serve("reopened.sock");
    assert_empty_inventory(inspect(&reopened, 3, PRIMARY).unwrap());
    assert_eq!(fixture.journal(0), journal);
    drop(reopened);

    // Recreate the legacy schema with one inert row, then prove that opening
    // it upgrades the journal in place without discarding its binding or rows.
    let path = fixture.state.join("workspace.sqlite3");
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO instances (instance, state, image_bytes) VALUES (?1, 4, 0)",
        [SECONDARY.0.as_slice()],
    )
    .unwrap();
    db.execute_batch(
        "DROP TABLE remove_progress; DROP TABLE mountpoints; DROP TABLE prepare_progress;
         PRAGMA user_version = 1;",
    )
    .unwrap();
    db.close().unwrap();

    let migrated = fixture.serve("migrated.sock");
    assert_empty_inventory(inspect(&migrated, 4, PRIMARY).unwrap());
    let legacy = inspect(&migrated, 5, SECONDARY).unwrap_err();
    assert_eq!(legacy.code, FailureCode::RecoveryPending);
    assert_eq!(legacy.inventory.journal, O::Present(JournalState::Removed));
    assert_ne!(legacy.inventory.file, O::Absent);
    let delayed = prepare::prepare_request(6, SECONDARY, fixture.pool_id(), prepare::IMAGE_BYTES);
    assert_eq!(
        prepare::prepare_answer(call(&migrated, delayed), SECONDARY)
            .unwrap_err()
            .code,
        FailureCode::Tombstoned
    );
    assert_eq!(fixture.journal(1).identity.inode, journal.identity.inode);
    let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let version = db
        .query_one("PRAGMA user_version", [], |row| row.get::<_, u8>(0))
        .unwrap();
    assert_eq!(version, 3);
    let progress_rows = db
        .query_one("SELECT count(*) FROM prepare_progress", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap();
    assert_eq!(progress_rows, 0);
}
