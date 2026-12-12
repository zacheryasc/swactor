# Switchboard

Switchboard connects persistent devices over authenticated QUIC, with
capability-authorized remote shells, direct execution, streaming file copies, and a
local live fleet dashboard with optional wire measurements. It needs no Myelin,
SSH, Docker, provisioning service, or VPN.

Commands below run from the repository root. See the [behavior contract](SWITCHBOARD_SPEC.md)
and [testing and platform qualification guide](TESTING.md) for acceptance details.

For a standalone phone app with baked settings, see [Swactor Files for Android](../switchboard-files/README.md).

The experimental [Machine Resources feature](../../tools/swactor-machine/README.md)
is not included in default Switchboard builds.

## Connect your first member

Builds require Git and a native SHA-256 checkout, not a source archive or the old
SHA-1 repository:

```sh
git clone --branch development ssh://git@example.invalid:2223/zacheryasc/swactor.git
cd swactor
cargo build --locked -p switchboard
umask 077
mkdir -p .config/switchboard
test -f .config/switchboard/bootstrap.json || \
  cp apps/switchboard/bootstrap.json .config/switchboard/bootstrap.json
target/debug/switchboard identity --state .config/switchboard
```

**First node:** the printed public ID is this node's identity. Start it with the
version 2 bootstrap beside the executable:

```sh
cp .config/switchboard/bootstrap.json target/debug/bootstrap.json
target/debug/switchboard --state .config/switchboard --name laptop
```

The startup output lists the node ID, admitted peers, dashboard URL (normally
<http://127.0.0.1:9091/>), and local control socket. There is no operator key;
every node authorizes peers through its own `access.json` ACL.

On a second machine, put a platform-compatible executable from the same revision
and a version 2 `bootstrap.json` in one directory. Its `peers` list may contain
the first node's public ID as a seed. Copy only those two files, not another
node's state or private key. Switchboard always reads bootstrap beside the
executable, regardless of the working directory.

After the second node prints its ID, grant access explicitly on each side:

```sh
# on the first node
switchboard grant <second-node-id> --caps shell,copy,telemetry,machine --label t480
# on the second node
switchboard grant <first-node-id> --caps shell,copy,telemetry,machine --label laptop
```

The first node also needs the second node's ID in its ACL or bootstrap `peers`
to dial it; `grant` adds it. `switchboard peers` shows the ACL and the signed
peer map known to the local node.

For distribution, run `cargo switchboard-dist` and copy
`target/switchboard-dist/switchboard` (or `switchboard.exe`). The command strips
symbols, uses size optimization and whole-program linking, and keeps speed
optimization for QUIC, cryptography and compression. It also omits internal
`tracing`/`log` callsites: the standalone executable installs no subscriber or
logger. CLI diagnostics, dashboard telemetry, `switchboard trace` reports and
`SWITCHBOARD_TRACE` recordings are unchanged. Use a regular `--release` build
for profiling with symbols and internal instrumentation.

To reduce transfer size without changing the installed executable, compress it
with `zstd -9 -k target/switchboard-dist/switchboard`. Transfer the `.zst` and
decompress it once with `zstd -d switchboard.zst`, then set the executable bit
if needed. Switchboard runs the extracted executable, not the archive.

### Linux

On a new systemd node, from the directory containing `switchboard` and the
version 2 `bootstrap.json`:

```sh
chmod +x switchboard
sudo ./switchboard install-service
```

This enables **Switchboard Remote Access** at boot. Requests from peers granted
`shell`, `copy`, or `machine` in this node's `access.json` run as host root; no
remote `sudo` is needed. Share the device ID printed by setup with the
administrators of nodes that should control it, then grant those keys locally.

Use `sudo systemctl disable --now switchboard-remote-access.service` to turn
off access, or `sudo /opt/switchboard-remote-access/switchboard uninstall-service`
to remove the service and its identity.

On Linux with another supervisor, run the node as root with `--host-admin`
and a private `--state` directory. For an unprivileged node or a macOS node,
run from the executable directory:

```sh
chmod +x switchboard
./switchboard --name laptop
```

The startup output lists the node ID, admitted peers, and dashboard URL. Check
that the node appears in another admitted node's **Fleet** view and that the
printed IDs match. Then, on a node whose key the target granted `shell`, under
the same user and application-data environment as that local daemon:

```sh
target/debug/switchboard exec <node-id> -- uname -s
target/debug/switchboard connect <node-id>
```

The first command prints the target's OS name; the second opens its shell.
Type `exit` to return to the local node. Expand **Wire vitals** on the target's
card or open **Topology** to see how the devices are connected.

### Windows 11 ZIP

Extract the ZIP, open **Install Switchboard.cmd**, and approve administrator
access and Windows UAC. **Switchboard Remote Access** runs as LocalSystem
without a window and starts on every boot, before anyone signs in. Share the
device ID shown by setup with the administrators of nodes that should control
it; each of those nodes needs this node's ID in its ACL, and this node needs
their keys granted locally.

To stop access until you re-enable it, stop and disable **Switchboard Remote
Access** in Windows Services. To remove it and its device identity, run
**Uninstall Switchboard.cmd** from the extracted ZIP.

To build a ZIP for your own nodes from a clean checkout, run
`bash apps/switchboard/windows/package.sh BOOTSTRAP.json OUTPUT.zip` on Linux
with the Windows GNU target and MinGW linker installed. Give recipients only the
resulting ZIP, never a node's private state.

## Use as `ssh`, `scp`, and `sftp`

The same executable serves all three names, so role selection comes only from
the name it is invoked as. Build a bundle from a clean checkout:

```sh
cargo xtask switchboard-bundle --target x86_64-unknown-linux-gnu --out target/switchboard-bundle
# optional: bundle the OpenSSH client/server programs as a last-resort fallback
cargo xtask switchboard-bundle --target x86_64-unknown-linux-gnu \
  --with-openssh /path/to/openssh/bin --out target/switchboard-bundle
```

Add `--with-openssh` only when redistributing its binaries is acceptable; the
result includes their license. Bundle output is reproducible when
`SOURCE_DATE_EPOCH` is fixed, and `BUILD-INFO.json` records the target and
component hashes.

Run the installer from the extracted bundle (`BUNDLE/bin/switchboard`):

| Mode | Command | Result |
| --- | --- | --- |
| User | `BUNDLE/bin/switchboard install --user` | Bundle under `~/.local/share/switchboard/client`, role links in its `bin/`; prints the PATH line |
| System | `sudo BUNDLE/bin/switchboard install --system` | Bundle under `/usr/local/libexec/switchboard/client`, links in `/usr/local/bin`; never `/usr/bin/ssh` |
| Portable | `BUNDLE/bin/switchboard install --portable --prefix DIR` | Uses an extracted bundle in place; run `DIR/bin/ssh` or add `DIR/bin` to PATH |

The user installer prints the line to add to your shell profile; it does not
edit profiles itself. For system installs, ensure `/usr/local/bin` precedes
`/usr/bin` in PATH.

> **PATH shadowing:** the shim only runs when its directory comes first. Calling
> `/usr/bin/ssh` directly, or having `/usr/bin` earlier in PATH, bypasses
> Switchboard behavior and uses plain OpenSSH. Check with `ssh -V` and by
> inspecting which `ssh` your shell resolves.

`switchboard uninstall --user`, `switchboard uninstall --system`, or
`switchboard uninstall --portable --prefix DIR` (using the installed or
extracted binary) removes only bundle and shim files. It never removes `~/.ssh`,
user configuration, keys, known hosts, or system OpenSSH.

Delegated calls use the OS OpenSSH client first and the bundled client only when
the OS client is unavailable. Set `SWITCHBOARD_SSH_OPENSSH` to an executable or
directory to override discovery; an invalid override fails instead of falling
back. A public or unenrolled host uses direct OpenSSH, and existing
`~/.ssh/config` applies there. `SWITCHBOARD_SSH_NO_DIRECT=1` forbids direct
transport for enrolled peers.

### Doctor expectations

A deployment health check should verify:

- the resolved `ssh`, `scp`, and `sftp` are the shim (PATH order, no absolute
  `/usr/bin/ssh` scripts);
- local-only invocations such as `ssh -V` and `ssh -G HOST` still return the
  OS OpenSSH client's output and status;
- the OS OpenSSH client is at least 7.3, or the bundle carries a usable client;
- `~/.ssh` contents and mtimes are unchanged after routing checks;
- for bridge use, the peer has `sshd` (or the bundle's `libexec/openssh/sshd`
  fallback) and the configured accounts accept the requested user;
- install and uninstall leave unrelated files intact.

## Upgrades

Keep the existing node identity; do not generate a replacement.
Preserve `identity.key`, `access.json`, `peer-records.json`, `names.json`, and
`telemetry-generation` separately from release binaries. Each startup advances
the telemetry lifetime. State defaults to a per-user directory; `--state DIR`
overrides identity storage. Never share a state directory between running nodes.
Ctrl-C or SIGTERM stops a node.

`--version` / `-V` embeds the full 64-character Git commit, plus `-dirty` for staged,
unstaged, or non-ignored untracked changes anywhere in the checkout. It needs no
runtime Git or configuration, and refreshes on each build without `cargo clean`.
This is source provenance, not a binary/toolchain fingerprint; install only clean
commits. A running daemon must be restarted after its binary is replaced: clients
verify the daemon's build over the control socket and refuse a mismatched daemon
instead of failing later with an opaque frame error. Follow the [live release procedure](../../README.md#live-release-procedure)
for building, staging, restarting, verification, and rollback.

## Trust, enrollment, and names

Authority comes from the local `access.json` ACL. `bootstrap.json` only seeds the
relay, dashboard bind, and initial reachable peers; it carries no authority.
Adding, revoking, or blocking a capability is a local operation. Bootstrap changes
are reachability changes, not permission changes.

Keep the local daemon running, then use a separate CLI under the same user and
application-data environment. Clients use private per-user IPC to that daemon;
they create no identity or transport endpoint. `--state` does **not** relocate the
per-user control socket.

```sh
switchboard status
switchboard peers
switchboard grant <node-id> --caps shell,copy,telemetry,machine --label laptop
switchboard revoke <node-id> --caps shell
switchboard drop <node-id>
```

Friendly names bind to a public key on first use in the local node's `names.json`.
Bindings survive restarts/offline periods and cannot be replaced by another device
advertising the same name. An unbound duplicate name is ambiguous: use a full
public ID. First-use discovery is not device approval; verify new IDs through the
installation channel before trusting names. Signed peer-map records are hints and
never grant access.

```sh
switchboard connect linux-demo
switchboard forget-name linux-demo
```

`forget-name` releases only the alias, not the device or existing sessions. The next
named connection uses first-use discovery again; keys and bootstrap remain intact.

## Shells, execution, and files

`connect` opens one stateful shell per connection. Reconnection starts fresh:
there is no reattachment or retained output. The CLI returns the actual exit status.

With all three standard streams attached to terminals, Linux PTY / Windows ConPTY
provides native prompts, editing, history, console programs and resizing. Ctrl-C
interrupts the command or cancels the line without ending the shell; Ctrl-D exits
at an empty prompt (otherwise deletes under the cursor); Ctrl-] disconnects.
The client restores local terminal modes on exit, disconnect, and errors.

Redirect any standard stream to use pipes: stdout/stderr stay separate and
byte-exact, without synthetic prompts. Shell stdin EOF appends a newline to an
unterminated final command, closes stdin, and drains output. Ctrl-C cancels this
piped session. Unix uses `$SHELL` or `/bin/sh` (`-i` interactively); Windows defaults
to `powershell.exe`; `--shell PATH` selects another executable. Interactive
PowerShell disables profiles and uses PSReadLine Emacs bindings; piped PowerShell
uses text input/output with `-Command -`.

```sh
printf 'Write-Output "hello"\nexit 23\n' | switchboard connect windows-wine
switchboard exec linux-demo -- printf '%s\n' 'one literal argument'
printf 'input bytes' | switchboard exec linux-demo -- cat
# Shell parsing is explicit:
switchboard exec linux-demo -- sh -c 'uname -a; exit 23'
```

`exec` requires `--` and a program, passes arguments literally, and always uses
pipes. Unlike `connect`, stdin EOF adds no newline. It preserves separate output
streams and the program's exit status. Programs inherit the member service account,
environment, working directory and PATH. Text arguments must be UTF-8 without NUL;
empty arguments are preserved; the opening payload is limited to 16 KiB. Upgrade
both nodes before using `exec`; older nodes reject it.

`cp` copies one regular file between this machine and a Switchboard member,
using familiar `scp` operands:

```sh
switchboard cp ./build.tar thinkpad:/tmp/
switchboard cp 'thinkpad:reports/build log.txt' ./
switchboard cp thinkpad:/var/log/build.log ./thinkpad-build.log
```

Exactly one operand must be `COMPUTER:PATH`. Relative remote paths start in
the member account's home. Paths are literal: quote whitespace and use `./`
to disambiguate a local name containing `:`. Existing directories keep the
source basename; a trailing separator requires a directory. Parents must
already exist. Symlink source and destination entries aren't copied.

The receiver replaces an existing file only after the full stream arrives.
An interrupted transfer before publication leaves the previous destination
intact. If an upload may have published but the member didn't confirm, `cp`
reports **remote result unknown** and doesn't retry. Check the member before
retrying. This is atomic replacement, not power-loss durability or metadata
preservation. Upgrade both nodes to use `cp`. It does not start a
remote process and does not support recursion, resume, globs, or remote-to-remote
copies.

A daemon allows eight active copies at a time. A copy that stops making
stream progress for 30 seconds times out without closing other sessions.

On Linux, unprivileged and default foreground members use `/usr/bin/bwrap`
for shell and exec. They need a host that allows the member account to create
user and PID namespaces. Installed root members use the host namespaces instead.
If containment cannot start, the request fails without running the command.
Container installations also need host policy to permit those namespaces.

Each contained Linux shell or exec has its own PID namespace and `/proc`.
Its descendants stop on cleanup, including when the member daemon is killed.
PIDs printed by commands are namespace-local. This is process-lifetime containment, not file,
network, CPU, or memory isolation: commands retain the member account's file and
network permissions, and Switchboard does not set per-session resource quotas.

Root member sessions use normal process-group and terminal cleanup. If a
command deliberately detaches from its session, systemd still owns it until
it exits or the member service stops.

Repeated sessions can reuse an authenticated connection to an upgraded Linux
member. Each command still starts a new session; cancelling it does not close
neighboring sessions or replay a command. Older members use a separate
connection per session.

### Latency and transfer tracing

`switchboard trace <computer>` is the default performance workflow: a fixed
16, 64, 256 MiB size sweep, interleaved over three repeats (nine transfers).
It runs the normal client and builds one HTML report, printing a compact summary
and artifact paths without opening a browser. Choose `--mib LIST` sizes that give
several seconds of actual transfer on your target, excluding probe pre/post
sleeps. The defaults are a starting point, not a duration guarantee; there is no
adaptive sizing, automatic retry, or performance gate. A tiny functional transfer
is not an adequate scaling study. Sizes and rates use **MiB and MiB/s**, not megabits.

`--out PATH` names the report. Each sweep run has its own size/repeat-named JSONL
beside it; a single-session trace uses the report path with a `.jsonl` extension.
Defaults go under a unique `target/trace/<run>/` directory
(`SWITCHBOARD_TRACE_DIR` overrides the root). Existing artifacts are never
overwritten. Versioned client/operator snapshots live in each trace's
`<stem>.client.metrics.json` and `<stem>.operator.metrics.json` sidecars;
a control probe writes `<stem>.probe.jsonl`. Complete raw data stays in these
artifacts, not a giant visible cost-field dump.

`trace exec` forwards the program's stdout and stderr byte for byte when
redirected and returns its exit status. On success it writes the HTML report
without appending a summary to stdout. It prints the report path only when
stderr is a terminal; use `--out PATH` to locate the report in a script.

Report generation requires `python3` or `python`. The CLI runs its embedded
generator from a temporary staging file, avoiding command-line size limits;
the temporary script is removed on success or failure.

```sh
switchboard trace linux-demo                           # default performance sweep
switchboard trace linux-demo --mib 64,256,1024 --repeat 3 --out /tmp/sweep.html
switchboard trace sweep linux-demo --direction up      # explicit sweep spelling
switchboard trace linux-demo --source zero --probe     # sweep without remote disk
switchboard trace connect linux-demo                   # one interactive session
switchboard trace exec linux-demo -- cat /remote/file  # one command
switchboard trace workload linux-demo --out /tmp/download.html  # one 16 MiB download
switchboard trace workload linux-demo --direction up   # upload, remote count check
switchboard trace workload linux-demo --direction both # upload and echo
switchboard trace workload linux-demo --source paced --block 65536 --gap-ms 10
switchboard trace --help
```

The shorthand accepts sweep and workload options. Explicit `connect`, `exec`, and
`workload` retain single-session behavior; use `trace sweep <computer>` if the
computer name is a reserved command (`connect`, `exec`, `workload`, `sweep`, `probe`).
Sizes are sorted/deduplicated and interleaved by repeat, not exhausted one size at
a time. Compare compatible direction/source/workload groups, never pool unlike work.

The report separates scaling, client versus operator resource cost, elapsed
phases, work performed, and instrumentation completeness:

- **Resources:** process CPU milliseconds, CPU milliseconds per MiB, average CPU
  utilization, and RSS before → after with its change, associated with sizes and
  repeats. 100% CPU means one occupied core; processes can exceed 100%. Each
  process uses its own measured interval. RSS is endpoint memory, not allocations
  or a peak; thread counts and lifetime maxima are not resource summaries.
- **Elapsed phases:** a horizontal timeline places connect/handshake, request,
  readiness, first byte, payload, and exit in temporal order. Local writes have a
  separate overlapping lane, not an added sequential phase. Compare fixed startup
  overhead with payload-dependent time.
- **Activity:** a compact family-grouped table compares median counts by size,
  with total/per-MiB selection and expandable repeats. Tasks created/completed,
  runtime messages and busy/idle polls, blocking submissions/completions, and timer
  arms/fires/cancellations remain separately attributed to client and operator.
  All-zero rows are omitted; unavailable instrumentation is not zero. Poll counts
  are not useful-work counts, and their ratio to messages is not an efficiency verdict.
- **Execution:** active task-category charts show accumulated poll-run milliseconds
  by size, median and repeat range, with total/per-MiB selection. Categories remain
  node, client, shell session, telemetry, dashboard, transport, and other.
  Blocking-run and runtime-tick time have separate charts. These elapsed spans
  overlap each other and process CPU: do not sum them or call them attributed CPU.
- **Delay:** horizontal percentile-range candles separate client/operator and sizes
  for task first-poll wait, blocking queue wait, and timer lateness. Boxes span
  p25–p75 with p50, p5–p95 whiskers, a p99 marker, and sample count. The default pools
  compatible histogram bucket counts across repeats, not percentiles; selecting a
  repeat shows its distribution. Estimates are bucket-bounded, not exact, and small
  or empty samples need caution. Optional task pending time is “Waiting, not
  necessarily contention”: it may be normal network/input waiting.

Per-MiB normalization uses exact measured useful bytes from the reliable footer:
download stdout + stderr, upload stdin, or the larger of those two totals for
bidirectional sessions (dominant-direction bytes, counting an equal echo once).
This applies to single sessions too and is independent of event loss, configured
payload size, and total wire traffic. Median run totals and pooled event percentiles
answer different questions; diagnostics expand in place.

`--metrics off|basic|detailed` selects recording for both client and operator.
The default during tracing is Detailed; prior levels are restored afterward,
including when the client disconnects. Only one trace can hold the operator's
measurement lease at a time. Basic records counters without timing distributions;
Off has no engine/runtime interval metrics. Compact run metadata distinguishes
recording level, capability availability, “no Detailed samples,” and “Detailed
unavailable.” Unsupported recording configurations return an error, not a silent fallback.

Frame events use a bounded nonblocking queue and dedicated writer. Event loss is
a separate measurement: dropped count and percentage of attempted events, tied
to the affected run/repeat rather than hidden inside a sweep median. Queue
pressure/high-water details live in diagnostics. Exact byte checks remain valid
independently of event admission, but missing events invalidate pause,
throughput-shape, and residual conclusions that require a complete timeline.
Safe matched samples may remain; observed-event charts are labeled incomplete.
Zero loss does not mean zero tracing overhead: clocks, queues, and writer CPU cost time.
Failed sessions, byte validation or report generation publish no trace/report.
The remote file source is unique per run and cleaned up; unreachable-device
cleanup failures identify the path requiring removal.

Resource costs bracket the connection/session, not only the payload. Client and
operator have different measurement intervals and independent clocks. Process CPU
includes diagnostic OS threads; engine aggregates exclude diagnostic workers.
Operator measurements include concurrent unrelated activity and probe traffic;
probe child resources are not captured. These are not exclusive workload costs.
Process averages can hide a saturated thread; scaling symptoms do not establish
CPU saturation or causal operations. Finer attribution needs finer instrumentation.
Counters, timing sums, and histogram buckets use validated before/after deltas;
gauges use endpoints. Lifetime maxima cannot be subtracted into interval maxima.
Unsupported resource fields are disclosed and omitted, not zero-filled; process-wide
runqueue is unavailable because per-thread snapshots lose exited-thread cost.
Hardware/member capture and knob sweeps are outside this pipeline. Prior native
verification was Linux-only, not a guarantee of native non-Linux recording support.

For stage-level stall diagnosis, start the requesting node and Linux target with
`SWITCHBOARD_SHELL_TIMINGS=1`. The daemons write one `switchboard_shell_timing`
JSON record per session to stderr. Match records by session ID within the same
local run. The requesting node reports dial and Ready timings, QUIC frame read
and local socket write durations; the member reports contained launch timings,
process output waits, and QUIC writes. Path snapshots distinguish direct and
relay transport where available. Durations are local monotonic measurements:
read waits include upstream work and scheduling, not just network delay. These
histograms are diagnostic; leave them off for ordinary runs.

`workload` uses POSIX `sh`, `yes`, `head`, `wc`, `sleep`, and `cat` on the remote host.
The download sources are a generated text file, `/dev/zero`, a generator pipe,
or a paced zero stream. Upload sends a deterministic local pattern and has the
remote verify the byte count. Bidirectional runs a remote `cat` echo. Every run
records schema-versioned metadata (direction, source, expected bytes, client
build, control trace) in the JSONL.

The phase timeline separates client connect/handshake, request, remote
readiness, first byte, payload window, and exit. Expanded diagnostics include throughput and
pauses (gaps in the measured direction of ≥20 ms after the previous write), with
the longest pause and a sensitivity table. Round trips (one input frame to the
next output chunk) are only meaningful for request/response sessions; a bulk
download has none.

`--probe` runs a second, independent `cat` echo session. The daemon's 1 s
heartbeat drives one probe at a time; the report shows raw p50/p99/max and missed
counts for before/during/after the transfer. Probe pre/post roll is included in
wall time but excluded from the payload window. The probe is a control endpoint,
not a pure network RTT. It does not generate conclusions.

For a code/transport baseline, run the same workload against a member on the
same host and label it with `--label loopback`; compare the traces directly.
`SWITCHBOARD_TRACE=/path` still enables a raw trace on normal `connect`/`exec`.
Raw tracing does not acquire an operator measurement lease. Trace commands use
the existing private local-control socket for snapshots, not a new remote protocol.
Report math is covered by `python3 -m unittest discover -s tools -p 'test_trace_report.py'`.

Both modes use the same authorization and name pins. Disconnect cancels the owned
process tree, not either node; commands are never automatically replayed. Slow
readers backpressure children; cancellation remains independent of full buffers.
No authenticated transport traffic for 30–35 seconds closes the connection under
normal scheduling; keepalive replies preserve quiet commands, so this is not an
output-idle timeout. Linux uses a private PID namespace; Windows uses kill-on-close
Jobs. Neither is a filesystem or network sandbox. Uploads may overwrite destinations
and leave partial files on failure;
there is no resume, metadata preservation, directory protocol, or shell port forwarding.

## Matrix-only guest access

`switchboard-matrix` is a separate binary using the same Iroh NAT traversal
and relay transport. It does not load Switchboard state, enroll in the fleet,
or speak operator, shell, exec, or orchestration protocols. Its server
forwards one byte stream to a locally configured private IPv4 address on
TCP 443; the guest cannot supply a destination.

```sh
cargo build --release -p switchboard --bin switchboard-matrix --locked
```

On each guest device, run `switchboard-matrix identity guest.key` in a
private directory. Send only the printed public ID to the administrator,
never `guest.key`. On the Matrix host, create a separate private state directory,
put one guest public ID per line in `guests`, and run:

```sh
switchboard-matrix serve server.key guests 192.168.8.216
```

Share the printed server ID and relay URL with guests over a trusted channel.
To pin the relay across server restarts, pass the printed URL as the last
argument to `serve`. Supervise the server under an unprivileged account.
Edit `guests` atomically (write a new file, then rename over it); removing a
key closes its active streams at the next reload, normally within two seconds.
Unreadable or invalid allowlists deny all guests. Blank lines and `#` comment
lines are allowed.

On each guest device:

```sh
switchboard-matrix connect guest.key SERVER_ID RELAY_URL 192.168.8.216
```

The connector listens only on `127.0.0.1:8443` and only accepts HTTPS
`CONNECT` for the specified Matrix authority. In a dedicated Firefox profile,
set **Settings → Network Settings → Manual proxy configuration → HTTPS Proxy**
to `127.0.0.1`, port `8443`; leave the HTTP proxy unset and make sure the
Matrix host is not in **No proxy for**. Then open the original Matrix HTTPS
URL. To use other HTTPS sites in the same profile, use a PAC file that selects
this proxy only for the Matrix authority. Native clients must support an HTTPS
CONNECT proxy to use the connector.

The tunnel preserves the original TLS connection. If the Matrix site uses a
private CA, install that CA on the guest or in its browser profile. Tunnel
access does not sign users into Matrix: give each guest a separate Matrix
registration token and room invite.

## Persistent Linux services

Install the foreground executable and bootstrap together outside the build tree,
with private state separate. Use the host's native supervisor:

| Supervisor | Installation requirements |
| --- | --- |
| systemd | `Type=simple`, explicit account, `UMask=0077`, `Restart=on-failure`, `KillMode=control-group`; user services need lingering before login/after logout. |
| SysV | Boot-enabled init script plus a respawning supervisor such as `daemon(1)`; a background process alone is insufficient. Use a dedicated cgroup and clean it on stop/restart. |
| OpenWrt procd | Enabled `/etc/rc.common` service, `USE_PROCD=1`, `procd_set_param respawn`, stdout/stderr to the system log. |

Set `HOME`, shell path and state path explicitly. Run clients as the same
user with the same application-data environment as the local daemon. Root nodes
expose root shells to `shell`-granted peers; remote shells retain ordinary
service-account OS permissions. Keep dashboards on loopback. Verify shell execution and exit status,
then restart and verify autonomous reconnection with unchanged IDs. Relay routing
and DNS must work; merely having a running service does not establish membership.

## Networking and dashboards

Iroh attempts direct IP connectivity with relays as fallback:

- **Public relays:** omit `relay_url` for iroh's public n0 relays and signed address
  discovery. Discovery publishes the public node identity and relay address, not
  shell authority, and lets peers on different home relays find one another.
- **Self-hosted:** set `"relay_url": "https://relay.example.com"` in the deployment
  bootstrap and distribute it to all nodes. Custom-relay mode does not use public
  address discovery. `--relay URL` overrides bootstrap configuration.
- **Isolated tests:** plain HTTP loopback relays are supported. HTTPS always uses
  normal certificate verification, including custom relays; self-signed certificates
  are not implicitly trusted. Switchboard does not configure relay servers.

The dashboard defaults to `127.0.0.1:9091`. To expose it deliberately, add
`"dashboard": {"bind": "192.168.1.10:9091"}` to that node's adjacent bootstrap and
restart. Use the node's own LAN IP; `0.0.0.0:9091` exposes all IPv4 interfaces.
IPv6 uses `[address]:port`; `--dashboard-port` changes only the port. The local
HTTP dashboard is readable by local users; do not confuse it with authenticated
remote QUIC telemetry.

Fleet cards show local/remote CPU, memory, storage, GPU, network and actor details.
The live explorer is `/view/telemetry/live`; JSON snapshots are `/api/view/fleet`
and `/api/view/telemetry/live`; `/events` carries SSE. `switchboard.node` includes
identity, membership/connectivity and build provenance. Roster, actor, wire and
node status updates continue even with no dashboard open.

CPU, memory, storage, GPU and network are sampled about once a second **while
watched**. A visible dashboard or hardware SSE consumer keeps sampling active;
hardware snapshot requests renew a short lease, so a one-off request may return
the last observation while probes restart. Hiding or closing the last tab stops
its live demand; other viewers and unexpired snapshot leases still count. A
node samples if either its own dashboard or a `telemetry`-granted peer has a
viewer. Disconnecting that peer releases its vote without affecting local
viewers. A legacy pull counts as watched for its entire connection; older nodes
continue sampling regardless of demand.

An already running probe can finish after the last viewer leaves. Idle time is
not backfilled; CPU and network rates need two observations in the new watched
period. CPU/memory/storage/network collectors use Linux host interfaces.
GPU uses NVIDIA `nvidia-smi`; if the tool is missing or
reports no devices, the sampler checks again after one minute. Until then, empty
GPU samples retain the last probe's timestamp and have no query duration. Working
GPUs and failed queries are still probed every second.
Other missing probes report diagnostics, not fabricated zeroes. Upgrade members
to publish newer channels.

### Live observability

Fleet cards include runtime task pressure and Switchboard Wire Vitals/session
summaries. Task rows are groups (the seven engine task kinds), not individual
tasks. Group age and last activity are sampled observations. Engine metrics
default to Basic counters; timing distributions require Detailed instrumentation.
The dashboard does not enable Detailed or read perf-recorder/trace files.

On the fleet homepage, expand the **Wire vitals** triangle to see measurements
and connection/session links. Cards start collapsed; live updates preserve the
open disclosure. The node detail page keeps its full metrics view.

Wire Vitals separates transport RTT from daemon echo RTT. The gap is not an
exact daemon CPU measurement. Rates use cumulative counter deltas on a single
producer clock; connection replacement starts a fresh baseline. Missing,
unsupported, or stale measurements are shown explicitly, never as measured zero.
Session input/output counts are payload bytes, not an additive breakdown of QUIC
wire bytes. Interactive response latency is unavailable without correlation.

`/view/switchboard/topology` shows compact, name-first nodes and thin directed
arrows. Reverse observations use separate straight/right-angle lanes; arrows
identify the observing source and peer, not one-way latency. Labels show
end-to-end RTT. Relays are actual nodes; advertised relay addresses alone are
not evidence of active relay traffic.
Detail trends are bounded live state, not a history or archive product.

On a node's loopback dashboard, open a peer card, then under **Wire
sample**, click **Enable samples**. Choose **echo**, **upload**, or **download**
and click **Run sample**. This trusts access to the local machine, not the
identity of the OS user. Other local users and processes with dashboard access
can authorize too. The browser session expires after 15 minutes or a node
restart. Non-loopback HTTP listeners cannot authorize.
Requests require JSON, `X-Switchboard-Authorize: 1`, and an exact matching Origin
and Host: the bound loopback address or `localhost`, at the listener's actual
port. No cross-origin access is enabled. Sample actions also require session CSRF.

An authorized wire sample performs bounded daemon echo/upload/download without
creating a shell or trace report. Maximum: 5 seconds, 1 MiB total payload,
one sample per peer and two globally, with cancellation and no pending queue.
Results expire after 60 seconds. Anonymous observation remains read-only.

Every node serves network telemetry only to keys holding its local `telemetry`
capability, and may pull from peers that granted it the same capability. Admission
grants no telemetry access. Authenticated source/lifetime checks reject foreign
declarations before publication. Limits (32 collectors, 4 concurrent pulls, 256
channels per stream, 10-second request/header waits) are not a comprehensive
transport denial-of-service defense.
