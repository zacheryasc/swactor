# Switchboard

Switchboard connects persistent devices over authenticated QUIC, with operator-only
remote shells, direct execution, streaming file copies, and a read-only fleet
and telemetry dashboard. It runs independently of Myelin; the app needs no SSH,
Docker, provisioning service, or VPN.

Commands below run from the repository root. See the [behavior contract](SWITCHBOARD_SPEC.md)
and [testing and platform qualification guide](TESTING.md) for acceptance details.

## Build and first installation

Builds require Git and a native SHA-256 checkout, not a source archive or the old
SHA-1 repository:

```sh
git clone --branch development ssh://git@example.invalid:2223/zacheryasc/swactor.git
cd swactor
cargo build -p switchboard
mkdir -p .config/switchboard
test -f .config/switchboard/bootstrap.json || \
  cp apps/switchboard/bootstrap.json .config/switchboard/bootstrap.json
target/debug/switchboard identity --state .config/switchboard
```

**First installation:** replace the intentionally invalid `operator_public_key`
in `.config/switchboard/bootstrap.json` with the printed public ID. Nodes refuse
to start without a valid operator key. Then start that operator:

```sh
cp .config/switchboard/bootstrap.json target/debug/bootstrap.json
target/debug/switchboard --state .config/switchboard --name operator
```

Open <http://127.0.0.1:9091/>. Distribute exactly the executable (`switchboard` or
`switchboard.exe`) and the configured `bootstrap.json` in a ZIP. Never distribute
private keys/state or the unconfigured template. The executable always reads its
adjacent bootstrap, regardless of working directory; missing/invalid configuration
is a startup error. POSIX extraction must preserve executable permissions, or
require `chmod +x switchboard`.

**Upgrades:** keep the existing operator identity; do not generate a replacement.
Preserve `identity.key`, operator `names.json`, and `telemetry-generation` separately
from release binaries. Each startup advances the telemetry lifetime. State defaults
to a per-user directory; `--state DIR` overrides identity storage. Never share a
state directory between running nodes. Ctrl-C or SIGTERM stops a node.

`--version` / `-V` embeds the full 64-character Git commit, plus `-dirty` for staged,
unstaged, or non-ignored untracked changes anywhere in the checkout. It needs no
runtime Git or configuration, and refreshes on each build without `cargo clean`.
This is source provenance, not a binary/toolchain fingerprint; install only clean
commits. A running daemon must be restarted after its binary is replaced: clients
verify the daemon's build over the control socket and refuse a mismatched daemon
instead of failing later with an opaque frame error. Follow the [live release procedure](../../README.md#live-release-procedure)
for building, staging, restarting, verification, and rollback.

## Trust, enrollment, and names

The operator role comes from the retained identity matching the bootstrap's pinned
public key. Enrollment is open, but members trust only that operator: joining or
advertising a name grants neither shell authority nor administrator rights.
Bootstrap changes are trust changes; distribute them deliberately.

Keep the operator daemon running, then use a separate CLI under the same user and
application-data environment. Clients use private per-user IPC to that daemon;
they create no identity or transport endpoint. `--state` does **not** relocate the
per-user control socket.

Friendly names bind to a public key on first use in the operator's `names.json`.
Bindings survive restarts/offline periods and cannot be replaced by another device
advertising the same name. An unbound duplicate name is ambiguous: use a full
public ID. First-use discovery is not device approval; verify new IDs through the
installation channel before trusting names.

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
# Streaming download and upload (not atomic replacement):
switchboard exec linux-demo -- cat /remote/file > local-file
switchboard exec linux-demo -- sh -c 'cat > "$1"' sh /remote/file < local-file
```

`exec` requires `--` and a program, passes arguments literally, and always uses
pipes. Unlike `connect`, stdin EOF adds no newline. It preserves separate output
streams and the program's exit status. Programs inherit the member service account,
environment, working directory and PATH. Text arguments must be UTF-8 without NUL;
empty arguments are preserved; the opening payload is limited to 16 KiB. Upgrade
both operator and member before using `exec`; older nodes reject it.

### Latency and transfer tracing

`trace` runs the normal client, writes one JSONL trace, and generates an HTML
report. It prints the report path and never opens a browser. `--out PATH` names
the report; the trace is the same path with a `.jsonl` extension. The default is
`$TMPDIR/switchboard-trace.html`, so runs overwrite each other unless you choose
a path; there is no trace archive, index, or retention pass. A control probe
writes `<stem>.probe.jsonl` beside the trace.

```sh
switchboard trace exec linux-demo -- cat /remote/file
switchboard trace workload linux-demo --out /tmp/download.html  # 16 MiB download
switchboard trace workload linux-demo --direction up  # upload, remote count check
switchboard trace workload linux-demo --direction both
switchboard trace workload linux-demo --source zero    # no remote disk
switchboard trace workload linux-demo --source paced --block 65536 --gap-ms 10
switchboard trace workload linux-demo --probe          # add a control session
switchboard trace workload linux-demo --label loopback # local-member baseline
switchboard trace sweep linux-demo --mib 1,4,16 --repeat 3 --out /tmp/sweep.html
```

`sweep` runs the sizes interleaved by repeat, writes one JSONL per run beside
the report, and builds one HTML report. Its top section is a completion-curve
chart over all repeats plus a per-size table of completion p50/range, wall
rate, flow rate, and paused share. The detailed charts default to the largest
first repeat; the selector exposes all runs. Use it for scaling questions, not
for a single transfer diagnosis.

One process-level knob can be swept the same way:

```sh
switchboard trace sweep --knob threads=1,2,4 --mib 1,4,16 --repeat 3 \
  --out /tmp/threads.html
```

With `--knob`, the sweep starts a disposable local member for each value, joins
the operator the CLI already uses, runs the same cells, and removes the member.
Omit `<computer>`; the member is always local. The report groups the table by
knob value and adds member CPU and runqueue per cell (measured over the whole
client session, setup included). Supported knobs are `workers`, `threads`,
`idle_poll_us`, `actor_budget`, `ingress_budget`, `channel_buffer`,
`max_blocking_threads`, `event_interval`, and `global_queue_interval`. Values
run in blocks, not interleaved across restarts, so compare repeat spread before
treating a difference as real.

`workload` uses POSIX `sh`, `yes`, `head`, `wc`, `sleep`, and `cat` on the remote host.
The download sources are a generated text file, `/dev/zero`, a generator pipe,
or a paced zero stream. Upload sends a deterministic local pattern and has the
remote verify the byte count. Bidirectional runs a remote `cat` echo. Every run
records schema-versioned metadata (direction, source, expected bytes, client
build, control trace) in the JSONL.

The terminal and HTML reports separate client connect/handshake, remote
readiness, first byte, payload window, and exit; they also report throughput and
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
Tracing stays client-side; it adds no wire-protocol frames. Report math is
covered by `python3 -m unittest discover -s tools -p 'test_trace_report.py'`.

Both modes use the same authorization and name pins. Disconnect cancels the owned
process tree, not either node; commands are never automatically replayed. Slow
readers backpressure children; cancellation remains independent of full buffers.
No authenticated transport traffic for 30–35 seconds closes the connection under
normal scheduling; keepalive replies preserve quiet commands, so this is not an
output-idle timeout. Linux arbitrary-descendant containment after daemon death
requires installation-level cgroups; Windows uses kill-on-close Jobs. Neither is
a sandbox. Uploads may overwrite destinations and leave partial files on failure;
there is no resume, metadata preservation, directory protocol, or port forwarding.

## Persistent Linux services

Install the foreground executable and bootstrap together outside the build tree,
with private state separate. Use the host's native supervisor:

| Supervisor | Installation requirements |
| --- | --- |
| systemd | `Type=simple`, explicit account, `UMask=0077`, `Restart=on-failure`, `KillMode=control-group`; user services need lingering before login/after logout. |
| SysV | Boot-enabled init script plus a respawning supervisor such as `daemon(1)`; a background process alone is insufficient. Use a dedicated cgroup and clean it on stop/restart. |
| OpenWrt procd | Enabled `/etc/rc.common` service, `USE_PROCD=1`, `procd_set_param respawn`, stdout/stderr to the system log. |

Set `HOME`, shell path and state path explicitly. Run operator clients as the same
user with the same application-data environment as the daemon. Root members expose
root shells to the operator; remote shells retain ordinary service-account OS
permissions. Keep dashboards on loopback. Verify shell execution and exit status,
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
identity, membership/connectivity and build provenance. Host probes run every
second; CPU/network need two samples. CPU/memory/storage/network collectors use
Linux host interfaces; GPU uses NVIDIA `nvidia-smi` when present, and hosts
without an NVIDIA GPU publish an empty GPU sample instead of a probe error.
Other missing probes report diagnostics, not fabricated zeroes. Upgrade members
to publish newer channels.

Members serve network telemetry only to their pinned operator; the operator does
not serve network pulls. Enrollment grants no telemetry access. Authenticated
source/lifetime checks reject foreign declarations before publication. Limits
(32 collectors, 4 concurrent member pulls, 256 channels per stream, 10-second
request/header waits) are not a comprehensive transport denial-of-service defense.
