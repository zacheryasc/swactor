# Switchboard testing and platform qualification

Run commands from the repository root. See the [operations guide](README.md) for
bootstrap/identity setup and the [behavior contract](SWITCHBOARD_SPEC.md) for
observable acceptance rules. Use disposable identities and isolated infrastructure,
not live node keys or fleet state. Cross-compilation is not runtime proof.

## Live SSH replacement qualification

Run the [SSH contract](SSH_REPLACEMENT_SPEC.md) matrix on a disposable Linux
x86-64 Docker host, from the repository root. Supply a trusted pre-shim
Switchboard executable (reference revision `024eefb`) for mixed-version tests.
The host needs Python 3.11+, Docker, the workspace toolchain, working nested
user/PID/network namespaces, `netem`, and space for a fresh distribution build.

```sh
python3 apps/switchboard/verification/ssh/qualify.py \
  --prior /path/to/pre-shim/switchboard --out target/ssh-live
```

Use a new output directory each time. The runner builds the Debian fixture
image, debug and stripped binaries, a private relay and two independent
bundles. Each job runs with `--network none`, disposable accounts, and no
host mounts. The fixture relaxes Docker's seccomp, AppArmor and system path
restrictions for nested Bubblewrap; network jobs also need `NET_ADMIN` inside
their isolated network. Run only trusted builds. `--jobs` controls parallelism.

`ledger.json` covers every row in [the matrix](verification/ssh/matrix.tsv).
Inspect the corresponding job logs for evidence. Exit 0 requires every
applicable row to pass; 1 means failed, blocked or unverified rows; 2 means
missing evidence or job errors. A Linux lab does not qualify physical WANs,
mobile networks, desktop clients or other operating systems. A command
working over the relay is not proof of direct UDP. This release check runs
separately from `cargo xtask ci`.

## Reliability and isolated fleet tests

```sh
cargo test --locked -p switchboard --test session_containment
cargo nextest run --locked -p swactor-process -p switchboard
SWITCHBOARD_FLEET_SEED=123 SWITCHBOARD_FLEET_STEPS=12 \
  cargo test --locked -p switchboard --test fleet -- --nocapture
cargo build -p switchboard -p switchboard-e2e-fuzz
runner=target/debug/switchboard-e2e-fuzz
$runner plan --profile regression --lane linux --seed 123 --steps 12 --out plan.json
$runner run --plan plan.json --binary target/debug/switchboard \
  --artifacts /tmp/new-switchboard-run
$runner replay --plan plan.json --case 1 --builds /tmp/new-switchboard-run/builds.json \
  --binary target/debug/switchboard --artifacts /tmp/new-switchboard-replay
$runner shrink --plan plan.json --artifacts /tmp/failed-run \
  --binary target/debug/switchboard --out /tmp/new-switchboard-diagnostic
$runner cleanup --ownership /tmp/sbe-PRIVATE_NONCE
```

The integration test and [standalone runner](../../tools/switchboard-e2e-fuzz)
share frozen production binaries, disposable identities, a private loopback relay,
and an independent supervisor outside the workload event loop. Fixed regressions
cover exact bytes/exit status, native CLI disconnect/terminal restoration, name
substitution, pauses, crashes, restarts, overload, invalid ingress and child-tree
ownership. Generated programs add overlapping sessions and buffer-boundary payloads.

Default `cargo xtask ci` runs one generated fleet case with a 90-second
campaign budget and the separate native containment test below.
`cargo xtask ci --heavy` and the direct fleet test run the full fixed campaign
and seeded tail.

After a member is SIGKILLed and restarted, its membership frame converges
quickly, but the operator's first name lookup or shell dial to that member can
still fail for up to two 10-second transport timeouts while QUIC/relay state
for the old connection expires (observed: `session correlation timed out`,
then `remote node connection timed out`, then success at ~21s). The fleet
fixture retries opens by design; production clients should retry the command
once the dashboard reports the member alive, not treat the first timeout as a
permanent rejection.

`session_containment` runs a short Linux production-path check. It checks the
normal and daemon-death cleanup paths against host process identities,
checks cancellation under backpressure with a live sibling on the same QUIC
connection, and verifies that an unavailable launcher runs no command. It
also checks the production file copy path with isolated QUIC peers.
The `traced_exec_redirected_streams` case uses the same private fixture and
requires Python for report generation. It checks binary stdout and stderr, the
remote exit status, and publication of the HTML report only on success.

`cargo xtask check-switchboard-session` checks both Lean models and their fixed
histories. The Rust copy reducer runs the same histories. The component fuzz
campaign adds stateful file copies to a temporary directory and checks
publication and staging cleanup; use `SWITCHBOARD_COMPONENT_FUZZ_REPLAY` to
replay a saved failing case. Default CI runs the fixed seeds and one generated
case per language; `--heavy` raises the generated case count.

To qualify the exact stripped distribution artifact rather than Cargo's test
build:

```sh
cargo switchboard-dist
SWITCHBOARD_CONTAINMENT_BINARY="$PWD/target/switchboard-dist/switchboard" \
  cargo test --locked -p switchboard --test session_containment
```

`plan` supports `regression`, `generated`, and `soak`; generated campaigns accept
1–64 cases. Typed plans precede execution and each action has durable intent/result
evidence. `run`/`replay` require fresh artifact directories and publish `plan.json`,
`journal.jsonl`, `coverage.json`, `outcome.json`, and `summary.json`. Partial profiles
are partial/failing; interrupted actions remain unknown rather than being replayed
in an old fixture. Saved monotonic deadlines and evidence budgets are enforced.

Replay retains state-producing prefixes for dependent cases and gives independent
cases fresh fixtures. It selects fixture lifetime from saved history, not profile
labels. Journals reference a bounded hash-bound plan; writer and recovery enforce
the budget. Expected executable identity is checked after freezing inputs.

Linux requires Bubblewrap at `/usr/bin/bwrap`, enabled user and PID namespaces,
`/proc`, pidfds, `/bin/sh`, `stty`, `sleep`, and `yes`.
Containment tests need those namespaces available to the test process. A
Switchboard-contained shell intentionally disables nested user namespaces, so
`bwrap`/`unshare` inside it fail with `ENOSPC`; run fleet and containment tests
from the host (or through the host's privileged bridge) rather than weakening
`--disable-userns`.
Docker/Wine are needed only for the Wine lane. A short `TMPDIR` can select another
volume; Unix socket paths must fit 108 bytes. Cleanup accepts only a same-user
private ownership root, checks process birth identities and the run environment
tag, and removes only Docker resources carrying that run's label.

Retained stress cases under
[`corpus`](../../tools/switchboard-e2e-fuzz/corpus) (`large-stream`, `one-byte-input`)
are independent regressions, not replaced by a green default campaign. They retain
unchanged failing plans, original build hashes and sanitized outcomes:

```sh
case=tools/switchboard-e2e-fuzz/corpus/one-byte-input
$runner replay --plan "$case/plan.json" --builds "$case/builds.json" \
  --allow-cross-build --binary target/debug/switchboard \
  --artifacts /tmp/new-switchboard-stress
```

The one-byte-input finding led to the pinned upstream noq compaction fix rather
than relaxed payload ranges or buffer caps. Current replay dispositions and
implementation evidence belong in the
[evidence ledger](../../docs/specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md).
Unprivileged Linux shell containment uses the session's PID namespace. Fault tests
use host process identities rather than interpreting a remote shell's `$$` as a host PID.
Windows uses kill-on-close Jobs. Neither is a filesystem or network sandbox.

## Linux root member service

In a disposable systemd guest, run `sudo ./switchboard install-service` with
the configured `bootstrap.json` beside the executable. Verify the unit is
enabled and a peer granted `shell` can run
`switchboard exec <device> -- id -u` and print `0` without `sudo`. Verify the
command sees the host PID namespace. Restart
the unit and reconnect to the same device ID, then uninstall and verify that
the unit and identity are gone.

## Linux Docker member

`connect` targets a running Switchboard node, not an arbitrary container. The member
must receive a version 2 bootstrap with reachable seeds and its local ACL grants.
No SSH
server, Docker socket, or published container ports are required. This is not SSH
file transfer, forwarding, or session reattachment.

The [Linux fixture](linux/Dockerfile) runs Bash as an unprivileged user. Complete the
operations guide's bootstrap setup first; refresh the public deployment copy before
every image build:

```sh
cargo switchboard-dist
cp .config/switchboard/bootstrap.json target/switchboard-dist/bootstrap.json
docker build -f apps/switchboard/linux/Dockerfile -t switchboard-linux:local .
docker run -d --init --name switchboard-linux \
  --label swactor.fixture=switchboard-linux-live \
  --mount type=volume,src=switchboard-linux-state,dst=/var/lib/switchboard/state \
  switchboard-linux:local
target/switchboard-dist/switchboard connect linux-demo
```

The image contains the configured bootstrap, never a node's private key or ACL.
The named volume preserves member identity across container replacement.
`docker stop switchboard-linux` stops it; `docker start switchboard-linux` resumes it.
The Docker host must allow Bubblewrap to create user and PID namespaces in the
container. A runtime or seccomp profile that denies those operations makes shell
startup fail closed; use the native Linux fixture instead of granting `--privileged`.

## Docker/Wine PowerShell qualification

The [host-only fixture](wine/Dockerfile) pins Wine 11.0 and genuine Windows
PowerShell 7.6.6/.NET 10. Its crypt32/socket, headless-console inheritance and ConPTY
patches provide resize and Ctrl-C behavior without native Windows DLL overrides,
SSH, or Linux PowerShell fallback. Wine lacks a VT output parser: the fixture
rejects that mode and PSReadLine uses native Win32 rendering. VT-only Windows
programs remain a Wine limitation. Renderer implementation history and regression
status are recorded in the [evidence ledger](../../docs/specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md).

Install the Rust target and corresponding GNU linker, then build the Windows
executable and manually refresh the ZIP (`cargo build` does not package it):

```sh
rustup target add x86_64-pc-windows-gnu
cargo build -p switchboard --target x86_64-pc-windows-gnu
mkdir -p target/switchboard-dist
stage=$(mktemp -d target/switchboard-package.XXXXXX)
zip -q -j "$stage/switchboard-windows-x86_64.zip" \
  target/x86_64-pc-windows-gnu/debug/switchboard.exe .config/switchboard/bootstrap.json
mv "$stage/switchboard-windows-x86_64.zip" target/switchboard-dist/switchboard-windows-x86_64.zip
rmdir "$stage"
docker build --platform linux/amd64 -f apps/switchboard/wine/Dockerfile \
  -t switchboard-powershell:local .
```

An image build or console PowerShell invocation does not prove pipe-mode support.
First run cross-compiled `stdin_process` and `windows_process` contracts in a
disposable prefix without a Docker TTY, then explicitly run
`windows_powershell_pipe_session` with `SWACTOR_POWERSHELL_EXE` set to
`Z:\opt\powershell\pwsh.exe`. Require both command markers before EOF,
Windows/7.6.6/.NET 10, and exit 23 through the managed process API.

Wine's redirected Unix launcher has no console object to inherit. The patched
runtime provides a headless console for PowerShell's initialization-time `CONOUT$`
access while keeping standard streams ordinary pipes, without a PTY or GUI server.
The native regression checks atomic Job admission, exact pipe bytes, exit with
stdin still open, and `DETACHED_PROCESS` remaining detached:

```sh
docker run --rm --init --network none switchboard-powershell:local \
  wine /opt/wine-checks/check-headless.exe
```

After prerequisites pass, run the shared Wine lane with its own container-reachable
local relay:

```sh
cargo build -p switchboard -p switchboard-e2e-fuzz
cargo build -p switchboard --target x86_64-pc-windows-gnu
timeout 600 bash tools/switchboard-powershell-e2e.sh \
  --image switchboard-terminal-wine:local \
  --artifacts /tmp/new-switchboard-wine-run
```

The [compatibility wrapper](../../tools/switchboard-powershell-e2e.sh) requires
Bash, Docker, Python 3, `jq`, `curl`, `strace`, `timeout`, and standard Unix tools.
It plans the eleven original persistent PowerShell scenarios plus a bounded
generated tail and uses the shared runner. It checks stateful commands, separate
streams, EOF, disconnect/backpressure cleanup, authorization, restarts, identity
persistence and isolation. No external relay, published ports, or private host
state mounts are used. It records image identity and validates immutable IDs and
labels before mutating uniquely owned containers, networks and volumes.

Workload, evidence-capture and cleanup failures are separate. Graceful teardown
shares the saved operation deadline; the independent supervisor has a separate
cleanup reserve. Cleanup succeeds only when owned resources are proven absent:
a failed Docker listing is unknown, not empty, and case completion cannot conceal
cleanup failure.

The fixture uses Wine `wow64` loader mode and Docker SIGINT so the x64 node receives
shutdown instead of a `start.exe` intermediary. Its Docker-only entrypoint forwards
shutdown, then stops its private `wineserver` and waits for the persistent prefix
registry to save. Early container exit loses boot-driver registration and breaks
drive discovery after restart; do not bypass that teardown.

## Native Windows

Native console/ConPTY qualification still requires a real Windows host. Prepare
both executables on Linux using the pinned Rust toolchain, MinGW linker
(`x86_64-w64-mingw32-gcc`), and enabled compiler-policy wrapper. The wrapper's Unix
`fcntl` dependency does not support native Windows Cargo builds; do not disable it.
The combined GNU debug build exceeds `iroh-relay`'s PE export-ordinal limit; use
the release build:

```sh
rustup target add x86_64-pc-windows-gnu
cargo build --locked --release -p switchboard -p switchboard-e2e-fuzz \
  --target x86_64-pc-windows-gnu
```

Copy `target/x86_64-pc-windows-gnu/release/{switchboard,switchboard-e2e-fuzz}.exe`
to an otherwise empty Windows directory. Do not copy live configuration: the runner
creates private bootstrap and identities. In a native PowerShell console there:

```powershell
.\switchboard-e2e-fuzz.exe plan --profile regression --lane windows `
  --seed 1 --steps 1 --out plan.json
.\switchboard-e2e-fuzz.exe run --plan plan.json `
  --binary .\switchboard.exe --artifacts new-artifacts
```

Cross-compilation, a redirected pipe client, and Wine are not native-console proof.
The Windows lane on Linux returns `Unsupported/platform` before launching fixtures.
Native execution, Job containment and ConPTY remain unqualified without native
results. **Do not replace a live member until both Windows lanes pass.** Never
hide a failing gate by changing standard streams, weakening Job ownership or
replacing Windows PowerShell.

For the service ZIP, test from Windows Explorer as a standard user. Decline
the install prompt, then test cancelling UAC: neither should create a service.
Approve both and verify that **Switchboard Remote Access** starts as LocalSystem
and that a regular user cannot write the installed binary, bootstrap, or
identity. Connect from a peer granted `shell`, run a command, reboot without
signing in, and reconnect to the same device ID. Run **Uninstall Switchboard.cmd**
and verify that the service, process, and installation directory are gone.

## Stop and clean up deliberately

`exit` or closing a client releases its owned shell/process tree, not either node.
For an existing Wine demo container:

```sh
docker stop switchboard-windows
# Resume the same container and persistent identity later:
docker start switchboard-windows
```

Keep `switchboard-windows-state`, `switchboard-linux-state`, and each node's
identity directory. The E2E utility removes its owned processes/containers/volumes
but retains the private directory printed as `E2E diagnostics retained: ...`,
including disposable identities and binary copies. Keep useful passing/failing
runs; remove only explicitly selected old diagnostic directories. Check names
and mounts before removing obsolete stopped fixtures. **Never use a global Docker
prune to clean up these fixtures.**

## Linux idle profile

`target/debug/switchboard-e2e-fuzz idle-profile --binary target/switchboard-dist/switchboard --seconds 30`
outputs one JSON record for a private loopback operator/member pair. Each window
is measured externally with no dashboard polling or built-in perf recorder: first
enrolled with no shell, then one connected shell waiting for input. Both nodes
must deliver fresh hardware telemetry before and after, and the shell must respond
with the expected bytes after idle. Compare alternating runs of two release binaries
on the same host; use the recorded SHA-256 to identify each build.

CPU time is separated into daemon and waited-for children; Linux scheduler
timeslices count only surviving threads and are **not** hardware wakeups. RSS is
sampled at each boundary. Shell marker and exit times include the fixture's 5 ms
observation cadence; they are responsiveness checks, not submillisecond timings.
This host-local benchmark does not measure network energy, battery life, WAN
startup, or the CPU of the relay. It is not a timing gate in CI.

## Live observability

Focused contracts (no live operator or remote devices required):

```sh
cargo test -p swactor --test core_metrics
cargo test -p swactor-engine --test metrics --test engine_contract --test engine_unit
cargo test -p iroh-driver --test transport_observation --test iroh_driver
cargo test -p iroh-driver --lib transport_observation
cargo test -p switchboard --bin switchboard
cargo test -p dashboard --lib runtime_pressure
cargo test -p dashboard --lib record_assembly
cargo test -p dashboard --lib control_plane
node --test apps/switchboard/src/observability_page.test.cjs
```

The transport suite includes actual relay-only endpoints with IP transports
disabled; an advertised relay is not accepted as evidence of an active path.
Fold tests cover numeric session identities, producer generations, counter
resets, stale/incomplete data, timing epochs, and bounded retention.

Rendered qualification uses disposable node identities and a private relay.
Open a node's local dashboard; check the peer's local-perspective path/echo pair,
task-group detail, and target-filtered shell/exec roster while
real sessions move bytes. Verify exact payload totals and terminal outcomes;
expired sessions are not a history product. Inspect topology and keyboard path
detail. Click **Enable samples** from the local dashboard, then complete
echo/upload/download through the page; no terminal capability is required.

Local Linux verification used perf recording disabled, a real exec with 11
input and 30 output bytes, and a shell returning exit code 7. This is not
native Windows or fleet-scale performance qualification.

For UI refresh qualification, open a task-group panel, scroll its contents, and
expand technical details while telemetry continues arriving. Verify the same
panel element, scroll offset, focus, and disclosure state survive updates.
Device names must lead cards and headings; identities remain available as
secondary technical details. Repeat authorization through both the numeric
loopback URL and `localhost`; reject foreign origins and non-loopback actions.
