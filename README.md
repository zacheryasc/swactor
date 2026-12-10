# Swactor

**Connected devices and distributed compute, built on the same actor runtime.**

Swactor brings together secure peer connectivity, addressable actors, managed
processes and data streams. Two applications make those building blocks useful:

- **Switchboard:** reach your machines by name, open terminals, execute programs,
  move file bytes and inspect the fleet—without running an SSH server.
- **Myelin:** provision workers, launch distributed workloads, stage model data
  and observe execution from one control plane.

The overlap is with **Tailscale's device connectivity** and **Ray's distributed
execution**, but the foundation is lower-level: identities, messages, process
ownership and streams that applications can compose. This is not an IP-layer
VPN or a drop-in implementation of Ray's APIs.

## Switchboard: your devices, local authority

- **Reach machines across NAT.** Authenticated QUIC connections use direct paths
  when possible and relays when necessary.
- **Use names backed by keys.** Persistent identities and remembered name bindings
  survive restarts. Each node grants or revokes capabilities in its own ACL;
  there is no global operator key.
- **Keep the real terminal.** Interactive shells support editing, resizing and
  Ctrl-C; direct exec preserves arguments, binary stdin, separate stdout/stderr
  and the program's exit status.
- **See the fleet.** Inspect hardware, runtime tasks, and live session I/O.
  Compare transport RTT with daemon echo RTT and see direct or relayed paths
  in the topology.
- **Run it as a daemon.** The same executable serves as either side, under
  the host's existing supervisor: systemd, SysV or OpenWrt procd.

With the nodes running:

```sh
switchboard connect laptop
switchboard exec laptop -- uname -a
printf 'exact input bytes' | switchboard exec laptop -- cat
switchboard exec laptop -- cat /remote/file > local-file
switchboard exec laptop -- sh -c 'cat > "$1"' sh /remote/file < local-file
```

`exec` does not implicitly interpret shell syntax. Streaming copies are ordinary
reads/writes, not resumable or atomic file replacement. No port forwarding,
SFTP compatibility or session reattachment is implied.

[Make your first Switchboard connection](apps/switchboard/README.md#connect-your-first-member) ·
[Behavior contract](apps/switchboard/SWITCHBOARD_SPEC.md) ·
[Platform tests](apps/switchboard/TESTING.md)

## Myelin: turn workers into a compute system

- **Provision and manage capacity.** Local-process, Docker and Vast.ai providers;
  fleet controls expose provisioning progress, worker state and termination.
- **Run contextual processes.** Native and Python workloads inherit access to the
  control/data environment, with owned lifecycles and separate output streams.
- **Move data between stages.** A shared data namespace, file/blob transfers and
  bounded IPC/QUIC streams support workloads that need more than remote commands.
- **Prepare model workloads.** GGUF metadata, weight staging and layer-shard
  preparation are part of the application—not a requirement to use the runtime.
- **Recover from durable state.** Reconnect to retained workers after an
  orchestrator restart rather than blindly provisioning replacements.

Myelin is the compute application, not a promise that every inference backend or
distributed-training workflow is finished. See its
[capabilities and operating guide](apps/myelin/README.md).

## See the system

On Switchboard's operator dashboard, open **Fleet** and expand **Wire vitals**
on a device card. Open **Topology** to see the observed paths between devices.

![Switchboard Fleet with Wire vitals expanded for a disposable member](docs/images/switchboard-fleet.webp)

The following screenshots are from a disposable local-process Myelin demo.

![Fleet dashboard with local workers and hardware observations](docs/images/fleet-dashboard.png)

![Myelin provisioning controls for local worker processes](docs/images/myelin-provision.png)

## Try Myelin locally

Use the repository's pinned Rust toolchain and a current Git with SHA-256
repository support:

```sh
git clone --branch development ssh://git@example.invalid:2223/zacheryasc/swactor.git
cd swactor
cargo build --locked -p myelin --bins
MYELIN_DASHBOARD_PORT=9781 target/debug/myelin-orchestrator \
  --provider process --state-dir .config/myelin-process --relay-mode disabled
```

Open **http://127.0.0.1:9781/provision**, provision local workers, then open
**Fleet**. No cloud account or GPU rental is needed. Use **Shutdown all** before
stopping the demo: stopping the orchestrator alone retains workers for adoption.

For a reconciler demo that replaces killed nodes automatically:

```sh
cargo xtask demo    # also supports --nodes 8 and --docker
```

## The foundation is reusable

Swactor is not tied to either application:

- **Actors:** Rust structs, location-independent addresses, naming, death
  monitoring and process groups. Remote messages use registered codecs.
- **Execution:** a native engine or an explicitly stepped WASM host.
- **Control and data:** actor messages for state transitions; explicit streams
  for ordered process I/O and bulk data. No global ordering or exactly-once
  delivery is assumed.
- **Observation:** telemetry producers and dashboard views are separate from the
  application control plane.

[Runtime example, architecture and development](docs/development.md) ·
[WASM ping-pong](examples/ping-pong) · [Language bindings](crates/bindings)

## Live release procedure

Deployment is a recorded sequence, not “copy whatever the LLM built.” There is
not yet a repository-wide one-command deployer. For an existing Linux fleet:

1. **Choose the tested source.** Commit and push first. A revision is the exact
   Git commit ID, not a moving branch name. Build it in a separate clean worktree:

   ```sh
   rev=$(git rev-parse HEAD)
   work=$(mktemp -d)
   git worktree add --detach "$work" "$rev"
   (cd "$work" && cargo switchboard-dist)
   bin="$work/target/switchboard-dist/switchboard"
   test "$("$bin" --version)" = "$rev"
   ```

   `--locked` keeps the committed dependency versions. The version check rejects
   the wrong commit or a `-dirty` build. Build separately for other architectures;
   the native build above must also match the destination's libc requirements.

2. **Transfer and compare bytes.** Example: an existing member installed under
   `$HOME/switchboard`. Stage beside its executable, without touching the running
   file:

   ```sh
   switchboard exec laptop -- sh -c \
     'cat > "$HOME/switchboard/switchboard.next"' < "$bin"
   sha256sum "$bin"
   switchboard exec laptop -- sh -c \
     'sha256sum "$HOME/switchboard/switchboard.next"'
   ```

   Both 64-character hashes must match before activation: that proves the upload
   has the same bytes as your built artifact. It does not establish trust in an
   unknown artifact. Keep the revision, hashes and target identities together.

3. **Keep a rollback, then activate.** Save the old executable; make the staged
   one executable and rename it into place on the same filesystem. Preserve
   `bootstrap.json`, `identity.key`, `access.json`, `peer-records.json`,
   `names.json` and `telemetry-generation`. Upgrade and verify nodes one at a time.
   The new daemon expects session framing that older nodes do not support. After
   each restart, use the matching CLI build and recheck that node's grants and
   peers. Never distribute a node's private state.

4. **Restart through the existing supervisor.** On a Linux root member installed
   with `sudo ./switchboard install-service`, restart `switchboard-remote-access.service`
   with systemctl. For a systemd user member, use `systemctl --user restart
   switchboard.service`; use the init script on SysV or procd. If restarting
   through Switchboard, submit the restart outside its
   process group or asynchronously: it will disconnect existing sessions.
   An unprivileged system-service member may be granted only
   `sudo /usr/bin/systemctl --no-block restart switchboard.service`, not general
   sudo access. Unreachable or unauthorized targets stay pending, not silently
   switched to SSH.

5. **Check what is actually running.** On Linux, these inspect the member
   daemon behind the new session, exercise byte transfer and check exit status:

   ```sh
   switchboard exec laptop -- sh -c '/proc/$PPID/exe --version'
   printf 'release-check' | switchboard exec laptop -- cat
   switchboard exec laptop -- sh -c 'exit 23'; echo "$?"
   ```

   Expect the chosen revision, exactly `release-check`, and status `23`. Confirm
   the device key has not changed. On failure, restore the saved binary and
   restart; record each host's result rather than declaring the fleet done.

## Status and trust

Early, actively developed software; APIs are still moving. Linux paths have
native behavioral and fleet coverage. Wine checks are not native Windows
qualification. [Test instructions](apps/switchboard/TESTING.md) and the
[coverage ledger](docs/specs/drafts/SWITCHBOARD_COMPONENT_FUZZ_LEDGER.md) distinguish
observed behavior from plans.

Keep dashboards on loopback. Being listed as a bootstrap seed is not device
approval; grant capabilities deliberately. A compromised key that a node granted
`shell` gives the attacker that node's access. Myelin's dashboard/control API is
unauthenticated, and paid workers require explicit termination. Follow the
application guides before exposing services or renting
capacity.

## License

[GNU AGPL-3.0-only](LICENSE). Modified network deployments must offer their
corresponding source to users. External contributions may require a CLA.
