# Swactor

**Connected devices and distributed compute, built on the same actor runtime.**

Swactor brings together secure peer connectivity, addressable actors, managed
processes and data streams. Myelin uses them to provision workers, launch
distributed workloads, stage model data and observe execution.

Switchboard is now **Switchshell**, a separate repository that consumes the
Swactor libraries. Build its remote-access client, services and SSH tools there.
[Swactor Machine](tools/swactor-machine/README.md) is parked, not a workspace member.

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

Swactor libraries can be used independently of the applications:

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

## Status and trust

Early, actively developed software; APIs are still moving. Keep dashboards on
loopback. Myelin's dashboard/control API is
unauthenticated, and paid workers require explicit termination. Follow the
application guides before exposing services or renting
capacity.

## License

[GNU AGPL-3.0-only](LICENSE). Modified network deployments must offer their
corresponding source to users. External contributions may require a CLA.
