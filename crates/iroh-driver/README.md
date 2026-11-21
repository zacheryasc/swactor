# iroh-driver

`iroh-driver` is the iroh-backed transport bridge for the actorized distribution stack. It owns the concrete iroh endpoint, QUIC connections, relay configuration, peer authorization, and frame shuttling between iroh and swactor actor mailboxes.

## Portable node builds

The default `data-plane` feature includes Linux arena-backed streams, edges,
and blob/file adapters. Nodes using actor messaging or their own ALPN streams
can omit those adapters:

```toml
iroh-driver = { path = "../../crates/iroh-driver", default-features = false }
```

This retains peer authentication, actor routing, relay transport, telemetry,
and application ALPN connections without a dependency on `data-plane`.
The edge/blob/SPSC APIs are available only with `data-plane` enabled.
The dashboard also uses this network-only dependency configuration.

On Linux, cross-building for `x86_64-pc-windows-gnu` requires that Rust target
and the MinGW-w64 x86-64 C/C++ toolchain (including dependencies' native code).
Native Windows builds may instead use `x86_64-pc-windows-msvc`.

## Engine ownership

The binary or test composition root supplies both `TaskSpawner` and `EngineHandle`
from the single engine owning the node's Tokio substrate. Accepts, reads, dials,
writes, retries, and teardown use the explicit task capability; clocks, timers,
and blocking-work submission use the engine handle. The driver stores no raw
Tokio handle and performs no ambient-runtime detection (ENGINE_SPEC.md §7).

```rust
// In the binary entrypoint or an actual #[test] composition root:
let tasks = engine.task_spawner();
let driver = IrohDriver::with_engine(tasks, engine.handle(), config)?;
```

The driver validates that the engine provides the `tasks`, `timers`, and `io`
capabilities before binding the endpoint or starting any background work
(ENGINE_SPEC.md).  Endpoint construction runs as an engine-hosted
task; `with_engine` blocks on a synchronous channel until the endpoint is bound
(or fails), so callers need not enter or possess the raw substrate runtime.

Helpers receive capabilities explicitly; they cannot mint task authority.
`IrohDriver` is an execution adapter and must remain outside actors. Its
`PeerConnector`, `EdgeConnector`, `ConnectionObserver`, `TelemetryPublishHandle`,
and `IrohStreamTransport` ports contain typed request senders and shared
observations, not task capabilities hidden behind trait objects. Their external
engine-hosted command owners retain `TaskSpawner`. `IrohEdgePort`, obtained with
`driver.edge_port()`, implements the data-plane `EdgeTransport` contract and
queues writer setup without blocking an actor. Failed setup or writes emit
edge fault observations. Blocking file-transfer work may instead use
`EdgeConnector::connect` to wait for the handshake.

Standalone telemetry `spawn_pull_server`, `spawn_subscription_writer`, and
`spawn_connection_reader` receive `&TaskSpawner` and await concrete stream or
subscription events. `spawn_pull_collector` and `spawn_pull_collector_to_actor`
add `&EngineHandle` for their existing reconnect policy. Blob receiver `install_pump`
receives `&TaskSpawner`, driver connection cancellation, the runtime, and edge
activity observations. `IrohStreamResourceProbe` and `telemetry_reads_handle`
provide observation without task-creation authority.

## Engine-hosted progression

All adapter progression — actor-bridge ingress/egress, telemetry ingress, and
edge ingress — is driven by an engine-hosted, wake-driven task installed via
`install_actor_bridge()`. Queue producers notify after enqueueing; the task
drains existing work before waiting and does no periodic work while idle.
Applications do not manually pump these adapters. Subscribe to
`ingress_changed()` before draining application-retained ALPN connections or
telemetry reads; edge consumers use `edge_events_changed()`. Driver shutdown
cancels the adapter, its readers, and ordered writers, including idle waits.
`snapshot` is a pure-synchronous read of driver
state, callable from any thread. The `shutdown` method closes the endpoint via
an engine-hosted task, blocking on a synchronous channel until completion.

## Transport observations

`driver.transport_observer()` returns a cloneable, synchronous `TransportObserver`.
Membership/actor connections are registered automatically. Applications register
shell and telemetry connections with `observer.register(&connection)` and retain
the returned `ConnectionRegistration` for the connection's lifetime. The final
guard removes its row; it does not explicitly close the application's connection.
Multiple registrations of one connection share one generation and one snapshot
row. A replacement connection or registration after the last guard drops gets a
new monotonically allocated generation. Generations are scoped to the observer's
lifetime and are independent of membership-cache generations.

`observer.snapshot()` returns the complete registered roster, including registered
closed connections marked disconnected. `observer.connection(generation)` returns
that exact live connection for application-owned same-connection daemon echo;
it never dials, reconnects, selects another peer connection, or starts tasks.
The application owns echo authentication, dispatch, timeout and traffic budgets.

The no-serde/no-UI snapshot types use documented iroh 1.4/noq 1.4 APIs:

- `Connection::stats()` provides cumulative received/transmitted UDP payload
  bytes, including QUIC overhead but excluding UDP/IP headers and relay framing.
  These are transport bytes, not application payload or full physical-wire bytes.
  Totals include retired paths; never sum only currently open paths for lifetime
  connection totals.
- Sent/lost counters are compatible QUIC packet counts, including MTU probes.
  Off-path probes are excluded. Lost means declared lost, not proven loss.
  Divide interval lost packets by interval sent packets, not by UDP datagrams;
  validate connection generation, counter monotonicity and elapsed producer time.
- `Connection::paths()` supplies typed local/remote addresses, open-path IDs and
  the path selected for application data. Only the selected path determines
  direct/relay classification; advertised/home relay addresses create no edges.
- Selected-path RTT is the transport estimate (initially it may be its initial
  estimate); MTU is the supported UDP payload size; congestion window is bytes.
  Missing selection or closure makes those gauges unavailable, never zero.
  `TransportAvailability` explicitly distinguishes available, no selected path,
  connection closed and unsupported. Unknown/custom path kinds remain unknown.
- `path_epoch` tracks changes observed in selected path ID or local/remote
  addresses, including loss of selection. This is a **sampled** epoch: a path
  switch away and back between observations is not detectable. Open paths and
  statistics are concurrent reads, not a stop-the-world transaction.

No observer tasks, probes, per-packet hooks, debug-string parsing, or history
storage are introduced. Consumers own publication, monotonic timestamps, rates,
freshness, bounded trends, and serialization.

## Event-driven cluster membership

Myelin installs `TransportMembershipActor` rather than the timed SWIM actor.
Verified cluster frames admit a connection; current-generation transport closure
and explicit departure remove membership. Contextual child actor connections do
not join merely by connecting. Authenticated roster frames carry dial hints so
new peers can establish their own connections without polling. Duplicate rosters
do not create repeated joins or membership changes. Once a peer has proved cluster
membership, each selected replacement connection sends one admission handshake
before application frames, even when no membership traffic initiated the redial.

Myelin's registry, metadata, and directory actors use
`with_event_dissemination()`: actual winning mutations broadcast immediately,
while newly established cluster connections receive complete state through
`SyncTo`. Duplicates converge to idle; registry tombstones remain available for
recovery instead of expiring on a tick budget. Other applications may retain the
original timed SWIM and dissemination APIs.

Namespace publication watches registry changes and connection transitions.
Persisted recovery peers remain outstanding until exact binding acknowledgements
arrive; idle time neither retries nor abandons them. Namespace clients use
`new_event_driven`, validating the signed authority epoch and live route on
registry, directory, and connection observations. Before emitting a remote RPC,
clients offer their signed reply-route claim and await the authority's
acknowledgement that the exact route is published and bound. Attempts are
correlated to the authority actor, epoch, and transport generation; stale
acknowledgements cannot release requests after recovery. Route loss or a rejected
offer produces typed unavailability. Failed offers retry only after a genuine
observation, while accepted cleanup obligations survive for later recovery.
