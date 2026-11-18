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
