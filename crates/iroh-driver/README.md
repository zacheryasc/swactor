# iroh-driver

`iroh-driver` is the iroh-backed transport bridge for the actorized distribution stack. It owns the concrete iroh endpoint, QUIC connections, relay configuration, peer authorization, and frame shuttling between iroh and swactor actor mailboxes.

## Engine ownership

The driver runs on a caller-supplied swactor [`EngineHandle`](swactor_engine) — the
single engine that owns the node's Tokio substrate.  All accepts, reads, dials,
writes, retries, and teardown are scheduled through that handle; the driver
stores no raw Tokio handle and performs no ambient-runtime detection
(ENGINE_SPEC.md §10, ENGINE_COMPLETION.md §10.1).

```rust
let driver = IrohDriver::with_engine(engine.handle(), config)?;
```

The driver validates that the engine provides the `tasks`, `timers`, and `io`
capabilities before binding the endpoint or starting any background work
(ENGINE_COMPLETION.md §10.3).  Endpoint construction runs as an engine-hosted
task; `with_engine` blocks on a synchronous channel until the endpoint is bound
(or fails), so callers need not enter or possess the raw substrate runtime.

## Sync facade

The synchronous facade methods (`pump_inbound_to_actors`, `drain_outbox`,
`snapshot`) drain in-memory queues filled by engine-hosted background tasks.
They are pure-synchronous and can be called from any thread.  The `shutdown`
method closes the endpoint via an engine-hosted task, blocking on a synchronous
channel until completion.
