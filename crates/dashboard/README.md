# dashboard

Read-only HTML/SSE dashboard over incoming telemetry frames.

The crate owns the Axum server, bounded raw frame window, view registry, and application plugin-page registry. Component crates can keep telemetry views beside their code and register them through `DashboardHandle::register_view`. An embedding application can pass `DashboardPlugin` values to `DashboardHandle::spawn_with_plugins`; each plugin contributes an application-owned router and optional `PluginPage` metadata/HTML. The built-in control-plane view is hosted here because worker/actor/message processing is universal to swactor programs.

The composition root supplies `&swactor_engine::TaskSpawner` to `spawn` or `spawn_with_plugins`. The `http_server`, `http_server_with_routes`, and `http_server_with_plugins` futures can instead be driven directly by their execution owner. SSE clients poll the frame broadcast stream directly; each connection owns no additional task.

`DashboardHandle::wait_until_ready` observes the server's actual listener bind and returns its socket address or bind error. Call it after scheduling the server; configuring port zero lets the operating system choose a free port without a reserve/release race. Readiness is retained for callers that subscribe after startup.

`DashboardConfig.bind` selects the listening IP and defaults to `127.0.0.1`;
`port` selects the port independently. Non-loopback access is explicitly opted
into by the embedding application. All three HTTP server entrypoints use this
same address.

The optional `demo-control` actor bridge receives `&swactor_engine::BlockingWorkSender`. Keep the `ActorSinkGuard` returned by `control::install_actor_sink` in the composition root and drop it before the engine: dropping the guard disconnects the command channel and joins its engine-owned blocking reader.

The control-plane page fuses machine stats, actor telemetry, and a 50-line
stdout/stderr tail per node stream: node cards (CPU/GPU/net + actor rollup) →
per-node actor roster and output cue → per-actor dossier. Pre-join provisioning
output is keyed by run/node identity and merges into the joined runtime card.
The Rust type name is the actor's display name; the address is the unique key.
Stale streams (silent beyond the liveness window) render in a separate collapsed
pool, superseded `life` generations are evicted immediately, and the stale pool
is hard-capped at 50.

## Routes

- `GET /` — fleet control plane (home; same page as `/view/fleet`)
- `GET /events` — raw incoming frames as SSE
- `GET /api/frames` — recent raw frame window
- `GET /api/views` — registered view metadata
- `GET /view/telemetry/live` — generic live explorer over retained and incoming telemetry frames
- `GET /api/view/telemetry/live` — bounded bootstrap snapshot: up to 500 recent frames and 256 KiB of raw payload, distributed across channels; retention remains 500 frames per stream/channel for live inspection
- `GET /view/fleet` — fused control-plane page (machine + actors per node)
- `GET /api/view/fleet` — live/stale pools with per-node machine and roster snapshot
- `GET /api/view/fleet/detail?stream=<node#life>&actor=<addr>` — bounded per-actor dossier detail (diet, history, sampled receipts)

Every page carries the unified top navbar, built from the view and plugin-page registries at serve time. Pages include a `<!--swactor:nav-->` placeholder and the server substitutes the links, so registered telemetry views and application plugin pages appear automatically.

Dashboard-owned state is derived only from observed frames, and the dashboard crate sends no control signals back to producers. A plugin router remains owned by the embedding application; composing that router does not grant dashboard views mutation capabilities.
