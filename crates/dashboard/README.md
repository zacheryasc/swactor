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
per-node actor roster and output cue → per-actor dossier. A stream's chosen label
is its primary card and node title; the full node identity is available in the
title tooltip, with a shortened identity used when no label exists.
Pre-join provisioning output is keyed by run/node identity and merges into the
worker's independently allocated telemetry lifetime once that run is observed.
Myelin's explicit lifecycle observations keep idle managed workers live and move
stopped workers to the stale pool. Other streams become stale after silence
beyond the liveness window. Superseded `life` generations are evicted immediately,
and the stale pool is hard-capped at 50.
The Rust type name is the actor's display name; its address is the unique key.

`runtime.pressure` adds a read-only runtime card summary and a fixed seven-kind
task roster. Click a task kind for compact active/churn gauges and bounded live
trends. Lifetime counters, timing sums, fixed histogram buckets, detailed
blocking/timer/core counters and sampling semantics live in disclosures.
Off is unavailable; timing requires a stable Detailed epoch. Timing never
changes the runtime instrumentation level. Live polls patch dashboard-owned
regions in place, preserving the dossier and its ancestors, scroll position,
focus, text selection and open disclosures; reading does not pause sampling.
Each family is stale independently after eight seconds. Reordered/duplicate
samples are rejected; counter regressions and epoch changes clear rate baselines.
Task-group age starts only after an observed zero-to-active transition; last
activity is sampled counter movement, not exact execution time or oldest-task
age. Cancellation includes unfinished task drops and panic unwind.
Chunked publications use `record_assembly::RecordAssembly`: one in-flight snapshot,
at most 1 MiB / 129 chunks, three-second expiry, and visible incomplete coverage.
The fleet emits `dashboard-fleet-render` with `{snapshot, stream, node}` after
each render. `snapshot` contains the projected `provisioning`, `live` and
`stale` pools and their `totals`; cards retain identities, keys, labels, lifecycle and
actor rollups for decorators. `stream` is the selected key or `null`; `node`
is its detail when loaded. Scripts registered with `page_script_urls` can
decorate the existing cards and focused view without polling the full fleet.

## Routes

- `GET /` — fleet control plane (home; same page as `/view/fleet`)
- `GET /events` — raw incoming frames as SSE
- `GET /api/watch` — quiet SSE subscription for a visible page that needs live hardware but not the raw frame feed
- `GET /api/frames` — recent raw frame window
- `GET /api/views` — registered view metadata
- `GET /view/telemetry/live` — generic live explorer over retained and incoming telemetry frames
- `GET /api/view/telemetry/live` — bounded bootstrap snapshot: up to 500 recent frames and 256 KiB of raw payload, distributed across channels; retention remains 500 frames per stream/channel for live inspection
- `GET /view/fleet` — fused control-plane page (machine + actors per node)
- `GET /api/view/fleet` — unchanged full snapshot of all pools, with per-node machine history, rosters and output
- `GET /api/view/fleet?projection=overview` — compact cards: identity, liveness, actor rollup, process state, output phase, hardware gauges and runtime-pressure summary; no machine history, roster, output lines or task rows
- `GET /api/view/fleet/detail?stream=<node%23life>` — just the selected node's full card (including pending and stale nodes); unknown keys return 404. For a mock worker, `&hardware=orchestrator` substitutes only the machine data and marks `hardware_mirrored: true` when available.
- `GET /api/view/fleet/detail?stream=<node%23life>&actor=<addr>` — bounded per-actor dossier detail (diet, history, sampled receipts)
- `GET /api/view/fleet/detail?stream=<node%23life>&task=<kind>` — read-only runtime task-group detail

Every page carries the unified top navbar, built from the view and plugin-page registries at serve time. Pages include a `<!--swactor:nav-->` placeholder and the server substitutes the links, so registered telemetry views and application plugin pages appear automatically.

Applications can opt into on-demand hardware sampling with `DashboardHandle::sampling_demand()`. Visible pages and raw SSE readers keep sampling active until they hide or disconnect; multiple readers share demand. Hardware snapshot requests (including `/api/frames` and the fleet overview) renew a shared three-second lease. The snapshot itself still returns retained data immediately; a subsequent poll can see fresh samples. Hidden dashboard pages stop their automatic requests. History collected before an idle interval is retained.

Dashboard-owned state is derived only from observed frames, and the dashboard crate sends no control signals back to producers. A plugin router remains owned by the embedding application; composing that router does not grant dashboard views mutation capabilities.

## Component fuzz IR

Crate-local typed programs exercise the real views, router and SSE handler:

```sh
cargo test --locked -p dashboard --lib fuzz_ir -- --nocapture
```

Controls: `DASHBOARD_FUZZ_SEED`, `DASHBOARD_FUZZ_CASES` (programs **per
language**, default 4, max 64), `DASHBOARD_FUZZ_REPLAY`,
`DASHBOARD_FUZZ_CORPUS_DIR`, `DASHBOARD_FUZZ_ARTIFACT_DIR`. Replay consumes the
stored program and never regenerates it from the seed. Failures keep the
original case, evidence, reduced case and reduced replay outcome.

- `explorer` drives `LiveTelemetryExplorer::ingest_at/snapshot_at`: lifetime
  supersession, 500-frame per-channel rings, 8 s live threshold, 50-stale cap,
  500-frame/256 KiB snapshot bounds, round-robin channel sampling, and JSON/
  raw/text payload classes.
- `fleet` drives `ControlPlaneView::ingest_at/snapshot_at/detail_at`: catalog-
  qualified actor records, generation/sequence acceptance, census replacement,
  activity deltas, vital stops, live/stale pools, roster projection and detail
  lookup. Only selected actor fields are modeled; rates, history and receipts
  are outside this language.
- `http` drives the real axum router and SSE handler through a real
  `DashboardHandle`: route/status/content-type bodies, recent-frame window,
  view registry, known/unknown/malformed detail, nav injection, POST rejection
  (read-only), broadcast lag (`lagged` with an explicit skipped count), and
  receiver release on disconnect. Separate tests bind a real TCP listener,
  serve `/api/frames`, and verify that closing an SSE socket releases sampling demand.
- `provisioning` drives the real `ControlPlaneView` provisioning/Myelin fold:
  synthetic `node_id#run_id` pending cards, event phases, provider logs,
  join into a live runtime stream, terminal removal with late-log suppression,
  orchestrator logs, and source-stream identity.

Invariant map: `dashboard.lifetime` (both projections), `channel-retention`,
`snapshot-bound`, `staleness`, `payload-class` (explorer), `catalog`,
`projection`, `detail` (fleet/http), `provisioning` (provisioning),
`read-only`, `sse-loss` and `owner` (http). Each language has a
corrupted-observation oracle-negative test that minimizes a real history while
keeping the failure identity.

`crates/dashboard/examples/fuzz_browser_smoke.rs` starts the real HTTP
listener on an ephemeral port, publishes a catalog-qualified actor frame,
process output and changing task-pressure samples, and prints the actual URL.
It is the harness for external rendered-page evidence; Rust snapshots and route
tests do not claim DOM rendering by themselves. Start it with
`cargo run -p dashboard --example fuzz_browser_smoke`, open the printed fleet URL
in a real browser, then evaluate `examples/fleet_reading_regression.js` in that
page (for example through the browser driver's evaluate operation). Use a normal
desktop viewport with a height around 800 px. The async regression reads actual
UI state while real HTTP samples advance and fails if label-first titles, node
identity, dossier/ancestor identity, scroll, selection, focus, disclosures,
filtering, history navigation or close/reopen behavior regress. Resource Timing
entries check the actual HTTP requests: overview polling never fetches a full
fleet, and only the selected stream gets detail. Run on a fresh fleet page
without a selected node. It neither mocks HTTP nor calls the render functions.

Exclusions: `demo-control` routes are delivered but deliberately not enabled;
`RemoteTelemetry`/iroh adapters and hardware folds need their own real-resource
evidence. SSE lag counts model tokio broadcast's power-of-two slot rounding;
exact wall-clock scheduling is never claimed. The browser harness covers fleet
identity and task-reading behavior; it does not claim every interactive browser
behavior or transport instrumentation.
