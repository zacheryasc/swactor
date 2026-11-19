# Telemetry component IR

Typed behavioral programs for the opaque-frame pipeline. The executor calls the
real endpoint, consumer/store, and wire/record code; each language's model
states its own expected ids, positions, queues, drops, snapshots and gaps.

## Commands

```sh
cargo test --locked -p telemetry --test fuzz_ir -- --nocapture
```

Controls:

| Variable | Meaning |
|---|---|
| `TELEMETRY_FUZZ_SEED` | generator seed (default `0x7e1e2026`) |
| `TELEMETRY_FUZZ_CASES` | programs **per language** (default 6, max 128) |
| `TELEMETRY_FUZZ_REPLAY` | replay exactly this saved case JSON |
| `TELEMETRY_FUZZ_CORPUS_DIR` | save each case and its observation under a fresh run directory |
| `TELEMETRY_FUZZ_ARTIFACT_DIR` | root for original/minimal failure evidence (default under the temp dir) |

Replay consumes the stored program; it never regenerates from the seed.
Failures retain original JSON, failure evidence, the reduced program, and the
reduced replay outcome. Reduction keeps the semantic invariant and rejects
invalid or differently-failing candidates.

## Languages

| Language | Real surface | Model |
|---|---|---|
| `catalog` | `TelemetryEndpoint`/`TelemetryProducer` registration, mux, tick, counters | channel ids/names/content, bounded queue, stream-wide assigned/drained/bitbucketed counters |
| `subscription` | `TelemetryEndpoint` subscribe/retained subscribe/drain/drop/tick | filtered creation snapshot, broadcast live queue per subscriber, per-subscriber drops, retained frame suffix and byte cap |
| `ingest` | `ingest::Consumer`, `store::Store` | first-insert map keyed by `(node, life, position)`, out-of-order arrival, interior gaps |
| `wire` | `wire::encode_delivery`/`decode_delivery`, `encode_record`/`decode_record_value` | independent envelope layout, truncation/trailing/invalid-length/UTF-8 outcomes, record round trip and opaque preservation |

The stable corpus includes registration conflict/reuse, mux rejection, filtered
snapshot vs live broadcast, slow/fast subscribers, retained replay and byte
limits, duplicate insertion, cross-lifetime identity, huge interior gaps, and
every envelope rejection class.

## Invariant coverage

| Spec invariant | Evidence |
|---|---|
| `telemetry.catalog` | `catalog.registration`/`.catalog`, `subscription.registration` (identical registration publishes no new declaration; conflicts do not mutate) |
| `telemetry.position` | `catalog.position`, `subscription.position`/`.retention` counters; only drained accepted frames advance positions |
| `telemetry.payload` | `subscription.payload` on delivered/retained bytes |
| `telemetry.snapshot-filter` | `subscription.snapshot-filter` |
| `telemetry.live-fanout` | `subscription.live-fanout` (future channel declarations/frames reach non-matching subscribers) |
| `telemetry.slow-subscriber` | `subscription.slow-subscriber` (tick totals, drop counters, subscriber snapshots) |
| `telemetry.no-subscriber` | `catalog` ticks and `subscription` counters (`bitbucketed`) |
| `telemetry.retention` | `subscription.retention` + retained drain sequences; original positions survive eviction and oversize frames are not renumbered |
| `telemetry.first-insert` | `ingest.first-insert` |
| `telemetry.identity` | `ingest.identity` (two lives of one node, equal positions in different streams) |
| `telemetry.gaps` | `ingest.gaps` including positions near `2^44` |
| `telemetry.wire` | `wire.truncation`/`.trailing`/`.invalid-length`/`.utf8` |
| `telemetry.record-boundary` | `wire.record`/`.record-boundary` (reserved MessagePack tag fails without changing the opaque envelope) |

Each language also has a corrupted-observation oracle-negative test that
replays a real history, mutates one recorded result, and minimizes the failing
program while preserving the prerequisite frames/ticks.

## Limits and exclusions

- No public `end_stream` operation is invented; `StreamEnded` is not generated.
- The existing UDP `t_telemetry_realio` tests remain the real-I/O evidence for
  datagram envelope preservation. This IR makes no reliable-delivery or QUIC
  claim.
- Recording is single-threaded; submission races are not modeled. No actor FIFO
  or wall-clock submission order is asserted.
- Payload sizes and operation counts are bounded by the case schema.
