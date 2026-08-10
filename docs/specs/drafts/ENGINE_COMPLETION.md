# Engine specification — remaining work

Repository HEAD: `f8fc594b95871813a890b5d60f60dee505ef93bc`

Related specification: [`ENGINE_SPEC.md`](./ENGINE_SPEC.md)

Status: remediation required before the engine specification is complete

## 1. Purpose

This document replaces the previous completion plan. It records only the remaining work discovered by reviewing the implementation against `ENGINE_SPEC.md`.

The standalone engine, owned Tokio backend, stepping backend, primary Iroh handle migration, and primary Myelin runtime migration already exist. The work below closes the remaining ownership, enforcement, integration, portability, and verification gaps.

## 2. Scope decision: VastAI is excluded

The VastAI provider adapter is explicitly outside `ENGINE_SPEC.md`. Its private Tokio runtimes, manually driven swactor runtimes, blocking facades, polling threads, and provider lifecycle require a separate redesign rather than incremental engine migration.

Required documentation changes:

- Add provider adapters, explicitly including VastAI, to `ENGINE_SPEC.md`'s out-of-scope section.
- Remove VastAI from the engine completion criteria.
- Track the VastAI redesign independently.
- Do not use VastAI as justification for retaining legacy runtime APIs in engine-owned Iroh or Myelin paths.

The enforcement rules below may give the VastAI module one narrow, explicit exemption until that redesign occurs. The exemption must not cover the rest of Myelin.

## 3. Mechanical enforcement boundary

The old runtime model must fail during development rather than relying on review.

### 3.1 Disallowed operations

Use Clippy's `disallowed-methods` policy and deny it for `iroh-driver` and in-scope Myelin code. Disallow direct use of:

```text
tokio::runtime::Handle::try_current
tokio::runtime::Builder::new_current_thread
tokio::runtime::Builder::new_multi_thread
tokio::runtime::Runtime::block_on

tokio::spawn
tokio::task::spawn
tokio::task::spawn_blocking

tokio::time::sleep
tokio::time::interval
tokio::time::timeout

swactor::runtime::Runtime::tick
swactor::runtime::Runtime::try_tick
swactor::runtime::Runtime::has_work
```

Policy requirements:

- `swactor-engine`'s Tokio backend receives the narrow allowances it needs to implement the engine.
- The excluded VastAI module receives a narrow temporary allowance.
- Other allowances require an explicit architectural reason; convenience is insufficient.
- CI runs Clippy with this policy as an error.

This policy forbids runtime ownership, direct scheduling, direct engine-time bypass, and manual core driving while still permitting substrate-native Tokio I/O objects inside engine-hosted work.

### 3.2 Dependency boundary

Remove Tokio as a normal dependency from `iroh-driver` once direct Tokio scheduling, time, channels, and extension-trait usage have been replaced. Tokio may remain a dev-dependency for native transport tests.

Do not remove Tokio wholesale from Myelin yet. Myelin still uses allowed substrate-native Tokio I/O types; the disallowed-method policy provides the more precise boundary there.

## 4. Engine ownership and core-driving repair

### 4.1 Break backend ownership cycles

`Engine` is the strong owner of its backend. `EngineHandle` and recurring time handles must not keep the backend/runtime alive by themselves.

Required outcome:

- `EngineHandle` retains a weak backend reference.
- Recurring timer state retains a weak backend reference.
- Engine-handle operations upgrade only while submitting work or creating an engine primitive.
- Engine-hosted work may capture an `EngineHandle` without creating a backend → task → backend ownership cycle.
- Dropping the engine and external handles releases the backend, runtime, core driver, and backend-owned threads.

Behavior after using a handle beyond the engine's lifetime remains outside the engine specification. The implementation may report a closed engine through the smallest practical API rather than retaining the backend indefinitely.

### 4.2 Remove the backend reference from core driving

The core driver must be one allocated task with no backend reference and no allocation per scheduling turn.

Internal implementation shape:

```rust
impl Future for CoreDriver {
    type Output = ();

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        self.runtime.try_tick();
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
```

This is an internal executor mechanism. The architectural description remains:

```text
try_tick
→ return to the scheduler
→ repeat
```

Remove from the backend contract:

```text
BoxYield
ExecutionBackend::yield_now
```

Required outcome:

- No boxed yield future is allocated per core turn.
- No backend trait dispatch is required per core turn.
- The core driver does not retain the backend.
- The Tokio and stepping backends both continue satisfying their behavioral contracts.

## 5. Force integrations through the engine API

### 5.1 Engine time

Replace direct integration calls as follows:

| Direct operation | Engine operation |
|---|---|
| `tokio::time::sleep` | `EngineHandle::timer` |
| `tokio::time::interval` | `EngineHandle::interval` |
| `tokio::time::timeout` | engine-derived timeout |
| `std::time::Instant::now` for engine-hosted protocol work | `EngineHandle::now` |

Add a small timeout helper derived from an engine timer and a supplied future. Timeout is not a new backend primitive.

Expose the minimum conversion from `EngineInstant` needed by existing core protocol messages that carry `std::time::Instant`. A deterministic engine must retain the ability to supply synthetic monotonic time through the same path.

### 5.2 Blocking work with results

Replace direct `tokio::task::spawn_blocking` with `EngineHandle::spawn_blocking`.

Where the caller needs the result, use an integration-owned one-shot channel:

```text
engine blocking work
→ compute result
→ send through one-shot
→ engine-hosted async work awaits result
```

Do not add universal task-result, join, or supervision semantics to the engine contract.

### 5.3 Iroh scheduling and time

All Iroh accepts, reads, dials, writes, retry delays, backoffs, and timeouts must use engine operations for scheduling and time.

Iroh must declare every capability it actually requires before endpoint creation. Its capability check must match its implementation; no direct Tokio operation may provide an undeclared capability behind the engine boundary.

Substrate-native Iroh endpoint, connection, stream, and buffer values may remain inside engine-hosted work.

### 5.4 Iroh actor adapters

Ingress, egress, and datastream adapters remain integration-owned, but their long-lived progression must be engine-hosted rather than application-pumped.

Required outcome:

- Iroh installs its ingress/outbox adapter work through `EngineHandle`.
- Public manual pump operations are removed or made unavailable to applications.
- The resulting compile failures identify every remaining application-owned pump call.
- Actor addresses, codecs, queues, and delivery guarantees remain outside the generic engine API.

### 5.5 Myelin supporting work

Migrate in-scope Myelin supporting work to engine operations:

- Hardware and arena sampler intervals.
- Blocking sampler calls.
- Protocol clock reads.
- Debug-listener child work.
- Iroh ingress, egress, and datastream progression.
- Dashboard HTTP serving.

The dashboard startup boundary must accept an engine handle rather than a raw Tokio runtime handle. It must not construct a second Tokio runtime.

Application orchestration may configure components, consume reports, and own domain queues. It must not remain the scheduler periodically advancing Iroh/core integration work.

## 6. Native binding and portability scope

Keep the implementation simple and honest:

- The current `ExecutionBackend` SPI is the native, sendable Rust binding.
- Its `Send + Sync` task model is not claimed to be the Rust/WASM-local binding.
- The stepping backend proves executor and time independence on native Rust; it does not prove support for non-`Send` browser futures.
- A separate local-task binding may be introduced when a real WASM implementation exists.
- Do not introduce conditional trait hierarchies, associated-future abstractions, or target-specific generic complexity before that implementation exists.

Update `ENGINE_SPEC.md` and crate documentation so the language-neutral contract remains portable while the implemented Rust SPI is accurately scoped.

## 7. Behavioral verification

No performance thresholds are required.

Add or retain behavior proving:

1. The backend is released after the owning engine and external handles are dropped.
2. Core driving still progresses and remains non-reentrant after removing the yield SPI.
3. Tokio and stepping backends retain their current engine contracts.
4. Direct runtime ownership, scheduling, time, and manual core-driving operations fail the Clippy policy outside allowed modules.
5. Iroh rejects insufficient capabilities before endpoint creation.
6. Iroh retry, timeout, and recurring work use engine time.
7. Datastream and long-lived Iroh transport tests schedule their work through `EngineHandle`, not an ambient `#[tokio::test]` runtime.
8. Primary Myelin orchestration and worker composition run without public Iroh pump methods, raw runtime handles, or a second dashboard runtime.

Tests must remain behavioral. Do not test source text, internal poll counts, thread counts, or throughput.

## 8. Sequential work phases

Each phase is sized for one focused implementation session by a code agent with a large context window.

### Phase 1 — Engine correctness and enforcement

- Exclude VastAI in the specifications.
- Add and enforce the disallowed-method policy.
- Break backend ownership cycles.
- Replace the boxed-yield core driver.
- Scope the current Rust backend SPI honestly.
- Add backend-release and revised core-driving behavior coverage.

Completion boundary: engine ownership is correct, bypass APIs fail mechanically, and native plus stepping contracts are green.

### Phase 2 — Iroh and Myelin API cutover

- Replace Iroh direct scheduling, time, retry, and timeout operations.
- Align Iroh capability declaration with actual requirements.
- Host Iroh actor/datastream adapter progression through the engine.
- Remove public application pump operations.
- Migrate Myelin samplers, blocking work, protocol time, debug work, and dashboard serving.
- Remove newly obsolete Tokio dependencies and raw-handle APIs where possible.

Completion boundary: in-scope Iroh and Myelin progression is engine-owned, with no forbidden methods outside explicit exemptions.

### Phase 3 — Integration verification and clean cutover

- Run native, stepping, Iroh, Myelin, and all-feature behavioral suites.
- Exercise long-lived datastream work through the engine-owned path.
- Verify capability rejection occurs before partial startup.
- Remove obsolete compatibility paths, comments, and documentation.
- Ensure the Clippy enforcement gate is green.
- Re-evaluate `ENGINE_SPEC.md` against this document and mark it implemented only when every in-scope requirement is satisfied.

Completion boundary: one supported engine-owned composition remains, VastAI is explicitly out of scope, and the specification's implementation status matches the code.

## 9. Completion checklist

- [ ] VastAI is explicitly excluded from `ENGINE_SPEC.md` and this completion scope.
- [ ] Disallowed direct runtime/scheduling/time/core-driving methods fail CI outside approved modules.
- [ ] Engine handles and intervals do not strongly own the backend.
- [ ] Dropping an engine releases its backend and owned runtime.
- [ ] Core driving has no backend reference or per-turn boxed yield.
- [ ] Iroh uses engine scheduling and engine time for all in-scope work.
- [ ] Iroh capability requirements match its actual operations.
- [ ] Iroh adapter progression is engine-hosted rather than application-pumped.
- [ ] Myelin samplers, protocol time, debug work, and dashboard serving use the engine boundary.
- [ ] Myelin owns no second in-scope Tokio runtime and passes no raw Tokio handle to supporting components.
- [ ] The native Rust SPI is documented as native/sendable rather than a WASM-local binding.
- [ ] Engine, stepping, Iroh, Myelin, all-feature, and enforcement checks pass.
- [ ] Obsolete APIs and dual-ownership documentation are removed.
- [ ] `ENGINE_SPEC.md` implementation status reflects the completed in-scope code.
