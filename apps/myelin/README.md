# Myelin

Myelin is Swactor's distributed-execution application: provision workers, launch
contextual native/Python processes, and share named blobs and streams across a
fleet. It includes local-process, Docker and Vast.ai providers, a live dashboard,
and durable worker adoption. It is not a Ray API compatibility layer.

Commands below run from the repository root. See [development and qualification](../../docs/development.md)
for repository-wide requirements.

## Local-process demo

```sh
cargo build --locked -p myelin --bins
MYELIN_DASHBOARD_PORT=9781 target/debug/myelin-orchestrator \
  --provider process --state-dir .config/myelin-process --relay-mode disabled
```

Open `http://127.0.0.1:9781/provision`, provision three workers, then open **Fleet**.
This needs neither cloud credentials nor Docker. Worker cards expose actor
rosters, actor dossiers, hardware observations and output; **Telemetry live
explorer** exposes streams, channels and decoded frames. Hardware readings are
observations, not continuous sampling of idle workers. Idle telemetry is not
worker-failure evidence. Fatal errors and actor panic locations also remain on
the launching terminal's stderr.

Use **Kill** on a worker or Shift-click cards for bulk termination. Open the
orchestrator card for **Shutdown all**; canceling a confirmation issues no
command. Provision, kill and provider-configuration endpoints return the control
owner's acknowledgement or HTTP 409 rejection, not just mailbox acceptance.

**Use Shutdown all before stopping the orchestrator when finished.** Stopping
only the orchestrator deliberately preserves workers, including paid leases.

## Contextual jobs and shared data

The control API launches native executables with an inherited process/data-plane
context. Python jobs use a native launcher that constructs the engine and runs
an `async main(ctx)` program; Python does not create the runtime or mint task
authority. The former runtime-starting Python `run()` API is not supported.
The manually stepped Python actor binding is a separate supported interface.

Build the contextual Python launcher:

```sh
cargo build --locked -p python --bin myelin-e2e-python \
  --no-default-features --features launcher
```

Submit `POST /api/control/contextual/spawn` with this shape, replacing the node
ID and paths with a provisioned worker and files available on that worker:

```json
{
  "logical_node_id": 1,
  "request_id": "example-request-1",
  "execution_id": "example-execution-1",
  "command": "/absolute/path/to/myelin-e2e-python",
  "args": ["--source-file", "/absolute/path/to/job.py"],
  "label": "example",
  "read_prefixes": ["/example"],
  "write_prefixes": ["/example"]
}
```

`job.py` defines `async def main(ctx): ...`. Alternatively, `--source-env NAME`
reads base64-encoded UTF-8 source from the named environment variable, supplied
in the request's `env` map. Native workloads use the same spawn endpoint with
their own contextual executable. The [request contract](../../crates/myelin-control-contract/src/lib.rs)
also covers environment, working directory, namespace-staged programs, event
cursors and stop requests. Match the launcher's Python shared library and
standard library to the worker host; a local interpreter need not match a cloud
image. The standard node image's Python binding alone does not install this
launcher; package a compatible launcher explicitly, or use the
[Python qualification image](node-image/Dockerfile.e2e-python).

[`ctx.data`](../../crates/bindings/python/src/context.rs) exposes namespace
lookup/rename/unlink, immutable blob reads and sealed writes, descriptors and
record streams. Grant only the needed read/write namespace prefixes. These are
data-plane permissions, not an OS sandbox for arbitrary executables.
**Stream opening is a rendezvous:** start reader and writer concurrently on the
same namespace path. Waiting for writer entry before starting its reader waits
for that missing peer.

Contextual stdout/stderr appear in **Node output** and the live explorer's
`proc.<label>.stdout` / `proc.<label>.stderr` channels. Read execution events at
`GET /api/control/contextual/{request_id}/events`. Stop with
`POST /api/control/contextual/{request_id}/stop`, a fresh `control_request_id`
and optionally `"force": true`; graceful stop and explicit force-stop are
separate operations.

## Recovery and lifecycle

Restart with the **same state directory** to adopt retained workers rather than
create replacements. Recovery republishes control and data-directory bindings,
replacing stale registry entries. A persisted `running` phase does not prove
live reconnection has completed. Do not discard/reset state to recover a fleet:
it contains ownership needed to adopt or clean up resources.

After restarting, contextual jobs additionally need exact-node discovery:

```text
GET /api/control/contextual/nodes/{node_id}?control_request_id={fresh_id}
```

This health observation reattaches live request/execution identities before
reading events or stopping those executions. Recovery reports a new event
incarnation and an explicit history gap; previously acknowledged output is not
reconstructed.

Myelin advances on commands, readiness, connection changes, completion and
explicit cancellation—not scheduled polling. Transport membership replaces
scheduled SWIM probes in this application. A silent resource can remain pending
until a concrete route/provider observation or cancellation arrives; there is no
timed retry fallback. Dependency internals may use time, but Myelin's own code
is subject to the repository's no-time policy.

## Providers and cloud operation

- **Process:** the demo above launches local worker processes and retains their
  registry for adoption. `--worker-bin PATH` selects a worker executable.
- **Docker:** use `--provider docker --image IMAGE` with Docker and a compatible
  node image; `--gpus` controls GPU access. See the
  [base image](node-image/Dockerfile.base) and [standard node image](node-image/Dockerfile).
  The base supplies CUDA runtime and SSH bootstrap; frameworks belong in
  workload-specific images.
- **Vast.ai:** requires an API key (`VAST_API_KEY`), an account-registered SSH
  identity (`MYELIN_VASTAI_SSH_IDENTITY`), a compatible image/bootstrap command,
  the dashboard HTTP server, and public HTTPS callbacks. The bootstrap command
  can be configured with `MYELIN_VASTAI_BOOTSTRAP_COMMAND` or
  `--vastai-bootstrap-command`; use `--image` for the chosen image.

For Vast.ai, configure `MYELIN_VASTAI_WEBHOOK_URL` as the full HTTPS URL for
`/api/providers/vastai/webhook`, and `MYELIN_VASTAI_WEBHOOK_EVENTS` as
comma-separated official notification keys. Supply
`MYELIN_VASTAI_WEBHOOK_SECRET` and `MYELIN_VASTAI_WEBHOOK_USER_ID` for an existing
registration, or `MYELIN_VASTAI_WEBHOOK_REGISTER=true` to register using the
configured API key. HTTPS ingress must also serve
`/api/providers/vastai/ssh-ready`.

**Expose only those two authenticated callback routes publicly. Keep the
unauthenticated dashboard/control API on loopback.** Do not publish credentials,
SSH private keys or the state directory. Preserve durable webhook state:
registration identity, accepted event IDs, readiness credentials and lease
ownership survive restart. Notifications invalidate snapshots; they do not
assert that a node is ready, and there is no timed polling fallback.

Official event keys include `client:instance_created`, `client:instance_started`,
`client:instance_stopped`, `client:instance_deleted`, `client:instance_online`,
`client:instance_offline` and `client:error_msgs`; see the
[Vast.ai webhook reference](https://docs.vast.ai/guides/reference/notification-webhooks).
After configuring the requirements above:

```sh
MYELIN_DASHBOARD_PORT=9782 target/debug/myelin-orchestrator \
  --provider vastai --state-dir .config/myelin-vastai \
  --vastai-disk-gb 10 --vastai-max-dph-total 0.20 --relay-mode default
```

Open `http://127.0.0.1:9782/provision`. **Search without leasing** is read-only;
filter/sort offers, select exact IDs and confirm provisioning. Returned hourly
prices are checked against the requested search cap. Before creation, the exact
ask is queried by `ask_contract_id` and checked against constraints; grouped
search results are not proof that an ask vanished, and another ask is never
silently substituted.

**Acquisition costs money.** Choose a bounded fleet, monitor readiness, and
explicitly destroy workers to release their contracts. An offer rejected before
a create request owns no lease; an ambiguous create outcome remains durably
owned until authoritative cleanup resolves it. A network error is not proof
that no paid resource exists. Stopping the orchestrator alone does not release
contracts. Keep registration/state while adopting; remove temporary webhooks
and ingress only after all owned contracts are gone.

The [qualification plan](../../docs/specs/drafts/VASTAI_E2E_FUZZ_PLAN.md) records
historical evidence and remaining acceptance gates. A launcher build, local
demo or this command is not evidence of current paid qualification, nor does it
authorize immutable image publication, warm qualification or paid campaigns.
Those require fresh, ordered, identity-matching evidence and their safety gates.

## Model staging and readiness limits

The repository contains [GGUF shard materialization](src/staging/gguf_shard.rs),
cache validation and a [tinygrad pipeline-stage helper](node-image/tinygrad_worker.py).
Shard plans identify stage-specific tensors and coalesced byte ranges; remote
range fetching requires a Hugging Face GGUF source, not a local path. The helper
loads assigned layer ranges and passes activations between non-final stages;
its tokenizer path currently requires embedded GGUF tokenizer data.

These are model-execution building blocks, **not an automatic training service
or a ready-to-use inference deployment from the provisioning page**. The current
orchestrator provisions agent-only workers (`MYELIN_AGENT_ONLY=1`); those do not
launch the legacy tinygrad child. The standard image ships the worker and Python
binding, not tinygrad or a vLLM backend. Model CLI options and archived design
specifications do not establish an active end-to-end model workflow.

Worker runtime readiness means the worker has joined with the required routing
and deployment identity; it is not evidence of loaded weights, available device
memory, connected model edges or successful inference. Stage readiness requires
its separate worker/weight/edge prerequisites. Do not describe full distributed
model training, generic model compatibility, or the planned vLLM backend as
implemented or qualified.

## Deployment bundles

`--deployment-bundle PATH` can install a current worker into an existing image
without rebuilding/publishing that image. A bundle is a plain tar containing
`deployment.json` and `payload.tar`; the latter is a **gzip-compressed** tar with
executable `bin/myelin-worker`. Optional payload roots are `python/` and
`support/`. Directory entries must be explicit: archive `bin/` with its contents,
not only `bin/myelin-worker`.

From a built worker, assemble a minimal bundle (Python 3.11+ for `file_digest`):

```sh
mkdir -p target/myelin-bundle/stage/bin
cp target/debug/myelin-worker target/myelin-bundle/stage/bin/
tar -czf target/myelin-bundle/payload.tar -C target/myelin-bundle/stage bin
python3 - <<'PY'
import hashlib, json, pathlib, uuid
root = pathlib.Path("target/myelin-bundle")
def digest(path):
    with path.open("rb") as source:
        return "sha256:" + hashlib.file_digest(source, "sha256").hexdigest()
(root / "deployment.json").write_text(json.dumps({
    "artifact_digest": digest(root / "payload.tar"),
    "executable_digest": digest(root / "stage/bin/myelin-worker"),
    "deployment_generation": uuid.uuid4().hex,
}))
PY
tar -cf target/myelin-bundle/deployment.tar -C target/myelin-bundle deployment.json payload.tar
```

The descriptor hashes the compressed payload and worker bytes and supplies a
unique deployment generation. Descriptor comparison uses semantic JSON equality.
Attestations are injected only when the validated worker is activated, not into
container init or SSH processes; the generation fence rejects unsupervised
processes carrying worker identity. The worker architecture and required glibc
must match the image. A valid bundle attests deployment identity, not workload
correctness or qualification.
