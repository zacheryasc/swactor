# Platform Support and Containment Matrix

Status: closes G10 as an explicit host-support boundary. Kernel containment is
not modelled by `Peering/Spec.lean` and is not claimed by the conformance
evidence.

| Host | Shell/copy dispatch | Process containment | Copy write containment | Evidence |
|---|---|---|---|---|
| Linux, `bwrap` + namespaces present | yes | PID namespace with a guardian pidfd; the supervisor can kill the namespace even if the session actor is stuck | member-account file access only | `remote_shell/linux.rs`; namespace helper tests; ignored containment lane |
| Linux, `bwrap` absent | dispatch starts, containment launch fails closed (the request errors; no uncontained fallback) | none | member-account file access only | `NativeSession::begin` error path; unit tests |
| Other Unix | yes, via `spawn_process_stream` | **none**: the child runs in the member's process tree without a namespace boundary | member-account file access only | `remote_shell.rs` `#[cfg(not(target_os = "linux"))]` branch |
| Windows | service integration only | **none** | member-account file access only | `windows_service.rs`; not a supported shell-host claim |

## Claim boundary

- The ACL/connection/stream/session model is platform-independent; the gates
  are shared on every host.
- **Kernel process containment is a Linux-only claim.** On non-Linux hosts the
  containment boundary is the member account and the OS, not Switchboard. A
  deployment that needs the Linux boundary must run Linux with the namespace
  helper.
- The Linux namespace branch is not executed by the default CI host profile;
  it is gated by the supervised VM lane that runs as root. Missing local
  coverage is a platform limit, not authorization evidence.
- File-copy destination access is deliberately *not* a containment boundary on
  any host: `copy` permits arbitrary user-file writes by design.

## Verification

- `remote_shell.rs` platform branches are compiled on the host matrix.
- The containment helper unit tests run on Linux; the supervised lane drives
  the namespace paths.
- `coverage.sh` marks `machine/server.rs` integration-only and does not claim
  non-Linux containment coverage.
