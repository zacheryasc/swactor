# SSH over swactor: local Docker integration test

## Goal

Use an ordinary host OpenSSH client to log into a local Docker container through two swactor nodes. This is a Linux integration proof, not the Windows product.

## Topology

`host ssh → ProxyCommand helper → host swactor node → container swactor node → container-local sshd`

The helper connects to the host node over local IPC. Nodes exchange SSH bytes over authenticated swactor/iroh transport. The container node bridges each session to `sshd` on container loopback. Do not publish SSH's TCP port or bypass either node. Direct local transport is sufficient; no VPS relay is required.

## Bootstrap

Provide one documented command to build/start the fixture and print the SSH command. Generate disposable node identities, SSH host keys, and a client login key; explicitly exchange node public keys and dialable endpoint hints. Restrict node admission to the fixture peers. Pin the generated SSH host key in a fixture-specific known_hosts file. No discovery service or distributed consensus is needed.

## Behavior

Support independent simultaneous sessions. Preserve arbitrary binary bytes, bidirectional backpressure, EOF/half-close, and cancellation. Keep diagnostics off the ProxyCommand stdout. Use real SSH for authentication, terminals, command status, and file transfer; do not implement an SSH protocol or custom shell. Use existing swactor engine/driver/process patterns. Run sshd in the foreground, supervised by the container node using crates/process. Normal shutdown and failures must release sessions, child processes, and fixture resources. Never terminate unrelated containers or processes.

## Acceptance

- Interactive SSH login works, including terminal resize.
- A command produces distinct stdout/stderr and a nonzero exit status, all observed correctly by the host client.
- Upload and download binary data larger than bridge buffers; compare its digest exactly. A slow consumer must backpressure without unbounded queued payloads.
- Two concurrent sessions remain independent; closing one does not close the other.
- Client EOF/disconnect releases its bridge. Killing either node fails the affected SSH session within a documented deadline. Restart permits a fresh session; session resumption is not required.
- An untrusted node cannot open a session. Wrong SSH login credentials are rejected by sshd.
- Teardown removes only fixture-owned resources, including on a failed check.

## Deliverable and limits

A small runnable application/fixture, brief run instructions, and repeatable acceptance commands. Keep it separate from Myelin. No Windows port, public deployment, automatic enrollment, embedded production keys, or relay changes in this handoff. The host IPC/ProxyCommand and node session bridge must actually be implemented; existing transport primitives alone do not satisfy this test.
