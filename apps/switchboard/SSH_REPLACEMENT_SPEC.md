# Switchboard as `ssh`, `scp`, and `sftp`

Status: approved for implementation. Shape agreed 2026-12-11.

Related: [`SWITCHBOARD_SPEC.md`](SWITCHBOARD_SPEC.md),
[`DISTRIBUTED_PEERING_SPEC.md`](DISTRIBUTED_PEERING_SPEC.md),
[`SWACTOR_SSH_DOCKER_TEST.md`](../../docs/specs/drafts/SWACTOR_SSH_DOCKER_TEST.md).

## 1. Product shape

Switchboard ships the executable invoked as `ssh`, `scp`, or `sftp`. One
binary, role dispatch by `argv[0]`. It handles what it can natively and
delegates the rest to a real OpenSSH program. Delegation prefers the OS OpenSSH
client; a bundled client is the last resort.

`~/.ssh` is untouched: no import, no rewrite, no new required file. The OS
client reads the same config, keys, known hosts, and agent. The native path
reads the same config for routing and native behavior.

### 1.1 Ladder

| Tier | Condition | Executor |
|---|---|---|
| 1 Native | Enrolled; every required capability native | Switchboard peer protocol |
| 2 OpenSSH over Switchboard | Enrolled; some capability non-native; bridge usable | OpenSSH client → switchboard stream → peer `sshd -i` |
| 3 OpenSSH direct | Not enrolled, explicit transport, non-default port, account the bridge cannot serve, or bridge unavailable | OpenSSH client, normal network |
| — Hard failure | Remote denial, host-key mismatch, failure after a tier selected | Exit 255, no fallback |

Tier 3 is forbidden for a key-shaped destination, and for any enrolled
destination when `SWITCHBOARD_SSH_NO_DIRECT=1`.

```mermaid
flowchart TD
  A["ssh"] --> B["switchboard"]
  B --> C["config + capability scan"]
  C --> D{"enrolled?"}
  D -->|no| P["tier 3"]
  D -->|yes| E{"all native?"}
  E -->|yes| N["tier 1"]
  E -->|no| F{"bridge usable?"}
  F -->|yes| S["tier 2"]
  F -->|no| H{"strict?"}
  H -->|yes| X["255"]
  H -->|no| P
```

### 1.2 Goals

1. Existing `ssh`, `scp`, `sftp`, `~/.ssh`, and scripts keep working.
2. Switchboard parses `ssh_config` for routing, effective host values, and
   native forwarding, so existing `Host` blocks activate Switchboard behavior.
3. `-L`, `-R`, `-D`, and `-W` are native over the iroh connection; NAT punching
   is inherited, so no public `sshd` or listening port is required.
4. Enrolled destinations never silently escape to direct SSH. Explicit
   transport is honored silently; other direct cases warn unless strict.
5. Coverage is a map: native implementation or delegation reason, shared by
   planning and tests.

Non-goals: replacing PAM/accounts, exposing authority beyond `shell`,
reimplementing SCP/SFTP for compatibility.

### 1.3 Invariants

1. One invocation, one executor. Never mix native forwarding with OpenSSH agent
   forwarding in one session.
2. Remote denial never falls back.
3. A failure after tier selection is reported, not retried on another tier.
4. `~/.ssh` is never rewritten.
5. The registry is data; adding coverage is a row plus tests.
6. Delegated calls preserve stdio, environment, and exit status; no banner.

## 2. Resolution

```rust
pub enum Role { Ssh, Scp, Sftp }
pub enum Tier { Native, Bridged, Direct }
pub enum Target { Name(String), Key(PublicKey) }

pub struct Plan {
    pub role: Role,
    pub tier: Tier,
    pub argv: Vec<OsString>,       // exact original
    pub target: Option<Target>,
    pub host: EffectiveHost,
    pub required: BTreeSet<CapabilityId>,
}
```

```text
plan(role, argv):
  parsed = argv.parse(role, argv)
  if parsed.local_only:            // -G, -Q, -V, -h
      return Direct
  host = ssh_config.load(env).effective(parsed.destination)
  target = lookup(host, parsed.destination)
  required = registry.scan(role, parsed, host)

  if target == None:
      return Direct
  if target is Key and daemon_down():
      return Error::KeyNeedsDaemon
  if daemon_down():
      return direct_or_error(target, strict)

  if target is Key and (host.proxy or (host.port != None and host.port != 22)):
      return Error::UnsupportedTransportForKey
  if (host.port != None and host.port != 22) or host.proxy:
      return direct_or_error(target, strict)

  if required.all(native):
      return Native

  d = describe(target)
  if d.bridge_usable and (host.user == None or d.accounts.contains(host.user)):
      return Bridged
  if target is Key:
      return Error::BridgeUnavailableForKey
  return direct_or_error(target, strict)
```

`execute` replaces the process for delegated tiers. The proxy child opens the
bridge when SSH first speaks; any failure there is hard. No code path returns
from delegated to retry.

### 2.1 Preflight

| Result | Tier 2? | Meaning |
|---|---|---|
| `Describe.bridge` supported | yes | Peer advertises a bridge |
| Peer predates `Describe` | no | Tier 3 warning |
| Bridge disabled | no | Tier 3 warning |
| No `sshd` | no | Tier 3 warning |
| User not in `Describe.accounts` | no | Tier 3 warning |
| Peer unreachable | no | Tier 3 warning |
| ACL denial | n/a | Hard failure at bridge open |
| `Describe` protocol error | no | Tier 3 warning |

For a key-shaped destination, every `no` is a hard failure. A bracketed
destination that fails key parsing is an error, never a hostname.

### 2.2 Examples

| Invocation | State | Plan |
|---|---|---|
| `ssh laptop` | enrolled, bridge ready | native |
| `ssh laptop make test` | enrolled, bridge ready | native |
| `ssh -L 8080:db:5432 laptop` | enrolled, bridge ready | native |
| `ssh -A laptop` | enrolled, bridge ready | OpenSSH over Switchboard |
| `ssh -A laptop` | enrolled, no bridge | OpenSSH direct, warning |
| `ssh -i key laptop` | enrolled | native; identity ignored |
| `ssh -p 2222 laptop` | enrolled | OpenSSH direct, warning |
| `ssh -J bastion laptop` | enrolled | OpenSSH direct |
| `ssh git@github.com` | not enrolled | OpenSSH direct |
| `ssh <key>` | daemon down | hard failure |

## 3. Capability map

```rust
pub struct Capability {
    pub id: CapabilityId,
    pub surfaces: &'static [Surface],
    pub native: NativeImpl,
    pub phase: Phase,
    pub notes: &'static str,
}
pub enum NativeImpl { Shell, Forward, ForwardReverse, Copy, None }
pub enum Phase { One, Two, Three, Four, Never }
```

Unknown or unparsed forms add `delegate.unknown`, which is never native. A
phase later than the running build is non-native in that build. Denial is not a
capability.

### 3.1 Destination and identity

| ID | Surface | Native | Phase | Note |
|---|---|---|---|---|
| A1 | `ssh target` | `Shell.Open` | 1 | Interactive |
| A2 | Pinned name | resolve | 1 | `names.json` |
| A3 | Node key | resolve | 1 | Never tier 3 |
| A4 | Config alias to enrolled host | config | 1 | `Host`/`HostName` |
| A5 | `-l` = native account | `Shell.Open` | 1 | No account switch |
| A6 | Other `User` | none | — | Tier 2 if bridge allows, else 3 |
| A7 | `-i`, `IdentityFile`, certs, agent keys | ignored | 1 | Device identity; keys unread |
| A8 | Host-key directives | ignored | 1 | Native trust is the pinned node key |
| A9 | `ProxyJump`, `ProxyCommand` | none | — | Tier 3 |
| A10 | Config proxy invoking Switchboard | none | — | Recursion error |
| A11 | `-p`/`Port` other than 22 | none | — | Tier 3 |
| A12 | Password/kbd-interactive auth | none | — | Tier 3; bridge accepts keys only |
| A13 | `RequestTTY`, `RemoteCommand` | `Shell.Open` | 1 | |
| A14 | `-F` alternate config | config | 1 | Parsed |

### 3.2 Session

| ID | Surface | Native | Phase | Note |
|---|---|---|---|---|
| B1 | Login shell | `Shell.Open` | 1 | PTY auto |
| B2 | Remote command | `Shell.Open` | 1 | Shell `-c`; join with spaces |
| B3 | `-t`, `-T` | `Shell.Open` | 1 | Force/never |
| B4 | Binary stdio | `Shell.Open` | 1 | Separate streams |
| B5 | Exit/signal | `Shell.Open` | 1 | Match OpenSSH where observable |
| B6 | Resize, Ctrl-C | `Shell.Open` | 1 | PTY control |
| B7 | `LANG`, `LC_*`, `TERM`, `TZ` | env | 1 | Allowlist |
| B8 | `SendEnv`, `SetEnv` | env | 1 | B7 plus explicitly requested `GIT_PROTOCOL` for Git negotiation. Unlisted vars delegate. |
| B9 | `ConnectionAttempts`, `ConnectTimeout` | dial | 1 | |
| B10 | `ServerAliveInterval` | keepalive | 2 | |
| B11 | `BatchMode` | no prompt | 1 | |
| B12 | `-C` | no-op | 1 | QUIC compression |
| B13 | `-4`, `-6` | dial/listen | 1 | |
| B14 | `-e`, `-m`, `-s`, unknown `-o` | none | — | Delegate |
| B15 | `-f` | planned | 4 | Delegate until then |
| B16 | `LogLevel` | shim log | 2 | |

### 3.3 Forwarding

| ID | Surface | Native | Phase | Note |
|---|---|---|---|---|
| C1 | `-L` TCP | `Forward.Open` | 2 | Peer dials |
| C2 | `-L` local Unix | `Forward.Open` | 2 | POSIX |
| C3 | `-L` target Unix | `Forward.Open` | 2 | POSIX |
| C4 | `-R` | `Forward.OpenReverse` | 2 | Peer listens |
| C5 | `-D` SOCKS5 | `Forward.Open` | 2 | No-auth, CONNECT |
| C6 | `-W` | `Forward.Open` stdio | 2 | |
| C7 | Config forwards | same | 2 | |
| C8 | `-A` | none | — | Bridge only |
| C9 | `-X`, `-Y` | none | — | Bridge only |
| C10 | `GatewayPorts`, wildcard binds | none | — | Bridge/direct |
| C11 | `-N` with forwards | `Forward.Open` | 2 | No session |
| C12 | `ExitOnForwardFailure` | bind first | 2 | |
| C13 | `ClearAllForwardings` | no forwards | 2 | |
| C14 | `-o Tunnel`, `-w` | none | — | Delegate |
| C15 | `LocalCommand` | none | — | Delegate |

### 3.4 Transfer

| ID | Surface | Native | Phase | Note |
|---|---|---|---|---|
| D1 | `scp` upload/download | `Copy.Open` | 4 | Delegated until then |
| D2 | `scp -r`, `-p`, `-l`, `-C` | `Copy.Open` | 4 | Real scp first |
| D3 | `scp -S <other>` | none | — | Tier 3 |
| D4 | `sftp` | `Copy.Open` | 4 | Delegated until then |
| D5 | `sftp -b`, `-r`, `-P`, `-i` | `Copy.Open` | 4 | |
| D6 | `sftp -S` | none | — | Tier 3 |
| D7 | Local-to-local | n/a | — | Tier 3 |
| D8 | Native copy | `Copy.Open` | 4 | Only without `sshd` |

### 3.5 Config and client state

| ID | Surface | Native | Delegated | Note |
|---|---|---|---|---|
| E1 | `Host`, `HostName`, `Include`, `!` | routing | OpenSSH | First match wins |
| E2 | `Match`, `CanonicalizeHostname` | `ssh -G` oracle | OpenSSH | Never partial emulation |
| E3 | `Port` non-22 | tier 3 | OpenSSH | Bridge has no port |
| E4 | `ProxyJump`, `ProxyCommand` | tier 3 | OpenSSH | Caller transport |
| E5 | Config forwards | native | OpenSSH | Same frames |
| E6 | `RequestTTY`, `RemoteCommand`, env | native | OpenSSH | |
| E7 | Timeouts, keepalive | native | OpenSSH | |
| E8 | Host-key directives | n/a | OpenSSH | Pinned node key |
| E9 | Agent/X11 forwarding | force delegate | OpenSSH | Bridge only |
| E10 | Control master | force delegate | OpenSSH | |
| E11 | Unknown directive | `delegate.unknown` | OpenSSH | Never dropped |
| E12 | `-M`, `-S`, `-O` | force delegate | OpenSSH | |
| E13 | `-G`, `-Q`, `-V`, `-h` | never native | OpenSSH | Local-only; bypass planning |
| E14 | `-v`, `-q`, `-E` | shim log | passthrough | |
| E15 | Non-default `User` | tier 2/3 | OpenSSH | Native cannot switch |

### 3.6 Failure

| Situation | Behavior | Exit |
|---|---|---|
| ACL denies peer | hard failure | 255 |
| Bridge host key mismatch | hard failure | 255 |
| Bridge rejects key | hard failure | 255 |
| SSH auth fails at tier 2 | hard failure | OpenSSH |
| Peer unreachable | tier 3 warning, unless strict | OpenSSH |
| Daemon down | tier 3 warning, unless strict; key-shaped refuses | OpenSSH |
| Bridge version unsupported | tier 3 warning, unless strict | OpenSSH |
| No `sshd` | tier 3 warning, unless strict | OpenSSH |
| Remote nonzero | pass through | remote |
| Missing OpenSSH binary | hard failure | 255 |
| Recursion | hard failure | 255 |
| Strict + tier 3 | hard failure | 255 |

## 4. `ssh_config`

```rust
pub struct EffectiveHost {
    pub alias: String,
    pub hostname: String,
    pub user: Option<String>,
    pub port: Option<u16>,
    pub identity_files: Vec<PathBuf>,
    pub proxy_jump: Option<String>,
    pub proxy_command: Option<String>,
    pub local_forwards: Vec<ForwardSpec>,
    pub remote_forwards: Vec<ForwardSpec>,
    pub dynamic_forwards: Vec<BindSpec>,
    pub request_tty: TtyMode,
    pub remote_command: Option<String>,
    pub send_env: Vec<String>,
    pub set_env: Vec<(String, String)>,
    pub server_alive: Option<Duration>,
    pub connect_timeout: Option<Duration>,
    pub known_hosts_files: Vec<PathBuf>,
    pub strict_host_key: Option<String>,
    pub source: ConfigSource,       // Parsed | Oracle | Mixed
}
```

| Rule | Semantics |
|---|---|
| Precedence | CLI, then first obtained config value, then defaults |
| Host | First matching block wins; later blocks do not override set values |
| Include | Recursive, insertion-ordered, depth-limited, cycle-detected |
| Match | Any `Match` → whole resolution via `ssh -G` |
| Tokens | `%h %n %p %r %u %d %%` native; others → oracle |
| Unknown directive | `delegate.unknown` |
| Cache | Path, mtime, size, CLI overrides; process lifetime |

Oracle:

```text
<delegated ssh> -G -F <config> [CLI -o options] <destination>
```

If the oracle fails, the shim fails. `Match exec` runs exactly as OpenSSH runs
it. No generated config, no user-file rewrite, no guessing.

## 5. Native session

```rust
pub struct Describe {
    pub version: u16,
    pub features: FeatureSet,
    pub bridge: Option<BridgeInfo>,
    pub accounts: Vec<String>,
}
pub struct BridgeInfo { pub version: u16, pub sshd_version: String, pub accounts: Vec<String> }

pub struct ShellOpen {
    pub target: TargetRef,
    pub command: Option<Vec<String>>,
    pub pty: PtyMode,             // Auto | Force | Never
    pub env: Vec<(String, String)>,
    pub cwd: Option<String>,
}
pub struct ShellExit { pub status: i32, pub signal: Option<i32> }
```

Command is joined with one ASCII space, no added quoting, and run through the
account shell with `-c`/`/C`. Interactive starts the login shell. PTY auto
requires all three stdio streams to be terminals. Only explicit env entries are
set. Exit is `status` or `128 + signal`. Cancellation signals the child group
and reaps it.

Native copy is not a native-session capability; `Copy.Open` (D8) is closed as a
no-go for this release (§8, §10).

## 6. Forwarding over iroh

```rust
pub struct ForwardOpen {
    pub id: u64,
    pub direction: Direction,     // Local | Remote | Stdio
    pub listener: Listener,       // Tcp | Unix | None
    pub dial: Dial,               // Tcp | Unix
    pub family: Family,           // Any | V4 | V6
}
pub struct ForwardReady { pub id: u64, pub bound: Option<SocketAddr> }
pub struct ForwardAccept { pub id: u64, pub stream_id: u64 }
```

```mermaid
sequenceDiagram
  participant A as app
  participant S as switchboard
  participant D as peer
  participant T as target
  A->>S: connect 127.0.0.1:8080
  S->>D: Forward.Open dial db:5432
  D->>T: dial
  D-->>S: Ready
  loop bytes
    A->>S: data
    S->>D: data
    D->>T: data
  end
```

Remote forwarding: the client requests `direction: Remote`; the peer binds,
replies `ForwardReady`, and for each accepted connection sends `ForwardAccept`;
the client dials and splices.

Bind before success. `ForwardReady.bound` reports port 0 allocation. FIN
propagates per direction; a failed dial resets only that stream. Listeners close
on exit, signal, or stream loss. Peer-side `-R` listeners close with the control
stream. SOCKS5 is no-auth CONNECT only. Limits: listeners, concurrent streams,
idle time, byte counters. Authority is the existing `shell` capability.

NAT: one QUIC connection; hole punching once; relay fallback inherited; no
target listener; no public address required. Existing streams reset if the path
dies; no mid-stream migration.

## 7. Bridge

```rust
pub struct BridgeHello {
    pub version: u16,
    pub client_pubkey: [u8; 32],
    pub requested_user: Option<String>,
}
pub enum BridgeReply {
    Ready { sshd_version: String, authorized_keys: PathBuf, accounts: Vec<String> },
    Denied { reason: String },
    Unavailable { reason: String },
}
```

```mermaid
sequenceDiagram
  participant S as switchboard
  participant D as peer
  participant SSHD as sshd -i
  participant O as OpenSSH
  S->>D: BridgeHello
  D->>SSHD: spawn per-session
  D-->>S: Ready
  S->>O: exec with ProxyCommand
  O->>S: SSH bytes
  S->>D: raw
  D->>SSHD: raw
```

One `sshd -i` child per session, no listener. Generated config:

```text
HostKey <state>/ssh/host_ed25519
AuthorizedKeysFile <state>/ssh/session/<id>.authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication no
PubkeyAuthentication yes
PermitRootLogin no
UsePAM no
PidFile none
AllowUsers <accounts>
AllowTcpForwarding yes
AllowAgentForwarding yes
X11Forwarding yes
```

Client invocation prepends, before the destination:

```text
<ssh> -o ProxyCommand=<quoted shim> proxy --target <node-key> \
      -o UserKnownHostsFile=<managed> <user-known-hosts> \
      <original argv>
```

`UserKnownHostsFile` is one argument with a space-separated list. The target is
a node key, not `%h`. Per-node host key is fetched at enablement into the
managed known_hosts, so first use is pinned. Session key file holds one key,
`0600`, removed on teardown. Denial/host-key mismatch are hard failures. Static
unavailability is preflight; proxy-time `Unavailable` is also hard.

Tier 2 is disabled on Windows until `sshd -i` passes the qualification matrix;
native and direct tiers remain available there. The installer reports these
platform gates and does not enable them itself.

The client floor is OpenSSH 7.3, probed with `ssh -V` and cached per executable
by path, mtime, and size. A system client older than 7.3 or an unparsable banner
uses a ≥7.3 bundled client when present; otherwise tier 2 is unavailable
(warning, or `255` in strict/key-shaped mode). An explicitly invalid
`SWITCHBOARD_SSH_OPENSSH` override is a hard failure, never a bundled fallback.

## 8. Transfer, bundle, install

SCP/SFTP are delegated with the same bridge overrides:
`<scp|sftp> -o ProxyCommand=... <original argv>`. Options go before operands.
No `-S` wrapper or PATH shim on OpenSSH ≥7.3; older clients fall back to
`-S`/PATH.

Native copy (`Copy.Open`, D8) is **closed as no-go** for this release. The
bridge already carries scp/sftp; a native implementation would duplicate
OpenSSH's path, glob, permission, symlink, and partial-transfer semantics for
sshd-less peers. No `Copy.Open` frames are allocated and no copy code ships.

Bundle:

```text
switchboard/
  bin/switchboard
  bin/ssh -> switchboard
  bin/scp -> switchboard
  bin/sftp -> switchboard
  libexec/openssh/{ssh,scp,sftp,sshd,sftp-server}   # optional
  share/sshd_config.template
  share/known_hosts.managed
  licenses/OpenSSH-LICENSE
  BUILD-INFO.json
```

Discovery: env override → PATH, skipping self/shim dir → platform defaults →
bundled → hard failure. Server: env → `/usr/sbin/sshd` → bundled → unavailable.

Install modes:

| Mode | Layout | PATH |
|---|---|---|
| User | `~/.local/share/switchboard/client/bin`, role hardlinks | User adds dir first; printed, not edited |
| System | `/usr/local/libexec/switchboard/client/bin`, links in `/usr/local/bin` | Never `/usr/bin/ssh` |
| Portable | Extracted bundle | Absolute path or `bin/` |

Uninstall removes the shim dir and bundle files; never user config, keys, known
hosts, or system SSH.

Build: `cargo xtask switchboard-bundle --target … [--with-openssh dir] --out …`,
`SOURCE_DATE_EPOCH`, sorted entries, normalized mtimes, component hashes,
`BUILD-INFO.json`; two builds byte-identical.

## 9. Grammar and tests

`ssh`: options until destination or `--`; everything after destination is the
remote command. Combined short flags; repeated `-o`; value suffix or next token.
Unknown option preserves argv and adds `delegate.unknown`. The shim never parses
the remote command; the native daemon joins it with spaces.

`scp`/`sftp`: remote operand `[user@]host:path` or `[user@][ipv6]:path`; parse
only at the host boundary. Ambiguity delegates. `-S` is caller transport: tier
3, or recursion error for ourselves. `sftp -D` is a server path, not
forwarding.

| Suite | Covers | Assertion |
|---|---|---|
| Registry | Every ID and phase | Required set |
| Plan | Tiers, strict, daemon down, preflight, denial | Plan + exit |
| Config | Precedence, Include, Match oracle, tokens | `EffectiveHost` vs `ssh -G` |
| Argv | Flags, `--`, scp/sftp operands, unknown | Parsed form + preserved argv |
| Native | PTY, command, binary stdio, exit, signal | Bytes + status |
| Forwarding | L/R/D/W, half-close, reset, limits, cleanup | Bytes, bound addr, no orphans |
| Bridge | Conformance, keys, no listener, denial | Bytes + state files |
| Transfer | SCP/SFTP, `-S`, recursion | Status + file bytes |
| Packaging | Repro builds, install/uninstall, discovery | Hashes, layout |
| Failure | Every row in 3.6 | Plan, class, exit |

No sleeps; virtual timers. Fixed keys and config mtimes. Compare argv, not shell
strings. Assert plan, bytes, status, state; never error text.

## 10. Delivery

| Phase | Delivers | Exit criteria |
|---|---|---|
| 1 | Roles, argv/config parser + oracle, registry, plans, direct delegation, native sessions, `--explain` | `ssh laptop` native; public host direct; config resolves |
| 2 | Forward streams, L/R/D/W, config forwards | Tunnel conformance, NAT/relay, cleanup |
| 3 | `Describe`, bridge, per-session sshd, keys, proxy, scp/sftp | Bridge matrix, denial hard fail, transfers |
| 4 | `-f`, optional rows; native copy closed no-go | Detach fixture; optional rows only |

Until phase 3, tier 2 is unavailable: non-native enrolled calls take tier 3
warning, or strict failure. Bridge ships dark and is enabled after `sshd -i`
qualification.

**Risks:** tier 3 bypasses policy if a public sshd exists → denial never falls
through, warning, strict mode; absolute `/usr/bin/ssh` bypasses the shim →
document/doctor; config drift → `ssh -G` oracle; OS OpenSSH drift → min version
+ doctor + bundled fallback; bridge needs `sshd`; proxy denial and SSH failure
share 255 → stderr marker and log; bundled fallback security updates; PATH
shadowing → dedicated dir.

**Resolved:** native → OpenSSH over Switchboard → direct; denial hard fail; OS
client first, bundled last; whole invocation; PATH-first shim dir; native
tunnels; `shell` authority; key-shaped never direct; SCP/SFTP via
`-o ProxyCommand`; OpenSSH floor 7.3 with a cached `ssh -V` probe and bundled
fallback; Windows tier 2 gated off until `sshd -i` is qualified; native copy
closed no-go.

**Open:** native `-f`; bridge limits; Windows `sshd -i` qualification (tier 2
disabled until then).
