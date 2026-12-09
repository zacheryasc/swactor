# Actor Core Oracle Protocol

Status: draft v0.
Purpose: define the shared boundary between the Lean oracle, hand-written
regression histories, and the Rust conformance harness.

## 1. What the oracle is

The Lean oracle is an executable model of the weak actor contract in
`CONTRACT.md`. It accepts symbolic command scripts, applies the model's
transitions, and emits observable outcomes. It is not a Rust code generator.

Two checks use the same case file:

- Lean replays the script against the normative model and verifies the
  expected observations.
- Rust replays the script against the real runtime and emits the same
  observation vocabulary. The Lean checker can either validate the Rust
  trace or compare it to the model's expected trace.

The first implementation is event-oriented. Command sugar (`tick`, built-in
actor behaviors) is added after the event vocabulary is stable.

## 2. Case file format

One file may contain several cases. Lines are tokenized on whitespace.
`#` starts a comment line. A case begins with:

```text
case <name> <policy>
```

`policy` is `local` in v0. `local` is lossless and deterministic; it is an
implementation policy, not a core guarantee. `lossy` is reserved for the
adversarial drop/reorder policy.

Commands follow until an `expect` line. The expected observation list follows,
one observation per line, until the next `case` or end of file. For `local`,
the lists must match exactly.

```text
case inbox_typed local
inbox i 7
send i m1 7 10
deliver m1
recv i
expect
inbox_created i
accepted i m1 7 10
delivered m1 i
received i m1
```

`expect` with no following observations means the command list must emit no
observations. Errors are reported with the case name, line number, command,
and the first differing observation.

## 3. Names and identity

- Actor, inbox, and message labels are symbolic, case-local names.
- `actor <name> <type>` creates an actor endpoint and emits `spawned <name>`.
  The actor is `fresh` until `start`.
- `inbox <name> <type>` creates an inbox endpoint and emits
  `inbox_created <name>`.
- `send <target> <label> <tag> <value>` admits one occurrence. It emits
  `accepted <target> <label> <tag> <value>` or `rejected <target>`.
- Occurrence identity is allocated by the oracle and is distinct from the
  label. The label is only a case-file handle.

## 4. Commands (v0)

| Command | Meaning |
|---|---|
| `actor <name> <accepts>` | spawn a fresh actor |
| `inbox <name> <accepts>` | create an open inbox |
| `start <actor>` | run `on_start`; actor becomes running |
| `send <target> <label> <tag> <value>` | external admission |
| `deliver <label>` | deliver an admitted occurrence to its target |
| `drop <label>` | drop an admitted or delivered occurrence |
| `begin <actor>` | select the actor's first pending occurrence; a mismatched head is consumed as `mismatch` |
| `end <actor>` | complete the in-flight handler with no effects |
| `panic <actor>` | panic the in-flight handler |
| `recv <inbox>` | consume the inbox's first pending occurrence; a mismatched head is consumed as `mismatch` |
| `close <inbox>` | close and remove the inbox |
| `stop <actor>` | request graceful stop and discard pending occurrences |
| `cleanup <actor>` | remove a stopping or poisoned actor |
| `suspend <actor>` | suspend selection |
| `resume <actor>` | resume selection |

Handler effects are added in v1 (`spawn`, `send`, `stopSelf`, `suspendSelf`).
v0 cases exercise delivery, typing, serialization, and lifecycle directly.

## 5. Observations (v0)

| Observation | Meaning |
|---|---|
| `spawned <actor>` | actor endpoint allocated |
| `inbox_created <inbox>` | inbox endpoint allocated |
| `started <actor>` | start transition completed |
| `accepted <target> <label> <tag> <value>` | occurrence admitted |
| `rejected <target>` | send found no live endpoint |
| `delivered <label> <target>` | occurrence delivered to its target |
| `dropped <label>` | occurrence dropped |
| `mismatch <label> <target>` | receiver-side type gate rejected the occurrence |
| `began <actor> <label>` | occurrence moved to in-flight for an actor |
| `handled <actor> <label>` | handler completed |
| `panicked <actor> <label>` | handler panicked; occurrence is `panicConsumed` |
| `received <inbox> <label>` | inbox receive returned the occurrence |
| `empty <inbox>` | `recv` found no pending occurrence |
| `closed <inbox>` | inbox removed |
| `stop_requested <actor>` | graceful stop request applied |
| `cleaned <actor>` | actor endpoint removed |
| `suspended <actor>` | suspension applied |
| `resumed <actor>` | resume applied |

`begin` emits exactly one of `began` or `mismatch`. If the actor has no
pending occurrence or is not runnable, the command is an error, not an
observation.

## 6. Delivery policy

For `local`:

- `send` admits; `deliver` moves the occurrence to the target's pending set.
- `deliver` is applied exactly where the case says; case order is test
  scheduling, not a semantic ordering guarantee.
- No automatic delivery occurs on admission.
- Drops are explicit commands.

For `lossy` (reserved):

- delivery may drop or reorder admitted occurrences;
- `expect` lines denote an allowed outcome set, not an ordered list;
- duplication is off by default.

The contract's weak guarantees hold for all policies. The local policy is a
refinement used by implementation tests.

## 7. Output and exit status

The oracle prints one line per checked case:

```text
PASS <name> <observations>
```

On failure:

```text
FAIL <name> line <n>: <command>
  expected: <observation>
  actual:   <observation>
```

Exit status is 0 only if every case passes. A parse error, unknown name,
unavailable endpoint, or invalid state transition fails the case.

## 8. Rust harness obligations

The Rust harness must:

- use the same case files and symbolic names;
- emit the same observation strings;
- execute one command at a time and preserve the observation sequence;
- treat `begin`/`end` as explicit boundaries so serialization is observable;
- distinguish `mismatch` from handler invocation;
- fail on any oracle-visible divergence, including extra observations.

The harness is hand-written and small. It is not generated from Lean.

## 9. First case set

v0 cases cover:

- admission and unknown target;
- typed inbox delivery and receiver-side mismatch;
- actor begin/end and serialization boundaries;
- panic consuming an in-flight occurrence;
- stop discarding pending occurrences;
- inbox close and later rejection;
- suspension;
- multiple occurrences with distinct identities;
- a lossy drop/reorder case once the policy is implemented.
