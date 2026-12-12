# Swactor Machine (parked)

Machine is excluded from the workspace, build, lint and CI. The library is in
`crates/machine`; the former application's modules, dashboard, tests and service
units are archived under `tools/swactor-machine/switchboard`. For the complete
integrated source, including the application entry point and feature wiring,
see Swactor revision `77cb0a86920fbdd6b786b30a371a9182dd25dfe9eecc51e330082ac631b5f64c`.

The following instructions and qualification results are historical. The
commands refer to that revision, not the current workspace.

Machine adds a **Resources** page to Switchboard for offering CPU, RAM, and workspace on Linux members and running commands in persistent, resource-limited instances. Instances share the host kernel and are for trusted workloads, not VM-grade isolation.

**Machine is experimental and not included in default Switchboard builds.** Build both the operator and the member with `cargo build --locked -p switchboard --features machine`. The Linux member also requires explicit local setup and `--machine-config`; see the [Machine contract](SPEC.md#5-linux-implementation). Building with the feature does not offer any resources by default.

## Qualification at check-in

**59 of 60 case families and 8 of 9 sensitivity checks passed. Machine is not fully qualified.** The opt-in rollout was exercised on the T480, but these checks did not pass qualification:

| Check | Outstanding evidence |
| --- | --- |
| U06 / A4: readiness diagnostics | On the T480, observe missing cgroup delegation, an invalid registered root filesystem, and a native workspace allocation failure. |
| U06 / A5: cleanup races and retry | On the T480, observe termination during setup followed by late native success, and successful retry after a real workspace removal failure. |
| U06 / A7: restart admission | Verify the member refuses new allocations while cleanup of old resources is still unconfirmed. The recorded graceful restart already verified no relaunch and eventual cleanup. |
| Pinned-operator sensitivity | Stock authorization denials passed. The separate sensitivity check remains blocked and is not counted as a pass. |

A1, A2, A3, and A6 passed. The last independent report review found that a multiline evidence citation could print a misleading second status line; it did not change the exit decision. The subsequent validator rejects multiline citations, but that repair did not receive another independent verdict before the qualification run stopped.

See the [qualification guide](qualification.md) for commands and [coverage manifest](coverage-v1.json) for the historical results. `.loop/archive` citations identify local qualification records; those raw artifacts are not shipped. `bash tools/swactor-machine/gates.sh report` is expected to exit nonzero while the two qualification gaps remain. Passing `cargo xtask ci` does not close them.
