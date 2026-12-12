from functools import partial


def run(ctx):
    def group(label, section, numbers, *, net=False):
        ctx.run(label, f"{section}.py", *map(str, numbers), net=net)

    # F24 interrupts the relay and drops UDP. T21/T22 each need a fresh pair
    # of daemons so previous connections cannot warm the concurrent transfers.
    ctx.suite(
        [
            partial(group, "F-disconnect", "F", [24], net=True),
            partial(group, "T-transfers", "T", [*range(1, 14), *range(16, 21)]),
            partial(ctx.run, "S-sessions", "S.py"),
            partial(group, "F-forwarding", "F", [*range(1, 24), *range(25, 29)]),
            partial(group, "T-concurrent", "T", [21]),
            partial(group, "T-live", "T", [22]),
            partial(group, "T-interrupt", "T", [14, 15, 23]),
            partial(ctx.run, "W-extra", "apps-extra.py"),
            *(
                partial(ctx.run, f"W-{mode}", "W.py", mode)
                for mode in ("native", "bridged", "sequence")
            ),
        ]
    )
