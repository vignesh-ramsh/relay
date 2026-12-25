"""`arc perform`: what a command writes is saved whole, or not at all when it fails."""

import asyncio
import json

import arc
from arc.testing import job_statuses, orders, run_arc, run_checks


async def main(check):
    names = ["two", "second_fails", "leaves_with_0", "leaves_with_1", "queues_a_job"]
    done = dict(
        zip(names, await asyncio.gather(*(run_arc("perform", f"trial.jobs:{n}", "--args", json.dumps([f"C{n}"])) for n in names)))
    )
    # `arc perform` itself answers 1 when the function raises typer.Exit(0); what counts here is that the row is kept.
    for name, rows, codes in (
        ("two", ["a", "b"], {0}), ("second_fails", [], {1}), ("leaves_with_0", ["a"], {0, 1}), ("leaves_with_1", [], {1}),
    ):  # fmt: skip
        got = await orders(f"C{name}")
        check(f"{name}: rows {rows}", got == rows and done[name][0] in codes, (got, done[name]))
    got = await orders("Cqueues_a_job"), list(await job_statuses("Cqueues_a_job"))
    check("a job it queues is recorded with its data", got == (["a"], ["child"]), (got, done["queues_a_job"]))

    for target in ("trial.nightly", "trial.tasks.nightly:nightly"):
        code, out = await run_arc("perform", target, "--kwargs", '{"seconds": 0}')
        check(f"a scheduled job runs: {target}", code == 0, out)
    notes = await arc.pgdb.fetch_val("SELECT count(*) FROM trialnote WHERE title LIKE 'nightly %'")
    check("and what it writes is saved", notes == 2, notes)


run_checks(main)
