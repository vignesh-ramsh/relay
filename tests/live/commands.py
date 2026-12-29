"""`arc perform`: what a command writes is saved whole, or not at all when it fails."""

import asyncio
import datetime as dt
import json
from uuid import UUID, uuid4

import arc
from arc.testing import job_statuses, orders, run_arc, run_checks


class Person(arc.codec.Struct):
    name: str
    born: dt.date
    seen: dt.datetime | None = None


async def typed_values(check):
    """arc.relay.call (and `arc perform`) gives a function the same values as a request would."""

    async def takes(name: str, on: dt.date, size: int = 1, whom: UUID | None = None, more=None):
        return name, on, size, whom, more

    async def payload(person: Person, request_id=None):
        return person, request_id

    for fn in (takes, payload):
        arc.relay.whitelist(roles=["Guest"])(fn)
    called = {w.fn: w.name for w in arc.relay.whitelisted()}
    day, some_id = dt.date(2026, 1, 2), uuid4()
    for given, wanted in (
        ({"name": "ann", "on": "2026-01-02"}, ("ann", day, 1, None, None)),
        ({"name": "ann", "on": day, "size": "5", "whom": str(some_id), "more": "7"}, ("ann", day, 5, some_id, "7")),
        ({"name": "ann", "on": day, "whom": some_id, "more": [1]}, ("ann", day, 1, some_id, [1])),
    ):  # fmt: skip
        got = await arc.relay.call(called[takes], **given)
        check(f"call({given})", got == wanted, got)
    person = Person(name="ann", born=day)
    for given in ({"name": "ann", "born": "2026-01-02"}, {"person": person}):
        got = await arc.relay.call(called[payload], request_id="r1", **given)
        check(f"call({given}) with a payload", got == (person, "r1"), got)
    for name, given in ((called[takes], {"name": "ann", "on": "soon"}), (called[payload], {"name": "ann"})):
        try:
            got = await arc.relay.call(name, **given)
        except arc.relay.RelayError as error:
            got = error.status, error.code
        check(f"refused: {given}", got == (400, "invalid_arguments"), got)


async def prune(check):
    for key, days in {"job_log_retention_days": 60, "trash_retention_days": 90, "audit_retention_days": 0}.items():
        arc.settings.set(key, days)
    await arc.pgdb.execute("DELETE FROM _job_log")
    await arc.pgdb.execute("DELETE FROM _trash")
    for days in (1, 400):
        await arc.pgdb.insert("_job_log", {
            "task_name": f"{days}", "queue": "q", "executor": "relay", "job_type": "Task", "status": "success", "finished_at": arc.tz.ago(days=days),
        })  # fmt: skip
        await arc.pgdb.execute(
            "INSERT INTO _trash (\"table\", drop_type, snapshot, deleted_at) VALUES ($1, 'Row', '{}', $2)", f"{days}", arc.tz.ago(days=days)
        )

    async def left():
        return [sorted(r["name"] for r in await arc.pgdb.fetch(q)) for q in ("SELECT task_name AS name FROM _job_log", 'SELECT "table" AS name FROM _trash')]

    code, out = await run_arc("relay", "prune")
    check("arc relay prune asks first", code == 1 and "change history: all kept" in out and await left() == [["1", "400"]] * 2, out)
    code, out = await run_arc("relay", "prune", "--yes")
    check("arc relay prune deletes what is too old", code == 0 and await left() == [["1"]] * 2, (out, await left()))


async def main(check):
    names = ["two", "second_fails", "leaves_with_0", "leaves_with_1", "leaves_with_3", "queues_a_job"]
    done = dict(
        zip(names, await asyncio.gather(*(run_arc("perform", f"trial.jobs:{n}", "--args", json.dumps([f"C{n}"])) for n in names)))
    )
    for name, rows, code in (
        ("two", ["a", "b"], 0), ("second_fails", [], 1), ("leaves_with_0", ["a"], 0), ("leaves_with_1", [], 1), ("leaves_with_3", [], 3),
    ):  # fmt: skip
        got = await orders(f"C{name}")
        check(f"{name}: rows {rows}, exit code {code}", got == rows and done[name][0] == code, (got, done[name]))
    got = await orders("Cqueues_a_job"), list(await job_statuses("Cqueues_a_job"))
    check("a job it queues is recorded with its data", got == (["a"], ["child"]), (got, done["queues_a_job"]))

    await typed_values(check)
    for target in ("trial.nightly", "trial.tasks.nightly:nightly"):
        code, out = await run_arc("perform", target, "--kwargs", '{"seconds": 0}')
        check(f"a scheduled job runs: {target}", code == 0, out)
    notes = await arc.pgdb.fetch_val("SELECT count(*) FROM trialnote WHERE title LIKE 'nightly %'")
    check("and what it writes is saved", notes == 2, notes)

    await prune(check)


run_checks(main)
