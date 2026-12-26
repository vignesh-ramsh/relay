"""The nightly clean-up. Deleted rows' copies: each batch is saved by itself, so one failure does not undo the batches
before it. Job history and change history: how long the settings keep them, and that 0 or a bad value keeps everything."""

import arc
from arc.testing import run_arc, run_checks
from relay import _maintenance


class Stop(Exception):
    pass


async def third_batch_fails(job, table):
    """Run `job` as the worker does; its third DELETE on `table` fails. How many rows are left."""
    sql = arc.relay.sql
    batches = 0

    async def fails(statement, *params, **options):
        nonlocal batches
        if statement.startswith(f'DELETE FROM "{table}"'):
            batches += 1
            if batches == 3:
                raise Stop
        return await sql(statement, *params, **options)

    arc.relay.sql = fails
    try:
        await arc.relay.run_in_transaction(job)
    except Stop:
        pass
    finally:
        arc.relay.sql = sql
    return await arc.pgdb.fetch_val(f'SELECT count(*) FROM "{table}"')


async def job_history(check):
    async def left_after(prune):
        """Days since they finished, of the jobs left out of 1, 30 and 100 days and one still running."""
        await arc.pgdb.execute("DELETE FROM _job_log")
        for days in (1, 30, 100, None):
            await arc.pgdb.insert("_job_log", {
                "task_name": str(days), "queue": "q", "executor": "relay", "job_type": "Task",
                "status": "success" if days else "Running", "finished_at": days and arc.tz.ago(days=days),
            })  # fmt: skip
        deleted = await prune()
        left = {row["task_name"] for row in await arc.pgdb.fetch("SELECT task_name FROM _job_log")}
        return left, deleted

    everything = {"1", "30", "100", "None"}
    got = await left_after(_maintenance.prune_job_log)
    check("job history, setting not set: 60 days", got == ({"1", "30", "None"}, 1), got)
    for value, left in ((10, {"1", "None"}), (0, everything), (-1, everything)):
        arc.settings.set("job_log_retention_days", value)
        got = await left_after(_maintenance.prune_job_log)
        check(f"job history, setting {value}: {len(left)} of 4 left", got == (left, 4 - len(left)), got)
    get = arc.settings.get
    arc.settings.get = lambda key: "soon"
    try:
        got = await left_after(_maintenance.prune_job_log)
    finally:
        arc.settings.get = get
    check("job history, a setting that is no number: nothing deleted", got == (everything, 0), got)

    async def command():
        return (await run_arc("relay", "prune-job-log", "--older-than-days", "20", "--yes"))[0]

    got = await left_after(command)
    check("arc relay prune-job-log --older-than-days 20", got == ({"1", "None"}, 0), got)

    async def by_the_setting():
        return await run_arc("relay", "prune-job-log", "--yes")

    for value, left in ((10, {"1", "None"}), (0, everything)):
        arc.settings.set("job_log_retention_days", value)
        got = await left_after(by_the_setting)
        check(f"arc relay prune-job-log, setting {value}: {len(left)} of 4 left", (got[0], got[1][0]) == (left, 0), got)


async def change_history(check):
    async def rows():
        return await arc.pgdb.fetch_val("SELECT count(*) FROM _audit_authn")

    users = [{"username": f"a{i}", "email": f"a{i}@example.com", "password_hash": "x", "status": "Active", "has_roles": []} for i in range(26)]
    saved = await arc.relay.save_many("_users", users, output=[])
    await arc.relay.save_many("_users", [{"id": row["id"], "status": "Inactive"} for row in saved["rows"]])
    await arc.pgdb.execute("UPDATE _audit_authn SET changed_at = now() - interval '40 days' WHERE id <> (SELECT id FROM _audit_authn LIMIT 1)")
    before = await rows()
    got = await arc.relay.run_in_transaction(_maintenance.prune_audit), await rows()
    check("change history, setting not set: all kept", got == ({}, before) and before >= 26, (got, before))
    for value, left in ((-1, before), (50, before), (30, 1)):
        arc.settings.set("audit_retention_days", value)
        result = await arc.relay.run_in_transaction(_maintenance.prune_audit)
        got = result.get("_audit_authn", 0), await rows()
        check(f"change history, setting {value}: {left} left", got == (before - left, left), got)


async def main(check):
    _maintenance.BATCH_SIZE = 10
    await arc.pgdb.execute("DELETE FROM _trash")
    for i in range(35):
        row = await arc.relay.save("trialorder", {"number": f"trash{i}"})
        await arc.relay.delete("trialorder", row["id"])
    await arc.pgdb.execute("UPDATE _trash SET deleted_at = now() - interval '900 days'")
    left = await third_batch_fails(_maintenance.prune_trash, "_trash")
    check("the third batch fails: the first two stay deleted", left == 15, left)
    await arc.relay.run_in_transaction(_maintenance.prune_trash)
    left = await arc.pgdb.fetch_val("SELECT count(*) FROM _trash")
    check("the next run deletes the rest", left == 0, left)
    await job_history(check)
    await change_history(check)


run_checks(main)
