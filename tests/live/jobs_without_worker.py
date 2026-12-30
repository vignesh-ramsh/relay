"""Jobs in a project without lineup: relay runs them itself, records them, and picks up what a dead process left."""

import asyncio
from uuid import uuid4

import arc
import relay
from arc.testing import job_statuses, orders, run_checks, until
from relay import background_jobs
from trial import jobs
from trial.jobs import add, child, queues_a_job, queues_a_job_then_fails, second_fails, slow, two


async def job(id):
    return dict((await arc.pgdb.fetch("SELECT * FROM _job_log WHERE id = $1", id))[0])


async def left_behind(n, *, module="trial.jobs", qualname="two", status="Running", lease=-1, **values):
    """A job another process took and never finished; its claim runs out in `lease` minutes."""
    row = await arc.pgdb.insert("_job_log", {
        "task_name": qualname, "queue": "default", "executor": "relay", "job_type": "Task", "status": status,
        "payload": {"module": module, "qualname": qualname, "args": [n], "kwargs": {}}, "claim_token": uuid4().hex,
        "lease_expires_at": arc.tz.add(minutes=lease), "queued_at": arc.tz.utcnow(), **values,
    })  # fmt: skip
    return row["id"]


async def pick_up_all():
    """What the poller does every few seconds; one pass takes only a few jobs, to leave requests a connection."""
    count = 0
    while taken := await arc.relay._reap_stale_jobs():
        count += taken
    return count


async def queued(check):
    check("there is no queue worker here", getattr(arc, "lineup", None) is None)
    await arc.relay.enqueue(two, "J1")
    got = await orders("J1"), await job_statuses("J1")
    check("a job runs and is recorded", got == (["a", "b"], {"two": "success"}), got)

    try:
        await arc.relay.enqueue(second_fails, "J2")
    except Exception:  # what the job raised
        pass
    row = (await arc.pgdb.fetch("SELECT * FROM _job_log WHERE payload::text LIKE '%\"J2\"%'"))[0]
    got = await orders("J2"), row["status"], bool(row["error"]), row["finished_at"] is not None
    check("a job that fails: nothing saved, the error recorded", got == ([], "failed", True, True), got)

    await arc.relay.run_in_transaction(lambda: queues_a_job("J3"))
    got = await until(lambda: job_statuses("J3"), lambda found: found == {"child": "success"})
    check("a job queued by a run starts after it", (await orders("J3"), got) == (["a", "c"], {"child": "success"}), got)
    try:
        await arc.relay.run_in_transaction(lambda: queues_a_job_then_fails("J4"))
    except Exception:
        pass
    await arc.relay.wait_for_enqueued()
    got = await orders("J4"), await job_statuses("J4")
    check("queued by a run that fails: neither run nor recorded", got == ([], {}), got)

    async def closure(fails):
        await add(f"J5-{fails}")
        if fails:
            raise ValueError("no")

    for fails in (False, True):
        try:
            await arc.relay.enqueue(closure, fails)
        except ValueError:
            pass
    rows = await arc.pgdb.fetch("SELECT status, error, payload FROM _job_log WHERE task_name LIKE '%closure' ORDER BY id")
    got = await orders("J5"), [(row["status"], row["error"], row["payload"]) for row in rows]
    check("a function no other process can find: run here, recorded", got == (["False"], [("success", None, None), ("failed", "ValueError: no", None)]), got)

    insert = arc.pgdb.insert

    async def unreachable(table, *args, **options):
        if table == "_job_log":
            raise OSError("no connection")
        return await insert(table, *args, **options)

    arc.pgdb.insert = unreachable
    try:
        await arc.relay.enqueue(child, "J6")
    finally:
        arc.pgdb.insert = insert
    check("the job cannot be recorded: it runs all the same", await orders("J6") == ["c"], await orders("J6"))


async def picked_up(check):
    dead = await left_behind("R1", triggered_by="someone")
    never_started = await left_behind("R2", status="Queued", lease_expires_at=None, claim_token=None)
    alive = await left_behind("R3", lease=1)
    lineups = await left_behind("R4", executor="lineup")
    outside = await left_behind("R5", module="os", qualname="system")
    missing = await left_behind("R6", qualname="no_such_function")
    count = await pick_up_all()
    rows = {name: await job(id) for name, id in {"dead": dead, "never started": never_started, "alive": alive, "lineup's": lineups, "outside": outside, "missing": missing}.items()}
    got = {name: row["status"] for name, row in rows.items()}
    wanted = {"dead": "success", "never started": "success", "alive": "Running", "lineup's": "Running", "outside": "failed", "missing": "failed"}
    check("abandoned jobs are run, others left alone", (got, count) == (wanted, 4), (got, count))
    got = [await orders(f"R{i}") for i in range(1, 7)]
    check("and only those wrote anything", got == [["a", "b"], ["a", "b"], [], [], [], []], got)
    check("a stored job that names code outside the plugins is refused", "PermissionError" in (rows["outside"]["error"] or ""), rows["outside"])
    by = await arc.pgdb.fetch_val("SELECT created_by FROM trialorder WHERE number = 'R1-a'")
    check("it runs as whoever queued it", by == "someone", by)

    allowed = {path: arc.relay._dispatch_module_allowed(path) for path in ("trial.jobs", "relay", "_arc_relay_tasks_trial_x", "os", "trialx.jobs", "", None)}
    wanted = {"trial.jobs": True, "relay": True, "_arc_relay_tasks_trial_x": True, "os": False, "trialx.jobs": False, "": False, None: False}
    check("whose code a stored job may run", allowed == wanted, allowed)

    ids = [await left_behind(f"P{i}") for i in range(3)]
    counts = await asyncio.gather(*(pick_up_all() for _ in range(4)))
    got = sum(counts), [await orders(f"P{i}") for i in range(3)], {(await job(id))["status"] for id in ids}
    check("four processes look at once: each job runs once", got == (3, [["a", "b"]] * 3, {"success"}), got)


async def claims(check):
    background_jobs._LEASE_RENEW_INTERVAL_SECONDS = 0.1
    task = arc.relay.enqueue(slow, "L1")

    async def lease():
        return await arc.pgdb.fetch_val("SELECT lease_expires_at FROM _job_log WHERE payload::text LIKE '%\"L1\"%' AND status = 'Running'")

    first = await until(lease, bool)
    later = await until(lease, lambda now: now and now > first)
    check("a long job keeps its claim", later > first, (first, later))
    await arc.pgdb.execute("UPDATE _job_log SET claim_token = 'another process' WHERE payload::text LIKE '%\"L1\"%'")
    await task
    row = (await arc.pgdb.fetch("SELECT * FROM _job_log WHERE payload::text LIKE '%\"L1\"%'"))[0]
    got = row["status"], row["claim_token"], row["finished_at"]
    check("another process took it over: its record is not overwritten", got == ("Running", "another process", None), got)

    row = await arc.pgdb.insert("_job_log", {"task_name": "t", "queue": "q", "executor": "relay", "job_type": "Task", "status": "Queued"})
    won = await asyncio.gather(*(arc.relay._claim_job_log_row(row["id"]) for _ in range(5)))
    check("five claim one job: one gets it", sum(claim is not None for claim in won) == 1, won)

    task = arc.relay.enqueue(slow, "L2")
    await until(lambda: job_statuses("L2"), lambda found: found == {"slow": "Running"})
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    got = await orders("L2"), await job_statuses("L2")
    check("a job that is cancelled: nothing saved, recorded as cancelled", got == ([], {"slow": "cancelled"}), got)

    relay._STOP_GRACE_SECONDS = 0.2
    arc.relay.enqueue(slow, "L3")
    await until(lambda: job_statuses("L3"), lambda found: found == {"slow": "Running"})
    await arc.relay.close()
    got = await orders("L3"), await job_statuses("L3")
    check("a job cut off by a shutdown: nothing saved, back in the queue", got == ([], {"slow": "Queued"}), got)
    arc.relay._closing = False
    got = await arc.relay._reap_stale_jobs(), await orders("L3"), await job_statuses("L3")
    check("and the next process runs it", got == (1, ["a", "b"], {"slow": "success"}), got)

    def not_async(n):
        pass

    try:
        arc.relay.enqueue(not_async, "K0")
        got = None
    except TypeError as error:
        got = str(error)
    check("a function without async is refused when it is queued", "write it as `async def`" in (got or ""), got)

    token = relay._dry_run.set(True)  # as in a GET call
    try:
        got = await arc.relay.enqueue(two, "K1"), await arc.relay.enqueue(lambda: two("K1"))
    finally:
        relay._dry_run.reset(token)
    await arc.relay.wait_for_enqueued()
    got = got, await orders("K1"), await job_statuses("K1")
    check("a job queued in a dry run is not run", got == ((None, None), [], {}), got)

    for name, private, forgets in (("K1", True, True), ("K2", False, False)):
        await arc.relay.enqueue(jobs.two, name, forget_args=private)
        row = (await arc.pgdb.fetch("SELECT status, payload FROM _job_log WHERE payload->>'qualname' = 'two' ORDER BY queued_at DESC LIMIT 1"))[0]
        got = row["status"], "args" not in row["payload"], len(await orders(name))
        check(f"forget_args={private}: after a success the job log {'no longer ' if forgets else ''}has what it was given", got == ("success", forgets, 2), (got, row))

    task = arc.relay.enqueue(jobs.works_the_third_time, "L4", [0.05, 0.05])
    await task
    first = await job_statuses("L4")
    for _ in range(2):
        await asyncio.sleep(0.1)
        await arc.relay._reap_stale_jobs()
    got = first, await job_statuses("L4"), await orders("L4")
    check("a job may ask to run again later", got == ({"works_the_third_time": "Queued"}, {"works_the_third_time": "success"}, ["a", "try0", "try1", "try2"]), got)

    arc.relay.enqueue(slow, "L5")
    await until(lambda: job_statuses("L5"), lambda found: found == {"slow": "Running"})
    left = await arc.pgdb.fetch_val("SELECT id FROM _job_log WHERE payload::text LIKE '%\"L5\"%'")
    await arc.pgdb.execute("UPDATE _job_log SET claim_token = 'dead', payload = jsonb_set(payload, '{cut_off}', '2'), lease_expires_at = now() - interval '1 s' WHERE id = $1", left)
    await arc.relay._reap_stale_jobs()
    row = await job(left)
    check("its process died three times: given up", (row["status"], row["error"]) == ("failed", background_jobs.GIVEN_UP), row)

    async def endless():
        await asyncio.sleep(60)

    task = arc.relay.enqueue(endless)
    await asyncio.sleep(0.1)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    rows = await arc.pgdb.fetch("SELECT status, finished_at FROM _job_log WHERE task_name LIKE '%endless'")
    check("the same for a function no other process can find", [row["status"] for row in rows] == ["cancelled"], rows)


async def main(check):
    await queued(check)
    await picked_up(check)
    await claims(check)


run_checks(main)
