"""One API call, one transaction: real requests through the gateway, a real database, real jobs.

    python api_calls.py                    the checks
    python api_calls.py die WHERE FN N     call FN and die at WHERE (before_commit / after_commit): used by the checks"""

import asyncio
import os
import sys
import time
from uuid import uuid4

import arc
from arc.testing import http_client, open_transactions, opened, orders, run_checks
from trial.jobs import add, child, refused, second_fails, two

seen = {"after_commit": [], "on_rollback": [], "on_commit": None}
api_names = {}


def api(fn=None, methods=("POST",)):
    def register(fn):
        arc.relay.whitelist(methods=list(methods), roles=["Guest"])(fn)
        api_names[fn.__name__] = next(w.name for w in arc.relay.whitelisted() if w.fn is fn)
        return fn

    return register(fn) if fn else register


async def queued(n):
    """The jobs queued with an argument that starts with `n`."""
    return await arc.pgdb.fetch("SELECT status FROM _job_log WHERE payload::text LIKE $1", f'%"{n}%')


def register_functions():
    @api
    async def both_fine(n):
        await two(n)
        return {}

    @api
    async def fails(n):
        await second_fails(n)

    @api
    async def on_its_own(n):
        await add(n + "-a", new_transaction=True)
        await add(n + "-b")
        await refused()

    @api
    async def raw_sql(n):
        await arc.relay.sql("insert into trialorder(id, number, customer) values ($1, $2, 't')", uuid4(), n + "-a")
        await refused()

    @api
    async def reads_its_own(n):
        await add(n + "-a")
        return {
            "count": await arc.relay.count("trialorder", {"number": n + "-a"}),
            "sql": (await arc.relay.sql("select count(*) as n from trialorder where number = $1", n + "-a"))[0]["n"],
        }

    @api
    async def handles_errors(n):
        await add(n + "-a")
        for attempt in (lambda: add(n + "-a"), lambda: arc.relay.sql("select 1/0")):
            try:
                await attempt()
            except Exception:  # noqa: BLE001, S110 - what the function under test does
                pass
        await add(n + "-b")
        return {}

    @api
    async def in_parallel(n):
        await add(n + "-0")
        await asyncio.gather(*(add(f"{n}-{i}") for i in range(1, 9)), *(arc.relay.count("trialorder", {}) for _ in range(8)))
        return {}

    @api
    async def parallel_first(n):
        await asyncio.gather(*(add(f"{n}-{i}") for i in range(8)))
        return {}

    @api
    async def with_job(n):
        await add(n + "-a")
        await asyncio.wait_for(arc.relay.enqueue(child, n + "-job"), 3)
        return {}

    @api
    async def job_then_fails(n):
        await add(n + "-a")
        arc.relay.enqueue(child, n + "-job")
        await refused()

    @api
    async def job_first_then_fails(n):
        arc.relay.enqueue(child, n + "-job")
        await refused()

    @api
    async def only_a_job(n):
        await arc.relay.enqueue(child, n + "-job")
        return {}

    @api
    async def job_with_uuid(n):
        await add(n + "-a")
        arc.relay.enqueue(child, n + "-job", other=uuid4())
        return {}

    @api
    async def job_with_nul(n):
        await add(n + "-a")
        arc.relay.enqueue(child, n + "-job\x00")
        return {}

    @api
    async def hook_fails(n):
        await add(n + "-a")
        try:
            await add(n + "-HOOKFAILS")
        except Exception:  # noqa: BLE001, S110 - what the function under test does
            pass
        return {}

    @api
    async def waits_for_itself(n):
        row = await add(n + "-a", new_transaction=True)
        await arc.relay.save("trialorder", {"id": row["id"], "customer": "y"})
        await arc.relay.sql("update trialorder set customer = 'z' where id = $1 returning id", row["id"], new_transaction=True)

    @api
    async def own_unsaved_row(n):
        row = await add(n + "-a")
        await arc.relay.save("trialorder", {"id": row["id"], "customer": "x"}, new_transaction=True)

    @api
    async def only_one(n):
        async with arc.relay.lock(f"one:{n}"):
            if await arc.relay.count("trialorder", {"number": {"like": n + "%"}}) >= 1:
                arc.relay.throw("full", status=409, code="full")
            await add(f"{n}-{uuid4().hex[:8]}")
        await asyncio.sleep(0.15)  # the lock block is over, the commit is still to come
        return {}

    @api
    async def row_lock(n):
        """Read a number under a row lock, wait, write it back plus one."""
        found = await arc.relay.sql("select id, customer from trialorder where number = $1 for update", n + "-a")
        await asyncio.sleep(0.05)
        await arc.relay.save("trialorder", {"id": found[0]["id"], "customer": str(int(found[0]["customer"]) + 1)})
        return {}

    @api
    async def same_lock_again(n):
        async def one(i):
            async with arc.relay.lock(f"again:{n}"):
                await add(f"{n}-{i}")

        for i in range(3):
            await one(i)
        await asyncio.gather(*(one(i) for i in range(3, 6)))
        return {}

    @api
    async def match_on(n):
        for i in range(3):
            await arc.relay.save("trialorder", {"number": n + "-a", "customer": f"c{i}"}, match_on=["number"])
        return {}

    @api
    async def slow(n):
        await add(n + "-a")
        await asyncio.sleep(1.5)
        return {}

    @api
    async def callback(n):
        async def saved():
            seen["on_commit"] = await orders(n)

        await add(n + "-a")
        await arc.relay.on_commit(saved)
        return {}

    @api(methods=("GET",))
    async def dry_run(n):
        await add(n + "-a")
        return {}

    async def after_save(ctx):
        number = str(ctx.new["number"])
        if "-HOOKJOB" in number or number.endswith("-HOOKFAILS"):
            arc.relay.enqueue(child, number + "-job")
        if number.endswith("-HOOKFAILS"):
            raise RuntimeError("the hook fails")

    async def after_commit(ctx):
        found = await arc.pgdb.fetch_val("select count(*) from trialorder where number = $1", ctx.new["number"])
        seen["after_commit"].append((ctx.new["number"], found))

    async def on_rollback(ctx):
        seen["on_rollback"].append((ctx.payload or {}).get("number"))

    for hook in (after_save, after_commit, on_rollback):
        arc.relay.add_hook("trialorder", hook.__name__, hook)


async def call(name, n, method="POST"):
    async with http_client() as client:
        path = "/api/v1/" + api_names[name]
        return await (client.get(path, params={"n": n}) if method == "GET" else client.post(path, json={"n": n}))


async def go(name):
    response = await call(name, name)
    return response.status_code, await orders(name)


async def main(check):
    register_functions()

    got = await go("both_fine")
    check("two saves, both fine: both saved", got == (200, ["a", "b"]), got)
    got = await go("fails")
    check("the second save fails: the first is undone", got == (422, []), got)
    got = await go("on_its_own")
    check("new_transaction=True survives the failure, the rest does not", got == (422, ["a"]), got)
    got = await go("raw_sql")
    check("a raw SQL insert, then a failure: undone", got == (422, []), got)
    response = await call("reads_its_own", "reads_its_own")
    check("reads see the call's own unsaved rows", response.json() == {"count": 1, "sql": 1}, response.text)
    got = await go("handles_errors")
    check("an error the function handles does not lose the rest", got == (200, ["a", "b"]), got)
    got = await go("in_parallel")
    check("8 saves and 8 reads side by side", got[0] == 200 and len(got[1]) == 9, got)
    got = await go("parallel_first")
    check("saves side by side as the very first writes", got[0] == 200 and len(got[1]) == 8, got)

    got = await go("with_job"), len(await queued("with_job-job"))
    check("a save and a job: both saved, awaiting the job does not hang", got == ((200, ["a"]), 1), got)
    for name in ("job_then_fails", "job_first_then_fails"):
        got = await go(name)
        await asyncio.sleep(0.2)
        check(f"{name}: neither rows nor job", got == (422, []) and not await queued(name), got)
    got = await go("only_a_job"), len(await queued("only_a_job"))
    check("only a job: queued once", got == ((200, []), 1), got)
    got = await go("job_with_uuid")
    await asyncio.sleep(0.3)
    got = got, len(await queued("job_with_uuid"))
    check("a job with a UUID argument", got == ((200, ["a"]), 1), got)
    got = await go("job_with_nul")
    check("a job argument the database cannot store does not fail the save", got == (200, ["a"]), got)
    got = await go("hook_fails")
    await asyncio.sleep(0.2)
    check("a job queued by a hook whose save failed is dropped", got == (200, ["a"]) and not await queued("hook_fails"), got)
    response = await call("both_fine", "x-HOOKJOB")
    check("jobs queued by hooks are saved with the rows", response.status_code == 200 and len(await queued("x-HOOKJOB")) == 2, response.text)

    for name, statuses in (("own_unsaved_row", (404, 409, 500)), ("waits_for_itself", (409,))):
        started = time.monotonic()
        got = (await go(name))[0], time.monotonic() - started
        check(f"{name}: answered with an error, no hang", got[0] in statuses and got[1] < 8, got)
    answers = sorted(r.status_code for r in await asyncio.gather(*(call("only_one", "only_one") for _ in range(6))))
    got = answers, len(await orders("only_one"))
    check("lock, count, insert: one of 6 callers gets in", got == ([200] + [409] * 5, 1), got)
    await arc.relay.save("trialorder", {"number": "row_lock-a", "customer": "0"})
    await asyncio.gather(*(call("row_lock", "row_lock") for _ in range(5)))
    got = await arc.pgdb.fetch_val("select customer from trialorder where number = 'row_lock-a'")
    check("SELECT ... FOR UPDATE keeps its lock until the call ends: 5 callers count to 5", got == "5", got)
    got = await go("same_lock_again")
    check("the same lock again and side by side in one call", got[0] == 200 and len(got[1]) == 6, got)
    got = await go("match_on")
    check("the same match_on row three times in one call", got == (200, ["a"]), got)

    seen["after_commit"].clear()
    await call("both_fine", "hooks")
    check("after_commit runs once a row, and finds it saved", seen["after_commit"] == [("hooks-a", 1), ("hooks-b", 1)], seen)
    seen["after_commit"].clear()
    seen["on_rollback"].clear()
    await call("fails", "undone")
    check("a failure runs on_rollback, not after_commit", seen["on_rollback"] == ["undone-a"] and not seen["after_commit"], seen)
    await call("callback", "callback")
    check("on_commit runs after the commit", seen["on_commit"] == ["a"], seen)
    got = (await call("dry_run", "dry_run", "GET")).status_code, await orders("dry_run")
    check("a GET stays a dry run", got == (200, []), got)

    leaving = asyncio.create_task(call("slow", "slow"))
    await asyncio.sleep(0.5)
    before = await orders("slow")
    leaving.cancel()
    await asyncio.gather(leaving, return_exceptions=True)
    await asyncio.sleep(1.5)
    got = before, await orders("slow")
    check("the client leaves in the middle: nothing saved", got == ([], []), got)

    insert_many = arc.relay._psqldb.insert_many

    async def job_table_down(table, *args, **kwargs):
        if table == "_job_log":
            raise RuntimeError("the job table is down")
        return await insert_many(table, *args, **kwargs)

    arc.relay._psqldb.insert_many = job_table_down
    response = await call("with_job", "no_job_table")
    arc.relay._psqldb.insert_many = insert_many
    got = response.status_code, await orders("no_job_table")
    check("the job cannot be recorded: the save fails too", got[0] >= 500 and got[1] == [], got)
    check("no connection is left in a transaction", await open_transactions() == 0)

    for where, fn, n, rows, jobs in (
        ("before_commit", "with_job", "die1", 0, 0),
        ("after_commit", "with_job", "die2", 1, 1),
        ("after_commit", "both_fine", "die3-HOOKJOB", 2, 2),
    ):
        process = await asyncio.create_subprocess_exec(sys.executable, __file__, "die", where, fn, n)
        got = await process.wait(), len(await orders(n)), len(await queued(n))
        check(f"the server dies {where} of {fn}: {rows} rows, {jobs} jobs", got == (9, rows, jobs), got)


async def die(where, fn, n):
    """Call `fn` and end the process, as a crash would, just before or just after the call's own commit."""
    from asyncpg.transaction import Transaction

    commit = Transaction.commit

    async def commit_and_die(self):
        if where == "before_commit" and not self._nested:
            os._exit(9)
        await commit(self)
        if where == "after_commit" and not self._nested:
            os._exit(9)

    async def store_then_arm(self, conn, group):  # the last step before the commit
        await store_jobs(self, conn, group)
        Transaction.commit = commit_and_die

    async with opened():
        register_functions()
        store_jobs = type(arc.relay)._store_queued_jobs
        type(arc.relay)._store_queued_jobs = store_then_arm
        await call(fn, n)


if sys.argv[1:2] == ["die"]:
    asyncio.run(die(*sys.argv[2:]))
else:
    run_checks(main)
