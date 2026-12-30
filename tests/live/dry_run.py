"""A GET call does everything a POST does, and nothing of it stays: saves, SQL, jobs."""

import asyncio

import arc
from arc.testing import http_client, open_transactions, run_checks
from trial.jobs import two

names = {}
heard = []


def api(fn):
    arc.relay.whitelist(roles=["Guest"])(fn)  # no methods: any may be used
    names[fn.__name__] = next(w.name for w in arc.relay.whitelisted() if w.fn is fn)
    return fn


INSERT = "INSERT INTO trialnote (id, title) VALUES (gen_random_uuid(), $1) RETURNING title"


async def titles(n):
    rows = await arc.pgdb.fetch("SELECT title FROM trialnote WHERE title LIKE $1 ORDER BY 1", n + "%")
    return [row["title"][len(n) :] for row in rows]


async def jobs_of(n):
    await arc.relay.wait_for_enqueued()
    await asyncio.sleep(0.3)
    return await arc.pgdb.fetch_val("SELECT count(*) FROM _job_log WHERE payload::text LIKE $1", f'%"{n}%')


def register_functions():
    @api
    async def note_and_line(n):
        note = await arc.relay.save("trialnote", {"title": n})
        line = await arc.relay.save("trialline", {"note": note["id"], "item": n})
        await arc.relay.save("trialnote", {"id": note["id"], "notes": "changed"})
        return {"line": (await arc.relay.get("trialline", line["id"], ["item"]))["item"], "notes": (await arc.relay.get("trialnote", note["id"], ["notes"]))["notes"]}

    @api
    async def raw(n):
        await arc.relay.sql(INSERT, n + "-a")
        await arc.relay.save("trialnote", {"title": n + "-b"})
        await arc.relay.sql("UPDATE trialnote SET title = title || '2' WHERE title LIKE $1", n + "%")
        return [r["title"] for r in await arc.relay.sql("SELECT title FROM trialnote WHERE title LIKE $1 ORDER BY 1", n + "%")]

    @api
    async def on_its_own(n):
        await arc.relay.save("trialnote", {"title": n + "-a"}, new_transaction=True)
        got = await arc.relay.sql(INSERT, n + "-b", new_transaction=True)
        await arc.relay.save("trialnote", {"title": n + "-c"})
        await arc.relay.sql(INSERT, n + "-d", new_transaction=True)
        return got[0]["title"]

    @api
    async def job(n):
        arc.relay.enqueue(two, n + "-1")
        return {"awaited": await arc.relay.enqueue(two, n + "-2")}

    @api
    async def bad_job(n):
        arc.relay.enqueue(lambda: None)

    @api
    async def job_of_a_hook(n):
        await arc.relay.save("trialnote", {"title": n + "-hook"}, new_transaction=n.endswith("own"))

    @api
    async def callback(n):
        async def told():
            heard.append("on_commit " + n)

        await arc.relay.save("trialnote", {"title": n})
        await arc.relay.on_commit(told)

    @api
    async def fails(n):
        await arc.relay.sql(INSERT, n)
        arc.relay.throw("no", status=409)

    @api
    async def only_reads(n):
        await arc.relay.sql("SELECT title FROM trialnote")
        await arc.relay.list("trialnote", ["id"])
        return await open_transactions()

    @api
    async def generator(n):
        async def work():
            yield (await arc.relay.sql(INSERT, n))[0]
            arc.relay.enqueue(two, n)
            yield {"found": await titles_seen(n)}

        return arc.relay.stream(work())

    @api
    async def coroutine(n):
        async def work():
            await arc.relay.sql(INSERT, n)
            await arc.relay.publish("half")
            arc.relay.enqueue(two, n)
            return {"found": await titles_seen(n)}

        return arc.relay.stream(work())

    async def titles_seen(n):
        return len(await arc.relay.sql("SELECT 1 AS one FROM trialnote WHERE title = $1", n))

    async def after_save(ctx):
        title = str(ctx.new["title"])
        if title.endswith("-hook"):
            child = await arc.relay.save("trialnote", {"title": title[:-5] + "-child"})
            await arc.relay.save("trialline", {"note": child["id"], "item": title})
            arc.relay.enqueue(two, title)

    async def after_commit(ctx):
        heard.append("after_commit " + str(ctx.new["title"]))

    async def on_rollback(ctx):
        heard.append("on_rollback " + str((ctx.payload or {}).get("title")))

    for hook in (after_save, after_commit, on_rollback):
        arc.relay.add_hook("trialnote", hook.__name__, hook)


async def call(name, n, method="GET"):
    async with http_client() as client:
        path = "/api/v1/" + names[name]
        if method == "GET":
            return await client.get(path, params={"n": n})
        return await client.request(method, path, json={"n": n})


async def main(check):
    register_functions()

    for method, kept in (("GET", []), ("QUERY", []), ("POST", [""]), ("PUT", [""])):
        r = await call("note_and_line", method, method)
        lines = await arc.pgdb.fetch_val("SELECT count(*) FROM trialline WHERE item = $1", method)
        got = r.status_code, r.json(), r.headers.get("x-dry-run"), await titles(method), lines
        want = 200, {"line": method, "notes": "changed"}, None if kept else "true", kept, len(kept)
        check(f"{method}: a save finds the one before it, {'and both stay' if kept else 'and neither stays'}", got == want, got)

    for method, kept in (("GET", []), ("POST", ["-a2", "-b2"])):
        n = "raw" + method
        r = await call("raw", n, method)
        got = r.status_code, r.json(), await titles(n)
        check(f"{method}: SQL and saves see each other, {'and stay' if kept else 'and are undone'}", got == (200, [n + "-a2", n + "-b2"], kept), got)

    for method, kept in (("GET", []), ("POST", ["-a", "-b", "-c", "-d"])):
        n = "own" + method
        r = await call("on_its_own", n, method)
        got = r.status_code, r.json(), await titles(n)
        check(f"{method}: new_transaction=True", got == (200, n + "-b", kept), got)

    for method, count in (("GET", 0), ("POST", 2)):
        r = await call("job", "job" + method, method)
        got = r.status_code, r.json(), await jobs_of("job" + method)
        check(f"{method}: {count} jobs queued", got == (200, {"awaited": None}, count), got)
    got = (await call("bad_job", "x")).status_code
    check("a job that could never run is refused in a GET too", got == 500, got)

    for own in ("", "own"):
        for method, kept in (("GET", []), ("POST", ["-child", "-hook"])):
            n = f"hook{method}{own}"
            r = await call("job_of_a_hook", n, method)
            got = r.status_code, await titles(n), await jobs_of(n)
            check(f"{method}: what a hook saves and queues {own}", got == (200, kept, len(kept) // 2), got)

    heard.clear()
    await call("callback", "quiet")
    check("GET: no after_commit, on_rollback or on_commit", heard == [], heard)
    await call("callback", "loud", "POST")
    check("POST: they run", sorted(heard) == ["after_commit loud", "on_commit loud"], heard)

    got = [(await call("fails", "fails", method)).status_code for method in ("GET", "POST")], await titles("fails")
    check("a call that fails answers the same", got == ([409, 409], []), got)
    got = (await call("only_reads", "x")).json()
    check("a GET that only reads opens no transaction", got == 0, got)

    for name in ("generator", "coroutine"):
        for method, kept in (("GET", []), ("POST", [""])):
            n = name + method
            r = await call(name, n, method)
            got = r.status_code, '"found":1' in r.text.replace(" ", ""), await titles(n), await jobs_of(n)
            check(f"{method}: a stream ({name})", got == (200, True, kept, len(kept)), got)

    check("no connection is left in a transaction", await open_transactions() == 0)


run_checks(main)
