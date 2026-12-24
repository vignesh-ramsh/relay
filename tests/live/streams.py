"""Streamed answers through the gateway: when their work is saved, and what is left when the client leaves."""

import asyncio
import json

import arc
from arc.testing import open_transactions, orders, run_checks
from trial.jobs import add, refused, second_fails

api_names = {}


def register_functions():
    async def ok(n):
        async def work():
            await add(n + "-a")
            await arc.relay.publish("saved", i=1)
            await asyncio.sleep(0.5)
            await add(n + "-b")
            return {"done": True}

        return arc.relay.stream(work())

    async def fails(n):
        return arc.relay.stream(second_fails(n))

    async def row_by_row(n):
        async def work():
            for i in range(5):
                if i == 3:
                    await refused()
                await add(f"{n}-{i}", new_transaction=True)
                await arc.relay.publish("saved", i=i)

        return arc.relay.stream(work())

    async def generator(n):
        async def work():
            for i in range(3):
                await add(f"{n}-{i}")
                yield {"i": i}

        return arc.relay.stream(work())

    async def only_reads(n):
        async def work():
            for _ in range(2):
                yield {"count": await arc.relay.count("trialorder", {})}

        return arc.relay.stream(work())

    async def calls_a_stream(n):
        await arc.relay.call(api_names["ok"], n=n)
        await refused()

    for fn in (ok, fails, row_by_row, generator, only_reads, calls_a_stream):
        arc.relay.whitelist(roles=["Guest"], methods=["GET", "POST"])(fn)
        api_names[fn.__name__] = next(w.name for w in arc.relay.whitelisted() if w.fn is fn)


async def call(name, n, *, method="POST", leave_after=None, on_part=None):
    """[status, part, part, ...]; after each part, what `on_part()` returned. `leave_after` parts the client is gone."""
    got = []
    parts = 0
    asked = False

    async def receive():
        nonlocal asked
        if asked:
            await asyncio.sleep(3600)
        asked = True
        return {"type": "http.request", "body": json.dumps({"n": n}).encode(), "more_body": False}

    async def send(message):
        nonlocal parts
        if message["type"] == "http.response.start":
            got.append(message["status"])
        elif message.get("body"):
            got.append(json.loads(message["body"]))
            parts += 1
            if on_part:
                got.append(await on_part())
            if parts == leave_after:
                raise OSError("the client left")

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "http",
        "path": "/api/v1/" + api_names[name], "raw_path": b"", "query_string": f"n={n}".encode() if method == "GET" else b"",
        "headers": [(b"content-type", b"application/json"), (b"host", b"127.0.0.1")],
        "client": ("198.18.9.1", 1), "server": ("127.0.0.1", 8001),
    }  # fmt: skip
    try:
        await asyncio.wait_for(arc.gateway(scope, receive, send), 20)
    except Exception as exc:  # noqa: BLE001 - how the answer ended is part of the result
        got.append(type(exc).__name__)
    return got


async def main(check):
    register_functions()

    got = await call("ok", "s1", on_part=lambda: orders("s1"))
    check("progress first, 'done' only once saved", got == [200, {"event": "saved", "i": 1}, [], {"done": True}, ["a", "b"]], got)
    got = await call("fails", "s2"), await orders("s2")
    check("fails half-way: nothing saved", got[1] == [], got)
    got = await call("row_by_row", "s3")
    sent = [part["i"] for part in got if isinstance(part, dict) and "i" in part]
    check("new_transaction a row: the rows before the failure are kept", (await orders("s3"), sent) == (["0", "1", "2"], [0, 1, 2]), got)
    got = await call("ok", "s4", leave_after=1)
    await asyncio.sleep(1.2)
    check("the client leaves: the work still ends and is saved", await orders("s4") == ["a", "b"], got)
    got = await call("generator", "s5")
    check("a generator that writes: saved at the end", await orders("s5") == ["0", "1", "2"], got)
    got = await call("generator", "s6", leave_after=2)
    await asyncio.sleep(0.3)
    check("a generator whose client leaves: undone", await orders("s6") == [], got)
    got = [(await call(name, "s7", method="GET"))[0] for name in ("row_by_row", "ok", "generator")]
    check("GET streams save nothing, new_transaction or not", (got, await orders("s7")) == ([200] * 3, []), got)
    got = await call("calls_a_stream", "s8")
    check("a function that runs a stream and then fails: all undone", await orders("s8") == [], got)
    got = await call("only_reads", "s9", on_part=open_transactions)
    check("a stream that only reads holds no transaction", got[2::2] == [0, 0], got)
    check("no connection is left in a transaction", await open_transactions() == 0)


run_checks(main)
