"""arc.relay.lock(): however it is held, and by whom, the wait for it ends with "busy". The locks are in Redis here, and
in this process in the second half."""

import asyncio
import sys
import time
from pathlib import Path

import arc
from arc.testing import run_checks

HOOK = """import arc

first = {}  # title of a note -> what to do before it is saved


@arc.relay.before_save
async def note(ctx):
    if ctx.doc["title"] in first:
        await first[ctx.doc["title"]]()
"""


async def refused(work):
    started = time.monotonic()
    try:
        await work
    except Exception as exc:  # noqa: BLE001 - what it was is what is checked
        return type(exc).__name__, getattr(exc, "status", None), getattr(exc, "code", None), time.monotonic() - started
    return "not refused", None, None, time.monotonic() - started


async def take(name, timeout, held=None, release=None):
    async with arc.relay.lock(name, timeout=timeout):
        if held is not None:
            held.set()
            await release.wait()
    return "taken"


async def busy(check, where):
    held, release = asyncio.Event(), asyncio.Event()
    holder = asyncio.create_task(take("a", 5, held, release))
    await held.wait()
    for timeout, longest in ((0.5, 1.5), (0, 0.4)):
        got = await refused(take("a", timeout))
        check(f"{where}: held by someone else, wait {timeout}", got[:3] == ("RelayError", 409, "busy") and got[3] < longest, got)
        async with arc.relay._request_transaction():
            got = await refused(take("a", timeout))
        check(f"{where}: the same in a call", got[:3] == ("RelayError", 409, "busy") and got[3] < longest, got)
    release.set()
    await holder
    check(f"{where}: free again", await take("a", 0) == "taken")
    got = await refused(fails_inside())
    check(f"{where}: an error inside the block stays what it is", got[0] == "LockError", got)
    check(f"{where}: and the lock is free", await take("a", 0) == "taken")


async def fails_inside():
    from redis.exceptions import LockError

    async with arc.relay.lock("a"):
        raise LockError("mine")


async def deadlock(check, where):
    """A hook that takes the lock which the task beside it holds, while that one waits to save."""
    locked, saving = asyncio.Event(), asyncio.Event()

    async def hook():
        saving.set()
        await locked.wait()
        await take("b", 1)

    first = next(m for name, m in sys.modules.items() if name.startswith("_arc_relay_hooks_") and name.endswith("_trialnote")).first
    first[f"{where} hook"] = hook

    async def holder():
        async with arc.relay.lock("b"):
            locked.set()
            await saving.wait()
            await arc.relay.save("trialnote", {"title": f"{where} holder"})

    async def call():
        async with arc.relay._request_transaction():
            return await asyncio.gather(
                refused(arc.relay.save("trialnote", {"title": f"{where} hook"})), holder(), return_exceptions=True
            )

    gave_up, saved = await asyncio.wait_for(call(), 15)
    check(f"{where}: the hook gives up", gave_up[:3] == ("RelayError", 409, "busy"), gave_up)
    titles = await arc.pgdb.fetch("select title from trialnote where title like $1", f"{where}%")
    check(f"{where}: the other one saves", saved is None and [r["title"] for r in titles] == [f"{where} holder"], (saved, titles))


async def main(check):
    folder = Path("lock_hooks")
    folder.mkdir()
    (folder / "TrialNote.py").write_text(HOOK)
    arc.relay.register_hooks(folder)
    check("in Redis", arc.relay._redix is not None)
    await busy(check, "redis")
    await deadlock(check, "redis")
    redix, arc.relay._redix = arc.relay._redix, None
    try:
        await busy(check, "local")
        await deadlock(check, "local")
    finally:
        arc.relay._redix = redix


run_checks(main)
