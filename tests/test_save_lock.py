"""save(..., lock=True): Postgres row locking, against a scratch PostgreSQL (ARC_TEST_PG_DSN); skipped otherwise.

Point ARC_TEST_PG_DSN at an EMPTY scratch database: this test creates and drops the table `t_doc` in it.

What matters here: a second writer is turned away with a 409 (never a hang, never a 500) when it cannot get the row in
time; a writer that does wait works on the row the first one left (its hooks' ctx.old is fresh); and the lock timeout it
sets on the connection never outlives the save."""

import asyncio
import os
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

DSN = os.environ.get("ARC_TEST_PG_DSN")

pytestmark = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


class FakePgdb:
    """Just enough of pgdb for save(id=...) and plain inserts on one table, over a real asyncpg pool: relay's own
    locking and transaction code is what is under test, not pgdb's validation."""

    def __init__(self, pool):
        self._pool = pool

    def schema(self, table):
        if table != "t_doc":
            raise KeyError(table)
        return SimpleNamespace(table=table, fields=[], unique_together=[], columns_by_name=dict.fromkeys(["id", "title", "version"]))

    @asynccontextmanager
    async def acquire(self):
        async with self._pool.acquire() as conn:
            yield conn

    async def get(self, table, id, *, conn=None):
        row = await conn.fetchrow(f'SELECT * FROM "{table}" WHERE id = $1', id)
        return dict(row) if row else None

    async def update(self, table, id, data, *, updated_by=None, conn=None):
        cols = list(data)
        sets = ", ".join(f'"{c}" = ${i + 2}' for i, c in enumerate(cols))
        row = await conn.fetchrow(
            f'UPDATE "{table}" SET {sets} WHERE id = $1 RETURNING *', id, *[data[c] for c in cols]
        )
        return dict(row) if row else None

    async def insert(self, table, data, *, created_by=None, conn=None):
        cols = list(data)
        marks = ", ".join(f"${i + 1}" for i in range(len(cols)))
        row = await conn.fetchrow(
            f'INSERT INTO "{table}" ({", ".join(cols)}) VALUES ({marks}) RETURNING *', *[data[c] for c in cols]
        )
        return dict(row) if row else None


    async def get_many(self, table, ids, *, conn=None):
        rows = await conn.fetch(f'SELECT * FROM "{table}" WHERE id = ANY($1::uuid[])', list(ids))
        return [dict(r) for r in rows]

    async def update_many(self, table, updates, *, updated_by=None, conn=None):
        return [await self.update(table, u["id"], u["data"], updated_by=updated_by, conn=conn) for u in updates]

    async def insert_many(self, table, rows, *, created_by=None, conn=None):
        return [await self.insert(table, r, created_by=created_by, conn=conn) for r in rows]

    async def soft_delete(self, table, id, *, deleted_by=None, conn=None):
        await conn.execute(f'DELETE FROM "{table}" WHERE id = $1', id)

    async def soft_delete_many(self, table, ids, *, deleted_by=None, conn=None):
        await conn.execute(f'DELETE FROM "{table}" WHERE id = ANY($1::uuid[])', list(ids))


def _provider(pool, lock_timeout=5.0):
    from relay import RelayProvider

    kernel = SimpleNamespace(get=lambda name: FakePgdb(pool), has=lambda name: False)
    return RelayProvider(kernel, lock_timeout=lock_timeout)


_HOLDS: list = []  # (release event, task) of every holder still running, so cleanup can free them


async def _release_all():
    """A failing test must not leave a holder keeping its row lock: the DROP TABLE in `finally` would wait for it forever."""
    for release, task in _HOLDS:
        release.set()
    for release, task in _HOLDS:
        await asyncio.gather(task, return_exceptions=True)
    _HOLDS.clear()


async def _hold(pool, doc_id, *, then_set_version=None):
    """Another writer: takes the row lock in its own transaction and keeps it until `release` is set. Returns
    (release event, task). With `then_set_version`, it changes the row just before committing."""
    locked, release = asyncio.Event(), asyncio.Event()

    async def run():
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.fetchval('SELECT 1 FROM "t_doc" WHERE id = $1 FOR UPDATE', doc_id)
                locked.set()
                await release.wait()
                if then_set_version is not None:
                    await conn.execute('UPDATE "t_doc" SET version = $2 WHERE id = $1', doc_id, then_set_version)

    task = asyncio.create_task(run())
    _HOLDS.append((release, task))
    await asyncio.wait_for(locked.wait(), 5)
    return release, task


def test_save_lock():
    import asyncpg
    from relay import RelayError
    from relay.query import QueryError

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=8)
        try:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
                await conn.execute(
                    "CREATE TABLE t_doc (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), title text, version int DEFAULT 0)"
                )
                doc_id = await conn.fetchval("INSERT INTO t_doc (title) VALUES ('first') RETURNING id")
            relay = _provider(pool)

            # --- bad arguments are the caller's mistake, refused before anything is opened
            with pytest.raises(QueryError, match="lock=True"):
                await relay.save("t_doc", {"id": doc_id, "title": "x"}, lock_timeout=1)
            with pytest.raises(QueryError, match="negative"):
                await relay.save("t_doc", {"id": doc_id, "title": "x"}, lock=True, lock_timeout=-1)

            # --- free row: lock=True is just a normal save, and returns the row
            saved = await relay.save("t_doc", {"id": doc_id, "title": "unlocked"}, lock=True, output=["title"])
            assert saved["title"] == "unlocked"

            # --- lock_timeout=0: turned away at once, nothing written
            release, holder = await _hold(pool, doc_id)
            started = time.monotonic()
            with pytest.raises(RelayError) as refused:
                await relay.save("t_doc", {"id": doc_id, "title": "nope"}, lock=True, lock_timeout=0)
            assert refused.value.status == 409 and refused.value.code == "busy"
            assert time.monotonic() - started < 1.0

            # --- a short timeout: waits about that long, then the same 409
            started = time.monotonic()
            with pytest.raises(RelayError) as timed_out:
                await relay.save("t_doc", {"id": doc_id, "title": "nope"}, lock=True, lock_timeout=0.4)
            waited = time.monotonic() - started
            assert timed_out.value.code == "busy" and 0.3 < waited < 2.0

            # --- no lock_timeout given: the provider's setting is the limit
            quick = _provider(pool, lock_timeout=0.3)
            started = time.monotonic()
            with pytest.raises(RelayError) as by_setting:
                await quick.save("t_doc", {"id": doc_id, "title": "nope"}, lock=True)
            assert by_setting.value.code == "busy" and time.monotonic() - started < 2.0

            release.set()
            await holder
            async with pool.acquire() as conn:
                assert await conn.fetchval("SELECT title FROM t_doc WHERE id = $1", doc_id) == "unlocked"

            # --- waiting works, and the waiter's hooks see the row AS THE FIRST WRITER LEFT IT
            seen = {}

            async def remember_old(ctx):
                seen["version"] = ctx.old["version"]

            relay._hooks[("t_doc", "before_save")] = [remember_old]

            release, holder = await _hold(pool, doc_id, then_set_version=100)
            waiter = asyncio.create_task(
                relay.save("t_doc", {"id": doc_id, "title": "second"}, lock=True, lock_timeout=5, output=["title"])
            )
            await asyncio.sleep(0.3)
            assert not waiter.done()  # still waiting, not failed
            release.set()
            await holder
            result = await asyncio.wait_for(waiter, 5)
            assert result["title"] == "second"
            assert seen["version"] == 100  # fresh: read after the wait

            # control: the same race WITHOUT lock=True reads ctx.old before it waits, so it is stale
            async with pool.acquire() as conn:
                await conn.execute("UPDATE t_doc SET version = 0 WHERE id = $1", doc_id)
            release, holder = await _hold(pool, doc_id, then_set_version=200)
            plain = asyncio.create_task(relay.save("t_doc", {"id": doc_id, "title": "third"}))
            await asyncio.sleep(0.3)
            release.set()
            await holder
            await asyncio.wait_for(plain, 5)
            assert seen["version"] == 0  # stale, which is what lock=True fixes
            relay._hooks.clear()

            # --- a row that is not there is a missing row, not a lock problem
            with pytest.raises(QueryError, match="no row"):
                await relay.save(
                    "t_doc", {"id": "00000000-0000-0000-0000-000000000000", "title": "x"}, lock=True
                )

            # --- an insert has no row to lock: lock=True changes nothing about it
            created = await relay.save("t_doc", {"title": "brand new"}, lock=True, output=["title"])
            assert created["title"] == "brand new"

            # --- the same transaction asking again for a row it holds never waits (a hook's nested save)
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await relay._lock_row(conn, "t_doc", doc_id, 0)
                    # same ambient connection, as a hook's nested call would have
                    from relay import _active_conn

                    token = _active_conn.set(conn)
                    try:
                        nested = await relay.save(
                            "t_doc", {"id": doc_id, "title": "nested"}, lock=True, lock_timeout=0, output=["title"]
                        )
                    finally:
                        _active_conn.reset(token)
                    assert nested["title"] == "nested"

            # --- the timeout a lock sets is put back: it must not leak into the rest of an outer write
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("SELECT set_config('lock_timeout', '7s', true)")
                    from relay import _active_conn

                    token = _active_conn.set(conn)
                    try:
                        await relay.save("t_doc", {"id": doc_id, "title": "kept"}, lock=True, lock_timeout=1)
                    finally:
                        _active_conn.reset(token)
                    assert await conn.fetchval("SELECT current_setting('lock_timeout')") == "7s"
        finally:
            await _release_all()
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
            await pool.close()

    asyncio.run(run())


async def _fresh_table(pool, n=3):
    async with pool.acquire() as conn:
        await conn.execute("DROP TABLE IF EXISTS t_doc")
        await conn.execute(
            "CREATE TABLE t_doc (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), title text, version int DEFAULT 0)"
        )
        return [await conn.fetchval("INSERT INTO t_doc (title) VALUES ($1) RETURNING id", f"row{i}") for i in range(n)]


def test_delete_lock():
    import asyncpg
    from relay import RelayError
    from relay.query import QueryError

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=8)
        try:
            ids = await _fresh_table(pool, 3)
            relay = _provider(pool)

            with pytest.raises(QueryError, match=r"delete\(\).*lock=True"):
                await relay.delete("t_doc", ids[0], lock_timeout=1)

            # turned away at once while someone else has the row; nothing deleted
            release, holder = await _hold(pool, ids[0])
            with pytest.raises(RelayError) as refused:
                await relay.delete("t_doc", ids[0], lock=True, lock_timeout=0)
            assert refused.value.status == 409 and refused.value.code == "busy"
            release.set()
            await holder
            async with pool.acquire() as conn:
                assert await conn.fetchval("SELECT count(*) FROM t_doc WHERE id = $1", ids[0]) == 1

            # waits for the other writer, and its before_delete hook sees what that writer left
            seen = {}

            async def remember_old(ctx):
                seen["version"] = ctx.old["version"]

            relay._hooks[("t_doc", "before_delete")] = [remember_old]
            release, holder = await _hold(pool, ids[0], then_set_version=100)
            waiter = asyncio.create_task(relay.delete("t_doc", ids[0], lock=True, lock_timeout=5))
            await asyncio.sleep(0.3)
            assert not waiter.done()
            release.set()
            await holder
            await asyncio.wait_for(waiter, 5)
            assert seen["version"] == 100
            async with pool.acquire() as conn:
                assert await conn.fetchval("SELECT count(*) FROM t_doc WHERE id = $1", ids[0]) == 0
            relay._hooks.clear()

            # a free row: lock=True is just a delete
            await relay.delete("t_doc", ids[1], lock=True)
            async with pool.acquire() as conn:
                assert await conn.fetchval("SELECT count(*) FROM t_doc") == 1
        finally:
            await _release_all()
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
            await pool.close()

    asyncio.run(run())


def test_save_many_lock():
    import asyncpg
    from relay import RelayError
    from relay.query import QueryError

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=12)
        try:
            a, b, c = await _fresh_table(pool, 3)
            relay = _provider(pool)

            with pytest.raises(QueryError, match=r"save_many\(\).*lock=True"):
                await relay.save_many("t_doc", [{"id": a, "title": "x"}], lock_timeout=1)
            with pytest.raises(QueryError, match="negative"):
                await relay.save_many("t_doc", [{"id": a, "title": "x"}], lock=True, lock_timeout=-1)

            # a free batch, mixing updates and an insert
            out = await relay.save_many(
                "t_doc", [{"id": a, "title": "A1"}, {"title": "new"}, {"id": b, "title": "B1"}], lock=True, output=["title"]
            )
            assert sorted(r["title"] for r in out["rows"]) == ["A1", "B1", "new"]

            # ONE row of the batch is held by someone else: the WHOLE batch is turned away, nothing written
            # (the held row is the one that sorts LAST: locks are taken in id order, so a lock step that only
            # looked at the first row would miss it. A regression fails by timing out, not by hanging.)
            release, holder = await _hold(pool, max(a, b, c))
            with pytest.raises(RelayError) as refused:
                await asyncio.wait_for(
                    relay.save_many(
                        "t_doc",
                        [{"id": a, "title": "A2"}, {"id": b, "title": "B2"}, {"id": c, "title": "C2"}, {"title": "extra"}],
                        lock=True,
                        lock_timeout=0,
                    ),
                    3,
                )
            assert refused.value.status == 409 and refused.value.code == "busy"
            async with pool.acquire() as conn:
                titles = {r["id"]: r["title"] for r in await conn.fetch("SELECT id, title FROM t_doc")}
                assert titles[a] == "A1" and titles[b] == "B1" and titles[c] == "row2"
                assert "extra" not in titles.values()

            # a batch that waits sees the held row as its holder left it
            seen = {}

            async def remember_old(ctx):
                seen[ctx.old["id"]] = ctx.old["version"]

            relay._hooks[("t_doc", "before_save")] = [remember_old]
            release.set()
            await holder
            release, holder = await _hold(pool, b, then_set_version=100)
            waiter = asyncio.create_task(
                relay.save_many(
                    "t_doc",
                    [{"id": a, "title": "A3"}, {"id": b, "title": "B3"}],
                    lock=True,
                    lock_timeout=5,
                )
            )
            await asyncio.sleep(0.3)
            assert not waiter.done()
            release.set()
            await holder
            await asyncio.wait_for(waiter, 5)
            assert seen[b] == 100 and seen[a] == 0
            relay._hooks.clear()

            # two overlapping batches that list the same rows in OPPOSITE order must not deadlock
            for _ in range(15):
                first, second = await asyncio.wait_for(
                    asyncio.gather(
                        relay.save_many(
                            "t_doc",
                            [{"id": a, "title": "x"}, {"id": b, "title": "x"}, {"id": c, "title": "x"}],
                            lock=True,
                        ),
                        relay.save_many(
                            "t_doc",
                            [{"id": c, "title": "y"}, {"id": b, "title": "y"}, {"id": a, "title": "y"}],
                            lock=True,
                        ),
                    ),
                    20,
                )
                assert first["count"] == 3 and second["count"] == 3

            # a row asked for twice is still one lock
            out = await relay.save_many("t_doc", [{"id": a, "title": "p"}, {"id": a, "title": "q"}], lock=True)
            assert out["count"] == 1  # and one row, written once
        finally:
            await _release_all()
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
            await pool.close()

    asyncio.run(run())


def test_delete_many_lock():
    import asyncpg
    from relay import RelayError
    from relay.query import QueryError

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=12)
        try:
            a, b, c = await _fresh_table(pool, 3)
            relay = _provider(pool)

            with pytest.raises(QueryError, match=r"delete_many\(\).*lock=True"):
                await relay.delete_many("t_doc", [a], lock_timeout=1)
            with pytest.raises(QueryError, match="negative"):
                await relay.delete_many("t_doc", [a], lock=True, lock_timeout=-1)
            await relay.delete_many("t_doc", [], lock=True)  # nothing to do is still nothing to do

            async def count():
                async with pool.acquire() as conn:
                    return await conn.fetchval("SELECT count(*) FROM t_doc")

            # ONE row of the batch is held by someone else: the whole batch is turned away, nothing deleted.
            # (the held row sorts LAST: locks are taken in id order, so a lock step that only looked at the
            # first row would miss it; a regression fails by timing out)
            release, holder = await _hold(pool, max(a, b, c))
            with pytest.raises(RelayError) as refused:
                await asyncio.wait_for(relay.delete_many("t_doc", [a, b, c], lock=True, lock_timeout=0), 3)
            assert refused.value.status == 409 and refused.value.code == "busy"
            assert await count() == 3
            release.set()
            await holder

            # a batch that waits sees the held row as its holder left it
            seen = {}

            async def remember_old(ctx):
                seen[ctx.old["id"]] = ctx.old["version"]

            relay._hooks[("t_doc", "before_delete")] = [remember_old]
            release, holder = await _hold(pool, b, then_set_version=100)
            waiter = asyncio.create_task(relay.delete_many("t_doc", [a, b], lock=True, lock_timeout=5))
            await asyncio.sleep(0.3)
            assert not waiter.done()
            release.set()
            await holder
            await asyncio.wait_for(waiter, 5)
            assert seen[b] == 100 and seen[a] == 0
            assert await count() == 1
            relay._hooks.clear()

            # overlapping batches listing the same rows in OPPOSITE order must not deadlock
            for _ in range(10):
                async with pool.acquire() as conn:
                    ids = [await conn.fetchval("INSERT INTO t_doc (title) VALUES ('r') RETURNING id") for _ in range(3)]
                await asyncio.wait_for(
                    asyncio.gather(
                        relay.delete_many("t_doc", ids, lock=True),
                        relay.delete_many("t_doc", list(reversed(ids)), lock=True),
                    ),
                    20,
                )

            # a free batch is just a delete
            await relay.delete_many("t_doc", [c], lock=True)
            assert await count() == 0
        finally:
            await _release_all()
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
            await pool.close()

    asyncio.run(run())
