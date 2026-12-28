"""Three waits that could never end now fail fast instead.

1. Awaiting the Task from enqueue() inside the write that queued it raises RuntimeError.
2. A new_transaction=True write, started from a hook, on a row the outer write already changed: 409 busy
   after the lock timeout (needs a scratch PostgreSQL in ARC_TEST_PG_DSN; skipped otherwise — this test creates
   and drops the table `t_hang`).
3. arc.relay.lock(): taking a lock the same task already holds raises RuntimeError, and without redix the
   `timeout` is now enforced (409 lock_timeout)."""

import asyncio
import os
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

DSN = os.environ.get("ARC_TEST_PG_DSN")


async def queued_job(value):
    """Module-level with JSON-safe arguments, so enqueue() takes the durable path, which waits for the write."""
    return value


def _provider(pgdb=None, lock_timeout=5.0):
    from relay import RelayProvider

    kernel = SimpleNamespace(get=lambda name: pgdb, has=lambda name: False, current_plugin=lambda: None)
    return RelayProvider(kernel, lock_timeout=lock_timeout)


# --------------------------------------------------------------------------------------------------- enqueue()


def test_awaiting_an_enqueued_task_inside_its_own_write_raises_instead_of_hanging():
    from relay.ambient import PostcommitWaiters, _postcommit_waiters

    async def run():
        relay = _provider()
        waiters = PostcommitWaiters()
        token = _postcommit_waiters.set(waiters)  # what a write's _postcommit_scope does
        try:
            task = relay.enqueue(queued_job, 1)
            assert relay.in_write_transaction()
            with pytest.raises(RuntimeError, match="inside the write that queued it"):
                await asyncio.wait_for(_await(task), 2)
        finally:
            _postcommit_waiters.reset(token)
        # The write rolled back: the job is dropped, never dispatched, and the Task ends cleanly.
        waiters.resolved = True
        for fut in waiters:
            fut.set_result(False)
        assert await asyncio.wait_for(task, 2) is None

    async def _await(task):
        return await task

    asyncio.run(run())


def test_awaiting_an_enqueued_task_outside_any_write_is_unchanged():
    from relay.ambient import PostcommitWaiters, _postcommit_waiters

    async def run():
        relay = _provider()
        waiters = PostcommitWaiters()
        token = _postcommit_waiters.set(waiters)
        task = relay.enqueue(queued_job, 1)
        _postcommit_waiters.reset(token)
        # Awaited from somewhere that is not that write (an after_commit hook, another request): it just
        # waits for the write, as before. Here the write rolls back, so the job is dropped.
        waiter = asyncio.ensure_future(_await(task))
        await asyncio.sleep(0.05)
        assert not waiter.done()
        waiters.resolved = True
        for fut in waiters:
            fut.set_result(False)
        assert await asyncio.wait_for(waiter, 2) is None

    async def _await(task):
        return await task

    asyncio.run(run())


# ---------------------------------------------------------------------------------------------------- lock()


def test_taking_the_same_lock_twice_in_one_task_raises():
    async def run():
        relay = _provider()
        async with relay.lock("a", timeout=5):
            with pytest.raises(RuntimeError, match="already held by this same task"):
                async with relay.lock("a", timeout=5):
                    pass
            async with relay.lock("b", timeout=5):  # a different name is fine
                pass
        async with relay.lock("a", timeout=5):  # and the name is free again afterwards
            pass
        assert relay._local_locks == {}

    asyncio.run(run())


def test_local_lock_timeout_is_enforced():
    from relay import RelayError

    async def run():
        relay = _provider()
        holding, release = asyncio.Event(), asyncio.Event()

        async def holder():
            async with relay.lock("busy", timeout=5):
                holding.set()
                await release.wait()

        task = asyncio.create_task(holder())
        await holding.wait()

        started = time.monotonic()
        with pytest.raises(RelayError) as waited:
            async with relay.lock("busy", timeout=0.2):
                pass
        assert waited.value.status == 409 and waited.value.code == "busy"
        assert 0.15 < time.monotonic() - started < 2

        with pytest.raises(RelayError, match="right now"):
            async with relay.lock("busy", timeout=0):
                pass

        release.set()
        await task
        async with relay.lock("busy", timeout=0):  # free: timeout=0 takes it at once
            pass
        assert relay._local_locks == {}

    asyncio.run(run())


def test_another_task_still_waits_its_turn():
    async def run():
        relay = _provider()
        order = []

        async def worker(name, hold):
            async with relay.lock("shared", timeout=5):
                order.append(name)
                await asyncio.sleep(hold)

        await asyncio.gather(worker("first", 0.1), worker("second", 0))
        assert order == ["first", "second"]

    asyncio.run(run())


# ------------------------------------------------------------------------------- new_transaction inside a hook


class FakePgdb:
    def __init__(self, pool):
        self._pool = pool

    def schema(self, table):
        return SimpleNamespace(table=table, fields=[], unique_together=[], columns_by_name=dict.fromkeys(["id", "title", "note"]))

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


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_new_transaction_write_on_the_outer_writes_row_fails_instead_of_hanging():
    import asyncpg
    from relay import RelayError

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=2, max_size=2)
        try:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_hang")
                await conn.execute(
                    "CREATE TABLE t_hang (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), title text, note text)"
                )
                row_id = await conn.fetchval("INSERT INTO t_hang (title) VALUES ('first') RETURNING id")
            relay = _provider(FakePgdb(pool), lock_timeout=0.3)

            async def touch_same_row(ctx):
                # The outer write has already updated this row and holds it until it commits.
                await relay.save("t_hang", {"id": row_id, "note": "from hook"}, new_transaction=True)

            relay._hooks[("t_hang", "after_save")] = [touch_same_row]
            started = time.monotonic()
            with pytest.raises(RelayError) as refused:
                await asyncio.wait_for(relay.save("t_hang", {"id": row_id, "title": "second"}), 10)
            assert refused.value.status == 409 and refused.value.code == "busy"
            assert time.monotonic() - started < 3

            relay._hooks.clear()
            async with pool.acquire() as conn:
                # the hook's error rolled the outer write back, so nothing changed
                assert await conn.fetchval("SELECT title FROM t_hang WHERE id = $1", row_id) == "first"
            # the limit never stays on a pooled connection
            async with pool.acquire() as a, pool.acquire() as b:
                assert await a.fetchval("SHOW lock_timeout") == "0"
                assert await b.fetchval("SHOW lock_timeout") == "0"

            # A write that is not inside another one gets no limit at all: it still waits for a slow holder.
            async def hold_then_release():
                async with pool.acquire() as conn, conn.transaction():
                    await conn.execute("UPDATE t_hang SET note = 'held' WHERE id = $1", row_id)
                    await asyncio.sleep(0.8)

            holder = asyncio.create_task(hold_then_release())
            await asyncio.sleep(0.1)
            saved = await relay.save("t_hang", {"id": row_id, "title": "waited"}, new_transaction=True, output=["title"])
            await holder
            assert saved["title"] == "waited"
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_hang")
            await pool.close()

    asyncio.run(run())
