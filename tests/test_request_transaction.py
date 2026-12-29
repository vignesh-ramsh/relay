"""One API call, job or stream, one transaction, against a scratch PostgreSQL (ARC_TEST_PG_DSN; skipped otherwise).

Point ARC_TEST_PG_DSN at an EMPTY scratch database: this test creates and drops `t_req` and `_job_log` in it.

What matters: everything an API function writes is saved together or not at all, the jobs it queued included (same
transaction, not merely "afterwards"); new_transaction=True stands on its own; tasks of one call share the connection
safely; a lock is kept until the rows written under it can be seen."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import arc
from relay.reads import _changes_data

DSN = os.environ.get("ARC_TEST_PG_DSN")
needs_pg = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


async def a_job(value):
    return value


class FakePgdb:
    def __init__(self, pool):
        self._pool = pool

    def schema(self, table):
        return SimpleNamespace(table=table, fields=[], unique_together=[], columns_by_name=dict.fromkeys(["id", "name"]))

    def ref_columns(self):
        return {}

    @asynccontextmanager
    async def acquire(self):
        async with self._pool.acquire() as conn:
            yield conn

    async def insert(self, table, data, *, created_by=None, conn=None):
        marks = ", ".join(f"${i + 1}" for i in range(len(data)))
        columns = ", ".join(f'"{c}"' for c in data)
        return dict(await conn.fetchrow(f'INSERT INTO "{table}" ({columns}) VALUES ({marks}) RETURNING *', *data.values()))

    async def insert_many(self, table, rows, *, created_by=None, conn=None):
        return [await self.insert(table, r, conn=conn) for r in rows]


@asynccontextmanager
async def _relay(monkeypatch):
    import asyncpg
    from relay import RelayProvider

    async def init(conn):
        await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")

    monkeypatch.setattr(arc, "tz", SimpleNamespace(utcnow=lambda: datetime.now(timezone.utc)), raising=False)
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=8, init=init)
    try:
        await pool.execute(
            "DROP TABLE IF EXISTS t_req, _job_log; "
            "CREATE TABLE t_req (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), name text UNIQUE, "
            "tx text DEFAULT pg_current_xact_id()::text); "
            "CREATE TABLE _job_log (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), task_name text, queue text, "
            "executor text, job_type text, queued_by text, status text, payload jsonb, queued_at timestamptz, "
            "request_id text, triggered_by text, tx text DEFAULT pg_current_xact_id()::text)"
        )
        pgdb = FakePgdb(pool)
        kernel = SimpleNamespace(get=lambda name: pgdb, has=lambda name: False, current_plugin=lambda: None)
        relay = RelayProvider(kernel, lock_timeout=0.3)
        relay.dispatched = []

        async def dispatch(fn, args, kwargs, *, row, stored=None):
            relay.dispatched.append((args, stored))

        relay._dispatch_durable_fallback = dispatch
        relay.names = lambda: _names(pool)
        yield relay, pool
    finally:
        await pool.execute("DROP TABLE IF EXISTS t_req, _job_log")
        await pool.close()


async def _names(pool):
    return [r["name"] for r in await pool.fetch("SELECT name FROM t_req ORDER BY name")]


@needs_pg
def test_all_of_a_call_or_none_of_it(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, pool):
            async with relay._request_transaction():
                await relay.save("t_req", {"name": "a"})
                assert await relay.names() == []  # nobody else sees it yet
                await relay.save("t_req", {"name": "b"})
            assert await relay.names() == ["a", "b"]

            with pytest.raises(ValueError):
                async with relay._request_transaction():
                    await relay.sql("INSERT INTO t_req (name) VALUES ('c')")
                    await relay.save("t_req", {"name": "d"})
                    await relay.save("t_req", {"name": "own"}, new_transaction=True)
                    raise ValueError
            assert await relay.names() == ["a", "b", "own"]

            async with relay._request_transaction():  # an error the function handles costs only that write
                await relay.save("t_req", {"name": "e"})
                with pytest.raises(Exception):
                    await relay.save("t_req", {"name": "e"})
                with pytest.raises(Exception):
                    await relay.sql("SELECT 1/0")
                await asyncio.gather(*(relay.save("t_req", {"name": f"g{i}"}) for i in range(5)))
            assert await relay.names() == ["a", "b", "e", "g0", "g1", "g2", "g3", "g4", "own"]
            assert pool.get_size() - pool.get_idle_size() == 0  # every connection came back

    asyncio.run(run())


@needs_pg
@needs_pg
def test_every_kind_of_statement_is_undone_with_the_call(monkeypatch):
    """Each of them is the FIRST statement of its call, so nothing before it has opened the transaction."""
    statements = {
        "TRUNCATE": "TRUNCATE t_req",
        "CREATE": "CREATE TABLE t_req_made (id int)",
        "SELECT INTO": "SELECT * INTO t_req_made FROM t_req",
        "ALTER": "ALTER TABLE t_req ADD COLUMN extra int",
        "DO": "DO $$ BEGIN DELETE FROM t_req; END $$",
        "CALL": "CALL t_req_empty()",
        "EXPLAIN ANALYZE": "EXPLAIN ANALYZE DELETE FROM t_req",
    }

    async def run():
        async with _relay(monkeypatch) as (relay, pool):
            await pool.execute("DROP TABLE IF EXISTS t_req_made")
            await pool.execute("CREATE OR REPLACE PROCEDURE t_req_empty() LANGUAGE sql AS 'DELETE FROM t_req'")
            await relay.save("t_req", {"name": "kept"})
            for name, statement in statements.items():
                await pool.expire_connections()  # one that prepared a statement for a changed table refuses to run it
                with pytest.raises(ValueError):
                    async with relay._request_transaction():
                        await relay.sql(statement)
                        await relay.save("t_req", {"name": "undone"})
                        raise ValueError
                assert await _names(pool) == ["kept"], name
                assert await pool.fetchval("SELECT to_regclass('t_req_made')") is None, name
                columns = "SELECT count(*) FROM information_schema.columns WHERE table_name = 't_req'"
                assert await pool.fetchval(columns) == 3, name
            async with relay._request_transaction():  # and saved with a call that ends well
                await relay.sql("TRUNCATE t_req")
            assert await _names(pool) == []

    asyncio.run(run())


@needs_pg
def test_a_statement_that_needs_no_transaction_can_still_run(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, _pool):
            async with relay._request_transaction():
                await relay.save("t_req", {"name": "a"})
                with pytest.raises(Exception, match="VACUUM cannot run inside a transaction block"):
                    await relay.sql("VACUUM pg_class")
                await relay.sql("VACUUM pg_class", new_transaction=True)
            assert await relay.names() == ["a"]
            await relay.sql("VACUUM pg_class")  # outside a call there is no transaction to be part of

    asyncio.run(run())


def test_a_job_is_saved_by_the_transaction_that_queued_it(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, pool):
            same = (
                "SELECT count(*) FROM _job_log j JOIN t_req t ON t.tx = j.tx "  # one transaction wrote both
                "WHERE t.name = $1 AND j.payload->'args'->>0 = $1"
            )
            async with relay._request_transaction():
                await relay.save("t_req", {"name": "api"})
                assert await asyncio.wait_for(relay.enqueue(a_job, "api"), 1) is None  # nothing to wait for
            assert await pool.fetchval(same, "api") == 1

            async def queue_it(ctx):
                relay.enqueue(a_job, ctx.new["name"])
                if ctx.new["name"] == "refused":
                    raise ValueError

            relay._hooks[("t_req", "after_save")] = [queue_it]
            await relay.save("t_req", {"name": "hook"})  # no API call around it: a job, the CLI
            assert await pool.fetchval(same, "hook") == 1

            async with relay._request_transaction():  # a hook's job goes with the write that fired it
                await relay.save("t_req", {"name": "kept"})
                with pytest.raises(ValueError):
                    await relay.save("t_req", {"name": "refused"})
            with pytest.raises(ValueError):
                async with relay._request_transaction():
                    relay.enqueue(a_job, "before any write")
                    raise ValueError
            await asyncio.sleep(0.05)
            assert [args for args, _ in relay.dispatched] == [("api",), ("hook",), ("kept",)]
            assert all(stored["id"] for _, stored in relay.dispatched)  # so none is inserted twice
            assert await pool.fetchval("SELECT count(*) FROM _job_log") == 3

            async def refuse(*args, **kwargs):
                raise OSError("no job table")

            relay._psqldb.insert_many = refuse
            with pytest.raises(OSError):
                await relay.save("t_req", {"name": "without its job"})
            assert "without its job" not in await relay.names()

    asyncio.run(run())


@needs_pg
def test_hooks_and_callbacks_follow_the_commit(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, _pool):
            seen = []

            async def after_commit(ctx):
                seen.append((ctx.new["name"], ctx.new["name"] in await relay.names()))

            async def on_rollback(ctx):
                seen.append((ctx.payload["name"], "rolled back"))

            async def callback():
                seen.append("callback")

            relay._hooks[("t_req", "after_commit")] = [after_commit]
            relay._hooks[("t_req", "on_rollback")] = [on_rollback]
            async with relay._request_transaction():
                assert await relay.on_commit(callback) is False  # nothing written yet: nothing to wait for
                await relay.save("t_req", {"name": "a"})
                assert await relay.on_commit(callback) is True
                assert seen == []
            assert seen == ["callback", ("a", True)]
            seen.clear()
            with pytest.raises(ValueError):
                async with relay._request_transaction():
                    await relay.save("t_req", {"name": "b"})
                    await relay.on_commit(callback)
                    raise ValueError
            assert seen == [("b", "rolled back")]

    asyncio.run(run())


@needs_pg
def test_two_tasks_of_a_call_that_wait_for_each_other(monkeypatch):
    """One is inside a save (it has the call's connection) and wants the lock; the other has the lock and wants to
    save. The first gives up, the second goes on."""
    from relay import RelayError

    async def run():
        async with _relay(monkeypatch) as (relay, _pool):
            for wait, longest in ((0.4, 2), (0, 0.3)):
                locked, connected = asyncio.Event(), asyncio.Event()

                async def saves_and_wants_the_lock():
                    async with relay._connection(write=True):
                        connected.set()
                        await locked.wait()
                        async with relay.lock("x", timeout=wait):
                            pass

                async def has_the_lock_and_saves():
                    async with relay.lock("x"):
                        locked.set()
                        await connected.wait()
                        await relay.save("t_req", {"name": f"saved {wait}"})
                        return "saved"

                async def both():
                    async with relay._request_transaction():
                        return await asyncio.gather(
                            saves_and_wants_the_lock(), has_the_lock_and_saves(), return_exceptions=True
                        )

                refused, saved = await asyncio.wait_for(both(), longest + 3)
                assert isinstance(refused, RelayError) and (refused.status, refused.code) == (409, "busy")
                assert saved == "saved"
            assert await relay.names() == ["saved 0", "saved 0.4"]
            assert relay._local_locks == {}

    asyncio.run(run())


@needs_pg
def test_waits_inside_a_call_end(monkeypatch):
    from relay import RelayError

    async def run():
        async with _relay(monkeypatch) as (relay, _pool):
            inside = 0

            async def one_at_most():
                nonlocal inside
                async with relay._request_transaction():
                    async with relay.lock("cap"):
                        if (await relay.sql("SELECT count(*) AS n FROM t_req"))[0]["n"] == 0:
                            await relay.save("t_req", {"name": f"n{inside}"})
                            inside += 1
                    async with relay.lock("cap"):  # its own lock again: kept, not waited for
                        pass
                    await asyncio.sleep(0.05)  # still not committed: the next one must still be waiting

            await asyncio.gather(*(one_at_most() for _ in range(4)))
            assert len(await relay.names()) == 1
            assert relay._local_locks == {}

            with pytest.raises(RelayError) as busy:  # its own changed row, on another connection
                async with relay._request_transaction():
                    await relay.sql("UPDATE t_req SET name = 'x'")
                    await relay.sql("UPDATE t_req SET name = 'y'", new_transaction=True)
            assert busy.value.status == 409

    asyncio.run(run())


@needs_pg
def test_a_job_is_one_transaction(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, pool):
            relay._job_timeout_seconds = lambda: 0.3

            async def good():
                await relay.save("t_req", {"name": "a"})
                await relay.save("t_req", {"name": "b"})
                return "result"

            async def bad():
                await relay.save("t_req", {"name": "progress"}, new_transaction=True)
                await relay.save("t_req", {"name": "c"})
                relay.enqueue(a_job, "never")
                raise ValueError

            async def slow():
                await relay.save("t_req", {"name": "d"})
                await asyncio.sleep(5)

            assert await relay._run_with_job_deadline(good) == "result"
            with pytest.raises(ValueError):
                await relay._run_with_job_deadline(bad)
            with pytest.raises(TimeoutError):
                await relay._run_with_job_deadline(slow)
            await relay.wait_for_enqueued()
            assert await relay.names() == ["a", "b", "progress"]
            assert relay.dispatched == []
            assert pool.get_size() - pool.get_idle_size() == 0

            async with relay._request_transaction():  # one run started inside another stands on its own
                await relay.save("t_req", {"name": "outer"})
                await relay.run_in_transaction(lambda: relay.save("t_req", {"name": "inner"}))
                assert await relay.names() == ["a", "b", "inner", "progress"]

    asyncio.run(run())


@needs_pg
def test_a_streams_work_is_one_transaction(monkeypatch):
    async def run():
        async with _relay(monkeypatch) as (relay, pool):

            async def work(*names, fail=False):
                for name in names:
                    await relay.save("t_req", {"name": name})
                    await relay.publish("saved", name=name)
                    await asyncio.sleep(0.02)
                if fail:
                    raise ValueError
                return "done"

            seen = []
            async for item in relay.stream(work("a", "b")):
                seen.append((item if item == "done" else item["name"], await relay.names()))
            assert seen == [("a", []), ("b", []), ("done", ["a", "b"])]  # the last item means "saved"

            with pytest.raises(ValueError):
                async for _ in relay.stream(work("c", fail=True)):
                    pass
            assert await relay.names() == ["a", "b"]

            stream = relay.stream(work("d", "e"))  # the client leaves after one message: the work goes on
            await stream.__anext__()
            await stream.aclose()
            await asyncio.gather(*relay._background_tasks)
            assert await relay.names() == ["a", "b", "d", "e"]

            with pytest.raises(ValueError):  # run by arc.relay.call() inside something else: part of that
                async with relay._request_transaction():
                    async for _ in relay.stream(work("f")):
                        pass
                    raise ValueError
            assert await relay.names() == ["a", "b", "d", "e"]
            assert pool.get_size() - pool.get_idle_size() == 0

    asyncio.run(run())


@pytest.mark.parametrize(
    ("statement", "writes"),
    [
        ("SELECT updated_at FROM t", False),
        ("WITH a AS (SELECT updated_by FROM t) SELECT * FROM a", False),
        ("-- note\n  update t SET a = 1", True),
        ("/* x */ INSERT INTO t VALUES (1)", True),
        ("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", True),
        ("SELECT id FROM t WHERE a = 1\n ORDER BY id FOR UPDATE", True),
        ("select id from t for no key update skip locked", True),
        ("SELECT 'waiting for updates' FROM t", False),
        ("(SELECT 1) UNION (SELECT 2)", False),
        ("/* a */ -- b\nVALUES (1)", False),
        ("SHOW lock_timeout", False),
        ("TABLE t", False),
        ("EXPLAIN SELECT 1", False),
        ("EXPLAIN (ANALYZE) DELETE FROM t", True),
        ("SELECT * INTO copy FROM t", True),
        ("SELECT id FROM t FOR SHARE", True),
        ("SELECT id FROM t FOR KEY SHARE", True),
        ("SELECT pg_advisory_xact_lock(1)", True),
        ("SELECT pg_try_advisory_xact_lock_shared(1)", True),
        ("TRUNCATE t", True),
        ("CALL close_the_month()", True),
        ("CREATE TABLE copy (id int)", True),
        ("ALTER TABLE t ADD note text", True),
        ("REFRESH MATERIALIZED VIEW totals", True),
        ("DO $$ BEGIN DELETE FROM t; END $$", True),
        ("LOCK TABLE t", True),
        ("COPY t FROM STDIN", True),
    ],
)
def test_which_raw_sql_counts_as_a_write(statement, writes):
    assert _changes_data(statement) is writes
