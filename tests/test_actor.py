"""Who a write is recorded as (created_by / updated_by / deleted_by) is decided by relay, never by the caller.

arc.relay.actor(): the signed-in user's username; else the context's own actor (a CLI user a job was queued by,
`cron:<task>`, `job:<task>`); else `guest` for a web request with nobody signed in; else the process's own
actor (`cli:<os user>@<host>` under the `arc` CLI)."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from arc.settings import set_process_actor


class _Conn:
    @asynccontextmanager
    async def transaction(self):
        yield


class RecordingPgdb:
    """Records which actor each write was handed; stores nothing."""

    def __init__(self):
        self.calls = []

    def schema(self, table):
        return SimpleNamespace(table=table, fields=[], unique_together=[])

    @asynccontextmanager
    async def acquire(self):
        yield _Conn()

    async def get(self, table, id, *, conn=None):
        return {"id": id, "title": "old"}

    async def insert(self, table, data, *, created_by=None, conn=None):
        self.calls.append(("insert", created_by))
        return {"id": "new", **data}

    async def update(self, table, id, data, *, updated_by=None, conn=None):
        self.calls.append(("update", updated_by))
        return {"id": id, **data}

    async def soft_delete(self, table, id, *, deleted_by=None, conn=None):
        self.calls.append(("delete", deleted_by))


def _relay(pgdb=None):
    from relay import RelayProvider

    kernel = SimpleNamespace(get=lambda name: pgdb, has=lambda name: False, current_plugin=lambda: None)
    return RelayProvider(kernel)


@pytest.fixture(autouse=True)
def _no_process_actor():
    set_process_actor(None)
    yield
    set_process_actor(None)


def _in_context(**fields):
    """Runs `coro` with this CallContext bound, as gateway (or a job runner) would."""
    from relay.ambient import _call_context
    from relay.shapes import CallContext

    def run(coro):
        async def bound():
            token = _call_context.set(CallContext(**fields))
            try:
                return await coro
            finally:
                _call_context.reset(token)

        return asyncio.run(bound())

    return run


def test_the_order_of_who_counts():
    relay = _relay()

    async def actor():
        return relay.actor()

    assert asyncio.run(actor()) is None  # nothing known: a bare script
    set_process_actor("cli:vignesh@build-01")
    assert asyncio.run(actor()) == "cli:vignesh@build-01"  # the arc CLI
    assert _in_context(request_id="r1")(actor()) == "guest"  # a web request, nobody signed in
    assert _in_context(actor="cron:hr.nightly")(actor()) == "cron:hr.nightly"
    assert _in_context(request_id="r1", user="ada@x.io", username="ada", actor="cron:x")(actor()) == "ada"
    assert _in_context(request_id="r1", user="ada@x.io")(actor()) == "ada@x.io"  # an account with no username yet


def test_every_write_records_the_actor_and_by_is_gone():
    pgdb = RecordingPgdb()
    relay = _relay(pgdb)

    async def writes():
        await relay.save("t", {"title": "a"})
        await relay.save("t", {"id": "00000000-0000-0000-0000-000000000001", "title": "b"})
        await relay.delete("t", "00000000-0000-0000-0000-000000000001")

    _in_context(request_id="r1", user="ada")(writes())
    assert pgdb.calls == [("insert", "ada"), ("update", "ada"), ("delete", "ada")]

    pgdb.calls.clear()
    set_process_actor("cli:vignesh@build-01")
    asyncio.run(writes())
    assert {who for _, who in pgdb.calls} == {"cli:vignesh@build-01"}

    for call in (
        lambda: relay.save("t", {"title": "a"}, by="someone"),
        lambda: relay.delete("t", "x", by="someone"),
        lambda: relay.save_many("t", [], by="someone"),
        lambda: relay.delete_many("t", [], by="someone"),
    ):
        with pytest.raises(TypeError, match="by"):
            asyncio.run(call())


def test_a_job_carries_who_queued_it_across_processes():
    relay = _relay()

    async def labels():
        return relay.context_labels()

    set_process_actor("cli:vignesh@build-01")
    sent = asyncio.run(labels())
    assert sent["arc_ctx_user"] == "cli:vignesh@build-01" and "arc_ctx_actor" not in sent

    signed_in = _in_context(request_id="r1", user="ada")(labels())
    assert signed_in["arc_ctx_user"] == "ada" and "arc_ctx_actor" not in signed_in

    set_process_actor("cli:worker@other-host")  # the worker process's own actor must not win

    async def in_worker():
        with relay.use_context_labels(sent):
            return relay.actor()

    assert asyncio.run(in_worker()) == "cli:vignesh@build-01"


# --------------------------------------------------------------------------------------------------------------
# An abandoned job, re-run by relay's reaper (possibly in another process), still runs as whoever queued it.
# Needs a scratch PostgreSQL in ARC_TEST_PG_DSN (skipped otherwise); creates and drops the table `_job_log`.

import json  # noqa: E402
import os  # noqa: E402

DSN = os.environ.get("ARC_TEST_PG_DSN")
_SEEN: list = []
_RELAY = None


async def record_who():
    _SEEN.append(_RELAY.actor())


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_a_reaped_job_runs_as_whoever_queued_it(monkeypatch):
    import arc
    import asyncpg

    async def run():
        global _RELAY
        pool = await asyncpg.create_pool(
            DSN,
            min_size=1,
            max_size=2,
            init=lambda c: c.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"),
        )
        try:
            async with pool.acquire() as conn:
                await conn.execute('DROP TABLE IF EXISTS "_job_log"')
                await conn.execute(
                    'CREATE TABLE "_job_log" (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), task_name text, '
                    "queue text, executor text, status text, error text, payload jsonb, claimed_by text, "
                    "lease_expires_at timestamptz, started_at timestamptz, finished_at timestamptz, duration_ms int, "
                    "claim_token text, queued_at timestamptz, request_id text, triggered_by text)"
                )
                payload = {"module": __name__, "qualname": "record_who", "args": [], "kwargs": {}}
                for who in ("cli:vignesh@build-01", None):
                    await conn.execute(
                        'INSERT INTO "_job_log" (task_name, executor, status, payload, queued_at, triggered_by) '
                        "VALUES ('record_who', 'relay', 'Queued', $1, now(), $2)",
                        payload,
                        who,
                    )

            class Pgdb:
                @asynccontextmanager
                async def acquire(self):
                    async with pool.acquire() as c:
                        yield c

            monkeypatch.setattr(arc, "pgdb", Pgdb(), raising=False)
            from datetime import datetime, timedelta, timezone

            now = lambda: datetime.now(timezone.utc)  # noqa: E731
            monkeypatch.setattr(
                arc,
                "tz",
                SimpleNamespace(utcnow=now, add=lambda seconds, base=None: (base or now()) + timedelta(seconds=seconds)),
                raising=False,
            )
            relay = _relay()
            relay._kernel.settings = SimpleNamespace(get=lambda key: (_ for _ in ()).throw(KeyError(key)))
            monkeypatch.setattr(relay, "_dispatch_module_allowed", lambda module_path: True)
            _RELAY = relay
            set_process_actor("cli:the-reaper@gateway-host")  # whoever runs the reaper must not be recorded

            assert await relay._reap_stale_jobs() == 2
            assert sorted(_SEEN) == sorted(["cli:vignesh@build-01", f"job:{__name__}.record_who"])
        finally:
            async with pool.acquire() as conn:
                await conn.execute('DROP TABLE IF EXISTS "_job_log"')
            await pool.close()

    asyncio.run(run())
