"""get()/exists() take `filters` (a dict or a bare id), like every other read, and a swapped
(filters, fields) call fails with a clear QueryError instead of a database error.

The shape checks are pure; the lookups need a scratch PostgreSQL in ARC_TEST_PG_DSN (skipped otherwise)."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from relay.query import QueryError, build_select, parse_filters, render_order_by
from relay.reads import ReadsMixin

DSN = os.environ.get("ARC_TEST_PG_DSN")


# ---- pure checks --------------------------------------------------------------------------------------------

def test_lookup_filters_accepts_a_dict_or_an_id():
    f = ReadsMixin._lookup_filters
    assert f("get", {"a": 1}) == {"a": 1}
    assert f("get", "0000-id") == {"id": "0000-id"}
    import uuid
    u = uuid.uuid4()
    assert f("get", u) == {"id": u}


@pytest.mark.parametrize("bad", [["full_name"], ("a", "b"), 5, None])
def test_lookup_filters_rejects_other_shapes_and_names_the_order(bad):
    with pytest.raises(QueryError, match=r"get\(table, filters, fields\)"):
        ReadsMixin._lookup_filters("get", bad)


def test_filters_must_be_a_dict():
    with pytest.raises(QueryError, match="filters must be a dict"):
        parse_filters(SimpleNamespace(), ["status"])


def test_fields_must_be_a_list():
    with pytest.raises(QueryError, match="'fields' must be a list"):
        build_select("t", SimpleNamespace(columns_by_name={}), filters=None, fields={"status": "Active"},
                     order_by=None, limit=1, offset=0, distinct=False, ref_columns={}, schema_lookup=None)


def test_order_by_must_be_a_list():
    with pytest.raises(QueryError, match="order_by must be a list"):
        render_order_by("t", SimpleNamespace(columns_by_name={}), "created_at")


# ---- lookups against a real table ---------------------------------------------------------------------------

@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_get_and_exists_with_filters(tmp_path):
    import asyncpg
    from pgdb.model import load_schema_file
    from relay import RelayProvider

    path = tmp_path / "t_get.json"
    path.write_text(json.dumps({"fields": [
        {"id": "AA01", "name": "code", "type": "STRING", "length": 20},
        {"id": "AA02", "name": "full_name", "type": "STRING", "length": 50},
    ]}))
    schema = load_schema_file(path, plugin="t")

    class FakePgdb:
        def __init__(self, pool):
            self._pool = pool

        def schema(self, table):
            return schema

        def ref_columns(self):
            return {}

        @asynccontextmanager
        async def acquire(self):
            async with self._pool.acquire() as conn:
                yield conn

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=2)
        try:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_get")
                await conn.execute("CREATE TABLE t_get (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), code text, full_name text)")
                await conn.execute("INSERT INTO t_get (code, full_name) VALUES ('E1','Ann'), ('E2','Bob')")
                row_id = await conn.fetchval("SELECT id FROM t_get WHERE code='E2'")
            relay = RelayProvider(SimpleNamespace(get=lambda name: FakePgdb(pool), has=lambda name: False))

            assert await relay.get("t_get", {"code": "E2"}, ["full_name"]) == {"full_name": "Bob"}
            assert await relay.get("t_get", filters={"code": "E1"}, fields=["full_name"]) == {"full_name": "Ann"}
            assert await relay.get("t_get", str(row_id), ["code"]) == {"code": "E2"}
            assert await relay.get("t_get", row_id, ["code"]) == {"code": "E2"}
            assert await relay.get("t_get", {"code": "nope"}, ["code"]) is None
            assert await relay.exists("t_get", {"code": "E1"}) is True
            assert await relay.exists("t_get", filters={"code": "zzz"}) is False
            assert await relay.exists("t_get", row_id) is True

            # swapped order: a clear error, not a database one
            with pytest.raises(QueryError, match=r"get\(table, filters, fields\)"):
                await relay.get("t_get", ["full_name"], {"code": "E1"})
            with pytest.raises(QueryError, match="'fields' must be a list"):
                await relay.get("t_get", {"code": "E1"}, {"code": "E1"})
            # the old name is gone
            with pytest.raises(TypeError):
                await relay.get("t_get", key={"code": "E1"}, fields=["code"])
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_get")
            await pool.close()

    asyncio.run(run())
