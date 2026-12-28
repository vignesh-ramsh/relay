"""get()/exists() take `filters` (a dict or a bare id), like every other read. filters and fields are positional
on get/list, a call that gives them the wrong way round is put right, and get() with several matches
always returns the newest row (ORDER BY id DESC), as list() does first when it is given no order_by.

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


def test_arrange_swaps_only_a_list_in_the_filters_place_with_a_dict_in_the_fields_place():
    a = ReadsMixin._arrange
    assert a(["full_name"], {"code": "E1"}) == ({"code": "E1"}, ["full_name"])
    assert a(("full_name",), {"code": "E1"}) == ({"code": "E1"}, ("full_name",))
    # everything else is left for the normal checks
    assert a({"code": "E1"}, ["full_name"]) == ({"code": "E1"}, ["full_name"])
    assert a(["full_name"], None) == (["full_name"], None)
    assert a({"a": 1}, {"b": 2}) == ({"a": 1}, {"b": 2})
    assert a("some-id", ["x"]) == ("some-id", ["x"])


@pytest.mark.parametrize(("args", "filters", "fields"), [
    ((["id"],), None, ["id"]),  # the fields alone
    ((("id",),), None, ("id",)),
    ((["id"], {"code": "E1"}), {"code": "E1"}, ["id"]),
    (({"code": "E1"}, ["id"]), {"code": "E1"}, ["id"]),
    ((None, ["id"]), None, ["id"]),
    # not clear what was meant: left for the normal checks to refuse
    (({"code": "E1"},), {"code": "E1"}, None),
    ((["id"], ["code"]), ["id"], ["code"]),
])
def test_list_takes_filters_and_fields_in_either_order_or_the_fields_alone(args, filters, fields):
    class Reads(ReadsMixin):
        _psqldb = SimpleNamespace(schema=lambda table: SimpleNamespace(table=table, columns_by_name={"id": None}))
        _resolve_and_cap_list_limit = staticmethod(lambda limit: 20)

        async def _select(self, table, **options):
            return options

    got = asyncio.run(Reads().list("employee", *args))
    assert (got["filters"], got["fields"]) == (filters, fields)


@pytest.mark.parametrize(("options", "columns", "order"), [
    ({}, ["id", "code"], ["-id"]),
    ({"order_by": []}, ["id", "code"], ["-id"]),
    ({"order_by": ["code"]}, ["id", "code"], ["code"]),  # the caller's order is used as it is
    ({"limit": None}, ["id", "code"], ["-id"]),
    # distinct rows can only be sorted by what is selected
    ({"distinct": True}, ["id", "code"], None),
    ({"distinct": True, "fields": ["code", "id"]}, ["id", "code"], ["-id"]),
    ({"distinct": True, "fields": [("id", "key")]}, ["id", "code"], ["-id"]),
    ({"distinct": True, "order_by": ["code"]}, ["id", "code"], ["code"]),
    ({}, ["code"], None),  # a table with no id
])
def test_list_gives_the_newest_rows_first_unless_an_order_is_given(options, columns, order):
    class Reads(ReadsMixin):
        _psqldb = SimpleNamespace(schema=lambda table: SimpleNamespace(table=table, columns_by_name=dict.fromkeys(columns)))
        _resolve_and_cap_list_limit = staticmethod(lambda limit: 20)

        async def _select(self, table, **options):
            return options

    assert asyncio.run(Reads().list("employee", **{"fields": ["code"], **options}))["order_by"] == order


@pytest.mark.parametrize("bad", [["full_name"], ("a", "b"), 5, None])
def test_lookup_filters_rejects_other_shapes_and_names_the_order(bad):
    with pytest.raises(QueryError, match=r"get\(table, filters, fields\)"):
        ReadsMixin._lookup_filters("get", bad)


def test_exists_says_it_takes_no_fields():
    with pytest.raises(QueryError, match=r"exists\(table, filters\) takes no fields") as refused:
        ReadsMixin._lookup_filters("exists", ["full_name"])
    assert "third place" not in str(refused.value)


def test_filters_must_be_a_dict():
    with pytest.raises(QueryError, match=r"filters must be a dict .* only get\(\) and list\(\) take them"):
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
                await conn.execute("INSERT INTO t_get (id, code, full_name) VALUES "
                                   "('00000000-0000-0000-0000-000000000002','OLD','Dup'), "
                                   "('00000000-0000-0000-0000-000000000009','NEW','Dup')")
                await conn.execute("UPDATE t_get SET code = code WHERE code = 'NEW'")   # an edit must not change the answer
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

            # filters and fields the wrong way round are put right
            assert await relay.get("t_get", ["full_name"], {"code": "E1"}) == {"full_name": "Ann"}
            assert await relay.get("t_get", ["code"], row_id) == {"code": "E2"}  # a row id too
            assert await relay.get("t_get", ("code",), str(row_id)) == {"code": "E2"}
            rows = await relay.list("t_get", ["code"], {"full_name": "Bob"})   # swapped
            assert rows == [{"code": "E2"}]
            # what cannot be a swap still fails clearly
            with pytest.raises(QueryError, match=r"get\(table, filters, fields\)"):
                await relay.get("t_get", ["full_name"])
            with pytest.raises(QueryError, match="only get\\(\\) and list\\(\\) take them"):
                await relay.count("t_get", ["full_name"])
            with pytest.raises(QueryError, match="takes no fields"):
                await relay.exists("t_get", ["full_name"])
            with pytest.raises(QueryError, match="'fields' must be a list"):
                await relay.get("t_get", {"code": "E1"}, {"code": "E1"})

            # filters and fields are positional on every read that takes them
            assert await relay.list("t_get", {"code": "E1"}, ["full_name"]) == [{"full_name": "Ann"}]
            assert await relay.count("t_get", {"code": "E1"}) == 1
            assert await relay.count("t_get") == 4
            assert await relay.aggregate("t_get", {"code": "E1"}, aggregates={"n": ("count", "*")}) == {"n": 1}
            # ...but options stay named
            with pytest.raises(TypeError):
                await relay.list("t_get", {"code": "E1"}, ["code"], ["code"])

            # several matches: get() returns the newest (highest id), every time
            for _ in range(3):
                assert await relay.get("t_get", {"full_name": "Dup"}, ["code"]) == {"code": "NEW"}
            # list() gives the newest first too, and the same rows page after page
            async def codes(**options):
                return [r["code"] for r in await relay.list("t_get", {"full_name": "Dup"}, ["code"], **options)]

            assert await codes() == ["NEW", "OLD"]
            assert [await codes(limit=1, offset=n) for n in (0, 1)] == [["NEW"], ["OLD"]]
            assert await codes(order_by=["id"]) == ["OLD", "NEW"]
            assert sorted(await codes(distinct=True)) == ["NEW", "OLD"]  # refused by PostgreSQL if it were sorted by id
            assert await relay.list("t_get", {"full_name": "Dup"}, ["full_name"], distinct=True) == [{"full_name": "Dup"}]
            both = await relay.list("t_get", {"full_name": "Dup"}, [("id", "key"), "code"], distinct=True)
            assert [r["code"] for r in both] == ["NEW", "OLD"]
            # the old name is gone
            with pytest.raises(TypeError):
                await relay.get("t_get", key={"code": "E1"}, fields=["code"])
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_get")
            await pool.close()

    asyncio.run(run())
