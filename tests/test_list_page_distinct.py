"""list_page(distinct=True): `total` counts the distinct combinations the page shows, not every matching row.

Needs a scratch PostgreSQL in ARC_TEST_PG_DSN (skipped otherwise); creates and drops the table `t_emp`."""

import asyncio
import json
import os
from types import SimpleNamespace

import pytest

DSN = os.environ.get("ARC_TEST_PG_DSN")

pytestmark = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


def test_list_page_distinct_total(tmp_path):
    import asyncpg
    from contextlib import asynccontextmanager
    from pgdb.model import load_schema_file
    from relay import RelayProvider

    path = tmp_path / "t_emp.json"
    path.write_text(json.dumps({"fields": [
        {"id": "AA01", "name": "dept", "type": "STRING", "length": 20},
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
                await conn.execute("DROP TABLE IF EXISTS t_emp")
                await conn.execute(
                    "CREATE TABLE t_emp (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), dept text, full_name text)"
                )
                await conn.executemany(
                    "INSERT INTO t_emp (dept, full_name) VALUES ($1, $2)",
                    [("HR", "a"), ("HR", "b"), ("HR", "c"), ("IT", "d"), ("IT", "e"), ("Ops", "f")],
                )
            kernel = SimpleNamespace(get=lambda name: FakePgdb(pool), has=lambda name: False)
            relay = RelayProvider(kernel)

            rows, total = await relay.list_page("t_emp", fields=["dept"], distinct=True, order_by=["dept"], limit=2)
            assert [r["dept"] for r in rows] == ["HR", "IT"]
            assert total == 3  # HR, IT, Ops — was 6, every matching row

            rows, total = await relay.list_page(
                "t_emp", fields=["dept"], distinct=True, filters={"dept": {"ne": "Ops"}}, limit=None
            )
            assert total == len(rows) == 2

            # without distinct: unchanged, every matching row
            rows, total = await relay.list_page("t_emp", fields=["dept"], limit=2)
            assert len(rows) == 2 and total == 6
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_emp")
            await pool.close()

    asyncio.run(run())
