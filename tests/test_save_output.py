"""What save() and save_many() hand back: the id only, plus whatever `output` asks for.

The first test needs no database. The others need ARC_TEST_PG_DSN, as test_save_lock.py does."""

import asyncio
from types import SimpleNamespace

import pytest

from test_save_lock import DSN, FakePgdb, _provider

COLUMNS = dict.fromkeys(["id", "title", "version"])


@pytest.mark.parametrize(
    "output, message",
    [
        ("title", "output must be a list of field names"),
        (5, "output must be a list of field names"),
        ([["title"]], "output must be a list of field names"),
        (["titel"], "Unknown field in output"),
    ],
)
@pytest.mark.parametrize("many", [False, True])
def test_a_bad_output_is_refused_before_anything_is_written(many, output, message):
    from relay import RelayProvider
    from relay.query import QueryError

    # a pgdb with no write methods: reaching any of them would fail the test with an AttributeError
    pgdb = SimpleNamespace(schema=lambda table: SimpleNamespace(table=table, fields=[], unique_together=[], columns_by_name=COLUMNS))
    relay = RelayProvider(SimpleNamespace(get=lambda name: pgdb, has=lambda name: False))
    call = relay.save_many("t_doc", [{"title": "a"}], output=output) if many else relay.save("t_doc", {"title": "a"}, output=output)

    with pytest.raises(QueryError) as refused:
        asyncio.run(call)
    assert refused.value.public_message == message
    assert refused.value.http_status == 400 and refused.value.http_code == "invalid_output"


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_results_hold_the_id_and_only_what_was_asked_for():
    import asyncpg

    async def run():
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
        try:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
                await conn.execute(
                    "CREATE TABLE t_doc (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), title text, version int DEFAULT 0)"
                )
            relay = _provider(pool)
            seen = []

            async def remember(ctx):
                seen.append(dict(ctx.new))

            relay._hooks[("t_doc", "after_save")] = [remember]

            created = await relay.save("t_doc", {"title": "a"})
            assert list(created) == ["id"]
            assert set(seen[-1]) == set(COLUMNS)  # hooks still see the whole row

            updated = await relay.save("t_doc", {"id": created["id"], "title": "b"}, output=["title", "version"])
            assert updated == {"id": created["id"], "title": "b", "version": 0}

            batch = await relay.save_many("t_doc", [{"title": "c"}, {"title": "d"}])
            assert batch == {"count": 2, "message": "2 rows gets saved"}

            ids_only = await relay.save_many("t_doc", [{"title": "e"}], output=[])
            assert [list(r) for r in ids_only["rows"]] == [["id"]]

            # an id given as text is still counted and returned
            by_text = await relay.save_many("t_doc", [{"id": str(created["id"]).upper(), "title": "f"}], output=["title"])
            assert by_text["count"] == 1 and by_text["rows"] == [{"id": created["id"], "title": "f"}]

            assert await relay.save_many("t_doc", []) == {"count": 0, "message": "0 rows gets saved"}
            assert await relay.save_many("t_doc", [], output=["title"]) == {"count": 0, "message": "0 rows gets saved", "rows": []}
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP TABLE IF EXISTS t_doc")
            await pool.close()

    asyncio.run(run())
