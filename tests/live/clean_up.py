"""The nightly clean-up of deleted rows' copies: each batch is saved by itself, so one failure does not undo the batches before it."""

import arc
from arc.testing import run_checks
from relay import _maintenance


class Stop(Exception):
    pass


async def third_batch_fails(job, table):
    """Run `job` as the worker does; its third DELETE on `table` fails. How many rows are left."""
    sql = arc.relay.sql
    batches = 0

    async def fails(statement, *params, **options):
        nonlocal batches
        if statement.startswith(f'DELETE FROM "{table}"'):
            batches += 1
            if batches == 3:
                raise Stop
        return await sql(statement, *params, **options)

    arc.relay.sql = fails
    try:
        await arc.relay.run_in_transaction(job)
    except Stop:
        pass
    finally:
        arc.relay.sql = sql
    return await arc.pgdb.fetch_val(f'SELECT count(*) FROM "{table}"')


async def main(check):
    _maintenance.BATCH_SIZE = 10
    for i in range(35):
        row = await arc.relay.save("trialorder", {"number": f"trash{i}"})
        await arc.relay.delete("trialorder", row["id"])
    await arc.pgdb.execute("UPDATE _trash SET deleted_at = now() - interval '900 days'")
    left = await third_batch_fails(_maintenance.prune_trash, "_trash")
    check("the third batch fails: the first two stay deleted", left == 15, left)
    await arc.relay.run_in_transaction(_maintenance.prune_trash)
    left = await arc.pgdb.fetch_val("SELECT count(*) FROM _trash")
    check("the next run deletes the rest", left == 0, left)


run_checks(main)
