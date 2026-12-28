"""A table name may be written another way ("TrialOrder", "Trial Note!"): every call works on the one table it means, and
the table's hooks run just the same."""

from uuid import uuid4

import arc
from arc.testing import run_checks
from pgdb.model import UnknownTable

NAMES = ("trialorder", "TrialOrder", " TRIALORDER ", "TrialOrder!")


async def main(check):
    relay, ran = arc.relay, []

    async def ran_hook(ctx):
        ran.append(ctx.table)

    relay.add_hook("trialorder", "after_save", ran_hook)
    relay.add_hook("TrialOrder", "before_delete", ran_hook)

    for name in NAMES:
        n = uuid4().hex
        ran.clear()
        saved = await relay.save(name, {"number": n, "customer": "a"})
        await relay.save(name, {"id": saved["id"], "customer": "b"}, lock=True)
        await relay.save(name, {"number": n, "customer": "c"}, match_on=["number"])
        await relay.save(name, {"number": n, "customer": "d"}, match_on=["number"], output=["customer"])
        await relay.save_many(name, [{"number": n, "customer": "e"}, {"number": f"{n}-2", "customer": "e"}], match_on=["number"])
        mine = {"number": {"like": f"{n}%"}}
        rows = await relay.list(name, mine, ["id", "customer"], order_by=["id"])
        check(f"{name!r}: saved, found and changed", len(rows) == 2 and await relay.count(name, mine) == 2, rows)
        check(f"{name!r}: one row", (await relay.get(name, saved["id"], relay.all_columns(name)))["customer"] == "e")
        check(f"{name!r}: exists and totals", await relay.exists(name, mine) and (await relay.aggregate(name, mine, aggregates={"n": ("count", "*")}))["n"] == 2)
        await relay.delete(name, rows[0]["id"])
        await relay.delete_many(name, [r["id"] for r in rows[1:]])
        check(f"{name!r}: deleted", await relay.count("trialorder", mine) == 0)
        check(f"{name!r}: every hook ran, by the real name", ran == ["trialorder"] * 8, ran)

    for name in ("trial_order", "Trial Order", "_trialorder", "users", "trialorder; DROP TABLE trialorder", 'trialorder"', "", None):
        if name == 'trialorder"':  # a stray character is dropped, so this is the table; it never reaches the SQL
            check("a quote in a name is harmless", isinstance(await relay.count(name), int))
            continue
        for call in (relay.list(name, ["id"]), relay.count(name), relay.save(name, {"number": "x"}), relay.delete(name, uuid4()), relay.save_many(name, [{"number": "x"}])):
            try:
                await call
            except UnknownTable as exc:
                check(f"{name!r} is refused", exc.public_message == f'Unknown table "{name}".', exc.public_message)
            else:
                check(f"{name!r} is refused", False, "it was accepted")


run_checks(main)
