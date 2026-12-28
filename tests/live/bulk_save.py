"""save_many(): which rows it updates and which it adds (`match_on`), what it refuses, and what hooks are told."""

import datetime as dt
from decimal import Decimal
from uuid import UUID, uuid4

import arc
from arc.testing import run_checks
from relay.query import QueryError, as_stored

MORNING = dt.datetime(2026, 5, 4, 10, 30, tzinfo=dt.UTC)


async def lines():
    return await arc.pgdb.fetch("SELECT * FROM trialline ORDER BY id")


async def items():
    return [row["item"] for row in await lines()]


async def fresh(*rows):
    await arc.pgdb.execute("DELETE FROM trialline")
    for row in rows:
        await arc.relay.save("trialline", row)


async def refused(call):
    """(status, code) of the refusal; None when it went through."""
    try:
        await call
    except QueryError as error:
        return error.http_status, error.http_code
    return None


async def values_written_another_way(check):
    """The stored value and the given one are the same to PostgreSQL, though not to Python."""
    note = str((await arc.relay.save("trialnote", {"title": "B1"}))["id"])
    for name, field, stored, given in (
        ("a link, id as UUID", "note", note, UUID(note)),
        ("a link, id as text", "note", note, note),
        ("a link, id in capitals", "note", note, note.upper()),
        ("a link, id without dashes", "note", note, note.replace("-", "")),
        ("a link by title", "note_title", "B1", "B1"),
        ("a date", "day", MORNING.date(), MORNING.date()),
        ("a date, given with a time", "day", MORNING.date(), MORNING),
        ("a date and time in another zone", "due", MORNING, MORNING.astimezone(dt.timezone(dt.timedelta(hours=5)))),
        ("a date and time, given as a date", "due", dt.date(2026, 5, 4), dt.date(2026, 5, 4)),
        ("a time", "starts", MORNING.time(), MORNING),
        ("a decimal", "price", Decimal("0.10"), Decimal("0.1")),
        ("a decimal as text", "price", Decimal("5"), "5.0"),
        ("a decimal as a float", "price", Decimal("0.10"), 0.1),
        ("a decimal with more digits than are stored", "price", Decimal("0.126"), "0.126"),
        ("a number", "weight", 0.5, Decimal("0.5")),
    ):
        await fresh({field: stored, "item": "old"}, {"item": "other"})
        result = await arc.relay.save_many("trialline", [{field: given, "item": "new"}], match_on=[field])
        got = await items()
        check(f"match on {name}: updated, not added again", got == ["new", "other"] and result["count"] == 1, got)
        await arc.relay.save_many("trialline", [{field: given, "item": "capped"}], match_on=[field], limit=1)
        got = await items()
        check(f"match on {name}, with a limit: the same", got == ["capped", "other"], got)

    await fresh({"day": MORNING.date(), "item": "old"})
    rows = [{"day": MORNING, "item": "a"}, {"day": MORNING.date(), "item": "b"}]
    await arc.relay.save_many("trialline", rows, match_on=["day"])
    check("one value written two ways in one batch: still one row", len(await lines()) == 1, await items())


async def matching(check):
    match = {"match_on": ["day", "price"]}
    day, other_day = dt.date(2026, 1, 1), dt.date(2026, 1, 2)
    await fresh({"day": day, "price": 1, "item": "1"}, {"day": day, "price": 2, "item": "2"}, {"day": other_day, "price": 1, "item": "3"})
    rows = [{"day": day, "price": 2, "item": "2b"}, {"day": other_day, "price": 2, "item": "4"}]
    await arc.relay.save_many("trialline", rows, **match)
    got = await items()
    check("two fields: both must match", got == ["1", "2b", "3", "4"], got)

    await fresh({"day": None, "item": "empty"})
    await arc.relay.save_many("trialline", [{"day": None, "item": "added"}], match_on=["day"])
    check("an empty value matches nothing, as in save()", await items() == ["empty", "added"], await items())

    await fresh({"item": "x" * 40})
    try:
        await arc.relay.save_many("trialline", [{"item": "x" * 41, "weight": 1.0}], match_on=["item"])
    except Exception:  # too long to be added
        pass
    check("a longer text does not match the row it begins with", (await lines())[0]["weight"] is None, await lines())

    await fresh(*({"day": day, "price": i, "item": "old"} for i in range(3)))
    result = await arc.relay.save_many("trialline", [{"day": day, "item": "all"}], match_on=["day"], output=["price"])
    got = await items(), result["count"], sorted(row["price"] for row in result["rows"])
    check("every match is updated and handed back", got == (["all"] * 3, 3, [0, 1, 2]), got)
    got = await refused(arc.relay.save_many("trialline", [{"day": day, "item": "no"}], match_on=["day"], limit=2))
    check("more matches than the limit: 409, nothing changed", (got, await items()) == ((409, "ambiguous"), ["all"] * 3), got)
    await arc.relay.save_many("trialline", [{"day": day, "item": "yes"}], match_on=["day"], limit=3)
    check("as many matches as the limit: updated", await items() == ["yes"] * 3, await items())

    await fresh({"day": day, "item": "old"})
    both = [{"day": day, "item": "changed"}, {"day": other_day, "item": "added"}]
    for option in ("allow_insert", "allow_update"):
        got = await refused(arc.relay.save_many("trialline", both, match_on=["day"], **{option: False}))
        check(f"{option}=False: the whole batch is refused", (got, await items()) == ((409, "not_allowed"), ["old"]), got)
    await arc.relay.save_many("trialline", both, match_on=["day"], lock=True)
    check("one changed, one added, rows locked", await items() == ["changed", "added"], await items())

    await fresh()
    many = [{"note_title": None, "item": f"i{i}", "weight": 1.0} for i in range(1500)]
    await arc.relay.save_many("trialline", many, match_on=["item"])
    await arc.relay.save_many("trialline", [{**row, "weight": 2.0} for row in many], match_on=["item"])
    got = len(await lines()), {row["weight"] for row in await lines()}
    check("1500 rows added, then all 1500 updated", got == (1500, {2.0}), got)

    async def in_one_run():
        await arc.relay.save("trialline", {"day": day, "item": "just now"})
        await arc.relay.save_many("trialline", [{"day": day, "item": "seen"}], match_on=["day"])

    await fresh()
    await arc.relay.run_in_transaction(in_one_run)
    check("a row saved earlier in the same run is matched", await items() == ["seen"], await items())


async def what_hooks_are_told(check):
    seen = []

    def note(event):
        async def hook(ctx):
            seen.append((event, ctx.old and ctx.old["item"], ctx.new and ctx.new["item"]))

        return hook

    for event in ("before_save", "after_save", "before_delete", "after_delete", "after_commit"):
        arc.relay.add_hook("trialline", event, note(event))
    await fresh({"item": "old"})
    ways = {"UUID": lambda id: id, "text": str, "in capitals": lambda id: str(id).upper(), "without dashes": lambda id: id.hex}
    for name, write in ways.items():
        given = write((await lines())[0]["id"])
        await arc.pgdb.execute("UPDATE trialline SET item = 'old'")
        seen.clear()
        result = await arc.relay.save_many("trialline", [{"id": given, "item": "new"}])
        wanted = [("before_save", "old", None), ("after_save", "old", "new"), ("after_commit", "old", "new")]
        check(f"save_many, id {name}: hooks get the row before and after", seen == wanted and result["count"] == 1, (seen, result))
    for name, write in ways.items():
        await fresh({"item": "gone"})
        given = write((await lines())[0]["id"])
        seen.clear()
        await arc.relay.delete_many("trialline", [given])
        wanted = [(event, "gone", None) for event in ("before_delete", "after_delete", "after_commit")]
        check(f"delete_many, id {name}: hooks get the deleted row", seen == wanted and not await lines(), seen)
    seen.clear()
    result = await arc.relay.save_many("trialline", [{"id": str(uuid4()), "item": "x"}])
    check("an id that is not there: nothing saved, no old row", result["count"] == 0 and seen[0] == ("before_save", None, None), (result, seen))


async def decimals(check):
    values = [0.1, 1.005, 2.675, 0.125, -0.125, 0.005, -0.005, 1e7 + 0.005, 0, 7, "2.345", "-2.345", Decimal("99999999.994"), 1e-9, Decimal("1E+7")]
    stored = [await arc.pgdb.fetch_val("SELECT $1::numeric::numeric(10,2)", value) for value in values]
    got = [as_stored(value, "NUMERIC(10,2)") for value in values]
    check("decimals are rounded as PostgreSQL rounds them", got == stored, [x for x in zip(values, got, stored) if x[1] != x[2]])
    for value in (None, "abc", float("inf"), True):
        check(f"{value!r} is left for the checks to refuse", as_stored(value, "NUMERIC(10,2)") is value)

    for given in (0.1, "0.1", Decimal("0.1"), 0.104):
        await fresh({"price": Decimal("0.10"), "item": "old"})
        await arc.relay.save("trialline", {"price": given, "item": "new"}, match_on=["price"])
        check(f"save() finds the stored 0.10 by {given!r}", await items() == ["new"], await lines())
    await fresh()
    for item in ("first", "second"):
        await arc.relay.save("trialline", {"price": 1.005, "item": item}, match_on=["price"])
    check("saving the same float twice makes one row", await items() == ["second"], await lines())

    got = await refused(arc.relay.save_many("trialline", [{"price": 1}], match_on=["price"], limit="1"))
    check("save_many: a limit that is no number is refused", got is not None and await items() == ["second"], got)


async def rows_with_different_fields(check):
    """A bulk load where each row brings only the details it has."""
    await fresh()
    result = await arc.relay.save_many("trialline", [{"item": "a", "weight": 1.0}, {"item": "b"}, {"item": "c", "price": "2.50"}], output=["item"])
    got = [(row["item"], row["weight"], row["price"]) for row in await lines()]
    check("rows with different fields are all added", (result["count"], got) == (3, [("a", 1.0, None), ("b", None, None), ("c", None, Decimal("2.50"))]), got)
    check("the ids come back with their own rows", sorted(row["item"] for row in result["rows"]) == ["a", "b", "c"], result)
    by_item = {row["item"]: row["id"] for row in result["rows"]}
    await arc.relay.save_many("trialline", [{"id": by_item["a"], "item": "a2"}, {"id": by_item["b"], "weight": 2.0}, {"item": "d"}])
    got = [(row["item"], row["weight"], row["price"]) for row in await lines()]
    check("changed and added together: each row only what it names", got == [("a2", 1.0, None), ("b", 2.0, None), ("c", None, Decimal("2.50")), ("d", None, None)], got)


async def main(check):
    await values_written_another_way(check)
    await decimals(check)
    await matching(check)
    await what_hooks_are_told(check)
    await rows_with_different_fields(check)


run_checks(main)
