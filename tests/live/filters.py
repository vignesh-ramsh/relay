"""Every filter and total, on real rows: what each one finds, and that a wrong one is answered 400."""

import datetime as dt

import arc
from arc.testing import run_checks
from relay.query import QueryError

ROWS = {"100%": ("a", 1), "100x": ("a", 2), "a_b": ("b", 3), "aXb": ("b", 4), "back\\slash": (None, None)}


async def refused(call):
    try:
        await call
    except QueryError as error:
        return error.http_status
    return None


async def finds(check):
    async def found(filters):
        return {row["item"] for row in await arc.relay.list("trialline", filters, ["item"])}

    everything = set(ROWS)
    for filters, wanted in (
        ({"item": "100%"}, {"100%"}),
        ({"item": {"ne": "100%"}}, everything - {"100%"}),
        ({"item": {"contains": "0%"}}, {"100%"}),
        ({"item": {"contains": "_"}}, {"a_b"}),
        ({"item": {"contains": "\\"}}, {"back\\slash"}),
        ({"item": {"contains": "XB"}}, {"aXb"}),
        ({"item": {"startswith": "100"}}, {"100%", "100x"}),
        ({"item": {"endswith": "b"}}, {"a_b", "aXb"}),
        ({"item": {"like": "a_b"}}, {"a_b", "aXb"}),
        ({"item": {"like": "a\\_b"}}, {"a_b"}),
        ({"item": {"like": "A%"}}, set()),
        ({"item": {"ilike": "A%"}}, {"a_b", "aXb"}),
        ({"item": {"in": ["a_b", "100x", "none"]}}, {"a_b", "100x"}),
        ({"item": {"in": []}}, set()),
        ({"item": {"not_in": ["a_b", "100x"]}}, everything - {"a_b", "100x"}),
        ({"weight": {"gt": 2}}, {"a_b", "aXb"}),
        ({"weight": {"gte": 2, }}, {"100x", "a_b", "aXb"}),
        ({"weight": {"lt": 2}}, {"100%"}),
        ({"weight": {"lte": 2}}, {"100%", "100x"}),
        ({"weight": {"range": [2, 3]}}, {"100x", "a_b"}),
        ({"weight": {"is_null": True}}, {"back\\slash"}),
        ({"weight": {"is_null": False}}, everything - {"back\\slash"}),
        ({"weight": None}, {"back\\slash"}),
        ({"weight": {"eq": None}}, {"back\\slash"}),
        ({"weight": {"ne": None}}, everything - {"back\\slash"}),
        ({"weight": {"in": [1, None]}}, {"100%", "back\\slash"}),
        ({"weight": {"in": [None]}}, {"back\\slash"}),
        ({"weight": {"not_in": [1, None]}}, everything - {"100%", "back\\slash"}),
        ({"item": "x" * 5000}, set()),
        ({"item": {"in": ["x" * 5000, "a_b"]}}, {"a_b"}),
        ({"any_of": [{"weight": None}, {"weight": 1}]}, {"100%", "back\\slash"}),
        ({"any_of": [{"item": "a_b"}, {"weight": {"lt": 2}}]}, {"a_b", "100%"}),
        ({"note_title": "a", "any_of": [{"item": "a_b"}, {"weight": 1}]}, {"100%"}),
        ({"any_of": [{"note_title": "b", "weight": 3}, {"note_title": "a", "weight": 3}]}, {"a_b"}),
    ):  # fmt: skip
        got = await found(filters)
        check(f"{filters}", got == wanted, got)
    got = await arc.relay.count("trialline", {"note_title": {"in": ["a", "b"]}}), await arc.relay.exists("trialline", {"weight": {"gt": 4}})
    check("count and exists take the same filters", got == (4, False), got)


async def wrong_ones(check):
    for filters in (
        {"nope": 1}, {"item": {"nope": 1}}, {"item": {"eq": "a", "ne": "b"}}, {"item": {}}, {"item": {"in": "abc"}},
        {"weight": {"range": [1]}}, {"weight": {"range": 1}}, {"item": {"contains": 5, "like": 5}}, {"item": {"like": 5}},
        {"item": {"like": "x" * 201}}, {"item": {"like": "%_" * 6}}, {"any_of": []}, {"any_of": {"item": "a"}}, {"any_of": [{}]},
        {"any_of": ["item"]}, {"any_of": [{"any_of": [{"item": "a"}]}]}, {"any_of": [{"item": "a"}] * 11}, {"any_of": [{"nope": 1}]},
        {"weight": "heavy"}, {"weight": {"gt": "1"}}, {"weight": 1.5}, {"weight": True}, {"weight": 2**80}, {"weight": {"in": [1, "x"]}},
        {"weight": {"range": [1, None]}}, {"weight": {"gt": None}}, {"weight": {"contains": 1}}, {"weight": {"is_null": "false"}},
        {"item": 5}, {"item": {"contains": None}}, {"item": "a\x00"}, {"day": "soon"}, {"day": "2026-01-01"}, {"id": "x"}, {"id": 5},
        {"any_of": [{"weight": "heavy"}]},
    ):  # fmt: skip
        got = await refused(arc.relay.list("trialline", filters))
        check(f"refused: {str(filters)[:70]}", got == 400, got)


async def totals(check):
    async def total(aggregates, filters=None, **options):
        return await arc.relay.aggregate("trialline", filters, aggregates=aggregates, **options)

    got = await total({"n": ("count", "*"), "filled": ("count", "weight"), "sum": ("sum", "weight"), "avg": ("avg", "weight"), "min": ("min", "item"), "max": ("max", "weight")})
    check("totals of the whole table", got == {"n": 5, "filled": 4, "sum": 10, "avg": 2.5, "min": "100%", "max": 4}, got)
    got = await total({"n": ("count", "*")}, {"weight": {"gt": 1}})
    check("totals of the rows a filter finds", got == {"n": 3}, got)
    got = await total({"sum": ("sum", "weight")}, {"item": "none"})
    check("totals of no rows", got == {"sum": None}, got)
    got = {row["note_title"]: row["sum"] for row in await total({"sum": ("sum", "weight")}, group_by=["note_title"])}
    check("totals per group", got == {"a": 3, "b": 7, None: None}, got)
    for name, aggregates, options in (
        ("none", {}, {}), ("too many", {f"a{i}": ("count", "*") for i in range(11)}, {}), ("a name that is no name", {'n" x': ("count", "*")}, {}),
        ("no pair", {"n": "count"}, {}), ("another function", {"n": ("pg_sleep", "weight")}, {}), ("* of another function", {"n": ("sum", "*")}, {}),
        ("an unknown field", {"n": ("sum", "nope")}, {}), ("an unknown group", {"n": ("count", "*")}, {"group_by": ["nope"]}),
    ):  # fmt: skip
        got = await refused(total(aggregates, **options))
        check(f"totals refused: {name}", got == 400, got)


async def main(check):
    await arc.pgdb.execute("DELETE FROM trialline")
    for title in ("a", "b"):
        await arc.relay.save("trialnote", {"title": title})
    rows = [{"item": item, "note_title": title, "weight": weight, "day": dt.date(2026, 1, 1)} for item, (title, weight) in ROWS.items()]
    await arc.relay.save_many("trialline", rows)
    await finds(check)
    await wrong_ones(check)
    for limit in ("x", "5", 1.5, True, -1, [5]):
        got = await refused(arc.relay.list("trialline", limit=limit))
        check(f"refused: limit={limit!r}", got == 400, got)
    await totals(check)


run_checks(main)
