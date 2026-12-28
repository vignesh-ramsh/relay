"""A bad `match_on` is answered with a sentence saying what is wrong, never a KeyError. No database: every case is
refused before anything is read or written."""

from types import SimpleNamespace

import pytest

from relay import RelayProvider, query

SCHEMA = SimpleNamespace(table="department", columns_by_name={"id": None, "code": None, "dept_name": None}, fields=[], unique_together=[])
DATA = {"code": "AT", "dept_name": "Automation Software"}
NOT_A_LIST = "match_on must be a non-empty list of field names"


def provider():
    kernel = SimpleNamespace(get=lambda name: SimpleNamespace(schema=lambda table: SCHEMA), has=lambda name: False)
    return RelayProvider(kernel)


@pytest.mark.parametrize(
    ("match_on", "data", "message"),
    [
        ("AT", DATA, NOT_A_LIST),
        ("", DATA, NOT_A_LIST),
        (5, DATA, NOT_A_LIST),
        ([], DATA, NOT_A_LIST),
        ([["code"]], DATA, NOT_A_LIST),
        (["cod"], DATA, "Unknown field in match_on"),
        (["cod", "nme"], DATA, "Unknown field in match_on"),
        (["code"], {"dept_name": "x"}, "match_on field 'code' is missing from the data being saved"),
    ],
)
@pytest.mark.parametrize("method", ["save", "save_many"])
async def test_a_bad_match_on_is_named(method, match_on, data, message):
    rows = data if method == "save" else [data]
    with pytest.raises(query.QueryError) as caught:
        await getattr(provider(), method)("department", rows, match_on=match_on)
    error = caught.value
    assert (error.public_message, error.http_status, error.http_code) == (message, 400, "invalid_match_on")
    assert str(error).startswith(f"{method}() on 'department': ")


async def test_an_unknown_field_is_named_to_the_developer_only():
    with pytest.raises(query.QueryError) as caught:
        await provider().save("department", DATA, match_on=["cod"])
    assert "['cod'] (known: ['code', 'dept_name', 'id'])" in str(caught.value)
    assert "cod" not in caught.value.public_message.split()


def test_a_row_updated_by_id_needs_no_match_on_field():
    provider()._check_match_on("save_many", "department", ["code"], [{"id": "1", "dept_name": "x"}])
