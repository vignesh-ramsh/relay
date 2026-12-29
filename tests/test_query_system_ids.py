"""`in` / `not_in` filters on a table's own `id` and on a child table's `parent`.

Those two columns are declared with pgdb's sentinel types REFERENCE_PK and REFERENCE_UUID, which have no entry in
pgdb's SQL-type table, so `Field.sql_type()` raises KeyError for them. relay.query needs a real type for the
`= ANY($n::<type>[])` cast, so `_field_sql_type` has to answer for them itself (they are plain UUID columns).
Before that, `{"id": {"in": [...]}}` was a 500 for every table. `eq` never needed the cast, which is why only the
set operators broke.

relay.query is pure (schema in, SQL out), so none of this needs a database."""

import json
from types import SimpleNamespace

import pytest
from pgdb.model import load_schema_file
from relay.query import QueryError, parse_filters, render_where

ID_A = "01a270a3-5201-768d-868c-ecd62fc887c3"
ID_B = "01a270a3-5201-7aa1-9c4e-0b2f4d6e8a10"


def _schema(tmp_path, stem, body):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps(body))
    return load_schema_file(path, plugin="t")


@pytest.fixture
def order(tmp_path):
    """A normal table: system `id`, one unique business key, one plain text field, one reference."""
    return _schema(
        tmp_path,
        "order_head",
        {
            "fields": [
                {"id": "AA01", "name": "number", "type": "STRING", "length": 20, "unique": True},
                {"id": "AA02", "name": "note", "type": "STRING", "length": 50},
                {"id": "AA03", "name": "customer", "type": "REFERENCE", "target": "customer"},
            ]
        },
    )


@pytest.fixture
def line(tmp_path):
    """A child table: system `id`, `parent` and `idx`."""
    return _schema(
        tmp_path,
        "order_line",
        {"child": True, "fields": [{"id": "AA01", "name": "sku", "type": "STRING", "length": 20}]},
    )


def _where(schema, filters, ref_columns=None):
    parsed, any_of = parse_filters(schema, filters)
    return render_where(schema.table, parsed, any_of, ref_columns or {})


def test_id_in_casts_to_uuid(order):
    sql, params = _where(order, {"id": {"in": [ID_A, ID_B]}})
    assert sql == f'"{order.table}"."id" = ANY($1::UUID[])'
    assert params == [[ID_A, ID_B]]


def test_id_not_in_casts_to_uuid(order):
    sql, params = _where(order, {"id": {"not_in": [ID_A]}})
    assert sql == f'"{order.table}"."id" <> ALL($1::UUID[])'
    assert params == [[ID_A]]


def test_child_parent_in_casts_to_uuid(line):
    sql, params = _where(line, {"parent": {"in": [ID_A, ID_B]}})
    assert sql == f'"{line.table}"."parent" = ANY($1::UUID[])'
    assert params == [[ID_A, ID_B]]


def test_child_id_in_casts_to_uuid(line):
    sql, _ = _where(line, {"id": {"in": [ID_A]}})
    assert sql == f'"{line.table}"."id" = ANY($1::UUID[])'


def test_id_in_combines_with_other_filters_and_numbers_params_in_order(order):
    sql, params = _where(order, {"note": "x", "id": {"in": [ID_A]}, "number": {"in": ["N-1", "N-2"]}})
    assert sql.count("$") == 3
    assert f'"{order.table}"."id" = ANY($2::UUID[])' in sql
    assert params == ["x", [ID_A], ["N-1", "N-2"]]


def test_eq_on_id_is_unchanged(order):
    sql, params = _where(order, {"id": ID_A})
    assert sql == f'"{order.table}"."id" = $1'
    assert params == [ID_A]


def test_plain_field_keeps_its_own_type(order):
    """The new branch is only for the two sentinel types: an ordinary field still gets its declared type, without its
    length (a cast to it would cut a longer value short, and find what was not asked for)."""
    sql, _ = _where(order, {"number": {"in": ["N-1"]}})
    assert sql == f'"{order.table}"."number" = ANY($1::VARCHAR[])'


def test_reference_field_still_uses_the_resolved_column_type(order):
    """A REFERENCE with a target_field stores that field's type, not UUID: relay must keep asking for the real one."""
    ref = {(order.table, "customer"): SimpleNamespace(sql_type="VARCHAR(30)")}
    sql, _ = _where(order, {"customer": {"in": ["C-1"]}}, ref)
    assert sql == f'"{order.table}"."customer" = ANY($1::VARCHAR[])'


def test_set_operators_still_need_a_list(order):
    with pytest.raises(QueryError):
        parse_filters(order, {"id": {"in": ID_A}})
