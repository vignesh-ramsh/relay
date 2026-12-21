"""`fields` aliases and `arc.relay.resolve(..., flat=True)`.

Default is flat: a resolved column lands as its own top-level key (`department_dept_name`, or exactly its
alias). `flat=False` nests it under the reference field, as before. A `(column, alias)` pair renames any column.
Two columns that would land on the same key are refused. relay.query is pure, so the SQL, the plan and the row
shaping are all checked without a database; the last test runs against real Postgres when ARC_TEST_PG_DSN is set."""

import json
import os
from types import SimpleNamespace

import pytest
from pgdb.model import load_schema_file
from relay.query import QueryError, Resolve, build_select, plan_fields
from relay.reads import ReadsMixin


def _schema(tmp_path, stem, fields):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"fields": fields}))
    return load_schema_file(path, plugin="t")


@pytest.fixture
def world(tmp_path):
    dept = _schema(tmp_path, "department", [
        {"id": "AA01", "name": "dept_name", "type": "STRING", "length": 50},
        {"id": "AA02", "name": "code", "type": "STRING", "length": 10},
    ])
    desig = _schema(tmp_path, "designation", [
        {"id": "AA01", "name": "title", "type": "STRING", "length": 50},
        {"id": "AA02", "name": "grade", "type": "STRING", "length": 10},
    ])
    emp = _schema(tmp_path, "employee", [
        {"id": "AA01", "name": "employee_code", "type": "STRING", "length": 20},
        {"id": "AA02", "name": "first_name", "type": "STRING", "length": 50},
        {"id": "AA03", "name": "code", "type": "STRING", "length": 10},
        {"id": "AA04", "name": "department", "type": "REFERENCE", "target": "department"},
        {"id": "AA05", "name": "designation", "type": "REFERENCE", "target": "designation"},
    ])
    schemas = {s.table: s for s in (dept, desig, emp)}
    refs = {
        (emp.table, "department"): SimpleNamespace(table=dept.table, column="id"),
        (emp.table, "designation"): SimpleNamespace(table=desig.table, column="id"),
    }
    return SimpleNamespace(emp=emp, refs=refs, lookup=lambda t: schemas[t])


def _select(w, fields, **kw):
    return build_select(
        w.emp.table, w.emp, filters=kw.get("filters"), fields=fields, order_by=None, limit=None,
        offset=0, distinct=False, ref_columns=w.refs, schema_lookup=w.lookup,
    )


def resolve(field, subs, flat=True):
    return Resolve(field=field, subfields=tuple(subs), flat=flat)


# ---- the SQL ------------------------------------------------------------------------------------------------

def test_flat_default_names_each_column_field_underscore_column(world):
    sql, _ = _select(world, ["employee_code", resolve("department", ["dept_name", "code"])])
    assert '"department"."dept_name" AS "department_dept_name"' in sql
    assert '"department"."code" AS "department_code"' in sql
    assert sql.count('LEFT JOIN "department"') == 1


def test_alias_is_the_whole_key_in_flat_mode(world):
    sql, _ = _select(world, [("employee_code", "emp"), resolve("department", [("dept_name", "department")])])
    assert '"employee"."employee_code" AS "emp"' in sql
    assert '"department"."dept_name" AS "department"' in sql


def test_nested_mode_keeps_the_dotted_sql_alias(world):
    sql, _ = _select(world, [resolve("department", ["dept_name", ("code", "dcode")], flat=False)])
    assert '"department"."dept_name" AS "department.dept_name"' in sql
    assert '"department"."code" AS "department.dcode"' in sql


def test_two_resolves_on_one_field_share_one_join(world):
    sql, _ = _select(world, [resolve("department", ["dept_name"]), resolve("department", ["code"])])
    assert sql.count("LEFT JOIN") == 1


def test_plain_string_list_is_unchanged(world):
    sql, _ = _select(world, ["employee_code", "first_name"])
    assert sql.startswith('SELECT "employee"."employee_code" AS "employee_code", "employee"."first_name" AS "first_name" FROM')


# ---- what is refused ----------------------------------------------------------------------------------------

def test_two_columns_on_one_key_are_refused(world):
    with pytest.raises(QueryError, match="output key 'code' twice"):
        _select(world, [("employee_code", "code"), resolve("department", [("code", "code")])])


def test_alias_matching_a_plain_column_is_refused(world):
    with pytest.raises(QueryError, match="output key 'first_name' twice"):
        _select(world, ["first_name", ("employee_code", "first_name")])


def test_a_nested_block_cannot_share_a_name_with_a_plain_column(world):
    with pytest.raises(QueryError, match="twice"):
        _select(world, ["department", resolve("department", ["dept_name"], flat=False)])


def test_same_inner_key_twice_in_a_block_is_refused(world):
    with pytest.raises(QueryError, match="twice"):
        _select(world, [resolve("department", ["dept_name", ("code", "dept_name")], flat=False)])


def test_the_same_column_listed_twice_is_selected_once(world):
    sql, _ = _select(world, ["first_name", "first_name"])
    assert sql.count('AS "first_name"') == 1


@pytest.mark.parametrize("alias", ['a"b', "1abc", "has space", "", "x;drop"])
def test_alias_must_be_a_plain_identifier(world, alias):
    with pytest.raises(QueryError, match="plain identifier"):
        _select(world, [("employee_code", alias)])


def test_alias_too_long_for_postgres_is_refused(world):
    with pytest.raises(QueryError, match="longer than 63"):
        _select(world, [("employee_code", "x" * 64)])


def test_a_generated_flat_key_too_long_is_refused_with_advice(world):
    with pytest.raises(QueryError, match="shorter alias"):
        plan_fields([resolve("d" * 40, ["c" * 40])])


def test_pair_must_be_two_strings(world):
    with pytest.raises(QueryError, match="pair"):
        plan_fields([("a", "b", "c")])


def test_unknown_column_still_reported(world):
    with pytest.raises(QueryError, match="unknown column 'nope'"):
        _select(world, [("nope", "x")])
    with pytest.raises(QueryError, match="unknown column"):
        _select(world, [resolve("department", ["nope"])])


def test_resolve_on_a_non_reference_is_still_refused(world):
    with pytest.raises(QueryError, match="not a REFERENCE field"):
        _select(world, [resolve("first_name", ["x"])])


# ---- the rows -----------------------------------------------------------------------------------------------

FETCHED = [
    {"code": "E001", "department_dept_name": "Finance", "department_code": "FIN", "designation.title": "Analyst"},
]


def test_all_flat_rows_are_just_copied():
    fields = [("employee_code", "code"), resolve("department", ["dept_name", "code"])]
    fetched = [{"code": "E001", "department_dept_name": "Finance", "department_code": "FIN"}]
    assert ReadsMixin._shape_rows(fetched, fields) == fetched


def test_nested_block_is_gathered_and_aliases_apply():
    fields = ["first_name", resolve("department", [("dept_name", "name"), "code"], flat=False)]
    fetched = [{"first_name": "V", "department.name": "Finance", "department.code": "FIN"}]
    assert ReadsMixin._shape_rows(fetched, fields) == [
        {"first_name": "V", "department": {"name": "Finance", "code": "FIN"}}
    ]


def test_mixed_flat_and_nested_in_one_call():
    fields = [("employee_code", "code"), resolve("department", [("dept_name", "department")]),
              resolve("designation", ["title", "grade"], flat=False)]
    fetched = [{"code": "E1", "department": "Finance", "designation.title": "Analyst", "designation.grade": "G3"}]
    assert ReadsMixin._shape_rows(fetched, fields) == [
        {"code": "E1", "department": "Finance", "designation": {"title": "Analyst", "grade": "G3"}}
    ]


def test_a_missing_reference_is_none_flat_and_a_dict_of_none_nested():
    flat = ReadsMixin._shape_rows(
        [{"designation_title": None}], [resolve("designation", ["title"])])
    nested = ReadsMixin._shape_rows(
        [{"designation.title": None}], [resolve("designation", ["title"], flat=False)])
    assert flat == [{"designation_title": None}]
    assert nested == [{"designation": {"title": None}}]


def test_key_order_follows_the_fields_list():
    fields = ["b", resolve("d", ["x"], flat=False), "a"]
    rows = ReadsMixin._shape_rows([{"b": 1, "d.x": 2, "a": 3}], fields)
    assert list(rows[0]) == ["b", "d", "a"]


# ---- the public resolve() -----------------------------------------------------------------------------------

def test_public_resolve_defaults_to_flat_and_accepts_pairs():
    r = ReadsMixin.resolve(SimpleNamespace(), "department", ["dept_name", ("code", "dc")])
    assert r.flat is True and r.subfields == (("dept_name", None), ("code", "dc"))
    assert ReadsMixin.resolve(SimpleNamespace(), "department", ["code"], flat=False).flat is False


@pytest.mark.parametrize("bad", [[], "code", [1], [("a",)], [("a", 2)]])
def test_public_resolve_rejects_bad_subfields(bad):
    with pytest.raises(QueryError):
        ReadsMixin.resolve(SimpleNamespace(), "department", bad)


# ---- against a real database --------------------------------------------------------------------------------

PG = os.environ.get("ARC_TEST_PG_DSN")


@pytest.mark.skipif(not PG, reason="needs ARC_TEST_PG_DSN")
async def test_real_postgres_returns_the_documented_shapes(world):
    import asyncpg

    conn = await asyncpg.connect(PG)
    try:
        await conn.execute("""
            DROP TABLE IF EXISTS employee, department, designation;
            CREATE TABLE department(id uuid primary key, dept_name text, code text);
            CREATE TABLE designation(id uuid primary key, title text, grade text);
            CREATE TABLE employee(id uuid primary key, employee_code text, first_name text, code text,
                                  department uuid, designation uuid);
            INSERT INTO department VALUES ('00000000-0000-0000-0000-000000000001','Finance','FIN');
            INSERT INTO designation VALUES ('00000000-0000-0000-0000-000000000002','Analyst','G3');
            INSERT INTO employee VALUES
              (gen_random_uuid(),'E001','Vignesh','x','00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000002'),
              (gen_random_uuid(),'E002','Anitha','y','00000000-0000-0000-0000-000000000001',NULL);
        """)

        async def run(fields):
            sql, params = _select(world, fields)
            rows = await conn.fetch(sql + " ORDER BY 1", *params)
            return ReadsMixin._shape_rows(rows, fields)

        flat = await run([("employee_code", "code"), resolve("department", [("dept_name", "department")]),
                          resolve("designation", ["title"])])
        assert flat == [
            {"code": "E001", "department": "Finance", "designation_title": "Analyst"},
            {"code": "E002", "department": "Finance", "designation_title": None},
        ]
        nested = await run(["employee_code", resolve("designation", ["title", "grade"], flat=False)])
        assert nested[1] == {"employee_code": "E002", "designation": {"title": None, "grade": None}}
    finally:
        await conn.execute("DROP TABLE IF EXISTS employee, department, designation")
        await conn.close()
