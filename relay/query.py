"""
relay.query
-------------------
The bounded Query Engine (Architecture §3.4) — filters, ordering, pagination,
single-hop relation resolution, and aggregates. Lives in Relay, not pgdb
(pgdb only ever executes SQL — arc.pgdb.fetch/fetch_one/fetch_val/execute
— and holds the schema registry every table's shape is read from; Relay is
where the vocabulary of "what a filter/field/order_by means" is decided and
turned into one parameterized SQL string).

Everything below is a pure function: schema in, (sql, params) out, no I/O,
no `pgdb` import beyond the type hints on Field/TableSchema (the same,
already-established minimal exception RelayProvider.register_hooks() takes
on pgdb.model.slugify_table_name — see relay/__init__.py). That purity is
deliberate: this is the first genuinely unit-testable surface in the project
(no live Postgres needed to assert what SQL a given filter dict produces),
which matters more here than anywhere else — this is "the single riskiest
piece of the whole system" per §3.4.

Scope, stated plainly (not an oversight list — a boundary):
  * filters: flat dict, implicit AND, one of a fixed operator set below,
    plus ONE bounded escape hatch for OR — the reserved `any_of` key (a
    list of at most MAX_ANY_OF_BRANCHES flat AND-dicts, OR'd together; a
    branch can't itself contain `any_of` — no nesting, no nested NOT, no
    arbitrary boolean expression tree). That's the actual complexity cliff
    every ORM falls off, and this stays well short of it.
  * order_by / fields / group_by: plain columns on the table itself only.
    No dotted paths, no joins — joins happen ONLY inside an explicit
    arc.relay.resolve(field, subfields), never implicitly.
  * resolve() is ONE hop deep, through REFERENCE fields only. A REFERENCE
    field's bare column value is already the target's real business key by
    default now (pgdb's target_field, docs/arc.MD) — resolve() is for
    pulling ADDITIONAL fields off the related row, not for reading the
    relation itself.
  * aggregates: group_by + count/sum/avg/min/max, no HAVING, no resolve().
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Context, Decimal, InvalidOperation
from typing import Any, Callable

# Another deliberate, minimal dependency Relay takes on pgdb's internals —
# same exception §3.2 already carves out for register_hooks()'s
# slugify_table_name import: type hints only, not a second query-building
# implementation duplicating pgdb's own field/schema knowledge.
from pgdb.fields import Field
from pgdb.model import TableSchema
from pgdb.validation import comparison_problem

from .resolvers import FieldResolver

MAX_ORDER_FIELDS = 5
MAX_AGGREGATES = 10
MAX_ANY_OF_BRANCHES = 10

# Only `like`/`ilike` (_LIKE_OPS) need these — unlike contains/startswith/
# endswith (_LIKE_WRAP_OPS), those pass the caller's ENTIRE pattern to
# Postgres verbatim, wildcards and all, instead of escaping the caller's
# value first and adding at most two wildcards of the engine's own
# choosing. Postgres's LIKE matcher backtracks; a pattern like
# "%_%_%_%_%_%_%x" is a cheap CPU-burn primitive once nothing bounds how
# many wildcards a caller can pack in. See admin.api.data_api._search_where
# for the sibling ILIKE surface — already safe by construction (it always
# escapes the caller's term before wrapping it), so it only needed a
# search-TERM-count bound, not this one.
MAX_LIKE_PATTERN_LENGTH = 200
MAX_LIKE_WILDCARDS = 10

#: Reserved top-level filter key — see parse_filters()'s any_of handling
#: and the module docstring's "Scope" section above.
ANY_OF_KEY = "any_of"

_COMPARISON_OPS: dict[str, str] = {
    "eq": "=",
    "ne": "<>",
    "gt": ">",
    "gte": ">=",
    "lt": "<",
    "lte": "<=",
}
_LIKE_OPS = frozenset({"like", "ilike"})
_LIKE_WRAP_OPS: dict[str, str] = {"contains": "%{}%", "startswith": "{}%", "endswith": "%{}"}
_SET_OPS = frozenset({"in", "not_in"})
_ALL_OPS = (
    frozenset(_COMPARISON_OPS)
    | _LIKE_OPS
    | frozenset(_LIKE_WRAP_OPS)
    | _SET_OPS
    | {"range", "is_null"}
)
_AGG_FNS = frozenset({"count", "sum", "avg", "min", "max"})

# pgdb.migrate.ddl.RefColumn's shape, duck-typed here (table/column/sql_type
# attributes) rather than imported — RelayProvider passes arc.pgdb.ref_columns()
# straight through; this module never constructs one itself.
RefColumns = dict[tuple[str, str], Any]
SchemaLookup = Callable[[str], TableSchema]


class QueryError(ValueError):
    """A caller's filters/fields/order_by/aggregates don't make sense
    against the schema — an unknown table/column/operator, a malformed
    operator value, a bound exceeded. Always the caller's mistake to fix.

    `str(exc)` is the full developer message (it lists the known columns).
    Over HTTP the gateway answers `http_status` with `public_message`, which
    names nothing the caller did not send, and logs the full message.
    `status=None` is for a mistake only a developer can make: a plain 500."""

    http_log_level = logging.ERROR

    def __init__(
        self,
        message: str,
        *,
        public: str = "Invalid query.",
        status: int | None = 400,
        code: str = "invalid_query",
    ) -> None:
        super().__init__(message)
        self.public_message = public
        self.http_status = status
        self.http_code = code


def quoted(name: Any) -> str:
    """A name the caller sent, safe to echo back to them."""
    return f"'{str(name)[:64]}'"


def unknown_columns(names: list) -> str:
    return f"Unknown column{'s' if len(names) > 1 else ''} {', '.join(quoted(n) for n in names)}."


@dataclass(frozen=True)
class Resolve:
    """Built by arc.relay.resolve(field, subfields, flat=True) — a marker
    placed inside a `fields=[...]` list telling the engine to LEFT JOIN
    through a REFERENCE field and pull specific columns off the related row.

    `subfields` entries are a column name or a (column, alias) pair.
    flat=True (the default): each one becomes its own top-level key —
    `<field>_<column>` ("department_dept_name"), or exactly the alias when
    one is given. flat=False: they nest under `field`, row["department"] =
    {"dept_name": ..., ...}, the alias (or column name) being the inner key.
    One hop only — `field` must itself be a plain column name on the base
    table, never another Resolve or a dotted path."""

    field: str
    subfields: tuple[tuple[str, str | None], ...]
    flat: bool = True

    def __post_init__(self) -> None:
        normalized = tuple(
            (sf, None) if isinstance(sf, str) else (sf[0], sf[1]) for sf in self.subfields
        )
        object.__setattr__(self, "subfields", normalized)


_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
MAX_IDENTIFIER_LENGTH = 63  # Postgres silently truncates longer identifiers


@dataclass(frozen=True)
class OutCol:
    """One selected column of a `fields` list, validated: where it comes
    from, the SQL alias it is selected under, and where it lands in the
    result row — top-level `key` (block=None) or `key` inside the nested
    dict `block`."""

    source: str  # "employee.employee_code" — for error messages only
    column: str  # the real column name
    ref_field: str | None  # the REFERENCE field it is joined through; None = a column of the base table
    sql_alias: str
    key: str  # result key (top-level when block is None, else key inside `block`)
    block: str | None = None


def _check_alias(alias: str, what: str) -> str:
    if not isinstance(alias, str) or not _ALIAS_RE.match(alias):
        raise QueryError(
            f"{what}: alias {alias!r} must be a plain identifier (letters, digits, "
            f"underscores; not starting with a digit).",
            public="Invalid 'fields'.",
        )
    if len(alias) > MAX_IDENTIFIER_LENGTH:
        raise QueryError(
            f"{what}: the name {alias!r} is longer than {MAX_IDENTIFIER_LENGTH} characters — "
            f"give it a shorter alias.",
            public="Invalid 'fields'.",
        )
    return alias


def plan_fields(fields: list[Any]) -> list[OutCol]:
    """Validates a `fields` list's OUTPUT side (aliases, name collisions) and
    returns one OutCol per distinct selected column, in order. Pure — it does
    not look at any schema (build_select checks columns exist). Both
    build_select (the SQL) and the row shaper read this same plan, so what is
    selected and how it is named can never disagree."""
    plan: list[OutCol] = []
    seen: tuple[dict, dict] = ({}, {})
    for item in fields:
        if isinstance(item, Resolve):
            for column, alias in item.subfields:
                if alias is not None:
                    _check_alias(alias, f"arc.relay.resolve('{item.field}', ...)")
                if item.flat:
                    key = alias or f"{item.field}_{column}"
                    out = OutCol(
                        f"{item.field}.{column}", column, item.field, key, key, None
                    )
                else:
                    key = alias or column
                    out = OutCol(
                        f"{item.field}.{column}", column, item.field, f"{item.field}.{key}", key, item.field
                    )
                _register(plan, seen, out)
        elif isinstance(item, FieldResolver):
            _register(plan, seen, OutCol(item.field, item.field, None, item.field, item.field, None))
        else:
            if isinstance(item, (tuple, list)):
                if len(item) != 2 or not all(isinstance(p, str) for p in item):
                    raise QueryError(
                        f"a field given as a pair must be (column, alias) with two strings, got {item!r}.",
                        public="Invalid 'fields'.",
                    )
                column, alias = item
                _check_alias(alias, f"field '{column}'")
            else:
                column, alias = item, item
            _register(plan, seen, OutCol(column, column, None, alias, alias, None))
    return plan


def _register(plan: list[OutCol], seen: tuple[dict, dict], out: OutCol) -> None:
    if len(out.sql_alias) > MAX_IDENTIFIER_LENGTH:
        raise QueryError(
            f"the output name {out.sql_alias!r} is longer than {MAX_IDENTIFIER_LENGTH} "
            f"characters — give '{out.source}' a shorter alias.",
            public="Invalid 'fields'.",
        )
    top, inner = seen  # top: key -> (source, is_block); inner: (block, key) -> source

    def clash(other: str) -> QueryError:
        return QueryError(
            f"fields produce the output key '{out.key}' twice ({other} and {out.source}) — "
            f"give one of them a different alias.",
            public="Invalid 'fields'.",
        )

    if out.block is None:
        if out.key in top:
            source, is_block = top[out.key]
            if not is_block and source == out.source:
                return  # the same column listed twice: harmless, selected once
            raise clash(source)
        top[out.key] = (out.source, False)
    else:
        if out.block in top and not top[out.block][1]:
            raise clash(top[out.block][0])
        if (out.block, out.key) in inner:
            raise clash(inner[(out.block, out.key)])
        top.setdefault(out.block, (out.source, True))
        inner[(out.block, out.key)] = out.source
    plan.append(out)


def _escape_like(value: str) -> str:
    """Escapes literal %, _, and \\ in a caller-supplied value before it's
    wrapped with % for contains/startswith/endswith — otherwise a value that
    happens to contain '%' or '_' would silently turn into an unintended
    wildcard (not an injection risk, still parameterized, but a real
    correctness bug: a search for "100%" matching more than the caller
    meant)."""
    return str(value).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _field_sql_type(table: str, field: Field, ref_columns: RefColumns) -> str:
    """The field's REAL physical SQL type — field.sql_type() alone is wrong
    for a REFERENCE field with a non-default target_field (it always
    returns "UUID"; see Field.target_field's docstring in pgdb.fields).
    Same helper shape as the fix already applied to pgdb's update_many.

    REFERENCE_PK (every table's `id`) and REFERENCE_UUID (a child table's `parent`) are pgdb's
    sentinel types for the system columns: both are plain UUID columns, but they have no entry in
    pgdb's SQL-type table, so field.sql_type() raises KeyError for them (a 500 on any `in` /
    `not_in` filter over `id` or `parent`)."""
    if field.type in ("REFERENCE_PK", "REFERENCE_UUID"):
        return "UUID"
    if field.type == "REFERENCE":
        return ref_columns[(table, field.name)].sql_type
    return field.sql_type()


ParsedFilters = list[tuple[Field, str, Any]]


def parse_filters(
    schema: TableSchema, filters: dict[str, Any] | None
) -> tuple[ParsedFilters, list[ParsedFilters]]:
    """Validates a raw filter dict into ((field, operator, value) triples,
    any_of OR-branches). `{"status": "Active"}` is sugar for
    `{"status": {"eq": "Active"}}`. The second element is empty unless the
    reserved `any_of` key is present — see the module docstring's "Scope"
    section. Each any_of branch is validated by recursing into this same
    function (rejecting a nested `any_of`), so a branch gets exactly the
    same column/operator/value checks a top-level filter dict does — no
    separate, easier-to-drift validation path for the OR case."""
    if filters is not None and not isinstance(filters, dict):
        raise QueryError(
            f"filters must be a dict such as {{'status': 'Active'}}, got "
            f"{type(filters).__name__} {filters!r} — if you meant to pass fields, "
            f"only get() and list() take them.",
            public="Invalid 'filters'.",
        )
    if not filters:
        return [], []

    filters = dict(filters)  # never mutate the caller's own dict
    any_of_raw = filters.pop(ANY_OF_KEY, None)

    columns = schema.columns_by_name
    unknown = [k for k in filters if k not in columns]
    if unknown:
        raise QueryError(
            f"unknown column(s) {unknown} on table '{schema.table}' (known: {sorted(columns)}).",
            public=unknown_columns(unknown),
        )

    parsed: ParsedFilters = []
    for name, raw in filters.items():
        field = columns[name]
        if isinstance(raw, dict):
            if len(raw) != 1:
                raise QueryError(
                    f"filter for '{name}' must have exactly one operator, got {list(raw)} — "
                    f"the engine doesn't support combining operators on one field (or OR/NOT "
                    f"grouping across fields) in this bounded first cut.",
                    public=f"Only one filter operator is allowed per field ({quoted(name)}).",
                )
            ((op, value),) = raw.items()
        else:
            op, value = "eq", raw
        if op not in _ALL_OPS:
            raise QueryError(
                f"filter '{name}': unknown operator '{op}' — expected one of {sorted(_ALL_OPS)}.",
                public=f"Unknown filter operator {quoted(op)}.",
            )
        if op == "is_null" and not isinstance(value, bool):  # "false" would count as true
            raise QueryError(f"filter '{name}': 'is_null' requires true or false, got {value!r}.", public=f"Invalid value for filter {quoted(name)}.")
        if op == "range" and (not isinstance(value, (list, tuple)) or len(value) != 2):
            raise QueryError(
                f"filter '{name}': 'range' requires a 2-element [min, max] list, got {value!r}.",
                public=f"Invalid value for filter {quoted(name)}.",
            )
        if op in _SET_OPS and not isinstance(value, (list, tuple)):
            raise QueryError(f"filter '{name}': '{op}' requires a list of values, got {value!r}.", public=f"Invalid value for filter {quoted(name)}.")
        if op in _LIKE_OPS:
            if not isinstance(value, str):
                raise QueryError(f"filter '{name}': '{op}' requires a string pattern, got {value!r}.", public=f"Invalid value for filter {quoted(name)}.")
            if len(value) > MAX_LIKE_PATTERN_LENGTH:
                raise QueryError(
                    f"filter '{name}': '{op}' pattern exceeds {MAX_LIKE_PATTERN_LENGTH} characters.",
                    public="The search pattern is too long.",
                )
            wildcards = value.count("%") + value.count("_")
            if wildcards > MAX_LIKE_WILDCARDS:
                raise QueryError(
                    f"filter '{name}': '{op}' pattern has {wildcards} wildcards, "
                    f"more than {MAX_LIKE_WILDCARDS} allowed.",
                    public="The search pattern has too many wildcards.",
                )
        parsed.append((field, op, value))

    any_of_branches: list[ParsedFilters] = []
    if any_of_raw is not None:
        if not isinstance(any_of_raw, (list, tuple)) or not any_of_raw:
            raise QueryError(
                f"'{ANY_OF_KEY}' must be a non-empty list of filter dicts, got {any_of_raw!r}.",
                public="Invalid 'any_of' filter.",
            )
        if len(any_of_raw) > MAX_ANY_OF_BRANCHES:
            raise QueryError(
                f"'{ANY_OF_KEY}' supports at most {MAX_ANY_OF_BRANCHES} branches, "
                f"got {len(any_of_raw)}.",
                public="Invalid 'any_of' filter.",
            )
        for branch in any_of_raw:
            if not isinstance(branch, dict) or not branch:
                raise QueryError(
                    f"each '{ANY_OF_KEY}' branch must be a non-empty filter dict, got {branch!r}.",
                    public="Invalid 'any_of' filter.",
                )
            if ANY_OF_KEY in branch:
                raise QueryError(
                    f"'{ANY_OF_KEY}' cannot be nested inside another '{ANY_OF_KEY}' branch.",
                    public="Invalid 'any_of' filter.",
                )
            branch_parsed, _ = parse_filters(schema, branch)
            any_of_branches.append(branch_parsed)

    return parsed, any_of_branches


def _check_value(name: str, op: str, value: Any, sql_type: str) -> None:
    """Refuses a value the field can't be compared with, by name: PostgreSQL's own error would be a server error, and
    does not say which filter it was. None is a value only where it can mean "no value": eq, ne, in and not_in."""
    problem = None
    if op in _LIKE_OPS or op in _LIKE_WRAP_OPS:
        if not sql_type.startswith(("VARCHAR", "TEXT")):
            problem = f"'{op}' needs a text field, this one is {sql_type}"
        elif not isinstance(value, (str, int, float, Decimal)) or isinstance(value, bool) or "\x00" in str(value):
            problem = "not a text"
    elif op != "is_null":
        for one in value if op in _SET_OPS or op == "range" else (value,):
            if one is None:
                problem = None if op in _SET_OPS or op in ("eq", "ne") else f"'{op}' needs a value"
            else:
                problem = comparison_problem(one, sql_type)
            if problem:
                break
    if problem:
        raise QueryError(f"filter '{name}': {problem} (got {repr(value)[:80]}).", public=f"Invalid value for filter {quoted(name)}.")


def render_where(
    table: str,
    parsed: ParsedFilters,
    any_of_branches: list[ParsedFilters] | None,
    ref_columns: RefColumns,
    *,
    start: int = 1,
) -> tuple[str, list[Any]]:
    """Turns parsed (field, op, value) triples into one parameterized WHERE
    fragment — implicit AND across all of them, AND'd together with one
    more clause if any_of_branches is given: each branch rendered as its
    own (already-AND'd) parenthesized group, OR'd together, exactly the
    way `parsed`'s own AND-clauses combine with everything else. Returns
    ("", []) when there's nothing at all — never "WHERE" with nothing
    after it.

    `any_of_branches` is passed as None (not just []) when recursing to
    render one branch's own clause below — a branch can never itself
    contain another any_of (parse_filters already rejects that), so there
    is no infinite recursion here, just one guaranteed-flat level.

    Every column reference is qualified with `table` — filters only ever
    name a plain column on the base table itself (never a resolve()d
    subfield, module docstring's "Scope" section), so this is never
    WRONG, but it IS required once a caller's `fields` also uses
    arc.relay.resolve(...): that introduces a LEFT JOIN, and an
    unqualified column name that happens to also exist on the joined
    table (id, on literally every table, but potentially any other name
    too) becomes ambiguous SQL — Postgres has no way to know which side's
    column a bare "id" means once there are two tables in scope. Found
    live: arc.relay.get(table, id, fields=[..., resolve(...)]) — get()
    always filters by "id" internally — raised AmbiguousColumnError
    unconditionally, on every single call, the moment resolve() was used
    at all."""
    clauses: list[str] = []
    params: list[Any] = []
    i = start
    for field, op, value in parsed:
        col = f'"{table}"."{field.name}"'
        sql_type = _field_sql_type(table, field, ref_columns)
        _check_value(field.name, op, value, sql_type)
        if value is None and op in ("eq", "ne"):  # in SQL nothing equals NULL, not even NULL
            clauses.append(f"{col} IS NULL" if op == "eq" else f"{col} IS NOT NULL")
        elif op in _COMPARISON_OPS:
            clauses.append(f"{col} {_COMPARISON_OPS[op]} ${i}")
            params.append(value)
            i += 1
        elif op in _LIKE_OPS:
            clauses.append(f"{col} {op.upper()} ${i} ESCAPE '\\'")
            params.append(value)
            i += 1
        elif op in _LIKE_WRAP_OPS:
            clauses.append(f"{col} ILIKE ${i} ESCAPE '\\'")
            params.append(_LIKE_WRAP_OPS[op].format(_escape_like(value)))
            i += 1
        elif op in _SET_OPS:
            # without its length: a cast to VARCHAR(5) cuts a longer value to 5 characters, and finds what it should not
            cast = sql_type.partition("(")[0]
            fn = "= ANY" if op == "in" else "<> ALL"
            clause = f"{col} {fn}(${i}::{cast}[])"
            if None in value:
                clause = f"({clause} OR {col} IS NULL)" if op == "in" else f"({clause} AND {col} IS NOT NULL)"
            clauses.append(clause)
            params.append([one for one in value if one is not None])
            i += 1
        elif op == "range":
            lo, hi = value
            clauses.append(f"{col} BETWEEN ${i} AND ${i + 1}")
            params.extend([lo, hi])
            i += 2
        elif op == "is_null":
            clauses.append(f"{col} IS NULL" if value else f"{col} IS NOT NULL")
        else:  # pragma: no cover - _ALL_OPS is exhaustive against the branches above
            raise AssertionError(f"unhandled operator {op!r}")

    if any_of_branches:
        branch_sqls: list[str] = []
        for branch in any_of_branches:
            branch_sql, branch_params = render_where(table, branch, None, ref_columns, start=i)
            branch_sqls.append(f"({branch_sql})")
            params.extend(branch_params)
            i += len(branch_params)
        clauses.append("(" + " OR ".join(branch_sqls) + ")")

    return " AND ".join(clauses), params


_NUMERIC = re.compile(r"NUMERIC\(\d+,\s*(\d+)\)")


def as_stored(value: Any, sql_type: str) -> Any:
    """`value` as a column of `sql_type` keeps it, for finding the row it was saved in: a DECIMAL column rounds what it
    is given, so 0.1 (as a float 0.1000000000000000055...) is stored as 0.10. Rounded as PostgreSQL does, halves away
    from zero. Anything that is no number is returned as it is, for the checks and the database to refuse."""
    numeric = _NUMERIC.match(sql_type)
    if numeric is None or isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return value
    try:
        number = Decimal(value)
        if not number.is_finite():
            return value
        digits = max(number.adjusted(), 0) + int(numeric[1]) + 2
        return number.quantize(Decimal(1).scaleb(-int(numeric[1])), rounding=ROUND_HALF_UP, context=Context(prec=digits))
    except (InvalidOperation, ValueError):
        return value


def build_match(
    table: str,
    schema: TableSchema,
    match_on: list[str],
    keys: list[tuple],
    *,
    limit: int | None,
    ref_columns: RefColumns,
) -> tuple[str, list[Any]]:
    """The rows that have one of `keys` (values in the order of `match_on`) in those columns, for save_many(): rows of
    (n, id), n being the key's place in `keys` from 1. At most `limit` rows per key. A None matches nothing, as in save().

    One array per column, so the statement is the same however many keys there are. The arrays have the column's type
    without its length or precision: a cast to VARCHAR(5) would cut a longer value off and match what is left of it."""
    columns = schema.columns_by_name
    arrays = ", ".join(
        f"${i}::{_field_sql_type(table, columns[name], ref_columns).split('(')[0]}[]" for i, name in enumerate(match_on, 1)
    )
    names = ", ".join(f"k{i}" for i in range(len(match_on)))
    matches = " AND ".join(f'"{table}"."{name}" = keys.k{i}' for i, name in enumerate(match_on))
    capped = "" if limit is None else f" LIMIT {int(limit)}"
    sql = (
        f"SELECT keys.n, found.id FROM unnest({arrays}) WITH ORDINALITY AS keys({names}, n) "
        f'CROSS JOIN LATERAL (SELECT id FROM "{table}" WHERE {matches}{capped}) AS found'
    )
    return sql, [list(values) for values in zip(*keys)]


def render_order_by(table: str, schema: TableSchema, order_by: list[str]) -> str:
    """Same table-qualification reasoning as render_where's own docstring
    — order_by only ever names a plain column on the base table, but once
    resolve() has introduced a LEFT JOIN, an unqualified name shared with
    the joined table (id, again, on every table) is ambiguous SQL."""
    if not isinstance(order_by, (list, tuple)):
        raise QueryError(
            f"order_by must be a list of column names such as ['-created_at'], got "
            f"{type(order_by).__name__} {order_by!r}.",
            public="Invalid 'order_by'.",
        )
    if len(order_by) > MAX_ORDER_FIELDS:
        raise QueryError(
            f"order_by supports at most {MAX_ORDER_FIELDS} fields, got {len(order_by)}.",
            public="Too many sort fields.",
        )
    columns = schema.columns_by_name
    parts = []
    for raw in order_by:
        desc = raw.startswith("-")
        name = raw[1:] if desc else raw
        if name not in columns:
            raise QueryError(
                f"unknown column '{name}' in order_by on table '{table}' (known: {sorted(columns)}).",
                public=unknown_columns([name]),
            )
        parts.append(f'"{table}"."{name}" {"DESC" if desc else "ASC"}')
    return ", ".join(parts)


def validate_limit(limit: int | None) -> None:
    if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit < 0):
        raise QueryError(
            f"limit must be a non-negative integer or None (fetch all), got {limit!r}.",
            public="Invalid 'limit'.",
        )


def _validate_limit_offset(limit: int | None, offset: int) -> None:
    validate_limit(limit)
    if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
        raise QueryError(f"offset must be a non-negative integer, got {offset!r}.", public="Invalid 'offset'.")


def build_select(
    table: str,
    schema: TableSchema,
    *,
    filters: dict[str, Any] | None,
    fields: list[str | tuple[str, str] | Resolve | FieldResolver] | None,
    order_by: list[str] | None,
    limit: int | None,
    offset: int,
    distinct: bool,
    ref_columns: RefColumns,
    schema_lookup: SchemaLookup,
) -> tuple[str, list[Any]]:
    """Builds one SELECT — the base primitive get()/list() both funnel
    through (get() is just this with filters={"id": ...} or a caller-given
    filter dict, limit=1)."""
    _validate_limit_offset(limit, offset)
    own_columns = schema.columns_by_name

    # No wildcard, anywhere: a caller must always name exactly the columns
    # it wants — `fields=None` (the old "SELECT *" default) and `fields=[]`
    # are both rejected the same way an unknown column name already is.
    # Two motivations, not one: security (the confirmed finding this
    # closes — `arc.relay.list("_users")` used to hand back
    # `password_hash` to any caller who simply forgot to think about
    # fields) and payload size (a caller reading three columns off a
    # fifty-column table no longer pays to serialize/transmit the other
    # forty-seven). `id` is NOT auto-added — "explicit" means explicit;
    # a caller that needs it back names it, same as any other column.
    if not fields:
        raise QueryError(
            f"table '{table}': 'fields' must be a non-empty list naming exactly the "
            f"columns you want — 'SELECT *' (fields=None or fields=[]) is not allowed. "
            f"Known columns: {sorted(own_columns)}.",
            public="Select at least one field.",
        )

    if not isinstance(fields, (list, tuple)):
        raise QueryError(
            f"table '{table}': 'fields' must be a list of column names such as ['full_name'], got "
            f"{type(fields).__name__} {fields!r} — if that is a filter dict, filters come before "
            f"fields: get(table, filters, fields).",
            public="Invalid 'fields'.",
        )
    plan = plan_fields(fields)
    select_parts: list[str] = []
    join_parts: list[str] = []
    checked_refs: set[str] = set()
    for out in plan:
        if out.ref_field is None:
            if out.column not in own_columns:
                raise QueryError(
                    f"unknown column '{out.column}' on table '{table}' (known: {sorted(own_columns)}).",
                    public=unknown_columns([out.column]),
                )
            select_parts.append(f'"{table}"."{out.column}" AS "{out.sql_alias}"')
            continue
        # A column pulled through arc.relay.resolve(): the join is validated and
        # added once per REFERENCE field, however many of its columns are asked for.
        if out.ref_field not in checked_refs:
            ref_field = own_columns.get(out.ref_field)
            if ref_field is None or ref_field.type != "REFERENCE":
                raise QueryError(
                    f"arc.relay.resolve('{out.ref_field}', ...): '{out.ref_field}' is not a "
                    f"REFERENCE field on table '{table}'.",
                    public=f"Invalid reference field {quoted(out.ref_field)}.",
                )
            ref = ref_columns.get((table, out.ref_field))
            if ref is None:  # defensive — every REFERENCE field always has one, see resolve_ref_columns
                raise QueryError(f"'{out.ref_field}' on table '{table}' has no resolvable target.", public=f"Invalid reference field {quoted(out.ref_field)}.")
            target_schema = schema_lookup(ref.table)  # raises pgdb.SchemaError if somehow missing
            target_columns = target_schema.columns_by_name
            wanted = [o.column for o in plan if o.ref_field == out.ref_field]
            unknown = [sf for sf in wanted if sf not in target_columns]
            if unknown:
                raise QueryError(
                    f"arc.relay.resolve('{out.ref_field}', ...): unknown column(s) {unknown} "
                    f"on table '{ref.table}' (known: {sorted(target_columns)}).",
                    public=f"Invalid reference field {quoted(out.ref_field)}.",
                )
            join_parts.append(
                f'LEFT JOIN "{ref.table}" AS "{out.ref_field}" '
                f'ON "{out.ref_field}"."{ref.column}" = "{table}"."{out.ref_field}"'
            )
            checked_refs.add(out.ref_field)
        select_parts.append(f'"{out.ref_field}"."{out.column}" AS "{out.sql_alias}"')

    parsed_filters, any_of_branches = parse_filters(schema, filters)
    where_sql, params = render_where(table, parsed_filters, any_of_branches, ref_columns, start=1)

    sql = f'SELECT {"DISTINCT " if distinct else ""}{", ".join(select_parts)} FROM "{table}"'
    sql += "".join(f" {j}" for j in join_parts)
    if where_sql:
        sql += f" WHERE {where_sql}"
    if order_by:
        sql += " ORDER BY " + render_order_by(table, schema, order_by)
    if limit is not None:
        sql += f" LIMIT {limit}"
    if offset:
        sql += f" OFFSET {offset}"
    return sql, params


def build_count(
    table: str, schema: TableSchema, *, filters: dict[str, Any] | None, ref_columns: RefColumns
) -> tuple[str, list[Any]]:
    parsed, any_of_branches = parse_filters(schema, filters)
    where_sql, params = render_where(table, parsed, any_of_branches, ref_columns, start=1)
    sql = f'SELECT count(*) FROM "{table}"'
    if where_sql:
        sql += f" WHERE {where_sql}"
    return sql, params


def build_exists(
    table: str, schema: TableSchema, *, filters: dict[str, Any] | None, ref_columns: RefColumns
) -> tuple[str, list[Any]]:
    """SELECT EXISTS(... LIMIT 1), not count(*) > 0 — a filter matching
    many rows still only needs Postgres to find ONE of them; count(*) has
    no reason to stop early, EXISTS does."""
    parsed, any_of_branches = parse_filters(schema, filters)
    where_sql, params = render_where(table, parsed, any_of_branches, ref_columns, start=1)
    inner = f'SELECT 1 FROM "{table}"'
    if where_sql:
        inner += f" WHERE {where_sql}"
    inner += " LIMIT 1"
    return f"SELECT EXISTS({inner})", params


def build_aggregate(
    table: str,
    schema: TableSchema,
    *,
    group_by: list[str] | None,
    aggregates: dict[str, tuple[str, str]],
    filters: dict[str, Any] | None,
    ref_columns: RefColumns,
) -> tuple[str, list[Any]]:
    if not aggregates:
        raise QueryError("aggregate() requires at least one entry in `aggregates`.", public="Invalid aggregate.")
    if len(aggregates) > MAX_AGGREGATES:
        raise QueryError(
            f"aggregate() supports at most {MAX_AGGREGATES} aggregates, got {len(aggregates)}.",
            public="Invalid aggregate.",
        )
    columns = schema.columns_by_name
    group_by = group_by or []
    unknown_group = [g for g in group_by if g not in columns]
    if unknown_group:
        raise QueryError(
            f"unknown column(s) {unknown_group} in group_by on table '{table}' (known: {sorted(columns)}).",
            public=unknown_columns(unknown_group),
        )

    select_parts = [f'"{g}"' for g in group_by]
    for alias, spec in aggregates.items():
        # The alias is the ONE caller-supplied identifier in the engine that
        # can't be validated against the schema (it's an output name, not a
        # column) — so it gets the same whitelist treatment everything else
        # here gets, or a '"' inside it would break out of the quoted
        # identifier position it's interpolated into below.
        if not isinstance(alias, str) or not alias.isidentifier():
            raise QueryError(
                f"aggregate alias {alias!r} must be a plain identifier "
                f"(letters, digits, underscores; not starting with a digit).",
                public="Invalid aggregate.",
            )
        if not isinstance(spec, (list, tuple)) or len(spec) != 2:
            raise QueryError(
                f"aggregate '{alias}': expected a (function, field) pair, got {spec!r}.",
                public="Invalid aggregate.",
            )
        fn, field_name = spec
        if fn not in _AGG_FNS:
            raise QueryError(
                f"aggregate '{alias}': unknown function '{fn}' — expected one of {sorted(_AGG_FNS)}.",
                public="Invalid aggregate.",
            )
        if field_name == "*":
            if fn != "count":
                raise QueryError(f"aggregate '{alias}': '*' is only valid with 'count'.", public="Invalid aggregate.")
            select_parts.append(f'{fn}(*) AS "{alias}"')
            continue
        if field_name not in columns:
            raise QueryError(
                f"aggregate '{alias}': unknown column '{field_name}' on table '{table}'.",
                public=unknown_columns([field_name]),
            )
        select_parts.append(f'{fn}("{field_name}") AS "{alias}"')

    parsed, any_of_branches = parse_filters(schema, filters)
    where_sql, params = render_where(table, parsed, any_of_branches, ref_columns, start=1)
    sql = f'SELECT {", ".join(select_parts)} FROM "{table}"'
    if where_sql:
        sql += f" WHERE {where_sql}"
    if group_by:
        sql += " GROUP BY " + ", ".join(f'"{g}"' for g in group_by)
    return sql, params
