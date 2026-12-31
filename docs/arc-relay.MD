# ARC Relay — A Complete, Plain-English Guide

This document explains **everything** about `arc.relay` — what it is, every
method on it, every concept it introduces (hooks, whitelisting, the query
engine, background jobs, caching/locking, streaming), when to use each
piece, and how, with pseudo-code for all of it. Written so someone who has
never touched ARC before can read it top to bottom and understand the whole
system, and also use it as a reference to jump straight to one method later.

If you only read one section, read **"The Big Picture"**.

---

## 1. The Big Picture

`pgdb` (a separate plugin) owns the **shape** of your data — table
schemas, columns, types. `arc.relay` is everything you actually **do** with
that data:

- **Read and write rows** — `save`, `delete`, `get`, `list`, and their bulk
  cousins — all through one consistent API, regardless of which table.
- **React to changes** — "hooks" that run automatically before/after a row
  is saved or deleted (validation, side effects, cache invalidation, emails
  — anything).
- **Expose functions to the outside world** — turn a plain Python function
  into something callable over HTTP, with role-based access control, with
  one decorator.
- **Run background work** — fire off something that shouldn't block the
  request that triggered it, optionally durable (survives a restart) if
  the `lineup` plugin is installed.
- **Cache and lock** — simple helpers that use `redix` (Redis or Valkey)
  when it's installed, and quietly fall back to something weaker but still
  useful when it isn't.

**Mental model:** pgdb is the filing cabinet (labeled drawers, labeled
folders). Relay is the person at the desk who actually opens drawers, files
new paperwork, double-checks it before filing (hooks), answers the phone
when someone calls in asking for something (whitelisted functions), and
keeps a notepad of "call so-and-so back later" (background jobs).

### Where you get `arc.relay` from

Same as every other capability — after `arc.boot()`:

```python
import arc
arc.boot()

employee = await arc.relay.get("employee", employee_id, ["full_name", "email"])
```

You never construct a `RelayProvider` yourself. It's built once, during
boot, and everything after that is just calling methods on `arc.relay`.

### The three files a plugin can add, and what each is for

A plugin that wants to hang behavior off relay drops files into three
specific folders, and calls three matching `register_*` methods once, in
its own `register(kernel)`:

| Folder                              | Registered via              | Contains                                  |
|--------------------------------------|-------------------------------|---------------------------------------------|
| `plugins/<plugin>/hooks/<Table>.py`  | `kernel.get("relay").register_hooks(...)` | Hook functions for ONE table (filename = table name) |
| `plugins/<plugin>/api/*.py`          | `.register_api(...)`         | Whitelisted functions (callable + optionally HTTP-reachable) |
| `plugins/<plugin>/tasks/*.py`        | `.register_tasks(...)`       | Background/scheduled job functions          |

```python
def register(kernel):
    relay = kernel.get("relay")
    relay.register_hooks(Path(__file__).parent / "hooks")
    relay.register_api(Path(__file__).parent / "api")
    relay.register_tasks(Path(__file__).parent / "tasks")
```

Every file in each folder is auto-loaded (in filename order) — you never
manually list or import them.

---

## 2. CRUD — Reading and Writing Rows

Every method below works on ANY table pgdb knows about — you never
declare a table to relay itself, only which one you're operating on, by
name.

### 2.1 `await arc.relay.save(table, data, ...)`

**What it does:** Insert-or-update, one method. This is THE way to write a
row — you'll use this far more than raw insert/update.

**When to use it:** Any single-row create or update.

**What it returns:** `{"id": ...}`, not the row. Ask for more with
`output=[...]`; hooks always see the whole row either way.

```python
await arc.relay.save("employee", data)
# {"id": ...}
await arc.relay.save("employee", data, output=["employee_code", "status"])
# {"id": ..., "employee_code": "E001", "status": "Active"}
await arc.relay.save("employee", data, output=arc.relay.all_columns("employee"))
# the whole row
```

`output` must be a list of the table's field names, or the call is refused
before anything is written: 400 `invalid_output`.

**How to decide what happens:**

| What `data` contains          | What `save()` does                                              |
|---------------------------------|---------------------------------------------------------------------|
| `data["id"]` is set              | **Update** that exact row. If no row has that id, this is a hard error (a stale id never silently does nothing). |
| No `id`, but `match_on=[...]` given | **Look up** by those field(s) first: 0 matches → insert, 1 match → update, more than 1 → hard error (save() is always exactly one row) |
| Neither                         | Plain **insert**                                                     |

```python
# Insert (no id given)
employee = await arc.relay.save("employee", {"full_name": "Vignesh", "email": "v@x.com"})

# Update (id given)
await arc.relay.save("employee", {"id": employee["id"], "full_name": "V. Ramesh"})

# Upsert by a business key, not id
await arc.relay.save(
    "employee",
    {"employee_code": "E001", "full_name": "Vignesh"},
    match_on=["employee_code"],
)
```

`match_on` is a non-empty list of field **names**, and the data being saved must
hold a value for each. Anything else (`match_on="code"`, `match_on=[]`, a field
the table doesn't have, a named field left out of the data) is refused before
anything is read or written: 400 `invalid_match_on`, saying which it was.
`save_many()` does the same. Leave `match_on` out (or pass `None`) for a plain
insert.

**Concurrency note (worth knowing, rarely worth worrying about):** when
`match_on` doesn't correspond to a real database-level unique constraint,
`save()` wraps the whole "look up, then insert-or-update" sequence in a
lock, so two simultaneous calls with the same `match_on` values can't both
insert a duplicate. When `match_on` DOES match a real unique
column/constraint, the lock is skipped — Postgres's own constraint already
guarantees no duplicate, which is an even stronger guarantee. In that case
the rare loser of a simultaneous race gets pgdb's friendly duplicate-value
`ValidationError`, not a lock wait — catch it if two callers may really
save the same key at the same moment.

**Blocking insert or update on purpose — `allow_insert` / `allow_update`
(both default `True` — nothing changes unless you set one `False`):**

| Flag                  | Set to `False` to…                                                        |
|------------------------|----------------------------------------------------------------------------|
| `allow_insert=False`   | Refuse to create a new row — for an "edit this record" call that must fail loudly if there's nothing to update, instead of silently creating one. |
| `allow_update=False`   | Refuse to touch an existing row — for an import that should only ever add new rows, never overwrite one that's already there. |

```python
# "Edit" endpoint — must never accidentally create a new employee
await arc.relay.save(
    "employee", {"employee_code": "E001", "full_name": "Renamed"},
    match_on=["employee_code"], allow_insert=False,
)

# Import that must never overwrite an existing row
await arc.relay.save(
    "employee", {"employee_code": "E099", "full_name": "New Hire"},
    match_on=["employee_code"], allow_update=False,
)
```

Both raise `QueryError` (§11.2) the moment the BLOCKED branch turns out to
be the one that would have fired — checked after `match_on`'s lookup runs
(so which branch actually applies is known) but before any hook or write
happens, so a blocked attempt never partially happens. Passing both
`False` at once is rejected immediately — no call could ever succeed with
neither allowed. An explicit `id` always still means "update, or a hard
error if it doesn't exist," regardless of `allow_insert` — these flags
never turn a not-found id into an insert; they only gate the two branches
that were already capable of inserting (`match_on` with no match, and
plain no-id-no-`match_on`).

**Locking the row while you change it — `lock` / `lock_timeout`
(default `lock=False` — nothing changes unless you ask):**

When two requests change the same row at nearly the same moment, the
second one's hooks can read the row *before* the first one has finished,
and then overwrite its work. `lock=True` closes that: relay takes
Postgres's own row lock (`SELECT ... FOR UPDATE`) at the very start of the
write — before any hook runs — and holds it until that write commits or
rolls back.

| Call                                   | What a second writer experiences                       |
|-----------------------------------------|---------------------------------------------------------|
| `save(..., lock=True)`                   | Waits for the first writer to finish, up to `relay_lock_timeout_seconds` (5 by default), then works on the row as the first writer left it — its hooks' `ctx.old` is the fresh row. |
| `save(..., lock=True, lock_timeout=2)`   | Same, but waits at most 2 seconds. |
| `save(..., lock=True, lock_timeout=0)`   | Does not wait at all: if the row is taken, fails at once. |

```python
try:
    await arc.relay.save("document", {"id": doc_id, "status": "Approved"}, lock=True)
except arc.relay.RelayError as e:
    if e.code == "busy":            # status 409 — nothing was written
        ...                          # "someone else is editing this document, try again"
```

Running out of time, or being refused with `lock_timeout=0`, raises
`RelayError(status=409, code="busy")`. Over HTTP that is a normal 409
response. If Postgres breaks a deadlock against this write it is the same 409
`busy`. Both mean *nothing was written and trying again is
safe.*

Things worth knowing:
- **It locks the row being updated.** An insert has no row yet, so
  `lock=True` does nothing for it (for "don't create a duplicate" use
  `match_on` with a unique field, §2.1). Rows your hooks touch are not
  locked unless their own `save()` also passes `lock=True`.
- **A nested `save(lock=True)` on a row the outer write already locked
  never waits** — it is the same transaction. A write started with
  `new_transaction=True` is a different connection, so it *does* wait on
  the outer write's lock; with the timeout that shows up as a 409 instead
  of a hang.
- **Any `new_transaction=True` write started from inside another write
  (a hook) waits at most `relay_lock_timeout_seconds` for a row lock**,
  with or without `lock=True`. The limit exists because such a write on a
  row the outer write has already changed would wait for the outer write,
  which is waiting for it — something Postgres cannot detect as a
  deadlock. Instead it fails with a 409 `busy`. Writes that are not
  inside another write have no such limit.
- **It lasts exactly as long as the write.** There is no "release" call:
  commit or rollback (or the process dying) frees it. Keep slow work — an
  external API call, say — out of the hooks of a write that holds a lock,
  because every other writer is waiting on it.
- `lock_timeout` only means something together with `lock=True`, and
  cannot be negative; both are a `QueryError` otherwise.
- `save_many()`, `delete()` and `delete_many()` take the same two options —
  see §2.2 to §2.4.

**Who is recorded:** relay fills in `created_by`/`updated_by` itself — see
§9.3.

**Extra options:**
- `new_transaction=True` — run this write independently of whatever
  transaction might currently be open around the calling code (see §4.7).
- `skip_hooks=True` (or the individual `skip_validate` / `skip_before_save`
  / `skip_after_save` / `skip_after_commit` / `skip_on_rollback` flags) —
  see §4.6.

### 2.2 `await arc.relay.delete(table, id, ...)`

**What it does:** Soft-deletes one row by id (moves it to trash — pgdb's
own concern, not something relay decides).

**When to use it:** Deleting a single row.

```python
await arc.relay.delete("employee", employee_id)   # deleted_by: whoever is acting (§9.3)
```

Same `skip_hooks`/`skip_before_delete`/`skip_after_delete`/
`skip_after_commit`/`skip_on_rollback`/`new_transaction` options as `save()`
— see §4.6.

**`lock=True` / `lock_timeout=...`** work exactly as on `save()` (§2.1): the
row is locked before any hook runs, so a delete never races a save that is
changing the same row — it waits (up to `relay_lock_timeout_seconds`, 5 by
default), its `before_delete` hook sees the row as that save left it, and
running out of time is a 409 `busy` with nothing deleted.

```python
await arc.relay.delete("document", doc_id, lock=True)              # wait up to 5s
await arc.relay.delete("document", doc_id, lock=True, lock_timeout=0)   # fail at once if taken
```

### 2.3 `await arc.relay.save_many(table, rows, ...)`

**What it does:** The bulk version of `save()` — one shared transaction for
the whole batch (all rows succeed, or none do), but hooks still fire ONCE
PER ROW — a hook you write for `save()` works as it is with `save_many()`.

**When to use it:** Importing/updating many rows at once, where you want
one atomic all-or-nothing operation instead of looping `save()` calls
(looping would also open one transaction per row, and one hook failure
wouldn't roll back rows already committed).

```python
await arc.relay.save_many(
    "employee",
    [
        {"employee_code": "E001", "full_name": "A"},
        {"employee_code": "E002", "full_name": "B"},
    ],
    match_on=["employee_code"],
)
```

**What it returns:** a count and a message, not the rows. `output=` works
as on `save()` and adds `rows`:

```python
await arc.relay.save_many("employee", rows)
# {"count": 2, "message": "2 rows gets saved"}
await arc.relay.save_many("employee", rows, output=["employee_code"])
# {"count": 2, "message": "2 rows gets saved",
#  "rows": [{"id": ..., "employee_code": "E001"}, {"id": ..., "employee_code": "E002"}]}
```

`rows` holds inserted rows first, then updated ones, so it is **not** in the
order you passed them: put a business key in `output` to tell them apart.
`output=[]` gives the ids alone. `count` is rows written, so a `match_on`
that updates several records counts each of them.

**Rows may have different fields.** Each row is saved as `save()` would save it
on its own, so a batch can carry only the details each row has:

```python
await arc.relay.save_many(
    "employee",
    [
        {"employee_code": "E003", "full_name": "C", "disability": "Low vision"},
        {"employee_code": "E004", "full_name": "D"},
        {"id": existing_id, "status": "Left"},   # changes status, nothing else
    ],
)
```

- **A new row:** a field it leaves out, or sends empty (`None` or blank text),
  gets the column's default. With no default it is stored as you sent it, or
  `NULL` when left out. So an insert cannot put `NULL` into a column that has a
  default; update the row afterwards if you need that. `save()` does the same.
- **An existing row:** a field it leaves out keeps its value. A field sent as
  `None` is cleared; no default is put back.
- A required field with no default that a new row lacks refuses the whole batch.

**One real difference from `save()`:** with `match_on`, if MORE than one
existing row matches for a given input row, `save_many()` updates **all**
of them (an intentional fan-out) — `save()` would instead raise an error.
Pass `limit=N` to cap how many rows one input row's `match_on` is allowed
to touch, if you want a safety rail.

`match_on` lookups for the whole batch are done together (grouped with
`any_of`, §7.3), not one query per input row, so a large `save_many()`
with `match_on` does not turn into thousands of small reads.

**`allow_insert`/`allow_update` here too** (§2.1) — same meaning as
`save()`'s own, but checked ONCE for the whole batch, after every row's
insert-or-update kind is resolved: if even a single row in the batch would
have been an insert (with `allow_insert=False`) or an update (with
`allow_update=False`), the ENTIRE batch is rejected before anything is
written — consistent with `save_many()`'s existing all-or-nothing
contract (one row's problem already aborts everything else here; this is
just one more way a row can have a problem).

```python
# Import that must add ONLY new employees — if even one row's
# employee_code already exists, reject the whole file, nothing partial.
await arc.relay.save_many(
    "employee", rows, match_on=["employee_code"], allow_update=False,
)
```

**`lock=True` / `lock_timeout=...` here too** (§2.1 explains the idea):
every row the batch will UPDATE — including every row a `match_on` fan-out
reached — is locked together, before any hook runs and before the old rows
are read, and stays locked until the batch commits or rolls back. The
locks are taken in id order in one statement, so two overlapping batches
can never deadlock each other, and ONE wait limit covers the whole lock
step (not each row). If any row can't be had in time, the **whole batch**
fails with a 409 `busy` and nothing is written, the same
all-or-nothing contract as everything else here. Rows the batch inserts
have nothing to lock.

```python
await arc.relay.save_many("employee", rows, lock=True)                   # wait up to 5s for the lot
await arc.relay.save_many("employee", rows, lock=True, lock_timeout=0)   # any row taken -> 409 at once
```

### 2.4 `await arc.relay.delete_many(table, ids, ...)`

**What it does:** The bulk version of `delete()` — same one-shared-
transaction, hooks-fire-per-row shape as `save_many()`.

```python
await arc.relay.delete_many("employee", [id1, id2, id3])
```

**`lock=True` / `lock_timeout=...`** work as on `save_many()` (§2.3): every
row in `ids` is locked together, in id order, before any hook runs and
before the old rows are read, and stays locked until the batch commits or
rolls back. One wait limit covers the whole lock step. If any row can't be
had in time the **whole batch** fails with a 409 `busy` and nothing is
deleted. An id with no row locks nothing.

```python
await arc.relay.delete_many("employee", [id1, id2, id3], lock=True)                  # wait up to 5s for the lot
await arc.relay.delete_many("employee", [id1, id2, id3], lock=True, lock_timeout=0)  # any row taken -> 409 at once
```

### 2.5 `await arc.relay.get(table, filters, fields)`

**What it does:** Fetch exactly one row.

**When to use it:** Whenever you want a single, specific row.

```python
# by id
employee = await arc.relay.get("employee", employee_id, ["full_name", "email"])

# by any filter, exactly as list() takes it
employee = await arc.relay.get("employee", {"employee_code": "E001"}, ["full_name"])
employee = await arc.relay.get("employee", filters={"employee_code": "E001"}, fields=["full_name"])
```

The second argument is called `filters`, the same name every other read uses
(`list`, `count`, `exists`, `aggregate`). It takes the same
filter dict (§7). A bare string/UUID is a shortcut for `{"id": that}`.

**Which row you get when several match.** `get()` always returns the
**newest** matching row: it sorts by `id` descending before taking the first
(`ORDER BY id DESC LIMIT 1`). Ids pgdb generates are time-ordered UUIDv7s, so
the highest id is the most recently created row, and calling `get()` again
returns the same row even after other rows are edited. (A table whose ids
were generated some other way, such as random UUIDs, still gets one stable
answer, but "highest id" does not mean "newest".) This only makes the
answer repeatable. Filter on a unique field, or the id, when you need one
particular row. `list()` puts its rows in the same order (§2.6).

**Argument order.** It is `get(table, filters, fields)`. A call that gives
them the wrong way round, a list where the filters go and a dict or a row id
where the fields go, is put right automatically, because that combination cannot mean
anything else. Anything else that is the wrong shape (a missing filters
argument, a non-list `fields`) raises a `QueryError` that names the right
order.

**Important, easy to trip on:** `fields` is **required** — there's no
"give me everything" wildcard. You always name exactly the columns you
want back. (Reason: handing back a whole row by default is exactly how a
sensitive column like a password hash accidentally leaks to a client that
forgot to think about it.) Need every column? Use
`arc.relay.all_columns(table)`:

```python
all_fields = arc.relay.all_columns("employee")
employee = await arc.relay.get("employee", employee_id, all_fields)
```

### 2.6 `await arc.relay.list(table, filters, fields, *, ...)`

**What it does:** Fetch multiple rows, with filters/ordering/paging.

`filters` and `fields` are the second and third arguments, so
`list("employee", {"status": "Active"}, ["full_name"])` works, as does
naming them. Everything after them (`order_by`, `limit`, `offset`,
`distinct`, `new_transaction`) must be named. `count(table, filters)`, `exists(table, filters)` and
`aggregate(table, filters, *, group_by=..., aggregates=...)` take `filters`
second too, and take no fields. A list/dict pair in the wrong places is put
right, as for `get()`. With no filters, `list("employee", ["full_name"])` works too:
a list in second place on its own is the fields.

**Newest first unless you ask otherwise.** Without `order_by`, `list()` sorts
by `id` descending, as `get()` does, so `limit`/`offset` pages neither repeat
nor skip a row while the table stays the same. An `order_by` of yours replaces
it; end it with `"id"` or `"-id"` when several rows can share a value and you
page. One exception: a `distinct=True` list without `id` among its `fields` is
not sorted, because PostgreSQL can't sort distinct rows by a column that isn't
selected.

On a very large table, a filter that matches nothing (or only old rows) makes
PostgreSQL walk the whole `id` index looking for the newest ones. If a call like
that is slow, add an index on the filter field and `id` together.

**When to use it:** Any "give me several rows matching X" read.

```python
active = await arc.relay.list(
    "employee",
    filters={"status": "Active"},
    fields=["full_name", "email"],
    order_by=["-created_at"],
    limit=50,
    offset=0,
)
```

**The row cap you must know about:** if you don't pass `limit` at all,
you get a configured default (20 out of the box — the
`relay_list_default_limit` setting) — this protects you from "the day this
table quietly grows to 2 million rows and something forgot to page it."
Pass an explicit `limit=N` to change it for one call (rejected if it's over
`relay_list_max_limit`, 1000 by default), or `limit=None` to mean it
literally: fetch everything matching the filter, no cap, ever. See §7 for
the full filter syntax.

**`distinct=True`** returns each unique combination of the requested
`fields` once (`SELECT DISTINCT`):

```python
departments = await arc.relay.list(
    "employee", fields=["department_id"], filters={"status": "Active"}, distinct=True, limit=None,
)
```

### 2.7 `await arc.relay.count(table, filters=...)`

**What it does:** Just the count, no rows.

```python
n = await arc.relay.count("employee", filters={"status": "Active"})
```

**For a "page 3 of 12" screen**, call `list()` and `count()` with the same
filters. Keep the filters in one variable so the two cannot drift apart:

```python
filters = {"status": "Active"}
rows = await arc.relay.list("employee", filters, ["full_name"], order_by=["full_name"], limit=20, offset=40)
total = await arc.relay.count("employee", filters)
```

`count()` counts rows, not unique values. For the total behind a
`distinct=True` list, count them with `sql()` (§2.10):

```python
rows = await arc.relay.sql('SELECT count(DISTINCT "department_id") AS total FROM "employee"')
total = rows[0]["total"]
```

### 2.8 `await arc.relay.aggregate(table, ...)`

**What it does:** `GROUP BY` + `count`/`sum`/`avg`/`min`/`max`.

```python
# No group_by -> one dict for the whole table
totals = await arc.relay.aggregate(
    "employee", aggregates={"headcount": ("count", "*"), "total_salary": ("sum", "salary")},
)
# -> {"headcount": 42, "total_salary": 3150000}

# group_by -> a list of dicts, one per group
by_dept = await arc.relay.aggregate(
    "employee",
    group_by=["department_id"],
    aggregates={"headcount": ("count", "*")},
    filters={"status": "Active"},
)
# -> [{"department_id": "...", "headcount": 5}, {"department_id": "...", "headcount": 9}, ...]
```

No `HAVING`, no `resolve()` inside an aggregate — deliberately bounded, see
§7.

### 2.9 `arc.relay.resolve(field, subfields, flat=True)`

**What it does:** Used INSIDE a `fields=[...]` list to pull extra columns
off a related row through a `REFERENCE` field, in one query (a LEFT JOIN
under the hood) — not a second round trip per row.

**Flat by default.** Each pulled column becomes its own top-level key,
named `<field>_<column>`:

```python
rows = await arc.relay.list(
    "employee",
    fields=["full_name", arc.relay.resolve("department", ["dept_name", "code"])],
)
# -> [{"full_name": "...", "department_dept_name": "...", "department_code": "..."}, ...]
```

**Naming a column yourself.** An entry may be a `(column, alias)` pair; the
alias is then the *whole* key, with no prefix. Plain columns in `fields`
take the same pair form:

```python
fields=[
    ("employee_code", "code"),
    "email",
    arc.relay.resolve("department", [("dept_name", "department"), ("code", "dept_code")]),
]
# -> {"code": "E001", "email": "...", "department": "Finance", "dept_code": "FIN"}
```

**`flat=False` nests** the columns under the field name:

```python
arc.relay.resolve("department", ["dept_name", "code"], flat=False)
# -> {"department": {"dept_name": "Finance", "code": "FIN"}}

arc.relay.resolve("department", [("dept_name", "name"), "code"], flat=False)
# -> {"department": {"name": "Finance", "code": "FIN"}}   (aliases name the inner keys)
```

`flat` is set per `resolve(...)`, so one call can mix both styles. A row
whose reference is empty gives `None` for each flat key, and a dict of
`None`s when nested.

**Rules, all `QueryError`:**
- Two columns that would land on the same key are refused (`fields produce
  the output key 'code' twice (...) — give one of them a different alias`),
  and so is a nested block named like a plain column. The same column listed
  twice is harmless and selected once.
- An alias is a plain identifier (letters, digits, underscores, not starting
  with a digit) and at most 63 characters. A generated flat key that would
  exceed 63 (`<field>_<column>`) must be given a shorter alias.
- Several `resolve()` calls on the same reference field share one join.

One hop only — `field` must be a plain `REFERENCE` column on the table
you're querying, not a dotted path, and not another `resolve(...)`.

### 2.10 `await arc.relay.sql(statement, *params)`

**What it does:** The raw-SQL escape hatch, for the minority of queries the
bounded engine above deliberately doesn't try to cover (complex joins,
window functions, whatever). Parameters are always bound (`$1`, `$2`, ...)
— there is no string-formatting path anywhere in this system, so this is
still fully safe against SQL injection as long as you use `$N` placeholders
and pass values as `*params`, never by interpolating them into the string
yourself.

```python
rows = await arc.relay.sql('SELECT * FROM "employee" WHERE salary > $1', 50000)
```

**What it returns:** always a list of rows (each a dict), empty when nothing
matches. It is the only raw-SQL method, so take what you need from the list:

```python
rows = await arc.relay.sql('SELECT * FROM "employee" WHERE id = $1', employee_id)
row = rows[0] if rows else None

rows = await arc.relay.sql('SELECT count(*) AS total FROM "employee"')
total = rows[0]["total"]
```

`count(*)` and other aggregates without `GROUP BY` always give one row. Name the
column with `AS` to read it by that name.

In an API call, a statement that starts with `INSERT`, `UPDATE`, `DELETE` or
`MERGE` (or a `WITH` containing one) is part of the call's transaction like
any `save()` (§5.4a). So is a `SELECT ... FOR UPDATE` (or `FOR NO KEY UPDATE`):
its row locks are kept until the call ends, which makes "read, check, then
save" safe against another call doing the same.

### 2.11 `arc.relay.all_columns(table)`

**What it does:** Returns every real column name on a table, as a plain
list — for the (should-be-rare) case where you genuinely need the whole
row, without hand-maintaining your own column list that goes stale the
next time the schema changes.

```python
fields = arc.relay.all_columns("employee")
```

### 2.12 `await arc.relay.exists(table, filters, ...)`

**What it does:** Answers a plain yes/no — does at least one row match?
Same `filters` shape as `get()` (§2.5): a UUID/str means "by id," a dict means
the same filter operators `list()`/`count()` take (§7). Built on SQL
`EXISTS(... LIMIT 1)`, not a fetch-and-check-for-`None` or a
`count() > 0` — Postgres can stop at the very first match, so this stays
cheap even when the filter matches a huge number of rows.

**When to use it:** Whenever you only need to know IF something exists,
not what it looks like. `get(...) is not None` technically works too, but
fetches (and discards) a whole row's worth of columns just to answer the
same question.

```python
if await arc.relay.exists("employee", {"employee_code": "E001"}):
    arc.relay.throw("employee code already in use", code="duplicate_code")

if not await arc.relay.exists("employee", employee_id):
    arc.relay.throw("employee not found", status=404)
```

---

## 3. What Every Read/Write Method Shares

A few behaviors apply uniformly across every method in §2 — worth
understanding once, rather than re-explaining per method:

- **`new_transaction=True`** (available on every read/write method): by
  default, a call made from INSIDE a hook (or inside another relay call)
  shares the connection/transaction of whatever's already running — a
  `before_save` hook that reads another table sees that write's own
  not-yet-committed changes, for instance. Pass `new_transaction=True` to
  opt OUT of that sharing — for work that should succeed or fail
  independently of whatever it was called from.
- **One run is one transaction (§5.4a).** In an API call, a job, an `arc`
  command, a routine or a stream, every write joins the run's transaction,
  and every read after the first write sees what the run has written.
  `new_transaction=True` opts a single write out.
- **Filters always validate against the real schema.** An unknown column
  name, or an unsupported operator, always raises `QueryError` — never
  silently ignored, never a query that quietly returns nothing.
- **Every read/write always exists — there is no separate "ORM model"
  object to instantiate.** You always operate directly on `arc.relay` with
  a table name string; there's no `Employee.objects.filter(...)`-style
  class per table.

---

## 4. Hooks — Reacting to Writes

A **hook** is a plain async function that runs automatically at a specific
point in a row's save/delete lifecycle. This is how you attach validation,
side effects, and business logic to a table — without touching `save()`'s
own code, and without every caller of `save()` having to remember to also
call your validation function.

### 4.1 The full hook taxonomy

| Event           | Fires…                                                       | Can it stop the write? |
|-----------------|-----------------------------------------------------------------|--------------------------|
| `validate`      | Before the write, first                                         | Yes — raise/`arc.relay.throw()` to reject |
| `before_save`   | Before the write, after `validate`                               | Yes |
| `after_save`    | Right after the write (still inside the same transaction)        | Yes (raising here still rolls the whole write back) |
| `before_delete` | Before a soft-delete                                              | Yes |
| `after_delete`  | Right after a soft-delete (still inside the transaction)          | Yes |
| `after_commit`  | AFTER the transaction has genuinely, durably committed             | No — see §4.5 |
| `on_rollback`   | AFTER the transaction has genuinely rolled back (or this row's own nested write failed even though the outer one committed) | No — see §4.5 |

`validate`/`before_save`/`after_save`/`before_delete`/`after_delete` are
called **precommit** hooks — they run inside the write's own transaction,
so raising from any of them aborts the whole write (nothing is saved).
`after_commit`/`on_rollback` are **postcommit** hooks — the transaction's
fate is already sealed by the time they run, so nothing they do can change
the outcome (and an exception inside one of them is logged and swallowed,
never allowed to look like the write itself failed).

### 4.2 Writing a hook

```python
# plugins/hrms/hooks/Employee.py
# Filename matches the TABLE name exactly.

import arc

@arc.relay.validate
async def reject_negative_salary(ctx):
    if ctx.doc.salary is not None and ctx.doc.salary < 0:
        arc.relay.throw("salary cannot be negative", code="invalid_salary")

@arc.relay.after_save
async def notify_on_status_change(ctx):
    if ctx.doc.old and ctx.doc.old.status != ctx.doc.status:
        arc.relay.log(f"{ctx.doc.full_name} status changed to {ctx.doc.status}")

@arc.relay.after_commit
async def send_welcome_email(ctx):
    if ctx.doc.is_new:
        await arc.mail.send(to=ctx.doc.email, subject="Welcome!", body="...")
```

Every hook decorator (`@arc.relay.validate`, `.before_save`, `.after_save`,
`.before_delete`, `.after_delete`, `.after_commit`, `.on_rollback`) only
works inside a file loaded by `register_hooks()` — the decorator has no
effect (raises) used anywhere else, because it needs to know which TABLE
it's attaching to, and that's inferred from the filename at load time.

**Multiple hooks on the same event, same table** are all called, in the
order they were registered (normally, the order they appear in the file).

### 4.3 `ctx` — what a hook actually receives

Every hook receives one argument, `ctx` (a `HookContext`), whose exact
shape depends on which event fired it:

| Field       | Meaning                                                                    |
|-------------|-------------------------------------------------------------------------------|
| `ctx.table` | Table name, always                                                             |
| `ctx.old`   | The row as it was BEFORE this write (plain dict, or `None` on insert)          |
| `ctx.payload` | The exact dict the caller passed for this write — **mutable**; editing it changes what actually gets saved |
| `ctx.new`   | The row as it now is, AFTER the write (only set from `after_save` onward)      |
| `ctx.doc`   | A friendlier view over the same data — see §4.4                               |
| `ctx.error` | Only set for `on_rollback` — the exception that caused the rollback           |
| `ctx.conn`  | The write's own database connection, in `validate`/`before_save`/`after_save`/`before_delete`/`after_delete`; `None` in `after_commit`/`on_rollback` (the connection is back in the pool by then). Rarely needed: every `arc.relay.*` call inside a hook already runs on it. Use it only when calling pgdb directly with `conn=` |

### 4.4 `ctx.doc` — the friendly way to read/write fields

`ctx.doc` is an attribute-AND-dict-style view over the row:

```python
ctx.doc.salary          # attribute access
ctx.doc["salary"]        # same thing, dict-style
ctx.doc.get("salary")    # same, with a default
ctx.doc.old.salary       # the value BEFORE this write (None on insert)
ctx.doc.is_new           # True on insert, False on update — actually a
                          # constructor flag, read it via ctx.doc._is_new
                          # is discouraged; check `ctx.old is None` instead
```

**During `validate`/`before_save`** (the write hasn't happened yet), `doc`
is a LIVE view: whatever's in the pending payload, overlaid on the old row
— so `doc.salary` already reflects "what this row will look like after this
write." Setting `doc.salary = 50000` is a shortcut for editing
`ctx.payload["salary"]` directly — same effect, friendlier syntax.

**From `after_save` onward**, `doc` is replaced with the REAL, persisted
row and becomes **read-only** — attempting to write to it raises, same as
`doc.old` always being read-only.

A field this write doesn't touch reads the same value from `doc.X` and
`doc.old.X` — they're not two separately-tracked copies, they fall through
to the same underlying old-row value.

### 4.5 Why `after_commit`/`on_rollback` are special (and why it matters)

This is the one subtlety worth genuinely understanding, not just knowing
the name of: **a nested write's "commit" isn't necessarily real yet.**

If a `before_save` hook on table A calls `arc.relay.save()` on table B, B's
write shares A's own connection/transaction (see §3) — Postgres turns B's
"transaction" into a mere SAVEPOINT. If A's write later fails for any
reason, B's SAVEPOINT rolls back too, even though B's own write, by itself,
looked completely successful.

Because of that, relay doesn't fire `after_commit`/`on_rollback` the
instant each individual write's own code block finishes — it **defers**
them until the OUTERMOST write in the whole chain has genuinely resolved,
then decides, per nested write, which event it actually gets:

- Outer write committed, and this row's own write succeeded → `after_commit`
- Outer write committed, but THIS row's own nested write failed on its own → `on_rollback` (its own SAVEPOINT rolled back, even though the outer one carried on)
- Outer write rolled back entirely → `on_rollback` for every row involved, regardless of each one's own individual outcome

**What this means practically:** never do anything in `after_save` that
must only happen if the data is truly, durably saved (sending a
confirmation email, calling an external API) — use `after_commit` for
that. Use `after_save` for things that should be undone automatically if
the write rolls back (because it's still inside the same transaction).

### 4.6 Skipping hooks on purpose

Every write method accepts `skip_hooks=True` (skip everything) or
individual `skip_validate`/`skip_before_save`/`skip_after_save`/
`skip_before_delete`/`skip_after_delete`/`skip_after_commit`/
`skip_on_rollback` flags:

```python
# A bulk import that wants raw speed and doesn't want a hundred emails sent
await arc.relay.save_many("employee", rows, skip_hooks=True)

# Still validate, but skip the side-effecting after_save (e.g. "don't
# re-notify anyone" during a data migration)
await arc.relay.save("employee", data, skip_after_save=True)
```

These are **scoped to exactly that one call** — never silently inherited.
If a hook itself makes its OWN nested `save()`/`delete()` call, that nested
call starts from "skip nothing" unless you explicitly pass skip flags to
IT too.

### 4.7 Nested writes and independent writes

By default, a write made from inside a hook shares the enclosing write's
connection and transaction — so if the OUTER write later fails, the
nested one rolls back with it (real nested-transaction correctness, for
free, via Postgres SAVEPOINTs). Pass `new_transaction=True` on the nested
call if you specifically want it to succeed or fail on its own, completely
independent of whatever triggered it.

There's also a hard safety limit: writes can only nest 10 levels deep
(`a hook's save() triggers another hook's save()...`) before relay raises
a clear error — almost always a sign of an accidental infinite loop, not a
legitimate call chain.

---

### 4.8 `arc.relay.hooks()` — list every hook

**What it does:** Returns every registered hook as a list of dicts —
`table`, `event`, `handler`, `plugin`, `file`, `line`, and `position` (its
place in the run order among hooks of the same table and event), sorted by
table then event. Read-only: the hooks counterpart of
`arc.relay.whitelisted()` (§5.7), used by `arc events` and handy for "what
runs when this table is saved?"

```python
for h in arc.relay.hooks():
    if h["table"] == "employee":
        print(h["event"], h["position"], h["plugin"], f'{h["file"]}:{h["line"]}')
```

---

## 5. Whitelisting — Making a Function Callable (and Reachable Over HTTP)

**A "whitelisted function" is the ONLY way anything becomes reachable from
outside the process in ARC.** There is no automatic REST-per-table
routing anywhere — you always explicitly write and decorate the function
that should be callable.

### 5.1 `@arc.relay.whitelist(...)`

**What it does:** Registers a plain async function two ways at once:
1. Always callable directly, in-process, via `arc.relay.call(name, **kwargs)`.
2. ADDITIONALLY wired up as a real HTTP route, if the `gateway` plugin is
   installed.

**When to use it:** Any function you want to expose — to the CLI, to a
scheduled job, to a frontend, to another plugin calling in.

```python
# plugins/hrms/api/employee_api.py

import arc

@arc.relay.whitelist(methods=["GET"], roles=["HR", "Admin"])
async def get_employee(employee_id: str) -> dict:
    row = await arc.relay.get("employee", employee_id, ["full_name", "email"])
    if row is None:
        arc.relay.throw("employee not found", status=404)
    return row

@arc.relay.whitelist(methods=["POST"], roles=["Guest"], path="/signup")
async def public_signup(email: str, full_name: str) -> dict:
    return await arc.relay.save("employee", {"email": email, "full_name": full_name})
    # the caller gets {"id": ...} only. Add output=[...] for more fields, and
    # name only the ones this caller may see (§2.1)
```

**Options:**

| Option           | Meaning                                                                                          |
|-------------------|-------------------------------------------------------------------------------------------------------|
| `methods`         | Which HTTP verbs reach this function. Omit it entirely and EVERY verb works — the function body (and `dry_run`, see below) decides what actually happens, RPC-style. Pass an explicit list (e.g. `["POST"]`) to restrict. |
| `roles`           | Which caller roles may call this over HTTP. Omit it and the default is "any authenticated caller" (**not public** — that's a deliberate, safe default). Public access always needs an explicit `roles=["Guest"]`, never a fallback. |
| `path`            | The URL. Defaults to `/api/v1/<plugin>.<function_name>` if you don't set one. May contain `{name}` placeholders (`path="/files/{file_id}"`); each becomes a parameter, and it **wins over** a query-string or body value of the same name. |
| `max_body_bytes`  | A per-route body-size ceiling, if this one route needs a bigger (or smaller) limit than the project-wide default. |
| `etag`            | Conditional GET. Default (`None`) = on for GET/QUERY: the response gets a strong ETag, and a request with a matching `If-None-Match` gets an empty 304 instead of the full body. Pass `etag=False` for a response that differs on every call. Has no effect on other verbs. |
| `trace`           | Default (`None`) = traced like everything else. `trace=False` gives this route no OpenTelemetry span — for noisy endpoints such as health checks. The global tracing settings still decide everything else. |
| `stream_body`     | `True` for a big upload: the body is not read into memory first. The function must declare a `request` parameter and read `request.stream.chunks()` as pieces arrive; roles are checked before the first byte, and `max_body_bytes` is enforced while streaming. Registering it raises if the installed gateway can't stream. |

`methods=None` means all of `GET`, `QUERY`, `POST`, `PUT`, `PATCH` and `DELETE`.

```python
@arc.relay.whitelist(methods=["GET"], path="/files/{file_id}", etag=False)
async def file_info(file_id: UUID) -> dict:
    ...

@arc.relay.whitelist(methods=["POST"], stream_body=True, max_body_bytes=500 * 1024 * 1024)
async def upload(request) -> dict:
    async for chunk in request.stream.chunks():   # or: await request.stream.read_all(max_bytes=...)
        ...
```

Every whitelisted function also feeds the auto-generated API docs at
`/openapi`: its parameters (or its Struct payload) and return type become
that route's request and response schema.

The function's own name becomes part of its identity:
`arc.relay.call("hrms.get_employee", employee_id=...)` — `<plugin>.<function name>`.

### 5.2 Parameters: typed and automatically coerced

A URL query string only ever carries text — there's no such thing as a
"real" integer or boolean in a URL. If you annotate a parameter with a
plain type relay recognizes (`int`, `float`, `bool`, `str`, `UUID`, `date`,
`datetime`, `time` — or one of those with `| None`), relay automatically
converts the incoming text into that real type before your function ever
runs, and rejects a bad value with a clear 400 error naming the parameter
— you never hand-parse `request.query_params` yourself.

```python
@arc.relay.whitelist(methods=["GET"])
async def list_active(limit: int = 20, since: datetime | None = None) -> list[dict]:
    filters = {"status": "Active"}
    if since:
        filters["created_at"] = {"gte": since}
    return await arc.relay.list("employee", filters=filters, fields=["full_name"], limit=limit)
```

**Alternative style — one typed "payload" parameter:** instead of several
individually-coerced scalar parameters, a function may declare ONE
parameter typed as an `arc.codec.Struct` — the WHOLE request body/query
gets decoded and validated against that shape in one shot:

```python
class CreateEmployeePayload(arc.codec.Struct):
    full_name: str
    email: str
    salary: float | None = None

@arc.relay.whitelist(methods=["POST"])
async def create_employee(payload: CreateEmployeePayload) -> dict:
    return await arc.relay.save("employee", {"full_name": payload.full_name, "email": payload.email})
```

Pick one style per function: either "several typed scalar params" or
"one Struct payload param." With a Struct parameter, every incoming value
(query string, body, path placeholders) goes into the Struct, and only the
injected names of §5.3 may sit beside it. Anything else — a second Struct,
a plain `note: str`, an untyped parameter — is refused with `RuntimeError`
when the function is registered, since it could never receive a value.
A path placeholder fills the Struct field of the same name:

```python
class UpdateOrder(arc.codec.Struct):
    order_id: str        # from the {order_id} placeholder
    qty: int             # from the body

@arc.relay.whitelist(methods=["POST"], path="/orders/{order_id}")
async def update_order(payload: UpdateOrder, identity=None) -> dict:
    ...
```

### 5.3 Parameters that get injected automatically

Declare a parameter with one of these EXACT names, and relay fills it in
for you — the caller can never forge these via the query string or body:

| Parameter name | What you get |
|------------------|----------------|
| `identity`       | The resolved caller identity (or `None`) — who's actually calling |
| `client_ip`      | The caller's real IP (proxy-aware)                                  |
| `cookies`        | The request's cookies, as a dict                                    |
| `headers`        | The request's headers                                               |
| `request`        | The raw request object, for the rare case a JSON-kwargs shape can't represent what you need (e.g. reading an uploaded file's raw bytes) |
| `request_id`     | This request's own correlation id (also visible in logs)            |
| `dry_run`        | `True` when this call came in over a "safe" verb (GET/QUERY) against a write-capable endpoint — see §5.4 |

```python
@arc.relay.whitelist(methods=["POST"])
async def change_my_password(new_password: str, identity=None) -> dict:
    await arc.relay.save("_users", {"id": identity.user_id, "password_hash": hash_it(new_password)})
    return {"ok": True}
```

### 5.4 `dry_run` — a safety net for accidental writes over GET

If someone calls a write-capable, unrestricted (`methods=None`) endpoint
with GET (or QUERY — the two "safe" verbs), relay automatically makes every `arc.relay.save`/`save_many`/
`delete`/`delete_many` call made during that request roll back at the very
end — **whether or not the function itself asked for the `dry_run`
kwarg.** This is why leaving `methods` unrestricted is safe by default: a
curious `curl` GET against a write endpoint can never actually persist
anything. The response also gets an `X-Dry-Run: true` header so nothing
pretends a real write happened when it didn't.

### 5.4a One run, one transaction

Everything a function writes through `arc.relay` is saved together when it
returns, or not at all if it raises. There is nothing to declare, and the
rule is the same wherever the function runs: an API call, a background or
scheduled job, an `arc` command (`arc perform` and any command that uses
`arc.runtime.run_async`), a routine of `arc pgdb migrate`, or the work behind
`arc.relay.stream(...)`.

```python
@arc.relay.whitelist(methods=["POST"], roles=["Sales"])
async def create_order(customer: str, items: list) -> dict:
    order = await arc.relay.save("salesorder", {"customer": customer})
    await arc.relay.save_many("orderitem", [{**i, "order": order["id"]} for i in items])
    arc.relay.enqueue(send_confirmation, str(order["id"]))
    return order            # commit: the order, its items and the job
```

- The transaction starts at the first write, so a function that only reads
  never holds one.
- An error you catch yourself undoes only the write that raised it.
- `after_commit`/`on_rollback` hooks run once, at the end, in the order of
  the writes. Jobs are sent then too (§8.1).
- `arc.relay.lock()` taken in a call that writes is kept until the commit.
- `await arc.relay.on_commit(callback)` runs an async callback after the
  commit, for example to clear a cache. It returns `False`, and does
  nothing, when no transaction is open.

**What must survive an error needs `new_transaction=True`**: a wrong-password
count, a used-up one-time link. Do it before the call changes the same row:
afterwards the independent write waits for the call's own lock and ends in a
409 `busy` (after `relay_lock_timeout_seconds`).

**Don't do slow work between a write and the return.** The connection and the
row locks are held until then, and PostgreSQL ends a transaction left idle for
`pgdb_idle_in_transaction_timeout_ms`. Do it before the first write, or in a job.

**Long work saves step by step, with the same option.** An import that must
show its progress, or keep the rows that did go in, passes
`new_transaction=True` to each `save()`. If it does so for all of them, no
transaction is ever held open, however long it runs:

```python
async def import_rows(job_id, rows):
    for i, row in enumerate(rows):
        await arc.relay.save("employee", row, new_transaction=True)
        await arc.relay.save("import", {"id": job_id, "done": i + 1}, new_transaction=True)
```

- Use it for a **status or progress row** too: saved the normal way, nobody
  sees it before the end, and a `"failed"` written just before re-raising is
  undone with the rest.
- Use it when each step also does something **a rollback cannot undo**, such as
  deleting a file or calling another system.
- Do not save the same row both ways in one run: the independent save would wait
  for the run's own lock (409 `busy`).

**A command that never ends** (a listener) must save this way as well: its
transaction would otherwise never be committed.

**Not covered:** `arc.pgdb.*` called directly (its own connection), `arc
console`, and a script of your own that calls `arc.boot()` itself: Arc cannot
tell where its work ends, so each write there commits by itself. A GET stays a
dry run (§5.4). Tests: `tests/test_request_transaction.py`.

### 5.5 Role checks — how "roles" is actually evaluated

- `roles=["*"]` (or the implicit default when you don't pass `roles` at
  all) — any resolved, authenticated identity may call it (not
  role-specific, but NOT public either).
- `roles=["Guest"]` — the one explicit way to make an endpoint truly
  public.
- `roles=["HR", "Admin"]` — the caller's own roles must intersect this
  set (or the caller must have relay's own `"*"` superuser sentinel,
  which is `authn`'s convention for "this identity satisfies any role
  check").
- No `authn` plugin installed at all → every caller resolves to role
  `"Guest"` — so any endpoint requiring a real role is unreachable by
  anyone until `authn` is installed (relay warns you about this with
  `kernel.advise()` at boot, it doesn't fail boot over it).

A refused caller gets **401** `unauthorized` when nobody is signed in and
**403** `forbidden` when the signed-in caller lacks the role. Neither names
the roles the endpoint wants; those go to the server log (§11.5).

### 5.6 `await arc.relay.call(name, **kwargs)`

**What it does:** Invokes a whitelisted function directly, in-process — no
HTTP, no RBAC check (this is a trusted, server-side call, e.g. from a CLI
command, another hook, a background job).

```python
result = await arc.relay.call("hrms.get_employee", employee_id=some_id)
```

### 5.7 `arc.relay.whitelisted()`

**What it does:** Returns the list of every registered whitelisted
function — for introspection/tooling (e.g. an admin page listing every API
endpoint).

### 5.8 `register_api(api_dir)`

**What it does:** Loads every `.py` file in a folder, so their
`@arc.relay.whitelist(...)`-decorated functions register themselves purely
by being imported.

```python
def register(kernel):
    relay = kernel.get("relay")
    relay.register_api(Path(__file__).parent / "api")
```

---

## 6. Streaming — Chunked Responses and Live Progress

### 6.1 `arc.relay.stream(source)`

**What it does:** Lets a whitelisted function return something a client
receives as a live, chunked response instead of one buffered blob at the
end. Two different reasons to use this:

**A. Streaming a large payload** — pass an async generator:

```python
@arc.relay.whitelist(methods=["GET"])
async def export_employees():
    async def rows():
        for chunk in big_query_in_batches():
            yield chunk
    return arc.relay.stream(rows())
```

**B. Reporting progress on a long-running action** — pass a plain
coroutine that calls `arc.relay.publish(...)` as it works, and returns its
real result at the end:

```python
@arc.relay.whitelist(methods=["POST"])
async def long_import():
    async def do_it():
        for i, row in enumerate(rows_to_import):
            await arc.relay.save("employee", row, new_transaction=True)  # each row is saved at once
            await arc.relay.publish("progress", done=i, total=len(rows_to_import))
        return {"ok": True, "imported": len(rows_to_import)}
    return arc.relay.stream(do_it())
```

**What a stream saves** follows the same rule as everything else (§5.4a):

- **A coroutine (B)** is one transaction. Its final value is sent after the
  commit, so receiving it means "saved". If the client leaves, the work goes on
  and is saved. A `publish()` is sent before the commit: report a row as saved
  only if it was saved with `new_transaction=True`, as above.
- **A generator (A)** is committed after its last chunk, and undone if the
  client leaves first. Use it for reading; a slow client would keep its
  transaction open. One that only reads opens no transaction.
- **Over GET nothing is saved**, `new_transaction=True` included (§5.4): a stream
  that writes needs `methods=["POST"]`.

Called any OTHER way (`arc.relay.call()`, no Gateway installed) — there's
no live connection to push chunks down, so the caller just gets the final
result, as if the function returned normally.

### 6.2 `await arc.relay.publish(event, **payload)`

**What it does:** Sends one progress update to whichever `stream()`-driven
coroutine is currently running in this same call. If nothing is listening
(this wasn't called from inside a streaming function, or the function was
invoked directly rather than through Gateway) it's silently a no-op — never
an error.

---

### 6.3 Returning a file or your own stream

A whitelisted function may also return gateway's own response objects,
passed straight through (no JSON wrapping, no dry-run handling — they are
reads):

- **`FileResponse`** (`gateway.request.FileResponse`) — a file on disk.
  The server sends it at the client's pace, without the worker holding the
  bytes in memory. The path is not checked: only return files the caller
  may see.
- **`StreamResponse`** (`gateway.request.StreamResponse`) — a chunked
  response you build yourself from an async iterator you already have.

filer's file download is the in-tree example of both.

---

## 7. The Query Engine — Filters, in Full

Every `filters={...}` dict you pass to `get`/`list`/`count`/
`aggregate`/`save`/`save_many` follows the same rules.

### 7.1 The basics

A plain value means equality:

```python
filters = {"status": "Active"}
```

Is shorthand for:

```python
filters = {"status": {"eq": "Active"}}
```

Multiple keys are always AND'd together:

```python
filters = {"status": "Active", "department_id": some_id}   # status = X AND department_id = Y
```

### 7.2 Every operator

| Operator                       | Meaning                                      | Value shape           |
|-----------------------------------|--------------------------------------------------|--------------------------|
| `eq`                              | equals (the default when you pass a bare value)   | any                       |
| `ne`                              | not equals                                        | any                       |
| `gt` / `gte` / `lt` / `lte`       | greater/less than (or equal)                      | any comparable            |
| `like` / `ilike`                   | raw SQL `LIKE`/`ILIKE` (case-insensitive)          | a pattern string with your own `%`/`_` |
| `contains` / `startswith` / `endswith` | wraps your value in `%...%` for you, and escapes any literal `%`/`_` in it | plain string |
| `in` / `not_in`                    | value is/isn't one of a list                       | a list                   |
| `range`                            | between two values, inclusive                      | `[min, max]`             |
| `is_null`                          | `IS NULL` / `IS NOT NULL`                          | `True` / `False`         |

```python
filters = {
    "salary": {"gte": 50000},
    "full_name": {"contains": "vign"},
    "status": {"in": ["Active", "OnLeave"]},
    "created_at": {"range": [start, end]},
    "terminated_at": {"is_null": True},
}
```

Raw `like`/`ilike` patterns are limited to **200 characters and 10
wildcards** (`%` or `_`); longer or wilder patterns raise `QueryError`.
`contains`/`startswith`/`endswith` escape your text, so they have no such
limit — prefer them for user-typed search.

### 7.3 `any_of` — the one escape hatch for OR

Filters are implicit-AND by default, with exactly one bounded way to
express OR: the reserved `any_of` key, a list of filter dicts, OR'd
together (each branch is itself a normal AND-dict; branches can't be
nested):

```python
filters = {
    "department_id": some_dept,
    "any_of": [
        {"status": "Active"},
        {"status": "OnLeave", "return_date": {"lte": today}},
    ],
}
# department_id = X AND (status = 'Active' OR (status = 'OnLeave' AND return_date <= today))
```

### 7.4 What's deliberately NOT supported (a boundary, not an oversight)

- No arbitrary nested boolean trees (AND-of-ORs-of-ANDs...) — `any_of` is
  the one bounded exception.
- `order_by`/`fields`/`group_by` only ever name plain columns on the table
  itself — no dotted paths, no implicit joins. The only way to pull data
  from a related row is `arc.relay.resolve(...)` (§2.9), explicitly, one
  hop.
- `aggregate()` has no `HAVING` and no `resolve()`.
- Size limits, each a `QueryError` when exceeded: at most **5** `order_by`
  fields, **10** `aggregates`, **10** `any_of` branches.

If you need something outside these bounds, that's what `arc.relay.sql(...)`
(§2.10) is for.

### 7.5 Custom computed fields — `FieldResolver`

Beyond `arc.relay.resolve()` (a SQL join), a capability can contribute its
own **computed** field value that isn't a plain column and isn't a join —
`arc.filer.url(field_name)` (turning a stored file id into a real signed
download URL) is the built-in example. You'd only build one of these if
you're writing a capability that wants to offer this same "computed value
inside a normal `fields=[...]` list" trick to its own callers:

```python
from relay.resolvers import FieldResolver

class MyResolver(FieldResolver):
    field = "avatar_id"

    async def prepare(self, raw_values: list) -> dict:
        # called ONCE per query, with every row's raw value already collected
        # — do your one batched lookup here, never per-row
        return {v: f"https://cdn.example.com/{v}" for v in raw_values if v}

    def resolve(self, raw_value, context) -> str | None:
        # pure, no I/O — runs once per row against the shared context above
        return context.get(raw_value)
```

Used exactly like any other `fields=[...]` entry:
`fields=["full_name", MyResolver()]`.

---

## 8. Background Jobs

### 8.1 `await arc.relay.enqueue(fn, *args, queue="default", **kwargs)`

**What it does:** Fire off `fn` to run separately from the current
request/call — the ONE entry point for background work (never call
`arc.lineup.*` directly).

**When to use it:** Anything that shouldn't block the caller — sending an
email, generating a report, calling a slow external API.

```python
async def send_report(employee_id):
    ...

@arc.relay.whitelist(methods=["POST"])
async def request_report(employee_id: str) -> dict:
    arc.relay.enqueue(send_report, employee_id)
    return {"ok": True, "queued": True}
```

**Three behaviors depending on what's installed AND what `fn` looks like,
same call:**

- **`lineup` installed:** durable — `lineup` first writes a
  `status="Queued"` row into `_job_log` (with everything needed to re-run
  the job), and only then hands the job to Redis (or Valkey, whichever
  `redix_url` points at); a separate `arc lineup worker` process actually
  runs it later. So it survives this process crashing/restarting, Redis
  being unreachable at the moment of the hand-off, and a worker dying
  mid-job: lineup's own poller re-runs a stale "Queued" row straight from
  Postgres. (A job fired by a `cron` schedule never passes through
  `enqueue()`, so it has no "Queued" row: its row is added as "Running" when
  it starts. If its worker dies, the row becomes "failed" about a minute
  later and the job is not run again before its next scheduled time. To run
  it earlier: `arc perform <plugin>.<function>`, or "Run now" on the admin's
  Jobs page.)
- **No `lineup`, but `fn` is "durable-eligible":** ALSO durable, via a
  Postgres outbox pattern — no Redis needed. `fn` qualifies if it's a
  genuine, resolvable, module-level function (not a lambda or closure —
  the same requirement `lineup` itself has) AND every argument survives a
  JSON round trip. When it qualifies, `enqueue()` first writes a
  `status="Queued"` row into `_job_log` containing everything needed to
  re-run the job (module path, qualname, args, kwargs) — a real, committed
  Postgres row, durable before anything runs — then immediately
  self-claims it and runs it in-process, same near-zero latency as the
  plain fallback. If this process dies before finishing, the
  row is left claimed with a 60-second lease (renewed every 20 seconds
  while the job is really still running, so a slow job is never mistaken
  for a dead one; a `claim_token` stops a reclaimed job's old runner from
  overwriting the new one's result); relay's own background poller
  (started whenever `arc.relay.open()` runs — i.e. any process running
  behind Gateway, independent of `lineup` entirely) notices the expired
  lease every 15 seconds and re-runs the job from the row's own payload —
  possibly in a completely different process than the one that originally
  enqueued it. So even without `lineup`, a plain function with JSON-safe
  arguments is not fire-and-forget: there is a database row behind it.
- **No `lineup`, and `fn` ISN'T durable-eligible** (a lambda, a closure, or
  an argument that can't survive a JSON round trip — a live object, a
  connection, ...): a plain in-process `asyncio.create_task()` — runs in
  this same process, right now,
  but is lost if the process dies before it finishes. No retry, no
  persistence. `_job_log` still gets a row, but only written AFTER the
  fact, for history — there's nothing durable to recover from if the
  process dies mid-job.

**Caveat worth knowing:** the background poller that recovers a stuck
durable-fallback job only runs in a process that calls `arc.relay.open()`
— any process sitting behind Gateway, but NOT a one-off CLI invocation.
Durability here means "survives this process crashing, provided some
long-running Gateway process is around to notice and reap it" — a
project that never runs Gateway at all (pure CLI/worker deployment, no
`lineup` either) would have nothing polling for abandoned rows.

**The job is saved with your data.** In an API function or a job (§5.4a), or a hook of
any write, the job's `_job_log` row is inserted by the same transaction as the
data. Both are saved or neither is, whenever the process dies; and if the job
cannot be recorded, the save fails too. The job is sent after the commit, so in
an API function or a job awaiting the Task returns at once, and waiting there for the
job's *result* never works. (Arguments that cannot be stored as JSON are the
exception: that job's row is written just after the commit.) A job may run
twice after a crash, so it must be safe to repeat.

**Dispatch waits for the enclosing write.** Called from inside a write
(a `validate`/`before_save`/`after_save`/`before_delete`/`after_delete`
hook), `enqueue()` does not dispatch the job until the outermost write has
committed (or drops it if that write rolls back), so a rolled-back write
never leaves a job behind. That means the returned `Task` cannot finish
while that write is still running: **awaiting it inside that same write
raises `RuntimeError` at once** (it would otherwise wait for itself forever).
Don't await it there — the job is still queued and its failures are
logged — or enqueue from an `after_commit` hook, where awaiting is fine.
`arc.relay.in_write_transaction()` tells a helper which case it is in
(`arc.mail.send` uses it). `asyncio.wait()`/`gather()` on the Task skip
this check, so don't use them on it inside a write either.

```python
@arc.relay.after_save
async def queue_mail(ctx):
    arc.relay.enqueue(send_mail, ctx.doc.id)          # fine: queued, sent after commit
    # await arc.relay.enqueue(send_mail, ctx.doc.id)  # RuntimeError: inside its own write

@arc.relay.after_commit
async def queue_and_wait(ctx):
    await arc.relay.enqueue(send_mail, ctx.doc.id)    # fine: the write is over
```

Either way, it's still fire-and-forget from the caller's point of view —
you get a `Task` back you can generally ignore.

**What does NOT carry over into the background job:** the enclosing
request's database connection, its dry-run flag, and its deferred
postcommit-hook queue — carrying any of those into code that outlives the
request would be actively dangerous (using a connection another request
now owns, or silently no-oping every write forever because it inherited
`dry_run=True`). **What DOES carry over:** the request's `request_id`/
`user`/`roles` (§9) — so a slow job is still traceable back to who/what
triggered it, in `_job_log`.

### 8.2 `@arc.relay.task(queue="default", cron=None, timeout=None)`

**What it does:** Declares a function as a proper, named background task
ahead of time — optionally on a recurring schedule.

**When to use it:** A job you want to be able to schedule (`cron=...`), or
one you want to be resolvable by name across processes (required if
`lineup` workers run in a different process than the one enqueuing).

```python
# plugins/hrms/tasks/reports.py

@arc.relay.task(queue="reports", cron="0 2 * * *")   # every day at 2am
async def nightly_headcount_report():
    ...
```

With `lineup` installed, `cron` is real: `arc lineup scheduler` fires it at
its actual next occurrence. Without `lineup`, the decorator just returns
the function unchanged, and relay warns you at boot that the schedule
won't fire on its own — you'd call it manually via `arc.relay.enqueue(fn)`
or an external cron instead.

**`timeout=` (seconds)** is this task's own time limit (0 = no limit); a
job that runs longer is cancelled and recorded as failed. It replaces the
general setting for this one task: `lineup_job_timeout_seconds` when
`lineup` runs it, `relay_job_timeout_seconds` (§12) when relay runs it
itself (no `lineup`). A negative value is refused.

### 8.2a `arc.relay.declare_queue(queue)` — make a worker listen

A `lineup` worker only listens on queues that existed when it booted, and
boot only creates queues named by an `@arc.relay.task(queue=...)`. A queue
you only ever reach with ad hoc `arc.relay.enqueue(fn, queue="mail")`
calls doesn't exist in a fresh worker, so **jobs pile up in Redis, nothing
runs them, and no error is raised** (outgoing mail can be silently lost this way). Call `declare_queue` for such queues in your plugin's
`register()`. Without `lineup` it does nothing, so it's always safe to call.

```python
def register(kernel):
    kernel.get("relay").declare_queue("mail")
```

### 8.2b `arc.relay.in_write_transaction()`

`True` while the caller is inside a write that hasn't finished yet (a
`validate`/`before_save`/`after_save`/`before_delete`/`after_delete` hook,
or code such a hook called); `False` in a handler, the CLI, a job, and in
`after_commit`/`on_rollback`. For helpers that wrap `enqueue()` and would
otherwise await its Task (§8.1):

```python
async def send(...):
    task = arc.relay.enqueue(_deliver, ...)
    if arc.relay.in_write_transaction():
        return          # released when the write commits; don't wait for it here
    await task
```

### 8.3 `register_tasks(tasks_dir)`

Same auto-loading pattern as hooks/api — loads every file in
`plugins/<plugin>/tasks/`, so their `@arc.relay.task(...)`-decorated
functions register by being imported.

### 8.4 `_job_log` — where job history goes

Every job run through `enqueue()`'s in-process fallback (and everything
`lineup` itself runs) is recorded in the `_job_log` table: task name,
queue, status (success/failed, or cancelled when a shutdown cut it off), timings, and — thanks to the call-context
carrying over — which request and which user triggered it. This is a
system table (hard-deleted, never soft-deleted) with its own retention
job; see §8.5. A durable row also carries `payload` (what's needed to
re-run the job), `queued_at`, and the claim columns `claimed_by`,
`lease_expires_at` and `claim_token` used by the pollers in §8.1.

### 8.5 Retention — job log, trash and audit history

Relay registers three nightly maintenance jobs (with `lineup`):

| Job           | Runs  | Deletes                                                         | Setting (0 = keep everything)          |
|---------------|-------|-----------------------------------------------------------------|----------------------------------------|
| `prune_job_log` | 02:00 | `_job_log` rows older than this                                 | `job_log_retention_days` (60)          |
| `prune_trash`   | 02:20 | `_trash` rows (snapshots of deleted rows, tables, columns) older than this | `trash_retention_days` (90) |
| `prune_audit`   | 02:30 | each plugin's `_audit_*` change-history rows older than this    | `audit_retention_days` (**0** — audit history is kept forever unless you choose otherwise) |

Deletes run in batches of 5,000, so no long lock is held. Without `lineup`
the schedules never fire: `arc relay prune-job-log` runs the first by hand
(or from an external cron), by the same setting unless `--older-than-days`
is given. **There is no CLI command for trash or audit
pruning**, so without `lineup` those two never run.

---

## 9. Call Context — "Who Is Asking, and As Part of What"

### 9.1 `arc.relay.context()`

**What it does:** Says who is behind the current call, from anywhere
downstream of it: a helper, a hook, a nested save, a background job the
request queued. It is always a real object, never `None`.

```python
@arc.relay.before_save
async def only_hr(ctx):                  # ctx is the row being written...
    caller = arc.relay.context()         # ...the caller is this
    if not caller.has_role("HR Manager"):
        arc.relay.throw("Not allowed", status=403, code="forbidden")
```

| Name             | What you get |
|------------------|--------------|
| `user`           | Their e-mail |
| `username`       | Their username, or `None` if they have none |
| `fullname`       | Their full name, or `None` if they have none |
| `roles`          | A tuple of role names |
| `has_role(name)` | Whether they hold that role. Use this, not `name in roles`: it knows `"*"` means every role |
| `request_id`     | This request's correlation id. A client can choose it (`X-Request-ID`), so use it for tracing, never for security |
| `is_cli`         | `True` for an `arc ...` command and the jobs it queued |

| Caller                                | `user`                 | `username`, `fullname` | `roles` |
|---------------------------------------|------------------------|------------------------|---------|
| Signed in                             | e-mail                 | theirs                 | all their roles (a Superuser also has `"*"`) |
| An API key                            | its owner's e-mail     | its owner's            | only the key's own scopes, less any its owner has since lost |
| A web request, nobody signed in       | `"guest"`              | `"guest"`              | `("Guest",)` |
| An `arc ...` command                  | `"cli:<os user>@<host>"` | `None`               | `("*",)` |
| A job                                 | whoever queued it, as above — also when it is re-run after a crash | | |
| A cron job, a script, a test          | `None`                 | `None`                 | `()` |

- **Is anybody signed in?** `if caller.user:` does not tell you: `"guest"` is
  true as well. Compare `caller.user == "guest"`.
- **An `arc ...` command passes every `has_role()` check**, seed routines and
  imports included. Put rules about the data itself (valid dates, a known
  status) in `validate` without a role check.
- A `lineup` worker is started by `arc lineup worker`, but it is not a
  command: work that arrives with nobody named has no roles.

### 9.1a `arc.relay.request()`

**What it does:** Describes the web request being answered, from anywhere
downstream of it. It is `None` when there is none: in a background job, an
`arc ...` command, a script or a test.

```python
req = arc.relay.request()
agent = req.header.get("User-Agent") if req else None
```

| Name               | What you get |
|--------------------|--------------|
| `method`           | `"POST"` |
| `client_ip`        | The caller's real IP (proxy-aware) |
| `auth_mode`        | `"session"`, `"api_key"`, or `None` when nobody is signed in |
| `header.get(name)` | `Referer`, `User-Agent` or any `sec-ch-ua*` header, in any case; `None` when the client did not send it |

- **Asking for any other header raises**, so "not readable here" is never
  mistaken for "not sent". The rest include the session cookie and the API
  key. An endpoint that needs one declares a `headers` parameter (§5.3).
- **A client can send anything in these headers.** Use them for logs and
  statistics, never to decide what someone may do.
- `sec-ch-ua*` comes from Chromium browsers only, over HTTPS or localhost.
- A job that needs one of these values takes it as an argument.

### 9.2 `context_labels()` / `use_context_labels()`

**What they're for:** Carrying the call context across a PROCESS boundary
— when a job is hand-off to a separate `lineup` worker process, a plain
Python contextvar can't reach across that boundary, so it travels as
plain string data instead. You will rarely call these yourself — `relay`
and `lineup` use them internally so a job enqueued via `arc.relay.enqueue`
is still traceable back to its originating request even once it's running
in a totally different process.

### 9.3 `arc.relay.actor()` — who every write is recorded as

**What it does:** Returns who is acting right now. `save()`, `delete()`,
`save_many()` and `delete_many()` always record this as `created_by` /
`updated_by` (and a delete's `deleted_by`); a caller cannot pass anyone
else. The first of these that applies:

| Situation                                              | Recorded as                         |
|--------------------------------------------------------|-------------------------------------|
| A web request by a signed-in user                      | their username (`context().username`; the e-mail for an account with none yet) |
| A background job                                       | whoever queued it (as below), carried to the worker — also when the job is re-run after a crash |
| A job fired by a `cron` schedule                       | `cron:<task>`                       |
| A job that arrived with nobody named                   | `job:<task>`                        |
| A web request with nobody signed in (login, signup)    | `guest`                             |
| Any `arc ...` command: a plugin's CLI, routines, `arc pgdb migrate` | `cli:<os user>@<host>`, e.g. `cli:vignesh@build-01` |
| Nothing known (a bare script, a test)                  | `None`                              |

`actor()` is only what gets recorded. Compare a row's `created_by` with it,
not with `context().user`, which is the e-mail. To decide what someone may do, use
`context().has_role(...)`: a cron job has an actor but no roles.

Code that writes `created_by`/`updated_by` with raw SQL should use it too:

```python
await arc.relay.sql(
    'UPDATE "_sessions" SET revoked_at = now(), updated_by = $1 WHERE "user" = $2',
    arc.relay.actor(), user_id,
)
```

Settings changed from the CLI record the same `cli:<os user>@<host>`.

---

## 10. Cache and Locking

### 10.1 `cache_get` / `cache_set` / `cache_delete`

```python
await arc.relay.cache_set("dashboard:totals", data, ex=300)   # expires in 300s
cached = await arc.relay.cache_get("dashboard:totals")
await arc.relay.cache_delete("dashboard:totals")
```

**With `redix` installed:** a real, shared cache (Redis or Valkey) —
visible across every worker process, survives a single process restarting.

**Without `redix`:** a weaker in-process fallback — lost on restart, never
shared between worker processes, capped at 10,000 entries. Still useful
for a single-process dev setup, just don't rely on it for correctness
across multiple workers.

### 10.2 `arc.relay.lock(name, timeout=10.0)`

**What it does:** A named mutual-exclusion lock.

```python
async with arc.relay.lock(f"import:{file_id}"):
    ... # only one caller at a time can be inside here, for this file_id
```

**With `redix`:** a real distributed lock — `timeout` is its auto-expiry
lease, so a crashed holder eventually releases it, across every process.

**Without `redix`:** a plain `asyncio.Lock` — only protects concurrent
tasks in the SAME process (two separate worker processes can both "hold" a
same-named lock at once). A caller waits at most `timeout` seconds for it
and then gets `RelayError(status=409, code="busy")`; `timeout=0`
means do not wait at all.

**Either way, a task cannot take a lock it already holds:** asking for the
same name again inside its own `async with` raises `RuntimeError` at once,
instead of waiting for itself. `save()` with `match_on` takes such a lock
too, so a hook must not `save()` the same `match_on` values on the same
table again from inside that save.

**In an API call or job that has written something**, the lock is kept until the
run's transaction ends (§5.4a): released earlier, the next caller could not
see what was written under it.

If your deployment runs more than one worker process (it almost certainly
does), install `redix` for this to mean what it sounds like it means.

---

## 11. Errors

### 11.1 `arc.relay.throw(message, status=400, code=None)`

**What it does:** Raises a `RelayError` — the standard way to reject
something for a business reason (not a bug) from a hook, a whitelisted
function, anywhere.

```python
if ctx.doc.salary < 0:
    arc.relay.throw("salary cannot be negative", code="invalid_salary")
```

Works identically whether or not Gateway is involved:
- Reached via HTTP → automatically becomes a proper HTTP error response
  with that `status` and a `{"error", "code", "request_id"}` body (§11.5).
  The message is shown to the caller exactly as written, so say what the
  person did wrong, not what the code saw.
- Called directly (CLI, hook, background job) → it's just a normal Python
  exception the caller can catch: `except arc.relay.RelayError:`.

### 11.2 `QueryError`

Raised whenever a `filters`/`fields`/`order_by`/`aggregates` argument
doesn't make sense against the real schema — an unknown column, a bad
operator, too many `order_by` fields, a `match_on` that matched more than
one row for `save()`, `save()`/`save_many()`'s `allow_insert=False` or
`allow_update=False` blocking a branch that would otherwise have fired,
and so on. It is a plain `ValueError` subclass, not a `RelayError`.

`str(exc)` is the developer's message and lists what was expected (the
known columns, the allowed operators). Over HTTP the caller is told only
the short `public_message`, with `http_status` and `http_code` (§11.5); the
full text is logged at ERROR with the request id. A mistake only a
developer can make (`lock_timeout` without `lock=True`) has no public
answer and is a plain 500.

### 11.2a Exception and shape classes on `arc.relay`

So you never import relay's modules directly, these are available as
attributes: `arc.relay.RelayError`, `arc.relay.QueryError`,
`arc.relay.HookContext`, `arc.relay.Doc`, `arc.relay.CallContext` and
`arc.relay.WhitelistedFunction` — e.g. `except arc.relay.RelayError:`.

### 11.3 `arc.relay.log(message, level="info", **context)`

Writes a line through relay's own logger (`logging.getLogger("relay")`) —
same console + `logs/relay.jsonl` routing every other plugin's logging
gets automatically (see `docs/arc-kernel.MD` §4.2). `level` can be
`"info"`, `"success"`, `"warning"`, or `"error"` — `"success"` is relay's
own vocabulary, preserved as-is in the JSON output even though it maps to
plain `INFO` for dispatch.

### 11.4 `await arc.relay.health()`

The standard health report every ARC capability gives the admin health
page: number of hooks and whitelisted functions, and which backends are in
use — `"redix"` or `"in-process fallback"` for cache/locks, `"lineup
(TaskIQ + Redis)"` or `"in-process fallback"` for background jobs. A
fallback shows as a warning, since it isn't shared between workers.

### 11.5 What an HTTP caller sees

Every error answer has the same shape, and carries no internals:

```json
{"error": "Unknown column 'departmnet'.", "code": "invalid_query", "request_id": "4a67173152…"}
```

`error` is a sentence for a person, `code` a slug for a program, and
`request_id` (also the `X-Request-ID` header) finds the full detail in the
server log. A Superuser additionally gets a `detail` with the traceback on a
500 (`gateway_debug_roles`).

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_json`, `invalid_arguments`, `invalid_query`, `invalid_match_on`, `invalid_output` | Bad body, bad or missing argument, bad filter/field/sort/page |
| 401 | `unauthorized` | Not signed in |
| 403 | `forbidden` | Signed in, but not allowed |
| 404 | `not_found` | No such URL or record (including `save()` with a stale id) |
| 409 | `duplicate`, `in_use`, `busy`, `ambiguous`, `not_allowed` | The data or another write refuses it |
| 413, 415, 422 | `payload_too_large`, `unsupported_media_type`, `invalid_body` | The request itself |
| 422 | `required`, `invalid_value`, `invalid_reference` | pgdb refused a value |
| 429, 503, 504 | `rate_limited`, `unavailable`, `maintenance`, `timeout` | Capacity |
| 500 | `internal_error` | A fault on the server; the message is always the same |

Your own exception can answer this way too: give it `http_status`,
`http_code` and `public_message`. Anything without them is a 500. The full
list of messages is in [relay-error-catalog.md](relay-error-catalog.md).

---

## 12. Settings Relay Declares

| Key                          | Default | What it controls |
|-------------------------------|---------|---------------------|
| `relay_list_default_limit`    | 20      | Row cap for `list()` when you don't pass `limit` |
| `relay_list_max_limit`        | 1000    | Hard ceiling on any explicit `limit` you DO pass |
| `relay_lock_timeout_seconds`  | 5.0     | How long `save(lock=True)` waits for a row another write holds before failing with a 409 `busy` (0 = never wait; a call's own `lock_timeout` overrides it). Also the most any `new_transaction=True` write started inside another write waits for a row lock |
| `job_log_retention_days`      | 60      | How long `_job_log` rows are kept before pruning (0 = forever) — §8.5 |
| `relay_job_timeout_seconds`   | 1800    | The longest one job that relay runs itself (no `lineup`) may run; it is then cancelled and recorded as failed, so a stuck job can't hold a database connection forever. 0 = no limit. A task's own `timeout=` overrides it; with `lineup`, `lineup_job_timeout_seconds` applies instead (§8.2) |
| `trash_retention_days`        | 90      | How long `_trash` snapshots of deleted rows are kept (0 = forever) — §8.5 |
| `audit_retention_days`        | 0       | How long `_audit_*` change history is kept (0 = forever) — §8.5 |

Change any of these with `arc settings set <key> <value>`. Relay refuses
to boot if `relay_list_default_limit` is greater than
`relay_list_max_limit` — every plain `list()` would otherwise fail.

---

## 13. A Complete Worked Example

A small "leave request" feature, end to end — hooks, an API, a background
task, all in one place.

```python
# plugins/hrms/hooks/LeaveRequest.py

import arc

@arc.relay.validate
async def check_dates(ctx):
    if ctx.doc.end_date < ctx.doc.start_date:
        arc.relay.throw("end_date cannot be before start_date", code="invalid_dates")

@arc.relay.after_commit
async def notify_manager(ctx):
    if ctx.doc.is_new:
        arc.relay.enqueue(send_leave_notification, ctx.doc.id)
```

```python
# plugins/hrms/tasks/notifications.py

import arc

@arc.relay.task(queue="notifications")
async def send_leave_notification(leave_request_id: str):
    row = await arc.relay.get("leave_request", leave_request_id, ["employee_id", "start_date"])
    manager_email = await _lookup_manager_email(row["employee_id"])
    await arc.mail.send(to=manager_email, subject="New leave request", body="...")
```

```python
# plugins/hrms/api/leave_api.py

import arc

@arc.relay.whitelist(methods=["POST"], roles=["Employee"])
async def request_leave(start_date, end_date, identity=None) -> dict:
    return await arc.relay.save(
        "leave_request",
        {"employee_id": identity.user_id, "start_date": start_date, "end_date": end_date},
    )

@arc.relay.whitelist(methods=["GET"], roles=["Manager", "HR"])
async def list_pending_leave(department_id: str | None = None) -> list[dict]:
    filters = {"status": "Pending"}
    if department_id:
        filters["department_id"] = department_id
    return await arc.relay.list(
        "leave_request",
        filters=filters,
        fields=["start_date", "end_date", arc.relay.resolve("employee", ["full_name"])],
        order_by=["start_date"],
    )
```

```python
def register(kernel):
    relay = kernel.get("relay")
    relay.register_hooks(Path(__file__).parent / "hooks")
    relay.register_tasks(Path(__file__).parent / "tasks")
    relay.register_api(Path(__file__).parent / "api")
```

Calling it, from anywhere:

```python
result = await arc.relay.call("hrms.request_leave", start_date=d1, end_date=d2, identity=me)
# ...or, if gateway is installed, a real POST to /api/v1/hrms.request_leave
```

---

## 14. Common Patterns (Recipes)

**"I need to validate data before it's saved."** → a `@arc.relay.validate`
hook, `arc.relay.throw(...)` to reject.

**"I need to react after something is saved, but only if it REALLY,
durably happened."** → `@arc.relay.after_commit`, never `after_save`, for
anything externally visible (email, webhook, another system).

**"I need one field computed from a related table."** →
`arc.relay.resolve(field, subfields)` in your `fields=[...]` list.

**"I need to expose something to the frontend/CLI."** →
`@arc.relay.whitelist(...)`.

**"I need something to run in the background."** →
`arc.relay.enqueue(fn, ...)` for ad hoc, `@arc.relay.task(...)` if you also
want it schedulable or resolvable by name across processes.

**"I need to make sure two requests don't race each other."** →
`async with arc.relay.lock(name):`, or — when what must not race is *changing
one row* — `arc.relay.save(table, data, lock=True)` (§2.1), which uses
Postgres's own row lock and so also works across worker processes without
`redix`.

**"I need a bulk import that skips side effects."** →
`arc.relay.save_many(table, rows, skip_hooks=True)`.

**"I want to know who's calling, deep inside a hook."** →
`arc.relay.context()` for the user and their roles, `arc.relay.request()`
for the method, IP and browser.

**"I only need to know if something exists, not fetch it."** →
`arc.relay.exists(table, filters)`.

**"I need an import that never overwrites existing data."** →
`arc.relay.save_many(table, rows, match_on=[...], allow_update=False)`.

---

## 15. Common Mistakes to Avoid

- **Doing something externally visible in `after_save` instead of
  `after_commit`.** `after_save` can still be rolled back by something
  later in the same transaction — see §4.5.
- **Forgetting `fields=[...]` is required.** There's no `SELECT *` — name
  the columns you want, or `arc.relay.all_columns(table)` if you truly
  need every one.
- **Assuming `list()` returns everything.** It's capped by default
  (`relay_list_default_limit`) — pass `limit=None` if you deliberately
  want no cap.
- **Using `save()` for a bulk operation in a loop.** Use `save_many()` —
  one shared transaction, not one per row, and hooks still fire per row
  the same way.
- **Awaiting `arc.relay.enqueue(...)` inside a `validate`/`before_save`/
  `after_save`/`before_delete`/`after_delete` hook.** The job only starts
  once that write commits, so this raises `RuntimeError`. Call it without
  `await`, or enqueue from `after_commit`.
- **Calling `arc.lineup.*` directly.** Always go through
  `arc.relay.enqueue`/`.task`/`.register_tasks` — that's the one facade
  every plugin should depend on; it degrades gracefully when `lineup`
  isn't installed, direct `lineup` calls don't.
- **Relying on the in-process cache/lock fallback in a multi-worker
  deployment.** It only works correctly within a single process — install
  `redix` if you run more than one worker.
- **Mixing typed scalar parameters and a Struct payload parameter on the
  same whitelisted function.** Registration refuses it — put the fields in
  the Struct.
- **Forgetting `roles=["Guest"]` for a genuinely public endpoint.** The
  default (`roles` omitted, or `["*"]`) means "any authenticated caller,"
  never public.
- **Expecting `save()` to return the row, or `save_many()` a list.** You get
  `{"id"}` and a count. Name what you need in `output=[...]`.

---

## 16. Quick Reference

| I want to…                                          | Use this                                          |
|---------------------------------------------------------|------------------------------------------------------|
| Insert or update one row                                  | `await arc.relay.save(table, data, ...)` → `{"id"}`  |
| Get fields back from a save                                | `save(..., output=[...])` / `save_many(..., output=[...])` |
| Soft-delete one row                                        | `await arc.relay.delete(table, id, ...)`             |
| Insert/update many rows, one transaction                   | `await arc.relay.save_many(table, rows, ...)` → `{"count", "message"}` |
| Soft-delete many rows, one transaction                     | `await arc.relay.delete_many(table, ids, ...)`       |
| Fetch exactly one row                                       | `await arc.relay.get(table, filters, fields)`        |
| Fetch multiple rows                                         | `await arc.relay.list(table, filters, fields, order_by=...)` |
| Just a count                                                 | `await arc.relay.count(table, filters=...)`          |
| Just a yes/no — does at least one row match                  | `await arc.relay.exists(table, filters)`             |
| GROUP BY + count/sum/avg/min/max                             | `await arc.relay.aggregate(table, ...)`              |
| Pull fields off a related row (one hop)                      | `arc.relay.resolve(field, subfields, flat=True)`; `(column, alias)` pairs rename |
| Raw SQL escape hatch                                          | `await arc.relay.sql(...)` |
| Every column name on a table                                   | `arc.relay.all_columns(table)`                       |
| Load hook files for a table                                    | `relay.register_hooks(dir)`                          |
| Attach behavior to a save/delete                                | `@arc.relay.validate` / `.before_save` / `.after_save` / `.before_delete` / `.after_delete` / `.after_commit` / `.on_rollback` |
| Reject a write with a clear reason                              | `arc.relay.throw(message, status=400, code=...)`     |
| Skip hooks for one call                                          | `skip_hooks=True` (or `skip_<event>=True`)           |
| Block insert or update in `save()`/`save_many()`                  | `allow_insert=False` / `allow_update=False`          |
| Stop two writers changing the same row at once                      | `save/save_many/delete/delete_many(..., lock=True, lock_timeout=...)` |
| Make a function callable / HTTP-reachable                        | `@arc.relay.whitelist(methods=..., roles=..., path=...)` |
| Call a whitelisted function directly, in-process                   | `await arc.relay.call(name, **kwargs)`               |
| List every whitelisted function                                    | `arc.relay.whitelisted()`                             |
| List every hook                                                    | `arc.relay.hooks()`                                   |
| Return a file from disk / your own stream                          | return `FileResponse` / `StreamResponse` (§6.3)       |
| Stream a large or long-running response                             | `arc.relay.stream(source)` / `await arc.relay.publish(event, **payload)` |
| Run something in the background                                     | `arc.relay.enqueue(fn, *args, queue=...)`            |
| Declare a schedulable/durable background task                       | `@arc.relay.task(queue=..., cron=..., timeout=...)`  |
| Make a worker listen on an ad hoc queue                              | `arc.relay.declare_queue(queue)`                     |
| Run something once the transaction has committed                       | `await arc.relay.on_commit(callback)`                |
| Am I inside an unfinished write?                                     | `arc.relay.in_write_transaction()`                   |
| Cache a value                                                          | `await arc.relay.cache_set/get/delete(key, ...)`     |
| Prevent two callers from racing                                        | `async with arc.relay.lock(name):`                   |
| Know who's calling, right now                                          | `arc.relay.context()`                                |
| May the caller do this?                                                | `arc.relay.context().has_role(name)`                 |
| Know the method, IP, sign-in mode or browser, right now                | `arc.relay.request()`                                |
| Who a write is recorded as, right now                                  | `arc.relay.actor()`                                  |
| Log a message                                                            | `arc.relay.log(message, level=...)`                  |
| Health report                                                            | `await arc.relay.health()`                           |

---

## 17. Built-in Safeguards

What relay enforces for you, so you don't have to remember it at every call
site.

- **Every write records who did it** (§9.3). `created_by` / `updated_by` /
  `deleted_by` always come from `arc.relay.actor()`, never from the caller.
  Every CLI path (authn commands, routines) records `cli:<os user>@<host>`, a
  re-run abandoned job keeps who queued it, and scheduled jobs record
  `cron:<task>`.
- **Argument mistakes are caught early with a clear message** (§2.5, §2.9).
  A non-dict `filters`, a non-list `fields` or `order_by`, an alias that is
  not a plain identifier, or two columns on one output key raises a
  `QueryError` naming the mistake. A list/dict pair given in the wrong order
  to `get` or `list` is put right, and so is a list and a row id given to `get`.
- **A Struct payload parameter beside any non-injected parameter is refused
  at registration** (§5.2): the other parameter could never receive a
  value. Tests: `tests/test_whitelist_payload_params.py`.
- **Waits that could never end fail fast** (over HTTP they would end only at
  gateway's 60-second handler timeout, holding a database connection all
  along; from the CLI, a routine or a script, never): awaiting an
  `enqueue()` Task inside the write that queued it raises `RuntimeError`
  (§8.1); a `new_transaction=True` write inside another write waits at most
  `relay_lock_timeout_seconds` for a row lock, then 409 `busy` (§2.1);
  `arc.relay.lock()` refuses a lock the same task already holds, and its
  in-process fallback enforces `timeout` (§10.2). Tests:
  `tests/test_hang_guards.py`.
- **Raw `like`/`ilike` filters are bounded** to ≤200 characters and ≤10
  wildcards (`%`/`_`) — `MAX_LIKE_PATTERN_LENGTH` / `MAX_LIKE_WILDCARDS` in
  `query.py`. Unlike `contains`/`startswith`/`endswith` (which always escape
  the caller's value before wrapping it in at most two engine-chosen
  wildcards), raw `like`/`ilike` pass the caller's entire pattern to
  Postgres verbatim, and an unbounded wildcard count (`%_%_%_%_%_%_%x`) is a
  cheap CPU-burn primitive against Postgres's backtracking LIKE matcher.
  Admin's `_search_where` term-count bound is separate and already safe by
  construction, since it always escapes the caller's term first.
- **The durable job reaper only dispatches a `_job_log` payload whose module
  is an installed plugin**, so a crafted or stale row's `module` field
  cannot get an arbitrary module imported and called. The check is per
  plugin, not per function: a forged row can still name any module-level
  function of an installed plugin. That is acceptable because only trusted
  code writes `_job_log`, but treat write access to that table as the
  ability to run plugin code.
- **The durable job reaper heartbeats its lease and fences completion with a
  `claim_token`.** A long-running job whose lease would otherwise expire is
  not picked up a second time by another worker/process: the heartbeat
  extends the lease while the job is genuinely still running, and the
  `claim_token` check on the final UPDATE stops a stale, already-reaped
  worker from corrupting the bookkeeping of a job someone else has since
  reclaimed. lineup carries its own copy of the same mechanism (no
  cross-import between the two, deliberately).
- **`headers` is an injected parameter name** (§5.3): a whitelisted function
  can declare `headers` (like `identity`/`client_ip`) and receive the real
  request headers, without that name being mistaken for a caller-supplied
  filter/body key.

---

**In one sentence:** Relay is the one facade every business plugin writes
against for reading/writing rows (with hooks reacting to every write),
exposing functions to the outside world (with role-based access control
built in), running background work, and caching/locking — pgdb owns the
data's shape, relay owns everything you actually do with it.
