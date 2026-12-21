# Relay — error messages review

Every error relay can raise, with the exact wording, who sees it, and what I
would change. Source: `plugins/relay/relay/*.py` (88 raise sites). Nothing in
this file has been changed in code yet — it is for your review.

## How an error reaches a person

| Error type | Over HTTP (gateway) | From CLI / hook / job |
|---|---|---|
| `RelayError` (via `throw()` and relay's own 409/404/500s) | JSON `{"error": <message>, "code": <code>}` with its status | normal exception |
| `QueryError` (a `ValueError`) | **generic 500** — message is NOT shown (by design: "caller's bug") | message shown to the developer |
| `HTTPError` raised by whitelisting itself | JSON as written below | n/a |
| `RuntimeError` / `ValueError` at registration or boot | never reaches a caller; stops boot / registration | developer sees it |

So the wording that **end users** can actually read is only sections A and B.
Sections C–E are read by developers and operators.

---

## A. What an HTTP caller can see (whitelisting.py)

| # | Status | Body | Where |
|---|---|---|---|
| A1 | 403 | `{"error":"forbidden","detail":"authentication is required for this endpoint, but no authn plugin is installed"}` | `:640` |
| A2 | 403 | `{"error":"forbidden","detail":"requires role(s) ['HR', 'Admin']"}` | `:644` |
| A3 | 422 | `{"error":"invalid JSON body","detail":"<parser message>"}` | `:674` |
| A4 | 422 | `{"error":"JSON body must be an object","detail":"list"}` | `:681` |
| A5 | 400 | `{"error":"invalid arguments","detail":"<str(exc)>"}` (Struct decode) | `:743` |
| A6 | 400 | `{"error":"invalid arguments","detail":"<str(exc)>"}` (parameter coercion; text is `parameter 'limit': …`) | `:759` |
| A7 | 400 | `{"error":"invalid arguments","detail":"<str(TypeError)>"}` (missing/unexpected argument) | `:771` |
| A8 | 404 | `no whitelisted function named '<name>'` (`code: not_found`), `call()` only | `:503` |

## B. `RelayError`s raised by relay itself (reach HTTP callers)

| # | Status / code | Message | Where |
|---|---|---|---|
| B1 | 409 `row_locked` | `'<table>' row <uuid> is being changed by someone else right now — try again in a moment.` (or `at least one of N rows`) | transactions.py:125 |
| B2 | 409 `deadlock` | `'<table>' row <uuid> was in a deadlock with another write; this write was cancelled — try again.` | :131 |
| B3 | 409 `row_locked` | `this new_transaction=True write waited too long for a row that another write is still changing (often the very write whose hook started it) — it was cancelled; leave out new_transaction=True for that row, or try again.` | :175 |
| B4 | 500 `write_recursion_limit` | `write recursion depth exceeded (10) — a hook is likely calling arc.relay.save()/save_many()/delete()/delete_many() on itself, directly or indirectly, with no base case that stops it.` | :151 |
| B5 | 409 `lock_timeout` | `lock '<name>' is held by someone else and was not released within 10s — try again.` | cache_lock.py:165 |
| B6 | 409 `lock_timeout` | `lock '<name>' is held by someone else right now — try again.` | :171 |

## C. `QueryError` — developer-facing (HTTP callers get a generic 500)

**Filters** (query.py)
- `unknown column(s) ['x'] on table 'employee' (known: [... every column ...]).`
- `filter for 'x' must have exactly one operator, got ['gte','lte'] — the engine doesn't support combining operators on one field (or OR/NOT grouping across fields) in this bounded first cut.`
- `filter 'x': unknown operator 'foo' — expected one of [...].`
- `filter 'x': 'range' requires a 2-element [min, max] list, got …`
- `filter 'x': 'in' requires a list of values, got …`
- `filter 'x': 'like' requires a string pattern, got …`
- `filter 'x': 'like' pattern exceeds 200 characters.`
- `filter 'x': 'like' pattern has N wildcards, more than 10 allowed.`
- `'any_of' must be a non-empty list of filter dicts, got …` / `supports at most 10 branches, got N.` / `each 'any_of' branch must be a non-empty filter dict, got …` / `'any_of' cannot be nested inside another 'any_of' branch.`

**Select / order / paging**
- `table 'x': 'fields' must be a non-empty list naming exactly the columns you want — 'SELECT *' (fields=None or fields=[]) is not allowed. Known columns: […].`
- `unknown column 'x' on table 'y' (known: […]).` (fields and order_by)
- `order_by supports at most 5 fields, got N.`
- `limit must be a non-negative integer or None (fetch all), got …` / `offset must be a non-negative integer, got …`
- `limit 5000 exceeds the maximum of 1000 allowed (see the 'relay_list_max_limit' setting) — pass limit=None if you genuinely need every matching row.` (reads.py:108)
- `arc.relay.resolve('x', ...): 'x' is not a REFERENCE field on table 'y'.` / `… unknown column(s) […] on table 'z' (known: […]).` / `'x' on table 'y' has no resolvable target.`

**Aggregate**
- `aggregate() requires at least one entry in `aggregates`.` / `supports at most 10 aggregates, got N.`
- `unknown column(s) […] in group_by on table …`
- `aggregate alias 'x' must be a plain identifier (letters, digits, underscores; not starting with a digit).`
- `aggregate 'x': expected a (function, field) pair, got …` / `unknown function 'f' — expected one of […].` / `'*' is only valid with 'count'.` / `unknown column 'c' on table 't'.`

**Writes** (crud.py)
- `save(): no row on 'employee' with id '…' — an explicit id always means update; to insert, omit the id (or use match_on).`
- `save(): match_on {…} matched more than one row on 'employee' — save() only ever affects exactly one row; use save_many() for a bulk match.`
- `save(): match_on {…} matched an existing row on 'employee', but allow_update=False — refusing to update it.`
- `save(): match_on {…} matched no existing row on 'employee', but allow_insert=False — refusing to insert a new one.`
- `save(): 'employee' has allow_update=False, but an explicit id always means update — omit the id (or use match_on) to insert instead.`
- `save(): 'employee' has allow_insert=False, and no id/match_on was given to update by — nothing to update, and inserting is not allowed.`
- `save()/save_many(): allow_insert and allow_update cannot both be False — at least one must stay True for this call to ever succeed.`
- `save_many(): match_on {…} matched more than limit=N row(s) on 'employee'.`
- `save_many(): allow_insert=False, but at least one row on 'employee' would have been inserted (no id, and no match_on hit) — refusing the whole batch.` (and the `allow_update=False` twin)
- `save(): lock_timeout only means something together with lock=True.` / `lock_timeout cannot be negative (got -1); use 0 for 'do not wait at all'.`

## D. Developer-only: registration, boot and misuse

- Boot: `'relay_list_default_limit' (N) is greater than 'relay_list_max_limit' (M) — every ordinary list()/list_page() call (no explicit limit) would immediately exceed the configured maximum. Lower the default or raise the max.`
- Boot: `'relay_lock_timeout_seconds' is -1; it cannot be negative (use 0 for 'never wait').`
- Hooks: `@arc.relay.validate used outside register_hooks() — hook decorators only work on functions defined in a plugins/<plugin>/hooks/<Table>.py file loaded via arc.relay.register_hooks().`
- Whitelist: `whitelisted function has more than one arc.codec.Struct-typed parameter ('a' and 'b') — only one typed payload parameter is supported per function.`
- Whitelist: `whitelisted function takes the arc.codec.Struct payload 'p' and also 'note' — beside a payload parameter only the injected names (...) can receive a value. Put those fields in the Struct instead (…)`
- Whitelist: `whitelisted function 'x' is already registered.` / `…registered with stream_body=True but has no `request` parameter…` / `…stream_body=True, but the installed gateway does not support streamed request bodies: upgrade the gateway plugin.`
- Jobs: `awaited the Task from arc.relay.enqueue() inside the write that queued it — the job only starts once that write commits, so this would wait forever. Don't await it here (the job is still queued, and its failures are logged), or enqueue it from an after_commit hook.`
- Jobs: `task 'x': timeout must be 0 or more seconds, got -5`
- Locks: `arc.relay.lock('x') is already held by this same task — taking it again would wait for itself forever. A save() with match_on also takes a lock like this, so a hook must not save the same match_on values on the same table again.`
- Doc view: `'x' is not a field on this doc.` / `'x' is read-only on this doc — the write already happened (or this is doc.old, which is always read-only).`

## E. Operator-only (job log / logs)

- `job ran longer than its task timeout= (300s) and was cancelled` / `… than relay_job_timeout_seconds (1800s) and was cancelled`
- `refusing to run '<module>.<fn>' from _job_log row <id> — its root module is not an installed ARC plugin package (or a relay/lineup-loaded module).`

---

## Findings (what I would change)

### Real problems

1. **A stale id from a client becomes a 500.** `save(): no row on 'employee' with id … ` is a `QueryError`, so over HTTP the caller sees a generic server error. A client that edits a row someone else just deleted did nothing wrong; this should be a 404 `not_found`. *Proposal:* raise a `RelayError(404, "not_found")` for this one case (keeping it catchable as `QueryError` too if you want zero breakage).
2. **Inconsistent error body.** `"error"` holds a **machine slug** in whitelisting errors (`"forbidden"`, `"invalid arguments"`) but a **human sentence** in `RelayError` responses (`"error": "salary cannot be negative"`, `"code": "invalid_salary"`). A frontend cannot show `error` in both cases. *Proposal:* always `{"code": <slug>, "message": <sentence>, "detail": …}` — a breaking change for any client reading `error`, so it needs your OK and a note to the admin UI.
3. **Python internals leak to callers.** A3 prints the JSON parser's message, and A5/A7 print `str(exc)` — e.g. `missing a required argument: 'employee_id'` or a `TypeError` text. These reveal function signatures and Python wording. *Proposal:* A7 → `missing or unexpected field: employee_id` built by us; A3 → fixed text `the request body is not valid JSON`.
4. **A1 tells anyone that authn is not installed.** That is a server-configuration disclosure. It is also unactionable for a caller. *Proposal:* the caller sees plain `forbidden`; the "no authn" detail goes to the log only.
5. **B4 (write recursion) shows a developer message to an end user** with status 500. *Proposal:* caller sees `internal error, reference <request_id>`; the current sentence goes to the log.

### Worth tidying

6. **Internal names in messages shown to users.** B1/B2 print the table name and row UUID; B5/B6 print the lock name (e.g. `import:<file_id>`). Harmless in most cases, but the table name is a schema detail. *Proposal:* keep UUID/table in the log; user sees `This record is being changed by someone else. Try again in a moment.`
7. **A2 lists the required roles** (`requires role(s) ['HR','Admin']`). That tells an attacker which role to go after. *Proposal:* plain `forbidden`; roles in the log.
8. **Jargon in developer messages.** "in this bounded first cut" (filters) is internal-history wording; `'x' on table 'y' has no resolvable target` does not say what to do. *Proposal:* "Only one operator per field is supported — use `range` for a between, or `any_of` for OR."
9. **`known: [every column]` dumps.** Helpful while coding, but on a wide table it is a very long line, and (if a QueryError ever reaches a log shared with others) lists sensitive column names. Consider capping at the 5 closest matches ("did you mean 'status'?").
10. **Python repr in messages** (`got ['gte', 'lte']`, `got {'a': 1}`): fine for developers; avoid in anything a user sees. None of these currently reach HTTP users.
11. **Inconsistent endings.** Some tell you what to do next ("try again", "use save_many()"), some only say what is wrong (`'x' is not a field on this doc.`). Adding a next step to each would make them uniformly helpful.
12. **Wording nits:** `'x' row <uuid> is being changed` reads better as `That record`; `refusing to update it` / `refusing the whole batch` is fine but mixes tone with the plain ones nearby.

### Not covered here

- Errors from **pgdb** (duplicate value `ValidationError`, not-null, wrong type) are the ones end users hit most on a plain save. They are not relay's; I can review those next if you want.
- Errors from **gateway** itself (413 body too large, 504 handler timeout, 401) and **authn** (login failures) are separate plugins.

## Suggested order if you want me to act

1. Finding 1 (stale id → 404) — small, clearly correct.
2. Findings 3–5, 7 (stop leaking internals) — small, security-flavoured.
3. Finding 2 (unified body) — larger, breaking, needs a decision.
4. Wording pass (6, 8, 9, 11) — safe, cosmetic.
