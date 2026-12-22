# Relay — error catalog (proposal for review)

Every error a caller can meet over HTTP, with the status code, a short
machine `code`, and the generic message the caller sees. **Implemented.** The
"Today" column is what the caller saw before.

**The rule behind every row**

1. The caller sees a short, generic sentence. Never a table name, a column
   list, a role list, a UUID, a lock name, a file path, a Python message or a
   configuration detail.
2. The caller's own input may be echoed back (e.g. the misspelt column name
   they sent), cut to 64 characters.
3. The full detail (what the code says today) always goes to the **server
   log**, tagged with the request id, so a developer can still find the cause.
4. Every error carries the request id (`X-Request-ID` header and
   `request_id` in the body) so a user can quote it to support.

**Body shape.** Most of ARC already answers `{"error": "<sentence>", "code": "<slug>"}`
(everything raised through `arc.relay.throw()`, which includes authn and the
admin UI). I propose that shape for everything. Today the gateway and relay's
own HTTP errors put a slug in `error` instead (`"forbidden"`,
`"invalid arguments"`, `"payload too large"`), so those are the ones that
change. The messages in the tables below are the `error` value.

---

## Decisions (settled — all five recommendations accepted)

| # | Question | Decision |
|---|---|---|
| Q1 | Anonymous caller on a protected endpoint: 401 or 403? Today it is 403. | **401** "Authentication required." for *no/invalid sign-in*, **403** "You are not authorised." for *signed in but wrong role*. Both generic. |
| Q2 | Query-shape errors (`QueryError`) are 500 today. Make them 400? | **Yes, 400** with the generic message. A developer's hard-coded typo then also shows as 400 to the caller, but it is logged at ERROR with the full text and request id, so it is not lost. |
| Q3 | pgdb data errors (duplicate, required, bad email, FK) are 500 today when they reach the gateway. Map them to 409/422? | **Yes.** This is the biggest real gap — see section 5. |
| Q4 | Superusers currently see the full traceback on a 500 (`gateway_debug_roles` = `Superuser`). Keep? | Keep. It is opt-in by role, secrets are redacted, and it is the fastest way to debug. Everyone else gets the generic message. |
| Q5 | Show limits to the caller (`limit_bytes`, max page size, max files)? | Show them for upload size and page size — a client needs the number to fix its request. They are public contract, not internals. |

---

## 1. Sign-in and permission

| ID | Scenario | Status | `code` | Message | Today |
|---|---|---|---|---|---|
| E01 | No valid sign-in on an endpoint that needs one (also when authn isn't installed) | 401 | `unauthorized` | Authentication required. | 403, and says "no authn plugin is installed" |
| E02 | Signed in, but the role isn't allowed | 403 | `forbidden` | You are not authorised to do this. | 403, lists `requires role(s) ['HR','Admin']` |
| E03 | OpenAPI docs opened while signed out | 401 | `unauthorized` | Authentication required. | 401, `detail: sign in to read the API documentation` |
| E04 | Sign-in/session service unavailable while identifying the caller | 503 + `Retry-After` | `unavailable` | The service is temporarily unavailable. Try again shortly. | 503 (same idea, `"service temporarily unavailable"`) |

*authn's own sign-in errors (wrong password 401, locked 429, expired link 400,
and so on) were already written to be generic and non-enumerating. I would
leave them as they are.*

## 2. Malformed request

| ID | Scenario | Status | `code` | Message | Today |
|---|---|---|---|---|---|
| E10 | Body is not valid JSON | 400 | `invalid_json` | The request body is not valid JSON. | 422, prints the parser's message |
| E11 | Body is JSON but not an object (`[]`, `"x"`) | 422 | `invalid_body` | The request body must be a JSON object. | 422, `detail: list` |
| E12 | Body sent without `Content-Type: application/json` | 415 | `unsupported_media_type` | Send the request body as JSON (Content-Type: application/json). | same |
| E13 | A required argument is missing | 400 | `invalid_arguments` | Missing required field: `employee_id`. | 400, Python text `missing a required argument: 'employee_id'` |
| E14 | An argument the function doesn't accept | 400 | `invalid_arguments` | Unknown field: `foo`. | 400, Python text `got an unexpected keyword argument 'foo'` |
| E15 | An argument has the wrong type or value | 400 | `invalid_arguments` | Invalid value for `limit`: expected a whole number. | 400, codec text |
| E16 | A field inside the payload is invalid | 400 | `invalid_arguments` | Invalid value for `salary`: expected a number. | 400, codec text |
| E17 | JSON or request body over the size limit | 413 | `payload_too_large` | The request is too large (limit: N bytes). | 413, `"payload too large"` |
| E18 | Upload is malformed (bad boundary, missing name, truncated) | 400 | `invalid_upload` | The upload is not valid. | 400, includes parser text |
| E19 | Too many parts / too many files in one upload | 400 | `too_many_files` | Too many files in one upload (limit: N). | 400, same idea |
| E20 | One file or form field is too large | 413 | `file_too_large` | The file is too large (limit: N bytes). | 413 |
| E21 | Upload stalled (no data for too long) | 408 | `upload_stalled` | The upload stopped before it finished. Try again. | 408 |
| E22 | Server disk is full while receiving an upload | 503 + `Retry-After` | `unavailable` | The server cannot accept uploads right now. Try again later. | 507, says "no room left" |

## 3. Not found

| ID | Scenario | Status | `code` | Message | Today |
|---|---|---|---|---|---|
| E30 | URL or function doesn't exist | 404 | `not_found` | Not found. | 404 `not found` (browser gets the HTML 404 page) |
| E31 | Record doesn't exist (a whitelisted function asks for an id that isn't there) | 404 | `not_found` | Record not found. | function-specific |
| E32 | `save()` with an id that no longer exists (someone deleted it) | 404 | `not_found` | Record not found. | **500** (a `QueryError`) |

## 4. Bad query (filters, fields, sort, paging)

All 400, `code` = `invalid_query`. These matter only where a whitelisted
function forwards caller-supplied filters/fields (for example admin's data
views). The full text — including the known columns — goes to the log.

| ID | Scenario | Message | Today (server log only after the change) |
|---|---|---|---|
| E40 | Unknown column in filters, fields, order_by or group_by | Unknown column `departmnet`. | `unknown column(s) ['departmnet'] on table 'employee' (known: [every column])` |
| E41 | Unknown filter operator | Unknown filter operator `foo`. | `…expected one of […]` |
| E42 | Operator given the wrong kind of value (`range` not a pair, `in` not a list, `like` not text) | Invalid value for filter `salary`. | `'range' requires a 2-element [min, max] list, got …` |
| E43 | More than one operator on one column | Only one filter operator is allowed per field (`salary`). | `…exactly one operator, got ['gte','lte']… bounded first cut` |
| E44 | `like` pattern too long | The search pattern is too long. | `pattern exceeds 200 characters` |
| E45 | `like` pattern has too many wildcards | The search pattern has too many wildcards. | `pattern has N wildcards, more than 10 allowed` |
| E46 | `any_of` empty, nested, or over 10 branches | Invalid `any_of` filter. | four different messages |
| E47 | No fields requested (`fields` missing or empty) | Select at least one field. | `'fields' must be a non-empty list… 'SELECT *' is not allowed. Known columns: […]` |
| E48 | More than 5 sort fields | Too many sort fields. | `order_by supports at most 5 fields, got N` |
| E49 | `limit` or `offset` is not a valid number | Invalid `limit`. / Invalid `offset`. | `limit must be a non-negative integer…` |
| E50 | `limit` above the maximum | The requested page size is too large (maximum: 1000). | `limit 5000 exceeds the maximum… ('relay_list_max_limit' setting)` |
| E51 | Bad aggregate (no aggregates, unknown function, `*` with a non-count) | Invalid aggregate. | five different messages |
| E52 | Bad `resolve` (not a reference field, unknown sub-column, alias clash) | Invalid reference field `department`. | `…is not a REFERENCE field on table 'y'` / `…known: […]` |

## 5. Saving and deleting data

Most of these come from pgdb, and **none of the pgdb ones is mapped today** —
a whitelisted function that saves a duplicate email answers a bare 500
(unless the function catches it itself). This is the most common error an end
user can actually cause, so it is the most valuable row set to get right.

| ID | Scenario | Status | `code` | Message | Today |
|---|---|---|---|---|---|
| E60 | Value must be unique and already exists | 409 | `duplicate` | A record with this `email` already exists. | 500 (`'employee': 'email' must be unique (Key (email)=(a@b.c) already exists)`) |
| E61 | Required value missing | 422 | `required` | `email` is required. | 500 |
| E62 | Invalid email / phone | 422 | `invalid_value` | `email` is not a valid email address. / `phone` is not a valid phone number. | 500 |
| E63 | Value not one of the allowed options | 422 | `invalid_value` | `status` is not an allowed value. | 500 (lists every option) |
| E64 | Points at a record that doesn't exist (reference/foreign key) | 422 | `invalid_reference` | The selected `department` does not exist. | 500 |
| E65 | Delete blocked because other records use it | 409 | `in_use` | This record can't be deleted because other records depend on it. | 500 |
| E72 | Text longer than the column holds | 422 | `invalid_value` | `full_name` is too long (maximum: 140 characters). | 500 (a bulk update cut the text short and reported success) |
| E73 | Number outside the column's range | 422 | `invalid_value` | `qty` is too large. / `qty` is too small. | 500 |
| E74 | Value of the wrong kind for the column | 422 | `invalid_value` | `born` is not a valid date. (also: whole number, number, time, date and time, ID, text value) / `data` is not valid JSON. / `active` must be true or false. The admin console answers the same. | 500 |
| E75 | Text containing a NUL character | 422 | `invalid_value` | `name` contains a character that can't be saved. | 500 |
| E76 | A value only the database refuses: a filter operand, a row id | 422 | `invalid_value` | A value has the wrong format. / A value is too long. / A number is too large. | 500 |
| E66 | Unknown field in the data being saved | 400 | `invalid_arguments` | Unknown field: `foo`. | 500 |
| E77 | `match_on` is not a non-empty list of field names | 400 | `invalid_match_on` | match_on must be a non-empty list of field names | 500 (`KeyError`); `[]` was ignored |
| E78 | `match_on` names a field the table doesn't have | 400 | `invalid_match_on` | Unknown field in match_on | 500 (`KeyError`) |
| E79 | A field named in `match_on` is missing from the data being saved | 400 | `invalid_match_on` | match_on field `code` is missing from the data being saved | 500 (`KeyError`) |
| E80 | `output` is not a list of field names | 400 | `invalid_output` | output must be a list of field names | new argument |
| E81 | `output` names a field the table doesn't have | 400 | `invalid_output` | Unknown field in output | new argument |
| E67 | `save(match_on=…)` matched more than one record | 409 | `ambiguous` | More than one record matches. Nothing was changed. | 500 |
| E68 | Write refused by `allow_insert=False` / `allow_update=False` | 409 | `not_allowed` | This record can't be created. / This record can't be updated. | 500 |
| E69 | Another write is changing the same record (row lock, deadlock, or `new_transaction` wait) | 409 | `busy` | This record is being changed by someone else. Try again in a moment. | 409, names the table and the row UUID |
| E70 | A named lock (`arc.relay.lock`) is held and timed out | 409 | `busy` | This action is already in progress. Try again in a moment. | 409, names the lock (e.g. `import:<file_id>`) |
| E71 | Rule violated in a hook or function via `arc.relay.throw(...)` | as thrown (4xx) | as thrown | the message the developer wrote | shown as written |

For E71 the developer writes the sentence, so the guideline for them is the
same rule: say what the user did wrong in plain words, not what the code saw.

**Developer-only misuse that is never the caller's fault** — these stay 500,
generic to the caller, full text in the log: `lock_timeout` without `lock=True`,
negative `lock_timeout`, `allow_insert` and `allow_update` both `False`,
write recursion deeper than 10 (E80 below), a hook that re-saves its own row.

## 6. Server-side faults

| ID | Scenario | Status | `code` | Message | Today |
|---|---|---|---|---|---|
| E80 | Anything unexpected (a bug, write recursion, a failed query) | 500 | `internal_error` | Something went wrong on our side. | 500 `internal server error`, no reference |
| E81 | Database connection pool full | 503 + `Retry-After` | `unavailable` | The server is busy. Try again shortly. | 503, `the server is busy — retry shortly` |
| E82 | Database unreachable | 503 + `Retry-After` | `unavailable` | The service is temporarily unavailable. Try again shortly. | 503, fixed text (already generic) |
| E83 | Handler ran past its time limit and was cancelled | 504 | `timeout` | The request took too long. Try again. | 504, `gateway timeout` + `timeout_seconds` |
| E84 | Caller is over the rate limit | 429 + `Retry-After` | `rate_limited` | Too many requests. Try again shortly. | 429 |
| E85 | Site in maintenance mode | 503 + `Retry-After` | `maintenance` | Down for maintenance. We'll be back shortly. | 503 (page for browsers, JSON for API clients) |
| E86 | Feature not configured (e.g. password reset by email) | 501 | `not_implemented` | This feature is not available. | 501, says to "contact your administrator" about the instance setup |

**Superuser debugging (Q4):** a signed-in Superuser still gets the exception
type, message and a redacted traceback in the E80 response, as today.
Everyone else — including every other signed-in role — gets only the message
and reference above.

---

## What stays exactly as it is (never reaches an HTTP caller)

These are read by developers and operators, in the terminal or the log, and
are not part of this change: boot checks (`relay_list_default_limit` greater
than the max, negative lock timeout), registration mistakes (two Struct
parameters, `@validate` outside `register_hooks()`, a duplicate whitelisted
name), job messages (awaiting your own enqueued task, task timeout, a refused
job-log row), `arc.relay.lock` re-entry, and `doc.field` misuse in hooks. They
already explain the cause and the fix, which is what a developer needs.
The wording clean-up I suggested earlier for those (jargon like "bounded first
cut", the long `known:` lists in a terminal) can ride along if you want it.

## How it works

- An exception carries `http_status`, `http_code` and `public_message`
  (`QueryError`, pgdb's `ValidationError`, `RelayError`). The gateway turns
  those into the answer and logs `str(exc)`; anything else is a 500.
- The gateway adds `code` (if missing) and `request_id` to every error body
  in one place (`gateway/errors.py`).
- The admin UI and the sign-in page show the request id beside the message.
- Messages written with `arc.relay.throw()` across admin, authn and filer are
  full sentences. Every "no such record" uses `not_found`, and every "not
  signed in" uses `unauthorized`.

## Not covered

- A wrong value in a filter or a row id is a 422 that doesn't name the column.
- Values inside a JSON column are not checked.
- Import row reports keep the database's full message for each failed row, so
  the file can be corrected.
- Schema builder and settings screens (Superuser only) still show the
  server's own reason for refusing a change.
