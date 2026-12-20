# `docs/arc-relay.MD` — Validation Notes: Gaps, Corrections & Suggested Additions

**Scope:** every claim in `docs/arc-relay.MD` was checked against the real
implementation in `plugins/relay/relay/*.py` (crud.py, query.py, reads.py,
resolvers.py, hooks.py, transactions.py, whitelisting.py, background_jobs.py,
cache_lock.py, ambient.py, shapes.py, cli.py, _maintenance.py, `__init__.py`),
plus `plugin.toml`, `pyproject.toml` and the test suite.

**Verdict:** the doc was **accurate** — nothing it claimed contradicted the
code; the gaps were omissions and wording. **Status (2026-12-20): every doc
gap in §1–§4 below has now been written into `arc-relay.MD`**, along with
two details found while doing so (`list_page(distinct=True)`'s `total`
ignored `distinct`; `@task(timeout=)` only applied with `lineup` — both since
fixed, §5c). What remains open is code work (§5), not documentation.

---

## 1. Wording corrections (doc says X, code does Y)

| § | Doc says | Code actually does | File:line |
|---|---|---|---|
| §5.3 | Injected-params table lists `identity/client_ip/cookies/request/request_id/dry_run` | `headers` is also a real injected param — and §17 even documents it being *added*, so §5.3 and §17 now contradict each other | `whitelisting.py:89-91, 711` |
| §5.4 | "If someone calls... with GET" | The safe-verb check is `request.method in ("GET", "QUERY")` — `QUERY` gets the same dry-run safety net | `whitelisting.py:702` |
| §7.2 | Operator table has no row for a length/count limit | `like`/`ilike` patterns are capped at 200 chars and 10 wildcards (`MAX_LIKE_PATTERN_LENGTH`, `MAX_LIKE_WILDCARDS`) — a caller who hits this gets a `QueryError` with no hint why, unless they already read §17's changelog | `query.py:52-54` |
| §16 / §7 | No mention of bounds on `order_by` or `aggregates` | `order_by` is capped at 5 fields (`MAX_ORDER_FIELDS`), `aggregates` at 10 (`MAX_AGGREGATES`), `any_of` at 10 branches (`MAX_ANY_OF_BRANCHES`) — all real, enforced, undocumented | `query.py:52-54` |
| §8.1 | "`lineup` installed: durable — handed off to Redis" | This undersells what actually happens: `lineup.enqueue()`/`enqueue_by_path()` write a `status="Queued"` `_job_log` row **before ever touching Redis/Valkey**, and only kick the message after that row commits. The row is what `_reap_and_run_stale` replays if the Redis kick itself fails or a worker crashes before finishing — i.e. the "Postgres outbox" durability story the doc describes for the no-`lineup` path (path 3) is *also* how the `lineup` path works, just implemented in `lineup`'s own code instead of relay's. The one real gap: a job fired purely by a `cron` schedule (never passing through `enqueue()`/`enqueue_by_path()`) skips this row entirely and has no crash protection before a worker picks it up. | `lineup/__init__.py:551-589, 817-867`; contrast with relay's own outbox write at `background_jobs.py:517-548` |

---

## 2. Missing methods/options (real, public, already fixed in the artifact)

These exist on `arc.relay` today and work. They're now documented in the
artifact; `docs/arc-relay.MD` should get the same additions on its next
revision:

- **`arc.relay.hooks()`** — lists every registered hook (table, event,
  handler, plugin, file, line, run order) — the exact analog of
  `whitelisted()` (§5.7), for hooks. (`hooks.py:68-88`)
- **`arc.relay.declare_queue(queue)`** — tells a worker process to listen
  on a named queue it would otherwise never learn about from ad hoc
  `enqueue(fn, queue="mail")` calls. Skipping it is a real, silent trap —
  the code's own comments describe this as the exact cause of a past bug
  (outgoing email silently queued and never sent). Deserves its own
  callout, not just a docstring. (`background_jobs.py:317-337`)
- **`arc.relay.in_write_transaction()`** — lets a helper that wraps
  `enqueue()` (e.g. `arc.mail.send`) check whether it's being called from
  inside an unfinished write, so it knows not to `await` the task it just
  got back (see §3 below). (`background_jobs.py:339-348`)
- **`distinct=True`** on `list()` / `list_page()` — not mentioned in
  §2.6/§2.7 at all. (`reads.py:150-181, 287-298`)
- **`@arc.relay.task(..., timeout=...)`** — per-task timeout override;
  §8.2 only documents `queue` and `cron`. (`background_jobs.py:284-286`)
- **`FieldResolver`** custom computed fields (§7.5 in the original doc —
  present there, just worth double-checking it survives into any
  simplified rewrite, since it's easy to drop as "too advanced").
- **`whitelist()` options** `etag`, `trace`, `stream_body`, and `{param}`
  path segments — all real, shipped, zero mention in §5.1. (`whitelisting.py:338-340, 369-397, 681-690`)
- **`arc.relay.health()`** — standard health-check payload (hook/
  whitelisted-function counts, cache/queue backend in use). Lower
  priority — likely a standard pattern across every ARC provider, not
  relay-specific — but currently invisible from this doc. (`__init__.py:369-388`)

---

## 3. The most important gap: `enqueue()` dispatch timing inside a hook

§8.1 calls `enqueue()` "fire-and-forget," which is true, but misses a
subtlety that has already caused a real bug in this codebase:

> When `enqueue()` is called from inside an **active write** (a
> `validate`/`before_save`/`after_save` hook), none of its dispatch paths
> actually start the job until the **outermost** write's transaction has
> resolved — committed or rolled back. The returned `Task` exists
> immediately, but its body waits on a future that only resolves once the
> enclosing write finishes.
>
> **Practical consequence:** never `await` the `Task` that `enqueue()`
> returns from inside a hook that's still part of an active write — the
> job can't start until the write ends, and the write can't end while its
> own hook is awaiting the job, so the request hangs forever.
> `in_write_transaction()` exists specifically so a helper wrapping
> `enqueue()` can check this and skip waiting.

(`background_jobs.py:432-455`)

**Suggested fix:** its own callout in §8, right after §8.1, plus a new
bullet in §15 "Common Mistakes."

---

## 4. Missing settings

§12 lists four keys. Three more real, declared settings are missing
entirely:

| Key | Default | What it controls | Why it matters |
|---|---|---|---|
| `relay_job_timeout_seconds` | 1800 (30 min) | A background job running longer than this is cancelled and recorded as failed. | "My background job silently disappeared after 30 minutes" is exactly the surprise a settings table exists to prevent. (`background_jobs.py:55-56`) |
| `trash_retention_days` | 90 | How long soft-deleted rows are kept before being hard-deleted (`0` = forever). | Relay registers this maintenance job itself; the doc only discusses `_job_log` retention (§8.5). (`_maintenance.py:38,41,82-87`) |
| `audit_retention_days` | 0 (forever) | How long each plugin's audit/change-history rows are kept. | Same situation as trash retention. (`_maintenance.py:39,42,90-106`) |

Also worth one line: at boot, relay refuses to start if
`relay_list_default_limit > relay_list_max_limit` — a real safety check,
currently mentioned nowhere. (`__init__.py:471-483`)

---

## 5. Genuine code-level issues (not just doc gaps)

These are bugs or rough edges in the *code*, found while validating the
doc — worth a fix, independent of any doc update:

1. **Mixing a `Struct` payload parameter with an extra scalar parameter
   silently drops the scalar's value — no error, anywhere.**
   `whitelist()` only guards against *two* `Struct`-typed parameters on
   one function (raises at decoration time). A function with one `Struct`
   param **and** one plain `int` param isn't rejected the same way — the
   scalar parameter is quietly excluded from the payload-reshaping step,
   so a caller-supplied value for it never reaches the function. This is
   a correctness bug, not a documentation issue.
   **Recommended fix:** raise the same `RuntimeError` at decoration time
   that already guards the two-`Struct` case. (`whitelisting.py:124-154, 719-735`)
2. **`HookContext.conn` is dead code.** The field exists on the dataclass
   (`shapes.py:176`) but no caller ever populates it — every
   `HookContext(...)` construction in `crud.py` omits `conn=`, so it's
   always `None`, at every hook stage, not just postcommit. The
   surrounding comments imply it becomes `None` only *by the time*
   postcommit hooks run, which misleads a reader into thinking it's set
   earlier. **Recommended fix:** either wire it up for precommit hooks
   that want the raw connection, or delete the field and the misleading
   comments. (`shapes.py:162-176`, `crud.py:100,139,472,507,554,837,844,946`)
3. **No manual CLI escape hatch for trash/audit pruning.** `cli.py` only
   exposes `arc relay prune-job-log`. The two newer maintenance jobs,
   `prune_trash()` and `prune_audit()`, have no equivalent — a deployment
   with no `lineup` (so nothing runs the scheduled version) has no way to
   run them by hand, unlike job-log pruning. **Recommended fix:** add
   `arc relay prune-trash` / `arc relay prune-audit` alongside the
   existing command. (`cli.py`, `_maintenance.py:82-106`)
4. **`_dispatch_module_allowed`'s allow-list is coarse.** It correctly
   stops a tampered `_job_log` row from importing/running arbitrary
   non-plugin code, but it allows dispatch to *any* function belonging to
   *any* installed plugin — if some installed plugin happens to expose a
   dangerous module-level function, a forged row naming it would still
   run. Acceptable given the stated threat model (the row itself can only
   be written by trusted code), but worth a one-line note in a "Security
   model" section rather than leaving it undiscoverable. (`background_jobs.py:167-198`)

---

## 5b. Places where an `await` could wait without end — FIXED (2026-12-20)

"Forever" needs a qualifier. Over HTTP, gateway cancels a handler after `gateway_handler_timeout_seconds`
(60 by default) or when the client disconnects, so the caller got a 504 after a minute, with a database
connection (and, in case 2, a row lock) held all that time. With no deadline, it really was forever:
the CLI, routines, `arc.relay.call()` from a script, a route with `handler_timeout=0`, a `stream_body`
route given no deadline. A background job ends after `relay_job_timeout_seconds` (30 min).

| # | What used to wait | Now | Code |
|---|---|---|---|
| 1 | `await` on the Task from `enqueue()` inside the write that queued it (validate / before_save / after_save / before_delete / after_delete) | Raises `RuntimeError` at once. Awaiting it anywhere else (after_commit, a handler, another request) is unchanged. `asyncio.wait()`/`gather()` on it skip the check, so they still must not be used there. | `background_jobs.py` `_EnqueuedTask`, `_start_gated` |
| 2 | A `new_transaction=True` write, started inside another write, on a row the outer write already changed (Postgres can't see this as a deadlock) | Every `new_transaction=True` write started inside another write waits at most `relay_lock_timeout_seconds` (5 s) for any row lock, then raises 409 `row_locked`. The limit is removed before the connection goes back to the pool. Top-level writes get no limit, as before. | `transactions.py` `_write_transaction` |
| 3 | `arc.relay.lock(name)` taken again by the task already holding it; and without redix, a lock never released | Taking a lock the same task holds raises `RuntimeError` at once (with or without redix; this also covers a hook that saves the same `match_on` values on the same table again). Without redix, `timeout` is now enforced: 409 `lock_timeout` after that many seconds, `timeout=0` means do not wait. | `cache_lock.py` `_guarded_lock`, `_local_lock_cm` |

Tests: `tests/test_hang_guards.py` (6 tests; the database one needs `ARC_TEST_PG_DSN`). Each one hangs or
times out on the old code and passes on the new.

**`arc-relay.MD` updated to match:** §2.1, §8.1 (with an example), §10.2, §12, §15 and §17.

## 5c. Found while updating the doc — FIXED (2026-12-20)

1. **`list_page(distinct=True)`'s `total` ignored `distinct`** (counted every
   matching row). It now counts the distinct rows, as a subquery over the same
   `SELECT DISTINCT`. Test: `tests/test_list_page_distinct.py`. (`reads.py`)
2. **`@arc.relay.task(timeout=...)` was silently dropped without `lineup`.**
   The decorator now records it on the function, and relay's own runs (the
   in-process, durable and reaped paths) use it instead of
   `relay_job_timeout_seconds`; 0 = no limit, negative is refused, as in
   lineup. Tests: `tests/test_job_deadline.py`. (`background_jobs.py`)

## 6. Additional methods genuinely worth adding (not present in the code at all)

These are real gaps in the **API surface itself** — things a reader of
the doc might reasonably expect that don't exist yet. Listed conservatively
— only ones with a clear, justified use case, not speculative extras:

1. **`arc.relay.tasks()`** — an introspection method for registered
   `@arc.relay.task` functions (table name, queue, cron, timeout, file/line),
   the natural third member of the `hooks()` / `whitelisted()` pair. Right
   now there's no programmatic way to list "every scheduled job in this
   system" the way you can list every hook or every API endpoint.
2. **A way to check on an in-flight durable job beyond querying `_job_log`
   directly** — e.g. `await arc.relay.job_status(job_id)` returning
   status/timings/error for a job `enqueue()` returned an id for. Today a
   caller who wants this has to know `_job_log`'s schema and write raw SQL.
3. **A per-row `allow_insert`/`allow_update` mode for `save_many()`.**
   Today both flags are whole-batch-only (§2.3) — if even one row in a
   1,000-row import would insert, `allow_update=False` rejects the entire
   batch. A real "upsert these, but only add these others" import has no
   single-call way to express "some rows may insert, some may only
   update, reject only the rows that violate their own rule" — it has to
   be done as two separate `save_many()` calls today, which gives up the
   one-transaction guarantee. Worth considering a `strict="ignore"` row
   mode or similar, but this is a design decision, not just a gap — flag
   for discussion rather than an obvious fix.
4. **`distinct` support on `aggregate()`** (count-distinct). `aggregate()`
   deliberately has no `HAVING` and no `resolve()` (§7.4) — that's a clear,
   documented boundary — but a distinct-count aggregate (`COUNT(DISTINCT x)`)
   is a common enough need that its absence is worth flagging as a small,
   low-risk future addition rather than a boundary violation.

Explicitly **not** recommending (considered and rejected as unnecessary):
a `get_or_create()`-style convenience — `save(..., match_on=[...])`
already covers this in one call; and a programmatic "unregister a
hook/task/whitelisted function" API — the current additive-only,
boot-time registration model is intentional and matches how every other
ARC capability registers, so adding mutation here would be inconsistent
with the rest of the system, not a gap.

---

## Suggested priority if `docs/arc-relay.MD` gets a revision pass

1. **High** — document the `enqueue()`-inside-a-hook dispatch-timing
   gotcha (§3). Most likely to cause a real, hard-to-diagnose production
   hang.
2. **High** — add the three missing settings (§4), especially
   `relay_job_timeout_seconds`.
3. **Medium** — fix the Struct+scalar-param code bug (§5.1) — a one-line
   `RuntimeError` guard, not just a doc fix.
4. **Medium** — document `etag`, `trace`, `stream_body`, path params, and
   `distinct=` — all real, already-shipped capabilities (§2).
5. **Low** — `hooks()`, `declare_queue()`, `in_write_transaction()`, task
   `timeout=`, `health()`, the undocumented query-engine bounds, and the
   CLI/`ctx.conn` cleanup items (§5.2, §5.3).
6. **For discussion, not a fix** — the three "additional methods" in §6:
   worth raising with whoever owns relay's roadmap, not auto-implementing.
