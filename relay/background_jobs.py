"""Background/scheduled jobs — plugins/<plugin>/tasks/*.py, loaded via
register_tasks(), same directory-loading pattern as hooks/api.

This is the ONLY surface a business plugin should ever call for this —
never `arc.lineup.task(...)`/`arc.lineup.register_tasks(...)` directly
(docs/arc.MD §3.15). Same posture as cache_get/cache_set/lock() (relay/
cache_lock.py): relay is the facade every plugin writes against, `lineup`
(like `redix`) is an optional power source relay reaches for when
installed, never a dependency a business plugin declares or thinks about
itself. A plugin that only ever calls arc.relay.task/register_tasks/
enqueue needs no `optional_requires=["lineup"]` of its own at all — the
boot-order guarantee it'd otherwise need comes for free, transitively,
through relay's OWN optional_requires on lineup (§3.1's resolver treats
optional_requires as a real topological edge when both plugins are
present; since every business plugin already hard-requires relay, and
relay->lineup is such an edge whenever lineup is installed, lineup is
guaranteed to boot before every plugin downstream of relay too — verified
against a real `arc doctor` run after removing example_hr's own direct
optional_requires=["lineup"]).

Split out of relay/__init__.py for maintainability — BackgroundJobsMixin
is one of several mixins RelayProvider (relay/__init__.py) inherits from;
`self` is the single shared RelayProvider instance everywhere.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import inspect
import json
import sys
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable

import arc

from .ambient import (
    _active_conn,
    _active_stream,
    _call_context,
    _dry_run,
    _postcommit_queue,
    _postcommit_waiters,
    _request_scope,
    _write_frame,
    _request,
)
from .shapes import CallContext, RetryLater

# How long a claim on a _job_log row is honored before another poller (this
# process's own reaper, or another process's) treats it as abandoned and
# re-claims it. A job that's still genuinely running past this now HAS a
# heartbeat renewing it (_run_claimed_job_log_row's own background task,
# below) — this only ever actually lapses when that heartbeat itself
# stops (a real crash, a hung event loop), not merely "the job ran long,"
# which used to be indistinguishable from a dead process and meant EVERY
# job over 60s was guaranteed to be reaped and double-executed by another
# poller. The lease is the crash-recovery signal now; the heartbeat is
# what keeps a merely-slow job from ever tripping it.
_JOB_LEASE_SECONDS = 60
# A job that runs longer than this is cancelled and recorded as failed. Without it a job stuck on
# something external (a web call that never answers, a lock nobody releases) keeps its database
# connection for as long as the process lives, and a handful of them empty the pool.
JOB_TIMEOUT_KEY = "relay_job_timeout_seconds"
DEFAULT_JOB_TIMEOUT_SECONDS = 1800
# Set on a function by @arc.relay.task(timeout=...) when no lineup is installed: its own limit, in seconds
# (0 = none), used instead of relay_job_timeout_seconds when relay runs it.
_TASK_TIMEOUT_ATTR = "_arc_relay_task_timeout"
# How often the heartbeat renews a still-running claim — a third of the
# lease, the same margin redix's own _RenewingLock uses (its docstring:
# "enough headroom that one slow/dropped renewal doesn't cost the lock
# outright, without renewing so often it meaningfully adds load"), applied
# here to the identical shape of problem.
_LEASE_RENEW_INTERVAL_SECONDS = _JOB_LEASE_SECONDS / 3
# How often RelayProvider's own poller (started in open(), see relay/
# __init__.py) checks for abandoned rows. Independent of lineup entirely —
# this exists so `arc.relay.enqueue()`'s in-process fallback survives a
# crash even in a project that never installs lineup at all (docs/"Missing
# Failure-Mode Audits", items 15/19 — see this method's own docstring below
# for the reasoning).
_REAP_INTERVAL_SECONDS = 15
# A job whose process died this many times before it finished is not started again:
# it may be the job itself that brings the process down.
_MAX_CUT_OFF = 3
GIVEN_UP = f"Given up after {_MAX_CUT_OFF} tries: each time the process died before the job finished."

# What becomes of a job whose process died, as the SET part of an UPDATE of "_job_log": back in the queue, ready at
# once (a lease that has ended), or failed after too many. $1 is GIVEN_UP. How often is counted in the payload.
_CUT_OFF_COUNT = "COALESCE((payload->>'cut_off')::int, 0) + 1"
_PUT_BACK = (
    f"status = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN 'failed' ELSE 'Queued' END, "
    f"error = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN $1 END, "
    f"finished_at = CASE WHEN {_CUT_OFF_COUNT} >= {_MAX_CUT_OFF} THEN now() END, "
    "lease_expires_at = now(), claim_token = NULL, "
    f"payload = jsonb_set(payload, '{{cut_off}}', to_jsonb({_CUT_OFF_COUNT}))"
)
# A job that is cut off because its process is told to stop goes back too, but that is not the job's fault: not counted.
_HAND_BACK = "status = 'Queued', error = NULL, lease_expires_at = now(), claim_token = NULL"
# RetryLater: back in the queue, but not to be taken before the next of its pauses ($2) is over. No row when they are
# used up. How many were used is counted in the payload.
_RETRIES = "COALESCE((payload->>'retries')::int, 0)"
_RETRY_LATER = (
    "UPDATE \"_job_log\" SET status = 'Queued', error = $1, claim_token = NULL, "
    f"lease_expires_at = now() + make_interval(secs => ($2::float8[])[{_RETRIES} + 1]), "
    f"payload = jsonb_set(payload, '{{retries}}', to_jsonb({_RETRIES} + 1)) "
    f"WHERE id = $3 AND claim_token = $4 AND payload IS NOT NULL AND {_RETRIES} < cardinality($2::float8[]) "
    "RETURNING lease_expires_at"
)


class _EnqueuedTask(asyncio.Task):
    """The Task enqueue() returns when the job has to wait for a write to finish.

    A job enqueued from inside a write (a validate / before_save / after_save hook) only starts once that
    write ends, so awaiting it from inside the same write waits on itself. Awaiting it there raises at once
    instead of hanging. Awaiting it anywhere else (after_commit, another request) is normal.

    In an API function, outside any hook, the job is saved with the call's transaction and sent after it.
    There is nothing to wait for and nothing wrong with asking, so awaiting it there returns at once."""

    _arc_waiters: Any = None

    def __await__(self):
        waiters = self._arc_waiters
        if waiters is not None and not waiters.resolved and _postcommit_waiters.get() is waiters:
            if _directly_in_request(waiters):
                return iter(())
            raise RuntimeError(
                "awaited the Task from arc.relay.enqueue() inside the write that queued it — the job only "
                "starts once that write commits, so this would wait forever. Don't await it here (the job "
                "is still queued, and its failures are logged), or enqueue it from an after_commit hook."
            )
        return super().__await__()


def _directly_in_request(waiters: Any) -> bool:
    """In an API function itself, not in a hook of one of its writes."""
    scope = _request_scope.get()
    return scope is not None and scope.waiters is waiters and _write_frame.get() is None


# For a job queued with forget_args=True: once it has succeeded ($1 is how it ended), the row no longer holds what it
# was given.
_FORGET_ARGS = "payload = CASE WHEN $1::varchar = 'success' AND payload ? 'forget_args' THEN payload - 'args' - 'kwargs' ELSE payload END"


def _storable(payload: dict) -> bool:
    """Whether `payload` can be saved in the JSONB column. Asked before the row joins the caller's
    transaction, where a value Postgres refuses would fail the caller's own save."""
    try:
        return b"\\u0000" not in arc.codec.encode(payload)
    except Exception:  # noqa: BLE001 - whatever the encoder raises, the answer is no
        return False


def _durable_job_reference(fn: Any) -> tuple[str, str] | None:
    """(module_path, qualname) if `fn` can be reconstructed and re-called
    by a DIFFERENT process/task later — the same resolvability contract
    `lineup.check_resolvable()` enforces, duplicated here in small,
    deliberately, rather than imported: relay optionally depends on
    lineup, never the reverse (module docstring above), so relay cannot
    reach into lineup's implementation even for a helper this similar.

    Returns None instead of raising on anything unresolvable (a lambda, a
    closure, a reassigned name) — unlike lineup's version, this is not a
    hard requirement a caller opted into by installing lineup; it is an
    optional upgrade enqueue() below tries to give every caller for free.
    A caller whose fn doesn't qualify simply keeps today's exact behavior,
    unchanged and with no error — see enqueue()'s own docstring."""
    name = getattr(fn, "__name__", None)
    qualname = getattr(fn, "__qualname__", None)
    module_path = getattr(fn, "__module__", None)
    if name == "<lambda>" or not qualname or not module_path or "<locals>" in qualname:
        return None
    module = sys.modules.get(module_path)
    if module is None:
        try:
            module = importlib.import_module(module_path)
        except ImportError:
            return None
    resolved: Any = module
    try:
        for part in qualname.split("."):
            resolved = getattr(resolved, part)
    except AttributeError:
        return None
    if resolved is not fn:
        return None
    return module_path, qualname


def _json_safe(value: Any) -> bool:
    """Whether `value` survives a JSONB round trip unchanged in kind — the
    other half of durable eligibility alongside _durable_job_reference().
    A durable job's args/kwargs have to be reconstructable from a Postgres
    row by a process that never saw the original Python objects (including
    this SAME process, after a crash and restart) — a live object, a
    closure-captured connection, or anything else json.dumps can't handle
    can only ever have worked by being passed directly in memory, which is
    exactly what the non-durable fallback still does, unchanged."""
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return False
    return True


class BackgroundJobsMixin:
    # Set by RelayProvider.__init__ — see relay/__init__.py for the full
    # reasoning behind each of these.
    _kernel: Any
    _background_tasks: set[asyncio.Task]
    _job_tasks: set[asyncio.Task]
    _loading_plugin: str | None
    _worker_id: str
    _reap_task: asyncio.Task | None

    def _job_timeout_seconds(self) -> float | None:
        """`relay_job_timeout_seconds`, or None for no limit. An unusable value falls back to the
        default: the job runner must keep working whatever someone typed into settings."""
        try:
            value = float(self._kernel.settings.get(JOB_TIMEOUT_KEY))
        except (TypeError, ValueError, KeyError):
            value = float(DEFAULT_JOB_TIMEOUT_SECONDS)
        if value < 0:
            value = float(DEFAULT_JOB_TIMEOUT_SECONDS)
        return value or None

    async def _run_with_job_deadline(
        self, call: Callable[[], Awaitable[Any]], fn: Any = None
    ) -> Any:
        """Runs `call()` as one transaction (all of the job's writes, or none) under the job time limit: `fn`'s own `@arc.relay.task(timeout=...)` if it
        declared one, else `relay_job_timeout_seconds`. On expiry the job is cancelled (so every
        `async with arc.pgdb.acquire()` inside it gives its connection back) and TimeoutError is
        raised with a message that says why, for the _job_log row."""
        own = getattr(fn, _TASK_TIMEOUT_ATTR, None)
        if own is not None:
            limit, source = (own or None), "its task timeout="
        else:
            limit, source = self._job_timeout_seconds(), JOB_TIMEOUT_KEY
        if limit is None:
            return await self.run_in_transaction(call)
        deadline = asyncio.timeout(limit)
        try:
            async with deadline:
                return await self.run_in_transaction(call)
        except TimeoutError:
            if not deadline.expired():
                raise  # the job's own timeout, not ours
            raise TimeoutError(
                f"job ran longer than {source} ({limit:g}s) and was cancelled"
            ) from None

    def _track_task(self, task: asyncio.Task) -> asyncio.Task:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    def _track_job(self, task: asyncio.Task) -> asyncio.Task:
        self._job_tasks.add(task)
        task.add_done_callback(self._job_tasks.discard)
        return task

    async def wait_for_enqueued(self) -> None:
        """Waits until every job enqueued in this process has been handed over (without lineup: has run). A
        command calls it before it exits; a job cut off there would only start once a reaper found its row."""
        while self._job_tasks:
            await asyncio.wait(set(self._job_tasks))

    def _start_gated(self, coro: Awaitable[Any], waiters: Any) -> asyncio.Task:
        """Starts a job body that may wait on `waiters` (the enclosing write) before dispatching."""
        if waiters is None or waiters.resolved:
            return self._track_task(asyncio.create_task(coro))
        task = _EnqueuedTask(coro)
        task._arc_waiters = waiters
        return self._track_task(task)

    def _not_queued(self, name: str) -> asyncio.Task:
        """What enqueue() gives in a dry run: a Task with nothing to do."""
        self.log(f"job {name} was not queued: a GET or QUERY call is a dry run. Use POST to run it.", level="warning")

        async def nothing() -> None:
            return None

        return self._track_task(asyncio.create_task(nothing()))

    def _dispatch_module_allowed(self, module_path: str | None) -> bool:
        """Whether `module_path` names code this project is willing to
        import-and-call from a `_job_log` row's own payload.

        _run_claimed_job_log_row below reconstructs a job purely from that
        row — a JSONB column, not trusted source — so without this check
        anyone who can write a `_job_log` row gets arbitrary code execution
        in whichever process next reaps it (`("asyncio",
        "create_subprocess_shell", ["..."], {})` is awaitable, so even the
        `await target(...)` shape is no obstacle). That's the same hole
        lineup's own generic dispatch task closed for its Redis-delivered
        equivalent; this is deliberately the SAME rule, duplicated in small
        rather than imported, for the same reason _durable_job_reference
        above duplicates check_resolvable(): relay optionally depends on
        lineup, never the reverse (module docstring), so it can't reach
        into lineup's implementation even for a helper this identical.

        Bounds dispatch to code belonging to this project: a module whose
        root is an installed plugin's own package (flat layout: package
        name == plugin name, §3.7), or one of the synthetic module names
        relay/lineup's directory loaders register for api/hooks/tasks
        files. Checked at RUN time, where it matters — enqueue()'s own
        _durable_job_reference() is a convenience check, not a security
        boundary (nothing forces a row to have come from enqueue() at
        all)."""
        if not module_path:
            return False
        root = module_path.split(".")[0]
        if root.startswith("_arc_relay_") or root.startswith("_arc_lineup_"):
            return True
        caps = self._kernel.capabilities()
        return root in {cap.plugin for cap in caps.values()} or root in caps

    # ------------------------------------------------------------------ #
    # Durable-queue lifecycle — RelayProvider.open()/close() (relay/
    # __init__.py) start/stop this poller the same way pgdb/redix/lineup
    # start their own connections, via Gateway's ASGI lifespan calling both
    # automatically for any capability that has them. A CLI-only process
    # (not behind Gateway) never calls open(), so it never runs this loop —
    # fine, since reaping is a "something alive has to be polling" concern,
    # only meaningful for a long-running process in the first place.
    # ------------------------------------------------------------------ #
    async def _reap_loop(self) -> None:
        while True:
            await asyncio.sleep(_REAP_INTERVAL_SECONDS)
            try:
                await self._reap_stale_jobs()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - one bad pass must not kill the loop
                self.log(f"durable job reaper pass failed: {exc}", level="error")

    @staticmethod
    def _detach_request_scoped_state() -> None:
        """Call FIRST inside any coroutine handed to asyncio.create_task()
        from here — it severs the request-scoped ambient state the new task
        would otherwise silently inherit, while deliberately KEEPING the
        call context.

        asyncio.create_task() copies the current contextvar context into
        the new task. That is exactly what relay wants for hooks (a nested
        save correctly sees the enclosing write's connection), and exactly
        what it must NOT have for a background job, which outlives the
        request that spawned it:

          * `_active_conn` — the enclosing write's pooled connection. By
            the time the job runs, that connection has been RELEASED back
            to the pool and very likely handed to a different request. The
            job would either fail with a confusing "cannot use
            Connection.transaction() in a manually started transaction"
            (its work silently lost — only a log line, nothing raised to
            anyone) or, worse, issue queries on a connection another
            request is actively using.
          * `_dry_run` — a job is a run of its own. (A job queued in a dry run
            is not queued at all, see enqueue(); this is for what else is
            started from one.)
          * `_postcommit_queue` — the enclosing write's deferred hook list.
            A background job's own writes are their own outermost
            transaction and must flush their own hooks, not append to a
            queue nobody will ever flush.
          * `_postcommit_waiters` — the enclosing write's list of durable-
            enqueue futures (this file's own dispatch-deferral mechanism,
            see enqueue()). Same reasoning as `_postcommit_queue`: a job's
            own nested enqueue() call is its own outermost write and must
            dispatch immediately, not register a future against an outer
            scope that already resolved (or, worse, one that hasn't yet
            and never will from in here).
          * `_active_stream` — publish() from a detached job would push
            into a response stream that has already been sent and closed.
          * `_request` — the web request is over; arc.relay.request() is None
            in a job, wherever it runs.

        `_call_context` (request_id / user / roles) is deliberately NOT
        cleared: it is plain immutable data holding no connection and no
        lifetime, and carrying it is the whole point — it is what makes a
        job traceable back to the request and user that queued it.
        """
        _active_conn.set(None)
        _dry_run.set(False)
        _postcommit_queue.set(None)
        _postcommit_waiters.set(None)
        _request_scope.set(None)
        _write_frame.set(None)
        _active_stream.set(None)
        _request.set(None)

    def register_tasks(self, tasks_dir: str | Path) -> None:
        tasks_dir = Path(tasks_dir)
        if not tasks_dir.exists():
            return
        plugin = self._kernel.current_plugin() or "<direct>"
        for path in sorted(tasks_dir.glob("*.py")):
            self._loading_plugin = plugin
            try:
                module_name = f"_arc_relay_tasks_{plugin}_{path.stem}"
                spec = importlib.util.spec_from_file_location(module_name, path)
                module = importlib.util.module_from_spec(spec)
                sys.modules[module_name] = module
                spec.loader.exec_module(module)
            finally:
                self._loading_plugin = None

    def task(
        self, *, queue: str = "default", cron: str | None = None, timeout: float | None = None
    ) -> Callable[[Callable[..., Awaitable[Any]]], Any]:
        """`@arc.relay.task(queue="default")` — a durable, on-demand job
        when `lineup` is installed (real Redis-backed dispatch, docs/
        arc.MD §3.15); `@arc.relay.task(queue="default", cron="0 23 * * *")`
        additionally schedules it, dispatched by `arc lineup scheduler`
        at its real next occurrence, never at registration time.

        With no `lineup` installed, this degrades to returning `fn`
        completely unchanged — `arc.relay.enqueue(fn, ...)` already knows
        how to run a plain function in-process (exactly as it always has,
        docs/arc.MD §3.11), so the decorator itself never needs to wrap
        anything in that case. A `cron=` that can't actually be honored
        without a scheduler process running is surfaced once via
        `kernel.advise()` (the same "advise, don't fail" posture as every
        other optional-capability degradation in this project, §3.5)
        rather than silently doing nothing with no signal at all."""

        def decorator(fn: Callable[..., Awaitable[Any]]) -> Any:
            if self._kernel.has("lineup"):
                return self._kernel.get("lineup").task(queue=queue, cron=cron, timeout=timeout)(fn)
            if timeout is not None:
                if timeout < 0:
                    raise ValueError(
                        f"task '{fn.__name__}': timeout must be 0 or more seconds, got {timeout!r}"
                    )
                # Read back by _run_with_job_deadline when relay runs this function itself.
                setattr(fn, _TASK_TIMEOUT_ATTR, float(timeout))
            if cron is not None:
                plugin = self._loading_plugin or self._kernel.current_plugin() or "<direct>"
                self._kernel.advise(
                    f"relay: task '{plugin}.{fn.__name__}' declared cron={cron!r} but no "
                    f"'lineup' plugin is installed — it will never run automatically, only "
                    f"via a manual arc.relay.enqueue({fn.__name__}, ...) call."
                )
            return fn

        return decorator

    def declare_queue(self, queue: str) -> None:
        """Announces that this plugin sends work to `queue` via ad hoc
        `arc.relay.enqueue(fn, queue="...")` calls, so a worker process
        listens on it without an operator having to know to ask.

        Call it from `register()`. Needed because a worker only ever learns
        about the queues that exist after ITS OWN boot, and boot only
        creates a queue for a task pre-declared with `@arc.relay.task(
        queue=...)`. A queue reached solely through ad hoc `enqueue(fn,
        queue="mail")` calls — mail's own — never exists in a freshly
        booted worker, so nothing consumes it: jobs pile up in Redis and
        no error is ever raised. (That is exactly how outgoing email used to
        be silently dropped on any install that hadn't set `lineup_queues`.)

        With no `lineup` installed there is nothing to declare against —
        `enqueue()`'s in-process fallbacks have no named queues at all
        (`queue=` "has no meaning" there, per its own docstring) — so this
        is a no-op, which is also what keeps a plugin able to call it
        unconditionally without a hard dependency on lineup."""
        if self._kernel.has("lineup"):
            self._kernel.get("lineup").ensure_queue(queue)

    def in_write_transaction(self) -> bool:
        """True while the caller is inside a write that has not committed
        yet (a validate / before_save / after_save hook, or code a hook
        called). A job enqueued now is released only when that write ends,
        so waiting for the Task `enqueue()` returned would wait on yourself:
        helpers that wrap `enqueue()` use this to skip the wait. False in an
        API handler, a CLI, a job, and in `after_commit` / `on_rollback`
        hooks (the write is over by then, so a wait cannot deadlock)."""
        waiters = _postcommit_waiters.get()
        return waiters is not None and not waiters.resolved and not _directly_in_request(waiters)

    def enqueue(
        self, fn: Callable[..., Awaitable[Any]], *args: Any, queue: str = "default", forget_args: bool = False, **kwargs: Any
    ) -> asyncio.Task:
        """The one entry point for background work — declared ahead of
        time (`@arc.relay.task(...)`, a plugins/<plugin>/tasks/*.py file)
        or completely ad hoc (any plain function, called from literally
        anywhere: a whitelisted function, a hook, wherever). Docs/arc.MD
        §3.15 — this is deliberately the ONLY surface a business plugin
        should ever call for this; never `arc.lineup.*` directly.

        `forget_args=True` is for a job that is given something private, such as an email: once it has succeeded, what
        it was given is taken out of the job log. Until then it has to be there, or the job could not be run again.

        In a dry run (a GET) the job is checked as always, but not queued, and the log says so. The Task returned
        is then already done.

        Four paths, in order:
        1. `fn` is already a `@arc.relay.task(...)`-declared task
           (`arc.lineup.is_task(fn)`) — dispatched via its own `.kiq()`,
           on whatever queue it was declared with (`queue=` here is
           ignored in this path; the task's own declared queue wins).
        2. `lineup` is installed and `fn` is a plain, resolvable function
           (checked synchronously, immediately, via
           `arc.lineup.check_resolvable` — raises TypeError right here at
           the call site if `fn` is a lambda, a closure, or otherwise
           can't be re-imported by a worker process later) — dispatched
           via `arc.lineup.enqueue_by_path(fn, queue=queue, ...)`, no
           decorator or tasks/ file required at all.
        3. No `lineup`, but `fn` is "durable-eligible" — a genuine,
           resolvable module-level function (same resolvability contract
           as path 2's `check_resolvable`, checked here via
           `_durable_job_reference()` instead since relay cannot import
           lineup's own implementation) AND every arg/kwarg survives a
           JSON round trip (`_json_safe()`). Durable via a Postgres outbox,
           no Redis needed: `_dispatch_durable_fallback()` writes a
           `status="Queued"` `_job_log` row FIRST (module path, qualname,
           args, kwargs — everything needed to reconstruct and re-run the
           call from the row alone), then immediately self-claims and runs
           it in this process, same near-zero latency path 4 always had.
           If this process dies before finishing, the row sits claimed
           with a short lease; `_reap_loop` (started by `open()`, polling
           every `_REAP_INTERVAL_SECONDS`, independent of `lineup`
           entirely) reclaims and re-runs it later — possibly in a
           different process. This ONLY runs in a process that calls
           `open()` (behind Gateway, or anything else that opens relay
           explicitly) — a one-off CLI invocation never polls.
        4. Not durable-eligible (a lambda, a closure, or an argument that
           can't survive a JSON round trip — a live object, a connection,
           ...) — the original in-process `asyncio.create_task()`
           fallback, genuinely unchanged: lost on crash/restart, no retry,
           no persistence (`queue=` has no meaning here either).

        Paths 1-3 are all durable now, not just 1-2 — path 3 is the newer
        addition (a Postgres outbox, not Redis) and is what makes "no
        `lineup` installed" no longer synonymous with "not durable" the
        way it used to be; only path 4 (an ineligible `fn`) still is. The
        semantic difference that matters: for path 4, the returned Task
        completing means `fn` actually finished running, in THIS process.
        For paths 1-3, it means the job was successfully HANDED OFF
        (to Redis, or to the outbox row) — actual execution may happen
        later, possibly in a different process, and this Task's own
        success/failure says nothing about whether that later execution
        succeeds (there's no result backend wired up to report that back
        yet, docs/arc.MD §8). Either way this stays fire-and-forget from
        the caller's point of view.

        AMBIENT STATE (all four paths): the spawned task deliberately does
        NOT inherit the enclosing request's database connection, dry-run
        flag, deferred post-commit queue, or active stream — see
        _detach_request_scoped_state() for why each one is actively harmful
        to carry, and for the confirmed bug that used to result. It DOES
        inherit the CallContext (request_id / user / roles), which is plain
        immutable data and is what makes a queued job traceable back to the
        request and user that queued it.

        Path 3 and path 4 both capture it explicitly, once, at the call
        site (`call_ctx = self.context()`, before either branch runs) —
        not by relying on the contextvar copy `asyncio.create_task()` gives
        the new task for free — so the `_job_log` row stays correct even
        if the closure's own contextvar snapshot were ever changed
        independently. The durable `lineup` paths (1, 2) hand the job to
        another PROCESS entirely, where a contextvar cannot reach at all —
        so it travels as data instead: lineup stamps `context_labels()`
        onto the TaskIQ message it kicks, and the worker rebinds them via
        `use_context_labels()` around the job before running it. Every
        path's `_job_log` row records `request_id`/`triggered_by`, so the
        trail survives even after the process that queued the job is gone.

        SAVED WITH THE DATA: in an API function, a job, or a hook of any write, the
        `_job_log` row of paths 1-3 is inserted by that same transaction, just
        before it commits. The data and its job are saved together or not at
        all, whatever dies in between; and if the row cannot be saved, neither
        is the data. (Arguments that cannot be stored as JSON, and a dry run,
        keep the older order: the row is written right after the commit.) The
        rest of the dispatch follows the commit, as described next.

        DISPATCH TIMING when called from inside an API call or an active write:
        none of the durable paths above dispatch until the OUTERMOST
        transaction's real fate is known — committed or rolled back. Building the
        Redis message / durable row eagerly, before that, used to mean a
        rolled-back write could still leave a job queued for data that was
        never persisted (docs/"Missing Failure-Mode Audits", item 19). The
        returned Task always exists immediately (so `_track_task` still
        holds a strong reference from the moment this call returns), but
        its body waits on a future the enclosing write resolves the instant
        its transaction block exits — see ambient.py's _postcommit_waiters
        and transactions.py's _postcommit_scope. Called with no transaction
        to belong to (`arc console`, a script of your own), there is nothing to wait for and
        dispatch starts immediately, exactly as before. The same holds from a
        table's own `after_commit` / `on_rollback` hook: the write has ended
        by then, so a job enqueued there is dispatched at once — that is the
        way to run follow-up work once the data is durable.

        In an API function or a job, awaiting the returned Task returns at once: the job
        is recorded, and is sent when the function has returned. Do not wait
        there for the job's RESULT; it cannot start before the call ends.

        Do NOT `await` the returned Task from inside a write (before_save,
        after_save, validate ...): it only finishes once the write commits,
        and the write cannot commit while its own hook waits on it. Doing so
        raises RuntimeError at once (_EnqueuedTask) rather than hanging. Drop
        the Task there (the job is tracked and its failures are logged), and
        use `in_write_transaction()` in a helper that would otherwise wait for
        it (`arc.mail.send` does). asyncio.wait()/gather() on the Task do not
        go through that check, so they still must not be used there."""
        waiters = _postcommit_waiters.get()

        def _await_gate(row: dict | None = None) -> Any:
            # No write in progress, or the write has already ended (this call
            # came from its own after_commit / on_rollback hook): nothing to
            # wait for, dispatch now. A gate created after the write resolved
            # would never be woken, and the job would silently never run.
            if waiters is None or waiters.resolved:
                return None
            gate = self._new_gate(waiters)
            if row is not None and row["payload"] is not None and _storable(row["payload"]):
                gate.row = row  # saved by the transaction itself, see _store_queued_jobs()
            return gate

        if self._kernel.has("lineup"):
            lineup = self._kernel.get("lineup")
            # Raises TypeError here, synchronously, before any Task exists, if `fn` can't be found again by
            # a worker process.
            job = lineup.prepare_job(fn, args, kwargs, queue=queue, forget_args=forget_args)
            if _dry_run.get():
                return self._not_queued(job.row["task_name"])
            gate = _await_gate(job.row)

            async def _handoff() -> Any:
                if gate is not None and not await gate:
                    return None
                # Only pushes a message to Redis — but it still must not
                # run holding the enclosing write's DB connection. Same
                # detachment as the fallback below.
                self._detach_request_scoped_state()
                return await lineup.dispatch_job(job, stored=gate is not None and gate.stored is not None)

            # _track_task: most callers drop the returned Task — without a
            # strong reference here it could be GC-cancelled mid-handoff.
            task = self._track_job(self._start_gated(_handoff(), waiters if gate is not None else None))

            def _on_enqueue_done(t: asyncio.Task) -> None:
                if t.cancelled():
                    return
                exc = t.exception()
                if exc is not None:
                    self.log(f"lineup enqueue for task {fn.__name__} failed: {exc}", level="error")

            task.add_done_callback(_on_enqueue_done)
            return task

        if inspect.isfunction(fn) and fn.__name__ != "<lambda>" and not inspect.iscoroutinefunction(inspect.unwrap(fn)):
            # as lineup refuses it: it would run, and then be recorded as failed
            raise TypeError(f"'{fn.__module__}.{fn.__qualname__}' can't be a job: write it as `async def`.")
        if _dry_run.get():
            return self._not_queued(getattr(fn, "__qualname__", None) or repr(fn))

        # Captured HERE, in the caller's own context, not inside the task —
        # _detach_request_scoped_state() deliberately leaves _call_context
        # alone, so reading it inside would work too, but capturing it at
        # the call site keeps the log row correct even if that ever changes.
        call_ctx = self.context()
        actor = self.actor()
        durable_ref = _durable_job_reference(fn)
        durable_eligible = (
            durable_ref is not None and _json_safe(list(args)) and _json_safe(kwargs)
        )

        if durable_eligible:
            module_path, qualname = durable_ref
            payload = {
                "module": module_path,
                "qualname": qualname,
                "args": list(args),
                "kwargs": kwargs,
                "context": self._caller_labels(),  # for a re-run after a crash, see _reap_stale_jobs()
            }
            if forget_args:
                payload["forget_args"] = True
            row = {
                "task_name": f"{module_path}.{qualname}",
                "queue": queue,
                "executor": "relay",
                "job_type": "Task",
                "queued_by": module_path.split(".")[0] or None,
                "status": "Queued",
                "payload": payload,
                "request_id": call_ctx.request_id,
                "triggered_by": actor,
            }
            gate = _await_gate(row)

            async def _run_durable() -> Any:
                if gate is not None and not await gate:
                    return None
                self._detach_request_scoped_state()
                return await self._dispatch_durable_fallback(
                    fn, args, kwargs, row=row, stored=gate.stored if gate is not None else None
                )

            task = self._track_job(self._start_gated(_run_durable(), waiters if gate is not None else None))

            def _on_durable_done(t: asyncio.Task) -> None:
                if t.cancelled():
                    return
                exc = t.exception()
                if exc is not None:
                    self.log(f"enqueued task {fn.__name__} failed: {exc}", level="error")

            task.add_done_callback(_on_durable_done)
            return task

        # Not durable-eligible (a lambda, a closure, or an argument that
        # can't survive a JSONB round trip) — today's original in-process
        # fallback, completely unchanged: lost on crash/restart, no retry,
        # no persistence. `queue=` has no meaning here, there's no queue
        # concept without a durable record or lineup.
        started_at = arc.tz.utcnow()

        async def _run_and_log() -> Any:
            # FIRST statement in the task: drop the enclosing request's
            # connection/dry-run/post-commit/stream state, keep the call
            # context. See _detach_request_scoped_state()'s docstring.
            self._detach_request_scoped_state()
            status, error = "success", None
            try:
                return await self._run_with_job_deadline(lambda: fn(*args, **kwargs), fn)
            except asyncio.CancelledError:
                status, error = "cancelled", "job was cancelled (process shutdown)"
                raise
            except Exception as exc:
                status, error = "failed", f"{type(exc).__name__}: {exc}"
                raise
            finally:
                # Best-effort — a DB hiccup writing the log row must never
                # mask or replace the real task's own outcome above.
                finished_at = arc.tz.utcnow()
                try:
                    await arc.pgdb.insert(
                        "_job_log",
                        {
                            "task_name": getattr(fn, "__qualname__", None)
                            or getattr(fn, "__name__", None)
                            or repr(fn),
                            "queue": queue,
                            "executor": "relay",
                            "job_type": "Task",  # the in-process fallback has no scheduling concept at all
                            "queued_by": (getattr(fn, "__module__", "") or "").split(".")[0]
                            or None,
                            "status": status,
                            "error": error,
                            "started_at": started_at,
                            "finished_at": finished_at,
                            "duration_ms": int((finished_at - started_at).total_seconds() * 1000),
                            # Which request queued this, and as whom — the
                            # whole point of carrying the CallContext across
                            # the task boundary. Both NULL for a job with no
                            # originating request (a CLI run, a test).
                            "request_id": call_ctx.request_id,
                            "triggered_by": actor,
                        },
                    )
                except Exception as log_exc:
                    self.log(
                        f"failed to write _job_log row for {fn.__name__}: {log_exc}", level="error"
                    )

        task = self._track_job(self._track_task(asyncio.create_task(_run_and_log())))

        def _on_done(t: asyncio.Task) -> None:
            if t.cancelled():
                return
            exc = t.exception()
            if exc is not None:
                self.log(f"enqueued task {fn.__name__} failed: {exc}", level="error")

        task.add_done_callback(_on_done)
        return task

    # ------------------------------------------------------------------ #
    # Durable dispatch for the no-lineup fallback — see enqueue()'s own
    # docstring for the eligibility rule and the DISPATCH TIMING section.
    # ------------------------------------------------------------------ #
    async def _dispatch_durable_fallback(
        self,
        fn: Callable[..., Awaitable[Any]],
        args: tuple,
        kwargs: dict,
        *,
        row: dict,
        stored: dict | None = None,
    ) -> Any:
        """Writes the Queued+payload row first (unless the transaction the job
        was queued in already did: `stored`) — durable, reconstructable
        by ANY process from the row alone, not just this one — then
        immediately self-claims and runs it in THIS process, for the same
        near-zero latency the plain fallback always had. If this process
        dies before finishing, the row is left claimed with a lease that
        expires; _reap_stale_jobs() (this process's own poller, or any
        other process's, since claiming uses SKIP LOCKED) picks it back up
        later — the crash-recovery half of what used to be a pure
        fire-and-forget `asyncio.create_task()` with nothing behind it.

        If the DB itself is unreachable right now, durability just isn't
        available this instant — runs `fn` directly instead of losing the
        job outright over a failed logging-table write, the same
        "best-effort, must never mask the real outcome" posture the
        original _run_and_log() finally-block already used for logging."""
        try:
            # pgdb.insert() strips "id" as a system column and lets
            # Postgres default-generate it — so the row's real id comes
            # back from the INSERT's own RETURNING *, not from anything
            # chosen up front.
            inserted = stored or await arc.pgdb.insert(
                "_job_log", {**row, "queued_at": arc.tz.utcnow()}
            )
        except Exception as exc:  # noqa: BLE001 - a logging-table outage must not lose the job
            self.log(
                f"failed to write durable _job_log row for {fn.__name__}: {exc} — "
                f"running in-process without a durable record instead",
                level="error",
            )
            return await self._run_with_job_deadline(lambda: fn(*args, **kwargs), fn)

        claimed = await self._claim_job_log_row(inserted["id"])
        if claimed is None:
            # A reaper pass (this process's own, or another's) already
            # claimed it in the narrow window since our own INSERT
            # committed — nothing left to do, whoever claimed it runs it.
            return None
        return await self._run_claimed_job_log_row(claimed)

    async def _claim_job_log_row(self, row_id: str) -> Any | None:
        """Conditionally claims one specific row by id — used right after
        this process's own INSERT, where it's virtually always uncontested.
        `WHERE status='Queued'` makes a lost race a no-op, not a stolen
        claim: if a reaper pass already got there first, this simply
        updates zero rows and returns None.

        Stamps a fresh `claim_token` (a random uuid, not a business
        value) alongside the lease — see _run_claimed_job_log_row's own
        docstring for what it fences against."""
        started_at = arc.tz.utcnow()
        lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS, base=started_at)
        claim_token = uuid.uuid4().hex
        async with arc.pgdb.acquire() as conn:
            return await conn.fetchrow(
                'UPDATE "_job_log" SET status=$1, claimed_by=$2, lease_expires_at=$3, '
                'started_at=$4, claim_token=$5 WHERE id=$6 AND status=$7 RETURNING *',
                "Running",
                self._worker_id,
                lease_until,
                started_at,
                claim_token,
                row_id,
                "Queued",
            )

    async def _heartbeat_job_lease(self, row_id: Any, claim_token: str) -> None:
        """Runs for as long as _run_claimed_job_log_row is actually
        executing the job's own target(...) coroutine — renews
        lease_expires_at every _LEASE_RENEW_INTERVAL_SECONDS so a job that
        merely runs long never looks abandoned to _reap_stale_jobs. Same
        shape as redix._RenewingLock._renew_loop (sleep, try renew, stop
        quietly if it's no longer ours), duplicated here in small rather
        than shared — relay optionally depends on redix, never requires
        it, and this heartbeat has to work identically with or without
        redix installed at all.

        Every UPDATE (this one, and the final status write in
        _run_claimed_job_log_row's own finally block) is conditioned on
        `claim_token` matching, not just `id` — if a heartbeat write ever
        affects zero rows, another poller has already reclaimed this row
        (this process was gone long enough for its lease to lapse before
        this renewal reached the database), and continuing to "renew" a
        claim that's no longer ours would just fight the new claimant for
        the same row. Stops, rather than trying to reacquire — the row
        belongs to whoever holds the current token now."""
        try:
            while True:
                await asyncio.sleep(_LEASE_RENEW_INTERVAL_SECONDS)
                lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS)
                try:
                    async with arc.pgdb.acquire() as conn:
                        renewed = await conn.fetchval(
                            'UPDATE "_job_log" SET lease_expires_at=$1 '
                            "WHERE id=$2 AND claim_token=$3 RETURNING id",
                            lease_until,
                            row_id,
                            claim_token,
                        )
                except Exception as exc:  # noqa: BLE001 - a missed renewal isn't fatal on its own
                    self.log(
                        f"lease heartbeat for job {row_id} failed to write ({exc}) — "
                        f"will retry next interval",
                        level="warning",
                    )
                    continue
                if renewed is None:
                    self.log(
                        f"lease heartbeat for job {row_id}: claim token no longer matches — "
                        f"another poller has already reclaimed it; stopping renewal",
                        level="warning",
                    )
                    return
        except asyncio.CancelledError:
            pass

    async def _run_claimed_job_log_row(self, row: Any) -> Any:
        """Reconstructs and runs a job purely from an already-claimed
        `_job_log` row's own payload — shared by the immediate self-claim
        path above and _reap_stale_jobs() below, which is the entire point:
        a row claimed by a poller on a DIFFERENT process, hours after the
        process that enqueued it is gone, runs through the exact same code
        path as the common case, with no special-casing for "this is a
        recovery, not the first attempt." Re-raises on failure (after
        recording it on the row) so a direct caller's own done-callback
        still logs it — _reap_stale_jobs() catches around each call for
        exactly that reason, so one bad job doesn't stop the reap pass.

        Runs a background lease heartbeat (_heartbeat_job_lease) for the
        duration of the job — see its own docstring — and writes the
        FINAL status only if `claim_token` still matches this claim.
        Without that guard, a genuinely-abandoned execution (the rare case
        the heartbeat itself couldn't save — a real crash, a hung event
        loop) that somehow still limped to completion afterward could
        silently overwrite whatever the NEW claimant already recorded —
        marking a job "success" here after someone else already reran and
        recorded "failed" (or vice versa) would be a duplicated, out-of-
        order side effect on the bookkeeping itself, exactly the class of
        bug idempotency is meant to close. This can't stop target(...)
        itself from having run twice — relay has no visibility into what
        a caller's own job actually does — but it does guarantee this
        row's own status/error/duration reflect whichever execution
        legitimately holds the claim, never a stale one clobbering a
        fresher one."""
        payload = row["payload"] or {}
        module_path, qualname = payload.get("module"), payload.get("qualname")
        args, kwargs = payload.get("args") or [], payload.get("kwargs") or {}
        row_id = row["id"]
        claim_token = row["claim_token"]
        started_at = row["started_at"] or arc.tz.utcnow()
        heartbeat = self._track_task(
            asyncio.create_task(self._heartbeat_job_lease(row_id, claim_token))
        )
        result, ended_by = None, None
        try:
            if not self._dispatch_module_allowed(module_path):
                raise PermissionError(
                    f"refusing to run '{module_path}.{qualname}' from _job_log row "
                    f"{row_id} — its root module is not an installed ARC plugin "
                    f"package (or a relay/lineup-loaded module)."
                )
            module = importlib.import_module(module_path)
            target: Any = module
            for part in qualname.split("."):
                target = getattr(target, part)
            result = await self._run_with_job_deadline(lambda: target(*args, **kwargs), target)
        except BaseException as exc:  # noqa: BLE001 - raised again below, once the row says how it ended
            ended_by = exc
        heartbeat.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat
        try:
            if await self._record_job_end(row_id, claim_token, started_at, ended_by):
                return None  # it runs again later; nothing has failed yet
        except Exception as log_exc:  # noqa: BLE001 - the log must never hide how the job itself ended
            self.log(f"failed to write finished _job_log row for {qualname}: {log_exc}", level="error")
        if ended_by is not None:
            raise ended_by
        return result

    async def _record_job_end(
        self, row_id: Any, claim_token: str, started_at: Any, ended_by: BaseException | None
    ) -> bool:
        """Writes to the job's row how this run of it ended. True when the job asked to run again later and will."""
        async with arc.pgdb.acquire() as conn:
            if isinstance(ended_by, RetryLater):
                again_at = await conn.fetchval(_RETRY_LATER, str(ended_by), list(ended_by.retry_after), row_id, claim_token)
                if again_at is not None:
                    self.log(f"job {row_id} runs again at {again_at:%H:%M:%S} UTC: {ended_by}", level="warning")
                    return True
            if isinstance(ended_by, asyncio.CancelledError) and self._closing:
                # This process is stopping: another one runs the job, or this one once it is back.
                updated = await conn.fetchval(
                    f'UPDATE "_job_log" SET {_HAND_BACK} WHERE id = $1 AND claim_token = $2 RETURNING id', row_id, claim_token
                )
            else:
                status, error = "success", None
                if isinstance(ended_by, asyncio.CancelledError):
                    status, error = "cancelled", "job was cancelled"
                elif ended_by is not None:
                    status, error = "failed", f"{type(ended_by).__name__}: {ended_by}"
                finished_at = arc.tz.utcnow()
                updated = await conn.fetchval(
                    'UPDATE "_job_log" SET status=$1, error=$2, finished_at=$3, '
                    f"duration_ms=$4, {_FORGET_ARGS} WHERE id=$5 AND claim_token=$6 RETURNING id",
                    status,
                    error,
                    finished_at,
                    int((finished_at - started_at).total_seconds() * 1000),
                    row_id,
                    claim_token,
                )
        if updated is None:
            self.log(
                f"job {row_id} ended but its claim was already taken over by "
                f"another poller — not overwriting that poller's own result",
                level="warning",
            )
        return False

    async def _reap_stale_jobs(self, limit: int | None = None) -> int:
        """Claims relay-fallback jobs (`executor='relay'`) abandoned by a
        dead process — either stuck 'Queued' because the enqueuing process
        crashed before its own self-claim ever ran, waiting there after a
        RetryLater pause or a shutdown that cut it off, or stuck 'Running'
        because the process running it crashed mid-job (that one is put back
        first, or given up after _MAX_CUT_OFF times; a heartbeat means
        "still Running" no longer ALSO means "merely slow" — see
        _heartbeat_job_lease's own docstring; a lapsed lease past this
        point really does mean nobody is renewing it). `FOR UPDATE SKIP
        LOCKED` means any number of processes can run this concurrently
        with zero coordination: each claims a disjoint set of rows, the
        same pattern psqldb_migrate.migration_lock's own polling already
        establishes elsewhere in this codebase, applied here to individual
        rows instead of one global lock.

        Only ever touches this relay's own durable jobs: `executor='relay'`
        excludes lineup-owned rows (lineup runs its own equivalent reaper —
        see lineup/__init__.py's _reap_and_run_stale), and `payload IS NOT
        NULL` excludes every row this table already had before durability
        existed (a Scheduler-fired job, or a call enqueue() judged
        ineligible) — there is nothing to reconstruct or run for either.

        One fresh `claim_token` for the WHOLE batch this pass claims, not
        one per row — uuid4() is already globally unique per call, and
        fencing only needs "is this specific claim-instance still active
        for this row," which a shared per-pass token still guarantees
        against any FUTURE reclaim (which always gets its own fresh
        token); generating N tokens for N rows would guard nothing extra.

        Dispatches every claimed row concurrently (asyncio.gather), not
        serially — a serial await here previously meant row N's own lease
        clock (already ticking since ITS claim UPDATE above) burned down
        while rows 1..N-1 ran first, shrinking its real runway before its
        own heartbeat could even start."""
        if limit is None:
            pool_size = getattr(getattr(arc, "pgdb", None), "max_size", None)
            # The pass waits for every job it takes, and each may hold a connection: a batch as
            # big as the pool would leave a web server none for its requests.
            limit = max(1, min(10, pool_size // 4)) if pool_size else 10
        started_at = arc.tz.utcnow()
        lease_until = arc.tz.add(seconds=_JOB_LEASE_SECONDS, base=started_at)
        claim_token = uuid.uuid4().hex
        async with arc.pgdb.acquire() as conn:
            given_up = await conn.fetch(
                f'WITH ended AS (UPDATE "_job_log" SET {_PUT_BACK} WHERE id IN (SELECT id FROM "_job_log" '
                "WHERE executor = 'relay' AND payload IS NOT NULL AND status = 'Running' "
                "AND (lease_expires_at IS NULL OR lease_expires_at < now()) FOR UPDATE SKIP LOCKED) "
                "RETURNING id, task_name, status) SELECT * FROM ended WHERE status = 'failed'",
                GIVEN_UP,
            )
            claimed = await conn.fetch(
                'UPDATE "_job_log" SET status=$1, claimed_by=$2, lease_expires_at=$3, '
                "started_at=$4, claim_token=$5, error=NULL "
                "WHERE id IN ("
                '  SELECT id FROM "_job_log" '
                "  WHERE executor=$6 AND payload IS NOT NULL "
                "    AND status = 'Queued' "
                "    AND (lease_expires_at IS NULL OR lease_expires_at < now()) "
                "  ORDER BY queued_at NULLS FIRST "
                "  LIMIT $7 "
                "  FOR UPDATE SKIP LOCKED"
                ") RETURNING *",
                "Running",
                self._worker_id,
                lease_until,
                started_at,
                claim_token,
                "relay",
                limit,
            )

        for row in given_up:
            self.log(f"job {row['id']} ({row['task_name']}) failed: {GIVEN_UP}", level="error")

        async def _run_and_log(row: Any) -> None:
            # Re-run as whoever queued it: what the job writes is recorded as that person (or CLI user), not as
            # nobody. Each row runs in its own task, so this binding stays with that one job.
            payload = row["payload"] or {}
            if payload.get("context"):
                _call_context.set(self._context_from_labels(payload["context"]))
            else:  # queued by nobody known, or before jobs kept their caller: a name to record, no roles
                actor = row["triggered_by"] or f"job:{payload.get('module')}.{payload.get('qualname')}"
                _call_context.set(CallContext(request_id=row["request_id"], actor=actor))
            _request.set(None)
            try:
                await self._run_claimed_job_log_row(row)
            except Exception as exc:  # noqa: BLE001 - already recorded on the row; keep reaping
                self.log(f"reaped job {row['id']} failed: {exc}", level="error")

        # return_exceptions: when the pass is cancelled, it ends only once every job has recorded that
        await asyncio.gather(*(_run_and_log(row) for row in claimed), return_exceptions=True)
        return len(claimed)
