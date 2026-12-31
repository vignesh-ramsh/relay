"""
relay — ARC application runtime (Architecture §2/§3.4).

Exports `arc.relay`: hook-wrapped CRUD over whatever tables `pgdb` has
already declared (schemas/patches, §3.9) — Relay never redeclares the data
model, it only attaches behavior to one pgdb already owns. Single-row +
batch writes (save/save_many/delete/delete_many), the full hook taxonomy,
cache/lock/queue, whitelisting with full role-intersection RBAC (§3.11/
§3.13), and the bounded Query Engine (get/list/count/aggregate/sql — see
relay.query) are all built; streaming remains a separate, later increment
— see docs/arc.MD §7 for the build order this follows.

Two things worth knowing before reading the CRUD section below:

  * Session-bound hook transactions. A hook's own nested arc.relay.* calls
    (read or write) share the enclosing operation's connection/transaction
    by default — a targeted, minimal build-out of the "scoped lifecycle"
    idea docs/arc.MD §8 names as arc.di's deferred purpose. `new_transaction=True`
    on any read/write method opts a call OUT of that sharing, for work that
    should proceed (or fail) independently of the operation it was called
    from. See _active_conn / _connection() / _write_transaction() below.
  * doc / doc.old. Every hook's HookContext carries `ctx.doc` — the current
    row as a Doc (attribute AND dict-style access: doc.salary or
    doc["salary"]), and `ctx.doc.old` — a nested, read-only Doc of the
    pre-write row (None on insert). Any field this write doesn't touch
    reads identically from doc.X and doc.old.X (falls through to the same
    old-row value either way). ctx.old/ctx.payload/ctx.new stay exactly as
    they were — doc is an additional, friendlier layer over the same data,
    not a replacement.

requires=["pgdb"]: the only hard dependency — a Resource with nothing to
store isn't a Resource. optional_requires=["authn", "redix", "gateway"]:
all three are used by LATER increments (RBAC, cache/lock/queue, whitelisted
routes) and are harmless to declare now even though this cut doesn't touch
any of them yet.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from pathlib import Path
from typing import Any

import arc  # safe at module level — same pattern gateway/request.py already uses;
from arc.settings import process_actor

# arc.codec is stateless and needs no active kernel to be imported
from . import _maintenance, query
from ._maintenance import DEFAULT_RETENTION_DAYS as _JOB_LOG_RETENTION_DEFAULT_DAYS
from .ambient import (
    _CTX_LABEL_ACTOR,
    _CTX_LABEL_CLI,
    _CTX_LABEL_FULLNAME,
    _CTX_LABEL_PREFIX,
    _CTX_LABEL_REQUEST_ID,
    _CTX_LABEL_ROLES,
    _CTX_LABEL_USER,
    _CTX_LABEL_USERNAME,
    _call_context,
    _request,
)
from .ambient import _MAX_WRITE_DEPTH as _MAX_WRITE_DEPTH
from .ambient import _active_conn as _active_conn
from .ambient import _active_stream as _active_stream
from .ambient import _dry_run as _dry_run
from .ambient import _postcommit_queue as _postcommit_queue
from .ambient import _postcommit_waiters as _postcommit_waiters
from .ambient import _skip_hook_events as _skip_hook_events
from .ambient import _write_depth as _write_depth
from .background_jobs import BackgroundJobsMixin
from .cache_lock import _LOCAL_CACHE_MAX_ENTRIES as _LOCAL_CACHE_MAX_ENTRIES
from .cache_lock import CacheLockMixin
from .crud import CrudMixin
from .crud import _resolve_skip_events as _resolve_skip_events
from .hooks import HooksMixin
from .reads import _UNSET_LIMIT as _UNSET_LIMIT
from .reads import (
    DEFAULT_LIST_LIMIT,
    MAX_LIST_LIMIT,
    RELAY_LIST_DEFAULT_LIMIT_KEY,
    RELAY_LIST_MAX_LIMIT_KEY,
    ReadsMixin,
)
from .resolvers import FieldResolver as FieldResolver
from .shapes import _ANY_ROLE
from .shapes import _EMPTY_CALL_CONTEXT as _EMPTY_CALL_CONTEXT
from .shapes import POSTCOMMIT_EVENTS as POSTCOMMIT_EVENTS
from .shapes import PRECOMMIT_EVENTS as PRECOMMIT_EVENTS
from .shapes import (
    CallContext,
    Doc,
    HookContext,
    HookFn,
    RelayError,
    RetryLater,
    RequestInfo,
    WhitelistedFunction,
)
from .shapes import HookEvent as HookEvent
from .shapes import RelayStream as RelayStream
from .shapes import _delete_doc as _delete_doc
from .shapes import _DryRunRollback as _DryRunRollback
from .shapes import _old_doc as _old_doc
from .shapes import _postwrite_doc as _postwrite_doc
from .shapes import _precommit_doc as _precommit_doc
from .transactions import DEFAULT_LOCK_TIMEOUT, RELAY_LOCK_TIMEOUT_KEY, TransactionsMixin
from .whitelisting import ALL_METHODS as ALL_METHODS
from .whitelisting import WhitelistingMixin

CAPABILITY = "relay"

# Everything that used to live at module level here — RelayError, Doc,
# HookContext/HookFn, WhitelistedFunction, RelayStream, CallContext,
# _DryRunRollback (relay/shapes.py); every ContextVar plus _MAX_WRITE_DEPTH
# and the _CTX_LABEL_* wire-format constants (relay/ambient.py);
# RELAY_LIST_*_KEY/DEFAULT_LIST_LIMIT/MAX_LIST_LIMIT/_UNSET_LIMIT
# (relay/reads.py); _LOCAL_CACHE_MAX_ENTRIES (relay/cache_lock.py);
# _resolve_skip_events (relay/crud.py); ALL_METHODS plus the whitelisted-
# function coercion helpers (relay/whitelisting.py) — now live in their
# own per-concern files (imported above) and are re-exported here
# unchanged, so `arc.relay.X` and direct `relay_module.X` access both keep
# working exactly as before the split.

_logger = logging.getLogger("relay")
# "success" isn't a real stdlib logging level — mapped to INFO for dispatch,
# but preserved as-is in the JSON output (arc.log.JsonFormatter reads
# record.relay_level when present) so a caller's own info/success/warning/
# error vocabulary survives into structured logs, not just console text.
_LOG_LEVELS = {
    "info": logging.INFO,
    "success": logging.INFO,
    "warning": logging.WARNING,
    "error": logging.ERROR,
}


# How long close() waits for the jobs this process runs. `arc run` kills a web server 10 s after telling it to stop.
_STOP_GRACE_SECONDS = 5.0


class RelayProvider(
    CacheLockMixin,
    BackgroundJobsMixin,
    TransactionsMixin,
    HooksMixin,
    ReadsMixin,
    CrudMixin,
    WhitelistingMixin,
):
    # Exposed on the instance (not just the module) so callers can do
    # `except arc.relay.RelayError:` — catching it via `from relay import
    # RelayError` would mean a business plugin importing Relay's own
    # implementation module directly, exactly what "single import" (§3.2)
    # rules out. Same reasoning for HookContext/Doc, for type-hinting a
    # hook's `ctx`/`ctx.doc` without that import either.
    RelayError = RelayError
    # The same for a job: `raise arc.relay.RetryLater(...)`.
    RetryLater = RetryLater
    HookContext = HookContext
    WhitelistedFunction = WhitelistedFunction
    Doc = Doc
    CallContext = CallContext
    QueryError = (
        query.QueryError
    )  # get/list/count/aggregate/save's "bad filter/field/operator" error — see relay.query

    def __init__(
        self,
        kernel: Any,
        *,
        list_default_limit: int = DEFAULT_LIST_LIMIT,
        list_max_limit: int = MAX_LIST_LIMIT,
        lock_timeout: float = DEFAULT_LOCK_TIMEOUT,
    ) -> None:
        self._kernel = kernel
        self._psqldb = kernel.get("pgdb")
        self._redix = kernel.get("redix") if kernel.has("redix") else None
        self._list_default_limit = list_default_limit
        self._list_max_limit = list_max_limit
        # How long save(lock=True) waits for a row someone else holds, when the
        # caller gives no lock_timeout (setting relay_lock_timeout_seconds).
        self._lock_timeout = lock_timeout
        self._hooks: dict[tuple[str, str], list[HookFn]] = {}
        # (table, event, fn, plugin) in registration order: what `hooks()` reports. `_hooks` stays the dispatch
        # table; this only remembers which plugin each hook came from.
        self._hook_origins: list[tuple[str, str, HookFn, str]] = []
        self._whitelisted: dict[str, WhitelistedFunction] = {}
        # only set while register_hooks()/register_api() is importing one
        # file — lets the decorators below know which table/plugin they're
        # attaching to without the file itself having to say so.
        self._loading_table: str | None = None
        self._loading_plugin: str | None = None
        # Fallback cache/lock state, used only when redix isn't installed —
        # see cache_get/set/lock below for what's actually weaker about it.
        # _local_cache maps key -> (value, monotonic-expiry-or-None): expiry
        # is checked on read rather than via a detached asyncio timer task
        # (which asyncio only weak-references — it could be GC-cancelled and
        # silently never expire the key). _local_locks holds a refcount per
        # name so an entry is dropped the moment the last holder/waiter
        # leaves — the earlier grow-forever dict leaked one permanent Lock
        # per distinct save() match_on value.
        self._local_cache: dict[str, tuple[Any, float | None]] = {}
        self._local_locks: dict[str, tuple[asyncio.Lock, int]] = {}
        # Strong references to fire-and-forget tasks (enqueue's handoff/
        # fallback runners) — asyncio holds only a WEAK reference to a task,
        # so one nothing else references can be garbage-collected mid-flight
        # and silently cancelled. Same fix authn already carries (§3.13).
        self._background_tasks: set[asyncio.Task] = set()
        self._job_tasks: set[asyncio.Task] = set()  # those of enqueue(): see wait_for_enqueued()
        # Durable-queue identity + poller (background_jobs.py's
        # _dispatch_durable_fallback/_reap_stale_jobs) — `_worker_id` is
        # this PROCESS's claim identity (`_job_log.claimed_by`), distinct
        # per RelayProvider instance so two test fixtures or two real
        # processes never look like the same claimant. `_reap_task` is
        # started/stopped by open()/close() below.
        self._worker_id = f"relay-{uuid.uuid4().hex[:12]}"
        self._reap_task: asyncio.Task | None = None
        self._closing = False  # a job cancelled now was cut off by the shutdown, not by whoever queued it
        self._is_service = False  # see run_as_service()

    # Hook registration/dispatch (register_hooks, add_hook, _decorator_for,
    # the 7 event properties, _has_hooks, _run_hooks, _run_hooks_resolved)
    # now live in relay/hooks.py's HooksMixin — RelayProvider inherits from
    # it, see the class declaration below.

    def context(self) -> CallContext:
        """Who is asking — `user`, `username`, `fullname`, `roles`, `has_role(name)`, `request_id`, `is_cli` —
        readable from anywhere downstream of a request: a helper, a hook, a nested save, a job it queued. Always
        a real CallContext, never None; see its docstring for what each kind of caller looks like.

        An `arc ...` command is `cli:<os user>@<host>` with every role. That needs all of: nothing bound a
        context, the process was started by the `arc` CLI, and it is not a long-running service (run_as_service).
        Anything else with nobody behind it has no user and no roles."""
        ctx = _call_context.get()
        if ctx is not _EMPTY_CALL_CONTEXT or self._is_service:
            return ctx
        who = process_actor()
        return ctx if who is None else CallContext(user=who, roles=(_ANY_ROLE,), is_cli=True)

    def request(self) -> RequestInfo | None:
        """The web request being answered — `method`, `client_ip`, `auth_mode`, `header.get(name)` — readable from
        anywhere downstream of it. None in a background job, an `arc ...` command, a script or a test."""
        return _request.get()

    def run_as_service(self) -> None:
        """Called once by a long-running process that is started through the `arc` CLI but runs other people's
        work (a `lineup` worker or scheduler): from here on, work with nobody named behind it has no roles,
        instead of counting as a command typed by whoever started the process."""
        self._is_service = True

    def actor(self) -> str | None:
        """Who to record as created_by / updated_by for a write made right now. save()/delete() and their
        bulk forms always use this; there is no way to pass a different one. Code that writes those
        columns with raw SQL should use it too. In order: the signed-in user's username
        (their e-mail for an account that has none yet); the context's own
        actor (`cron:<task>`, `job:<task>`, or the CLI user a job was queued by); `guest` for a web
        request with nobody signed in; whoever this process runs for (`cli:<os user>@<host>` under the
        `arc` CLI). None only when nothing at all is known (a bare script or a test)."""
        ctx = _call_context.get()
        if ctx.username or ctx.user:
            return ctx.username or ctx.user
        if ctx.actor:
            return ctx.actor
        if ctx.request_id is not None:
            return "guest"
        return process_actor()

    def context_labels(self) -> dict[str, str]:
        """Encode the CURRENT CallContext as flat string labels, for a
        durable queue that has to carry it to another PROCESS (see
        lineup's enqueue paths, which stamp these onto the TaskIQ message).

        Relay owns both halves of this wire format — this and
        use_context_labels() below — precisely so `lineup` never has to
        know what a CallContext is. It moves an opaque dict of strings and
        hands it back; if relay's own context ever grows a field, only
        these two methods change, and lineup needs no edit at all. That
        also keeps the dependency direction correct: relay optionally
        depends on lineup, never the reverse.

        Strings only, and only for fields that are actually set: TaskIQ's
        own `AsyncKicker.with_labels(**labels: str | float)` types labels
        as scalars, so nothing structured may go on the wire directly.
        `roles` is JSON-encoded (via arc.codec, §3.10's one shared codec)
        rather than comma-joined — a role name containing the separator
        would silently split into two otherwise.

        Returns `{}` for an empty context, which is the common case
        outside a request — a caller can then skip labelling entirely."""
        ctx = self.context()
        labels: dict[str, str] = {}
        if ctx.request_id is not None:
            labels[_CTX_LABEL_REQUEST_ID] = ctx.request_id
        if ctx.user is not None:
            labels[_CTX_LABEL_USER] = ctx.user
        if ctx.username is not None:
            labels[_CTX_LABEL_USERNAME] = ctx.username
        if ctx.fullname is not None:
            labels[_CTX_LABEL_FULLNAME] = ctx.fullname
        if ctx.is_cli:
            labels[_CTX_LABEL_CLI] = "1"
        if ctx.roles:
            labels[_CTX_LABEL_ROLES] = arc.codec.encode(list(ctx.roles)).decode()
        # A job queued with no signed-in user still records who queued it (a CLI user, a cron task, a guest).
        actor = None if ctx.user else self.actor()
        if actor is not None:
            labels[_CTX_LABEL_ACTOR] = actor
        # Trace continuation is a separate concern from CallContext (arc.
        # tracing owns its own wire format, same "relay just delegates,
        # doesn't need to know what's inside" posture as everything else
        # in this method) — {} whenever tracing is off, same as an empty
        # CallContext, so a caller can still skip labelling entirely.
        labels.update(arc.tracing.current_trace_labels())
        return labels

    def _caller_labels(self) -> dict[str, str]:
        """context_labels() without the tracing ones: what a durable job's row keeps, so that a re-run after a
        crash still knows who queued it."""
        return {k: v for k, v in self.context_labels().items() if k.startswith(_CTX_LABEL_PREFIX)}

    @staticmethod
    def _context_from_labels(labels: dict) -> CallContext:
        """The CallContext that context_labels() encoded. A malformed `roles` is dropped and the rest kept."""
        roles: tuple[str, ...] = ()
        raw_roles = labels.get(_CTX_LABEL_ROLES)
        if raw_roles:
            try:
                decoded = arc.codec.decode(raw_roles.encode() if isinstance(raw_roles, str) else raw_roles)
                if isinstance(decoded, list):
                    roles = tuple(str(r) for r in decoded)
            except Exception:  # noqa: BLE001 - provenance metadata must never break the job
                _logger.warning("could not decode %s from job labels", _CTX_LABEL_ROLES)
        return CallContext(
            request_id=labels.get(_CTX_LABEL_REQUEST_ID),
            user=labels.get(_CTX_LABEL_USER),
            username=labels.get(_CTX_LABEL_USERNAME),
            fullname=labels.get(_CTX_LABEL_FULLNAME),
            roles=roles,
            is_cli=bool(labels.get(_CTX_LABEL_CLI)),
            actor=labels.get(_CTX_LABEL_ACTOR),
        )

    @contextlib.contextmanager
    def use_context_labels(self, labels: Any):
        """Decode labels produced by context_labels() and bind them as the
        ambient CallContext for the duration of this block — the receiving
        half of the wire format, called by a `lineup` worker around the
        job it is about to run.

        `labels` is whatever the queue handed back, which contains TaskIQ's
        OWN labels too (`schedule`, `schedule_id`, ...) — only the
        `arc_ctx_*` keys are read, everything else is ignored rather than
        rejected, so this stays forward-compatible with any label another
        layer adds later. A message with no arc_ctx_* keys at all (a job
        enqueued before this existed, or from a CLI with no request) binds
        a normal empty context, never an error.

        Deliberately tolerant of a malformed `roles` value: a job should
        not fail because its provenance metadata was garbled in transit —
        the roles are dropped, the request_id/user are kept, and the work
        still runs."""
        labels = labels or {}
        ctx = self._context_from_labels(labels)
        request_token = _request.set(None)  # a job is never inside a web request
        token = _call_context.set(ctx)
        try:
            # Same delegation as context_labels()'s own write side — a
            # clean no-op when tracing is off, or `labels` carries no
            # trace_id at all (a job enqueued before this existed, or a
            # CLI-triggered one, which never has an active span to begin
            # with). When it DOES apply, the job's own span becomes a
            # child of the request that enqueued it, even though it's
            # running later, in a different process.
            with arc.tracing.continue_trace(labels):
                yield ctx
        finally:
            _call_context.reset(token)
            _request.reset(request_token)

    # _track_task and _detach_request_scoped_state now live in relay/
    # background_jobs.py's BackgroundJobsMixin — RelayProvider inherits
    # from it, see the class declaration below.

    # Session-bound connections (_connection, _write_transaction,
    # _postcommit_scope, _flush_postcommit, _transaction_or_dry_run) now
    # live in relay/transactions.py's TransactionsMixin — RelayProvider
    # inherits from it, see the class declaration below.

    # CRUD — single-row and batch writes (_insert, _update,
    # _match_on_is_constraint_backed, _resolve_match_on, save, delete,
    # save_many, delete_many) now live in relay/crud.py's CrudMixin —
    # RelayProvider inherits from it, see the class declaration below.

    # all_columns/_resolve_and_cap_list_limit and the full Query Engine
    # (get, list, _select, _shape_row, _resolve_fields, count,
    # aggregate, resolve, sql — docs/arc.MD §3.4) now
    # live in relay/reads.py's ReadsMixin — RelayProvider inherits from it,
    # see the class declaration below.

    # Whitelisting (register_api, whitelist, whitelisted, call, stream,
    # _drive_coroutine, publish, _wire_gateway_route) now lives in relay/
    # whitelisting.py's WhitelistingMixin — RelayProvider inherits from it,
    # see the class declaration below.

    # Cache/lock (_cache_key, cache_get, cache_set, cache_delete, lock,
    # _local_lock_cm) now live in relay/cache_lock.py's CacheLockMixin —
    # RelayProvider inherits from it, see the class declaration below.

    # enqueue now lives in relay/background_jobs.py's BackgroundJobsMixin —
    # RelayProvider inherits from it, see the class declaration below.

    # ------------------------------------------------------------------ #
    # Error / logging — arc.relay.throw() / .log(). log() used to be
    # console-only, by deliberate choice, pending a later decision on real
    # structured/persisted logging (docs/arc.MD §8) — arc.log (§3.10) is
    # that decision. log() now goes through logging.getLogger("relay"),
    # same as every other plugin's own logger, so it gets arc.log's console
    # + rotating JSON file handlers for free instead of a second, separate
    # rich.Console output nothing else in the system shared.
    # ------------------------------------------------------------------ #
    def throw(
        self,
        message: str,
        *,
        status: int = 400,
        code: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        raise RelayError(message, status=status, code=code, extra=extra)

    def log(self, message: str, *, level: str = "info", **context: Any) -> None:
        _logger.log(
            _LOG_LEVELS.get(level, logging.INFO),
            message,
            extra={"relay_level": level, **context},
        )

    async def health(self) -> dict:
        """The standard report (admin/_health.py describes it) plus the original keys."""
        hook_count = sum(len(fns) for fns in self._hooks.values())
        cache_backend = "redix" if self._redix is not None else "in-process fallback"
        queue_backend = "lineup (TaskIQ + Redis)" if self._kernel.has("lineup") else "in-process fallback"
        return {
            "ok": True,
            "hooks_registered": hook_count,
            "whitelisted_functions": len(self._whitelisted),
            "cache_lock_backend": cache_backend,
            "queue_backend": queue_backend,
            "checks": [
                {"label": "Cache and locks", "status": "ok" if self._redix is not None else "warning", "detail": f"Using {cache_backend}" + ("" if self._redix is not None else " - not shared between workers")},
                {"label": "Background jobs", "status": "ok" if self._kernel.has("lineup") else "warning", "detail": f"Using {queue_backend}" + ("" if self._kernel.has("lineup") else " - jobs run inside the request process")},
            ],
            "metrics": [
                {"label": "API functions", "value": len(self._whitelisted)},
                {"label": "Hooks", "value": hook_count},
            ],
        }

    # ------------------------------------------------------------------ #
    # Lifecycle — async def open()/close(), the same duck-typed contract
    # pgdb/redix/lineup already use (lineup/__init__.py's own lifecycle
    # comment): Gateway's ASGI lifespan calls both automatically for every
    # capability that has them. Relay itself holds no connection of its own
    # to open — this exists purely to start/stop background_jobs.py's
    # durable-queue reaper poll loop (_reap_loop -> _reap_stale_jobs),
    # which needs a live process to keep polling, exactly like any other
    # Postgres-backed work queue. A CLI-only process never calls this, so
    # it never reaps — fine, reaping only matters for a long-running
    # process in the first place.
    # ------------------------------------------------------------------ #
    async def open(self) -> None:
        self._closing = False
        if self._reap_task is None:
            self._reap_task = asyncio.create_task(self._reap_loop())

    async def close(self) -> None:
        self._closing = True
        if self._reap_task is not None:
            self._reap_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reap_task
            self._reap_task = None
        # The jobs this process runs (without lineup) may finish; what takes longer goes back in the queue.
        if self._job_tasks:
            await asyncio.wait(set(self._job_tasks), timeout=_STOP_GRACE_SECONDS)
        late = set(self._job_tasks)
        for job in late:
            job.cancel()
        if late:
            await asyncio.wait(late, timeout=2)


def _list_limit_check(settings: Any, key: str):
    """The `check` of the two list limits: each is one row or more, and the usual one is no more than the highest one
    as they are saved now, or ARC would not start again."""
    keys = (RELAY_LIST_DEFAULT_LIMIT_KEY, RELAY_LIST_MAX_LIMIT_KEY)
    one_or_more = arc.settings.at_least(1)

    def check(text: str) -> None:
        one_or_more(text)
        try:
            usual, highest = (int(text) if name == key else settings.get(name) for name in keys)
        except (ValueError, arc.settings.SettingsError):
            return  # no number: the type check says so. The other one unreadable: this one is not the mistake.
        if usual > highest:
            other = keys[key == keys[0]]
            raise ValueError(f"{keys[0]} would be {usual} and {keys[1]} {highest}: it can't be the higher one. Change {other} first")

    return check


def register(kernel: Any) -> None:
    # The one knob governing _job_log retention (_maintenance.prune_job_log)
    # — declared here so it's discoverable via arc.settings.list_all() and
    # admin's Settings page (§3.5: declare once, by the owning plugin).
    kernel.settings.declare(
        _maintenance.JOB_LOG_RETENTION_KEY,
        type=int,
        default=_JOB_LOG_RETENTION_DEFAULT_DAYS,
        doc="How many days ARC keeps the history of finished background jobs before deleting it. If not set, 60 "
        "days. 0 keeps it all.",
    )

    kernel.settings.declare(
        "relay_job_timeout_seconds",
        type=int,
        default=1800,
        doc="The longest a background job may run, in seconds, when no queue worker is installed to run it. A job "
        "that goes over is stopped and recorded as failed, so one stuck on something outside ARC cannot hold its "
        "database connection forever. If not set, 1800 (30 minutes). 0 means no limit.",
    )

    kernel.settings.declare(
        _maintenance.TRASH_RETENTION_KEY,
        type=int,
        default=_maintenance.DEFAULT_TRASH_RETENTION_DAYS,
        doc="How many days ARC keeps the saved copy of a deleted row, table or column (so it can be restored) "
        "before the nightly clean-up deletes it for good. If not set, 90 days. 0 keeps them all.",
    )
    kernel.settings.declare(
        _maintenance.AUDIT_RETENTION_KEY,
        type=int,
        default=_maintenance.DEFAULT_AUDIT_RETENTION_DAYS,
        doc="How many days ARC keeps the change history (who changed which row, and when) before the nightly "
        "clean-up deletes older entries. 0, the default, keeps all of it: how long an audit trail must be kept is "
        "your decision, so nothing is deleted until you set a number.",
    )

    # list()'s row cap — see the module-level constants' own
    # docstring for the full split between "default" and "max". Plain
    # settings, not secret: there's nothing sensitive about a row-count
    # ceiling.
    kernel.settings.declare(
        RELAY_LIST_DEFAULT_LIMIT_KEY,
        type=int,
        default=DEFAULT_LIST_LIMIT,
        doc="How many rows a list read returns when the caller does not ask for a number (default 20). A caller "
        "can pass `limit=None` to read without a limit.",
        applies="restart",
        check=_list_limit_check(kernel.settings, RELAY_LIST_DEFAULT_LIMIT_KEY),
    )
    kernel.settings.declare(
        RELAY_LIST_MAX_LIMIT_KEY,
        type=int,
        default=MAX_LIST_LIMIT,
        doc="The biggest number of rows any list read may ask for (default 1000). Asking for more is refused with "
        "a clear error, never silently cut short.",
        applies="restart",
        check=_list_limit_check(kernel.settings, RELAY_LIST_MAX_LIMIT_KEY),
    )
    list_default_limit = kernel.settings.get(RELAY_LIST_DEFAULT_LIMIT_KEY)
    list_max_limit = kernel.settings.get(RELAY_LIST_MAX_LIMIT_KEY)
    if list_default_limit > list_max_limit:
        raise RuntimeError(
            f"'{RELAY_LIST_DEFAULT_LIMIT_KEY}' ({list_default_limit}) is greater than "
            f"'{RELAY_LIST_MAX_LIMIT_KEY}' ({list_max_limit}) — every ordinary "
            f"list() call (no explicit limit) would immediately exceed "
            f"the configured maximum. Lower the default or raise the max."
        )

    # save(..., lock=True)'s default wait for a row another write holds. Plain
    # setting, not secret. 0 is allowed and means "never wait": every
    # lock=True save that finds its row taken fails at once.
    kernel.settings.declare(
        RELAY_LOCK_TIMEOUT_KEY,
        type=float,
        default=DEFAULT_LOCK_TIMEOUT,
        doc="How many seconds a save that asks for a row lock waits for another write to finish with that row "
        "before giving up with a 'row is locked' error (default 5). 0 means do not wait at all. A caller can pass "
        "its own `lock_timeout` for one save.",
        applies="restart",
        check=arc.settings.at_least(0, "0 means do not wait"),
    )
    lock_timeout = kernel.settings.get(RELAY_LOCK_TIMEOUT_KEY)
    if lock_timeout < 0:
        raise RuntimeError(
            f"'{RELAY_LOCK_TIMEOUT_KEY}' is {lock_timeout}; it cannot be negative "
            f"(use 0 for 'never wait')."
        )

    provider = RelayProvider(
        kernel,
        list_default_limit=list_default_limit,
        list_max_limit=list_max_limit,
        lock_timeout=lock_timeout,
    )
    if not kernel.has("redix"):
        kernel.advise(
            "redix not installed — arc.relay.cache_get/set/delete and arc.relay.lock() "
            "are running in an in-process fallback: cache is lost on restart and never "
            "shared across worker processes, and a crashed lock holder deadlocks that "
            "lock name for the rest of the process's life. Install redix for real "
            "guarantees. (arc.relay.enqueue() is unaffected by this — it's in-process "
            "fire-and-forget either way; see its own docstring for why.)"
        )

    # relay's own operational table (§3.15) — logs every job it directly
    # ran itself (the in-process enqueue() fallback, see enqueue() above);
    # lineup writes into this same table too, from its own worker/scheduler
    # processes, for everything IT runs. relay owns the schema since it's
    # the common denominator: every project using lineup also has relay,
    # not the reverse.
    kernel.get("pgdb").register_model(Path(__file__).parent.parent / "schemas")

    kernel.export(
        CAPABILITY,
        provider,
        requires=["pgdb"],
        optional_requires=["authn", "redix", "gateway", "lineup"],
    )

    # relay's own maintenance job, registered on itself via the exact
    # facade every other plugin uses (docs/arc.MD §3.11) — not loaded via
    # register_tasks()'s directory convention (see _maintenance.py's own
    # docstring for why that's unnecessary here).
    from relay._maintenance import prune_job_log

    provider.task(queue="default", cron="0 2 * * *")(prune_job_log)
    # the same, for the tables that only grow (settings trash_retention_days, audit_retention_days)
    provider.task(queue="default", cron="20 2 * * *")(_maintenance.prune_trash)
    provider.task(queue="default", cron="30 2 * * *")(_maintenance.prune_audit)
