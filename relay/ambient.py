"""Every piece of ambient, task-scoped state relay threads through a call
chain without explicit plumbing — all plain `contextvars.ContextVar`s,
task-scoped and inherited across `await`s within the same task. Split out
of relay/__init__.py for maintainability; every name here is re-exported
from relay/__init__.py, including for direct `relay_module._active_conn`
-style access some tests and internals rely on.
"""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
from typing import Any

from .shapes import _EMPTY_CALL_CONTEXT, CallContext, RequestInfo

# Cap on how deep a write can nest inside another write's own hooks (a
# hook calling arc.relay.save()/delete(), whose own hook calls another,
# ...) before this is almost certainly a bug (an infinite loop, or a hook
# that recurses without a base case) rather than a legitimate call chain
# — see _write_transaction's own use of this.
_MAX_WRITE_DEPTH = 10

# The ambient "current write's connection" — set only for the duration of a
# write's precommit-hooks-through-write phase (see RelayProvider._write_transaction),
# read by every read/write method before deciding whether to acquire a fresh
# connection. contextvars are task-scoped and inherited across `await`s within
# the same task, so this correctly threads through arbitrarily deep hook
# nesting (a hook calling arc.relay.create(), whose OWN hooks call something
# else again, ...) with no extra plumbing per level.
_active_conn: ContextVar[Any | None] = ContextVar("arc_relay_active_conn", default=None)

# How many writes deep the current call chain is nested (a hook calling
# arc.relay.save()/delete(), whose own hook calls another, ...) — same
# task-scoped-and-inherited contextvar shape as _active_conn, incremented
# once per _write_transaction() entry regardless of new_transaction (the
# guard this backs is about runaway recursion/stack depth, not about
# transaction independence, so an intentionally-independent nested write
# still counts). See _write_transaction's own use of _MAX_WRITE_DEPTH.
_write_depth: ContextVar[int] = ContextVar("arc_relay_write_depth", default=0)

# Set for the duration of a GET-triggered whitelisted call (_wire_gateway_route,
# below). Such a call has one transaction, as any other, but it is undone at the
# end (RequestScope.undo): what save(), delete() and sql() changed, together. A
# write with new_transaction=True is undone by itself. enqueue() checks the job
# and does not queue it, so no mail is sent either (arc.mail.send() queues a
# job). Task-scoped and inherited like _active_conn, so a hook's own nested
# calls follow it with no extra plumbing.
#
# What it cannot undo is what does not go through relay: a call to another
# service, a stored file, arc.pgdb and arc.redix used directly. A function that
# does such things can ask for the `dry_run` argument
# (WhitelistedFunction.wants_dry_run) or allow only POST.
_dry_run: ContextVar[bool] = ContextVar("arc_relay_dry_run", default=False)

# Which hook events (if any) the CURRENTLY-EXECUTING save/save_many/delete/
# delete_many call has asked to skip — set fresh (never unioned with
# whatever was there before) at the top of each of those four methods and
# reset in a finally, so it's scoped to exactly that one call, not "leaked"
# to a nested arc.relay.* call one of its own (non-skipped) hooks happens to
# make. A hook that itself calls save()/delete() again always starts from
# an empty skip-set unless IT was also given its own skip_* flags — skipping
# is an explicit, per-call opt-in, never silently inherited. Empty (the
# default) means "skip nothing," today's original behavior, unchanged.
_skip_hook_events: ContextVar[frozenset[str]] = ContextVar(
    "arc_relay_skip_hook_events", default=frozenset()
)

# Set only for the duration of arc.relay.stream()'s own internal coroutine-
# driving loop (below) — read by arc.relay.publish() to find "the queue for
# whatever stream is currently running in this task," if any. task-scoped
# and inherited across awaits, same as _active_conn/_dry_run above, which is
# what lets publish() work when called from deep inside the streamed
# coroutine's own call chain (e.g. a hook it triggers) with no extra
# plumbing. None (the default) means "no stream is currently active" —
# publish() treats that as "nobody's listening" and is a silent no-op,
# never an error.
_active_stream: ContextVar["asyncio.Queue | None"] = ContextVar(
    "arc_relay_active_stream", default=None
)

# Post-commit hooks (after_commit/on_rollback) waiting on the OUTERMOST
# write transaction to actually resolve — see _postcommit_scope below for
# the full reasoning. Holds a list of (table, ctx, this_write_succeeded)
# entries; only the outermost write ever creates one, flushes it, or
# resets it. None (the default) means no write is in progress at all.
_postcommit_queue: ContextVar[list | None] = ContextVar(
    "arc_relay_postcommit_queue", default=None
)

# A durable enqueue() call made from INSIDE an active write (a hook calling
# arc.relay.enqueue()) must not actually record or dispatch the job until
# the OUTERMOST write's real fate — committed or rolled back — is known;
# writing a Queued _job_log row for work whose data never persisted would
# be exactly the "job ran, but the thing it was about doesn't exist" bug
# this exists to prevent (docs/"Missing Failure-Mode Audits", item 19).
#
# Same shape as _postcommit_queue: only the outermost write creates the
# list (in _postcommit_scope), a nested enqueue() appends its own
# asyncio.Future to whatever list it finds (contextvars propagate the
# SAME outermost list down through nested awaits), and _postcommit_scope
# resolves every future with the final committed/not-committed bool the
# instant the outermost write's transaction block exits — before hook
# flushing, so a durable job's dispatch and a table's after_commit hooks
# become eligible to run at essentially the same moment, not one blocking
# the other. None (the default) means "no active write" — enqueue() reads
# that as "dispatch immediately," its original, unchanged behavior.
#
# The list also remembers that it has been resolved. The outermost write's
# own after_commit/on_rollback hooks run AFTER the futures were resolved but
# still inside the write's scope (so they still see this list): an enqueue()
# made from one of those hooks would otherwise register a future nothing
# will ever resolve, and the job would silently never be dispatched. Once
# `resolved`, the transaction is over, so enqueue() has nothing to wait for
# and dispatches immediately.
class PostcommitWaiters(list):
    """Futures of the enqueue() calls made inside one outermost write.
    `resolved` flips to True the moment that write's fate is known."""

    resolved: bool = False


_postcommit_waiters: ContextVar[PostcommitWaiters | None] = ContextVar(
    "arc_relay_postcommit_waiters", default=None
)


class PostcommitGate(asyncio.Future):
    """One thing that has to wait for the outermost transaction: resolves to True (committed) or False
    (rolled back).

    `row` is the `_job_log` row of a queued job. It is inserted by that transaction itself, just before it
    commits, so the job and the data it is about are saved together or not at all; `stored` is then the
    row as saved. `callback` is something on_commit() was asked to run."""

    row: dict | None = None
    stored: dict | None = None
    callback: Any = None


class WriteFrame:
    """What was queued during ONE write. If that write fails while the transaction around it carries on (its
    savepoint was rolled back), only what it queued is dropped; otherwise it is handed to the enclosing
    write, or to the transaction (`root`) when there is none."""

    def __init__(self, root: PostcommitWaiters, parent: "WriteFrame | None") -> None:
        self.root = root
        self.parent = parent
        self.gates: list[PostcommitGate] = []
        self.closed = False

    def add(self, gate: PostcommitGate) -> None:
        if not self.closed:
            self.gates.append(gate)
        elif self.parent is not None:
            self.parent.add(gate)
        else:
            self.root.append(gate)

    def close(self, *, succeeded: bool) -> None:
        self.closed = True
        for gate in self.gates:
            if succeeded:
                self.add(gate)
            elif not gate.done():
                gate.set_result(False)
        self.gates = []


_write_frame: ContextVar[WriteFrame | None] = ContextVar("arc_relay_write_frame", default=None)


class RequestScope:
    """The transaction of one run of something: an API call, a job, an `arc` command, a routine, a stream's work
    (RelayProvider._request_transaction). It is opened by the run's first write, joined by everything the run
    does afterwards, and committed once, when the function returns. "The call" below means any of these.
    In a dry run (a GET) it is undone at that point instead: `undo`.

    One object shared by every task the call starts (asyncio.gather), so `lock` lets them use the single
    connection one at a time."""

    def __init__(self, *, undo: bool = False) -> None:
        self.undo = undo
        self.conn: Any = None
        self.connection_cm: Any = None
        self.transaction: Any = None
        self.lock = asyncio.Lock()
        self.closed = False
        self.deferred: list = []
        self.waiters = PostcommitWaiters()
        # arc.relay.lock() names this call keeps until its transaction ends -> the lock to release then.
        self.held_locks: dict[str, Any] = {}
        self.name_locks: dict[str, asyncio.Lock] = {}


# The run in progress, or None: a hook after the commit, `arc console`, a script of your own.
_request_scope: ContextVar[RequestScope | None] = ContextVar("arc_relay_request_scope", default=None)

# The on-the-wire label names a CallContext travels under when a job has to
# cross a PROCESS boundary (see context_labels()/use_context_labels()). The
# `arc_ctx_` prefix keeps them unambiguously ours: a TaskIQ message also
# carries TaskIQ's own labels (`schedule`, `schedule_id`), and a future
# layer may add more — the decoder reads only these keys and ignores
# everything else rather than assuming it owns the whole label dict.
_CTX_LABEL_PREFIX = "arc_ctx_"
_CTX_LABEL_REQUEST_ID = "arc_ctx_request_id"
_CTX_LABEL_USER = "arc_ctx_user"
_CTX_LABEL_USERNAME = "arc_ctx_username"
_CTX_LABEL_FULLNAME = "arc_ctx_fullname"
_CTX_LABEL_ROLES = "arc_ctx_roles"
_CTX_LABEL_CLI = "arc_ctx_cli"
_CTX_LABEL_ACTOR = "arc_ctx_actor"

# WHO and WHICH REQUEST the current call belongs to — deliberately plain,
# immutable, serializable data (never the live authn identity object or
# anything holding a DB connection), because this is the one piece of
# ambient state that SHOULD survive into a background job: see enqueue(),
# which clears every other contextvar it inherits and keeps only this one.
# Empty (the default) whenever nothing set it: a CLI run, a test, a
# scheduled task with no originating request. Never an error to read.
# Read it through RelayProvider.context(), which knows a CLI run from the
# others; the default object itself means "nobody bound anything".
_call_context: ContextVar[CallContext] = ContextVar(
    "arc_relay_call_context", default=_EMPTY_CALL_CONTEXT
)

# The web request being answered (arc.relay.request()). Unlike the call
# context it must NOT outlive the request, so a background job clears it.
_request: ContextVar[RequestInfo | None] = ContextVar("arc_relay_request", default=None)
