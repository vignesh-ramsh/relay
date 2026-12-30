"""Session-bound connections (relay/__init__.py's own module docstring;
docs/arc.MD §8's arc.di gap, minimal/targeted version). _connection() is
what every read AND write method goes through to get a connection;
_write_transaction() additionally PUBLISHES it as the ambient one for the
duration, so a hook's own nested arc.relay.* calls pick it up
automatically — correct nested-transaction semantics come for free from
asyncpg, which turns a conn.transaction() called while already inside one
on the same connection into a real SAVEPOINT: if the outer write later
fails, a nested write sharing its connection rolls back with it, because
it was never a separate transaction to begin with.

Split out of relay/__init__.py for maintainability — TransactionsMixin is
one of several mixins RelayProvider (relay/__init__.py) inherits from;
`self` is the single shared RelayProvider instance everywhere, including
`self._run_hooks_resolved` (defined on HooksMixin, relay/hooks.py).
"""

from __future__ import annotations

import asyncio
import contextlib
import math
from typing import Any

import arc

from .ambient import (
    _MAX_WRITE_DEPTH,
    PostcommitGate,
    PostcommitWaiters,
    RequestScope,
    WriteFrame,
    _active_conn,
    _dry_run,
    _postcommit_queue,
    _postcommit_waiters,
    _request_scope,
    _write_depth,
    _write_frame,
)
from .shapes import POSTCOMMIT_EVENTS, HookEvent, RelayError, _DryRunRollback

# save(..., lock=True)'s wait limit. The setting is declared in register()
# (relay/__init__.py) and resolved once at boot onto the provider
# (self._lock_timeout), the same way list()'s row cap is; this default is only
# what the setting starts at before anyone runs `arc settings set` for it.
RELAY_LOCK_TIMEOUT_KEY = "relay_lock_timeout_seconds"
DEFAULT_LOCK_TIMEOUT = 5.0

# Postgres error classes _lock_row turns into a RelayError (409). Matched on the
# SQLSTATE the driver exposes rather than on asyncpg's exception classes, so
# relay does not have to import asyncpg just to name them.
_SQLSTATE_LOCK_NOT_AVAILABLE = "55P03"  # NOWAIT refused, or lock_timeout ran out
_SQLSTATE_DEADLOCK = "40P01"


_BUSY_ROW = "This record is being changed by someone else. Try again in a moment."

class TransactionsMixin:
    # Set by RelayProvider.__init__ — see relay/__init__.py for the full
    # reasoning behind this.
    _psqldb: Any
    _lock_timeout: float

    async def _lock_row(self, conn: Any, table: str, row_id: Any, timeout: float) -> None:
        """One row: see _lock_rows."""
        await self._lock_rows(conn, table, [row_id], timeout)

    async def _lock_rows(self, conn: Any, table: str, row_ids: list, timeout: float) -> None:
        """Takes Postgres's own row lock (`SELECT ... FOR UPDATE`) on one or
        more rows, on `conn`, so it is held until the transaction that `conn` is in
        commits or rolls back (nothing here releases it earlier, and a
        crashed process drops its connection, which releases it too).

        Must be called INSIDE the write's transaction and BEFORE the row is
        read for ctx.old: under READ COMMITTED a statement that runs after the
        lock wait sees the row as the previous writer left it, so every hook
        works on fresh data instead of on a snapshot taken before the wait.

        timeout <= 0 means "do not wait": `FOR UPDATE NOWAIT`, which fails
        straight away if anyone else holds the row. Anything above that waits
        up to that many seconds (Postgres's lock_timeout, so the limit is
        enforced by the database, not by a Python timer that could leave the
        statement running). Either way a lock that could not be taken is a 409
        RelayError (code `busy`), and a deadlock Postgres broke by
        aborting this write is a 409 too (also `busy`): both mean "someone
        else is working on this row, try again".

        A row that does not exist locks nothing and returns normally; the
        update that follows then reports it as missing, exactly as it always
        did. The same transaction asking again for a row it already holds
        (a hook's nested save(lock=True) on the row its outer write locked)
        never waits: Postgres lets a transaction re-lock its own rows. A write
        that opens its OWN transaction with new_transaction=True is a different
        connection, so it does wait on the outer one's lock — and with a
        timeout, that surfaces as a 409 instead of hanging forever.

        Several rows are locked in ONE statement, in id order (`ORDER BY id`:
        Postgres locks rows in the order they come out of the sort). Two
        batches that overlap therefore always reach the shared rows in the same
        order, which is what stops them from deadlocking each other. All rows
        share one wait limit: the timeout is for the whole statement, not per
        row. Ids that match no row are ignored.

        `table` is already known to pgdb (the caller's schema() check ran
        first), so quoting it the way pgdb does is safe."""
        if not row_ids:
            return
        # Duplicates removed up front: one row asked for twice is still one lock.
        row_ids = list(dict.fromkeys(row_ids))
        what = f"row {row_ids[0]}" if len(row_ids) == 1 else f"at least one of {len(row_ids)} rows"
        statement = f'SELECT 1 FROM "{table}" WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE'
        try:
            if timeout <= 0:
                # fetch(), never fetchval(): fetchval asks the server for ONE
                # row, and `FOR UPDATE` only locks the rows it actually
                # returns — so with several ids only the first (in id order)
                # would be locked and the rest silently left free.
                await conn.fetch(statement.replace("FOR UPDATE", "FOR UPDATE NOWAIT"), row_ids)
                return
            previous = await conn.fetchval("SELECT current_setting('lock_timeout')")
            milliseconds = max(1, math.ceil(timeout * 1000))
            # set_config(..., true) is SET LOCAL: it lasts to the end of the
            # transaction, which for a nested write (a savepoint on the outer
            # write's connection) would otherwise leak this timeout into
            # everything the outer write does next — hence the restore below.
            await conn.execute("SELECT set_config('lock_timeout', $1, true)", f"{milliseconds}ms")
            await conn.fetch(statement, row_ids)
            await conn.execute("SELECT set_config('lock_timeout', $1, true)", previous)
        except Exception as exc:
            # Only on failure paths: the (sub)transaction is aborted by now, so
            # there is nothing to restore — rolling it back reverts SET LOCAL.
            sqlstate = getattr(exc, "sqlstate", None)
            if sqlstate == _SQLSTATE_LOCK_NOT_AVAILABLE:
                raise RelayError(
                    f"'{table}' {what} is being changed by someone else right now — try again in a moment.",
                    status=409,
                    code="busy",
                    public=_BUSY_ROW,
                ) from exc
            if sqlstate == _SQLSTATE_DEADLOCK:
                raise RelayError(
                    f"'{table}' {what} was in a deadlock with another write; this write was cancelled — try again.",
                    status=409,
                    code="busy",
                    public=_BUSY_ROW,
                ) from exc
            raise

    @staticmethod
    def _joinable_scope() -> RequestScope | None:
        """The API call whose transaction a write made right here would join: none inside a hook (the write
        that fired it is what it joins) or outside an API call."""
        if _active_conn.get() is not None:
            return None
        scope = _request_scope.get()
        return None if scope is None or scope.closed else scope

    @contextlib.asynccontextmanager
    async def _connection(
        self, *, new_transaction: bool = False, write: bool = False, savepoint: bool = True
    ):
        """The connection to use here, in this order: the write we are inside of (a hook); the API call's
        transaction, which a `write` opens and a read only joins once it is open (so it sees what the call has
        changed); otherwise one of our own."""
        if not new_transaction:
            ambient = _active_conn.get()
            if ambient is not None:
                yield ambient
                return
            scope = self._joinable_scope()
            if scope is not None and (write or scope.conn is not None):
                async with scope.lock:
                    if scope.closed:
                        raise RelayError(
                            "the API call or job this work belongs to has already ended", status=500, code="request_ended", internal=True
                        )
                    await self._open_scope(scope)
                    # A statement that fails, and whose error the function handles, must not take the rest
                    # of the call's work with it (save() and the other writes set their own savepoint).
                    async with scope.conn.transaction() if savepoint else contextlib.nullcontext():
                        yield scope.conn
                return
        async with self._psqldb.acquire() as conn:
            if not (new_transaction and self._transaction_open()):
                yield conn
                return
            # Independent work started from inside a transaction runs on its own connection. If it touches a
            # row that transaction has already changed, it waits for it, and it is waiting for us. Postgres
            # cannot see that as a deadlock, so without a limit it waits forever.
            previous = await conn.fetchval("SELECT current_setting('lock_timeout')")
            milliseconds = max(1, math.ceil(self._lock_timeout * 1000))
            await conn.execute("SELECT set_config('lock_timeout', $1, false)", f"{milliseconds}ms")
            try:
                yield conn
            except Exception as exc:
                if getattr(exc, "sqlstate", None) == _SQLSTATE_LOCK_NOT_AVAILABLE:
                    raise RelayError(
                        "this new_transaction=True write waited too long for a row that another write "
                        "is still changing (often the very write whose hook started it) — it was "
                        "cancelled; leave out new_transaction=True for that row, or try again.",
                        status=409,
                        code="busy",
                        public=_BUSY_ROW,
                    ) from exc
                raise
            finally:
                with contextlib.suppress(Exception):
                    await conn.execute("SELECT set_config('lock_timeout', $1, false)", previous)

    @staticmethod
    def _transaction_open() -> bool:
        scope = _request_scope.get()
        return _active_conn.get() is not None or (scope is not None and scope.conn is not None)

    @staticmethod
    def _undone_later(conn: Any) -> bool:
        """In a dry run: whether `conn` is in a transaction that something around this undoes, the write of a hook or
        the call's own."""
        scope = _request_scope.get()
        return conn is _active_conn.get() or (scope is not None and conn is scope.conn)

    @contextlib.asynccontextmanager
    async def _undone(self, conn: Any):
        """A transaction that never commits."""
        transaction = conn.transaction()
        await transaction.start()
        try:
            yield
        finally:
            with contextlib.suppress(Exception):  # a connection that is lost has undone it already
                await transaction.rollback()

    async def _open_scope(self, scope: RequestScope) -> None:
        """Starts the run's transaction, if this is its first write. Called with `scope.lock` held."""
        if scope.conn is not None:
            return
        connection_cm = self._psqldb.acquire()
        conn = await connection_cm.__aenter__()
        try:
            transaction = conn.transaction()
            await transaction.start()
        except BaseException as exc:
            await connection_cm.__aexit__(type(exc), exc, exc.__traceback__)
            raise
        scope.connection_cm, scope.conn, scope.transaction = connection_cm, conn, transaction

    @contextlib.asynccontextmanager
    async def _request_transaction(self):
        """One run, one transaction. Everything the function writes through arc.relay commits together
        when it returns, and none of it does if it raises; jobs it queued are saved in the same commit.
        Nothing is opened for a call that never writes, and a new one is always independent of the one
        around it. In a dry run (a GET) it is always undone, and no hook hears of it.

        `new_transaction=True` opts a single write out: it commits at once, whatever happens to the call."""
        scope = RequestScope(undo=_dry_run.get())
        tokens = [
            (var, var.set(value))
            for var, value in (
                (_request_scope, scope),
                (_postcommit_queue, scope.deferred),
                (_postcommit_waiters, scope.waiters),
                (_write_frame, None),
            )
        ]
        try:
            try:
                yield
            except BaseException as exc:
                await self._end_request(scope, exc)
                raise
            await self._end_request(scope, None)
        finally:
            for var, token in reversed(tokens):
                var.reset(token)

    async def run_in_transaction(self, call: Any) -> Any:
        """`await call()` as one transaction, and its result. For the code that RUNS things (lineup's worker,
        `arc` commands, pgdb's routines), so that what they run needs no transaction code of its own. Not
        something a plugin calls to group its saves: they are grouped already."""
        async with self._request_transaction():
            return await call()

    async def _end_request(self, scope: RequestScope, error: BaseException | None) -> None:
        failed_here: BaseException | None = None
        async with scope.lock:
            try:
                if error is None and not scope.undo:
                    if any(g.row is not None for g in scope.waiters):
                        await self._open_scope(scope)
                        await self._store_queued_jobs(scope.conn, scope.waiters)
                    if scope.transaction is not None:
                        await scope.transaction.commit()
            except BaseException as exc:
                error = failed_here = exc
            finally:
                scope.closed = True
                if scope.conn is not None:
                    if error is not None or scope.undo:
                        # A commit that failed has already ended it; the pool resets the connection anyway.
                        with contextlib.suppress(Exception):
                            await scope.transaction.rollback()
                    # `failed_here` is passed on so the pool can recognise a lost database and answer 503.
                    try:
                        await scope.connection_cm.__aexit__(
                            type(failed_here) if failed_here else None,
                            failed_here,
                            failed_here.__traceback__ if failed_here else None,
                        )
                    except BaseException as exc:
                        if exc is not failed_here:
                            self.log(f"could not return a transaction's connection: {exc}", level="error")
        for name, lock_cm in scope.held_locks.items():
            try:
                await lock_cm.__aexit__(None, None, None)
            except Exception as exc:  # noqa: BLE001 - it expires by itself; the call's outcome is decided
                self.log(f"could not release lock {name!r}: {exc}", level="warning")
        scope.held_locks.clear()
        # From here on the call's transaction is over: what an after_commit hook writes is its own.
        _request_scope.set(None)
        await self._resolve_postcommit_waiters(committed=error is None and not scope.undo)
        if not scope.undo:
            await self._flush_postcommit(scope.deferred, committed=error is None, error=error)
        if failed_here is not None:
            raise failed_here

    async def _store_queued_jobs(self, conn: Any, gates: list) -> None:
        """Inserts the `_job_log` rows of the jobs queued in this transaction, as part of it."""
        waiting = [g for g in gates if isinstance(g, PostcommitGate) and g.row is not None and g.stored is None]
        if not waiting:
            return
        now = arc.tz.utcnow()  # counted from here, not from when a slow function called enqueue()
        rows = await self._psqldb.insert_many(
            "_job_log", [{**g.row, "queued_at": now} for g in waiting], conn=conn
        )
        for gate, row in zip(waiting, rows):
            gate.stored = row

    async def on_commit(self, callback: Any) -> bool:
        """Runs `await callback()` once the transaction this is called in has committed; never if it rolls
        back. Returns False, without running or keeping it, when no transaction is open: the caller's data is
        already saved. For work that must follow the commit, such as clearing a cache another request would
        otherwise fill again with the old row. An error in it is logged: the data is saved by then."""
        waiters = _postcommit_waiters.get()
        if waiters is None or waiters.resolved or not self._transaction_open():
            return False
        gate = self._new_gate(waiters)
        gate.callback = callback
        return True

    @staticmethod
    def _new_gate(waiters: PostcommitWaiters) -> PostcommitGate:
        gate = PostcommitGate(loop=asyncio.get_running_loop())
        frame = _write_frame.get()
        if frame is not None and frame.root is waiters:
            frame.add(gate)
        else:
            waiters.append(gate)
        return gate

    @contextlib.asynccontextmanager
    async def _write_transaction(self, *, new_transaction: bool = False):
        depth = _write_depth.get()
        if depth >= _MAX_WRITE_DEPTH:
            raise RelayError(
                f"write recursion depth exceeded ({_MAX_WRITE_DEPTH}) — a hook is "
                f"likely calling arc.relay.save()/save_many()/delete()/delete_many() "
                f"on itself, directly or indirectly, with no base case that stops it.",
                status=500,
                code="write_recursion_limit",
                internal=True,
            )
        depth_token = _write_depth.set(depth + 1)
        try:
            async with self._connection(
                new_transaction=new_transaction, write=True, savepoint=False
            ) as conn:
                token = _active_conn.set(conn)
                waiters = _postcommit_waiters.get()
                frame = WriteFrame(
                    PostcommitWaiters() if waiters is None else waiters,
                    None if new_transaction else _write_frame.get(),
                )
                frame_token = _write_frame.set(frame)
                succeeded = False
                try:
                    yield conn
                    succeeded = True
                finally:
                    _write_frame.reset(frame_token)
                    frame.close(succeeded=succeeded)
                    _active_conn.reset(token)
        finally:
            _write_depth.reset(depth_token)

    @contextlib.asynccontextmanager
    async def _postcommit_scope(self, *, new_transaction: bool, dry_run: bool):
        """Defers after_commit/on_rollback until the OUTERMOST write
        transaction has genuinely resolved, and yields the list this write
        records its own outcome into.

        The bug this exists to fix: every write used to run its own
        post-commit hooks as soon as its `async with self._write_transaction(...)`
        block ended. For an outermost write that is correct — the block
        ending means the transaction committed. For a NESTED write (a hook
        calling arc.relay.save()) it means nothing at all: the nested call
        shares the outer connection, so asyncpg turned its transaction()
        into a mere SAVEPOINT, and the real transaction is still open and
        can still roll back. after_commit — the one hook whose entire
        contract is "this data is durable now, it is safe to tell the
        outside world" — therefore fired for rows that then vanished.
        Confirmed against real Postgres: an outer save whose before_save
        hook did a nested save and then raised left the nested row's
        after_commit hook fired and the table empty. Sending a confirmation
        email for an order that no longer exists is exactly the failure
        this shape produces. The mirror was just as wrong: the nested
        write's on_rollback never fired, so nothing ever corrected it.

        The rule now, stated once: a write records WHETHER IT ITSELF
        succeeded; the outermost transaction decides WHICH event that
        becomes.
          * outer committed + this write succeeded -> after_commit
          * outer committed + this write failed    -> on_rollback (its own
            SAVEPOINT rolled back, but the outer legitimately carried on)
          * outer rolled back                      -> on_rollback for every
            entry, whatever each one's own outcome was — nothing persisted
        A dry run flushes nothing at all: after_commit must not fire
        (nothing committed) and on_rollback must not either (nothing
        failed) — unchanged from the previous behavior, just centralized.

        `outermost` is computed BEFORE _write_transaction() runs, since
        that is what sets _active_conn in the first place; new_transaction
        =True always means outermost, because it acquires its own separate
        connection and is therefore its own real transaction. Inside an API
        call no other write is: the call's transaction is (_request_transaction)."""
        outermost = new_transaction or (_active_conn.get() is None and self._joinable_scope() is None)
        token = _postcommit_queue.set([]) if outermost else None
        waiters_token = _postcommit_waiters.set(PostcommitWaiters()) if outermost else None
        deferred = _postcommit_queue.get()
        if deferred is None:  # defensive — only reachable if a caller nulls it mid-write
            deferred = []
        try:
            yield deferred
        except BaseException as exc:
            if outermost:
                # Resolve durable-enqueue waiters (background_jobs.py's
                # enqueue()) BEFORE flushing hooks — a dry run never fails
                # this way (_DryRunRollback is caught inside
                # _transaction_or_dry_run, never reaches here), so
                # `committed=False` here always means a genuine failure, and
                # a job enqueued from inside it must never be dispatched.
                await self._resolve_postcommit_waiters(committed=False)
                if not dry_run:
                    with self._outside_request():
                        await self._flush_postcommit(deferred, committed=False, error=exc)
            raise
        else:
            if outermost:
                await self._resolve_postcommit_waiters(committed=not dry_run)
                if not dry_run:
                    with self._outside_request():
                        await self._flush_postcommit(deferred, committed=True, error=None)
        finally:
            if token is not None:
                _postcommit_queue.reset(token)
            if waiters_token is not None:
                _postcommit_waiters.reset(waiters_token)

    @staticmethod
    @contextlib.contextmanager
    def _outside_request():
        """The hooks that follow an independent write act on data that is already decided, so what they write
        must not depend on how the API call around them ends."""
        token = _request_scope.set(None)
        try:
            yield
        finally:
            _request_scope.reset(token)

    async def _resolve_postcommit_waiters(self, *, committed: bool) -> None:
        """Wakes every enqueue() call made from inside this write (see
        ambient.py's _postcommit_waiters docstring) with the outermost
        write's real fate. A future can already be done here if the task
        awaiting it was itself cancelled before this ran — set_result would
        raise InvalidStateError in that case, harmless to skip."""
        waiters = _postcommit_waiters.get()
        if waiters is None:
            return
        # Marked BEFORE waking anyone: this write's own after_commit /
        # on_rollback hooks run next, inside this same scope, and an
        # enqueue() they make must dispatch at once instead of waiting for a
        # resolution that already happened.
        waiters.resolved = True
        for fut in waiters:
            if not fut.done():
                fut.set_result(committed)
        for callback in [getattr(fut, "callback", None) for fut in waiters]:
            if committed and callback is not None:
                try:
                    await callback()
                except Exception as exc:  # noqa: BLE001 - committed already; same rule as after_commit
                    self.log(f"on_commit callback failed: {type(exc).__name__}: {exc}", level="error")

    def _defer(self, deferred: list, table: str, ctx: Any, succeeded: bool) -> None:
        """Keeps one written row for the table's after_commit/on_rollback hooks. Without such a hook it is let go, or a
        transaction of a hundred thousand rows would hold them all in memory for nothing."""
        if self._has_hooks(table, POSTCOMMIT_EVENTS):
            deferred.append((table, ctx, succeeded))

    async def _flush_postcommit(
        self, deferred: list, *, committed: bool, error: BaseException | None
    ) -> None:
        """Runs every deferred entry's real post-commit event, in the order
        the writes happened. `error` is the outermost failure, attached to
        any entry that succeeded on its own but is being rolled back by it
        — otherwise a hook asking "why am I being told this rolled back?"
        would find ctx.error empty for the one case where the answer is
        most useful."""
        for table, ctx, succeeded in deferred:
            if committed and succeeded:
                event: HookEvent = "after_commit"
            else:
                event = "on_rollback"
                if ctx.error is None:
                    ctx.error = error
            await self._run_hooks_resolved(table, event, ctx)

    @contextlib.asynccontextmanager
    async def _transaction_or_dry_run(self, conn: Any, dry_run: bool):
        """Drop-in replacement for `async with conn.transaction():` in every
        write primitive below. Runs the caller's body (hooks + the real
        INSERT/UPDATE/DELETE, via `RETURNING *` so ctx.new reflects real
        server-computed defaults/triggers) exactly as normal. In a `dry_run`
        the call's own transaction is undone when the call ends, so that what
        it does next still finds this write, as it would for real. Only a write
        that is not part of it (new_transaction=True) is undone here:
        raises a sentinel right after the body completes — still INSIDE
        conn.transaction()'s own `async with`, so asyncpg rolls back for
        real — then swallows it here so the caller sees a normal return,
        never an exception. The caller is responsible for skipping
        after_commit when dry_run is true (on_rollback is never fired here
        either way, since _DryRunRollback isn't a real failure)."""
        try:
            async with conn.transaction():
                yield
                frame, scope = _write_frame.get(), _request_scope.get()
                if dry_run:
                    nested = frame is not None and frame.parent is not None  # in a hook: undone with the write around it
                    if nested or (scope is not None and conn is scope.conn):
                        return
                    raise _DryRunRollback()
                if frame is not None and frame.parent is None and (scope is None or scope.waiters is not frame.root):
                    # The real transaction, about to commit: the jobs its hooks queued go with it.
                    await self._store_queued_jobs(conn, frame.gates)
        except _DryRunRollback:
            pass
