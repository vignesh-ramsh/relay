"""Cache / lock — genuinely redix-backed when redix is installed, and
genuinely weaker (not just "the same but local") when it isn't; see each
method for exactly what's lost. Values always round-trip through
arc.codec (not a second, separate serialization scheme) when redix is
backing the cache — the local fallback stores Python objects as-is, same
process, no serialization boundary to cross.

Split out of relay/__init__.py for maintainability — CacheLockMixin is one
of several mixins RelayProvider (relay/__init__.py) inherits from; `self`
is the single shared RelayProvider instance everywhere.
"""

from __future__ import annotations

import asyncio
import contextlib
import time as time_module
from contextvars import ContextVar
from typing import Any

import arc

from .ambient import _request_scope
from .shapes import RelayError

# Cap on the in-process cache_get/cache_set fallback (no redix installed) —
# see cache_set's own comment for why the existing expiry sweep alone isn't
# enough. A plain constant, not a setting: this is a "does this deployment
# have redix or not" concern, not something a project would ever want to
# tune per environment.
_LOCAL_CACHE_MAX_ENTRIES = 10_000

# (lock name, task) for every arc.relay.lock() the current task is inside. Asking again for a lock the same
# task already holds can only ever wait for itself, so lock() refuses it at once instead.
_held_locks: ContextVar[frozenset[tuple[str, asyncio.Task | None]]] = ContextVar(
    "arc_relay_held_locks", default=frozenset()
)


_BUSY_ACTION = "This action is already in progress. Try again in a moment."


def _busy(name: str, waited: float) -> RelayError:
    return RelayError(
        f"lock {name!r} is held by someone else "
        + (f"and was not released within {waited:g}s — try again." if waited > 0 else "right now — try again."),
        status=409,
        code="busy",
        public=_BUSY_ACTION,
    )


class CacheLockMixin:
    # Set by RelayProvider.__init__ — see relay/__init__.py for the full
    # reasoning behind each of these.
    _redix: Any
    _local_cache: dict[str, tuple[Any, float | None]]
    _local_locks: dict[str, tuple[asyncio.Lock, int]]

    # Every key this cache ever touches gets a stable "cache:" prefix,
    # transparently — callers still just pass their own logical key name.
    # This exists purely so `arc clear-cache` (the kernel's own CLI) can
    # find and delete exactly these entries without also catching
    # authn's session/access-key cache (its own "session:"/"access_key:"
    # prefixes), lineup's job queues ("lineup:<queue>"), or redix's rate
    # limit counters ("ratelimit:<key>") — all sharing the same Redis
    # instance. Verified safe to add: nothing in this codebase calls
    # cache_get/cache_set/cache_delete today, so there's no existing raw
    # key name anywhere that this would silently stop matching.
    def _cache_key(self, key: str) -> str:
        return f"cache:{key}"

    async def cache_get(self, key: str) -> Any:
        if self._redix is not None:
            raw = await self._redix.get(self._cache_key(key))
            return arc.codec.decode(raw) if raw is not None else None
        entry = self._local_cache.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if expires_at is not None and time_module.monotonic() >= expires_at:
            self._local_cache.pop(key, None)
            return None
        return value

    async def cache_set(self, key: str, value: Any, *, ex: int | None = None) -> None:
        if self._redix is not None:
            await self._redix.set(self._cache_key(key), arc.codec.encode(value), ex=ex)
            return
        # Expiry is a stored deadline checked on read — NOT a detached
        # asyncio.sleep() task (asyncio only weak-references tasks; an
        # unreferenced one can be GC-cancelled and the key then never
        # expires). Setting also sweeps any already-expired entries so the
        # fallback dict can't grow unboundedly on write-once keys.
        self._local_cache[key] = (value, time_module.monotonic() + ex if ex is not None else None)
        if len(self._local_cache) % 256 == 0:
            now = time_module.monotonic()
            for k in [
                k for k, (_v, exp) in self._local_cache.items() if exp is not None and now >= exp
            ]:
                self._local_cache.pop(k, None)
        # The sweep above only ever removes entries that have actually
        # EXPIRED — a set of keys with no `ex` (or one that just hasn't
        # come due yet) sails straight through it and grows forever, since
        # this fallback is a plain process-lifetime dict with nothing else
        # bounding it (unlike redix, which is Redis's own problem to size).
        # Evict oldest-first (plain dict insertion order) once the cap is
        # hit — not a real LRU (a cache_get doesn't move a key to the
        # back), but enough to make "forever" actually mean something
        # finite for the one deployment shape (no redix installed) this
        # fallback exists for at all.
        while len(self._local_cache) > _LOCAL_CACHE_MAX_ENTRIES:
            oldest_key = next(iter(self._local_cache))
            self._local_cache.pop(oldest_key, None)

    async def cache_delete(self, key: str) -> None:
        if self._redix is not None:
            await self._redix.delete(self._cache_key(key))
            return
        self._local_cache.pop(key, None)

    def lock(self, name: str, *, timeout: float = 10.0):
        """`async with arc.relay.lock("job:123"):` either way. redix-backed:
        a real distributed lock, `timeout` is also its auto-expiry lease (so a
        crashed holder eventually releases it). Local fallback: a plain
        `asyncio.Lock` — protects concurrent tasks in THIS process only (two
        Gateway workers can both "hold" a same-named lock at once).

        It waits at most `timeout` seconds for the lock (0 = do not wait),
        whoever holds it, and then raises RelayError 409 `busy`.

        Either way, asking for a lock this same task already holds raises
        RuntimeError at once: it could only ever wait for itself.

        In an API call that has written something, the lock is kept until the
        call's transaction ends, not just to the end of the `async with`: until
        then nobody else can see what was written under it, so a "count, then
        insert" released earlier would let the next caller count too few."""
        return self._guarded_lock(name, timeout)

    @contextlib.asynccontextmanager
    async def _guarded_lock(self, name: str, timeout: float):
        me = asyncio.current_task()
        held = _held_locks.get()
        if (name, me) in held:
            raise RuntimeError(
                f"arc.relay.lock({name!r}) is already held by this same task — taking it again would "
                f"wait for itself forever. A save() with match_on also takes a lock like this, so a "
                f"hook must not save the same match_on values on the same table again."
            )
        async with self._lock_for_request(name, timeout) as token:
            reset = _held_locks.set(held | {(name, me)})
            try:
                yield token
            finally:
                _held_locks.reset(reset)

    @contextlib.asynccontextmanager
    async def _lock_for_request(self, name: str, timeout: float):
        scope = _request_scope.get()
        if scope is None or scope.closed:
            async with self._real_lock(name, timeout, timeout) as token:
                yield token
            return
        # Tasks of one call (asyncio.gather) take turns here first: the real lock may already be held by the
        # call itself, which would otherwise wait for its own end. The wait for a turn ends too: the task that has
        # it may be waiting for the call's connection, and the one with the connection for this turn (a hook that
        # takes the lock its caller's sibling holds).
        give_up_at = time_module.monotonic() + timeout
        turn = scope.name_locks.setdefault(name, asyncio.Lock())
        await self._acquire_within(turn, name, timeout, timeout)
        try:
            if name in scope.held_locks:
                yield None
                return
            inner = self._real_lock(name, timeout, max(0.0, give_up_at - time_module.monotonic()))
            token = await inner.__aenter__()
            try:
                yield token
            except BaseException as exc:
                await self._leave_lock(scope, name, inner, exc)
                raise
            await self._leave_lock(scope, name, inner, None)
        finally:
            turn.release()

    @staticmethod
    async def _acquire_within(lock: asyncio.Lock, name: str, wait: float, timeout: float) -> None:
        """Take `lock`, waiting at most `wait` seconds (0: not at all). `timeout` is what the caller asked for, for
        the message."""
        if wait > 0:
            try:
                await asyncio.wait_for(lock.acquire(), wait)
            except TimeoutError:
                raise _busy(name, timeout) from None
        elif lock.locked():
            raise _busy(name, timeout)
        else:
            await lock.acquire()

    def _real_lock(self, name: str, timeout: float, wait: float):
        """The lock itself, on Redis or in this process. `wait` is what is left of `timeout`."""
        return (self._redix_lock_cm if self._redix is not None else self._local_lock_cm)(name, timeout, wait)

    @contextlib.asynccontextmanager
    async def _redix_lock_cm(self, name: str, timeout: float, wait: float):
        from redis.exceptions import LockError  # there when redix is

        async with contextlib.AsyncExitStack() as stack:
            lease = {"timeout": timeout} if timeout > 0 else {}  # 0 is "do not wait", not a lock that ends at once
            try:
                token = await stack.enter_async_context(self._redix.lock(name, **lease, blocking_timeout=wait))
            except LockError:
                raise _busy(name, timeout) from None
            yield token

    @staticmethod
    async def _leave_lock(scope: Any, name: str, inner: Any, exc: BaseException | None) -> None:
        if scope.conn is not None and not scope.closed:
            scope.held_locks[name] = inner  # released by _end_request
        else:
            await inner.__aexit__(type(exc) if exc else None, exc, exc.__traceback__ if exc else None)

    @contextlib.asynccontextmanager
    async def _local_lock_cm(self, name: str, timeout: float, wait: float):
        # Refcounted: the entry lives while any task holds OR waits on the
        # lock, and is dropped when the last one leaves — a plain
        # setdefault() dict grew one permanent Lock per distinct name for
        # the life of the process (save()'s match_on locks are keyed by
        # DATA VALUES, so that was an unbounded leak). The refcount, not
        # lock.locked(), decides removal: popping a lock another task still
        # waits on would let a newcomer mint a second Lock under the same
        # name and break mutual exclusion.
        entry = self._local_locks.get(name)
        if entry is None:
            lock, count = asyncio.Lock(), 0
        else:
            lock, count = entry
        self._local_locks[name] = (lock, count + 1)
        try:
            await self._acquire_within(lock, name, wait, timeout)
            try:
                yield None
            finally:
                lock.release()
        finally:
            lock2, count2 = self._local_locks[name]
            if count2 <= 1:
                del self._local_locks[name]
            else:
                self._local_locks[name] = (lock2, count2 - 1)
