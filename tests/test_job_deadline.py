"""relay runs jobs itself when no queue worker is installed (and re-runs abandoned ones). Those need the
same limit: a job stuck while holding a database connection must not hold it until the process dies."""

import asyncio
import types

import pytest
from relay.background_jobs import DEFAULT_JOB_TIMEOUT_SECONDS, JOB_TIMEOUT_KEY, BackgroundJobsMixin


def _mixin(setting=None):
    m = BackgroundJobsMixin.__new__(BackgroundJobsMixin)
    values = {} if setting is None else {JOB_TIMEOUT_KEY: setting}

    def get(key):
        if key not in values:
            raise KeyError(key)
        return values[key]

    m._kernel = types.SimpleNamespace(settings=types.SimpleNamespace(get=get))
    m.run_in_transaction = lambda call: call()  # TransactionsMixin's: these tests are about the time limit
    return m


def test_default_zero_and_unusable_values():
    assert _mixin()._job_timeout_seconds() == DEFAULT_JOB_TIMEOUT_SECONDS
    assert _mixin(0)._job_timeout_seconds() is None
    assert _mixin("x")._job_timeout_seconds() == DEFAULT_JOB_TIMEOUT_SECONDS
    assert _mixin(-1)._job_timeout_seconds() == DEFAULT_JOB_TIMEOUT_SECONDS


async def test_a_hung_job_is_cancelled_and_releases_what_it_holds():
    released = asyncio.Event()

    async def hangs():
        try:
            await asyncio.sleep(3600)
        finally:
            released.set()

    m = _mixin(0.05)
    with pytest.raises(TimeoutError, match=JOB_TIMEOUT_KEY):
        await m._run_with_job_deadline(hangs)
    assert released.is_set()


async def test_a_job_inside_the_limit_returns_its_result_and_its_own_timeout_is_untouched():
    async def ok():
        return 7

    async def own():
        raise TimeoutError("upstream timed out")

    assert await _mixin(5)._run_with_job_deadline(ok) == 7
    with pytest.raises(TimeoutError, match="upstream"):
        await _mixin(5)._run_with_job_deadline(own)


def _mixin_without_lineup(setting=None):
    m = _mixin(setting)
    m._kernel.has = lambda name: False
    m._kernel.advise = lambda message: None
    m._kernel.current_plugin = lambda: None
    m._loading_plugin = None
    return m


async def test_task_timeout_applies_without_lineup():
    m = _mixin_without_lineup(3600)  # the general setting is long; the task's own limit wins

    @m.task(timeout=0.05)
    async def quick_task():
        await asyncio.sleep(3600)

    with pytest.raises(TimeoutError, match="task timeout"):
        await m._run_with_job_deadline(lambda: quick_task(), quick_task)


async def test_task_timeout_zero_means_no_limit_and_undeclared_uses_the_setting():
    m = _mixin_without_lineup(0.05)

    @m.task(timeout=0)
    async def unlimited():
        await asyncio.sleep(0.15)
        return "done"

    @m.task()
    async def plain():
        await asyncio.sleep(3600)

    assert await m._run_with_job_deadline(lambda: unlimited(), unlimited) == "done"
    with pytest.raises(TimeoutError, match=JOB_TIMEOUT_KEY):
        await m._run_with_job_deadline(lambda: plain(), plain)


def test_negative_task_timeout_is_refused():
    m = _mixin_without_lineup()
    with pytest.raises(ValueError, match="0 or more"):
        m.task(timeout=-1)(lambda: None)
