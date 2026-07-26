"""US2: ``await nr.arun(...)`` from inside a caller-owned event loop.

Everything here awaits ``arun``/``aclose_connections`` directly, so every test needs a live
loop and is therefore ``@pytest.mark.asyncio`` (``asyncio_mode = "strict"``).
"""

import asyncio
from typing import Any, Dict, List, Optional

import pytest

from nornir.core import Nornir
from nornir.core.configuration import Config
from nornir.core.exceptions import (
    NornirExecutionError,
    RunnerNotAsyncError,
    SyncTaskOnAsyncRunnerError,
)
from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.task import AggregatedResult, Result, Task
from nornir.plugins.runners import AsyncRunner, ThreadedRunner

NUM_WORKERS = 20
FAILING_HOST = "dev3.group_2"
# The async task and its sync twin are necessarily different functions, so both runs are
# named explicitly — otherwise shape() would be comparing function names, not structure.
SHARED_NAME = "equivalence"


class CustomException(Exception):
    pass


class HostExploded(BaseException):
    """Not an Exception, so Task.astart does not convert it into a failed Result."""


async def an_async_task(task: Task) -> Result:
    await asyncio.sleep(0)
    return Result(host=task.host, result=task.host.name)


def a_sync_twin(task: Task) -> Result:
    return Result(host=task.host, result=task.host.name)


async def an_async_task_failing_on_one_host(task: Task) -> Result:
    await asyncio.sleep(0)
    if task.host.name == FAILING_HOST:
        raise CustomException()
    return Result(host=task.host, result=task.host.name)


def a_sync_twin_failing_on_one_host(task: Task) -> Result:
    if task.host.name == FAILING_HOST:
        raise CustomException()
    return Result(host=task.host, result=task.host.name)


def shape(result: AggregatedResult) -> Dict[str, Any]:
    """The parts of an AggregatedResult that must not differ between run() and arun()."""
    return {
        "type": type(result),
        "name": result.name,
        "failed": result.failed,
        "failed_hosts": sorted(result.failed_hosts),
        # On a failure, Result.result holds the formatted traceback, which necessarily
        # differs between Task.start and Task.astart frames — compare the exception type
        # there instead, and the value only on success.
        "hosts": {
            name: (len(r), r.failed, type(r[0].exception), None if r.failed else r[0].result)
            for name, r in result.items()
        },
    }


class TestArunEquivalence:
    """T041: arun() is run() with an await in front of the runner call."""

    @pytest.mark.asyncio
    async def test_same_shape_as_run(self, nornir: Nornir) -> None:
        asynced = await nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).arun(
            an_async_task, name=SHARED_NAME
        )
        synced = nornir.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(
            a_sync_twin, name=SHARED_NAME
        )

        assert sorted(asynced) == sorted(synced) == sorted(nornir.inventory.hosts)
        assert shape(asynced) == shape(synced)

    @pytest.mark.asyncio
    async def test_raise_on_error_false_matches_run(self, nornir: Nornir) -> None:
        asynced = await nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).arun(
            an_async_task_failing_on_one_host, raise_on_error=False, name=SHARED_NAME
        )
        assert nornir.data.failed_hosts == {FAILING_HOST}

        nornir.data.reset_failed_hosts()
        synced = nornir.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(
            a_sync_twin_failing_on_one_host, raise_on_error=False, name=SHARED_NAME
        )

        assert asynced.failed
        assert shape(asynced) == shape(synced)
        # arun() updates the shared failed_hosts state exactly as run() does.
        assert nornir.data.failed_hosts == {FAILING_HOST}

    @pytest.mark.asyncio
    async def test_raise_on_error_true_matches_run(self, nornir: Nornir) -> None:
        with pytest.raises(NornirExecutionError) as async_error:
            await nornir.with_runner(AsyncRunner(num_workers=NUM_WORKERS)).arun(
                an_async_task_failing_on_one_host, raise_on_error=True, name=SHARED_NAME
            )
        with pytest.raises(NornirExecutionError) as sync_error:
            nornir.with_runner(ThreadedRunner(num_workers=NUM_WORKERS)).run(
                a_sync_twin_failing_on_one_host, raise_on_error=True, name=SHARED_NAME
            )

        assert list(async_error.value.failed_hosts) == list(sync_error.value.failed_hosts)
        assert shape(async_error.value.result) == shape(sync_error.value.result)
        # Raising instead of recording is also the same: failed_hosts is left untouched.
        assert nornir.data.failed_hosts == set()

    @pytest.mark.asyncio
    async def test_name_and_kwargs_are_passed_through(self, nornir: Nornir) -> None:
        async def greet(task: Task, greeting: str) -> Result:
            await asyncio.sleep(0)
            return Result(host=task.host, result=f"{greeting} {task.host.name}")

        result = await nornir.with_runner(AsyncRunner()).arun(
            greet, name="a custom name", greeting="hi"
        )

        assert result.name == "a custom name"
        assert all(r[0].result.startswith("hi ") for r in result.values())


class TestNonBlocking:
    """T042 / SC-003: the caller's loop keeps running while arun() is in flight."""

    @pytest.mark.asyncio
    async def test_other_coroutines_keep_being_scheduled(self, nornir: Nornir) -> None:
        ticks = 0

        async def heartbeat() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        async def slow_enough_to_tick(task: Task) -> Result:
            await asyncio.sleep(0.05)
            return Result(host=task.host, result=task.host.name)

        hb = asyncio.create_task(heartbeat())
        try:
            result = await nornir.with_runner(AsyncRunner()).arun(slow_enough_to_tick)
        finally:
            hb.cancel()

        assert not result.failed
        # Tick *count*, never a wall-clock duration: the assertion is that the loop was
        # never monopolised, and elapsed-time assertions flake on loaded CI.
        assert ticks > 1, "event loop was blocked"


class TestSyncRunnerRejection:
    """T043 / quickstart 5d: arun() on a sync-only runner names the fix."""

    @pytest.mark.asyncio
    async def test_threaded_runner_raises_runner_not_async(self, nornir: Nornir) -> None:
        with pytest.raises(RunnerNotAsyncError, match="AsyncRunner") as e:
            await nornir.with_runner(ThreadedRunner()).arun(an_async_task)

        # Not an AttributeError, and the message says which runner was actually configured.
        assert not isinstance(e.value, AttributeError)
        assert "ThreadedRunner" in str(e.value)

    @pytest.mark.asyncio
    async def test_rejection_happens_before_anything_is_dispatched(self, nornir: Nornir) -> None:
        started: List[str] = []

        async def must_never_run(task: Task) -> Result:
            await asyncio.sleep(0)
            started.append(task.host.name)  # pragma: no cover
            return Result(host=task.host)

        with pytest.raises(RunnerNotAsyncError):
            await nornir.with_runner(ThreadedRunner()).arun(must_never_run)

        assert started == []


class TestCancellation:
    """T044 / quickstart 11: cancelling the awaiting task orphans nothing."""

    @pytest.mark.asyncio
    async def test_cancellation_propagates_to_every_in_flight_host(self, nornir: Nornir) -> None:
        started = 0
        cancelled = 0

        async def slow(task: Task) -> Result:
            nonlocal started, cancelled
            started += 1
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                # Counting cancellations, not non-completions: "never finished" is also what a
                # host orphaned by an un-awaited gather looks like, so it proves nothing on its
                # own. Only a CancelledError delivered *into* the host says it was cancelled.
                cancelled += 1
                raise
            return Result(host=task.host)  # pragma: no cover - cancellation gets here first

        run = asyncio.create_task(nornir.with_runner(AsyncRunner(num_workers=5)).arun(slow))
        await asyncio.sleep(0.1)
        run.cancel()

        with pytest.raises(asyncio.CancelledError):
            await run

        assert started > 0, "cancelled before any host began, so nothing was proven"
        # Let the cancellation settle: without the pause a coroutine still queued to resume
        # could be counted after the assertion.
        await asyncio.sleep(0.2)
        assert cancelled == started

    @pytest.mark.asyncio
    async def test_a_host_escaping_astart_cancels_its_siblings(self, nornir: Nornir) -> None:
        """
        ``gather`` does not cancel siblings by itself — the docs are explicit that the other
        awaitables "won't be cancelled and will continue to run". Anything escaping ``astart``
        (a raising processor, a BaseException like the one below) therefore used to leave every
        other host running with nobody to collect it, while the ``run()`` cleanup closed their
        connections underneath them.
        """
        started = 0
        cancelled = 0
        finished = 0

        async def one_host_explodes(task: Task) -> Result:
            nonlocal started, cancelled, finished
            if task.host.name == FAILING_HOST:
                # A BaseException, so astart's `except Exception` does not turn it into a
                # failed Result — it escapes into the gather, which is the case under test.
                # (KeyboardInterrupt and SystemExit would do too, but asyncio hands those
                # straight to the loop instead of to the gathering task.)
                raise HostExploded
            started += 1
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cancelled += 1
                raise
            finished += 1  # pragma: no cover - the sibling must be cancelled first
            return Result(host=task.host)

        with pytest.raises(HostExploded):
            await nornir.with_runner(AsyncRunner()).arun(one_host_explodes)

        await asyncio.sleep(0.2)
        assert started > 0, "no sibling was in flight, so nothing was proven"
        assert cancelled == started
        assert finished == 0


class TestSubtaskColour:
    """A sync subtask awaited by Task.arun names the mistake instead of failing on the await."""

    @pytest.mark.asyncio
    async def test_sync_subtask_is_rejected(self, nornir: Nornir) -> None:
        def a_sync_subtask(task: Task) -> Result:
            return Result(host=task.host)  # pragma: no cover - must never be called

        async def parent(task: Task) -> Any:
            return await task.arun(a_sync_subtask)

        result = await nornir.with_runner(AsyncRunner()).arun(parent, raise_on_error=False)

        assert result.failed
        failure = next(iter(result.values()))[0]
        # Not "object Result can't be used in 'await' expression".
        assert isinstance(failure.exception, SyncTaskOnAsyncRunnerError)
        assert "a_sync_subtask" in str(failure.exception)
        assert "async def" in str(failure.exception)


class DummyConnectionPlugin:
    def open(
        self,
        hostname: Optional[str],
        username: Optional[str],
        password: Optional[str],
        port: Optional[int],
        platform: Optional[str],
        extras: Optional[Dict[str, Any]] = None,
        configuration: Optional[Config] = None,
    ) -> None:
        self.connection = True

    def close(self) -> None:
        self.connection = False


class TestAcloseConnections:
    """T045: the async mirror of close_connections(), awaited from inside a loop."""

    def setup_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.register("dummy", DummyConnectionPlugin)

    def teardown_method(self) -> None:
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()

    @pytest.mark.asyncio
    async def test_closes_connections_and_empties_them(self, nornir: Nornir) -> None:
        config = nornir.config

        async def open_a_connection(task: Task) -> None:
            await asyncio.sleep(0)
            task.host.get_connection("dummy", config)

        nr = nornir.filter(name="dev2.group_1").with_runner(AsyncRunner())
        host = nr.inventory.hosts["dev2.group_1"]

        await nr.arun(open_a_connection)
        assert "dummy" in host.connections
        plugin = host.connections["dummy"]

        await nr.aclose_connections()

        # The plugin's own close() ran — not just the dict entry being dropped.
        assert plugin.connection is False
        assert host.connections == {}
